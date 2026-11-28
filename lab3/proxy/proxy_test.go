package proxy

import (
	"bytes"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"lab3/directory"
	"lab3/store"
)

type testSystem struct {
	directory     *directory.Service
	store         *store.Service
	directoryHTTP *httptest.Server
	storeHTTP     *httptest.Server
	frontHTTP     *httptest.Server
}

type uploadResult struct {
	ID          string `json:"id"`
	URL         string `json:"url"`
	Filename    string `json:"filename"`
	Size        int    `json:"size"`
	ContentType string `json:"contentType"`
	Store       string `json:"store"`
	Error       string `json:"error"`
}

func newTestSystem(t *testing.T) *testSystem {
	t.Helper()
	directoryService, err := directory.New(filepath.Join(t.TempDir(), "directory.json"), 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	storeService, err := store.New(filepath.Join(t.TempDir(), "photos"), 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	directoryHTTP := httptest.NewServer(directoryService.Handler())
	storeHTTP := httptest.NewServer(storeService.Handler())
	service, err := New(directoryHTTP.URL, storeHTTP.URL)
	if err != nil {
		t.Fatal(err)
	}
	frontHTTP := httptest.NewServer(service.Handler())
	t.Cleanup(func() {
		frontHTTP.Close()
		directoryHTTP.Close()
		storeHTTP.Close()
	})
	return &testSystem{
		directory:     directoryService,
		store:         storeService,
		directoryHTTP: directoryHTTP,
		storeHTTP:     storeHTTP,
		frontHTTP:     frontHTTP,
	}
}

func postPhoto(t *testing.T, system *testSystem, filename string, data []byte) (*http.Response, uploadResult) {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("photo", filename)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	response, err := http.Post(system.frontHTTP.URL+"/upload", writer.FormDataContentType(), &body)
	if err != nil {
		t.Fatal(err)
	}
	var result uploadResult
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		response.Body.Close()
		t.Fatal(err)
	}
	response.Body.Close()
	return response, result
}

func getPhoto(t *testing.T, system *testSystem, path string) (*http.Response, []byte) {
	t.Helper()
	response, err := http.Get(system.frontHTTP.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response, body
}

func TestUploadDownloadAndCacheFlow(t *testing.T) {
	system := newTestSystem(t)
	image := []byte("the bytes of a very small photo")

	response, result := postPhoto(t, system, "cat.png", image)
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("upload status = %s (%s)", response.Status, result.Error)
	}
	if result.ID == "" || result.URL != "/photo?id="+result.ID || result.Size != len(image) {
		t.Fatalf("upload result = %+v", result)
	}
	if result.Store != system.storeHTTP.URL {
		t.Fatalf("stored reference = %q, want %q", result.Store, system.storeHTTP.URL)
	}

	download, body := getPhoto(t, system, result.URL)
	if download.StatusCode != http.StatusOK {
		t.Fatalf("download status = %s (%s)", download.Status, string(body))
	}
	if got := download.Header.Get("X-Haystack-Cache"); got != "hit" {
		t.Fatalf("first read cache header = %q, want hit (write warmed the cache)", got)
	}
	if !bytes.Equal(body, image) {
		t.Fatalf("downloaded bytes = %q, want %q", body, image)
	}

	// Force both caches cold: the very same request must now resolve through
	// the directory, reach the photo store, and fall back to its files.
	system.directory.Flush()
	system.store.Flush()
	cold, body := getPhoto(t, system, result.URL)
	if cold.StatusCode != http.StatusOK {
		t.Fatalf("cold download status = %s", cold.Status)
	}
	if got := cold.Header.Get("X-Haystack-Cache"); got != "miss" {
		t.Fatalf("cold read cache header = %q, want miss", got)
	}
	if !bytes.Equal(body, image) {
		t.Fatalf("cold bytes = %q, want %q", body, image)
	}
	warm, _ := getPhoto(t, system, result.URL)
	if got := warm.Header.Get("X-Haystack-Cache"); got != "hit" {
		t.Fatalf("warm read cache header = %q, want hit", got)
	}

	records, hits, misses, _ := system.directory.Stats()
	if records != 1 || hits < 1 || misses < 1 {
		t.Fatalf("directory stats = records %d hits %d misses %d", records, hits, misses)
	}
}

func TestMissingAndInvalidPhotos(t *testing.T) {
	system := newTestSystem(t)
	missing, _ := getPhoto(t, system, "/photo?id=does-not-exist")
	if missing.StatusCode != http.StatusNotFound {
		t.Fatalf("missing photo status = %s", missing.Status)
	}
	invalid, _ := getPhoto(t, system, "/photo?id=../escape")
	if invalid.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid id status = %s", invalid.Status)
	}
	unknown, _ := getPhoto(t, system, "/other")
	if unknown.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown path status = %s", unknown.Status)
	}
	form, body := getPhoto(t, system, "/")
	if form.StatusCode != http.StatusOK || !strings.Contains(string(body), "Haystack File System") {
		t.Fatalf("upload form status = %s body = %q", form.Status, body)
	}
}

func TestStatsAggregatesDownstreamCaches(t *testing.T) {
	system := newTestSystem(t)
	response, result := postPhoto(t, system, "stats.png", []byte("stats bytes"))
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("upload status = %s", response.Status)
	}
	getPhoto(t, system, result.URL)

	statsResponse, err := http.Get(system.frontHTTP.URL + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer statsResponse.Body.Close()
	var stats map[string]any
	if err := json.NewDecoder(statsResponse.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	if stats["uploads"] != float64(1) || stats["requests"].(float64) < 2 {
		t.Fatalf("front-end stats = %+v", stats)
	}
	directoryStats, ok := stats["directory"].(map[string]any)
	if !ok || directoryStats["records"] != float64(1) {
		t.Fatalf("directory stats = %+v", stats["directory"])
	}
	storeStats, ok := stats["store"].(map[string]any)
	if !ok {
		t.Fatalf("store stats = %+v", stats["store"])
	}
	cacheStats, ok := storeStats["cache"].(map[string]any)
	if !ok || cacheStats["entries"] != float64(1) {
		t.Fatalf("store cache stats = %+v", storeStats)
	}
}

func TestFailedUploadDoesNotLeaveDirectoryRecord(t *testing.T) {
	directoryService, err := directory.New(filepath.Join(t.TempDir(), "directory.json"), 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	directoryHTTP := httptest.NewServer(directoryService.Handler())
	defer directoryHTTP.Close()
	service, err := New(directoryHTTP.URL, "http://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	frontHTTP := httptest.NewServer(service.Handler())
	defer frontHTTP.Close()

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("photo", "broken.png")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = part.Write([]byte("data"))
	_ = writer.Close()
	response, err := http.Post(frontHTTP.URL+"/upload", writer.FormDataContentType(), &body)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusBadGateway {
		t.Fatalf("upload to dead store status = %s", response.Status)
	}
	records, _, _, entries := directoryService.Stats()
	if records != 0 || entries != 0 {
		t.Fatalf("directory left records %d entries %d after failed upload", records, entries)
	}
}

func TestNewRejectsBadAddresses(t *testing.T) {
	if _, err := New("not-an-address", "http://127.0.0.1:1"); err == nil {
		t.Fatal("relative directory address was accepted")
	}
	if _, err := New("http://127.0.0.1:1", "ftp://127.0.0.1:2"); err == nil {
		t.Fatal("ftp store address was accepted")
	}
}
