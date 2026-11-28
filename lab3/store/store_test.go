package store

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestPutGetCacheAndDiskFallback(t *testing.T) {
	folder := filepath.Join(t.TempDir(), "photos")
	service, err := New(folder, 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	image := []byte("fake png bytes")
	if err := service.Put("photo-1", image, "image/png"); err != nil {
		t.Fatal(err)
	}
	data, contentType, status, err := service.Get("photo-1")
	if err != nil || status != "hit" || contentType != "image/png" || !bytes.Equal(data, image) {
		t.Fatalf("Get() = (%q, %q, %q, %v)", data, contentType, status, err)
	}

	// A fresh service over the same folder has an empty cache: the first read
	// must hit the file and warm the cache for the second read.
	reloaded, err := New(folder, 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _, status, err = reloaded.Get("photo-1")
	if err != nil || status != "miss" {
		t.Fatalf("disk read status = %q, err = %v", status, err)
	}
	_, _, status, err = reloaded.Get("photo-1")
	if err != nil || status != "hit" {
		t.Fatalf("warmed read status = %q, err = %v", status, err)
	}
	hits, misses, entries := reloaded.Stats()
	if hits != 1 || misses != 1 || entries != 1 {
		t.Fatalf("Stats() = (%d, %d, %d), want (1, 1, 1)", hits, misses, entries)
	}
}

func TestLRUEvictionForcesDiskRead(t *testing.T) {
	service, err := New(filepath.Join(t.TempDir(), "photos"), 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		if err := service.Put(id, []byte(id), "image/png"); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, status, err := service.Get("a"); err != nil || status != "miss" {
		t.Fatalf("evicted photo read = (%q, %v)", status, err)
	}
	if _, _, status, err := service.Get("c"); err != nil || status != "hit" {
		t.Fatalf("recent photo read = (%q, %v)", status, err)
	}
}

func TestNotFoundAndInvalidIDs(t *testing.T) {
	service, err := New(filepath.Join(t.TempDir(), "photos"), 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := service.Get("missing"); err != ErrNotFound {
		t.Fatalf("Get(missing) error = %v, want ErrNotFound", err)
	}
	if err := service.Put("../escape", []byte("x"), "image/png"); err == nil {
		t.Fatal("path traversal id was accepted")
	}
	if err := service.Put("with/slash", []byte("x"), "image/png"); err == nil {
		t.Fatal("slash in id was accepted")
	}
	if _, _, _, err := service.Get("..%2fescape"); err == nil {
		t.Fatal("invalid id lookup succeeded")
	}
}

func TestTTLExpiresPhoto(t *testing.T) {
	service, err := New(filepath.Join(t.TempDir(), "photos"), 4, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Put("short", []byte("data"), "image/png"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(35 * time.Millisecond)
	_, _, status, err := service.Get("short")
	if err != nil || status != "miss" {
		t.Fatalf("expired photo read = (%q, %v)", status, err)
	}
}

func TestHTTPUploadDownloadAndStats(t *testing.T) {
	service, err := New(filepath.Join(t.TempDir(), "photos"), 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(service.Handler())
	defer server.Close()

	image := []byte("http image bytes")
	response, err := http.Post(server.URL+"/photos/online", "image/png", bytes.NewReader(image))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("POST status = %s", response.Status)
	}

	download, err := http.Get(server.URL + "/photos/online")
	if err != nil {
		t.Fatal(err)
	}
	defer download.Body.Close()
	if download.StatusCode != http.StatusOK {
		t.Fatalf("GET status = %s", download.Status)
	}
	if got := download.Header.Get("X-Haystack-Cache"); got != "hit" {
		t.Fatalf("X-Haystack-Cache = %q, want hit", got)
	}
	if got := download.Header.Get("Content-Type"); got != "image/png" {
		t.Fatalf("Content-Type = %q, want image/png", got)
	}
	body, err := io.ReadAll(download.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(body, image) {
		t.Fatalf("body = %q, want %q", body, image)
	}

	missing, err := http.Get(server.URL + "/photos/unknown")
	if err != nil {
		t.Fatal(err)
	}
	defer missing.Body.Close()
	if missing.StatusCode != http.StatusNotFound {
		t.Fatalf("missing status = %s", missing.Status)
	}

	stats, err := http.Get(server.URL + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer stats.Body.Close()
	if stats.StatusCode != http.StatusOK {
		t.Fatalf("stats status = %s", stats.Status)
	}
}

func TestOversizedUploadRejected(t *testing.T) {
	service, err := New(filepath.Join(t.TempDir(), "photos"), 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(service.Handler())
	defer server.Close()

	response, err := http.Post(server.URL+"/photos/huge", "application/octet-stream", bytes.NewReader(bytes.Repeat([]byte("x"), maxPhotoBytes+1)))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized upload status = %s", response.Status)
	}
}

func TestConcurrentUploads(t *testing.T) {
	service, err := New(filepath.Join(t.TempDir(), "photos"), 16, 0)
	if err != nil {
		t.Fatal(err)
	}
	var wait sync.WaitGroup
	issues := make(chan error, 20)
	for index := 0; index < 20; index++ {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			id := fmt.Sprintf("photo-%d", index)
			payload := bytes.Repeat([]byte{byte(index)}, 32)
			if err := service.Put(id, payload, "image/png"); err != nil {
				issues <- err
				return
			}
			data, _, _, err := service.Get(id)
			if err != nil || !bytes.Equal(data, payload) {
				issues <- fmt.Errorf("read back %s: %v", id, err)
			}
		}(index)
	}
	wait.Wait()
	close(issues)
	for err := range issues {
		t.Fatal(err)
	}
}
