// Package proxy is the browser-facing Web front end. It is a reverse proxy:
// an upload first asks the directory for a reference and then pushes the bytes
// to the photo store; a download resolves the reference through the directory
// and reverse-proxies the byte request to the photo store. Both downstream
// services keep their own cache, so a second read is served without touching
// the photo files.
package proxy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"lab3/directory"
)

// maxPhotoBytes matches the photo store's upload limit.
const maxPhotoBytes = 16 << 20

// ErrNotFound is returned when the directory has no record for an ID.
var ErrNotFound = errors.New("directory record not found")

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Service holds the two downstream addresses, the HTTP client used for the
// control-plane calls and the reverse proxy used for byte-plane requests.
type Service struct {
	directory string
	store     string
	client    *http.Client
	reverse   *httputil.ReverseProxy

	mu       sync.Mutex
	requests uint64
	failures uint64
	uploads  uint64
}

// New validates both downstream addresses and wires the reverse proxy. The
// target of a byte request is carried in an internal header so one ReverseProxy
// instance can serve photos from any address the directory returns.
func New(directoryAddress, storeAddress string) (*Service, error) {
	directoryBase, err := normalizeBase(directoryAddress)
	if err != nil {
		return nil, fmt.Errorf("directory address: %w", err)
	}
	storeBase, err := normalizeBase(storeAddress)
	if err != nil {
		return nil, fmt.Errorf("store address: %w", err)
	}

	service := &Service{
		directory: directoryBase,
		store:     storeBase,
		client:    &http.Client{Timeout: 15 * time.Second},
	}
	service.reverse = &httputil.ReverseProxy{
		Director: func(request *http.Request) {
			target := request.Header.Get("X-Haystack-Target")
			request.Header.Del("X-Haystack-Target")
			parsed, err := url.Parse(target)
			if err != nil {
				return
			}
			request.URL.Scheme = parsed.Scheme
			request.URL.Host = parsed.Host
			request.URL.Path = parsed.Path
			request.URL.RawPath = parsed.RawPath
			request.URL.RawQuery = ""
			request.Host = parsed.Host
		},
		ErrorHandler: func(w http.ResponseWriter, request *http.Request, err error) {
			service.mu.Lock()
			service.failures++
			service.mu.Unlock()
			writeError(w, http.StatusBadGateway, "photo store unavailable: "+err.Error())
		},
	}
	return service, nil
}

// Handler exposes the front end. A browser only ever talks to this handler.
//
//	GET  /              upload form
//	POST /upload        multipart field "photo", allocates then stores
//	GET  /photo?id=...  resolve metadata and proxy the bytes
//	GET  /stats         front-end, directory and photo-store counters
//	GET  /health        liveness probe
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleRoot)
	mux.HandleFunc("/upload", s.counted(s.handleUpload))
	mux.HandleFunc("/photo", s.counted(s.handlePhoto))
	mux.HandleFunc("/stats", s.handleStats)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	})
	return mux
}

// Stats reports the front-end counters.
func (s *Service) Stats() (requests, failures, uploads uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests, s.failures, s.uploads
}

func (s *Service) counted(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.requests++
		s.mu.Unlock()
		next(w, r)
	}
}

func (s *Service) handleRoot(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		writeError(w, http.StatusNotFound, "unknown path")
		return
	}
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = io.WriteString(w, indexHTML)
}

func (s *Service) handleUpload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if err := r.ParseMultipartForm(1 << 20); err != nil {
		writeError(w, http.StatusBadRequest, "invalid multipart form: "+err.Error())
		return
	}
	file, header, err := r.FormFile("photo")
	if err != nil {
		writeError(w, http.StatusBadRequest, "missing multipart field \"photo\": "+err.Error())
		return
	}
	defer file.Close()

	data, err := io.ReadAll(io.LimitReader(file, maxPhotoBytes+1))
	if err != nil {
		writeError(w, http.StatusBadRequest, "read upload: "+err.Error())
		return
	}
	if len(data) > maxPhotoBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "photo exceeds 16 MiB")
		return
	}
	contentType := header.Header.Get("Content-Type")
	if contentType == "" {
		contentType = http.DetectContentType(data)
	}

	request := directory.AllocationRequest{
		Filename:    header.Filename,
		ContentType: contentType,
		Size:        int64(len(data)),
		Store:       s.store,
	}
	var record directory.Metadata
	if err := s.postJSON(s.directory+"/meta", request, &record); err != nil {
		writeError(w, http.StatusBadGateway, "directory unavailable: "+err.Error())
		return
	}
	if err := s.uploadPhoto(record.ID, data, contentType); err != nil {
		// A failed upload must not leave a directory record pointing at a
		// photo that was never written.
		_ = s.deleteRecord(record.ID)
		writeError(w, http.StatusBadGateway, "photo store unavailable: "+err.Error())
		return
	}

	s.mu.Lock()
	s.uploads++
	s.mu.Unlock()
	writeJSON(w, http.StatusCreated, map[string]any{
		"id":          record.ID,
		"url":         "/photo?id=" + record.ID,
		"filename":    record.Filename,
		"size":        len(data),
		"contentType": contentType,
		"store":       record.Store,
	})
}

func (s *Service) handlePhoto(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	id := r.URL.Query().Get("id")
	if !validID(id) {
		writeError(w, http.StatusBadRequest, "invalid photo id")
		return
	}
	record, err := s.fetchRecord(id)
	if errors.Is(err, ErrNotFound) {
		writeError(w, http.StatusNotFound, "unknown photo id")
		return
	}
	if err != nil {
		writeError(w, http.StatusBadGateway, "directory unavailable: "+err.Error())
		return
	}

	// The directory returns the reference; the front end never reads image
	// bytes itself, it only forwards the request to the referenced store.
	request := r.Clone(r.Context())
	request.Header.Set("X-Haystack-Target", joinURL(record.Store, "/photos/"+id))
	request.Header.Set("X-Haystack-Photo-ID", id)
	s.reverse.ServeHTTP(w, request)
}

func (s *Service) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	requests, failures, uploads := s.Stats()
	directoryStats := map[string]any{}
	if _, err := s.getJSON(s.directory+"/stats", &directoryStats); err != nil {
		directoryStats = map[string]any{"error": err.Error()}
	}
	storeStats := map[string]any{}
	if _, err := s.getJSON(s.store+"/stats", &storeStats); err != nil {
		storeStats = map[string]any{"error": err.Error()}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"requests":  requests,
		"failures":  failures,
		"uploads":   uploads,
		"directory": directoryStats,
		"store":     storeStats,
	})
}

func (s *Service) fetchRecord(id string) (directory.Metadata, error) {
	var record directory.Metadata
	status, err := s.getJSON(s.directory+"/meta/"+id, &record)
	if status == http.StatusNotFound {
		return directory.Metadata{}, ErrNotFound
	}
	if err != nil {
		return directory.Metadata{}, err
	}
	return record, nil
}

func (s *Service) uploadPhoto(id string, data []byte, contentType string) error {
	request, err := http.NewRequest(http.MethodPost, joinURL(s.store, "/photos/"+id), bytes.NewReader(data))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", contentType)
	response, err := s.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("%s: %s", response.Status, strings.TrimSpace(string(body)))
	}
	return nil
}

func (s *Service) deleteRecord(id string) error {
	request, err := http.NewRequest(http.MethodDelete, s.directory+"/meta/"+id, nil)
	if err != nil {
		return err
	}
	response, err := s.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("delete returned %s", response.Status)
	}
	return nil
}

func (s *Service) postJSON(endpoint string, payload, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode request: %w", err)
	}
	request, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := s.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("%s: %s", response.Status, strings.TrimSpace(string(message)))
	}
	if out != nil {
		if err := json.NewDecoder(response.Body).Decode(out); err != nil {
			return fmt.Errorf("decode response: %w", err)
		}
	}
	return nil
}

func (s *Service) getJSON(endpoint string, out any) (int, error) {
	request, err := http.NewRequest(http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, err
	}
	response, err := s.client.Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return response.StatusCode, fmt.Errorf("%s: %s", response.Status, strings.TrimSpace(string(message)))
	}
	if out != nil {
		if err := json.NewDecoder(response.Body).Decode(out); err != nil {
			return response.StatusCode, fmt.Errorf("decode response: %w", err)
		}
	}
	return response.StatusCode, nil
}

func normalizeBase(address string) (string, error) {
	parsed, err := url.ParseRequestURI(address)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("%q is not an absolute http address", address)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("unsupported scheme %q", parsed.Scheme)
	}
	return strings.TrimRight(address, "/"), nil
}

func joinURL(base, path string) string { return strings.TrimRight(base, "/") + path }

func validID(id string) bool { return idPattern.MatchString(id) }

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

const indexHTML = `<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>Haystack File System</title></head>
<body>
<h1>Haystack File System</h1>
<form id="upload">
  <input type="file" name="photo" required>
  <button type="submit">Upload</button>
</form>
<p id="result"></p>
<script>
document.getElementById('upload').addEventListener('submit', async function (event) {
  event.preventDefault();
  const response = await fetch('/upload', {method: 'POST', body: new FormData(event.target)});
  const body = await response.json();
  const result = document.getElementById('result');
  if (!response.ok) { result.textContent = body.error; return; }
  result.innerHTML = 'Stored <a href="' + body.url + '">' + body.id + '</a> (' + body.size + ' bytes)';
});
</script>
</body>
</html>
`
