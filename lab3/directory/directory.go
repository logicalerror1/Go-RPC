// Package directory is the metadata object store: it assigns photo IDs, keeps
// the durable directory on disk, and answers lookup requests from an in-memory
// LRU cache. In the deployment this service belongs to Computer A together
// with the front end, but it listens on its own address and can be moved to
// another machine without code changes.
package directory

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"lab3/cache"
)

// maxRequestBytes bounds the allocation request body.
const maxRequestBytes = 1 << 20

var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Metadata is one directory record: a photo ID and everything needed to find
// the bytes in the photo store.
type Metadata struct {
	ID          string    `json:"id"`
	Filename    string    `json:"filename"`
	ContentType string    `json:"contentType"`
	Size        int64     `json:"size"`
	Store       string    `json:"store"`
	CreatedAt   time.Time `json:"createdAt"`
}

// AllocationRequest is the body of POST /meta.
type AllocationRequest struct {
	Filename    string `json:"filename"`
	ContentType string `json:"contentType"`
	Size        int64  `json:"size"`
	Store       string `json:"store"`
}

// Service owns the durable directory file and its cache.
type Service struct {
	mu       sync.RWMutex
	path     string
	metadata map[string]Metadata
	cache    *cache.Cache
}

// New loads an existing directory file or creates an empty one. Every record
// is validated on load so a hand-edited file cannot create unsafe photo IDs.
func New(path string, capacity int, ttl time.Duration) (*Service, error) {
	memory, err := cache.New(capacity, ttl)
	if err != nil {
		return nil, err
	}
	service := &Service{
		path:     path,
		metadata: make(map[string]Metadata),
		cache:    memory,
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create directory data folder: %w", err)
	}

	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		service.mu.Lock()
		err = service.persistLocked()
		service.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return service, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read directory file: %w", err)
	}

	var stored []Metadata
	if err := json.Unmarshal(data, &stored); err != nil {
		return nil, fmt.Errorf("decode directory file: %w", err)
	}
	for _, record := range stored {
		if validID(record.ID) {
			service.metadata[record.ID] = record
		}
	}
	return service, nil
}

// Allocate creates a new record with a random ID and persists the directory.
// The caller supplies the photo store address so later lookups return a direct
// reference, matching the directory role in the Haystack paper.
func (s *Service) Allocate(request AllocationRequest) (Metadata, error) {
	if strings.TrimSpace(request.Filename) == "" {
		return Metadata{}, errors.New("filename cannot be empty")
	}
	if request.Size < 0 {
		return Metadata{}, errors.New("size cannot be negative")
	}
	if strings.TrimSpace(request.Store) == "" {
		return Metadata{}, errors.New("store address cannot be empty")
	}

	id, err := newID()
	if err != nil {
		return Metadata{}, err
	}
	record := Metadata{
		ID:          id,
		Filename:    request.Filename,
		ContentType: request.ContentType,
		Size:        request.Size,
		Store:       strings.TrimRight(request.Store, "/"),
		CreatedAt:   time.Now().UTC(),
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.metadata[id] = record
	if err := s.persistLocked(); err != nil {
		delete(s.metadata, id)
		return Metadata{}, fmt.Errorf("persist directory: %w", err)
	}
	s.cache.Put(id, record)
	return record, nil
}

// Lookup returns a record, preferring the cache and falling back to the
// durable map. A successful disk read warms the cache for the next request.
func (s *Service) Lookup(id string) (Metadata, bool) {
	if !validID(id) {
		return Metadata{}, false
	}
	if value, ok := s.cache.Get(id); ok {
		return value.(Metadata), true
	}
	s.mu.RLock()
	record, ok := s.metadata[id]
	s.mu.RUnlock()
	if ok {
		s.cache.Put(id, record)
	}
	return record, ok
}

// Delete removes a record after a failed upload so the directory never points
// at a photo that does not exist.
func (s *Service) Delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.metadata[id]; !ok {
		return fmt.Errorf("unknown photo id %q", id)
	}
	delete(s.metadata, id)
	if err := s.persistLocked(); err != nil {
		return fmt.Errorf("persist directory: %w", err)
	}
	s.cache.Delete(id)
	return nil
}

// Flush empties the metadata cache while keeping the durable directory and the
// counters. The next lookup then reads the JSON file and warms the cache again.
func (s *Service) Flush() { s.cache.Flush() }

// Stats reports the durable record count and cache counters.
func (s *Service) Stats() (records int, hits, misses, entries uint64) {
	s.mu.RLock()
	records = len(s.metadata)
	s.mu.RUnlock()
	cacheHits, cacheMisses, cacheEntries := s.cache.Stats()
	return records, cacheHits, cacheMisses, uint64(cacheEntries)
}

// Handler exposes the directory over HTTP.
//
//	POST   /meta          allocate a record, returns Metadata as JSON
//	GET    /meta/{id}     resolve a record (cache first)
//	DELETE /meta/{id}     remove a record
//	GET    /stats         directory and cache counters
//	GET    /health        liveness probe
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/meta", s.handleAllocate)
	mux.HandleFunc("/meta/", s.handleLookup)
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

func (s *Service) handleAllocate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var request AllocationRequest
	decoder := json.NewDecoder(io.LimitReader(r.Body, maxRequestBytes+1))
	if err := decoder.Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, "invalid allocation request: "+err.Error())
		return
	}
	record, err := s.Allocate(request)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, record)
}

func (s *Service) handleLookup(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodDelete {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/meta/")
	if !validID(id) {
		writeError(w, http.StatusBadRequest, "invalid photo id")
		return
	}
	if r.Method == http.MethodDelete {
		if err := s.Delete(id); err != nil {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"deleted": id})
		return
	}
	record, ok := s.Lookup(id)
	if !ok {
		writeError(w, http.StatusNotFound, "unknown photo id")
		return
	}
	writeJSON(w, http.StatusOK, record)
}

func (s *Service) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	records, hits, misses, entries := s.Stats()
	writeJSON(w, http.StatusOK, map[string]any{
		"records": records,
		"cache": map[string]any{
			"hits":    hits,
			"misses":  misses,
			"entries": entries,
		},
	})
}

// persistLocked writes a temporary file and renames it so readers never see a
// partially written JSON document. The caller must hold s.mu for writing.
func (s *Service) persistLocked() error {
	records := make([]Metadata, 0, len(s.metadata))
	for _, record := range s.metadata {
		records = append(records, record)
	}
	data, err := json.MarshalIndent(records, "", "  ")
	if err != nil {
		return fmt.Errorf("encode directory: %w", err)
	}
	temporary, err := os.CreateTemp(filepath.Dir(s.path), ".directory-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary directory file: %w", err)
	}
	name := temporary.Name()
	defer func() { _ = os.Remove(name) }()
	if _, err := temporary.Write(data); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("write temporary directory file: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close temporary directory file: %w", err)
	}
	if err := os.Rename(name, s.path); err != nil {
		return fmt.Errorf("replace directory file: %w", err)
	}
	return nil
}

func newID() (string, error) {
	buffer := make([]byte, 8)
	if _, err := rand.Read(buffer); err != nil {
		return "", fmt.Errorf("generate photo id: %w", err)
	}
	return "ph_" + hex.EncodeToString(buffer), nil
}

func validID(id string) bool { return idPattern.MatchString(id) }

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
