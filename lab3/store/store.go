// Package store is the photo object store. Bytes live in ordinary files on
// this service's own disk and the hottest photos stay in an in-memory LRU
// cache, which is the storage half of the Haystack design. It listens on its
// own address so Computer B can host it while Computer A hosts the directory
// and the front end.
package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"lab3/cache"
)

// maxPhotoBytes caps a single upload at 16 MiB.
const maxPhotoBytes = 16 << 20

var (
	// ErrNotFound means no file exists for the requested ID.
	ErrNotFound = errors.New("photo not found")
	idPattern   = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
)

type cachedPhoto struct {
	data        []byte
	contentType string
}

// Service owns one photo directory and one cache.
type Service struct {
	dir   string
	cache *cache.Cache
}

// New prepares the storage folder and cache. An existing folder is reused so
// photos survive a restart.
func New(dir string, capacity int, ttl time.Duration) (*Service, error) {
	memory, err := cache.New(capacity, ttl)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create photo directory: %w", err)
	}
	return &Service{dir: dir, cache: memory}, nil
}

// Put writes a photo atomically and warms the cache. The caller's slice is
// copied so later changes by the caller cannot mutate the cached bytes.
func (s *Service) Put(id string, data []byte, contentType string) error {
	if !validID(id) {
		return errors.New("invalid photo id")
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	contentType = strings.NewReplacer("\r", "", "\n", "").Replace(contentType)

	temporary, err := os.CreateTemp(s.dir, ".photo-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary photo: %w", err)
	}
	name := temporary.Name()
	defer func() { _ = os.Remove(name) }()
	if _, err := temporary.Write(data); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("write temporary photo: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close temporary photo: %w", err)
	}
	if err := os.Rename(name, s.path(id)); err != nil {
		return fmt.Errorf("install photo: %w", err)
	}
	if err := os.WriteFile(s.path(id+".type"), []byte(contentType), 0o644); err != nil {
		return fmt.Errorf("write content type: %w", err)
	}
	s.cache.Put(id, cachedPhoto{data: append([]byte(nil), data...), contentType: contentType})
	return nil
}

// Get returns the photo bytes, content type, and whether the cache served the
// request ("hit") or the disk did ("miss").
func (s *Service) Get(id string) ([]byte, string, string, error) {
	if !validID(id) {
		return nil, "", "", errors.New("invalid photo id")
	}
	if value, ok := s.cache.Get(id); ok {
		photo := value.(cachedPhoto)
		return photo.data, photo.contentType, "hit", nil
	}

	data, err := os.ReadFile(s.path(id))
	if errors.Is(err, os.ErrNotExist) {
		return nil, "", "", ErrNotFound
	}
	if err != nil {
		return nil, "", "", fmt.Errorf("read photo: %w", err)
	}
	typeBytes, err := os.ReadFile(s.path(id + ".type"))
	if err != nil {
		return nil, "", "", fmt.Errorf("read content type: %w", err)
	}
	contentType := string(typeBytes)
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	s.cache.Put(id, cachedPhoto{data: data, contentType: contentType})
	return data, contentType, "miss", nil
}

// Flush empties the photo cache while leaving files on disk. The next read
// falls back to the file and repopulates the cache.
func (s *Service) Flush() { s.cache.Flush() }

// Stats returns the cache counters and entry count.
func (s *Service) Stats() (hits, misses uint64, entries int) { return s.cache.Stats() }

// Handler exposes the photo store over HTTP.
//
//	POST   /photos/{id}  upload bytes (request body is the image)
//	GET    /photos/{id}  download bytes, X-Haystack-Cache: hit|miss
//	GET    /stats        cache counters
//	GET    /health       liveness probe
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/photos/", s.handlePhoto)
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

func (s *Service) handlePhoto(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/photos/")
	if !validID(id) {
		writeError(w, http.StatusBadRequest, "invalid photo id")
		return
	}
	switch r.Method {
	case http.MethodPost:
		data, err := io.ReadAll(io.LimitReader(r.Body, maxPhotoBytes+1))
		if err != nil {
			writeError(w, http.StatusBadRequest, "read photo: "+err.Error())
			return
		}
		if len(data) > maxPhotoBytes {
			writeError(w, http.StatusRequestEntityTooLarge, "photo exceeds 16 MiB")
			return
		}
		if err := s.Put(id, data, r.Header.Get("Content-Type")); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{
			"id": id, "size": len(data), "cache": "warm",
		})
	case http.MethodGet:
		data, contentType, status, err := s.Get(id)
		if errors.Is(err, ErrNotFound) {
			writeError(w, http.StatusNotFound, "photo not found")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		w.Header().Set("X-Haystack-Cache", status)
		w.Header().Set("X-Haystack-Photo-ID", id)
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Length", fmt.Sprint(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Service) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	hits, misses, entries := s.Stats()
	writeJSON(w, http.StatusOK, map[string]any{
		"cache": map[string]any{
			"hits":    hits,
			"misses":  misses,
			"entries": entries,
		},
	})
}

func (s *Service) path(name string) string { return filepath.Join(s.dir, filepath.Base(name)) }

func validID(id string) bool { return idPattern.MatchString(id) }

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

// sniffContentType is used by the front end when a browser omits the part's
// content type; it is kept here so the store never has to guess on read.
func sniffContentType(data []byte) string {
	if len(data) > 512 {
		data = data[:512]
	}
	return http.DetectContentType(data)
}
