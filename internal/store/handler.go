package store

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Handler serves HTTP endpoints for the Photo Store service.
type Handler struct {
	volumes  *VolumeManager
	redis    *redis.Client
	cacheTTL time.Duration
}

// NewHandler creates a Photo Store HTTP handler.
func NewHandler(volumes *VolumeManager, redisClient *redis.Client, cacheTTL time.Duration) *Handler {
	return &Handler{
		volumes:  volumes,
		redis:    redisClient,
		cacheTTL: cacheTTL,
	}
}

// RegisterRoutes attaches Store routes to the given mux.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /store/write", h.handleWrite)
	mux.HandleFunc("GET /store/read", h.handleRead)
	mux.HandleFunc("DELETE /store/delete", h.handleDelete)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("store ok"))
	})
}

type writeResponse struct {
	VolumeID uint64 `json:"volume_id"`
	Offset   uint64 `json:"offset"`
	Size     uint64 `json:"size"`
}

func (h *Handler) handleWrite(w http.ResponseWriter, r *http.Request) {
	volumeID, err := strconv.ParseUint(r.URL.Query().Get("volume_id"), 10, 64)
	if err != nil || volumeID == 0 {
		http.Error(w, "invalid volume_id", http.StatusBadRequest)
		return
	}

	data, err := io.ReadAll(io.LimitReader(r.Body, 32<<20)) // 32 MB limit
	if err != nil || len(data) == 0 {
		http.Error(w, "empty or unreadable body", http.StatusBadRequest)
		return
	}

	offset, size, err := h.volumes.Write(volumeID, data)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(writeResponse{
		VolumeID: volumeID,
		Offset:   offset,
		Size:     size,
	})
}

func (h *Handler) handleRead(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	photoID := q.Get("photo_id")
	volumeID, err := strconv.ParseUint(q.Get("volume_id"), 10, 64)
	if err != nil || volumeID == 0 {
		http.Error(w, "invalid volume_id", http.StatusBadRequest)
		return
	}
	offset, err := strconv.ParseUint(q.Get("offset"), 10, 64)
	if err != nil {
		http.Error(w, "invalid offset", http.StatusBadRequest)
		return
	}

	cacheKey := "photo:" + photoID
	if photoID != "" {
		if cached, err := h.redis.Get(r.Context(), cacheKey).Bytes(); err == nil {
			w.Header().Set("X-Cache", "HIT")
			_, _ = w.Write(cached)
			return
		}
	}

	data, err := h.volumes.Read(volumeID, offset)
	if err != nil {
		if errors.Is(err, ErrDeleted) {
			http.Error(w, "photo deleted", http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if photoID != "" {
		_ = h.redis.Set(r.Context(), cacheKey, data, h.cacheTTL).Err()
	}

	w.Header().Set("X-Cache", "MISS")
	_, _ = w.Write(data)
}

func (h *Handler) handleDelete(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	photoID := q.Get("photo_id")
	volumeID, err := strconv.ParseUint(q.Get("volume_id"), 10, 64)
	if err != nil || volumeID == 0 {
		http.Error(w, "invalid volume_id", http.StatusBadRequest)
		return
	}
	offset, err := strconv.ParseUint(q.Get("offset"), 10, 64)
	if err != nil {
		http.Error(w, "invalid offset", http.StatusBadRequest)
		return
	}

	if err := h.volumes.Delete(volumeID, offset); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if photoID != "" {
		_ = h.redis.Del(r.Context(), "photo:"+photoID).Err()
	}
	w.WriteHeader(http.StatusNoContent)
}
