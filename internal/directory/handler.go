package directory

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

// Handler serves client-facing HTTP endpoints for the Directory service.
type Handler struct {
	svc *Service
}

// NewHandler creates a Directory HTTP handler.
func NewHandler(svc *Service) *Handler {
	return &Handler{svc: svc}
}

// RegisterRoutes attaches Directory routes to the given mux.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /upload", h.handleUpload)
	mux.HandleFunc("GET /photos/{id}", h.handleGetPhoto)
	mux.HandleFunc("DELETE /photos/{id}", h.handleDeletePhoto)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("directory ok"))
	})
}

func (h *Handler) handleUpload(w http.ResponseWriter, r *http.Request) {
	data, contentType, err := readUploadPayload(r)
	if err != nil || len(data) == 0 {
		http.Error(w, "invalid or empty upload", http.StatusBadRequest)
		return
	}

	photoID, err := h.svc.Upload(r.Context(), contentType, data)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"photo_id": photoID,
		"url":      "/photos/" + photoID,
	})
}

func (h *Handler) handleGetPhoto(w http.ResponseWriter, r *http.Request) {
	photoID := r.PathValue("id")
	if photoID == "" {
		http.Error(w, "missing photo id", http.StatusBadRequest)
		return
	}

	res, err := h.svc.GetPhoto(r.Context(), photoID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			http.Error(w, "photo not found", http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if res.DirCacheHit {
		w.Header().Set("X-Dir-Cache", "HIT")
	} else {
		w.Header().Set("X-Dir-Cache", "MISS")
	}
	if res.StoreCacheHit != "" {
		w.Header().Set("X-Store-Cache", res.StoreCacheHit)
	}
	w.Header().Set("Content-Type", res.ContentType)
	_, _ = w.Write(res.Data)
}

func (h *Handler) handleDeletePhoto(w http.ResponseWriter, r *http.Request) {
	photoID := r.PathValue("id")
	if photoID == "" {
		http.Error(w, "missing photo id", http.StatusBadRequest)
		return
	}

	if err := h.svc.DeletePhoto(r.Context(), photoID); err != nil {
		if errors.Is(err, ErrNotFound) {
			http.Error(w, "photo not found", http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func readUploadPayload(r *http.Request) ([]byte, string, error) {
	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(ct, "multipart/form-data") {
		if err := r.ParseMultipartForm(32 << 20); err != nil {
			return nil, "", err
		}
		file, header, err := r.FormFile("file")
		if err != nil {
			return nil, "", err
		}
		defer file.Close()

		data, err := io.ReadAll(io.LimitReader(file, 32<<20))
		if err != nil {
			return nil, "", err
		}
		fileCT := header.Header.Get("Content-Type")
		if fileCT == "" {
			fileCT = http.DetectContentType(data)
		}
		return data, fileCT, nil
	}

	data, err := io.ReadAll(io.LimitReader(r.Body, 32<<20))
	if err != nil {
		return nil, "", err
	}
	if ct == "" {
		ct = http.DetectContentType(data)
	}
	return data, ct, nil
}
