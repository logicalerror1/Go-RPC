package directory

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
)

// Service coordinates MySQL directory metadata, Redis dir: cache, and Photo Store HTTP calls.
type Service struct {
	repo       *Repo
	redis      *redis.Client
	httpClient *http.Client
	cacheTTL   time.Duration
}

// NewService creates a Directory service.
func NewService(repo *Repo, redisClient *redis.Client, cacheTTL time.Duration) *Service {
	return &Service{
		repo:       repo,
		redis:      redisClient,
		httpClient: &http.Client{Timeout: 15 * time.Second},
		cacheTTL:   cacheTTL,
	}
}

type storeWriteResp struct {
	VolumeID uint64 `json:"volume_id"`
	Offset   uint64 `json:"offset"`
	Size     uint64 `json:"size"`
}

// Upload writes a photo to a writable Photo Store node and records its metadata.
func (s *Service) Upload(ctx context.Context, contentType string, data []byte) (string, error) {
	vol, err := s.repo.GetWritableVolume(ctx)
	if err != nil {
		return "", err
	}

	writeURL := fmt.Sprintf("%s/store/write?volume_id=%d", vol.StoreNodeURL, vol.VolumeID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, writeURL, bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("store write request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("store write failed (%d): %s", resp.StatusCode, string(body))
	}

	var sw storeWriteResp
	if err := json.NewDecoder(resp.Body).Decode(&sw); err != nil {
		return "", fmt.Errorf("decode store response: %w", err)
	}

	photoID, err := newPhotoID()
	if err != nil {
		return "", err
	}

	meta := PhotoMeta{
		PhotoID:      photoID,
		VolumeID:     sw.VolumeID,
		StoreNodeURL: vol.StoreNodeURL,
		Offset:       sw.Offset,
		Size:         sw.Size,
		ContentType:  contentType,
	}
	if err := s.repo.SavePhoto(ctx, meta); err != nil {
		return "", err
	}

	s.cacheMeta(ctx, meta)
	return photoID, nil
}

// GetPhotoResult holds the fetched photo bytes and cache diagnostics.
type GetPhotoResult struct {
	Data          []byte
	ContentType   string
	DirCacheHit   bool
	StoreCacheHit string
}

// GetPhoto resolves metadata (Redis -> MySQL) and fetches bytes from the Photo Store.
func (s *Service) GetPhoto(ctx context.Context, photoID string) (GetPhotoResult, error) {
	meta, dirHit, err := s.lookupMeta(ctx, photoID)
	if err != nil {
		return GetPhotoResult{}, err
	}
	if meta.IsDeleted {
		return GetPhotoResult{}, ErrNotFound
	}

	readURL := fmt.Sprintf("%s/store/read?volume_id=%d&offset=%d&photo_id=%s",
		meta.StoreNodeURL, meta.VolumeID, meta.Offset, photoID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, readURL, nil)
	if err != nil {
		return GetPhotoResult{}, err
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return GetPhotoResult{}, fmt.Errorf("store read request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return GetPhotoResult{}, ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return GetPhotoResult{}, fmt.Errorf("store read failed (%d): %s", resp.StatusCode, string(body))
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return GetPhotoResult{}, fmt.Errorf("read store body: %w", err)
	}

	return GetPhotoResult{
		Data:          data,
		ContentType:   meta.ContentType,
		DirCacheHit:   dirHit,
		StoreCacheHit: resp.Header.Get("X-Cache"),
	}, nil
}

// DeletePhoto marks the photo deleted in the Store, MySQL, and Redis.
func (s *Service) DeletePhoto(ctx context.Context, photoID string) error {
	meta, _, err := s.lookupMeta(ctx, photoID)
	if err != nil {
		return err
	}

	delURL := fmt.Sprintf("%s/store/delete?volume_id=%d&offset=%d&photo_id=%s",
		meta.StoreNodeURL, meta.VolumeID, meta.Offset, photoID)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, delURL, nil)
	if err != nil {
		return err
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("store delete request: %w", err)
	}
	resp.Body.Close()

	if err := s.repo.MarkDeleted(ctx, photoID); err != nil {
		return err
	}
	_ = s.redis.Del(ctx, "dir:"+photoID).Err()
	return nil
}

func (s *Service) lookupMeta(ctx context.Context, photoID string) (PhotoMeta, bool, error) {
	if raw, err := s.redis.Get(ctx, "dir:"+photoID).Bytes(); err == nil {
		var meta PhotoMeta
		if json.Unmarshal(raw, &meta) == nil {
			return meta, true, nil
		}
	}

	meta, err := s.repo.GetPhoto(ctx, photoID)
	if err != nil {
		return PhotoMeta{}, false, err
	}
	s.cacheMeta(ctx, meta)
	return meta, false, nil
}

func (s *Service) cacheMeta(ctx context.Context, meta PhotoMeta) {
	if raw, err := json.Marshal(meta); err == nil {
		_ = s.redis.Set(ctx, "dir:"+meta.PhotoID, raw, s.cacheTTL).Err()
	}
}

func newPhotoID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
