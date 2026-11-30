package directory

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

var ErrNotFound = errors.New("photo not found")

// Volume represents a writable storage volume on a Photo Store node.
type Volume struct {
	VolumeID     uint64
	StoreNodeURL string
}

// PhotoMeta holds directory metadata for a stored photo.
type PhotoMeta struct {
	PhotoID      string `json:"photo_id"`
	VolumeID     uint64 `json:"volume_id"`
	StoreNodeURL string `json:"store_node_url"`
	Offset       uint64 `json:"offset"`
	Size         uint64 `json:"size"`
	ContentType  string `json:"content_type"`
	IsDeleted    bool   `json:"is_deleted"`
}

// Repo handles MySQL persistence for the Directory service.
type Repo struct {
	db *sql.DB
}

// NewRepo creates a MySQL-backed Directory repository.
func NewRepo(db *sql.DB) *Repo {
	return &Repo{db: db}
}

// GetWritableVolume returns an active writable volume.
func (r *Repo) GetWritableVolume(ctx context.Context) (Volume, error) {
	var v Volume
	err := r.db.QueryRowContext(ctx,
		`SELECT volume_id, store_node_url FROM volumes WHERE is_writable = TRUE ORDER BY current_size ASC LIMIT 1`,
	).Scan(&v.VolumeID, &v.StoreNodeURL)
	if err != nil {
		return Volume{}, fmt.Errorf("get writable volume: %w", err)
	}
	return v, nil
}

// SavePhoto inserts photo metadata and updates the volume's current_size.
func (r *Repo) SavePhoto(ctx context.Context, m PhotoMeta) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	_, err = tx.ExecContext(ctx,
		`INSERT INTO photos (photo_id, volume_id, offset, size, content_type) VALUES (?, ?, ?, ?, ?)`,
		m.PhotoID, m.VolumeID, m.Offset, m.Size, m.ContentType,
	)
	if err != nil {
		return fmt.Errorf("insert photo: %w", err)
	}

	_, err = tx.ExecContext(ctx,
		`UPDATE volumes SET current_size = current_size + ? WHERE volume_id = ?`,
		m.Size, m.VolumeID,
	)
	if err != nil {
		return fmt.Errorf("update volume size: %w", err)
	}

	return tx.Commit()
}

// GetPhoto fetches photo metadata and its store node URL.
func (r *Repo) GetPhoto(ctx context.Context, photoID string) (PhotoMeta, error) {
	var m PhotoMeta
	err := r.db.QueryRowContext(ctx,
		`SELECT p.photo_id, p.volume_id, v.store_node_url, p.offset, p.size, p.content_type, p.is_deleted
		 FROM photos p
		 JOIN volumes v ON p.volume_id = v.volume_id
		 WHERE p.photo_id = ?`,
		photoID,
	).Scan(&m.PhotoID, &m.VolumeID, &m.StoreNodeURL, &m.Offset, &m.Size, &m.ContentType, &m.IsDeleted)
	if errors.Is(err, sql.ErrNoRows) {
		return PhotoMeta{}, ErrNotFound
	}
	if err != nil {
		return PhotoMeta{}, fmt.Errorf("query photo: %w", err)
	}
	return m, nil
}

// MarkDeleted soft-deletes a photo in MySQL.
func (r *Repo) MarkDeleted(ctx context.Context, photoID string) error {
	res, err := r.db.ExecContext(ctx, `UPDATE photos SET is_deleted = TRUE WHERE photo_id = ?`, photoID)
	if err != nil {
		return fmt.Errorf("mark deleted: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}
