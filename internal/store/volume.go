package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	magicBytes = "HSTK"
	headerSize = 4 + 1 + 8 + 4 // magic(4) + flags(1) + size(8) + crc32(4) = 17 bytes
	flagActive = byte(0)
	flagDelete = byte(1)
)

var (
	ErrDeleted = errors.New("needle is deleted")
	ErrCorrupt = errors.New("needle data is corrupt")
)

// VolumeManager manages append-only binary volume files on disk.
type VolumeManager struct {
	dataDir string
	mu      sync.Mutex
	locks   map[uint64]*sync.RWMutex
}

// NewVolumeManager creates a VolumeManager rooted at dataDir.
func NewVolumeManager(dataDir string) (*VolumeManager, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	return &VolumeManager{
		dataDir: dataDir,
		locks:   make(map[uint64]*sync.RWMutex),
	}, nil
}

func (vm *VolumeManager) getLock(volumeID uint64) *sync.RWMutex {
	vm.mu.Lock()
	defer vm.mu.Unlock()
	if l, ok := vm.locks[volumeID]; ok {
		return l
	}
	l := &sync.RWMutex{}
	vm.locks[volumeID] = l
	return l
}

func (vm *VolumeManager) volumePath(volumeID uint64) string {
	return filepath.Join(vm.dataDir, fmt.Sprintf("volume_%d.dat", volumeID))
}

// Write appends a photo needle to the specified volume and returns its offset and payload size.
func (vm *VolumeManager) Write(volumeID uint64, data []byte) (uint64, uint64, error) {
	lock := vm.getLock(volumeID)
	lock.Lock()
	defer lock.Unlock()

	f, err := os.OpenFile(vm.volumePath(volumeID), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return 0, 0, fmt.Errorf("open volume %d: %w", volumeID, err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return 0, 0, fmt.Errorf("stat volume %d: %w", volumeID, err)
	}
	offset := uint64(info.Size())

	header := make([]byte, headerSize)
	copy(header[0:4], magicBytes)
	header[4] = flagActive
	binary.BigEndian.PutUint64(header[5:13], uint64(len(data)))
	binary.BigEndian.PutUint32(header[13:17], crc32.ChecksumIEEE(data))

	if _, err := f.Write(header); err != nil {
		return 0, 0, fmt.Errorf("write header: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		return 0, 0, fmt.Errorf("write payload: %w", err)
	}
	if err := f.Sync(); err != nil {
		return 0, 0, fmt.Errorf("sync volume: %w", err)
	}

	return offset, uint64(len(data)), nil
}

// Read seeks to offset in the volume, validates the needle header and CRC32, and returns the payload.
func (vm *VolumeManager) Read(volumeID, offset uint64) ([]byte, error) {
	lock := vm.getLock(volumeID)
	lock.RLock()
	defer lock.RUnlock()

	f, err := os.Open(vm.volumePath(volumeID))
	if err != nil {
		return nil, fmt.Errorf("open volume %d: %w", volumeID, err)
	}
	defer f.Close()

	if _, err := f.Seek(int64(offset), io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek offset %d: %w", offset, err)
	}

	header := make([]byte, headerSize)
	if _, err := io.ReadFull(f, header); err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}

	if string(header[0:4]) != magicBytes {
		return nil, ErrCorrupt
	}
	if header[4] == flagDelete {
		return nil, ErrDeleted
	}

	size := binary.BigEndian.Uint64(header[5:13])
	expectedCRC := binary.BigEndian.Uint32(header[13:17])

	data := make([]byte, size)
	if _, err := io.ReadFull(f, data); err != nil {
		return nil, fmt.Errorf("read payload: %w", err)
	}

	if crc32.ChecksumIEEE(data) != expectedCRC {
		return nil, ErrCorrupt
	}
	return data, nil
}

// Delete marks a needle as deleted in-place by updating its flag byte.
func (vm *VolumeManager) Delete(volumeID, offset uint64) error {
	lock := vm.getLock(volumeID)
	lock.Lock()
	defer lock.Unlock()

	f, err := os.OpenFile(vm.volumePath(volumeID), os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("open volume %d: %w", volumeID, err)
	}
	defer f.Close()

	if _, err := f.WriteAt([]byte{flagDelete}, int64(offset+4)); err != nil {
		return fmt.Errorf("mark deleted: %w", err)
	}
	return f.Sync()
}
