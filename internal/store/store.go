package store

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

var (
	// ErrNotFound means no chunk with that hash is stored.
	ErrNotFound = errors.New("store: chunk not found")
	// ErrHashMismatch means data given to Put does not match the hash.
	ErrHashMismatch = errors.New("store: data does not match its hash")
	// ErrCorrupt means a stored chunk no longer matches its hash.
	ErrCorrupt = errors.New("store: stored chunk is corrupt")
)

// Hash is a SHA-256 chunk fingerprint.
type Hash = [32]byte

// Store keeps chunks on disk, one file per chunk, named by hash.
type Store struct {
	root string

	// mu makes "refresh this chunk's modification time" (Touch) and "delete
	// this chunk if it is old enough" (DeleteOld) atomic with respect to each
	// other. See gc.go.
	mu    sync.Mutex
	lease leaseState // the current garbage collection lease, guarded by mu
}

// Open opens (creating if needed) a chunk store rooted at dir.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Store{root: dir}, nil
}

func (s *Store) path(h Hash) string {
	name := hex.EncodeToString(h[:])
	return filepath.Join(s.root, name[:2], name[2:])
}

// Has reports whether a chunk with hash h is stored.
func (s *Store) Has(h Hash) (bool, error) {
	_, err := os.Stat(s.path(h))
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, err
}

// Put stores data under hash h. It returns true if the chunk was newly
// written and false if it already existed (the dedup case).
// If two goroutines Put the same new chunk at once, both may report true;
// the stored file is still correct because both write identical bytes.
func (s *Store) Put(h Hash, data []byte) (bool, error) {
	if sha256.Sum256(data) != h {
		return false, ErrHashMismatch
	}
	exists, err := s.Has(h)
	if err != nil {
		return false, err
	}
	if exists {
		return false, nil
	}

	final := s.path(h)
	dir := filepath.Dir(final)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return false, err
	}

	// Write to a temp file in the same directory, then rename atomically.
	tmp, err := os.CreateTemp(dir, "*.tmpdedup")
	if err != nil {
		return false, err
	}
	tmpName := tmp.Name()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return false, err
	}
	if err := tmp.Sync(); err != nil { // data durable before it becomes visible
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return false, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return false, err
	}
	if err := os.Rename(tmpName, final); err != nil {
		_ = os.Remove(tmpName)
		return false, err
	}
	if err := syncDir(dir); err != nil { // make the rename durable
		return false, err
	}
	return true, nil
}

// Get returns the chunk stored under h, verifying its integrity.
func (s *Store) Get(h Hash) ([]byte, error) {
	data, err := os.ReadFile(s.path(h))
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if sha256.Sum256(data) != h {
		return nil, fmt.Errorf("%w: %x", ErrCorrupt, h[:8])
	}
	return data, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
