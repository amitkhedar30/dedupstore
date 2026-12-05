package store

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
)

// Status is the result of verifying one stored chunk.
type Status int

const (
	StatusOK      Status = iota // present and matches its hash
	StatusMissing               // no file for this chunk
	StatusCorrupt               // file exists but its contents do not match the hash
)

func (s Status) String() string {
	switch s {
	case StatusOK:
		return "ok"
	case StatusMissing:
		return "missing"
	default:
		return "corrupt"
	}
}

// Verify re-reads the chunk and checks it against its hash.
func (s *Store) Verify(h Hash) (Status, error) {
	data, err := os.ReadFile(s.path(h))
	if errors.Is(err, os.ErrNotExist) {
		return StatusMissing, nil
	}
	if err != nil {
		return 0, err
	}
	if sha256.Sum256(data) != h {
		return StatusCorrupt, nil
	}
	return StatusOK, nil
}

// Quarantine moves a chunk file aside (to <name>.corrupt) so it is no longer
// served, without deleting the bytes. It does nothing if the file is gone.
func (s *Store) Quarantine(h Hash) error {
	p := s.path(h)
	if err := os.Rename(p, p+".corrupt"); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return syncDir(filepath.Dir(p))
}
