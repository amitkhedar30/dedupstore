package manifest

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"time"
)

// Version is the manifest format version.
const Version = 1

// Hash is a SHA-256 chunk fingerprint, stored as hex in JSON.
type Hash [32]byte

func (h Hash) String() string { return hex.EncodeToString(h[:]) }

func (h Hash) MarshalText() ([]byte, error) { return []byte(h.String()), nil }

func (h *Hash) UnmarshalText(b []byte) error {
	if len(b) != 2*len(h) {
		return fmt.Errorf("manifest: hash must be %d hex chars, got %d", 2*len(h), len(b))
	}
	_, err := hex.Decode(h[:], b)
	return err
}

// ChunkRef points at one chunk of a file.
type ChunkRef struct {
	Hash Hash `json:"hash"`
	Size int  `json:"size"`
}

// File is one backed-up file: an ordered list of chunks.
type File struct {
	Path   string     `json:"path"` // slash-separated, relative to the backup root
	Size   int64      `json:"size"`
	Mode   uint32     `json:"mode"` // permission bits only
	Chunks []ChunkRef `json:"chunks"`
}

// Snapshot is an immutable record of a directory tree at one point in time.
type Snapshot struct {
	Version int       `json:"version"`
	ID      string    `json:"id"`
	Created time.Time `json:"created"`
	Files   []File    `json:"files"`
}

// Encode writes the snapshot as compact JSON.
func (s *Snapshot) Encode(w io.Writer) error {
	return json.NewEncoder(w).Encode(s)
}

// Decode reads a snapshot, rejecting unknown fields and versions.
func Decode(r io.Reader) (*Snapshot, error) {
	var s Snapshot
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return nil, fmt.Errorf("manifest: decode: %w", err)
	}
	if s.Version != Version {
		return nil, fmt.Errorf("manifest: unsupported version %d", s.Version)
	}
	return &s, nil
}

// Validate checks that the snapshot is internally consistent and safe to restore.
func (s *Snapshot) Validate() error {
	seen := make(map[string]bool, len(s.Files))
	for _, f := range s.Files {
		native := filepath.FromSlash(f.Path)
		if !filepath.IsLocal(native) {
			return fmt.Errorf("manifest: unsafe path %q", f.Path)
		}
		if filepath.ToSlash(filepath.Clean(native)) != f.Path {
			return fmt.Errorf("manifest: non-canonical path %q", f.Path)
		}
		if seen[f.Path] {
			return fmt.Errorf("manifest: duplicate path %q", f.Path)
		}
		seen[f.Path] = true

		var sum int64
		for _, c := range f.Chunks {
			if c.Size <= 0 {
				return fmt.Errorf("manifest: %s: chunk with non-positive size", f.Path)
			}
			sum += int64(c.Size)
		}
		if sum != f.Size {
			return fmt.Errorf("manifest: %s: chunks add up to %d bytes, file size is %d", f.Path, sum, f.Size)
		}
	}
	return nil
}
