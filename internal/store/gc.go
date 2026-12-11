package store

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"time"
)

// DeleteStatus is the result of DeleteOld for one chunk.
type DeleteStatus int

const (
	DeleteDeleted  DeleteStatus = iota // the chunk was old enough and has been removed
	DeleteTooYoung                     // the chunk was modified too recently and was kept
	DeleteMissing                      // there was no such chunk
)

func (s DeleteStatus) String() string {
	switch s {
	case DeleteDeleted:
		return "deleted"
	case DeleteTooYoung:
		return "too young"
	default:
		return "missing"
	}
}

// ErrLeaseExpired means a garbage collection session may no longer delete: its
// lease ran out, or a newer session replaced it.
var ErrLeaseExpired = errors.New("store: the garbage collection lease has expired or was replaced by a newer one")

// leaseState is the node-side limit on garbage collection.
type leaseState struct {
	token   uint64
	expires time.Time
}

// Touch marks chunk h as just used by refreshing its modification time, and
// reports whether the chunk exists. A single Chtimes call both checks and
// refreshes, so a chunk is never reported present without having been refreshed.
//
// Touch and DeleteOld hold the same lock. Either Touch runs first (DeleteOld
// then sees a fresh chunk and keeps it) or DeleteOld runs first (Touch then
// reports the chunk missing and the caller writes it again). There is no third
// outcome in which a chunk is reported present and then deleted.
func (s *Store) Touch(h Hash) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	err := os.Chtimes(s.path(h), now, now)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, os.ErrNotExist):
		return false, nil
	default:
		return false, err
	}
}

// BeginGC starts a garbage collection session and returns its token. DeleteOldLeased
// accepts only the newest token, and only for `lease` after this call, measured
// by this machine's own clock. The limit lives on the node, so it holds even if
// the process that is collecting is paused or stalls.
func (s *Store) BeginGC(lease time.Duration) uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		binary.BigEndian.PutUint64(b[:], uint64(time.Now().UnixNano()))
	}
	token := binary.BigEndian.Uint64(b[:]) | 1 // never zero
	s.mu.Lock()
	s.lease = leaseState{token: token, expires: time.Now().Add(lease)}
	s.mu.Unlock()
	return token
}

// DeleteOldLeased is DeleteOld, allowed only under the current lease.
func (s *Store) DeleteOldLeased(h Hash, minAge time.Duration, token uint64) (DeleteStatus, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if token == 0 || token != s.lease.token || !time.Now().Before(s.lease.expires) {
		return 0, 0, ErrLeaseExpired
	}
	return s.deleteOldLocked(h, minAge)
}

// DeleteOld removes chunk h only if its modification time is at least minAge
// in the past, by this machine's own clock. It does not check a lease, so
// production code uses DeleteOldLeased; this exists for tests.
func (s *Store) DeleteOld(h Hash, minAge time.Duration) (DeleteStatus, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteOldLocked(h, minAge)
}

func (s *Store) deleteOldLocked(h Hash, minAge time.Duration) (DeleteStatus, int64, error) {
	p := s.path(h)
	info, err := os.Stat(p)
	if errors.Is(err, os.ErrNotExist) {
		return DeleteMissing, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	if time.Since(info.ModTime()) < minAge {
		return DeleteTooYoung, 0, nil
	}
	if err := os.Remove(p); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return DeleteMissing, 0, nil
		}
		return 0, 0, err
	}
	return DeleteDeleted, info.Size(), nil
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// List returns up to limit chunk hashes in hash order, strictly after `after`
// (or from the beginning if after is nil), and whether more remain. Temp files
// and quarantined files are not listed.
func (s *Store) List(after *Hash, limit int) ([]Hash, bool, error) {
	if limit <= 0 {
		return nil, false, errors.New("store: List limit must be positive")
	}
	var afterName string
	if after != nil {
		afterName = hex.EncodeToString(after[:])
	}
	dirs, err := os.ReadDir(s.root)
	if err != nil {
		return nil, false, err
	}
	out := make([]Hash, 0, min(limit, 1024))
	for _, d := range dirs {
		dn := d.Name()
		if !d.IsDir() || len(dn) != 2 || !isLowerHex(dn) {
			continue
		}
		if after != nil && dn < afterName[:2] {
			continue
		}
		files, err := os.ReadDir(filepath.Join(s.root, dn))
		if err != nil {
			return nil, false, err
		}
		for _, f := range files {
			name := f.Name()
			if len(name) != 62 || !isLowerHex(name) {
				continue // temp files, quarantined files, anything else
			}
			full := dn + name
			if after != nil && full <= afterName {
				continue
			}
			if len(out) == limit {
				return out, true, nil
			}
			raw, err := hex.DecodeString(full)
			if err != nil {
				continue
			}
			var h Hash
			copy(h[:], raw)
			out = append(out, h)
		}
	}
	return out, false, nil
}
