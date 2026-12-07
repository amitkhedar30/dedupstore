package backup

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/manifest"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// ErrPendingExpired means garbage collection removed a backup's pending record
// while the backup was waiting, so the backup could not publish. Nothing is lost:
// run the backup again.
var ErrPendingExpired = errors.New("backup: the snapshot's pending record expired before it could be published")

// snapshotChunks returns the distinct chunks a snapshot references.
func snapshotChunks(s *manifest.Snapshot) []store.Hash {
	seen := make(map[store.Hash]struct{})
	var out []store.Hash
	for _, f := range s.Files {
		for _, c := range f.Chunks {
			h := store.Hash(c.Hash)
			if _, ok := seen[h]; !ok {
				seen[h] = struct{}{}
				out = append(out, h)
			}
		}
	}
	return out
}

// assignID gives the snapshot its ID, derived from its creation time.
func (r *Repo) assignID(s *manifest.Snapshot) error {
	suffix, err := r.newSuffix()
	if err != nil {
		return err
	}
	s.ID = s.Created.UTC().Format("20060102T150405Z") + "-" + suffix
	return nil
}

// writeRecord writes the snapshot into dir atomically: a temp file, synced,
// then renamed. If only the final directory sync fails, the path is still returned.
func (r *Repo) writeRecord(dir string, s *manifest.Snapshot) (string, error) {
	tmp, err := os.CreateTemp(dir, "*.tmpdedup")
	if err != nil {
		return "", err
	}
	tmpName := tmp.Name()
	fail := func(err error) (string, error) {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return "", err
	}
	if err := s.Encode(tmp); err != nil {
		return fail(err)
	}
	if err := tmp.Sync(); err != nil {
		return fail(err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return "", err
	}
	final := filepath.Join(dir, s.ID+".json")
	if err := os.Rename(tmpName, final); err != nil {
		_ = os.Remove(tmpName)
		return "", err
	}
	if err := syncDir(dir); err != nil {
		return final, err
	}
	return final, nil
}

// promote publishes a pending record with one atomic rename. It reports whether
// the rename happened. It fails with ErrPendingExpired if the record is gone.
func (r *Repo) promote(id string) (bool, error) {
	from := filepath.Join(r.pendingDir, id+".json")
	to := filepath.Join(r.snapDir, id+".json")
	if err := os.Rename(from, to); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, fmt.Errorf("%w: garbage collection removed the record of %s while the backup was waiting", ErrPendingExpired, id)
		}
		return false, err
	}
	if err := syncDir(r.snapDir); err != nil {
		return true, err
	}
	if err := syncDir(r.pendingDir); err != nil {
		return true, err
	}
	return true, nil
}

// idsIn lists the IDs of the *.json records in dir.
func idsIn(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, e := range entries {
		if name := e.Name(); !e.IsDir() && strings.HasSuffix(name, ".json") {
			ids = append(ids, strings.TrimSuffix(name, ".json"))
		}
	}
	return ids, nil
}

// PendingIDs returns the IDs of records that are written but not yet published.
func (r *Repo) PendingIDs() ([]string, error) { return idsIn(r.pendingDir) }

// loadRecord reads and validates a record from dir. A missing file is returned
// as the plain os error so callers can tell it from a corrupt one.
func (r *Repo) loadRecord(dir, id string) (*manifest.Snapshot, error) {
	f, err := os.Open(filepath.Join(dir, id+".json"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	s, err := manifest.Decode(f)
	if err != nil {
		return nil, err
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return s, nil
}

// expirePending removes pending records older than ttl, by now. It does nothing
// if ttl is not positive. A backup whose record is removed cannot publish.
func (r *Repo) expirePending(now time.Time, ttl time.Duration) (int, error) {
	if ttl <= 0 {
		return 0, nil
	}
	ids, err := idsIn(r.pendingDir)
	if err != nil {
		return 0, err
	}
	expired := 0
	for _, id := range ids {
		s, err := r.loadRecord(r.pendingDir, id)
		if errors.Is(err, os.ErrNotExist) {
			continue // promoted or removed meanwhile
		}
		if err != nil {
			return expired, fmt.Errorf("pending record %s: %w", id, err)
		}
		if now.Sub(s.Created) < ttl {
			continue
		}
		if err := os.Remove(filepath.Join(r.pendingDir, id+".json")); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue // promoted just now: it is published, and will be read as such
			}
			return expired, err
		}
		expired++
	}
	return expired, nil
}

// LiveForGC returns every chunk that garbage collection must keep, and how many
// pending records it expired (ttl <= 0 expires none, which is what a dry run
// does). Pending records are read first and published snapshots second, so a
// record that is promoted in between is still seen, in one place or the other.
// A record or snapshot that cannot be read is an error: GC must never treat
// something unreadable as referencing nothing.
func (r *Repo) LiveForGC(now time.Time, ttl time.Duration) ([]store.Hash, int, error) {
	expired, err := r.expirePending(now, ttl)
	if err != nil {
		return nil, expired, err
	}
	seen := make(map[store.Hash]struct{})
	var out []store.Hash
	add := func(s *manifest.Snapshot) {
		for _, h := range snapshotChunks(s) {
			if _, ok := seen[h]; !ok {
				seen[h] = struct{}{}
				out = append(out, h)
			}
		}
	}

	pending, err := idsIn(r.pendingDir)
	if err != nil {
		return nil, expired, err
	}
	for _, id := range pending {
		s, err := r.loadRecord(r.pendingDir, id)
		if errors.Is(err, os.ErrNotExist) {
			continue // promoted or removed since the listing
		}
		if err != nil {
			return nil, expired, fmt.Errorf("pending record %s: %w", id, err)
		}
		add(s)
	}

	if r.afterPendingRead != nil {
		r.afterPendingRead()
	}

	published, err := r.List()
	if err != nil {
		return nil, expired, err
	}
	for _, id := range published {
		s, err := r.LoadSnapshot(id)
		if err != nil {
			return nil, expired, fmt.Errorf("snapshot %s: %w", id, err)
		}
		add(s)
	}
	return out, expired, nil
}
