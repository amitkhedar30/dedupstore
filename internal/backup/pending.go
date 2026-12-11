package backup

import (
	"errors"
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

// writeRecord writes the snapshot into dir atomically. It is only meaningful for
// a repository whose catalog is a DirCatalog, and exists for tests.
func (r *Repo) writeRecord(dir string, s *manifest.Snapshot) (string, error) {
	return writeRecord(dir, s)
}

// promote publishes a pending record. See Catalog.Promote.
func (r *Repo) promote(id string) (bool, error) { return r.cat.Promote(id) }

// PendingIDs returns the IDs of records that are written but not yet published.
func (r *Repo) PendingIDs() ([]string, error) { return r.cat.PendingIDs() }

// LiveForGC returns every chunk that garbage collection must keep, and how many
// pending records it expired (ttl <= 0 expires none, which is what a dry run
// does). A record or snapshot that cannot be read is an error: GC must never treat
// something unreadable as referencing nothing. Which records are seen, and in what
// order, is the catalog's contract (see Catalog.ExpireAndRead).
func (r *Repo) LiveForGC(now time.Time, ttl time.Duration) ([]store.Hash, int, error) {
	seen := make(map[store.Hash]struct{})
	var out []store.Hash
	expired, err := r.cat.ExpireAndRead(now, ttl, func(s *manifest.Snapshot) error {
		for _, h := range snapshotChunks(s) {
			if _, ok := seen[h]; !ok {
				seen[h] = struct{}{}
				out = append(out, h)
			}
		}
		return nil
	})
	if err != nil {
		return nil, expired, err
	}
	return out, expired, nil
}
