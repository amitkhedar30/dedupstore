package backup

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/manifest"
)

// DirCatalog keeps a repository's metadata as JSON files in two directories on
// one machine: snapshots/ (published) and pending/. Promote is one atomic rename.
type DirCatalog struct {
	snapDir    string
	pendingDir string

	afterPendingRead func() // test seam inside ExpireAndRead
}

var _ Catalog = (*DirCatalog)(nil)

// OpenDirCatalog opens (creating if needed) the catalog stored under root.
func OpenDirCatalog(root string) (*DirCatalog, error) {
	c := &DirCatalog{
		snapDir:    filepath.Join(root, "snapshots"),
		pendingDir: filepath.Join(root, "pending"),
	}
	for _, d := range []string{c.snapDir, c.pendingDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// writeRecord writes the snapshot into dir atomically: a temp file, synced,
// then renamed. If only the final directory sync fails, the path is still returned.
func writeRecord(dir string, s *manifest.Snapshot) (string, error) {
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

// PutPending implements Catalog.
func (c *DirCatalog) PutPending(s *manifest.Snapshot) error {
	_, err := writeRecord(c.pendingDir, s)
	return err
}

// Promote implements Catalog with one atomic rename.
func (c *DirCatalog) Promote(id string) (bool, error) {
	from := filepath.Join(c.pendingDir, id+".json")
	to := filepath.Join(c.snapDir, id+".json")
	if err := os.Rename(from, to); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, fmt.Errorf("%w: garbage collection removed the record of %s while the backup was waiting", ErrPendingExpired, id)
		}
		return false, err
	}
	if err := syncDir(c.snapDir); err != nil {
		return true, err
	}
	if err := syncDir(c.pendingDir); err != nil {
		return true, err
	}
	return true, nil
}

// Abort implements Catalog.
func (c *DirCatalog) Abort(id string) error {
	if id == "" || id != filepath.Base(id) {
		return fmt.Errorf("backup: invalid snapshot id %q", id)
	}
	if err := os.Remove(filepath.Join(c.pendingDir, id+".json")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// Delete implements Catalog.
func (c *DirCatalog) Delete(id string) error {
	if id == "" || id != filepath.Base(id) {
		return fmt.Errorf("backup: invalid snapshot id %q", id)
	}
	err := os.Remove(filepath.Join(c.snapDir, id+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("backup: snapshot %q not found", id)
	}
	if err != nil {
		return err
	}
	return syncDir(c.snapDir)
}

// Get implements Catalog.
func (c *DirCatalog) Get(id string) (*manifest.Snapshot, error) {
	if id == "" || id != filepath.Base(id) {
		return nil, fmt.Errorf("backup: invalid snapshot id %q", id)
	}
	f, err := os.Open(filepath.Join(c.snapDir, id+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("backup: snapshot %q not found", id)
	}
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

// List implements Catalog.
func (c *DirCatalog) List() ([]string, error) {
	entries, err := os.ReadDir(c.snapDir)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, e := range entries {
		if name := e.Name(); strings.HasSuffix(name, ".json") {
			ids = append(ids, strings.TrimSuffix(name, ".json"))
		}
	}
	return ids, nil
}

// PendingIDs implements Catalog.
func (c *DirCatalog) PendingIDs() ([]string, error) { return idsIn(c.pendingDir) }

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

// loadRecord reads and validates a record from dir. A missing file is returned
// as the plain os error so callers can tell it from a corrupt one.
func loadRecord(dir, id string) (*manifest.Snapshot, error) {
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
func (c *DirCatalog) expirePending(now time.Time, ttl time.Duration) (int, error) {
	if ttl <= 0 {
		return 0, nil
	}
	ids, err := idsIn(c.pendingDir)
	if err != nil {
		return 0, err
	}
	expired := 0
	for _, id := range ids {
		s, err := loadRecord(c.pendingDir, id)
		if errors.Is(err, os.ErrNotExist) {
			continue // promoted or removed meanwhile
		}
		if err != nil {
			return expired, fmt.Errorf("pending record %s: %w", id, err)
		}
		if now.Sub(s.Created) < ttl {
			continue
		}
		if err := os.Remove(filepath.Join(c.pendingDir, id+".json")); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue // promoted just now: it is published, and will be read as such
			}
			return expired, err
		}
		expired++
	}
	return expired, nil
}

// ExpireAndRead implements Catalog. Pending records are read first and published
// snapshots second, so a record that is promoted in between is still seen, in one
// place or the other.
func (c *DirCatalog) ExpireAndRead(now time.Time, ttl time.Duration, visit func(*manifest.Snapshot) error) (int, error) {
	expired, err := c.expirePending(now, ttl)
	if err != nil {
		return expired, err
	}

	pending, err := idsIn(c.pendingDir)
	if err != nil {
		return expired, err
	}
	for _, id := range pending {
		s, err := loadRecord(c.pendingDir, id)
		if errors.Is(err, os.ErrNotExist) {
			continue // promoted or removed since the listing
		}
		if err != nil {
			return expired, fmt.Errorf("pending record %s: %w", id, err)
		}
		if err := visit(s); err != nil {
			return expired, err
		}
	}

	if c.afterPendingRead != nil {
		c.afterPendingRead()
	}

	published, err := c.List()
	if err != nil {
		return expired, err
	}
	for _, id := range published {
		s, err := c.Get(id)
		if err != nil {
			return expired, fmt.Errorf("snapshot %s: %w", id, err)
		}
		if err := visit(s); err != nil {
			return expired, err
		}
	}
	return expired, nil
}
