package backup

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/chunker"
	"github.com/amitkhedar30/dedupstore/internal/manifest"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// CDC parameters. Changing these changes chunk boundaries, so data backed up
// with other values will not dedup against new backups.
const (
	minChunk = 2 << 10
	avgChunk = 8 << 10
	maxChunk = 64 << 10
	// DefaultMaxBackup is how long a backup into a cluster may run before it
	// refuses to publish its snapshot. It is half of the default 24h garbage
	// collection grace period.
	DefaultMaxBackup = 12 * time.Hour
)

// ErrRunTooLong means a backup ran for at least its MaxDuration, so it
// refused to publish a snapshot. Nothing was published and nothing is lost:
// chunks already stored are not rewritten when the backup is run again.
var ErrRunTooLong = errors.New("backup: run exceeded its time limit")

func (r *Repo) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Repo) newSuffix() (string, error) {
	if r.NewSuffix != nil {
		return r.NewSuffix(), nil
	}
	var rnd [4]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(rnd[:]), nil
}

// Repo is a backup repository: a chunk store plus a directory of snapshots.
type Repo struct {
	root    string // absolute path of the repository
	chunks  store.ChunkStore
	snapDir string

	// Progress, if set, is called about once a second during Backup, and once
	// more with phase "syncing" before the final flush.
	Progress func(phase string, st Stats)

	// MaxDuration is how long Backup may run before it refuses to publish its
	// snapshot. Garbage collection is only safe against a running backup if
	// the grace period is at least twice this. Zero means no limit.
	MaxDuration time.Duration

	// Now is the clock Backup uses. nil means the real clock.
	Now func() time.Time
	// BeforePublish, if set, is called after the duration check and just
	// before the snapshot is published. The simulator uses it as a seam.
	BeforePublish func()
	// NewSuffix, if set, supplies the random-looking suffix of snapshot IDs.
	NewSuffix func() string
}

// Stats describes what one Backup call did.
type Stats struct {
	Files        int           // regular files backed up
	Skipped      int           // non-regular entries skipped (symlinks, devices, ...)
	LogicalBytes int64         // total size of the backed-up files
	Chunks       int           // chunks referenced by the snapshot
	NewChunks    int           // chunks actually written (not already stored)
	NewBytes     int64         // bytes actually written
	CommitTime   time.Duration // time spent making new chunks durable
}

// OpenRepo opens (creating if needed) a repository in dir.
// OpenRepo opens (creating if needed) a repository whose chunks are stored
// in a local directory inside dir.
func OpenRepo(dir string) (*Repo, error) {
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	local, err := store.Open(filepath.Join(root, "chunks"))
	if err != nil {
		return nil, err
	}
	r, err := OpenRepoWithChunks(root, store.LocalChunks{S: local})
	if err != nil {
		return nil, err
	}
	r.MaxDuration = 0 // a local repository has no garbage collector, so no time limit applies
	return r, nil
}

// OpenRepoWithChunks opens a repository whose snapshots live in dir but whose
// chunks live in cs, for example a cluster of nodes.
func OpenRepoWithChunks(dir string, cs store.ChunkStore) (*Repo, error) {
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	snapDir := filepath.Join(root, "snapshots")
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		return nil, err
	}
	return &Repo{root: root, chunks: cs, snapDir: snapDir, MaxDuration: DefaultMaxBackup}, nil
}

// within reports whether child is parent itself or inside it.
func within(parent, child string) bool {
	rel, err := filepath.Rel(parent, child)
	return err == nil && filepath.IsLocal(rel)
}

// Backup stores every regular file under srcDir and returns the new snapshot ID.
//
// Order of operations (the crash-safety invariant):
//  1. chunks are written to temp files,
//  2. Commit makes every new chunk durable and visible,
//  3. only then is the snapshot published.
//
// A crash can leave orphan chunks or temp files, but never a snapshot that
// points at missing data.
func (r *Repo) Backup(srcDir string) (string, Stats, error) {
	var st Stats
	started := r.now()
	absSrc, err := filepath.Abs(srcDir)
	if err != nil {
		return "", st, err
	}
	info, err := os.Stat(absSrc)
	if err != nil {
		return "", st, err
	}
	if !info.IsDir() {
		return "", st, fmt.Errorf("backup: %s is not a directory", srcDir)
	}
	if within(absSrc, r.root) {
		return "", st, fmt.Errorf("backup: repository %s is inside the source directory", r.root)
	}

	batch := r.chunks.NewBatch()
	defer batch.Abort() // removes leftover temp files on early return; no-op after Commit

	snap := &manifest.Snapshot{Version: manifest.Version, Created: r.now().UTC()}
	last := time.Now()
	err = filepath.WalkDir(absSrc, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			st.Skipped++
			return nil
		}
		rel, err := filepath.Rel(absSrc, p)
		if err != nil {
			return err
		}
		f, err := r.backupFile(batch, p, rel, &st)
		if err != nil {
			return err
		}
		snap.Files = append(snap.Files, f)
		if r.Progress != nil && time.Since(last) >= time.Second {
			st.NewChunks, st.NewBytes = batch.Written()
			r.Progress("backing up", st)
			last = time.Now()
		}
		return nil
	})
	if err != nil {
		return "", st, err
	}

	if r.Progress != nil {
		st.NewChunks, st.NewBytes = batch.Written()
		r.Progress("syncing", st)
	}
	start := time.Now()
	if err := batch.Commit(); err != nil {
		return "", st, err
	}
	st.CommitTime = time.Since(start)
	st.NewChunks, st.NewBytes = batch.Written() // final, exact counts

	// Chunks this backup found already stored were touched when it checked
	// them, and the new ones were written during the run. Garbage collection
	// only deletes chunks at least one grace period old and stops itself after
	// half of that, so a snapshot is safe to publish only if this run took
	// less than half the grace period.
	if r.MaxDuration > 0 {
		if elapsed := r.now().Sub(started); elapsed >= r.MaxDuration {
			return "", st, fmt.Errorf("%w: this run took %v, at least the allowed %v (half the garbage collection grace period), so chunks it relied on may have been collected; no snapshot was published. Run it again: data already stored is not rewritten",
				ErrRunTooLong, elapsed.Round(time.Millisecond), r.MaxDuration)
		}
	}
	if r.BeforePublish != nil {
		r.BeforePublish()
	}

	// Every chunk is durable by now, so it is safe to publish the snapshot.
	id, err := r.saveSnapshot(snap)
	if err != nil {
		return "", st, err
	}
	return id, st, nil
}

func (r *Repo) backupFile(b store.BatchWriter, path, rel string, st *Stats) (manifest.File, error) {
	f, err := os.Open(path)
	if err != nil {
		return manifest.File{}, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return manifest.File{}, err
	}

	mf := manifest.File{Path: filepath.ToSlash(rel), Mode: uint32(info.Mode().Perm())}
	c := chunker.NewCDC(f, minChunk, avgChunk, maxChunk)
	for {
		ch, err := c.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return manifest.File{}, fmt.Errorf("chunking %s: %w", rel, err)
		}
		if err := b.Add(ch.Hash, ch.Data); err != nil {
			return manifest.File{}, fmt.Errorf("storing chunk of %s: %w", rel, err)
		}
		mf.Chunks = append(mf.Chunks, manifest.ChunkRef{Hash: manifest.Hash(ch.Hash), Size: ch.Size})
		mf.Size += int64(ch.Size) // count bytes actually read, not Stat's size
		st.Chunks++
	}
	st.Files++
	st.LogicalBytes += mf.Size
	return mf, nil
}

// saveSnapshot assigns an ID and atomically writes the snapshot file.
func (r *Repo) saveSnapshot(s *manifest.Snapshot) (string, error) {
	suffix, err := r.newSuffix()
	if err != nil {
		return "", err
	}
	s.ID = s.Created.UTC().Format("20060102T150405Z") + "-" + suffix

	tmp, err := os.CreateTemp(r.snapDir, "*.tmpdedup")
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
	final := filepath.Join(r.snapDir, s.ID+".json")
	if err := os.Rename(tmpName, final); err != nil {
		_ = os.Remove(tmpName)
		return "", err
	}
	if err := syncDir(r.snapDir); err != nil {
		return "", err
	}
	return s.ID, nil
}

// LoadSnapshot reads and validates a snapshot by ID.
func (r *Repo) LoadSnapshot(id string) (*manifest.Snapshot, error) {
	if id == "" || id != filepath.Base(id) {
		return nil, fmt.Errorf("backup: invalid snapshot id %q", id)
	}
	f, err := os.Open(filepath.Join(r.snapDir, id+".json"))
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

// List returns the IDs of all snapshots, oldest first.
func (r *Repo) List() ([]string, error) {
	entries, err := os.ReadDir(r.snapDir)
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

// Restore rebuilds snapshot id under dstDir. It never overwrites existing files.
func (r *Repo) Restore(id, dstDir string) error {
	snap, err := r.LoadSnapshot(id)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return err
	}
	for _, f := range snap.Files {
		if err := r.restoreFile(dstDir, f); err != nil {
			return fmt.Errorf("restore %s: %w", f.Path, err)
		}
	}
	return nil
}

func (r *Repo) restoreFile(dstDir string, f manifest.File) (err error) {
	dst := filepath.Join(dstDir, filepath.FromSlash(f.Path))
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, fs.FileMode(f.Mode).Perm())
	if err != nil {
		return err
	}
	defer func() {
		if cerr := out.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			_ = os.Remove(dst) // we created it (O_EXCL), so removing a partial file is safe
		}
	}()

	var written int64
	for _, c := range f.Chunks {
		data, err := r.chunks.Get(store.Hash(c.Hash)) // verifies the chunk's hash
		if err != nil {
			return err
		}
		if len(data) != c.Size {
			return fmt.Errorf("chunk %s has %d bytes, manifest says %d", c.Hash, len(data), c.Size)
		}
		if _, err := out.Write(data); err != nil {
			return err
		}
		written += int64(len(data))
	}
	if written != f.Size {
		return fmt.Errorf("restored %d bytes, manifest says %d", written, f.Size)
	}
	return out.Sync()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
