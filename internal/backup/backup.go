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
)

// ErrRunTooLong means a backup ran for at least its MaxDuration, so it refused
// to publish. It is an optional operator limit; safety does not depend on it.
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

// Repo is a backup repository: a chunk store plus a catalog of snapshots
// (published) and pending records (written, not yet published).
type Repo struct {
	root   string // absolute path of the repository, or "" if the catalog is not a directory
	chunks store.ChunkStore
	cat    Catalog

	// snapDir and pendingDir are set only when the catalog is a DirCatalog. They
	// exist so that tests can plant files in it.
	snapDir    string
	pendingDir string

	// Progress, if set, is called about once a second during Backup, and once
	// more with phase "syncing" before the final flush.
	Progress func(phase string, st Stats)

	// MaxDuration is an optional limit: a backup that took at least this long
	// before it started to publish refuses to publish. Zero means no limit.
	// Safety does not depend on it.
	MaxDuration time.Duration

	// Now is the clock Backup uses. nil means the real clock.
	Now func() time.Time
	// BeforePending, AfterPending and BeforePublish, if set, are called at the
	// three points where a backup could be paused for a long time: before its
	// record is written, after it is written, and just before it is promoted.
	// The simulator uses them as seams.
	BeforePending func()
	AfterPending  func()
	BeforePublish func()
	// NewSuffix, if set, supplies the random-looking suffix of snapshot IDs.
	NewSuffix func() string

	afterPendingRead func() // test seam inside LiveForGC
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
	return OpenRepoWithChunks(root, store.LocalChunks{S: local})
}

// OpenRepoWithChunks opens a repository whose snapshots live in dir but whose
// chunks live in cs, for example a cluster of nodes.
func OpenRepoWithChunks(dir string, cs store.ChunkStore) (*Repo, error) {
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	dc, err := OpenDirCatalog(root)
	if err != nil {
		return nil, err
	}
	r := &Repo{root: root, chunks: cs, cat: dc, snapDir: dc.snapDir, pendingDir: dc.pendingDir}
	dc.afterPendingRead = func() {
		if r.afterPendingRead != nil {
			r.afterPendingRead()
		}
	}
	return r, nil
}

// OpenRepoWithCatalog opens a repository whose metadata lives in cat, for example
// a replicated catalog, and whose chunks live in cs.
func OpenRepoWithCatalog(cs store.ChunkStore, cat Catalog) *Repo {
	return &Repo{chunks: cs, cat: cat}
}

// within reports whether child is parent itself or inside it.
func within(parent, child string) bool {
	rel, err := filepath.Rel(parent, child)
	return err == nil && filepath.IsLocal(rel)
}

// Backup stores every regular file under srcDir and returns the new snapshot ID.
//
// Publishing is a protocol, not one write, because garbage collection runs at
// the same time and either process can be paused for any length of time:
//  1. every new chunk is written and made durable (Commit);
//  2. the snapshot is written to pending/, a record that garbage collection
//     treats as live, so from now on its chunks are not collected;
//  3. Pin confirms that every chunk is still held by at least a write quorum
//     of replicas and refreshes those copies; if one is gone, the backup stops;
//  4. the record moves from pending/ to snapshots/ with one atomic rename,
//     which fails if garbage collection expired the record in the meantime.
//
// A failed backup publishes nothing, and nothing is lost: chunks that are
// already stored are not written again when the backup is run again.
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
	if r.root != "" && within(absSrc, r.root) {
		return "", st, fmt.Errorf("backup: repository %s is inside the source directory", r.root)
	}

	batch := r.chunks.NewBatch()
	defer batch.Abort() // removes leftover temp files on early return; no-op after Commit

	snap := &manifest.Snapshot{Version: manifest.Version}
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

	if r.MaxDuration > 0 {
		if elapsed := r.now().Sub(started); elapsed >= r.MaxDuration {
			return "", st, fmt.Errorf("%w: this run took %v, at least the allowed %v; no snapshot was published. Run it again: data already stored is not rewritten",
				ErrRunTooLong, elapsed.Round(time.Millisecond), r.MaxDuration)
		}
	}

	id, err := r.publish(snap)
	if err != nil {
		// On ErrOutcomeUnknown the ID comes back with the error, so the caller can
		// look for that snapshot in the list. For every other error it is empty.
		return id, st, err
	}
	return id, st, nil
}

// publish runs steps 2 to 4 of the protocol described at Backup.
//
// If the catalog cannot say whether the promote happened (ErrOutcomeUnknown), the
// pending record is left alone: removing it could not make the outcome any
// clearer, and leaving it only means garbage collection expires it later, which
// is always safe. The error wraps ErrOutcomeUnknown and comes back with the
// snapshot ID, so the caller can tell the user which snapshot to look for.
//
// A backup therefore has three results: published (nil error), not published
// (any other error), and unknown (ErrOutcomeUnknown). A snapshot that was
// reported unknown and turns out to be published is complete and valid: the
// chunks were pinned before the promote was sent.
func (r *Repo) publish(snap *manifest.Snapshot) (string, error) {
	if r.BeforePending != nil {
		r.BeforePending()
	}
	snap.Created = r.now().UTC() // the pending record's age is counted from here
	if err := r.assignID(snap); err != nil {
		return "", err
	}
	finished := false // published, or the outcome is unknown: do not abort
	defer func() {
		if !finished {
			_ = r.cat.Abort(snap.ID) // an unpublished record must not linger
		}
	}()
	if err := r.cat.PutPending(snap); err != nil {
		if errors.Is(err, ErrOutcomeUnknown) {
			// The record may exist, but the promote was never sent, so it can only
			// ever be expired, never published: report "not published".
			finished = true
			// Not %w: the caller must not read this as "unknown".
			return "", fmt.Errorf("backup: the catalog did not confirm the pending record, so nothing was published: %v", err)
		}
		return "", err
	}
	if r.AfterPending != nil {
		r.AfterPending()
	}

	if err := r.chunks.Pin(snapshotChunks(snap)); err != nil {
		return "", fmt.Errorf("backup: a chunk this snapshot needs is not safely stored, so nothing was published: %w", err)
	}
	if r.BeforePublish != nil {
		r.BeforePublish()
	}

	published, err := r.cat.Promote(snap.ID)
	if published || errors.Is(err, ErrOutcomeUnknown) {
		finished = true
	}
	if err != nil {
		if published {
			return "", fmt.Errorf("backup: snapshot %s was published, but syncing the directories failed: %w", snap.ID, err)
		}
		if errors.Is(err, ErrOutcomeUnknown) {
			return snap.ID, fmt.Errorf("backup: snapshot %s may or may not have been published: %w", snap.ID, err)
		}
		return "", err
	}
	return snap.ID, nil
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

// saveSnapshot assigns an ID and writes the snapshot straight into snapshots/.
// Backup does not use it; it exists for tests.
func (r *Repo) saveSnapshot(s *manifest.Snapshot) (string, error) {
	if err := r.assignID(s); err != nil {
		return "", err
	}
	if _, err := r.writeRecord(r.snapDir, s); err != nil {
		return "", err
	}
	return s.ID, nil
}

// LoadSnapshot reads and validates a snapshot by ID.
func (r *Repo) LoadSnapshot(id string) (*manifest.Snapshot, error) { return r.cat.Get(id) }

// List returns the IDs of all published snapshots, oldest first.
func (r *Repo) List() ([]string, error) { return r.cat.List() }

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
