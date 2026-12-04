package store

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"strconv"
	"sync"
)

// syncWorkers is how many temp files Commit fsyncs concurrently.
// It can be overridden with DEDUP_SYNC_WORKERS for experiments.
var syncWorkers = envInt("DEDUP_SYNC_WORKERS", 64)

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

// Batch writes many chunks and makes them durable together in Commit.
//
// Invariant: a file with a chunk's final name always has durable contents.
// Put writes to a temp file with no fsync. Commit fsyncs every temp file
// (concurrently), then renames them all into place, then fsyncs each
// directory once. A crash before Commit completes leaves only *.tmpdedup
// files, never a final-named chunk with missing data.
//
// A Batch is not safe for concurrent use.
type Batch struct {
	s       *Store
	pending map[Hash]string // chunk hash -> temp file path
	order   []Hash          // insertion order, so Commit is deterministic
}

// NewBatch starts a new batch of chunk writes.
func (s *Store) NewBatch() *Batch {
	return &Batch{s: s, pending: make(map[Hash]string)}
}

// Put adds a chunk to the batch. It returns true if the chunk is new and
// false if it already exists in the store or earlier in this batch.
// The chunk is not visible (Has/Get) until Commit returns.
func (b *Batch) Put(h Hash, data []byte) (bool, error) {
	if sha256.Sum256(data) != h {
		return false, ErrHashMismatch
	}
	if _, ok := b.pending[h]; ok {
		return false, nil
	}
	exists, err := b.s.Has(h)
	if err != nil {
		return false, err
	}
	if exists {
		return false, nil
	}

	dir := filepath.Dir(b.s.path(h))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return false, err
	}
	tmp, err := os.CreateTemp(dir, "*.tmpdedup")
	if err != nil {
		return false, err
	}
	name := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(name)
		return false, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(name)
		return false, err
	}
	b.pending[h] = name
	b.order = append(b.order, h)
	return true, nil
}

// Commit makes every chunk in the batch durable and visible.
func (b *Batch) Commit() error {
	// 1. Make all data durable while still under temp names.
	paths := make([]string, len(b.order))
	for i, h := range b.order {
		paths[i] = b.pending[h]
	}
	if err := syncAll(paths, syncWorkers); err != nil {
		return err
	}
	// 2. Publish under the final names.
	dirs := make(map[string]struct{})
	for _, h := range b.order {
		final := b.s.path(h)
		if err := os.Rename(b.pending[h], final); err != nil {
			return err
		}
		dirs[filepath.Dir(final)] = struct{}{}
	}
	// 3. Make the renames durable, once per directory.
	for d := range dirs {
		if err := syncDir(d); err != nil {
			return err
		}
	}
	b.pending = make(map[Hash]string)
	b.order = nil
	return nil
}

// Abort deletes any temp files not yet committed. It is safe to call after
// a successful Commit (it does nothing) and on every error path.
func (b *Batch) Abort() {
	for _, tmp := range b.pending {
		_ = os.Remove(tmp) // already-renamed chunks no longer exist under this name
	}
	b.pending = make(map[Hash]string)
	b.order = nil
}

// syncAll fsyncs every path using up to `workers` goroutines. It returns the
// first error, but only after all workers have finished, so no goroutine is
// left running when it returns.
func syncAll(paths []string, workers int) error {
	if workers < 1 {
		workers = 1
	}
	jobs := make(chan string)
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for p := range jobs {
				if err := syncFile(p); err != nil {
					mu.Lock()
					if first == nil {
						first = err
					}
					mu.Unlock()
				}
			}
		}()
	}
	for _, p := range paths {
		jobs <- p
	}
	close(jobs)
	wg.Wait()
	return first
}

func syncFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
