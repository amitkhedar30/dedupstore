package cluster

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// List and DeleteOld on the test wrapper honour the "node is down" switch.
func (f *flaky) List(after *store.Hash, limit int) ([]store.Hash, bool, error) {
	if f.isDown() {
		return nil, false, errDown
	}
	return f.Node.List(after, limit)
}

func (f *flaky) BeginGC(lease time.Duration) (uint64, error) {
	if f.isDown() {
		return 0, errDown
	}
	return f.Node.BeginGC(lease)
}

func (f *flaky) DeleteOld(hs []store.Hash, minAge time.Duration, token uint64) ([]store.DeleteStatus, int64, error) {
	if f.isDown() {
		return nil, 0, errDown
	}
	return f.Node.DeleteOld(hs, minAge, token)
}

// backdateDir makes every file under dir look `age` old.
func backdateDir(t *testing.T, dir string, age time.Duration) {
	t.Helper()
	old := time.Now().Add(-age)
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		return os.Chtimes(p, old, old)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func backdateAll(t *testing.T, tc *testCluster, age time.Duration) {
	t.Helper()
	for _, dir := range tc.dirOf {
		backdateDir(t, dir, age)
	}
}

// backdateChunks makes the given chunks look `age` old on every node that has them.
func backdateChunks(t *testing.T, dirs []string, hs []store.Hash, age time.Duration) {
	t.Helper()
	old := time.Now().Add(-age)
	for _, dir := range dirs {
		for _, h := range hs {
			err := os.Chtimes(chunkPath(dir, h), old, old)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
		}
	}
}

func gcWith(tc *testCluster, live []store.Hash, opt GCOptions) (GCReport, error) {
	return tc.cl.GC(func() ([]store.Hash, error) { return live, nil }, opt)
}

func TestGCDeletesOldUnreferencedChunks(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	liveBlobs := makeBlobs(80, 100, 4096)
	garbageBlobs := makeBlobs(81, 100, 4096)
	all := append(append([][]byte{}, liveBlobs...), garbageBlobs...)
	if _, err := putAll(tc.cl, all); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)

	live := hashesOf(liveBlobs)
	rep, err := gcWith(tc, live, GCOptions{Grace: time.Hour, Delete: true})
	if err != nil {
		t.Fatal(err)
	}
	if rep.LiveChunks != 100 || rep.Scanned != 600 || rep.Garbage != 300 || rep.Deleted != 300 ||
		rep.TooYoung != 0 || rep.Gone != 0 || rep.FreedBytes != 300*4096 || rep.Problems() {
		t.Fatalf("report: %+v", rep)
	}
	for i, h := range live {
		if c := copies(tc, h); c != 3 {
			t.Fatalf("live chunk %d has %d copies after GC, want 3", i, c)
		}
	}
	for i, h := range hashesOf(garbageBlobs) {
		if c := copies(tc, h); c != 0 {
			t.Fatalf("garbage chunk %d still has %d copies", i, c)
		}
	}
}

func TestGCDryRunChangesNothing(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	liveBlobs := makeBlobs(82, 50, 4096)
	garbageBlobs := makeBlobs(83, 50, 4096)
	if _, err := putAll(tc.cl, append(append([][]byte{}, liveBlobs...), garbageBlobs...)); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)

	rep, err := gcWith(tc, hashesOf(liveBlobs), GCOptions{Grace: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Garbage != 150 || rep.Deleted != 0 || rep.FreedBytes != 0 {
		t.Fatalf("report: %+v", rep)
	}
	for i, h := range hashesOf(garbageBlobs) {
		if c := copies(tc, h); c != 3 {
			t.Fatalf("a dry run removed copies: chunk %d has %d, want 3", i, c)
		}
	}
}

func TestGCKeepsYoungChunks(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(84, 100, 4096)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	// Nothing is backdated: every chunk was written just now.
	rep, err := gcWith(tc, nil, GCOptions{Grace: time.Hour, Delete: true, Force: true})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Garbage != 300 || rep.TooYoung != 300 || rep.Deleted != 0 {
		t.Fatalf("report: %+v", rep)
	}
	for i, h := range hashesOf(blobs) {
		if c := copies(tc, h); c != 3 {
			t.Fatalf("a young chunk was deleted: chunk %d has %d copies", i, c)
		}
	}
}

// An unreadable snapshot must never be treated as "references nothing".
func TestGCAbortsWhenLiveSetCannotBeLoaded(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(85, 50, 4096)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)

	broken := errors.New("snapshot is unreadable")
	rep, err := tc.cl.GC(func() ([]store.Hash, error) { return nil, broken }, GCOptions{Grace: time.Hour, Delete: true, Force: true})
	if !errors.Is(err, broken) {
		t.Fatalf("got %v, want the load error", err)
	}
	if rep.Deleted != 0 {
		t.Fatalf("report: %+v", rep)
	}
	for i, h := range hashesOf(blobs) {
		if c := copies(tc, h); c != 3 {
			t.Fatalf("chunk %d has %d copies, want 3", i, c)
		}
	}
}

// An empty live set usually means the wrong repository, not "delete everything".
func TestGCRefusesEmptyLiveSetWithoutForce(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(86, 50, 4096)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)

	if _, err := gcWith(tc, nil, GCOptions{Grace: time.Hour, Delete: true}); err == nil {
		t.Fatal("expected GC to refuse an empty live set")
	}
	for i, h := range hashesOf(blobs) {
		if c := copies(tc, h); c != 3 {
			t.Fatalf("chunk %d has %d copies after a refused GC, want 3", i, c)
		}
	}

	rep, err := gcWith(tc, nil, GCOptions{Grace: time.Hour, Delete: true, Force: true})
	if err != nil || rep.Deleted != 150 {
		t.Fatalf("forced GC: %+v err=%v, want 150 deleted", rep, err)
	}
}

func TestGCReportsNodeThatIsDown(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	liveBlobs := makeBlobs(87, 50, 4096)
	garbageBlobs := makeBlobs(88, 150, 4096)
	if _, err := putAll(tc.cl, append(append([][]byte{}, liveBlobs...), garbageBlobs...)); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)

	garbage := hashesOf(garbageBlobs)
	onNode0 := 0
	for _, h := range garbage {
		if ok, _ := tc.stores[0].Has(h); ok {
			onNode0++
		}
	}
	tc.flaky[0].setDown(true)

	rep, err := gcWith(tc, hashesOf(liveBlobs), GCOptions{Grace: time.Hour, Delete: true})
	if err != nil {
		t.Fatal(err)
	}
	if rep.NodeErrors["node0"] == nil || len(rep.NodeErrors) != 1 || !rep.Problems() {
		t.Fatalf("NodeErrors = %v, want exactly node0", rep.NodeErrors)
	}
	if rep.Deleted != 450-onNode0 {
		t.Fatalf("deleted %d copies, want %d", rep.Deleted, 450-onNode0)
	}
	after0 := 0
	for _, h := range garbage {
		for i := 1; i < 5; i++ {
			if ok, _ := tc.stores[i].Has(h); ok {
				t.Fatalf("a garbage copy survived on node%d", i)
			}
		}
		if ok, _ := tc.stores[0].Has(h); ok {
			after0++
		}
	}
	if after0 != onNode0 {
		t.Fatalf("node0 (down) has %d garbage copies, want it untouched at %d", after0, onNode0)
	}
	for i, h := range hashesOf(liveBlobs) {
		if c := copies(tc, h); c != 3 {
			t.Fatalf("live chunk %d has %d copies, want 3", i, c)
		}
	}
}

// If GC runs longer than half the grace period it must stop sweeping.
func TestGCStopsWhenItRunsTooLong(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(89, 50, 4096)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)

	base := time.Now()
	var calls atomic.Int64
	oldNow := now
	now = func() time.Time {
		if calls.Add(1) == 1 {
			return base // the mark
		}
		return base.Add(time.Hour) // every later check: past the half-grace deadline
	}
	defer func() { now = oldNow }()

	rep, err := tc.cl.GC(func() ([]store.Hash, error) { return nil, nil }, GCOptions{Grace: time.Hour, Delete: true, Force: true})
	if !errors.Is(err, ErrGCTooSlow) {
		t.Fatalf("got %v, want ErrGCTooSlow", err)
	}
	if rep.Deleted != 0 {
		t.Fatalf("a GC past its deadline deleted %d copies", rep.Deleted)
	}
	for i, h := range hashesOf(blobs) {
		if c := copies(tc, h); c != 3 {
			t.Fatalf("chunk %d has %d copies, want 3", i, c)
		}
	}
}

// The race the design exists for, in one fixed interleaving. A chunk is old and
// unreferenced when GC marks. Before the sweep, a backup finds it already
// stored and relies on it. The sweep must keep it.
func TestGCKeepsChunkThatABackupTouchedAfterMark(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	data := randBytes(90, 4096)
	h := sha256.Sum256(data)
	if _, err := putAll(tc.cl, [][]byte{data}); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)

	loadLive := func() ([]store.Hash, error) {
		created, err := putAll(tc.cl, [][]byte{data}) // the backup's existence check touches all copies
		if err != nil {
			return nil, err
		}
		if created != 0 {
			return nil, fmt.Errorf("the backup rewrote a chunk that was already stored")
		}
		// The snapshot that references the chunk is published after the mark,
		// so GC does not see it.
		return nil, nil
	}
	rep, err := tc.cl.GC(loadLive, GCOptions{Grace: time.Hour, Delete: true, Force: true})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Deleted != 0 || rep.TooYoung != 3 {
		t.Fatalf("report: %+v, want 3 kept as too young", rep)
	}
	got, err := tc.cl.Get(h)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("the chunk the backup relies on is gone: %v", err)
	}
	if c := copies(tc, h); c != 3 {
		t.Fatalf("chunk has %d copies, want 3", c)
	}
}

// The other ordering: GC deletes first. A later backup must see the chunk as
// missing and store it again.
func TestBackupRewritesChunkThatGCDeleted(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	data := randBytes(91, 4096)
	h := sha256.Sum256(data)
	if _, err := putAll(tc.cl, [][]byte{data}); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)

	rep, err := gcWith(tc, nil, GCOptions{Grace: time.Hour, Delete: true, Force: true})
	if err != nil || rep.Deleted != 3 {
		t.Fatalf("GC: %+v err=%v, want 3 deleted", rep, err)
	}
	created, err := putAll(tc.cl, [][]byte{data})
	if err != nil || created != 1 {
		t.Fatalf("backup after GC: created=%d err=%v, want 1", created, err)
	}
	if c := copies(tc, h); c != 3 {
		t.Fatalf("chunk has %d copies after the backup, want 3", c)
	}
	got, err := tc.cl.Get(h)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Get after rewrite failed: %v", err)
	}
}

// Real backups and a real snapshot deletion: only chunks used by no remaining
// snapshot are removed, and the remaining snapshot restores byte for byte.
func TestGCEndToEndWithBackupsAndRestore(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	src := t.TempDir()
	keep := randBytes(1, 600<<10)
	gone := randBytes(2, 600<<10)
	writeFiles(t, src, map[string][]byte{"keep.bin": keep, "gone.bin": gone})

	repo, err := backup.OpenRepoWithChunks(filepath.Join(t.TempDir(), "meta"), tc.cl)
	if err != nil {
		t.Fatal(err)
	}
	id1, _, err := repo.Backup(src)
	if err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(filepath.Join(src, "gone.bin")); err != nil {
		t.Fatal(err)
	}
	added := randBytes(3, 300<<10)
	writeFiles(t, src, map[string][]byte{"added.bin": added})
	id2, _, err := repo.Backup(src)
	if err != nil {
		t.Fatal(err)
	}

	snap1, err := repo.LoadSnapshot(id1)
	if err != nil {
		t.Fatal(err)
	}
	var goneHashes []store.Hash
	for _, f := range snap1.Files {
		if f.Path == "gone.bin" {
			for _, c := range f.Chunks {
				goneHashes = append(goneHashes, store.Hash(c.Hash))
			}
		}
	}
	if len(goneHashes) == 0 {
		t.Fatal("gone.bin has no chunks")
	}

	if err := repo.DeleteSnapshot(id1); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)

	rep, err := tc.cl.GC(repo.ChunkHashes, GCOptions{Grace: time.Hour, Delete: true})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Deleted != 3*len(goneHashes) || rep.FreedBytes != int64(3*(600<<10)) || rep.Problems() {
		t.Fatalf("report: %+v, want %d copies and %d bytes freed", rep, 3*len(goneHashes), 3*(600<<10))
	}
	for i, h := range goneHashes {
		if c := copies(tc, h); c != 0 {
			t.Fatalf("chunk %d of gone.bin still has %d copies", i, c)
		}
	}

	live, err := repo.ChunkHashes()
	if err != nil {
		t.Fatal(err)
	}
	scrub := tc.cl.Scrub(live, ScrubOptions{})
	if scrub.Healthy != len(live) || scrub.Problems() {
		t.Fatalf("scrub after GC: %+v, want all %d live chunks healthy", scrub, len(live))
	}

	dst := filepath.Join(t.TempDir(), "out")
	if err := repo.Restore(id2, dst); err != nil {
		t.Fatalf("restore after GC: %v", err)
	}
	for rel, want := range map[string][]byte{"keep.bin": keep, "added.bin": added} {
		got, err := os.ReadFile(filepath.Join(dst, rel))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s differs after GC and restore: %v", rel, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dst, "gone.bin")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("gone.bin should not be in the restored snapshot (stat err: %v)", err)
	}
}

// By design a backup guarantees W refreshed copies, not R. A replica the backup
// could not reach keeps its stale copy, and a GC that began before the snapshot
// was published may collect it. Two copies remain, and scrub restores the third.
func TestStaleReplicaCopyMayBeCollected(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	data := randBytes(130, 4096)
	h := sha256.Sum256(data)
	if _, err := putAll(tc.cl, [][]byte{data}); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)

	victimID := place(tc.cl.nodes, h, 3)[0].ID()
	vi := -1
	for i, f := range tc.flaky {
		if f.ID() == victimID {
			vi = i
		}
	}
	if vi < 0 {
		t.Fatal("victim node not found")
	}

	loadLive := func() ([]store.Hash, error) {
		tc.flaky[vi].setDown(true) // the backup cannot reach this replica
		created, err := putAll(tc.cl, [][]byte{data})
		tc.flaky[vi].setDown(false)
		if err != nil {
			return nil, err
		}
		if created != 0 {
			return nil, fmt.Errorf("the backup rewrote a chunk that was already stored")
		}
		return nil, nil // the snapshot is published after GC's mark, so GC does not see it
	}
	rep, err := tc.cl.GC(loadLive, GCOptions{Grace: time.Hour, Delete: true, Force: true})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Deleted != 1 || rep.TooYoung != 2 {
		t.Fatalf("report: %+v, want 1 stale copy deleted and 2 refreshed copies kept", rep)
	}
	if ok, _ := tc.stores[vi].Has(h); ok {
		t.Fatal("the stale copy on the unreachable replica should have been collected")
	}
	if c := copies(tc, h); c != 2 {
		t.Fatalf("chunk has %d copies, want exactly the 2 refreshed ones", c)
	}
	got, err := tc.cl.Get(h)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("the chunk is no longer readable: %v", err)
	}
}
