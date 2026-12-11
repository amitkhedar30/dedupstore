package backup

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/manifest"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

func TestBackupGoesThroughAPendingRecord(t *testing.T) {
	src := t.TempDir()
	want := writeTree(t, src)
	r := newRepo(t)

	var afterPending, beforePublish []string
	r.AfterPending = func() { afterPending, _ = r.PendingIDs() }
	r.BeforePublish = func() {
		beforePublish, _ = r.PendingIDs()
		if pub, _ := r.List(); len(pub) != 0 {
			t.Errorf("a snapshot was published before the promote step: %v", pub)
		}
	}
	id, _, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterPending) != 1 || afterPending[0] != id || len(beforePublish) != 1 || beforePublish[0] != id {
		t.Fatalf("pending records during the backup: %v and %v, want just %s", afterPending, beforePublish, id)
	}
	if pend, _ := r.PendingIDs(); len(pend) != 0 {
		t.Fatalf("the pending record was left behind: %v", pend)
	}
	if pub, _ := r.List(); len(pub) != 1 || pub[0] != id {
		t.Fatalf("published snapshots: %v, want just %s", pub, id)
	}
	dst := filepath.Join(t.TempDir(), "out")
	if err := r.Restore(id, dst); err != nil {
		t.Fatal(err)
	}
	sameTree(t, readTree(t, dst), want)
}

func TestPendingRecordKeepsItsChunksLive(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src)
	r := newRepo(t)

	var live []store.Hash
	r.BeforePublish = func() {
		hs, expired, err := r.LiveForGC(time.Now(), time.Hour)
		if err != nil || expired != 0 {
			t.Errorf("LiveForGC: expired=%d err=%v", expired, err)
		}
		live = hs
	}
	if _, _, err := r.Backup(src); err != nil {
		t.Fatal(err)
	}
	published, err := r.ChunkHashes()
	if err != nil {
		t.Fatal(err)
	}
	set := map[store.Hash]bool{}
	for _, h := range live {
		set[h] = true
	}
	if len(live) == 0 || len(live) != len(published) {
		t.Fatalf("the pending record contributed %d chunks, the snapshot has %d", len(live), len(published))
	}
	for _, h := range published {
		if !set[h] {
			t.Fatal("a chunk of the pending record was not reported live")
		}
	}
}

func TestExpiredPendingRecordStopsThePublish(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src)
	r := newRepo(t)

	r.BeforePublish = func() {
		_, expired, err := r.LiveForGC(time.Now().Add(2*time.Hour), time.Hour)
		if err != nil || expired != 1 {
			t.Errorf("LiveForGC: expired=%d err=%v, want 1 expired", expired, err)
		}
	}
	_, _, err := r.Backup(src)
	if !errors.Is(err, ErrPendingExpired) {
		t.Fatalf("got %v, want ErrPendingExpired", err)
	}
	if pub, _ := r.List(); len(pub) != 0 {
		t.Fatalf("a snapshot was published: %v", pub)
	}
	if pend, _ := r.PendingIDs(); len(pend) != 0 {
		t.Fatalf("a pending record was left behind: %v", pend)
	}
}

type failingPin struct{ store.ChunkStore }

func (failingPin) Pin([]store.Hash) error { return store.ErrChunkLost }

func TestPinFailureStopsTheBackupAndCleansUp(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src)
	dir := filepath.Join(t.TempDir(), "repo")
	s, err := store.Open(filepath.Join(dir, "chunks"))
	if err != nil {
		t.Fatal(err)
	}
	r, err := OpenRepoWithChunks(dir, failingPin{store.LocalChunks{S: s}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Backup(src); !errors.Is(err, store.ErrChunkLost) {
		t.Fatalf("got %v, want ErrChunkLost", err)
	}
	if pub, _ := r.List(); len(pub) != 0 {
		t.Fatalf("a snapshot was published: %v", pub)
	}
	if pend, _ := r.PendingIDs(); len(pend) != 0 {
		t.Fatalf("a pending record was left behind: %v", pend)
	}
}

func writePending(t *testing.T, r *Repo, h manifest.Hash, created time.Time) *manifest.Snapshot {
	t.Helper()
	snap := &manifest.Snapshot{
		Version: manifest.Version,
		Created: created.UTC(),
		Files: []manifest.File{{
			Path: "x.bin", Size: 10, Mode: 0o644,
			Chunks: []manifest.ChunkRef{{Hash: h, Size: 10}},
		}},
	}
	if err := r.assignID(snap); err != nil {
		t.Fatal(err)
	}
	if _, err := r.writeRecord(r.pendingDir, snap); err != nil {
		t.Fatal(err)
	}
	return snap
}

// A record that is promoted between GC's two reads must still be seen. Reading
// published snapshots first and pending records second would miss it.
func TestLiveForGCReadsPendingBeforePublished(t *testing.T) {
	r := newRepo(t)
	var h manifest.Hash
	h[0] = 9
	snap := writePending(t, r, h, time.Now())

	r.afterPendingRead = func() {
		if _, err := r.promote(snap.ID); err != nil {
			t.Errorf("promote: %v", err)
		}
		r.afterPendingRead = nil
	}
	live, _, err := r.LiveForGC(time.Now(), 0)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, x := range live {
		if x == store.Hash(h) {
			found = true
		}
	}
	if !found {
		t.Fatal("a record promoted between the two reads was missed")
	}
}

func TestLiveForGCExpiryAndDryRun(t *testing.T) {
	r := newRepo(t)
	var h manifest.Hash
	h[0] = 7
	writePending(t, r, h, time.Now().Add(-3*time.Hour))

	// A dry run (ttl 0) expires nothing and counts the record as live.
	live, expired, err := r.LiveForGC(time.Now(), 0)
	if err != nil || expired != 0 || len(live) != 1 {
		t.Fatalf("dry run: live=%d expired=%d err=%v, want 1 live and 0 expired", len(live), expired, err)
	}
	if pend, _ := r.PendingIDs(); len(pend) != 1 {
		t.Fatalf("a dry run removed the record: %v", pend)
	}

	live, expired, err = r.LiveForGC(time.Now(), time.Hour)
	if err != nil || expired != 1 || len(live) != 0 {
		t.Fatalf("real run: live=%d expired=%d err=%v, want 0 live and 1 expired", len(live), expired, err)
	}
	if pend, _ := r.PendingIDs(); len(pend) != 0 {
		t.Fatalf("the expired record is still there: %v", pend)
	}
}

func TestCorruptPendingRecordAbortsTheLiveSet(t *testing.T) {
	r := newRepo(t)
	if err := os.WriteFile(filepath.Join(r.pendingDir, "bad.json"), []byte("garbage"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.LiveForGC(time.Now(), time.Hour); err == nil {
		t.Fatal("an unreadable pending record must abort the live set, not be skipped")
	}
	if _, _, err := r.LiveForGC(time.Now(), 0); err == nil {
		t.Fatal("an unreadable pending record must abort the live set in a dry run too")
	}
}
