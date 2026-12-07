package backup

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

func TestDeleteSnapshot(t *testing.T) {
	src := t.TempDir()
	want := writeTree(t, src)
	r := newRepo(t)

	id1, _, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	id2, _, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}

	if err := r.DeleteSnapshot(id1); err != nil {
		t.Fatal(err)
	}
	ids, err := r.List()
	if err != nil || len(ids) != 1 || ids[0] != id2 {
		t.Fatalf("after deleting %s: ids=%v err=%v, want only %s", id1, ids, err, id2)
	}
	if err := r.DeleteSnapshot(id1); err == nil {
		t.Fatal("deleting a snapshot that is already gone should fail")
	}
	for _, bad := range []string{"", "../x", "a/b"} {
		if err := r.DeleteSnapshot(bad); err == nil {
			t.Fatalf("DeleteSnapshot(%q) should fail", bad)
		}
	}

	dst := filepath.Join(t.TempDir(), "out")
	if err := r.Restore(id2, dst); err != nil {
		t.Fatal(err)
	}
	sameTree(t, readTree(t, dst), want)
}

func TestBackupRefusesToPublishAfterMaxDuration(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src)
	r := newRepo(t)

	r.MaxDuration = time.Nanosecond
	if _, _, err := r.Backup(src); err == nil {
		t.Fatal("a backup that exceeded MaxDuration must not publish")
	}
	ids, err := r.List()
	if err != nil || len(ids) != 0 {
		t.Fatalf("a refused backup published snapshots: %v (err %v)", ids, err)
	}

	r.MaxDuration = time.Hour
	if _, _, err := r.Backup(src); err != nil {
		t.Fatalf("a backup within MaxDuration should succeed: %v", err)
	}
}

func TestMaxDurationDefaults(t *testing.T) {
	dir := t.TempDir()
	local, err := OpenRepo(filepath.Join(dir, "local"))
	if err != nil {
		t.Fatal(err)
	}
	if local.MaxDuration != 0 {
		t.Fatalf("a local repository should have no time limit, got %v", local.MaxDuration)
	}

	s, err := store.Open(filepath.Join(dir, "chunks"))
	if err != nil {
		t.Fatal(err)
	}
	clustered, err := OpenRepoWithChunks(filepath.Join(dir, "meta"), store.LocalChunks{S: s})
	if err != nil {
		t.Fatal(err)
	}
	if clustered.MaxDuration != 0 {
		t.Fatalf("safety no longer depends on a backup time limit, so there is none by default; got %v", clustered.MaxDuration)
	}
}
