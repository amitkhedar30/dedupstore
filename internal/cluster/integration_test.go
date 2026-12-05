package cluster

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/amitkhedar30/dedupstore/internal/backup"
)

// A full backup through the cluster restores correctly after two nodes die.
func TestBackupRestoreThroughCluster(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)

	src := t.TempDir()
	want := map[string][]byte{
		"a.bin":     randBytes(1, 700<<10),
		"d/b.bin":   randBytes(2, 1<<20),
		"d/e/c.bin": randBytes(3, 300<<10),
		"empty":     {},
	}
	for rel, data := range want {
		p := filepath.Join(src, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	repo, err := backup.OpenRepoWithChunks(filepath.Join(t.TempDir(), "meta"), tc.cl)
	if err != nil {
		t.Fatal(err)
	}
	id, _, err := repo.Backup(src)
	if err != nil {
		t.Fatal(err)
	}

	// Unchanged data writes nothing new.
	_, st2, err := repo.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	if st2.NewChunks != 0 {
		t.Fatalf("second backup wrote %d new chunks, want 0", st2.NewChunks)
	}

	// Lose two of five nodes, then restore.
	tc.flaky[0].setDown(true)
	tc.flaky[3].setDown(true)
	dst := filepath.Join(t.TempDir(), "out")
	if err := repo.Restore(id, dst); err != nil {
		t.Fatalf("restore with two nodes down: %v", err)
	}
	for rel, data := range want {
		got, err := os.ReadFile(filepath.Join(dst, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("%s differs after restore", rel)
		}
	}
}
