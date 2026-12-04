package backup

import (
	"bytes"
	"errors"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/manifest"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

func randBytes(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func writeFile(t *testing.T, root, rel string, data []byte) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func writeTree(t *testing.T, root string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{
		"empty.txt":         {},
		"small.txt":         randBytes(1, 100),
		"dir/medium.bin":    randBytes(2, 300<<10),
		"dir/sub/large.bin": randBytes(3, 4<<20),
	}
	for rel, data := range files {
		writeFile(t, root, rel, data)
	}
	return files
}

func readTree(t *testing.T, root string) map[string][]byte {
	t.Helper()
	got := map[string][]byte{}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		got[filepath.ToSlash(rel)] = data
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func sameTree(t *testing.T, got, want map[string][]byte) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d files, want %d", len(got), len(want))
	}
	for name, w := range want {
		g, ok := got[name]
		if !ok {
			t.Fatalf("missing file %s", name)
		}
		if !bytes.Equal(g, w) {
			t.Fatalf("content differs for %s", name)
		}
	}
}

func newRepo(t *testing.T) *Repo {
	t.Helper()
	r, err := OpenRepo(filepath.Join(t.TempDir(), "repo"))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestBackupRestoreRoundTrip(t *testing.T) {
	src := t.TempDir()
	want := writeTree(t, src)
	r := newRepo(t)

	id, st, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, d := range want {
		total += int64(len(d))
	}
	if st.Files != len(want) || st.LogicalBytes != total {
		t.Fatalf("stats: files=%d logical=%d, want %d and %d", st.Files, st.LogicalBytes, len(want), total)
	}

	dst := filepath.Join(t.TempDir(), "out")
	if err := r.Restore(id, dst); err != nil {
		t.Fatal(err)
	}
	sameTree(t, readTree(t, dst), want)
}

// The headline property: backing up unchanged data writes nothing new.
func TestSecondBackupWritesNothingNew(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src)
	r := newRepo(t)

	_, st1, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	_, st2, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	if st2.NewChunks != 0 || st2.NewBytes != 0 {
		t.Fatalf("second backup wrote %d chunks / %d bytes, want 0", st2.NewChunks, st2.NewBytes)
	}
	if st2.Chunks != st1.Chunks {
		t.Fatalf("chunk count changed: %d vs %d", st1.Chunks, st2.Chunks)
	}
	ids, err := r.List()
	if err != nil || len(ids) != 2 {
		t.Fatalf("List: ids=%v err=%v, want 2 snapshots", ids, err)
	}
}

// A one-byte insertion at the start of a 4 MB file stores only a few new chunks,
// and both snapshots restore to their own versions of the data.
func TestIncrementalBackupAfterInsert(t *testing.T) {
	src := t.TempDir()
	want1 := writeTree(t, src)
	r := newRepo(t)

	id1, _, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}

	modified := append([]byte{0xAB}, want1["dir/sub/large.bin"]...)
	writeFile(t, src, "dir/sub/large.bin", modified)
	want2 := map[string][]byte{}
	for k, v := range want1 {
		want2[k] = v
	}
	want2["dir/sub/large.bin"] = modified

	id2, st2, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("after a 1-byte insert into a 4 MB file: %d new chunks, %d new bytes", st2.NewChunks, st2.NewBytes)
	if st2.NewBytes == 0 || st2.NewBytes > 2*maxChunk {
		t.Fatalf("new bytes = %d, want between 1 and %d", st2.NewBytes, 2*maxChunk)
	}

	out1 := filepath.Join(t.TempDir(), "out1")
	out2 := filepath.Join(t.TempDir(), "out2")
	if err := r.Restore(id1, out1); err != nil {
		t.Fatal(err)
	}
	if err := r.Restore(id2, out2); err != nil {
		t.Fatal(err)
	}
	sameTree(t, readTree(t, out1), want1) // snapshots are immutable
	sameTree(t, readTree(t, out2), want2)
}

// Two identical files share all of their chunks.
func TestDedupAcrossFiles(t *testing.T) {
	src := t.TempDir()
	data := randBytes(9, 1<<20)
	writeFile(t, src, "a.bin", data)
	writeFile(t, src, "b.bin", data)
	r := newRepo(t)

	_, st, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	if st.LogicalBytes != 2<<20 || st.NewBytes != 1<<20 {
		t.Fatalf("logical=%d new=%d, want %d and %d", st.LogicalBytes, st.NewBytes, 2<<20, 1<<20)
	}
}

func TestRestoreDetectsCorruptChunk(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src)
	r := newRepo(t)
	id, _, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}

	var victim string
	err = filepath.WalkDir(filepath.Join(r.root, "chunks"), func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && victim == "" {
			victim = p
		}
		return nil
	})
	if err != nil || victim == "" {
		t.Fatalf("no chunk file found: %v", err)
	}
	raw, err := os.ReadFile(victim)
	if err != nil {
		t.Fatal(err)
	}
	raw[0] ^= 0xFF
	if err := os.WriteFile(victim, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	err = r.Restore(id, filepath.Join(t.TempDir(), "out"))
	if !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

// A tampered manifest must not be able to write outside the restore directory.
func TestRestoreRejectsPathTraversal(t *testing.T) {
	r := newRepo(t)
	var h manifest.Hash
	evil := &manifest.Snapshot{
		Version: manifest.Version,
		Created: time.Now().UTC(),
		Files: []manifest.File{{
			Path: "../evil.txt", Size: 1, Mode: 0o644,
			Chunks: []manifest.ChunkRef{{Hash: h, Size: 1}},
		}},
	}
	id, err := r.saveSnapshot(evil)
	if err != nil {
		t.Fatal(err)
	}

	parent := t.TempDir()
	if err := r.Restore(id, filepath.Join(parent, "out")); err == nil {
		t.Fatal("expected Restore to reject the unsafe path")
	}
	if _, err := os.Stat(filepath.Join(parent, "evil.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("evil.txt was created outside the restore directory (stat err: %v)", err)
	}
}

func TestRestoreRefusesToOverwrite(t *testing.T) {
	src := t.TempDir()
	writeFile(t, src, "a.txt", randBytes(1, 500))
	r := newRepo(t)
	id, _, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "out")
	if err := r.Restore(id, dst); err != nil {
		t.Fatal(err)
	}
	if err := r.Restore(id, dst); err == nil {
		t.Fatal("second Restore into the same directory should fail")
	}
}

func TestBackupRejectsRepoInsideSource(t *testing.T) {
	src := t.TempDir()
	writeFile(t, src, "a.txt", randBytes(1, 100))
	r, err := OpenRepo(filepath.Join(src, "repo"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Backup(src); err == nil {
		t.Fatal("expected an error when the repository is inside the source")
	}
}

func TestBackupSkipsSymlinks(t *testing.T) {
	src := t.TempDir()
	writeFile(t, src, "a.txt", randBytes(1, 100))
	if err := os.Symlink("a.txt", filepath.Join(src, "link")); err != nil {
		t.Skipf("symlinks not supported here: %v", err)
	}
	_, st, err := newRepo(t).Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	if st.Files != 1 || st.Skipped != 1 {
		t.Fatalf("files=%d skipped=%d, want 1 and 1", st.Files, st.Skipped)
	}
}
