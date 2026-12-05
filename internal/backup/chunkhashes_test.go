package backup

import (
	"testing"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

func TestChunkHashesAreDistinctAndComplete(t *testing.T) {
	src := t.TempDir()
	want := writeTree(t, src)
	writeFile(t, src, "dup.bin", want["dir/medium.bin"]) // identical content, new path
	r := newRepo(t)

	_, st1, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Backup(src); err != nil { // a second snapshot of the same data
		t.Fatal(err)
	}

	hashes, err := r.ChunkHashes()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[store.Hash]bool{}
	for _, h := range hashes {
		if seen[h] {
			t.Fatal("ChunkHashes returned a duplicate")
		}
		seen[h] = true
		if _, err := r.chunks.Get(h); err != nil {
			t.Fatalf("a listed chunk is not stored: %v", err)
		}
	}
	// On an empty repository, every distinct chunk is written exactly once.
	if len(hashes) != st1.NewChunks {
		t.Fatalf("ChunkHashes = %d, first backup wrote %d distinct chunks", len(hashes), st1.NewChunks)
	}
}
