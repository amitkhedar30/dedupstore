package store

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"
)

func TestBatchCommitMakesChunksVisible(t *testing.T) {
	s, dir := openTemp(t)
	b := s.NewBatch()

	var hashes []Hash
	var blobs [][]byte
	for i := 0; i < 20; i++ {
		data := randBytes(int64(100+i), 4096+i)
		h := sha256.Sum256(data)
		created, err := b.Put(h, data)
		if err != nil || !created {
			t.Fatalf("Put %d: created=%v err=%v", i, created, err)
		}
		hashes = append(hashes, h)
		blobs = append(blobs, data)
	}

	// Before Commit nothing is visible as a chunk, only temp files exist.
	for i, h := range hashes {
		if ok, _ := s.Has(h); ok {
			t.Fatalf("chunk %d visible before Commit", i)
		}
	}
	if chunks, temps := countFiles(t, dir); chunks != 0 || temps != 20 {
		t.Fatalf("before Commit: chunks=%d temps=%d, want 0 and 20", chunks, temps)
	}

	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if chunks, temps := countFiles(t, dir); chunks != 20 || temps != 0 {
		t.Fatalf("after Commit: chunks=%d temps=%d, want 20 and 0", chunks, temps)
	}
	for i, h := range hashes {
		got, err := s.Get(h)
		if err != nil || !bytes.Equal(got, blobs[i]) {
			t.Fatalf("Get %d after Commit failed: %v", i, err)
		}
	}
}

func TestBatchDedup(t *testing.T) {
	s, _ := openTemp(t)

	// Chunk already in the store: Put reports false.
	old := randBytes(200, 4096)
	hOld := sha256.Sum256(old)
	if _, err := s.Put(hOld, old); err != nil {
		t.Fatal(err)
	}
	b := s.NewBatch()
	if created, err := b.Put(hOld, old); err != nil || created {
		t.Fatalf("existing chunk: created=%v err=%v, want false, nil", created, err)
	}

	// Same new chunk twice in one batch: only the first reports true.
	data := randBytes(201, 4096)
	h := sha256.Sum256(data)
	if created, err := b.Put(h, data); err != nil || !created {
		t.Fatalf("first Put: created=%v err=%v", created, err)
	}
	if created, err := b.Put(h, data); err != nil || created {
		t.Fatalf("second Put: created=%v err=%v, want false, nil", created, err)
	}
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(h); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Get after Commit failed: %v", err)
	}
}

func TestBatchAbortCleansUp(t *testing.T) {
	s, dir := openTemp(t)
	b := s.NewBatch()
	for i := 0; i < 5; i++ {
		data := randBytes(int64(300+i), 1000)
		if _, err := b.Put(sha256.Sum256(data), data); err != nil {
			t.Fatal(err)
		}
	}
	b.Abort()
	if chunks, temps := countFiles(t, dir); chunks != 0 || temps != 0 {
		t.Fatalf("after Abort: chunks=%d temps=%d, want 0 and 0", chunks, temps)
	}
	if err := b.Commit(); err != nil { // committing an empty batch is a no-op
		t.Fatal(err)
	}
}

func TestBatchAbortAfterCommitKeepsChunks(t *testing.T) {
	s, dir := openTemp(t)
	b := s.NewBatch()
	data := randBytes(400, 2000)
	h := sha256.Sum256(data)
	if _, err := b.Put(h, data); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	b.Abort() // must not delete committed chunks
	if chunks, temps := countFiles(t, dir); chunks != 1 || temps != 0 {
		t.Fatalf("chunks=%d temps=%d, want 1 and 0", chunks, temps)
	}
	if _, err := s.Get(h); err != nil {
		t.Fatal(err)
	}
}

func TestBatchRejectsWrongHash(t *testing.T) {
	s, dir := openTemp(t)
	b := s.NewBatch()
	var wrong Hash
	if _, err := b.Put(wrong, randBytes(500, 100)); !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("got %v, want ErrHashMismatch", err)
	}
	if chunks, temps := countFiles(t, dir); chunks != 0 || temps != 0 {
		t.Fatalf("rejected Put left files: chunks=%d temps=%d", chunks, temps)
	}
}
