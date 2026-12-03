package store

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func randBytes(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

// countFiles returns the number of stored chunk files and leftover temp files.
func countFiles(t *testing.T, root string) (chunks, temps int) {
	t.Helper()
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if strings.HasSuffix(p, ".tmpdedup") {
			temps++
		} else {
			chunks++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return chunks, temps
}

func openTemp(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s, dir
}

func TestPutGetRoundTrip(t *testing.T) {
	s, _ := openTemp(t)
	data := randBytes(1, 8192)
	h := sha256.Sum256(data)

	created, err := s.Put(h, data)
	if err != nil || !created {
		t.Fatalf("Put: created=%v err=%v", created, err)
	}
	got, err := s.Get(h)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("Get returned different data")
	}
	if ok, _ := s.Has(h); !ok {
		t.Fatal("Has should be true after Put")
	}
}

// The dedup property: storing the same chunk twice writes it once.
func TestPutDedup(t *testing.T) {
	s, dir := openTemp(t)
	data := randBytes(2, 4096)
	h := sha256.Sum256(data)

	if created, err := s.Put(h, data); err != nil || !created {
		t.Fatalf("first Put: created=%v err=%v", created, err)
	}
	if created, err := s.Put(h, data); err != nil || created {
		t.Fatalf("second Put: created=%v err=%v (want false, nil)", created, err)
	}
	if chunks, temps := countFiles(t, dir); chunks != 1 || temps != 0 {
		t.Fatalf("files: chunks=%d temps=%d, want 1 and 0", chunks, temps)
	}
}

func TestGetMissing(t *testing.T) {
	s, _ := openTemp(t)
	var h Hash
	if _, err := s.Get(h); !errors.Is(err, ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}
	if ok, err := s.Has(h); ok || err != nil {
		t.Fatalf("Has: ok=%v err=%v, want false, nil", ok, err)
	}
}

func TestPutRejectsWrongHash(t *testing.T) {
	s, dir := openTemp(t)
	data := randBytes(3, 1000)
	var wrong Hash // all zeros
	if _, err := s.Put(wrong, data); !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("got %v, want ErrHashMismatch", err)
	}
	if chunks, _ := countFiles(t, dir); chunks != 0 {
		t.Fatalf("a rejected Put left %d files behind", chunks)
	}
}

// Silent disk corruption must be detected on read.
func TestGetDetectsCorruption(t *testing.T) {
	s, _ := openTemp(t)
	data := randBytes(4, 4096)
	h := sha256.Sum256(data)
	if _, err := s.Put(h, data); err != nil {
		t.Fatal(err)
	}

	p := s.path(h)
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	raw[100] ^= 0xFF // flip bits in one byte
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Get(h); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

func TestPersistsAcrossReopen(t *testing.T) {
	s, dir := openTemp(t)
	data := randBytes(5, 4096)
	h := sha256.Sum256(data)
	if _, err := s.Put(h, data); err != nil {
		t.Fatal(err)
	}

	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := s2.Has(h); !ok {
		t.Fatal("chunk missing after reopen")
	}
	got, err := s2.Get(h)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Get after reopen failed: %v", err)
	}
}

// Many goroutines storing the same chunk must not corrupt it or leave temp files.
func TestConcurrentPuts(t *testing.T) {
	s, dir := openTemp(t)
	data := randBytes(6, 64<<10)
	h := sha256.Sum256(data)

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.Put(h, data); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Put: %v", err)
	}

	if chunks, temps := countFiles(t, dir); chunks != 1 || temps != 0 {
		t.Fatalf("files: chunks=%d temps=%d, want 1 and 0", chunks, temps)
	}
	got, err := s.Get(h)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Get after concurrent Puts failed: %v", err)
	}
}
