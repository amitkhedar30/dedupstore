package store

import (
	"bytes"
	"crypto/sha256"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"
)

func backdate(t *testing.T, s *Store, h Hash, age time.Duration) {
	t.Helper()
	old := time.Now().Add(-age)
	if err := os.Chtimes(s.path(h), old, old); err != nil {
		t.Fatal(err)
	}
}

func putOne(t *testing.T, s *Store, seed int64) Hash {
	t.Helper()
	data := randBytes(seed, 2048)
	h := sha256.Sum256(data)
	if _, err := s.Put(h, data); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestTouchAndDeleteOld(t *testing.T) {
	s, _ := openTemp(t)

	var missing Hash
	if ok, err := s.Touch(missing); err != nil || ok {
		t.Fatalf("Touch of a missing chunk: ok=%v err=%v, want false, nil", ok, err)
	}
	if st, _, err := s.DeleteOld(missing, time.Hour); err != nil || st != DeleteMissing {
		t.Fatalf("DeleteOld of a missing chunk: %v %v, want missing", st, err)
	}

	h := putOne(t, s, 1)
	backdate(t, s, h, 3*time.Hour)

	if st, _, err := s.DeleteOld(h, 4*time.Hour); err != nil || st != DeleteTooYoung {
		t.Fatalf("3h-old chunk with a 4h minimum: %v %v, want too young", st, err)
	}
	if ok, err := s.Touch(h); err != nil || !ok {
		t.Fatalf("Touch of a stored chunk: ok=%v err=%v", ok, err)
	}
	if st, _, err := s.DeleteOld(h, time.Hour); err != nil || st != DeleteTooYoung {
		t.Fatalf("freshly touched chunk: %v %v, want too young", st, err)
	}

	backdate(t, s, h, 3*time.Hour)
	st, size, err := s.DeleteOld(h, time.Hour)
	if err != nil || st != DeleteDeleted || size != 2048 {
		t.Fatalf("old chunk: %v size=%d err=%v, want deleted, 2048", st, size, err)
	}
	if ok, _ := s.Has(h); ok {
		t.Fatal("a deleted chunk must not be reported present")
	}
	if st, _, _ := s.DeleteOld(h, time.Hour); st != DeleteMissing {
		t.Fatalf("second delete: %v, want missing", st)
	}
}

// The forbidden outcome is "Touch said the chunk exists, yet DeleteOld removed
// it". Without the shared lock, DeleteOld could decide "old" from a stale stat,
// Touch could refresh and report present, and DeleteOld could then remove it.
func TestTouchAndDeleteNeverBothSucceed(t *testing.T) {
	s, _ := openTemp(t)
	for trial := 0; trial < 300; trial++ {
		h := putOne(t, s, int64(1000+trial))
		backdate(t, s, h, 2*time.Hour)

		var touched bool
		var del DeleteStatus
		var terr, derr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); touched, terr = s.Touch(h) }()
		go func() { defer wg.Done(); del, _, derr = s.DeleteOld(h, time.Hour) }()
		wg.Wait()

		if terr != nil || derr != nil {
			t.Fatalf("trial %d: touch err=%v delete err=%v", trial, terr, derr)
		}
		if touched && del == DeleteDeleted {
			t.Fatalf("trial %d: Touch reported the chunk present, yet DeleteOld removed it", trial)
		}
		if touched {
			if ok, _ := s.Has(h); !ok {
				t.Fatalf("trial %d: a touched chunk vanished", trial)
			}
		}
	}
}

func TestListPaginatesInOrder(t *testing.T) {
	s, dir := openTemp(t)
	var want []Hash
	for i := 0; i < 700; i++ {
		want = append(want, putOne(t, s, int64(5000+i)))
	}

	// A quarantined chunk and a half-written temp file must not be listed.
	quarantined := putOne(t, s, 9999)
	if err := s.Quarantine(quarantined); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "ab"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ab", "half-written.tmpdedup"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	sort.Slice(want, func(i, j int) bool { return bytes.Compare(want[i][:], want[j][:]) < 0 })

	var got []Hash
	var after *Hash
	pages := 0
	for {
		hs, more, err := s.List(after, 64)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, hs...)
		pages++
		if !more {
			break
		}
		last := hs[len(hs)-1]
		after = &last
	}
	if pages < 10 {
		t.Fatalf("only %d pages for 700 chunks at 64 per page", pages)
	}
	if len(got) != len(want) {
		t.Fatalf("listed %d chunks, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("chunk %d differs: listing is not complete and in order", i)
		}
	}
	if _, _, err := s.List(nil, 0); err == nil {
		t.Fatal("a zero limit should be rejected")
	}
}
