package store

import (
	"bytes"
	"crypto/sha256"
	"os"
	"testing"
)

func TestVerifyAndQuarantine(t *testing.T) {
	s, _ := openTemp(t)
	data := randBytes(70, 4096)
	h := sha256.Sum256(data)

	if st, err := s.Verify(h); err != nil || st != StatusMissing {
		t.Fatalf("before Put: %v %v, want missing", st, err)
	}
	if _, err := s.Put(h, data); err != nil {
		t.Fatal(err)
	}
	if st, err := s.Verify(h); err != nil || st != StatusOK {
		t.Fatalf("after Put: %v %v, want ok", st, err)
	}

	raw, err := os.ReadFile(s.path(h))
	if err != nil {
		t.Fatal(err)
	}
	raw[3] ^= 0xFF
	if err := os.WriteFile(s.path(h), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if st, err := s.Verify(h); err != nil || st != StatusCorrupt {
		t.Fatalf("after corruption: %v %v, want corrupt", st, err)
	}

	if err := s.Quarantine(h); err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.Has(h); ok {
		t.Fatal("a quarantined chunk must not be served")
	}
	if _, err := os.Stat(s.path(h) + ".corrupt"); err != nil {
		t.Fatalf("quarantined file was not preserved: %v", err)
	}
	if st, _ := s.Verify(h); st != StatusMissing {
		t.Fatalf("after quarantine: %v, want missing", st)
	}
	if err := s.Quarantine(h); err != nil {
		t.Fatalf("quarantining a missing chunk should be a no-op: %v", err)
	}

	// The chunk can be stored again afterwards.
	if created, err := s.Put(h, data); err != nil || !created {
		t.Fatalf("re-Put: created=%v err=%v", created, err)
	}
	got, err := s.Get(h)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Get after re-Put failed: %v", err)
	}
}
