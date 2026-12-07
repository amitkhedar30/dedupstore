package store

import (
	"errors"
	"testing"
	"time"
)

func TestLeasedDelete(t *testing.T) {
	s, _ := openTemp(t)
	h := putOne(t, s, 201)
	backdate(t, s, h, 3*time.Hour)

	if _, _, err := s.DeleteOldLeased(h, time.Hour, 0); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("no token: %v, want ErrLeaseExpired", err)
	}
	tok := s.BeginGC(time.Hour)
	if tok == 0 {
		t.Fatal("a token must not be zero")
	}
	if _, _, err := s.DeleteOldLeased(h, time.Hour, tok+2); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("wrong token: %v, want ErrLeaseExpired", err)
	}
	if ok, _ := s.Has(h); !ok {
		t.Fatal("a rejected delete removed the chunk")
	}

	tok2 := s.BeginGC(time.Hour)
	if tok2 == tok {
		t.Fatal("a new session must get a new token")
	}
	if _, _, err := s.DeleteOldLeased(h, time.Hour, tok); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("replaced token: %v, want ErrLeaseExpired", err)
	}
	st, size, err := s.DeleteOldLeased(h, time.Hour, tok2)
	if err != nil || st != DeleteDeleted || size != 2048 {
		t.Fatalf("current token: %v size=%d err=%v, want deleted, 2048", st, size, err)
	}
}

func TestLeaseExpires(t *testing.T) {
	s, _ := openTemp(t)
	h := putOne(t, s, 202)
	backdate(t, s, h, 3*time.Hour)

	tok := s.BeginGC(40 * time.Millisecond)
	time.Sleep(120 * time.Millisecond)
	if _, _, err := s.DeleteOldLeased(h, time.Hour, tok); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("after the lease ran out: %v, want ErrLeaseExpired", err)
	}
	if ok, _ := s.Has(h); !ok {
		t.Fatal("a delete after the lease expired removed the chunk")
	}
}
