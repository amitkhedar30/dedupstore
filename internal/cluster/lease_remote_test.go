package cluster

import (
	"crypto/sha256"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

// The lease works across real gRPC nodes, and its error keeps its meaning.
func TestLeaseErrorsOverGRPC(t *testing.T) {
	gn := startGRPCNode(t)
	n := dial(t, "r0", gn.addr)

	data := randBytes(160, 4096)
	h := sha256.Sum256(data)
	if err := n.PutBatch([]Chunk{{Hash: h, Data: data}}); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(chunkPath(gn.dir, h), old, old); err != nil {
		t.Fatal(err)
	}
	hs := []store.Hash{h}

	if _, _, err := n.DeleteOld(hs, time.Hour, 12345); !errors.Is(err, store.ErrLeaseExpired) {
		t.Fatalf("a made-up token: %v, want ErrLeaseExpired", err)
	}

	tok, err := n.BeginGC(80 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(250 * time.Millisecond)
	if _, _, err := n.DeleteOld(hs, time.Hour, tok); !errors.Is(err, store.ErrLeaseExpired) {
		t.Fatalf("after the lease ran out: %v, want ErrLeaseExpired", err)
	}
	if ok, _ := n.Has(h); !ok {
		t.Fatal("a refused delete removed the chunk")
	}

	tok2, err := n.BeginGC(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	st, _, err := n.DeleteOld(hs, time.Hour, tok2)
	if err != nil || st[0] != store.DeleteDeleted {
		t.Fatalf("under a valid lease: %v %v, want deleted", st, err)
	}
}
