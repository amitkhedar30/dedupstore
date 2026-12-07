package cluster

import (
	"crypto/sha256"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

func TestPinConfirmsAndRefreshes(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(140, 100, 4096)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)

	if err := tc.cl.Pin(hashesOf(blobs)); err != nil {
		t.Fatalf("Pin of fully stored chunks: %v", err)
	}
	// Every copy was refreshed, so a collection with a one-hour grace keeps them all.
	rep, err := gcWith(tc, nil, GCOptions{Grace: time.Hour, Delete: true, Force: true})
	if err != nil || rep.Deleted != 0 || rep.TooYoung != 300 {
		t.Fatalf("GC after Pin: %+v err=%v, want 300 copies kept as too young", rep, err)
	}
	if err := tc.cl.Pin(nil); err != nil {
		t.Fatalf("Pin of nothing: %v", err)
	}
}

func TestPinFailsBelowWriteQuorum(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	data := randBytes(141, 4096)
	h := sha256.Sum256(data)
	if _, err := putAll(tc.cl, [][]byte{data}); err != nil {
		t.Fatal(err)
	}
	replicas := place(tc.cl.nodes, h, 3)
	indexOf := func(id string) int {
		for i, f := range tc.flaky {
			if f.ID() == id {
				return i
			}
		}
		t.Fatalf("no node %s", id)
		return -1
	}

	// One replica loses its copy: two of three remain, which is the write quorum.
	if err := os.Remove(chunkPath(tc.dirOf[replicas[0].ID()], h)); err != nil {
		t.Fatal(err)
	}
	if err := tc.cl.Pin([]store.Hash{h}); err != nil {
		t.Fatalf("Pin with 2 of 3 replicas: %v", err)
	}

	// A second replica becomes unreachable: one of three remains.
	tc.flaky[indexOf(replicas[1].ID())].setDown(true)
	err := tc.cl.Pin([]store.Hash{h})
	if !errors.Is(err, store.ErrChunkLost) {
		t.Fatalf("Pin with 1 of 3 replicas: %v, want ErrChunkLost", err)
	}
}
