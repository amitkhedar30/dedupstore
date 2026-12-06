package cluster

import (
	"crypto/sha256"
	"testing"
	"time"
)

// Backup, scrub and GC all fan out through Parallel, so the simulator can make
// them sequential and deterministic.
func TestParallelHookIsUsed(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	calls := 0
	tc.cl.Parallel = func(n int, fn func(i int)) {
		calls++
		for i := 0; i < n; i++ {
			fn(i)
		}
	}

	blobs := makeBlobs(120, 100, 2048)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	afterPut := calls
	if afterPut < 2 {
		t.Fatalf("a batch used Parallel %d times, want at least 2 (existence checks and writes)", afterPut)
	}

	tc.cl.Scrub(hashesOf(blobs), ScrubOptions{})
	if calls <= afterPut {
		t.Fatal("Scrub did not use Parallel")
	}

	afterScrub := calls
	backdateAll(t, tc, 2*time.Hour)
	if _, err := gcWith(tc, nil, GCOptions{Grace: time.Hour, Delete: true, Force: true}); err != nil {
		t.Fatal(err)
	}
	if calls <= afterScrub {
		t.Fatal("GC did not use Parallel")
	}
}

func TestReplicasMatchesPlacement(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	h := sha256.Sum256([]byte("some chunk"))
	got := tc.cl.Replicas(h)
	want := place(tc.cl.nodes, h, 3)
	if len(got) != 3 {
		t.Fatalf("got %d replicas, want 3", len(got))
	}
	for i := range want {
		if got[i] != want[i].ID() {
			t.Fatalf("replica %d: %s, want %s", i, got[i], want[i].ID())
		}
	}
}
