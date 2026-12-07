package cluster

import (
	"errors"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

func putOldGarbage(t *testing.T, tc *testCluster, seed int64) [][]byte {
	t.Helper()
	blobs := makeBlobs(seed, 60, 4096)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	backdateAll(t, tc, 2*time.Hour)
	return blobs
}

func assertAllCopies(t *testing.T, tc *testCluster, blobs [][]byte, want int) {
	t.Helper()
	for i, h := range hashesOf(blobs) {
		if c := copies(tc, h); c != want {
			t.Fatalf("chunk %d has %d copies, want %d", i, c, want)
		}
	}
}

// A GC process that believes no time has passed (a paused process has a stale
// clock) is still stopped by the lease that the nodes enforce.
func TestGCStoppedByNodeLeaseEvenWithFrozenClient(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := putOldGarbage(t, tc, 150)

	frozen := time.Now()
	loadLive := func() ([]store.Hash, error) {
		time.Sleep(150 * time.Millisecond) // longer than the 60ms lease
		return nil, nil
	}
	rep, err := tc.cl.GC(loadLive, GCOptions{
		Grace: time.Hour, Lease: 60 * time.Millisecond, Delete: true, Force: true,
		Now: func() time.Time { return frozen },
	})
	if !errors.Is(err, ErrGCTooSlow) {
		t.Fatalf("got %v, want ErrGCTooSlow", err)
	}
	if rep.Deleted != 0 {
		t.Fatalf("a GC past its lease deleted %d copies", rep.Deleted)
	}
	assertAllCopies(t, tc, blobs, 3)
}

func TestGCRejectsALeaseNotShorterThanTheGrace(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	_, err := tc.cl.GC(func() ([]store.Hash, error) { return nil, nil },
		GCOptions{Grace: time.Hour, Lease: time.Hour, Delete: true, Force: true})
	if err == nil {
		t.Fatal("a lease as long as the grace period must be rejected")
	}
}

// A dry run takes no lease, so it cannot disturb a real run that is under way.
func TestDryRunDoesNotTakeOverTheLease(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	putOldGarbage(t, tc, 151)

	loadLive := func() ([]store.Hash, error) {
		_, err := tc.cl.GC(func() ([]store.Hash, error) { return nil, nil },
			GCOptions{Grace: time.Hour, Force: true}) // a dry run
		return nil, err
	}
	rep, err := tc.cl.GC(loadLive, GCOptions{Grace: time.Hour, Delete: true, Force: true})
	if err != nil || rep.Deleted != 180 {
		t.Fatalf("real GC: %+v err=%v, want 180 copies deleted", rep, err)
	}
}

// A newer GC session replaces an older one on every node, which stops the older.
func TestNewerSessionStopsOlderGC(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := putOldGarbage(t, tc, 152)

	loadLive := func() ([]store.Hash, error) {
		for _, n := range tc.cl.nodes {
			if _, err := n.BeginGC(time.Hour); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}
	rep, err := tc.cl.GC(loadLive, GCOptions{Grace: time.Hour, Delete: true, Force: true})
	if !errors.Is(err, ErrGCTooSlow) || rep.Deleted != 0 {
		t.Fatalf("got %+v err=%v, want ErrGCTooSlow and nothing deleted", rep, err)
	}
	assertAllCopies(t, tc, blobs, 3)
}
