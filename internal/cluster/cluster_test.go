package cluster

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

var errDown = errors.New("node is down")

// flaky wraps a Node so tests can switch it off.
type flaky struct {
	Node
	mu   sync.Mutex
	down bool
}

func (f *flaky) setDown(d bool) {
	f.mu.Lock()
	f.down = d
	f.mu.Unlock()
}

func (f *flaky) isDown() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.down
}

func (f *flaky) Has(h store.Hash) (bool, error) {
	if f.isDown() {
		return false, errDown
	}
	return f.Node.Has(h)
}

func (f *flaky) PutBatch(c []Chunk) error {
	if f.isDown() {
		return errDown
	}
	return f.Node.PutBatch(c)
}

func (f *flaky) Get(h store.Hash) ([]byte, error) {
	if f.isDown() {
		return nil, errDown
	}
	return f.Node.Get(h)
}

type testCluster struct {
	cl     *Cluster
	flaky  []*flaky
	stores []*store.Store
	dirOf  map[string]string // node ID -> chunk directory
}

func newTestCluster(t *testing.T, n, r, w int) *testCluster {
	t.Helper()
	tc := &testCluster{dirOf: map[string]string{}}
	var nodes []Node
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("node%d", i)
		dir := filepath.Join(t.TempDir(), "chunks")
		s, err := store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		f := &flaky{Node: NewLocalNode(id, s)}
		tc.flaky = append(tc.flaky, f)
		tc.stores = append(tc.stores, s)
		tc.dirOf[id] = dir
		nodes = append(nodes, f)
	}
	cl, err := New(nodes, r, w)
	if err != nil {
		t.Fatal(err)
	}
	tc.cl = cl
	return tc
}

func randBytes(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func makeBlobs(seed int64, n, size int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = randBytes(seed*1000+int64(i), size)
	}
	return out
}

// putAll puts every blob in one batch and reports how many chunks were
// written, how many Puts failed, and whether Commit failed.
func putAll(cl *Cluster, blobs [][]byte) (created, failed int, commitErr error) {
	b := cl.NewBatch()
	defer b.Abort()
	for _, d := range blobs {
		ok, err := b.Put(sha256.Sum256(d), d)
		if err != nil {
			failed++
			continue
		}
		if ok {
			created++
		}
	}
	commitErr = b.Commit()
	return created, failed, commitErr
}

// copies counts how many node stores physically hold the chunk.
func copies(tc *testCluster, h store.Hash) int {
	n := 0
	for _, s := range tc.stores {
		if ok, _ := s.Has(h); ok {
			n++
		}
	}
	return n
}

func TestPlacement(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	counts := map[string]int{}
	const total = 5000
	for i := 0; i < total; i++ {
		h := sha256.Sum256([]byte(fmt.Sprintf("chunk-%d", i)))
		a := place(tc.cl.nodes, h, 3)
		b := place(tc.cl.nodes, h, 3)
		if len(a) != 3 {
			t.Fatalf("got %d replicas, want 3", len(a))
		}
		seen := map[string]bool{}
		for j, n := range a {
			if n.ID() != b[j].ID() {
				t.Fatal("placement is not deterministic")
			}
			if seen[n.ID()] {
				t.Fatal("a node appears twice in one placement")
			}
			seen[n.ID()] = true
			counts[n.ID()]++
		}
	}
	want := total * 3 / 5
	for id, c := range counts {
		if c < want*85/100 || c > want*115/100 {
			t.Errorf("node %s holds %d replicas, want about %d", id, c, want)
		}
	}
}

// Rendezvous hashing: removing a node only moves the chunks that lived on it.
func TestPlacementMinimalMovement(t *testing.T) {
	tc := newTestCluster(t, 5, 1, 1)
	all := tc.cl.nodes
	without := all[:4] // drop node4
	moved := 0
	for i := 0; i < 2000; i++ {
		h := sha256.Sum256([]byte(fmt.Sprintf("c-%d", i)))
		before := place(all, h, 1)[0].ID()
		after := place(without, h, 1)[0].ID()
		if before == "node4" {
			moved++
		} else if before != after {
			t.Fatalf("chunk %d moved from %s to %s although neither is the removed node", i, before, after)
		}
	}
	if moved == 0 {
		t.Fatal("expected some chunks to live on node4")
	}
}

func TestNewValidates(t *testing.T) {
	tc := newTestCluster(t, 3, 3, 2)
	nodes := tc.cl.nodes
	if _, err := New(nodes, 4, 2); err == nil {
		t.Error("more replicas than nodes should fail")
	}
	if _, err := New(nodes, 3, 4); err == nil {
		t.Error("write quorum above replicas should fail")
	}
	if _, err := New(nodes, 3, 0); err == nil {
		t.Error("write quorum of zero should fail")
	}
	if _, err := New([]Node{nodes[0], nodes[0]}, 1, 1); err == nil {
		t.Error("duplicate node IDs should fail")
	}
}

func TestReplicationWritesRCopies(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(1, 200, 4096)
	created, failed, err := putAll(tc.cl, blobs)
	if err != nil || failed != 0 || created != len(blobs) {
		t.Fatalf("created=%d failed=%d err=%v", created, failed, err)
	}
	for i, d := range blobs {
		h := sha256.Sum256(d)
		if c := copies(tc, h); c != 3 {
			t.Fatalf("chunk %d has %d copies, want 3", i, c)
		}
		got, err := tc.cl.Get(h)
		if err != nil || !bytes.Equal(got, d) {
			t.Fatalf("chunk %d: Get failed: %v", i, err)
		}
	}
}

func TestSecondPutWritesNothing(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(2, 100, 4096)
	if _, _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	created, failed, err := putAll(tc.cl, blobs)
	if err != nil || failed != 0 || created != 0 {
		t.Fatalf("second put: created=%d failed=%d err=%v, want 0 0 nil", created, failed, err)
	}
}

// With R=3, any two nodes can fail and every chunk is still readable.
func TestGetSurvivesTwoNodeFailures(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(3, 200, 4096)
	if _, _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	tc.flaky[1].setDown(true)
	tc.flaky[4].setDown(true)
	for i, d := range blobs {
		got, err := tc.cl.Get(sha256.Sum256(d))
		if err != nil || !bytes.Equal(got, d) {
			t.Fatalf("chunk %d unreadable with two nodes down: %v", i, err)
		}
	}
}

// W=2 lets a backup succeed with one node down; a later backup repairs the
// missing copies once the node is back.
func TestWriteQuorumAndRepair(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	tc.flaky[0].setDown(true)
	blobs := makeBlobs(4, 200, 4096)

	created, failed, err := putAll(tc.cl, blobs)
	if err != nil || failed != 0 || created != len(blobs) {
		t.Fatalf("backup with one node down: created=%d failed=%d err=%v", created, failed, err)
	}
	under := 0
	for i, d := range blobs {
		switch c := copies(tc, sha256.Sum256(d)); c {
		case 2:
			under++
		case 3:
		default:
			t.Fatalf("chunk %d has %d copies, want 2 or 3", i, c)
		}
	}
	if under == 0 {
		t.Fatal("expected some chunks to be under-replicated")
	}

	tc.flaky[0].setDown(false)
	created, failed, err = putAll(tc.cl, blobs)
	if err != nil || failed != 0 {
		t.Fatalf("repair backup: failed=%d err=%v", failed, err)
	}
	if created != under {
		t.Fatalf("repair rewrote %d chunks, want %d", created, under)
	}
	for i, d := range blobs {
		if c := copies(tc, sha256.Sum256(d)); c != 3 {
			t.Fatalf("chunk %d has %d copies after repair, want 3", i, c)
		}
	}
}

// With two nodes down, chunks whose replicas include both cannot reach the
// write quorum and must be rejected instead of silently under-stored.
func TestQuorumFailureIsReported(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	tc.flaky[0].setDown(true)
	tc.flaky[1].setDown(true)
	blobs := makeBlobs(5, 200, 4096)

	created, failed, err := putAll(tc.cl, blobs)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if failed == 0 {
		t.Fatal("expected some Puts to fail the write quorum")
	}
	if created+failed != len(blobs) {
		t.Fatalf("created=%d failed=%d, want them to add up to %d", created, failed, len(blobs))
	}
}

func TestCorruptReplicaFallsBack(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	data := randBytes(9, 4096)
	h := sha256.Sum256(data)
	if _, _, err := putAll(tc.cl, [][]byte{data}); err != nil {
		t.Fatal(err)
	}

	corrupt := func(n Node) {
		name := hex.EncodeToString(h[:])
		p := filepath.Join(tc.dirOf[n.ID()], name[:2], name[2:])
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		raw[10] ^= 0xFF
		if err := os.WriteFile(p, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	replicas := place(tc.cl.nodes, h, 3)
	corrupt(replicas[0])
	got, err := tc.cl.Get(h)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Get with one corrupt replica: %v", err)
	}

	corrupt(replicas[1])
	corrupt(replicas[2])
	if _, err := tc.cl.Get(h); !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("Get with all replicas corrupt: got %v, want ErrCorrupt", err)
	}
}

// Buffered data stays bounded: batches flush themselves.
func TestAutoFlushBoundsPending(t *testing.T) {
	old := maxPendingBytes
	maxPendingBytes = 64 << 10
	defer func() { maxPendingBytes = old }()

	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(6, 100, 4096)
	b := tc.cl.NewBatch()
	defer b.Abort()
	bb := b.(*batch)
	for _, d := range blobs {
		if _, err := b.Put(sha256.Sum256(d), d); err != nil {
			t.Fatal(err)
		}
		if bb.pendBytes >= maxPendingBytes {
			t.Fatalf("pending bytes %d reached the limit %d without a flush", bb.pendBytes, maxPendingBytes)
		}
	}
	// Before Commit, the earliest chunk is already durable on all replicas.
	if c := copies(tc, sha256.Sum256(blobs[0])); c != 3 {
		t.Fatalf("first chunk has %d copies before Commit, want 3", c)
	}
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	for i, d := range blobs {
		if c := copies(tc, sha256.Sum256(d)); c != 3 {
			t.Fatalf("chunk %d has %d copies after Commit, want 3", i, c)
		}
	}
}
