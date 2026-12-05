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
	"strings"
	"sync"
	"testing"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

var errDown = errors.New("node is down")

// flaky wraps a Node so tests can switch it off and count calls.
type flaky struct {
	Node
	mu            sync.Mutex
	down          bool
	hasCalls      int
	hasBatchCalls int
	hashesAsked   int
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

func (f *flaky) counts() (has, batches, hashes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hasCalls, f.hasBatchCalls, f.hashesAsked
}

func (f *flaky) Has(h store.Hash) (bool, error) {
	f.mu.Lock()
	f.hasCalls++
	f.mu.Unlock()
	if f.isDown() {
		return false, errDown
	}
	return f.Node.Has(h)
}

func (f *flaky) HasBatch(hs []store.Hash) ([]bool, error) {
	f.mu.Lock()
	f.hasBatchCalls++
	f.hashesAsked += len(hs)
	f.mu.Unlock()
	if f.isDown() {
		return nil, errDown
	}
	return f.Node.HasBatch(hs)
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

// putAll adds every blob to one batch and commits. It returns how many chunks
// needed new data, or the first error from Add or Commit.
func putAll(cl *Cluster, blobs [][]byte) (int, error) {
	b := cl.NewBatch()
	defer b.Abort()
	for _, d := range blobs {
		if err := b.Add(sha256.Sum256(d), d); err != nil {
			return 0, err
		}
	}
	if err := b.Commit(); err != nil {
		return 0, err
	}
	created, _ := b.Written()
	return created, nil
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
	created, err := putAll(tc.cl, blobs)
	if err != nil || created != len(blobs) {
		t.Fatalf("created=%d err=%v", created, err)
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
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	created, err := putAll(tc.cl, blobs)
	if err != nil || created != 0 {
		t.Fatalf("second put: created=%d err=%v, want 0 nil", created, err)
	}
}

func TestAddDuplicateCountsOnce(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	d := randBytes(11, 2048)
	h := sha256.Sum256(d)
	b := tc.cl.NewBatch()
	defer b.Abort()
	for i := 0; i < 3; i++ {
		if err := b.Add(h, d); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if c, n := b.Written(); c != 1 || n != 2048 {
		t.Fatalf("Written = %d chunks, %d bytes, want 1 and 2048", c, n)
	}
	if c := copies(tc, h); c != 3 {
		t.Fatalf("chunk has %d copies, want 3", c)
	}
}

// With R=3, any two nodes can fail and every chunk is still readable.
func TestGetSurvivesTwoNodeFailures(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(3, 200, 4096)
	if _, err := putAll(tc.cl, blobs); err != nil {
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

	created, err := putAll(tc.cl, blobs)
	if err != nil || created != len(blobs) {
		t.Fatalf("backup with one node down: created=%d err=%v", created, err)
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
	created, err = putAll(tc.cl, blobs)
	if err != nil {
		t.Fatalf("repair backup: %v", err)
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
// write quorum: the batch must fail instead of silently under-storing.
func TestQuorumFailureIsReported(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	tc.flaky[0].setDown(true)
	tc.flaky[1].setDown(true)
	blobs := makeBlobs(5, 200, 4096)

	_, err := putAll(tc.cl, blobs)
	if err == nil {
		t.Fatal("expected the batch to fail the write quorum")
	}
	if !strings.Contains(err.Error(), "replicas reachable") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestCorruptReplicaFallsBack(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	data := randBytes(9, 4096)
	h := sha256.Sum256(data)
	if _, err := putAll(tc.cl, [][]byte{data}); err != nil {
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

// Buffered data stays bounded: batches resolve and flush themselves.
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
		if err := b.Add(sha256.Sum256(d), d); err != nil {
			t.Fatal(err)
		}
		if bb.buffered() >= maxPendingBytes {
			t.Fatalf("buffered bytes %d reached the limit %d without a flush", bb.buffered(), maxPendingBytes)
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

// 500 chunks fit in one existence-check round: one HasBatch call per node and
// no single-hash Has calls at all.
func TestExistenceChecksAreBatched(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(7, 500, 1024)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	totalHashes := 0
	for i, f := range tc.flaky {
		has, batches, hashes := f.counts()
		if has != 0 {
			t.Errorf("node%d: %d single Has calls, want 0", i, has)
		}
		if batches != 1 {
			t.Errorf("node%d: %d HasBatch calls, want 1", i, batches)
		}
		totalHashes += hashes
	}
	if totalHashes != 500*3 {
		t.Errorf("nodes were asked about %d hashes in total, want %d", totalHashes, 500*3)
	}
}

// With a small batch size the checks happen in several rounds, still one call
// per node per round.
func TestExistenceChecksRespectBatchSize(t *testing.T) {
	old := hasBatchSize
	hasBatchSize = 100
	defer func() { hasBatchSize = old }()

	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(8, 500, 1024)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	totalHashes := 0
	for i, f := range tc.flaky {
		_, batches, hashes := f.counts()
		if batches < 2 || batches > 5 {
			t.Errorf("node%d: %d HasBatch calls, want between 2 and 5", i, batches)
		}
		totalHashes += hashes
	}
	if totalHashes != 500*3 {
		t.Errorf("nodes were asked about %d hashes in total, want %d", totalHashes, 500*3)
	}
}
