// Package cluster stores chunks on several nodes with replication.
//
// Chunks are immutable and named by the SHA-256 of their contents, so any
// replica that passes its hash check is correct: no consensus is needed for
// chunk data.
package cluster

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

// Chunk is a chunk to be stored on a node.
type Chunk struct {
	Hash store.Hash
	Data []byte
}

// Node is one chunk storage node. A local directory implements it, and so
// does a gRPC client.
type Node interface {
	ID() string
	// Has reports whether the node holds the chunk. It is read-only.
	Has(h store.Hash) (bool, error)
	// HasBatch is the existence check writers use: it answers for every hash,
	// in order, in one round trip, and refreshes the modification time of each
	// chunk it reports present. That marks the chunk as just used, so garbage
	// collection leaves it alone for the grace period.
	HasBatch(hashes []store.Hash) ([]bool, error)
	// PutBatch stores the chunks durably: when it returns nil, every chunk
	// is on disk and survives a crash.
	PutBatch(chunks []Chunk) error
	// Get returns the chunk, verifying its hash.
	Get(h store.Hash) ([]byte, error)
	// Verify re-reads and re-hashes the chunks on the node. With quarantine
	// set, corrupt chunk files are moved aside.
	Verify(hashes []store.Hash, quarantine bool) ([]store.Status, error)
	// List returns up to limit chunk hashes in hash order, strictly after
	// `after` (from the start if nil), and whether more remain.
	List(after *store.Hash, limit int) ([]store.Hash, bool, error)
	// BeginGC starts a garbage collection session on the node and returns its
	// token. The node accepts DeleteOld only with the newest token, and only for
	// `lease` after this call, measured by the node's own clock, so a paused or
	// stalled collector cannot delete late.
	BeginGC(lease time.Duration) (uint64, error)
	// DeleteOld deletes each chunk only if it is at least minAge old by the
	// node's own clock, atomically with respect to HasBatch, and only under the
	// lease identified by token (store.ErrLeaseExpired otherwise). It returns the
	// result for each chunk and the number of bytes freed.
	DeleteOld(hashes []store.Hash, minAge time.Duration, token uint64) ([]store.DeleteStatus, int64, error)
}

// LocalNode is a Node backed by a local chunk store.
type LocalNode struct {
	id string
	s  *store.Store
}

// NewLocalNode wraps a store as a node with the given ID.
func NewLocalNode(id string, s *store.Store) *LocalNode {
	return &LocalNode{id: id, s: s}
}

func (n *LocalNode) ID() string                       { return n.id }
func (n *LocalNode) Has(h store.Hash) (bool, error)   { return n.s.Has(h) }
func (n *LocalNode) Get(h store.Hash) ([]byte, error) { return n.s.Get(h) }

func (n *LocalNode) HasBatch(hashes []store.Hash) ([]bool, error) {
	out := make([]bool, len(hashes))
	for i, h := range hashes {
		ok, err := n.s.Touch(h)
		if err != nil {
			return nil, err
		}
		out[i] = ok
	}
	return out, nil
}

// PutBatch writes all chunks with one group commit.
func (n *LocalNode) PutBatch(chunks []Chunk) error {
	b := n.s.NewBatch()
	defer b.Abort()
	for _, c := range chunks {
		if _, err := b.Put(c.Hash, c.Data); err != nil {
			return err
		}
	}
	return b.Commit()
}

// place returns the r nodes responsible for h, highest rendezvous score first.
func place(nodes []Node, h store.Hash, r int) []Node {
	type scored struct {
		n     Node
		score uint64
	}
	s := make([]scored, len(nodes))
	for i, n := range nodes {
		sum := sha256.Sum256(append([]byte(n.ID()), h[:]...))
		s[i] = scored{n: n, score: binary.BigEndian.Uint64(sum[:8])}
	}
	sort.Slice(s, func(i, j int) bool {
		if s[i].score != s[j].score {
			return s[i].score > s[j].score
		}
		return s[i].n.ID() < s[j].n.ID()
	})
	if r > len(s) {
		r = len(s)
	}
	out := make([]Node, r)
	for i := 0; i < r; i++ {
		out[i] = s[i].n
	}
	return out
}

// Cluster stores each chunk on r nodes and needs w of them to be durable
// before a write counts. The node set is fixed for now.
type Cluster struct {
	nodes []Node
	r, w  int

	// Parallel runs fn(0), ..., fn(n-1), possibly concurrently, and returns
	// when all have finished. nil means one goroutine per call. The simulator
	// sets it to a plain loop so that runs are deterministic.
	Parallel func(n int, fn func(i int))
}

// New creates a cluster. It needs 1 <= writeQuorum <= replicas <= len(nodes)
// and unique node IDs.
func New(nodes []Node, replicas, writeQuorum int) (*Cluster, error) {
	if replicas < 1 || writeQuorum < 1 || writeQuorum > replicas {
		return nil, fmt.Errorf("cluster: need 1 <= writeQuorum (%d) <= replicas (%d)", writeQuorum, replicas)
	}
	if len(nodes) < replicas {
		return nil, fmt.Errorf("cluster: %d nodes cannot hold %d replicas", len(nodes), replicas)
	}
	ids := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		if ids[n.ID()] {
			return nil, fmt.Errorf("cluster: duplicate node id %q", n.ID())
		}
		ids[n.ID()] = true
	}
	return &Cluster{nodes: append([]Node(nil), nodes...), r: replicas, w: writeQuorum}, nil
}

// Get returns the chunk from the first replica that has it and passes its
// hash check. Unreachable or corrupt replicas are skipped.
func (c *Cluster) Get(h store.Hash) ([]byte, error) {
	var errs []error
	for _, n := range place(c.nodes, h, c.r) {
		data, err := n.Get(h)
		if err == nil {
			return data, nil
		}
		errs = append(errs, fmt.Errorf("node %s: %w", n.ID(), err))
	}
	return nil, errors.Join(errs...)
}

var (
	// maxPendingBytes caps the chunk data a batch buffers before flushing.
	maxPendingBytes = 64 << 20
	// hasBatchSize is how many queued chunks trigger one round of existence
	// checks (one HasBatch call per node).
	hasBatchSize = 1024
)

// item is a queued chunk whose existence has not been checked yet.
type item struct {
	hash store.Hash
	data []byte
}

// pendingChunk is a chunk that needs writing to at least one replica.
type pendingChunk struct {
	hash    store.Hash
	data    []byte
	have    int    // replicas that already hold the chunk
	targets []Node // reachable replicas that still need the chunk
}

type batch struct {
	c          *Cluster
	seen       map[store.Hash]struct{}
	unresolved []item // queued, existence not checked yet
	unresBytes int
	pending    []*pendingChunk // checked, waiting to be written
	pendBytes  int
	newChunks  int
	newBytes   int64
}

// NewBatch starts a batch of chunk writes. It satisfies store.ChunkStore.
func (c *Cluster) NewBatch() store.BatchWriter {
	return &batch{c: c, seen: make(map[store.Hash]struct{})}
}

func (b *batch) buffered() int { return b.unresBytes + b.pendBytes }

// Add queues a chunk. Existence checks and writes happen in bulk when enough
// is queued, and at Commit. An error means the batch cannot complete (for
// example a chunk cannot reach its write quorum).
func (b *batch) Add(h store.Hash, data []byte) error {
	if sha256.Sum256(data) != h {
		return store.ErrHashMismatch
	}
	if _, ok := b.seen[h]; ok {
		return nil
	}
	b.seen[h] = struct{}{}
	b.unresolved = append(b.unresolved, item{hash: h, data: data})
	b.unresBytes += len(data)

	if len(b.unresolved) >= hasBatchSize || b.buffered() >= maxPendingBytes {
		if err := b.resolve(); err != nil {
			return err
		}
	}
	if b.pendBytes >= maxPendingBytes {
		return b.flush()
	}
	return nil
}

// resolve asks every node, in one call each and in parallel, which of the
// queued chunks it already has, and moves chunks that need writing to pending.
func (b *batch) resolve() error {
	if len(b.unresolved) == 0 {
		return nil
	}
	items := b.unresolved

	asked := make(map[string][]int) // node ID -> indexes into items
	nodeByID := make(map[string]Node)
	for i, it := range items {
		for _, n := range place(b.c.nodes, it.hash, b.c.r) {
			asked[n.ID()] = append(asked[n.ID()], i)
			nodeByID[n.ID()] = n
		}
	}
	ids := make([]string, 0, len(asked))
	for id := range asked {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	type answer struct {
		present []bool
		err     error
	}
	answers := make([]answer, len(ids))
	b.c.each(len(ids), func(k int) {
		id := ids[k]
		idx := asked[id]
		hashes := make([]store.Hash, len(idx))
		for j, i := range idx {
			hashes[j] = items[i].hash
		}
		present, err := nodeByID[id].HasBatch(hashes)
		if err == nil && len(present) != len(hashes) {
			err = fmt.Errorf("node %s answered %d of %d hashes", id, len(present), len(hashes))
		}
		answers[k] = answer{present: present, err: err}
	})

	reachable := make([]int, len(items))
	have := make([]int, len(items))
	targets := make([][]Node, len(items))
	for k, id := range ids {
		if answers[k].err != nil {
			continue // node unreachable: leave it out for these chunks
		}
		for j, i := range asked[id] {
			reachable[i]++
			if answers[k].present[j] {
				have[i]++
			} else {
				targets[i] = append(targets[i], nodeByID[id])
			}
		}
	}

	for i, it := range items {
		if reachable[i] < b.c.w {
			return fmt.Errorf("cluster: only %d of %d replicas reachable for chunk %x, need %d",
				reachable[i], b.c.r, it.hash[:8], b.c.w)
		}
		if len(targets[i]) > 0 {
			b.pending = append(b.pending, &pendingChunk{
				hash:    it.hash,
				data:    it.data,
				have:    have[i],
				targets: targets[i],
			})
			b.pendBytes += len(it.data)
			b.newChunks++
			b.newBytes += int64(len(it.data))
		}
	}
	b.unresolved = nil
	b.unresBytes = 0
	return nil
}

// flush writes all pending chunks to their target nodes in parallel and checks
// that every chunk reached the write quorum.
func (b *batch) flush() error {
	if len(b.pending) == 0 {
		return nil
	}
	perNode := make(map[string][]Chunk)
	nodeByID := make(map[string]Node)
	for _, pc := range b.pending {
		for _, n := range pc.targets {
			perNode[n.ID()] = append(perNode[n.ID()], Chunk{Hash: pc.hash, Data: pc.data})
			nodeByID[n.ID()] = n
		}
	}
	ids := make([]string, 0, len(perNode))
	for id := range perNode {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	errs := make([]error, len(ids))
	b.c.each(len(ids), func(i int) {
		errs[i] = nodeByID[ids[i]].PutBatch(perNode[ids[i]])
	})

	failed := make(map[string]error)
	for i, id := range ids {
		if errs[i] != nil {
			failed[id] = errs[i]
		}
	}
	for _, pc := range b.pending {
		acks := pc.have
		for _, n := range pc.targets {
			if failed[n.ID()] == nil {
				acks++
			}
		}
		if acks < b.c.w {
			return fmt.Errorf("cluster: chunk %x reached %d replicas, need %d (failed nodes: %v)",
				pc.hash[:8], acks, b.c.w, failed)
		}
	}
	b.pending = nil
	b.pendBytes = 0
	return nil
}

// Commit resolves and writes everything still queued.
func (b *batch) Commit() error {
	if err := b.resolve(); err != nil {
		return err
	}
	return b.flush()
}

// Abort drops everything that has not been written yet.
func (b *batch) Abort() {
	b.unresolved, b.unresBytes = nil, 0
	b.pending, b.pendBytes = nil, 0
}

// Written reports chunks that needed new data and the bytes involved.
func (b *batch) Written() (int, int64) { return b.newChunks, b.newBytes }

var _ store.ChunkStore = (*Cluster)(nil)

// each runs fn(0..n-1) through c.Parallel, or concurrently if it is nil.
func (c *Cluster) each(n int, fn func(i int)) {
	if c.Parallel != nil {
		c.Parallel(n, fn)
		return
	}
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			fn(i)
		}(i)
	}
	wg.Wait()
}

// Replicas returns the IDs of the nodes that should hold chunk h, best first.
func (c *Cluster) Replicas(h store.Hash) []string {
	ns := place(c.nodes, h, c.r)
	out := make([]string, len(ns))
	for i, n := range ns {
		out[i] = n.ID()
	}
	return out
}
