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

	"github.com/amitkhedar30/dedupstore/internal/store"
)

// Chunk is a chunk to be stored on a node.
type Chunk struct {
	Hash store.Hash
	Data []byte
}

// Node is one chunk storage node. A local directory implements it today;
// a gRPC client will implement it later.
type Node interface {
	ID() string
	Has(h store.Hash) (bool, error)
	// PutBatch stores the chunks durably: when it returns nil, every chunk
	// is on disk and survives a crash.
	PutBatch(chunks []Chunk) error
	// Get returns the chunk, verifying its hash.
	Get(h store.Hash) ([]byte, error)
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

// maxPendingBytes is how much chunk data a batch buffers before flushing.
var maxPendingBytes = 64 << 20

type pendingChunk struct {
	hash    store.Hash
	data    []byte
	have    int    // replicas that already hold the chunk
	targets []Node // reachable replicas that still need it
}

type batch struct {
	c         *Cluster
	seen      map[store.Hash]struct{}
	pending   []*pendingChunk
	pendBytes int
}

// NewBatch starts a batch of chunk writes. It satisfies store.ChunkStore.
func (c *Cluster) NewBatch() store.BatchWriter {
	return &batch{c: c, seen: make(map[store.Hash]struct{})}
}

// Put queues a chunk. It returns true if at least one replica was missing the
// chunk (so data will be written) and false if all replicas already have it.
// It fails if fewer than w replicas are reachable for this chunk.
func (b *batch) Put(h store.Hash, data []byte) (bool, error) {
	if sha256.Sum256(data) != h {
		return false, store.ErrHashMismatch
	}
	if _, ok := b.seen[h]; ok {
		return false, nil
	}
	pc := &pendingChunk{hash: h, data: data}
	for _, n := range place(b.c.nodes, h, b.c.r) {
		ok, err := n.Has(h)
		switch {
		case err != nil:
			// node unreachable: leave it out for this chunk
		case ok:
			pc.have++
		default:
			pc.targets = append(pc.targets, n)
		}
	}
	if reachable := pc.have + len(pc.targets); reachable < b.c.w {
		return false, fmt.Errorf("cluster: only %d of %d replicas reachable for chunk %x, need %d",
			reachable, b.c.r, h[:8], b.c.w)
	}
	b.seen[h] = struct{}{}
	if len(pc.targets) == 0 {
		return false, nil
	}
	b.pending = append(b.pending, pc)
	b.pendBytes += len(data)
	if b.pendBytes >= maxPendingBytes {
		if err := b.flush(); err != nil {
			return false, err
		}
	}
	return true, nil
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
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			errs[i] = nodeByID[id].PutBatch(perNode[id])
		}(i, id)
	}
	wg.Wait()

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

// Commit flushes everything still buffered.
func (b *batch) Commit() error { return b.flush() }

// Abort drops buffered chunks that have not been flushed yet.
func (b *batch) Abort() {
	b.pending = nil
	b.pendBytes = 0
}

var _ store.ChunkStore = (*Cluster)(nil)
