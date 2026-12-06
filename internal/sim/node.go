package sim

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/cluster"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

type simChunk struct {
	data  []byte
	mtime time.Time // by the node's own clock, like a file's modification time
	bad   bool      // ground truth: a fault corrupted this copy
}

// SimNode is an in-memory chunk node. It follows the same rules as a real node
// backed by a store.Store: Has is read-only, HasBatch refreshes the
// modification time of every chunk it finds, PutBatch leaves existing chunks
// alone, DeleteOld removes a chunk only if it is old enough by the node's own
// clock, and a corrupt chunk is detected by hashing. A conformance test runs
// the same script against a real node and this one.
//
// Every call is a yield point: the scheduler decides when it takes effect.
type SimNode struct {
	id    string
	clock *Clock
	skew  time.Duration // offset of this node's clock from the virtual clock

	yield  func(desc string)
	onLoss func() // called whenever a good copy may have been lost

	chunks map[store.Hash]*simChunk
}

var _ cluster.Node = (*SimNode)(nil)

// NewSimNode returns an empty node.
func NewSimNode(id string, clock *Clock, skew time.Duration) *SimNode {
	return &SimNode{id: id, clock: clock, skew: skew, chunks: make(map[store.Hash]*simChunk)}
}

func (n *SimNode) now() time.Time { return n.clock.Now().Add(n.skew) }

func (n *SimNode) y(format string, args ...any) {
	if n.yield != nil {
		n.yield(fmt.Sprintf(format, args...))
	}
}

func (n *SimNode) lost() {
	if n.onLoss != nil {
		n.onLoss()
	}
}

// ID returns the node's ID.
func (n *SimNode) ID() string { return n.id }

// Has reports whether the chunk is stored. It does not touch the chunk.
func (n *SimNode) Has(h store.Hash) (bool, error) {
	n.y("%s.Has", n.id)
	_, ok := n.chunks[h]
	return ok, nil
}

// HasBatch reports which chunks are stored and refreshes each one found.
func (n *SimNode) HasBatch(hashes []store.Hash) ([]bool, error) {
	n.y("%s.HasBatch n=%d", n.id, len(hashes))
	out := make([]bool, len(hashes))
	now := n.now()
	for i, h := range hashes {
		if c, ok := n.chunks[h]; ok {
			c.mtime = now
			out[i] = true
		}
	}
	return out, nil
}

// PutBatch stores the chunks. A chunk whose data does not match its hash
// rejects the whole batch. Chunks already stored are left as they are.
func (n *SimNode) PutBatch(chunks []cluster.Chunk) error {
	n.y("%s.PutBatch n=%d", n.id, len(chunks))
	for _, c := range chunks {
		if sha256.Sum256(c.Data) != c.Hash {
			return store.ErrHashMismatch
		}
	}
	now := n.now()
	for _, c := range chunks {
		if _, ok := n.chunks[c.Hash]; ok {
			continue
		}
		n.chunks[c.Hash] = &simChunk{data: append([]byte(nil), c.Data...), mtime: now}
	}
	return nil
}

// Get returns the chunk after checking its hash.
func (n *SimNode) Get(h store.Hash) ([]byte, error) {
	n.y("%s.Get", n.id)
	c, ok := n.chunks[h]
	if !ok {
		return nil, store.ErrNotFound
	}
	if sha256.Sum256(c.data) != h {
		return nil, fmt.Errorf("%w: %x", store.ErrCorrupt, h[:8])
	}
	return append([]byte(nil), c.data...), nil
}

// Verify re-hashes the chunks. With quarantine set, corrupt copies are moved
// aside, so they are no longer served.
func (n *SimNode) Verify(hashes []store.Hash, quarantine bool) ([]store.Status, error) {
	n.y("%s.Verify n=%d quarantine=%v", n.id, len(hashes), quarantine)
	out := make([]store.Status, len(hashes))
	for i, h := range hashes {
		c, ok := n.chunks[h]
		switch {
		case !ok:
			out[i] = store.StatusMissing
		case sha256.Sum256(c.data) != h:
			out[i] = store.StatusCorrupt
			if quarantine {
				delete(n.chunks, h)
				n.lost()
			}
		default:
			out[i] = store.StatusOK
		}
	}
	return out, nil
}

// List returns up to limit chunk hashes in hash order, strictly after `after`.
func (n *SimNode) List(after *store.Hash, limit int) ([]store.Hash, bool, error) {
	n.y("%s.List", n.id)
	if limit <= 0 {
		return nil, false, errors.New("store: List limit must be positive")
	}
	all := make([]store.Hash, 0, len(n.chunks))
	for h := range n.chunks {
		if after != nil && bytes.Compare(h[:], after[:]) <= 0 {
			continue
		}
		all = append(all, h)
	}
	sort.Slice(all, func(i, j int) bool { return bytes.Compare(all[i][:], all[j][:]) < 0 })
	if len(all) > limit {
		return all[:limit], true, nil
	}
	return all, false, nil
}

// DeleteOld removes each chunk only if it is at least minAge old by this
// node's clock. The whole call is atomic: nothing else runs inside it.
func (n *SimNode) DeleteOld(hashes []store.Hash, minAge time.Duration) ([]store.DeleteStatus, int64, error) {
	n.y("%s.DeleteOld n=%d", n.id, len(hashes))
	out := make([]store.DeleteStatus, len(hashes))
	var freed int64
	now := n.now()
	for i, h := range hashes {
		c, ok := n.chunks[h]
		switch {
		case !ok:
			out[i] = store.DeleteMissing
		case now.Sub(c.mtime) < minAge:
			out[i] = store.DeleteTooYoung
		default:
			delete(n.chunks, h)
			freed += int64(len(c.data))
			out[i] = store.DeleteDeleted
			n.lost()
		}
	}
	return out, freed, nil
}

// The methods below are for the simulator and its tests. They do not yield.

// Good reports whether the node holds an uncorrupted copy of the chunk.
func (n *SimNode) Good(h store.Hash) bool {
	c, ok := n.chunks[h]
	return ok && !c.bad
}

// Hashes returns every chunk the node holds, in hash order.
func (n *SimNode) Hashes() []store.Hash {
	out := make([]store.Hash, 0, len(n.chunks))
	for h := range n.chunks {
		out = append(out, h)
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i][:], out[j][:]) < 0 })
	return out
}

// Age makes the chunk look d older than now.
func (n *SimNode) Age(h store.Hash, d time.Duration) {
	if c, ok := n.chunks[h]; ok {
		c.mtime = n.now().Add(-d)
	}
}

// Corrupt damages one byte of the stored copy.
func (n *SimNode) Corrupt(h store.Hash) bool {
	c, ok := n.chunks[h]
	if !ok || len(c.data) == 0 {
		return false
	}
	if !c.bad {
		c.data[len(c.data)/2] ^= 0xFF
		c.bad = true
		n.lost()
	}
	return true
}

// Wipe loses the node's whole disk.
func (n *SimNode) Wipe() {
	n.chunks = make(map[store.Hash]*simChunk)
	n.lost()
}
