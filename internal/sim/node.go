package sim

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/cluster"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// Fault is what the environment does to one call.
type Fault int

const (
	FaultNone         Fault = iota
	FaultDown               // the node is crashed or unreachable: an error, no effect
	FaultDropRequest        // the request is lost: an error, no effect
	FaultDropResponse       // the request is applied but the reply is lost: an error, with effect
	FaultPartial            // only part of the request is applied, then an error
)

// ErrUnreachable is what a caller sees when a call is lost or the node is down.
var ErrUnreachable = errors.New("sim: node unreachable")

type simChunk struct {
	data  []byte
	mtime time.Time // by the node's own clock, like a file's modification time
	bad   bool      // ground truth: a fault corrupted this copy
}

// DeletedCopy describes a chunk copy that DeleteOld removed.
type DeletedCopy struct {
	Hash store.Hash
	Age  time.Duration // how old the copy was when it was deleted, by the node's clock
}

// SimNode is an in-memory chunk node. It follows the same rules as a real node
// backed by a store.Store: Has is read-only, HasBatch refreshes the
// modification time of every chunk it finds, PutBatch leaves existing chunks
// alone, DeleteOld removes a chunk only if it is old enough by the node's own
// clock and only under the current lease, and a corrupt chunk is detected by
// hashing. A conformance test runs the same script against a real node and this
// one.
//
// Every call is a yield point: the scheduler decides when it takes effect.
type SimNode struct {
	id    string
	clock *Clock
	skew  time.Duration // offset of this node's clock from the virtual clock

	yield    func(desc string)
	onLoss   func()                                  // a good copy may have been lost
	onFault  func()                                  // a fault hit the current call
	onDelete func(n *SimNode, deleted []DeletedCopy) // DeleteOld removed these copies
	decide   func(n *SimNode, op string) Fault
	rng      *rand.Rand
	mut      Mutant
	down     bool

	gcToken   uint64    // the current garbage collection session, 0 if none
	gcExpires time.Time // by this node's clock

	chunks map[store.Hash]*simChunk
}

var _ cluster.Node = (*SimNode)(nil)

// NewSimNode returns an empty node.
func NewSimNode(id string, clock *Clock, skew time.Duration) *SimNode {
	return &SimNode{
		id:     id,
		clock:  clock,
		skew:   skew,
		rng:    rand.New(rand.NewSource(1)),
		chunks: make(map[store.Hash]*simChunk),
	}
}

func (n *SimNode) now() time.Time { return n.clock.Now().Add(n.skew) }

func (n *SimNode) y(op, detail string) {
	if n.yield == nil {
		return
	}
	if detail != "" {
		n.yield(n.id + "." + op + " " + detail)
	} else {
		n.yield(n.id + "." + op)
	}
}

func (n *SimNode) lost() {
	if n.onLoss != nil {
		n.onLoss()
	}
}

// begin starts every call: it yields, then asks the environment what happens
// to this call. A non-nil error means the call has no effect.
func (n *SimNode) begin(op, detail string) (Fault, error) {
	n.y(op, detail)
	f := FaultNone
	switch {
	case n.down:
		f = FaultDown
	case n.decide != nil:
		f = n.decide(n, op)
	}
	if f != FaultNone && n.onFault != nil {
		n.onFault()
	}
	if f == FaultDown || f == FaultDropRequest {
		return f, fmt.Errorf("%w: %s", ErrUnreachable, n.id)
	}
	return f, nil
}

func (n *SimNode) replyLost() error {
	return fmt.Errorf("%w: the reply from %s was lost", ErrUnreachable, n.id)
}

func lostReply(f Fault) bool { return f == FaultDropResponse || f == FaultPartial }

// ID returns the node's ID.
func (n *SimNode) ID() string { return n.id }

// Has reports whether the chunk is stored. It does not touch the chunk.
func (n *SimNode) Has(h store.Hash) (bool, error) {
	f, err := n.begin("Has", "")
	if err != nil {
		return false, err
	}
	_, ok := n.chunks[h]
	if lostReply(f) {
		return false, n.replyLost()
	}
	return ok, nil
}

// HasBatch reports which chunks are stored and refreshes each one found.
func (n *SimNode) HasBatch(hashes []store.Hash) ([]bool, error) {
	f, err := n.begin("HasBatch", fmt.Sprintf("n=%d", len(hashes)))
	if err != nil {
		return nil, err
	}
	out := make([]bool, len(hashes))
	now := n.now()
	for i, h := range hashes {
		if c, ok := n.chunks[h]; ok {
			if n.mut != MutSkipTouch {
				c.mtime = now
			}
			out[i] = true
		}
	}
	if lostReply(f) {
		return nil, n.replyLost()
	}
	return out, nil
}

// PutBatch stores the chunks. A chunk whose data does not match its hash
// rejects the whole batch. Chunks already stored are left as they are.
func (n *SimNode) PutBatch(chunks []cluster.Chunk) error {
	f, err := n.begin("PutBatch", fmt.Sprintf("n=%d", len(chunks)))
	if err != nil {
		return err
	}
	for _, c := range chunks {
		if sha256.Sum256(c.Data) != c.Hash {
			return store.ErrHashMismatch
		}
	}
	apply := chunks
	if f == FaultPartial {
		apply = chunks[:n.rng.Intn(len(chunks)+1)]
	}
	now := n.now()
	for _, c := range apply {
		if _, ok := n.chunks[c.Hash]; ok {
			continue
		}
		if n.mut == MutLyingAck && n.rng.Intn(5) == 0 {
			continue // the node says it stored the chunk, but it did not
		}
		n.chunks[c.Hash] = &simChunk{data: append([]byte(nil), c.Data...), mtime: now}
	}
	if lostReply(f) {
		return n.replyLost()
	}
	return nil
}

// Get returns the chunk after checking its hash.
func (n *SimNode) Get(h store.Hash) ([]byte, error) {
	f, err := n.begin("Get", "")
	if err != nil {
		return nil, err
	}
	c, ok := n.chunks[h]
	if lostReply(f) {
		return nil, n.replyLost()
	}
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
	f, err := n.begin("Verify", fmt.Sprintf("n=%d quarantine=%v", len(hashes), quarantine))
	if err != nil {
		return nil, err
	}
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
	if lostReply(f) {
		return nil, n.replyLost()
	}
	return out, nil
}

// List returns up to limit chunk hashes in hash order, strictly after `after`.
func (n *SimNode) List(after *store.Hash, limit int) ([]store.Hash, bool, error) {
	f, err := n.begin("List", "")
	if err != nil {
		return nil, false, err
	}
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
	out, more := all, false
	if len(all) > limit {
		out, more = all[:limit], true
	}
	if lostReply(f) {
		return nil, false, n.replyLost()
	}
	return out, more, nil
}

// BeginGC starts a garbage collection session. The node accepts DeleteOld only
// with the newest token and only until the lease runs out, by its own clock.
func (n *SimNode) BeginGC(lease time.Duration) (uint64, error) {
	f, err := n.begin("BeginGC", "")
	if err != nil {
		return 0, err
	}
	n.gcToken = n.rng.Uint64() | 1
	d := lease
	if n.mut == MutLongLease {
		d = 8 * lease // the planted bug: the node grants a lease far longer than asked
	}
	n.gcExpires = n.now().Add(d)
	if lostReply(f) {
		return 0, n.replyLost() // the node has a session that nobody knows the token of
	}
	return n.gcToken, nil
}

// DeleteOld removes each chunk only if it is at least minAge old by this
// node's clock, and only under the current lease. The whole call is atomic:
// nothing else runs inside it.
func (n *SimNode) DeleteOld(hashes []store.Hash, minAge time.Duration, token uint64) ([]store.DeleteStatus, int64, error) {
	f, err := n.begin("DeleteOld", fmt.Sprintf("n=%d", len(hashes)))
	if err != nil {
		return nil, 0, err
	}
	if n.mut != MutNoLease {
		if token == 0 || token != n.gcToken || !n.now().Before(n.gcExpires) {
			return nil, 0, store.ErrLeaseExpired
		}
	}
	limit := len(hashes)
	if f == FaultPartial {
		limit = n.rng.Intn(len(hashes) + 1)
	}
	out := make([]store.DeleteStatus, len(hashes))
	var victims []store.Hash
	now := n.now()
	for i := 0; i < limit; i++ {
		h := hashes[i]
		c, ok := n.chunks[h]
		switch {
		case !ok:
			out[i] = store.DeleteMissing
		case n.mut != MutIgnoreAge && now.Sub(c.mtime) < minAge:
			out[i] = store.DeleteTooYoung
		default:
			out[i] = store.DeleteDeleted
			victims = append(victims, h)
		}
	}
	if n.mut == MutNonAtomicDelete && len(victims) > 0 {
		// The planted bug: the age was checked above, but other actors may run
		// before the deletes below, and nothing is checked again.
		n.y("DeleteOld", "(between the age check and the delete)")
	}
	var freed int64
	var deleted []DeletedCopy
	for _, h := range victims {
		if c, ok := n.chunks[h]; ok {
			freed += int64(len(c.data))
			deleted = append(deleted, DeletedCopy{Hash: h, Age: n.now().Sub(c.mtime)})
			delete(n.chunks, h)
		}
	}
	if len(deleted) > 0 {
		n.lost()
		if n.onDelete != nil {
			n.onDelete(n, deleted)
		}
	}
	if lostReply(f) {
		return nil, 0, n.replyLost()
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
