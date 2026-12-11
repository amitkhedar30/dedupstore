package cluster

import (
	"errors"
	"fmt"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

// BeginGC starts a garbage collection session on this node's store.
func (n *LocalNode) BeginGC(lease time.Duration) (uint64, error) {
	return n.s.BeginGC(lease), nil
}

// List returns up to limit chunk hashes in hash order, strictly after `after`.
func (n *LocalNode) List(after *store.Hash, limit int) ([]store.Hash, bool, error) {
	return n.s.List(after, limit)
}

// DeleteOld deletes each chunk only if it is at least minAge old, under the lease.
func (n *LocalNode) DeleteOld(hashes []store.Hash, minAge time.Duration, token uint64) ([]store.DeleteStatus, int64, error) {
	out := make([]store.DeleteStatus, len(hashes))
	var freed int64
	for i, h := range hashes {
		st, size, err := n.s.DeleteOldLeased(h, minAge, token)
		if err != nil {
			return nil, 0, err
		}
		out[i] = st
		freed += size
	}
	return out, freed, nil
}

// now is the clock GC uses to enforce its own deadline. Tests replace it.
var now = time.Now

// ErrGCTooSlow means GC stopped because its lease ran out (or a newer GC took
// over). Nothing is lost: run it again.
var ErrGCTooSlow = errors.New("cluster: garbage collection ran past its lease and stopped; run it again")

const (
	gcListPage    = 16384 // hashes per List call
	gcDeleteBatch = 1024  // hashes per DeleteOld call
)

// GCOptions controls a garbage collection run.
type GCOptions struct {
	// Grace is the minimum age a chunk must have (by its node's clock) before
	// it may be deleted.
	Grace time.Duration
	// Lease is how long each node lets this run delete, counted by the node's own
	// clock from the moment it was told to begin. It must be shorter than Grace.
	// Zero means Grace/2.
	Lease time.Duration
	// Delete makes GC delete garbage. Without it GC only reports, and takes no lease.
	Delete bool
	// Force allows GC to proceed when no snapshot references any chunk even
	// though nodes hold chunks.
	Force bool
	// Now is the clock GC uses for its own deadline. nil means the real clock.
	Now func() time.Time
}

func (o GCOptions) clock() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return now()
}

// GCReport describes what a GC run found and did. Counts are chunk copies on
// nodes, except LiveChunks, which counts distinct chunks.
type GCReport struct {
	LiveChunks int   // distinct chunks referenced by snapshots or pending records
	Scanned    int   // chunk copies found on reachable nodes
	Garbage    int   // copies not referenced by anything
	Deleted    int   // garbage copies deleted
	TooYoung   int   // garbage copies kept because they are younger than the grace period
	Gone       int   // garbage copies that disappeared before they could be deleted
	FreedBytes int64 // bytes freed by the deletions

	NodeErrors map[string]error // nodes that could not be listed or swept
}

// Problems reports whether any node could not be processed.
func (r GCReport) Problems() bool { return len(r.NodeErrors) > 0 }

type gcNodeResult struct {
	scanned, garbage, deleted, tooYoung, gone int
	freed                                     int64
	err                                       error
}

// GC deletes chunks that nothing references.
//
// The order of operations is the safety argument:
//  1. every node starts a lease, and from then on accepts deletions from this
//     run only until the lease runs out, by the node's own clock;
//  2. only then does loadLive read what is referenced (pending records first,
//     then published snapshots);
//  3. then each node is swept, under its lease.
//
// Why a backup running at the same time is safe. A backup writes a pending
// record, then pins its chunks (refreshing them on at least a write quorum of
// replicas), then publishes. If its record was written before step 2 read the
// records, GC sees it and keeps its chunks. If it was written after, its pin
// happens after step 1 started, so the pinned copies are younger than the
// lease on that node, and the lease is shorter than the grace period, so they
// cannot be old enough to delete. If GC is paused, the lease runs out on the
// nodes, whatever the paused process believes about the time.
//
// If loadLive fails, nothing is deleted: an unreadable snapshot must never be
// mistaken for one that references nothing.
func (c *Cluster) GC(loadLive func() ([]store.Hash, error), opt GCOptions) (GCReport, error) {
	var rep GCReport
	if opt.Grace <= 0 {
		return rep, errors.New("cluster: the grace period must be positive")
	}
	lease := opt.Lease
	if lease <= 0 {
		lease = opt.Grace / 2
	}
	if lease >= opt.Grace {
		return rep, fmt.Errorf("cluster: the lease (%v) must be shorter than the grace period (%v)", lease, opt.Grace)
	}
	mark := opt.clock()
	deadline := mark.Add(lease)

	// 1. A lease on every node, before anything is read. A dry run deletes
	// nothing, so it takes no lease and cannot disturb a real run.
	tokens := make([]uint64, len(c.nodes))
	leaseErrs := make([]error, len(c.nodes))
	if opt.Delete {
		c.each(len(c.nodes), func(i int) {
			tokens[i], leaseErrs[i] = c.nodes[i].BeginGC(lease)
		})
	}

	// 2. What is referenced.
	liveList, err := loadLive()
	if err != nil {
		return rep, fmt.Errorf("cluster: cannot tell which chunks are referenced, so nothing was deleted: %w", err)
	}
	live := make(map[store.Hash]struct{}, len(liveList))
	for _, h := range liveList {
		live[h] = struct{}{}
	}
	rep.LiveChunks = len(live)

	if len(live) == 0 && !opt.Force {
		for _, n := range c.nodes {
			if hs, _, err := n.List(nil, 1); err == nil && len(hs) > 0 {
				return rep, fmt.Errorf("cluster: nothing references any chunk, but node %s holds chunks; refusing to treat all of them as garbage (wrong repository? pass force to override)", n.ID())
			}
		}
	}

	// 3. The sweep.
	results := make([]gcNodeResult, len(c.nodes))
	c.each(len(c.nodes), func(i int) {
		results[i] = gcNode(c.nodes[i], tokens[i], leaseErrs[i], live, opt, deadline)
	})

	tooSlow := false
	for i, n := range c.nodes {
		r := results[i]
		rep.Scanned += r.scanned
		rep.Garbage += r.garbage
		rep.Deleted += r.deleted
		rep.TooYoung += r.tooYoung
		rep.Gone += r.gone
		rep.FreedBytes += r.freed
		if r.err != nil {
			if errors.Is(r.err, ErrGCTooSlow) {
				tooSlow = true
				continue
			}
			if rep.NodeErrors == nil {
				rep.NodeErrors = make(map[string]error)
			}
			rep.NodeErrors[n.ID()] = r.err
		}
	}
	if tooSlow {
		return rep, ErrGCTooSlow
	}
	return rep, nil
}

// gcNode lists one node's chunks page by page and deletes the unreferenced
// ones in batches, so memory stays bounded.
func gcNode(n Node, token uint64, leaseErr error, live map[store.Hash]struct{}, opt GCOptions, deadline time.Time) gcNodeResult {
	var res gcNodeResult
	if opt.Delete && leaseErr != nil {
		res.err = fmt.Errorf("could not start a garbage collection session: %w", leaseErr)
		return res
	}
	var toDelete []store.Hash

	sweep := func() error {
		if len(toDelete) == 0 {
			return nil
		}
		// Not needed for safety (the node enforces the lease), but it saves
		// requests that would be refused anyway.
		if opt.clock().After(deadline) {
			return ErrGCTooSlow
		}
		st, freed, err := n.DeleteOld(toDelete, opt.Grace, token)
		if errors.Is(err, store.ErrLeaseExpired) {
			return ErrGCTooSlow
		}
		if err != nil {
			return err
		}
		if len(st) != len(toDelete) {
			return fmt.Errorf("node %s answered %d of %d hashes", n.ID(), len(st), len(toDelete))
		}
		for _, s := range st {
			switch s {
			case store.DeleteDeleted:
				res.deleted++
			case store.DeleteTooYoung:
				res.tooYoung++
			case store.DeleteMissing:
				res.gone++
			}
		}
		res.freed += freed
		toDelete = toDelete[:0]
		return nil
	}

	var after *store.Hash
	for {
		hashes, more, err := n.List(after, gcListPage)
		if err != nil {
			res.err = err
			return res
		}
		for _, h := range hashes {
			res.scanned++
			if _, ok := live[h]; ok {
				continue
			}
			res.garbage++
			if !opt.Delete {
				continue
			}
			toDelete = append(toDelete, h)
			if len(toDelete) >= gcDeleteBatch {
				if err := sweep(); err != nil {
					res.err = err
					return res
				}
			}
		}
		if !more || len(hashes) == 0 {
			break
		}
		last := hashes[len(hashes)-1]
		after = &last
	}
	if err := sweep(); err != nil {
		res.err = err
	}
	return res
}
