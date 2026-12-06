package cluster

import (
	"errors"
	"fmt"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

// List returns up to limit chunk hashes in hash order, strictly after `after`.
func (n *LocalNode) List(after *store.Hash, limit int) ([]store.Hash, bool, error) {
	return n.s.List(after, limit)
}

// DeleteOld deletes each chunk only if it is at least minAge old.
func (n *LocalNode) DeleteOld(hashes []store.Hash, minAge time.Duration) ([]store.DeleteStatus, int64, error) {
	out := make([]store.DeleteStatus, len(hashes))
	var freed int64
	for i, h := range hashes {
		st, size, err := n.s.DeleteOld(h, minAge)
		if err != nil {
			return nil, 0, err
		}
		out[i] = st
		freed += size
	}
	return out, freed, nil
}

// now is the clock GC uses to enforce its deadline. Tests replace it.
var now = time.Now

// ErrGCTooSlow means GC stopped because it ran longer than half the grace
// period. See GC for why that limit exists.
var ErrGCTooSlow = errors.New("cluster: garbage collection ran longer than half the grace period and stopped; chunks written meanwhile could otherwise be deleted")

const (
	gcListPage    = 16384 // hashes per List call
	gcDeleteBatch = 1024  // hashes per DeleteOld call
)

// GCOptions controls a garbage collection run.
type GCOptions struct {
	// Grace is the minimum age a chunk must have (by its node's clock) before
	// it may be deleted. It must be at least twice the longest backup.
	Grace time.Duration
	// Delete makes GC delete garbage. Without it GC only reports.
	Delete bool
	// Force allows GC to proceed when no snapshot references any chunk even
	// though nodes hold chunks.
	Force bool

	// Now is the clock GC uses for its deadline. nil means the real clock.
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
	LiveChunks int   // distinct chunks referenced by snapshots
	Scanned    int   // chunk copies found on reachable nodes
	Garbage    int   // copies not referenced by any snapshot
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

// GC deletes chunks that no snapshot references.
//
// loadLive returns the hashes referenced by every snapshot. GC records the
// time before calling it, so any snapshot published later is simply not seen.
// If loadLive fails, nothing is deleted: an unreadable snapshot must never be
// mistaken for one that references nothing.
//
// Why this is safe against a backup running at the same time:
//   - A backup refreshes (touches) every chunk it finds already stored, and
//     every chunk it writes is new, so everything a backup relies on has a
//     modification time no older than the backup's start.
//   - A backup refuses to publish a snapshot if it ran for half the grace
//     period or longer.
//   - Nodes delete a chunk only if it is at least Grace old, and do the age
//     check and the delete atomically with respect to the touch.
//   - GC stops sweeping once half the grace period has passed since it began.
//
// A chunk used by a snapshot published after GC began was touched or written
// less than half a grace period before that publish, and GC deletes nothing
// later than half a grace period after it began, so at deletion time the chunk
// is younger than the grace period and is kept.
func (c *Cluster) GC(loadLive func() ([]store.Hash, error), opt GCOptions) (GCReport, error) {
	var rep GCReport
	if opt.Grace <= 0 {
		return rep, errors.New("cluster: the grace period must be positive")
	}
	mark := opt.clock()
	deadline := mark.Add(opt.Grace / 2)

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
				return rep, fmt.Errorf("cluster: no snapshot references any chunk, but node %s holds chunks; refusing to treat all of them as garbage (wrong repository? pass force to override)", n.ID())
			}
		}
	}

	results := make([]gcNodeResult, len(c.nodes))
	c.each(len(c.nodes), func(i int) {
		results[i] = gcNode(c.nodes[i], live, opt, deadline)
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
func gcNode(n Node, live map[store.Hash]struct{}, opt GCOptions, deadline time.Time) gcNodeResult {
	var res gcNodeResult
	var toDelete []store.Hash

	sweep := func() error {
		if len(toDelete) == 0 {
			return nil
		}
		if opt.clock().After(deadline) {
			return ErrGCTooSlow
		}
		st, freed, err := n.DeleteOld(toDelete, opt.Grace)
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
