package sim

import (
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// chunksOf returns the distinct chunks of a published snapshot. Snapshots are
// immutable, so the result is cached.
func (w *World) chunksOf(id string) ([]store.Hash, error) {
	if hs, ok := w.snapChunks[id]; ok {
		return hs, nil
	}
	snap, err := w.repo.LoadSnapshot(id)
	if err != nil {
		return nil, err
	}
	seen := map[store.Hash]bool{}
	var hs []store.Hash
	for _, f := range snap.Files {
		for _, c := range f.Chunks {
			h := store.Hash(c.Hash)
			if !seen[h] {
				seen[h] = true
				hs = append(hs, h)
			}
		}
	}
	w.snapChunks[id] = hs
	return hs, nil
}

// referenced maps every chunk of every published snapshot to one snapshot that
// references it.
func (w *World) referenced() (map[store.Hash]string, error) {
	ids, err := w.repo.List()
	if err != nil {
		return nil, err
	}
	out := make(map[store.Hash]string)
	for _, id := range ids {
		hs, err := w.chunksOf(id)
		if err != nil {
			return nil, err
		}
		for _, h := range hs {
			if _, ok := out[h]; !ok {
				out[h] = id
			}
		}
	}
	return out, nil
}

// checkDeleted is invariant I1, checked at the level of single copies: GC must
// never delete a copy of a chunk that a published snapshot references, even if
// other copies survive. It is called by a node after DeleteOld removed chunks.
// checkDeleted is called by a node after DeleteOld removed copies.
//
// I1: GC never deletes a copy of a chunk that a snapshot referenced when this GC
// began. The harness recorded that set itself, without trusting GC.
//
// I2: a copy younger than the grace period is never deleted, by the deleting
// node's own clock. This is the protection that touching gives to chunks used
// by backups running while GC runs.
//
// A chunk used only by a snapshot published after GC's mark may lose its copy on
// a replica the backup could not reach: that is allowed by design, as long as
// the refreshed copies survive, and S1 checks that something does.
func (w *World) checkDeleted(n *SimNode, deleted []DeletedCopy) {
	if w.failure != nil {
		return
	}
	for _, d := range deleted {
		if d.Age < w.cfg.Grace {
			w.failure = w.violation("I2", "%s deleted its copy of chunk %x when it was only %dms old, under the %dms grace period",
				n.id, d.Hash[:8], d.Age.Milliseconds(), w.cfg.Grace.Milliseconds())
			return
		}
		if id, ok := w.gcMark[d.Hash]; ok {
			w.failure = w.violation("I1", "%s deleted its copy of chunk %x, which snapshot %s referenced when this GC began",
				n.id, d.Hash[:8], id)
			return
		}
	}
}

// markReferenced records which chunks the published snapshots reference right
// now. GC's first action is to read the snapshots, so calling this just before
// GC starts captures exactly what that GC must keep.
func (w *World) markReferenced() error {
	m, err := w.referenced()
	if err != nil {
		return err
	}
	w.gcMark = m
	return nil
}

// goodCopies counts the uncorrupted copies of a chunk on all disks.
func (w *World) goodCopies(h store.Hash) int {
	c := 0
	for _, n := range w.nodes {
		if n.Good(h) {
			c++
		}
	}
	return c
}

// canWipe reports whether losing this node's disk would leave every chunk it
// holds with at least two good copies elsewhere, so that the environment can
// never remove the last copy of anything.
func (w *World) canWipe(n *SimNode) bool {
	for h, c := range n.chunks {
		if !c.bad && w.goodCopies(h) < w.cfg.Replicas {
			return false
		}
	}
	return true
}
