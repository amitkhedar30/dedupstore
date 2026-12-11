package sim

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/cluster"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// anyGood reports whether some node holds an uncorrupted copy of the chunk.
func (w *World) anyGood(h store.Hash) bool {
	for _, n := range w.nodes {
		if n.Good(h) {
			return true
		}
	}
	return false
}

// checkS1 is checked after every step.
//
// S1: every chunk of every published snapshot has at least one good copy on
// some node's disk. It only needs re-checking when the set of snapshots
// changed or some copy may have been lost.
func (w *World) checkS1() error {
	ids, err := w.repo.List()
	if err != nil {
		return w.violation("harness", "listing snapshots: %v", err)
	}
	key := strings.Join(ids, ",")
	if key == w.lastIDs && !w.copyLoss {
		return nil
	}
	w.lastIDs, w.copyLoss = key, false

	for _, id := range ids {
		hs, ok := w.snapChunks[id]
		if !ok {
			snap, err := w.repo.LoadSnapshot(id)
			if err != nil {
				return w.violation("harness", "loading snapshot %s: %s", id, w.errStr(err))
			}
			seen := map[store.Hash]bool{}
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
		}
		for _, h := range hs {
			if !w.anyGood(h) {
				return w.violation("S1", "snapshot %s: chunk %x has no good copy on any node", id, h[:8])
			}
		}
	}
	return nil
}

type restoreOutcome struct {
	err      error  // Restore itself failed
	mismatch string // the restored files differ from the model
	harness  error  // the simulator's own file handling failed
}

// restoreCompare restores a snapshot and compares it with the model (S2).
func (w *World) restoreCompare(repo *backup.Repo, id string) restoreOutcome {
	want, ok := w.expected[id]
	if !ok {
		return restoreOutcome{harness: fmt.Errorf("no expected content recorded for snapshot %s", id)}
	}
	dst, err := os.MkdirTemp(w.tmp, "restore-")
	if err != nil {
		return restoreOutcome{harness: err}
	}
	defer os.RemoveAll(dst)
	if err := repo.Restore(id, dst); err != nil {
		return restoreOutcome{err: err}
	}
	got, err := readTree(dst)
	if err != nil {
		return restoreOutcome{harness: err}
	}
	return restoreOutcome{mismatch: diffTrees(got, want)}
}

// finalChecks heals the cluster, collects garbage, and then checks that
// everything that should exist does, and nothing else does.
// finalChecks heals the cluster, collects garbage, and then checks that
// everything that should exist does, and nothing else does.
func (w *World) finalChecks() error {
	w.trace.Addf("final: converge")
	if w.meta != nil {
		if err := w.meta.settle(); err != nil {
			return err
		}
	}

	// S6: the repository and the model agree on which snapshots exist.
	ids, err := w.repo.List()
	if err != nil {
		return w.violation("harness", "listing snapshots: %v", err)
	}
	want := append([]string(nil), w.liveIDs()...)
	sort.Strings(want)
	got := append([]string(nil), ids...)
	sort.Strings(got)
	if w.meta != nil {
		// A delete with no answer may or may not have happened: accept either.
		var kept []string
		for _, id := range want {
			if w.meta.deleteUnknown[id] {
				continue
			}
			kept = append(kept, id)
		}
		want = kept
		var present []string
		for _, id := range got {
			if w.meta.deleteUnknown[id] {
				continue
			}
			present = append(present, id)
		}
		got = present
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		return w.violation("S6", "the repository lists snapshots %v but the model expects %v", got, want)
	}

	// S7: no backup is running any more, so none may have left a pending record.
	// With a metadata group, a backup one of whose catalog calls got no answer may
	// have left one; the final collection below must expire it.
	pend, err := w.repo.PendingIDs()
	if err != nil {
		return w.violation("harness", "listing pending records: %v", err)
	}
	if w.meta != nil {
		var bad []string
		for _, id := range pend {
			if rec := w.meta.recs[id]; rec == nil || !rec.uncertain {
				bad = append(bad, id)
			}
		}
		pend = bad
	}
	if len(pend) != 0 {
		return w.violation("S7", "pending records %v were left behind although no backup is running", pend)
	}

	// Let everything become old enough to collect, repair, and collect.
	w.clock.Advance(3 * w.cfg.Grace)
	if w.meta != nil {
		w.clock.Advance(w.ttl) // and every pending record old enough to expire
		w.meta.advance()
	}
	hs, err := w.repo.ChunkHashes()
	if err != nil {
		return w.violation("harness", "listing chunks: %s", w.errStr(err))
	}
	rep := w.cl.Scrub(hs, cluster.ScrubOptions{Repair: true})
	if rep.Problems() {
		return w.violation("S5", "scrub with repair left problems: %+v", rep)
	}
	live := func() ([]store.Hash, error) {
		if err := w.markReferenced(); err != nil {
			return nil, err
		}
		gcRepo := w.repo
		if w.meta != nil {
			gcRepo = w.finalRepo // through the group, like every other GC
		}
		out, expired, err := gcRepo.LiveForGC(w.clock.Now(), w.ttl)
		if err != nil && w.meta != nil {
			err = fmt.Errorf("L1: the metadata group did not answer after it was healed: %w", err)
		}
		w.stats.PendingExpired += expired
		return out, err
	}
	grep, err := w.cl.GC(live, cluster.GCOptions{
		Grace: w.cfg.Grace, Lease: w.cfg.lease(), Delete: true, Force: true, Now: w.clock.Now,
	})
	w.gcMark = nil
	if w.failure != nil {
		return w.failure
	}
	if err != nil {
		return w.violation("GC", "final collection failed: %s", w.errStr(err))
	}
	if grep.Problems() {
		return w.violation("GC", "final collection hit node errors: %v", grep.NodeErrors)
	}
	w.trace.Addf("final: gc deleted=%d garbage=%d", grep.Deleted, grep.Garbage)

	// S4: no leaks. Every chunk still stored is referenced by some snapshot.
	liveSet := make(map[store.Hash]bool, len(hs))
	for _, h := range hs {
		liveSet[h] = true
	}
	for _, n := range w.nodes {
		for _, h := range n.Hashes() {
			if !liveSet[h] {
				return w.violation("S4", "%s still holds chunk %x that no snapshot references, after a full collection", n.id, h[:8])
			}
		}
	}

	// S5: everything that is referenced is healthy and fully replicated.
	rep2 := w.cl.Scrub(hs, cluster.ScrubOptions{})
	if rep2.Healthy != len(hs) || rep2.Problems() {
		return w.violation("S5", "final scrub: %+v, want all %d chunks healthy", rep2, len(hs))
	}
	for _, h := range hs {
		for _, id := range w.cl.Replicas(h) {
			if !w.nodeByID[id].Good(h) {
				return w.violation("S5", "chunk %x has no good copy on its replica %s after repair", h[:8], id)
			}
		}
	}

	// S2: every surviving snapshot restores byte for byte.
	for _, id := range ids {
		out := w.restoreCompare(w.repo, id)
		switch {
		case out.harness != nil:
			return w.violation("harness", "%v", out.harness)
		case out.err != nil:
			return w.violation("S2", "final restore of %s failed: %s", id, w.errStr(out.err))
		case out.mismatch != "":
			return w.violation("S2", "final restore of %s returned wrong data: %s", id, out.mismatch)
		}
	}
	w.trace.Addf("final: %d snapshots restored, %d chunks healthy", len(ids), len(hs))

	if w.meta != nil {
		// The final collection expired every pending record, and the group's own
		// end-of-run checks (R1 to R5, C1, and R4 for every call made) must pass.
		if err := w.meta.settle(); err != nil {
			return err
		}
		if left := w.meta.pendingLeft(); len(left) != 0 {
			return w.violation("S7", "pending records %v survived the final collection", left)
		}
		if err := w.meta.finish(); err != nil {
			return err
		}
	}
	return nil
}
