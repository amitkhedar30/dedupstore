package sim

import (
	"errors"
	"path/filepath"
	"strings"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/cluster"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// errReadFault is injected when the snapshot store is made unreadable.
var errReadFault = errors.New("sim: the snapshot store could not be read")

// clientFn is a backup client: it edits its own source tree, backs it up,
// restores snapshots to check them, and deletes snapshots.
func (w *World) clientFn(k int) func(a *Actor) {
	tag := "c" + string(rune('0'+k))
	rng := w.stream(tag)
	repo := w.newRepo(tag)
	src := filepath.Join(w.tmp, "src-"+tag)
	counter := 0
	files := newTree(rng, w.pool, &counter)

	return func(a *Actor) {
		for op := 0; op < w.cfg.ClientOps; op++ {
			choice := rng.Intn(100)
			live := w.liveIDs()
			switch {
			case op == 0:
				w.backup(a, repo, tag, src, files, "initial")
			case choice < 50:
				w.backup(a, repo, tag, src, files, mutate(rng, files, w.pool, &counter))
			case choice < 62:
				w.backup(a, repo, tag, src, files, "unchanged")
			case choice < 85 && len(live) > 0:
				w.restoreCheck(a, repo, live[rng.Intn(len(live))])
			case choice >= 85 && len(live) > 0:
				w.deleteSnapshot(a, repo, live[rng.Intn(len(live))])
			}
		}
	}
}

// operatorFn runs the maintenance commands: garbage collection and scrub.
func (w *World) operatorFn() func(a *Actor) {
	rng := w.stream("operator")
	repo := w.newRepo("op")
	return func(a *Actor) {
		for op := 0; op < w.cfg.OperatorOps; op++ {
			switch r := rng.Intn(100); {
			case r < 15:
				w.scrub(a, repo, false)
			case r < 35:
				w.scrub(a, repo, true)
			case r < 45:
				w.gc(a, repo, false)
			default:
				w.gc(a, repo, true)
			}
		}
	}
}

func (w *World) backup(a *Actor, repo *backup.Repo, tag, src string, files tree, desc string) {
	if err := writeTree(src, files); err != nil {
		w.failf("harness", "writing the source tree: %v", err)
	}
	want := cloneTree(files) // what this snapshot must contain
	faultsBefore := w.actorFaults[a.Name]
	w.trace.Addf("%s: backup (%s) files=%d", a.Name, desc, len(files))

	if w.meta != nil {
		w.meta.begin(a.Name)
	}
	id, st, err := repo.Backup(src)
	hit := w.actorFaults[a.Name] != faultsBefore
	if w.meta != nil {
		w.meta.end(a.Name, id, err, hit, want)
	}

	switch {
	case errors.Is(err, backup.ErrOutcomeUnknown):
		// The catalog did not say whether the promote happened. The snapshot may
		// be published now or at any later time; reconcile adopts it then.
		w.stats.BackupsUnknown++
		w.trace.Addf("%s: backup %s has an unknown outcome: %s", a.Name, id, w.errStr(err))
		w.meta.reconcile()
		w.checkAftermath(tag, "", hit)
		return
	case err == nil:
		w.published = append(w.published, id)
		w.expected[id] = want
		w.stats.Backups++
		w.trace.Addf("%s: backup published %s chunks=%d new=%d", a.Name, id, st.Chunks, st.NewChunks)
	case errors.Is(err, backup.ErrRunTooLong):
		w.stats.BackupsTooSlow++
		w.trace.Addf("%s: backup refused, it ran too long", a.Name)
	case errors.Is(err, backup.ErrPendingExpired):
		w.stats.BackupsExpired++
		w.trace.Addf("%s: backup could not publish, GC expired its pending record", a.Name)
	case errors.Is(err, store.ErrChunkLost):
		w.stats.BackupsPinFailed++
		w.trace.Addf("%s: backup stopped, a chunk it needs is no longer safely stored: %s", a.Name, w.errStr(err))
	case hit:
		w.stats.BackupsFailed++
		w.trace.Addf("%s: backup failed after a fault, which is allowed: %s", a.Name, w.errStr(err))
	default:
		w.failf("S3", "backup failed although none of its calls met a fault: %s", w.errStr(err))
	}
	w.checkAftermath(tag, id, hit)
}

// checkAftermath is invariant S3: after any backup returns, it left no pending
// record behind, a successful one is published, and a failed one published
// nothing.
//
// With the metadata in a Raft group two of these are weaker. A backup one of
// whose catalog calls got no answer (hit) may leave its pending record, which
// garbage collection expires later. And a backup that reported "unknown" may
// have published (id is empty then): it is adopted by the model as soon as the
// catalog shows it, which may be later still.
func (w *World) checkAftermath(tag, id string, hit bool) {
	marker := "-" + tag + "-"
	pend, err := w.repo.PendingIDs()
	if err != nil {
		w.failf("harness", "listing pending records: %s", w.errStr(err))
	}
	for _, p := range pend {
		if strings.Contains(p, marker) {
			if rec := w.recOf(p); rec != nil && rec.uncertain {
				// Left by a backup (this one, or an earlier one of this actor) one of
				// whose catalog calls got no answer; garbage collection expires it.
				if !rec.counted {
					rec.counted = true
					w.stats.LingeringPending++
				}
				continue
			}
			w.failf("S3", "the backup by %s returned but left its pending record %s behind", tag, p)
		}
	}
	ids, err := w.repo.List()
	if err != nil {
		w.failf("harness", "listing snapshots: %s", w.errStr(err))
	}
	found := false
	for _, p := range ids {
		if p == id {
			found = true
		}
		if _, known := w.expected[p]; !known && strings.Contains(p, marker) {
			if w.meta != nil && w.meta.recs[p] != nil && w.meta.recs[p].verdict == bvInflight {
				continue // a backup of this actor that is still running
			}
			w.failf("S3", "snapshot %s by %s is published although its backup reported failure", p, tag)
		}
	}
	if id != "" && !found {
		w.failf("S3", "backup by %s reported snapshot %s, but it is not published", tag, id)
	}
}

// recOf returns what the referee knows about a snapshot ID in meta mode.
func (w *World) recOf(id string) *backupRec {
	if w.meta == nil {
		return nil
	}
	return w.meta.recs[id]
}

func (w *World) restoreCheck(a *Actor, repo *backup.Repo, id string) {
	faultsBefore := w.actorFaults[a.Name]
	out := w.restoreCompare(repo, id)
	hit := w.actorFaults[a.Name] != faultsBefore
	switch {
	case out.harness != nil:
		w.failf("harness", "%v", out.harness)
	case out.err != nil:
		switch {
		case w.deleted[id]:
			w.stats.RestoresAfterDelete++
			w.trace.Addf("%s: restore of deleted snapshot %s failed, which is allowed", a.Name, id)
		case hit:
			w.stats.RestoresFailedUnderFaults++
			w.trace.Addf("%s: restore of %s failed after a fault, which is allowed: %s", a.Name, id, w.errStr(out.err))
		default:
			w.failf("S2", "restoring live snapshot %s failed although none of its calls met a fault: %s", id, w.errStr(out.err))
		}
	case out.mismatch != "":
		w.failf("S2", "restoring snapshot %s returned wrong data: %s", id, out.mismatch)
	default:
		w.stats.Restores++
		w.trace.Addf("%s: restored %s, contents correct", a.Name, id)
	}
}

func (w *World) deleteSnapshot(a *Actor, repo *backup.Repo, id string) {
	w.deleted[id] = true
	if err := repo.DeleteSnapshot(id); err != nil {
		switch {
		case w.meta != nil && errors.Is(err, backup.ErrOutcomeUnknown):
			// The delete may or may not have happened; the final comparison accepts either.
			w.meta.deleteUnknown[id] = true
			w.stats.DeletesUnknown++
			w.trace.Addf("%s: delete of %s has an unknown outcome", a.Name, id)
			return
		case w.meta != nil && !w.meta.truthHas(id):
			// "Not found" from a retry whose first attempt removed it, or from a
			// delete of the same snapshot by another actor: it is gone either way.
		default:
			w.failf("harness", "deleting snapshot %s: %s", id, w.errStr(err))
		}
	}
	w.stats.Deleted++
	w.trace.Addf("%s: deleted snapshot %s", a.Name, id)
}

func (w *World) gc(a *Actor, repo *backup.Repo, del bool) {
	w.trace.Addf("%s: gc start delete=%v", a.Name, del)
	faultsBefore := w.actorFaults[a.Name]

	readFault := w.cfg.Faults && !w.quiet && w.faultRng.Float64() < 0.05
	if readFault {
		w.stats.ReadFaults++
		w.trace.Addf("%s: the snapshot store becomes unreadable for this run", a.Name)
	}
	ttl := w.ttl
	if !del {
		ttl = 0 // a dry run changes nothing, so it expires nothing
	}
	live := func() ([]store.Hash, error) {
		if readFault {
			if w.cfg.Mutant == MutEmptyOnLoadError {
				return nil, nil // the planted bug: unreadable counts as "references nothing"
			}
			return nil, errReadFault
		}
		// The harness records what is referenced at the very moment GC reads it.
		// With a directory no other actor can run in between, so this is exactly
		// GC's live set. With a metadata group the read takes time, so the mark is
		// taken from the group's own log, at the entry that answered GC.
		if w.meta == nil {
			if err := w.markReferenced(); err != nil {
				w.failf("harness", "reading the snapshots at the start of GC: %s", w.errStr(err))
			}
		}
		if w.cfg.Mutant == MutPendingIgnored {
			return repo.ChunkHashes() // the planted bug: pending records do not count
		}
		hs, expired, err := repo.LiveForGC(w.gcNow(), ttl)
		if w.meta != nil && err == nil {
			w.meta.markFromExpire(a.Name)
		}
		w.stats.PendingExpired += expired
		if expired > 0 {
			w.trace.Addf("%s: gc expired %d pending records", a.Name, expired)
		}
		return hs, err
	}

	rep, err := w.cl.GC(live, cluster.GCOptions{
		Grace:  w.cfg.Grace,
		Lease:  w.cfg.lease(),
		Delete: del,
		Force:  true, // the empty-live-set guard is a command-line safety, tested elsewhere
		Now:    w.gcNow,
	})
	w.gcFrozen, w.gcStalled = nil, false
	w.gcMark = nil
	hit := w.actorFaults[a.Name] != faultsBefore

	switch {
	case readFault:
		// I4: if the snapshots cannot be read, GC must stop and delete nothing.
		if err == nil {
			w.failf("I4", "garbage collection carried on although the snapshots could not be read")
		}
		if !errors.Is(err, errReadFault) {
			w.failf("I4", "garbage collection failed for another reason: %s", w.errStr(err))
		}
		if rep.Deleted != 0 {
			w.failf("I4", "garbage collection deleted %d copies although the snapshots could not be read", rep.Deleted)
		}
	case err == nil:
		if rep.Problems() && !hit {
			w.failf("GC", "node errors although none of its calls met a fault: %v", rep.NodeErrors)
		}
		if del && !hit && rep.Deleted+rep.TooYoung+rep.Gone != rep.Garbage {
			w.failf("GC", "report does not add up: deleted %d + young %d + gone %d != garbage %d",
				rep.Deleted, rep.TooYoung, rep.Gone, rep.Garbage)
		}
		if !del && rep.Deleted != 0 {
			w.failf("GC", "a dry run deleted %d copies", rep.Deleted)
		}
	case errors.Is(err, cluster.ErrGCTooSlow):
		w.stats.GCTooSlow++
	case w.meta != nil && errors.Is(err, backup.ErrNoAnswer):
		// Without the catalog GC cannot know what is referenced, so it must stop
		// before deleting anything (the same rule as I4).
		if rep.Deleted != 0 {
			w.failf("I4", "garbage collection deleted %d copies although the catalog did not answer", rep.Deleted)
		}
		w.stats.GCNoCatalog++
	default:
		w.failf("GC", "unexpected error: %s", w.errStr(err))
	}
	w.stats.GCRuns++
	w.stats.GCGarbage += rep.Garbage
	w.stats.GCDeleted += rep.Deleted
	w.trace.Addf("%s: gc done live=%d scanned=%d garbage=%d deleted=%d young=%d gone=%d slow=%v",
		a.Name, rep.LiveChunks, rep.Scanned, rep.Garbage, rep.Deleted, rep.TooYoung, rep.Gone,
		errors.Is(err, cluster.ErrGCTooSlow))
}

func (w *World) scrub(a *Actor, repo *backup.Repo, repair bool) {
	hs, err := repo.ChunkHashes()
	if err != nil {
		if w.meta != nil {
			// The listing is one call per snapshot, so a snapshot deleted in between,
			// or a call with no answer, ends it. The scrub simply does not run.
			w.stats.ScrubsSkipped++
			w.trace.Addf("%s: scrub skipped, the snapshots could not be listed: %s", a.Name, w.errStr(err))
			return
		}
		w.failf("harness", "listing chunks for scrub: %s", w.errStr(err))
	}
	rep := w.cl.Scrub(hs, cluster.ScrubOptions{Repair: repair})
	if rep.Chunks != len(hs) {
		w.failf("scrub", "checked %d chunks, asked for %d", rep.Chunks, len(hs))
	}
	w.stats.Scrubs++
	// Not asserted here: a snapshot can be deleted and its chunks collected
	// while a scrub of it is in progress, so "lost" is legitimate mid-run.
	w.trace.Addf("%s: scrub repair=%v chunks=%d healthy=%d degraded=%d lost=%d repaired=%d",
		a.Name, repair, rep.Chunks, rep.Healthy, rep.Degraded, rep.Lost, rep.RepairedCopies)
}
