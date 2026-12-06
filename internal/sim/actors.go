package sim

import (
	"errors"
	"path/filepath"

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
	before := *w.suffix[tag]
	faultsBefore := w.actorFaults[a.Name]
	w.trace.Addf("%s: backup (%s) files=%d", a.Name, desc, len(files))

	id, st, err := repo.Backup(src)

	// The handle numbers a snapshot only when it publishes one.
	published := *w.suffix[tag] - before
	hit := w.actorFaults[a.Name] != faultsBefore
	switch {
	case err == nil:
		if published != 1 {
			w.failf("S3", "a successful backup published %d snapshots, want exactly 1", published)
		}
		w.published = append(w.published, id)
		w.expected[id] = want
		w.stats.Backups++
		w.trace.Addf("%s: backup published %s chunks=%d new=%d", a.Name, id, st.Chunks, st.NewChunks)
	case errors.Is(err, backup.ErrRunTooLong):
		if published != 0 {
			w.failf("S3", "a refused backup published %d snapshots, want 0", published)
		}
		w.stats.BackupsTooSlow++
		w.trace.Addf("%s: backup refused, it ran too long", a.Name)
	case hit:
		if published != 0 {
			w.failf("S3", "a failed backup published %d snapshots, want 0", published)
		}
		w.stats.BackupsFailed++
		w.trace.Addf("%s: backup failed after a fault, which is allowed: %s", a.Name, w.errStr(err))
	default:
		w.failf("S3", "backup failed although none of its calls met a fault: %s", w.errStr(err))
	}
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
		w.failf("harness", "deleting snapshot %s: %s", id, w.errStr(err))
	}
	w.stats.Deleted++
	w.trace.Addf("%s: deleted snapshot %s", a.Name, id)
}

func (w *World) gc(a *Actor, repo *backup.Repo, del bool) {
	w.trace.Addf("%s: gc start delete=%v", a.Name, del)
	if err := w.markReferenced(); err != nil {
		w.failf("harness", "reading the snapshots at the start of GC: %s", w.errStr(err))
	}
	defer func() { w.gcMark = nil }()
	faultsBefore := w.actorFaults[a.Name]

	load := repo.ChunkHashes
	readFault := w.cfg.Faults && !w.quiet && w.faultRng.Float64() < 0.05
	if readFault {
		w.stats.ReadFaults++
		w.trace.Addf("%s: the snapshot store becomes unreadable for this run", a.Name)
		load = func() ([]store.Hash, error) {
			if w.cfg.Mutant == MutEmptyOnLoadError {
				return nil, nil // the planted bug: unreadable counts as "references nothing"
			}
			return nil, errReadFault
		}
	}

	rep, err := w.cl.GC(load, cluster.GCOptions{
		Grace:  w.cfg.Grace,
		Delete: del,
		Force:  true, // the empty-live-set guard is a command-line safety, tested elsewhere
		Now:    w.gcNow,
	})
	w.gcFrozen, w.gcStalled = nil, false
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
