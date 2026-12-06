package sim

import (
	"errors"
	"path/filepath"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/cluster"
)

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
	w.trace.Addf("%s: backup (%s) files=%d", a.Name, desc, len(files))

	id, st, err := repo.Backup(src)

	// The handle numbers a snapshot only when it publishes one.
	published := *w.suffix[tag] - before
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
	default:
		w.failf("S3", "backup failed although no fault is injected: %s", w.errStr(err))
	}
}

func (w *World) restoreCheck(a *Actor, repo *backup.Repo, id string) {
	out := w.restoreCompare(repo, id)
	switch {
	case out.harness != nil:
		w.failf("harness", "%v", out.harness)
	case out.err != nil:
		if w.deleted[id] {
			w.stats.RestoresAfterDelete++
			w.trace.Addf("%s: restore of deleted snapshot %s failed, which is allowed", a.Name, id)
			return
		}
		w.failf("S2", "restoring live snapshot %s failed: %s", id, w.errStr(out.err))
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
	rep, err := w.cl.GC(repo.ChunkHashes, cluster.GCOptions{
		Grace:  w.cfg.Grace,
		Delete: del,
		Force:  true, // the empty-live-set guard is a command-line safety, tested elsewhere
		Now:    w.clock.Now,
	})
	switch {
	case err == nil:
		if rep.Problems() {
			w.failf("GC", "node errors although no fault is injected: %v", rep.NodeErrors)
		}
		if del && rep.Deleted+rep.TooYoung+rep.Gone != rep.Garbage {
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
	rep := cluster.ScrubReport{}
	rep = w.cl.Scrub(hs, cluster.ScrubOptions{Repair: repair})
	if rep.Chunks != len(hs) {
		w.failf("scrub", "checked %d chunks, asked for %d", rep.Chunks, len(hs))
	}
	w.stats.Scrubs++
	// Not asserted here: a snapshot can be deleted and its chunks collected
	// while a scrub of it is in progress, so "lost" is legitimate mid-run.
	w.trace.Addf("%s: scrub repair=%v chunks=%d healthy=%d degraded=%d lost=%d repaired=%d",
		a.Name, repair, rep.Chunks, rep.Healthy, rep.Degraded, rep.Lost, rep.RepairedCopies)
}
