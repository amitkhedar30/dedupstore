package sim

import (
	"bytes"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/catalog"
	"github.com/amitkhedar30/dedupstore/internal/manifest"
	"github.com/amitkhedar30/dedupstore/internal/raftsim"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// Meta mode: snapshot metadata lives in a replicated catalog, a 3-node Raft group
// simulated by raftsim in its external mode. The group shares the simulator's
// virtual clock: before every scheduler step it is advanced to the current
// virtual time, so its crashes, partitions and message delays happen on the same
// timeline as the chunk cluster's. A catalog call sends a request to the group
// and yields to the scheduler until an answer arrives; it retries every
// metaRetryMs and gives up after metaDeadlineMs, and a write that gave up has an
// unknown outcome.
//
// Extra checks in this mode, besides the group's own (R1 to R5, C1, D1) and the
// linearizability of every call the backup, GC and scrub code made (R4):
//
//	S3  a backup that reported "unknown" may turn out published, at any later
//	    time. The model then adopts it, and it must restore byte for byte. A backup
//	    that reported "not published" must never turn out published.
//	S7  a pending record may be left behind only by a backup one of whose catalog
//	    calls got no answer; the final garbage collection must expire all of them.
//
// The referee reads the group's committed state directly (raftsim.Engine.Truth),
// never through the network, so it cannot be fooled by the same faults.

const (
	metaRetryMs    = 300
	metaDeadlineMs = 1500
	metaFinalMs    = 10000 // how long a call made after healing may take
)

// MetaMutant is a deliberately planted bug in the metadata path.
type MetaMutant int

const (
	MetaMutNone MetaMutant = iota
	// MetaNoAnswerIsNo: the client side reports a promote that got no answer as a
	// definite "not published", although it may still be applied later.
	MetaNoAnswerIsNo
	// MetaReplyOnAppend: the group's leader answers a write before it commits.
	MetaReplyOnAppend
	// MetaStaleRead: the group's leader answers a read without going through the log.
	MetaStaleRead
	// MetaNoFinishedIDs: the state machine forgets which IDs were deleted, aborted
	// or expired.
	MetaNoFinishedIDs
	// MetaNonIdempotentPut: the state machine does not recognise a repeated put.
	MetaNonIdempotentPut
)

var metaMutantNames = []string{
	MetaMutNone:          "none",
	MetaNoAnswerIsNo:     "meta-no-answer-is-no",
	MetaReplyOnAppend:    "meta-reply-on-append",
	MetaStaleRead:        "meta-stale-read",
	MetaNoFinishedIDs:    "meta-no-finished-ids",
	MetaNonIdempotentPut: "meta-non-idempotent-put",
}

func (m MetaMutant) String() string {
	if int(m) >= 0 && int(m) < len(metaMutantNames) {
		return metaMutantNames[m]
	}
	return fmt.Sprintf("meta-mutant(%d)", int(m))
}

// AllMetaMutants lists every planted bug in the metadata path.
func AllMetaMutants() []MetaMutant {
	return []MetaMutant{MetaNoAnswerIsNo, MetaReplyOnAppend, MetaStaleRead, MetaNoFinishedIDs, MetaNonIdempotentPut}
}

// ParseMetaMutant turns a name back into a MetaMutant.
func ParseMetaMutant(s string) (MetaMutant, error) {
	var names []string
	for _, m := range AllMetaMutants() {
		if m.String() == s {
			return m, nil
		}
		names = append(names, m.String())
	}
	return MetaMutNone, fmt.Errorf("unknown meta mutant %q (want one of %v)", s, names)
}

// ConfigName is the configuration in which the mutant is expected to show up.
func (m MetaMutant) ConfigName() string {
	if m == MetaNoAnswerIsNo {
		return "meta-outage"
	}
	return "meta-chaos"
}

// RunConfig returns the configuration for running with this mutant.
func (m MetaMutant) RunConfig() Config {
	c, _ := ConfigByName(m.ConfigName())
	c.MetaMutant = m
	return c
}

func (m MetaMutant) raftMutant() raftsim.Mutant {
	switch m {
	case MetaReplyOnAppend:
		return raftsim.MutReplyOnAppend
	case MetaStaleRead:
		return raftsim.MutStaleRead
	case MetaNoFinishedIDs:
		return raftsim.MutNoFinishedIDs
	case MetaNonIdempotentPut:
		return raftsim.MutNonIdempotentPut
	}
	return raftsim.MutNone
}

type backupVerdict int

const (
	bvInflight  backupVerdict = iota // the backup has not returned yet
	bvPublished                      // it reported success
	bvUnknown                        // it reported "unknown"; it may be published later
	bvAdopted                        // it reported "unknown" and turned out published
	bvFailed                         // it reported "not published"
)

// backupRec is what the referee knows about one snapshot ID that a backup put.
type backupRec struct {
	tag       string
	verdict   backupVerdict
	uncertain bool // one of the backup's catalog calls got no answer
	want      tree // the contents the snapshot must have if it is published
	counted   bool // already counted in Stats.LingeringPending
}

type metaWorld struct {
	w *World
	e *raftsim.Engine

	recs          map[string]*backupRec
	recording     map[string]*[]string // actor -> IDs it put during the backup in progress
	lastExpire    map[string]uint64    // actor -> log index of the application that answered its last ExpireAndRead
	deleteUnknown map[string]bool      // deletes with no answer: the snapshot may or may not exist
	lastTruth     uint64
	dirty         bool // a verdict changed since the last reconcile
}

func newMetaWorld(w *World, keepTrace bool) *metaWorld {
	level := w.cfg.Meta
	if level == "" {
		level = "chaos"
	}
	cfg := raftsim.ExternalConfig(level)
	if !w.cfg.Faults && level != "quiet" {
		cfg = raftsim.ExternalConfig("quiet")
	}
	cfg.Mutant = w.cfg.MetaMutant.raftMutant()
	return &metaWorld{
		w:             w,
		e:             raftsim.NewExternal(w.seed+1_000_003, cfg, raftsim.Options{KeepTrace: keepTrace}),
		recs:          map[string]*backupRec{},
		recording:     map[string]*[]string{},
		lastExpire:    map[string]uint64{},
		deleteUnknown: map[string]bool{},
	}
}

func (m *metaWorld) nowMs() int64 { return int64(m.w.clock.Now().Sub(m.w.t0) / time.Millisecond) }

// advance brings the group up to the simulator's virtual time.
func (m *metaWorld) advance() {
	if err := m.e.AdvanceTo(m.nowMs()); err != nil && m.w.failure == nil {
		m.w.failure = m.asViolation(err)
	}
}

// asViolation turns a violation found by the group's own checks into the
// simulator's kind, keeping the invariant's name.
func (m *metaWorld) asViolation(err error) error {
	var v *raftsim.Violation
	if errors.As(err, &v) {
		return &Violation{Seed: m.w.seed, Inv: v.Inv, Step: m.w.sched.Steps(), AtMs: v.AtMs, Msg: "metadata group: " + v.Msg}
	}
	return err
}

// Submit implements backup.Submitter. Called by an actor it yields to the
// scheduler until the answer arrives or the deadline passes. Called outside an
// actor (the final checks) it moves time forward itself.
func (m *metaWorld) Submit(cmd catalog.Command) (catalog.Result, error) {
	w := m.w
	a := w.sched.current
	if a != nil && cmd.Op == catalog.OpPutPending {
		if rec := m.recording[a.Name]; rec != nil {
			*rec = append(*rec, cmd.ID)
		}
		m.recs[cmd.ID] = &backupRec{tag: a.Name}
	}
	call := m.e.Submit(cmd)
	start := m.nowMs()
	lastSend := start
	deadline := int64(metaDeadlineMs)
	if a == nil {
		deadline = metaFinalMs
	}
	for {
		if a != nil {
			w.sched.Yield("meta." + cmd.Op.String())
		} else {
			w.clock.Advance(2 * time.Millisecond)
			m.advance()
			if w.failure != nil {
				return catalog.Result{}, w.failure
			}
		}
		if call.Done() {
			if a != nil && cmd.Op == catalog.OpExpireAndRead {
				m.lastExpire[a.Name] = call.Applied()
			}
			return call.Result(), nil
		}
		now := m.nowMs()
		if now-start >= deadline {
			call.GiveUp()
			if a != nil {
				w.actorFaults[a.Name]++
				w.trace.Addf("env: the metadata group did not answer %s's %s", a.Name, cmd.Op)
			}
			w.stats.MetaNoAnswer++
			return catalog.Result{}, backup.ErrNoAnswer
		}
		if now-lastSend >= metaRetryMs {
			call.Resend()
			lastSend = now
			w.stats.MetaResends++
		}
	}
}

// noAnswerIsNo is the planted bug MetaNoAnswerIsNo.
type noAnswerIsNo struct{ inner backup.Submitter }

func (n noAnswerIsNo) Submit(cmd catalog.Command) (catalog.Result, error) {
	res, err := n.inner.Submit(cmd)
	if errors.Is(err, backup.ErrNoAnswer) && cmd.Op == catalog.OpPromote {
		return catalog.Result{Status: catalog.ErrNotPending}, nil
	}
	return res, err
}

// truthSubmitter answers reads from the group's committed state, without the
// network and without time passing. It is the referee's view.
type truthSubmitter struct{ m *catalog.Machine }

func (t truthSubmitter) Submit(cmd catalog.Command) (catalog.Result, error) {
	if !cmd.Op.IsRead() {
		panic("sim: the referee's view of the catalog is read-only")
	}
	return t.m.Apply(cmd), nil
}

// repoFor returns a repository handle whose catalog is the metadata group.
func (m *metaWorld) repoFor(cs store.ChunkStore, tag string) *backup.Repo {
	if tag == "ref" {
		return backup.OpenRepoWithCatalog(cs, backup.NewRaftCatalog(truthSubmitter{m.e.Truth()}))
	}
	var sub backup.Submitter = m
	if m.w.cfg.MetaMutant == MetaNoAnswerIsNo {
		sub = noAnswerIsNo{inner: sub}
	}
	return backup.OpenRepoWithCatalog(cs, backup.NewRaftCatalog(sub))
}

// begin starts recording the snapshot IDs an actor's backup puts.
func (m *metaWorld) begin(actor string) { m.recording[actor] = &[]string{} }

// end settles what the referee believes about the IDs the backup put. id is the
// snapshot ID Backup returned, if any; hit says whether one of the backup's
// catalog calls got no answer.
func (m *metaWorld) end(actor, id string, err error, hit bool, want tree) {
	ids := m.recording[actor]
	delete(m.recording, actor)
	if ids == nil {
		return
	}
	m.dirty = true
	for _, x := range *ids {
		rec := m.recs[x]
		rec.uncertain = hit
		switch {
		case x == id && err == nil:
			rec.verdict = bvPublished
		case x == id && errors.Is(err, backup.ErrOutcomeUnknown):
			rec.verdict, rec.want = bvUnknown, want
		default:
			rec.verdict = bvFailed
		}
	}
}

// reconcile compares the committed catalog with the model, whenever the catalog
// has changed. A published snapshot the model does not know is either the
// delayed publication of a backup that reported "unknown" (adopted: S3 requires
// the model to follow) or a violation of S3.
func (m *metaWorld) reconcile() {
	w := m.w
	if w.failure != nil || (!m.dirty && m.e.TruthIndex() == m.lastTruth) {
		return
	}
	m.dirty = false
	m.lastTruth = m.e.TruthIndex()
	for _, s := range m.e.Truth().Apply(catalog.Command{Op: catalog.OpList}).Published {
		if _, known := w.expected[s.ID]; known {
			continue
		}
		rec := m.recs[s.ID]
		switch {
		case rec == nil:
			w.failure = w.violation("S3", "snapshot %s is published, but no backup of this run put it", s.ID)
			return
		case rec.verdict == bvInflight:
			// the backup that put it has not returned yet
		case rec.verdict == bvUnknown:
			rec.verdict = bvAdopted
			w.published = append(w.published, s.ID)
			w.expected[s.ID] = rec.want
			w.stats.BackupsAdopted++
			w.trace.Addf("meta: snapshot %s, reported unknown by %s, is published; the model adopts it", s.ID, rec.tag)
		default:
			w.failure = w.violation("S3", "snapshot %s by %s is published although its backup reported that it was not", s.ID, rec.tag)
			return
		}
	}
}

// markFromExpire records, for I1, the chunks that the published snapshots
// referenced at the moment the group applied the ExpireAndRead that answered
// this GC: exactly what that GC must keep.
func (m *metaWorld) markFromExpire(actor string) {
	w := m.w
	view, ok := m.e.PublishedAt(m.lastExpire[actor])
	if !ok {
		if w.cfg.MetaMutant != MetaMutNone {
			w.gcMark = nil // a planted bug can answer without applying anything
			return
		}
		w.failf("harness", "no record of the ExpireAndRead that answered %s", actor)
	}
	mark := map[store.Hash]string{}
	for _, s := range view {
		snap, err := manifest.Decode(bytes.NewBufferString(s.Manifest))
		if err != nil {
			w.failf("harness", "decoding snapshot %s: %v", s.ID, err)
		}
		for _, f := range snap.Files {
			for _, c := range f.Chunks {
				if _, seen := mark[store.Hash(c.Hash)]; !seen {
					mark[store.Hash(c.Hash)] = s.ID
				}
			}
		}
	}
	w.gcMark = mark
}

// truthHas reports whether the committed catalog holds the published snapshot.
func (m *metaWorld) truthHas(id string) bool {
	r := m.e.Truth().Apply(catalog.Command{Op: catalog.OpGet, ID: id})
	return r.Status == catalog.OK && r.Where == catalog.InPublished
}

// pendingLeft lists the pending records in the committed catalog.
func (m *metaWorld) pendingLeft() []string {
	var out []string
	for _, s := range m.e.Truth().Apply(catalog.Command{Op: catalog.OpList}).Pending {
		out = append(out, s.ID)
	}
	sort.Strings(out)
	return out
}

// settle lets every request still in the network arrive, then reconciles.
func (m *metaWorld) settle() error {
	m.w.clock.Advance(4 * time.Second)
	m.advance()
	m.reconcile()
	return m.w.failure
}

// finish runs the group's own end-of-run checks, including the linearizability
// of every call the system made.
func (m *metaWorld) finish() error {
	err := m.e.Finish()
	m.w.stats.Meta = m.e.Stats()
	m.w.trace.Addf("meta: group digest %s", m.e.Digest())
	if err != nil {
		return m.asViolation(err)
	}
	return nil
}
