// Package sim runs the real cluster, backup, garbage collection and scrub code
// against simulated nodes, a virtual clock and a seeded scheduler, and checks
// invariants after every step. A run is fully determined by its seed, so any
// failure can be replayed exactly.
package sim

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/cluster"
	"github.com/amitkhedar30/dedupstore/internal/raftsim"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// Config describes one kind of run.
type Config struct {
	Nodes    int
	Replicas int
	Quorum   int

	// Grace is the garbage collection grace period.
	Grace time.Duration
	// Lease is how long each node lets a garbage collection run delete. Zero
	// means Grace/2. It must be shorter than Grace.
	Lease time.Duration
	// PendingTTL is how old a pending record may get before garbage collection
	// expires it. Zero means each run picks 1, 2 or 4 grace periods from its seed.
	PendingTTL time.Duration
	// MaxBackup is the optional old-style limit on a backup's duration. Zero
	// means no limit, which is the default: safety does not depend on it.
	MaxBackup time.Duration
	// TickMax: the clock advances by 1ms up to TickMax before every step.
	TickMax time.Duration
	// MaxSkew: every node's clock is offset from the virtual clock by a random
	// amount up to this, in either direction.
	MaxSkew time.Duration

	Clients     int
	ClientOps   int
	OperatorOps int

	Jumps  bool // the clock sometimes jumps by up to a few grace periods
	Faults bool // crashes, lost calls, disk loss, corruption, unreadable snapshots
	Pauses bool // an actor is sometimes starved for a while (scheduling only)
	Stalls bool // processes are paused at the worst moments, with time passing

	StallKind string // "", "backup" or "gc": limits Stalls to one kind

	// Meta puts the snapshot metadata in a simulated Raft group instead of a
	// directory: "" (a directory), "quiet" (the group never fails), "chaos"
	// (crashes, partitions, loss, duplication, delay) or "outage" (the same, with a
	// majority often missing).
	Meta       string
	MetaMutant MetaMutant

	Mutant Mutant
}

func (c Config) lease() time.Duration {
	if c.Lease > 0 {
		return c.Lease
	}
	return c.Grace / 2
}

// DefaultConfig is the configuration without faults.
func DefaultConfig() Config {
	return Config{
		Nodes: 5, Replicas: 3, Quorum: 2,
		Grace:       1500 * time.Millisecond,
		TickMax:     20 * time.Millisecond,
		MaxSkew:     24 * time.Hour,
		Clients:     2,
		ClientOps:   14,
		OperatorOps: 12,
	}
}

// ChaosConfig adds clock jumps, every fault, and scheduling pauses. Clock jumps
// can land anywhere, including between a process's last time check and the
// action that depends on it.
func ChaosConfig() Config {
	c := DefaultConfig()
	c.Grace = 4 * time.Second
	c.Jumps, c.Faults, c.Pauses = true, true, true
	return c
}

// StallConfig also pauses processes at the worst moments, with time passing:
// a backup before its record, after its record, and just before it publishes,
// and the garbage collector after its last check, with its own clock frozen.
func StallConfig() Config {
	c := ChaosConfig()
	c.Stalls = true
	return c
}

// TightConfig is ChaosConfig with a lease at nine tenths of the grace period.
func TightConfig() Config {
	c := ChaosConfig()
	c.Lease = c.Grace * 9 / 10
	return c
}

// ConfigByName returns a named configuration.
func ConfigByName(name string) (Config, error) {
	switch name {
	case "", "default":
		return DefaultConfig(), nil
	case "chaos":
		return ChaosConfig(), nil
	case "stalls":
		return StallConfig(), nil
	case "stall-backup":
		c := StallConfig()
		c.StallKind = "backup"
		return c, nil
	case "stall-gc":
		c := StallConfig()
		c.StallKind = "gc"
		return c, nil
	case "tight":
		return TightConfig(), nil
	case "meta":
		c := DefaultConfig()
		c.Meta = "quiet"
		return c, nil
	case "meta-chaos":
		c := ChaosConfig()
		c.Meta = "chaos"
		return c, nil
	case "meta-stalls":
		c := StallConfig()
		c.Meta = "chaos"
		return c, nil
	case "meta-outage":
		c := ChaosConfig()
		c.Meta = "outage"
		return c, nil
	}
	return Config{}, fmt.Errorf("unknown config %q (want default, chaos, stalls, stall-backup, stall-gc, tight, meta, meta-chaos, meta-stalls or meta-outage)", name)
}

// Options controls what a run records.
type Options struct {
	KeepTrace bool
}

// Stats counts what a run did, so tests can check that it exercised something.
type Stats struct {
	Backups                   int
	BackupsTooSlow            int // refused by the optional duration limit
	BackupsPinFailed          int // stopped because a chunk was no longer safely stored
	BackupsExpired            int // could not publish because GC expired the pending record
	BackupsFailed             int // failed after a fault hit one of their calls
	Restores                  int
	RestoresAfterDelete       int // failed because the snapshot had been deleted
	RestoresFailedUnderFaults int
	Deleted                   int
	GCRuns                    int
	GCTooSlow                 int // stopped because the lease ran out
	GCGarbage                 int // unreferenced chunk copies GC found (counted once per run)
	GCDeleted                 int // chunk copies GC deleted during the run
	PendingExpired            int // pending records GC expired
	ReadFaults                int // GC runs whose snapshot store was made unreadable
	Scrubs                    int

	// Meta mode.
	BackupsUnknown   int // backups that reported "unknown"
	BackupsAdopted   int // of those, how many turned out published (counted when it happened)
	LingeringPending int // backups that left a pending record behind after a catalog call got no answer
	DeletesUnknown   int // deletes with no answer
	MetaNoAnswer     int // catalog calls that got no answer
	MetaResends      int // catalog requests sent again
	GCNoCatalog      int // GC runs that stopped because the catalog did not answer
	ScrubsSkipped    int // scrubs that could not list the snapshots
	Meta             raftsim.Stats

	Faults      int // calls hit by a fault
	Crashes     int
	Wipes       int
	Corruptions int
	Jumps       int
	Pauses      int
	Stalls      int
}

// Add accumulates o into s.
func (s *Stats) Add(o Stats) {
	s.Backups += o.Backups
	s.BackupsTooSlow += o.BackupsTooSlow
	s.BackupsPinFailed += o.BackupsPinFailed
	s.BackupsExpired += o.BackupsExpired
	s.BackupsFailed += o.BackupsFailed
	s.Restores += o.Restores
	s.RestoresAfterDelete += o.RestoresAfterDelete
	s.RestoresFailedUnderFaults += o.RestoresFailedUnderFaults
	s.Deleted += o.Deleted
	s.GCRuns += o.GCRuns
	s.GCTooSlow += o.GCTooSlow
	s.GCGarbage += o.GCGarbage
	s.GCDeleted += o.GCDeleted
	s.PendingExpired += o.PendingExpired
	s.ReadFaults += o.ReadFaults
	s.Scrubs += o.Scrubs
	s.BackupsUnknown += o.BackupsUnknown
	s.BackupsAdopted += o.BackupsAdopted
	s.LingeringPending += o.LingeringPending
	s.DeletesUnknown += o.DeletesUnknown
	s.MetaNoAnswer += o.MetaNoAnswer
	s.MetaResends += o.MetaResends
	s.GCNoCatalog += o.GCNoCatalog
	s.ScrubsSkipped += o.ScrubsSkipped
	s.Meta.Add(o.Meta)
	s.Faults += o.Faults
	s.Crashes += o.Crashes
	s.Wipes += o.Wipes
	s.Corruptions += o.Corruptions
	s.Jumps += o.Jumps
	s.Pauses += o.Pauses
	s.Stalls += o.Stalls
}

// Result is the outcome of one run.
type Result struct {
	Seed   int64
	Steps  int
	Digest string // identifies the whole trace; equal seeds must give equal digests
	Stats  Stats
	Trace  []string // only with Options.KeepTrace
	Err    error    // the first invariant violation, if any
}

// Violation is a broken invariant.
type Violation struct {
	Seed int64
	Inv  string
	Step int
	AtMs int64 // virtual milliseconds since the start of the run
	Msg  string
}

func (v *Violation) Error() string {
	return fmt.Sprintf("seed %d: invariant %s violated at step %d (t=%dms): %s", v.Seed, v.Inv, v.Step, v.AtMs, v.Msg)
}

// World is the state of one run.
type World struct {
	cfg  Config
	seed int64
	tmp  string
	t0   time.Time
	ttl  time.Duration // how old a pending record may get before GC expires it

	clock    *Clock
	trace    *Trace
	sched    *Sched
	tickRng  *rand.Rand
	envRng   *rand.Rand
	faultRng *rand.Rand

	nodes     []*SimNode
	nodeByID  map[string]*SimNode
	cl        *cluster.Cluster
	repoDir   string
	repo      *backup.Repo // the referee's handle, used by the invariant checks
	meta      *metaWorld   // nil unless the metadata lives in a Raft group
	finalRepo *backup.Repo // meta mode: a handle that reaches the group through the network, for the final checks
	pool      [][]byte
	setupErr  error

	// The model: what ought to be true.
	published []string // snapshot IDs, in the order clients saw them published
	deleted   map[string]bool
	expected  map[string]tree

	// Bookkeeping for the S1 and I1 checks.
	snapChunks map[string][]store.Hash
	lastIDs    string
	copyLoss   bool
	gcMark     map[store.Hash]string // chunks referenced when the running GC read its live set

	// The environment.
	quiet       bool           // no faults, jumps or stalls (the final checks)
	actorFaults map[string]int // faults that hit each actor's calls
	starved     *Actor
	starveLeft  int
	resumeJump  time.Duration // time that passes just before the starved actor resumes
	gcFrozen    *time.Time    // while the GC process is "paused": the time it believes it is
	gcStalled   bool

	failure error
	stats   Stats
}

// stream returns a random stream that depends only on the seed and the name,
// so adding a new consumer never changes what the others see.
func (w *World) stream(name string) *rand.Rand {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d/%s", w.seed, name)))
	return rand.New(rand.NewSource(int64(binary.BigEndian.Uint64(sum[:8]))))
}

func newWorld(seed int64, cfg Config, opt Options) (*World, error) {
	if cfg.TickMax <= 0 {
		cfg.TickMax = time.Millisecond
	}
	tmp, err := os.MkdirTemp("", "dedupsim-")
	if err != nil {
		return nil, err
	}
	w := &World{
		cfg:         cfg,
		seed:        seed,
		tmp:         tmp,
		t0:          time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC),
		nodeByID:    make(map[string]*SimNode),
		deleted:     make(map[string]bool),
		expected:    make(map[string]tree),
		snapChunks:  make(map[string][]store.Hash),
		actorFaults: make(map[string]int),
		repoDir:     filepath.Join(tmp, "repo"),
	}
	w.clock = NewClock(w.t0)
	w.trace = NewTrace(opt.KeepTrace)
	w.sched = NewSched(w.stream("sched"))
	w.sched.Pick = w.pick
	w.tickRng = w.stream("tick")
	w.envRng = w.stream("env")
	w.faultRng = w.stream("faults")
	if cfg.PendingTTL > 0 {
		w.ttl = cfg.PendingTTL
	} else {
		w.ttl = time.Duration([]int{1, 2, 4}[w.stream("ttl").Intn(3)]) * cfg.Grace
	}

	skewRng := w.stream("skew")
	var nodes []cluster.Node
	for i := 0; i < cfg.Nodes; i++ {
		var skew time.Duration
		if cfg.MaxSkew > 0 {
			skew = time.Duration(skewRng.Int63n(int64(2*cfg.MaxSkew))) - cfg.MaxSkew
		}
		id := fmt.Sprintf("node%d", i)
		n := NewSimNode(id, w.clock, skew)
		n.yield = w.sched.Yield
		n.onLoss = func() { w.copyLoss = true }
		n.onFault = w.onFault
		n.onDelete = w.checkDeleted
		n.decide = w.decideFault
		n.rng = w.stream("node-" + id)
		n.mut = cfg.Mutant
		w.nodes = append(w.nodes, n)
		w.nodeByID[id] = n
		nodes = append(nodes, n)
	}
	cl, err := cluster.New(nodes, cfg.Replicas, cfg.Quorum)
	if err != nil {
		w.close()
		return nil, err
	}
	// Run every fan-out as a plain loop, so that the order of node calls is
	// fixed and the run is deterministic.
	cl.Parallel = func(n int, fn func(i int)) {
		for i := 0; i < n; i++ {
			fn(i)
		}
	}
	w.cl = cl

	w.pool = makePool(w.stream("pool"))
	if cfg.Meta != "" {
		w.meta = newMetaWorld(w, opt.KeepTrace)
	}
	w.repo = w.newRepo("ref")
	if w.meta != nil {
		w.finalRepo = w.newRepo("final")
	}
	if w.setupErr != nil {
		err := w.setupErr
		w.close()
		return nil, err
	}
	return w, nil
}

func (w *World) close() { _ = os.RemoveAll(w.tmp) }

// newRepo opens a handle on the shared repository, as one process would.
func (w *World) newRepo(tag string) *backup.Repo {
	var cs store.ChunkStore = w.cl
	if w.cfg.Mutant == MutNoPin {
		cs = noPinStore{ChunkStore: w.cl}
	}
	var r *backup.Repo
	if w.meta != nil {
		r = w.meta.repoFor(cs, tag)
	} else {
		var err error
		r, err = backup.OpenRepoWithChunks(w.repoDir, cs)
		if err != nil {
			if w.setupErr == nil {
				w.setupErr = err
			}
			return nil
		}
	}
	calls := 0
	r.MaxDuration = w.cfg.MaxBackup
	r.Now = w.clock.Now
	r.NewSuffix = func() string {
		calls++
		return fmt.Sprintf("%s-%04d", tag, calls)
	}
	if w.cfg.Stalls && w.cfg.StallKind != "gc" {
		// Seams: the simulator can pause a backup at each of these points and let
		// a lot of time pass.
		r.BeforePending = func() { w.sched.Yield(tag + ".before-pending") }
		r.AfterPending = func() { w.sched.Yield(tag + ".after-pending") }
		r.BeforePublish = func() { w.sched.Yield(tag + ".publish") }
	}
	return r
}

func (w *World) errStr(err error) string {
	return strings.ReplaceAll(err.Error(), w.tmp, "<tmp>")
}

// violation builds the error that reports a broken invariant.
func (w *World) violation(inv, format string, args ...any) error {
	return &Violation{
		Seed: w.seed,
		Inv:  inv,
		Step: w.sched.Steps(),
		AtMs: w.clock.Now().Sub(w.t0).Milliseconds(),
		Msg:  strings.ReplaceAll(fmt.Sprintf(format, args...), w.tmp, "<tmp>"),
	}
}

// failf records a violation and stops the calling actor. Only actor code may
// call it.
func (w *World) failf(inv, format string, args ...any) {
	if w.failure == nil {
		w.failure = w.violation(inv, format, args...)
	}
	panic(errAborted)
}

// liveIDs lists the snapshots the model says exist.
func (w *World) liveIDs() []string {
	var out []string
	for _, id := range w.published {
		if !w.deleted[id] {
			out = append(out, id)
		}
	}
	return out
}

func (w *World) before(step int, a *Actor) {
	d := time.Millisecond + time.Duration(w.tickRng.Int63n(int64(w.cfg.TickMax)))
	w.clock.Advance(d)
	if !w.quiet {
		w.environment()
		if w.resumeJump > 0 && a == w.starved {
			w.clock.Advance(w.resumeJump)
			w.trace.Addf("env: %s resumes after %dms", a.Name, w.resumeJump.Milliseconds())
			w.resumeJump = 0
		}
	}
	if w.meta != nil {
		w.meta.advance()
		w.meta.reconcile()
	}
	w.trace.Addf("step %d t=%dms %s: %s", step, w.clock.Now().Sub(w.t0).Milliseconds(), a.Name, a.pending)
}

func (w *World) after(step int, a *Actor) error {
	if w.failure != nil {
		return w.failure
	}
	return w.checkS1()
}

// enterQuiet ends the chaos: every node is up and nothing else goes wrong.
func (w *World) enterQuiet() {
	w.quiet = true
	if w.meta != nil {
		w.meta.e.EnterQuiet()
	}
	for _, n := range w.nodes {
		n.down = false
	}
	w.gcFrozen, w.gcStalled = nil, false
	w.starved, w.starveLeft, w.resumeJump = nil, 0, 0
}

// gcNow is the clock the GC process believes in. While it is "paused" it keeps
// believing it is the moment it was paused.
func (w *World) gcNow() time.Time {
	if w.gcFrozen != nil {
		return *w.gcFrozen
	}
	return w.clock.Now()
}

func (w *World) onFault() {
	w.stats.Faults++
	if a := w.sched.current; a != nil {
		w.actorFaults[a.Name]++
		w.trace.Addf("env: a fault hits %s's call: %s", a.Name, a.pending)
	}
}

func (w *World) decideFault(n *SimNode, op string) Fault {
	if w.quiet || !w.cfg.Faults {
		return FaultNone
	}
	x := w.faultRng.Float64()
	switch {
	case x < 0.008:
		return FaultDropRequest
	case x < 0.016:
		return FaultDropResponse
	case x < 0.021 && (op == "PutBatch" || op == "DeleteOld"):
		return FaultPartial
	}
	return FaultNone
}

// environment runs before every step.
func (w *World) environment() {
	r := w.envRng
	if w.cfg.Jumps {
		jump := r.Float64() < 0.01
		size := w.cfg.Grace/4 + time.Duration(r.Int63n(int64(w.cfg.Grace*9/4)))
		// A jump can land anywhere: the protocol must not rely on any gap between
		// a process's time check and the action that depends on it being short.
		if jump {
			w.clock.Advance(size)
			w.stats.Jumps++
			w.trace.Addf("env: the clock jumps %dms", size.Milliseconds())
		}
	}
	if w.cfg.Faults {
		w.crashes(r)
		w.damage(r)
	}
}

func (w *World) crashes(r *rand.Rand) {
	var down, up []*SimNode
	for _, n := range w.nodes {
		if n.down {
			down = append(down, n)
		} else {
			up = append(up, n)
		}
	}
	if len(down) < 3 && len(up) > 0 && r.Float64() < 0.02 {
		n := up[r.Intn(len(up))]
		n.down = true
		w.stats.Crashes++
		w.trace.Addf("env: %s crashes", n.id)
	} else if len(down) > 0 && r.Float64() < 0.06 {
		n := down[r.Intn(len(down))]
		n.down = false
		n.gcToken = 0 // a restarted node has lost its garbage collection session
		w.trace.Addf("env: %s restarts", n.id)
	}
}

// damage loses data, but only data that is fully replicated: the environment
// alone can never destroy the last copy of anything, so any loss that shows up
// is the system's doing.
func (w *World) damage(r *rand.Rand) {
	if r.Float64() < 0.012 {
		n := w.nodes[r.Intn(len(w.nodes))]
		if hs := n.Hashes(); len(hs) > 0 {
			h := hs[r.Intn(len(hs))]
			if n.Good(h) && w.goodCopies(h) >= w.cfg.Replicas {
				n.Corrupt(h)
				w.stats.Corruptions++
				w.trace.Addf("env: a copy of chunk %x on %s is corrupted", h[:8], n.id)
			}
		}
	}
	if r.Float64() < 0.002 {
		n := w.nodes[r.Intn(len(w.nodes))]
		if len(n.chunks) > 0 && w.canWipe(n) {
			n.Wipe()
			w.stats.Wipes++
			w.trace.Addf("env: %s loses its disk", n.id)
		}
	}
}

func isBackupSeam(desc string) bool {
	return strings.HasSuffix(desc, ".before-pending") ||
		strings.HasSuffix(desc, ".after-pending") ||
		strings.HasSuffix(desc, ".publish")
}

// pick chooses the next actor. With pauses or stalls enabled it sometimes
// starves one actor for a while, which lets the others race ahead.
func (w *World) pick(ready []*Actor, rng *rand.Rand) *Actor {
	candidates := ready
	pauses := (w.cfg.Pauses || w.cfg.Stalls) && !w.quiet
	if pauses && w.starveLeft > 0 {
		w.starveLeft--
		var others []*Actor
		for _, x := range ready {
			if x != w.starved {
				others = append(others, x)
			}
		}
		if len(others) > 0 {
			candidates = others
		}
	}
	a := candidates[rng.Intn(len(candidates))]
	if pauses && w.starveLeft == 0 && len(ready) > 1 && w.maybeStall(a) {
		var others []*Actor
		for _, x := range ready {
			if x != a {
				others = append(others, x)
			}
		}
		a = others[rng.Intn(len(others))]
	}
	return a
}

// maybeStall may start pausing the actor that was about to run. It returns
// true if it did.
func (w *World) maybeStall(a *Actor) bool {
	r := w.envRng
	if w.cfg.Stalls {
		if w.cfg.StallKind != "gc" && isBackupSeam(a.pending) && r.Float64() < 0.5 {
			// A backup is paused at one of its seams, and a lot of time passes
			// before it goes on.
			d := w.cfg.Grace + time.Duration(r.Int63n(int64(2*w.cfg.Grace)))
			w.clock.Advance(d)
			w.starved, w.starveLeft = a, 20+r.Intn(50)
			w.stats.Stalls++
			w.trace.Addf("env: %s is paused at %q, and %dms pass", a.Name, a.pending, d.Milliseconds())
			return true
		}
		if w.cfg.StallKind != "backup" && a.Name == "operator" && strings.Contains(a.pending, ".DeleteOld") && !w.gcStalled && r.Float64() < 0.5 {
			// The GC process passed its deadline check and is then paused. Its own
			// clock view stays frozen, as if all its parallel sweeps had checked
			// before the pause; time passes for everyone else, including the nodes.
			t := w.clock.Now()
			w.gcFrozen = &t
			w.gcStalled = true
			w.resumeJump = w.cfg.Grace + time.Duration(r.Int63n(int64(2*w.cfg.Grace)))
			w.starved, w.starveLeft = a, 20+r.Intn(50)
			w.stats.Stalls++
			w.trace.Addf("env: the gc process is paused after its deadline check; it will resume %dms later", w.resumeJump.Milliseconds())
			return true
		}
	}
	if r.Float64() < 0.01 {
		w.starved, w.starveLeft = a, 10+r.Intn(50)
		w.stats.Pauses++
		w.trace.Addf("env: %s is paused for up to %d steps", a.Name, w.starveLeft)
		return true
	}
	return false
}

// Run executes one simulation and returns its result. It never panics.
func Run(seed int64, cfg Config, opt Options) (res Result) {
	res.Seed = seed
	defer func() {
		if r := recover(); r != nil {
			res.Err = fmt.Errorf("seed %d: the simulator itself panicked: %v", seed, r)
		}
	}()

	w, err := newWorld(seed, cfg, opt)
	if err != nil {
		res.Err = fmt.Errorf("seed %d: setup failed: %w", seed, err)
		return res
	}
	defer w.close()

	for k := 0; k < w.cfg.Clients; k++ {
		w.sched.Spawn(fmt.Sprintf("client%d", k), w.clientFn(k))
	}
	w.sched.Spawn("operator", w.operatorFn())
	if w.setupErr != nil {
		res.Err = fmt.Errorf("seed %d: setup failed: %w", seed, w.setupErr)
		return res
	}

	err = w.sched.Run(Hooks{Before: w.before, After: w.after})
	if err == nil {
		w.enterQuiet()
		err = w.finalChecks()
	}
	if err != nil && !strings.HasPrefix(err.Error(), "seed ") {
		err = fmt.Errorf("seed %d: %w", seed, err)
	}
	res.Steps = w.sched.Steps()
	res.Digest = w.trace.Digest()
	res.Stats = w.stats
	res.Trace = w.trace.Lines()
	if w.meta != nil && opt.KeepTrace {
		for _, l := range w.meta.e.TraceLines() {
			res.Trace = append(res.Trace, "raft: "+l)
		}
	}
	res.Err = err
	return res
}
