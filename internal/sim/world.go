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
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// Config describes one kind of run.
type Config struct {
	Nodes    int
	Replicas int
	Quorum   int

	// Grace is the garbage collection grace period. Backups may run for half
	// of it, the same rule the command line enforces.
	Grace time.Duration
	// TickMax: the clock advances by 1ms up to TickMax before every step.
	TickMax time.Duration
	// MaxSkew: every node's clock is offset from the virtual clock by a random
	// amount up to this, in either direction.
	MaxSkew time.Duration

	Clients     int
	ClientOps   int
	OperatorOps int
}

// DefaultConfig is the configuration the tests use.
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

// Options controls what a run records.
type Options struct {
	KeepTrace bool
}

// Stats counts what a run did, so tests can check that it exercised something.
type Stats struct {
	Backups             int
	BackupsTooSlow      int
	Restores            int
	RestoresAfterDelete int // restores that failed because the snapshot had been deleted
	Deleted             int
	GCRuns              int
	GCTooSlow           int
	GCGarbage           int // unreferenced chunk copies GC found
	GCDeleted           int // chunk copies GC deleted during the run
	Scrubs              int
}

// Add accumulates o into s.
func (s *Stats) Add(o Stats) {
	s.Backups += o.Backups
	s.BackupsTooSlow += o.BackupsTooSlow
	s.Restores += o.Restores
	s.RestoresAfterDelete += o.RestoresAfterDelete
	s.Deleted += o.Deleted
	s.GCRuns += o.GCRuns
	s.GCTooSlow += o.GCTooSlow
	s.GCGarbage += o.GCGarbage
	s.GCDeleted += o.GCDeleted
	s.Scrubs += o.Scrubs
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

// World is the state of one run.
type World struct {
	cfg  Config
	seed int64
	tmp  string
	t0   time.Time

	clock   *Clock
	trace   *Trace
	sched   *Sched
	tickRng *rand.Rand

	nodes    []*SimNode
	nodeByID map[string]*SimNode
	cl       *cluster.Cluster
	repoDir  string
	repo     *backup.Repo // the referee's handle, used by the invariant checks
	pool     [][]byte
	setupErr error

	suffix map[string]*int // snapshot-ID suffixes handed out, per repository handle

	// The model: what ought to be true.
	published []string // snapshot IDs, in the order clients saw them published
	deleted   map[string]bool
	expected  map[string]tree

	// Bookkeeping for the S1 check.
	snapChunks map[string][]store.Hash
	lastIDs    string
	copyLoss   bool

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
		cfg:        cfg,
		seed:       seed,
		tmp:        tmp,
		t0:         time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC),
		nodeByID:   make(map[string]*SimNode),
		suffix:     make(map[string]*int),
		deleted:    make(map[string]bool),
		expected:   make(map[string]tree),
		snapChunks: make(map[string][]store.Hash),
		repoDir:    filepath.Join(tmp, "repo"),
	}
	w.clock = NewClock(w.t0)
	w.trace = NewTrace(opt.KeepTrace)
	w.sched = NewSched(w.stream("sched"))
	w.tickRng = w.stream("tick")

	skewRng := w.stream("skew")
	var nodes []cluster.Node
	for i := 0; i < cfg.Nodes; i++ {
		var skew time.Duration
		if cfg.MaxSkew > 0 {
			skew = time.Duration(skewRng.Int63n(int64(2*cfg.MaxSkew))) - cfg.MaxSkew
		}
		n := NewSimNode(fmt.Sprintf("node%d", i), w.clock, skew)
		n.yield = w.sched.Yield
		n.onLoss = func() { w.copyLoss = true }
		w.nodes = append(w.nodes, n)
		w.nodeByID[n.id] = n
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
	w.repo = w.newRepo("ref")
	if w.setupErr != nil {
		err := w.setupErr
		w.close()
		return nil, err
	}
	return w, nil
}

func (w *World) close() { _ = os.RemoveAll(w.tmp) }

// newRepo opens a handle on the shared repository. Each handle numbers its own
// snapshots, so the harness can tell exactly which handle published what.
func (w *World) newRepo(tag string) *backup.Repo {
	r, err := backup.OpenRepoWithChunks(w.repoDir, w.cl)
	if err != nil {
		if w.setupErr == nil {
			w.setupErr = err
		}
		return nil
	}
	calls := new(int)
	w.suffix[tag] = calls
	r.MaxDuration = w.cfg.Grace / 2
	r.Now = w.clock.Now
	r.NewSuffix = func() string {
		*calls++
		return fmt.Sprintf("%s-%04d", tag, *calls)
	}
	return r
}

func (w *World) errStr(err error) string {
	return strings.ReplaceAll(err.Error(), w.tmp, "<tmp>")
}

// violation builds the error that reports a broken invariant.
func (w *World) violation(inv, format string, args ...any) error {
	msg := strings.ReplaceAll(fmt.Sprintf(format, args...), w.tmp, "<tmp>")
	return fmt.Errorf("seed %d: invariant %s violated at step %d (t=%dms): %s",
		w.seed, inv, w.sched.Steps(), w.clock.Now().Sub(w.t0).Milliseconds(), msg)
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
	w.trace.Addf("step %d t=%dms %s: %s", step, w.clock.Now().Sub(w.t0).Milliseconds(), a.Name, a.pending)
}

func (w *World) after(step int, a *Actor) error {
	if w.failure != nil {
		return w.failure
	}
	return w.checkS1()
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
		err = w.finalChecks()
	}
	if err != nil && !strings.HasPrefix(err.Error(), "seed ") {
		err = fmt.Errorf("seed %d: %w", seed, err)
	}
	res.Steps = w.sched.Steps()
	res.Digest = w.trace.Digest()
	res.Stats = w.stats
	res.Trace = w.trace.Lines()
	res.Err = err
	return res
}
