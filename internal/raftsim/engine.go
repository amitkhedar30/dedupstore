// Package raftsim runs Raft nodes inside a deterministic discrete-event
// simulation: virtual time, a simulated network that drops, duplicates, delays
// and partitions messages, simulated disks whose writes take time and whose
// in-flight write is torn when a node crashes, and invariants checked after
// every event. A run is fully determined
// by its seed, so any failure can be replayed exactly.
package raftsim

import (
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"math/rand"
	"sort"

	"github.com/amitkhedar30/dedupstore/internal/catalog"
	"github.com/amitkhedar30/dedupstore/internal/raft"
	"github.com/amitkhedar30/dedupstore/internal/wal"
)

// Config describes one kind of run. All times are virtual milliseconds.
type Config struct {
	Nodes int

	TickMs        int
	ElectionTick  int
	HeartbeatTick int
	MaxAppend     int

	MinDelayMs int
	MaxDelayMs int
	SlowProb   float64 // probability that a message is delayed a lot (which reorders)
	SlowMaxMs  int
	DropProb   float64
	DupProb    float64

	ChaosMs         int // how often the environment acts
	CrashProb       float64
	RestartProb     float64
	PartitionProb   float64
	HealProb        float64
	OldTermKillProb float64 // a leader that applies an entry of an earlier term is crashed soon after
	VoteKillProb    float64 // a node that has just sent a granted vote is crashed soon after
	VoteKillMaxMs   int     // how soon: between 1 and this many ms after the vote is sent
	CrashDropProb   float64 // a crash loses the messages the node still had in flight

	ClientMs int // how often a client proposes a command

	ChaosDurationMs int64
	HealDurationMs  int64
	FinalDurationMs int64

	WriteDelayMaxMs int // a write takes between 1 and this many ms to become durable

	// WAL: each node's log is a real wal.WAL on a crash-simulating file instead of the
	// abstract disk. A crash cuts the file at a random byte, and the node restarts from
	// what the WAL recovers. WALFaults plants bugs in the WAL.
	WAL            bool
	WALFaults      wal.Faults
	SyncDelayMaxMs int // the lying disk's hard state becomes durable this late, at most

	// Catalog mode: clients run a replicated catalog on top of the Raft group, and
	// the history they see is checked for linearizability. The client network is
	// separate from the Raft network, and deliberately messier, so that delayed
	// copies of a request reach a node long after the client has moved on.
	Catalog        bool
	CatClients     int
	CatRetryMs     int
	CatDeadlineMs  int
	CatExpireTTLMs int
	CatDropProb    float64
	CatDupProb     float64
	CatSlowProb    float64
	CatSlowMaxMs   int
	CatBudget      int // search steps the linearizability checker may use per history

	// CatNoCollisions stops clients from putting an ID that another client owns.
	// Without collisions, the only way to bring back a deleted or published ID is a
	// delayed copy of the owner's own request.
	CatNoCollisions bool

	Mutant Mutant
}

// DefaultConfig is a chaotic run: crashes, partitions, loss, duplication, reordering.
func DefaultConfig() Config {
	return Config{
		Nodes: 3, TickMs: 10, ElectionTick: 15, HeartbeatTick: 3,
		MaxAppend:  0, // each run picks 1, 2, 4 or no limit from its seed
		MinDelayMs: 1, MaxDelayMs: 15, SlowProb: 0.03, SlowMaxMs: 300,
		DropProb: 0.02, DupProb: 0.02,
		ChaosMs: 40, CrashProb: 0.03, RestartProb: 0.10, PartitionProb: 0.03, HealProb: 0.08,
		OldTermKillProb: 0.3, VoteKillProb: 0.15, VoteKillMaxMs: 10, CrashDropProb: 0.5,
		ClientMs:        20,
		ChaosDurationMs: 12000, HealDurationMs: 6000, FinalDurationMs: 2000,
		WriteDelayMaxMs: 8, SyncDelayMaxMs: 20,
	}
}

// DefaultCatalogConfig is DefaultConfig with the catalog workload switched on.
func DefaultCatalogConfig() Config {
	c := DefaultConfig()
	c.Catalog = true
	c.CatClients = 3
	c.CatRetryMs = 300
	c.CatDeadlineMs = 1500
	c.CatExpireTTLMs = 1500
	c.CatDropProb, c.CatDupProb, c.CatSlowProb, c.CatSlowMaxMs = 0.05, 0.10, 0.10, 1500
	c.CatBudget = 50_000_000
	return c
}

// QuietConfig has no faults at all.
func QuietConfig() Config {
	c := DefaultConfig()
	c.DropProb, c.DupProb, c.SlowProb = 0, 0, 0
	c.CrashProb, c.PartitionProb = 0, 0
	c.OldTermKillProb, c.VoteKillProb, c.CrashDropProb = 0, 0, 0
	return c
}

// Options controls what a run records.
type Options struct {
	KeepTrace bool
}

// Stats counts what a run did, so tests can check that it exercised something.
type Stats struct {
	Elections, Crashes, Restarts, Partitions, Heals int
	Proposed, Rejected, Acked                       int
	Delivered, Dropped, Duplicated                  int
	MaxTerm, MaxCommit                              uint64
	NemesisKills                                    int // leaders crashed after applying an entry of an earlier term
	VoteKills                                       int // nodes crashed shortly after granting a vote
	TornWrites                                      int // crashes that found a write in flight

	// Catalog mode.
	CatOps, CatUnknown, CatRepeatReplies int
	CatDropped, CatDuplicated            int
	CatStaleServed                       int // reads a deposed or current leader answered without the log (stale-read only)
	CatGaveUp                            int // histories the checker could not finish within its budget
	CatMaxHistory                        int
}

// Add accumulates o into s.
func (s *Stats) Add(o Stats) {
	s.Elections += o.Elections
	s.Crashes += o.Crashes
	s.Restarts += o.Restarts
	s.Partitions += o.Partitions
	s.Heals += o.Heals
	s.Proposed += o.Proposed
	s.Rejected += o.Rejected
	s.Acked += o.Acked
	s.Delivered += o.Delivered
	s.Dropped += o.Dropped
	s.Duplicated += o.Duplicated
	s.NemesisKills += o.NemesisKills
	s.VoteKills += o.VoteKills
	s.TornWrites += o.TornWrites
	s.CatOps += o.CatOps
	s.CatUnknown += o.CatUnknown
	s.CatRepeatReplies += o.CatRepeatReplies
	s.CatDropped += o.CatDropped
	s.CatDuplicated += o.CatDuplicated
	s.CatStaleServed += o.CatStaleServed
	s.CatGaveUp += o.CatGaveUp
	if o.CatMaxHistory > s.CatMaxHistory {
		s.CatMaxHistory = o.CatMaxHistory
	}
	if o.MaxTerm > s.MaxTerm {
		s.MaxTerm = o.MaxTerm
	}
	if o.MaxCommit > s.MaxCommit {
		s.MaxCommit = o.MaxCommit
	}
}

// Result is the outcome of one run.
type Result struct {
	Seed   int64
	Digest string // identifies the whole run; equal seeds must give equal digests
	Stats  Stats
	Trace  []string // only with Options.KeepTrace
	Err    error    // the first invariant violation, if any
}

// Violation is a broken invariant.
type Violation struct {
	Seed int64
	Inv  string
	AtMs int64
	Msg  string
}

func (v *Violation) Error() string {
	return fmt.Sprintf("seed %d: invariant %s violated at t=%dms: %s", v.Seed, v.Inv, v.AtMs, v.Msg)
}

type trace struct {
	h     hash.Hash
	keep  bool
	lines []string
}

func newTrace(keep bool) *trace { return &trace{h: sha256.New(), keep: keep} }

// add records a line in the digest, and keeps it if store is set and tracing is on.
func (t *trace) add(store bool, format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	t.h.Write([]byte(line))
	t.h.Write([]byte{'\n'})
	if store && t.keep {
		t.lines = append(t.lines, line)
	}
}

func (t *trace) digest() string { return hex.EncodeToString(t.h.Sum(nil)) }

type evKind uint8

const (
	evTick evKind = iota
	evDeliver
	evWrite
	evSync
	evChaos
	evClient
	evKill
	evReq  // catalog mode: a client request reaches a node
	evResp // catalog mode: a reply reaches a client
)

type event struct {
	at        int64
	seq       uint64
	kind      evKind
	node      int
	gen       uint64
	msg       raft.Message
	cancelled bool
	vote      bool // a kill caused by the vote nemesis
	op        *catOp
	resp      *catResp
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(*event)) }
func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

type simNode struct {
	id         int
	up         bool
	gen        uint64
	restarts   int
	core       *raft.Node
	drv        *raft.Driver
	disk       *simStorage
	cat        *catalog.Machine // catalog mode: this node's copy of the state machine
	applied    uint64
	lastRole   raft.Role
	lastTerm   uint64
	rolledTerm uint64
}

type proposal struct {
	term uint64
	data string
}

type ack struct {
	index, term uint64
	data        string
}

type entryKey struct {
	term uint64
	typ  raft.EntryType
	data string
}

func keyOf(e raft.Entry) entryKey { return entryKey{e.Term, e.Type, string(e.Data)} }

// Engine is the simulation. It is advanced with AdvanceTo.
type Engine struct {
	cfg     Config
	seed    int64
	now     int64
	seq     uint64
	q       eventHeap
	faults  raft.Faults
	dfaults raft.DriverFaults
	lying   bool // the disks lie about durability

	rng     *rand.Rand // the environment and the clients
	netRng  *rand.Rand // the network
	diskRng *rand.Rand // write latency and torn writes
	voteRng *rand.Rand // the vote nemesis

	nodes   []*simNode
	blocked map[[2]int]bool // directed links that drop everything
	quiet   bool            // no faults, no clients: the final phase
	clients bool
	nextCmd uint64

	trace *trace

	// Invariant bookkeeping.
	leaderOfTerm map[uint64]int
	committed    map[uint64]entryKey
	pending      map[int]map[uint64]proposal
	acked        []ack

	cs *catSim // nil unless Config.Catalog

	failure   *Violation
	stats     Stats
	maxAppend int
}

func (e *Engine) stream(name string) *rand.Rand {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d/%s", e.seed, name)))
	return rand.New(rand.NewSource(int64(binary.BigEndian.Uint64(sum[:8]))))
}

func (e *Engine) coreConfig(id, restarts int) raft.Config {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d/node%d/%d", e.seed, id, restarts)))
	return raft.Config{
		ID: raft.ID(id), Nodes: e.cfg.Nodes,
		ElectionTick: e.cfg.ElectionTick, HeartbeatTick: e.cfg.HeartbeatTick,
		MaxAppendEntries: e.maxAppend,
		Seed:             int64(binary.BigEndian.Uint64(sum[:8])),
		Faults:           e.faults,
	}
}

func newEngine(seed int64, cfg Config, opt Options) *Engine {
	e := &Engine{
		cfg: cfg, seed: seed,
		faults:       cfg.Mutant.faults(),
		dfaults:      cfg.Mutant.driverFaults(),
		lying:        cfg.Mutant.lyingDisk(),
		trace:        newTrace(opt.KeepTrace),
		blocked:      map[[2]int]bool{},
		clients:      true,
		leaderOfTerm: map[uint64]int{},
		committed:    map[uint64]entryKey{},
		pending:      map[int]map[uint64]proposal{},
	}
	e.rng = e.stream("chaos")
	e.netRng = e.stream("net")
	e.diskRng = e.stream("disk")
	e.voteRng = e.stream("votekill")

	switch {
	case cfg.MaxAppend > 0:
		e.maxAppend = cfg.MaxAppend
	case cfg.MaxAppend < 0:
		e.maxAppend = 0 // no limit
	default:
		e.maxAppend = []int{1, 2, 4, 0}[e.stream("maxappend").Intn(4)]
	}

	if cfg.Catalog {
		e.cs = newCatSim(e)
	}
	for i := 0; i < cfg.Nodes; i++ {
		n := &simNode{id: i, up: true, disk: newStorage(e, i, e.lying), lastRole: raft.Follower}
		e.boot(n, 0)
		e.nodes = append(e.nodes, n)
		e.pending[i] = map[uint64]proposal{}
		e.push(&event{at: 1 + int64(e.rng.Intn(cfg.TickMs)), kind: evTick, node: i})
	}
	e.push(&event{at: int64(cfg.ChaosMs), kind: evChaos})
	e.push(&event{at: int64(cfg.ClientMs), kind: evClient})
	return e
}

func (e *Engine) push(ev *event) {
	e.seq++
	ev.seq = e.seq
	heap.Push(&e.q, ev)
}

// nodeIO is the node's side of the network and of the state machine.
type nodeIO struct {
	e *Engine
	n *simNode
}

func (io nodeIO) Send(m raft.Message)  { io.e.send(io.n, m) }
func (io nodeIO) Apply(ent raft.Entry) { io.e.apply(io.n, ent) }

// boot starts a node's Raft core and driver from what is durable on its disk.
func (e *Engine) boot(n *simNode, restarts int) {
	n.core = raft.New(e.coreConfig(n.id, restarts), n.disk.durable.hs, n.disk.durable.log[1:])
	io := nodeIO{e, n}
	n.drv = raft.NewDriver(n.core, n.disk, io, io, e.dfaults)
	if e.cs != nil {
		n.cat = catalog.New(e.cs.faults) // a restarted node replays its log from index 1
	}
}

func (e *Engine) fail(inv, format string, args ...any) {
	if e.failure == nil {
		e.failure = &Violation{Seed: e.seed, Inv: inv, AtMs: e.now, Msg: fmt.Sprintf(format, args...)}
	}
}

// AdvanceTo processes every event up to virtual time t. It stops at the first
// violation and returns it.
func (e *Engine) AdvanceTo(t int64) error {
	for e.failure == nil && len(e.q) > 0 && e.q[0].at <= t {
		ev := heap.Pop(&e.q).(*event)
		e.now = ev.at
		e.handle(ev)
	}
	if e.failure != nil {
		return e.failure
	}
	if t > e.now {
		e.now = t
	}
	return nil
}

func (e *Engine) handle(ev *event) {
	switch ev.kind {
	case evTick:
		n := e.nodes[ev.node]
		if !n.up || n.gen != ev.gen {
			return
		}
		n.drv.Tick()
		e.observe(n)
		e.push(&event{at: e.now + int64(e.cfg.TickMs), kind: evTick, node: ev.node, gen: ev.gen})
	case evDeliver:
		if ev.cancelled {
			e.stats.Dropped++
			return
		}
		m := ev.msg
		to := e.nodes[int(m.To)]
		if !to.up || e.blocked[[2]int{int(m.From), to.id}] {
			e.stats.Dropped++
			return
		}
		e.stats.Delivered++
		e.trace.add(false, "t=%d deliver %s %d->%d term=%d", e.now, m.Type, m.From, m.To, m.Term)
		to.drv.Step(m)
		e.observe(to)
	case evWrite:
		n := e.nodes[ev.node]
		if n.up && n.gen == ev.gen {
			n.disk.complete()
			e.observe(n)
		}
	case evSync:
		n := e.nodes[ev.node]
		if n.up && n.gen == ev.gen {
			n.disk.syncHS()
		}
	case evChaos:
		if !e.quiet {
			e.chaos()
		}
		e.push(&event{at: e.now + int64(e.cfg.ChaosMs), kind: evChaos})
	case evKill:
		n := e.nodes[ev.node]
		if !e.quiet && n.up && n.gen == ev.gen {
			if ev.vote {
				e.stats.VoteKills++
			} else {
				e.stats.NemesisKills++
			}
			e.crash(n)
		}
	case evReq:
		e.catRequest(ev)
	case evResp:
		e.catResponse(ev)
	case evClient:
		if e.clients && !e.quiet {
			if e.cs != nil {
				e.catStep()
			} else {
				e.clientStep()
			}
		}
		e.push(&event{at: e.now + int64(e.cfg.ClientMs), kind: evClient})
	}
}

func (e *Engine) send(from *simNode, m raft.Message) {
	if m.Type == raft.MsgRequestVoteResp && m.Granted && !e.quiet && e.cfg.VoteKillProb > 0 && e.voteRng.Float64() < e.cfg.VoteKillProb {
		// The vote nemesis: crash a node just after it grants a vote, which is
		// when a vote that is not yet durable can still be taken back.
		at := e.now + 1 + int64(e.voteRng.Intn(e.cfg.VoteKillMaxMs))
		e.push(&event{at: at, kind: evKill, node: from.id, gen: from.gen, vote: true})
	}
	if !e.quiet {
		if e.blocked[[2]int{from.id, int(m.To)}] || e.netRng.Float64() < e.cfg.DropProb {
			e.stats.Dropped++
			return
		}
	}
	e.deliverLater(m)
	if !e.quiet && e.netRng.Float64() < e.cfg.DupProb {
		e.stats.Duplicated++
		e.deliverLater(m)
	}
}

func (e *Engine) deliverLater(m raft.Message) {
	span := e.cfg.MaxDelayMs - e.cfg.MinDelayMs + 1
	d := int64(e.cfg.MinDelayMs + e.netRng.Intn(span))
	if !e.quiet && e.netRng.Float64() < e.cfg.SlowProb {
		d += int64(e.netRng.Intn(e.cfg.SlowMaxMs + 1))
	}
	e.push(&event{at: e.now + d, kind: evDeliver, msg: m})
}

// apply is where the state machine would run. Here it records what each node
// applied, which is all the safety checks need.
func (e *Engine) apply(n *simNode, ent raft.Entry) {
	if ent.Index != n.applied+1 {
		e.fail("R2", "node %d applied index %d after index %d", n.id, ent.Index, n.applied)
		return
	}
	n.applied = ent.Index
	key := keyOf(ent)
	if prev, ok := e.committed[ent.Index]; ok {
		if prev != key {
			e.fail("R2", "node %d applied (term %d) at index %d, but another node applied (term %d) there", n.id, ent.Term, ent.Index, prev.term)
			return
		}
	} else {
		e.committed[ent.Index] = key
		if ent.Index > e.stats.MaxCommit {
			e.stats.MaxCommit = ent.Index
		}
	}
	if e.cs != nil {
		e.catApply(n, ent)
	}
	if p, ok := e.pending[n.id][ent.Index]; ok {
		if !e.quiet && n.up && n.core.Role() == raft.Leader && ent.Term < n.core.Term() && n.rolledTerm != n.core.Term() {
			n.rolledTerm = n.core.Term() // one roll per leadership, not one per applied entry
			if e.rng.Float64() < e.cfg.OldTermKillProb {
				e.push(&event{at: e.now + 1 + int64(e.rng.Intn(e.cfg.MaxDelayMs)), kind: evKill, node: n.id, gen: n.gen})
			}
		}
		if ent.Term == p.term && string(ent.Data) == p.data {
			e.acked = append(e.acked, ack{index: ent.Index, term: ent.Term, data: p.data})
			e.stats.Acked++
			e.trace.add(false, "t=%d ack index %d term %d", e.now, ent.Index, ent.Term)
		}
		delete(e.pending[n.id], ent.Index)
	}
}

func (e *Engine) observe(n *simNode) {
	c := n.core
	if c.Role() == raft.Leader && (n.lastRole != raft.Leader || n.lastTerm != c.Term()) {
		e.onElected(n)
	}
	n.lastRole, n.lastTerm = c.Role(), c.Term()
	e.checkDurabilityClaim(n)
	if c.Term() > e.stats.MaxTerm {
		e.stats.MaxTerm = c.Term()
	}
}

// checkDurabilityClaim is D1: a node must never believe more of its log is
// durable than its disk holds. A leader counts its own durable entries toward a
// commit, so a false claim here can commit an entry that exists on too few
// disks. The same index and term mean the same entry and the same prefix, so
// comparing the entry at the claimed index is enough.
func (e *Engine) checkDurabilityClaim(n *simNode) {
	p := n.core.Persisted()
	if p == 0 || e.failure != nil {
		return
	}
	ent, ok := n.core.EntryAt(p)
	log := n.disk.durable.log
	if !ok || int(p) >= len(log) || log[p].Term != ent.Term {
		have := "nothing"
		if int(p) < len(log) {
			have = fmt.Sprintf("an entry of term %d", log[p].Term)
		}
		e.fail("D1", "node %d believes its log is durable up to index %d (term %d), but its disk has %s there (durable log ends at %d)",
			n.id, p, ent.Term, have, len(log)-1)
	}
}

func (e *Engine) onElected(n *simNode) {
	t := n.core.Term()
	// R1: at most one leader per term.
	if prev, ok := e.leaderOfTerm[t]; ok && prev != n.id {
		e.fail("R1", "nodes %d and %d are both leader of term %d", prev, n.id, t)
		return
	}
	e.leaderOfTerm[t] = n.id
	e.stats.Elections++
	e.trace.add(true, "t=%d node %d is elected leader of term %d", e.now, n.id, t)

	// R3 (leader completeness): a leader of term t holds every entry that was
	// committed in a term lower than t. Entries committed in a higher term are not
	// its concern: a leader of term 25 can still be elected, on a delayed vote,
	// after term 26 has a leader that has committed entries, and then rightly has
	// something else at those indexes (seed 1379 of meta-chaos, 2b-3). The check
	// used to cover every committed entry, which the Raft paper (section 5.4.3)
	// does not promise.
	idxs := make([]uint64, 0, len(e.committed))
	for i, k := range e.committed {
		if k.term < t {
			idxs = append(idxs, i)
		}
	}
	sort.Slice(idxs, func(a, b int) bool { return idxs[a] < idxs[b] })
	for _, i := range idxs {
		ent, ok := n.core.EntryAt(i)
		if !ok {
			e.fail("R3", "node %d became leader of term %d but its log ends at %d, and index %d is already committed", n.id, t, n.core.LastIndex(), i)
			return
		}
		if keyOf(ent) != e.committed[i] {
			e.fail("R3", "node %d became leader of term %d with a different entry at committed index %d (term %d, committed term %d)", n.id, t, i, ent.Term, e.committed[i].term)
			return
		}
	}
}

func (e *Engine) clientStep() {
	var target *simNode
	if e.rng.Float64() < 0.8 {
		for _, n := range e.nodes {
			if n.up && n.core.Role() == raft.Leader && (target == nil || n.core.Term() > target.core.Term()) {
				target = n
			}
		}
	}
	if target == nil {
		var up []*simNode
		for _, n := range e.nodes {
			if n.up {
				up = append(up, n)
			}
		}
		if len(up) > 0 {
			target = up[e.rng.Intn(len(up))]
		}
	}
	if target == nil {
		e.stats.Rejected++
		return
	}
	e.nextCmd++
	data := make([]byte, 8)
	binary.BigEndian.PutUint64(data, e.nextCmd)
	idx, term, ok := target.drv.Propose(data)
	if !ok {
		e.stats.Rejected++
		return
	}
	e.pending[target.id][idx] = proposal{term: term, data: string(data)}
	e.stats.Proposed++
	e.observe(target)
}

func (e *Engine) chaos() {
	r := e.rng
	var up, down []*simNode
	for _, n := range e.nodes {
		if n.up {
			up = append(up, n)
		} else {
			down = append(down, n)
		}
	}
	if len(up) > 0 && r.Float64() < e.cfg.CrashProb {
		e.crash(up[r.Intn(len(up))])
	}
	if len(down) > 0 && r.Float64() < e.cfg.RestartProb {
		e.restart(down[r.Intn(len(down))])
	}
	if len(e.blocked) == 0 {
		if r.Float64() < e.cfg.PartitionProb {
			e.partition()
		}
	} else if r.Float64() < e.cfg.HealProb {
		e.heal()
	}
}

func (e *Engine) crash(n *simNode) {
	n.up = false
	n.gen++
	n.disk.crash()
	if e.rng.Float64() < e.cfg.CrashDropProb {
		for _, ev := range e.q {
			if ev.kind == evDeliver && ev.msg.From == raft.ID(n.id) {
				ev.cancelled = true
			}
		}
	}
	e.pending[n.id] = map[uint64]proposal{}
	if e.cs != nil {
		e.cs.pending[n.id] = map[uint64]catProp{}
	}
	e.stats.Crashes++
	e.trace.add(true, "t=%d node %d crashes (its durable log ends at %d)", e.now, n.id, len(n.disk.durable.log)-1)
}

func (e *Engine) restart(n *simNode) {
	n.up = true
	n.restarts++
	n.applied = 0
	e.boot(n, n.restarts)
	n.lastRole, n.lastTerm = raft.Follower, n.core.Term()
	e.stats.Restarts++
	e.trace.add(true, "t=%d node %d restarts in term %d with a log of %d entries", e.now, n.id, n.core.Term(), n.core.LastIndex())
	e.push(&event{at: e.now + 1 + int64(e.rng.Intn(e.cfg.TickMs)), kind: evTick, node: n.id, gen: n.gen})
}

func (e *Engine) partition() {
	r := e.rng
	N := e.cfg.Nodes
	switch x := r.Float64(); {
	case x < 0.6: // one node is cut off from the others
		v := r.Intn(N)
		for o := 0; o < N; o++ {
			if o != v {
				e.blocked[[2]int{v, o}] = true
				e.blocked[[2]int{o, v}] = true
			}
		}
		e.trace.add(true, "t=%d node %d is isolated", e.now, v)
	case x < 0.85: // the cluster splits in two
		perm := r.Perm(N)
		k := 1 + r.Intn(N-1)
		for _, a := range perm[:k] {
			for _, b := range perm[k:] {
				e.blocked[[2]int{a, b}] = true
				e.blocked[[2]int{b, a}] = true
			}
		}
		e.trace.add(true, "t=%d the cluster splits: %v | %v", e.now, perm[:k], perm[k:])
	default: // one direction of one link fails
		a := r.Intn(N)
		b := (a + 1 + r.Intn(N-1)) % N
		e.blocked[[2]int{a, b}] = true
		e.trace.add(true, "t=%d messages from %d to %d are lost", e.now, a, b)
	}
	e.stats.Partitions++
}

func (e *Engine) heal() {
	e.blocked = map[[2]int]bool{}
	e.stats.Heals++
	e.trace.add(true, "t=%d the network heals", e.now)
}

// enterQuiet ends the chaos: every node is up, the network is perfect, and the
// clients stop.
func (e *Engine) enterQuiet() {
	e.quiet = true
	e.blocked = map[[2]int]bool{}
	for _, n := range e.nodes {
		if !n.up {
			e.restart(n)
		}
	}
	e.trace.add(true, "t=%d quiet phase: all nodes up, perfect network", e.now)
}
