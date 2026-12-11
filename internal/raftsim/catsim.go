package raftsim

import (
	"fmt"
	"math/rand"

	"github.com/amitkhedar30/dedupstore/internal/catalog"
	"github.com/amitkhedar30/dedupstore/internal/linz"
	"github.com/amitkhedar30/dedupstore/internal/raft"
)

// This file runs the replicated catalog on top of the simulated Raft group and
// checks it from the outside.
//
// Every Raft node applies committed commands to its own catalog.Machine. Clients
// are outside the group. They send each request as a message over a network that
// drops, delays and duplicates, so a delayed copy of a request can reach a node
// long after the client moved on. A client retries on a timeout and gives up at a
// deadline; a write that gives up has an unknown outcome.
//
// Checks:
//
//	C1  replicas that applied the same index hold the same state.
//	R4  the history the clients saw is linearizable against catalog.Machine.
//
// The workload follows the protocol the real backup flow follows: a client puts
// an ID of its own, promotes or aborts it only after the put was confirmed, and
// deletes it only after the promote was confirmed. That is what makes every
// repeat of a command harmless, which the linearizability model relies on: a
// repeat of a command that failed the first time could otherwise succeed later and
// change state the model does not know about. A client that promoted an ID it had
// not put is therefore outside what this simulator checks.

type catOp struct {
	id       uint64 // the request number; also Command.Req
	client   int
	cmd      catalog.Command
	start    int64 // virtual ms
	lastSend int64
	attempts int
	call     int64 // position in the history order
	ret      int64
	done     bool
	gaveUp   bool
	trusted  bool   // the response came from the first application of this request
	applied  uint64 // log index of the application that produced the response
	ext      bool   // submitted from outside (external mode)

	// External mode: what the group's own log says about this request, whatever
	// the client saw. effected is set when the request's first application commits.
	effected   bool
	effectTick int64
	firstRes   catalog.Result
	follows    int // redirects an external client followed at once
	res        catalog.Result
}

type catClient struct {
	id     int
	cur    *catOp
	nextAt int64
	hint   int // the node that last answered, or -1
	todo   []catalog.Command
}

type catProp struct {
	term uint64
	data string
	op   *catOp
}

type catResp struct {
	res      catalog.Result
	trusted  bool
	redirect bool
	lead     int
	index    uint64 // log index of the application that produced the reply
}

type catSim struct {
	faults  catalog.Faults
	rng     *rand.Rand // the workload
	net     *rand.Rand // the client network
	clients []*catClient
	ops     []*catOp
	hseq    int64
	nextReq uint64
	nextID  int
	ids     []string
	pending map[int]map[uint64]catProp // per node: log index of a proposal it must answer
	first   map[uint64]uint64          // request -> log index of its first application
	stateAt map[uint64]string          // log index -> state key after applying it

	// External mode (see external.go).
	truth    *catalog.Machine // every committed command applied once, in log order
	truthIdx uint64
	viewAt   map[uint64][]catalog.Snapshot // ExpireAndRead applied at this index: the published snapshots it saw
	extHint  int
	byReq    map[uint64]*catOp // external requests by number
}

func newCatSim(e *Engine) *catSim {
	cs := &catSim{
		faults:  e.cfg.Mutant.catalogFaults(),
		rng:     e.stream("cat"),
		net:     e.stream("catnet"),
		pending: map[int]map[uint64]catProp{},
		first:   map[uint64]uint64{},
		stateAt: map[uint64]string{},
		truth:   catalog.New(e.cfg.Mutant.catalogFaults()),
		viewAt:  map[uint64][]catalog.Snapshot{},
		extHint: -1,
		byReq:   map[uint64]*catOp{},
	}
	for i := 0; i < e.cfg.Nodes; i++ {
		cs.pending[i] = map[uint64]catProp{}
	}
	for i := 0; i < e.cfg.CatClients; i++ {
		cs.clients = append(cs.clients, &catClient{id: i, hint: -1, nextAt: int64(50 + 40*i)})
	}
	return cs
}

func (cs *catSim) tick() int64 { cs.hseq++; return cs.hseq }

// catNet sends a client request or a reply. It may lose, delay and duplicate it.
func (e *Engine) catNet(ev *event) {
	cs := e.cs
	if !e.quiet && cs.net.Float64() < e.cfg.CatDropProb {
		e.stats.CatDropped++
		return
	}
	delay := func() int64 {
		d := int64(e.cfg.MinDelayMs + cs.net.Intn(e.cfg.MaxDelayMs-e.cfg.MinDelayMs+1))
		if !e.quiet && cs.net.Float64() < e.cfg.CatSlowProb {
			d += int64(cs.net.Intn(e.cfg.CatSlowMaxMs + 1))
		}
		return d
	}
	ev.at = e.now + delay()
	e.push(ev)
	if !e.quiet && cs.net.Float64() < e.cfg.CatDupProb {
		dup := *ev
		dup.at = e.now + delay()
		e.push(&dup)
		e.stats.CatDuplicated++
	}
}

// catStep runs every ClientMs: start, retry or abandon each client's operation.
func (e *Engine) catStep() {
	cs := e.cs
	for _, c := range cs.clients {
		if op := c.cur; op != nil {
			switch {
			case e.now-op.start >= int64(e.cfg.CatDeadlineMs):
				op.gaveUp = true
				op.done = true
				op.ret = cs.tick()
				e.trace.add(true, "t=%d client %d gives up on request %d %s", e.now, c.id, op.id, op.cmd)
				e.catComplete(c, op)
			case e.now-op.lastSend >= int64(e.cfg.CatRetryMs):
				e.catSend(c, op)
			}
			continue
		}
		if e.now >= c.nextAt {
			e.catStart(c)
		}
	}
}

func (e *Engine) catStart(c *catClient) {
	cs := e.cs
	cmd := e.catPick(c)
	cs.nextReq++
	cmd.Req = cs.nextReq
	op := &catOp{id: cs.nextReq, client: c.id, cmd: cmd, start: e.now, call: cs.tick()}
	cs.ops = append(cs.ops, op)
	c.cur = op
	e.stats.CatOps++
	e.trace.add(true, "t=%d client %d invokes request %d %s", e.now, c.id, op.id, cmd)
	e.catSend(c, op)
}

func (e *Engine) catSend(c *catClient, op *catOp) {
	cs := e.cs
	op.attempts++
	op.lastSend = e.now
	target := cs.rng.Intn(e.cfg.Nodes)
	if c.hint >= 0 && cs.rng.Float64() < 0.7 {
		target = c.hint
	}
	if op.attempts > 1 && cs.rng.Float64() < 0.5 {
		c.hint = -1
	}
	e.catNet(&event{kind: evReq, node: target, op: op})
}

// catPick chooses a client's next command, following the protocol.
func (e *Engine) catPick(c *catClient) catalog.Command {
	cs := e.cs
	r := cs.rng
	if len(c.todo) > 0 {
		cmd := c.todo[0]
		c.todo = c.todo[1:]
		return cmd
	}
	x := r.Float64()
	switch {
	case x < 0.50:
		return e.catFreshPut()
	case x < 0.58 && len(cs.ids) > 0 && !e.cfg.CatNoCollisions:
		// A collision: another client's ID with a manifest of its own. Exactly one
		// of the two puts can win, and the loser must see a conflict or a finished ID.
		id := cs.ids[r.Intn(len(cs.ids))]
		return catalog.Command{Op: catalog.OpPutPending, ID: id, Created: e.now, Manifest: fmt.Sprintf("collide-%d", cs.nextReq+1)}
	case x < 0.64 && c.id == 0:
		return catalog.Command{Op: catalog.OpExpireAndRead, Cutoff: e.now - int64(e.cfg.CatExpireTTLMs)}
	case x < 0.84 && len(cs.ids) > 0:
		return catalog.Command{Op: catalog.OpGet, ID: cs.ids[r.Intn(len(cs.ids))]}
	case x < 0.92:
		return catalog.Command{Op: catalog.OpList}
	}
	return e.catFreshPut()
}

func (e *Engine) catFreshPut() catalog.Command {
	cs := e.cs
	cs.nextID++
	id := fmt.Sprintf("s%d", cs.nextID)
	cs.ids = append(cs.ids, id)
	return catalog.Command{Op: catalog.OpPutPending, ID: id, Created: e.now, Manifest: "m-" + id}
}

// catComplete runs when a client's operation ends, with or without an answer.
func (e *Engine) catComplete(c *catClient, op *catOp) {
	cs := e.cs
	c.cur = nil
	c.nextAt = e.now + 60 + int64(cs.rng.Intn(190))
	r := cs.rng
	switch op.cmd.Op {
	case catalog.OpPutPending:
		if op.trusted && op.res.Status == catalog.OK {
			switch x := r.Float64(); {
			case x < 0.70:
				c.todo = append(c.todo, catalog.Command{Op: catalog.OpPromote, ID: op.cmd.ID})
			case x < 0.85:
				c.todo = append(c.todo, catalog.Command{Op: catalog.OpAbort, ID: op.cmd.ID})
			}
			// otherwise the backup stalls and the record is left for ExpireAndRead
		} else if !op.trusted && r.Float64() < 0.5 {
			c.todo = append(c.todo, catalog.Command{Op: catalog.OpAbort, ID: op.cmd.ID})
		}
	case catalog.OpPromote:
		if op.trusted && op.res.Status == catalog.OK && r.Float64() < 0.4 {
			c.todo = append(c.todo, catalog.Command{Op: catalog.OpDelete, ID: op.cmd.ID})
		}
	}
}

// catRequest is a client request arriving at a node.
func (e *Engine) catRequest(ev *event) {
	n := e.nodes[ev.node]
	if !n.up {
		return
	}
	cs := e.cs
	op := ev.op
	cmd := op.cmd
	leader := n.core.Role() == raft.Leader
	if !leader {
		lead := -1
		if l := n.core.Lead(); l != raft.None {
			lead = int(l)
		}
		e.catNet(&event{kind: evResp, node: ev.node, op: op, resp: &catResp{redirect: true, lead: lead}})
		return
	}
	if cmd.Op.IsRead() && e.cfg.Mutant == MutStaleRead {
		// The planted bug: answer from local state without going through the log.
		res := n.cat.Apply(cmd)
		e.stats.CatStaleServed++
		e.catNet(&event{kind: evResp, node: ev.node, op: op, resp: &catResp{res: res, trusted: true}})
		return
	}
	data := cmd.Encode()
	idx, term, ok := n.drv.Propose(data)
	if !ok {
		e.catNet(&event{kind: evResp, node: ev.node, op: op, resp: &catResp{redirect: true, lead: -1}})
		return
	}
	cs.pending[n.id][idx] = catProp{term: term, data: string(data), op: op}
	if e.cfg.Mutant == MutReplyOnAppend && !cmd.Op.IsRead() {
		// The planted bug: answer as soon as the entry is appended, before it commits.
		res := n.cat.Clone().Apply(cmd)
		e.catNet(&event{kind: evResp, node: n.id, op: op, resp: &catResp{res: res, trusted: true}})
	}
	e.observe(n)
}

// catResponse is a reply arriving at a client.
func (e *Engine) catResponse(ev *event) {
	op := ev.op
	if op.done {
		return
	}
	var c *catClient // nil for the final read, which belongs to no client
	if op.client < len(e.cs.clients) {
		c = e.cs.clients[op.client]
	}
	r := ev.resp
	if r.redirect {
		if c != nil {
			c.hint = r.lead
		} else {
			e.cs.extHint = r.lead
			if op.ext && r.lead >= 0 && op.follows < 8 {
				// An external client follows a leader hint at once instead of waiting for
				// its retry timer, as a real client library does.
				op.follows++
				op.attempts++
				op.lastSend = e.now
				e.catNet(&event{kind: evReq, node: r.lead, op: op})
			}
		}
		return
	}
	op.done = true
	op.ret = e.cs.tick()
	op.trusted = r.trusted
	op.res = r.res
	op.applied = r.index
	if !r.trusted {
		e.stats.CatRepeatReplies++
	}
	e.trace.add(true, "t=%d client %d gets request %d %s -> %s (trusted=%v)", e.now, op.client, op.id, op.cmd, r.res, r.trusted)
	if c != nil {
		c.hint = ev.node
		e.catComplete(c, op)
	} else {
		e.cs.extHint = ev.node
	}
}

// catApply runs a committed entry on this node's catalog and answers the client
// if this node proposed the entry in its own term.
func (e *Engine) catApply(n *simNode, ent raft.Entry) {
	if ent.Type != raft.EntryCommand {
		return
	}
	cs := e.cs
	cmd, err := catalog.Decode(ent.Data)
	if err != nil {
		e.fail("harness", "node %d: committed entry %d is not a catalog command: %v", n.id, ent.Index, err)
		return
	}
	res := n.cat.Apply(cmd)

	if ent.Index > cs.truthIdx {
		cs.truthIdx = ent.Index
		cs.truth.Apply(cmd)
		if cmd.Op == catalog.OpExpireAndRead {
			cs.viewAt[ent.Index] = res.Published
		}
	}

	key := n.cat.Key()
	if prev, ok := cs.stateAt[ent.Index]; ok && prev != key {
		e.fail("C1", "node %d reached a different catalog state than another node after applying index %d (%s)", n.id, ent.Index, cmd)
		return
	}
	cs.stateAt[ent.Index] = key

	first := false
	if at, seen := cs.first[cmd.Req]; !seen {
		cs.first[cmd.Req] = ent.Index
		first = true
	} else {
		first = at == ent.Index
	}

	if first {
		if op := cs.byReq[cmd.Req]; op != nil {
			op.effected, op.effectTick, op.firstRes = true, cs.tick(), res
		}
	}

	p, ok := cs.pending[n.id][ent.Index]
	if !ok {
		return
	}
	delete(cs.pending[n.id], ent.Index)
	if p.term != ent.Term || p.data != string(ent.Data) {
		return // the proposal at this index was overwritten by another leader's entry
	}
	e.catNet(&event{kind: evResp, node: n.id, op: p.op, resp: &catResp{res: res, trusted: first || cmd.Op.IsRead(), index: ent.Index}})
}

// catFinal reads the whole catalog once more through the log after everything
// has healed, and compares every replica's state.
func (e *Engine) catFinal() {
	cs := e.cs
	l := e.soleLeader()
	if l == nil {
		e.fail("L1", "the leader disappeared before the final read")
		return
	}
	cs.nextReq++
	op := &catOp{id: cs.nextReq, client: len(cs.clients), cmd: catalog.Command{Op: catalog.OpList, Req: cs.nextReq}, start: e.now, call: cs.tick()}
	cs.ops = append(cs.ops, op)
	e.push(&event{at: e.now + 1, kind: evReq, node: l.id, op: op})
	if err := e.AdvanceTo(e.now + e.cfg.FinalDurationMs); err != nil {
		return
	}
	if !op.done || !op.trusted {
		e.fail("L1", "the final catalog read did not complete %dms after healing", e.cfg.FinalDurationMs)
		return
	}
	want := e.nodes[0].cat.Key()
	for _, n := range e.nodes {
		if n.cat.Key() != want {
			e.fail("C1", "node %d and node 0 hold different catalogs at the end of the run", n.id)
			return
		}
	}
}

// catModel is the sequential specification: one catalog.Machine.
var catModel = linz.Model{
	Init: func() any { return catalog.New(catalog.Faults{}) },
	Step: func(state any, op linz.Op) (any, bool) {
		m := state.(*catalog.Machine)
		cmd := op.In.(catalog.Command)
		if cmd.Op.IsRead() {
			return state, m.Apply(cmd).Equal(op.Out.(catalog.Result))
		}
		next := m.Clone()
		res := next.Apply(cmd)
		if op.Optional {
			return next, true
		}
		return next, res.Equal(op.Out.(catalog.Result))
	},
	Key: func(state any) string { return state.(*catalog.Machine).Key() },
	Describe: func(op linz.Op) string {
		cmd := op.In.(catalog.Command)
		if op.Optional {
			return fmt.Sprintf("#%d[%d..] %s -> ?", op.ID, op.Call, cmd)
		}
		return fmt.Sprintf("#%d[%d..%d] %s -> %s", op.ID, op.Call, op.Return, cmd, op.Out.(catalog.Result))
	},
}

// catHistory turns what the clients saw into a history for the checker.
//
// An operation with a trusted response is checked. A read that got no trusted
// response has no effect and is left out. A write that got no response, or only
// the response to a repeat, may have taken effect at any time after its call,
// or not at all.
func (e *Engine) catHistory() []linz.Op {
	var ops []linz.Op
	for _, o := range e.cs.ops {
		switch {
		case o.done && !o.gaveUp && o.trusted:
			ops = append(ops, linz.Op{ID: int(o.id), Call: o.call, Return: o.ret, In: o.cmd, Out: o.res})
		case o.cmd.Op.IsRead():
			// no trusted answer, no effect
		case o.ext:
			// A request from outside whose client has no trustworthy answer. The log
			// says whether it took effect, and what its first application returned
			// and when. The request is checked as an operation that completed at that
			// moment; one that never committed had no effect and is left out. This is
			// weaker as evidence about the group than treating it as "unknown", and it
			// cannot explain away an inconsistent read, which the free version can.
			e.stats.CatUnknown++
			if o.effected {
				ops = append(ops, linz.Op{ID: int(o.id), Call: o.call, Return: o.effectTick, In: o.cmd, Out: o.firstRes})
			}
		default:
			e.stats.CatUnknown++
			ops = append(ops, linz.Op{ID: int(o.id), Call: o.call, Return: linz.Infinity, Optional: true, In: o.cmd})
		}
	}
	return ops
}

// catCheck is R4.
func (e *Engine) catCheck() {
	ops := e.catHistory()
	if len(ops) > e.stats.CatMaxHistory {
		e.stats.CatMaxHistory = len(ops)
	}
	res := linz.Check(catModel, ops, e.cfg.CatBudget)
	switch {
	case res.OK:
	case res.GaveUp:
		e.stats.CatGaveUp++
	default:
		e.fail("R4", "the history of %d catalog operations is not linearizable: %s", len(ops), res.Msg)
	}
}
