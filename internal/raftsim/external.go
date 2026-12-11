package raftsim

import (
	"github.com/amitkhedar30/dedupstore/internal/catalog"
)

// External mode: the engine has no workload of its own. Another simulator owns
// the clients, submits commands to the group through the same lossy client
// network the built-in catalog clients use, and advances the group's virtual
// time with AdvanceTo. The group's own faults (crashes with torn writes,
// partitions, loss, duplication, delay) run as in any other mode, and its
// invariants are checked after every event.
//
// Every command submitted from outside goes into the same history as the
// built-in clients' commands, so Finish checks that history for
// linearizability (R4) as well.

// ExternalConfig returns a configuration for external mode. level is "quiet"
// (nothing ever fails), "chaos" (crashes, partitions, loss, duplication, delay,
// and a messy client network) or "outage" (the same, but crashes and partitions
// are frequent and slow to heal, so a majority is often missing).
func ExternalConfig(level string) Config {
	var c Config
	switch level {
	case "quiet":
		c = QuietConfig()
		c.CatDropProb, c.CatDupProb, c.CatSlowProb, c.CatSlowMaxMs = 0, 0, 0, 0
	case "outage":
		c = DefaultCatalogConfig()
		c.CrashProb, c.RestartProb = 0.08, 0.04
		c.PartitionProb, c.HealProb = 0.06, 0.04
	default:
		c = DefaultCatalogConfig()
	}
	c.Catalog = true
	c.CatClients = 0
	c.CatBudget = 50_000_000
	return c
}

// NewExternal returns an engine for external mode.
func NewExternal(seed int64, cfg Config, opt Options) *Engine {
	cfg.Catalog = true
	cfg.CatClients = 0
	return newEngine(seed, cfg, opt)
}

// Now returns the engine's virtual time in ms.
func (e *Engine) Now() int64 { return e.now }

// Call is one request to the group.
type Call struct {
	e  *Engine
	op *catOp
}

// Submit sends a command to the group. It returns at once; the answer arrives
// as the engine is advanced. The command's Req is set here.
func (e *Engine) Submit(cmd catalog.Command) *Call {
	cs := e.cs
	cs.nextReq++
	cmd.Req = cs.nextReq
	op := &catOp{id: cs.nextReq, client: len(cs.clients), cmd: cmd, start: e.now, call: cs.tick(), ext: true}
	cs.ops = append(cs.ops, op)
	cs.byReq[op.id] = op
	e.stats.CatOps++
	e.trace.add(true, "t=%d external request %d %s", e.now, op.id, cmd)
	c := &Call{e: e, op: op}
	c.Resend()
	return c
}

// Resend sends the request again, to the node that answered last or to a random
// one. The earlier copies stay in the network, and may still arrive.
func (c *Call) Resend() {
	e, op, cs := c.e, c.op, c.e.cs
	op.attempts++
	op.lastSend = e.now
	target := cs.rng.Intn(e.cfg.Nodes)
	if cs.extHint >= 0 && cs.rng.Float64() < 0.7 {
		target = cs.extHint
	}
	if op.attempts > 1 && cs.rng.Float64() < 0.5 {
		cs.extHint = -1
	}
	e.catNet(&event{kind: evReq, node: target, op: op})
}

// Done reports whether an answer arrived (or the call was given up).
func (c *Call) Done() bool { return c.op.done }

// Result is the answer. It is only meaningful if Done and not given up.
func (c *Call) Result() catalog.Result { return c.op.res }

// Applied is the log index of the application of the command that produced the
// answer. For a repeat of the command that is not the first application.
func (c *Call) Applied() uint64 { return c.op.applied }

// GiveUp ends the call without an answer. The command may still be applied later.
func (c *Call) GiveUp() {
	op := c.op
	if op.done {
		return
	}
	op.gaveUp = true
	op.done = true
	op.ret = c.e.cs.tick()
	c.e.trace.add(true, "t=%d external request %d %s: no answer, given up", c.e.now, op.id, op.cmd)
}

// Truth is every committed command applied once, in log order: the state a
// perfect observer sees. Callers must not apply writes to it.
func (e *Engine) Truth() *catalog.Machine { return e.cs.truth }

// TruthIndex is the log index of the last command applied to Truth. It changes
// whenever Truth does.
func (e *Engine) TruthIndex() uint64 { return e.cs.truthIdx }

// PublishedAt returns the published snapshots that the ExpireAndRead applied at
// the given log index saw.
func (e *Engine) PublishedAt(index uint64) ([]catalog.Snapshot, bool) {
	v, ok := e.cs.viewAt[index]
	return v, ok
}

// Err returns the first invariant violation, or nil.
func (e *Engine) Err() error {
	if e.failure == nil {
		return nil
	}
	return e.failure
}

// Stats returns what the engine counted.
func (e *Engine) Stats() Stats { return e.stats }

// Digest identifies everything that happened in the engine so far.
func (e *Engine) Digest() string { return e.trace.digest() }

// EnterQuiet ends the chaos: every node is up and the network is perfect.
func (e *Engine) EnterQuiet() { e.enterQuiet() }

// Finish ends the run: it heals the group, checks that it converges, reads the
// whole catalog once more, checks every node's log and state, and checks the
// whole history of calls for linearizability. Nothing may be submitted after it.
func (e *Engine) Finish() error {
	if !e.quiet {
		e.enterQuiet()
	}
	if err := e.AdvanceTo(e.now + e.cfg.HealDurationMs); err != nil {
		return err
	}
	e.checkConverged()
	if e.failure == nil {
		e.catFinal()
	}
	if e.failure == nil {
		e.checkFinal()
	}
	if e.failure == nil {
		e.catCheck()
	}
	return e.Err()
}

// TraceLines returns the lines the engine kept, if Options.KeepTrace was set.
func (e *Engine) TraceLines() []string { return e.trace.lines }
