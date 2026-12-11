package raftsim

import (
	"encoding/binary"
	"fmt"

	"github.com/amitkhedar30/dedupstore/internal/raft"
)

// Run executes one simulation and returns its result. It never panics.
//
// The run has three phases. In the chaos phase clients propose commands while
// nodes crash and restart (a write in flight is torn) and the network drops,
// duplicates, delays and partitions messages, and R1 to R3 are checked after
// every event. In the quiet phase everything is repaired, and liveness is
// checked: a leader emerges and commits its whole log. In the final phase one
// more command must commit on every node, and every command that was
// acknowledged during the chaos must still be in the final leader's log (R5).
func Run(seed int64, cfg Config, opt Options) (res Result) {
	res.Seed = seed
	defer func() {
		if r := recover(); r != nil {
			res.Err = fmt.Errorf("seed %d: the simulator itself panicked: %v", seed, r)
		}
	}()

	e := newEngine(seed, cfg, opt)
	done := func() Result {
		res.Digest = e.trace.digest()
		res.Stats = e.stats
		res.Trace = e.trace.lines
		if e.failure != nil {
			res.Err = e.failure
		}
		return res
	}

	if err := e.AdvanceTo(cfg.ChaosDurationMs); err != nil {
		return done()
	}
	e.enterQuiet()
	if err := e.AdvanceTo(e.now + cfg.HealDurationMs); err != nil {
		return done()
	}
	e.checkConverged()
	if e.failure != nil {
		return done()
	}
	if e.cs != nil {
		e.catFinal()
	} else {
		e.finalProposal()
	}
	if e.failure != nil {
		return done()
	}
	e.checkFinal()
	if e.failure == nil && e.cs != nil {
		e.catCheck()
	}
	return done()
}

func (e *Engine) soleLeader() *simNode {
	var l *simNode
	for _, n := range e.nodes {
		if n.up && n.core.Role() == raft.Leader {
			if l != nil {
				return nil
			}
			l = n
		}
	}
	return l
}

// checkConverged is liveness: after the cluster heals, exactly one leader exists
// and it has committed its whole log, which every node knows.
func (e *Engine) checkConverged() {
	for _, n := range e.nodes {
		if !n.up {
			e.fail("harness", "node %d is down after the heal", n.id)
			return
		}
	}
	l := e.soleLeader()
	if l == nil {
		e.fail("L1", "there is not exactly one leader %dms after the cluster healed", e.cfg.HealDurationMs)
		return
	}
	for _, n := range e.nodes {
		if n.core.CommitIndex() != l.core.LastIndex() {
			e.fail("L1", "node %d has commit index %d but the leader's log ends at %d, %dms after healing: the log was not fully committed",
				n.id, n.core.CommitIndex(), l.core.LastIndex(), e.cfg.HealDurationMs)
			return
		}
	}
}

// finalProposal checks that the healed cluster still makes progress.
func (e *Engine) finalProposal() {
	l := e.soleLeader()
	if l == nil {
		e.fail("L1", "the leader disappeared before the final command")
		return
	}
	e.nextCmd++
	data := make([]byte, 8)
	binary.BigEndian.PutUint64(data, e.nextCmd)
	idx, term, ok := l.drv.Propose(data)
	if !ok {
		e.fail("harness", "the leader refused a proposal")
		return
	}
	e.pending[l.id][idx] = proposal{term: term, data: string(data)}
	e.stats.Proposed++
	e.observe(l)
	if err := e.AdvanceTo(e.now + e.cfg.FinalDurationMs); err != nil {
		return
	}
	for _, n := range e.nodes {
		if n.core.CommitIndex() < idx {
			e.fail("L1", "node %d has commit index %d, so a command proposed after healing (index %d) did not commit everywhere", n.id, n.core.CommitIndex(), idx)
			return
		}
	}
	if k, ok := e.committed[idx]; !ok || k.term != term || k.data != string(data) {
		e.fail("L1", "the command proposed after healing is not what was committed at index %d", idx)
	}
}

func (e *Engine) checkFinal() {
	l := e.soleLeader()
	if l == nil {
		e.fail("L1", "there is no single leader at the end of the run")
		return
	}
	// R5: every acknowledged command is still in the leader's log.
	for _, a := range e.acked {
		ent, ok := l.core.EntryAt(a.index)
		if !ok || ent.Term != a.term || string(ent.Data) != a.data {
			e.fail("R5", "the command acknowledged at index %d (term %d) is not in the final leader's log", a.index, a.term)
			return
		}
	}
	// Every node ends with the same log.
	for _, n := range e.nodes {
		if n.core.LastIndex() != l.core.LastIndex() {
			e.fail("R2", "node %d's log ends at %d but the leader's ends at %d", n.id, n.core.LastIndex(), l.core.LastIndex())
			return
		}
		for i := uint64(1); i <= l.core.LastIndex(); i++ {
			a, _ := n.core.EntryAt(i)
			b, _ := l.core.EntryAt(i)
			if keyOf(a) != keyOf(b) {
				e.fail("R2", "node %d and the leader differ at index %d", n.id, i)
				return
			}
		}
	}
}
