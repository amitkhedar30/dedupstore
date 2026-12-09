package raftsim

import "github.com/amitkhedar30/dedupstore/internal/raft"

type diskState struct {
	hs  raft.HardState
	log []raft.Entry // log[0] is a placeholder, so log[i].Index == i
}

func (d diskState) clone() diskState {
	c := diskState{hs: d.hs, log: make([]raft.Entry, len(d.log))}
	copy(c.log, d.log)
	return c
}

// simStorage is one node's disk, and it implements raft.Storage.
//
// An honest disk takes a write, holds it in flight for a few virtual
// milliseconds, and only then makes it durable and calls done. If the node
// crashes while the write is in flight, a random prefix of the write's records
// is durable, in the order hard state, truncation, then entries one by one. That
// is what a log with a checksum per record leaves behind when its tail is torn.
//
// A lying disk (the planted bug) calls done at once but makes the term and vote
// durable only a few milliseconds later.
type simStorage struct {
	e  *Engine
	id int

	durable diskState // survives a crash

	inflight *simWrite // honest disk: at most one, because the driver keeps one in flight

	lying bool
	volHS raft.HardState // lying disk: the hard state as the node last saved it
}

type simWrite struct {
	rd   raft.Ready
	done func()
}

func newStorage(e *Engine, id int, lying bool) *simStorage {
	d := diskState{hs: raft.HardState{Vote: raft.None}, log: []raft.Entry{{}}}
	return &simStorage{e: e, id: id, durable: d.clone(), lying: lying, volHS: d.hs}
}

// records is the number of separately durable pieces in a write.
func records(rd raft.Ready) int {
	n := len(rd.Entries)
	if rd.HardState != nil {
		n++
	}
	if rd.TruncateFrom != 0 {
		n++
	}
	return n
}

// applyPrefix makes the first k records of rd durable.
func (s *simStorage) applyPrefix(rd raft.Ready, k int) {
	if rd.HardState != nil {
		if k == 0 {
			return
		}
		s.durable.hs = *rd.HardState
		k--
	}
	if rd.TruncateFrom != 0 {
		if k == 0 {
			return
		}
		if int(rd.TruncateFrom) < len(s.durable.log) {
			s.durable.log = s.durable.log[:rd.TruncateFrom]
		}
		k--
	}
	if k > len(rd.Entries) {
		k = len(rd.Entries)
	}
	s.durable.log = append(s.durable.log, rd.Entries[:k]...)
}

func (s *simStorage) checkLogEnd(rd raft.Ready) {
	if got := uint64(len(s.durable.log) - 1); got != rd.StableTo {
		s.e.fail("harness", "node %d: the durable log ends at %d but the Ready says %d", s.id, got, rd.StableTo)
	}
}

// Save implements raft.Storage.
func (s *simStorage) Save(rd raft.Ready, done func()) {
	e := s.e
	if s.lying {
		withoutHS := rd
		withoutHS.HardState = nil
		s.applyPrefix(withoutHS, records(withoutHS))
		if rd.HardState != nil {
			s.volHS = *rd.HardState
			d := 1 + int64(e.diskRng.Intn(e.cfg.SyncDelayMaxMs))
			e.push(&event{at: e.now + d, kind: evSync, node: s.id, gen: e.nodes[s.id].gen})
		}
		s.checkLogEnd(rd)
		done() // the lie: the node is told everything is durable
		return
	}
	if s.inflight != nil {
		e.fail("harness", "node %d: a write was started while another is in flight", s.id)
		return
	}
	s.inflight = &simWrite{rd: rd, done: done}
	d := 1 + int64(e.diskRng.Intn(e.cfg.WriteDelayMaxMs))
	e.push(&event{at: e.now + d, kind: evWrite, node: s.id, gen: e.nodes[s.id].gen})
}

// complete runs when the in-flight write finishes.
func (s *simStorage) complete() {
	w := s.inflight
	if w == nil {
		return
	}
	s.inflight = nil
	s.applyPrefix(w.rd, records(w.rd))
	s.checkLogEnd(w.rd)
	w.done()
}

// syncHS is the late durability of a lying disk's hard state.
func (s *simStorage) syncHS() { s.durable.hs = s.volHS }

// crash throws away everything that was not durable. A write in flight leaves a
// random prefix of its records behind.
func (s *simStorage) crash() {
	if w := s.inflight; w != nil {
		total := records(w.rd)
		k := s.e.diskRng.Intn(total + 1)
		s.applyPrefix(w.rd, k)
		s.inflight = nil
		s.e.stats.TornWrites++
		s.e.trace.add(true, "t=%d node %d crashed with a write in flight: %d of %d records are durable", s.e.now, s.id, k, total)
	}
	s.volHS = s.durable.hs
}
