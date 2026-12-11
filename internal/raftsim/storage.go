package raftsim

import (
	"github.com/amitkhedar30/dedupstore/internal/raft"
	"github.com/amitkhedar30/dedupstore/internal/wal"
)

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

	// WAL mode (Config.WAL): the node's log really is a wal.WAL on a crash-simulating
	// file. durable is then the model of what the file holds. Every crash reopens the
	// file from the bytes that survived, checks the recovered state against the model
	// (invariant W1), and the node restarts from the recovered state.
	mf   *wal.MemFile
	wl   *wal.WAL
	pend []*simWrite // WAL mode: writes appended to the file whose sync has not finished
}

type simWrite struct {
	rd    raft.Ready
	done  func()
	acked bool // WAL mode: the driver has been told this write is durable
}

func newStorage(e *Engine, id int, lying bool) *simStorage {
	d := diskState{hs: raft.HardState{Vote: raft.None}, log: []raft.Entry{{}}}
	s := &simStorage{e: e, id: id, durable: d.clone(), lying: lying, volHS: d.hs}
	if e.cfg.WAL && !lying {
		s.mf = wal.NewMemFile(nil)
		var err error
		if s.wl, _, _, err = wal.Open(s.mf, e.cfg.WALFaults); err != nil {
			e.fail("harness", "node %d: creating the log: %v", id, err)
		}
		s.mf.Hold(true)
	}
	return s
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
	if s.wl != nil {
		for _, p := range s.pend {
			if !p.acked {
				e.fail("harness", "node %d: a write was started while another is in flight", s.id)
				return
			}
		}
		w := &simWrite{rd: rd, done: done}
		s.pend = append(s.pend, w)
		// The WAL appends the bytes and asks for a sync; it calls back when it believes
		// the write is durable, which for an honest WAL is when complete runs the sync.
		s.wl.Save(rd, func() {
			if !w.acked {
				w.acked = true
				w.done()
			}
		})
		d := 1 + int64(e.diskRng.Intn(e.cfg.WriteDelayMaxMs))
		e.push(&event{at: e.now + d, kind: evWrite, node: s.id, gen: e.nodes[s.id].gen})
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
	if s.wl != nil {
		pend := s.pend
		if len(pend) == 0 {
			return
		}
		s.pend = nil
		for _, w := range pend {
			s.applyPrefix(w.rd, records(w.rd))
			s.checkLogEnd(w.rd)
		}
		s.mf.Complete() // the sync finishes; an honest WAL now tells the driver
		return
	}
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
	if s.mf != nil {
		s.walCrash()
		return
	}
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

// walCrash is crash for WAL mode. The file keeps a random prefix of the bytes of
// the write in flight (cut at any byte, with garbage after it half the time); the
// log is then reopened as a restarting process would. What it recovers must be
// the model's durable state plus some prefix of the records of that write (W1);
// it becomes the node's disk.
func (s *simStorage) walCrash() {
	e := s.e
	before := s.durable.clone()
	pend := s.pend
	s.pend = nil
	s.mf.Crash(e.diskRng)
	nf := wal.NewMemFile(s.mf.Durable())
	wl, hs, log, err := wal.Open(nf, e.cfg.WALFaults)
	if err != nil {
		e.fail("W1", "node %d: the log cannot be recovered after a crash: %v", s.id, err)
		return
	}
	nf.Hold(true)
	s.mf, s.wl = nf, wl
	got := diskState{hs: hs, log: append([]raft.Entry{{}}, log...)}

	// The writes whose sync had not finished, as one sequence of records.
	total := 0
	for _, w := range pend {
		total += records(w.rd)
	}
	ok := false
	for k := 0; k <= total && !ok; k++ {
		s.durable = before.clone()
		left := k
		for _, w := range pend {
			n := records(w.rd)
			if left < n {
				s.applyPrefix(w.rd, left)
				left = 0
				break
			}
			s.applyPrefix(w.rd, n)
			left -= n
		}
		ok = sameDisk(got, s.durable)
	}
	if !ok {
		e.fail("W1", "node %d: after a crash the log recovers as hs=%+v with %d entries, which is not what was durable (hs=%+v, %d entries) plus a prefix of the writes in flight",
			s.id, got.hs, len(got.log)-1, before.hs, len(before.log)-1)
		return
	}
	if total > 0 {
		e.stats.TornWrites++
		e.trace.add(true, "t=%d node %d crashed with a write in flight: the log recovered with %d entries", e.now, s.id, len(got.log)-1)
	}
	s.durable = got
	s.volHS = got.hs
}

func sameDisk(a, b diskState) bool {
	if a.hs != b.hs || len(a.log) != len(b.log) {
		return false
	}
	for i := range a.log {
		x, y := a.log[i], b.log[i]
		if x.Term != y.Term || x.Index != y.Index || x.Type != y.Type || string(x.Data) != string(y.Data) {
			return false
		}
	}
	return true
}
