package raft

import (
	"reflect"
	"testing"
)

// fakeStorage records every Save and holds its done until the test releases it.
type fakeStorage struct {
	saves []Ready
	dones []func()
	sync  bool // call done inside Save
}

func (s *fakeStorage) Save(rd Ready, done func()) {
	s.saves = append(s.saves, rd)
	if s.sync {
		done()
		return
	}
	s.dones = append(s.dones, done)
}

// complete finishes the oldest write that has not completed.
func (s *fakeStorage) complete(t *testing.T) {
	t.Helper()
	if len(s.dones) == 0 {
		t.Fatal("no write in flight")
	}
	d := s.dones[0]
	s.dones = s.dones[1:]
	d()
}

type fakeNet struct{ sent []Message }

func (f *fakeNet) Send(m Message) { f.sent = append(f.sent, m) }

type fakeApplier struct{ applied []Entry }

func (f *fakeApplier) Apply(e Entry) { f.applied = append(f.applied, e) }

func newTestDriver(faults DriverFaults) (*Driver, *fakeStorage, *fakeNet, *fakeApplier) {
	st, tr, ap := &fakeStorage{}, &fakeNet{}, &fakeApplier{}
	return NewDriver(fresh(0, Faults{}), st, tr, ap, faults), st, tr, ap
}

func appendFrom(from ID, term uint64, prev, prevTerm uint64, commit uint64, entries ...Entry) Message {
	return Message{Type: MsgAppend, From: from, To: 0, Term: term, PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: entries, Commit: commit}
}

func TestDriverAnswersOnlyAfterTheWriteIsDurable(t *testing.T) {
	d, st, tr, ap := newTestDriver(DriverFaults{})
	d.Step(appendFrom(1, 1, 0, 0, 2, cmd(1, 1), cmd(1, 2)))

	if len(st.saves) != 1 || len(st.saves[0].Entries) != 2 {
		t.Fatalf("expected one write of two entries, got %+v", st.saves)
	}
	if len(tr.sent) != 0 || len(ap.applied) != 0 {
		t.Fatalf("nothing may be sent or applied before the write is durable: sent=%v applied=%v", tr.sent, ap.applied)
	}
	st.complete(t)
	if len(tr.sent) != 1 || tr.sent[0].Type != MsgAppendResp || !tr.sent[0].Success || tr.sent[0].MatchIndex != 2 {
		t.Fatalf("expected a successful AppendResp matching 2 after the write: %+v", tr.sent)
	}
	if len(ap.applied) != 2 || ap.applied[0].Index != 1 || ap.applied[1].Index != 2 {
		t.Fatalf("expected entries 1 and 2 applied in order: %+v", ap.applied)
	}
}

func TestDriverKeepsOneWriteInFlight(t *testing.T) {
	d, st, tr, _ := newTestDriver(DriverFaults{})
	d.Step(appendFrom(1, 1, 0, 0, 0, cmd(1, 1)))
	d.Step(appendFrom(1, 1, 1, 1, 0, cmd(1, 2))) // arrives while the first write is in flight

	if len(st.saves) != 1 {
		t.Fatalf("a second write was started while one was in flight: %d saves", len(st.saves))
	}
	if len(tr.sent) != 0 {
		t.Fatalf("a reply for the second message may not go out before either write is durable: %+v", tr.sent)
	}
	st.complete(t)
	if len(st.saves) != 2 || len(st.saves[1].Entries) != 1 || st.saves[1].Entries[0].Index != 2 {
		t.Fatalf("after the first write the driver must write entry 2: %+v", st.saves)
	}
	if len(tr.sent) != 1 || tr.sent[0].MatchIndex != 1 {
		t.Fatalf("only the first reply may be out: %+v", tr.sent)
	}
	st.complete(t)
	if len(tr.sent) != 2 || tr.sent[1].MatchIndex != 2 {
		t.Fatalf("the second reply goes out once entry 2 is durable: %+v", tr.sent)
	}
}

func TestDriverSendsAVoteOnlyAfterItIsDurable(t *testing.T) {
	d, st, tr, _ := newTestDriver(DriverFaults{})
	d.Step(Message{Type: MsgRequestVote, From: 1, To: 0, Term: 1})
	if len(st.saves) != 1 || st.saves[0].HardState == nil || st.saves[0].HardState.Vote != 1 {
		t.Fatalf("the vote must be written: %+v", st.saves)
	}
	if len(tr.sent) != 0 {
		t.Fatalf("a granted vote went out before it was durable: %+v", tr.sent)
	}
	st.complete(t)
	if len(tr.sent) != 1 || !tr.sent[0].Granted {
		t.Fatalf("the vote should go out once durable: %+v", tr.sent)
	}
}

func TestDriverFaultSendBeforePersistSendsEarly(t *testing.T) {
	d, st, tr, _ := newTestDriver(DriverFaults{SendBeforePersist: true})
	d.Step(appendFrom(1, 1, 0, 0, 0, cmd(1, 1)))
	if len(tr.sent) != 1 {
		t.Fatalf("the planted bug should send when the Ready is cut: %+v", tr.sent)
	}
	st.complete(t)
	if len(tr.sent) != 1 {
		t.Fatalf("the message must not be sent twice: %+v", tr.sent)
	}
}

func TestDriverToleratesAStorageThatCompletesInsideSave(t *testing.T) {
	d, st, tr, ap := newTestDriver(DriverFaults{})
	st.sync = true
	d.Step(appendFrom(1, 1, 0, 0, 1, cmd(1, 1)))
	d.Step(appendFrom(1, 1, 1, 1, 2, cmd(1, 2)))
	if len(tr.sent) != 2 || len(ap.applied) != 2 {
		t.Fatalf("sent=%d applied=%d, want 2 and 2", len(tr.sent), len(ap.applied))
	}
	if d.Busy() {
		t.Fatal("the driver still thinks a write is in flight")
	}
}

func TestDriverIgnoresADuplicateCompletion(t *testing.T) {
	d, st, tr, _ := newTestDriver(DriverFaults{})
	d.Step(appendFrom(1, 1, 0, 0, 0, cmd(1, 1)))
	done := st.dones[0]
	done()
	done()
	if len(tr.sent) != 1 {
		t.Fatalf("a duplicate completion produced extra output: %+v", tr.sent)
	}
}

// The case Advance's StableTerm check exists for, now through the driver: the
// log is overwritten while the first write is in flight.
func TestDriverOverwriteWhileAWriteIsInFlight(t *testing.T) {
	d, st, tr, _ := newTestDriver(DriverFaults{})
	n := d.Node()

	d.Step(appendFrom(1, 1, 0, 0, 0, cmd(1, 1), cmd(1, 2))) // write 1 starts
	d.Step(appendFrom(2, 2, 0, 0, 0, cmd(2, 1), cmd(2, 2))) // overwrites both entries; no new write yet
	if len(st.saves) != 1 {
		t.Fatalf("expected one write so far, got %d", len(st.saves))
	}

	st.complete(t) // write 1 lands: the disk holds the term-1 entries
	if n.persisted != 0 {
		t.Fatalf("persisted = %d after the stale write, want 0", n.persisted)
	}
	if len(tr.sent) != 1 {
		t.Fatalf("the reply to the first message is allowed out, nothing else yet: %+v", tr.sent)
	}
	if len(st.saves) != 2 || st.saves[1].TruncateFrom != 1 || len(st.saves[1].Entries) != 2 || st.saves[1].Entries[0].Term != 2 {
		t.Fatalf("the driver must now truncate from 1 and write the term-2 entries: %+v", st.saves)
	}

	st.complete(t)
	if n.persisted != 2 {
		t.Fatalf("persisted = %d after the second write, want 2", n.persisted)
	}
	last := tr.sent[len(tr.sent)-1]
	if last.To != 2 || !last.Success || last.MatchIndex != 2 {
		t.Fatalf("the reply to leader 2 should go out last: %+v", tr.sent)
	}
}

func TestDriverAppliesEachEntryOnce(t *testing.T) {
	d, st, _, ap := newTestDriver(DriverFaults{})
	st.sync = true
	d.Step(appendFrom(1, 1, 0, 0, 2, cmd(1, 1), cmd(1, 2)))
	d.Step(appendFrom(1, 1, 2, 1, 2)) // heartbeat repeating the commit index
	want := []uint64{1, 2}
	var got []uint64
	for _, e := range ap.applied {
		got = append(got, e.Index)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("applied %v, want %v", got, want)
	}
}
