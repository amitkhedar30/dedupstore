package raft

import "testing"

func testConfig(id ID, f Faults) Config {
	return Config{ID: id, Nodes: 3, ElectionTick: 10, HeartbeatTick: 2, Seed: 1, Faults: f}
}

func fresh(id ID, f Faults) *Node {
	return New(testConfig(id, f), HardState{Vote: None}, nil)
}

func cmd(term, index uint64) Entry {
	return Entry{Term: term, Index: index, Type: EntryCommand, Data: []byte{byte(index)}}
}

// makeLeader returns node 0 as leader of term 2, with one entry from term 1 in its log.
func makeLeader(t *testing.T, f Faults) *Node {
	t.Helper()
	n := New(testConfig(0, f), HardState{Term: 1, Vote: None}, []Entry{cmd(1, 1)})
	for i := 0; i < 100 && n.Role() != Candidate; i++ {
		n.Tick()
	}
	if n.Role() != Candidate || n.Term() != 2 {
		t.Fatalf("expected a candidate in term 2, got %v in term %d", n.Role(), n.Term())
	}
	n.Step(Message{Type: MsgRequestVoteResp, From: 1, To: 0, Term: 2, Granted: true})
	if n.Role() != Leader {
		t.Fatalf("expected a leader after one vote, got %v", n.Role())
	}
	return n
}

func TestVoteIsGrantedOnceAndPersisted(t *testing.T) {
	n := fresh(0, Faults{})
	n.Step(Message{Type: MsgRequestVote, From: 1, To: 0, Term: 1})
	rd := n.Ready()
	if rd.HardState == nil || rd.HardState.Term != 1 || rd.HardState.Vote != 1 {
		t.Fatalf("the vote must be part of what is persisted: %+v", rd.HardState)
	}
	if len(rd.Messages) != 1 || !rd.Messages[0].Granted {
		t.Fatalf("the first request should be granted: %+v", rd.Messages)
	}

	n.Step(Message{Type: MsgRequestVote, From: 2, To: 0, Term: 1})
	rd = n.Ready()
	if len(rd.Messages) != 1 || rd.Messages[0].Granted {
		t.Fatalf("a second candidate in the same term must be refused: %+v", rd.Messages)
	}
	if rd.HardState != nil {
		t.Fatalf("nothing changed, so nothing needs persisting: %+v", rd.HardState)
	}
}

func TestDoubleVoteFaultGrantsTwice(t *testing.T) {
	n := fresh(0, Faults{DoubleVote: true})
	n.Step(Message{Type: MsgRequestVote, From: 1, To: 0, Term: 1})
	n.Ready()
	n.Step(Message{Type: MsgRequestVote, From: 2, To: 0, Term: 1})
	rd := n.Ready()
	if len(rd.Messages) != 1 || !rd.Messages[0].Granted {
		t.Fatalf("the planted bug should grant a second vote: %+v", rd.Messages)
	}
}

func TestVoteRefusedForAStaleLog(t *testing.T) {
	for _, tc := range []struct {
		name   string
		faults Faults
		want   bool
	}{{"correct", Faults{}, false}, {"planted bug", Faults{NoUpToDateCheck: true}, true}} {
		t.Run(tc.name, func(t *testing.T) {
			n := New(testConfig(0, tc.faults), HardState{Term: 2, Vote: None}, []Entry{cmd(2, 1)})
			n.Step(Message{Type: MsgRequestVote, From: 1, To: 0, Term: 3, LastLogIndex: 5, LastLogTerm: 1})
			rd := n.Ready()
			if len(rd.Messages) != 1 || rd.Messages[0].Granted != tc.want {
				t.Fatalf("a candidate whose last entry has an older term: granted=%v, want %v", rd.Messages[0].Granted, tc.want)
			}
		})
	}
	// A candidate that is up to date gets the vote.
	n := New(testConfig(0, Faults{}), HardState{Term: 2, Vote: None}, []Entry{cmd(2, 1)})
	n.Step(Message{Type: MsgRequestVote, From: 2, To: 0, Term: 3, LastLogIndex: 1, LastLogTerm: 2})
	if rd := n.Ready(); len(rd.Messages) != 1 || !rd.Messages[0].Granted {
		t.Fatalf("an up-to-date candidate should be granted: %+v", rd.Messages)
	}
}

func TestStaleAppendDoesNotTruncate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		faults   Faults
		wantLast uint64
	}{{"correct", Faults{}, 3}, {"planted bug", Faults{TruncateOnStale: true}, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			n := New(testConfig(0, tc.faults), HardState{Term: 1, Vote: None}, []Entry{cmd(1, 1), cmd(1, 2), cmd(1, 3)})
			// A delayed message that only carries the first entry.
			n.Step(Message{Type: MsgAppend, From: 1, To: 0, Term: 1, PrevLogIndex: 0, PrevLogTerm: 0, Entries: []Entry{cmd(1, 1)}})
			if n.LastIndex() != tc.wantLast {
				t.Fatalf("log ends at %d, want %d", n.LastIndex(), tc.wantLast)
			}
			rd := n.Ready()
			if len(rd.Messages) != 1 || !rd.Messages[0].Success || rd.Messages[0].MatchIndex != 1 {
				t.Fatalf("the reply should be a success matching up to 1: %+v", rd.Messages)
			}
		})
	}
}

func TestConflictingEntriesAreReplaced(t *testing.T) {
	n := New(testConfig(0, Faults{}), HardState{Term: 1, Vote: None}, []Entry{cmd(1, 1), cmd(1, 2), cmd(1, 3)})
	n.Step(Message{Type: MsgAppend, From: 1, To: 0, Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: []Entry{cmd(2, 2)}})
	if n.LastIndex() != 2 {
		t.Fatalf("log ends at %d, want 2", n.LastIndex())
	}
	if e, _ := n.EntryAt(2); e.Term != 2 {
		t.Fatalf("entry 2 has term %d, want 2", e.Term)
	}
	rd := n.Ready()
	if rd.TruncateFrom != 2 || len(rd.Entries) != 1 || rd.Entries[0].Index != 2 {
		t.Fatalf("the driver must truncate from 2 and append entry 2: truncate=%d entries=%+v", rd.TruncateFrom, rd.Entries)
	}
}

func TestAppendBeyondOurLogIsRejectedWithAHint(t *testing.T) {
	n := New(testConfig(0, Faults{}), HardState{Term: 1, Vote: None}, []Entry{cmd(1, 1)})
	n.Step(Message{Type: MsgAppend, From: 1, To: 0, Term: 1, PrevLogIndex: 5, PrevLogTerm: 1})
	rd := n.Ready()
	if len(rd.Messages) != 1 || rd.Messages[0].Success || rd.Messages[0].RejectHint != 2 {
		t.Fatalf("expected a rejection with hint 2: %+v", rd.Messages)
	}
}

func TestLeaderCommitsOnlyEntriesOfItsOwnTerm(t *testing.T) {
	for _, tc := range []struct {
		name   string
		faults Faults
		want   uint64
	}{{"correct", Faults{}, 0}, {"planted bug", Faults{CommitOldTerm: true}, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			n := makeLeader(t, tc.faults)
			rd := n.Ready()
			n.Advance(rd) // the no-op is durable
			// Follower 1 holds only the old-term entry.
			n.Step(Message{Type: MsgAppendResp, From: 1, To: 0, Term: 2, Success: true, MatchIndex: 1})
			if n.CommitIndex() != tc.want {
				t.Fatalf("commit index %d, want %d", n.CommitIndex(), tc.want)
			}
		})
	}
	// Once the entry of the leader's own term is replicated, both entries commit.
	n := makeLeader(t, Faults{})
	n.Advance(n.Ready())
	n.Step(Message{Type: MsgAppendResp, From: 1, To: 0, Term: 2, Success: true, MatchIndex: 2})
	if n.CommitIndex() != 2 {
		t.Fatalf("commit index %d, want 2", n.CommitIndex())
	}
}

func TestLeaderCountsItsOwnEntriesOnlyOncePersisted(t *testing.T) {
	n := makeLeader(t, Faults{})
	rd := n.Ready() // handed out, not yet reported durable
	n.Step(Message{Type: MsgAppendResp, From: 1, To: 0, Term: 2, Success: true, MatchIndex: 2})
	if n.CommitIndex() != 0 {
		t.Fatalf("committed %d before the leader's own entry was durable", n.CommitIndex())
	}
	n.Advance(rd)
	if n.CommitIndex() != 2 {
		t.Fatalf("commit index %d after Advance, want 2", n.CommitIndex())
	}
}

func TestQuorumOffByOneCommitsAlone(t *testing.T) {
	n := makeLeader(t, Faults{QuorumOffByOne: true})
	n.Advance(n.Ready())
	if n.CommitIndex() != 2 {
		t.Fatalf("the planted bug should commit without any follower, got %d", n.CommitIndex())
	}
}

func TestOnlyALeaderAcceptsProposals(t *testing.T) {
	n := fresh(0, Faults{})
	if _, _, ok := n.Propose([]byte("x")); ok {
		t.Fatal("a follower accepted a proposal")
	}
	l := makeLeader(t, Faults{})
	idx, term, ok := l.Propose([]byte("x"))
	if !ok || idx != 3 || term != 2 {
		t.Fatalf("proposal: index=%d term=%d ok=%v, want 3, 2, true", idx, term, ok)
	}
}

func TestNewLeaderAppendsANoopUnlessPlanted(t *testing.T) {
	if l := makeLeader(t, Faults{}); l.LastIndex() != 2 {
		t.Fatalf("log ends at %d, want 2 (old entry and the no-op)", l.LastIndex())
	}
	if l := makeLeader(t, Faults{NoNoop: true}); l.LastIndex() != 1 {
		t.Fatalf("log ends at %d, want 1 (no no-op)", l.LastIndex())
	}
}

func TestHigherTermMakesALeaderStepDown(t *testing.T) {
	n := makeLeader(t, Faults{})
	n.Step(Message{Type: MsgRequestVote, From: 2, To: 0, Term: 9, LastLogIndex: 0, LastLogTerm: 0})
	if n.Role() != Follower || n.Term() != 9 {
		t.Fatalf("got %v in term %d, want follower in term 9", n.Role(), n.Term())
	}
}

// The scenario of Figure 8 in the Raft paper, with three nodes, driven by hand.
//
// Node 0 has an uncommitted entry of term 2 at index 2. Node 1 has an uncommitted
// entry of term 3 at the same index. Node 0 is elected leader of term 4 with the
// vote of node 2, replicates its entry 2 to node 2 and, if it commits entries of
// earlier terms by counting replicas, commits it. It then dies before its own
// no-op reaches anyone. Node 1 wins the next election with the vote of node 2,
// whose last entry is older than node 1's, and overwrites the committed entry.
func TestFigure8(t *testing.T) {
	for _, tc := range []struct {
		name    string
		faults  Faults
		wantBug bool
	}{
		{"correct", Faults{}, false},
		{"planted bug", Faults{CommitOldTerm: true}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := func(id ID) Config {
				return Config{ID: id, Nodes: 3, ElectionTick: 10, HeartbeatTick: 2, MaxAppendEntries: 1, Seed: int64(id) + 1, Faults: tc.faults}
			}
			s1 := New(cfg(0), HardState{Term: 3, Vote: None}, []Entry{cmd(1, 1), cmd(2, 2)})
			s2 := New(cfg(1), HardState{Term: 4, Vote: None}, []Entry{cmd(1, 1), cmd(3, 2)})
			s3 := New(cfg(2), HardState{Term: 1, Vote: None}, []Entry{cmd(1, 1)})

			var s1Committed []Entry
			// step runs a node the way a driver does: persist, Advance, then hand over the messages.
			step := func(n *Node) []Message {
				var out []Message
				for n.HasReady() {
					rd := n.Ready()
					n.Advance(rd)
					out = append(out, rd.Messages...)
					if n == s1 {
						s1Committed = append(s1Committed, rd.Committed...)
					}
				}
				return out
			}
			to := func(msgs []Message, id ID) []Message {
				var out []Message
				for _, m := range msgs {
					if m.To == id {
						out = append(out, m)
					}
				}
				return out
			}
			one := func(msgs []Message, typ MsgType) Message {
				if len(msgs) != 1 || msgs[0].Type != typ {
					t.Fatalf("expected exactly one %v message, got %+v", typ, msgs)
				}
				return msgs[0]
			}
			tickToCandidate := func(n *Node) {
				for i := 0; i < 1000 && n.Role() != Candidate; i++ {
					n.Tick()
				}
				if n.Role() != Candidate {
					t.Fatalf("node %d never became a candidate", n.ID())
				}
			}

			// Node 0 campaigns for term 4. Node 1 is cut off, so only node 2 hears it.
			tickToCandidate(s1)
			s3.Step(one(to(step(s1), 2), MsgRequestVote))
			for _, m := range step(s3) {
				s1.Step(m)
			}
			if s1.Role() != Leader || s1.Term() != 4 {
				t.Fatalf("node 0 is %v in term %d, want leader of term 4", s1.Role(), s1.Term())
			}

			// Its first Append (the no-op) is rejected: node 2 lacks entry 2. Then entry 2
			// goes out alone, and node 2 acknowledges it.
			s3.Step(one(to(step(s1), 2), MsgAppend))
			for _, m := range step(s3) {
				s1.Step(m)
			}
			s3.Step(one(to(step(s1), 2), MsgAppend))
			for _, m := range step(s3) {
				s1.Step(m)
			}
			step(s1) // the Append carrying the no-op is lost, and node 0 dies

			committedEarly := false
			for _, e := range s1Committed {
				if e.Index == 2 && e.Term == 2 {
					committedEarly = true
				}
			}
			if committedEarly != tc.wantBug {
				t.Fatalf("node 0 committed entry 2 (term 2) on one acknowledgement, before its own term's entry was replicated: %v, want %v", committedEarly, tc.wantBug)
			}

			// Node 1 campaigns for term 5. Node 0 is gone, so only node 2 hears it.
			tickToCandidate(s2)
			for i := 0; i < 50; i++ {
				quiet := true
				for _, p := range [][2]*Node{{s2, s3}, {s3, s2}} {
					for _, m := range to(step(p[0]), p[1].ID()) {
						p[1].Step(m)
						quiet = false
					}
				}
				if quiet {
					break
				}
			}
			if s2.Role() != Leader || s2.Term() != 5 {
				t.Fatalf("node 1 is %v in term %d, want leader of term 5", s2.Role(), s2.Term())
			}
			e2, ok := s3.EntryAt(2)
			if !ok || e2.Term != 3 {
				t.Fatalf("node 2's entry 2 should now be node 1's entry of term 3, got %+v", e2)
			}
			if lost := committedEarly && e2.Term != 2; lost != tc.wantBug {
				t.Fatalf("a committed entry was overwritten: %v, want %v", lost, tc.wantBug)
			}
		})
	}
}

// With a write in flight, a follower can have its log overwritten. When the old
// write completes, the disk holds the old entries, not the ones the node has now,
// so Advance must not count them as durable.
func TestAdvanceIgnoresACompletionForOverwrittenEntries(t *testing.T) {
	n := fresh(0, Faults{})

	// Leader 1 (term 1) sends entries 1 and 2. The driver starts writing them.
	n.Step(Message{Type: MsgAppend, From: 1, To: 0, Term: 1, PrevLogIndex: 0, PrevLogTerm: 0, Entries: []Entry{cmd(1, 1), cmd(1, 2)}})
	first := n.Ready()
	if first.StableTo != 2 || len(first.Entries) != 2 {
		t.Fatalf("first Ready: %+v", first)
	}

	// Before that write completes, leader 2 (term 2) overwrites both entries.
	n.Step(Message{Type: MsgAppend, From: 2, To: 0, Term: 2, PrevLogIndex: 0, PrevLogTerm: 0, Entries: []Entry{cmd(2, 1), cmd(2, 2)}})
	second := n.Ready()
	if second.TruncateFrom != 1 || len(second.Entries) != 2 || second.StableTo != 2 {
		t.Fatalf("second Ready: %+v", second)
	}

	// The first write completes. The disk now holds the term-1 entries, which are
	// not what this node's log says, so nothing of the current log is durable.
	n.Advance(first)
	if n.persisted != 0 {
		t.Fatalf("persisted = %d after the stale completion, want 0: the disk does not hold the current entries", n.persisted)
	}

	// The second write completes, and now the current log is on disk.
	n.Advance(second)
	if n.persisted != 2 {
		t.Fatalf("persisted = %d after the second completion, want 2", n.persisted)
	}
}

func TestTrustStableToFaultReproducesTheBug(t *testing.T) {
	n := fresh(0, Faults{TrustStableTo: true})
	n.Step(Message{Type: MsgAppend, From: 1, To: 0, Term: 1, PrevLogIndex: 0, PrevLogTerm: 0, Entries: []Entry{cmd(1, 1), cmd(1, 2)}})
	first := n.Ready()
	n.Step(Message{Type: MsgAppend, From: 2, To: 0, Term: 2, PrevLogIndex: 0, PrevLogTerm: 0, Entries: []Entry{cmd(2, 1), cmd(2, 2)}})
	n.Ready()
	n.Advance(first)
	if n.persisted != 2 {
		t.Fatalf("the planted bug should count the overwritten entries as durable: persisted = %d, want 2", n.persisted)
	}
}
