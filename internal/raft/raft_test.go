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
