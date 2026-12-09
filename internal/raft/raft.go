// Package raft is a small implementation of the Raft consensus algorithm as a
// pure state machine: it never reads a clock, touches the network or writes a
// file. A driver feeds it ticks and messages and carries out what Ready asks:
//
//	persist rd.HardState, rd.TruncateFrom and rd.Entries durably,
//	call Advance(rd),
//	then send rd.Messages, then apply rd.Committed.
//
// That order is part of the algorithm's safety: a vote or an acknowledgement
// must not leave the node before the state it depends on is on disk, and a
// leader may count its own entries toward a commit only once they are durable.
// Because nothing in here uses time, goroutines or I/O, a simulator can run the
// whole thing deterministically.
package raft

import (
	"math/rand"
	"sort"
)

// ID identifies a node. Nodes are numbered 0..N-1.
type ID int

// None means no node.
const None ID = -1

// Role is a node's current role.
type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// EntryType distinguishes the no-op a new leader appends from client commands.
type EntryType uint8

const (
	EntryNoop EntryType = iota
	EntryCommand
)

// Entry is one log entry. Index starts at 1.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// MsgType is the kind of a Message.
type MsgType uint8

const (
	MsgRequestVote MsgType = iota + 1
	MsgRequestVoteResp
	MsgAppend
	MsgAppendResp
)

func (t MsgType) String() string {
	switch t {
	case MsgRequestVote:
		return "RequestVote"
	case MsgRequestVoteResp:
		return "RequestVoteResp"
	case MsgAppend:
		return "Append"
	case MsgAppendResp:
		return "AppendResp"
	}
	return "unknown"
}

// Message is the only thing nodes send each other.
type Message struct {
	Type MsgType
	From ID
	To   ID
	Term uint64

	// RequestVote.
	LastLogIndex uint64
	LastLogTerm  uint64
	// RequestVoteResp.
	Granted bool

	// Append (also the heartbeat, with no entries).
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	Commit       uint64

	// AppendResp.
	Success    bool
	MatchIndex uint64 // on success: the index up to which the logs now match
	RejectHint uint64 // on failure: where the leader should try next
}

// HardState is what must survive a crash besides the log.
type HardState struct {
	Term uint64
	Vote ID // None if the node has not voted in Term
}

// Ready is what the driver must carry out, in this order: persist, Advance,
// send Messages, apply Committed.
type Ready struct {
	HardState    *HardState // non-nil if the term or vote changed
	TruncateFrom uint64     // if non-zero, delete log entries with Index >= TruncateFrom first
	Entries      []Entry    // then append these
	Messages     []Message
	Committed    []Entry // entries that are now committed and not yet delivered
	StableTo     uint64  // after persisting, the durable log ends at this index
	StableTerm   uint64  // the term of the entry at StableTo when this Ready was cut (0 if StableTo is 0)
}

// Faults are deliberate bugs, for the simulator only. Each one plants a known
// mistake so that the simulator can show it notices.
type Faults struct {
	NoUpToDateCheck bool // grant votes without comparing logs
	CommitOldTerm   bool // commit entries of earlier terms by counting replicas (Figure 8)
	TruncateOnStale bool // truncate the log on every AppendEntries, even a stale one
	QuorumOffByOne  bool // commit with one acknowledgement too few
	DoubleVote      bool // vote for several candidates in one term
	NoNoop          bool // a new leader does not append a no-op entry
	TrustStableTo   bool // Advance trusts rd.StableTo without checking that the log still has the entry the write ended with
}

// Config configures a node.
type Config struct {
	ID               ID
	Nodes            int
	ElectionTick     int // the election timeout is a random number of ticks in [ElectionTick, 2*ElectionTick)
	HeartbeatTick    int
	MaxAppendEntries int // entries per Append message; 0 means no limit
	Seed             int64
	Faults           Faults
}

// Node is one Raft node.
type Node struct {
	cfg Config
	id  ID
	rng *rand.Rand

	// Persistent state.
	term uint64
	vote ID
	log  []Entry // log[0] is a placeholder, so log[i].Index == i

	// Volatile state.
	role        Role
	lead        ID
	commitIndex uint64
	lastApplied uint64

	votes map[ID]bool

	nextIndex  []uint64
	matchIndex []uint64

	electionElapsed  int
	heartbeatElapsed int
	electionTimeout  int

	msgs []Message

	hsDirty   bool
	stableTo  uint64 // log entries up to here have been handed to the driver
	truncFrom uint64
	persisted uint64 // log entries up to here are known to be durable
}

// New creates a node from what was persisted before a restart. For a new node,
// pass HardState{Vote: None} and no entries. entries must have Index 1, 2, ....
func New(cfg Config, hs HardState, entries []Entry) *Node {
	n := &Node{
		cfg:  cfg,
		id:   cfg.ID,
		rng:  rand.New(rand.NewSource(cfg.Seed)),
		term: hs.Term,
		vote: hs.Vote,
		log:  make([]Entry, 1, len(entries)+16),
		lead: None,
	}
	n.log = append(n.log, entries...)
	n.stableTo = n.lastIndex()
	n.persisted = n.lastIndex()
	n.resetElectionTimer()
	return n
}

// Accessors for the driver and for tests.

func (n *Node) ID() ID              { return n.id }
func (n *Node) Term() uint64        { return n.term }
func (n *Node) Role() Role          { return n.role }
func (n *Node) Lead() ID            { return n.lead }
func (n *Node) CommitIndex() uint64 { return n.commitIndex }
func (n *Node) LastIndex() uint64   { return n.lastIndex() }

// Persisted is the index up to which the node believes its log is durable.
func (n *Node) Persisted() uint64 { return n.persisted }

// EntryAt returns the log entry at index i, if the log has one.
func (n *Node) EntryAt(i uint64) (Entry, bool) {
	if i == 0 || i > n.lastIndex() {
		return Entry{}, false
	}
	return n.log[i], true
}

func (n *Node) lastIndex() uint64 { return uint64(len(n.log) - 1) }
func (n *Node) lastTerm() uint64  { return n.log[len(n.log)-1].Term }
func (n *Node) quorum() int       { return n.cfg.Nodes/2 + 1 }

func (n *Node) commitQuorum() int {
	q := n.quorum()
	if n.cfg.Faults.QuorumOffByOne {
		q--
	}
	if q < 1 {
		q = 1
	}
	return q
}

func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.electionTimeout = n.cfg.ElectionTick + n.rng.Intn(n.cfg.ElectionTick)
}

// Tick advances the node's logical clock by one tick.
func (n *Node) Tick() {
	if n.role == Leader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.cfg.HeartbeatTick {
			n.heartbeatElapsed = 0
			n.broadcastAppend()
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.electionTimeout {
		n.campaign()
	}
}

// Propose appends a client command to the log if this node is the leader. It
// returns the entry's index and term. The command is committed only if the entry
// survives; the caller learns that from Ready.Committed.
func (n *Node) Propose(data []byte) (index, term uint64, ok bool) {
	if n.role != Leader {
		return 0, 0, false
	}
	e := Entry{Term: n.term, Index: n.lastIndex() + 1, Type: EntryCommand, Data: append([]byte(nil), data...)}
	n.log = append(n.log, e)
	n.broadcastAppend()
	return e.Index, e.Term, true
}

// Step processes one message from another node.
func (n *Node) Step(m Message) {
	switch {
	case m.Term > n.term:
		lead := None
		if m.Type == MsgAppend {
			lead = m.From
		}
		n.becomeFollower(m.Term, lead)
	case m.Term < n.term:
		// A message from an old term: tell the sender about the newer term so that
		// it steps down. Stale responses are simply ignored.
		switch m.Type {
		case MsgAppend:
			n.msgs = append(n.msgs, Message{Type: MsgAppendResp, From: n.id, To: m.From, Term: n.term, Success: false, RejectHint: n.lastIndex() + 1})
		case MsgRequestVote:
			n.msgs = append(n.msgs, Message{Type: MsgRequestVoteResp, From: n.id, To: m.From, Term: n.term, Granted: false})
		}
		return
	}

	switch m.Type {
	case MsgRequestVote:
		n.handleVote(m)
	case MsgRequestVoteResp:
		n.handleVoteResp(m)
	case MsgAppend:
		n.handleAppendMsg(m)
	case MsgAppendResp:
		n.handleAppendResp(m)
	}
}

func (n *Node) becomeFollower(term uint64, lead ID) {
	if term > n.term {
		n.term = term
		n.vote = None
		n.hsDirty = true
	}
	n.role = Follower
	n.lead = lead
	n.votes = nil
	n.resetElectionTimer()
}

func (n *Node) campaign() {
	n.term++
	n.vote = n.id
	n.hsDirty = true
	n.role = Candidate
	n.lead = None
	n.votes = map[ID]bool{n.id: true}
	n.resetElectionTimer()
	if len(n.votes) >= n.quorum() {
		n.becomeLeader()
		return
	}
	for i := 0; i < n.cfg.Nodes; i++ {
		if ID(i) == n.id {
			continue
		}
		n.msgs = append(n.msgs, Message{
			Type: MsgRequestVote, From: n.id, To: ID(i), Term: n.term,
			LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm(),
		})
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.lead = n.id
	n.heartbeatElapsed = 0
	n.nextIndex = make([]uint64, n.cfg.Nodes)
	n.matchIndex = make([]uint64, n.cfg.Nodes)
	for i := range n.nextIndex {
		n.nextIndex[i] = n.lastIndex() + 1
	}
	// The leader's own entries count toward a commit only once they are durable.
	n.matchIndex[n.id] = n.persisted
	if !n.cfg.Faults.NoNoop {
		// An entry of the new term, so that entries of earlier terms can be
		// committed (a leader may only commit by counting replicas for its own term).
		n.log = append(n.log, Entry{Term: n.term, Index: n.lastIndex() + 1, Type: EntryNoop})
	}
	n.broadcastAppend()
}

func (n *Node) handleVote(m Message) {
	canVote := n.vote == None || n.vote == m.From
	if n.cfg.Faults.DoubleVote {
		canVote = true
	}
	upToDate := m.LastLogTerm > n.lastTerm() ||
		(m.LastLogTerm == n.lastTerm() && m.LastLogIndex >= n.lastIndex())
	if n.cfg.Faults.NoUpToDateCheck {
		upToDate = true
	}
	grant := canVote && upToDate
	if grant {
		if n.vote != m.From {
			n.vote = m.From
			n.hsDirty = true
		}
		n.resetElectionTimer()
	}
	n.msgs = append(n.msgs, Message{Type: MsgRequestVoteResp, From: n.id, To: m.From, Term: n.term, Granted: grant})
}

func (n *Node) handleVoteResp(m Message) {
	if n.role != Candidate || !m.Granted {
		return
	}
	n.votes[m.From] = true
	if len(n.votes) >= n.quorum() {
		n.becomeLeader()
	}
}

func (n *Node) handleAppendMsg(m Message) {
	if n.role == Leader {
		return // two leaders in one term cannot happen with correct elections
	}
	if n.role == Candidate {
		n.becomeFollower(n.term, m.From) // a leader of this term exists
	}
	n.lead = m.From
	n.electionElapsed = 0
	n.handleAppend(m)
}

func (n *Node) handleAppend(m Message) {
	reject := func(hint uint64) {
		n.msgs = append(n.msgs, Message{Type: MsgAppendResp, From: n.id, To: m.From, Term: n.term, Success: false, RejectHint: hint})
	}
	// The log must contain the entry just before the new ones, with the same term.
	if m.PrevLogIndex > n.lastIndex() {
		reject(n.lastIndex() + 1)
		return
	}
	if n.log[m.PrevLogIndex].Term != m.PrevLogTerm {
		ct := n.log[m.PrevLogIndex].Term
		hint := m.PrevLogIndex
		for hint > 1 && n.log[hint-1].Term == ct {
			hint--
		}
		reject(hint)
		return
	}

	// Append the new entries, removing existing ones only where they conflict.
	// A message that is stale or duplicated finds all its entries already present
	// and changes nothing.
	last := m.PrevLogIndex + uint64(len(m.Entries))
	for k, e := range m.Entries {
		i := m.PrevLogIndex + 1 + uint64(k)
		e.Index = i
		if n.cfg.Faults.TruncateOnStale {
			n.truncateFrom(i)
			n.log = append(n.log, m.Entries[k:]...)
			break
		}
		if i <= n.lastIndex() {
			if n.log[i].Term == e.Term {
				continue
			}
			n.truncateFrom(i)
		}
		n.log = append(n.log, e)
	}

	// The follower may commit only what it has verified to match the leader's log.
	if m.Commit > n.commitIndex {
		c := m.Commit
		if c > last {
			c = last
		}
		if c > n.commitIndex {
			n.commitIndex = c
		}
	}
	n.msgs = append(n.msgs, Message{Type: MsgAppendResp, From: n.id, To: m.From, Term: n.term, Success: true, MatchIndex: last})
}

// truncateFrom removes log entries with Index >= i.
func (n *Node) truncateFrom(i uint64) {
	if i > n.lastIndex() {
		return
	}
	n.log = n.log[:i]
	if i <= n.stableTo {
		n.stableTo = i - 1
		if n.truncFrom == 0 || i < n.truncFrom {
			n.truncFrom = i
		}
	}
	if n.persisted > i-1 {
		n.persisted = i - 1
	}
	// Never happens in a correct run. If a planted bug removes committed entries,
	// the state machine would have to apply the replacements, so surface that.
	if n.commitIndex > i-1 {
		n.commitIndex = i - 1
	}
	if n.lastApplied > i-1 {
		n.lastApplied = i - 1
	}
}

func (n *Node) handleAppendResp(m Message) {
	if n.role != Leader {
		return
	}
	from := m.From
	if m.Success {
		if m.MatchIndex > n.matchIndex[from] {
			n.matchIndex[from] = m.MatchIndex
		}
		if n.matchIndex[from]+1 > n.nextIndex[from] {
			n.nextIndex[from] = n.matchIndex[from] + 1
		}
		n.maybeCommit()
		if n.nextIndex[from] <= n.lastIndex() {
			n.sendAppend(from)
		}
		return
	}
	next := m.RejectHint
	if next < 1 {
		next = 1
	}
	if next > n.lastIndex()+1 {
		next = n.lastIndex() + 1
	}
	if next <= n.matchIndex[from] { // a stale failure: do not go back past what is known to match
		next = n.matchIndex[from] + 1
	}
	n.nextIndex[from] = next
	n.sendAppend(from)
}

// maybeCommit advances the commit index to the highest index that a majority
// holds, but only if that entry belongs to the leader's own term.
func (n *Node) maybeCommit() {
	if n.role != Leader {
		return
	}
	ms := make([]uint64, len(n.matchIndex))
	copy(ms, n.matchIndex)
	sort.Slice(ms, func(i, j int) bool { return ms[i] > ms[j] })
	q := n.commitQuorum()
	if q > len(ms) {
		return
	}
	c := ms[q-1]
	if c > n.commitIndex && c <= n.lastIndex() && (n.log[c].Term == n.term || n.cfg.Faults.CommitOldTerm) {
		n.commitIndex = c
	}
}

func (n *Node) sendAppend(to ID) {
	next := n.nextIndex[to]
	if next < 1 {
		next = 1
	}
	if next > n.lastIndex()+1 {
		next = n.lastIndex() + 1
	}
	prev := next - 1
	last := n.lastIndex()
	if limit := uint64(n.cfg.MaxAppendEntries); limit > 0 && last-prev > limit {
		last = prev + limit
	}
	var ents []Entry
	if last > prev {
		ents = make([]Entry, last-prev)
		copy(ents, n.log[prev+1:last+1])
	}
	n.msgs = append(n.msgs, Message{
		Type: MsgAppend, From: n.id, To: to, Term: n.term,
		PrevLogIndex: prev, PrevLogTerm: n.log[prev].Term,
		Entries: ents, Commit: n.commitIndex,
	})
}

func (n *Node) broadcastAppend() {
	for i := 0; i < n.cfg.Nodes; i++ {
		if ID(i) != n.id {
			n.sendAppend(ID(i))
		}
	}
}

// HasReady reports whether Ready would return anything.
func (n *Node) HasReady() bool {
	return n.hsDirty || n.truncFrom != 0 || n.lastIndex() > n.stableTo ||
		len(n.msgs) > 0 || n.commitIndex > n.lastApplied
}

// Ready returns what the driver must do next and forgets it.
func (n *Node) Ready() Ready {
	var rd Ready
	if n.hsDirty {
		hs := HardState{Term: n.term, Vote: n.vote}
		rd.HardState = &hs
		n.hsDirty = false
	}
	rd.TruncateFrom = n.truncFrom
	n.truncFrom = 0
	if n.lastIndex() > n.stableTo {
		rd.Entries = make([]Entry, n.lastIndex()-n.stableTo)
		copy(rd.Entries, n.log[n.stableTo+1:])
		n.stableTo = n.lastIndex()
	}
	rd.StableTo = n.lastIndex()
	rd.StableTerm = n.log[rd.StableTo].Term
	rd.Messages = n.msgs
	n.msgs = nil
	if n.commitIndex > n.lastApplied {
		rd.Committed = make([]Entry, n.commitIndex-n.lastApplied)
		copy(rd.Committed, n.log[n.lastApplied+1:n.commitIndex+1])
		n.lastApplied = n.commitIndex
	}
	return rd
}

// Advance tells the node that the driver has persisted rd. A leader then counts
// its own entries toward a commit.
//
// A write can complete after the log was truncated and appended to again. The
// disk then holds the old entries, so Advance raises persisted only if the log
// still has the entry the write ended with: the same index and term mean the
// same entry and the same prefix before it.
func (n *Node) Advance(rd Ready) {
	if rd.StableTo > n.persisted && rd.StableTo <= n.lastIndex() && (n.cfg.Faults.TrustStableTo || n.log[rd.StableTo].Term == rd.StableTerm) {
		n.persisted = rd.StableTo
	}
	if n.role == Leader {
		n.matchIndex[n.id] = n.persisted
		n.maybeCommit()
	}
}
