// Package catalog is the replicated state machine for snapshot metadata: which
// backups are pending (written but not yet confirmed) and which are published.
//
// It is deterministic. It never reads a clock: times arrive inside commands, so
// every replica that applies the same commands in the same order reaches the same
// state. Commands are safe to repeat, because a client that does not hear back
// retries, and a delayed duplicate can commit long after the original.
package catalog

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// Op is the kind of a command.
type Op uint8

const (
	OpPutPending Op = iota + 1
	OpPromote
	OpAbort
	OpDelete
	OpExpireAndRead
	OpGet
	OpList
)

func (o Op) String() string {
	switch o {
	case OpPutPending:
		return "PutPending"
	case OpPromote:
		return "Promote"
	case OpAbort:
		return "Abort"
	case OpDelete:
		return "DeleteSnapshot"
	case OpExpireAndRead:
		return "ExpireAndRead"
	case OpGet:
		return "Get"
	case OpList:
		return "List"
	}
	return fmt.Sprintf("Op(%d)", uint8(o))
}

// IsRead reports whether the command only reads.
func (o Op) IsRead() bool { return o == OpGet || o == OpList }

// Command is one request to the catalog.
type Command struct {
	Op       Op
	ID       string // snapshot ID
	Created  int64  // PutPending: when the backup started, by the client's clock
	Manifest string // PutPending
	Cutoff   int64  // ExpireAndRead: pending records with Created <= Cutoff are expired

	// Req identifies the client request this command belongs to. Apply ignores it.
	// A retried request is committed more than once with the same Req, which lets a
	// test tell the first application of a request from its repeats.
	Req uint64
}

func (c Command) String() string {
	switch c.Op {
	case OpPutPending:
		return fmt.Sprintf("PutPending(%s, created=%d, %s)", c.ID, c.Created, c.Manifest)
	case OpExpireAndRead:
		return fmt.Sprintf("ExpireAndRead(cutoff=%d)", c.Cutoff)
	case OpList:
		return "List()"
	}
	return fmt.Sprintf("%s(%s)", c.Op, c.ID)
}

// SameEffect reports whether two commands are the same request, ignoring Req.
func (c Command) SameEffect(o Command) bool {
	c.Req, o.Req = 0, 0
	return c == o
}

// Encode returns the bytes that go into a Raft log entry.
func (c Command) Encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err) // a struct of plain fields cannot fail to encode
	}
	return b
}

// Decode is the inverse of Encode.
func Decode(b []byte) (Command, error) {
	var c Command
	if err := json.Unmarshal(b, &c); err != nil {
		return Command{}, fmt.Errorf("catalog: bad command: %w", err)
	}
	if c.Op < OpPutPending || c.Op > OpList {
		return Command{}, fmt.Errorf("catalog: unknown op %d", c.Op)
	}
	return c, nil
}

// Status is the outcome of a command.
type Status uint8

const (
	OK            Status = iota
	ErrNotPending        // Promote: the ID is not pending (absent, or finished)
	ErrNotFound          // DeleteSnapshot or Get: there is no such published snapshot
	ErrFinished          // PutPending: the ID was already deleted, aborted or expired, or the record is older than an applied cutoff
	ErrConflict          // PutPending: the ID exists with a different manifest
)

func (s Status) String() string {
	switch s {
	case OK:
		return "ok"
	case ErrNotPending:
		return "not-pending"
	case ErrNotFound:
		return "not-found"
	case ErrFinished:
		return "finished"
	case ErrConflict:
		return "conflict"
	}
	return fmt.Sprintf("Status(%d)", uint8(s))
}

// Snapshot is one record, as returned by reads.
type Snapshot struct {
	ID       string
	Created  int64 // pending records only
	Manifest string
}

// Where says where a Get found its ID.
type Where uint8

const (
	Nowhere Where = iota
	InPending
	InPublished
)

// Result is what a command returns.
type Result struct {
	Status    Status
	Expired   []string   // ExpireAndRead: IDs removed by this command
	Pending   []Snapshot // ExpireAndRead and List: all pending, sorted by ID
	Published []Snapshot // ExpireAndRead and List: all published, sorted by ID
	Where     Where      // Get
	Snap      Snapshot   // Get
}

func snapsEqual(a, b []Snapshot) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Equal compares two results, treating nil and empty slices alike.
func (r Result) Equal(o Result) bool {
	if r.Status != o.Status || r.Where != o.Where || r.Snap != o.Snap {
		return false
	}
	if len(r.Expired) != len(o.Expired) {
		return false
	}
	for i := range r.Expired {
		if r.Expired[i] != o.Expired[i] {
			return false
		}
	}
	return snapsEqual(r.Pending, o.Pending) && snapsEqual(r.Published, o.Published)
}

func (r Result) String() string {
	var b strings.Builder
	b.WriteString(r.Status.String())
	if len(r.Expired) > 0 {
		fmt.Fprintf(&b, " expired=%v", r.Expired)
	}
	if r.Where != Nowhere {
		fmt.Fprintf(&b, " where=%d %s", r.Where, r.Snap.ID)
	}
	if r.Pending != nil || r.Published != nil {
		fmt.Fprintf(&b, " pending=%s published=%s", ids(r.Pending), ids(r.Published))
	}
	return b.String()
}

func ids(s []Snapshot) string {
	out := make([]string, len(s))
	for i, x := range s {
		out[i] = x.ID
	}
	return "[" + strings.Join(out, " ") + "]"
}

// Faults are deliberate bugs, for the simulator only.
type Faults struct {
	// NoFinishedIDs forgets which IDs were deleted, aborted or expired, so a
	// delayed duplicate PutPending can bring a deleted snapshot back.
	NoFinishedIDs bool
	// NonIdempotentPut makes a repeated PutPending of an existing ID add a new
	// pending record instead of recognising the repeat.
	NonIdempotentPut bool
}

const noWatermark = int64(-1) << 62

type pendingRec struct {
	created  int64
	manifest string
}

// Machine is the catalog state. Its zero value is not usable; call New.
type Machine struct {
	pending   map[string]pendingRec
	published map[string]string // ID -> manifest
	finished  map[string]struct{}

	// expiredThrough is the highest cutoff of any ExpireAndRead applied so far.
	// Every pending record has Created > expiredThrough, and a PutPending with
	// Created <= expiredThrough is refused. That makes a repeated ExpireAndRead a
	// no-op, and stops a delayed PutPending from resurrecting a backup the GC has
	// already expired.
	expiredThrough int64

	faults Faults

	key   string // cached result of Key, valid while keyOK
	keyOK bool
}

// New returns an empty catalog.
func New(f Faults) *Machine {
	return &Machine{
		pending:   map[string]pendingRec{},
		published: map[string]string{},
		finished:  map[string]struct{}{},

		expiredThrough: noWatermark,
		faults:         f,
	}
}

// Clone returns an independent copy.
func (m *Machine) Clone() *Machine {
	c := New(m.faults)
	c.expiredThrough = m.expiredThrough
	for k, v := range m.pending {
		c.pending[k] = v
	}
	for k, v := range m.published {
		c.published[k] = v
	}
	for k := range m.finished {
		c.finished[k] = struct{}{}
	}
	return c
}

func (m *Machine) finish(id string) {
	if !m.faults.NoFinishedIDs {
		m.finished[id] = struct{}{}
	}
}

// Apply runs one command. Repeating a command is safe:
//
//	PutPending  repeat: OK if the ID is pending or published with the same
//	            manifest; ErrConflict if with a different one; ErrFinished once
//	            the ID is finished.
//	Promote     repeat: OK if already published; ErrNotPending if absent or finished.
//	Abort       always OK, and the ID is finished unless it is published.
//	Delete      the first removes and finishes the ID; a repeat is ErrNotFound.
//	ExpireAndRead  idempotent in its effect; a repeat expires nothing new.
func (m *Machine) Apply(c Command) Result {
	if !c.Op.IsRead() {
		m.keyOK = false
	}
	switch c.Op {
	case OpPutPending:
		if m.faults.NonIdempotentPut {
			m.pending[c.ID] = pendingRec{c.Created, c.Manifest}
			return Result{Status: OK}
		}
		if _, ok := m.finished[c.ID]; ok {
			return Result{Status: ErrFinished}
		}
		if _, ok := m.published[c.ID]; !ok && c.Created <= m.expiredThrough {
			if _, isPending := m.pending[c.ID]; !isPending {
				return Result{Status: ErrFinished}
			}
		}
		if p, ok := m.pending[c.ID]; ok {
			if p.manifest == c.Manifest {
				return Result{Status: OK}
			}
			return Result{Status: ErrConflict}
		}
		if pm, ok := m.published[c.ID]; ok {
			if pm == c.Manifest {
				return Result{Status: OK}
			}
			return Result{Status: ErrConflict}
		}
		m.pending[c.ID] = pendingRec{c.Created, c.Manifest}
		return Result{Status: OK}

	case OpPromote:
		if _, ok := m.published[c.ID]; ok {
			return Result{Status: OK}
		}
		if p, ok := m.pending[c.ID]; ok {
			delete(m.pending, c.ID)
			m.published[c.ID] = p.manifest
			return Result{Status: OK}
		}
		return Result{Status: ErrNotPending}

	case OpAbort:
		if _, ok := m.published[c.ID]; ok {
			return Result{Status: OK}
		}
		delete(m.pending, c.ID)
		m.finish(c.ID)
		return Result{Status: OK}

	case OpDelete:
		if _, ok := m.published[c.ID]; !ok {
			return Result{Status: ErrNotFound}
		}
		delete(m.published, c.ID)
		m.finish(c.ID)
		return Result{Status: OK}

	case OpExpireAndRead:
		if c.Cutoff > m.expiredThrough {
			m.expiredThrough = c.Cutoff
		}
		var expired []string
		for id, p := range m.pending {
			if p.created <= c.Cutoff {
				expired = append(expired, id)
			}
		}
		sort.Strings(expired)
		for _, id := range expired {
			delete(m.pending, id)
			m.finish(id)
		}
		r := m.list()
		r.Expired = expired
		return r

	case OpGet:
		if p, ok := m.pending[c.ID]; ok {
			return Result{Status: OK, Where: InPending, Snap: Snapshot{ID: c.ID, Created: p.created, Manifest: p.manifest}}
		}
		if pm, ok := m.published[c.ID]; ok {
			return Result{Status: OK, Where: InPublished, Snap: Snapshot{ID: c.ID, Manifest: pm}}
		}
		return Result{Status: ErrNotFound}

	case OpList:
		return m.list()
	}
	panic(fmt.Sprintf("catalog: unknown op %d", c.Op))
}

func (m *Machine) list() Result {
	r := Result{Status: OK, Pending: []Snapshot{}, Published: []Snapshot{}}
	for id, p := range m.pending {
		r.Pending = append(r.Pending, Snapshot{ID: id, Created: p.created, Manifest: p.manifest})
	}
	for id, mf := range m.published {
		r.Published = append(r.Published, Snapshot{ID: id, Manifest: mf})
	}
	sort.Slice(r.Pending, func(i, j int) bool { return r.Pending[i].ID < r.Pending[j].ID })
	sort.Slice(r.Published, func(i, j int) bool { return r.Published[i].ID < r.Published[j].ID })
	return r
}

// Key is a canonical description of the whole state, for comparing replicas and
// for memoising the linearizability search.
func (m *Machine) Key() string {
	if m.keyOK {
		return m.key
	}
	var b strings.Builder
	b.WriteString("P")
	for _, s := range m.list().Pending {
		fmt.Fprintf(&b, "|%s:%d:%s", s.ID, s.Created, s.Manifest)
	}
	b.WriteString("#B")
	for _, s := range m.list().Published {
		fmt.Fprintf(&b, "|%s:%s", s.ID, s.Manifest)
	}
	fmt.Fprintf(&b, "#W%d", m.expiredThrough)
	fin := make([]string, 0, len(m.finished))
	for id := range m.finished {
		fin = append(fin, id)
	}
	sort.Strings(fin)
	b.WriteString("#F")
	for _, id := range fin {
		b.WriteString("|" + id)
	}
	m.key, m.keyOK = b.String(), true
	return m.key
}
