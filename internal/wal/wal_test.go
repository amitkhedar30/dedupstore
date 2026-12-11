package wal

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/amitkhedar30/dedupstore/internal/raft"
)

// state is what a node's disk means: its hard state and its log.
type state struct {
	hs  raft.HardState
	log []raft.Entry
}

func newState() state { return state{hs: raft.HardState{Vote: raft.None}} }

func (s state) clone() state {
	c := state{hs: s.hs, log: make([]raft.Entry, len(s.log))}
	copy(c.log, s.log)
	return c
}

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

// withPrefix returns s after the first k records of rd are durable.
func (s state) withPrefix(rd raft.Ready, k int) state {
	s = s.clone()
	if rd.HardState != nil {
		if k == 0 {
			return s
		}
		s.hs = *rd.HardState
		k--
	}
	if rd.TruncateFrom != 0 {
		if k == 0 {
			return s
		}
		s.log = s.log[:rd.TruncateFrom-1]
		k--
	}
	if k > len(rd.Entries) {
		k = len(rd.Entries)
	}
	s.log = append(s.log, rd.Entries[:k]...)
	return s
}

func (s state) equal(o state) bool {
	if s.hs != o.hs || len(s.log) != len(o.log) {
		return false
	}
	for i := range s.log {
		a, b := s.log[i], o.log[i]
		if a.Term != b.Term || a.Index != b.Index || a.Type != b.Type || !bytes.Equal(a.Data, b.Data) {
			return false
		}
	}
	return true
}

// randomReady makes a Ready that a Raft node could plausibly hand to its disk.
func randomReady(rng *rand.Rand, s state) raft.Ready {
	var rd raft.Ready
	if rng.Intn(3) == 0 {
		hs := raft.HardState{Term: s.hs.Term + uint64(rng.Intn(3)), Vote: raft.ID(rng.Intn(4) - 1)}
		rd.HardState = &hs
	}
	next := uint64(len(s.log)) + 1
	if len(s.log) > 0 && rng.Intn(4) == 0 {
		rd.TruncateFrom = 1 + uint64(rng.Intn(len(s.log)))
		next = rd.TruncateFrom
	}
	term := s.hs.Term + 1
	if rd.HardState != nil {
		term = rd.HardState.Term + 1
	}
	for i, n := 0, rng.Intn(4); i < n; i++ {
		data := make([]byte, rng.Intn(40))
		rng.Read(data)
		typ := raft.EntryCommand
		if len(data) == 0 {
			typ = raft.EntryNoop
		}
		rd.Entries = append(rd.Entries, raft.Entry{Term: term, Index: next + uint64(i), Type: typ, Data: data})
	}
	if rd.HardState == nil && rd.TruncateFrom == 0 && len(rd.Entries) == 0 {
		rd.Entries = []raft.Entry{{Term: term, Index: next, Type: raft.EntryNoop}}
	}
	return rd
}

func full(s state, rd raft.Ready) state { return s.withPrefix(rd, records(rd)) }

// life runs one random life of a node's disk: writes, acknowledgements and
// crashes. After every crash the recovered state must be everything that was
// acknowledged plus some prefix of the one write that was in flight.
func life(seed int64, faults Faults) error {
	rng := rand.New(rand.NewSource(seed))
	mf := NewMemFile(nil)
	w, _, _, err := Open(mf, faults)
	if err != nil {
		return err
	}
	mf.Hold(true)
	acked := newState() // what the node was told is durable
	for step := 0; step < 40; step++ {
		rd := randomReady(rng, acked)
		before := acked
		after := full(acked, rd)
		w.Save(rd, func() { acked = after })
		switch rng.Intn(3) {
		case 0: // the write completes
			if mf.Syncing() {
				mf.Complete()
			}
		case 1: // a crash while the write is in flight
			mf.Crash(rng)
			re, got, err := reopen(mf, faults)
			if err != nil {
				return fmt.Errorf("step %d: recovery failed: %v", step, err)
			}
			if !matchesPrefix(got, before, acked, rd) {
				return fmt.Errorf("step %d: after a crash with a write in flight the log is\n  %v\nwhich is not the acknowledged state plus a prefix of the write", step, describe(got))
			}
			w, mf = re, re.f.(*MemFile)
			mf.Hold(true)
			acked = got
			continue
		}
		if rng.Intn(5) == 0 { // a crash with nothing in flight
			if mf.Syncing() {
				mf.Complete()
			}
			mf.Crash(rng)
			re, got, err := reopen(mf, faults)
			if err != nil {
				return fmt.Errorf("step %d: recovery failed: %v", step, err)
			}
			if !got.equal(acked) {
				return fmt.Errorf("step %d: an acknowledged write was lost: recovered\n  %v\nbut acknowledged\n  %v", step, describe(got), describe(acked))
			}
			w, mf = re, re.f.(*MemFile)
			mf.Hold(true)
		}
		if mf.Syncing() { // let the write finish before the next one: the driver keeps one in flight
			mf.Complete()
		}
	}
	return nil
}

func reopen(mf *MemFile, faults Faults) (*WAL, state, error) {
	nf := NewMemFile(mf.Durable())
	w, hs, log, err := Open(nf, faults)
	if err != nil {
		return nil, state{}, err
	}
	return w, state{hs: hs, log: log}, nil
}

// matchesPrefix: got is acknowledged-state-at-the-time-of-the-write plus k records of rd,
// for some k. If the write was acknowledged anyway (a lying log), the acknowledged
// state includes all of rd and only k = all is allowed.
func matchesPrefix(got, before, acked state, rd raft.Ready) bool {
	if !acked.equal(before) { // the write was acknowledged during the crash step
		return got.equal(acked)
	}
	for k := 0; k <= records(rd); k++ {
		if got.equal(before.withPrefix(rd, k)) {
			return true
		}
	}
	return false
}

func describe(s state) string {
	return fmt.Sprintf("hs=%+v log of %d entries", s.hs, len(s.log))
}

func TestHonestLogSurvivesCrashes(t *testing.T) {
	n := 20000
	if testing.Short() {
		n = 2000
	}
	for seed := int64(1); seed <= int64(n); seed++ {
		if err := life(seed, Faults{}); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
	}
}

// A checker that cannot fail proves nothing.
func TestPlantedBugsAreCaught(t *testing.T) {
	for _, c := range []struct {
		name   string
		faults Faults
		limit  int
	}{
		{"no-sync", Faults{NoSync: true}, 100},
		{"no-checksum", Faults{NoChecksum: true}, 2000},
	} {
		caught := 0
		for seed := int64(1); seed <= int64(c.limit); seed++ {
			if err := life(seed, c.faults); err != nil {
				caught = int(seed)
				t.Logf("%s: caught at seed %d: %v", c.name, seed, err)
				break
			}
		}
		if caught == 0 {
			t.Errorf("%s was not caught in %d seeds", c.name, c.limit)
		}
	}
}

// Cutting the file at every byte, with and without garbage after the cut, must
// give some prefix of the records, never an error and never anything else.
func TestEveryTornTailRecovers(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	mf := NewMemFile(nil)
	w, _, _, err := Open(mf, Faults{})
	if err != nil {
		t.Fatal(err)
	}
	s := newState()
	var states []state // the state after each record
	states = append(states, s)
	for i := 0; i < 12; i++ {
		rd := randomReady(rng, s)
		w.Save(rd, func() {})
		for k := 1; k <= records(rd); k++ {
			states = append(states, s.withPrefix(rd, k))
		}
		s = full(s, rd)
	}
	whole := mf.Durable()
	for cut := headerLen; cut <= len(whole); cut++ {
		for _, garbage := range []int{0, 1, 5, 20} {
			data := append([]byte(nil), whole[:cut]...)
			g := make([]byte, garbage)
			rng.Read(g)
			data = append(data, g...)
			_, hs, log, err := Open(NewMemFile(data), Faults{})
			if err != nil {
				t.Fatalf("cut %d garbage %d: %v", cut, garbage, err)
			}
			got := state{hs: hs, log: log}
			ok := false
			for _, st := range states {
				if got.equal(st) {
					ok = true
				}
			}
			if !ok {
				t.Fatalf("cut %d garbage %d: recovered %s, which is not the state after any record", cut, garbage, describe(got))
			}
		}
	}
}

func TestCorruptRecordIsAnErrorNotATail(t *testing.T) {
	// A whole record with a good checksum that does not make sense: entry 5 in an empty log.
	b := []byte(magic)
	b = appendRecord(b, recEntry, encodeEntry(raft.Entry{Term: 1, Index: 5}))
	if _, _, _, err := Open(NewMemFile(b), Faults{}); err == nil {
		t.Fatal("a log that starts at entry 5 was accepted")
	}
	if _, _, _, err := Open(NewMemFile([]byte("not a log file at all")), Faults{}); err == nil {
		t.Fatal("a file without the magic was accepted")
	}
}

func TestOSFileRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.wal")
	var posted int
	post := func(f func()) { posted++; f() }
	f, err := OpenOSFile(path, post)
	if err != nil {
		t.Fatal(err)
	}
	w, _, _, err := Open(f, Faults{})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(3))
	s := newState()
	for i := 0; i < 30; i++ {
		rd := randomReady(rng, s)
		done := make(chan struct{})
		w.Save(rd, func() { close(done) })
		<-done
		s = full(s, rd)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if posted == 0 {
		t.Fatal("done never went through post")
	}

	// Tear the tail on disk, as a crash would, and reopen.
	data, _ := os.ReadFile(path)
	if err := os.WriteFile(path, append(data[:len(data)-3], 0xde, 0xad), 0o600); err != nil {
		t.Fatal(err)
	}
	f2, err := OpenOSFile(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	w2, hs, log, err := Open(f2, Faults{})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	got := state{hs: hs, log: log}
	if len(got.log) == 0 || len(got.log) > len(s.log) || !reflect.DeepEqual(got.log[:len(got.log)-1], s.log[:len(got.log)-1]) {
		t.Fatalf("recovered %s from a torn file, want a prefix of %s", describe(got), describe(s))
	}
	// The cut tail is gone, so a second reopen sees exactly the same.
	w2.Close()
	f3, _ := OpenOSFile(path, nil)
	w3, hs3, log3, err := Open(f3, Faults{})
	if err != nil {
		t.Fatal(err)
	}
	defer w3.Close()
	if !(state{hs: hs3, log: log3}).equal(got) {
		t.Fatal("a second recovery gave something different")
	}
}
