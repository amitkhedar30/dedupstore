package wal

import (
	"errors"
	"math/rand"
)

// MemFile is a File in memory that can crash the way a disk does: bytes that were
// appended but not synced are lost, except that a crash in the middle of a sync
// leaves a prefix of them, cut at any byte, and sometimes garbage after it (a
// torn sector). It is for tests and for the simulator.
type MemFile struct {
	durable []byte
	pending []byte
	dones   []func()
	hold    bool
	closed  bool
}

var _ File = (*MemFile)(nil)

// NewMemFile returns an empty file, or one that starts with durable bytes.
func NewMemFile(durable []byte) *MemFile {
	return &MemFile{durable: append([]byte(nil), durable...)}
}

// Hold makes Sync wait: the sync completes only when Complete is called, or is
// interrupted by Crash. Without it a sync completes at once.
func (m *MemFile) Hold(on bool) { m.hold = on }

// Syncing reports whether a sync is waiting to complete.
func (m *MemFile) Syncing() bool { return len(m.dones) > 0 }

// Complete finishes the waiting sync: the appended bytes become durable and its
// callbacks run.
func (m *MemFile) Complete() {
	m.durable = append(m.durable, m.pending...)
	m.pending = nil
	dones := m.dones
	m.dones = nil
	for _, d := range dones {
		d()
	}
}

// Crash throws away what was not synced. If a sync was waiting, a random prefix of
// the appended bytes survives, and with probability one half garbage follows it.
// The callbacks of the waiting sync never run.
func (m *MemFile) Crash(rng *rand.Rand) {
	if len(m.pending) > 0 {
		cut := rng.Intn(len(m.pending) + 1)
		m.durable = append(m.durable, m.pending[:cut]...)
		if cut < len(m.pending) && rng.Intn(2) == 0 {
			g := make([]byte, 1+rng.Intn(24))
			rng.Read(g)
			m.durable = append(m.durable, g...)
		}
	}
	m.pending = nil
	m.dones = nil
}

// Durable returns a copy of the bytes that would survive a crash now.
func (m *MemFile) Durable() []byte { return append([]byte(nil), m.durable...) }

// ReadAll implements File.
func (m *MemFile) ReadAll() ([]byte, error) { return append([]byte(nil), m.durable...), nil }

// Append implements File.
func (m *MemFile) Append(p []byte) error {
	if m.closed {
		return errors.New("wal: file closed")
	}
	m.pending = append(m.pending, p...)
	return nil
}

// Sync implements File.
func (m *MemFile) Sync(done func()) {
	m.dones = append(m.dones, done)
	if !m.hold {
		m.Complete()
	}
}

// TruncateTo implements File.
func (m *MemFile) TruncateTo(size int64) error {
	if size < int64(len(m.durable)) {
		m.durable = m.durable[:size]
	}
	m.pending = nil
	return nil
}

// Close implements File.
func (m *MemFile) Close() error { m.closed = true; return nil }
