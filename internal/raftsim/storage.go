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

// simStorage models a disk with a write cache: what is saved is only in the
// cache until it is synced, and a crash throws the cache away.
type simStorage struct {
	durable diskState
	vol     diskState
}

func newStorage() *simStorage {
	d := diskState{hs: raft.HardState{Vote: raft.None}, log: []raft.Entry{{}}}
	return &simStorage{durable: d.clone(), vol: d.clone()}
}

func (s *simStorage) save(rd raft.Ready) {
	if rd.HardState != nil {
		s.vol.hs = *rd.HardState
	}
	if rd.TruncateFrom != 0 && int(rd.TruncateFrom) < len(s.vol.log) {
		s.vol.log = s.vol.log[:rd.TruncateFrom]
	}
	s.vol.log = append(s.vol.log, rd.Entries...)
}

func (s *simStorage) syncAll() { s.durable = s.vol.clone() }

func (s *simStorage) syncLog() { s.durable.log = append([]raft.Entry(nil), s.vol.log...) }

func (s *simStorage) crash() { s.vol = s.durable.clone() }
