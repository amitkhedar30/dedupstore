package wal

import (
	"bytes"
	"fmt"

	"github.com/amitkhedar30/dedupstore/internal/raft"
)

// File is the one file a WAL needs. Append buffers bytes; Sync makes everything
// appended so far durable and then calls done, which may happen later and on
// another goroutine (see OSFile, which takes care of that).
type File interface {
	// ReadAll returns the bytes that were durable when the file was opened.
	ReadAll() ([]byte, error)
	Append(p []byte) error
	Sync(done func())
	// TruncateTo cuts the file to size bytes, durably. It is only used while opening.
	TruncateTo(size int64) error
	Close() error
}

// Faults are deliberate bugs, for the tests and the simulator only.
type Faults struct {
	// NoSync calls done without waiting for the sync: the log claims durability it
	// does not have.
	NoSync bool
	// NoChecksum accepts a torn record whenever its length fits.
	NoChecksum bool
}

// WAL implements raft.Storage on a File.
type WAL struct {
	f      File
	faults Faults
}

var _ raft.Storage = (*WAL)(nil)

// Open recovers a log from f. It returns the hard state and entries to start a
// node from. A torn tail is cut off. An empty file gets its header.
func Open(f File, faults Faults) (*WAL, raft.HardState, []raft.Entry, error) {
	data, err := f.ReadAll()
	if err != nil {
		return nil, raft.HardState{}, nil, err
	}
	w := &WAL{f: f, faults: faults}
	hs := raft.HardState{Vote: raft.None}
	if len(data) < headerLen {
		if !bytes.HasPrefix([]byte(magic), data) {
			return nil, hs, nil, fmt.Errorf("%w: not a log file", ErrCorrupt)
		}
		// New, or torn while the header was being written.
		if err := f.TruncateTo(0); err != nil {
			return nil, hs, nil, err
		}
		done := make(chan struct{})
		if err := f.Append([]byte(magic)); err != nil {
			return nil, hs, nil, err
		}
		f.Sync(func() { close(done) })
		<-done
		return w, hs, nil, nil
	}
	if string(data[:headerLen]) != magic {
		return nil, hs, nil, fmt.Errorf("%w: not a log file", ErrCorrupt)
	}
	body := data[headerLen:]
	var log []raft.Entry
	var good int
	if faults.NoChecksum {
		hs, log, good, err = parseNoChecksum(body)
	} else {
		hs, log, good, err = parse(body)
	}
	if err != nil {
		return nil, hs, nil, err
	}
	if good < len(body) {
		if err := f.TruncateTo(int64(headerLen + good)); err != nil {
			return nil, hs, nil, err
		}
	}
	return w, hs, log, nil
}

// Save implements raft.Storage: it appends the Ready's records and syncs.
func (w *WAL) Save(rd raft.Ready, done func()) {
	if err := w.f.Append(encode(rd)); err != nil {
		panic(fmt.Sprintf("wal: append failed: %v", err)) // the node must not go on as if it were durable
	}
	if w.faults.NoSync {
		w.f.Sync(func() {})
		done()
		return
	}
	w.f.Sync(done)
}

// Close closes the file.
func (w *WAL) Close() error { return w.f.Close() }
