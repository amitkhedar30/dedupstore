package store

import (
	"errors"
	"fmt"
)

// ErrChunkLost means a chunk that a snapshot needs is no longer stored on
// enough nodes.
var ErrChunkLost = errors.New("store: a chunk is no longer stored on enough nodes")

// BatchWriter writes chunks and makes them durable together in Commit.
//
// Add queues a chunk. Whether the chunk was new, and any failure to reach a
// write quorum, may only be known later: Commit resolves everything still
// queued, and Add may resolve earlier chunks when its buffer fills.
type BatchWriter interface {
	Add(h Hash, data []byte) error
	Commit() error
	Abort()
	// Written reports how many chunks needed new data written (not already
	// fully stored) and how many bytes that was. It is exact after Commit.
	Written() (chunks int, bytes int64)
}

// ChunkStore is anything that can hold chunks: one local directory, or a
// cluster of nodes.
type ChunkStore interface {
	NewBatch() BatchWriter
	Get(h Hash) ([]byte, error)
	// Pin confirms that every chunk is still stored on at least a write quorum
	// of its replicas, and refreshes those copies so that garbage collection
	// keeps them. It returns an error wrapping ErrChunkLost if one is gone.
	Pin(hashes []Hash) error
}

// LocalChunks adapts a *Store to ChunkStore.
type LocalChunks struct{ S *Store }

func (l LocalChunks) NewBatch() BatchWriter      { return &localBatch{Batch: l.S.NewBatch()} }
func (l LocalChunks) Get(h Hash) ([]byte, error) { return l.S.Get(h) }

// Pin refreshes every chunk and fails if one is missing.
func (l LocalChunks) Pin(hashes []Hash) error {
	for _, h := range hashes {
		ok, err := l.S.Touch(h)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%w: chunk %x", ErrChunkLost, h[:8])
		}
	}
	return nil
}

// localBatch adds Add and Written to a *Batch. Commit and Abort come from
// the embedded Batch.
type localBatch struct {
	*Batch
	chunks int
	bytes  int64
}

func (b *localBatch) Add(h Hash, data []byte) error {
	created, err := b.Batch.Put(h, data)
	if created {
		b.chunks++
		b.bytes += int64(len(data))
	}
	return err
}

func (b *localBatch) Written() (int, int64) { return b.chunks, b.bytes }

var (
	_ ChunkStore  = LocalChunks{}
	_ BatchWriter = (*localBatch)(nil)
)
