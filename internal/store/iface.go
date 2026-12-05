package store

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
}

// LocalChunks adapts a *Store to ChunkStore.
type LocalChunks struct{ S *Store }

func (l LocalChunks) NewBatch() BatchWriter      { return &localBatch{Batch: l.S.NewBatch()} }
func (l LocalChunks) Get(h Hash) ([]byte, error) { return l.S.Get(h) }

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
