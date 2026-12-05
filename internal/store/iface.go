package store

// BatchWriter writes chunks and makes them durable together in Commit.
// *Batch implements it.
type BatchWriter interface {
	Put(h Hash, data []byte) (bool, error)
	Commit() error
	Abort()
}

// ChunkStore is anything that can hold chunks: one local directory, or a
// cluster of nodes.
type ChunkStore interface {
	NewBatch() BatchWriter
	Get(h Hash) ([]byte, error)
}

// LocalChunks adapts a *Store to ChunkStore.
type LocalChunks struct{ S *Store }

func (l LocalChunks) NewBatch() BatchWriter      { return l.S.NewBatch() }
func (l LocalChunks) Get(h Hash) ([]byte, error) { return l.S.Get(h) }

var (
	_ ChunkStore  = LocalChunks{}
	_ BatchWriter = (*Batch)(nil)
)
