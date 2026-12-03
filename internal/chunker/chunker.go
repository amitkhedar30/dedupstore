package chunker

import (
	"crypto/sha256"
	"io"
)

// Chunk is one piece of a file, identified by the SHA-256 of its data.
type Chunk struct {
	Hash   [32]byte // SHA-256 fingerprint
	Offset int64    // position in the original file
	Size   int
	Data   []byte
}

// Chunker splits a stream into chunks.
type Chunker interface {
	// Next returns the next chunk, or io.EOF when the stream is finished.
	Next() (Chunk, error)
}

// fixedChunker splits a stream into fixed-size blocks.
type fixedChunker struct {
	r         io.Reader
	blockSize int
	offset    int64
}

// NewFixed returns a chunker that splits r into blocks of blockSize bytes
// (the last block may be shorter).
func NewFixed(r io.Reader, blockSize int) Chunker {
	return &fixedChunker{r: r, blockSize: blockSize}
}

// Next returns the next chunk. Implement this yourself.
func (c *fixedChunker) Next() (Chunk, error) {
	buf := make([]byte, c.blockSize) // fresh buffer per chunk, so chunks never share memory

	n, err := io.ReadFull(c.r, buf)
	if err == io.EOF {
		return Chunk{}, io.EOF // nothing left to read
	}
	if err != nil && err != io.ErrUnexpectedEOF {
		return Chunk{}, err // a real read error
	}
	// err is nil (full block) or ErrUnexpectedEOF (short final block): both are valid chunks.

	data := buf[:n]
	ch := Chunk{
		Hash:   sha256.Sum256(data),
		Offset: c.offset,
		Size:   n,
		Data:   data,
	}
	c.offset += int64(n)
	return ch, nil
}