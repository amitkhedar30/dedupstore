package chunker

import (
	"bufio"
	"crypto/sha256"
	"io"
	"math/bits"
)

// gear is the Gear hash table. It is generated from a fixed seed and must NEVER
// change: changing it moves every chunk boundary and breaks dedup against
// data that was already backed up.
var gear [256]uint64

func splitmix64(x *uint64) uint64 {
	*x += 0x9E3779B97F4A7C15
	z := *x
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

func init() {
	seed := uint64(0x5EEDDED0)
	for i := range gear {
		gear[i] = splitmix64(&seed)
	}
}

// highMask returns a mask with n bits set in the HIGH end of a uint64.
// High bits of the shifted Gear hash depend on ~64 bytes of history;
// low bits would depend on only the last few bytes.
func highMask(n int) uint64 {
	return ((uint64(1) << n) - 1) << (64 - n)
}

type cdcChunker struct {
	br            *bufio.Reader
	min, avg, max int
	maskS, maskL  uint64 // stricter mask before avg, looser mask after avg
	offset        int64
}

// NewCDC returns a content-defined chunker (FastCDC style).
// avgSize must be a power of two, and minSize < avgSize < maxSize.
func NewCDC(r io.Reader, minSize, avgSize, maxSize int) Chunker {
	if avgSize&(avgSize-1) != 0 || minSize <= 0 || minSize >= avgSize || avgSize >= maxSize {
		panic("chunker: invalid CDC sizes")
	}
	b := bits.TrailingZeros(uint(avgSize)) // log2(avgSize)
	return &cdcChunker{
		br:    bufio.NewReaderSize(r, maxSize),
		min:   minSize,
		avg:   avgSize,
		max:   maxSize,
		maskS: highMask(b + 2),
		maskL: highMask(b - 2),
	}
}

// cutPoint returns the length of the next chunk within buf.
func (c *cdcChunker) cutPoint(buf []byte) int {
	n := len(buf)
	if n <= c.min {
		return n // short tail: whatever is left
	}
	if n > c.max {
		n = c.max
	}
	normal := c.avg
	if n < normal {
		normal = n
	}

	var fp uint64
	i := c.min // skip hashing the first min bytes
	for ; i < normal; i++ {
		fp = (fp << 1) + gear[buf[i]]
		if fp&c.maskS == 0 {
			return i + 1
		}
	}
	for ; i < n; i++ {
		fp = (fp << 1) + gear[buf[i]]
		if fp&c.maskL == 0 {
			return i + 1
		}
	}
	return n // no boundary found: cut at max (or at the end of the data)
}

func (c *cdcChunker) Next() (Chunk, error) {
	buf, err := c.br.Peek(c.max) // may return fewer bytes at EOF
	if err != nil && err != io.EOF {
		return Chunk{}, err
	}
	if len(buf) == 0 {
		return Chunk{}, io.EOF
	}

	cut := c.cutPoint(buf)
	data := make([]byte, cut) // copy: buf is invalidated by the next read
	copy(data, buf[:cut])
	if _, err := c.br.Discard(cut); err != nil {
		return Chunk{}, err
	}

	ch := Chunk{
		Hash:   sha256.Sum256(data),
		Offset: c.offset,
		Size:   cut,
		Data:   data,
	}
	c.offset += int64(cut)
	return ch, nil
}
