package chunker

import (
	"bytes"
	"crypto/sha256"
	"io"
	"math/rand"
	"testing"
)

// randomData returns n reproducible pseudo-random bytes for a given seed.
func randomData(seed int64, n int) []byte {
	r := rand.New(rand.NewSource(seed))
	b := make([]byte, n)
	r.Read(b)
	return b
}

// collect drains a chunker and returns all chunks.
func collect(t testing.TB, c Chunker) []Chunk {
	t.Helper()
	var out []Chunk
	for {
		ch, err := c.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		out = append(out, ch)
	}
}

// 1. Round trip: concatenating chunk data must reproduce the input exactly.
func TestFixedRoundTrip(t *testing.T) {
	const block = 4096
	for _, n := range []int{0, 1, 4095, 4096, 4097, 10000, 1 << 20} {
		data := randomData(int64(n), n)
		chunks := collect(t, NewFixed(bytes.NewReader(data), block))

		var rebuilt []byte
		for _, ch := range chunks {
			if ch.Size != len(ch.Data) {
				t.Fatalf("n=%d: Size %d != len(Data) %d", n, ch.Size, len(ch.Data))
			}
			if ch.Hash != sha256.Sum256(ch.Data) {
				t.Fatalf("n=%d: hash does not match data", n)
			}
			rebuilt = append(rebuilt, ch.Data...)
		}
		if !bytes.Equal(rebuilt, data) {
			t.Fatalf("n=%d: rebuilt data differs from input", n)
		}
	}
}

// 2. Sizes: all chunks are blockSize except the last, which is the remainder.
func TestFixedSizes(t *testing.T) {
	const block = 4096
	data := randomData(1, 10000)
	chunks := collect(t, NewFixed(bytes.NewReader(data), block))

	want := []int{4096, 4096, 1808}
	if len(chunks) != len(want) {
		t.Fatalf("got %d chunks, want %d", len(chunks), len(want))
	}
	for i, ch := range chunks {
		if ch.Size != want[i] {
			t.Errorf("chunk %d: size %d, want %d", i, ch.Size, want[i])
		}
	}
}

// 3. Edge cases: empty input, exact multiple of block size, EOF is sticky.
func TestFixedEdgeCases(t *testing.T) {
	const block = 4096

	// Empty input: zero chunks, immediate EOF.
	c := NewFixed(bytes.NewReader(nil), block)
	if _, err := c.Next(); err != io.EOF {
		t.Fatalf("empty input: got err %v, want io.EOF", err)
	}

	// Exact multiple: exactly 2 chunks, no empty trailing chunk.
	data := randomData(2, 2*block)
	chunks := collect(t, NewFixed(bytes.NewReader(data), block))
	if len(chunks) != 2 {
		t.Fatalf("exact multiple: got %d chunks, want 2", len(chunks))
	}

	// After EOF, Next keeps returning io.EOF.
	c = NewFixed(bytes.NewReader(data), block)
	collect(t, c)
	if _, err := c.Next(); err != io.EOF {
		t.Fatalf("after EOF: got err %v, want io.EOF", err)
	}
}

// 4. Dedup property: an identical aligned block gets an identical hash.
func TestFixedDedupProperty(t *testing.T) {
	const block = 4096
	b1 := randomData(10, block)
	shared := randomData(11, block)
	b3 := randomData(12, block)
	b4 := randomData(13, block)
	b5 := randomData(14, block)

	fileA := bytes.Join([][]byte{b1, shared, b3}, nil)
	fileB := bytes.Join([][]byte{b4, shared, b5}, nil)

	ca := collect(t, NewFixed(bytes.NewReader(fileA), block))
	cb := collect(t, NewFixed(bytes.NewReader(fileB), block))

	if len(ca) != 3 || len(cb) != 3 {
		t.Fatalf("expected 3 chunks per file, got %d and %d", len(ca), len(cb))
	}

	if ca[1].Hash != cb[1].Hash {
		t.Error("shared block should have the same hash in both files")
	}
	if ca[0].Hash == cb[0].Hash {
		t.Error("different blocks should have different hashes")
	}
}

// 5. Offsets: each chunk's Offset is the sum of the previous sizes.
func TestFixedOffsets(t *testing.T) {
	const block = 4096
	data := randomData(3, 10000)
	chunks := collect(t, NewFixed(bytes.NewReader(data), block))

	var want int64
	for i, ch := range chunks {
		if ch.Offset != want {
			t.Errorf("chunk %d: offset %d, want %d", i, ch.Offset, want)
		}
		want += int64(ch.Size)
	}
}

// Step 4 experiment: inserting ONE byte at the start ruins fixed-size dedup.
// Run with: go test -v -run Shift ./internal/chunker
func TestFixedShiftExperiment(t *testing.T) {
	const size = 10 << 20 // 10 MB
	const block = 4096

	orig := randomData(42, size)
	shifted := append([]byte{0xAB}, orig...)

	hashSet := func(data []byte) map[[32]byte]bool {
		set := make(map[[32]byte]bool)
		for _, ch := range collect(t, NewFixed(bytes.NewReader(data), block)) {
			set[ch.Hash] = true
		}
		return set
	}
	a, b := hashSet(orig), hashSet(shifted)

	sharedCount := 0
	for h := range a {
		if b[h] {
			sharedCount++
		}
	}
	t.Logf("original: %d chunks, shifted: %d chunks, shared: %d (%.2f%%)",
		len(a), len(b), sharedCount, 100*float64(sharedCount)/float64(len(a)))

	// A one-byte insertion should destroy nearly all sharing.
	if sharedCount > len(a)/100 {
		t.Errorf("expected almost no shared chunks, got %d of %d", sharedCount, len(a))
	}
}

// Step 3: baseline throughput. Run with: make bench
func BenchmarkFixed(b *testing.B) {
	data := randomData(1, 64<<20) // 64 MB
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := NewFixed(bytes.NewReader(data), 4096)
		for {
			_, err := c.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}