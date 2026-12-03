package chunker

import (
	"bytes"
	"crypto/sha256"
	"io"
	"testing"
)

const (
	cMin = 2 << 10
	cAvg = 8 << 10
	cMax = 64 << 10
)

func newCDC(data []byte) Chunker {
	return NewCDC(bytes.NewReader(data), cMin, cAvg, cMax)
}

// Round trip: chunks concatenate back to the input; hashes and offsets are right.
func TestCDCRoundTrip(t *testing.T) {
	for _, n := range []int{0, 1, cMin - 1, cMin, cMax, cMax + 1, 1 << 20, 5 << 20} {
		data := randomData(int64(n)+1, n)
		var rebuilt []byte
		var off int64
		for _, ch := range collect(t, newCDC(data)) {
			if ch.Size != len(ch.Data) || ch.Hash != sha256.Sum256(ch.Data) {
				t.Fatalf("n=%d: bad chunk metadata", n)
			}
			if ch.Offset != off {
				t.Fatalf("n=%d: offset %d, want %d", n, ch.Offset, off)
			}
			off += int64(ch.Size)
			rebuilt = append(rebuilt, ch.Data...)
		}
		if !bytes.Equal(rebuilt, data) {
			t.Fatalf("n=%d: rebuilt data differs", n)
		}
	}
}

// Size bounds: every chunk <= max; every chunk except the last >= min.
func TestCDCSizeBounds(t *testing.T) {
	chunks := collect(t, newCDC(randomData(7, 8<<20)))
	for i, ch := range chunks {
		if ch.Size > cMax {
			t.Errorf("chunk %d: size %d > max", i, ch.Size)
		}
		if i < len(chunks)-1 && ch.Size < cMin {
			t.Errorf("chunk %d: size %d < min", i, ch.Size)
		}
	}
}

// Determinism: same input gives the same boundaries and hashes.
func TestCDCDeterministic(t *testing.T) {
	data := randomData(9, 4<<20)
	a := collect(t, newCDC(data))
	b := collect(t, newCDC(data))
	if len(a) != len(b) {
		t.Fatalf("chunk count differs: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i].Hash != b[i].Hash {
			t.Fatalf("chunk %d differs between runs", i)
		}
	}
}

// The average chunk size should be in a sane range around cAvg.
func TestCDCAverageSize(t *testing.T) {
	data := randomData(11, 16<<20)
	chunks := collect(t, newCDC(data))
	avg := len(data) / len(chunks)
	t.Logf("chunks=%d, average size=%d bytes (target %d)", len(chunks), avg, cAvg)
	if avg < cAvg/2 || avg > cAvg*2 {
		t.Errorf("average %d outside [%d, %d]", avg, cAvg/2, cAvg*2)
	}
}

// The payoff: inserting one byte at the start keeps almost all chunks.
func TestCDCShiftExperiment(t *testing.T) {
	orig := randomData(42, 10<<20)
	shifted := append([]byte{0xAB}, orig...)

	hashes := func(data []byte) map[[32]byte]bool {
		set := make(map[[32]byte]bool)
		for _, ch := range collect(t, newCDC(data)) {
			set[ch.Hash] = true
		}
		return set
	}
	a, b := hashes(orig), hashes(shifted)
	shared := 0
	for h := range a {
		if b[h] {
			shared++
		}
	}
	pct := 100 * float64(shared) / float64(len(a))
	t.Logf("original: %d chunks, shared after 1-byte insert: %d (%.2f%%)", len(a), shared, pct)
	if pct < 90 {
		t.Errorf("expected >=90%% shared chunks, got %.2f%%", pct)
	}
}

func BenchmarkCDC(b *testing.B) {
	data := randomData(1, 64<<20)
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := newCDC(data)
		for {
			if _, err := c.Next(); err == io.EOF {
				break
			} else if err != nil {
				b.Fatal(err)
			}
		}
	}
}
