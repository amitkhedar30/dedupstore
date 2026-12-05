package cluster

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

// Verify on the test wrapper honours the "node is down" switch.
func (f *flaky) Verify(hs []store.Hash, quarantine bool) ([]store.Status, error) {
	if f.isDown() {
		return nil, errDown
	}
	return f.Node.Verify(hs, quarantine)
}

func hashesOf(blobs [][]byte) []store.Hash {
	out := make([]store.Hash, len(blobs))
	for i, d := range blobs {
		out[i] = sha256.Sum256(d)
	}
	return out
}

func chunkPath(dir string, h store.Hash) string {
	name := hex.EncodeToString(h[:])
	return filepath.Join(dir, name[:2], name[2:])
}

func corruptFile(t *testing.T, p string) {
	t.Helper()
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	raw[10] ^= 0xFF
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestScrubHealthy(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(50, 200, 4096)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	rep := tc.cl.Scrub(hashesOf(blobs), ScrubOptions{})
	if rep.Chunks != 200 || rep.Healthy != 200 || rep.Problems() {
		t.Fatalf("report: %+v", rep)
	}
}

// A node loses its whole disk: a dry run reports it without changing anything,
// and a repair rebuilds every copy from the other replicas.
func TestScrubRepairsLostNode(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(51, 300, 4096)
	hs := hashesOf(blobs)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}

	held := 0
	for _, h := range hs {
		if ok, _ := tc.stores[1].Has(h); ok {
			held++
		}
	}
	if held == 0 {
		t.Fatal("node1 held no chunks")
	}
	if err := os.RemoveAll(tc.dirOf["node1"]); err != nil {
		t.Fatal(err)
	}

	rep := tc.cl.Scrub(hs, ScrubOptions{})
	if rep.MissingCopies != held || rep.Degraded != held || rep.Healthy != len(hs)-held ||
		rep.RepairedCopies != 0 || !rep.Problems() {
		t.Fatalf("dry run report: %+v (node1 held %d)", rep, held)
	}
	for _, h := range hs {
		if ok, _ := tc.stores[1].Has(h); ok {
			t.Fatal("a dry run must not change anything")
		}
	}

	rep = tc.cl.Scrub(hs, ScrubOptions{Repair: true})
	if rep.RepairedCopies != held {
		t.Fatalf("repair report: %+v, want %d repaired", rep, held)
	}
	for i, h := range hs {
		if c := copies(tc, h); c != 3 {
			t.Fatalf("chunk %d has %d copies after repair, want 3", i, c)
		}
	}

	rep = tc.cl.Scrub(hs, ScrubOptions{})
	if rep.Healthy != len(hs) || rep.Problems() {
		t.Fatalf("scrub after repair: %+v", rep)
	}
	for i, d := range blobs {
		got, err := tc.cl.Get(hs[i])
		if err != nil || !bytes.Equal(got, d) {
			t.Fatalf("chunk %d unreadable after repair: %v", i, err)
		}
	}
}

func TestScrubQuarantinesAndRepairsCorruptCopy(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	data := randBytes(52, 4096)
	h := sha256.Sum256(data)
	hs := []store.Hash{h}
	if _, err := putAll(tc.cl, [][]byte{data}); err != nil {
		t.Fatal(err)
	}

	victim := place(tc.cl.nodes, h, 3)[0]
	p := chunkPath(tc.dirOf[victim.ID()], h)
	corruptFile(t, p)

	rep := tc.cl.Scrub(hs, ScrubOptions{})
	if rep.CorruptCopies != 1 || rep.Degraded != 1 || rep.RepairedCopies != 0 || !rep.Problems() {
		t.Fatalf("dry run report: %+v", rep)
	}
	if _, err := os.Stat(p + ".corrupt"); err == nil {
		t.Fatal("a dry run must not quarantine anything")
	}

	rep = tc.cl.Scrub(hs, ScrubOptions{Repair: true})
	if rep.RepairedCopies != 1 {
		t.Fatalf("repair report: %+v", rep)
	}
	if _, err := os.Stat(p + ".corrupt"); err != nil {
		t.Fatalf("the corrupt copy was not preserved: %v", err)
	}
	if c := copies(tc, h); c != 3 {
		t.Fatalf("chunk has %d copies after repair, want 3", c)
	}
	got, err := tc.cl.Get(h)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Get after repair failed: %v", err)
	}
	rep = tc.cl.Scrub(hs, ScrubOptions{})
	if rep.Healthy != 1 || rep.Problems() {
		t.Fatalf("scrub after repair: %+v", rep)
	}
}

// If every replica is corrupt there is nothing to repair from.
func TestScrubReportsLostChunk(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	data := randBytes(53, 4096)
	h := sha256.Sum256(data)
	hs := []store.Hash{h}
	if _, err := putAll(tc.cl, [][]byte{data}); err != nil {
		t.Fatal(err)
	}
	for _, n := range place(tc.cl.nodes, h, 3) {
		corruptFile(t, chunkPath(tc.dirOf[n.ID()], h))
	}

	rep := tc.cl.Scrub(hs, ScrubOptions{})
	if rep.Lost != 1 || rep.CorruptCopies != 3 || !rep.Problems() {
		t.Fatalf("report: %+v", rep)
	}
	rep = tc.cl.Scrub(hs, ScrubOptions{Repair: true})
	if rep.Lost != 1 || rep.RepairedCopies != 0 || !rep.Problems() {
		t.Fatalf("repair report: %+v", rep)
	}
}

// A node that cannot be reached is reported, not repaired and not ignored.
func TestScrubWithNodeDown(t *testing.T) {
	tc := newTestCluster(t, 5, 3, 2)
	blobs := makeBlobs(54, 300, 4096)
	hs := hashesOf(blobs)
	if _, err := putAll(tc.cl, blobs); err != nil {
		t.Fatal(err)
	}
	onNode0 := 0
	for _, h := range hs {
		if ok, _ := tc.stores[0].Has(h); ok {
			onNode0++
		}
	}
	tc.flaky[0].setDown(true)

	rep := tc.cl.Scrub(hs, ScrubOptions{Repair: true})
	if rep.UnreachableCopies != onNode0 || rep.Degraded != onNode0 || rep.Healthy != len(hs)-onNode0 ||
		rep.Lost != 0 || rep.Unverified != 0 || rep.RepairedCopies != 0 || !rep.Problems() {
		t.Fatalf("report: %+v (node0 held %d)", rep, onNode0)
	}

	if rep.NodeErrors["node0"] == nil || len(rep.NodeErrors) != 1 {
		t.Fatalf("NodeErrors = %v, want exactly node0", rep.NodeErrors)
	}
}
