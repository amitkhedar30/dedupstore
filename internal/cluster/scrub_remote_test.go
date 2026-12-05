package cluster

import (
	"fmt"
	"os"
	"testing"
)

// The Verify RPC works end to end: three real gRPC nodes, one lost chunk file
// and one corrupt file, both found and repaired by the scrubber.
func TestScrubOverGRPC(t *testing.T) {
	var gns []*grpcNode
	var nodes []Node
	for i := 0; i < 3; i++ {
		gn := startGRPCNode(t)
		gns = append(gns, gn)
		nodes = append(nodes, dial(t, fmt.Sprintf("node%d", i), gn.addr))
	}
	cl, err := New(nodes, 3, 2)
	if err != nil {
		t.Fatal(err)
	}

	blobs := makeBlobs(60, 100, 4096)
	b := cl.NewBatch()
	defer b.Abort()
	for _, c := range toChunks(blobs) {
		if err := b.Add(c.Hash, c.Data); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	hs := hashesOf(blobs)

	// With 3 nodes and 3 replicas, every node holds every chunk.
	if err := os.Remove(chunkPath(gns[0].dir, hs[0])); err != nil {
		t.Fatal(err)
	}
	corruptFile(t, chunkPath(gns[1].dir, hs[1]))

	rep := cl.Scrub(hs, ScrubOptions{})
	if rep.MissingCopies != 1 || rep.CorruptCopies != 1 || rep.Degraded != 2 || rep.Healthy != 98 || !rep.Problems() {
		t.Fatalf("dry run report: %+v", rep)
	}
	rep = cl.Scrub(hs, ScrubOptions{Repair: true})
	if rep.RepairedCopies != 2 {
		t.Fatalf("repair report: %+v", rep)
	}
	rep = cl.Scrub(hs, ScrubOptions{})
	if rep.Healthy != 100 || rep.Problems() {
		t.Fatalf("scrub after repair: %+v", rep)
	}
	if _, err := os.Stat(chunkPath(gns[0].dir, hs[0])); err != nil {
		t.Fatalf("the lost chunk was not restored: %v", err)
	}
}
