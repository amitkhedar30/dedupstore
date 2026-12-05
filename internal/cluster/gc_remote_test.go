package cluster

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

// Touch, List and DeleteOld work across real gRPC nodes: Has is read-only,
// HasBatch refreshes the chunk's modification time, and a refreshed copy is
// kept while its old siblings are deleted.
func TestGCAndTouchOverGRPC(t *testing.T) {
	var gns []*grpcNode
	var nodes []Node
	var dirs []string
	for i := 0; i < 3; i++ {
		gn := startGRPCNode(t)
		gns = append(gns, gn)
		dirs = append(dirs, gn.dir)
		nodes = append(nodes, dial(t, fmt.Sprintf("node%d", i), gn.addr))
	}
	cl, err := New(nodes, 3, 2)
	if err != nil {
		t.Fatal(err)
	}

	blobs := makeBlobs(95, 50, 4096)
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
	backdateChunks(t, dirs, hs, 2*time.Hour)

	mtime := func(h store.Hash) time.Time {
		fi, err := os.Stat(chunkPath(gns[0].dir, h))
		if err != nil {
			t.Fatal(err)
		}
		return fi.ModTime()
	}

	// Has is read-only.
	before := mtime(hs[31])
	if ok, err := nodes[0].Has(hs[31]); err != nil || !ok {
		t.Fatalf("Has: ok=%v err=%v", ok, err)
	}
	if !mtime(hs[31]).Equal(before) {
		t.Fatal("Has must not change the modification time")
	}
	// HasBatch refreshes it.
	if got, err := nodes[0].HasBatch([]store.Hash{hs[30]}); err != nil || len(got) != 1 || !got[0] {
		t.Fatalf("HasBatch: %v err=%v", got, err)
	}
	if age := time.Since(mtime(hs[30])); age > time.Minute {
		t.Fatalf("HasBatch should refresh the modification time, but the chunk is %v old", age)
	}

	live := hs[:25]
	rep, err := cl.GC(func() ([]store.Hash, error) { return live, nil }, GCOptions{Grace: time.Hour, Delete: true})
	if err != nil {
		t.Fatal(err)
	}
	// 25 garbage chunks x 3 copies = 75; the one touched copy is kept.
	if rep.LiveChunks != 25 || rep.Scanned != 150 || rep.Garbage != 75 ||
		rep.Deleted != 74 || rep.TooYoung != 1 || rep.FreedBytes != 74*4096 || rep.Problems() {
		t.Fatalf("report: %+v", rep)
	}

	for idx := 0; idx < 50; idx++ {
		for i, n := range nodes {
			ok, err := n.Has(hs[idx])
			if err != nil {
				t.Fatal(err)
			}
			want := idx < 25 || (idx == 30 && i == 0)
			if ok != want {
				t.Fatalf("chunk %d on node%d: present=%v, want %v", idx, i, ok, want)
			}
		}
	}
}
