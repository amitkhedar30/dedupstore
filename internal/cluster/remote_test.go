package cluster

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/nodeserver"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// grpcNode is a real gRPC chunk node listening on a random localhost port.
type grpcNode struct {
	srv  *grpc.Server
	addr string
	dir  string
}

func startGRPCNode(t *testing.T) *grpcNode {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "chunks")
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := nodeserver.New(s)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return &grpcNode{srv: srv, addr: lis.Addr().String(), dir: dir}
}

func dial(t *testing.T, id, addr string) *RemoteNode {
	t.Helper()
	n, err := NewRemoteNode(id, addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

func toChunks(blobs [][]byte) []Chunk {
	out := make([]Chunk, len(blobs))
	for i, d := range blobs {
		out[i] = Chunk{Hash: sha256.Sum256(d), Data: d}
	}
	return out
}

func TestRemoteNodeRoundTrip(t *testing.T) {
	gn := startGRPCNode(t)
	n := dial(t, "r0", gn.addr)

	blobs := makeBlobs(20, 5, 4096)
	chunks := toChunks(blobs)
	if err := n.PutBatch(chunks); err != nil {
		t.Fatal(err)
	}
	for i, c := range chunks {
		if ok, err := n.Has(c.Hash); err != nil || !ok {
			t.Fatalf("Has %d: ok=%v err=%v", i, ok, err)
		}
		got, err := n.Get(c.Hash)
		if err != nil || !bytes.Equal(got, blobs[i]) {
			t.Fatalf("Get %d failed: %v", i, err)
		}
	}
	var unknown store.Hash
	if ok, err := n.Has(unknown); err != nil || ok {
		t.Fatalf("Has(unknown): ok=%v err=%v, want false, nil", ok, err)
	}
}

func TestRemoteNodeErrorsKeepTheirMeaning(t *testing.T) {
	gn := startGRPCNode(t)
	n := dial(t, "r0", gn.addr)

	var missing store.Hash
	if _, err := n.Get(missing); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}

	data := randBytes(30, 4096)
	h := sha256.Sum256(data)
	if err := n.PutBatch([]Chunk{{Hash: h, Data: data}}); err != nil {
		t.Fatal(err)
	}
	name := hex.EncodeToString(h[:])
	p := filepath.Join(gn.dir, name[:2], name[2:])
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	raw[7] ^= 0xFF
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Get(h); !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

func TestRemoteNodeRejectsBadChunk(t *testing.T) {
	gn := startGRPCNode(t)
	n := dial(t, "r0", gn.addr)

	data := randBytes(31, 1000)
	var wrong store.Hash
	if err := n.PutBatch([]Chunk{{Hash: wrong, Data: data}}); err == nil {
		t.Fatal("expected an error for data that does not match its hash")
	}
	if ok, _ := n.Has(wrong); ok {
		t.Fatal("a rejected chunk was stored")
	}
}

// 24 MiB must be split across several RPCs and still arrive intact.
func TestRemoteNodeLargeBatch(t *testing.T) {
	gn := startGRPCNode(t)
	n := dial(t, "r0", gn.addr)

	const count, size = 3000, 8192
	chunks := toChunks(makeBlobs(40, count, size))
	if err := n.PutBatch(chunks); err != nil {
		t.Fatal(err)
	}
	for i, c := range chunks {
		ok, err := n.Has(c.Hash)
		if err != nil || !ok {
			t.Fatalf("chunk %d missing after PutBatch: ok=%v err=%v", i, ok, err)
		}
	}
	for _, i := range []int{0, 1, count / 2, count - 1} {
		got, err := n.Get(chunks[i].Hash)
		if err != nil || !bytes.Equal(got, chunks[i].Data) {
			t.Fatalf("Get %d failed: %v", i, err)
		}
	}
}

func TestRemoteNodeDownFailsFast(t *testing.T) {
	gn := startGRPCNode(t)
	n := dial(t, "r0", gn.addr)

	var h store.Hash
	if _, err := n.Has(h); err != nil {
		t.Fatalf("node should be up: %v", err)
	}
	gn.srv.Stop()
	start := time.Now()
	if _, err := n.Has(h); err == nil {
		t.Fatal("expected an error from a stopped node")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("a call to a dead node took %v, want a quick failure", d)
	}
}

func writeFiles(t *testing.T, root string, files map[string][]byte) {
	t.Helper()
	for rel, data := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// Full backup tool over five real gRPC nodes: restore still works after two
// nodes are stopped.
func TestBackupRestoreOverGRPC(t *testing.T) {
	var gns []*grpcNode
	var nodes []Node
	for i := 0; i < 5; i++ {
		gn := startGRPCNode(t)
		gns = append(gns, gn)
		nodes = append(nodes, dial(t, fmt.Sprintf("node%d", i), gn.addr))
	}
	cl, err := New(nodes, 3, 2)
	if err != nil {
		t.Fatal(err)
	}

	src := t.TempDir()
	want := map[string][]byte{
		"a.bin":     randBytes(1, 700<<10),
		"d/b.bin":   randBytes(2, 1<<20),
		"d/e/c.bin": randBytes(3, 300<<10),
		"empty":     {},
	}
	writeFiles(t, src, want)

	repo, err := backup.OpenRepoWithChunks(filepath.Join(t.TempDir(), "meta"), cl)
	if err != nil {
		t.Fatal(err)
	}
	id, st, err := repo.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	if st.NewChunks == 0 {
		t.Fatal("first backup wrote no chunks")
	}
	_, st2, err := repo.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	if st2.NewChunks != 0 {
		t.Fatalf("second backup wrote %d new chunks, want 0", st2.NewChunks)
	}

	gns[0].srv.Stop()
	gns[3].srv.Stop()
	dst := filepath.Join(t.TempDir(), "out")
	if err := repo.Restore(id, dst); err != nil {
		t.Fatalf("restore with two nodes down: %v", err)
	}
	for rel, data := range want {
		got, err := os.ReadFile(filepath.Join(dst, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("%s differs after restore", rel)
		}
	}
}
