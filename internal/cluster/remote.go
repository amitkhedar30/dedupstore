package cluster

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/amitkhedar30/dedupstore/internal/nodeproto"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

const (
	maxMsgBytes     = 16 << 20 // must match nodeserver.MaxMsgBytes
	maxRPCPayload   = 8 << 20  // chunk bytes sent per PutBatch call
	hasTimeout      = 5 * time.Second
	getTimeout      = 10 * time.Second
	putTimeout      = 60 * time.Second
	maxHashesPerRPC = 16384 // hashes per Has call (about 512 KiB)
)

// RemoteNode is a Node served by a "dedup node" process over gRPC.
type RemoteNode struct {
	id   string
	conn *grpc.ClientConn
	cl   pb.ChunkNodeClient
}

var _ Node = (*RemoteNode)(nil)

// NewRemoteNode prepares a client for the node at addr. It connects lazily,
// so it succeeds even if the node is down; calls then fail until it is up.
func NewRemoteNode(id, addr string) (*RemoteNode, error) {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxMsgBytes),
			grpc.MaxCallSendMsgSize(maxMsgBytes)))
	if err != nil {
		return nil, fmt.Errorf("node %s: %w", id, err)
	}
	return &RemoteNode{id: id, conn: conn, cl: pb.NewChunkNodeClient(conn)}, nil
}

func (n *RemoteNode) ID() string   { return n.id }
func (n *RemoteNode) Close() error { return n.conn.Close() }

// mapErr turns gRPC status codes back into the store's sentinel errors.
func (n *RemoteNode) mapErr(err error) error {
	switch status.Code(err) {
	case codes.NotFound:
		return fmt.Errorf("node %s: %w", n.id, store.ErrNotFound)
	case codes.DataLoss:
		return fmt.Errorf("node %s: %w", n.id, store.ErrCorrupt)
	default:
		return fmt.Errorf("node %s: %w", n.id, err)
	}
}

// HasBatch asks the node about many hashes, one round trip per 16,384.
func (n *RemoteNode) HasBatch(hashes []store.Hash) ([]bool, error) {
	out := make([]bool, 0, len(hashes))
	for start := 0; start < len(hashes); start += maxHashesPerRPC {
		end := min(start+maxHashesPerRPC, len(hashes))
		req := &pb.HasRequest{Hashes: make([][]byte, 0, end-start)}
		for i := start; i < end; i++ {
			h := hashes[i]
			req.Hashes = append(req.Hashes, h[:])
		}
		ctx, cancel := context.WithTimeout(context.Background(), hasTimeout)
		resp, err := n.cl.Has(ctx, req)
		cancel()
		if err != nil {
			return nil, n.mapErr(err)
		}
		if len(resp.Present) != end-start {
			return nil, fmt.Errorf("node %s: Has returned %d answers for %d hashes", n.id, len(resp.Present), end-start)
		}
		out = append(out, resp.Present...)
	}
	return out, nil
}

func (n *RemoteNode) Has(h store.Hash) (bool, error) {
	got, err := n.HasBatch([]store.Hash{h})
	if err != nil {
		return false, err
	}
	return got[0], nil
}

// PutBatch sends the chunks in several calls of at most maxRPCPayload bytes.
// When it returns nil, every chunk is durable on the node.
func (n *RemoteNode) PutBatch(chunks []Chunk) error {
	req := &pb.PutBatchRequest{}
	size := 0
	flush := func() error {
		if len(req.Chunks) == 0 {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), putTimeout)
		defer cancel()
		_, err := n.cl.PutBatch(ctx, req)
		req = &pb.PutBatchRequest{}
		size = 0
		if err != nil {
			return n.mapErr(err)
		}
		return nil
	}
	for _, c := range chunks {
		h := c.Hash
		req.Chunks = append(req.Chunks, &pb.Chunk{Hash: h[:], Data: c.Data})
		size += len(c.Data)
		if size >= maxRPCPayload {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

// Get returns the chunk, verifying its hash again on this side of the network.
func (n *RemoteNode) Get(h store.Hash) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), getTimeout)
	defer cancel()
	resp, err := n.cl.Get(ctx, &pb.GetRequest{Hash: h[:]})
	if err != nil {
		return nil, n.mapErr(err)
	}
	if sha256.Sum256(resp.Data) != h {
		return nil, fmt.Errorf("node %s: %w", n.id, store.ErrCorrupt)
	}
	return resp.Data, nil
}

// DialNodes connects to every node in spec, which looks like
// "node0=127.0.0.1:7001,node1=127.0.0.1:7002". The returned function closes
// all connections. Node IDs feed the placement hash, so keep them stable.
func DialNodes(spec string) ([]Node, func(), error) {
	var nodes []Node
	var remotes []*RemoteNode
	closeAll := func() {
		for _, r := range remotes {
			_ = r.Close()
		}
	}
	for _, part := range strings.Split(spec, ",") {
		id, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || id == "" || addr == "" {
			closeAll()
			return nil, nil, fmt.Errorf("bad node %q, want id=host:port", part)
		}
		r, err := NewRemoteNode(id, addr)
		if err != nil {
			closeAll()
			return nil, nil, err
		}
		remotes = append(remotes, r)
		nodes = append(nodes, r)
	}
	return nodes, closeAll, nil
}

const (
	maxVerifyPerRPC = 4096 // hashes per Verify call
	verifyTimeout   = 2 * time.Minute
)

// Verify asks the node to re-read and re-hash chunks locally.
func (n *RemoteNode) Verify(hashes []store.Hash, quarantine bool) ([]store.Status, error) {
	out := make([]store.Status, 0, len(hashes))
	for start := 0; start < len(hashes); start += maxVerifyPerRPC {
		end := min(start+maxVerifyPerRPC, len(hashes))
		req := &pb.VerifyRequest{Quarantine: quarantine, Hashes: make([][]byte, 0, end-start)}
		for i := start; i < end; i++ {
			h := hashes[i]
			req.Hashes = append(req.Hashes, h[:])
		}
		ctx, cancel := context.WithTimeout(context.Background(), verifyTimeout)
		resp, err := n.cl.Verify(ctx, req)
		cancel()
		if err != nil {
			return nil, n.mapErr(err)
		}
		if len(resp.Statuses) != end-start {
			return nil, fmt.Errorf("node %s: Verify returned %d answers for %d hashes", n.id, len(resp.Statuses), end-start)
		}
		for _, s := range resp.Statuses {
			switch s {
			case pb.ChunkStatus_CHUNK_STATUS_OK:
				out = append(out, store.StatusOK)
			case pb.ChunkStatus_CHUNK_STATUS_MISSING:
				out = append(out, store.StatusMissing)
			case pb.ChunkStatus_CHUNK_STATUS_CORRUPT:
				out = append(out, store.StatusCorrupt)
			default:
				return nil, fmt.Errorf("node %s: unknown chunk status %v", n.id, s)
			}
		}
	}
	return out, nil
}
