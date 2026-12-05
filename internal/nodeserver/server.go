// Package nodeserver serves one local chunk store over gRPC.
package nodeserver

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/amitkhedar30/dedupstore/internal/nodeproto"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// MaxMsgBytes is the largest gRPC message a node accepts or sends.
// Clients must keep every request below it.
const MaxMsgBytes = 16 << 20

type server struct {
	pb.UnimplementedChunkNodeServer
	s *store.Store
}

// New returns a gRPC server that serves s. The caller runs Serve on it.
func New(s *store.Store) *grpc.Server {
	g := grpc.NewServer(grpc.MaxRecvMsgSize(MaxMsgBytes), grpc.MaxSendMsgSize(MaxMsgBytes))
	pb.RegisterChunkNodeServer(g, &server{s: s})
	return g
}

func toHash(b []byte) (store.Hash, error) {
	var h store.Hash
	if len(b) != len(h) {
		return h, status.Errorf(codes.InvalidArgument, "hash must be %d bytes, got %d", len(h), len(b))
	}
	copy(h[:], b)
	return h, nil
}

func (sv *server) Has(ctx context.Context, req *pb.HasRequest) (*pb.HasResponse, error) {
	resp := &pb.HasResponse{Present: make([]bool, len(req.Hashes))}
	for i, hb := range req.Hashes {
		h, err := toHash(hb)
		if err != nil {
			return nil, err
		}
		ok, err := sv.s.Has(h)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		resp.Present[i] = ok
	}
	return resp, nil
}

// PutBatch stores every chunk with one group commit. It returns only after
// all chunks are durable. Each chunk's data is checked against its hash.
func (sv *server) PutBatch(ctx context.Context, req *pb.PutBatchRequest) (*pb.PutBatchResponse, error) {
	b := sv.s.NewBatch()
	defer b.Abort() // removes leftover temp files on error; no-op after Commit
	var written uint32
	for _, c := range req.Chunks {
		h, err := toHash(c.Hash)
		if err != nil {
			return nil, err
		}
		created, err := b.Put(h, c.Data)
		if errors.Is(err, store.ErrHashMismatch) {
			return nil, status.Error(codes.InvalidArgument, "chunk data does not match its hash")
		}
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if created {
			written++
		}
	}
	if err := b.Commit(); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &pb.PutBatchResponse{Written: written}, nil
}

func (sv *server) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	h, err := toHash(req.Hash)
	if err != nil {
		return nil, err
	}
	data, err := sv.s.Get(h) // verifies the stored data against its hash
	switch {
	case errors.Is(err, store.ErrNotFound):
		return nil, status.Error(codes.NotFound, "chunk not found")
	case errors.Is(err, store.ErrCorrupt):
		return nil, status.Error(codes.DataLoss, "stored chunk is corrupt")
	case err != nil:
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &pb.GetResponse{Data: data}, nil
}

func toPBStatus(s store.Status) pb.ChunkStatus {
	switch s {
	case store.StatusOK:
		return pb.ChunkStatus_CHUNK_STATUS_OK
	case store.StatusMissing:
		return pb.ChunkStatus_CHUNK_STATUS_MISSING
	default:
		return pb.ChunkStatus_CHUNK_STATUS_CORRUPT
	}
}

// Verify re-reads and re-hashes each chunk on this node. No chunk data
// crosses the network. With Quarantine set, corrupt files are moved aside.
func (sv *server) Verify(ctx context.Context, req *pb.VerifyRequest) (*pb.VerifyResponse, error) {
	resp := &pb.VerifyResponse{Statuses: make([]pb.ChunkStatus, len(req.Hashes))}
	for i, hb := range req.Hashes {
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		h, err := toHash(hb)
		if err != nil {
			return nil, err
		}
		st, err := sv.s.Verify(h)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if st == store.StatusCorrupt && req.Quarantine {
			if err := sv.s.Quarantine(h); err != nil {
				return nil, status.Error(codes.Internal, err.Error())
			}
		}
		resp.Statuses[i] = toPBStatus(st)
	}
	return resp, nil
}
