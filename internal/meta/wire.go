package meta

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"

	"github.com/amitkhedar30/dedupstore/internal/catalog"
	"github.com/amitkhedar30/dedupstore/internal/raft"
)

// Frames on the wire: length (u32, big endian) of what follows, one kind byte, then
// a JSON body. A connection carries either Raft messages (one way, from a peer) or one
// client request and its response.
const (
	kindRaft     byte = 1
	kindRequest  byte = 2
	kindResponse byte = 3

	maxFrame = 64 << 20
)

// Request is a client's command.
type Request struct {
	Cmd catalog.Command
}

// Response answers a Request. Exactly one of the three is meaningful: a Result,
// a redirect (this node is not the leader, or lost leadership while the request was
// in flight, so the request may or may not be applied), or an error.
type Response struct {
	Redirect bool
	Lead     int // the leader hint, -1 if unknown
	Result   catalog.Result
	Err      string
}

func writeFrame(w io.Writer, kind byte, body any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	buf := make([]byte, 5+len(b))
	binary.BigEndian.PutUint32(buf, uint32(1+len(b)))
	buf[4] = kind
	copy(buf[5:], b)
	_, err = w.Write(buf) // one write, so frames from one writer never interleave
	return err
}

func readFrame(r io.Reader) (kind byte, body []byte, err error) {
	var hdr [4]byte
	if _, err = io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n < 1 || n > maxFrame {
		return 0, nil, fmt.Errorf("meta: bad frame length %d", n)
	}
	buf := make([]byte, n)
	if _, err = io.ReadFull(r, buf); err != nil {
		return 0, nil, err
	}
	return buf[0], buf[1:], nil
}

func decodeMessage(b []byte) (raft.Message, error) {
	var m raft.Message
	if err := json.Unmarshal(b, &m); err != nil {
		return m, fmt.Errorf("meta: bad raft message: %w", err)
	}
	if m.Type < raft.MsgRequestVote || m.Type > raft.MsgAppendResp {
		return m, fmt.Errorf("meta: unknown message type %d", m.Type)
	}
	return m, nil
}
