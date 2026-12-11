package meta

import (
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/catalog"
)

// Client sends commands to the metadata group. It implements backup.Submitter.
type Client struct {
	Addrs    []string
	Deadline time.Duration // total time for one Submit; default 5s
	Attempt  time.Duration // time for one request to one node; default 1s
	Pause    time.Duration // wait between attempts that found no leader; default 25ms

	mu   sync.Mutex
	hint int // index of the node that answered last
	req  uint64
}

var _ backup.Submitter = (*Client)(nil)

// NewClient returns a client for the nodes at addrs.
func NewClient(addrs []string) *Client { return &Client{Addrs: addrs} }

// Submit sends cmd and returns its answer. A request that was sent may have been
// applied even when Submit returns an error, and a retry may apply it again: the
// answer can be the result of a repeat. If no node answers before the deadline it
// returns backup.ErrNoAnswer.
func (c *Client) Submit(cmd catalog.Command) (catalog.Result, error) {
	dl, attempt, pause := c.Deadline, c.Attempt, c.Pause
	if dl == 0 {
		dl = 5 * time.Second
	}
	if attempt == 0 {
		attempt = time.Second
	}
	if pause == 0 {
		pause = 25 * time.Millisecond
	}
	c.mu.Lock()
	c.req++
	cmd.Req = c.req
	target := c.hint
	c.mu.Unlock()

	end := time.Now().Add(dl)
	tried := 0
	for time.Now().Before(end) {
		resp, err := c.once(c.Addrs[target%len(c.Addrs)], cmd, minDur(attempt, time.Until(end)))
		switch {
		case err != nil:
			target++ // this node did not answer: try the next
		case resp.Err != "":
			target++
		case resp.Redirect:
			if resp.Lead >= 0 && resp.Lead < len(c.Addrs) && resp.Lead != target%len(c.Addrs) {
				target = resp.Lead
			} else {
				target++
				time.Sleep(pause)
			}
		default:
			c.mu.Lock()
			c.hint = target % len(c.Addrs)
			c.mu.Unlock()
			return resp.Result, nil
		}
		tried++
		if tried%len(c.Addrs) == 0 {
			time.Sleep(pause)
		}
	}
	return catalog.Result{}, fmt.Errorf("%w (%s, %d attempts)", backup.ErrNoAnswer, cmd.Op, tried)
}

func minDur(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func (c *Client) once(addr string, cmd catalog.Command, d time.Duration) (Response, error) {
	if d <= 0 {
		return Response{}, fmt.Errorf("deadline")
	}
	conn, err := net.DialTimeout("tcp", addr, d)
	if err != nil {
		return Response{}, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(d))
	if err := writeFrame(conn, kindRequest, Request{Cmd: cmd}); err != nil {
		return Response{}, err
	}
	kind, body, err := readFrame(conn)
	if err != nil {
		return Response{}, err
	}
	if kind != kindResponse {
		return Response{}, fmt.Errorf("meta: unexpected frame kind %d", kind)
	}
	var r Response
	if err := json.Unmarshal(body, &r); err != nil {
		return Response{}, err
	}
	return r, nil
}
