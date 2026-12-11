// Package meta runs one node of the replicated metadata group for real: a
// raft.Driver on a single event loop, the write-ahead log on a real file, and TCP
// between nodes. The same port serves clients.
package meta

import (
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/catalog"
	"github.com/amitkhedar30/dedupstore/internal/raft"
	"github.com/amitkhedar30/dedupstore/internal/wal"
)

// Faults are deliberate server bugs, for tests only.
type Faults struct {
	// ReplyOnPropose answers a client as soon as the leader appends the command,
	// before it is committed, with what the answer would be if it were.
	ReplyOnPropose bool
	WAL            wal.Faults
}

// Config configures a node.
type Config struct {
	ID    raft.ID
	Peers []string // the address of every node, indexed by ID (including this one)
	Dir   string   // the node's data directory; the log is Dir/raft.wal

	// Listener, if set, is used instead of listening on Peers[ID]. A test passes one
	// to learn a free port first.
	Listener net.Listener

	TickEvery     time.Duration // default 10ms
	ElectionTick  int           // default 15
	HeartbeatTick int           // default 3
	Seed          int64

	// Drop, if set, is asked about every Raft message this node sends and receives;
	// returning true loses it. For tests that need a partition.
	Drop func(from, to raft.ID) bool

	Faults Faults
}

type waiter struct {
	term uint64
	cmd  catalog.Command
	ch   chan Response // buffered, 1
}

// Node is one metadata server.
type Node struct {
	cfg Config
	ln  net.Listener

	inbox   chan func()
	quit    chan struct{}
	stopped chan struct{}
	running atomic.Bool
	closing sync.Once

	connMu sync.Mutex
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup

	// Owned by the event loop.
	drv     *raft.Driver
	mach    *catalog.Machine
	w       *wal.WAL
	file    *wal.OSFile
	waiters map[uint64]*waiter
	peers   []*peer
	applied uint64
}

// Start opens the log, recovers the node and begins serving.
func Start(cfg Config) (*Node, error) {
	if cfg.TickEvery == 0 {
		cfg.TickEvery = 10 * time.Millisecond
	}
	if cfg.ElectionTick == 0 {
		cfg.ElectionTick = 15
	}
	if cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = 3
	}
	if int(cfg.ID) < 0 || int(cfg.ID) >= len(cfg.Peers) {
		return nil, fmt.Errorf("meta: id %d is not in the %d peers", cfg.ID, len(cfg.Peers))
	}
	n := &Node{
		cfg:     cfg,
		inbox:   make(chan func(), 1024),
		quit:    make(chan struct{}),
		stopped: make(chan struct{}),
		conns:   map[net.Conn]struct{}{},
		mach:    catalog.New(catalog.Faults{}),
		waiters: map[uint64]*waiter{},
	}
	// Until the loop runs, a completion is called where it happens (Open waits for
	// the header's fsync); after that it is posted to the loop.
	post := func(f func()) {
		if !n.running.Load() {
			f()
			return
		}
		n.post(f)
	}
	file, err := wal.OpenOSFile(filepath.Join(cfg.Dir, "raft.wal"), post)
	if err != nil {
		return nil, err
	}
	w, hs, log, err := wal.Open(file, cfg.Faults.WAL)
	if err != nil {
		file.Close()
		return nil, err
	}
	n.file, n.w = file, w
	core := raft.New(raft.Config{
		ID: cfg.ID, Nodes: len(cfg.Peers),
		ElectionTick: cfg.ElectionTick, HeartbeatTick: cfg.HeartbeatTick,
		MaxAppendEntries: 64, Seed: cfg.Seed + int64(cfg.ID)*7919,
	}, hs, log)
	n.drv = raft.NewDriver(core, w, (*transport)(n), (*applier)(n), raft.DriverFaults{})

	ln := cfg.Listener
	if ln == nil {
		if ln, err = net.Listen("tcp", cfg.Peers[cfg.ID]); err != nil {
			file.Close()
			return nil, err
		}
	}
	n.ln = ln
	for i, addr := range cfg.Peers {
		if raft.ID(i) != cfg.ID {
			n.peers = append(n.peers, newPeer(n, raft.ID(i), addr))
		}
	}
	n.running.Store(true)
	go n.loop()
	n.wg.Add(1)
	go n.accept()
	return n, nil
}

// Addr is the address the node listens on.
func (n *Node) Addr() string { return n.ln.Addr().String() }

// post runs f on the event loop. It gives up if the node is stopping.
func (n *Node) post(f func()) {
	select {
	case n.inbox <- f:
	case <-n.quit:
	}
}

func (n *Node) loop() {
	defer close(n.stopped)
	t := time.NewTicker(n.cfg.TickEvery)
	defer t.Stop()
	for {
		select {
		case f := <-n.inbox:
			f()
		case <-t.C:
			n.drv.Tick()
			n.sweep()
		case <-n.quit:
			return
		}
	}
}

// sweep answers requests that can no longer be answered by this node: it is not the
// leader any more. The command may still commit under the new leader.
func (n *Node) sweep() {
	if n.drv.Node().Role() == raft.Leader || len(n.waiters) == 0 {
		return
	}
	for idx, w := range n.waiters {
		w.ch <- n.redirect()
		delete(n.waiters, idx)
	}
}

func (n *Node) redirect() Response {
	lead := -1
	if l := n.drv.Node().Lead(); l != raft.None {
		lead = int(l)
	}
	return Response{Redirect: true, Lead: lead}
}

// Stop shuts the node down: it stops serving, drops its connections and closes the
// log. Whatever the log has acknowledged is on disk.
func (n *Node) Stop() {
	n.closing.Do(func() {
		close(n.quit)
		n.ln.Close()
		n.connMu.Lock()
		for c := range n.conns {
			c.Close()
		}
		n.connMu.Unlock()
		<-n.stopped
		for _, p := range n.peers {
			p.stop()
		}
		n.wg.Wait()
		n.w.Close()
		for _, w := range n.waiters {
			w.ch <- Response{Err: "node stopped"}
		}
	})
}

// Status is a node's view of itself.
type Status struct {
	Role   raft.Role
	Term   uint64
	Lead   raft.ID
	Commit uint64
}

// Status reads the node's state on its loop.
func (n *Node) Status() (Status, bool) {
	ch := make(chan Status, 1)
	n.post(func() {
		c := n.drv.Node()
		ch <- Status{c.Role(), c.Term(), c.Lead(), c.CommitIndex()}
	})
	select {
	case s := <-ch:
		return s, true
	case <-n.stopped:
		return Status{}, false
	}
}

// StateKey is a canonical string of the replica's catalog state, for comparing replicas.
func (n *Node) StateKey() (string, uint64, bool) {
	type kv struct {
		k string
		a uint64
	}
	ch := make(chan kv, 1)
	n.post(func() { ch <- kv{n.mach.Key(), n.applied} })
	select {
	case r := <-ch:
		return r.k, r.a, true
	case <-n.stopped:
		return "", 0, false
	}
}

// ---- Raft glue ----

type transport Node

func (t *transport) Send(m raft.Message) {
	n := (*Node)(t)
	if n.cfg.Drop != nil && n.cfg.Drop(m.From, m.To) {
		return
	}
	for _, p := range n.peers {
		if p.id == m.To {
			p.send(m)
			return
		}
	}
}

type applier Node

func (a *applier) Apply(e raft.Entry) {
	n := (*Node)(a)
	n.applied = e.Index
	var res catalog.Result
	var cmd catalog.Command
	if e.Type == raft.EntryCommand {
		var err error
		cmd, err = catalog.Decode(e.Data)
		if err != nil {
			// A committed entry that cannot be decoded means the log is damaged or the
			// binary is wrong. Carrying on would make replicas diverge.
			panic(fmt.Sprintf("meta: committed entry %d is not a catalog command: %v", e.Index, err))
		}
		res = n.mach.Apply(cmd)
	}
	w, ok := n.waiters[e.Index]
	if !ok {
		return
	}
	delete(n.waiters, e.Index)
	if w.term != e.Term {
		// The index was taken by another leader's entry: this request was lost.
		w.ch <- n.redirect()
		return
	}
	w.ch <- Response{Result: res}
}

// ---- Clients and peers ----

func (n *Node) accept() {
	defer n.wg.Done()
	for {
		c, err := n.ln.Accept()
		if err != nil {
			return
		}
		n.connMu.Lock()
		select {
		case <-n.quit:
			n.connMu.Unlock()
			c.Close()
			return
		default:
		}
		n.conns[c] = struct{}{}
		n.connMu.Unlock()
		n.wg.Add(1)
		go n.serve(c)
	}
}

func (n *Node) serve(c net.Conn) {
	defer n.wg.Done()
	defer func() {
		n.connMu.Lock()
		delete(n.conns, c)
		n.connMu.Unlock()
		c.Close()
	}()
	for {
		kind, body, err := readFrame(c)
		if err != nil {
			return
		}
		switch kind {
		case kindRaft:
			m, err := decodeMessage(body)
			if err != nil {
				return
			}
			if n.cfg.Drop != nil && n.cfg.Drop(m.From, m.To) {
				continue
			}
			n.post(func() { n.drv.Step(m) })
		case kindRequest:
			var rq Request
			if err := json.Unmarshal(body, &rq); err != nil {
				return
			}
			resp := n.handle(rq.Cmd)
			if writeFrame(c, kindResponse, resp) != nil {
				return
			}
			return // one request per connection
		default:
			return
		}
	}
}

// handle proposes a client's command and waits for its answer.
func (n *Node) handle(cmd catalog.Command) Response {
	ch := make(chan Response, 1)
	n.post(func() {
		if n.drv.Node().Role() != raft.Leader {
			ch <- n.redirect()
			return
		}
		idx, term, ok := n.drv.Propose(cmd.Encode())
		if !ok {
			ch <- n.redirect()
			return
		}
		if n.cfg.Faults.ReplyOnPropose {
			res := n.mach.Clone().Apply(cmd)
			ch <- Response{Result: res}
			return
		}
		n.waiters[idx] = &waiter{term: term, cmd: cmd, ch: ch}
	})
	select {
	case r := <-ch:
		return r
	case <-n.stopped:
		return Response{Err: "node stopped"}
	}
}

// A peer is the outgoing side of the link to one other node: a queue and a goroutine
// that dials, writes, and on any error drops the connection and the queued messages.
// Raft does not need delivery.
type peer struct {
	n    *Node
	id   raft.ID
	addr string
	q    chan raft.Message
	quit chan struct{}
	done chan struct{}
}

func newPeer(n *Node, id raft.ID, addr string) *peer {
	p := &peer{n: n, id: id, addr: addr, q: make(chan raft.Message, 512), quit: make(chan struct{}), done: make(chan struct{})}
	go p.run()
	return p
}

func (p *peer) send(m raft.Message) {
	select {
	case p.q <- m:
	default: // the queue is full: drop, like a lossy network
	}
}

func (p *peer) stop() { close(p.quit); <-p.done }

func (p *peer) run() {
	defer close(p.done)
	var c net.Conn
	closeConn := func() {
		if c != nil {
			c.Close()
			c = nil
		}
	}
	defer closeConn()
	for {
		select {
		case <-p.quit:
			return
		case m := <-p.q:
			if c == nil {
				var err error
				c, err = net.DialTimeout("tcp", p.addr, 200*time.Millisecond)
				if err != nil {
					c = nil
					// drain what is queued and back off, so a down peer costs little
					for len(p.q) > 0 {
						<-p.q
					}
					select {
					case <-p.quit:
						return
					case <-time.After(50 * time.Millisecond):
					}
					continue
				}
			}
			c.SetWriteDeadline(time.Now().Add(time.Second))
			if err := writeFrame(c, kindRaft, m); err != nil {
				closeConn()
			}
		}
	}
}
