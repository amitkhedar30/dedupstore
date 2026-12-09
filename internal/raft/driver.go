package raft

// Storage makes a Ready durable. Save must persist rd.HardState (if any), then
// the truncation (if any), then rd.Entries, and call done once all of it is
// durable. done may be called before Save returns or later. The driver keeps at
// most one write in flight, so writes complete in the order they were started.
type Storage interface {
	Save(rd Ready, done func())
}

// Transport sends a message to rd.To. Delivery is not guaranteed.
type Transport interface {
	Send(m Message)
}

// Applier receives committed entries, in log order, each exactly once.
type Applier interface {
	Apply(e Entry)
}

// DriverFaults are deliberate driver bugs, for the simulator only.
type DriverFaults struct {
	// SendBeforePersist sends a Ready's messages when the Ready is cut, instead
	// of when its write is durable. A node then answers for state that a crash
	// can still take back.
	SendBeforePersist bool
}

// Driver runs a Node: it persists each Ready, then tells the node, then sends
// its messages, then applies its committed entries. The simulator and a real
// node run this same code.
//
// A Driver is not safe for concurrent use. Tick, Step, Propose and every done
// callback must run one at a time, for example on one event loop. Ticks and
// messages keep flowing into the node while a write is in flight.
type Driver struct {
	node   *Node
	st     Storage
	tr     Transport
	ap     Applier
	faults DriverFaults

	inflight bool // a Save has been started and its done has not run
	pumping  bool // pump is running further up the stack
}

// NewDriver returns a driver for n.
func NewDriver(n *Node, st Storage, tr Transport, ap Applier, f DriverFaults) *Driver {
	return &Driver{node: n, st: st, tr: tr, ap: ap, faults: f}
}

// Node returns the node, for reading its state.
func (d *Driver) Node() *Node { return d.node }

// Busy reports whether a write is in flight.
func (d *Driver) Busy() bool { return d.inflight }

// Tick advances the node's clock by one tick.
func (d *Driver) Tick() {
	d.node.Tick()
	d.pump()
}

// Step hands a received message to the node.
func (d *Driver) Step(m Message) {
	d.node.Step(m)
	d.pump()
}

// Propose asks the node to append a command. See Node.Propose.
func (d *Driver) Propose(data []byte) (index, term uint64, ok bool) {
	index, term, ok = d.node.Propose(data)
	d.pump()
	return index, term, ok
}

func needsPersist(rd Ready) bool {
	return rd.HardState != nil || rd.TruncateFrom != 0 || len(rd.Entries) > 0
}

// pump carries out everything the node has asked for. While a write is in
// flight it cuts nothing new: a later Ready could carry a message that depends
// on state the disk does not hold yet.
func (d *Driver) pump() {
	if d.pumping {
		return // the loop further up the stack picks up the new work
	}
	d.pumping = true
	defer func() { d.pumping = false }()

	for !d.inflight && d.node.HasReady() {
		rd := d.node.Ready()
		if !needsPersist(rd) {
			d.finish(rd, false)
			continue
		}
		sent := false
		if d.faults.SendBeforePersist {
			d.send(rd.Messages)
			sent = true
		}
		d.inflight = true
		called := false
		d.st.Save(rd, func() {
			if called {
				return // a duplicate completion changes nothing
			}
			called = true
			d.inflight = false
			d.finish(rd, sent)
			d.pump()
		})
	}
}

// finish runs after rd is durable: tell the node, send, apply.
func (d *Driver) finish(rd Ready, alreadySent bool) {
	d.node.Advance(rd)
	if !alreadySent {
		d.send(rd.Messages)
	}
	for _, e := range rd.Committed {
		d.ap.Apply(e)
	}
}

func (d *Driver) send(msgs []Message) {
	for _, m := range msgs {
		d.tr.Send(m)
	}
}
