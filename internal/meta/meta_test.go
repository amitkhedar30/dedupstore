package meta

import (
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/backup/catalogtest"
	"github.com/amitkhedar30/dedupstore/internal/catalog"
	"github.com/amitkhedar30/dedupstore/internal/raft"
)

type cluster struct {
	t      *testing.T
	addrs  []string
	dirs   []string
	nodes  []*Node
	faults Faults

	mu       sync.Mutex
	isolated map[raft.ID]bool
}

func newCluster(t *testing.T, size int, faults Faults) *cluster {
	t.Helper()
	c := &cluster{t: t, faults: faults, nodes: make([]*Node, size), isolated: map[raft.ID]bool{}}
	var lns []net.Listener
	for i := 0; i < size; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns = append(lns, ln)
		c.addrs = append(c.addrs, ln.Addr().String())
		c.dirs = append(c.dirs, t.TempDir())
	}
	for _, ln := range lns {
		ln.Close()
	}
	for i := 0; i < size; i++ {
		c.start(i)
	}
	t.Cleanup(func() {
		for i := range c.nodes {
			c.stop(i)
		}
	})
	return c
}

func (c *cluster) drop(from, to raft.ID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.isolated[from] || c.isolated[to]
}

func (c *cluster) isolate(id raft.ID, on bool) {
	c.mu.Lock()
	c.isolated[id] = on
	c.mu.Unlock()
}

func (c *cluster) start(i int) {
	c.t.Helper()
	n, err := Start(Config{ID: raft.ID(i), Peers: c.addrs, Dir: c.dirs[i], Seed: int64(i) + 1, Drop: c.drop, Faults: c.faults})
	if err != nil {
		c.t.Fatalf("start node %d: %v", i, err)
	}
	c.nodes[i] = n
}

func (c *cluster) stop(i int) {
	if c.nodes[i] != nil {
		c.nodes[i].Stop()
		c.nodes[i] = nil
	}
}

// leader waits for a node that is the leader of the highest term among live nodes
// that agree on it, skipping the ones in avoid.
func (c *cluster) leader(within time.Duration, avoid ...int) (int, time.Duration) {
	c.t.Helper()
	start := time.Now()
	for time.Since(start) < within {
		for i, n := range c.nodes {
			if n == nil || contains(avoid, i) {
				continue
			}
			if st, ok := n.Status(); ok && st.Role == raft.Leader {
				return i, time.Since(start)
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("no leader within %v", within)
	return -1, 0
}

func contains(s []int, v int) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// converged waits until every live node has applied the same entries to the same state,
// and returns that state.
func (c *cluster) converged(within time.Duration) string {
	c.t.Helper()
	start := time.Now()
	var last string
	for time.Since(start) < within {
		keys := map[string]bool{}
		applied := map[uint64]bool{}
		live := 0
		for _, n := range c.nodes {
			if n == nil {
				continue
			}
			live++
			if k, a, ok := n.StateKey(); ok {
				keys[k] = true
				applied[a] = true
				last = k
			}
		}
		if live > 0 && len(keys) == 1 && len(applied) == 1 {
			return last
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("replicas did not converge within %v", within)
	return ""
}

func (c *cluster) client() *Client {
	cl := NewClient(c.addrs)
	cl.Deadline = 5 * time.Second
	return cl
}

func put(id string) catalog.Command {
	return catalog.Command{Op: catalog.OpPutPending, ID: id, Created: 1, Manifest: "m-" + id}
}

func publish(t *testing.T, cl *Client, id string) error {
	t.Helper()
	if _, err := cl.Submit(put(id)); err != nil {
		return err
	}
	res, err := cl.Submit(catalog.Command{Op: catalog.OpPromote, ID: id})
	if err != nil {
		return err
	}
	if res.Status != catalog.OK {
		return fmt.Errorf("promote %s: %v", id, res.Status)
	}
	return nil
}

func published(t *testing.T, cl *Client) map[string]bool {
	t.Helper()
	res, err := cl.Submit(catalog.Command{Op: catalog.OpList})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	m := map[string]bool{}
	for _, s := range res.Published {
		m[s.ID] = true
	}
	return m
}

func median(d []time.Duration) time.Duration {
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	return d[len(d)/2]
}

// Prediction 1: a fresh cluster elects a leader within 2 s.
func TestFreshClustersElectALeader(t *testing.T) {
	runs := 20
	if testing.Short() {
		runs = 5
	}
	var took []time.Duration
	for r := 0; r < runs; r++ {
		c := newCluster(t, 3, Faults{})
		_, d := c.leader(2 * time.Second)
		took = append(took, d)
		for i := range c.nodes {
			c.stop(i)
		}
	}
	sort.Slice(took, func(i, j int) bool { return took[i] < took[j] })
	t.Logf("%d fresh clusters: time to a leader min %v median %v max %v", runs, took[0], took[len(took)/2], took[len(took)-1])
}

// Prediction 2: stopping the leader does not lose an acknowledged write, and the
// client is answered again within 2 s.
func TestLeaderKillLosesNothingAcknowledged(t *testing.T) {
	trials := 20
	if testing.Short() {
		trials = 4
	}
	c := newCluster(t, 3, Faults{})
	cl := c.client()
	acked := map[string]bool{}
	var gaps []time.Duration
	for trial := 0; trial < trials; trial++ {
		id := fmt.Sprintf("pre-%02d", trial)
		if err := publish(t, cl, id); err != nil {
			t.Fatalf("before kill %d: %v", trial, err)
		}
		acked[id] = true

		l, _ := c.leader(2 * time.Second)
		c.stop(l)
		id = fmt.Sprintf("post-%02d", trial)
		start := time.Now()
		if err := publish(t, cl, id); err != nil {
			t.Fatalf("trial %d: no answer after the leader was stopped: %v", trial, err)
		}
		gap := time.Since(start)
		gaps = append(gaps, gap)
		if gap > 2*time.Second {
			t.Errorf("trial %d: first answer after the kill took %v", trial, gap)
		}
		acked[id] = true
		c.start(l)
	}
	c.converged(5 * time.Second)
	got := published(t, cl)
	for id := range acked {
		if !got[id] {
			t.Errorf("acknowledged write %s is missing", id)
		}
	}
	t.Logf("%d leader kills, %d acknowledged snapshots all present; first answer after a kill: median %v max %v", trials, len(acked), median(gaps), gaps[len(gaps)-1])
}

// Prediction 3: all nodes stopped and restarted from their files lose nothing.
func TestFullRestartKeepsAcknowledgedWrites(t *testing.T) {
	c := newCluster(t, 3, Faults{})
	cl := c.client()
	var ids []string
	for i := 0; i < 30; i++ {
		id := fmt.Sprintf("s-%02d", i)
		if err := publish(t, cl, id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	before := c.converged(5 * time.Second)
	for round := 0; round < 3; round++ {
		for i := range c.nodes {
			c.stop(i)
		}
		for i := range c.nodes {
			c.start(i)
		}
		c.leader(3 * time.Second)
		got := published(t, cl)
		for _, id := range ids {
			if !got[id] {
				t.Fatalf("round %d: acknowledged snapshot %s is gone after a full restart", round, id)
			}
		}
	}
	if after := c.converged(5 * time.Second); after == "" || before == "" {
		t.Fatal("empty state")
	}
}

// Prediction 4: a torn tail in one node's file is cut off and the node rejoins.
func TestTornTailInTheFileIsCutAndNodeRejoins(t *testing.T) {
	c := newCluster(t, 3, Faults{})
	cl := c.client()
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 20; i++ {
		if err := publish(t, cl, fmt.Sprintf("t-%02d", i)); err != nil {
			t.Fatal(err)
		}
	}
	for round := 0; round < 8; round++ {
		victim := round % 3
		c.stop(victim)
		// What a crash in the middle of an append leaves: part of a record, or noise.
		f, err := os.OpenFile(filepath.Join(c.dirs[victim], "raft.wal"), os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatal(err)
		}
		junk := make([]byte, 1+rng.Intn(40))
		rng.Read(junk)
		if round%2 == 0 {
			junk[0], junk[1], junk[2], junk[3] = 0, 0, 0, 200 // a plausible length, then too few bytes
			junk = junk[:4+rng.Intn(len(junk)-3)]
		}
		f.Write(junk)
		f.Close()
		if err := publish(t, cl, fmt.Sprintf("w-%02d", round)); err != nil {
			t.Fatal(err)
		}
		c.start(victim)
		c.converged(5 * time.Second)
	}
	got := published(t, cl)
	if len(got) != 28 {
		t.Fatalf("published %d snapshots, want 28", len(got))
	}
}

// Prediction 5: the backup conformance suite over the network.
func TestConformanceOverTheNetwork(t *testing.T) {
	if testing.Short() {
		t.Skip("13 clusters")
	}
	catalogtest.Conformance(t, func(t *testing.T) backup.Catalog {
		c := newCluster(t, 3, Faults{})
		c.leader(3 * time.Second)
		return backup.NewRaftCatalog(c.client())
	})
}

// isolatedWrite writes through a leader that has been cut off from the others, heals,
// and reports whether the client was told the write succeeded and whether it exists.
func isolatedWrite(t *testing.T, faults Faults) (acked, present bool) {
	c := newCluster(t, 3, faults)
	l, _ := c.leader(2 * time.Second)
	// Plain writes: with the planted bug a promote right behind a put would see the
	// committed state, not the put, and fail for a reason that is not the one under test.
	if _, err := c.client().Submit(put("base")); err != nil {
		t.Fatal(err)
	}
	c.converged(3 * time.Second)
	c.isolate(raft.ID(l), true)
	// The others elect a new leader; the old one still believes it leads.
	c.leader(3*time.Second, l)

	direct := NewClient([]string{c.addrs[l]})
	direct.Deadline = 700 * time.Millisecond
	_, err := direct.Submit(put("lost"))
	switch {
	case err == nil:
		acked = true
	case !errors.Is(err, backup.ErrNoAnswer):
		t.Fatalf("unexpected error %v", err)
	}
	if _, err := c.client().Submit(put("after")); err != nil {
		t.Fatal(err)
	}
	c.isolate(raft.ID(l), false)
	c.converged(5 * time.Second)
	res, err := c.client().Submit(catalog.Command{Op: catalog.OpGet, ID: "lost"})
	if err != nil {
		t.Fatal(err)
	}
	return acked, res.Where != catalog.Nowhere
}

// Prediction 6: the check "an acknowledged write exists afterwards" can fail.
func TestReplyOnProposeIsCaught(t *testing.T) {
	acked, present := isolatedWrite(t, Faults{})
	if acked || present {
		t.Fatalf("honest server: acked=%v present=%v, want a write that was neither acknowledged nor kept", acked, present)
	}
	acked, present = isolatedWrite(t, Faults{ReplyOnPropose: true})
	if !(acked && !present) {
		t.Fatalf("planted bug not caught: acked=%v present=%v", acked, present)
	}
	t.Log("planted bug ReplyOnPropose: the client was told OK and the write was gone after the heal")
}

// Prediction 7: report, do not assert.
func TestCommitLatency(t *testing.T) {
	if testing.Short() {
		t.Skip("measurement")
	}
	c := newCluster(t, 3, Faults{})
	cl := c.client()
	c.leader(2 * time.Second)
	if err := publish(t, cl, "warm"); err != nil {
		t.Fatal(err)
	}
	var d []time.Duration
	for i := 0; i < 300; i++ {
		s := time.Now()
		if _, err := cl.Submit(put(fmt.Sprintf("l-%03d", i))); err != nil {
			t.Fatal(err)
		}
		d = append(d, time.Since(s))
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	t.Logf("300 sequential PutPending on loopback, 3 nodes, real fsync: p50 %v p90 %v p99 %v max %v", d[150], d[270], d[297], d[299])
}
