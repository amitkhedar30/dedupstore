package cluster

import (
	"fmt"
	"sort"
	"sync"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

// Verify re-reads and re-hashes each chunk in this node's store. When
// quarantine is true, corrupt chunk files are moved aside, not deleted.
func (n *LocalNode) Verify(hashes []store.Hash, quarantine bool) ([]store.Status, error) {
	out := make([]store.Status, len(hashes))
	for i, h := range hashes {
		st, err := n.s.Verify(h)
		if err != nil {
			return nil, err
		}
		if st == store.StatusCorrupt && quarantine {
			if err := n.s.Quarantine(h); err != nil {
				return nil, err
			}
		}
		out[i] = st
	}
	return out, nil
}

// ScrubReport describes what a scrub found. The chunk counts and copy counts
// describe the state found at the start; when repairing, run the scrub again
// to confirm the result.
type ScrubReport struct {
	Chunks            int              // distinct chunks checked
	Healthy           int              // every replica verified good
	Degraded          int              // at least one good copy, but some replicas bad or unreachable
	Lost              int              // no good copy, and every replica node was reachable
	Unverified        int              // no good copy found, but some replica node was unreachable
	MissingCopies     int              // replica copies not found on their node
	CorruptCopies     int              // replica copies whose contents do not match their hash
	UnreachableCopies int              // replica copies on nodes that could not be reached
	RepairedCopies    int              // replica copies rewritten from a good copy
	NodeErrors        map[string]error // first error from each node that could not be verified
}

// Problems reports whether anything is still wrong after the scrub.
func (r ScrubReport) Problems() bool {
	return r.Lost > 0 || r.Unverified > 0 || r.UnreachableCopies > 0 ||
		r.MissingCopies+r.CorruptCopies > r.RepairedCopies
}

// ScrubOptions controls a scrub.
type ScrubOptions struct {
	Repair   bool                  // fix what can be fixed; otherwise report only
	Progress func(done, total int) // called after each round, if set
}

// scrubBatch is how many chunks are checked per round, which also bounds the
// chunk data held in memory during repair.
const scrubBatch = 1024

// Scrub verifies every replica of every given chunk. With Repair set, corrupt
// copies are quarantined and missing or corrupt copies are rewritten from a
// replica that verified good. Without it, nothing is changed.
func (c *Cluster) Scrub(hashes []store.Hash, opt ScrubOptions) ScrubReport {
	var rep ScrubReport
	for start := 0; start < len(hashes); start += scrubBatch {
		end := min(start+scrubBatch, len(hashes))
		c.scrubChunks(hashes[start:end], opt.Repair, &rep)
		if opt.Progress != nil {
			opt.Progress(end, len(hashes))
		}
	}
	return rep
}

type replicaState int

const (
	repOK replicaState = iota
	repMissing
	repCorrupt
	repDown
)

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (c *Cluster) scrubChunks(hashes []store.Hash, repair bool, rep *ScrubReport) {
	// Group the chunks by the nodes that should hold them.
	replicas := make([][]Node, len(hashes))
	asked := make(map[string][]int) // node ID -> indexes into hashes
	nodeByID := make(map[string]Node)
	for i, h := range hashes {
		replicas[i] = place(c.nodes, h, c.r)
		for _, n := range replicas[i] {
			asked[n.ID()] = append(asked[n.ID()], i)
			nodeByID[n.ID()] = n
		}
	}
	ids := sortedKeys(asked)

	// Ask every node to verify its own chunks, in parallel.
	type answer struct {
		st  []store.Status
		err error
	}
	answers := make([]answer, len(ids))
	var wg sync.WaitGroup
	for k, id := range ids {
		wg.Add(1)
		go func(k int, id string) {
			defer wg.Done()
			idx := asked[id]
			hs := make([]store.Hash, len(idx))
			for j, i := range idx {
				hs[j] = hashes[i]
			}
			st, err := nodeByID[id].Verify(hs, repair) // quarantine corrupt files only when repairing
			if err == nil && len(st) != len(hs) {
				err = fmt.Errorf("node %s answered %d of %d hashes", id, len(st), len(hs))
			}
			answers[k] = answer{st: st, err: err}
		}(k, id)
	}
	wg.Wait()

	for k, id := range ids {
		if answers[k].err != nil {
			if rep.NodeErrors == nil {
				rep.NodeErrors = make(map[string]error)
			}
			if _, seen := rep.NodeErrors[id]; !seen {
				rep.NodeErrors[id] = answers[k].err
			}
		}
	}

	state := make([]map[string]replicaState, len(hashes))
	for i := range state {
		state[i] = make(map[string]replicaState, c.r)
	}
	for k, id := range ids {
		for j, i := range asked[id] {
			switch {
			case answers[k].err != nil:
				state[i][id] = repDown
			case answers[k].st[j] == store.StatusOK:
				state[i][id] = repOK
			case answers[k].st[j] == store.StatusMissing:
				state[i][id] = repMissing
			default:
				state[i][id] = repCorrupt
			}
		}
	}

	// Classify each chunk and note which ones can be repaired.
	type fix struct {
		i       int
		targets []Node
	}
	var fixes []fix
	for i := range hashes {
		rep.Chunks++
		ok, down := 0, 0
		var bad []Node
		for _, n := range replicas[i] {
			switch state[i][n.ID()] {
			case repOK:
				ok++
			case repMissing:
				rep.MissingCopies++
				bad = append(bad, n)
			case repCorrupt:
				rep.CorruptCopies++
				bad = append(bad, n)
			case repDown:
				down++
				rep.UnreachableCopies++
			}
		}
		switch {
		case ok == len(replicas[i]):
			rep.Healthy++
		case ok == 0 && down > 0:
			rep.Unverified++
		case ok == 0:
			rep.Lost++
		default:
			rep.Degraded++
		}
		if ok > 0 && len(bad) > 0 {
			fixes = append(fixes, fix{i: i, targets: bad})
		}
	}
	if !repair || len(fixes) == 0 {
		return
	}

	// Read each damaged chunk from a good replica, then write it to the nodes
	// that need it, one batch per node, in parallel.
	perNode := make(map[string][]Chunk)
	for _, f := range fixes {
		h := hashes[f.i]
		data, ok := fetchGood(h, replicas[f.i], state[f.i])
		if !ok {
			continue // no readable good copy: stays unrepaired
		}
		for _, n := range f.targets {
			perNode[n.ID()] = append(perNode[n.ID()], Chunk{Hash: h, Data: data})
		}
	}
	targetIDs := sortedKeys(perNode)
	errs := make([]error, len(targetIDs))
	for k, id := range targetIDs {
		wg.Add(1)
		go func(k int, id string) {
			defer wg.Done()
			errs[k] = nodeByID[id].PutBatch(perNode[id])
		}(k, id)
	}
	wg.Wait()
	for k, id := range targetIDs {
		if errs[k] == nil {
			rep.RepairedCopies += len(perNode[id])
		}
	}
}

// fetchGood reads the chunk from the first replica that verified good.
func fetchGood(h store.Hash, replicas []Node, state map[string]replicaState) ([]byte, bool) {
	for _, n := range replicas {
		if state[n.ID()] != repOK {
			continue
		}
		if data, err := n.Get(h); err == nil {
			return data, true
		}
	}
	return nil, false
}
