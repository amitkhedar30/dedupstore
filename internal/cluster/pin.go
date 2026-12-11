package cluster

import (
	"fmt"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

const pinBatch = 8192 // chunks confirmed per round

// Pin confirms that every chunk is held by at least a write quorum of its
// replicas, and refreshes those copies, because HasBatch refreshes whatever it
// finds. After Pin returns nil, garbage collection that began before the call
// cannot delete the confirmed copies, and one that begins later has to account
// for the record that the caller wrote before pinning.
//
// A replica that cannot be reached, or lacks the chunk, does not count.
func (c *Cluster) Pin(hashes []store.Hash) error {
	for start := 0; start < len(hashes); start += pinBatch {
		end := min(start+pinBatch, len(hashes))
		if err := c.pinRound(hashes[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) pinRound(hashes []store.Hash) error {
	asked := make(map[string][]int) // node ID -> indexes into hashes
	nodeByID := make(map[string]Node)
	for i, h := range hashes {
		for _, n := range place(c.nodes, h, c.r) {
			asked[n.ID()] = append(asked[n.ID()], i)
			nodeByID[n.ID()] = n
		}
	}
	ids := sortedKeys(asked)

	type answer struct {
		present []bool
		err     error
	}
	answers := make([]answer, len(ids))
	c.each(len(ids), func(k int) {
		idx := asked[ids[k]]
		hs := make([]store.Hash, len(idx))
		for j, i := range idx {
			hs[j] = hashes[i]
		}
		present, err := nodeByID[ids[k]].HasBatch(hs)
		if err == nil && len(present) != len(hs) {
			err = fmt.Errorf("node %s answered %d of %d hashes", ids[k], len(present), len(hs))
		}
		answers[k] = answer{present: present, err: err}
	})

	held := make([]int, len(hashes))
	for k, id := range ids {
		if answers[k].err != nil {
			continue
		}
		for j, i := range asked[id] {
			if answers[k].present[j] {
				held[i]++
			}
		}
	}
	for i, h := range hashes {
		if held[i] < c.w {
			return fmt.Errorf("%w: chunk %x is held by %d of its %d replicas, %d are required",
				store.ErrChunkLost, h[:8], held[i], c.r, c.w)
		}
	}
	return nil
}
