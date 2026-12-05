package main

import (
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/cluster"
)

// runScrub implements: dedup cluster-scrub <repo> <nodes> [--repair]
// Without --repair it only reports. It exits with an error if anything is
// still wrong afterwards.
func runScrub(args []string) error {
	repair := false
	var pos []string
	for _, a := range args {
		if a == "--repair" {
			repair = true
			continue
		}
		pos = append(pos, a)
	}
	if len(pos) != 2 {
		return fmt.Errorf("usage: dedup cluster-scrub <repo> <nodes> [--repair]")
	}

	nodes, closeNodes, err := cluster.DialNodes(pos[1])
	if err != nil {
		return err
	}
	defer closeNodes()
	cl, err := cluster.New(nodes, envInt("DEDUP_REPLICAS", 3), envInt("DEDUP_WRITE_QUORUM", 2))
	if err != nil {
		return err
	}
	repo, err := backup.OpenRepoWithChunks(pos[0], cl)
	if err != nil {
		return err
	}
	hashes, err := repo.ChunkHashes()
	if err != nil {
		return err
	}

	opt := cluster.ScrubOptions{Repair: repair}
	showProgress := stderrIsTerminal()
	if showProgress {
		opt.Progress = func(done, total int) {
			fmt.Fprintf(os.Stderr, "\rscrubbing %d/%d chunks", done, total)
		}
	}
	start := time.Now()
	rep := cl.Scrub(hashes, opt)
	if showProgress {
		fmt.Fprint(os.Stderr, "\r\033[K")
	}

	mode := "dry run (nothing was changed)"
	if repair {
		mode = "repair (counts below describe what was found; run again to confirm)"
	}
	fmt.Printf("mode:               %s\n", mode)
	fmt.Printf("chunks checked:     %d\n", rep.Chunks)
	fmt.Printf("healthy:            %d (every replica verified)\n", rep.Healthy)
	fmt.Printf("degraded:           %d (a good copy exists, some replicas bad or unreachable)\n", rep.Degraded)
	fmt.Printf("lost:               %d (no good copy on any node)\n", rep.Lost)
	fmt.Printf("unverified:         %d (no good copy found, some nodes unreachable)\n", rep.Unverified)
	fmt.Printf("copies missing:     %d\n", rep.MissingCopies)
	fmt.Printf("copies corrupt:     %d\n", rep.CorruptCopies)
	fmt.Printf("copies unreachable: %d\n", rep.UnreachableCopies)
	fmt.Printf("copies repaired:    %d\n", rep.RepairedCopies)
	fmt.Printf("elapsed:            %s\n", time.Since(start).Round(time.Millisecond))

	if len(rep.NodeErrors) > 0 {
		ids := make([]string, 0, len(rep.NodeErrors))
		for id := range rep.NodeErrors {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			fmt.Printf("node %s could not be verified: %v\n", id, rep.NodeErrors[id])
		}
	}

	if rep.Problems() {
		return fmt.Errorf("scrub found problems that remain")
	}
	return nil
}
