package main

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/cluster"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

const defaultGrace = 24 * time.Hour

// maxBackupFromEnv returns the optional limit on how long a backup may run
// before it refuses to publish. Safety does not depend on it, so the default
// is no limit.
func maxBackupFromEnv() (time.Duration, error) {
	v := os.Getenv("DEDUP_MAX_BACKUP")
	if v == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("bad DEDUP_MAX_BACKUP %q: want a positive duration such as 12h", v)
	}
	return d, nil
}

// runDeleteSnapshot implements: dedup delete-snapshot <repo> <snapshot-id>
func runDeleteSnapshot(args []string) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: dedup delete-snapshot <repo> <snapshot-id>")
	}
	// Only the snapshot directory is used, so no chunk store is needed.
	repo, err := backup.OpenRepoWithChunks(args[0], nil)
	if err != nil {
		return err
	}
	if err := repo.DeleteSnapshot(args[1]); err != nil {
		return err
	}
	fmt.Printf("deleted snapshot %s\n", args[1])
	fmt.Println("chunks only it referenced are reclaimed by the next 'dedup gc ... --delete' run")
	return nil
}

// runGC implements:
//
//	dedup gc <repo> <nodes> [--grace 24h] [--lease 12h] [--pending-ttl 24h] [--delete] [--force]
//
// Without --delete it only reports, takes no lease and expires nothing.
func runGC(args []string) error {
	grace := defaultGrace
	var lease, pendingTTL time.Duration
	del, force := false, false
	var pos []string
	for i := 0; i < len(args); i++ {
		switch a := args[i]; a {
		case "--delete":
			del = true
		case "--force":
			force = true
		case "--grace", "--lease", "--pending-ttl":
			if i+1 >= len(args) {
				return fmt.Errorf("%s needs a duration such as 24h", a)
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil || d <= 0 {
				return fmt.Errorf("bad %s %q: want a positive duration such as 24h", a, args[i])
			}
			switch a {
			case "--grace":
				grace = d
			case "--lease":
				lease = d
			default:
				pendingTTL = d
			}
		default:
			pos = append(pos, a)
		}
	}
	if len(pos) != 2 {
		return fmt.Errorf("usage: dedup gc <repo> <nodes> [--grace 24h] [--lease 12h] [--pending-ttl 24h] [--delete] [--force]")
	}
	if lease == 0 {
		lease = grace / 2
	}
	if pendingTTL == 0 {
		pendingTTL = grace
	}
	if lease >= grace {
		return fmt.Errorf("--lease %v must be shorter than --grace %v: a chunk refreshed during the lease must still be too young to delete", lease, grace)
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

	ttl := pendingTTL
	if !del {
		ttl = 0 // a dry run changes nothing
	}
	expired := 0
	live := func() ([]store.Hash, error) {
		hs, n, err := repo.LiveForGC(time.Now(), ttl)
		expired = n
		return hs, err
	}

	start := time.Now()
	rep, gcErr := cl.GC(live, cluster.GCOptions{Grace: grace, Lease: lease, Delete: del, Force: force})
	if gcErr != nil && !errors.Is(gcErr, cluster.ErrGCTooSlow) {
		return gcErr
	}

	mode := "dry run (nothing was deleted or expired)"
	if del {
		mode = "delete"
	}
	fmt.Printf("mode:             %s\n", mode)
	fmt.Printf("grace period:     %s\n", grace)
	fmt.Printf("lease per node:   %s (each node stops accepting deletions then, by its own clock)\n", lease)
	fmt.Printf("pending expiry:   %s\n", pendingTTL)
	fmt.Printf("live chunks:      %d (referenced by snapshots or pending records)\n", rep.LiveChunks)
	fmt.Printf("pending expired:  %d records\n", expired)
	fmt.Printf("copies scanned:   %d\n", rep.Scanned)
	fmt.Printf("garbage copies:   %d (not referenced by anything)\n", rep.Garbage)
	fmt.Printf("deleted:          %d (%s freed)\n", rep.Deleted, human(rep.FreedBytes))
	fmt.Printf("kept, too young:  %d\n", rep.TooYoung)
	fmt.Printf("already gone:     %d\n", rep.Gone)
	fmt.Printf("elapsed:          %s\n", time.Since(start).Round(time.Millisecond))

	ids := make([]string, 0, len(rep.NodeErrors))
	for id := range rep.NodeErrors {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		fmt.Printf("node %s could not be processed: %v\n", id, rep.NodeErrors[id])
	}

	if gcErr != nil {
		return gcErr
	}
	if rep.Problems() {
		return fmt.Errorf("garbage collection did not complete on every node")
	}
	return nil
}
