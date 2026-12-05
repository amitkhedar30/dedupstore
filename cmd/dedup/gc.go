package main

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/cluster"
)

const defaultGrace = 24 * time.Hour

// maxBackupFromEnv returns how long a backup may run before it refuses to
// publish. Backups and gc must agree on it, so both read DEDUP_MAX_BACKUP.
func maxBackupFromEnv() (time.Duration, error) {
	v := os.Getenv("DEDUP_MAX_BACKUP")
	if v == "" {
		return backup.DefaultMaxBackup, nil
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

// runGC implements: dedup gc <repo> <nodes> [--grace 24h] [--delete] [--force]
// Without --delete it only reports.
func runGC(args []string) error {
	grace := defaultGrace
	del, force := false, false
	var pos []string
	for i := 0; i < len(args); i++ {
		switch a := args[i]; a {
		case "--delete":
			del = true
		case "--force":
			force = true
		case "--grace":
			if i+1 >= len(args) {
				return fmt.Errorf("--grace needs a duration such as 24h")
			}
			i++
			d, err := time.ParseDuration(args[i])
			if err != nil || d <= 0 {
				return fmt.Errorf("bad --grace %q: want a positive duration such as 24h", args[i])
			}
			grace = d
		default:
			pos = append(pos, a)
		}
	}
	if len(pos) != 2 {
		return fmt.Errorf("usage: dedup gc <repo> <nodes> [--grace 24h] [--delete] [--force]")
	}

	maxBackup, err := maxBackupFromEnv()
	if err != nil {
		return err
	}
	if grace < 2*maxBackup {
		return fmt.Errorf("--grace %v is shorter than twice the maximum backup duration (%v). Backups refuse to publish after running that long, and gc is only safe if its grace period is at least double that. Set DEDUP_MAX_BACKUP, for backups and for gc, to half the grace period you want",
			grace, maxBackup)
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

	start := time.Now()
	rep, gcErr := cl.GC(repo.ChunkHashes, cluster.GCOptions{Grace: grace, Delete: del, Force: force})
	if gcErr != nil && !errors.Is(gcErr, cluster.ErrGCTooSlow) {
		return gcErr
	}

	mode := "dry run (nothing was deleted)"
	if del {
		mode = "delete"
	}
	fmt.Printf("mode:             %s\n", mode)
	fmt.Printf("grace period:     %s (the sweep must finish within %s)\n", grace, grace/2)
	fmt.Printf("live chunks:      %d (referenced by snapshots)\n", rep.LiveChunks)
	fmt.Printf("copies scanned:   %d\n", rep.Scanned)
	fmt.Printf("garbage copies:   %d (not referenced by any snapshot)\n", rep.Garbage)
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
