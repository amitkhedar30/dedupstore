package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/meta"
	"github.com/amitkhedar30/dedupstore/internal/raft"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

// metaAddrs returns the metadata group's addresses from DEDUP_META, a comma-separated
// list of host:port in node-ID order, or nil if it is not set.
func metaAddrs() []string {
	v := strings.TrimSpace(os.Getenv("DEDUP_META"))
	if v == "" {
		return nil
	}
	var out []string
	for _, a := range strings.Split(v, ",") {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, a)
		}
	}
	return out
}

// openRepoWithChunks opens a repository. With DEDUP_META set its snapshot records
// live in the replicated metadata group; otherwise they are files under dir.
func openRepoWithChunks(dir string, cs store.ChunkStore) (*backup.Repo, error) {
	if addrs := metaAddrs(); addrs != nil {
		c := meta.NewClient(addrs)
		if v := os.Getenv("DEDUP_META_TIMEOUT"); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil || d <= 0 {
				return nil, fmt.Errorf("bad DEDUP_META_TIMEOUT %q: want a positive duration such as 10s", v)
			}
			c.Deadline = d
		}
		return backup.OpenRepoWithCatalog(cs, backup.NewRaftCatalog(c)), nil
	}
	return backup.OpenRepoWithChunks(dir, cs)
}

// runMeta implements: dedup meta <id> <datadir> <addr0,addr1,...>
//
// It runs node <id> of the metadata group until SIGINT or SIGTERM. The addresses
// are those of all the nodes in ID order; this node listens on its own.
func runMeta(args []string) error {
	if len(args) != 3 {
		return fmt.Errorf("usage: dedup meta <id> <datadir> <addr0,addr1,...>")
	}
	id, err := strconv.Atoi(args[0])
	if err != nil || id < 0 {
		return fmt.Errorf("bad node id %q", args[0])
	}
	var peers []string
	for _, a := range strings.Split(args[2], ",") {
		if a = strings.TrimSpace(a); a != "" {
			peers = append(peers, a)
		}
	}
	if len(peers) < 3 || len(peers)%2 == 0 {
		return fmt.Errorf("the metadata group needs an odd number of nodes, at least 3; got %d", len(peers))
	}
	if id >= len(peers) {
		return fmt.Errorf("node id %d is outside the %d addresses", id, len(peers))
	}
	if err := os.MkdirAll(args[1], 0o700); err != nil {
		return err
	}
	n, err := meta.Start(meta.Config{ID: raft.ID(id), Peers: peers, Dir: args[1], Seed: time.Now().UnixNano()})
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "meta %d: serving %s on %s\n", id, args[1], n.Addr())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	n.Stop()
	return nil
}
