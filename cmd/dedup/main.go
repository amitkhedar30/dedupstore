package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/cluster"
	"github.com/amitkhedar30/dedupstore/internal/nodeserver"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

const usage = `usage:
  local repository (chunks stored inside <repo>/chunks):
    dedup backup  <repo> <srcdir>
    dedup restore <repo> <snapshot-id> <destdir>
    dedup list    <repo>

  chunk node (run one per node):
    dedup node <id> <datadir> <host:port>

  metadata group (replicated snapshot records; run one per node, 3 or more):
    dedup meta <id> <datadir> <addr0,addr1,addr2>
    With DEDUP_META=addr0,addr1,addr2 set, cluster-backup, cluster-restore,
    cluster-scrub, gc, delete-snapshot and list keep their snapshot records in
    that group instead of in <repo>. DEDUP_META_TIMEOUT (default 5s) is how long
    one request waits for an answer.

  cluster (snapshots stored in <repo>, chunks stored on the nodes):
    dedup cluster-backup  <repo> <srcdir> <nodes>
    dedup cluster-restore <repo> <snapshot-id> <destdir> <nodes>
    <nodes> is id=host:port,id=host:port,...
    Replicas and write quorum come from DEDUP_REPLICAS (default 3)
    and DEDUP_WRITE_QUORUM (default 2).
    deterministic simulation:
    dedup simulate [--config default|chaos|stalls|tight|meta|meta-chaos|meta-stalls|meta-outage] [--seeds N] [--start S]
                   [--mutant NAME] [--keep-going] [--seed S [--trace]]
`

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usageErr() error {
	return fmt.Errorf("wrong arguments\n%s", usage)
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

func stderrIsTerminal() bool {
	fi, err := os.Stderr.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

func run(args []string) error {
	if len(args) == 0 {
		return usageErr()
	}
	switch args[0] {
	case "backup":
		if len(args) != 3 {
			return usageErr()
		}
		repo, err := backup.OpenRepo(args[1])
		if err != nil {
			return err
		}
		return runBackup(repo, args[2])
	case "restore":
		if len(args) != 4 {
			return usageErr()
		}
		repo, err := backup.OpenRepo(args[1])
		if err != nil {
			return err
		}
		return runRestore(repo, args[2], args[3])
	case "list":
		if len(args) != 2 {
			return usageErr()
		}
		var repo *backup.Repo
		var err error
		if metaAddrs() != nil {
			repo, err = openRepoWithChunks(args[1], nil)
		} else {
			repo, err = backup.OpenRepo(args[1])
		}
		if err != nil {
			return err
		}
		ids, err := repo.List()
		if err != nil {
			return err
		}
		for _, id := range ids {
			fmt.Println(id)
		}
		return nil
	case "meta":
		return runMeta(args[1:])
	case "node":
		if len(args) != 4 {
			return usageErr()
		}
		return serveNode(args[1], args[2], args[3])
	case "cluster-backup":
		if len(args) != 4 {
			return usageErr()
		}
		repo, closeNodes, err := openClusterRepo(args[1], args[3])
		if err != nil {
			return err
		}
		defer closeNodes()
		return runBackup(repo, args[2])
	case "cluster-restore":
		if len(args) != 5 {
			return usageErr()
		}
		repo, closeNodes, err := openClusterRepo(args[1], args[4])
		if err != nil {
			return err
		}
		defer closeNodes()
		return runRestore(repo, args[2], args[3])
	case "cluster-scrub":
		return runScrub(args[1:])
	case "gc":
		return runGC(args[1:])
	case "delete-snapshot":
		return runDeleteSnapshot(args[1:])
	case "simulate":
		return runSimulate(args[1:])
	case "simulate-raft":
		return runSimulateRaft(args[1:])
	default:
		return usageErr()
	}
}

func openClusterRepo(repoDir, nodeSpec string) (*backup.Repo, func(), error) {
	nodes, closeNodes, err := cluster.DialNodes(nodeSpec)
	if err != nil {
		return nil, nil, err
	}
	cl, err := cluster.New(nodes, envInt("DEDUP_REPLICAS", 3), envInt("DEDUP_WRITE_QUORUM", 2))
	if err != nil {
		closeNodes()
		return nil, nil, err
	}
	repo, err := openRepoWithChunks(repoDir, cl)
	if err != nil {
		closeNodes()
		return nil, nil, err
	}
	maxBackup, err := maxBackupFromEnv()
	if err != nil {
		closeNodes()
		return nil, nil, err
	}
	repo.MaxDuration = maxBackup
	return repo, closeNodes, nil
}

func runBackup(repo *backup.Repo, src string) error {
	showProgress := stderrIsTerminal()
	if showProgress {
		repo.Progress = func(phase string, st backup.Stats) {
			fmt.Fprintf(os.Stderr, "\r%-12s %d files, %s read, %d new chunks",
				phase, st.Files, human(st.LogicalBytes), st.NewChunks)
		}
	}
	id, st, err := repo.Backup(src)
	if showProgress {
		fmt.Fprint(os.Stderr, "\r\033[K") // clear the progress line
	}
	if errors.Is(err, backup.ErrOutcomeUnknown) {
		// Neither "published" nor "not published": the metadata service did not
		// answer in time. Say so, and say how to find out.
		return fmt.Errorf("%w\nThe backup may or may not have been published. Run `dedup list` to see whether snapshot %s is there; if it is not, run the backup again (stored data is not rewritten)", err, id)
	}
	if err != nil {
		return err
	}
	fmt.Printf("snapshot:       %s\n", id)
	fmt.Printf("files:          %d (skipped %d non-regular)\n", st.Files, st.Skipped)
	fmt.Printf("logical size:   %s\n", human(st.LogicalBytes))
	fmt.Printf("chunks:         %d (%d new)\n", st.Chunks, st.NewChunks)
	fmt.Printf("newly stored:   %s\n", human(st.NewBytes))
	fmt.Printf("commit (fsync): %s\n", st.CommitTime.Round(time.Millisecond))
	if st.NewBytes > 0 {
		fmt.Printf("dedup ratio:    %.2f:1 (logical / newly stored)\n",
			float64(st.LogicalBytes)/float64(st.NewBytes))
	} else {
		fmt.Println("dedup ratio:    nothing new stored")
	}
	return nil
}

func runRestore(repo *backup.Repo, id, dst string) error {
	if err := repo.Restore(id, dst); err != nil {
		return err
	}
	fmt.Println("restored to", dst)
	return nil
}

// serveNode runs one chunk node until it receives SIGINT or SIGTERM.
func serveNode(id, dir, addr string) error {
	st, err := store.Open(dir)
	if err != nil {
		return err
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := nodeserver.New(st)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		srv.GracefulStop()
	}()
	fmt.Fprintf(os.Stderr, "node %s: serving %s on %s\n", id, dir, lis.Addr())
	return srv.Serve(lis)
}

func human(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGT"[exp])
}
