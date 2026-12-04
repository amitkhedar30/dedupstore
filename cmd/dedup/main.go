package main

import (
	"fmt"
	"os"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
)

const usage = `usage:
  dedup backup  <repo> <srcdir>
  dedup restore <repo> <snapshot-id> <destdir>
  dedup list    <repo>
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
		showProgress := stderrIsTerminal()
		if showProgress {
			repo.Progress = func(phase string, st backup.Stats) {
				fmt.Fprintf(os.Stderr, "\r%-12s %d files, %s read, %d new chunks",
					phase, st.Files, human(st.LogicalBytes), st.NewChunks)
			}
		}
		id, st, err := repo.Backup(args[2])
		if showProgress {
			fmt.Fprint(os.Stderr, "\r\033[K") // clear the progress line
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
	case "restore":
		if len(args) != 4 {
			return usageErr()
		}
		repo, err := backup.OpenRepo(args[1])
		if err != nil {
			return err
		}
		if err := repo.Restore(args[2], args[3]); err != nil {
			return err
		}
		fmt.Println("restored to", args[3])
	case "list":
		if len(args) != 2 {
			return usageErr()
		}
		repo, err := backup.OpenRepo(args[1])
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
	default:
		return usageErr()
	}
	return nil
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