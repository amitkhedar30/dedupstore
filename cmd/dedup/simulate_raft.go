package main

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/raftsim"
	"github.com/amitkhedar30/dedupstore/internal/wal"
)

// runSimulateRaft implements:
//
//	dedup simulate-raft [--seeds N] [--start S] [--nodes 3|5] [--mutant NAME]
//	                    [--catalog [--no-collisions]] [--untuned]
//	                    [--wal [--wal-bug no-sync|no-checksum]]
//	                    [--keep-going] [--seed S [--trace]]
//
// --catalog runs the replicated catalog and checks the clients' history for
// linearizability. The catalog mutants (stale-read, no-finished-ids,
// reply-on-append, non-idempotent-put) switch it on by themselves.
//
// --wal makes each node's log a real write-ahead log on a file that tears and
// corrupts its unsynced tail when the node crashes. --wal-bug plants a bug in
// that log (it implies --wal) and the run must then find a violation.
func runSimulateRaft(args []string) error {
	seeds, start, nodes := 1000, int64(1), 3
	var single int64
	hasSingle, trace, keepGoing := false, false, false
	mutName := ""
	untuned := false
	catalog, noCollisions := false, false
	useWAL, walBug := false, ""

	value := func(i *int) (string, error) {
		if *i+1 >= len(args) {
			return "", fmt.Errorf("%s needs a value", args[*i])
		}
		*i++
		return args[*i], nil
	}
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--seeds":
			v, err := value(&i)
			if err != nil {
				return err
			}
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				return fmt.Errorf("bad --seeds %q", v)
			}
			seeds = n
		case "--start":
			v, err := value(&i)
			if err != nil {
				return err
			}
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return fmt.Errorf("bad --start %q", v)
			}
			start = n
		case "--seed":
			v, err := value(&i)
			if err != nil {
				return err
			}
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return fmt.Errorf("bad --seed %q", v)
			}
			single, hasSingle = n, true
		case "--nodes":
			v, err := value(&i)
			if err != nil {
				return err
			}
			n, err := strconv.Atoi(v)
			if err != nil || n < 3 || n > 7 {
				return fmt.Errorf("bad --nodes %q (want 3 to 7)", v)
			}
			nodes = n
		case "--mutant":
			v, err := value(&i)
			if err != nil {
				return err
			}
			mutName = v
		case "--untuned":
			untuned = true
		case "--catalog":
			catalog = true
		case "--no-collisions":
			noCollisions = true
		case "--wal":
			useWAL = true
		case "--wal-bug":
			v, err := value(&i)
			if err != nil {
				return err
			}
			if v != "no-sync" && v != "no-checksum" {
				return fmt.Errorf("bad --wal-bug %q (want no-sync or no-checksum)", v)
			}
			walBug, useWAL = v, true
		case "--trace":
			trace = true
		case "--keep-going":
			keepGoing = true
		default:
			return fmt.Errorf("unknown option %q", args[i])
		}
	}

	cfg := raftsim.DefaultConfig()
	if catalog {
		cfg = raftsim.DefaultCatalogConfig()
	}
	if mutName != "" {
		m, err := raftsim.ParseMutant(mutName)
		if err != nil {
			return err
		}
		if untuned {
			// the default environment, without the per-mutant tuning
			if m.IsCatalog() {
				cfg = raftsim.DefaultCatalogConfig()
			}
			cfg.Mutant = m
		} else {
			cfg = m.RunConfig()
		}
	}
	cfg.Nodes = nodes
	cfg.CatNoCollisions = noCollisions
	if useWAL {
		cfg.WAL = true
		cfg.WALFaults = wal.Faults{NoSync: walBug == "no-sync", NoChecksum: walBug == "no-checksum"}
	}

	if hasSingle {
		res := raftsim.Run(single, cfg, raftsim.Options{KeepTrace: trace})
		for _, l := range res.Trace {
			fmt.Println(l)
		}
		fmt.Printf("seed %d: digest %s\n%+v\n", single, res.Digest, res.Stats)
		return res.Err
	}

	began := time.Now()
	var total raftsim.Stats
	ran, violations := 0, 0
	byInv := map[string]int{}
	var failing []int64
	var firstErr error
	for seed := start; seed < start+int64(seeds); seed++ {
		res := raftsim.Run(seed, cfg, raftsim.Options{})
		ran++
		total.Add(res.Stats)
		if res.Err == nil {
			continue
		}
		violations++
		inv := "other"
		var v *raftsim.Violation
		if errors.As(res.Err, &v) {
			inv = v.Inv
		}
		byInv[inv]++
		if firstErr == nil {
			firstErr = res.Err
		}
		if len(failing) < 10 {
			failing = append(failing, seed)
		}
		if !keepGoing {
			break
		}
	}
	elapsed := time.Since(began)

	fmt.Printf("nodes:       %d", nodes)
	if mutName != "" {
		fmt.Printf(", planted bug %q", mutName)
	}
	fmt.Println()
	fmt.Printf("seeds run:   %d (from %d)\n", ran, start)
	fmt.Printf("elapsed:     %s (%.1f seeds/s)\n", elapsed.Round(time.Millisecond), float64(ran)/elapsed.Seconds())
	fmt.Printf("activity:    %+v\n", total)
	fmt.Printf("violations:  %d\n", violations)
	var invs []string
	for inv := range byInv {
		invs = append(invs, inv)
	}
	sort.Strings(invs)
	for _, inv := range invs {
		fmt.Printf("  %-8s %d seeds\n", inv, byInv[inv])
	}
	if firstErr != nil {
		fmt.Printf("first failure: %v\n", firstErr)
		fmt.Printf("failing seeds: %v\n", failing)
		replay := fmt.Sprintf("dedup simulate-raft --nodes %d", nodes)
		if mutName != "" {
			replay += " --mutant " + mutName
		}
		if untuned {
			replay += " --untuned"
		}
		if catalog {
			replay += " --catalog"
		}
		if noCollisions {
			replay += " --no-collisions"
		}
		if walBug != "" {
			replay += " --wal-bug " + walBug
		} else if useWAL {
			replay += " --wal"
		}
		fmt.Printf("replay: %s --seed %d --trace\n", replay, failing[0])
	}
	if walBug != "" && mutName == "" {
		if violations == 0 {
			return fmt.Errorf("the planted WAL bug %q was not caught in %d seeds", walBug, ran)
		}
	}
	if mutName != "" {
		if violations == 0 {
			return fmt.Errorf("the planted bug %q was not caught in %d seeds", mutName, ran)
		}
		fmt.Printf("the planted bug %q was caught\n", mutName)
		return nil
	}
	if violations > 0 {
		return fmt.Errorf("%d seeds violated an invariant", violations)
	}
	return nil
}
