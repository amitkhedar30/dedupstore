package raftsim

import (
	"errors"
	"os"
	"testing"

	"github.com/amitkhedar30/dedupstore/internal/wal"
)

// The same sweeps as TestRaftSeeds and TestCatalogSeeds, with each node's log a
// real wal.WAL on a file that crashes at a random byte. W1 checks every crash:
// the log must recover as what was durable plus a prefix of the write in flight.
func TestWALSeeds(t *testing.T) {
	n := envInt("WAL_SEEDS", 200)
	if testing.Short() && os.Getenv("WAL_SEEDS") == "" {
		n = 30
	}
	start := int64(envInt("WAL_START", 1))
	for _, catalog := range []bool{false, true} {
		cfg := DefaultConfig()
		if catalog {
			cfg = DefaultCatalogConfig()
		}
		cfg.WAL = true
		var total Stats
		for seed := start; seed < start+int64(n); seed++ {
			res := Run(seed, cfg, Options{})
			if res.Err != nil {
				t.Fatalf("catalog=%v: %v\nreplay it with: simulate-raft --wal --seed %d --trace (and --catalog if the catalog was on)", catalog, res.Err, seed)
			}
			total.Add(res.Stats)
		}
		t.Logf("catalog=%v, %d seeds: %+v", catalog, n, total)
		if n >= 30 && total.TornWrites == 0 {
			t.Fatal("no crash ever found a write in flight, so the WAL's torn tails were never exercised")
		}
	}
}

// Planted bugs in the WAL must be caught by the simulator, whatever invariant does it.
func TestWALPlantedBugsAreCaught(t *testing.T) {
	limit := envInt("WAL_MUTANT_SEEDS", 3000)
	for _, c := range []struct {
		name   string
		faults wal.Faults
	}{
		{"no-sync", wal.Faults{NoSync: true}},
		{"no-checksum", wal.Faults{NoChecksum: true}},
	} {
		c := c
		t.Run(c.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.WAL = true
			cfg.WALFaults = c.faults
			for seed := int64(1); seed <= int64(limit); seed++ {
				res := Run(seed, cfg, Options{})
				if res.Err == nil {
					continue
				}
				var v *Violation
				if errors.As(res.Err, &v) && v.Inv != "harness" {
					t.Logf("caught at seed %d: invariant %s: %s", seed, v.Inv, firstLine(v.Msg))
					return
				}
				t.Fatalf("seed %d failed for a reason other than an invariant: %v", seed, res.Err)
			}
			t.Fatalf("WAL bug %s was NOT caught in %d seeds", c.name, limit)
		})
	}
}
