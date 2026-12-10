package raftsim

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
)

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

func TestQuietClusterElectsAndCommits(t *testing.T) {
	for seed := int64(1); seed <= 10; seed++ {
		res := Run(seed, QuietConfig(), Options{})
		if res.Err != nil {
			t.Fatal(res.Err)
		}
		if res.Stats.Elections < 1 || res.Stats.Acked < 100 {
			t.Fatalf("seed %d: elections=%d acked=%d, want a leader and many committed commands", seed, res.Stats.Elections, res.Stats.Acked)
		}
	}
}

func TestRaftSimIsDeterministic(t *testing.T) {
	for _, nodes := range []int{3, 5} {
		cfg := DefaultConfig()
		cfg.Nodes = nodes
		for seed := int64(1); seed <= 8; seed++ {
			a := Run(seed, cfg, Options{KeepTrace: true})
			b := Run(seed, cfg, Options{KeepTrace: true})
			if a.Digest != b.Digest || (a.Err == nil) != (b.Err == nil) {
				t.Fatalf("%d nodes, seed %d is not deterministic", nodes, seed)
			}
		}
	}
}

// Crashes, partitions, loss, duplication and reordering, with the invariants
// checked after every event.
func TestRaftSeeds(t *testing.T) {
	n := envInt("RAFT_SEEDS", 300)
	if testing.Short() && os.Getenv("RAFT_SEEDS") == "" {
		n = 40
	}
	start := int64(envInt("RAFT_START", 1))
	for _, nodes := range []int{3, 5} {
		cfg := DefaultConfig()
		cfg.Nodes = nodes
		var total Stats
		for seed := start; seed < start+int64(n); seed++ {
			res := Run(seed, cfg, Options{})
			if res.Err != nil {
				t.Fatalf("%d nodes: %v\nreplay it with: ./bin/dedup simulate-raft --nodes %d --seed %d --trace", nodes, res.Err, nodes, seed)
			}
			total.Add(res.Stats)
		}
		t.Logf("%d nodes, %d seeds: %+v", nodes, n, total)
		if n >= 50 {
			switch {
			case total.Elections <= n:
				t.Fatal("elections never repeated: leaders were never replaced")
			case total.Crashes == 0 || total.Partitions == 0:
				t.Fatal("the environment never crashed a node or partitioned the network")
			case total.Dropped == 0 || total.Duplicated == 0:
				t.Fatal("the network never lost or duplicated a message")
			case total.Acked == 0:
				t.Fatal("no command was ever acknowledged")
			case total.MaxTerm < 3:
				t.Fatal("the term never went past 2")
			case total.NemesisKills == 0:
				t.Fatal("the nemesis never crashed a leader")
			case total.VoteKills == 0:
				t.Fatal("the vote nemesis never crashed a node after it granted a vote")
			case total.TornWrites == 0:
				t.Fatal("no crash ever found a write in flight, so torn writes were never exercised")
			}
		}
	}
}

// A simulator whose checks cannot fail proves nothing: every planted bug must be caught.
func TestMutantsAreCaught(t *testing.T) {
	limit := envInt("RAFT_MUTANT_SEEDS", 3000)
	for _, m := range AllMutants() {
		m := m
		t.Run(m.String(), func(t *testing.T) {
			cfg := m.RunConfig()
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
			t.Fatalf("mutant %s was NOT caught in %d seeds", m, limit)
		})
	}
}

// The replicated catalog on top of the Raft group: clients behind a lossy,
// duplicating network, and the history they see checked for linearizability.
func TestCatalogSeeds(t *testing.T) {
	n := envInt("CAT_SEEDS", 200)
	if testing.Short() && os.Getenv("CAT_SEEDS") == "" {
		n = 30
	}
	start := int64(envInt("CAT_START", 1))
	for _, nodes := range []int{3, 5} {
		cfg := DefaultCatalogConfig()
		cfg.Nodes = nodes
		var total Stats
		for seed := start; seed < start+int64(n); seed++ {
			res := Run(seed, cfg, Options{})
			if res.Err != nil {
				t.Fatalf("%d nodes: %v\nreplay it with: ./bin/dedup simulate-raft --catalog --nodes %d --seed %d --trace", nodes, res.Err, nodes, seed)
			}
			total.Add(res.Stats)
		}
		t.Logf("%d nodes, %d seeds: %+v", nodes, n, total)
		if n >= 30 {
			switch {
			case total.CatOps < 20*n:
				t.Fatalf("clients completed only %d operations in %d runs", total.CatOps, n)
			case total.CatUnknown == 0:
				t.Fatal("no write ever had an unknown outcome, so the indeterminate path was never exercised")
			case total.CatRepeatReplies == 0:
				t.Fatal("no client ever got the response to a repeated request")
			case total.CatDuplicated == 0 || total.CatDropped == 0:
				t.Fatal("the client network never lost or duplicated a message")
			case total.CatGaveUp > 0:
				t.Fatalf("the linearizability checker gave up on %d histories; lower the operation rate or raise the budget", total.CatGaveUp)
			}
		}
	}
}

func TestCatalogSimIsDeterministic(t *testing.T) {
	cfg := DefaultCatalogConfig()
	for seed := int64(1); seed <= 6; seed++ {
		a := Run(seed, cfg, Options{KeepTrace: true})
		b := Run(seed, cfg, Options{KeepTrace: true})
		if a.Digest != b.Digest || (a.Err == nil) != (b.Err == nil) {
			t.Fatalf("catalog seed %d is not deterministic", seed)
		}
	}
}

// Without collision puts, the only way to bring back a deleted or published ID is
// a delayed or duplicated copy of its owner's own request. The finished-ID rule
// and idempotent puts exist for exactly this, so the simulator must catch a
// machine that lacks them by this path alone.
func TestCatalogDelayedDuplicateBugsAreCaughtWithoutCollisions(t *testing.T) {
	limit := envInt("RAFT_MUTANT_SEEDS", 3000)
	for _, m := range []Mutant{MutNoFinishedIDs, MutNonIdempotentPut} {
		m := m
		t.Run(m.String(), func(t *testing.T) {
			cfg := m.RunConfig()
			cfg.CatNoCollisions = true
			for seed := int64(1); seed <= int64(limit); seed++ {
				res := Run(seed, cfg, Options{})
				if res.Err == nil {
					continue
				}
				var v *Violation
				if errors.As(res.Err, &v) && v.Inv == "R4" {
					t.Logf("caught at seed %d: %s", seed, firstLine(v.Msg))
					return
				}
				t.Fatalf("seed %d failed for a reason other than R4: %v", seed, res.Err)
			}
			t.Fatalf("mutant %s was NOT caught in %d seeds without collisions", m, limit)
		})
	}
}

// The control for the test above: the correct stack passes the same environment.
func TestCatalogSeedsWithoutCollisions(t *testing.T) {
	n := envInt("CAT_SEEDS", 100)
	if testing.Short() && os.Getenv("CAT_SEEDS") == "" {
		n = 20
	}
	cfg := DefaultCatalogConfig()
	cfg.CatNoCollisions = true
	for seed := int64(1); seed <= int64(n); seed++ {
		if res := Run(seed, cfg, Options{}); res.Err != nil {
			t.Fatalf("%v\nreplay it with: dedup simulate-raft --catalog --no-collisions --seed %d --trace", res.Err, seed)
		}
	}
}
