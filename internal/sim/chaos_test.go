package sim

import (
	"errors"
	"os"
	"sort"
	"strings"
	"testing"
)

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// Determinism must survive the new sources of randomness: faults, jumps, pauses, stalls.
func TestSimChaosIsDeterministic(t *testing.T) {
	for _, name := range []string{"chaos", "stalls"} {
		cfg, err := ConfigByName(name)
		if err != nil {
			t.Fatal(err)
		}
		for seed := int64(1); seed <= 8; seed++ {
			a := Run(seed, cfg, Options{KeepTrace: true})
			b := Run(seed, cfg, Options{KeepTrace: true})
			if a.Digest != b.Digest || a.Steps != b.Steps || (a.Err == nil) != (b.Err == nil) {
				t.Fatalf("%s seed %d is not deterministic: %d vs %d steps\n%s",
					name, seed, a.Steps, b.Steps, firstDiff(a.Trace, b.Trace))
			}
		}
	}
}

// Faults, clock jumps and pauses, with every invariant checked after every step.
func TestSimChaosSeeds(t *testing.T) {
	n := envInt("SIM_SEEDS", 200)
	if testing.Short() && os.Getenv("SIM_SEEDS") == "" {
		n = 30
	}
	start := int64(envInt("SIM_START", 1))
	cfg := ChaosConfig()

	var total Stats
	steps := 0
	for seed := start; seed < start+int64(n); seed++ {
		res := Run(seed, cfg, Options{})
		if res.Err != nil {
			t.Fatalf("%v\nreplay it with: SIM_CONFIG=chaos SIM_TRACE_SEED=%d go test ./internal/sim -run TestSimReplay -v", res.Err, seed)
		}
		total.Add(res.Stats)
		steps += res.Steps
	}
	t.Logf("%d seeds, %d steps: %+v", n, steps, total)

	if n >= 50 {
		switch {
		case total.Backups == 0:
			t.Fatal("no backup ever succeeded")
		case total.Restores == 0:
			t.Fatal("no snapshot was ever restored and checked")
		case total.Faults == 0:
			t.Fatal("no fault was ever injected")
		case total.Crashes == 0:
			t.Fatal("no node ever crashed")
		case total.Jumps == 0:
			t.Fatal("the clock never jumped")
		case total.Corruptions == 0:
			t.Fatal("no copy was ever corrupted")
		case total.ReadFaults == 0:
			t.Fatal("the snapshot store was never made unreadable")
		case total.GCDeleted == 0:
			t.Fatal("garbage collection never deleted anything")
		case total.GCTooSlow == 0:
			t.Fatal("no garbage collection ever ran past its lease")
		}
	}
}

// The point of the pending-record and lease protocol: processes that are paused
// for longer than the grace period, at the worst moments, still lose nothing.
func TestSimStallSeeds(t *testing.T) {
	n := envInt("SIM_SEEDS", 200)
	if testing.Short() && os.Getenv("SIM_SEEDS") == "" {
		n = 30
	}
	start := int64(envInt("SIM_START", 1))
	cfg := StallConfig()

	var total Stats
	for seed := start; seed < start+int64(n); seed++ {
		res := Run(seed, cfg, Options{})
		if res.Err != nil {
			t.Fatalf("%v\nreplay it with: SIM_CONFIG=stalls SIM_TRACE_SEED=%d go test ./internal/sim -run TestSimReplay -v", res.Err, seed)
		}
		total.Add(res.Stats)
	}
	t.Logf("%d seeds: %+v", n, total)

	if n >= 50 {
		switch {
		case total.Stalls == 0:
			t.Fatal("no process was ever stalled")
		case total.PendingExpired == 0:
			t.Fatal("garbage collection never expired a pending record")
		case total.BackupsExpired+total.BackupsPinFailed == 0:
			t.Fatal("no backup was ever stopped by the confirm or promote step")
		case total.GCTooSlow == 0:
			t.Fatal("no garbage collection was ever stopped by its lease")
		}
	}
}

// A simulator whose checks cannot fail proves nothing: every planted bug must be caught.
func TestMutantsAreCaught(t *testing.T) {
	limit := envInt("SIM_MUTANT_SEEDS", 2000)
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
					t.Logf("caught at seed %d under %s: invariant %s: %s", seed, m.ConfigName(), v.Inv, firstLine(v.Msg))
					return
				}
				t.Fatalf("seed %d failed for a reason other than an invariant: %v", seed, res.Err)
			}
			t.Fatalf("mutant %s was NOT caught in %d seeds under %s: the simulator cannot see this kind of bug yet", m, limit, m.ConfigName())
		})
	}
}

// Reports what breaks under a given configuration. Run it with SIM_STALLS=1.
func TestStallExperiment(t *testing.T) {
	if os.Getenv("SIM_STALLS") == "" {
		t.Skip("set SIM_STALLS=1 to run the experiment")
	}
	cfgName := os.Getenv("SIM_CONFIG")
	if cfgName == "" {
		cfgName = "stalls"
	}
	cfg, err := ConfigByName(cfgName)
	if err != nil {
		t.Fatal(err)
	}
	n := envInt("SIM_SEEDS", 1000)
	start := int64(envInt("SIM_START", 1))

	counts := map[string]int{}
	first := map[string]int64{}
	msg := map[string]string{}
	for seed := start; seed < start+int64(n); seed++ {
		res := Run(seed, cfg, Options{})
		if res.Err == nil {
			continue
		}
		var v *Violation
		if !errors.As(res.Err, &v) {
			t.Fatalf("seed %d failed for a reason other than an invariant: %v", seed, res.Err)
		}
		counts[v.Inv]++
		if _, ok := first[v.Inv]; !ok {
			first[v.Inv] = seed
			msg[v.Inv] = firstLine(v.Msg)
		}
	}
	var invs []string
	for inv := range counts {
		invs = append(invs, inv)
	}
	sort.Strings(invs)
	t.Logf("config %s, %d seeds", cfgName, n)
	if len(invs) == 0 {
		t.Logf("no invariant was violated")
	}
	for _, inv := range invs {
		t.Logf("%s: %d seeds, first seed %d: %s", inv, counts[inv], first[inv], msg[inv])
		t.Logf("  replay: SIM_CONFIG=%s SIM_TRACE_SEED=%d go test ./internal/sim -run TestSimReplay -v", cfgName, first[inv])
	}
}
