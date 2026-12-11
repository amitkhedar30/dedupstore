package sim

import (
	"errors"
	"os"
	"testing"
)

var metaConfigs = []string{"meta", "meta-chaos", "meta-stalls", "meta-outage"}

func invOf(err error) string {
	var v *Violation
	if errors.As(err, &v) {
		return v.Inv
	}
	return "other"
}

// The same seed must give the same run, group included.
func TestMetaIsDeterministic(t *testing.T) {
	for _, name := range []string{"meta-chaos", "meta-outage"} {
		cfg, err := ConfigByName(name)
		if err != nil {
			t.Fatal(err)
		}
		for seed := int64(1); seed <= 5; seed++ {
			a := Run(seed, cfg, Options{KeepTrace: true})
			b := Run(seed, cfg, Options{KeepTrace: true})
			if a.Digest != b.Digest || a.Steps != b.Steps || (a.Err == nil) != (b.Err == nil) {
				t.Fatalf("%s seed %d is not deterministic: %d vs %d steps\n%s", name, seed, a.Steps, b.Steps, firstDiff(a.Trace, b.Trace))
			}
		}
	}
}

// The whole system over a replicated catalog, with every invariant checked.
func TestMetaSeeds(t *testing.T) {
	n := envInt("SIM_SEEDS", 40)
	if testing.Short() && os.Getenv("SIM_SEEDS") == "" {
		n = 10
	}
	start := int64(envInt("SIM_START", 1))
	for _, name := range metaConfigs {
		cfg, _ := ConfigByName(name)
		var total Stats
		for seed := start; seed < start+int64(n); seed++ {
			res := Run(seed, cfg, Options{})
			if res.Err != nil {
				t.Fatalf("%v\nreplay it with: SIM_CONFIG=%s SIM_TRACE_SEED=%d go test ./internal/sim -run TestSimReplay -v", res.Err, name, seed)
			}
			total.Add(res.Stats)
		}
		t.Logf("%s: %d seeds: %+v", name, n, total)
		if total.Backups == 0 {
			t.Fatalf("%s: no backup ever succeeded", name)
		}
		if name == "meta" && (total.MetaNoAnswer != 0 || total.BackupsUnknown != 0) {
			t.Fatalf("meta has no faults, yet %d calls got no answer and %d backups were unknown", total.MetaNoAnswer, total.BackupsUnknown)
		}
		if name == "meta-outage" && n >= 20 && (total.BackupsUnknown == 0 || total.GCNoCatalog == 0) {
			t.Fatalf("meta-outage exercised nothing: %d unknown backups, %d GC runs without the catalog", total.BackupsUnknown, total.GCNoCatalog)
		}
	}
}

// A checker that cannot fail proves nothing: every planted bug in the metadata
// path must be caught by a named invariant. A "harness" failure does not count.
func TestMetaMutantsAreCaught(t *testing.T) {
	limit := envInt("SIM_SEEDS", 80)
	for _, m := range AllMetaMutants() {
		cfg := m.RunConfig()
		caught := ""
		for seed := int64(1); seed <= int64(limit); seed++ {
			res := Run(seed, cfg, Options{})
			if res.Err != nil && invOf(res.Err) != "harness" {
				caught = invOf(res.Err)
				t.Logf("%s: caught at seed %d by %s", m, seed, caught)
				break
			}
		}
		if caught == "" {
			t.Errorf("%s was not caught in %d seeds of %s", m, limit, m.ConfigName())
		}
	}
}

// The control for MetaNoAnswerIsNo: where nothing ever goes unanswered, the
// planted bug cannot show, so nothing may fire.
func TestMetaNoAnswerMutantIsQuietWithoutFaults(t *testing.T) {
	cfg, _ := ConfigByName("meta")
	cfg.MetaMutant = MetaNoAnswerIsNo
	for seed := int64(1); seed <= 40; seed++ {
		if res := Run(seed, cfg, Options{}); res.Err != nil {
			t.Fatalf("seed %d: %v", seed, res.Err)
		}
	}
}

// Seed 1379 of meta-chaos once failed R3 because the check demanded that a
// leader of term 25, elected on a delayed vote after term 26 already had a
// leader, hold an entry that term 26 had committed. Leader completeness only
// concerns entries committed in lower terms. The seed must stay clean.
func TestMetaStaleLeaderElectedOnDelayedVote(t *testing.T) {
	cfg, _ := ConfigByName("meta-chaos")
	if res := Run(1379, cfg, Options{}); res.Err != nil {
		t.Fatal(res.Err)
	}
}
