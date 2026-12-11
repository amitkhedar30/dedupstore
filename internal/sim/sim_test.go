package sim

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/cluster"
	"github.com/amitkhedar30/dedupstore/internal/store"
)

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

func firstDiff(a, b []string) string {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			return fmt.Sprintf("line %d:\n  first:  %s\n  second: %s", i, a[i], b[i])
		}
	}
	return fmt.Sprintf("the traces have different lengths (%d and %d lines)", len(a), len(b))
}

// The same seed must give the same run, down to the last trace line. Any
// difference means something nondeterministic leaked into the simulation.
func TestSimIsDeterministic(t *testing.T) {
	cfg := DefaultConfig()
	digests := map[string]bool{}
	for seed := int64(1); seed <= 12; seed++ {
		a := Run(seed, cfg, Options{KeepTrace: true})
		b := Run(seed, cfg, Options{KeepTrace: true})
		if a.Err != nil {
			t.Fatalf("%v", a.Err)
		}
		if b.Err != nil {
			t.Fatalf("%v", b.Err)
		}
		if a.Digest != b.Digest || a.Steps != b.Steps {
			t.Fatalf("seed %d is not deterministic: %d vs %d steps\n%s", seed, a.Steps, b.Steps, firstDiff(a.Trace, b.Trace))
		}
		digests[a.Digest] = true
	}
	if len(digests) < 10 {
		t.Fatalf("12 different seeds gave only %d different traces", len(digests))
	}
}

// The main test: many seeds, every invariant checked after every step.
func TestSimSeeds(t *testing.T) {
	n := envInt("SIM_SEEDS", 100)
	if testing.Short() && os.Getenv("SIM_SEEDS") == "" {
		n = 20
	}
	start := int64(envInt("SIM_START", 1))
	cfg := DefaultConfig()

	var total Stats
	steps := 0
	for seed := start; seed < start+int64(n); seed++ {
		res := Run(seed, cfg, Options{})
		if res.Err != nil {
			t.Fatalf("%v\nreplay it with: SIM_TRACE_SEED=%d go test ./internal/sim -run TestSimReplay -v", res.Err, seed)
		}
		total.Add(res.Stats)
		steps += res.Steps
	}
	t.Logf("%d seeds, %d steps: %+v", n, steps, total)

	if total.BackupsPinFailed != 0 || total.BackupsExpired != 0 {
		t.Fatalf("without faults, jumps or pauses no backup should fail its confirm or promote step, got %d and %d",
			total.BackupsPinFailed, total.BackupsExpired)
	}

	// A simulator that does nothing would also report no violations, so check
	// that the runs really exercised the system.
	if n >= 50 {
		switch {
		case total.Backups == 0:
			t.Fatal("no backup ever succeeded")
		case total.Restores == 0:
			t.Fatal("no snapshot was ever restored and checked")
		case total.Deleted == 0:
			t.Fatal("no snapshot was ever deleted")
		case total.GCGarbage == 0:
			t.Fatal("garbage collection never found any garbage")
		case total.GCDeleted == 0:
			t.Fatal("garbage collection never deleted anything during a run")
		}
	}
}

// Replays one seed and prints its whole trace.
func TestSimReplay(t *testing.T) {
	v := os.Getenv("SIM_TRACE_SEED")
	if v == "" {
		t.Skip("set SIM_TRACE_SEED=<seed> to replay a seed with its full trace")
	}
	seed, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := ConfigByName(os.Getenv("SIM_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	res := Run(seed, cfg, Options{KeepTrace: true})
	for _, l := range res.Trace {
		t.Log(l)
	}
	t.Logf("seed %d: %d steps, digest %s, %+v", seed, res.Steps, res.Digest, res.Stats)
	if res.Err != nil {
		t.Fatal(res.Err)
	}
}

// A checker that never fails proves nothing: make sure S1 catches a lost chunk.
func TestS1CheckerDetectsLoss(t *testing.T) {
	w, err := newWorld(1, DefaultConfig(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()

	repo := w.newRepo("t")
	if w.setupErr != nil {
		t.Fatal(w.setupErr)
	}
	data := make([]byte, 120<<10)
	rand.New(rand.NewSource(3)).Read(data)
	src := filepath.Join(w.tmp, "src")
	if err := writeTree(src, tree{"a.bin": data}); err != nil {
		t.Fatal(err)
	}
	id, _, err := repo.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.checkS1(); err != nil {
		t.Fatalf("S1 failed on a healthy cluster: %v", err)
	}

	snap, err := w.repo.LoadSnapshot(id)
	if err != nil {
		t.Fatal(err)
	}
	h := store.Hash(snap.Files[0].Chunks[0].Hash)
	for _, n := range w.nodes {
		delete(n.chunks, h)
	}
	w.copyLoss = true
	err = w.checkS1()
	if err == nil || !strings.Contains(err.Error(), "S1") {
		t.Fatalf("S1 did not notice that a chunk was lost everywhere: %v", err)
	}
}

// ---- Conformance: SimNode behaves like a node backed by a real store. ----

func chunkFile(dir string, h store.Hash) string {
	name := hex.EncodeToString(h[:])
	return filepath.Join(dir, name[:2], name[2:])
}

func TestSimNodeConformsToRealNode(t *testing.T) {
	t.Run("real", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "chunks")
		s, err := store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		runNodeContract(t, cluster.NewLocalNode("n", s),
			func(h store.Hash, d time.Duration) {
				old := time.Now().Add(-d)
				if err := os.Chtimes(chunkFile(dir, h), old, old); err != nil {
					t.Fatal(err)
				}
			},
			func(h store.Hash) {
				p := chunkFile(dir, h)
				raw, err := os.ReadFile(p)
				if err != nil {
					t.Fatal(err)
				}
				raw[10] ^= 0xFF
				if err := os.WriteFile(p, raw, 0o644); err != nil {
					t.Fatal(err)
				}
			},
			time.Sleep)
	})
	t.Run("sim", func(t *testing.T) {
		clock := NewClock(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
		n := NewSimNode("n", clock, 90*time.Minute) // a skewed clock must not matter
		runNodeContract(t, n,
			func(h store.Hash, d time.Duration) { n.Age(h, d) },
			func(h store.Hash) { n.Corrupt(h) },
			clock.Advance)
	})
}

// runNodeContract is the script both implementations must pass.
func runNodeContract(t *testing.T, n cluster.Node, age func(store.Hash, time.Duration), corrupt func(store.Hash), wait func(time.Duration)) {
	t.Helper()
	rng := rand.New(rand.NewSource(7))
	const count = 40
	blobs := make([][]byte, count)
	hs := make([]store.Hash, count)
	chunks := make([]cluster.Chunk, count)
	for i := range blobs {
		blobs[i] = make([]byte, 500+rng.Intn(3000))
		rng.Read(blobs[i])
		hs[i] = sha256.Sum256(blobs[i])
		chunks[i] = cluster.Chunk{Hash: hs[i], Data: blobs[i]}
	}
	unknown := sha256.Sum256([]byte("unknown"))

	// An empty node.
	if got, more, err := n.List(nil, 10); err != nil || len(got) != 0 || more {
		t.Fatalf("List on an empty node: %v more=%v err=%v", got, more, err)
	}
	if _, _, err := n.List(nil, 0); err == nil {
		t.Fatal("List with a zero limit should fail")
	}

	// Store everything. HasBatch and Has agree.
	if err := n.PutBatch(chunks); err != nil {
		t.Fatal(err)
	}
	query := append(append([]store.Hash{}, hs...), unknown)
	present, err := n.HasBatch(query)
	if err != nil || len(present) != len(query) {
		t.Fatalf("HasBatch: %v err=%v", present, err)
	}
	for i, p := range present {
		if want := i < count; p != want {
			t.Fatalf("HasBatch[%d] = %v, want %v", i, p, want)
		}
	}
	if ok, err := n.Has(hs[5]); err != nil || !ok {
		t.Fatalf("Has of a stored chunk: %v %v", ok, err)
	}
	if ok, err := n.Has(unknown); err != nil || ok {
		t.Fatalf("Has of an unknown chunk: %v %v", ok, err)
	}

	// List returns everything in hash order, page by page.
	listAll := func() []store.Hash {
		var out []store.Hash
		var after *store.Hash
		for {
			page, more, err := n.List(after, 7)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, page...)
			if !more {
				return out
			}
			last := page[len(page)-1]
			after = &last
		}
	}
	sorted := append([]store.Hash{}, hs...)
	sort.Slice(sorted, func(i, j int) bool { return bytes.Compare(sorted[i][:], sorted[j][:]) < 0 })
	listed := listAll()
	if len(listed) != count {
		t.Fatalf("List returned %d chunks, want %d", len(listed), count)
	}
	for i := range sorted {
		if listed[i] != sorted[i] {
			t.Fatalf("List is not in hash order at position %d", i)
		}
	}

	// Get returns what was stored, and the right errors.
	for i, h := range hs {
		got, err := n.Get(h)
		if err != nil || !bytes.Equal(got, blobs[i]) {
			t.Fatalf("Get %d: err=%v", i, err)
		}
	}
	if _, err := n.Get(unknown); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("Get of an unknown chunk: %v, want ErrNotFound", err)
	}

	// A wrong hash rejects the batch and stores nothing.
	if err := n.PutBatch([]cluster.Chunk{{Hash: unknown, Data: blobs[0]}}); !errors.Is(err, store.ErrHashMismatch) {
		t.Fatalf("PutBatch with a wrong hash: %v, want ErrHashMismatch", err)
	}
	if ok, _ := n.Has(unknown); ok {
		t.Fatal("a rejected chunk was stored")
	}

	// Verify, corruption and quarantine.
	if st, err := n.Verify(hs, false); err != nil || len(st) != count {
		t.Fatalf("Verify: %v %v", st, err)
	} else {
		for i, s := range st {
			if s != store.StatusOK {
				t.Fatalf("Verify[%d] = %v, want ok", i, s)
			}
		}
	}
	corrupt(hs[3])
	if st, err := n.Verify([]store.Hash{hs[3]}, false); err != nil || st[0] != store.StatusCorrupt {
		t.Fatalf("Verify of a corrupt chunk: %v %v", st, err)
	}
	if _, err := n.Get(hs[3]); !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("Get of a corrupt chunk: %v, want ErrCorrupt", err)
	}
	if st, err := n.Verify([]store.Hash{hs[3]}, true); err != nil || st[0] != store.StatusCorrupt {
		t.Fatalf("Verify with quarantine: %v %v (it reports the state it found)", st, err)
	}
	if st, err := n.Verify([]store.Hash{hs[3]}, false); err != nil || st[0] != store.StatusMissing {
		t.Fatalf("Verify after quarantine: %v %v, want missing", st, err)
	}
	if ok, _ := n.Has(hs[3]); ok {
		t.Fatal("a quarantined chunk must not be reported present")
	}
	if len(listAll()) != count-1 {
		t.Fatal("List must not include a quarantined chunk")
	}
	if err := n.PutBatch([]cluster.Chunk{chunks[3]}); err != nil { // stored again
		t.Fatal(err)
	}
	if got, err := n.Get(hs[3]); err != nil || !bytes.Equal(got, blobs[3]) {
		t.Fatalf("Get after re-storing: %v", err)
	}

	tok, err := n.BeginGC(time.Hour)
	if err != nil || tok == 0 {
		t.Fatalf("BeginGC: token=%d err=%v", tok, err)
	}

	// Ages. Chunks 10-19 become old. Chunks 20-29 become old and are then
	// refreshed by HasBatch. Everything else is fresh.
	for i := 10; i < 30; i++ {
		age(hs[i], 3*time.Hour)
	}
	if got, err := n.HasBatch(hs[20:30]); err != nil || len(got) != 10 {
		t.Fatalf("HasBatch: %v %v", got, err)
	}
	statuses, freed, err := n.DeleteOld(query, time.Hour, tok)
	if err != nil || len(statuses) != len(query) {
		t.Fatalf("DeleteOld: %v err=%v", statuses, err)
	}
	var wantFreed int64
	for i, s := range statuses {
		want := store.DeleteTooYoung
		switch {
		case i >= 10 && i < 20:
			want = store.DeleteDeleted
			wantFreed += int64(len(blobs[i]))
		case i == count:
			want = store.DeleteMissing
		}
		if s != want {
			t.Fatalf("DeleteOld[%d] = %v, want %v", i, s, want)
		}
	}
	if freed != wantFreed {
		t.Fatalf("DeleteOld freed %d bytes, want %d", freed, wantFreed)
	}
	for i := range hs {
		ok, _ := n.Has(hs[i])
		if want := !(i >= 10 && i < 20); ok != want {
			t.Fatalf("after DeleteOld, Has[%d] = %v, want %v", i, ok, want)
		}
	}
	if len(listAll()) != count-10 {
		t.Fatal("List after DeleteOld has the wrong length")
	}

	// PutBatch on a chunk that already exists must not refresh it.
	age(hs[35], 3*time.Hour)
	if err := n.PutBatch([]cluster.Chunk{chunks[35]}); err != nil {
		t.Fatal(err)
	}
	if st, _, err := n.DeleteOld([]store.Hash{hs[35]}, time.Hour, tok); err != nil || st[0] != store.DeleteDeleted {
		t.Fatalf("a chunk re-stored by PutBatch should still be old: %v %v", st, err)
	}

	// Leases. DeleteOld needs the token of the newest BeginGC, and only until it expires.
	if _, _, err := n.DeleteOld([]store.Hash{hs[36]}, 0, 0); !errors.Is(err, store.ErrLeaseExpired) {
		t.Fatalf("DeleteOld without a token: %v, want ErrLeaseExpired", err)
	}
	t1, err := n.BeginGC(time.Hour)
	if err != nil || t1 == 0 {
		t.Fatalf("BeginGC: %d %v", t1, err)
	}
	t2, err := n.BeginGC(time.Hour)
	if err != nil || t2 == 0 || t2 == t1 {
		t.Fatalf("a second BeginGC must give a new token: %d %d %v", t1, t2, err)
	}
	if _, _, err := n.DeleteOld([]store.Hash{hs[36]}, time.Hour, t1); !errors.Is(err, store.ErrLeaseExpired) {
		t.Fatalf("a replaced token: %v, want ErrLeaseExpired", err)
	}
	if st, _, err := n.DeleteOld([]store.Hash{hs[36]}, time.Hour, t2); err != nil || st[0] != store.DeleteTooYoung {
		t.Fatalf("the current token on a fresh chunk: %v %v, want too young", st, err)
	}
	t3, err := n.BeginGC(200 * time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	wait(600 * time.Millisecond)
	if _, _, err := n.DeleteOld([]store.Hash{hs[36]}, time.Hour, t3); !errors.Is(err, store.ErrLeaseExpired) {
		t.Fatalf("after the lease ran out: %v, want ErrLeaseExpired", err)
	}
}

// The deletion checks must fire on a young copy (I2) and on a chunk that was
// referenced at GC's mark (I1), and stay quiet on an old, unreferenced copy.
func TestDeletionChecksFireAndStayQuiet(t *testing.T) {
	w, err := newWorld(1, DefaultConfig(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	n := w.nodes[0]
	var h store.Hash
	h[0] = 7
	old := 10 * w.cfg.Grace

	w.checkDeleted(n, []DeletedCopy{{Hash: h, Age: old}})
	if w.failure != nil {
		t.Fatalf("an old, unreferenced copy was flagged: %v", w.failure)
	}

	w.checkDeleted(n, []DeletedCopy{{Hash: h, Age: w.cfg.Grace / 2}})
	var v *Violation
	if !errors.As(w.failure, &v) || v.Inv != "I2" {
		t.Fatalf("a young copy should violate I2, got %v", w.failure)
	}

	w.failure = nil
	w.gcMark = map[store.Hash]string{h: "snap-1"}
	w.checkDeleted(n, []DeletedCopy{{Hash: h, Age: old}})
	if !errors.As(w.failure, &v) || v.Inv != "I1" {
		t.Fatalf("a chunk referenced at the mark should violate I1, got %v", w.failure)
	}
}
