package catalog

import (
	"reflect"
	"testing"
)

func put(id string, created int64, manifest string) Command {
	return Command{Op: OpPutPending, ID: id, Created: created, Manifest: manifest}
}
func op(o Op, id string) Command { return Command{Op: o, ID: id} }

func status(t *testing.T, m *Machine, c Command, want Status) Result {
	t.Helper()
	r := m.Apply(c)
	if r.Status != want {
		t.Fatalf("%s: got %s, want %s", c, r.Status, want)
	}
	return r
}

func TestBackupLifecycle(t *testing.T) {
	m := New(Faults{})
	status(t, m, put("a", 10, "m1"), OK)
	if r := status(t, m, op(OpGet, "a"), OK); r.Where != InPending || r.Snap.Manifest != "m1" {
		t.Fatalf("get after put: %+v", r)
	}
	status(t, m, op(OpPromote, "a"), OK)
	if r := status(t, m, op(OpGet, "a"), OK); r.Where != InPublished {
		t.Fatalf("get after promote: %+v", r)
	}
	r := m.Apply(Command{Op: OpList})
	if len(r.Pending) != 0 || len(r.Published) != 1 {
		t.Fatalf("list: %+v", r)
	}
	status(t, m, op(OpDelete, "a"), OK)
	status(t, m, op(OpGet, "a"), ErrNotFound)
}

func TestRepeatedCommands(t *testing.T) {
	m := New(Faults{})
	status(t, m, put("a", 10, "m1"), OK)
	status(t, m, put("a", 10, "m1"), OK)             // same manifest: a repeat
	status(t, m, put("a", 10, "other"), ErrConflict) // different manifest
	status(t, m, op(OpPromote, "a"), OK)
	status(t, m, op(OpPromote, "a"), OK) // already published
	status(t, m, put("a", 10, "m1"), OK) // a repeat after publishing changes nothing
	if r := m.Apply(Command{Op: OpList}); len(r.Pending) != 0 || len(r.Published) != 1 {
		t.Fatalf("a repeated put after promote must not create a pending record: %+v", r)
	}
	status(t, m, op(OpDelete, "a"), OK)
	status(t, m, op(OpDelete, "a"), ErrNotFound)
	status(t, m, op(OpPromote, "zzz"), ErrNotPending)
	status(t, m, op(OpAbort, "zzz"), OK)
	status(t, m, op(OpAbort, "zzz"), OK)
}

// The scenario from the design: a delayed duplicate of a retried PutPending
// commits after the snapshot was published and deleted.
func TestDelayedDuplicateDoesNotResurrectADeletedSnapshot(t *testing.T) {
	m := New(Faults{})
	status(t, m, put("a", 10, "m1"), OK)
	status(t, m, op(OpPromote, "a"), OK)
	status(t, m, op(OpDelete, "a"), OK)

	status(t, m, put("a", 10, "m1"), ErrFinished) // the late duplicate
	status(t, m, op(OpPromote, "a"), ErrNotPending)
	if r := m.Apply(Command{Op: OpList}); len(r.Pending)+len(r.Published) != 0 {
		t.Fatalf("the deleted snapshot came back: %+v", r)
	}
}

func TestMutantNoFinishedIDsResurrects(t *testing.T) {
	m := New(Faults{NoFinishedIDs: true})
	status(t, m, put("a", 10, "m1"), OK)
	status(t, m, op(OpPromote, "a"), OK)
	status(t, m, op(OpDelete, "a"), OK)
	status(t, m, put("a", 10, "m1"), OK) // the planted bug accepts it
	status(t, m, op(OpPromote, "a"), OK)
	if r := m.Apply(Command{Op: OpList}); len(r.Published) != 1 {
		t.Fatalf("the planted bug should bring the deleted snapshot back: %+v", r)
	}
}

func TestMutantNonIdempotentPutDuplicatesPublishedSnapshot(t *testing.T) {
	m := New(Faults{NonIdempotentPut: true})
	status(t, m, put("a", 10, "m1"), OK)
	status(t, m, op(OpPromote, "a"), OK)
	status(t, m, put("a", 10, "m1"), OK)
	if r := m.Apply(Command{Op: OpList}); len(r.Pending) != 1 || len(r.Published) != 1 {
		t.Fatalf("the planted bug should leave the ID both pending and published: %+v", r)
	}
}

func TestExpireAndRead(t *testing.T) {
	m := New(Faults{})
	status(t, m, put("old", 100, "m"), OK)
	status(t, m, put("new", 900, "m"), OK)
	status(t, m, put("pub", 50, "m"), OK)
	status(t, m, op(OpPromote, "pub"), OK)

	r := m.Apply(Command{Op: OpExpireAndRead, Cutoff: 500})
	if !reflect.DeepEqual(r.Expired, []string{"old"}) {
		t.Fatalf("expired %v, want [old]", r.Expired)
	}
	if len(r.Pending) != 1 || r.Pending[0].ID != "new" || len(r.Published) != 1 || r.Published[0].ID != "pub" {
		t.Fatalf("the read part must show what is left: %+v", r)
	}
	status(t, m, op(OpPromote, "old"), ErrNotPending) // a stalled backup's promote fails
	status(t, m, put("old", 100, "m"), ErrFinished)

	again := m.Apply(Command{Op: OpExpireAndRead, Cutoff: 500})
	if len(again.Expired) != 0 || len(again.Pending) != 1 {
		t.Fatalf("a repeat must expire nothing new: %+v", again)
	}
}

// A put older than an applied cutoff is refused, so a repeated ExpireAndRead can
// never remove a record that was created after its first application.
func TestWatermarkRefusesAStalePutAndKeepsRepeatsHarmless(t *testing.T) {
	m := New(Faults{})
	m.Apply(Command{Op: OpExpireAndRead, Cutoff: 500})
	status(t, m, put("late", 400, "m"), ErrFinished)
	status(t, m, put("ok", 501, "m"), OK)
	m.Apply(Command{Op: OpExpireAndRead, Cutoff: 500}) // the delayed duplicate
	status(t, m, op(OpGet, "ok"), OK)
}

func TestCloneIsIndependentAndKeyIsCanonical(t *testing.T) {
	a := New(Faults{})
	a.Apply(put("x", 1, "m"))
	a.Apply(put("y", 2, "m"))
	c := a.Clone()
	c.Apply(op(OpPromote, "x"))
	if a.Key() == c.Key() {
		t.Fatal("the clone shares state with the original")
	}
	b := New(Faults{})
	b.Apply(put("y", 2, "m"))
	b.Apply(put("x", 1, "m"))
	if a.Key() != b.Key() {
		t.Fatal("the key depends on insertion order")
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	c := Command{Op: OpPutPending, ID: "s1", Created: 7, Manifest: "m", Req: 42}
	d, err := Decode(c.Encode())
	if err != nil || d != c {
		t.Fatalf("round trip: %+v, %v", d, err)
	}
	if _, err := Decode([]byte(`{"Op":99}`)); err == nil {
		t.Fatal("an unknown op must be rejected")
	}
	if _, err := Decode([]byte(`not json`)); err == nil {
		t.Fatal("garbage must be rejected")
	}
}

// Replicas that apply the same commands in the same order must agree, whatever
// the commands are.
func TestApplyIsDeterministic(t *testing.T) {
	cmds := []Command{
		put("a", 1, "m"), put("b", 2, "m"), op(OpPromote, "a"), {Op: OpExpireAndRead, Cutoff: 1},
		op(OpDelete, "a"), put("a", 1, "m"), op(OpAbort, "b"), put("c", 5, "m"), {Op: OpList},
	}
	x, y := New(Faults{}), New(Faults{})
	for _, c := range cmds {
		rx, ry := x.Apply(c), y.Apply(c)
		if !rx.Equal(ry) {
			t.Fatalf("%s: %s vs %s", c, rx, ry)
		}
	}
	if x.Key() != y.Key() {
		t.Fatal("replicas diverged")
	}
}
