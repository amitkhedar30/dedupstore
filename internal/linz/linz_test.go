package linz

import (
	"fmt"
	"strings"
	"testing"
)

// A single register, initially 0. In is regOp, Out is the value a read returned.
type regOp struct {
	write bool
	val   int
}

var register = Model{
	Init: func() any { return 0 },
	Step: func(state any, op Op) (any, bool) {
		in := op.In.(regOp)
		if in.write {
			return in.val, true
		}
		if op.Optional {
			return state, true
		}
		return state, op.Out.(int) == state.(int)
	},
	Key: func(state any) string { return fmt.Sprint(state) },
	Describe: func(op Op) string {
		in := op.In.(regOp)
		if in.write {
			return fmt.Sprintf("w(%d)", in.val)
		}
		return fmt.Sprintf("r->%v", op.Out)
	},
}

func w(id int, call, ret int64, v int) Op {
	return Op{ID: id, Call: call, Return: ret, In: regOp{true, v}}
}
func r(id int, call, ret int64, got int) Op {
	return Op{ID: id, Call: call, Return: ret, In: regOp{false, 0}, Out: got}
}

// wUnknown is a write whose client never heard back.
func wUnknown(id int, call int64, v int) Op {
	return Op{ID: id, Call: call, Return: Infinity, Optional: true, In: regOp{true, v}}
}

func check(t *testing.T, name string, ops []Op, wantOK bool) {
	t.Helper()
	res := Check(register, ops, 0)
	if res.OK != wantOK {
		t.Errorf("%s: linearizable = %v, want %v (%s)", name, res.OK, wantOK, res.Msg)
	}
}

func TestSequentialHistories(t *testing.T) {
	check(t, "write then read the write", []Op{w(1, 1, 2, 5), r(2, 3, 4, 5)}, true)
	check(t, "read the initial value", []Op{r(1, 1, 2, 0)}, true)
	check(t, "a read of a value nobody wrote", []Op{r(1, 1, 2, 7)}, false)
	check(t, "empty history", nil, true)
}

func TestStaleReadAfterAWriteReturned(t *testing.T) {
	// The write finished before the read began, yet the read saw the old value.
	check(t, "stale read", []Op{w(1, 1, 2, 5), r(2, 3, 4, 0)}, false)
}

func TestConcurrentWriteAndReadMaySeeEither(t *testing.T) {
	check(t, "read the old value", []Op{w(1, 1, 4, 5), r(2, 2, 3, 0)}, true)
	check(t, "read the new value", []Op{w(1, 1, 4, 5), r(2, 2, 3, 5)}, true)
}

func TestReadsCannotGoBackwards(t *testing.T) {
	// r1 sees the new value and finishes; r2 starts after it and sees the old one.
	check(t, "new then old", []Op{w(1, 1, 10, 5), r(2, 2, 3, 5), r(3, 4, 5, 0)}, false)
	check(t, "old then new", []Op{w(1, 1, 10, 5), r(2, 2, 3, 0), r(3, 4, 5, 5)}, true)
}

func TestTwoWritersAndAnObserver(t *testing.T) {
	// w(1) and w(2) overlap and both returned before the reads began. The register
	// then holds one value, so the readers cannot see 1 and then 2.
	check(t, "1 then 2", []Op{w(1, 1, 6, 1), w(2, 1, 6, 2), r(3, 7, 8, 1), r(4, 9, 10, 2)}, false)
	// Both writes returned before the reads began; the reads must agree with
	// one final order, and they cannot see 1, then 2, then 1.
	check(t, "1 2 1", []Op{w(1, 1, 2, 1), w(2, 3, 4, 2), r(3, 5, 6, 2), r(4, 7, 8, 1)}, false)
	check(t, "overlapping writers, readers see 2 then 2", []Op{w(1, 1, 6, 1), w(2, 1, 6, 2), r(3, 7, 8, 2), r(4, 9, 10, 2)}, true)
}

func TestUnknownWriteMayHaveTakenEffectOrNot(t *testing.T) {
	check(t, "it took effect", []Op{wUnknown(1, 1, 5), r(2, 2, 3, 5)}, true)
	check(t, "it did not", []Op{wUnknown(1, 1, 5), r(2, 2, 3, 0)}, true)
	// It may take effect after the client moved on: 0 now, 5 later.
	check(t, "it took effect late", []Op{wUnknown(1, 1, 5), r(2, 2, 3, 0), r(3, 4, 5, 5)}, true)
	// But once seen it stays: 5 then 0 with no other write is impossible.
	check(t, "it vanished", []Op{wUnknown(1, 1, 5), r(2, 2, 3, 5), r(3, 4, 5, 0)}, false)
	// An unknown write cannot take effect before it was called.
	check(t, "effect before the call", []Op{r(1, 1, 2, 5), wUnknown(2, 3, 5)}, false)
}

func TestUnknownWriteExplainsAnOtherwiseImpossibleRead(t *testing.T) {
	// Without the unknown write, nothing could have produced 9.
	check(t, "9 with an unknown write of 9", []Op{wUnknown(1, 1, 9), r(2, 5, 6, 9)}, true)
	check(t, "9 without one", []Op{r(1, 5, 6, 9)}, false)
}

func TestFailureReportsTheLongestPrefix(t *testing.T) {
	res := Check(register, []Op{w(1, 1, 2, 5), r(2, 3, 4, 0)}, 0)
	if res.OK || len(res.Prefix) != 1 || res.Prefix[0] != 1 {
		t.Fatalf("expected the write to be the longest valid prefix: %+v", res)
	}
}

func TestBudgetIsRespected(t *testing.T) {
	// Many overlapping optional writes with an impossible read make the search wide.
	var ops []Op
	for i := 1; i <= 14; i++ {
		ops = append(ops, wUnknown(i, int64(i), i))
	}
	ops = append(ops, r(100, 50, 51, 99))
	res := Check(register, ops, 200)
	if res.OK || !res.GaveUp {
		t.Fatalf("expected the search to give up within a 200-step budget: %+v", res)
	}
	// With no budget it finishes, and says no.
	full := Check(register, ops, 0)
	if full.OK || full.GaveUp {
		t.Fatalf("expected a definite no: %+v", full)
	}
}

func TestMemoisationKeepsAWideHistoryTractable(t *testing.T) {
	// Ten independent reads of 0 are all concurrent; without memoisation this is 10!.
	var ops []Op
	for i := 1; i <= 10; i++ {
		ops = append(ops, r(i, 1, 100, 0))
	}
	ops = append(ops, r(11, 1, 100, 7)) // the one that cannot be satisfied
	res := Check(register, ops, 1_000_000)
	if res.OK || res.GaveUp {
		t.Fatalf("expected a definite no within the budget: %+v", res)
	}
}

func TestFailureNamesTheOperationsItCouldNotPlace(t *testing.T) {
	res := Check(register, []Op{w(1, 1, 2, 5), r(2, 3, 4, 0)}, 0)
	if res.OK || !strings.Contains(res.Msg, "could not place") || !strings.Contains(res.Msg, "r->0") {
		t.Fatalf("the message should name the read that could not be placed: %q", res.Msg)
	}
}
