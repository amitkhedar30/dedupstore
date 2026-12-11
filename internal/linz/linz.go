// Package linz decides whether a concurrent history of operations is
// linearizable with respect to a sequential model.
//
// An operation has a call time and a return time. A history is linearizable if
// the operations can be put in one total order so that (1) every operation that
// returned before another was called comes first, and (2) running them in that
// order against the model gives exactly the outputs the clients saw.
//
// An operation whose outcome is unknown, such as a write whose client gave up,
// is Optional: it may have taken effect at any point after its call, or never,
// and whatever it returned is not checked.
//
// The search is depth-first over the choice of which operation goes next,
// memoised on the pair (set of operations already placed, model state), as in
// the Wing and Gong algorithm with the optimisation used by Porcupine and
// Knossos. It is exponential in the worst case, so it takes a budget.
package linz

import (
	"crypto/sha256"
	"fmt"
	"sort"
	"strings"
)

// Infinity is the return time of an operation that never returned.
const Infinity = int64(1) << 62

// Op is one operation in a history. Times only need to be ordered: use a
// counter that is bumped at every call and every return, so no two are equal.
type Op struct {
	ID     int
	Call   int64
	Return int64 // Infinity if Optional
	// Optional marks an operation whose effect is unknown: it may take effect at
	// any point after Call, or not at all, and its output is not checked.
	Optional bool
	In, Out  any
}

// Model is a sequential specification. States must be treated as immutable:
// Step returns a new state and leaves its argument alone.
type Model struct {
	Init func() any
	// Step applies in to state. For an operation that is not Optional it reports
	// whether out is what the model returns; for an Optional one, out is nil and
	// ok is true unless the input itself is invalid.
	Step func(state any, op Op) (next any, ok bool)
	// Key returns a canonical string for a state, for memoising.
	Key func(state any) string
	// Describe renders an operation for error messages (optional).
	Describe func(op Op) string
}

// Result is the outcome of a check.
type Result struct {
	OK     bool
	GaveUp bool // the budget ran out before the search finished; OK is false
	Steps  int  // search steps used
	// Prefix is, when the history is not linearizable, the longest valid prefix
	// of a linearization that the search found. Its next operation could not be
	// placed in any way.
	Prefix []int
	Msg    string
}

type bitset []uint64

func newBitset(n int) bitset    { return make(bitset, (n+63)/64) }
func (b bitset) has(i int) bool { return b[i/64]&(1<<(i%64)) != 0 }
func (b bitset) set(i int)      { b[i/64] |= 1 << (i % 64) }
func (b bitset) clear(i int)    { b[i/64] &^= 1 << (i % 64) }
func (b bitset) key() string {
	var sb strings.Builder
	for _, w := range b {
		fmt.Fprintf(&sb, "%x.", w)
	}
	return sb.String()
}

// maxMemo bounds the memory of the search: the memo holds 16 bytes of hash per
// state, so this is a few hundred megabytes at most. Hitting it counts as giving up.
const maxMemo = 6_000_000

// Check searches for a linearization of ops. budget bounds the number of search
// steps; 0 means no bound.
func Check(m Model, ops []Op, budget int) Result {
	n := len(ops)
	required := 0
	for _, o := range ops {
		if !o.Optional {
			required++
		}
	}
	lin := newBitset(n)
	failed := map[[16]byte]struct{}{}
	var path, best []int
	steps := 0
	gaveUp := false

	var dfs func(state any, remaining int) bool
	dfs = func(state any, remaining int) bool {
		if remaining == 0 {
			return true
		}
		if len(path) > len(best) {
			best = append(best[:0], path...)
		}
		sum := sha256.Sum256([]byte(lin.key() + "|" + m.Key(state)))
		var memo [16]byte
		copy(memo[:], sum[:16]) // 128 bits: a collision would be a one-in-10^20 event
		if _, bad := failed[memo]; bad {
			return false
		}
		minRet := Infinity
		for i, o := range ops {
			if !lin.has(i) && !o.Optional && o.Return < minRet {
				minRet = o.Return
			}
		}
		// Required operations are tried before optional ones. An unknown write is
		// placed only when no required operation fits, which keeps the search small
		// on histories that are linearizable. The order changes how fast an answer
		// is found, never which answer it is.
		for pass := 0; pass < 2; pass++ {
			wantOptional := pass == 1
			for i, o := range ops {
				if lin.has(i) || o.Call >= minRet || o.Optional != wantOptional {
					continue
				}
				steps++
				if budget > 0 && steps > budget {
					gaveUp = true
					return false
				}
				next, ok := m.Step(state, o)
				if !ok {
					continue
				}
				lin.set(i)
				path = append(path, o.ID)
				rem := remaining
				if !o.Optional {
					rem--
				}
				if dfs(next, rem) {
					return true
				}
				path = path[:len(path)-1]
				lin.clear(i)
				if gaveUp {
					return false
				}
			}
		}
		if !gaveUp {
			if len(failed) >= maxMemo {
				gaveUp = true // out of memory budget: report it, never a wrong answer
				return false
			}
			failed[memo] = struct{}{}
		}
		return false
	}

	if dfs(m.Init(), required) {
		return Result{OK: true, Steps: steps}
	}
	res := Result{Steps: steps, GaveUp: gaveUp, Prefix: best}
	if gaveUp {
		res.Msg = fmt.Sprintf("gave up after %d steps", steps)
	} else {
		res.Msg = "no linearization exists; " + describePrefix(m, ops, best) + describeStuck(m, ops, best)
	}
	return res
}

// describeStuck names the first few required operations that the deepest
// attempt left unplaced, earliest return first. The earliest is the one that no
// order could fit.
func describeStuck(m Model, ops []Op, prefix []int) string {
	placed := map[int]bool{}
	for _, id := range prefix {
		placed[id] = true
	}
	var left []Op
	for _, o := range ops {
		if !o.Optional && !placed[o.ID] {
			left = append(left, o)
		}
	}
	sort.Slice(left, func(i, j int) bool { return left[i].Return < left[j].Return })
	if len(left) == 0 {
		return ""
	}
	if len(left) > 3 {
		left = left[:3]
	}
	desc := func(o Op) string {
		if m.Describe != nil {
			return m.Describe(o)
		}
		return fmt.Sprintf("op%d(%v -> %v)", o.ID, o.In, o.Out)
	}
	var sb strings.Builder
	sb.WriteString("; it then could not place, earliest return first: ")
	for i, o := range left {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(desc(o))
	}
	return sb.String()
}

func describePrefix(m Model, ops []Op, prefix []int) string {
	byID := map[int]Op{}
	for _, o := range ops {
		byID[o.ID] = o
	}
	desc := func(o Op) string {
		if m.Describe != nil {
			return m.Describe(o)
		}
		return fmt.Sprintf("op%d(%v -> %v)", o.ID, o.In, o.Out)
	}
	var sb strings.Builder
	sb.WriteString("the longest valid prefix places ")
	if len(prefix) == 0 {
		sb.WriteString("nothing")
	}
	for i, id := range prefix {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(desc(byID[id]))
	}
	return sb.String()
}
