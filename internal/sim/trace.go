package sim

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
)

// Trace records what happened in a run. Its digest identifies the run: the
// same seed must always produce the same digest.
type Trace struct {
	h     hash.Hash
	keep  bool
	lines []string
}

// NewTrace returns a trace. With keep set it also stores every line.
func NewTrace(keep bool) *Trace { return &Trace{h: sha256.New(), keep: keep} }

// Addf records one line.
func (t *Trace) Addf(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	t.h.Write([]byte(line))
	t.h.Write([]byte{'\n'})
	if t.keep {
		t.lines = append(t.lines, line)
	}
}

// Digest returns a hash of every line recorded so far.
func (t *Trace) Digest() string { return hex.EncodeToString(t.h.Sum(nil)) }

// Lines returns the stored lines (only if the trace was created with keep).
func (t *Trace) Lines() []string { return t.lines }
