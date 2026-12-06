package sim

import (
	"fmt"
	"strings"
)

// Mutant is a deliberately planted bug. A simulator whose checks cannot fail
// proves nothing, so each mutant must be caught.
type Mutant int

const (
	MutNone             Mutant = iota
	MutSkipTouch               // HasBatch reports a chunk present but does not refresh it
	MutIgnoreAge               // DeleteOld deletes without looking at the chunk's age
	MutNonAtomicDelete         // DeleteOld checks the age, lets other actors run, then deletes without checking again
	MutLyingAck                // PutBatch sometimes acknowledges a chunk it did not store
	MutEmptyOnLoadError        // the caller treats an unreadable snapshot store as "references nothing"
)

var mutantNames = []string{
	MutNone:             "none",
	MutSkipTouch:        "skip-touch",
	MutIgnoreAge:        "ignore-age",
	MutNonAtomicDelete:  "non-atomic-delete",
	MutLyingAck:         "lying-ack",
	MutEmptyOnLoadError: "empty-on-load-error",
}

func (m Mutant) String() string {
	if int(m) >= 0 && int(m) < len(mutantNames) {
		return mutantNames[m]
	}
	return fmt.Sprintf("mutant(%d)", int(m))
}

// AllMutants lists every planted bug.
func AllMutants() []Mutant {
	return []Mutant{MutSkipTouch, MutIgnoreAge, MutNonAtomicDelete, MutLyingAck, MutEmptyOnLoadError}
}

// ParseMutant turns a name back into a Mutant.
func ParseMutant(s string) (Mutant, error) {
	var names []string
	for _, m := range AllMutants() {
		if m.String() == s {
			return m, nil
		}
		names = append(names, m.String())
	}
	return MutNone, fmt.Errorf("unknown mutant %q (want one of %s)", s, strings.Join(names, ", "))
}
