package sim

import (
	"fmt"
	"strings"

	"github.com/amitkhedar30/dedupstore/internal/store"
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
	MutNoLease                 // nodes accept DeleteOld without a valid lease
	MutLongLease               // nodes grant leases 8 times longer than asked
	MutNoPin                   // backups skip the confirm-and-refresh step
	MutPendingIgnored          // GC does not count pending records as live
)

var mutantNames = []string{
	MutNone:             "none",
	MutSkipTouch:        "skip-touch",
	MutIgnoreAge:        "ignore-age",
	MutNonAtomicDelete:  "non-atomic-delete",
	MutLyingAck:         "lying-ack",
	MutEmptyOnLoadError: "empty-on-load-error",
	MutNoLease:          "no-lease",
	MutLongLease:        "long-lease",
	MutNoPin:            "no-pin",
	MutPendingIgnored:   "pending-ignored",
}

func (m Mutant) String() string {
	if int(m) >= 0 && int(m) < len(mutantNames) {
		return mutantNames[m]
	}
	return fmt.Sprintf("mutant(%d)", int(m))
}

// AllMutants lists every planted bug.
func AllMutants() []Mutant {
	return []Mutant{
		MutSkipTouch, MutIgnoreAge, MutNonAtomicDelete, MutLyingAck, MutEmptyOnLoadError,
		MutNoLease, MutLongLease, MutNoPin, MutPendingIgnored,
	}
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

// ConfigName is the configuration in which the mutant is expected to show up.
// The protection against a stalled process is only exercised by the stall
// configurations, so the bugs in it need them.
func (m Mutant) ConfigName() string {
	switch m {
	case MutNoLease, MutLongLease:
		return "stall-gc"
	case MutNoPin, MutPendingIgnored:
		return "stall-backup"
	default:
		return "chaos"
	}
}

// RunConfig returns the configuration for running with this mutant.
func (m Mutant) RunConfig() Config {
	c, _ := ConfigByName(m.ConfigName())
	c.Mutant = m
	return c
}

// noPinStore is a chunk store whose Pin does nothing: the planted bug in which a
// backup publishes without confirming its chunks.
type noPinStore struct{ store.ChunkStore }

func (noPinStore) Pin([]store.Hash) error { return nil }
