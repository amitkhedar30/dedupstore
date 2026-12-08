package raftsim

import (
	"fmt"
	"strings"

	"github.com/amitkhedar30/dedupstore/internal/raft"
)

// Mutant is a deliberately planted bug. A simulator whose checks cannot fail
// proves nothing, so each mutant must be caught.
type Mutant int

const (
	MutNone Mutant = iota
	MutNoUpToDateCheck
	MutCommitOldTerm
	MutTruncateOnStale
	MutQuorumOffByOne
	MutDoubleVote
	MutNoNoop
	MutAckBeforePersist
	MutVoteBeforePersist
)

var mutantNames = []string{
	MutNone:              "none",
	MutNoUpToDateCheck:   "no-uptodate-check",
	MutCommitOldTerm:     "commit-old-term",
	MutTruncateOnStale:   "truncate-on-stale",
	MutQuorumOffByOne:    "quorum-off-by-one",
	MutDoubleVote:        "double-vote",
	MutNoNoop:            "no-noop",
	MutAckBeforePersist:  "ack-before-persist",
	MutVoteBeforePersist: "vote-before-persist",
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
		MutNoUpToDateCheck, MutCommitOldTerm, MutTruncateOnStale, MutQuorumOffByOne,
		MutDoubleVote, MutNoNoop, MutAckBeforePersist, MutVoteBeforePersist,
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

// faults returns the bug planted inside the Raft core, if this mutant is one.
func (m Mutant) faults() raft.Faults {
	switch m {
	case MutNoUpToDateCheck:
		return raft.Faults{NoUpToDateCheck: true}
	case MutCommitOldTerm:
		return raft.Faults{CommitOldTerm: true}
	case MutTruncateOnStale:
		return raft.Faults{TruncateOnStale: true}
	case MutQuorumOffByOne:
		return raft.Faults{QuorumOffByOne: true}
	case MutDoubleVote:
		return raft.Faults{DoubleVote: true}
	case MutNoNoop:
		return raft.Faults{NoNoop: true}
	}
	return raft.Faults{}
}

// DriverBug is a mistake in how the driver persists, which is where "persist
// before you answer" is enforced.
type DriverBug int

const (
	DriverNone DriverBug = iota
	DriverAckBeforePersist
	DriverVoteBeforePersist
)

func (m Mutant) driver() DriverBug {
	switch m {
	case MutAckBeforePersist:
		return DriverAckBeforePersist
	case MutVoteBeforePersist:
		return DriverVoteBeforePersist
	}
	return DriverNone
}

// RunConfig returns the configuration for running with this mutant.
func (m Mutant) RunConfig() Config {
	c := DefaultConfig()
	c.Mutant = m
	if m == MutCommitOldTerm {
		c.MaxAppend = 1 // the old entry and the no-op must go out separately for this bug to show
		c.OldTermKillProb = 0.7
	}
	return c
}
