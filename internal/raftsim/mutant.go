package raftsim

import (
	"fmt"
	"strings"

	"github.com/amitkhedar30/dedupstore/internal/catalog"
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
	MutSendBeforePersist
	MutLyingDisk
	MutStaleAdvance
	// Catalog mutants. These need Config.Catalog, which RunConfig sets.
	MutStaleRead
	MutNoFinishedIDs
	MutReplyOnAppend
	MutNonIdempotentPut
)

var mutantNames = []string{
	MutNone:              "none",
	MutNoUpToDateCheck:   "no-uptodate-check",
	MutCommitOldTerm:     "commit-old-term",
	MutTruncateOnStale:   "truncate-on-stale",
	MutQuorumOffByOne:    "quorum-off-by-one",
	MutDoubleVote:        "double-vote",
	MutNoNoop:            "no-noop",
	MutSendBeforePersist: "send-before-persist",
	MutLyingDisk:         "lying-disk",
	MutStaleAdvance:      "stale-advance",
	MutStaleRead:         "stale-read",
	MutNoFinishedIDs:     "no-finished-ids",
	MutReplyOnAppend:     "reply-on-append",
	MutNonIdempotentPut:  "non-idempotent-put",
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
		MutDoubleVote, MutNoNoop, MutSendBeforePersist, MutLyingDisk, MutStaleAdvance,
		MutStaleRead, MutNoFinishedIDs, MutReplyOnAppend, MutNonIdempotentPut,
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
	case MutStaleAdvance:
		return raft.Faults{TrustStableTo: true}
	}
	return raft.Faults{}
}

// driverFaults returns the bug planted in the shared driver, if this mutant is one.
func (m Mutant) driverFaults() raft.DriverFaults {
	if m == MutSendBeforePersist {
		return raft.DriverFaults{SendBeforePersist: true}
	}
	return raft.DriverFaults{}
}

// catalogFaults returns the bug planted in the catalog state machine, if this mutant is one.
func (m Mutant) catalogFaults() catalog.Faults {
	switch m {
	case MutNoFinishedIDs:
		return catalog.Faults{NoFinishedIDs: true}
	case MutNonIdempotentPut:
		return catalog.Faults{NonIdempotentPut: true}
	}
	return catalog.Faults{}
}

// IsCatalog reports whether this mutant lives in the catalog layer, so a run needs
// the catalog workload to see it.
func (m Mutant) IsCatalog() bool {
	return m == MutStaleRead || m == MutNoFinishedIDs || m == MutReplyOnAppend || m == MutNonIdempotentPut
}

// lyingDisk reports whether this mutant is a disk that acknowledges a write
// before the term and vote are durable.
func (m Mutant) lyingDisk() bool { return m == MutLyingDisk }

// RunConfig returns the configuration for running with this mutant.
func (m Mutant) RunConfig() Config {
	c := DefaultConfig()
	if m.IsCatalog() {
		c = DefaultCatalogConfig()
	}
	c.Mutant = m
	if m == MutCommitOldTerm {
		c.MaxAppend = 1 // the old entry and the no-op must go out separately for this bug to show
		c.OldTermKillProb = 0.7
	}
	return c
}
