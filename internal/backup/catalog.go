package backup

import (
	"errors"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/manifest"
)

// ErrOutcomeUnknown means a catalog call may or may not have taken effect: the
// request was sent and no answer came back, or the answer was lost. A caller must
// not treat it as either success or failure. A catalog on one machine never
// returns it; a replicated one does while it has no majority.
var ErrOutcomeUnknown = errors.New("backup: the catalog did not answer, so the operation may or may not have happened")

// Catalog is where a repository keeps its metadata: which snapshots are pending
// (their manifest is written, their chunks are protected, but they are not yet
// published) and which are published.
//
// The backup and garbage-collection protocols rely on four properties.
//
//  1. Promote is atomic: a snapshot is visible as pending or as published, never
//     as both and never as neither while it exists.
//  2. A pending record that ExpireAndRead removed can never be promoted.
//  3. ExpireAndRead reports every snapshot that exists at some instant during the
//     call as either pending or published, so a snapshot promoted meanwhile is
//     still counted by garbage collection.
//  4. A snapshot that Delete removed does not come back.
//
// A catalog on one machine gets (3) by reading pending before published. A
// replicated catalog gets it by answering both in one command.
type Catalog interface {
	// PutPending records s, which already has its ID and creation time, as pending.
	// Repeating it with the same snapshot is not an error.
	PutPending(s *manifest.Snapshot) error

	// Promote publishes a pending snapshot. published reports whether the snapshot
	// is published when Promote returns, even if err is not nil (for example when
	// the data is published but could not be flushed). An error that wraps
	// ErrPendingExpired means it was definitely not published; one that wraps
	// ErrOutcomeUnknown means it may or may not have been.
	Promote(id string) (published bool, err error)

	// Abort removes a pending record. It is not an error if there is none, and it
	// never removes a published snapshot.
	Abort(id string) error

	// Delete removes a published snapshot. It is an error if there is none.
	Delete(id string) error

	// Get returns a published snapshot.
	Get(id string) (*manifest.Snapshot, error)

	// List returns the IDs of published snapshots, oldest first.
	List() ([]string, error)

	// PendingIDs returns the IDs of pending records.
	PendingIDs() ([]string, error)

	// ExpireAndRead removes pending records created at least ttl before now (none
	// if ttl <= 0), then calls visit for every pending record and every published
	// snapshot, and returns how many it expired. A record that cannot be read is an
	// error: garbage collection must never treat something unreadable as
	// referencing nothing. If visit returns an error, the call stops with it.
	ExpireAndRead(now time.Time, ttl time.Duration, visit func(*manifest.Snapshot) error) (expired int, err error)
}
