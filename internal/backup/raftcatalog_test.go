package backup_test

import (
	"errors"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/backup/catalogtest"
	"github.com/amitkhedar30/dedupstore/internal/catalog"
)

// direct applies every command at once to one state machine: a metadata group
// that never fails. It tests how RaftCatalog reads replies, not Raft.
type direct struct{ m *catalog.Machine }

func (d *direct) Submit(cmd catalog.Command) (catalog.Result, error) { return d.m.Apply(cmd), nil }

func TestRaftCatalogConformance(t *testing.T) {
	catalogtest.Conformance(t, func(t *testing.T) backup.Catalog {
		return backup.NewRaftCatalog(&direct{m: catalog.New(catalog.Faults{})})
	})
}

var t0 = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

// silent never answers.
type silent struct{}

func (silent) Submit(catalog.Command) (catalog.Result, error) {
	return catalog.Result{}, backup.ErrNoAnswer
}

// A write with no answer is "unknown"; a read with no answer is just an error.
// Neither may look like a definite "not published".
func TestRaftCatalogNoAnswer(t *testing.T) {
	c := backup.NewRaftCatalog(silent{})
	snap := catalogtest.Snap("20300101T000000Z-a-0001", t0, 1)

	if err := c.PutPending(snap); !errors.Is(err, backup.ErrOutcomeUnknown) {
		t.Errorf("PutPending with no answer: %v, want ErrOutcomeUnknown", err)
	}
	pub, err := c.Promote(snap.ID)
	if pub || !errors.Is(err, backup.ErrOutcomeUnknown) || errors.Is(err, backup.ErrPendingExpired) {
		t.Errorf("Promote with no answer: published=%v err=%v, want unknown and not expired", pub, err)
	}
	if err := c.Abort(snap.ID); !errors.Is(err, backup.ErrOutcomeUnknown) {
		t.Errorf("Abort with no answer: %v, want ErrOutcomeUnknown", err)
	}
	if err := c.Delete(snap.ID); !errors.Is(err, backup.ErrOutcomeUnknown) {
		t.Errorf("Delete with no answer: %v, want ErrOutcomeUnknown", err)
	}
	if _, err := c.List(); !errors.Is(err, backup.ErrNoAnswer) || errors.Is(err, backup.ErrOutcomeUnknown) {
		t.Errorf("List with no answer: %v, want ErrNoAnswer only", err)
	}
	if _, err := c.ExpireAndRead(t0, 1, nil); !errors.Is(err, backup.ErrNoAnswer) {
		t.Errorf("ExpireAndRead with no answer: %v, want ErrNoAnswer", err)
	}
}
