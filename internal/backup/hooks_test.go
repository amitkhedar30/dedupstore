package backup

import (
	"errors"
	"testing"
	"time"
)

func TestRepoClockSuffixAndPublishHook(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src)
	r := newRepo(t)

	r.Now = func() time.Time { return time.Date(2031, 1, 2, 3, 4, 5, 0, time.UTC) }
	r.NewSuffix = func() string { return "fixed" }
	hooks := 0
	r.BeforePublish = func() { hooks++ }

	id, _, err := r.Backup(src)
	if err != nil {
		t.Fatal(err)
	}
	if id != "20310102T030405Z-fixed" {
		t.Fatalf("snapshot ID %q, want 20310102T030405Z-fixed", id)
	}
	if hooks != 1 {
		t.Fatalf("BeforePublish ran %d times, want 1", hooks)
	}
}

func TestRunTooLongIsAnIdentifiableError(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src)
	r := newRepo(t)

	base := time.Date(2031, 1, 2, 3, 4, 5, 0, time.UTC)
	calls := 0
	r.Now = func() time.Time {
		calls++
		if calls <= 2 { // the start time and the snapshot's creation time
			return base
		}
		return base.Add(2 * time.Second) // the duration check
	}
	r.MaxDuration = time.Second
	hooks := 0
	r.BeforePublish = func() { hooks++ }

	_, _, err := r.Backup(src)
	if !errors.Is(err, ErrRunTooLong) {
		t.Fatalf("got %v, want ErrRunTooLong", err)
	}
	if hooks != 0 {
		t.Fatal("BeforePublish must not run when the backup is refused")
	}
	ids, err := r.List()
	if err != nil || len(ids) != 0 {
		t.Fatalf("a refused backup published snapshots: %v (err %v)", ids, err)
	}
}
