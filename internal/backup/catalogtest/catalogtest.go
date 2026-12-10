// Package catalogtest is the conformance suite for backup.Catalog. Every
// implementation must pass it: the backup and garbage-collection protocols are
// written against the contract it checks, not against any one implementation.
package catalogtest

import (
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/manifest"
)

var base = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// Snap returns a valid snapshot with the given ID and creation time, referencing
// one chunk that depends on tag.
func Snap(id string, created time.Time, tag byte) *manifest.Snapshot {
	var h manifest.Hash
	h[0] = tag
	return &manifest.Snapshot{
		Version: manifest.Version, ID: id, Created: created,
		Files: []manifest.File{{Path: "f", Size: 10, Mode: 0o644, Chunks: []manifest.ChunkRef{{Hash: h, Size: 10}}}},
	}
}

// Conformance runs the suite. mk must return a fresh, empty catalog each time.
func Conformance(t *testing.T, mk func(t *testing.T) backup.Catalog) {
	t.Helper()
	cases := []struct {
		name string
		fn   func(t *testing.T, c backup.Catalog)
	}{
		{"PutPendingIsPendingNotPublished", pendingNotPublished},
		{"PutPendingTwiceIsNotAnError", putTwice},
		{"PromotePublishes", promotePublishes},
		{"PromoteOfAMissingRecordIsExpired", promoteMissing},
		{"AbortRemovesPendingOnly", abortRemovesPendingOnly},
		{"DeleteRemovesAndSecondDeleteFails", deleteRemoves},
		{"ListIsOldestFirst", listOrder},
		{"ExpireRemovesOldPendingOnly", expireOldOnly},
		{"ExpiredRecordCannotBePromoted", expiredCannotPromote},
		{"NoTTLExpiresNothing", noTTL},
		{"ExpireAndReadShowsPendingBeforePublished", visitOrder},
		{"ExpireAndReadStopsOnVisitorError", visitorError},
		{"ExpireAndReadSeesEverySnapshot", seesEverything},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) { tc.fn(t, mk(t)) })
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func ids(t *testing.T, f func() ([]string, error)) []string {
	t.Helper()
	got, err := f()
	must(t, err)
	sort.Strings(got)
	return got
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func pendingNotPublished(t *testing.T, c backup.Catalog) {
	must(t, c.PutPending(Snap("a", base, 1)))
	if got := ids(t, c.PendingIDs); !equal(got, []string{"a"}) {
		t.Fatalf("pending = %v, want [a]", got)
	}
	if got := ids(t, c.List); len(got) != 0 {
		t.Fatalf("published = %v, want none", got)
	}
	if _, err := c.Get("a"); err == nil {
		t.Fatal("Get must not find a snapshot that is only pending")
	}
}

func putTwice(t *testing.T, c backup.Catalog) {
	must(t, c.PutPending(Snap("a", base, 1)))
	must(t, c.PutPending(Snap("a", base, 1)))
	if got := ids(t, c.PendingIDs); !equal(got, []string{"a"}) {
		t.Fatalf("pending = %v, want [a]", got)
	}
}

func promotePublishes(t *testing.T, c backup.Catalog) {
	must(t, c.PutPending(Snap("a", base, 7)))
	published, err := c.Promote("a")
	if err != nil || !published {
		t.Fatalf("Promote = %v, %v", published, err)
	}
	if got := ids(t, c.PendingIDs); len(got) != 0 {
		t.Fatalf("pending after promote = %v", got)
	}
	if got := ids(t, c.List); !equal(got, []string{"a"}) {
		t.Fatalf("published = %v, want [a]", got)
	}
	s, err := c.Get("a")
	must(t, err)
	if s.ID != "a" || len(s.Files) != 1 || s.Files[0].Chunks[0].Hash[0] != 7 {
		t.Fatalf("Get returned %+v", s)
	}
}

func promoteMissing(t *testing.T, c backup.Catalog) {
	published, err := c.Promote("nope")
	if published || !errors.Is(err, backup.ErrPendingExpired) {
		t.Fatalf("Promote of a missing record = %v, %v; want false and ErrPendingExpired", published, err)
	}
}

func abortRemovesPendingOnly(t *testing.T, c backup.Catalog) {
	must(t, c.PutPending(Snap("a", base, 1)))
	must(t, c.Abort("a"))
	must(t, c.Abort("a")) // nothing to remove is not an error
	must(t, c.Abort("never-existed"))
	if got := ids(t, c.PendingIDs); len(got) != 0 {
		t.Fatalf("pending after abort = %v", got)
	}
	if published, err := c.Promote("a"); published || !errors.Is(err, backup.ErrPendingExpired) {
		t.Fatalf("an aborted record must not be promotable: %v, %v", published, err)
	}

	must(t, c.PutPending(Snap("b", base, 2)))
	if _, err := c.Promote("b"); err != nil {
		t.Fatal(err)
	}
	must(t, c.Abort("b")) // must not unpublish
	if got := ids(t, c.List); !equal(got, []string{"b"}) {
		t.Fatalf("Abort removed a published snapshot: %v", got)
	}
}

func deleteRemoves(t *testing.T, c backup.Catalog) {
	must(t, c.PutPending(Snap("a", base, 1)))
	if _, err := c.Promote("a"); err != nil {
		t.Fatal(err)
	}
	must(t, c.Delete("a"))
	if got := ids(t, c.List); len(got) != 0 {
		t.Fatalf("published after delete = %v", got)
	}
	if _, err := c.Get("a"); err == nil {
		t.Fatal("Get found a deleted snapshot")
	}
	if err := c.Delete("a"); err == nil {
		t.Fatal("deleting a missing snapshot must be an error")
	}
}

func listOrder(t *testing.T, c backup.Catalog) {
	for _, id := range []string{"20260101T000003Z-c", "20260101T000001Z-a", "20260101T000002Z-b"} {
		must(t, c.PutPending(Snap(id, base, 1)))
		if _, err := c.Promote(id); err != nil {
			t.Fatal(err)
		}
	}
	got, err := c.List()
	must(t, err)
	want := []string{"20260101T000001Z-a", "20260101T000002Z-b", "20260101T000003Z-c"}
	if !equal(got, want) {
		t.Fatalf("List = %v, want %v (oldest first)", got, want)
	}
}

func expireOldOnly(t *testing.T, c backup.Catalog) {
	must(t, c.PutPending(Snap("old", base, 1)))
	must(t, c.PutPending(Snap("new", base.Add(50*time.Minute), 2)))
	must(t, c.PutPending(Snap("pub", base, 3)))
	if _, err := c.Promote("pub"); err != nil {
		t.Fatal(err)
	}
	var seen []string
	expired, err := c.ExpireAndRead(base.Add(time.Hour), time.Hour, func(s *manifest.Snapshot) error {
		seen = append(seen, s.ID)
		return nil
	})
	must(t, err)
	if expired != 1 {
		t.Fatalf("expired %d, want 1", expired)
	}
	sort.Strings(seen)
	if !equal(seen, []string{"new", "pub"}) {
		t.Fatalf("visited %v, want [new pub]", seen)
	}
	if got := ids(t, c.PendingIDs); !equal(got, []string{"new"}) {
		t.Fatalf("pending after expiry = %v, want [new]", got)
	}
}

func expiredCannotPromote(t *testing.T, c backup.Catalog) {
	must(t, c.PutPending(Snap("old", base, 1)))
	if _, err := c.ExpireAndRead(base.Add(2*time.Hour), time.Hour, func(*manifest.Snapshot) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if published, err := c.Promote("old"); published || !errors.Is(err, backup.ErrPendingExpired) {
		t.Fatalf("Promote after expiry = %v, %v; want false and ErrPendingExpired", published, err)
	}
	if got := ids(t, c.List); len(got) != 0 {
		t.Fatalf("an expired record was published: %v", got)
	}
}

func noTTL(t *testing.T, c backup.Catalog) {
	must(t, c.PutPending(Snap("old", base, 1)))
	expired, err := c.ExpireAndRead(base.Add(1000*time.Hour), 0, func(*manifest.Snapshot) error { return nil })
	must(t, err)
	if expired != 0 {
		t.Fatalf("ttl 0 expired %d records", expired)
	}
	if got := ids(t, c.PendingIDs); !equal(got, []string{"old"}) {
		t.Fatalf("pending = %v", got)
	}
}

func visitOrder(t *testing.T, c backup.Catalog) {
	must(t, c.PutPending(Snap("p1", base, 1)))
	must(t, c.PutPending(Snap("pub1", base, 2)))
	if _, err := c.Promote("pub1"); err != nil {
		t.Fatal(err)
	}
	must(t, c.PutPending(Snap("p2", base, 3)))
	var order []string
	_, err := c.ExpireAndRead(base, 0, func(s *manifest.Snapshot) error {
		order = append(order, s.ID)
		return nil
	})
	must(t, err)
	published := false
	for _, id := range order {
		if id == "pub1" {
			published = true
		} else if published {
			t.Fatalf("pending record %s was visited after a published one: %v", id, order)
		}
	}
	if len(order) != 3 {
		t.Fatalf("visited %v, want 3 records", order)
	}
}

func visitorError(t *testing.T, c backup.Catalog) {
	must(t, c.PutPending(Snap("a", base, 1)))
	boom := fmt.Errorf("boom")
	_, err := c.ExpireAndRead(base, 0, func(*manifest.Snapshot) error { return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the visitor's error", err)
	}
}

func seesEverything(t *testing.T, c backup.Catalog) {
	for i := byte(0); i < 5; i++ {
		id := fmt.Sprintf("s%d", i)
		must(t, c.PutPending(Snap(id, base, i)))
		if i%2 == 0 {
			if _, err := c.Promote(id); err != nil {
				t.Fatal(err)
			}
		}
	}
	tags := map[byte]bool{}
	_, err := c.ExpireAndRead(base, 0, func(s *manifest.Snapshot) error {
		tags[s.Files[0].Chunks[0].Hash[0]] = true
		return nil
	})
	must(t, err)
	for i := byte(0); i < 5; i++ {
		if !tags[i] {
			t.Fatalf("snapshot %d was never visited: %v", i, tags)
		}
	}
}
