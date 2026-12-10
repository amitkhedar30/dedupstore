package backup

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/amitkhedar30/dedupstore/internal/catalog"
	"github.com/amitkhedar30/dedupstore/internal/manifest"
)

// ErrNoAnswer means the metadata group did not answer a request in time. For a
// write that leaves the outcome unknown; for a read it just means "try again".
var ErrNoAnswer = errors.New("backup: the metadata group did not answer in time")

// Submitter sends one command to the replicated metadata group and returns its
// answer, retrying as it sees fit. It returns ErrNoAnswer if no answer arrives
// before its deadline. The command may still have been, or may later be,
// applied: a request that was sent can be delivered late, and more than once.
//
// The answer can come from a repeat of the command rather than its first
// application, which is why every reply is mapped below to something that is
// still true if it was a repeat.
type Submitter interface {
	Submit(cmd catalog.Command) (catalog.Result, error)
}

// RaftCatalog is a Catalog whose state lives in a Raft group of catalog.Machine
// replicas, reached through a Submitter.
//
// How replies are read, given that a reply may come from a repeated command:
//
//	PutPending  OK: the record is pending or already published. ErrFinished: the ID
//	            was expired, aborted or deleted, so it can never be published.
//	Promote     OK: published. ErrNotPending: not pending and not published. The one
//	            way a snapshot could have been published and then deleted before this
//	            reply is a delete by someone else in between; the caller then hears
//	            "expired" about a snapshot that existed for a moment.
//	Delete      OK: removed. ErrNotFound is reported as "not found", which after a
//	            retry can mean that the first attempt had already removed it.
//	No answer   a write is reported as ErrOutcomeUnknown; a read as ErrNoAnswer.
type RaftCatalog struct {
	sub Submitter
}

var _ Catalog = (*RaftCatalog)(nil)

// NewRaftCatalog returns a catalog that talks to the metadata group through sub.
func NewRaftCatalog(sub Submitter) *RaftCatalog { return &RaftCatalog{sub: sub} }

// noCutoff is a cutoff that expires nothing and does not move the watermark.
const noCutoff = int64(-1) << 62

func (c *RaftCatalog) write(cmd catalog.Command) (catalog.Result, error) {
	res, err := c.sub.Submit(cmd)
	if err != nil {
		if errors.Is(err, ErrNoAnswer) {
			return res, fmt.Errorf("%w: %s: %v", ErrOutcomeUnknown, cmd.Op, err)
		}
		return res, err
	}
	return res, nil
}

func encodeSnapshot(s *manifest.Snapshot) (string, error) {
	var b bytes.Buffer
	if err := s.Encode(&b); err != nil {
		return "", err
	}
	return b.String(), nil
}

func decodeSnapshot(m string) (*manifest.Snapshot, error) {
	s, err := manifest.Decode(bytes.NewBufferString(m))
	if err != nil {
		return nil, err
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return s, nil
}

// PutPending implements Catalog.
func (c *RaftCatalog) PutPending(s *manifest.Snapshot) error {
	m, err := encodeSnapshot(s)
	if err != nil {
		return err
	}
	res, err := c.write(catalog.Command{Op: catalog.OpPutPending, ID: s.ID, Created: s.Created.UnixNano(), Manifest: m})
	if err != nil {
		return err
	}
	switch res.Status {
	case catalog.OK:
		return nil
	case catalog.ErrFinished:
		return fmt.Errorf("%w: the catalog already finished snapshot %s", ErrPendingExpired, s.ID)
	}
	return fmt.Errorf("backup: the catalog refused to record snapshot %s: %s", s.ID, res.Status)
}

// Promote implements Catalog.
func (c *RaftCatalog) Promote(id string) (bool, error) {
	res, err := c.write(catalog.Command{Op: catalog.OpPromote, ID: id})
	if err != nil {
		return false, err
	}
	switch res.Status {
	case catalog.OK:
		return true, nil
	case catalog.ErrNotPending:
		return false, fmt.Errorf("%w: the catalog no longer holds a pending record for %s", ErrPendingExpired, id)
	}
	return false, fmt.Errorf("backup: unexpected answer to the promote of %s: %s", id, res.Status)
}

// Abort implements Catalog.
func (c *RaftCatalog) Abort(id string) error {
	_, err := c.write(catalog.Command{Op: catalog.OpAbort, ID: id})
	return err
}

// Delete implements Catalog.
func (c *RaftCatalog) Delete(id string) error {
	res, err := c.write(catalog.Command{Op: catalog.OpDelete, ID: id})
	if err != nil {
		return err
	}
	if res.Status != catalog.OK {
		return fmt.Errorf("backup: snapshot %q not found", id)
	}
	return nil
}

// Get implements Catalog.
func (c *RaftCatalog) Get(id string) (*manifest.Snapshot, error) {
	res, err := c.sub.Submit(catalog.Command{Op: catalog.OpGet, ID: id})
	if err != nil {
		return nil, err
	}
	if res.Status != catalog.OK || res.Where != catalog.InPublished {
		return nil, fmt.Errorf("backup: snapshot %q not found", id)
	}
	return decodeSnapshot(res.Snap.Manifest)
}

// List implements Catalog.
func (c *RaftCatalog) List() ([]string, error) {
	res, err := c.sub.Submit(catalog.Command{Op: catalog.OpList})
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(res.Published))
	for _, s := range res.Published {
		out = append(out, s.ID)
	}
	return out, nil
}

// PendingIDs implements Catalog.
func (c *RaftCatalog) PendingIDs() ([]string, error) {
	res, err := c.sub.Submit(catalog.Command{Op: catalog.OpList})
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(res.Pending))
	for _, s := range res.Pending {
		out = append(out, s.ID)
	}
	return out, nil
}

// ExpireAndRead implements Catalog. The expiry and the read are one command, so
// the answer shows every snapshot as pending or published at one instant.
func (c *RaftCatalog) ExpireAndRead(now time.Time, ttl time.Duration, visit func(*manifest.Snapshot) error) (int, error) {
	cutoff := noCutoff
	if ttl > 0 {
		cutoff = now.Add(-ttl).UnixNano()
	}
	// An expire that gets no answer may still happen later. That is harmless: it
	// only removes records that were already old enough. But the caller gets an
	// error and acts on nothing, which is what garbage collection needs.
	res, err := c.sub.Submit(catalog.Command{Op: catalog.OpExpireAndRead, Cutoff: cutoff})
	if err != nil {
		return 0, err
	}
	expired := len(res.Expired)
	for _, group := range [][]catalog.Snapshot{res.Pending, res.Published} {
		for _, rec := range group {
			s, err := decodeSnapshot(rec.Manifest)
			if err != nil {
				return expired, fmt.Errorf("snapshot %s: %w", rec.ID, err)
			}
			if err := visit(s); err != nil {
				return expired, err
			}
		}
	}
	return expired, nil
}
