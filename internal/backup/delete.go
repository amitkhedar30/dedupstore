package backup

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// DeleteSnapshot removes a snapshot. It is immediate and cannot be undone.
// Chunks that only this snapshot referenced stay on the nodes until garbage
// collection removes them.
func (r *Repo) DeleteSnapshot(id string) error {
	if id == "" || id != filepath.Base(id) {
		return fmt.Errorf("backup: invalid snapshot id %q", id)
	}
	err := os.Remove(filepath.Join(r.snapDir, id+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("backup: snapshot %q not found", id)
	}
	if err != nil {
		return err
	}
	return syncDir(r.snapDir)
}
