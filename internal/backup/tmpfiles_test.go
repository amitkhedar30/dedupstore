package backup

import (
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// After a successful backup no temp files may remain anywhere in the repository.
func TestBackupLeavesNoTempFiles(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src)
	r := newRepo(t)
	if _, _, err := r.Backup(src); err != nil {
		t.Fatal(err)
	}
	err := filepath.WalkDir(r.root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(p, ".tmpdedup") {
			t.Errorf("leftover temp file: %s", p)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
