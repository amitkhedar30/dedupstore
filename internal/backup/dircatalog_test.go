package backup_test

import (
	"testing"

	"github.com/amitkhedar30/dedupstore/internal/backup"
	"github.com/amitkhedar30/dedupstore/internal/backup/catalogtest"
)

func TestDirCatalogConformance(t *testing.T) {
	catalogtest.Conformance(t, func(t *testing.T) backup.Catalog {
		c, err := backup.OpenDirCatalog(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		return c
	})
}
