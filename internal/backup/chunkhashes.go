package backup

import (
	"fmt"

	"github.com/amitkhedar30/dedupstore/internal/store"
)

// ChunkHashes returns every distinct chunk hash referenced by any snapshot.
func (r *Repo) ChunkHashes() ([]store.Hash, error) {
	ids, err := r.List()
	if err != nil {
		return nil, err
	}
	seen := make(map[store.Hash]struct{})
	var out []store.Hash
	for _, id := range ids {
		snap, err := r.LoadSnapshot(id)
		if err != nil {
			return nil, fmt.Errorf("snapshot %s: %w", id, err)
		}
		for _, f := range snap.Files {
			for _, c := range f.Chunks {
				h := store.Hash(c.Hash)
				if _, ok := seen[h]; !ok {
					seen[h] = struct{}{}
					out = append(out, h)
				}
			}
		}
	}
	return out, nil
}
