package backup

// DeleteSnapshot removes a snapshot. It is immediate and cannot be undone.
// Chunks that only this snapshot referenced stay on the nodes until garbage
// collection removes them.
func (r *Repo) DeleteSnapshot(id string) error { return r.cat.Delete(id) }
