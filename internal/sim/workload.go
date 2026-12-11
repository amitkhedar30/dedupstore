package sim

import (
	"bytes"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
)

// tree is a set of files: slash-separated path -> contents.
type tree map[string][]byte

func cloneTree(t tree) tree {
	out := make(tree, len(t))
	for p, d := range t {
		out[p] = append([]byte(nil), d...)
	}
	return out
}

func sortedPaths(t tree) []string {
	paths := make([]string, 0, len(t))
	for p := range t {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	return paths
}

// writeTree replaces the contents of dir with the files in t.
func writeTree(dir string, t tree) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, p := range sortedPaths(t) {
		full := filepath.Join(dir, filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(full, t[p], 0o644); err != nil {
			return err
		}
	}
	return nil
}

// readTree reads every regular file under dir.
func readTree(dir string) (tree, error) {
	out := tree{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		out[filepath.ToSlash(rel)] = data
		return nil
	})
	return out, err
}

// diffTrees describes the first difference between got and want, or returns "".
func diffTrees(got, want tree) string {
	for _, p := range sortedPaths(want) {
		g, ok := got[p]
		if !ok {
			return fmt.Sprintf("file %s is missing", p)
		}
		if !bytes.Equal(g, want[p]) {
			return fmt.Sprintf("file %s differs (%d bytes, want %d)", p, len(g), len(want[p]))
		}
	}
	for _, p := range sortedPaths(got) {
		if _, ok := want[p]; !ok {
			return fmt.Sprintf("unexpected file %s", p)
		}
	}
	return ""
}

// makePool builds the shared blocks that files are assembled from, so that
// different files and different clients share content and therefore chunks.
func makePool(rng *rand.Rand) [][]byte {
	sizes := []int{3000, 6000, 12000, 24000, 40000, 64000}
	pool := make([][]byte, 24)
	for i := range pool {
		b := make([]byte, sizes[rng.Intn(len(sizes))])
		rng.Read(b)
		pool[i] = b
	}
	return pool
}

func newFileContent(rng *rand.Rand, pool [][]byte) []byte {
	var out []byte
	for i, n := 0, 1+rng.Intn(3); i < n; i++ {
		out = append(out, pool[rng.Intn(len(pool))]...)
	}
	if rng.Intn(2) == 0 {
		tail := make([]byte, rng.Intn(2000))
		rng.Read(tail)
		out = append(out, tail...)
	}
	return out
}

func newTree(rng *rand.Rand, pool [][]byte, counter *int) tree {
	t := tree{}
	for i, n := 0, 2+rng.Intn(4); i < n; i++ {
		*counter++
		t[fmt.Sprintf("d%d/f%03d.bin", rng.Intn(3), *counter)] = newFileContent(rng, pool)
	}
	return t
}

// mutate changes the tree in place and describes what it did. The tree never
// becomes empty.
func mutate(rng *rand.Rand, t tree, pool [][]byte, counter *int) string {
	paths := sortedPaths(t)
	switch op := rng.Intn(7); {
	case op == 0 || len(paths) == 0:
		*counter++
		p := fmt.Sprintf("d%d/f%03d.bin", rng.Intn(3), *counter)
		t[p] = newFileContent(rng, pool)
		return "add " + p
	case op == 1:
		p := paths[rng.Intn(len(paths))]
		data := t[p]
		if len(data) == 0 {
			return "noop"
		}
		off := rng.Intn(len(data))
		for i, n := 0, 1+rng.Intn(64); i < n && off+i < len(data); i++ {
			data[off+i] = byte(rng.Intn(256))
		}
		return "overwrite " + p
	case op == 2:
		p := paths[rng.Intn(len(paths))]
		data := t[p]
		off := rng.Intn(len(data) + 1)
		ins := make([]byte, 1+rng.Intn(200))
		rng.Read(ins)
		nd := make([]byte, 0, len(data)+len(ins))
		nd = append(nd, data[:off]...)
		nd = append(nd, ins...)
		nd = append(nd, data[off:]...)
		t[p] = nd
		return "insert into " + p
	case op == 3 && len(paths) > 1:
		p := paths[rng.Intn(len(paths))]
		delete(t, p)
		return "delete " + p
	case op == 4:
		p := paths[rng.Intn(len(paths))]
		t[p] = append(append([]byte(nil), t[p]...), pool[rng.Intn(len(pool))]...)
		return "append to " + p
	case op == 5:
		p := paths[rng.Intn(len(paths))]
		t[p] = newFileContent(rng, pool)
		return "replace " + p
	default:
		return "noop"
	}
}
