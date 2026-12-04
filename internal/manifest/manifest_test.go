package manifest

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func sampleSnapshot() *Snapshot {
	var h1, h2 Hash
	h1[0], h2[0] = 1, 2
	return &Snapshot{
		Version: Version,
		ID:      "test",
		Created: time.Unix(1700000000, 0).UTC(),
		Files: []File{
			{Path: "a.txt", Size: 30, Mode: 0o644, Chunks: []ChunkRef{{Hash: h1, Size: 10}, {Hash: h2, Size: 20}}},
			{Path: "dir/b.txt", Size: 0, Mode: 0o600},
		},
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	var buf1 bytes.Buffer
	if err := sampleSnapshot().Encode(&buf1); err != nil {
		t.Fatal(err)
	}
	got, err := Decode(bytes.NewReader(buf1.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	var buf2 bytes.Buffer
	if err := got.Encode(&buf2); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf1.Bytes(), buf2.Bytes()) {
		t.Fatalf("round trip changed the snapshot:\n%s\n%s", buf1.String(), buf2.String())
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("valid snapshot rejected: %v", err)
	}
}

func TestValidateRejects(t *testing.T) {
	cases := map[string]func(s *Snapshot){
		"size mismatch": func(s *Snapshot) { s.Files[0].Size = 31 },
		"parent path":   func(s *Snapshot) { s.Files[0].Path = "../evil" },
		"absolute path": func(s *Snapshot) { s.Files[0].Path = "/etc/passwd" },
		"duplicate":     func(s *Snapshot) { s.Files[1].Path = "a.txt" },
		"non-canonical": func(s *Snapshot) { s.Files[0].Path = "x/../a.txt" },
		"empty path":    func(s *Snapshot) { s.Files[0].Path = "" },
		"zero chunk":    func(s *Snapshot) { s.Files[0].Chunks[0].Size = 0 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			s := sampleSnapshot()
			mutate(s)
			if err := s.Validate(); err == nil {
				t.Fatal("expected an error, got nil")
			}
		})
	}
}

func TestDecodeRejectsBadInput(t *testing.T) {
	bad := map[string]string{
		"short hash":    `{"version":1,"id":"x","created":"2026-01-01T00:00:00Z","files":[{"path":"a","size":1,"mode":420,"chunks":[{"hash":"abcd","size":1}]}]}`,
		"bad version":   `{"version":99,"id":"x","created":"2026-01-01T00:00:00Z","files":[]}`,
		"unknown field": `{"version":1,"id":"x","created":"2026-01-01T00:00:00Z","files":[],"extra":1}`,
		"not json":      `garbage`,
	}
	for name, in := range bad {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(strings.NewReader(in)); err == nil {
				t.Fatal("expected an error, got nil")
			}
		})
	}
}
