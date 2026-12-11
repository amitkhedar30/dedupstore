// Package wal is a write-ahead log for a Raft node: it implements raft.Storage on
// one append-only file.
//
// File layout: an 8-byte magic, then records. A record is
//
//	length   uint32 (little endian), the size of type+payload
//	checksum uint32 (little endian), CRC-32C of type+payload
//	type     1 byte
//	payload  length-1 bytes
//
// There are three record types: a hard state (term, vote), a truncation (delete
// log entries from an index on) and an entry. A Raft Ready is written as its
// records in the order hard state, truncation, entries, in one append and one
// sync, so a crash in the middle of the write leaves a prefix of those records,
// possibly followed by a torn record. The checksum makes recovery stop at the
// first record that is not whole: everything before it is kept, and the torn
// tail is cut off.
//
// The log is never compacted: a truncated entry stays in the file as dead bytes.
// That is fine for a metadata catalog of this size and is a known limit.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/amitkhedar30/dedupstore/internal/raft"
)

const magic = "DDWAL01\n"

const (
	recHardState byte = 1
	recTruncate  byte = 2
	recEntry     byte = 3
)

const (
	headerLen = 8
	maxRecord = 64 << 20
)

var table = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt means the file holds a whole, correctly checksummed record that makes
// no sense (for example an entry that does not follow the previous one). That is
// not a torn tail, and recovery refuses to guess.
var ErrCorrupt = errors.New("wal: corrupt log")

func appendRecord(b []byte, typ byte, payload []byte) []byte {
	body := make([]byte, 0, 1+len(payload))
	body = append(body, typ)
	body = append(body, payload...)
	var h [8]byte
	binary.LittleEndian.PutUint32(h[0:], uint32(len(body)))
	binary.LittleEndian.PutUint32(h[4:], crc32.Checksum(body, table))
	b = append(b, h[:]...)
	return append(b, body...)
}

func encodeHardState(hs raft.HardState) []byte {
	p := binary.AppendUvarint(nil, hs.Term)
	return binary.AppendVarint(p, int64(hs.Vote))
}

func encodeEntry(e raft.Entry) []byte {
	p := binary.AppendUvarint(nil, e.Term)
	p = binary.AppendUvarint(p, e.Index)
	p = append(p, byte(e.Type))
	p = binary.AppendUvarint(p, uint64(len(e.Data)))
	return append(p, e.Data...)
}

// encode returns the bytes of a Ready's persistent part.
func encode(rd raft.Ready) []byte {
	var b []byte
	if rd.HardState != nil {
		b = appendRecord(b, recHardState, encodeHardState(*rd.HardState))
	}
	if rd.TruncateFrom != 0 {
		b = appendRecord(b, recTruncate, binary.AppendUvarint(nil, rd.TruncateFrom))
	}
	for _, e := range rd.Entries {
		b = appendRecord(b, recEntry, encodeEntry(e))
	}
	return b
}

// parse replays data (the file without its header). It returns the state it
// describes and the number of bytes that make whole records.
func parse(data []byte) (hs raft.HardState, log []raft.Entry, good int, err error) {
	hs = raft.HardState{Vote: raft.None}
	off := 0
	for {
		if len(data)-off < 9 {
			return hs, log, off, nil // nothing, or a torn header
		}
		n := int(binary.LittleEndian.Uint32(data[off:]))
		sum := binary.LittleEndian.Uint32(data[off+4:])
		if n < 1 || n > maxRecord || len(data)-off-8 < n {
			return hs, log, off, nil // torn, or garbage where a record should start
		}
		body := data[off+8 : off+8+n]
		if crc32.Checksum(body, table) != sum {
			return hs, log, off, nil
		}
		if err := apply(&hs, &log, body[0], body[1:]); err != nil {
			return hs, log, off, fmt.Errorf("%w: record at byte %d: %v", ErrCorrupt, headerLen+off, err)
		}
		off += 8 + n
	}
}

func apply(hs *raft.HardState, log *[]raft.Entry, typ byte, p []byte) error {
	switch typ {
	case recHardState:
		term, n := binary.Uvarint(p)
		if n <= 0 {
			return errors.New("bad hard state")
		}
		vote, m := binary.Varint(p[n:])
		if m <= 0 || n+m != len(p) {
			return errors.New("bad hard state")
		}
		*hs = raft.HardState{Term: term, Vote: raft.ID(vote)}
	case recTruncate:
		from, n := binary.Uvarint(p)
		if n <= 0 || n != len(p) || from < 1 || from > uint64(len(*log))+1 {
			return errors.New("bad truncation")
		}
		*log = (*log)[:from-1]
	case recEntry:
		term, n := binary.Uvarint(p)
		if n <= 0 {
			return errors.New("bad entry")
		}
		p = p[n:]
		index, n := binary.Uvarint(p)
		if n <= 0 || len(p) < n+1 {
			return errors.New("bad entry")
		}
		typ := raft.EntryType(p[n])
		p = p[n+1:]
		size, n := binary.Uvarint(p)
		if n <= 0 || uint64(len(p)-n) != size {
			return errors.New("bad entry")
		}
		if index != uint64(len(*log))+1 {
			return fmt.Errorf("entry %d follows a log of %d", index, len(*log))
		}
		data := append([]byte(nil), p[n:]...)
		*log = append(*log, raft.Entry{Term: term, Index: index, Type: typ, Data: data})
	default:
		return fmt.Errorf("unknown record type %d", typ)
	}
	return nil
}

// parseNoChecksum is the planted bug Faults.NoChecksum: it trusts a record whose
// length fits, whatever its checksum says.
func parseNoChecksum(data []byte) (hs raft.HardState, log []raft.Entry, good int, err error) {
	hs = raft.HardState{Vote: raft.None}
	off := 0
	for {
		if len(data)-off < 9 {
			return hs, log, off, nil
		}
		n := int(binary.LittleEndian.Uint32(data[off:]))
		if n < 1 || n > maxRecord || len(data)-off-8 < n {
			return hs, log, off, nil
		}
		body := data[off+8 : off+8+n]
		if err := apply(&hs, &log, body[0], body[1:]); err != nil {
			return hs, log, off, nil // the bug: a record that does not parse ends the log quietly
		}
		off += 8 + n
	}
}
