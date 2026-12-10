// Package wal keeps a raft.Persistent in a write-ahead log on disk.
//
// The raft package mutates a Persistent in memory and relies on the caller to
// make each change durable before it sends the messages that depend on it.
// Save does that: it compares the Persistent with what the log already holds
// and appends only the difference, then syncs. Open reads the log back into a
// Persistent after a crash.
//
// The log is one file of checksummed records:
//
//	length  uint32  little endian, bytes after the checksum
//	crc     uint32  CRC-32C of the kind byte and the payload
//	kind    byte    state, snapshot, entry or truncate
//	payload
//
// A state record carries the term and vote, an entry record one log entry, and
// a truncate record the last index to keep when a leader overwrote a conflicting
// suffix. When the snapshot changes, Save writes a fresh file (state, snapshot,
// then the remaining entries), syncs it and renames it over the old one, so the
// log never grows past one snapshot's worth of entries.
//
// A crash in the middle of an append leaves a torn record at the end of the
// file. Open drops it: nothing that depended on that write was sent, because
// Save had not returned. A damaged record anywhere before the last one is not a
// torn write, and Open reports ErrCorrupt rather than silently losing entries
// that other nodes may have been promised.
package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"github.com/forgehk/quorum/raft"
)

// ErrCorrupt means a record before the end of the log failed its checksum or
// did not fit the log around it.
var ErrCorrupt = errors.New("wal: corrupt log")

const (
	fileName   = "raft.wal"
	headerSize = 8

	kindState    byte = 1
	kindSnapshot byte = 2
	kindEntry    byte = 3
	kindTruncate byte = 4
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type Options struct {
	// NoSync skips fsync. Only for tests and the simulator, where a crash is
	// a process crash and the page cache survives it.
	NoSync bool
}

// WAL is an open log. It remembers what it has written so that Save appends
// only what changed.
type WAL struct {
	dir  string
	o    Options
	f    *os.File
	size int64

	term      uint64
	vote      int
	snapIndex uint64
	snapTerm  uint64
	terms     []uint64 // terms of the logged entries after snapIndex
}

// Open reads the log in dir, creating dir and an empty log if needed, and
// returns the state it holds. A torn record at the end is cut off.
func Open(dir string, o Options) (*WAL, *raft.Persistent, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, err
	}
	w := &WAL{dir: dir, o: o, vote: raft.None}
	path := filepath.Join(dir, fileName)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		p := raft.NewPersistent()
		if err := w.checkpoint(p); err != nil {
			return nil, nil, err
		}
		return w, p, nil
	}
	if err != nil {
		return nil, nil, err
	}
	p, good, err := replay(data)
	if err != nil {
		return nil, nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, nil, err
	}
	if good < int64(len(data)) {
		if err := f.Truncate(good); err != nil {
			f.Close()
			return nil, nil, err
		}
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		f.Close()
		return nil, nil, err
	}
	w.f, w.size = f, good
	w.remember(p)
	return w, p, nil
}

// Save makes p durable. Call it after the node has stepped and before any of
// its messages are sent.
func (w *WAL) Save(p *raft.Persistent) error {
	if w.f == nil {
		return errors.New("wal: closed")
	}
	if p.Snapshot.Index != w.snapIndex || p.Snapshot.Term != w.snapTerm {
		return w.checkpoint(p)
	}
	var buf bytes.Buffer
	if p.Term != w.term || p.Vote != w.vote {
		appendState(&buf, p.Term, p.Vote)
	}
	keep := 0
	for keep < len(p.Log) && keep < len(w.terms) && p.Log[keep].Term == w.terms[keep] {
		keep++
	}
	if keep < len(w.terms) {
		appendTruncate(&buf, w.snapIndex+uint64(keep))
	}
	for _, e := range p.Log[keep:] {
		appendEntry(&buf, e)
	}
	if buf.Len() == 0 {
		return nil
	}
	if _, err := w.f.Write(buf.Bytes()); err != nil {
		w.rewind()
		return err
	}
	if err := w.sync(w.f); err != nil {
		w.rewind()
		return err
	}
	w.size += int64(buf.Len())
	w.term, w.vote = p.Term, p.Vote
	w.terms = w.terms[:keep]
	for _, e := range p.Log[keep:] {
		w.terms = append(w.terms, e.Term)
	}
	return nil
}

// Size is the length of the log file in bytes.
func (w *WAL) Size() int64 { return w.size }

func (w *WAL) Close() error {
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}

// checkpoint replaces the log with one that holds exactly p.
func (w *WAL) checkpoint(p *raft.Persistent) error {
	var buf bytes.Buffer
	appendState(&buf, p.Term, p.Vote)
	if p.Snapshot.Index > 0 {
		appendSnapshot(&buf, p.Snapshot)
	}
	for _, e := range p.Log {
		appendEntry(&buf, e)
	}
	path := filepath.Join(w.dir, fileName)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		f.Close()
		return err
	}
	if err := w.sync(f); err != nil {
		f.Close()
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		f.Close()
		return err
	}
	if !w.o.NoSync {
		if d, err := os.Open(w.dir); err == nil {
			err = d.Sync()
			d.Close()
			if err != nil {
				f.Close()
				return err
			}
		}
	}
	if w.f != nil {
		w.f.Close()
	}
	w.f, w.size = f, int64(buf.Len())
	w.remember(p)
	return nil
}

func (w *WAL) remember(p *raft.Persistent) {
	w.term, w.vote = p.Term, p.Vote
	w.snapIndex, w.snapTerm = p.Snapshot.Index, p.Snapshot.Term
	w.terms = w.terms[:0]
	for _, e := range p.Log {
		w.terms = append(w.terms, e.Term)
	}
}

// rewind drops a partly written batch, so the next Save does not append after
// a torn record in the middle of the file.
func (w *WAL) rewind() {
	if w.f.Truncate(w.size) == nil {
		w.f.Seek(w.size, io.SeekStart)
	}
}

func (w *WAL) sync(f *os.File) error {
	if w.o.NoSync {
		return nil
	}
	return f.Sync()
}

// replay rebuilds the state in data and returns how many bytes of it are
// whole records.
func replay(data []byte) (*raft.Persistent, int64, error) {
	p := raft.NewPersistent()
	off := 0
	for off < len(data) {
		if len(data)-off < headerSize+1 {
			break // torn header
		}
		n := int(binary.LittleEndian.Uint32(data[off:]))
		sum := binary.LittleEndian.Uint32(data[off+4:])
		end := off + headerSize + n
		if n < 1 || end > len(data) {
			break // torn body, or a length that was never fully written
		}
		body := data[off+headerSize : end]
		if crc32.Checksum(body, castagnoli) != sum {
			if end == len(data) {
				break // the last record was torn inside its body
			}
			return nil, 0, fmt.Errorf("%w: bad checksum at offset %d", ErrCorrupt, off)
		}
		if err := apply(p, body[0], body[1:]); err != nil {
			return nil, 0, fmt.Errorf("%w: at offset %d: %v", ErrCorrupt, off, err)
		}
		off = end
	}
	return p, int64(off), nil
}

func apply(p *raft.Persistent, kind byte, b []byte) error {
	switch kind {
	case kindState:
		if len(b) != 16 {
			return errors.New("short state record")
		}
		p.Term = binary.LittleEndian.Uint64(b)
		p.Vote = int(int64(binary.LittleEndian.Uint64(b[8:])))
	case kindSnapshot:
		if len(b) < 16 {
			return errors.New("short snapshot record")
		}
		p.Snapshot = raft.Snapshot{
			Index: binary.LittleEndian.Uint64(b),
			Term:  binary.LittleEndian.Uint64(b[8:]),
			Data:  append([]byte{}, b[16:]...),
		}
		p.Log = nil
	case kindEntry:
		if len(b) < 17 {
			return errors.New("short entry record")
		}
		e := raft.Entry{Index: binary.LittleEndian.Uint64(b), Term: binary.LittleEndian.Uint64(b[8:])}
		if b[16] == 1 {
			e.Data = append([]byte{}, b[17:]...)
		} else if len(b) != 17 {
			return errors.New("no-op entry with data")
		}
		if want := p.Snapshot.Index + uint64(len(p.Log)) + 1; e.Index != want {
			return fmt.Errorf("entry %d where %d was expected", e.Index, want)
		}
		p.Log = append(p.Log, e)
	case kindTruncate:
		if len(b) != 8 {
			return errors.New("short truncate record")
		}
		last := binary.LittleEndian.Uint64(b)
		if last < p.Snapshot.Index || last > p.Snapshot.Index+uint64(len(p.Log)) {
			return fmt.Errorf("truncate to %d outside the log", last)
		}
		p.Log = p.Log[:last-p.Snapshot.Index]
	default:
		return fmt.Errorf("unknown record kind %d", kind)
	}
	return nil
}

func appendRecord(buf *bytes.Buffer, kind byte, payload []byte) {
	body := make([]byte, 0, 1+len(payload))
	body = append(body, kind)
	body = append(body, payload...)
	var h [headerSize]byte
	binary.LittleEndian.PutUint32(h[:], uint32(len(body)))
	binary.LittleEndian.PutUint32(h[4:], crc32.Checksum(body, castagnoli))
	buf.Write(h[:])
	buf.Write(body)
}

func appendState(buf *bytes.Buffer, term uint64, vote int) {
	b := binary.LittleEndian.AppendUint64(nil, term)
	b = binary.LittleEndian.AppendUint64(b, uint64(int64(vote)))
	appendRecord(buf, kindState, b)
}

func appendSnapshot(buf *bytes.Buffer, s raft.Snapshot) {
	b := binary.LittleEndian.AppendUint64(nil, s.Index)
	b = binary.LittleEndian.AppendUint64(b, s.Term)
	appendRecord(buf, kindSnapshot, append(b, s.Data...))
}

func appendEntry(buf *bytes.Buffer, e raft.Entry) {
	b := binary.LittleEndian.AppendUint64(nil, e.Index)
	b = binary.LittleEndian.AppendUint64(b, e.Term)
	if e.Data == nil {
		b = append(b, 0)
	} else {
		b = append(append(b, 1), e.Data...)
	}
	appendRecord(buf, kindEntry, b)
}

func appendTruncate(buf *bytes.Buffer, last uint64) {
	appendRecord(buf, kindTruncate, binary.LittleEndian.AppendUint64(nil, last))
}
