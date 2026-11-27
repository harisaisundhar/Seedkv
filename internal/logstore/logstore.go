// Package logstore is the durable Raft log and hard state, on a vfs.FS.
//
// Writes are buffered until Sync, so one fsync covers a whole Ready (group
// commit). Recovery tells a torn tail, which it truncates, from corruption in
// the middle of the log, which it refuses. The format is in format.go; the
// recovery rules credit Pebble's record.go, etcd's isTornEntry, raft-wal, and
// Alagappan et al., "Protocol-Aware Recovery", FAST'18.
package logstore

import (
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/harisaisundhar/seedkv/internal/bugs"
	"github.com/harisaisundhar/seedkv/internal/raft"
	"github.com/harisaisundhar/seedkv/vfs"
)

// Options tunes a store. SegmentSize defaults to 64 MiB.
type Options struct {
	SegmentSize int64
}

// ErrCorrupt means the log holds damage that is not a torn tail. The node
// must stop; an operator rebuilds it from a snapshot (seedkvctl member replace).
var ErrCorrupt = errors.New("logstore: corruption")

// Position locates detected corruption.
type Position struct {
	File   string
	Offset int64
}

// RecoveryReport says what Open found.
type RecoveryReport struct {
	TornTailTruncatedBytes int64
	RemovedSegments        int
	CorruptAt              *Position
}

type segment struct {
	first uint64
	offs  []int64 // byte offset of each record; offs[i] holds index first+i
	terms []uint64
	size  int64
}

func (s *segment) last() uint64 { return s.first + uint64(len(s.offs)) - 1 }

// Store is single-threaded. After any write or sync error it fails every call.
type Store struct {
	fs   vfs.FS
	dir  string
	opts Options

	hs                  hardState
	metaIndex, metaTerm uint64
	segs                []*segment
	active              vfs.File
	logDirty            bool
	err                 error
}

func (s *Store) p(name string) string { return path.Join(s.dir, name) }

// Open recovers the store in dir, creating it if empty.
func Open(fs vfs.FS, dir string, opts Options) (*Store, RecoveryReport, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = defaultSize
	}
	s := &Store{fs: fs, dir: dir, opts: opts}
	var rep RecoveryReport
	if err := fs.MkdirAll(s.p(segmentDir)); err != nil {
		return nil, rep, err
	}
	if err := s.loadHardState(); err != nil {
		return nil, rep, err
	}
	if err := s.loadMeta(); err != nil {
		return nil, rep, err
	}
	if err := s.recover(&rep); err != nil {
		return nil, rep, err
	}
	return s, rep, nil
}

func (s *Store) loadHardState() error {
	var best hardState
	found, valid := 0, 0
	for i := 0; i < 2; i++ {
		b, err := vfs.ReadFile(s.fs, s.p("hardstate."+strconv.Itoa(i)))
		if errors.Is(err, vfs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		found++
		if h, ok := decodeSlot(b); ok {
			valid++
			if valid == 1 || h.seq > best.seq {
				best = h
			}
		}
	}
	if found > 0 && valid == 0 {
		return fmt.Errorf("%w: both hard-state slots are invalid", ErrCorrupt)
	}
	s.hs = best
	if found < 2 {
		// First boot: both slots exist and are durable before any vote is cast.
		for i := 0; i < 2; i++ {
			if err := s.writeSlot(i, best); err != nil {
				return err
			}
		}
		return vfs.SyncDir(s.fs, s.dir)
	}
	return nil
}

func (s *Store) writeSlot(i int, h hardState) error {
	f, err := s.fs.Create(s.p("hardstate." + strconv.Itoa(i)))
	if err != nil {
		return err
	}
	if _, err := f.Write(encodeSlot(h)); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func (s *Store) loadMeta() error {
	b, err := vfs.ReadFile(s.fs, s.p("logmeta"))
	if errors.Is(err, vfs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	idx, term, ok := decodeMeta(b)
	if !ok {
		return fmt.Errorf("%w: logmeta", ErrCorrupt)
	}
	s.metaIndex, s.metaTerm = idx, term
	return nil
}

func (s *Store) recover(rep *RecoveryReport) error {
	names, err := s.fs.List(s.p(segmentDir))
	if err != nil {
		return err
	}
	var segs []string
	for _, n := range names {
		if strings.HasSuffix(n, ".seg") {
			segs = append(segs, n)
		}
	}
	for i, n := range segs {
		lastSeg := i == len(segs)-1
		name := segmentDir + "/" + n
		first, err := strconv.ParseUint(strings.TrimSuffix(n, ".seg"), 10, 64)
		if err != nil {
			return fmt.Errorf("%w: segment name %s", ErrCorrupt, n)
		}
		b, err := vfs.ReadFile(s.fs, s.p(name))
		if err != nil {
			return err
		}
		hf, ok := decodeSegHeader(b)
		if !ok || hf != first {
			if lastSeg {
				// A crash while creating the segment: it never held a durable record.
				if err := s.fs.Remove(s.p(name)); err != nil {
					return err
				}
				rep.RemovedSegments++
				continue
			}
			rep.CorruptAt = &Position{File: name}
			return fmt.Errorf("%w: header of %s", ErrCorrupt, name)
		}
		seg := &segment{first: first, size: segHeader}
		off := segHeader
		prevTerm := uint64(0)
		for off < len(b) {
			e, size, ok := decodeRecord(b[off:], !bugs.B17)
			if ok && e.Index == seg.first+uint64(len(seg.offs)) && e.Term >= prevTerm {
				seg.offs = append(seg.offs, int64(off))
				seg.terms = append(seg.terms, e.Term)
				prevTerm = e.Term
				off += size
				continue
			}
			if !bugs.B12 && (!lastSeg || validAfter(b, off+8)) {
				rep.CorruptAt = &Position{File: name, Offset: int64(off)}
				return fmt.Errorf("%w: %s at offset %d", ErrCorrupt, name, off)
			}
			rep.TornTailTruncatedBytes += int64(len(b) - off)
			if err := s.truncateFile(name, int64(off)); err != nil {
				return err
			}
			if bugs.B12 && !lastSeg {
				for _, later := range segs[i+1:] {
					if err := s.fs.Remove(s.p(segmentDir + "/" + later)); err != nil {
						return err
					}
					rep.RemovedSegments++
				}
				segs = segs[:i+1]
				lastSeg = true
			}
			break
		}
		seg.size = int64(off)
		if n := len(s.segs); n > 0 && len(s.segs[n-1].offs) > 0 && seg.first != s.segs[n-1].last()+1 {
			rep.CorruptAt = &Position{File: name}
			return fmt.Errorf("%w: %s does not follow index %d", ErrCorrupt, name, s.segs[n-1].last())
		}
		s.segs = append(s.segs, seg)
		if lastSeg {
			break
		}
	}
	// Segments wholly at or below the snapshot boundary are left over from an
	// interrupted Compact or ApplySnapshot.
	keep := s.segs[:0]
	for _, seg := range s.segs {
		if len(seg.offs) == 0 && seg.first <= s.metaIndex || len(seg.offs) > 0 && seg.last() <= s.metaIndex {
			if err := s.fs.Remove(s.p(segName(seg.first))); err != nil {
				return err
			}
			rep.RemovedSegments++
			continue
		}
		keep = append(keep, seg)
	}
	s.segs = keep
	if len(s.segs) > 0 && s.segs[0].first > s.metaIndex+1 {
		return fmt.Errorf("%w: log starts at %d, boundary is %d", ErrCorrupt, s.segs[0].first, s.metaIndex)
	}
	// An entry at the boundary that disagrees with logmeta is an old log the
	// snapshot replaced; nothing after it can be trusted.
	if t, ok := s.segTerm(s.metaIndex); ok && s.metaIndex > 0 && t != s.metaTerm {
		if err := s.resetSegments(); err != nil {
			return err
		}
	}
	if rep.RemovedSegments > 0 {
		if err := vfs.SyncDir(s.fs, s.p(segmentDir)); err != nil {
			return err
		}
	}
	if len(s.segs) == 0 {
		return s.newSegment(s.metaIndex + 1)
	}
	f, err := s.fs.OpenReadWrite(s.p(segName(s.segs[len(s.segs)-1].first)))
	if err != nil {
		return err
	}
	s.active = f
	return nil
}

// validAfter reports whether any well-formed record starts at or after from.
// If one does, the bad bytes before it are a hole, not a torn tail.
func validAfter(b []byte, from int) bool {
	for off := from; off+recHeader <= len(b); off += 8 {
		if _, _, ok := decodeRecord(b[off:], true); ok {
			return true
		}
	}
	return false
}

func (s *Store) truncateFile(name string, size int64) error {
	f, err := s.fs.OpenReadWrite(s.p(name))
	if err != nil {
		return err
	}
	if err := f.Truncate(size); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func (s *Store) newSegment(first uint64) error {
	if s.active != nil {
		s.active.Close()
		s.active = nil
	}
	f, err := s.fs.Create(s.p(segName(first)))
	if err != nil {
		return err
	}
	if _, err := f.Write(encodeSegHeader(first)); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := vfs.SyncDir(s.fs, s.p(segmentDir)); err != nil {
		f.Close()
		return err
	}
	s.active = f
	s.segs = append(s.segs, &segment{first: first, size: segHeader})
	return nil
}

func (s *Store) resetSegments() error {
	if s.active != nil {
		s.active.Close()
		s.active = nil
	}
	for _, seg := range s.segs {
		if err := s.fs.Remove(s.p(segName(seg.first))); err != nil && !errors.Is(err, vfs.ErrNotExist) {
			return err
		}
	}
	s.segs = nil
	return vfs.SyncDir(s.fs, s.p(segmentDir))
}

func (s *Store) fail(err error) error {
	if err != nil && s.err == nil {
		s.err = err
	}
	return err
}

// Term and Vote are the durable hard state.
func (s *Store) Term() uint64 { return s.hs.term }
func (s *Store) Vote() uint64 { return s.hs.vote }

// FirstIndex is the first entry in the log; LastIndex is FirstIndex-1 when it is empty.
func (s *Store) FirstIndex() uint64 { return s.metaIndex + 1 }

func (s *Store) LastIndex() uint64 {
	for i := len(s.segs) - 1; i >= 0; i-- {
		if len(s.segs[i].offs) > 0 {
			return s.segs[i].last()
		}
	}
	return s.metaIndex
}

// Boundary is the (index, term) just before FirstIndex.
func (s *Store) Boundary() (uint64, uint64) { return s.metaIndex, s.metaTerm }

// Term returns the term at index, for FirstIndex-1 through LastIndex.
func (s *Store) TermAt(index uint64) (uint64, bool) {
	if index == s.metaIndex {
		return s.metaTerm, true
	}
	if index < s.metaIndex {
		return 0, false
	}
	return s.segTerm(index)
}

func (s *Store) segTerm(index uint64) (uint64, bool) {
	if seg := s.find(index); seg != nil {
		return seg.terms[index-seg.first], true
	}
	return 0, false
}

func (s *Store) find(index uint64) *segment {
	for i := len(s.segs) - 1; i >= 0; i-- {
		seg := s.segs[i]
		if len(seg.offs) > 0 && index >= seg.first && index <= seg.last() {
			return seg
		}
	}
	return nil
}

// Entries reads [lo, hi] from disk.
func (s *Store) Entries(lo, hi uint64) ([]raft.Entry, error) {
	if s.err != nil {
		return nil, s.err
	}
	var out []raft.Entry
	for _, seg := range s.segs {
		if len(seg.offs) == 0 || seg.last() < lo || seg.first > hi {
			continue
		}
		b, err := vfs.ReadFile(s.fs, s.p(segName(seg.first)))
		if err != nil {
			return nil, err
		}
		for i := max(lo, seg.first); i <= min(hi, seg.last()); i++ {
			e, _, ok := decodeRecord(b[seg.offs[i-seg.first]:], !bugs.B17)
			if !ok {
				return nil, fmt.Errorf("%w: record %d changed under us", ErrCorrupt, i)
			}
			out = append(out, e)
		}
	}
	return out, nil
}

// SetHardState writes the next slot. It is durable after SyncHardState or Sync.
func (s *Store) SetHardState(term, vote uint64) error {
	if s.err != nil {
		return s.err
	}
	h := hardState{seq: s.hs.seq + 1, term: term, vote: vote}
	f, err := s.fs.Create(s.p("hardstate." + strconv.Itoa(int(h.seq%2))))
	if err != nil {
		return s.fail(err)
	}
	if _, err := f.Write(encodeSlot(h)); err != nil {
		f.Close()
		return s.fail(err)
	}
	if err := s.syncFile(f); err != nil {
		f.Close()
		return err
	}
	s.hs = h
	return s.fail(f.Close())
}

// Append writes entries, first truncating any suffix they replace.
func (s *Store) Append(ents []raft.Entry) error {
	if s.err != nil {
		return s.err
	}
	if len(ents) == 0 {
		return nil
	}
	first := ents[0].Index
	if first <= s.metaIndex || first > s.LastIndex()+1 {
		return s.fail(fmt.Errorf("logstore: append at %d, log is [%d, %d]", first, s.FirstIndex(), s.LastIndex()))
	}
	if first <= s.LastIndex() {
		if err := s.truncateFrom(first); err != nil {
			return s.fail(err)
		}
	}
	for _, e := range ents {
		seg := s.segs[len(s.segs)-1]
		if seg.size >= s.opts.SegmentSize && len(seg.offs) > 0 {
			if err := s.Sync(); err != nil {
				return err
			}
			if err := s.newSegment(e.Index); err != nil {
				return s.fail(err)
			}
			seg = s.segs[len(s.segs)-1]
		}
		rec := encodeRecord(e)
		if _, err := s.active.Write(rec); err != nil {
			return s.fail(err)
		}
		seg.offs = append(seg.offs, seg.size)
		seg.terms = append(seg.terms, e.Term)
		seg.size += int64(len(rec))
		s.logDirty = true
	}
	return nil
}

// truncateFrom drops index and everything after it. Later segments are
// removed durably before the cut, so a crash never leaves a gap.
func (s *Store) truncateFrom(index uint64) error {
	k := len(s.segs) - 1
	for k > 0 && s.segs[k].first > index {
		k--
	}
	if k < len(s.segs)-1 {
		s.active.Close()
		s.active = nil
		for _, seg := range s.segs[k+1:] {
			if err := s.fs.Remove(s.p(segName(seg.first))); err != nil {
				return err
			}
		}
		s.segs = s.segs[:k+1]
		if err := vfs.SyncDir(s.fs, s.p(segmentDir)); err != nil {
			return err
		}
		f, err := s.fs.OpenReadWrite(s.p(segName(s.segs[k].first)))
		if err != nil {
			return err
		}
		s.active = f
	}
	seg := s.segs[k]
	n := index - seg.first
	cut := seg.offs[n]
	if err := s.active.Truncate(cut); err != nil {
		return err
	}
	seg.offs, seg.terms, seg.size = seg.offs[:n], seg.terms[:n], cut
	s.logDirty = true
	return nil
}

// Sync makes every write since the last Sync durable, with one fsync for the log.
func (s *Store) Sync() error {
	if s.err != nil {
		return s.err
	}
	if !s.logDirty {
		return nil
	}
	if err := s.syncFile(s.active); err != nil {
		return err
	}
	s.logDirty = false
	return nil
}

// syncFile is the fsyncgate site: a failed fsync is fatal (B16 retries and carries on).
func (s *Store) syncFile(f vfs.File) error {
	err := f.Sync()
	if err != nil && bugs.B16 {
		f.Sync()
		return nil
	}
	return s.fail(err)
}

// ApplySnapshot replaces the whole log with a snapshot boundary at (index, term).
// The driver has already made the state machine durable at index.
func (s *Store) ApplySnapshot(index, term uint64) error {
	if s.err != nil {
		return s.err
	}
	if err := vfs.WriteFileDurable(s.fs, s.p("logmeta"), encodeMeta(index, term)); err != nil {
		return s.fail(err)
	}
	s.metaIndex, s.metaTerm = index, term
	if err := s.resetSegments(); err != nil {
		return s.fail(err)
	}
	s.logDirty = false
	return s.fail(s.newSegment(index + 1))
}

// Compact drops whole segments that end before upTo. The driver never passes
// an index above its newest durable checkpoint.
func (s *Store) Compact(upTo uint64) error {
	if s.err != nil {
		return s.err
	}
	n := 0
	for n < len(s.segs)-1 && s.segs[n+1].first <= upTo {
		n++
	}
	if n == 0 {
		return nil
	}
	k := s.segs[n].first
	term, ok := s.TermAt(k - 1)
	if !ok {
		return s.fail(fmt.Errorf("logstore: no term at %d", k-1))
	}
	if err := vfs.WriteFileDurable(s.fs, s.p("logmeta"), encodeMeta(k-1, term)); err != nil {
		return s.fail(err)
	}
	s.metaIndex, s.metaTerm = k-1, term
	for _, seg := range s.segs[:n] {
		if err := s.fs.Remove(s.p(segName(seg.first))); err != nil {
			return s.fail(err)
		}
	}
	s.segs = append([]*segment(nil), s.segs[n:]...)
	return s.fail(vfs.SyncDir(s.fs, s.p(segmentDir)))
}

// Segments reports the segment count and total bytes, for /status.
func (s *Store) Segments() (count int, bytes int64) {
	for _, seg := range s.segs {
		bytes += seg.size
	}
	return len(s.segs), bytes
}

func (s *Store) Close() error {
	if s.active == nil {
		return nil
	}
	return s.active.Close()
}
