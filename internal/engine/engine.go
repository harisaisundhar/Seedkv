// Package engine is the state machine's storage: an in-memory skiplist with
// atomic, CRC-checked checkpoint files. Durability between checkpoints comes
// from the Raft log, which the driver replays above the checkpoint index.
//
// Checkpoint file ckpt/<applied index, 20 digits>.ckpt, little-endian:
//
//	"SEEDCKP1" | version u32 = 1 | applied u64 | uvarint metaLen | meta | count u64 |
//	count × (uvarint klen | key | uvarint vlen | value | version u64 | flags u8) |
//	crc32c(all prior bytes) | "SEEDCKP1"
package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"path"
	"strconv"
	"strings"

	"github.com/harisaisundhar/seedkv/vfs"
)

// OpKind is Put or Delete.
type OpKind uint8

const (
	Put OpKind = iota + 1
	Delete
)

// Op is one change. Version is stored with a Put and returned by Get.
type Op struct {
	Kind       OpKind
	Key, Value []byte
	Version    uint64
}

// Batch is applied atomically.
type Batch struct{ Ops []Op }

// CheckpointRef names a durable checkpoint.
type CheckpointRef struct {
	Index uint64
	Meta  []byte
	Path  string
}

// Options: Rand drives skiplist heights. The simulator passes its node stream;
// the server a seeded PCG.
type Options struct {
	Rand func() uint32
	// Keep is how many checkpoints stay on disk (default 2).
	Keep int
}

// ErrCorrupt means no usable checkpoint survived.
var ErrCorrupt = errors.New("engine: corrupt checkpoint")

const (
	ckptMagic = "SEEDCKP1"
	ckptDir   = "ckpt"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Engine is single-threaded: the driver's loop is its only caller.
type Engine struct {
	fs      vfs.FS
	dir     string
	opts    Options
	sl      *skiplist
	applied uint64
	last    *CheckpointRef
	// Skipped counts newer checkpoints that failed validation at Open.
	Skipped int
}

// OpenV1 loads the newest valid checkpoint in dir. If newer ones are invalid,
// Skipped says how many; the driver decides whether the log still covers the gap.
func OpenV1(fs vfs.FS, dir string, opts Options) (*Engine, error) {
	if opts.Rand == nil {
		return nil, errors.New("engine: Options.Rand is required")
	}
	if opts.Keep <= 0 {
		opts.Keep = 2
	}
	e := &Engine{fs: fs, dir: dir, opts: opts, sl: newSkiplist(opts.Rand)}
	if err := fs.MkdirAll(path.Join(dir, ckptDir)); err != nil {
		return nil, err
	}
	refs, err := e.list()
	if err != nil {
		return nil, err
	}
	for i := len(refs) - 1; i >= 0; i-- {
		b, err := vfs.ReadFile(fs, refs[i].Path)
		if err != nil {
			return nil, err
		}
		sl, applied, meta, err := decode(b, opts.Rand)
		if err != nil || applied != refs[i].Index {
			e.Skipped++
			continue
		}
		e.sl, e.applied = sl, applied
		refs[i].Meta = meta
		e.last = &refs[i]
		return e, nil
	}
	if len(refs) > 0 {
		return nil, fmt.Errorf("%w: none of %d checkpoints is valid", ErrCorrupt, len(refs))
	}
	return e, nil
}

func (e *Engine) list() ([]CheckpointRef, error) {
	names, err := e.fs.List(path.Join(e.dir, ckptDir))
	if err != nil {
		return nil, err
	}
	var out []CheckpointRef
	for _, n := range names {
		if !strings.HasSuffix(n, ".ckpt") {
			continue
		}
		idx, err := strconv.ParseUint(strings.TrimSuffix(n, ".ckpt"), 10, 64)
		if err != nil {
			continue
		}
		out = append(out, CheckpointRef{Index: idx, Path: path.Join(e.dir, ckptDir, n)})
	}
	return out, nil
}

// Apply runs every op, then records appliedIndex.
func (e *Engine) Apply(b Batch, appliedIndex uint64) error {
	for _, op := range b.Ops {
		k := append([]byte(nil), op.Key...)
		switch op.Kind {
		case Put:
			e.sl.put(k, append([]byte(nil), op.Value...), op.Version, false)
		case Delete:
			e.sl.put(k, nil, op.Version, true)
		default:
			return fmt.Errorf("engine: bad op %d", op.Kind)
		}
	}
	if appliedIndex > e.applied {
		e.applied = appliedIndex
	}
	return nil
}

// Get returns the value and its version.
func (e *Engine) Get(key []byte) (val []byte, version uint64, ok bool) {
	n := e.sl.get(key)
	if n == nil {
		return nil, 0, false
	}
	return n.value, n.version, true
}

// Scan calls fn for live keys in [start, end) in order, at most limit times
// (limit <= 0 is no limit). An empty end is unbounded. fn returns false to stop.
func (e *Engine) Scan(start, end []byte, limit int, fn func(k, v []byte, version uint64) bool) {
	n := e.sl.seek(start, nil)
	for k := 0; n != nil; n = n.next[0] {
		if len(end) > 0 && bytes.Compare(n.key, end) >= 0 {
			return
		}
		if n.tombstone {
			continue
		}
		if limit > 0 && k >= limit {
			return
		}
		k++
		if !fn(n.key, n.value, n.version) {
			return
		}
	}
}

func (e *Engine) AppliedIndex() uint64 { return e.applied }

// Len is the number of live keys, internal ones included.
func (e *Engine) Len() int { return e.sl.live }

// Checkpoint writes the current state durably and atomically, then keeps
// only the newest Options.Keep checkpoints.
func (e *Engine) Checkpoint(meta []byte) (CheckpointRef, error) {
	ref := CheckpointRef{
		Index: e.applied,
		Meta:  append([]byte(nil), meta...),
		Path:  path.Join(e.dir, ckptDir, fmt.Sprintf("%020d.ckpt", e.applied)),
	}
	if err := vfs.WriteFileDurable(e.fs, ref.Path, e.encode(meta)); err != nil {
		return CheckpointRef{}, err
	}
	e.last = &ref
	refs, err := e.list()
	if err != nil {
		return ref, err
	}
	removed := false
	for i := 0; i < len(refs)-e.opts.Keep; i++ {
		if err := e.fs.Remove(refs[i].Path); err != nil {
			return ref, err
		}
		removed = true
	}
	if removed {
		return ref, vfs.SyncDir(e.fs, path.Join(e.dir, ckptDir))
	}
	return ref, nil
}

// LastCheckpoint is the newest durable checkpoint.
func (e *Engine) LastCheckpoint() (CheckpointRef, bool) {
	if e.last == nil {
		return CheckpointRef{}, false
	}
	return *e.last, true
}

// Restore replaces the state with a checkpoint image (a Raft snapshot payload).
// The driver then calls Checkpoint to make it durable.
func (e *Engine) Restore(r io.Reader) (meta []byte, err error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	sl, applied, meta, err := decode(b, e.opts.Rand)
	if err != nil {
		return nil, err
	}
	e.sl, e.applied = sl, applied
	return meta, nil
}

// Verify checks a checkpoint image without touching the engine.
func Verify(b []byte) error {
	_, _, _, err := decode(b, func() uint32 { return 0 })
	return err
}

// Step is background work for the v2 LSM. v1 has none.
func (e *Engine) Step() (bool, error) { return false, nil }

// FlushedIndex is the newest Raft index durable in the engine. v1 keeps
// everything in memory, so it is the applied index.
func (e *Engine) FlushedIndex() uint64 { return e.applied }

// DB is the state a replica drives. v1 is in memory; v2 is the LSM.
type DB interface {
	Apply(Batch, uint64) error
	Get(key []byte) (val []byte, version uint64, ok bool)
	Scan(start, end []byte, limit int, fn func(k, v []byte, version uint64) bool)
	AppliedIndex() uint64
	FlushedIndex() uint64
	Checkpoint(meta []byte) (CheckpointRef, error)
	LastCheckpoint() (CheckpointRef, bool)
	Restore(r io.Reader) (meta []byte, err error)
	Step() (bool, error)
}

var (
	_ DB = (*Engine)(nil)
	_ DB = (*LSM)(nil)
)

func (e *Engine) Close() error { return nil }

func (e *Engine) encode(meta []byte) []byte {
	b := []byte(ckptMagic)
	b = binary.LittleEndian.AppendUint32(b, 1)
	b = binary.LittleEndian.AppendUint64(b, e.applied)
	b = binary.AppendUvarint(b, uint64(len(meta)))
	b = append(b, meta...)
	countAt := len(b)
	b = binary.LittleEndian.AppendUint64(b, 0)
	var count uint64
	for n := e.sl.head.next[0]; n != nil; n = n.next[0] {
		if n.tombstone {
			continue
		}
		count++
		b = binary.AppendUvarint(b, uint64(len(n.key)))
		b = append(b, n.key...)
		b = binary.AppendUvarint(b, uint64(len(n.value)))
		b = append(b, n.value...)
		b = binary.LittleEndian.AppendUint64(b, n.version)
		b = append(b, 0)
	}
	binary.LittleEndian.PutUint64(b[countAt:], count)
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	return append(b, ckptMagic...)
}

func decode(b []byte, rand func() uint32) (*skiplist, uint64, []byte, error) {
	bad := func(what string) (*skiplist, uint64, []byte, error) {
		return nil, 0, nil, fmt.Errorf("%w: %s", ErrCorrupt, what)
	}
	if len(b) < 8+4+8+1+8+4+8 || string(b[:8]) != ckptMagic || string(b[len(b)-8:]) != ckptMagic {
		return bad("magic")
	}
	body := b[:len(b)-12]
	if binary.LittleEndian.Uint32(b[len(b)-12:]) != crc32.Checksum(body, castagnoli) {
		return bad("crc")
	}
	if binary.LittleEndian.Uint32(body[8:]) != 1 {
		return bad("version")
	}
	applied := binary.LittleEndian.Uint64(body[12:])
	r := body[20:]
	mlen, n := binary.Uvarint(r)
	if n <= 0 || mlen > uint64(len(r)-n) {
		return bad("meta")
	}
	meta := append([]byte(nil), r[n:n+int(mlen)]...)
	r = r[n+int(mlen):]
	if len(r) < 8 {
		return bad("count")
	}
	count := binary.LittleEndian.Uint64(r)
	r = r[8:]
	sl := newSkiplist(rand)
	field := func() ([]byte, bool) {
		l, n := binary.Uvarint(r)
		if n <= 0 || l > uint64(len(r)-n) {
			return nil, false
		}
		v := append([]byte(nil), r[n:n+int(l)]...)
		r = r[n+int(l):]
		return v, true
	}
	for i := uint64(0); i < count; i++ {
		k, ok1 := field()
		v, ok2 := field()
		if !ok1 || !ok2 || len(r) < 9 {
			return bad("record")
		}
		sl.put(k, v, binary.LittleEndian.Uint64(r), false)
		r = r[9:]
	}
	if len(r) != 0 {
		return bad("trailing bytes")
	}
	return sl, applied, meta, nil
}
