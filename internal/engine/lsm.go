package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/harisaisundhar/seedkv/internal/bugs"
	"github.com/harisaisundhar/seedkv/vfs"
)

// LSM is engine v2: an LSM whose WAL is the Raft log. The memtable is rebuilt
// after a crash by replaying committed entries above FlushedIndex, which is
// written in the same manifest edit as the SST it covers.
//
// One goroutine owns it. Step does one unit of work: flush the immutable
// memtable, or compact one file plus the overlapping files in the next level.
// The replica opens it with --engine v2.
const (
	lsmLevels = 3 // L0, L1, L2. L2 is the bottom: tombstones may die there.
	lsmBottom = 2
)

// ErrNeedsStep means the memtable is full and an immutable one is still
// waiting to be flushed. Call Step, then retry the write.
var ErrNeedsStep = errors.New("lsm: memtable full; call Step")

// LSMOptions. Rand seeds skiplist heights. Zero MemtableBytes means 4 MiB
// and zero CacheBytes means a 64 MiB block cache.
type LSMOptions struct {
	MemtableBytes int
	CacheBytes    int
	Rand          func() uint32
}

// LSM is the on-disk engine.
type LSM struct {
	fs       vfs.FS
	dir      string
	opt      LSMOptions
	mem      *skiplist
	memBytes int
	memMax   uint64
	imm      *skiplist
	immIndex uint64
	flushed  uint64
	applied  uint64
	nextFile uint64
	files    [lsmLevels][]*liveFile
	cache    *blockCache
	manifest string
	pointer  [lsmLevels][]byte
	last     *CheckpointRef
	err      error
}

type liveFile struct {
	fileMeta
	path string
	t    *sstTable
}

// OpenLSM recovers the manifest and SSTs. The memtable starts empty.
func OpenLSM(fs vfs.FS, dir string, opt LSMOptions) (*LSM, error) {
	if opt.Rand == nil {
		opt.Rand = func() uint32 { return 1 }
	}
	if opt.MemtableBytes <= 0 {
		opt.MemtableBytes = 4 << 20
	}
	if opt.CacheBytes <= 0 {
		opt.CacheBytes = 64 << 20
	}
	db := &LSM{fs: fs, dir: dir, opt: opt, mem: newSkiplist(opt.Rand), nextFile: 1, cache: newBlockCache(opt.CacheBytes)}
	if err := fs.MkdirAll(dir); err != nil {
		return nil, err
	}
	if err := fs.MkdirAll(db.p("sst")); err != nil {
		return nil, err
	}
	if err := fs.MkdirAll(db.p(ckptDir)); err != nil {
		return nil, err
	}
	cur, err := vfs.ReadFile(fs, db.p("CURRENT"))
	if errors.Is(err, vfs.ErrNotExist) {
		return db, nil
	}
	if err != nil {
		return nil, err
	}
	db.manifest = string(bytes.TrimSpace(cur))
	data, err := vfs.ReadFile(fs, db.p(db.manifest))
	if err != nil {
		return nil, err
	}
	edits, err := decodeEdits(data)
	if err != nil {
		return nil, err
	}
	for _, e := range edits {
		db.applyEdit(e)
	}
	for lvl := range db.files {
		for _, f := range db.files[lvl] {
			t, err := openSST(fs, f.path, f.num, db.cache)
			if err != nil {
				return nil, fmt.Errorf("lsm: %s: %w", f.path, err)
			}
			f.t = t
		}
	}
	db.applied = db.flushed
	db.loadCheckpoint()
	return db, nil
}

// AppliedIndex is the newest Raft index applied, including the memtable.
func (db *LSM) AppliedIndex() uint64 { return db.applied }

// FlushedIndex is the newest Raft index known to be in an SST. Replay the
// log strictly above it. It advances only with the SST that contains it.
func (db *LSM) FlushedIndex() uint64 { return db.flushed }

// Apply writes a batch into the memtable. index is the Raft index of the
// entry; versions on the ops must be nondecreasing.
func (db *LSM) Apply(b Batch, index uint64) error {
	if db.err != nil {
		return db.err
	}
	if db.over() && db.imm != nil {
		if _, err := db.Step(); err != nil {
			return err
		}
	}
	if db.over() {
		db.freeze()
	}
	for _, op := range b.Ops {
		tomb := op.Kind == Delete
		db.mem.put(op.Key, op.Value, op.Version, tomb)
		db.memBytes += len(op.Key) + len(op.Value) + 16
		if op.Version > db.memMax {
			db.memMax = op.Version
		}
	}
	if index > db.applied {
		db.applied = index
	}
	return nil
}

// Get returns the newest visible value and the Raft index that wrote it.
// A tombstone hides older versions. A read error sticks and fails the next Apply.
func (db *LSM) Get(key []byte) ([]byte, uint64, bool) {
	if v, ver, tomb, ok := db.mem.lookup(key); ok {
		return live(v, ver, tomb)
	}
	if db.imm != nil {
		if v, ver, tomb, ok := db.imm.lookup(key); ok {
			return live(v, ver, tomb)
		}
	}
	l0 := append([]*liveFile(nil), db.files[0]...)
	sort.Slice(l0, func(i, j int) bool { return l0[i].num > l0[j].num })
	for _, f := range l0 {
		if !inRange(f, key) {
			continue
		}
		if v, ver, tomb, ok, err := f.t.get(key); err != nil || ok {
			if err != nil {
				db.err = err
				return nil, 0, false
			}
			return live(v, ver, tomb)
		}
	}
	for lvl := 1; lvl < lsmLevels; lvl++ {
		files := db.files[lvl]
		i := sort.Search(len(files), func(i int) bool { return bytes.Compare(files[i].largest, key) >= 0 })
		if i < len(files) && bytes.Compare(key, files[i].smallest) >= 0 {
			if v, ver, tomb, ok, err := files[i].t.get(key); err != nil || ok {
				if err != nil {
					db.err = err
					return nil, 0, false
				}
				return live(v, ver, tomb)
			}
		}
	}
	return nil, 0, false
}

func live(v []byte, ver uint64, tomb bool) ([]byte, uint64, bool) {
	if tomb {
		return nil, ver, false
	}
	return append([]byte(nil), v...), ver, true
}

// Scan walks live keys in [start, end) in order. limit <= 0 means no limit.
func (db *LSM) Scan(start, end []byte, limit int, fn func(k, v []byte, version uint64) bool) {
	var recs []rec
	recs = append(recs, dumpMem(db.mem)...)
	if db.imm != nil {
		recs = append(recs, dumpMem(db.imm)...)
	}
	for lvl := range db.files {
		for _, f := range db.files[lvl] {
			got, err := f.t.all()
			if err != nil {
				db.err = err
				return
			}
			recs = append(recs, got...)
		}
	}
	n := 0
	for _, r := range mergeRecs(recs, false) {
		if r.kind == kindDel || bytes.Compare(r.user, start) < 0 {
			continue
		}
		if len(end) > 0 && bytes.Compare(r.user, end) >= 0 {
			continue
		}
		if !fn(r.user, r.val, r.seq) {
			return
		}
		n++
		if limit > 0 && n >= limit {
			return
		}
	}
}

// Step flushes one immutable memtable, or compacts one file. The bool is
// false when there was nothing to do.
func (db *LSM) Step() (bool, error) {
	if db.err != nil {
		return false, db.err
	}
	if db.imm == nil && db.over() {
		db.freeze()
	}
	if db.imm != nil {
		return true, db.flush()
	}
	if lvl := db.pick(); lvl >= 0 {
		return true, db.compact(lvl)
	}
	return false, nil
}

// Close closes SST files.
func (db *LSM) Close() {
	for lvl := range db.files {
		for _, f := range db.files[lvl] {
			f.t.close()
		}
	}
}

func (db *LSM) over() bool { return db.memBytes >= db.opt.MemtableBytes && db.memBytes > 0 }

// Checkpoint flushes every memtable (the Raft log may then be cut to
// FlushedIndex) and writes a v1 checkpoint image so a snapshot can move.
func (db *LSM) Checkpoint(meta []byte) (CheckpointRef, error) {
	if err := db.drain(); err != nil {
		return CheckpointRef{}, err
	}
	e := &Engine{
		fs: db.fs, dir: db.dir, applied: db.applied,
		opts: Options{Rand: db.opt.Rand, Keep: 2}, sl: newSkiplist(db.opt.Rand),
	}
	db.Scan(nil, nil, 0, func(k, v []byte, ver uint64) bool {
		e.sl.put(k, v, ver, false)
		return true
	})
	ref, err := e.Checkpoint(meta)
	if err != nil {
		return CheckpointRef{}, err
	}
	db.last = &ref
	return ref, nil
}

// Restore replaces the state with a v1 checkpoint image. Old SSTs are dropped
// in the manifest with FlushedIndex 0, so a crash before the next Checkpoint
// replays the Raft log instead of serving a half-applied snapshot.
func (db *LSM) Restore(r io.Reader) ([]byte, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	sl, applied, meta, err := decode(b, db.opt.Rand)
	if err != nil {
		return nil, err
	}
	e := edit{flush: true, flushed: 0}
	for lvl := range db.files {
		for _, f := range db.files[lvl] {
			e.dels = append(e.dels, fileRef{lvl, f.num})
			f.t.close()
		}
	}
	if err := db.commit(e); err != nil {
		return nil, err
	}
	db.mem = newSkiplist(db.opt.Rand)
	db.imm, db.memBytes, db.memMax = nil, 0, 0
	for n := sl.head.next[0]; n != nil; n = n.next[0] {
		db.mem.put(n.key, n.value, n.version, false)
		db.memBytes += len(n.key) + len(n.value) + 16
		if n.version > db.memMax {
			db.memMax = n.version
		}
	}
	db.applied = applied
	return meta, nil
}

// LastCheckpoint is the v1 image whose index equals the applied index.
func (db *LSM) LastCheckpoint() (CheckpointRef, bool) {
	if db.last != nil && db.last.Index == db.applied {
		return *db.last, true
	}
	return CheckpointRef{}, false
}

func (db *LSM) loadCheckpoint() {
	names, err := db.fs.List(db.p(ckptDir))
	if err != nil {
		return
	}
	var best CheckpointRef
	var ok bool
	for _, n := range names {
		if !strings.HasSuffix(n, ".ckpt") {
			continue
		}
		idx, err := strconv.ParseUint(strings.TrimSuffix(n, ".ckpt"), 10, 64)
		if err != nil || idx != db.applied {
			continue
		}
		p := db.p(path.Join(ckptDir, n))
		b, err := vfs.ReadFile(db.fs, p)
		if err != nil {
			continue
		}
		_, _, meta, err := decode(b, db.opt.Rand)
		if err != nil {
			continue
		}
		best = CheckpointRef{Index: idx, Meta: meta, Path: p}
		ok = true
	}
	if ok {
		db.last = &best
	}
}

func (db *LSM) drain() error {
	for db.memBytes > 0 || db.imm != nil {
		if db.imm == nil {
			db.freeze()
		}
		if err := db.flush(); err != nil {
			return err
		}
	}
	return db.err
}

func (db *LSM) freeze() {
	db.imm, db.immIndex = db.mem, db.memMax
	db.mem = newSkiplist(db.opt.Rand)
	db.memBytes, db.memMax = 0, 0
}

func (db *LSM) flush() error {
	recs := dumpMem(db.imm)
	num := db.nextFile
	db.nextFile++
	meta, err := db.writeFile(0, num, recs)
	if err != nil {
		return err
	}
	mark := db.immIndex
	if db.applied > mark {
		mark = db.applied
	}
	// B18 persists the file and the index in two syncs, so a crash between
	// them leaves an SST the log will replay on top of.
	if bugs.B18 {
		if err := db.commit(edit{adds: []fileMeta{meta}, next: db.nextFile}); err != nil {
			return err
		}
		if err := db.commit(edit{flush: true, flushed: mark}); err != nil {
			return err
		}
	} else if err := db.commit(edit{adds: []fileMeta{meta}, flush: true, flushed: mark, next: db.nextFile}); err != nil {
		return err
	}
	db.imm = nil
	return nil
}

// pick is the LevelDB score: L0 is file count / 4, deeper levels are
// bytes / (10 MiB × 10^(level-1)). The bottom level is never compacted.
func (db *LSM) pick() int {
	best, lvl := 1.0, -1
	if s := float64(len(db.files[0])) / 4; s > best {
		best, lvl = s, 0
	}
	for l := 1; l < lsmBottom; l++ {
		var n int64
		for _, f := range db.files[l] {
			n += f.size
		}
		target := float64(int64(10<<20) * pow10(l-1))
		if s := float64(n) / target; s > best {
			best, lvl = s, l
		}
	}
	return lvl
}

func pow10(n int) int64 {
	p := int64(1)
	for i := 0; i < n; i++ {
		p *= 10
	}
	return p
}

// compact writes one file (round-robin by key) and the next level's overlap
// to the next level, syncs the output, then the manifest, and only then
// deletes the inputs. B19 deletes the inputs first.
func (db *LSM) compact(level int) error {
	files := db.files[level]
	idx := 0
	for i, f := range files {
		if bytes.Compare(f.largest, db.pointer[level]) > 0 {
			idx = i
			break
		}
	}
	picked := files[idx]
	db.pointer[level] = append([]byte(nil), picked.largest...)
	inputs := []*liveFile{picked}
	var recs []rec
	got, err := picked.t.all()
	if err != nil {
		return err
	}
	recs = append(recs, got...)
	if level+1 < lsmLevels {
		for _, f := range db.files[level+1] {
			if bytes.Compare(f.largest, picked.smallest) < 0 || bytes.Compare(f.smallest, picked.largest) > 0 {
				continue
			}
			inputs = append(inputs, f)
			more, err := f.t.all()
			if err != nil {
				return err
			}
			recs = append(recs, more...)
		}
	}
	if bugs.B19 {
		for _, f := range inputs {
			f.t.close()
			db.fs.Remove(f.path)
		}
	}
	out := mergeRecs(recs, level+1 == lsmBottom)
	var adds []fileMeta
	if len(out) > 0 {
		num := db.nextFile
		db.nextFile++
		meta, err := db.writeFile(level+1, num, out)
		if err != nil {
			return err
		}
		adds = []fileMeta{meta}
	}
	e := edit{adds: adds, next: db.nextFile}
	for _, f := range inputs {
		e.dels = append(e.dels, fileRef{f.level, f.num})
	}
	if err := db.commit(e); err != nil {
		return err
	}
	if !bugs.B19 {
		for _, f := range inputs {
			f.t.close()
			db.fs.Remove(f.path)
		}
	}
	return nil
}

func (db *LSM) writeFile(level int, num uint64, recs []rec) (fileMeta, error) {
	body := buildSST(recs)
	name := db.p(fmt.Sprintf("sst/%06d.sst", num))
	f, err := db.fs.Create(name)
	if err != nil {
		return fileMeta{}, err
	}
	if _, err := f.Write(body); err != nil {
		f.Close()
		return fileMeta{}, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fileMeta{}, err
	}
	if err := f.Close(); err != nil {
		return fileMeta{}, err
	}
	if err := vfs.SyncDir(db.fs, db.p("sst")); err != nil {
		return fileMeta{}, err
	}
	return fileMeta{
		level: level, num: num, size: int64(len(body)),
		smallest: append([]byte(nil), recs[0].user...),
		largest:  append([]byte(nil), recs[len(recs)-1].user...),
	}, nil
}

func (db *LSM) commit(e edit) error {
	if db.manifest == "" {
		db.manifest = "MANIFEST-000001"
		f, err := db.fs.Create(db.p(db.manifest))
		if err != nil {
			return err
		}
		f.Close()
		if err := vfs.WriteFileDurable(db.fs, db.p("CURRENT"), []byte(db.manifest+"\n")); err != nil {
			return err
		}
	}
	f, err := db.fs.OpenReadWrite(db.p(db.manifest))
	if err != nil {
		return err
	}
	if _, err := f.Write(encodeEdit(e)); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	db.applyEdit(e)
	for _, a := range e.adds {
		for _, f := range db.files[a.level] {
			if f.num == a.num && f.t == nil {
				t, err := openSST(db.fs, f.path, f.num, db.cache)
				if err != nil {
					return err
				}
				f.t = t
			}
		}
	}
	return nil
}

func (db *LSM) applyEdit(e edit) {
	for _, a := range e.adds {
		f := &liveFile{fileMeta: a, path: db.p(fmt.Sprintf("sst/%06d.sst", a.num))}
		db.files[a.level] = insertFile(db.files[a.level], f)
		if a.num >= db.nextFile {
			db.nextFile = a.num + 1
		}
	}
	if len(e.dels) > 0 {
		drop := map[uint64]bool{}
		for _, d := range e.dels {
			drop[d.num] = true
		}
		for lvl := range db.files {
			kept := make([]*liveFile, 0, len(db.files[lvl]))
			for _, f := range db.files[lvl] {
				if !drop[f.num] {
					kept = append(kept, f)
				}
			}
			db.files[lvl] = kept
		}
	}
	if e.flush {
		db.flushed = e.flushed
	}
	if e.next > db.nextFile {
		db.nextFile = e.next
	}
}

func insertFile(files []*liveFile, f *liveFile) []*liveFile {
	i := sort.Search(len(files), func(i int) bool { return bytes.Compare(files[i].smallest, f.smallest) >= 0 })
	files = append(files, nil)
	copy(files[i+1:], files[i:])
	files[i] = f
	return files
}

func (db *LSM) p(name string) string { return path.Join(db.dir, name) }

func inRange(f *liveFile, key []byte) bool {
	return bytes.Compare(key, f.smallest) >= 0 && bytes.Compare(key, f.largest) <= 0
}

func dumpMem(s *skiplist) []rec {
	var out []rec
	for n := s.head.next[0]; n != nil; n = n.next[0] {
		kind := byte(kindPut)
		if n.tombstone {
			kind = kindDel
		}
		out = append(out, rec{append([]byte(nil), n.key...), n.version, kind, append([]byte(nil), n.value...)})
	}
	return out
}

// blockCache is an LRU of data blocks keyed by (file number, offset).
type blockCache struct {
	max   int
	used  int
	m     map[cacheKey][]byte
	order []cacheKey
}

type cacheKey struct {
	num uint64
	off int64
}

func newBlockCache(max int) *blockCache {
	return &blockCache{max: max, m: map[cacheKey][]byte{}}
}

func (c *blockCache) get(k cacheKey) ([]byte, bool) {
	b, ok := c.m[k]
	if !ok {
		return nil, false
	}
	c.touch(k)
	return b, true
}

func (c *blockCache) put(k cacheKey, b []byte) {
	if len(b) > c.max {
		return
	}
	if old, ok := c.m[k]; ok {
		c.used -= len(old)
	}
	c.m[k] = b
	c.used += len(b)
	c.touch(k)
	for c.used > c.max && len(c.order) > 1 {
		old := c.order[0]
		c.order = c.order[1:]
		c.used -= len(c.m[old])
		delete(c.m, old)
	}
}

func (c *blockCache) touch(k cacheKey) {
	for i, x := range c.order {
		if x == k {
			c.order = append(c.order[:i], c.order[i+1:]...)
			break
		}
	}
	c.order = append(c.order, k)
}

// sstTable reads one SSTable. The index and bloom stay in memory; data
// blocks come through the cache.
type sstTable struct {
	num    uint64
	f      vfs.File
	index  []sstHandle
	filter []byte
	cache  *blockCache
}

func openSST(fs vfs.FS, name string, num uint64, cache *blockCache) (*sstTable, error) {
	size, err := fs.Stat(name)
	if err != nil {
		return nil, err
	}
	f, err := fs.Open(name)
	if err != nil {
		return nil, err
	}
	if size < 48 {
		f.Close()
		return nil, ErrCorrupt
	}
	foot := make([]byte, 48)
	if _, err := f.ReadAt(foot, size-48); err != nil {
		f.Close()
		return nil, err
	}
	if binary.LittleEndian.Uint64(foot[40:48]) != sstMagic {
		f.Close()
		return nil, ErrCorrupt
	}
	t := &sstTable{num: num, f: f, cache: cache}
	filter, err := t.readBlock(int64(binary.LittleEndian.Uint64(foot[0:8])), int(binary.LittleEndian.Uint64(foot[8:16])))
	if err != nil {
		f.Close()
		return nil, err
	}
	t.filter = filter
	ib, err := t.readBlock(int64(binary.LittleEndian.Uint64(foot[16:24])), int(binary.LittleEndian.Uint64(foot[24:32])))
	if err != nil {
		f.Close()
		return nil, err
	}
	restarts, end, ok := blockTrailer(ib)
	if !ok {
		f.Close()
		return nil, ErrCorrupt
	}
	_ = restarts
	off := 0
	var prev []byte
	for off < end {
		k, v, next, good := readEntry(ib, off, end, prev)
		if !good || len(v) != 16 {
			f.Close()
			return nil, ErrCorrupt
		}
		t.index = append(t.index, sstHandle{k, int64(binary.LittleEndian.Uint64(v[:8])), int(binary.LittleEndian.Uint64(v[8:]))})
		prev, off = k, next
	}
	if len(t.index) == 0 {
		f.Close()
		return nil, ErrCorrupt
	}
	return t, nil
}

func (t *sstTable) close() { t.f.Close() }

func (t *sstTable) readBlock(off int64, length int) ([]byte, error) {
	k := cacheKey{t.num, off}
	if b, ok := t.cache.get(k); ok {
		return b, nil
	}
	buf := make([]byte, length)
	if _, err := t.f.ReadAt(buf, off); err != nil {
		return nil, err
	}
	payload, ok := unwrapBlock(buf)
	if !ok {
		return nil, ErrCorrupt
	}
	t.cache.put(k, payload)
	return payload, nil
}

func (t *sstTable) get(user []byte) (val []byte, ver uint64, tomb, found bool, err error) {
	if !bloomMay(t.filter, user) {
		return nil, 0, false, false, nil
	}
	i := sort.Search(len(t.index), func(i int) bool { return bytes.Compare(t.index[i].key, user) >= 0 })
	if i == len(t.index) {
		return nil, 0, false, false, nil
	}
	blk, err := t.readBlock(t.index[i].off, t.index[i].length)
	if err != nil {
		return nil, 0, false, false, err
	}
	k, v, ok := seekGE(blk, user)
	if !ok || !bytes.Equal(k, user) {
		return nil, 0, false, false, nil
	}
	seq, kind, val, good := decodeVal(v)
	if !good {
		return nil, 0, false, false, ErrCorrupt
	}
	return val, seq, kind == kindDel, true, nil
}

func (t *sstTable) all() ([]rec, error) {
	var out []rec
	for _, h := range t.index {
		blk, err := t.readBlock(h.off, h.length)
		if err != nil {
			return nil, err
		}
		_, end, ok := blockTrailer(blk)
		if !ok {
			return nil, ErrCorrupt
		}
		off := 0
		var prev []byte
		for off < end {
			k, v, next, good := readEntry(blk, off, end, prev)
			if !good {
				return nil, ErrCorrupt
			}
			seq, kind, val, good := decodeVal(v)
			if !good {
				return nil, ErrCorrupt
			}
			out = append(out, rec{append([]byte(nil), k...), seq, kind, append([]byte(nil), val...)})
			prev, off = k, next
		}
	}
	return out, nil
}
