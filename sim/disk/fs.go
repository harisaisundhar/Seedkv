// Package disk is a crashable in-memory vfs.FS. The crash semantics follow
// Pebble's CrashableMem (vfs/mem_fs.go, BSD-3):
//
//   - a file's bytes are durable only after File.Sync;
//   - a create, rename or remove is durable only after its directory is synced;
//   - Crash keeps the durable bytes plus a random prefix of the unsynced
//     suffix, in 512-byte sectors, and may tear the last kept sector.
//
// Faults are armed by the simulator: EIO on the nth Sync, Write or Read (a
// failed Sync stays failed), a bit flip in durable bytes, and a misdirected write.
package disk

import (
	"errors"
	"io"
	"path"
	"sort"
	"strings"

	"github.com/harisaisundhar/seedkv/vfs"
)

// SectorSize is the torn-write granularity.
const SectorSize = 512

// ErrIO is an injected I/O error.
var ErrIO = errors.New("disk: injected EIO")

// Op names an operation an EIO can be armed on.
type Op uint8

const (
	OpSync Op = iota
	OpWrite
	OpRead
)

type node struct {
	data, synced []byte
	syncFailed   bool
}

type dir struct {
	live, synced map[string]*node
}

// FS is single-threaded, like everything the simulator owns.
type FS struct {
	dirs map[string]*dir

	// TornProb is the chance, per crash and file, that the last kept sector is torn.
	TornProb float64

	counts    [3]int
	eioAt     [3]int // nth op (1-based) that fails; 0 is unarmed
	misAt     int    // nth write that lands a sector off; 0 is unarmed
	writes    int
	corrupted bool
}

func New() *FS {
	f := &FS{dirs: map[string]*dir{}}
	f.dirs["."] = &dir{live: map[string]*node{}, synced: map[string]*node{}}
	return f
}

// ArmEIO makes the nth (1-based, counted from now) op of this kind fail.
func (f *FS) ArmEIO(op Op, nth int) {
	f.eioAt[op] = f.counts[op] + nth
}

// ArmMisdirect makes the nth write from now land one sector away from its offset.
func (f *FS) ArmMisdirect(nth int) { f.misAt = f.writes + nth }

// Disarm clears armed EIO and misdirect faults.
func (f *FS) Disarm() {
	f.eioAt = [3]int{}
	f.misAt = 0
}

// Corrupted reports whether a bit flip or misdirected write ever hit this disk.
func (f *FS) Corrupted() bool { return f.corrupted }

func split(name string) (string, string) {
	name = path.Clean(name)
	return path.Dir(name), path.Base(name)
}

func (f *FS) lookup(name string) (*dir, string, error) {
	d, base := split(name)
	dd := f.dirs[d]
	if dd == nil {
		return nil, "", vfs.ErrNotExist
	}
	return dd, base, nil
}

func (f *FS) Create(name string) (vfs.File, error) {
	d, base, err := f.lookup(name)
	if err != nil {
		return nil, err
	}
	n := d.live[base]
	if n == nil {
		n = &node{}
		d.live[base] = n
	}
	n.data = nil
	return &file{fs: f, n: n, rw: true}, nil
}

func (f *FS) Open(name string) (vfs.File, error) { return f.open(name, false) }

func (f *FS) OpenReadWrite(name string) (vfs.File, error) { return f.open(name, true) }

func (f *FS) open(name string, rw bool) (vfs.File, error) {
	d, base, err := f.lookup(name)
	if err != nil {
		return nil, err
	}
	n := d.live[base]
	if n == nil {
		return nil, vfs.ErrNotExist
	}
	return &file{fs: f, n: n, rw: rw}, nil
}

func (f *FS) OpenDir(name string) (vfs.File, error) {
	d := f.dirs[path.Clean(name)]
	if d == nil {
		return nil, vfs.ErrNotExist
	}
	return &dirFile{d: d}, nil
}

func (f *FS) Remove(name string) error {
	d, base, err := f.lookup(name)
	if err != nil {
		return err
	}
	if d.live[base] == nil {
		return vfs.ErrNotExist
	}
	delete(d.live, base)
	return nil
}

func (f *FS) Rename(oldname, newname string) error {
	od, ob, err := f.lookup(oldname)
	if err != nil {
		return err
	}
	nd, nb, err := f.lookup(newname)
	if err != nil {
		return err
	}
	n := od.live[ob]
	if n == nil {
		return vfs.ErrNotExist
	}
	delete(od.live, ob)
	nd.live[nb] = n
	return nil
}

// MkdirAll creates directories durably. Directory creation is outside the
// fault model: seedkv creates its directories once, at first boot.
func (f *FS) MkdirAll(name string) error {
	name = path.Clean(name)
	for name != "." && name != "/" {
		if f.dirs[name] == nil {
			f.dirs[name] = &dir{live: map[string]*node{}, synced: map[string]*node{}}
		}
		name = path.Dir(name)
	}
	return nil
}

func (f *FS) List(name string) ([]string, error) {
	d := f.dirs[path.Clean(name)]
	if d == nil {
		return nil, vfs.ErrNotExist
	}
	out := make([]string, 0, len(d.live))
	for k := range d.live {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, nil
}

func (f *FS) Stat(name string) (int64, error) {
	d, base, err := f.lookup(name)
	if err != nil {
		return 0, err
	}
	n := d.live[base]
	if n == nil {
		return 0, vfs.ErrNotExist
	}
	return int64(len(n.data)), nil
}

// Crash drops everything that was not durable. rnd returns uniform draws.
func (f *FS) Crash(rnd func() uint64) {
	seen := map[*node]bool{}
	for _, name := range f.dirNames() {
		d := f.dirs[name]
		d.live = make(map[string]*node, len(d.synced))
		for k, n := range d.synced {
			d.live[k] = n
		}
		for _, k := range sortedKeys(d.live) {
			n := d.live[k]
			if seen[n] {
				continue
			}
			seen[n] = true
			f.crashFile(n, rnd)
		}
	}
	f.Disarm()
}

func (f *FS) crashFile(n *node, rnd func() uint64) {
	n.syncFailed = false
	if len(n.data) < len(n.synced) || string(n.data[:len(n.synced)]) != string(n.synced) {
		// Truncated or rewritten since the last Sync: only the durable bytes survive.
		n.data = append([]byte(nil), n.synced...)
		return
	}
	suffix := n.data[len(n.synced):]
	sectors := (len(suffix) + SectorSize - 1) / SectorSize
	keep := 0
	if sectors > 0 {
		keep = int(rnd() % uint64(sectors+1))
	}
	end := keep * SectorSize
	if end > len(suffix) {
		end = len(suffix)
	}
	out := append(append([]byte(nil), n.synced...), suffix[:end]...)
	if keep > 0 && f.TornProb > 0 && float64(rnd()%1_000_000)/1e6 < f.TornProb {
		start := len(n.synced) + (keep-1)*SectorSize
		cut := start + int(rnd()%uint64(len(out)-start))
		for i := cut; i < len(out); i++ {
			out[i] = byte(rnd())
		}
	}
	n.data = out
	n.synced = append([]byte(nil), out...)
}

// BitFlip flips one bit in the durable bytes of the first file (in name order)
// whose path has the given prefix, at frac (0..1e6) of its bytes, never in
// the last guard bytes. It reports whether a bit was flipped.
func (f *FS) BitFlip(prefix string, frac uint64, guard int) bool {
	for _, dname := range f.dirNames() {
		d := f.dirs[dname]
		for _, k := range sortedKeys(d.live) {
			full := path.Join(dname, k)
			if !strings.HasPrefix(full, prefix) {
				continue
			}
			n := d.live[k]
			span := len(n.synced) - guard
			if span <= 0 || len(n.data) < len(n.synced) {
				continue
			}
			off := int(frac % 1_000_000 * uint64(span) / 1_000_000)
			bit := byte(1) << (frac % 8)
			n.synced[off] ^= bit
			n.data[off] ^= bit
			f.corrupted = true
			return true
		}
	}
	return false
}

func (f *FS) dirNames() []string {
	out := make([]string, 0, len(f.dirs))
	for k := range f.dirs {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedKeys(m map[string]*node) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (f *FS) hit(op Op) bool {
	f.counts[op]++
	return f.eioAt[op] != 0 && f.counts[op] == f.eioAt[op]
}

type file struct {
	fs     *FS
	n      *node
	rw     bool
	closed bool
}

var errClosed = errors.New("disk: file closed")

func (h *file) ReadAt(p []byte, off int64) (int, error) {
	if h.closed {
		return 0, errClosed
	}
	if h.fs.hit(OpRead) {
		return 0, ErrIO
	}
	if off >= int64(len(h.n.data)) {
		return 0, io.EOF
	}
	n := copy(p, h.n.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (h *file) Write(p []byte) (int, error) {
	if h.closed || !h.rw {
		return 0, errClosed
	}
	if h.fs.hit(OpWrite) {
		return 0, ErrIO
	}
	h.fs.writes++
	if h.fs.misAt != 0 && h.fs.writes == h.fs.misAt {
		h.fs.corrupted = true
		if len(h.n.data) >= SectorSize {
			// One sector early: the write lands over bytes already there.
			at := len(h.n.data) - SectorSize
			buf := append(append([]byte(nil), h.n.data[:at]...), p...)
			if len(buf) < len(h.n.data) {
				buf = append(buf, h.n.data[len(buf):]...)
			}
			h.n.data = buf
			return len(p), nil
		}
		h.n.data = append(h.n.data, make([]byte, SectorSize)...)
	}
	h.n.data = append(h.n.data, p...)
	return len(p), nil
}

func (h *file) Truncate(size int64) error {
	if h.closed || !h.rw {
		return errClosed
	}
	if size < int64(len(h.n.data)) {
		h.n.data = append([]byte(nil), h.n.data[:size]...)
	} else {
		h.n.data = append(h.n.data, make([]byte, size-int64(len(h.n.data)))...)
	}
	return nil
}

func (h *file) Sync() error {
	if h.closed {
		return errClosed
	}
	if h.n.syncFailed {
		return ErrIO
	}
	if h.fs.hit(OpSync) {
		h.n.syncFailed = true
		return ErrIO
	}
	h.n.synced = append(h.n.synced[:0], h.n.data...)
	return nil
}

func (h *file) Close() error {
	h.closed = true
	return nil
}

type dirFile struct{ d *dir }

func (d *dirFile) ReadAt([]byte, int64) (int, error) { return 0, errClosed }
func (d *dirFile) Write([]byte) (int, error)         { return 0, errClosed }
func (d *dirFile) Truncate(int64) error              { return errClosed }
func (d *dirFile) Close() error                      { return nil }

func (d *dirFile) Sync() error {
	d.d.synced = make(map[string]*node, len(d.d.live))
	for k, n := range d.d.live {
		d.d.synced[k] = n
	}
	return nil
}
