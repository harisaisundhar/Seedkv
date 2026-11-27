// Package osfs is vfs on the real disk. Sync is fsync on Linux and
// F_FULLFSYNC on macOS (Go's os.File.Sync does both).
package osfs

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"

	"github.com/harisaisundhar/seedkv/vfs"
)

// FS roots every name at Dir.
type FS struct{ Dir string }

func New(dir string) FS { return FS{Dir: dir} }

func (o FS) path(name string) string { return filepath.Join(o.Dir, filepath.FromSlash(name)) }

func (o FS) Create(name string) (vfs.File, error) {
	return o.open(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_APPEND)
}

func (o FS) Open(name string) (vfs.File, error) { return o.open(name, os.O_RDONLY) }

func (o FS) OpenReadWrite(name string) (vfs.File, error) {
	return o.open(name, os.O_RDWR|os.O_APPEND)
}

func (o FS) OpenDir(name string) (vfs.File, error) { return o.open(name, os.O_RDONLY) }

func (o FS) open(name string, flag int) (vfs.File, error) {
	f, err := os.OpenFile(o.path(name), flag, 0o644)
	if err != nil {
		return nil, wrap(err)
	}
	return &file{f: f}, nil
}

func (o FS) Remove(name string) error { return wrap(os.Remove(o.path(name))) }

func (o FS) Rename(oldname, newname string) error {
	return wrap(os.Rename(o.path(oldname), o.path(newname)))
}

func (o FS) MkdirAll(dir string) error { return os.MkdirAll(o.path(dir), 0o755) }

func (o FS) List(dir string) ([]string, error) {
	ents, err := os.ReadDir(o.path(dir))
	if err != nil {
		return nil, wrap(err)
	}
	out := make([]string, len(ents))
	for i, e := range ents {
		out[i] = e.Name()
	}
	sort.Strings(out)
	return out, nil
}

func (o FS) Stat(name string) (int64, error) {
	st, err := os.Stat(o.path(name))
	if err != nil {
		return 0, wrap(err)
	}
	return st.Size(), nil
}

func wrap(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return vfs.ErrNotExist
	}
	return err
}

// file keeps the first Sync error: after a failed fsync the kernel may have
// dropped the dirty pages, so a later success would be a lie (fsyncgate).
type file struct {
	f       *os.File
	syncErr error
}

func (f *file) ReadAt(p []byte, off int64) (int, error) { return f.f.ReadAt(p, off) }
func (f *file) Write(p []byte) (int, error)             { return f.f.Write(p) }
func (f *file) Truncate(size int64) error               { return f.f.Truncate(size) }
func (f *file) Close() error                            { return f.f.Close() }

func (f *file) Sync() error {
	if f.syncErr != nil {
		return f.syncErr
	}
	if err := f.f.Sync(); err != nil {
		f.syncErr = err
		return err
	}
	return nil
}
