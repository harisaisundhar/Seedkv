// Package vfs is the filesystem seam. Storage code reaches the disk only
// through FS, so the simulator can swap in a disk that crashes, tears and lies.
// The shape follows Pebble's vfs package.
package vfs

import (
	"errors"
	"io"
	"path"

	"github.com/harisaisundhar/seedkv/internal/bugs"
)

// FS is a minimal filesystem. Names use forward slashes.
type FS interface {
	// Create opens name for writing, truncating it if it exists.
	Create(name string) (File, error)
	// Open opens name read-only.
	Open(name string) (File, error)
	// OpenReadWrite opens an existing file; writes append at its end.
	OpenReadWrite(name string) (File, error)
	// OpenDir opens a directory so it can be synced. The result is only Synced or Closed.
	OpenDir(name string) (File, error)
	Remove(name string) error
	// Rename replaces newname. The new directory entry is volatile until the
	// parent directory is synced.
	Rename(oldname, newname string) error
	MkdirAll(dir string) error
	// List returns the names in dir, sorted.
	List(dir string) ([]string, error)
	Stat(name string) (size int64, err error)
}

// File is an append-only file. Sync makes the data durable. After the first
// failed Sync every later Sync fails too; the caller must stop using the file.
type File interface {
	io.ReaderAt
	io.Writer
	Truncate(size int64) error
	Sync() error
	Close() error
}

// ErrNotExist is returned for a missing file or directory.
var ErrNotExist = errors.New("vfs: file does not exist")

// SyncDir makes the entries of dir durable.
func SyncDir(fs FS, dir string) error {
	if bugs.B13 {
		return nil
	}
	d, err := fs.OpenDir(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		d.Close()
		return err
	}
	return d.Close()
}

// DurableRename syncs tmp, renames it to dst, then syncs the parent directory,
// like Postgres durable_rename.
func DurableRename(fs FS, tmp, dst string) error {
	f, err := fs.OpenReadWrite(tmp)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fs.Rename(tmp, dst); err != nil {
		return err
	}
	return SyncDir(fs, path.Dir(dst))
}

// WriteFileDurable atomically replaces name with data: a reader after a crash
// sees either the old bytes or the new bytes, never a mix.
func WriteFileDurable(fs FS, name string, data []byte) error {
	tmp := name + ".tmp"
	f, err := fs.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return DurableRename(fs, tmp, name)
}

// ReadFile returns the whole file.
func ReadFile(fs FS, name string) ([]byte, error) {
	size, err := fs.Stat(name)
	if err != nil {
		return nil, err
	}
	f, err := fs.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b := make([]byte, size)
	if size == 0 {
		return b, nil
	}
	n, err := f.ReadAt(b, 0)
	if n == len(b) {
		return b, nil
	}
	if err == nil {
		err = io.ErrUnexpectedEOF
	}
	return b[:n], err
}
