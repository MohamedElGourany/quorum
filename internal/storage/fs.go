package storage

import (
	"io"
	"os"
	"path/filepath"
)

// FS is the part of a file system the store needs: one flat folder. The
// simulator has its own, which forgets whatever was not flushed.
type FS interface {
	// List returns the names of all files, in any order.
	List() ([]string, error)
	ReadFile(name string) ([]byte, error)
	// Create opens an empty file for writing, replacing one that exists.
	Create(name string) (File, error)
	OpenAppend(name string) (File, error)
	Rename(from, to string) error
	Remove(name string) error
	// SyncDir makes earlier creates, renames and removes survive a crash.
	SyncDir() error
}

// File is an open file. What was written survives a crash only after Sync.
type File interface {
	io.WriteCloser
	Sync() error
	Truncate(size int64) error
}

// DirFS is a folder on the real disk.
type DirFS struct {
	dir  string
	lock io.Closer
}

// OpenDir creates the folder if needed and locks it, so that two servers never
// write to the same data.
func OpenDir(dir string) (*DirFS, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	lock, err := lockFile(filepath.Join(dir, lockName))
	if err != nil {
		return nil, err
	}
	return &DirFS{dir: dir, lock: lock}, nil
}

// Close releases the lock.
func (d *DirFS) Close() error { return d.lock.Close() }

func (d *DirFS) path(name string) string { return filepath.Join(d.dir, name) }

func (d *DirFS) List() ([]string, error) {
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names, nil
}

func (d *DirFS) ReadFile(name string) ([]byte, error) { return os.ReadFile(d.path(name)) }

func (d *DirFS) Create(name string) (File, error) {
	return os.OpenFile(d.path(name), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
}

func (d *DirFS) OpenAppend(name string) (File, error) {
	return os.OpenFile(d.path(name), os.O_WRONLY|os.O_APPEND, 0)
}

func (d *DirFS) Rename(from, to string) error { return os.Rename(d.path(from), d.path(to)) }
func (d *DirFS) Remove(name string) error     { return os.Remove(d.path(name)) }

func (d *DirFS) SyncDir() error {
	f, err := os.Open(d.dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
