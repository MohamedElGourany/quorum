// Package crashfs is a disk in memory that behaves badly in the ways real ones
// may. When the power goes, it loses what was not flushed: all of it, part of
// it, or part of it with holes. File names are flushed separately from file
// contents, as on Linux.
package crashfs

import (
	"errors"
	"io/fs"
	"maps"
	"math/rand/v2"
	"slices"

	"github.com/MohamedElGourany/quorum/internal/storage"
)

// ErrPower is returned by every operation from the moment the power fails.
var ErrPower = errors.New("crashfs: the power is out")

// Disk is a storage.FS. It is not safe for concurrent use.
type Disk struct {
	rng *rand.Rand
	// files is what the running program sees, durable what the names point to
	// after a crash, and pending the changes to names that are in between.
	files, durable map[string]*inode
	pending        []func(map[string]*inode)
	failIn         int
	dead           bool
}

type inode struct {
	data   []byte
	synced []byte
	// cut is set if the file got shorter since the last flush.
	cut bool
}

// New returns an empty disk. rng decides what survives a crash.
func New(rng *rand.Rand) *Disk {
	return &Disk{rng: rng, files: map[string]*inode{}, durable: map[string]*inode{}}
}

// FailAfter makes the power fail during the n-th change from now.
func (d *Disk) FailAfter(n int) { d.failIn = n }

// Crash cuts the power, if it is not out already, and turns it on again.
// Handles from before stop working.
func (d *Disk) Crash() {
	for _, change := range d.pending[:d.rng.IntN(len(d.pending)+1)] {
		change(d.durable)
	}
	old := d.durable
	d.files, d.durable = map[string]*inode{}, map[string]*inode{}
	for _, name := range slices.Sorted(maps.Keys(old)) {
		data := d.survivor(old[name])
		n := &inode{data: data, synced: slices.Clone(data)}
		d.files[name], d.durable[name] = n, n
	}
	d.pending, d.failIn, d.dead = nil, 0, false
}

func (d *Disk) survivor(n *inode) []byte {
	if n.cut {
		if d.rng.IntN(2) == 0 {
			return slices.Clone(n.synced)
		}
		return slices.Clone(n.data)
	}
	lost := len(n.data) - len(n.synced)
	if lost == 0 {
		return slices.Clone(n.data)
	}
	keep := 0
	switch d.rng.IntN(4) {
	case 0: // nothing made it
	case 1:
		keep = lost
	default:
		keep = d.rng.IntN(lost + 1)
	}
	data := slices.Clone(n.data[:len(n.synced)+keep])
	if keep > 0 && d.rng.IntN(3) == 0 {
		// The file got longer, but some of the content never arrived.
		from := len(n.synced) + d.rng.IntN(keep)
		clear(data[from:min(len(data), from+1+d.rng.IntN(64))])
	}
	return data
}

// change counts an operation and reports whether the power fails during it.
func (d *Disk) change() (fails bool, err error) {
	if d.dead {
		return false, ErrPower
	}
	if d.failIn > 0 {
		if d.failIn--; d.failIn == 0 {
			d.dead = true
			return true, ErrPower
		}
	}
	return false, nil
}

func (d *Disk) rename(change func(map[string]*inode)) error {
	fails, err := d.change()
	if err == nil || fails {
		change(d.files)
		d.pending = append(d.pending, change)
	}
	return err
}

func (d *Disk) List() ([]string, error) {
	if d.dead {
		return nil, ErrPower
	}
	return slices.Sorted(maps.Keys(d.files)), nil
}

func (d *Disk) ReadFile(name string) ([]byte, error) {
	if d.dead {
		return nil, ErrPower
	}
	n, ok := d.files[name]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return slices.Clone(n.data), nil
}

func (d *Disk) Create(name string) (storage.File, error) {
	n := &inode{}
	if err := d.rename(func(files map[string]*inode) { files[name] = n }); err != nil {
		return nil, err
	}
	return &file{d, n}, nil
}

func (d *Disk) OpenAppend(name string) (storage.File, error) {
	if d.dead {
		return nil, ErrPower
	}
	n, ok := d.files[name]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return &file{d, n}, nil
}

func (d *Disk) Rename(from, to string) error {
	if _, ok := d.files[from]; !ok && !d.dead {
		return fs.ErrNotExist
	}
	return d.rename(func(files map[string]*inode) {
		files[to] = files[from]
		delete(files, from)
	})
}

func (d *Disk) Remove(name string) error {
	if _, ok := d.files[name]; !ok && !d.dead {
		return fs.ErrNotExist
	}
	return d.rename(func(files map[string]*inode) { delete(files, name) })
}

func (d *Disk) SyncDir() error {
	if _, err := d.change(); err != nil {
		return err
	}
	for _, change := range d.pending {
		change(d.durable)
	}
	d.pending = nil
	return nil
}

type file struct {
	disk *Disk
	node *inode
}

func (f *file) Write(b []byte) (int, error) {
	fails, err := f.disk.change()
	if fails {
		b = b[:f.disk.rng.IntN(len(b)+1)]
	} else if err != nil {
		return 0, err
	}
	f.node.data = append(f.node.data, b...)
	return len(b), err
}

func (f *file) Truncate(size int64) error {
	if _, err := f.disk.change(); err != nil {
		return err
	}
	f.node.data = f.node.data[:size]
	f.node.cut = true
	return nil
}

func (f *file) Sync() error {
	if _, err := f.disk.change(); err != nil {
		return err
	}
	n := f.node
	if n.cut {
		n.synced, n.cut = slices.Clone(n.data), false
	} else {
		n.synced = append(n.synced, n.data[len(n.synced):]...)
	}
	return nil
}

func (f *file) Close() error { return nil }
