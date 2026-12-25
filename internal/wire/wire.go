// Package wire holds the small binary encoding shared by messages, the log on
// disk and snapshots: unsigned varints and length-prefixed bytes.
package wire

import (
	"encoding/binary"
	"errors"
)

// ErrMalformed means the input is not something this package wrote.
var ErrMalformed = errors.New("malformed data")

// AppendBytes appends s with its length in front.
func AppendBytes[T string | []byte](b []byte, s T) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// AppendBool appends v as one byte.
func AppendBool(b []byte, v bool) []byte {
	if v {
		return append(b, 1)
	}
	return append(b, 0)
}

// Reader decodes values in the order they were appended. After the first
// failure every call returns a zero value, so callers check Err once at the end.
type Reader struct {
	rest   []byte
	failed bool
}

// NewReader reads from b. Byte slices it returns point into b.
func NewReader(b []byte) *Reader { return &Reader{rest: b} }

func (r *Reader) fail() {
	r.failed = true
	r.rest = nil
}

// Uvarint reads one unsigned varint.
func (r *Reader) Uvarint() uint64 {
	v, n := binary.Uvarint(r.rest)
	if n <= 0 {
		r.fail()
		return 0
	}
	r.rest = r.rest[n:]
	return v
}

// Byte reads one byte.
func (r *Reader) Byte() byte {
	if len(r.rest) == 0 {
		r.fail()
		return 0
	}
	v := r.rest[0]
	r.rest = r.rest[1:]
	return v
}

// Bool reads one byte that must be 0 or 1.
func (r *Reader) Bool() bool {
	v := r.Byte()
	if v > 1 {
		r.fail()
	}
	return v == 1
}

// Bytes reads a length-prefixed byte slice.
func (r *Reader) Bytes() []byte {
	n := r.Uvarint()
	if n > uint64(len(r.rest)) {
		r.fail()
		return nil
	}
	v := r.rest[:n:n]
	r.rest = r.rest[n:]
	return v
}

// Count reads the number of items that follow. Every item takes at least one
// byte, so a larger number is refused before anyone allocates memory for it.
func (r *Reader) Count() int {
	n := r.Uvarint()
	if n > uint64(len(r.rest)) {
		r.fail()
		return 0
	}
	return int(n)
}

// Err reports whether anything failed.
func (r *Reader) Err() error {
	if r.failed {
		return ErrMalformed
	}
	return nil
}

// Close is Err, and also fails if there is input left over.
func (r *Reader) Close() error {
	if len(r.rest) > 0 {
		r.fail()
	}
	return r.Err()
}
