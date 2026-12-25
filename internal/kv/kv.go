// Package kv is the state machine: a map of keys to values, and the sessions
// that keep a retried write from being applied twice.
//
// Every node applies the same commands in the same order and must end up with
// the same state, so nothing here may depend on time, chance or map order.
package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/MohamedElGourany/quorum/internal/fault"
	"github.com/MohamedElGourany/quorum/internal/wire"
)

// Op is what a command does.
type Op uint8

const (
	OpPut Op = iota + 1
	OpDelete
	OpCAS
	// OpRegister opens a session.
	OpRegister
	// OpGet never gets into the log. It is here for client histories.
	OpGet
)

func (o Op) String() string {
	if o < OpPut || o > OpGet {
		return "unknown"
	}
	return [...]string{"put", "delete", "cas", "register", "get"}[o-1]
}

// Command is one change to the store.
type Command struct {
	Op  Op
	Key string
	// Value is what OpPut and OpCAS write.
	Value string
	// OpCAS writes only if the key holds Expect, or, with ExpectAbsent, nothing.
	Expect       string
	ExpectAbsent bool
	// Session and Seq identify a write across retries. A client gives each new
	// write the next number and repeats the number when it tries again. Without
	// a session, a write that is sent twice may be applied twice.
	Session, Seq uint64
}

// Code says how a command ended.
type Code uint8

const (
	OK Code = iota
	// Mismatch means OpCAS found something else.
	Mismatch
	// SessionExpired means the session is unknown. An earlier attempt at the
	// same write may have been applied before the session was dropped.
	SessionExpired
	// StaleSeq means the session has already moved on to a later write.
	StaleSeq
	// Invalid means the command could not be decoded.
	Invalid
)

func (c Code) String() string {
	return [...]string{"ok", "mismatch", "session expired", "stale sequence number", "invalid command"}[c]
}

// Result is what a command or a read returns.
type Result struct {
	Code Code
	// Found and Value are what a read or a failed OpCAS saw. For OpDelete, Found
	// says whether there was something to delete.
	Found bool
	Value string
	// Session is the id of the session that OpRegister opened.
	Session uint64
}

// DefaultMaxSessions is how many sessions a store remembers. The one that has
// been idle for longest, counted in log entries, is dropped for a new one.
const DefaultMaxSessions = 4096

type session struct {
	seq    uint64
	result Result
	active uint64 // index of its last command
}

// Store is the state machine. It is not safe for concurrent use.
type Store struct {
	// maxSessions decides who is dropped, so it must be equal on all nodes.
	maxSessions int
	bug         fault.Bug
	data        map[string]string
	sessions    map[uint64]*session
}

// New returns an empty store.
func New(maxSessions int, bug fault.Bug) *Store {
	return &Store{
		maxSessions: maxSessions, bug: bug,
		data: map[string]string{}, sessions: map[uint64]*session{},
	}
}

// Len returns the number of keys.
func (s *Store) Len() int { return len(s.data) }

// Get reads a key.
func (s *Store) Get(key string) Result {
	v, ok := s.data[key]
	return Result{Found: ok, Value: v}
}

// Apply executes the encoded command at the given log index.
func (s *Store) Apply(index uint64, encoded []byte) Result {
	c, err := DecodeCommand(encoded)
	if err != nil {
		return Result{Code: Invalid}
	}
	if c.Op == OpRegister {
		return s.register(index)
	}
	if c.Session == 0 {
		return s.execute(c)
	}
	open, ok := s.sessions[c.Session]
	if !ok {
		return Result{Code: SessionExpired}
	}
	open.active = index
	if s.bug != fault.NoDedup {
		if c.Seq == open.seq {
			return open.result
		}
		if c.Seq < open.seq {
			return Result{Code: StaleSeq}
		}
	}
	open.seq, open.result = c.Seq, s.execute(c)
	return open.result
}

func (s *Store) execute(c Command) Result {
	old, found := s.data[c.Key]
	switch c.Op {
	case OpDelete:
		delete(s.data, c.Key)
		return Result{Found: found}
	case OpCAS:
		if found == c.ExpectAbsent || found && old != c.Expect {
			return Result{Code: Mismatch, Found: found, Value: old}
		}
	}
	s.data[c.Key] = c.Value
	return Result{}
}

func (s *Store) register(index uint64) Result {
	if len(s.sessions) >= s.maxSessions {
		var idle uint64
		for id, open := range s.sessions { // active is unique, so the order does not matter
			if idle == 0 || open.active < s.sessions[idle].active {
				idle = id
			}
		}
		delete(s.sessions, idle)
	}
	// The log index is unique, and all nodes agree on it.
	s.sessions[index] = &session{active: index}
	return Result{Session: index}
}

// Encode returns the bytes that go into the log.
func (c Command) Encode() []byte {
	b := make([]byte, 0, 24+len(c.Key)+len(c.Value)+len(c.Expect))
	b = append(b, byte(c.Op))
	b = binary.AppendUvarint(b, c.Session)
	b = binary.AppendUvarint(b, c.Seq)
	b = wire.AppendBytes(b, c.Key)
	b = wire.AppendBytes(b, c.Value)
	b = wire.AppendBytes(b, c.Expect)
	return wire.AppendBool(b, c.ExpectAbsent)
}

// DecodeCommand reads what Encode wrote.
func DecodeCommand(b []byte) (Command, error) {
	r := wire.NewReader(b)
	c := Command{Op: Op(r.Byte()), Session: r.Uvarint(), Seq: r.Uvarint()}
	c.Key, c.Value, c.Expect = string(r.Bytes()), string(r.Bytes()), string(r.Bytes())
	c.ExpectAbsent = r.Bool()
	if err := r.Close(); err != nil {
		return Command{}, err
	}
	if c.Op < OpPut || c.Op > OpRegister {
		return Command{}, fmt.Errorf("a command cannot be %v", c.Op)
	}
	if c.Session != 0 && c.Seq == 0 {
		return Command{}, errors.New("sequence numbers start at 1")
	}
	return c, nil
}

// Snapshot encodes the whole state. Equal states give equal bytes.
func (s *Store) Snapshot() []byte {
	b := binary.AppendUvarint(nil, uint64(len(s.data)))
	for _, key := range slices.Sorted(maps.Keys(s.data)) {
		b = wire.AppendBytes(b, key)
		b = wire.AppendBytes(b, s.data[key])
	}
	if s.bug == fault.SnapshotWithoutSessions {
		return binary.AppendUvarint(b, 0)
	}
	b = binary.AppendUvarint(b, uint64(len(s.sessions)))
	for _, id := range slices.Sorted(maps.Keys(s.sessions)) {
		open := s.sessions[id]
		b = binary.AppendUvarint(b, id)
		b = binary.AppendUvarint(b, open.seq)
		b = binary.AppendUvarint(b, open.active)
		b = append(b, byte(open.result.Code))
		b = wire.AppendBool(b, open.result.Found)
		b = wire.AppendBytes(b, open.result.Value)
	}
	return b
}

// Restore replaces the state with one from Snapshot.
func (s *Store) Restore(snapshot []byte) error {
	data, sessions := map[string]string{}, map[uint64]*session{}
	r := wire.NewReader(snapshot)
	for range r.Count() {
		key := string(r.Bytes())
		data[key] = string(r.Bytes())
	}
	for range r.Count() {
		id := r.Uvarint()
		sessions[id] = &session{seq: r.Uvarint(), active: r.Uvarint(), result: Result{
			Code: Code(r.Byte()), Found: r.Bool(), Value: string(r.Bytes()),
		}}
	}
	if r.Close() != nil {
		return errors.New("kv: the snapshot cannot be read")
	}
	s.data, s.sessions = data, sessions
	return nil
}
