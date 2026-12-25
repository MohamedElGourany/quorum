// Package storage keeps what Raft must not forget: the term, the vote, the log
// and the latest snapshot.
package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"
	"strings"

	"github.com/MohamedElGourany/quorum/internal/fault"
	"github.com/MohamedElGourany/quorum/raft"
)

// Files are named by kind and a number in fixed-width hex, so names sort in
// order. A log's number grows by one with every rewrite, a snapshot's is the
// index it covers. The highest number of each kind is the one that counts.
const (
	logPrefix      = "log-"
	snapshotPrefix = "snapshot-"
	tmpSuffix      = ".tmp"
)

func fileName(prefix string, n uint64) string { return fmt.Sprintf("%s%016x", prefix, n) }

// Store writes to disk. After any error it refuses to go on, because after a
// failed flush nobody knows what the disk holds. The way back is a restart,
// which reads what is really there.
type Store struct {
	fs   FS
	bug  fault.Bug
	seq  uint64 // number of the current log file
	log  File
	size int64
	buf  []byte
	err  error
}

// Open recovers the state from fs, or starts an empty one.
func Open(fs FS, bug fault.Bug) (*Store, raft.State, error) {
	s := &Store{fs: fs, bug: bug}
	state, err := s.recover()
	if err != nil {
		if s.log != nil {
			s.log.Close()
		}
		return nil, raft.State{}, fmt.Errorf("storage: %w", err)
	}
	return s, state, nil
}

func (s *Store) recover() (raft.State, error) {
	var state raft.State
	names, err := s.fs.List()
	if err != nil {
		return state, err
	}
	slices.Sort(names)
	logs, snapshots := withPrefix(names, logPrefix), withPrefix(names, snapshotPrefix)
	if len(logs) == 0 {
		if len(snapshots) > 0 {
			return state, errors.New("there is a snapshot but no log")
		}
		return state, s.rewriteLog(raft.HardState{}, nil)
	}

	if len(snapshots) > 0 {
		name := snapshots[len(snapshots)-1]
		file, err := s.fs.ReadFile(name)
		if err != nil {
			return state, err
		}
		if state.Snapshot, err = decodeSnapshot(file); err != nil {
			return state, fmt.Errorf("%s: %w", name, err)
		}
	}

	name := logs[len(logs)-1]
	if _, err := fmt.Sscanf(name, logPrefix+"%x", &s.seq); err != nil {
		return state, fmt.Errorf("%s: %w", name, err)
	}
	file, err := s.fs.ReadFile(name)
	if err != nil {
		return state, err
	}
	content, err := readLog(file)
	if err != nil {
		return state, fmt.Errorf("%s: %w", name, err)
	}
	state.HardState = content.hs
	if state.Entries, err = after(content.entries, state.Snapshot); err != nil {
		return state, fmt.Errorf("%s: %w", name, err)
	}

	if state.HardState.Term < state.Snapshot.Term {
		// The node stopped after storing a leader's snapshot and before storing the
		// term it learned with it. It has done nothing in that term yet.
		state.HardState = raft.HardState{Term: state.Snapshot.Term}
	}
	if len(content.entries) > 0 && content.entries[0].Index != state.Snapshot.Index+1 {
		// Finish what was interrupted. New entries would not connect to this log.
		if err := s.rewriteLog(state.HardState, state.Entries); err != nil {
			return state, err
		}
		if names, err = s.fs.List(); err != nil {
			return state, err
		}
		return state, s.removeOld(names)
	}

	if s.log, err = s.fs.OpenAppend(name); err != nil {
		return state, err
	}
	s.size = content.size
	if torn := int64(len(file)) - content.size; torn > 0 {
		if s.bug == fault.KeepTornTail {
			s.size = int64(len(file))
		} else if err := errors.Join(s.log.Truncate(content.size), s.log.Sync()); err != nil {
			return state, err
		}
	}
	return state, s.removeOld(names)
}

func withPrefix(names []string, prefix string) []string {
	var found []string
	for _, name := range names {
		if strings.HasPrefix(name, prefix) && !strings.HasSuffix(name, tmpSuffix) {
			found = append(found, name)
		}
	}
	return found
}

// after returns the entries that follow the snapshot. The log can be older than
// the snapshot if the node stopped between writing the two.
func after(entries []raft.Entry, snap raft.Snapshot) ([]raft.Entry, error) {
	if len(entries) == 0 || entries[0].Index == snap.Index+1 {
		return entries, nil
	}
	first := entries[0].Index
	if first > snap.Index {
		return nil, fmt.Errorf("entries between %d and %d are missing", snap.Index, first)
	}
	at := snap.Index - first
	if at >= uint64(len(entries)) || entries[at].Term != snap.Term {
		// The snapshot came from a leader whose log had moved on from ours.
		return nil, nil
	}
	return entries[at+1:], nil
}

// Save writes a new hard state, if any, and entries behind the existing ones or
// in place of them. When it returns nil, they are on disk.
func (s *Store) Save(hs *raft.HardState, entries []raft.Entry) error {
	if s.err != nil {
		return s.err
	}
	if hs == nil && len(entries) == 0 {
		return nil
	}
	s.buf = appendFrame(s.buf[:0], s.size, hs, entries)
	if err := s.write(s.log, s.buf); err != nil {
		s.err = fmt.Errorf("storage: writing the log: %w", err)
		return s.err
	}
	s.size += int64(len(s.buf))
	return nil
}

func (s *Store) write(f File, b []byte) error {
	if _, err := f.Write(b); err != nil {
		return err
	}
	if s.bug == fault.SkipFsync {
		return nil
	}
	return f.Sync()
}

// SaveSnapshot stores a snapshot and a new log that starts behind it. A crash
// at any point leaves either the old state or the new one: both files only get
// their real names once they are complete, and the snapshot goes first.
func (s *Store) SaveSnapshot(snap raft.Snapshot, hs raft.HardState, entries []raft.Entry) error {
	if s.err != nil {
		return s.err
	}
	s.err = s.saveSnapshot(snap, hs, entries)
	return s.err
}

func (s *Store) saveSnapshot(snap raft.Snapshot, hs raft.HardState, entries []raft.Entry) error {
	if err := s.replace(fileName(snapshotPrefix, snap.Index), encodeSnapshot(snap)); err != nil {
		return fmt.Errorf("storage: writing a snapshot: %w", err)
	}
	if err := s.rewriteLog(hs, entries); err != nil {
		return fmt.Errorf("storage: starting a new log: %w", err)
	}
	names, err := s.fs.List()
	if err != nil {
		return fmt.Errorf("storage: %w", err)
	}
	return s.removeOld(names)
}

// rewriteLog starts the next log file with the given content.
func (s *Store) rewriteLog(hs raft.HardState, entries []raft.Entry) error {
	first := appendFrame(nil, 0, &hs, entries)
	name := fileName(logPrefix, s.seq+1)
	if err := s.replace(name, first); err != nil {
		return err
	}
	log, err := s.fs.OpenAppend(name)
	if err != nil {
		return err
	}
	if s.log != nil {
		s.log.Close() // everything in it is flushed and no longer needed
	}
	s.seq++
	s.log, s.size = log, int64(len(first))
	return nil
}

// replace puts a complete file in place, or none.
func (s *Store) replace(name string, content []byte) error {
	f, err := s.fs.Create(name + tmpSuffix)
	if err != nil {
		return err
	}
	if s.bug == fault.RenameBeforeFsync {
		_, err = f.Write(content)
	} else {
		err = s.write(f, content)
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := s.fs.Rename(name+tmpSuffix, name); err != nil {
		return err
	}
	return s.fs.SyncDir()
}

// removeOld deletes unfinished files and all but the latest log and snapshot.
// If it is interrupted, the next Open does it again.
func (s *Store) removeOld(names []string) error {
	slices.Sort(names)
	for _, prefix := range []string{logPrefix, snapshotPrefix} {
		if found := withPrefix(names, prefix); len(found) > 0 {
			for _, name := range found[:len(found)-1] {
				if err := s.fs.Remove(name); err != nil {
					return fmt.Errorf("storage: %w", err)
				}
			}
		}
	}
	for _, name := range names {
		if strings.HasSuffix(name, tmpSuffix) {
			if err := s.fs.Remove(name); err != nil {
				return fmt.Errorf("storage: %w", err)
			}
		}
	}
	return nil
}

// Close closes the log file. Everything saved is on disk already.
func (s *Store) Close() error {
	if s.err == nil {
		s.err = errors.New("storage: closed")
	}
	return s.log.Close()
}

var snapshotMagic = []byte("QSNP")

// A snapshot file is a magic number, a checksum of the rest, index, term, data.
func encodeSnapshot(snap raft.Snapshot) []byte {
	b := make([]byte, 24, 24+len(snap.Data))
	copy(b, snapshotMagic)
	binary.LittleEndian.PutUint64(b[8:], snap.Index)
	binary.LittleEndian.PutUint64(b[16:], snap.Term)
	b = append(b, snap.Data...)
	binary.LittleEndian.PutUint32(b[4:], crc32.Checksum(b[8:], castagnoli))
	return b
}

func decodeSnapshot(b []byte) (raft.Snapshot, error) {
	if len(b) < 24 || !bytes.HasPrefix(b, snapshotMagic) ||
		crc32.Checksum(b[8:], castagnoli) != binary.LittleEndian.Uint32(b[4:]) {
		return raft.Snapshot{}, errors.New("the snapshot is damaged")
	}
	return raft.Snapshot{
		Index: binary.LittleEndian.Uint64(b[8:]),
		Term:  binary.LittleEndian.Uint64(b[16:]),
		Data:  b[24:],
	}, nil
}
