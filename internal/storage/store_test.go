package storage_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"github.com/MohamedElGourany/quorum/internal/crashfs"
	"github.com/MohamedElGourany/quorum/internal/fault"
	"github.com/MohamedElGourany/quorum/internal/storage"
	"github.com/MohamedElGourany/quorum/raft"
)

func newDisk(seed uint64) *crashfs.Disk { return crashfs.New(rand.New(rand.NewPCG(seed, 0))) }

func entry(index, term uint64, data string) raft.Entry {
	return raft.Entry{Index: index, Term: term, Kind: raft.EntryCommand, Data: []byte(data)}
}

func open(t *testing.T, fs storage.FS) (*storage.Store, raft.State) {
	t.Helper()
	s, state, err := storage.Open(fs, fault.None)
	if err != nil {
		t.Fatal(err)
	}
	return s, state
}

// step is one change to the store, with the state it should leave behind.
type step struct {
	do   func(*storage.Store) error
	want raft.State
}

func script() []step {
	hs := func(term uint64, vote raft.NodeID) *raft.HardState { return &raft.HardState{Term: term, Vote: vote} }
	snap4 := raft.Snapshot{Index: 4, Term: 2, Data: []byte("up to four")}
	snap9 := raft.Snapshot{Index: 9, Term: 5, Data: []byte("up to nine")}
	return []step{
		{func(*storage.Store) error { return nil }, raft.State{}},
		{func(s *storage.Store) error { return s.Save(hs(1, 2), nil) }, raft.State{HardState: *hs(1, 2)}},
		{func(s *storage.Store) error {
			return s.Save(nil, []raft.Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")})
		}, raft.State{HardState: *hs(1, 2), Entries: []raft.Entry{entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 1, "c")}}},
		// A new leader replaces entry 3.
		{func(s *storage.Store) error {
			return s.Save(hs(2, 0), []raft.Entry{entry(3, 2, "C"), entry(4, 2, "d"), entry(5, 2, "e")})
		}, raft.State{HardState: *hs(2, 0), Entries: []raft.Entry{
			entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "C"), entry(4, 2, "d"), entry(5, 2, "e"),
		}}},
		// The node takes a snapshot of its own and keeps the rest of its log.
		{func(s *storage.Store) error {
			return s.SaveSnapshot(snap4, *hs(2, 0), []raft.Entry{entry(5, 2, "e")})
		}, raft.State{HardState: *hs(2, 0), Snapshot: snap4, Entries: []raft.Entry{entry(5, 2, "e")}}},
		{func(s *storage.Store) error { return s.Save(nil, []raft.Entry{entry(6, 2, "f")}) },
			raft.State{HardState: *hs(2, 0), Snapshot: snap4, Entries: []raft.Entry{entry(5, 2, "e"), entry(6, 2, "f")}}},
		// A leader sends a snapshot that goes past everything here.
		{func(s *storage.Store) error { return s.SaveSnapshot(snap9, *hs(6, 0), nil) },
			raft.State{HardState: *hs(6, 0), Snapshot: snap9}},
		{func(s *storage.Store) error { return s.Save(hs(6, 1), []raft.Entry{entry(10, 6, "j")}) },
			raft.State{HardState: *hs(6, 1), Snapshot: snap9, Entries: []raft.Entry{entry(10, 6, "j")}}},
	}
}

// leaderSnapshot is the step of script in which a leader's snapshot arrives.
const leaderSnapshot = 6

func same(a, b raft.State) bool {
	if len(a.Entries) == 0 && len(b.Entries) == 0 {
		a.Entries, b.Entries = nil, nil
	}
	return reflect.DeepEqual(a, b)
}

func TestStateSurvivesRestartAfterEveryStep(t *testing.T) {
	steps := script()
	for n := range steps {
		disk := newDisk(1)
		s, _ := open(t, disk)
		for _, step := range steps[:n+1] {
			if err := step.do(s); err != nil {
				t.Fatal(err)
			}
		}
		disk.Crash()
		if _, got := open(t, disk); !same(got, steps[n].want) {
			t.Errorf("after step %d:\n got %+v\nwant %+v", n, got, steps[n].want)
		}
	}
}

// The power fails at every possible point, several times each, because what
// survives is random. The store must come back with the last confirmed state or
// with the one being written, and must still work afterwards.
func TestPowerFailureAtEveryPoint(t *testing.T) {
	steps := script()
	crashes, midSnapshot := 0, 0
	for failAt := 1; ; failAt++ {
		finished := false
		for seed := range uint64(200) {
			disk := newDisk(seed)
			disk.FailAfter(failAt)
			at := 0 // the step that was interrupted
			if s, _, err := storage.Open(disk, fault.None); err == nil {
				for at < len(steps) && steps[at].do(s) == nil {
					at++
				}
			}
			if at == len(steps) {
				finished = true
				break
			}
			crashes++
			disk.Crash()

			s, got := open(t, disk)
			before := raft.State{}
			if at > 0 {
				before = steps[at-1].want
			}
			switch {
			case same(got, before), same(got, steps[at].want):
			case at == leaderSnapshot && same(got, raft.State{
				HardState: raft.HardState{Term: 5}, Snapshot: steps[at].want.Snapshot,
			}):
				// The snapshot is there, but not yet the term that came with it.
				midSnapshot++
			default:
				t.Fatalf("crash in step %d (change %d, seed %d):\n got %+v\nwant %+v\n  or %+v",
					at, failAt, seed, got, before, steps[at].want)
			}

			next := got.Snapshot.Index + uint64(len(got.Entries)) + 1
			if err := s.Save(nil, []raft.Entry{entry(next, 9, "more")}); err != nil {
				t.Fatal(err)
			}
			disk.Crash()
			if _, again := open(t, disk); len(again.Entries) != len(got.Entries)+1 {
				t.Fatalf("an entry written after recovery is gone: %+v", again)
			}
		}
		if finished {
			break
		}
	}
	if crashes < 5000 || midSnapshot == 0 {
		t.Errorf("only %d crashes, %d between a snapshot and its log", crashes, midSnapshot)
	}
}

func TestDamageInsideTheLogIsNotATornWrite(t *testing.T) {
	fs, err := storage.OpenDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	s, _ := open(t, fs)
	for i := range uint64(5) {
		if err := s.Save(nil, []raft.Entry{entry(i+1, 0, strings.Repeat("x", 20))}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	const name = "log-0000000000000001"
	good, err := fs.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	write := func(b []byte) {
		f, err := fs.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.Write(b); err != nil {
			t.Fatal(err)
		}
	}
	last := bytes.LastIndex(good, []byte("QLOG"))
	for i := range good {
		bad := bytes.Clone(good)
		bad[i] ^= 0x40
		write(bad)
		s, state, err := storage.Open(fs, fault.None)
		if i < last {
			if err == nil {
				t.Fatalf("byte %d is damaged, and %d entries were recovered without a word", i, len(state.Entries))
			}
			continue
		}
		// The last frame cannot be told apart from one that was being written.
		if err != nil || len(state.Entries) != 4 {
			t.Fatalf("byte %d in the last frame: %d entries, %v", i, len(state.Entries), err)
		}
		s.Close()
	}
	for cut := last; cut < len(good); cut++ {
		write(good[:cut])
		s, state := open(t, fs)
		if len(state.Entries) != 4 {
			t.Fatalf("cut at %d: %d entries", cut, len(state.Entries))
		}
		s.Close()
	}
}

// A value may hold a copy of the log itself. If the frame around it is torn, the
// frames inside it must not count as valid data behind the damage.
func TestValueThatLooksLikeALog(t *testing.T) {
	for seed := range uint64(100) {
		disk := newDisk(seed)
		s, _ := open(t, disk)
		if err := s.Save(nil, []raft.Entry{entry(1, 0, "x")}); err != nil {
			t.Fatal(err)
		}
		file, err := disk.ReadFile("log-0000000000000001")
		if err != nil {
			t.Fatal(err)
		}
		disk.FailAfter(2) // the write goes through, the flush does not
		if err := s.Save(nil, []raft.Entry{entry(2, 0, string(file)+strings.Repeat("z", 100))}); err == nil {
			t.Fatal("the write was confirmed although the flush failed")
		}
		disk.Crash()
		if _, state := open(t, disk); len(state.Entries) < 1 {
			t.Errorf("seed %d: entry 1 is gone", seed)
		}
	}
}

func TestStoreStopsAfterAFailedWrite(t *testing.T) {
	disk := newDisk(4)
	s, _ := open(t, disk)
	disk.FailAfter(2)
	if err := s.Save(&raft.HardState{Term: 1}, nil); err == nil {
		t.Fatal("a failed flush was reported as success")
	}
	disk.Crash() // even with a working disk
	if err := s.Save(&raft.HardState{Term: 2}, nil); err == nil {
		t.Error("the store went on after a failed flush")
	}
}

func TestDamagedSnapshotIsRefused(t *testing.T) {
	disk := newDisk(5)
	s, _ := open(t, disk)
	if err := s.SaveSnapshot(raft.Snapshot{Index: 3, Term: 1, Data: []byte("data")}, raft.HardState{Term: 1}, nil); err != nil {
		t.Fatal(err)
	}
	f, err := disk.Create("snapshot-0000000000000003")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("QSNP and then nothing that fits")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := storage.Open(disk, fault.None); err == nil {
		t.Error("opened with a damaged snapshot")
	}
}

func TestOldFilesAreRemoved(t *testing.T) {
	dir := t.TempDir()
	fs, err := storage.OpenDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := open(t, fs)
	for i := range uint64(4) {
		if err := s.SaveSnapshot(raft.Snapshot{Index: i + 1, Term: 1, Data: []byte("s")}, raft.HardState{Term: 1}, nil); err != nil {
			t.Fatal(err)
		}
	}
	names, err := fs.List()
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(names); got != "[lock log-0000000000000005 snapshot-0000000000000004]" {
		t.Errorf("files = %s", got)
	}
	if _, err := storage.OpenDir(dir); err == nil {
		t.Error("two processes may use the same folder")
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := storage.OpenDir(dir)
	if err != nil {
		t.Fatalf("the lock outlived its owner: %v", err)
	}
	again.Close()
}
