package raft

import "fmt"

// raftLog is the log in memory: a snapshot, and the entries behind it.
//
// It may still hold some entries that the snapshot covers. A leader keeps them
// so that a follower that is only a little behind does not need a snapshot.
type raftLog struct {
	snapshot Snapshot
	// entries[0] stands for the last entry that was dropped. Only its Index and
	// Term mean anything. The rest is contiguous.
	entries []Entry
	commit  uint64
	// handed and stable are the last indexes given to the caller to apply and
	// to write to disk.
	handed uint64
	stable uint64
}

func newLog(s State) (raftLog, error) {
	l := raftLog{
		snapshot: s.Snapshot,
		entries:  make([]Entry, 1, len(s.Entries)+1),
		commit:   s.Snapshot.Index,
		handed:   s.Snapshot.Index,
	}
	l.entries[0] = Entry{Index: s.Snapshot.Index, Term: s.Snapshot.Term}
	for _, e := range s.Entries {
		last := l.last()
		if e.Index != last.Index+1 || e.Term < last.Term || e.Term > s.HardState.Term {
			return l, fmt.Errorf("raft: stored entry %d@%d cannot follow %d@%d in term %d",
				e.Index, e.Term, last.Index, last.Term, s.HardState.Term)
		}
		l.entries = append(l.entries, e)
	}
	l.stable = l.last().Index
	return l, nil
}

func (l *raftLog) base() uint64 { return l.entries[0].Index }
func (l *raftLog) last() Entry  { return l.entries[len(l.entries)-1] }

// term returns the term of the entry at index, if the log still knows it.
func (l *raftLog) term(index uint64) (uint64, bool) {
	if index < l.base() || index > l.last().Index {
		return 0, false
	}
	return l.entries[index-l.base()].Term, true
}

// between returns the entries after lo, up to and including hi. The capacity is
// clipped, so nobody can write into the log through the result.
func (l *raftLog) between(lo, hi uint64) []Entry {
	from, to := lo+1-l.base(), hi+1-l.base()
	return l.entries[from:to:to]
}

// append adds entries at the end.
func (l *raftLog) append(entries ...Entry) { l.entries = append(l.entries, entries...) }

// truncate drops every entry from index on. The next append gets a new backing
// array, because messages still being sent may point into this one.
func (l *raftLog) truncate(index uint64) {
	if index <= l.commit {
		panic(fmt.Sprintf("raft: asked to drop committed entry %d, commit is %d", index, l.commit))
	}
	n := index - l.base()
	l.entries = l.entries[:n:n]
	l.stable = min(l.stable, index-1)
}

// firstOfTerm walks back from index to the first entry of the same term.
func (l *raftLog) firstOfTerm(index uint64) uint64 {
	term, _ := l.term(index)
	for index > l.base()+1 {
		if before, _ := l.term(index - 1); before != term {
			break
		}
		index--
	}
	return index
}

// lastOfTerm finds the last entry with the given term before the index before.
func (l *raftLog) lastOfTerm(term, before uint64) (uint64, bool) {
	for i := min(before-1, l.last().Index); i > l.base(); i-- {
		switch t, _ := l.term(i); {
		case t == term:
			return i, true
		case t < term:
			return 0, false
		}
	}
	return 0, false
}

// restore replaces everything with a snapshot from the leader.
func (l *raftLog) restore(s Snapshot) {
	l.snapshot = s
	l.entries = []Entry{{Index: s.Index, Term: s.Term}}
	l.commit, l.handed, l.stable = s.Index, s.Index, s.Index
}

// compact records a snapshot taken here and drops the entries it covers, except
// the last keep ones.
func (l *raftLog) compact(s Snapshot, keep uint64) {
	l.snapshot = s
	base := l.base()
	if s.Index > base+keep {
		base = s.Index - keep
	}
	l.entries = append([]Entry(nil), l.entries[base-l.base():]...)
	l.entries[0] = Entry{Index: base, Term: l.entries[0].Term}
}
