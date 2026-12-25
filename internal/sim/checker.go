package sim

import (
	"bytes"
	"fmt"

	"github.com/MohamedElGourany/quorum/raft"
)

// checker compares what the nodes do with the promises of the Raft paper
// (figure 3). It sees the whole cluster at once, which no node can.
type checker struct {
	// leaders holds the leader of every term.
	leaders map[uint64]raft.NodeID
	// entries holds every entry that was ever in any log.
	entries map[position]logged
	// committed holds the entry at each index, starting with 1.
	committed []commit
}

type position struct{ index, term uint64 }

type logged struct {
	previous uint64 // term of the entry before it
	entry    raft.Entry
}

type commit struct {
	entry raft.Entry
	// term is the leader's term when the entry was committed, which can be later
	// than the entry's own.
	term uint64
}

func newChecker() *checker {
	return &checker{leaders: map[uint64]raft.NodeID{}, entries: map[position]logged{}}
}

func sameEntry(a, b raft.Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && a.Kind == b.Kind && bytes.Equal(a.Data, b.Data)
}

// output checks what a node has just written to its log and is about to apply.
func (c *checker) output(h *host, out raft.Output) *Violation {
	// Log matching: if two logs have an entry with the same index and term, they
	// are equal up to there. It is enough to see that such entries are equal and
	// follow entries of the same term, as this then holds for those as well.
	for _, e := range out.Entries {
		previous, _ := h.node.Term(e.Index - 1)
		at := position{e.Index, e.Term}
		old, seen := c.entries[at]
		if !seen {
			c.entries[at] = logged{previous, e}
		} else if old.previous != previous || !sameEntry(old.entry, e) {
			return violated("log matching", "%v has a different entry %d@%d than another node had", h.id, e.Index, e.Term)
		}
	}

	// State machine safety: no two nodes apply different entries at an index.
	if s := out.Snapshot; s != nil {
		if s.Index > uint64(len(c.committed)) || c.committed[s.Index-1].entry.Term != s.Term {
			return violated("state machine safety", "%v installs a snapshot of %d@%d, which was never committed", h.id, s.Index, s.Term)
		}
		h.applied = s.Index
	}
	term := h.node.Status().Term
	for _, e := range out.Committed {
		if e.Index != h.applied+1 {
			return violated("state machine safety", "%v applies entry %d after %d", h.id, e.Index, h.applied)
		}
		h.applied = e.Index
		if e.Index > uint64(len(c.committed)) {
			c.committed = append(c.committed, commit{e, term})
		} else if was := c.committed[e.Index-1].entry; !sameEntry(was, e) {
			return violated("state machine safety", "%v applies %d@%d, but another node applied %d@%d",
				h.id, e.Index, e.Term, was.Index, was.Term)
		}
	}
	return nil
}

// step runs after everything a node does.
func (c *checker) step(h *host) *Violation {
	s := h.node.Status()
	if s.Role != raft.Leader {
		return nil
	}
	// Election safety: a term has at most one leader.
	if leader, known := c.leaders[s.Term]; known {
		if leader != h.id {
			return violated("election safety", "%v and %v both lead term %d", leader, h.id, s.Term)
		}
		return nil
	}
	c.leaders[s.Term] = h.id
	// Leader completeness: whatever was committed in an earlier term is in the
	// log of every later leader.
	for index := s.SnapshotIndex + 1; index <= uint64(len(c.committed)); index++ {
		want := c.committed[index-1]
		if got, ok := h.node.Term(index); want.term < s.Term && (!ok || got != want.entry.Term) {
			return violated("leader completeness", "%v leads term %d without entry %d@%d, which was committed in term %d",
				h.id, s.Term, index, want.entry.Term, want.term)
		}
	}
	return nil
}

// Violation says which promise was broken, and how.
type Violation struct {
	Rule   string
	Detail string
	// At is the simulated time at which it shows, in nanoseconds.
	At int64
}

func violated(rule, format string, args ...any) *Violation {
	return &Violation{Rule: rule, Detail: fmt.Sprintf(format, args...)}
}
