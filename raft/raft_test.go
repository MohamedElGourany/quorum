package raft

import (
	"errors"
	"fmt"
	"testing"
)

func TestReplicatesInOrder(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	c.propose(1, "a", "b")
	c.propose(1, "c")
	c.tick(2, 1) // the next heartbeat carries the commit index
	for _, id := range c.ids {
		c.wantValues(id, "a", "b", "c")
	}
	if _, _, err := c.nodes[2].Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Errorf("a follower took a command: %v", err)
	}
	if got := c.nodes[3].Status().Leader; got != 1 {
		t.Errorf("n3 thinks %v leads", got)
	}
}

func TestSingleNodeNeedsNobody(t *testing.T) {
	c := newCluster(t, 1, nil)
	c.elect(1)
	c.propose(1, "a")
	c.wantValues(1, "a")
	if err := c.nodes[1].ReadIndex(5); err != nil {
		t.Fatal(err)
	}
	c.settle()
	if len(c.reads[1]) != 1 || c.reads[1][0].ID != 5 {
		t.Errorf("reads = %v", c.reads[1])
	}
}

func TestMinorityCannotCommit(t *testing.T) {
	c := newCluster(t, 5, nil)
	c.elect(1)
	c.blocked = cutOff(1, 2)
	c.propose(1, "lost")
	c.wantValues(1)
	c.elect(3)
	c.propose(3, "kept")
	c.blocked = nil
	c.tick(4, 1, 3)
	for _, id := range c.ids {
		c.wantValues(id, "kept")
	}
}

func TestReturningNodeDoesNotDisturbTheLeader(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	term := c.nodes[1].Status().Term
	c.blocked = cutOff(3)
	c.tick(200, 1, 2, 3)
	if got := c.nodes[3].Status(); got.Term != term || got.Role != PreCandidate {
		t.Errorf("the lonely node is %v in term %d, want pre-candidate in %d", got.Role, got.Term, term)
	}
	c.blocked = nil
	c.tick(30, 1, 2, 3)
	if got := c.nodes[1].Status(); got.Role != Leader || got.Term != term {
		t.Errorf("n1 is %v in term %d, want leader in %d", got.Role, got.Term, term)
	}
}

func TestLeaderThatHearsNobodySteps(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	// Its heartbeats still arrive, so the others stay loyal until it gives up.
	c.blocked = func(m Message) bool { return m.To == 1 }
	c.tick(80, 1, 2, 3)
	if c.nodes[1].Status().Role == Leader && c.nodes[1].Status().Term == 1 {
		t.Error("n1 still leads although it hears nobody")
	}
	if c.nodes[2].Status().Role != Leader && c.nodes[3].Status().Role != Leader {
		t.Error("nobody took over")
	}
}

func TestVoteSurvivesRestart(t *testing.T) {
	c := newCluster(t, 3, nil)
	vote := Message{Type: MsgVote, From: 2, To: 1, Term: 5}
	c.nodes[1].Step(vote)
	c.collect()
	n := c.start(1)
	vote.From = 3
	n.Step(vote)
	if m := n.Output().Messages[0]; !m.Reject {
		t.Error("voted twice in term 5")
	}
}

func TestVotesOnlyForCompleteLogs(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	c.propose(1, "a")
	last := c.nodes[2].log.last()
	for _, tc := range []struct {
		index, term uint64
		want        bool
	}{
		{last.Index, last.Term, true},
		{last.Index - 1, last.Term, false},
		{last.Index + 5, last.Term - 1, false},
		{1, last.Term + 1, true},
	} {
		n := c.start(2)
		n.Step(Message{Type: MsgVote, From: 3, To: 2, Term: 9, LogIndex: tc.index, LogTerm: tc.term})
		if m := n.Output().Messages[0]; m.Reject == tc.want {
			t.Errorf("candidate at %d@%d against %d@%d: granted = %v", tc.index, tc.term, last.Index, last.Term, !m.Reject)
		}
	}
}

// Figure 8 of the Raft paper: an entry of term 2 sits on a majority, but its
// leader has moved on to term 4. Until an entry of term 4 is on a majority as
// well, the old one can still be replaced and must not count as committed.
func TestOldEntriesAreNotCommittedByCounting(t *testing.T) {
	c := newCluster(t, 3, nil)
	old := Entry{Term: 2, Index: 1, Kind: EntryCommand, Data: []byte("old")}
	c.disks[1] = &State{HardState: HardState{Term: 3}, Entries: []Entry{old}}
	n := c.start(1)
	n.campaign(Candidate)
	n.Step(Message{Type: MsgVoteReply, From: 2, To: 1, Term: 4})
	n.Output()
	n.Step(Message{Type: MsgAppendReply, From: 2, To: 1, Term: 4, Match: 1})
	if got := n.Status().Commit; got != 0 {
		t.Fatalf("commit = %d after counting copies of an old entry", got)
	}
	n.Step(Message{Type: MsgAppendReply, From: 2, To: 1, Term: 4, Match: 2})
	if got := n.Status().Commit; got != 2 {
		t.Errorf("commit = %d, want 2 once the entry of this term is on a majority", got)
	}
}

// follower returns n1 following n2 in term 3, with entries of term 1 and 2.
func follower(t *testing.T) *Raft {
	c := newCluster(t, 3, nil)
	disk := &State{HardState: HardState{Term: 2}}
	for i := range uint64(6) {
		disk.Entries = append(disk.Entries, Entry{Term: 1 + i/3, Index: i + 1, Kind: EntryCommand})
	}
	c.disks[1] = disk
	return c.start(1)
}

func TestFollowerHandlesAppends(t *testing.T) {
	e := func(index, term uint64) Entry { return Entry{Term: term, Index: index, Kind: EntryCommand} }
	for _, tc := range []struct {
		name                  string
		prevIndex, prevTerm   uint64
		entries               []Entry
		commit                uint64
		reject                bool
		last, committed       uint64
		conflictT, conflictIx uint64
	}{
		{name: "heartbeat", prevIndex: 6, prevTerm: 2, commit: 6, last: 6, committed: 6},
		{name: "commit stops at what the message confirms", prevIndex: 2, prevTerm: 1, commit: 6, last: 6, committed: 2},
		{name: "old message keeps later entries", prevIndex: 0, entries: []Entry{e(1, 1), e(2, 1)}, last: 6},
		{name: "extends", prevIndex: 6, prevTerm: 2, entries: []Entry{e(7, 3)}, last: 7},
		{name: "replaces a conflicting tail", prevIndex: 3, prevTerm: 1, entries: []Entry{e(4, 3)}, last: 4},
		{name: "gap", prevIndex: 9, prevTerm: 3, reject: true, last: 6, conflictIx: 7},
		{name: "wrong term skips the whole term", prevIndex: 6, prevTerm: 3, reject: true, last: 6, conflictT: 2, conflictIx: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := follower(t)
			n.Step(Message{
				Type: MsgAppend, From: 2, To: 1, Term: 3, Commit: tc.commit,
				LogIndex: tc.prevIndex, LogTerm: tc.prevTerm, Entries: tc.entries,
			})
			m := n.Output().Messages[0]
			if m.Reject != tc.reject || m.ConflictTerm != tc.conflictT || m.ConflictIndex != tc.conflictIx {
				t.Errorf("reply = %+v", m)
			}
			if want := tc.prevIndex + uint64(len(tc.entries)); !tc.reject && m.Match != want {
				t.Errorf("match = %d, want %d", m.Match, want)
			}
			if s := n.Status(); s.LastIndex != tc.last || s.Commit != tc.committed {
				t.Errorf("last = %d, commit = %d, want %d and %d", s.LastIndex, s.Commit, tc.last, tc.committed)
			}
		})
	}
}

func TestBackupSkipsWholeTerms(t *testing.T) {
	c := newCluster(t, 3, nil)
	// n1 and n2 agree on 10 entries. After that n1 has 200 of term 5 and n2 has
	// 300 that were never committed, from terms 2, 3 and 4.
	shared := make([]Entry, 0, 310)
	for i := range uint64(10) {
		shared = append(shared, Entry{Term: 1, Index: i + 1, Kind: EntryCommand})
	}
	ours, theirs := shared[:10:10], shared[:10:10]
	for i := range uint64(200) {
		ours = append(ours, Entry{Term: 5, Index: 11 + i, Kind: EntryCommand})
	}
	for i := range uint64(300) {
		theirs = append(theirs, Entry{Term: 2 + i/100, Index: 11 + i, Kind: EntryCommand})
	}
	c.disks[1] = &State{HardState: HardState{Term: 5}, Entries: ours}
	c.disks[2] = &State{HardState: HardState{Term: 5}, Entries: theirs}
	c.start(1)
	c.start(2)
	c.blocked = cutOff(3)
	c.elect(1)
	c.tick(2, 1)
	if a, b := c.nodes[1].Status(), c.nodes[2].Status(); a.LastIndex != b.LastIndex || a.Commit != b.Commit {
		t.Fatalf("n2 did not catch up: %+v against %+v", b, a)
	}
	if c.rejected > 3 {
		t.Errorf("%d refused appends for 3 conflicting terms", c.rejected)
	}
}

func TestLostAppendsAreSentAgain(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.MaxEntries = 2 })
	c.elect(1)
	drop := true
	c.blocked = func(m Message) bool { return drop && len(m.Entries) > 0 }
	c.propose(1, "a", "b", "c", "d", "e")
	drop = false
	c.tick(6, 1)
	for _, id := range c.ids {
		c.wantValues(id, "a", "b", "c", "d", "e")
	}
}

func TestMessageLimits(t *testing.T) {
	c := newCluster(t, 2, func(cfg *Config) { cfg.MaxEntries, cfg.MaxBytes, cfg.MaxInflight = 3, 10, 4 })
	n := c.elect(1)
	for range 8 {
		if _, _, err := n.Propose([]byte("four")); err != nil {
			t.Fatal(err)
		}
	}
	base := n.peers[0].match
	for sent := 0; ; {
		out := n.Output()
		if len(out.Messages) == 0 {
			break
		}
		for _, m := range out.Messages {
			if len(m.Entries) > 2 {
				t.Errorf("%d entries of 4 bytes in one message, the limit is 10 bytes", len(m.Entries))
			}
			if sent += len(m.Entries); sent > 4 {
				t.Errorf("%d entries sent without an answer", sent)
			}
		}
		n.broadcast = true
		if sent == 4 {
			break
		}
	}
	if got := n.peers[0].next; got != base+5 {
		t.Errorf("next = %d, want %d", got, base+5)
	}
}

func TestReadNeedsAMajority(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	c.propose(1, "a")
	c.blocked = cutOff(1)
	if err := c.nodes[1].ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	c.tick(3, 1)
	if len(c.reads[1]) != 0 {
		t.Fatal("a leader that is cut off answered a read")
	}
	// Someone else takes over and moves on. The old read must never finish.
	c.elect(2)
	c.propose(2, "b")
	c.blocked = nil
	c.tick(5, 1, 2)
	if len(c.reads[1]) != 0 {
		t.Error("the read finished after leadership was lost")
	}
}

func TestReadsBeforeARoundShareIt(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	c.propose(1, "a")
	before := c.sent[MsgAppend]
	for i := range uint64(50) {
		if err := c.nodes[1].ReadIndex(i); err != nil {
			t.Fatal(err)
		}
	}
	c.settle()
	if len(c.reads[1]) != 50 {
		t.Errorf("%d of 50 reads finished", len(c.reads[1]))
	}
	if got := c.sent[MsgAppend] - before; got != 2 {
		t.Errorf("50 reads took %d messages, want one to each follower", got)
	}
}

func TestReadIgnoresAnswersToEarlierRounds(t *testing.T) {
	c := newCluster(t, 3, nil)
	n := c.elect(1)
	c.settle()
	round := n.round
	if err := n.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	n.Output()
	n.Step(Message{Type: MsgAppendReply, From: 2, To: 1, Term: n.term, Round: round, Match: n.log.last().Index})
	if out := n.Output(); len(out.Reads) != 0 {
		t.Error("an answer sent before the read confirmed it")
	}
	n.Step(Message{Type: MsgAppendReply, From: 2, To: 1, Term: n.term, Round: round + 1, Match: n.log.last().Index})
	if out := n.Output(); len(out.Reads) != 1 {
		t.Error("the read did not finish")
	}
}

func TestNewLeaderReadsWaitForItsFirstEntry(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	c.propose(1, "a") // n2 has the entry, but does not know it is committed
	c.blocked = func(m Message) bool { return m.Type == MsgAppendReply && m.Match > 0 }
	n := c.elect(2)
	if err := n.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	c.settle()
	if len(c.reads[2]) != 0 {
		t.Fatalf("answered at commit %d, before knowing what is committed", n.Status().Commit)
	}
	c.blocked = nil
	c.tick(2, 2)
	if len(c.reads[2]) != 1 || c.reads[2][0].Index < 3 {
		t.Errorf("reads = %v, want one at the no-op of n2", c.reads[2])
	}
	c.wantValues(2, "a")
}

func TestTransferLeadership(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	c.blocked = cutOff(3)
	c.propose(1, "a", "b")
	c.blocked = nil
	if err := c.nodes[1].TransferLeadership(3); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.nodes[1].Propose([]byte("x")); !errors.Is(err, ErrTransferring) {
		t.Errorf("took a command while handing over: %v", err)
	}
	c.settle() // no clock runs: nobody has to time out
	if got := c.nodes[3].Status(); got.Role != Leader {
		t.Errorf("n3 is %v, want leader", got.Role)
	}
	c.tick(2, 3)
	c.wantValues(3, "a", "b")
}

func TestFailedTransferIsGivenUp(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	c.blocked = cutOff(3)
	if err := c.nodes[1].TransferLeadership(3); err != nil {
		t.Fatal(err)
	}
	c.tick(10, 1)
	c.propose(1, "a")
	c.wantValues(1, "a")
	if err := c.nodes[1].TransferLeadership(8); err == nil {
		t.Error("handed over to a stranger")
	}
}

func TestSnapshotBringsAFollowerBack(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	c.blocked = cutOff(3)
	for i := range 20 {
		c.propose(1, fmt.Sprint(i))
	}
	commit := c.nodes[1].Status().Commit
	c.nodes[1].Compact(commit, []byte("all twenty"), 5)
	c.blocked = nil
	c.tick(3, 1)
	if got := c.disks[3].Snapshot; got.Index != commit || string(got.Data) != "all twenty" {
		t.Fatalf("n3 has a snapshot at %d, want %d", got.Index, commit)
	}
	if c.sent[MsgSnapshot] != 1 {
		t.Errorf("%d snapshots sent, want 1", c.sent[MsgSnapshot])
	}
	c.propose(1, "next")
	c.tick(2, 1)
	c.wantValues(3, "next")
	c.start(3) // and it can start from what it stored
}

// The leader compacts its log while a follower is halfway through it. The next
// answer from that follower has to bring it a snapshot.
func TestCompactionOvertakesAFollower(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.MaxInflight = 2 })
	c.elect(1)
	c.blocked = func(m Message) bool { return m.From == 3 }
	c.propose(1, "a", "b", "c", "d", "e", "f")
	n := c.nodes[1]
	n.Compact(n.Status().Commit, nil, 0)
	n.Step(Message{Type: MsgAppendReply, From: 3, To: 1, Term: n.term, Match: 2})
	c.blocked = nil
	c.settle()
	if got := c.disks[3].Snapshot.Index; got != n.Status().Commit {
		t.Errorf("n3 has a snapshot at %d, want %d", got, n.Status().Commit)
	}
}

func TestLostSnapshotIsSentAgain(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	c.blocked = cutOff(3)
	c.propose(1, "a", "b")
	c.nodes[1].Compact(c.nodes[1].Status().Commit, nil, 0)
	lost := 0
	c.blocked = func(m Message) bool {
		if m.Type == MsgSnapshot && lost == 0 {
			lost++
			return true
		}
		return false
	}
	c.tick(30, 1)
	if got, want := c.nodes[3].Status().Commit, c.nodes[1].Status().Commit; got != want {
		t.Errorf("n3 is at %d, want %d", got, want)
	}
}

func TestFollowerSlightlyBehindNeedsNoSnapshot(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.elect(1)
	c.propose(1, "a")
	c.blocked = cutOff(3)
	c.propose(1, "b", "c")
	c.nodes[1].Compact(c.nodes[1].Status().Commit, nil, 10)
	c.blocked = nil
	c.tick(4, 1)
	c.wantValues(3, "a", "b", "c")
	if c.sent[MsgSnapshot] != 0 {
		t.Error("sent a snapshot although the entries were still there")
	}
}

func TestStepIgnoresStrangers(t *testing.T) {
	c := newCluster(t, 3, nil)
	n := c.nodes[1]
	n.Step(Message{Type: MsgVote, From: 9, To: 1, Term: 50})
	n.Step(Message{Type: MsgVote, From: 2, To: 3, Term: 50})
	if out := n.Output(); len(out.Messages) != 0 || n.Status().Term != 0 {
		t.Error("reacted to a message that was not from its cluster or not for it")
	}
}

func TestNewRefusesNonsense(t *testing.T) {
	good := Config{ID: 1, Peers: []NodeID{1, 2, 3}, ElectionTicks: 10, HeartbeatTicks: 2}
	for name, tc := range map[string]struct {
		change func(*Config)
		state  State
	}{
		"not a member":     {change: func(c *Config) { c.ID = 4 }},
		"duplicate peer":   {change: func(c *Config) { c.Peers = []NodeID{1, 1} }},
		"slow heartbeat":   {change: func(c *Config) { c.HeartbeatTicks = 10 }},
		"gap in the log":   {state: State{HardState: HardState{Term: 1}, Entries: []Entry{{Term: 1, Index: 2}}}},
		"entry from later": {state: State{HardState: HardState{Term: 1}, Entries: []Entry{{Term: 2, Index: 1}}}},
	} {
		cfg := good
		if tc.change != nil {
			tc.change(&cfg)
		}
		if _, err := New(cfg, tc.state); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
