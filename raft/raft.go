// Package raft is the Raft consensus algorithm as a plain state machine.
//
// It has no goroutines, reads no clock and does no I/O. The caller feeds it
// messages, clock ticks and requests, then calls Output and does what it says.
// The same inputs in the same order always give the same outputs, which is what
// lets the simulator replay a failure exactly.
//
// The rules follow the extended Raft paper (Ongaro and Ousterhout, 2014) and,
// for pre-vote, read-only queries and leadership transfer, Ongaro's thesis.
package raft

import (
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/MohamedElGourany/quorum/internal/fault"
)

// Raft is one member of a cluster. It is not safe for concurrent use.
type Raft struct {
	cfg Config
	rng *rand.Rand

	role   Role
	term   uint64
	vote   NodeID
	leader NodeID
	log    raftLog

	// elapsed counts ticks since a leader was last heard, or, on a leader, since
	// it last checked that it still reaches a majority.
	elapsed int
	// timeout is the random election timeout currently in force.
	timeout int
	// votes holds who said yes in the current election.
	votes map[NodeID]bool

	// The rest is only used while leading.

	peers      []*peer // everyone but this node, in Config.Peers order
	termStart  uint64  // index of the no-op that opened this term
	heartbeat  int     // ticks since the last heartbeat
	broadcast  bool    // send to everyone at the next Output
	round      uint64  // number of the latest heartbeat round
	reads      []pendingRead
	transferee NodeID
	transfer   int // ticks since the transfer began

	messages []Message
	done     []Read
	saved    HardState
	restored *Snapshot
}

// peer is what a leader knows about a follower.
type peer struct {
	id NodeID
	// match is the last entry known to be on the follower's disk. next is the
	// one to send next. The leader moves next on without waiting for replies.
	match, next uint64
	// snapshot is the index of a snapshot on its way, or 0. Until it is
	// confirmed or waiting reaches zero, no entries are sent.
	snapshot uint64
	waiting  int
	// round is the last heartbeat round the follower answered.
	round uint64
	// active is set by any reply and cleared at each majority check.
	active bool
}

type pendingRead struct {
	id    uint64
	index uint64
	round uint64
}

// New starts a node from what it finds on disk. An empty State is a new node.
func New(cfg Config, s State) (*Raft, error) {
	if err := cfg.prepare(); err != nil {
		return nil, err
	}
	log, err := newLog(s)
	if err != nil {
		return nil, err
	}
	r := &Raft{
		cfg:   cfg,
		rng:   rand.New(rand.NewPCG(cfg.Seed, uint64(cfg.ID))),
		term:  s.HardState.Term,
		vote:  s.HardState.Vote,
		saved: s.HardState,
		log:   log,
	}
	r.resetTimeout()
	return r, nil
}

// Status reports the node's own view.
func (r *Raft) Status() Status {
	return Status{
		ID: r.cfg.ID, Role: r.role, Term: r.term, Vote: r.vote, Leader: r.leader,
		Commit: r.log.commit, LastIndex: r.log.last().Index, SnapshotIndex: r.log.snapshot.Index,
	}
}

// HardState returns what has to be on disk by the end of the current Output.
func (r *Raft) HardState() HardState {
	if r.cfg.Bug == fault.ForgetVote {
		return HardState{Term: r.term}
	}
	return HardState{Term: r.term, Vote: r.vote}
}

// EntriesAfter returns the entries behind index, which must not be older than
// the snapshot.
func (r *Raft) EntriesAfter(index uint64) []Entry {
	return r.log.between(index, r.log.last().Index)
}

// Term returns the term of the entry at index, if it is still in memory.
func (r *Raft) Term(index uint64) (uint64, bool) { return r.log.term(index) }

// Tick tells the node that one unit of time has passed.
func (r *Raft) Tick() {
	r.elapsed++
	if r.role == Leader {
		r.tickLeader()
	} else if r.elapsed >= r.timeout {
		r.campaign(PreCandidate)
	}
}

func (r *Raft) tickLeader() {
	for _, p := range r.peers {
		if p.snapshot != 0 {
			if p.waiting--; p.waiting <= 0 {
				p.snapshot = 0 // assume it was lost
			}
		}
	}
	if r.transferee != None {
		if r.transfer++; r.transfer >= r.cfg.ElectionTicks {
			r.transferee = None // the target did not take over, so carry on
		}
	}
	if r.elapsed >= r.cfg.ElectionTicks {
		// A leader that can send but not receive would keep its followers loyal
		// forever without getting anything done. It has to notice by itself.
		r.elapsed = 0
		active := 1
		for _, p := range r.peers {
			if p.active {
				active++
			}
			p.active = false
		}
		if active < r.quorum() {
			r.becomeFollower(r.term, None)
			return
		}
	}
	if r.heartbeat++; r.heartbeat >= r.cfg.HeartbeatTicks {
		r.broadcast = true
	}
}

// Propose adds a command to the log and returns its position. The command is
// decided once an entry with this index and term shows up in Output.Committed.
// If another term's entry shows up there instead, the command was lost.
func (r *Raft) Propose(data []byte) (index, term uint64, err error) {
	if r.role != Leader {
		return 0, 0, ErrNotLeader
	}
	if r.transferee != None {
		return 0, 0, ErrTransferring
	}
	index = r.appendOwn(EntryCommand, data)
	return index, r.term, nil
}

// ReadIndex asks for a read that sees every write finished before this call,
// without putting the read in the log. When it is safe, Output.Reads returns
// the id with the index the state machine must have reached.
//
// Two things have to be checked. The node must still be the leader now, which a
// majority confirms by answering a heartbeat sent after this call. And it must
// know everything that earlier leaders committed, which is true once an entry
// of its own term is committed. Requests are dropped if leadership is lost.
func (r *Raft) ReadIndex(id uint64) error {
	if r.role != Leader {
		return ErrNotLeader
	}
	index := max(r.log.commit, r.termStart)
	switch r.cfg.Bug {
	case fault.StaleLeaderRead:
		r.done = append(r.done, Read{ID: id, Index: r.log.commit})
		return nil
	case fault.ReadBeforeNoop:
		index = r.log.commit
	}
	r.reads = append(r.reads, pendingRead{id: id, index: index, round: r.round + 1})
	r.broadcast = true
	return nil
}

// TransferLeadership hands over to another node. It first brings that node up
// to date and takes no new commands meanwhile. If it does not work out within
// an election timeout, this node carries on as leader.
func (r *Raft) TransferLeadership(to NodeID) error {
	if r.role != Leader {
		return ErrNotLeader
	}
	if to == r.cfg.ID {
		return nil
	}
	p := r.peer(to)
	if p == nil {
		return fmt.Errorf("raft: %v is not a member", to)
	}
	r.transferee, r.transfer = to, 0
	r.broadcast = true
	r.finishTransfer(p)
	return nil
}

// finishTransfer tells the target to start its election once it has the whole
// log. Its election skips the pre-vote, as the others still have a leader.
func (r *Raft) finishTransfer(p *peer) {
	if p.id == r.transferee && p.match == r.log.last().Index {
		r.send(Message{Type: MsgTimeoutNow, To: p.id})
	}
}

// Compact drops the log up to index, which the caller has applied and covered
// with a snapshot that is safely on disk. The last keep entries stay in memory
// for followers that are only a little behind.
func (r *Raft) Compact(index uint64, data []byte, keep uint64) Snapshot {
	term, ok := r.log.term(index)
	if !ok || index > r.log.handed || index < r.log.snapshot.Index {
		panic(fmt.Sprintf("raft: cannot compact to %d", index))
	}
	s := Snapshot{Index: index, Term: term, Data: data}
	r.log.compact(s, keep)
	return s
}

// Output returns the work that has come up since the last call. The caller must
// finish it, in the order described at Output, before the next call.
func (r *Raft) Output() Output {
	r.flush()
	out := Output{
		Snapshot:  r.restored,
		Entries:   r.log.between(r.log.stable, r.log.last().Index),
		Messages:  r.messages,
		Committed: r.log.between(r.log.handed, r.log.commit),
		Reads:     r.done,
	}
	if now := r.HardState(); now != r.saved {
		r.saved = now
		out.HardState = &now
	}
	r.log.stable = r.log.last().Index
	r.log.handed = r.log.commit
	r.messages, r.done, r.restored = nil, nil, nil
	return out
}

// flush sends one round to every follower. Collecting requests until Output
// means that many commands and reads share one message and one disk write.
func (r *Raft) flush() {
	if r.role != Leader || !r.broadcast {
		return
	}
	r.broadcast = false
	r.heartbeat = 0
	r.round++
	for _, p := range r.peers {
		r.sendAppend(p)
	}
	r.finishReads() // a cluster of one needs nobody's answer
}

// Step handles a message from another node.
func (r *Raft) Step(m Message) {
	if m.To != r.cfg.ID || m.From == r.cfg.ID || !slices.Contains(r.cfg.Peers, m.From) {
		return
	}
	switch {
	case m.Term > r.term:
		// Pre-votes speak about a term that has not begun, so they change nothing.
		// A refused pre-vote carries the refuser's real term.
		if m.Type != MsgPreVote && (m.Type != MsgPreVoteReply || m.Reject) {
			r.becomeFollower(m.Term, None)
		}
	case m.Term < r.term:
		// Tell an outdated sender what the term is. Outdated replies are dropped.
		switch m.Type {
		case MsgPreVote:
			r.send(Message{Type: MsgPreVoteReply, To: m.From, Reject: true})
		case MsgVote:
			r.send(Message{Type: MsgVoteReply, To: m.From, Reject: true})
		case MsgAppend, MsgSnapshot:
			r.send(Message{Type: MsgAppendReply, To: m.From, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgPreVote:
		r.handlePreVote(m)
	case MsgVote:
		r.handleVote(m)
	case MsgPreVoteReply:
		if r.role == PreCandidate && !m.Reject && m.Term == r.term+1 {
			r.countVote(m.From)
		}
	case MsgVoteReply:
		if r.role == Candidate && !m.Reject {
			r.countVote(m.From)
		}
	case MsgAppend, MsgSnapshot:
		if r.role == Leader {
			panic(fmt.Sprintf("raft: %v and %v both lead term %d", r.cfg.ID, m.From, r.term))
		}
		r.becomeFollower(m.Term, m.From)
		r.elapsed = 0
		if m.Type == MsgAppend {
			r.handleAppend(m)
		} else {
			r.handleSnapshot(m)
		}
	case MsgAppendReply:
		if p := r.peer(m.From); r.role == Leader && p != nil {
			r.handleAppendReply(p, m)
		}
	case MsgTimeoutNow:
		if r.role == Follower {
			r.campaign(Candidate)
		}
	}
}

func (r *Raft) quorum() int { return len(r.cfg.Peers)/2 + 1 }

func (r *Raft) peer(id NodeID) *peer {
	for _, p := range r.peers {
		if p.id == id {
			return p
		}
	}
	return nil
}

func (r *Raft) resetTimeout() {
	r.elapsed = 0
	r.timeout = r.cfg.ElectionTicks + r.rng.IntN(r.cfg.ElectionTicks)
}

func (r *Raft) send(m Message) {
	m.From = r.cfg.ID
	if m.Term == 0 {
		m.Term = r.term
	}
	r.messages = append(r.messages, m)
}

func (r *Raft) becomeFollower(term uint64, leader NodeID) {
	if term > r.term {
		r.term, r.vote = term, None
	}
	if r.role != Follower {
		r.role = Follower
		r.resetTimeout()
	}
	r.leader = leader
	r.peers, r.reads, r.transferee, r.broadcast = nil, nil, None, false
}

// campaign starts an election, or with PreCandidate asks whether one could
// succeed. The question keeps a node that was cut off from pushing up the term
// and unseating a working leader when it comes back.
func (r *Raft) campaign(as Role) {
	r.becomeFollower(r.term, None)
	r.resetTimeout()
	r.role = as
	r.votes = make(map[NodeID]bool, len(r.cfg.Peers))
	kind, term := MsgPreVote, r.term+1
	if as == Candidate {
		kind = MsgVote
		r.term, r.vote = term, r.cfg.ID
	}
	last := r.log.last()
	for _, id := range r.cfg.Peers {
		if id != r.cfg.ID {
			r.send(Message{Type: kind, To: id, Term: term, LogIndex: last.Index, LogTerm: last.Term})
		}
	}
	r.countVote(r.cfg.ID)
}

func (r *Raft) countVote(from NodeID) {
	r.votes[from] = true
	if len(r.votes) < r.quorum() {
		return
	}
	if r.role == PreCandidate {
		r.campaign(Candidate)
	} else {
		r.becomeLeader()
	}
}

func (r *Raft) handlePreVote(m Message) {
	led := r.role == Leader || r.leader != None && r.elapsed < r.cfg.ElectionTicks
	if m.Term > r.term && !led && r.upToDate(m) {
		// The answer carries the term asked about, not this node's own.
		r.send(Message{Type: MsgPreVoteReply, To: m.From, Term: m.Term})
	} else {
		r.send(Message{Type: MsgPreVoteReply, To: m.From, Reject: true})
	}
}

func (r *Raft) handleVote(m Message) {
	granted := (r.vote == None || r.vote == m.From) && r.upToDate(m)
	if granted {
		if r.role == PreCandidate {
			r.becomeFollower(r.term, None) // someone else is ahead with their election
		}
		r.vote = m.From
		r.elapsed = 0
	}
	r.send(Message{Type: MsgVoteReply, To: m.From, Reject: !granted})
}

// upToDate reports whether a candidate's log is at least as complete as ours.
// A committed entry is on a majority, and a candidate needs votes from a
// majority, so this keeps anyone without the entry from being elected.
func (r *Raft) upToDate(m Message) bool {
	last := r.log.last()
	return r.cfg.Bug == fault.VoteForStaleLog ||
		m.LogTerm > last.Term || m.LogTerm == last.Term && m.LogIndex >= last.Index
}

func (r *Raft) becomeLeader() {
	r.role, r.leader = Leader, r.cfg.ID
	r.elapsed = 0
	r.round = 0
	for _, id := range r.cfg.Peers {
		if id != r.cfg.ID {
			r.peers = append(r.peers, &peer{id: id, next: r.log.last().Index + 1})
		}
	}
	// Entries from earlier terms can only be committed together with one from
	// this term. Writing one at once means nobody has to wait for a command.
	r.termStart = r.appendOwn(EntryNoop, nil)
}

func (r *Raft) appendOwn(kind EntryKind, data []byte) uint64 {
	index := r.log.last().Index + 1
	r.log.append(Entry{Term: r.term, Index: index, Kind: kind, Data: data})
	r.broadcast = true
	r.advanceCommit()
	return index
}

// sendAppend sends the next entries to a follower. With nothing to send it is a
// heartbeat. A lost message shows at the next one, whose LogIndex the follower
// does not have.
func (r *Raft) sendAppend(p *peer) {
	m := Message{Type: MsgAppend, To: p.id, LogIndex: p.next - 1, Commit: r.log.commit, Round: r.round}
	term, known := r.log.term(m.LogIndex)
	switch {
	case !known && p.snapshot == 0:
		s := r.log.snapshot
		p.snapshot, p.waiting = s.Index, r.cfg.ElectionTicks
		p.next = s.Index + 1
		m = Message{Type: MsgSnapshot, To: p.id, Round: r.round, Snapshot: &s}
	case p.snapshot != 0:
		// Only keep the follower loyal while it loads the snapshot.
		m.LogIndex, m.LogTerm = r.log.snapshot.Index, r.log.snapshot.Term
	default:
		m.LogTerm = term
		m.Entries = r.nextEntries(p)
		p.next += uint64(len(m.Entries))
	}
	r.send(m)
}

// sendable returns the last entry that the follower may be sent now. If that is
// before p.next, there is nothing to send.
func (r *Raft) sendable(p *peer) uint64 {
	return min(r.log.last().Index, p.match+uint64(r.cfg.MaxInflight))
}

// nextEntries picks what fits in one message. The log must still have the entry
// before p.next.
func (r *Raft) nextEntries(p *peer) []Entry {
	last := min(r.sendable(p), p.next-1+uint64(r.cfg.MaxEntries))
	if last < p.next {
		return nil
	}
	entries := r.log.between(p.next-1, last)
	size := 0
	for i, e := range entries {
		if size += len(e.Data); size > r.cfg.MaxBytes && i > 0 {
			return entries[:i:i]
		}
	}
	return entries
}

func (r *Raft) handleAppend(m Message) {
	reply := Message{Type: MsgAppendReply, To: m.From, Round: m.Round, LogIndex: m.LogIndex}
	entries, commit := m.Entries, r.log.commit
	if m.LogIndex < commit {
		// The leader has everything that is committed here, so that part is equal
		// without looking. It may be gone from this log already.
		skip := min(commit-m.LogIndex, uint64(len(entries)))
		entries = entries[skip:]
		m.LogIndex += skip
		if m.LogIndex < commit {
			reply.Match = commit
			r.send(reply)
			return
		}
		m.LogTerm, _ = r.log.term(commit)
	}
	if term, ok := r.log.term(m.LogIndex); !ok || term != m.LogTerm {
		reply.Reject = true
		if reply.ConflictIndex = r.log.last().Index + 1; ok {
			reply.ConflictTerm = term
			reply.ConflictIndex = max(r.log.firstOfTerm(m.LogIndex), commit+1)
		}
		r.send(reply)
		return
	}

	reply.Match = m.LogIndex + uint64(len(entries))
	if r.cfg.Bug == fault.TruncateOnAppend && m.LogIndex < r.log.last().Index {
		r.log.truncate(m.LogIndex + 1)
	}
	for i, e := range entries {
		term, ok := r.log.term(e.Index)
		if ok && term == e.Term {
			continue // already here, perhaps from a message that overtook this one
		}
		if ok {
			r.log.truncate(e.Index)
		}
		r.log.append(entries[i:]...)
		break
	}
	// Entries behind Match may differ from the leader's, whatever Commit says.
	known := reply.Match
	if r.cfg.Bug == fault.CommitUnmatched {
		known = r.log.last().Index
	}
	r.log.commit = max(commit, min(m.Commit, known))
	r.send(reply)
}

func (r *Raft) handleSnapshot(m Message) {
	s := *m.Snapshot
	if s.Index > r.log.commit {
		if term, ok := r.log.term(s.Index); ok && term == s.Term {
			r.log.commit = s.Index // the entries are here, only the news was missing
		} else {
			r.log.restore(s)
			r.restored = &s
		}
	}
	r.send(Message{Type: MsgAppendReply, To: m.From, Round: m.Round, LogIndex: s.Index, Match: s.Index})
}

func (r *Raft) handleAppendReply(p *peer, m Message) {
	p.active = true
	if m.Round > p.round {
		p.round = m.Round
		r.finishReads()
	}
	if m.Reject {
		if p.snapshot != 0 || m.LogIndex <= p.match || m.LogIndex >= p.next {
			return // answers a message from before the last step back
		}
		next := m.ConflictIndex
		if m.ConflictTerm != 0 {
			// Where our own entries of that term end, the logs may still agree.
			if last, ok := r.log.lastOfTerm(m.ConflictTerm, m.LogIndex); ok {
				next = last + 1
			}
		}
		p.next = max(min(next, m.LogIndex), p.match+1)
		r.sendAppend(p)
		return
	}
	if m.Match > p.match {
		p.match = m.Match
		p.next = max(p.next, m.Match+1)
		if p.match >= p.snapshot {
			p.snapshot = 0
		}
		r.advanceCommit()
		r.finishTransfer(p)
	}
	if p.snapshot == 0 && p.next <= r.sendable(p) {
		r.sendAppend(p)
	}
}

// advanceCommit commits what a majority has on disk. The leader's own entries
// count although they may not be written yet: Output hands out the write and the
// commit together, and the caller writes first.
func (r *Raft) advanceCommit() {
	matches := []uint64{r.log.last().Index}
	for _, p := range r.peers {
		matches = append(matches, p.match)
	}
	slices.Sort(matches)
	index := matches[len(matches)-r.quorum()]
	if index <= r.log.commit {
		return
	}
	// An older entry on a majority can still be replaced by a leader whose last
	// entry has a higher term. One from this term cannot, and it covers the rest.
	if term, _ := r.log.term(index); term != r.term && r.cfg.Bug != fault.CommitOldTerm {
		return
	}
	r.log.commit = index
	r.finishReads()
}

// finishReads releases reads whose round a majority has answered.
func (r *Raft) finishReads() {
	rounds := []uint64{r.round}
	for _, p := range r.peers {
		rounds = append(rounds, p.round)
	}
	slices.Sort(rounds)
	confirmed := rounds[len(rounds)-r.quorum()]
	for len(r.reads) > 0 && r.reads[0].round <= confirmed && r.reads[0].index <= r.log.commit {
		r.done = append(r.done, Read{ID: r.reads[0].id, Index: r.reads[0].index})
		r.reads = r.reads[1:]
	}
}
