package raft

import (
	"errors"
	"fmt"

	"github.com/MohamedElGourany/quorum/internal/fault"
)

// NodeID names a cluster member. Zero means nobody.
type NodeID uint64

// None is the absence of a node: no vote, or no known leader.
const None NodeID = 0

func (id NodeID) String() string {
	if id == None {
		return "nobody"
	}
	return fmt.Sprintf("n%d", uint64(id))
}

// EntryKind says who an entry is for.
type EntryKind uint8

const (
	// EntryCommand carries data for the state machine.
	EntryCommand EntryKind = iota + 1
	// EntryNoop is what a new leader writes first. See Raft.becomeLeader.
	EntryNoop
)

// Entry is one position in the replicated log.
type Entry struct {
	Term  uint64
	Index uint64
	Kind  EntryKind
	Data  []byte
}

// HardState must survive a restart, besides the log itself.
type HardState struct {
	Term uint64
	Vote NodeID
}

// Snapshot replaces the log up to and including Index.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// State is what a node finds on its disk when it starts. Entries follow
// directly after the snapshot.
type State struct {
	HardState HardState
	Snapshot  Snapshot
	Entries   []Entry
}

// MessageType is the kind of a Message.
type MessageType uint8

const (
	MsgPreVote MessageType = iota + 1
	MsgPreVoteReply
	MsgVote
	MsgVoteReply
	MsgAppend
	MsgSnapshot
	// MsgAppendReply answers both MsgAppend and MsgSnapshot.
	MsgAppendReply
	// MsgTimeoutNow tells a follower to start an election at once.
	MsgTimeoutNow
	msgTypeEnd
)

var messageNames = [msgTypeEnd]string{
	"unknown", "pre-vote", "pre-vote-reply", "vote", "vote-reply",
	"append", "snapshot", "append-reply", "timeout-now",
}

func (t MessageType) String() string {
	if t >= msgTypeEnd {
		t = 0
	}
	return messageNames[t]
}

// Message is everything nodes say to each other. Which fields are set depends
// on Type.
type Message struct {
	Type     MessageType
	From, To NodeID
	Term     uint64

	// LogIndex and LogTerm name a log position. In votes it is the candidate's
	// last entry, in appends the entry just before Entries. A refused append
	// repeats LogIndex, so the leader can tell which one it was.
	LogIndex, LogTerm uint64
	Entries           []Entry
	Commit            uint64

	// Round numbers the leader's heartbeats. A reply repeats it, which proves
	// that the sender still led when that round began. See Raft.ReadIndex.
	Round uint64

	Reject bool
	// Match is the last index known to be the same on both sides.
	Match uint64
	// ConflictTerm and ConflictIndex help the leader skip back over a whole
	// term in one step. ConflictTerm is 0 if the follower's log is too short.
	ConflictTerm, ConflictIndex uint64

	Snapshot *Snapshot
}

// Read is a finished ReadIndex request. The state machine may answer it once
// it has applied Index.
type Read struct {
	ID    uint64
	Index uint64
}

// Output is the work a Raft asks its caller to do. The order matters:
//
//  1. Write Snapshot, HardState and Entries to disk and flush them.
//  2. Send Messages.
//  3. Restore Snapshot, then apply Committed, to the state machine.
//  4. Answer Reads.
//
// Steps 2 to 4 may only happen once step 1 is done. The slices are valid until
// the next call on the Raft, except those inside Messages, which stay valid.
type Output struct {
	// HardState is nil if it did not change.
	HardState *HardState
	// Snapshot came from the leader and replaces the log and the state machine.
	Snapshot *Snapshot
	// Entries go after those on disk. The first one replaces any entry on disk
	// with the same index, and everything behind it.
	Entries   []Entry
	Messages  []Message
	Committed []Entry
	Reads     []Read
}

// Role is what a node currently is in its term.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// Status is a snapshot of a node's own view, for people and for tests.
type Status struct {
	ID            NodeID
	Role          Role
	Term          uint64
	Vote          NodeID
	Leader        NodeID
	Commit        uint64
	LastIndex     uint64
	SnapshotIndex uint64
}

var (
	// ErrNotLeader means the request must go to another node.
	ErrNotLeader = errors.New("not the leader")
	// ErrTransferring means the leader is handing over and takes no new entries.
	ErrTransferring = errors.New("leadership is being transferred")
)

// Config describes one node. All fields without a stated default are required.
type Config struct {
	ID NodeID
	// Peers lists every member of the cluster, including this node.
	Peers []NodeID
	// ElectionTicks is the shortest time without a leader before an election.
	// The actual time is random, up to twice as long.
	ElectionTicks int
	// HeartbeatTicks must be well below ElectionTicks.
	HeartbeatTicks int
	// MaxEntries limits the entries in one message, MaxBytes their total size.
	// A single larger entry is still sent. Defaults: 256 and 1 MiB.
	MaxEntries int
	MaxBytes   int
	// MaxInflight limits how far the leader sends ahead of what a follower has
	// confirmed, in entries. Default: 4096.
	MaxInflight int
	// Seed drives the election timeouts, the only randomness in this package.
	Seed uint64
	// Bug switches on a deliberate mistake. Only the simulator does this.
	Bug fault.Bug
}

func (c *Config) prepare() error {
	if c.MaxEntries == 0 {
		c.MaxEntries = 256
	}
	if c.MaxBytes == 0 {
		c.MaxBytes = 1 << 20
	}
	if c.MaxInflight == 0 {
		c.MaxInflight = 4096
	}
	seen := make(map[NodeID]bool, len(c.Peers))
	for _, id := range c.Peers {
		if id == None || seen[id] {
			return fmt.Errorf("raft: peer ids must be unique and not 0, got %v", c.Peers)
		}
		seen[id] = true
	}
	if !seen[c.ID] {
		return fmt.Errorf("raft: node %d is not in its own peer list %v", uint64(c.ID), c.Peers)
	}
	if c.HeartbeatTicks < 1 || c.ElectionTicks <= c.HeartbeatTicks {
		return errors.New("raft: ElectionTicks must be greater than HeartbeatTicks, and both positive")
	}
	if c.MaxEntries < 1 || c.MaxBytes < 1 || c.MaxInflight < 1 {
		return errors.New("raft: message limits must be positive")
	}
	return nil
}
