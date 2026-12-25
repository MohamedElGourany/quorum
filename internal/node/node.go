// Package node joins the parts of one replica: Raft, the disk and the state
// machine. It has no goroutines and no clock either. The server drives it from
// real sockets and timers, the simulator from pretend ones, so what the
// simulator tests is what runs.
package node

import (
	"errors"
	"fmt"

	"github.com/MohamedElGourany/quorum/internal/kv"
	"github.com/MohamedElGourany/quorum/internal/storage"
	"github.com/MohamedElGourany/quorum/raft"
)

var (
	// ErrNotLeader means the request was not carried out and never will be.
	ErrNotLeader = errors.New("this node is not the leader")
	// ErrUnknown means leadership changed while a write was on its way. It may
	// still take effect. Trying again is safe within a session.
	ErrUnknown = errors.New("leadership changed before the outcome was known")
)

// Config describes one replica.
type Config struct {
	Raft raft.Config
	// SnapshotEvery is the number of applied entries between snapshots.
	SnapshotEvery uint64
	// KeepEntries is how many entries covered by a snapshot stay in memory.
	KeepEntries uint64
	// MaxSessions must be equal on all replicas. Default: kv.DefaultMaxSessions.
	MaxSessions int
	// OnOutput, if set, sees every Output once it is on disk, before it is acted
	// on. The simulator checks its invariants there.
	OnOutput func(raft.Output)
}

// Node is one replica. It is not safe for concurrent use.
type Node struct {
	cfg     Config
	raft    *raft.Raft
	store   *storage.Store
	kv      *kv.Store
	applied uint64
	// writes are waiting for their entry to be committed, in log order. All of
	// them, and all reads, belong to the leadership in ledTerm.
	writes  []pendingWrite
	reads   []pendingRead
	ledTerm uint64
	replies []Reply
}

type pendingWrite struct{ id, index uint64 }

type pendingRead struct {
	id  uint64
	key string
}

// Reply answers one Write or Read.
type Reply struct {
	ID     uint64
	Result kv.Result
	// Err is nil, ErrNotLeader or ErrUnknown.
	Err error
}

// Effects is what has to leave the node after a Flush.
type Effects struct {
	Messages []raft.Message
	Replies  []Reply
}

// Open starts a replica from its disk.
func Open(cfg Config, fs storage.FS) (*Node, error) {
	if cfg.MaxSessions == 0 {
		cfg.MaxSessions = kv.DefaultMaxSessions
	}
	store, state, err := storage.Open(fs, cfg.Raft.Bug)
	if err != nil {
		return nil, err
	}
	n := &Node{cfg: cfg, store: store, kv: kv.New(cfg.MaxSessions, cfg.Raft.Bug)}
	if n.raft, err = raft.New(cfg.Raft, state); err == nil && state.Snapshot.Index > 0 {
		n.applied = state.Snapshot.Index
		err = n.kv.Restore(state.Snapshot.Data)
	}
	if err != nil {
		store.Close()
		return nil, err
	}
	return n, nil
}

// Close stops using the disk. Unanswered requests stay unanswered.
func (n *Node) Close() error { return n.store.Close() }

// Tick passes one unit of time.
func (n *Node) Tick() { n.raft.Tick() }

// Step takes a message from another replica.
func (n *Node) Step(m raft.Message) { n.raft.Step(m) }

// Write starts a command. Its Reply comes from this or a later Flush.
func (n *Node) Write(id uint64, c kv.Command) {
	index, term, err := n.raft.Propose(c.Encode())
	if err != nil {
		n.reply(id, kv.Result{}, ErrNotLeader)
		return
	}
	n.lead(term)
	n.writes = append(n.writes, pendingWrite{id, index})
}

// Read starts a read that sees every write finished before this call.
func (n *Node) Read(id uint64, key string) {
	if err := n.raft.ReadIndex(id); err != nil {
		n.reply(id, kv.Result{}, ErrNotLeader)
		return
	}
	n.lead(n.raft.Status().Term)
	n.reads = append(n.reads, pendingRead{id, key})
}

// lead notes the term that new requests belong to.
func (n *Node) lead(term uint64) {
	if term != n.ledTerm {
		n.abandon()
		n.ledTerm = term
	}
}

// Transfer hands leadership to another replica.
func (n *Node) Transfer(to raft.NodeID) error { return n.raft.TransferLeadership(to) }

func (n *Node) reply(id uint64, result kv.Result, err error) {
	n.replies = append(n.replies, Reply{ID: id, Result: result, Err: err})
}

// Flush carries out everything that came up since the last one: it writes to
// disk, applies what is committed and returns what to send. After an error the
// node must not be used again, and nothing of this Flush may leave it.
func (n *Node) Flush() (Effects, error) {
	out := n.raft.Output()
	if err := n.persist(out); err != nil {
		return Effects{}, err
	}
	if n.cfg.OnOutput != nil {
		n.cfg.OnOutput(out)
	}
	if out.Snapshot != nil {
		if err := n.kv.Restore(out.Snapshot.Data); err != nil {
			return Effects{}, err
		}
		n.applied = out.Snapshot.Index
	}
	for _, e := range out.Committed {
		n.apply(e)
	}
	for _, r := range out.Reads {
		if r.Index > n.applied {
			panic(fmt.Sprintf("node: read at %d released with only %d applied", r.Index, n.applied))
		}
		// Reads finish in the order they came. If this one is not the first, it was
		// given up when leadership was lost and won again within one Flush.
		if len(n.reads) > 0 && n.reads[0].id == r.ID {
			n.reply(r.ID, n.kv.Get(n.reads[0].key), nil)
			n.reads = n.reads[1:]
		}
	}
	if s := n.raft.Status(); s.Role != raft.Leader || s.Term != n.ledTerm {
		n.abandon()
	}
	if n.cfg.SnapshotEvery > 0 && n.applied >= n.raft.Status().SnapshotIndex+n.cfg.SnapshotEvery {
		if err := n.snapshot(); err != nil {
			return Effects{}, err
		}
	}
	effects := Effects{Messages: out.Messages, Replies: n.replies}
	n.replies = nil
	return effects, nil
}

func (n *Node) persist(out raft.Output) error {
	if out.Snapshot != nil {
		return n.store.SaveSnapshot(*out.Snapshot, n.raft.HardState(), out.Entries)
	}
	return n.store.Save(out.HardState, out.Entries)
}

func (n *Node) apply(e raft.Entry) {
	n.applied = e.Index
	var result kv.Result
	if e.Kind == raft.EntryCommand {
		result = n.kv.Apply(e.Index, e.Data)
	}
	if len(n.writes) > 0 && n.writes[0].index == e.Index {
		if e.Term == n.ledTerm {
			n.reply(n.writes[0].id, result, nil)
		} else {
			n.reply(n.writes[0].id, kv.Result{}, ErrNotLeader) // replaced by another leader's entry
		}
		n.writes = n.writes[1:]
	}
}

// abandon answers everything that is still open once leadership is gone.
func (n *Node) abandon() {
	for _, w := range n.writes {
		n.reply(w.id, kv.Result{}, ErrUnknown)
	}
	n.writes = nil
	for _, r := range n.reads {
		n.reply(r.id, kv.Result{}, ErrNotLeader)
	}
	n.reads = nil
}

func (n *Node) snapshot() error {
	s := n.raft.Compact(n.applied, n.kv.Snapshot(), n.cfg.KeepEntries)
	return n.store.SaveSnapshot(s, n.raft.HardState(), n.raft.EntriesAfter(s.Index))
}

// Status is a node's own view of itself.
type Status struct {
	raft.Status
	Applied uint64
	Keys    int
}

// Status reports the node's own view.
func (n *Node) Status() Status {
	return Status{Status: n.raft.Status(), Applied: n.applied, Keys: n.kv.Len()}
}

// EntriesAfter returns the log behind index, which must not be older than the
// snapshot. For checks only.
func (n *Node) EntriesAfter(index uint64) []raft.Entry { return n.raft.EntriesAfter(index) }

// State returns the encoded state machine. For checks only.
func (n *Node) State() []byte { return n.kv.Snapshot() }
