package raft

import (
	"slices"
	"testing"
)

// cluster runs a few nodes by hand: messages move only when a test says so,
// and every Output is written to a pretend disk that never fails.
type cluster struct {
	t     *testing.T
	ids   []NodeID
	nodes map[NodeID]*Raft
	disks map[NodeID]*State
	// applied is what each node handed to its state machine.
	applied map[NodeID][]Entry
	reads   map[NodeID][]Read
	queue   []Message
	// blocked says which messages get lost.
	blocked func(Message) bool
	// sent counts delivered messages by type, rejected ones the refused appends.
	sent     map[MessageType]int
	rejected int
	change   func(*Config)
}

func newCluster(t *testing.T, size int, change func(*Config)) *cluster {
	c := &cluster{
		t: t, nodes: map[NodeID]*Raft{}, disks: map[NodeID]*State{}, applied: map[NodeID][]Entry{},
		reads: map[NodeID][]Read{}, sent: map[MessageType]int{}, change: change,
	}
	for i := range size {
		c.ids = append(c.ids, NodeID(i+1))
	}
	for _, id := range c.ids {
		c.disks[id] = &State{}
		c.start(id)
	}
	return c
}

// start boots a node from its disk, which is also how a test restarts one.
func (c *cluster) start(id NodeID) *Raft {
	c.t.Helper()
	cfg := Config{ID: id, Peers: c.ids, ElectionTicks: 10, HeartbeatTicks: 2, Seed: 7}
	if c.change != nil {
		c.change(&cfg)
	}
	disk := c.disks[id]
	r, err := New(cfg, State{HardState: disk.HardState, Snapshot: disk.Snapshot, Entries: slices.Clone(disk.Entries)})
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = r
	c.applied[id] = nil
	return r
}

// collect does what an Output asks for, for every node.
func (c *cluster) collect() {
	for _, id := range c.ids {
		out, disk := c.nodes[id].Output(), c.disks[id]
		if out.Snapshot != nil {
			disk.Snapshot, disk.Entries = *out.Snapshot, nil
			c.applied[id] = nil
		}
		if out.HardState != nil {
			disk.HardState = *out.HardState
		}
		if len(out.Entries) > 0 {
			keep := out.Entries[0].Index - disk.Snapshot.Index - 1
			disk.Entries = append(disk.Entries[:keep:keep], out.Entries...)
		}
		c.applied[id] = append(c.applied[id], out.Committed...)
		c.reads[id] = append(c.reads[id], out.Reads...)
		for _, m := range out.Messages {
			if c.blocked == nil || !c.blocked(m) {
				c.queue = append(c.queue, m)
			}
		}
	}
}

// settle delivers messages until nobody has anything left to say.
func (c *cluster) settle() {
	c.t.Helper()
	for range 10_000 {
		c.collect()
		if len(c.queue) == 0 {
			return
		}
		m := c.queue[0]
		c.queue = c.queue[1:]
		c.sent[m.Type]++
		if m.Type == MsgAppendReply && m.Reject {
			c.rejected++
		}
		c.nodes[m.To].Step(m)
	}
	c.t.Fatal("the cluster never stops talking")
}

func (c *cluster) tick(times int, ids ...NodeID) {
	c.t.Helper()
	for range times {
		for _, id := range ids {
			c.nodes[id].Tick()
		}
		c.settle()
	}
}

// elect makes one node the leader by letting only its clock run.
func (c *cluster) elect(id NodeID) *Raft {
	c.t.Helper()
	for range 100 {
		if c.nodes[id].Status().Role == Leader {
			return c.nodes[id]
		}
		for _, other := range c.ids { // the others forget their leader, too
			if other != id && c.nodes[other].elapsed < 10 {
				c.nodes[other].elapsed = 10
			}
		}
		c.tick(1, id)
	}
	c.t.Fatalf("%v was not elected", id)
	return nil
}

func (c *cluster) propose(id NodeID, values ...string) {
	c.t.Helper()
	for _, v := range values {
		if _, _, err := c.nodes[id].Propose([]byte(v)); err != nil {
			c.t.Fatal(err)
		}
	}
	c.settle()
}

// values lists the commands a node has applied.
func (c *cluster) values(id NodeID) []string {
	var got []string
	for _, e := range c.applied[id] {
		if e.Kind == EntryCommand {
			got = append(got, string(e.Data))
		}
	}
	return got
}

func (c *cluster) wantValues(id NodeID, want ...string) {
	c.t.Helper()
	if got := c.values(id); !slices.Equal(got, want) {
		c.t.Errorf("%v applied %q, want %q", id, got, want)
	}
}

// cutOff loses everything to and from the given nodes.
func cutOff(ids ...NodeID) func(Message) bool {
	return func(m Message) bool { return slices.Contains(ids, m.From) != slices.Contains(ids, m.To) }
}
