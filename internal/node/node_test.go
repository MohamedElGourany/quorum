package node

import (
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/MohamedElGourany/quorum/internal/crashfs"
	"github.com/MohamedElGourany/quorum/internal/kv"
	"github.com/MohamedElGourany/quorum/raft"
)

func config(id raft.NodeID, peers ...raft.NodeID) Config {
	return Config{
		Raft:          raft.Config{ID: id, Peers: peers, ElectionTicks: 5, HeartbeatTicks: 1},
		SnapshotEvery: 5, KeepEntries: 2,
	}
}

func open(t *testing.T, cfg Config, disk *crashfs.Disk) *Node {
	t.Helper()
	n, err := Open(cfg, disk)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func flush(t *testing.T, n *Node) Effects {
	t.Helper()
	effects, err := n.Flush()
	if err != nil {
		t.Fatal(err)
	}
	return effects
}

func lead(t *testing.T, n *Node) {
	t.Helper()
	for range 20 {
		n.Tick()
	}
	flush(t, n)
	if n.Status().Role != raft.Leader {
		t.Fatal("not the leader")
	}
}

func TestStateSurvivesPowerLoss(t *testing.T) {
	disk := crashfs.New(rand.New(rand.NewPCG(1, 1)))
	n := open(t, config(1, 1), disk)
	lead(t, n)
	for i := range uint64(23) {
		n.Write(i, kv.Command{Op: kv.OpPut, Key: string(rune('a' + i)), Value: "v"})
		if r := flush(t, n).Replies; len(r) != 1 || r[0].ID != i || r[0].Err != nil {
			t.Fatalf("replies = %+v", r)
		}
	}
	if s := n.Status(); s.SnapshotIndex < s.Applied-5 {
		t.Errorf("last snapshot at %d of %d", s.SnapshotIndex, s.Applied)
	}
	disk.Crash()
	n = open(t, config(1, 1), disk)
	lead(t, n)
	n.Read(100, "w")
	if r := flush(t, n).Replies; len(r) != 1 || r[0].Result.Value != "v" {
		t.Errorf("replies = %+v", r)
	}
	if n.Status().Keys != 23 {
		t.Errorf("%d keys, want 23", n.Status().Keys)
	}
}

func TestLostLeadershipAnswersEveryone(t *testing.T) {
	n := open(t, config(1, 1, 2, 3), crashfs.New(rand.New(rand.NewPCG(1, 1))))
	n.Write(1, kv.Command{Op: kv.OpPut, Key: "k"})
	if r := flush(t, n).Replies; len(r) != 1 || !errors.Is(r[0].Err, ErrNotLeader) {
		t.Fatalf("a follower replied %+v", r)
	}
	for n.Status().Role != raft.PreCandidate {
		n.Tick()
	}
	n.Step(raft.Message{Type: raft.MsgPreVoteReply, From: 2, To: 1, Term: 1})
	n.Step(raft.Message{Type: raft.MsgVoteReply, From: 2, To: 1, Term: 1})
	n.Write(2, kv.Command{Op: kv.OpPut, Key: "k"})
	n.Read(3, "k")
	if r := flush(t, n).Replies; len(r) != 0 {
		t.Fatalf("replied %+v before anyone confirmed", r)
	}
	n.Step(raft.Message{Type: raft.MsgAppend, From: 3, To: 1, Term: 2})
	r := flush(t, n).Replies
	if len(r) != 2 || r[0].ID != 2 || !errors.Is(r[0].Err, ErrUnknown) || r[1].ID != 3 || !errors.Is(r[1].Err, ErrNotLeader) {
		t.Errorf("replies = %+v", r)
	}
}

func TestNothingLeavesAfterAFailedWrite(t *testing.T) {
	disk := crashfs.New(rand.New(rand.NewPCG(1, 1)))
	n := open(t, config(1, 1), disk)
	lead(t, n)
	n.Write(1, kv.Command{Op: kv.OpPut, Key: "k"})
	disk.FailAfter(2)
	if effects, err := n.Flush(); err == nil || len(effects.Replies)+len(effects.Messages) != 0 {
		t.Errorf("got %+v, %v", effects, err)
	}
}
