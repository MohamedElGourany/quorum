// Package sim runs a whole cluster, its network, its disks and its clients in
// one thread, with time that passes only when the simulation says so. All
// chance comes from one seed, so a run can be repeated exactly.
package sim

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/MohamedElGourany/quorum/internal/crashfs"
	"github.com/MohamedElGourany/quorum/internal/fault"
	"github.com/MohamedElGourany/quorum/internal/kv"
	"github.com/MohamedElGourany/quorum/internal/lin"
	"github.com/MohamedElGourany/quorum/internal/node"
	"github.com/MohamedElGourany/quorum/raft"
)

// checkLimit bounds the search for a valid order, per key.
const checkLimit = 200_000_000

// Options selects one run.
type Options struct {
	Seed uint64
	Bug  fault.Bug
	// Trace, if set, gets a line for everything of interest, with the simulated
	// time in nanoseconds. It does not change the run.
	Trace func(at int64, line string)
}

// Result is how a run went. Violation is nil if every promise was kept.
type Result struct {
	Seed      uint64
	Plan      string
	Violation *Violation
	Stats     Stats
}

// Stats shows how much happened, to make sure that runs are not just quiet.
type Stats struct {
	Simulated  time.Duration
	Messages   int
	Elections  int
	Crashes    int
	Partitions int
	Pauses     int
	Snapshots  int // sent from a leader to a follower
	Commits    int
	Operations int
	Undecided  int
}

func (s *Stats) add(o Stats) {
	s.Simulated += o.Simulated
	s.Messages += o.Messages
	s.Elections += o.Elections
	s.Crashes += o.Crashes
	s.Partitions += o.Partitions
	s.Pauses += o.Pauses
	s.Snapshots += o.Snapshots
	s.Commits += o.Commits
	s.Operations += o.Operations
	s.Undecided += o.Undecided
}

type world struct {
	opts    Options
	rng     *rand.Rand
	plan    plan
	now     int64 // nanoseconds
	queue   eventQueue
	hosts   []*host
	clients []*client
	// cut holds the one-way links that lose everything.
	cut [][]bool
	// calm is set once all faults have stopped.
	calm      bool
	checker   *checker
	history   lin.History
	requests  uint64
	violation *Violation
	stats     Stats
}

// host is a machine with a disk and, unless it is down, a running node.
type host struct {
	w    *world
	id   raft.NodeID
	disk *crashfs.Disk
	node *node.Node
	// life counts starts. What was meant for an earlier life is ignored.
	life int
	// inbox collects input until the node gets to run.
	inbox       []func(*node.Node)
	scheduled   bool
	pausedUntil int64
	tickEvery   time.Duration
	waiting     map[uint64]func(node.Reply)
	applied     uint64
	// role and commit are those after the last Flush.
	role   raft.Role
	commit uint64
}

// Run simulates one cluster from start to end.
func Run(opts Options) Result {
	rng := rand.New(rand.NewPCG(opts.Seed, 0x71756f72756d))
	w := &world{opts: opts, rng: rng, plan: newPlan(rng), checker: newChecker()}
	w.setUp()
	for w.violation == nil && !w.finished() {
		if len(w.queue.events) == 0 {
			panic("sim: nothing left to happen")
		}
		e := w.queue.next()
		w.now = e.at
		e.run()
	}
	if w.violation == nil {
		w.checkHistory()
	}
	w.stats.Simulated = time.Duration(w.now)
	w.stats.Elections = len(w.checker.leaders)
	w.stats.Commits = len(w.checker.committed)
	return Result{Seed: opts.Seed, Plan: w.plan.String(), Violation: w.violation, Stats: w.stats}
}

func (w *world) setUp() {
	for i := range w.plan.nodes {
		h := &host{w: w, id: raft.NodeID(i + 1), disk: crashfs.New(w.rng)}
		h.tickEvery = time.Duration(float64(tick) * (1 + w.plan.skew*(2*w.rng.Float64()-1)))
		w.hosts = append(w.hosts, h)
		w.cut = append(w.cut, make([]bool, w.plan.nodes))
	}
	for _, h := range w.hosts {
		h.start()
	}
	for i := range w.plan.clients {
		c := newClient(w, i+1)
		w.clients = append(w.clients, c)
		w.after(between(w.rng, 0, w.plan.thinkFor), c.next)
	}
	w.repeat(w.plan.crashEvery, w.crashSomeone)
	w.repeat(w.plan.partitionEvery, w.partition)
	w.repeat(w.plan.pauseEvery, w.pauseSomeone)
	w.repeat(w.plan.transferEvery, w.transfer)
	w.after(w.plan.faultsFor, w.calmDown)
}

func (w *world) after(d time.Duration, run func()) { w.queue.add(w.now+int64(d), run) }

// repeat runs a fault again and again, at random intervals with the given mean,
// until things calm down.
func (w *world) repeat(mean time.Duration, run func()) {
	if mean == 0 {
		return
	}
	w.after(time.Duration(w.rng.ExpFloat64()*float64(mean)), func() {
		if !w.calm {
			run()
			w.repeat(mean, run)
		}
	})
}

func (w *world) tracef(format string, args ...any) {
	if w.opts.Trace != nil {
		w.opts.Trace(w.now, fmt.Sprintf("%10.6fs  %s", float64(w.now)/1e9, fmt.Sprintf(format, args...)))
	}
}

func (w *world) fail(v *Violation) {
	if v != nil && w.violation == nil {
		if v.At == 0 {
			v.At = w.now
			w.tracef("this breaks %s", v.Rule)
		}
		w.violation = v
	}
}

// finished reports whether every request is answered and all nodes are equal.
// It must happen some time after the faults stop.
func (w *world) finished() bool {
	if !w.calm {
		return false
	}
	busy := 0
	for _, c := range w.clients {
		if !c.idle() {
			busy++
		}
	}
	level, first := true, w.hosts[0].node.Status()
	for _, h := range w.hosts {
		s := h.node.Status()
		level = level && s.Leader != raft.None && s.Leader == first.Leader && s.Applied == first.Applied && s.LastIndex == s.Applied
	}
	if busy == 0 && level {
		for _, h := range w.hosts[1:] {
			if !bytes.Equal(h.node.State(), w.hosts[0].node.State()) {
				w.fail(violated("equal replicas", "%v and %v applied the same %d entries and differ", h.id, w.hosts[0].id, first.Applied))
			}
		}
		return true
	}
	if w.now > int64(w.plan.faultsFor+calmFor) {
		detail := fmt.Sprintf("%v after the last fault, %d clients still wait", calmFor, busy)
		for _, h := range w.hosts {
			s := h.node.Status()
			detail += fmt.Sprintf("\n%v: %v in term %d, log up to %d, commit %d", h.id, s.Role, s.Term, s.LastIndex, s.Commit)
		}
		w.fail(violated("progress", "%s", detail))
	}
	return false
}

func (w *world) checkHistory() {
	switch report := lin.CheckKV(w.history, checkLimit); report.Verdict {
	case lin.Violation:
		v := violated("linearizability", "key %s: %s", report.Key, report.Explanation)
		v.At = report.Stuck
		w.fail(v)
	case lin.Undecided:
		w.stats.Undecided++
	}
}

// network carries something from one machine to another, or does not.
func (w *world) network(mayRepeat bool, arrive func()) {
	copies := 1
	if !w.calm {
		if w.rng.Float64() < w.plan.lose {
			copies = 0
		} else if mayRepeat && w.rng.Float64() < w.plan.duplicate {
			copies = 2
		}
	}
	for range copies {
		took := between(w.rng, w.plan.latency/10, w.plan.latency)
		if !w.calm && w.rng.Float64() < w.plan.delay {
			took = between(w.rng, w.plan.latency, w.plan.longDelay)
		}
		w.after(took, arrive)
	}
}

func (w *world) send(from *host, m raft.Message) {
	w.stats.Messages++
	if m.Type == raft.MsgSnapshot {
		w.stats.Snapshots++
	}
	// Encoding makes a copy, so nodes cannot share memory by accident.
	b := raft.AppendMessage(nil, m)
	quiet := m.Type == raft.MsgAppend && len(m.Entries) == 0 || m.Type == raft.MsgAppendReply && !m.Reject
	if w.cut[from.id-1][m.To-1] {
		if !quiet {
			w.tracef("%v -> %v  %s  (link is cut)", m.From, m.To, describe(m))
		}
		return
	}
	to := w.hosts[m.To-1]
	w.network(true, func() {
		if to.node == nil {
			return
		}
		if !quiet {
			w.tracef("%v -> %v  %s", m.From, m.To, describe(m))
		}
		m, err := raft.DecodeMessage(b)
		if err != nil {
			w.fail(violated("codec", "%v from %v cannot be decoded: %v", m.Type, from.id, err))
			return
		}
		to.input(func(n *node.Node) { n.Step(m) })
	})
}

func describe(m raft.Message) string {
	text := fmt.Sprintf("term %d  %v", m.Term, m.Type)
	switch m.Type {
	case raft.MsgPreVote, raft.MsgVote:
		text += fmt.Sprintf(" for a log ending at %d@%d", m.LogIndex, m.LogTerm)
	case raft.MsgPreVoteReply, raft.MsgVoteReply:
		if m.Reject {
			text += " no"
		} else {
			text += " yes"
		}
	case raft.MsgAppend:
		text += fmt.Sprintf(" after %d@%d:", m.LogIndex, m.LogTerm)
		for i, e := range m.Entries {
			if i == 4 {
				text += fmt.Sprintf(" and %d more", len(m.Entries)-i)
				break
			}
			text += fmt.Sprintf(" %d@%d", e.Index, e.Term)
		}
		text += fmt.Sprintf(", commit %d", m.Commit)
	case raft.MsgSnapshot:
		text += fmt.Sprintf(" of %d@%d", m.Snapshot.Index, m.Snapshot.Term)
	case raft.MsgAppendReply:
		text += fmt.Sprintf(" refuses %d", m.LogIndex)
	}
	return text
}

// start boots a node from its disk.
func (h *host) start() {
	h.life++
	h.inbox, h.scheduled, h.pausedUntil = nil, false, 0
	h.waiting = map[uint64]func(node.Reply){}
	h.role, h.commit = raft.Follower, 0
	peers := make([]raft.NodeID, len(h.w.hosts))
	for i := range peers {
		peers[i] = raft.NodeID(i + 1)
	}
	n, err := node.Open(node.Config{
		Raft: raft.Config{
			ID: h.id, Peers: peers, ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks,
			MaxEntries: h.w.plan.maxEntries, MaxInflight: h.w.plan.maxInflight,
			Seed: h.w.rng.Uint64(), Bug: h.w.opts.Bug,
		},
		SnapshotEvery: h.w.plan.snapshotEvery,
		KeepEntries:   h.w.plan.keepEntries,
		MaxSessions:   h.w.plan.maxSessions,
		OnOutput:      func(out raft.Output) { h.w.fail(h.w.checker.output(h, out)) },
	}, h.disk)
	if err != nil {
		h.failed(err)
		return
	}
	h.node = n
	s := n.Status()
	h.applied = s.Applied
	h.w.tracef("%v starts in term %d, voted for %v, snapshot at %d, log up to %d", h.id, s.Term, s.Vote, s.SnapshotIndex, s.LastIndex)
	h.tick(h.life)
}

// failed deals with an error from the disk. Losing power is part of the game,
// anything else means the node cannot live with what it wrote itself.
func (h *host) failed(err error) {
	if !errors.Is(err, crashfs.ErrPower) {
		h.w.fail(violated("recovery", "%v: %v", h.id, err))
		return
	}
	h.crash(" in the middle of a write")
}

func (h *host) crash(how string) {
	h.w.tracef("%v loses power%s", h.id, how)
	h.w.stats.Crashes++
	h.node = nil
	h.life++
	h.disk.Crash()
	life, down := h.life, 30*time.Millisecond
	if h.w.rng.IntN(2) == 0 {
		down = 1500 * time.Millisecond
	}
	h.w.after(between(h.w.rng, time.Millisecond, down), func() { h.restart(life) })
}

func (h *host) restart(life int) {
	if h.node != nil || h.life != life {
		return
	}
	if !h.w.calm && h.w.rng.IntN(10) == 0 {
		h.disk.FailAfter(1 + h.w.rng.IntN(8)) // while it is still recovering
	}
	h.start()
}

func (h *host) tick(life int) {
	h.w.after(h.tickEvery, func() {
		if h.life != life {
			return
		}
		if h.w.now >= h.pausedUntil { // a stopped process gets no ticks later
			h.input((*node.Node).Tick)
		}
		h.tick(life)
	})
}

// input hands something to the node. As in the real server, everything that
// comes in while it is busy is handled together, with one write to disk.
func (h *host) input(in func(*node.Node)) {
	h.inbox = append(h.inbox, in)
	if h.scheduled {
		return
	}
	h.scheduled = true
	life := h.life
	at := max(h.w.now+h.w.rng.Int64N(int64(h.w.plan.batchFor)+1), h.pausedUntil)
	h.w.queue.add(at, func() { h.wake(life) })
}

func (h *host) wake(life int) {
	if h.life != life {
		return
	}
	if h.w.now < h.pausedUntil {
		h.w.queue.add(h.pausedUntil, func() { h.wake(life) })
		return
	}
	defer func() {
		if p := recover(); p != nil {
			h.w.fail(violated("no panics", "%v: %v", h.id, p))
		}
	}()
	h.scheduled = false
	inbox := h.inbox
	h.inbox = nil
	for _, in := range inbox {
		in(h.node)
	}
	effects, err := h.node.Flush()
	if h.w.violation != nil {
		return
	}
	if err != nil {
		h.failed(err)
		return
	}
	s := h.node.Status()
	bigMoment := s.Role == raft.Leader && (h.role != raft.Leader || s.Commit > h.commit)
	if s.Role != h.role {
		h.w.tracef("%v is now %v in term %d, log up to %d, commit %d", h.id, s.Role, s.Term, s.LastIndex, s.Commit)
	}
	h.role, h.commit = s.Role, s.Commit
	h.w.fail(h.w.checker.step(h))
	for _, m := range effects.Messages {
		bigMoment = bigMoment || m.Type == raft.MsgVoteReply && !m.Reject
	}
	unlucky := bigMoment && !h.w.calm && h.w.rng.Float64() < h.w.plan.badLuck
	if unlucky && h.w.rng.IntN(2) == 0 {
		h.crash(" before it says anything")
		return
	}
	for _, m := range effects.Messages {
		h.w.send(h, m)
	}
	for _, r := range effects.Replies {
		if answer, ok := h.waiting[r.ID]; ok {
			delete(h.waiting, r.ID)
			answer(r)
		}
	}
	if unlucky {
		h.crash(" right after sending")
	}
}

// request arrives from a client.
func (h *host) request(c kv.Command, answer func(node.Reply)) {
	if h.node == nil {
		return
	}
	h.w.requests++
	id := h.w.requests
	h.waiting[id] = answer
	h.input(func(n *node.Node) {
		if c.Op == kv.OpGet {
			n.Read(id, c.Key)
		} else {
			n.Write(id, c)
		}
	})
}

// victim picks a node for the next fault. Leaders are the more interesting
// targets, so they get half of them.
func (w *world) victim() *host {
	if w.rng.IntN(2) == 0 {
		for _, h := range w.hosts {
			if h.node != nil && h.node.Status().Role == raft.Leader {
				return h
			}
		}
	}
	return w.hosts[w.rng.IntN(len(w.hosts))]
}

func (w *world) crashSomeone() {
	if w.rng.IntN(8) == 0 {
		w.tracef("the power goes out everywhere")
		for _, h := range w.hosts {
			if h.node != nil {
				h.crash("")
			}
		}
		return
	}
	h := w.victim()
	if h.node == nil {
		return
	}
	if w.rng.IntN(2) == 0 {
		h.disk.FailAfter(1 + w.rng.IntN(10))
	} else {
		h.crash("")
	}
}

func (w *world) pauseSomeone() {
	h := w.victim()
	if h.node == nil {
		return
	}
	w.stats.Pauses++
	d := between(w.rng, 20*time.Millisecond, time.Second)
	h.pausedUntil = w.now + int64(d)
	w.tracef("%v freezes for %v", h.id, ms(d))
}

func (w *world) partition() {
	w.heal()
	w.stats.Partitions++
	alone := w.victim().id - 1
	both, out := true, w.rng.IntN(2) == 0
	kind := w.rng.IntN(4)
	switch kind {
	case 0:
		w.tracef("n%d is cut off", alone+1)
	case 1:
		both = false
		if out {
			w.tracef("nothing from n%d gets through", alone+1)
		} else {
			w.tracef("nothing to n%d gets through", alone+1)
		}
	case 2:
		w.tracef("the network splits in two")
	case 3:
		w.tracef("some links fail in one direction")
	}
	side := w.rng.Uint64()
	for i := range w.cut {
		for j := range w.cut {
			a, b := raft.NodeID(i) == alone, raft.NodeID(j) == alone
			switch kind {
			case 0, 1:
				w.cut[i][j] = a != b && (both || a == out)
			case 2:
				w.cut[i][j] = side>>i&1 != side>>j&1
			case 3:
				w.cut[i][j] = i != j && w.rng.IntN(3) == 0
			}
		}
	}
	w.after(between(w.rng, 50*time.Millisecond, 3*time.Second), w.heal)
}

func (w *world) heal() {
	for i := range w.cut {
		if slices.Contains(w.cut[i], true) {
			w.tracef("n%d reaches everyone again", i+1)
		}
		clear(w.cut[i])
	}
}

// transfer asks the leader to step aside, sometimes for two nodes in a row. Both
// may then start an election in the same term, which hardly happens otherwise.
func (w *world) transfer() {
	h := w.victim()
	if h.node == nil || h.node.Status().Role != raft.Leader {
		return
	}
	for range 1 + w.rng.IntN(2) {
		to := w.hosts[w.rng.IntN(len(w.hosts))].id
		w.tracef("%v is asked to hand over to %v", h.id, to)
		h.input(func(n *node.Node) { _ = n.Transfer(to) }) // it may lose the lead before
	}
}

// calmDown ends all faults. From here on the cluster has to recover by itself.
func (w *world) calmDown() {
	w.tracef("all faults end")
	w.heal()
	w.calm = true
	for _, h := range w.hosts {
		h.pausedUntil = min(h.pausedUntil, w.now)
		h.disk.FailAfter(0)
		if h.node == nil {
			h.restart(h.life)
		}
	}
}
