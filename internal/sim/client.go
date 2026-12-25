package sim

import (
	"fmt"
	"time"

	"github.com/MohamedElGourany/quorum/internal/kv"
	"github.com/MohamedElGourany/quorum/internal/lin"
	"github.com/MohamedElGourany/quorum/internal/node"
	"github.com/MohamedElGourany/quorum/raft"
)

// client sends one request at a time and writes down what it saw. Like a real
// one it does not know which node leads, tries again when no answer comes, and
// sometimes gives up.
type client struct {
	w  *world
	id int
	// Clients without sessions are like someone using curl. They never repeat a
	// write that may have been carried out.
	useSession   bool
	session, seq uint64
	target       *host
	// op is the current request. serial and attempt tell its answers from late
	// ones and from those to other attempts.
	op      kv.Command
	call    int64
	serial  int
	attempt int
	busy    bool
	// seen is the last known content of each key, to make swaps that can work.
	seen []kv.Result
	// final counts the keys read after the faults stopped.
	final int
}

func newClient(w *world, id int) *client {
	return &client{
		w: w, id: id, useSession: w.rng.IntN(5) > 0,
		target: w.hosts[w.rng.IntN(len(w.hosts))], seen: make([]kv.Result, w.plan.keys),
	}
}

func (c *client) idle() bool { return !c.busy && c.final == c.w.plan.keys }

// next begins a new request.
func (c *client) next() {
	rng := c.w.rng
	switch {
	case c.w.calm:
		if c.final == c.w.plan.keys {
			return
		}
		c.op = kv.Command{Op: kv.OpGet, Key: keyName(c.final)}
		c.final++
	case c.useSession && c.session == 0:
		c.op = kv.Command{Op: kv.OpRegister}
	default:
		key := rng.IntN(c.w.plan.keys)
		c.op = kv.Command{Key: keyName(key)}
		switch dice := rng.IntN(10); {
		case dice < 4:
			c.op.Op = kv.OpGet
		case dice < 7:
			c.op.Op = kv.OpPut
		case dice < 9:
			c.op.Op = kv.OpCAS
			c.op.Expect, c.op.ExpectAbsent = c.seen[key].Value, !c.seen[key].Found
		default:
			c.op.Op = kv.OpDelete
		}
		if c.op.Op == kv.OpPut || c.op.Op == kv.OpCAS {
			c.op.Value = fmt.Sprintf("%d.%d", c.id, c.serial+1) // no two writes are alike
		}
		if c.op.Op != kv.OpGet && c.useSession {
			c.seq++
			c.op.Session, c.op.Seq = c.session, c.seq
		}
	}
	c.serial++
	c.busy = true
	c.call = c.w.now
	c.w.tracef("client %d  %s", c.id, c.text(kv.Result{}, false))
	c.send()
}

func keyName(i int) string { return string(rune('a' + i)) }

func (c *client) text(r kv.Result, answered bool) string {
	return lin.KVOp{Command: c.op, Result: r}.Text(answered)
}

func (c *client) repeatable() bool {
	return c.op.Op == kv.OpGet || c.op.Op == kv.OpRegister || c.op.Session != 0
}

func (c *client) send() {
	c.attempt++
	serial, attempt, op, target := c.serial, c.attempt, c.op, c.target
	c.w.network(c.repeatable(), func() {
		target.request(op, func(r node.Reply) {
			leader := target.node.Status().Leader
			c.w.network(true, func() { c.receive(serial, attempt, r, leader) })
		})
	})
	patience := between(c.w.rng, 100*time.Millisecond, 600*time.Millisecond)
	c.w.after(patience, func() {
		if c.serial != serial || c.attempt != attempt || !c.busy {
			return
		}
		if !c.repeatable() || !c.w.calm && c.w.rng.IntN(20) == 0 {
			c.giveUp()
			return
		}
		c.target = c.w.hosts[c.w.rng.IntN(len(c.w.hosts))]
		c.send()
	})
}

func (c *client) receive(serial, attempt int, r node.Reply, leader raft.NodeID) {
	if serial != c.serial || !c.busy {
		return // for a request that is over
	}
	if r.Err != nil {
		if attempt != c.attempt {
			return // another attempt is already on its way
		}
		if r.Err == node.ErrUnknown && !c.repeatable() {
			c.giveUp()
			return
		}
		c.target = c.w.hosts[c.w.rng.IntN(len(c.w.hosts))]
		if leader != raft.None {
			c.target = c.w.hosts[leader-1]
		}
		c.attempt++ // stops the timer of the old attempt
		c.w.after(between(c.w.rng, 0, 40*time.Millisecond), func() {
			if serial == c.serial && c.busy { // or the answer to an earlier attempt came
				c.send()
			}
		})
		return
	}
	switch r.Result.Code {
	case kv.SessionExpired:
		c.giveUp()
		return
	case kv.StaleSeq, kv.Invalid:
		c.w.fail(violated("client sessions", "client %d got %q for %s", c.id, r.Result.Code, c.text(r.Result, false)))
		return
	}
	c.w.tracef("client %d  %s", c.id, c.text(r.Result, true))
	if c.op.Op == kv.OpRegister {
		c.session, c.seq = r.Result.Session, 0
	} else {
		c.record(c.w.now, r.Result)
	}
	c.finish()
}

// giveUp leaves the outcome open. A client that forgets a request needs a new
// session, just like one that restarts.
func (c *client) giveUp() {
	c.w.tracef("client %d  gives up on %s", c.id, c.text(kv.Result{}, false))
	if c.op.Op != kv.OpRegister && c.op.Op != kv.OpGet {
		c.record(lin.Pending, kv.Result{})
	}
	c.session = 0
	c.finish()
}

func (c *client) record(ret int64, r kv.Result) {
	c.w.stats.Operations++
	c.w.history = append(c.w.history, lin.Operation[lin.KVOp]{
		Call: c.call, Return: ret, Data: lin.KVOp{Client: c.id, Command: c.op, Result: r},
	})
	if ret == lin.Pending {
		return
	}
	key := &c.seen[c.op.Key[0]-'a']
	switch {
	case c.op.Op == kv.OpDelete:
		*key = kv.Result{}
	case c.op.Op == kv.OpGet || r.Code == kv.Mismatch:
		*key = kv.Result{Found: r.Found, Value: r.Value}
	default:
		*key = kv.Result{Found: true, Value: c.op.Value}
	}
}

func (c *client) finish() {
	c.busy = false
	c.w.after(between(c.w.rng, 0, c.w.plan.thinkFor), c.next)
}
