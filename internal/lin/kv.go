package lin

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/MohamedElGourany/quorum/internal/kv"
)

// KVOp is one client request to the key-value store and its answer.
type KVOp struct {
	Client  int
	Command kv.Command
	Result  kv.Result
}

// History is what all clients did, in any order.
type History []Operation[KVOp]

// register is the state of one key.
type register struct {
	found bool
	value string
}

func stepKV(s register, op KVOp, pending bool) (register, bool) {
	c, r := op.Command, op.Result
	switch c.Op {
	case kv.OpGet:
		return s, pending || r.Found == s.found && r.Value == s.value
	case kv.OpPut:
		return register{true, c.Value}, true
	case kv.OpDelete:
		return register{}, pending || r.Found == s.found
	case kv.OpCAS:
		if s.found == !c.ExpectAbsent && (c.ExpectAbsent || s.value == c.Expect) {
			return register{true, c.Value}, pending || r.Code == kv.OK
		}
		return s, pending || r.Code == kv.Mismatch && r.Found == s.found && r.Value == s.value
	}
	panic(fmt.Sprintf("lin: %v does not belong in a history", c.Op))
}

// KVReport is the result of CheckKV. Key and Explanation are set unless the
// history is linearizable.
type KVReport struct {
	Verdict     Verdict
	Key         string
	Explanation string
	// Stuck is the time of the answer that cannot be explained.
	Stuck int64
}

// CheckKV checks each key by itself. That is enough: a history is linearizable
// exactly if the part about each object is (Herlihy and Wing, 1990).
func CheckKV(h History, limitPerKey int) KVReport {
	keys := map[string]History{}
	for _, op := range h {
		k := op.Data.Command.Key
		keys[k] = append(keys[k], op)
	}
	worst := KVReport{}
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		ops := keys[key]
		slices.SortStableFunc(ops, func(a, b Operation[KVOp]) int { return int(min(1, max(-1, a.Call-b.Call))) })
		v, best := Check(ops, register{}, stepKV, limitPerKey)
		switch v {
		case Violation:
			text, stuck := explain(ops, best)
			return KVReport{Verdict: v, Key: key, Explanation: text, Stuck: stuck}
		case Undecided:
			worst = KVReport{Verdict: v, Key: key, Explanation: fmt.Sprintf("gave up on %d operations", len(ops))}
		}
	}
	return worst
}

// explain shows where the best order got stuck, and when that was.
func explain(ops History, best []int) (text string, stuck int64) {
	var b strings.Builder
	state := register{}
	const context = 6
	fmt.Fprintf(&b, "the best order gets through %d of %d operations and then has no way on:\n", len(best), len(ops))
	if skipped := len(best) - context; skipped > 0 {
		fmt.Fprintf(&b, "  ... %d earlier\n", skipped)
	}
	placed := make(map[int]bool, len(best))
	for i, op := range best {
		placed[op] = true
		state, _ = stepKV(state, ops[op].Data, ops[op].Return == Pending)
		if i >= len(best)-context {
			fmt.Fprintf(&b, "  %s\n", describe(ops[op]))
		}
	}
	if state.found {
		fmt.Fprintf(&b, "now the key holds %q, and none of these can come next:\n", state.value)
	} else {
		fmt.Fprint(&b, "now the key holds nothing, and none of these can come next:\n")
	}
	// Only operations that began before the first open answer are candidates.
	stuck = Pending
	for i, op := range ops {
		if !placed[i] {
			stuck = min(stuck, op.Return)
		}
	}
	for i, op := range ops {
		if !placed[i] && op.Call <= stuck && op.Return != Pending {
			fmt.Fprintf(&b, "  %s\n", describe(op))
		}
	}
	return strings.TrimSuffix(b.String(), "\n"), stuck
}

func describe(op Operation[KVOp]) string {
	when := fmt.Sprintf("%.6fs - %.6fs", seconds(op.Call), seconds(op.Return))
	if op.Return == Pending {
		when = fmt.Sprintf("%.6fs - no answer", seconds(op.Call))
	}
	return fmt.Sprintf("%-23s  client %d  %s", when, op.Data.Client, op.Data.Text(op.Return != Pending))
}

// seconds converts from nanoseconds.
func seconds(ns int64) float64 { return float64(ns) / 1e9 }

// Text writes the operation as a call, with its answer if there is one.
func (op KVOp) Text(answered bool) string {
	c, r := op.Command, op.Result
	var call, answer string
	seen := "nothing"
	if r.Found {
		seen = fmt.Sprintf("%q", r.Value)
	}
	switch c.Op {
	case kv.OpGet:
		call, answer = fmt.Sprintf("get(%s)", c.Key), seen
	case kv.OpPut:
		call, answer = fmt.Sprintf("put(%s, %q)", c.Key, c.Value), "ok"
	case kv.OpDelete:
		call, answer = fmt.Sprintf("delete(%s)", c.Key), fmt.Sprintf("found = %v", r.Found)
	case kv.OpCAS:
		expect := fmt.Sprintf("%q", c.Expect)
		if c.ExpectAbsent {
			expect = "nothing"
		}
		call, answer = fmt.Sprintf("cas(%s, %s -> %q)", c.Key, expect, c.Value), "ok"
		if r.Code == kv.Mismatch {
			answer = "found " + seen
		}
	default:
		call, answer = c.Op.String(), r.Code.String()
	}
	if !answered {
		return call
	}
	return call + " = " + answer
}
