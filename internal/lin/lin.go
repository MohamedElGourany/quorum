// Package lin decides whether what clients saw could have come from a single
// copy of the data that handles one request at a time. This property is called
// linearizability.
//
// The search is the one by Wing and Gong (1993) with the memory that Lowe
// (2017) added: try to put the operations in an order that explains every
// answer, and never explore the same set of finished operations with the same
// state twice.
//
// Unanswered operations make the search explode, because each may have happened
// at any later time or never. Most of that is pointless: an unanswered operation
// only matters if the one right after it can tell. See useless.
package lin

import (
	"math"
	"slices"
)

// Pending is the Return time of an operation whose answer never came.
const Pending = math.MaxInt64

// Operation is one request with the time it was sent and answered. Any clock
// will do, as long as it is the same one for all operations.
type Operation[T any] struct {
	Call, Return int64
	Data         T
}

// Verdict is the result of a check.
type Verdict int

const (
	Linearizable Verdict = iota
	Violation
	// Undecided means the search was given up at its limit.
	Undecided
)

func (v Verdict) String() string {
	return [...]string{"linearizable", "not linearizable", "undecided"}[v]
}

// event is the call or the return of an operation, in a list ordered by time.
type event struct {
	op         int
	ret        *event // on a call: the matching return
	prev, next *event
}

// Check looks for an order that explains all operations. step runs one
// operation in a state and reports whether the answer fits. For a pending
// operation it must accept, as there is no answer to compare.
//
// limit bounds the work, in calls of step. On a violation, best holds the
// order that explains the most answers, as positions in ops.
func Check[S comparable, T any](ops []Operation[T], initial S, step func(S, T, bool) (S, bool), limit int) (v Verdict, best []int) {
	type visited struct {
		done  string
		state S
	}
	head := events(ops)
	seen := map[visited]bool{}
	done := make(bitset, (len(ops)+7)/8)
	state := initial
	type move struct {
		call  *event
		state S
	}
	var stack []move
	// useless reports whether running op now, with the given outcome, leads
	// nowhere new. That is so if it is unanswered and changes nothing. It is also
	// so if the operation just before it is unanswered and op would have gone the
	// same way without it: then the order without that one explains as much, and
	// the search gets to it by itself.
	useless := func(op int, outcome S) bool {
		if ops[op].Return == Pending && outcome == state {
			return true
		}
		if len(stack) == 0 {
			return false
		}
		last := stack[len(stack)-1]
		if ops[last.call.op].Return != Pending {
			return false
		}
		without, ok := step(last.state, ops[op].Data, ops[op].Return == Pending)
		return ok && without == outcome
	}
	open := 0 // operations with an answer that are not explained yet
	for _, op := range ops {
		if op.Return != Pending {
			open++
		}
	}

	answered, most := open, 0
	e := head.next
	for open > 0 {
		if e.ret != nil {
			if limit--; limit < 0 {
				return Undecided, nil
			}
			pending := ops[e.op].Return == Pending
			if next, ok := step(state, ops[e.op].Data, pending); ok && !useless(e.op, next) {
				done.flip(e.op)
				if key := (visited{string(done), next}); !seen[key] {
					seen[key] = true
					stack = append(stack, move{e, state})
					state = next
					e.lift()
					if !pending {
						open--
					}
					e = head.next
					continue
				}
				done.flip(e.op)
			}
			e = e.next
			continue
		}
		// This operation was answered before anything still in the list began, so
		// it would have to come next. It does not fit: go back one step.
		if explained := answered - open; explained > most || best == nil {
			most, best = explained, best[:0]
			for _, m := range stack {
				best = append(best, m.call.op)
			}
		}
		if len(stack) == 0 {
			return Violation, best
		}
		last := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = last.state
		done.flip(last.call.op)
		last.call.unlift()
		if ops[last.call.op].Return != Pending {
			open++
		}
		e = last.call.next
	}
	return Linearizable, nil
}

// events builds the list. At equal times calls come first, which treats
// operations that touch as overlapping.
func events[T any](ops []Operation[T]) *event {
	type timed struct {
		at int64
		*event
	}
	list := make([]timed, 0, 2*len(ops))
	for i, op := range ops {
		ret := &event{op: i}
		list = append(list, timed{op.Call, &event{op: i, ret: ret}}, timed{op.Return, ret})
	}
	slices.SortStableFunc(list, func(a, b timed) int {
		switch {
		case a.at != b.at:
			if a.at < b.at {
				return -1
			}
			return 1
		case (a.ret != nil) == (b.ret != nil):
			return 0
		case a.ret != nil:
			return -1
		}
		return 1
	})
	head := &event{}
	last := head
	for _, t := range list {
		last.next, t.prev = t.event, last
		last = t.event
	}
	return head
}

// lift takes a call and its return out of the list. unlift undoes exactly the
// latest lift, for which the events still know their neighbours.
func (e *event) lift() {
	for _, x := range []*event{e, e.ret} {
		x.prev.next = x.next
		if x.next != nil {
			x.next.prev = x.prev
		}
	}
}

func (e *event) unlift() {
	for _, x := range []*event{e.ret, e} {
		x.prev.next = x
		if x.next != nil {
			x.next.prev = x
		}
	}
}

type bitset []byte

func (b bitset) flip(i int) { b[i/8] ^= 1 << (i % 8) }
