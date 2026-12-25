package sim

import "container/heap"

// event is something that happens at a point in simulated time.
type event struct {
	at  int64
	seq uint64 // order of creation, to break ties the same way every time
	run func()
}

type eventQueue struct {
	events []event
	seq    uint64
}

func (q *eventQueue) add(at int64, run func()) {
	q.seq++
	heap.Push(q, event{at, q.seq, run})
}

func (q *eventQueue) next() event { return heap.Pop(q).(event) }

// The rest is what container/heap asks for.

func (q *eventQueue) Len() int { return len(q.events) }
func (q *eventQueue) Less(i, j int) bool {
	a, b := q.events[i], q.events[j]
	return a.at < b.at || a.at == b.at && a.seq < b.seq
}
func (q *eventQueue) Swap(i, j int) { q.events[i], q.events[j] = q.events[j], q.events[i] }
func (q *eventQueue) Push(x any)    { q.events = append(q.events, x.(event)) }
func (q *eventQueue) Pop() any {
	last := len(q.events) - 1
	e := q.events[last]
	q.events[last] = event{}
	q.events = q.events[:last]
	return e
}
