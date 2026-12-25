package kv

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/MohamedElGourany/quorum/internal/fault"
)

// run applies commands at rising indexes.
type run struct {
	*Store
	index uint64
}

func newRun(maxSessions int) *run { return &run{Store: New(maxSessions, fault.None)} }

func (r *run) do(c Command) Result {
	r.index++
	return r.Apply(r.index, c.Encode())
}

func TestCommands(t *testing.T) {
	r := newRun(10)
	for i, tc := range []struct {
		c    Command
		want Result
	}{
		{Command{Op: OpDelete, Key: "k"}, Result{}},
		{Command{Op: OpCAS, Key: "k", Expect: "", Value: "x"}, Result{Code: Mismatch}},
		{Command{Op: OpCAS, Key: "k", ExpectAbsent: true, Value: "a"}, Result{}},
		{Command{Op: OpCAS, Key: "k", ExpectAbsent: true, Value: "b"}, Result{Code: Mismatch, Found: true, Value: "a"}},
		{Command{Op: OpCAS, Key: "k", Expect: "a", Value: "b"}, Result{}},
		{Command{Op: OpCAS, Key: "k", Expect: "a", Value: "c"}, Result{Code: Mismatch, Found: true, Value: "b"}},
		{Command{Op: OpPut, Key: "k", Value: ""}, Result{}},
		{Command{Op: OpCAS, Key: "k", Expect: "", Value: "d"}, Result{}},
		{Command{Op: OpDelete, Key: "k"}, Result{Found: true}},
	} {
		if got := r.do(tc.c); got != tc.want {
			t.Errorf("%d: %v returned %+v, want %+v", i, tc.c.Op, got, tc.want)
		}
	}
	if r.Get("k").Found || r.Len() != 0 {
		t.Error("the key is still there")
	}
}

func TestRetriedWriteIsAppliedOnce(t *testing.T) {
	r := newRun(10)
	a, b := r.do(Command{Op: OpRegister}).Session, r.do(Command{Op: OpRegister}).Session
	cas := Command{Op: OpCAS, Key: "k", ExpectAbsent: true, Value: "a", Session: a, Seq: 1}
	first := r.do(cas)
	r.do(Command{Op: OpPut, Key: "k", Value: "b", Session: b, Seq: 1})
	if again := r.do(cas); again != first {
		t.Errorf("the retry returned %+v, the first attempt %+v", again, first)
	}
	if got := r.Get("k").Value; got != "b" {
		t.Errorf("k = %q: the retry overwrote a later write", got)
	}
	r.do(Command{Op: OpPut, Key: "k", Value: "c", Session: a, Seq: 2})
	if got := r.do(cas); got.Code != StaleSeq {
		t.Errorf("a very late duplicate returned %+v", got)
	}
}

func TestIdleSessionIsDropped(t *testing.T) {
	r := newRun(2)
	a, b := r.do(Command{Op: OpRegister}).Session, r.do(Command{Op: OpRegister}).Session
	r.do(Command{Op: OpPut, Key: "k", Value: "1", Session: a, Seq: 1})
	r.do(Command{Op: OpRegister})
	if got := r.do(Command{Op: OpPut, Key: "k", Value: "2", Session: b, Seq: 1}); got.Code != SessionExpired {
		t.Errorf("the idle session returned %+v", got)
	}
	if got := r.do(Command{Op: OpPut, Key: "k", Value: "3", Session: a, Seq: 2}); got.Code != OK {
		t.Errorf("the busy session returned %+v", got)
	}
}

func TestSnapshotKeepsEverything(t *testing.T) {
	r := newRun(10)
	id := r.do(Command{Op: OpRegister}).Session
	for i := range 50 {
		r.do(Command{Op: OpPut, Key: fmt.Sprint("key", i), Value: fmt.Sprint(i)})
	}
	last := Command{Op: OpDelete, Key: "key7", Session: id, Seq: 9}
	want := r.do(last)

	restored := newRun(10)
	restored.index = r.index
	if err := restored.Restore(r.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(restored.Snapshot(), r.Snapshot()) {
		t.Error("the snapshot of a restored store differs")
	}
	if got := restored.do(last); got != want {
		t.Errorf("a retry after the restore returned %+v, want %+v", got, want)
	}
	for i := range r.Snapshot() {
		if err := restored.Restore(r.Snapshot()[:i]); err == nil {
			t.Fatalf("restored from the first %d bytes", i)
		}
	}
	if restored.Get("key3").Value != "3" {
		t.Error("a failed restore changed the state")
	}
}

func TestUnreadableCommandChangesNothing(t *testing.T) {
	r := newRun(10)
	for _, b := range [][]byte{
		nil, {99}, Command{Op: OpGet}.Encode(), Command{Op: OpPut, Session: 1}.Encode(),
		append(Command{Op: OpPut, Key: "k"}.Encode(), 0),
	} {
		if got := r.Apply(1, b); got.Code != Invalid || r.Len() != 0 {
			t.Errorf("%v returned %+v", b, got)
		}
	}
}
