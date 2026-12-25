package lin

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/MohamedElGourany/quorum/internal/kv"
)

const plenty = 1_000_000

func put(value string, call, ret int64) Operation[KVOp] {
	return Operation[KVOp]{Call: call, Return: ret, Data: KVOp{Command: kv.Command{Op: kv.OpPut, Key: "k", Value: value}}}
}

func get(value string, call, ret int64) Operation[KVOp] {
	return Operation[KVOp]{Call: call, Return: ret, Data: KVOp{
		Command: kv.Command{Op: kv.OpGet, Key: "k"}, Result: kv.Result{Found: value != "", Value: value},
	}}
}

func cas(expect, value string, r kv.Result, call, ret int64) Operation[KVOp] {
	return Operation[KVOp]{Call: call, Return: ret, Data: KVOp{
		Command: kv.Command{Op: kv.OpCAS, Key: "k", Expect: expect, Value: value}, Result: r,
	}}
}

func TestKnownHistories(t *testing.T) {
	swapped, sawB := kv.Result{}, kv.Result{Code: kv.Mismatch, Found: true, Value: "b"}
	for _, tc := range []struct {
		name string
		h    History
		want Verdict
	}{
		{"empty", nil, Linearizable},
		{"one after the other", History{put("a", 0, 1), get("a", 2, 3)}, Linearizable},
		{"stale read", History{put("a", 0, 1), put("b", 2, 3), get("a", 4, 5)}, Violation},
		{"read of nothing after a write", History{put("a", 0, 1), get("", 2, 3)}, Violation},
		{"overlap allows either value", History{put("a", 0, 1), put("b", 2, 9), get("a", 3, 4), get("b", 5, 6)}, Linearizable},
		{"but not going back", History{put("a", 0, 1), put("b", 2, 9), get("b", 3, 4), get("a", 5, 6)}, Violation},
		{"touching counts as overlapping", History{put("a", 0, 5), get("", 5, 6)}, Linearizable},
		{"unanswered write took effect", History{put("a", 0, Pending), get("", 1, 2), get("a", 3, 4)}, Linearizable},
		{"unanswered write never took effect", History{put("a", 0, Pending), get("", 1, 2), get("", 3, 4)}, Linearizable},
		{"unanswered write is not undone", History{put("a", 0, Pending), get("a", 1, 2), get("", 3, 4)}, Violation},
		{"value nobody wrote", History{put("a", 0, 1), get("z", 0, 1)}, Violation},
		{"two swaps from the same value", History{put("a", 0, 1), cas("a", "b", swapped, 2, 5), cas("a", "c", swapped, 2, 5)}, Violation},
		{"one swap loses", History{put("a", 0, 1), cas("a", "b", swapped, 2, 5), cas("a", "c", sawB, 2, 5)}, Linearizable},
		{"write applied twice", History{put("a", 0, 3), put("b", 4, 5), get("b", 6, 7), get("a", 8, 9)}, Violation},
	} {
		if got := CheckKV(tc.h, plenty); got.Verdict != tc.want {
			t.Errorf("%s: %v, want %v\n%s", tc.name, got.Verdict, tc.want, got.Explanation)
		}
	}
}

func TestKeysAreIndependent(t *testing.T) {
	h := History{put("a", 0, 1), get("a", 2, 3)}
	h[1].Data.Command.Key = "other"
	if got := CheckKV(h, plenty); got.Verdict != Violation || got.Key != "other" {
		t.Errorf("got %v for key %q", got.Verdict, got.Key)
	}
}

func TestManyUnansweredWrites(t *testing.T) {
	h := History{put("a", 0, 1)}
	for i := range int64(40) {
		h = append(h, put(string(rune('A'+i)), 2+i, Pending), get("a", 2+i, 3+i))
	}
	if got := CheckKV(h, 50_000); got.Verdict != Linearizable {
		t.Errorf("got %v", got.Verdict)
	}
	h = append(h, get("gone", 100, 101))
	if got := CheckKV(h, 50_000); got.Verdict != Violation {
		t.Errorf("got %v", got.Verdict)
	}
}

func TestLimit(t *testing.T) {
	var h History
	for range 12 {
		h = append(h, put("a", 0, 100))
	}
	h = append(h, get("never", 101, 102))
	if got := CheckKV(h, 50); got.Verdict != Undecided {
		t.Errorf("got %v", got.Verdict)
	}
	if got := CheckKV(h, 1<<30); got.Verdict != Violation {
		t.Errorf("got %v with enough time", got.Verdict)
	}
}

func TestExplanationNamesTheProblem(t *testing.T) {
	got := CheckKV(History{put("a", 0, 1e9), put("b", 2e9, 3e9), get("a", 4e9, 5e9)}, plenty).Explanation
	for _, want := range []string{"2 of 3", `now the key holds "b"`, `get(k) = "a"`} {
		if !strings.Contains(got, want) {
			t.Errorf("%q is missing in:\n%s", want, got)
		}
	}
}

// simple is a checker that tries every order. It is slow and hard to get wrong.
func simple(h History, state register) bool {
	first, open := int64(Pending), false
	for _, op := range h {
		first = min(first, op.Return)
		open = open || op.Return != Pending
	}
	if !open {
		return true
	}
	for i, op := range h {
		if op.Call > first {
			continue // something had finished before this began
		}
		if next, ok := stepKV(state, op.Data, op.Return == Pending); ok {
			rest := append(append(History{}, h[:i]...), h[i+1:]...)
			if simple(rest, next) {
				return true
			}
		}
	}
	return false
}

func TestAgreesWithTryingEveryOrder(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	values := []string{"a", "b"}
	count := map[Verdict]int{}
	for range 60_000 {
		var h History
		for range 1 + rng.IntN(6) {
			call := int64(rng.IntN(10))
			ret := call + 1 + int64(rng.IntN(5))
			if rng.IntN(3) == 0 {
				ret = Pending
			}
			r := kv.Result{Code: kv.Code(rng.IntN(2))}
			if r.Found = rng.IntN(3) > 0; r.Found {
				r.Value = values[rng.IntN(2)]
			}
			h = append(h, Operation[KVOp]{Call: call, Return: ret, Data: KVOp{Result: r, Command: kv.Command{
				Op: []kv.Op{kv.OpGet, kv.OpPut, kv.OpCAS, kv.OpDelete}[rng.IntN(4)], Key: "k",
				Value: values[rng.IntN(2)], Expect: values[rng.IntN(2)], ExpectAbsent: rng.IntN(3) == 0,
			}}})
		}
		want := Violation
		if simple(h, register{}) {
			want = Linearizable
		}
		got := CheckKV(h, plenty)
		count[got.Verdict]++
		if got.Verdict != want {
			t.Fatalf("got %v, want %v for %+v", got.Verdict, want, h)
		}
	}
	if count[Linearizable] < 5000 || count[Violation] < 5000 {
		t.Errorf("the random histories are lopsided: %v", count)
	}
}
