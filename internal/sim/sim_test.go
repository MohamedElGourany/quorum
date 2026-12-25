package sim

import (
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/MohamedElGourany/quorum/internal/crashfs"
	"github.com/MohamedElGourany/quorum/internal/fault"
	"github.com/MohamedElGourany/quorum/internal/node"
	"github.com/MohamedElGourany/quorum/raft"
)

func TestCorrectClustersKeepTheirPromises(t *testing.T) {
	count := 400
	if testing.Short() {
		count = 50
	}
	s := Explore(Search{From: 1, Count: count, Workers: 2})
	if s.First != nil {
		t.Fatal(Report(*s.First, fault.None, 60))
	}
	st := s.Stats
	if st.Elections < 2*count || st.Crashes < 2*count || st.Partitions < count || st.Commits < 20*count || st.Operations < 20*count {
		t.Errorf("too little happened in %d runs: %+v", count, st)
	}
	if st.Undecided > count/100 {
		t.Errorf("%d of %d histories could not be checked", st.Undecided, count)
	}
}

// knownToFail holds, for the mistakes that few seeds show, one that does. It only
// saves time: after a change that shifts the random numbers, the test searches on
// from there.
var knownToFail = map[fault.Bug]uint64{
	fault.ForgetVote:    2356,
	fault.CommitOldTerm: 31,
}

func TestFindsEveryBug(t *testing.T) {
	for _, bug := range fault.All() {
		t.Run(bug.String(), func(t *testing.T) {
			s := Explore(Search{From: max(1, knownToFail[bug]), Count: 10_000, Workers: 2, Bug: bug})
			if s.First == nil {
				t.Fatalf("%d seeds and no violation", s.Runs)
			}
			t.Logf("seed %d breaks %s", s.First.Seed, s.First.Violation.Rule)
			if r := Run(Options{Seed: s.First.Seed}); r.Violation != nil {
				t.Errorf("the same seed fails without the bug: %+v", r.Violation)
			}
		})
	}
}

func TestSeedDecidesEverything(t *testing.T) {
	trace := func(seed uint64, bug fault.Bug) (lines []string, r Result) {
		r = Run(Options{Seed: seed, Bug: bug, Trace: func(_ int64, line string) { lines = append(lines, line) }})
		return lines, r
	}
	for seed := range uint64(20) {
		first, a := trace(seed, fault.None)
		second, b := trace(seed, fault.None)
		if !slices.Equal(first, second) || !reflect.DeepEqual(a, b) {
			t.Fatalf("seed %d ran differently the second time", seed)
		}
		if silent := Run(Options{Seed: seed}); !reflect.DeepEqual(silent, a) {
			t.Fatalf("seed %d runs differently without a trace", seed)
		}
	}
}

func TestReportTellsTheStory(t *testing.T) {
	s := Explore(Search{From: 1, Count: 1000, Workers: 2, Bug: fault.StaleLeaderRead})
	if s.First == nil {
		t.Fatal("nothing found")
	}
	report := Report(*s.First, fault.StaleLeaderRead, 30)
	for _, want := range []string{"breaks linearizability", "none of these can come next", "get(", "lines after this"} {
		if !strings.Contains(report, want) {
			t.Errorf("%q is missing in:\n%s", want, report)
		}
	}
}

// None of the bugs breaks log matching alone, so this part of the checker gets a
// test of its own.
func TestCheckerSeesLogsThatDoNotMatch(t *testing.T) {
	n, err := node.Open(node.Config{Raft: raft.Config{
		ID: 1, Peers: []raft.NodeID{1, 2}, ElectionTicks: 10, HeartbeatTicks: 1,
	}}, crashfs.New(rand.New(rand.NewPCG(1, 1))))
	if err != nil {
		t.Fatal(err)
	}
	entry := raft.Entry{Index: 1, Term: 1, Kind: raft.EntryCommand, Data: []byte("a")}
	other := entry
	other.Data = []byte("b")
	c, h := newChecker(), &host{id: 1, node: n}
	if v := c.output(h, raft.Output{Entries: []raft.Entry{entry}}); v != nil {
		t.Fatalf("complains about the first entry: %+v", v)
	}
	if v := c.output(h, raft.Output{Entries: []raft.Entry{entry}}); v != nil {
		t.Errorf("complains about an equal entry: %+v", v)
	}
	if v := c.output(h, raft.Output{Entries: []raft.Entry{other}}); v == nil || v.Rule != "log matching" {
		t.Errorf("got %+v for a different entry at the same place", v)
	}
}
