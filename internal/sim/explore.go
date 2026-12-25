package sim

import (
	"fmt"
	"strings"
	"sync"

	"github.com/MohamedElGourany/quorum/internal/fault"
)

// Summary is the outcome of many runs.
type Summary struct {
	// Runs is the number of seeds tried. If the search stopped at a failure, it
	// counts up to and including that seed.
	Runs     int
	Failures int
	Stats    Stats
	// First is the failure with the lowest seed, if there is one.
	First *Result
}

// Search says which seeds to run.
type Search struct {
	From  uint64
	Count int
	Bug   fault.Bug
	// KeepGoing runs all seeds even if some fail.
	KeepGoing bool
	Workers   int
	// Progress, if set, is told how many runs are done.
	Progress func(done int)
}

// Explore runs many seeds in parallel. How the work is spread has no influence
// on the outcome.
func Explore(s Search) Summary {
	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		started int
		summary Summary
	)
	take := func() (seed uint64, ok bool) {
		mu.Lock()
		defer mu.Unlock()
		if started == s.Count || summary.First != nil && !s.KeepGoing {
			return 0, false
		}
		started++
		return s.From + uint64(started-1), true
	}
	finish := func(r Result) {
		mu.Lock()
		defer mu.Unlock()
		summary.Runs++
		summary.Stats.add(r.Stats)
		if r.Violation != nil {
			summary.Failures++
			if summary.First == nil || r.Seed < summary.First.Seed {
				summary.First = &r
			}
		}
		if s.Progress != nil {
			s.Progress(summary.Runs)
		}
	}
	for range max(1, s.Workers) {
		wg.Go(func() {
			for {
				seed, ok := take()
				if !ok {
					return
				}
				finish(Run(Options{Seed: seed, Bug: s.Bug}))
			}
		})
	}
	wg.Wait()
	if summary.First != nil && !s.KeepGoing {
		// Seeds are handed out in order, so every lower one has finished as well.
		// A worker may have failed at a higher one meanwhile, which does not count.
		summary.Runs = int(summary.First.Seed-s.From) + 1
		summary.Failures = 1
	}
	return summary
}

// Report runs a failed seed again and describes what happened, ending with the
// last lines of the trace.
func Report(r Result, bug fault.Bug, lines int) string {
	var trace []string
	again := Run(Options{Seed: r.Seed, Bug: bug, Trace: func(line string) { trace = append(trace, line) }})
	var b strings.Builder
	fmt.Fprintf(&b, "seed %d breaks %s\n\n%s\n\n%s\n", r.Seed, r.Violation.Rule, r.Violation.Detail, r.Plan)
	if again.Violation == nil || *again.Violation != *r.Violation {
		b.WriteString("\nThe second run went differently. The simulator is broken: a seed must decide everything.\n")
		return b.String()
	}
	if skipped := len(trace) - lines; skipped > 0 {
		fmt.Fprintf(&b, "\n... %d lines before this\n", skipped)
		trace = trace[skipped:]
	} else {
		b.WriteByte('\n')
	}
	for _, line := range trace {
		fmt.Fprintf(&b, "%s\n", line)
	}
	return b.String()
}
