package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"runtime"
	"time"

	"github.com/MohamedElGourany/quorum/internal/fault"
	"github.com/MohamedElGourany/quorum/internal/sim"
)

var errFailed = errors.New("") // everything has been said already

func runSim(args []string, out, progress io.Writer) error {
	flags := flag.NewFlagSet("quorum sim", flag.ContinueOnError)
	seeds := flags.Int("seeds", 1000, "how many seeds to run")
	from := flags.Uint64("from", 1, "the first seed")
	seed := flags.Uint64("seed", 0, "replay this one seed")
	verbose := flags.Bool("v", false, "with -seed, print the whole trace")
	bugName := flags.String("bug", "none", "switch on a deliberate mistake, or \"all\" to try them one after the other")
	workers := flags.Int("workers", runtime.NumCPU(), "how many clusters to simulate at once")
	lines := flags.Int("lines", 40, "how much of the trace to show after a failure")
	flags.Usage = func() {
		fmt.Fprint(flags.Output(), "usage: quorum sim [flags]\n\n")
		flags.PrintDefaults()
		fmt.Fprint(flags.Output(), "\nmistakes for -bug:\n")
		for _, b := range fault.All() {
			fmt.Fprintf(flags.Output(), "  %-26s %s\n", b, b.What())
		}
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if err := checkArgs(flags, 0); err != nil {
		return err
	}
	if *bugName == "all" {
		return tryBugs(*from, *seeds, *workers, out, progress)
	}
	bug, err := fault.Parse(*bugName)
	if err != nil {
		return err
	}
	if *seed != 0 {
		return replay(*seed, bug, *verbose, *lines, out)
	}

	start := time.Now()
	s := sim.Explore(sim.Search{From: *from, Count: *seeds, Bug: bug, Workers: *workers, Progress: counter(progress, *seeds)})
	if s.First != nil {
		fmt.Fprint(out, sim.Report(*s.First, bug, *lines))
		again := fmt.Sprintf("quorum sim -seed %d", s.First.Seed)
		if bug != fault.None {
			again += " -bug " + bug.String()
		}
		fmt.Fprintf(out, "\nfound after %d seeds. The whole story: %s -v\n", s.Runs, again)
		return errFailed
	}
	fmt.Fprintf(out, "%d seeds, no violation, in %v\n\n", s.Runs, time.Since(start).Round(time.Second/10))
	st := s.Stats
	for _, line := range []struct {
		n    int
		what string
	}{
		{st.Messages, "messages between nodes"}, {st.Elections, "elections won"}, {st.Crashes, "power failures"},
		{st.Partitions, "network partitions"}, {st.Pauses, "frozen nodes"}, {st.Snapshots, "snapshots sent"},
		{st.Commits, "entries committed"}, {st.Operations, "client operations checked"},
	} {
		fmt.Fprintf(out, "%12d  %s\n", line.n, line.what)
	}
	fmt.Fprintf(out, "%12s  of simulated time\n", st.Simulated.Round(time.Minute))
	if st.Undecided > 0 {
		fmt.Fprintf(out, "\n%d histories were too tangled to check in reasonable time\n", st.Undecided)
	}
	return nil
}

func replay(seed uint64, bug fault.Bug, verbose bool, lines int, out io.Writer) error {
	opts := sim.Options{Seed: seed, Bug: bug}
	if verbose {
		opts.Trace = func(_ int64, line string) { fmt.Fprintln(out, line) }
	}
	r := sim.Run(opts)
	switch {
	case r.Violation == nil:
		fmt.Fprintf(out, "seed %d keeps every promise\n\n%s\n", seed, r.Plan)
		return nil
	case verbose:
		fmt.Fprintf(out, "\nseed %d breaks %s\n\n%s\n\n%s\n", seed, r.Violation.Rule, r.Violation.Detail, r.Plan)
	default:
		fmt.Fprint(out, sim.Report(r, bug, lines))
	}
	return errFailed
}

// tryBugs measures how good the simulator is at finding each mistake.
func tryBugs(from uint64, seeds, workers int, out, progress io.Writer) error {
	fmt.Fprintf(out, "%-26s %10s %15s  %s\n", "mistake", "first seed", "failing seeds", "first noticed as")
	missed := 0
	for _, bug := range fault.All() {
		s := sim.Explore(sim.Search{
			From: from, Count: seeds, Bug: bug, Workers: workers, KeepGoing: true, Progress: counter(progress, seeds),
		})
		if s.First == nil {
			missed++
			fmt.Fprintf(out, "%-26s %10s %15s\n", bug, "-", fmt.Sprintf("0 of %d", s.Runs))
			continue
		}
		fmt.Fprintf(out, "%-26s %10d %15s  %s\n", bug, s.First.Seed, fmt.Sprintf("%d of %d", s.Failures, s.Runs), s.First.Violation.Rule)
	}
	if missed > 0 {
		return fmt.Errorf("%d mistakes were not found", missed)
	}
	return nil
}

// counter shows progress on a terminal line that is overwritten.
func counter(w io.Writer, total int) func(int) {
	if w == nil {
		return nil
	}
	return func(done int) {
		if done == total {
			fmt.Fprint(w, "\r\x1b[K")
		} else if done%50 == 0 {
			fmt.Fprintf(w, "\r%d of %d", done, total)
		}
	}
}
