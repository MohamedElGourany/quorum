// Command quorum runs a replicated key-value store, talks to it, and simulates
// clusters of it to look for bugs.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

const usage = `usage: quorum <command> [flags] [arguments]

  serve      run one replica
  get, put, del, cas
             read and write keys
  status     show what each replica thinks
  transfer   hand leadership to another replica
  sim        simulate clusters under faults and check that they keep their promises

quorum <command> -h lists the flags of a command.
`

func main() {
	err := run(os.Args[1:])
	switch {
	case err == nil, errors.Is(err, flag.ErrHelp):
	case errors.Is(err, errFailed):
		os.Exit(1)
	default:
		fmt.Fprintln(os.Stderr, "quorum:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		return errFailed
	}
	name, args := args[0], args[1:]
	switch name {
	case "serve":
		return runServe(args)
	case "get", "put", "del", "cas", "status", "transfer":
		return runKV(name, args, os.Stdout)
	case "sim":
		return runSim(args, os.Stdout, terminal(os.Stderr))
	case "help", "-h", "--help":
		fmt.Print(usage)
		return nil
	}
	return fmt.Errorf("there is no command %q, see quorum help", name)
}

// checkArgs insists on the right number of arguments behind the flags.
func checkArgs(flags *flag.FlagSet, want int) error {
	if flags.NArg() != want {
		flags.Usage()
		return fmt.Errorf("expected %d arguments, got %d", want, flags.NArg())
	}
	return nil
}

// terminal returns f if a person is watching it, and nil otherwise.
func terminal(f *os.File) io.Writer {
	if info, err := f.Stat(); err != nil || info.Mode()&os.ModeCharDevice == 0 {
		return nil
	}
	return f
}
