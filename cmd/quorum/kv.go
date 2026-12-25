package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/MohamedElGourany/quorum/client"
	"github.com/MohamedElGourany/quorum/internal/server"
)

const defaultServers = "127.0.0.1:9161,127.0.0.1:9162,127.0.0.1:9163"

// runKV handles the commands that talk to a cluster.
func runKV(name string, args []string, out io.Writer) error {
	usage := map[string]string{
		"get": "<key>", "put": "<key> <value>", "del": "<key>", "cas": "<key> <expected> <new>",
		"status": "", "transfer": "<id>",
	}[name]
	flags := flag.NewFlagSet("quorum "+name, flag.ContinueOnError)
	fallback := os.Getenv("QUORUM_SERVERS")
	if fallback == "" {
		fallback = defaultServers
	}
	servers := flags.String("servers", fallback, "replicas to talk to, also set by QUORUM_SERVERS")
	timeout := flags.Duration("timeout", 10*time.Second, "when to give up")
	absent := false
	if name == "cas" {
		flags.BoolVar(&absent, "absent", false, "write only if there is no such key: cas -absent <key> <new>")
	}
	flags.Usage = func() {
		fmt.Fprintf(flags.Output(), "usage: quorum %s [flags] %s\n\n", name, usage)
		flags.PrintDefaults()
	}
	want := len(strings.Fields(usage))
	if err := flags.Parse(args); err != nil {
		return err
	}
	if absent {
		want--
	}
	if err := checkArgs(flags, want); err != nil {
		return err
	}
	args = flags.Args()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	addrs := strings.Split(*servers, ",")
	c := client.New(addrs...)
	switch name {
	case "get":
		value, found, err := c.Get(ctx, args[0])
		if err == nil && !found {
			err = errors.New("no such key")
		}
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "%s\n", value)
		return err
	case "put":
		return c.Put(ctx, args[0], []byte(args[1]))
	case "del":
		found, err := c.Delete(ctx, args[0])
		if err == nil && !found {
			err = errors.New("no such key")
		}
		return err
	case "cas":
		return cas(ctx, c, args, absent)
	case "status":
		return status(ctx, addrs, out)
	default:
		return transfer(ctx, addrs, args[0])
	}
}

func cas(ctx context.Context, c *client.Client, args []string, absent bool) error {
	var expect *string
	if !absent {
		expect = &args[1]
	}
	swap, err := c.CompareAndSwap(ctx, args[0], expect, args[len(args)-1])
	switch {
	case err != nil || swap.Swapped:
		return err
	case swap.Binary:
		return errors.New("not written, the key holds something that is not text")
	case swap.Current == nil:
		return errors.New("not written, there is no such key")
	}
	return fmt.Errorf("not written, the key holds %q", *swap.Current)
}

func status(ctx context.Context, addrs []string, out io.Writer) error {
	fmt.Fprintf(out, "%-22s %-3s %-14s %5s %8s %8s %8s %6s\n", "address", "id", "role", "term", "commit", "applied", "snapshot", "keys")
	up := 0
	for _, addr := range addrs {
		st, err := statusOf(ctx, addr)
		if err != nil {
			fmt.Fprintf(out, "%-22s %-3s down\n", addr, "-")
			continue
		}
		up++
		fmt.Fprintf(out, "%-22s %-3d %-14s %5d %8d %8d %8d %6d\n", addr, st.ID, st.Role, st.Term, st.Commit, st.Applied, st.Snapshot, st.Keys)
	}
	if up == 0 {
		return errors.New("no replica answers")
	}
	return nil
}

func statusOf(ctx context.Context, addr string) (st server.StatusResponse, err error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	body, err := call(ctx, http.MethodGet, addr, "/v1/status")
	if err != nil {
		return st, err
	}
	return st, json.Unmarshal(body, &st)
}

// transfer asks each replica in turn. Those that do not lead pass it on.
func transfer(ctx context.Context, addrs []string, id string) error {
	var failed error
	for _, addr := range addrs {
		_, err := call(ctx, http.MethodPost, addr, "/v1/transfer/"+id)
		if err == nil {
			return nil
		}
		failed = errors.Join(failed, err)
	}
	return failed
}

func call(ctx context.Context, method, addr, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode >= 300 {
		err = fmt.Errorf("%s: %s", addr, strings.TrimSpace(string(body)))
	}
	return body, err
}
