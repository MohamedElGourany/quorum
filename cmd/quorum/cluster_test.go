//go:build unix

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/MohamedElGourany/quorum/internal/server"
)

// cluster is a set of real processes on this machine.
type cluster struct {
	t         *testing.T
	binary    string
	dir       string
	peers     string
	addrs     []string
	processes []*exec.Cmd // nil while a replica is down
	flags     []string
}

func startCluster(t *testing.T, size int, flags ...string) *cluster {
	t.Helper()
	c := &cluster{t: t, dir: t.TempDir(), processes: make([]*exec.Cmd, size), flags: flags}
	c.binary = filepath.Join(c.dir, "quorum")
	build := []string{"build", "-o", c.binary}
	if raceEnabled {
		build = append(build, "-race")
	}
	if out, err := exec.Command("go", append(build, ".")...).CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	var peers []string
	for i := range size {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close() // held until all are known, so that they differ
		c.addrs = append(c.addrs, l.Addr().String())
		peers = append(peers, fmt.Sprintf("%d=%s", i+1, l.Addr()))
	}
	c.peers = strings.Join(peers, ",")
	t.Cleanup(func() {
		for i := range c.processes {
			c.kill(i)
		}
		if t.Failed() {
			for i := range c.processes {
				log, _ := os.ReadFile(c.logFile(i))
				t.Logf("log of replica %d:\n%s", i+1, log)
			}
		}
	})
	return c
}

func (c *cluster) logFile(i int) string { return filepath.Join(c.dir, fmt.Sprint("log", i+1)) }

func (c *cluster) start(replicas ...int) {
	c.t.Helper()
	for _, i := range replicas {
		log, err := os.OpenFile(c.logFile(i), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			c.t.Fatal(err)
		}
		args := append([]string{"serve", "-id", fmt.Sprint(i + 1), "-peers", c.peers, "-dir", filepath.Join(c.dir, fmt.Sprint(i+1))}, c.flags...)
		p := exec.Command(c.binary, args...)
		p.Stderr = log
		err = p.Start()
		log.Close()
		if err != nil {
			c.t.Fatal(err)
		}
		c.processes[i] = p
	}
}

// kill ends a replica the hard way, without a chance to clean up.
func (c *cluster) kill(i int) {
	if p := c.processes[i]; p != nil {
		_ = p.Process.Kill()
		_ = p.Wait()
		c.processes[i] = nil
	}
}

func (c *cluster) signal(i int, s syscall.Signal) {
	c.t.Helper()
	if err := c.processes[i].Process.Signal(s); err != nil {
		c.t.Error(err)
	}
}

// leader waits until some replica leads and returns its position.
func (c *cluster) leader() int {
	c.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		best, term := -1, uint64(0)
		for i, addr := range c.addrs {
			if st, err := statusOf(context.Background(), addr); err == nil && st.Role == "leader" && st.Term > term {
				best, term = i, st.Term
			}
		}
		if best >= 0 {
			return best
		}
	}
	c.t.Fatal("nobody leads")
	return -1
}

// level waits until all replicas have applied the same entries.
func (c *cluster) level() []server.StatusResponse {
	c.t.Helper()
	var all []server.StatusResponse
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		all = nil
		equal := true
		for _, addr := range c.addrs {
			st, err := statusOf(context.Background(), addr)
			all = append(all, st)
			equal = equal && err == nil && st.Applied == st.Last && st.Applied == all[0].Applied
		}
		if equal {
			return all
		}
	}
	c.t.Fatalf("the replicas do not get level: %+v", all)
	return nil
}

// request is one plain HTTP request, without the client package and without
// following redirects.
func request(t *testing.T, method, url, body string, headers ...string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func decode[T any](t *testing.T, resp *http.Response) (v T) {
	t.Helper()
	var b bytes.Buffer
	if _, err := b.ReadFrom(resp.Body); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b.Bytes(), &v); err != nil {
		t.Fatalf("status %d, %v: %s", resp.StatusCode, err, b.String())
	}
	return v
}
