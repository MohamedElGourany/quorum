//go:build unix

package main

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/MohamedElGourany/quorum/client"
	"github.com/MohamedElGourany/quorum/internal/kv"
	"github.com/MohamedElGourany/quorum/internal/lin"
	"github.com/MohamedElGourany/quorum/internal/server"
)

// Clients read and write all the time while leaders are killed and frozen.
// Afterwards the same checker that the simulator uses looks at what they saw.
func TestSurvivesKilledAndFrozenLeaders(t *testing.T) {
	duration := 12 * time.Second
	if testing.Short() {
		duration = 4 * time.Second
	}
	c := startCluster(t, 3, "-snapshot-every", "200")
	c.start(0, 1, 2)
	c.leader()

	ctx, stop := context.WithTimeout(context.Background(), duration)
	defer stop()
	var (
		mu      sync.Mutex
		history lin.History
		workers sync.WaitGroup
		begin   = time.Now()
	)
	for id := range 6 {
		workers.Go(func() {
			w := worker{id: id, client: client.New(c.addrs...), begin: begin}
			for ctx.Err() == nil {
				if op, ok := w.next(); ok {
					mu.Lock()
					history = append(history, op)
					mu.Unlock()
				}
			}
		})
	}
	kills, freezes := 0, 0
	for ctx.Err() == nil {
		leader := c.leader()
		if kills <= freezes {
			c.kill(leader)
			kills++
			time.Sleep(time.Second)
			c.start(leader)
		} else {
			// It wakes up believing that it still leads.
			c.signal(leader, syscall.SIGSTOP)
			freezes++
			time.Sleep(time.Second)
			c.signal(leader, syscall.SIGCONT)
		}
		time.Sleep(300 * time.Millisecond)
	}
	workers.Wait()

	report := lin.CheckKV(history, 1<<30)
	if report.Verdict != lin.Linearizable {
		t.Errorf("key %s is %v: %s", report.Key, report.Verdict, report.Explanation)
	}
	if len(history) < 200 {
		t.Errorf("only %d operations finished", len(history))
	}
	all := c.level()
	if all[0].Snapshot == 0 {
		t.Error("nobody took a snapshot")
	}
	t.Logf("%d operations, %d kills, %d freezes, now in term %d", len(history), kills, freezes, all[0].Term)
}

type worker struct {
	id, serial int
	client     *client.Client
	begin      time.Time
	seen       map[string]kv.Result
}

// next carries out one random operation. Like its helpers it returns what to
// record, if anything: a read that got no answer says nothing.
func (w *worker) next() (lin.Operation[lin.KVOp], bool) {
	if w.seen == nil {
		w.seen = map[string]kv.Result{}
	}
	w.serial++
	c := kv.Command{Key: string(rune('a' + rand.IntN(5))), Value: fmt.Sprintf("%d.%d", w.id, w.serial)}
	switch rand.IntN(5) {
	case 0, 1:
		return w.get(c.Key)
	case 2:
		c.Op, c.Value = kv.OpDelete, ""
	case 3:
		c.Op = kv.OpPut
	case 4:
		c.Op, c.Expect, c.ExpectAbsent = kv.OpCAS, w.seen[c.Key].Value, !w.seen[c.Key].Found
	}
	op, ok := w.do(c, func(ctx context.Context) (r kv.Result, err error) {
		switch c.Op {
		case kv.OpDelete:
			r.Found, err = w.client.Delete(ctx, c.Key)
		case kv.OpPut:
			err = w.client.Put(ctx, c.Key, []byte(c.Value))
		case kv.OpCAS:
			var swap client.Swap
			expect := &c.Expect
			if c.ExpectAbsent {
				expect = nil
			}
			if swap, err = w.client.CompareAndSwap(ctx, c.Key, expect, c.Value); !swap.Swapped {
				r.Code = kv.Mismatch
				if swap.Current != nil {
					r.Found, r.Value = true, *swap.Current
				}
			}
		}
		return r, err
	})
	switch {
	case c.Op == kv.OpDelete:
		w.seen[c.Key] = kv.Result{}
	case op.Data.Result.Code == kv.Mismatch:
		w.seen[c.Key] = op.Data.Result
	default:
		w.seen[c.Key] = kv.Result{Found: true, Value: c.Value}
	}
	return op, ok
}

func (w *worker) get(key string) (lin.Operation[lin.KVOp], bool) {
	return w.do(kv.Command{Op: kv.OpGet, Key: key}, func(ctx context.Context) (kv.Result, error) {
		value, found, err := w.client.Get(ctx, key)
		return kv.Result{Found: found, Value: string(value)}, err
	})
}

func (w *worker) do(c kv.Command, send func(context.Context) (kv.Result, error)) (lin.Operation[lin.KVOp], bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	op := lin.Operation[lin.KVOp]{Call: int64(time.Since(w.begin)), Data: lin.KVOp{Client: w.id, Command: c}}
	result, err := send(ctx)
	op.Return, op.Data.Result = int64(time.Since(w.begin)), result
	if err != nil {
		op.Return, op.Data.Result = lin.Pending, kv.Result{}
	}
	return op, err == nil || c.Op != kv.OpGet
}

func TestDataSurvivesKillingEveryone(t *testing.T) {
	c := startCluster(t, 3, "-snapshot-every", "50")
	c.start(0, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cl := client.New(c.addrs...)
	for i := range 120 {
		if err := cl.Put(ctx, fmt.Sprint("key", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 3 {
		c.kill(i)
	}
	c.start(0, 1, 2)
	for i := range 120 {
		value, found, err := cl.Get(ctx, fmt.Sprint("key", i))
		if err != nil || !found || string(value) != fmt.Sprint(i) {
			t.Fatalf("key%d = %q, %v, %v", i, value, found, err)
		}
	}
}

func TestNewDiskIsFilledFromASnapshot(t *testing.T) {
	// Entries stay in memory for followers that are a little behind. Restarting
	// the others drops them, so only the snapshot is left.
	c := startCluster(t, 3, "-snapshot-every", "20")
	c.start(0, 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cl := client.New(c.addrs[:2]...)
	big := bytes.Repeat([]byte("x"), 100_000)
	for i := range 100 {
		if err := cl.Put(ctx, fmt.Sprint("key", i), big); err != nil {
			t.Fatal(err)
		}
	}
	c.kill(0)
	c.kill(1)
	c.start(0, 1, 2)
	c.leader()
	for _, st := range c.level() {
		if st.Keys != 100 {
			t.Errorf("replica %d has %d keys", st.ID, st.Keys)
		}
	}
}

func TestHTTP(t *testing.T) {
	c := startCluster(t, 3)
	c.start(0, 1, 2)
	leader := c.leader()
	at := "http://" + c.addrs[leader]
	other := "http://" + c.addrs[(leader+1)%3]
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cl := client.New(c.addrs...)

	t.Run("a follower points to the leader", func(t *testing.T) {
		if err := cl.Put(ctx, "a/b", []byte("1")); err != nil { // by now everyone knows who leads
			t.Fatal(err)
		}
		c.level()
		resp := request(t, "PUT", other+"/v1/kv/a%2Fb?x=1", "2")
		if want := at + "/v1/kv/a%2Fb?x=1"; resp.StatusCode != 307 || resp.Header.Get("Location") != want {
			t.Errorf("status %d, location %q, want %q", resp.StatusCode, resp.Header.Get("Location"), want)
		}
	})
	t.Run("keys and values may hold anything", func(t *testing.T) {
		for _, key := range []string{"..", ".", "a//b", "/", "a?b#c d%", "ü\x00\xff", strings.Repeat("k", 1024)} {
			if err := cl.Put(ctx, key, []byte{0, 255, 10}); err != nil {
				t.Errorf("%q: %v", key, err)
				continue
			}
			value, found, err := cl.Get(ctx, key)
			if err != nil || !found || !bytes.Equal(value, []byte{0, 255, 10}) {
				t.Errorf("%q came back as %v, %v, %v", key, value, found, err)
			}
			if found, err := cl.Delete(ctx, key); err != nil || !found {
				t.Errorf("deleting %q: %v, %v", key, found, err)
			}
		}
	})
	t.Run("compare and swap", func(t *testing.T) {
		one, two := "1", "2"
		for i, tc := range []struct {
			expect *string
			value  string
			want   string
		}{
			{&one, "x", "no"}, {nil, one, "yes"}, {nil, "x", "1"}, {&one, two, "yes"}, {&one, "x", "2"},
		} {
			swap, err := cl.CompareAndSwap(ctx, "cas", tc.expect, tc.value)
			got := "no"
			if swap.Swapped {
				got = "yes"
			} else if swap.Current != nil {
				got = *swap.Current
			}
			if err != nil || got != tc.want {
				t.Errorf("%d: %q, %v, want %q", i, got, err, tc.want)
			}
		}
		if err := cl.Put(ctx, "cas", []byte{255}); err != nil {
			t.Fatal(err)
		}
		if swap, err := cl.CompareAndSwap(ctx, "cas", nil, "x"); err != nil || swap.Swapped || !swap.Binary {
			t.Errorf("got %+v, %v for a value that is not text", swap, err)
		}
	})
	t.Run("a repeated write happens once", func(t *testing.T) {
		id := fmt.Sprint(decode[server.SessionResponse](t, request(t, "POST", at+"/v1/session", "")).Session)
		first := []string{"Content-Type", "application/json", server.SessionHeader, id, server.SeqHeader, "1"}
		body := `{"key": "once", "value": "a"}`
		if got := decode[server.CASResponse](t, request(t, "POST", at+"/v1/cas", body, first...)); !got.Swapped {
			t.Fatalf("got %+v", got)
		}
		if err := cl.Put(ctx, "once", []byte("b")); err != nil {
			t.Fatal(err)
		}
		if got := decode[server.CASResponse](t, request(t, "POST", at+"/v1/cas", body, first...)); !got.Swapped {
			t.Errorf("the retry got %+v, the first attempt succeeded", got)
		}
		if value, _, _ := cl.Get(ctx, "once"); string(value) != "b" {
			t.Errorf("the retry overwrote a later write with %q", value)
		}
		request(t, "PUT", at+"/v1/kv/once", "c", server.SessionHeader, id, server.SeqHeader, "2")
		if resp := request(t, "PUT", at+"/v1/kv/once", "d", server.SessionHeader, id, server.SeqHeader, "1"); resp.StatusCode != http.StatusConflict {
			t.Errorf("status %d for an old sequence number", resp.StatusCode)
		}
		if resp := request(t, "PUT", at+"/v1/kv/once", "d", server.SessionHeader, "987654", server.SeqHeader, "1"); resp.StatusCode != http.StatusGone {
			t.Errorf("status %d for an unknown session", resp.StatusCode)
		}
	})
	t.Run("bad requests", func(t *testing.T) {
		for _, tc := range []struct {
			method, path, body string
			headers            []string
			want               int
		}{
			{"PUT", "/v1/kv/", "x", nil, 400},
			{"PUT", "/v1/kv/" + strings.Repeat("k", 1025), "x", nil, 400},
			{"PUT", "/v1/kv/k", strings.Repeat("x", 1<<20+1), nil, 413},
			{"PUT", "/v1/kv/k", "x", []string{server.SessionHeader, "5"}, 400},
			{"GET", "/v1/kv/nothing", "", nil, 404},
			{"POST", "/v1/cas", `{"key":"k"}`, nil, 415},
			{"POST", "/v1/cas", "{", []string{"Content-Type", "application/json"}, 400},
			{"POST", "/v1/cas", "{\"key\":\"\xff\"}", []string{"Content-Type", "application/json"}, 400},
			{"POST", "/v1/transfer/9", "", nil, 400},
			{"POST", "/raft", "x", nil, 415},
			{"POST", "/raft", "x", []string{"Content-Type", "application/x-quorum"}, 400},
		} {
			if resp := request(t, tc.method, at+tc.path, tc.body, tc.headers...); resp.StatusCode != tc.want {
				t.Errorf("%s %.20s: status %d, want %d", tc.method, tc.path, resp.StatusCode, tc.want)
			}
		}
	})
	t.Run("transfer", func(t *testing.T) {
		next := (c.leader() + 1) % 3
		if err := transfer(ctx, c.addrs, fmt.Sprint(next+1)); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(10 * time.Second); c.leader() != next; time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("replica %d did not take over", next+1)
			}
		}
	})
	t.Run("without a majority nothing is confirmed", func(t *testing.T) {
		leader := c.leader()
		c.kill((leader + 1) % 3)
		c.kill((leader + 2) % 3)
		short, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := cl.Put(short, "k", []byte("v")); err == nil {
			t.Error("a write was confirmed by a single replica")
		}
		if _, _, err := cl.Get(short, "k"); err == nil {
			t.Error("a read was answered by a single replica")
		}
	})
}

func TestTwoServersCannotShareAFolder(t *testing.T) {
	c := startCluster(t, 1)
	c.start(0)
	c.leader()
	err := runServe([]string{"-id", "1", "-peers", "1=127.0.0.1:1", "-dir", c.dir + "/1"})
	if err == nil || !strings.Contains(err.Error(), "in use") {
		t.Errorf("got %v", err)
	}
}
