// Package client talks to a Quorum cluster. It finds the leader, tries again
// when something goes wrong, and uses a session so that a write which is tried
// again still happens only once.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// ErrSessionExpired means the cluster has forgotten this client, because very
// many others came after it. The write may or may not have happened. The next
// one opens a new session.
var ErrSessionExpired = errors.New("quorum: the session expired, the outcome is unknown")

// Client is safe for concurrent use. Its writes wait for each other, so use one
// client per writer if that matters.
type Client struct {
	http  *http.Client
	addrs []string

	mu      sync.Mutex // held during a write
	session uint64
	seq     uint64

	targetMu sync.Mutex
	target   string
}

// New returns a client for the cluster with these replicas, given as host:port.
// One is enough to start with if it is up, as it knows who leads.
func New(addrs ...string) *Client {
	if len(addrs) == 0 {
		panic("client: no addresses")
	}
	return &Client{
		addrs:  addrs,
		target: addrs[rand.IntN(len(addrs))],
		http: &http.Client{
			// A leader that is gone must not hold up a request for long.
			Timeout:       6 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// Get returns the value of a key, and whether there is one. It sees every write
// that finished before it was called, by any client.
func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	r, err := c.do(ctx, request{method: http.MethodGet, path: keyPath(key)})
	if err != nil || r.status == http.StatusNotFound {
		return nil, false, err
	}
	return r.body, true, nil
}

// Put sets a key. If ctx ends first, the outcome is unknown. This is the same
// for all writes.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	// The caller may reuse value after we return, but if ctx ended, the HTTP
	// client may still be sending it.
	_, err := c.write(ctx, request{method: http.MethodPut, path: keyPath(key), body: bytes.Clone(value)})
	return err
}

// Delete removes a key and reports whether it was there.
func (c *Client) Delete(ctx context.Context, key string) (found bool, err error) {
	r, err := c.write(ctx, request{method: http.MethodDelete, path: keyPath(key)})
	return err == nil && r.status != http.StatusNotFound, err
}

// Swap is the result of CompareAndSwap.
type Swap struct {
	Swapped bool `json:"swapped"`
	// Current is what the key holds if it was not swapped, or nil if nothing.
	Current *string `json:"current"`
	// Binary is set if the key holds something that is not UTF-8. Use Get.
	Binary bool `json:"binary"`
}

// CompareAndSwap writes value if the key holds expect, or with nil, if there is
// no such key. The values must be UTF-8.
func (c *Client) CompareAndSwap(ctx context.Context, key string, expect *string, value string) (Swap, error) {
	for _, s := range []*string{&key, expect, &value} {
		if s != nil && !utf8.ValidString(*s) {
			return Swap{}, errors.New("quorum: CompareAndSwap needs UTF-8")
		}
	}
	body, err := json.Marshal(map[string]any{"key": key, "expect": expect, "value": value})
	if err != nil {
		return Swap{}, err
	}
	r, err := c.write(ctx, request{method: http.MethodPost, path: "/v1/cas", body: body, json: true})
	if err != nil {
		return Swap{}, err
	}
	var swap Swap
	return swap, json.Unmarshal(r.body, &swap)
}

type request struct {
	method, path string
	body         []byte
	json         bool
	session, seq uint64
}

type response struct {
	status int
	body   []byte
}

func (c *Client) write(ctx context.Context, req request) (response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.session == 0 {
		// Trying this twice at worst leaves an unused session behind.
		r, err := c.do(ctx, request{method: http.MethodPost, path: "/v1/session"})
		if err != nil {
			return response{}, err
		}
		var opened struct{ Session uint64 }
		if err := json.Unmarshal(r.body, &opened); err != nil {
			return response{}, err
		}
		c.session, c.seq = opened.Session, 0
	}
	c.seq++
	req.session, req.seq = c.session, c.seq
	r, err := c.do(ctx, req)
	if errors.Is(err, ErrSessionExpired) {
		c.session = 0
	}
	return r, err
}

// do sends a request until some replica gives a definite answer.
func (c *Client) do(ctx context.Context, req request) (response, error) {
	var last error
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			pause := time.Duration(min(attempt, 10)) * 20 * time.Millisecond
			select {
			case <-ctx.Done():
				return response{}, fmt.Errorf("quorum: %w, last problem: %w", ctx.Err(), last)
			case <-time.After(pause/2 + rand.N(pause)):
			}
		}
		r, next, err := c.once(ctx, req)
		switch {
		case err != nil:
			last = err
			c.setTarget(c.addrs[rand.IntN(len(c.addrs))])
		case r.status == http.StatusTemporaryRedirect && next != "":
			last = errors.New("the leader is somewhere else")
			c.setTarget(next)
		case r.status == http.StatusServiceUnavailable, r.status == http.StatusGatewayTimeout:
			last = errors.New(strings.TrimSpace(string(r.body)))
			c.setTarget(c.addrs[rand.IntN(len(c.addrs))])
		case r.status == http.StatusGone:
			return r, ErrSessionExpired
		case r.status < 300, r.status == http.StatusNotFound:
			return r, nil
		default:
			return r, fmt.Errorf("quorum: %s", strings.TrimSpace(string(r.body)))
		}
	}
}

func (c *Client) setTarget(addr string) {
	c.targetMu.Lock()
	defer c.targetMu.Unlock()
	c.target = addr
}

// once makes a single attempt. next is the leader's address, if the replica
// named one.
func (c *Client) once(ctx context.Context, r request) (resp response, next string, err error) {
	c.targetMu.Lock()
	target := c.target
	c.targetMu.Unlock()
	req, err := http.NewRequestWithContext(ctx, r.method, "http://"+target+r.path, bytes.NewReader(r.body))
	if err != nil {
		return response{}, "", err
	}
	if r.json {
		req.Header.Set("Content-Type", "application/json")
	}
	if r.session != 0 {
		req.Header.Set("Quorum-Session", strconv.FormatUint(r.session, 10))
		req.Header.Set("Quorum-Seq", strconv.FormatUint(r.seq, 10))
	}
	res, err := c.http.Do(req)
	if err != nil {
		return response{}, "", err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return response{}, "", err
	}
	if to, err := url.Parse(res.Header.Get("Location")); err == nil {
		next = to.Host
	}
	return response{res.StatusCode, body}, next, nil
}

// keyPath escapes every byte that is not a letter or a digit. Otherwise keys
// like ".." and "a//b" would be taken for paths and cleaned up on the way.
func keyPath(key string) string {
	var b strings.Builder
	b.WriteString("/v1/kv/")
	for i := range len(key) {
		if ch := key[i]; ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' {
			b.WriteByte(ch)
		} else {
			fmt.Fprintf(&b, "%%%02X", ch)
		}
	}
	return b.String()
}
