package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/MohamedElGourany/quorum/internal/node"
	"github.com/MohamedElGourany/quorum/raft"
)

const (
	raftPath        = "/raft"
	raftContent     = "application/x-quorum"
	messageTimeout  = time.Second
	snapshotTimeout = time.Minute
	maxPost         = 4 << 20
	// maxBody is a limit for safety. A snapshot has to fit.
	maxBody = 1 << 30
)

// peer sends to one other replica. Raft copes with lost messages, so when the
// other side is slow or gone, messages are dropped rather than queued.
type peer struct {
	url    string
	log    *slog.Logger
	client *http.Client
	// Snapshots have a queue of their own, as heartbeats must not wait for them.
	messages, snapshots chan raft.Message
}

func newPeer(addr string, log *slog.Logger) *peer {
	return &peer{
		url: "http://" + addr + raftPath, log: log,
		client:   &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 2, IdleConnTimeout: time.Minute}},
		messages: make(chan raft.Message, 256), snapshots: make(chan raft.Message, 1),
	}
}

func (p *peer) send(m raft.Message) {
	queue := p.messages
	if m.Type == raft.MsgSnapshot {
		queue = p.snapshots
	}
	select {
	case queue <- m:
	default:
	}
}

func (p *peer) run(ctx context.Context, queue <-chan raft.Message, timeout time.Duration) {
	reachable := true
	for {
		// A new buffer every time: after a timeout, the HTTP client may still be
		// reading the old one.
		var body []byte
		select {
		case <-ctx.Done():
			return
		case m := <-queue:
			body = appendPost(nil, m)
		}
	collect:
		for len(body) < maxPost {
			select {
			case m := <-queue:
				body = appendPost(body, m)
			default:
				break collect
			}
		}
		err := p.post(ctx, body, timeout)
		if ok := err == nil; ok != reachable && ctx.Err() == nil {
			reachable = ok
			p.log.Info("peer", "reachable", ok, "error", err)
		}
		if err != nil {
			select { // do not spin while the other side refuses connections
			case <-ctx.Done():
			case <-time.After(tick):
			}
		}
	}
}

func appendPost(b []byte, m raft.Message) []byte {
	encoded := raft.AppendMessage(nil, m)
	b = binary.AppendUvarint(b, uint64(len(encoded)))
	return append(b, encoded...)
}

func (p *peer) post(ctx context.Context, body []byte, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", raftContent)
	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

func (s *Server) handleRaft(w http.ResponseWriter, r *http.Request) {
	// A web page can only set this type if the server allows it, and it does not.
	if r.Header.Get("Content-Type") != raftContent {
		http.Error(w, "this address is for other replicas", http.StatusUnsupportedMediaType)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	messages, err := splitPost(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	err = s.do(r.Context(), func(n *node.Node) {
		for _, m := range messages {
			n.Step(m)
		}
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func splitPost(body []byte) ([]raft.Message, error) {
	var messages []raft.Message
	for len(body) > 0 {
		size, n := binary.Uvarint(body)
		if n <= 0 || size > uint64(len(body)-n) {
			return nil, errors.New("the message is cut off")
		}
		m, err := raft.DecodeMessage(body[n : n+int(size)])
		if err != nil {
			return nil, err
		}
		messages = append(messages, m)
		body = body[n+int(size):]
	}
	return messages, nil
}
