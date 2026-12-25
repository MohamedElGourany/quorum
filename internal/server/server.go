// Package server runs one replica as a real process: a loop that owns the node,
// HTTP between replicas, and an HTTP API for clients.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MohamedElGourany/quorum/internal/kv"
	"github.com/MohamedElGourany/quorum/internal/node"
	"github.com/MohamedElGourany/quorum/internal/storage"
	"github.com/MohamedElGourany/quorum/raft"
)

const (
	// Elections take 15 to 30 ticks, 300 to 600 ms.
	tick           = 20 * time.Millisecond
	electionTicks  = 15
	heartbeatTicks = 3
	// maxBatch limits how much input shares one write to disk.
	maxBatch = 1024
	// requestTimeout is how long a client waits for a decision.
	requestTimeout = 5 * time.Second
	keepEntries    = 4096
)

// Config describes one replica.
type Config struct {
	ID raft.NodeID
	// Peers maps every member, including this one, to its host:port.
	Peers map[raft.NodeID]string
	// Dir is where the data lives.
	Dir string
	// SnapshotEvery is the number of log entries between snapshots.
	SnapshotEvery uint64
	Log           *slog.Logger
}

// Server is one running replica.
type Server struct {
	cfg    Config
	fs     *storage.DirFS
	inbox  chan func(*node.Node)
	peers  map[raft.NodeID]*peer
	leader atomic.Uint64
	// stopped is closed when the loop ends, so that nobody waits for it.
	stopped chan struct{}
	node    *node.Node

	// waiting belongs to the loop.
	waiting map[uint64]chan<- node.Reply
	lastID  uint64
}

// New recovers the replica from its folder. Nothing runs until Run is called.
func New(cfg Config) (*Server, error) {
	ids := make([]raft.NodeID, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	fs, err := storage.OpenDir(cfg.Dir)
	if err != nil {
		return nil, err
	}
	n, err := node.Open(node.Config{
		Raft: raft.Config{
			ID: cfg.ID, Peers: ids, ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks, Seed: rand.Uint64(),
		},
		SnapshotEvery: cfg.SnapshotEvery,
		KeepEntries:   keepEntries,
	}, fs)
	if err != nil {
		fs.Close()
		return nil, err
	}
	s := &Server{
		cfg: cfg, fs: fs, node: n,
		inbox:   make(chan func(*node.Node), maxBatch),
		peers:   map[raft.NodeID]*peer{},
		stopped: make(chan struct{}),
		waiting: map[uint64]chan<- node.Reply{},
	}
	for id, addr := range cfg.Peers {
		if id != cfg.ID {
			s.peers[id] = newPeer(addr, cfg.Log.With("peer", id.String()))
		}
	}
	return s, nil
}

// Run drives the replica until ctx ends or the disk fails. It must be called
// exactly once.
func (s *Server) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var senders sync.WaitGroup
	for _, p := range s.peers {
		senders.Go(func() { p.run(ctx, p.messages, messageTimeout) })
		senders.Go(func() { p.run(ctx, p.snapshots, snapshotTimeout) })
	}
	err := s.loop(ctx)
	cancel()
	senders.Wait()
	close(s.stopped)
	return errors.Join(err, s.node.Close(), s.fs.Close())
}

func (s *Server) loop(ctx context.Context) error {
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	was := s.node.Status()
	s.cfg.Log.Info("started", "term", was.Term, "snapshot", was.SnapshotIndex, "last", was.LastIndex)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.node.Tick()
		case in := <-s.inbox:
			in(s.node)
		}
		// Whatever else has arrived meanwhile shares the next write to disk.
	collect:
		for range maxBatch {
			select {
			case in := <-s.inbox:
				in(s.node)
			default:
				break collect
			}
		}
		effects, err := s.node.Flush()
		if err != nil {
			return err
		}
		now := s.node.Status()
		s.leader.Store(uint64(now.Leader))
		if now.Role != was.Role || now.Leader != was.Leader {
			s.cfg.Log.Info("role", "role", now.Role.String(), "term", now.Term, "leader", now.Leader.String())
		}
		was = now
		for _, m := range effects.Messages {
			s.peers[m.To].send(m)
		}
		for _, r := range effects.Replies {
			if answer, ok := s.waiting[r.ID]; ok {
				delete(s.waiting, r.ID)
				answer <- r // has room for one
			}
		}
	}
}

var errStopped = errors.New("the server is stopping")

// do runs f in the loop.
func (s *Server) do(ctx context.Context, f func(*node.Node)) error {
	select {
	case s.inbox <- f:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stopped:
		return errStopped
	}
}

// ask starts a request in the loop and waits for its reply. An error other than
// those of the node package means that nobody knows what became of it.
func (s *Server) ask(ctx context.Context, start func(n *node.Node, id uint64)) (kv.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	answer := make(chan node.Reply, 1)
	var id uint64
	err := s.do(ctx, func(n *node.Node) {
		s.lastID++
		id = s.lastID
		s.waiting[id] = answer
		start(n, id)
	})
	if err != nil {
		return kv.Result{}, node.ErrNotLeader // it never got as far as the node
	}
	select {
	case r := <-answer:
		return r.Result, r.Err
	case <-ctx.Done():
		// The loop still runs, so this gets through. It must not wait for ctx.
		_ = s.do(context.Background(), func(*node.Node) { delete(s.waiting, id) })
		return kv.Result{}, fmt.Errorf("no decision within %v", requestTimeout)
	case <-s.stopped:
		return kv.Result{}, errStopped
	}
}

// write carries out a command on this replica, if it leads.
func (s *Server) write(ctx context.Context, c kv.Command) (kv.Result, error) {
	return s.ask(ctx, func(n *node.Node, id uint64) { n.Write(id, c) })
}

func (s *Server) read(ctx context.Context, key string) (kv.Result, error) {
	return s.ask(ctx, func(n *node.Node, id uint64) { n.Read(id, key) })
}

func (s *Server) status(ctx context.Context) (node.Status, error) {
	result := make(chan node.Status, 1)
	if err := s.do(ctx, func(n *node.Node) { result <- n.Status() }); err != nil {
		return node.Status{}, err
	}
	select {
	case st := <-result:
		return st, nil
	case <-s.stopped:
		return node.Status{}, errStopped
	}
}

func (s *Server) transfer(ctx context.Context, to raft.NodeID) error {
	result := make(chan error, 1)
	if err := s.do(ctx, func(n *node.Node) { result <- n.Transfer(to) }); err != nil {
		return err
	}
	select {
	case err := <-result:
		return err
	case <-s.stopped:
		return errStopped
	}
}

// Handler serves both the other replicas and clients.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+raftPath, s.handleRaft)
	s.routes(mux)
	return mux
}
