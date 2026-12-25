package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/MohamedElGourany/quorum/internal/server"
	"github.com/MohamedElGourany/quorum/raft"
)

func runServe(args []string) error {
	flags := flag.NewFlagSet("quorum serve", flag.ContinueOnError)
	id := flags.Uint64("id", 0, "number of this replica, one of those in -peers")
	peerList := flags.String("peers", "", "all replicas, as 1=host:port,2=host:port,3=host:port")
	dir := flags.String("dir", "", "folder for the data (default data/<id>)")
	listen := flags.String("listen", "", "address to listen on (default this replica's address in -peers)")
	snapshotEvery := flags.Uint64("snapshot-every", 10_000, "log entries between snapshots")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if err := checkArgs(flags, 0); err != nil {
		return err
	}
	peers, err := parsePeers(*peerList)
	if err != nil {
		return err
	}
	self, ok := peers[raft.NodeID(*id)]
	if !ok {
		return fmt.Errorf("-id %d is not in -peers", *id)
	}
	if *listen == "" {
		*listen = self
	}
	if *dir == "" {
		*dir = fmt.Sprintf("data/%d", *id)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("id", *id)
	s, err := server.New(server.Config{
		ID: raft.NodeID(*id), Peers: peers, Dir: *dir, SnapshotEvery: *snapshotEvery, Log: log,
	})
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	web := &http.Server{Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}
	served := make(chan error, 1)
	go func() {
		served <- web.Serve(listener)
		stop() // without a listener there is no point in going on
	}()
	err = s.Run(ctx)
	// Requests that still wait get their answer now that the loop has stopped.
	closing, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = web.Shutdown(closing)
	if e := <-served; !errors.Is(e, http.ErrServerClosed) {
		err = errors.Join(err, e)
	}
	return err
}

func parsePeers(list string) (map[raft.NodeID]string, error) {
	peers := map[raft.NodeID]string{}
	for _, item := range strings.Split(list, ",") {
		number, addr, _ := strings.Cut(item, "=")
		id, err := strconv.ParseUint(number, 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("-peers: %q does not look like 1=host:port", item)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("-peers: %w", err)
		}
		if peers[raft.NodeID(id)] != "" {
			return nil, fmt.Errorf("-peers: replica %d is there twice", id)
		}
		peers[raft.NodeID(id)] = addr
	}
	return peers, nil
}
