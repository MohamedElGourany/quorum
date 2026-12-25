# Quorum

A replicated key-value store in Go, on its own implementation of the Raft consensus algorithm, with a simulator that tries hard to break it. Only the standard library is used.

The store keeps working while a minority of its nodes is down, and every read sees the latest confirmed write. Claims like that are easy to make and hard to test, because the bugs need three rare things to happen in the right order. So the main part of this project is the simulator: a whole cluster in one thread, with a network, disks and clocks that fail in every way I could think of, driven by one random seed. It checks the promises of Raft after every step, and when one is broken, the seed replays the same story every time.

## Try it

You need Go 1.27. There is nothing else to install.

```sh
git clone https://github.com/MohamedElGourany/quorum
cd quorum
go run ./cmd/quorum sim -seeds 10000
```

```
10000 seeds, no violation, in 48.1s

    13387624  messages between nodes
       70959  elections won
      107165  power failures
       44184  network partitions
       18517  frozen nodes
        8917  snapshots sent
      761339  entries committed
     1074557  client operations checked
    19h21m0s  of simulated time
```

(On two cores. A second run gives the same counts.)

Now break Raft on purpose. With this mistake, a node does not write down whom it voted for:

```sh
go run ./cmd/quorum sim -seed 2356 -bug forget-vote -lines 14
```

```
seed 2356 breaks election safety

n1 and n2 both lead term 2
...
  0.285331s  n1 -> n3  term 2  vote for a log ending at 0@0
  0.285338s  n2 is now candidate in term 2, log up to 0, commit 0
  0.285912s  n3 is now follower in term 2, log up to 0, commit 0
  0.285912s  n3 loses power right after sending
  0.286505s  n1 -> n2  term 2  vote for a log ending at 0@0
  0.286664s  n3 -> n1  term 2  vote-reply yes
  0.286841s  n1 is now leader in term 2, log up to 1, commit 0
  0.286841s  n1 loses power before it says anything
  0.287758s  n3 starts in term 2, voted for nobody, snapshot at 0, log up to 0
  0.289318s  n2 -> n3  term 2  vote for a log ending at 0@0
  0.289860s  client 3  gives up on register
  0.290847s  n3 -> n2  term 2  vote-reply yes
  0.291394s  n2 is now leader in term 2, log up to 1, commit 0
  0.291394s  this breaks election safety
```

(`3@4` is entry 3 of term 4.) And a real cluster, with a leader that gets `kill -9`:

```sh
./scripts/demo.sh
```

## Does the simulator find bugs?

A simulator that never complains proves little. So twelve mistakes can be switched on, all of them easy to make. This is `go run ./cmd/quorum sim -bug all -seeds 5000`:

| Mistake | First seed that fails | Failing seeds of 5,000 | First noticed as |
| --- | ---: | ---: | --- |
| `forget-vote`: the vote is not written to disk | 2356 | 2 | two leaders in a term |
| `vote-for-stale-log`: votes without comparing logs | 2 | 1946 | a leader without a committed entry |
| `commit-old-term`: old entries committed by counting copies, figure 8 of the Raft paper | 31 | 6 | a leader without a committed entry |
| `commit-unmatched`: a follower commits more than the leader confirmed | 1 | 574 | two nodes apply different entries |
| `truncate-on-append`: a late message cuts off newer entries | 1 | 2182 | a leader without a committed entry |
| `skip-fsync`: answers before the log is flushed | 1 | 3648 | a node that cannot read its own disk |
| `keep-torn-tail`: new records behind a half-written one | 1 | 1529 | a node that cannot read its own disk |
| `rename-before-fsync`: a snapshot in place before its content | 1 | 2062 | a node that cannot read its own disk |
| `stale-leader-read`: reads without checking who leads | 5 | 388 | a client reads an old value |
| `read-before-noop`: a new leader reads before it knows what is committed | 11 | 239 | a client reads an old value |
| `no-dedup`: a repeated write is applied again | 2 | 2114 | a client sees an overwritten value again |
| `snapshot-without-sessions`: a restored node forgets who wrote what | 1 | 1740 | replicas with different content |

[A test](internal/sim/sim_test.go) checks that each one is still found. The two rare ones are worth a look: before the simulator learned to cut the power at the worst moments, right after a vote, an election or a commit, 3,000 seeds found neither.

It also found a mistake that I had not planted. A leader crashed when it compacted its log past what a slow follower had confirmed. My unit tests had missed that. The simulator hit it within its first 29 seeds.

## Use it

```sh
go build -o bin/quorum ./cmd/quorum
peers=1=127.0.0.1:9161,2=127.0.0.1:9162,3=127.0.0.1:9163
bin/quorum serve -id 1 -peers $peers    # and the same with 2 and 3, in other terminals

bin/quorum put greeting hello
bin/quorum cas greeting hello goodbye   # only if it still is hello
bin/quorum get greeting
bin/quorum status
```

| HTTP | |
| --- | --- |
| `GET`, `PUT`, `DELETE /v1/kv/{key}` | the value is the body |
| `POST /v1/cas` | `{"key": "k", "expect": "old", "value": "new"}`, without `expect` the key must not exist |
| `POST /v1/session` | opens a session. Writes with the headers `Quorum-Session` and `Quorum-Seq` can be repeated safely |
| `GET /v1/status` | what this node thinks |
| `POST /v1/transfer/{id}` | hands leadership to another node |

Followers answer 307 with the leader's address, so `curl -L` works on any node. 503 means that nothing happened. 504 means that nobody knows, and a write may still take effect. The [Go client](client/client.go) handles all of this, sessions included.

## How it works

```mermaid
flowchart TB
  subgraph node [one replica, no threads, no clock]
    R[raft: elections, log, reads] --> S[storage: log and snapshots]
    R --> K[kv: data and sessions]
  end
  P[server: HTTP, timers, real disk] --> node
  X[sim: pretend network, disks, clocks, clients] --> node
  X --> C[checks after every step]
  X --> L[lin: could one copy have given these answers?]
```

The replica is a plain state machine. Messages, ticks and requests go in, and messages, disk writes and answers come out. The server and the simulator drive the same code, down to the log format on disk.

| Where | What |
| --- | --- |
| [`raft/`](raft) | the algorithm: pre-vote, log replication, snapshots, ReadIndex, leadership transfer |
| [`internal/storage`](internal/storage) | write-ahead log and snapshots |
| [`internal/kv`](internal/kv) | the state machine: get, put, delete, compare-and-swap, sessions |
| [`internal/node`](internal/node) | joins the three |
| [`internal/sim`](internal/sim), [`internal/crashfs`](internal/crashfs) | the simulator and its disk |
| [`internal/lin`](internal/lin) | the linearizability checker |
| [`internal/server`](internal/server), [`client/`](client) | the real thing |

[DESIGN.md](DESIGN.md) explains the hard parts and why they are right.

## Limits

- The members of a cluster are fixed. Changing them safely is a project of its own, and I left it out rather than half-done.
- For the same reason, a node that lost its disk must not come back under its old number. It could vote twice.
- There is no encryption and no authentication, neither for clients nor between nodes. Use it on a network you trust.
- The store remembers 4,096 sessions. When more clients come, the one idle for longest gets an error on its next write.
- All data has to fit in memory, and a snapshot is written and sent in one piece.
- Every request goes through the leader. Nothing is sharded, and I have not measured or tuned throughput.
- The simulator tests what its faults and checks cover. It does not model a disk that damages data it had already flushed, and no number of seeds is a proof.
- The server needs a Unix system, as Windows cannot flush a folder the same way. I have only run it on Linux.
- It has never run in production.

## Development

```sh
go test ./...           # with end-to-end tests that kill real processes, about half a minute
go test -race ./...
go run ./cmd/quorum sim -h
```

MIT licensed.
