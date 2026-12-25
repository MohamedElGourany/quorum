# Design

This explains the parts that are easy to get wrong, why they are right, and where the ideas come from. The names in `code` are where to look.

## One replica is a function

`raft.Raft` has no goroutines, no clock and no I/O. You feed it messages, ticks and requests, and `Output` returns what to do, in this order:

1. write the term, the vote and new entries to disk, and flush
2. send messages
3. apply committed entries
4. answer reads

Everything Raft promises rests on step 1 being finished before anyone hears about it. Because `Output` hands out the write and its consequences together, this is hard to get wrong by accident, and `node.Flush` is the only place that does it. After a failed write nothing leaves the node, and the store refuses to continue. A failed `fsync` cannot be repeated, as the system may have dropped the data already. Only a restart, which reads what is really there, gets out of that state.

It also makes batching free. The server collects whatever arrived while the last write was running, and all of it shares one flush.

`node.Node` joins Raft, the disk and the state machine, still without threads. The server and the simulator are two ways to drive it.

## Raft

The base is the extended Raft paper [1]. The additions:

**Pre-vote** [2, §9.6]. A node asks whether it could win before it raises its term. Without this, a node that was cut off comes back with a high term and unseats a leader that works. A node says no if it has heard from a leader recently.

**A leader that hears nobody steps down.** If a leader can send but not receive, its heartbeats keep the others loyal while nothing gets committed. Every election timeout it checks that a majority has answered since the last one.

**Only entries of the current term are committed by counting copies** [1, §5.4.2]. An older entry on a majority can still be replaced by a leader whose last entry has a higher term. Once an entry of the current term is on a majority, nobody without it can be elected, and it covers all entries before it. A new leader writes an empty entry at once, so this does not wait for a client.

**Backing up by whole terms.** When logs differ, the follower names the term of its conflicting entry and where that term begins. The leader skips to the end of its own entries of that term, or past the whole term if it has none. This takes about one message per conflicting term instead of one per entry [1, §5.3].

**Sending ahead.** The leader sends entries without waiting for answers, up to a window. There is no extra bookkeeping for lost messages. A heartbeat is an append that names the entry before it, so the next one shows the gap.

**A follower commits up to what the message confirms**, not up to its last entry. Entries further back may come from an older leader. And it cuts its log only at a real conflict, because a late message must not remove what a newer one added.

**Reads through the leader** [2, §6.4]. A read is not written to the log, but two things have to be checked:

- The node still leads. Each heartbeat round has a number, and answers repeat it. A read waits for a majority to answer a round that began after the read arrived. Whoever answers has not joined a later term yet, so no later leader can have confirmed a write before the read arrived.
- The node knows what is committed. A new leader has every committed entry but not which ones are committed. It finds out when its first own entry is. So the read waits for at least that index to be applied.

This does not depend on clocks. Reads based on a lease would save the round and break if a clock runs slow.

**Leadership transfer** [2, §3.10]. The leader stops taking writes, brings the target up to date and tells it to start an election without a pre-vote. If that fails, it carries on after one election timeout.

**Snapshots.** A leader keeps some entries in memory that its snapshot covers already. Otherwise each compaction would send a whole snapshot to followers that are three entries behind.

**Not included: membership changes.** The single-server method has a known flaw in its first version. A leader has to commit an entry of its own term before it may change the members. Together with joining nodes that have no log yet, removed nodes that keep campaigning, and members that differ between log and snapshot, this deserves its own round of simulation.

## The disk

One `Save` writes one frame with a checksum and flushes it before the next is written. It follows that after a crash only the last frame can be damaged. That gives recovery a clean rule:

- A damaged frame with nothing valid behind it was never confirmed to anyone. It is cut off.
- A damaged frame with a valid one behind it means that the disk lost something it had promised to keep. The node refuses to start. Cutting there, as many logs do, would silently drop entries that others count on. Alagappan et al. [3] show how much damage that does.

Each frame contains its own position in the file. A client may store a copy of a log file as a value, and those bytes must not look like valid frames.

If the damage hits the very last frame after it was flushed, it looks like a torn write, and this node loses confirmed entries. This is a known limit. Closing it needs help from the other nodes, as described in [3].

A snapshot and the log that follows it are two files, so there is a moment between them. Both are written under a temporary name, flushed, renamed, and then the folder is flushed. The snapshot goes first. If the power fails in between, recovery finds a snapshot newer than its log, keeps the entries behind it if the log agrees with it at that point, and writes the new log then.

`TestPowerFailureAtEveryPoint` cuts the power during every single operation of a script, with 200 random outcomes each, and expects the old state, the new one, or, between the two files, the new snapshot without its log.

## Writes that are repeated

A client whose request got no answer has to send it again, and it may have been carried out the first time. Raft does not solve this. The state machine does [2, §6.3]. A client opens a session through the log and numbers its writes. The store remembers the last number and result per session, and answers a repeated number with that result.

This memory is part of the replicated state, so it must be in snapshots, and dropping old sessions must happen at the same point on every node. The one that has been idle for longest is dropped, measured in log entries, not in time. A client that was dropped gets an error instead of a guess, because its write may have happened.

## The simulator

The approach follows FoundationDB's simulation testing [4]. Every event in a run comes from one queue ordered by simulated time, and every choice from one seeded generator. Nothing depends on threads, real time or the order of maps, so a seed is a complete description of a run. `TestSeedDecidesEverything` compares full traces. (One caveat: a few durations go through floating point, which may round differently on another kind of processor.)

**What goes wrong.** Messages are lost, duplicated, delayed and overtaken. Links fail for one node, between two halves, or in one direction. Nodes freeze and wake up in the belief that no time has passed. Clocks run at different speeds. The power fails at random, for everyone at once, in the middle of a disk write, during recovery, or right after a vote, an election or a commit. The disk then loses what was not flushed: all of it, some of it, or some of it with holes. File names are lost separately from contents.

**Every run is different in kind.** The seed also decides the size of the cluster and which faults happen how often. A run in which everything fails all the time gets little done and finds little. This is called swarm testing [5].

**What is checked after every step:**

| Rule | How |
| --- | --- |
| Election safety | one leader per term |
| Log matching | an entry with the same index and term is always the same and follows an entry of the same term. By induction, so is everything before it |
| Leader completeness | a new leader has every entry that was committed in an earlier term |
| State machine safety | no two nodes apply different entries at an index, and none skips one |

**And at the end:** all faults stop, and the cluster has 20 simulated seconds to answer every client and agree on one state. This catches the bugs that lose nothing but get stuck. Then every client reads every key once more, and the whole history goes to the checker.

**Linearizability.** `lin` asks whether some order of the operations explains every answer, where an operation that ended before another began also comes first. This is the search of Wing and Gong [6] with the memory of visited states by Lowe [7], one key at a time, which is allowed [8]. The same approach made Porcupine [9] fast.

Operations without an answer are the hard case. Each may have taken effect at any later time, or never, and a hundred of them make the search explode. The checker skips an order if leaving out an unanswered operation would lead to the same state after the next step, because the shorter order explains just as much. `TestAgreesWithTryingEveryOrder` compares the result with a naive checker on 60,000 small histories. A history that still takes too long is counted and reported, not assumed to be fine. In a run of 50,000 seeds there were 2.

**The simulated clients count, too.** One seed reported a violation in which a client without a session saw its own write as a conflict. Raft was right: the client had a leftover timer and sent the write twice.

## End to end

The simulator does not cover sockets, goroutines and real files. `cmd/quorum/e2e_test.go` starts three processes, runs clients against them, kills leaders with SIGKILL and freezes them with SIGSTOP, and gives the history to the same checker. SIGKILL does not lose data that the system still holds in memory, so lost writes are the simulator's job.

## Sources

No code was copied from other implementations. The ideas are from:

1. D. Ongaro, J. Ousterhout. In Search of an Understandable Consensus Algorithm (Extended Version). 2014.
2. D. Ongaro. Consensus: Bridging Theory and Practice. PhD thesis, Stanford, 2014.
3. R. Alagappan et al. Protocol-Aware Recovery for Consensus-Based Storage. FAST 2018.
4. J. Zhou et al. FoundationDB: A Distributed Unbundled Transactional Key Value Store. SIGMOD 2021.
5. A. Groce et al. Swarm Testing. ISSTA 2012.
6. J. Wing, C. Gong. Testing and Verifying Concurrent Objects. Journal of Parallel and Distributed Computing, 1993.
7. G. Lowe. Testing for Linearizability. Concurrency and Computation, 2017.
8. M. Herlihy, J. Wing. Linearizability: A Correctness Condition for Concurrent Objects. TOPLAS, 1990.
9. A. Athalye. Porcupine, a linearizability checker in Go. 2017.

The separation of `raft.Raft` from its caller, with one `Output` to work off, is similar to how etcd's Raft library is used.
