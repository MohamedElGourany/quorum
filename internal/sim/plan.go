package sim

import (
	"fmt"
	"math/rand/v2"
	"time"
)

const (
	tick           = 10 * time.Millisecond
	electionTicks  = 10
	heartbeatTicks = 3
	// calmFor is how long a cluster may take to finish everything once all
	// faults have stopped.
	calmFor = 20 * time.Second
)

// plan is the character of one run. Every seed gets its own: some have many
// crashes and a perfect network, some the opposite. Runs in which everything
// goes wrong at once find less, because little gets done in them. The idea is
// called swarm testing (Groce et al., 2012).
type plan struct {
	nodes, clients, keys int
	faultsFor            time.Duration

	// Chances per message, and how long the ones that arrive take.
	lose, duplicate, delay float64
	latency, longDelay     time.Duration

	// Mean times between faults. Zero means never.
	crashEvery, partitionEvery, pauseEvery, transferEvery time.Duration
	// badLuck is the chance that a node loses power at one of the moments that
	// matter most: right after it votes, wins an election or commits something.
	badLuck float64
	// skew is how much faster or slower than the others a clock may run.
	skew float64
	// batchFor is how long input may pile up before a node looks at it.
	batchFor time.Duration

	snapshotEvery, keepEntries uint64
	maxEntries, maxInflight    int
	maxSessions                int
	thinkFor                   time.Duration
}

func newPlan(rng *rand.Rand) plan {
	sometimes := func(chance, upTo float64) float64 {
		if rng.Float64() < chance {
			return rng.Float64() * upTo
		}
		return 0
	}
	every := func(chance float64, from, to time.Duration) time.Duration {
		if rng.Float64() < chance {
			return between(rng, from, to)
		}
		return 0
	}
	maxEntries := 1 + rng.IntN(20)
	if rng.IntN(4) == 0 {
		maxEntries = 1
	}
	return plan{
		nodes:     []int{1, 2, 3, 3, 3, 3, 3, 4, 5, 5, 5, 5}[rng.IntN(12)],
		clients:   2 + rng.IntN(5),
		keys:      1 + rng.IntN(4),
		faultsFor: between(rng, 3*time.Second, 10*time.Second),

		lose:      sometimes(0.6, 0.3),
		duplicate: sometimes(0.5, 0.2),
		delay:     sometimes(0.5, 0.2),
		latency:   between(rng, time.Millisecond, 20*time.Millisecond),
		longDelay: between(rng, 50*time.Millisecond, time.Second),

		crashEvery:     every(0.7, 200*time.Millisecond, 3*time.Second),
		partitionEvery: every(0.7, 200*time.Millisecond, 3*time.Second),
		pauseEvery:     every(0.4, 300*time.Millisecond, 3*time.Second),
		transferEvery:  every(0.3, 300*time.Millisecond, 3*time.Second),
		badLuck:        sometimes(0.5, 0.5),
		skew:           sometimes(0.5, 0.4),
		batchFor:       between(rng, 0, 5*time.Millisecond),

		snapshotEvery: uint64(3 + rng.IntN(60)),
		keepEntries:   uint64(rng.IntN(10)),
		maxEntries:    maxEntries,
		maxInflight:   1 + rng.IntN(100),
		maxSessions:   1 + rng.IntN(20),
		thinkFor:      between(rng, time.Millisecond, 150*time.Millisecond),
	}
}

func (p plan) String() string {
	return fmt.Sprintf("%d nodes, %d clients, %d keys, faults for %v\n"+
		"messages: %.0f%% lost, %.0f%% duplicated, up to %v, and %.0f%% up to %v\n"+
		"a crash every %v, partition %v, pause %v, handover %v (0s: never)\n"+
		"a crash after %.0f%% of votes, elections and commits, clocks off by up to %.0f%%",
		p.nodes, p.clients, p.keys, ms(p.faultsFor),
		100*p.lose, 100*p.duplicate, ms(p.latency), 100*p.delay, ms(p.longDelay),
		ms(p.crashEvery), ms(p.partitionEvery), ms(p.pauseEvery), ms(p.transferEvery), 100*p.badLuck, 100*p.skew)
}

func ms(d time.Duration) time.Duration { return d.Round(time.Millisecond) }

func between(rng *rand.Rand, from, to time.Duration) time.Duration {
	return from + time.Duration(rng.Int64N(int64(to-from)+1))
}
