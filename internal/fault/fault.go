// Package fault names the mistakes that can be switched on to check that the
// simulator notices them. Each one is a bug that is easy to write and, in most
// cases, that somebody has shipped.
//
// Only the simulator sets a Bug. The server has no option for it, and because
// this package is internal, code outside the module cannot set one either.
package fault

import "fmt"

// Bug is one deliberate mistake. The zero value is correct behaviour.
type Bug uint8

const (
	None Bug = iota
	ForgetVote
	VoteForStaleLog
	CommitOldTerm
	CommitUnmatched
	TruncateOnAppend
	SkipFsync
	KeepTornTail
	RenameBeforeFsync
	StaleLeaderRead
	ReadBeforeNoop
	NoDedup
	SnapshotWithoutSessions
	count
)

type info struct{ name, what string }

var infos = [count]info{
	None:                    {"none", "correct behaviour"},
	ForgetVote:              {"forget-vote", "the vote is not written to disk, so a restarted node can vote twice in a term"},
	VoteForStaleLog:         {"vote-for-stale-log", "votes are given without comparing logs"},
	CommitOldTerm:           {"commit-old-term", "entries from earlier terms are committed by counting copies (figure 8 of the Raft paper)"},
	CommitUnmatched:         {"commit-unmatched", "a follower commits up to its last entry, not up to the last entry the leader confirmed"},
	TruncateOnAppend:        {"truncate-on-append", "a follower cuts its log at every append, even when nothing conflicts"},
	SkipFsync:               {"skip-fsync", "the log is written but not flushed before answering"},
	KeepTornTail:            {"keep-torn-tail", "a half-written record is left in the log after a crash and new ones are added behind it"},
	RenameBeforeFsync:       {"rename-before-fsync", "a snapshot file is moved into place before its content is flushed"},
	StaleLeaderRead:         {"stale-leader-read", "a leader answers reads without checking that it still leads"},
	ReadBeforeNoop:          {"read-before-noop", "a new leader answers reads before it knows what is committed"},
	NoDedup:                 {"no-dedup", "a retried write is applied again"},
	SnapshotWithoutSessions: {"snapshot-without-sessions", "snapshots leave out the client sessions"},
}

// All lists every bug, without None.
func All() []Bug {
	all := make([]Bug, 0, count-1)
	for b := None + 1; b < count; b++ {
		all = append(all, b)
	}
	return all
}

// Parse finds a bug by name.
func Parse(name string) (Bug, error) {
	for b := None; b < count; b++ {
		if infos[b].name == name {
			return b, nil
		}
	}
	return None, fmt.Errorf("unknown bug %q", name)
}

func (b Bug) String() string { return infos[b].name }

// What says in a few words what goes wrong.
func (b Bug) What() string { return infos[b].what }
