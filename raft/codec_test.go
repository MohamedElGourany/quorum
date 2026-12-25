package raft

import (
	"reflect"
	"testing"
)

func sampleMessages() []Message {
	return []Message{
		{Type: MsgVote, From: 1, To: 2, Term: 7, LogIndex: 300, LogTerm: 6},
		{Type: MsgAppend, From: 1, To: 2, Term: 7, LogIndex: 3, LogTerm: 5, Commit: 2, Round: 900, Entries: []Entry{
			{Term: 5, Index: 4, Kind: EntryCommand, Data: []byte("hello")},
			{Term: 7, Index: 5, Kind: EntryNoop, Data: []byte{}},
		}},
		{Type: MsgAppendReply, From: 2, To: 1, Term: 7, Reject: true, LogIndex: 9, ConflictIndex: 4, ConflictTerm: 2, Round: 1},
		{Type: MsgSnapshot, From: 1, To: 3, Term: 7, Snapshot: &Snapshot{Index: 40, Term: 6, Data: []byte("state")}},
	}
}

func TestMessagesSurviveTheTrip(t *testing.T) {
	for _, m := range sampleMessages() {
		b := AppendMessage(nil, m)
		got, err := DecodeMessage(b)
		if err != nil || !reflect.DeepEqual(got, m) {
			t.Errorf("%v came back as %+v (%v), sent %+v", m.Type, got, err, m)
		}
		for i := range b {
			if _, err := DecodeMessage(b[:i]); err == nil {
				t.Errorf("%v cut to %d of %d bytes was accepted", m.Type, i, len(b))
			}
		}
	}
}

func TestDecodeRefusesInconsistentMessages(t *testing.T) {
	for name, m := range map[string]Message{
		"no type":               {},
		"snapshot without data": {Type: MsgSnapshot},
		"gap in entries":        {Type: MsgAppend, Term: 1, Entries: []Entry{{Index: 2, Term: 1}}},
		"entry from the future": {Type: MsgAppend, Term: 1, Entries: []Entry{{Index: 1, Term: 2}}},
	} {
		if _, err := DecodeMessage(AppendMessage(nil, m)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// Whatever arrives, decoding must not crash, and what it accepts must not crash
// a follower.
func FuzzStep(f *testing.F) {
	for _, m := range sampleMessages() {
		f.Add(AppendMessage(nil, m))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := DecodeMessage(b)
		if err != nil {
			return
		}
		r, err := New(Config{ID: 1, Peers: []NodeID{1, 2, 3}, ElectionTicks: 10, HeartbeatTicks: 2}, State{})
		if err != nil {
			t.Fatal(err)
		}
		m.From, m.To = 2, 1
		r.Step(m)
		r.Output()
	})
}
