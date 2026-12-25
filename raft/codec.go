package raft

import (
	"encoding/binary"

	"github.com/MohamedElGourany/quorum/internal/wire"
)

// AppendEntry appends the encoding of e to b.
func AppendEntry(b []byte, e Entry) []byte {
	b = binary.AppendUvarint(b, e.Term)
	b = binary.AppendUvarint(b, e.Index)
	b = append(b, byte(e.Kind))
	return wire.AppendBytes(b, e.Data)
}

// ReadEntry reads what AppendEntry wrote. Failures show in r.Err.
func ReadEntry(r *wire.Reader) Entry {
	return Entry{Term: r.Uvarint(), Index: r.Uvarint(), Kind: EntryKind(r.Byte()), Data: r.Bytes()}
}

// AppendMessage appends the encoding of m to b.
func AppendMessage(b []byte, m Message) []byte {
	b = append(b, byte(m.Type))
	for _, v := range []uint64{
		uint64(m.From), uint64(m.To), m.Term, m.LogIndex, m.LogTerm, m.Commit,
		m.Round, m.Match, m.ConflictTerm, m.ConflictIndex,
	} {
		b = binary.AppendUvarint(b, v)
	}
	b = wire.AppendBool(b, m.Reject)
	b = binary.AppendUvarint(b, uint64(len(m.Entries)))
	for _, e := range m.Entries {
		b = AppendEntry(b, e)
	}
	b = wire.AppendBool(b, m.Snapshot != nil)
	if m.Snapshot != nil {
		b = binary.AppendUvarint(b, m.Snapshot.Index)
		b = binary.AppendUvarint(b, m.Snapshot.Term)
		b = wire.AppendBytes(b, m.Snapshot.Data)
	}
	return b
}

// DecodeMessage reads what AppendMessage wrote. The input comes from the
// network, so besides the encoding it checks what Raft.Step relies on. The
// result points into b.
func DecodeMessage(b []byte) (Message, error) {
	r := wire.NewReader(b)
	m := Message{Type: MessageType(r.Byte())}
	from, to := r.Uvarint(), r.Uvarint()
	m.From, m.To = NodeID(from), NodeID(to)
	for _, v := range []*uint64{
		&m.Term, &m.LogIndex, &m.LogTerm, &m.Commit,
		&m.Round, &m.Match, &m.ConflictTerm, &m.ConflictIndex,
	} {
		*v = r.Uvarint()
	}
	m.Reject = r.Bool()
	if n := r.Count(); n > 0 {
		m.Entries = make([]Entry, 0, min(n, 1024))
		for range n {
			m.Entries = append(m.Entries, ReadEntry(r))
		}
	}
	if r.Bool() {
		m.Snapshot = &Snapshot{Index: r.Uvarint(), Term: r.Uvarint(), Data: r.Bytes()}
	}
	if err := r.Close(); err != nil {
		return Message{}, err
	}
	if !m.wellFormed() {
		return Message{}, wire.ErrMalformed
	}
	return m, nil
}

// wellFormed checks the parts of a message against each other.
func (m *Message) wellFormed() bool {
	if m.Type == 0 || m.Type >= msgTypeEnd || (m.Type == MsgSnapshot) != (m.Snapshot != nil) {
		return false
	}
	index, term := m.LogIndex, m.LogTerm
	for _, e := range m.Entries {
		if e.Index != index+1 || e.Term < term || e.Term > m.Term {
			return false
		}
		index, term = e.Index, e.Term
	}
	return true
}
