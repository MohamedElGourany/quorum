package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/MohamedElGourany/quorum/internal/wire"
	"github.com/MohamedElGourany/quorum/raft"
)

// The log file is a sequence of frames. One frame holds everything from one
// Save, and Save flushes it before the next one is written. So after a crash
// only the last frame can be damaged, and damage anywhere else is not a torn
// write but a broken disk. The two need different answers: a torn frame was
// never confirmed to anyone and can go, a broken one may hold entries that this
// node has promised to keep.
//
//	magic    4 bytes
//	checksum 4 bytes, CRC-32C of everything after it
//	offset   8 bytes, where the frame starts in the file
//	length   4 bytes
//	payload
//
// The offset makes a frame valid in one place only. A log that stores a copy of
// another log file as a value does not confuse recovery.
const frameHeader = 20

var (
	frameMagic = []byte("QLOG")
	castagnoli = crc32.MakeTable(crc32.Castagnoli)
)

// appendFrame appends the frame that will start at offset in the file.
func appendFrame(b []byte, offset int64, hs *raft.HardState, entries []raft.Entry) []byte {
	start := len(b)
	b = append(b, frameMagic...)
	b = append(b, make([]byte, frameHeader-len(frameMagic))...)
	b = wire.AppendBool(b, hs != nil)
	if hs != nil {
		b = binary.AppendUvarint(b, hs.Term)
		b = binary.AppendUvarint(b, uint64(hs.Vote))
	}
	b = binary.AppendUvarint(b, uint64(len(entries)))
	for _, e := range entries {
		b = raft.AppendEntry(b, e)
	}
	frame := b[start:]
	binary.LittleEndian.PutUint64(frame[8:], uint64(offset))
	binary.LittleEndian.PutUint32(frame[16:], uint32(len(frame)-frameHeader))
	binary.LittleEndian.PutUint32(frame[4:], crc32.Checksum(frame[8:], castagnoli))
	return b
}

// frameAt returns the payload of the frame at offset, if there is a whole one.
func frameAt(file []byte, offset int) (payload []byte, ok bool) {
	b := file[offset:]
	if len(b) < frameHeader || !bytes.HasPrefix(b, frameMagic) || binary.LittleEndian.Uint64(b[8:]) != uint64(offset) {
		return nil, false
	}
	size := binary.LittleEndian.Uint32(b[16:])
	if uint64(size) > uint64(len(b)-frameHeader) {
		return nil, false
	}
	b = b[:frameHeader+int(size)]
	return b[frameHeader:], crc32.Checksum(b[8:], castagnoli) == binary.LittleEndian.Uint32(b[4:])
}

// logContent is what a log file says, before it is combined with a snapshot.
type logContent struct {
	hs      raft.HardState
	entries []raft.Entry
	// size is where the last whole frame ends. The file may go on with a torn one.
	size int64
}

func readLog(file []byte) (logContent, error) {
	var c logContent
	offset := 0
	for offset < len(file) {
		payload, ok := frameAt(file, offset)
		if !ok {
			// Is anything valid behind it? Then this is not the end of the log.
			for i := offset + 1; ; i++ {
				next := bytes.Index(file[i:], frameMagic)
				if next < 0 {
					break
				}
				i += next
				if _, ok := frameAt(file, i); ok {
					return c, fmt.Errorf("the log is damaged at byte %d, with valid data at byte %d behind it", offset, i)
				}
			}
			break
		}
		if err := c.replay(payload); err != nil {
			return c, fmt.Errorf("the log frame at byte %d: %w", offset, err)
		}
		offset += frameHeader + len(payload)
	}
	c.size = int64(offset)
	return c, nil
}

func (c *logContent) replay(payload []byte) error {
	r := wire.NewReader(payload)
	if r.Bool() {
		c.hs.Term = r.Uvarint()
		c.hs.Vote = raft.NodeID(r.Uvarint())
	}
	n := r.Count()
	for i := range n {
		e := raft.ReadEntry(r)
		if i == 0 && len(c.entries) > 0 {
			// The first entry of a frame replaces what was there from its index on.
			first := c.entries[0].Index
			if e.Index < first || e.Index > first+uint64(len(c.entries)) {
				return fmt.Errorf("entry %d does not connect to the entries before it", e.Index)
			}
			c.entries = c.entries[:e.Index-first]
		}
		c.entries = append(c.entries, e)
	}
	return r.Close()
}
