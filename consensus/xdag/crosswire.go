package xdag

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"fmt"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

// A gob message begins with a positive byte count. Zero identifies the compact representation.
const compactBatchMarker byte = 0
const compactEntrySize = 32 + 8 + 8

type compactBatch struct {
	Header  committee.BatchHeader
	Entries []byte
}

func encodeBatch(b *committee.BatchHeader, compact bool) (*message.CrossReportMsg, error) {
	var buf bytes.Buffer
	var wire any = b

	if compact {
		c := compactBatch{Header: *b, Entries: make([]byte, 0, len(b.Entries)*compactEntrySize)}
		c.Header.Entries = nil

		for _, e := range b.Entries {
			c.Entries = append(c.Entries, e.Hash[:]...)
			c.Entries = binary.BigEndian.AppendUint64(c.Entries, uint64(e.DstShard))
			c.Entries = binary.BigEndian.AppendUint64(c.Entries, uint64(e.CreateNs))
		}

		buf.WriteByte(compactBatchMarker)
		wire = &c
	}

	if err := gob.NewEncoder(&buf).Encode(wire); err != nil {
		return nil, fmt.Errorf("encode batch header: %w", err)
	}

	return &message.CrossReportMsg{Envelope: buf.Bytes()}, nil
}

func decodeBatch(envelope []byte) (*committee.BatchHeader, error) {
	if len(envelope) == 0 {
		return nil, fmt.Errorf("empty batch envelope")
	}

	if envelope[0] != compactBatchMarker {
		var header committee.BatchHeader
		if err := gob.NewDecoder(bytes.NewReader(envelope)).Decode(&header); err != nil {
			return nil, fmt.Errorf("decode batch header: %w", err)
		}

		return &header, nil
	}

	var c compactBatch
	if err := gob.NewDecoder(bytes.NewReader(envelope[1:])).Decode(&c); err != nil {
		return nil, fmt.Errorf("decode compact batch header: %w", err)
	}

	if len(c.Header.Entries) != 0 || len(c.Entries)%compactEntrySize != 0 {
		return nil, fmt.Errorf("invalid compact batch entries")
	}

	if len(c.Entries) == 0 {
		return &c.Header, nil
	}

	c.Header.Entries = make([]committee.CrossEntry, len(c.Entries)/compactEntrySize)
	for i := range c.Header.Entries {
		b := c.Entries[i*compactEntrySize:][:compactEntrySize]
		e := &c.Header.Entries[i]
		copy(e.Hash[:], b[:32])
		e.DstShard = int64(binary.BigEndian.Uint64(b[32:40]))
		e.CreateNs = int64(binary.BigEndian.Uint64(b[40:48]))
	}

	return &c.Header, nil
}
