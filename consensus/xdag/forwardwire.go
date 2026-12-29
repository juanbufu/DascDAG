package xdag

import (
	"bytes"
	"compress/gzip"
	"encoding/gob"
	"fmt"
	"io"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

// Gob starts with a positive message length. Zero identifies gzip of the same gob payload.
const forwardGzipMarker byte = 0
const maxForwardPlain = 100 << 20

func compactForward(payload []byte) ([]byte, error) {
	if len(payload) < 4096 || len(payload) > maxForwardPlain {
		return payload, nil
	}

	var buf bytes.Buffer
	buf.WriteByte(forwardGzipMarker)
	writer, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	_, writeErr := writer.Write(payload)
	if err = writer.Close(); writeErr != nil {
		return nil, writeErr
	}
	if err != nil {
		return nil, err
	}
	if buf.Len() >= len(payload) {
		return payload, nil
	}
	return buf.Bytes(), nil
}

func decodeForward(payload []byte, msg *message.ReceiveTxsMsg) error {
	if len(payload) > 0 && payload[0] == forwardGzipMarker {
		reader, err := gzip.NewReader(bytes.NewReader(payload[1:]))
		if err != nil {
			return err
		}
		defer reader.Close()
		payload, err = io.ReadAll(io.LimitReader(reader, maxForwardPlain+1))
		if err != nil {
			return err
		}
		if len(payload) > maxForwardPlain {
			return fmt.Errorf("forward payload exceeds %d bytes", maxForwardPlain)
		}
	}
	return gob.NewDecoder(bytes.NewReader(payload)).Decode(msg)
}
