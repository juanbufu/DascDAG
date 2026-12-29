package xdag

import (
	"bytes"
	"compress/gzip"
	"encoding/gob"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// Gob always begins with a positive message length; a leading zero byte identifies gzip of the
// same gob-encoded DAGTxRespMsg payload (identical wire convention to forwardwire.go).
const (
	txRespGzipMarker   byte = 0
	txRespGzipMinBytes      = 4096
	maxTxRespPlain          = 100 << 20

	defaultTxRespDedupMaxSlots = 200_000
	defaultTxRespDedupTTL      = 15 * time.Second
)

func compactTxResp(payload []byte) ([]byte, error) {
	if len(payload) < txRespGzipMinBytes || len(payload) > maxTxRespPlain {
		return payload, nil
	}

	var buf bytes.Buffer
	buf.WriteByte(txRespGzipMarker)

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

func decodeTxResp(payload []byte, msg *message.DAGTxRespMsg) error {
	if len(payload) > 0 && payload[0] == txRespGzipMarker {
		reader, err := gzip.NewReader(bytes.NewReader(payload[1:]))
		if err != nil {
			return err
		}
		defer reader.Close()

		payload, err = io.ReadAll(io.LimitReader(reader, maxTxRespPlain+1))
		if err != nil {
			return err
		}

		if len(payload) > maxTxRespPlain {
			return fmt.Errorf("tx response payload exceeds %d bytes", maxTxRespPlain)
		}
	}

	return gob.NewDecoder(bytes.NewReader(payload)).Decode(msg)
}

type txRespSlotKey struct {
	dest      nodetopo.NodeInfo
	blockHash [32]byte
	index     uint32
}

type txRespEntry struct {
	token     uint64
	expiresAt time.Time
}

type txRespOrderItem struct {
	key       txRespSlotKey
	token     uint64
	expiresAt time.Time
}

type txRespToken struct {
	keys      []txRespSlotKey
	remaining int
}

// txRespDedup tracks in-flight DAGTxResp tx slots per (destination, blockHash, index) with a
// strict memory bound (maxSlots) and a safety timeout (ttl). Entries are released immediately
// when the corresponding outbound send finishes, fails, or is rejected; expired entries are purged
// automatically so timeout retries are never permanently suppressed.
type txRespDedup struct {
	mu        sync.Mutex
	maxSlots  int
	ttl       time.Duration
	nextToken uint64
	entries   map[txRespSlotKey]txRespEntry
	tokens    map[uint64]*txRespToken
	order     []txRespOrderItem
	orderHead int
}

func newTxRespDedup(maxSlots int, ttl time.Duration) *txRespDedup {
	if maxSlots <= 0 {
		maxSlots = defaultTxRespDedupMaxSlots
	}

	if ttl <= 0 {
		ttl = defaultTxRespDedupTTL
	}

	return &txRespDedup{
		maxSlots:  maxSlots,
		ttl:       ttl,
		nextToken: 1,
		entries:   make(map[txRespSlotKey]txRespEntry),
		tokens:    make(map[uint64]*txRespToken),
	}
}

// reserve filters out indexes already in-flight for (dest, blockHash) and registers the newly
// admitted indexes under a returned release token. Memory stays strictly <= maxSlots via FIFO
// eviction of oldest metadata (fail-open: real replies are never dropped due to table capacity).
func (d *txRespDedup) reserve(
	dest nodetopo.NodeInfo,
	blockHash [32]byte,
	indexes []uint32,
	now time.Time,
) (admitted []uint32, token uint64, skipped int) {
	if len(indexes) == 0 {
		return nil, 0, 0
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	d.purgeExpiredLocked(now)

	seen := make(map[uint32]struct{}, len(indexes))
	admitted = make([]uint32, 0, len(indexes))

	for _, idx := range indexes {
		if _, dup := seen[idx]; dup {
			continue
		}
		seen[idx] = struct{}{}

		k := txRespSlotKey{dest: dest, blockHash: blockHash, index: idx}
		if e, ok := d.entries[k]; ok {
			if now.Before(e.expiresAt) {
				skipped++
				continue
			}
			d.removeEntryLocked(k, e.token)
		}

		admitted = append(admitted, idx)
	}

	if len(admitted) == 0 {
		return nil, 0, skipped
	}

	token = d.nextToken
	d.nextToken++

	expiresAt := now.Add(d.ttl)
	keys := make([]txRespSlotKey, 0, len(admitted))

	for _, idx := range admitted {
		k := txRespSlotKey{dest: dest, blockHash: blockHash, index: idx}
		d.entries[k] = txRespEntry{token: token, expiresAt: expiresAt}
		d.order = append(d.order, txRespOrderItem{key: k, token: token, expiresAt: expiresAt})
		keys = append(keys, k)
	}

	d.tokens[token] = &txRespToken{keys: keys, remaining: len(keys)}

	for len(d.entries) > d.maxSlots && d.orderHead < len(d.order) {
		it := d.order[d.orderHead]
		d.order[d.orderHead] = txRespOrderItem{}
		d.orderHead++
		d.removeEntryLocked(it.key, it.token)
	}

	d.compactOrderLocked()

	return admitted, token, skipped
}

// release immediately removes all in-flight slots associated with token. Idempotent.
func (d *txRespDedup) release(token uint64) {
	if token == 0 {
		return
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	tok, ok := d.tokens[token]
	if !ok {
		return
	}

	delete(d.tokens, token)

	for _, k := range tok.keys {
		if e, exists := d.entries[k]; exists && e.token == token {
			delete(d.entries, k)
		}
	}

	if len(d.entries) == 0 {
		d.order = d.order[:0]
		d.orderHead = 0
	}
}

func (d *txRespDedup) size() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	return len(d.entries)
}

func (d *txRespDedup) tokenCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	return len(d.tokens)
}

func (d *txRespDedup) purgeExpiredLocked(now time.Time) {
	for d.orderHead < len(d.order) {
		it := d.order[d.orderHead]
		if now.Before(it.expiresAt) {
			break
		}

		d.order[d.orderHead] = txRespOrderItem{}
		d.orderHead++
		d.removeEntryLocked(it.key, it.token)
	}

	d.compactOrderLocked()
}

func (d *txRespDedup) removeEntryLocked(k txRespSlotKey, token uint64) {
	e, ok := d.entries[k]
	if !ok || e.token != token {
		return
	}

	delete(d.entries, k)

	if tok, exists := d.tokens[token]; exists {
		tok.remaining--
		if tok.remaining <= 0 {
			delete(d.tokens, token)
		}
	}
}

func (d *txRespDedup) compactOrderLocked() {
	if d.orderHead == 0 {
		return
	}

	if d.orderHead == len(d.order) {
		d.order = d.order[:0]
		d.orderHead = 0
		return
	}

	if d.orderHead >= 1024 && d.orderHead*2 >= len(d.order) {
		remaining := len(d.order) - d.orderHead
		copy(d.order[:remaining], d.order[d.orderHead:])
		for i := remaining; i < len(d.order); i++ {
			d.order[i] = txRespOrderItem{}
		}
		d.order = d.order[:remaining]
		d.orderHead = 0
	}
}
