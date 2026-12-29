package xdag

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"log/slog"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// Compact block relay. Every tx of a shard already reaches every sibling once (the coordinator
// forwards injected txs and authorized credits), so a gossiped DAG block carries only the hashes of its
// txs. The receiver rebuilds the tx list from its pending pool and the txs of recently inserted blocks,
// fetches the few it lacks from the sender (then from the other siblings), and only then verifies the
// block exactly as before: tx root against the signed header, proposer, seal and parents. Consensus
// validation is unchanged; only the bytes on the wire differ.

const (
	// recentTxTTL keeps the txs of inserted blocks available to rebuild concurrent blocks that carry
	// the same txs (parallel mining) or arrive late.
	recentTxTTL = 30 * time.Second
	// txFetchGrace: a sibling's block often overtakes the coordinator's forward of the same txs (the
	// forward is queued behind other bulk traffic), so the first fetch waits this long for the forward.
	txFetchGrace = time.Second
	// txFetchEvery is the base interval of missing-tx fetches (exponential backoff, capped at 8x).
	txFetchEvery = 500 * time.Millisecond
)

// partialBlock is a compact block waiting for some of its txs.
type partialBlock struct {
	msg     *message.DAGBlockGossipMsg
	hashes  [][32]byte
	txs     []*transaction.Transaction
	missing int
	from    nodetopo.NodeInfo
	at      time.Time
	tries   int
}

type recentTx struct {
	tx *transaction.Transaction
	at time.Time
}

// compactState holds the receiver side of compact relay.
type compactState struct {
	recent      map[[32]byte]recentTx
	recentOrder [][32]byte
	partial     map[[32]byte]*partialBlock
	txRespDedup *txRespDedup

	// statistics (logged at close)
	compactIn, txsIn, txsLocal, txsFetched, fetchReqs, fetchServed, fetchDedupSkipped int64
}

func newCompactState() *compactState {
	return &compactState{recent: make(map[[32]byte]recentTx), partial: make(map[[32]byte]*partialBlock)}
}

// compactOf returns the wire form of a block: header and seal, tx hashes instead of tx bodies.
func compactOf(msg *message.DAGBlockGossipMsg, hashes [][32]byte) *message.DAGBlockGossipMsg {
	out := *msg
	b := *msg.Block
	b.TxList = nil
	out.Block = &b
	out.TxHashes = make([]byte, 0, 32*len(hashes))

	for _, h := range hashes {
		out.TxHashes = append(out.TxHashes, h[:]...)
	}

	return &out
}

// rememberTxs keeps the txs of an inserted block for recentTxTTL.
func (n *Node) rememberTxs(msg *message.DAGBlockGossipMsg, hashes [][32]byte, now time.Time) {
	c := n.compact

	for i := range msg.Block.TxList {
		if i >= len(hashes) {
			break
		}

		if _, ok := c.recent[hashes[i]]; !ok {
			c.recentOrder = append(c.recentOrder, hashes[i])
		}

		c.recent[hashes[i]] = recentTx{tx: &msg.Block.TxList[i], at: now}
	}

	cut := 0
	for cut < len(c.recentOrder) {
		r, ok := c.recent[c.recentOrder[cut]]
		if ok && now.Sub(r.at) < recentTxTTL {
			break
		}

		if ok {
			delete(c.recent, c.recentOrder[cut])
		}

		cut++
	}

	c.recentOrder = c.recentOrder[cut:]
}

// lookupTx finds a tx by hash in the pending pool or among recently inserted blocks.
func (n *Node) lookupTx(h [32]byte) *transaction.Transaction {
	if pt, ok := n.shard.pending.txs[h]; ok {
		return &pt.tx
	}

	if r, ok := n.compact.recent[h]; ok {
		return r.tx
	}

	return nil
}

// receiveCompact rebuilds a compact block. It returns the full block when every tx is known;
// otherwise it parks the block and asks the sender for the missing txs.
func (n *Node) receiveCompact(ctx context.Context, msg *message.DAGBlockGossipMsg, now time.Time) (*message.DAGBlockGossipMsg, error) {
	c := n.compact

	if len(msg.TxHashes)%32 != 0 {
		return nil, fmt.Errorf("compact block %x: malformed tx hash list", msg.BlockHash[:4])
	}

	if _, parked := c.partial[msg.BlockHash]; parked || n.engine.HasBlock(msg.BlockHash) {
		return nil, nil
	}

	cnt := len(msg.TxHashes) / 32
	p := &partialBlock{msg: msg, hashes: make([][32]byte, cnt), txs: make([]*transaction.Transaction, cnt),
		from: nodetopo.NodeInfo{ShardID: msg.ShardID, NodeID: msg.NodeID}}

	c.compactIn++
	c.txsIn += int64(cnt)

	for i := range cnt {
		copy(p.hashes[i][:], msg.TxHashes[32*i:32*(i+1)])
	}

	if n.fill(p) == 0 {
		return n.rebuild(p), nil
	}

	// Txs forwarded in this very step may still sit in the ingress pool.
	if err := n.ingestTxPool(); err != nil {
		return nil, err
	}

	if n.fill(p) == 0 {
		return n.rebuild(p), nil
	}

	p.at = now // first fetch after txFetchGrace (retryPartial)
	c.partial[msg.BlockHash] = p

	return nil, nil
}

// fill resolves the unknown txs of p locally and returns how many are still missing.
func (n *Node) fill(p *partialBlock) int {
	p.missing = 0

	for i, h := range p.hashes {
		if p.txs[i] != nil {
			continue
		}

		if tx := n.lookupTx(h); tx != nil {
			p.txs[i] = tx
			n.compact.txsLocal++
		} else {
			p.missing++
		}
	}

	return p.missing
}

func (n *Node) rebuild(p *partialBlock) *message.DAGBlockGossipMsg {
	out := *p.msg
	b := *p.msg.Block
	b.TxList = make([]transaction.Transaction, len(p.txs))

	for i, tx := range p.txs {
		b.TxList[i] = *tx
	}

	out.Block = &b
	out.TxHashes = nil

	return &out
}

// requestTxs asks for the missing txs of p: first the sender, then the other siblings in turn.
func (n *Node) requestTxs(ctx context.Context, p *partialBlock, now time.Time) {
	var idx []uint32

	for i, tx := range p.txs {
		if tx == nil {
			idx = append(idx, uint32(i))
		}
	}

	if len(idx) == 0 {
		return
	}

	dest := p.from

	if p.tries > 0 {
		if peers, err := n.shardPeers(); err == nil && len(peers) > 0 {
			dest = peers[(p.tries-1)%len(peers)]
		}
	}

	p.at = now
	p.tries++
	n.compact.fetchReqs++

	req := &message.DAGTxReqMsg{BlockHash: p.msg.BlockHash, Indexes: idx, ShardID: n.lp.ShardID, NodeID: n.lp.NodeID}
	if err := n.broadcast(ctx, []nodetopo.NodeInfo{dest}, req); err != nil {
		slog.ErrorContext(ctx, "request missing block txs failed", "err", err)
	}
}

// retryPartial completes parked blocks from txs that arrived meanwhile and re-requests the rest with
// backoff. Completed blocks go through the normal verification and insertion.
func (n *Node) retryPartial(ctx context.Context, now time.Time) {
	c := n.compact

	for h, p := range c.partial {
		if n.engine.HasBlock(h) {
			delete(c.partial, h)
			continue
		}

		if n.fill(p) == 0 {
			delete(c.partial, h)
			n.insertRebuilt(ctx, p)

			continue
		}

		wait := txFetchGrace
		if p.tries > 0 {
			wait = txFetchEvery << min(p.tries-1, maxResendShift)
		}

		if now.Sub(p.at) >= wait {
			n.requestTxs(ctx, p, now)
		}
	}
}

func (n *Node) insertRebuilt(ctx context.Context, p *partialBlock) {
	if err := n.insertBlock(ctx, n.rebuild(p), p.from); err != nil {
		slog.WarnContext(ctx, "rebuilt compact block rejected", "block", fmt.Sprintf("%x", p.msg.BlockHash[:4]), "err", err)
	}
}

// handleTxReq serves txs of a block this node holds (inserted, orphaned or itself being rebuilt).
func (n *Node) handleTxReq(ctx context.Context, payload []byte) error {
	var req message.DAGTxReqMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&req); err != nil {
		return fmt.Errorf("decode tx request: %w", err)
	}

	var list []transaction.Transaction

	if sb, ok := n.shard.blocks[req.BlockHash]; ok {
		list = sb.msg.Block.TxList
	} else if o, ok := n.shard.orphans[req.BlockHash]; ok {
		list = o.msg.Block.TxList
	}

	if !n.cfg.DAG.OptimizeTxResp {
		resp := &message.DAGTxRespMsg{BlockHash: req.BlockHash, ShardID: n.lp.ShardID, NodeID: n.lp.NodeID}

		for _, i := range req.Indexes {
			if int(i) < len(list) {
				resp.Indexes = append(resp.Indexes, i)
				resp.Txs = append(resp.Txs, list[i])
			}
		}

		if len(resp.Txs) == 0 {
			return nil
		}

		n.compact.fetchServed += int64(len(resp.Txs))

		return n.broadcast(ctx, []nodetopo.NodeInfo{{ShardID: req.ShardID, NodeID: req.NodeID}}, resp)
	}

	validIdx := make([]uint32, 0, len(req.Indexes))
	for _, i := range req.Indexes {
		if int(i) < len(list) {
			validIdx = append(validIdx, i)
		}
	}

	if len(validIdx) == 0 {
		return nil
	}

	dest := nodetopo.NodeInfo{ShardID: req.ShardID, NodeID: req.NodeID}
	dedup := n.compact.txRespDedup
	if dedup == nil {
		dedup = newTxRespDedup(defaultTxRespDedupMaxSlots, defaultTxRespDedupTTL)
		n.compact.txRespDedup = dedup
	}

	admitted, token, skipped := dedup.reserve(dest, req.BlockHash, validIdx, time.Now())
	if skipped > 0 {
		n.compact.fetchDedupSkipped += int64(skipped)
		if d := n.out.diagnostics; d != nil {
			d.txRespDedupSkipped += int64(skipped)
		}
	}

	if len(admitted) == 0 {
		return nil
	}

	handedOff := false
	defer func() {
		if !handedOff {
			dedup.release(token)
		}
	}()

	resp := &message.DAGTxRespMsg{
		BlockHash: req.BlockHash,
		ShardID:   n.lp.ShardID,
		NodeID:    n.lp.NodeID,
		Indexes:   make([]uint32, 0, len(admitted)),
		Txs:       make([]transaction.Transaction, 0, len(admitted)),
	}
	for _, i := range admitted {
		resp.Indexes = append(resp.Indexes, i)
		resp.Txs = append(resp.Txs, list[i])
	}

	w, err := message.WrapMsg(resp)
	if err != nil {
		return fmt.Errorf("wrap tx response: %w", err)
	}

	original := len(w.GetPayload())
	compressed, err := compactTxResp(w.GetPayload())
	if err != nil {
		return fmt.Errorf("compress tx response: %w", err)
	}
	w.Payload = compressed

	if d := n.out.diagnostics; d != nil {
		d.txRespSaved += int64(original - len(compressed))
	}

	if n.outbox == nil {
		sc := network.NewSendCompletion(func() { dedup.release(token) })
		sendCtx := network.WithSendCompletion(ctx, sc)
		n.compact.fetchServed += int64(len(resp.Txs))
		n.out.add(w, "", dest)
		n.conn.GroupBroadcastMessage(sendCtx, []nodetopo.NodeInfo{dest}, w)
		if sc.Taken() {
			handedOff = true
		}
		return nil
	}

	if n.outbox.sendWithDone(dest, w, func() { dedup.release(token) }) {
		handedOff = true
		n.compact.fetchServed += int64(len(resp.Txs))
		n.out.add(w, "", dest)
	}

	return nil
}

// handleTxResp fills a parked block. A tx is accepted only if its hash is the one the block lists, so
// a wrong answer cannot change the block (the tx root check would reject it anyway).
func (n *Node) handleTxResp(ctx context.Context, payload []byte) error {
	var resp message.DAGTxRespMsg
	if err := decodeTxResp(payload, &resp); err != nil {
		return fmt.Errorf("decode tx response: %w", err)
	}

	d := n.out.diagnostics
	if d != nil {
		d.replySlots += int64(len(resp.Txs))
	}
	p, ok := n.compact.partial[resp.BlockHash]
	if !ok || len(resp.Indexes) != len(resp.Txs) {
		if d != nil {
			if len(resp.Indexes) != len(resp.Txs) {
				d.replyInvalid += int64(len(resp.Txs))
			} else {
				d.replyUnused += int64(len(resp.Txs))
			}
		}
		return nil
	}

	for k, i := range resp.Indexes {
		if int(i) >= len(p.txs) || p.txs[i] != nil {
			if d != nil {
				if int(i) >= len(p.txs) {
					d.replyInvalid++
				} else {
					d.replyUnused++
				}
			}
			continue
		}

		h, err := txHash32(&resp.Txs[k])
		if err != nil || h != p.hashes[i] {
			if d != nil {
				d.replyInvalid++
			}
			continue
		}

		p.txs[i] = &resp.Txs[k]
		n.compact.txsFetched++
	}

	if n.fill(p) == 0 {
		delete(n.compact.partial, resp.BlockHash)
		n.insertRebuilt(ctx, p)
	}

	return nil
}

// blockTxHashes returns the hashes of a full block's txs.
func blockTxHashes(b *block.Block) ([][32]byte, error) {
	out := make([][32]byte, len(b.TxList))

	for i := range b.TxList {
		h, err := txHash32(&b.TxList[i])
		if err != nil {
			return nil, err
		}

		out[i] = h
	}

	return out, nil
}
