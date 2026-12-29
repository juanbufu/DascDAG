package xdag

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sort"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/hybrid"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/types"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// Header.ConsensusMode codes of dual-layer DAG blocks: engine code + seal offset.
const (
	engineCodeDAGKNIGHT uint8 = 10
	engineCodeGHOSTDAG  uint8 = 20
	sealCodePoW         uint8 = 1
	sealCodePoA         uint8 = 2
)

const (
	maxDAGParents     = 32
	maxOrphans        = 4096
	maxRetainedBodies = 8192
	maxRetainedTxs    = 200000 // txs in retained confirmed bodies (memory bound)
	minRetainedBodies = 64
	// fwdLaneLimit: a coordinator forwards the next chunk of txs to its siblings only while every
	// sibling's bulk lane holds less than this many queued bytes (backpressure at the drain rate of the
	// link instead of an unbounded flood).
	fwdLaneLimit = 4 << 20
	// proposeLaneLimit: a miner does not propose while more than this many bytes of blocks/txs to some
	// sibling are still queued (bounds the block propagation delay).
	proposeLaneLimit  = 8 << 20
	orphanRetryEvery  = time.Second
	poolDrainLimit    = 1 << 20
	txRootDomain      = "xdag/dag-tx-root/v1"
	proposerSigDomain = "xdag/dag-proposer/v1"
	minPhaseOffset    = time.Millisecond // lower bound of the per-miner phase step
)

// missingReq is the retransmission state of one requested missing block.
type missingReq struct {
	at    time.Time
	tries int
}

// maxResendShift caps the exponential retransmission backoff at 2^3 = 8x the base interval.
const maxResendShift = 3

type pendingTx struct {
	tx         transaction.Transaction
	hash       [32]byte
	arrived    time.Time
	packedByMe bool
}

// pendingPool keeps not-yet-executed txs in arrival order. Txs leave the pool only when they are
// executed in the linearized ledger, so a failed block build or seal never loses a tx.
type pendingPool struct {
	order [][32]byte
	txs   map[[32]byte]*pendingTx
}

func (p *pendingPool) add(tx transaction.Transaction, h [32]byte, now time.Time) bool {
	if _, ok := p.txs[h]; ok {
		return false
	}

	p.txs[h] = &pendingTx{tx: tx, hash: h, arrived: now}
	p.order = append(p.order, h)

	return true
}

func (p *pendingPool) remove(h [32]byte) { delete(p.txs, h) }

// compact drops removed hashes from the order slice once they dominate it.
func (p *pendingPool) compact() {
	if len(p.order) < 1024 || len(p.order) < 2*len(p.txs) {
		return
	}

	kept := make([][32]byte, 0, len(p.txs))

	for _, h := range p.order {
		if _, ok := p.txs[h]; ok {
			kept = append(kept, h)
		}
	}

	p.order = kept
}

type orphanEntry struct {
	msg     *message.DAGBlockGossipMsg
	meta    *types.DAGBlockMeta
	missing [][32]byte
	from    nodetopo.NodeInfo
	added   time.Time
}

type storedBlock struct {
	msg *message.DAGBlockGossipMsg
}

type shardState struct {
	pending pendingPool
	blocks  map[[32]byte]*storedBlock
	// retained lists confirmed block hashes in confirmation order; bodies beyond maxRetainedBodies are pruned.
	retained [][32]byte

	orphans     map[[32]byte]*orphanEntry
	orphanOrder [][32]byte
	requested   map[[32]byte]missingReq

	// seen holds the tx hashes carried by any block inserted into the local DAG. A forwarded tx can
	// arrive after the block that already packed it, so it must be dropped on ingest.
	seen map[[32]byte]struct{}

	seq      uint64
	lastSlot int64
	// nextAt is the next proposal time under poisson block timing.
	nextAt     time.Time
	poisson    *rand.Rand
	forwardCnt int64
	routedCnt  int64

	skippedProposals int64

	propDelayMs []int64

	retainedTxs int
	// fwdQueue holds tx chunks the coordinator still has to forward to its siblings.
	fwdQueue   [][]transaction.Transaction
	fwdQueued  int
	fwdPeakTxs int
}

func newShardState() *shardState {
	return &shardState{
		pending:   pendingPool{txs: make(map[[32]byte]*pendingTx)},
		blocks:    make(map[[32]byte]*storedBlock),
		orphans:   make(map[[32]byte]*orphanEntry),
		requested: make(map[[32]byte]missingReq),
		seen:      make(map[[32]byte]struct{}),
		lastSlot:  -1,
	}
}

func txHash32(tx *transaction.Transaction) ([32]byte, error) {
	var out [32]byte

	h, err := tx.Hash()
	if err != nil {
		return out, fmt.Errorf("tx hash: %w", err)
	}

	copy(out[:], h)

	return out, nil
}

// handleReceiveTxs enqueues txs. The shard coordinator, which is the only node the supervisor and
// the other shards send txs to, forwards them once to its siblings so every active miner can pack.
// Siblings never forward, so there is no forwarding loop.
func (n *Node) handleReceiveTxs(ctx context.Context, payload []byte) error {
	var rt message.ReceiveTxsMsg
	if err := decodeForward(payload, &rt); err != nil {
		return fmt.Errorf("decode ReceiveTxs msg failed: %w", err)
	}

	if err := n.txPool.AddTxs(rt.Txs); err != nil {
		return fmt.Errorf("tx pool add txs: %w", err)
	}

	if d := n.out.diagnostics; d != nil {
		d.forwardCopies += int64(len(rt.Txs))
		if d.forwardSeen == nil {
			d.forwardSeen = make(map[[32]byte]struct{})
		}
		for i := range rt.Txs {
			if hash, err := txHash32(&rt.Txs[i]); err == nil {
				d.forwardSeen[hash] = struct{}{}
			} else {
				d.forwardUnknown++
			}
		}
	}

	if !n.isCoordinator() || len(rt.Txs) == 0 {
		return nil
	}

	n.shard.forwardCnt += int64(len(rt.Txs))

	return n.forwardTxs(ctx, rt.Txs)
}

// forwardTxs hands txs to the siblings: directly with synchronous sends, otherwise through the
// forward queue, drained at the pace the siblings' bulk lanes empty (flushForward).
func (n *Node) forwardTxs(ctx context.Context, txs []transaction.Transaction) error {
	if len(txs) == 0 {
		return nil
	}

	if n.routing() {
		return n.routeTxs(ctx, txs)
	}

	if n.outbox == nil {
		peers, err := n.shardPeers()
		if err != nil {
			return err
		}

		return n.broadcast(ctx, peers, &message.ReceiveTxsMsg{Txs: txs})
	}

	n.shard.fwdQueue = append(n.shard.fwdQueue, txs)
	n.shard.fwdQueued += len(txs)
	n.shard.fwdPeakTxs = max(n.shard.fwdPeakTxs, n.shard.fwdQueued)

	return n.flushForward(ctx)
}

// routing reports whether owner-routed parallel mining is on.
func (n *Node) routing() bool {
	return n.cfg.DAG.OwnerRouting && n.activeNodes > 1 && n.activeNodes >= n.cfg.DAG.OwnerRoutingMinNodes
}

// propagationBacklogged reports whether this miner's blocks or txs to some sibling are still queued
// beyond proposeLaneLimit: a new block would only lengthen the propagation delay the GHOSTDAG
// parameters assume to be bounded (Delta), so the miner skips this proposal.
func (n *Node) propagationBacklogged() bool {
	if n.outbox == nil {
		return false
	}

	peers, err := n.shardPeers()
	if err != nil {
		return false
	}

	for _, p := range peers {
		if n.outbox.LaneBytes(p, message.DAGBlockGossipMessageType) > proposeLaneLimit {
			return true
		}
	}

	return false
}

// ownerOf returns the owner miner index of a tx hash (D6).
func (n *Node) ownerOf(h [32]byte) int {
	return int(binary.BigEndian.Uint64(h[:8]) % uint64(n.activeNodes))
}

// routeTxs (coordinator, owner routing) sends every tx only to its owner miner; the coordinator keeps
// all of them in its own pool for the liveness fallback.
func (n *Node) routeTxs(ctx context.Context, txs []transaction.Transaction) error {
	byOwner := make(map[int][]transaction.Transaction)

	for i := range txs {
		h, err := txHash32(&txs[i])
		if err != nil {
			return err
		}

		if o := n.ownerOf(h); o != n.minerIndex() {
			byOwner[o] = append(byOwner[o], txs[i])
		}
	}

	for o, part := range byOwner {
		n.shard.routedCnt += int64(len(part))

		dest := []nodetopo.NodeInfo{{ShardID: n.lp.ShardID, NodeID: int64(o)}}
		if err := n.broadcast(ctx, dest, &message.ReceiveTxsMsg{Txs: part}); err != nil {
			return fmt.Errorf("route txs to owner %d: %w", o, err)
		}
	}

	return nil
}

// flushForward sends queued chunks while every sibling's bulk lane has room.
func (n *Node) flushForward(ctx context.Context) error {
	if n.outbox == nil || len(n.shard.fwdQueue) == 0 {
		return nil
	}

	peers, err := n.shardPeers()
	if err != nil {
		return err
	}

	for len(n.shard.fwdQueue) > 0 {
		for _, p := range peers {
			if n.outbox.LaneBytes(p, message.ReceiveTxsMessageType) >= fwdLaneLimit {
				return nil // try again next step
			}
		}

		chunk := n.shard.fwdQueue[0]
		n.shard.fwdQueue[0] = nil
		n.shard.fwdQueue = n.shard.fwdQueue[1:]
		n.shard.fwdQueued -= len(chunk)

		if err = n.broadcast(ctx, peers, &message.ReceiveTxsMsg{Txs: chunk}); err != nil {
			return fmt.Errorf("forward txs to shard siblings: %w", err)
		}
	}

	return nil
}

// ingestTxPool moves txs from the ingress tx pool into the ordered pending pool.
func (n *Node) ingestTxPool() error {
	txs, err := n.txPool.PackTxs(poolDrainLimit)
	if err != nil {
		return fmt.Errorf("txPool.PackTxs failed: %w", err)
	}

	now := time.Now()

	for _, tx := range txs {
		h, err := txHash32(&tx)
		if err != nil {
			return err
		}

		if _, done := n.ledger.executed[h]; done {
			continue
		}

		if _, packed := n.shard.seen[h]; packed && n.filter.Enabled {
			continue
		}

		n.shard.pending.add(tx, h, now)
	}

	return nil
}

// minerIndex is this node's index among the active miners.
func (n *Node) minerIndex() int { return int(n.lp.NodeID) }

// phaseOffset returns this miner's proposal phase inside a block interval. The active miners of a
// shard are evenly phased across [0, BlockInterval): miner i proposes at i*BlockInterval/active.
// Each shard therefore emits about `active` blocks per interval spread smoothly in time, so
// concurrent tips (red blocks) arise only when real propagation and serialization delay exceed the
// phase gap (e.g. during latency spikes or with many miners), not from an artificial
// synchronized burst. In PoA mode the same schedule is a strict, non-overlapping round robin:
// global sub-slot g = slot*active + i is owned by miner g mod active = i (see globalSlot).
func (n *Node) phaseOffset() time.Duration {
	interval := time.Duration(n.cfg.BlockInterval) * time.Millisecond
	step := max(interval/time.Duration(max(n.activeNodes, 1)), minPhaseOffset)

	return time.Duration(n.minerIndex()) * step
}

// slotAt returns this miner's per-interval proposal slot at now: the number of whole block
// intervals elapsed since the epoch of the wall clock, shifted by this miner's phase offset.
func (n *Node) slotAt(now time.Time) int64 {
	interval := time.Duration(n.cfg.BlockInterval) * time.Millisecond

	return int64(now.Add(-n.phaseOffset()).UnixNano() / int64(interval))
}

// globalSlot returns the wall-clock round-robin sub-slot index of this miner's proposal at now:
// slotAt(now)*active + minerIndex. Its residue mod active is always this miner's index, which is
// what the PoA slot-leader check requires, and two miners never share a sub-slot.
func (n *Node) globalSlot(now time.Time) uint64 {
	return uint64(max(n.slotAt(now), 0))*uint64(max(n.activeNodes, 1)) + uint64(n.minerIndex())
}

// maybePropose produces at most one DAG block per block interval: a tx block when there are
// packable txs, otherwise an empty heartbeat block, which lets tail txs reach the confirmation
// depth and keeps confirmed (possibly empty) batches flowing to the supervisor stop rule.
func (n *Node) maybePropose(ctx context.Context, now time.Time) error {
	if !n.isActiveMiner() {
		return nil // fault injection: silent miner
	}

	if !n.proposalDue(now) {
		return nil
	}

	if n.propagationBacklogged() {
		n.shard.skippedProposals++ // the PoW attempt is dropped; the next one is drawn as usual
		return nil
	}

	picked := n.selectTxs(now)

	msg, err := n.buildAndSeal(ctx, picked, now)
	if err != nil {
		// Nothing was marked as packed, so the txs stay pending for the next slot.
		return err
	}

	for _, pt := range picked {
		pt.packedByMe = true
	}

	if err = n.insertBlock(ctx, msg, nodetopo.NodeInfo{ShardID: n.lp.ShardID, NodeID: n.lp.NodeID}); err != nil {
		for _, pt := range picked {
			pt.packedByMe = false
		}

		return fmt.Errorf("insert own block: %w", err)
	}

	peers, err := n.shardPeers()
	if err != nil {
		return err
	}

	hashes, err := blockTxHashes(msg.Block)
	if err != nil {
		return err
	}

	if n.routing() {
		// Siblings do not hold other owners' txs: they get the full block; only the coordinator
		// (which holds every tx of the shard) gets the compact form.
		var full, compact []nodetopo.NodeInfo

		for _, p := range peers {
			if p.NodeID == coordinatorNodeID {
				compact = append(compact, p)
			} else {
				full = append(full, p)
			}
		}

		if err = n.broadcast(ctx, compact, compactOf(msg, hashes)); err == nil {
			err = n.broadcast(ctx, full, msg)
		}
	} else {
		err = n.broadcast(ctx, peers, compactOf(msg, hashes))
	}

	if err != nil {
		return fmt.Errorf("gossip dag block: %w", err)
	}

	return nil
}

func (n *Node) poissonGap(mean float64) time.Duration {
	seed := n.cfg.DAG.PoissonSeed
	if seed == 0 {
		return time.Duration(rand.ExpFloat64() * mean)
	}
	if n.shard.poisson == nil {
		node := uint64(n.lp.ShardID)*uint64(n.cfg.NodeNum) + uint64(n.lp.NodeID)
		n.shard.poisson = rand.New(rand.NewPCG(seed, node))
	}
	return time.Duration(n.shard.poisson.ExpFloat64() * mean)
}

// proposalDue reports whether this miner proposes now. Under poisson timing each PoW miner draws
// exponential inter-block times with mean BlockInterval, so sibling blocks can be concurrent;
// otherwise (and always for PoA round robin) it proposes once per phased slot.
func (n *Node) proposalDue(now time.Time) bool {
	if n.cfg.DAG.BlockTiming == "poisson" && n.sw.Mode(n.activeNodes) == hybrid.ModePoW {
		mean := float64(n.cfg.BlockInterval) * float64(time.Millisecond)

		if n.shard.nextAt.IsZero() {
			n.shard.nextAt = now.Add(n.poissonGap(mean))
		}

		if now.Before(n.shard.nextAt) {
			return false
		}

		n.shard.nextAt = n.shard.nextAt.Add(n.poissonGap(mean))

		return true
	}

	slot := n.slotAt(now)
	if slot <= n.shard.lastSlot {
		return false
	}

	n.shard.lastSlot = slot

	return true
}

// selectTxs picks up to BlockSizeLimit pending txs in arrival order. Txs carried by a received DAG
// block have already left the pool (onInserted), so only concurrently mined blocks repeat txs.
// With owner packing (final scheme D6) a miner first takes the txs it owns (tx hash mod active
// miners) and takes other txs only after they waited OwnerStaleIntervals block intervals, which
// removes most of the remaining concurrent duplicates.
func (n *Node) selectTxs(now time.Time) []*pendingTx {
	limit := int(n.cfg.BlockSizeLimit)
	if limit <= 0 {
		limit = len(n.shard.pending.txs)
	}

	owner := (n.cfg.DAG.OwnerPacking || n.routing()) && n.activeNodes > 1
	staleIntervals := max(n.cfg.DAG.OwnerStaleIntervals, 1)

	if n.routing() {
		// Only the coordinator holds txs of other owners: it takes them over after this delay.
		staleIntervals = max(n.cfg.DAG.OwnerRouteStaleIntervals, 1)
	}

	stale := time.Duration(staleIntervals) * time.Duration(n.cfg.BlockInterval) * time.Millisecond

	picked := make([]*pendingTx, 0, min(limit, len(n.shard.pending.txs)))

	var deferred []*pendingTx

	n.shard.pending.compact()

	for _, h := range n.shard.pending.order {
		if len(picked) >= limit {
			break
		}

		pt, ok := n.shard.pending.txs[h]
		if !ok || pt.packedByMe {
			continue
		}

		switch {
		case !owner || n.ownerOf(h) == n.minerIndex():
			picked = append(picked, pt)
		case now.Sub(pt.arrived) >= stale:
			deferred = append(deferred, pt)
		}
	}

	for _, pt := range deferred {
		if len(picked) >= limit {
			break
		}

		picked = append(picked, pt)
	}

	return picked
}

func txRoot(hashes [][32]byte) []byte {
	h := sha256.New()
	h.Write([]byte(txRootDomain))

	for _, x := range hashes {
		h.Write(x[:])
	}

	return h.Sum(nil)
}

func proposerSigningBytes(hash [32]byte) []byte {
	return append([]byte(proposerSigDomain), hash[:]...)
}

func (n *Node) sealCode(mode hybrid.Mode) uint8 {
	if mode == hybrid.ModePoA {
		return n.engineID + sealCodePoA
	}

	return n.engineID + sealCodePoW
}

// buildAndSeal builds the DAG block header over the current tips and seals it.
func (n *Node) buildAndSeal(
	ctx context.Context,
	picked []*pendingTx,
	now time.Time,
) (*message.DAGBlockGossipMsg, error) {
	txs := make([]transaction.Transaction, len(picked))
	hashes := make([][32]byte, len(picked))

	for i, pt := range picked {
		txs[i] = pt.tx
		hashes[i] = pt.hash
	}

	tips := n.engine.Tips()
	sort.Slice(tips, func(i, j int) bool { return bytes.Compare(tips[i][:], tips[j][:]) < 0 })

	if len(tips) > maxDAGParents {
		tips = tips[:maxDAGParents]
	}

	var parents [][]byte // nil when empty (never an empty non-nil slice, see block.Header)

	var maxScore uint64

	for _, t := range tips {
		parents = append(parents, append([]byte(nil), t[:]...))

		if m, ok := n.engine.BlockMeta(t); ok {
			maxScore = max(maxScore, m.BlueScore)
		}
	}

	mode := n.sw.Mode(n.activeNodes)
	slot := n.globalSlot(now)

	h := block.Header{
		ParentBlockHash: parents[0],
		Number:          slot,
		Type:            block.TxBlockType,
		Miner:           n.lp.WalletAddr,
		CreateTime:      now,
		TxHeaderOpt:     block.TxHeaderOpt{TxRoot: txRoot(hashes)},
		DAGParents:      parents,
		BlueScore:       maxScore + 1,
		InferredK:       n.engine.Stats().CurrentInferredK,
		DAGTimeNs:       uint64(now.UnixNano()),
		ProposerNodeID:  uint64(n.lp.NodeID),
		ConsensusMode:   n.sealCode(mode),
		Epoch:           n.ep.cur.epoch,
	}

	hb, err := h.Hash()
	if err != nil {
		return nil, fmt.Errorf("hash dag header: %w", err)
	}

	var hash [32]byte

	copy(hash[:], hb)

	seal, err := n.sw.SealBlock(ctx, hash[:], n.activeNodes, slot, n.minerIndex(), n.self.priv)
	if err != nil {
		return nil, fmt.Errorf("seal dag block: %w", err)
	}

	n.shard.seq++
	n.stats.hashAttempts += seal.HashAttempts

	if seal.Mode == hybrid.ModePoA {
		n.stats.poaBlocks++
	} else {
		n.stats.powBlocks++
	}

	sig := seal.Signature
	if seal.Mode == hybrid.ModePoW {
		sig = ed25519.Sign(n.self.priv, proposerSigningBytes(hash))
	}

	return &message.DAGBlockGossipMsg{
		Block:     block.NewBlock(h, block.Body{TxList: txs}, block.MigrationOpt{}),
		BlockHash: hash,
		PowNonce:  seal.Nonce,
		Signature: sig,
		ShardID:   n.lp.ShardID,
		NodeID:    n.lp.NodeID,
	}, nil
}

// verifyGossip checks the block hash, tx commitment, proposer certificate and hybrid seal.
func (n *Node) verifyGossip(msg *message.DAGBlockGossipMsg) (*types.DAGBlockMeta, error) {
	if msg.Block == nil {
		return nil, fmt.Errorf("gossip without block")
	}

	h := msg.Block.Header

	hb, err := h.Hash()
	if err != nil {
		return nil, fmt.Errorf("hash dag header: %w", err)
	}

	if !bytes.Equal(hb, msg.BlockHash[:]) {
		return nil, fmt.Errorf("block hash mismatch")
	}

	proposer := int64(h.ProposerNodeID)
	if msg.ShardID != n.lp.ShardID || proposer < 0 || proposer >= int64(n.activeNodes) {
		return nil, fmt.Errorf(
			"block from shard %d proposer %d not an active miner of this shard",
			msg.ShardID,
			proposer,
		)
	}

	id, ok := n.ids.node(n.lp.ShardID, proposer)
	if !ok {
		return nil, fmt.Errorf("unknown proposer %d", proposer)
	}

	hashes := make([][32]byte, len(msg.Block.TxList))
	for i := range msg.Block.TxList {
		if hashes[i], err = txHash32(&msg.Block.TxList[i]); err != nil {
			return nil, err
		}
	}

	if !bytes.Equal(txRoot(hashes), h.TxRoot) {
		return nil, fmt.Errorf("tx root mismatch")
	}

	if len(h.DAGParents) == 0 {
		return nil, fmt.Errorf("dag block without parents")
	}

	parents := make([][32]byte, len(h.DAGParents))

	for i, p := range h.DAGParents {
		if len(p) != 32 {
			return nil, fmt.Errorf("malformed dag parent hash")
		}

		copy(parents[i][:], p)
	}

	mode := hybrid.ModePoW
	if h.ConsensusMode == n.engineID+sealCodePoA {
		mode = hybrid.ModePoA
	} else if h.ConsensusMode != n.engineID+sealCodePoW {
		return nil, fmt.Errorf("unexpected consensus mode code %d", h.ConsensusMode)
	}

	seal := &hybrid.Seal{
		Mode:           mode,
		DifficultyBits: n.sw.DifficultyBits(n.activeNodes),
		Nonce:          msg.PowNonce,
		Slot:           h.Number,
		MinerIndex:     int(proposer),
		Signature:      msg.Signature,
	}

	pub := id.cert.PubKey
	if err = n.sw.VerifySeal(msg.BlockHash[:], n.activeNodes, seal, pub); err != nil {
		return nil, fmt.Errorf("verify seal: %w", err)
	}

	if mode == hybrid.ModePoW && !ed25519.Verify(pub, proposerSigningBytes(msg.BlockHash), msg.Signature) {
		return nil, fmt.Errorf("bad proposer signature")
	}

	return &types.DAGBlockMeta{
		Hash:          msg.BlockHash,
		Parents:       parents,
		TimestampNs:   h.DAGTimeNs,
		ProposerShard: n.lp.ShardID,
		ProposerNode:  proposer,
		TxHashes:      hashes,
	}, nil
}

func (n *Node) handleGossip(ctx context.Context, payload []byte) error {
	var msg message.DAGBlockGossipMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&msg); err != nil {
		return fmt.Errorf("decode dag gossip msg: %w", err)
	}

	if d := n.out.diagnostics; d != nil {
		_, partial := n.compact.partial[msg.BlockHash]
		_, orphan := n.shard.orphans[msg.BlockHash]
		if partial || orphan || n.engine.HasBlock(msg.BlockHash) {
			d.gossipRepeats++
			d.gossipRepeatRefs += int64(len(msg.TxHashes) / 32)
			if msg.Block != nil {
				d.gossipRepeatRefs += int64(len(msg.Block.TxList))
			}
		}
	}

	if len(msg.TxHashes) > 0 && msg.Block != nil && len(msg.Block.TxList) == 0 {
		full, err := n.receiveCompact(ctx, &msg, time.Now())
		if full == nil || err != nil {
			return err // parked until the missing txs arrive (or malformed)
		}

		return n.insertBlock(ctx, full, nodetopo.NodeInfo{ShardID: msg.ShardID, NodeID: msg.NodeID})
	}

	return n.insertBlock(ctx, &msg, nodetopo.NodeInfo{ShardID: msg.ShardID, NodeID: msg.NodeID})
}

// insertBlock verifies a block and inserts it into the DAG, buffering it as an orphan when
// parents are missing, then drains orphans whose parents became available.
func (n *Node) insertBlock(ctx context.Context, msg *message.DAGBlockGossipMsg, from nodetopo.NodeInfo) error {
	if n.engine.HasBlock(msg.BlockHash) {
		return nil
	}

	if _, ok := n.shard.orphans[msg.BlockHash]; ok {
		return nil
	}

	meta, err := n.verifyGossip(msg)
	if err != nil {
		n.stats.rejectedBlocks++

		return fmt.Errorf("reject dag block %x from node %d: %w", msg.BlockHash[:4], from.NodeID, err)
	}

	missing, err := n.engine.AddBlock(meta)
	if err != nil {
		return fmt.Errorf("engine add block: %w", err)
	}

	if len(missing) > 0 {
		n.addOrphan(ctx, msg, meta, missing, from)

		return nil
	}

	n.onInserted(msg, meta)
	n.drainOrphans(ctx)

	return nil
}

func (n *Node) onInserted(msg *message.DAGBlockGossipMsg, meta *types.DAGBlockMeta) {
	n.shard.blocks[msg.BlockHash] = &storedBlock{msg: msg}

	// Effective propagation delay of other miners' blocks (proposal time to local insertion,
	// including waiting for parents/txs): the delay bound Delta behind GHOSTDAG's k must cover it.
	if msg.NodeID != n.lp.NodeID && msg.Block.Header.DAGTimeNs > 0 {
		n.shard.propDelayMs = append(n.shard.propDelayMs, (time.Now().UnixNano()-int64(msg.Block.Header.DAGTimeNs))/1e6)

		if len(n.shard.propDelayMs)%1000 == 0 {
			n.logPropagation()
		}
	}
	n.rememberTxs(msg, meta.TxHashes, time.Now())
	n.recordCrossFinality(msg, time.Now())
	n.filter.ObservePacked(meta.TxHashes)

	// Every inserted block, blue or red, is eventually linearized and executed, so its txs can
	// leave the pool now.
	if n.filter.Enabled {
		for _, h := range meta.TxHashes {
			n.shard.seen[h] = struct{}{}
			n.shard.pending.remove(h)
		}
	}
	// The engine's InferredK (computed at insertion), not the proposer's header claim.
	if m, ok := n.engine.BlockMeta(meta.Hash); ok {
		n.stats.inferredKSum += m.InferredK
		n.stats.inferredKCnt++
	}

	// Shard-wide seal statistics. Every miner grinds nonces from 0, so a PoW block cost nonce+1 hashes.
	if msg.Block.ConsensusMode == n.engineID+sealCodePoA {
		n.stats.shardPoaBlocks++
	} else {
		n.stats.shardPowBlocks++
		n.stats.shardPowHashes += msg.PowNonce + 1
	}
}

func (n *Node) addOrphan(
	ctx context.Context, msg *message.DAGBlockGossipMsg, meta *types.DAGBlockMeta, missing [][32]byte,
	from nodetopo.NodeInfo,
) {
	if len(n.shard.orphans) >= maxOrphans {
		oldest := n.shard.orphanOrder[0]
		n.shard.orphanOrder = n.shard.orphanOrder[1:]
		delete(n.shard.orphans, oldest)
	}

	n.shard.orphans[msg.BlockHash] = &orphanEntry{msg: msg, meta: meta, missing: missing, from: from, added: time.Now()}
	n.shard.orphanOrder = append(n.shard.orphanOrder, msg.BlockHash)
	n.stats.orphanBlocks++

	n.requestMissing(ctx, missing, from, time.Now())
}

func (n *Node) requestMissing(ctx context.Context, missing [][32]byte, from nodetopo.NodeInfo, now time.Time) {
	var req [][32]byte

	for _, h := range missing {
		if n.engine.HasBlock(h) {
			continue
		}

		if _, isOrphan := n.shard.orphans[h]; isOrphan {
			continue
		}

		if _, rebuilding := n.compact.partial[h]; rebuilding {
			continue // a compact block waiting for some txs: it is inserted once complete
		}

		// Exponential backoff (1, 2, 4, 8 s): on a congested link the answer (whole blocks) may simply
		// still be in flight; re-asking every second only adds more of the same traffic.
		r, ok := n.shard.requested[h]
		if ok && now.Sub(r.at) < orphanRetryEvery<<min(r.tries, maxResendShift) {
			continue
		}

		if ok {
			r.tries++
		}

		r.at = now
		n.shard.requested[h] = r
		req = append(req, h)
	}

	if len(req) == 0 || from.NodeID == n.lp.NodeID {
		return
	}

	if err := n.broadcast(ctx, []nodetopo.NodeInfo{from}, &message.DAGMissingReqMsg{
		MissingHashes: req, ShardID: n.lp.ShardID, NodeID: n.lp.NodeID,
	}); err != nil {
		slog.ErrorContext(ctx, "send missing-parent request failed", "err", err)
	}
}

// drainOrphans repeatedly inserts orphans whose parents are now all known.
func (n *Node) drainOrphans(ctx context.Context) {
	for progress := true; progress; {
		progress = false

		for _, h := range n.shard.orphanOrder {
			o, ok := n.shard.orphans[h]
			if !ok || !n.parentsKnown(o.missing) {
				continue
			}

			delete(n.shard.orphans, h)

			missing, err := n.engine.AddBlock(o.meta)
			if err != nil {
				slog.ErrorContext(ctx, "engine add orphan block failed", "err", err)
				continue
			}

			if len(missing) > 0 {
				o.missing = missing
				n.shard.orphans[h] = o

				continue
			}

			n.onInserted(o.msg, o.meta)

			progress = true
		}

		n.compactOrphanOrder()
	}
}

func (n *Node) parentsKnown(hs [][32]byte) bool {
	for _, h := range hs {
		if !n.engine.HasBlock(h) {
			return false
		}
	}

	return true
}

func (n *Node) compactOrphanOrder() {
	kept := n.shard.orphanOrder[:0]

	for _, h := range n.shard.orphanOrder {
		if _, ok := n.shard.orphans[h]; ok {
			kept = append(kept, h)
		}
	}

	n.shard.orphanOrder = kept
}

// retryOrphanRequests re-requests parents of orphans that are still missing.
func (n *Node) retryOrphanRequests(ctx context.Context, now time.Time) {
	for _, h := range n.shard.orphanOrder {
		if o, ok := n.shard.orphans[h]; ok && now.Sub(o.added) >= orphanRetryEvery {
			n.requestMissing(ctx, o.missing, o.from, now)
		}
	}
}

func (n *Node) handleMissingReq(ctx context.Context, payload []byte) error {
	var req message.DAGMissingReqMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&req); err != nil {
		return fmt.Errorf("decode missing req msg: %w", err)
	}

	resp := &message.DAGMissingRespMsg{ShardID: n.lp.ShardID, NodeID: n.lp.NodeID}

	for _, h := range req.MissingHashes {
		if sb, ok := n.shard.blocks[h]; ok {
			resp.Blocks = append(resp.Blocks, *sb.msg)
		} else if o, ok := n.shard.orphans[h]; ok {
			resp.Blocks = append(resp.Blocks, *o.msg)
		} else {
			resp.NotFound = append(resp.NotFound, h)
		}
	}

	return n.broadcast(ctx, []nodetopo.NodeInfo{{ShardID: req.ShardID, NodeID: req.NodeID}}, resp)
}

func (n *Node) handleMissingResp(ctx context.Context, payload []byte) error {
	var resp message.DAGMissingRespMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&resp); err != nil {
		return fmt.Errorf("decode missing resp msg: %w", err)
	}

	from := nodetopo.NodeInfo{ShardID: resp.ShardID, NodeID: resp.NodeID}

	for i := range resp.Blocks {
		if d := n.out.diagnostics; d != nil {
			b := &resp.Blocks[i]
			_, orphan := n.shard.orphans[b.BlockHash]
			if orphan || n.engine.HasBlock(b.BlockHash) {
				d.missingRepeatBlocks++
				if b.Block != nil {
					d.missingRepeatTxs += int64(len(b.Block.TxList))
				}
			}
		}

		if err := n.insertBlock(ctx, &resp.Blocks[i], from); err != nil {
			return err
		}
	}

	return nil
}
