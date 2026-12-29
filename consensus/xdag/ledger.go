package xdag

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/dedup"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/types"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

// ledgerState tracks the linearized execution of confirmed DAG blocks.
//
// Deterministic structural batching: first-occurrence txs of confirmed DAG blocks are appended,
// in the engine's total order, to a pending buffer. Ledger blocks (one BoltDB + MPT/StateDB
// commit each) are cut only at structural points that every node of the shard reaches in the
// same confirmed-block sequence:
//
//   - a full ledger block: as soon as BlockSizeLimit txs are buffered, the first BlockSizeLimit
//     are committed;
//   - a checkpoint: when confirmedDAG (which also counts empty heartbeat DAG blocks) is a multiple
//     of the batch size, every buffered tx is committed (in BlockSizeLimit-sized ledger blocks).
//
// Both conditions depend only on the confirmed DAG sequence, never on wall-clock time or on how
// confirmations are grouped into PopConfirmed calls, so all nodes cut identical ledger blocks and
// pass through the identical StateRoot sequence.
type ledgerState struct {
	// executed holds every tx hash ordered for execution (buffered or committed), so a tx executes
	// at most once.
	executed map[[32]byte]struct{}
	// roots holds every ledger state root this node has passed through. Since tx ledger blocks are
	// cut deterministically, all nodes of a shard pass through the same sequence of roots;
	// committee members validate snapshot roots with it.
	roots map[[32]byte]struct{}
	// rootHistory is the ordered sequence of state roots after each committed tx ledger block.
	rootHistory [][32]byte

	// Pending (ordered, deduplicated, not yet committed) txs.
	pendingTxs             []transaction.Transaction
	pendingHashes          [][32]byte
	pendingPropose         []time.Time // DAG propose time of each pending tx
	pendingEarliestPropose time.Time
	pendingLastHeader      block.Header // header of the latest confirmed DAG block with a body

	lastReport     time.Time
	confirmedDAG   int64
	ledgerBlocks   int64
	txLedgerBlocks int64
	reportedBatchs int64
	redundantTxs   int64
	kMaxConfirmed  uint64

	// Clean cuts (see ghostdag LastCut): selected-chain block -> state root after executing exactly
	// past(cut) + cut. Execution order may differ between nodes after a reorg (provisional ledger
	// blocks then pass through different intermediate roots), but tx effects commute, so the root of a
	// clean cut is the same on every node of the shard. Committee snapshots use these roots.
	cutRoots   map[[32]byte]cutRoot
	cutOrder   [][32]byte
	lastClean  cutRoot
	cutSeqSeen uint64
}

// cutRoot is the state root of a clean cut.
type cutRoot struct {
	cut    [32]byte
	root   [32]byte
	height uint64
	seq    uint64
	tsNs   uint64 // proposal time of the cut block
}

// reportableCut returns the newest clean cut proposed at least lag before now: every node of the shard,
// including members that confirm several seconds later than the coordinator, has reached it. Reporting
// the newest cut instead would chase lagging members forever.
func (l *ledgerState) reportableCut(now time.Time, lag time.Duration) (cutRoot, bool) {
	limit := uint64(now.Add(-lag).UnixNano())

	for i := len(l.cutOrder) - 1; i >= 0; i-- {
		if cr, ok := l.cutRoots[l.cutOrder[i]]; ok && cr.tsNs <= limit {
			return cr, true
		}
	}

	return cutRoot{}, false
}

// maxCutRoots bounds the clean-cut index (older cuts are never asked for).
const maxCutRoots = 8192

func newLedgerState(genesisRoot []byte) *ledgerState {
	l := &ledgerState{
		executed: make(map[[32]byte]struct{}),
		cutRoots: make(map[[32]byte]cutRoot),
		roots:    make(map[[32]byte]struct{}),
	}
	l.addRoot(genesisRoot)

	return l
}

func (l *ledgerState) addRoot(root []byte) {
	var r [32]byte

	copy(r[:], root)
	l.roots[r] = struct{}{}
}

// ledgerBatchBlocks resolves ledger_batch_blocks: 0 = auto max(1, activeNodes/2).
func ledgerBatchBlocks(configured, activeNodes int) int {
	if configured > 0 {
		return configured
	}

	return max(1, activeNodes/2)
}

// batch classifies the txs of one committed ledger block for reporting.
type batch struct {
	inner, relay1, relay2 []transaction.Transaction
}

func (b *batch) add(lb *block.Block) {
	for _, tx := range lb.TxList {
		switch tx.RelayStage {
		case transaction.UndeterminedRelayTx:
			b.inner = append(b.inner, tx)
		case transaction.Relay1Tx:
			b.relay1 = append(b.relay1, tx)
		case transaction.Relay2Tx:
			b.relay2 = append(b.relay2, tx)
		default:
			slog.Error("invalid relay tx stage", "relay stage", tx.RelayStage)
		}
	}
}

// executeConfirmed drains newly confirmed DAG blocks in their total order, buffers every
// first-occurrence tx (at most once) and commits ledger blocks through pkg/chain (exactly the
// RelayTxBlockOp classification and block generation of the PBFT relay baseline) at the
// deterministic structural checkpoints described on ledgerState. The coordinator reports one
// RelayBlockInfoMsg per committed tx ledger block.
func (n *Node) executeConfirmed(ctx context.Context, now time.Time) error {
	confirmed := n.engine.PopConfirmed(uint64(now.UnixNano()))
	if len(confirmed) == 0 {
		return nil
	}

	refs, redundant := n.filter.DeduplicateConfirmedTxs(confirmed)
	n.ledger.redundantTxs += int64(redundant)

	byBlock := make(map[[32]byte][]dedup.TxRef, len(confirmed))
	for _, r := range refs {
		byBlock[r.BlockHash] = append(byBlock[r.BlockHash], r)
	}

	committed := 0

	for _, meta := range confirmed {
		n.ledger.confirmedDAG++
		n.ledger.kMaxConfirmed = max(n.ledger.kMaxConfirmed, meta.InferredK)

		if err := n.bufferDAGBlock(meta, byBlock[meta.Hash]); err != nil {
			return err
		}

		n.retainBody(meta.Hash)

		c, err := n.flushLedger(ctx, now)
		if err != nil {
			return err
		}

		committed += c

		if c, err = n.recordCleanCut(ctx, meta, now); err != nil {
			return err
		}

		committed += c
	}

	if committed > 0 {
		return nil
	}

	return n.reportIdle(ctx, now)
}

// recordCleanCut is called after confirmed DAG block b was buffered. When the confirmed blocks number
// exactly |past(b)| (genesis not counted among confirmedDAG, b counted), this node has executed exactly
// past(b) + b: it commits what is pending and records the state root of that clean cut. The condition
// is structural, so without reorgs every node of the shard cuts ledger blocks at the same points; after
// a reorg the executed set contains blocks outside past(b) until they are merged again, and no cut is
// recorded meanwhile.
func (n *Node) recordCleanCut(ctx context.Context, meta *types.DAGBlockMeta, now time.Time) (int, error) {
	if meta.PastSize == 0 || uint64(n.ledger.confirmedDAG) != meta.PastSize {
		return 0, nil
	}

	cut := meta.Hash
	n.ledger.cutSeqSeen++
	seq := n.ledger.cutSeqSeen
	committed := 0

	for len(n.ledger.pendingTxs) > 0 {
		cnt := len(n.ledger.pendingTxs)
		if n.cfg.BlockSizeLimit > 0 {
			cnt = min(cnt, int(n.cfg.BlockSizeLimit))
		}

		if err := n.commitPending(ctx, cnt, now); err != nil {
			return committed, err
		}

		committed++
	}

	hdr := n.bc.GetCurHeader()
	cr := cutRoot{cut: cut, height: hdr.Number, seq: seq, tsNs: meta.TimestampNs}
	copy(cr.root[:], hdr.StateRoot)

	l := n.ledger
	l.cutRoots[cut] = cr
	l.cutOrder = append(l.cutOrder, cut)
	l.lastClean = cr

	if len(l.cutOrder) > maxCutRoots {
		delete(l.cutRoots, l.cutOrder[0])
		l.cutOrder = l.cutOrder[1:]
	}

	return committed, nil
}

// bufferDAGBlock appends the first occurrences of the txs of one confirmed DAG block to the
// pending ledger buffer.
func (n *Node) bufferDAGBlock(meta *types.DAGBlockMeta, refs []dedup.TxRef) error {
	sb, ok := n.shard.blocks[meta.Hash]
	if !ok {
		if len(refs) > 0 {
			return fmt.Errorf("confirmed dag block %x has no stored body", meta.Hash[:4])
		}

		return nil
	}

	n.ledger.pendingLastHeader = sb.msg.Block.Header
	proposeTime := time.Unix(0, int64(meta.TimestampNs))

	for _, r := range refs {
		if _, done := n.ledger.executed[r.TxHash]; done {
			continue
		}

		if r.Index < 0 || r.Index >= len(sb.msg.Block.TxList) {
			return fmt.Errorf("tx ref index %d out of range", r.Index)
		}

		if len(n.ledger.pendingTxs) == 0 || proposeTime.Before(n.ledger.pendingEarliestPropose) {
			n.ledger.pendingEarliestPropose = proposeTime
		}

		n.ledger.pendingTxs = append(n.ledger.pendingTxs, sb.msg.Block.TxList[r.Index])
		n.ledger.pendingHashes = append(n.ledger.pendingHashes, r.TxHash)
		n.ledger.pendingPropose = append(n.ledger.pendingPropose, proposeTime)
		n.ledger.executed[r.TxHash] = struct{}{}
		n.shard.pending.remove(r.TxHash)
	}

	return nil
}

// flushLedger commits the pending buffer at the deterministic structural points: every full
// BlockSizeLimit block immediately, and everything at each batchBlocks-th confirmed DAG block.
// It returns the number of tx ledger blocks committed.
func (n *Node) flushLedger(ctx context.Context, now time.Time) (int, error) {
	limit := len(n.ledger.pendingTxs)
	if n.cfg.BlockSizeLimit > 0 {
		limit = int(n.cfg.BlockSizeLimit)
	}

	committed := 0

	for limit > 0 && len(n.ledger.pendingTxs) >= limit {
		if err := n.commitPending(ctx, limit, now); err != nil {
			return committed, err
		}

		committed++
	}

	if n.ledger.confirmedDAG%int64(n.batchBlocks) != 0 {
		return committed, nil
	}

	for len(n.ledger.pendingTxs) > 0 {
		if err := n.commitPending(ctx, min(limit, len(n.ledger.pendingTxs)), now); err != nil {
			return committed, err
		}

		committed++
	}

	return committed, nil
}

// commitPending commits the first count pending txs as one ledger block and reports it.
func (n *Node) commitPending(ctx context.Context, count int, now time.Time) error {
	l := n.ledger
	txs := append([]transaction.Transaction(nil), l.pendingTxs[:count]...)

	proposeTime := l.pendingPropose[0]
	for _, t := range l.pendingPropose[1:count] {
		if t.Before(proposeTime) {
			proposeTime = t
		}
	}

	lb, err := n.commitLedgerBlock(ctx, txs, proposeTime, l.pendingLastHeader)
	if err != nil {
		return err
	}

	var r [32]byte

	copy(r[:], lb.StateRoot)
	l.rootHistory = append(l.rootHistory, r)
	l.txLedgerBlocks++
	slog.Info("ledger block committed", "height", lb.Number, "state root", fmt.Sprintf("%x", r[:6]), "txs", count,
		"first tx", fmt.Sprintf("%x", l.pendingHashes[0][:4]))
	n.anchor.committed(count, now)

	// Copy the remainder so the committed prefix can be garbage collected.
	l.pendingTxs = append([]transaction.Transaction(nil), l.pendingTxs[count:]...)
	l.pendingHashes = append([][32]byte(nil), l.pendingHashes[count:]...)
	l.pendingPropose = append([]time.Time(nil), l.pendingPropose[count:]...)

	if len(l.pendingPropose) > 0 {
		l.pendingEarliestPropose = l.pendingPropose[0]
		for _, t := range l.pendingPropose[1:] {
			if t.Before(l.pendingEarliestPropose) {
				l.pendingEarliestPropose = t
			}
		}
	}

	var b batch

	b.add(lb)

	return n.reportLedgerBlock(ctx, &b, proposeTime, now)
}

// commitLedgerBlock classifies txs (InnerShard / Relay1 / Relay2), generates and adds the ledger block.
func (n *Node) commitLedgerBlock(
	ctx context.Context, txs []transaction.Transaction, proposeTime time.Time, dagHeader block.Header,
) (*block.Block, error) {
	p, err := n.relayOp.BuildTxBlockProposal(ctx, txs)
	if err != nil {
		return nil, fmt.Errorf("build ledger block: %w", err)
	}

	lb := p.Block
	lb.CreateTime = proposeTime
	lb.BlueScore = dagHeader.BlueScore
	lb.InferredK = dagHeader.InferredK
	lb.DAGTimeNs = dagHeader.DAGTimeNs
	lb.ProposerNodeID = dagHeader.ProposerNodeID
	lb.ConsensusMode = dagHeader.ConsensusMode
	lb.Epoch = dagHeader.Epoch

	if err = n.bc.AddBlock(ctx, lb); err != nil {
		return nil, fmt.Errorf("chain.AddBlock failed: %w", err)
	}

	n.ledger.addRoot(lb.StateRoot)
	n.ledger.ledgerBlocks++

	if n.isCoordinator() {
		if err = n.recordBlock(lb); err != nil {
			return nil, err
		}
	}

	return lb, nil
}

func (n *Node) recordBlock(b *block.Block) error {
	line, err := block.ConvertBlock2Line(b)
	if err != nil {
		return fmt.Errorf("ConvertBlock2Line failed: %w", err)
	}

	if err = n.csw.WriteLine2CSV(line); err != nil {
		return fmt.Errorf("WriteLine2CSV failed: %w", err)
	}

	return nil
}

// reportIdle lets the coordinator emit an empty ledger block (like an empty PBFT block) at most
// once per block interval while confirmations carry no new txs and nothing is buffered. This keeps
// the supervisor's empty-block stop rule at the PBFT cadence; it never fires while txs are still
// waiting for their checkpoint. Empty ledger blocks do not change the state root.
func (n *Node) reportIdle(ctx context.Context, now time.Time) error {
	// Batches awaiting committee authorization still have work in flight: no empty report, so the
	// supervisor does not stop before the credits are executed.
	if !n.isCoordinator() || len(n.ledger.pendingTxs) > 0 || n.crossBusy() {
		return nil
	}

	if now.Sub(n.ledger.lastReport) < time.Duration(n.cfg.BlockInterval)*time.Millisecond {
		return nil
	}

	lb, err := n.commitLedgerBlock(ctx, nil, now, block.Header{Epoch: n.ep.cur.epoch})
	if err != nil {
		return err
	}

	return n.reportLedgerBlock(ctx, &batch{}, lb.CreateTime, now)
}

// reportLedgerBlock emits exactly one RelayBlockInfoMsg per committed ledger block from the shard
// coordinator and forwards its Relay1 txs as Relay2 txs immediately.
func (n *Node) reportLedgerBlock(ctx context.Context, b *batch, proposeTime, now time.Time) error {
	if !n.isCoordinator() {
		return nil
	}

	rbm := &message.RelayBlockInfoMsg{
		InnerShardTxs:    b.inner,
		Relay1Txs:        b.relay1,
		Relay2Txs:        b.relay2,
		ShardID:          n.lp.ShardID,
		Epoch:            n.bc.GetEpochID(),
		BlockProposeTime: proposeTime,
		BlockCommitTime:  time.Now(),
	}

	spv, err := n.resolver.GetSupervisor()
	if err != nil {
		return fmt.Errorf("GetSupervisor failed: %w", err)
	}

	w, err := message.WrapBlockReport(rbm)
	if err != nil {
		return fmt.Errorf("WrapMsg failed: %w", err)
	}

	n.out.add(w, "", spv)

	if n.outbox != nil {
		n.outbox.send(spv, w)
	} else {
		go n.conn.SendMsg2Dest(ctx, spv, w)
	}

	n.ledger.lastReport = now
	n.ledger.reportedBatchs++

	if n.cfg.DAG.CrossViaCommittee {
		return n.submitCross(ctx, b.relay1, now)
	}

	if n.filter.ShouldForwardRelay(n.lp.NodeID, coordinatorNodeID) {
		return n.sendRelayedTxs(ctx, b.relay1)
	}

	return nil
}

// sendRelayedTxs forwards Relay1 txs as Relay2 txs to the leaders of the recipients' shards.
func (n *Node) sendRelayedTxs(ctx context.Context, r1Txs []transaction.Transaction) error {
	if len(r1Txs) == 0 {
		return nil
	}

	locs, err := n.bc.GetAccountLocationsInTxs(ctx, r1Txs)
	if err != nil {
		return fmt.Errorf("getAccountLocationsInTxs failed: %w", err)
	}

	relayed := make([][]transaction.Transaction, n.cfg.ShardNum)

	for _, tx := range r1Txs {
		sid, ok := locs[tx.Recipient]
		if !ok || sid < 0 || sid >= n.cfg.ShardNum {
			slog.ErrorContext(ctx, "relay recipient location not found", "recipient", tx.Recipient)
			continue
		}

		r2 := tx
		r2.RelayStage = transaction.Relay2Tx
		relayed[sid] = append(relayed[sid], r2)
	}

	if err = message.SendWrappedTxs2Shards(ctx, relayed, n.conn, n.resolver); err != nil {
		return fmt.Errorf("SendWrappedTxs2Shards failed: %w", err)
	}

	return nil
}

// retainBody keeps bodies of recently confirmed blocks (to answer missing-parent requests) and
// prunes older ones.
func (n *Node) retainBody(h [32]byte) {
	n.shard.retained = append(n.shard.retained, h)
	if sb, ok := n.shard.blocks[h]; ok {
		n.shard.retainedTxs += len(sb.msg.Block.TxList)
	}

	// Bounded by blocks and by txs: with many miners per shard, 8192 confirmed bodies of up to
	// BlockSizeLimit txs each could take gigabytes (2x16 on a 16 GB host).
	for len(n.shard.retained) > maxRetainedBodies ||
		(n.shard.retainedTxs > maxRetainedTxs && len(n.shard.retained) > minRetainedBodies) {
		old := n.shard.retained[0]
		if sb, ok := n.shard.blocks[old]; ok {
			n.shard.retainedTxs -= len(sb.msg.Block.TxList)
		}

		delete(n.shard.blocks, old)
		n.shard.retained = n.shard.retained[1:]
	}
}
