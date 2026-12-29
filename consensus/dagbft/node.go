// Package dagbft implements the sharded_dagbft baseline faithfully adapting SharDAG (IEEE ICDE 2024):
// round-based certified DAG-BFT (Bullshark) inside each shard with multi-proposer disjoint transaction
// partitioning, Ed25519 vertex/vote/certificate verification, 2-round wave anchor commit with recursive
// causal commit, single-pass pkg/chain execution, direct cross-shard relay with bounded retry/ACK,
// and hardened terminal closeout convergence.
package dagbft

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/chain"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/txpool"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/csvwrite"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/partition"
)

const (
	coordinatorNodeID int64 = 0
	eventLoopPeriod         = 20 * time.Millisecond
	blockRecordPathFmt      = "shard=%d_node=%d/block_record.csv"
	poolDrainLimit          = 1 << 20
	maxMissingPerReq        = 16
	missingRetryInterval    = 500 * time.Millisecond
	missingPullGrace        = 150 * time.Millisecond
	relayRetryInterval      = 2 * time.Second
	defaultBlockIntervalMs  = 2000
)

// ErrInvalidConfig reports an invalid sharded_dagbft configuration.
var ErrInvalidConfig = errors.New("invalid sharded_dagbft config")

type pendingTx struct {
	tx             transaction.Transaction
	hash           [32]byte
	arrived        time.Time
	packedRound    uint64
	certifiedRound uint64
}

type pendingPool struct {
	order [][32]byte
	txs   map[[32]byte]*pendingTx
}

func newPendingPool() pendingPool {
	return pendingPool{txs: make(map[[32]byte]*pendingTx)}
}

func (p *pendingPool) add(tx transaction.Transaction, h [32]byte, now time.Time) bool {
	if _, ok := p.txs[h]; ok {
		return false
	}

	p.txs[h] = &pendingTx{tx: tx, hash: h, arrived: now}
	p.order = append(p.order, h)

	return true
}

func (p *pendingPool) remove(h [32]byte) {
	delete(p.txs, h)
}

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

type ownVertexState struct {
	vertex    *message.DAGBFTVertexMsg
	votes     map[int64][]byte
	certified bool
}

type pendingVertexEntry struct {
	msg     *message.DAGBFTVertexMsg
	from    nodetopo.NodeInfo
	addedAt time.Time
}

type pendingCertEntry struct {
	msg     *message.DAGBFTCertMsg
	from    nodetopo.NodeInfo
	addedAt time.Time
}

type missingReqState struct {
	lastReqAt time.Time
	tries     int
}

type relayKey struct {
	dstShard int64
	seq      uint64
}

type relayInKey struct {
	srcShard int64
	seq      uint64
}

type pendingRelay struct {
	msg       message.DAGBFTRelayMsg
	wrapped   *rpcserver.WrappedMsg
	lastRetry time.Time
}

type nodeStats struct {
	certsFormed    int64
	votesSent      int64
	missingPulls   int64
	txLedgerBlocks int64
	executedTxs    int64
}

// Node implements a SharDAG / Bullshark certified DAG-BFT consensus validator.
// All protocol state is mutated by a single goroutine (Start / Step).
type Node struct {
	conn     *network.ConnHandler
	resolver nodetopo.NodeMapper
	cfg      config.ConsensusNodeCfg
	lp       config.LocalParams

	bc     *chain.Chain
	txPool txpool.TxPool
	csw    *csvwrite.CSVSeqWriter
	keys   *shardKeys
	out    *outbox

	dag            *dagEngine
	activeCount    int
	currentRound   uint64
	roundEnteredAt time.Time
	proposedInRnd  bool

	proposalInterval time.Duration
	flushInterval    time.Duration
	leaderGrace      time.Duration
	staleFallback    time.Duration
	lastProposalAt   time.Time
	lastTxProposalAt time.Time
	lastReportAt     time.Time

	pending  pendingPool
	executed map[[32]byte]struct{}

	ownVertices     map[[32]byte]*ownVertexState
	pendingVertices map[[32]byte]*pendingVertexEntry
	pendingCerts    map[[32]byte]*pendingCertEntry
	missingReqs     map[[32]byte]*missingReqState

	nextRelaySeq  map[int64]uint64
	unackedRelays map[relayKey]*pendingRelay
	seenRelays    map[relayInKey]struct{}

	closeout *closeoutState
	stats    nodeStats
	closed   bool
	cleaned  bool
}

// NewNode validates the configuration and creates a sharded_dagbft node.
func NewNode(
	conn *network.ConnHandler,
	nodeM nodetopo.NodeMapper,
	cfg config.ConsensusNodeCfg,
	lp config.LocalParams,
) (n *Node, rErr error) {
	if cfg.ShardNum <= 0 || cfg.NodeNum < 4 {
		return nil, fmt.Errorf("%w: shard_num=%d node_num=%d (require shard_num >= 1, node_num >= 4)",
			ErrInvalidConfig, cfg.ShardNum, cfg.NodeNum)
	}

	if lp.ShardID < 0 || lp.ShardID >= cfg.ShardNum || lp.NodeID < 0 || lp.NodeID >= cfg.NodeNum {
		return nil, fmt.Errorf("%w: shard %d node %d outside %dx%d",
			ErrInvalidConfig, lp.ShardID, lp.NodeID, cfg.ShardNum, cfg.NodeNum)
	}

	if cfg.DAG.FaultyShardNodes < 0 || int64(cfg.DAG.FaultyShardNodes) >= cfg.NodeNum {
		return nil, fmt.Errorf("%w: faulty_shard_nodes %d not in [0, %d)",
			ErrInvalidConfig, cfg.DAG.FaultyShardNodes, cfg.NodeNum)
	}

	if cfg.BlockInterval <= 0 {
		cfg.BlockInterval = defaultBlockIntervalMs
	}

	keys, err := newShardKeys(lp.ShardID, cfg.NodeNum)
	if err != nil {
		return nil, fmt.Errorf("derive dagbft keys: %w", err)
	}

	var cleanups []func()
	defer func() {
		if rErr != nil {
			for i := len(cleanups) - 1; i >= 0; i-- {
				cleanups[i]()
			}
		}
	}()

	bc, err := chain.NewChain(cfg.BlockchainCfg, lp)
	if err != nil {
		return nil, fmt.Errorf("NewChain err=%w", err)
	}

	cleanups = append(cleanups, func() { _ = bc.Close() })

	txp, err := txpool.NewTxPool(cfg.TxPoolCfg)
	if err != nil {
		return nil, fmt.Errorf("NewTxPool err=%w", err)
	}

	csw, err := csvwrite.NewCSVSeqWriter(
		filepath.Join(cfg.BlockRecordDir, fmt.Sprintf(blockRecordPathFmt, lp.ShardID, lp.NodeID)),
		block.RecordTitle,
	)
	if err != nil {
		return nil, fmt.Errorf("NewCSVSeqWriter failed: %w", err)
	}

	cleanups = append(cleanups, func() { _ = csw.Close() })

	propInt := time.Duration(cfg.BlockInterval) * time.Millisecond
	flushInt := min(max(propInt/10, 10*time.Millisecond), 200*time.Millisecond)
	leaderGrace := min(max(propInt/4, 20*time.Millisecond), 250*time.Millisecond)
	staleFallback := max(3*propInt, 150*time.Millisecond)

	now := time.Now()

	n = &Node{
		conn:     conn,
		resolver: nodeM,
		cfg:      cfg,
		lp:       lp,

		bc:     bc,
		txPool: txp,
		csw:    csw,
		keys:   keys,
		out:    newOutbox(conn, defaultBulkSlots),

		dag:            newDAGEngine(lp.ShardID, cfg.NodeNum),
		activeCount:    int(cfg.NodeNum) - cfg.DAG.FaultyShardNodes,
		currentRound:   1,
		roundEnteredAt: now,

		proposalInterval: propInt,
		flushInterval:    flushInt,
		leaderGrace:      leaderGrace,
		staleFallback:    staleFallback,
		lastReportAt:     now,

		pending:  newPendingPool(),
		executed: make(map[[32]byte]struct{}),

		ownVertices:     make(map[[32]byte]*ownVertexState),
		pendingVertices: make(map[[32]byte]*pendingVertexEntry),
		pendingCerts:    make(map[[32]byte]*pendingCertEntry),
		missingReqs:     make(map[[32]byte]*missingReqState),

		nextRelaySeq:  make(map[int64]uint64),
		unackedRelays: make(map[relayKey]*pendingRelay),
		seenRelays:    make(map[relayInKey]struct{}),

		closeout: newCloseoutState(),
	}

	return n, nil
}

func (n *Node) isCoordinator() bool {
	return n.lp.NodeID == coordinatorNodeID
}

func (n *Node) isActiveValidator() bool {
	return int(n.lp.NodeID) < n.activeCount
}

func (n *Node) selfInfo() nodetopo.NodeInfo {
	return nodetopo.NodeInfo{ShardID: n.lp.ShardID, NodeID: n.lp.NodeID}
}

func (n *Node) ownerOf(h [32]byte) int {
	return int(binary.BigEndian.Uint64(h[:8]) % uint64(n.cfg.NodeNum))
}

func (n *Node) shardPeers() ([]nodetopo.NodeInfo, error) {
	all, err := n.resolver.GetNodesInShard(n.lp.ShardID)
	if err != nil {
		return nil, fmt.Errorf("GetNodesInShard(%d): %w", n.lp.ShardID, err)
	}

	peers := make([]nodetopo.NodeInfo, 0, len(all))
	for _, p := range all {
		if p.NodeID != n.lp.NodeID {
			peers = append(peers, p)
		}
	}

	sort.Slice(peers, func(i, j int) bool { return peers[i].NodeID < peers[j].NodeID })

	return peers, nil
}

// Start runs the node's serial event loop until terminal closeout completes.
func (n *Node) Start() error {
	defer n.CloseAll()

	ticker := time.NewTicker(eventLoopPeriod)
	defer ticker.Stop()

	slog.Info("sharded_dagbft node started",
		"shard", n.lp.ShardID,
		"node", n.lp.NodeID,
		"N", n.cfg.NodeNum,
		"quorum", n.dag.quorum,
		"support_threshold", n.dag.supportThreshold,
		"block_interval_ms", n.cfg.BlockInterval,
		"limit", n.cfg.BlockSizeLimit)

	for range ticker.C {
		if err := n.Step(context.Background(), time.Now()); err != nil {
			slog.Error("sharded_dagbft step failed", "shard", n.lp.ShardID, "node", n.lp.NodeID, "err", err)
		}

		if n.closed {
			break
		}
	}

	return nil
}

// Step advances the node by one event-loop tick (draining incoming messages, syncing missing
// vertices/certs, proposing if due, retrying cross-shard relays, and advancing closeout).
func (n *Node) Step(ctx context.Context, now time.Time) error {
	if n.closed {
		return nil
	}

	msgs := n.conn.DrainMsgBuffer()
	for _, w := range msgs {
		if err := n.handleWrapped(ctx, w, now); err != nil {
			slog.WarnContext(ctx, "sharded_dagbft message handling warning",
				"shard", n.lp.ShardID, "node", n.lp.NodeID, "type", w.GetMsgType(), "err", err)
		}
	}

	if err := n.ingestTxPool(now); err != nil {
		return err
	}

	if err := n.retryRelays(now); err != nil {
		return err
	}

	if !n.closeout.requested {
		if err := n.syncMissing(now); err != nil {
			return err
		}

		if err := n.maybePropose(ctx, now); err != nil {
			return err
		}

		if err := n.maybeReportIdle(now); err != nil {
			return err
		}
	} else {
		if err := n.advanceCloseout(ctx, now); err != nil {
			return err
		}
	}

	return nil
}

// CloseAll flushes outbound queues, closes storage/CSV/network resources, and logs closing.
func (n *Node) CloseAll() {
	if n.cleaned {
		return
	}

	n.cleaned = true
	n.closed = true

	n.out.close()
	slog.Info("consensus node is closing", "shard", n.lp.ShardID, "node", n.lp.NodeID)
	n.conn.Close()

	if err := n.bc.Close(); err != nil {
		slog.Error("failed to close chain", "err", err)
	}

	if err := n.csw.Close(); err != nil {
		slog.Error("failed to close block record csv", "err", err)
	}
}

func (n *Node) handleWrapped(ctx context.Context, w *rpcserver.WrappedMsg, now time.Time) error {
	switch w.GetMsgType() {
	case message.ReceiveTxsMessageType:
		return n.handleReceiveTxs(w.GetPayload(), now)
	case message.DAGBFTVertexMessageType:
		var m message.DAGBFTVertexMsg
		if err := gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&m); err != nil {
			return fmt.Errorf("decode vertex: %w", err)
		}
		return n.handleVertex(ctx, &m, nodetopo.NodeInfo{ShardID: m.ShardID, NodeID: m.AuthorID}, now)
	case message.DAGBFTVoteMessageType:
		var m message.DAGBFTVoteMsg
		if err := gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&m); err != nil {
			return fmt.Errorf("decode vote: %w", err)
		}
		return n.handleVote(ctx, &m, now)
	case message.DAGBFTCertMessageType:
		var m message.DAGBFTCertMsg
		if err := gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&m); err != nil {
			return fmt.Errorf("decode cert: %w", err)
		}
		return n.handleCert(ctx, &m, nodetopo.NodeInfo{ShardID: m.ShardID, NodeID: m.AuthorID}, now)
	case message.DAGBFTMissingReqMessageType:
		var m message.DAGBFTMissingReqMsg
		if err := gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&m); err != nil {
			return fmt.Errorf("decode missing req: %w", err)
		}
		return n.handleMissingReq(ctx, &m)
	case message.DAGBFTMissingRespMessageType:
		var m message.DAGBFTMissingRespMsg
		if err := gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&m); err != nil {
			return fmt.Errorf("decode missing resp: %w", err)
		}
		return n.handleMissingResp(ctx, &m, now)
	case message.DAGBFTRelayMessageType:
		var m message.DAGBFTRelayMsg
		if err := gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&m); err != nil {
			return fmt.Errorf("decode relay: %w", err)
		}
		return n.handleRelay(m, now)
	case message.DAGBFTRelayAckMessageType:
		var m message.DAGBFTRelayAckMsg
		if err := gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&m); err != nil {
			return fmt.Errorf("decode relay ack: %w", err)
		}
		delete(n.unackedRelays, relayKey{dstShard: m.DstShard, seq: m.Seq})
		return nil
	case message.StopConsensusMessageType:
		n.closeout.requested = true
		return nil
	case message.DAGBFTCloseMessageType:
		return n.handleCloseMsg(w.GetPayload())
	default:
		return fmt.Errorf("unexpected message type %q", w.GetMsgType())
	}
}

func (n *Node) handleReceiveTxs(payload []byte, now time.Time) error {
	var rt message.ReceiveTxsMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&rt); err != nil {
		return fmt.Errorf("decode ReceiveTxsMsg: %w", err)
	}

	return n.ingestAndRouteTxs(rt.Txs, now)
}

func (n *Node) handleRelay(m message.DAGBFTRelayMsg, now time.Time) error {
	if m.DstShard != n.lp.ShardID {
		return fmt.Errorf("relay msg dst shard %d != local %d", m.DstShard, n.lp.ShardID)
	}

	// Always ACK immediately so dropped ACKs recover cleanly.
	ack, err := message.WrapMsg(&message.DAGBFTRelayAckMsg{
		SrcShard: m.SrcShard,
		DstShard: m.DstShard,
		Seq:      m.Seq,
	})
	if err != nil {
		return fmt.Errorf("wrap relay ack: %w", err)
	}

	n.out.send(nodetopo.NodeInfo{ShardID: m.SrcShard, NodeID: coordinatorNodeID}, ack)

	key := relayInKey{srcShard: m.SrcShard, seq: m.Seq}
	if _, seen := n.seenRelays[key]; seen {
		return nil
	}

	n.seenRelays[key] = struct{}{}

	return n.ingestAndRouteTxs(m.Txs, now)
}

func (n *Node) ingestAndRouteTxs(txs []transaction.Transaction, now time.Time) error {
	if len(txs) == 0 {
		return nil
	}

	if err := n.txPool.AddTxs(txs); err != nil {
		return fmt.Errorf("txPool.AddTxs: %w", err)
	}

	if err := n.ingestTxPool(now); err != nil {
		return err
	}

	if !n.isCoordinator() {
		return nil
	}

	// Disjoint tx partitioning: route each tx only to its owner validator (hash(tx) % N).
	// The coordinator retains all txs locally in n.pending for stale liveness fallback if an owner is silent.
	byOwner := make(map[int][]transaction.Transaction)

	for i := range txs {
		h, err := txHash32(&txs[i])
		if err != nil {
			return err
		}

		if _, done := n.executed[h]; done {
			continue
		}

		if owner := n.ownerOf(h); owner != int(n.lp.NodeID) {
			byOwner[owner] = append(byOwner[owner], txs[i])
		}
	}

	for owner, part := range byOwner {
		w, err := message.WrapMsg(&message.ReceiveTxsMsg{Txs: part})
		if err != nil {
			return fmt.Errorf("wrap routed txs: %w", err)
		}

		n.out.send(nodetopo.NodeInfo{ShardID: n.lp.ShardID, NodeID: int64(owner)}, w)
	}

	return nil
}

func (n *Node) ingestTxPool(now time.Time) error {
	txs, err := n.txPool.PackTxs(poolDrainLimit)
	if err != nil {
		return fmt.Errorf("txPool.PackTxs: %w", err)
	}

	for _, tx := range txs {
		h, err := txHash32(&tx)
		if err != nil {
			return err
		}

		if _, done := n.executed[h]; done {
			continue
		}

		n.pending.add(tx, h, now)
	}

	return nil
}

func (n *Node) txEligibleToPack(pt *pendingTx) bool {
	if pt.packedRound > 0 && pt.packedRound+2 > n.currentRound {
		return false
	}

	// Suppress re-packing for 4 rounds (2 full Bullshark waves) after a tx appears in a certified
	// vertex; if that straggler vertex was permanently orphaned, the tx automatically becomes
	// eligible again and is re-packed, while n.executed guarantees at-most-once execution.
	if pt.certifiedRound > 0 && pt.certifiedRound+4 > n.currentRound {
		return false
	}

	return true
}

func (n *Node) hasPackableTx(now time.Time) bool {
	if len(n.pending.txs) == 0 {
		return false
	}

	me := int(n.lp.NodeID)

	for _, pt := range n.pending.txs {
		if !n.txEligibleToPack(pt) {
			continue
		}

		if n.ownerOf(pt.hash) == me {
			return true
		}

		if n.isCoordinator() && now.Sub(pt.arrived) >= n.staleFallback {
			return true
		}
	}

	return false
}

func (n *Node) selectTxs(now time.Time) []*pendingTx {
	limit := int(n.cfg.BlockSizeLimit)
	if limit <= 0 {
		limit = len(n.pending.txs)
	}

	if limit == 0 || len(n.pending.txs) == 0 {
		return nil
	}

	n.pending.compact()

	me := int(n.lp.NodeID)
	picked := make([]*pendingTx, 0, min(limit, len(n.pending.txs)))
	var fallback []*pendingTx

	for _, h := range n.pending.order {
		if len(picked) >= limit {
			break
		}

		pt, ok := n.pending.txs[h]
		if !ok || !n.txEligibleToPack(pt) {
			continue
		}

		if n.ownerOf(h) == me {
			picked = append(picked, pt)
		} else if n.isCoordinator() && now.Sub(pt.arrived) >= n.staleFallback {
			fallback = append(fallback, pt)
		}
	}

	for _, pt := range fallback {
		if len(picked) >= limit {
			break
		}

		picked = append(picked, pt)
	}

	return picked
}

func (n *Node) maybePropose(ctx context.Context, now time.Time) error {
	if !n.isActiveValidator() || n.proposedInRnd {
		return nil
	}

	parentRound := n.currentRound - 1
	if n.dag.roundCertCount(parentRound) < n.dag.quorum {
		return nil
	}

	// Bullshark voting round r_v = 2w: wait up to leaderGrace for anchor A_w from round 2w-1
	// so honest anchors are voted into the first wave without wasting a wave under WAN jitter.
	if n.currentRound%2 == 0 {
		wave := n.currentRound / 2
		if !n.dag.hasRoundAnchor(wave) && now.Sub(n.roundEnteredAt) < n.leaderGrace {
			return nil
		}
	}

	hasPackable := n.hasPackableTx(now)

	switch {
	case hasPackable:
		if !n.lastTxProposalAt.IsZero() && now.Sub(n.lastTxProposalAt) < n.proposalInterval {
			return nil
		}
	case n.dag.hasRecentUncommittedTxVertices():
		// Tail-drain fast empty/flush round: commit already-certified tx vertices without 2s idle stalls.
		if !n.lastProposalAt.IsZero() && now.Sub(n.lastProposalAt) < n.flushInterval {
			return nil
		}
	default:
		// Completely idle shard: emit heartbeat rounds at block_interval cadence.
		if !n.lastProposalAt.IsZero() && now.Sub(n.lastProposalAt) < n.proposalInterval {
			return nil
		}
	}

	var picked []*pendingTx
	if hasPackable {
		picked = n.selectTxs(now)
	}

	txs := make([]transaction.Transaction, len(picked))
	for i, pt := range picked {
		txs[i] = pt.tx
		pt.packedRound = n.currentRound
	}

	parents := n.dag.roundCertDigests(parentRound)
	txRoot, _, err := computeTxRoot(txs)
	if err != nil {
		return fmt.Errorf("compute tx root: %w", err)
	}

	tsNs := now.UnixNano()
	digest := computeVertexDigest(n.lp.ShardID, n.currentRound, n.lp.NodeID, tsNs, parents, txRoot)

	sig, err := n.keys.signVertex(n.lp.NodeID, digest)
	if err != nil {
		return fmt.Errorf("sign vertex: %w", err)
	}

	v := &message.DAGBFTVertexMsg{
		ShardID:     n.lp.ShardID,
		Round:       n.currentRound,
		AuthorID:    n.lp.NodeID,
		TimestampNs: tsNs,
		Parents:     parents,
		TxRoot:      txRoot,
		Txs:         txs,
		Digest:      digest,
		Signature:   sig,
	}

	n.proposedInRnd = true
	n.lastProposalAt = now
	if len(txs) > 0 {
		n.lastTxProposalAt = now
	}

	n.dag.storeBody(v)
	n.ownVertices[v.Digest] = &ownVertexState{
		vertex: v,
		votes:  make(map[int64][]byte, n.dag.quorum),
	}
	n.pruneOwnVertices()

	w, err := message.WrapMsg(v)
	if err != nil {
		return fmt.Errorf("wrap vertex: %w", err)
	}

	peers, err := n.shardPeers()
	if err != nil {
		return err
	}

	for _, peer := range peers {
		n.out.send(peer, w)
	}

	return n.voteForVertex(ctx, v, now)
}

func (n *Node) pruneOwnVertices() {
	if n.currentRound <= 8 {
		return
	}

	cutoff := n.currentRound - 8
	for dig, ov := range n.ownVertices {
		if ov.vertex.Round < cutoff {
			delete(n.ownVertices, dig)
		}
	}
}

func (n *Node) handleVertex(ctx context.Context, v *message.DAGBFTVertexMsg, from nodetopo.NodeInfo, now time.Time) error {
	if _, err := n.keys.verifyVertexMsg(v, n.dag.quorum); err != nil {
		return fmt.Errorf("verify vertex: %w", err)
	}

	n.dag.storeBody(v)
	delete(n.missingReqs, v.Digest)

	// Wake any certificate that was waiting on this vertex body.
	if err := n.drainPending(ctx, now); err != nil {
		return err
	}

	if n.dag.hasCert(v.Digest) || !n.isActiveValidator() {
		return nil
	}

	missing, err := n.dag.missingParents(v.Round, v.Parents)
	if err != nil {
		return err
	}

	if len(missing) > 0 {
		if _, exists := n.pendingVertices[v.Digest]; !exists {
			cp := *v
			n.pendingVertices[v.Digest] = &pendingVertexEntry{msg: &cp, from: from, addedAt: now}
		}

		n.requestMissingDigests(missing, from, now)

		return nil
	}

	return n.voteForVertex(ctx, v, now)
}

func (n *Node) voteForVertex(ctx context.Context, v *message.DAGBFTVertexMsg, now time.Time) error {
	if !n.isActiveValidator() {
		return nil
	}

	ra := roundAuthor{round: v.Round, author: v.AuthorID}
	if prev, already := n.dag.votedFor[ra]; already && prev != v.Digest {
		return fmt.Errorf("equivocating vertex at round %d author %d", v.Round, v.AuthorID)
	}

	n.dag.votedFor[ra] = v.Digest

	sig, err := n.keys.signVote(n.lp.NodeID, v.Round, v.AuthorID, v.Digest)
	if err != nil {
		return fmt.Errorf("sign vote: %w", err)
	}

	vote := &message.DAGBFTVoteMsg{
		ShardID:      n.lp.ShardID,
		Round:        v.Round,
		AuthorID:     v.AuthorID,
		VertexDigest: v.Digest,
		VoterID:      n.lp.NodeID,
		Signature:    sig,
	}

	n.stats.votesSent++

	if v.AuthorID == n.lp.NodeID {
		return n.handleVote(ctx, vote, now)
	}

	w, err := message.WrapMsg(vote)
	if err != nil {
		return fmt.Errorf("wrap vote: %w", err)
	}

	n.out.send(nodetopo.NodeInfo{ShardID: n.lp.ShardID, NodeID: v.AuthorID}, w)

	return nil
}

func (n *Node) handleVote(ctx context.Context, vote *message.DAGBFTVoteMsg, now time.Time) error {
	if vote.ShardID != n.lp.ShardID || vote.AuthorID != n.lp.NodeID {
		return fmt.Errorf("vote not addressed to self")
	}

	ov, ok := n.ownVertices[vote.VertexDigest]
	if !ok || ov.certified {
		return nil
	}

	if vote.Round != ov.vertex.Round {
		return fmt.Errorf("vote round %d != vertex round %d", vote.Round, ov.vertex.Round)
	}

	if _, dup := ov.votes[vote.VoterID]; dup {
		return nil
	}

	if !n.keys.verifyVoteSig(vote.VoterID, vote.Round, vote.AuthorID, vote.VertexDigest, vote.Signature) {
		return fmt.Errorf("invalid vote signature from %d", vote.VoterID)
	}

	ov.votes[vote.VoterID] = append([]byte(nil), vote.Signature...)

	if len(ov.votes) < n.dag.quorum {
		return nil
	}

	ov.certified = true
	n.stats.certsFormed++

	votes := make([]message.DAGBFTCertVote, 0, len(ov.votes))
	for voterID, sig := range ov.votes {
		votes = append(votes, message.DAGBFTCertVote{VoterID: voterID, Signature: sig})
	}

	sort.Slice(votes, func(i, j int) bool { return votes[i].VoterID < votes[j].VoterID })

	cert := &message.DAGBFTCertMsg{
		ShardID:      ov.vertex.ShardID,
		Round:        ov.vertex.Round,
		AuthorID:     ov.vertex.AuthorID,
		TimestampNs:  ov.vertex.TimestampNs,
		Parents:      ov.vertex.Parents,
		TxRoot:       ov.vertex.TxRoot,
		VertexDigest: ov.vertex.Digest,
		AuthorSig:    ov.vertex.Signature,
		Votes:        votes,
	}

	w, err := message.WrapMsg(cert)
	if err != nil {
		return fmt.Errorf("wrap cert: %w", err)
	}

	peers, err := n.shardPeers()
	if err != nil {
		return err
	}

	for _, peer := range peers {
		n.out.send(peer, w)
	}

	return n.handleCert(ctx, cert, n.selfInfo(), now)
}

func (n *Node) handleCert(ctx context.Context, cert *message.DAGBFTCertMsg, from nodetopo.NodeInfo, now time.Time) error {
	if n.dag.hasCert(cert.VertexDigest) {
		return nil
	}

	if err := n.keys.verifyCertMsg(cert, n.dag.quorum); err != nil {
		return fmt.Errorf("verify cert: %w", err)
	}

	missing, err := n.dag.missingParents(cert.Round, cert.Parents)
	if err != nil {
		return err
	}

	needBody := cert.TxRoot != emptyTxRoot && !n.dag.hasBody(cert.VertexDigest)
	if len(missing) > 0 || needBody {
		if _, exists := n.pendingCerts[cert.VertexDigest]; !exists {
			cp := *cert
			n.pendingCerts[cert.VertexDigest] = &pendingCertEntry{msg: &cp, from: from, addedAt: now}
		}

		if len(missing) > 0 {
			n.requestMissingDigests(missing, from, now)
		}

		return nil
	}

	return n.deliverReadyCert(ctx, cert, now)
}

func (n *Node) deliverReadyCert(ctx context.Context, cert *message.DAGBFTCertMsg, now time.Time) error {
	inserted, anchors, err := n.dag.insertCert(cert)
	if err != nil {
		return err
	}

	if !inserted {
		return nil
	}

	delete(n.pendingCerts, cert.VertexDigest)
	delete(n.pendingVertices, cert.VertexDigest)
	delete(n.missingReqs, cert.VertexDigest)

	if body, ok := n.dag.vertexBodies[cert.VertexDigest]; ok {
		for i := range body.Txs {
			if h, err := txHash32(&body.Txs[i]); err == nil {
				if pt, inPool := n.pending.txs[h]; inPool && cert.Round > pt.certifiedRound {
					pt.certifiedRound = cert.Round
				}
			}
		}
	}

	if err = n.applyCommittedAnchors(ctx, anchors, now); err != nil {
		return err
	}

	// Advance round as soon as quorum certificates exist for cert.Round >= currentRound.
	if cert.Round >= n.currentRound && n.dag.roundCertCount(cert.Round) >= n.dag.quorum {
		n.currentRound = cert.Round + 1
		n.roundEnteredAt = now
		n.proposedInRnd = false
	}

	return n.drainPending(ctx, now)
}

func (n *Node) drainPending(ctx context.Context, now time.Time) error {
	for {
		progressed := false

		// Drain ready certificates in deterministic (Round ASC, AuthorID ASC) order.
		var readyCerts []*message.DAGBFTCertMsg
		for dig, pe := range n.pendingCerts {
			if n.dag.hasCert(dig) {
				delete(n.pendingCerts, dig)
				continue
			}

			if pe.msg.TxRoot != emptyTxRoot && !n.dag.hasBody(dig) {
				continue
			}

			missing, err := n.dag.missingParents(pe.msg.Round, pe.msg.Parents)
			if err != nil {
				delete(n.pendingCerts, dig)
				continue
			}

			if len(missing) == 0 {
				readyCerts = append(readyCerts, pe.msg)
			}
		}

		if len(readyCerts) > 0 {
			sort.Slice(readyCerts, func(i, j int) bool {
				if readyCerts[i].Round != readyCerts[j].Round {
					return readyCerts[i].Round < readyCerts[j].Round
				}

				return readyCerts[i].AuthorID < readyCerts[j].AuthorID
			})

			for _, c := range readyCerts {
				delete(n.pendingCerts, c.VertexDigest)
				if err := n.deliverReadyCert(ctx, c, now); err != nil {
					return err
				}

				progressed = true
			}
		}

		// Drain ready vertices awaiting parents so we can vote for them.
		for dig, pv := range n.pendingVertices {
			if n.dag.hasCert(dig) {
				delete(n.pendingVertices, dig)
				continue
			}

			missing, err := n.dag.missingParents(pv.msg.Round, pv.msg.Parents)
			if err != nil {
				delete(n.pendingVertices, dig)
				continue
			}

			if len(missing) == 0 {
				delete(n.pendingVertices, dig)
				if err := n.voteForVertex(ctx, pv.msg, now); err != nil {
					slog.WarnContext(ctx, "vote for unblocked vertex failed", "err", err)
				}

				progressed = true
			}
		}

		if !progressed {
			break
		}
	}

	return nil
}

func (n *Node) requestMissingDigests(digests [][32]byte, preferred nodetopo.NodeInfo, now time.Time) {
	if len(digests) == 0 {
		return
	}

	peers, err := n.shardPeers()
	if err != nil || len(peers) == 0 {
		return
	}

	var due [][32]byte
	for _, d := range digests {
		if n.dag.hasCert(d) && n.dag.hasBody(d) {
			delete(n.missingReqs, d)
			continue
		}

		st := n.missingReqs[d]
		if st == nil {
			st = &missingReqState{}
			n.missingReqs[d] = st
		}

		if st.tries > 0 && now.Sub(st.lastReqAt) < missingRetryInterval {
			continue
		}

		st.lastReqAt = now
		st.tries++
		due = append(due, d)

		if len(due) >= maxMissingPerReq {
			break
		}
	}

	if len(due) == 0 {
		return
	}

	target := preferred
	if target.ShardID != n.lp.ShardID || target.NodeID == n.lp.NodeID {
		target = peers[0]
	} else if st := n.missingReqs[due[0]]; st != nil && st.tries > 1 {
		target = peers[(st.tries-1)%len(peers)]
	}

	w, err := message.WrapMsg(&message.DAGBFTMissingReqMsg{
		ShardID:     n.lp.ShardID,
		RequesterID: n.lp.NodeID,
		Digests:     due,
	})
	if err != nil {
		return
	}

	n.stats.missingPulls++
	n.out.send(target, w)
}

func (n *Node) syncMissing(now time.Time) error {
	if len(n.pendingVertices) == 0 && len(n.pendingCerts) == 0 {
		return nil
	}

	seen := make(map[[32]byte]struct{})
	var need [][32]byte
	var preferred nodetopo.NodeInfo

	addNeed := func(d [32]byte, from nodetopo.NodeInfo) {
		if _, ok := seen[d]; ok {
			return
		}

		seen[d] = struct{}{}
		need = append(need, d)
		if preferred.NodeID == 0 && from.ShardID == n.lp.ShardID && from.NodeID != n.lp.NodeID {
			preferred = from
		}
	}

	for _, pv := range n.pendingVertices {
		missing, err := n.dag.missingParents(pv.msg.Round, pv.msg.Parents)
		if err != nil {
			continue
		}

		for _, p := range missing {
			addNeed(p, pv.from)
		}
	}

	for _, pc := range n.pendingCerts {
		missing, err := n.dag.missingParents(pc.msg.Round, pc.msg.Parents)
		if err == nil {
			for _, p := range missing {
				addNeed(p, pc.from)
			}
		}

		if pc.msg.TxRoot != emptyTxRoot && !n.dag.hasBody(pc.msg.VertexDigest) &&
			now.Sub(pc.addedAt) >= missingPullGrace {
			addNeed(pc.msg.VertexDigest, pc.from)
		}
	}

	if len(need) > 0 {
		n.requestMissingDigests(need, preferred, now)
	}

	return nil
}

func (n *Node) handleMissingReq(ctx context.Context, req *message.DAGBFTMissingReqMsg) error {
	if req.ShardID != n.lp.ShardID || req.RequesterID == n.lp.NodeID {
		return nil
	}

	resp := &message.DAGBFTMissingRespMsg{
		ShardID:     n.lp.ShardID,
		ResponderID: n.lp.NodeID,
	}

	if req.SyncFromRound > 0 {
		if n.dag.prunedBeforeRound >= req.SyncFromRound && req.LedgerHeight < n.bc.GetCurHeader().Number {
			blocks, err := n.bc.GetCatchupBatch(ctx, int64(req.LedgerHeight)+1, closeCatchupBlockBatch)
			if err != nil {
				return fmt.Errorf("dagbft catchup batch: %w", err)
			}

			resp.Blocks = blocks
		} else {
			have := make(map[[32]byte]struct{}, len(req.HaveDigests))
			for _, d := range req.HaveDigests {
				have[d] = struct{}{}
			}

			for r := req.SyncFromRound; r <= req.SyncToRound && len(resp.Certs) < closeCatchupCertBatch; r++ {
				m := n.dag.dag[r]
				if len(m) == 0 {
					continue
				}

				authors := make([]int64, 0, len(m))
				for a := range m {
					authors = append(authors, a)
				}

				sort.Slice(authors, func(i, j int) bool { return authors[i] < authors[j] })

				for _, a := range authors {
					if len(resp.Certs) >= closeCatchupCertBatch {
						break
					}

					ce := m[a]
					if _, ok := have[ce.msg.VertexDigest]; ok {
						continue
					}

					if ce.hasTxs {
						body, ok := n.dag.vertexBodies[ce.msg.VertexDigest]
						if !ok {
							continue
						}

						resp.Vertices = append(resp.Vertices, *body)
					}

					resp.Certs = append(resp.Certs, ce.msg)
				}
			}
		}
	} else {
		addedCert := make(map[[32]byte]struct{})
		addedVert := make(map[[32]byte]struct{})

		for _, d := range req.Digests {
			if ce, ok := n.dag.certsByDigest[d]; ok && ce.msg.Round > 0 {
				if _, dup := addedCert[d]; !dup {
					resp.Certs = append(resp.Certs, ce.msg)
					addedCert[d] = struct{}{}
				}
			}

			if body, ok := n.dag.vertexBodies[d]; ok {
				if _, dup := addedVert[d]; !dup {
					resp.Vertices = append(resp.Vertices, *body)
					addedVert[d] = struct{}{}
				}
			}
		}
	}

	if len(resp.Certs) == 0 && len(resp.Vertices) == 0 && len(resp.Blocks) == 0 {
		return nil
	}

	w, err := message.WrapMsg(resp)
	if err != nil {
		return fmt.Errorf("wrap missing resp: %w", err)
	}

	n.out.send(nodetopo.NodeInfo{ShardID: n.lp.ShardID, NodeID: req.RequesterID}, w)

	return nil
}

func (n *Node) handleMissingResp(ctx context.Context, resp *message.DAGBFTMissingRespMsg, now time.Time) error {
	if resp.ShardID != n.lp.ShardID {
		return nil
	}

	from := nodetopo.NodeInfo{ShardID: resp.ShardID, NodeID: resp.ResponderID}

	// Pruned ledger-block fallback during closeout catchup.
	for i := range resp.Blocks {
		b := resp.Blocks[i]
		cur := n.bc.GetCurHeader()
		if b.Number <= cur.Number {
			continue
		}

		if b.Number != cur.Number+1 {
			break
		}

		if err := n.bc.AddBlock(ctx, &b); err != nil {
			return fmt.Errorf("apply fallback catchup block %d: %w", b.Number, err)
		}

		if err := n.recordBlock(&b); err != nil {
			return err
		}

		n.stats.txLedgerBlocks++
		n.stats.executedTxs += int64(len(b.TxList))
	}

	// Ingest vertex bodies FIRST so certs referencing them can be delivered immediately.
	for i := range resp.Vertices {
		v := resp.Vertices[i]
		if _, err := n.keys.verifyVertexMsg(&v, n.dag.quorum); err != nil {
			return fmt.Errorf("verify resp vertex: %w", err)
		}

		n.dag.storeBody(&v)
		delete(n.missingReqs, v.Digest)
	}

	certs := resp.Certs
	sort.Slice(certs, func(i, j int) bool {
		if certs[i].Round != certs[j].Round {
			return certs[i].Round < certs[j].Round
		}

		return certs[i].AuthorID < certs[j].AuthorID
	})

	prevHeight := n.bc.GetCurHeader().Number

	for i := range certs {
		c := certs[i]
		if err := n.handleCert(ctx, &c, from, now); err != nil {
			return fmt.Errorf("deliver resp cert: %w", err)
		}
	}

	if err := n.drainPending(ctx, now); err != nil {
		return err
	}

	// If catchup made progress during closeout, trigger the next batch immediately.
	if n.closeout.targetSet && n.bc.GetCurHeader().Number > prevHeight {
		n.closeout.nextRetry = time.Time{}
	}

	return nil
}

// applyCommittedAnchors executes each committed Bullshark anchor's deterministically ordered
// uncommitted causal sub-DAG ONCE on pkg/chain (zero preview/double execution), writes every
// replica's block_record.csv, and on the shard coordinator reports to supervisor and relays Relay2 txs.
func (n *Node) applyCommittedAnchors(ctx context.Context, anchors []committedAnchor, now time.Time) error {
	if len(anchors) == 0 {
		return nil
	}

	limit := int(n.cfg.BlockSizeLimit)

	for _, anc := range anchors {
		var (
			orderedTxs      []transaction.Transaction
			earliestPropose time.Time
		)

		for _, cv := range anc.vertices {
			vTime := time.Unix(0, cv.cert.msg.TimestampNs)
			for _, tx := range cv.txs {
				h, err := txHash32(&tx)
				if err != nil {
					return err
				}

				if _, done := n.executed[h]; done {
					continue
				}

				n.executed[h] = struct{}{}
				n.pending.remove(h)
				orderedTxs = append(orderedTxs, tx)

				if earliestPropose.IsZero() || vTime.Before(earliestPropose) {
					earliestPropose = vTime
				}
			}
		}

		if len(orderedTxs) == 0 {
			continue
		}

		classified, err := classifyRelayTxs(orderedTxs, n.lp.ShardID, n.cfg.ShardNum)
		if err != nil {
			return fmt.Errorf("classify relay txs: %w", err)
		}

		if len(classified) == 0 {
			continue
		}

		chunkSize := len(classified)
		if limit > 0 && limit < chunkSize {
			chunkSize = limit
		}

		blockTime := time.Unix(0, anc.anchor.msg.TimestampNs)

		for off := 0; off < len(classified); off += chunkSize {
			end := min(off+chunkSize, len(classified))
			chunk := classified[off:end]

			lb, err := n.bc.CommitBlockOnce(
				ctx,
				account.Address{},
				block.TxBlockType,
				blockTime,
				block.Body{TxList: chunk},
				block.MigrationOpt{},
			)
			if err != nil {
				return fmt.Errorf("CommitBlockOnce wave %d: %w", anc.wave, err)
			}

			n.stats.txLedgerBlocks++
			n.stats.executedTxs += int64(len(chunk))

			if err = n.recordBlock(lb); err != nil {
				return err
			}

			if n.isCoordinator() {
				inner, r1, r2 := splitRelayTxs(lb.TxList)
				if err = n.reportBlock(inner, r1, r2, earliestPropose, now); err != nil {
					return err
				}

				if err = n.enqueueRelays(r1, now); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

func classifyRelayTxs(txs []transaction.Transaction, shardID, shardNum int64) ([]transaction.Transaction, error) {
	out := make([]transaction.Transaction, 0, len(txs))

	for _, tx := range txs {
		if tx.RelayStage != transaction.UndeterminedRelayTx {
			out = append(out, tx)
			continue
		}

		senderShard := partition.DefaultAccountLoc(tx.Sender, shardNum)
		recipientShard := partition.DefaultAccountLoc(tx.Recipient, shardNum)

		if senderShard != shardID {
			slog.Error("dagbft misrouted tx: sender shard mismatch",
				"cur_shard", shardID, "expect_shard", senderShard)
			continue
		}

		if senderShard == recipientShard {
			out = append(out, tx)
			continue
		}

		thash, err := tx.Hash()
		if err != nil {
			return nil, fmt.Errorf("tx.Hash: %w", err)
		}

		r1 := tx
		r1.RelayStage = transaction.Relay1Tx
		r1.ROriginalHash = thash
		out = append(out, r1)
	}

	return out, nil
}

func splitRelayTxs(txs []transaction.Transaction) (inner, r1, r2 []transaction.Transaction) {
	for _, tx := range txs {
		switch tx.RelayStage {
		case transaction.UndeterminedRelayTx:
			inner = append(inner, tx)
		case transaction.Relay1Tx:
			r1 = append(r1, tx)
		case transaction.Relay2Tx:
			r2 = append(r2, tx)
		}
	}

	return inner, r1, r2
}

func (n *Node) reportBlock(
	inner, r1, r2 []transaction.Transaction,
	proposeTime, now time.Time,
) error {
	rbm := &message.RelayBlockInfoMsg{
		InnerShardTxs:    inner,
		Relay1Txs:        r1,
		Relay2Txs:        r2,
		ShardID:          n.lp.ShardID,
		Epoch:            n.bc.GetEpochID(),
		BlockProposeTime: proposeTime,
		BlockCommitTime:  time.Now(),
	}

	w, err := message.WrapBlockReport(rbm)
	if err != nil {
		return fmt.Errorf("WrapBlockReport: %w", err)
	}

	spv, err := n.resolver.GetSupervisor()
	if err != nil {
		return fmt.Errorf("GetSupervisor: %w", err)
	}

	n.out.send(spv, w)
	n.lastReportAt = now

	return nil
}

func (n *Node) maybeReportIdle(now time.Time) error {
	if !n.isCoordinator() || len(n.pending.txs) > 0 || n.dag.hasRecentUncommittedTxVertices() || len(n.unackedRelays) > 0 {
		return nil
	}

	if now.Sub(n.lastReportAt) < n.proposalInterval {
		return nil
	}

	return n.reportBlock(nil, nil, nil, now, now)
}

func (n *Node) enqueueRelays(r1Txs []transaction.Transaction, now time.Time) error {
	if len(r1Txs) == 0 {
		return nil
	}

	byDst := make(map[int64][]transaction.Transaction)

	for _, tx := range r1Txs {
		dst := partition.DefaultAccountLoc(tx.Recipient, n.cfg.ShardNum)
		r2 := tx
		r2.RelayStage = transaction.Relay2Tx
		byDst[dst] = append(byDst[dst], r2)
	}

	for dst, batch := range byDst {
		n.nextRelaySeq[dst]++
		seq := n.nextRelaySeq[dst]

		msg := message.DAGBFTRelayMsg{
			SrcShard: n.lp.ShardID,
			DstShard: dst,
			Seq:      seq,
			Txs:      batch,
		}

		w, err := message.WrapMsg(&msg)
		if err != nil {
			return fmt.Errorf("wrap relay batch: %w", err)
		}

		n.unackedRelays[relayKey{dstShard: dst, seq: seq}] = &pendingRelay{
			msg:       msg,
			wrapped:   w,
			lastRetry: now,
		}

		destNode := nodetopo.NodeInfo{ShardID: dst, NodeID: coordinatorNodeID}
		n.out.sendDedup(destNode, w, dedupKey{dest: destNode, kind: message.DAGBFTRelayMessageType, id: seq, set: true}, true)
	}

	return nil
}

func (n *Node) retryRelays(now time.Time) error {
	if !n.isCoordinator() || len(n.unackedRelays) == 0 {
		return nil
	}

	for k, pr := range n.unackedRelays {
		if now.Sub(pr.lastRetry) < relayRetryInterval {
			continue
		}

		destNode := nodetopo.NodeInfo{ShardID: k.dstShard, NodeID: coordinatorNodeID}
		dk := dedupKey{dest: destNode, kind: message.DAGBFTRelayMessageType, id: k.seq, set: true}
		if n.out.hasInflight(dk) {
			continue
		}

		pr.lastRetry = now
		n.out.sendDedup(destNode, pr.wrapped, dk, true)
	}

	return nil
}

func (n *Node) recordBlock(b *block.Block) error {
	line, err := block.ConvertBlock2Line(b)
	if err != nil {
		return fmt.Errorf("ConvertBlock2Line: %w", err)
	}

	if err = n.csw.WriteLine2CSV(line); err != nil {
		return fmt.Errorf("WriteLine2CSV: %w", err)
	}

	return nil
}
