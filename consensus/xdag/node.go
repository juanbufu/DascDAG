// Package xdag implements the dual-layer consensus node: a shard-layer block DAG ordered by
// DAGKNIGHT (bounded window) or GHOSTDAG, sealed by hybrid PoW/PoA, executed through the same
// pkg/chain ledger as PBFT, plus a committee-layer PBFT root chain over shard leaders elected
// with a BLS threshold beacon, BLS-VRF sortition and Algorithm 3 seat quotas.
package xdag

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/insideop/txblockop"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/dagknight"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/dedup"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/ghostdag"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/hybrid"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/types"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/chain"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/txpool"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/csvwrite"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

const (
	// executeInterval is the period of the serial event loop.
	executeInterval    = 100 * time.Millisecond
	blockRecordPathFmt = "shard=%d_node=%d/block_record.csv"
	// coordinatorNodeID is the shard coordinator (relay forwarder and single supervisor reporter).
	coordinatorNodeID int64 = 0
	// metricReportInterval is the period of DAGMetricReportMsg emission by shard coordinators.
	metricReportInterval = time.Second
	// defaultKnightMajorityRatio is the honest-blue cluster coverage target used when
	// knight_majority_ratio is 0 (see dagknight/DESIGN_NOTES.md).
	defaultKnightMajorityRatio = 0.90
)

// ErrInvalidDAGConfig reports an unusable dual-layer configuration.
var ErrInvalidDAGConfig = errors.New("invalid dual-layer DAG config")

type messageHandleFunc func(context.Context, []byte) error

// confirmDepther is implemented by both ordering engines.
type confirmDepther interface {
	ConfirmDepth() uint64
}

// Node is a dual-layer consensus node. All state is driven by a single goroutine (run).
type Node struct {
	// out counts application bytes sent per message type (payload x destinations), for the
	// communication-overhead breakdown logged at close.
	out netCounter

	compact *compactState
	outbox  *outboxes // nil: synchronous sends (unit tests)

	conn     *network.ConnHandler
	resolver nodetopo.NodeMapper
	cfg      config.ConsensusNodeCfg
	lp       config.LocalParams

	bc      *chain.Chain
	txPool  txpool.TxPool
	csw     *csvwrite.CSVSeqWriter
	relayOp *txblockop.RelayTxBlockOp

	engine   types.OrderingEngine
	sw       hybrid.Switch
	filter   *dedup.Filter
	ids      *identities
	self     *nodeIdentity
	engineID uint8

	activeNodes int
	batchBlocks int // confirmed DAG blocks per deterministic ledger checkpoint
	shard       *shardState
	ledger      *ledgerState
	ep          *epochManager
	stats       nodeStats
	cross       *crossState
	anchor      anchorStats

	handlers       map[string]messageHandleFunc
	lastMetricSent time.Time
	closed         bool
}

// NewNode validates the dual-layer configuration (fail-closed, including the epoch-0 committee
// seat allocation) and builds a node. Infeasible quota configurations return the typed
// *election.QuotaError (ErrStrictQuotaInfeasible / ErrBalancedSplitInfeasible).
func NewNode(
	conn *network.ConnHandler,
	nodeM nodetopo.NodeMapper,
	cfg config.ConsensusNodeCfg,
	lp config.LocalParams,
) (n *Node, rErr error) {
	dcfg, err := normalizeDAGCfg(cfg)
	if err != nil {
		return nil, err
	}

	cfg.DAG = dcfg

	if lp.ShardID < 0 || lp.ShardID >= cfg.ShardNum || lp.NodeID < 0 || lp.NodeID >= cfg.NodeNum {
		return nil, fmt.Errorf("%w: shard %d node %d outside %dx%d", ErrInvalidDAGConfig,
			lp.ShardID, lp.NodeID, cfg.ShardNum, cfg.NodeNum)
	}

	engine, engineID, err := newEngine(cfg)
	if err != nil {
		return nil, err
	}

	if err = engine.InitGenesis(genesisHash(lp.ShardID), 0); err != nil {
		return nil, fmt.Errorf("init dag genesis: %w", err)
	}

	ids, err := newIdentities(cfg.ShardNum, cfg.NodeNum)
	if err != nil {
		return nil, fmt.Errorf("derive identities: %w", err)
	}

	self, _ := ids.node(lp.ShardID, lp.NodeID)

	// Fail closed before touching storage: the epoch-0 election must be feasible.
	ep, err := newEpochManager(cfg, lp, ids)
	if err != nil {
		return nil, fmt.Errorf("epoch 0 committee election: %w", err)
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

	filter := dedup.NewFilter(cfg.DAG.DedupEnabled, dedup.DefaultWindowSize)
	filter.RelayLeaderOnly = true

	active := int(cfg.NodeNum) - cfg.DAG.FaultyShardNodes

	n = &Node{
		conn:     conn,
		resolver: nodeM,
		cfg:      cfg,
		lp:       lp,

		bc:      bc,
		txPool:  txp,
		csw:     csw,
		relayOp: txblockop.NewRelayTxBlockOp(bc, conn, nodeM, cfg, lp),

		engine:   engine,
		sw:       newSwitch(cfg),
		filter:   filter,
		ids:      ids,
		self:     self,
		engineID: engineID,

		activeNodes: active,
		batchBlocks: ledgerBatchBlocks(cfg.DAG.LedgerBatchBlocks, active),
		shard:       newShardState(),
		compact:     newCompactState(),
		ledger:      newLedgerState(bc.GetCurHeader().StateRoot),
		ep:          ep,
		cross:       newCrossState(),

		handlers: make(map[string]messageHandleFunc),
	}

	if cfg.DAG.OptimizeTxResp {
		n.compact.txRespDedup = newTxRespDedup(defaultTxRespDedupMaxSlots, defaultTxRespDedupTTL)
	}

	if cfg.DAG.CrossTrafficDiagnostics {
		n.out.diagnostics = &trafficDiagnostics{byDestination: make(map[trafficKey]int64)}
	}

	if asyncSendDefault {
		n.outbox = newOutboxes(conn)
		n.outbox.splitBulk = cfg.DAG.OutboxBulkSplit
		n.outbox.measureWait = cfg.DAG.CrossTrafficDiagnostics
		n.outbox.setFlowControl(int(orDefault(int64(cfg.DAG.BulkSendConcurrency), 4)), cfg.DAG.BulkSendMbps*1e6/8)
	}

	n.registerHandlers()

	return n, nil
}

// normalizeDAGCfg fills defaults and validates the dual-layer parameters.
func normalizeDAGCfg(cfg config.ConsensusNodeCfg) (config.DAGCfg, error) {
	d := cfg.DAG

	if !config.IsDualLayerConsensus(cfg.ConsensusType) {
		return d, fmt.Errorf("%w: consensus type %q is not dual-layer", ErrInvalidDAGConfig, cfg.ConsensusType)
	}

	if cfg.ShardNum <= 0 || cfg.NodeNum <= 0 {
		return d, fmt.Errorf("%w: shard_num=%d node_num=%d", ErrInvalidDAGConfig, cfg.ShardNum, cfg.NodeNum)
	}

	expected := config.DAGEngineModeDAGKnight
	if cfg.ConsensusType == config.DualGHOSTDAGRelayConsensus {
		expected = config.DAGEngineModeGHOSTDAG
	}

	if d.EngineMode == "" {
		d.EngineMode = expected
	}

	if d.EngineMode != expected {
		return d, fmt.Errorf("%w: engine_mode %q does not match consensus_type %q",
			ErrInvalidDAGConfig, d.EngineMode, cfg.ConsensusType)
	}

	if d.QuotaMode == "" {
		d.QuotaMode = config.QuotaModePaper
	}

	if d.QuotaMode != config.QuotaModeStrictLtHalf && d.QuotaMode != config.QuotaModeTwoShardBalancedLeHalf &&
		d.QuotaMode != config.QuotaModePaper {
		return d, fmt.Errorf("%w: unsupported quota_mode %q", ErrInvalidDAGConfig, d.QuotaMode)
	}

	if d.FaultyShardNodes < 0 || int64(d.FaultyShardNodes) >= cfg.NodeNum {
		return d, fmt.Errorf("%w: faulty_shard_nodes %d not in [0, node_num)", ErrInvalidDAGConfig, d.FaultyShardNodes)
	}

	if d.FaultyCommitteeNodes < 0 || d.CommitteeMinSize < 0 || d.CommitteeTargetSize < 0 || d.HybridCMin < 0 {
		return d, fmt.Errorf("%w: negative committee/hybrid parameter", ErrInvalidDAGConfig)
	}

	if d.QuotaThresholdT < 0 || d.QuotaThresholdT > 1 {
		return d, fmt.Errorf("%w: quota_threshold_t %v not in (0, 1]", ErrInvalidDAGConfig, d.QuotaThresholdT)
	}

	if cfg.BlockInterval <= 0 {
		return d, fmt.Errorf("%w: block_interval must be positive", ErrInvalidDAGConfig)
	}

	if d.RegularRootEntryLimit < 0 || (d.RegularRootEntryLimit > 0 &&
		(cfg.BlockSizeLimit <= 0 || d.RegularRootEntryLimit < cfg.BlockSizeLimit)) {
		return d, fmt.Errorf("%w: regular_root_entry_limit must be zero or at least the positive ledger limit (%d)",
			ErrInvalidDAGConfig, cfg.BlockSizeLimit)
	}

	if d.LedgerBatchBlocks < 0 {
		return d, fmt.Errorf("%w: ledger_batch_blocks %d must be >= 0", ErrInvalidDAGConfig, d.LedgerBatchBlocks)
	}

	if d.KnightMajorityRatio < 0 || d.KnightMajorityRatio > 1 {
		return d, fmt.Errorf("%w: knight_majority_ratio %v not in [0, 1]", ErrInvalidDAGConfig, d.KnightMajorityRatio)
	}

	return d, nil
}

func newEngine(cfg config.ConsensusNodeCfg) (types.OrderingEngine, uint8, error) {
	d := cfg.DAG

	if d.EngineMode == config.DAGEngineModeGHOSTDAG {
		gc := ghostdag.DefaultConfig()
		gc.K = d.GhostdagK

		if d.GhostdagConfirmDepth > 0 {
			gc.ConfirmDepth = d.GhostdagConfirmDepth
		}

		if d.AutoParams {
			active := int(cfg.NodeNum) - d.FaultyShardNodes
			gc.K = DeriveGhostdagK(active, cfg.BlockInterval, orDefault(d.DelayBoundMs, 100), orDefaultF(d.KTolerance, 0.01))
			gc.ConfirmDepth = max(DeriveConfirmDepth(orDefaultF(d.AdversaryShare, 0.25), orDefaultF(d.FinalityRisk, 1e-6)), 1)
		}

		if d.FixedConfirmDepth > 0 {
			gc.ConfirmDepth = d.FixedConfirmDepth
		}

		if d.AutoParams && d.DelayBoundMs > 0 {
			gc.SettleNs = uint64(2 * d.DelayBoundMs * int64(time.Millisecond))
		}

		e, err := ghostdag.New(gc)
		if err != nil {
			return nil, 0, fmt.Errorf("new ghostdag engine: %w", err)
		}

		return e, engineCodeGHOSTDAG, nil
	}

	kc := dagknight.DefaultConfig()
	if d.KnightWindowSize > 0 {
		kc.WindowSize = d.KnightWindowSize
	}

	if d.KnightMaxK > 0 {
		kc.MaxK = d.KnightMaxK
	}

	if d.KnightConfirmAlpha > 0 {
		kc.ConfirmAlpha = d.KnightConfirmAlpha
	}

	if d.KnightConfirmMin > 0 {
		kc.ConfirmMin = d.KnightConfirmMin
	}

	if d.KnightConfirmMax > 0 {
		kc.ConfirmMax = d.KnightConfirmMax
	}

	kc.MajorityRatio = defaultKnightMajorityRatio
	if d.KnightMajorityRatio > 0 {
		kc.MajorityRatio = d.KnightMajorityRatio
	}

	kc.ConfirmMax = max(kc.ConfirmMax, kc.ConfirmMin)

	e, err := dagknight.New(kc)
	if err != nil {
		return nil, 0, fmt.Errorf("new dagknight engine: %w", err)
	}

	return e, engineCodeDAGKNIGHT, nil
}

func orDefault(v, def int64) int64 {
	if v > 0 {
		return v
	}

	return def
}

func orDefaultF(v, def float64) float64 {
	if v > 0 {
		return v
	}

	return def
}

func newSwitch(cfg config.ConsensusNodeCfg) hybrid.Switch {
	sw := hybrid.DefaultSwitch()
	if cfg.DAG.HybridCMin > 0 {
		sw.CMin = cfg.DAG.HybridCMin
	}

	if cfg.DAG.PowDifficultyBits > 0 {
		sw.BaseDifficultyBits = min(cfg.DAG.PowDifficultyBits, hybrid.MaxDifficultyBits)
	}

	sw.TargetBlockIntervalMs = cfg.BlockInterval

	return sw
}

// Start runs the serial event loop until a stop message arrives.
func (n *Node) Start() error {
	slog.Info("dual-layer DAG node started",
		"shard", n.lp.ShardID, "node", n.lp.NodeID, "engine", n.cfg.DAG.EngineMode,
		"active nodes", n.activeNodes, "seal mode", n.sw.Mode(n.activeNodes),
		"pow bits", n.sw.DifficultyBits(n.activeNodes), "ledger batch blocks", n.batchBlocks,
		"regular_root_entry_limit", n.cfg.DAG.RegularRootEntryLimit,
		"quota mode", n.cfg.DAG.QuotaMode, "committee size", n.ep.cur.quota.Total,
		"ghostdag k", n.engine.Stats().CurrentInferredK, "confirm depth", engineDepth(n.engine),
		"block timing", n.cfg.DAG.BlockTiming, "poisson seed", n.cfg.DAG.PoissonSeed,
		"compact cross report", n.cfg.DAG.CompactCrossReport, "compress tx forward", n.cfg.DAG.CompressTxForward,
		"committee liveness fix", n.cfg.DAG.CommitteeLivenessFix, "outbox bulk split", n.cfg.DAG.OutboxBulkSplit,
		"optimize tx resp", n.cfg.DAG.OptimizeTxResp,
		"owner packing", n.cfg.DAG.OwnerPacking, "owner routing", n.cfg.DAG.OwnerRouting,
		"adversary share q", orDefaultF(n.cfg.DAG.AdversaryShare, 0.25),
		"reorg bound (q/p)^d", ReorgBound(orDefaultF(n.cfg.DAG.AdversaryShare, 0.25), engineDepth(n.engine)))

	n.beginEpoch(context.Background(), n.ep.cur, time.Now())

	tk := time.NewTicker(executeInterval)
	defer tk.Stop()

	for range tk.C {
		if n.closed {
			break
		}

		n.step(context.Background(), time.Now())
	}

	n.closeAll()

	return nil
}

// step runs one iteration of the event loop.
func (n *Node) step(ctx context.Context, now time.Time) {
	for _, msg := range n.conn.DrainMsgBuffer() {
		if err := n.handleMessage(ctx, msg); err != nil {
			slog.ErrorContext(ctx, "handleMessage failed", "type", msg.GetMsgType(), "err", err)
		}
	}

	if n.closed {
		return
	}

	if err := n.ingestTxPool(); err != nil {
		slog.ErrorContext(ctx, "ingest tx pool failed", "err", err)
	}

	if err := n.maybePropose(ctx, now); err != nil {
		slog.ErrorContext(ctx, "propose dag block failed", "err", err)
	}

	if err := n.flushForward(ctx); err != nil {
		slog.ErrorContext(ctx, "flush tx forwarding failed", "err", err)
	}

	n.retryOrphanRequests(ctx, now)
	n.retryPartial(ctx, now)

	if err := n.executeConfirmed(ctx, now); err != nil {
		slog.ErrorContext(ctx, "execute confirmed dag blocks failed", "err", err)
	}

	n.sampleAdaptation()

	n.electionTick(ctx, now)

	if err := n.epochTick(ctx, now); err != nil {
		slog.ErrorContext(ctx, "committee epoch step failed", "err", err)
	}

	if err := n.crossTick(ctx, now); err != nil {
		slog.ErrorContext(ctx, "cross-shard committee step failed", "err", err)
	}

	if n.isCoordinator() && now.Sub(n.lastMetricSent) >= metricReportInterval {
		if err := n.sendMetricReport(ctx, now); err != nil {
			slog.ErrorContext(ctx, "send metric report failed", "err", err)
		}
	}
}

func (n *Node) registerHandlers() {
	n.handlers[message.StopConsensusMessageType] = n.handleStop
	n.handlers[message.ReceiveTxsMessageType] = n.handleReceiveTxs
	n.handlers[message.DAGBlockGossipMessageType] = n.handleGossip
	n.handlers[message.DAGTxReqMessageType] = n.handleTxReq
	n.handlers[message.DAGTxRespMessageType] = n.handleTxResp
	n.handlers[message.DAGMissingReqMessageType] = n.handleMissingReq
	n.handlers[message.DAGMissingRespMessageType] = n.handleMissingResp
	n.handlers[message.CommitteePreprepareMessageType] = n.handleCommitteeEnvelope
	n.handlers[message.CommitteePrepareMessageType] = n.handleCommitteeEnvelope
	n.handlers[message.CommitteeCommitMessageType] = n.handleCommitteeEnvelope
	n.handlers[message.CommitteeViewChangeMessageType] = n.handleCommitteeEnvelope
	n.handlers[message.CommitteeDecisionMessageType] = n.handleCommitteeEnvelope
	n.handlers[message.CommitteeShardRootMessageType] = n.handleShardRoot
	n.handlers[message.CARevocationMessageType] = n.handleCARevocation
	n.handlers[message.ElectionShareMessageType] = n.handleElectionShare
	n.handlers[message.ElectionLotteryMessageType] = n.handleElectionLottery
	n.handlers[message.LeaderAnnounceMessageType] = n.handleLeaderAnnounce
	n.handlers[message.CrossReportMessageType] = n.handleCrossReport
	n.handlers[message.CrossContentMessageType] = n.handleCrossContent
	n.handlers[message.CrossInventoryMessageType] = n.handleCrossInventory
	n.handlers[message.CrossBatchReqMessageType] = n.handleCrossBatchReq
}

func (n *Node) handleMessage(ctx context.Context, msg *rpcserver.WrappedMsg) error {
	h, ok := n.handlers[msg.GetMsgType()]
	if !ok {
		return fmt.Errorf("unexpected message type %q", msg.GetMsgType())
	}

	return h(ctx, msg.GetPayload())
}

func (n *Node) handleStop(ctx context.Context, _ []byte) error {
	n.closed = true

	slog.InfoContext(ctx, "handle stop consensus message")

	return nil
}

func (n *Node) isCoordinator() bool {
	return dedup.IsRelayCoordinator(n.lp.NodeID, coordinatorNodeID)
}

// isActiveMiner reports whether this node produces DAG blocks (fault injection silences
// nodes with NodeID >= NodeNum - FaultyShardNodes).
func (n *Node) isActiveMiner() bool {
	return n.lp.NodeID < int64(n.activeNodes)
}

func (n *Node) shardPeers() ([]nodetopo.NodeInfo, error) {
	nodes, err := n.resolver.GetNodesInShard(n.lp.ShardID)
	if err != nil {
		return nil, fmt.Errorf("GetNodesInShard failed: %w", err)
	}

	peers := make([]nodetopo.NodeInfo, 0, len(nodes))

	for _, p := range nodes {
		if p.NodeID != n.lp.NodeID {
			peers = append(peers, p)
		}
	}

	return peers, nil
}

func (n *Node) broadcast(ctx context.Context, dest []nodetopo.NodeInfo, msg any) error {
	return n.broadcastMeasured(ctx, dest, msg, "")
}

func (n *Node) broadcastMeasured(ctx context.Context, dest []nodetopo.NodeInfo, msg any, kind string) error {
	return n.broadcastMeasuredDedup(ctx, dest, msg, kind, nil)
}

func (n *Node) broadcastMeasuredDedup(
	ctx context.Context,
	dest []nodetopo.NodeInfo,
	msg any,
	kind string,
	dedupFor func(nodetopo.NodeInfo) outboxDedupKey,
) error {
	if len(dest) == 0 {
		return nil
	}

	w, err := message.WrapMsg(msg)
	if err != nil {
		return fmt.Errorf("wrap message: %w", err)
	}

	if n.cfg.DAG.CompressTxForward && w.GetMsgType() == message.ReceiveTxsMessageType {
		original := len(w.GetPayload())
		payload, err := compactForward(w.GetPayload())
		if err != nil {
			return fmt.Errorf("compress forwarded transactions: %w", err)
		}
		w.Payload = payload
		if d := n.out.diagnostics; d != nil {
			d.forwardSaved += int64(original-len(payload)) * int64(len(dest))
		}
	}

	if n.outbox == nil {
		n.out.add(w, kind, dest...)
		logCrossScheduled(msg, dest, kind, n.ep.cur.epoch, len(w.GetPayload()))
		n.conn.GroupBroadcastMessage(ctx, dest, w)
		return nil
	}

	if dedupFor == nil {
		n.out.add(w, kind, dest...)
		logCrossScheduled(msg, dest, kind, n.ep.cur.epoch, len(w.GetPayload()))
		for _, d := range dest {
			n.outbox.send(d, w)
		}
		return nil
	}

	sent := make([]nodetopo.NodeInfo, 0, len(dest))
	for _, d := range dest {
		if n.outbox.sendDedup(d, w, dedupFor(d)) {
			sent = append(sent, d)
		}
	}

	if len(sent) > 0 {
		n.out.add(w, kind, sent...)
		logCrossScheduled(msg, sent, kind, n.ep.cur.epoch, len(w.GetPayload()))
	}

	return nil
}

func logCrossScheduled(msg any, dest []nodetopo.NodeInfo, kind string, epoch uint64, size int) {
	if m, ok := msg.(*message.CrossReportMsg); ok && m.TraceSequence != 0 {
		for _, d := range dest {
			slog.Info("cross batch transmission scheduled", "sequence", m.TraceSequence,
				"dest shard", d.ShardID, "dest node", d.NodeID, "kind", kind,
				"epoch", epoch, "bytes", size)
		}
	}
}

// netCounter accumulates sent payload bytes and messages per message type.
type netCounter struct {
	mu          sync.Mutex
	bytes       map[string]int64
	msgs        map[string]int64
	diagnostics *trafficDiagnostics
}

func (c *netCounter) add(w *rpcserver.WrappedMsg, kind string, dests ...nodetopo.NodeInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.bytes == nil {
		c.bytes, c.msgs = make(map[string]int64), make(map[string]int64)
	}

	c.bytes[w.GetMsgType()] += int64(len(w.GetPayload())) * int64(len(dests))
	c.msgs[w.GetMsgType()] += int64(len(dests))

	if c.diagnostics != nil {
		if kind == "" {
			kind = w.GetMsgType()
		}

		c.diagnostics.add(time.Now().Unix(), kind, int64(len(w.GetPayload())), dests)
	}
}

// logAttrs returns "sent bytes <type>"/"sent msgs <type>" pairs in a stable order.
func (c *netCounter) logAttrs() []any {
	c.mu.Lock()
	defer c.mu.Unlock()

	types := make([]string, 0, len(c.bytes))
	for t := range c.bytes {
		types = append(types, t)
	}

	sort.Strings(types)

	out := make([]any, 0, 4*len(types))
	for _, t := range types {
		out = append(out, "sent bytes "+t, c.bytes[t], "sent msgs "+t, c.msgs[t])
	}

	return out
}

// logPropagation logs the distribution of other miners' block propagation delays seen so far.
func (n *Node) logPropagation() {
	d := n.shard.propDelayMs
	if len(d) == 0 {
		return
	}

	s := append([]int64(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	q := func(p float64) int64 { return s[min(len(s)-1, int(p*float64(len(s))))] }
	slog.Info("dual-layer block propagation delay", "blocks", len(s), "p50 ms", q(0.5), "p95 ms", q(0.95),
		"p99 ms", q(0.99), "max ms", s[len(s)-1], "ghostdag k", n.engine.Stats().CurrentInferredK,
		"proposals skipped (backlog)", n.shard.skippedProposals, "owner routing active", n.routing())
}

func (n *Node) closeAll() {
	if n.outbox != nil {
		peak, waits := n.outbox.stats()
		slog.Info("dual-layer outbound queues", "peak queued bytes", peak, "producer waits", waits,
			"forward backlog peak txs", n.shard.fwdPeakTxs, "forward backlog at close", n.shard.fwdQueued)
		n.outbox.close()
	}

	slog.Info("dual-layer network bytes sent", n.out.logAttrs()...)
	if d := n.out.diagnostics; d != nil {
		d.log(n.outbox, n.cross)
	}
	n.logPropagation()

	slog.Info("dual-layer compact block relay", "compact blocks in", n.compact.compactIn,
		"txs in compact blocks", n.compact.txsIn, "txs rebuilt locally", n.compact.txsLocal,
		"txs fetched", n.compact.txsFetched, "fetch requests", n.compact.fetchReqs,
		"txs served", n.compact.fetchServed, "txs dedup skipped", n.compact.fetchDedupSkipped,
		"blocks still partial", len(n.compact.partial))

	slog.Info("dual-layer DAG node is closing",
		"dag blocks", n.engine.Stats().TotalBlocks, "ledger height", n.bc.GetCurHeader().Number,
		"executed txs", len(n.ledger.executed), "committee snapshots", n.ep.snapshots, "committee catch-ups", n.ep.catchUps,
		"state root", fmt.Sprintf("%x", n.bc.GetCurHeader().StateRoot), "pending txs", len(n.ledger.pendingTxs))

	if n.isCoordinator() {
		slog.Info("dual-layer confirmation timing", "shard", n.lp.ShardID,
			"cross authorized txs", n.cross.authorizedTxs, "cross authorization mean ms",
			meanMs(n.cross.authSumNs, n.cross.authorizedTxs), "regular root blocks", n.cross.regularBlocks,
			"credited txs", n.cross.creditedTxs, "bft destination final txs", len(n.cross.finality),
			"unacked batches", len(n.cross.unacked), "fetched batches", n.cross.fetchedBatches, "anchored txs", n.anchor.txs,
			"epoch anchor mean wait ms", meanMs(n.anchor.waitSumNs, n.anchor.txs))
	}

	if err := n.writeCrossFinality(); err != nil {
		slog.Error("write cross finality records failed", "err", err)
	}

	n.conn.Close()

	if err := n.bc.Close(); err != nil {
		slog.Error("close chain failed", "err", err)
	}

	if err := n.csw.Close(); err != nil {
		slog.Error("close block record writer failed", "err", err)
	}
}

// anchorStats measures how long executed txs wait for the committee epoch snapshot that covers
// them (coordinator only). It is recorded separately and is not part of the confirmation time.
type anchorStats struct {
	// executed since the last shard root was sent
	curTxs, curSumNs int64
	// covered by the shard root awaiting its snapshot
	sentTxs, sentSumNs int64
	// anchored totals
	txs, waitSumNs int64
}

func (a *anchorStats) committed(count int, now time.Time) {
	a.curTxs += int64(count)
	a.curSumNs += int64(count) * (now.UnixNano() / int64(time.Millisecond))
}

func (a *anchorStats) rootSent() {
	a.sentTxs, a.sentSumNs = a.sentTxs+a.curTxs, a.sentSumNs+a.curSumNs
	a.curTxs, a.curSumNs = 0, 0
}

func (a *anchorStats) decided(now time.Time) {
	nowMs := now.UnixNano() / int64(time.Millisecond)
	a.txs += a.sentTxs
	a.waitSumNs += (a.sentTxs*nowMs - a.sentSumNs) * int64(time.Millisecond)
	a.sentTxs, a.sentSumNs = 0, 0
}

func meanMs(sumNs, count int64) float64 {
	if count == 0 {
		return 0
	}

	return float64(sumNs) / float64(count) / 1e6
}

func engineDepth(e any) uint64 {
	if cd, ok := e.(confirmDepther); ok {
		return cd.ConfirmDepth()
	}

	return 0
}
