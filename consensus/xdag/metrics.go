package xdag

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

// nodeStats are cumulative shard-layer counters of this node.
type nodeStats struct {
	// powBlocks, poaBlocks and hashAttempts count the blocks sealed by this node.
	powBlocks, poaBlocks int64
	hashAttempts         uint64
	// shardPowBlocks, shardPoaBlocks and shardPowHashes count every block inserted in the local DAG.
	shardPowBlocks, shardPoaBlocks int64
	shardPowHashes                 uint64
	orphanBlocks                   int64
	rejectedBlocks                 int64
	inferredKSum                   uint64
	inferredKCnt                   int64

	// Per committee epoch maxima of the virtual k and of the confirmation depth (sampled every step).
	sampleEpoch       uint64
	epochKMax         uint64
	epochDepthMax     uint64
	lastK, lastDepth  uint64
	adaptationSamples int64
}

// virtualKer is implemented by both ordering engines (ghostdag.Core).
type virtualKer interface {
	VirtualK() uint64
}

// sampleAdaptation records the current virtual k and confirmation depth into the per-epoch maxima
// and logs every change of the adaptive depth (coordinator only).
func (n *Node) sampleAdaptation() {
	if !n.isCoordinator() {
		return
	}

	var k, depth uint64
	if vk, ok := n.engine.(virtualKer); ok {
		k = vk.VirtualK()
	}

	if cd, ok := n.engine.(confirmDepther); ok {
		depth = cd.ConfirmDepth()
	}

	s := &n.stats
	if s.sampleEpoch != n.ep.cur.epoch {
		s.sampleEpoch, s.epochKMax, s.epochDepthMax = n.ep.cur.epoch, 0, 0
	}

	s.epochKMax = max(s.epochKMax, k)
	s.epochDepthMax = max(s.epochDepthMax, depth)

	if s.adaptationSamples > 0 && depth != s.lastDepth {
		slog.Info("adaptive confirmation depth changed", "shard", n.lp.ShardID, "epoch", n.ep.cur.epoch,
			"inferred k", k, "depth from", s.lastDepth, "depth to", depth)
	}

	s.lastK, s.lastDepth = k, depth
	s.adaptationSamples++
}

// metricReport assembles the cumulative telemetry of this node.
func (n *Node) metricReport(now time.Time) *message.DAGMetricReportMsg {
	st := n.engine.Stats()
	inst := n.ep.cur

	var depth uint64
	if cd, ok := n.engine.(confirmDepther); ok {
		depth = cd.ConfirmDepth()
	}

	kMean := 0.0
	if n.stats.inferredKCnt > 0 {
		kMean = float64(n.stats.inferredKSum) / float64(n.stats.inferredKCnt)
	}

	finality := int64(0)
	if n.ep.snapshots > 0 {
		finality = n.ep.finalitySumNs / n.ep.snapshots
	}

	return &message.DAGMetricReportMsg{
		ShardID:    n.lp.ShardID,
		Epoch:      int64(inst.epoch),
		EngineMode: n.cfg.DAG.EngineMode,

		TotalDAGBlocks: int64(st.TotalBlocks),
		BlueBlocks:     int64(st.BlueBlocks),
		RedBlocks:      int64(st.RedBlocks),
		OrphanBlocks:   n.stats.orphanBlocks,
		InferredKMean:  kMean,
		InferredKMax:   max(n.ledger.kMaxConfirmed, st.CurrentInferredK),
		ConfirmDepth:   depth,

		CurrentInferredK:     st.CurrentInferredK,
		EpochInferredKMax:    max(n.stats.epochKMax, st.CurrentInferredK),
		EpochConfirmDepthMax: max(n.stats.epochDepthMax, depth),
		LedgerTxBlocks:       n.ledger.txLedgerBlocks,

		UniqueTxs:    int64(n.filter.UniqueTxCount),
		DuplicateTxs: int64(n.filter.DuplicateTxCount),

		PowModeBlocks:  n.stats.shardPowBlocks,
		PoaModeBlocks:  n.stats.shardPoaBlocks,
		TotalPowHashes: n.stats.shardPowHashes,

		ElectionDurationNs: inst.electionNs,
		QuotaMode:          string(inst.quota.Mode),
		CommitteeSize:      int64(inst.quota.Total),
		MaxShardSeatRatio:  maxShardSeatRatio(inst.quota),

		CommitteeSnapshots:  n.ep.snapshots,
		CommitteeViews:      n.ep.viewChanges,
		CommitteeFinalityNs: finality,
		RevokedOrgCount:     int64(len(n.ids.ca.CRL().RevokedOrgs)),

		ReportTime: now,
	}
}

// sendMetricReport sends the coordinator's telemetry to the supervisor.
func (n *Node) sendMetricReport(ctx context.Context, now time.Time) error {
	n.lastMetricSent = now

	spv, err := n.resolver.GetSupervisor()
	if err != nil {
		return fmt.Errorf("GetSupervisor failed: %w", err)
	}

	w, err := message.WrapMsg(n.metricReport(now))
	if err != nil {
		return fmt.Errorf("wrap metric report: %w", err)
	}

	n.out.add(w, "", spv)

	if n.outbox != nil {
		n.outbox.send(spv, w)
	} else {
		go n.conn.SendMsg2Dest(ctx, spv, w)
	}

	return nil
}
