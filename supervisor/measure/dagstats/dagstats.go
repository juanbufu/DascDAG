// Package dagstats measures the dual-layer DAG consensus. It wraps relaystats so that TPS, CTX
// ratio and mean TCL are computed exactly as for the PBFT relay baselines, and adds latency
// percentiles plus shard-layer and committee-layer telemetry.
package dagstats

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/csvwrite"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/measure/relaystats"
)

const (
	epochStatsPath      = "dag_stats_epoch.csv"
	summaryStatsPath    = "dag_stats_summary.csv"
	timeseriesStatsPath = "dag_stats_timeseries.csv"
)

const (
	colDAGBlocks    = "DAG blocks"
	colConfirmDepth = "Confirm depth"
	colRedBlocks    = "Red blocks"
)

// timeseriesHeader lists every coordinator metric report (about one per second per shard).
var timeseriesHeader = []string{
	"ShardID", "CommitteeEpoch", "ReportTime", colDAGBlocks, colRedBlocks,
	"Current inferred k", "Epoch inferred k max", colConfirmDepth, "Epoch confirm depth max", "Ledger tx blocks",
}

var epochHeader = []string{
	"ShardID", "CommitteeEpoch", "EngineMode", "ReportTime",
	"DAG blocks", "Blue blocks", "Red blocks", "Orphan blocks",
	"Inferred k mean", "Inferred k max", "Confirm depth",
	"Unique txs", "Duplicate txs",
	"PoW blocks", "PoA blocks", "PoW hashes",
	"Election latency (ms)", "Quota mode", "Committee size", "Max shard seat ratio",
	"Committee snapshots", "Committee view changes", "Committee finality latency (ms)", "Revoked org count",
	"Epoch inferred k max", "Epoch confirm depth max", "Ledger tx blocks",
}

var summaryHeader = []string{
	"Committed tx #", "Inner-shard tx #", "Cross-shard tx #",
	"Avg. TPS (txs per second)", "Avg. TPS relaystats window (txs per second)", "CTX ratio",
	"Mean TCL (ms)", "P50 TCL (ms)", "P95 TCL (ms)", "P99 TCL (ms)",
	"Inner P50 TCL (ms)", "Inner P95 TCL (ms)", "Inner P99 TCL (ms)",
	"Cross P50 TCL (ms)", "Cross P95 TCL (ms)", "Cross P99 TCL (ms)",
	"Mean TCL (ns)", "P50 TCL (ns)", "P95 TCL (ns)", "P99 TCL (ns)",
	"Engine mode", "DAG blocks", "Blue blocks", "Red blocks", "Orphan blocks",
	"Inferred k mean", "Inferred k max", "Confirm depth",
	"Unique txs", "Duplicate txs", "Redundant ratio",
	"PoW blocks", "PoA blocks", "PoW hashes",
	"Election latency (ms)", "Quota mode", "Committee size", "Max shard seat ratio",
	"Committee snapshots", "Committee view changes", "Committee finality latency (ms)", "Revoked org count",
	"Shards reporting",
}

type crossHalf struct {
	create       time.Time
	r1Commit     time.Time
	r2Commit     time.Time
	hasR1, hasR2 bool
}

type epochKey struct {
	shard, epoch int64
}

// DAGStats implements measure.Measure for the dual-layer consensus types.
type DAGStats struct {
	rs *relaystats.RelayStats

	innerLat, crossLat []time.Duration
	pendingCross       map[string]*crossHalf
	innerNum, ctxNum   int
	r1Num, r2Num       int
	firstPropose       time.Time
	lastCommit         time.Time
	// allFirstPropose / allLastCommit include empty batches, i.e. the relaystats epoch window.
	allFirstPropose, allLastCommit time.Time

	latest   map[int64]*message.DAGMetricReportMsg
	perEpoch map[epochKey]*message.DAGMetricReportMsg
	// epochMax keeps the maxima of the per-epoch adaptation fields over all reports of an epoch.
	epochMax map[epochKey][2]uint64
	series   []*message.DAGMetricReportMsg

	outputDir string
}

// NewDAGStats creates the DAG measure writing into outputDir.
func NewDAGStats(outputDir string) (*DAGStats, error) {
	rs, err := relaystats.NewRelayStats(outputDir)
	if err != nil {
		return nil, fmt.Errorf("new relay stats: %w", err)
	}

	return &DAGStats{
		rs:           rs,
		pendingCross: make(map[string]*crossHalf),
		latest:       make(map[int64]*message.DAGMetricReportMsg),
		perEpoch:     make(map[epochKey]*message.DAGMetricReportMsg),
		epochMax:     make(map[epochKey][2]uint64),
		outputDir:    outputDir,
	}, nil
}

// UpdateMeasureRecord handles RelayBlockInfo (delegated to relaystats and tracked per tx for
// percentiles) and DAGMetricReport messages; other message types are ignored.
func (d *DAGStats) UpdateMeasureRecord(msg *rpcserver.WrappedMsg) error {
	switch msg.GetMsgType() {
	case message.RelayBlockInfoMessageType:
		if err := d.rs.UpdateMeasureRecord(msg); err != nil {
			return fmt.Errorf("relay stats: %w", err)
		}

		var b message.RelayBlockInfoMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&b); err != nil {
			return fmt.Errorf("decode relayBlockInfoMsg: %w", err)
		}

		d.recordBlockInfo(&b)
	case message.DAGMetricReportMessageType:
		var r message.DAGMetricReportMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&r); err != nil {
			return fmt.Errorf("decode dagMetricReportMsg: %w", err)
		}

		d.recordMetric(&r)
	default:
	}

	return nil
}

func (d *DAGStats) recordBlockInfo(b *message.RelayBlockInfoMsg) {
	if d.allFirstPropose.IsZero() || b.BlockProposeTime.Before(d.allFirstPropose) {
		d.allFirstPropose = b.BlockProposeTime
	}

	if b.BlockCommitTime.After(d.allLastCommit) {
		d.allLastCommit = b.BlockCommitTime
	}

	n := len(b.InnerShardTxs) + len(b.Relay1Txs) + len(b.Relay2Txs)
	if n == 0 {
		return
	}

	if d.firstPropose.IsZero() || b.BlockProposeTime.Before(d.firstPropose) {
		d.firstPropose = b.BlockProposeTime
	}

	if b.BlockCommitTime.After(d.lastCommit) {
		d.lastCommit = b.BlockCommitTime
	}

	for _, tx := range b.InnerShardTxs {
		d.innerLat = append(d.innerLat, b.BlockCommitTime.Sub(tx.CreateTime))
		d.innerNum++
	}

	for _, tx := range b.Relay1Txs {
		d.r1Num++
		c := d.cross(string(tx.ROriginalHash), tx.CreateTime)
		c.r1Commit, c.hasR1 = b.BlockCommitTime, true
		d.completeCross(string(tx.ROriginalHash), c)
	}

	for _, tx := range b.Relay2Txs {
		d.r2Num++
		c := d.cross(string(tx.ROriginalHash), tx.CreateTime)
		c.r2Commit, c.hasR2 = b.BlockCommitTime, true
		d.completeCross(string(tx.ROriginalHash), c)
	}
}

func (d *DAGStats) cross(key string, create time.Time) *crossHalf {
	c, ok := d.pendingCross[key]
	if !ok {
		c = &crossHalf{create: create}
		d.pendingCross[key] = c
	}

	return c
}

func (d *DAGStats) completeCross(key string, c *crossHalf) {
	if !c.hasR1 || !c.hasR2 {
		return
	}

	d.crossLat = append(d.crossLat, c.r2Commit.Sub(c.create))
	d.ctxNum++
	delete(d.pendingCross, key)
}

func (d *DAGStats) recordMetric(r *message.DAGMetricReportMsg) {
	if prev, ok := d.latest[r.ShardID]; !ok || !r.ReportTime.Before(prev.ReportTime) {
		d.latest[r.ShardID] = r
	}

	k := epochKey{shard: r.ShardID, epoch: r.Epoch}
	d.perEpoch[k] = r
	m := d.epochMax[k]
	d.epochMax[k] = [2]uint64{max(m[0], r.EpochInferredKMax), max(m[1], r.EpochConfirmDepthMax)}
	d.series = append(d.series, r)
}

// Percentile returns the nearest-rank p-th percentile (p in (0, 100]) of xs; 0 when empty.
func Percentile(xs []time.Duration, p float64) time.Duration {
	if len(xs) == 0 {
		return 0
	}

	s := slices.Clone(xs)
	slices.Sort(s)

	rank := int(math.Ceil(p / 100 * float64(len(s))))
	rank = min(max(rank, 1), len(s))

	return s[rank-1]
}

func mean(xs []time.Duration) time.Duration {
	if len(xs) == 0 {
		return 0
	}

	var sum time.Duration
	for _, x := range xs {
		sum += x
	}

	return sum / time.Duration(len(xs))
}

func ms(d time.Duration) string { return fmt.Sprintf("%.2f", float64(d)/float64(time.Millisecond)) }

// OutputResultAndClose writes relaystats outputs plus dag_stats_epoch.csv and dag_stats_summary.csv.
func (d *DAGStats) OutputResultAndClose() error {
	if err := d.rs.OutputResultAndClose(); err != nil {
		return fmt.Errorf("relay stats output: %w", err)
	}

	if err := d.writeEpochCSV(); err != nil {
		return err
	}

	if err := csvwrite.WriteAllToCSV(
		filepath.Join(d.outputDir, summaryStatsPath), summaryHeader, [][]string{d.summaryRow()},
	); err != nil {
		return fmt.Errorf("write dag summary: %w", err)
	}

	slog.Info("dag stats has output all results", "dir", d.outputDir)

	return nil
}

func (d *DAGStats) writeEpochCSV() error {
	keys := slices.Collect(maps.Keys(d.perEpoch))
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].epoch != keys[j].epoch {
			return keys[i].epoch < keys[j].epoch
		}

		return keys[i].shard < keys[j].shard
	})

	rows := make([][]string, 0, len(keys))

	for _, k := range keys {
		r := d.perEpoch[k]
		rows = append(rows, []string{
			fmt.Sprintf(
				"%d",
				r.ShardID,
			),
			fmt.Sprintf("%d", r.Epoch),
			r.EngineMode,
			r.ReportTime.Format(time.RFC3339Nano),
			fmt.Sprintf("%d", r.TotalDAGBlocks),
			fmt.Sprintf("%d", r.BlueBlocks),
			fmt.Sprintf("%d", r.RedBlocks),
			fmt.Sprintf("%d", r.OrphanBlocks),
			fmt.Sprintf("%.4f", r.InferredKMean),
			fmt.Sprintf("%d", r.InferredKMax),
			fmt.Sprintf("%d", r.ConfirmDepth),
			fmt.Sprintf("%d", r.UniqueTxs),
			fmt.Sprintf("%d", r.DuplicateTxs),
			fmt.Sprintf("%d", r.PowModeBlocks),
			fmt.Sprintf("%d", r.PoaModeBlocks),
			fmt.Sprintf("%d", r.TotalPowHashes),
			ms(time.Duration(r.ElectionDurationNs)),
			r.QuotaMode,
			fmt.Sprintf("%d", r.CommitteeSize),
			fmt.Sprintf("%.4f", r.MaxShardSeatRatio),
			fmt.Sprintf("%d", r.CommitteeSnapshots),
			fmt.Sprintf("%d", r.CommitteeViews),
			ms(time.Duration(r.CommitteeFinalityNs)),
			fmt.Sprintf("%d", r.RevokedOrgCount),
			fmt.Sprintf("%d", d.epochMax[k][0]),
			fmt.Sprintf("%d", d.epochMax[k][1]),
			fmt.Sprintf("%d", r.LedgerTxBlocks),
		})
	}

	if err := csvwrite.WriteAllToCSV(filepath.Join(d.outputDir, epochStatsPath), epochHeader, rows); err != nil {
		return fmt.Errorf("write dag epoch stats: %w", err)
	}

	return d.writeTimeseriesCSV()
}

func (d *DAGStats) writeTimeseriesCSV() error {
	series := slices.Clone(d.series)
	sort.SliceStable(series, func(i, j int) bool { return series[i].ReportTime.Before(series[j].ReportTime) })

	rows := make([][]string, 0, len(series))
	for _, r := range series {
		rows = append(rows, []string{
			fmt.Sprintf("%d", r.ShardID),
			fmt.Sprintf("%d", r.Epoch),
			r.ReportTime.Format(time.RFC3339Nano),
			fmt.Sprintf("%d", r.TotalDAGBlocks),
			fmt.Sprintf("%d", r.RedBlocks),
			fmt.Sprintf("%d", r.CurrentInferredK),
			fmt.Sprintf("%d", r.EpochInferredKMax),
			fmt.Sprintf("%d", r.ConfirmDepth),
			fmt.Sprintf("%d", r.EpochConfirmDepthMax),
			fmt.Sprintf("%d", r.LedgerTxBlocks),
		})
	}

	path := filepath.Join(d.outputDir, timeseriesStatsPath)
	if err := csvwrite.WriteAllToCSV(path, timeseriesHeader, rows); err != nil {
		return fmt.Errorf("write dag timeseries stats: %w", err)
	}

	return nil
}

// aggregate sums the latest cumulative report of every shard.
type aggregate struct {
	engines                                      []string
	quotaModes                                   []string
	blocks, blue, red, orphan, unique, dup       int64
	pow, poa                                     int64
	hashes                                       uint64
	kMeanSum                                     float64
	kMax, depth                                  uint64
	electionNs, finalityNs                       int64
	committeeSize, snapshots, views, revokedOrgs int64
	seatRatio                                    float64
	shards                                       int
}

func (d *DAGStats) aggregateLatest() aggregate {
	var a aggregate

	for _, r := range d.latest {
		a.shards++
		if !slices.Contains(a.engines, r.EngineMode) {
			a.engines = append(a.engines, r.EngineMode)
		}

		if !slices.Contains(a.quotaModes, r.QuotaMode) {
			a.quotaModes = append(a.quotaModes, r.QuotaMode)
		}

		a.blocks += r.TotalDAGBlocks
		a.blue += r.BlueBlocks
		a.red += r.RedBlocks
		a.orphan += r.OrphanBlocks
		a.unique += r.UniqueTxs
		a.dup += r.DuplicateTxs
		a.pow += r.PowModeBlocks
		a.poa += r.PoaModeBlocks
		a.hashes += r.TotalPowHashes
		a.kMeanSum += r.InferredKMean
		a.kMax = max(a.kMax, r.InferredKMax)
		a.depth = max(a.depth, r.ConfirmDepth)
		a.electionNs = max(a.electionNs, r.ElectionDurationNs)
		a.finalityNs = max(a.finalityNs, r.CommitteeFinalityNs)
		a.committeeSize = max(a.committeeSize, r.CommitteeSize)
		a.seatRatio = max(a.seatRatio, r.MaxShardSeatRatio)
		a.snapshots = max(a.snapshots, r.CommitteeSnapshots)
		a.views = max(a.views, r.CommitteeViews)
		a.revokedOrgs = max(a.revokedOrgs, r.RevokedOrgCount)
	}

	sort.Strings(a.engines)
	sort.Strings(a.quotaModes)

	return a
}

func (d *DAGStats) summaryRow() []string {
	all := append(slices.Clone(d.innerLat), d.crossLat...)
	total := float64(d.innerNum) + float64(d.r1Num+d.r2Num)/2
	tps, tpsAll, ctxRatio := 0.0, 0.0, 0.0

	// tps uses the window of tx-carrying batches; tpsAll uses the relaystats window (all batches).
	if dur := d.lastCommit.Sub(d.firstPropose).Seconds(); dur > 0 {
		tps = total / dur
	}

	if dur := d.allLastCommit.Sub(d.allFirstPropose).Seconds(); dur > 0 {
		tpsAll = total / dur
	}

	if total > 0 {
		ctxRatio = float64(d.r1Num+d.r2Num) / 2 / total
	}

	a := d.aggregateLatest()

	kMean, redundant := 0.0, 0.0
	if a.shards > 0 {
		kMean = a.kMeanSum / float64(a.shards)
	}

	if a.unique+a.dup > 0 {
		redundant = float64(a.dup) / float64(a.unique+a.dup)
	}

	return []string{
		fmt.Sprintf("%.2f", total), fmt.Sprintf("%d", d.innerNum), fmt.Sprintf("%.2f", float64(d.r1Num+d.r2Num)/2),
		fmt.Sprintf("%.2f", tps), fmt.Sprintf("%.2f", tpsAll), fmt.Sprintf("%.4f", ctxRatio),
		ms(mean(all)), ms(Percentile(all, 50)), ms(Percentile(all, 95)), ms(Percentile(all, 99)),
		ms(Percentile(d.innerLat, 50)), ms(Percentile(d.innerLat, 95)), ms(Percentile(d.innerLat, 99)),
		ms(Percentile(d.crossLat, 50)), ms(Percentile(d.crossLat, 95)), ms(Percentile(d.crossLat, 99)),
		fmt.Sprintf("%d", mean(all).Nanoseconds()), fmt.Sprintf("%d", Percentile(all, 50).Nanoseconds()),
		fmt.Sprintf("%d", Percentile(all, 95).Nanoseconds()), fmt.Sprintf("%d", Percentile(all, 99).Nanoseconds()),
		strings.Join(a.engines, "|"), fmt.Sprintf("%d", a.blocks), fmt.Sprintf("%d", a.blue), fmt.Sprintf("%d", a.red),
		fmt.Sprintf("%d", a.orphan),
		fmt.Sprintf("%.4f", kMean), fmt.Sprintf("%d", a.kMax), fmt.Sprintf("%d", a.depth),
		fmt.Sprintf("%d", a.unique), fmt.Sprintf("%d", a.dup), fmt.Sprintf("%.4f", redundant),
		fmt.Sprintf("%d", a.pow), fmt.Sprintf("%d", a.poa), fmt.Sprintf("%d", a.hashes),
		ms(time.Duration(a.electionNs)), strings.Join(a.quotaModes, "|"), fmt.Sprintf("%d", a.committeeSize),
		fmt.Sprintf("%.4f", a.seatRatio),
		fmt.Sprintf("%d", a.snapshots), fmt.Sprintf("%d", a.views), ms(time.Duration(a.finalityNs)),
		fmt.Sprintf("%d", a.revokedOrgs),
		fmt.Sprintf("%d", a.shards),
	}
}
