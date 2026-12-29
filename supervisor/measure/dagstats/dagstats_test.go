package dagstats

import (
	"encoding/csv"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

func tx(t *testing.T, i int, create time.Time) transaction.Transaction {
	t.Helper()

	return *transaction.NewTransaction(account.Address{byte(i)}, account.Address{byte(i), 1}, big.NewInt(1),
		big.NewInt(0), uint64(i), create)
}

func readCSV(t *testing.T, path string) [][]string {
	t.Helper()

	f, err := os.Open(path)
	require.NoError(t, err)

	defer func() { require.NoError(t, f.Close()) }()

	rows, err := csv.NewReader(f).ReadAll()
	require.NoError(t, err)

	return rows
}

func TestPercentile(t *testing.T) {
	t.Run("nearest rank", func(t *testing.T) {
		xs := make([]time.Duration, 0, 100)
		for i := 100; i >= 1; i-- {
			xs = append(xs, time.Duration(i)*time.Millisecond)
		}

		require.Equal(t, 50*time.Millisecond, Percentile(xs, 50))
		require.Equal(t, 95*time.Millisecond, Percentile(xs, 95))
		require.Equal(t, 99*time.Millisecond, Percentile(xs, 99))
		require.Equal(t, 100*time.Millisecond, Percentile(xs, 100))
		require.Equal(t, 100*time.Millisecond, xs[0], "input is not reordered")
	})

	t.Run("empty", func(t *testing.T) {
		require.Zero(t, Percentile(nil, 99))
	})
}

func TestDAGStats(t *testing.T) {
	dir := t.TempDir()
	d, err := NewDAGStats(dir)
	require.NoError(t, err)

	base := time.Now()
	inner := []transaction.Transaction{tx(t, 1, base), tx(t, 2, base)}

	orig := tx(t, 3, base)
	h, err := orig.Hash()
	require.NoError(t, err)

	r1, r2 := orig, orig
	r1.RelayStage, r1.ROriginalHash = transaction.Relay1Tx, h
	r2.RelayStage, r2.ROriginalHash = transaction.Relay2Tx, h

	msgs := []any{
		&message.RelayBlockInfoMsg{
			InnerShardTxs: inner, Relay1Txs: []transaction.Transaction{r1}, ShardID: 0,
			BlockProposeTime: base, BlockCommitTime: base.Add(time.Second),
		},
		&message.RelayBlockInfoMsg{ShardID: 1, BlockProposeTime: base, BlockCommitTime: base.Add(time.Second)},
		&message.RelayBlockInfoMsg{
			Relay2Txs: []transaction.Transaction{r2}, ShardID: 1,
			BlockProposeTime: base.Add(time.Second), BlockCommitTime: base.Add(3 * time.Second),
		},
		&message.DAGMetricReportMsg{
			ShardID: 0, Epoch: 0, EngineMode: "dagknight", TotalDAGBlocks: 10, BlueBlocks: 8, RedBlocks: 2,
			UniqueTxs: 3, DuplicateTxs: 1, QuotaMode: "strict_lt_half", CommitteeSize: 5, MaxShardSeatRatio: 0.4,
			CommitteeSnapshots: 1, ReportTime: base,
		},
		&message.DAGMetricReportMsg{
			ShardID: 0, Epoch: 1, EngineMode: "dagknight", TotalDAGBlocks: 20, BlueBlocks: 15, RedBlocks: 5,
			UniqueTxs: 3, DuplicateTxs: 1, QuotaMode: "strict_lt_half", CommitteeSize: 5, MaxShardSeatRatio: 0.4,
			CommitteeSnapshots: 2, InferredKMax: 3, ReportTime: base.Add(time.Second),
			CurrentInferredK: 2, EpochInferredKMax: 2, ConfirmDepth: 4, EpochConfirmDepthMax: 4, LedgerTxBlocks: 7,
		},
		// A later epoch-1 report after the spike: current values recovered, epoch maxima kept.
		&message.DAGMetricReportMsg{
			ShardID: 0, Epoch: 1, EngineMode: "dagknight", TotalDAGBlocks: 22, BlueBlocks: 17, RedBlocks: 5,
			UniqueTxs: 3, DuplicateTxs: 1, QuotaMode: "strict_lt_half", CommitteeSize: 5, MaxShardSeatRatio: 0.4,
			CommitteeSnapshots: 2, InferredKMax: 3, ReportTime: base.Add(2 * time.Second),
			ConfirmDepth: 3, EpochConfirmDepthMax: 3, LedgerTxBlocks: 8,
		},
		&message.DAGMetricReportMsg{
			ShardID: 1, Epoch: 1, EngineMode: "dagknight", TotalDAGBlocks: 30, BlueBlocks: 25, RedBlocks: 5,
			UniqueTxs: 1, QuotaMode: "strict_lt_half", CommitteeSize: 5, MaxShardSeatRatio: 0.4,
			CommitteeSnapshots: 2, ReportTime: base.Add(time.Second),
		},
		&message.StopConsensusMsg{}, // ignored
	}

	for _, m := range msgs {
		w, err := message.WrapMsg(m)
		require.NoError(t, err)
		require.NoError(t, d.UpdateMeasureRecord(w))
	}

	require.NoError(t, d.OutputResultAndClose())

	t.Run("relay stats outputs are kept", func(t *testing.T) {
		rows := readCSV(t, filepath.Join(dir, "relay_stats_brief_info.csv"))
		require.Len(t, rows, 2)
		require.Equal(t, "3.00", rows[1][1])
	})

	t.Run("summary", func(t *testing.T) {
		rows := readCSV(t, filepath.Join(dir, summaryStatsPath))
		require.Len(t, rows, 2)

		got := map[string]string{}
		for i, k := range rows[0] {
			got[k] = rows[1][i]
		}

		require.Equal(t, "3.00", got["Committed tx #"])
		require.Equal(t, "1.00", got["Cross-shard tx #"])
		require.Equal(t, "1.00", got["Avg. TPS (txs per second)"])
		require.Equal(t, "1.00", got["Avg. TPS relaystats window (txs per second)"])
		require.Equal(t, "0.3333", got["CTX ratio"])
		require.Equal(t, "1000.00", got["P50 TCL (ms)"])
		require.Equal(t, "3000.00", got["P99 TCL (ms)"])
		require.Equal(t, "1666.67", got["Mean TCL (ms)"])
		require.Equal(t, "3000.00", got["Cross P50 TCL (ms)"])
		require.Equal(t, "52", got["DAG blocks"], "latest report per shard is summed")
		require.Equal(t, "0.2000", got["Redundant ratio"])
		require.Equal(t, "3", got["Inferred k max"])
		require.Equal(t, "2", got["Committee snapshots"])
		require.Equal(t, "strict_lt_half", got["Quota mode"])
		require.Equal(t, "2", got["Shards reporting"])
	})

	t.Run("per-epoch rows", func(t *testing.T) {
		rows := readCSV(t, filepath.Join(dir, epochStatsPath))
		require.Len(t, rows, 4)
		require.Equal(t, []string{"0", "0"}, rows[1][:2])
		require.Equal(t, []string{"0", "1"}, rows[2][:2])
		require.Equal(t, []string{"1", "1"}, rows[3][:2])

		col := map[string]int{}
		for i, h := range rows[0] {
			col[h] = i
		}

		require.Equal(t, "2", rows[2][col["Epoch inferred k max"]], "epoch maxima survive the later report")
		require.Equal(t, "4", rows[2][col["Epoch confirm depth max"]])
		require.Equal(t, "3", rows[2][col["Confirm depth"]], "current depth is the latest report")
		require.Equal(t, "8", rows[2][col["Ledger tx blocks"]])
	})

	t.Run("time series rows", func(t *testing.T) {
		rows := readCSV(t, filepath.Join(dir, timeseriesStatsPath))
		require.Len(t, rows, 5, "header + every metric report")
		require.Equal(t, timeseriesHeader, rows[0])
		require.Equal(t, "0", rows[1][1], "sorted by report time")
	})
}
