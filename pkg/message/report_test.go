package message

import (
	"bytes"
	"encoding/gob"
	"math/big"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
)

func reportTxs(n int, stage uint) []transaction.Transaction {
	out := make([]transaction.Transaction, n)
	for i := range out {
		var s, r, b account.Address
		s[0], r[0], b[0] = byte(i), byte(i+1), 0xbb
		tx := transaction.NewTransaction(s, r, big.NewInt(int64(1000+i)), big.NewInt(0), uint64(i), time.Unix(1_700_000_000, int64(i)))
		tx.RelayStage, tx.ROriginalHash = transaction.Relay1Tx, bytes.Repeat([]byte{byte(i)}, 32)
		tx.BrokerStage, tx.Broker, tx.BOriginalHash = stage, b, bytes.Repeat([]byte{byte(i + 7)}, 32)
		out[i] = *tx
	}

	return out
}

func TestLocalReportsReplay(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, InitReportRecorder(filepath.Join(dir, "reports"), 3, 0, false))
	t.Cleanup(func() { CloseReportRecorder(); recorder = nil })

	arrivals, err := NewArrivalLog(filepath.Join(dir, "results"))
	require.NoError(t, err)

	relay := &RelayBlockInfoMsg{InnerShardTxs: reportTxs(300, 0), Relay1Txs: reportTxs(200, 0), Relay2Txs: reportTxs(100, 0), ShardID: 3, Epoch: 2,
		BlockProposeTime: time.Unix(1_700_000_001, 0), BlockCommitTime: time.Unix(1_700_000_002, 0)}
	broker := &BrokerBlockInfoMsg{InnerShardTxs: reportTxs(50, 0), Broker1Txs: reportTxs(40, 1), Broker2Txs: reportTxs(30, 2), ShardID: 3, Epoch: 2}
	metric, err := WrapMsg(&DAGMetricReportMsg{ShardID: 3})
	require.NoError(t, err)

	var fullPayloads [][]byte

	for _, m := range []any{relay, broker} {
		lean, err := WrapBlockReport(m)
		require.NoError(t, err)

		full, err := WrapMsg(m) // m now carries its report key
		require.NoError(t, err)
		require.Less(t, len(lean.GetPayload())*10, len(full.GetPayload())*6, "the lean copy is smaller")

		key, isLean, err := IsLeanReport(lean)
		require.NoError(t, err)
		require.True(t, isLean)
		require.Equal(t, int64(3), key.ReportShard)

		require.NoError(t, arrivals.Record(lean))
		require.NoError(t, arrivals.Record(metric))
		fullPayloads = append(fullPayloads, full.GetPayload(), metric.GetPayload())

		// The committee fields survive in the lean copy.
		switch m.(type) {
		case *RelayBlockInfoMsg:
			var l RelayBlockInfoMsg
			require.NoError(t, gob.NewDecoder(bytes.NewReader(lean.GetPayload())).Decode(&l))
			inner, r1, r2 := l.Counts()
			require.Equal(t, []int{300, 200, 100}, []int{inner, r1, r2})
			require.Empty(t, l.InnerShardTxs)
			require.Less(t, len(lean.GetPayload()), 1024, "a lean relay report is a few hundred bytes")
			require.Equal(t, relay.Epoch, l.Epoch)
		case *BrokerBlockInfoMsg:
			var l BrokerBlockInfoMsg
			require.NoError(t, gob.NewDecoder(bytes.NewReader(lean.GetPayload())).Decode(&l))
			require.Len(t, l.Broker1Txs, 40)

			for i, tx := range l.Broker2Txs {
				o := broker.Broker2Txs[i]
				require.Equal(t, o.Sender, tx.Sender)
				require.Equal(t, o.Recipient, tx.Recipient)
				require.Equal(t, o.Broker, tx.Broker)
				require.Equal(t, o.BrokerStage, tx.BrokerStage)
				require.Equal(t, o.BOriginalHash, tx.BOriginalHash)
			}
		}
	}

	require.NoError(t, arrivals.Close())
	CloseReportRecorder()

	files, err := filepath.Glob(filepath.Join(dir, "reports", "report_s*_n*.gob"))
	require.NoError(t, err)

	got, err := ReplayMessages(filepath.Join(dir, "results", ArrivalFileName), files)
	require.NoError(t, err)
	require.Len(t, got, 4)

	types := []string{RelayBlockInfoMessageType, DAGMetricReportMessageType, BrokerBlockInfoMessageType, DAGMetricReportMessageType}
	for i, w := range got {
		require.Equal(t, types[i], w.GetMsgType(), "arrival order kept")
		require.Equal(t, fullPayloads[i], w.GetPayload(), "full report %d restored", i)
	}

	_, err = ReplayMessages(filepath.Join(dir, "results", ArrivalFileName), nil)
	require.Error(t, err, "a missing node report file is an error, not silently dropped data")

	_ = rpcserver.WrappedMsg{}
}
