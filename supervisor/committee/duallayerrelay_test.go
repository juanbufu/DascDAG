package committee

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

func TestDualLayerRelayCommittee(t *testing.T) {
	cfg := config.SupervisorCfg{SystemCfg: config.SystemCfg{ShardNum: 2}, TxNumber: 0}
	cfg.TxSourceType = "none"

	c, err := NewDualLayerRelayCommittee(nil, nil, cfg)
	require.NoError(t, err)

	t.Run("metric reports are consumed without affecting the stop rule", func(t *testing.T) {
		w, err := message.WrapMsg(&message.DAGMetricReportMsg{ShardID: 1})
		require.NoError(t, err)
		require.NoError(t, c.HandleMsg(context.Background(), w))
		require.Zero(t, c.sl.stopCnt)
	})

	t.Run("empty relay batches drive the PBFT-identical stop rule", func(t *testing.T) {
		w, err := message.WrapMsg(&message.RelayBlockInfoMsg{ShardID: 0})
		require.NoError(t, err)

		for range 2 * stopThresholdPerShard {
			require.False(t, c.ShouldStop())
			require.NoError(t, c.HandleMsg(context.Background(), w))
		}

		require.True(t, c.ShouldStop())
	})
}
