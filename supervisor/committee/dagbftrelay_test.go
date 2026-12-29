package committee

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

func TestShardedDAGBFTCommitteeStopRule(t *testing.T) {
	cfg := config.SupervisorCfg{
		SystemCfg: config.SystemCfg{
			ShardNum:      2,
			NodeNum:       4,
			ConsensusType: config.ShardedDAGBFTConsensus,
		},
		TxNumber:         3,
		TxInjectionSpeed: 3,
	}

	c := &ShardedDAGBFTCommittee{
		StaticRelayCommittee: &StaticRelayCommittee{
			sl:          stopLogic{stopThreshold: cfg.ShardNum * stopThresholdPerShard},
			unsentTxNum: 0,
			cfg:         cfg,
		},
	}

	ctx := context.Background()
	empty, err := message.WrapMsg(&message.RelayBlockInfoMsg{ShardID: 0})
	require.NoError(t, err)

	// Even after threshold consecutive empty blocks, MUST NOT stop while finalized < TxNumber!
	for range int(cfg.ShardNum*stopThresholdPerShard) + 2 {
		require.NoError(t, c.HandleMsg(ctx, empty))
		require.False(t, c.ShouldStop())
	}

	tx := *transaction.NewTransaction(account.Address{1}, account.Address{2}, big.NewInt(1), new(big.Int), 1, time.Now())

	// 1 inner + 2 relay1 (still only 1 finalized < 3).
	part1, err := message.WrapMsg(&message.RelayBlockInfoMsg{
		ShardID:       0,
		InnerShardTxs: []transaction.Transaction{tx},
		Relay1Txs:     []transaction.Transaction{tx, tx},
	})
	require.NoError(t, err)
	require.NoError(t, c.HandleMsg(ctx, part1))
	require.Equal(t, int64(1), c.finalized)
	require.False(t, c.ShouldStop())

	// 2 relay2 finish the remaining 2 txs (finalized == 3 == TxNumber).
	part2, err := message.WrapMsg(&message.RelayBlockInfoMsg{
		ShardID:   1,
		Relay2Txs: []transaction.Transaction{tx, tx},
	})
	require.NoError(t, err)
	require.NoError(t, c.HandleMsg(ctx, part2))
	require.Equal(t, int64(3), c.finalized)
	require.False(t, c.ShouldStop(), "must still wait for consecutive empty blocks after final commit")

	for i := range int(cfg.ShardNum * stopThresholdPerShard) {
		require.NoError(t, c.HandleMsg(ctx, empty))
		if i+1 < int(cfg.ShardNum*stopThresholdPerShard) {
			require.False(t, c.ShouldStop())
		}
	}

	require.True(t, c.ShouldStop())
}
