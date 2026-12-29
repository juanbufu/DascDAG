package insideop

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

func TestFTLPhaseBoundaries(t *testing.T) {
	c := &ShardCutterOp{
		DynamicShardOp: &DynamicShardOp{cfg: config.ConsensusNodeCfg{
			BlockchainCfg: config.BlockchainCfg{SystemCfg: config.SystemCfg{ShardNum: 2}},
		}},
		mail: make(map[uint8]map[int64]message.FTLMigrationMsg),
	}
	batch := message.FTLMigrationMsg{SrcShard: 1, Epoch: 1, Phase: block.FTLLockBlockType}
	require.NoError(t, c.receivePhase(batch), "peer may lock before the local announcement arrives")
	require.NoError(t, c.receivePhase(batch), "retry contributes one source batch")
	require.Len(t, c.mail[batch.Phase], 1)
	bad := batch
	bad.Epoch = 2
	require.Error(t, c.receivePhase(bad))
	bad = batch
	bad.SrcShard = 2
	require.Error(t, c.receivePhase(bad))
	bad = batch
	bad.Phase = block.FTLSettleBlockType
	require.Error(t, c.receivePhase(bad))
	clear(c.mail)
	c.epoch = 1
	require.NoError(t, c.receivePhase(batch), "stale retry cannot reapply settlement")
	require.Empty(t, c.mail)

	payer, other := account.Address{1}, account.Address{2}
	c.targets = map[account.Address]uint64{payer: 1}
	require.True(t, c.payerLocked(transaction.Transaction{Sender: payer, Recipient: other}))
	require.False(t, c.payerLocked(transaction.Transaction{Sender: other, Recipient: payer}))
	require.False(t, c.payerLocked(transaction.Transaction{Sender: payer, Recipient: other,
		RelayTxOpt: transaction.RelayTxOpt{RelayStage: transaction.Relay2Tx}}))
	require.Error(t, c.validateMigration(&block.Block{Header: block.Header{Type: block.FTLAnnounceBlockType}}))
	c.targets = nil
	require.NoError(t, c.validateMigration(&block.Block{Header: block.Header{Type: block.FTLAnnounceBlockType}}))
}

func TestFTLValidateNext(t *testing.T) {
	payer := account.Address{1}
	c := &ShardCutterOp{
		epoch: 1, phase: block.FTLLockBlockType,
		targets: map[account.Address]uint64{payer: 1},
	}
	b := &block.Block{Header: block.Header{Type: block.TxBlockType}}
	require.NoError(t, c.ValidateNext(b), "validation does not need an execution chain")
	b.TxList = []transaction.Transaction{{Sender: payer}}
	require.ErrorContains(t, c.ValidateNext(b), "locked payer")
	b.TxList[0].RelayStage = transaction.Relay2Tx
	require.NoError(t, c.ValidateNext(b), "credits to unlocked or moving accounts can proceed")
	b.Type, b.Epoch = block.FTLAnnounceBlockType, 1
	require.ErrorContains(t, c.ValidateNext(b), "unexpected FTL block phase")
}
