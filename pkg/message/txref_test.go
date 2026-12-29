package message_test

import (
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/broker"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

func datasetTx(i int) *transaction.Transaction {
	var s, r account.Address
	s[0], s[1], r[0], r[2] = byte(i), byte(i>>8), byte(i+3), byte(i>>8)

	return transaction.NewTransaction(s, r, big.NewInt(int64(12345+i)), big.NewInt(0), uint64(i), time.Time{})
}

func equalTx(t *testing.T, want, got transaction.Transaction) {
	t.Helper()

	wh, err := want.Hash()
	require.NoError(t, err)
	gh, err := got.Hash()
	require.NoError(t, err)
	require.Equal(t, wh, gh)
	require.Equal(t, want.CreateTime.UnixNano(), got.CreateTime.UnixNano())
	require.Equal(t, want.OriginalTxCreateTime.UnixNano(), got.OriginalTxCreateTime.UnixNano())
	require.Equal(t, want.BrokerStage, got.BrokerStage)
	require.Equal(t, want.Broker, got.Broker)
	require.Equal(t, want.BOriginalHash, got.BOriginalHash)
	require.Equal(t, want.NonceBroker, got.NonceBroker)
	require.Equal(t, want.Nonce, got.Nonce)
	require.Equal(t, 0, want.Value.Cmp(got.Value))
	require.Equal(t, want.TxType(), got.TxType())
}

func TestTxRefsRebuildDatasetAndBrokerTxs(t *testing.T) {
	const n = 200

	base := make([]transaction.Transaction, n)
	for i := range base {
		base[i] = *datasetTx(i)
	}

	// What the supervisor reads: dataset txs stamped with their read time.
	read := make([]transaction.Transaction, n)
	for i := range read {
		read[i] = base[i]
		read[i].CreateTime = time.Now().Add(time.Duration(i) * time.Microsecond)
	}

	t.Run("plain txs", func(t *testing.T) {
		for i := range read {
			ref, ok := message.MakeTxRef(&read[i])
			require.True(t, ok)

			got, err := message.RebuildTx(&base[ref.Nonce], ref)
			require.NoError(t, err)
			equalTx(t, read[i], got)
		}
	})

	t.Run("broker-1 and broker-2 txs made by the broker manager", func(t *testing.T) {
		bm, err := broker.NewBrokerManager(config.BrokerModuleCfg{BrokerFilePath: "../broker/broker", BrokerNum: 10})
		require.NoError(t, err)

		_, err = bm.CreateRawTxsRandomBroker(read[:50])
		require.NoError(t, err)

		b1, _ := bm.CreateBrokerTxs()
		require.Len(t, b1, 50)

		for _, tx := range b1 {
			require.NoError(t, bm.ConfirmBrokerTx(tx))
		}

		_, b2 := bm.CreateBrokerTxs()
		require.Len(t, b2, 50)

		for _, tx := range append(b1, b2...) {
			ref, ok := message.MakeTxRef(&tx)
			require.True(t, ok)
			require.True(t, ref.Broker)

			got, err := message.RebuildTx(&base[ref.Nonce], ref)
			require.NoError(t, err)
			equalTx(t, tx, got)
		}
	})

	t.Run("a reference that does not match the dataset is rejected", func(t *testing.T) {
		ref, ok := message.MakeTxRef(&read[7])
		require.True(t, ok)

		_, err := message.RebuildTx(&base[8], ref) // wrong dataset row
		require.Error(t, err)

		ref.Broker, ref.Stage = true, 1 // forged broker fields
		_, err = message.RebuildTx(&base[7], ref)
		require.Error(t, err)
	})

	t.Run("txs a reference cannot express are sent in full", func(t *testing.T) {
		relay := read[3]
		relay.RelayStage, relay.ROriginalHash = transaction.Relay1Tx, []byte{1, 2, 3}
		_, ok := message.MakeTxRef(&relay)
		require.False(t, ok)

		contract := read[4]
		contract.Data = []byte{0xde, 0xad}
		_, ok = message.MakeTxRef(&contract)
		require.False(t, ok)
	})
}
