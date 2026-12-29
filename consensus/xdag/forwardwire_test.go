package xdag

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

func TestForwardWire(t *testing.T) {
	txs := testTxs(t, 500, 2)[0]
	msg := &message.ReceiveTxsMsg{Txs: txs}
	w, err := message.WrapMsg(msg)
	require.NoError(t, err)
	plain := w.GetPayload()
	compressed, err := compactForward(plain)
	require.NoError(t, err)
	require.Equal(t, forwardGzipMarker, compressed[0])
	require.Less(t, len(compressed), len(plain))
	t.Logf("forward gob payload %d bytes, gzip payload %d bytes, %d txs", len(plain), len(compressed), len(txs))
	for _, payload := range [][]byte{plain, compressed} {
		var decoded message.ReceiveTxsMsg
		require.NoError(t, decodeForward(payload, &decoded))
		require.Equal(t, len(txs), len(decoded.Txs))
		for i := range txs {
			before, err := txHash32(&txs[i])
			require.NoError(t, err)
			after, err := txHash32(&decoded.Txs[i])
			require.NoError(t, err)
			require.Equal(t, before, after)
			require.True(t, txs[i].CreateTime.Equal(decoded.Txs[i].CreateTime))
		}
	}
	var decoded message.ReceiveTxsMsg
	require.Error(t, decodeForward(compressed[:len(compressed)-1], &decoded))
	corrupt := bytes.Clone(compressed)
	corrupt[len(corrupt)-5] ^= 1
	require.Error(t, decodeForward(corrupt, &decoded))

	small, err := message.WrapMsg(&message.ReceiveTxsMsg{Txs: []transaction.Transaction{txs[0]}})
	require.NoError(t, err)
	fallback, err := compactForward(small.GetPayload())
	require.NoError(t, err)
	require.Equal(t, small.GetPayload(), fallback)
}
