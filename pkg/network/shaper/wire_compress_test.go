package shaper

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

func TestWireCompressDisabledReturnsInnerUnchanged(t *testing.T) {
	inner := &mockConn{}
	cfg := config.NetworkCfg{}
	require.False(t, cfg.CommonWireCompress)
	require.Same(t, inner, WrapWireCompress(inner, self, cfg).(*mockConn))
}

func TestWireCompressRoundTripBoundariesAndRaceSafety(t *testing.T) {
	t.Run("compresses large payload and auto-decompresses losslessly", func(t *testing.T) {
		inner := &checkedMockConn{}
		tx := WrapWireCompress(inner, self, config.NetworkCfg{CommonWireCompress: true})
		rx := NewWireCompress(inner, peerA, false) // even receiver with send-off decompresses \x00CWZ seamlessly

		raw := bytes.Repeat([]byte("block-emulator-common-wire-payload-0123456789"), 300) // ~13.5 KB
		orig := &rpcserver.WrappedMsg{MsgType: "ReceiveTxs", Payload: bytes.Clone(raw)}

		// Concurrent GroupBroadcastMessage must never mutate orig.Payload or race.
		handler := network.NewConnHandler(tx)
		dests := []nodetopo.NodeInfo{peerA, peerB, {ShardID: 2, NodeID: 0}, {ShardID: 3, NodeID: 0}}
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				handler.GroupBroadcastMessage(context.Background(), dests, orig)
			}()
		}
		wg.Wait()

		require.Equal(t, raw, orig.GetPayload(), "original WrappedMsg payload must not be mutated")
		require.Len(t, inner.sent, 16)
		for _, rec := range inner.sent {
			require.True(t, bytes.HasPrefix(rec.msg.GetPayload(), commonWireMagic))
			require.Less(t, len(rec.msg.GetPayload()), len(raw)/4)
		}

		// Feed wire message into receiver buffer and verify lossless auto-decompression.
		inner.recvBuf = []*rpcserver.WrappedMsg{inner.sent[0].msg}
		got := rx.DrainMsgBuffer()
		require.Len(t, got, 1)
		require.Equal(t, "ReceiveTxs", got[0].GetMsgType())
		require.Equal(t, raw, got[0].GetPayload())

		st := tx.(*WireCompressP2PConn).SnapshotStats()
		require.Equal(t, int64(16), st.MsgsSent)
		require.Equal(t, int64(16), st.MsgsCompressed)
		require.Greater(t, st.BytesSaved, int64(0))
		require.Equal(t, int64(1), rx.SnapshotStats().MsgsDecomp)
		require.Zero(t, rx.SnapshotStats().DecompErrors)
	})

	t.Run("small, incompressible, self-send, and CheckedSender passthrough", func(t *testing.T) {
		wantErr := errors.New("boom")
		inner := &checkedMockConn{
			onSend: func(dest nodetopo.NodeInfo, _ *rpcserver.WrappedMsg) error {
				if dest == peerB {
					return wantErr
				}
				return nil
			},
		}
		wc := NewWireCompress(inner, self, true)

		// Small payload (< 4096 B) stays raw.
		small := &rpcserver.WrappedMsg{MsgType: "Small", Payload: bytes.Repeat([]byte("a"), 256)}
		require.NoError(t, wc.SendMsg2DestErr(context.Background(), peerA, small))
		require.False(t, bytes.HasPrefix(inner.sent[0].msg.GetPayload(), commonWireMagic))

		// Random incompressible payload stays raw (no expansion).
		rnd := make([]byte, 8192)
		_, err := rand.Read(rnd)
		require.NoError(t, err)
		require.NoError(t, wc.SendMsg2DestErr(context.Background(), peerA, &rpcserver.WrappedMsg{MsgType: "Rnd", Payload: rnd}))
		require.False(t, bytes.HasPrefix(inner.sent[1].msg.GetPayload(), commonWireMagic))

		// Self-send bypasses compression.
		big := bytes.Repeat([]byte("self-bypass"), 1000)
		require.NoError(t, wc.SendMsg2DestErr(context.Background(), self, &rpcserver.WrappedMsg{MsgType: "Self", Payload: big}))
		require.False(t, bytes.HasPrefix(inner.sent[2].msg.GetPayload(), commonWireMagic))

		// CheckedSender propagates underlying errors.
		require.ErrorIs(t, wc.SendMsg2DestErr(context.Background(), peerB, small), wantErr)
	})

	t.Run("corrupt payload and gzip bomb are rejected cleanly", func(t *testing.T) {
		inner := &checkedMockConn{}
		wc := NewWireCompress(inner, self, true)

		// Corrupt magic-prefixed payload.
		corrupt := append(bytes.Clone(commonWireMagic), []byte("not-valid-gzip")...)

		// Gzip bomb expanding beyond 100 MiB cap.
		var bomb bytes.Buffer
		bomb.Write(commonWireMagic)
		gw, err := gzip.NewWriterLevel(&bomb, gzip.BestSpeed)
		require.NoError(t, err)
		chunk := make([]byte, 1<<20)
		for range 101 {
			_, err = gw.Write(chunk)
			require.NoError(t, err)
		}
		require.NoError(t, gw.Close())

		inner.recvBuf = []*rpcserver.WrappedMsg{
			{MsgType: "Corrupt", Payload: corrupt},
			{MsgType: "Bomb", Payload: bomb.Bytes()},
		}
		_ = wc.DrainMsgBuffer()
		require.Equal(t, int64(2), wc.SnapshotStats().DecompErrors)
	})

	t.Run("stacked above NodeConstrainedP2PConn rate-limits compressed wire bytes", func(t *testing.T) {
		inner := &mockConn{}
		cfg := config.NetworkCfg{
			NodeNetConstraintEnabled: true,
			NodeEgressMbps:           20,
			NodeOneWayDelayMs:        10,
			CommonWireCompress:       true,
		}
		constrained := NewNodeConstraint(inner, self, cfg, WithNodeConstraintFlushTimeout(2*time.Second))
		stacked := WrapWireCompress(constrained, self, cfg)

		// 1 MB highly compressible payload compresses to ~6 KB (< 3 ms at 20 Mbps vs 400 ms uncompressed).
		raw := bytes.Repeat([]byte("tx-data-for-compressed-shaping-"), 32_768)
		t0 := time.Now()
		stacked.SendMsg2Dest(context.Background(), peerA, &rpcserver.WrappedMsg{MsgType: "ReceiveTxs", Payload: raw})
		got := inner.waitFor(t, 1, time.Second)
		elapsed := got[0].at.Sub(t0)
		require.Less(t, elapsed, 150*time.Millisecond, "compressed bytes should serialize far faster than raw 1 MB")
		require.True(t, bytes.HasPrefix(got[0].msg.GetPayload(), commonWireMagic))
		stacked.Close()
	})
}
