package shaper

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

const (
	commonWireMinBytes = 4096
	commonWireMaxPlain = 100 << 20
)

// commonWireMagic never collides with gob (leading byte > 0) or inner forward/txresp gzip
// (leading bytes 0x00, 0x1f, 0x8b).
var commonWireMagic = []byte{0x00, 'C', 'W', 'Z'}

// WireCompressStats summarizes lossless common-transport compression savings.
type WireCompressStats struct {
	MsgsSent       int64
	MsgsCompressed int64
	BytesRaw       int64
	BytesWire      int64
	BytesSaved     int64
	MsgsDecomp     int64
	DecompErrors   int64
}

// WireCompressP2PConn is a transport-layer P2PConn decorator providing identical lossless gzip
// compression for all consensus protocols (Monoxide, BrokerChain, and dual-layer DAG) without
// modifying any consensus protocol logic.
type WireCompressP2PConn struct {
	inner   network.P2PConn
	self    nodetopo.NodeInfo
	enabled bool

	msgsSent       atomic.Int64
	msgsCompressed atomic.Int64
	bytesRaw       atomic.Int64
	bytesWire      atomic.Int64
	msgsDecomp     atomic.Int64
	decompErrors   atomic.Int64
}

// WrapWireCompress returns inner unchanged when cfg.CommonWireCompress is false (zero overhead).
func WrapWireCompress(inner network.P2PConn, self nodetopo.NodeInfo, cfg config.NetworkCfg) network.P2PConn {
	if !cfg.CommonWireCompress {
		return inner
	}

	return NewWireCompress(inner, self, true)
}

// NewWireCompress constructs a WireCompressP2PConn.
func NewWireCompress(inner network.P2PConn, self nodetopo.NodeInfo, enabled bool) *WireCompressP2PConn {
	return &WireCompressP2PConn{inner: inner, self: self, enabled: enabled}
}

func (w *WireCompressP2PConn) ListenStart() error {
	return w.inner.ListenStart()
}

func (w *WireCompressP2PConn) SendMsg2Dest(ctx context.Context, dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) {
	if !w.enabled || dest == w.self || msg == nil {
		w.inner.SendMsg2Dest(ctx, dest, msg)
		return
	}

	out := w.maybeCompress(msg)
	w.inner.SendMsg2Dest(ctx, dest, out)
}

// SendMsg2DestErr implements network.CheckedSender when inner supports it.
func (w *WireCompressP2PConn) SendMsg2DestErr(ctx context.Context, dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) error {
	out := msg
	if w.enabled && dest != w.self && msg != nil {
		out = w.maybeCompress(msg)
	}

	if cs, ok := w.inner.(network.CheckedSender); ok {
		return cs.SendMsg2DestErr(ctx, dest, out)
	}

	w.inner.SendMsg2Dest(ctx, dest, out)

	return nil
}

func (w *WireCompressP2PConn) DrainMsgBuffer() []*rpcserver.WrappedMsg {
	msgs := w.inner.DrainMsgBuffer()
	if len(msgs) == 0 {
		return msgs
	}

	for i, m := range msgs {
		if m == nil || !bytes.HasPrefix(m.GetPayload(), commonWireMagic) {
			continue
		}

		plain, err := decompressCommonWire(m.GetPayload())
		if err != nil {
			w.decompErrors.Add(1)
			slog.Error("common wire decompress failed", "type", m.GetMsgType(), "err", err)
			continue
		}

		w.msgsDecomp.Add(1)
		msgs[i] = &rpcserver.WrappedMsg{MsgType: m.GetMsgType(), Payload: plain}
	}

	return msgs
}

func (w *WireCompressP2PConn) Close() {
	if w.enabled {
		st := w.SnapshotStats()
		slog.Info("common wire compression summary",
			"shard", w.self.ShardID, "node", w.self.NodeID,
			"msgs_sent", st.MsgsSent, "msgs_compressed", st.MsgsCompressed,
			"bytes_raw", st.BytesRaw, "bytes_wire", st.BytesWire, "bytes_saved", st.BytesSaved,
			"msgs_decompressed", st.MsgsDecomp, "decomp_errors", st.DecompErrors)
	}

	w.inner.Close()
}

func (w *WireCompressP2PConn) SnapshotStats() WireCompressStats {
	raw := w.bytesRaw.Load()
	wire := w.bytesWire.Load()

	return WireCompressStats{
		MsgsSent:       w.msgsSent.Load(),
		MsgsCompressed: w.msgsCompressed.Load(),
		BytesRaw:       raw,
		BytesWire:      wire,
		BytesSaved:     raw - wire,
		MsgsDecomp:     w.msgsDecomp.Load(),
		DecompErrors:   w.decompErrors.Load(),
	}
}

func (w *WireCompressP2PConn) maybeCompress(msg *rpcserver.WrappedMsg) *rpcserver.WrappedMsg {
	orig := msg.GetPayload()
	w.msgsSent.Add(1)
	w.bytesRaw.Add(int64(len(orig)))

	if len(orig) < commonWireMinBytes || len(orig) > commonWireMaxPlain || bytes.HasPrefix(orig, commonWireMagic) {
		w.bytesWire.Add(int64(len(orig)))
		return msg
	}

	compressed, ok := compressCommonWire(orig)
	if !ok {
		w.bytesWire.Add(int64(len(orig)))
		return msg
	}

	w.msgsCompressed.Add(1)
	w.bytesWire.Add(int64(len(compressed)))

	// Return a fresh shallow wrapper so concurrent GroupBroadcastMessage callers never race on msg.
	return &rpcserver.WrappedMsg{MsgType: msg.GetMsgType(), Payload: compressed}
}

func compressCommonWire(payload []byte) ([]byte, bool) {
	var buf bytes.Buffer
	buf.Write(commonWireMagic)

	gz, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return nil, false
	}

	if _, err := gz.Write(payload); err != nil {
		_ = gz.Close()
		return nil, false
	}

	if err := gz.Close(); err != nil {
		return nil, false
	}

	if buf.Len() >= len(payload) {
		return nil, false
	}

	return buf.Bytes(), true
}

func decompressCommonWire(payload []byte) ([]byte, error) {
	if !bytes.HasPrefix(payload, commonWireMagic) {
		return payload, nil
	}

	gz, err := gzip.NewReader(bytes.NewReader(payload[len(commonWireMagic):]))
	if err != nil {
		return nil, fmt.Errorf("gzip reader: %w", err)
	}
	defer gz.Close()

	plain, err := io.ReadAll(io.LimitReader(gz, commonWireMaxPlain+1))
	if err != nil {
		return nil, fmt.Errorf("gzip read: %w", err)
	}

	if len(plain) > commonWireMaxPlain {
		return nil, fmt.Errorf("decompressed payload exceeds %d bytes", commonWireMaxPlain)
	}

	return plain, nil
}
