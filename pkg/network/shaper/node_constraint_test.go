package shaper

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

func TestNodeConstraintDisabledZeroChange(t *testing.T) {
	t.Run("default config returns inner unchanged", func(t *testing.T) {
		inner := &mockConn{}
		cfg := config.NetworkCfg{}
		require.False(t, cfg.NodeConstraintActive())
		require.Same(t, inner, WrapNodeConstraint(inner, self, cfg).(*mockConn))
	})

	t.Run("switch off ignores non-zero rate and delay fields", func(t *testing.T) {
		inner := &mockConn{}
		cfg := config.NetworkCfg{
			NodeNetConstraintEnabled: false,
			NodeEgressMbps:           20,
			NodeOneWayDelayMs:        20,
		}
		require.False(t, cfg.NodeConstraintActive())
		require.Same(t, inner, WrapNodeConstraint(inner, self, cfg).(*mockConn))

		c := NewNodeConstraint(inner, self, cfg)
		start := time.Now()
		c.SendMsg2Dest(context.Background(), peerA, newMsg(100_000, "m"))
		require.Less(t, time.Since(start), 20*time.Millisecond)
		require.Len(t, inner.snapshot(), 1)
		require.Empty(t, c.links, "no worker goroutines may start when disabled")
		c.Close()
		require.True(t, inner.closed)
	})

	t.Run("self-send bypasses constraint", func(t *testing.T) {
		inner := &mockConn{}
		cfg := config.NetworkCfg{
			NodeNetConstraintEnabled: true,
			NodeEgressMbps:           20,
			NodeOneWayDelayMs:        200,
		}
		c := NewNodeConstraint(inner, self, cfg)
		defer c.Close()

		start := time.Now()
		c.SendMsg2Dest(context.Background(), self, newMsg(500_000, "self"))
		require.Less(t, time.Since(start), 50*time.Millisecond)
		got := inner.snapshot()
		require.Len(t, got, 1)
		require.Equal(t, self, got[0].dest)
	})
}

func TestNodeConstraintSharedEgressMultiDestination(t *testing.T) {
	// Quantitative proof: M=6 concurrent destinations share ONE 20 Mbps egress cap,
	// so aggregate egress converges to ~20 Mbps (NOT 6 * 20 = 120 Mbps).
	const (
		numDests    = 6
		msgsPerDest = 20
		payloadLen  = 25_000 - 1 // + 1 byte type = 25,000 bytes each => 3,000,000 bytes total = 24 Mbits => 1.20 s at 20 Mbps
		egressMbps  = 20.0
		delayMs     = 20
	)

	inner := &mockConn{}
	cfg := config.NetworkCfg{
		NodeNetConstraintEnabled: true,
		NodeEgressMbps:           egressMbps,
		NodeOneWayDelayMs:        delayMs,
	}
	c := NewNodeConstraint(inner, self, cfg)
	defer c.Close()

	totalMsgs := numDests * msgsPerDest
	totalBytes := int64(totalMsgs * (payloadLen + 1))

	start := time.Now()
	var wg sync.WaitGroup
	for d := range numDests {
		dest := nodetopo.NodeInfo{ShardID: int64(d), NodeID: 1}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range msgsPerDest {
				c.SendMsg2Dest(context.Background(), dest, newMsg(payloadLen, "m"))
			}
		}()
	}
	wg.Wait()

	got := inner.waitFor(t, totalMsgs, 5*time.Second)
	elapsed := got[len(got)-1].at.Sub(start)

	// Theoretical minimum time = 3,000,000 / 2,500,000 + 0.02s = 1.22 s.
	// If it were per-link (6 x 20 Mbps = 120 Mbps), it would finish in ~0.22 s!
	expectedSec := float64(totalBytes)/(egressMbps*1e6/8) + float64(delayMs)/1000.0
	require.GreaterOrEqual(t, elapsed.Seconds(), expectedSec*0.95,
		"multi-destination aggregate egress exceeded shared 20 Mbps cap (elapsed=%v, expected>=%.3fs)", elapsed, expectedSec*0.95)
	require.Less(t, elapsed.Seconds(), expectedSec+0.35,
		"elapsed unexpectedly slow (elapsed=%v, expected~%.3fs)", elapsed, expectedSec)

	observedMbps := float64(totalBytes) * 8 / elapsed.Seconds() / 1e6
	require.InDelta(t, egressMbps, observedMbps, 2.0,
		"aggregate egress across %d destinations should converge to ~20 Mbps, got %.2f Mbps", numDests, observedMbps)

	st := c.SnapshotStats()
	require.Equal(t, totalBytes, st.TotalSentBytes)
	require.Equal(t, int64(totalMsgs), st.TotalSentMsgs)
	require.InDelta(t, egressMbps, st.MeanActiveMbps, 2.0)
	require.LessOrEqual(t, st.Peak5sMbps, egressMbps+1.5)
}

func TestNodeConstraintOneWayDelayAndFIFO(t *testing.T) {
	t.Run("isolated small message pays ~20ms one-way delay", func(t *testing.T) {
		inner := &mockConn{}
		cfg := config.NetworkCfg{
			NodeNetConstraintEnabled: true,
			NodeEgressMbps:           20,
			NodeOneWayDelayMs:        20,
		}
		c := NewNodeConstraint(inner, self, cfg)
		defer c.Close()

		const samples = 5
		var sum time.Duration
		for i := range samples {
			t0 := time.Now()
			c.SendMsg2Dest(context.Background(), peerA, newMsg(64, fmt.Sprintf("p%d", i)))
			got := inner.waitFor(t, i+1, time.Second)
			d := got[i].at.Sub(t0)
			require.GreaterOrEqual(t, d, 19*time.Millisecond, "sample %d delay %v < 20ms", i, d)
			require.Less(t, d, 80*time.Millisecond, "sample %d delay %v too large", i, d)
			sum += d
		}

		meanMs := float64(sum.Milliseconds()) / samples
		require.GreaterOrEqual(t, meanMs, 19.5)
		require.Less(t, meanMs, 45.0)

		st := c.SnapshotStats()
		require.GreaterOrEqual(t, st.PropDelayMinMs, 19.5)
		require.GreaterOrEqual(t, st.PropDelayMeanMs, 19.5)
	})

	t.Run("pipelined propagation preserves per-destination FIFO", func(t *testing.T) {
		inner := &mockConn{}
		cfg := config.NetworkCfg{
			NodeNetConstraintEnabled: true,
			NodeEgressMbps:           20,
			NodeOneWayDelayMs:        20,
		}
		c := NewNodeConstraint(inner, self, cfg)
		defer c.Close()

		const n = 25
		start := time.Now()
		for i := range n {
			c.SendMsg2Dest(context.Background(), peerA, newMsg(50, fmt.Sprintf("m%02d", i)))
		}

		got := inner.waitFor(t, n, 2*time.Second)
		for i := range n {
			require.Equal(t, fmt.Sprintf("m%02d", i), got[i].msg.MsgType)
		}
		// Pipelined: 25 tiny msgs should NOT take 25 * 20 ms = 500 ms.
		require.GreaterOrEqual(t, got[0].at.Sub(start), 19*time.Millisecond)
		require.Less(t, got[n-1].at.Sub(start), 200*time.Millisecond)
	})
}

func TestNodeConstraintSameHostProtocolTrafficIncluded(t *testing.T) {
	// Verify that protocol traffic to another logical node on the SAME physical host
	// (same IP, different port) is delayed by +20 ms and shares the exact same 20 Mbps cap
	// with cross-host peers.
	sameHostPeer := nodetopo.NodeInfo{ShardID: 1, NodeID: 0}
	remotePeer := nodetopo.NodeInfo{ShardID: 2, NodeID: 0}
	supervisor := nodetopo.NodeInfo{ShardID: nodetopo.SupervisorShardID, NodeID: 0}

	info2Host := map[nodetopo.NodeInfo]string{
		self:         "198.51.100.11:47001",
		sameHostPeer: "198.51.100.11:47002",
		remotePeer:   "198.51.100.12:47003",
		supervisor:   "198.51.100.11:47000",
	}
	sameHostMap := BuildSameHostMap(self, info2Host)
	require.True(t, sameHostMap[sameHostPeer], "same-host logical peer must be detected")
	require.False(t, sameHostMap[remotePeer], "remote-host peer must not be marked same-host")
	require.False(t, sameHostMap[self], "self must not be in sameHostMap")
	require.False(t, sameHostMap[supervisor], "supervisor must not be in sameHostMap")

	inner := &mockConn{}
	cfg := config.NetworkCfg{
		NodeNetConstraintEnabled: true,
		NodeEgressMbps:           20,
		NodeOneWayDelayMs:        20,
	}
	c := NewNodeConstraint(inner, self, cfg, WithSameHostMap(sameHostMap))
	defer c.Close()

	// 1. Check same-host single-packet +20 ms delay.
	t0 := time.Now()
	c.SendMsg2Dest(context.Background(), sameHostPeer, newMsg(99, "s"))
	first := inner.waitFor(t, 1, time.Second)
	require.GreaterOrEqual(t, first[0].at.Sub(t0), 19*time.Millisecond)

	// 2. Concurrent burst to sameHostPeer and remotePeer must share ONE 20 Mbps cap.
	// 20 msgs * 50,000 B each to sameHostPeer (1 MB) + 20 msgs * 50,000 B each to remotePeer (1 MB)
	// = 2,000,000 bytes = 16 Mbits => 0.80 s at 20 Mbps (NOT 0.40 s!).
	const (
		msgsEach   = 20
		payloadLen = 50_000 - 1
	)
	t1 := time.Now()
	var wg sync.WaitGroup
	for _, dst := range []nodetopo.NodeInfo{sameHostPeer, remotePeer} {
		wg.Add(1)
		go func(d nodetopo.NodeInfo) {
			defer wg.Done()
			for range msgsEach {
				c.SendMsg2Dest(context.Background(), d, newMsg(payloadLen, "b"))
			}
		}(dst)
	}
	wg.Wait()

	got := inner.waitFor(t, 1+2*msgsEach, 5*time.Second)
	burstElapsed := got[len(got)-1].at.Sub(t1)
	require.GreaterOrEqual(t, burstElapsed, 780*time.Millisecond,
		"same-host and remote-host traffic must share one 20 Mbps cap (elapsed=%v)", burstElapsed)
	require.Less(t, burstElapsed, 1200*time.Millisecond)

	st := c.SnapshotStats()
	require.Equal(t, int64(100+msgsEach*50_000), st.SameHostBytes)
	require.Equal(t, int64(1+msgsEach), st.SameHostMsgs)
	require.Equal(t, int64(msgsEach*50_000), st.CrossHostBytes)
	require.Equal(t, int64(msgsEach), st.CrossHostMsgs)
}

func TestNodeConstraintCloseAndRaceSafety(t *testing.T) {
	inner := &mockConn{}
	cfg := config.NetworkCfg{
		NodeNetConstraintEnabled: true,
		NodeEgressMbps:           20,
		NodeOneWayDelayMs:        20,
	}
	c := NewNodeConstraint(inner, self, cfg, WithNodeConstraintFlushTimeout(2*time.Second))

	handler := network.NewConnHandler(c)
	group := []nodetopo.NodeInfo{
		self,
		{ShardID: 0, NodeID: 1},
		{ShardID: 0, NodeID: 2},
		{ShardID: 1, NodeID: 0},
	}

	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 10 {
				handler.GroupBroadcastMessage(context.Background(), group, newMsg(500, fmt.Sprintf("g%d-%d", id, i)))
			}
		}(g)
	}
	wg.Wait()

	c.Close()
	c.Close() // idempotent

	require.True(t, inner.closed)
	require.Zero(t, inner.lateSends, "no send may reach inner after Close")
	require.Len(t, inner.snapshot(), 4*10*len(group))
}

var peerB = nodetopo.NodeInfo{ShardID: 1, NodeID: 0}

type checkedMockConn struct {
	mu      sync.Mutex
	sent    []delivery
	recvBuf []*rpcserver.WrappedMsg
	onSend  func(dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) error
	closed  bool
}

func (m *checkedMockConn) ListenStart() error { return nil }
func (m *checkedMockConn) DrainMsgBuffer() []*rpcserver.WrappedMsg {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := m.recvBuf
	m.recvBuf = nil
	return out
}
func (m *checkedMockConn) Close() {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
}
func (m *checkedMockConn) SendMsg2Dest(ctx context.Context, dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) {
	_ = m.SendMsg2DestErr(ctx, dest, msg)
}
func (m *checkedMockConn) SendMsg2DestErr(_ context.Context, dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) error {
	var err error
	m.mu.Lock()
	cb := m.onSend
	m.mu.Unlock()
	if cb != nil {
		err = cb(dest, msg)
	}
	m.mu.Lock()
	m.sent = append(m.sent, delivery{dest: dest, msg: msg, at: time.Now()})
	m.mu.Unlock()
	return err
}
func (m *checkedMockConn) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sent)
}

func TestNodeConstraintConcurrentSameDestStrictFIFO(t *testing.T) {
	// 16 concurrent goroutines send variable-sized messages to the SAME destination.
	// Atomic (l.mu -> egressMu) reservation + enqueue must prevent wakeup reordering:
	// every delivered packet's scheduled deliverAt must be strictly non-decreasing and
	// zero packets may be lost.
	inner := &mockConn{}
	cfg := config.NetworkCfg{
		NodeNetConstraintEnabled: true,
		NodeEgressMbps:           200, // fast enough to complete quickly while still serializing
		NodeOneWayDelayMs:        5,
	}
	c := NewNodeConstraint(inner, self, cfg, WithNodeConstraintFlushTimeout(5*time.Second))

	const (
		workers = 16
		perW    = 15
		total   = workers * perW
	)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range perW {
				// Mix small and medium payloads so naive sleep-then-enqueue would reorder severely.
				sz := 50
				if (id+i)%3 == 0 {
					sz = 8000
				}
				c.SendMsg2Dest(context.Background(), peerA, newMsg(sz, fmt.Sprintf("w%02d-i%02d", id, i)))
			}
		}(w)
	}
	wg.Wait()
	c.Close()

	got := inner.snapshot()
	require.Len(t, got, total)
	for i := 1; i < len(got); i++ {
		require.False(t, got[i].at.Before(got[i-1].at),
			"delivery timestamp went backwards at index %d", i)
	}
	st := c.SnapshotStats()
	require.Equal(t, int64(total), st.TotalSentMsgs)
	require.Equal(t, int64(total), st.RPCOkMsgs)
	require.Zero(t, st.RPCFailMsgs)
	require.Zero(t, st.DroppedOnClose)
}

func TestNodeConstraintBoundedQueueBackpressureAndGracefulClose(t *testing.T) {
	gate := make(chan struct{})
	firstEntered := make(chan struct{}, 1)
	var entered atomic.Bool
	inner := &checkedMockConn{
		onSend: func(_ nodetopo.NodeInfo, _ *rpcserver.WrappedMsg) error {
			if entered.CompareAndSwap(false, true) {
				firstEntered <- struct{}{}
				<-gate
			}
			return nil
		},
	}

	cfg := config.NetworkCfg{
		NodeNetConstraintEnabled: true,
		NodeEgressMbps:           1000,
		NodeOneWayDelayMs:        1,
	}
	// Cap destination queue at 3 messages.
	c := NewNodeConstraint(inner, self, cfg,
		WithMaxLinkQueue(3, 1<<20),
		WithNodeConstraintFlushTimeout(3*time.Second),
	)

	// Packet 0 is popped by runLink and blocks inside inner.SendMsg2DestErr.
	c.SendMsg2Dest(context.Background(), peerA, newMsg(100, "p0"))
	<-firstEntered

	// Fill all 3 bounded queue slots (p1, p2, p3).
	for i := 1; i <= 3; i++ {
		c.SendMsg2Dest(context.Background(), peerA, newMsg(100, fmt.Sprintf("p%d", i)))
	}

	// Packet 4 must block on queue backpressure until runLink drains at least one slot.
	p4Done := make(chan struct{})
	go func() {
		c.SendMsg2Dest(context.Background(), peerA, newMsg(100, "p4"))
		close(p4Done)
	}()

	select {
	case <-p4Done:
		t.Fatal("expected packet 4 to block on bounded queue backpressure")
	case <-time.After(40 * time.Millisecond):
	}

	// Unblock inner send: p4 must enqueue smoothly, and Close() must drain all 5 packets with 0 drops.
	close(gate)
	select {
	case <-p4Done:
	case <-time.After(2 * time.Second):
		t.Fatal("packet 4 did not unblock after queue drained")
	}

	c.Close()
	require.Equal(t, 5, inner.count())
	st := c.SnapshotStats()
	require.Equal(t, int64(5), st.RPCOkMsgs)
	require.Zero(t, st.DroppedOnClose)
}

func TestNodeConstraintPostSendAccountingRPCFailRecvAndCompletion(t *testing.T) {
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	var seq atomic.Int32
	inner := &checkedMockConn{
		onSend: func(_ nodetopo.NodeInfo, _ *rpcserver.WrappedMsg) error {
			n := seq.Add(1)
			if n == 1 {
				entered <- struct{}{}
				<-gate
				return nil
			}
			return errors.New("simulated rpc timeout")
		},
		recvBuf: []*rpcserver.WrappedMsg{newMsg(120, "rx1"), newMsg(230, "rx2")},
	}

	cfg := config.NetworkCfg{
		NodeNetConstraintEnabled: true,
		NodeEgressMbps:           1000,
		NodeOneWayDelayMs:        5,
	}
	c := NewNodeConstraint(inner, self, cfg, WithNodeConstraintFlushTimeout(2*time.Second))

	var done1 atomic.Bool
	sc1 := network.NewSendCompletion(func() { done1.Store(true) })
	c.SendMsg2Dest(network.WithSendCompletion(context.Background(), sc1), peerA, newMsg(200, "ok"))
	require.True(t, sc1.Taken(), "NodeConstrainedP2PConn must claim SendCompletion ownership")

	// Wait until inner.SendMsg2DestErr has started; accounting & completion MUST NOT have fired yet.
	<-entered
	require.False(t, done1.Load(), "SendCompletion must not fire before underlying RPC returns")
	stMid := c.SnapshotStats()
	require.Zero(t, stMid.TotalSentMsgs, "recordDelivered must not run before underlying RPC returns")

	// Release RPC 1 and send RPC 2 (which returns an error).
	close(gate)
	require.Eventually(t, done1.Load, 2*time.Second, 5*time.Millisecond)

	var done2 atomic.Bool
	sc2 := network.NewSendCompletion(func() { done2.Store(true) })
	c.SendMsg2Dest(network.WithSendCompletion(context.Background(), sc2), peerB, newMsg(300, "fail"))
	require.Eventually(t, done2.Load, 2*time.Second, 5*time.Millisecond)

	// Drain receiver buffer and verify receiver-side counts.
	rx := c.DrainMsgBuffer()
	require.Len(t, rx, 2)

	c.Close()

	st := c.SnapshotStats()
	require.Equal(t, int64(2), st.TotalSentMsgs)
	require.Equal(t, int64(1), st.RPCOkMsgs)
	require.Equal(t, int64(202), st.RPCOkBytes)
	require.Equal(t, int64(1), st.RPCFailMsgs)
	require.Equal(t, int64(304), st.RPCFailBytes)
	require.Equal(t, int64(2), st.RecvMsgs)
	require.Equal(t, int64(123+233), st.RecvBytes)
	require.Zero(t, st.DroppedOnClose)
}
