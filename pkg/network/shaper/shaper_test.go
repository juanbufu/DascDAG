package shaper

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

type delivery struct {
	dest nodetopo.NodeInfo
	msg  *rpcserver.WrappedMsg
	at   time.Time
	ctx  context.Context
}

type mockConn struct {
	mu        sync.Mutex
	delivered []delivery
	closed    bool
	// lateSends counts sends that reached the inner connection after it was closed.
	lateSends int
}

func (m *mockConn) ListenStart() error                      { return nil }
func (m *mockConn) DrainMsgBuffer() []*rpcserver.WrappedMsg { return nil }

func (m *mockConn) SendMsg2Dest(ctx context.Context, dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		m.lateSends++
	}

	m.delivered = append(m.delivered, delivery{dest: dest, msg: msg, at: time.Now(), ctx: ctx})
}

func (m *mockConn) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.closed = true
}

func (m *mockConn) snapshot() []delivery {
	m.mu.Lock()
	defer m.mu.Unlock()

	return append([]delivery(nil), m.delivered...)
}

func (m *mockConn) waitFor(t *testing.T, n int, timeout time.Duration) []delivery {
	t.Helper()

	require.Eventually(t, func() bool { return len(m.snapshot()) >= n }, timeout, time.Millisecond)

	return m.snapshot()
}

var (
	self  = nodetopo.NodeInfo{ShardID: 0, NodeID: 0}
	peerA = nodetopo.NodeInfo{ShardID: 0, NodeID: 1}
)

func newMsg(size int, tag string) *rpcserver.WrappedMsg {
	return &rpcserver.WrappedMsg{MsgType: tag, Payload: make([]byte, size)}
}

func TestShaperBypass(t *testing.T) {
	t.Run("zero config: Wrap returns the inner conn", func(t *testing.T) {
		inner := &mockConn{}
		require.Same(t, inner, Wrap(inner, self, config.NetworkCfg{}).(*mockConn))
	})

	t.Run("zero config: sends are synchronous", func(t *testing.T) {
		inner := &mockConn{}
		s := New(inner, self, config.NetworkCfg{})

		s.SendMsg2Dest(context.Background(), peerA, newMsg(10, "m"))
		require.Len(t, inner.snapshot(), 1)
		require.Empty(t, s.links, "no link worker must be started when unshaped")

		s.Close()
		require.True(t, inner.closed)
	})

	t.Run("non-zero config: Wrap returns a shaper", func(t *testing.T) {
		inner := &mockConn{}
		p := Wrap(inner, self, config.NetworkCfg{Latency: 1})
		_, ok := p.(*ShapedP2PConn)
		require.True(t, ok)
		p.Close()
	})

	t.Run("self-send bypasses shaping", func(t *testing.T) {
		inner := &mockConn{}
		s := New(inner, self, config.NetworkCfg{Latency: 10_000, Bandwidth: 1})
		defer s.Close()

		s.SendMsg2Dest(context.Background(), self, newMsg(1000, "self"))
		got := inner.snapshot()
		require.Len(t, got, 1)
		require.Equal(t, self, got[0].dest)
	})
}

func TestShaperLatency(t *testing.T) {
	t.Run("latency and jitter are enforced", func(t *testing.T) {
		const latency, jitter = 40, 30

		inner := &mockConn{}
		s := New(inner, self, config.NetworkCfg{Latency: latency, LatencyJitterMs: jitter})
		defer s.Close()

		start := time.Now()
		s.SendMsg2Dest(context.Background(), peerA, newMsg(10, "m"))

		got := inner.waitFor(t, 1, 2*time.Second)
		elapsed := got[0].at.Sub(start)
		require.GreaterOrEqual(t, elapsed, latency*time.Millisecond)
		require.Less(t, elapsed, (latency+jitter+200)*time.Millisecond)
	})

	t.Run("effective latency stays within [latency, latency+jitter]", func(t *testing.T) {
		s := New(&mockConn{}, self, config.NetworkCfg{Latency: 10, LatencyJitterMs: 5})
		defer s.Close()

		rng := rand.New(rand.NewSource(1))
		sawJitter := false

		for range 1000 {
			d := s.effectiveLatency(time.Now(), rng)
			require.GreaterOrEqual(t, d, 10*time.Millisecond)
			require.LessOrEqual(t, d, 15*time.Millisecond)

			sawJitter = sawJitter || d > 10*time.Millisecond
		}

		require.True(t, sawJitter)
	})

	t.Run("pipelined propagation keeps FIFO order", func(t *testing.T) {
		inner := &mockConn{}
		s := New(inner, self, config.NetworkCfg{Latency: 50, LatencyJitterMs: 40})
		defer s.Close()

		const n = 20

		start := time.Now()
		for i := range n {
			s.SendMsg2Dest(context.Background(), peerA, newMsg(1, fmt.Sprintf("m%d", i)))
		}

		got := inner.waitFor(t, n, 2*time.Second)
		for i := range n {
			require.Equal(t, fmt.Sprintf("m%d", i), got[i].msg.MsgType)
		}
		// Latency is pipelined, not paid n times sequentially.
		require.Less(t, got[n-1].at.Sub(start), 500*time.Millisecond)
	})

	t.Run("scheduled latency spike window", func(t *testing.T) {
		cfg := config.NetworkCfg{Latency: 1, SpikeStartSec: 10, SpikeDurationSec: 5, SpikeLatencyMs: 150}
		base := time.Now()
		s := New(&mockConn{}, self, cfg, WithStartTime(base))

		defer s.Close()

		rng := rand.New(rand.NewSource(1))
		require.Equal(t, time.Millisecond, s.effectiveLatency(base.Add(9*time.Second), rng))
		require.Equal(t, 151*time.Millisecond, s.effectiveLatency(base.Add(10*time.Second), rng))
		require.Equal(t, 151*time.Millisecond, s.effectiveLatency(base.Add(14*time.Second), rng))
		require.Equal(t, time.Millisecond, s.effectiveLatency(base.Add(15*time.Second), rng))
	})

	t.Run("spike applies to real deliveries inside the window only", func(t *testing.T) {
		cfg := config.NetworkCfg{SpikeStartSec: 1, SpikeDurationSec: 1, SpikeLatencyMs: 150}

		// Spike window active now.
		inSpike := &mockConn{}
		s1 := New(inSpike, self, cfg, WithStartTime(time.Now().Add(-1500*time.Millisecond)))

		defer s1.Close()

		// Spike window not started yet.
		before := &mockConn{}
		s2 := New(before, self, cfg)

		defer s2.Close()

		start := time.Now()

		s1.SendMsg2Dest(context.Background(), peerA, newMsg(1, "spike"))
		s2.SendMsg2Dest(context.Background(), peerA, newMsg(1, "normal"))

		normal := before.waitFor(t, 1, time.Second)
		require.Less(t, normal[0].at.Sub(start), 100*time.Millisecond)

		spiked := inSpike.waitFor(t, 1, 2*time.Second)
		require.GreaterOrEqual(t, spiked[0].at.Sub(start), 150*time.Millisecond)
	})
}

func TestShaperBandwidth(t *testing.T) {
	t.Run("transmission delay is serialized per link", func(t *testing.T) {
		const (
			bandwidth = 20_000 // bytes/s
			size      = 1_999  // + 1 byte msg type = 2000 bytes => 100ms each
			n         = 4
		)

		inner := &mockConn{}
		s := New(inner, self, config.NetworkCfg{Bandwidth: bandwidth})
		defer s.Close()

		start := time.Now()
		for range n {
			s.SendMsg2Dest(context.Background(), peerA, newMsg(size, "m"))
		}

		got := inner.waitFor(t, n, 3*time.Second)
		for i, d := range got {
			require.GreaterOrEqual(t, d.at.Sub(start), time.Duration(i+1)*100*time.Millisecond, "packet %d", i)
		}

		require.Less(t, got[n-1].at.Sub(start), 800*time.Millisecond)
	})

	t.Run("transmission delay math", func(t *testing.T) {
		s := New(&mockConn{}, self, config.NetworkCfg{Bandwidth: 1_000_000})
		defer s.Close()

		require.Equal(t, time.Second, s.transmissionDelay(1_000_000))
		require.Equal(t, time.Millisecond, s.transmissionDelay(1_000))
		require.Zero(t, s.transmissionDelay(0))
	})
}

func TestShaperConcurrency(t *testing.T) {
	t.Run("different destinations do not block each other or the caller", func(t *testing.T) {
		const peers = 16

		inner := &mockConn{}
		// Link to peer 1 is congested by a large message; the others must still be fast.
		s := New(inner, self, config.NetworkCfg{Latency: 100, Bandwidth: 100_000})
		defer s.Close()

		group := make([]nodetopo.NodeInfo, 0, peers)
		for i := 1; i <= peers; i++ {
			group = append(group, nodetopo.NodeInfo{ShardID: 0, NodeID: int64(i)})
		}

		start := time.Now()

		s.SendMsg2Dest(context.Background(), group[0], newMsg(99_999, "big")) // 1s serialization.

		ctx, cancel := context.WithCancel(context.Background())
		network.NewConnHandler(s).GroupBroadcastMessage(ctx, group, newMsg(9, "small"))
		cancel() // Delivery must not depend on the caller's context lifetime.
		require.Less(t, time.Since(start), 50*time.Millisecond, "caller must not wait for shaping")

		got := inner.waitFor(t, peers, 2*time.Second)
		for _, d := range got[:peers-1] {
			require.NotEqual(t, group[0], d.dest)
			require.Less(t, d.at.Sub(start), 500*time.Millisecond)
			require.NoError(t, d.ctx.Err())
		}

		all := inner.waitFor(t, peers+1, 3*time.Second)
		require.Equal(t, group[0], all[peers].dest)
		require.GreaterOrEqual(t, all[peers].at.Sub(start), time.Second)
	})

	t.Run("concurrent senders are race free", func(t *testing.T) {
		inner := &mockConn{}
		s := New(inner, self, config.NetworkCfg{Latency: 1, LatencyJitterMs: 2, Bandwidth: 10_000_000})
		defer s.Close()

		var wg sync.WaitGroup
		for g := range 8 {
			wg.Add(1)

			go func() {
				defer wg.Done()

				for i := range 50 {
					dest := nodetopo.NodeInfo{ShardID: int64(g % 2), NodeID: int64(i % 4)}
					s.SendMsg2Dest(context.Background(), dest, newMsg(100, "m"))
				}
			}()
		}

		wg.Wait()
		inner.waitFor(t, 8*50, 5*time.Second)
	})
}

func TestShaperClose(t *testing.T) {
	t.Run("close flushes in-flight messages with their shaped delay", func(t *testing.T) {
		inner := &mockConn{}
		s := New(inner, self, config.NetworkCfg{Latency: 20})

		for i := 1; i <= 4; i++ {
			s.SendMsg2Dest(context.Background(), nodetopo.NodeInfo{NodeID: int64(i)}, newMsg(1, "stop"))
		}

		start := time.Now()

		s.Close()
		require.GreaterOrEqual(t, time.Since(start), 15*time.Millisecond)
		require.Less(t, time.Since(start), time.Second)
		require.True(t, inner.closed)
		require.Len(t, inner.snapshot(), 4, "messages sent before Close are delivered")
	})

	t.Run("close stops workers after the flush timeout and closes inner", func(t *testing.T) {
		inner := &mockConn{}
		s := New(inner, self, config.NetworkCfg{Latency: 10_000}, WithFlushTimeout(50*time.Millisecond))

		for i := 1; i <= 4; i++ {
			s.SendMsg2Dest(context.Background(), nodetopo.NodeInfo{NodeID: int64(i)}, newMsg(1, "m"))
		}

		start := time.Now()

		s.Close()
		require.Less(t, time.Since(start), time.Second)
		require.True(t, inner.closed)
		require.Empty(t, inner.snapshot(), "messages not deliverable within the flush timeout are dropped")

		// Sending and closing again after Close are safe no-ops.
		s.SendMsg2Dest(context.Background(), peerA, newMsg(1, "late"))
		s.Close()
		require.Empty(t, inner.snapshot())
	})

	t.Run("close concurrent with sends", func(t *testing.T) {
		inner := &mockConn{}
		s := New(inner, self, config.NetworkCfg{Latency: 5})

		var wg sync.WaitGroup
		for g := range 4 {
			wg.Add(1)

			go func() {
				defer wg.Done()

				for i := range 100 {
					s.SendMsg2Dest(context.Background(), nodetopo.NodeInfo{NodeID: int64(g*100 + i)}, newMsg(1, "m"))
				}
			}()
		}

		s.Close()
		wg.Wait()
		require.True(t, inner.closed)
	})

	t.Run("stress: every accepted send is flushed before close returns", func(t *testing.T) {
		// Regression test for the reserve-after-check race: a send that passes the closed check
		// must reserve its in-flight slot before Close can observe inFlight == 0.
		for round := range 50 {
			inner := &mockConn{}
			s := New(inner, self, config.NetworkCfg{Latency: 1})

			var (
				wg    sync.WaitGroup
				ready = make(chan struct{})
			)

			for g := range 8 {
				wg.Add(1)

				go func() {
					defer wg.Done()

					<-ready

					for i := range 50 {
						s.SendMsg2Dest(context.Background(), nodetopo.NodeInfo{NodeID: int64(1 + (g*50+i)%7)}, newMsg(1, "m"))
					}
				}()
			}

			close(ready)
			time.Sleep(time.Duration(round%5) * 100 * time.Microsecond)
			s.Close()
			wg.Wait()

			require.Zero(t, s.inFlight.Load(), "round %d: an accepted message was never flushed", round)

			inner.mu.Lock()
			late := inner.lateSends
			inner.mu.Unlock()
			require.Zero(t, late, "round %d: delivery after the inner connection was closed", round)
		}
	})
}
