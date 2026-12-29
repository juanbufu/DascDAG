package xdag

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

type slowConn struct {
	mu    sync.Mutex
	got   map[nodetopo.NodeInfo][]string
	delay time.Duration
}

func (c *slowConn) ListenStart() error                      { return nil }
func (c *slowConn) DrainMsgBuffer() []*rpcserver.WrappedMsg { return nil }
func (c *slowConn) Close()                                  {}
func (c *slowConn) SendMsg2Dest(_ context.Context, d nodetopo.NodeInfo, m *rpcserver.WrappedMsg) {
	time.Sleep(c.delay)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.got[d] = append(c.got[d], m.GetMsgType())
}

func TestAsyncOutbox(t *testing.T) {
	t.Run("per-destination FIFO, producer does not wait for slow links, flush on close", func(t *testing.T) {
		sc := &slowConn{got: map[nodetopo.NodeInfo][]string{}, delay: 200 * time.Microsecond}
		o := newOutboxes(network.NewConnHandler(sc))
		dests := []nodetopo.NodeInfo{{ShardID: 0, NodeID: 1}, {ShardID: 0, NodeID: 2}, {ShardID: 1, NodeID: 0}}

		start := time.Now()
		for i := range 500 {
			for _, d := range dests {
				o.send(d, &rpcserver.WrappedMsg{MsgType: fmt.Sprint(i)})
			}
		}
		require.Less(t, time.Since(start), 100*time.Millisecond, "enqueueing does not block on the network")

		o.close()

		for _, d := range dests {
			require.Len(t, sc.got[d], 500)
			for i, m := range sc.got[d] {
				require.Equal(t, fmt.Sprint(i), m, "order to %v preserved", d)
			}
		}

		o.send(dests[0], &rpcserver.WrappedMsg{MsgType: "late"}) // after close: dropped, no panic
	})

	t.Run("control messages do not wait behind bulk ones", func(t *testing.T) {
		sc := &slowConn{got: map[nodetopo.NodeInfo][]string{}, delay: time.Millisecond}
		o := newOutboxes(network.NewConnHandler(sc))
		d := nodetopo.NodeInfo{ShardID: 0, NodeID: 1}

		for range 500 {
			o.send(d, &rpcserver.WrappedMsg{MsgType: message.ReceiveTxsMessageType})
		}

		o.send(d, &rpcserver.WrappedMsg{MsgType: message.CommitteePrepareMessageType})
		time.Sleep(50 * time.Millisecond)

		sc.mu.Lock()
		got := append([]string(nil), sc.got[d]...)
		sc.mu.Unlock()

		require.Contains(t, got, message.CommitteePrepareMessageType, "the vote is sent within 50 ms")
		require.Less(t, len(got), 400, "while most bulk messages are still queued")
		o.close()
	})

	t.Run("byte budget applies backpressure without losing messages", func(t *testing.T) {
		sc := &slowConn{got: map[nodetopo.NodeInfo][]string{}, delay: 50 * time.Microsecond}
		o := newOutboxes(network.NewConnHandler(sc))
		o.measureWait = true
		d := nodetopo.NodeInfo{ShardID: 0, NodeID: 1}
		payload := make([]byte, 1<<20)

		n := 3 * laneByteCap / len(payload)
		for i := range n {
			o.send(d, &rpcserver.WrappedMsg{MsgType: message.ReceiveTxsMessageType, Payload: payload})
			require.LessOrEqual(t, o.LaneBytes(d, message.ReceiveTxsMessageType), laneByteCap, "after %d", i)
		}

		peak, waits := o.stats()
		require.LessOrEqual(t, peak, laneByteCap)
		require.Positive(t, waits, "the producer waited for the lane to drain")
		require.Positive(t, o.blocked, "time spent waiting was accumulated")
		require.False(t, o.Room(d, message.ReceiveTxsMessageType, laneByteCap+1))

		o.close()
		require.Len(t, sc.got[d], n)
	})

	t.Run("dual-layer cluster end to end with asynchronous sends", func(t *testing.T) {
		asyncSendDefault = true
		defer func() { asyncSendDefault = false }()

		cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 2, 4, config.QuotaModePaper)
		cfg.DAG.BlockTiming = "poisson"
		cfg.DAG.CrossViaCommittee = true
		c := newCluster(t, cfg)

		for _, n := range c.nodes {
			require.NotNil(t, n.outbox)
		}

		v := runWorkload(t, c, 300, 2)
		for range 40 {
			c.step()
			time.Sleep(time.Millisecond)
			c.collectSupervisor(t, v)
		}

		for _, n := range c.nodes {
			require.Equal(t, c.nodes[n.lp.ShardID*4].ledger.rootHistory, n.ledger.rootHistory)
		}
	})
}

type concConn struct {
	mu        sync.Mutex
	cur, peak int
	n         int
	delay     time.Duration
}

func (c *concConn) ListenStart() error                      { return nil }
func (c *concConn) DrainMsgBuffer() []*rpcserver.WrappedMsg { return nil }
func (c *concConn) Close()                                  {}
func (c *concConn) SendMsg2Dest(_ context.Context, _ nodetopo.NodeInfo, _ *rpcserver.WrappedMsg) {
	c.mu.Lock()
	c.cur++
	c.peak = max(c.peak, c.cur)
	c.mu.Unlock()
	time.Sleep(c.delay)
	c.mu.Lock()
	c.cur--
	c.n++
	c.mu.Unlock()
}

func TestBulkFlowControl(t *testing.T) {
	t.Run("at most N concurrent bulk transfers over all destinations; control not limited", func(t *testing.T) {
		cc := &concConn{delay: 5 * time.Millisecond}
		o := newOutboxes(network.NewConnHandler(cc))
		o.setFlowControl(3, 0)

		for i := range 15 {
			d := nodetopo.NodeInfo{ShardID: 0, NodeID: int64(i + 1)}
			for range 4 {
				o.send(d, &rpcserver.WrappedMsg{MsgType: message.DAGBlockGossipMessageType, Payload: make([]byte, 100)})
			}
		}

		o.close()
		require.Equal(t, 60, cc.n)
		require.LessOrEqual(t, cc.peak, 3)
		require.Equal(t, 3, cc.peak, "the bound is reached under load")
	})

	t.Run("pacing limits the bulk byte rate", func(t *testing.T) {
		cc := &concConn{}
		o := newOutboxes(network.NewConnHandler(cc))
		o.setFlowControl(0, 1<<20) // 1 MiB/s, one second of burst

		start := time.Now()
		for i := range 4 {
			o.send(nodetopo.NodeInfo{ShardID: 0, NodeID: int64(i + 1)},
				&rpcserver.WrappedMsg{MsgType: message.DAGBlockGossipMessageType, Payload: make([]byte, 1<<19)})
		}

		o.close()
		require.Equal(t, 4, cc.n)
		require.GreaterOrEqual(t, time.Since(start), 900*time.Millisecond, "2 MiB at 1 MiB/s after a 1 MiB burst")
	})
}

type gateConn struct {
	mu      sync.Mutex
	started chan string
	release chan struct{}
	sent    []string
	cur     int
	peak    int
}

func (c *gateConn) ListenStart() error                      { return nil }
func (c *gateConn) DrainMsgBuffer() []*rpcserver.WrappedMsg { return nil }
func (c *gateConn) Close()                                  {}
func (c *gateConn) SendMsg2Dest(_ context.Context, _ nodetopo.NodeInfo, m *rpcserver.WrappedMsg) {
	c.mu.Lock()
	c.cur++
	c.peak = max(c.peak, c.cur)
	c.mu.Unlock()

	if c.started != nil {
		c.started <- m.GetMsgType()
	}
	if c.release != nil {
		<-c.release
	}

	c.mu.Lock()
	c.cur--
	c.sent = append(c.sent, m.GetMsgType())
	c.mu.Unlock()
}

func TestOutboxInflightDedup(t *testing.T) {
	gc := &gateConn{started: make(chan string, 10), release: make(chan struct{})}
	o := newOutboxes(network.NewConnHandler(gc))
	d1 := nodetopo.NodeInfo{ShardID: 1, NodeID: 0}
	d2 := nodetopo.NodeInfo{ShardID: 2, NodeID: 0}

	k1 := outboxDedupKey{dest: d1, shard: 5, id: 13, set: true}
	k2 := outboxDedupKey{dest: d2, shard: 5, id: 13, set: true}
	k3 := outboxDedupKey{dest: d1, shard: 5, id: 14, set: true}
	msg := &rpcserver.WrappedMsg{MsgType: message.CrossReportMessageType, Payload: make([]byte, 64)}

	require.True(t, o.sendDedup(d1, msg, k1), "first send admitted")
	require.Equal(t, message.CrossReportMessageType, <-gc.started)

	// While k1 is mid-RPC, duplicate for same (dest, src, batch) is skipped, while other dest/batch pass.
	require.True(t, o.hasInflight(k1))
	require.False(t, o.sendDedup(d1, msg, k1), "duplicate in-flight send skipped")
	require.True(t, o.sendDedup(d2, msg, k2), "other destination admitted")
	require.True(t, o.sendDedup(d1, msg, k3), "other batch id admitted")

	// Unblock all sends; once k1 finishes, genuine retry is immediately admitted.
	close(gc.release)
	require.Eventually(t, func() bool { return !o.hasInflight(k1) }, time.Second, 5*time.Millisecond)
	require.True(t, o.sendDedup(d1, msg, k1), "genuine retry after completion admitted")

	o.close()
	require.Len(t, gc.sent, 4)
}

func TestOutboxBulkSplit(t *testing.T) {
	t.Run("consensus-bulk bypasses data-bulk backlog to same destination and isolates LaneBytes", func(t *testing.T) {
		sc := &slowConn{got: map[nodetopo.NodeInfo][]string{}, delay: time.Millisecond}
		o := newOutboxes(network.NewConnHandler(sc))
		o.splitBulk = true
		o.setFlowControl(4, 0)
		d := nodetopo.NodeInfo{ShardID: 5, NodeID: 1}

		payload := make([]byte, 1024)
		for range 200 {
			o.send(d, &rpcserver.WrappedMsg{MsgType: message.ReceiveTxsMessageType, Payload: payload})
		}

		require.Positive(t, o.LaneBytes(d, message.ReceiveTxsMessageType))
		require.Zero(t, o.LaneBytes(d, message.CrossReportMessageType))
		require.Zero(t, o.LaneBytes(d, message.DAGBlockGossipMessageType))

		o.send(d, &rpcserver.WrappedMsg{MsgType: message.CrossReportMessageType, Payload: payload})
		o.send(d, &rpcserver.WrappedMsg{MsgType: message.DAGBlockGossipMessageType, Payload: payload})

		require.Eventually(t, func() bool {
			sc.mu.Lock()
			defer sc.mu.Unlock()
			var haveReport, haveGossip bool
			for _, mt := range sc.got[d] {
				if mt == message.CrossReportMessageType {
					haveReport = true
				}
				if mt == message.DAGBlockGossipMessageType {
					haveGossip = true
				}
			}
			return haveReport && haveGossip
		}, 100*time.Millisecond, 2*time.Millisecond, "consensus-bulk messages overtake 200 queued ReceiveTxs")

		sc.mu.Lock()
		sentSoFar := len(sc.got[d])
		sc.mu.Unlock()
		require.Less(t, sentSoFar, 150, "consensus-bulk delivered well before data-bulk drained")

		o.close()
		require.Len(t, sc.got[d], 202)
	})

	t.Run("bounded total concurrency with consensus priority and reserved data slot anti-starvation", func(t *testing.T) {
		// Direct deterministic test of bulkSlotPool at limit=4 (3 consensus + 1 data under contention)
		// and limit=1 (streak-bounded anti-starvation).
		pool := &bulkSlotPool{limit: 4}
		for range 4 {
			pool.acquire(laneConsensusBulk)
		}

		cDone := make(chan int, 10)
		dDone := make(chan int, 10)
		for i := range 6 {
			go func(idx int) {
				pool.acquire(laneConsensusBulk)
				cDone <- idx
			}(i)
		}
		for i := range 3 {
			go func(idx int) {
				pool.acquire(laneDataBulk)
				dDone <- idx
			}(i)
		}

		require.Eventually(t, func() bool {
			pool.mu.Lock()
			defer pool.mu.Unlock()
			return len(pool.consensusWaiters) == 6 && len(pool.dataWaiters) == 3
		}, time.Second, time.Millisecond)

		// First release while activeData == 0 must wake a data waiter (reserved 1 slot).
		pool.release(laneConsensusBulk)
		select {
		case <-dDone:
		case <-time.After(time.Second):
			t.Fatal("data waiter was starved when activeData == 0")
		}

		// Next release while activeData == 1 must prioritize consensus waiter over remaining data waiters.
		pool.release(laneConsensusBulk)
		select {
		case <-cDone:
		case <-time.After(time.Second):
			t.Fatal("consensus waiter was not prioritized while data held a slot")
		}

		// Release the data slot -> activeData drops to 0 -> next data waiter gets the reserved slot.
		pool.release(laneDataBulk)
		select {
		case <-dDone:
		case <-time.After(time.Second):
			t.Fatal("second data waiter did not get reserved slot")
		}

		// Drain remaining slots cleanly.
		for range 10 {
			pool.mu.Lock()
			ac, ad := pool.activeConsensus, pool.activeData
			require.LessOrEqual(t, ac+ad, 4)
			pool.mu.Unlock()
			if ac > 0 {
				pool.release(laneConsensusBulk)
			} else if ad > 0 {
				pool.release(laneDataBulk)
			}
		}

		// Limit == 1 streak anti-starvation check.
		p1 := &bulkSlotPool{limit: 1}
		p1.acquire(laneConsensusBulk)
		c1 := make(chan struct{}, 5)
		d1 := make(chan struct{}, 1)
		for range 5 {
			go func() {
				p1.acquire(laneConsensusBulk)
				c1 <- struct{}{}
			}()
		}
		go func() {
			p1.acquire(laneDataBulk)
			d1 <- struct{}{}
		}()
		require.Eventually(t, func() bool {
			p1.mu.Lock()
			defer p1.mu.Unlock()
			return len(p1.consensusWaiters) == 5 && len(p1.dataWaiters) == 1
		}, time.Second, time.Millisecond)

		// Release up to maxSingleSlotConsensusStreak times: data must wake without starvation.
		dataWoke := false
		for range maxSingleSlotConsensusStreak + 1 {
			p1.release(laneConsensusBulk)
			select {
			case <-d1:
				dataWoke = true
			case <-c1:
			case <-time.After(time.Second):
				t.Fatal("waiter hung at limit=1")
			}
			if dataWoke {
				break
			}
		}
		require.True(t, dataWoke, "data waiter must not starve at limit=1")
	})

	t.Run("end-to-end split outbox enforces BulkSendConcurrency bound under mixed load", func(t *testing.T) {
		cc := &concConn{delay: 3 * time.Millisecond}
		o := newOutboxes(network.NewConnHandler(cc))
		o.splitBulk = true
		o.setFlowControl(4, 0)

		for i := range 12 {
			d := nodetopo.NodeInfo{ShardID: 0, NodeID: int64(i + 1)}
			for range 3 {
				o.send(d, &rpcserver.WrappedMsg{MsgType: message.ReceiveTxsMessageType, Payload: make([]byte, 128)})
				o.send(d, &rpcserver.WrappedMsg{MsgType: message.CrossReportMessageType, Payload: make([]byte, 128)})
			}
		}

		o.close()
		require.Equal(t, 72, cc.n)
		require.LessOrEqual(t, cc.peak, 4)
		require.Equal(t, 4, cc.peak)
	})
}
