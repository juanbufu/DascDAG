package shaper

import (
	"context"
	"log/slog"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

const (
	// DefaultNodeConstraintFlushTimeout bounds how long Close waits to drain queued packets.
	DefaultNodeConstraintFlushTimeout = 15 * time.Second
	// DefaultMaxLinkQueueMsgs bounds per-destination queued packets before smooth backpressure.
	DefaultMaxLinkQueueMsgs = 4096
	// DefaultMaxLinkQueueBytes bounds per-destination queued bytes before smooth backpressure.
	DefaultMaxLinkQueueBytes = 64 << 20
)

// NodeConstraintOption customizes a NodeConstrainedP2PConn.
type NodeConstraintOption func(*NodeConstrainedP2PConn)

// WithNodeConstraintFlushTimeout sets how long Close waits for in-flight packets to drain.
func WithNodeConstraintFlushTimeout(d time.Duration) NodeConstraintOption {
	return func(c *NodeConstrainedP2PConn) {
		if d > 0 {
			c.flushTimeout = d
		}
	}
}

// WithMaxLinkQueue configures the per-destination bounded queue limits (msgs and bytes).
func WithMaxLinkQueue(maxMsgs, maxBytes int) NodeConstraintOption {
	return func(c *NodeConstrainedP2PConn) {
		if maxMsgs > 0 {
			c.maxLinkQueueMsgs = maxMsgs
		}
		if maxBytes > 0 {
			c.maxLinkQueueBytes = maxBytes
		}
	}
}

// WithSameHostMap marks destinations that reside on the same physical host as self (for diagnostics;
// rate limiting and one-way delay apply identically to both same-host and cross-host peers).
func WithSameHostMap(m map[nodetopo.NodeInfo]bool) NodeConstraintOption {
	return func(c *NodeConstrainedP2PConn) {
		if len(m) == 0 {
			return
		}

		cp := make(map[nodetopo.NodeInfo]bool, len(m))
		for k, v := range m {
			cp[k] = v
		}

		c.sameHost = cp
	}
}

// BuildSameHostMap builds a map marking every peer (dest != self) whose IP address matches self's IP.
func BuildSameHostMap(self nodetopo.NodeInfo, info2Host map[nodetopo.NodeInfo]string) map[nodetopo.NodeInfo]bool {
	hostOf := func(addr string) string {
		h, _, err := net.SplitHostPort(addr)
		if err != nil {
			return strings.TrimSpace(addr)
		}

		return h
	}

	selfAddr, ok := info2Host[self]
	if !ok {
		return nil
	}

	selfHost := hostOf(selfAddr)
	if selfHost == "" {
		return nil
	}

	out := make(map[nodetopo.NodeInfo]bool)
	for node, addr := range info2Host {
		if node == self || node.ShardID == nodetopo.SupervisorShardID || node.ShardID == nodetopo.InjectorShardID {
			continue
		}

		if hostOf(addr) == selfHost {
			out[node] = true
		}
	}

	return out
}

// NodeConstraintStats summarizes observed traffic, RPC outcomes, and timing enforced by NodeConstrainedP2PConn.
type NodeConstraintStats struct {
	TotalSentBytes   int64
	TotalSentMsgs    int64
	RPCOkMsgs        int64
	RPCOkBytes       int64
	RPCFailMsgs      int64
	RPCFailBytes     int64
	RecvMsgs         int64
	RecvBytes        int64
	DroppedOnClose   int64
	SameHostBytes    int64
	SameHostMsgs     int64
	CrossHostBytes   int64
	CrossHostMsgs    int64
	SupervisorBytes  int64
	SupervisorMsgs   int64
	ActiveDurationMs float64
	MeanActiveMbps   float64
	Peak1sBytes      int64
	Peak1sMbps       float64
	Peak5sMbps       float64
	SerBusyPct       float64
	SerWaitMeanMs    float64
	SerWaitMaxMs     float64
	PropDelayMeanMs  float64
	PropDelayMinMs   float64
	PropDelayMaxMs   float64
	E2EDelayMeanMs   float64
	E2EDelayMaxMs    float64
}

type nodePacket struct {
	ctx        context.Context
	msg        *rpcserver.WrappedMsg
	size       int
	enqueuedAt time.Time
	txDone     time.Time
	serDur     time.Duration
	deliverAt  time.Time
	onDone     func()
}

type nodeLink struct {
	dest        nodetopo.NodeInfo
	mu          sync.Mutex
	spaceCond   *sync.Cond
	queue       []nodePacket
	queuedBytes int
	closed      bool
	notify      chan struct{}
	lastDeliver time.Time
}

// NodeConstrainedP2PConn enforces a unified per-logical-node shared egress bandwidth limit and
// fixed one-way propagation delay across ALL outgoing destinations (dest != self), including
// same-host logical peers.
//
// Model (single shared egress NIC per logical node + pipelined per-destination FIFO propagation):
//
//	txStart_i   = max(enqueue_i, nodeTxDone)                         (shared across ALL destinations)
//	txDone_i    = txStart_i + size_i / egressBytesPerSec             (shared node egress cap)
//	deliverAt_i = max(txDone_i + oneWayDelay, link[dest].lastDeliver) (pipelined + strict per-dest FIFO)
//
// Each packet is enqueued onto its destination FIFO queue atomically with its egress reservation
// (eliminating concurrent wakeup reordering), bounded by per-destination queue capacity with smooth
// backpressure, and accounted for only AFTER the underlying transport send returns.
type NodeConstrainedP2PConn struct {
	inner             network.P2PConn
	self              nodetopo.NodeInfo
	cfg               config.NetworkCfg
	enabled           bool
	egressBytesPerSec float64
	oneWayDelay       time.Duration
	start             time.Time
	sameHost          map[nodetopo.NodeInfo]bool

	maxLinkQueueMsgs  int
	maxLinkQueueBytes int

	egressMu     sync.Mutex
	egressTxDone time.Time

	mu             sync.Mutex
	links          map[nodetopo.NodeInfo]*nodeLink
	closed         bool
	stopCh         chan struct{}
	wg             sync.WaitGroup
	inFlight       atomic.Int64
	droppedOnClose atomic.Int64
	recvMsgs       atomic.Int64
	recvBytes      atomic.Int64
	flushTimeout   time.Duration

	statsMu         sync.Mutex
	totalSentBytes  int64
	totalSentMsgs   int64
	rpcOkMsgs       int64
	rpcOkBytes      int64
	rpcFailMsgs     int64
	rpcFailBytes    int64
	sameHostBytes   int64
	sameHostMsgs    int64
	crossHostBytes  int64
	crossHostMsgs   int64
	supervisorBytes int64
	supervisorMsgs  int64
	firstEnqueuedAt time.Time
	lastDeliveredAt time.Time
	buckets         map[int64]int64
	serDurSumNs     int64
	serWaitSumNs    int64
	serWaitMaxNs    int64
	propDelaySumNs  int64
	propDelayMinNs  int64
	propDelayMaxNs  int64
	e2eDelaySumNs   int64
	e2eDelayMaxNs   int64
}

// WrapNodeConstraint returns inner unchanged when the node network constraint is disabled
// (zero overhead), otherwise a NodeConstrainedP2PConn wrapping inner.
func WrapNodeConstraint(
	inner network.P2PConn,
	self nodetopo.NodeInfo,
	cfg config.NetworkCfg,
	opts ...NodeConstraintOption,
) network.P2PConn {
	if !cfg.NodeConstraintActive() {
		return inner
	}

	return NewNodeConstraint(inner, self, cfg, opts...)
}

// NewNodeConstraint constructs a NodeConstrainedP2PConn. When cfg.NodeConstraintActive() is false,
// every send is delegated synchronously to inner with no worker goroutines started.
func NewNodeConstraint(
	inner network.P2PConn,
	self nodetopo.NodeInfo,
	cfg config.NetworkCfg,
	opts ...NodeConstraintOption,
) *NodeConstrainedP2PConn {
	c := &NodeConstrainedP2PConn{
		inner:             inner,
		self:              self,
		cfg:               cfg,
		enabled:           cfg.NodeConstraintActive(),
		egressBytesPerSec: cfg.NodeEgressMbps * 1e6 / 8,
		oneWayDelay:       time.Duration(max(cfg.NodeOneWayDelayMs, 0)) * time.Millisecond,
		start:             time.Now(),
		maxLinkQueueMsgs:  DefaultMaxLinkQueueMsgs,
		maxLinkQueueBytes: DefaultMaxLinkQueueBytes,
		links:             make(map[nodetopo.NodeInfo]*nodeLink),
		stopCh:            make(chan struct{}),
		flushTimeout:      DefaultNodeConstraintFlushTimeout,
		buckets:           make(map[int64]int64),
		propDelayMinNs:    math.MaxInt64,
	}
	for _, opt := range opts {
		opt(c)
	}

	return c
}

// ListenStart delegates to the inner connection.
func (c *NodeConstrainedP2PConn) ListenStart() error {
	return c.inner.ListenStart()
}

// DrainMsgBuffer drains received messages from inner and updates receiver-side message/byte counters.
func (c *NodeConstrainedP2PConn) DrainMsgBuffer() []*rpcserver.WrappedMsg {
	msgs := c.inner.DrainMsgBuffer()
	if c.enabled && len(msgs) > 0 {
		var b int64
		for _, m := range msgs {
			b += int64(payloadSize(m))
		}
		c.recvMsgs.Add(int64(len(msgs)))
		c.recvBytes.Add(b)
	}

	return msgs
}

// SendMsg2Dest atomically reserves shared egress serialization and appends to dest's bounded FIFO
// queue (preserving strict per-destination FIFO order across concurrent callers), then paces the
// caller synchronously until serialization finishes. Self-sends and disabled configs bypass directly.
func (c *NodeConstrainedP2PConn) SendMsg2Dest(
	ctx context.Context,
	dest nodetopo.NodeInfo,
	msg *rpcserver.WrappedMsg,
) {
	if !c.enabled || dest == c.self {
		c.inner.SendMsg2Dest(ctx, dest, msg)
		return
	}

	l := c.getLinkAndReserve(dest)
	if l == nil {
		slog.Debug("node network constraint is closed, message dropped", "dest", dest, "type", msg.GetMsgType())
		return
	}

	size := payloadSize(msg)

	l.mu.Lock()
	for !l.closed && len(l.queue) > 0 && (len(l.queue) >= c.maxLinkQueueMsgs || l.queuedBytes+size > c.maxLinkQueueBytes) {
		l.spaceCond.Wait()
	}

	if l.closed {
		l.mu.Unlock()
		c.inFlight.Add(-1)
		return
	}

	// Atomically reserve the shared egress clock and append to l.queue while holding l.mu
	// (lock order: l.mu -> egressMu; runLink never acquires egressMu, so deadlock is impossible).
	enqueuedAt := time.Now()
	txDone, serDur := c.reserveEgress(enqueuedAt, size)

	var onDone func()
	if sc := network.SendCompletionFromContext(ctx); sc != nil && sc.Take() {
		onDone = sc.Done
	}

	p := nodePacket{
		ctx:        context.WithoutCancel(ctx),
		msg:        msg,
		size:       size,
		enqueuedAt: enqueuedAt,
		txDone:     txDone,
		serDur:     serDur,
		deliverAt:  txDone.Add(c.oneWayDelay),
		onDone:     onDone,
	}

	l.queue = append(l.queue, p)
	l.queuedBytes += size
	l.mu.Unlock()

	select {
	case l.notify <- struct{}{}:
	default:
	}

	// Pace caller synchronously to mirror NIC serialization backpressure.
	// runLink already owns the packet and its inFlight slot.
	c.sleepUntil(txDone)
}

// Close stops accepting new messages, wakes any backpressured producers, waits up to flushTimeout
// for all already-enqueued packets to finish draining, stops delivery workers, logs the diagnostic
// summary, and closes the inner connection.
func (c *NodeConstrainedP2PConn) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}

	c.closed = true
	links := make([]*nodeLink, 0, len(c.links))
	for _, l := range c.links {
		links = append(links, l)
	}
	c.mu.Unlock()

	for _, l := range links {
		l.mu.Lock()
		l.closed = true
		l.spaceCond.Broadcast()
		l.mu.Unlock()
	}

	deadline := time.Now().Add(c.flushTimeout)
	for c.inFlight.Load() > 0 && time.Now().Before(deadline) {
		time.Sleep(flushPollInterval)
	}

	if n := c.inFlight.Load(); n > 0 {
		c.droppedOnClose.Store(n)
		slog.Warn("node network constraint closed with undelivered messages", "count", n)
	}

	close(c.stopCh)
	c.wg.Wait()

	// Release any completion callbacks still waiting in unpopped link queues after flushTimeout.
	for _, l := range links {
		l.mu.Lock()
		remaining := l.queue
		l.queue = nil
		l.queuedBytes = 0
		l.mu.Unlock()
		for _, p := range remaining {
			if p.onDone != nil {
				p.onDone()
			}
		}
	}

	if c.enabled {
		c.logSummary()
	}

	c.inner.Close()
}

// SnapshotStats returns a point-in-time snapshot of observed egress, RPC outcomes, receive counts, and timing.
func (c *NodeConstrainedP2PConn) SnapshotStats() NodeConstraintStats {
	c.statsMu.Lock()
	defer c.statsMu.Unlock()

	st := NodeConstraintStats{
		TotalSentBytes:  c.totalSentBytes,
		TotalSentMsgs:   c.totalSentMsgs,
		RPCOkMsgs:       c.rpcOkMsgs,
		RPCOkBytes:      c.rpcOkBytes,
		RPCFailMsgs:     c.rpcFailMsgs,
		RPCFailBytes:    c.rpcFailBytes,
		RecvMsgs:        c.recvMsgs.Load(),
		RecvBytes:       c.recvBytes.Load(),
		DroppedOnClose:  c.droppedOnClose.Load(),
		SameHostBytes:   c.sameHostBytes,
		SameHostMsgs:    c.sameHostMsgs,
		CrossHostBytes:  c.crossHostBytes,
		CrossHostMsgs:   c.crossHostMsgs,
		SupervisorBytes: c.supervisorBytes,
		SupervisorMsgs:  c.supervisorMsgs,
	}

	if c.totalSentMsgs == 0 {
		return st
	}

	activeDur := c.lastDeliveredAt.Sub(c.firstEnqueuedAt)
	if activeDur < time.Millisecond {
		activeDur = time.Millisecond
	}

	activeSec := activeDur.Seconds()
	st.ActiveDurationMs = activeSec * 1e3
	st.MeanActiveMbps = float64(c.totalSentBytes) * 8 / activeSec / 1e6
	st.SerBusyPct = float64(c.serDurSumNs) / float64(activeDur.Nanoseconds()) * 100
	st.SerWaitMeanMs = float64(c.serWaitSumNs) / float64(c.totalSentMsgs) / 1e6
	st.SerWaitMaxMs = float64(c.serWaitMaxNs) / 1e6
	st.PropDelayMeanMs = float64(c.propDelaySumNs) / float64(c.totalSentMsgs) / 1e6
	st.PropDelayMinMs = float64(c.propDelayMinNs) / 1e6
	st.PropDelayMaxMs = float64(c.propDelayMaxNs) / 1e6
	st.E2EDelayMeanMs = float64(c.e2eDelaySumNs) / float64(c.totalSentMsgs) / 1e6
	st.E2EDelayMaxMs = float64(c.e2eDelayMaxNs) / 1e6

	minSec, maxSec := int64(math.MaxInt64), int64(math.MinInt64)
	for sec, b := range c.buckets {
		if sec < minSec {
			minSec = sec
		}
		if sec > maxSec {
			maxSec = sec
		}
		if b > st.Peak1sBytes {
			st.Peak1sBytes = b
		}
	}

	st.Peak1sMbps = float64(st.Peak1sBytes) * 8 / 1e6

	if minSec <= maxSec {
		span := maxSec - minSec + 1
		if span < 5 {
			denom := math.Max(activeSec, 1.0)
			st.Peak5sMbps = float64(c.totalSentBytes) * 8 / denom / 1e6
		} else {
			var peak5 int64
			for s := minSec; s <= maxSec-4; s++ {
				var sum int64
				for k := int64(0); k < 5; k++ {
					sum += c.buckets[s+k]
				}
				if sum > peak5 {
					peak5 = sum
				}
			}
			st.Peak5sMbps = float64(peak5) * 8 / (5.0 * 1e6)
		}
	}

	return st
}

func (c *NodeConstrainedP2PConn) logSummary() {
	st := c.SnapshotStats()
	slog.Info("node network constraint summary",
		"shard", c.self.ShardID,
		"node", c.self.NodeID,
		"cap_mbps", c.cfg.NodeEgressMbps,
		"delay_ms", c.cfg.NodeOneWayDelayMs,
		"total_sent_bytes", st.TotalSentBytes,
		"total_sent_msgs", st.TotalSentMsgs,
		"rpc_ok_msgs", st.RPCOkMsgs,
		"rpc_ok_bytes", st.RPCOkBytes,
		"rpc_fail_msgs", st.RPCFailMsgs,
		"rpc_fail_bytes", st.RPCFailBytes,
		"recv_msgs", st.RecvMsgs,
		"recv_bytes", st.RecvBytes,
		"dropped_on_close", st.DroppedOnClose,
		"same_host_bytes", st.SameHostBytes,
		"same_host_msgs", st.SameHostMsgs,
		"cross_host_bytes", st.CrossHostBytes,
		"cross_host_msgs", st.CrossHostMsgs,
		"supervisor_bytes", st.SupervisorBytes,
		"supervisor_msgs", st.SupervisorMsgs,
		"active_duration_ms", math.Round(st.ActiveDurationMs*10)/10,
		"mean_active_mbps", math.Round(st.MeanActiveMbps*1000)/1000,
		"peak_1s_bytes", st.Peak1sBytes,
		"peak_1s_mbps", math.Round(st.Peak1sMbps*1000)/1000,
		"peak_5s_mbps", math.Round(st.Peak5sMbps*1000)/1000,
		"ser_busy_pct", math.Round(st.SerBusyPct*100)/100,
		"ser_wait_mean_ms", math.Round(st.SerWaitMeanMs*100)/100,
		"ser_wait_max_ms", math.Round(st.SerWaitMaxMs*100)/100,
		"prop_delay_mean_ms", math.Round(st.PropDelayMeanMs*100)/100,
		"prop_delay_min_ms", math.Round(st.PropDelayMinMs*100)/100,
		"prop_delay_max_ms", math.Round(st.PropDelayMaxMs*100)/100,
		"e2e_delay_mean_ms", math.Round(st.E2EDelayMeanMs*100)/100,
		"e2e_delay_max_ms", math.Round(st.E2EDelayMaxMs*100)/100,
	)
}

func (c *NodeConstrainedP2PConn) reserveEgress(enqueuedAt time.Time, size int) (time.Time, time.Duration) {
	if c.egressBytesPerSec <= 0 || size <= 0 {
		return enqueuedAt, 0
	}

	serDur := time.Duration(math.Ceil(float64(size) * float64(time.Second) / c.egressBytesPerSec))

	c.egressMu.Lock()
	txStart := enqueuedAt
	if c.egressTxDone.After(txStart) {
		txStart = c.egressTxDone
	}
	txDone := txStart.Add(serDur)
	c.egressTxDone = txDone
	c.egressMu.Unlock()

	return txDone, serDur
}

func (c *NodeConstrainedP2PConn) getLinkAndReserve(dest nodetopo.NodeInfo) *nodeLink {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil
	}

	c.inFlight.Add(1)

	if l, ok := c.links[dest]; ok {
		return l
	}

	l := &nodeLink{
		dest:   dest,
		notify: make(chan struct{}, 1),
	}
	l.spaceCond = sync.NewCond(&l.mu)
	c.links[dest] = l

	c.wg.Add(1)

	go c.runLink(l)

	return l
}

func (c *NodeConstrainedP2PConn) runLink(l *nodeLink) {
	defer c.wg.Done()

	checked, hasChecked := c.inner.(network.CheckedSender)

	for {
		select {
		case <-c.stopCh:
			return
		case <-l.notify:
		}

		for {
			p, ok := l.pop()
			if !ok {
				break
			}

			deliverAt := p.deliverAt
			if l.lastDeliver.After(deliverAt) {
				deliverAt = l.lastDeliver
			}
			l.lastDeliver = deliverAt

			if !c.sleepUntil(deliverAt) {
				if p.onDone != nil {
					p.onDone()
				}
				c.inFlight.Add(-1)
				return
			}

			preSendAt := time.Now()

			var sendErr error
			if hasChecked {
				sendErr = checked.SendMsg2DestErr(p.ctx, l.dest, p.msg)
			} else {
				c.inner.SendMsg2Dest(p.ctx, l.dest, p.msg)
			}

			// Account strictly AFTER the underlying transport send returns, then signal completion.
			c.recordDelivered(l.dest, p, preSendAt, time.Now(), sendErr)
			if p.onDone != nil {
				p.onDone()
			}
			c.inFlight.Add(-1)
		}
	}
}

func (c *NodeConstrainedP2PConn) recordDelivered(
	dest nodetopo.NodeInfo,
	p nodePacket,
	preSendAt time.Time,
	completedAt time.Time,
	sendErr error,
) {
	c.statsMu.Lock()
	defer c.statsMu.Unlock()

	sz := int64(p.size)
	c.totalSentBytes += sz
	c.totalSentMsgs++

	if sendErr == nil {
		c.rpcOkMsgs++
		c.rpcOkBytes += sz
	} else {
		c.rpcFailMsgs++
		c.rpcFailBytes += sz
	}

	switch {
	case dest.ShardID == nodetopo.SupervisorShardID:
		c.supervisorBytes += sz
		c.supervisorMsgs++
	case c.sameHost[dest]:
		c.sameHostBytes += sz
		c.sameHostMsgs++
	default:
		c.crossHostBytes += sz
		c.crossHostMsgs++
	}

	if c.firstEnqueuedAt.IsZero() || p.enqueuedAt.Before(c.firstEnqueuedAt) {
		c.firstEnqueuedAt = p.enqueuedAt
	}
	if completedAt.After(c.lastDeliveredAt) {
		c.lastDeliveredAt = completedAt
	}

	sec := int64(preSendAt.Sub(c.start) / time.Second)
	if sec < 0 {
		sec = 0
	}
	c.buckets[sec] += sz

	c.serDurSumNs += p.serDur.Nanoseconds()

	serWaitNs := max(p.txDone.Sub(p.enqueuedAt).Nanoseconds(), int64(0))
	c.serWaitSumNs += serWaitNs
	if serWaitNs > c.serWaitMaxNs {
		c.serWaitMaxNs = serWaitNs
	}

	propNs := max(preSendAt.Sub(p.txDone).Nanoseconds(), int64(0))
	c.propDelaySumNs += propNs
	if propNs < c.propDelayMinNs {
		c.propDelayMinNs = propNs
	}
	if propNs > c.propDelayMaxNs {
		c.propDelayMaxNs = propNs
	}

	e2eNs := max(preSendAt.Sub(p.enqueuedAt).Nanoseconds(), int64(0))
	c.e2eDelaySumNs += e2eNs
	if e2eNs > c.e2eDelayMaxNs {
		c.e2eDelayMaxNs = e2eNs
	}
}

func (l *nodeLink) pop() (nodePacket, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.queue) == 0 {
		return nodePacket{}, false
	}

	p := l.queue[0]
	l.queue[0] = nodePacket{}
	l.queue = l.queue[1:]
	l.queuedBytes -= p.size
	if l.queuedBytes < 0 {
		l.queuedBytes = 0
	}
	l.spaceCond.Broadcast()

	return p, true
}

func (c *NodeConstrainedP2PConn) sleepUntil(t time.Time) bool {
	d := time.Until(t)
	if d <= 0 {
		select {
		case <-c.stopCh:
			return false
		default:
			return true
		}
	}

	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-c.stopCh:
		return false
	case <-timer.C:
		return true
	}
}
