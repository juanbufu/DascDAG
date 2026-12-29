// Package shaper provides a network.P2PConn decorator that emulates link latency, jitter,
// scheduled latency spikes and per-link bandwidth, so that every consensus protocol (PBFT
// baselines and the dual-layer DAG protocols) runs under identical network conditions.
//
// Units:
//   - NetworkCfg.Latency, NetworkCfg.LatencyJitterMs, NetworkCfg.SpikeLatencyMs: milliseconds.
//   - NetworkCfg.Bandwidth: bytes per second, per directed link (self -> dest).
//   - NetworkCfg.SpikeStartSec, NetworkCfg.SpikeDurationSec: seconds, relative to the shaper start time.
//
// Link model (per directed link self -> dest, FIFO):
//
//	txStart_i   = max(enqueue_i, txDone_{i-1})
//	txDone_i    = txStart_i + payloadBytes_i / bandwidth                  (serialization, sequential)
//	deliverAt_i = max(txDone_i + effectiveLatency(enqueue_i), deliverAt_{i-1})   (propagation, pipelined)
//
// effectiveLatency(t) = Latency + U[0, LatencyJitterMs] + (SpikeLatencyMs if t is inside the spike window).
// Serialization delays queue up behind each other (bandwidth contention), while propagation latency
// is pipelined like on a real link, and the max() keeps per-link FIFO order even with jitter.
// Each destination has its own worker, so a slow link never blocks the sender or other links.
package shaper

import (
	"context"
	"hash/fnv"
	"log/slog"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// ShapedP2PConn decorates a network.P2PConn with network shaping.
type ShapedP2PConn struct {
	inner   network.P2PConn
	self    nodetopo.NodeInfo
	cfg     config.NetworkCfg
	enabled bool
	start   time.Time

	mu     sync.Mutex
	links  map[nodetopo.NodeInfo]*link
	closed bool
	stopCh chan struct{}
	wg     sync.WaitGroup
	// inFlight counts enqueued packets not yet handed to the inner connection.
	inFlight atomic.Int64
	// flushTimeout bounds how long Close waits for in-flight packets.
	flushTimeout time.Duration
}

// DefaultFlushTimeout is the default upper bound of the Close flush.
const DefaultFlushTimeout = 5 * time.Second

// WithFlushTimeout sets how long Close waits for in-flight packets to be delivered.
func WithFlushTimeout(d time.Duration) Option {
	return func(s *ShapedP2PConn) { s.flushTimeout = d }
}

// Option customizes a ShapedP2PConn.
type Option func(*ShapedP2PConn)

// WithStartTime sets the reference time of the spike window (default: construction time).
func WithStartTime(t time.Time) Option {
	return func(s *ShapedP2PConn) { s.start = t }
}

type packet struct {
	ctx        context.Context
	msg        *rpcserver.WrappedMsg
	enqueuedAt time.Time
}

// link is the FIFO delivery queue of one directed link. The queue is unbounded so that
// SendMsg2Dest never blocks the caller; the worker goroutine owns txDone/lastDeliver/rng.
type link struct {
	dest nodetopo.NodeInfo

	mu     sync.Mutex
	queue  []packet
	notify chan struct{}

	txDone      time.Time
	lastDeliver time.Time
	rng         *rand.Rand
}

// Wrap returns inner unchanged when no shaping parameter is active (zero overhead),
// otherwise a ShapedP2PConn wrapping inner.
func Wrap(inner network.P2PConn, self nodetopo.NodeInfo, cfg config.NetworkCfg, opts ...Option) network.P2PConn {
	if !cfg.ShapingEnabled() {
		return inner
	}

	return New(inner, self, cfg, opts...)
}

// New creates a ShapedP2PConn. When no shaping parameter is active, every send is delegated
// directly to inner.
func New(inner network.P2PConn, self nodetopo.NodeInfo, cfg config.NetworkCfg, opts ...Option) *ShapedP2PConn {
	s := &ShapedP2PConn{
		inner:   inner,
		self:    self,
		cfg:     cfg,
		enabled: cfg.ShapingEnabled(),
		start:   time.Now(),
		links:   make(map[nodetopo.NodeInfo]*link),
		stopCh:  make(chan struct{}),

		flushTimeout: DefaultFlushTimeout,
	}
	for _, opt := range opts {
		opt(s)
	}

	return s
}

// ListenStart delegates to the inner connection.
func (s *ShapedP2PConn) ListenStart() error {
	return s.inner.ListenStart()
}

// DrainMsgBuffer delegates to the inner connection.
func (s *ShapedP2PConn) DrainMsgBuffer() []*rpcserver.WrappedMsg {
	return s.inner.DrainMsgBuffer()
}

// SendMsg2Dest enqueues msg on the link to dest and returns immediately when shaping is active.
// Self-sends and unshaped configs are delivered synchronously by the inner connection.
func (s *ShapedP2PConn) SendMsg2Dest(ctx context.Context, dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) {
	if !s.enabled || dest == s.self {
		s.inner.SendMsg2Dest(ctx, dest, msg)
		return
	}

	// The in-flight slot is reserved under s.mu together with the closed check, so a concurrent
	// Close either rejects this message or waits for its delivery (it can never observe
	// inFlight == 0 between the check and the reservation).
	l := s.getLinkAndReserve(dest)
	if l == nil {
		slog.Debug("shaper is closed, message dropped", "dest", dest, "type", msg.GetMsgType())
		return
	}

	l.mu.Lock()
	// The caller may cancel ctx right after this call returns, so detach the cancellation.
	l.queue = append(l.queue, packet{ctx: context.WithoutCancel(ctx), msg: msg, enqueuedAt: time.Now()})
	l.mu.Unlock()

	select {
	case l.notify <- struct{}{}:
	default:
	}
}

// Close stops accepting new messages, waits (at most flushTimeout) until the messages already
// in flight are delivered with their shaped delays, then stops all link workers and closes the
// inner connection. Flushing matters for final messages such as the supervisor's stop signal,
// which is broadcast right before Close.
func (s *ShapedP2PConn) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}

	s.closed = true
	s.mu.Unlock()

	deadline := time.Now().Add(s.flushTimeout)
	for s.inFlight.Load() > 0 && time.Now().Before(deadline) {
		time.Sleep(flushPollInterval)
	}

	if n := s.inFlight.Load(); n > 0 {
		slog.Warn("shaper closed with undelivered messages", "count", n)
	}

	close(s.stopCh)
	s.wg.Wait()
	s.inner.Close()
}

const flushPollInterval = 2 * time.Millisecond

// getLinkAndReserve returns the link to dest, lazily starting its worker, and atomically (under
// s.mu, after the closed check) reserves one in-flight slot for the caller's packet. It returns nil
// without reserving anything after Close.
func (s *ShapedP2PConn) getLinkAndReserve(dest nodetopo.NodeInfo) *link {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}

	s.inFlight.Add(1)

	if l, ok := s.links[dest]; ok {
		return l
	}

	l := &link{
		dest:   dest,
		notify: make(chan struct{}, 1),
		rng:    rand.New(rand.NewSource(linkSeed(s.self, dest))), //nolint:gosec // emulation only.
	}
	s.links[dest] = l

	s.wg.Add(1)

	go s.runLink(l)

	return l
}

func (s *ShapedP2PConn) runLink(l *link) {
	defer s.wg.Done()

	for {
		select {
		case <-s.stopCh:
			return
		case <-l.notify:
		}

		for {
			p, ok := l.pop()
			if !ok {
				break
			}

			deliverAt := s.schedule(l, p)
			if !s.sleepUntil(deliverAt) {
				return
			}

			s.inner.SendMsg2Dest(p.ctx, l.dest, p.msg)
			s.inFlight.Add(-1)
		}
	}
}

func (l *link) pop() (packet, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.queue) == 0 {
		return packet{}, false
	}

	p := l.queue[0]
	l.queue[0] = packet{}
	l.queue = l.queue[1:]

	return p, true
}

// schedule computes the delivery time of p and advances the link state. Called by the link worker only.
func (s *ShapedP2PConn) schedule(l *link, p packet) time.Time {
	txStart := p.enqueuedAt
	if l.txDone.After(txStart) {
		txStart = l.txDone
	}

	l.txDone = txStart.Add(s.transmissionDelay(payloadSize(p.msg)))

	deliverAt := l.txDone.Add(s.effectiveLatency(p.enqueuedAt, l.rng))
	if l.lastDeliver.After(deliverAt) {
		deliverAt = l.lastDeliver
	}

	l.lastDeliver = deliverAt

	return deliverAt
}

// effectiveLatency returns base latency + jitter + spike latency (if t is inside the spike window).
func (s *ShapedP2PConn) effectiveLatency(t time.Time, rng *rand.Rand) time.Duration {
	d := time.Duration(max(s.cfg.Latency, 0)) * time.Millisecond

	if s.cfg.LatencyJitterMs > 0 {
		// Uniform in [0, LatencyJitterMs] ms with microsecond resolution.
		d += time.Duration(rng.Int63n(s.cfg.LatencyJitterMs*1000+1)) * time.Microsecond
	}

	if s.inSpike(t) {
		d += time.Duration(s.cfg.SpikeLatencyMs) * time.Millisecond
	}

	return d
}

func (s *ShapedP2PConn) inSpike(t time.Time) bool {
	if s.cfg.SpikeLatencyMs <= 0 || s.cfg.SpikeDurationSec <= 0 {
		return false
	}

	spikeStart := s.start.Add(time.Duration(max(s.cfg.SpikeStartSec, 0)) * time.Second)
	spikeEnd := spikeStart.Add(time.Duration(s.cfg.SpikeDurationSec) * time.Second)

	return !t.Before(spikeStart) && t.Before(spikeEnd)
}

// transmissionDelay returns payloadBytes / bandwidth (0 when bandwidth is unlimited).
func (s *ShapedP2PConn) transmissionDelay(payloadBytes int) time.Duration {
	if s.cfg.Bandwidth <= 0 || payloadBytes <= 0 {
		return 0
	}

	return time.Duration(payloadBytes) * time.Second / time.Duration(s.cfg.Bandwidth)
}

// sleepUntil waits until t; it returns false if the shaper is closed meanwhile.
func (s *ShapedP2PConn) sleepUntil(t time.Time) bool {
	d := time.Until(t)
	if d <= 0 {
		select {
		case <-s.stopCh:
			return false
		default:
			return true
		}
	}

	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-s.stopCh:
		return false
	case <-timer.C:
		return true
	}
}

func payloadSize(msg *rpcserver.WrappedMsg) int {
	return len(msg.GetPayload()) + len(msg.GetMsgType())
}

func linkSeed(self, dest nodetopo.NodeInfo) int64 {
	h := fnv.New64a()

	var b [32]byte

	for i, v := range []int64{self.ShardID, self.NodeID, dest.ShardID, dest.NodeID} {
		for j := range 8 {
			b[i*8+j] = byte(v >> (8 * j))
		}
	}

	_, _ = h.Write(b[:])

	return int64(h.Sum64() & (1<<63 - 1))
}
