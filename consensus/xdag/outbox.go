package xdag

import (
	"context"
	"sync"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// Asynchronous, ordered, memory-bounded outbound queues. The platform's GroupBroadcastMessage returns
// only after every destination has received the message, so on a ~100 Mbit/s Wi-Fi LAN the
// single-threaded event loop of a busy coordinator fell 10-17 s behind. Each destination has one FIFO
// queue per lane drained by its own sender goroutine: per-destination order is preserved and the event
// loop does not wait on the network. Two lanes per destination: bulk (tx bodies, blocks, batches,
// reports) and control (committee, election, inventories, requests), so a vote never waits behind a
// megabyte of txs. Memory is bounded in bytes: a lane holds at most laneByteCap queued payload bytes and
// a node at most nodeByteCap over all lanes; a producer that would exceed either waits (backpressure).
// Tx forwarding checks Room first and defers instead of waiting. The transport (gRPC over TCP) is
// unchanged.

const (
	laneByteCap     = 32 << 20  // queued payload bytes per destination lane
	nodeByteCap     = 384 << 20 // queued payload bytes over all lanes of a node
	outboxFlushWait = 5 * time.Second
)

// asyncSendDefault is false in unit tests that rely on synchronous in-memory delivery.
var asyncSendDefault = true

// bulkTypes are the message types carrying tx bodies or large payloads.
var bulkTypes = map[string]bool{
	message.ReceiveTxsMessageType: true, message.DAGBlockGossipMessageType: true,
	message.DAGTxRespMessageType: true, message.DAGMissingRespMessageType: true,
	message.CrossContentMessageType: true, message.CrossReportMessageType: true,
	message.RelayBlockInfoMessageType: true,
}

// consensusBulkTypes are latency-sensitive bulk messages placed on laneConsensusBulk when
// OutboxBulkSplit is enabled.
var consensusBulkTypes = map[string]bool{
	message.CrossReportMessageType:    true,
	message.DAGBlockGossipMessageType: true,
	message.RelayBlockInfoMessageType: true,
}

type laneClass uint8

const (
	laneControl laneClass = iota
	laneConsensusBulk
	laneDataBulk
)

const maxSingleSlotConsensusStreak = 3

type laneKey struct {
	dest  nodetopo.NodeInfo
	class laneClass
}

type outboxDedupKey struct {
	dest  nodetopo.NodeInfo
	shard int64
	id    uint64
	set   bool
}

type queuedMsg struct {
	msg    *rpcserver.WrappedMsg
	dedup  outboxDedupKey
	onDone func()
}

type lane struct {
	q     []queuedMsg
	bytes int
	ready chan struct{} // signalled when q becomes non-empty
}

// bulkSlotPool bounds total concurrent bulk transfers while prioritizing laneConsensusBulk and
// guaranteeing starvation-free progress for laneDataBulk (reserving at least 1 slot for data-bulk
// whenever limit >= 2 and data-bulk has waiters, or alternating after a bounded streak at limit == 1).
type bulkSlotPool struct {
	mu               sync.Mutex
	limit            int
	activeConsensus  int
	activeData       int
	consensusStreak  int
	consensusWaiters []chan struct{}
	dataWaiters      []chan struct{}
}

func (p *bulkSlotPool) acquire(class laneClass) {
	p.mu.Lock()
	if p.activeConsensus+p.activeData < p.limit {
		p.grantLocked(class)
		p.mu.Unlock()
		return
	}

	ch := make(chan struct{})
	if class == laneConsensusBulk {
		p.consensusWaiters = append(p.consensusWaiters, ch)
	} else {
		p.dataWaiters = append(p.dataWaiters, ch)
	}
	p.mu.Unlock()

	<-ch
}

func (p *bulkSlotPool) release(class laneClass) {
	p.mu.Lock()
	if class == laneConsensusBulk {
		p.activeConsensus--
	} else {
		p.activeData--
	}
	p.dispatchLocked()
	p.mu.Unlock()
}

func (p *bulkSlotPool) grantLocked(class laneClass) {
	if class == laneConsensusBulk {
		p.activeConsensus++
		p.consensusStreak++
	} else {
		p.activeData++
		p.consensusStreak = 0
	}
}

func (p *bulkSlotPool) dispatchLocked() {
	for p.activeConsensus+p.activeData < p.limit {
		haveConsensus := len(p.consensusWaiters) > 0
		haveData := len(p.dataWaiters) > 0

		switch {
		case haveConsensus && haveData:
			preferData := (p.limit >= 2 && p.activeData == 0) ||
				(p.limit == 1 && p.consensusStreak >= maxSingleSlotConsensusStreak)
			if preferData {
				ch := p.dataWaiters[0]
				p.dataWaiters[0] = nil
				p.dataWaiters = p.dataWaiters[1:]
				p.grantLocked(laneDataBulk)
				close(ch)
			} else {
				ch := p.consensusWaiters[0]
				p.consensusWaiters[0] = nil
				p.consensusWaiters = p.consensusWaiters[1:]
				p.grantLocked(laneConsensusBulk)
				close(ch)
			}
		case haveConsensus:
			ch := p.consensusWaiters[0]
			p.consensusWaiters[0] = nil
			p.consensusWaiters = p.consensusWaiters[1:]
			p.grantLocked(laneConsensusBulk)
			close(ch)
		case haveData:
			ch := p.dataWaiters[0]
			p.dataWaiters[0] = nil
			p.dataWaiters = p.dataWaiters[1:]
			p.grantLocked(laneDataBulk)
			close(ch)
		default:
			return
		}
	}
}

type outboxes struct {
	splitBulk bool
	// bulkSlots bounds how many bulk messages this node transmits at the same time (all destinations
	// together): when 16 miners each push full blocks to 15 siblings, unbounded parallel streams
	// overrun the shared medium at the receivers (incast). nil: no bound.
	bulkSlots chan struct{}
	bulkPool  *bulkSlotPool
	// bulkBucket paces bulk bytes (token bucket, bytes per second; 0: off).
	bulkRate   float64
	bucketMu   sync.Mutex
	tokens     float64
	lastRefill time.Time

	mu       sync.Mutex
	space    *sync.Cond // signalled when queued bytes drop
	conn     *network.ConnHandler
	lanes    map[laneKey]*lane
	inflight map[outboxDedupKey]struct{}
	total    int
	wg       sync.WaitGroup
	closed   bool

	peakBytes   int
	waits       int64
	measureWait bool
	blocked     time.Duration
}

func newOutboxes(conn *network.ConnHandler) *outboxes {
	o := &outboxes{
		conn:     conn,
		lanes:    make(map[laneKey]*lane),
		inflight: make(map[outboxDedupKey]struct{}),
	}
	o.space = sync.NewCond(&o.mu)

	return o
}

func (o *outboxes) classOf(msgType string) laneClass {
	if !bulkTypes[msgType] {
		return laneControl
	}
	if !o.splitBulk {
		return laneDataBulk
	}
	if consensusBulkTypes[msgType] {
		return laneConsensusBulk
	}
	return laneDataBulk
}

func (o *outboxes) keyOf(dest nodetopo.NodeInfo, msgType string) laneKey {
	return laneKey{dest: dest, class: o.classOf(msgType)}
}

// hasInflight reports whether key is currently queued or mid-RPC in the outbox.
func (o *outboxes) hasInflight(key outboxDedupKey) bool {
	if !key.set {
		return false
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	_, ok := o.inflight[key]
	return ok
}

// Room reports whether size more payload bytes of msgType fit into dest's lane and the node budget now.
func (o *outboxes) Room(dest nodetopo.NodeInfo, msgType string, size int) bool {
	o.mu.Lock()
	defer o.mu.Unlock()

	l := o.lanes[o.keyOf(dest, msgType)]
	queued := 0

	if l != nil {
		queued = l.bytes
	}

	return queued+size <= laneByteCap && o.total+size <= nodeByteCap
}

// LaneBytes returns the payload bytes queued for dest in msgType's lane.
func (o *outboxes) LaneBytes(dest nodetopo.NodeInfo, msgType string) int {
	o.mu.Lock()
	defer o.mu.Unlock()

	if l := o.lanes[o.keyOf(dest, msgType)]; l != nil {
		return l.bytes
	}

	return 0
}

// send enqueues w for dest, waiting while the lane or the node budget is full (a single message larger
// than a budget is admitted once its lane is empty).
func (o *outboxes) send(dest nodetopo.NodeInfo, w *rpcserver.WrappedMsg) {
	o.sendDedup(dest, w, outboxDedupKey{})
}

// sendDedup enqueues w for dest unless dedup.set is true and the same key is already queued or
// mid-RPC. It returns true if w was admitted to the outbox.
func (o *outboxes) sendDedup(dest nodetopo.NodeInfo, w *rpcserver.WrappedMsg, dedup outboxDedupKey) bool {
	return o.sendDedupWithDone(dest, w, dedup, nil)
}

// sendWithDone enqueues w for dest and invokes onDone right after the outbound send completes.
// If the outbox is closed and w is rejected, sendWithDone returns false without invoking onDone.
func (o *outboxes) sendWithDone(dest nodetopo.NodeInfo, w *rpcserver.WrappedMsg, onDone func()) bool {
	return o.sendDedupWithDone(dest, w, outboxDedupKey{}, onDone)
}

func (o *outboxes) sendDedupWithDone(
	dest nodetopo.NodeInfo,
	w *rpcserver.WrappedMsg,
	dedup outboxDedupKey,
	onDone func(),
) bool {
	size := len(w.GetPayload())

	o.mu.Lock()
	defer o.mu.Unlock()

	if o.closed {
		return false
	}

	if dedup.set {
		if _, exists := o.inflight[dedup]; exists {
			return false
		}
		o.inflight[dedup] = struct{}{}
	}

	k := o.keyOf(dest, w.GetMsgType())

	l := o.lanes[k]
	if l == nil {
		l = &lane{ready: make(chan struct{}, 1)}
		o.lanes[k] = l
		o.wg.Add(1)

		go o.drain(dest, k.class, l)
	}

	var blockedAt time.Time

	for !o.closed && l.bytes > 0 && (l.bytes+size > laneByteCap || o.total+size > nodeByteCap) {
		if o.measureWait && blockedAt.IsZero() {
			blockedAt = time.Now()
		}
		o.waits++
		o.space.Wait()
	}

	if !blockedAt.IsZero() {
		o.blocked += time.Since(blockedAt)
	}

	if o.closed {
		if dedup.set {
			delete(o.inflight, dedup)
		}
		return false
	}

	l.q = append(l.q, queuedMsg{msg: w, dedup: dedup, onDone: onDone})
	l.bytes += size
	o.total += size
	o.peakBytes = max(o.peakBytes, o.total)

	select {
	case l.ready <- struct{}{}:
	default:
	}

	return true
}

func (o *outboxes) drain(dest nodetopo.NodeInfo, class laneClass, l *lane) {
	defer o.wg.Done()

	for {
		o.mu.Lock()

		for len(l.q) == 0 {
			if o.closed {
				o.mu.Unlock()
				return
			}

			o.mu.Unlock()
			<-l.ready
			o.mu.Lock()
		}

		item := l.q[0]
		l.q[0] = queuedMsg{}
		l.q = l.q[1:]
		o.mu.Unlock()

		w := item.msg
		bulk := class != laneControl
		if bulk {
			o.acquireBulk(class, len(w.GetPayload()))
		}

		var sc *network.SendCompletion
		sendCtx := context.Background()
		if item.onDone != nil || item.dedup.set {
			onDone := item.onDone
			dedup := item.dedup
			sc = network.NewSendCompletion(func() {
				if onDone != nil {
					onDone()
				}
				if dedup.set {
					o.mu.Lock()
					delete(o.inflight, dedup)
					o.mu.Unlock()
				}
			})
			sendCtx = network.WithSendCompletion(sendCtx, sc)
		}

		o.conn.SendMsg2Dest(sendCtx, dest, w)

		if bulk {
			o.releaseBulk(class)
		}

		if sc != nil && !sc.Taken() {
			sc.Done()
		}

		o.mu.Lock()
		size := len(w.GetPayload())
		l.bytes -= size
		o.total -= size
		o.space.Broadcast()
		o.mu.Unlock()
	}
}

// setFlowControl configures the bulk send bound (concurrent transfers, 0: unbounded) and pacing rate
// (bytes per second, 0: off).
func (o *outboxes) setFlowControl(concurrency int, bytesPerSec float64) {
	if concurrency > 0 {
		if o.splitBulk {
			o.bulkPool = &bulkSlotPool{limit: concurrency}
			o.bulkSlots = nil
		} else {
			o.bulkSlots = make(chan struct{}, concurrency)
			o.bulkPool = nil
		}
	}

	o.bulkRate = bytesPerSec
}

// acquireBulk takes a transfer slot and, with pacing on, waits for size bytes of tokens.
func (o *outboxes) acquireBulk(class laneClass, size int) {
	if o.bulkPool != nil {
		o.bulkPool.acquire(class)
	} else if o.bulkSlots != nil {
		o.bulkSlots <- struct{}{}
	}

	if o.bulkRate <= 0 {
		return
	}

	for {
		o.bucketMu.Lock()
		now := time.Now()

		if o.lastRefill.IsZero() {
			o.lastRefill, o.tokens = now, o.bulkRate // one second of burst
		}

		o.tokens = min(o.bulkRate, o.tokens+now.Sub(o.lastRefill).Seconds()*o.bulkRate)
		o.lastRefill = now

		if o.tokens >= float64(size) || o.tokens >= o.bulkRate {
			o.tokens -= float64(size)
			o.bucketMu.Unlock()

			return
		}

		wait := time.Duration((float64(size) - o.tokens) / o.bulkRate * float64(time.Second))
		o.bucketMu.Unlock()
		time.Sleep(min(wait, 50*time.Millisecond))
	}
}

func (o *outboxes) releaseBulk(class laneClass) {
	if o.bulkPool != nil {
		o.bulkPool.release(class)
	} else if o.bulkSlots != nil {
		<-o.bulkSlots
	}
}

// stats returns the peak queued bytes and how often a producer had to wait.
func (o *outboxes) stats() (int, int64) {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.peakBytes, o.waits
}

// close stops accepting messages and waits (bounded) until the queued ones are sent.
func (o *outboxes) close() {
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return
	}

	o.closed = true
	o.space.Broadcast()

	for _, l := range o.lanes {
		select {
		case l.ready <- struct{}{}:
		default:
		}
	}
	o.mu.Unlock()

	done := make(chan struct{})

	go func() {
		o.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(outboxFlushWait):
	}
}
