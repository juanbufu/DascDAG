package dagbft

import (
	"context"
	"sync"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

const (
	laneByteCap          = 32 << 20
	nodeByteCap          = 256 << 20
	defaultBulkSlots     = 4
	outboxFlushTimeout   = 5 * time.Second
)

type laneClass uint8

const (
	laneControl laneClass = iota
	laneBulk
)

var bulkMsgTypes = map[string]bool{
	message.DAGBFTVertexMessageType:      true,
	message.DAGBFTMissingRespMessageType: true,
	message.DAGBFTRelayMessageType:       true,
	message.ReceiveTxsMessageType:        true,
	message.RelayBlockInfoMessageType:    true,
}

type laneKey struct {
	dest  nodetopo.NodeInfo
	class laneClass
}

type dedupKey struct {
	dest nodetopo.NodeInfo
	kind string
	id   uint64
	set  bool
}

type queuedItem struct {
	msg   *rpcserver.WrappedMsg
	dedup dedupKey
	retry bool
}

type sendLane struct {
	q     []queuedItem
	bytes int
	ready chan struct{}
}

// outbox provides non-blocking, per-destination FIFO async sending with separate control and bulk
// lanes so small votes/certs/ACKs/closeout messages are never head-of-line blocked behind large
// vertex or tx-forwarding payloads under the 20 Mbps per-node shaper.
type outbox struct {
	conn      *network.ConnHandler
	bulkSlots chan struct{}

	mu       sync.Mutex
	space    *sync.Cond
	lanes    map[laneKey]*sendLane
	inflight map[dedupKey]struct{}
	total    int
	closed   bool
	wg       sync.WaitGroup
}

func newOutbox(conn *network.ConnHandler, bulkConcurrency int) *outbox {
	if bulkConcurrency <= 0 {
		bulkConcurrency = defaultBulkSlots
	}

	o := &outbox{
		conn:      conn,
		bulkSlots: make(chan struct{}, bulkConcurrency),
		lanes:     make(map[laneKey]*sendLane),
		inflight:  make(map[dedupKey]struct{}),
	}
	o.space = sync.NewCond(&o.mu)

	return o
}

func classOf(msgType string) laneClass {
	if bulkMsgTypes[msgType] {
		return laneBulk
	}

	return laneControl
}

func (o *outbox) send(dest nodetopo.NodeInfo, w *rpcserver.WrappedMsg) bool {
	return o.sendDedup(dest, w, dedupKey{}, false)
}

func (o *outbox) sendDedup(dest nodetopo.NodeInfo, w *rpcserver.WrappedMsg, dk dedupKey, retryable bool) bool {
	size := len(w.GetPayload())

	o.mu.Lock()
	defer o.mu.Unlock()

	if o.closed {
		return false
	}

	if dk.set {
		if _, exists := o.inflight[dk]; exists {
			return false
		}

		o.inflight[dk] = struct{}{}
	}

	k := laneKey{dest: dest, class: classOf(w.GetMsgType())}

	l := o.lanes[k]
	if l == nil {
		l = &sendLane{ready: make(chan struct{}, 1)}
		o.lanes[k] = l
		o.wg.Add(1)

		go o.drain(dest, k.class, l)
	}

	// Never block the event loop for control messages; only apply bounded memory backpressure to bulk.
	if k.class == laneBulk {
		for !o.closed && l.bytes > 0 && (l.bytes+size > laneByteCap || o.total+size > nodeByteCap) {
			o.space.Wait()
		}
	}

	if o.closed {
		if dk.set {
			delete(o.inflight, dk)
		}

		return false
	}

	l.q = append(l.q, queuedItem{msg: w, dedup: dk, retry: retryable})
	l.bytes += size
	o.total += size

	select {
	case l.ready <- struct{}{}:
	default:
	}

	return true
}

func (o *outbox) hasInflight(dk dedupKey) bool {
	if !dk.set {
		return false
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	_, ok := o.inflight[dk]

	return ok
}

func (o *outbox) drain(dest nodetopo.NodeInfo, class laneClass, l *sendLane) {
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
		l.q[0] = queuedItem{}
		l.q = l.q[1:]
		o.mu.Unlock()

		if class == laneBulk {
			o.bulkSlots <- struct{}{}
		}

		sendCtx := context.Background()
		if item.retry {
			sendCtx = network.WithRetryableSend(sendCtx)
		}

		var sc *network.SendCompletion
		if item.dedup.set {
			dk := item.dedup
			sc = network.NewSendCompletion(func() {
				o.mu.Lock()
				delete(o.inflight, dk)
				o.mu.Unlock()
			})
			sendCtx = network.WithSendCompletion(sendCtx, sc)
		}

		o.conn.SendMsg2Dest(sendCtx, dest, item.msg)

		if class == laneBulk {
			<-o.bulkSlots
		}

		if sc != nil && !sc.Taken() {
			sc.Done()
		}

		size := len(item.msg.GetPayload())

		o.mu.Lock()
		l.bytes -= size
		o.total -= size
		o.space.Broadcast()
		o.mu.Unlock()
	}
}

func (o *outbox) close() {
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
	case <-time.After(outboxFlushTimeout):
	}
}
