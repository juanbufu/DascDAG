package network

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// P2PConn is a peer-to-peer connection that should contain a message buffer.
type P2PConn interface {
	// ListenStart starts to listen to messages from other nodes as a server.
	ListenStart() error
	// DrainMsgBuffer drains (reads all and pops) messages in the buffer.
	DrainMsgBuffer() []*rpcserver.WrappedMsg
	// SendMsg2Dest sends the given message to the given dest node.
	SendMsg2Dest(ctx context.Context, dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg)
	Close()
}

// CheckedSender is an optional interface implemented by P2PConn transports that report
// whether an outbound SendMsg2Dest call succeeded or failed.
type CheckedSender interface {
	SendMsg2DestErr(ctx context.Context, dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) error
}

// SendCompletion coordinates completion callbacks across synchronous and asynchronous P2PConn
// wrappers (such as shaper.NodeConstrainedP2PConn). An async wrapper calls Take() to assume
// responsibility for invoking Done() strictly after the underlying transport send completes
// (or when dropped on close). If no wrapper took ownership, the caller invokes Done() once
// SendMsg2Dest returns.
type SendCompletion struct {
	fn    func()
	taken atomic.Bool
	once  sync.Once
}

// NewSendCompletion constructs a SendCompletion invoking fn at most once.
func NewSendCompletion(fn func()) *SendCompletion {
	if fn == nil {
		return nil
	}

	return &SendCompletion{fn: fn}
}

// Take claims ownership of calling Done. Returns true at most once.
func (sc *SendCompletion) Take() bool {
	return sc != nil && sc.taken.CompareAndSwap(false, true)
}

// Taken reports whether an async transport wrapper claimed ownership of Done.
func (sc *SendCompletion) Taken() bool {
	return sc != nil && sc.taken.Load()
}

// Done runs the completion callback at most once.
func (sc *SendCompletion) Done() {
	if sc == nil {
		return
	}

	sc.once.Do(sc.fn)
}

type sendCompletionKey struct{}

// WithSendCompletion attaches sc to ctx for downstream P2PConn wrappers.
func WithSendCompletion(ctx context.Context, sc *SendCompletion) context.Context {
	if sc == nil {
		return ctx
	}

	return context.WithValue(ctx, sendCompletionKey{}, sc)
}

// SendCompletionFromContext extracts an attached SendCompletion from ctx, or nil if absent.
func SendCompletionFromContext(ctx context.Context) *SendCompletion {
	if ctx == nil {
		return nil
	}

	sc, _ := ctx.Value(sendCompletionKey{}).(*SendCompletion)

	return sc
}

type retryableSendKey struct{}

// WithRetryableSend marks sends whose protocol handles delivery failures.
func WithRetryableSend(ctx context.Context) context.Context {
	return context.WithValue(ctx, retryableSendKey{}, true)
}

func IsRetryableSend(ctx context.Context) bool {
	return ctx.Value(retryableSendKey{}) == true
}

type ConnHandler struct {
	P2PConn
}

func NewConnHandler(p2p P2PConn) *ConnHandler {
	return &ConnHandler{P2PConn: p2p}
}

func (p *ConnHandler) MSendDifferentMessages(
	ctx context.Context,
	node2Msg map[nodetopo.NodeInfo]*rpcserver.WrappedMsg,
) {
	wg := sync.WaitGroup{}
	wg.Add(len(node2Msg))

	for node, msg := range node2Msg {
		go func(node nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) {
			defer wg.Done()

			p.SendMsg2Dest(ctx, node, msg)
		}(node, msg)
	}

	wg.Wait()
}

func (p *ConnHandler) GroupBroadcastMessage(ctx context.Context, group []nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) {
	wg := &sync.WaitGroup{}
	wg.Add(len(group))
	// Broadcast to all nodes in this group.
	for _, node := range group {
		go func(nif nodetopo.NodeInfo) {
			defer wg.Done()

			p.SendMsg2Dest(ctx, nif, msg)
		}(node)
	}

	wg.Wait()
}
