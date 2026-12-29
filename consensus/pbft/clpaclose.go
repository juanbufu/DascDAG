package pbft

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"log/slog"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/insideop"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

const (
	closeRetryInterval    = time.Second
	closeReleaseWindow    = 5 * time.Second
	closeRetryTimeout     = 75 * time.Second
	closeCatchupBatchSize = 8
)

type closeSend struct {
	dest nodetopo.NodeInfo
	kind string
}

type clpaCloseout struct {
	requested, targetSet, released, commitFailed bool
	target                                       message.CLPACloseMsg
	acknowledged                                 map[int64]bool
	outbound                                     map[closeSend]chan struct{}
	nextRetry, deadline, releaseUntil            time.Time
	migratedAccounts                             int
}

func (n *Node) handleCLPAClose(_ context.Context, payload []byte) error {
	var m message.CLPACloseMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&m); err != nil {
		return fmt.Errorf("decode CLPA closeout: %w", err)
	}

	p, c := n.pbftMeta, n.closeout
	if m.ShardID != p.lp.ShardID || m.NodeID < 0 || m.NodeID >= p.cfg.NodeNum ||
		len(m.StateRoot) != 32 || len(m.LocationRoot) != 32 {
		return fmt.Errorf("invalid CLPA closeout message")
	}

	if m.NodeID == p.leader && p.lp.NodeID != p.leader {
		if c.targetSet && !sameTerminalCommit(c.target, m) {
			return fmt.Errorf("CLPA terminal commit changed")
		}

		if !c.targetSet {
			c.requested, c.targetSet, c.target = true, true, m
			c.nextRetry = time.Time{}
		}
		c.released = c.released || m.Release
	} else if p.lp.NodeID == p.leader && m.NodeID != p.leader && c.targetSet {
		if m.Release || !sameTerminalCommit(c.target, m) {
			return fmt.Errorf("CLPA replica %d acknowledged a different terminal commit", m.NodeID)
		}

		c.acknowledged[m.NodeID] = true
	}

	return nil
}

func sameTerminalCommit(a, b message.CLPACloseMsg) bool {
	return a.Height == b.Height && bytes.Equal(a.StateRoot, b.StateRoot) && bytes.Equal(a.LocationRoot, b.LocationRoot)
}

// advanceCLPAClose runs on the PBFT ticker. Keep at most one in-flight send per peer and type.
func (n *Node) advanceCLPAClose(ctx context.Context, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p, c := n.pbftMeta, n.closeout
	if c.deadline.IsZero() {
		c.deadline = now.Add(closeRetryTimeout)
	}
	if !now.Before(c.deadline) {
		p.closed = true
		return fmt.Errorf("CLPA closeout timed out at height %d", n.bc.GetCurHeader().Number)
	}

	h := n.bc.GetCurHeader()
	local := message.CLPACloseMsg{
		ShardID: p.lp.ShardID, NodeID: p.lp.NodeID, Height: h.Number,
		StateRoot: h.StateRoot, LocationRoot: h.LocationRoot,
	}
	if p.lp.NodeID == p.leader {
		if !c.targetSet {
			if p.proposed || p.stage != stagePreprepare {
				return nil
			}
			c.target, c.targetSet = local, true
			c.acknowledged[p.lp.NodeID] = true
		}

		if !c.releaseUntil.IsZero() && !now.Before(c.releaseUntil) {
			return n.finishCLPAClose(ctx)
		}
		if len(c.acknowledged) == int(p.cfg.NodeNum) && c.releaseUntil.IsZero() {
			// Repeat the final release for a bounded window so a dropped release can recover.
			c.releaseUntil, c.nextRetry = now.Add(closeReleaseWindow), time.Time{}
		}
		if now.Before(c.nextRetry) {
			return nil
		}

		local.Release = !c.releaseUntil.IsZero()
		fence, err := message.WrapMsg(&local)
		if err != nil {
			return fmt.Errorf("wrap CLPA fence: %w", err)
		}
		group, err := n.resolver.GetNodesInShard(p.lp.ShardID)
		if err != nil {
			return fmt.Errorf("get shard for CLPA closeout: %w", err)
		}
		c.nextRetry = now.Add(closeRetryInterval)
		for _, peer := range group {
			if peer.NodeID != p.lp.NodeID && (local.Release || !c.acknowledged[peer.NodeID]) {
				n.sendCloseout(ctx, peer, fence)
			}
		}
		return nil
	}

	if !c.targetSet {
		return nil
	}
	if h.Number < c.target.Height {
		if now.Before(c.nextRetry) {
			return nil
		}
		c.nextRetry = now.Add(closeRetryInterval)
		return n.catchUpStart(ctx)
	}
	if !sameTerminalCommit(local, c.target) {
		return fmt.Errorf("replica terminal height or roots differ from leader fence")
	}
	if c.released {
		return n.finishCLPAClose(ctx)
	}
	if now.Before(c.nextRetry) {
		return nil
	}

	ack, err := message.WrapMsg(&local)
	if err != nil {
		return fmt.Errorf("wrap CLPA closeout acknowledgement: %w", err)
	}

	c.nextRetry = now.Add(closeRetryInterval)
	n.sendCloseout(ctx, nodetopo.NodeInfo{ShardID: p.lp.ShardID, NodeID: p.leader}, ack)
	return nil
}

func (c *clpaCloseout) sending(dest nodetopo.NodeInfo, kind string) bool {
	done := c.outbound[closeSend{dest, kind}]
	if done == nil {
		return false
	}
	select {
	case <-done:
		return false
	default:
		return true
	}
}

func (n *Node) sendCloseout(ctx context.Context, dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) {
	c := n.closeout
	if ctx.Err() != nil || c.sending(dest, msg.GetMsgType()) {
		return
	}
	if c.outbound == nil {
		c.outbound = make(map[closeSend]chan struct{})
	}
	done := make(chan struct{})
	c.outbound[closeSend{dest, msg.GetMsgType()}] = done
	completion := network.NewSendCompletion(func() { close(done) })
	go func() {
		sendCtx := network.WithSendCompletion(network.WithRetryableSend(ctx), completion)
		n.conn.SendMsg2Dest(sendCtx, dest, msg)
		if !completion.Taken() {
			completion.Done()
		}
	}()
}

func (n *Node) finishCLPAClose(ctx context.Context) error {
	h := n.bc.GetCurHeader()
	if h.Number == 1 {
		// Genesis has no regular PBFT record, but can be the terminal commit.
		if err := n.recordBlock(&block.Block{Header: h}); err != nil {
			return fmt.Errorf("record terminal genesis: %w", err)
		}
	}
	slog.InfoContext(ctx, "CLPA terminal commit",
		"block height", h.Number, "state root", fmt.Sprintf("%x", h.StateRoot),
		"location root", fmt.Sprintf("%x", h.LocationRoot))
	if n.pbftMeta.lp.NodeID == n.pbftMeta.leader {
		stats := insideop.FTLStats{MigratedAccounts: n.closeout.migratedAccounts}
		if ftl, ok := n.iop.(*insideop.ShardCutterOp); ok {
			stats = ftl.MigrationStats
		}
		slog.InfoContext(ctx, "CLPA migration totals",
			"completed epochs", n.bc.GetEpochID(), "migrated accounts", stats.MigratedAccounts,
			"held payer txs", stats.HeldPayerTxs, "concurrent tx segments", stats.ConcurrentTxSegments)
	}
	n.pbftMeta.closed = true

	return nil
}
