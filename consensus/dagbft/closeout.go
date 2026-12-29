package dagbft

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"log/slog"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

const (
	closeRetryInterval     = time.Second
	closeRetryTimeout      = 75 * time.Second
	closeCatchupCertBatch  = 16
	closeCatchupBlockBatch = 8
)

var closeReleaseWindow = 5 * time.Second

type closeoutState struct {
	requested    bool
	targetSet    bool
	released     bool
	target       message.DAGBFTCloseMsg
	acknowledged map[int64]bool
	nextRetry    time.Time
	deadline     time.Time
	releaseUntil time.Time
}

func newCloseoutState() *closeoutState {
	return &closeoutState{
		acknowledged: make(map[int64]bool),
	}
}

func sameTerminalCommit(a, b message.DAGBFTCloseMsg) bool {
	return a.Height == b.Height &&
		bytes.Equal(a.StateRoot, b.StateRoot) &&
		bytes.Equal(a.LocationRoot, b.LocationRoot)
}

func (n *Node) handleCloseMsg(payload []byte) error {
	var m message.DAGBFTCloseMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&m); err != nil {
		return fmt.Errorf("decode DAGBFT closeout: %w", err)
	}

	if m.ShardID != n.lp.ShardID || m.NodeID < 0 || m.NodeID >= n.cfg.NodeNum ||
		len(m.StateRoot) != 32 || len(m.LocationRoot) != 32 {
		return fmt.Errorf("invalid DAGBFT closeout message")
	}

	c := n.closeout

	if m.NodeID == coordinatorNodeID && !n.isCoordinator() {
		if c.targetSet && !sameTerminalCommit(c.target, m) {
			return fmt.Errorf("DAGBFT terminal commit changed")
		}

		if !c.targetSet {
			c.requested = true
			c.targetSet = true
			c.target = m
			c.nextRetry = time.Time{}
		}

		c.released = c.released || m.Release
	} else if n.isCoordinator() && m.NodeID != coordinatorNodeID && c.targetSet {
		if m.Release || !sameTerminalCommit(c.target, m) {
			return fmt.Errorf("DAGBFT replica %d acknowledged a different terminal commit", m.NodeID)
		}

		c.acknowledged[m.NodeID] = true
	}

	return nil
}

func (n *Node) advanceCloseout(ctx context.Context, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	c := n.closeout
	if c.deadline.IsZero() {
		c.deadline = now.Add(closeRetryTimeout)
	}

	if !now.Before(c.deadline) {
		n.closed = true
		return fmt.Errorf("DAGBFT closeout timed out at height %d wave %d",
			n.bc.GetCurHeader().Number, n.dag.lastCommittedWave)
	}

	h := n.bc.GetCurHeader()
	local := message.DAGBFTCloseMsg{
		ShardID:      n.lp.ShardID,
		NodeID:       n.lp.NodeID,
		Wave:         n.dag.lastCommittedWave,
		Height:       h.Number,
		StateRoot:    h.StateRoot,
		LocationRoot: h.LocationRoot,
	}

	if n.isCoordinator() {
		if !c.targetSet {
			c.target = local
			c.targetSet = true
			c.acknowledged[n.lp.NodeID] = true
		}

		if !c.releaseUntil.IsZero() && !now.Before(c.releaseUntil) {
			return n.finishClose(ctx)
		}

		if len(c.acknowledged) >= n.activeCount && c.releaseUntil.IsZero() {
			c.releaseUntil = now.Add(closeReleaseWindow)
			c.nextRetry = time.Time{}
		}

		if now.Before(c.nextRetry) {
			return nil
		}

		fenceMsg := c.target
		fenceMsg.Release = !c.releaseUntil.IsZero()

		fence, err := message.WrapMsg(&fenceMsg)
		if err != nil {
			return fmt.Errorf("wrap DAGBFT fence: %w", err)
		}

		peers, err := n.shardPeers()
		if err != nil {
			return err
		}

		c.nextRetry = now.Add(closeRetryInterval)

		kind := "dagbft_fence"
		if fenceMsg.Release {
			kind = "dagbft_release"
		}

		for _, peer := range peers {
			if int(peer.NodeID) >= n.activeCount {
				continue
			}

			if fenceMsg.Release || !c.acknowledged[peer.NodeID] {
				n.out.sendDedup(peer, fence, dedupKey{dest: peer, kind: kind, set: true}, true)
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

		return n.sendCloseCatchupReq(c.target.Wave, h.Number)
	}

	if !sameTerminalCommit(local, c.target) {
		return fmt.Errorf("DAGBFT replica terminal height/roots differ from leader fence: local=(h=%d sr=%x) target=(h=%d sr=%x)",
			local.Height, local.StateRoot[:4], c.target.Height, c.target.StateRoot[:4])
	}

	if c.released {
		return n.finishClose(ctx)
	}

	if now.Before(c.nextRetry) {
		return nil
	}

	ack, err := message.WrapMsg(&local)
	if err != nil {
		return fmt.Errorf("wrap DAGBFT closeout ack: %w", err)
	}

	c.nextRetry = now.Add(closeRetryInterval)
	leader := nodetopo.NodeInfo{ShardID: n.lp.ShardID, NodeID: coordinatorNodeID}
	n.out.sendDedup(leader, ack, dedupKey{dest: leader, kind: "dagbft_ack", set: true}, true)

	return nil
}

func (n *Node) sendCloseCatchupReq(targetWave, ledgerHeight uint64) error {
	targetRound := 2 * targetWave
	if targetRound == 0 {
		return nil
	}

	syncFrom := uint64(1)
	for r := uint64(1); r <= targetRound; r++ {
		if n.dag.roundCertCount(r) < int(n.cfg.NodeNum) {
			syncFrom = r
			break
		}
		syncFrom = r
	}

	var have [][32]byte
	for r := syncFrom; r <= targetRound; r++ {
		for _, ce := range n.dag.dag[r] {
			have = append(have, ce.msg.VertexDigest)
		}
	}

	req := &message.DAGBFTMissingReqMsg{
		ShardID:       n.lp.ShardID,
		RequesterID:   n.lp.NodeID,
		SyncFromRound: syncFrom,
		SyncToRound:   targetRound,
		HaveDigests:   have,
		LedgerHeight:  ledgerHeight,
	}

	w, err := message.WrapMsg(req)
	if err != nil {
		return fmt.Errorf("wrap DAGBFT catchup req: %w", err)
	}

	leader := nodetopo.NodeInfo{ShardID: n.lp.ShardID, NodeID: coordinatorNodeID}
	dk := dedupKey{dest: leader, kind: message.DAGBFTMissingReqMessageType, set: true}
	if n.out.sendDedup(leader, w, dk, true) {
		n.stats.missingPulls++
	}

	return nil
}

func (n *Node) finishClose(ctx context.Context) error {
	h := n.bc.GetCurHeader()
	if h.Number == 1 {
		if err := n.recordBlock(&block.Block{Header: h}); err != nil {
			return fmt.Errorf("record terminal genesis: %w", err)
		}
	}

	slog.InfoContext(ctx, "DAGBFT terminal commit",
		"shard", n.lp.ShardID,
		"node", n.lp.NodeID,
		"block height", h.Number,
		"state root", fmt.Sprintf("%x", h.StateRoot),
		"location root", fmt.Sprintf("%x", h.LocationRoot),
		"committed wave", n.dag.lastCommittedWave,
		"executed txs", n.stats.executedTxs,
		"pending txs", len(n.pending.txs))

	slog.InfoContext(ctx, "DAGBFT telemetry totals",
		"shard", n.lp.ShardID,
		"node", n.lp.NodeID,
		"dagbft_rounds", n.dag.maxCertRound,
		"dagbft_waves", n.dag.lastCommittedWave,
		"dagbft_certs", n.stats.certsFormed,
		"dagbft_votes", n.stats.votesSent,
		"dagbft_missing_pulls", n.stats.missingPulls,
		"dagbft_tx_blocks", n.stats.txLedgerBlocks)

	n.closed = true

	return nil
}
