package pbft

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"log/slog"
	"path/filepath"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/basicstructs"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/insideop"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/insideop/txblockop"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/migration"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/outsideop"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/chain"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/txpool"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/csvwrite"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

type messageHandleFunc func(context.Context, []byte) error

const (
	// executeInterval is the time interval between two running loops.
	executeInterval    = 500 * time.Millisecond
	blockRecordPathFmt = "shard=%d_node=%d/block_record.csv"
)

// Node is the node running the PBFT consensus.
type Node struct {
	conn     *network.ConnHandler // conn is the p2p-connections among consensus nodes, i.e., network layer.
	resolver nodetopo.NodeMapper  // resolver gives the information of all consensus nodes and shards.
	pbftMeta *consensusMeta       // pbftMeta is the current consensus procedure

	bc  *chain.Chain
	csw *csvwrite.CSVSeqWriter

	iop insideop.ShardInsideOp
	omh outsideop.ShardOutsideMsgHandler

	pbftMsgHandler map[string]messageHandleFunc
	closeout       *clpaCloseout
}

// NewPBFTNode creates a new node running PBFT consensus with given configurations.
func NewPBFTNode(
	conn *network.ConnHandler,
	r nodetopo.NodeMapper,
	cfg config.ConsensusNodeCfg,
	lp config.LocalParams,
) (n *Node, rErr error) {
	if cfg.ShardNum <= 0 || cfg.ShardNum <= lp.ShardID {
		return nil, fmt.Errorf("invalid shardID=%d", lp.ShardID)
	}

	if cfg.NodeNum <= 0 || cfg.NodeNum <= lp.NodeID {
		return nil, fmt.Errorf("invalid nodeID=%d", lp.NodeID)
	}

	var cleanups []func()

	defer func() {
		if rErr != nil {
			for i := len(cleanups) - 1; i >= 0; i-- {
				cleanups[i]()
			}
		}
	}()

	// New a blockchain.
	bc, err := chain.NewChain(cfg.BlockchainCfg, lp)
	if err != nil {
		return nil, fmt.Errorf("NewChain err=%w", err)
	}

	cleanups = append(cleanups, func() { _ = bc.Close() })

	// New a transaction pool.
	txp, err := txpool.NewTxPool(cfg.TxPoolCfg)
	if err != nil {
		return nil, fmt.Errorf("NewTxPool err=%w", err)
	}

	// New a transaction block operation.
	tbo, err := txblockop.NewTxBlockOp(conn, r, bc, cfg, lp)
	if err != nil {
		return nil, fmt.Errorf("NewTxBlockOp failed: %w", err)
	}

	// New a csv writer to record blocks.
	csw, err := csvwrite.NewCSVSeqWriter(
		filepath.Join(cfg.BlockRecordDir, fmt.Sprintf(blockRecordPathFmt, lp.ShardID, lp.NodeID)),
		block.RecordTitle,
	)
	if err != nil {
		return nil, fmt.Errorf("NewCSVSeqWriter failed: %w", err)
	}

	cleanups = append(cleanups, func() { _ = csw.Close() })

	var (
		iop insideop.ShardInsideOp
		omh outsideop.ShardOutsideMsgHandler
	)

	switch cfg.ConsensusType {
	case config.StaticRelayConsensus, config.StaticBrokerConsensus:
		omh = outsideop.NewStaticLocOutsideOp(txp)
		iop = insideop.NewStaticShardOp(bc, txp, tbo, cfg)
	case config.CLPARelayConsensus, config.CLPABrokerConsensus:
		amm := migration.NewAccMigrateMetadata(cfg.SystemCfg, lp)
		omh = outsideop.NewCLPALocOutsideOp(txp, amm)
		iop = insideop.NewDynamicShardOp(conn, r, bc, txp, amm, tbo, cfg, lp)
	case config.ShardCutterFTLConsensus:
		ftl := insideop.NewShardCutterOp(insideop.NewDynamicShardOp(conn, r, bc, txp, nil, tbo, cfg, lp))
		iop, omh = ftl, ftl
	default:
		return nil, fmt.Errorf("invalid consensus type=%s", cfg.ConsensusType)
	}

	var closeout *clpaCloseout
	if config.IsCLPARelayConsensus(cfg.ConsensusType) {
		closeout = &clpaCloseout{acknowledged: make(map[int64]bool)}
	}
	return &Node{
		conn:     conn,
		resolver: r,
		pbftMeta: newConsensusMeta(cfg, lp),

		bc:  bc,
		csw: csw,

		iop: iop,
		omh: omh,

		pbftMsgHandler: make(map[string]messageHandleFunc),
		closeout:       closeout,
	}, nil
}

// Start starts the backend consensus logic.
// Note that it should be started with the another goroutine.
func (n *Node) Start() {
	n.registerHandleFunc()

	// Start and run.
	n.run(context.Background())
}

func (n *Node) run(ctx context.Context) {
	period := executeInterval
	if p := n.pbftMeta.cfg.PBFTPollMs; p > 0 {
		period = time.Duration(p) * time.Millisecond
	}

	runTicker := time.NewTicker(period)
	defer runTicker.Stop()

	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			break
		case <-runTicker.C:
		}
		// If the node is closed, break it.
		if n.pbftMeta.closed || ctx.Err() != nil {
			break
		}

		// Fetch messages from buffer to pool.
		msgList := n.conn.DrainMsgBuffer()
		for _, msg := range msgList {
			err := n.handleMessage(ctx, msg)
			if err != nil {
				slog.ErrorContext(ctx, "handleMessage failed", "err", err)
			}
		}

		// Once fenced, the follower fills any gaps through terminal catchup.
		if n.closeout == nil || !n.closeout.targetSet {
			n.pbftMeta.curateMsg()
			if err := n.step2NextStage(ctx); err != nil {
				slog.ErrorContext(ctx, "step2NextStage failed", "err", err)
				if n.closeout != nil && n.closeout.commitFailed {
					break
				}
			}
		}

		if n.closeout != nil && n.closeout.requested {
			if err := n.advanceCLPAClose(ctx, time.Now()); err != nil {
				slog.ErrorContext(ctx, "CLPA closeout failed", "err", err)
			}
		} else if n.pbftMeta.lp.NodeID == n.pbftMeta.leader {
			// If this node is the leader and not proposed yet, try to propose one block.
			if n.pbftMeta.stage == stagePreprepare && !n.pbftMeta.proposed {
				if err := n.propose(ctx); err != nil {
					slog.ErrorContext(ctx, "propose failed", "err", err)
				}
			}
		} else if n.pbftMeta.catchupReady() {
			// If this node is not the leader, check whether to use catch-up.
			if err := n.catchUpStart(ctx); err != nil {
				slog.ErrorContext(ctx, "catchupStart failed", "err", err)
			}
		}
	}

	n.closeAll()
}

// registerHandleFunc registers all message handle functions.
func (n *Node) registerHandleFunc() {
	n.pbftMsgHandler[message.StopConsensusMessageType] = n.handleStopConsensus
	n.pbftMsgHandler[message.PreprepareMessageType] = n.handlePreprepare
	n.pbftMsgHandler[message.PrepareMessageType] = n.handlePrepare
	n.pbftMsgHandler[message.CommitMessageType] = n.handleCommit
	n.pbftMsgHandler[message.CatchupReqMessageType] = n.handleCatchupReq
	n.pbftMsgHandler[message.CatchupRespMessageType] = n.handleCatchupResp
	if n.closeout != nil {
		n.pbftMsgHandler[message.CLPACloseMessageType] = n.handleCLPAClose
	}
}

func (n *Node) handleMessage(ctx context.Context, msg *rpcserver.WrappedMsg) error {
	handleFunc, exist := n.pbftMsgHandler[msg.GetMsgType()]
	if !exist {
		if err := n.omh.HandleMsgOutsideShard(ctx, msg); err != nil {
			return fmt.Errorf("handleMsgOutsideShard failed: %w", err)
		}

		return nil
	}

	if err := handleFunc(ctx, msg.GetPayload()); err != nil {
		return fmt.Errorf("handle %s message failed: %w", msg.GetMsgType(), err)
	}

	return nil
}

func (n *Node) handleStopConsensus(ctx context.Context, _ []byte) error {
	if n.closeout != nil {
		n.closeout.requested = true
		return nil
	}
	n.pbftMeta.closed = true

	slog.InfoContext(ctx, "handle stop consensus message")

	return nil
}

func (n *Node) handlePreprepare(ctx context.Context, payload []byte) error {
	var ppMsg message.PreprepareMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&ppMsg); err != nil {
		return fmt.Errorf("decode preprepare msg: %w", err)
	}

	slog.InfoContext(
		ctx,
		"handle preprepare message: try to add it to the message pool",
		"shardID",
		ppMsg.ShardID,
		"nodeID",
		ppMsg.NodeID,
	)

	// ignore the out-of-date message
	if n.pbftMeta.curViewSeq.Compare(basicstructs.ViewSeq{View: ppMsg.View, Seq: ppMsg.Seq}) > 0 {
		slog.InfoContext(ctx, "handle out-of-date Preprepare, ignore it", "view", ppMsg.View, "seq", ppMsg.Seq)
		return nil
	}

	if err := n.iop.ValidateProposal(ctx, &ppMsg.P); err != nil {
		return fmt.Errorf("validate preprepare proposal err: %w", err)
	}

	if n.pbftMeta.cfg.ConsensusType == config.ShardCutterFTLConsensus && ppMsg.P.Block.Type != block.TxBlockType {
		digest, err := ppMsg.P.Hash()
		if err != nil {
			return fmt.Errorf("hash FTL proposal: %w", err)
		}

		if !bytes.Equal(digest, ppMsg.Digest) {
			return fmt.Errorf("FTL proposal digest mismatch")
		}
	}

	n.pbftMeta.msgPool.PushPreprepareMsg(&ppMsg)
	n.pbftMeta.updateLatestViewSeq(ppMsg.View, ppMsg.Seq)

	return nil
}

func (n *Node) handlePrepare(ctx context.Context, payload []byte) error {
	var pMsg message.PrepareMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&pMsg); err != nil {
		return fmt.Errorf("decode prepare msg: %w", err)
	}

	slog.InfoContext(
		ctx,
		"handle prepare message: try to add it to the message pool",
		"shardID",
		pMsg.ShardID,
		"nodeID",
		pMsg.NodeID,
	)

	// ignore the out-of-date message
	if n.pbftMeta.curViewSeq.Compare(basicstructs.ViewSeq{View: pMsg.View, Seq: pMsg.Seq}) > 0 {
		slog.InfoContext(ctx, "handle out-of-date Prepare, ignore it", "view", pMsg.View, "seq", pMsg.Seq)
		return nil
	}

	n.pbftMeta.msgPool.PushPrepareMsg(&pMsg)

	return nil
}

func (n *Node) handleCommit(ctx context.Context, payload []byte) error {
	var cMsg message.CommitMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&cMsg); err != nil {
		return fmt.Errorf("decode commit msg: %w", err)
	}

	slog.InfoContext(
		ctx,
		"handle commit message: try to add it to the message pool",
		"shardID",
		cMsg.ShardID,
		"nodeID",
		cMsg.NodeID,
	)

	// ignore the out-of-date message
	if n.pbftMeta.curViewSeq.Compare(basicstructs.ViewSeq{View: cMsg.View, Seq: cMsg.Seq}) > 0 {
		slog.InfoContext(ctx, "handle out-of-date Commit, ignore it", "view", cMsg.View, "seq", cMsg.Seq)
		return nil
	}

	n.pbftMeta.msgPool.PushCommitMsg(&cMsg)

	return nil
}

func (n *Node) handleCatchupReq(ctx context.Context, payload []byte) error {
	var crMsg message.CatchupReqMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&crMsg); err != nil {
		return fmt.Errorf("decode catchup req msg: %w", err)
	}

	slog.InfoContext(ctx, "handle catch up req message", "from shardID", crMsg.ShardID, "from nodeID", crMsg.NodeID)

	dest := nodetopo.NodeInfo{NodeID: crMsg.NodeID, ShardID: crMsg.ShardID}
	var blocks []block.Block
	var err error
	terminal := n.closeout != nil && n.closeout.targetSet
	if terminal {
		p, c := n.pbftMeta, n.closeout
		if p.lp.NodeID != p.leader ||
			crMsg.ShardID != p.lp.ShardID || crMsg.NodeID < 0 || crMsg.NodeID >= p.cfg.NodeNum ||
			crMsg.NodeID == p.leader || crMsg.StartBlockHeight <= 0 || uint64(crMsg.StartBlockHeight) > c.target.Height {
			return fmt.Errorf("invalid terminal catchup request")
		}
		if c.acknowledged[crMsg.NodeID] || c.sending(dest, message.CatchupRespMessageType) {
			return nil
		}
		blocks, err = n.bc.GetCatchupBatch(ctx, crMsg.StartBlockHeight, closeCatchupBatchSize)
	} else {
		blocks, err = n.bc.GetBlocksAfterHeight(ctx, crMsg.StartBlockHeight)
	}
	if err != nil {
		return fmt.Errorf("get blocks failed: %w", err)
	}

	proposals := make([]message.Proposal, len(blocks))
	for i, b := range blocks {
		proposals[i] = *message.WrapProposal(&b)
	}

	w, err := message.WrapMsg(&message.CatchupRespMsg{
		Proposals: proposals,
		NextView:  n.pbftMeta.curViewSeq.View,
		NextSeq:   n.pbftMeta.curViewSeq.Seq,
		ShardID:   n.pbftMeta.lp.ShardID,
		NodeID:    n.pbftMeta.lp.NodeID,
	})
	if err != nil {
		return fmt.Errorf("wrap message failed: %w", err)
	}

	if terminal {
		n.sendCloseout(ctx, dest, w)
	} else {
		go n.conn.SendMsg2Dest(ctx, dest, w)
	}

	return nil
}

func (n *Node) handleCatchupResp(ctx context.Context, payload []byte) error {
	var crMsg message.CatchupRespMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&crMsg); err != nil {
		return fmt.Errorf("decode catchup resp msg: %w", err)
	}

	slog.InfoContext(ctx, "handle catch up resp message")

	if n.pbftMeta.leader != crMsg.NodeID || (n.closeout != nil && crMsg.ShardID != n.pbftMeta.lp.ShardID) {
		return fmt.Errorf("the catchup response message is not from the leader, from nodeID=%d", crMsg.NodeID)
	}

	if n.closeout != nil && n.closeout.targetSet && n.bc.GetCurHeader().Number == n.closeout.target.Height {
		return nil
	}
	if !n.pbftMeta.catchupStarted {
		if n.closeout != nil {
			return nil // Delayed response to a previous request.
		}
		return fmt.Errorf("catchup resp message not started")
	}

	before := n.bc.GetCurHeader().Number

	// Add blocks.
	for _, p := range crMsg.Proposals {
		if n.closeout != nil {
			if p.Block == nil {
				return fmt.Errorf("missing CLPA catchup block")
			}

			// A replica can finish normal PBFT while its catchup response is in flight.
			if p.Block.Number <= n.bc.GetCurHeader().Number {
				continue
			}
			if n.closeout.targetSet && p.Block.Number > n.closeout.target.Height {
				return fmt.Errorf("catchup block exceeds terminal height")
			}
		}

		if ftl, ok := n.iop.(*insideop.ShardCutterOp); ok {
			if err := ftl.ValidateProposal(ctx, &p); err != nil {
				return fmt.Errorf("validate FTL catchup block: %w", err)
			}

			if err := ftl.ValidateNext(p.Block); err != nil {
				return fmt.Errorf("validate FTL catchup state: %w", err)
			}

			if err := ftl.ProposalCommitAndDeliver(ctx, false, &p); err != nil {
				return fmt.Errorf("apply FTL catchup block: %w", err)
			}
		} else if err := n.bc.AddBlock(ctx, p.Block); err != nil {
			return fmt.Errorf("add block failed, height=%d, err: %w", p.Block.Number, err)
		}

		if n.closeout != nil {
			slog.InfoContext(ctx, "block is added by catchup", "block height", p.Block.Number)

			if err := n.recordBlock(p.Block); err != nil {
				return fmt.Errorf("record catchup block: %w", err)
			}
		}
	}

	if n.closeout != nil {
		if n.closeout.targetSet {
			if n.bc.GetCurHeader().Number > before {
				n.closeout.nextRetry = time.Time{} // Request the next batch without waiting.
			}
			return nil
		}
		if n.bc.GetCurHeader().Number == before {
			n.pbftMeta.catchupStarted = false
			return nil
		}
	}

	// Set catchup states.
	next := basicstructs.ViewSeq{View: crMsg.NextView, Seq: crMsg.NextSeq}
	if n.closeout == nil || next.Compare(n.pbftMeta.curViewSeq) >= 0 {
		n.pbftMeta.catchupOverAndReset(next)
	} else {
		n.pbftMeta.catchupStarted = false
	}

	return nil
}

// step2NextStage steps to next pbft stage until it steps to the end
func (n *Node) step2NextStage(ctx context.Context) error {
	if ftl, ok := n.iop.(*insideop.ShardCutterOp); ok &&
		n.pbftMeta.stage == stagePreprepare && n.pbftMeta.curPreprepare != nil {
		b := n.pbftMeta.curPreprepare.P.Block
		if err := n.bc.ValidateNextBlock(b); err != nil {
			return err
		}
		if err := ftl.ValidateNext(b); err != nil {
			return fmt.Errorf("validate FTL proposal state: %w", err)
		}
	}
	for {
		oldStage, newStage, err := n.pbftMeta.step2Next()
		if err != nil {
			return fmt.Errorf("step2NextStage: %w", err)
		}
		// stages is unchanged, return
		if oldStage == newStage {
			return nil
		}

		switch newStage {
		case stagePreprepare:
			// deliver according to the last proposal
			if err = n.iop.ProposalCommitAndDeliver(
				ctx,
				n.pbftMeta.leader == n.pbftMeta.lp.NodeID,
				n.pbftMeta.lastProposal,
			); err != nil {
				if n.closeout != nil {
					n.closeout.commitFailed = true
				}
				return fmt.Errorf("commit and deliver a proposal failed: %w", err)
			}

			if n.pbftMeta.leader != n.pbftMeta.lp.NodeID && !config.IsCLPARelayConsensus(n.pbftMeta.cfg.ConsensusType) {
				return nil
			}
			// record this block
			if err = n.recordBlock(n.pbftMeta.lastProposal.Block); err != nil {
				return fmt.Errorf("record block failed: %w", err)
			}

			return nil
		case stagePrepare:
			// broadcast prepare message here
			if err = n.prepareBroadcast(ctx); err != nil {
				return fmt.Errorf("prepareBroadcast failed, err: %w", err)
			}
			// not return, go to next recursion
		case stageCommit:
			if err = n.commitBroadcast(ctx); err != nil {
				return fmt.Errorf("commitBroadcast failed, err: %w", err)
			}

			// not return, go to next recursion
		default:
			return fmt.Errorf("unknown stage: %d", newStage)
		}
	}
}

// propose build a proposal for this round and broadcast it to all followers.
func (n *Node) propose(ctx context.Context) error {
	if time.Since(n.pbftMeta.lastProposeTime) < time.Duration(n.pbftMeta.cfg.BlockInterval)*time.Millisecond {
		// not reach the block interval
		slog.Debug(
			"not the time to propose, ignore it",
			"time duration",
			time.Since(n.pbftMeta.lastProposeTime).Seconds(),
		)

		return nil
	}

	slog.Debug("try to propose")

	p, err := n.iop.BuildProposal(ctx)
	if err != nil {
		return fmt.Errorf("chain.GenerateBlock failed: %w", err)
	}

	// If the proposal is nil, skip this propose operation.
	if p == nil {
		return nil
	}

	// wrap and encode msg
	digest, err := p.Hash()
	if err != nil {
		return fmt.Errorf("CalcHash failed: %w", err)
	}

	ppMsg := &message.PreprepareMsg{
		P: *p, Digest: digest, Seq: n.pbftMeta.curViewSeq.Seq, View: n.pbftMeta.curViewSeq.View,
	}

	if err = n.broadcastMsgInnerShard(ctx, ppMsg); err != nil {
		return fmt.Errorf("broadcastMsgInnerShard failed: %w", err)
	}

	n.pbftMeta.proposed = true
	n.pbftMeta.lastProposeTime = time.Now()

	return nil
}

func (n *Node) prepareBroadcast(ctx context.Context) error {
	pMsg := &message.PrepareMsg{
		Digest:  n.pbftMeta.curPreprepare.Digest,
		View:    n.pbftMeta.curPreprepare.View,
		Seq:     n.pbftMeta.curPreprepare.Seq,
		ShardID: n.pbftMeta.lp.ShardID,
		NodeID:  n.pbftMeta.lp.NodeID,
	}

	return n.broadcastMsgInnerShard(ctx, pMsg)
}

func (n *Node) commitBroadcast(ctx context.Context) error {
	cMsg := &message.CommitMsg{
		Digest:  n.pbftMeta.curPreprepare.Digest,
		View:    n.pbftMeta.curPreprepare.View,
		Seq:     n.pbftMeta.curPreprepare.Seq,
		ShardID: n.pbftMeta.lp.ShardID,
		NodeID:  n.pbftMeta.lp.NodeID,
	}

	return n.broadcastMsgInnerShard(ctx, cMsg)
}

func (n *Node) catchUpStart(ctx context.Context) error {
	terminal := n.closeout != nil && n.closeout.targetSet
	// Send the catchup message to the leader.
	leader, err := n.resolver.GetLeader(n.pbftMeta.lp.ShardID)
	if err != nil {
		return fmt.Errorf("get leader failed: %w", err)
	}

	w, err := message.WrapMsg(&message.CatchupReqMsg{
		StartBlockHeight: int64(n.bc.GetCurHeader().Number) + 1,
		ShardID:          n.pbftMeta.lp.ShardID,
		NodeID:           n.pbftMeta.lp.NodeID,
	})
	if err != nil {
		return fmt.Errorf("wrap message failed: %w", err)
	}

	if terminal {
		n.sendCloseout(ctx, leader, w)
	} else {
		n.conn.SendMsg2Dest(ctx, leader, w)
	}
	n.pbftMeta.catchupStarted = true

	return nil
}

func (n *Node) broadcastMsgInnerShard(ctx context.Context, msg any) error {
	w, err := message.WrapMsg(msg)
	if err != nil {
		return fmt.Errorf("message.WrapMsg failed: %w", err)
	}

	shardNeighbors, err := n.resolver.GetNodesInShard(n.pbftMeta.lp.ShardID)
	if err != nil {
		return fmt.Errorf("GetNodesInShard failed: %w", err)
	}

	n.conn.GroupBroadcastMessage(ctx, shardNeighbors, w)

	return nil
}

func (n *Node) recordBlock(b *block.Block) error {
	if n.closeout != nil {
		committed := *b
		committed.Header = n.bc.GetCurHeader()
		if committed.Number != b.Number {
			return fmt.Errorf("recorded height %d differs from committed height %d", b.Number, committed.Number)
		}
		if b.Type == block.MigrationBlockType && n.pbftMeta.lp.NodeID == n.pbftMeta.leader {
			for _, state := range b.MigratedStates {
				if state.ShardLocation == uint64(n.pbftMeta.lp.ShardID) {
					n.closeout.migratedAccounts++
				}
			}
		}
		b = &committed
	}

	line, err := block.ConvertBlock2Line(b)
	if err != nil {
		return fmt.Errorf("ConvertBlock2Line failed: %w", err)
	}

	if err = n.csw.WriteLine2CSV(line); err != nil {
		return fmt.Errorf("WriteLine2CSV failed: %w", err)
	}

	return nil
}

func (n *Node) closeAll() {
	slog.Info("consensus node is closing")

	n.conn.Close()
	_ = n.bc.Close()
	_ = n.csw.Close()
}
