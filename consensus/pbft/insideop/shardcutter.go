package insideop

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"log/slog"
	"math/big"
	"slices"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/insideop/txblockop"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// ShardCutterOp runs the payer lock, destination install, routing announcement,
// and credit settlement as PBFT decisions. Only leaders exchange phase messages.
type ShardCutterOp struct {
	*DynamicShardOp
	relay *txblockop.RelayTxBlockOp

	pending *message.CLPARepartitionStartMsg
	epoch   uint64
	phase   uint8
	plan    block.MigrationOpt
	origins map[account.Address]uint64
	targets map[account.Address]uint64
	sent    []*account.State
	held    []transaction.Transaction
	mail    map[uint8]map[int64]message.FTLMigrationMsg

	MigrationStats FTLStats
}

// FTLStats counts work on the shard leader.
type FTLStats struct {
	MigratedAccounts, HeldPayerTxs, ConcurrentTxSegments int
}

func NewShardCutterOp(dynamic *DynamicShardOp) *ShardCutterOp {
	return &ShardCutterOp{
		DynamicShardOp: dynamic, relay: dynamic.tbo.(*txblockop.RelayTxBlockOp),
		mail: make(map[uint8]map[int64]message.FTLMigrationMsg),
	}
}

func (c *ShardCutterOp) HandleMsgOutsideShard(_ context.Context, msg *rpcserver.WrappedMsg) error {
	dec := gob.NewDecoder(bytes.NewReader(msg.GetPayload()))
	switch msg.GetMsgType() {
	case message.ReceiveTxsMessageType:
		var received message.ReceiveTxsMsg
		if err := dec.Decode(&received); err != nil {
			return fmt.Errorf("decode relay txs: %w", err)
		}

		return c.txPool.AddTxs(received.Txs)
	case message.CLPARepartitionStartMessageType:
		var start message.CLPARepartitionStartMsg
		if err := dec.Decode(&start); err != nil {
			return fmt.Errorf("decode FTL plan: %w", err)
		}

		if start.Epoch != int64(c.epoch)+1 || c.phase != 0 {
			return fmt.Errorf("unexpected FTL plan epoch %d in epoch %d phase %d", start.Epoch, c.epoch, c.phase)
		}

		for _, shard := range start.ModifiedMap {
			if shard < 0 || int64(shard) >= c.cfg.ShardNum {
				return fmt.Errorf("invalid FTL plan destination %d", shard)
			}
		}

		if c.pending == nil {
			c.pending = &start
		}
	case message.FTLMigrationMessageType:
		var batch message.FTLMigrationMsg
		if err := dec.Decode(&batch); err != nil {
			return fmt.Errorf("decode FTL batch: %w", err)
		}

		return c.receivePhase(batch)
	default:
		return fmt.Errorf("unknown FTL message type %s", msg.GetMsgType())
	}

	return nil
}

func (c *ShardCutterOp) receivePhase(batch message.FTLMigrationMsg) error {
	if batch.DestShard != c.lp.ShardID || batch.SrcShard < 0 || batch.SrcShard >= c.cfg.ShardNum ||
		batch.Phase < block.FTLLockBlockType || batch.Phase > block.FTLAnnounceBlockType {
		return fmt.Errorf("invalid FTL migration batch")
	}
	// Shards can commit the lock at different heights. Stale delivery cannot be applied twice.
	expected := c.epoch
	if c.phase == 0 {
		expected++
	}

	if batch.Epoch < expected {
		return nil
	}

	if batch.Epoch != expected {
		return fmt.Errorf("unexpected FTL batch epoch %d, want %d", batch.Epoch, expected)
	}

	byShard := c.mail[batch.Phase]
	if byShard == nil {
		byShard = make(map[int64]message.FTLMigrationMsg)
		c.mail[batch.Phase] = byShard
	}

	if _, exists := byShard[batch.SrcShard]; !exists {
		byShard[batch.SrcShard] = batch
	}

	return nil
}

func (c *ShardCutterOp) BuildProposal(ctx context.Context) (*message.Proposal, error) {
	kind := uint8(block.TxBlockType)
	epoch := c.epoch

	var (
		opt block.MigrationOpt
		err error
	)

	switch {
	case c.phase == 0 && c.pending != nil:
		kind, epoch = block.FTLLockBlockType, uint64(c.pending.Epoch)
		for addr, target := range c.pending.ModifiedMap {
			opt.MigratedStates = append(opt.MigratedStates, planEntry(addr, uint64(target)))
		}

		opt = sortedMigration(opt.MigratedStates)
	case c.phase != 0 && len(c.mail[c.phase]) == int(c.cfg.ShardNum):
		kind = c.phase + 1
		switch kind {
		case block.FTLInstallBlockType, block.FTLSettleBlockType:
			opt, err = c.collectStates()
			if err != nil {
				return nil, err
			}
		case block.FTLAnnounceBlockType:
			opt = c.plan
		}
	}

	txs, err := c.packValidTxsInRelay(ctx, int(c.cfg.BlockSizeLimit), func(tx transaction.Transaction) bool {
		if !c.payerLocked(tx) {
			return false
		}

		c.held = append(c.held, tx)

		return true
	})
	if err != nil {
		return nil, err
	}

	p, err := c.relay.BuildRelayProposal(ctx, txs, kind, opt)
	if err != nil {
		return nil, err
	}

	if kind != block.TxBlockType {
		p.Block.Epoch = epoch
	}

	return p, nil
}

func (c *ShardCutterOp) ValidateProposal(ctx context.Context, p *message.Proposal) error {
	if p.Block == nil {
		return fmt.Errorf("missing FTL block")
	}

	return c.chain.ValidateBlock(ctx, p.Block)
}

// ValidateNext runs once the predecessor has been applied, even if the proposal arrived early.
func (c *ShardCutterOp) ValidateNext(b *block.Block) error {
	for _, tx := range b.TxList {
		if c.payerLocked(tx) {
			return fmt.Errorf("FTL locked payer %x", tx.Sender)
		}
	}

	switch b.Type {
	case block.TxBlockType:
		if b.Epoch != 0 || len(b.MigratedAddrs) != 0 {
			return fmt.Errorf("unexpected FTL data in transaction block")
		}
	case block.FTLLockBlockType, block.FTLInstallBlockType, block.FTLAnnounceBlockType, block.FTLSettleBlockType:
		kind, epoch := c.phase+1, c.epoch
		if c.phase == 0 {
			kind, epoch = block.FTLLockBlockType, epoch+1
		}

		if b.Type != kind || b.Epoch != epoch {
			return fmt.Errorf("unexpected FTL block phase %d epoch %d", b.Type, b.Epoch)
		}

		if err := c.validateMigration(b); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown FTL block type %d", b.Type)
	}

	return nil
}

func (c *ShardCutterOp) payerLocked(tx transaction.Transaction) bool {
	_, migrating := c.targets[tx.Sender]
	return migrating && tx.RelayStage != transaction.Relay2Tx
}

func (c *ShardCutterOp) validateMigration(b *block.Block) error {
	plan := b.Type == block.FTLLockBlockType || b.Type == block.FTLAnnounceBlockType

	expected := 0
	if b.Type == block.FTLAnnounceBlockType {
		expected = len(c.targets)
	} else if !plan {
		for _, target := range c.targets {
			if target == uint64(c.lp.ShardID) {
				expected++
			}
		}
	}

	if len(b.MigratedStates) != len(b.MigratedAddrs) ||
		(b.Type != block.FTLLockBlockType && len(b.MigratedStates) != expected) {
		return fmt.Errorf("incomplete FTL phase %d migration data", b.Type)
	}

	for i, s := range b.MigratedStates {
		if s.Address != b.MigratedAddrs[i] || s.ShardLocation >= uint64(c.cfg.ShardNum) ||
			s.Balance == nil || s.Balance.Sign() < 0 || s.Balance.BitLen() > 256 ||
			len(s.Code) != 0 || len(s.StorageRoot) != 0 ||
			(i > 0 && bytes.Compare(b.MigratedAddrs[i-1][:], s.Address[:]) >= 0) {
			return fmt.Errorf("invalid FTL migration entry %x", s.Address)
		}

		if plan && (s.Balance.Sign() != 0 || s.Nonce != 0) {
			return fmt.Errorf("unexpected account state in FTL routing plan")
		}

		if b.Type != block.FTLLockBlockType {
			target, ok := c.targets[s.Address]
			if !ok || target != s.ShardLocation || (!plan && target != uint64(c.lp.ShardID)) {
				return fmt.Errorf("unexpected FTL target for %x", s.Address)
			}
		}
	}

	return nil
}

func (c *ShardCutterOp) ProposalCommitAndDeliver(ctx context.Context, leader bool, p *message.Proposal) error {
	b := p.Block
	if err := c.relay.BlockCommitAndDeliver(ctx, leader, b); err != nil {
		return err
	}

	if leader && c.phase != 0 {
		c.MigrationStats.ConcurrentTxSegments += len(b.TxList)
	}

	switch b.Type {
	case block.FTLLockBlockType:
		c.phase, c.epoch = b.Type, b.Epoch
		c.plan, c.pending = b.MigrationOpt, nil
		c.targets = make(map[account.Address]uint64, len(b.MigratedAddrs))
		c.origins = make(map[account.Address]uint64, len(b.MigratedAddrs))

		states, err := c.chain.GetAccountStates(ctx, b.MigratedAddrs)
		if err != nil {
			return fmt.Errorf("read FTL source snapshots: %w", err)
		}

		for i, s := range states {
			target := b.MigratedStates[i].ShardLocation
			c.targets[s.Address] = target

			c.origins[s.Address] = s.ShardLocation
			if s.ShardLocation == uint64(c.lp.ShardID) && target != s.ShardLocation {
				c.sent = append(c.sent, s)
			}
		}

		if leader {
			return c.broadcastPhase(ctx, c.sent)
		}
	case block.FTLInstallBlockType:
		c.phase = b.Type
		if leader {
			return c.broadcastPhase(ctx, nil)
		}
	case block.FTLAnnounceBlockType:
		c.phase = b.Type
		if leader {
			return c.sendCreditDeltas(ctx)
		}
	case block.FTLSettleBlockType:
		c.chain.UpdateEpoch(int64(b.Epoch))

		if err := c.txPool.AddTxs(c.held); err != nil {
			return fmt.Errorf("release FTL held payers: %w", err)
		}

		if leader {
			c.MigrationStats.MigratedAccounts += len(c.sent)
			c.MigrationStats.HeldPayerTxs += len(c.held)
		}

		c.phase, c.held, c.sent = 0, nil, nil
		c.plan, c.origins, c.targets = block.MigrationOpt{}, nil, nil
		clear(c.mail)
	}

	return nil
}

func (c *ShardCutterOp) collectStates() (block.MigrationOpt, error) {
	var states []account.State

	seen := make(map[account.Address]bool)

	for src, batch := range c.mail[c.phase] {
		for _, s := range batch.States {
			origin, ok := c.origins[s.Address]
			if !ok || origin != uint64(src) || s.ShardLocation != c.targets[s.Address] ||
				s.ShardLocation != uint64(c.lp.ShardID) || seen[s.Address] {
				return block.MigrationOpt{}, fmt.Errorf("invalid FTL account %x from shard %d", s.Address, src)
			}

			seen[s.Address] = true
			states = append(states, s)
		}
	}

	return sortedMigration(states), nil
}

func (c *ShardCutterOp) sendCreditDeltas(ctx context.Context) error {
	addrs := make([]account.Address, len(c.sent))
	for i, s := range c.sent {
		addrs[i] = s.Address
	}

	final, err := c.chain.GetAccountStates(ctx, addrs)
	if err != nil {
		return fmt.Errorf("read FTL cutover balances: %w", err)
	}

	for i, s := range final {
		s.Balance.Sub(s.Balance, c.sent[i].Balance)

		s.Nonce = 0
		if s.Balance.Sign() < 0 {
			return fmt.Errorf("locked FTL account %x was debited", s.Address)
		}
	}

	return c.broadcastPhase(ctx, final)
}

func (c *ShardCutterOp) broadcastPhase(ctx context.Context, states []*account.State) error {
	batches := make([]message.FTLMigrationMsg, c.cfg.ShardNum)
	for i := range batches {
		batches[i] = message.FTLMigrationMsg{
			SrcShard: c.lp.ShardID, DestShard: int64(i), Epoch: c.epoch, Phase: c.phase,
		}
	}

	for _, state := range states {
		dst := c.targets[state.Address]
		s := *state
		s.ShardLocation = dst
		batches[dst].States = append(batches[dst].States, s)
	}

	wrapped := make(map[nodetopo.NodeInfo]*rpcserver.WrappedMsg, len(batches)-1)
	for i, batch := range batches {
		if int64(i) == c.lp.ShardID {
			if err := c.receivePhase(batch); err != nil {
				return err
			}

			continue
		}

		leader, err := c.resolver.GetLeader(int64(i))
		if err != nil {
			return fmt.Errorf("get FTL leader: %w", err)
		}

		w, err := message.WrapMsg(&batch)
		if err != nil {
			return fmt.Errorf("wrap FTL phase: %w", err)
		}

		wrapped[leader] = w
	}

	c.conn.MSendDifferentMessages(ctx, wrapped)
	slog.InfoContext(ctx, "FTL phase committed", "phase", c.phase, "epoch", c.epoch)

	return nil
}

func planEntry(addr account.Address, target uint64) account.State {
	return account.State{Address: addr, ShardLocation: target, Balance: new(big.Int)}
}

func sortedMigration(states []account.State) block.MigrationOpt {
	slices.SortFunc(states, func(a, b account.State) int { return bytes.Compare(a.Address[:], b.Address[:]) })

	addrs := make([]account.Address, len(states))
	for i, s := range states {
		addrs[i] = s.Address
	}

	return block.MigrationOpt{MigratedAddrs: addrs, MigratedStates: states}
}
