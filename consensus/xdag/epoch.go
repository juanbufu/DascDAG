package xdag

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/election"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

const (
	// epochIntervals is the epoch length in block intervals (bounded below by minEpochDuration).
	epochIntervals   = 5
	minEpochDuration = 3 * time.Second
	// viewTimeoutIntervals is the committee view-change timeout in block intervals.
	viewTimeoutIntervals = 2
	minViewTimeout       = 1500 * time.Millisecond
	maxFutureMsgs        = 4096
	maxRetryMsgs         = 256

	shardRootDomain    = "xdag/committee/shard-root/v1"
	crossDigestDomain  = "xdag/committee/cross-shard-digest/v1"
	crlSignatureDomain = "xdag/ca/crl/v1"
)

// caOperator is the node that publishes the CA's signed CRL messages (any node could; the CA key
// is simulation material known to all nodes, see identity.go).
var caOperator = nodetopo.NodeInfo{ShardID: 0, NodeID: 0}

// epochInstance is the committee state of one epoch.
type epochInstance struct {
	epoch      uint64
	seed       [32]byte
	quota      *election.QuotaResult
	elected    *election.Committee
	com        *committee.Committee
	members    []nodetopo.NodeInfo
	seat       int
	replica    *committee.Replica
	electionNs int64

	startedAt, closeAt, vcDeadline time.Time
	closed, decided                bool
	// active is set once the elected committee of this epoch is known locally; rootSent once the
	// coordinator reported its shard root to that committee.
	active, rootSent bool
	// rootSentAt / rootSentSeq: when and with which clean cut the coordinator last reported.
	rootSentAt  time.Time
	rootSentSeq uint64

	roots        map[int64]*message.CommitteeShardRootMsg
	proposedView map[[2]uint64]bool // (seq, view) already proposed
	retry        []*committee.CommitteeMsg

	// Root chain of the epoch: replica decides block seq; head is the digest of the last decided
	// block; view carries over from block to block; seqBuf holds messages of later blocks.
	seq    uint64
	head   [32]byte
	view   uint64
	seqBuf map[uint64][]*committee.CommitteeMsg
	// ahead holds verified regular blocks decided by the rest of the committee beyond seq; a lagging
	// member adopts them in chain order (catch-up, like PBFT state transfer).
	ahead map[uint64]*committee.EpochRootBlock
}

// epochManager drives elections and the committee PBFT root chain.
type epochManager struct {
	cfg config.ConsensusNodeCfg
	lp  config.LocalParams
	ids *identities

	cur    *epochInstance
	prev   *epochInstance
	future map[uint64][]any

	rounds      map[uint64]*electionRound
	electionBuf map[uint64][]any
	evidence    map[string]committee.Evidence

	snapshots      int64
	viewChanges    int64
	silentPrimary  int64
	lastReject     string
	catchUps       int64
	finalitySumNs  int64
	lastFinalityNs int64
	lastRoot       *committee.EpochRootBlock
}

func newEpochManager(cfg config.ConsensusNodeCfg, lp config.LocalParams, ids *identities) (*epochManager, error) {
	m := &epochManager{
		cfg: cfg, lp: lp, ids: ids, future: make(map[uint64][]any),
		rounds: make(map[uint64]*electionRound), electionBuf: make(map[uint64][]any),
		evidence: make(map[string]committee.Evidence),
	}

	// Fail closed: the epoch-0 quota over the full organizations must be feasible.
	counts := make([]int, cfg.ShardNum)
	for i := range counts {
		counts[i] = int(cfg.NodeNum)
	}

	q, err := allocateQuota(cfg.DAG, counts)
	if err != nil {
		return nil, err
	}

	m.cur = newEpochInstance(0)
	m.cur.quota = q

	return m, nil
}

func newEpochInstance(epoch uint64) *epochInstance {
	return &epochInstance{
		epoch: epoch, seat: -1,
		roots: make(map[int64]*message.CommitteeShardRootMsg), proposedView: make(map[[2]uint64]bool),
		seqBuf: make(map[uint64][]*committee.CommitteeMsg),
	}
}

func (m *epochManager) epochDuration() time.Duration {
	intervals := int64(epochIntervals)
	if m.cfg.DAG.EpochIntervals > 0 {
		intervals = int64(m.cfg.DAG.EpochIntervals)
	}

	return max(time.Duration(intervals*m.cfg.BlockInterval)*time.Millisecond, minEpochDuration)
}

func (m *epochManager) viewTimeout() time.Duration {
	return max(time.Duration(viewTimeoutIntervals*m.cfg.BlockInterval)*time.Millisecond, minViewTimeout)
}

// maxShardSeatRatio returns max_i L_i / L of an allocation.
func maxShardSeatRatio(q *election.QuotaResult) float64 {
	if q == nil || q.Total == 0 {
		return 0
	}

	best := 0

	for _, l := range q.Quotas {
		best = max(best, l)
	}

	return float64(best) / float64(q.Total)
}

// beginEpoch starts inst on the shard-layer clock, starts the elections of this and the next
// epoch, and activates the committee as soon as its election is complete.
func (n *Node) beginEpoch(ctx context.Context, inst *epochInstance, now time.Time) {
	if n.ep.cur != inst {
		n.ep.prev = n.ep.cur
	}

	inst.startedAt = now
	inst.closeAt = now.Add(n.ep.epochDuration())
	n.ep.cur = inst

	r := n.round(ctx, inst.epoch, now)
	n.round(ctx, inst.epoch+1, now)

	if r.quota != nil {
		inst.quota = r.quota
	} else if inst.quota == nil {
		inst.quota = &election.QuotaResult{}
	}

	if r.ready && !inst.active {
		n.activateEpoch(ctx, inst, r)
	}
}

// activateEpoch installs the elected committee: creates the local replica (if elected) and replays
// buffered messages.
func (n *Node) activateEpoch(ctx context.Context, inst *epochInstance, r *electionRound) {
	inst.active = true
	inst.com, inst.members, inst.seat, inst.electionNs = r.com, r.members, r.seat, r.readyNs

	if prev := n.ep.prev; prev != nil {
		n.cross.prevCom = prev.com
	}

	n.beginCrossEpoch(ctx, inst, time.Now())
	n.newSeqReplica(ctx, inst)

	slog.InfoContext(ctx, "committee epoch started", "epoch", inst.epoch, "committee size", inst.quota.Total,
		"quotas", inst.quota.Quotas, "quota mode", inst.quota.Mode, "guarantee", inst.quota.GuaranteeLabel,
		"seat", inst.seat, "election ms", float64(inst.electionNs)/1e6)

	buffered := n.ep.future[inst.epoch]
	delete(n.ep.future, inst.epoch)

	for _, b := range buffered {
		switch v := b.(type) {
		case *committee.CommitteeMsg:
			n.onCommitteeMsg(ctx, v)
		case *message.CommitteeShardRootMsg:
			n.onShardRoot(ctx, v)
		}
	}
}

func (n *Node) bufferFuture(epoch uint64, v any) {
	total := 0
	for _, l := range n.ep.future {
		total += len(l)
	}

	if total < maxFutureMsgs {
		n.ep.future[epoch] = append(n.ep.future[epoch], v)
	}
}

// newSeqReplica creates this member's PBFT replica for root-chain block inst.seq and replays
// messages that arrived for it early.
func (n *Node) newSeqReplica(ctx context.Context, inst *epochInstance) {
	inst.replica, inst.retry, inst.vcDeadline = nil, nil, time.Time{}

	if inst.seat < 0 {
		return
	}

	rep, err := committee.NewReplica(committee.ReplicaConfig{
		Committee:                    inst.com,
		Seat:                         inst.seat,
		PrivateKey:                   n.self.priv,
		CA:                           n.ids.ca,
		ValidateProposal:             n.validateProposal,
		ProposalSource:               func(uint64) (*committee.EpochSnapshotProposal, error) { return n.buildNext(inst) },
		Seq:                          inst.seq,
		InitialView:                  inst.view,
		ValidateNewViewBeforeAdvance: n.cfg.DAG.CommitteeLivenessFix,
	})
	if err != nil {
		slog.ErrorContext(ctx, "create committee replica failed", "epoch", inst.epoch, "seq", inst.seq, "err", err)
		return
	}

	inst.replica = rep

	buffered := inst.seqBuf[inst.seq]
	delete(inst.seqBuf, inst.seq)

	for _, cm := range buffered {
		n.onCommitteeMsg(ctx, cm)
	}
}

// cutLag is how old a clean cut must be before the coordinator reports it: six delay bounds (the
// members' confirmation settles 2*Delta after the coordinator's at most, plus propagation slack).
func (n *Node) cutLag() time.Duration {
	return 6 * time.Duration(orDefault(n.cfg.DAG.DelayBoundMs, 500)) * time.Millisecond
}

// rootsReady reports whether the roots of every non-revoked shard are in.
func (n *Node) rootsReady(inst *epochInstance) bool {
	for s := range n.cfg.ShardNum {
		if _, ok := inst.roots[s]; !ok && !n.ids.ca.IsRevoked(orgIDOf(s), -1, -1) {
			return false
		}
	}

	return true
}

// hasRootWork reports whether the committee has a block to agree on.
func (n *Node) hasRootWork(inst *epochInstance) bool {
	return len(n.nextRegular()) > 0 || (inst.closed && n.rootsReady(inst))
}

// epochTick advances the committee root chain of the current epoch.
func (n *Node) epochTick(ctx context.Context, now time.Time) error {
	inst := n.ep.cur
	if inst.decided {
		return nil
	}

	if !inst.closed && !now.Before(inst.closeAt) {
		inst.closed = true
	}

	// The shard root goes to the epoch's committee, so it waits until that committee is known.
	if inst.closed && inst.active && !inst.rootSent && n.isCoordinator() {
		if cr, ok := n.ledger.reportableCut(now, n.cutLag()); ok {
			inst.rootSent = true
			n.anchor.rootSent()

			if err := n.sendShardRoot(ctx, inst, cr, now); err != nil {
				return err
			}
		}
	}

	// While the snapshot is undecided the coordinator reports newer clean cuts: a member that cannot
	// reproduce the reported cut (it executed through a different intermediate order there) will
	// reproduce a later one, so no single report can lock the epoch.
	rootResendEvery := n.ep.viewTimeout()
	if n.cfg.DAG.CommitteeLivenessFix {
		rootResendEvery /= 2
	}

	if inst.rootSent && !inst.decided && n.isCoordinator() && now.Sub(inst.rootSentAt) >= rootResendEvery {
		if cr, ok := n.ledger.reportableCut(now, n.cutLag()); ok && cr.seq > inst.rootSentSeq {
			if err := n.sendShardRoot(ctx, inst, cr, now); err != nil {
				return err
			}
		}
	}

	if inst.replica == nil {
		return nil
	}

	n.retryBuffered(ctx, inst)

	if inst.decided || inst.replica == nil {
		return nil
	}

	n.collectEvidence(inst)

	if err := n.maybeProposeNext(ctx, inst); err != nil {
		return err
	}

	if inst.decided || inst.replica == nil {
		return nil
	}

	// A block the committee should agree on but does not within a view timeout replaces the primary.
	switch {
	case !n.hasRootWork(inst):
		inst.vcDeadline = time.Time{}
	case inst.vcDeadline.IsZero():
		inst.vcDeadline = now.Add(n.ep.viewTimeout())
	case now.After(inst.vcDeadline):
		inst.vcDeadline = now.Add(n.ep.viewTimeout())

		out, err := inst.replica.TriggerViewChange()
		if err != nil {
			return fmt.Errorf("trigger view change: %w", err)
		}

		slog.InfoContext(ctx, "committee view change triggered", "epoch", inst.epoch, "seq", inst.seq,
			"new view", inst.replica.View())
		n.sendCommitteeMsgs(ctx, inst, out)
	}

	n.checkFinalized(ctx, inst)

	return nil
}

func (n *Node) retryBuffered(ctx context.Context, inst *epochInstance) {
	pending := inst.retry
	inst.retry = nil

	for _, cm := range pending {
		n.onCommitteeMsg(ctx, cm)
	}
}

// maybeProposeNext lets the primary of the current view propose the next root-chain block: B_H^e
// once the epoch is closed and every shard root is in, otherwise a regular block over the queued
// inter-shard batches. Fault injection: the primaries of views < FaultyCommitteeNodes stay silent.
func (n *Node) maybeProposeNext(ctx context.Context, inst *epochInstance) error {
	r := inst.replica
	view := r.View()
	key := [2]uint64{inst.seq, view}

	if r.InViewChange() || inst.proposedView[key] || inst.com.Primary(view) != inst.seat {
		return nil
	}

	p, err := n.buildNext(inst)
	if errors.Is(err, committee.ErrNoProposal) {
		return nil
	}

	if err != nil {
		return err
	}

	if n.silentPrimary(view) {
		inst.proposedView[key] = true
		n.ep.silentPrimary++

		slog.InfoContext(ctx, "fault injection: committee primary stays silent", "epoch", inst.epoch, "view", view)

		return nil
	}

	out, err := r.Propose(p)
	if err != nil {
		if errors.Is(err, committee.ErrProposalRejected) {
			return nil // own shard has not reached the root / deductions yet; retry next tick
		}

		return fmt.Errorf("propose root-chain block: %w", err)
	}

	inst.proposedView[key] = true
	n.sendCommitteeMsgs(ctx, inst, out)
	n.checkFinalized(ctx, inst)

	return nil
}

// buildNext builds the next root-chain block. It only reads state, because it also runs as the
// replica's ProposalSource while the replica holds its lock.
func (n *Node) buildNext(inst *epochInstance) (*committee.EpochSnapshotProposal, error) {
	if inst.closed && n.rootsReady(inst) {
		return n.buildProposal(inst)
	}

	if b := n.nextRegular(); len(b) > 0 {
		return committee.NewRegularProposal(inst.epoch, inst.seq, inst.head, b), nil
	}

	return nil, committee.ErrNoProposal
}

func (n *Node) silentPrimary(view uint64) bool {
	return n.cfg.DAG.FaultyCommitteeNodes > 0 && view < uint64(n.cfg.DAG.FaultyCommitteeNodes)
}

// collectEvidence keeps the equivocation evidence of organizations that are not revoked yet.
func (n *Node) collectEvidence(inst *epochInstance) {
	if inst.replica == nil {
		return
	}

	for _, e := range inst.replica.Evidence() {
		org := e.OrgID()
		if _, have := n.ep.evidence[org]; have || n.ids.ca.IsRevoked(org, -1, -1) {
			continue
		}

		if committee.VerifyEvidence(&e, n.ids.ca) == nil {
			n.ep.evidence[org] = e
		}
	}
}

// pendingRevocations returns the organizations to revoke with their evidence, sorted.
func (n *Node) pendingRevocations() (committee.CRLUpdate, []committee.Evidence) {
	var (
		u  committee.CRLUpdate
		ev []committee.Evidence
	)

	for org, e := range n.ep.evidence {
		if !n.ids.ca.IsRevoked(org, -1, -1) {
			u.RevokedOrgs = append(u.RevokedOrgs, org)
			ev = append(ev, e)
		}
	}

	sort.Strings(u.RevokedOrgs)
	sort.Slice(ev, func(i, j int) bool { return ev[i].OrgID() < ev[j].OrgID() })

	return u, ev
}

func (n *Node) buildProposal(inst *epochInstance) (*committee.EpochSnapshotProposal, error) {
	roots := make([][32]byte, n.cfg.ShardNum)
	cuts := make([][32]byte, n.cfg.ShardNum)

	for s := range n.cfg.ShardNum {
		if n.ids.ca.IsRevoked(orgIDOf(s), -1, -1) {
			continue // an isolated (revoked) organization contributes a zero root and cut, reported or not
		}

		r, ok := inst.roots[s]
		if !ok {
			return nil, fmt.Errorf("%w: missing root of shard %d", committee.ErrNoProposal, s)
		}

		roots[s] = r.StateRoot
		cuts[s] = r.CutHash
	}

	// B_H^e anchors the epoch's regular blocks: CrossShardDigest is the head of the root chain.
	digest := inst.head

	// Evidence is collected outside the replica lock (see epochTick / onCommitteeMsg): this function
	// also runs as the replica's ProposalSource while the replica holds its lock.
	revoke, evidence := n.pendingRevocations()

	p, err := committee.NewEpochSnapshotProposal(inst.epoch, roots, digest, revoke)
	if err != nil {
		return nil, fmt.Errorf("new epoch snapshot proposal: %w", err)
	}

	p.Evidence = evidence
	p.ShardCuts = cuts
	p.Seq, p.PrevHash = inst.seq, inst.head

	return p, nil
}

// validateProposal checks the proposal against this node's own view: its shard's root must be a
// root this node's ledger has reached, and revocations must match the revocation policy.
func (n *Node) validateProposal(p *committee.EpochSnapshotProposal) error {
	inst := n.ep.cur
	if p.Epoch != inst.epoch || p.Seq != inst.seq || p.PrevHash != inst.head {
		return fmt.Errorf("block %d/%d does not extend the local root chain head", p.Epoch, p.Seq)
	}

	if p.Kind == committee.KindRegular {
		return n.validateRegular(p)
	}

	if int64(len(p.ShardRoots)) != n.cfg.ShardNum || p.CrossShardDigest != inst.head {
		return fmt.Errorf("proposal has %d shard roots, want %d", len(p.ShardRoots), n.cfg.ShardNum)
	}

	for s := range n.cfg.ShardNum {
		if n.ids.ca.IsRevoked(orgIDOf(s), -1, -1) && p.ShardRoots[s] != ([32]byte{}) {
			return fmt.Errorf("revoked shard %d must contribute a zero root", s)
		}
	}

	// The own shard's root is checked by reproducing it: the root of the named clean cut in this
	// node's ledger. A cut this node has not passed (or passed without a clean confirmation) is not
	// rejected for good: the coordinator reports newer cuts until one is reproducible.
	if len(p.ShardCuts) != len(p.ShardRoots) {
		return fmt.Errorf("proposal has %d shard cuts for %d roots", len(p.ShardCuts), len(p.ShardRoots))
	}

	cut, root := p.ShardCuts[n.lp.ShardID], p.ShardRoots[n.lp.ShardID]

	if cr, ok := n.ledger.cutRoots[cut]; !ok {
		return fmt.Errorf("shard %d cut %x not (yet) a clean cut of the local ledger", n.lp.ShardID, cut[:4])
	} else if cr.root != root {
		return fmt.Errorf("shard %d cut %x: root %x differs from the local root %x", n.lp.ShardID, cut[:4], root[:4], cr.root[:4])
	}

	// A proposal must not omit an organization this member holds evidence against; a faulty primary
	// that protects itself is thus replaced by a view change.
	for org := range n.ep.evidence {
		if !n.ids.ca.IsRevoked(org, -1, -1) && !slices.Contains(p.Revocations.RevokedOrgs, org) {
			return fmt.Errorf("proposal omits the revocation of %q despite evidence", org)
		}
	}

	// Every revocation must be justified by verifiable equivocation evidence of that organization.
	if len(p.Revocations.RevokedNodes) != 0 || len(p.Evidence) != len(p.Revocations.RevokedOrgs) {
		return fmt.Errorf("proposal revocations are not matched by evidence")
	}

	for i, org := range p.Revocations.RevokedOrgs {
		e := p.Evidence[i]
		if e.OrgID() != org {
			return fmt.Errorf("evidence %d is for org %q, not %q", i, e.OrgID(), org)
		}

		if err := committee.VerifyEvidence(&e, n.ids.ca); err != nil {
			return fmt.Errorf("revocation of %q: %w", org, err)
		}
	}

	return nil
}

func shardRootSigningBytes(m *message.CommitteeShardRootMsg) []byte {
	b := []byte(shardRootDomain)
	b = binary.BigEndian.AppendUint64(b, uint64(m.Epoch))
	b = binary.BigEndian.AppendUint64(b, uint64(m.ShardID))
	b = binary.BigEndian.AppendUint64(b, uint64(m.NodeID))
	b = append(b, m.StateRoot[:]...)
	b = binary.BigEndian.AppendUint64(b, m.LedgerHeight)
	b = append(b, m.CutHash[:]...)

	return binary.BigEndian.AppendUint64(b, m.CutSeq)
}

// sendShardRoot reports this shard's latest clean cut and its state root to the epoch committee.
func (n *Node) sendShardRoot(ctx context.Context, inst *epochInstance, c cutRoot, now time.Time) error {
	m := &message.CommitteeShardRootMsg{
		StateRoot:    c.root,
		LedgerHeight: c.height,
		CutHash:      c.cut,
		CutSeq:       c.seq,
		Epoch:        int64(inst.epoch),
		ShardID:      n.lp.ShardID,
		NodeID:       n.lp.NodeID,
	}
	inst.rootSentAt, inst.rootSentSeq = now, c.seq
	m.Signature = ed25519.Sign(n.self.priv, shardRootSigningBytes(m))

	dest := make([]nodetopo.NodeInfo, 0, len(inst.members))

	for _, mem := range inst.members {
		if mem.ShardID == n.lp.ShardID && mem.NodeID == n.lp.NodeID {
			n.onShardRoot(ctx, m)
			continue
		}

		dest = append(dest, mem)
	}

	return n.broadcast(ctx, dest, m)
}

func (n *Node) handleShardRoot(ctx context.Context, payload []byte) error {
	var m message.CommitteeShardRootMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&m); err != nil {
		return fmt.Errorf("decode shard root msg: %w", err)
	}

	n.onShardRoot(ctx, &m)

	return nil
}

func (n *Node) onShardRoot(ctx context.Context, m *message.CommitteeShardRootMsg) {
	inst := n.ep.cur

	switch {
	case m.Epoch < 0 || uint64(m.Epoch) < inst.epoch:
		return
	case uint64(m.Epoch) > inst.epoch:
		n.bufferFuture(uint64(m.Epoch), m)
		return
	}

	if n.ids.ca.IsRevoked(orgIDOf(m.ShardID), -1, -1) {
		return // an isolated organization's reports are not used
	}

	id, ok := n.ids.node(m.ShardID, m.NodeID)
	if !ok || m.NodeID != coordinatorNodeID ||
		!ed25519.Verify(id.cert.PubKey, shardRootSigningBytes(m), m.Signature) {
		slog.WarnContext(ctx, "reject shard root report", "shard", m.ShardID, "node", m.NodeID)
		return
	}

	if old, ok := inst.roots[m.ShardID]; !ok || m.CutSeq > old.CutSeq {
		inst.roots[m.ShardID] = m // a newer clean cut replaces an older one
	}
}

// handleCommitteeEnvelope decodes the envelope of any committee wire message.
func (n *Node) handleCommitteeEnvelope(ctx context.Context, payload []byte) error {
	var env struct{ Envelope []byte }
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&env); err != nil {
		return fmt.Errorf("decode committee wire msg: %w", err)
	}

	var cm committee.CommitteeMsg
	if err := gob.NewDecoder(bytes.NewReader(env.Envelope)).Decode(&cm); err != nil {
		return fmt.Errorf("decode committee envelope: %w", err)
	}

	n.onCommitteeMsg(ctx, &cm)

	return nil
}

func (n *Node) onCommitteeMsg(ctx context.Context, cm *committee.CommitteeMsg) {
	inst := n.ep.cur

	if cm.Type == committee.MsgDecision && cm.Block != nil && cm.Block.Kind == committee.KindRegular {
		n.onRegularDecision(ctx, cm)
		n.catchUpRegular(ctx, cm)

		return
	}

	switch {
	case cm.Epoch < inst.epoch:
		return
	case cm.Epoch > inst.epoch || !inst.active:
		n.bufferFuture(cm.Epoch, cm)
		return
	case inst.decided:
		return
	}

	// A verified snapshot decision (quorum of commit signatures) finalizes the epoch for every node,
	// including a committee member that fell behind the others (catch-up).
	if cm.Type == committee.MsgDecision && (inst.seat < 0 || cm.Block != nil && cm.Block.Kind == committee.KindSnapshot) {
		n.onDecisionMsg(ctx, inst, cm)
		return
	}

	if cm.Seq > inst.seq {
		if len(inst.seqBuf[cm.Seq]) < maxRetryMsgs {
			inst.seqBuf[cm.Seq] = append(inst.seqBuf[cm.Seq], cm)
		}

		return
	}

	if cm.Seq < inst.seq || inst.replica == nil {
		return
	}

	prevView := inst.replica.View()
	out, err := inst.replica.HandleMessage(cm)
	if n.cfg.DAG.CommitteeLivenessFix && inst.replica.View() > prevView {
		inst.vcDeadline = time.Now().Add(n.ep.viewTimeout())
	}
	if errors.Is(err, committee.ErrEquivocation) {
		n.collectEvidence(inst)
	}

	if err != nil {
		// Why a member does not accept a block matters for liveness: log each reason once per
		// (epoch, seq, view).
		if errors.Is(err, committee.ErrProposalRejected) || errors.Is(err, committee.ErrBadProposal) {
			k := fmt.Sprintf("%d/%d/%d/%s", cm.Epoch, cm.Seq, cm.View, err)
			if n.ep.lastReject != k {
				n.ep.lastReject = k
				slog.InfoContext(ctx, "committee proposal not accepted", "epoch", cm.Epoch, "seq", cm.Seq,
					"view", cm.View, "type", cm.Type, "from seat", cm.Sender, "reason", err.Error())
			}
		}

		if errors.Is(err, committee.ErrProposalRejected) && len(inst.retry) < maxRetryMsgs {
			inst.retry = append(inst.retry, cm)
		} else {
			slog.DebugContext(ctx, "committee message not applied", "type", cm.Type, "epoch", cm.Epoch,
				"view", cm.View, "from seat", cm.Sender, "err", err)
		}
	}

	n.sendCommitteeMsgs(ctx, inst, out)
	n.checkFinalized(ctx, inst)
}

// onDecisionMsg adopts a finalized root block on a non-member after verifying its quorum of commit
// signatures against the locally elected committee.
func (n *Node) onDecisionMsg(ctx context.Context, inst *epochInstance, cm *committee.CommitteeMsg) {
	if cm.Block == nil || cm.Block.Digest != cm.Digest {
		return
	}

	if err := committee.VerifyEpochRootBlock(cm.Block, inst.com, n.ids.ca); err != nil {
		slog.WarnContext(ctx, "reject committee decision", "epoch", cm.Epoch, "err", err)
		return
	}

	n.onDecided(ctx, inst, cm.Block)
}

func (n *Node) checkFinalized(ctx context.Context, inst *epochInstance) {
	if inst.decided || inst.replica == nil {
		return
	}

	b, ok := inst.replica.Finalized()
	if !ok {
		return
	}

	if b.Kind == committee.KindRegular {
		n.adoptRegular(ctx, inst, b)
		return
	}

	n.broadcastDecision(ctx, inst, b)
	n.onDecided(ctx, inst, b)
}

// broadcastDecision sends the finalized root block to every node of every shard.
func (n *Node) broadcastDecision(ctx context.Context, inst *epochInstance, b *committee.EpochRootBlock) {
	d := &committee.CommitteeMsg{
		Type: committee.MsgDecision, Epoch: b.Epoch, Seq: b.Seq, View: b.View, Digest: b.Digest,
		Sender: inst.seat, Cert: inst.com.Members[inst.seat], Block: b,
	}
	committee.SignCommitteeMsg(d, n.self.priv)

	var dest []nodetopo.NodeInfo

	for s := range n.cfg.ShardNum {
		nodes, err := n.resolver.GetNodesInShard(s)
		if err != nil {
			slog.ErrorContext(ctx, "GetNodesInShard failed", "err", err)
			return
		}

		for _, p := range nodes {
			if p.ShardID != n.lp.ShardID || p.NodeID != n.lp.NodeID {
				dest = append(dest, p)
			}
		}
	}

	w, err := wrapCommitteeMsg(d, n.lp)
	if err != nil {
		slog.ErrorContext(ctx, "wrap committee decision failed", "err", err)
		return
	}

	if err = n.broadcast(ctx, dest, w); err != nil {
		slog.ErrorContext(ctx, "broadcast committee decision failed", "err", err)
	}
}

// adoptRegular moves the root chain past a decided regular block (decided locally or, for a lagging
// member, by the rest of the committee) and adopts any already-known successors in chain order.
func (n *Node) adoptRegular(ctx context.Context, inst *epochInstance, b *committee.EpochRootBlock) {
	for b != nil {
		n.collectEvidence(inst)
		n.onRegularDecided(ctx, inst, b)
		inst.head, inst.view = b.Digest, b.View
		inst.seq++
		delete(inst.ahead, b.Seq)
		n.newSeqReplica(ctx, inst)

		if inst.decided {
			return
		}

		b = inst.ahead[inst.seq]
		if b != nil && b.PrevHash != inst.head {
			b = nil
		}
	}
}

// catchUpRegular lets a committee member that missed the decision of regular blocks adopt them from
// a routed decision carrying their quorum certificate.
func (n *Node) catchUpRegular(ctx context.Context, cm *committee.CommitteeMsg) {
	inst := n.ep.cur
	b := cm.Block

	if inst.seat < 0 || !inst.active || inst.decided || b.Epoch != inst.epoch || b.Seq < inst.seq ||
		b.Digest != cm.Digest {
		return
	}

	if _, have := inst.ahead[b.Seq]; have {
		return
	}

	if err := committee.VerifyEpochRootBlock(b, inst.com, n.ids.ca); err != nil {
		slog.WarnContext(ctx, "reject catch-up decision", "epoch", b.Epoch, "seq", b.Seq, "err", err)
		return
	}

	if b.Seq > inst.seq {
		if inst.ahead == nil {
			inst.ahead = make(map[uint64]*committee.EpochRootBlock)
		}

		inst.ahead[b.Seq] = b

		return
	}

	if b.PrevHash != inst.head {
		slog.WarnContext(ctx, "catch-up decision does not extend the local root chain", "epoch", b.Epoch, "seq", b.Seq)
		return
	}

	slog.InfoContext(ctx, "committee member catches up on decided root block", "epoch", b.Epoch, "seq", b.Seq,
		"view", b.View)
	n.ep.catchUps++
	n.adoptRegular(ctx, inst, b)
}

// onDecided records the finalized epoch snapshot, applies its CRL and starts the next epoch.
func (n *Node) onDecided(ctx context.Context, inst *epochInstance, b *committee.EpochRootBlock) {
	now := time.Now()
	inst.decided = true

	finality := now.Sub(inst.closeAt).Nanoseconds()
	n.ep.snapshots++
	n.ep.viewChanges += int64(b.View)
	n.ep.lastFinalityNs = finality
	n.ep.finalitySumNs += finality
	n.ep.lastRoot = b
	n.anchor.decided(now)

	if !b.Revocations.Empty() {
		n.ids.ca.Apply(b.Revocations)
		n.dropRevokedContents()

		if n.lp.ShardID == caOperator.ShardID && n.lp.NodeID == caOperator.NodeID {
			n.publishCRL(ctx, inst.epoch, b.Revocations)
		}
	}

	slog.InfoContext(ctx, "committee epoch snapshot finalized", "epoch", b.Epoch, "view", b.View,
		"global merkle root", fmt.Sprintf("%x", b.GlobalMerkleRoot[:8]), "commit signatures", len(b.Signatures),
		"finality ms", float64(finality)/1e6, "revoked orgs", b.Revocations.RevokedOrgs)

	// Report the incremented snapshot count right away (still under inst, so the report's epoch equals
	// b.Epoch) instead of waiting up to metricReportInterval for the periodic coordinator tick.
	if n.isCoordinator() {
		if err := n.sendMetricReport(ctx, now); err != nil {
			slog.WarnContext(ctx, "post-snapshot metric report failed", "epoch", b.Epoch, "err", err)
		}
	}

	if !b.Revocations.Empty() {
		// The next election re-allocates seats without the revoked organizations.
		if r, ok := n.ep.rounds[inst.epoch+1]; ok {
			n.requota(r)
		}
	}

	next := newEpochInstance(inst.epoch + 1)

	n.beginEpoch(ctx, next, now)
}

func crlSigningBytes(m *message.CARevocationMsg) []byte {
	b := []byte(crlSignatureDomain)
	b = binary.BigEndian.AppendUint64(b, uint64(m.Epoch))
	b = binary.BigEndian.AppendUint64(b, m.CRLVersion)

	for _, o := range m.RevokedOrgIDs {
		b = append(b, o...)
		b = append(b, 0)
	}

	for _, r := range m.RevokedNodes {
		b = binary.BigEndian.AppendUint64(b, uint64(r.ShardID))
		b = binary.BigEndian.AppendUint64(b, uint64(r.NodeID))
	}

	return b
}

// publishCRL broadcasts the CA-signed CRL update to every node.
func (n *Node) publishCRL(ctx context.Context, epoch uint64, u committee.CRLUpdate) {
	m := &message.CARevocationMsg{Epoch: int64(epoch), CRLVersion: uint64(n.ep.snapshots), RevokedOrgIDs: u.RevokedOrgs}
	for _, r := range u.RevokedNodes {
		m.RevokedNodes = append(m.RevokedNodes, message.RevokedNode{ShardID: r.ShardID, NodeID: r.NodeID})
	}

	m.CASignature = ed25519.Sign(n.ids.caPriv, crlSigningBytes(m))

	var dest []nodetopo.NodeInfo

	for s := range n.cfg.ShardNum {
		nodes, err := n.resolver.GetNodesInShard(s)
		if err != nil {
			slog.ErrorContext(ctx, "GetNodesInShard failed", "err", err)
			return
		}

		for _, p := range nodes {
			if p.ShardID != n.lp.ShardID || p.NodeID != n.lp.NodeID {
				dest = append(dest, p)
			}
		}
	}

	if err := n.broadcast(ctx, dest, m); err != nil {
		slog.ErrorContext(ctx, "broadcast CRL failed", "err", err)
	}
}

func (n *Node) handleCARevocation(ctx context.Context, payload []byte) error {
	var m message.CARevocationMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&m); err != nil {
		return fmt.Errorf("decode CA revocation msg: %w", err)
	}

	if !ed25519.Verify(n.ids.ca.PublicKey(), crlSigningBytes(&m), m.CASignature) {
		return fmt.Errorf("CA revocation message with invalid CA signature")
	}

	u := committee.CRLUpdate{RevokedOrgs: m.RevokedOrgIDs}
	for _, r := range m.RevokedNodes {
		u.RevokedNodes = append(u.RevokedNodes, committee.NodeRef{ShardID: r.ShardID, NodeID: r.NodeID})
	}

	n.ids.ca.Apply(u)

	slog.InfoContext(ctx, "applied CA revocation", "epoch", m.Epoch, "orgs", m.RevokedOrgIDs)

	return nil
}

// sendCommitteeMsgs sends replica outputs to the other committee members.
func (n *Node) sendCommitteeMsgs(ctx context.Context, inst *epochInstance, out []*committee.CommitteeMsg) {
	if len(out) == 0 {
		return
	}

	dest := make([]nodetopo.NodeInfo, 0, len(inst.members))

	for i, mem := range inst.members {
		if i != inst.seat {
			dest = append(dest, mem)
		}
	}

	for _, cm := range out {
		if (cm.Type == committee.MsgPrePrepare || cm.Type == committee.MsgNewView) && n.silentPrimary(cm.View) {
			n.ep.silentPrimary++
			continue // fault injection: the faulty primary withholds its proposal
		}

		msgs := []*committee.CommitteeMsg{cm}

		if cm.Type == committee.MsgPrepare && n.lp.ShardID < int64(n.cfg.DAG.EquivocatingCommitteeNodes) {
			// Fault injection: the members of the first EquivocatingCommitteeNodes organizations (shards)
			// are malicious and send a second, conflicting Prepare in the same view, whatever seat they
			// hold; once revoked they are no longer elected. (Injecting by seat instead made a different
			// honest organization misbehave, and get revoked, in every epoch.)
			fake := *cm
			fake.Digest[0] ^= 0xff
			committee.SignCommitteeMsg(&fake, n.self.priv)
			msgs = append(msgs, &fake)
		}

		for _, x := range msgs {
			w, err := wrapCommitteeMsg(x, n.lp)
			if err != nil {
				slog.ErrorContext(ctx, "wrap committee msg failed", "err", err)
				continue
			}

			if err = n.broadcast(ctx, dest, w); err != nil {
				slog.ErrorContext(ctx, "send committee msg failed", "err", err)
			}
		}
	}
}

// wrapCommitteeMsg maps a committee PBFT message onto its wire message type.
func wrapCommitteeMsg(cm *committee.CommitteeMsg, lp config.LocalParams) (any, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(cm); err != nil {
		return nil, fmt.Errorf("encode committee msg: %w", err)
	}

	env := buf.Bytes()
	epoch, view := int64(cm.Epoch), int64(cm.View)

	switch cm.Type {
	case committee.MsgPrePrepare, committee.MsgNewView:
		return &message.CommitteePreprepareMsg{
			Envelope: env, Digest: cm.Digest, Signature: cm.Signature,
			Epoch: epoch, View: view, ShardID: lp.ShardID, NodeID: lp.NodeID,
		}, nil
	case committee.MsgPrepare:
		return &message.CommitteePrepareMsg{
			Envelope: env, Digest: cm.Digest, Signature: cm.Signature,
			Epoch: epoch, View: view, ShardID: lp.ShardID, NodeID: lp.NodeID,
		}, nil
	case committee.MsgCommit:
		return &message.CommitteeCommitMsg{
			Envelope: env, Digest: cm.Digest, Signature: cm.Signature,
			Epoch: epoch, View: view, ShardID: lp.ShardID, NodeID: lp.NodeID,
		}, nil
	case committee.MsgViewChange:
		return &message.CommitteeViewChangeMsg{
			Envelope: env, NewView: view, PreparedDigest: cm.Digest, Reason: "view timeout",
			Signature: cm.Signature, Epoch: epoch, ShardID: lp.ShardID, NodeID: lp.NodeID,
		}, nil
	case committee.MsgDecision:
		var root [32]byte
		if cm.Block != nil {
			root = cm.Block.GlobalMerkleRoot
		}

		return &message.CommitteeDecisionMsg{
			Envelope: env, GlobalMerkleRoot: root,
			Epoch: epoch, View: view, ShardID: lp.ShardID, NodeID: lp.NodeID,
		}, nil
	default:
		return nil, fmt.Errorf("unknown committee message type %s", cm.Type)
	}
}
