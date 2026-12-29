package xdag

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// Committee-routed inter-shard transactions (dag.cross_via_committee), manuscript Sections
// "Transaction Model", "Committee Layer Consensus" and "Communication Complexity Optimization":
//
//   - the source coordinator, once deductions are confirmed and executed, sends the transaction
//     contents directly to the destination coordinators and only hashes plus the deduction proof
//     (BatchHeader) to the committee;
//   - the committee orders the batches (by time) into regular root-chain blocks through PBFT;
//   - the decided block is routed to the coordinators of the shards it involves; the destination
//     credits a transaction only when it holds both its content and its authorization, and at most
//     once (the root chain is the global log of authorized inter-shard transactions).

type batchKey struct {
	shard int64
	id    uint64
}

// heldBatch is a verified batch with its (signed) digest.
type heldBatch struct {
	hdr    *committee.BatchHeader
	digest [32]byte
}

// wantState tracks a referenced batch this member does not hold yet (fetched on demand).
type wantState struct {
	at    time.Time
	tries int
}

const (
	// archiveEpochs: acknowledged batches stay available for lagging members this many epochs.
	archiveEpochs = 2
	// fetchRetryEvery is the base interval of on-demand batch fetches (exponential backoff).
	fetchRetryEvery = time.Second
)

type crossState struct {
	// source coordinator
	nextID  uint64
	unacked map[uint64]*heldBatch
	sentAt  map[uint64]time.Time
	// per-batch inventory retransmission state: last (re)send and number of resends to the current
	// committee
	lastSent map[uint64]time.Time
	tries    map[uint64]int
	archive  map[uint64]*heldBatch // acknowledged batches, served to members that still need them
	ackEpoch map[uint64]uint64

	// committee members: every verified batch is kept (store) until archiveEpochs after its
	// authorization; the queue of not yet authorized references is rebuilt every epoch.
	store     map[batchKey]*heldBatch
	doneEpoch map[batchKey]uint64
	queue     []committee.BatchRef
	queued    map[batchKey]bool
	done      map[batchKey]bool
	want      map[batchKey]*wantState

	// destination coordinator
	contents   map[[32]byte]transaction.Transaction
	contentSrc map[[32]byte]int64 // source shard of each held content
	authorized map[[32]byte]bool
	credited   map[[32]byte]bool
	applied    map[[32]byte]bool // decided blocks already applied (by digest)

	prevCom *committee.Committee

	authorizedTxs, authSumNs int64
	regularBlocks            int64
	creditedTxs              int64
	traceSequence            uint64
	fetchAttempts            int64
	fetchRetries             int64
	fetchedBatches           int64
	droppedRevoked           int64

	// decided blocks this member still has to apply/route because it lacks a referenced batch (it
	// accepted a prepared block re-proposed in a NewView, or adopted it by catch-up); the batch is
	// fetched first
	pendingRoutes []pendingRoute

	// Committee BFT destination finality (destination coordinator): a credit authorized by a
	// decided root-chain block is irrevocable and commutative, and GHOSTDAG orders every received
	// block, so the inter-shard transaction is final once its credit is included in a destination
	// DAG block; it need not wait for a second confirmation depth. authNs: authorization time;
	// finality: one record per credited transaction.
	authNs   map[[32]byte]int64
	finality []crossFinality
	final    map[[32]byte]bool
}

type pendingRoute struct {
	inst  *epochInstance
	b     *committee.EpochRootBlock
	route bool
}

type crossFinality struct {
	hash                        [32]byte
	createNs, authNs, includeNs int64
}

func newCrossState() *crossState {
	return &crossState{
		unacked: make(map[uint64]*heldBatch), sentAt: make(map[uint64]time.Time),
		lastSent: make(map[uint64]time.Time), tries: make(map[uint64]int),
		archive: make(map[uint64]*heldBatch), ackEpoch: make(map[uint64]uint64),
		store: make(map[batchKey]*heldBatch), doneEpoch: make(map[batchKey]uint64),
		queued: make(map[batchKey]bool), done: make(map[batchKey]bool), want: make(map[batchKey]*wantState),
		contents: make(map[[32]byte]transaction.Transaction), authorized: make(map[[32]byte]bool),
		contentSrc: make(map[[32]byte]int64),
		credited:   make(map[[32]byte]bool), applied: make(map[[32]byte]bool),
		authNs: make(map[[32]byte]int64), final: make(map[[32]byte]bool),
	}
}

// beginCrossEpoch starts the new committee with an empty queue (a member may have missed decisions
// taken while it was not in the committee). Every source sends the new committee the inventory of its
// unacknowledged batches (references only): members that already hold a batch queue it, the others
// fetch it once. Batches authorized archiveEpochs ago are dropped.
func (n *Node) beginCrossEpoch(ctx context.Context, inst *epochInstance, now time.Time) {
	c := n.cross
	c.queue = nil
	c.queued = make(map[batchKey]bool)

	for k, e := range c.doneEpoch {
		if e+archiveEpochs < inst.epoch {
			delete(c.store, k)
			delete(c.doneEpoch, k)
		}
	}

	for id, e := range c.ackEpoch {
		if e+archiveEpochs < inst.epoch {
			delete(c.archive, id)
			delete(c.ackEpoch, id)
		}
	}

	if n.cfg.DAG.CommitteeLivenessFix && inst.seat >= 0 && n.isCoordinator() {
		n.adoptOwnBatches()
	}

	if n.cfg.DAG.CrossViaCommittee {
		clear(c.tries)
		n.resendCross(ctx, now, true)
	}
}

func (c *crossState) ownBatch(id uint64) *heldBatch {
	if hb, ok := c.unacked[id]; ok {
		return hb
	}
	return c.archive[id]
}

// adoptOwnBatches puts this coordinator's locally held batches (unacknowledged and archived) into
// its committee store upon entering a committee epoch so it never tries to self-fetch them.
func (n *Node) adoptOwnBatches() {
	c := n.cross
	seen := make(map[uint64]struct{}, len(c.unacked)+len(c.archive))
	ids := make([]uint64, 0, len(c.unacked)+len(c.archive))

	for id := range c.unacked {
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	for id := range c.archive {
		if _, ok := seen[id]; !ok {
			ids = append(ids, id)
		}
	}

	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	for _, id := range ids {
		if hb := c.ownBatch(id); hb != nil {
			n.acceptBatch(hb)
		}
	}
}

// submitCross is the source coordinator handing the confirmed deductions of one ledger block over.
// When RegularRootEntryLimit is configured and r1Txs exceeds it, r1Txs is split deterministically
// into compliant sub-batches so honest coordinators never emit un-proposable oversized batches.
func (n *Node) submitCross(ctx context.Context, r1Txs []transaction.Transaction, now time.Time) error {
	if len(r1Txs) == 0 {
		return nil
	}

	limit := int(n.cfg.DAG.RegularRootEntryLimit)
	if limit > 0 && len(r1Txs) > limit {
		for start := 0; start < len(r1Txs); start += limit {
			end := min(start+limit, len(r1Txs))
			if err := n.submitCrossBatch(ctx, r1Txs[start:end], now); err != nil {
				return err
			}
		}

		return nil
	}

	return n.submitCrossBatch(ctx, r1Txs, now)
}

func (n *Node) submitCrossBatch(ctx context.Context, r1Txs []transaction.Transaction, now time.Time) error {
	locs, err := n.bc.GetAccountLocationsInTxs(ctx, r1Txs)
	if err != nil {
		return fmt.Errorf("locate cross recipients: %w", err)
	}

	c := n.cross
	hdr := n.bc.GetCurHeader()
	b := &committee.BatchHeader{SrcShard: n.lp.ShardID, ID: c.nextID, LedgerHeight: hdr.Number}
	copy(b.StateRoot[:], hdr.StateRoot)

	content := make(map[int64][]transaction.Transaction)

	for _, tx := range r1Txs {
		dst, ok := locs[tx.Recipient]
		if !ok || dst < 0 || dst >= n.cfg.ShardNum {
			slog.ErrorContext(ctx, "relay recipient location not found", "recipient", tx.Recipient)
			continue
		}

		var h [32]byte

		copy(h[:], tx.ROriginalHash)
		b.Entries = append(b.Entries, committee.CrossEntry{Hash: h, DstShard: dst, CreateNs: tx.CreateTime.UnixNano()})

		r2 := tx
		r2.RelayStage = transaction.Relay2Tx
		content[dst] = append(content[dst], r2)
	}

	sort.Slice(b.Entries, func(i, j int) bool {
		if b.Entries[i].CreateNs != b.Entries[j].CreateNs {
			return b.Entries[i].CreateNs < b.Entries[j].CreateNs
		}

		return bytes.Compare(b.Entries[i].Hash[:], b.Entries[j].Hash[:]) < 0
	})
	b.Sign(n.self.priv)

	hb := &heldBatch{hdr: b, digest: b.Digest()}
	c.nextID++
	c.unacked[b.ID], c.sentAt[b.ID], c.lastSent[b.ID] = hb, now, now

	for dst, txs := range content {
		lead, err := n.resolver.GetLeader(dst)
		if err != nil {
			return fmt.Errorf("GetLeader failed: %w", err)
		}

		m := &message.CrossContentMsg{SrcShard: n.lp.ShardID, BatchID: b.ID, Txs: txs}
		if lead.ShardID == n.lp.ShardID && lead.NodeID == n.lp.NodeID {
			n.onCrossContent(ctx, m)
		} else if err = n.broadcast(ctx, []nodetopo.NodeInfo{lead}, m); err != nil {
			return err
		}
	}

	return n.sendBatchHeader(ctx, hb, nil)
}

// sendBatchHeader sends a full batch (hashes and proof only) to dest, or to the current committee
// when dest is nil. This is the only time the entries travel to the committee.
func (n *Node) sendBatchHeader(ctx context.Context, hb *heldBatch, dest []nodetopo.NodeInfo) error {
	kind := "CrossReportRepair"
	if dest == nil {
		kind = "CrossReportInitial"
		inst := n.ep.cur
		if !inst.active {
			return nil // the committee of this epoch gets the inventory once it is known
		}

		for _, mem := range inst.members {
			if mem.ShardID == n.lp.ShardID && mem.NodeID == n.lp.NodeID {
				n.acceptBatch(hb)
				continue
			}

			dest = append(dest, mem)
		}
	}

	if len(dest) == 0 {
		return nil
	}

	var dedupFor func(nodetopo.NodeInfo) outboxDedupKey
	if n.cfg.DAG.CommitteeLivenessFix && n.outbox != nil {
		srcShard, batchID := hb.hdr.SrcShard, hb.hdr.ID
		dedupFor = func(d nodetopo.NodeInfo) outboxDedupKey {
			return outboxDedupKey{dest: d, shard: srcShard, id: batchID, set: true}
		}

		anyPending := false
		for _, d := range dest {
			if !n.outbox.hasInflight(dedupFor(d)) {
				anyPending = true
				break
			}
		}
		if !anyPending {
			return nil
		}
	}

	m, err := encodeBatch(hb.hdr, n.cfg.DAG.CompactCrossReport)
	if err != nil {
		return err
	}

	if n.cfg.DAG.CrossTrafficDiagnostics {
		n.cross.traceSequence++
		m.TraceSequence = n.cross.traceSequence
		m.TraceShard, m.TraceNode = n.lp.ShardID, n.lp.NodeID
		m.TraceInitial = kind == "CrossReportInitial"
		slog.Info("cross batch transmission identity", "sequence", m.TraceSequence,
			"source", hb.hdr.SrcShard, "batch", hb.hdr.ID, "digest", fmt.Sprintf("%x", hb.digest))
	}
	return n.broadcastMeasuredDedup(ctx, dest, m, kind, dedupFor)
}

// resendCross sends the current committee the inventory (references only) of unacknowledged batches:
// all of them for a new committee, otherwise only those not authorized after viewTimeout * 2^tries
// (capped at 8x), so a slow, congested network is not flooded (congestion collapse seen on the
// three-host Wi-Fi LAN).
func (n *Node) resendCross(ctx context.Context, now time.Time, all bool) {
	c := n.cross
	inst := n.ep.cur

	if !inst.active {
		return
	}

	base := n.ep.viewTimeout()

	var refs []committee.BatchRef

	for id := range c.nextID {
		hb, ok := c.unacked[id]
		if !ok {
			continue
		}

		if !all && now.Sub(c.lastSent[id]) < base<<min(c.tries[id], maxResendShift) {
			continue
		}

		refs = append(refs, hb.hdr.Ref(hb.digest))
		c.lastSent[id] = now
		c.tries[id]++
	}

	if len(refs) == 0 {
		return
	}

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(refs); err != nil {
		slog.ErrorContext(ctx, "encode batch inventory failed", "err", err)
		return
	}

	m := &message.CrossInventoryMsg{SrcShard: n.lp.ShardID, Envelope: buf.Bytes()}

	var dest []nodetopo.NodeInfo

	for _, mem := range inst.members {
		if mem.ShardID == n.lp.ShardID && mem.NodeID == n.lp.NodeID {
			n.onInventory(refs)
			continue
		}

		dest = append(dest, mem)
	}

	if err := n.broadcast(ctx, dest, m); err != nil {
		slog.ErrorContext(ctx, "send batch inventory failed", "err", err)
	}
}

// verifyBatch checks the coordinator signature and that the source organization is not revoked, and
// returns the batch digest.
func (n *Node) verifyBatch(b *committee.BatchHeader) ([32]byte, error) {
	id, ok := n.ids.node(b.SrcShard, coordinatorNodeID)
	if !ok {
		return [32]byte{}, fmt.Errorf("unknown source shard %d", b.SrcShard)
	}

	if n.ids.ca.IsRevoked(orgIDOf(b.SrcShard), -1, -1) {
		return [32]byte{}, fmt.Errorf("source organization of shard %d is revoked", b.SrcShard)
	}

	return b.VerifySignature(id.cert.PubKey)
}

func (n *Node) handleCrossReport(_ context.Context, payload []byte) error {
	var m message.CrossReportMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&m); err != nil {
		return fmt.Errorf("decode cross report: %w", err)
	}

	b, err := decodeBatch(m.Envelope)
	if err != nil {
		return err
	}

	if n.ids.ca.IsRevoked(orgIDOf(b.SrcShard), -1, -1) {
		slog.Debug("batch of a revoked organization dropped", "shard", b.SrcShard, "id", b.ID)
		return nil // expected after a revocation: the isolated organization's batches are not used
	}

	d, err := n.verifyBatch(b)
	if err != nil {
		return err
	}

	k := batchKey{b.SrcShard, b.ID}
	if _, ok := n.cross.want[k]; ok {
		n.cross.fetchedBatches++
	}

	if n.cfg.DAG.CrossTrafficDiagnostics {
		held := n.cross.store[k]
		slog.Info("cross batch received", "source", b.SrcShard, "batch", b.ID, "digest", fmt.Sprintf("%x", d),
			"epoch", n.ep.cur.epoch, "sequence", m.TraceSequence, "sender shard", m.TraceShard,
			"sender node", m.TraceNode, "initial", m.TraceInitial, "held same", held != nil && held.digest == d,
			"bytes", len(payload))
	}
	n.acceptBatch(&heldBatch{hdr: b, digest: d})

	return nil
}

// acceptBatch keeps a verified batch and queues it when this node is a member of the current committee.
func (n *Node) acceptBatch(hb *heldBatch) {
	c := n.cross
	k := batchKey{hb.hdr.SrcShard, hb.hdr.ID}

	delete(c.want, k)

	if old, ok := c.store[k]; ok && old.digest != hb.digest {
		slog.Warn("conflicting batches with the same id from one source", "shard", k.shard, "id", k.id)
		return
	}

	c.store[k] = hb // also kept when already authorized: a pending apply/route may need it

	if !c.done[k] {
		n.enqueue(hb.hdr.Ref(hb.digest))
	}
}

func (n *Node) enqueue(ref committee.BatchRef) {
	c := n.cross
	k := batchKey{ref.SrcShard, ref.ID}

	if n.ep.cur.seat < 0 || c.queued[k] || c.done[k] {
		return
	}

	c.queued[k] = true
	c.queue = append(c.queue, ref)
}

func (n *Node) handleCrossInventory(_ context.Context, payload []byte) error {
	var m message.CrossInventoryMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&m); err != nil {
		return fmt.Errorf("decode cross inventory: %w", err)
	}

	var refs []committee.BatchRef
	if err := gob.NewDecoder(bytes.NewReader(m.Envelope)).Decode(&refs); err != nil {
		return fmt.Errorf("decode batch refs: %w", err)
	}

	for _, r := range refs {
		if r.SrcShard != m.SrcShard {
			return fmt.Errorf("inventory of shard %d lists a batch of shard %d", m.SrcShard, r.SrcShard)
		}
	}

	n.onInventory(refs)

	return nil
}

// onInventory queues the listed batches. A batch this member does not hold is queued too, but fetched
// only when it is about to be proposed (pruneQueue) or a proposal references it (validateRegular), so a
// new committee does not pull the whole backlog at once.
func (n *Node) onInventory(refs []committee.BatchRef) {
	c := n.cross
	if n.ep.cur.seat < 0 {
		return
	}

	for _, r := range refs {
		k := batchKey{r.SrcShard, r.ID}
		if c.done[k] {
			continue
		}

		if n.cfg.DAG.CommitteeLivenessFix && r.SrcShard == n.lp.ShardID && n.isCoordinator() {
			if _, ok := c.store[k]; !ok {
				if hb := c.ownBatch(r.ID); hb != nil && hb.digest == r.Digest {
					n.acceptBatch(hb)
				}
			}
		}

		if hb, ok := c.store[k]; ok && hb.digest != r.Digest {
			continue // conflicting reference: the held, signed batch wins
		}

		if n.cfg.DAG.CrossTrafficDiagnostics && !c.queued[k] {
			slog.Info("cross batch inventory observed", "source", r.SrcShard, "batch", r.ID,
				"digest", fmt.Sprintf("%x", r.Digest), "epoch", n.ep.cur.epoch, "held", c.store[k] != nil)
		}
		n.enqueue(r)
	}
}

func (n *Node) wantBatch(k batchKey) {
	if _, ok := n.cross.want[k]; !ok {
		n.cross.want[k] = &wantState{}
	}
}

// handleCrossBatchReq serves full batches: a source coordinator from its unacknowledged and archived
// batches, a committee member from its store.
func (n *Node) handleCrossBatchReq(ctx context.Context, payload []byte) error {
	var m message.CrossBatchReqMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&m); err != nil {
		return fmt.Errorf("decode batch request: %w", err)
	}

	c := n.cross
	to := []nodetopo.NodeInfo{{ShardID: m.ShardID, NodeID: m.NodeID}}

	for _, id := range m.IDs {
		hb := c.store[batchKey{m.SrcShard, id}]

		if m.SrcShard == n.lp.ShardID && n.isCoordinator() {
			if x, ok := c.unacked[id]; ok {
				hb = x
			} else if x, ok := c.archive[id]; ok {
				hb = x
			}
		}

		if hb == nil {
			continue
		}

		if err := n.sendBatchHeader(ctx, hb, to); err != nil {
			return err
		}
	}

	return nil
}

// fetchWanted requests the batches this member is missing: from the source coordinator first, then
// (after two unanswered attempts) from one other committee member at a time, in rotation; exponential
// backoff 1, 2, 4, 8 s.
func (n *Node) fetchWanted(ctx context.Context, now time.Time) {
	c := n.cross
	inst := n.ep.cur
	bySrc := make(map[int64][]uint64)
	alt := make(map[int64]int) // source -> attempt number selecting the fallback member

	for k, w := range c.want {
		if c.done[k] && len(c.pendingRoutes) == 0 {
			delete(c.want, k)
			continue
		}

		if !w.at.IsZero() && now.Sub(w.at) < fetchRetryEvery<<min(w.tries, maxResendShift) {
			continue
		}

		w.at = now
		w.tries++
		if n.cfg.DAG.CrossTrafficDiagnostics {
			c.fetchAttempts++
			if w.tries > 1 {
				c.fetchRetries++
			}
		}
		bySrc[k.shard] = append(bySrc[k.shard], k.id)

		if w.tries > 2 {
			alt[k.shard] = max(alt[k.shard], w.tries)
		}
	}

	for src, ids := range bySrc {
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

		self := nodetopo.NodeInfo{ShardID: n.lp.ShardID, NodeID: n.lp.NodeID}

		var dest []nodetopo.NodeInfo

		if a, ok := alt[src]; ok && inst.active && len(inst.members) > 1 {
			var others []nodetopo.NodeInfo

			for _, mem := range inst.members {
				if mem != self {
					others = append(others, mem)
				}
			}

			dest = append(dest, others[a%len(others)])
		} else if lead, err := n.resolver.GetLeader(src); err == nil && lead != self {
			dest = append(dest, lead)
		}

		if n.cfg.DAG.CrossTrafficDiagnostics && len(dest) > 0 {
			for _, id := range ids {
				slog.Info("cross batch requested", "source", src, "batch", id, "epoch", inst.epoch,
					"attempt", c.want[batchKey{src, id}].tries, "responder shard", dest[0].ShardID,
					"responder node", dest[0].NodeID)
			}
		}
		req := &message.CrossBatchReqMsg{ShardID: n.lp.ShardID, NodeID: n.lp.NodeID, SrcShard: src, IDs: ids}
		if err := n.broadcast(ctx, dest, req); err != nil {
			slog.ErrorContext(ctx, "request missing batches failed", "err", err)
		}
	}
}

// pruneQueue drops authorized batches and batches of revoked organizations, in time order, and fetches
// the not yet held batches of the next block (one block of look-ahead: what this member will vote on).
func (n *Node) pruneQueue() {
	c := n.cross
	kept := c.queue[:0]

	for _, r := range c.queue {
		if !c.done[batchKey{r.SrcShard, r.ID}] && !n.ids.ca.IsRevoked(orgIDOf(r.SrcShard), -1, -1) {
			kept = append(kept, r)
		}
	}

	c.queue = kept

	sort.SliceStable(c.queue, func(i, j int) bool { return c.queue[i].FirstNs < c.queue[j].FirstNs })

	limit := n.regularRootPackingLimit()
	var entries int64

	for _, r := range c.queue {
		if limit > 0 && entries >= limit {
			break
		}

		entries += int64(r.Count)

		if _, ok := c.store[batchKey{r.SrcShard, r.ID}]; !ok {
			n.wantBatch(batchKey{r.SrcShard, r.ID})
		}
	}
}

func (n *Node) regularRootPackingLimit() int64 {
	if limit := n.cfg.DAG.RegularRootEntryLimit; limit > 0 {
		return limit
	}

	return n.cfg.BlockSizeLimit
}

// nextRegular packs whole batches into the next regular root block.
// It only reads the queue (it may run under the replica lock); pruneQueue runs on the event loop.
func (n *Node) nextRegular() []committee.BatchRef {
	c := n.cross
	limit := n.regularRootPackingLimit()

	var out []committee.BatchRef

	var entries int64

	for _, r := range c.queue {
		k := batchKey{r.SrcShard, r.ID}
		if c.done[k] || c.store[k] == nil {
			continue
		}

		// Legacy packing permits a single oversized batch. With a configured cap,
		// an oversized batch cannot be proposed and must not stall the remaining queue.
		if n.cfg.DAG.RegularRootEntryLimit > 0 && int64(r.Count) > limit {
			continue
		}

		if len(out) > 0 && limit > 0 && int64(r.Count) > limit-entries {
			break
		}

		out = append(out, r)
		entries += int64(r.Count)
	}

	return out
}

// validateRegular is the member-side check of a regular block: every reference names a verified
// batch this member holds (missing ones are fetched and the proposal is retried), not yet authorized,
// with matching metadata; for batches of this member's own shard, the deduction proof is checked
// against the local ledger (state root reached and every deduction executed).
func (n *Node) validateRegular(p *committee.EpochSnapshotProposal) error {
	if limit := n.cfg.DAG.RegularRootEntryLimit; limit > 0 {
		remaining := limit

		for _, r := range p.Refs {
			remaining -= int64(r.Count)
			if remaining < 0 {
				return fmt.Errorf("regular root block exceeds entry limit %d", limit)
			}
		}
	}

	seen := make(map[batchKey]bool)
	missing := 0

	for _, r := range p.Refs {
		k := batchKey{r.SrcShard, r.ID}

		if seen[k] || n.cross.done[k] {
			return fmt.Errorf("batch %d of shard %d repeated or already authorized", r.ID, r.SrcShard)
		}

		seen[k] = true

		hb, ok := n.cross.store[k]
		if !ok {
			n.wantBatch(k)
			missing++

			continue
		}

		if hb.digest != r.Digest || hb.hdr.Ref(hb.digest) != r {
			return fmt.Errorf("batch %d of shard %d: reference does not match the batch held", r.ID, r.SrcShard)
		}

		if n.ids.ca.IsRevoked(orgIDOf(r.SrcShard), -1, -1) {
			return fmt.Errorf("source organization of shard %d is revoked", r.SrcShard)
		}

		if r.SrcShard != n.lp.ShardID {
			continue
		}

		// The deduction proof is checked on the executed deductions themselves. The batch's state root
		// records the source ledger after them, but intermediate ledger roots may differ between nodes
		// of a shard (execution order after a reorg; effects commute), so it is not required locally.
		for _, e := range hb.hdr.Entries {
			if _, ok := n.ledger.executed[e.Hash]; !ok {
				return fmt.Errorf("batch %d: deduction not (yet) confirmed locally", r.ID)
			}
		}
	}

	if missing > 0 {
		return fmt.Errorf("%d referenced batches not held yet (fetching)", missing)
	}

	return nil
}

// localEntries returns this shard's entries of the batches referenced by b, from the member's store.
func (n *Node) localEntries(b *committee.EpochRootBlock) []committee.CrossEntry {
	var out []committee.CrossEntry

	for _, r := range b.Refs {
		hb, ok := n.cross.store[batchKey{r.SrcShard, r.ID}]
		if !ok || hb.digest != r.Digest {
			continue
		}

		for _, e := range hb.hdr.Entries {
			if e.DstShard == n.lp.ShardID {
				out = append(out, e)
			}
		}
	}

	return out
}

// onRegularDecided records a decided regular block of the local root chain and routes its
// authorization: each destination coordinator gets the block (references and commit signatures) with
// its own slices of the referenced batches; source coordinators and the other committee members get
// the block only (acknowledgement, catch-up).
func (n *Node) onRegularDecided(ctx context.Context, inst *epochInstance, b *committee.EpochRootBlock) {
	c := n.cross
	c.regularBlocks++

	for _, r := range b.Refs {
		k := batchKey{r.SrcShard, r.ID}
		c.done[k] = true
		c.doneEpoch[k] = b.Epoch
	}

	n.finishDecided(ctx, inst, b, inst.seat == inst.com.Primary(b.View))
}

// finishDecided credits this coordinator's share of a decided block and, on the primary, routes it to
// the coordinators involved (with their slices) and to the other committee members. Both need the
// referenced batches, so they wait until every batch is held (missing ones are fetched).
func (n *Node) finishDecided(ctx context.Context, inst *epochInstance, b *committee.EpochRootBlock, route bool) {
	c := n.cross
	held := true

	for _, r := range b.Refs {
		k := batchKey{r.SrcShard, r.ID}
		if hb, ok := c.store[k]; !ok || hb.digest != r.Digest {
			c.want[k] = &wantState{}
			held = false
		}
	}

	if !held && (route || n.isCoordinator() && !c.applied[b.Digest]) {
		c.pendingRoutes = append(c.pendingRoutes, pendingRoute{inst: inst, b: b, route: route})
		return
	}

	n.applyAuthorization(ctx, b, n.localEntries(b))

	if !route {
		return
	}

	slicesFor := make(map[int64][]committee.BatchSlice)
	involved := make(map[int64]bool)

	for _, r := range b.Refs {
		involved[r.SrcShard] = true

		hb, ok := c.store[batchKey{r.SrcShard, r.ID}]
		if !ok {
			continue
		}

		for _, dh := range hb.hdr.DstHashes() {
			involved[dh.Dst] = true
			slicesFor[dh.Dst] = append(slicesFor[dh.Dst], hb.hdr.Slice(dh.Dst))
		}
	}

	d := &committee.CommitteeMsg{
		Type: committee.MsgDecision, Epoch: b.Epoch, Seq: b.Seq, View: b.View, Digest: b.Digest,
		Sender: inst.seat, Cert: inst.com.Members[inst.seat], Block: b,
	}
	committee.SignCommitteeMsg(d, n.self.priv)

	self := nodetopo.NodeInfo{ShardID: n.lp.ShardID, NodeID: n.lp.NodeID}
	seen := map[nodetopo.NodeInfo]bool{self: true}

	var plain []nodetopo.NodeInfo

	for s := range involved {
		lead, err := n.resolver.GetLeader(s)
		if err != nil || seen[lead] {
			continue
		}

		seen[lead] = true

		if len(slicesFor[s]) == 0 {
			plain = append(plain, lead)
			continue
		}

		withSlices := *d
		withSlices.Slices = slicesFor[s]
		n.sendDecision(ctx, &withSlices, []nodetopo.NodeInfo{lead})
	}

	for _, m := range inst.members {
		if !seen[m] {
			seen[m] = true
			plain = append(plain, m)
		}
	}

	n.sendDecision(ctx, d, plain)
}

func (n *Node) sendDecision(ctx context.Context, d *committee.CommitteeMsg, dest []nodetopo.NodeInfo) {
	if len(dest) == 0 {
		return
	}

	w, err := wrapCommitteeMsg(d, n.lp)
	if err != nil {
		slog.ErrorContext(ctx, "wrap cross decision failed", "err", err)
		return
	}

	if err = n.broadcast(ctx, dest, w); err != nil {
		slog.ErrorContext(ctx, "route cross decision failed", "err", err)
	}
}

// onRegularDecision handles a routed regular block at a coordinator: the block's commit quorum is
// verified, and each carried slice must match the digest of the batch the block references.
func (n *Node) onRegularDecision(ctx context.Context, cm *committee.CommitteeMsg) {
	inst := n.ep.cur
	b := cm.Block

	if b.Digest != cm.Digest || n.cross.applied[b.Digest] {
		return
	}

	var com *committee.Committee

	switch {
	case b.Epoch == inst.epoch && inst.active:
		com = inst.com
	case b.Epoch+1 == inst.epoch:
		com = n.cross.prevCom
	case b.Epoch >= inst.epoch:
		n.bufferFuture(b.Epoch, cm)
		return
	default:
		return
	}

	if err := committee.VerifyEpochRootBlock(b, com, n.ids.ca); err != nil {
		slog.WarnContext(ctx, "reject routed cross decision", "epoch", b.Epoch, "seq", b.Seq, "err", err)
		return
	}

	if !n.isCoordinator() {
		return
	}

	refs := make(map[batchKey]committee.BatchRef, len(b.Refs))
	for _, r := range b.Refs {
		refs[batchKey{r.SrcShard, r.ID}] = r
	}

	var mine []committee.CrossEntry

	for i := range cm.Slices {
		sl := &cm.Slices[i]

		r, ok := refs[batchKey{sl.SrcShard, sl.ID}]
		if !ok || sl.Dst != n.lp.ShardID {
			slog.WarnContext(ctx, "routed slice not referenced by the block or not for this shard",
				"src", sl.SrcShard, "id", sl.ID, "dst", sl.Dst)
			return
		}

		if err := sl.Verify(r); err != nil {
			slog.WarnContext(ctx, "reject routed slice", "src", sl.SrcShard, "id", sl.ID, "err", err)
			return
		}

		mine = append(mine, sl.Entries...)
	}

	for _, r := range b.Refs {
		n.cross.done[batchKey{r.SrcShard, r.ID}] = true
	}

	n.applyAuthorization(ctx, b, mine)
}

// applyAuthorization acknowledges this coordinator's batches and credits the authorized transactions
// destined to this shard (mine, at most once).
func (n *Node) applyAuthorization(ctx context.Context, b *committee.EpochRootBlock, mine []committee.CrossEntry) {
	c := n.cross
	if c.applied[b.Digest] || !n.isCoordinator() {
		return
	}

	c.applied[b.Digest] = true
	now := time.Now()

	for _, r := range b.Refs {
		if r.SrcShard != n.lp.ShardID {
			continue
		}

		if hb, ok := c.unacked[r.ID]; ok && hb.digest == r.Digest {
			c.authorizedTxs += int64(r.Count)
			c.authSumNs += now.Sub(c.sentAt[r.ID]).Nanoseconds() * int64(r.Count)
			c.archive[r.ID], c.ackEpoch[r.ID] = hb, b.Epoch
			delete(c.unacked, r.ID)
			delete(c.sentAt, r.ID)
			delete(c.lastSent, r.ID)
			delete(c.tries, r.ID)
		}
	}

	var credit [][32]byte

	for _, e := range mine {
		if e.DstShard != n.lp.ShardID || c.credited[e.Hash] || c.authorized[e.Hash] {
			continue
		}

		c.authorized[e.Hash] = true
		c.authNs[e.Hash] = now.UnixNano()
		credit = append(credit, e.Hash)
	}

	n.credit(ctx, credit)
}

func (n *Node) handleCrossContent(ctx context.Context, payload []byte) error {
	var m message.CrossContentMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&m); err != nil {
		return fmt.Errorf("decode cross content: %w", err)
	}

	n.onCrossContent(ctx, &m)

	return nil
}

func (n *Node) onCrossContent(ctx context.Context, m *message.CrossContentMsg) {
	c := n.cross

	if n.ids.ca.IsRevoked(orgIDOf(m.SrcShard), -1, -1) {
		return // an isolated organization's new deductions are never authorized
	}

	var ready [][32]byte

	for _, tx := range m.Txs {
		var h [32]byte

		copy(h[:], tx.ROriginalHash)

		if c.credited[h] {
			continue
		}

		c.contents[h] = tx
		c.contentSrc[h] = m.SrcShard

		if c.authorized[h] {
			ready = append(ready, h)
		}
	}

	n.credit(ctx, ready)
}

// dropRevokedContents forgets the held contents of revoked organizations that are not authorized: the
// committee no longer orders their batches, so they would wait forever (and keep the coordinator busy).
// Contents authorized before the revocation are credited as usual.
func (n *Node) dropRevokedContents() {
	c := n.cross

	for h, src := range c.contentSrc {
		if !c.authorized[h] && n.ids.ca.IsRevoked(orgIDOf(src), -1, -1) {
			delete(c.contents, h)
			delete(c.contentSrc, h)
			c.droppedRevoked++
		}
	}
}

// credit puts the credits that have both content and authorization into the shard's pool.
func (n *Node) credit(ctx context.Context, hs [][32]byte) {
	c := n.cross

	var txs []transaction.Transaction

	for _, h := range hs {
		tx, ok := c.contents[h]
		if !ok || c.credited[h] {
			continue
		}

		c.credited[h] = true
		delete(c.contents, h)
		delete(c.contentSrc, h)
		delete(c.authorized, h)
		txs = append(txs, tx)
	}

	if len(txs) == 0 {
		return
	}

	c.creditedTxs += int64(len(txs))

	if err := n.txPool.AddTxs(txs); err != nil {
		slog.ErrorContext(ctx, "add authorized credits failed", "err", err)
	}

	if err := n.forwardTxs(ctx, txs); err != nil {
		slog.ErrorContext(ctx, "forward credits to shard siblings failed", "err", err)
	}
}

// crossTick resends unacknowledged batch headers after a view timeout.
func (n *Node) crossTick(ctx context.Context, now time.Time) error {
	if n.cfg.DAG.CrossViaCommittee && len(n.cross.unacked) > 0 {
		n.resendCross(ctx, now, false)
	}

	if pending := n.cross.pendingRoutes; len(pending) > 0 {
		n.cross.pendingRoutes = nil
		for _, pr := range pending {
			n.finishDecided(ctx, pr.inst, pr.b, pr.route)
		}
	}

	if len(n.cross.want) > 0 {
		n.fetchWanted(ctx, now)
	}

	n.pruneQueue()

	return nil
}

// crossBusy reports whether inter-shard work is still in flight at this coordinator.
func (n *Node) crossBusy() bool {
	return len(n.cross.unacked) > 0 || len(n.cross.contents) > 0 || len(n.cross.authorized) > 0
}

// recordCrossFinality marks the credits carried by an inserted destination DAG block as final
// (coordinator only, at most once per transaction).
func (n *Node) recordCrossFinality(msg *message.DAGBlockGossipMsg, now time.Time) {
	c := n.cross
	if !n.isCoordinator() || len(c.authNs) == 0 {
		return
	}

	for i := range msg.Block.TxList {
		tx := &msg.Block.TxList[i]
		if tx.RelayStage != transaction.Relay2Tx {
			continue
		}

		var h [32]byte

		copy(h[:], tx.ROriginalHash)

		auth, ok := c.authNs[h]
		if !ok || c.final[h] {
			continue
		}

		c.final[h] = true
		delete(c.authNs, h)
		c.finality = append(c.finality, crossFinality{
			hash: h, createNs: tx.CreateTime.UnixNano(), authNs: auth, includeNs: now.UnixNano(),
		})
	}
}

// writeCrossFinality writes the destination finality records next to the block records.
func (n *Node) writeCrossFinality() error {
	if !n.isCoordinator() || len(n.cross.finality) == 0 {
		return nil
	}

	fp := filepath.Join(n.cfg.BlockRecordDir, fmt.Sprintf("cross_finality_shard=%d.csv", n.lp.ShardID))

	var b strings.Builder

	b.WriteString("hash,create_ns,authorized_ns,included_ns\n")

	for _, f := range n.cross.finality {
		fmt.Fprintf(&b, "%x,%d,%d,%d\n", f.hash, f.createNs, f.authNs, f.includeNs)
	}

	if err := os.MkdirAll(filepath.Dir(fp), 0o755); err != nil {
		return fmt.Errorf("mkdir: %w", err)
	}

	return os.WriteFile(fp, []byte(b.String()), 0o644)
}
