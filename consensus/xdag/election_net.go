package xdag

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"log/slog"
	"sort"
	"time"

	bn256 "github.com/ethereum/go-ethereum/crypto/bn256/cloudflare"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/election"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// Per-shard leader election (manuscript Section "Epoch-Based Leaders Election", Algorithm 1):
//
//  1. every node of a shard broadcasts its partial BLS signature on the epoch to its shard;
//  2. any node holding t = ceil(2n/3) valid shares aggregates the unique group signature and derives
//     Seed = H(Sigma); it then evaluates its VRF on Seed and broadcasts {LV, proof} within the shard;
//  3. the organization (operated by the shard coordinator) ranks the valid lottery values, takes the
//     top l_i of the quota, issues them epoch certificates and announces them to every node;
//  4. every node verifies the announcements (group signature, VRF proofs, organization certificates)
//     and forms the committee once every shard with seats has announced.
//
// The election of epoch e+1 runs during epoch e, so the next committee is normally ready at the
// epoch boundary.

const maxElectionBuffered = 4096

type lotteryEntry struct {
	nodeID int64
	out    [32]byte
	proof  []byte
}

// LeaderEntry is one elected leader inside an announcement.
type LeaderEntry struct {
	NodeID int64
	Output [32]byte
	Proof  []byte
	Cert   *committee.Certificate
}

// LeaderAnnouncement is an organization's elected leaders of one epoch.
type LeaderAnnouncement struct {
	Epoch     uint64
	ShardID   int64
	BeaconSig []byte // aggregated BLS group signature of the shard
	Leaders   []LeaderEntry
}

type electionRound struct {
	epoch     uint64
	quota     *election.QuotaResult
	err       error
	startedAt time.Time
	msg       []byte

	shares  map[int]*election.SignatureShare
	beacon  *election.Beacon
	lots    map[int64]lotteryEntry
	waiting []*message.ElectionLotteryMsg // lotteries received before the beacon

	announced bool
	anns      map[int64]*LeaderAnnouncement

	ready   bool
	readyNs int64
	com     *committee.Committee
	members []nodetopo.NodeInfo
	seat    int
}

// nodeCounts returns c_i: the non-revoked nodes of every shard (0 for a revoked organization).
func (n *Node) nodeCounts() []int {
	cs := make([]int, n.cfg.ShardNum)

	for s := range n.cfg.ShardNum {
		for node := range n.cfg.NodeNum {
			if !n.ids.ca.IsRevoked(orgIDOf(s), s, node) {
				cs[s]++
			}
		}
	}

	return cs
}

// allocateQuota runs the configured quota mechanism on the current node counts.
func allocateQuota(d config.DAGCfg, counts []int) (*election.QuotaResult, error) {
	if d.QuotaMode == config.QuotaModePaper {
		return election.AllocatePaperQuotas(election.PaperQuotaRequest{
			NodeCounts: counts, Tau: d.QuotaThresholdT, CMin: d.HybridCMin, LMin: d.CommitteeMinSize,
		})
	}

	return election.AllocateQuotas(election.QuotaRequest{
		Capacities:  counts,
		LMin:        d.CommitteeMinSize,
		TargetTotal: d.CommitteeTargetSize,
		ThresholdT:  d.QuotaThresholdT,
		Mode:        election.QuotaMode(d.QuotaMode),
	})
}

func beaconMessage(epoch uint64) []byte { return election.BeaconMessage(epoch, [32]byte{}) }

// round returns the election of epoch, starting it if needed.
func (n *Node) round(ctx context.Context, epoch uint64, now time.Time) *electionRound {
	if r, ok := n.ep.rounds[epoch]; ok {
		return r
	}

	r := &electionRound{
		epoch: epoch, startedAt: now, msg: beaconMessage(epoch), seat: -1,
		shares: make(map[int]*election.SignatureShare), lots: make(map[int64]lotteryEntry),
		anns: make(map[int64]*LeaderAnnouncement),
	}
	r.quota, r.err = allocateQuota(n.cfg.DAG, n.nodeCounts())
	n.ep.rounds[epoch] = r

	for e := range n.ep.rounds {
		if e+2 < epoch {
			delete(n.ep.rounds, e)
		}
	}

	if r.err != nil {
		slog.ErrorContext(ctx, "committee quota infeasible; committee layer halted", "epoch", epoch, "err", r.err)
		return r
	}

	if r.quota.Quotas[n.lp.ShardID] > 0 && !n.ids.ca.IsRevoked(orgIDOf(n.lp.ShardID), n.lp.ShardID, n.lp.NodeID) {
		n.sendShare(ctx, r)
	}

	buffered := n.ep.electionBuf[epoch]
	delete(n.ep.electionBuf, epoch)

	for _, v := range buffered {
		n.dispatchElection(ctx, v, now)
	}

	return r
}

func (n *Node) sendShare(ctx context.Context, r *electionRound) {
	keys := n.ids.beacons[n.lp.ShardID]

	s, err := election.SignShare(keys.Shares[n.lp.NodeID], r.msg)
	if err != nil {
		slog.ErrorContext(ctx, "beacon sign share failed", "err", err)
		return
	}

	m := &message.ElectionShareMsg{
		Epoch: int64(r.epoch), ShardID: n.lp.ShardID, NodeID: n.lp.NodeID, Index: s.Index, Sig: s.Sig.Marshal(),
	}

	n.onShare(ctx, r, m)
	n.toShard(ctx, m)
}

func (n *Node) toShard(ctx context.Context, msg any) {
	peers, err := n.shardPeers()
	if err != nil {
		slog.ErrorContext(ctx, "shard peers", "err", err)
		return
	}

	if err = n.broadcast(ctx, peers, msg); err != nil {
		slog.ErrorContext(ctx, "broadcast election msg failed", "err", err)
	}
}

func (n *Node) bufferElection(epoch uint64, v any) {
	total := 0
	for _, l := range n.ep.electionBuf {
		total += len(l)
	}

	if total < maxElectionBuffered {
		n.ep.electionBuf[epoch] = append(n.ep.electionBuf[epoch], v)
	}
}

// dispatchElection routes an election message to its round; messages of rounds this node has not
// started yet are buffered.
func (n *Node) dispatchElection(ctx context.Context, v any, _ time.Time) {
	var epoch int64

	switch m := v.(type) {
	case *message.ElectionShareMsg:
		epoch = m.Epoch
	case *message.ElectionLotteryMsg:
		epoch = m.Epoch
	case *LeaderAnnouncement:
		epoch = int64(m.Epoch)
	}

	if epoch < 0 {
		return
	}

	r, ok := n.ep.rounds[uint64(epoch)]
	if !ok {
		if uint64(epoch) >= n.ep.cur.epoch {
			n.bufferElection(uint64(epoch), v)
		}

		return
	}

	if r.err != nil {
		return
	}

	switch m := v.(type) {
	case *message.ElectionShareMsg:
		n.onShare(ctx, r, m)
	case *message.ElectionLotteryMsg:
		n.onLottery(ctx, r, m)
	case *LeaderAnnouncement:
		n.onAnnouncement(ctx, r, m)
	}
}

func (n *Node) onShare(ctx context.Context, r *electionRound, m *message.ElectionShareMsg) {
	if r.beacon != nil || m.ShardID != n.lp.ShardID {
		return
	}

	sig := new(bn256.G1)
	if _, err := sig.Unmarshal(m.Sig); err != nil {
		return
	}

	s := &election.SignatureShare{Index: m.Index, Sig: sig}
	pub := n.ids.beacons[n.lp.ShardID].Public

	if m.Index != int(m.NodeID)+1 || !election.VerifyShare(pub, r.msg, s) {
		slog.WarnContext(ctx, "reject beacon share", "epoch", m.Epoch, "node", m.NodeID)
		return
	}

	r.shares[m.Index] = s

	if len(r.shares) < pub.T {
		return
	}

	shares := make([]*election.SignatureShare, 0, len(r.shares))
	for _, x := range r.shares {
		shares = append(shares, x)
	}

	b, err := election.AggregateBeacon(pub, shares, r.msg)
	if err != nil {
		slog.ErrorContext(ctx, "aggregate beacon failed", "epoch", r.epoch, "err", err)
		return
	}

	r.beacon = b

	// Phase 2: individual VRF lottery on the shard seed.
	out, proof, err := election.EvaluateVRF(n.self.vrf.SK, b.Seed, n.lp.ShardID, n.lp.NodeID)
	if err != nil {
		slog.ErrorContext(ctx, "evaluate vrf failed", "err", err)
		return
	}

	lm := &message.ElectionLotteryMsg{
		Epoch: int64(r.epoch), ShardID: n.lp.ShardID, NodeID: n.lp.NodeID, Output: out, Proof: proof,
	}

	n.onLottery(ctx, r, lm)
	n.toShard(ctx, lm)

	waiting := r.waiting
	r.waiting = nil

	for _, w := range waiting {
		n.onLottery(ctx, r, w)
	}
}

func (n *Node) onLottery(ctx context.Context, r *electionRound, m *message.ElectionLotteryMsg) {
	if m.ShardID != n.lp.ShardID {
		return
	}

	if r.beacon == nil {
		r.waiting = append(r.waiting, m)
		return
	}

	if _, dup := r.lots[m.NodeID]; dup {
		return
	}

	id, ok := n.ids.node(m.ShardID, m.NodeID)
	if !ok || n.ids.ca.IsRevoked(orgIDOf(m.ShardID), m.ShardID, m.NodeID) ||
		!election.VerifyVRF(id.vrf.PK, r.beacon.Seed, m.ShardID, m.NodeID, m.Output, m.Proof) {
		slog.WarnContext(ctx, "reject lottery value", "epoch", m.Epoch, "node", m.NodeID)
		return
	}

	r.lots[m.NodeID] = lotteryEntry{nodeID: m.NodeID, out: m.Output, proof: m.Proof}
}

// electionTick lets the organization announce its leaders once every shard member's lottery value
// is in, or after a view timeout with at least the quota of valid values.
func (n *Node) electionTick(ctx context.Context, now time.Time) {
	if !n.isCoordinator() {
		return
	}

	for _, r := range n.ep.rounds {
		if r.err != nil || r.announced || r.beacon == nil {
			continue
		}

		need := r.quota.Quotas[n.lp.ShardID]
		all := n.nodeCounts()[n.lp.ShardID]

		if len(r.lots) < need || (len(r.lots) < all && now.Sub(r.startedAt) < n.ep.viewTimeout()) {
			continue
		}

		n.announce(ctx, r, need)
	}
}

func (n *Node) announce(ctx context.Context, r *electionRound, need int) {
	r.announced = true

	ranked := make([]lotteryEntry, 0, len(r.lots))
	for _, l := range r.lots {
		ranked = append(ranked, l)
	}

	sort.Slice(ranked, func(a, b int) bool {
		if c := bytes.Compare(ranked[a].out[:], ranked[b].out[:]); c != 0 {
			return c < 0
		}

		return ranked[a].nodeID < ranked[b].nodeID
	})

	s := n.lp.ShardID
	a := &LeaderAnnouncement{Epoch: r.epoch, ShardID: s, BeaconSig: r.beacon.Signature.Marshal()}

	for _, l := range ranked[:need] {
		id, _ := n.ids.node(s, l.nodeID)
		a.Leaders = append(a.Leaders, LeaderEntry{
			NodeID: l.nodeID, Output: l.out, Proof: l.proof,
			Cert: committee.IssueLeaderCert(n.ids.orgCerts[s], n.ids.orgPrivs[s], l.nodeID, id.cert.PubKey, r.epoch),
		})
	}

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(a); err != nil {
		slog.ErrorContext(ctx, "encode leader announcement failed", "err", err)
		return
	}

	n.onAnnouncement(ctx, r, a)

	if err := n.broadcast(ctx, n.allOtherNodes(), &message.LeaderAnnounceMsg{Envelope: buf.Bytes()}); err != nil {
		slog.ErrorContext(ctx, "broadcast leader announcement failed", "err", err)
	}
}

func (n *Node) allOtherNodes() []nodetopo.NodeInfo {
	var dest []nodetopo.NodeInfo

	for s := range n.cfg.ShardNum {
		nodes, err := n.resolver.GetNodesInShard(s)
		if err != nil {
			continue
		}

		for _, p := range nodes {
			if p.ShardID != n.lp.ShardID || p.NodeID != n.lp.NodeID {
				dest = append(dest, p)
			}
		}
	}

	return dest
}

func (n *Node) verifyAnnouncement(r *electionRound, a *LeaderAnnouncement) error {
	s := a.ShardID
	if s < 0 || s >= n.cfg.ShardNum || len(a.Leaders) != r.quota.Quotas[s] {
		return fmt.Errorf("shard %d announced %d leaders", s, len(a.Leaders))
	}

	sig := new(bn256.G1)
	if _, err := sig.Unmarshal(a.BeaconSig); err != nil {
		return fmt.Errorf("beacon signature: %w", err)
	}

	b := &election.Beacon{Message: beaconMessage(a.Epoch), Signature: sig}
	b.Seed = election.SeedOf(sig)

	if !election.VerifyBeacon(n.ids.beacons[s].Public.Master, b) {
		return fmt.Errorf("invalid group signature of shard %d", s)
	}

	seen := make(map[int64]bool)

	for _, l := range a.Leaders {
		id, ok := n.ids.node(s, l.NodeID)
		if !ok || seen[l.NodeID] {
			return fmt.Errorf("unknown or repeated leader %d", l.NodeID)
		}

		seen[l.NodeID] = true

		if !election.VerifyVRF(id.vrf.PK, b.Seed, s, l.NodeID, l.Output, l.Proof) {
			return fmt.Errorf("invalid vrf proof of leader %d", l.NodeID)
		}

		if l.Cert == nil || l.Cert.NodeID != l.NodeID || l.Cert.ShardID != s ||
			!bytes.Equal(l.Cert.PubKey, id.cert.PubKey) {
			return fmt.Errorf("leader %d certificate does not match its identity", l.NodeID)
		}

		if err := n.ids.ca.VerifyCert(l.Cert, a.Epoch); err != nil {
			return fmt.Errorf("leader %d certificate: %w", l.NodeID, err)
		}
	}

	return nil
}

func (n *Node) handleLeaderAnnounce(ctx context.Context, payload []byte) error {
	var w message.LeaderAnnounceMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&w); err != nil {
		return fmt.Errorf("decode leader announce msg: %w", err)
	}

	var a LeaderAnnouncement
	if err := gob.NewDecoder(bytes.NewReader(w.Envelope)).Decode(&a); err != nil {
		return fmt.Errorf("decode leader announcement: %w", err)
	}

	n.dispatchElection(ctx, &a, time.Now())

	return nil
}

func (n *Node) handleElectionShare(ctx context.Context, payload []byte) error {
	var m message.ElectionShareMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&m); err != nil {
		return fmt.Errorf("decode election share: %w", err)
	}

	n.dispatchElection(ctx, &m, time.Now())

	return nil
}

func (n *Node) handleElectionLottery(ctx context.Context, payload []byte) error {
	var m message.ElectionLotteryMsg
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&m); err != nil {
		return fmt.Errorf("decode election lottery: %w", err)
	}

	n.dispatchElection(ctx, &m, time.Now())

	return nil
}

func (n *Node) onAnnouncement(ctx context.Context, r *electionRound, a *LeaderAnnouncement) {
	if r.ready || r.anns[a.ShardID] != nil {
		return
	}

	if err := n.verifyAnnouncement(r, a); err != nil {
		slog.WarnContext(ctx, "reject leader announcement", "epoch", a.Epoch, "shard", a.ShardID, "err", err)
		return
	}

	r.anns[a.ShardID] = a

	for s, q := range r.quota.Quotas {
		if q > 0 && r.anns[int64(s)] == nil {
			return
		}
	}

	// Every organization with seats has announced: seats are ordered by shard, then lottery rank.
	var certs []*committee.Certificate

	for s := range n.cfg.ShardNum {
		a := r.anns[s]
		if a == nil {
			continue
		}

		for _, l := range a.Leaders {
			if s == n.lp.ShardID && l.NodeID == n.lp.NodeID {
				r.seat = len(certs)
			}

			certs = append(certs, l.Cert)
			r.members = append(r.members, nodetopo.NodeInfo{ShardID: s, NodeID: l.NodeID})
		}
	}

	com, err := committee.NewCommittee(r.epoch, certs)
	if err != nil {
		slog.ErrorContext(ctx, "build committee failed", "epoch", r.epoch, "err", err)
		return
	}

	r.com, r.ready = com, true
	r.readyNs = time.Since(r.startedAt).Nanoseconds()

	if inst := n.ep.cur; inst.epoch == r.epoch && !inst.active {
		n.activateEpoch(ctx, inst, r)
	}
}

// requota recomputes a round's seats after a revocation: lottery values of revoked nodes are
// dropped and the organizations announce again under the new quota.
func (n *Node) requota(r *electionRound) {
	r.quota, r.err = allocateQuota(n.cfg.DAG, n.nodeCounts())
	r.announced, r.ready, r.seat, r.com, r.members = false, false, -1, nil, nil
	r.anns = make(map[int64]*LeaderAnnouncement)

	for id := range r.lots {
		if n.ids.ca.IsRevoked(orgIDOf(n.lp.ShardID), n.lp.ShardID, id) {
			delete(r.lots, id)
		}
	}
}
