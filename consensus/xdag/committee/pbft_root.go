package committee

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
	"sync"
)

const (
	msgDomain      = "xdag/committee/pbft/v1"
	proposalDomain = "xdag/committee/snapshot/v1"
)

// MsgType enumerates committee PBFT message kinds.
type MsgType uint8

const (
	MsgPrePrepare MsgType = iota + 1
	MsgPrepare
	MsgCommit
	MsgViewChange
	MsgNewView
	// MsgDecision carries a finalized EpochRootBlock (with a quorum of commit signatures) to members
	// that lag behind, e.g. after accepting an equivocating primary's other proposal.
	MsgDecision
)

func (t MsgType) String() string {
	switch t {
	case MsgPrePrepare:
		return "PrePrepare"
	case MsgPrepare:
		return "Prepare"
	case MsgCommit:
		return "Commit"
	case MsgViewChange:
		return "ViewChange"
	case MsgNewView:
		return "NewView"
	case MsgDecision:
		return "Decision"
	default:
		return fmt.Sprintf("MsgType(%d)", uint8(t))
	}
}

var (
	ErrInvalidCommittee  = errors.New("invalid committee")
	ErrWrongEpoch        = errors.New("message for another epoch")
	ErrNotMember         = errors.New("sender is not a committee member")
	ErrBadSignature      = errors.New("bad committee message signature")
	ErrNotPrimary        = errors.New("sender is not the primary of the view")
	ErrStaleView         = errors.New("message not for the current view")
	ErrBadProposal       = errors.New("malformed epoch snapshot proposal")
	ErrProposalRejected  = errors.New("epoch snapshot proposal rejected by local validation")
	ErrEquivocation      = errors.New("conflicting messages for the same view")
	ErrInvalidViewChange = errors.New("invalid view change")
	ErrInvalidNewView    = errors.New("invalid new view")
	ErrNoProposal        = errors.New("no proposal available")
	ErrInvalidRootBlock  = errors.New("invalid epoch root block")
)

// Committee is the epoch committee of elected shard leaders. The seat index of a member is its
// position in Members; the primary of view v is seat v mod L.
type Committee struct {
	Epoch   uint64
	Members []*Certificate
}

// NewCommittee validates and builds a committee.
func NewCommittee(epoch uint64, members []*Certificate) (*Committee, error) {
	if len(members) == 0 {
		return nil, fmt.Errorf("%w: empty committee", ErrInvalidCommittee)
	}

	for i, m := range members {
		if m == nil {
			return nil, fmt.Errorf("%w: nil certificate at seat %d", ErrInvalidCommittee, i)
		}
	}

	return &Committee{Epoch: epoch, Members: append([]*Certificate(nil), members...)}, nil
}

// Size returns L.
func (c *Committee) Size() int { return len(c.Members) }

// F returns the tolerated number of Byzantine members floor((L-1)/3).
func (c *Committee) F() int { return (len(c.Members) - 1) / 3 }

// Quorum returns the smallest q for which two quorums share more than f members.
func (c *Committee) Quorum() int { return (c.Size()+c.F())/2 + 1 }

// Primary returns the primary seat of view.
func (c *Committee) Primary(view uint64) int { return int(view % uint64(len(c.Members))) }

// EpochSnapshotProposal is the value agreed upon by the committee for an epoch.
type EpochSnapshotProposal struct {
	Epoch      uint64
	Seq        uint64   // position in the epoch's root chain
	PrevHash   [32]byte // digest of the previous root-chain block (zero for the first)
	Kind       uint8    // KindSnapshot (B_H^e) or KindRegular (B_n^e)
	Refs       []BatchRef
	ShardRoots [][32]byte
	// ShardCuts names, per shard, the clean DAG cut (selected-chain block) whose state ShardRoots
	// records: every node of the shard reproduces that root, whatever its execution order.
	ShardCuts        [][32]byte
	CrossShardDigest [32]byte
	GlobalMerkleRoot [32]byte
	Revocations      CRLUpdate
	// Evidence justifies every revoked organization (not covered by the digest; checked by members).
	Evidence []Evidence
}

// NewEpochSnapshotProposal builds a proposal and computes its global Merkle root B_H^e.
func NewEpochSnapshotProposal(
	epoch uint64, shardRoots [][32]byte, crossShardDigest [32]byte, revocations CRLUpdate,
) (*EpochSnapshotProposal, error) {
	root, err := ComputeGlobalMerkleRoot(shardRoots)
	if err != nil {
		return nil, err
	}

	return &EpochSnapshotProposal{
		Epoch:            epoch,
		ShardRoots:       append([][32]byte(nil), shardRoots...),
		CrossShardDigest: crossShardDigest,
		GlobalMerkleRoot: root,
		Revocations:      revocations,
	}, nil
}

// Validate recomputes B_H^e from the shard roots (snapshot) or checks the batches (regular).
func (p *EpochSnapshotProposal) Validate() error {
	if p == nil {
		return fmt.Errorf("%w: nil proposal", ErrBadProposal)
	}

	if p.Kind == KindRegular {
		if len(p.Refs) == 0 || len(p.ShardRoots) != 0 || p.GlobalMerkleRoot != ([32]byte{}) ||
			!p.Revocations.Empty() {
			return fmt.Errorf("%w: malformed regular block", ErrBadProposal)
		}

		return nil
	}

	if p.Kind != KindSnapshot || len(p.Refs) != 0 {
		return fmt.Errorf("%w: malformed snapshot block", ErrBadProposal)
	}

	root, err := ComputeGlobalMerkleRoot(p.ShardRoots)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadProposal, err)
	}

	if root != p.GlobalMerkleRoot {
		return fmt.Errorf("%w: global merkle root does not match shard roots", ErrBadProposal)
	}

	return nil
}

// Digest is the hash signed by Prepare/Commit messages.
func (p *EpochSnapshotProposal) Digest() [32]byte {
	h := sha256.New()
	h.Write([]byte(proposalDomain))
	writeU64(h, p.Epoch)
	writeU64(h, p.Seq)
	h.Write(p.PrevHash[:])
	h.Write([]byte{p.Kind})
	writeU64(h, uint64(len(p.Refs)))

	for _, r := range p.Refs {
		writeU64(h, uint64(r.SrcShard))
		writeU64(h, r.ID)
		h.Write(r.Digest[:])
		writeU64(h, uint64(r.Count))
		writeU64(h, uint64(r.FirstNs))
	}

	writeU64(h, uint64(len(p.ShardRoots)))

	for _, r := range p.ShardRoots {
		h.Write(r[:])
	}

	writeU64(h, uint64(len(p.ShardCuts)))

	for _, c := range p.ShardCuts {
		h.Write(c[:])
	}

	h.Write(p.CrossShardDigest[:])
	h.Write(p.GlobalMerkleRoot[:])
	writeU64(h, uint64(len(p.Revocations.RevokedOrgs)))

	for _, o := range p.Revocations.RevokedOrgs {
		writeBytes(h, []byte(o))
	}

	writeU64(h, uint64(len(p.Revocations.RevokedNodes)))

	for _, n := range p.Revocations.RevokedNodes {
		writeU64(h, uint64(n.ShardID))
		writeU64(h, uint64(n.NodeID))
	}

	var out [32]byte

	copy(out[:], h.Sum(nil))

	return out
}

// CommitteeMsg is a signed committee PBFT message.
type CommitteeMsg struct {
	Type   MsgType
	Epoch  uint64
	Seq    uint64 // root-chain position of the PBFT instance
	View   uint64
	Digest [32]byte
	Sender int
	Cert   *Certificate
	// Proposal is carried by PrePrepare, NewView and by ViewChange when HasPrepared.
	Proposal *EpochSnapshotProposal
	// ViewChange fields: the sender's highest prepared certificate.
	HasPrepared   bool
	PreparedView  uint64
	PreparedProof []*CommitteeMsg
	// NewView field: the quorum of ViewChange messages justifying the new view.
	ViewChanges []*CommitteeMsg
	// Decision field: the finalized root block.
	Block *EpochRootBlock
	// Slices (routed regular decisions only, not signed: each is checked against the block's
	// BatchRef digest) carry the receiving destination coordinator's entries of the referenced batches.
	Slices    []BatchSlice
	Signature []byte
}

// SigningBytes is the canonical encoding covered by the sender's signature.
func (m *CommitteeMsg) SigningBytes() []byte {
	h := sha256.New()
	h.Write([]byte(msgDomain))
	h.Write([]byte{byte(m.Type)})
	writeU64(h, m.Epoch)
	writeU64(h, m.Seq)
	writeU64(h, m.View)
	h.Write(m.Digest[:])
	writeU64(h, uint64(m.Sender))

	if m.HasPrepared {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}

	writeU64(h, m.PreparedView)

	return h.Sum(nil)
}

// SignCommitteeMsg signs m in place with priv.
func SignCommitteeMsg(m *CommitteeMsg, priv ed25519.PrivateKey) {
	m.Signature = ed25519.Sign(priv, m.SigningBytes())
}

// CommitSignature is one committee member's Commit signature on a finalized digest.
type CommitSignature struct {
	Seat      int
	ShardID   int64
	NodeID    int64
	Signature []byte
}

// EpochRootBlock is the root-chain block finalized by the committee for an epoch.
type EpochRootBlock struct {
	Epoch            uint64
	Seq              uint64
	PrevHash         [32]byte
	Kind             uint8
	Refs             []BatchRef
	View             uint64
	Digest           [32]byte
	GlobalMerkleRoot [32]byte
	ShardRoots       [][32]byte
	ShardCuts        [][32]byte
	CrossShardDigest [32]byte
	Revocations      CRLUpdate
	Signatures       []CommitSignature
}

// Proposal reconstructs the agreed snapshot proposal.
func (b *EpochRootBlock) Proposal() *EpochSnapshotProposal {
	return &EpochSnapshotProposal{
		Epoch:            b.Epoch,
		Seq:              b.Seq,
		PrevHash:         b.PrevHash,
		Kind:             b.Kind,
		Refs:             b.Refs,
		ShardRoots:       b.ShardRoots,
		ShardCuts:        b.ShardCuts,
		CrossShardDigest: b.CrossShardDigest,
		GlobalMerkleRoot: b.GlobalMerkleRoot,
		Revocations:      b.Revocations,
	}
}

// VerifyEpochRootBlock checks that b carries a quorum of valid Commit signatures from distinct
// committee seats on the digest of its contents. Revocations issued after finalization do not
// invalidate the historical block; certificate signatures and validity windows are still checked.
func VerifyEpochRootBlock(b *EpochRootBlock, com *Committee, ca *CA) error {
	if b == nil || com == nil || ca == nil || b.Epoch != com.Epoch {
		return fmt.Errorf("%w: missing block, committee or CA", ErrInvalidRootBlock)
	}

	p := b.Proposal()
	if err := p.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidRootBlock, err)
	}

	if p.Digest() != b.Digest {
		return fmt.Errorf("%w: digest mismatch", ErrInvalidRootBlock)
	}

	seen := make(map[int]struct{})

	for _, s := range b.Signatures {
		if s.Seat < 0 || s.Seat >= com.Size() {
			continue
		}

		cert := com.Members[s.Seat]
		if ca.verifyCertHistorical(cert, b.Epoch) != nil {
			continue
		}

		m := &CommitteeMsg{Type: MsgCommit, Epoch: b.Epoch, Seq: b.Seq, View: b.View, Digest: b.Digest, Sender: s.Seat}
		if ed25519.Verify(cert.PubKey, m.SigningBytes(), s.Signature) {
			seen[s.Seat] = struct{}{}
		}
	}

	if len(seen) < com.Quorum() {
		return fmt.Errorf("%w: %d valid commit signatures < quorum %d", ErrInvalidRootBlock, len(seen), com.Quorum())
	}

	return nil
}

// ReplicaConfig configures one committee member's PBFT state machine.
type ReplicaConfig struct {
	Committee  *Committee
	Seat       int
	PrivateKey ed25519.PrivateKey
	CA         *CA
	// ValidateProposal lets honest members check the shard roots against their own view of the
	// shards (optional). A forged B_H^e is always rejected by the Merkle recomputation.
	ValidateProposal func(*EpochSnapshotProposal) error
	// ProposalSource supplies a fresh proposal when this member becomes primary after a view
	// change and no prepared proposal must be carried over (optional).
	ProposalSource func(epoch uint64) (*EpochSnapshotProposal, error)
	// ApplyCRLOnFinalize applies the finalized proposal's revocations to the CA.
	ApplyCRLOnFinalize bool
	// Seq is the root-chain position this replica decides; InitialView carries the view of the
	// previous decided block so that a replaced primary stays replaced.
	Seq         uint64
	InitialView uint64
	// ValidateNewViewBeforeAdvance checks a NewView proposal before advancing view and clearing
	// inViewChange so transient proposal rejections can be replayed once missing state arrives.
	ValidateNewViewBeforeAdvance bool
}

type voteKey struct {
	view   uint64
	digest [32]byte
}

type preparedState struct {
	view     uint64
	digest   [32]byte
	proposal *EpochSnapshotProposal
	proof    []*CommitteeMsg
}

// Replica is a deterministic committee PBFT state machine for one epoch. HandleMessage, Propose
// and TriggerViewChange return the messages the caller must broadcast to the other members; the
// replica processes its own messages internally. It is safe for concurrent use.
type Replica struct {
	mu  sync.Mutex
	cfg ReplicaConfig
	com *Committee

	view         uint64
	inViewChange bool
	accepted     map[uint64]*EpochSnapshotProposal
	prepares     map[voteKey]map[int]*CommitteeMsg
	commits      map[voteKey]map[int]*CommitteeMsg
	prepVoted    map[uint64]map[int][32]byte
	commitVoted  map[uint64]map[int][32]byte
	sentCommit   map[uint64]bool
	prepared     *preparedState
	viewChanges  map[uint64]map[int]*CommitteeMsg
	sentNewView  map[uint64]bool
	lastProposal *EpochSnapshotProposal
	finalized    *EpochRootBlock
	answered     map[int]bool
	evidence     []Evidence
}

// NewReplica creates a replica.
func NewReplica(cfg ReplicaConfig) (*Replica, error) {
	if cfg.Committee == nil || cfg.CA == nil || cfg.Seat < 0 || cfg.Seat >= cfg.Committee.Size() {
		return nil, fmt.Errorf("%w: bad replica config", ErrInvalidCommittee)
	}

	pub, ok := cfg.PrivateKey.Public().(ed25519.PublicKey)
	if !ok || len(cfg.PrivateKey) != ed25519.PrivateKeySize ||
		!bytes.Equal(pub, cfg.Committee.Members[cfg.Seat].PubKey) {
		return nil, fmt.Errorf("%w: private key does not match seat %d certificate", ErrInvalidCommittee, cfg.Seat)
	}

	return &Replica{
		cfg:         cfg,
		com:         cfg.Committee,
		view:        cfg.InitialView,
		accepted:    make(map[uint64]*EpochSnapshotProposal),
		prepares:    make(map[voteKey]map[int]*CommitteeMsg),
		commits:     make(map[voteKey]map[int]*CommitteeMsg),
		prepVoted:   make(map[uint64]map[int][32]byte),
		commitVoted: make(map[uint64]map[int][32]byte),
		sentCommit:  make(map[uint64]bool),
		viewChanges: make(map[uint64]map[int]*CommitteeMsg),
		sentNewView: make(map[uint64]bool),
		answered:    make(map[int]bool),
	}, nil
}

// Seat returns the replica's seat index.
func (r *Replica) Seat() int { return r.cfg.Seat }

// View returns the current view.
func (r *Replica) View() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.view
}

// InViewChange reports whether the replica is waiting for a NewView.
func (r *Replica) InViewChange() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.inViewChange
}

// Finalized returns the finalized epoch root block, if any.
func (r *Replica) Finalized() (*EpochRootBlock, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.finalized, r.finalized != nil
}

// Propose starts the epoch instance as primary of the current view.
func (r *Replica) Propose(p *EpochSnapshotProposal) ([]*CommitteeMsg, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.finalized != nil {
		return nil, nil
	}

	if r.com.Primary(r.view) != r.cfg.Seat || r.inViewChange {
		return nil, fmt.Errorf("%w: seat %d in view %d", ErrNotPrimary, r.cfg.Seat, r.view)
	}

	if _, ok := r.accepted[r.view]; ok {
		return nil, nil // the NewView of this view already re-proposed a prepared block
	}

	if err := r.checkProposal(p); err != nil {
		return nil, err
	}

	pp := r.newMsg(MsgPrePrepare, r.view, p.Digest())
	pp.Proposal = p
	r.sign(pp)

	out, err := r.acceptAndPrepare(r.view, p)
	if err != nil {
		return nil, err
	}

	return append([]*CommitteeMsg{pp}, out...), nil
}

// TriggerViewChange is called on a view timeout (silent, slow, faulty or revoked primary).
// It moves the replica to view+1 and returns its signed ViewChange (and a NewView when this
// replica is the next primary and already holds a quorum).
func (r *Replica) TriggerViewChange() ([]*CommitteeMsg, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.finalized != nil {
		return nil, nil
	}

	return r.startViewChange(r.view + 1)
}

// HandleMessage processes a message from another member and returns messages to broadcast.
// Messages from revoked organizations or nodes are rejected with ErrCertRevoked.
func (r *Replica) HandleMessage(m *CommitteeMsg) ([]*CommitteeMsg, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if m == nil || m.Sender == r.cfg.Seat {
		return nil, nil
	}

	if r.finalized != nil {
		return r.answerLagging(m), nil
	}

	if err := r.authenticate(m, true); err != nil {
		return nil, err
	}

	switch m.Type {
	case MsgDecision:
		return nil, r.onDecision(m)
	case MsgPrePrepare:
		return r.onPrePrepare(m)
	case MsgPrepare:
		return r.onVote(m, r.prepares, r.prepVoted)
	case MsgCommit:
		return r.onVote(m, r.commits, r.commitVoted)
	case MsgViewChange:
		return r.onViewChange(m)
	case MsgNewView:
		return r.onNewView(m)
	default:
		return nil, fmt.Errorf("%w: unknown message type %d", ErrBadSignature, m.Type)
	}
}

// authenticate checks epoch, seat, certificate (CA signature, validity window, and the CRL when
// live is set) and the Ed25519 signature.
func (r *Replica) authenticate(m *CommitteeMsg, live bool) error {
	if m.Epoch != r.com.Epoch || m.Seq != r.cfg.Seq {
		return fmt.Errorf("%w: got %d/%d want %d/%d", ErrWrongEpoch, m.Epoch, m.Seq, r.com.Epoch, r.cfg.Seq)
	}

	if m.Sender < 0 || m.Sender >= r.com.Size() || !sameIdentity(m.Cert, r.com.Members[m.Sender]) {
		return fmt.Errorf("%w: seat %d", ErrNotMember, m.Sender)
	}

	var err error
	if live {
		err = r.cfg.CA.VerifyCert(m.Cert, m.Epoch)
	} else {
		err = r.cfg.CA.verifyCertHistorical(m.Cert, m.Epoch)
	}

	if err != nil {
		return fmt.Errorf("%s from seat %d: %w", m.Type, m.Sender, err)
	}

	if !ed25519.Verify(m.Cert.PubKey, m.SigningBytes(), m.Signature) {
		return fmt.Errorf("%w: %s from seat %d", ErrBadSignature, m.Type, m.Sender)
	}

	return nil
}

// answerLagging replies to a ViewChange received after finalization with a Decision, so that a
// member which could not finalize (e.g. it accepted an equivocating primary's other value) catches up.
func (r *Replica) answerLagging(m *CommitteeMsg) []*CommitteeMsg {
	if m.Type != MsgViewChange || r.answered[m.Sender] || r.authenticate(m, true) != nil {
		return nil
	}

	r.answered[m.Sender] = true

	d := r.newMsg(MsgDecision, r.finalized.View, r.finalized.Digest)
	d.Block = r.finalized
	r.sign(d)

	return []*CommitteeMsg{d}
}

// onDecision adopts a finalized block certified by a quorum of commit signatures.
func (r *Replica) onDecision(m *CommitteeMsg) error {
	if m.Block == nil || m.Block.Digest != m.Digest {
		return fmt.Errorf("%w: decision without matching block", ErrInvalidRootBlock)
	}

	if err := VerifyEpochRootBlock(m.Block, r.com, r.cfg.CA); err != nil {
		return err
	}

	r.finalized = m.Block
	r.inViewChange = false

	if r.cfg.ApplyCRLOnFinalize && !m.Block.Revocations.Empty() {
		r.cfg.CA.Apply(m.Block.Revocations)
	}

	return nil
}

func (r *Replica) onPrePrepare(m *CommitteeMsg) ([]*CommitteeMsg, error) {
	if m.View != r.view || r.inViewChange {
		return nil, fmt.Errorf("%w: preprepare view %d, replica view %d", ErrStaleView, m.View, r.view)
	}

	if m.Sender != r.com.Primary(m.View) {
		return nil, fmt.Errorf("%w: seat %d view %d", ErrNotPrimary, m.Sender, m.View)
	}

	if m.Proposal == nil || m.Proposal.Digest() != m.Digest {
		return nil, fmt.Errorf("%w: preprepare digest mismatch", ErrBadProposal)
	}

	return r.acceptAndPrepare(m.View, m.Proposal)
}

func (r *Replica) onVote(
	m *CommitteeMsg, store map[voteKey]map[int]*CommitteeMsg, voted map[uint64]map[int][32]byte,
) ([]*CommitteeMsg, error) {
	if m.View < r.view && (r.prepared == nil || r.prepared.view != m.View) {
		return nil, fmt.Errorf("%w: %s view %d, replica view %d", ErrStaleView, m.Type, m.View, r.view)
	}

	if err := recordVote(m, store, voted); err != nil {
		if errors.Is(err, ErrEquivocation) {
			first := store[voteKey{view: m.View, digest: voted[m.View][m.Sender]}][m.Sender]
			if first != nil {
				r.evidence = append(r.evidence, Evidence{First: first, Second: m})
			}
		}

		return nil, err
	}

	return r.progress()
}

func recordVote(m *CommitteeMsg, store map[voteKey]map[int]*CommitteeMsg, voted map[uint64]map[int][32]byte) error {
	if voted[m.View] == nil {
		voted[m.View] = make(map[int][32]byte)
	}

	if d, ok := voted[m.View][m.Sender]; ok {
		if d != m.Digest {
			return fmt.Errorf("%w: seat %d sent two %s digests in view %d", ErrEquivocation, m.Sender, m.Type, m.View)
		}

		return nil
	}

	voted[m.View][m.Sender] = m.Digest

	k := voteKey{view: m.View, digest: m.Digest}
	if store[k] == nil {
		store[k] = make(map[int]*CommitteeMsg)
	}

	store[k][m.Sender] = m

	return nil
}

func (r *Replica) checkProposal(p *EpochSnapshotProposal) error {
	if p == nil || p.Epoch != r.com.Epoch || p.Seq != r.cfg.Seq {
		return fmt.Errorf("%w: wrong epoch, sequence or nil", ErrBadProposal)
	}

	if err := p.Validate(); err != nil {
		return err
	}

	if r.cfg.ValidateProposal != nil {
		if err := r.cfg.ValidateProposal(p); err != nil {
			return fmt.Errorf("%w: %w", ErrProposalRejected, err)
		}
	}

	return nil
}

// acceptAndPrepare accepts p as the proposal of view and emits this replica's Prepare.
func (r *Replica) acceptAndPrepare(view uint64, p *EpochSnapshotProposal) ([]*CommitteeMsg, error) {
	digest := p.Digest()

	if prev, ok := r.accepted[view]; ok {
		if prev.Digest() != digest {
			return nil, fmt.Errorf("%w: second proposal in view %d", ErrEquivocation, view)
		}

		return nil, nil
	}

	if err := r.checkProposal(p); err != nil {
		return nil, err
	}

	r.accepted[view] = p
	r.lastProposal = p

	prep := r.newMsg(MsgPrepare, view, digest)
	r.sign(prep)

	if err := recordVote(prep, r.prepares, r.prepVoted); err != nil {
		return nil, err
	}

	out, err := r.progress()

	return append([]*CommitteeMsg{prep}, out...), err
}

// progress advances prepared -> committed -> finalized for the current view.
func (r *Replica) progress() ([]*CommitteeMsg, error) {
	var out []*CommitteeMsg

	if p, ok := r.accepted[r.view]; ok && !r.inViewChange && !r.sentCommit[r.view] {
		k := voteKey{view: r.view, digest: p.Digest()}
		if len(r.prepares[k]) >= r.com.Quorum() {
			r.prepared = &preparedState{
				view: r.view, digest: k.digest, proposal: p, proof: sortedVotes(r.prepares[k]),
			}
			r.sentCommit[r.view] = true

			c := r.newMsg(MsgCommit, r.view, k.digest)
			r.sign(c)

			if err := recordVote(c, r.commits, r.commitVoted); err != nil {
				return nil, err
			}

			out = append(out, c)
		}
	}

	if ps := r.prepared; ps != nil {
		k := voteKey{view: ps.view, digest: ps.digest}
		if len(r.commits[k]) >= r.com.Quorum() {
			r.finalize(ps, sortedVotes(r.commits[k]))
		}
	}

	return out, nil
}

func (r *Replica) finalize(ps *preparedState, commits []*CommitteeMsg) {
	p := ps.proposal
	b := &EpochRootBlock{
		Epoch:            p.Epoch,
		Seq:              p.Seq,
		PrevHash:         p.PrevHash,
		Kind:             p.Kind,
		Refs:             p.Refs,
		View:             ps.view,
		Digest:           ps.digest,
		GlobalMerkleRoot: p.GlobalMerkleRoot,
		ShardRoots:       append([][32]byte(nil), p.ShardRoots...),
		ShardCuts:        append([][32]byte(nil), p.ShardCuts...),
		CrossShardDigest: p.CrossShardDigest,
		Revocations:      p.Revocations,
	}

	for _, c := range commits {
		b.Signatures = append(b.Signatures, CommitSignature{
			Seat: c.Sender, ShardID: c.Cert.ShardID, NodeID: c.Cert.NodeID, Signature: c.Signature,
		})
	}

	r.finalized = b

	if r.cfg.ApplyCRLOnFinalize && !p.Revocations.Empty() {
		r.cfg.CA.Apply(p.Revocations)
	}
}

func (r *Replica) startViewChange(v uint64) ([]*CommitteeMsg, error) {
	r.view = v
	r.inViewChange = true

	vc := r.newMsg(MsgViewChange, v, [32]byte{})
	if ps := r.prepared; ps != nil {
		vc.HasPrepared = true
		vc.PreparedView = ps.view
		vc.Digest = ps.digest
		vc.Proposal = ps.proposal
		vc.PreparedProof = ps.proof
	}

	r.sign(vc)
	r.storeViewChange(vc)

	out := []*CommitteeMsg{vc}

	more, err := r.tryNewView(v)

	return append(out, more...), err
}

func (r *Replica) storeViewChange(m *CommitteeMsg) {
	if r.viewChanges[m.View] == nil {
		r.viewChanges[m.View] = make(map[int]*CommitteeMsg)
	}

	if _, ok := r.viewChanges[m.View][m.Sender]; !ok {
		r.viewChanges[m.View][m.Sender] = m
	}
}

// verifyViewChange checks a ViewChange's prepared certificate for a quorum of matching signed Prepares.
func (r *Replica) verifyViewChange(m *CommitteeMsg) error {
	if m.Type != MsgViewChange {
		return fmt.Errorf("%w: not a view change", ErrInvalidViewChange)
	}

	if !m.HasPrepared {
		if m.Proposal != nil || len(m.PreparedProof) != 0 || m.Digest != ([32]byte{}) {
			return fmt.Errorf("%w: unprepared view change carries a certificate", ErrInvalidViewChange)
		}

		return nil
	}

	if m.PreparedView >= m.View || m.Proposal == nil || m.Proposal.Digest() != m.Digest {
		return fmt.Errorf("%w: inconsistent prepared certificate", ErrInvalidViewChange)
	}

	if err := m.Proposal.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidViewChange, err)
	}

	seats := make(map[int]struct{})

	for _, p := range m.PreparedProof {
		if p == nil || p.Type != MsgPrepare || p.View != m.PreparedView || p.Digest != m.Digest {
			continue
		}

		// Prepared evidence is historical: a later revocation does not erase it.
		if r.authenticate(p, false) == nil {
			seats[p.Sender] = struct{}{}
		}
	}

	if len(seats) < r.com.Quorum() {
		return fmt.Errorf(
			"%w: prepared certificate has %d < %d prepares",
			ErrInvalidViewChange,
			len(seats),
			r.com.Quorum(),
		)
	}

	return nil
}

func (r *Replica) onViewChange(m *CommitteeMsg) ([]*CommitteeMsg, error) {
	if m.View < r.view || (m.View == r.view && !r.inViewChange) {
		return nil, fmt.Errorf("%w: view change to %d, replica view %d", ErrStaleView, m.View, r.view)
	}

	if err := r.verifyViewChange(m); err != nil {
		return nil, err
	}

	r.storeViewChange(m)

	var out []*CommitteeMsg

	// Liveness: join a view change once f+1 members (at least one honest) ask for it.
	if m.View > r.view && len(r.viewChanges[m.View]) >= r.com.F()+1 {
		vc, err := r.startViewChange(m.View)
		if err != nil {
			return vc, err
		}

		out = append(out, vc...)
	}

	more, err := r.tryNewView(m.View)

	return append(out, more...), err
}

// selectProposal picks the proposal for a new view: the one with the highest prepared view
// among the view changes, or nil when none is prepared.
func selectProposal(vcs []*CommitteeMsg) *CommitteeMsg {
	var best *CommitteeMsg

	for _, vc := range vcs {
		if vc.HasPrepared && (best == nil || vc.PreparedView > best.PreparedView) {
			best = vc
		}
	}

	return best
}

func (r *Replica) tryNewView(v uint64) ([]*CommitteeMsg, error) {
	if r.view != v || !r.inViewChange || r.com.Primary(v) != r.cfg.Seat || r.sentNewView[v] ||
		len(r.viewChanges[v]) < r.com.Quorum() {
		return nil, nil
	}

	vcs := sortedVotes(r.viewChanges[v])[:r.com.Quorum()]

	var p *EpochSnapshotProposal

	if best := selectProposal(vcs); best != nil {
		p = best.Proposal
	} else if r.cfg.ProposalSource != nil {
		fresh, err := r.cfg.ProposalSource(r.com.Epoch)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrNoProposal, err)
		}

		p = fresh
	} else if r.lastProposal != nil {
		p = r.lastProposal
	} else {
		return nil, fmt.Errorf("%w: primary of view %d", ErrNoProposal, v)
	}

	if err := r.checkProposal(p); err != nil {
		return nil, err
	}

	nv := r.newMsg(MsgNewView, v, p.Digest())
	nv.Proposal = p
	nv.ViewChanges = vcs
	r.sign(nv)

	r.sentNewView[v] = true
	r.inViewChange = false

	out, err := r.acceptAndPrepare(v, p)

	return append([]*CommitteeMsg{nv}, out...), err
}

func (r *Replica) onNewView(m *CommitteeMsg) ([]*CommitteeMsg, error) {
	if m.View < r.view || (m.View == r.view && !r.inViewChange) {
		return nil, fmt.Errorf("%w: new view %d, replica view %d", ErrStaleView, m.View, r.view)
	}

	if m.Sender != r.com.Primary(m.View) {
		return nil, fmt.Errorf("%w: new view %d from seat %d", ErrNotPrimary, m.View, m.Sender)
	}

	if m.Proposal == nil || m.Proposal.Digest() != m.Digest {
		return nil, fmt.Errorf("%w: proposal digest mismatch", ErrInvalidNewView)
	}

	valid := make([]*CommitteeMsg, 0, len(m.ViewChanges))
	seats := make(map[int]struct{})

	for _, vc := range m.ViewChanges {
		if vc == nil || vc.View != m.View {
			continue
		}

		if _, dup := seats[vc.Sender]; dup {
			continue
		}

		if r.authenticate(vc, true) != nil || r.verifyViewChange(vc) != nil {
			continue
		}

		seats[vc.Sender] = struct{}{}

		valid = append(valid, vc)
	}

	if len(valid) < r.com.Quorum() {
		return nil, fmt.Errorf("%w: %d valid view changes < quorum %d", ErrInvalidNewView, len(valid), r.com.Quorum())
	}

	if best := selectProposal(valid); best != nil && best.Digest != m.Digest {
		return nil, fmt.Errorf("%w: must re-propose the highest prepared digest", ErrInvalidNewView)
	}

	for _, vc := range valid {
		r.storeViewChange(vc)
	}

	if r.cfg.ValidateNewViewBeforeAdvance {
		if err := r.checkProposal(m.Proposal); err != nil {
			return nil, err
		}
	}

	r.view = m.View
	r.inViewChange = false

	return r.acceptAndPrepare(m.View, m.Proposal)
}

func (r *Replica) newMsg(t MsgType, view uint64, digest [32]byte) *CommitteeMsg {
	return &CommitteeMsg{
		Type:   t,
		Epoch:  r.com.Epoch,
		Seq:    r.cfg.Seq,
		View:   view,
		Digest: digest,
		Sender: r.cfg.Seat,
		Cert:   r.com.Members[r.cfg.Seat],
	}
}

func (r *Replica) sign(m *CommitteeMsg) { SignCommitteeMsg(m, r.cfg.PrivateKey) }

func sortedVotes(votes map[int]*CommitteeMsg) []*CommitteeMsg {
	out := make([]*CommitteeMsg, 0, len(votes))
	for _, v := range votes {
		out = append(out, v)
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Sender < out[j].Sender })

	return out
}
