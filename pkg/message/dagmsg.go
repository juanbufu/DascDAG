package message

import (
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
)

// Message types of the dual-layer DAG consensus.
const (
	// Shard layer (DAG gossip & missing-parent synchronization).
	DAGBlockGossipMessageType = "DAGBlockGossip"
	DAGTxReqMessageType       = "DAGTxReq"
	DAGTxRespMessageType      = "DAGTxResp"
	DAGMissingReqMessageType  = "DAGMissingReq"
	DAGMissingRespMessageType = "DAGMissingResp"

	// Committee layer (PBFT root chain over elected committee members).
	CommitteePreprepareMessageType = "CommitteePreprepare"
	CommitteePrepareMessageType    = "CommitteePrepare"
	CommitteeCommitMessageType     = "CommitteeCommit"
	CommitteeViewChangeMessageType = "CommitteeViewChange"
	CommitteeDecisionMessageType   = "CommitteeDecision"
	CommitteeShardRootMessageType  = "CommitteeShardRoot"

	// Per-shard leader election (BLS threshold beacon + VRF lottery).
	ElectionShareMessageType   = "ElectionShare"
	ElectionLotteryMessageType = "ElectionLottery"
	LeaderAnnounceMessageType  = "LeaderAnnounce"

	// Committee-routed cross-shard path.
	CrossReportMessageType    = "CrossReport"
	CrossContentMessageType   = "CrossContent"
	CrossInventoryMessageType = "CrossInventory"
	CrossBatchReqMessageType  = "CrossBatchReq"
	CrossConsensusMessageType = "CrossConsensus"

	// Global CA.
	CARevocationMessageType = "CARevocation"

	// Telemetry from shard coordinators to the supervisor.
	DAGMetricReportMessageType = "DAGMetricReport"
)

// DAGBlockGossipMsg gossips a newly produced DAG block inside a shard.
// The DAG-specific metadata (parents, blue score, inferred k, DAG time, ...) lives in the block header.
type DAGBlockGossipMsg struct {
	Block *block.Block
	// BlockHash is the header hash of Block, carried to avoid re-hashing on the hot path.
	BlockHash [32]byte
	// PowNonce is the nonce found by the lightweight PoW (0 in PoA mode).
	PowNonce uint64
	// Signature is the proposer signature (PoA mode) over BlockHash; empty in PoW mode.
	Signature []byte
	// TxHashes (compact block relay) is the concatenation of the 32-byte hashes of the block's txs in
	// order; Block.TxList is then empty and the receiver rebuilds it from txs it already holds
	// (fetching missing ones with DAGTxReqMsg) and verifies it against the header's tx root.
	TxHashes []byte

	ShardID, NodeID int64
}

// DAGTxReqMsg asks for the txs at Indexes of a compact block the requester cannot fully rebuild.
type DAGTxReqMsg struct {
	BlockHash [32]byte
	Indexes   []uint32

	ShardID, NodeID int64
}

// DAGTxRespMsg answers a DAGTxReqMsg with the requested txs (same order as Indexes).
type DAGTxRespMsg struct {
	BlockHash [32]byte
	Indexes   []uint32
	Txs       []transaction.Transaction

	ShardID, NodeID int64
}

// DAGMissingReqMsg requests blocks whose hashes are referenced as parents but are unknown locally.
type DAGMissingReqMsg struct {
	MissingHashes [][32]byte

	ShardID, NodeID int64
}

// DAGMissingRespMsg answers a DAGMissingReqMsg with the requested blocks that the responder knows.
type DAGMissingRespMsg struct {
	Blocks []DAGBlockGossipMsg
	// NotFound lists the requested hashes the responder does not have.
	NotFound [][32]byte

	ShardID, NodeID int64
}

// CommitteePreprepareMsg is the pre-prepare message of the committee-layer PBFT.
// Proposal is the serialized epoch snapshot proposal (opaque to this package).
type CommitteePreprepareMsg struct {
	// Envelope is the gob-encoded committee-layer PBFT message (consensus/xdag/committee.CommitteeMsg)
	// which carries the certificate, the signature over the full message and the proposal/evidence.
	// The other fields mirror the envelope for logging and routing.
	Envelope  []byte
	Proposal  []byte
	Digest    [32]byte
	Signature []byte

	Epoch, View, Seq int64
	ShardID, NodeID  int64
}

// CommitteePrepareMsg is the prepare message of the committee-layer PBFT.
type CommitteePrepareMsg struct {
	// Envelope is the gob-encoded committee-layer PBFT message (consensus/xdag/committee.CommitteeMsg)
	// which carries the certificate, the signature over the full message and the proposal/evidence.
	// The other fields mirror the envelope for logging and routing.
	Envelope  []byte
	Digest    [32]byte
	Signature []byte

	Epoch, View, Seq int64
	ShardID, NodeID  int64
}

// CommitteeCommitMsg is the commit message of the committee-layer PBFT.
type CommitteeCommitMsg struct {
	// Envelope is the gob-encoded committee-layer PBFT message (consensus/xdag/committee.CommitteeMsg)
	// which carries the certificate, the signature over the full message and the proposal/evidence.
	// The other fields mirror the envelope for logging and routing.
	Envelope  []byte
	Digest    [32]byte
	Signature []byte

	Epoch, View, Seq int64
	ShardID, NodeID  int64
}

// CommitteeViewChangeMsg asks the committee to move to NewView (e.g., the primary is faulty, slow or revoked).
type CommitteeViewChangeMsg struct {
	// Envelope is the gob-encoded committee-layer PBFT message (consensus/xdag/committee.CommitteeMsg)
	// which carries the certificate, the signature over the full message and the proposal/evidence.
	// The other fields mirror the envelope for logging and routing.
	Envelope []byte
	NewView  int64
	// LastStableSeq is the last sequence number the sender committed.
	LastStableSeq int64
	// PreparedDigest is the digest the sender has prepared but not committed (zero if none).
	PreparedDigest [32]byte
	Reason         string
	Signature      []byte

	Epoch           int64
	ShardID, NodeID int64
}

// RevokedNode identifies a revoked node.
type RevokedNode struct {
	ShardID, NodeID int64
}

// CARevocationMsg broadcasts certificate revocation list (CRL) updates issued by the global CA.
type CARevocationMsg struct {
	Epoch         int64
	CRLVersion    uint64
	RevokedOrgIDs []string
	RevokedNodes  []RevokedNode
	// RevokedSerials are the serial numbers of the revoked certificates.
	RevokedSerials []uint64
	// CASignature is the CA signature over the CRL update.
	CASignature []byte
}

// CommitteeDecisionMsg carries a finalized epoch root block (with 2f+1 commit signatures) to
// committee members that lag behind and to every shard node, so that all nodes advance the epoch.
type CommitteeDecisionMsg struct {
	// Envelope is the gob-encoded committee.CommitteeMsg of type MsgDecision.
	Envelope         []byte
	GlobalMerkleRoot [32]byte

	Epoch, View     int64
	ShardID, NodeID int64
}

// CommitteeShardRootMsg reports a shard's ledger state root at the end of an epoch to the
// committee members, which build the epoch snapshot proposal from these roots.
type CommitteeShardRootMsg struct {
	StateRoot    [32]byte
	LedgerHeight uint64
	// CutHash is the clean DAG cut whose state StateRoot is; CutSeq orders a coordinator's reports
	// (a newer clean cut replaces an older one while the snapshot is undecided).
	CutHash [32]byte
	CutSeq  uint64
	// Signature is the sender's Ed25519 signature over (Epoch, ShardID, NodeID, StateRoot, LedgerHeight).
	Signature []byte

	Epoch           int64
	ShardID, NodeID int64
}

// DAGMetricReportMsg carries cumulative shard-layer and committee-layer telemetry of one shard
// (reported by its coordinator) to the supervisor.
type DAGMetricReportMsg struct {
	ShardID    int64
	Epoch      int64
	EngineMode string

	TotalDAGBlocks int64
	BlueBlocks     int64
	RedBlocks      int64
	OrphanBlocks   int64
	InferredKMean  float64
	InferredKMax   uint64
	ConfirmDepth   uint64
	// CurrentInferredK is the k inferred for the virtual block at report time.
	CurrentInferredK uint64
	// EpochInferredKMax / EpochConfirmDepthMax are the maxima of the virtual k and of the
	// confirmation depth sampled every event-loop step during the current committee epoch.
	EpochInferredKMax    uint64
	EpochConfirmDepthMax uint64
	// LedgerTxBlocks is the number of committed tx ledger blocks (deterministic batches).
	LedgerTxBlocks int64

	UniqueTxs    int64
	DuplicateTxs int64

	PowModeBlocks  int64
	PoaModeBlocks  int64
	TotalPowHashes uint64

	ElectionDurationNs int64
	QuotaMode          string
	CommitteeSize      int64
	MaxShardSeatRatio  float64

	CommitteeSnapshots  int64
	CommitteeViews      int64
	CommitteeFinalityNs int64
	RevokedOrgCount     int64

	ReportTime time.Time
}

// CrossReportMsg carries one source shard's confirmed deductions (gob-encoded committee.CrossBatch)
// to the committee members.
type CrossReportMsg struct {
	Envelope      []byte
	TraceSequence uint64
	TraceShard    int64
	TraceNode     int64
	TraceInitial  bool
}

// CrossInventoryMsg lists (gob-encoded []committee.BatchRef) a source coordinator's batches that still
// await authorization. A new committee gets the inventory instead of every batch again: members
// that already hold a batch queue it, the others fetch it (CrossBatchReqMsg).
type CrossInventoryMsg struct {
	SrcShard int64
	Envelope []byte
}

// CrossBatchReqMsg asks a source coordinator (or a committee member) for full batches by
// (source shard, batch ID); the answer is one CrossReportMsg per batch, to the requester only.
type CrossBatchReqMsg struct {
	ShardID  int64
	NodeID   int64
	SrcShard int64
	IDs      []uint64
}

// CrossConsensusMsg carries a gob-encoded committee.CrossMsg.
type CrossConsensusMsg struct {
	Envelope []byte
}

// ElectionShareMsg is a node's partial BLS signature on the beacon message of an epoch, sent to the
// other nodes of its shard.
type ElectionShareMsg struct {
	Epoch   int64
	ShardID int64
	NodeID  int64
	Index   int
	Sig     []byte
}

// ElectionLotteryMsg is a node's VRF lottery value and proof for an epoch, sent within its shard.
type ElectionLotteryMsg struct {
	Epoch   int64
	ShardID int64
	NodeID  int64
	Output  [32]byte
	Proof   []byte
}

// LeaderAnnounceMsg carries an organization's gob-encoded leader announcement to every node.
type LeaderAnnounceMsg struct {
	Envelope []byte
}

// CrossContentMsg carries the contents of authorized-to-be inter-shard transactions (relay2 stage)
// directly from the source coordinator to the destination coordinator.
type CrossContentMsg struct {
	SrcShard int64
	BatchID  uint64
	Txs      []transaction.Transaction
}
