package message

import (
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
)

const (
	DAGBFTVertexMessageType      = "dagbft_vertex"
	DAGBFTVoteMessageType        = "dagbft_vote"
	DAGBFTCertMessageType        = "dagbft_cert"
	DAGBFTMissingReqMessageType  = "dagbft_missing_req"
	DAGBFTMissingRespMessageType = "dagbft_missing_resp"
	DAGBFTRelayMessageType       = "dagbft_relay"
	DAGBFTRelayAckMessageType    = "dagbft_relay_ack"
	DAGBFTCloseMessageType       = "dagbft_close"
)

// DAGBFTVertexMsg is a round-based DAG vertex proposed by a shard validator (Bullshark / SharDAG step 1).
type DAGBFTVertexMsg struct {
	ShardID     int64
	Round       uint64
	AuthorID    int64
	TimestampNs int64
	Parents     [][32]byte // sorted distinct parent certificate digests from Round-1 (>= quorum)
	TxRoot      [32]byte
	Txs         []transaction.Transaction
	Digest      [32]byte
	Signature   []byte
}

// DAGBFTVoteMsg is a validator's signed vote for a valid vertex (step 1 -> step 2).
type DAGBFTVoteMsg struct {
	ShardID      int64
	Round        uint64
	AuthorID     int64
	VertexDigest [32]byte
	VoterID      int64
	Signature    []byte
}

// DAGBFTCertVote is one (voter, signature) entry inside a DAGBFTCertMsg.
type DAGBFTCertVote struct {
	VoterID   int64
	Signature []byte
}

// DAGBFTCertMsg is a certified vertex header carrying >= Q distinct valid validator votes (step 2).
// Raw transactions are carried by DAGBFTVertexMsg (or fetched on demand via DAGBFTMissingRespMsg)
// so transaction bodies are not redundantly transmitted twice on the happy path.
type DAGBFTCertMsg struct {
	ShardID      int64
	Round        uint64
	AuthorID     int64
	TimestampNs  int64
	Parents      [][32]byte
	TxRoot       [32]byte
	VertexDigest [32]byte
	AuthorSig    []byte
	Votes        []DAGBFTCertVote
}

// DAGBFTMissingReqMsg requests missing certificates/vertices by digest or catches up a round range.
type DAGBFTMissingReqMsg struct {
	ShardID       int64
	RequesterID   int64
	Digests       [][32]byte // specific missing cert/vertex digests
	SyncFromRound uint64     // if > 0, request missing certs/vertices in [SyncFromRound, SyncToRound]
	SyncToRound   uint64
	HaveDigests   [][32]byte // digests the requester already holds in [SyncFromRound, SyncToRound]
	LedgerHeight  uint64     // requester's current pkg/chain height (fallback if pruned)
}

// DAGBFTMissingRespMsg returns requested certificates, vertex bodies, or pruned fallback ledger blocks.
type DAGBFTMissingRespMsg struct {
	ShardID     int64
	ResponderID int64
	Certs       []DAGBFTCertMsg
	Vertices    []DAGBFTVertexMsg
	Blocks      []block.Block // fallback only if requested DAG rounds were pruned
}

// DAGBFTRelayMsg forwards a batch of cross-shard Relay2 transactions with sequence-based ACK/retry.
type DAGBFTRelayMsg struct {
	SrcShard int64
	DstShard int64
	Seq      uint64
	Txs      []transaction.Transaction
}

// DAGBFTRelayAckMsg acknowledges receipt of a DAGBFTRelayMsg batch.
type DAGBFTRelayAckMsg struct {
	SrcShard int64
	DstShard int64
	Seq      uint64
}

// DAGBFTCloseMsg fences terminal Bullshark wave / height / roots across all shard replicas.
type DAGBFTCloseMsg struct {
	ShardID      int64
	NodeID       int64
	Wave         uint64
	Height       uint64
	StateRoot    []byte
	LocationRoot []byte
	Release      bool
}
