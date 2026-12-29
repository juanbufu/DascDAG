package block

import (
	"crypto/sha256"
	"time"

	"github.com/ethereum/go-ethereum/rlp"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/bloom"
)

type Header struct {
	ParentBlockHash []byte
	StateRoot       []byte
	Number          uint64
	Type            uint8
	Miner           account.Address
	CreateTime      time.Time

	// LocationRoot is only used in a sharded blockchain system to denotes the root of location trie.
	// This trie is used to store the account location.
	LocationRoot []byte

	TxHeaderOpt
	MigrationHeaderOpt

	// The following trailing fields are used by the dual-layer DAG consensus only.
	// They are all tagged `rlp:"optional"`, so a header whose DAG fields are zero-valued
	// (e.g., every PBFT header) encodes to exactly the same RLP bytes and hash as before.
	// New fields MUST be appended after these and MUST also be optional.

	// DAGParents are the hashes of the DAG parent blocks.
	// Keep it nil (not an empty non-nil slice) when there are no DAG parents: RLP treats an empty
	// non-nil slice as non-zero and would append it, changing the hash; gob also decodes it as nil.
	DAGParents [][]byte `rlp:"optional"`
	// BlueScore is the blue score of this block in the DAG ordering.
	BlueScore uint64 `rlp:"optional"`
	// InferredK is the k parameter inferred (DAGKNIGHT) or configured (GHOSTDAG) for this block.
	InferredK uint64 `rlp:"optional"`
	// DAGTimeNs is the deterministic DAG timestamp in nanoseconds.
	DAGTimeNs uint64 `rlp:"optional"`
	// ProposerNodeID is the node ID of the block proposer.
	ProposerNodeID uint64 `rlp:"optional"`
	// ConsensusMode identifies the consensus engine which produced this block (0 = PBFT).
	ConsensusMode uint8 `rlp:"optional"`
	// Epoch is the committee epoch of this block.
	Epoch uint64 `rlp:"optional"`
}

// TxHeaderOpt is the struct for transaction handling.
// This struct should be used when this block is a normal one (not a block for account migration).
type TxHeaderOpt struct {
	TxRoot []byte
	Bloom  bloom.Filter
}

// MigrationHeaderOpt is the struct for the account migration.
// This struct should be used when this block is an account migration one.
type MigrationHeaderOpt struct {
	MigratedAccountsRoot []byte // MigratedAccountsRoot is the Merkle root of MigratedAddrs in MigrationOpt.
}

// Encode encodes blockHeaders.
// Note that, gob is not useful here.
func (h Header) Encode() ([]byte, error) {
	return rlp.EncodeToBytes(h)
}

func (h Header) Hash() ([]byte, error) {
	b, err := h.Encode()
	if err != nil {
		return []byte{}, err
	}

	sum := sha256.Sum256(b)

	return sum[:], nil
}
