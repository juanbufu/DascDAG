// Package types holds the shared, engine-agnostic data model of the shard-layer DAG
// consensus: block metadata, ordering statistics and the OrderingEngine interface that
// both the fixed-k GHOSTDAG engine and the bounded-window DAGKNIGHT engine implement.
package types

import (
	"errors"
	"fmt"
)

// ConsensusEngineMode names the DAG ordering engine used inside a shard.
type ConsensusEngineMode string

const (
	// ModeDAGKNIGHT selects the bounded-window, parameterless (adaptive-k) DAGKNIGHT engine.
	ModeDAGKNIGHT ConsensusEngineMode = "dagknight"
	// ModeGHOSTDAG selects the classic fixed-k greedy GHOSTDAG engine.
	ModeGHOSTDAG ConsensusEngineMode = "ghostdag"
)

// Sentinel errors returned by ordering engines. Callers should use errors.Is.
var (
	// ErrGenesisAlreadyInit is returned when InitGenesis is called twice.
	ErrGenesisAlreadyInit = errors.New("dag: genesis already initialized")
	// ErrNotInitialized is returned when a block is added before InitGenesis.
	ErrNotInitialized = errors.New("dag: engine not initialized with genesis")
	// ErrInvalidBlock is returned for structurally invalid block metadata.
	ErrInvalidBlock = errors.New("dag: invalid block")
	// ErrInvalidConfig is returned when an engine is constructed with invalid parameters.
	ErrInvalidConfig = errors.New("dag: invalid engine config")
	// ErrUnknownEngineMode is returned when parsing an unsupported engine mode string.
	ErrUnknownEngineMode = errors.New("dag: unknown consensus engine mode")
)

// ParseConsensusEngineMode converts a configuration string into a ConsensusEngineMode.
func ParseConsensusEngineMode(s string) (ConsensusEngineMode, error) {
	switch m := ConsensusEngineMode(s); m {
	case ModeDAGKNIGHT, ModeGHOSTDAG:
		return m, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrUnknownEngineMode, s)
	}
}

// DAGBlockMeta is the consensus-relevant view of a DAG block.
//
// Hash, Parents, TimestampNs, ProposerShard, ProposerNode, TxHashes and PayloadRef are
// supplied by the caller. BlueScore, SelectedParent, IsBlue, InferredK and Confirmed are
// computed by the ordering engine and are ignored on input.
type DAGBlockMeta struct {
	Hash          [32]byte
	Parents       [][32]byte
	TimestampNs   uint64 // never time.Time: must be deterministic for ordering/hashing
	ProposerShard int64
	ProposerNode  int64
	TxHashes      [][32]byte
	PayloadRef    []byte // opaque serialized *block.Block or body reference

	BlueScore      uint64
	SelectedParent [32]byte
	IsBlue         bool
	InferredK      uint64 // adaptive k (DAGKNIGHT) or the fixed k (GHOSTDAG)
	Confirmed      bool
	// PastSize is |past(B)| (genesis included). A node whose confirmed blocks after B number exactly
	// PastSize has executed exactly past(B) + B: a clean, order-independent DAG cut.
	PastSize uint64
}

// Clone returns a deep copy of the metadata. A nil receiver returns nil.
func (m *DAGBlockMeta) Clone() *DAGBlockMeta {
	if m == nil {
		return nil
	}

	c := *m
	c.Parents = cloneHashes(m.Parents)
	c.TxHashes = cloneHashes(m.TxHashes)

	if m.PayloadRef != nil {
		c.PayloadRef = append([]byte(nil), m.PayloadRef...)
	}

	return &c
}

func cloneHashes(in [][32]byte) [][32]byte {
	if in == nil {
		return nil
	}

	return append([][32]byte(nil), in...)
}

// OrderingStats summarizes the current state of an ordering engine.
type OrderingStats struct {
	TotalBlocks      int     // blocks stored, including genesis
	BlueBlocks       int     // blocks currently colored blue (including genesis)
	RedBlocks        int     // blocks currently colored red
	ConfirmedBlocks  int     // blocks confirmed so far, including genesis
	CurrentTips      int     // number of DAG tips
	CurrentInferredK uint64  // k currently used to color the virtual tip-merging block
	AvgAnticone      float64 // mean merge-set size (excluding the selected parent) per non-genesis block
}

// OrderingEngine is implemented by every shard-layer DAG ordering engine.
//
// Implementations are safe for concurrent use, although the emulator drives them from a
// single goroutine.
type OrderingEngine interface {
	Mode() ConsensusEngineMode
	InitGenesis(genesisHash [32]byte, tsNs uint64) error
	// AddBlock inserts block meta into the DAG.
	// MUST NOT mutate state if any parent is missing; returns (missingParents, nil).
	// Duplicate hash insertion MUST be idempotent and return (nil, nil).
	AddBlock(meta *DAGBlockMeta) (missingParents [][32]byte, err error)
	Tips() [][32]byte
	SelectedTip() ([32]byte, bool)
	OrderedBlocks() [][32]byte
	// PopConfirmed returns newly confirmed blocks in deterministic topological+color order,
	// deduplicating previously returned blocks.
	PopConfirmed(nowNs uint64) []*DAGBlockMeta
	HasBlock(h [32]byte) bool
	BlockMeta(h [32]byte) (*DAGBlockMeta, bool)
	Stats() OrderingStats
}
