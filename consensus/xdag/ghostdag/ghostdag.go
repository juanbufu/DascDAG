// Package ghostdag implements the classic fixed-k greedy GHOSTDAG ordering protocol
// (Sompolinsky, Wyborski, Zohar, "PHANTOM GHOSTDAG", AFT 2021) for the shard-layer DAG.
//
// Each block selects as parent the parent with the highest blue score (lowest hash on
// ties), inherits that parent's blue set, and greedily adds blocks of its merge set in
// (BlueScore, hash) order as long as the k-cluster property holds. The total order lists,
// along the selected chain from genesis, each chain block's merge set followed by the chain
// block itself; tips not yet on the selected chain are ordered by a virtual block that
// merges all tips. A block is confirmed once the selected tip's blue score exceeds the blue
// score of the selected-chain block that merges it by at least ConfirmDepth.
//
// The reusable Core is also used by the bounded-window DAGKNIGHT engine, which supplies an
// adaptive per-block k instead of a fixed one.
package ghostdag

import (
	"fmt"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/types"
)

const (
	// DefaultK is the default fixed cluster parameter for emulation runs.
	DefaultK uint64 = 3
	// DefaultConfirmDepth is the default blue-score confirmation depth.
	DefaultConfirmDepth uint64 = 6
)

// Config holds the fixed GHOSTDAG parameters.
type Config struct {
	K            uint64 // cluster parameter k >= 0
	ConfirmDepth uint64 // blue-score confirmation depth d_conf >= 1
	// SettleNs (0 = off): a block is confirmed only once it is also at least SettleNs old. Under the
	// delay bound Delta every block of its anticone was proposed within Delta of it and has arrived
	// Delta later, so with SettleNs = 2*Delta no late block can still reorder it; a fixed blue-score
	// depth alone is reached in less than Delta when many miners produce blocks.
	SettleNs uint64
}

// DefaultConfig returns emulation defaults.
func DefaultConfig() Config {
	return Config{K: DefaultK, ConfirmDepth: DefaultConfirmDepth}
}

// Validate checks parameter ranges.
func (c Config) Validate() error {
	if c.ConfirmDepth < 1 {
		return fmt.Errorf("%w: ghostdag ConfirmDepth must be >= 1", types.ErrInvalidConfig)
	}

	return nil
}

// Engine is the fixed-k GHOSTDAG ordering engine. It is safe for concurrent use.
type Engine struct {
	*Core

	cfg Config
}

var _ types.OrderingEngine = (*Engine)(nil)

// New builds a GHOSTDAG engine.
func New(cfg Config) (*Engine, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &Engine{Core: NewCore(FixedK(cfg.K)), cfg: cfg}, nil
}

// Config returns the engine parameters.
func (e *Engine) Config() Config { return e.cfg }

// Mode returns types.ModeGHOSTDAG.
func (e *Engine) Mode() types.ConsensusEngineMode { return types.ModeGHOSTDAG }

// AddBlock inserts meta; see types.OrderingEngine.
func (e *Engine) AddBlock(meta *types.DAGBlockMeta) ([][32]byte, error) {
	missing, _, err := e.Core.AddBlock(meta)

	return missing, err
}

// ConfirmDepth returns the fixed confirmation depth.
func (e *Engine) ConfirmDepth() uint64 { return e.cfg.ConfirmDepth }

// PopConfirmed returns blocks newly confirmed at the fixed depth that are also at least SettleNs old
// at nowNs. The confirmed sequence is always a prefix of the same GHOSTDAG order, so all honest nodes
// execute the same ledger; the settle time only decides how late a prefix is released.
func (e *Engine) PopConfirmed(nowNs uint64) []*types.DAGBlockMeta {
	if e.cfg.SettleNs == 0 || nowNs <= e.cfg.SettleNs {
		if e.cfg.SettleNs != 0 {
			return nil
		}

		return e.PopConfirmedAtDepth(e.cfg.ConfirmDepth)
	}

	return e.PopConfirmedAtDepthBefore(e.cfg.ConfirmDepth, nowNs-e.cfg.SettleNs)
}
