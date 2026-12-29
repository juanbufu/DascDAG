// Package dagknight implements BoundedWindowDAGKNIGHT, an engineering adaptation of the
// DAGKNIGHT protocol for the shard-layer DAG of the emulator.
//
// # Paper theoretical guarantee (NOT what this package provides)
//
// DAGKNIGHT (Sompolinsky & Sutton, "The DAG KNIGHT Protocol: A Parameterless
// Generalization of Nakamoto Consensus", IACR ePrint 2022/1494) is parameterless: instead
// of fixing GHOSTDAG's k a priori, it searches, over the whole unbounded DAG history, for the
// minimal k such that some k-cluster (the Minimal-k Majority Cluster, MkMC) covers a
// majority of blocks, recursively and with rank-based tie-breaking. Under the assumption
// that honest nodes hold > 50% of the hashpower, the paper proves safety and liveness with
// confirmation times that adapt to the actual (unknown) network latency. Solving MkMC
// exactly over arbitrary unbounded DAGs is NP-hard in general.
//
// # Engineering approximation guarantee (what this package provides)
//
// BoundedWindowDAGKNIGHT replaces the global MkMC search by a bounded, deterministic
// approximation:
//
//   - Window: for each block B (and for the virtual block merging all tips) it takes the W
//     highest blocks of past(B) (Config.WindowSize), ordered by (height, hash).
//   - Bounded search: for k = 0, 1, ..., K_max (Config.MaxK) it runs a greedy k-cluster
//     coloring over the window in topological order and picks the minimal k whose blue set
//     covers >= ceil(MajorityRatio · |W|) window blocks (InferredK). If none does, K_max.
//   - Ordering: B is colored by the greedy GHOSTDAG rule with its own InferredK, so the
//     order is GHOSTDAG with an adaptive, per-block k.
//   - Adaptive confirmation depth: with k̂(t) the smoothed inferred k along the selected chain
//     (integer EWMA, see Config.SmoothingPermille),
//     d_dyn(t) = max(d_min, min(d_max, ceil(alpha · k̂(t) + beta))).
//
// What this guarantees in code:
//
//	(a) Determinism: InferredK, colors, the total order and the confirmed prefix are pure
//	    functions of the block set (window = top-W of the past; ties by hash; integer
//	    smoothing), so honest nodes holding the same blocks produce identical output
//	    regardless of arrival order.
//	(b) Fast confirmation on fast networks: a low-concurrency DAG infers k ≈ 0–1, hence
//	    d_dyn = d_min.
//	(c) Automatic adaptation: when latency spikes or bursts widen the anticone, InferredK and
//	    d_dyn grow without manual reconfiguration, and shrink back once the window is narrow
//	    again.
//	(d) Bounded cost: each block costs O(W log W) for the window plus O((K_max+1) · W²)
//	    elementary steps for the k search, independent of total DAG size.
//
// It does NOT inherit the paper's unbounded-history safety proof: an adversary able to
// sustain a structure wider than K_max, or to exploit the finite window, is outside the
// guarantee. Confirmed blocks are frozen (finality assumption once d_dyn is reached).
package dagknight

import (
	"fmt"
	"math"
	"sync"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/ghostdag"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/types"
)

// Config holds the bounded-window DAGKNIGHT parameters.
type Config struct {
	WindowSize        int     // W: sliding window size in blocks (e.g. 64–256)
	MaxK              uint64  // K_max: largest k considered by the bounded search
	MajorityRatio     float64 // honest-blue coverage target in (0, 1]; package default 0.5, node default 0.90
	ConfirmAlpha      float64 // alpha in d_dyn
	ConfirmBeta       float64 // beta in d_dyn
	ConfirmMin        uint64  // d_min >= 1
	ConfirmMax        uint64  // d_max >= d_min
	SmoothingPermille uint64  // EWMA weight of the newest k in permille, in [1, 1000]
}

// DefaultConfig returns emulation defaults.
func DefaultConfig() Config {
	return Config{
		WindowSize:        128,
		MaxK:              16,
		MajorityRatio:     0.5,
		ConfirmAlpha:      2,
		ConfirmBeta:       1,
		ConfirmMin:        2,
		ConfirmMax:        64,
		SmoothingPermille: 500,
	}
}

// Validate checks parameter ranges.
func (c Config) Validate() error {
	switch {
	case c.WindowSize < 1:
		return fmt.Errorf("%w: dagknight WindowSize must be >= 1", types.ErrInvalidConfig)
	case !(c.MajorityRatio > 0 && c.MajorityRatio <= 1):
		return fmt.Errorf("%w: dagknight MajorityRatio must be in (0,1]", types.ErrInvalidConfig)
	case c.ConfirmAlpha < 0 || math.IsNaN(c.ConfirmAlpha) || math.IsInf(c.ConfirmAlpha, 0):
		return fmt.Errorf("%w: dagknight ConfirmAlpha must be finite and >= 0", types.ErrInvalidConfig)
	case math.IsNaN(c.ConfirmBeta) || math.IsInf(c.ConfirmBeta, 0):
		return fmt.Errorf("%w: dagknight ConfirmBeta must be finite", types.ErrInvalidConfig)
	case c.ConfirmMin < 1:
		return fmt.Errorf("%w: dagknight ConfirmMin must be >= 1", types.ErrInvalidConfig)
	case c.ConfirmMax < c.ConfirmMin:
		return fmt.Errorf("%w: dagknight ConfirmMax must be >= ConfirmMin", types.ErrInvalidConfig)
	case c.SmoothingPermille < 1 || c.SmoothingPermille > 1000:
		return fmt.Errorf("%w: dagknight SmoothingPermille must be in [1,1000]", types.ErrInvalidConfig)
	}

	return nil
}

// Engine is the bounded-window DAGKNIGHT ordering engine (see package documentation for
// the precise theoretical-vs-engineering guarantee split). It is safe for concurrent use.
type Engine struct {
	*ghostdag.Core

	mu  sync.Mutex // serializes AddBlock/PopConfirmed with the smoothing state
	cfg Config

	// kSmoothMilli[h] is the integer EWMA of InferredK (x1000) along the selected chain
	// ending at h. It is a pure function of past(h).
	kSmoothMilli map[[32]byte]uint64
}

// BoundedWindowDAGKNIGHT is the contract name of the engine.
type BoundedWindowDAGKNIGHT = Engine

var _ types.OrderingEngine = (*Engine)(nil)

// New builds a bounded-window DAGKNIGHT engine.
func New(cfg Config) (*Engine, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	e := &Engine{cfg: cfg, kSmoothMilli: make(map[[32]byte]uint64)}
	e.Core = ghostdag.NewCore(e.inferK)

	return e, nil
}

// Config returns the engine parameters.
func (e *Engine) Config() Config { return e.cfg }

// Mode returns types.ModeDAGKNIGHT.
func (e *Engine) Mode() types.ConsensusEngineMode { return types.ModeDAGKNIGHT }

// InitGenesis installs genesis; its smoothed k is 0.
func (e *Engine) InitGenesis(genesisHash [32]byte, tsNs uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.Core.InitGenesis(genesisHash, tsNs); err != nil {
		return err
	}

	e.kSmoothMilli[genesisHash] = 0

	return nil
}

// AddBlock inserts meta; see types.OrderingEngine. The stored meta carries the block's
// InferredK.
func (e *Engine) AddBlock(meta *types.DAGBlockMeta) ([][32]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	missing, inserted, err := e.Core.AddBlock(meta)
	if err != nil || !inserted {
		return missing, err
	}

	stored, _ := e.BlockMeta(meta.Hash)
	e.kSmoothMilli[meta.Hash] = e.smooth(e.kSmoothMilli[stored.SelectedParent], stored.InferredK)

	return nil, nil
}

func (e *Engine) smooth(prevMilli, k uint64) uint64 {
	w := e.cfg.SmoothingPermille

	return (w*k*1000 + (1000-w)*prevMilli) / 1000
}

// smoothedKMilli returns k̂(t)·1000 for the virtual block. Caller holds e.mu.
func (e *Engine) smoothedKMilli() uint64 {
	tip, ok := e.SelectedTip()
	if !ok {
		return 0
	}

	return e.smooth(e.kSmoothMilli[tip], e.VirtualK())
}

// SmoothedK returns k̂(t), the smoothed inferred k used for the confirmation depth.
func (e *Engine) SmoothedK() float64 {
	e.mu.Lock()
	defer e.mu.Unlock()

	return float64(e.smoothedKMilli()) / 1000
}

// CurrentInferredK returns the k inferred for the virtual block over the current window.
func (e *Engine) CurrentInferredK() uint64 { return e.VirtualK() }

// ConfirmDepth returns the current adaptive confirmation depth d_dyn(t).
func (e *Engine) ConfirmDepth() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.depthFor(e.smoothedKMilli())
}

// depthFor evaluates d_dyn = max(d_min, min(d_max, ceil(alpha·k̂ + beta))). The explicit
// float64 conversion prevents fused multiply-add so the result is platform independent.
func (e *Engine) depthFor(kMilli uint64) uint64 {
	khat := float64(kMilli) / 1000
	v := math.Ceil(float64(e.cfg.ConfirmAlpha*khat) + e.cfg.ConfirmBeta)

	switch {
	case v <= float64(e.cfg.ConfirmMin):
		return e.cfg.ConfirmMin
	case v >= float64(e.cfg.ConfirmMax):
		return e.cfg.ConfirmMax
	default:
		return uint64(v)
	}
}

// PopConfirmed returns blocks newly confirmed at the adaptive depth d_dyn(t). nowNs is
// accepted for interface compatibility; confirmation is structural so all honest nodes
// agree, and latency accounting is left to the caller.
func (e *Engine) PopConfirmed(_ uint64) []*types.DAGBlockMeta {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.PopConfirmedAtDepth(e.depthFor(e.smoothedKMilli()))
}

// inferK is the KFunc: minimal k in [0, MaxK] whose greedy k-cluster covers at least
// ceil(MajorityRatio·|W|) blocks of the top-W window of past(parents) ∪ parents.
func (e *Engine) inferK(v ghostdag.View, parents [][32]byte) uint64 {
	return InferK(v.Window(parents, e.cfg.WindowSize), e.cfg.MaxK, e.cfg.MajorityRatio)
}

// InferK computes the minimal k in [0, maxK] whose greedy k-cluster over window (which
// must be topologically ordered, as returned by ghostdag.View.Window) covers at least
// ceil(ratio·len(window)) blocks. It returns maxK if no k qualifies, and 0 for an empty
// window. Cost: O((maxK+1)·W²).
func InferK(window []ghostdag.WindowEntry, maxK uint64, ratio float64) uint64 {
	n := len(window)
	if n == 0 {
		return 0
	}

	need := int(math.Ceil(ratio * float64(n)))
	need = min(max(need, 1), n)

	past := windowPast(window)

	for k := uint64(0); k <= maxK; k++ {
		if greedyCover(past, k, need) >= need {
			return k
		}
	}

	return maxK
}

// bitset is a fixed-size bit vector over window indices.
type bitset []uint64

func (b bitset) has(i int) bool { return b[i/64]&(1<<(uint(i)%64)) != 0 }
func (b bitset) set(i int)      { b[i/64] |= 1 << (uint(i) % 64) }

// windowPast computes, for each window block, the set of window blocks in its past.
// Because the window is the top-W by height, any path between two window blocks stays
// inside the window, so in-window reachability equals DAG reachability.
func windowPast(window []ghostdag.WindowEntry) []bitset {
	n := len(window)
	words := (n + 63) / 64
	idx := make(map[[32]byte]int, n)
	past := make([]bitset, n)

	for i, e := range window {
		idx[e.Hash] = i
		past[i] = make(bitset, words)

		for _, p := range e.Parents {
			j, ok := idx[p]
			if !ok {
				continue
			}

			past[i].set(j)

			for w := range past[i] {
				past[i][w] |= past[j][w]
			}
		}
	}

	return past
}

// greedyCover returns the size of the greedy k-cluster over the window, processed in
// topological order: a block joins if its anticone among current blues has size <= k and no
// blue's anticone would exceed k. It stops early once need is reached or unreachable.
func greedyCover(past []bitset, k uint64, need int) int {
	n := len(past)
	blues := make([]int, 0, n)
	anticone := make([]uint64, n)
	scratch := make([]int, 0, n)

	for i := range n {
		if len(blues) >= need || len(blues)+(n-i) < need {
			break
		}

		scratch = scratch[:0]
		ok := true

		// Earlier blues can only be in past(i) or in its anticone (topological order).
		for _, b := range blues {
			if past[i].has(b) {
				continue
			}

			if anticone[b] >= k || uint64(len(scratch)) >= k {
				ok = false

				break
			}

			scratch = append(scratch, b)
		}

		if !ok {
			continue
		}

		for _, b := range scratch {
			anticone[b]++
		}

		anticone[i] = uint64(len(scratch))
		blues = append(blues, i)
	}

	return len(blues)
}
