package dagknight

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/ghostdag"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/types"
)

var genesis = hashOf("genesis")

func hashOf(s string) [32]byte { return sha256.Sum256([]byte(s)) }

func blk(name string, parents ...[32]byte) *types.DAGBlockMeta {
	return &types.DAGBlockMeta{Hash: hashOf(name), Parents: parents, TxHashes: [][32]byte{hashOf("tx-" + name)}}
}

func testConfig() Config {
	cfg := DefaultConfig()
	cfg.WindowSize = 32
	cfg.MaxK = 8

	return cfg
}

func newEngine(t *testing.T, cfg Config) *Engine {
	t.Helper()

	e, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, e.InitGenesis(genesis, 1))

	return e
}

func add(t *testing.T, e types.OrderingEngine, blocks ...*types.DAGBlockMeta) {
	t.Helper()

	for _, b := range blocks {
		missing, err := e.AddBlock(b)
		require.NoError(t, err)
		require.Empty(t, missing)
	}
}

// layered builds `layers` layers of `width` parallel blocks; every block references all
// blocks of the previous layer (start = initial parent set). This models a network whose
// propagation delay spans `width` concurrent blocks.
func layered(prefix string, start [][32]byte, layers, width int) ([]*types.DAGBlockMeta, [][32]byte) {
	var out []*types.DAGBlockMeta

	prev := start
	for l := range layers {
		var cur [][32]byte

		for w := range width {
			b := blk(fmt.Sprintf("%s-%d-%d", prefix, l, w), prev...)
			out = append(out, b)
			cur = append(cur, b.Hash)
		}

		prev = cur
	}

	return out, prev
}

func randomDAG(seed uint64, n, spread int) []*types.DAGBlockMeta {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	all := [][32]byte{genesis}

	var out []*types.DAGBlockMeta

	for i := range n {
		lo := max(0, len(all)-spread)
		set := map[[32]byte]struct{}{}

		var parents [][32]byte

		for range 1 + r.IntN(3) {
			p := all[lo+r.IntN(len(all)-lo)]
			if _, ok := set[p]; !ok {
				set[p] = struct{}{}
				parents = append(parents, p)
			}
		}

		b := blk(fmt.Sprintf("r%d-%d", seed, i), parents...)
		out = append(out, b)
		all = append(all, b.Hash)
	}

	return out
}

func replay(t *testing.T, e types.OrderingEngine, blocks []*types.DAGBlockMeta) {
	t.Helper()

	pending := append([]*types.DAGBlockMeta(nil), blocks...)
	for len(pending) > 0 {
		var next []*types.DAGBlockMeta

		for _, b := range pending {
			before := e.Stats()
			missing, err := e.AddBlock(b)
			require.NoError(t, err)

			if len(missing) > 0 {
				require.False(t, e.HasBlock(b.Hash))
				require.Equal(t, before, e.Stats())

				next = append(next, b)
			}
		}

		require.Less(t, len(next), len(pending), "replay made no progress")
		pending = next
	}
}

func TestConfigValidate(t *testing.T) {
	mut := map[string]func(*Config){
		"window":    func(c *Config) { c.WindowSize = 0 },
		"ratio0":    func(c *Config) { c.MajorityRatio = 0 },
		"ratio>1":   func(c *Config) { c.MajorityRatio = 1.5 },
		"alpha":     func(c *Config) { c.ConfirmAlpha = -1 },
		"dmin":      func(c *Config) { c.ConfirmMin = 0 },
		"dmax":      func(c *Config) { c.ConfirmMax = 1; c.ConfirmMin = 2 },
		"smoothing": func(c *Config) { c.SmoothingPermille = 0 },
	}
	for name, f := range mut {
		t.Run(name, func(t *testing.T) {
			cfg := DefaultConfig()
			f(&cfg)

			_, err := New(cfg)
			assert.True(t, errors.Is(err, types.ErrInvalidConfig))
		})
	}

	t.Run("default valid", func(t *testing.T) {
		require.NoError(t, DefaultConfig().Validate())
	})
}

func TestGenesisAndInsertion(t *testing.T) {
	t.Run("genesis", func(t *testing.T) {
		e := newEngine(t, testConfig())
		assert.True(t, errors.Is(e.InitGenesis(genesis, 1), types.ErrGenesisAlreadyInit))
		assert.Equal(t, types.ModeDAGKNIGHT, e.Mode())
		assert.Equal(t, [][32]byte{genesis}, e.OrderedBlocks())
		assert.Equal(t, uint64(0), e.CurrentInferredK())
		assert.Equal(t, testConfig().ConfirmMin, e.ConfirmDepth())
	})

	t.Run("not initialized", func(t *testing.T) {
		e, err := New(testConfig())
		require.NoError(t, err)

		_, err = e.AddBlock(blk("a", genesis))
		assert.True(t, errors.Is(err, types.ErrNotInitialized))
		assert.Nil(t, e.PopConfirmed(0))
		assert.Equal(t, testConfig().ConfirmMin, e.ConfirmDepth())
	})

	t.Run("missing parents leave state untouched", func(t *testing.T) {
		e := newEngine(t, testConfig())
		add(t, e, blk("a", genesis))

		st, order, depth := e.Stats(), e.OrderedBlocks(), e.ConfirmDepth()
		missing, err := e.AddBlock(blk("orphan", hashOf("nope"), hashOf("a")))
		require.NoError(t, err)
		assert.Equal(t, [][32]byte{hashOf("nope")}, missing)
		assert.False(t, e.HasBlock(hashOf("orphan")))
		assert.Equal(t, st, e.Stats())
		assert.Equal(t, order, e.OrderedBlocks())
		assert.Equal(t, depth, e.ConfirmDepth())
	})

	t.Run("duplicate idempotent", func(t *testing.T) {
		e := newEngine(t, testConfig())
		a := blk("a", genesis)
		add(t, e, a)

		st := e.Stats()
		missing, err := e.AddBlock(a)
		require.NoError(t, err)
		assert.Nil(t, missing)
		assert.Equal(t, st, e.Stats())
	})

	t.Run("invalid block", func(t *testing.T) {
		e := newEngine(t, testConfig())
		_, err := e.AddBlock(&types.DAGBlockMeta{Hash: hashOf("x")})
		assert.True(t, errors.Is(err, types.ErrInvalidBlock))
	})

	t.Run("out-of-order replay", func(t *testing.T) {
		blocks, _ := layered("ooo", [][32]byte{genesis}, 6, 3)
		e := newEngine(t, testConfig())

		rev := make([]*types.DAGBlockMeta, len(blocks))
		for i, b := range blocks {
			rev[len(blocks)-1-i] = b
		}

		replay(t, e, rev)
		assert.Equal(t, len(blocks)+1, e.Stats().TotalBlocks)
	})
}

func TestInferK(t *testing.T) {
	t.Run("empty window", func(t *testing.T) {
		assert.Equal(t, uint64(0), InferK(nil, 8, 0.5))
	})

	t.Run("chain infers zero", func(t *testing.T) {
		e := newEngine(t, testConfig())
		prev := genesis

		for i := range 40 {
			b := blk(fmt.Sprintf("c%d", i), prev)
			add(t, e, b)

			m, _ := e.BlockMeta(b.Hash)
			assert.Equal(t, uint64(0), m.InferredK)

			prev = b.Hash
		}
	})

	for _, width := range []int{2, 4, 8} {
		t.Run(fmt.Sprintf("width %d infers ceil(w/2)-1", width), func(t *testing.T) {
			cfg := testConfig()
			cfg.WindowSize = 8 * width
			e := newEngine(t, cfg)
			blocks, _ := layered("w", [][32]byte{genesis}, 20, width)
			add(t, e, blocks...)

			want := uint64((width+1)/2 - 1)
			assert.Equal(t, want, e.CurrentInferredK())

			m, _ := e.BlockMeta(blocks[len(blocks)-1].Hash)
			assert.Equal(t, want, m.InferredK)
		})
	}

	t.Run("bounded by MaxK", func(t *testing.T) {
		cfg := testConfig()
		cfg.MaxK = 1
		e := newEngine(t, cfg)
		blocks, _ := layered("cap", [][32]byte{genesis}, 6, 10)
		add(t, e, blocks...)
		assert.Equal(t, uint64(1), e.CurrentInferredK())
	})
}

func TestOrderInvariance(t *testing.T) {
	blocks := randomDAG(42, 250, 10)
	wide, _ := layered("burst", [][32]byte{blocks[len(blocks)-1].Hash}, 6, 6)
	blocks = append(blocks, wide...)

	run := func(t *testing.T, order []*types.DAGBlockMeta) ([][32]byte, [][32]byte, types.OrderingStats, uint64) {
		t.Helper()

		e := newEngine(t, testConfig())
		replay(t, e, order)

		var popped [][32]byte
		for _, m := range e.PopConfirmed(0) {
			popped = append(popped, m.Hash)
		}

		return e.OrderedBlocks(), popped, e.Stats(), e.ConfirmDepth()
	}

	rev := make([]*types.DAGBlockMeta, len(blocks))
	for i, b := range blocks {
		rev[len(blocks)-1-i] = b
	}

	t.Run("opposite permutations give identical results", func(t *testing.T) {
		o1, p1, s1, d1 := run(t, blocks)
		o2, p2, s2, d2 := run(t, rev)

		require.Len(t, o1, len(blocks)+1)
		assert.Equal(t, o1, o2)
		assert.Equal(t, p1, p2)
		assert.NotEmpty(t, p1)
		assert.Equal(t, s1, s2)
		assert.Equal(t, d1, d2)
	})

	t.Run("random shuffles agree including per-block InferredK", func(t *testing.T) {
		e1 := newEngine(t, testConfig())
		replay(t, e1, blocks)

		for seed := range uint64(3) {
			sh := append([]*types.DAGBlockMeta(nil), blocks...)
			rand.New(rand.NewPCG(seed, 2)).Shuffle(len(sh), func(i, j int) { sh[i], sh[j] = sh[j], sh[i] })

			e2 := newEngine(t, testConfig())
			replay(t, e2, sh)
			assert.Equal(t, e1.OrderedBlocks(), e2.OrderedBlocks())

			for _, b := range blocks {
				m1, _ := e1.BlockMeta(b.Hash)
				m2, _ := e2.BlockMeta(b.Hash)
				assert.Equal(t, m1, m2)
			}
		}
	})
}

// confirmAfterChain counts how many blocks are confirmed after appending n chain blocks.
func confirmAfterChain(t *testing.T, e types.OrderingEngine, n int) int {
	t.Helper()

	prev := genesis
	for i := range n {
		b := blk(fmt.Sprintf("fast%d", i), prev)
		add(t, e, b)

		prev = b.Hash
	}

	return len(e.PopConfirmed(0))
}

func TestLatencyAdaptation(t *testing.T) {
	cfg := testConfig()

	t.Run("fast network: low k and d_min confirmation", func(t *testing.T) {
		e := newEngine(t, cfg)
		// Mostly a chain with an occasional 2-way fork (low propagation delay).
		blocks, _ := layered("lowlat", [][32]byte{genesis}, 30, 1)
		add(t, e, blocks...)

		tip := blocks[len(blocks)-1].Hash
		side := blk("lowlat-side", blocks[len(blocks)-2].Hash)
		merge := blk("lowlat-merge", tip, side.Hash)
		add(t, e, side, merge)

		assert.LessOrEqual(t, e.CurrentInferredK(), uint64(1))
		assert.Equal(t, cfg.ConfirmMin, e.ConfirmDepth())

		// Contrast: GHOSTDAG tuned for the worst case (k=8, d=2k+1) confirms far less.
		gd, err := ghostdag.New(ghostdag.Config{K: 8, ConfirmDepth: 17})
		require.NoError(t, err)
		require.NoError(t, gd.InitGenesis(genesis, 1))

		knight := newEngine(t, cfg)
		nk := confirmAfterChain(t, knight, 20)
		ng := confirmAfterChain(t, gd, 20)
		assert.Equal(t, 20-int(cfg.ConfirmMin), nk)
		assert.Equal(t, 20-17, ng)
		assert.Greater(t, nk, ng)
	})

	t.Run("congested network: k and depth inflate, then shrink back", func(t *testing.T) {
		e := newEngine(t, cfg)
		fast, tips := layered("pre", [][32]byte{genesis}, 10, 1)
		add(t, e, fast...)

		lowK, lowD := e.CurrentInferredK(), e.ConfirmDepth()
		assert.Equal(t, uint64(0), lowK)
		assert.Equal(t, cfg.ConfirmMin, lowD)

		wide, tips := layered("spike", tips, 8, 8)
		add(t, e, wide...)

		highK, highD := e.CurrentInferredK(), e.ConfirmDepth()
		assert.GreaterOrEqual(t, highK, uint64(3))
		assert.Greater(t, highD, lowD, "confirmation depth widens without reconfiguration")

		last, _ := e.BlockMeta(wide[len(wide)-1].Hash)
		assert.Equal(t, highK, last.InferredK)

		calm, _ := layered("calm", tips, 3*cfg.WindowSize, 1)
		add(t, e, calm...)
		assert.Equal(t, uint64(0), e.CurrentInferredK())
		assert.Equal(t, cfg.ConfirmMin, e.ConfirmDepth(), "depth shrinks back to d_min")
	})

	t.Run("wide DAG: adaptive k keeps more honest blocks blue than fixed k", func(t *testing.T) {
		wide, _ := layered("cmp", [][32]byte{genesis}, 10, 8)

		knight := newEngine(t, cfg)
		add(t, knight, wide...)

		gd, err := ghostdag.New(ghostdag.Config{K: 1, ConfirmDepth: 3})
		require.NoError(t, err)
		require.NoError(t, gd.InitGenesis(genesis, 1))
		add(t, gd, wide...)

		ks, gs := knight.Stats(), gd.Stats()
		assert.Equal(t, uint64(1), gs.CurrentInferredK, "GHOSTDAG stays at its fixed k")
		assert.Greater(t, ks.CurrentInferredK, gs.CurrentInferredK)
		assert.Greater(t, ks.BlueBlocks, gs.BlueBlocks)
		assert.Less(t, ks.RedBlocks, gs.RedBlocks)
	})
}

func TestPopConfirmedNoDuplicates(t *testing.T) {
	t.Run("interleaved pops", func(t *testing.T) {
		blocks := randomDAG(5, 200, 8)
		e := newEngine(t, testConfig())
		seen := map[[32]byte]bool{genesis: true}

		for i, b := range blocks {
			add(t, e, b)

			if i%7 == 0 {
				for _, m := range e.PopConfirmed(uint64(i)) {
					require.False(t, seen[m.Hash])
					assert.True(t, m.Confirmed)

					for _, p := range m.Parents {
						assert.True(t, seen[p], "ancestor confirmed first")
					}

					seen[m.Hash] = true
				}
			}
		}

		assert.Equal(t, len(seen), e.Stats().ConfirmedBlocks)
	})
}

// deployedConfig mirrors config.yaml: W=48, ratio 0.90, alpha 1.5, beta 1, d_min 3.
func deployedConfig() Config {
	cfg := DefaultConfig()
	cfg.WindowSize = 48
	cfg.MaxK = 32
	cfg.MajorityRatio = 0.90
	cfg.ConfirmAlpha = 1.5
	cfg.ConfirmMin = 3
	cfg.ConfirmMax = 64

	return cfg
}

// chainWithSides builds n selected-chain blocks; after every `period` chain blocks one side block
// forks off the same parent and is merged by the next chain block. The off-chain fraction of the
// window is 1/(period+1): a single concurrent (red under k=0) block per fork, as produced by a
// propagation delay slightly above a miner's phase gap.
func chainWithSides(prefix string, start [32]byte, n, period int) ([]*types.DAGBlockMeta, [32]byte) {
	var out []*types.DAGBlockMeta

	prev := []([32]byte){start}

	for i := range n {
		c := blk(fmt.Sprintf("%s-c%d", prefix, i), prev...)
		out = append(out, c)
		prev = [][32]byte{c.Hash}

		if period > 0 && i%period == period-1 {
			// Side block concurrent with c: same parent set as c.
			sd := blk(fmt.Sprintf("%s-s%d", prefix, i), c.Parents...)
			out = append(out, sd)
			prev = append(prev, sd.Hash)
		}
	}

	return out, out[len(out)-1].Hash
}

// ladder builds n blocks where every block misses its immediate predecessor (propagation delay
// above one phase gap but below two): block j references j-2 and j-3, so every block has an
// anticone of size 2 and the minimal 90%-covering k is 2.
func ladder(prefix string, start [32]byte, n int) ([]*types.DAGBlockMeta, [][32]byte) {
	var out []*types.DAGBlockMeta

	at := func(j int) [32]byte {
		if j < 0 {
			return start
		}

		return out[j].Hash
	}

	for j := range n {
		// Block j sees every block up to j-2; its tips are j-2 and j-3 (j-2 does not see j-3).
		parents := [][32]byte{at(j - 2)}
		if j >= 3 {
			parents = append(parents, at(j-3))
		}

		out = append(out, blk(fmt.Sprintf("%s-%d", prefix, j), parents...))
	}

	return out, [][32]byte{at(n - 1), at(n - 2)}
}

func TestMajorityRatioCalibration(t *testing.T) {
	t.Run("LAN: 2-5% off-chain concurrency keeps k=0 and d_dyn=d_min at ratio 0.90", func(t *testing.T) {
		for _, period := range []int{19, 30, 48} { // 5.0%, 3.2%, 2.0% off-chain
			cfg := deployedConfig()
			e := newEngine(t, cfg)
			blocks, _ := chainWithSides(fmt.Sprintf("lan%d", period), genesis, 6*cfg.WindowSize, period)
			add(t, e, blocks...)

			assert.Equal(t, uint64(0), e.CurrentInferredK(), "period %d", period)
			assert.Equal(t, cfg.ConfirmMin, e.ConfirmDepth(), "period %d", period)

			for _, b := range blocks {
				m, _ := e.BlockMeta(b.Hash)
				assert.Equal(t, uint64(0), m.InferredK, "period %d block %x", period, b.Hash[:4])
			}
		}
	})

	t.Run("spike: 20-25% off-chain raises k to >=1 and d_dyn above d_min, then shrinks back", func(t *testing.T) {
		for _, period := range []int{3, 4} { // 25%, 20% off-chain
			cfg := deployedConfig()
			cfg.ConfirmMin = 2 // ceil(1.5*k̂+1) = 3 > 2 for k̂ ≈ 1
			e := newEngine(t, cfg)

			pre, tip := chainWithSides(fmt.Sprintf("pre%d", period), genesis, 2*cfg.WindowSize, 30)
			add(t, e, pre...)
			require.Equal(t, uint64(0), e.CurrentInferredK())
			require.Equal(t, cfg.ConfirmMin, e.ConfirmDepth())

			spike, tip := chainWithSides(fmt.Sprintf("spike%d", period), tip, 2*cfg.WindowSize, period)
			add(t, e, spike...)
			assert.GreaterOrEqual(t, e.CurrentInferredK(), uint64(1), "period %d", period)
			assert.Greater(t, e.ConfirmDepth(), cfg.ConfirmMin, "period %d", period)

			calm, _ := chainWithSides(fmt.Sprintf("calm%d", period), tip, 3*cfg.WindowSize, 30)
			add(t, e, calm...)
			assert.Equal(t, uint64(0), e.CurrentInferredK(), "period %d", period)
			assert.Equal(t, cfg.ConfirmMin, e.ConfirmDepth(), "period %d", period)
		}
	})

	t.Run("regression: ratio 0.5 (C1 default) does not react to a 20% spike", func(t *testing.T) {
		cfg := deployedConfig()
		cfg.MajorityRatio = 0.5
		e := newEngine(t, cfg)
		spike, _ := chainWithSides("old", genesis, 2*cfg.WindowSize, 4)
		add(t, e, spike...)
		assert.Equal(t, uint64(0), e.CurrentInferredK())
	})

	t.Run("deployed d_min=3: a ladder spike (k=2) raises d_dyn to 4, then shrinks back", func(t *testing.T) {
		cfg := deployedConfig()
		e := newEngine(t, cfg)

		pre, tip := chainWithSides("lpre", genesis, cfg.WindowSize, 0)
		add(t, e, pre...)
		require.Equal(t, cfg.ConfirmMin, e.ConfirmDepth())

		spike, tips := ladder("ladder", tip, 2*cfg.WindowSize)
		add(t, e, spike...)
		assert.Equal(t, uint64(2), e.CurrentInferredK())
		assert.Equal(t, uint64(4), e.ConfirmDepth(), "ceil(1.5*k̂+1) with k̂ -> 2")

		merge := blk("ladder-merge", tips...)
		add(t, e, merge)

		calm, _ := chainWithSides("lcalm", merge.Hash, 3*cfg.WindowSize, 0)
		add(t, e, calm...)
		assert.Equal(t, uint64(0), e.CurrentInferredK())
		assert.Equal(t, cfg.ConfirmMin, e.ConfirmDepth())
	})
}
