package ghostdag

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/types"
)

var genesis = hashOf("genesis")

func hashOf(s string) [32]byte { return sha256.Sum256([]byte(s)) }

func blk(name string, parents ...[32]byte) *types.DAGBlockMeta {
	return &types.DAGBlockMeta{
		Hash:     hashOf(name),
		Parents:  parents,
		TxHashes: [][32]byte{hashOf("tx-" + name)},
	}
}

func newEngine(t *testing.T, k, depth uint64) *Engine {
	t.Helper()

	e, err := New(Config{K: k, ConfirmDepth: depth})
	require.NoError(t, err)
	require.NoError(t, e.InitGenesis(genesis, 1))

	return e
}

// randomDAG builds a deterministic concurrent multi-branch DAG: each block references 1–3
// random blocks among the last `spread` blocks.
func randomDAG(seed uint64, n, spread int) []*types.DAGBlockMeta {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	all := [][32]byte{genesis}

	var out []*types.DAGBlockMeta

	for i := range n {
		lo := max(0, len(all)-spread)
		np := 1 + r.IntN(3)
		set := map[[32]byte]struct{}{}

		var parents [][32]byte

		for range np {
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

// replay inserts blocks in the given order, buffering orphans until their parents arrive,
// and asserts that rejected orphans never mutate the engine.
func replay(t *testing.T, e types.OrderingEngine, blocks []*types.DAGBlockMeta) {
	t.Helper()

	pending := append([]*types.DAGBlockMeta(nil), blocks...)
	for len(pending) > 0 {
		var next []*types.DAGBlockMeta

		for _, b := range pending {
			before := e.Stats().TotalBlocks
			missing, err := e.AddBlock(b)
			require.NoError(t, err)

			if len(missing) > 0 {
				require.False(t, e.HasBlock(b.Hash))
				require.Equal(t, before, e.Stats().TotalBlocks)

				next = append(next, b)
			}
		}

		require.Less(t, len(next), len(pending), "replay made no progress")
		pending = next
	}
}

func TestGenesis(t *testing.T) {
	t.Run("double init", func(t *testing.T) {
		e := newEngine(t, 3, 2)
		assert.True(t, errors.Is(e.InitGenesis(genesis, 1), types.ErrGenesisAlreadyInit))
	})

	t.Run("add before init", func(t *testing.T) {
		e, err := New(DefaultConfig())
		require.NoError(t, err)

		_, err = e.AddBlock(blk("a", genesis))
		assert.True(t, errors.Is(err, types.ErrNotInitialized))

		_, ok := e.SelectedTip()
		assert.False(t, ok)
		assert.Nil(t, e.OrderedBlocks())
		assert.Nil(t, e.PopConfirmed(0))
	})

	t.Run("zero genesis rejected", func(t *testing.T) {
		e, err := New(DefaultConfig())
		require.NoError(t, err)
		assert.True(t, errors.Is(e.InitGenesis([32]byte{}, 0), types.ErrInvalidBlock))
	})

	t.Run("genesis state", func(t *testing.T) {
		e := newEngine(t, 3, 2)
		tip, ok := e.SelectedTip()
		require.True(t, ok)
		assert.Equal(t, genesis, tip)
		assert.Equal(t, [][32]byte{genesis}, e.Tips())
		assert.Equal(t, [][32]byte{genesis}, e.OrderedBlocks())

		m, ok := e.BlockMeta(genesis)
		require.True(t, ok)
		assert.True(t, m.IsBlue)
		assert.True(t, m.Confirmed)
		assert.Nil(t, e.PopConfirmed(0), "genesis is never popped")
		assert.Equal(t, types.ModeGHOSTDAG, e.Mode())
	})

	t.Run("invalid config", func(t *testing.T) {
		_, err := New(Config{K: 1, ConfirmDepth: 0})
		assert.True(t, errors.Is(err, types.ErrInvalidConfig))
	})
}

func TestAddBlockValidation(t *testing.T) {
	e := newEngine(t, 3, 2)

	cases := map[string]*types.DAGBlockMeta{
		"nil":              nil,
		"zero hash":        {Parents: [][32]byte{genesis}},
		"no parents":       {Hash: hashOf("x")},
		"self parent":      {Hash: hashOf("x"), Parents: [][32]byte{hashOf("x")}},
		"duplicate parent": {Hash: hashOf("x"), Parents: [][32]byte{genesis, genesis}},
	}
	for name, m := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := e.AddBlock(m)
			assert.True(t, errors.Is(err, types.ErrInvalidBlock))
		})
	}
}

func TestMissingParentsNoMutation(t *testing.T) {
	t.Run("reports sorted missing parents and leaves state untouched", func(t *testing.T) {
		e := newEngine(t, 3, 2)
		a := blk("a", genesis)
		_, err := e.AddBlock(a)
		require.NoError(t, err)

		before := e.Stats()
		tipsBefore := e.Tips()
		orderBefore := e.OrderedBlocks()

		x, y := hashOf("missing-x"), hashOf("missing-y")
		missing, err := e.AddBlock(blk("orphan", y, a.Hash, x))
		require.NoError(t, err)

		want := [][32]byte{x, y}
		sortHashes(want)
		assert.Equal(t, want, missing)
		assert.False(t, e.HasBlock(hashOf("orphan")))
		assert.Equal(t, before, e.Stats())
		assert.Equal(t, tipsBefore, e.Tips())
		assert.Equal(t, orderBefore, e.OrderedBlocks())
		assert.Equal(t, [][32]byte{a.Hash}, e.Tips(), "parent is still a tip")
	})
}

func TestDuplicateIdempotent(t *testing.T) {
	t.Run("second insertion is a no-op", func(t *testing.T) {
		e := newEngine(t, 3, 2)
		a := blk("a", genesis)
		missing, err := e.AddBlock(a)
		require.NoError(t, err)
		require.Nil(t, missing)

		st := e.Stats()
		order := e.OrderedBlocks()

		mutated := a.Clone()
		mutated.Parents = [][32]byte{hashOf("unknown")}
		missing, err = e.AddBlock(mutated)
		require.NoError(t, err)
		assert.Nil(t, missing)
		assert.Equal(t, st, e.Stats())
		assert.Equal(t, order, e.OrderedBlocks())
	})

	t.Run("caller mutation does not leak", func(t *testing.T) {
		e := newEngine(t, 3, 2)
		a := blk("a", genesis)
		_, err := e.AddBlock(a)
		require.NoError(t, err)

		a.TxHashes[0] = [32]byte{9}
		m, _ := e.BlockMeta(a.Hash)
		assert.Equal(t, hashOf("tx-a"), m.TxHashes[0])
	})
}

func TestChain(t *testing.T) {
	t.Run("linear chain is all blue with increasing blue score", func(t *testing.T) {
		e := newEngine(t, 0, 3)
		prev := genesis
		want := [][32]byte{genesis}

		for i := range 10 {
			b := blk(fmt.Sprintf("c%d", i), prev)
			_, err := e.AddBlock(b)
			require.NoError(t, err)

			m, _ := e.BlockMeta(b.Hash)
			assert.Equal(t, uint64(i+1), m.BlueScore)
			assert.Equal(t, prev, m.SelectedParent)
			assert.True(t, m.IsBlue)

			prev = b.Hash
			want = append(want, b.Hash)
		}

		assert.Equal(t, want, e.OrderedBlocks())
		assert.Equal(t, [][32]byte{prev}, e.Tips())

		popped := e.PopConfirmed(0)
		// tip score 10, depth 3 => blocks with score <= 7 confirmed: c0..c6.
		require.Len(t, popped, 7)

		for i, m := range popped {
			assert.Equal(t, want[i+1], m.Hash)
			assert.True(t, m.Confirmed)
		}

		assert.Empty(t, e.PopConfirmed(0), "no duplicates")
		assert.Equal(t, 8, e.Stats().ConfirmedBlocks)
	})
}

func TestKClusterColoring(t *testing.T) {
	// G <- A, B, C (parallel) <- D (merges all three).
	build := func(t *testing.T, k uint64) (*Engine, [][32]byte, [32]byte) {
		t.Helper()

		e := newEngine(t, k, 1)
		abc := [][32]byte{}

		for _, n := range []string{"A", "B", "C"} {
			b := blk(n, genesis)
			_, err := e.AddBlock(b)
			require.NoError(t, err)

			abc = append(abc, b.Hash)
		}

		d := blk("D", abc...)
		_, err := e.AddBlock(d)
		require.NoError(t, err)

		sortHashes(abc)

		return e, abc, d.Hash
	}

	t.Run("k=0 keeps only the selected parent blue", func(t *testing.T) {
		e, abc, d := build(t, 0)
		m, _ := e.BlockMeta(d)
		assert.Equal(t, abc[0], m.SelectedParent, "lowest hash wins blue-score tie")
		assert.Equal(t, uint64(2), m.BlueScore)

		st := e.Stats()
		assert.Equal(t, 2, st.RedBlocks)
		assert.Equal(t, 3, st.BlueBlocks)
	})

	t.Run("k=1 admits one merge-set block", func(t *testing.T) {
		e, abc, d := build(t, 1)
		m, _ := e.BlockMeta(d)
		assert.Equal(t, uint64(3), m.BlueScore)

		b1, _ := e.BlockMeta(abc[1])
		b2, _ := e.BlockMeta(abc[2])
		assert.True(t, b1.IsBlue)
		assert.False(t, b2.IsBlue)
	})

	t.Run("k=2 colors all blue", func(t *testing.T) {
		e, _, d := build(t, 2)
		m, _ := e.BlockMeta(d)
		assert.Equal(t, uint64(4), m.BlueScore)
		assert.Equal(t, 0, e.Stats().RedBlocks)
		assert.InDelta(t, 2.0/4.0, e.Stats().AvgAnticone, 1e-9)
	})

	t.Run("order lists merge set before merging block", func(t *testing.T) {
		e, abc, d := build(t, 1)
		assert.Equal(t, [][32]byte{genesis, abc[0], abc[1], abc[2], d}, e.OrderedBlocks())
	})
}

func TestForksAndTips(t *testing.T) {
	t.Run("heavier branch becomes selected tip", func(t *testing.T) {
		e := newEngine(t, 0, 2)

		prev := genesis
		for i := range 3 {
			b := blk(fmt.Sprintf("long%d", i), prev)
			_, err := e.AddBlock(b)
			require.NoError(t, err)

			prev = b.Hash
		}

		short := blk("short0", genesis)
		_, err := e.AddBlock(short)
		require.NoError(t, err)

		tips := e.Tips()
		assert.Len(t, tips, 2)

		tip, _ := e.SelectedTip()
		assert.Equal(t, prev, tip)

		m, _ := e.BlockMeta(short.Hash)
		assert.False(t, m.IsBlue, "k=0: the side branch is red in the virtual coloring")

		order := e.OrderedBlocks()
		assert.Equal(t, short.Hash, order[len(order)-1], "off-chain tip ordered after the selected chain")
	})
}

func TestOrderInvariance(t *testing.T) {
	blocks := randomDAG(7, 200, 8)

	run := func(t *testing.T, order []*types.DAGBlockMeta) ([][32]byte, [][32]byte, types.OrderingStats) {
		t.Helper()

		e := newEngine(t, 3, 5)
		replay(t, e, order)

		var popped [][32]byte
		for _, m := range e.PopConfirmed(0) {
			popped = append(popped, m.Hash)
		}

		return e.OrderedBlocks(), popped, e.Stats()
	}

	reversed := make([]*types.DAGBlockMeta, len(blocks))
	for i, b := range blocks {
		reversed[len(blocks)-1-i] = b
	}

	t.Run("opposite permutations give identical order and confirmations", func(t *testing.T) {
		o1, p1, s1 := run(t, blocks)
		o2, p2, s2 := run(t, reversed)

		require.Len(t, o1, len(blocks)+1)
		assert.Equal(t, o1, o2)
		assert.Equal(t, p1, p2)
		assert.NotEmpty(t, p1)
		assert.Equal(t, s1, s2)
		assert.Positive(t, s1.AvgAnticone, "DAG is genuinely concurrent")
	})

	t.Run("random shuffles agree", func(t *testing.T) {
		o1, p1, _ := run(t, blocks)

		for seed := range uint64(3) {
			shuffled := append([]*types.DAGBlockMeta(nil), blocks...)
			rand.New(rand.NewPCG(seed, 1)).Shuffle(len(shuffled), func(i, j int) {
				shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
			})

			o2, p2, _ := run(t, shuffled)
			assert.Equal(t, o1, o2)
			assert.Equal(t, p1, p2)
		}
	})

	t.Run("order is topological and confirmed set is an ancestor-closed prefix", func(t *testing.T) {
		e := newEngine(t, 3, 5)
		replay(t, e, blocks)

		popped := e.PopConfirmed(0)
		order := e.OrderedBlocks()
		pos := map[[32]byte]int{}

		for i, h := range order {
			pos[h] = i
		}

		for _, b := range blocks {
			for _, p := range b.Parents {
				assert.Less(t, pos[p], pos[b.Hash])
			}
		}

		confirmed := map[[32]byte]bool{genesis: true}
		for i, m := range popped {
			assert.Equal(t, order[i+1], m.Hash)

			confirmed[m.Hash] = true
		}

		for _, m := range popped {
			for _, p := range m.Parents {
				assert.True(t, confirmed[p], "parent confirmed before child")
			}
		}
	})
}

func TestIncrementalPopConfirmed(t *testing.T) {
	t.Run("interleaved pops never duplicate and match one-shot order", func(t *testing.T) {
		blocks := randomDAG(11, 150, 6)

		inc := newEngine(t, 3, 4)
		seen := map[[32]byte]bool{}

		var incOrder [][32]byte

		for i, b := range blocks {
			_, err := inc.AddBlock(b)
			require.NoError(t, err)

			if i%10 == 0 {
				for _, m := range inc.PopConfirmed(uint64(i)) {
					require.False(t, seen[m.Hash], "duplicate confirmation")

					seen[m.Hash] = true
					incOrder = append(incOrder, m.Hash)
				}
			}
		}

		for _, m := range inc.PopConfirmed(0) {
			require.False(t, seen[m.Hash])

			incOrder = append(incOrder, m.Hash)
		}

		assert.Equal(t, incOrder, inc.OrderedBlocks()[1:len(incOrder)+1])
	})
}

// pastSets computes past(b) for every block by brute force.
func pastSets(blocks []*types.DAGBlockMeta) map[[32]byte]map[[32]byte]bool {
	past := map[[32]byte]map[[32]byte]bool{genesis: {}}
	for _, b := range blocks {
		s := map[[32]byte]bool{}

		for _, p := range b.Parents {
			s[p] = true
			for x := range past[p] {
				s[x] = true
			}
		}

		past[b.Hash] = s
	}

	return past
}

func TestBlueSetIsKCluster(t *testing.T) {
	for _, k := range []uint64{0, 1, 3, 5} {
		t.Run(fmt.Sprintf("k=%d", k), func(t *testing.T) {
			blocks := randomDAG(100+k, 120, 10)
			e := newEngine(t, k, 3)
			replay(t, e, blocks)

			past := pastSets(blocks)

			var blues [][32]byte

			for _, h := range e.OrderedBlocks() {
				if m, _ := e.BlockMeta(h); m.IsBlue {
					blues = append(blues, h)
				}
			}

			reds := len(blocks) + 1 - len(blues)
			assert.Equal(t, reds, e.Stats().RedBlocks)

			for _, a := range blues {
				var anti uint64

				for _, b := range blues {
					if a != b && !past[a][b] && !past[b][a] {
						anti++
					}
				}

				assert.LessOrEqual(t, anti, k, "blue anticone exceeds k")
			}
		})
	}
}

func TestWindow(t *testing.T) {
	t.Run("top-W of the past in topological order", func(t *testing.T) {
		e := newEngine(t, 3, 2)
		blocks := randomDAG(3, 80, 6)
		replay(t, e, blocks)

		tips := e.Tips()
		win := View{c: e.Core}.Window(tips, 20)
		require.Len(t, win, 20)

		for i := 1; i < len(win); i++ {
			assert.LessOrEqual(t, win[i-1].Height, win[i].Height)
		}

		minH := win[0].Height
		inWin := map[[32]byte]bool{}

		for _, w := range win {
			inWin[w.Hash] = true
		}

		past := pastSets(blocks)
		cover := map[[32]byte]bool{}

		for _, tip := range tips {
			cover[tip] = true
			for x := range past[tip] {
				cover[x] = true
			}
		}

		for h := range cover {
			if e.nodes[h].height > minH {
				assert.True(t, inWin[h], "every block above the cutoff is in the window")
			}
		}

		assert.Nil(t, View{c: e.Core}.Window(nil, 5))
		assert.Nil(t, View{c: e.Core}.Window(tips, 0))
	})
}
