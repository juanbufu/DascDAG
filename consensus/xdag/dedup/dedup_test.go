package dedup

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/types"
)

func tx(i int) [32]byte {
	var h [32]byte
	copy(h[:], fmt.Sprintf("tx-%06d", i))

	return h
}

func txs(lo, hi int) [][32]byte {
	var out [][32]byte
	for i := lo; i < hi; i++ {
		out = append(out, tx(i))
	}

	return out
}

func TestFilterCandidates(t *testing.T) {
	cands := [][32]byte{tx(1), tx(2), tx(3), tx(2), tx(4)}
	tips := [][32]byte{tx(3)}

	t.Run("disabled passes through verbatim", func(t *testing.T) {
		f := NewFilter(false, 0)
		f.ObservePacked([][32]byte{tx(1)})

		out := f.FilterCandidates(cands, tips)
		assert.Equal(t, cands, out)

		out[0] = tx(99)
		assert.Equal(t, tx(1), cands[0], "returns a copy")
	})

	t.Run("enabled drops tip, recent and repeated txs, keeping first-occurrence order", func(t *testing.T) {
		f := NewFilter(true, 0)
		f.ObservePacked([][32]byte{tx(1)})
		assert.Equal(t, [][32]byte{tx(2), tx(4)}, f.FilterCandidates(cands, tips))
	})

	t.Run("enabled drops confirmed txs", func(t *testing.T) {
		f := NewFilter(true, 0)
		f.DeduplicateConfirmedTxs([]*types.DAGBlockMeta{{Hash: [32]byte{1}, TxHashes: [][32]byte{tx(4)}}})
		assert.Equal(t, [][32]byte{tx(1), tx(2)}, f.FilterCandidates(cands, tips))
	})

	t.Run("recent window is bounded", func(t *testing.T) {
		f := NewFilter(true, 3)
		f.ObservePacked(txs(0, 5))
		assert.False(t, f.RecentlyPacked(tx(0)))
		assert.False(t, f.RecentlyPacked(tx(1)))
		assert.True(t, f.RecentlyPacked(tx(2)))
		assert.True(t, f.RecentlyPacked(tx(4)))
		assert.Len(t, f.recent, 3)

		f.ObservePacked([][32]byte{tx(4), tx(4), tx(4)})
		assert.True(t, f.RecentlyPacked(tx(4)))
		assert.False(t, f.RecentlyPacked(tx(2)))
	})
}

func TestDeduplicateConfirmedTxs(t *testing.T) {
	t.Run("first occurrence wins deterministically", func(t *testing.T) {
		f := NewFilter(false, 0)
		blocks := []*types.DAGBlockMeta{
			{Hash: [32]byte{1}, TxHashes: [][32]byte{tx(1), tx(2)}},
			nil,
			{Hash: [32]byte{2}, TxHashes: [][32]byte{tx(2), tx(3), tx(1)}},
		}

		u, red := f.DeduplicateConfirmedTxs(blocks)
		assert.Equal(t, 2, red)
		assert.Equal(t, []TxRef{
			{TxHash: tx(1), BlockHash: [32]byte{1}, Index: 0},
			{TxHash: tx(2), BlockHash: [32]byte{1}, Index: 1},
			{TxHash: tx(3), BlockHash: [32]byte{2}, Index: 1},
		}, u)
		assert.Equal(t, uint64(3), f.UniqueTxCount)
		assert.Equal(t, uint64(2), f.DuplicateTxCount)
		assert.InDelta(t, 0.4, f.RedundantRatio(), 1e-9)
		assert.True(t, f.IsConfirmed(tx(3)))
	})

	t.Run("dedup persists across calls", func(t *testing.T) {
		f := NewFilter(true, 0)
		f.DeduplicateConfirmedTxs([]*types.DAGBlockMeta{{Hash: [32]byte{1}, TxHashes: [][32]byte{tx(1)}}})
		u, red := f.DeduplicateConfirmedTxs([]*types.DAGBlockMeta{{Hash: [32]byte{2}, TxHashes: [][32]byte{tx(1)}}})
		assert.Empty(t, u)
		assert.Equal(t, 1, red)
	})

	t.Run("empty ratio", func(t *testing.T) {
		assert.Zero(t, NewFilter(true, 0).RedundantRatio())
	})
}

// simulate runs `miners` parallel miners per round, each packing `per` txs from a shared
// mempool. Miners in the same round see each other's blocks only as recent tips if the
// filter publishes them (sequential gossip within a round).
func simulate(t *testing.T, enabled bool, rounds, miners, per int) *Filter {
	t.Helper()

	f := NewFilter(enabled, 4096)
	mempool := txs(0, rounds*miners*per)
	next := 0

	for r := range rounds {
		var roundBlocks []*types.DAGBlockMeta

		var roundTips [][32]byte

		for m := range miners {
			// Every miner sees the same mempool head.
			window := mempool[next:min(len(mempool), next+miners*per)]
			pack := f.FilterCandidates(window, roundTips)
			pack = pack[:min(per, len(pack))]

			b := &types.DAGBlockMeta{Hash: [32]byte{byte(r), byte(m), 1}, TxHashes: pack}
			roundBlocks = append(roundBlocks, b)
			roundTips = append(roundTips, pack...)
			f.ObservePacked(pack)
		}

		f.DeduplicateConfirmedTxs(roundBlocks)

		// Advance past every tx confirmed this round.
		for next < len(mempool) && f.IsConfirmed(mempool[next]) {
			next++
		}
	}

	return f
}

func TestAblation(t *testing.T) {
	t.Run("enabled filter removes redundant packing", func(t *testing.T) {
		on := simulate(t, true, 10, 4, 25)
		off := simulate(t, false, 10, 4, 25)

		require.Positive(t, off.DuplicateTxCount)
		assert.Zero(t, on.DuplicateTxCount)
		assert.Greater(t, off.RedundantRatio(), on.RedundantRatio())
		assert.Greater(t, on.UniqueTxCount, off.UniqueTxCount, "dedup increases effective throughput")
	})
}

func TestRelayGuard(t *testing.T) {
	t.Run("coordinator only", func(t *testing.T) {
		assert.True(t, IsRelayCoordinator(0, 0))
		assert.False(t, IsRelayCoordinator(1, 0))
		assert.True(t, IsRelayForwarder(2, 2))

		f := NewFilter(true, 0)
		assert.True(t, f.ShouldForwardRelay(3, 0))

		f.RelayLeaderOnly = true
		assert.False(t, f.ShouldForwardRelay(3, 0))
		assert.True(t, f.ShouldForwardRelay(0, 0))
	})
}
