// Package dedup implements conflict-aware transaction-pool deduplication for the shard DAG.
//
// Parallel DAG miners that pack from the same mempool tend to include the same
// transactions in sibling blocks. That wastes block space, and after ordering only the
// first occurrence can execute. Filter.FilterCandidates removes candidates already packed in
// recent tips (switchable through Enabled for ablation runs).
// DeduplicateConfirmedTxs always performs the post-ordering, first-occurrence-wins pass
// required for correct execution, and records redundancy statistics.
package dedup

import (
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/types"
)

// DefaultWindowSize is the default number of recently packed tx hashes remembered.
const DefaultWindowSize = 65536

// TxRef locates the executing (first) occurrence of a transaction in the ordered DAG.
type TxRef struct {
	TxHash    [32]byte
	BlockHash [32]byte
	Index     int // position inside the block's TxHashes
}

// Filter is the conflict-aware packing filter and confirmed-tx deduplicator. It is not
// safe for concurrent use; the consensus node drives it from its single event loop.
type Filter struct {
	// Enabled toggles candidate filtering (ablation switch dedup_enabled). When false,
	// FilterCandidates passes candidates through verbatim.
	Enabled bool
	// RelayLeaderOnly restricts cross-shard relay forwarding to the coordinator node.
	RelayLeaderOnly bool

	// UniqueTxCount is the number of distinct confirmed transactions seen.
	UniqueTxCount uint64
	// DuplicateTxCount is the number of redundant confirmed tx occurrences dropped.
	DuplicateTxCount uint64

	windowSize int
	ring       [][32]byte
	ringNext   int
	recent     map[[32]byte]int // tx hash -> occurrences in ring

	confirmed map[[32]byte]struct{}
}

// NewFilter returns a filter remembering up to windowSize recently packed tx hashes
// (DefaultWindowSize if windowSize <= 0).
func NewFilter(enabled bool, windowSize int) *Filter {
	if windowSize <= 0 {
		windowSize = DefaultWindowSize
	}

	return &Filter{
		Enabled:    enabled,
		windowSize: windowSize,
		recent:     make(map[[32]byte]int),
		confirmed:  make(map[[32]byte]struct{}),
	}
}

// ObservePacked records tx hashes packed in a newly seen (unconfirmed) DAG block. The
// window is a bounded ring: the oldest entries are evicted first.
func (f *Filter) ObservePacked(txHashes [][32]byte) {
	for _, h := range txHashes {
		if len(f.ring) < f.windowSize {
			f.ring = append(f.ring, h)
		} else {
			old := f.ring[f.ringNext]
			if f.recent[old]--; f.recent[old] <= 0 {
				delete(f.recent, old)
			}

			f.ring[f.ringNext] = h
			f.ringNext = (f.ringNext + 1) % f.windowSize
		}

		f.recent[h]++
	}
}

// RecentlyPacked reports whether h is in the recent packed window.
func (f *Filter) RecentlyPacked(h [32]byte) bool {
	_, ok := f.recent[h]

	return ok
}

// FilterCandidates returns the candidates to pack. When disabled it returns an unchanged
// copy. When enabled it drops candidates contained in recentTipWindowHashes, in the
// observed recent-packed window, or already confirmed, plus repeated candidates. The order
// of first occurrences is preserved.
func (f *Filter) FilterCandidates(candidateHashes, recentTipWindowHashes [][32]byte) [][32]byte {
	if !f.Enabled {
		return append([][32]byte(nil), candidateHashes...)
	}

	tip := make(map[[32]byte]struct{}, len(recentTipWindowHashes))
	for _, h := range recentTipWindowHashes {
		tip[h] = struct{}{}
	}

	seen := make(map[[32]byte]struct{}, len(candidateHashes))
	out := make([][32]byte, 0, len(candidateHashes))

	for _, h := range candidateHashes {
		if _, ok := seen[h]; ok {
			continue
		}

		seen[h] = struct{}{}

		if _, ok := tip[h]; ok {
			continue
		}

		if _, ok := f.recent[h]; ok {
			continue
		}

		if _, ok := f.confirmed[h]; ok {
			continue
		}

		out = append(out, h)
	}

	return out
}

// DeduplicateConfirmedTxs walks confirmed blocks in their total order and keeps only the
// first occurrence of every tx, including across calls. It always runs, regardless of
// Enabled, because executing a tx twice would be incorrect. It returns the executing
// occurrences and the number of redundant occurrences in this batch, and updates the
// cumulative counters.
func (f *Filter) DeduplicateConfirmedTxs(blocks []*types.DAGBlockMeta) (uniqueTxs []TxRef, redundant int) {
	for _, b := range blocks {
		if b == nil {
			continue
		}

		for i, h := range b.TxHashes {
			if _, ok := f.confirmed[h]; ok {
				redundant++

				continue
			}

			f.confirmed[h] = struct{}{}
			uniqueTxs = append(uniqueTxs, TxRef{TxHash: h, BlockHash: b.Hash, Index: i})
		}
	}

	f.UniqueTxCount += uint64(len(uniqueTxs))
	f.DuplicateTxCount += uint64(redundant)

	return uniqueTxs, redundant
}

// RedundantRatio returns DuplicateTxCount / (UniqueTxCount + DuplicateTxCount), i.e. the
// fraction of confirmed block tx slots wasted on duplicates (0 when nothing confirmed).
func (f *Filter) RedundantRatio() float64 {
	total := f.UniqueTxCount + f.DuplicateTxCount
	if total == 0 {
		return 0
	}

	return float64(f.DuplicateTxCount) / float64(total)
}

// IsConfirmed reports whether tx h has already been confirmed.
func (f *Filter) IsConfirmed(h [32]byte) bool {
	_, ok := f.confirmed[h]

	return ok
}

// ShouldForwardRelay reports whether nodeID should forward cross-shard relay txs: everyone
// when RelayLeaderOnly is false, otherwise only the coordinator.
func (f *Filter) ShouldForwardRelay(nodeID, leaderID int64) bool {
	return !f.RelayLeaderOnly || IsRelayCoordinator(nodeID, leaderID)
}

// IsRelayCoordinator reports whether nodeID is the shard's relay coordinator (leader). Only
// the coordinator forwards relay txs, which avoids N-fold duplicate cross-shard traffic.
func IsRelayCoordinator(nodeID, leaderID int64) bool {
	return nodeID == leaderID
}

// IsRelayForwarder is an alias of IsRelayCoordinator kept for the Phase B contract.
func IsRelayForwarder(nodeID, coordinatorID int64) bool {
	return IsRelayCoordinator(nodeID, coordinatorID)
}
