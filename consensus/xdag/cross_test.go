package xdag

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

func TestRegularRootEntryLimit(t *testing.T) {
	ids, err := newIdentities(2, 4)
	require.NoError(t, err)

	n := Node{
		cfg:   config.ConsensusNodeCfg{BlockchainCfg: config.BlockchainCfg{SystemCfg: config.SystemCfg{BlockSizeLimit: 5000}}},
		lp:    config.LocalParams{ShardID: 0},
		ids:   ids,
		cross: &crossState{store: make(map[batchKey]*heldBatch)},
	}
	for i, count := range []int{4000, 1000, 5000, 1} {
		header := &committee.BatchHeader{SrcShard: 1, ID: uint64(i), Entries: make([]committee.CrossEntry, count)}
		ref := header.Ref([32]byte{})
		n.cross.queue = append(n.cross.queue, ref)
		n.cross.store[batchKey{ref.SrcShard, ref.ID}] = &heldBatch{hdr: header}
	}

	t.Run("zero preserves packing and validation", func(t *testing.T) {
		require.Equal(t, n.cross.queue[:2], n.nextRegular())
		require.NoError(t, n.validateRegular(&committee.EpochSnapshotProposal{Refs: n.cross.queue}))
	})

	t.Run("configured limit accepts exactly 10000 whole entries", func(t *testing.T) {
		n.cfg.DAG.RegularRootEntryLimit = 10000
		refs := n.nextRegular()
		require.Equal(t, n.cross.queue[:3], refs)
		require.NoError(t, n.validateRegular(&committee.EpochSnapshotProposal{Refs: refs}))
		require.ErrorContains(t, n.validateRegular(&committee.EpochSnapshotProposal{Refs: n.cross.queue}), "exceeds entry limit 10000")
		require.EqualValues(t, 5000, n.cfg.BlockSizeLimit)
	})

	t.Run("configured limit still checks batch metadata", func(t *testing.T) {
		ref := n.cross.queue[0]
		ref.Count--
		require.ErrorContains(t, n.validateRegular(&committee.EpochSnapshotProposal{Refs: []committee.BatchRef{ref}}), "reference does not match")
	})
}

func TestRejectDuplicateRegularRef(t *testing.T) {
	ids, err := newIdentities(2, 4)
	require.NoError(t, err)

	header := &committee.BatchHeader{
		SrcShard: 1, ID: 9, Entries: []committee.CrossEntry{{DstShard: 0}},
	}
	digest := header.Digest()
	ref := header.Ref(digest)
	n := Node{
		ids: ids,
		cross: &crossState{
			store: map[batchKey]*heldBatch{{1, 9}: {hdr: header, digest: digest}},
		},
	}

	require.NoError(t, n.validateRegular(&committee.EpochSnapshotProposal{Refs: []committee.BatchRef{ref}}))
	require.ErrorContains(t, n.validateRegular(&committee.EpochSnapshotProposal{Refs: []committee.BatchRef{ref, ref}}),
		"repeated or already authorized")
}

func TestOversizedCrossBatchSafeSplittingAndRejection(t *testing.T) {
	t.Run("oversized single batch is skipped by nextRegular and rejected by validateRegular", func(t *testing.T) {
		ids, err := newIdentities(2, 4)
		require.NoError(t, err)

		n := Node{
			cfg: config.ConsensusNodeCfg{
				BlockchainCfg: config.BlockchainCfg{SystemCfg: config.SystemCfg{BlockSizeLimit: 5000}},
				DAG:           config.DAGCfg{RegularRootEntryLimit: 5},
			},
			lp:    config.LocalParams{ShardID: 0},
			ids:   ids,
			cross: &crossState{store: make(map[batchKey]*heldBatch)},
		}

		oversized := &committee.BatchHeader{SrcShard: 1, ID: 0, Entries: make([]committee.CrossEntry, 6)}
		small := &committee.BatchHeader{SrcShard: 1, ID: 1, Entries: make([]committee.CrossEntry, 4)}
		for _, hdr := range []*committee.BatchHeader{oversized, small} {
			d := hdr.Digest()
			ref := hdr.Ref(d)
			n.cross.queue = append(n.cross.queue, ref)
			n.cross.store[batchKey{ref.SrcShard, ref.ID}] = &heldBatch{hdr: hdr, digest: d}
		}

		// Oversized batch must be skipped without stalling the valid batch behind it.
		refs := n.nextRegular()
		require.Equal(t, []committee.BatchRef{n.cross.queue[1]}, refs)
		require.NoError(t, n.validateRegular(&committee.EpochSnapshotProposal{Refs: refs}))
		require.ErrorContains(t, n.validateRegular(&committee.EpochSnapshotProposal{Refs: []committee.BatchRef{n.cross.queue[0]}}),
			"exceeds entry limit 5")
	})

	t.Run("submitCross splits oversized r1Txs into compliant sub-batches", func(t *testing.T) {
		const (
			shards = 2
			nodes  = 4
		)
		h := newHub()
		topo := testTopo(shards, nodes)
		me := nodetopo.NodeInfo{ShardID: 0, NodeID: 0}
		cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, shards, nodes, config.QuotaModePaper)
		cfg.BlockSizeLimit = 5
		cfg.DAG.RegularRootEntryLimit = 5
		node, err := NewNode(network.NewConnHandler(&hubConn{h: h, self: me}), topo, cfg, config.LocalParams{ShardID: 0, NodeID: 0})
		require.NoError(t, err)
		t.Cleanup(func() { node.closeAll() })

		// Build 12 relay-1 txs destined for shard 1 (exceeding limit=5 -> expect 3 batches: 5, 5, 2).
		all := testTxs(t, 40, shards)
		var r1 []transaction.Transaction
		for _, tx := range all[0] {
			if len(r1) == 12 {
				break
			}
			// Find a recipient on shard 1.
			h, err := txHash32(&tx)
			require.NoError(t, err)
			dstTx := tx
			dstTx.Recipient = all[1][len(r1)%len(all[1])].Recipient
			dstTx.RelayStage = transaction.Relay1Tx
			dstTx.ROriginalHash = h[:]
			r1 = append(r1, dstTx)
		}
		require.Len(t, r1, 12)

		require.NoError(t, node.submitCross(context.Background(), r1, time.Now()))
		require.Len(t, node.cross.unacked, 3, "12 entries with limit=5 must split into 3 compliant batches")
		counts := []int{
			len(node.cross.unacked[0].hdr.Entries),
			len(node.cross.unacked[1].hdr.Entries),
			len(node.cross.unacked[2].hdr.Entries),
		}
		require.Equal(t, []int{5, 5, 2}, counts)
	})
}
