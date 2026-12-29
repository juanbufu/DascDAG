package message

import (
	"bytes"
	"encoding/gob"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
)

func decodePayload[T any](t *testing.T, payload []byte) T {
	t.Helper()

	var out T
	require.NoError(t, gob.NewDecoder(bytes.NewReader(payload)).Decode(&out))

	return out
}

func roundTrip[T any](t *testing.T, msg T, wantType string) {
	t.Helper()

	for _, in := range []any{msg, &msg} {
		w, err := WrapMsg(in)
		require.NoError(t, err)
		require.Equal(t, wantType, w.MsgType)
		require.Equal(t, msg, decodePayload[T](t, w.Payload))
	}
}

func testDAGBlock() *block.Block {
	h := block.Header{
		ParentBlockHash: []byte{0x01},
		StateRoot:       []byte{0x02},
		Number:          7,
		Type:            block.TxBlockType,
		Miner:           account.Address{0x09},
		CreateTime:      time.Unix(1_700_000_000, 0).UTC(),
		DAGParents:      [][]byte{{0xaa}, {0xbb}},
		BlueScore:       11,
		InferredK:       2,
		DAGTimeNs:       1_700_000_000_000_000_000,
		ProposerNodeID:  3,
		ConsensusMode:   1,
		Epoch:           4,
	}

	return block.NewBlock(h, block.Body{}, block.MigrationOpt{})
}

func TestDAGMessagesRoundTrip(t *testing.T) {
	gossip := DAGBlockGossipMsg{
		Block:     testDAGBlock(),
		BlockHash: [32]byte{0x01, 0x02},
		PowNonce:  12345,
		Signature: []byte{0x5a},
		ShardID:   1,
		NodeID:    2,
	}

	t.Run("DAGBlockGossip", func(t *testing.T) {
		w, err := WrapMsg(gossip)
		require.NoError(t, err)
		require.Equal(t, DAGBlockGossipMessageType, w.MsgType)

		got := decodePayload[DAGBlockGossipMsg](t, w.Payload)
		require.Equal(t, gossip.BlockHash, got.BlockHash)
		require.Equal(t, gossip.PowNonce, got.PowNonce)
		require.Equal(t, gossip.Signature, got.Signature)
		require.Equal(t, gossip.Block.DAGParents, got.Block.DAGParents)
		require.Equal(t, gossip.Block.BlueScore, got.Block.BlueScore)
		require.Equal(t, gossip.Block.Epoch, got.Block.Epoch)

		wantHash, err := gossip.Block.Hash()
		require.NoError(t, err)

		gotHash, err := got.Block.Hash()
		require.NoError(t, err)
		require.Equal(t, wantHash, gotHash)
	})

	t.Run("DAGMissingReq", func(t *testing.T) {
		roundTrip(t, DAGMissingReqMsg{
			MissingHashes: [][32]byte{{0x01}, {0x02}},
			ShardID:       1,
			NodeID:        3,
		}, DAGMissingReqMessageType)
	})

	t.Run("DAGMissingResp", func(t *testing.T) {
		resp := DAGMissingRespMsg{
			Blocks:   []DAGBlockGossipMsg{gossip},
			NotFound: [][32]byte{{0x03}},
			ShardID:  1,
			NodeID:   2,
		}
		w, err := WrapMsg(&resp)
		require.NoError(t, err)
		require.Equal(t, DAGMissingRespMessageType, w.MsgType)

		got := decodePayload[DAGMissingRespMsg](t, w.Payload)
		require.Len(t, got.Blocks, 1)
		require.Equal(t, gossip.BlockHash, got.Blocks[0].BlockHash)
		require.Equal(t, resp.NotFound, got.NotFound)
	})

	t.Run("CommitteePreprepare", func(t *testing.T) {
		roundTrip(t, CommitteePreprepareMsg{
			Proposal: []byte("snapshot"), Digest: [32]byte{0x0d}, Signature: []byte{0x01},
			Epoch: 2, View: 1, Seq: 9, ShardID: 0, NodeID: 1,
		}, CommitteePreprepareMessageType)
	})

	t.Run("CommitteePrepare", func(t *testing.T) {
		roundTrip(t, CommitteePrepareMsg{
			Digest: [32]byte{0x0d}, Signature: []byte{0x02},
			Epoch: 2, View: 1, Seq: 9, ShardID: 1, NodeID: 0,
		}, CommitteePrepareMessageType)
	})

	t.Run("CommitteeCommit", func(t *testing.T) {
		roundTrip(t, CommitteeCommitMsg{
			Digest: [32]byte{0x0d}, Signature: []byte{0x03},
			Epoch: 2, View: 1, Seq: 9, ShardID: 2, NodeID: 0,
		}, CommitteeCommitMessageType)
	})

	t.Run("CommitteeViewChange", func(t *testing.T) {
		roundTrip(t, CommitteeViewChangeMsg{
			NewView: 2, LastStableSeq: 8, PreparedDigest: [32]byte{0x0e}, Reason: "primary timeout",
			Signature: []byte{0x04}, Epoch: 2, ShardID: 3, NodeID: 0,
		}, CommitteeViewChangeMessageType)
	})

	t.Run("CARevocation", func(t *testing.T) {
		roundTrip(t, CARevocationMsg{
			Epoch:          5,
			CRLVersion:     2,
			RevokedOrgIDs:  []string{"org-1"},
			RevokedNodes:   []RevokedNode{{ShardID: 1, NodeID: 3}},
			RevokedSerials: []uint64{42},
			CASignature:    []byte{0xca},
		}, CARevocationMessageType)
	})

	t.Run("CommitteeEnvelope", func(t *testing.T) {
		roundTrip(t, CommitteePrepareMsg{
			Envelope: []byte("gob-committee-msg"), Digest: [32]byte{0x0f},
			Epoch: 3, View: 0, ShardID: 1, NodeID: 0,
		}, CommitteePrepareMessageType)
	})

	t.Run("CommitteeDecision", func(t *testing.T) {
		roundTrip(t, CommitteeDecisionMsg{
			Envelope: []byte("decision"), GlobalMerkleRoot: [32]byte{0xb1},
			Epoch: 4, View: 1, ShardID: 2, NodeID: 0,
		}, CommitteeDecisionMessageType)
	})

	t.Run("CommitteeShardRoot", func(t *testing.T) {
		roundTrip(t, CommitteeShardRootMsg{
			StateRoot: [32]byte{0x5e}, LedgerHeight: 12, Signature: []byte{0x07},
			Epoch: 4, ShardID: 3, NodeID: 0,
		}, CommitteeShardRootMessageType)
	})

	t.Run("DAGMetricReport", func(t *testing.T) {
		roundTrip(t, DAGMetricReportMsg{
			ShardID: 1, Epoch: 2, EngineMode: "dagknight",
			TotalDAGBlocks: 100, BlueBlocks: 90, RedBlocks: 10, OrphanBlocks: 3,
			InferredKMean: 1.25, InferredKMax: 4, ConfirmDepth: 3,
			UniqueTxs: 4000, DuplicateTxs: 12,
			PowModeBlocks: 80, PoaModeBlocks: 20, TotalPowHashes: 123456,
			ElectionDurationNs: 1_500_000, QuotaMode: "strict_lt_half", CommitteeSize: 4, MaxShardSeatRatio: 0.25,
			CommitteeSnapshots: 5, CommitteeViews: 1, CommitteeFinalityNs: 40_000_000, RevokedOrgCount: 1,
			ReportTime: time.Unix(1_700_000_000, 0).UTC(),
		}, DAGMetricReportMessageType)
	})

	t.Run("message type strings are unique", func(t *testing.T) {
		seen := map[string]bool{}
		for _, mt := range []string{
			DAGBlockGossipMessageType, DAGMissingReqMessageType, DAGMissingRespMessageType,
			CommitteePreprepareMessageType, CommitteePrepareMessageType, CommitteeCommitMessageType,
			CommitteeViewChangeMessageType, CARevocationMessageType,
			CommitteeDecisionMessageType, CommitteeShardRootMessageType, DAGMetricReportMessageType,
			PreprepareMessageType, PrepareMessageType, CommitMessageType, ReceiveTxsMessageType,
			CatchupReqMessageType, CatchupRespMessageType, StopConsensusMessageType,
			RelayBlockInfoMessageType, BrokerBlockInfoMessageType, BrokerCLPATxSendAgainMessageType,
			CLPARepartitionStartMessageType, AccountMigrationMessageType,
		} {
			require.False(t, seen[mt], mt)
			seen[mt] = true
		}
	})
}
