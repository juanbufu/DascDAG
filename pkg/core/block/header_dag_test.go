package block

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/rlp"
	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/bloom"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
)

// legacyHeader mirrors the Header layout before the DAG optional fields were appended.
type legacyHeader struct {
	ParentBlockHash []byte
	StateRoot       []byte
	Number          uint64
	Type            uint8
	Miner           account.Address
	CreateTime      time.Time
	LocationRoot    []byte

	TxHeaderOpt
	MigrationHeaderOpt
}

func newTestPBFTHeader(t *testing.T) Header {
	t.Helper()

	f, err := bloom.NewFilter(config.BloomFilterCfg{BitsetLen: 256, FilterHashFunc: []string{"sha256", "sha1"}})
	require.NoError(t, err)
	f.Add([]byte("tx-1"), []byte("tx-2"))

	return Header{
		ParentBlockHash: []byte{0x01, 0x02, 0x03},
		StateRoot:       []byte{0xaa, 0xbb},
		Number:          42,
		Type:            TxBlockType,
		Miner:           account.Address{0x11, 0x22, 0x33},
		CreateTime:      time.Unix(1_700_000_000, 123),
		LocationRoot:    []byte{0x0f},
		TxHeaderOpt:     TxHeaderOpt{TxRoot: []byte{0xde, 0xad}, Bloom: *f},
		MigrationHeaderOpt: MigrationHeaderOpt{
			MigratedAccountsRoot: []byte{0xbe, 0xef},
		},
	}
}

func toLegacy(h Header) legacyHeader {
	return legacyHeader{
		ParentBlockHash:    h.ParentBlockHash,
		StateRoot:          h.StateRoot,
		Number:             h.Number,
		Type:               h.Type,
		Miner:              h.Miner,
		CreateTime:         h.CreateTime,
		LocationRoot:       h.LocationRoot,
		TxHeaderOpt:        h.TxHeaderOpt,
		MigrationHeaderOpt: h.MigrationHeaderOpt,
	}
}

func TestHeaderDAGOptionalFields(t *testing.T) {
	t.Run("zero-valued DAG fields keep PBFT RLP bytes and hash identical", func(t *testing.T) {
		for _, h := range []Header{newTestPBFTHeader(t), {}} {
			newBytes, err := h.Encode()
			require.NoError(t, err)

			legacyBytes, err := rlp.EncodeToBytes(toLegacy(h))
			require.NoError(t, err)
			require.Equal(t, legacyBytes, newBytes)

			hash, err := h.Hash()
			require.NoError(t, err)

			legacySum := sha256.Sum256(legacyBytes)
			require.Equal(t, legacySum[:], hash)
		}
	})

	t.Run("empty non-nil DAGParents is NOT zero for RLP and must be normalized to nil", func(t *testing.T) {
		h := newTestPBFTHeader(t)
		h.DAGParents = [][]byte{}

		newBytes, err := h.Encode()
		require.NoError(t, err)

		legacyBytes, err := rlp.EncodeToBytes(toLegacy(h))
		require.NoError(t, err)
		require.NotEqual(t, legacyBytes, newBytes)

		h.DAGParents = nil
		newBytes, err = h.Encode()
		require.NoError(t, err)
		require.Equal(t, legacyBytes, newBytes)
	})

	t.Run("non-zero DAG fields change the hash", func(t *testing.T) {
		h := newTestPBFTHeader(t)
		base, err := h.Hash()
		require.NoError(t, err)

		h.Epoch = 1
		withEpoch, err := h.Hash()
		require.NoError(t, err)
		require.NotEqual(t, base, withEpoch)
	})

	t.Run("non-zero DAG fields round-trip via RLP", func(t *testing.T) {
		h := newTestDAGHeader(t)

		enc, err := h.Encode()
		require.NoError(t, err)

		var dec Header
		require.NoError(t, rlp.DecodeBytes(enc, &dec))
		requireDAGFieldsEqual(t, h, dec)
		require.Equal(t, h.ParentBlockHash, dec.ParentBlockHash)
		require.Equal(t, h.Number, dec.Number)
		require.Equal(t, h.Miner, dec.Miner)

		reEnc, err := dec.Encode()
		require.NoError(t, err)
		require.Equal(t, enc, reEnc)
	})

	t.Run("legacy RLP bytes decode into the extended header", func(t *testing.T) {
		h := newTestPBFTHeader(t)
		legacyBytes, err := rlp.EncodeToBytes(toLegacy(h))
		require.NoError(t, err)

		var dec Header
		require.NoError(t, rlp.DecodeBytes(legacyBytes, &dec))
		require.Nil(t, dec.DAGParents)
		require.Zero(t, dec.BlueScore)
		require.Zero(t, dec.Epoch)
	})

	t.Run("non-zero DAG fields round-trip via gob block encoding", func(t *testing.T) {
		h := newTestDAGHeader(t)
		b := NewBlock(h, Body{TxList: []transaction.Transaction{}}, MigrationOpt{})

		enc, err := b.Encode()
		require.NoError(t, err)

		dec, err := DecodeBlock(enc)
		require.NoError(t, err)
		requireDAGFieldsEqual(t, h, dec.Header)

		wantHash, err := b.Hash()
		require.NoError(t, err)

		gotHash, err := dec.Hash()
		require.NoError(t, err)
		require.Equal(t, wantHash, gotHash)
	})
}

func newTestDAGHeader(t *testing.T) Header {
	t.Helper()

	h := newTestPBFTHeader(t)
	h.DAGParents = [][]byte{{0x01, 0x01}, {0x02, 0x02, 0x02}}
	h.BlueScore = 17
	h.InferredK = 3
	h.DAGTimeNs = 1_700_000_000_000_000_123
	h.ProposerNodeID = 5
	h.ConsensusMode = 2
	h.Epoch = 9

	return h
}

func requireDAGFieldsEqual(t *testing.T, want, got Header) {
	t.Helper()

	require.Equal(t, want.DAGParents, got.DAGParents)
	require.Equal(t, want.BlueScore, got.BlueScore)
	require.Equal(t, want.InferredK, got.InferredK)
	require.Equal(t, want.DAGTimeNs, got.DAGTimeNs)
	require.Equal(t, want.ProposerNodeID, got.ProposerNodeID)
	require.Equal(t, want.ConsensusMode, got.ConsensusMode)
	require.Equal(t, want.Epoch, got.Epoch)
}
