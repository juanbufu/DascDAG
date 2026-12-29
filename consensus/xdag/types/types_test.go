package types

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseConsensusEngineMode(t *testing.T) {
	t.Run("known modes", func(t *testing.T) {
		m, err := ParseConsensusEngineMode("dagknight")
		require.NoError(t, err)
		assert.Equal(t, ModeDAGKNIGHT, m)

		m, err = ParseConsensusEngineMode("ghostdag")
		require.NoError(t, err)
		assert.Equal(t, ModeGHOSTDAG, m)
	})

	t.Run("unknown mode", func(t *testing.T) {
		_, err := ParseConsensusEngineMode("pbft")
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrUnknownEngineMode))
	})
}

func TestDAGBlockMetaClone(t *testing.T) {
	t.Run("deep copy", func(t *testing.T) {
		orig := &DAGBlockMeta{
			Hash:       [32]byte{1},
			Parents:    [][32]byte{{2}, {3}},
			TxHashes:   [][32]byte{{4}},
			PayloadRef: []byte{5, 6},
			BlueScore:  7,
		}
		c := orig.Clone()
		require.Equal(t, orig, c)

		c.Parents[0] = [32]byte{9}
		c.TxHashes[0] = [32]byte{9}
		c.PayloadRef[0] = 9

		assert.Equal(t, [32]byte{2}, orig.Parents[0])
		assert.Equal(t, [32]byte{4}, orig.TxHashes[0])
		assert.Equal(t, byte(5), orig.PayloadRef[0])
	})

	t.Run("nil", func(t *testing.T) {
		var m *DAGBlockMeta
		assert.Nil(t, m.Clone())
	})
}

func TestErrorsDistinct(t *testing.T) {
	t.Run("sentinels are distinct", func(t *testing.T) {
		errs := []error{ErrGenesisAlreadyInit, ErrNotInitialized, ErrInvalidBlock, ErrInvalidConfig, ErrUnknownEngineMode}
		for i := range errs {
			for j := range errs {
				if i != j {
					assert.False(t, errors.Is(errs[i], errs[j]))
				}
			}
		}
	})
}
