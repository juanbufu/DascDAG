package xdag

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDeriveParams(t *testing.T) {
	// 4 miners, 2 s per miner, Delta = 100 ms, delta = 1 %: mean 0.4 concurrent blocks -> k = 2.
	require.Equal(t, uint64(2), DeriveGhostdagK(4, 2000, 100, 0.01))
	// 16 miners: mean 1.6 -> k = 5.
	require.Equal(t, uint64(5), DeriveGhostdagK(16, 2000, 100, 0.01))
	// q = 0.25, epsilon = 1e-6: (1/3)^13 < 1e-6 <= (1/3)^12.
	require.Equal(t, uint64(13), DeriveConfirmDepth(0.25, 1e-6))
	require.Zero(t, DeriveConfirmDepth(0.5, 1e-6), "no finality at q >= 1/2")
	require.InDelta(t, 1.0/27, ReorgBound(0.25, 3), 1e-12)
	require.InDelta(t, 1.0/243, ReorgBound(0.25, 5), 1e-12)
}
