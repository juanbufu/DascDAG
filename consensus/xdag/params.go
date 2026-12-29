package xdag

import (
	"math"
)

// DeriveGhostdagK returns the smallest k with P(Poisson(2*Delta*lambda) > k) < delta (manuscript
// Section "Sharding Layer Security": k(Delta, lambda, delta)). lambda is the shard block rate: every
// active miner proposes on average once per block interval.
func DeriveGhostdagK(activeMiners int, blockIntervalMs, delayBoundMs int64, delta float64) uint64 {
	if activeMiners <= 0 || blockIntervalMs <= 0 || delayBoundMs <= 0 || delta <= 0 || delta >= 1 {
		return 0
	}

	lambda := float64(activeMiners) / (float64(blockIntervalMs) / 1000)
	mean := 2 * (float64(delayBoundMs) / 1000) * lambda

	term := math.Exp(-mean) // P(X = 0)
	cdf := term

	for k := uint64(0); k < 1024; k++ {
		if 1-cdf < delta {
			return k
		}

		term *= mean / float64(k+1)
		cdf += term
	}

	return 1024
}

// DeriveConfirmDepth returns the smallest blue-score depth d with (q/p)^d < epsilon, p = 1 - q
// (manuscript: the reorganization probability decays as (q/p)^d).
func DeriveConfirmDepth(adversaryShare, epsilon float64) uint64 {
	if adversaryShare <= 0 || adversaryShare >= 0.5 || epsilon <= 0 || epsilon >= 1 {
		return 0
	}

	r := adversaryShare / (1 - adversaryShare)

	return uint64(math.Ceil(math.Log(epsilon) / math.Log(r)))
}

// ReorgBound returns (q/p)^d, the reorganization probability bound of depth d for adversary share q.
func ReorgBound(adversaryShare float64, depth uint64) float64 {
	if adversaryShare <= 0 || adversaryShare >= 1 {
		return 0
	}

	return math.Pow(adversaryShare/(1-adversaryShare), float64(depth))
}
