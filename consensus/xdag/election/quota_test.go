package election

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requireStrictInvariants(t *testing.T, caps []int, lMin int, res *QuotaResult) {
	t.Helper()

	require.NotNil(t, res)
	require.Len(t, res.Quotas, len(caps))

	sum := 0

	for i, q := range res.Quotas {
		assert.GreaterOrEqual(t, q, 0, "shard %d", i)
		assert.LessOrEqual(t, q, caps[i], "shard %d exceeds capacity", i)
		assert.Less(t, 2*q, res.Total, "shard %d violates L_i < L/2", i)

		sum += q
	}

	assert.Equal(t, res.Total, sum)
	assert.GreaterOrEqual(t, res.Total, lMin)
	assert.Equal(t, QuotaModeStrictLtHalf, res.Mode)
	assert.Equal(t, GuaranteeStrictLtHalf, res.GuaranteeLabel)
}

func requireQuotaErr(t *testing.T, err, sentinel error) FeasibilityDiagnostics {
	t.Helper()

	require.Error(t, err)
	require.ErrorIs(t, err, sentinel)

	var qe *QuotaError

	require.True(t, errors.As(err, &qe))
	assert.NotEmpty(t, qe.Diagnostics.Reason)

	return qe.Diagnostics
}

func TestAllocateQuotasStrictBoundary(t *testing.T) {
	t.Run("S_active==1 rejected", func(t *testing.T) {
		res, err := AllocateQuotas(QuotaRequest{Capacities: []int{10, 0, 0}, LMin: 4})
		assert.Nil(t, res)

		d := requireQuotaErr(t, err, ErrStrictQuotaInfeasible)
		assert.Equal(t, 1, d.ActiveShards)
		assert.Equal(t, QuotaModeStrictLtHalf, d.Mode)
		assert.Equal(t, 4, d.LMin)
		assert.Equal(t, []int{10, 0, 0}, d.Capacities)
	})

	t.Run("S_active==2 rejected and never falls back to balanced", func(t *testing.T) {
		res, err := AllocateQuotas(QuotaRequest{Capacities: []int{4, 4}, LMin: 4})
		assert.Nil(t, res)

		d := requireQuotaErr(t, err, ErrStrictQuotaInfeasible)
		assert.Equal(t, 2, d.ActiveShards)
		assert.NotErrorIs(t, err, ErrBalancedSplitInfeasible)
	})

	t.Run("S_active==3 skewed [10,1,1] LMin=4 rejected (necessary not sufficient)", func(t *testing.T) {
		res, err := AllocateQuotas(QuotaRequest{Capacities: []int{10, 1, 1}, LMin: 4})
		assert.Nil(t, res)

		d := requireQuotaErr(t, err, ErrStrictQuotaInfeasible)
		assert.Equal(t, 3, d.ActiveShards)

		for l := 4; l <= 12; l++ {
			assert.False(t, StrictFeasible([]int{10, 1, 1}, 4, l), "L=%d", l)
		}
	})

	t.Run("explicit target [10,1,1] TargetTotal=5 rejected", func(t *testing.T) {
		_, err := AllocateQuotas(QuotaRequest{Capacities: []int{10, 1, 1}, LMin: 4, TargetTotal: 5})
		d := requireQuotaErr(t, err, ErrStrictQuotaInfeasible)
		assert.Equal(t, 5, d.TargetTotal)
	})

	t.Run("sum capacities below LMin rejected", func(t *testing.T) {
		_, err := AllocateQuotas(QuotaRequest{Capacities: []int{1, 1, 1}, LMin: 4})
		requireQuotaErr(t, err, ErrStrictQuotaInfeasible)
	})

	t.Run("target below LMin rejected, never drops below LMin", func(t *testing.T) {
		_, err := AllocateQuotas(QuotaRequest{Capacities: []int{5, 5, 5, 5}, LMin: 6, TargetTotal: 4})
		requireQuotaErr(t, err, ErrStrictQuotaInfeasible)
	})

	t.Run("multi-shard skewed [100,3,2,2] LMin=4 TargetTotal=8", func(t *testing.T) {
		caps := []int{100, 3, 2, 2}
		res, err := AllocateQuotas(QuotaRequest{Capacities: caps, LMin: 4, TargetTotal: 8})
		require.NoError(t, err)
		requireStrictInvariants(t, caps, 4, res)
		assert.Equal(t, 8, res.Total)
		assert.Equal(t, 3, res.PerShardCap)

		for i, q := range res.Quotas {
			assert.LessOrEqual(t, q, 3, "shard %d", i)
		}
	})

	t.Run("auto target picks smallest feasible L", func(t *testing.T) {
		caps := []int{100, 3, 2, 2}
		res, err := AllocateQuotas(QuotaRequest{Capacities: caps, LMin: 4})
		require.NoError(t, err)
		requireStrictInvariants(t, caps, 4, res)
		assert.Equal(t, 4, res.Total)
		assert.Equal(t, []int{1, 1, 1, 1}, res.Quotas)
	})

	t.Run("auto target skips infeasible LMin", func(t *testing.T) {
		// L=4: cap 1 -> 3 < 4; L=5: cap 2 -> 2+2+1 = 5 >= 5.
		caps := []int{10, 10, 1}
		res, err := AllocateQuotas(QuotaRequest{Capacities: caps, LMin: 4})
		require.NoError(t, err)
		requireStrictInvariants(t, caps, 4, res)
		assert.Equal(t, 5, res.Total)
	})

	t.Run("balanced shards with threshold variants", func(t *testing.T) {
		caps := []int{40, 30, 20, 10, 0}
		for _, thr := range []float64{0.1, 0.5, 1} {
			for _, target := range []int{4, 7, 16, 33} {
				res, err := AllocateQuotas(QuotaRequest{Capacities: caps, LMin: 4, TargetTotal: target, ThresholdT: thr})
				require.NoError(t, err, "T=%v L=%d", thr, target)
				requireStrictInvariants(t, caps, 4, res)
				assert.Equal(t, target, res.Total)
				assert.Equal(t, 0, res.Quotas[4])
			}
		}
	})

	t.Run("exhaustive small capacities match exact feasibility", func(t *testing.T) {
		for a := range 6 {
			for b := range 6 {
				for c := range 6 {
					caps := []int{a, b, c}
					for target := 4; target <= 12; target++ {
						res, err := AllocateQuotas(QuotaRequest{Capacities: caps, LMin: 4, TargetTotal: target})
						if StrictFeasible(caps, 4, target) {
							require.NoError(t, err, "caps=%v L=%d", caps, target)
							requireStrictInvariants(t, caps, 4, res)
						} else {
							require.ErrorIs(t, err, ErrStrictQuotaInfeasible, "caps=%v L=%d", caps, target)
						}
					}
				}
			}
		}
	})

	t.Run("invalid requests", func(t *testing.T) {
		cases := []QuotaRequest{
			{},
			{Capacities: []int{3, -1, 3}},
			{Capacities: []int{3, 3, 3}, LMin: -1},
			{Capacities: []int{3, 3, 3}, TargetTotal: -2},
			{Capacities: []int{3, 3, 3}, ThresholdT: 1.5},
			{Capacities: []int{3, 3, 3}, Mode: "bogus"},
		}
		for _, req := range cases {
			_, err := AllocateQuotas(req)
			require.ErrorIs(t, err, ErrInvalidQuotaRequest, "%+v", req)
		}
	})
}

func TestAllocateQuotasBalancedBoundary(t *testing.T) {
	mode := QuotaModeTwoShardBalancedLeHalf

	t.Run("[4,4] LMin=4 succeeds with [2,2]", func(t *testing.T) {
		res, err := AllocateQuotas(QuotaRequest{Capacities: []int{4, 4}, LMin: 4, Mode: mode})
		require.NoError(t, err)
		assert.Equal(t, []int{2, 2}, res.Quotas)
		assert.Equal(t, 4, res.Total)
		assert.Equal(t, mode, res.Mode)
		assert.Equal(t, GuaranteeRelaxedBalancedLeHalf, res.GuaranteeLabel)

		for _, q := range res.Quotas {
			assert.LessOrEqual(t, 2*q, res.Total)
		}
	})

	t.Run("odd TargetTotal=5 fails", func(t *testing.T) {
		_, err := AllocateQuotas(QuotaRequest{Capacities: []int{4, 4}, LMin: 4, TargetTotal: 5, Mode: mode})
		d := requireQuotaErr(t, err, ErrBalancedSplitInfeasible)
		assert.Equal(t, mode, d.Mode)
	})

	t.Run("[10,1] fails", func(t *testing.T) {
		_, err := AllocateQuotas(QuotaRequest{Capacities: []int{10, 1}, LMin: 4, Mode: mode})
		requireQuotaErr(t, err, ErrBalancedSplitInfeasible)
	})

	t.Run("S_active==3 fails relaxed mode", func(t *testing.T) {
		_, err := AllocateQuotas(QuotaRequest{Capacities: []int{4, 4, 4}, LMin: 4, Mode: mode})
		d := requireQuotaErr(t, err, ErrBalancedSplitInfeasible)
		assert.Equal(t, 3, d.ActiveShards)
	})

	t.Run("S_active==1 fails relaxed mode", func(t *testing.T) {
		_, err := AllocateQuotas(QuotaRequest{Capacities: []int{0, 9}, LMin: 4, Mode: mode})
		requireQuotaErr(t, err, ErrBalancedSplitInfeasible)
	})

	t.Run("target below LMin fails", func(t *testing.T) {
		_, err := AllocateQuotas(QuotaRequest{Capacities: []int{9, 9}, LMin: 6, TargetTotal: 4, Mode: mode})
		requireQuotaErr(t, err, ErrBalancedSplitInfeasible)
	})

	t.Run("odd LMin rounds up to even and skips inactive shard", func(t *testing.T) {
		res, err := AllocateQuotas(QuotaRequest{Capacities: []int{3, 0, 3}, LMin: 5, Mode: mode})
		require.NoError(t, err)
		assert.Equal(t, []int{3, 0, 3}, res.Quotas)
		assert.Equal(t, 6, res.Total)
	})
}
