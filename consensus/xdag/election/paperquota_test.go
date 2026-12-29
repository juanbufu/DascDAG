package election

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAllocatePaperQuotas(t *testing.T) {
	cases := []struct {
		name  string
		nodes []int
		want  []int
	}{
		{"4x4: T=4, one seat each", []int{4, 4, 4, 4}, []int{1, 1, 1, 1}},
		{"6x4", []int{4, 4, 4, 4, 4, 4}, []int{1, 1, 1, 1, 1, 1}},
		{"8x4", []int{4, 4, 4, 4, 4, 4, 4, 4}, []int{1, 1, 1, 1, 1, 1, 1, 1}},
		{"4x16: T=8, two seats each", []int{16, 16, 16, 16}, []int{2, 2, 2, 2}},
		{"4x8: T=4", []int{8, 8, 8, 8}, []int{2, 2, 2, 2}},
		{"8x16", []int{16, 16, 16, 16, 16, 16, 16, 16}, []int{2, 2, 2, 2, 2, 2, 2, 2}},
		{"D1 2x4: liveness [2,2], equal split", []int{4, 4}, []int{2, 2}},
		{"D1 2x16", []int{16, 16}, []int{2, 2}},
		// Manuscript example: S1 twice as large; Algorithm 2 prunes [2,1,1] to [1,1,1] (L=3 < L_min).
		{"D2 manuscript example", []int{8, 4, 4}, []int{2, 2, 2}},
		{"ghost organization below T gets no seat", []int{8, 8, 8, 2}, []int{2, 2, 2, 0}},
		{"revoked organization (0 nodes)", []int{4, 4, 4, 0}, []int{2, 2, 2, 0}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, err := AllocatePaperQuotas(PaperQuotaRequest{NodeCounts: tc.nodes, Tau: 0.5, CMin: 4, LMin: 4})
			require.NoError(t, err)
			require.Equal(t, tc.want, r.Quotas)
			require.GreaterOrEqual(t, r.Total, 4)

			for i, v := range r.Quotas {
				require.LessOrEqual(t, v, tc.nodes[i])

				if r.ActiveShards > 2 {
					require.Less(t, 2*v, r.Total, "strictly below half")
				} else {
					require.LessOrEqual(t, 2*v, r.Total)
				}
			}
		})
	}

	t.Run("a single eligible organization cannot form a committee", func(t *testing.T) {
		_, err := AllocatePaperQuotas(PaperQuotaRequest{NodeCounts: []int{4, 0}})
		require.ErrorIs(t, err, ErrPaperQuotaInfeasible)
	})
}
