package election

import (
	"errors"
	"fmt"
	"math"
	"sort"
)

// QuotaModePaper is the manuscript's Adaptively Balanced Leader Quota Mechanism (Steps 1-4,
// Algorithm 2) with the two corrections of the final scheme: D1 (exactly two eligible shards split
// the committee evenly) and D2 (a committee pruned below L_min gets one more seat per eligible
// shard per round, then is pruned again).
const QuotaModePaper QuotaMode = "paper"

// GuaranteePaper labels results of QuotaModePaper.
const GuaranteePaper = "paper_lt_half_two_shard_le_half"

// ErrPaperQuotaInfeasible reports that no committee can be formed (fewer than two eligible shards).
var ErrPaperQuotaInfeasible = errors.New("paper quota allocation infeasible")

// PaperQuotaRequest is the input of AllocatePaperQuotas.
type PaperQuotaRequest struct {
	// NodeCounts holds c_i, the non-revoked node count of each shard (organization).
	NodeCounts []int
	Tau        float64 // scaling factor tau of T (default 0.5)
	CMin       int     // c_min, hard floor of T (default 4)
	LMin       int     // L_min, minimum committee size (default 4)
}

// median of all shard node counts, Med(c_i).
func median(cs []int) float64 {
	s := append([]int(nil), cs...)
	sort.Ints(s)

	n := len(s)
	if n%2 == 1 {
		return float64(s[n/2])
	}

	return float64(s[n/2-1]+s[n/2]) / 2
}

// AllocatePaperQuotas runs the manuscript pipeline:
//
//	Step 1: T = max(ceil(tau * Med(c_i)), c_min)
//	Step 2: l_i = floor(c_i / T) if c_i >= T, else 0
//	Step 3: while L < L_min, add one seat to eligible shards in descending node count order
//	Step 4: Algorithm 2 max-first pruning so that max_i l_i < L / 2
//	D1:     exactly two eligible shards get an equal split (<= 50 %) instead of Step 4
//	D2:     if pruning left L < L_min, add one seat to every eligible shard and prune again
//
// Seats never exceed a shard's node count.
func AllocatePaperQuotas(req PaperQuotaRequest) (*QuotaResult, error) {
	tau, cMin, lMin := req.Tau, req.CMin, req.LMin
	if tau <= 0 {
		tau = 0.5
	}

	if cMin <= 0 {
		cMin = 4
	}

	if lMin <= 0 {
		lMin = DefaultLMin
	}

	cs := req.NodeCounts
	if len(cs) == 0 {
		return nil, fmt.Errorf("%w: no shards", ErrPaperQuotaInfeasible)
	}

	t := max(int(math.Ceil(tau*median(cs))), cMin)

	q := make([]int, len(cs))
	var eligible []int

	for i, c := range cs {
		if c >= t {
			q[i] = c / t
			eligible = append(eligible, i)
		}
	}

	if len(eligible) < 2 {
		return nil, fmt.Errorf("%w: %d shard(s) reach the threshold T = %d (node counts %v)",
			ErrPaperQuotaInfeasible, len(eligible), t, cs)
	}

	// Larger shards first, index tie-break.
	sort.SliceStable(eligible, func(a, b int) bool { return cs[eligible[a]] > cs[eligible[b]] })

	sum := func() int {
		s := 0
		for _, v := range q {
			s += v
		}

		return s
	}

	// Step 3: liveness supplement, one seat at a time.
	for progress := true; sum() < lMin && progress; {
		progress = false

		for _, i := range eligible {
			if sum() >= lMin {
				break
			}

			if q[i] < cs[i] {
				q[i]++
				progress = true
			}
		}
	}

	if len(eligible) == 2 {
		// D1: two organizations can only share the committee evenly.
		a, b := eligible[0], eligible[1]
		h := min(q[a], q[b])

		for 2*h < lMin && h < min(cs[a], cs[b]) {
			h++
		}

		q[a], q[b] = h, h

		return paperResult(q, len(eligible), lMin, h), nil
	}

	for {
		prune(q)

		if sum() >= lMin {
			break
		}

		// D2: one more seat for every eligible shard with spare nodes, then prune again.
		grew := false

		for _, i := range eligible {
			if q[i] < cs[i] {
				q[i]++
				grew = true
			}
		}

		if !grew {
			return nil, fmt.Errorf("%w: cannot reach L_min = %d below half per shard (node counts %v)",
				ErrPaperQuotaInfeasible, lMin, cs)
		}
	}

	return paperResult(q, len(eligible), lMin, (sum()-1)/2), nil
}

// prune is Algorithm 2: while the largest quota holds at least half of the seats, cap it to one
// less than all other seats together (0 when there are none).
func prune(q []int) {
	for {
		total, maxIdx := 0, 0

		for i, v := range q {
			total += v
			if v > q[maxIdx] {
				maxIdx = i
			}
		}

		if total == 0 || 2*q[maxIdx] < total {
			return
		}

		others := total - q[maxIdx]
		q[maxIdx] = max(others-1, 0)
	}
}

func paperResult(q []int, active, lMin, perShardCap int) *QuotaResult {
	total := 0
	for _, v := range q {
		total += v
	}

	return &QuotaResult{
		Mode:           QuotaModePaper,
		GuaranteeLabel: GuaranteePaper,
		Total:          total,
		Quotas:         q,
		PerShardCap:    perShardCap,
		ActiveShards:   active,
		LMin:           lMin,
	}
}
