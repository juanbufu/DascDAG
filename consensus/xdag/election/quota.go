// Package election implements the epoch-level leader election pipeline of the
// dual-layer XDAG sharding design:
//
//   - Algorithm 3 integer seat allocation (AllocateQuotas) in two explicit modes,
//     the production mode QuotaModeStrictLtHalf and the opt-in experimental mode
//     QuotaModeTwoShardBalancedLeHalf;
//   - a pairing-based (t, n) BLS threshold randomness beacon over BN254
//     (GenerateCommitteeKeyShares, SignShare, AggregateBeacon, VerifyBeacon);
//   - a BLS-based verifiable random function (EvaluateVRF, VerifyVRF);
//   - VRF sortition of committee members honoring the allocated quotas (ElectCommittee).
//
// The package only depends on the standard library and the BN254 implementation in
// github.com/ethereum/go-ethereum/crypto/bn256/cloudflare.
package election

import (
	"errors"
	"fmt"
	"math"
	"sort"
)

// QuotaMode selects the guarantee enforced by AllocateQuotas.
type QuotaMode string

const (
	// QuotaModeStrictLtHalf is the default production mode: every shard holds strictly
	// fewer than half of the committee seats (L_i < L/2).
	QuotaModeStrictLtHalf QuotaMode = "strict_lt_half"
	// QuotaModeTwoShardBalancedLeHalf is a strictly opt-in experimental mode for exactly two
	// active shards which splits the committee evenly (L_a = L_b = L/2, i.e. <= 50%).
	// It is NEVER used as an automatic fallback from QuotaModeStrictLtHalf.
	QuotaModeTwoShardBalancedLeHalf QuotaMode = "two_shard_balanced_le_half"
)

const (
	// DefaultLMin is the minimum committee size used when QuotaRequest.LMin is zero.
	DefaultLMin = 4
	// DefaultThresholdT is the proportional allocation ratio used when QuotaRequest.ThresholdT is zero.
	DefaultThresholdT = 1.0

	// GuaranteeStrictLtHalf labels results of QuotaModeStrictLtHalf.
	GuaranteeStrictLtHalf = "strict_lt_half"
	// GuaranteeRelaxedBalancedLeHalf labels results of QuotaModeTwoShardBalancedLeHalf.
	GuaranteeRelaxedBalancedLeHalf = "relaxed_balanced_le_half_experimental"
)

var (
	// ErrStrictQuotaInfeasible reports that no integer committee size satisfies the strict
	// L_i < L/2 guarantee together with L >= LMin and the per-shard capacities.
	ErrStrictQuotaInfeasible = errors.New("strict_lt_half quota allocation infeasible")
	// ErrBalancedSplitInfeasible reports that the experimental two-shard balanced split cannot be applied.
	ErrBalancedSplitInfeasible = errors.New("two_shard_balanced_le_half quota allocation infeasible")
	// ErrInvalidQuotaRequest reports a malformed QuotaRequest.
	ErrInvalidQuotaRequest = errors.New("invalid quota request")
)

// QuotaRequest is the input of AllocateQuotas.
type QuotaRequest struct {
	// Capacities holds the per-shard eligible candidate counts c_i >= 0 for shards 0..S-1.
	Capacities []int
	// LMin is the minimum committee size (0 means DefaultLMin).
	LMin int
	// TargetTotal is the requested committee size L (0 means the smallest feasible L >= LMin).
	TargetTotal int
	// ThresholdT in (0, 1] is the fraction of L distributed proportionally to capacities during
	// the initial allocation stage (0 means DefaultThresholdT).
	ThresholdT float64
	// Mode selects the guarantee ("" means QuotaModeStrictLtHalf).
	Mode QuotaMode
}

// FeasibilityDiagnostics describes why a quota request was rejected.
type FeasibilityDiagnostics struct {
	Mode         QuotaMode
	LMin         int
	TargetTotal  int
	ActiveShards int
	Capacities   []int
	Reason       string
}

// QuotaError wraps ErrStrictQuotaInfeasible or ErrBalancedSplitInfeasible with structured diagnostics.
// Use errors.Is against the sentinel and errors.As to obtain the diagnostics.
type QuotaError struct {
	Diagnostics FeasibilityDiagnostics
	Err         error
}

func (e *QuotaError) Error() string {
	d := e.Diagnostics

	return fmt.Sprintf("%v: %s (mode=%s lmin=%d target=%d active_shards=%d capacities=%v)",
		e.Err, d.Reason, d.Mode, d.LMin, d.TargetTotal, d.ActiveShards, d.Capacities)
}

func (e *QuotaError) Unwrap() error { return e.Err }

// QuotaResult is the output of AllocateQuotas.
type QuotaResult struct {
	Mode QuotaMode
	// GuaranteeLabel is GuaranteeStrictLtHalf or GuaranteeRelaxedBalancedLeHalf.
	GuaranteeLabel string
	// Total is the committee size L = sum(Quotas).
	Total int
	// Quotas holds L_i per shard (same indexing as QuotaRequest.Capacities).
	Quotas []int
	// PerShardCap is the largest per-shard quota allowed by the mode (floor((L-1)/2) or L/2).
	PerShardCap  int
	ActiveShards int
	LMin         int
}

// AllocateQuotas runs Algorithm 3 and returns the per-shard committee seats.
//
// In QuotaModeStrictLtHalf, S_active >= 3 is checked as a necessary condition only; the
// exact integer feasibility condition for a committee size L is
//
//	L >= LMin  and  sum_i min(c_i, floor((L-1)/2)) >= L.
//
// When no such L exists, ErrStrictQuotaInfeasible is returned (wrapped in *QuotaError).
// The strict mode never relaxes the < 50% bound, never drops below LMin and never falls
// back to QuotaModeTwoShardBalancedLeHalf.
func AllocateQuotas(req QuotaRequest) (*QuotaResult, error) {
	norm, err := normalizeRequest(req)
	if err != nil {
		return nil, err
	}

	switch norm.Mode {
	case QuotaModeStrictLtHalf:
		return allocateStrict(norm)
	case QuotaModeTwoShardBalancedLeHalf:
		return allocateBalanced(norm)
	default:
		return nil, fmt.Errorf("%w: unknown mode %q", ErrInvalidQuotaRequest, norm.Mode)
	}
}

// StrictCap returns the strict per-shard cap floor((L-1)/2) for committee size L.
func StrictCap(l int) int {
	if l <= 0 {
		return 0
	}

	return (l - 1) / 2
}

// StrictFeasible reports whether committee size l satisfies the exact integer feasibility
// condition of QuotaModeStrictLtHalf for the given capacities and lMin.
func StrictFeasible(capacities []int, lMin, l int) bool {
	if l < lMin || l <= 0 {
		return false
	}

	limit := StrictCap(l)
	sum := 0

	for _, c := range capacities {
		sum += min(c, limit)
	}

	return sum >= l
}

func normalizeRequest(req QuotaRequest) (QuotaRequest, error) {
	out := req
	out.Capacities = append([]int(nil), req.Capacities...)

	if out.Mode == "" {
		out.Mode = QuotaModeStrictLtHalf
	}

	if out.LMin == 0 {
		out.LMin = DefaultLMin
	}

	if out.ThresholdT == 0 {
		out.ThresholdT = DefaultThresholdT
	}

	switch {
	case len(out.Capacities) == 0:
		return out, fmt.Errorf("%w: no shards", ErrInvalidQuotaRequest)
	case out.LMin < 0:
		return out, fmt.Errorf("%w: negative LMin %d", ErrInvalidQuotaRequest, out.LMin)
	case out.TargetTotal < 0:
		return out, fmt.Errorf("%w: negative TargetTotal %d", ErrInvalidQuotaRequest, out.TargetTotal)
	case math.IsNaN(out.ThresholdT) || out.ThresholdT <= 0 || out.ThresholdT > 1:
		return out, fmt.Errorf("%w: ThresholdT %v not in (0, 1]", ErrInvalidQuotaRequest, out.ThresholdT)
	}

	for i, c := range out.Capacities {
		if c < 0 {
			return out, fmt.Errorf("%w: negative capacity %d for shard %d", ErrInvalidQuotaRequest, c, i)
		}
	}

	return out, nil
}

func activeShards(capacities []int) int {
	n := 0

	for _, c := range capacities {
		if c > 0 {
			n++
		}
	}

	return n
}

func quotaErr(sentinel error, req QuotaRequest, active int, reason string) error {
	return &QuotaError{
		Err: sentinel,
		Diagnostics: FeasibilityDiagnostics{
			Mode:         req.Mode,
			LMin:         req.LMin,
			TargetTotal:  req.TargetTotal,
			ActiveShards: active,
			Capacities:   append([]int(nil), req.Capacities...),
			Reason:       reason,
		},
	}
}

func allocateStrict(req QuotaRequest) (*QuotaResult, error) {
	active := activeShards(req.Capacities)

	sumC := 0
	for _, c := range req.Capacities {
		sumC += c
	}

	// Necessary (not sufficient) condition: with <= 2 active shards some shard always holds >= L/2.
	if active < 3 {
		return nil, quotaErr(ErrStrictQuotaInfeasible, req, active,
			fmt.Sprintf("necessary condition S_active >= 3 violated (S_active = %d)", active))
	}

	l := req.TargetTotal

	if l > 0 {
		if l < req.LMin {
			return nil, quotaErr(ErrStrictQuotaInfeasible, req, active,
				fmt.Sprintf("TargetTotal %d below LMin %d", l, req.LMin))
		}

		if !StrictFeasible(req.Capacities, req.LMin, l) {
			return nil, quotaErr(ErrStrictQuotaInfeasible, req, active,
				fmt.Sprintf("sum_i min(c_i, floor((L-1)/2)) < L for L = %d", l))
		}
	} else {
		l = 0

		for cand := max(req.LMin, 1); cand <= sumC; cand++ {
			if StrictFeasible(req.Capacities, req.LMin, cand) {
				l = cand
				break
			}
		}

		if l == 0 {
			return nil, quotaErr(ErrStrictQuotaInfeasible, req, active,
				fmt.Sprintf("no integer L in [%d, %d] with sum_i min(c_i, floor((L-1)/2)) >= L", req.LMin, sumC))
		}
	}

	quotas := strictStages(req.Capacities, l, req.ThresholdT)

	return &QuotaResult{
		Mode:           QuotaModeStrictLtHalf,
		GuaranteeLabel: GuaranteeStrictLtHalf,
		Total:          l,
		Quotas:         quotas,
		PerShardCap:    StrictCap(l),
		ActiveShards:   active,
		LMin:           req.LMin,
	}, nil
}

// strictStages runs the three Algorithm 3 stages for a feasible committee size l.
func strictStages(capacities []int, l int, threshold float64) []int {
	limit := StrictCap(l)

	sumC := 0
	for _, c := range capacities {
		sumC += c
	}

	quotas := make([]int, len(capacities))
	assigned := 0

	// Stage 1: threshold-based proportional allocation bounded by c_i and cap(L).
	for i, c := range capacities {
		if c == 0 {
			continue
		}

		share := int(math.Floor(threshold * float64(l) * float64(c) / float64(sumC)))
		quotas[i] = min(share, c, limit)
		assigned += quotas[i]
	}

	// Stage 2: liveness floor, every active shard gets at least one seat while seats remain,
	// larger shards first (index tie-break) for determinism.
	order := make([]int, 0, len(capacities))

	for i, c := range capacities {
		if c > 0 {
			order = append(order, i)
		}
	}

	sort.SliceStable(order, func(a, b int) bool {
		return capacities[order[a]] > capacities[order[b]]
	})

	for _, i := range order {
		if assigned >= l {
			break
		}

		if quotas[i] == 0 && limit > 0 {
			quotas[i] = 1
			assigned++
		}
	}

	// Stage 3: strict < L/2 pruning, then exact deficit redistribution to shards with
	// headroom below both cap(L) and c_i. Feasibility guarantees the deficit can be filled.
	for i := range quotas {
		bound := min(capacities[i], limit)
		if quotas[i] > bound {
			assigned -= quotas[i] - bound
			quotas[i] = bound
		}
	}

	for assigned < l {
		best := -1
		bestHead := 0

		for i := range quotas {
			head := min(capacities[i], limit) - quotas[i]
			if head > bestHead {
				best, bestHead = i, head
			}
		}

		if best < 0 {
			break // unreachable for feasible l
		}

		quotas[best]++
		assigned++
	}

	return quotas
}

func allocateBalanced(req QuotaRequest) (*QuotaResult, error) {
	active := activeShards(req.Capacities)
	if active != 2 {
		return nil, quotaErr(ErrBalancedSplitInfeasible, req, active,
			fmt.Sprintf("requires exactly 2 active shards (S_active = %d)", active))
	}

	l := req.TargetTotal

	if l > 0 {
		if l < req.LMin {
			return nil, quotaErr(ErrBalancedSplitInfeasible, req, active,
				fmt.Sprintf("TargetTotal %d below LMin %d", l, req.LMin))
		}

		if l%2 != 0 {
			return nil, quotaErr(ErrBalancedSplitInfeasible, req, active,
				fmt.Sprintf("TargetTotal %d is odd", l))
		}
	} else {
		l = max(req.LMin, 2)
		if l%2 != 0 {
			l++
		}
	}

	half := l / 2
	quotas := make([]int, len(req.Capacities))

	for i, c := range req.Capacities {
		if c == 0 {
			continue
		}

		if c < half {
			return nil, quotaErr(ErrBalancedSplitInfeasible, req, active,
				fmt.Sprintf("shard %d capacity %d < L/2 = %d", i, c, half))
		}

		quotas[i] = half
	}

	return &QuotaResult{
		Mode:           QuotaModeTwoShardBalancedLeHalf,
		GuaranteeLabel: GuaranteeRelaxedBalancedLeHalf,
		Total:          l,
		Quotas:         quotas,
		PerShardCap:    half,
		ActiveShards:   active,
		LMin:           req.LMin,
	}, nil
}
