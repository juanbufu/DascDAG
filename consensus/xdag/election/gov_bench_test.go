package election

import (
	"crypto/rand"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// govBenchEnv gates TestGovernanceBenchmarkExport: it names the output directory of
// governance_summary.{csv,json}. Unset, the test is skipped so `go test ./...` stays fast.
const govBenchEnv = "GOV_BENCH_OUT"

const govBenchTrials = 20

type govScenario struct {
	Name       string
	Class      string // balanced | skewed | boundary
	Capacities []int
	LMin       int
	Mode       QuotaMode
	WantErr    error // expected AllocateQuotas error (nil = feasible)
}

type govStat struct {
	MeanMs float64 `json:"mean_ms"`
	SDMs   float64 `json:"sd_ms"`
}

type govResult struct {
	Name             string             `json:"name"`
	Class            string             `json:"class"`
	Capacities       []int              `json:"capacities"`
	LMin             int                `json:"l_min"`
	Mode             string             `json:"mode"`
	Trials           int                `json:"trials"`
	BeaconN          int                `json:"beacon_n"`
	BeaconT          int                `json:"beacon_t"`
	Feasibility      string             `json:"feasibility"`
	Guarantee        string             `json:"guarantee,omitempty"`
	CommitteeSize    int                `json:"committee_size"`
	Quotas           []int              `json:"quotas"`
	MaxShardSeatRate float64            `json:"max_shard_seat_ratio"`
	Timings          map[string]govStat `json:"timings"`
}

var govTimingKeys = []string{
	"beacon_setup_keyshares", "beacon_sign_share", "beacon_sign_t_shares", "beacon_aggregate", "beacon_verify",
	"vrf_eval", "vrf_verify", "allocate_quotas", "elect_committee",
}

func govScenarios() []govScenario {
	s := QuotaModeStrictLtHalf

	return []govScenario{
		{Name: "balanced_4x4", Class: "balanced", Capacities: []int{4, 4, 4, 4}, LMin: 4, Mode: s},
		{Name: "balanced_4x16", Class: "balanced", Capacities: []int{16, 16, 16, 16}, LMin: 4, Mode: s},
		{Name: "balanced_8x16", Class: "balanced", Capacities: []int{16, 16, 16, 16, 16, 16, 16, 16}, LMin: 4, Mode: s},
		{Name: "skewed_100_3_2_2", Class: "skewed", Capacities: []int{100, 3, 2, 2}, LMin: 4, Mode: s},
		{Name: "skewed_64_4_4_4", Class: "skewed", Capacities: []int{64, 4, 4, 4}, LMin: 4, Mode: s},
		{Name: "skewed_32_16_8_4", Class: "skewed", Capacities: []int{32, 16, 8, 4}, LMin: 4, Mode: s},
		{
			Name: "boundary_10_1_1_lmin4_strict", Class: "boundary", Capacities: []int{10, 1, 1}, LMin: 4, Mode: s,
			WantErr: ErrStrictQuotaInfeasible,
		},
		{
			Name: "boundary_s2_4_4_strict", Class: "boundary", Capacities: []int{4, 4}, LMin: 4, Mode: s,
			WantErr: ErrStrictQuotaInfeasible,
		},
		{
			Name: "boundary_s2_4_4_two_shard_balanced", Class: "boundary", Capacities: []int{4, 4}, LMin: 4,
			Mode: QuotaModeTwoShardBalancedLeHalf,
		},
	}
}

func msSince(t0 time.Time) float64 { return float64(time.Since(t0).Nanoseconds()) / 1e6 }

func meanSD(xs []float64) govStat {
	if len(xs) == 0 {
		return govStat{}
	}

	var sum float64
	for _, x := range xs {
		sum += x
	}

	m := sum / float64(len(xs))

	var ss float64
	for _, x := range xs {
		ss += (x - m) * (x - m)
	}

	sd := 0.0
	if len(xs) > 1 {
		sd = math.Sqrt(ss / float64(len(xs)-1))
	}

	return govStat{MeanMs: m, SDMs: sd}
}

// runGovScenario measures one scenario over govBenchTrials fresh key sets.
func runGovScenario(t *testing.T, sc govScenario) govResult {
	t.Helper()

	total := 0
	for _, c := range sc.Capacities {
		total += c
	}

	res := govResult{
		Name: sc.Name, Class: sc.Class, Capacities: sc.Capacities, LMin: sc.LMin, Mode: string(sc.Mode),
		Trials: govBenchTrials, BeaconN: total, BeaconT: DefaultThreshold(total), Timings: map[string]govStat{},
	}
	samples := map[string][]float64{}

	var prevSeed [32]byte

	for trial := range govBenchTrials {
		// BLS (t, n) threshold beacon.
		t0 := time.Now()
		keys, err := GenerateCommitteeKeySharesWithReader(rand.Reader, total, res.BeaconT)
		samples["beacon_setup_keyshares"] = append(samples["beacon_setup_keyshares"], msSince(t0))

		require.NoError(t, err)

		msg := BeaconMessage(uint64(trial), prevSeed)
		shares := make([]*SignatureShare, 0, res.BeaconT)
		t1 := time.Now()

		for i, ks := range keys.Shares[:res.BeaconT] {
			ts := time.Now()
			sh, err := SignShare(ks, msg)
			require.NoError(t, err)

			if i == 0 {
				samples["beacon_sign_share"] = append(samples["beacon_sign_share"], msSince(ts))
			}

			shares = append(shares, sh)
		}

		samples["beacon_sign_t_shares"] = append(samples["beacon_sign_t_shares"], msSince(t1))

		t0 = time.Now()
		beacon, err := AggregateBeacon(keys.Public, shares, msg)
		samples["beacon_aggregate"] = append(samples["beacon_aggregate"], msSince(t0))

		require.NoError(t, err)

		t0 = time.Now()
		ok := VerifyBeacon(keys.Public.Master, beacon)
		samples["beacon_verify"] = append(samples["beacon_verify"], msSince(t0))

		require.True(t, ok)

		prevSeed = beacon.Seed

		// BLS-VRF candidates (one key per node; the first evaluation and verification are timed).
		cands := make([][]Candidate, len(sc.Capacities))

		for s, c := range sc.Capacities {
			for n := range c {
				k, err := GenerateVRFKey(rand.Reader)
				require.NoError(t, err)

				t0 = time.Now()
				out, proof, err := EvaluateVRF(k.SK, beacon.Seed, int64(s), int64(n))
				el := msSince(t0)

				require.NoError(t, err)

				if s == 0 && n == 0 {
					samples["vrf_eval"] = append(samples["vrf_eval"], el)

					t0 = time.Now()
					v := VerifyVRF(k.PK, beacon.Seed, int64(s), int64(n), out, proof)
					samples["vrf_verify"] = append(samples["vrf_verify"], msSince(t0))

					require.True(t, v)
				}

				cands[s] = append(cands[s], Candidate{
					ShardID: int64(s), NodeID: int64(n), OrgID: fmt.Sprintf("org-%d", n),
					VRFPublic: k.PK, VRFOutput: out, VRFProof: proof,
				})
			}
		}

		// Algorithm 3 quota allocation.
		t0 = time.Now()
		q, err := AllocateQuotas(QuotaRequest{
			Capacities: sc.Capacities, LMin: sc.LMin, ThresholdT: 0.5, Mode: sc.Mode,
		})
		samples["allocate_quotas"] = append(samples["allocate_quotas"], msSince(t0))

		if sc.WantErr != nil {
			require.ErrorIs(t, err, sc.WantErr)

			var qe *QuotaError
			require.True(t, errors.As(err, &qe))

			res.Feasibility = "infeasible (" + errName(sc.WantErr) + "): " + qe.Diagnostics.Reason

			continue
		}

		require.NoError(t, err)

		// Full election: VRF verification of every candidate (FilterEligible) + sortition.
		t0 = time.Now()
		com, err := ElectCommittee(uint64(trial), beacon.Seed, cands, q, nil)
		samples["elect_committee"] = append(samples["elect_committee"], msSince(t0))

		require.NoError(t, err)
		require.Len(t, com.Members, q.Total)

		best := 0
		for _, l := range q.Quotas {
			best = max(best, l)
		}

		res.Feasibility = "feasible"
		res.Guarantee = q.GuaranteeLabel
		res.CommitteeSize = q.Total
		res.Quotas = q.Quotas
		res.MaxShardSeatRate = float64(best) / float64(q.Total)
	}

	for _, k := range govTimingKeys {
		if xs, ok := samples[k]; ok {
			res.Timings[k] = meanSD(xs)
		}
	}

	return res
}

func errName(err error) string {
	switch {
	case errors.Is(err, ErrStrictQuotaInfeasible):
		return "ErrStrictQuotaInfeasible"
	case errors.Is(err, ErrBalancedSplitInfeasible):
		return "ErrBalancedSplitInfeasible"
	default:
		return err.Error()
	}
}

func intsString(xs []int) string {
	parts := make([]string, len(xs))
	for i, x := range xs {
		parts[i] = strconv.Itoa(x)
	}

	return "[" + strings.Join(parts, ",") + "]"
}

// TestGovernanceBenchmarkExport measures the BLS threshold beacon, BLS-VRF, Algorithm 3 and the full
// committee election (20 trials per scenario) and writes governance_summary.{csv,json} to $GOV_BENCH_OUT.
func TestGovernanceBenchmarkExport(t *testing.T) {
	out := os.Getenv(govBenchEnv)
	if out == "" {
		t.Skipf("set %s=<dir> to run the governance benchmark exporter", govBenchEnv)
	}

	require.NoError(t, os.MkdirAll(out, 0o755))

	var results []govResult

	for _, sc := range govScenarios() {
		r := runGovScenario(t, sc)
		results = append(results, r)
		t.Logf("%s caps=%v -> %s quotas=%v L=%d elect=%.2f±%.2f ms", r.Name, r.Capacities, r.Feasibility,
			r.Quotas, r.CommitteeSize, r.Timings["elect_committee"].MeanMs, r.Timings["elect_committee"].SDMs)
	}

	js, err := json.MarshalIndent(map[string]any{
		"generated_at": time.Now().Format(time.RFC3339), "trials_per_scenario": govBenchTrials,
		"quota_threshold_t": 0.5, "scenarios": results,
	}, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(out, "governance_summary.json"), js, 0o600))

	f, err := os.Create(filepath.Join(out, "governance_summary.csv"))
	require.NoError(t, err)

	defer f.Close()

	w := csv.NewWriter(f)
	head := []string{
		"scenario", "class", "capacities", "l_min", "mode", "trials", "beacon_n", "beacon_t", "feasibility",
		"guarantee", "committee_size", "quotas", "max_shard_seat_ratio",
	}

	for _, k := range govTimingKeys {
		head = append(head, k+"_mean_ms", k+"_sd_ms")
	}

	require.NoError(t, w.Write(head))

	for _, r := range results {
		row := []string{
			r.Name, r.Class, intsString(r.Capacities), strconv.Itoa(r.LMin), r.Mode, strconv.Itoa(r.Trials),
			strconv.Itoa(r.BeaconN), strconv.Itoa(r.BeaconT), r.Feasibility, r.Guarantee,
			strconv.Itoa(r.CommitteeSize), intsString(r.Quotas), strconv.FormatFloat(r.MaxShardSeatRate, 'f', 4, 64),
		}

		for _, k := range govTimingKeys {
			st, ok := r.Timings[k]
			if !ok {
				row = append(row, "", "")

				continue
			}

			row = append(row, strconv.FormatFloat(st.MeanMs, 'f', 4, 64), strconv.FormatFloat(st.SDMs, 'f', 4, 64))
		}

		require.NoError(t, w.Write(row))
	}

	w.Flush()
	require.NoError(t, w.Error())
}
