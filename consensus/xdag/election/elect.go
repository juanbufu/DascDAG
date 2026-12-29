package election

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	bn256 "github.com/ethereum/go-ethereum/crypto/bn256/cloudflare"
)

var (
	// ErrInsufficientCandidates reports a shard with fewer eligible candidates than its quota.
	ErrInsufficientCandidates = errors.New("insufficient eligible candidates for shard quota")
	// ErrQuotaShape reports a quota allocation whose shard count does not match the candidate set.
	ErrQuotaShape = errors.New("quota allocation does not match candidate shards")
)

// CandidateVerifier reports whether a candidate's organization or node identity has been revoked
// (e.g. by the global CA's CRL). A nil verifier revokes nothing.
type CandidateVerifier interface {
	IsRevoked(orgID string, shardID, nodeID int64) bool
}

// Candidate is a node applying for a committee seat of its shard in an epoch.
type Candidate struct {
	ShardID   int64
	NodeID    int64
	OrgID     string
	VRFPublic *bn256.G2
	VRFOutput [32]byte
	VRFProof  []byte
}

// Member is an elected committee member.
type Member struct {
	ShardID   int64
	NodeID    int64
	OrgID     string
	VRFOutput [32]byte
}

// Committee is the elected epoch committee. Members is ordered by shard index then VRF score,
// which defines the committee seat index used by the root-chain PBFT (primary = view % L).
type Committee struct {
	Epoch   uint64
	Seed    [32]byte
	Quotas  []int
	ByShard [][]Member
	Members []Member
}

// FilterEligible returns, per shard index, the candidates that belong to that shard, are not revoked,
// are not duplicated and carry a valid VRF proof for seed, sorted by ascending VRF output (node ID
// tie-break). len(result[i]) is the capacity c_i to feed into AllocateQuotas.
func FilterEligible(seed [32]byte, candidatesByShard [][]Candidate, verifier CandidateVerifier) [][]Candidate {
	out := make([][]Candidate, len(candidatesByShard))

	for shard, cands := range candidatesByShard {
		seen := make(map[int64]struct{}, len(cands))
		eligible := make([]Candidate, 0, len(cands))

		for _, c := range cands {
			if c.ShardID != int64(shard) {
				continue
			}

			if _, dup := seen[c.NodeID]; dup {
				continue
			}

			if verifier != nil && verifier.IsRevoked(c.OrgID, c.ShardID, c.NodeID) {
				continue
			}

			if !VerifyVRF(c.VRFPublic, seed, c.ShardID, c.NodeID, c.VRFOutput, c.VRFProof) {
				continue
			}

			seen[c.NodeID] = struct{}{}

			eligible = append(eligible, c)
		}

		sort.Slice(eligible, func(a, b int) bool {
			if cmp := bytes.Compare(eligible[a].VRFOutput[:], eligible[b].VRFOutput[:]); cmp != 0 {
				return cmp < 0
			}

			return eligible[a].NodeID < eligible[b].NodeID
		})

		out[shard] = eligible
	}

	return out
}

// EligibleCapacities returns the per-shard eligible candidate counts.
func EligibleCapacities(eligible [][]Candidate) []int {
	caps := make([]int, len(eligible))
	for i, e := range eligible {
		caps[i] = len(e)
	}

	return caps
}

// ElectCommittee selects, for every shard i, exactly quota.Quotas[i] eligible (non-revoked,
// VRF-verified) candidates with the smallest VRF outputs. It never shrinks a quota silently:
// a shard without enough eligible candidates yields ErrInsufficientCandidates.
func ElectCommittee(
	epoch uint64,
	beaconSeed [32]byte,
	candidatesByShard [][]Candidate,
	quota *QuotaResult,
	verifier CandidateVerifier,
) (*Committee, error) {
	if quota == nil || len(quota.Quotas) != len(candidatesByShard) {
		return nil, fmt.Errorf("%w: %d shards of candidates", ErrQuotaShape, len(candidatesByShard))
	}

	eligible := FilterEligible(beaconSeed, candidatesByShard, verifier)
	com := &Committee{
		Epoch:   epoch,
		Seed:    beaconSeed,
		Quotas:  append([]int(nil), quota.Quotas...),
		ByShard: make([][]Member, len(eligible)),
	}

	for shard, need := range quota.Quotas {
		if need > len(eligible[shard]) {
			return nil, fmt.Errorf("%w: shard %d needs %d, has %d",
				ErrInsufficientCandidates, shard, need, len(eligible[shard]))
		}

		for _, c := range eligible[shard][:need] {
			m := Member{ShardID: c.ShardID, NodeID: c.NodeID, OrgID: c.OrgID, VRFOutput: c.VRFOutput}
			com.ByShard[shard] = append(com.ByShard[shard], m)
			com.Members = append(com.Members, m)
		}
	}

	return com, nil
}
