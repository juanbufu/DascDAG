package election

import (
	"crypto/sha256"
	"math/big"
	mrand "math/rand"
	"testing"

	bn256 "github.com/ethereum/go-ethereum/crypto/bn256/cloudflare"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type staticRevocations struct {
	orgs  map[string]bool
	nodes map[[2]int64]bool
}

func (s staticRevocations) IsRevoked(orgID string, shardID, nodeID int64) bool {
	return s.orgs[orgID] || s.nodes[[2]int64{shardID, nodeID}]
}

func TestThresholdBeacon(t *testing.T) {
	keys, err := GenerateCommitteeKeySharesWithReader(mrand.New(mrand.NewSource(7)), 7, 0)
	require.NoError(t, err)
	require.Equal(t, 5, keys.Public.T, "t = ceil(2n/3)")

	msg := BeaconMessage(3, sha256.Sum256([]byte("prev")))
	shares := make([]*SignatureShare, len(keys.Shares))

	for i, ks := range keys.Shares {
		shares[i], err = SignShare(ks, msg)
		require.NoError(t, err)
		require.True(t, VerifyShare(keys.Public, msg, shares[i]))
	}

	t.Run("default threshold", func(t *testing.T) {
		assert.Equal(t, 3, DefaultThreshold(4))
		assert.Equal(t, 5, DefaultThreshold(7))
		assert.Equal(t, 7, DefaultThreshold(10))
		assert.Equal(t, 1, DefaultThreshold(1))
	})

	t.Run("any t shares give the same verified beacon", func(t *testing.T) {
		b1, err := AggregateBeacon(keys.Public, shares[:5], msg)
		require.NoError(t, err)
		require.True(t, VerifyBeacon(keys.Public.Master, b1))

		b2, err := AggregateBeacon(keys.Public, []*SignatureShare{shares[6], shares[4], shares[2], shares[1], shares[3]}, msg)
		require.NoError(t, err)
		assert.Equal(t, b1.Seed, b2.Seed)
		assert.Equal(t, b1.Signature.Marshal(), b2.Signature.Marshal())

		// The threshold signature equals a direct signature with the master secret.
		secret := new(big.Int)
		idx := []int{1, 2, 3, 4, 5}

		for _, i := range idx {
			secret.Add(secret, new(big.Int).Mul(lagrangeAtZero(i, idx), keys.Shares[i-1].Secret))
		}

		secret.Mod(secret, bn256.Order)
		h, err := HashToG1(msg)
		require.NoError(t, err)
		assert.Equal(t, new(bn256.G1).ScalarMult(h, secret).Marshal(), b1.Signature.Marshal())
	})

	t.Run("t-1 shares fail", func(t *testing.T) {
		_, err := AggregateBeacon(keys.Public, shares[:4], msg)
		require.ErrorIs(t, err, ErrInsufficientShares)

		_, err = AggregateBeacon(keys.Public, []*SignatureShare{shares[0], shares[0], shares[1], shares[2], shares[3]}, msg)
		require.ErrorIs(t, err, ErrInsufficientShares, "duplicates do not count twice")
	})

	t.Run("tampered share rejected", func(t *testing.T) {
		tampered := &SignatureShare{Index: shares[4].Index, Sig: new(bn256.G1).Add(shares[4].Sig, shares[0].Sig)}
		assert.False(t, VerifyShare(keys.Public, msg, tampered))

		_, err := AggregateBeacon(keys.Public, []*SignatureShare{shares[0], shares[1], shares[2], shares[3], tampered}, msg)
		require.ErrorIs(t, err, ErrInsufficientShares)

		b, err := AggregateBeacon(keys.Public, append([]*SignatureShare{tampered}, shares[:5]...), msg)
		require.NoError(t, err, "t valid shares plus a tampered one still aggregate")
		assert.True(t, VerifyBeacon(keys.Public.Master, b))

		wrongMsg, err := SignShare(keys.Shares[5], []byte("other"))
		require.NoError(t, err)
		assert.False(t, VerifyShare(keys.Public, msg, wrongMsg))
	})

	t.Run("tampered beacon rejected", func(t *testing.T) {
		b, err := AggregateBeacon(keys.Public, shares[:5], msg)
		require.NoError(t, err)

		forgedSeed := *b
		forgedSeed.Seed[0] ^= 1
		assert.False(t, VerifyBeacon(keys.Public.Master, &forgedSeed))

		forgedMsg := *b
		forgedMsg.Message = BeaconMessage(4, sha256.Sum256([]byte("prev")))
		assert.False(t, VerifyBeacon(keys.Public.Master, &forgedMsg))

		other, err := GenerateCommitteeKeyShares(4, 0)
		require.NoError(t, err)
		assert.False(t, VerifyBeacon(other.Public.Master, b))
	})

	t.Run("custom threshold and invalid params", func(t *testing.T) {
		k, err := GenerateCommitteeKeyShares(4, 2)
		require.NoError(t, err)
		assert.Equal(t, 2, k.Public.T)

		_, err = GenerateCommitteeKeyShares(3, 4)
		require.ErrorIs(t, err, ErrInvalidThreshold)
		_, err = GenerateCommitteeKeyShares(0, 0)
		require.ErrorIs(t, err, ErrInvalidThreshold)
	})
}

func TestVRF(t *testing.T) {
	rng := mrand.New(mrand.NewSource(11))
	key, err := GenerateVRFKey(rng)
	require.NoError(t, err)

	seed := sha256.Sum256([]byte("epoch-seed"))
	out, proof, err := EvaluateVRF(key.SK, seed, 2, 5)
	require.NoError(t, err)

	t.Run("valid proof verifies and is deterministic", func(t *testing.T) {
		assert.True(t, VerifyVRF(key.PK, seed, 2, 5, out, proof))

		out2, proof2, err := EvaluateVRF(key.SK, seed, 2, 5)
		require.NoError(t, err)
		assert.Equal(t, out, out2)
		assert.Equal(t, proof, proof2)
	})

	t.Run("rejects wrong seed, ids, pk, output and proof", func(t *testing.T) {
		other, err := GenerateVRFKey(rng)
		require.NoError(t, err)

		wrongSeed := seed
		wrongSeed[31] ^= 1
		assert.False(t, VerifyVRF(key.PK, wrongSeed, 2, 5, out, proof))
		assert.False(t, VerifyVRF(key.PK, seed, 3, 5, out, proof))
		assert.False(t, VerifyVRF(key.PK, seed, 2, 6, out, proof))
		assert.False(t, VerifyVRF(other.PK, seed, 2, 5, out, proof))

		wrongOut := out
		wrongOut[0] ^= 1
		assert.False(t, VerifyVRF(key.PK, seed, 2, 5, wrongOut, proof))

		otherOut, otherProof, err := EvaluateVRF(other.SK, seed, 2, 5)
		require.NoError(t, err)
		assert.NotEqual(t, out, otherOut)
		assert.False(t, VerifyVRF(key.PK, seed, 2, 5, otherOut, otherProof))
		assert.False(t, VerifyVRF(key.PK, seed, 2, 5, out, proof[:10]))
		assert.False(t, VerifyVRF(nil, seed, 2, 5, out, proof))
	})

	t.Run("invalid secret", func(t *testing.T) {
		_, _, err := EvaluateVRF(big.NewInt(0), seed, 0, 0)
		require.Error(t, err)
	})
}

type testNode struct {
	cand Candidate
	key  *VRFKey
}

func makeCandidates(t *testing.T, seed [32]byte, perShard []int, orgOf func(shard, node int) string) [][]Candidate {
	t.Helper()

	rng := mrand.New(mrand.NewSource(99))
	out := make([][]Candidate, len(perShard))

	for s, n := range perShard {
		for i := range n {
			k, err := GenerateVRFKey(rng)
			require.NoError(t, err)

			o, p, err := EvaluateVRF(k.SK, seed, int64(s), int64(i))
			require.NoError(t, err)

			out[s] = append(out[s], Candidate{
				ShardID: int64(s), NodeID: int64(i), OrgID: orgOf(s, i), VRFPublic: k.PK, VRFOutput: o, VRFProof: p,
			})
		}
	}

	return out
}

func TestElectCommittee(t *testing.T) {
	keys, err := GenerateCommitteeKeySharesWithReader(mrand.New(mrand.NewSource(5)), 4, 0)
	require.NoError(t, err)

	msg := BeaconMessage(1, [32]byte{})
	shares := make([]*SignatureShare, 0, 3)

	for _, ks := range keys.Shares[:3] {
		s, err := SignShare(ks, msg)
		require.NoError(t, err)

		shares = append(shares, s)
	}

	beacon, err := AggregateBeacon(keys.Public, shares, msg)
	require.NoError(t, err)

	orgOf := func(shard, node int) string {
		if shard == 0 && node < 3 {
			return "evil-org"
		}

		return "org-" + string(rune('a'+node%3))
	}
	cands := makeCandidates(t, beacon.Seed, []int{8, 4, 3, 3}, orgOf)
	revoked := staticRevocations{
		orgs:  map[string]bool{"evil-org": true},
		nodes: map[[2]int64]bool{{1, 0}: true},
	}

	t.Run("end-to-end honors quotas and excludes revoked", func(t *testing.T) {
		eligible := FilterEligible(beacon.Seed, cands, revoked)
		caps := EligibleCapacities(eligible)
		assert.Equal(t, []int{5, 3, 3, 3}, caps)

		quota, err := AllocateQuotas(QuotaRequest{Capacities: caps, LMin: 4, TargetTotal: 8})
		require.NoError(t, err)

		com, err := ElectCommittee(1, beacon.Seed, cands, quota, revoked)
		require.NoError(t, err)
		require.Len(t, com.Members, 8)

		for s, q := range quota.Quotas {
			require.Len(t, com.ByShard[s], q)

			for i, m := range com.ByShard[s] {
				assert.Equal(t, int64(s), m.ShardID)
				assert.NotEqual(t, "evil-org", m.OrgID)
				assert.False(t, revoked.IsRevoked(m.OrgID, m.ShardID, m.NodeID))
				// Members are the q smallest VRF outputs among eligible candidates.
				assert.Equal(t, eligible[s][i].NodeID, m.NodeID)
			}
		}

		again, err := ElectCommittee(1, beacon.Seed, cands, quota, revoked)
		require.NoError(t, err)
		assert.Equal(t, com.Members, again.Members, "deterministic")
	})

	t.Run("forged VRF output and wrong-shard candidates excluded", func(t *testing.T) {
		forged := make([][]Candidate, len(cands))
		for s := range cands {
			forged[s] = append([]Candidate(nil), cands[s]...)
		}

		forged[2][0].VRFOutput = [32]byte{} // would otherwise win sortition
		moved := forged[3][0]
		moved.ShardID = 2
		forged[2] = append(forged[2], moved)

		eligible := FilterEligible(beacon.Seed, forged, nil)
		assert.Len(t, eligible[2], 2)

		for _, c := range eligible[2] {
			assert.NotEqual(t, [32]byte{}, c.VRFOutput)
		}
	})

	t.Run("insufficient candidates and shape errors", func(t *testing.T) {
		quota := &QuotaResult{Quotas: []int{6, 1, 1, 1}, Total: 9}
		_, err := ElectCommittee(1, beacon.Seed, cands, quota, revoked)
		require.ErrorIs(t, err, ErrInsufficientCandidates)

		_, err = ElectCommittee(1, beacon.Seed, cands, &QuotaResult{Quotas: []int{1}}, nil)
		require.ErrorIs(t, err, ErrQuotaShape)
	})
}
