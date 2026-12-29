package dagbft

import (
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

func TestQuorumAndSupportThresholds(t *testing.T) {
	wantQ := map[int64]int{4: 3, 5: 4, 7: 5, 8: 6, 10: 7, 12: 8, 13: 9, 16: 11}

	for n := int64(4); n <= 64; n++ {
		f := faultTolerance(n)
		q := quorumOf(n)
		sup := supportThresholdOf(n)

		if w, ok := wantQ[n]; ok {
			require.Equal(t, w, q, "N=%d quorum", n)
		}

		// Two quorums must intersect in >= f+1 validators (at least 1 honest validator).
		require.GreaterOrEqual(t, 2*q-int(n), f+1, "N=%d quorum intersection", n)
		// Quorum must be reachable with f silent validators.
		require.LessOrEqual(t, q, int(n)-f, "N=%d quorum liveness", n)
		// Bullshark anchor commit intersection: Q + support > N, and support <= N - f.
		require.Greater(t, q+sup, int(n), "N=%d Bullshark anchor intersection", n)
		require.GreaterOrEqual(t, sup, f+1, "N=%d support >= f+1", n)
		require.LessOrEqual(t, sup, int(n)-f, "N=%d support liveness", n)
	}
}

func makeSignedCert(
	t *testing.T,
	keys *shardKeys,
	round uint64,
	author int64,
	parents [][32]byte,
	txs []transaction.Transaction,
	voters []int64,
) (*message.DAGBFTVertexMsg, *message.DAGBFTCertMsg) {
	t.Helper()

	sortedParents := sortUniqueDigests(parents)
	txRoot, _, err := computeTxRoot(txs)
	require.NoError(t, err)

	tsNs := int64(1_700_000_000_000_000_000) + int64(round)*1_000_000 + author
	dig := computeVertexDigest(keys.shardID, round, author, tsNs, sortedParents, txRoot)
	sig, err := keys.signVertex(author, dig)
	require.NoError(t, err)

	v := &message.DAGBFTVertexMsg{
		ShardID:     keys.shardID,
		Round:       round,
		AuthorID:    author,
		TimestampNs: tsNs,
		Parents:     sortedParents,
		TxRoot:      txRoot,
		Txs:         txs,
		Digest:      dig,
		Signature:   sig,
	}

	certVotes := make([]message.DAGBFTCertVote, 0, len(voters))
	for _, vid := range voters {
		vsig, err := keys.signVote(vid, round, author, dig)
		require.NoError(t, err)
		certVotes = append(certVotes, message.DAGBFTCertVote{VoterID: vid, Signature: vsig})
	}

	c := &message.DAGBFTCertMsg{
		ShardID:      keys.shardID,
		Round:        round,
		AuthorID:     author,
		TimestampNs:  tsNs,
		Parents:      sortedParents,
		TxRoot:       txRoot,
		VertexDigest: dig,
		AuthorSig:    sig,
		Votes:        certVotes,
	}

	return v, c
}

func TestCryptoVerifyVertexAndCert(t *testing.T) {
	keys, err := newShardKeys(0, 4)
	require.NoError(t, err)

	d := newDAGEngine(0, 4)
	gParents := d.roundCertDigests(0)

	tx := *transaction.NewTransaction(account.Address{19: 2}, account.Address{19: 4}, big.NewInt(5), new(big.Int), 1, time.Now())
	v, c := makeSignedCert(t, keys, 1, 0, gParents, []transaction.Transaction{tx}, []int64{0, 1, 2})

	hashes, err := keys.verifyVertexMsg(v, 3)
	require.NoError(t, err)
	require.Len(t, hashes, 1)
	require.NoError(t, keys.verifyCertMsg(c, 3))

	// Reject tampered signature on vertex.
	badV := *v
	badV.Signature = append([]byte(nil), v.Signature...)
	badV.Signature[0] ^= 0xff
	_, err = keys.verifyVertexMsg(&badV, 3)
	require.Error(t, err)

	// Reject tampered tx payload (TxRoot mismatch).
	badTxV := *v
	badTxV.Txs = nil
	_, err = keys.verifyVertexMsg(&badTxV, 3)
	require.Error(t, err)

	// Reject insufficient votes (< Q).
	shortC := *c
	shortC.Votes = c.Votes[:2]
	require.Error(t, keys.verifyCertMsg(&shortC, 3))

	// Reject duplicate voter.
	dupC := *c
	dupC.Votes = []message.DAGBFTCertVote{c.Votes[0], c.Votes[0], c.Votes[1]}
	require.Error(t, keys.verifyCertMsg(&dupC, 3))

	// Reject tampered vote signature.
	badVoteC := *c
	badVoteC.Votes = append([]message.DAGBFTCertVote(nil), c.Votes...)
	badVoteC.Votes[1].Signature = append([]byte(nil), c.Votes[1].Signature...)
	badVoteC.Votes[1].Signature[0] ^= 0xff
	require.Error(t, keys.verifyCertMsg(&badVoteC, 3))
}

func TestBullsharkIndirectCommitAndDeterministicOrder(t *testing.T) {
	const N = 4
	keys, err := newShardKeys(0, N)
	require.NoError(t, err)

	// Two independent validators:
	// - engA misses round-2 votes for A1 (only sees 1 vote < f+1=2), so Wave 1 is skipped initially
	//   and must be committed INDIRECTLY when Wave 2 commits at round 4!
	// - engB sees 2 round-2 votes for A1, so Wave 1 commits DIRECTLY at round 2 and Wave 2 at round 4!
	// Both MUST produce the exact same flattened linearized sequence of committed vertices.
	engA := newDAGEngine(0, N)
	engB := newDAGEngine(0, N)

	gParents := engA.roundCertDigests(0)

	// Round 1: all 4 authors produce certs (anchor A1 is author 0).
	r1Certs := make([]*message.DAGBFTCertMsg, N)
	for a := int64(0); a < N; a++ {
		tx := *transaction.NewTransaction(account.Address{19: byte(2 * (a + 1))}, account.Address{19: byte(2 * (a + 10))},
			big.NewInt(10+a), new(big.Int), uint64(100+a), time.Now())
		v, c := makeSignedCert(t, keys, 1, a, gParents, []transaction.Transaction{tx}, []int64{0, 1, 2})
		engA.storeBody(v)
		engB.storeBody(v)
		r1Certs[a] = c

		_, ancA, err := engA.insertCert(c)
		require.NoError(t, err)
		require.Empty(t, ancA)

		_, ancB, err := engB.insertCert(c)
		require.NoError(t, err)
		require.Empty(t, ancB)
	}

	// Round 2:
	// - Author 0 & Author 1 reference A1 (and 2 others -> 3 parents each).
	// - Author 2 & Author 3 do NOT reference A1 (reference authors 1, 2, 3 -> 3 parents each).
	withA1 := [][32]byte{r1Certs[0].VertexDigest, r1Certs[1].VertexDigest, r1Certs[2].VertexDigest}
	withoutA1 := [][32]byte{r1Certs[1].VertexDigest, r1Certs[2].VertexDigest, r1Certs[3].VertexDigest}

	r2Certs := make([]*message.DAGBFTCertMsg, N)
	for a := int64(0); a < N; a++ {
		parents := withoutA1
		if a <= 1 {
			parents = withA1
		}
		v, c := makeSignedCert(t, keys, 2, a, parents, nil, []int64{0, 1, 2})
		engA.storeBody(v)
		engB.storeBody(v)
		r2Certs[a] = c
	}

	var seqA, seqB [][32]byte
	collect := func(dst *[][32]byte, anchors []committedAnchor) {
		for _, anc := range anchors {
			for _, cv := range anc.vertices {
				*dst = append(*dst, cv.cert.msg.VertexDigest)
			}
		}
	}

	// engA receives round 2 certs from authors 0, 2, 3 (only 1 vote for A1 < supportThreshold=2).
	for _, a := range []int64{0, 2, 3} {
		_, anc, err := engA.insertCert(r2Certs[a])
		require.NoError(t, err)
		require.Empty(t, anc, "Wave 1 must NOT commit with only 1 vote (< f+1=2)")
	}
	require.Equal(t, uint64(0), engA.lastCommittedWave)

	// engB receives round 2 certs from authors 0, 1, 2 (2 votes for A1 >= 2 -> Wave 1 commits directly!).
	for _, a := range []int64{0, 1, 2} {
		_, anc, err := engB.insertCert(r2Certs[a])
		require.NoError(t, err)
		collect(&seqB, anc)
	}
	require.Equal(t, uint64(1), engB.lastCommittedWave)
	require.Equal(t, [][32]byte{r1Certs[0].VertexDigest}, seqB, "Wave 1 direct commit contains only A1")

	// Round 3: anchor A2 (author 1) references r2Certs[0], r2Certs[2], r2Certs[3].
	// Note that r2Certs[0] references A1, so A2 has a causal path to A1!
	r3Parents := [][32]byte{r2Certs[0].VertexDigest, r2Certs[2].VertexDigest, r2Certs[3].VertexDigest}
	r3Certs := make([]*message.DAGBFTCertMsg, N)
	for _, a := range []int64{0, 1, 2} {
		v, c := makeSignedCert(t, keys, 3, a, r3Parents, nil, []int64{0, 1, 2})
		engA.storeBody(v)
		engB.storeBody(v)
		r3Certs[a] = c

		_, ancA, err := engA.insertCert(c)
		require.NoError(t, err)
		require.Empty(t, ancA)
	}
	// Give engB r2Certs[3] so engB can insert round-3 certs too.
	_, ancB, err := engB.insertCert(r2Certs[3])
	require.NoError(t, err)
	require.Empty(t, ancB)
	for _, a := range []int64{0, 1, 2} {
		_, ancB, err := engB.insertCert(r3Certs[a])
		require.NoError(t, err)
		require.Empty(t, ancB)
	}

	// Round 4: 3 certs reference A2 (r3Certs[1]) -> Wave 2 commits!
	r4Parents := [][32]byte{r3Certs[0].VertexDigest, r3Certs[1].VertexDigest, r3Certs[2].VertexDigest}
	for _, a := range []int64{0, 1, 2} {
		v, c := makeSignedCert(t, keys, 4, a, r4Parents, nil, []int64{0, 1, 2})
		engA.storeBody(v)
		engB.storeBody(v)

		_, ancA, err := engA.insertCert(c)
		require.NoError(t, err)
		if len(ancA) > 0 {
			// engA MUST commit Wave 1 indirectly first, then Wave 2!
			require.Len(t, ancA, 2, "Wave 2 commit must indirectly commit Wave 1 first")
			require.Equal(t, uint64(1), ancA[0].wave)
			require.Equal(t, uint64(2), ancA[1].wave)
		}
		collect(&seqA, ancA)

		_, ancB, err := engB.insertCert(c)
		require.NoError(t, err)
		collect(&seqB, ancB)
	}

	require.Equal(t, uint64(2), engA.lastCommittedWave)
	require.Equal(t, uint64(2), engB.lastCommittedWave)
	require.Equal(t, seqB, seqA, "direct and indirect Bullshark commits must linearize identically")
	// Verify A1 committed first, followed by remaining round-1 certs (authors 1,2,3), round-2 certs (0,2,3), then A2 (round 3 author 1).
	wantOrder := [][32]byte{
		r1Certs[0].VertexDigest,
		r1Certs[1].VertexDigest,
		r1Certs[2].VertexDigest,
		r1Certs[3].VertexDigest,
		r2Certs[0].VertexDigest,
		r2Certs[2].VertexDigest,
		r2Certs[3].VertexDigest,
		r3Certs[1].VertexDigest,
	}
	require.Equal(t, wantOrder, seqA)
}
