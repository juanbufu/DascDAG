package committee

import (
	"crypto/ed25519"
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/require"
)

func testBatch(t *testing.T) (*BatchHeader, ed25519.PublicKey) {
	t.Helper()

	pub, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)

	b := &BatchHeader{SrcShard: 1, ID: 7, LedgerHeight: 42, StateRoot: sha256.Sum256([]byte("root"))}
	for i, dst := range []int64{2, 0, 3, 2, 0, 2} {
		b.Entries = append(b.Entries, CrossEntry{Hash: sha256.Sum256([]byte{byte(i)}), DstShard: dst, CreateNs: int64(100 + i)})
	}

	b.Sign(priv)

	return b, pub
}

func TestBatchDigestReferencesAndSlices(t *testing.T) {
	b, pub := testBatch(t)

	d, err := b.VerifySignature(pub)
	require.NoError(t, err)
	require.Equal(t, b.Digest(), d)

	ref := b.Ref(d)
	require.Equal(t, uint32(6), ref.Count)
	require.Equal(t, int64(100), ref.FirstNs)

	t.Run("every destination slice verifies against the reference", func(t *testing.T) {
		total := 0

		for _, dst := range []int64{0, 2, 3} {
			s := b.Slice(dst)
			require.NoError(t, s.Verify(ref))

			for _, e := range s.Entries {
				require.Equal(t, dst, e.DstShard)
			}

			total += len(s.Entries)
		}

		require.Equal(t, len(b.Entries), total)

		empty := b.Slice(5) // a shard with no entries gets an empty, still verifiable slice
		require.Empty(t, empty.Entries)
		require.NoError(t, empty.Verify(ref))
	})

	t.Run("tampered entries are rejected", func(t *testing.T) {
		s := b.Slice(2)
		s.Entries[1].Hash[0] ^= 1
		require.ErrorIs(t, s.Verify(ref), ErrBadProposal)

		s = b.Slice(2)
		s.Entries = s.Entries[:2] // a dropped authorization
		require.ErrorIs(t, s.Verify(ref), ErrBadProposal)
	})

	t.Run("entries cannot be moved to another destination", func(t *testing.T) {
		s := b.Slice(2)
		s.Dst = 0
		require.ErrorIs(t, s.Verify(ref), ErrBadProposal)

		s = b.Slice(5)
		s.Entries = []CrossEntry{{Hash: sha256.Sum256([]byte("x")), DstShard: 5}}
		require.ErrorIs(t, s.Verify(ref), ErrBadProposal)
	})

	t.Run("a slice must belong to the referenced batch", func(t *testing.T) {
		other := ref
		other.Digest[0] ^= 1
		s := b.Slice(0)
		require.ErrorIs(t, s.Verify(other), ErrBadProposal)

		other = ref
		other.ID++
		require.ErrorIs(t, s.Verify(other), ErrBadProposal)
	})

	t.Run("a changed entry changes the signed digest", func(t *testing.T) {
		c := *b
		c.Entries = append([]CrossEntry(nil), b.Entries...)
		c.Entries[3].DstShard = 3
		_, err := c.VerifySignature(pub)
		require.ErrorIs(t, err, ErrBadProposal)
	})
}

func TestRegularProposalCarriesReferencesOnly(t *testing.T) {
	b, _ := testBatch(t)
	ref := b.Ref(b.Digest())

	p := NewRegularProposal(3, 1, sha256.Sum256([]byte("prev")), []BatchRef{ref})
	require.NoError(t, p.Validate())

	q := NewRegularProposal(3, 1, p.PrevHash, []BatchRef{ref})
	require.Equal(t, p.Digest(), q.Digest())

	for _, mut := range []func(r *BatchRef){
		func(r *BatchRef) { r.Digest[5] ^= 1 },
		func(r *BatchRef) { r.Count++ },
		func(r *BatchRef) { r.FirstNs++ },
		func(r *BatchRef) { r.SrcShard++ },
	} {
		r := ref
		mut(&r)
		require.NotEqual(t, p.Digest(), NewRegularProposal(3, 1, p.PrevHash, []BatchRef{r}).Digest(),
			"the proposal digest commits to every reference field")
	}

	require.ErrorIs(t, NewRegularProposal(3, 1, p.PrevHash, nil).Validate(), ErrBadProposal)

	blk := &EpochRootBlock{Epoch: 3, Seq: 1, PrevHash: p.PrevHash, Kind: KindRegular, Refs: p.Refs, Digest: p.Digest()}
	require.Equal(t, p.Digest(), blk.Proposal().Digest(), "the decided block reconstructs the agreed proposal")
}
