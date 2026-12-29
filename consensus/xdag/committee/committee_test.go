package committee

import (
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"fmt"
	mrand "math/rand"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/election"
)

const testEpoch = 7

var _ election.CandidateVerifier = (*CA)(nil)

type envelope struct {
	to  int
	msg *CommitteeMsg
}

type cluster struct {
	t     *testing.T
	ca    *CA
	com   *Committee
	keys  []ed25519.PrivateKey
	reps  []*Replica // nil entries are Byzantine/silent members driven by the test
	queue []envelope
	errs  map[int][]error
	drop  func(to int, m *CommitteeMsg) bool
}

func shardRoots(tag string, n int) [][32]byte {
	out := make([][32]byte, n)
	for i := range out {
		out[i] = sha256.Sum256(fmt.Appendf(nil, "%s-shard-%d", tag, i))
	}

	return out
}

func honestProposal(t *testing.T) *EpochSnapshotProposal {
	t.Helper()

	p, err := NewEpochSnapshotProposal(testEpoch, shardRoots("honest", 4), sha256.Sum256([]byte("relay")), CRLUpdate{})
	require.NoError(t, err)

	return p
}

// newCluster builds an L-member committee; members listed in byz get no Replica.
func newCluster(t *testing.T, l int, orgs []string, byz ...int) *cluster {
	t.Helper()

	rng := mrand.New(mrand.NewSource(int64(l)*31 + 1))
	ca, err := NewCA(rng)
	require.NoError(t, err)

	c := &cluster{t: t, ca: ca, errs: make(map[int][]error)}
	certs := make([]*Certificate, l)

	for i := range l {
		pub, priv, err := ed25519.GenerateKey(rng)
		require.NoError(t, err)

		org := fmt.Sprintf("org-%d", i)
		if i < len(orgs) && orgs[i] != "" {
			org = orgs[i]
		}

		certs[i], err = ca.Issue(org, int64(i%4), int64(i), pub, 0, 100)
		require.NoError(t, err)
		c.keys = append(c.keys, priv)
	}

	c.com, err = NewCommittee(testEpoch, certs)
	require.NoError(t, err)

	honest := honestProposal(t)
	isByz := make(map[int]bool)

	for _, b := range byz {
		isByz[b] = true
	}

	c.reps = make([]*Replica, l)

	for i := range l {
		if isByz[i] {
			continue
		}

		c.reps[i], err = NewReplica(ReplicaConfig{
			Committee:  c.com,
			Seat:       i,
			PrivateKey: c.keys[i],
			CA:         ca,
			ValidateProposal: func(p *EpochSnapshotProposal) error {
				if p.Digest() != honest.Digest() {
					return errors.New("shard roots differ from locally observed roots")
				}

				return nil
			},
			ProposalSource: func(uint64) (*EpochSnapshotProposal, error) { return honestProposal(t), nil },
		})
		require.NoError(t, err)
	}

	return c
}

func (c *cluster) broadcast(from int, msgs ...*CommitteeMsg) {
	for _, m := range msgs {
		for to := range c.reps {
			if to != from {
				c.queue = append(c.queue, envelope{to: to, msg: m})
			}
		}
	}
}

func (c *cluster) send(to int, m *CommitteeMsg) {
	c.queue = append(c.queue, envelope{to: to, msg: m})
}

func (c *cluster) run() {
	for steps := 0; len(c.queue) > 0; steps++ {
		require.Less(c.t, steps, 100000, "message storm")

		e := c.queue[0]
		c.queue = c.queue[1:]

		rep := c.reps[e.to]
		if rep == nil || (c.drop != nil && c.drop(e.to, e.msg)) {
			continue
		}

		out, err := rep.HandleMessage(e.msg)
		if err != nil {
			c.errs[e.to] = append(c.errs[e.to], err)
		}

		c.broadcast(e.to, out...)
	}
}

func (c *cluster) signed(seat int, m *CommitteeMsg) *CommitteeMsg {
	m.Epoch = testEpoch
	m.Sender = seat
	m.Cert = c.com.Members[seat]
	SignCommitteeMsg(m, c.keys[seat])

	return m
}

func (c *cluster) viewChangeAll() {
	for i, r := range c.reps {
		if r == nil {
			continue
		}

		out, err := r.TriggerViewChange()
		require.NoError(c.t, err)
		c.broadcast(i, out...)
	}

	c.run()
}

func (c *cluster) finalizedRoots() map[[32]byte][]int {
	out := make(map[[32]byte][]int)

	for i, r := range c.reps {
		if r == nil {
			continue
		}

		if b, ok := r.Finalized(); ok {
			out[b.GlobalMerkleRoot] = append(out[b.GlobalMerkleRoot], i)
		}
	}

	return out
}

func (c *cluster) anyErr(seat int, target error) bool {
	for _, err := range c.errs[seat] {
		if errors.Is(err, target) {
			return true
		}
	}

	return false
}

func TestMerkleSnapshot(t *testing.T) {
	for _, n := range []int{1, 2, 3, 4, 5, 7, 8, 13} {
		t.Run(fmt.Sprintf("%d shards", n), func(t *testing.T) {
			roots := shardRoots("m", n)
			tree, err := BuildEpochMerkleTree(roots)
			require.NoError(t, err)

			global, err := ComputeGlobalMerkleRoot(roots)
			require.NoError(t, err)
			assert.Equal(t, global, tree.Root())

			for i := range roots {
				p, err := tree.Proof(i, roots[i])
				require.NoError(t, err)
				assert.True(t, VerifyShardRootProof(global, p), "shard %d", i)
				assert.True(t, VerifyShardInclusionProof(global, p))

				bad := *p
				bad.ShardRoot[0] ^= 1
				assert.False(t, VerifyShardRootProof(global, &bad))

				if n > 1 {
					moved := *p
					moved.ShardIndex = (i + 1) % n
					assert.False(t, VerifyShardRootProof(global, &moved))

					truncated := *p
					truncated.Siblings = p.Siblings[:len(p.Siblings)-1]
					assert.False(t, VerifyShardRootProof(global, &truncated))
				}
			}

			_, err = tree.Proof(0, sha256.Sum256([]byte("x")))
			require.ErrorIs(t, err, ErrMerkle)
		})
	}

	t.Run("order matters and empty rejected", func(t *testing.T) {
		roots := shardRoots("m", 3)
		a, err := ComputeGlobalMerkleRoot(roots)
		require.NoError(t, err)

		b, err := ComputeGlobalMerkleRoot([][32]byte{roots[1], roots[0], roots[2]})
		require.NoError(t, err)
		assert.NotEqual(t, a, b)

		_, err = BuildEpochMerkleTree(nil)
		require.ErrorIs(t, err, ErrMerkle)
	})
}

func TestCA(t *testing.T) {
	ca, err := NewCA(mrand.New(mrand.NewSource(1)))
	require.NoError(t, err)

	pub, _, err := ed25519.GenerateKey(mrand.New(mrand.NewSource(2)))
	require.NoError(t, err)

	cert, err := ca.Issue("org-a", 1, 3, pub, 2, 5)
	require.NoError(t, err)

	t.Run("validity window", func(t *testing.T) {
		require.NoError(t, ca.VerifyCert(cert, 2))
		require.NoError(t, ca.VerifyCert(cert, 5))
		require.ErrorIs(t, ca.VerifyCert(cert, 1), ErrCertNotYetValid)
		require.ErrorIs(t, ca.VerifyCert(cert, 6), ErrCertExpired)
	})

	t.Run("forged certificate", func(t *testing.T) {
		forged := *cert
		forged.ShardID = 2
		require.ErrorIs(t, ca.VerifyCert(&forged, 3), ErrCertInvalid)
		require.ErrorIs(t, ca.VerifyCert(nil, 3), ErrCertInvalid)

		other, err := NewCA(nil)
		require.NoError(t, err)
		require.ErrorIs(t, other.VerifyCert(cert, 3), ErrCertInvalid)
	})

	t.Run("crl", func(t *testing.T) {
		c2, err := ca.Issue("org-b", 2, 0, pub, 0, 9)
		require.NoError(t, err)
		c3, err := ca.Issue("org-c", 3, 0, pub, 0, 9)
		require.NoError(t, err)

		ca.RevokeOrg("org-a")
		ca.RevokeNode(2, 0)
		ca.RevokeSerial(c3.Serial)
		require.ErrorIs(t, ca.VerifyCert(cert, 3), ErrCertRevoked)
		require.ErrorIs(t, ca.VerifyCert(c2, 3), ErrCertRevoked)
		require.ErrorIs(t, ca.VerifyCert(c3, 3), ErrCertRevoked)
		assert.True(t, ca.IsRevoked("org-a", 9, 9))
		assert.True(t, ca.IsRevoked("org-z", 2, 0))
		assert.False(t, ca.IsRevoked("org-z", 2, 1))

		crl := ca.CRL()
		assert.Equal(t, []string{"org-a"}, crl.RevokedOrgs)
		assert.Equal(t, []NodeRef{{ShardID: 2, NodeID: 0}}, crl.RevokedNodes)
	})
}

func TestCommitteePBFTHonest(t *testing.T) {
	c := newCluster(t, 4, nil)
	assert.Equal(t, 1, c.com.F())
	assert.Equal(t, 3, c.com.Quorum())

	p := honestProposal(t)
	out, err := c.reps[0].Propose(p)
	require.NoError(t, err)
	c.broadcast(0, out...)
	c.run()

	for i, r := range c.reps {
		b, ok := r.Finalized()
		require.True(t, ok, "replica %d", i)
		assert.Equal(t, p.GlobalMerkleRoot, b.GlobalMerkleRoot)
		assert.Equal(t, uint64(0), b.View)
		require.NoError(t, VerifyEpochRootBlock(b, c.com, c.ca))
		assert.Empty(t, c.errs[i])

		tree, err := BuildEpochMerkleTree(b.ShardRoots)
		require.NoError(t, err)

		proof, err := tree.Proof(2, b.ShardRoots[2])
		require.NoError(t, err)
		assert.True(t, VerifyShardInclusionProof(b.GlobalMerkleRoot, proof))
	}

	t.Run("tampered root block rejected", func(t *testing.T) {
		b, _ := c.reps[1].Finalized()
		forged := *b
		forged.GlobalMerkleRoot[0] ^= 1
		require.ErrorIs(t, VerifyEpochRootBlock(&forged, c.com, c.ca), ErrInvalidRootBlock)

		few := *b
		few.Signatures = b.Signatures[:2]
		require.ErrorIs(t, VerifyEpochRootBlock(&few, c.com, c.ca), ErrInvalidRootBlock)
	})

	t.Run("wrong epoch, forged signature and non-member rejected", func(t *testing.T) {
		r := c.reps[3]
		m := c.signed(1, &CommitteeMsg{Type: MsgPrepare, Digest: p.Digest()})
		m.Epoch = testEpoch + 1
		_, err := newCluster(t, 4, nil).reps[3].HandleMessage(m)
		require.ErrorIs(t, err, ErrWrongEpoch)

		fresh := newCluster(t, 4, nil)
		r = fresh.reps[3]
		m = fresh.signed(1, &CommitteeMsg{Type: MsgPrepare, Digest: p.Digest()})
		m.Signature[0] ^= 1
		_, err = r.HandleMessage(m)
		require.ErrorIs(t, err, ErrBadSignature)

		m = fresh.signed(1, &CommitteeMsg{Type: MsgPrepare, Digest: p.Digest()})
		m.Cert = fresh.com.Members[2]
		_, err = r.HandleMessage(m)
		require.ErrorIs(t, err, ErrNotMember)
	})
}

func TestCommitteePBFTQuorum(t *testing.T) {
	for _, tc := range []struct{ seats, quorum int }{{6, 4}, {8, 6}} {
		t.Run(fmt.Sprintf("%d seats", tc.seats), func(t *testing.T) {
			c := newCluster(t, tc.seats, nil)
			require.Equal(t, tc.quorum, c.com.Quorum())
			require.Greater(t, 2*c.com.Quorum()-c.com.Size(), c.com.F())
			require.LessOrEqual(t, c.com.Quorum(), c.com.Size()-c.com.F())

			out, err := c.reps[0].Propose(honestProposal(t))
			require.NoError(t, err)
			c.broadcast(0, out...)
			c.run()

			for seat, replica := range c.reps {
				block, ok := replica.Finalized()
				require.True(t, ok, "seat %d", seat)
				require.Len(t, block.Signatures, tc.quorum)
				require.NoError(t, VerifyEpochRootBlock(block, c.com, c.ca))
				assert.Empty(t, c.errs[seat])
			}
		})
	}
}

func TestCommitteePBFTRevokedLeader(t *testing.T) {
	c := newCluster(t, 4, []string{"evil-org"})
	p := honestProposal(t)

	// The primary's organization is revoked before it proposes.
	out, err := c.reps[0].Propose(p)
	require.NoError(t, err)
	c.ca.RevokeOrg("evil-org")
	c.broadcast(0, out...)
	c.run()

	for i := 1; i < 4; i++ {
		_, ok := c.reps[i].Finalized()
		assert.False(t, ok, "replica %d must not finalize a revoked primary's proposal", i)
		assert.True(t, c.anyErr(i, ErrCertRevoked), "replica %d rejected PrePrepare/Prepare via CRL", i)
	}

	t.Run("revoked prepare and commit rejected", func(t *testing.T) {
		for _, typ := range []MsgType{MsgPrePrepare, MsgPrepare, MsgCommit, MsgViewChange} {
			m := c.signed(0, &CommitteeMsg{Type: typ, Digest: p.Digest(), Proposal: p})
			_, err := c.reps[2].HandleMessage(m)
			require.ErrorIs(t, err, ErrCertRevoked, "%s", typ)
		}
	})

	t.Run("view change rotates primary and finalizes without revoked member", func(t *testing.T) {
		c.viewChangeAll()

		roots := c.finalizedRoots()
		require.Len(t, roots, 1)
		// Seat 0 (revoked) may still observe the outcome, but its votes are never counted.
		assert.Subset(t, roots[p.GlobalMerkleRoot], []int{1, 2, 3})

		for i := 1; i < 4; i++ {
			b, _ := c.reps[i].Finalized()
			assert.Equal(t, uint64(1), b.View)
			assert.Equal(t, 1, c.com.Primary(b.View))
			require.NoError(t, VerifyEpochRootBlock(b, c.com, c.ca))

			for _, s := range b.Signatures {
				assert.NotEqual(t, 0, s.Seat, "revoked member signature must not be counted")
			}
		}
	})
}

func TestCommitteePBFTSilentPrimary(t *testing.T) {
	c := newCluster(t, 4, nil, 0) // seat 0 (primary of view 0) is silent
	c.viewChangeAll()

	roots := c.finalizedRoots()
	require.Len(t, roots, 1)

	p := honestProposal(t)
	assert.ElementsMatch(t, []int{1, 2, 3}, roots[p.GlobalMerkleRoot])

	for i := 1; i < 4; i++ {
		assert.Equal(t, uint64(1), c.reps[i].View())
		assert.False(t, c.reps[i].InViewChange())
	}

	t.Run("second silent primary triggers another rotation", func(t *testing.T) {
		c := newCluster(t, 7, nil, 0, 1) // f = 2: primaries of views 0 and 1 are silent
		c.viewChangeAll()                // -> view 1, primary 1 silent
		assert.Empty(t, c.finalizedRoots())

		c.viewChangeAll() // -> view 2, primary 2 honest
		roots := c.finalizedRoots()
		require.Len(t, roots, 1)
		assert.ElementsMatch(t, []int{2, 3, 4, 5, 6}, roots[p.GlobalMerkleRoot])
	})

	t.Run("partial timeouts: f+1 view changes pull the rest along", func(t *testing.T) {
		c := newCluster(t, 4, nil, 0)

		for _, i := range []int{1, 2} {
			out, err := c.reps[i].TriggerViewChange()
			require.NoError(t, err)
			c.broadcast(i, out...)
		}

		c.run()

		roots := c.finalizedRoots()
		require.Len(t, roots, 1)
		assert.ElementsMatch(t, []int{1, 2, 3}, roots[p.GlobalMerkleRoot])
	})
}

func TestCommitteePBFTPreparedCarriesOver(t *testing.T) {
	// The primary's proposal prepares everywhere but commits are lost; the new primary must
	// re-propose the prepared digest, so the finalized root equals the original proposal.
	c := newCluster(t, 4, nil)
	p := honestProposal(t)
	c.drop = func(_ int, m *CommitteeMsg) bool { return m.Type == MsgCommit && m.View == 0 }

	out, err := c.reps[0].Propose(p)
	require.NoError(t, err)
	c.broadcast(0, out...)
	c.run()
	assert.Empty(t, c.finalizedRoots())

	c.drop = nil
	c.viewChangeAll()

	roots := c.finalizedRoots()
	require.Len(t, roots, 1)
	assert.Len(t, roots[p.GlobalMerkleRoot], 4)

	t.Run("new view ignoring a prepared certificate is rejected", func(t *testing.T) {
		c := newCluster(t, 4, nil, 1) // seat 1 (next primary) is Byzantine
		c.drop = func(_ int, m *CommitteeMsg) bool { return m.Type == MsgCommit && m.View == 0 }

		out, err := c.reps[0].Propose(p)
		require.NoError(t, err)
		c.broadcast(0, out...)
		c.run()

		var vcs []*CommitteeMsg

		for _, i := range []int{0, 2, 3} {
			out, err := c.reps[i].TriggerViewChange()
			require.NoError(t, err)
			vcs = append(vcs, out[0])
		}

		other, err := NewEpochSnapshotProposal(testEpoch, shardRoots("other", 4), [32]byte{}, CRLUpdate{})
		require.NoError(t, err)

		nv := c.signed(1, &CommitteeMsg{Type: MsgNewView, View: 1, Digest: other.Digest(), Proposal: other, ViewChanges: vcs})
		_, err = c.reps[2].HandleMessage(nv)
		require.ErrorIs(t, err, ErrInvalidNewView)

		nv = c.signed(1, &CommitteeMsg{Type: MsgNewView, View: 1, Digest: p.Digest(), Proposal: p, ViewChanges: vcs[:2]})
		_, err = c.reps[2].HandleMessage(nv)
		require.ErrorIs(t, err, ErrInvalidNewView, "needs a quorum of view changes")
	})
}

func TestNewViewRetryAfterTransientProposalRejection(t *testing.T) {
	t.Run("flag enabled preserves view change state for replay and keeps safety", func(t *testing.T) {
		c := newCluster(t, 4, nil, 0) // seat 0 silent; seat 1 becomes primary of view 1
		honest := honestProposal(t)
		rejectSeat2 := true

		c.reps[2].cfg.ValidateNewViewBeforeAdvance = true
		c.reps[2].cfg.ValidateProposal = func(p *EpochSnapshotProposal) error {
			if p.Digest() != honest.Digest() {
				return errors.New("unexpected proposal")
			}
			if rejectSeat2 {
				return errors.New("referenced batch not held yet")
			}
			return nil
		}

		// Collect quorum of ViewChange(view=1) from seats 1, 2, 3.
		var vcs []*CommitteeMsg
		for _, seat := range []int{1, 2, 3} {
			out, err := c.reps[seat].TriggerViewChange()
			require.NoError(t, err)
			vcs = append(vcs, out[0])
		}

		// Seat 1 builds NewView(view=1) once it receives quorum VCs.
		var nv *CommitteeMsg
		for _, vc := range vcs {
			if vc.Sender == 1 {
				continue
			}
			out, err := c.reps[1].HandleMessage(vc)
			require.NoError(t, err)
			for _, m := range out {
				if m.Type == MsgNewView {
					nv = m
				}
			}
		}
		require.NotNil(t, nv)

		// First delivery to seat 2 rejects transiently: must stay inViewChange at view 1.
		out, err := c.reps[2].HandleMessage(nv)
		require.ErrorIs(t, err, ErrProposalRejected)
		require.Empty(t, out)
		require.Equal(t, uint64(1), c.reps[2].View())
		require.True(t, c.reps[2].InViewChange())

		// Malformed proposal in NewView must also be rejected without clearing inViewChange.
		badProp := *honest
		badProp.GlobalMerkleRoot[0] ^= 1
		badNV := c.signed(1, &CommitteeMsg{
			Type: MsgNewView, View: 1, Digest: badProp.Digest(), Proposal: &badProp, ViewChanges: vcs,
		})
		_, err = c.reps[2].HandleMessage(badNV)
		require.ErrorIs(t, err, ErrBadProposal)
		require.True(t, c.reps[2].InViewChange())

		// Once missing batch arrives, replaying the exact same NewView succeeds and emits Prepare.
		rejectSeat2 = false
		out, err = c.reps[2].HandleMessage(nv)
		require.NoError(t, err)
		require.Equal(t, uint64(1), c.reps[2].View())
		require.False(t, c.reps[2].InViewChange())
		require.NotEmpty(t, out)
		require.Equal(t, MsgPrepare, out[0].Type)
	})

	t.Run("flag enabled preserves earlier view when lagging member rejects NewView", func(t *testing.T) {
		c := newCluster(t, 4, nil, 0)
		honest := honestProposal(t)
		rejectSeat3 := true
		c.reps[3].cfg.ValidateNewViewBeforeAdvance = true
		c.reps[3].cfg.ValidateProposal = func(p *EpochSnapshotProposal) error {
			if p.Digest() != honest.Digest() {
				return errors.New("unexpected proposal")
			}
			if rejectSeat3 {
				return errors.New("missing batch")
			}
			return nil
		}

		// Seats 1, 2, 3 trigger VC -> construct valid quorum NewView(v=1), but keep a fresh lagging replica at view 0.
		lagging, err := NewReplica(ReplicaConfig{
			Committee:                    c.com,
			Seat:                         3,
			PrivateKey:                   c.keys[3],
			CA:                           c.ca,
			ValidateNewViewBeforeAdvance: true,
			ValidateProposal:             c.reps[3].cfg.ValidateProposal,
		})
		require.NoError(t, err)

		var vcs []*CommitteeMsg
		for _, seat := range []int{1, 2, 3} {
			out, err := c.reps[seat].TriggerViewChange()
			require.NoError(t, err)
			vcs = append(vcs, out[0])
		}
		nv := c.signed(1, &CommitteeMsg{
			Type: MsgNewView, View: 1, Digest: honest.Digest(), Proposal: honest, ViewChanges: vcs,
		})

		_, err = lagging.HandleMessage(nv)
		require.ErrorIs(t, err, ErrProposalRejected)
		require.Equal(t, uint64(0), lagging.View())
		require.False(t, lagging.InViewChange())

		rejectSeat3 = false
		out, err := lagging.HandleMessage(nv)
		require.NoError(t, err)
		require.Equal(t, uint64(1), lagging.View())
		require.False(t, lagging.InViewChange())
		require.NotEmpty(t, out)
		require.Equal(t, MsgPrepare, out[0].Type)
	})

	t.Run("flag disabled keeps legacy behavior", func(t *testing.T) {
		c := newCluster(t, 4, nil, 0)
		honest := honestProposal(t)
		rejectSeat2 := true
		c.reps[2].cfg.ValidateProposal = func(*EpochSnapshotProposal) error {
			if rejectSeat2 {
				return errors.New("missing batch")
			}
			return nil
		}

		var vcs []*CommitteeMsg
		for _, seat := range []int{1, 2, 3} {
			out, err := c.reps[seat].TriggerViewChange()
			require.NoError(t, err)
			vcs = append(vcs, out[0])
		}
		nv := c.signed(1, &CommitteeMsg{
			Type: MsgNewView, View: 1, Digest: honest.Digest(), Proposal: honest, ViewChanges: vcs,
		})

		_, err := c.reps[2].HandleMessage(nv)
		require.ErrorIs(t, err, ErrProposalRejected)
		require.False(t, c.reps[2].InViewChange(), "legacy clears inViewChange before validation")

		rejectSeat2 = false
		_, err = c.reps[2].HandleMessage(nv)
		require.ErrorIs(t, err, ErrStaleView, "legacy replay hits ErrStaleView")
	})
}

func TestCommitteePBFTByzantineSafety(t *testing.T) {
	honest := honestProposal(t)
	forged, err := NewEpochSnapshotProposal(testEpoch, shardRoots("forged", 4), [32]byte{}, CRLUpdate{})
	require.NoError(t, err)

	t.Run("forged global root with mismatching shard roots rejected", func(t *testing.T) {
		c := newCluster(t, 4, nil, 0)
		bad := *honest
		bad.GlobalMerkleRoot = sha256.Sum256([]byte("forged B_H"))
		m := c.signed(0, &CommitteeMsg{Type: MsgPrePrepare, Digest: bad.Digest(), Proposal: &bad})
		_, err := c.reps[1].HandleMessage(m)
		require.ErrorIs(t, err, ErrBadProposal)
	})

	t.Run("f byzantine members cannot finalize a forged snapshot", func(t *testing.T) {
		c := newCluster(t, 7, nil, 0, 3) // f = 2: Byzantine primary 0 and member 3
		pp := c.signed(0, &CommitteeMsg{Type: MsgPrePrepare, Digest: forged.Digest(), Proposal: forged})
		c.broadcast(0, pp)

		for _, b := range []int{0, 3} {
			c.broadcast(b, c.signed(b, &CommitteeMsg{Type: MsgPrepare, Digest: forged.Digest()}))
			c.broadcast(b, c.signed(b, &CommitteeMsg{Type: MsgCommit, Digest: forged.Digest()}))
		}

		c.run()
		assert.Empty(t, c.finalizedRoots())

		for _, i := range []int{1, 2, 4, 5, 6} {
			assert.True(t, c.anyErr(i, ErrProposalRejected), "replica %d", i)
		}

		c.viewChangeAll()

		roots := c.finalizedRoots()
		require.Len(t, roots, 1)
		assert.ElementsMatch(t, []int{1, 2, 4, 5, 6}, roots[honest.GlobalMerkleRoot])
		assert.NotContains(t, roots, forged.GlobalMerkleRoot)
	})

	t.Run("equivocating primary cannot finalize two roots", func(t *testing.T) {
		// Honest replicas accept any well-formed proposal here, so both values are candidates.
		for _, split := range [][]int{{1, 2}, {1}, {2, 3}} {
			c := newCluster(t, 4, nil, 0)
			for _, r := range c.reps[1:] {
				r.cfg.ValidateProposal = nil
			}

			inA := make(map[int]bool)
			for _, i := range split {
				inA[i] = true
			}

			ppA := c.signed(0, &CommitteeMsg{Type: MsgPrePrepare, Digest: honest.Digest(), Proposal: honest})
			ppB := c.signed(0, &CommitteeMsg{Type: MsgPrePrepare, Digest: forged.Digest(), Proposal: forged})
			prepA := c.signed(0, &CommitteeMsg{Type: MsgPrepare, Digest: honest.Digest()})
			prepB := c.signed(0, &CommitteeMsg{Type: MsgPrepare, Digest: forged.Digest()})
			comA := c.signed(0, &CommitteeMsg{Type: MsgCommit, Digest: honest.Digest()})
			comB := c.signed(0, &CommitteeMsg{Type: MsgCommit, Digest: forged.Digest()})

			for i := 1; i < 4; i++ {
				if inA[i] {
					c.send(i, ppA)
					c.send(i, prepA)
					c.send(i, comA)
				} else {
					c.send(i, ppB)
					c.send(i, prepB)
					c.send(i, comB)
				}
			}

			// The equivocator also tries to push the other value's votes everywhere.
			for i := 1; i < 4; i++ {
				c.send(i, prepA)
				c.send(i, prepB)
			}

			c.run()

			assert.LessOrEqual(t, len(c.finalizedRoots()), 1, "split %v", split)

			c.viewChangeAll()

			roots := c.finalizedRoots()
			require.Len(t, roots, 1, "split %v: exactly one root after recovery", split)

			for _, seats := range roots {
				assert.ElementsMatch(t, []int{1, 2, 3}, seats)
			}
		}
	})

	t.Run("byzantine member double vote counted once", func(t *testing.T) {
		c := newCluster(t, 4, nil, 3)
		out, err := c.reps[0].Propose(honest)
		require.NoError(t, err)

		_, err = c.reps[1].HandleMessage(out[0])
		require.NoError(t, err)

		_, err = c.reps[1].HandleMessage(c.signed(3, &CommitteeMsg{Type: MsgPrepare, Digest: forged.Digest()}))
		require.NoError(t, err)

		_, err = c.reps[1].HandleMessage(c.signed(3, &CommitteeMsg{Type: MsgPrepare, Digest: honest.Digest()}))
		require.ErrorIs(t, err, ErrEquivocation)
	})

	t.Run("non-primary preprepare rejected", func(t *testing.T) {
		c := newCluster(t, 4, nil, 2)
		m := c.signed(2, &CommitteeMsg{Type: MsgPrePrepare, Digest: honest.Digest(), Proposal: honest})
		_, err := c.reps[1].HandleMessage(m)
		require.ErrorIs(t, err, ErrNotPrimary)
	})
}

func TestCommitteeCRLUpdateOnFinalize(t *testing.T) {
	c := newCluster(t, 4, nil)
	p, err := NewEpochSnapshotProposal(testEpoch, shardRoots("honest", 4), sha256.Sum256([]byte("relay")),
		CRLUpdate{RevokedOrgs: []string{"org-bad"}, RevokedNodes: []NodeRef{{ShardID: 3, NodeID: 9}}})
	require.NoError(t, err)

	for _, r := range c.reps {
		r.cfg.ValidateProposal = nil
		r.cfg.ApplyCRLOnFinalize = true
	}

	out, err := c.reps[0].Propose(p)
	require.NoError(t, err)
	c.broadcast(0, out...)
	c.run()

	require.Len(t, c.finalizedRoots(), 1)
	assert.True(t, c.ca.IsRevoked("org-bad", 0, 0))
	assert.True(t, c.ca.IsRevoked("org-x", 3, 9))
}

func TestCommitteeConfigErrors(t *testing.T) {
	_, err := NewCommittee(1, nil)
	require.ErrorIs(t, err, ErrInvalidCommittee)

	c := newCluster(t, 4, nil)
	_, err = NewReplica(ReplicaConfig{Committee: c.com, Seat: 1, PrivateKey: c.keys[2], CA: c.ca})
	require.ErrorIs(t, err, ErrInvalidCommittee)

	_, err = c.reps[1].Propose(honestProposal(t))
	require.ErrorIs(t, err, ErrNotPrimary)
}

func TestCommitteeDecisionCatchUp(t *testing.T) {
	c := newCluster(t, 4, nil)
	out, err := c.reps[0].Propose(honestProposal(t))
	require.NoError(t, err)

	// Seat 3 is partitioned during the normal case.
	c.drop = func(to int, _ *CommitteeMsg) bool { return to == 3 }
	c.broadcast(0, out...)
	c.run()

	_, ok := c.reps[3].Finalized()
	require.False(t, ok)

	b, ok := c.reps[1].Finalized()
	require.True(t, ok)

	t.Run("forged decision rejected", func(t *testing.T) {
		forged := *b
		forged.Signatures = b.Signatures[:1]
		d := c.signed(1, &CommitteeMsg{Type: MsgDecision, View: b.View, Digest: b.Digest, Block: &forged})
		_, err := c.reps[3].HandleMessage(d)
		require.ErrorIs(t, err, ErrInvalidRootBlock)

		_, ok := c.reps[3].Finalized()
		assert.False(t, ok)
	})

	t.Run("view change from lagging member is answered with decision", func(t *testing.T) {
		c.drop = nil
		vc, err := c.reps[3].TriggerViewChange()
		require.NoError(t, err)
		c.broadcast(3, vc...)
		c.run()

		got, ok := c.reps[3].Finalized()
		require.True(t, ok)
		assert.Equal(t, b.GlobalMerkleRoot, got.GlobalMerkleRoot)
		assert.Len(t, c.finalizedRoots(), 1)
	})
}

func TestCommitteeNewViewMissingBatchRetryAndSafety(t *testing.T) {
	t.Run("missing batch rejects transiently without advancing view and succeeds on replay", func(t *testing.T) {
		c := newCluster(t, 4, nil)
		prop := honestProposal(t)

		missingBatch := true
		c.reps[2].cfg.ValidateNewViewBeforeAdvance = true
		c.reps[2].cfg.ValidateProposal = func(p *EpochSnapshotProposal) error {
			if missingBatch {
				return errors.New("referenced batch not held yet")
			}
			if p.Digest() != prop.Digest() {
				return errors.New("unexpected digest")
			}
			return nil
		}

		// All replicas enter view 1 via TriggerViewChange; feed quorum VCs to primary (seat 1).
		var nv *CommitteeMsg
		for _, r := range c.reps {
			out, err := r.TriggerViewChange()
			require.NoError(t, err)
			if r.Seat() == 1 || nv != nil {
				continue
			}
			for _, m := range out {
				resp, err := c.reps[1].HandleMessage(m)
				require.NoError(t, err)
				for _, rm := range resp {
					if rm.Type == MsgNewView {
						nv = rm
					}
				}
			}
		}
		require.NotNil(t, nv, "primary seat 1 must produce NewView after quorum ViewChanges")

		// First attempt on seat 2 fails transiently because the batch is missing; replica stays in view change.
		_, err := c.reps[2].HandleMessage(nv)
		require.ErrorIs(t, err, ErrProposalRejected)
		require.True(t, c.reps[2].InViewChange(), "must remain in view change for safe replay")
		require.Equal(t, uint64(1), c.reps[2].View())

		// Batch arrives: replaying the identical NewView succeeds, clears inViewChange, and emits Prepare.
		missingBatch = false
		out, err := c.reps[2].HandleMessage(nv)
		require.NoError(t, err)
		require.False(t, c.reps[2].InViewChange())
		require.Equal(t, uint64(1), c.reps[2].View())
		require.NotEmpty(t, out)
		require.Equal(t, MsgPrepare, out[0].Type)
	})

	t.Run("safety preserved: bad VC signature, sub-quorum VCs, and wrong highest PreparedView all rejected", func(t *testing.T) {
		c := newCluster(t, 4, nil)
		for _, r := range c.reps {
			r.cfg.ValidateNewViewBeforeAdvance = true
			r.cfg.ValidateProposal = nil
		}

		propA := honestProposal(t)
		propB, err := NewEpochSnapshotProposal(testEpoch, shardRoots("other", 4), sha256.Sum256([]byte("other")), CRLUpdate{})
		require.NoError(t, err)

		// Build a valid PreparedProof for propA in view 0 (seats 0, 1, 2).
		prepProof := []*CommitteeMsg{
			c.signed(0, &CommitteeMsg{Type: MsgPrepare, View: 0, Digest: propA.Digest()}),
			c.signed(1, &CommitteeMsg{Type: MsgPrepare, View: 0, Digest: propA.Digest()}),
			c.signed(2, &CommitteeMsg{Type: MsgPrepare, View: 0, Digest: propA.Digest()}),
		}

		// Seat 0 carries prepared(view=0, propA); seats 1 and 2 are unprepared.
		vc0 := c.signed(0, &CommitteeMsg{
			Type: MsgViewChange, View: 1, HasPrepared: true, PreparedView: 0,
			Digest: propA.Digest(), Proposal: propA, PreparedProof: prepProof,
		})
		vc1 := c.signed(1, &CommitteeMsg{Type: MsgViewChange, View: 1})
		vc2 := c.signed(2, &CommitteeMsg{Type: MsgViewChange, View: 1})

		// 1. Sub-quorum (< 3) ViewChanges rejected.
		nvSubQuorum := c.signed(1, &CommitteeMsg{
			Type: MsgNewView, View: 1, Digest: propA.Digest(), Proposal: propA,
			ViewChanges: []*CommitteeMsg{vc0, vc1},
		})
		_, err = c.reps[3].HandleMessage(nvSubQuorum)
		require.ErrorIs(t, err, ErrInvalidNewView)

		// 2. Forged signature inside one ViewChange drops valid count below quorum -> rejected.
		badVC2 := *vc2
		badVC2.Signature = append([]byte(nil), vc2.Signature...)
		badVC2.Signature[0] ^= 0xff
		nvBadSig := c.signed(1, &CommitteeMsg{
			Type: MsgNewView, View: 1, Digest: propA.Digest(), Proposal: propA,
			ViewChanges: []*CommitteeMsg{vc0, vc1, &badVC2},
		})
		_, err = c.reps[3].HandleMessage(nvBadSig)
		require.ErrorIs(t, err, ErrInvalidNewView)

		// 3. Proposing propB instead of highest prepared propA -> rejected!
		nvWrongProp := c.signed(1, &CommitteeMsg{
			Type: MsgNewView, View: 1, Digest: propB.Digest(), Proposal: propB,
			ViewChanges: []*CommitteeMsg{vc0, vc1, vc2},
		})
		_, err = c.reps[3].HandleMessage(nvWrongProp)
		require.ErrorIs(t, err, ErrInvalidNewView)
		require.Equal(t, uint64(0), c.reps[3].View(), "rejected NewView must not advance view")

		// 4. Honest NewView carrying highest prepared propA succeeds.
		nvGood := c.signed(1, &CommitteeMsg{
			Type: MsgNewView, View: 1, Digest: propA.Digest(), Proposal: propA,
			ViewChanges: []*CommitteeMsg{vc0, vc1, vc2},
		})
		out, err := c.reps[3].HandleMessage(nvGood)
		require.NoError(t, err)
		require.Equal(t, uint64(1), c.reps[3].View())
		require.NotEmpty(t, out)
		require.Equal(t, MsgPrepare, out[0].Type)
		require.Equal(t, propA.Digest(), out[0].Digest)
	})
}
