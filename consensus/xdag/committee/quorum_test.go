package committee

import "testing"

// TestCommitteeQuorumIntersection: for every committee size (S = 6 shards with one seat each gives
// L = 6), two quorums share at least f+1 seats and a quorum is reachable with f faulty members.
func TestCommitteeQuorumIntersection(t *testing.T) {
	for l := 1; l <= 64; l++ {
		c := &Committee{Members: make([]*Certificate, l)}
		q, f := c.Quorum(), c.F()

		if 2*q-l < f+1 {
			t.Fatalf("L=%d f=%d q=%d: quorums intersect in %d <= f seats", l, f, q, 2*q-l)
		}

		if q > l-f {
			t.Fatalf("L=%d f=%d q=%d: quorum unreachable with f faulty seats", l, f, q)
		}
	}

	if c := (&Committee{Members: make([]*Certificate, 6)}); c.Quorum() != 4 || c.F() != 1 {
		t.Fatalf("6x4 committee: quorum %d f %d, want 4 and 1", c.Quorum(), c.F())
	}
}
