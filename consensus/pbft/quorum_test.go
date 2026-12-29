package pbft

import "testing"

func TestQuorumIntersection(t *testing.T) {
	want := map[int64]int{4: 3, 5: 4, 7: 5, 8: 6, 10: 7, 12: 8, 13: 9, 16: 11}

	for n := int64(1); n <= 64; n++ {
		f := (n - 1) / 3
		q := quorumOf(n, f)

		if 2*int64(q)-n < f+1 {
			t.Fatalf("N=%d f=%d q=%d: two quorums intersect in %d <= f replicas", n, f, q, 2*int64(q)-n)
		}

		if int64(q) > n-f {
			t.Fatalf("N=%d f=%d q=%d: quorum not reachable with f faulty replicas", n, f, q)
		}

		if w, ok := want[n]; ok && q != w {
			t.Fatalf("N=%d: quorum %d, want %d", n, q, w)
		}
	}
}
