package committee

import (
	"crypto/sha256"
	"errors"
	"fmt"
)

const (
	merkleLeafPrefix = 0x00
	merkleNodePrefix = 0x01
)

// ErrMerkle reports invalid Merkle tree inputs.
var ErrMerkle = errors.New("invalid merkle input")

// MerkleTree is a SHA-256 Merkle tree over ordered shard state roots {H_{S_0}^e, ..., H_{S_{k-1}}^e}.
// Leaves are domain separated and bound to their shard index; an odd node at the end of a level is
// promoted unchanged (RFC 6962 style), which avoids the duplicate-last-leaf mutation ambiguity.
type MerkleTree struct {
	levels [][][32]byte
}

// ShardInclusionProof proves that ShardRoot is the state root of shard ShardIndex in a global root.
type ShardInclusionProof struct {
	ShardIndex int
	LeafCount  int
	ShardRoot  [32]byte
	Siblings   [][32]byte
}

// BuildEpochMerkleTree builds the epoch global Merkle tree over the ordered shard roots.
func BuildEpochMerkleTree(shardRoots [][32]byte) (*MerkleTree, error) {
	if len(shardRoots) == 0 {
		return nil, fmt.Errorf("%w: no shard roots", ErrMerkle)
	}

	level := make([][32]byte, len(shardRoots))
	for i, r := range shardRoots {
		level[i] = merkleLeaf(i, r)
	}

	t := &MerkleTree{levels: [][][32]byte{level}}

	for len(level) > 1 {
		next := make([][32]byte, 0, (len(level)+1)/2)

		for i := 0; i < len(level); i += 2 {
			if i+1 == len(level) {
				next = append(next, level[i])
				continue
			}

			next = append(next, merkleNode(level[i], level[i+1]))
		}

		t.levels = append(t.levels, next)
		level = next
	}

	return t, nil
}

// ComputeGlobalMerkleRoot returns the global root B_H^e of the ordered shard roots.
func ComputeGlobalMerkleRoot(shardRoots [][32]byte) ([32]byte, error) {
	t, err := BuildEpochMerkleTree(shardRoots)
	if err != nil {
		return [32]byte{}, err
	}

	return t.Root(), nil
}

// Root returns the global Merkle root.
func (t *MerkleTree) Root() [32]byte {
	top := t.levels[len(t.levels)-1]

	return top[0]
}

// Proof returns the inclusion proof of shard index i.
func (t *MerkleTree) Proof(i int, shardRoot [32]byte) (*ShardInclusionProof, error) {
	n := len(t.levels[0])
	if i < 0 || i >= n {
		return nil, fmt.Errorf("%w: shard index %d out of range [0,%d)", ErrMerkle, i, n)
	}

	if merkleLeaf(i, shardRoot) != t.levels[0][i] {
		return nil, fmt.Errorf("%w: shard root mismatch at index %d", ErrMerkle, i)
	}

	p := &ShardInclusionProof{ShardIndex: i, LeafCount: n, ShardRoot: shardRoot}
	idx := i

	for _, level := range t.levels[:len(t.levels)-1] {
		sib := idx ^ 1
		if sib < len(level) {
			p.Siblings = append(p.Siblings, level[sib])
		}

		idx /= 2
	}

	return p, nil
}

// VerifyShardRootProof verifies that proof links its shard root to globalRoot.
func VerifyShardRootProof(globalRoot [32]byte, proof *ShardInclusionProof) bool {
	if proof == nil || proof.LeafCount <= 0 || proof.ShardIndex < 0 || proof.ShardIndex >= proof.LeafCount {
		return false
	}

	h := merkleLeaf(proof.ShardIndex, proof.ShardRoot)
	idx, width, used := proof.ShardIndex, proof.LeafCount, 0

	for width > 1 {
		sib := idx ^ 1
		if sib < width {
			if used >= len(proof.Siblings) {
				return false
			}

			if idx%2 == 0 {
				h = merkleNode(h, proof.Siblings[used])
			} else {
				h = merkleNode(proof.Siblings[used], h)
			}

			used++
		}

		idx /= 2
		width = (width + 1) / 2
	}

	return used == len(proof.Siblings) && h == globalRoot
}

// VerifyShardInclusionProof is an alias of VerifyShardRootProof.
func VerifyShardInclusionProof(globalRoot [32]byte, proof *ShardInclusionProof) bool {
	return VerifyShardRootProof(globalRoot, proof)
}

func merkleLeaf(i int, root [32]byte) [32]byte {
	h := sha256.New()
	h.Write([]byte{merkleLeafPrefix})
	writeU64(h, uint64(i))
	h.Write(root[:])

	var out [32]byte

	copy(out[:], h.Sum(nil))

	return out
}

func merkleNode(l, r [32]byte) [32]byte {
	var buf [65]byte

	buf[0] = merkleNodePrefix
	copy(buf[1:], l[:])
	copy(buf[33:], r[:])

	return sha256.Sum256(buf[:])
}
