package election

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"math/big"

	bn256 "github.com/ethereum/go-ethereum/crypto/bn256/cloudflare"
)

const (
	vrfInputDomain  = "xdag/election/vrf-input/v1"
	vrfOutputDomain = "xdag/election/vrf-output/v1"
)

// VRFKey is a BLS-VRF key pair: SK in Z_r and PK = g2^SK.
type VRFKey struct {
	SK *big.Int
	PK *bn256.G2
}

// GenerateVRFKey samples a VRF key pair from r (crypto/rand when r is nil).
func GenerateVRFKey(r io.Reader) (*VRFKey, error) {
	if r == nil {
		r = rand.Reader
	}

	sk, err := randomScalar(r)
	if err != nil {
		return nil, fmt.Errorf("sample vrf key: %w", err)
	}

	return &VRFKey{SK: sk, PK: new(bn256.G2).ScalarBaseMult(sk)}, nil
}

// VRFInput is the canonical VRF input alpha for (epochSeed, shardID, nodeID).
func VRFInput(epochSeed [32]byte, shardID, nodeID int64) []byte {
	msg := make([]byte, 0, len(vrfInputDomain)+32+16)
	msg = append(msg, vrfInputDomain...)
	msg = append(msg, epochSeed[:]...)
	msg = binary.BigEndian.AppendUint64(msg, uint64(shardID))

	return binary.BigEndian.AppendUint64(msg, uint64(nodeID))
}

// EvaluateVRF computes the BLS-VRF proof pi = H(alpha)^sk (64-byte marshaled G1 point) and the
// output beta = SHA-256(pi). Since BLS signatures are unique, beta is unique for (sk, alpha); it is
// unpredictable without sk and publicly verifiable via VerifyVRF. The beacon seed fixes alpha, so a
// node cannot grind its output.
func EvaluateVRF(sk *big.Int, epochSeed [32]byte, shardID, nodeID int64) ([32]byte, []byte, error) {
	var out [32]byte

	if sk == nil || sk.Sign() <= 0 {
		return out, nil, fmt.Errorf("%w: invalid vrf secret key", ErrInvalidBeaconShare)
	}

	h, err := HashToG1(VRFInput(epochSeed, shardID, nodeID))
	if err != nil {
		return out, nil, err
	}

	proof := new(bn256.G1).ScalarMult(h, sk).Marshal()

	return vrfOutput(proof), proof, nil
}

// VerifyVRF checks e(pi, g2) == e(H(alpha), pk) and beta == SHA-256(pi).
func VerifyVRF(pk *bn256.G2, epochSeed [32]byte, shardID, nodeID int64, out [32]byte, proof []byte) bool {
	if pk == nil || len(proof) != g1PointBytes {
		return false
	}

	if vrfOutput(proof) != out {
		return false
	}

	pi := new(bn256.G1)
	if _, err := pi.Unmarshal(proof); err != nil {
		return false
	}

	// Reject the identity element, which would verify against the identity public key.
	if bytes.Equal(proof, make([]byte, g1PointBytes)) {
		return false
	}

	return verifyBLS(pk, VRFInput(epochSeed, shardID, nodeID), pi)
}

func vrfOutput(proof []byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(vrfOutputDomain))
	h.Write(proof)

	var out [32]byte

	copy(out[:], h.Sum(nil))

	return out
}
