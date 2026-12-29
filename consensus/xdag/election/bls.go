package election

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"sort"

	bn256 "github.com/ethereum/go-ethereum/crypto/bn256/cloudflare"
)

const (
	beaconDomain   = "xdag/election/beacon/v1"
	beaconSeedTag  = "xdag/election/beacon-seed/v1"
	hashToG1Domain = "xdag/election/hash-to-g1/v1"
	g1PointBytes   = 64
	maxHashToG1Try = 256
)

var (
	// ErrInvalidThreshold reports an invalid (t, n) threshold configuration.
	ErrInvalidThreshold = errors.New("invalid threshold parameters")
	// ErrInsufficientShares reports that fewer than t valid, distinct signature shares were supplied.
	ErrInsufficientShares = errors.New("insufficient valid beacon signature shares")
	// ErrInvalidBeaconShare reports a signature share that fails verification.
	ErrInvalidBeaconShare = errors.New("invalid beacon signature share")
	// ErrHashToCurve reports a (practically impossible) hash-to-G1 failure.
	ErrHashToCurve = errors.New("hash to G1 failed")
)

// DefaultThreshold returns t = ceil(2n/3).
func DefaultThreshold(n int) int {
	return (2*n + 2) / 3
}

// KeyShare is the secret Shamir share x_i = P(i) of member Index (1-based) with public key g2^x_i.
type KeyShare struct {
	Index  int
	Secret *big.Int
	Public *bn256.G2
}

// ThresholdPublicKey holds the public material needed to verify shares and beacons.
type ThresholdPublicKey struct {
	N int
	T int
	// Master is g2^P(0).
	Master *bn256.G2
	// SharePublic maps a 1-based member index to g2^P(i).
	SharePublic map[int]*bn256.G2
}

// CommitteeKeys is the result of the (simulated, dealer-based) threshold key generation.
type CommitteeKeys struct {
	Public *ThresholdPublicKey
	Shares []*KeyShare
}

// SignatureShare is a partial BLS signature sigma_i = H(m)^x_i in G1.
type SignatureShare struct {
	Index int
	Sig   *bn256.G1
}

// Beacon is the unique threshold BLS signature on the beacon message and the derived epoch seed.
type Beacon struct {
	Message   []byte
	Signature *bn256.G1
	Seed      [32]byte
}

// GenerateCommitteeKeyShares deals (t, n) Shamir shares of a fresh master key using crypto/rand.
// t <= 0 selects DefaultThreshold(n).
func GenerateCommitteeKeyShares(n, t int) (*CommitteeKeys, error) {
	return GenerateCommitteeKeySharesWithReader(rand.Reader, n, t)
}

// GenerateCommitteeKeySharesWithReader is GenerateCommitteeKeyShares with an explicit randomness source,
// which allows deterministic key setups in simulations.
func GenerateCommitteeKeySharesWithReader(r io.Reader, n, t int) (*CommitteeKeys, error) {
	if t <= 0 {
		t = DefaultThreshold(n)
	}

	if n <= 0 || t > n {
		return nil, fmt.Errorf("%w: n=%d t=%d", ErrInvalidThreshold, n, t)
	}

	coeffs := make([]*big.Int, t)
	for i := range coeffs {
		k, err := randomScalar(r)
		if err != nil {
			return nil, fmt.Errorf("sample polynomial coefficient: %w", err)
		}

		coeffs[i] = k
	}

	pub := &ThresholdPublicKey{
		N:           n,
		T:           t,
		Master:      new(bn256.G2).ScalarBaseMult(coeffs[0]),
		SharePublic: make(map[int]*bn256.G2, n),
	}
	shares := make([]*KeyShare, n)

	for i := 1; i <= n; i++ {
		x := evalPoly(coeffs, big.NewInt(int64(i)))
		pk := new(bn256.G2).ScalarBaseMult(x)
		shares[i-1] = &KeyShare{Index: i, Secret: x, Public: pk}
		pub.SharePublic[i] = pk
	}

	return &CommitteeKeys{Public: pub, Shares: shares}, nil
}

// BeaconMessage builds the canonical beacon input for an epoch, chained to the previous seed.
func BeaconMessage(epoch uint64, prevSeed [32]byte) []byte {
	msg := make([]byte, 0, len(beaconDomain)+8+32)
	msg = append(msg, beaconDomain...)
	msg = binary.BigEndian.AppendUint64(msg, epoch)

	return append(msg, prevSeed[:]...)
}

// SignShare produces the partial signature of share on msg.
func SignShare(share *KeyShare, msg []byte) (*SignatureShare, error) {
	if share == nil || share.Secret == nil {
		return nil, fmt.Errorf("%w: nil key share", ErrInvalidBeaconShare)
	}

	h, err := HashToG1(msg)
	if err != nil {
		return nil, err
	}

	return &SignatureShare{Index: share.Index, Sig: new(bn256.G1).ScalarMult(h, share.Secret)}, nil
}

// VerifyShare checks e(sigma_i, g2) == e(H(m), g2^x_i).
func VerifyShare(pub *ThresholdPublicKey, msg []byte, s *SignatureShare) bool {
	if pub == nil || s == nil || s.Sig == nil {
		return false
	}

	pk, ok := pub.SharePublic[s.Index]
	if !ok {
		return false
	}

	return verifyBLS(pk, msg, s.Sig)
}

// AggregateBeacon verifies the supplied shares, discards invalid or duplicate ones, and combines
// t valid shares via Lagrange interpolation at 0 (mod bn256.Order) into the unique threshold
// signature H(m)^P(0). Because BLS signatures are unique, any t valid shares yield the same beacon.
func AggregateBeacon(pub *ThresholdPublicKey, shares []*SignatureShare, msg []byte) (*Beacon, error) {
	if pub == nil || pub.T <= 0 {
		return nil, fmt.Errorf("%w: missing public parameters", ErrInvalidThreshold)
	}

	valid := make(map[int]*SignatureShare, len(shares))
	invalid := 0

	for _, s := range shares {
		if s == nil {
			continue
		}

		if _, dup := valid[s.Index]; dup {
			continue
		}

		if !VerifyShare(pub, msg, s) {
			invalid++
			continue
		}

		valid[s.Index] = s
	}

	if len(valid) < pub.T {
		return nil, fmt.Errorf("%w: have %d valid of %d required (%d invalid discarded)",
			ErrInsufficientShares, len(valid), pub.T, invalid)
	}

	indices := make([]int, 0, len(valid))
	for idx := range valid {
		indices = append(indices, idx)
	}

	sort.Ints(indices)
	indices = indices[:pub.T]

	sig := new(bn256.G1).ScalarBaseMult(big.NewInt(0))

	for _, i := range indices {
		lambda := lagrangeAtZero(i, indices)
		sig.Add(sig, new(bn256.G1).ScalarMult(valid[i].Sig, lambda))
	}

	b := &Beacon{Message: append([]byte(nil), msg...), Signature: sig, Seed: beaconSeed(sig)}
	if !VerifyBeacon(pub.Master, b) {
		return nil, fmt.Errorf("%w: aggregated signature does not verify", ErrInvalidBeaconShare)
	}

	return b, nil
}

// VerifyBeacon checks the threshold signature against the master public key with a pairing check
// and that the seed is derived from the signature.
func VerifyBeacon(master *bn256.G2, b *Beacon) bool {
	if master == nil || b == nil || b.Signature == nil {
		return false
	}

	if beaconSeed(b.Signature) != b.Seed {
		return false
	}

	return verifyBLS(master, b.Message, b.Signature)
}

// HashToG1 maps msg to a G1 point by try-and-increment on y^2 = x^3 + 3 over F_p. BN254's G1 has
// cofactor 1, so every curve point lies in G1 and its discrete log w.r.t. the generator is unknown.
// The procedure is not constant time, which is acceptable for public inputs.
func HashToG1(msg []byte) (*bn256.G1, error) {
	three := big.NewInt(3)

	for ctr := range maxHashToG1Try {
		h1 := sha256.New()
		h1.Write([]byte(hashToG1Domain))
		h1.Write([]byte{byte(ctr), 0})
		h1.Write(msg)

		h2 := sha256.New()
		h2.Write([]byte(hashToG1Domain))
		h2.Write([]byte{byte(ctr), 1})
		h2.Write(msg)

		wide := append(h1.Sum(nil), h2.Sum(nil)...)
		x := new(big.Int).SetBytes(wide)
		x.Mod(x, bn256.P)

		rhs := new(big.Int).Exp(x, three, bn256.P)
		rhs.Add(rhs, three)
		rhs.Mod(rhs, bn256.P)

		y := new(big.Int).ModSqrt(rhs, bn256.P)
		if y == nil {
			continue
		}

		// Canonical root selection driven by the hash so the map is deterministic.
		if y.Bit(0) != uint(wide[0]&1) {
			y.Sub(bn256.P, y)
		}

		buf := make([]byte, g1PointBytes)
		x.FillBytes(buf[:32])
		y.FillBytes(buf[32:])

		p := new(bn256.G1)
		if _, err := p.Unmarshal(buf); err != nil {
			continue
		}

		return p, nil
	}

	return nil, ErrHashToCurve
}

func verifyBLS(pk *bn256.G2, msg []byte, sig *bn256.G1) bool {
	h, err := HashToG1(msg)
	if err != nil {
		return false
	}

	g2 := new(bn256.G2).ScalarBaseMult(big.NewInt(1))
	negH := new(bn256.G1).Neg(h)

	return bn256.PairingCheck([]*bn256.G1{sig, negH}, []*bn256.G2{g2, pk})
}

func beaconSeed(sig *bn256.G1) [32]byte {
	h := sha256.New()
	h.Write([]byte(beaconSeedTag))
	h.Write(sig.Marshal())

	var out [32]byte

	copy(out[:], h.Sum(nil))

	return out
}

func randomScalar(r io.Reader) (*big.Int, error) {
	for {
		k, err := rand.Int(r, bn256.Order)
		if err != nil {
			return nil, err
		}

		if k.Sign() > 0 {
			return k, nil
		}
	}
}

func evalPoly(coeffs []*big.Int, x *big.Int) *big.Int {
	acc := new(big.Int)
	for i := len(coeffs) - 1; i >= 0; i-- {
		acc.Mul(acc, x)
		acc.Add(acc, coeffs[i])
		acc.Mod(acc, bn256.Order)
	}

	return acc
}

// lagrangeAtZero returns lambda_i = prod_{j != i} j / (j - i) mod Order.
func lagrangeAtZero(i int, indices []int) *big.Int {
	num := big.NewInt(1)
	den := big.NewInt(1)
	xi := big.NewInt(int64(i))

	for _, j := range indices {
		if j == i {
			continue
		}

		xj := big.NewInt(int64(j))
		num.Mul(num, xj)
		num.Mod(num, bn256.Order)

		d := new(big.Int).Sub(xj, xi)
		den.Mul(den, d)
		den.Mod(den, bn256.Order)
	}

	den.ModInverse(den, bn256.Order)
	num.Mul(num, den)

	return num.Mod(num, bn256.Order)
}

// SeedOf returns the epoch seed H(Sigma) derived from a group signature.
func SeedOf(sig *bn256.G1) [32]byte { return beaconSeed(sig) }
