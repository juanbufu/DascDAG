// Package hybrid implements the shard-layer block sealing policy: a lightweight SHA-256
// proof-of-work rate limiter for regular shards and an automatic proof-of-authority fallback
// for micro-shards with fewer than CMin active nodes, where PoW would offer no meaningful
// Sybil resistance and only waste CPU.
package hybrid

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
)

// Mode is the sealing mode of a shard.
type Mode string

const (
	// ModePoW is lightweight SHA-256 proof-of-work.
	ModePoW Mode = "lightweight_pow"
	// ModePoA is round-robin proof-of-authority with Ed25519 signatures.
	ModePoA Mode = "poa"
)

const (
	// DefaultCMin is the minimum shard size that uses PoW.
	DefaultCMin = 4
	// MaxDifficultyBits caps the effective difficulty to keep emulation tractable.
	MaxDifficultyBits uint = 32
	// ctxCheckInterval is how many hash attempts Mine performs between context checks.
	ctxCheckInterval = 1024
)

// Sentinel errors.
var (
	ErrInvalidPoW       = errors.New("hybrid: proof-of-work does not meet target")
	ErrInvalidSignature = errors.New("hybrid: invalid PoA signature")
	ErrNotSlotLeader    = errors.New("hybrid: miner is not the PoA slot leader")
	ErrModeMismatch     = errors.New("hybrid: seal mode does not match shard mode")
	ErrInvalidParams    = errors.New("hybrid: invalid parameters")
)

// ModeForShard returns ModePoA when activeNodes < cMin and ModePoW otherwise. A
// non-positive cMin means DefaultCMin.
func ModeForShard(activeNodes, cMin int) Mode {
	if cMin <= 0 {
		cMin = DefaultCMin
	}

	if activeNodes < cMin {
		return ModePoA
	}

	return ModePoW
}

// DifficultyForShard returns the PoW difficulty (leading zero bits) for a shard with
// activeNodes, using DefaultCMin: 0 in PoA mode, otherwise
// baseBits + floor(bitsPerDoubling·log2(activeNodes / CMin)), capped at MaxDifficultyBits.
//
// Aggregate hashpower grows linearly with the shard size, and one extra leading zero bit halves
// the success probability per hash, so keeping the shard block rate constant needs one extra bit
// per doubling of the shard (bitsPerDoubling = 1). The growth is monotonic (non-decreasing) in the
// shard size but logarithmic, unlike a per-node linear step whose per-block cost grows
// exponentially with the shard size (e.g. 15 bits at 16 nodes with 0.25 bits/node from 12).
func DifficultyForShard(activeNodes int, baseBits uint, bitsPerDoubling float64) uint {
	return difficulty(activeNodes, DefaultCMin, baseBits, bitsPerDoubling)
}

func difficulty(activeNodes, cMin int, baseBits uint, bitsPerDoubling float64) uint {
	if ModeForShard(activeNodes, cMin) == ModePoA {
		return 0
	}

	if cMin <= 0 {
		cMin = DefaultCMin
	}

	extra := 0.0
	if bitsPerDoubling > 0 && !math.IsInf(bitsPerDoubling, 0) {
		// The explicit float64 conversion prevents fused multiply-add (platform-independent bits).
		extra = math.Floor(float64(bitsPerDoubling * math.Log2(float64(activeNodes)/float64(cMin))))
	}

	b := float64(baseBits) + extra
	if b < 1 {
		return 1
	}

	if b > float64(MaxDifficultyBits) {
		return MaxDifficultyBits
	}

	return uint(b)
}

// PowHash returns SHA-256(challenge || bigEndian(nonce)).
func PowHash(challenge []byte, nonce uint64) [32]byte {
	h := sha256.New()
	h.Write(challenge)

	var nb [8]byte
	binary.BigEndian.PutUint64(nb[:], nonce)
	h.Write(nb[:])

	var out [32]byte
	h.Sum(out[:0])

	return out
}

// LeadingZeroBits counts the leading zero bits of h.
func LeadingZeroBits(h [32]byte) uint {
	var n uint

	for _, b := range h {
		if b != 0 {
			return n + uint(bits.LeadingZeros8(b))
		}

		n += 8
	}

	return n
}

// MeetsTarget reports whether h has at least bits leading zero bits.
func MeetsTarget(h [32]byte, difficultyBits uint) bool {
	return LeadingZeroBits(h) >= difficultyBits
}

// VerifyPoW checks that (challenge, nonce) meets difficultyBits. It costs a single hash.
func VerifyPoW(challenge []byte, nonce uint64, difficultyBits uint) bool {
	return MeetsTarget(PowHash(challenge, nonce), difficultyBits)
}

// MineResult is the outcome of a mining attempt.
type MineResult struct {
	Nonce    uint64
	Hash     [32]byte
	Found    bool
	Attempts uint64
}

// MineStep tries at most maxIter nonces starting at startNonce. It lets a serial event loop
// interleave mining with message processing.
func MineStep(challenge []byte, difficultyBits uint, startNonce, maxIter uint64) MineResult {
	var res MineResult

	for i := range maxIter {
		nonce := startNonce + i
		h := PowHash(challenge, nonce)
		res.Attempts++

		if MeetsTarget(h, difficultyBits) {
			res.Nonce, res.Hash, res.Found = nonce, h, true

			return res
		}
	}

	res.Nonce = startNonce + maxIter

	return res
}

// Mine grinds nonces from startNonce until the target is met or ctx is done. On
// cancellation it returns the attempts made so far and the wrapped context error.
func Mine(ctx context.Context, challenge []byte, difficultyBits uint, startNonce uint64) (MineResult, error) {
	if difficultyBits > 256 {
		return MineResult{}, fmt.Errorf("%w: difficulty %d > 256", ErrInvalidParams, difficultyBits)
	}

	var total uint64

	nonce := startNonce

	for {
		if err := ctx.Err(); err != nil {
			return MineResult{Nonce: nonce, Attempts: total}, fmt.Errorf("hybrid: mining cancelled: %w", err)
		}

		r := MineStep(challenge, difficultyBits, nonce, ctxCheckInterval)
		total += r.Attempts

		if r.Found {
			r.Attempts = total

			return r, nil
		}

		nonce = r.Nonce
	}
}

// SelectPoASlotLeader returns the miner index eligible for slot: slot mod activeNodes.
func SelectPoASlotLeader(slot uint64, activeNodes int) (int, error) {
	if activeNodes <= 0 {
		return 0, fmt.Errorf("%w: activeNodes must be > 0", ErrInvalidParams)
	}

	return int(slot % uint64(activeNodes)), nil
}

// PoASigningMessage returns the domain-separated bytes signed by a PoA slot leader.
func PoASigningMessage(challenge []byte, slot uint64, minerIndex int) []byte {
	msg := make([]byte, 0, len("xdag-poa-v1")+16+len(challenge))
	msg = append(msg, "xdag-poa-v1"...)
	msg = binary.BigEndian.AppendUint64(msg, slot)
	msg = binary.BigEndian.AppendUint64(msg, uint64(int64(minerIndex)))

	return append(msg, challenge...)
}

// SignPoA signs (challenge, slot, minerIndex) with priv.
func SignPoA(priv ed25519.PrivateKey, challenge []byte, slot uint64, minerIndex int) []byte {
	return ed25519.Sign(priv, PoASigningMessage(challenge, slot, minerIndex))
}

// VerifyPoA checks slot eligibility and the Ed25519 signature.
func VerifyPoA(
	pub ed25519.PublicKey, challenge []byte, slot uint64, minerIndex, activeNodes int, sig []byte,
) error {
	leader, err := SelectPoASlotLeader(slot, activeNodes)
	if err != nil {
		return err
	}

	if leader != minerIndex {
		return fmt.Errorf("%w: slot %d leader %d, got %d", ErrNotSlotLeader, slot, leader, minerIndex)
	}

	if len(pub) != ed25519.PublicKeySize || !ed25519.Verify(pub, PoASigningMessage(challenge, slot, minerIndex), sig) {
		return ErrInvalidSignature
	}

	return nil
}

// Switch is the per-shard consensus switch / PoW rate limiter.
type Switch struct {
	CMin                  int     // PoA below this many active nodes (default 4)
	BaseDifficultyBits    uint    // PoW bits at exactly CMin nodes (e.g. 8–16)
	BitsPerDoubling       float64 // additional bits per doubling of the shard beyond CMin (logarithmic)
	TargetBlockIntervalMs int64   // desired per-shard block interval for retargeting
}

// DefaultSwitch returns emulation defaults: 12 bits at CMin = 4 nodes, +1 bit per doubling
// (13 bits at 8 nodes, 14 bits at 16 nodes, 15 bits at 32 nodes).
func DefaultSwitch() Switch {
	return Switch{CMin: DefaultCMin, BaseDifficultyBits: 12, BitsPerDoubling: 1, TargetBlockIntervalMs: 1000}
}

// Mode returns the sealing mode for activeNodes.
func (s Switch) Mode(activeNodes int) Mode { return ModeForShard(activeNodes, s.CMin) }

// DifficultyBits returns the size-scaled PoW difficulty (0 in PoA mode).
func (s Switch) DifficultyBits(activeNodes int) uint {
	return difficulty(activeNodes, s.CMin, s.BaseDifficultyBits, s.BitsPerDoubling)
}

// Retarget adjusts bits by ±1 from the observed block interval: blocks faster than half the
// target add a bit, slower than twice the target remove one (never below 1).
func (s Switch) Retarget(currentBits uint, observedIntervalMs int64) uint {
	if s.TargetBlockIntervalMs <= 0 || observedIntervalMs <= 0 {
		return currentBits
	}

	switch {
	case observedIntervalMs*2 < s.TargetBlockIntervalMs && currentBits < MaxDifficultyBits:
		return currentBits + 1
	case observedIntervalMs > 2*s.TargetBlockIntervalMs && currentBits > 1:
		return currentBits - 1
	default:
		return currentBits
	}
}

// Seal is the sealing proof attached to a shard block.
type Seal struct {
	Mode           Mode
	DifficultyBits uint
	Nonce          uint64
	PowHash        [32]byte
	Slot           uint64
	MinerIndex     int
	Signature      []byte
	HashAttempts   uint64 // PoW hashes computed while sealing (0 in PoA mode)
}

// SealBlock seals challenge for a shard with activeNodes. In PoA mode it performs no hashing:
// it checks slot eligibility and signs. In PoW mode it grinds nonces at DifficultyBits.
func (s Switch) SealBlock(
	ctx context.Context, challenge []byte, activeNodes int, slot uint64, minerIndex int, priv ed25519.PrivateKey,
) (*Seal, error) {
	if s.Mode(activeNodes) == ModePoA {
		leader, err := SelectPoASlotLeader(slot, activeNodes)
		if err != nil {
			return nil, err
		}

		if leader != minerIndex {
			return nil, fmt.Errorf("%w: slot %d leader %d, got %d", ErrNotSlotLeader, slot, leader, minerIndex)
		}

		if len(priv) != ed25519.PrivateKeySize {
			return nil, fmt.Errorf("%w: PoA requires an Ed25519 private key", ErrInvalidParams)
		}

		return &Seal{
			Mode:       ModePoA,
			Slot:       slot,
			MinerIndex: minerIndex,
			Signature:  SignPoA(priv, challenge, slot, minerIndex),
		}, nil
	}

	bitsNeeded := s.DifficultyBits(activeNodes)

	r, err := Mine(ctx, challenge, bitsNeeded, 0)
	if err != nil {
		return nil, err
	}

	return &Seal{
		Mode:           ModePoW,
		DifficultyBits: bitsNeeded,
		Nonce:          r.Nonce,
		PowHash:        r.Hash,
		Slot:           slot,
		MinerIndex:     minerIndex,
		HashAttempts:   r.Attempts,
	}, nil
}

// VerifySeal checks seal against the mode and difficulty required for activeNodes. pub is
// the miner's Ed25519 key and is only used in PoA mode.
func (s Switch) VerifySeal(challenge []byte, activeNodes int, seal *Seal, pub ed25519.PublicKey) error {
	if seal == nil {
		return fmt.Errorf("%w: nil seal", ErrInvalidParams)
	}

	want := s.Mode(activeNodes)
	if seal.Mode != want {
		return fmt.Errorf("%w: got %s, shard requires %s", ErrModeMismatch, seal.Mode, want)
	}

	if want == ModePoA {
		return VerifyPoA(pub, challenge, seal.Slot, seal.MinerIndex, activeNodes, seal.Signature)
	}

	bitsNeeded := s.DifficultyBits(activeNodes)
	if seal.DifficultyBits < bitsNeeded {
		return fmt.Errorf("%w: seal claims %d bits, shard requires %d", ErrInvalidPoW, seal.DifficultyBits, bitsNeeded)
	}

	if !VerifyPoW(challenge, seal.Nonce, bitsNeeded) {
		return ErrInvalidPoW
	}

	return nil
}
