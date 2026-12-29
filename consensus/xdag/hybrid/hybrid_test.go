package hybrid

import (
	"context"
	"crypto/ed25519"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func keys(t *testing.T, seed byte) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()

	s := make([]byte, ed25519.SeedSize)
	s[0] = seed
	priv := ed25519.NewKeyFromSeed(s)

	pub, ok := priv.Public().(ed25519.PublicKey)
	require.True(t, ok)

	return pub, priv
}

func TestModeForShard(t *testing.T) {
	t.Run("micro-shard falls back to PoA", func(t *testing.T) {
		assert.Equal(t, ModePoA, ModeForShard(3, 4))
		assert.Equal(t, ModePoA, ModeForShard(0, 4))
		assert.Equal(t, ModePoA, ModeForShard(3, 0), "cMin<=0 uses default 4")
	})

	t.Run("regular shard uses PoW", func(t *testing.T) {
		assert.Equal(t, ModePoW, ModeForShard(4, 4))
		assert.Equal(t, ModePoW, ModeForShard(16, 4))
	})
}

func TestDifficultyForShard(t *testing.T) {
	t.Run("zero in PoA mode", func(t *testing.T) {
		assert.Equal(t, uint(0), DifficultyForShard(3, 10, 1))
	})

	t.Run("scales with shard size", func(t *testing.T) {
		d4 := DifficultyForShard(4, 8, 1)
		d8 := DifficultyForShard(8, 8, 1)
		d16 := DifficultyForShard(16, 8, 1)
		d32 := DifficultyForShard(32, 8, 1)
		assert.Equal(t, uint(8), d4)
		assert.Equal(t, uint(9), d8)
		assert.Equal(t, uint(10), d16)
		assert.Equal(t, uint(11), d32)
		assert.Less(t, d4, d8)
		assert.Less(t, d8, d16)
		assert.Less(t, d16, d32)
	})

	t.Run("logarithmic and monotonic in shard size", func(t *testing.T) {
		prev := DifficultyForShard(4, 12, 1)
		for n := 5; n <= 256; n++ {
			d := DifficultyForShard(n, 12, 1)
			assert.GreaterOrEqual(t, d, prev, "n=%d", n)
			assert.LessOrEqual(t, d-12, uint(math.Log2(float64(n)/4)), "n=%d", n)
			prev = d
		}

		assert.Equal(t, uint(14), DifficultyForShard(16, 12, 1), "default 4x16 shard: 14 bits, not 15")
		assert.Equal(t, uint(13), DifficultyForShard(16, 12, 0.5), "sub-logarithmic step")
	})

	t.Run("clamped", func(t *testing.T) {
		assert.Equal(t, MaxDifficultyBits, DifficultyForShard(1000, 30, 1))
		assert.Equal(t, uint(1), DifficultyForShard(4, 0, 0))
	})
}

func TestPoW(t *testing.T) {
	challenge := []byte("header-challenge")

	t.Run("leading zero bits", func(t *testing.T) {
		assert.Equal(t, uint(256), LeadingZeroBits([32]byte{}))
		assert.Equal(t, uint(0), LeadingZeroBits([32]byte{0x80}))
		assert.Equal(t, uint(11), LeadingZeroBits([32]byte{0, 0x10}))
	})

	t.Run("mine and verify", func(t *testing.T) {
		r, err := Mine(context.Background(), challenge, 10, 0)
		require.NoError(t, err)
		assert.True(t, r.Found)
		assert.Positive(t, r.Attempts)
		assert.GreaterOrEqual(t, LeadingZeroBits(r.Hash), uint(10))
		assert.Equal(t, PowHash(challenge, r.Nonce), r.Hash)
		assert.True(t, VerifyPoW(challenge, r.Nonce, 10))
	})

	t.Run("invalid nonce rejected", func(t *testing.T) {
		r, err := Mine(context.Background(), challenge, 12, 0)
		require.NoError(t, err)

		bad := r.Nonce + 1
		for VerifyPoW(challenge, bad, 12) {
			bad++
		}

		assert.False(t, VerifyPoW(challenge, bad, 12))
	})

	t.Run("mine step resumes", func(t *testing.T) {
		full := MineStep(challenge, 8, 0, 1<<20)
		require.True(t, full.Found)

		var (
			nonce uint64
			res   MineResult
		)

		for !res.Found {
			res = MineStep(challenge, 8, nonce, 7)
			nonce = res.Nonce
		}

		assert.Equal(t, full.Nonce, res.Nonce, "chunked mining finds the same first nonce")
	})

	t.Run("cancellable", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		_, err := Mine(ctx, challenge, 200, 0)
		require.Error(t, err)
		assert.True(t, errors.Is(err, context.DeadlineExceeded))
	})

	t.Run("difficulty out of range", func(t *testing.T) {
		_, err := Mine(context.Background(), challenge, 257, 0)
		assert.True(t, errors.Is(err, ErrInvalidParams))
	})
}

func TestPoA(t *testing.T) {
	pub, priv := keys(t, 1)
	challenge := []byte("blk")

	t.Run("slot leader round robin", func(t *testing.T) {
		for slot := range uint64(9) {
			l, err := SelectPoASlotLeader(slot, 3)
			require.NoError(t, err)
			assert.Equal(t, int(slot%3), l)
		}

		_, err := SelectPoASlotLeader(1, 0)
		assert.True(t, errors.Is(err, ErrInvalidParams))
	})

	t.Run("sign and verify", func(t *testing.T) {
		sig := SignPoA(priv, challenge, 5, 2)
		require.NoError(t, VerifyPoA(pub, challenge, 5, 2, 3, sig))

		assert.True(t, errors.Is(VerifyPoA(pub, challenge, 5, 1, 3, sig), ErrNotSlotLeader))
		assert.True(t, errors.Is(VerifyPoA(pub, []byte("tampered"), 5, 2, 3, sig), ErrInvalidSignature))

		otherPub, _ := keys(t, 2)
		assert.True(t, errors.Is(VerifyPoA(otherPub, challenge, 5, 2, 3, sig), ErrInvalidSignature))
	})
}

func TestSwitch(t *testing.T) {
	sw := Switch{CMin: 4, BaseDifficultyBits: 8, BitsPerDoubling: 1, TargetBlockIntervalMs: 1000}
	pub, priv := keys(t, 3)
	challenge := []byte("shard-block")

	t.Run("3 active nodes: PoA with zero PoW grinding", func(t *testing.T) {
		assert.Equal(t, ModePoA, sw.Mode(3))
		assert.Equal(t, uint(0), sw.DifficultyBits(3))

		seal, err := sw.SealBlock(context.Background(), challenge, 3, 4, 1, priv)
		require.NoError(t, err)
		assert.Equal(t, ModePoA, seal.Mode)
		assert.Equal(t, uint64(0), seal.HashAttempts)
		require.NoError(t, sw.VerifySeal(challenge, 3, seal, pub))

		_, err = sw.SealBlock(context.Background(), challenge, 3, 4, 2, priv)
		assert.True(t, errors.Is(err, ErrNotSlotLeader))
	})

	t.Run(">= CMin active nodes: real SHA-256 PoW enforced", func(t *testing.T) {
		seal, err := sw.SealBlock(context.Background(), challenge, 8, 0, 0, nil)
		require.NoError(t, err)
		assert.Equal(t, ModePoW, seal.Mode)
		assert.Equal(t, uint(9), seal.DifficultyBits)
		assert.Positive(t, seal.HashAttempts)
		require.NoError(t, sw.VerifySeal(challenge, 8, seal, nil))

		bad := *seal
		for VerifyPoW(challenge, bad.Nonce, bad.DifficultyBits) {
			bad.Nonce++
		}

		assert.True(t, errors.Is(sw.VerifySeal(challenge, 8, &bad, nil), ErrInvalidPoW))

		weak := *seal
		weak.DifficultyBits = 1
		assert.True(t, errors.Is(sw.VerifySeal(challenge, 8, &weak, nil), ErrInvalidPoW))
	})

	t.Run("mode mismatch rejected", func(t *testing.T) {
		poa, err := sw.SealBlock(context.Background(), challenge, 3, 0, 0, priv)
		require.NoError(t, err)
		assert.True(t, errors.Is(sw.VerifySeal(challenge, 8, poa, pub), ErrModeMismatch),
			"a PoW shard cannot skip PoW with a PoA seal")
		assert.True(t, errors.Is(sw.VerifySeal(challenge, 8, nil, pub), ErrInvalidParams))
	})

	t.Run("difficulty grows with shard size", func(t *testing.T) {
		assert.Less(t, sw.DifficultyBits(4), sw.DifficultyBits(16))
	})

	t.Run("retarget", func(t *testing.T) {
		assert.Equal(t, uint(11), sw.Retarget(10, 400))
		assert.Equal(t, uint(9), sw.Retarget(10, 2500))
		assert.Equal(t, uint(10), sw.Retarget(10, 1000))
		assert.Equal(t, uint(1), sw.Retarget(1, 5000))
		assert.Equal(t, uint(10), Switch{}.Retarget(10, 1))
	})

	t.Run("defaults", func(t *testing.T) {
		d := DefaultSwitch()
		assert.Equal(t, DefaultCMin, d.CMin)
		assert.Equal(t, ModePoA, d.Mode(3))
		assert.Equal(t, ModePoW, d.Mode(4))
		assert.Equal(t, uint(12), d.DifficultyBits(4))
		assert.Equal(t, uint(14), d.DifficultyBits(16))
		assert.Equal(t, uint(15), d.DifficultyBits(32))
	})
}
