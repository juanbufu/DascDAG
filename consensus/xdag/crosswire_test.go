package xdag

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

func wireBatch(n int) (*committee.BatchHeader, ed25519.PublicKey) {
	priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	b := &committee.BatchHeader{SrcShard: 1, ID: 17, LedgerHeight: 15, Entries: make([]committee.CrossEntry, n)}
	for i := range b.Entries {
		b.Entries[i] = committee.CrossEntry{
			Hash:     sha256.Sum256(binary.BigEndian.AppendUint64(nil, uint64(i))),
			DstShard: int64(i % 8), CreateNs: 1797214603000000000 + int64(i)*100,
		}
	}
	b.Sign(priv)
	return b, priv.Public().(ed25519.PublicKey)
}

func TestCrossBatchWire(t *testing.T) {
	for _, compact := range []bool{false, true} {
		t.Run(fmt.Sprintf("compact=%t", compact), func(t *testing.T) {
			for _, count := range []int{0, 1, 5000} {
				b, _ := wireBatch(count)
				if count > 0 {
					b.Entries[0].CreateNs = math.MinInt64
					b.Entries[0].DstShard = math.MaxInt64
					b.Entries[count-1].CreateNs = math.MaxInt64
				}
				priv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
				b.Sign(priv)
				m, err := encodeBatch(b, compact)
				require.NoError(t, err)
				r, err := decodeBatch(m.Envelope)
				require.NoError(t, err)
				require.Equal(t, b.Digest(), r.Digest())
				require.Equal(t, b.Ref(b.Digest()), r.Ref(r.Digest()))
				require.Equal(t, b.LedgerHeight, r.LedgerHeight)
				require.Equal(t, b.StateRoot, r.StateRoot)
				require.Equal(t, b.Signature, r.Signature)
				require.Equal(t, len(b.Entries), len(r.Entries))
				if count > 0 {
					require.Equal(t, b.Entries, r.Entries)
				}
				_, err = r.VerifySignature(priv.Public().(ed25519.PublicKey))
				require.NoError(t, err)
				var legacy committee.BatchHeader
				err = gob.NewDecoder(bytes.NewReader(m.Envelope)).Decode(&legacy)
				if compact {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
			}
		})
	}
	t.Run("compact corruption omission duplication and truncation", func(t *testing.T) {
		b, pub := wireBatch(10)
		m, err := encodeBatch(b, true)
		require.NoError(t, err)
		_, err = decodeBatch(m.Envelope[:len(m.Envelope)-1])
		require.Error(t, err)
		for _, mutate := range []func(*compactBatch){
			func(c *compactBatch) { c.Entries[3] ^= 1 },
			func(c *compactBatch) { c.Entries = c.Entries[compactEntrySize:] },
			func(c *compactBatch) { c.Entries = append(c.Entries, c.Entries[:compactEntrySize]...) },
		} {
			var c compactBatch
			require.NoError(t, gob.NewDecoder(bytes.NewReader(m.Envelope[1:])).Decode(&c))
			mutate(&c)
			var buf bytes.Buffer
			buf.WriteByte(compactBatchMarker)
			require.NoError(t, gob.NewEncoder(&buf).Encode(&c))
			r, err := decodeBatch(buf.Bytes())
			require.NoError(t, err)
			_, err = r.VerifySignature(pub)
			require.Error(t, err)
		}
	})
}

func BenchmarkCrossBatchWire(b *testing.B) {
	for _, size := range []int{200, 2500, 5000} {
		hdr, _ := wireBatch(size)
		for _, compact := range []bool{false, true} {
			b.Run(fmt.Sprintf("entries=%d/compact=%t", size, compact), func(b *testing.B) {
				m, err := encodeBatch(hdr, compact)
				require.NoError(b, err)
				w, err := message.WrapMsg(m)
				require.NoError(b, err)
				b.ReportAllocs()
				for b.Loop() {
					m, err := encodeBatch(hdr, compact)
					if err != nil {
						b.Fatal(err)
					}
					if _, err = decodeBatch(m.Envelope); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(w.GetPayload())), "wire-B/batch")
			})
		}
	}
}
