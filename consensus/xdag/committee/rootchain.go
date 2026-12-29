package committee

import (
	"crypto/ed25519"
	"crypto/sha256"
	"fmt"
	"sort"
)

// Root-chain block kinds. Within an epoch the committee agrees on a sequence of blocks: regular
// blocks B_n^e carrying the hashes of authorized inter-shard transactions, then the special block
// B_H^e with the global Merkle root of the shard state roots (manuscript Fig. "Blockchain Ledgers
// View"). Every block links to the previous one (PrevHash), so the epoch is one linear chain.
const (
	KindSnapshot uint8 = 0
	KindRegular  uint8 = 1
)

const batchDomain = "xdag/committee/cross-batch/v3"

// CrossEntry is the hash of one inter-shard transaction, its destination shard and its creation
// time (entries are ordered by time, manuscript "HT_X <- HT_Y").
type CrossEntry struct {
	Hash     [32]byte
	DstShard int64
	CreateNs int64
}

// BatchHeader is what a source shard sends to the committee for the deductions of one ledger block:
// only hashes plus the deduction proof (ledger height and state root reached after the deductions,
// signed by the source shard coordinator). Source-shard members check the proof against their own
// ledger before voting. Committee members keep the verified batches; root-chain blocks refer to them
// by BatchRef only.
type BatchHeader struct {
	SrcShard     int64
	ID           uint64
	LedgerHeight uint64
	StateRoot    [32]byte
	Entries      []CrossEntry
	Signature    []byte
}

// DstHash commits to the entries of one destination shard (in batch order).
type DstHash struct {
	Dst   int64
	Count uint32
	Hash  [32]byte
}

// BatchRef identifies a verified batch inside a root-chain block: the members already hold the batch
// (sent once by the source coordinator, fetched on demand when missing), so a proposal, a decision and
// a view change carry only the reference, never the hash entries again.
type BatchRef struct {
	SrcShard int64
	ID       uint64
	Digest   [32]byte
	Count    uint32 // number of entries (metadata: block size limit, accounting)
	FirstNs  int64  // creation time of the first entry (metadata: time ordering)
}

// BatchSlice is the part of a batch one destination coordinator needs: its own entries plus the
// per-destination hashes of the others, enough to recompute the signed batch digest.
type BatchSlice struct {
	SrcShard     int64
	ID           uint64
	LedgerHeight uint64
	StateRoot    [32]byte
	Dst          int64
	DstHashes    []DstHash
	Entries      []CrossEntry
}

func entriesHash(es []CrossEntry) [32]byte {
	h := sha256.New()
	h.Write([]byte(batchDomain + "/entries"))
	writeU64(h, uint64(len(es)))

	for _, e := range es {
		h.Write(e.Hash[:])
		writeU64(h, uint64(e.DstShard))
		writeU64(h, uint64(e.CreateNs))
	}

	var out [32]byte

	copy(out[:], h.Sum(nil))

	return out
}

// byDst splits the entries by destination, keeping batch order within each destination.
func (b *BatchHeader) byDst() (map[int64][]CrossEntry, []int64) {
	m := make(map[int64][]CrossEntry)

	var dsts []int64

	for _, e := range b.Entries {
		if _, ok := m[e.DstShard]; !ok {
			dsts = append(dsts, e.DstShard)
		}

		m[e.DstShard] = append(m[e.DstShard], e)
	}

	sort.Slice(dsts, func(i, j int) bool { return dsts[i] < dsts[j] })

	return m, dsts
}

// DstHashes returns the per-destination commitments, sorted by destination shard.
func (b *BatchHeader) DstHashes() []DstHash {
	m, dsts := b.byDst()
	out := make([]DstHash, 0, len(dsts))

	for _, d := range dsts {
		out = append(out, DstHash{Dst: d, Count: uint32(len(m[d])), Hash: entriesHash(m[d])})
	}

	return out
}

func batchDigest(src int64, id, height uint64, root [32]byte, dh []DstHash) [32]byte {
	h := sha256.New()
	h.Write([]byte(batchDomain))
	writeU64(h, uint64(src))
	writeU64(h, id)
	writeU64(h, height)
	h.Write(root[:])
	writeU64(h, uint64(len(dh)))

	for _, d := range dh {
		writeU64(h, uint64(d.Dst))
		writeU64(h, uint64(d.Count))
		h.Write(d.Hash[:])
	}

	var out [32]byte

	copy(out[:], h.Sum(nil))

	return out
}

// Digest is the value the source coordinator signs (a commitment to every destination's entries).
func (b *BatchHeader) Digest() [32]byte {
	return batchDigest(b.SrcShard, b.ID, b.LedgerHeight, b.StateRoot, b.DstHashes())
}

// Ref returns the reference of the batch (d = b.Digest(), computed by the caller once).
func (b *BatchHeader) Ref(d [32]byte) BatchRef {
	r := BatchRef{SrcShard: b.SrcShard, ID: b.ID, Digest: d, Count: uint32(len(b.Entries))}
	if len(b.Entries) > 0 {
		r.FirstNs = b.Entries[0].CreateNs
	}

	return r
}

// Slice returns the part of the batch destined to dst.
func (b *BatchHeader) Slice(dst int64) BatchSlice {
	m, _ := b.byDst()

	return BatchSlice{
		SrcShard: b.SrcShard, ID: b.ID, LedgerHeight: b.LedgerHeight, StateRoot: b.StateRoot,
		Dst: dst, DstHashes: b.DstHashes(), Entries: m[dst],
	}
}

// Verify checks that the slice's entries are exactly dst's entries of the batch referenced by ref.
func (s *BatchSlice) Verify(ref BatchRef) error {
	if s.SrcShard != ref.SrcShard || s.ID != ref.ID {
		return fmt.Errorf("%w: slice of batch %d/%d does not match reference %d/%d",
			ErrBadProposal, s.SrcShard, s.ID, ref.SrcShard, ref.ID)
	}

	found := false

	for i, d := range s.DstHashes {
		if i > 0 && s.DstHashes[i-1].Dst >= d.Dst {
			return fmt.Errorf("%w: unsorted destination hashes", ErrBadProposal)
		}

		if d.Dst == s.Dst {
			found = true

			if int(d.Count) != len(s.Entries) || d.Hash != entriesHash(s.Entries) {
				return fmt.Errorf("%w: entries of shard %d do not match the batch commitment", ErrBadProposal, s.Dst)
			}
		}
	}

	if !found && len(s.Entries) != 0 {
		return fmt.Errorf("%w: entries for shard %d not committed by the batch", ErrBadProposal, s.Dst)
	}

	for _, e := range s.Entries {
		if e.DstShard != s.Dst {
			return fmt.Errorf("%w: slice entry for shard %d", ErrBadProposal, e.DstShard)
		}
	}

	if batchDigest(s.SrcShard, s.ID, s.LedgerHeight, s.StateRoot, s.DstHashes) != ref.Digest {
		return fmt.Errorf("%w: slice digest differs from the referenced batch", ErrBadProposal)
	}

	return nil
}

// Sign signs the header with the source coordinator's key.
func (b *BatchHeader) Sign(priv ed25519.PrivateKey) {
	d := b.Digest()
	b.Signature = ed25519.Sign(priv, d[:])
}

// VerifySignature checks the source coordinator's signature and returns the batch digest.
func (b *BatchHeader) VerifySignature(pub ed25519.PublicKey) ([32]byte, error) {
	d := b.Digest()
	if !ed25519.Verify(pub, d[:], b.Signature) {
		return d, fmt.Errorf("%w: bad coordinator signature on batch %d of shard %d", ErrBadProposal, b.ID, b.SrcShard)
	}

	return d, nil
}

// NewRegularProposal builds a regular root-chain block over batch references.
func NewRegularProposal(epoch, seq uint64, prev [32]byte, refs []BatchRef) *EpochSnapshotProposal {
	return &EpochSnapshotProposal{
		Epoch: epoch, Seq: seq, PrevHash: prev, Kind: KindRegular,
		Refs: append([]BatchRef(nil), refs...),
	}
}
