package dagbft

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

const (
	nodeKeyDomain   = "dagbft/sim/node-ed25519/v1"
	genesisDomain   = "dagbft/genesis/v1"
	txRootDomain    = "dagbft/txroot/v1"
	vertexDomain    = "dagbft/vertex/v1"
	vertexSigDomain = "dagbft/vertex-sig/v1"
	voteSigDomain   = "dagbft/vote-sig/v1"
)

var emptyTxRoot = computeTxRootFromHashes(nil)

// faultTolerance returns the maximum Byzantine faults f = floor((N-1)/3) tolerated by N validators.
func faultTolerance(n int64) int {
	if n <= 0 {
		return 0
	}

	return int((n - 1) / 3)
}

// quorumOf returns the strict BFT quorum ceil((N+f+1)/2), matching consensus/pbft/pbftmeta.go:
// N=4 -> 3, N=8 -> 6, N=12 -> 8, N=16 -> 11. Any two quorums intersect in >= f+1 validators,
// and Q <= N-f so liveness holds with f silent validators.
func quorumOf(n int64) int {
	f := (n - 1) / 3

	return int((n + f + 2) / 2)
}

// supportThresholdOf returns the minimum voting-round certificate support required to commit a
// Bullshark wave anchor directly: max(f+1, N-Q+1). Because Q + supportThreshold > N, every
// certificate in the next round (which has >= Q parents) is guaranteed to intersect the supporting
// certificates and causally reference the committed anchor.
func supportThresholdOf(n int64) int {
	f := faultTolerance(n)
	q := quorumOf(n)

	return max(f+1, int(n)-q+1)
}

// detReader is a deterministic SHA-256 counter-mode byte stream matching consensus/xdag/identity.go.
type detReader struct {
	seed [32]byte
	ctr  uint64
	buf  []byte
}

func newDetReader(domain string, parts ...int64) *detReader {
	h := sha256.New()
	h.Write([]byte(domain))

	for _, p := range parts {
		h.Write(binary.BigEndian.AppendUint64(nil, uint64(p)))
	}

	r := &detReader{}
	copy(r.seed[:], h.Sum(nil))

	return r
}

func (r *detReader) Read(p []byte) (int, error) {
	for len(r.buf) < len(p) {
		blk := sha256.Sum256(binary.BigEndian.AppendUint64(append([]byte(nil), r.seed[:]...), r.ctr))
		r.ctr++
		r.buf = append(r.buf, blk[:]...)
	}

	n := copy(p, r.buf)
	r.buf = r.buf[n:]

	return n, nil
}

type shardKeys struct {
	shardID int64
	privs   []ed25519.PrivateKey
	pubs    []ed25519.PublicKey
}

// newShardKeys derives deterministic Ed25519 keypairs for all N validators in shardID,
// matching the simulation key derivation cost and verification model of consensus/xdag.
func newShardKeys(shardID, nodeNum int64) (*shardKeys, error) {
	sk := &shardKeys{
		shardID: shardID,
		privs:   make([]ed25519.PrivateKey, nodeNum),
		pubs:    make([]ed25519.PublicKey, nodeNum),
	}

	for n := range nodeNum {
		seed := make([]byte, ed25519.SeedSize)
		if _, err := newDetReader(nodeKeyDomain, shardID, n).Read(seed); err != nil {
			return nil, fmt.Errorf("derive ed25519 seed for shard %d node %d: %w", shardID, n, err)
		}

		priv := ed25519.NewKeyFromSeed(seed)

		pub, ok := priv.Public().(ed25519.PublicKey)
		if !ok {
			return nil, fmt.Errorf("unexpected ed25519 public key type")
		}

		sk.privs[n] = priv
		sk.pubs[n] = pub
	}

	return sk, nil
}

func (sk *shardKeys) pub(nodeID int64) (ed25519.PublicKey, bool) {
	if nodeID < 0 || int(nodeID) >= len(sk.pubs) {
		return nil, false
	}

	return sk.pubs[nodeID], true
}

func (sk *shardKeys) priv(nodeID int64) (ed25519.PrivateKey, bool) {
	if nodeID < 0 || int(nodeID) >= len(sk.privs) {
		return nil, false
	}

	return sk.privs[nodeID], true
}

func genesisDigest(shardID, authorID int64) [32]byte {
	h := sha256.New()
	h.Write([]byte(genesisDomain))
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(shardID)))
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(authorID)))

	var out [32]byte
	copy(out[:], h.Sum(nil))

	return out
}

func txHash32(tx *transaction.Transaction) ([32]byte, error) {
	var out [32]byte

	h, err := tx.Hash()
	if err != nil {
		return out, fmt.Errorf("tx hash: %w", err)
	}

	copy(out[:], h)

	return out, nil
}

func computeTxRootFromHashes(hashes [][32]byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(txRootDomain))

	for _, x := range hashes {
		h.Write(x[:])
	}

	var out [32]byte
	copy(out[:], h.Sum(nil))

	return out
}

func computeTxRoot(txs []transaction.Transaction) ([32]byte, [][32]byte, error) {
	if len(txs) == 0 {
		return emptyTxRoot, nil, nil
	}

	hashes := make([][32]byte, len(txs))
	for i := range txs {
		h, err := txHash32(&txs[i])
		if err != nil {
			return [32]byte{}, nil, err
		}

		hashes[i] = h
	}

	return computeTxRootFromHashes(hashes), hashes, nil
}

func sortUniqueDigests(in [][32]byte) [][32]byte {
	if len(in) <= 1 {
		return append([][32]byte(nil), in...)
	}

	cp := append([][32]byte(nil), in...)
	sort.Slice(cp, func(i, j int) bool { return bytes.Compare(cp[i][:], cp[j][:]) < 0 })

	out := cp[:1]
	for _, d := range cp[1:] {
		if d != out[len(out)-1] {
			out = append(out, d)
		}
	}

	return out
}

func isStrictlySortedDigests(in [][32]byte) bool {
	for i := 1; i < len(in); i++ {
		if bytes.Compare(in[i-1][:], in[i][:]) >= 0 {
			return false
		}
	}

	return true
}

func computeVertexDigest(
	shardID int64,
	round uint64,
	authorID int64,
	timestampNs int64,
	parents [][32]byte,
	txRoot [32]byte,
) [32]byte {
	h := sha256.New()
	h.Write([]byte(vertexDomain))
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(shardID)))
	h.Write(binary.BigEndian.AppendUint64(nil, round))
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(authorID)))
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(timestampNs)))
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(parents))))

	for _, p := range parents {
		h.Write(p[:])
	}

	h.Write(txRoot[:])

	var out [32]byte
	copy(out[:], h.Sum(nil))

	return out
}

func vertexSigningBytes(digest [32]byte) []byte {
	out := make([]byte, 0, len(vertexSigDomain)+32)
	out = append(out, vertexSigDomain...)
	out = append(out, digest[:]...)

	return out
}

func voteSigningBytes(shardID int64, round uint64, authorID int64, vertexDigest [32]byte) []byte {
	out := make([]byte, 0, len(voteSigDomain)+8+8+8+32)
	out = append(out, voteSigDomain...)
	out = binary.BigEndian.AppendUint64(out, uint64(shardID))
	out = binary.BigEndian.AppendUint64(out, round)
	out = binary.BigEndian.AppendUint64(out, uint64(authorID))
	out = append(out, vertexDigest[:]...)

	return out
}

func (sk *shardKeys) signVertex(authorID int64, digest [32]byte) ([]byte, error) {
	priv, ok := sk.priv(authorID)
	if !ok {
		return nil, fmt.Errorf("unknown author %d", authorID)
	}

	return ed25519.Sign(priv, vertexSigningBytes(digest)), nil
}

func (sk *shardKeys) verifyVertexSig(authorID int64, digest [32]byte, sig []byte) bool {
	pub, ok := sk.pub(authorID)
	if !ok || len(sig) != ed25519.SignatureSize {
		return false
	}

	return ed25519.Verify(pub, vertexSigningBytes(digest), sig)
}

func (sk *shardKeys) signVote(voterID int64, round uint64, authorID int64, vertexDigest [32]byte) ([]byte, error) {
	priv, ok := sk.priv(voterID)
	if !ok {
		return nil, fmt.Errorf("unknown voter %d", voterID)
	}

	return ed25519.Sign(priv, voteSigningBytes(sk.shardID, round, authorID, vertexDigest)), nil
}

func (sk *shardKeys) verifyVoteSig(voterID int64, round uint64, authorID int64, vertexDigest [32]byte, sig []byte) bool {
	pub, ok := sk.pub(voterID)
	if !ok || len(sig) != ed25519.SignatureSize {
		return false
	}

	return ed25519.Verify(pub, voteSigningBytes(sk.shardID, round, authorID, vertexDigest), sig)
}

func (sk *shardKeys) verifyVertexMsg(v *message.DAGBFTVertexMsg, quorum int) ([][32]byte, error) {
	if v == nil {
		return nil, fmt.Errorf("nil vertex")
	}

	if v.ShardID != sk.shardID {
		return nil, fmt.Errorf("vertex shard mismatch: got %d want %d", v.ShardID, sk.shardID)
	}

	if v.Round == 0 {
		return nil, fmt.Errorf("vertex round must be >= 1")
	}

	if _, ok := sk.pub(v.AuthorID); !ok {
		return nil, fmt.Errorf("unknown vertex author %d", v.AuthorID)
	}

	if len(v.Parents) < quorum {
		return nil, fmt.Errorf("vertex round %d author %d has %d parents < quorum %d",
			v.Round, v.AuthorID, len(v.Parents), quorum)
	}

	if !isStrictlySortedDigests(v.Parents) {
		return nil, fmt.Errorf("vertex parents must be strictly sorted and unique")
	}

	txRoot, txHashes, err := computeTxRoot(v.Txs)
	if err != nil {
		return nil, fmt.Errorf("vertex tx root: %w", err)
	}

	if txRoot != v.TxRoot {
		return nil, fmt.Errorf("vertex tx root mismatch")
	}

	wantDigest := computeVertexDigest(v.ShardID, v.Round, v.AuthorID, v.TimestampNs, v.Parents, v.TxRoot)
	if wantDigest != v.Digest {
		return nil, fmt.Errorf("vertex digest mismatch")
	}

	if !sk.verifyVertexSig(v.AuthorID, v.Digest, v.Signature) {
		return nil, fmt.Errorf("invalid vertex signature from author %d", v.AuthorID)
	}

	return txHashes, nil
}

func (sk *shardKeys) verifyCertMsg(c *message.DAGBFTCertMsg, quorum int) error {
	if c == nil {
		return fmt.Errorf("nil cert")
	}

	if c.ShardID != sk.shardID {
		return fmt.Errorf("cert shard mismatch: got %d want %d", c.ShardID, sk.shardID)
	}

	if c.Round == 0 {
		return fmt.Errorf("cert round must be >= 1")
	}

	if _, ok := sk.pub(c.AuthorID); !ok {
		return fmt.Errorf("unknown cert author %d", c.AuthorID)
	}

	if len(c.Parents) < quorum {
		return fmt.Errorf("cert round %d author %d has %d parents < quorum %d",
			c.Round, c.AuthorID, len(c.Parents), quorum)
	}

	if !isStrictlySortedDigests(c.Parents) {
		return fmt.Errorf("cert parents must be strictly sorted and unique")
	}

	wantDigest := computeVertexDigest(c.ShardID, c.Round, c.AuthorID, c.TimestampNs, c.Parents, c.TxRoot)
	if wantDigest != c.VertexDigest {
		return fmt.Errorf("cert vertex digest mismatch")
	}

	if !sk.verifyVertexSig(c.AuthorID, c.VertexDigest, c.AuthorSig) {
		return fmt.Errorf("invalid cert author signature from %d", c.AuthorID)
	}

	if len(c.Votes) < quorum {
		return fmt.Errorf("cert round %d author %d has %d votes < quorum %d",
			c.Round, c.AuthorID, len(c.Votes), quorum)
	}

	seenVoters := make(map[int64]struct{}, len(c.Votes))
	for _, vt := range c.Votes {
		if _, dup := seenVoters[vt.VoterID]; dup {
			return fmt.Errorf("duplicate voter %d in cert", vt.VoterID)
		}

		if !sk.verifyVoteSig(vt.VoterID, c.Round, c.AuthorID, c.VertexDigest, vt.Signature) {
			return fmt.Errorf("invalid vote signature from voter %d in cert", vt.VoterID)
		}

		seenVoters[vt.VoterID] = struct{}{}
	}

	return nil
}
