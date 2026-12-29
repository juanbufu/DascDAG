package xdag

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/election"
)

// Deterministic simulation key derivation.
//
// The emulator has no external PKI, so every node derives the same key material from fixed
// domain-separated seeds: the global CA key, every node's Ed25519 key and certificate, every
// node's BLS-VRF key and the dealer-based (t, n) BLS threshold beacon shares. Each node can thus
// verify every peer's certificate, block seal, VRF proof and committee signature independently.
// This is a simulation shortcut: in a deployment the secret keys would never be derivable by
// other nodes. Only the verification paths (which use public keys) are security relevant here.
const (
	caSeedDomain     = "xdag/sim/ca/v1"
	nodeSeedDomain   = "xdag/sim/node-ed25519/v1"
	vrfSeedDomain    = "xdag/sim/node-vrf/v1"
	beaconSeedDomain = "xdag/sim/beacon-dealer/v1"
	orgSeedDomain    = "xdag/sim/org-ed25519/v1"
	genesisDomain    = "xdag/genesis/v1"
)

// detReader is a deterministic SHA-256 counter-mode byte stream.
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

// orgIDOf returns the organization of a shard: every shard is one consortium organization.
func orgIDOf(shardID int64) string { return fmt.Sprintf("org-%d", shardID) }

// nodeIdentity is the public (and, for the local node, private) material of a node.
type nodeIdentity struct {
	shardID, nodeID int64
	priv            ed25519.PrivateKey
	cert            *committee.Certificate
	vrf             *election.VRFKey
}

// identities holds the deterministic key material of the whole system.
type identities struct {
	ca     *committee.CA
	caPriv ed25519.PrivateKey // simulation only: lets the CA operator node sign CRL messages
	nodes  [][]*nodeIdentity  // [shard][node]
	// beacons holds the dealer-based (t, n) BLS threshold keys of every shard, t = ceil(2n/3).
	beacons []*election.CommitteeKeys
	// orgCerts and orgPrivs are the CA-issued organization certificates and keys (one per shard);
	// an organization signs the epoch certificates of its elected leaders.
	orgCerts []*committee.Certificate
	orgPrivs []ed25519.PrivateKey
}

func newIdentities(shardNum, nodeNum int64) (*identities, error) {
	ca, err := committee.NewCA(newDetReader(caSeedDomain))
	if err != nil {
		return nil, fmt.Errorf("create CA: %w", err)
	}

	// Re-derive the same key pair NewCA drew from the same deterministic stream.
	_, caPriv, err := ed25519.GenerateKey(newDetReader(caSeedDomain))
	if err != nil {
		return nil, fmt.Errorf("derive CA key: %w", err)
	}

	ids := &identities{ca: ca, caPriv: caPriv, nodes: make([][]*nodeIdentity, shardNum)}

	// Certificates are issued in a fixed (shard, node) order so serial numbers agree on all nodes.
	for s := range shardNum {
		ids.nodes[s] = make([]*nodeIdentity, nodeNum)

		for n := range nodeNum {
			seed := make([]byte, ed25519.SeedSize)
			if _, err = newDetReader(nodeSeedDomain, s, n).Read(seed); err != nil {
				return nil, fmt.Errorf("derive node seed: %w", err)
			}

			priv := ed25519.NewKeyFromSeed(seed)

			pub, ok := priv.Public().(ed25519.PublicKey)
			if !ok {
				return nil, fmt.Errorf("unexpected ed25519 public key type")
			}

			cert, err := ca.Issue(orgIDOf(s), s, n, pub, 0, math.MaxUint64)
			if err != nil {
				return nil, fmt.Errorf("issue certificate for shard %d node %d: %w", s, n, err)
			}

			vrf, err := election.GenerateVRFKey(newDetReader(vrfSeedDomain, s, n))
			if err != nil {
				return nil, fmt.Errorf("derive vrf key for shard %d node %d: %w", s, n, err)
			}

			ids.nodes[s][n] = &nodeIdentity{shardID: s, nodeID: n, priv: priv, cert: cert, vrf: vrf}
		}
	}

	for s := range shardNum {
		keys, err := election.GenerateCommitteeKeySharesWithReader(
			newDetReader(beaconSeedDomain, s), int(nodeNum), election.DefaultThreshold(int(nodeNum)),
		)
		if err != nil {
			return nil, fmt.Errorf("deal beacon key shares of shard %d: %w", s, err)
		}

		seed := make([]byte, ed25519.SeedSize)
		if _, err = newDetReader(orgSeedDomain, s).Read(seed); err != nil {
			return nil, fmt.Errorf("derive org seed: %w", err)
		}

		orgPriv := ed25519.NewKeyFromSeed(seed)

		orgPub, ok := orgPriv.Public().(ed25519.PublicKey)
		if !ok {
			return nil, fmt.Errorf("unexpected ed25519 public key type")
		}

		orgCert, err := ca.Issue(orgIDOf(s), s, committee.OrgNodeID, orgPub, 0, math.MaxUint64)
		if err != nil {
			return nil, fmt.Errorf("issue organization certificate of shard %d: %w", s, err)
		}

		ids.beacons = append(ids.beacons, keys)
		ids.orgCerts = append(ids.orgCerts, orgCert)
		ids.orgPrivs = append(ids.orgPrivs, orgPriv)
	}

	return ids, nil
}

func (ids *identities) node(shardID, nodeID int64) (*nodeIdentity, bool) {
	if shardID < 0 || int(shardID) >= len(ids.nodes) || nodeID < 0 || int(nodeID) >= len(ids.nodes[shardID]) {
		return nil, false
	}

	return ids.nodes[shardID][nodeID], true
}

// genesisHash is the deterministic genesis hash of a shard DAG.
func genesisHash(shardID int64) [32]byte {
	return sha256.Sum256(binary.BigEndian.AppendUint64([]byte(genesisDomain), uint64(shardID)))
}
