// Package committee implements the committee layer of the dual-layer XDAG design: a global
// Ed25519 certificate authority with a certificate revocation list (CA/CRL), the epoch global
// Merkle snapshot over shard state roots, and a deterministic PBFT state machine run by the
// elected shard leaders to finalize one EpochRootBlock per epoch on the root chain.
package committee

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
)

const certDomain = "xdag/committee/cert/v1"

var (
	// ErrCertInvalid reports a nil, malformed or wrongly signed certificate.
	ErrCertInvalid = errors.New("invalid certificate")
	// ErrCertNotYetValid reports a certificate used before ValidFromEpoch.
	ErrCertNotYetValid = errors.New("certificate not yet valid")
	// ErrCertExpired reports a certificate used after ValidUntilEpoch.
	ErrCertExpired = errors.New("certificate expired")
	// ErrCertRevoked reports a certificate whose serial, organization or node identity is on the CRL.
	ErrCertRevoked = errors.New("certificate revoked")
)

// Certificate binds an organization's node identity (ShardID, NodeID) to an Ed25519 key for a
// range of epochs. It is signed by the global root CA.
type Certificate struct {
	OrgID           string
	ShardID         int64
	NodeID          int64
	PubKey          ed25519.PublicKey
	ValidFromEpoch  uint64
	ValidUntilEpoch uint64
	Serial          uint64
	Signature       []byte
	// Issuer is nil for certificates signed by the root CA. A leader certificate is signed by its
	// organization's key; Issuer is then the CA-issued organization certificate (NodeID OrgNodeID).
	Issuer *Certificate
}

// OrgNodeID is the NodeID of an organization certificate.
const OrgNodeID int64 = -1

// IssueLeaderCert lets an organization assign an epoch-limited certificate to one of its elected
// leaders (manuscript: "organizations regularly assign certificates to their selected leadership
// nodes"). orgCert must be the CA-issued certificate of orgPriv.
func IssueLeaderCert(
	orgCert *Certificate, orgPriv ed25519.PrivateKey, nodeID int64, pub ed25519.PublicKey, epoch uint64,
) *Certificate {
	c := &Certificate{
		OrgID:           orgCert.OrgID,
		ShardID:         orgCert.ShardID,
		NodeID:          nodeID,
		PubKey:          append(ed25519.PublicKey(nil), pub...),
		ValidFromEpoch:  epoch,
		ValidUntilEpoch: epoch,
		Serial:          epoch,
		Issuer:          orgCert,
	}
	c.Signature = ed25519.Sign(orgPriv, c.SigningBytes())

	return c
}

// SigningBytes is the canonical encoding covered by the CA signature.
func (c *Certificate) SigningBytes() []byte {
	h := sha256.New()
	h.Write([]byte(certDomain))
	writeBytes(h, []byte(c.OrgID))
	writeU64(h, uint64(c.ShardID))
	writeU64(h, uint64(c.NodeID))
	writeBytes(h, c.PubKey)
	writeU64(h, c.ValidFromEpoch)
	writeU64(h, c.ValidUntilEpoch)
	writeU64(h, c.Serial)

	return h.Sum(nil)
}

// NodeRef identifies a node within a shard.
type NodeRef struct {
	ShardID int64
	NodeID  int64
}

// CRLUpdate is a set of revocations, e.g. carried inside an epoch snapshot proposal.
type CRLUpdate struct {
	RevokedOrgs  []string
	RevokedNodes []NodeRef
}

// Empty reports whether the update carries no revocation.
func (u CRLUpdate) Empty() bool { return len(u.RevokedOrgs) == 0 && len(u.RevokedNodes) == 0 }

// CA is the global root certificate authority and its CRL. It is safe for concurrent use.
type CA struct {
	mu         sync.RWMutex
	priv       ed25519.PrivateKey
	pub        ed25519.PublicKey
	nextSerial uint64
	orgs       map[string]struct{}
	nodes      map[NodeRef]struct{}
	serials    map[uint64]struct{}
}

// NewCA creates a root CA with a fresh key from r (crypto/rand when nil).
func NewCA(r io.Reader) (*CA, error) {
	if r == nil {
		r = rand.Reader
	}

	pub, priv, err := ed25519.GenerateKey(r)
	if err != nil {
		return nil, fmt.Errorf("generate ca key: %w", err)
	}

	return &CA{
		priv:       priv,
		pub:        pub,
		nextSerial: 1,
		orgs:       make(map[string]struct{}),
		nodes:      make(map[NodeRef]struct{}),
		serials:    make(map[uint64]struct{}),
	}, nil
}

// PublicKey returns the root CA public key.
func (ca *CA) PublicKey() ed25519.PublicKey { return ca.pub }

// Issue signs a certificate for (orgID, shardID, nodeID, pub) valid in [from, until].
func (ca *CA) Issue(
	orgID string, shardID, nodeID int64, pub ed25519.PublicKey, from, until uint64,
) (*Certificate, error) {
	if orgID == "" || len(pub) != ed25519.PublicKeySize || until < from {
		return nil, fmt.Errorf("%w: bad issue parameters", ErrCertInvalid)
	}

	ca.mu.Lock()
	serial := ca.nextSerial
	ca.nextSerial++
	ca.mu.Unlock()

	c := &Certificate{
		OrgID:           orgID,
		ShardID:         shardID,
		NodeID:          nodeID,
		PubKey:          append(ed25519.PublicKey(nil), pub...),
		ValidFromEpoch:  from,
		ValidUntilEpoch: until,
		Serial:          serial,
	}
	c.Signature = ed25519.Sign(ca.priv, c.SigningBytes())

	return c, nil
}

// RevokeOrg revokes every certificate of an organization.
func (ca *CA) RevokeOrg(orgID string) {
	ca.mu.Lock()
	defer ca.mu.Unlock()

	ca.orgs[orgID] = struct{}{}
}

// RevokeNode revokes every certificate of a node identity.
func (ca *CA) RevokeNode(shardID, nodeID int64) {
	ca.mu.Lock()
	defer ca.mu.Unlock()

	ca.nodes[NodeRef{ShardID: shardID, NodeID: nodeID}] = struct{}{}
}

// RevokeSerial revokes a single certificate.
func (ca *CA) RevokeSerial(serial uint64) {
	ca.mu.Lock()
	defer ca.mu.Unlock()

	ca.serials[serial] = struct{}{}
}

// Apply applies a CRL update.
func (ca *CA) Apply(u CRLUpdate) {
	for _, o := range u.RevokedOrgs {
		ca.RevokeOrg(o)
	}

	for _, n := range u.RevokedNodes {
		ca.RevokeNode(n.ShardID, n.NodeID)
	}
}

// IsRevoked reports whether the organization or node identity is revoked. It satisfies
// election.CandidateVerifier.
func (ca *CA) IsRevoked(orgID string, shardID, nodeID int64) bool {
	ca.mu.RLock()
	defer ca.mu.RUnlock()

	_, org := ca.orgs[orgID]
	_, node := ca.nodes[NodeRef{ShardID: shardID, NodeID: nodeID}]

	return org || node
}

// CRL returns a sorted snapshot of revoked organizations and nodes.
func (ca *CA) CRL() CRLUpdate {
	ca.mu.RLock()
	defer ca.mu.RUnlock()

	u := CRLUpdate{}
	for o := range ca.orgs {
		u.RevokedOrgs = append(u.RevokedOrgs, o)
	}

	for n := range ca.nodes {
		u.RevokedNodes = append(u.RevokedNodes, n)
	}

	sort.Strings(u.RevokedOrgs)
	sort.Slice(u.RevokedNodes, func(i, j int) bool {
		a, b := u.RevokedNodes[i], u.RevokedNodes[j]
		if a.ShardID != b.ShardID {
			return a.ShardID < b.ShardID
		}

		return a.NodeID < b.NodeID
	})

	return u
}

// VerifyCert checks the CA signature, the validity window at epoch and the CRL.
func (ca *CA) VerifyCert(cert *Certificate, epoch uint64) error {
	if err := ca.verifyCertHistorical(cert, epoch); err != nil {
		return err
	}

	ca.mu.RLock()
	root := cert
	if cert.Issuer != nil {
		root = cert.Issuer
	}

	_, serial := ca.serials[root.Serial]
	ca.mu.RUnlock()

	if serial || ca.IsRevoked(cert.OrgID, cert.ShardID, cert.NodeID) {
		return fmt.Errorf("%w: org %q shard %d node %d serial %d",
			ErrCertRevoked, cert.OrgID, cert.ShardID, cert.NodeID, cert.Serial)
	}

	return nil
}

// verifyCertHistorical checks the CA signature and validity window but not the CRL. It is used for
// evidence produced before a revocation (prepared certificates, finalized root blocks).
func (ca *CA) verifyCertHistorical(cert *Certificate, epoch uint64) error {
	if cert == nil || len(cert.PubKey) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: missing certificate or key", ErrCertInvalid)
	}

	if is := cert.Issuer; is != nil {
		if is.Issuer != nil || is.NodeID != OrgNodeID || is.OrgID != cert.OrgID || is.ShardID != cert.ShardID {
			return fmt.Errorf("%w: issuer is not the organization certificate", ErrCertInvalid)
		}

		if err := ca.verifyCertHistorical(is, epoch); err != nil {
			return fmt.Errorf("organization certificate: %w", err)
		}

		if !ed25519.Verify(is.PubKey, cert.SigningBytes(), cert.Signature) {
			return fmt.Errorf("%w: bad organization signature", ErrCertInvalid)
		}
	} else if !ed25519.Verify(ca.pub, cert.SigningBytes(), cert.Signature) {
		return fmt.Errorf("%w: bad CA signature (serial %d)", ErrCertInvalid, cert.Serial)
	}

	if epoch < cert.ValidFromEpoch {
		return fmt.Errorf("%w: epoch %d < %d", ErrCertNotYetValid, epoch, cert.ValidFromEpoch)
	}

	if epoch > cert.ValidUntilEpoch {
		return fmt.Errorf("%w: epoch %d > %d", ErrCertExpired, epoch, cert.ValidUntilEpoch)
	}

	return nil
}

// sameIdentity reports whether two certificates certify the same key for the same node identity.
func sameIdentity(a, b *Certificate) bool {
	return a != nil && b != nil && a.OrgID == b.OrgID && a.ShardID == b.ShardID &&
		a.NodeID == b.NodeID && bytes.Equal(a.PubKey, b.PubKey)
}

type byteWriter interface{ Write(p []byte) (int, error) }

func writeU64(w byteWriter, v uint64) {
	var b [8]byte

	binary.BigEndian.PutUint64(b[:], v)
	_, _ = w.Write(b[:])
}

func writeBytes(w byteWriter, p []byte) {
	writeU64(w, uint64(len(p)))
	_, _ = w.Write(p)
}
