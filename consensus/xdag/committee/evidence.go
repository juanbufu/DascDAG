package committee

import (
	"crypto/ed25519"
	"fmt"
)

// Evidence proves that a committee member signed two different digests of the same vote type in the
// same epoch and view. Anyone holding the CA public key can check it, so a proposal carrying it lets
// every member verify the revocation of the member's organization (manuscript: "if an exception is
// detected during PBFT verification, the committee layer can revoke the damaged organization's
// certificate").
type Evidence struct {
	First, Second *CommitteeMsg
}

// OrgID returns the organization of the equivocating member.
func (e *Evidence) OrgID() string {
	if e == nil || e.First == nil || e.First.Cert == nil {
		return ""
	}

	return e.First.Cert.OrgID
}

// VerifyEvidence checks both signatures, the certificate and that the votes really conflict.
func VerifyEvidence(e *Evidence, ca *CA) error {
	if e == nil || e.First == nil || e.Second == nil {
		return fmt.Errorf("%w: incomplete evidence", ErrEquivocation)
	}

	a, b := e.First, e.Second
	if a.Type != b.Type || (a.Type != MsgPrepare && a.Type != MsgCommit) || a.Epoch != b.Epoch || a.Seq != b.Seq ||
		a.View != b.View || a.Sender != b.Sender || a.Digest == b.Digest || !sameIdentity(a.Cert, b.Cert) {
		return fmt.Errorf("%w: messages do not conflict", ErrEquivocation)
	}

	if err := ca.verifyCertHistorical(a.Cert, a.Epoch); err != nil {
		return err
	}

	for _, m := range []*CommitteeMsg{a, b} {
		if !ed25519.Verify(a.Cert.PubKey, m.SigningBytes(), m.Signature) {
			return fmt.Errorf("%w: bad signature in evidence", ErrEquivocation)
		}
	}

	return nil
}

// Evidence returns the equivocations this replica observed.
func (r *Replica) Evidence() []Evidence {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]Evidence(nil), r.evidence...)
}
