package dagbft

import (
	"fmt"
	"sort"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
)

const (
	maxRetainedCommittedTxs    = 200000
	minRetainedCommittedBodies = 64
)

type roundAuthor struct {
	round  uint64
	author int64
}

type certEntry struct {
	msg     message.DAGBFTCertMsg
	parents map[[32]byte]struct{}
	hasTxs  bool
}

type committedVertex struct {
	cert *certEntry
	txs  []transaction.Transaction
}

type committedAnchor struct {
	wave     uint64
	anchor   *certEntry
	vertices []committedVertex // deterministically ordered by (Round ASC, AuthorID ASC)
}

// dagEngine implements the pure Bullshark / SharDAG certified DAG state machine for one shard:
//   - Round 0 holds N deterministic genesis certificates.
//   - Every round r >= 1 holds at most one certified vertex per author, referencing >= Q certificates
//     from round r-1.
//   - Wave w >= 1 has anchor round r_a = 2w-1 (anchor author (w-1) % N) and voting round r_v = 2w.
//   - When round r_v has >= Q certificates and >= supportThreshold of them reference anchor A_w,
//     A_w commits directly, recursively committing any earlier uncommitted wave anchors reachable
//     in A_w's causal history, and deterministically linearizing each anchor's uncommitted causal
//     sub-DAG by (Round ASC, AuthorID ASC).
type dagEngine struct {
	shardID          int64
	nodeNum          int64
	quorum           int
	supportThreshold int

	// dag maps round -> authorID -> certified vertex.
	dag           map[uint64]map[int64]*certEntry
	certsByDigest map[[32]byte]*certEntry

	// vertexBodies stores full vertices (carrying tx payloads) by vertex digest.
	vertexBodies map[[32]byte]*message.DAGBFTVertexMsg
	// committedBodies tracks committed vertex digests with non-empty bodies for bounded pruning.
	committedBodies     [][32]byte
	retainedCommittedTx int
	prunedBeforeRound   uint64

	// votedFor enforces at most one vote per (round, author) (equivocation protection).
	votedFor map[roundAuthor][32]byte

	// committedDigests records every vertex digest already linearized by a committed wave.
	committedDigests  map[[32]byte]struct{}
	lastCommittedWave uint64
	maxCertRound      uint64
}

func newDAGEngine(shardID, nodeNum int64) *dagEngine {
	d := &dagEngine{
		shardID:          shardID,
		nodeNum:          nodeNum,
		quorum:           quorumOf(nodeNum),
		supportThreshold: supportThresholdOf(nodeNum),
		dag:              make(map[uint64]map[int64]*certEntry),
		certsByDigest:    make(map[[32]byte]*certEntry),
		vertexBodies:     make(map[[32]byte]*message.DAGBFTVertexMsg),
		votedFor:         make(map[roundAuthor][32]byte),
		committedDigests: make(map[[32]byte]struct{}),
	}

	d.dag[0] = make(map[int64]*certEntry, nodeNum)
	for a := range nodeNum {
		gd := genesisDigest(shardID, a)
		ce := &certEntry{
			msg: message.DAGBFTCertMsg{
				ShardID:      shardID,
				Round:        0,
				AuthorID:     a,
				TxRoot:       emptyTxRoot,
				VertexDigest: gd,
			},
			parents: make(map[[32]byte]struct{}),
		}
		d.dag[0][a] = ce
		d.certsByDigest[gd] = ce
		d.committedDigests[gd] = struct{}{}
	}

	return d
}

func (d *dagEngine) anchorAuthor(wave uint64) int64 {
	return int64((wave - 1) % uint64(d.nodeNum))
}

func (d *dagEngine) hasCert(digest [32]byte) bool {
	_, ok := d.certsByDigest[digest]

	return ok
}

func (d *dagEngine) hasBody(digest [32]byte) bool {
	_, ok := d.vertexBodies[digest]

	return ok
}

func (d *dagEngine) storeBody(v *message.DAGBFTVertexMsg) {
	if _, exists := d.vertexBodies[v.Digest]; !exists {
		cp := *v
		d.vertexBodies[v.Digest] = &cp
	}
}

// missingParents returns parent digests of a round-r vertex/cert that are not yet certified in
// round r-1. If any digest exists in a wrong round or two parents share the same round-(r-1)
// author, it returns an error.
func (d *dagEngine) missingParents(round uint64, parents [][32]byte) ([][32]byte, error) {
	if round == 0 {
		return nil, fmt.Errorf("round 0 cannot have parents")
	}

	prevRound := d.dag[round-1]
	seenAuthors := make(map[int64]struct{}, len(parents))
	var missing [][32]byte

	for _, p := range parents {
		ce, ok := d.certsByDigest[p]
		if !ok {
			missing = append(missing, p)
			continue
		}

		if ce.msg.Round != round-1 {
			return nil, fmt.Errorf("parent %x has round %d, want %d", p[:4], ce.msg.Round, round-1)
		}

		if prevRound == nil || prevRound[ce.msg.AuthorID] != ce {
			return nil, fmt.Errorf("parent %x not registered in round %d", p[:4], round-1)
		}

		if _, dup := seenAuthors[ce.msg.AuthorID]; dup {
			return nil, fmt.Errorf("duplicate parent author %d in round %d", ce.msg.AuthorID, round-1)
		}

		seenAuthors[ce.msg.AuthorID] = struct{}{}
	}

	return missing, nil
}

// roundCertDigests returns the sorted certificate digests currently present in round r.
func (d *dagEngine) roundCertDigests(round uint64) [][32]byte {
	m := d.dag[round]
	if len(m) == 0 {
		return nil
	}

	out := make([][32]byte, 0, len(m))
	for _, ce := range m {
		out = append(out, ce.msg.VertexDigest)
	}

	return sortUniqueDigests(out)
}

func (d *dagEngine) roundCertCount(round uint64) int {
	return len(d.dag[round])
}

func (d *dagEngine) hasRoundAnchor(wave uint64) bool {
	if wave == 0 {
		return true
	}

	r := 2*wave - 1
	m := d.dag[r]
	if m == nil {
		return false
	}

	_, ok := m[d.anchorAuthor(wave)]

	return ok
}

// insertCert causally inserts a verified certificate whose parents are all present in round-1 and
// whose non-empty body (if TxRoot != emptyTxRoot) is already in vertexBodies.
// Returns (inserted, newlyCommittedAnchors, error).
func (d *dagEngine) insertCert(c *message.DAGBFTCertMsg) (bool, []committedAnchor, error) {
	if d.hasCert(c.VertexDigest) {
		return false, nil, nil
	}

	missing, err := d.missingParents(c.Round, c.Parents)
	if err != nil {
		return false, nil, err
	}

	if len(missing) > 0 {
		return false, nil, fmt.Errorf("insertCert called with %d missing parents", len(missing))
	}

	hasTxs := c.TxRoot != emptyTxRoot
	if hasTxs && !d.hasBody(c.VertexDigest) {
		return false, nil, fmt.Errorf("insertCert called without vertex body for %x", c.VertexDigest[:4])
	}

	if d.dag[c.Round] == nil {
		d.dag[c.Round] = make(map[int64]*certEntry, d.nodeNum)
	}

	if existing, dup := d.dag[c.Round][c.AuthorID]; dup {
		if existing.msg.VertexDigest == c.VertexDigest {
			return false, nil, nil
		}

		return false, nil, fmt.Errorf("equivocating certificate at round %d author %d", c.Round, c.AuthorID)
	}

	pset := make(map[[32]byte]struct{}, len(c.Parents))
	for _, p := range c.Parents {
		pset[p] = struct{}{}
	}

	ce := &certEntry{
		msg:     *c,
		parents: pset,
		hasTxs:  hasTxs,
	}

	d.dag[c.Round][c.AuthorID] = ce
	d.certsByDigest[c.VertexDigest] = ce

	if c.Round > d.maxCertRound {
		d.maxCertRound = c.Round
	}

	committed := d.tryCommitWaves()

	return true, committed, nil
}

// hasRecentUncommittedTxVertices reports whether there is any certified vertex carrying transactions
// in recent rounds (still reachable by upcoming Bullshark waves) that has not yet been committed.
func (d *dagEngine) hasRecentUncommittedTxVertices() bool {
	if d.maxCertRound == 0 {
		return false
	}

	minRound := uint64(1)
	if d.lastCommittedWave >= 2 {
		minRound = 2*d.lastCommittedWave - 2
	}

	for r := minRound; r <= d.maxCertRound; r++ {
		for _, ce := range d.dag[r] {
			if !ce.hasTxs {
				continue
			}

			if _, done := d.committedDigests[ce.msg.VertexDigest]; !done {
				return true
			}
		}
	}

	return false
}

// tryCommitWaves checks Bullshark's 2-round wave commit rule across all uncommitted waves up to
// maxCertRound/2 and returns any newly committed anchors in deterministic oldest-to-newest order.
func (d *dagEngine) tryCommitWaves() []committedAnchor {
	maxWave := d.maxCertRound / 2
	var out []committedAnchor

	for w := d.lastCommittedWave + 1; w <= maxWave; w++ {
		votingRound := 2 * w
		voters := d.dag[votingRound]
		if len(voters) < d.quorum {
			continue
		}

		anchorRound := 2*w - 1
		anchorMap := d.dag[anchorRound]
		if anchorMap == nil {
			continue
		}

		anchor, ok := anchorMap[d.anchorAuthor(w)]
		if !ok {
			continue
		}

		support := 0
		for _, vc := range voters {
			if _, votes := vc.parents[anchor.msg.VertexDigest]; votes {
				support++
			}
		}

		if support < d.supportThreshold {
			continue
		}

		// Commit anchor w and any reachable earlier uncommitted anchors in oldest-to-newest order.
		chain := d.orderAnchors(w, anchor)
		for _, item := range chain {
			verts := d.commitSubDAG(item.anchor)
			out = append(out, committedAnchor{
				wave:     item.wave,
				anchor:   item.anchor,
				vertices: verts,
			})
		}

		d.lastCommittedWave = w
	}

	return out
}

type waveAnchor struct {
	wave   uint64
	anchor *certEntry
}

// orderAnchors walks backwards from (wave, anchor) through uncommitted waves > lastCommittedWave,
// chaining any earlier anchor reachable from the currently selected anchor (SharDAG consensus/src/lib.rs:order_leaders),
// and returns them ordered oldest-to-newest.
func (d *dagEngine) orderAnchors(wave uint64, anchor *certEntry) []waveAnchor {
	rev := []waveAnchor{{wave: wave, anchor: anchor}}
	cur := anchor

	for u := wave - 1; u > d.lastCommittedWave; u-- {
		am := d.dag[2*u-1]
		if am == nil {
			continue
		}

		prev, ok := am[d.anchorAuthor(u)]
		if !ok {
			continue
		}

		if d.hasCausalPath(cur, prev) {
			rev = append(rev, waveAnchor{wave: u, anchor: prev})
			cur = prev
		}
	}

	// Reverse so oldest anchor commits first.
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}

	return rev
}

// hasCausalPath checks whether `from` has a directed parent path down to `target`.
func (d *dagEngine) hasCausalPath(from, target *certEntry) bool {
	if from.msg.VertexDigest == target.msg.VertexDigest {
		return true
	}

	if from.msg.Round <= target.msg.Round {
		return false
	}

	frontier := map[[32]byte]*certEntry{from.msg.VertexDigest: from}

	for r := from.msg.Round; r > target.msg.Round; r-- {
		next := make(map[[32]byte]*certEntry)

		for _, ce := range frontier {
			for p := range ce.parents {
				if p == target.msg.VertexDigest {
					return true
				}

				if pce, ok := d.certsByDigest[p]; ok {
					next[p] = pce
				}
			}
		}

		if len(next) == 0 {
			return false
		}

		frontier = next
	}

	_, ok := frontier[target.msg.VertexDigest]

	return ok
}

// commitSubDAG collects all uncommitted vertices in anchor's causal history, sorts them
// deterministically by (Round ASC, AuthorID ASC), marks them committed, and prunes excess old bodies.
func (d *dagEngine) commitSubDAG(anchor *certEntry) []committedVertex {
	var found []*certEntry
	visited := make(map[[32]byte]struct{})
	stack := []*certEntry{anchor}

	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		dig := cur.msg.VertexDigest
		if _, done := d.committedDigests[dig]; done {
			continue
		}

		if _, seen := visited[dig]; seen {
			continue
		}

		visited[dig] = struct{}{}
		found = append(found, cur)

		for p := range cur.parents {
			if _, done := d.committedDigests[p]; done {
				continue
			}

			if pce, ok := d.certsByDigest[p]; ok {
				stack = append(stack, pce)
			}
		}
	}

	sort.Slice(found, func(i, j int) bool {
		if found[i].msg.Round != found[j].msg.Round {
			return found[i].msg.Round < found[j].msg.Round
		}

		return found[i].msg.AuthorID < found[j].msg.AuthorID
	})

	out := make([]committedVertex, 0, len(found))

	for _, ce := range found {
		dig := ce.msg.VertexDigest
		d.committedDigests[dig] = struct{}{}

		var txs []transaction.Transaction
		if ce.hasTxs {
			if body, ok := d.vertexBodies[dig]; ok {
				txs = body.Txs
				d.committedBodies = append(d.committedBodies, dig)
				d.retainedCommittedTx += len(txs)
			}
		}

		out = append(out, committedVertex{cert: ce, txs: txs})
	}

	d.pruneCommittedBodies()

	return out
}

func (d *dagEngine) pruneCommittedBodies() {
	for d.retainedCommittedTx > maxRetainedCommittedTxs && len(d.committedBodies) > minRetainedCommittedBodies {
		old := d.committedBodies[0]
		d.committedBodies = d.committedBodies[1:]

		if body, ok := d.vertexBodies[old]; ok {
			d.retainedCommittedTx -= len(body.Txs)
			if body.Round > d.prunedBeforeRound {
				d.prunedBeforeRound = body.Round
			}

			delete(d.vertexBodies, old)
		}
	}
}
