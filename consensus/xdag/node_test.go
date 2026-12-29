package xdag

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"math/big"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/dagknight"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/election"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/ghostdag"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/hybrid"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/partition"
)

// hub is an in-memory network: every node has an inbox drained by its own event loop step.
type hub struct {
	mu      sync.Mutex
	inboxes map[nodetopo.NodeInfo][]*rpcserver.WrappedMsg
	sent    map[string]int
	bytes   map[string]int
	// drop, when set, loses a message on its way to dest (fault injection); dropped counts the losses.
	drop    func(dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) bool
	dropped int
	// delay, when set, holds a message for that many cluster steps (propagation delay injection).
	delay func(dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) int
	held  []heldMsg
	tick  int
}

type heldMsg struct {
	release int
	dest    nodetopo.NodeInfo
	msg     *rpcserver.WrappedMsg
}

// advance releases the held messages that are due.
func (h *hub) advance() {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.tick++
	kept := h.held[:0]

	for _, m := range h.held {
		if m.release <= h.tick {
			h.inboxes[m.dest] = append(h.inboxes[m.dest], m.msg)
		} else {
			kept = append(kept, m)
		}
	}

	h.held = kept
}

func newHub() *hub {
	return &hub{
		inboxes: make(map[nodetopo.NodeInfo][]*rpcserver.WrappedMsg), sent: make(map[string]int),
		bytes: make(map[string]int),
	}
}

func (h *hub) deliver(dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.drop != nil && h.drop(dest, msg) {
		h.dropped++
		return
	}

	if h.delay != nil {
		if d := h.delay(dest, msg); d > 0 {
			h.held = append(h.held, heldMsg{release: h.tick + d, dest: dest, msg: msg})
			h.sent[msg.GetMsgType()]++

			return
		}
	}

	h.inboxes[dest] = append(h.inboxes[dest], msg)
	h.sent[msg.GetMsgType()]++
	h.bytes[msg.GetMsgType()] += len(msg.GetPayload())
}

func (h *hub) drain(dest nodetopo.NodeInfo) []*rpcserver.WrappedMsg {
	h.mu.Lock()
	defer h.mu.Unlock()

	out := h.inboxes[dest]
	h.inboxes[dest] = nil

	return out
}

type hubConn struct {
	h    *hub
	self nodetopo.NodeInfo
}

func (c *hubConn) ListenStart() error                      { return nil }
func (c *hubConn) DrainMsgBuffer() []*rpcserver.WrappedMsg { return c.h.drain(c.self) }
func (c *hubConn) Close()                                  {}
func (c *hubConn) SendMsg2Dest(_ context.Context, d nodetopo.NodeInfo, m *rpcserver.WrappedMsg) {
	c.h.deliver(d, m)
}

var supervisorInfo = nodetopo.NodeInfo{ShardID: nodetopo.SupervisorShardID, NodeID: 0}

func testTopo(shards, nodes int64) *nodetopo.TopoGetter {
	set := make(map[int64]map[int64]string)

	for s := range shards {
		set[s] = make(map[int64]string)
		for n := range nodes {
			set[s][n] = ""
		}
	}

	tg := nodetopo.NewTopoGetter(nil, nil)
	_ = tg.SetTopoGetter(set)

	return tg
}

func testCfg(t *testing.T, consensus string, shards, nodes int64, quota string) config.ConsensusNodeCfg {
	t.Helper()

	sys := config.SystemCfg{ShardNum: shards, NodeNum: nodes, ConsensusType: consensus, BlockSizeLimit: 500}
	dir := t.TempDir()

	engine := config.DAGEngineModeDAGKnight
	if consensus == config.DualGHOSTDAGRelayConsensus {
		engine = config.DAGEngineModeGHOSTDAG
	}

	return config.ConsensusNodeCfg{
		BlockchainCfg: config.BlockchainCfg{
			SystemCfg:      sys,
			BloomFilterCfg: config.BloomFilterCfg{BitsetLen: 256, FilterHashFunc: []string{"sha256"}},
			StorageCfg: config.StorageCfg{
				BlockStorageType: "bolt",
				TrieStorageType:  "eth_level_db",
				BoltCfg:          config.BoltCfg{FilePathDir: filepath.Join(dir, "bolt")},
				EthStorageCfg:    config.EthStorageCfg{IsMemoryDB: true},
			},
		},
		TxPoolCfg:      config.TxPoolCfg{Type: "number"},
		BlockInterval:  1000,
		BlockRecordDir: filepath.Join(dir, "record"),
		DAG: config.DAGCfg{
			EngineMode: engine, GhostdagK: 3, GhostdagConfirmDepth: 3,
			KnightWindowSize: 64, KnightMaxK: 8, KnightConfirmAlpha: 1.5, KnightConfirmMin: 2, KnightConfirmMax: 16,
			HybridCMin: 4, PowDifficultyBits: 6, DedupEnabled: true,
			QuotaMode: quota, QuotaThresholdT: 0.5, CommitteeMinSize: 4,
		},
	}
}

type cluster struct {
	h      *hub
	nodes  []*Node
	shards int64
	now    time.Time
	closed bool // set when a test already called closeAll on every node
}

func newCluster(t *testing.T, cfg config.ConsensusNodeCfg) *cluster {
	t.Helper()

	c := &cluster{h: newHub(), shards: cfg.ShardNum, now: time.Now()}
	topo := testTopo(cfg.ShardNum, cfg.NodeNum)

	for s := range cfg.ShardNum {
		for n := range cfg.NodeNum {
			lp := config.LocalParams{ShardID: s, NodeID: n}
			conn := network.NewConnHandler(&hubConn{h: c.h, self: nodetopo.NodeInfo{ShardID: s, NodeID: n}})

			node, err := NewNode(conn, topo, cfg, lp)
			require.NoError(t, err)

			c.nodes = append(c.nodes, node)
		}
	}

	for _, n := range c.nodes {
		n.beginEpoch(context.Background(), n.ep.cur, c.now)
	}

	t.Cleanup(func() {
		if c.closed {
			return
		}

		for _, n := range c.nodes {
			n.closeAll()
		}
	})

	return c
}

func (c *cluster) step() {
	c.h.advance()
	c.now = c.now.Add(executeInterval)
	for _, n := range c.nodes {
		n.step(context.Background(), c.now)
	}
}

func testTxs(t *testing.T, num int, shards int64) [][]transaction.Transaction {
	t.Helper()

	out := make([][]transaction.Transaction, shards)

	for i := range num {
		var s, r account.Address

		hs := sha256.Sum256(binary.BigEndian.AppendUint64([]byte("sender"), uint64(i)))
		hr := sha256.Sum256(binary.BigEndian.AppendUint64([]byte("recipient"), uint64(i)))
		copy(s[:], hs[:])
		copy(r[:], hr[:])

		tx := transaction.NewTransaction(s, r, big.NewInt(1), big.NewInt(0), uint64(i), time.Now())
		loc := partition.DefaultAccountLoc(s, shards)
		out[loc] = append(out[loc], *tx)
	}

	return out
}

// supervisorView decodes what the supervisor received.
type supervisorView struct {
	inner, r1, r2  map[string]int
	reportsByShard map[int64]int
	metrics        map[int64]message.DAGMetricReportMsg
}

func (c *cluster) collectSupervisor(t *testing.T, v *supervisorView) {
	t.Helper()

	for _, w := range c.h.drain(supervisorInfo) {
		switch w.GetMsgType() {
		case message.RelayBlockInfoMessageType:
			var b message.RelayBlockInfoMsg
			require.NoError(t, gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&b))

			v.reportsByShard[b.ShardID]++

			for _, tx := range b.InnerShardTxs {
				h, err := tx.Hash()
				require.NoError(t, err)

				v.inner[string(h)]++
			}

			for _, tx := range b.Relay1Txs {
				v.r1[string(tx.ROriginalHash)]++
			}

			for _, tx := range b.Relay2Txs {
				v.r2[string(tx.ROriginalHash)]++
			}
		case message.DAGMetricReportMessageType:
			var m message.DAGMetricReportMsg
			require.NoError(t, gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&m))

			v.metrics[m.ShardID] = m
		default:
			t.Fatalf("unexpected message to supervisor: %s", w.GetMsgType())
		}
	}
}

// workloadMaxSteps bounds runWorkload (cluster steps of executeInterval each).
var workloadMaxSteps = 600

// runWorkload injects txs to the shard leaders and steps until every tx is committed.
func runWorkload(t *testing.T, c *cluster, txNum int, needSnapshots int64) *supervisorView {
	t.Helper()

	for s, txs := range testTxs(t, txNum, c.shards) {
		w, err := message.WrapMsg(&message.ReceiveTxsMsg{Txs: txs})
		require.NoError(t, err)
		c.h.deliver(nodetopo.NodeInfo{ShardID: int64(s), NodeID: 0}, w)
	}

	v := &supervisorView{
		inner: map[string]int{}, r1: map[string]int{}, r2: map[string]int{},
		reportsByShard: map[int64]int{}, metrics: map[int64]message.DAGMetricReportMsg{},
	}

	committed := func() int {
		n := len(v.inner)
		for h := range v.r1 {
			if v.r2[h] > 0 {
				n++
			}
		}

		return n
	}

	for i := 0; i < workloadMaxSteps && (committed() < txNum || c.minSnapshots() < needSnapshots); i++ {
		c.step()
		c.collectSupervisor(t, v)
	}

	require.Equal(t, txNum, committed(), "all txs committed")

	for h, cnt := range v.inner {
		require.Equal(t, 1, cnt, "inner tx %x reported once", h[:4])
	}

	for h, cnt := range v.r1 {
		require.Equal(t, 1, cnt, "relay1 tx %x reported once", h[:4])
		require.Equal(t, 1, v.r2[h], "relay2 tx %x reported once", h[:4])
	}

	return v
}

func (c *cluster) minSnapshots() int64 {
	m := int64(-1)
	for _, n := range c.nodes {
		if m < 0 || n.ep.snapshots < m {
			m = n.ep.snapshots
		}
	}

	return m
}

func TestNewNodeFailClosed(t *testing.T) {
	topo := testTopo(2, 4)
	conn := network.NewConnHandler(&hubConn{h: newHub()})

	t.Run("strict_lt_half with two shards returns ErrStrictQuotaInfeasible", func(t *testing.T) {
		cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 2, 4, config.QuotaModeStrictLtHalf)

		_, err := NewNode(conn, topo, cfg, config.LocalParams{})
		require.ErrorIs(t, err, election.ErrStrictQuotaInfeasible)

		var qe *election.QuotaError
		require.True(t, errors.As(err, &qe))
		require.Equal(t, 2, qe.Diagnostics.ActiveShards)
	})

	t.Run("balanced mode with four shards returns ErrBalancedSplitInfeasible", func(t *testing.T) {
		cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 4, 4, config.QuotaModeTwoShardBalancedLeHalf)

		_, err := NewNode(conn, testTopo(4, 4), cfg, config.LocalParams{})
		require.ErrorIs(t, err, election.ErrBalancedSplitInfeasible)
	})

	t.Run("balanced mode with two shards is accepted", func(t *testing.T) {
		cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 2, 4, config.QuotaModeTwoShardBalancedLeHalf)

		n, err := NewNode(conn, topo, cfg, config.LocalParams{ShardID: 1, NodeID: 3})
		require.NoError(t, err)
		require.Equal(t, []int{2, 2}, n.ep.cur.quota.Quotas)
		require.InDelta(t, 0.5, maxShardSeatRatio(n.ep.cur.quota), 1e-9)
		n.closeAll()
	})

	t.Run("engine mode must match the consensus type", func(t *testing.T) {
		cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 2, 4, config.QuotaModeTwoShardBalancedLeHalf)
		cfg.DAG.EngineMode = config.DAGEngineModeDAGKnight

		_, err := NewNode(conn, topo, cfg, config.LocalParams{})
		require.ErrorIs(t, err, ErrInvalidDAGConfig)
	})

	t.Run("non dual-layer consensus type is rejected", func(t *testing.T) {
		cfg := testCfg(t, config.StaticRelayConsensus, 2, 4, config.QuotaModeTwoShardBalancedLeHalf)

		_, err := NewNode(conn, topo, cfg, config.LocalParams{})
		require.ErrorIs(t, err, ErrInvalidDAGConfig)
	})
}

func TestDualLayerEndToEnd(t *testing.T) {
	t.Run("dagknight strict quota 3x3 (PoA micro-shards) commits every tx exactly once", func(t *testing.T) {
		cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 3, 3, config.QuotaModeStrictLtHalf)
		c := newCluster(t, cfg)

		v := runWorkload(t, c, 240, 1)

		for s := range int64(3) {
			require.Positive(t, v.reportsByShard[s], "shard %d reported", s)
		}

		q := c.nodes[0].ep.cur.quota
		for _, l := range q.Quotas {
			require.Less(t, 2*l, q.Total, "strict L_i < L/2")
		}

		// Every node agrees on the finalized epoch-0 snapshot root.
		first := c.nodes[0].ep.lastRoot
		require.NotNil(t, first)

		for _, n := range c.nodes {
			require.Positive(t, n.ep.snapshots)
			require.Positive(t, n.stats.poaBlocks+boolToInt(!n.isActiveMiner()))
			require.Zero(t, n.stats.powBlocks, "3 active nodes < c_min=4 seal with PoA")
		}

		for _, m := range v.metrics {
			require.Equal(t, string(election.QuotaModeStrictLtHalf), m.QuotaMode)
			require.Zero(t, m.DuplicateTxs, "dedup enabled packs disjoint txs")
		}
	})

	t.Run("ghostdag balanced 2x4 (PoW) with faulty committee primary recovers via view change", func(t *testing.T) {
		cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 2, 4, config.QuotaModeTwoShardBalancedLeHalf)
		cfg.DAG.FaultyCommitteeNodes = 1
		c := newCluster(t, cfg)

		runWorkload(t, c, 160, 1)

		for _, n := range c.nodes {
			require.Positive(t, n.ep.snapshots)
			require.GreaterOrEqual(t, n.ep.viewChanges, int64(1), "epoch-0 root finalized after a view change")
			require.Zero(t, n.stats.poaBlocks, "4 active nodes >= c_min=4 seal with PoW")
		}
	})

	t.Run("dedup disabled packs duplicates but executes each tx once; equivocating org revoked", func(t *testing.T) {
		cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 4, 4, config.QuotaModePaper)
		cfg.DAG.DedupEnabled = false
		cfg.DAG.EquivocatingCommitteeNodes = 1 // the organization of shard 0 is malicious
		c := newCluster(t, cfg)

		runWorkload(t, c, 120, 2)

		for range 40 {
			c.step()
		}

		var dups uint64
		for _, n := range c.nodes {
			dups += n.filter.DuplicateTxCount
			require.True(t, n.ids.ca.IsRevoked(orgIDOf(0), 0, 0), "organization of shard 0 revoked on evidence")
		}

		require.Positive(t, dups)

		// The next committee is elected without the revoked organization: [0,2,2,2] (D2).
		inst := c.nodes[4].ep.cur
		require.True(t, inst.active)
		require.Equal(t, []int{0, 2, 2, 2}, inst.quota.Quotas)

		for _, mem := range inst.members {
			require.NotEqual(t, int64(0), mem.ShardID)
		}

		// After the revocation the committee keeps finalizing snapshots although the isolated
		// coordinator still reports roots: its shard contributes a zero root and cut.
		before := c.minSnapshots()
		for range 200 {
			c.step()
		}

		require.GreaterOrEqual(t, c.minSnapshots(), before+2, "snapshots continue after the revocation")

		for s := int64(1); s < 4; s++ {
			require.False(t, c.nodes[4].ids.ca.IsRevoked(orgIDOf(s), -1, -1), "honest organization %d not revoked", s)
		}

		// Honest coordinators do not wait for the isolated organization's deductions (they would never
		// be authorized): they become idle, so the run can end.
		for s := int64(1); s < 4; s++ {
			coord := c.nodes[s*4]
			require.Empty(t, coord.cross.contents, "shard %d holds no unauthorizable contents", s)
			require.False(t, coord.crossBusy(), "shard %d coordinator idle", s)
		}

		for _, n := range c.nodes {
			b := n.ep.lastRoot
			require.NotNil(t, b)
			require.Equal(t, [32]byte{}, b.ShardRoots[0], "revoked shard: zero root")
			require.Equal(t, [32]byte{}, b.ShardCuts[0], "revoked shard: zero cut")
		}
	})
}

func TestPaperElection(t *testing.T) {
	cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 4, 4, config.QuotaModePaper)
	c := newCluster(t, cfg)

	for range 30 {
		c.step()
	}

	ref := c.nodes[0].ep.cur
	require.True(t, ref.active, "epoch-0 committee elected over the network")
	require.Equal(t, []int{1, 1, 1, 1}, ref.quota.Quotas)
	require.Len(t, ref.members, 4)

	seats := 0

	for _, n := range c.nodes {
		inst := n.ep.cur
		require.Equal(t, ref.members, inst.members, "every node forms the same committee")

		if inst.seat >= 0 {
			seats++
			require.NotNil(t, inst.replica)
			// Leader certificates are issued by the organization and valid for this epoch only.
			cert := inst.com.Members[inst.seat]
			require.NotNil(t, cert.Issuer)
			require.NoError(t, n.ids.ca.VerifyCert(cert, 0))
			require.Error(t, n.ids.ca.VerifyCert(cert, 1))
		}
	}

	require.Equal(t, 4, seats)

	for s, msgs := range map[string]int{
		message.ElectionShareMessageType:   16 * 3,
		message.ElectionLotteryMessageType: 16 * 3,
	} {
		require.GreaterOrEqual(t, c.h.sent[s], msgs, "%s exchanged over the network", s)
	}
}

func TestCrossViaCommittee(t *testing.T) {
	for _, tc := range []struct {
		name   string
		shards int64
		silent int
	}{
		{"ghostdag 2x4 poisson", 2, 0},
		{"ghostdag 4x4 poisson", 4, 0},
		{"ghostdag 4x4 poisson, silent first primary", 4, 1},
	} {
		t.Run(tc.name+": hashes through the root chain, each credit once", func(t *testing.T) {
			cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, tc.shards, 4, config.QuotaModePaper)
			cfg.DAG.BlockTiming = "poisson"
			cfg.DAG.CrossViaCommittee = true
			cfg.DAG.FaultyCommitteeNodes = tc.silent
			c := newCluster(t, cfg)

			v := runWorkload(t, c, 400, 2)
			for range 80 {
				c.step()
				c.collectSupervisor(t, v)
			}

			require.NotEmpty(t, v.r1, "workload has cross-shard txs")

			var authorized, credited, regular int64

			for _, n := range c.nodes {
				if n.isCoordinator() {
					authorized += n.cross.authorizedTxs
					credited += n.cross.creditedTxs
					require.Empty(t, n.cross.unacked)
					require.Empty(t, n.cross.contents)
					require.Positive(t, n.anchor.txs)
				}

				regular = max(regular, n.cross.regularBlocks)
			}

			require.Equal(t, int64(len(v.r1)), authorized, "every deduction authorized once")

			// Committee BFT destination finality: one record per cross tx, only for authorized
			// credits, create <= authorization <= inclusion in a destination DAG block.
			finals := map[string]int{}

			for _, n := range c.nodes {
				if !n.isCoordinator() {
					require.Empty(t, n.cross.finality)
					continue
				}

				for _, f := range n.cross.finality {
					finals[string(f.hash[:])]++
					require.LessOrEqual(t, f.createNs, f.authNs)
					require.LessOrEqual(t, f.authNs, f.includeNs)
				}
			}

			require.Len(t, finals, len(v.r1), "every cross tx reaches destination finality")

			for h, cnt := range finals {
				require.Equal(t, 1, cnt)
				require.Equal(t, 1, v.r2[h], "finality only for credits that were executed once")
			}
			require.Equal(t, int64(len(v.r1)), credited, "every credit executed once")
			require.Positive(t, regular, "regular root-chain blocks decided")

			if tc.silent > 0 {
				var views int64
				for _, n := range c.nodes {
					views = max(views, n.ep.viewChanges)
				}

				require.Positive(t, views, "the silent primary was replaced")
			}

			// Every snapshot B_H^e extends the epoch's chain of regular blocks.
			for _, n := range c.nodes {
				if b := n.ep.lastRoot; b != nil {
					require.Equal(t, committee.KindSnapshot, b.Kind)
					require.Equal(t, b.PrevHash, b.CrossShardDigest)
				}
			}

			for _, n := range c.nodes {
				require.Equal(t, c.nodes[n.lp.ShardID*4].ledger.rootHistory, n.ledger.rootHistory)
			}
		})
	}
}

func TestPoissonSeed(t *testing.T) {
	cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 4, 4, config.QuotaModePaper)
	cfg.DAG.PoissonSeed = 20261214
	a := Node{cfg: cfg, shard: &shardState{}, lp: config.LocalParams{ShardID: 1, NodeID: 2}}
	b := Node{cfg: cfg, shard: &shardState{}, lp: a.lp}
	c := Node{cfg: cfg, shard: &shardState{}, lp: config.LocalParams{ShardID: 2, NodeID: 2}}
	const mean = float64(time.Second)
	var gapsA, gapsC []time.Duration
	for range 12 {
		gap := a.poissonGap(mean)
		require.Equal(t, gap, b.poissonGap(mean))
		gapsA = append(gapsA, gap)
		gapsC = append(gapsC, c.poissonGap(mean))
	}
	require.NotEqual(t, gapsA, gapsC)
}

// TestCrossBatchReferences: root-chain blocks carry batch references only. Committee members that
// missed a batch (its first push is lost) fetch it on demand, verify it against the referenced digest
// and only then vote; destination coordinators credit exactly their slices; with a silent primary the
// view change re-proposes references; state roots stay identical in every shard.
func TestCrossBatchReferences(t *testing.T) {
	for _, tc := range []struct {
		name    string
		silent  int
		compact bool
	}{
		{"4x4, first push of every batch lost at shards 1 and 3", 0, false},
		{"4x4, lost pushes and a silent first primary (view change)", 1, false},
		{"4x4, compact lost pushes", 0, true},
		{"4x4, compact lost pushes and a silent first primary", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 4, 4, config.QuotaModePaper)
			cfg.DAG.BlockTiming = "poisson"
			cfg.DAG.CrossViaCommittee = true
			cfg.DAG.CrossTrafficDiagnostics = true
			cfg.DAG.CompactCrossReport = tc.compact
			cfg.DAG.FaultyCommitteeNodes = tc.silent
			c := newCluster(t, cfg)

			type obs struct {
				typ     string
				dest    nodetopo.NodeInfo
				payload []byte
			}

			var observed []obs

			seen := map[[32]byte]bool{}
			c.h.drop = func(dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) bool {
				if msg.GetMsgType() == message.CommitteeDecisionMessageType {
					observed = append(observed, obs{msg.GetMsgType(), dest, msg.GetPayload()})
				}

				if msg.GetMsgType() != message.CrossReportMessageType || dest.ShardID%2 == 0 {
					return false
				}

				var report message.CrossReportMsg
				require.NoError(t, gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&report))
				if !report.TraceInitial {
					return false
				}
				header, err := decodeBatch(report.Envelope)
				require.NoError(t, err)
				digest := header.Digest()
				k := sha256.Sum256(append(binary.BigEndian.AppendUint64(nil, uint64(dest.ShardID*100+dest.NodeID)),
					digest[:]...))
				first := !seen[k]
				seen[k] = true

				return first // the first copy is lost, a fetched copy gets through
			}

			v := runWorkload(t, c, 400, 2)
			for range 80 {
				c.step()
				c.collectSupervisor(t, v)
			}

			require.NotEmpty(t, v.r1)
			require.Positive(t, c.h.dropped, "batch pushes were lost")

			var authorized, credited, fetched int64

			for _, n := range c.nodes {
				fetched += n.cross.fetchedBatches
				require.Positive(t, n.ep.cur.epoch, "the workload crossed a committee epoch")

				if n.isCoordinator() {
					authorized += n.cross.authorizedTxs
					credited += n.cross.creditedTxs
					require.Empty(t, n.cross.unacked)
					require.Empty(t, n.cross.contents)
					require.Empty(t, n.cross.authorized, "every authorization credited")
				}

				require.Empty(t, n.cross.pendingRoutes)
			}

			require.Positive(t, fetched, "members fetched the batches they missed")
			require.Equal(t, int64(len(v.r1)), authorized, "every deduction authorized once")
			require.Equal(t, int64(len(v.r1)), credited, "every credit executed once")

			if tc.silent > 0 {
				var views int64
				for _, n := range c.nodes {
					views = max(views, n.ep.viewChanges)
				}

				require.Positive(t, views, "the silent primary was replaced")
			}

			for _, n := range c.nodes {
				require.Equal(t, c.nodes[n.lp.ShardID*4].ledger.rootHistory, n.ledger.rootHistory,
					"state roots of shard %d agree", n.lp.ShardID)
			}

			// Hash entries reach the committee once per member (CrossReport); proposals and decisions
			// only carry references, so they stay small.
			// Hash entries reach the committee only in CrossReport batches: proposals and blocks carry
			// BatchRef only (by type); a routed decision carries slices only to a destination
			// coordinator and only of that coordinator's shard, each matching a referenced batch.
			sliced := 0

			for _, w := range observed {
				if w.typ != message.CommitteeDecisionMessageType {
					continue
				}

				var dm message.CommitteeDecisionMsg
				require.NoError(t, gob.NewDecoder(bytes.NewReader(w.payload)).Decode(&dm))

				var cm committee.CommitteeMsg
				require.NoError(t, gob.NewDecoder(bytes.NewReader(dm.Envelope)).Decode(&cm))

				if len(cm.Slices) == 0 {
					continue
				}

				require.Equal(t, int64(0), w.dest.NodeID, "slices sent to a non-coordinator")
				refs := map[[2]uint64]committee.BatchRef{}

				for _, r := range cm.Block.Refs {
					refs[[2]uint64{uint64(r.SrcShard), r.ID}] = r
				}

				for i := range cm.Slices {
					sl := &cm.Slices[i]
					require.Equal(t, w.dest.ShardID, sl.Dst, "a coordinator only gets its own shard's entries")
					require.NoError(t, sl.Verify(refs[[2]uint64{uint64(sl.SrcShard), sl.ID}]))
					sliced += len(sl.Entries)
				}
			}

			require.Positive(t, sliced, "destination coordinators receive their slices")
		})
	}
}

// TestCompactBlockRelay: DAG blocks travel as header + tx hashes; receivers rebuild them from their
// pools, fetch what they lack, reject fetched txs that do not match the listed hashes, and still verify
// every block (tx root) before insertion. All txs commit once and state roots agree.
func TestCompactBlockRelay(t *testing.T) {
	for _, tc := range []struct {
		name          string
		loseForwards  bool
		tamperReplies bool
	}{
		{"2x4 relay committee, all txs known locally", false, false},
		{"2x4, forwarded txs lost at node 2 of every shard (fetched by index)", true, false},
		{"2x4, lost forwards and tampered first replies (rejected, refetched)", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 2, 4, config.QuotaModePaper)
			cfg.DAG.BlockTiming = "poisson"
			cfg.DAG.CrossViaCommittee = true
			cfg.DAG.CompressTxForward = true
			cfg.DAG.CrossTrafficDiagnostics = true
			cfg.DAG.PoissonSeed = 20261214
			c := newCluster(t, cfg)

			tampered := map[nodetopo.NodeInfo]bool{}
			c.h.drop = func(dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) bool {
				switch msg.GetMsgType() {
				case message.ReceiveTxsMessageType:
					return tc.loseForwards && dest.NodeID == 2
				case message.DAGTxRespMessageType:
					if !tc.tamperReplies || tampered[dest] {
						return false
					}

					tampered[dest] = true

					var r message.DAGTxRespMsg
					require.NoError(t, gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&r))

					for i := range r.Txs {
						r.Txs[i].Value = big.NewInt(1 << 40) // a different tx: its hash no longer matches
					}

					w, err := message.WrapMsg(&r)
					require.NoError(t, err)

					c.h.inboxes[dest] = append(c.h.inboxes[dest], w)

					return true
				}

				return false
			}

			v := runWorkload(t, c, 400, 2)
			for range 40 {
				c.step()
				c.collectSupervisor(t, v)
			}

			var in, local, fetched, saved int64

			for _, n := range c.nodes {
				in += n.compact.txsIn
				saved += n.out.diagnostics.forwardSaved
				local += n.compact.txsLocal
				fetched += n.compact.txsFetched

				require.Empty(t, n.compact.partial, "no block left half-built")
				require.Zero(t, n.stats.rejectedBlocks, "rebuilt blocks verify")
				require.Equal(t, c.nodes[n.lp.ShardID*4].ledger.rootHistory, n.ledger.rootHistory)
			}

			require.Positive(t, saved, "cluster used forward compression")
			require.Positive(t, in, "blocks were relayed compactly")

			if tc.loseForwards {
				require.Positive(t, fetched, "a node without the forwarded txs fetched them")
			} else {
				require.Zero(t, fetched)
				require.Equal(t, in, local, "every tx rebuilt from the local pool")
			}

			if tc.tamperReplies {
				require.NotEmpty(t, tampered)
			}

			// Gossip carries 32-byte hashes, not tx bodies.
			require.Less(t, c.h.bytes[message.DAGBlockGossipMessageType], int(in)*64+c.h.sent[message.DAGBlockGossipMessageType]*4096)
		})
	}
}

// TestOwnerRouting: the coordinator sends each tx only to its owner miner, owners pack their own txs
// and their blocks carry the bodies; when an owner never gets its txs the coordinator packs them after
// the stale delay. Every tx commits once, state roots agree; switching routing off floods again.
func TestOwnerRouting(t *testing.T) {
	for _, tc := range []struct {
		name       string
		routing    bool
		loseToNode int64 // routed txs to this node are lost (-1: none)
	}{
		{"routing on", true, -1},
		{"routing on, owner 2 never receives its txs (coordinator fallback)", true, 2},
		{"routing off (flood ablation)", false, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 2, 4, config.QuotaModePaper)
			cfg.DAG.BlockTiming = "poisson"
			cfg.DAG.CrossViaCommittee = true
			cfg.DAG.OwnerRouting = tc.routing
			cfg.DAG.OwnerRouteStaleIntervals = 2
			c := newCluster(t, cfg)

			received := map[nodetopo.NodeInfo]int{}
			c.h.drop = func(dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) bool {
				if msg.GetMsgType() != message.ReceiveTxsMessageType || dest.NodeID == 0 {
					return false
				}

				var rt message.ReceiveTxsMsg
				require.NoError(t, gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&rt))

				for i := range rt.Txs {
					h, err := txHash32(&rt.Txs[i])
					require.NoError(t, err)

					if tc.routing {
						require.Equal(t, int(dest.NodeID), int(binary.BigEndian.Uint64(h[:8])%4),
							"a routed tx goes to its owner only")
					}
				}

				received[dest] += len(rt.Txs)

				return dest.NodeID == tc.loseToNode
			}

			v := runWorkload(t, c, 400, 2)
			for range 40 {
				c.step()
				c.collectSupervisor(t, v)
			}

			var routed, dups int64

			for _, n := range c.nodes {
				routed += n.shard.routedCnt
				dups += int64(n.filter.DuplicateTxCount)
				require.Equal(t, c.nodes[n.lp.ShardID*4].ledger.rootHistory, n.ledger.rootHistory)
				require.Zero(t, n.stats.rejectedBlocks)
			}

			total := 0
			for _, x := range received {
				total += x
			}

			if tc.routing {
				require.Positive(t, routed)
				require.Equal(t, int(routed), total, "each tx forwarded once, to one owner")
			} else {
				require.Zero(t, routed)
				require.Greater(t, total, 2*len(v.inner), "flooding sends each tx to every sibling")
			}

			t.Logf("forwarded tx copies=%d, duplicate packed txs=%d", total, dups)
		})
	}
}

// TestDelayedBlocksKeepLedgersConsistent is the regression test of the 2x16 committee stall: blocks
// reached some miners tens of seconds late (far beyond the Delta = 100 ms behind k), confirmation at a
// fixed depth was overturned, ledgers diverged and the committee rightly refused the shard roots. With
// k derived from a Delta that covers the actual delay, miners that receive every block up to ~1 s late
// still confirm the same order: identical ledger histories in every shard and every tx committed once.
func TestDelayedBlocksKeepLedgersConsistent(t *testing.T) {
	for _, tc := range []struct {
		name     string
		routing  bool
		extraLag int  // additional steps (0.1 s each) of delay
		strict   bool // provisional ledger histories must be identical too
	}{
		{"flood + compact, 0.5-1 s late", false, 0, true},
		{"owner routing, 0.5-1 s late", true, 0, true},
		{"flood + compact, 3-4 s late", false, 27, false},
		{"owner routing, 3-4 s late", true, 27, false},
	} {
		routing := tc.routing
		t.Run(tc.name, func(t *testing.T) {
			cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 2, 8, config.QuotaModePaper)
			cfg.DAG.BlockTiming = "poisson"
			cfg.DAG.CrossViaCommittee = true
			cfg.DAG.AutoParams = true
			cfg.DAG.DelayBoundMs = 1000
			cfg.DAG.FixedConfirmDepth = 5
			cfg.DAG.OwnerRouting = routing
			c := newCluster(t, cfg)

			slow := map[int64]bool{2: true, 5: true, 7: true}
			c.h.delay = func(dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) int {
				if msg.GetMsgType() == message.DAGBlockGossipMessageType && slow[dest.NodeID] {
					return 3 + int(dest.NodeID) + tc.extraLag
				}

				return 0
			}

			// Every tx commits once and the committee keeps finalizing epoch snapshots (it never locks on
			// an intermediate root that only some nodes passed through). With 3-4 s delays a member may
			// have to wait for a later reproducible cut, so the run gets more simulated time.
			if tc.extraLag > 0 {
				workloadMaxSteps = 1500
				defer func() { workloadMaxSteps = 600 }()
			}

			v := runWorkload(t, c, 600, 3)
			for range 80 {
				c.step()
				c.collectSupervisor(t, v)
			}

			require.GreaterOrEqual(t, c.minSnapshots(), int64(3))

			diverged := 0
			for _, n := range c.nodes {
				if !slices.Equal(c.nodes[n.lp.ShardID*8].ledger.rootHistory, n.ledger.rootHistory) {
					diverged++
				}
			}

			t.Logf("nodes whose intermediate ledger roots differed from their coordinator's: %d", diverged)

			for _, n := range c.nodes {
				ref := c.nodes[n.lp.ShardID*8]

				if tc.strict {
					require.Equal(t, ref.ledger.rootHistory, n.ledger.rootHistory,
						"shard %d node %d ledger history", n.lp.ShardID, n.lp.NodeID)
				}

				// Clean cuts reproduce the same root on every node; the final states agree.
				common := 0
				for cut, cr := range n.ledger.cutRoots {
					if rc, ok := ref.ledger.cutRoots[cut]; ok {
						require.Equal(t, rc.root, cr.root, "shard %d node %d cut %x", n.lp.ShardID, n.lp.NodeID, cut[:4])
						common++
					}
				}

				require.Positive(t, common, "shard %d node %d shares clean cuts with its coordinator", n.lp.ShardID, n.lp.NodeID)
				require.Equal(t, ref.bc.GetCurHeader().StateRoot, n.bc.GetCurHeader().StateRoot,
					"shard %d node %d final state", n.lp.ShardID, n.lp.NodeID)
			}
		})
	}
}

// TestProposalBackpressureAndAdaptiveRouting: a miner whose blocks to a sibling are still queued beyond
// proposeLaneLimit skips its proposal; owner routing is active only from OwnerRoutingMinNodes miners.
func TestProposalBackpressureAndAdaptiveRouting(t *testing.T) {
	cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 2, 4, config.QuotaModePaper)
	cfg.DAG.OwnerRouting = true
	cfg.DAG.OwnerRoutingMinNodes = 8
	cfg.DAG.BlockTiming = "poisson"
	c := newCluster(t, cfg)
	n := c.nodes[1]

	require.False(t, n.routing(), "4 miners < 8: flood with compact relay")

	n.cfg.DAG.OwnerRoutingMinNodes = 4
	require.True(t, n.routing(), "4 miners >= 4: owner routing")

	n.cfg.DAG.OwnerRouting = false
	require.False(t, n.routing(), "forced off")

	sc := &slowConn{got: map[nodetopo.NodeInfo][]string{}, delay: 200 * time.Millisecond}
	n.outbox = newOutboxes(network.NewConnHandler(sc))

	require.False(t, n.propagationBacklogged())

	payload := make([]byte, 1<<20)
	sib := nodetopo.NodeInfo{ShardID: n.lp.ShardID, NodeID: 2}

	for range 10 {
		n.outbox.send(sib, &rpcserver.WrappedMsg{MsgType: message.DAGBlockGossipMessageType, Payload: payload})
	}

	require.True(t, n.propagationBacklogged(), "10 MB queued to a sibling")

	n.shard.nextAt = c.now.Add(-time.Second) // a PoW proposal is due
	require.NoError(t, n.maybePropose(context.Background(), c.now))
	require.Equal(t, int64(1), n.shard.skippedProposals, "the due proposal was skipped")
}

func TestEngineWiring(t *testing.T) {
	t.Run("auto params derive k and the confirmation depth", func(t *testing.T) {
		cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 2, 4, config.QuotaModePaper)
		cfg.BlockInterval = 2000
		cfg.DAG.AutoParams = true

		e, _, err := newEngine(cfg)
		require.NoError(t, err)

		g, ok := e.(*ghostdag.Engine)
		require.True(t, ok)
		require.Equal(t, uint64(2), g.Config().K)
		require.Equal(t, uint64(13), g.Config().ConfirmDepth)
	})

	t.Run("knight_majority_ratio: 0 falls back to 0.90, explicit value is passed through", func(t *testing.T) {
		cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 3, 4, config.QuotaModeStrictLtHalf)

		e, _, err := newEngine(cfg)
		require.NoError(t, err)
		require.InDelta(t, 0.90, e.(*dagknight.Engine).Config().MajorityRatio, 1e-12)

		cfg.DAG.KnightMajorityRatio = 0.8
		e, _, err = newEngine(cfg)
		require.NoError(t, err)
		require.InDelta(t, 0.8, e.(*dagknight.Engine).Config().MajorityRatio, 1e-12)
	})

	t.Run("invalid ratio or batch size fails closed", func(t *testing.T) {
		cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 3, 4, config.QuotaModeStrictLtHalf)
		cfg.DAG.KnightMajorityRatio = 1.5
		_, err := normalizeDAGCfg(cfg)
		require.ErrorIs(t, err, ErrInvalidDAGConfig)

		cfg.DAG.KnightMajorityRatio = 0.9
		cfg.DAG.LedgerBatchBlocks = -1
		_, err = normalizeDAGCfg(cfg)
		require.ErrorIs(t, err, ErrInvalidDAGConfig)
	})
}

func TestDeterministicLedgerBatching(t *testing.T) {
	t.Run("auto batch size is max(1, active/2)", func(t *testing.T) {
		require.Equal(t, 1, ledgerBatchBlocks(0, 1))
		require.Equal(t, 1, ledgerBatchBlocks(0, 3))
		require.Equal(t, 2, ledgerBatchBlocks(0, 4))
		require.Equal(t, 8, ledgerBatchBlocks(0, 16))
		require.Equal(t, 4, ledgerBatchBlocks(4, 16))
	})

	t.Run("3x4 PoW with ledger_batch_blocks=4: identical StateRoot history, no view change, at most once", func(t *testing.T) {
		cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 3, 4, config.QuotaModeStrictLtHalf)
		cfg.DAG.LedgerBatchBlocks = 4
		cfg.BlockSizeLimit = 30 // small limit so that full-block cuts happen between checkpoints
		cfg.BlockchainCfg.BlockSizeLimit = 30
		c := newCluster(t, cfg)

		const txNum = 600

		runWorkload(t, c, txNum, 1)

		// Let every node drain its confirmed DAG up to the next checkpoint.
		for range 60 {
			c.step()
		}

		byShard := map[int64][]*Node{}
		for _, n := range c.nodes {
			require.Equal(t, 4, n.batchBlocks)
			byShard[n.lp.ShardID] = append(byShard[n.lp.ShardID], n)
		}

		executed := 0

		for s, nodes := range byShard {
			ref := nodes[0].ledger
			require.NotEmpty(t, ref.rootHistory, "shard %d committed tx ledger blocks", s)
			require.Less(t, ref.txLedgerBlocks, ref.confirmedDAG, "shard %d batches several DAG blocks per ledger block", s)

			for _, n := range nodes {
				l := n.ledger
				require.Empty(t, l.pendingTxs, "shard %d node %d drained", s, n.lp.NodeID)
				require.Equal(t, ref.rootHistory, l.rootHistory, "shard %d node %d StateRoot sequence", s, n.lp.NodeID)
				require.Equal(t, ref.txLedgerBlocks, l.txLedgerBlocks)
				require.Equal(t, len(ref.executed), len(l.executed), "same executed tx set size")
				require.Zero(t, n.ep.viewChanges, "fault-free run has no committee view change")
				require.Positive(t, n.ep.snapshots)
			}

			executed += len(ref.executed)
		}

		// Inner txs execute once in their shard; cross-shard txs execute once per stage (relay1 + relay2).
		require.GreaterOrEqual(t, executed, txNum)
		require.LessOrEqual(t, executed, 2*txNum)
	})
}

func TestSelectTxsAndOrphans(t *testing.T) {
	cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 3, 3, config.QuotaModeStrictLtHalf)
	c := newCluster(t, cfg)
	a, b := c.nodes[0], c.nodes[1] // shard 0 nodes 0 and 1

	t.Run("txs carried by a received block leave the pool, also when forwarded late", func(t *testing.T) {
		ctx := context.Background()
		txs := testTxs(t, 60, 1)[0]
		require.NoError(t, a.txPool.AddTxs(txs))
		require.NoError(t, b.txPool.AddTxs(txs[:40]))
		require.NoError(t, a.ingestTxPool())
		require.NoError(t, b.ingestTxPool())

		// No partition by owner: before any block is seen both miners pick the queue head.
		require.Len(t, a.selectTxs(c.now), 60)
		require.Len(t, b.selectTxs(c.now), 40)

		blk, err := a.buildAndSeal(ctx, a.selectTxs(c.now), c.now)
		require.NoError(t, err)
		require.NoError(t, a.insertBlock(ctx, blk, nodetopo.NodeInfo{NodeID: 0}))
		require.NoError(t, b.insertBlock(ctx, blk, nodetopo.NodeInfo{NodeID: 0}))
		require.Empty(t, a.selectTxs(c.now))
		require.Empty(t, b.selectTxs(c.now))

		require.NoError(t, b.txPool.AddTxs(txs[40:]))
		require.NoError(t, b.ingestTxPool())
		require.Empty(t, b.selectTxs(c.now))
	})

	t.Run("owner packing: disjoint picks, anyone packs after the stale delay", func(t *testing.T) {
		cfg2 := testCfg(t, config.DualGHOSTDAGRelayConsensus, 3, 3, config.QuotaModeStrictLtHalf)
		cfg2.DAG.OwnerPacking = true
		c2 := newCluster(t, cfg2)
		x, y := c2.nodes[0], c2.nodes[1]

		txs := testTxs(t, 90, 1)[0]
		require.NoError(t, x.txPool.AddTxs(txs))
		require.NoError(t, y.txPool.AddTxs(txs))
		require.NoError(t, x.ingestTxPool())
		require.NoError(t, y.ingestTxPool())

		px, py := x.selectTxs(c2.now), y.selectTxs(c2.now)
		require.NotEmpty(t, px)
		require.NotEmpty(t, py)

		seen := map[[32]byte]bool{}
		for _, p := range append(px, py...) {
			require.False(t, seen[p.hash], "owners pack disjoint txs")
			seen[p.hash] = true
		}

		late := time.Now().Add(time.Duration(cfg2.BlockInterval+1) * time.Millisecond)
		require.Len(t, x.selectTxs(late), 90)
	})

	t.Run("out-of-order block is buffered as orphan and drained when its parent arrives", func(t *testing.T) {
		ctx := context.Background()
		parent, err := a.buildAndSeal(ctx, nil, c.now)
		require.NoError(t, err)
		require.NoError(t, a.insertBlock(ctx, parent, nodetopo.NodeInfo{NodeID: 0}))

		child, err := a.buildAndSeal(ctx, nil, c.now.Add(time.Second))
		require.NoError(t, err)

		require.NoError(t, b.insertBlock(ctx, child, nodetopo.NodeInfo{NodeID: 0}))
		require.Len(t, b.shard.orphans, 1)
		require.False(t, b.engine.HasBlock(child.BlockHash))

		require.NoError(t, b.insertBlock(ctx, parent, nodetopo.NodeInfo{NodeID: 0}))
		require.Empty(t, b.shard.orphans)
		require.True(t, b.engine.HasBlock(child.BlockHash))
	})

	t.Run("tampered block is rejected", func(t *testing.T) {
		ctx := context.Background()
		blk, err := a.buildAndSeal(ctx, nil, c.now.Add(2*time.Second))
		require.NoError(t, err)

		blk.Block.BlueScore++
		require.Error(t, b.insertBlock(ctx, blk, nodetopo.NodeInfo{NodeID: 0}))
	})
}

func boolToInt(b bool) int64 {
	if b {
		return 1
	}

	return 0
}

func TestProposalPhasing(t *testing.T) {
	t.Run("PoW miners are evenly phased across the block interval", func(t *testing.T) {
		cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 3, 4, config.QuotaModeStrictLtHalf)
		c := newCluster(t, cfg)
		shard0 := c.nodes[:4]

		interval := time.Duration(cfg.BlockInterval) * time.Millisecond
		for i, n := range shard0 {
			require.Equal(t, hybrid.ModePoW, n.sw.Mode(n.activeNodes))
			require.Equal(t, time.Duration(i)*interval/4, n.phaseOffset())
		}

		// Walk one interval in 1 ms steps: every miner's slot advances exactly once, at its own phase.
		base := time.UnixMilli(1_700_000_000_000) // aligned to a whole interval
		for i, n := range shard0 {
			before := n.slotAt(base.Add(n.phaseOffset() - time.Millisecond))
			at := n.slotAt(base.Add(n.phaseOffset()))
			require.Equal(t, before+1, at, "miner %d slot advances at its phase", i)
			require.Equal(t, at, n.slotAt(base.Add(n.phaseOffset()+interval-time.Millisecond)))
		}
	})

	t.Run("PoA micro-shard round robin never shares a sub-slot", func(t *testing.T) {
		cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 3, 3, config.QuotaModeStrictLtHalf)
		c := newCluster(t, cfg)
		shard0 := c.nodes[:3]

		owner := map[uint64]int{}
		start := time.UnixMilli(1_700_000_000_000)

		for step := time.Duration(0); step < 5*time.Second; step += 10 * time.Millisecond {
			now := start.Add(step)

			for i, n := range shard0 {
				require.Equal(t, hybrid.ModePoA, n.sw.Mode(n.activeNodes))

				g := n.globalSlot(now)
				require.Equal(t, uint64(i), g%3, "sub-slot residue is the miner index")

				if o, ok := owner[g]; ok {
					require.Equal(t, i, o, "sub-slot %d owned by one miner only", g)
				}

				owner[g] = i
			}
		}

		// Sealing at its own sub-slot is accepted by the PoA leader check.
		_, err := shard0[1].buildAndSeal(context.Background(), nil, start)
		require.NoError(t, err)
	})
}

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) lines() [][]byte {
	b.mu.Lock()
	defer b.mu.Unlock()

	return bytes.Split(bytes.TrimSpace(b.buf.Bytes()), []byte("\n"))
}

// captureLogs redirects the default slog logger to a JSON buffer for the rest of the test.
func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()

	buf := &syncBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	return buf
}

// metricReportsTo decodes the DAG metric reports waiting in the supervisor inbox.
func metricReportsTo(t *testing.T, h *hub) []message.DAGMetricReportMsg {
	t.Helper()

	var out []message.DAGMetricReportMsg

	for _, w := range h.drain(supervisorInfo) {
		if w.GetMsgType() != message.DAGMetricReportMessageType {
			continue
		}

		var m message.DAGMetricReportMsg
		require.NoError(t, gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&m))

		out = append(out, m)
	}

	return out
}

func TestTelemetryAlignment(t *testing.T) {
	t.Run("shard coordinator reports the incremented snapshot count right after onDecided", func(t *testing.T) {
		cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 3, 4, config.QuotaModeStrictLtHalf)
		c := newCluster(t, cfg)
		ctx := context.Background()

		var coord, follower *Node

		for _, n := range c.nodes {
			if n.lp.ShardID == 1 && n.lp.NodeID == coordinatorNodeID {
				coord = n
			}

			if n.lp.ShardID == 1 && n.lp.NodeID == 1 {
				follower = n
			}
		}

		require.NotNil(t, coord)
		require.NotNil(t, follower)
		metricReportsTo(t, c.h) // discard anything sent so far

		// Suppress the periodic tick: only the post-snapshot path may emit a report.
		far := c.now.Add(time.Hour)
		coord.lastMetricSent = far

		for _, n := range []*Node{coord, follower} {
			inst := n.ep.cur
			before := n.ep.snapshots
			n.onDecided(ctx, inst, &committee.EpochRootBlock{Epoch: inst.epoch})
			require.Equal(t, before+1, n.ep.snapshots)
			require.Equal(t, inst.epoch+1, n.ep.cur.epoch, "next epoch begins after the report")
		}

		require.NotEqual(t, far, coord.lastMetricSent, "coordinator report updated lastMetricSent")
		require.True(t, follower.lastMetricSent.IsZero(), "follower never reports")

		var got []message.DAGMetricReportMsg

		require.Eventually(t, func() bool {
			got = append(got, metricReportsTo(t, c.h)...)

			return len(got) > 0
		}, 5*time.Second, 10*time.Millisecond, "post-snapshot report reaches the supervisor")

		time.Sleep(50 * time.Millisecond)

		got = append(got, metricReportsTo(t, c.h)...)
		require.Len(t, got, 1, "exactly one report: the coordinator's (the follower never reports)")
		require.Equal(t, int64(1), got[0].ShardID)
		require.Equal(t, coord.ep.snapshots, got[0].CommitteeSnapshots, "report carries the incremented count")
		require.Equal(t, int64(0), got[0].Epoch, "report is sent before the next epoch's election")
	})

	t.Run("closeAll logs a non-empty hex state root and zero pending txs", func(t *testing.T) {
		cfg := testCfg(t, config.DualDAGKnightRelayConsensus, 3, 4, config.QuotaModeStrictLtHalf)
		c := newCluster(t, cfg)

		runWorkload(t, c, 240, 1)

		for range 60 {
			c.step()
		}

		buf := captureLogs(t)

		for _, n := range c.nodes {
			n.closeAll()
		}

		c.closed = true

		roots := map[int64]string{}
		seen := 0

		for _, line := range buf.lines() {
			var rec map[string]any
			if json.Unmarshal(line, &rec) != nil || rec["msg"] != "dual-layer DAG node is closing" {
				continue
			}

			seen++

			root, ok := rec["state root"].(string)
			require.True(t, ok, "state root logged as a string")
			require.NotEmpty(t, root)

			_, err := hex.DecodeString(root)
			require.NoError(t, err, "state root is hex")
			require.InDelta(t, 0, rec["pending txs"], 0, "pending txs at close")

			require.Contains(t, rec, "executed txs")
			require.Contains(t, rec, "committee snapshots")
		}

		require.Equal(t, len(c.nodes), seen, "every node logged its closing line")

		for _, n := range c.nodes {
			r := hex.EncodeToString(n.bc.GetCurHeader().StateRoot)
			if prev, ok := roots[n.lp.ShardID]; ok {
				require.Equal(t, prev, r, "shard %d nodes agree on the final state root", n.lp.ShardID)
			}

			roots[n.lp.ShardID] = r
		}
	})
}
