package dagbft

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/gob"
	"encoding/hex"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/shaper"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/partition"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/txsource/csvsource"
)

type dropKey struct {
	peer nodetopo.NodeInfo
	kind string
}

type testMailbox struct {
	mu    sync.Mutex
	queue map[nodetopo.NodeInfo][]*rpcserver.WrappedMsg
	muted map[nodetopo.NodeInfo]bool
	drops map[dropKey]bool
}

type testTransport struct {
	self nodetopo.NodeInfo
	bus  *testMailbox
}

func (t testTransport) ListenStart() error { return nil }
func (t testTransport) Close()             {}

func (t testTransport) DrainMsgBuffer() []*rpcserver.WrappedMsg {
	t.bus.mu.Lock()
	defer t.bus.mu.Unlock()

	msgs := t.bus.queue[t.self]
	delete(t.bus.queue, t.self)

	return msgs
}

func (t testTransport) SendMsg2Dest(_ context.Context, dst nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) {
	t.bus.mu.Lock()
	defer t.bus.mu.Unlock()

	if t.bus.muted[t.self] {
		return
	}

	kind := msg.GetMsgType()
	peer := dst

	switch kind {
	case message.DAGBFTCloseMessageType:
		var cm message.DAGBFTCloseMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&cm); err != nil {
			panic(err)
		}
		if cm.Release {
			kind = "release"
		} else if t.self.NodeID != 0 {
			kind = "ack"
			peer = t.self
		} else {
			kind = "fence"
		}
	case message.DAGBFTMissingReqMessageType:
		peer = t.self
	}

	if key := (dropKey{peer, kind}); t.bus.drops[key] {
		delete(t.bus.drops, key)
		return
	}

	if !t.bus.muted[dst] {
		t.bus.queue[dst] = append(t.bus.queue[dst], msg)
	}
}

type dagbftTestNet struct {
	t         *testing.T
	shards    int
	replicas  int
	nodes     [][]*Node
	bus       *testMailbox
	super     testTransport
	dir       string
	wantBal   map[account.Address]*big.Int
	hashes    map[string]bool
	txCount   int
	finalized int
	reports   []*rpcserver.WrappedMsg
}

func newDAGBFTTestNet(t *testing.T, shards, replicas int, blockIntervalMs int64, shaped bool, localReports bool) *dagbftTestNet {
	t.Helper()

	origRelease := closeReleaseWindow
	closeReleaseWindow = 1500 * time.Millisecond
	t.Cleanup(func() { closeReleaseWindow = origRelease })

	dir := t.TempDir()
	bus := &testMailbox{
		queue: make(map[nodetopo.NodeInfo][]*rpcserver.WrappedMsg),
		muted: make(map[nodetopo.NodeInfo]bool),
		drops: make(map[dropKey]bool),
	}
	spv := nodetopo.NodeInfo{ShardID: nodetopo.SupervisorShardID}

	leaders := map[int64]nodetopo.NodeInfo{nodetopo.SupervisorShardID: spv}
	groups := make(map[int64][]nodetopo.NodeInfo, shards)
	for s := range shards {
		leaders[int64(s)] = nodetopo.NodeInfo{ShardID: int64(s), NodeID: 0}
		for r := range replicas {
			groups[int64(s)] = append(groups[int64(s)], nodetopo.NodeInfo{ShardID: int64(s), NodeID: int64(r)})
		}
	}

	topology := nodetopo.NewTopoGetter(leaders, groups)

	reportMode := ""
	if localReports {
		reportMode = "local"
		require.NoError(t, message.InitReportRecorder(dir, 0, 0, false))
		t.Cleanup(message.CloseReportRecorder)
	}

	cfg := config.ConsensusNodeCfg{
		BlockchainCfg: config.BlockchainCfg{
			SystemCfg: config.SystemCfg{
				ShardNum:       int64(shards),
				NodeNum:        int64(replicas),
				BlockSizeLimit: 5000,
				ConsensusType:  config.ShardedDAGBFTConsensus,
				ReportMode:     reportMode,
			},
			BloomFilterCfg: config.BloomFilterCfg{BitsetLen: 4096},
			StorageCfg: config.StorageCfg{
				BoltCfg:       config.BoltCfg{FilePathDir: filepath.Join(dir, "bolt")},
				EthStorageCfg: config.EthStorageCfg{IsMemoryDB: true},
			},
		},
		TxPoolCfg:      config.TxPoolCfg{Type: config.TxPoolNumType},
		BlockInterval:  blockIntervalMs,
		BlockRecordDir: filepath.Join(dir, "blocks"),
	}

	nodes := make([][]*Node, shards)
	for s := range shards {
		nodes[s] = make([]*Node, replicas)
		for r := range replicas {
			self := nodetopo.NodeInfo{ShardID: int64(s), NodeID: int64(r)}
			var p2p network.P2PConn = testTransport{self: self, bus: bus}
			if shaped {
				p2p = shaper.NewNodeConstraint(p2p, self, config.NetworkCfg{
					NodeNetConstraintEnabled: true,
					NodeEgressMbps:           20,
					NodeOneWayDelayMs:        20,
				})
			}

			conn := network.NewConnHandler(p2p)
			n, err := NewNode(conn, topology, cfg, config.LocalParams{ShardID: int64(s), NodeID: int64(r)})
			require.NoError(t, err)
			nodes[s][r] = n
			t.Cleanup(n.CloseAll)
		}
	}

	return &dagbftTestNet{
		t:        t,
		shards:   shards,
		replicas: replicas,
		nodes:    nodes,
		bus:      bus,
		super:    testTransport{self: spv, bus: bus},
		dir:      dir,
		wantBal:  make(map[account.Address]*big.Int),
		hashes:   make(map[string]bool),
	}
}

func (h *dagbftTestNet) inject(txs []transaction.Transaction) {
	h.t.Helper()

	byShard := make([][]transaction.Transaction, h.shards)
	for _, tx := range txs {
		dig, err := tx.Hash()
		require.NoError(h.t, err)
		h.hashes[hex.EncodeToString(dig)] = true
		h.txCount++

		for _, addr := range []account.Address{tx.Sender, tx.Recipient} {
			if _, ok := h.wantBal[addr]; !ok {
				h.wantBal[addr] = account.NewState(addr, 0).Balance
			}
		}
		h.wantBal[tx.Sender].Sub(h.wantBal[tx.Sender], tx.Value)
		h.wantBal[tx.Recipient].Add(h.wantBal[tx.Recipient], tx.Value)

		src := partition.DefaultAccountLoc(tx.Sender, int64(h.shards))
		byShard[src] = append(byShard[src], tx)
	}

	for s, part := range byShard {
		if len(part) == 0 {
			continue
		}

		w, err := message.WrapMsg(&message.ReceiveTxsMsg{Txs: part})
		require.NoError(h.t, err)
		h.super.SendMsg2Dest(h.t.Context(), nodetopo.NodeInfo{ShardID: int64(s), NodeID: 0}, w)
	}
}

func (h *dagbftTestNet) pump() {
	h.t.Helper()

	ctx := h.t.Context()
	now := time.Now()

	for s := range h.nodes {
		for r, n := range h.nodes[s] {
			if n.closed {
				continue
			}

			h.bus.mu.Lock()
			muted := h.bus.muted[nodetopo.NodeInfo{ShardID: int64(s), NodeID: int64(r)}]
			h.bus.mu.Unlock()
			if muted {
				continue
			}

			require.NoError(h.t, n.Step(ctx, now))
		}
	}

	for _, w := range h.super.DrainMsgBuffer() {
		h.reports = append(h.reports, w)
		if w.GetMsgType() == message.RelayBlockInfoMessageType {
			var info message.RelayBlockInfoMsg
			require.NoError(h.t, gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&info))
			inner, _, r2 := info.Counts()
			h.finalized += inner + r2
		}
	}
}

func (h *dagbftTestNet) until(timeout time.Duration, pred func() bool) {
	h.t.Helper()

	deadline := time.Now().Add(timeout)
	for !pred() {
		require.True(h.t, time.Now().Before(deadline), "timed out waiting for condition (finalized=%d/%d)", h.finalized, h.txCount)
		h.pump()
		time.Sleep(5 * time.Millisecond)
	}
}

func (h *dagbftTestNet) assertBalancesAndRoots(checkMuted bool) {
	h.t.Helper()

	for s := range h.nodes {
		leaderHdr := h.nodes[s][0].bc.GetCurHeader()
		for r, n := range h.nodes[s] {
			h.bus.mu.Lock()
			muted := h.bus.muted[nodetopo.NodeInfo{ShardID: int64(s), NodeID: int64(r)}]
			h.bus.mu.Unlock()
			if muted && !checkMuted {
				continue
			}

			hdr := n.bc.GetCurHeader()
			require.Equal(h.t, leaderHdr.Number, hdr.Number, "shard %d replica %d height mismatch", s, r)
			require.Equal(h.t, leaderHdr.StateRoot, hdr.StateRoot, "shard %d replica %d StateRoot mismatch", s, r)
			require.Equal(h.t, leaderHdr.LocationRoot, hdr.LocationRoot, "shard %d replica %d LocationRoot mismatch", s, r)

			// Verify single trie execution per committed ledger block (genesis uses 2 = GenerateBlock+AddBlock).
			committedBlocks := int64(hdr.Number - 1)
			require.Equal(h.t, 2+committedBlocks, n.bc.TrieExecutionCount(),
				"shard %d replica %d must execute trie exactly once per committed block (no preview double-exec)", s, r)
		}
	}

	for addr, want := range h.wantBal {
		shard := partition.DefaultAccountLoc(addr, int64(h.shards))
		for r, n := range h.nodes[shard] {
			h.bus.mu.Lock()
			muted := h.bus.muted[nodetopo.NodeInfo{ShardID: shard, NodeID: int64(r)}]
			h.bus.mu.Unlock()
			if muted && !checkMuted {
				continue
			}

			got, err := n.bc.GetAccountStates(h.t.Context(), []account.Address{addr})
			require.NoError(h.t, err)
			require.Zero(h.t, want.Cmp(got[0].Balance), "balance mismatch for %x on shard %d replica %d", addr[:4], shard, r)
		}
	}
}

func loadSampleEthTxs(t *testing.T, count int) []transaction.Transaction {
	t.Helper()

	csvPath := os.Getenv("XDAG_ETH_TEST_CSV")
	if csvPath == "" {
		csvPath = filepath.Join("..", "..", "supervisor", "txsource", "csvsource", "testdata.csv")
	}

	src, err := csvsource.NewCSVSource(csvPath, true)
	require.NoError(t, err)

	txs, err := src.ReadTxs(int64(count))
	require.NoError(t, err)
	require.NotEmpty(t, txs)

	return txs
}

func TestShardedDAGBFTMultiShardAndShaper(t *testing.T) {
	t.Run("2x4_shaped_20mbps_20ms_eth_csv_and_closeout_drops", func(t *testing.T) {
		h := newDAGBFTTestNet(t, 2, 4, 80, true, true)

		// Mix real Ethereum CSV transfers with deterministic cross-shard + intra-shard transfers.
		ethTxs := loadSampleEthTxs(t, 32)
		now := time.Now()
		var addrs [2][]account.Address
		for i := byte(1); len(addrs[0]) < 4 || len(addrs[1]) < 4; i++ {
			a := account.Address{19: i}
			addrs[partition.DefaultAccountLoc(a, 2)] = append(addrs[partition.DefaultAccountLoc(a, 2)], a)
		}

		batch1 := append([]transaction.Transaction(nil), ethTxs...)
		for i := range 24 {
			src := i % 2
			dst := (i + 1) % 2
			if i%3 == 0 {
				dst = src // intra-shard
			}
			tx := transaction.NewTransaction(addrs[src][i%4], addrs[dst][(i+1)%4], big.NewInt(int64(100+i)),
				new(big.Int), uint64(1000+i), now)
			batch1 = append(batch1, *tx)
		}

		h.inject(batch1)
		h.until(20*time.Second, func() bool { return h.finalized == h.txCount })

		// Mute follower (s=0, n=3) for a second wave so it falls behind and must catch up at closeout!
		lagger := nodetopo.NodeInfo{ShardID: 0, NodeID: 3}
		h.bus.mu.Lock()
		h.bus.muted[lagger] = true
		h.bus.mu.Unlock()

		var batch2 []transaction.Transaction
		for i := range 12 {
			tx := transaction.NewTransaction(addrs[0][i%4], addrs[1][(i+1)%4], big.NewInt(int64(50+i)),
				new(big.Int), uint64(2000+i), time.Now())
			batch2 = append(batch2, *tx)
		}
		h.inject(batch2)
		h.until(20*time.Second, func() bool { return h.finalized == h.txCount })
		require.Less(t, h.nodes[0][3].bc.GetCurHeader().Number, h.nodes[0][0].bc.GetCurHeader().Number,
			"muted follower must lag behind leader before closeout catchup")

		// Unmute follower and drop the FIRST fence, catchup req, catchup resp, ack, and release!
		h.bus.mu.Lock()
		delete(h.bus.muted, lagger)
		h.bus.drops = map[dropKey]bool{
			{lagger, "fence"}:                         true,
			{lagger, message.DAGBFTMissingReqMessageType}:  true,
			{lagger, message.DAGBFTMissingRespMessageType}: true,
			{lagger, "ack"}:                           true,
			{lagger, "release"}:                       true,
		}
		h.bus.mu.Unlock()

		stopMsg, err := message.WrapMsg(&message.StopConsensusMsg{})
		require.NoError(t, err)
		for s := range h.nodes {
			for r := range h.nodes[s] {
				h.super.SendMsg2Dest(t.Context(), nodetopo.NodeInfo{ShardID: int64(s), NodeID: int64(r)}, stopMsg)
			}
		}

		h.until(25*time.Second, func() bool {
			for s := range h.nodes {
				for _, n := range h.nodes[s] {
					if !n.closed {
						return false
					}
				}
			}
			return true
		})

		h.bus.mu.Lock()
		require.Empty(t, h.bus.drops, "all 5 dropped first closeout messages must be exercised and recovered")
		h.bus.mu.Unlock()

		h.assertBalancesAndRoots(true)

		// Verify every replica wrote its matching terminal row in block_record.csv.
		for s := range h.nodes {
			leaderHdr := h.nodes[s][0].bc.GetCurHeader()
			for r := range h.nodes[s] {
				fp := filepath.Join(h.dir, "blocks", fmt.Sprintf(blockRecordPathFmt, s, r))
				f, err := os.Open(fp)
				require.NoError(t, err)
				rows, err := csv.NewReader(f).ReadAll()
				require.NoError(t, f.Close())
				require.NoError(t, err)
				require.Greater(t, len(rows), 1)
				last := rows[len(rows)-1]
				require.Equal(t, hex.EncodeToString(leaderHdr.StateRoot), last[2])
				require.Equal(t, fmt.Sprint(leaderHdr.Number), last[3])
				require.Equal(t, hex.EncodeToString(leaderHdr.LocationRoot), last[5])
			}
		}

		// Replay local block reports through supervisor.NewMeasure and verify 100% unique destination finality.
		arrivals, err := message.NewArrivalLog(h.dir)
		require.NoError(t, err)
		for _, w := range h.reports {
			require.NoError(t, arrivals.Record(w))
		}
		require.NoError(t, arrivals.Close())
		message.CloseReportRecorder()

		replayed, err := message.ReplayMessages(filepath.Join(h.dir, message.ArrivalFileName), []string{
			filepath.Join(h.dir, message.ReportFileName(0, 0)),
		})
		require.NoError(t, err)

		ms, err := supervisor.NewMeasure(config.SupervisorCfg{
			SystemCfg:       config.SystemCfg{ConsensusType: config.ShardedDAGBFTConsensus},
			ResultOutputDir: h.dir,
		})
		require.NoError(t, err)
		for _, w := range replayed {
			require.NoError(t, ms.UpdateMeasureRecord(w))
		}
		require.NoError(t, ms.OutputResultAndClose())

		f, err := os.Open(filepath.Join(h.dir, "relay_stats_detail_tx_info.csv"))
		require.NoError(t, err)
		defer f.Close()
		rows, err := csv.NewReader(f).ReadAll()
		require.NoError(t, err)
		require.Len(t, rows, h.txCount+1)
		require.Equal(t, []string{"Final shard", "Creation Unix ns", "Final Unix ns"}, rows[0][9:])

		remaining := make(map[string]bool, len(h.hashes))
		for k := range h.hashes {
			remaining[k] = true
		}
		for _, row := range rows[1:] {
			require.True(t, remaining[row[0]], "missing or duplicate tx hash %s", row[0])
			delete(remaining, row[0])
			require.NotEmpty(t, row[11])
		}
		require.Empty(t, remaining)
	})

	t.Run("2x8_shaped_20mbps_20ms_Q6_bit_identical_roots", func(t *testing.T) {
		h := newDAGBFTTestNet(t, 2, 8, 80, true, false)

		var addrs [2][]account.Address
		for i := byte(1); len(addrs[0]) < 8 || len(addrs[1]) < 8; i++ {
			a := account.Address{19: i}
			addrs[partition.DefaultAccountLoc(a, 2)] = append(addrs[partition.DefaultAccountLoc(a, 2)], a)
		}

		var txs []transaction.Transaction
		now := time.Now()
		for i := range 64 {
			src := i % 2
			dst := (i + 1) % 2
			if i%4 == 0 {
				dst = src
			}
			tx := transaction.NewTransaction(addrs[src][i%8], addrs[dst][(i+1)%8], big.NewInt(int64(10+i)),
				new(big.Int), uint64(3000+i), now)
			txs = append(txs, *tx)
		}

		h.inject(txs)
		h.until(25*time.Second, func() bool { return h.finalized == h.txCount })

		stopMsg, err := message.WrapMsg(&message.StopConsensusMsg{})
		require.NoError(t, err)
		for s := range h.nodes {
			for r := range h.nodes[s] {
				h.super.SendMsg2Dest(t.Context(), nodetopo.NodeInfo{ShardID: int64(s), NodeID: int64(r)}, stopMsg)
			}
		}

		h.until(25*time.Second, func() bool {
			for s := range h.nodes {
				for _, n := range h.nodes[s] {
					if !n.closed {
						return false
					}
				}
			}
			return true
		})

		h.assertBalancesAndRoots(true)
	})
}

func TestShardedDAGBFTQuorumFaultTolerance(t *testing.T) {
	for _, tc := range []struct {
		name string
		n    int
		f    int
	}{
		{name: "N4_f1_Q3", n: 4, f: 1},
		{name: "N8_f2_Q6", n: 8, f: 2},
	} {
		t.Run(tc.name+"_live_with_f_silent", func(t *testing.T) {
			h := newDAGBFTTestNet(t, 1, tc.n, 50, false, false)

			// Mute the last f validators (1/4 or 2/8).
			h.bus.mu.Lock()
			for r := tc.n - tc.f; r < tc.n; r++ {
				h.bus.muted[nodetopo.NodeInfo{ShardID: 0, NodeID: int64(r)}] = true
			}
			h.bus.mu.Unlock()

			// Inject 32 intra-shard txs spanning all owner buckets (including muted owners!).
			var txs []transaction.Transaction
			now := time.Now()
			for i := range 32 {
				from := account.Address{19: byte(1 + i)}
				to := account.Address{19: byte(65 + i)}
				tx := transaction.NewTransaction(from, to, big.NewInt(int64(20+i)), new(big.Int), uint64(4000+i), now)
				txs = append(txs, *tx)
			}

			h.inject(txs)
			h.until(15*time.Second, func() bool { return h.finalized == h.txCount })

			// Wait briefly for all N-f live replicas to reach the same wave/height.
			h.until(5*time.Second, func() bool {
				wantH := h.nodes[0][0].bc.GetCurHeader().Number
				for r := 0; r < tc.n-tc.f; r++ {
					if h.nodes[0][r].bc.GetCurHeader().Number != wantH {
						return false
					}
				}
				return true
			})

			h.assertBalancesAndRoots(false)
			require.GreaterOrEqual(t, h.nodes[0][0].dag.lastCommittedWave, uint64(1))
		})

		t.Run(tc.name+"_halts_with_f_plus_1_silent", func(t *testing.T) {
			h := newDAGBFTTestNet(t, 1, tc.n, 30, false, false)

			// Mute the last f+1 validators (2/4 or 3/8): remaining N-(f+1) < Q!
			h.bus.mu.Lock()
			for r := tc.n - (tc.f + 1); r < tc.n; r++ {
				h.bus.muted[nodetopo.NodeInfo{ShardID: 0, NodeID: int64(r)}] = true
			}
			h.bus.mu.Unlock()

			tx := *transaction.NewTransaction(account.Address{19: 1}, account.Address{19: 2}, big.NewInt(5), new(big.Int), 5001, time.Now())
			h.inject([]transaction.Transaction{tx})

			// Pump for 400ms (~13 block intervals): ZERO certificates and ZERO waves may commit.
			end := time.Now().Add(400 * time.Millisecond)
			for time.Now().Before(end) {
				h.pump()
				time.Sleep(5 * time.Millisecond)
			}

			for r := 0; r < tc.n-(tc.f+1); r++ {
				require.Equal(t, 0, h.nodes[0][r].dag.roundCertCount(1), "no round-1 cert may form with f+1 silent")
				require.Equal(t, uint64(0), h.nodes[0][r].dag.lastCommittedWave, "no wave may commit with f+1 silent")
				require.Equal(t, uint64(1), h.nodes[0][r].bc.GetCurHeader().Number, "chain must stay at genesis height 1")
			}
		})
	}
}

func TestShardedDAGBFTRelayRetryAfterDrop(t *testing.T) {
	h := newDAGBFTTestNet(t, 2, 4, 60, false, false)

	// Drop the first cross-shard Relay2 batch to shard 1 AND the first ACK back to shard 0.
	s0Leader := nodetopo.NodeInfo{ShardID: 0, NodeID: 0}
	s1Leader := nodetopo.NodeInfo{ShardID: 1, NodeID: 0}
	h.bus.mu.Lock()
	h.bus.drops = map[dropKey]bool{
		{s1Leader, message.DAGBFTRelayMessageType}:    true,
		{s0Leader, message.DAGBFTRelayAckMessageType}: true,
	}
	h.bus.mu.Unlock()

	var s0Addr, s1Addr account.Address
	for i := byte(1); s0Addr == (account.Address{}) || s1Addr == (account.Address{}); i++ {
		a := account.Address{19: i}
		if partition.DefaultAccountLoc(a, 2) == 0 && s0Addr == (account.Address{}) {
			s0Addr = a
		} else if partition.DefaultAccountLoc(a, 2) == 1 && s1Addr == (account.Address{}) {
			s1Addr = a
		}
	}

	tx := *transaction.NewTransaction(s0Addr, s1Addr, big.NewInt(777), new(big.Int), 6001, time.Now())
	h.inject([]transaction.Transaction{tx})

	h.until(15*time.Second, func() bool {
		return h.finalized == 1 && len(h.nodes[0][0].unackedRelays) == 0
	})

	h.bus.mu.Lock()
	require.Empty(t, h.bus.drops, "both relay and relay-ack drops must be exercised and recovered")
	h.bus.mu.Unlock()

	h.until(5*time.Second, func() bool {
		for s := range h.nodes {
			want := h.nodes[s][0].bc.GetCurHeader().Number
			for _, n := range h.nodes[s] {
				if n.bc.GetCurHeader().Number != want {
					return false
				}
			}
		}
		return true
	})

	h.assertBalancesAndRoots(true)
}
