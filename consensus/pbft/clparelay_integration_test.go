package pbft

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
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft/insideop"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/shaper"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/partition"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor"
)

const testReplicas = 4

type testMailbox struct {
	mu    sync.Mutex
	queue map[nodetopo.NodeInfo][]*rpcserver.WrappedMsg
	muted map[nodetopo.NodeInfo]bool
	drops map[closeDrop]bool
}

type closeDrop struct {
	peer nodetopo.NodeInfo
	kind string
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
	kind := msg.GetMsgType()
	if kind == message.CLPACloseMessageType {
		var closeMsg message.CLPACloseMsg
		if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&closeMsg); err != nil {
			panic(err)
		}
		if closeMsg.Release {
			kind = "release"
		} else if t.self.NodeID != 0 {
			kind = "ack"
		}
	}
	peer := dst
	if kind == "ack" || kind == message.CatchupReqMessageType {
		peer = t.self
	}
	if key := (closeDrop{peer, kind}); t.bus.drops[key] {
		delete(t.bus.drops, key)
		return
	}
	if !t.bus.muted[dst] {
		t.bus.queue[dst] = append(t.bus.queue[dst], msg)
	}
}

type relayTestNetwork struct {
	t         *testing.T
	nodes     [2][testReplicas]*Node
	bus       *testMailbox
	super     testTransport
	dir       string
	txCount   uint64
	want      map[account.Address]*big.Int
	hashes    map[string]bool
	reports   int
	finalized map[uint64]int
	segments  map[uint64]map[uint]int
	received  map[receivedRelay]bool
	phases    map[receivedPhase]bool
}

type receivedRelay struct {
	shard int64
	nonce uint64
	stage uint
}

type receivedPhase struct {
	shard int64
	epoch uint64
	phase uint8
}

func newRelayTestNetwork(t *testing.T, consensus string) *relayTestNetwork {
	t.Helper()
	dir := t.TempDir()
	bus := &testMailbox{queue: make(map[nodetopo.NodeInfo][]*rpcserver.WrappedMsg), muted: make(map[nodetopo.NodeInfo]bool)}
	spv := nodetopo.NodeInfo{ShardID: nodetopo.SupervisorShardID}
	h := &relayTestNetwork{t: t, dir: dir, bus: bus, super: testTransport{self: spv, bus: bus},
		want: make(map[account.Address]*big.Int), hashes: make(map[string]bool),
		finalized: make(map[uint64]int), segments: make(map[uint64]map[uint]int),
		received: make(map[receivedRelay]bool), phases: make(map[receivedPhase]bool)}
	leaders := map[int64]nodetopo.NodeInfo{0: {}, 1: {ShardID: 1}, nodetopo.SupervisorShardID: spv}
	groups := make(map[int64][]nodetopo.NodeInfo)
	for s := range h.nodes {
		for r := range h.nodes[s] {
			groups[int64(s)] = append(groups[int64(s)], nodetopo.NodeInfo{ShardID: int64(s), NodeID: int64(r)})
		}
	}
	topology := nodetopo.NewTopoGetter(leaders, groups)
	cfg := config.ConsensusNodeCfg{
		BlockchainCfg: config.BlockchainCfg{
			SystemCfg:      config.SystemCfg{ShardNum: 2, NodeNum: testReplicas, BlockSizeLimit: 5000, ConsensusType: consensus, ReportMode: "local", InjectMode: "local"},
			BloomFilterCfg: config.BloomFilterCfg{BitsetLen: 4096},
			StorageCfg: config.StorageCfg{
				BoltCfg:       config.BoltCfg{FilePathDir: filepath.Join(dir, "bolt")},
				EthStorageCfg: config.EthStorageCfg{IsMemoryDB: true},
			},
		},
		TxPoolCfg: config.TxPoolCfg{Type: config.TxPoolNumType}, BlockRecordDir: filepath.Join(dir, "blocks"),
	}
	for s := range h.nodes {
		for r := range h.nodes[s] {
			self := groups[int64(s)][r]
			wire := shaper.NewNodeConstraint(testTransport{self: self, bus: bus}, self, config.NetworkCfg{
				NodeNetConstraintEnabled: true, NodeEgressMbps: 20, NodeOneWayDelayMs: 20,
			})
			conn := network.NewConnHandler(wire)
			n, err := NewPBFTNode(conn, topology, cfg, config.LocalParams{NodeID: self.NodeID, ShardID: self.ShardID})
			require.NoError(t, err)
			n.registerHandleFunc()
			h.nodes[s][r] = n
			t.Cleanup(n.closeAll)
		}
	}
	require.NoError(t, message.InitReportRecorder(dir, 0, 0, true))
	t.Cleanup(message.CloseReportRecorder)
	return h
}

func (h *relayTestNetwork) pump() {
	h.t.Helper()
	ctx := h.t.Context()
	for s := range h.nodes {
		for _, n := range h.nodes[s] {
			if n.pbftMeta.closed {
				continue
			}
			for _, w := range n.conn.DrainMsgBuffer() {
				require.NoError(h.t, n.handleMessage(ctx, w))
				dec := gob.NewDecoder(bytes.NewReader(w.GetPayload()))
				switch w.GetMsgType() {
				case message.FTLMigrationMessageType:
					var batch message.FTLMigrationMsg
					require.NoError(h.t, dec.Decode(&batch))
					h.phases[receivedPhase{batch.DestShard, batch.Epoch, batch.Phase}] = true
				case message.ReceiveTxsMessageType:
					var batch message.ReceiveTxsMsg
					require.NoError(h.t, dec.Decode(&batch))
					for _, tx := range batch.Txs {
						h.received[receivedRelay{int64(s), tx.Nonce, tx.RelayStage}] = true
					}
				}
			}
			if !n.closeout.targetSet {
				n.pbftMeta.curateMsg()
				require.NoError(h.t, n.step2NextStage(ctx))
			}
			if n.closeout.requested {
				require.NoError(h.t, n.advanceCLPAClose(ctx, time.Now()))
			}
		}
	}
}

func (h *relayTestNetwork) until(predicate func() bool) {
	h.t.Helper()
	h.untilWithin(4*time.Second, predicate)
}

func (h *relayTestNetwork) untilWithin(timeout time.Duration, predicate func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for !predicate() {
		require.True(h.t, time.Now().Before(deadline), "timed out waiting for PBFT")
		h.pump()
		time.Sleep(time.Millisecond)
	}
}

func (h *relayTestNetwork) round(shard int, kind uint8) *block.Block {
	h.t.Helper()
	leader := h.nodes[shard][0]
	height := leader.bc.GetCurHeader().Number + 1
	h.until(func() bool {
		if !leader.pbftMeta.proposed && leader.bc.GetCurHeader().Number < height {
			require.NoError(h.t, leader.propose(h.t.Context()))
		}
		for r, n := range h.nodes[shard] {
			if h.bus.muted[nodetopo.NodeInfo{ShardID: int64(shard), NodeID: int64(r)}] {
				continue
			}
			if n.bc.GetCurHeader().Number != height {
				return false
			}
			require.Equal(h.t, leader.bc.GetCurHeader().StateRoot, n.bc.GetCurHeader().StateRoot)
			require.Equal(h.t, leader.bc.GetCurHeader().LocationRoot, n.bc.GetCurHeader().LocationRoot)
		}
		return true
	})
	b := leader.pbftMeta.lastProposal.Block
	require.Equal(h.t, kind, b.Type)
	if b.Type != block.MigrationBlockType {
		h.reports++
	}
	for _, tx := range b.TxList {
		if h.segments[tx.Nonce] == nil {
			h.segments[tx.Nonce] = make(map[uint]int)
		}
		h.segments[tx.Nonce][tx.RelayStage]++
		if tx.RelayStage != transaction.Relay1Tx {
			h.finalized[tx.Nonce]++
		}
	}
	return b
}

func (h *relayTestNetwork) send(shard, replica int64, payload any) {
	h.t.Helper()
	w, err := message.WrapMsg(payload)
	require.NoError(h.t, err)
	h.super.SendMsg2Dest(h.t.Context(), nodetopo.NodeInfo{ShardID: shard, NodeID: replica}, w)
}

func (h *relayTestNetwork) transfer(shard int64, from, to account.Address, value *big.Int) uint64 {
	h.t.Helper()
	h.txCount++
	tx := transaction.NewTransaction(from, to, value, new(big.Int), h.txCount, time.Now())
	ref, ok := message.MakeTxRef(tx)
	require.True(h.t, ok)
	base := *tx
	base.CreateTime = time.Time{} // the injector's timestamp comes from the reference
	rebuilt, err := message.RebuildTx(&base, ref)
	require.NoError(h.t, err)
	digest, err := tx.Hash()
	require.NoError(h.t, err)
	h.hashes[hex.EncodeToString(digest)] = true
	h.send(shard, 0, &message.ReceiveTxsMsg{Txs: []transaction.Transaction{rebuilt}})

	for _, addr := range []account.Address{from, to} {
		if _, exists := h.want[addr]; !exists {
			h.want[addr] = account.NewState(addr, 0).Balance
		}
	}
	h.want[from].Sub(h.want[from], value)
	h.want[to].Add(h.want[to], value)
	return tx.Nonce
}

func (h *relayTestNetwork) plan(shard, epoch int64, addr account.Address, dest int) {
	h.send(shard, 0, &message.CLPARepartitionStartMsg{Epoch: epoch, ModifiedMap: map[account.Address]int{addr: dest}})
	h.pump()
}

func (h *relayTestNetwork) assertBalances(moved account.Address, owner int64) {
	h.t.Helper()
	for addr, want := range h.want {
		shard := partition.DefaultAccountLoc(addr, 2)
		if addr == moved {
			shard = owner
		}
		for _, n := range h.nodes[shard] {
			got, err := n.bc.GetAccountStates(h.t.Context(), []account.Address{addr})
			require.NoError(h.t, err)
			require.Equal(h.t, uint64(shard), got[0].ShardLocation)
			require.Zero(h.t, want.Cmp(got[0].Balance), "balance of %x in shard %d", addr, shard)
		}
	}
}

func (h *relayTestNetwork) stopAndReplay(consensus string) {
	h.t.Helper()
	for s := range h.nodes {
		for r := range h.nodes[s] {
			h.send(int64(s), int64(r), &message.StopConsensusMsg{})
		}
	}
	h.untilWithin(15*time.Second, func() bool {
		for s := range h.nodes {
			for r, n := range h.nodes[s] {
				if !n.pbftMeta.closed {
					return false
				}
				header := n.bc.GetCurHeader()
				require.Equal(h.t, h.nodes[s][0].bc.GetCurHeader(), header)
				path := filepath.Join(h.dir, "blocks", fmt.Sprintf(blockRecordPathFmt, s, r))
				file, err := os.Open(path)
				require.NoError(h.t, err)
				rows, err := csv.NewReader(file).ReadAll()
				require.NoError(h.t, file.Close())
				require.NoError(h.t, err)
				require.Greater(h.t, len(rows), 1)
				last := rows[len(rows)-1]
				require.Equal(h.t, hex.EncodeToString(header.StateRoot), last[2])
				require.Equal(h.t, fmt.Sprint(header.Number), last[3])
				require.Equal(h.t, hex.EncodeToString(header.LocationRoot), last[5])
			}
		}
		return true
	})
	for nonce := uint64(1); nonce <= h.txCount; nonce++ {
		require.Equal(h.t, 1, h.finalized[nonce], "finalization of transaction %d", nonce)
		stages := h.segments[nonce]
		if stages[transaction.UndeterminedRelayTx] != 0 {
			require.Equal(h.t, map[uint]int{transaction.UndeterminedRelayTx: 1}, stages)
		} else {
			require.Equal(h.t, map[uint]int{transaction.Relay1Tx: 1, transaction.Relay2Tx: 1}, stages)
		}
	}

	arrivals, err := message.NewArrivalLog(h.dir)
	require.NoError(h.t, err)
	n := 0
	h.until(func() bool {
		for _, w := range h.super.DrainMsgBuffer() {
			var r message.RelayBlockInfoMsg
			require.NoError(h.t, gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&r))
			require.True(h.t, r.Lean)
			require.NoError(h.t, arrivals.Record(w))
			n++
		}
		return n == h.reports
	})
	require.NoError(h.t, arrivals.Close())
	message.CloseReportRecorder()
	replayed, err := message.ReplayMessages(filepath.Join(h.dir, message.ArrivalFileName), []string{
		filepath.Join(h.dir, message.ReportFileName(0, 0)),
	})
	require.NoError(h.t, err)
	require.Len(h.t, replayed, h.reports)
	m, err := supervisor.NewMeasure(config.SupervisorCfg{SystemCfg: config.SystemCfg{ConsensusType: consensus}, ResultOutputDir: h.dir})
	require.NoError(h.t, err)
	for _, w := range replayed {
		require.NoError(h.t, m.UpdateMeasureRecord(w))
	}
	require.NoError(h.t, m.OutputResultAndClose())
	f, err := os.Open(filepath.Join(h.dir, "relay_stats_detail_tx_info.csv"))
	require.NoError(h.t, err)
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	require.NoError(h.t, err)
	require.Len(h.t, rows, int(h.txCount)+1)
	require.Equal(h.t, []string{"Final shard", "Creation Unix ns", "Final Unix ns"}, rows[0][9:])
	for _, row := range rows[1:] {
		require.True(h.t, h.hashes[row[0]], "missing or repeated original hash %s", row[0])
		delete(h.hashes, row[0])
		require.NotEmpty(h.t, row[11])
	}
	require.Empty(h.t, h.hashes)
}

func TestCLPARelayAndShardCutterEpochs(t *testing.T) {
	for _, scheme := range []string{config.CLPARelayConsensus, config.ShardCutterFTLConsensus} {
		t.Run(scheme, func(t *testing.T) {
			h := newRelayTestNetwork(t, scheme)
			var addrs [2][]account.Address
			for i := byte(1); len(addrs[0]) < 3 || len(addrs[1]) < 3; i++ {
				a := account.Address{19: i}
				shard := partition.DefaultAccountLoc(a, 2)
				addrs[shard] = append(addrs[shard], a)
			}
			moving := addrs[0][0]
			for epoch := int64(1); epoch <= 2; epoch++ {
				src, dst := (epoch-1)%2, epoch%2
				srcPayer, srcPayee := addrs[src][1], addrs[src][2]
				dstPayer := addrs[dst][1]
				if scheme == config.ShardCutterFTLConsensus {
					h.plan(src, epoch, moving, int(dst))
					h.round(int(src), block.FTLLockBlockType)
				}
				credit := h.transfer(dst, dstPayer, moving, big.NewInt(13))
				h.pump()
				h.round(int(dst), block.TxBlockType)
				require.Zero(t, h.finalized[credit], "cross-shard debit is provisional")
				h.until(func() bool { return h.received[receivedRelay{src, credit, transaction.Relay2Tx}] })

				if scheme == config.ShardCutterFTLConsensus {
					value := big.NewInt(3)
					if epoch == 1 {
						// Exhaust the payer after both the source delta and destination credit are applied.
						value.Add(account.NewState(moving, 0).Balance, big.NewInt(13+7+17))
					}
					payer := h.transfer(src, moving, srcPayee, value)
					payee := h.transfer(src, srcPayer, moving, big.NewInt(7))
					unrelated := h.transfer(src, srcPayer, srcPayee, big.NewInt(11))
					h.pump()
					h.round(int(src), block.TxBlockType)
					require.Zero(t, h.finalized[payer])
					for _, nonce := range []uint64{credit, payee, unrelated} {
						require.Equal(t, 1, h.finalized[nonce], "transaction %d must finish during the payer lock", nonce)
					}
					h.plan(dst, epoch, moving, int(dst))
					h.round(int(dst), block.FTLLockBlockType)
					h.until(func() bool { return h.phases[receivedPhase{src, uint64(epoch), block.FTLLockBlockType}] })
					h.round(int(src), block.FTLInstallBlockType)
					h.round(int(dst), block.FTLInstallBlockType)
					h.until(func() bool { return h.phases[receivedPhase{dst, uint64(epoch), block.FTLInstallBlockType}] })
					destCredit := h.transfer(dst, dstPayer, moving, big.NewInt(17))
					h.pump()
					h.round(int(dst), block.FTLAnnounceBlockType)
					require.Equal(t, 1, h.finalized[destCredit])
					h.until(func() bool { return h.phases[receivedPhase{src, uint64(epoch), block.FTLInstallBlockType}] })
					h.round(int(src), block.FTLAnnounceBlockType)
					h.until(func() bool { return h.phases[receivedPhase{dst, uint64(epoch), block.FTLAnnounceBlockType}] })
					h.round(int(src), block.FTLSettleBlockType)
					h.until(func() bool { return h.phases[receivedPhase{dst, uint64(epoch), block.FTLAnnounceBlockType}] })
					h.round(int(dst), block.FTLSettleBlockType)
					require.Zero(t, h.finalized[payer], "settlement block still enforces the lock")
					h.round(int(src), block.TxBlockType) // forward the released payer to the new owner
					h.until(func() bool { return h.received[receivedRelay{dst, payer, transaction.UndeterminedRelayTx}] })
					h.round(int(dst), block.TxBlockType)
					h.until(func() bool { return h.received[receivedRelay{src, payer, transaction.Relay2Tx}] })
					h.round(int(src), block.TxBlockType) // finalize the payer's cross-shard credit
					require.Equal(t, 1, h.finalized[payer])
				} else {
					h.plan(src, epoch, moving, int(dst))
					leader := h.nodes[src][0]
					require.NoError(t, leader.propose(t.Context()))
					require.False(t, leader.pbftMeta.proposed, "coarse CLPA stalls while waiting for peer state")
					require.Zero(t, h.finalized[credit])
					h.plan(dst, epoch, moving, int(dst))
					h.round(int(dst), block.MigrationBlockType)
					h.round(int(src), block.MigrationBlockType)
					h.until(func() bool { return h.received[receivedRelay{dst, credit, transaction.Relay2Tx}] })
					h.round(int(dst), block.TxBlockType)
					require.Equal(t, 1, h.finalized[credit])
				}
				h.assertBalances(moving, dst)
			}

			// Force one follower to miss the last quorum decision and close by catchup.
			lagger := nodetopo.NodeInfo{ShardID: 0, NodeID: testReplicas - 1}
			h.bus.mu.Lock()
			h.bus.muted[lagger] = true
			h.bus.mu.Unlock()
			h.round(0, block.TxBlockType)
			require.Less(t, h.nodes[0][lagger.NodeID].bc.GetCurHeader().Number, h.nodes[0][0].bc.GetCurHeader().Number)
			h.bus.mu.Lock()
			delete(h.bus.muted, lagger)
			h.bus.drops = map[closeDrop]bool{
				{lagger, message.CLPACloseMessageType}:   true,
				{lagger, message.CatchupReqMessageType}:  true,
				{lagger, message.CatchupRespMessageType}: true,
				{lagger, "ack"}:                          true,
				{lagger, "release"}:                      true,
			}
			h.bus.mu.Unlock()
			h.stopAndReplay(scheme)
			h.bus.mu.Lock()
			require.Empty(t, h.bus.drops, "all five first-message losses must be exercised")
			h.bus.mu.Unlock()
			for s := range h.nodes {
				require.EqualValues(t, 2, h.nodes[s][0].bc.GetEpochID())
			}
			a, b := h.nodes[0][0], h.nodes[1][0]
			if scheme == config.ShardCutterFTLConsensus {
				as := a.iop.(*insideop.ShardCutterOp).MigrationStats
				bs := b.iop.(*insideop.ShardCutterOp).MigrationStats
				require.Equal(t, 2, as.MigratedAccounts+bs.MigratedAccounts)
				require.Positive(t, as.HeldPayerTxs+bs.HeldPayerTxs)
				require.Positive(t, as.ConcurrentTxSegments+bs.ConcurrentTxSegments)
			} else {
				require.Equal(t, 2, a.closeout.migratedAccounts+b.closeout.migratedAccounts)
			}
			t.Logf("verified %d final transactions across two migration epochs", h.txCount)
		})
	}
}
