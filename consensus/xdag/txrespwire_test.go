package xdag

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/shaper"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

func TestOptimizeTxRespDefaultOff(t *testing.T) {
	var d config.DAGCfg
	require.False(t, d.OptimizeTxResp, "OptimizeTxResp must default to false")
}

func TestTxRespWireCompressionAndBoundaries(t *testing.T) {
	txs := testTxs(t, 500, 2)[0]
	indexes := make([]uint32, len(txs))
	for i := range txs {
		indexes[i] = uint32(i)
	}
	bh := sha256.Sum256([]byte("block-1"))
	msg := &message.DAGTxRespMsg{
		BlockHash: bh,
		Indexes:   indexes,
		Txs:       txs,
		ShardID:   5,
		NodeID:    0,
	}

	w, err := message.WrapMsg(msg)
	require.NoError(t, err)
	plain := w.GetPayload()

	compressed, err := compactTxResp(plain)
	require.NoError(t, err)
	require.Equal(t, txRespGzipMarker, compressed[0])
	require.Less(t, len(compressed), len(plain)/2, "gzip should compress 500-tx DAGTxResp by >2x")
	t.Logf("DAGTxResp gob=%d bytes, gzip=%d bytes (%.2fx)", len(plain), len(compressed), float64(len(plain))/float64(len(compressed)))

	// Receiver auto-detects both plain gob and compressed wire payloads identically.
	for _, payload := range [][]byte{plain, compressed} {
		var decoded message.DAGTxRespMsg
		require.NoError(t, decodeTxResp(payload, &decoded))
		require.Equal(t, bh, decoded.BlockHash)
		require.Equal(t, int64(5), decoded.ShardID)
		require.Equal(t, int64(0), decoded.NodeID)
		require.Equal(t, indexes, decoded.Indexes)
		require.Len(t, decoded.Txs, len(txs))
		for i := range txs {
			h1, err := txHash32(&txs[i])
			require.NoError(t, err)
			h2, err := txHash32(&decoded.Txs[i])
			require.NoError(t, err)
			require.Equal(t, h1, h2)
			require.True(t, txs[i].CreateTime.Equal(decoded.Txs[i].CreateTime))
		}
	}

	// Corrupt / truncated payloads must fail decode.
	var decoded message.DAGTxRespMsg
	require.Error(t, decodeTxResp(compressed[:len(compressed)-1], &decoded))
	corrupt := bytes.Clone(compressed)
	corrupt[len(corrupt)-5] ^= 1
	require.Error(t, decodeTxResp(corrupt, &decoded))

	// Boundary: empty / tiny payload stays uncompressed unchanged.
	emptyOut, err := compactTxResp(nil)
	require.NoError(t, err)
	require.Nil(t, emptyOut)

	small, err := message.WrapMsg(&message.DAGTxRespMsg{BlockHash: bh, Indexes: []uint32{0}, Txs: []transaction.Transaction{txs[0]}})
	require.NoError(t, err)
	smallOut, err := compactTxResp(small.GetPayload())
	require.NoError(t, err)
	require.Equal(t, small.GetPayload(), smallOut)

	// Boundary: oversized plain payload is passed through without panic on encode,
	// and a gzip bomb expanding beyond maxTxRespPlain is rejected on decode.
	var bomb bytes.Buffer
	bomb.WriteByte(txRespGzipMarker)
	gw := gzip.NewWriter(&bomb)
	chunk := make([]byte, 1<<20)
	for range 101 {
		_, err := gw.Write(chunk)
		require.NoError(t, err)
	}
	require.NoError(t, gw.Close())
	require.Error(t, decodeTxResp(bomb.Bytes(), &decoded))
}

func TestTxRespDedupBoundedAndCleanup(t *testing.T) {
	t.Run("per-dest per-block per-index dedup and immediate release", func(t *testing.T) {
		d := newTxRespDedup(100, 5*time.Second)
		bh := sha256.Sum256([]byte("b1"))
		dest1 := nodetopo.NodeInfo{ShardID: 5, NodeID: 1}
		dest2 := nodetopo.NodeInfo{ShardID: 5, NodeID: 2}
		now := time.Now()

		adm, tok1, skip := d.reserve(dest1, bh, []uint32{0, 1, 2, 2}, now)
		require.Equal(t, []uint32{0, 1, 2}, adm)
		require.NotZero(t, tok1)
		require.Zero(t, skip)
		require.Equal(t, 3, d.size())

		// Identical in-flight request to same dest is 100% deduplicated.
		adm2, tok2, skip2 := d.reserve(dest1, bh, []uint32{0, 1, 2}, now.Add(100*time.Millisecond))
		require.Empty(t, adm2)
		require.Zero(t, tok2)
		require.Equal(t, 3, skip2)

		// Partial overlap admits only new indexes under independent token.
		adm3, tok3, skip3 := d.reserve(dest1, bh, []uint32{1, 2, 3, 4}, now.Add(200*time.Millisecond))
		require.Equal(t, []uint32{3, 4}, adm3)
		require.NotZero(t, tok3)
		require.Equal(t, 2, skip3)
		require.Equal(t, 5, d.size())

		// Different destination is completely independent.
		adm4, tok4, skip4 := d.reserve(dest2, bh, []uint32{0, 1, 2}, now.Add(200*time.Millisecond))
		require.Equal(t, []uint32{0, 1, 2}, adm4)
		require.NotZero(t, tok4)
		require.Zero(t, skip4)
		require.Equal(t, 8, d.size())

		// Releasing tok1 frees only {0,1,2} for dest1, preserving tok3 & tok4.
		d.release(tok1)
		d.release(tok1) // idempotent
		require.Equal(t, 5, d.size())

		adm5, tok5, skip5 := d.reserve(dest1, bh, []uint32{0, 3}, now.Add(300*time.Millisecond))
		require.Equal(t, []uint32{0}, adm5)
		require.Equal(t, 1, skip5)

		d.release(tok3)
		d.release(tok4)
		d.release(tok5)
		require.Zero(t, d.size())
		require.Zero(t, d.tokenCount())
	})

	t.Run("bounded memory cap evicts oldest and fails open without truncating replies", func(t *testing.T) {
		const capSlots = 10
		d := newTxRespDedup(capSlots, 10*time.Second)
		dest := nodetopo.NodeInfo{ShardID: 5, NodeID: 1}
		now := time.Now()

		// Insert 50 slots across 5 blocks without releasing; table must stay <= capSlots.
		for b := range 5 {
			bh := sha256.Sum256([]byte{byte(b)})
			idx := make([]uint32, 10)
			for i := range 10 {
				idx[i] = uint32(i)
			}
			adm, tok, _ := d.reserve(dest, bh, idx, now)
			require.Len(t, adm, 10)
			require.NotZero(t, tok)
			require.LessOrEqual(t, d.size(), capSlots)
			require.LessOrEqual(t, d.tokenCount(), capSlots)
		}

		// Single request larger than capSlots still admits all indexes while capping tracked state.
		bigBH := sha256.Sum256([]byte("big"))
		bigIdx := make([]uint32, 25)
		for i := range 25 {
			bigIdx[i] = uint32(i)
		}
		adm, tok, _ := d.reserve(dest, bigBH, bigIdx, now)
		require.Len(t, adm, 25, "real reply must never be truncated by dedup table capacity")
		require.LessOrEqual(t, d.size(), capSlots)
		d.release(tok)
		require.Zero(t, d.size())
		require.Zero(t, d.tokenCount())
	})

	t.Run("TTL expiry preserves timeout retry even if release never ran", func(t *testing.T) {
		d := newTxRespDedup(100, 50*time.Millisecond)
		bh := sha256.Sum256([]byte("ttl"))
		dest := nodetopo.NodeInfo{ShardID: 5, NodeID: 1}
		t0 := time.Now()

		adm1, _, _ := d.reserve(dest, bh, []uint32{0, 1}, t0)
		require.Len(t, adm1, 2)

		// Before TTL: deduplicated.
		adm2, _, skip2 := d.reserve(dest, bh, []uint32{0, 1}, t0.Add(25*time.Millisecond))
		require.Empty(t, adm2)
		require.Equal(t, 2, skip2)

		// After TTL: expired entries purged, retry admitted cleanly.
		adm3, tok3, skip3 := d.reserve(dest, bh, []uint32{0, 1}, t0.Add(60*time.Millisecond))
		require.Equal(t, []uint32{0, 1}, adm3)
		require.Zero(t, skip3)
		d.release(tok3)
		require.Zero(t, d.size())
		require.Zero(t, d.tokenCount())
	})

	t.Run("concurrent reserve and release race safety", func(t *testing.T) {
		d := newTxRespDedup(64, 5*time.Second)
		bh := sha256.Sum256([]byte("race"))
		var wg sync.WaitGroup
		for g := range 8 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				dest := nodetopo.NodeInfo{ShardID: 5, NodeID: int64(id % 3)}
				for i := range 50 {
					idx := []uint32{uint32(i % 10), uint32((i + 1) % 10), uint32((i + 2) % 10)}
					_, tok, _ := d.reserve(dest, bh, idx, time.Now())
					if tok != 0 {
						d.release(tok)
					}
				}
			}(g)
		}
		wg.Wait()
		require.Zero(t, d.size())
		require.Zero(t, d.tokenCount())
	})
}

type faultTxRespConn struct {
	mu           sync.Mutex
	onSend       func(dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg)
	sentPayloads [][]byte
}

func (c *faultTxRespConn) ListenStart() error                      { return nil }
func (c *faultTxRespConn) DrainMsgBuffer() []*rpcserver.WrappedMsg { return nil }
func (c *faultTxRespConn) Close()                                  {}
func (c *faultTxRespConn) SendMsg2Dest(_ context.Context, dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) {
	c.mu.Lock()
	c.sentPayloads = append(c.sentPayloads, bytes.Clone(msg.GetPayload()))
	cb := c.onSend
	c.mu.Unlock()
	if cb != nil {
		cb(dest, msg)
	}
}

func (c *faultTxRespConn) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.sentPayloads)
}

func (c *faultTxRespConn) payload(i int) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sentPayloads[i]
}

func TestTxRespFaultInjectionSendErrorAndInflightDedup(t *testing.T) {
	txs := testTxs(t, 200, 1)[0]
	bh := sha256.Sum256([]byte("fault-block"))
	indexes := make([]uint32, len(txs))
	for i := range txs {
		indexes[i] = uint32(i)
	}

	req := &message.DAGTxReqMsg{BlockHash: bh, Indexes: indexes, ShardID: 0, NodeID: 1}
	var reqBuf bytes.Buffer
	require.NoError(t, gob.NewEncoder(&reqBuf).Encode(req))
	reqBytes := reqBuf.Bytes()

	t.Run("switch OFF keeps legacy uncompressed non-dedup behavior", func(t *testing.T) {
		release := make(chan struct{})
		entered := make(chan struct{}, 2)
		fc := &faultTxRespConn{
			onSend: func(_ nodetopo.NodeInfo, _ *rpcserver.WrappedMsg) {
				entered <- struct{}{}
				<-release
			},
		}
		ob := newOutboxes(network.NewConnHandler(fc))
		defer ob.close()

		n := &Node{
			cfg:     config.ConsensusNodeCfg{DAG: config.DAGCfg{OptimizeTxResp: false}},
			lp:      config.LocalParams{ShardID: 0, NodeID: 0},
			conn:    network.NewConnHandler(fc),
			outbox:  ob,
			shard:   newShardState(),
			compact: newCompactState(),
			ep:      &epochManager{cur: newEpochInstance(0)},
		}
		n.shard.blocks[bh] = &storedBlock{msg: &message.DAGBlockGossipMsg{BlockHash: bh, Block: &block.Block{Body: block.Body{TxList: txs}}}}

		require.NoError(t, n.handleTxReq(context.Background(), reqBytes))
		<-entered
		// Second identical request while first is in-flight is NOT deduplicated when switch is OFF.
		require.NoError(t, n.handleTxReq(context.Background(), reqBytes))
		close(release)

		require.Eventually(t, func() bool { return fc.count() == 2 }, 2*time.Second, 5*time.Millisecond)
		require.NotEqual(t, txRespGzipMarker, fc.payload(0)[0], "OFF mode must send uncompressed gob")
		require.Zero(t, n.compact.fetchDedupSkipped)
	})

	t.Run("switch ON compresses, deduplicates in-flight, and cleans up after send failure for retry", func(t *testing.T) {
		gate := make(chan struct{})
		entered := make(chan struct{}, 4)
		var attempt atomic.Int32
		fc := &faultTxRespConn{
			onSend: func(_ nodetopo.NodeInfo, _ *rpcserver.WrappedMsg) {
				n := attempt.Add(1)
				if n == 1 {
					entered <- struct{}{}
					<-gate // simulate slow/failing first send that never delivers to receiver
				}
			},
		}
		ob := newOutboxes(network.NewConnHandler(fc))
		defer ob.close()

		n := &Node{
			cfg:     config.ConsensusNodeCfg{DAG: config.DAGCfg{OptimizeTxResp: true}},
			lp:      config.LocalParams{ShardID: 0, NodeID: 0},
			conn:    network.NewConnHandler(fc),
			outbox:  ob,
			shard:   newShardState(),
			compact: newCompactState(),
			ep:      &epochManager{cur: newEpochInstance(0)},
		}
		n.compact.txRespDedup = newTxRespDedup(defaultTxRespDedupMaxSlots, defaultTxRespDedupTTL)
		n.out.diagnostics = &trafficDiagnostics{byDestination: make(map[trafficKey]int64)}
		n.shard.blocks[bh] = &storedBlock{msg: &message.DAGBlockGossipMsg{BlockHash: bh, Block: &block.Block{Body: block.Body{TxList: txs}}}}

		// 1. First request enters outbox and blocks mid-RPC.
		require.NoError(t, n.handleTxReq(context.Background(), reqBytes))
		<-entered
		require.Equal(t, len(txs), n.compact.txRespDedup.size())

		// 2. Duplicate retry while first send is still mid-RPC must be deduplicated cleanly.
		require.NoError(t, n.handleTxReq(context.Background(), reqBytes))
		require.Equal(t, int64(len(txs)), n.compact.fetchDedupSkipped)
		require.Equal(t, int64(len(txs)), n.out.diagnostics.txRespDedupSkipped)
		require.Equal(t, 1, fc.count())

		// 3. First send finishes (e.g. RPC failed / packet dropped); in-flight key MUST be cleaned up immediately.
		close(gate)
		require.Eventually(t, func() bool {
			return n.compact.txRespDedup.size() == 0 && n.compact.txRespDedup.tokenCount() == 0
		}, 2*time.Second, 5*time.Millisecond)

		// 4. Subsequent timeout retry MUST succeed and emit compressed payload.
		require.NoError(t, n.handleTxReq(context.Background(), reqBytes))
		require.Eventually(t, func() bool { return fc.count() == 2 }, 2*time.Second, 5*time.Millisecond)
		require.Equal(t, txRespGzipMarker, fc.payload(0)[0], "ON mode must compress large DAGTxResp")
		require.Equal(t, txRespGzipMarker, fc.payload(1)[0])
		require.Greater(t, n.out.diagnostics.txRespSaved, int64(0))
		require.Eventually(t, func() bool {
			return n.compact.txRespDedup.size() == 0 && n.compact.txRespDedup.tokenCount() == 0
		}, 2*time.Second, 5*time.Millisecond)
	})
}

func TestTxRespFaultInjectionDropRecoveryAndStateRootMatch(t *testing.T) {
	// End-to-end 2-shard x 4-node test where:
	// 1. ReceiveTxs forwards from shard-0 coordinator to followers are dropped (followers lack txs);
	// 2. First 3 DAGTxResp replies are dropped on the wire (testing timeout retry recovery);
	// 3. OptimizeTxResp=true compresses replies and deduplicates in-flight sends;
	// 4. All shard-0 followers must recover 100% of txs, clear partial blocks, and reach bit-identical state roots.
	const (
		shards = 2
		nodes  = 4
	)

	h := newHub()
	var dropsRemaining atomic.Int64
	dropsRemaining.Store(3) // drop first 3 DAGTxResp packets on the wire
	h.drop = func(dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) bool {
		if msg.GetMsgType() == message.DAGTxRespMessageType && dropsRemaining.Add(-1) >= 0 {
			return true
		}
		if msg.GetMsgType() == message.ReceiveTxsMessageType && dest.ShardID == 0 && dest.NodeID != 0 {
			return true // force shard-0 followers to recover 100% via DAGTxResp
		}
		return false
	}

	topo := testTopo(shards, nodes)
	cluster := make([]*Node, 0, shards*nodes)
	for s := range shards {
		for n := range nodes {
			me := nodetopo.NodeInfo{ShardID: int64(s), NodeID: int64(n)}
			cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, shards, nodes, config.QuotaModePaper)
			cfg.BlockInterval = 100
			cfg.BlockSizeLimit = 200
			cfg.DAG.LedgerBatchBlocks = 1
			cfg.DAG.PowDifficultyBits = 4
			cfg.DAG.GhostdagK = 18
			cfg.DAG.GhostdagConfirmDepth = 3
			cfg.DAG.CompressTxForward = true
			cfg.DAG.CompactCrossReport = true
			cfg.DAG.CommitteeLivenessFix = true
			cfg.DAG.OutboxBulkSplit = true
			cfg.DAG.OptimizeTxResp = true
			cfg.DAG.CrossTrafficDiagnostics = true

			node, err := NewNode(network.NewConnHandler(&hubConn{h: h, self: me}), topo, cfg, config.LocalParams{ShardID: int64(s), NodeID: int64(n)})
			require.NoError(t, err)
			t.Cleanup(func() { node.closeAll() })
			cluster = append(cluster, node)
		}
	}

	// Inject 120 real inner-shard txs into shard-0 coordinator only (forwards to 0:1..0:3 dropped).
	allTxs := testTxs(t, 240, shards)
	txs := allTxs[0]
	w, err := message.WrapMsg(&message.ReceiveTxsMsg{Txs: txs})
	require.NoError(t, err)
	h.deliver(nodetopo.NodeInfo{ShardID: 0, NodeID: 0}, w)

	ctx := context.Background()
	simNow := time.Now()
	for _, nd := range cluster {
		nd.beginEpoch(ctx, nd.ep.cur, simNow)
	}

	// Drive simulated ticks (advancing simNow by 200 ms per step so txFetchGrace=1s and retry backoff fire).
	for step := range 160 {
		simNow = simNow.Add(200 * time.Millisecond)
		for _, nd := range cluster {
			nd.step(ctx, simNow)
		}
		allDone := true
		for i := range nodes {
			nd := cluster[i]
			if len(nd.ledger.executed) < len(txs) || len(nd.compact.partial) > 0 {
				allDone = false
				break
			}
		}
		if allDone && step > 10 {
			break
		}
	}

	require.LessOrEqual(t, dropsRemaining.Load(), int64(0), "fault injection must have dropped at least 3 DAGTxResp packets")

	coord := cluster[0]
	coordRoot := coord.bc.GetCurHeader().StateRoot
	require.Equal(t, len(txs), len(coord.ledger.executed))
	require.Greater(t, coord.compact.fetchServed, int64(0), "coordinator must have served DAGTxResp")
	require.Greater(t, coord.out.diagnostics.txRespSaved, int64(0), "DAGTxResp compression must have saved bytes")
	require.Zero(t, coord.compact.txRespDedup.size(), "in-flight dedup table must be empty after completion")

	for i := 1; i < nodes; i++ {
		f := cluster[i]
		require.Empty(t, f.compact.partial, "follower %d still has partial blocks", i)
		require.Equal(t, len(txs), len(f.ledger.executed), "follower %d missing executed txs", i)
		require.Greater(t, f.compact.txsFetched, int64(0), "follower %d must have recovered txs via DAGTxResp", i)
		require.Equal(t, coordRoot, f.bc.GetCurHeader().StateRoot, "follower %d state root mismatch", i)
	}
}

func TestTxRespDedupHeldUntilAsyncShaperSendCompletes(t *testing.T) {
	// Proves that when outbox sends through NodeConstrainedP2PConn (whose SendMsg2Dest returns
	// after serialization while the +20ms delay & underlying RPC are still in flight), the
	// txRespDedup key is NOT released prematurely before the underlying send call finishes.
	txs := testTxs(t, 100, 1)[0]
	bh := sha256.Sum256([]byte("async-shaper-block"))
	indexes := make([]uint32, len(txs))
	for i := range txs {
		indexes[i] = uint32(i)
	}

	req := &message.DAGTxReqMsg{BlockHash: bh, Indexes: indexes, ShardID: 0, NodeID: 1}
	var reqBuf bytes.Buffer
	require.NoError(t, gob.NewEncoder(&reqBuf).Encode(req))
	reqBytes := reqBuf.Bytes()

	gate := make(chan struct{})
	entered := make(chan struct{}, 2)
	var calls atomic.Int32
	inner := &faultTxRespConn{
		onSend: func(_ nodetopo.NodeInfo, _ *rpcserver.WrappedMsg) {
			if calls.Add(1) == 1 {
				entered <- struct{}{}
				<-gate
			}
		},
	}

	constrained := shaper.NewNodeConstraint(
		inner,
		nodetopo.NodeInfo{ShardID: 0, NodeID: 0},
		config.NetworkCfg{
			NodeNetConstraintEnabled: true,
			NodeEgressMbps:           1000,
			NodeOneWayDelayMs:        10,
		},
		shaper.WithNodeConstraintFlushTimeout(2*time.Second),
	)
	defer constrained.Close()

	ob := newOutboxes(network.NewConnHandler(constrained))
	defer ob.close()

	n := &Node{
		cfg:     config.ConsensusNodeCfg{DAG: config.DAGCfg{OptimizeTxResp: true}},
		lp:      config.LocalParams{ShardID: 0, NodeID: 0},
		conn:    network.NewConnHandler(constrained),
		outbox:  ob,
		shard:   newShardState(),
		compact: newCompactState(),
		ep:      &epochManager{cur: newEpochInstance(0)},
	}
	n.compact.txRespDedup = newTxRespDedup(defaultTxRespDedupMaxSlots, defaultTxRespDedupTTL)
	n.out.diagnostics = &trafficDiagnostics{byDestination: make(map[trafficKey]int64)}
	n.shard.blocks[bh] = &storedBlock{msg: &message.DAGBlockGossipMsg{BlockHash: bh, Block: &block.Block{Body: block.Body{TxList: txs}}}}

	require.NoError(t, n.handleTxReq(context.Background(), reqBytes))
	// Wait until the underlying transport send has actually been entered (meaning outbox.drain's
	// call to constrained.SendMsg2Dest has already returned!).
	<-entered

	// Dedup key MUST still be active while underlying send is blocked!
	require.Equal(t, len(txs), n.compact.txRespDedup.size(), "dedup key must not be released before underlying send finishes")
	require.NoError(t, n.handleTxReq(context.Background(), reqBytes))
	require.Equal(t, int64(len(txs)), n.compact.fetchDedupSkipped)
	require.Equal(t, 1, inner.count())

	// Release underlying send -> dedup key is released immediately and subsequent retry succeeds.
	close(gate)
	require.Eventually(t, func() bool {
		return n.compact.txRespDedup.size() == 0 && n.compact.txRespDedup.tokenCount() == 0
	}, 2*time.Second, 5*time.Millisecond)

	require.NoError(t, n.handleTxReq(context.Background(), reqBytes))
	require.Eventually(t, func() bool { return inner.count() == 2 }, 2*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool {
		return n.compact.txRespDedup.size() == 0 && n.compact.txRespDedup.tokenCount() == 0
	}, 2*time.Second, 5*time.Millisecond)
}

func TestTxRespHandleBoundariesInvalidIndexesCorruptAndBomb(t *testing.T) {
	txs := testTxs(t, 4, 1)[0]
	bh := sha256.Sum256([]byte("boundary-block"))
	hashes := make([][32]byte, 2)
	for i := range 2 {
		h, err := txHash32(&txs[i])
		require.NoError(t, err)
		hashes[i] = h
	}

	n := &Node{
		cfg:     config.ConsensusNodeCfg{DAG: config.DAGCfg{OptimizeTxResp: true}},
		lp:      config.LocalParams{ShardID: 0, NodeID: 1},
		shard:   newShardState(),
		compact: newCompactState(),
	}
	n.out.diagnostics = &trafficDiagnostics{byDestination: make(map[trafficKey]int64)}
	n.compact.partial[bh] = &partialBlock{
		msg:    &message.DAGBlockGossipMsg{BlockHash: bh, Block: &block.Block{}},
		hashes: hashes,
		txs:    make([]*transaction.Transaction, 2),
	}

	wrap := func(m *message.DAGTxRespMsg) []byte {
		w, err := message.WrapMsg(m)
		require.NoError(t, err)
		return w.GetPayload()
	}

	// 1. Mismatched len(Indexes) != len(Txs) rejected safely.
	require.NoError(t, n.handleTxResp(context.Background(), wrap(&message.DAGTxRespMsg{
		BlockHash: bh, Indexes: []uint32{0}, Txs: []transaction.Transaction{txs[0], txs[1]},
	})))
	require.Equal(t, int64(2), n.out.diagnostics.replyInvalid)
	require.Zero(t, n.compact.txsFetched)

	// 2. Out-of-bounds index (99 >= len(p.txs)) and hash mismatch (txs[2] at slot 0) both rejected.
	require.NoError(t, n.handleTxResp(context.Background(), wrap(&message.DAGTxRespMsg{
		BlockHash: bh, Indexes: []uint32{99, 0}, Txs: []transaction.Transaction{txs[0], txs[2]},
	})))
	require.Equal(t, int64(4), n.out.diagnostics.replyInvalid)
	require.Zero(t, n.compact.txsFetched)
	require.Nil(t, n.compact.partial[bh].txs[0])

	// 3. Corrupt gzip payload returns error cleanly.
	require.Error(t, n.handleTxResp(context.Background(), []byte{txRespGzipMarker, 0x1f, 0x8b, 0xff}))

	// 4. Decompression bomb exceeding maxTxRespPlain returns error cleanly.
	var bomb bytes.Buffer
	bomb.WriteByte(txRespGzipMarker)
	gw, err := gzip.NewWriterLevel(&bomb, gzip.BestSpeed)
	require.NoError(t, err)
	chunk := make([]byte, 1<<20)
	for range 101 {
		_, err = gw.Write(chunk)
		require.NoError(t, err)
	}
	require.NoError(t, gw.Close())
	require.Error(t, n.handleTxResp(context.Background(), bomb.Bytes()))
	require.Contains(t, n.compact.partial, bh, "invalid messages must not corrupt parked partial block")
}
