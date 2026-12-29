package xdag

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

func TestP2DefaultSwitchesOff(t *testing.T) {
	var d config.DAGCfg
	require.False(t, d.CommitteeLivenessFix)
	require.False(t, d.OutboxBulkSplit)
	require.False(t, d.CompactCrossReport)
	require.False(t, d.CompressTxForward)
	require.False(t, d.CrossTrafficDiagnostics)
}

func makeCommitteeFixture(t *testing.T, shardNum, nodeNum int64, epoch uint64) (*identities, *committee.Committee, []nodetopo.NodeInfo) {
	t.Helper()
	ids, err := newIdentities(shardNum, nodeNum)
	require.NoError(t, err)

	members := make([]nodetopo.NodeInfo, 0, shardNum)
	certs := make([]*committee.Certificate, 0, shardNum)
	for s := range shardNum {
		id, ok := ids.node(s, 0)
		require.True(t, ok)
		members = append(members, nodetopo.NodeInfo{ShardID: s, NodeID: 0})
		certs = append(certs, id.cert)
	}
	com, err := committee.NewCommittee(epoch, certs)
	require.NoError(t, err)
	return ids, com, members
}

func TestBugACoordinatorAdoptsOwnBatchesOnCommitteeEntry(t *testing.T) {
	for _, fixOn := range []bool{false, true} {
		name := "fix_off"
		if fixOn {
			name = "fix_on"
		}
		t.Run(name, func(t *testing.T) {
			ids, com, members := makeCommitteeFixture(t, 4, 4, 3)
			self, ok := ids.node(1, 0)
			require.True(t, ok)

			h := newHub()
			conn := network.NewConnHandler(&hubConn{h: h, self: nodetopo.NodeInfo{ShardID: 1, NodeID: 0}})
			cfg := config.ConsensusNodeCfg{
				BlockchainCfg: config.BlockchainCfg{SystemCfg: config.SystemCfg{
					ShardNum: 4, NodeNum: 4, BlockSizeLimit: 5000,
				}},
				BlockInterval: 2000,
				DAG: config.DAGCfg{
					CrossViaCommittee:    true,
					CommitteeLivenessFix: fixOn,
				},
			}
			lp := config.LocalParams{ShardID: 1, NodeID: 0}
			ep, err := newEpochManager(cfg, lp, ids)
			require.NoError(t, err)

			inst := newEpochInstance(3)
			inst.active = true
			inst.com = com
			inst.members = members
			inst.seat = 1
			ep.cur = inst

			txHash := sha256.Sum256([]byte("own-batch-tx-1"))
			unackedHdr := &committee.BatchHeader{
				SrcShard: 1,
				ID:       39,
				Entries:  []committee.CrossEntry{{Hash: txHash, DstShard: 2, CreateNs: 100}},
			}
			unackedHdr.Sign(self.priv)
			unackedHB := &heldBatch{hdr: unackedHdr, digest: unackedHdr.Digest()}

			archivedHdr := &committee.BatchHeader{
				SrcShard: 1,
				ID:       38,
				Entries:  []committee.CrossEntry{{Hash: sha256.Sum256([]byte("archived")), DstShard: 2, CreateNs: 90}},
			}
			archivedHdr.Sign(self.priv)
			archivedHB := &heldBatch{hdr: archivedHdr, digest: archivedHdr.Digest()}

			n := &Node{
				conn:   conn,
				cfg:    cfg,
				lp:     lp,
				ids:    ids,
				self:   self,
				ep:     ep,
				cross:  newCrossState(),
				ledger: &ledgerState{executed: map[[32]byte]struct{}{txHash: {}}},
			}
			// Simulate coordinator was NOT in epoch 2 committee: batches exist in unacked/archive, not store.
			n.cross.nextID = 40
			n.cross.unacked[39] = unackedHB
			n.cross.archive[38] = archivedHB
			n.cross.ackEpoch[38] = 2
			n.cross.done[batchKey{1, 38}] = true

			n.beginCrossEpoch(context.Background(), inst, time.Now())

			prop := committee.NewRegularProposal(3, 0, [32]byte{}, []committee.BatchRef{unackedHdr.Ref(unackedHB.digest)})
			vErr := n.validateRegular(prop)

			if fixOn {
				require.NoError(t, vErr, "coordinator must immediately hold its own unacked batch upon entering committee")
				require.Empty(t, n.cross.want, "no self-fetch wanted")
				require.NotNil(t, n.cross.store[batchKey{1, 39}])
				require.NotNil(t, n.cross.store[batchKey{1, 38}], "archived own batch also placed in store without requeueing")
				require.False(t, n.cross.queued[batchKey{1, 38}], "already-done archived batch must not be queued")
			} else {
				require.ErrorContains(t, vErr, "not held yet")
				require.Contains(t, n.cross.want, batchKey{1, 39})
			}
		})
	}

	t.Run("onInventory directly adopts matching own batch when fix is enabled", func(t *testing.T) {
		ids, com, members := makeCommitteeFixture(t, 4, 4, 3)
		self, _ := ids.node(2, 0)
		cfg := config.ConsensusNodeCfg{
			BlockchainCfg: config.BlockchainCfg{SystemCfg: config.SystemCfg{ShardNum: 4, NodeNum: 4}},
			BlockInterval: 2000,
			DAG:           config.DAGCfg{CommitteeLivenessFix: true},
		}
		lp := config.LocalParams{ShardID: 2, NodeID: 0}
		ep, err := newEpochManager(cfg, lp, ids)
		require.NoError(t, err)
		ep.cur = newEpochInstance(3)
		ep.cur.active, ep.cur.com, ep.cur.members, ep.cur.seat = true, com, members, 2

		hdr := &committee.BatchHeader{SrcShard: 2, ID: 41, Entries: []committee.CrossEntry{{DstShard: 0}}}
		hdr.Sign(self.priv)
		hb := &heldBatch{hdr: hdr, digest: hdr.Digest()}

		n := &Node{cfg: cfg, lp: lp, ids: ids, self: self, ep: ep, cross: newCrossState()}
		n.cross.unacked[41] = hb

		n.onInventory([]committee.BatchRef{hdr.Ref(hb.digest)})
		require.NotNil(t, n.cross.store[batchKey{2, 41}])
		require.True(t, n.cross.queued[batchKey{2, 41}])
	})
}

func TestBugBPassiveViewAdvanceResetsVCDeadline(t *testing.T) {
	for _, fixOn := range []bool{false, true} {
		name := "fix_off"
		if fixOn {
			name = "fix_on"
		}
		t.Run(name, func(t *testing.T) {
			ids, com, members := makeCommitteeFixture(t, 4, 4, 1) // L=4, f=1, f+1=2
			self, _ := ids.node(3, 0)
			h := newHub()
			conn := network.NewConnHandler(&hubConn{h: h, self: nodetopo.NodeInfo{ShardID: 3, NodeID: 0}})
			cfg := config.ConsensusNodeCfg{
				BlockchainCfg: config.BlockchainCfg{SystemCfg: config.SystemCfg{
					ShardNum: 4, NodeNum: 4, BlockSizeLimit: 5000,
				}},
				BlockInterval: 2000, // viewTimeout = 4s
				DAG:           config.DAGCfg{CommitteeLivenessFix: fixOn},
			}
			lp := config.LocalParams{ShardID: 3, NodeID: 0}
			ep, err := newEpochManager(cfg, lp, ids)
			require.NoError(t, err)

			inst := newEpochInstance(1)
			inst.active, inst.com, inst.members, inst.seat = true, com, members, 3
			ep.cur = inst

			n := &Node{
				conn:   conn,
				cfg:    cfg,
				lp:     lp,
				ids:    ids,
				self:   self,
				ep:     ep,
				cross:  newCrossState(),
				ledger: newLedgerState(nil),
			}
			n.newSeqReplica(context.Background(), inst)

			// Put pending work in the queue so hasRootWork(inst) == true, and expire old view-0 vcDeadline.
			hdr := &committee.BatchHeader{SrcShard: 0, ID: 0, Entries: []committee.CrossEntry{{DstShard: 1}}}
			hb := &heldBatch{hdr: hdr, digest: hdr.Digest()}
			n.cross.store[batchKey{0, 0}] = hb
			n.cross.queue = []committee.BatchRef{hdr.Ref(hb.digest)}

			now := time.Now()
			inst.vcDeadline = now.Add(-5 * time.Millisecond)

			// Deliver f+1 = 2 ViewChange(view=1) messages from seats 0 and 2 -> seat 3 passively joins view 1.
			for _, seat := range []int{0, 2} {
				peer, _ := ids.node(int64(seat), 0)
				vc := &committee.CommitteeMsg{
					Type: committee.MsgViewChange, Epoch: 1, Seq: 0, View: 1,
					Sender: seat, Cert: com.Members[seat],
				}
				committee.SignCommitteeMsg(vc, peer.priv)
				n.onCommitteeMsg(context.Background(), vc)
			}

			require.Equal(t, uint64(1), inst.replica.View())

			// Immediate epochTick must NOT cascade to view 2 when fix is enabled.
			require.NoError(t, n.epochTick(context.Background(), now))
			if fixOn {
				require.Equal(t, uint64(1), inst.replica.View(), "vcDeadline reset prevents millisecond cascade to view 2")
				require.True(t, inst.vcDeadline.After(now.Add(2*time.Second)))
			} else {
				require.Equal(t, uint64(2), inst.replica.View(), "legacy cascades immediately to view 2")
			}
		})
	}
}

func TestBugCNewViewRetryThroughEpochRetryBuffered(t *testing.T) {
	ids, com, members := makeCommitteeFixture(t, 4, 4, 2)
	self, _ := ids.node(2, 0)
	h := newHub()
	conn := network.NewConnHandler(&hubConn{h: h, self: nodetopo.NodeInfo{ShardID: 2, NodeID: 0}})
	cfg := config.ConsensusNodeCfg{
		BlockchainCfg: config.BlockchainCfg{SystemCfg: config.SystemCfg{
			ShardNum: 4, NodeNum: 4, BlockSizeLimit: 5000,
		}},
		BlockInterval: 2000,
		DAG:           config.DAGCfg{CommitteeLivenessFix: true},
	}
	lp := config.LocalParams{ShardID: 2, NodeID: 0}
	ep, err := newEpochManager(cfg, lp, ids)
	require.NoError(t, err)

	inst := newEpochInstance(2)
	inst.active, inst.com, inst.members, inst.seat = true, com, members, 2
	ep.cur = inst

	n := &Node{
		conn:   conn,
		cfg:    cfg,
		lp:     lp,
		ids:    ids,
		self:   self,
		ep:     ep,
		cross:  newCrossState(),
		ledger: newLedgerState(nil),
	}
	n.newSeqReplica(context.Background(), inst)

	// Seat 2 triggers view change to view 1.
	_, err = inst.replica.TriggerViewChange()
	require.NoError(t, err)
	require.Equal(t, uint64(1), inst.replica.View())
	require.True(t, inst.replica.InViewChange())

	// Build a valid NewView(view=1) from primary seat 1 referencing batch (src=0, id=5) not yet held by seat 2.
	p0, _ := ids.node(0, 0)
	hdr := &committee.BatchHeader{SrcShard: 0, ID: 5, Entries: []committee.CrossEntry{{DstShard: 3}}}
	hdr.Sign(p0.priv)
	hb := &heldBatch{hdr: hdr, digest: hdr.Digest()}
	prop := committee.NewRegularProposal(2, 0, [32]byte{}, []committee.BatchRef{hdr.Ref(hb.digest)})

	var vcs []*committee.CommitteeMsg
	for _, seat := range []int{0, 1, 2} {
		peer, _ := ids.node(int64(seat), 0)
		vc := &committee.CommitteeMsg{
			Type: committee.MsgViewChange, Epoch: 2, Seq: 0, View: 1,
			Sender: seat, Cert: com.Members[seat],
		}
		committee.SignCommitteeMsg(vc, peer.priv)
		vcs = append(vcs, vc)
	}
	p1, _ := ids.node(1, 0)
	nv := &committee.CommitteeMsg{
		Type: committee.MsgNewView, Epoch: 2, Seq: 0, View: 1,
		Digest: prop.Digest(), Sender: 1, Cert: com.Members[1],
		Proposal: prop, ViewChanges: vcs,
	}
	committee.SignCommitteeMsg(nv, p1.priv)

	// First delivery: missing batch -> rejected and buffered in inst.retry; replica stays inViewChange.
	n.onCommitteeMsg(context.Background(), nv)
	require.Len(t, inst.retry, 1)
	require.True(t, inst.replica.InViewChange())
	require.Contains(t, n.cross.want, batchKey{0, 5})

	// Missing batch arrives; retryBuffered replays NewView -> succeeds and emits Prepare!
	n.acceptBatch(hb)
	n.retryBuffered(context.Background(), inst)
	require.Empty(t, inst.retry)
	require.False(t, inst.replica.InViewChange())
	require.Equal(t, uint64(1), inst.replica.View())
	require.Equal(t, 3, h.sent[message.CommitteePrepareMessageType], "Prepare broadcast to the 3 other committee members")
}

func TestTrapEShardRootResendInterval(t *testing.T) {
	for _, fixOn := range []bool{false, true} {
		name := "fix_off"
		if fixOn {
			name = "fix_on"
		}
		t.Run(name, func(t *testing.T) {
			ids, com, members := makeCommitteeFixture(t, 4, 4, 1)
			self, _ := ids.node(0, 0)
			h := newHub()
			conn := network.NewConnHandler(&hubConn{h: h, self: nodetopo.NodeInfo{ShardID: 0, NodeID: 0}})
			cfg := config.ConsensusNodeCfg{
				BlockchainCfg: config.BlockchainCfg{SystemCfg: config.SystemCfg{
					ShardNum: 4, NodeNum: 4, BlockSizeLimit: 5000,
				}},
				BlockInterval: 2000, // viewTimeout = 4s
				DAG: config.DAGCfg{
					DelayBoundMs:         100, // cutLag = 600ms
					CommitteeLivenessFix: fixOn,
				},
			}
			lp := config.LocalParams{ShardID: 0, NodeID: 0}
			ep, err := newEpochManager(cfg, lp, ids)
			require.NoError(t, err)

			t0 := time.Now()
			inst := newEpochInstance(1)
			inst.active, inst.closed, inst.rootSent = true, true, true
			inst.com, inst.members, inst.seat = com, members, -1
			inst.rootSentAt = t0
			inst.rootSentSeq = 1
			ep.cur = inst

			ledger := newLedgerState(nil)
			cut2 := cutRoot{
				cut:    sha256.Sum256([]byte("cut-2")),
				root:   sha256.Sum256([]byte("root-2")),
				height: 2,
				seq:    2,
				tsNs:   uint64(t0.Add(-2 * time.Second).UnixNano()),
			}
			ledger.cutOrder = append(ledger.cutOrder, cut2.cut)
			ledger.cutRoots[cut2.cut] = cut2

			n := &Node{
				conn:   conn,
				cfg:    cfg,
				lp:     lp,
				ids:    ids,
				self:   self,
				ep:     ep,
				cross:  newCrossState(),
				ledger: ledger,
			}

			// At t0 + viewTimeout/2 (2s), newer clean cut should be re-sent iff fix is on.
			require.NoError(t, n.epochTick(context.Background(), t0.Add(ep.viewTimeout()/2)))
			if fixOn {
				require.Equal(t, uint64(2), inst.rootSentSeq, "newer clean cut re-reported at viewTimeout/2")
				require.Positive(t, h.sent[message.CommitteeShardRootMessageType])
			} else {
				require.Equal(t, uint64(1), inst.rootSentSeq, "legacy waits full viewTimeout")
				require.Zero(t, h.sent[message.CommitteeShardRootMessageType])
			}
		})
	}
}

func TestCrossReportInflightDedupEndToEnd(t *testing.T) {
	ids, com, members := makeCommitteeFixture(t, 4, 4, 1)
	self, _ := ids.node(0, 0)
	gc := &gateConn{started: make(chan string, 10), release: make(chan struct{})}
	conn := network.NewConnHandler(gc)
	ob := newOutboxes(conn)

	cfg := config.ConsensusNodeCfg{
		BlockchainCfg: config.BlockchainCfg{SystemCfg: config.SystemCfg{
			ShardNum: 4, NodeNum: 4, BlockSizeLimit: 5000,
		}},
		BlockInterval: 2000,
		DAG: config.DAGCfg{
			CommitteeLivenessFix:    true,
			CrossTrafficDiagnostics: true,
		},
	}
	lp := config.LocalParams{ShardID: 0, NodeID: 0}
	ep, err := newEpochManager(cfg, lp, ids)
	require.NoError(t, err)
	ep.cur = newEpochInstance(1)
	ep.cur.active, ep.cur.com, ep.cur.members, ep.cur.seat = true, com, members[:2], 0 // only 0:0 and 1:0

	hdr := &committee.BatchHeader{SrcShard: 0, ID: 7, Entries: []committee.CrossEntry{{DstShard: 1}}}
	hdr.Sign(self.priv)
	hb := &heldBatch{hdr: hdr, digest: hdr.Digest()}

	n := &Node{
		conn:   conn,
		outbox: ob,
		cfg:    cfg,
		lp:     lp,
		ids:    ids,
		self:   self,
		ep:     ep,
		cross:  newCrossState(),
	}
	n.out.diagnostics = &trafficDiagnostics{byDestination: make(map[trafficKey]int64)}
	n.cross.unacked[7] = hb

	// 1. Initial send to 1:0 enters outbox and blocks in SendMsg2Dest.
	require.NoError(t, n.sendBatchHeader(context.Background(), hb, nil))
	require.Equal(t, message.CrossReportMessageType, <-gc.started)
	require.EqualValues(t, 1, n.out.msgs[message.CrossReportMessageType])
	initialBytes := n.out.bytes[message.CrossReportMessageType]
	require.Positive(t, initialBytes)

	// 2. While Initial is in-flight to 1:0, Repair request from 1:0 for (0, 7) is skipped cleanly.
	var buf bytes.Buffer
	require.NoError(t, gob.NewEncoder(&buf).Encode(&message.CrossBatchReqMsg{
		ShardID: 1, NodeID: 0, SrcShard: 0, IDs: []uint64{7},
	}))
	require.NoError(t, n.handleCrossBatchReq(context.Background(), buf.Bytes()))
	require.EqualValues(t, 1, n.out.msgs[message.CrossReportMessageType], "duplicate repair not counted")
	require.Equal(t, initialBytes, n.out.bytes[message.CrossReportMessageType])
	require.Zero(t, n.out.diagnostics.byDestination[trafficKey{"CrossReportRepair", nodetopo.NodeInfo{ShardID: 1, NodeID: 0}}])

	// 3. Unblock Initial RPC; once complete, a genuine Repair request from 1:0 IS sent and counted.
	close(gc.release)
	d1 := nodetopo.NodeInfo{ShardID: 1, NodeID: 0}
	k := outboxDedupKey{dest: d1, shard: 0, id: 7, set: true}
	require.Eventually(t, func() bool { return !ob.hasInflight(k) }, time.Second, 5*time.Millisecond)

	require.NoError(t, n.handleCrossBatchReq(context.Background(), buf.Bytes()))
	ob.close()
	require.EqualValues(t, 2, n.out.msgs[message.CrossReportMessageType], "genuine retry after completion is sent")
	require.Positive(t, n.out.diagnostics.byDestination[trafficKey{"CrossReportRepair", d1}])
	require.Len(t, gc.sent, 2)
}

func TestP2FullStackClusterAgreement(t *testing.T) {
	asyncSendDefault = true
	defer func() { asyncSendDefault = false }()

	cfg := testCfg(t, config.DualGHOSTDAGRelayConsensus, 2, 4, config.QuotaModePaper)
	cfg.DAG.BlockTiming = "poisson"
	cfg.DAG.PoissonSeed = 20261215
	cfg.DAG.CrossViaCommittee = true
	cfg.DAG.CompactCrossReport = true
	cfg.DAG.CompressTxForward = true
	cfg.DAG.CommitteeLivenessFix = true
	cfg.DAG.OutboxBulkSplit = true
	cfg.DAG.CrossTrafficDiagnostics = true

	c := newCluster(t, cfg)
	v := runWorkload(t, c, 300, 2)
	for range 40 {
		c.step()
		time.Sleep(time.Millisecond)
		c.collectSupervisor(t, v)
	}

	for _, n := range c.nodes {
		require.Equal(t, c.nodes[n.lp.ShardID*4].ledger.rootHistory, n.ledger.rootHistory)
	}
}
