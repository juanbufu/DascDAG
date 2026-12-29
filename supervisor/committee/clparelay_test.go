package committee

import (
	"bytes"
	"context"
	"encoding/gob"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/partition"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/txsource/csvsource"
)

type clpaRecordedSend struct {
	dest nodetopo.NodeInfo
	msg  *rpcserver.WrappedMsg
}

type clpaTestTransport struct {
	mu   sync.Mutex
	sent []clpaRecordedSend
}

func (c *clpaTestTransport) ListenStart() error                      { return nil }
func (c *clpaTestTransport) DrainMsgBuffer() []*rpcserver.WrappedMsg { return nil }
func (c *clpaTestTransport) Close()                                  {}
func (c *clpaTestTransport) SendMsg2Dest(_ context.Context, dest nodetopo.NodeInfo, msg *rpcserver.WrappedMsg) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, clpaRecordedSend{dest, msg})
}

func TestCLPARelayLocalInjectionAndEpochGate(t *testing.T) {
	ctx := t.Context()
	const nShards = 2
	var batchSize int64 = 1
	source := os.Getenv("XDAG_ETH_TEST_CSV")
	if source == "" {
		source = "../txsource/csvsource/testdata.csv"
	} else {
		batchSize = 128
	}
	const iterations = 2
	maxTxs := batchSize * iterations
	base, err := csvsource.NewCSVSource(source, true)
	require.NoError(t, err)
	txs, err := base.ReadTxs(maxTxs)
	require.NoError(t, err)
	require.Len(t, txs, int(maxTxs))

	ipTable := map[int64]map[int64]string{
		0: {0: "127.0.0.1:1"}, 1: {0: "127.0.0.2:1"},
		nodetopo.InjectorShardID: {0: "127.0.0.1:2", 1: "127.0.0.2:2"},
	}
	require.NoError(t, message.EnableRefInjection(ipTable))
	topology := nodetopo.NewTopoGetter(map[int64]nodetopo.NodeInfo{0: {}, 1: {ShardID: 1}}, nil)
	for _, scheme := range []string{config.CLPARelayConsensus, config.ShardCutterFTLConsensus} {
		t.Run(scheme, func(t *testing.T) {
			wire := &clpaTestTransport{}
			cfg := config.SupervisorCfg{
				SystemCfg:   config.SystemCfg{ShardNum: nShards, ConsensusType: scheme, ReportMode: "local", InjectMode: "local"},
				TxSourceCfg: config.TxSourceCfg{TxSourceType: csvsource.Key, TxSourceFile: source, ExcludeContractTxs: true},
				TxNumber:    maxTxs, TxInjectionSpeed: batchSize, EpochDuration: 50,
			}
			committee, err := NewCLPARelayCommittee(network.NewConnHandler(wire), topology, cfg)
			require.NoError(t, err)
			require.NoError(t, message.InitReportRecorder(t.TempDir(), 0, 0, true))
			t.Cleanup(message.CloseReportRecorder)
			sendReport := func(s, epoch int64, local, relay1, relay2 []transaction.Transaction) {
				t.Helper()
				report, err := message.WrapBlockReport(&message.RelayBlockInfoMsg{
					ShardID: s, Epoch: epoch, InnerShardTxs: local, Relay1Txs: relay1, Relay2Txs: relay2,
				})
				require.NoError(t, err)
				require.NoError(t, committee.HandleMsg(ctx, report))
			}
			checkInject := func(first int64) {
				t.Helper()
				seen := make(map[uint64]bool)
				for _, sent := range wire.sent {
					require.Equal(t, message.TxRefBatchMessageType, sent.msg.GetMsgType())
					var batch message.TxRefBatchMsg
					require.NoError(t, gob.NewDecoder(bytes.NewReader(sent.msg.GetPayload())).Decode(&batch))
					require.Equal(t, nodetopo.NodeInfo{ShardID: nodetopo.InjectorShardID, NodeID: batch.DestShard}, sent.dest)
					require.Empty(t, batch.Full)
					for _, ref := range batch.Refs {
						require.Greater(t, int64(ref.Nonce), first)
						require.LessOrEqual(t, int64(ref.Nonce), first+batchSize)
						require.False(t, seen[ref.Nonce])
						tx, err := message.RebuildTx(&txs[ref.Nonce-1], ref)
						require.NoError(t, err)
						require.EqualValues(t, batch.DestShard, committee.state.GetVertexLocation(partition.Vertex{Addr: tx.Sender}))
						seen[ref.Nonce] = true
					}
				}
				require.Len(t, seen, int(batchSize))
				wire.sent = nil
			}

			require.NoError(t, committee.SendTxsAndConsensus(ctx))
			checkInject(0)
			// Local lean reports contribute CLPA graph edges at finality, not at relay-1.
			sendReport(0, 0, nil, txs[:batchSize], nil)
			require.Zero(t, committee.finalized)
			sendReport(1, 0, nil, nil, txs[:batchSize])
			require.Equal(t, batchSize, committee.finalized)
			committee.lastRunTime = time.Now().Add(-51 * time.Second)
			require.NoError(t, committee.SendTxsAndConsensus(ctx))
			require.Len(t, wire.sent, nShards)
			for _, sent := range wire.sent {
				require.Equal(t, message.CLPARepartitionStartMessageType, sent.msg.GetMsgType())
				var plan message.CLPARepartitionStartMsg
				require.NoError(t, gob.NewDecoder(bytes.NewReader(sent.msg.GetPayload())).Decode(&plan))
				require.EqualValues(t, 1, plan.Epoch)
				if batchSize > 1 {
					require.NotEmpty(t, plan.ModifiedMap, "Ethereum graph must produce actual account migrations")
				}
			}
			wire.sent = nil
			sendReport(0, 1, nil, nil, nil)
			require.NoError(t, committee.SendTxsAndConsensus(ctx))
			if scheme == config.CLPARelayConsensus {
				require.Empty(t, wire.sent, "coarse CLPA waits for every shard")
				require.Equal(t, batchSize, committee.unsentTxNum)
			} else {
				checkInject(batchSize)
				require.Zero(t, committee.unsentTxNum, "FTL can continue admitting transfers")
			}
			require.False(t, committee.ShouldStop())
			sendReport(1, 1, nil, nil, nil)
			require.NoError(t, committee.SendTxsAndConsensus(ctx))
			if scheme == config.CLPARelayConsensus {
				checkInject(batchSize)
			}
			for range nShards * stopThresholdPerShard {
				sendReport(0, 1, nil, nil, nil)
			}
			require.False(t, committee.ShouldStop(), "in-flight credits can outlast the quiet-block threshold")
			sendReport(1, 1, txs[batchSize:], nil, nil)
			for range nShards * stopThresholdPerShard {
				sendReport(0, 1, nil, nil, nil)
			}
			require.True(t, committee.ShouldStop())
		})
	}
}
