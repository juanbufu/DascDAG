package committee

import (
	"context"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// DualLayerRelayCommittee is the supervisor committee of the dual-layer DAG consensus types.
// Tx injection and the stop rule are exactly those of StaticRelayCommittee (static account
// locations, relay cross-shard txs, ShardNum*stopThresholdPerShard consecutive empty batches);
// it only consumes the DAG telemetry messages, which are measured by dagstats.
type DualLayerRelayCommittee struct {
	*StaticRelayCommittee
}

func NewDualLayerRelayCommittee(
	conn *network.ConnHandler,
	r nodetopo.NodeMapper,
	cfg config.SupervisorCfg,
) (*DualLayerRelayCommittee, error) {
	src, err := NewStaticRelayCommittee(conn, r, cfg)
	if err != nil {
		return nil, err
	}

	return &DualLayerRelayCommittee{StaticRelayCommittee: src}, nil
}

func (d *DualLayerRelayCommittee) HandleMsg(ctx context.Context, msg *rpcserver.WrappedMsg) error {
	if msg.GetMsgType() == message.DAGMetricReportMessageType {
		return nil // telemetry only, handled by the measure module
	}

	return d.StaticRelayCommittee.HandleMsg(ctx, msg)
}
