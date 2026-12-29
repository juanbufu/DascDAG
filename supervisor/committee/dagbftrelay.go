package committee

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"log/slog"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// ShardedDAGBFTCommittee drives tx injection and stop detection for sharded_dagbft (SharDAG / Bullshark).
// It reuses StaticRelayCommittee's static hash-sharded tx injection, while strictly requiring 100%
// of injected transactions to reach final destination commit (inner + relay2 >= TxNumber) before
// allowing the supervisor to stop.
type ShardedDAGBFTCommittee struct {
	*StaticRelayCommittee
	finalized int64
}

func NewShardedDAGBFTCommittee(
	conn *network.ConnHandler,
	r nodetopo.NodeMapper,
	cfg config.SupervisorCfg,
) (*ShardedDAGBFTCommittee, error) {
	src, err := NewStaticRelayCommittee(conn, r, cfg)
	if err != nil {
		return nil, err
	}

	return &ShardedDAGBFTCommittee{StaticRelayCommittee: src}, nil
}

func (d *ShardedDAGBFTCommittee) HandleMsg(_ context.Context, msg *rpcserver.WrappedMsg) error {
	if msg.GetMsgType() != message.RelayBlockInfoMessageType {
		slog.Info("unknown expected msg type", "type", msg.GetMsgType())
		return nil
	}

	var bInfo message.RelayBlockInfoMsg
	if err := gob.NewDecoder(bytes.NewReader(msg.GetPayload())).Decode(&bInfo); err != nil {
		return fmt.Errorf("decode relayBlockInfoMsg: %w", err)
	}

	inner, _, relay2 := bInfo.Counts()
	d.finalized += int64(inner + relay2)

	if d.unsentTxNum <= 0 && relayTxCount(&bInfo) == 0 {
		d.sl.stopCnt++
	} else if d.unsentTxNum <= 0 {
		d.sl.stopCnt = 0
	}

	return nil
}

func (d *ShardedDAGBFTCommittee) ShouldStop() bool {
	return d.unsentTxNum <= 0 && d.finalized >= d.cfg.TxNumber && d.sl.stopCnt >= d.sl.stopThreshold
}
