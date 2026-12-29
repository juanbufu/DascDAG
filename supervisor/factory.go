package supervisor

import (
	"fmt"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/measure"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/measure/brokerstats"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/measure/dagstats"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/measure/relaystats"
)

// NewMeasure returns the measurement module of the consensus type (also used by cmd/measurereplay).
func NewMeasure(cfg config.SupervisorCfg) (measure.Measure, error) {
	var (
		ms  measure.Measure
		err error
	)

	switch cfg.ConsensusType {
	case config.StaticRelayConsensus:
		ms, err = relaystats.NewRelayStats(cfg.ResultOutputDir)
	case config.CLPARelayConsensus, config.ShardCutterFTLConsensus, config.ShardedDAGBFTConsensus:
		ms, err = relaystats.NewCLPARelayStats(cfg.ResultOutputDir)
	case config.StaticBrokerConsensus, config.CLPABrokerConsensus:
		ms, err = brokerstats.NewBrokerStats(cfg.ResultOutputDir)
	case config.DualDAGKnightRelayConsensus, config.DualGHOSTDAGRelayConsensus:
		ms, err = dagstats.NewDAGStats(cfg.ResultOutputDir)
	default:
		return nil, fmt.Errorf("undefined consensus type: %s", cfg.ConsensusType)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to initialize the measure module: %w", err)
	}

	return ms, nil
}

func newCommittee(conn *network.ConnHandler, r nodetopo.NodeMapper, cfg config.SupervisorCfg) (committee.Committee, error) {
	var (
		com committee.Committee
		err error
	)

	switch cfg.ConsensusType {
	case config.StaticRelayConsensus:
		com, err = committee.NewStaticRelayCommittee(conn, r, cfg)
	case config.StaticBrokerConsensus:
		com, err = committee.NewStaticBrokerCommittee(conn, r, cfg)
	case config.CLPARelayConsensus, config.ShardCutterFTLConsensus:
		com, err = committee.NewCLPARelayCommittee(conn, r, cfg)
	case config.CLPABrokerConsensus:
		com, err = committee.NewCLPABrokerCommittee(conn, r, cfg)
	case config.ShardedDAGBFTConsensus:
		com, err = committee.NewShardedDAGBFTCommittee(conn, r, cfg)
	case config.DualDAGKnightRelayConsensus, config.DualGHOSTDAGRelayConsensus:
		com, err = committee.NewDualLayerRelayCommittee(conn, r, cfg)
	default:
		return nil, fmt.Errorf("undefined consensus type: %s", cfg.ConsensusType)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to init the %s committee: %w", cfg.ConsensusType, err)
	}

	return com, nil
}
