package config

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/utils"
)

type Config struct {
	GlobalSys        SystemCfg `json:"system"         yaml:"system"`
	ConsensusNodeCfg `          json:"consensus_node" yaml:"consensus_node"`
	SupervisorCfg    `          json:"supervisor"     yaml:"supervisor"`
	NetworkCfg       `          json:"network"        yaml:"network"`
}

type LocalParams struct {
	NodeID     int64
	ShardID    int64
	WalletAddr account.Address
}

// local parameters are defined here, and they are read from command lines.
var (
	// localNodeID is the node ID of this node.
	localNodeID = flag.Int64("node_id", -1, "local node id")

	// localShardID is the shard ID of this node.
	localShardID = flag.Int64("shard_id", -1, "local shard id, 0x7fffffff denotes the supervisor shard")

	// accountAddr is the miner address of this node.
	accountAddr = flag.String("account_addr", "", "miner address")
)

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read file %s: %w", path, err)
	}

	cfg := new(Config)

	switch filepath.Ext(path) {
	case ".json":
		if err = json.Unmarshal(data, cfg); err != nil {
			return nil, fmt.Errorf("json unmarshal %s: %w", path, err)
		}
	case ".yaml", ".yml":
		if err = yaml.Unmarshal(data, cfg); err != nil {
			return nil, fmt.Errorf("yaml unmarshal %s: %w", path, err)
		}
	default:
		return nil, fmt.Errorf("unsupported cfg type")
	}

	// pass the global system config to the supervisor config
	cfg.SystemCfg = cfg.GlobalSys
	// pass the global system config to the consensus config
	cfg.ConsensusNodeCfg.SystemCfg = cfg.GlobalSys

	return cfg, nil
}

func LoadLocalParams() (*LocalParams, error) {
	walletAddr, err := utils.Hex2Addr(*accountAddr)
	if err != nil {
		return nil, fmt.Errorf("load wallet address: %w", err)
	}

	if *localNodeID < 0 || *localShardID < 0 {
		return nil, fmt.Errorf("invalid local params, node id: %d, shard id: %d", *localNodeID, *localShardID)
	}

	return &LocalParams{
		NodeID:     *localNodeID,
		ShardID:    *localShardID,
		WalletAddr: walletAddr,
	}, nil
}

// Validate checks the semantic validity of the config.
// LoadConfig does not call it, so callers that want strict checking must call it explicitly.
func (c *Config) Validate() error {
	if err := c.validateSystem(); err != nil {
		return err
	}

	if err := c.validateNetwork(); err != nil {
		return err
	}

	if IsDualLayerConsensus(c.GlobalSys.ConsensusType) {
		if err := c.DAG.validate(c.GlobalSys); err != nil {
			return fmt.Errorf("invalid dag config: %w", err)
		}
	}

	return nil
}

func (c *Config) validateSystem() error {
	switch c.GlobalSys.ConsensusType {
	case StaticRelayConsensus, StaticBrokerConsensus, CLPARelayConsensus, CLPABrokerConsensus, ShardCutterFTLConsensus,
		ShardedDAGBFTConsensus, DualDAGKnightRelayConsensus, DualGHOSTDAGRelayConsensus:
	default:
		return fmt.Errorf("unsupported consensus_type %q", c.GlobalSys.ConsensusType)
	}

	if c.GlobalSys.ShardNum <= 0 || c.GlobalSys.NodeNum <= 0 {
		return fmt.Errorf("shard_num (%d) and node_num (%d) must be positive",
			c.GlobalSys.ShardNum, c.GlobalSys.NodeNum)
	}

	if IsShardedDAGBFTConsensus(c.GlobalSys.ConsensusType) && c.GlobalSys.NodeNum < 4 {
		return fmt.Errorf("sharded_dagbft requires node_num >= 4 for 3f+1 BFT, got %d", c.GlobalSys.NodeNum)
	}

	return nil
}

func (c *Config) validateNetwork() error {
	switch c.CommunicationMode {
	case DirectConnMode, LibP2PConnMode:
	default:
		return fmt.Errorf("unsupported communication_mode %q", c.CommunicationMode)
	}

	nonNegative := []struct {
		name string
		val  int64
	}{
		{"bandwidth", c.Bandwidth},
		{"latency", c.Latency},
		{"latency_jitter_ms", c.LatencyJitterMs},
		{"spike_start_sec", c.SpikeStartSec},
		{"spike_duration_sec", c.SpikeDurationSec},
		{"spike_latency_ms", c.SpikeLatencyMs},
		{"node_one_way_delay_ms", c.NodeOneWayDelayMs},
		{"rpc_timeout_s", c.RPCTimeoutSec},
	}
	for _, f := range nonNegative {
		if f.val < 0 {
			return fmt.Errorf("network %s must be non-negative, got %d", f.name, f.val)
		}
	}

	if math.IsNaN(c.NodeEgressMbps) || math.IsInf(c.NodeEgressMbps, 0) || c.NodeEgressMbps < 0 {
		return fmt.Errorf("network node_egress_mbps must be finite and non-negative, got %v", c.NodeEgressMbps)
	}

	if c.NodeNetConstraintEnabled && c.ShapingEnabled() {
		return fmt.Errorf("network node_net_constraint_enabled cannot be combined with legacy per-link shaping")
	}

	if c.SpikeLatencyMs > 0 && c.SpikeDurationSec <= 0 {
		return fmt.Errorf("network spike_duration_sec must be positive when spike_latency_ms > 0")
	}

	return nil
}

func (d DAGCfg) validate(sys SystemCfg) error {
	if err := d.validateEngine(sys.ConsensusType); err != nil {
		return err
	}

	if err := d.validateCommittee(); err != nil {
		return err
	}

	if d.RegularRootEntryLimit < 0 || (d.RegularRootEntryLimit > 0 &&
		(sys.BlockSizeLimit <= 0 || d.RegularRootEntryLimit < sys.BlockSizeLimit)) {
		return fmt.Errorf("regular_root_entry_limit must be zero or at least the positive ledger limit (%d)", sys.BlockSizeLimit)
	}

	if d.LedgerBatchBlocks < 0 {
		return fmt.Errorf("ledger_batch_blocks must be >= 0 (0 = auto), got %d", d.LedgerBatchBlocks)
	}

	if d.HybridCMin < 0 {
		return fmt.Errorf("hybrid_c_min must be non-negative, got %d", d.HybridCMin)
	}

	if d.PowDifficultyBits > maxPowDifficultyBits {
		return fmt.Errorf("pow_difficulty_bits must be <= %d, got %d", maxPowDifficultyBits, d.PowDifficultyBits)
	}

	if d.FaultyShardNodes < 0 || int64(d.FaultyShardNodes) >= sys.NodeNum {
		return fmt.Errorf("faulty_shard_nodes must be in [0, node_num), got %d", d.FaultyShardNodes)
	}

	if d.FaultyCommitteeNodes < 0 {
		return fmt.Errorf("faulty_committee_nodes must be non-negative, got %d", d.FaultyCommitteeNodes)
	}

	return nil
}

// maxPowDifficultyBits is the largest meaningful number of leading zero bits of a SHA-256 hash.
const maxPowDifficultyBits = 256

func (d DAGCfg) validateEngine(consensusType string) error {
	expected := DAGEngineModeDAGKnight
	if consensusType == DualGHOSTDAGRelayConsensus {
		expected = DAGEngineModeGHOSTDAG
	}

	if d.EngineMode != expected {
		return fmt.Errorf("engine_mode %q does not match consensus_type %q (expected %q)",
			d.EngineMode, consensusType, expected)
	}

	if expected == DAGEngineModeGHOSTDAG {
		if d.GhostdagConfirmDepth < 1 {
			return fmt.Errorf("ghostdag_confirm_depth must be >= 1, got %d", d.GhostdagConfirmDepth)
		}

		return nil
	}

	if d.KnightWindowSize <= 0 {
		return fmt.Errorf("knight_window_size must be positive, got %d", d.KnightWindowSize)
	}

	if d.KnightConfirmAlpha < 0 {
		return fmt.Errorf("knight_confirm_alpha must be non-negative, got %v", d.KnightConfirmAlpha)
	}

	if math.IsNaN(d.KnightMajorityRatio) || d.KnightMajorityRatio < 0 || d.KnightMajorityRatio > 1 {
		return fmt.Errorf("knight_majority_ratio must be in (0, 1] (0 = default 0.90), got %v", d.KnightMajorityRatio)
	}

	if d.KnightConfirmMin < 1 || d.KnightConfirmMax < d.KnightConfirmMin {
		return fmt.Errorf("knight confirm depth must satisfy 1 <= knight_confirm_min (%d) <= knight_confirm_max (%d)",
			d.KnightConfirmMin, d.KnightConfirmMax)
	}

	return nil
}

func (d DAGCfg) validateCommittee() error {
	if d.QuotaMode != QuotaModeStrictLtHalf && d.QuotaMode != QuotaModeTwoShardBalancedLeHalf &&
		d.QuotaMode != QuotaModePaper {
		return fmt.Errorf("unsupported quota_mode %q", d.QuotaMode)
	}

	if d.QuotaThresholdT <= 0 || d.QuotaThresholdT > 1 {
		return fmt.Errorf("quota_threshold_t must be in (0, 1], got %v", d.QuotaThresholdT)
	}

	if d.CommitteeMinSize < 1 {
		return fmt.Errorf("committee_min_size must be positive, got %d", d.CommitteeMinSize)
	}

	if d.CommitteeTargetSize != 0 && d.CommitteeTargetSize < d.CommitteeMinSize {
		return fmt.Errorf("committee_target_size (%d) must be 0 (auto) or >= committee_min_size (%d)",
			d.CommitteeTargetSize, d.CommitteeMinSize)
	}

	if d.QuotaMode == QuotaModeTwoShardBalancedLeHalf && d.CommitteeTargetSize%2 != 0 {
		return fmt.Errorf("committee_target_size must be even in %s mode, got %d",
			QuotaModeTwoShardBalancedLeHalf, d.CommitteeTargetSize)
	}

	return nil
}
