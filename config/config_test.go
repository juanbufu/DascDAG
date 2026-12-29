package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

var expectedSystemCfg = SystemCfg{
	ShardNum:       4,
	NodeNum:        4,
	ConsensusType:  StaticRelayConsensus,
	BlockSizeLimit: 2000,
	LogCfg: LogCfg{
		LogDir:   "./exp_test/",
		LogLevel: "debug",
	},
}

var expectedCfg = Config{
	GlobalSys: expectedSystemCfg,
	ConsensusNodeCfg: ConsensusNodeCfg{
		BlockchainCfg: BlockchainCfg{
			SystemCfg: expectedSystemCfg,
			BloomFilterCfg: BloomFilterCfg{
				BitsetLen:      4096,
				FilterHashFunc: []string{"sha256", "sha512", "sha1"},
			},
			StorageCfg: StorageCfg{
				BlockStorageType: "bolt",
				TrieStorageType:  "eth_level_db",
				BoltCfg: BoltCfg{
					FilePathDir: "./exp_test/boltdb/",
				},
				EthStorageCfg: EthStorageCfg{
					IsMemoryDB:       false,
					LevelFilePathDir: "./exp_test/trie_db/",
					OldStateRoot:     "",
				},
			},
		},
		TxPoolCfg: TxPoolCfg{
			Type: "number",
		},
		BlockInterval:  5000,
		BlockRecordDir: "./exp_test/block_record/",
		DAG: DAGCfg{
			EngineMode:                 DAGEngineModeDAGKnight,
			GhostdagK:                  18,
			GhostdagConfirmDepth:       10,
			KnightWindowSize:           48,
			KnightMaxK:                 32,
			KnightConfirmAlpha:         1.5,
			KnightConfirmMin:           3,
			KnightConfirmMax:           64,
			KnightMajorityRatio:        0.90,
			LedgerBatchBlocks:          0,
			HybridCMin:                 4,
			PowDifficultyBits:          12,
			DedupEnabled:               true,
			QuotaMode:                  QuotaModeStrictLtHalf,
			QuotaThresholdT:            0.5,
			CommitteeMinSize:           4,
			CommitteeTargetSize:        0,
			FaultyShardNodes:           1,
			FaultyCommitteeNodes:       1,
			EquivocatingCommitteeNodes: 0,
		},
	},
	SupervisorCfg: SupervisorCfg{
		TxNumber:         100000,
		TxInjectionSpeed: 10000,
		ResultOutputDir:  "./exp_test/results/",
		EpochDuration:    50.0,
		TxSourceCfg: TxSourceCfg{
			TxSourceType:       "random_source",
			TxSourceFile:       "",
			ExcludeContractTxs: true,
		},
		BrokerModuleCfg: BrokerModuleCfg{
			BrokerFilePath: "./pkg/broker/broker",
			BrokerNum:      50,
		},
		SystemCfg: expectedSystemCfg,
	},
	NetworkCfg: NetworkCfg{
		Bandwidth:         1000000,
		Latency:           0,
		CommunicationMode: "libp2p",
		LibP2PConnCfg: LibP2PConnCfg{
			BootstrapKeyFp: "./pkg/network/connlibp2p/bootstrap.key",
			BootstrapPeer:  "12D3KooWR6siPMZ2sMFKbgwaJFwQfnKczuPZnxHfyy1dHTzZSAUY",
			BootstrapIP:    "127.0.0.1",
			BootstrapPort:  12345,
		},
		LatencyJitterMs:  20,
		SpikeStartSec:    30,
		SpikeDurationSec: 10,
		SpikeLatencyMs:   500,
	},
}

func TestLoadConfig(t *testing.T) {
	_, err := LoadConfig("../config")
	require.Error(t, err)
	cfg, err := LoadConfig("./config_test.yaml")
	require.NoError(t, err)
	require.Equal(t, expectedCfg, *cfg)
}

func TestLoadRepoConfig(t *testing.T) {
	cfg, err := LoadConfig("../config.yaml")
	require.NoError(t, err)
	require.NoError(t, cfg.Validate())
	require.False(t, cfg.ShapingEnabled(), "the default config must not shape the network")
	require.False(t, cfg.NodeNetConstraintEnabled, "the default config must keep node network constraint disabled")
	require.False(t, cfg.NodeConstraintActive(), "the default config must not activate node network constraint")
	require.Zero(t, cfg.RPCTimeoutSec, "the default config must keep default 10s RPC timeout (0 = default)")
	require.False(t, cfg.CommonWireCompress, "the default config must keep common wire compression disabled")

	cfg.GlobalSys.ConsensusType = DualDAGKnightRelayConsensus
	require.NoError(t, cfg.Validate())
}

func validTestCfg(t *testing.T) *Config {
	t.Helper()

	cfg, err := LoadConfig("./config_test.yaml")
	require.NoError(t, err)

	return cfg
}

func TestValidateConfig(t *testing.T) {
	t.Run("loaded test config is valid", func(t *testing.T) {
		require.NoError(t, validTestCfg(t).Validate())
	})

	t.Run("all consensus types are supported", func(t *testing.T) {
		for _, ct := range []string{
			StaticRelayConsensus, StaticBrokerConsensus, CLPARelayConsensus, CLPABrokerConsensus, ShardCutterFTLConsensus,
			ShardedDAGBFTConsensus, DualDAGKnightRelayConsensus, DualGHOSTDAGRelayConsensus,
		} {
			cfg := validTestCfg(t)
			cfg.GlobalSys.ConsensusType = ct
			if ct == DualGHOSTDAGRelayConsensus {
				cfg.DAG.EngineMode = DAGEngineModeGHOSTDAG
			}

			require.NoError(t, cfg.Validate(), ct)
		}
	})

	t.Run("dag config is ignored by PBFT consensus types", func(t *testing.T) {
		cfg := validTestCfg(t)
		cfg.DAG = DAGCfg{}
		require.NoError(t, cfg.Validate())
	})

	invalid := map[string]func(c *Config){
		"unknown consensus type":    func(c *Config) { c.GlobalSys.ConsensusType = "pow" },
		"zero shard num":            func(c *Config) { c.GlobalSys.ShardNum = 0 },
		"unknown communication":     func(c *Config) { c.CommunicationMode = "udp" },
		"negative bandwidth":        func(c *Config) { c.Bandwidth = -1 },
		"negative latency":          func(c *Config) { c.Latency = -1 },
		"negative jitter":           func(c *Config) { c.LatencyJitterMs = -1 },
		"negative spike start":      func(c *Config) { c.SpikeStartSec = -1 },
		"negative spike duration":   func(c *Config) { c.SpikeDurationSec = -1 },
		"negative spike latency":    func(c *Config) { c.SpikeLatencyMs = -1 },
		"spike without duration":    func(c *Config) { c.SpikeDurationSec = 0 },
		"negative node egress mbps": func(c *Config) { c.NodeEgressMbps = -1 },
		"negative node delay ms":    func(c *Config) { c.NodeOneWayDelayMs = -1 },
		"negative rpc timeout":      func(c *Config) { c.RPCTimeoutSec = -1 },
		"node constraint + legacy": func(c *Config) {
			c.NodeNetConstraintEnabled = true
			c.NodeEgressMbps = 20
			c.NodeOneWayDelayMs = 20
		},
		"dual: empty dag config":    func(c *Config) { setDual(c); c.DAG = DAGCfg{} },
		"dual: engine mismatch":     func(c *Config) { setDual(c); c.DAG.EngineMode = DAGEngineModeGHOSTDAG },
		"dual: zero knight window":  func(c *Config) { setDual(c); c.DAG.KnightWindowSize = 0 },
		"dual: negative alpha":      func(c *Config) { setDual(c); c.DAG.KnightConfirmAlpha = -1 },
		"dual: zero confirm min":    func(c *Config) { setDual(c); c.DAG.KnightConfirmMin = 0 },
		"dual: confirm max < min":   func(c *Config) { setDual(c); c.DAG.KnightConfirmMax = 2 },
		"dual: negative ratio":      func(c *Config) { setDual(c); c.DAG.KnightMajorityRatio = -0.1 },
		"dual: ratio above 1":       func(c *Config) { setDual(c); c.DAG.KnightMajorityRatio = 1.01 },
		"dual: negative batch":      func(c *Config) { setDual(c); c.DAG.LedgerBatchBlocks = -1 },
		"dual: unknown quota mode":  func(c *Config) { setDual(c); c.DAG.QuotaMode = "loose" },
		"dual: zero threshold T":    func(c *Config) { setDual(c); c.DAG.QuotaThresholdT = 0 },
		"dual: threshold T above 1": func(c *Config) { setDual(c); c.DAG.QuotaThresholdT = 1.5 },
		"dual: zero committee min":  func(c *Config) { setDual(c); c.DAG.CommitteeMinSize = 0 },
		"dual: target below min":    func(c *Config) { setDual(c); c.DAG.CommitteeTargetSize = 3 },
		"dual: odd balanced target": func(c *Config) {
			setDual(c)
			c.DAG.QuotaMode = QuotaModeTwoShardBalancedLeHalf
			c.DAG.CommitteeTargetSize = 5
		},
		"dual: negative c min":           func(c *Config) { setDual(c); c.DAG.HybridCMin = -1 },
		"dual: pow bits too large":       func(c *Config) { setDual(c); c.DAG.PowDifficultyBits = 257 },
		"dual: faulty shard nodes >= n":  func(c *Config) { setDual(c); c.DAG.FaultyShardNodes = 4 },
		"dual: negative faulty shard":    func(c *Config) { setDual(c); c.DAG.FaultyShardNodes = -1 },
		"dual: negative faulty committe": func(c *Config) { setDual(c); c.DAG.FaultyCommitteeNodes = -1 },
		"ghostdag: zero confirm depth": func(c *Config) {
			c.GlobalSys.ConsensusType = DualGHOSTDAGRelayConsensus
			c.DAG.EngineMode = DAGEngineModeGHOSTDAG
			c.DAG.GhostdagConfirmDepth = 0
		},
		"sharded_dagbft: node_num < 4": func(c *Config) {
			c.GlobalSys.ConsensusType = ShardedDAGBFTConsensus
			c.GlobalSys.NodeNum = 3
		},
	}
	for name, mutate := range invalid {
		t.Run("invalid: "+name, func(t *testing.T) {
			cfg := validTestCfg(t)
			mutate(cfg)
			require.Error(t, cfg.Validate())
		})
	}

	t.Run("valid ratio and batch boundaries", func(t *testing.T) {
		for _, ratio := range []float64{0, 0.5, 0.9, 1} {
			for _, batch := range []int{0, 1, 8} {
				cfg := validTestCfg(t)
				setDual(cfg)
				cfg.DAG.KnightMajorityRatio = ratio
				cfg.DAG.LedgerBatchBlocks = batch
				require.NoError(t, cfg.Validate(), "ratio=%v batch=%d", ratio, batch)
			}
		}
	})

	t.Run("valid balanced even target", func(t *testing.T) {
		cfg := validTestCfg(t)
		setDual(cfg)
		cfg.DAG.QuotaMode = QuotaModeTwoShardBalancedLeHalf
		cfg.DAG.CommitteeTargetSize = 6
		require.NoError(t, cfg.Validate())
	})

	t.Run("valid rpc timeout and common wire compress", func(t *testing.T) {
		cfg := validTestCfg(t)
		cfg.RPCTimeoutSec = 30
		cfg.CommonWireCompress = true
		require.NoError(t, cfg.Validate())
	})
}

func setDual(c *Config) {
	c.GlobalSys.ConsensusType = DualDAGKnightRelayConsensus
}
