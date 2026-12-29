package config

const (
	StaticRelayConsensus    = "static_relay"
	StaticBrokerConsensus   = "static_broker"
	ShardCutterFTLConsensus = "shardcutter_ftl"
	CLPARelayConsensus      = "clpa_relay"
	CLPABrokerConsensus     = "clpa_broker"
	// ShardedDAGBFTConsensus is the SharDAG / Bullshark round-based certified DAG-BFT baseline
	// with intra-shard multi-proposer DAG-BFT and cross-shard direct relay.
	ShardedDAGBFTConsensus = "sharded_dagbft"

	// DualDAGKnightRelayConsensus is the dual-layer consensus: shard-layer DAGKNIGHT ordering +
	// committee-layer PBFT root chain, with relay-based cross-shard transactions.
	DualDAGKnightRelayConsensus = "dual_dagknight_relay"
	// DualGHOSTDAGRelayConsensus is the dual-layer consensus: shard-layer GHOSTDAG ordering +
	// committee-layer PBFT root chain, with relay-based cross-shard transactions.
	DualGHOSTDAGRelayConsensus = "dual_ghostdag_relay"
)

// DAG engine modes.
const (
	DAGEngineModeDAGKnight = "dagknight"
	DAGEngineModeGHOSTDAG  = "ghostdag"
)

// Committee seat quota modes (Algorithm 3).
const (
	QuotaModeStrictLtHalf           = "strict_lt_half"
	QuotaModeTwoShardBalancedLeHalf = "two_shard_balanced_le_half"
	// QuotaModePaper is the manuscript's quota mechanism (Steps 1-4, Algorithm 2) with corrections D1/D2.
	QuotaModePaper = "paper"
)

// IsDualLayerConsensus reports whether the consensus type is one of the dual-layer DAG consensus types.
// IsCLPARelayConsensus identifies the dynamic partitioners using two-stage relay.
func IsCLPARelayConsensus(consensusType string) bool {
	return consensusType == CLPARelayConsensus || consensusType == ShardCutterFTLConsensus
}

func IsDualLayerConsensus(consensusType string) bool {
	return consensusType == DualDAGKnightRelayConsensus || consensusType == DualGHOSTDAGRelayConsensus
}

// IsShardedDAGBFTConsensus reports whether the consensus type is the SharDAG/Bullshark DAG-BFT baseline.
func IsShardedDAGBFTConsensus(consensusType string) bool {
	return consensusType == ShardedDAGBFTConsensus
}

type SystemCfg struct {
	ShardNum       int64  `json:"shard_num"      yaml:"shard_num"`
	NodeNum        int64  `json:"node_num"       yaml:"node_num"`
	ConsensusType  string `json:"consensus_type" yaml:"consensus_type"`
	BlockSizeLimit int64  `json:"limit"          yaml:"limit"`
	LogCfg         `       json:"log"            yaml:"log"`
	// ReportMode "local" (experiments): nodes record full block reports on their own disk and send the
	// supervisor only lean copies (what its committee logic needs); measurement is replayed after the
	// run (cmd/measurereplay). Empty: full reports over the network (original behavior).
	ReportMode string `json:"report_mode" yaml:"report_mode"`
	// InjectMode "local" (experiments): the supervisor sends compact tx references to a tx injector on
	// each host, which delivers the full txs to its local nodes (cmd/txinjector). Empty: the supervisor
	// sends full txs.
	InjectMode string `json:"inject_mode" yaml:"inject_mode"`
}

type SupervisorCfg struct {
	SystemCfg
	TxNumber         int64  `json:"tx_number"          yaml:"tx_number"`
	TxInjectionSpeed int64  `json:"tx_injection_speed" yaml:"tx_injection_speed"` // transactions per second
	ResultOutputDir  string `json:"result_output_dir"  yaml:"result_output_dir"`
	EpochDuration    int64  `json:"epoch_duration"     yaml:"epoch_duration"`
	TxSourceCfg      `       json:"tx_source"          yaml:"tx_source"`
	BrokerModuleCfg  `       json:"broker_module"      yaml:"broker_module"`
}

type ConsensusNodeCfg struct {
	BlockchainCfg  `       json:"blockchain"       yaml:"blockchain"`
	TxPoolCfg      `       json:"tx_pool"          yaml:"tx_pool"`
	BlockInterval  int64  `json:"block_interval"   yaml:"block_interval"` // ms
	BlockRecordDir string `json:"block_record_dir" yaml:"block_record_dir"`
	// PBFTPollMs is the PBFT nodes' event-loop period (0: the platform default of 500 ms). Each PBFT
	// phase advances at most once per period, so it bounds the baselines' block rate.
	PBFTPollMs int64 `json:"pbft_poll_ms" yaml:"pbft_poll_ms"`
	// DAG is only used by the dual-layer consensus types. It is a named field (not embedded)
	// to avoid promoted-field collisions with other embedded configs.
	DAG DAGCfg `json:"dag" yaml:"dag"`
}

// DAGCfg is the configuration of the dual-layer DAG consensus.
type DAGCfg struct {
	// RegularRootEntryLimit caps the sum of batch counts in a regular root block.
	// Zero preserves the legacy packing and validation rules.
	RegularRootEntryLimit int64 `json:"regular_root_entry_limit" yaml:"regular_root_entry_limit"`

	// EngineMode is the shard-layer ordering engine: [dagknight, ghostdag].
	EngineMode string `json:"engine_mode" yaml:"engine_mode"`

	// GhostdagK is the fixed k of GHOSTDAG.
	GhostdagK uint64 `json:"ghostdag_k" yaml:"ghostdag_k"`
	// GhostdagConfirmDepth is the fixed blue-score confirmation depth of GHOSTDAG.
	GhostdagConfirmDepth uint64 `json:"ghostdag_confirm_depth" yaml:"ghostdag_confirm_depth"`

	// KnightWindowSize is the sliding window size W (blocks) of the bounded DAGKNIGHT.
	KnightWindowSize int `json:"knight_window_size" yaml:"knight_window_size"`
	// KnightMaxK is the upper bound K_max of the candidate k search.
	KnightMaxK uint64 `json:"knight_max_k" yaml:"knight_max_k"`
	// KnightConfirmAlpha is alpha in d_dyn = max(d_min, min(d_max, ceil(alpha * k + beta))).
	KnightConfirmAlpha float64 `json:"knight_confirm_alpha" yaml:"knight_confirm_alpha"`
	// KnightConfirmMin is d_min.
	KnightConfirmMin uint64 `json:"knight_confirm_min" yaml:"knight_confirm_min"`
	// KnightConfirmMax is d_max.
	KnightConfirmMax uint64 `json:"knight_confirm_max" yaml:"knight_confirm_max"`
	// KnightMajorityRatio is the honest-blue cluster coverage target in (0, 1] of the k search:
	// the inferred k is the minimal k whose greedy k-cluster covers >= ratio of the window. 0.90
	// tolerates at most 10% off-cluster (red) concurrency before inflating k and d_dyn. It is NOT
	// the adversarial assumption, which stays < 50% hashpower. 0 means the default 0.90.
	KnightMajorityRatio float64 `json:"knight_majority_ratio" yaml:"knight_majority_ratio"`

	// LedgerBatchBlocks is the number of confirmed DAG blocks per deterministic ledger checkpoint:
	// buffered first-occurrence txs are committed as ledger blocks at every LedgerBatchBlocks-th
	// confirmed DAG block (or immediately when a full BlockSizeLimit block is buffered).
	// 0 = auto max(1, activeNodes/2); >= 1 = fixed.
	LedgerBatchBlocks int `json:"ledger_batch_blocks" yaml:"ledger_batch_blocks"`

	// HybridCMin is the active-node threshold below which PoA replaces lightweight PoW.
	HybridCMin int `json:"hybrid_c_min" yaml:"hybrid_c_min"`
	// PowDifficultyBits is the base number of leading zero bits of the lightweight PoW.
	PowDifficultyBits uint `json:"pow_difficulty_bits" yaml:"pow_difficulty_bits"`
	// DedupEnabled toggles the conflict-aware tx dedup filter.
	DedupEnabled bool `json:"dedup_enabled" yaml:"dedup_enabled"`

	// BlockTiming is the proposal schedule of PoW shards: "phased" (default, fixed evenly spaced
	// slots) or "poisson" (exponential inter-block times with mean block_interval per miner).
	BlockTiming string `json:"block_timing" yaml:"block_timing"`

	// PoissonSeed fixes a simulation seed for paired runs. Zero keeps automatic seeding.
	PoissonSeed uint64 `json:"poisson_seed" yaml:"poisson_seed"`
	// OwnerPacking enables conflict-aware packing (final scheme D6): every pending tx has an owner
	// miner (tx hash mod active miners) that packs it first; after OwnerStaleIntervals block
	// intervals (0 = 1) any miner may pack it.
	OwnerPacking        bool `json:"owner_packing"         yaml:"owner_packing"`
	OwnerStaleIntervals int  `json:"owner_stale_intervals" yaml:"owner_stale_intervals"`
	// OwnerRouting (owner-routed parallel mining, extends D6): the shard coordinator forwards each tx
	// only to its owner miner (tx hash mod active miners) instead of to every sibling; the owner packs
	// it and its block carries the tx body to the others. The coordinator, which receives every tx,
	// packs a tx itself when its owner has not packed it within OwnerRouteStaleIntervals block
	// intervals (liveness fallback). Off: every tx is flooded to all siblings (ablation).
	OwnerRouting bool `json:"owner_routing"                yaml:"owner_routing"`
	// OwnerRoutingMinNodes (size-adaptive intra-shard propagation): owner routing is used only in shards
	// with at least this many active miners; smaller shards flood txs with compact block relay. 0 or
	// less than 2: owner routing whenever OwnerRouting is on.
	OwnerRoutingMinNodes int `json:"owner_routing_min_nodes" yaml:"owner_routing_min_nodes"`
	// BulkSendConcurrency bounds the bulk transfers (blocks, tx bodies) a node runs at once over all
	// destinations (default 4); BulkSendMbps paces a node's bulk bytes (0: off). Flow control only,
	// independent of the confirmation rules.
	BulkSendConcurrency      int     `json:"bulk_send_concurrency" yaml:"bulk_send_concurrency"`
	BulkSendMbps             float64 `json:"bulk_send_mbps"        yaml:"bulk_send_mbps"`
	OwnerRouteStaleIntervals int     `json:"owner_route_stale_intervals"  yaml:"owner_route_stale_intervals"`

	// AutoParams derives GHOSTDAG k and the confirmation depth (final scheme D7/D8) instead of using
	// ghostdag_k / ghostdag_confirm_depth: k = min{k : P(Poisson(2*Delta*lambda) > k) < KTolerance},
	// d = ceil(ln(FinalityRisk) / ln(q / (1 - q))) with q = AdversaryShare.
	AutoParams     bool    `json:"auto_params"     yaml:"auto_params"`
	DelayBoundMs   int64   `json:"delay_bound_ms"  yaml:"delay_bound_ms"`
	KTolerance     float64 `json:"k_tolerance"     yaml:"k_tolerance"`
	AdversaryShare float64 `json:"adversary_share" yaml:"adversary_share"`
	FinalityRisk   float64 `json:"finality_risk"   yaml:"finality_risk"`
	// FixedConfirmDepth (> 0) fixes the blue-score confirmation depth instead of deriving it; the node
	// logs the resulting reorganization bound (q/p)^d for AdversaryShare q.
	FixedConfirmDepth uint64 `json:"fixed_confirm_depth" yaml:"fixed_confirm_depth"`

	// CrossTrafficDiagnostics logs destination-level payloads and queue timing at shutdown.
	CrossTrafficDiagnostics bool `json:"cross_traffic_diagnostics" yaml:"cross_traffic_diagnostics"`

	// CompactCrossReport sends the full signed batch in a compact wire representation.
	// Enable only with receivers that support both representations.
	CompactCrossReport bool `json:"compact_cross_report" yaml:"compact_cross_report"`

	// CompressTxForward sends XDAG sibling forwards as lossless compressed gob. Enable on upgraded peers.
	CompressTxForward bool `json:"compress_tx_forward" yaml:"compress_tx_forward"`

	// CommitteeLivenessFix enables committee changeover/view-change liveness fixes and in-flight
	// CrossReport deduplication.
	CommitteeLivenessFix bool `json:"committee_liveness_fix" yaml:"committee_liveness_fix"`

	// OutboxBulkSplit splits per-destination bulk traffic into consensus-bulk and data-bulk lanes
	// with bounded, starvation-free prioritized scheduling.
	OutboxBulkSplit bool `json:"outbox_bulk_split" yaml:"outbox_bulk_split"`

	// OptimizeTxResp enables lossless gzip wire compression and bounded per-destination in-flight
	// deduplication for DAGTxResp missing-tx repair replies. Default false.
	OptimizeTxResp bool `json:"optimize_tx_resp" yaml:"optimize_tx_resp"`

	// CrossViaCommittee routes cross-shard credits through the committee: the destination shard only
	// executes relay2 after a committee PBFT cross block authorizes the source deduction.
	CrossViaCommittee bool `json:"cross_via_committee" yaml:"cross_via_committee"`

	// EpochIntervals is the committee epoch length in block intervals (0 = 5).
	EpochIntervals int `json:"epoch_intervals" yaml:"epoch_intervals"`

	// QuotaMode is the committee seat quota mode: [strict_lt_half, two_shard_balanced_le_half].
	QuotaMode string `json:"quota_mode" yaml:"quota_mode"`
	// QuotaThresholdT is the threshold T in (0, 1] of the initial proportional allocation.
	QuotaThresholdT float64 `json:"quota_threshold_t" yaml:"quota_threshold_t"`
	// CommitteeMinSize is L_min.
	CommitteeMinSize int `json:"committee_min_size" yaml:"committee_min_size"`
	// CommitteeTargetSize is the requested committee size L (0 = auto minimum feasible).
	CommitteeTargetSize int `json:"committee_target_size" yaml:"committee_target_size"`

	// FaultyShardNodes is the number of faulty nodes injected per shard (experiments).
	FaultyShardNodes int `json:"faulty_shard_nodes" yaml:"faulty_shard_nodes"`
	// FaultyCommitteeNodes is the number of faulty committee members injected (experiments).
	FaultyCommitteeNodes int `json:"faulty_committee_nodes" yaml:"faulty_committee_nodes"`
	// EquivocatingCommitteeNodes (experiments): the organizations of the first k shards are malicious;
	// their committee members send conflicting Prepares (equivocation) until they are revoked on evidence.
	EquivocatingCommitteeNodes int `json:"equivocating_committee_nodes" yaml:"equivocating_committee_nodes"`
}

type TxSourceCfg struct {
	TxSourceType       string `json:"tx_source_type"       yaml:"tx_source_type"`
	TxSourceFile       string `json:"tx_source_file"       yaml:"tx_source_file"`
	ExcludeContractTxs bool   `json:"exclude_contract_txs" yaml:"exclude_contract_txs"`
}

type BrokerModuleCfg struct {
	BrokerFilePath string `json:"broker_file_path" yaml:"broker_file_path"`
	BrokerNum      int64  `json:"broker_num"       yaml:"broker_num"`
}
