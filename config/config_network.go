package config

const (
	DirectConnMode = "direct"
	LibP2PConnMode = "libp2p"
)

// NetworkCfg is the network configuration.
// Shaping units: Latency, LatencyJitterMs and SpikeLatencyMs are in milliseconds,
// Bandwidth is in bytes/second per link, SpikeStartSec and SpikeDurationSec are in seconds
// (relative to the start of the network shaper). A value <= 0 disables the corresponding shaping.
type NetworkCfg struct {
	Bandwidth         int64  `json:"bandwidth"          yaml:"bandwidth"`
	Latency           int64  `json:"latency"            yaml:"latency"`
	CommunicationMode string `json:"communication_mode" yaml:"communication_mode"`
	LibP2PConnCfg     `       json:"libp2p"             yaml:"libp2p"`

	// LatencyJitterMs adds a uniformly random extra latency in [0, LatencyJitterMs] ms per message.
	LatencyJitterMs int64 `json:"latency_jitter_ms" yaml:"latency_jitter_ms"`
	// SpikeStartSec is the start time (s) of the scheduled latency spike.
	SpikeStartSec int64 `json:"spike_start_sec" yaml:"spike_start_sec"`
	// SpikeDurationSec is the duration (s) of the scheduled latency spike.
	SpikeDurationSec int64 `json:"spike_duration_sec" yaml:"spike_duration_sec"`
	// SpikeLatencyMs is the extra latency (ms) added during the spike window.
	SpikeLatencyMs int64 `json:"spike_latency_ms" yaml:"spike_latency_ms"`

	// NodeNetConstraintEnabled enables the unified per-logical-node constrained network
	// diagnostic layer (shared egress bandwidth cap + one-way delay across all destinations,
	// including same-host logical peers). Default false.
	NodeNetConstraintEnabled bool `json:"node_net_constraint_enabled" yaml:"node_net_constraint_enabled"`
	// NodeEgressMbps is the shared per-logical-node egress bandwidth limit in Mbps
	// (decimal megabits/s: Mbps * 1e6 / 8 bytes/s) across all destinations when
	// NodeNetConstraintEnabled is true.
	NodeEgressMbps float64 `json:"node_egress_mbps" yaml:"node_egress_mbps"`
	// NodeOneWayDelayMs is the fixed one-way delay (ms) added to every outgoing protocol
	// message when NodeNetConstraintEnabled is true.
	NodeOneWayDelayMs int64 `json:"node_one_way_delay_ms" yaml:"node_one_way_delay_ms"`

	// RPCTimeoutSec overrides the per-RPC send timeout in seconds (0 keeps the default 10 s).
	RPCTimeoutSec int64 `json:"rpc_timeout_s" yaml:"rpc_timeout_s"`

	// CommonWireCompress enables lossless gzip compression at the shared P2P transport layer
	// for all consensus schemes identically (default false).
	CommonWireCompress bool `json:"common_wire_compress" yaml:"common_wire_compress"`
}

// ShapingEnabled reports whether any legacy per-link network shaping parameter is active.
func (n NetworkCfg) ShapingEnabled() bool {
	return n.Latency > 0 || n.Bandwidth > 0 || n.LatencyJitterMs > 0 || n.SpikeLatencyMs > 0
}

// NodeConstraintActive reports whether the unified per-logical-node network constraint is active.
func (n NetworkCfg) NodeConstraintActive() bool {
	return n.NodeNetConstraintEnabled && (n.NodeEgressMbps > 0 || n.NodeOneWayDelayMs > 0)
}

type LibP2PConnCfg struct {
	BootstrapKeyFp string `json:"bootstrap_key_fp" yaml:"bootstrap_key_fp"`
	BootstrapPeer  string `json:"bootstrap_peer"   yaml:"bootstrap_peer"`
	BootstrapIP    string `json:"bootstrap_ip"     yaml:"bootstrap_ip"`
	BootstrapPort  int    `json:"bootstrap_port"   yaml:"bootstrap_port"`
}
