#!/usr/bin/env python3
"""Phase C experiment harness for DascDAG (Python 3 standard library only).

For every case of a suite it:
  * generates a clean config.yaml and a deterministic, collision-free ip_table.json under
    <out-dir>/<suite>/<case>_r<run>/,
  * launches S*N consensus nodes + 1 supervisor (GOMEMLIMIT/GOGC set on every process),
  * samples RSS once per second (rss.csv, rss_node_peaks.csv),
  * enforces a per-run watchdog and always tears down every child process
    (normal exit, error, timeout, SIGINT/SIGTERM),
  * records exit codes, elapsed time and lingering processes (exit_codes.txt),
  * parses relay/broker stats, dag_stats_summary.csv and rss.csv into <suite>/summary.csv
    (and summary_agg.csv with mean/std when --runs > 1).

Usage: python3 experiments/run_experiments.py --suite {c1_pilot,c1_5_gate,exp1..exp5,c2_*} [--runs N] [--out-dir DIR]
       [--skip-build] [--only CASE[,CASE...]] [--summarize-only] [--keep-db] [--resume]
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import glob
import hashlib
import json
import math
import os
import random
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# Raw results stay outside the repository; override with DASCDAG_RESULTS_DIR or --out-dir.
DEFAULT_OUT = os.environ.get("DASCDAG_RESULTS_DIR", os.path.join(os.path.dirname(REPO), "dascdag_results"))
# Ethereum transfer trace (not shipped; see README "Dataset preparation").
TX_CSV = os.environ.get("DASCDAG_TX_CSV", os.path.join(REPO, "dataset", "0to999999_BlockTransaction.csv"))
SUPERVISOR_SHARD = 2147483647
NODE_EXIT_GRACE = 60  # seconds nodes may take to exit after the supervisor

# --------------------------------------------------------------------------------------------
# Config generation (mirrors the repo config.yaml; emitted as YAML without third-party libs)
# --------------------------------------------------------------------------------------------

BASE = {
    "S": 4, "N": 4, "consensus": "static_relay", "limit": 2000, "block_interval": 1000,
    "tx_number": 16000, "tx_injection_speed": 4000, "epoch_duration": 10,
    "pbft_poll_ms": 0,
    "latency": 15, "bandwidth": 5000000, "latency_jitter_ms": 0,
    "spike_start_sec": 0, "spike_duration_sec": 0, "spike_latency_ms": 0,
    "node_net_constraint_enabled": False, "node_egress_mbps": 0.0, "node_one_way_delay_ms": 0,
    "rpc_timeout_s": 0, "common_wire_compress": False,
    "workload_kind": "real_eth", "tx_source_file": "",
    "dag": {},
    "timeout": 300,
}

DAG_DEFAULTS = {
    "engine_mode": "dagknight", "ghostdag_k": 18, "ghostdag_confirm_depth": 10,
    "knight_window_size": 48, "knight_max_k": 32, "knight_confirm_alpha": 1.5,
    "knight_confirm_min": 3, "knight_confirm_max": 64, "knight_majority_ratio": 0.90,
    "ledger_batch_blocks": 0, "hybrid_c_min": 4, "pow_difficulty_bits": 12,
    "dedup_enabled": True, "quota_mode": "strict_lt_half", "quota_threshold_t": 0.5,
    "committee_min_size": 4, "committee_target_size": 0, "faulty_shard_nodes": 0,
    "faulty_committee_nodes": 0, "equivocating_committee_nodes": 0,
}


def build_config(p: dict, run_dir: str) -> dict:
    exp = os.path.join(run_dir, "exp")
    dag = dict(DAG_DEFAULTS)
    dag["engine_mode"] = "ghostdag" if p["consensus"] == "dual_ghostdag_relay" else "dagknight"
    dag.update(p.get("dag", {}))
    return {
        "system": {
            "shard_num": p["S"], "node_num": p["N"], "limit": p["limit"], "consensus_type": p["consensus"],
            "log": {"log_dir": exp + "/", "log_level": "info"},
        },
        "consensus_node": {
            "blockchain": {
                "bloom_filter": {"bitset_len": 4096, "filter_hash_func": ["sha256", "sha512", "sha1"]},
                "storage": {
                    "block_storage_type": "bolt", "trie_storage_type": "eth_level_db",
                    "bolt": {"file_path_dir": exp + "/boltdb/"},
                    "eth_storage": {"is_memory_db": False, "level_file_path_dir": exp + "/trie_db/",
                                    "old_state_root": ""},
                },
            },
            "tx_pool": {"type": "number"},
            "block_interval": p["block_interval"],
            "pbft_poll_ms": p.get("pbft_poll_ms", 0),
            "block_record_dir": exp + "/block_record/",
            "dag": dag,
        },
        "supervisor": {
            "tx_number": p["tx_number"], "tx_injection_speed": p["tx_injection_speed"],
            "result_output_dir": exp + "/results/", "epoch_duration": float(p["epoch_duration"]),
            "tx_source": {
                "tx_source_type": "csv_source",
                "tx_source_file": p.get("tx_source_file") or TX_CSV,
                "exclude_contract_txs": True,
            },
            "broker_module": {"broker_file_path": os.path.join(REPO, "pkg/broker/broker"), "broker_num": 50},
        },
        "network": {
            "bandwidth": p["bandwidth"], "latency": p["latency"], "latency_jitter_ms": p["latency_jitter_ms"],
            "spike_start_sec": p["spike_start_sec"], "spike_duration_sec": p["spike_duration_sec"],
            "spike_latency_ms": p["spike_latency_ms"],
            "node_net_constraint_enabled": bool(p.get("node_net_constraint_enabled", False)),
            "node_egress_mbps": float(p.get("node_egress_mbps", 0.0)),
            "node_one_way_delay_ms": int(p.get("node_one_way_delay_ms", 0)),
            "rpc_timeout_s": int(p.get("rpc_timeout_s", 0)),
            "common_wire_compress": bool(p.get("common_wire_compress", False)),
            "communication_mode": "direct",
            "libp2p": {
                "bootstrap_key_fp": os.path.join(REPO, "pkg/network/connlibp2p/bootstrap.key"),
                "bootstrap_peer": "12D3KooWR6siPMZ2sMFKbgwaJFwQfnKczuPZnxHfyy1dHTzZSAUY",
                "bootstrap_ip": "127.0.0.1", "bootstrap_port": 12345,
            },
        },
    }


def yaml_scalar(v) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, list):
        return "[" + ", ".join(yaml_scalar(x) for x in v) + "]"
    return json.dumps(str(v))  # a JSON string is a valid YAML double-quoted scalar


def to_yaml(d: dict, indent: int = 0) -> str:
    out = []
    for k, v in d.items():
        pad = "  " * indent
        if isinstance(v, dict):
            out.append(f"{pad}{k}:")
            out.append(to_yaml(v, indent + 1))
        else:
            out.append(f"{pad}{k}: {yaml_scalar(v)}")
    return "\n".join(out)


def port_free(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def make_ip_table(S: int, N: int, slot: int) -> dict:
    """Deterministic unique ports: block `slot` of 200 ports; shifted only if a port is busy."""
    need = S * N + 1
    for attempt in range(50):
        base = 41000 + ((slot + attempt) % 100) * 200
        ports = list(range(base, base + need))
        if all(port_free(x) for x in ports):
            break
    else:
        raise RuntimeError("no free port block found")
    table = {}
    it = iter(ports[1:])
    for s in range(S):
        table[str(s)] = {str(n): f"127.0.0.1:{next(it)}" for n in range(N)}
    table[str(SUPERVISOR_SHARD)] = {"0": f"127.0.0.1:{ports[0]}"}
    return table


# --------------------------------------------------------------------------------------------
# Suites
# --------------------------------------------------------------------------------------------

def case(name, **kw):
    p = json.loads(json.dumps(BASE))
    dag = kw.pop("dag", {})
    p.update(kw)
    p["dag"] = dag
    p["name"] = name
    return p


STRICT = {"quota_mode": "strict_lt_half"}
GD18 = dict(STRICT, ghostdag_k=18, ghostdag_confirm_depth=10)
GD2 = dict(STRICT, ghostdag_k=2, ghostdag_confirm_depth=6)
DK = dict(STRICT, knight_confirm_min=3, knight_confirm_max=64, knight_confirm_alpha=1.5)
# C1.5: calibrated DAGKNIGHT (honest-blue coverage target 0.90, W=48) + auto ledger batching.
DK15 = dict(DK, knight_majority_ratio=0.90, knight_window_size=48, ledger_batch_blocks=0)
GD2_D3 = dict(STRICT, ghostdag_k=2, ghostdag_confirm_depth=3)  # matched minimum depth control
GD2_D6 = dict(STRICT, ghostdag_k=2, ghostdag_confirm_depth=6)


def suite_c1_pilot():
    a = dict(S=4, N=4, tx_number=16000, tx_injection_speed=4000, limit=2000, block_interval=1000,
             latency=15, bandwidth=5000000)
    b = dict(a, tx_injection_speed=2000, spike_start_sec=10, spike_duration_sec=10, spike_latency_ms=250)
    c = dict(a, tx_number=8000, tx_injection_speed=2000)
    d = dict(c, N=16, block_interval=2000, timeout=600)
    return [
        case("A1_static_relay", consensus="static_relay", **a),
        case("A2_static_broker", consensus="static_broker", **a),
        case("A3_clpa_relay", consensus="clpa_relay", **a),
        case("A4_dual_ghostdag_k18", consensus="dual_ghostdag_relay", dag=GD18, **a),
        case("A5_dual_dagknight", consensus="dual_dagknight_relay", dag=DK, **a),
        case("B1_spike_dual_dagknight", consensus="dual_dagknight_relay", dag=DK, **b),
        case("B2_spike_dual_ghostdag_k2", consensus="dual_ghostdag_relay", dag=GD2, **b),
        case("B3_spike_dual_ghostdag_k18", consensus="dual_ghostdag_relay", dag=GD18, **b),
        case("C1a_dedup_off", consensus="dual_dagknight_relay", dag=dict(DK, dedup_enabled=False), **c),
        case("C1b_dedup_on", consensus="dual_dagknight_relay", dag=dict(DK, dedup_enabled=True), **c),
        case("C2_poa_4x3", consensus="dual_dagknight_relay", dag=dict(DK, hybrid_c_min=4), **dict(c, N=3)),
        case("C3_faulty_committee", consensus="dual_dagknight_relay", dag=dict(DK, faulty_committee_nodes=1), **c),
        case("C4_revoke_org", consensus="dual_dagknight_relay", dag=dict(DK, equivocating_committee_nodes=1), **c),
        case("D1_static_relay_4x16", consensus="static_relay", **d),
        case("D2_dual_dagknight_4x16", consensus="dual_dagknight_relay", dag=DK, **d),
    ]


def suite_c1_5_gate():
    """C1.5 re-gate: B (250 ms live spike), A_check (15 ms LAN), D (64 nodes)."""
    a = dict(S=4, N=4, tx_number=16000, tx_injection_speed=4000, limit=2000, block_interval=1000,
             latency=15, bandwidth=5000000)
    b = dict(a, tx_injection_speed=2000, spike_start_sec=10, spike_duration_sec=10, spike_latency_ms=250)
    d = dict(a, N=16, tx_number=8000, tx_injection_speed=2000, block_interval=2000, timeout=600)
    return [
        case("B1_dagknight", consensus="dual_dagknight_relay", dag=DK15, **b),
        case("B2_ghostdag_matched_d3", consensus="dual_ghostdag_relay", dag=GD2_D3, **b),
        case("B3_ghostdag_tight_d6", consensus="dual_ghostdag_relay", dag=GD2_D6, **b),
        case("B4_ghostdag_default_d10", consensus="dual_ghostdag_relay", dag=GD18, **b),
        case("A1_static_relay", consensus="static_relay", **a),
        case("A2_ghostdag_matched_d3", consensus="dual_ghostdag_relay", dag=GD2_D3, **a),
        case("A3_dagknight", consensus="dual_dagknight_relay", dag=DK15, **a),
        case("D1_static_relay_4x16", consensus="static_relay", **d),
        case("D2_dagknight_4x16", consensus="dual_dagknight_relay", dag=DK15, **d),
    ]


PROTOS = [
    ("static_relay", "static_relay", {}),
    ("static_broker", "static_broker", {}),
    ("clpa_relay", "clpa_relay", {}),
    ("dual_ghostdag", "dual_ghostdag_relay", GD18),
    ("dual_dagknight", "dual_dagknight_relay", DK),
]


def suite_exp1():
    """Provisional: throughput/latency vs injection rate, 4x4."""
    out = []
    for rate in (2000, 4000, 8000):
        for tag, cons, dag in PROTOS:
            out.append(case(f"rate{rate}_{tag}", consensus=cons, dag=dag, tx_number=4 * rate,
                            tx_injection_speed=rate))
    return out


def suite_exp2():
    """Provisional: base network latency sweep, 4x4."""
    out = []
    for lat in (15, 50, 100, 200):
        for tag, cons, dag in PROTOS:
            out.append(case(f"lat{lat}_{tag}", consensus=cons, dag=dag, latency=lat, tx_injection_speed=2000))
    return out


def suite_exp3():
    """Provisional: latency-spike adaptation (magnitude sweep), 4x4."""
    out = []
    for spike in (100, 250, 500):
        for tag, cons, dag in [("dagknight", "dual_dagknight_relay", DK), ("ghostdag_k2", "dual_ghostdag_relay", GD2),
                               ("ghostdag_k18", "dual_ghostdag_relay", GD18), ("static_relay", "static_relay", {})]:
            out.append(case(f"spike{spike}_{tag}", consensus=cons, dag=dag, tx_injection_speed=2000,
                            spike_start_sec=10, spike_duration_sec=10, spike_latency_ms=spike))
    return out


def suite_exp4():
    """Provisional: mechanism ablations and defenses, 4x4 dagknight."""
    c = dict(tx_number=8000, tx_injection_speed=2000)
    return [
        case("dedup_off", consensus="dual_dagknight_relay", dag=dict(DK, dedup_enabled=False), **c),
        case("dedup_on", consensus="dual_dagknight_relay", dag=DK, **c),
        case("poa_4x3", consensus="dual_dagknight_relay", dag=DK, **dict(c, N=3)),
        case("faulty_committee", consensus="dual_dagknight_relay", dag=dict(DK, faulty_committee_nodes=1), **c),
        case("revoke_org", consensus="dual_dagknight_relay", dag=dict(DK, equivocating_committee_nodes=1), **c),
    ]


def suite_exp5():
    """Provisional: scalability in shards x nodes (up to 128 consensus nodes)."""
    out = []
    for S, N in ((4, 8), (4, 16), (8, 16)):
        for tag, cons, dag in [("static_relay", "static_relay", {}), ("dual_dagknight", "dual_dagknight_relay", DK)]:
            out.append(case(f"S{S}N{N}_{tag}", consensus=cons, dag=dag, S=S, N=N, tx_number=8000,
                            tx_injection_speed=2000, block_interval=2000, timeout=900))
    return out


# ---- Phase C2 (frozen DK15 parameters; see experiments/README.md) ----

C2_DK = ("dagknight", "dual_dagknight_relay", DK15)
C2_GD_MATCHED = ("ghostdag_matched_d3", "dual_ghostdag_relay", GD2_D3)
C2_GD_TIGHT = ("ghostdag_tight_d6", "dual_ghostdag_relay", GD2_D6)
C2_GD_DEFAULT = ("ghostdag_default_d10", "dual_ghostdag_relay", GD18)
C2_STATIC = ("static_relay", "static_relay", {})


def suite_c2_attr():
    """C2-A hard gate: 4x16 (64 nodes) 2x2 attribution of ledger batching x PoW scaling."""
    d = dict(S=4, N=16, tx_number=8000, tx_injection_speed=2000, limit=2000, block_interval=2000,
             latency=15, bandwidth=5000000, timeout=600)
    dk = "dual_dagknight_relay"
    return [
        case("attr_b1_pow15", consensus=dk, dag=dict(DK15, ledger_batch_blocks=1, pow_difficulty_bits=13), **d),
        case("attr_b8_pow15", consensus=dk, dag=dict(DK15, ledger_batch_blocks=0, pow_difficulty_bits=13), **d),
        case("attr_b1_pow14", consensus=dk, dag=dict(DK15, ledger_batch_blocks=1, pow_difficulty_bits=12), **d),
        case("attr_b8_pow14", consensus=dk, dag=dict(DK15, ledger_batch_blocks=0, pow_difficulty_bits=12), **d),
        case("attr_static_relay", consensus="static_relay", **d),
    ]


def suite_c2_ablation_defense():
    """C2-A mechanism ablations and local simulator fault-injection / revocation defenses (4x4, 4x3)."""
    c = dict(S=4, N=4, tx_number=8000, tx_injection_speed=2000, limit=2000, block_interval=1000,
             latency=15, bandwidth=5000000, timeout=300)
    dk = "dual_dagknight_relay"
    return [
        case("dedup_off", consensus=dk, dag=dict(DK15, dedup_enabled=False), **c),
        case("dedup_on", consensus=dk, dag=dict(DK15, dedup_enabled=True), **c),
        case("poa_4x3", consensus=dk, dag=dict(DK15, hybrid_c_min=4), **dict(c, N=3)),
        # hybrid_c_min=3 keeps the 3 active miners in PoW so the fault is not confounded with PoA switching.
        case("faulty_shard_1", consensus=dk, dag=dict(DK15, faulty_shard_nodes=1, hybrid_c_min=3), **c),
        case("faulty_committee_1", consensus=dk, dag=dict(DK15, faulty_committee_nodes=1), **c),
        case("revoke_org_e1", consensus=dk, dag=dict(DK15, equivocating_committee_nodes=1), **c),
    ]


def suite_c2_latency():
    """C2-A held-out WAN base latencies (frozen knight_majority_ratio=0.90), 4x4."""
    a = dict(S=4, N=4, tx_number=16000, tx_injection_speed=2000, limit=2000, block_interval=1000,
             bandwidth=5000000, timeout=360)
    out = []
    for lat in (15, 50, 100, 200):
        for tag, cons, dag in (C2_STATIC, C2_GD_MATCHED, C2_GD_DEFAULT, C2_DK):
            out.append(case(f"lat{lat}_{tag}", consensus=cons, dag=dag, latency=lat, **a))
    return out


def suite_c2_spike():
    """C2-A held-out spike magnitudes at t=10-20 s on a 15 ms LAN (frozen parameters), 4x4."""
    a = dict(S=4, N=4, tx_number=16000, tx_injection_speed=2000, limit=2000, block_interval=1000,
             latency=15, bandwidth=5000000, spike_start_sec=10, spike_duration_sec=10, timeout=360)
    out = []
    for spike in (120, 250, 400):
        for tag, cons, dag in (C2_STATIC, C2_GD_MATCHED, C2_GD_TIGHT, C2_GD_DEFAULT, C2_DK):
            out.append(case(f"spike{spike}_{tag}", consensus=cons, dag=dag, spike_latency_ms=spike, **a))
    return out


def suite_c2_rate():
    """C2-A injection-rate sweep across all 7 protocols, 4x4."""
    a = dict(S=4, N=4, limit=2000, block_interval=1000, latency=15, bandwidth=5000000, timeout=420)
    protos = [C2_STATIC, ("static_broker", "static_broker", {}), ("clpa_relay", "clpa_relay", {}),
              ("clpa_broker", "clpa_broker", {}), C2_GD_MATCHED, C2_GD_DEFAULT, C2_DK]
    out = []
    for rate in (2000, 4000, 8000):
        for tag, cons, dag in protos:
            out.append(case(f"rate{rate}_{tag}", consensus=cons, dag=dag, tx_number=4 * rate,
                            tx_injection_speed=rate, **a))
    return out


# ---- Wave C2-B (same frozen DK15 parameters and the same C2-A binaries; run with --skip-build) ----
# Committee seat coverage rule: committee_target_size L = max(4, S) on every dual-layer case, so the
# strict Algorithm 3 liveness floor gives every shard >= 1 seat (L=S -> quotas [1]*S, max seat ratio 1/S)
# and every shard validates its own StateRoot in validateProposal.

def c2b_dag(base: dict, S: int, quota: str = "strict_lt_half") -> dict:
    return dict(base, quota_mode=quota, committee_target_size=max(4, S))


def suite_c2_scale_shards():
    """C2-B shard scaling S in (2,4,6,8), N=4, 6 protocols. S=2 uses the opt-in relaxed
    two_shard_balanced_le_half quota mode ([2,2], <= 50%); S >= 4 uses strict_lt_half."""
    out = []
    for S in (2, 4, 6, 8):
        quota = "two_shard_balanced_le_half" if S == 2 else "strict_lt_half"
        a = dict(S=S, N=4, tx_number=16000, tx_injection_speed=2000, limit=2000, block_interval=1000,
                 latency=15, bandwidth=5000000, timeout=480)
        out.append(case(f"S{S}N4_static_relay", consensus="static_relay", **a))
        out.append(case(f"S{S}N4_static_broker", consensus="static_broker", **a))
        out.append(case(f"S{S}N4_clpa_relay", consensus="clpa_relay", **a))
        for tag, cons, dag in (C2_GD_MATCHED, C2_GD_DEFAULT, C2_DK):
            out.append(case(f"S{S}N4_{tag}", consensus=cons, dag=c2b_dag(dag, S, quota), **a))
    return out


def suite_c2_scale_nodes():
    """C2-B node scaling N in (4,8,12,16), S=4, block_interval=2000, L=4 strict_lt_half."""
    out = []
    for N in (4, 8, 12, 16):
        a = dict(S=4, N=N, tx_number=16000, tx_injection_speed=2000, limit=2000, block_interval=2000,
                 latency=15, bandwidth=5000000, timeout=600)
        out.append(case(f"S4N{N}_static_relay", consensus="static_relay", **a))
        out.append(case(f"S4N{N}_static_broker", consensus="static_broker", **a))
        for tag, cons, dag in (C2_GD_MATCHED, C2_DK):
            out.append(case(f"S4N{N}_{tag}", consensus=cons, dag=c2b_dag(dag, 4), **a))
    return out


# Final scheme (paper configuration): GHOSTDAG, manuscript quota, per-shard network election, sequential
# root chain with hashes-only inter-shard path, poisson PoW timing, per-block execution, derived k/d,
# conflict-aware (owner) packing.
FINAL_DAG = dict(DAG_DEFAULTS, engine_mode="ghostdag", quota_mode="paper", committee_target_size=0,
                 block_timing="poisson", cross_via_committee=True, ledger_batch_blocks=1,
                 auto_params=True, delay_bound_ms=1000, k_tolerance=0.01, adversary_share=0.25,
                 finality_risk=1e-6, owner_packing=False, owner_stale_intervals=1, dedup_enabled=True,
                 owner_routing=True, owner_route_stale_intervals=3, owner_routing_min_nodes=8)
# D6 owner packing is an optional ablation (default OFF); FINAL_DAG_D7 relaxes the adversary
# share assumption to q = 0.1 (d = 7, (1/9)^7 = 2.1e-7 < 1e-6) and must always be labelled as such.
FINAL_DAG_PACKING = dict(FINAL_DAG, owner_packing=True)
FINAL_DAG_D7 = dict(FINAL_DAG, adversary_share=0.1)
# Fixed shallow depths requested by the author (the manuscript gives no value); risk bound (q/p)^d at
# q = 0.25: d=3 -> 3.7e-2, d=5 -> 4.1e-3; at q = 0.1: d=3 -> 1.4e-3, d=5 -> 1.7e-5. Hard finality
# remains the committee epoch snapshot (confirm_bft_ms).
FINAL_DAG_D3 = dict(FINAL_DAG, fixed_confirm_depth=3)
FINAL_DAG_D5 = dict(FINAL_DAG, fixed_confirm_depth=5)

# Formal optimized preset (all 6 engineering optimizations enabled, lightweight counters only;
# default network shaping / wire compression remain OFF unless explicitly enabled by a suite).
FORMAL_PBFT_POLL_MS = 500
FORMAL_BLOCK_INTERVAL_MS = 2000
FORMAL_BLOCK_LIMIT = 5000
FORMAL_SUPERVISOR_EPOCH_S = 50


def formal_opt_dag(S: int, **overrides) -> dict:
    """Fixed formal optimized dual-layer GHOSTDAG preset for S shards."""
    d = dict(
        FINAL_DAG,
        fixed_confirm_depth=5,
        epoch_intervals=5,
        owner_routing_min_nodes=8,
        owner_packing=False,
        regular_root_entry_limit=int(S) * FORMAL_BLOCK_LIMIT,
        compact_cross_report=True,
        compress_tx_forward=True,
        committee_liveness_fix=True,
        outbox_bulk_split=True,
        optimize_tx_resp=True,
        cross_traffic_diagnostics=False,
    )
    d.update(overrides)
    return d


def _addr_shard(addr_hex: str, S: int) -> int:
    """Mirror pkg/partition/accountloc.go: binary.BigEndian.Uint32(addr[16:20]) % S."""
    h = addr_hex[2:] if addr_hex.startswith(("0x", "0X")) else addr_hex
    h = h.rjust(40, "0")[-8:]
    return int(h, 16) % S


def _is_valid_plain_eth_row(row: list[str]) -> bool:
    """Mirror supervisor/txsource/csvsource/csvsource.go:line2Tx with excludeContractTxs=true."""
    if len(row) < 13:
        return False
    from_addr, to_addr, to_create = row[3], row[4], row[5]
    from_c, to_c, val_str, call_fn = row[6], row[7], row[8], row[12]
    has_call = bool(call_fn) and call_fn.lower() not in ("none", "0x")
    has_create = bool(to_create) and to_create.lower() != "none"
    has_to = bool(to_addr) and to_addr.lower() != "none"
    if (not has_to and has_create) or from_c == "1" or to_c == "1" or has_call:
        return False
    if not has_to or from_addr == to_addr:
        return False
    try:
        int(val_str)
        int(from_addr[2:] if from_addr.startswith(("0x", "0X")) else from_addr, 16)
        int(to_addr[2:] if to_addr.startswith(("0x", "0X")) else to_addr, 16)
    except ValueError:
        return False
    return True


def measure_ref_cross_count(S: int, tx_number: int, ref_csv: str = TX_CSV) -> int:
    """Count exact cross-shard txs among the first tx_number valid non-contract rows of ref_csv."""
    seen = cross = 0
    with open(ref_csv, newline="") as f:
        r = csv.reader(f)
        next(r, None)  # header
        for row in r:
            if not _is_valid_plain_eth_row(row):
                continue
            if _addr_shard(row[3], S) != _addr_shard(row[4], S):
                cross += 1
            seen += 1
            if seen >= tx_number:
                break
    if seen < tx_number:
        raise RuntimeError(f"reference CSV {ref_csv} yielded only {seen} < {tx_number} valid txs")
    return cross


def ensure_uniform_workload(
    S: int,
    tx_number: int,
    out_dir: str,
    seed: int = 20261221,
    ref_csv: str = TX_CSV,
    accounts_per_shard: int = 4096,
) -> tuple[str, dict]:
    """Generate (or reuse cached) a deterministic uniform-shard CSV matching the EXACT total tx
    count and EXACT cross-shard count/ratio of ref_csv at shard count S."""
    wdir = os.path.join(out_dir, "workloads")
    os.makedirs(wdir, exist_ok=True)
    csv_path = os.path.join(wdir, f"uniform_S{S}_tx{tx_number}_seed{seed}.csv")
    meta_path = csv_path + ".meta.json"
    if os.path.exists(csv_path) and os.path.exists(meta_path):
        meta = json.load(open(meta_path))
        if meta.get("S") == S and meta.get("tx_number") == tx_number and meta.get("seed") == seed:
            return csv_path, meta

    ref_cross = measure_ref_cross_count(S, tx_number, ref_csv=ref_csv)
    ref_inner = tx_number - ref_cross
    rng = random.Random(seed * 100003 + S * 97 + tx_number)

    # Prebuild deterministic 20-byte addresses whose last 4 bytes % S == s.
    pools = []
    for s in range(S):
        pools.append([f"0x{0x1000 + s:04x}{'0' * 28}{idx * S + s:08x}" for idx in range(accounts_per_shard)])

    # Exact uniform pair schedule for cross-shard (S*(S-1) ordered pairs) and inner-shard (S shards).
    pairs_cross = [(a, b) for a in range(S) for b in range(S) if a != b]
    schedule: list[tuple[int, int]] = []
    if S > 1 and ref_cross > 0:
        q, rem = divmod(ref_cross, len(pairs_cross))
        schedule.extend(pairs_cross * q)
        rem_pairs = list(pairs_cross)
        rng.shuffle(rem_pairs)
        schedule.extend(rem_pairs[:rem])
    q_in, rem_in = divmod(ref_inner, S)
    for s in range(S):
        schedule.extend([(s, s)] * q_in)
    rem_shards = list(range(S))
    rng.shuffle(rem_shards)
    for s in rem_shards[:rem_in]:
        schedule.append((s, s))
    rng.shuffle(schedule)

    src_counts = [0] * S
    dst_counts = [0] * S
    gen_cross = 0
    header = [
        "blockNumber", "timestamp", "transactionHash", "from", "to", "toCreate",
        "fromIsContract", "toIsContract", "value", "gasLimit", "gasPrice", "gasUsed",
        "callingFunction", "isError", "eip2718type", "baseFeePerGas", "maxFeePerGas", "maxPriorityFeePerGas",
    ]
    tmp_path = csv_path + ".tmp"
    h = hashlib.sha256()
    with open(tmp_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        for i, (src_s, dst_s) in enumerate(schedule):
            a_idx = rng.randrange(accounts_per_shard)
            b_idx = rng.randrange(accounts_per_shard)
            if src_s == dst_s and b_idx == a_idx:
                b_idx = (b_idx + 1) % accounts_per_shard
            fa = pools[src_s][a_idx]
            ta = pools[dst_s][b_idx]
            src_counts[src_s] += 1
            dst_counts[dst_s] += 1
            if src_s != dst_s:
                gen_cross += 1
            txh = f"0x{seed:08x}{S:02x}{i:054x}"
            row = [
                str(100000 + i // 100), str(1700000000 + i // 100), txh, fa, ta, "None",
                "0", "0", "1000000000000000", "21000", "50000000000", "21000",
                "0x", "None", "None", "None", "None", "None",
            ]
            w.writerow(row)
    with open(tmp_path, "rb") as rf:
        for chunk in iter(lambda: rf.read(1 << 20), b""):
            h.update(chunk)
    os.replace(tmp_path, csv_path)
    meta = {
        "S": S,
        "tx_number": tx_number,
        "seed": seed,
        "ref_csv": ref_csv,
        "ref_cross_count": ref_cross,
        "ref_cross_ratio": round(ref_cross / max(tx_number, 1), 6),
        "gen_cross_count": gen_cross,
        "gen_cross_ratio": round(gen_cross / max(tx_number, 1), 6),
        "per_shard_src_counts": src_counts,
        "per_shard_dst_counts": dst_counts,
        "sha256": h.hexdigest(),
    }
    with open(meta_path, "w") as mf:
        json.dump(meta, mf, indent=2)
    return csv_path, meta


def suite_c12_planA():
    """Sustained-load throughput (hi: 600000 txs at 20000 tx/s = 30 s of injection, steady window
    excludes 10 s warm-up and the drain) and low-load latency (lo), 2x4 and 4x4, ours (d=13 default,
    d=7 labelled variant, owner packing ablation) vs Monoxide / BrokerChain."""
    out = []
    for S in (2, 4):
        hi = dict(S=S, N=4, tx_number=600000, tx_injection_speed=20000, limit=5000, block_interval=2000,
                  epoch_duration=50, latency=0, bandwidth=0, timeout=1800)
        lo = dict(hi, tx_number=20000, tx_injection_speed=1000, timeout=900)
        for tag, a in (("hi", hi), ("lo", lo)):
            out.append(case(f"S{S}N4_{tag}_ours_d13", consensus="dual_ghostdag_relay", dag=FINAL_DAG, **a))
            out.append(case(f"S{S}N4_{tag}_ours_d7", consensus="dual_ghostdag_relay", dag=FINAL_DAG_D7, **a))
            out.append(case(f"S{S}N4_{tag}_ours_d5", consensus="dual_ghostdag_relay", dag=FINAL_DAG_D5, **a))
            out.append(case(f"S{S}N4_{tag}_ours_d3", consensus="dual_ghostdag_relay", dag=FINAL_DAG_D3, **a))
            if tag == "hi":
                out.append(case(f"S{S}N4_{tag}_ours_d13_packing", consensus="dual_ghostdag_relay",
                                dag=FINAL_DAG_PACKING, **a))
            out.append(case(f"S{S}N4_{tag}_monoxide", consensus="static_relay", **a))
            out.append(case(f"S{S}N4_{tag}_brokerchain", consensus="clpa_broker", **a))
    return out


def suite_c11_p5():
    """Preliminary single-host comparison, 2x4 and 4x4, BlockEmulator-X default workload (hi) and a low-load
    latency workload (lo). Same parameters for every scheme; our scheme uses FINAL_DAG."""
    out = []
    for S in (2, 4):
        hi = dict(S=S, N=4, tx_number=100000, tx_injection_speed=20000, limit=5000, block_interval=2000,
                  epoch_duration=50, latency=0, bandwidth=0, timeout=900)
        lo = dict(hi, tx_number=20000, tx_injection_speed=1000)
        for tag, a in (("hi", hi), ("lo", lo)):
            out.append(case(f"S{S}N4_{tag}_final", consensus="dual_ghostdag_relay", dag=FINAL_DAG, **a))
            if tag == "hi":
                out.append(case(f"S{S}N4_{tag}_final_nopacking", consensus="dual_ghostdag_relay",
                                dag=dict(FINAL_DAG, owner_packing=False), **a))
            out.append(case(f"S{S}N4_{tag}_monoxide", consensus="static_relay", **a))
            out.append(case(f"S{S}N4_{tag}_brokerchain", consensus="clpa_broker", **a))
    return out


def suite_c10_p3check():
    """P3 check at 2x4 (c6 workload): final scheme with owner packing on / off."""
    a = dict(S=2, N=4, tx_number=100000, tx_injection_speed=20000, limit=5000, block_interval=2000,
             epoch_duration=50, latency=0, bandwidth=0, timeout=900)
    return [case("S2N4_final", consensus="dual_ghostdag_relay", dag=FINAL_DAG, **a),
            case("S2N4_final_nopacking", consensus="dual_ghostdag_relay", dag=dict(FINAL_DAG, owner_packing=False), **a)]


def suite_c9_p2check():
    """P2 check: manuscript election + root chain + hashes-only inter-shard path, c6 workload."""
    _, cons, dag = C2_GD_DEFAULT
    d = dict(dag, quota_mode="paper", committee_target_size=0, ghostdag_k=2, block_timing="poisson",
             cross_via_committee=True)
    out = []
    for S in (2, 4):
        a = dict(S=S, N=4, tx_number=100000, tx_injection_speed=20000, limit=5000, block_interval=2000,
                 epoch_duration=50, latency=0, bandwidth=0, timeout=900)
        out.append(case(f"S{S}N4_ghostdag_p2", consensus=cons, dag=d, **a))
    return out


def suite_c8_p1check():
    """P1 smoke: manuscript election and quota over the network (paper quota mode, no forced L)."""
    _, cons, dag = C2_GD_DEFAULT
    d = dict(dag, quota_mode="paper", committee_target_size=0, ghostdag_k=2, block_timing="poisson",
             cross_via_committee=True)
    out = []
    for S in (2, 4):
        a = dict(S=S, N=4, tx_number=20000, tx_injection_speed=4000, limit=5000, block_interval=2000,
                 epoch_duration=50, latency=0, bandwidth=0, timeout=300)
        out.append(case(f"S{S}N4_ghostdag_p1", consensus=cons, dag=d, **a))
    return out


def suite_c7_paper_design():
    """Same parameters as c6_xdefault; our scheme follows the manuscript. Steps are cumulative:
    t1 = random (poisson) block timing; t2 = t1 + cross-shard credits authorized by the committee."""
    a = dict(S=2, N=4, tx_number=100000, tx_injection_speed=20000, limit=5000, block_interval=2000,
             epoch_duration=50, latency=0, bandwidth=0, timeout=900)
    _, cons, dag = C2_GD_DEFAULT
    d = dict(c2b_dag(dag, 2, "two_shard_balanced_le_half"), ghostdag_k=2, dedup_enabled=True,
             block_timing="poisson")
    return [case("S2N4_ghostdag_t1", consensus=cons, dag=d, **a),
            case("S2N4_ghostdag_t2", consensus=cons, dag=dict(d, cross_via_committee=True), **a)]


def suite_c6_xdefault():
    """BlockEmulator-X committed defaults (BI 2000 ms, 5000-tx blocks, 100,000 txs, 20000 tx/s) at
    2 shards x 4 nodes. Bandwidth 0: upstream declares the field but never enforces it.
    GHOSTDAG k=2 from P(Poisson(2*D*lambda) > k) < 0.01 with lambda=2/s, assumed D=0.1 s."""
    a = dict(S=2, N=4, tx_number=100000, tx_injection_speed=20000, limit=5000, block_interval=2000,
             epoch_duration=50, latency=0, bandwidth=0, timeout=900)
    _, cons, dag = C2_GD_DEFAULT
    d = dict(c2b_dag(dag, 2, "two_shard_balanced_le_half"), ghostdag_k=2, dedup_enabled=True)
    return [case("S2N4_ghostdag", consensus=cons, dag=d, **a),
            case("S2N4_static_relay", consensus="static_relay", **a),
            case("S2N4_clpa_broker", consensus="clpa_broker", **a)]


def suite_c5_paper():
    """Manuscript settings (BI 5000 ms, 2000-tx blocks, 100,000 txs) at 2 shards x 4 nodes.
    Injection 4000 tx/s = 2000 per shard (the manuscript gives no value; 2000 is the old code default).
    GHOSTDAG k=2 from P(Poisson(2*D*lambda) > k) < 0.01 with lambda=0.8/s, assumed D=0.1 s."""
    a = dict(S=2, N=4, tx_number=100000, tx_injection_speed=4000, limit=2000, block_interval=5000,
             epoch_duration=50, latency=0, bandwidth=0, timeout=900)
    _, cons, dag = C2_GD_DEFAULT
    d = dict(c2b_dag(dag, 2, "two_shard_balanced_le_half"), ghostdag_k=2, dedup_enabled=True)
    return [case("S2N4_ghostdag", consensus=cons, dag=d, **a),
            case("S2N4_static_relay", consensus="static_relay", **a),
            case("S2N4_clpa_broker", consensus="clpa_broker", **a)]


def suite_c3_dedup():
    """Manuscript engine (GHOSTDAG) at 2x4 under saturating load: dedup packing filter on vs off."""
    a = dict(S=2, N=4, tx_number=40000, tx_injection_speed=8000, limit=2000, block_interval=2000,
             epoch_duration=50, latency=0, bandwidth=0, timeout=420)
    _, cons, dag = C2_GD_DEFAULT
    d = c2b_dag(dag, 2, "two_shard_balanced_le_half")
    return [case("S2N4_ghostdag_dedup_on", consensus=cons, dag=dict(d, dedup_enabled=True), **a),
            case("S2N4_ghostdag_dedup_off", consensus=cons, dag=dict(d, dedup_enabled=False), **a),
            case("S2N4_ghostdag_k2", consensus=cons, dag=dict(d, ghostdag_k=2, dedup_enabled=True), **a)]


def suite_c3_small():
    """Smallest comparable point: 2 shards x 4 nodes, light load, same settings as the old-code probe."""
    a = dict(S=2, N=4, tx_number=20000, tx_injection_speed=2000, limit=2000, block_interval=2000,
             epoch_duration=50, latency=0, bandwidth=0, timeout=300)
    tag, cons, dag = C2_DK
    return [case("S2N4_static_relay", consensus="static_relay", **a),
            case("S2N4_clpa_broker", consensus="clpa_broker", **a),
            case(f"S2N4_{tag}", consensus=cons, dag=c2b_dag(dag, 2, "two_shard_balanced_le_half"), **a)]


def suite_c3_origfig():
    """Redraw of the manuscript's TPS / confirmation-time grid: S in (2,4,6,8) x N in (4,8,12,16),
    three series (static_relay ~ Monoxide, clpa_broker ~ BrokerChain, DAGKNIGHT = ours), one uniform
    saturating load for every cell."""
    out = []
    for S in (2, 4, 6, 8):
        quota = "two_shard_balanced_le_half" if S == 2 else "strict_lt_half"
        for N in (4, 8, 12, 16):
            a = dict(S=S, N=N, tx_number=100000, tx_injection_speed=8000, limit=2000, block_interval=5000, epoch_duration=50,
                     latency=15, bandwidth=5000000, timeout=900)
            out.append(case(f"S{S}N{N}_static_relay", consensus="static_relay", **a))
            out.append(case(f"S{S}N{N}_clpa_broker", consensus="clpa_broker", **a))
            tag, cons, dag = C2_DK
            out.append(case(f"S{S}N{N}_{tag}", consensus=cons, dag=c2b_dag(dag, S, quota), **a))
    return out


def suite_c2_scale_128():
    """C2-B 8x16 (128 consensus nodes + 1 supervisor), L=8 strict_lt_half (quotas [1]*8, ratio 0.125)."""
    a = dict(S=8, N=16, tx_number=16000, tx_injection_speed=2000, limit=2000, block_interval=2000,
             latency=15, bandwidth=5000000, timeout=900)
    out = [case("S8N16_static_relay", consensus="static_relay", **a),
           case("S8N16_static_broker", consensus="static_broker", **a)]
    for tag, cons, dag in (C2_GD_MATCHED, C2_DK):
        out.append(case(f"S8N16_{tag}", consensus=cons, dag=c2b_dag(dag, 8), **a))
    return out


SUITES = {"c1_pilot": suite_c1_pilot, "c1_5_gate": suite_c1_5_gate, "exp1": suite_exp1, "exp2": suite_exp2, "exp3": suite_exp3,
          "exp4": suite_exp4, "exp5": suite_exp5,
          "c2_attr": suite_c2_attr, "c2_ablation_defense": suite_c2_ablation_defense, "c2_latency": suite_c2_latency,
          "c2_spike": suite_c2_spike, "c2_rate": suite_c2_rate,
          "c2_scale_shards": suite_c2_scale_shards, "c2_scale_nodes": suite_c2_scale_nodes,
          "c12_planA": suite_c12_planA,
          "c11_p5": suite_c11_p5,
          "c10_p3check": suite_c10_p3check,
          "c9_p2check": suite_c9_p2check,
          "c8_p1check": suite_c8_p1check,
          "c7_paper_design": suite_c7_paper_design,
          "c6_xdefault": suite_c6_xdefault,
          "c5_paper": suite_c5_paper,
          "c3_dedup": suite_c3_dedup,
          "c3_small": suite_c3_small,
          "c3_origfig": suite_c3_origfig,
          "c2_scale_128": suite_c2_scale_128}

# --------------------------------------------------------------------------------------------
# Process management
# --------------------------------------------------------------------------------------------

LIVE: list[subprocess.Popen] = []


def kill_all(procs, grace=5.0):
    alive = [p for p in procs if p.poll() is None]
    for p in alive:
        try:
            os.killpg(p.pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            pass
    deadline = time.time() + grace
    while time.time() < deadline and any(p.poll() is None for p in alive):
        time.sleep(0.1)
    for p in alive:
        if p.poll() is None:
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            p.wait()


def on_signal(signum, _frame):
    print(f"\n[harness] signal {signum}: terminating {len(LIVE)} child processes", flush=True)
    kill_all(LIVE, grace=2.0)
    sys.exit(128 + signum)


def build(bin_dir: str):
    os.makedirs(bin_dir, exist_ok=True)
    for name in ("consensusnode", "supervisor"):
        print(f"[harness] go build {name} -> {bin_dir}", flush=True)
        subprocess.run(["go", "build", "-o", os.path.join(bin_dir, name), f"./cmd/{name}"], cwd=REPO, check=True)


def sample_rss(pids: list[int]) -> dict[int, int]:
    if not pids:
        return {}
    r = subprocess.run(["ps", "-o", "pid=,rss=", "-p", ",".join(map(str, pids))], capture_output=True, text=True)
    out = {}
    for line in r.stdout.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
            out[int(parts[0])] = int(parts[1])
    return out


def run_case(p: dict, run: int, suite_dir: str, bin_dir: str, slot: int, keep_db: bool) -> str:
    run_dir = os.path.join(suite_dir, f"{p['name']}_r{run}")
    if os.path.exists(run_dir):
        shutil.rmtree(run_dir)
    os.makedirs(os.path.join(run_dir, "stdout"))
    with open(os.path.join(run_dir, "config.yaml"), "w") as f:
        f.write(to_yaml(build_config(p, run_dir)) + "\n")
    S, N = p["S"], p["N"]
    with open(os.path.join(run_dir, "ip_table.json"), "w") as f:
        json.dump(make_ip_table(S, N, slot), f, indent=2)
    with open(os.path.join(run_dir, "case.json"), "w") as f:
        json.dump(dict(p, run=run), f, indent=2)

    env = dict(os.environ, GOMEMLIMIT=os.environ.get("XDAG_GOMEMLIMIT", "90MiB"), GOGC=os.environ.get("XDAG_GOGC", "50"))
    common = ["-config", "config.yaml", "-ip_table", "ip_table.json"]
    nodes, labels = [], []
    print(f"[harness] {p['name']} r{run}: {S}x{N} {p['consensus']} -> {run_dir}", flush=True)
    start = time.time()
    try:
        for s in range(S):
            for n in range(N):
                log = open(os.path.join(run_dir, "stdout", f"node_s{s}_n{n}.log"), "w")
                pr = subprocess.Popen([os.path.join(bin_dir, "consensusnode"), *common, f"-shard_id={s}", f"-node_id={n}"],
                                      cwd=run_dir, env=env, stdout=log, stderr=subprocess.STDOUT,
                                      start_new_session=True)
                log.close()
                nodes.append(pr)
                LIVE.append(pr)
                labels.append(f"node_s{s}_n{n}")
        log = open(os.path.join(run_dir, "stdout", "supervisor.log"), "w")
        sup = subprocess.Popen([os.path.join(bin_dir, "supervisor"), *common, f"-shard_id={SUPERVISOR_SHARD}", "-node_id=0"],
                               cwd=run_dir, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        log.close()
        LIVE.append(sup)

        peaks = [0] * len(nodes)
        timed_out = False
        sup_end = None
        with open(os.path.join(run_dir, "rss.csv"), "w", newline="") as rf:
            w = csv.writer(rf)
            w.writerow(["t_sec", "nodes_rss_kb_sum", "nodes_rss_kb_max", "supervisor_rss_kb", "total_rss_kb", "alive_nodes"])
            while True:
                t = time.time() - start
                rss = sample_rss([x.pid for x in nodes if x.poll() is None] + ([sup.pid] if sup.poll() is None else []))
                vals = [rss.get(x.pid, 0) for x in nodes]
                for i, v in enumerate(vals):
                    peaks[i] = max(peaks[i], v)
                sr = rss.get(sup.pid, 0)
                alive = sum(1 for x in nodes if x.poll() is None)
                w.writerow([int(t), sum(vals), max(vals) if vals else 0, sr, sum(vals) + sr, alive])
                rf.flush()
                if sup.poll() is not None and alive == 0:
                    break
                if sup.poll() is not None and sup_end is None:
                    sup_end = t
                if sup_end is not None and t > sup_end + NODE_EXIT_GRACE:
                    break  # nodes still alive this long after the supervisor are reported as lingering
                if t > p["timeout"]:
                    timed_out = True
                    break
                time.sleep(1.0)

        lines = []
        if timed_out:
            lines.append(f"TIMEOUT_after_sec={p['timeout']}")
        lingering = [labels[i] for i, x in enumerate(nodes) if x.poll() is None]
        sup_ling = sup.poll() is None
        kill_all(nodes + [sup])
        lines.append("supervisor=LINGERING(killed)" if sup_ling else f"supervisor_exit={sup.returncode}")
        for i, x in enumerate(nodes):
            lines.append(f"{labels[i]}=LINGERING(killed)" if labels[i] in lingering else f"{labels[i]}_exit={x.returncode}")
        lines.append(f"elapsed_sec={time.time() - start:.1f}")
        with open(os.path.join(run_dir, "exit_codes.txt"), "w") as f:
            f.write("\n".join(lines) + "\n")
        with open(os.path.join(run_dir, "rss_node_peaks.csv"), "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["node", "peak_rss_kb"])
            w.writerows(zip(labels, peaks))
        bad = [l for l in lines if not l.endswith("=0") and not l.startswith("elapsed")]
        print(f"[harness]   done in {time.time() - start:.0f}s; {'all exit 0' if not bad else bad[:4]}", flush=True)
    finally:
        kill_all(nodes + [x for x in LIVE if x not in nodes])
        LIVE.clear()
        if not keep_db:
            for d in ("boltdb", "trie_db"):
                shutil.rmtree(os.path.join(run_dir, "exp", d), ignore_errors=True)
    return run_dir


# --------------------------------------------------------------------------------------------
# Summaries
# --------------------------------------------------------------------------------------------

def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.reader(f))


def pct(xs, q):
    if not xs:
        return float("nan")
    s = sorted(xs)
    return s[min(max(math.ceil(q / 100 * len(s)), 1), len(s)) - 1]


def parse_ts(x):
    return dt.datetime.fromisoformat(x).timestamp() if x else None


def shaper_start(run_dir: str):
    """Earliest "network shaping enabled" timestamp over all process logs (shaper clock origin)."""
    best = None
    d = os.path.join(run_dir, "stdout")
    for fn in os.listdir(d):
        with open(os.path.join(d, fn), errors="replace") as f:
            for line in f:
                if "network shaping enabled" in line and line.startswith("time="):
                    t = parse_ts(line.split()[0][5:])
                    best = t if best is None else min(best, t)
                    break
    return best


CLOSING_MSG = "dual-layer DAG node is closing"
KV_RE = re.compile(r'(?:"([^"]+)"|([A-Za-z_][\w.]*))=("(?:[^"\\]|\\.)*"|\S+)')


def parse_slog_kv(line: str) -> dict:
    """Parse the key=value pairs of one slog text-handler line."""
    out = {}
    for m in KV_RE.finditer(line):
        k = m.group(1) or m.group(2)
        v = m.group(3)
        if v.startswith('"'):
            v = v[1:-1]
        out[k] = v
    return out


def closing_metrics(run_dir: str, S: int, N: int) -> dict:
    """Per-node closing-log reconciliation for dual-layer runs (see experiments/README.md)."""
    per = {}
    partial_total = 0
    fwd_backlog_close_total = 0
    fwd_backlog_peak_max = 0
    outbox_peak_max = 0
    outbox_waits_total = 0
    txresp_served_total = 0
    txresp_dedup_skipped_total = 0
    txresp_bytes_saved_total = 0
    view_changes_total = 0
    d = os.path.join(run_dir, "stdout")
    for s in range(S):
        for n in range(N):
            fn = os.path.join(d, f"node_s{s}_n{n}.log")
            if not os.path.exists(fn):
                continue
            with open(fn, errors="replace") as f:
                for line in f:
                    if CLOSING_MSG in line:
                        per[(s, n)] = parse_slog_kv(line)
                    elif "dual-layer compact block relay" in line:
                        kv = parse_slog_kv(line)
                        partial_total += int(float(kv.get("blocks still partial", 0)))
                        txresp_served_total += int(float(kv.get("txs served", 0)))
                        txresp_dedup_skipped_total += int(float(kv.get("txs dedup skipped", 0)))
                    elif "dual-layer outbound queues" in line:
                        kv = parse_slog_kv(line)
                        fwd_backlog_close_total += int(float(kv.get("forward backlog at close", 0)))
                        fwd_backlog_peak_max = max(fwd_backlog_peak_max, int(float(kv.get("forward backlog peak txs", 0))))
                        outbox_peak_max = max(outbox_peak_max, int(float(kv.get("peak queued bytes", 0))))
                        outbox_waits_total += int(float(kv.get("producer waits", 0)))
                    elif "dag receive coverage" in line:
                        kv = parse_slog_kv(line)
                        txresp_bytes_saved_total += int(float(kv.get("txresp gob bytes saved", 0)))
                    elif "committee view change triggered" in line:
                        view_changes_total += 1
    out = {
        "closing_nodes_logged": len(per),
        "partial_blocks_at_close": partial_total,
        "fwd_backlog_at_close": fwd_backlog_close_total,
        "fwd_backlog_peak_max": fwd_backlog_peak_max,
        "outbox_peak_bytes_max": outbox_peak_max,
        "outbox_producer_waits": outbox_waits_total,
        "txresp_served_total": txresp_served_total,
        "txresp_dedup_skipped_total": txresp_dedup_skipped_total,
        "txresp_bytes_saved_total": txresp_bytes_saved_total,
        "view_changes_total": view_changes_total,
    }
    if not per:
        return out
    match = 1
    exec_match = 1
    height_spread_max = 0
    shard_exec = 0
    for s in range(S):
        rows = [per.get((s, n)) for n in range(N)]
        if any(r is None for r in rows):
            match = 0
            exec_match = 0
            continue
        roots = {r.get("state root", "") for r in rows}
        execs = {r.get("executed txs", "") for r in rows}
        if "" in roots or len(roots) != 1 or "" in execs or len(execs) != 1:
            match = 0
            exec_match = 0
        try:
            hs = [int(r.get("ledger height", 0)) for r in rows]
            height_spread_max = max(height_spread_max, max(hs) - min(hs))
        except ValueError:
            pass
        try:
            shard_exec += max(int(r.get("executed txs", 0)) for r in rows)
        except ValueError:
            match = 0
            exec_match = 0
    pend = [int(r["pending txs"]) for r in per.values() if r.get("pending txs", "").lstrip("-").isdigit()]
    snaps = [int(r["committee snapshots"]) for r in per.values() if r.get("committee snapshots", "").isdigit()]
    out.update(shard_stateroot_match=match,
               all_replica_height_match=exec_match,
               ledger_height_max_spread=height_spread_max,
               max_pending_txs_at_close=max(pend) if len(pend) == len(per) else "",
               sum_shard_executed_txs=shard_exec,
               node_closing_snapshots_min=min(snaps) if snaps else "",
               node_closing_snapshots_max=max(snaps) if snaps else "")
    return out


CLPA_SUMMARY_FIELDS = (
    "shard_locationroot_match", "clpa_epochs_completed", "clpa_migrated_accounts",
    "ftl_held_payer_txs", "ftl_concurrent_tx_segments",
)

DAGBFT_SUMMARY_FIELDS = (
    "dagbft_rounds", "dagbft_waves", "dagbft_certs", "dagbft_votes", "dagbft_missing_pulls",
)


def dagbft_replica_metrics(run_dir: str, S: int, N: int) -> dict:
    """Reconcile all S*N sharded_dagbft replicas' terminal commits, block CSVs, and DAG-BFT telemetry."""
    log_dir = os.path.join(run_dir, "stdout")
    br_root = os.path.join(run_dir, "exp", "block_record")
    if not os.path.isdir(log_dir):
        return {"shard_stateroot_match": "", "all_replica_height_match": "", "closing_nodes_logged": 0}
    seen_closing = 0
    root_match = 1
    height_match = 1
    pending_vals = []
    shard_exec = 0
    rounds_total = waves_total = certs_total = votes_total = pulls_total = 0
    telemetry_nodes = 0
    for s in range(S):
        heights = []
        csv_roots = set()
        csv_heights = set()
        csv_locations = set()
        replicas_with_root = 0
        replicas_with_location = 0
        for n in range(N):
            fn = os.path.join(log_dir, f"node_s{s}_n{n}.log")
            if not os.path.exists(fn):
                height_match = root_match = 0
                continue
            closed = False
            terminal = {}
            telemetry = {}
            with open(fn, errors="replace") as f:
                for line in f:
                    if "DAGBFT terminal commit" in line:
                        terminal = parse_slog_kv(line)
                    elif "DAGBFT telemetry totals" in line:
                        telemetry = parse_slog_kv(line)
                    elif "consensus node is closing" in line:
                        closed = True
            try:
                last_h = int(terminal.get("block height", -1))
            except ValueError:
                last_h = -1
            if "pending txs" in terminal:
                try:
                    pending_vals.append(int(terminal["pending txs"]))
                except ValueError:
                    pass
            if n == 0 and "executed txs" in terminal:
                try:
                    shard_exec += int(terminal["executed txs"])
                except ValueError:
                    pass
            if telemetry:
                try:
                    certs_total += int(telemetry.get("dagbft_certs", 0))
                    votes_total += int(telemetry.get("dagbft_votes", 0))
                    pulls_total += int(telemetry.get("dagbft_missing_pulls", 0))
                    if n == 0:
                        rounds_total += int(telemetry.get("dagbft_rounds", 0))
                        waves_total += int(telemetry.get("dagbft_waves", 0))
                    telemetry_nodes += 1
                except ValueError:
                    pass
            if closed:
                seen_closing += 1
            heights.append(last_h)
            candidates = glob.glob(os.path.join(br_root, f"shard={s}_node={n}", "*.csv")) if os.path.isdir(br_root) else []
            if candidates:
                last_row = None
                header = None
                with open(candidates[0], newline="") as f:
                    r = csv.reader(f)
                    header = next(r, None)
                    for row in r:
                        if row:
                            last_row = row
                if header and last_row:
                    try:
                        sr = last_row[header.index("StateRoot")].strip()
                        lr = last_row[header.index("LocationRoot")].strip()
                        ht = int(last_row[header.index("Number")])
                        if ht == last_h and sr == terminal.get("state root") and re.fullmatch("[0-9a-f]{64}", sr):
                            csv_roots.add(sr)
                            replicas_with_root += 1
                        if ht == last_h and lr == terminal.get("location root") and re.fullmatch("[0-9a-f]{64}", lr):
                            csv_locations.add(lr)
                            replicas_with_location += 1
                        csv_heights.add(ht)
                    except (ValueError, IndexError):
                        root_match = 0
        if len(heights) != N or len(set(heights)) != 1 or heights[0] <= 0:
            height_match = root_match = 0
        if (replicas_with_root != N or len(csv_roots) != 1 or len(csv_heights) != 1
                or (heights and heights[0] not in csv_heights)
                or replicas_with_location != N or len(csv_locations) != 1):
            root_match = 0
    result = {
        "closing_nodes_logged": seen_closing,
        "shard_stateroot_match": root_match if seen_closing == S * N else 0,
        "all_replica_height_match": height_match if seen_closing == S * N else 0,
        "partial_blocks_at_close": 0,
        "fwd_backlog_at_close": 0,
        "max_pending_txs_at_close": max(pending_vals) if len(pending_vals) == S * N else "",
        "sum_shard_executed_txs": shard_exec,
    }
    if telemetry_nodes == S * N:
        result.update(
            dagbft_rounds=rounds_total,
            dagbft_waves=waves_total,
            dagbft_certs=certs_total,
            dagbft_votes=votes_total,
            dagbft_missing_pulls=pulls_total,
        )
    return result


def pbft_replica_metrics(run_dir: str, S: int, N: int, require_all_roots: bool = False) -> dict:
    """Reconcile each shard's terminal logs and block CSVs.

    CLPA relay and FTL require verified height and both roots from every replica.
    Older PBFT schemes retain height logs and the available (usually leader-only) CSVs.
    """
    log_dir = os.path.join(run_dir, "stdout")
    br_root = os.path.join(run_dir, "exp", "block_record")
    if not os.path.isdir(log_dir):
        return {"shard_stateroot_match": "", "all_replica_height_match": "", "closing_nodes_logged": 0}
    seen_closing = 0
    root_match = 1
    height_match = 1
    location_match = 1
    migration = []
    for s in range(S):
        heights = []
        csv_roots = set()
        csv_heights = set()
        replicas_with_root = 0
        csv_locations = set()
        replicas_with_location = 0
        for n in range(N):
            fn = os.path.join(log_dir, f"node_s{s}_n{n}.log")
            if not os.path.exists(fn):
                height_match = 0
                root_match = location_match = 0
                continue
            last_h = -1
            closed = False
            terminal = {}
            totals = {}
            with open(fn, errors="replace") as f:
                for line in f:
                    if not require_all_roots and "block is added" in line:
                        kv = parse_slog_kv(line)
                        try:
                            last_h = int(kv.get("block height", -1))
                        except ValueError:
                            pass
                    elif require_all_roots and "CLPA terminal commit" in line:
                        terminal = parse_slog_kv(line)
                    elif require_all_roots and n == 0 and "CLPA migration totals" in line:
                        totals = parse_slog_kv(line)
                    elif "consensus node is closing" in line:
                        closed = True
            if require_all_roots:
                try:
                    last_h = int(terminal.get("block height", -1))
                except ValueError:
                    last_h = -1
                if n == 0 and closed and last_h > 0:
                    try:
                        counts = tuple(int(totals[k]) for k in (
                            "completed epochs", "migrated accounts", "held payer txs", "concurrent tx segments",
                        ))
                        if min(counts) >= 0:
                            migration.append(counts)
                    except (ValueError, KeyError):
                        pass
            if closed:
                seen_closing += 1
            heights.append(last_h)
            candidates = glob.glob(os.path.join(br_root, f"shard={s}_node={n}", "*.csv")) if os.path.isdir(br_root) else []
            if candidates:
                last_row = None
                header = None
                with open(candidates[0], newline="") as f:
                    r = csv.reader(f)
                    header = next(r, None)
                    for row in r:
                        if row:
                            last_row = row
                if header and last_row:
                    try:
                        sr = last_row[header.index("StateRoot")].strip()
                        ht = int(last_row[header.index("Number")])
                        if sr and (not require_all_roots or (
                            ht == last_h and sr == terminal.get("state root") and re.fullmatch("[0-9a-f]{64}", sr)
                        )):
                            csv_roots.add(sr)
                            replicas_with_root += 1
                        csv_heights.add(ht)
                        if require_all_roots:
                            lr = last_row[header.index("LocationRoot")].strip()
                            if ht == last_h and lr == terminal.get("location root") and re.fullmatch("[0-9a-f]{64}", lr):
                                csv_locations.add(lr)
                                replicas_with_location += 1
                    except (ValueError, IndexError):
                        root_match = 0
        if len(heights) != N or len(set(heights)) != 1 or heights[0] <= 0:
            height_match = 0
            root_match = location_match = 0
        if len(csv_roots) != 1 or len(csv_heights) != 1 or (heights and heights[0] not in csv_heights):
            root_match = 0
        if require_all_roots and replicas_with_root != N:
            root_match = 0
        if require_all_roots and (replicas_with_location != N or len(csv_locations) != 1):
            location_match = 0
    result = {
        "closing_nodes_logged": seen_closing,
        "shard_stateroot_match": root_match if seen_closing == S * N else 0,
        "all_replica_height_match": height_match if seen_closing == S * N else 0,
        "partial_blocks_at_close": 0,
        "fwd_backlog_at_close": 0,
    }

    if require_all_roots:
        result["shard_locationroot_match"] = location_match if seen_closing == S * N else 0
        if len(migration) == S:
            result.update(clpa_epochs_completed=min(row[0] for row in migration),
                          clpa_migrated_accounts=sum(row[1] for row in migration),
                          ftl_held_payer_txs=sum(row[2] for row in migration),
                          ftl_concurrent_tx_segments=sum(row[3] for row in migration))
    return result


def net_constraint_metrics(run_dir: str, S: int, N: int) -> dict:
    """Aggregate node network constraint summary and common wire compression summary from stdout logs."""
    d = os.path.join(run_dir, "stdout")
    if not os.path.isdir(d):
        return {}
    net_rows = []
    wc_msgs = wc_comp = wc_raw = wc_wire = wc_saved = wc_decomp_err = 0
    wc_seen = False
    for s in range(S):
        for n in range(N):
            fn = os.path.join(d, f"node_s{s}_n{n}.log")
            if not os.path.exists(fn):
                continue
            with open(fn, errors="replace") as f:
                for line in f:
                    if "node network constraint summary" in line:
                        kv = parse_slog_kv(line)
                        kv["_node"] = f"s{s}:n{n}"
                        net_rows.append(kv)
                    elif "common wire compression summary" in line:
                        kv = parse_slog_kv(line)
                        wc_seen = True
                        wc_msgs += int(float(kv.get("msgs_sent", 0)))
                        wc_comp += int(float(kv.get("msgs_compressed", 0)))
                        wc_raw += int(float(kv.get("bytes_raw", 0)))
                        wc_wire += int(float(kv.get("bytes_wire", 0)))
                        wc_saved += int(float(kv.get("bytes_saved", 0)))
                        wc_decomp_err += int(float(kv.get("decomp_errors", 0)))
    out = {}
    if net_rows:
        tot_bytes = sum(int(float(r.get("total_sent_bytes", 0))) for r in net_rows)
        tot_msgs = sum(int(float(r.get("total_sent_msgs", 0))) for r in net_rows)
        rpc_ok = sum(int(float(r.get("rpc_ok_msgs", 0))) for r in net_rows)
        rpc_fail = sum(int(float(r.get("rpc_fail_msgs", 0))) for r in net_rows)
        recv_msgs = sum(int(float(r.get("recv_msgs", 0))) for r in net_rows)
        recv_bytes = sum(int(float(r.get("recv_bytes", 0))) for r in net_rows)
        dropped = sum(int(float(r.get("dropped_on_close", 0))) for r in net_rows)
        same_b = sum(int(float(r.get("same_host_bytes", 0))) for r in net_rows)
        cross_b = sum(int(float(r.get("cross_host_bytes", 0))) for r in net_rows)
        busiest = max(net_rows, key=lambda r: int(float(r.get("total_sent_bytes", 0))))
        b_mean = float(busiest.get("mean_active_mbps", 0))
        b_busy = float(busiest.get("ser_busy_pct", 0))
        implied = round(b_mean / (b_busy / 100.0), 3) if b_busy > 0 else ""
        prop_mins = [float(r["prop_delay_min_ms"]) for r in net_rows if "prop_delay_min_ms" in r]
        prop_means = [float(r["prop_delay_mean_ms"]) for r in net_rows if "prop_delay_mean_ms" in r]
        out.update(
            net_nodes_logged=len(net_rows),
            net_total_sent_bytes=tot_bytes,
            net_total_sent_msgs=tot_msgs,
            net_rpc_ok_msgs=rpc_ok,
            net_rpc_fail_msgs=rpc_fail,
            net_recv_msgs=recv_msgs,
            net_recv_bytes=recv_bytes,
            net_dropped_on_close=dropped,
            net_same_host_bytes=same_b,
            net_cross_host_bytes=cross_b,
            net_same_host_pct=round(same_b / max(same_b + cross_b, 1) * 100.0, 2),
            net_busiest_node=busiest["_node"],
            net_busiest_bytes=int(float(busiest.get("total_sent_bytes", 0))),
            net_busiest_mean_mbps=round(b_mean, 3),
            net_busiest_peak_5s_mbps=round(float(busiest.get("peak_5s_mbps", 0)), 3),
            net_busiest_ser_busy_pct=round(b_busy, 2),
            net_busiest_implied_cap_mbps=implied,
            net_prop_delay_min_ms=round(min(prop_mins), 2) if prop_mins else "",
            net_prop_delay_mean_ms=round(statistics.mean(prop_means), 2) if prop_means else "",
        )
    if wc_seen:
        out.update(
            wire_compress_msgs_sent=wc_msgs,
            wire_compress_msgs_compressed=wc_comp,
            wire_compress_bytes_raw=wc_raw,
            wire_compress_bytes_wire=wc_wire,
            wire_compress_bytes_saved=wc_saved,
            wire_compress_decomp_errors=wc_decomp_err,
        )
    return out


TIMING_MSG = "dual-layer confirmation timing"


def paper_metrics(run_dir: str, p: dict, rec: dict) -> dict:
    """P4 standard metrics (manuscript Fig. RR / BMFig):
    confirm_prob_ms  shard (probabilistic) confirmation: tcl_1s_mean_ms (same 1 s window as PBFT);
    anchor_wait_ms   mean wait of executed ledger txs until the epoch snapshot B_H^e covering them is
                     decided (coordinator logs, weighted by tx count);
    confirm_bft_ms   confirm_prob_ms + anchor_wait_ms (PBFT baselines: = tcl_1s_mean_ms);
    paper_redundant_ratio  packed tx slots / unique txs (manuscript definition, >= 1);
    dag_blocks, block_messages  DAG blocks of all shards and their gossip messages (blocks x (N-1))."""
    out = {}
    try:
        tcl = float(rec.get("tcl_1s_mean_ms", ""))
    except (TypeError, ValueError):
        tcl = None
    if not p["consensus"].startswith("dual_"):
        if tcl is not None:
            out.update(confirm_prob_ms=tcl, confirm_bft_ms=tcl)
        return out
    txs = wait = auth_txs = auth = 0.0
    regular = credited = 0
    for s in range(p["S"]):
        fn = os.path.join(run_dir, "stdout", f"node_s{s}_n0.log")
        if not os.path.exists(fn):
            continue
        with open(fn, errors="replace") as f:
            for line in f:
                if TIMING_MSG not in line:
                    continue
                kv = parse_slog_kv(line)
                n = float(kv.get("anchored txs", 0))
                txs += n
                wait += n * float(kv.get("epoch anchor mean wait ms", 0))
                a = float(kv.get("cross authorized txs", 0))
                auth_txs += a
                auth += a * float(kv.get("cross authorization mean ms", 0))
                regular = max(regular, int(float(kv.get("regular root blocks", 0))))
                credited += int(float(kv.get("credited txs", 0)))
    if txs:
        out["anchor_wait_ms"] = round(wait / txs, 1)
        if tcl is not None:
            out.update(confirm_prob_ms=tcl, confirm_bft_ms=round(tcl + wait / txs, 1))
    if auth_txs:
        out["cross_auth_ms"] = round(auth / auth_txs, 1)
    out.update(regular_root_blocks=regular, credited_txs=credited)
    try:
        u = float(rec.get("dag:Unique txs", "")); d = float(rec.get("dag:Duplicate txs", ""))
        if u > 0:
            out["paper_redundant_ratio"] = round((u + d) / u, 4)
    except (TypeError, ValueError):
        pass
    try:
        b = float(rec.get("dag:DAG blocks", ""))
        out.update(dag_blocks=int(b), block_messages=int(b * (p["N"] - 1)))
    except (TypeError, ValueError):
        pass
    out.update(bftdest_metrics(run_dir))
    return out


STEADY_WARMUP_S = 10


def detail_rows(run_dir: str):
    """(hash, create_s, final_s, is_cross) per original tx from the supervisor detail CSV (1 s resolution)."""
    import datetime
    fs = glob.glob(os.path.join(run_dir, "exp", "results", "*_stats_detail_tx_info.csv"))
    if not fs:
        return []
    rows = read_csv(fs[0])
    h = rows[0]
    ih, ic, iff = h.index("OriginalHash"), h.index("Tx create time"), h.index("Tx finally commit time")
    ix = h.index("Is cross-shard tx or not") if "Is cross-shard tx or not" in h else h.index("Is broker tx or not")
    out = []
    for r in rows[1:]:
        if len(r) <= max(ih, ic, iff, ix) or not r[ic] or not r[iff]:
            continue
        c = datetime.datetime.fromisoformat(r[ic]).timestamp()
        f = datetime.datetime.fromisoformat(r[iff]).timestamp()
        out.append((r[ih], c, f, r[ix] == "true"))
    return out


def quantile(vals, q):
    v = sorted(vals)
    return v[max(0, math.ceil(q * len(v)) - 1)] if v else ""


def steady_metrics(run_dir: str) -> dict:
    """Steady-state committed TPS, identical for every scheme: commits whose commit time falls in
    [first injection + STEADY_WARMUP_S, first injection + injection duration), where the injection
    duration is tx_number / tx_injection_speed (e.g. 30 s -> an exact 20 s window). Also the
    whole-run active TPS (all commits / (last commit - first injection))."""
    rows = detail_rows(run_dir)
    if not rows:
        return {}
    p = json.load(open(os.path.join(run_dir, "case.json")))
    duration = p["tx_number"] / max(p["tx_injection_speed"], 1)
    t0 = min(r[1] for r in rows)
    a, b = t0 + STEADY_WARMUP_S, t0 + duration
    out = {"injection_s": round(duration, 1),
           "active_tps": round(len(rows) / max(max(r[2] for r in rows) - t0, 1), 1)}
    if b - a < STEADY_WARMUP_S:
        out["steady_window_s"] = round(max(b - a, 0), 1)
        return out
    n = sum(1 for r in rows if a <= r[2] < b)
    out.update(steady_window_s=round(b - a, 1), steady_tps=round(n / (b - a), 1))
    return out


def bftdest_metrics(run_dir: str) -> dict:
    """Confirmation under committee BFT destination finality: inner txs as before (shard confirmation),
    cross txs at the inclusion of their authorized credit in a destination DAG block
    (cross_finality_shard=*.csv written by the destination coordinators)."""
    fin = {}
    for fp in glob.glob(os.path.join(run_dir, "exp", "block_record", "cross_finality_shard=*.csv")):
        for r in read_csv(fp)[1:]:
            if len(r) == 4:
                fin[r[0]] = (int(r[1]), int(r[2]), int(r[3]))
    if not fin:
        return {}
    lat, cross_lat, auth_lat, missing = [], [], [], 0
    for hsh, c, f, cross in detail_rows(run_dir):
        if cross:
            x = fin.get(hsh)
            if x is None:
                missing += 1
                lat.append((f - c) * 1000)
                continue
            v = (x[2] - x[0]) / 1e6
            lat.append(v)
            cross_lat.append(v)
            auth_lat.append((x[1] - x[0]) / 1e6)
        else:
            lat.append((f - c) * 1000)
    return {"confirm_bftdest_ms": round(statistics.mean(lat), 1), "confirm_bftdest_p50_ms": round(quantile(lat, .5), 1),
            "confirm_bftdest_p95_ms": round(quantile(lat, .95), 1),
            "confirm_bftdest_p99_ms": round(quantile(lat, .99), 1),
            "cross_bftdest_ms": round(statistics.mean(cross_lat), 1) if cross_lat else "",
            "cross_authorized_after_ms": round(statistics.mean(auth_lat), 1) if auth_lat else "",
            "bftdest_records": len(fin), "bftdest_missing": missing}


def clpa_destination_metrics(run_dir: str, detail: list) -> dict:
    """Measure PBFT finality at the shard committing the local transfer or relay-2 credit."""
    indexes = {name: i for i, name in enumerate(detail[0])}
    required = ("Final shard", "Creation Unix ns", "Final Unix ns")
    if not all(name in indexes for name in required):
        return {}
    offsets = {}
    meta_path = os.path.join(run_dir, "cluster.json")
    if os.path.isfile(meta_path):
        with open(meta_path) as f:
            meta = json.load(f)
        offsets = {int(node.split(":")[0]): round(meta["clock"][host]["offset_ms"] * 1e6)
                   for node, host in meta["placement"].items() if node.endswith(":0")}

    lat, cross_lat, hashes = [], [], set()
    for row in detail[1:]:
        shard, created, final = (int(row[indexes[name]]) for name in required)
        ms = (final - offsets.get(shard, 0) - created) / 1e6
        lat.append(ms)
        hashes.add(row[indexes["OriginalHash"]])
        if row[indexes["Is cross-shard tx or not"]] == "true":
            cross_lat.append(ms)
    return {
        "confirm_bftdest_ms": round(statistics.mean(lat), 1) if lat else "",
        **{f"confirm_bftdest_p{q}_ms": round(quantile(lat, q / 100), 1) if lat else "" for q in (50, 95, 99)},
        "cross_bftdest_ms": round(statistics.mean(cross_lat), 1) if cross_lat else "",
        "bftdest_records": len(lat),
        "detail_unique_rows": len(hashes),
    }


def summarize_run(run_dir: str) -> dict:
    p = json.load(open(os.path.join(run_dir, "case.json")))
    rec = {"case": p["name"], "run": p["run"], "consensus": p["consensus"], "S": p["S"], "N": p["N"],
           "tx_number": p["tx_number"], "injection": p["tx_injection_speed"], "block_interval": p["block_interval"],
           "limit": p["limit"], "pbft_poll_ms": p.get("pbft_poll_ms", 0),
           "latency": p["latency"], "spike_ms": p["spike_latency_ms"],
           "node_net_constraint_enabled": int(bool(p.get("node_net_constraint_enabled", False))),
           "node_egress_mbps": p.get("node_egress_mbps", 0.0),
           "node_one_way_delay_ms": p.get("node_one_way_delay_ms", 0),
           "rpc_timeout_s": p.get("rpc_timeout_s", 0),
           "common_wire_compress": int(bool(p.get("common_wire_compress", False))),
           "workload_kind": p.get("workload_kind", "real_eth"),
           "dag_overrides": json.dumps(p.get("dag", {}))}
    res = os.path.join(run_dir, "exp", "results")
    ex = open(os.path.join(run_dir, "exit_codes.txt")).read().split()
    rec["exit_ok"] = int(all(x.endswith("=0") for x in ex if "exit" in x) and not any("LINGER" in x or "TIMEOUT" in x for x in ex))
    rec["exit_notes"] = " ".join(x for x in ex if not x.endswith("=0") and not x.startswith("elapsed"))
    rec["elapsed_sec"] = next((x.split("=")[1] for x in ex if x.startswith("elapsed")), "")

    for prefix in ("relay", "broker"):
        bp = os.path.join(res, f"{prefix}_stats_brief_info.csv")
        if not os.path.exists(bp):
            continue
        r = read_csv(bp)
        h, rows = r[0], [x for x in r[1:] if x]
        col = lambda name: h.index(next(c for c in h if c.startswith(name)))
        committed = sum(float(x[col("Total tx #")]) for x in rows)
        inner = sum(float(x[col("Inner-shard tx #")]) for x in rows)
        t0 = min(parse_ts(x[col("Epoch start time")]) for x in rows)
        t1 = max(parse_ts(x[col("Epoch end time")]) for x in rows)
        # Epochs without txs (e.g. after the last CLPA re-partition) report NaN TCL; skip them.
        tcl = sum(float(x[col("Avg. TCL")]) * float(x[col("Total tx #")])
                  for x in rows if float(x[col("Total tx #")]) > 0) / max(committed, 1)
        rec.update(stats_kind=prefix, epochs=len(rows), committed=int(round(committed)), inner=int(inner),
                   cross=int(round(committed - inner)), ctx_ratio=round((committed - inner) / max(committed, 1), 4),
                   tps_relaystats_window=round(committed / max(t1 - t0, 1e-9), 2),
                   tps_relaystats_csv=";".join(x[col("Avg. TPS")] for x in rows),
                   mean_tcl_ms=round(tcl / 1e6, 1))
        if prefix == "broker":
            rec["broker_fallback"] = int(sum(float(x[col("Fallback-to-relay tx #")]) for x in rows))
        dp = os.path.join(res, f"{prefix}_stats_detail_tx_info.csv")
        if os.path.exists(dp):
            d = read_csv(dp)
            dh = d[0]
            if p["consensus"] in ("clpa_relay", "shardcutter_ftl", "sharded_dagbft"):
                rec.update(clpa_destination_metrics(run_dir, d))
            ci, fi = dh.index("Tx create time"), dh.index("Tx finally commit time")
            prop_cols = [i for i, c in enumerate(dh) if "propose time" in c]
            lat, first_prop, last_commit = [], [], []
            for x in d[1:]:
                if not x or not x[fi]:
                    continue
                c0, c1 = parse_ts(x[ci]), parse_ts(x[fi])
                lat.append((c1 - c0) * 1000)
                last_commit.append(c1)
                ps = [parse_ts(x[i]) for i in prop_cols if x[i]]
                if ps:
                    first_prop.append(min(ps))
            rec["detail_rows"] = len(lat)
            rec["tcl_1s_mean_ms"] = round(statistics.mean(lat), 1) if lat else ""
            # Unified latency for every scheme: tx creation to the commit of the block that makes it final
            # at its (destination) shard, as reported to the supervisor (1 s resolution).
            rec["commit_latency_mean_ms"] = rec["tcl_1s_mean_ms"]
            rec["commit_latency_p95_ms"] = pct(lat, 95) if lat else ""
            for q in (50, 95, 99):
                rec[f"tcl_1s_p{q}_ms"] = pct(lat, q)
            if first_prop and last_commit:
                rec["tps_active_1s"] = round(len(lat) / max(max(last_commit) - min(first_prop), 1), 2)

    sp = os.path.join(res, "dag_stats_summary.csv")
    if os.path.exists(sp):
        r = read_csv(sp)
        s = dict(zip(r[0], r[1]))
        keys = {"Avg. TPS (txs per second)": "tps_active_dag", "P50 TCL (ms)": "tcl_ns_p50_ms",
                "P95 TCL (ms)": "tcl_ns_p95_ms", "P99 TCL (ms)": "tcl_ns_p99_ms", "Mean TCL (ms)": "tcl_ns_mean_ms"}
        for k, v in keys.items():
            rec[v] = s.get(k, "")
        for k, v in s.items():
            rec["dag:" + k] = v
        ep = os.path.join(res, "dag_stats_epoch.csv")
        if os.path.exists(ep):
            er = read_csv(ep)
            rec["dag_epoch_rows"] = len(er) - 1
            eh = er[0]
            for col, key in (("Epoch inferred k max", "epoch_k_max"), ("Epoch confirm depth max", "epoch_depth_max")):
                if col in eh:
                    i = eh.index(col)
                    # per epoch: max over shards, as "e0:v;e1:v;..."
                    per = {}
                    for x in er[1:]:
                        if x:
                            per[int(x[1])] = max(per.get(int(x[1]), 0), int(x[i]))
                    rec[key + "_by_epoch"] = ";".join(f"e{e}:{v}" for e, v in sorted(per.items()))
                    rec[key] = max(per.values()) if per else ""
        tp = os.path.join(res, "dag_stats_timeseries.csv")
        if os.path.exists(tp):
            tr = read_csv(tp)
            th, rows = tr[0], [x for x in tr[1:] if x]
            if rows:
                ti, ki, di = th.index("ReportTime"), th.index("Current inferred k"), th.index("Confirm depth")
                t0 = min(parse_ts(x[ti]) for x in rows)
                dmin = min(int(x[di]) for x in rows)
                hi = [parse_ts(x[ti]) - t0 for x in rows if int(x[di]) > dmin]
                kh = [parse_ts(x[ti]) - t0 for x in rows if int(x[ki]) > 0]
                last_t = max(parse_ts(x[ti]) for x in rows)
                # Spike window in wall clock: the shaper clock starts at "network shaping enabled".
                if p["spike_latency_ms"] > 0:
                    t_net = shaper_start(run_dir)
                    if t_net is not None:
                        s0 = t_net + p["spike_start_sec"]
                        s1 = s0 + p["spike_duration_sec"]
                        el = [parse_ts(x[ti]) for x in rows if int(x[di]) > dmin]
                        rec["spike_window_rel_first_report_s"] = f"{s0 - t0:.1f}-{s1 - t0:.1f}"
                        rec["depth_elevated_reports_in_spike"] = sum(1 for t in el if s0 <= t < s1 + 2)
                        rec["depth_elevated_reports_outside"] = sum(1 for t in el if not s0 <= t < s1 + 2)
                        late = [t for t in el if t >= s0]
                        if late:
                            rec["depth_onset_after_spike_start_s"] = round(min(late) - s0, 1)
                            rec["depth_recovered_after_spike_end_s"] = round(max(late) - s1, 1)
                        # Post-epoch-0 steady state: drop the epoch-0 start-up transient (reports before
                        # s0 - 2 s that still belong to committee epoch 0).
                        ei = th.index("CommitteeEpoch") if "CommitteeEpoch" in th else None
                        steady = [x for x in rows
                                  if not (parse_ts(x[ti]) < s0 - 2.0 and (ei is None or int(x[ei]) == 0))]
                        in_sp = [x for x in steady if s0 <= parse_ts(x[ti]) < s1 + 2]
                        out_sp = [x for x in steady if not s0 <= parse_ts(x[ti]) < s1 + 2]
                        rec["steady_reports"] = len(steady)
                        rec["steady_depth_elevated_in_spike"] = sum(1 for x in in_sp if int(x[di]) > dmin)
                        rec["steady_depth_elevated_outside"] = sum(1 for x in out_sp if int(x[di]) > dmin)
                        rec["steady_k_max_in_spike"] = max((int(x[ki]) for x in in_sp), default="")
                        rec["steady_depth_max_in_spike"] = max((int(x[di]) for x in in_sp), default="")
                rec.update(ts_reports=len(rows), ts_k_max=max(int(x[ki]) for x in rows),
                           ts_depth_min=dmin, ts_depth_max=max(int(x[di]) for x in rows),
                           ts_depth_elevated_reports=len(hi),
                           ts_depth_elevated_s=f"{min(hi):.1f}-{max(hi):.1f}" if hi else "",
                           ts_k_positive_s=f"{min(kh):.1f}-{max(kh):.1f}" if kh else "",
                           ts_final_depth=";".join(x[di] for x in rows if parse_ts(x[ti]) >= last_t - 1.5))

    rec.update(paper_metrics(run_dir, p, rec))
    rec.update(steady_metrics(run_dir))

    if p["consensus"].startswith("dual_"):
        cm = closing_metrics(run_dir, p["S"], p["N"])
        rec.update(cm)
        snap = rec.get("dag:Committee snapshots", "")
        try:
            rec["snapshots_reconciled"] = int(int(float(snap)) == cm.get("node_closing_snapshots_max"))
        except (TypeError, ValueError):
            rec["snapshots_reconciled"] = 0
        if "inner" in rec and cm.get("shard_stateroot_match") == 1:
            rec["executed_eq_inner_plus_2cross"] = int(cm["sum_shard_executed_txs"] == rec["inner"] + 2 * rec["cross"])
    elif p["consensus"] == "sharded_dagbft":
        dm = dagbft_replica_metrics(run_dir, p["S"], p["N"])
        rec.update(dm)
        if "inner" in rec and dm.get("shard_stateroot_match") == 1:
            rec["executed_eq_inner_plus_2cross"] = int(dm["sum_shard_executed_txs"] == rec["inner"] + 2 * rec["cross"])
        for k in ("node_closing_snapshots_min", "node_closing_snapshots_max", "snapshots_reconciled"):
            rec[k] = ""
    else:
        pm = pbft_replica_metrics(run_dir, p["S"], p["N"],
                                  require_all_roots=p["consensus"] in ("clpa_relay", "shardcutter_ftl"))
        if p["consensus"] == "clpa_relay":
            pm.pop("ftl_held_payer_txs", None)
            pm.pop("ftl_concurrent_tx_segments", None)
        rec.update(pm)
        for k in ("max_pending_txs_at_close", "sum_shard_executed_txs",
                  "node_closing_snapshots_min", "node_closing_snapshots_max", "snapshots_reconciled"):
            rec[k] = ""

    rec.update(net_constraint_metrics(run_dir, p["S"], p["N"]))

    rp = os.path.join(run_dir, "rss.csv")
    if os.path.exists(rp):
        r = [list(map(float, x)) for x in read_csv(rp)[1:] if x]
        act = [x for x in r if x[5] > 0] or r
        if r:
            rec["rss_nodes_sum_peak_mb"] = round(max(x[1] for x in r) / 1024, 1)
            rec["rss_nodes_sum_mean_mb"] = round(statistics.mean(x[1] for x in act) / 1024, 1)
            rec["rss_node_max_peak_mb"] = round(max(x[2] for x in r) / 1024, 1)
            rec["rss_supervisor_peak_mb"] = round(max(x[3] for x in r) / 1024, 1)
            rec["rss_total_peak_mb"] = round(max(x[4] for x in r) / 1024, 1)
            rec["rss_total_mean_mb"] = round(statistics.mean(x[4] for x in act) / 1024, 1)

    errs = warns = 0
    for root, _dirs, files in os.walk(os.path.join(run_dir, "stdout")):
        for fn in files:
            with open(os.path.join(root, fn), errors="replace") as f:
                for line in f:
                    errs += "level=ERROR" in line
                    warns += "level=WARN" in line
    rec["stdout_error_lines"], rec["stdout_warn_lines"] = errs, warns
    depth_changes = 0
    for root, _dirs, files in os.walk(os.path.join(run_dir, "stdout")):
        for fn in files:
            with open(os.path.join(root, fn), errors="replace") as f:
                depth_changes += sum("adaptive confirmation depth changed" in line for line in f)
    rec["depth_change_log_lines"] = depth_changes
    return rec


def write_summary(suite_dir: str):
    runs = sorted(d for d in os.listdir(suite_dir) if os.path.exists(os.path.join(suite_dir, d, "exit_codes.txt")))
    recs = [summarize_run(os.path.join(suite_dir, d)) for d in runs]
    if not recs:
        return
    cols = []
    trailing = set(CLPA_SUMMARY_FIELDS) | set(DAGBFT_SUMMARY_FIELDS)
    for r in recs:
        for k in r:
            if k not in cols and k not in trailing:
                cols.append(k)
    cols.extend(k for k in CLPA_SUMMARY_FIELDS if any(k in r for r in recs))
    cols.extend(k for k in DAGBFT_SUMMARY_FIELDS if any(k in r for r in recs))
    with open(os.path.join(suite_dir, "summary.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(recs)
    print(f"[harness] wrote {os.path.join(suite_dir, 'summary.csv')} ({len(recs)} runs)")

    by_case = {}
    for r in recs:
        by_case.setdefault(r["case"], []).append(r)
    if max(len(v) for v in by_case.values()) < 2:
        return
    agg_rows = []
    for name, rs in by_case.items():
        row = {"case": name, "runs": len(rs)}
        for k in cols:
            if k in ("case", "run"):
                continue
            vals = []
            raw = [r.get(k, "") for r in rs]
            if all(v == "" for v in raw):
                row[k] = ""
                continue
            for v in raw:
                try:
                    vals.append(float(v))
                except (TypeError, ValueError):
                    vals = None
                    break
            if vals:
                row[k + "_mean"] = round(statistics.mean(vals), 4)
                row[k + "_std"] = round(statistics.stdev(vals), 4) if len(vals) > 1 else 0.0
            else:
                row[k] = rs[0].get(k, "")
        agg_rows.append(row)
    acols = []
    for r in agg_rows:
        for k in r:
            if k not in acols:
                acols.append(k)
    with open(os.path.join(suite_dir, "summary_agg.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=acols)
        w.writeheader()
        w.writerows(agg_rows)
    print(f"[harness] wrote {os.path.join(suite_dir, 'summary_agg.csv')}")


def run_complete(run_dir: str) -> bool:
    """True iff exit_codes.txt exists, every process exited 0 and nothing timed out or lingered."""
    fp = os.path.join(run_dir, "exit_codes.txt")
    if not os.path.exists(fp):
        return False
    toks = open(fp).read().split()
    exits = [x for x in toks if "_exit=" in x or x.startswith("supervisor_exit=")]
    if not exits or any("TIMEOUT" in x or "LINGERING" in x for x in toks):
        return False
    return all(x.endswith("=0") for x in exits)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--suite", required=True, choices=sorted(SUITES))
    ap.add_argument("--runs", type=int, default=1)
    ap.add_argument("--out-dir", default=DEFAULT_OUT)
    ap.add_argument("--skip-build", action="store_true", help="reuse <out-dir>/bin binaries")
    ap.add_argument("--only", default="", help="comma-separated case names (prefix match)")
    ap.add_argument("--summarize-only", action="store_true")
    ap.add_argument("--keep-db", action="store_true", help="keep boltdb/trie_db (deleted by default)")
    ap.add_argument("--resume", action="store_true",
                    help="skip <case>_r<run> whose exit_codes.txt shows every process exit=0 (no TIMEOUT/LINGERING)")
    a = ap.parse_args()

    out_dir = os.path.abspath(a.out_dir)
    if out_dir.startswith(REPO + os.sep) or out_dir == REPO:
        sys.exit("--out-dir must be outside the git repository")
    # --out-dir .../c1_pilot with --suite c1_pilot writes straight into that directory.
    suite_dir = out_dir if os.path.basename(out_dir) == a.suite else os.path.join(out_dir, a.suite)
    os.makedirs(suite_dir, exist_ok=True)
    if a.summarize_only:
        write_summary(suite_dir)
        return

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    bin_dir = os.path.join(out_dir, "bin")
    if not a.skip_build:
        build(bin_dir)
    cases = SUITES[a.suite]()
    if a.only:
        want = a.only.split(",")
        cases = [c for c in cases if any(c["name"].startswith(w) for w in want)]
    slot = 0
    for run in range(1, a.runs + 1):
        for c in cases:
            if a.resume and run_complete(os.path.join(suite_dir, f"{c['name']}_r{run}")):
                print(f"[harness] resume: skip {c['name']} r{run} (complete)", flush=True)
                slot += 1
                continue
            run_case(c, run, suite_dir, bin_dir, slot, a.keep_db)
            slot += 1
            time.sleep(2)  # let sockets leave TIME_WAIT-sensitive states
    write_summary(suite_dir)


if __name__ == "__main__":
    main()
