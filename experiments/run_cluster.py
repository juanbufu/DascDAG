#!/usr/bin/env python3
"""Formal three-host LAN harness (Python 3 standard library only; the remote hosts need nothing but sh/ps/awk).

Reuses experiments/run_experiments.py for config generation, suites' parameters and every metric
(summarize_run / paper_metrics / steady_metrics / bftdest_metrics), so single-host and cluster results
are computed by the same code.

Per run:
  * placement: nodes of every shard are spread round-robin over the hosts (host 0 also runs the
    supervisor and gets fewer nodes: e.g. 2x4 -> 2/3/3, 4x4 -> 4/6/6, 8x4 -> 10/11/11);
  * one ip_table.json with the hosts' LAN addresses and high unprivileged ports that are free on every host;
  * per-host config.yaml (identical except for the host-local output paths);
  * nodes start through experiments/cluster_launch.sh (wrapped in `caffeinate -i`, over ssh for remote
    hosts); the supervisor starts on host 0 only after every node port accepts TCP connections;
  * clock offsets of every host relative to host 0 (min-RTT probe over ssh) are stored in cluster.json and
    used to correct destination finality timestamps written by remote coordinators;
  * logs/CSVs are pulled back into the local run directory, then the remote run directory (bbolt/leveldb
    state included) is deleted and no remote consensus process may remain (checked).

Binaries: CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build, copied to <remote_root>/bin on remote hosts.

Usage: python3 experiments/run_cluster.py --suite p6_smoke [--runs N] [--out-dir DIR] [--only CASE,...]
       [--skip-build] [--resume] [--summarize-only]
"""

from __future__ import annotations

import argparse
import csv
import glob
import hashlib
import json
import os
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import run_experiments as rx  # noqa: E402

REPO = rx.REPO
DEFAULT_OUT = os.path.join(rx.DEFAULT_OUT, "p6_3host_lan")
BASELINES_OUT = os.path.join(os.path.dirname(DEFAULT_OUT), "p6_baselines_clpa_shardcutter")
ALL_SOTA_OUT = os.path.join(os.path.dirname(DEFAULT_OUT), "p6_baselines_all_sota")
FROZEN_PLAN_A_OUT = os.path.join(os.path.dirname(DEFAULT_OUT), "p6_formal_planA_0cec485")
LAUNCHER = os.path.join(REPO, "experiments", "cluster_launch.sh")


def load_hosts() -> tuple[list[dict], str]:
    """Hosts and remote working directory from DASCDAG_HOSTS, else configs/hosts.json, else the
    placeholder template configs/hosts.example.json (enough for the fixtures and --summarize-only).
    Host 0 is the machine running this script (supervisor + some nodes); iface = its LAN interface."""
    candidates = [os.environ.get("DASCDAG_HOSTS", ""), os.path.join(REPO, "configs", "hosts.json"),
                  os.path.join(REPO, "configs", "hosts.example.json")]
    path = next(c for c in candidates if c and os.path.exists(c))
    with open(path) as f:
        cfg = json.load(f)
    return cfg["hosts"], cfg["remote_root"]


HOSTS, REMOTE_ROOT = load_hosts()
ALL_SOTA_REMOTE_ROOT = f"{REMOTE_ROOT}_all_sota"

SSH_OPTS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15",
            "-o", "ControlMaster=auto", "-o", "ControlPath=/tmp/ssh-xdag-%r@%h:%p", "-o", "ControlPersist=900"]
PORT_LO, PORT_HI = 47000, 48999
BINARIES = ("consensusnode", "supervisor", "txinjector", "measurereplay")
INJECTOR_SHARD = 2147483646
REMOTE_CSV = f"{REMOTE_ROOT}/data/{os.path.basename(rx.TX_CSV)}"
# Testbed corrections (all schemes): client txs enter each host locally (per-host tx
# injectors fed with tx references by the supervisor) and block reports stay on the nodes' disks
# (lean copies to the supervisor, measurement replayed after the run).
LOCAL_MODES = {"report_mode": "local", "inject_mode": "local"}
GOMEMLIMIT = os.environ.get("XDAG_GOMEMLIMIT", "off")
GOGC = os.environ.get("XDAG_GOGC", "100")
NODE_EXIT_GRACE = 90

LIVE: list[subprocess.Popen] = []
GIT_COMMIT = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO, capture_output=True, text=True).stdout.strip()


# --------------------------------------------------------------------------------------------
# Suites (parameters identical to the single-host suite; d = 5 is the main depth)
# --------------------------------------------------------------------------------------------

def hi_load(S, N):
    return dict(S=S, N=N, tx_number=600000, tx_injection_speed=20000, limit=5000, block_interval=2000,
                pbft_poll_ms=rx.FORMAL_PBFT_POLL_MS, epoch_duration=50, latency=0, bandwidth=0, timeout=1800)


def lo_load(S, N):
    return dict(hi_load(S, N), tx_number=20000, tx_injection_speed=1000, timeout=900)


def env_b(base: dict, egress_mbps: float = 20.0, delay_ms: int = 20, **kw) -> dict:
    return dict(base, node_net_constraint_enabled=True, node_egress_mbps=egress_mbps,
                node_one_way_delay_ms=delay_ms, **kw)


FORMAL_SEEDS = [20261221, 20261222, 20261223, 20261224, 20261225]
OURS = "dual_ghostdag_relay"
MONOXIDE = "static_relay"
BROKERCHAIN = "clpa_broker"
SHARDED_DAGBFT = "sharded_dagbft"
COMPLEMENTARY_BASELINES = ("clpa_relay", "shardcutter_ftl")
BASELINE_SEEDS = {
    "00_baselines_ext_smoke": [20261221],
    "01_baselines_A_hi": FORMAL_SEEDS,
    "01_baselines_A_lo": FORMAL_SEEDS[:3],
    "01_baselines_B_hi": FORMAL_SEEDS[:3],
}
DAGBFT_SEEDS = {
    "00_dagbft_smoke": [20261221],
    "01_dagbft_A_hi": FORMAL_SEEDS,
    "01_dagbft_scaling_S2_A": FORMAL_SEEDS,
    "01_dagbft_A_lo": FORMAL_SEEDS[:3],
    "01_dagbft_B_hi": FORMAL_SEEDS[:3],
}


def complementary_cases(environments):
    return [
        rx.case(f"S{load['S']}N{load['N']}_{label}_{consensus}", consensus=consensus, **load)
        for label, load in environments
        for consensus in COMPLEMENTARY_BASELINES
    ]


def suite_baselines_ext_smoke():
    return complementary_cases((("hi_A", hi_load(8, 4)), ("hi_B", env_b(hi_load(8, 4)))))


def suite_baselines_A_hi():
    return complementary_cases(("hi_A", hi_load(s, n)) for s, n in ((2, 4), (4, 4), (6, 4), (8, 4), (4, 8)))


def suite_baselines_A_lo():
    return complementary_cases(("lo_A", lo_load(s, 4)) for s in (2, 4, 6, 8))


def suite_baselines_B_hi():
    return complementary_cases(("hi_B", env_b(hi_load(s, 4))) for s in (2, 4, 6, 8))


def dagbft_cases(environments):
    return [
        rx.case(f"S{load['S']}N{load['N']}_{label}_{SHARDED_DAGBFT}", consensus=SHARDED_DAGBFT, **load)
        for label, load in environments
    ]


def suite_dagbft_smoke():
    """4-run extreme smoke gate (seed 20261221): 8x4 Env A hi, 8x4 Env B hi, 2x8 Env A hi, 4x8 Env A hi."""
    return dagbft_cases((
        ("hi_A", hi_load(8, 4)),
        ("hi_B", env_b(hi_load(8, 4))),
        ("hi_A", hi_load(2, 8)),
        ("hi_A", hi_load(4, 8)),
    ))


def suite_dagbft_A_hi():
    """Formal Env A high load: 2x4, 4x4, 6x4, 8x4, 4x8 x 5 seeds (25 runs)."""
    return dagbft_cases(("hi_A", hi_load(s, n)) for s, n in ((2, 4), (4, 4), (6, 4), (8, 4), (4, 8)))


def suite_dagbft_scaling_S2_A():
    """Formal Env A N-scaling: 2x8, 2x12, 2x16 x 5 seeds (15 runs)."""
    return dagbft_cases(("hi_A", hi_load(2, n)) for n in (8, 12, 16))


def suite_dagbft_A_lo():
    """Formal Env A low load: 2x4, 4x4, 6x4, 8x4 x 3 seeds (12 runs)."""
    return dagbft_cases(("lo_A", lo_load(s, 4)) for s in (2, 4, 6, 8))


def suite_dagbft_B_hi():
    """Formal Env B (20 Mbps + 20 ms) high load: 2x4, 4x4, 6x4, 8x4 x 3 seeds (12 runs)."""
    return dagbft_cases(("hi_B", env_b(hi_load(s, 4))) for s in (2, 4, 6, 8))


def three_schemes_formal(prefix: str, a: dict, dag_overrides: dict | None = None,
                         scheme_order: tuple[str, ...] = ("ours", "monoxide", "brokerchain")) -> list[dict]:
    dag_cfg = rx.formal_opt_dag(a["S"], **(dag_overrides or {}))
    table = {
        "ours": rx.case(f"{prefix}_ours_full", consensus=OURS, dag=dag_cfg, **a),
        "monoxide": rx.case(f"{prefix}_monoxide", consensus=MONOXIDE, **a),
        "brokerchain": rx.case(f"{prefix}_brokerchain", consensus=BROKERCHAIN, **a),
    }
    return [table[k] for k in scheme_order]


def suite_formal_smoke_gate():
    """Stage 1 4-run extreme smoke gate (seed 20261221, 600k @ 20k/s, 2000/5000/500):
      1-3. Env B (20 Mbps + 20 ms, incl. same-host) 8x4 high load: ours_full, monoxide, brokerchain;
      4.   Env A (3-host LAN, unshaped) 2x16 high load: ours_full."""
    b84 = env_b(hi_load(8, 4))
    a216 = hi_load(2, 16)
    seed_ov = {"poisson_seed": FORMAL_SEEDS[0]}
    out = three_schemes_formal("S8N4_hi_B", b84, dag_overrides=seed_ov)
    out.append(rx.case("S2N16_hi_A_ours_full", consensus=OURS, dag=rx.formal_opt_dag(2, **seed_ov), **a216))
    return out


def suite_01_main_A_hi():
    """Formal Env A main high load: N=4, S in {2,4,6,8}, three schemes (12 cases x 5 = 60 runs)."""
    out = []
    for S in (2, 4, 6, 8):
        out += three_schemes_formal(f"S{S}N4_hi_A", hi_load(S, 4))
    return out


def suite_01_main_A_lo():
    """Formal Env A main low load: N=4, S in {2,4,6,8}, three schemes (12 cases x 3 = 36 runs)."""
    out = []
    for S in (2, 4, 6, 8):
        out += three_schemes_formal(f"S{S}N4_lo_A", lo_load(S, 4))
    return out


def suite_01_main_A():
    """Combined Env A main H/L: N=4, S in {2,4,6,8}, three schemes."""
    return suite_01_main_A_hi() + suite_01_main_A_lo()


def suite_01_scaling_S2_A():
    """Formal Env A node scaling: S=2, N in {8,12,16}, high load, three schemes (9 cases x 5 = 45 runs)."""
    out = []
    for N in (8, 12, 16):
        out += three_schemes_formal(f"S2N{N}_hi_A", hi_load(2, N))
    return out


def suite_01_main_4x8_A():
    """Formal Env A 4x8: high load, three schemes (3 cases x 5 = 15 runs)."""
    return three_schemes_formal("S4N8_hi_A", hi_load(4, 8))


def suite_02_depth_epoch_A():
    """Formal Env A depth & epoch sensitivity on 4x4 ours (hi & lo):
    d in {3, 7, 13} and d=5 epoch_intervals in {3, 10} (d=5, epoch=5 comes from 01_main_A_hi/lo; 10 cases x 3 = 30 runs)."""
    out = []
    for tag, a in (("hi", hi_load(4, 4)), ("lo", lo_load(4, 4))):
        for d in (3, 7, 13):
            out.append(rx.case(f"S4N4_{tag}_A_d{d}", consensus=OURS,
                               dag=rx.formal_opt_dag(4, fixed_confirm_depth=d), **a))
        for e in (3, 10):
            out.append(rx.case(f"S4N4_{tag}_A_d5_epoch{e}", consensus=OURS,
                               dag=rx.formal_opt_dag(4, epoch_intervals=e), **a))
    return out


def suite_03_routing_d6_A():
    """Formal Env A routing & D6 ablation on 4x4, 8x4, 4x8 ours high load (6 cases x 3 = 18 runs):
      - opposite propagation mode vs adaptive default (4x4 & 8x4: force routing; 4x8: force flood);
      - flood + D6 owner packing enabled."""
    out = []
    for S, N in ((4, 4), (8, 4), (4, 8)):
        a = hi_load(S, N)
        if N < 8:
            out.append(rx.case(f"S{S}N{N}_hi_A_routing_forced", consensus=OURS,
                               dag=rx.formal_opt_dag(S, owner_routing_min_nodes=2), **a))
        else:
            out.append(rx.case(f"S{S}N{N}_hi_A_flood", consensus=OURS,
                               dag=rx.formal_opt_dag(S, owner_routing=False), **a))
        out.append(rx.case(f"S{S}N{N}_hi_A_flood_packing", consensus=OURS,
                           dag=rx.formal_opt_dag(S, owner_routing=False, owner_packing=True), **a))
    return out


def suite_03_opt_ablation_planA():
    """Formal leave-one-out & codec-bundle optimization ablation in Env A (6 cases x 3 = 18 runs):
      - 8x4 H turning off each of root_limit, compact_cross_report, compress_tx_forward, outbox_bulk_split individually;
      - 2x4 H and 8x4 H turning off all three wire codecs (compact=off, forward=off, txresp=off)."""
    a84 = hi_load(8, 4)
    a24 = hi_load(2, 4)
    all_codec_off = dict(compact_cross_report=False, compress_tx_forward=False, optimize_tx_resp=False)
    return [
        rx.case("S8N4_hi_A_off_root_limit", consensus=OURS,
                dag=rx.formal_opt_dag(8, regular_root_entry_limit=0), **a84),
        rx.case("S8N4_hi_A_off_compact", consensus=OURS,
                dag=rx.formal_opt_dag(8, compact_cross_report=False), **a84),
        rx.case("S8N4_hi_A_off_forward", consensus=OURS,
                dag=rx.formal_opt_dag(8, compress_tx_forward=False), **a84),
        rx.case("S8N4_hi_A_off_split", consensus=OURS,
                dag=rx.formal_opt_dag(8, outbox_bulk_split=False), **a84),
        rx.case("S2N4_hi_A_off_all_codec", consensus=OURS,
                dag=rx.formal_opt_dag(2, **all_codec_off), **a24),
        rx.case("S8N4_hi_A_off_all_codec", consensus=OURS,
                dag=rx.formal_opt_dag(8, **all_codec_off), **a84),
    ]


def suite_03_opt_ablation_AB():
    """Formal Env A + Env B cumulative 6-optimization ablation on 8x4 high load."""
    base_off = dict(
        regular_root_entry_limit=0, compact_cross_report=False, compress_tx_forward=False,
        committee_liveness_fix=False, outbox_bulk_split=False, optimize_tx_resp=False,
    )
    steps = [
        ("opt0_base", {}),
        ("opt1_rootcap", {"regular_root_entry_limit": 8 * rx.FORMAL_BLOCK_LIMIT}),
        ("opt2_compact_report", {"compact_cross_report": True}),
        ("opt3_compress_fwd", {"compress_tx_forward": True}),
        ("opt4_liveness_fix", {"committee_liveness_fix": True}),
        ("opt5_bulk_split", {"outbox_bulk_split": True}),
        ("opt6_full", {"optimize_tx_resp": True}),
    ]
    out = []
    for env_tag, a in (("A", hi_load(8, 4)), ("B", env_b(hi_load(8, 4)))):
        cur = dict(base_off)
        for label, delta in steps:
            cur.update(delta)
            out.append(rx.case(f"S8N4_hi_{env_tag}_{label}", consensus=OURS,
                               dag=rx.formal_opt_dag(8, **cur), **a))
    return out


def suite_04_security_A():
    """Formal Env A security & fault-injection suite on 4x4 ours low load (3 cases x 3 = 9 runs):
    equivocate1, silent1, spike250 (baseline comes from 01_main_A_lo)."""
    a = lo_load(4, 4)
    spike = dict(a, spike_start_sec=10, spike_duration_sec=10, spike_latency_ms=250)
    return [
        rx.case("S4N4_lo_A_equivocate1", consensus=OURS,
                dag=rx.formal_opt_dag(4, equivocating_committee_nodes=1), **a),
        rx.case("S4N4_lo_A_silent1", consensus=OURS,
                dag=rx.formal_opt_dag(4, faulty_committee_nodes=1), **a),
        rx.case("S4N4_lo_A_spike250", consensus=OURS, dag=rx.formal_opt_dag(4), **spike),
    ]


def suite_01_main_B():
    """Formal Env B (20 Mbps + 20 ms incl. same-host) main high load:
    N=4, S in {2,4,6,8}, three schemes (12 cases x 3 = 36 runs)."""
    out = []
    for S in (2, 4, 6, 8):
        out += three_schemes_formal(f"S{S}N4_hi_B", env_b(hi_load(S, 4)))
    return out


def suite_01_uniform_B():
    """Formal Env B (20 Mbps + 20 ms) uniform same-cross-rate workload: S in {4,6,8}, N=4, high load."""
    out = []
    for S in (4, 6, 8):
        a = env_b(hi_load(S, 4), workload_kind="uniform_same_cross_rate")
        out += three_schemes_formal(f"S{S}N4_hi_B_uniform", a)
    return out


def suite_05_fairness_B():
    """Formal Env B fairness controls (Table 5):
      - rpc_timeout_s=30 on 8x4 for all three schemes;
      - common_wire_compress=True on 4/6/8x4 for all three schemes."""
    out = []
    out += three_schemes_formal("S8N4_hi_B_rpct30", env_b(hi_load(8, 4), rpc_timeout_s=30))
    for S in (4, 6, 8):
        out += three_schemes_formal(f"S{S}N4_hi_B_wirez", env_b(hi_load(S, 4), common_wire_compress=True))
    return out


def suite_06_sustained_AB():
    """Formal Env A + Env B sustained long-horizon (1,200,000 txs @ 20,000 tx/s = 60 s injection), 4x4."""
    out = []
    sust_a = dict(hi_load(4, 4), tx_number=1200000, timeout=2400)
    sust_b = env_b(sust_a)
    out += three_schemes_formal("S4N4_sust_A", sust_a)
    out += three_schemes_formal("S4N4_sust_B", sust_b)
    return out


def suite_p6_smoke():
    a = lo_load(2, 4)
    return [rx.case("S2N4_lo_ours_d5", consensus=OURS, dag=rx.FINAL_DAG_D5, **a),
            rx.case("S2N4_lo_monoxide", consensus=MONOXIDE, **a)]


def three_schemes(prefix, a):
    return [rx.case(f"{prefix}_ours_d5", consensus=OURS, dag=rx.FINAL_DAG_D5, **a),
            rx.case(f"{prefix}_monoxide", consensus=MONOXIDE, **a),
            rx.case(f"{prefix}_brokerchain", consensus=BROKERCHAIN, **a)]


def suite_p6_main():
    """Final grid, left figure: fixed N = 4, S in {2, 4, 6, 8} (8/16/24/32 nodes), high and low load, three
    schemes, all at the platform's default per-node parameters (block_interval 2000 ms, limit 5000,
    PBFT poll 500 ms)."""
    out = []
    for S in (2, 4, 6, 8):
        out += three_schemes(f"S{S}N4_hi", hi_load(S, 4))
        out += three_schemes(f"S{S}N4_lo", lo_load(S, 4))
    return out


def suite_p6_scaling_s2():
    """Final grid, right figure: fixed S = 2, N in {8, 12, 16} (2x4 is shared with 01_main_and_scaling),
    high load, three schemes."""
    out = []
    for N in (8, 12, 16):
        out += three_schemes(f"S2N{N}_hi", hi_load(2, N))
    return out


def suite_p6_main_4x8():
    return three_schemes("S4N8_hi", hi_load(4, 8)) + three_schemes("S4N8_lo", lo_load(4, 8))


def suite_p6_depth_epoch():
    out = []
    for tag, a in (("hi", hi_load(4, 4)), ("lo", lo_load(4, 4))):
        for d in (3, 5, 7, 13):
            out.append(rx.case(f"S4N4_{tag}_d{d}", consensus=OURS, dag=dict(rx.FINAL_DAG, fixed_confirm_depth=d), **a))
        for e in (3, 10):  # epoch 5 = the d5 case above
            out.append(rx.case(f"S4N4_{tag}_d5_epoch{e}", consensus=OURS, dag=dict(rx.FINAL_DAG_D5, epoch_intervals=e), **a))
    return out


def suite_p6_ablation_d6():
    """Propagation-mode and D6 ablation (high load, ours d = 5) on 4x4, 8x4, 4x8: size-adaptive default
    (flood + compact relay below 8 miners, owner routing from 8), forced flood, forced owner routing,
    and D6 owner-preferred packing (flood)."""
    out = []
    for S, N in ((4, 4), (8, 4), (4, 8)):
        a = hi_load(S, N)
        out.append(rx.case(f"S{S}N{N}_hi_d5_adaptive", consensus=OURS, dag=rx.FINAL_DAG_D5, **a))
        out.append(rx.case(f"S{S}N{N}_hi_d5_flood", consensus=OURS, dag=dict(rx.FINAL_DAG_D5, owner_routing=False), **a))
        out.append(rx.case(f"S{S}N{N}_hi_d5_routing", consensus=OURS, dag=dict(rx.FINAL_DAG_D5, owner_routing_min_nodes=2), **a))
        out.append(rx.case(f"S{S}N{N}_hi_d5_packing_on", consensus=OURS,
                           dag=dict(rx.FINAL_DAG_D5, owner_routing=False, owner_packing=True), **a))
    return out


def suite_p6_security():
    a = lo_load(4, 4)
    spike = dict(a, spike_start_sec=10, spike_duration_sec=10, spike_latency_ms=250)
    return [
        rx.case("S4N4_lo_d5_baseline", consensus=OURS, dag=rx.FINAL_DAG_D5, **a),
        rx.case("S4N4_lo_d5_equivocate1", consensus=OURS, dag=dict(rx.FINAL_DAG_D5, equivocating_committee_nodes=1), **a),
        rx.case("S4N4_lo_d5_silent1", consensus=OURS, dag=dict(rx.FINAL_DAG_D5, faulty_committee_nodes=1), **a),
        rx.case("S4N4_lo_d5_spike250", consensus=OURS, dag=rx.FINAL_DAG_D5, **spike),
        rx.case("S4N4_lo_monoxide_spike250", consensus=MONOXIDE, **spike),
        rx.case("S4N4_lo_brokerchain_spike250", consensus=BROKERCHAIN, **spike),
    ]


def suite_p6_preflight():
    """Pre-flight corner check (1 run each): A 4x4 hi, B 8x4 hi, C max nodes per shard (2x16 hi, and the
    grid's 4x8 hi), all three schemes; D 4x4 lo (three schemes) and non-default parameters (d = 7, D6 on)."""
    out = []
    for S, N in ((4, 4), (8, 4), (2, 16), (4, 8)):
        out += three_schemes(f"S{S}N{N}_hi", hi_load(S, N))
    out += three_schemes("S4N4_lo", lo_load(4, 4))
    out.append(rx.case("S4N4_hi_d7", consensus=OURS, dag=dict(rx.FINAL_DAG, fixed_confirm_depth=7), **hi_load(4, 4)))
    out.append(rx.case("S4N4_hi_d5_packing_on", consensus=OURS, dag=dict(rx.FINAL_DAG_D5, owner_packing=True), **hi_load(4, 4)))
    return out


def suite_p6_recheck():
    """Owner's recheck after the testbed corrections: 4x4 / 8x4 / 4x8 / 2x16 high load and 4x4 low load,
    three schemes each (1 run)."""
    out = []
    for S, N in ((4, 4), (8, 4), (4, 8), (2, 16)):
        out += three_schemes(f"S{S}N{N}_hi", hi_load(S, N))
    return out + three_schemes("S4N4_lo", lo_load(4, 4))


def suite_diag_2x16():
    """Diagnosis of the 2x16 committee stall: short timeout."""
    return [rx.case("S2N16_hi_ours_d5_diag", consensus=OURS, dag=rx.FINAL_DAG_D5, **dict(hi_load(2, 16), timeout=180))]


def tuned(scheme: str) -> dict:
    """Best tuned baseline parameters found by 00_fair_probe, from XDAG_TUNED_<SCHEME> (JSON with
    block_interval, limit, pbft_poll_ms); empty when not set."""
    v = os.environ.get(f"XDAG_TUNED_{scheme.upper()}", "")
    return json.loads(v) if v else {}


def baselines(prefix, a):
    out = [rx.case(f"{prefix}_monoxide", consensus=MONOXIDE, **a), rx.case(f"{prefix}_brokerchain", consensus=BROKERCHAIN, **a)]
    for name, cons in (("monoxide", MONOXIDE), ("brokerchain", BROKERCHAIN)):
        t = tuned(name)
        if t:
            out.append(rx.case(f"{prefix}_{name}_tuned", consensus=cons, **dict(a, **t)))
    return out


def suite_fair_probe():
    """4x4 high load: baselines at the platform defaults and with the timer limits removed (PBFT poll
    100 ms, block_interval in {0, 500, 1000} ms, limit in {5000, 10000, 20000}); ours at the default
    per-miner limit and with the same shard-level block budget (limit 5000 / N per miner)."""
    a = hi_load(4, 4)
    out = [rx.case("S4N4_hi_monoxide", consensus=MONOXIDE, **a), rx.case("S4N4_hi_brokerchain", consensus=BROKERCHAIN, **a)]
    for bi in (0, 500, 1000):
        for lim in (5000, 10000, 20000):
            t = dict(a, block_interval=bi, limit=lim, pbft_poll_ms=100)
            out.append(rx.case(f"S4N4_hi_monoxide_bi{bi}_l{lim}_p100", consensus=MONOXIDE, **t))
            out.append(rx.case(f"S4N4_hi_brokerchain_bi{bi}_l{lim}_p100", consensus=BROKERCHAIN, **t))
    out.append(rx.case("S4N4_hi_ours_d5", consensus=OURS, dag=rx.FINAL_DAG_D5, **a))
    out.append(rx.case("S4N4_hi_ours_d5_l1250", consensus=OURS, dag=rx.FINAL_DAG_D5, **dict(a, limit=1250)))
    return out


def suite_scaling_s2():
    """Fixed S = 2, N in {4, 8, 12, 16}, high load: ours and both baselines (default and tuned)."""
    out = []
    for N in (4, 8, 12, 16):
        a = hi_load(2, N)
        out.append(rx.case(f"S2N{N}_hi_ours_d5", consensus=OURS, dag=rx.FINAL_DAG_D5, **a))
        out += baselines(f"S2N{N}_hi", a)
    return out


def suite_guard_points():
    """Regression guard points: 8x4 and 4x8 high load, 4x4 low load."""
    out = []
    for tag, a in (("S8N4_hi", hi_load(8, 4)), ("S4N8_hi", hi_load(4, 8)), ("S4N4_lo", lo_load(4, 4))):
        out.append(rx.case(f"{tag}_ours_d5", consensus=OURS, dag=rx.FINAL_DAG_D5, **a))
        out += baselines(tag, a)
    return out


def suite_grid_check():
    """One-run readiness check of the final grid points not yet run on db62b3a."""
    pick = lambda cases, names: [c for c in cases if c["name"] in names]
    out = [c for c in suite_p6_main() if c["name"].startswith("S6N4_")]
    out += pick(suite_p6_depth_epoch(), {"S4N4_hi_d3", "S4N4_hi_d13", "S4N4_hi_d5_epoch3", "S4N4_hi_d5_epoch10"})
    out += pick(suite_p6_ablation_d6(), {"S4N8_hi_d5_flood", "S4N8_hi_d5_routing", "S4N4_hi_d5_packing_on"})
    out += suite_p6_security()
    return out


SUITES = {
    "00_baselines_ext_smoke": suite_baselines_ext_smoke,
    "01_baselines_A_hi": suite_baselines_A_hi,
    "01_baselines_A_lo": suite_baselines_A_lo,
    "01_baselines_B_hi": suite_baselines_B_hi,
    "00_dagbft_smoke": suite_dagbft_smoke,
    "01_dagbft_A_hi": suite_dagbft_A_hi,
    "01_dagbft_scaling_S2_A": suite_dagbft_scaling_S2_A,
    "01_dagbft_A_lo": suite_dagbft_A_lo,
    "01_dagbft_B_hi": suite_dagbft_B_hi,
    # Smoke gate and formal multi-seed suites
    "00_formal_smoke_gate": suite_formal_smoke_gate,
    "01_main_A_hi": suite_01_main_A_hi,
    "01_main_A_lo": suite_01_main_A_lo,
    "01_main_A": suite_01_main_A,
    "01_scaling_S2_A": suite_01_scaling_S2_A,
    "01_main_4x8_A": suite_01_main_4x8_A,
    "02_depth_epoch_A": suite_02_depth_epoch_A,
    "03_routing_d6_A": suite_03_routing_d6_A,
    "03_opt_ablation_planA": suite_03_opt_ablation_planA,
    "03_opt_ablation_AB": suite_03_opt_ablation_AB,
    "04_security_A": suite_04_security_A,
    "01_main_B": suite_01_main_B,
    "01_uniform_B": suite_01_uniform_B,
    "05_fairness_B": suite_05_fairness_B,
    "06_sustained_AB": suite_06_sustained_AB,
    # Legacy three-host suites preserved intact
    "11_grid_check_1run": suite_grid_check, "01_scaling_S2": suite_p6_scaling_s2,
    "00_fair_probe": suite_fair_probe, "00_scaling_S2": suite_scaling_s2, "00_guard_points": suite_guard_points,
    "diag_2x16": suite_diag_2x16, "00_recheck_local": suite_p6_recheck, "00_preflight": suite_p6_preflight,
    "00_smoke": suite_p6_smoke, "01_main_and_scaling": suite_p6_main, "01_main_4x8": suite_p6_main_4x8,
    "02_depth_and_epoch": suite_p6_depth_epoch, "03_ablation_d6": suite_p6_ablation_d6,
    "04_security_robustness": suite_p6_security,
}

FORMAL_SUITE_NAMES = {
    "00_formal_smoke_gate", "01_main_A_hi", "01_main_A_lo", "01_main_A", "01_scaling_S2_A",
    "01_main_4x8_A", "02_depth_epoch_A", "03_routing_d6_A", "03_opt_ablation_planA",
    "03_opt_ablation_AB", "04_security_A", "01_main_B", "01_uniform_B", "05_fairness_B",
    "06_sustained_AB",
}


# --------------------------------------------------------------------------------------------
# Hosts
# --------------------------------------------------------------------------------------------

def ssh(host, cmd, check=True, timeout=120, **kw):
    return subprocess.run(["ssh", *SSH_OPTS, host["ssh"], cmd], check=check, timeout=timeout,
                          capture_output=True, text=True, **kw)


def scp(host, srcs, dst):
    subprocess.run(["scp", "-q", *SSH_OPTS, *srcs, f"{host['ssh']}:{dst}"], check=True, timeout=300)


def remote_hosts():
    return [h for h in HOSTS if h["ssh"]]


def clock_offset_ms(host) -> tuple[float, float]:
    """(offset_ms, rtt_ms) of host's clock relative to this machine; min-RTT sample of 15 probes."""
    p = subprocess.Popen(["ssh", *SSH_OPTS, host["ssh"],
                          "perl -MTime::HiRes=time -e '$|=1; while(<STDIN>){printf(\"%.6f\\n\", time)}'"],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
    best = None
    try:
        for _ in range(15):
            t0 = time.time()
            p.stdin.write("x\n")
            p.stdin.flush()
            r = float(p.stdout.readline())
            t1 = time.time()
            if best is None or t1 - t0 < best[0]:
                best = (t1 - t0, r - (t0 + t1) / 2)
    finally:
        p.stdin.close()
        p.wait(timeout=30)
    return round(best[1] * 1e3, 2), round(best[0] * 1e3, 2)


def listening_ports(host) -> set[int]:
    cmd = "lsof -nP -iTCP -sTCP:LISTEN 2>/dev/null | awk 'NR>1{print $9}'"
    out = ssh(host, cmd, check=False).stdout if host["ssh"] else \
        subprocess.run(["sh", "-c", cmd], capture_output=True, text=True).stdout
    ports = set()
    for x in out.split():
        try:
            ports.add(int(x.rsplit(":", 1)[1]))
        except (IndexError, ValueError):
            pass
    return ports


def net_bytes(host) -> tuple[int, int]:
    """(received, sent) bytes of the host's LAN interface (whole-interface counters)."""
    cmd = f"netstat -ibn -I {host['iface']}"
    out = ssh(host, cmd, check=False).stdout if host["ssh"] else \
        subprocess.run(["sh", "-c", cmd], capture_output=True, text=True).stdout
    for line in out.splitlines():
        f = line.split()
        if len(f) >= 10 and f[2].startswith("<Link"):
            return int(f[6]), int(f[9])
    return -1, -1


MEM_GUARD_FREE_PCT = 12  # abort a run when a host's free memory drops below this (no OOM freeze)


def free_mem_pct(host) -> int:
    cmd = "memory_pressure 2>/dev/null | tail -1 | tr -dc 0-9"
    out = ssh(host, cmd, check=False, timeout=20).stdout.strip() if host["ssh"] else \
        subprocess.run(["sh", "-c", cmd], capture_output=True, text=True).stdout.strip()
    try:
        return int(out)
    except ValueError:
        return 100


def remote_leftovers(host) -> str:
    """Our consensus processes or run directories still on a remote host (should be empty)."""
    r = ssh(host, f"pgrep -fl '{REMOTE_ROOT}/bin/' ; ls {REMOTE_ROOT}/runs 2>/dev/null", check=False)
    return r.stdout.strip()


def remote_kill(host):
    ssh(host, f"pkill -TERM -f '{REMOTE_ROOT}/bin/' ; sleep 2 ; "
              f"pkill -KILL -f '{REMOTE_ROOT}/bin/' ; true", check=False)


def sync_dataset_to_remotes(local_csv: str):
    """Ensure local_csv exists with matching byte size under REMOTE_ROOT/data/ on every remote host."""
    size = os.path.getsize(local_csv)
    remote_path = f"{REMOTE_ROOT}/data/{os.path.basename(local_csv)}"
    for h in remote_hosts():
        have = ssh(h, f"stat -f %z {_q(remote_path)} 2>/dev/null || echo 0", check=False).stdout.strip()
        if have != str(size):
            print(f"[cluster] copying dataset {os.path.basename(local_csv)} to {h['ssh']} ({size >> 20} MB)", flush=True)
            ssh(h, f"mkdir -p {REMOTE_ROOT}/data")
            scp(h, [local_csv], f"{REMOTE_ROOT}/data/")


def deploy(bin_dir: str) -> dict:
    local_hashes = {b: sha256(os.path.join(bin_dir, b)) for b in BINARIES}
    host_hashes = {"h0": dict(local_hashes)}
    for h in remote_hosts():
        ssh(h, f"mkdir -p {REMOTE_ROOT}/bin {REMOTE_ROOT}/runs")
        scp(h, [os.path.join(bin_dir, "consensusnode"), os.path.join(bin_dir, "txinjector"), LAUNCHER], f"{REMOTE_ROOT}/bin/")
        r = ssh(h, f"cd {REMOTE_ROOT}/bin && chmod +x consensusnode txinjector cluster_launch.sh && shasum -a 256 consensusnode txinjector")
        rh = {}
        for line in r.stdout.strip().splitlines():
            parts = line.split()
            if len(parts) >= 2:
                rh[parts[1]] = parts[0]
        for b in ("consensusnode", "txinjector"):
            if rh.get(b) != local_hashes[b]:
                raise RuntimeError(f"SHA-256 mismatch on {h['tag']} for {b}: local={local_hashes[b]} remote={rh.get(b)}")
        host_hashes[h["tag"]] = rh
        print(f"[cluster] deployed to {h['ssh']}: {r.stdout.strip()}", flush=True)
    sync_dataset_to_remotes(rx.TX_CSV)
    return {"git_commit": GIT_COMMIT, "remote_root": REMOTE_ROOT, "hosts": host_hashes, "all_matched": True}


def preflight_high_ports(out_dir: str, port: int = 47999) -> dict:
    """Six-way bidirectional TCP connectivity probe across h0/h1/h2 on an unprivileged high port."""
    results = []
    listener_py = (
        "import socket,sys;"
        "s=socket.socket();s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1);"
        f"s.bind(('0.0.0.0',{port}));s.listen(8);print('READY',flush=True);"
        "s.settimeout(12);"
        "\nfor _ in range(2):\n"
        " c,_=s.accept();c.sendall(b'OK');c.close()\n"
        "s.close()"
    )
    probe_py = (
        "import socket,sys,time;"
        "t0=time.time();s=socket.create_connection((sys.argv[1],int(sys.argv[2])),timeout=5);"
        "d=s.recv(8);s.close();assert d==b'OK';"
        "print(f'{(time.time()-t0)*1000:.2f}')"
    )
    for dst in HOSTS:
        # Start ephemeral listener on dst
        if dst["ssh"]:
            srv = subprocess.Popen(
                ["ssh", *SSH_OPTS, dst["ssh"], f"python3 -c {_q(listener_py)}"],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
        else:
            srv = subprocess.Popen(
                [sys.executable, "-c", listener_py],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
        try:
            ready = srv.stdout.readline().strip() if srv.stdout else ""
            if ready != "READY":
                err_txt = srv.stderr.read() if srv.stderr else ""
                raise RuntimeError(f"preflight listener on {dst['tag']}:{port} failed: {ready!r} {err_txt}")
            for src in HOSTS:
                if src["tag"] == dst["tag"]:
                    continue
                if src["ssh"]:
                    r = ssh(src, f"python3 -c {_q(probe_py)} {_q(dst['ip'])} {port}", check=False, timeout=15)
                else:
                    r = subprocess.run([sys.executable, "-c", probe_py, dst["ip"], str(port)],
                                       capture_output=True, text=True, timeout=15)
                ok = r.returncode == 0
                rtt_ms = float(r.stdout.strip()) if ok and r.stdout.strip() else -1.0
                results.append({
                    "src": src["tag"], "dst": dst["tag"], "dst_ip": dst["ip"], "port": port,
                    "ok": ok, "rtt_ms": rtt_ms, "err": "" if ok else (r.stderr or r.stdout).strip(),
                })
        finally:
            try:
                srv.wait(timeout=5)
            except subprocess.TimeoutExpired:
                srv.kill()
                srv.wait()
    report = {"port": port, "all_ok": all(x["ok"] for x in results), "probes": results}
    with open(os.path.join(out_dir, "preflight_ports.json"), "w") as f:
        json.dump(report, f, indent=2)
    print(f"[cluster] 6-way high-port preflight (port {port}): "
          f"{'ALL 6 PASS' if report['all_ok'] else 'FAILED'}", flush=True)
    if not report["all_ok"]:
        failed = [x for x in results if not x["ok"]]
        raise RuntimeError(f"6-way high-port preflight failed: {failed}")
    return report


def build(bin_dir: str):
    os.makedirs(bin_dir, exist_ok=True)
    env = dict(os.environ, CGO_ENABLED="0", GOOS="darwin", GOARCH="arm64")
    for name in BINARIES:
        print(f"[cluster] go build {name} (CGO_ENABLED=0 darwin/arm64)", flush=True)
        # -buildvcs=false -trimpath: the binary depends on the source only (not on the git revision or
        # the checkout path), so unchanged consensus code keeps the same SHA-256 across commits.
        subprocess.run(["go", "build", "-buildvcs=false", "-trimpath", "-o", os.path.join(bin_dir, name), f"./cmd/{name}"],
                       cwd=REPO, env=env, check=True)


def sha256(fp):
    h = hashlib.sha256()
    with open(fp, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


# --------------------------------------------------------------------------------------------
# Placement and ports
# --------------------------------------------------------------------------------------------

def placement(S: int, N: int) -> dict[tuple[int, int], int]:
    """Host index per (shard, node). Host 0 (which also runs the supervisor) gets total - 2*ceil(total/3)
    nodes, the other two hosts ceil(total/3) each. Within shard s, node n goes to host order[(s + n) % 3]
    (rotating the start host per shard, so coordinators - node 0 - are spread over the hosts even when
    N is a multiple of 3), skipping hosts whose quota is full."""
    total = S * N
    big = -(-total // 3)
    quota = [total - 2 * big, big, big]
    order = [1, 2, 0]
    used = [0, 0, 0]
    out = {}
    for s in range(S):
        for n in range(N):
            k = (s + n) % 3
            while used[order[k % 3]] >= quota[order[k % 3]]:
                k += 1
            h = order[k % 3]
            out[(s, n)] = h
            used[h] += 1
    return out


def pick_ports(need: int, slot: int, busy: set[int]) -> list[int]:
    span = PORT_HI - PORT_LO + 1
    for attempt in range(span // need):
        base = PORT_LO + ((slot + attempt) * need) % (span - need)
        ports = list(range(base, base + need))
        if not busy.intersection(ports) and all(rx.port_free(x) for x in ports):
            return ports
    raise RuntimeError("no free port block on all hosts")


def wait_ports(addrs: list[str], timeout=60) -> list[str]:
    deadline = time.time() + timeout
    pending = list(addrs)
    while pending and time.time() < deadline:
        still = []
        for a in pending:
            ip, port = a.rsplit(":", 1)
            try:
                with socket.create_connection((ip, int(port)), timeout=1):
                    pass
            except OSError:
                still.append(a)
        pending = still
        if pending:
            time.sleep(0.3)
    return pending


# --------------------------------------------------------------------------------------------
# One run
# --------------------------------------------------------------------------------------------

class Launcher:
    """A cluster_launch.sh process (local, or remote through ssh) and its stdout lines."""

    def __init__(self, host, argv):
        self.host = host
        cmd = ["caffeinate", "-i", "/bin/sh", *argv]
        if host["ssh"]:
            cmd = ["ssh", *SSH_OPTS, host["ssh"], " ".join(_q(x) for x in cmd)]
        self.p = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                  text=True, start_new_session=True)
        LIVE.append(self.p)
        self.lines = []
        self.started = threading.Event()
        self.done = threading.Event()
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        for line in self.p.stdout:
            line = line.rstrip()
            self.lines.append(line)
            if line == "STARTED":
                self.started.set()
            elif line == "DONE":
                self.done.set()
        self.done.set()
        self.started.set()

    def close(self):
        try:
            self.p.stdin.close()
        except OSError:
            pass

    def finish(self):
        """After the process exited: let the reader drain stdout (EOF), then close the pipe. Closing a
        pipe another thread still reads crashed the interpreter (segfault at the end of run_case)."""
        self.reader.join(timeout=30)
        if not self.reader.is_alive() and self.p.stdout:
            self.p.stdout.close()


def _q(s: str) -> str:
    return "'" + s.replace("'", "'\\''") + "'"


def host_config(p: dict, run_dir: str, host) -> dict:
    """The run's config with host-local paths; local injection and local reports for every scheme."""
    cfg = rx.build_config(p, run_dir)
    cfg["system"].update(LOCAL_MODES)
    if host is not None and host["ssh"]:
        local_csv = p.get("tx_source_file") or rx.TX_CSV
        cfg["supervisor"]["tx_source"]["tx_source_file"] = f"{REMOTE_ROOT}/data/{os.path.basename(local_csv)}"
    return cfg


def run_replay(run_dir: str, bin_dir: str) -> str:
    """Measurement replay (local reports); on success the node report files are summarized and removed."""
    rep_glob = os.path.join(run_dir, "exp", "block_record", "reports", "report_s*_n*.gob")
    files = sorted(glob.glob(rep_glob))
    r = subprocess.run([os.path.join(bin_dir, "measurereplay"), "-config", "config.yaml", "-reports", rep_glob],
                       cwd=run_dir, capture_output=True, text=True)
    with open(os.path.join(run_dir, "replay.log"), "w") as f:
        f.write(r.stdout + r.stderr)
    if r.returncode != 0:
        return "replay_exit=1"
    info = {"report_files": [{"file": os.path.relpath(x, run_dir), "bytes": os.path.getsize(x), "sha256": sha256(x)}
                             for x in files], "replay": r.stdout.strip()}
    with open(os.path.join(run_dir, "replay.json"), "w") as f:
        json.dump(info, f, indent=2)
    for x in files:
        os.remove(x)
    return "replay_exit=0"


def run_case(p: dict, run: int, suite_dir: str, bin_dir: str, slot: int) -> str:
    name = f"{p['name']}_r{run}"
    run_dir = os.path.join(suite_dir, name)
    if os.path.exists(run_dir):
        shutil.rmtree(run_dir)
    os.makedirs(os.path.join(run_dir, "stdout"))
    S, N = p["S"], p["N"]
    place = placement(S, N)

    # Clock offsets and ports free on every host.
    offsets = {"h0": {"offset_ms": 0.0, "rtt_ms": 0.0}}
    busy = listening_ports(HOSTS[0])
    for h in remote_hosts():
        o, rtt = clock_offset_ms(h)
        offsets[h["tag"]] = {"offset_ms": o, "rtt_ms": rtt}
        busy |= listening_ports(h)
    ports = pick_ports(S * N + 1 + len(HOSTS), slot, busy)
    it = iter(ports[1 + len(HOSTS):])
    table = {str(s): {} for s in range(S)}
    for s in range(S):
        for n in range(N):
            table[str(s)][str(n)] = f"{HOSTS[place[(s, n)]]['ip']}:{next(it)}"
    table[str(rx.SUPERVISOR_SHARD)] = {"0": f"{HOSTS[0]['ip']}:{ports[0]}"}
    table[str(INJECTOR_SHARD)] = {str(i): f"{h['ip']}:{ports[1 + i]}" for i, h in enumerate(HOSTS)}

    meta = {"hosts": HOSTS, "placement": {f"{s}:{n}": HOSTS[h]["tag"] for (s, n), h in sorted(place.items())},
            "nodes_per_host": {h["tag"]: sum(1 for v in place.values() if v == i) for i, h in enumerate(HOSTS)},
            "clock": offsets, "gomemlimit": GOMEMLIMIT, "gogc": GOGC, "ports": [ports[0], ports[-1]],
            "mem_guard_free_pct": MEM_GUARD_FREE_PCT, "git_commit": GIT_COMMIT, "binary_sha256": {b: sha256(os.path.join(bin_dir, b)) for b in BINARIES}}
    with open(os.path.join(run_dir, "cluster.json"), "w") as f:
        json.dump(meta, f, indent=2)
    with open(os.path.join(run_dir, "ip_table.json"), "w") as f:
        json.dump(table, f, indent=2)
    with open(os.path.join(run_dir, "config.yaml"), "w") as f:
        f.write(rx.to_yaml(host_config(p, run_dir, None)) + "\n")
    with open(os.path.join(run_dir, "case.json"), "w") as f:
        json.dump(dict(p, run=run), f, indent=2)

    # Per-host run directories and configs.
    host_run = {}
    for i, h in enumerate(HOSTS):
        rd = run_dir if not h["ssh"] else f"{REMOTE_ROOT}/runs/{name}"
        host_run[h["tag"]] = rd
        hd = os.path.join(run_dir, "hosts", h["tag"])
        os.makedirs(hd, exist_ok=True)
        with open(os.path.join(hd, "config.yaml"), "w") as f:
            f.write(rx.to_yaml(host_config(p, rd, h)) + "\n")
        shutil.copy(os.path.join(run_dir, "ip_table.json"), os.path.join(hd, "ip_table.json"))
        if h["ssh"]:
            ssh(h, f"rm -rf {rd} && mkdir -p {rd}/hosts/{h['tag']} {rd}/stdout")
            scp(h, [os.path.join(hd, "config.yaml"), os.path.join(hd, "ip_table.json")], f"{rd}/hosts/{h['tag']}/")
    # Remote copies of host-local files are overwritten by the pull; keep the generated ones aside.
    print(f"[cluster] {p['name']} r{run}: {S}x{N} {p['consensus']} nodes/host={meta['nodes_per_host']} "
          f"clock={ {k: v['offset_ms'] for k, v in offsets.items()} } -> {run_dir}", flush=True)

    net0 = {h["tag"]: net_bytes(h) for h in HOSTS}
    start = time.time()
    launchers, sup = [], None
    timed_out = False
    harness_error = ""
    sup_ling = False
    sup_rss = []
    try:
        for i, h in enumerate(HOSTS):
            specs = [f"inj:{i}"] + [f"{s}:{n}" for (s, n), hh in sorted(place.items()) if hh == i]
            if not specs:
                continue
            bin_h = bin_dir if not h["ssh"] else f"{REMOTE_ROOT}/bin"
            launch = LAUNCHER if not h["ssh"] else f"{REMOTE_ROOT}/bin/cluster_launch.sh"
            launchers.append(Launcher(h, [launch, host_run[h["tag"]], h["tag"], str(p["timeout"] + NODE_EXIT_GRACE),
                                          GOMEMLIMIT, GOGC, bin_h, *specs]))
        for L in launchers:
            if not L.started.wait(60) or L.done.is_set():
                raise RuntimeError(f"launcher on {L.host['tag']} did not start: {L.lines[-5:]}")
        node_addrs = [table[str(s)][str(n)] for s in range(S) for n in range(N)] + list(table[str(INJECTOR_SHARD)].values())
        missing = wait_ports(node_addrs)
        if missing:
            raise RuntimeError(f"ports_not_reachable:{','.join(missing[:5])}")

        env = dict(os.environ, GOMEMLIMIT=GOMEMLIMIT, GOGC=GOGC)
        log = open(os.path.join(run_dir, "stdout", "supervisor.log"), "w")
        sup = subprocess.Popen([os.path.join(bin_dir, "supervisor"), "-config", "config.yaml", "-ip_table", "ip_table.json",
                                f"-shard_id={rx.SUPERVISOR_SHARD}", "-node_id=0"],
                               cwd=run_dir, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        log.close()
        LIVE.append(sup)

        sup_rss, sup_end = [], None
        mem_low = {}
        last_mem = 0.0
        while True:
            t = time.time() - start
            if t - last_mem >= 10:
                last_mem = t
                for h in HOSTS:
                    fp = free_mem_pct(h)
                    mem_low[h["tag"]] = min(mem_low.get(h["tag"], 100), fp)
                    if fp < MEM_GUARD_FREE_PCT:
                        raise RuntimeError(f"MEMORY_GUARD:{h['tag']}_free_{fp}pct_at_{int(t)}s")
            if sup.poll() is None:
                sup_rss.append((int(t), rx.sample_rss([sup.pid]).get(sup.pid, 0)))
            elif sup_end is None:
                sup_end = t
            if sup_end is not None and all(L.done.is_set() for L in launchers):
                break
            if sup_end is not None and t > sup_end + NODE_EXIT_GRACE:
                break
            if t > p["timeout"]:
                timed_out = True
                break
            time.sleep(1.0)
        sup_ling = sup.poll() is None
    except RuntimeError as e:  # a run that cannot start is recorded and cleaned up like any other
        harness_error = str(e).replace(" ", "_")
        print(f"[cluster]   start failed: {e}", flush=True)
    finally:
        for L in launchers:
            L.close()  # stdin EOF: a launcher still running kills its nodes
        if sup is not None:
            rx.kill_all([sup])
        for L in launchers:
            try:
                L.p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                rx.kill_all([L.p])
            L.finish()
        for h in remote_hosts():
            remote_kill(h)
        LIVE.clear()

    run_s = time.time() - start
    meta["min_free_mem_pct"] = locals().get("mem_low", {})
    net1 = {h["tag"]: net_bytes(h) for h in HOSTS}
    meta["net_bytes"] = {t: {"rx": net1[t][0] - net0[t][0], "tx": net1[t][1] - net0[t][1]} for t in net0}
    meta["net_window_s"] = round(run_s, 1)
    with open(os.path.join(run_dir, "cluster.json"), "w") as f:
        json.dump(meta, f, indent=2)

    # Pull remote logs/CSVs (never the state databases), then delete the remote run directory.
    for h in remote_hosts():
        rd = host_run[h["tag"]]
        tar = subprocess.Popen(["ssh", *SSH_OPTS, h["ssh"],
                                f"cd {rd} 2>/dev/null && tar -cf - --exclude boltdb --exclude trie_db stdout exp hosts"],
                               stdout=subprocess.PIPE)
        subprocess.run(["tar", "-xf", "-", "-C", run_dir], stdin=tar.stdout, check=False)
        tar.wait()
        ssh(h, f"rm -rf {rd}", check=False)
    for d in ("boltdb", "trie_db"):
        shutil.rmtree(os.path.join(run_dir, "exp", d), ignore_errors=True)
    leftovers = {h["tag"]: remote_leftovers(h) for h in remote_hosts()}
    replay_note = run_replay(run_dir, bin_dir) if sup is not None and not timed_out and not harness_error \
        else "replay_exit=SKIPPED"

    # exit_codes.txt in the single-host format (summarize_run / run_complete read it).
    lines = [f"TIMEOUT_after_sec={p['timeout']}"] if timed_out else []
    if harness_error:
        lines.append(f"harness_error={harness_error}")
    lines.append("supervisor=LINGERING(killed)" if sup is None or sup_ling else f"supervisor_exit={sup.returncode}")
    seen = set()
    for h in HOSTS:
        fp = os.path.join(run_dir, "hosts", h["tag"], "exit_codes.txt")
        if os.path.exists(fp):
            for x in open(fp).read().split():
                if x.startswith("KILLED") or x.startswith("TIMEOUT"):
                    lines.append(f"{h['tag']}:{x}")
                else:
                    lines.append(x)
                    seen.add(x.split("_exit=")[0])
    for (s, n) in sorted(place):
        if f"node_s{s}_n{n}" not in seen:
            lines.append(f"node_s{s}_n{n}=LINGERING(no exit code)")
    for i in range(len(HOSTS)):
        if f"injector_h{i}" not in seen:
            lines.append(f"injector_h{i}=LINGERING(no exit code)")
    if replay_note:
        lines.append(replay_note)
    for tag, lo in leftovers.items():
        if lo:
            lines.append(f"{tag}:REMOTE_LEFTOVER")
    lines.append(f"elapsed_sec={time.time() - start:.1f}")
    with open(os.path.join(run_dir, "exit_codes.txt"), "w") as f:
        f.write("\n".join(lines) + "\n")
    if any(leftovers.values()):
        with open(os.path.join(run_dir, "remote_leftovers.txt"), "w") as f:
            json.dump(leftovers, f, indent=2)
    merge_rss(run_dir, sup_rss)
    bad = [x for x in lines if not x.endswith("=0") and not x.startswith("elapsed")]
    print(f"[cluster]   done in {time.time() - start:.0f}s; {'all exit 0' if not bad else bad[:4]}; "
          f"remote leftovers: {'none' if not any(leftovers.values()) else leftovers}", flush=True)
    return run_dir


def merge_rss(run_dir: str, sup_rss):
    """rss.csv in the single-host format (per-second sums over hosts) + rss_by_host.csv."""
    per = {}
    for h in HOSTS:
        fp = os.path.join(run_dir, "hosts", h["tag"], "rss.csv")
        if not os.path.exists(fp):
            continue
        for r in rx.read_csv(fp)[1:]:
            if len(r) >= 4 and all(x.lstrip("-").isdigit() for x in r):
                per.setdefault(int(r[0]), {})[h["tag"]] = tuple(map(int, r[1:5])) + ((0,) if len(r) == 4 else ())
    sup = dict(sup_rss)
    with open(os.path.join(run_dir, "rss.csv"), "w", newline="") as f, \
            open(os.path.join(run_dir, "rss_by_host.csv"), "w", newline="") as g:
        w, wg = csv.writer(f), csv.writer(g)
        w.writerow(["t_sec", "nodes_rss_kb_sum", "nodes_rss_kb_max", "supervisor_rss_kb", "total_rss_kb", "alive_nodes"])
        wg.writerow(["t_sec", "host", "rss_kb_sum", "rss_kb_max", "alive", "cpu_pct_sum"])
        for t in sorted(per):
            v = per[t]
            ssum = sum(x[0] for x in v.values())
            smax = max(x[1] for x in v.values())
            alive = sum(x[2] for x in v.values())
            sr = sup.get(t, 0)
            w.writerow([t, ssum, smax, sr, ssum + sr, alive])
            for tag, x in sorted(v.items()):
                wg.writerow([t, tag, *x])


# --------------------------------------------------------------------------------------------
# Metrics: the single-host code, with destination-finality timestamps of remote coordinators
# corrected by the measured clock offset of their host.
# --------------------------------------------------------------------------------------------

_orig_bftdest = rx.bftdest_metrics


def bftdest_metrics_clock(run_dir: str) -> dict:
    cj = os.path.join(run_dir, "cluster.json")
    if not os.path.exists(cj):
        return _orig_bftdest(run_dir)
    meta = json.load(open(cj))
    fixed = os.path.join(run_dir, "exp", "block_record_clockfixed")
    os.makedirs(fixed, exist_ok=True)
    for fp in glob.glob(os.path.join(run_dir, "exp", "block_record", "cross_finality_shard=*.csv")):
        s = os.path.basename(fp).split("=")[1].split(".")[0]
        off_ns = int(meta["clock"][meta["placement"][f"{s}:0"]]["offset_ms"] * 1e6)
        rows = rx.read_csv(fp)
        with open(os.path.join(fixed, os.path.basename(fp)), "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(rows[0])
            for r in rows[1:]:
                if len(r) == 4:
                    w.writerow([r[0], r[1], int(r[2]) - off_ns, int(r[3]) - off_ns])
    # Point the original routine at the corrected copy.
    real_glob = glob.glob

    def g(pattern, *a, **k):
        return real_glob(pattern.replace(os.path.join("exp", "block_record", "cross_finality"),
                                         os.path.join("exp", "block_record_clockfixed", "cross_finality")), *a, **k)
    rx.glob.glob = g
    try:
        out = _orig_bftdest(run_dir)
    finally:
        rx.glob.glob = real_glob
    out["clock_offset_max_abs_ms"] = max(abs(v["offset_ms"]) for v in meta["clock"].values())
    return out


rx.bftdest_metrics = bftdest_metrics_clock


_orig_summarize = rx.summarize_run


def summarize_run_cluster(run_dir: str) -> dict:
    try:
        rec = _orig_summarize(run_dir)
    except Exception as e:  # a failed run (e.g. no results) is reported as such, not dropped
        p = json.load(open(os.path.join(run_dir, "case.json")))
        ex = open(os.path.join(run_dir, "exit_codes.txt")).read().split() if os.path.exists(
            os.path.join(run_dir, "exit_codes.txt")) else []
        rec = {"case": p["name"], "run": p["run"], "consensus": p["consensus"], "S": p["S"], "N": p["N"],
               "tx_number": p["tx_number"], "exit_ok": 0,
               "exit_notes": " ".join(x for x in ex if not x.endswith("=0") and not x.startswith("elapsed")),
               "summary_error": f"{type(e).__name__}: {e}"}
    cj = os.path.join(run_dir, "cluster.json")
    if os.path.exists(cj):
        meta = json.load(open(cj))
        rec["nodes_per_host"] = "/".join(str(meta["nodes_per_host"][h["tag"]]) for h in HOSTS)
        rec["clock_offsets_ms"] = ";".join(f"{k}:{v['offset_ms']}" for k, v in meta["clock"].items())
        rec["rtt_ms"] = ";".join(f"{k}:{v['rtt_ms']}" for k, v in meta["clock"].items() if k != "h0")
        mf = meta.get("min_free_mem_pct") or {}
        rec["min_free_mem_pct_by_host"] = "/".join(str(mf.get(h["tag"], "")) for h in HOSTS)
        nb = meta.get("net_bytes")
        if nb:
            tx = sum(v["tx"] for v in nb.values())
            rec["lan_sent_mb_total"] = round(tx / 2**20, 1)
            rec["lan_sent_mbit_s"] = round(tx * 8 / 1e6 / max(meta["net_window_s"], 1), 1)
            rec["lan_sent_mb_by_host"] = "/".join(str(round(nb[h["tag"]]["tx"] / 2**20)) for h in HOSTS)
    # Application-level bytes sent by our nodes per message type (payload x destinations).
    by_type = {}
    for fp in glob.glob(os.path.join(run_dir, "stdout", "node_s*_n*.log")):
        with open(fp, errors="replace") as f:
            for line in f:
                if "dual-layer network bytes sent" in line:
                    for k, v in rx.parse_slog_kv(line).items():
                        if k.startswith("sent bytes "):
                            by_type[k[11:]] = by_type.get(k[11:], 0) + int(v)
    if by_type:
        tot = sum(by_type.values())
        rec["app_sent_mb_total"] = round(tot / 2**20, 1)
        try:
            rec["app_sent_kb_per_tx"] = round(tot / 1024 / int(rec["tx_number"]), 2)
        except (KeyError, ValueError):
            pass
        for t, v in sorted(by_type.items(), key=lambda x: -x[1]):
            rec[f"app_sent_mb_{t}"] = round(v / 2**20, 1)
    # Committee fault-handling evidence (ours): revoked organizations in finalized snapshots, view
    # changes triggered, catch-ups of lagging members, silent-primary injections.
    revoked, views, catch, silent = set(), 0, 0, 0
    for fp in glob.glob(os.path.join(run_dir, "stdout", "node_s*_n*.log")):
        with open(fp, errors="replace") as f:
            for line in f:
                if "committee epoch snapshot finalized" in line:
                    v = rx.parse_slog_kv(line).get("revoked orgs", "[]").strip("[]")
                    revoked.update(x for x in v.split() if x)
                elif "committee view change triggered" in line:
                    views += 1
                elif "committee member catches up" in line:
                    catch += 1
                elif "fault injection: committee primary stays silent" in line:
                    silent += 1
    if rec.get("consensus", "").startswith("dual_"):
        rec.update(revoked_orgs=";".join(sorted(revoked)), view_change_log_lines=views, catch_ups=catch,
                   silent_primary_log_lines=silent)
    # Per-host peaks: node CPU (sum of %CPU, 100 = one core) and RSS, open file descriptors; node
    # goroutines (first / max / last report) and Go heap (node resource reports, every 3 s).
    rb = os.path.join(run_dir, "rss_by_host.csv")
    if os.path.exists(rb):
        peak = {}
        for r in rx.read_csv(rb)[1:]:
            if len(r) >= 6:
                c, m = peak.get(r[1], (0, 0))
                peak[r[1]] = (max(c, int(r[5])), max(m, int(r[2])))
        rec["cpu_pct_peak_by_host"] = "/".join(str(peak.get(h["tag"], (0, 0))[0]) for h in HOSTS)
        rec["rss_mb_peak_by_host"] = "/".join(str(peak.get(h["tag"], (0, 0))[1] // 1024) for h in HOSTS)
    fdmax = []
    for h in HOSTS:
        fp = os.path.join(run_dir, "hosts", h["tag"], "fds.csv")
        v = [int(r[2]) for r in (rx.read_csv(fp)[1:] if os.path.exists(fp) else []) if len(r) == 3]
        fdmax.append(str(max(v) if v else ""))
    rec["fds_node_max_by_host"] = "/".join(fdmax)
    gor, heap = [], []
    for fp in glob.glob(os.path.join(run_dir, "stdout", "node_s*_n*.log")):
        g = []
        with open(fp, errors="replace") as f:
            for line in f:
                if "node resources reports" in line:
                    kv = rx.parse_slog_kv(line)
                    try:
                        g.append(int(kv.get("go routines", 0)))
                        heap.append(int(kv.get("memo used (MB)", 0)))
                    except ValueError:
                        pass
        if g:
            gor.append((g[0], max(g), g[-1]))
    if gor:
        rec["goroutines_first_max_last"] = f"{max(x[0] for x in gor)}/{max(x[1] for x in gor)}/{max(x[2] for x in gor)}"
        rec["node_heap_mb_max"] = max(heap) if heap else ""
    # Compact block relay (ours): txs rebuilt locally vs fetched.
    cin = cl = cf = 0
    for fp in glob.glob(os.path.join(run_dir, "stdout", "node_s*_n*.log")):
        with open(fp, errors="replace") as f:
            for line in f:
                if "dual-layer compact block relay" in line:
                    kv = rx.parse_slog_kv(line)
                    cin += int(kv.get("txs in compact blocks", 0))
                    cl += int(kv.get("txs rebuilt locally", 0))
                    cf += int(kv.get("txs fetched", 0))
    if cin:
        rec.update(compact_txs_in=cin, compact_local_pct=round(100 * cl / cin, 3), compact_fetched_pct=round(100 * cf / cin, 3))
    lo = os.path.join(run_dir, "remote_leftovers.txt")
    rec["remote_leftovers"] = int(os.path.exists(lo))
    try:
        rec["all_committed"] = int(int(rec.get("committed", -1)) == int(rec["tx_number"]))
    except (TypeError, ValueError):
        rec["all_committed"] = 0
    gate = evaluate_acceptance_gate(rec, run_dir)
    rec["gate_pass"] = int(gate["pass"])
    rec["gate_reasons"] = ";".join(gate["reasons"])
    try:
        with open(os.path.join(run_dir, "gate.json"), "w") as gf:
            json.dump(gate, gf, indent=2)
    except OSError:
        pass
    return rec


def evaluate_acceptance_gate(rec: dict, run_dir: str) -> dict:
    """Strict formal acceptance gate:
      1. exit_ok == 1 (no timeout, no lingering, replay exit 0);
      2. 100% unique finality (committed == tx_number and detail_rows == tx_number);
      3. All replicas per shard match in final StateRoot and height (also LocationRoot for CLPA relay/FTL);
      4. Zero closing backlog / zero partial blocks (dual-layer);
      5. Zero unexpected ERROR lines (fault-injection security cases exempt only when tagged);
      6. Zero remote leftover processes."""
    reasons = []
    if int(rec.get("exit_ok", 0)) != 1:
        reasons.append(f"exit_ok={rec.get('exit_ok')}({rec.get('exit_notes', '')})")
    tx_n = int(rec.get("tx_number", 0) or 0)
    comm = rec.get("committed", "")
    drows = rec.get("detail_rows", "")
    try:
        if int(comm) != tx_n:
            reasons.append(f"committed={comm}!={tx_n}")
    except (TypeError, ValueError):
        reasons.append(f"committed={comm}")
    try:
        if int(drows) != tx_n:
            reasons.append(f"detail_rows={drows}!={tx_n}")
    except (TypeError, ValueError):
        reasons.append(f"detail_rows={drows}")
    if rec.get("consensus") in COMPLEMENTARY_BASELINES:
        if rec.get("shard_locationroot_match") != 1:
            reasons.append(f"locationroot_match={rec.get('shard_locationroot_match')}")
        for field in ("detail_unique_rows", "bftdest_records"):
            if rec.get(field) != tx_n:
                reasons.append(f"{field}={rec.get(field)}!={tx_n}")
    if rec.get("consensus") == SHARDED_DAGBFT:
        for field in ("detail_unique_rows", "bftdest_records"):
            if rec.get(field) != tx_n:
                reasons.append(f"{field}={rec.get(field)}!={tx_n}")
        if rec.get("max_pending_txs_at_close", 0) not in (0, "0"):
            reasons.append(f"pending={rec.get('max_pending_txs_at_close')}")
        if "executed_eq_inner_plus_2cross" in rec and rec.get("executed_eq_inner_plus_2cross") != 1:
            reasons.append(f"executed_eq={rec.get('executed_eq_inner_plus_2cross')}")
        for field in rx.DAGBFT_SUMMARY_FIELDS:
            if field not in rec:
                reasons.append(f"missing_{field}")
    if rec.get("shard_stateroot_match", 0) != 1:
        reasons.append(f"stateroot_match={rec.get('shard_stateroot_match')}")
    if rec.get("all_replica_height_match", 0) != 1:
        reasons.append(f"height_match={rec.get('all_replica_height_match')}")
    if rec.get("consensus", "").startswith("dual_"):
        if rec.get("max_pending_txs_at_close", 0) not in (0, "0"):
            reasons.append(f"pending={rec.get('max_pending_txs_at_close')}")
        if int(rec.get("partial_blocks_at_close", 0) or 0) != 0:
            reasons.append(f"partial={rec.get('partial_blocks_at_close')}")
        if int(rec.get("fwd_backlog_at_close", 0) or 0) != 0:
            reasons.append(f"fwd_backlog={rec.get('fwd_backlog_at_close')}")
    case_name = str(rec.get("case", ""))
    allow_fault_err = any(tok in case_name for tok in ("equivocate", "faulty_", "silent"))
    errs = int(rec.get("stdout_error_lines", 0) or 0)
    if errs > 0 and not allow_fault_err:
        reasons.append(f"stdout_errors={errs}")
    if int(rec.get("remote_leftovers", 0) or 0) != 0:
        reasons.append("remote_leftovers")
    result = {"pass": len(reasons) == 0, "reasons": reasons, "run_dir": run_dir}
    if rec.get("consensus") in COMPLEMENTARY_BASELINES:
        result["migration"] = {k: rec[k] for k in rx.CLPA_SUMMARY_FIELDS[1:] if k in rec}
    if rec.get("consensus") == SHARDED_DAGBFT:
        result["dagbft"] = {k: rec[k] for k in rx.DAGBFT_SUMMARY_FIELDS if k in rec}
    return result


def is_infra_failure(run_dir: str, exc: Exception | None = None) -> bool:
    """True only for cluster/OS/SSH infrastructure failures (NOT consensus/protocol/timeout failures)."""
    if exc is not None:
        return isinstance(exc, (subprocess.SubprocessError, OSError, RuntimeError))
    ex_fp = os.path.join(run_dir, "exit_codes.txt")
    if not os.path.exists(ex_fp):
        return True
    txt = open(ex_fp).read()
    if "REMOTE_LEFTOVER" in txt or "MEM_GUARD" in txt:
        return True
    return False


def rotate_cases_for_seed(cases: list[dict], seed: int, seed_idx: int) -> list[dict]:
    """Rotate contiguous 3-scheme blocks (ours/monoxide/brokerchain) by seed_idx % 3 and stamp
    poisson_seed=seed on dual-layer cases so scheme order bias is balanced across seeds."""
    shift = seed_idx % 3
    out: list[dict] = []
    i = 0
    while i < len(cases):
        if (i + 2 < len(cases)
                and cases[i]["consensus"] == OURS
                and cases[i + 1]["consensus"] == MONOXIDE
                and cases[i + 2]["consensus"] == BROKERCHAIN):
            grp = [cases[i], cases[i + 1], cases[i + 2]]
            grp = grp[shift:] + grp[:shift]
            out.extend(grp)
            i += 3
        elif (i + 1 < len(cases)
              and (cases[i]["consensus"], cases[i + 1]["consensus"]) == COMPLEMENTARY_BASELINES):
            pair = cases[i:i + 2]
            out.extend(pair if seed_idx % 2 == 0 else reversed(pair))
            i += 2
        else:
            out.append(cases[i])
            i += 1
    stamped = []
    for c in out:
        cp = json.loads(json.dumps(c))
        cp["seed"] = seed
        if cp["consensus"].startswith("dual_"):
            cp.setdefault("dag", {})["poisson_seed"] = seed
        stamped.append(cp)
    return stamped


rx.summarize_run = summarize_run_cluster


def on_signal(signum, _frame):
    print(f"\n[cluster] signal {signum}: terminating", flush=True)
    rx.kill_all(LIVE, grace=2.0)
    for h in remote_hosts():
        remote_kill(h)
        ssh(h, f"rm -rf {REMOTE_ROOT}/runs/*", check=False)  # interrupted run: drop its state databases
    sys.exit(128 + signum)


def main():
    global REMOTE_ROOT, REMOTE_CSV
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--suite", required=True, choices=sorted(SUITES))
    ap.add_argument("--runs", type=int)
    ap.add_argument("--out-dir")
    ap.add_argument("--remote-root",
                    help="remote working directory on h1/h2 (override to isolate smoke gates)")
    ap.add_argument("--h0-ip", help="override the LAN address advertised for the supervisor and h0 nodes")
    ap.add_argument("--seeds", default="",
                    help="comma-separated formal seeds (default FORMAL_SEEDS for formal suites)")
    ap.add_argument("--skip-build", action="store_true")
    ap.add_argument("--skip-deploy", action="store_true",
                    help="verify existing remote binary SHA-256 instead of re-copying binaries")
    ap.add_argument("--skip-preflight", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--resume", action="store_true")
    ap.add_argument("--summarize-only", action="store_true")
    a = ap.parse_args()

    baseline_seeds = BASELINE_SEEDS.get(a.suite)
    dagbft_seeds = DAGBFT_SEEDS.get(a.suite)
    suite_default_seeds = baseline_seeds or dagbft_seeds
    if a.h0_ip:
        HOSTS[0]["ip"] = a.h0_ip
    if a.remote_root or suite_default_seeds:
        default_remote = ALL_SOTA_REMOTE_ROOT if dagbft_seeds else f"{REMOTE_ROOT}_clpa_shardcutter"
        REMOTE_ROOT = a.remote_root or default_remote
        REMOTE_CSV = f"{REMOTE_ROOT}/data/{os.path.basename(rx.TX_CSV)}"

    default_out = ALL_SOTA_OUT if dagbft_seeds else (BASELINES_OUT if baseline_seeds else DEFAULT_OUT)
    out_dir = os.path.realpath(a.out_dir or default_out)
    suite_dir = os.path.join(out_dir, a.suite)
    if suite_default_seeds:
        protected = [os.path.realpath(FROZEN_PLAN_A_OUT)]
        if dagbft_seeds:
            protected.append(os.path.realpath(BASELINES_OUT))
        for frozen in protected:
            for path in (out_dir, suite_dir, os.path.join(out_dir, "bin")):
                if os.path.commonpath((os.path.realpath(path), frozen)) == frozen:
                    ap.error(f"suite {a.suite} requires output outside protected directory {frozen}")
    os.makedirs(suite_dir, exist_ok=True)
    if a.summarize_only:
        rx.write_summary(suite_dir)
        return
    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    bin_dir = os.path.join(out_dir, "bin")
    if not a.skip_build:
        build(bin_dir)
    if a.skip_deploy:
        local_hashes = {b: sha256(os.path.join(bin_dir, b)) for b in BINARIES}
        for h in remote_hosts():
            r = ssh(h, f"cd {REMOTE_ROOT}/bin && shasum -a 256 consensusnode txinjector")
            rh = {parts[1]: parts[0] for line in r.stdout.strip().splitlines() if len((parts := line.split())) >= 2}
            for b in ("consensusnode", "txinjector"):
                if rh.get(b) != local_hashes[b]:
                    raise RuntimeError(f"Remote SHA-256 mismatch on {h['tag']} for {b}: local={local_hashes[b]} remote={rh.get(b)}")
    else:
        sha_manifest = deploy(bin_dir)
        with open(os.path.join(out_dir, "binary_sha256.json"), "w") as f:
            json.dump(sha_manifest, f, indent=2)
        with open(os.path.join(out_dir, "bin", "SHA256.txt"), "w") as f:
            for b in BINARIES:
                f.write(f"{sha256(os.path.join(bin_dir, b))}  {b}\n")
            f.write(f"git {subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=REPO, capture_output=True, text=True).stdout.strip()}\n")
    for h in remote_hosts():
        remote_kill(h)
    if not a.skip_preflight:
        preflight_high_ports(out_dir)

    base_cases = SUITES[a.suite]()
    if a.only:
        want = a.only.split(",")
        base_cases = [c for c in base_cases if any(c["name"] == w or c["name"].startswith(w + "_") for w in want)]

    if a.seeds:
        seeds = [int(x.strip()) for x in a.seeds.split(",") if x.strip()]
    elif suite_default_seeds:
        seeds = suite_default_seeds
    elif a.suite in FORMAL_SUITE_NAMES:
        seeds = FORMAL_SEEDS
    else:
        seeds = []

    slot = int(time.time()) % 50
    runs = a.runs if a.runs is not None else (len(seeds) if suite_default_seeds else 1)
    for run in range(1, runs + 1):
        if seeds:
            seed = seeds[(run - 1) % len(seeds)]
            run_cases = rotate_cases_for_seed(base_cases, seed, run - 1)
        else:
            run_cases = base_cases

        for c in run_cases:
            run_dir = os.path.join(suite_dir, f"{c['name']}_r{run}")
            if a.resume and os.path.exists(run_dir):
                if rx.run_complete(run_dir):
                    print(f"[cluster] resume: skip {c['name']} r{run} (complete)", flush=True)
                else:
                    print(f"[cluster] resume: preserving failed run {run_dir} untouched (no overwrite)", flush=True)
                continue

            # Materialize and sync uniform same-cross-rate workload CSV if required by this case.
            if c.get("workload_kind") == "uniform_same_cross_rate":
                wseed = int(c.get("seed", FORMAL_SEEDS[0]))
                csv_path, _meta = rx.ensure_uniform_workload(c["S"], c["tx_number"], out_dir, seed=wseed)
                c["tx_source_file"] = csv_path
                sync_dataset_to_remotes(csv_path)

            # Circuit-breaker: infrastructure failure retried at most once; recurrence aborts immediately.
            # Protocol/consensus failures are preserved intact in their original directory without retry.
            attempts = 0
            while True:
                attempts += 1
                try:
                    run_case(c, run, suite_dir, bin_dir, slot)
                    slot += 1
                    infra_bad = is_infra_failure(run_dir)
                except Exception as exc:
                    print(f"[cluster] INFRA EXCEPTION on {c['name']} r{run} (attempt {attempts}): {exc}", flush=True)
                    infra_bad = is_infra_failure(run_dir, exc)
                    if not infra_bad:
                        raise
                if not infra_bad:
                    break
                if attempts >= 2:
                    raise RuntimeError(f"Circuit breaker tripped: infrastructure failure recurred on {c['name']} r{run}")
                quarantine = f"{run_dir}.infra_fail_attempt{attempts}"
                if os.path.exists(run_dir):
                    if os.path.exists(quarantine):
                        shutil.rmtree(quarantine)
                    os.rename(run_dir, quarantine)
                print(f"[cluster] retrying once after infrastructure failure (archived to {quarantine})", flush=True)
                for h in remote_hosts():
                    remote_kill(h)
                time.sleep(5)

            write_summary_subprocess(a.suite, out_dir)  # incremental: summary.csv / summary_agg.csv after every run
            time.sleep(3)
    write_summary_subprocess(a.suite, out_dir)


def write_summary_subprocess(suite: str, out_dir: str):
    """Summaries in a fresh interpreter: the long-running harness process segfaulted (exit 139) while
    summarizing after a run, the same summary in a new process does not."""
    r = subprocess.run([sys.executable, os.path.abspath(__file__), "--suite", suite, "--out-dir", out_dir,
                        "--summarize-only"], capture_output=True, text=True)
    print((r.stdout + r.stderr).strip(), flush=True)
    if r.returncode != 0:
        print(f"[cluster] summary process exited with {r.returncode}", flush=True)


if __name__ == "__main__":
    import faulthandler

    faulthandler.enable()
    main()
