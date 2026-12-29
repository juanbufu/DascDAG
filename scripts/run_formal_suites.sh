#!/usr/bin/env bash
# The 429 formal runs on the three-host cluster described by configs/hosts.json.
# Budget roughly 24 hours. Interrupted sessions continue where they stopped (--resume).
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f configs/hosts.json ] || { echo "copy configs/hosts.example.json to configs/hosts.json and edit it" >&2; exit 1; }

OUT="${DASCDAG_RESULTS_DIR:-$(cd .. && pwd)/dascdag_results}/formal"
SEEDS_5="20261221,20261222,20261223,20261224,20261225"
SEEDS_3="20261221,20261222,20261223"

suite() { # name runs seeds
  python3 experiments/run_cluster.py --suite "$1" --runs "$2" --seeds "$3" --out-dir "$OUT" --resume
}

# DascDAG, Monoxide, BrokerChain, ablations and faults: 267 runs
suite 01_main_A_hi          5 "$SEEDS_5"
suite 01_main_A_lo          3 "$SEEDS_3"
suite 01_scaling_S2_A       5 "$SEEDS_5"
suite 01_main_4x8_A         5 "$SEEDS_5"
suite 02_depth_epoch_A      3 "$SEEDS_3"
suite 03_routing_d6_A       3 "$SEEDS_3"
suite 03_opt_ablation_planA 3 "$SEEDS_3"
suite 04_security_A         3 "$SEEDS_3"
suite 01_main_B             3 "$SEEDS_3"

# Sharded-DAG-BFT: 64 runs
suite 01_dagbft_A_hi         5 "$SEEDS_5"
suite 01_dagbft_scaling_S2_A 5 "$SEEDS_5"
suite 01_dagbft_A_lo         3 "$SEEDS_3"
suite 01_dagbft_B_hi         3 "$SEEDS_3"

# CLPA-Relay and ShardCutter-FTL: 98 runs
suite 01_baselines_A_hi 5 "$SEEDS_5"
suite 01_baselines_A_lo 3 "$SEEDS_3"
suite 01_baselines_B_hi 3 "$SEEDS_3"
