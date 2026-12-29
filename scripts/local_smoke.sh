#!/usr/bin/env bash
# Functional check on one machine: 4 shards x 4 replicas of DascDAG plus the supervisor on localhost.
# Needs Go only (synthetic transfers, no dataset). Results go to exp/results/. Takes about a minute.
set -euo pipefail
cd "$(dirname "$0")/.."

rm -rf exp && mkdir -p exp/bin exp/stdout
go build -o exp/bin/ ./cmd/consensusnode ./cmd/supervisor
trap 'kill $(jobs -p) 2>/dev/null || true' EXIT

args=(-config configs/local_smoke.yaml -ip_table ip_table.json)
for s in 0 1 2 3; do
  for n in 0 1 2 3; do
    exp/bin/consensusnode "${args[@]}" -shard_id="$s" -node_id="$n" > "exp/stdout/node_s${s}_n${n}.log" 2>&1 &
  done
done
exp/bin/supervisor "${args[@]}" -shard_id=2147483647 -node_id=0 > exp/stdout/supervisor.log 2>&1 &
wait
column -s, -t < exp/results/dag_stats_summary.csv | cut -c1-120
