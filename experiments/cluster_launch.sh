#!/bin/sh
# Per-host node launcher for experiments/run_cluster.py (POSIX sh + ps/awk only; no sudo, no installs).
#
# usage: cluster_launch.sh RUN_DIR HOST_TAG TIMEOUT_S GOMEMLIMIT GOGC BIN_DIR s:n [s:n ...]
#
# Starts the listed consensus nodes of one host, prints STARTED, samples their RSS once per second into
# hosts/<tag>/rss.csv and exits after every node has exited, writing hosts/<tag>/exit_codes.txt.
# Every node is killed (TERM, then KILL) when
#   * stdin reaches EOF (the harness or its ssh connection went away),
#   * the launcher receives TERM/INT/HUP, or
#   * TIMEOUT_S elapses.
# The caller wraps this script in `caffeinate -i` so the host does not sleep during a run.

RUN=$1; TAG=$2; TMO=$3; GML=$4; GGC=$5; BIN=$6
shift 6
HD="$RUN/hosts/$TAG"
mkdir -p "$HD" "$RUN/stdout" || exit 2
cd "$RUN" || exit 2

PIDS=""
LABELS=""
log() { echo "$(date '+%Y-%m-%dT%H:%M:%S') $*" >> "$HD/launch.log"; }

cleanup() {
	for p in $PIDS; do kill -TERM "$p" 2>/dev/null; done
	i=0
	while [ $i -lt 20 ]; do
		alive=0
		for p in $PIDS; do kill -0 "$p" 2>/dev/null && alive=1; done
		[ $alive = 0 ] && break
		sleep 0.5
		i=$((i + 1))
	done
	for p in $PIDS; do kill -KILL "$p" 2>/dev/null; done
}

trap 'log "signal: killing nodes"; echo "KILLED_BY_SIGNAL" >> "$HD/exit_codes.txt"; cleanup; exit 143' TERM INT HUP

for spec in "$@"; do
	s=${spec%:*}
	n=${spec#*:}
	if [ "$s" = "inj" ]; then
		# local tx injector of this host (system.inject_mode: local)
		GOMEMLIMIT=$GML GOGC=$GGC "$BIN/txinjector" -config "$HD/config.yaml" -ip_table "$HD/ip_table.json" \
			-shard_id=2147483646 -node_id="$n" > "stdout/injector_h${n}.log" 2>&1 < /dev/null &
		PIDS="$PIDS $!"
		LABELS="$LABELS injector_h${n}"
		echo "injector_h${n} $!" >> "$HD/pids.txt"
		continue
	fi
	GOMEMLIMIT=$GML GOGC=$GGC "$BIN/consensusnode" -config "$HD/config.yaml" -ip_table "$HD/ip_table.json" \
		-shard_id="$s" -node_id="$n" > "stdout/node_s${s}_n${n}.log" 2>&1 < /dev/null &
	PIDS="$PIDS $!"
	LABELS="$LABELS node_s${s}_n${n}"
	echo "node_s${s}_n${n} $!" >> "$HD/pids.txt"
done
log "started:$LABELS"

# stdin EOF => the harness is gone: terminate this launcher (and through the trap, every node).
exec 3<&0
( cat <&3 > /dev/null; kill -TERM $$ 2>/dev/null ) &
WD=$!
exec 3<&-

echo STARTED

start=$(date +%s)
echo "t_sec,rss_kb_sum,rss_kb_max,alive,cpu_pct_sum" > "$HD/rss.csv"
echo "t_sec,fds_sum,fds_max" > "$HD/fds.csv"
list=$(echo $PIDS | tr ' ' ',')
while :; do
	t=$(( $(date +%s) - start ))
	line=$(ps -o rss=,%cpu= -p "$list" 2>/dev/null | awk '{s+=$1; if ($1>m) m=$1; c++; u+=$2} END {printf "%d,%d,%d,%.0f", s, m, c, u}')
	echo "$t,$line" >> "$HD/rss.csv"
	alive=$(echo "$line" | cut -d, -f3)
	if [ $((t % 15)) = 5 ]; then
		f=$(for p in $PIDS; do lsof -p "$p" 2>/dev/null | wc -l; done | awk '{s+=$1; if ($1>m) m=$1} END {printf "%d,%d", s, m}')
		echo "$t,$f" >> "$HD/fds.csv"
	fi
	[ "$alive" = 0 ] && break
	if [ "$t" -gt "$TMO" ]; then
		log "timeout after ${TMO}s: killing nodes"
		echo "TIMEOUT_after_sec=$TMO" >> "$HD/exit_codes.txt"
		cleanup
		break
	fi
	sleep 1
done

set -- $LABELS
for p in $PIDS; do
	wait "$p"
	echo "${1}_exit=$?" >> "$HD/exit_codes.txt"
	shift
done
kill "$WD" 2>/dev/null
log "done"
echo DONE
