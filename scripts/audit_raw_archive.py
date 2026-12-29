#!/usr/bin/env python3
"""Regenerate data/audits/*.csv from the raw run directories of batch A (commit 0cec485).

The raw archive (about 40 GB of logs and block records) is not part of this repository, so this
script documents how the audit tables were derived; it is not needed for the quick verification.

Usage: python3 scripts/audit_raw_archive.py --archive /path/to/p6_formal_planA_0cec485
"""

import argparse
import csv
import json
import re
import statistics
from datetime import datetime
from pathlib import Path

AUDITS = Path(__file__).resolve().parent.parent / "data" / "audits"
ADDED = re.compile(r'msg="block is added".*?"block height"=(\d+)')


def read_csv(path):
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {path.name}: {len(rows)} rows")


def pbft_tail(archive):
    """Final heights of every replica (stdout) against the leader's block record, shard by shard."""
    flagged = json.loads((archive / "planA_true_integrity_audit.json").read_text())
    per_shard, per_run = [], []
    for item in flagged["pbft_shutdown_empty_tail_false_positives"]:
        run = item["run"]
        S, N = map(int, re.search(r"/S(\d+)N(\d+)_", run).groups())
        shards = []
        for s in range(S):
            finals, errors = [], 0
            for n in range(N):
                log = (archive / run / "stdout" / f"node_s{s}_n{n}.log").read_text(errors="replace")
                finals.append(int(ADDED.findall(log)[-1]))
                errors += log.count("level=ERROR")
            blocks = read_csv(archive / run / "exp" / "block_record" / f"shard={s}_node=0" / "block_record.csv")
            busy = [b for b in blocks if int(b["TxBodyLen"] or 0) or int(b["MigrationAccountLen"] or 0)]
            last = busy[-1]
            height = int(last["Number"])
            tail_roots = {b["StateRoot"] for b in blocks if int(b["Number"]) >= height}
            shards.append({
                "run": run,
                "scheme": {"static_relay": "Monoxide", "clpa_broker": "BrokerChain"}[item["consensus"]],
                "shard": s,
                "replicas": N,
                "last_nonempty_height": height,
                "min_replica_final_height": min(finals),
                "max_replica_final_height": max(finals),
                "trailing_empty_diff": max(finals) - min(finals),
                "leader_root_last_nonempty": last["StateRoot"],
                "leader_root_final": blocks[-1]["StateRoot"],
                "leader_root_constant_over_empty_tail": int(len(tail_roots) == 1),
                "min_empty_blocks_after_last_nonempty": min(finals) - height,
                "replica_error_log_lines": errors,
            })
        per_shard += shards
        per_run.append({
            "run": run,
            "scheme": shards[0]["scheme"],
            "S": S,
            "N": N,
            "max_trailing_empty_diff": max(x["trailing_empty_diff"] for x in shards),
            "all_replicas_past_last_nonempty": int(all(x["min_empty_blocks_after_last_nonempty"] >= 1 for x in shards)),
            "leader_roots_constant_over_empty_tail": int(all(x["leader_root_constant_over_empty_tail"] for x in shards)),
            "replica_error_log_lines": sum(x["replica_error_log_lines"] for x in shards),
        })
    write_csv(AUDITS / "pbft_empty_tail_by_shard.csv", per_shard)
    write_csv(AUDITS / "pbft_empty_tail_by_run.csv", per_run)


def seconds(a, b):
    return (datetime.fromisoformat(b) - datetime.fromisoformat(a)).total_seconds()


def equivocation(archive):
    """Join per-transaction completion records with destination-inclusion records by original hash."""
    out = []
    for r in (1, 2, 3):
        run = f"04_security_A/S4N4_lo_A_equivocate1_r{r}"
        exp = archive / run / "exp"
        injected = json.loads((archive / run / "case.json").read_text())["tx_number"]
        detail = read_csv(exp / "results" / "relay_stats_detail_tx_info.csv")
        brief = read_csv(exp / "results" / "relay_stats_brief_info.csv")
        relay1 = sum(int(b["Relay1 tx # in this epoch"]) for b in brief)
        included = {}
        for path in sorted((exp / "block_record_clockfixed").glob("cross_finality_shard=*.csv")):
            for x in read_csv(path):
                included[x["hash"]] = (int(x["included_ns"]) - int(x["create_ns"])) / 1e9
        tcl = {x["OriginalHash"]: seconds(x["Tx create time"], x["Tx finally commit time"]) for x in detail}
        cross = {x["OriginalHash"] for x in detail if x["Is cross-shard tx or not"] == "true"}
        inner = set(tcl) - cross
        assert len(tcl) == len(detail), "duplicate completion record"
        assert cross == set(included), "relay-2 commits and destination inclusions differ"
        out.append({
            "run": run,
            "injected": injected,
            "intra_shard_completed": len(inner),
            "relay1_debits": relay1,
            "relay2_credits": len(cross),
            "unique_e2e_committed": len(tcl),
            "unique_e2e_completion_rate": len(tcl) / injected,
            "unmatched_relay1_debits": relay1 - len(cross),
            "legacy_half_credit_committed": len(inner) + (relay1 + len(cross)) / 2,
            "confirm_bftdest_mean_s": round(statistics.mean([tcl[h] for h in inner] + list(included.values())), 4),
            "cross_shard_dest_inclusion_mean_s": round(statistics.mean(included.values()), 4),
            "tcl_1s_mean_s": round(statistics.mean(tcl.values()), 4),
        })
    write_csv(AUDITS / "equivocation_reconciliation.csv", out)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--archive", type=Path, required=True)
    archive = ap.parse_args().archive
    pbft_tail(archive)
    equivocation(archive)
