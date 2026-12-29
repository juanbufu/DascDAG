#!/usr/bin/env python3
"""Append the three end-to-end completion columns to the archived 429-run table.

  unique_e2e_committed        distinct injected transactions that reached their terminal commit
  unique_e2e_completion_rate  unique_e2e_committed / tx_number
  unmatched_relay1_debits     source-shard debits without a destination credit

For the three equivocation runs the values come from the per-transaction reconciliation in
data/audits/equivocation_reconciliation.csv. Every other run committed all injected transactions
(all_committed = 1), so the values are tx_number, 1 and 0. Original columns are copied unchanged.

Usage: python3 scripts/derive_columns.py            check data/merged_429_runs.csv (default)
       python3 scripts/derive_columns.py --source ORIGINAL.csv   rebuild it from the archived table
"""

import argparse
import csv
import io
import sys
from pathlib import Path

DATA = Path(__file__).resolve().parent.parent / "data"
MERGED = DATA / "merged_429_runs.csv"
NEW = ("unique_e2e_committed", "unique_e2e_completion_rate", "unmatched_relay1_debits")


def derive(rows):
    with (DATA / "audits" / "equivocation_reconciliation.csv").open(newline="", encoding="utf-8") as f:
        audited = {r["run"]: r for r in csv.DictReader(f)}
    for r in rows:
        audit = audited.pop(f"{r['source_suite']}/{r['source_case']}_r{r['seed']}", None)
        if audit:
            r.update({c: audit[c] for c in NEW})
        elif r["all_committed"] == "1" and r["committed"] == r["tx_number"]:
            r.update(zip(NEW, (r["tx_number"], "1", "0")))
        else:
            raise SystemExit(f"incomplete run without reconciliation: {r['source_case']} seed {r['seed']}")
    if audited:
        raise SystemExit(f"reconciled runs missing from the table: {sorted(audited)}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", type=Path)
    a = ap.parse_args()
    with (a.source or MERGED).open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        fields = [c for c in reader.fieldnames if c not in NEW]
        rows = [{c: r[c] for c in fields} for r in reader]
    derive(rows)
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=[*fields, *NEW], lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    if a.source:
        MERGED.write_text(buf.getvalue(), encoding="utf-8")
        print(f"wrote {MERGED.name}: {len(rows)} rows, {len(fields)} original + {len(NEW)} derived columns")
    elif buf.getvalue() != MERGED.read_text(encoding="utf-8"):
        sys.exit("derived columns do not match the committed table")
    else:
        print(f"OK: derived columns of {len(rows)} runs match")


if __name__ == "__main__":
    main()
