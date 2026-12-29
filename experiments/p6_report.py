#!/usr/bin/env python3
"""Build the formal multi-run three-host report from <out>/<suite>/summary.csv files
(Python 3 standard library only).

Writes RESULTS.md, MANIFEST.json and SHA256SUMS.txt into the output directory.
Every number comes from per-run summary.csv files; aggregates report mean ± sample_std (n-1),
median, tx P95/P99, full-replica root/height verification, and paired scheme differences.
"""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import math
import os
import statistics
import sys

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
    os.environ.get("DASCDAG_RESULTS_DIR", os.path.join(os.path.dirname(REPO), "dascdag_results")), "p6_3host_lan")
KNOWN_SUITES = [
    "00_formal_smoke_gate",
    "00_smoke",
    "01_main_A_hi",
    "01_main_A_lo",
    "01_main_A",
    "01_scaling_S2_A",
    "01_main_4x8_A",
    "01_main_and_scaling",
    "01_scaling_S2",
    "01_main_4x8",
    "02_depth_epoch_A",
    "02_depth_and_epoch",
    "03_routing_d6_A",
    "03_ablation_d6",
    "03_opt_ablation_planA",
    "03_opt_ablation_AB",
    "04_security_A",
    "04_security_robustness",
    "01_main_B",
    "01_uniform_B",
    "05_fairness_B",
    "06_sustained_AB",
]

SCHEME = {"dual_ghostdag_relay": "Ours", "static_relay": "Monoxide", "clpa_broker": "BrokerChain"}


def discover_suites(out_dir: str) -> list[str]:
    found = []
    for s in KNOWN_SUITES:
        if os.path.exists(os.path.join(out_dir, s, "summary.csv")):
            found.append(s)
    if os.path.isdir(out_dir):
        for name in sorted(os.listdir(out_dir)):
            if name not in found and os.path.exists(os.path.join(out_dir, name, "summary.csv")):
                found.append(name)
    return found


def load(suite: str) -> list[dict]:
    fp = os.path.join(OUT, suite, "summary.csv")
    if not os.path.exists(fp):
        return []
    return list(csv.DictReader(open(fp)))


def num(x):
    try:
        v = float(x)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError):
        return None


def vals_of(rows: list[dict], key: str) -> list[float]:
    out = []
    for r in rows:
        v = num(r.get(key))
        if v is not None:
            out.append(v)
    return out


def agg(rows: list[dict], key: str):
    v = vals_of(rows, key)
    if not v:
        return None, None, None, 0
    return (
        statistics.mean(v),
        (statistics.stdev(v) if len(v) > 1 else 0.0),
        statistics.median(v),
        len(v),
    )


def fmt_msd(rows: list[dict], key: str, scale: float = 1.0, nd: int = 0) -> str:
    m, s, _med, n = agg(rows, key)
    if m is None:
        return "–"
    if n == 1:
        return f"{m * scale:.{nd}f}"
    return f"{m * scale:.{nd}f} ± {s * scale:.{nd}f}"


def fmt_med(rows: list[dict], key: str, scale: float = 1.0, nd: int = 0) -> str:
    _m, _s, med, _n = agg(rows, key)
    if med is None:
        return "–"
    return f"{med * scale:.{nd}f}"


def fmt_val(v, scale: float = 1.0, nd: int = 0) -> str:
    x = num(v)
    return "–" if x is None else f"{x * scale:.{nd}f}"


def by_case(rows: list[dict]) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    for r in rows:
        out.setdefault(r["case"], []).append(r)
    return out


def checks(rows: list[dict]) -> dict:
    """Integrity over all runs of a suite, covering all three schemes' full-replica roots & heights."""
    n = len(rows)
    ok = sum(1 for r in rows if r.get("exit_ok") == "1")
    com = sum(1 for r in rows if r.get("all_committed") == "1")
    errs = sum(int(num(r.get("stdout_error_lines")) or 0) for r in rows)
    roots = sum(1 for r in rows if r.get("shard_stateroot_match") == "1")
    heights = sum(1 for r in rows if r.get("all_replica_height_match") == "1")
    gates = sum(1 for r in rows if r.get("gate_pass") == "1")
    ours = [r for r in rows if r.get("consensus", "").startswith("dual_")]
    exe = sum(1 for r in ours if r.get("executed_eq_inner_plus_2cross") == "1")
    miss = sum(int(num(r.get("bftdest_missing")) or 0) for r in ours)
    left = sum(1 for r in rows if r.get("remote_leftovers") not in ("0", "", None))
    return dict(
        runs=n, exit_ok=ok, all_committed=com, error_lines=errs,
        stateroot_match=roots, height_match=heights, gate_pass=gates,
        ours_runs=len(ours), executed_eq=exe, bftdest_missing=miss, remote_leftover_runs=left,
    )


def find_case(cases: dict[str, list[dict]], candidates: list[str]) -> list[dict]:
    for c in candidates:
        if c in cases:
            return cases[c]
    return []


def unified_lat_key(row: dict, kind: str = "mean") -> str:
    """Same-event finality latency key across all three schemes:
      - Ours: committee-BFT destination finality (confirm_bftdest_*) when present, else tcl_1s_*
      - Monoxide / BrokerChain: destination commit latency (tcl_1s_*)"""
    is_ours = row.get("consensus", "").startswith("dual_")
    if kind == "mean":
        return "confirm_bftdest_ms" if (is_ours and num(row.get("confirm_bftdest_ms")) is not None) else "tcl_1s_mean_ms"
    if kind == "p50":
        return "confirm_bftdest_p50_ms" if (is_ours and num(row.get("confirm_bftdest_p50_ms")) is not None) else "tcl_1s_p50_ms"
    if kind == "p95":
        return "confirm_bftdest_p95_ms" if (is_ours and num(row.get("confirm_bftdest_p95_ms")) is not None) else "tcl_1s_p95_ms"
    if kind == "p99":
        return "confirm_bftdest_p99_ms" if (is_ours and num(row.get("confirm_bftdest_p99_ms")) is not None) else "tcl_1s_p99_ms"
    return "tcl_1s_mean_ms"


def main_table(rows: list[dict], load_tag: str, env_tag: str = "", configs=None) -> list[str]:
    cases = by_case(rows)
    if configs is None:
        configs = ((2, 4), (4, 4), (6, 4), (8, 4), (4, 8), (2, 8), (2, 12), (2, 16))
    lines = []
    for S, N in configs:
        for scheme_tag in ("ours", "monoxide", "brokerchain"):
            if scheme_tag == "ours":
                cands = [f"S{S}N{N}_{load_tag}_{env_tag}_ours_full", f"S{S}N{N}_{load_tag}_ours_full",
                         f"S{S}N{N}_{load_tag}_{env_tag}_ours_d5", f"S{S}N{N}_{load_tag}_ours_d5"]
            else:
                cands = [f"S{S}N{N}_{load_tag}_{env_tag}_{scheme_tag}", f"S{S}N{N}_{load_tag}_{scheme_tag}"]
            rs = find_case(cases, cands)
            if not rs:
                continue
            r0 = rs[0]
            o = r0["consensus"].startswith("dual_")
            lk_mean = unified_lat_key(r0, "mean")
            lk_p50 = unified_lat_key(r0, "p50")
            lk_p95 = unified_lat_key(r0, "p95")
            lk_p99 = unified_lat_key(r0, "p99")
            roots_ok = sum(1 for r in rs if r.get("shard_stateroot_match") == "1")
            if load_tag == "hi":
                lines.append(
                    f"| {S}x{N} | {SCHEME.get(r0['consensus'], r0['consensus'])} | {len(rs)} | "
                    f"{fmt_msd(rs, 'steady_tps')} | {fmt_med(rs, 'steady_tps')} | "
                    f"{fmt_msd(rs, 'tps_active_1s')} | {fmt_msd(rs, 'ctx_ratio', 100, 1)} | "
                    f"{fmt_msd(rs, lk_mean, 1e-3, 2)} | {fmt_msd(rs, lk_p95, 1e-3, 2)} | "
                    f"{fmt_msd(rs, lk_p99, 1e-3, 2)} | {fmt_msd(rs, 'lan_sent_mbit_s', 1, 1)} | "
                    f"{roots_ok}/{len(rs)} |"
                )
            else:
                lines.append(
                    f"| {S}x{N} | {SCHEME.get(r0['consensus'], r0['consensus'])} | {len(rs)} | "
                    f"{fmt_msd(rs, lk_mean, 1e-3, 2)} | {fmt_med(rs, lk_mean, 1e-3, 2)} | "
                    f"{fmt_msd(rs, lk_p50, 1e-3, 2)} | {fmt_msd(rs, lk_p95, 1e-3, 2)} | "
                    f"{fmt_msd(rs, lk_p99, 1e-3, 2)} | "
                    f"{fmt_msd(rs, 'confirm_bft_ms', 1e-3, 2) if o else '–'} | "
                    f"{fmt_msd(rs, 'cross_bftdest_ms', 1e-3, 2) if o else '–'} | "
                    f"{roots_ok}/{len(rs)} |"
                )
    return lines


def scaling_table(rows: list[dict], env_tag: str = "") -> list[str]:
    """Steady-TPS scaling across 2x4, 4x4, 6x4, 8x4 (relative to 2x4 and 8x4/4x4 ratio)."""
    cases = by_case(rows)
    lines = []
    for scheme_tag, label in (("ours", "Ours"), ("monoxide", "Monoxide"), ("brokerchain", "BrokerChain")):
        def get_rs(S):
            if scheme_tag == "ours":
                return find_case(cases, [f"S{S}N4_hi_{env_tag}_ours_full", f"S{S}N4_hi_ours_full",
                                         f"S{S}N4_hi_{env_tag}_ours_d5", f"S{S}N4_hi_ours_d5"])
            return find_case(cases, [f"S{S}N4_hi_{env_tag}_{scheme_tag}", f"S{S}N4_hi_{scheme_tag}"])
        vals = {S: agg(get_rs(S), "steady_tps")[0] for S in (2, 4, 6, 8)}
        base = vals[2]
        if not any(vals.values()):
            continue
        cells = []
        for S in (2, 4, 6, 8):
            if vals[S] and base:
                cells.append(f"{vals[S]:.0f} ({vals[S] / base:.2f}x)")
            elif vals[S]:
                cells.append(f"{vals[S]:.0f}")
            else:
                cells.append("–")
        r84 = f"{vals[8] / vals[4]:.2f}x" if (vals[8] and vals[4]) else "–"
        lines.append(f"| {label} | " + " | ".join(cells) + f" | {r84} |")
    return lines


def paired_diff_table(rows: list[dict], load_tag: str = "hi", env_tag: str = "", configs=None) -> list[str]:
    """Paired differences (Ours - Monoxide, Ours - BrokerChain) matched by run index."""
    cases = by_case(rows)
    if configs is None:
        configs = ((2, 4), (4, 4), (6, 4), (8, 4), (4, 8), (2, 8), (2, 12), (2, 16))
    lines = []
    for S, N in configs:
        ours_rs = find_case(cases, [f"S{S}N{N}_{load_tag}_{env_tag}_ours_full", f"S{S}N{N}_{load_tag}_ours_full",
                                    f"S{S}N{N}_{load_tag}_{env_tag}_ours_d5", f"S{S}N{N}_{load_tag}_ours_d5"])
        if not ours_rs:
            continue
        ours_by_run = {r.get("run", "1"): r for r in ours_rs}
        for base_tag, base_label in (("monoxide", "Monoxide"), ("brokerchain", "BrokerChain")):
            base_rs = find_case(cases, [f"S{S}N{N}_{load_tag}_{env_tag}_{base_tag}", f"S{S}N{N}_{load_tag}_{base_tag}"])
            if not base_rs:
                continue
            base_by_run = {r.get("run", "1"): r for r in base_rs}
            common = sorted(set(ours_by_run) & set(base_by_run))
            if not common:
                continue
            dtps, dact, dlat = [], [], []
            for run_id in common:
                ro, rb = ours_by_run[run_id], base_by_run[run_id]
                vo, vb = num(ro.get("steady_tps")), num(rb.get("steady_tps"))
                if vo is not None and vb is not None:
                    dtps.append(vo - vb)
                ao, ab = num(ro.get("tps_active_1s")), num(rb.get("tps_active_1s"))
                if ao is not None and ab is not None:
                    dact.append(ao - ab)
                lo, lb = num(ro.get(unified_lat_key(ro, "mean"))), num(rb.get(unified_lat_key(rb, "mean")))
                if lo is not None and lb is not None:
                    dlat.append((lo - lb) / 1000.0)

            def fmt_d(xs, nd=0):
                if not xs:
                    return "–"
                m = statistics.mean(xs)
                if len(xs) == 1:
                    return f"{m:+.{nd}f}"
                s = statistics.stdev(xs)
                med = statistics.median(xs)
                return f"{m:+.{nd}f} ± {s:.{nd}f} (med {med:+.{nd}f})"

            lines.append(f"| {S}x{N} | Ours − {base_label} | {len(common)} | {fmt_d(dtps, 0)} | {fmt_d(dact, 0)} | {fmt_d(dlat, 2)} |")
    return lines


def per_run_table(rows: list[dict]) -> list[str]:
    lines = []
    for r in rows:
        lk_mean = unified_lat_key(r, "mean")
        lk_p95 = unified_lat_key(r, "p95")
        lk_p99 = unified_lat_key(r, "p99")
        lines.append(
            f"| {r['case']} | r{r.get('run', '')} | {r.get('committed', '')}/{r.get('tx_number', '')} | "
            f"{fmt_val(r.get('steady_tps'), 1, 0)} | {fmt_val(r.get('tps_active_1s'), 1, 0)} | "
            f"{fmt_val(r.get(lk_mean), 1e-3, 2)} | {fmt_val(r.get(lk_p95), 1e-3, 2)} | {fmt_val(r.get(lk_p99), 1e-3, 2)} | "
            f"{r.get('shard_stateroot_match', '')}/{r.get('all_replica_height_match', '')} | "
            f"{r.get('stdout_error_lines', '')} | {r.get('gate_pass', '')} |"
        )
    return lines


def generic_table(rows: list[dict], cols: list[tuple[str, float, int]]) -> list[str]:
    cases = by_case(rows)
    lines = []
    for name, rs in cases.items():
        cells = [fmt_msd(rs, key, scale, nd) for key, scale, nd in cols]
        lines.append(f"| {name} | {len(rs)} | " + " | ".join(cells) + " |")
    return lines


def sha256(fp: str) -> str:
    h = hashlib.sha256()
    with open(fp, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main():
    suites = discover_suites(OUT)
    data = {s: load(s) for s in suites}
    commits = sorted({
        json.load(open(os.path.join(OUT, s, d, "cluster.json"))).get("git_commit", "")
        for s in suites if os.path.isdir(os.path.join(OUT, s))
        for d in os.listdir(os.path.join(OUT, s))
        if os.path.exists(os.path.join(OUT, s, d, "cluster.json"))
    })
    shas = sorted({
        json.dumps(json.load(open(os.path.join(OUT, s, d, "cluster.json"))).get("binary_sha256", {}), sort_keys=True)
        for s in suites if os.path.isdir(os.path.join(OUT, s))
        for d in os.listdir(os.path.join(OUT, s))
        if os.path.exists(os.path.join(OUT, s, d, "cluster.json"))
    })
    integ = {s: checks(r) for s, r in data.items() if r}

    md = [
        "# Formal Three-Host Cluster Results", "",
        f"Generated {dt.datetime.now().isoformat(timespec='seconds')} from per-run `summary.csv` files. "
        f"Aggregates report mean ± sample std (`n-1`) and median over runs. Code commit(s): {', '.join(commits) or 'unknown'}; "
        f"binaries: {len(shas)} distinct SHA-256 set(s) (see `MANIFEST.json`).", "",
        "## Integrity & Full-Replica Verification", "",
        "| suite | runs | exit ok | 100% committed | roots equal (all schemes) | heights equal | gate pass | ERROR lines | ours executed=in+2x | bftdest missing | remote leftovers |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for s, c in integ.items():
        md.append(
            f"| {s} | {c['runs']} | {c['exit_ok']} | {c['all_committed']} | {c['stateroot_match']} | "
            f"{c['height_match']} | {c['gate_pass']} | {c['error_lines']} | {c['executed_eq']}/{c['ours_runs']} | "
            f"{c['bftdest_missing']} | {c['remote_leftover_runs']} |"
        )

    # Environment A main + 6x4 + 4x8 + 01_scaling_S2 (supports split suites, combined suites, and legacy names)
    main_a_rows = (
        data.get("01_main_A_hi", []) + data.get("01_main_A_lo", []) +
        data.get("01_main_A", []) + data.get("01_main_4x8_A", []) + data.get("01_scaling_S2_A", []) +
        data.get("01_main_and_scaling", []) + data.get("01_main_4x8", []) + data.get("01_scaling_S2", [])
    )
    if main_a_rows:
        env_t = "A" if (data.get("01_main_A_hi") or data.get("01_main_A_lo") or data.get("01_main_A") or data.get("01_scaling_S2_A")) else ""
        md += [
            "", "## Environment A — Main Comparison, 6x4 & Node Scaling (S=2, N=8/12/16)", "",
            "### High load (600,000 txs @ 20,000 tx/s)", "",
            "| config | scheme | n | steady TPS (mean±sd) | steady med | active TPS | cross % | finality mean (s)¹ | P95 (s) | P99 (s) | LAN Mbit/s | roots ok |",
            "|---|---|---|---|---|---|---|---|---|---|---|---|",
            *main_table(main_a_rows, "hi", env_t), "",
            "¹ Unified same-event finality: Ours uses committee-BFT destination finality (`confirm_bftdest`); baselines use destination commit latency (`tcl_1s`).", "",
            "Steady-TPS shard scaling (2x4 → 4x4 → 6x4 → 8x4):", "",
            "| scheme | 2x4 | 4x4 | 6x4 | 8x4 | 8x4 / 4x4 |", "|---|---|---|---|---|---|",
            *scaling_table(main_a_rows, env_t), "",
            "Paired scheme differences (High load, matched by run/seed):", "",
            "| config | pair | n | Δ steady TPS | Δ active TPS | Δ finality mean (s) |", "|---|---|---|---|---|---|",
            *paired_diff_table(main_a_rows, "hi", env_t),
        ]
        lo_lines = main_table(main_a_rows, "lo", env_t)
        if lo_lines:
            md += [
                "", "### Low load (20,000 txs @ 1,000 tx/s): Confirmation Latency (s)", "",
                "| config | scheme | n | mean | med | P50 | P95 | P99 | epoch BFT (ours) | cross mean (ours) | roots ok |",
                "|---|---|---|---|---|---|---|---|---|---|---|", *lo_lines,
            ]

    # Environment B main (20 Mbps + 20 ms)
    main_b_rows = data.get("01_main_B", [])
    if main_b_rows:
        md += [
            "", "## Environment B — Constrained Node Network (20 Mbps + 20 ms incl. same-host)", "",
            "### High load (600,000 txs @ 20,000 tx/s)", "",
            "| config | scheme | n | steady TPS (mean±sd) | steady med | active TPS | cross % | finality mean (s)¹ | P95 (s) | P99 (s) | LAN Mbit/s | roots ok |",
            "|---|---|---|---|---|---|---|---|---|---|---|---|",
            *main_table(main_b_rows, "hi", "B", configs=((2, 4), (4, 4), (6, 4), (8, 4))), "",
            "Steady-TPS shard scaling (Env B: 2x4 → 4x4 → 6x4 → 8x4):", "",
            "| scheme | 2x4 | 4x4 | 6x4 | 8x4 | 8x4 / 4x4 |", "|---|---|---|---|---|---|",
            *scaling_table(main_b_rows, "B"), "",
            "Paired scheme differences (Env B High load):", "",
            "| config | pair | n | Δ steady TPS | Δ active TPS | Δ finality mean (s) |", "|---|---|---|---|---|---|",
            *paired_diff_table(main_b_rows, "hi", "B", configs=((2, 4), (4, 4), (6, 4), (8, 4))),
        ]

    # Additional suites (generic summaries + smoke gate)
    extra_defs = [
        ("00_formal_smoke_gate", "Formal Extreme Smoke Gate", [
            ("committed", 1, 0), ("steady_tps", 1, 0), ("tps_active_1s", 1, 0),
            ("tcl_1s_mean_ms", 1e-3, 2), ("tcl_1s_p95_ms", 1e-3, 2), ("tcl_1s_p99_ms", 1e-3, 2),
            ("confirm_bftdest_ms", 1e-3, 2), ("net_busiest_implied_cap_mbps", 1, 2), ("gate_pass", 1, 2),
        ]),
        ("02_depth_epoch_A", "Depth & Epoch Sensitivity (Env A)", [
            ("steady_tps", 1, 0), ("confirm_bftdest_ms", 1e-3, 2), ("confirm_bftdest_p95_ms", 1e-3, 2),
            ("confirm_bftdest_p99_ms", 1e-3, 2), ("confirm_bft_ms", 1e-3, 2), ("paper_redundant_ratio", 1, 3),
        ]),
        ("02_depth_and_epoch", "Depth & Epoch Sensitivity (Legacy)", [
            ("steady_tps", 1, 0), ("confirm_bftdest_ms", 1e-3, 2), ("confirm_bftdest_p95_ms", 1e-3, 2),
            ("confirm_bft_ms", 1e-3, 2), ("paper_redundant_ratio", 1, 3), ("lan_sent_mbit_s", 1, 1),
        ]),
        ("03_routing_d6_A", "Owner Routing & D6 Ablation (Env A)", [
            ("steady_tps", 1, 0), ("paper_redundant_ratio", 1, 4), ("confirm_bftdest_ms", 1e-3, 2),
            ("app_sent_kb_per_tx", 1, 2), ("lan_sent_mbit_s", 1, 1),
        ]),
        ("03_ablation_d6", "D6 Owner Packing Ablation (Legacy)", [
            ("steady_tps", 1, 0), ("paper_redundant_ratio", 1, 4), ("confirm_bftdest_ms", 1e-3, 1),
            ("app_sent_kb_per_tx", 1, 2), ("lan_sent_mbit_s", 1, 1),
        ]),
        ("03_opt_ablation_planA", "Leave-One-Out & Codec-Bundle Optimization Ablation (Env A)", [
            ("committed", 1, 0), ("steady_tps", 1, 0), ("tps_active_1s", 1, 0),
            ("confirm_bftdest_ms", 1e-3, 2), ("app_sent_kb_per_tx", 1, 2), ("lan_sent_mbit_s", 1, 1), ("gate_pass", 1, 2),
        ]),
        ("03_opt_ablation_AB", "6-Optimization Cumulative Ablation (Env A & B)", [
            ("committed", 1, 0), ("steady_tps", 1, 0), ("tps_active_1s", 1, 0),
            ("confirm_bftdest_ms", 1e-3, 2), ("app_sent_kb_per_tx", 1, 2), ("gate_pass", 1, 2),
        ]),
        ("04_security_A", "Security & Fault-Injection (Env A)", [
            ("confirm_bftdest_ms", 1e-3, 2), ("tcl_1s_mean_ms", 1e-3, 2), ("confirm_bft_ms", 1e-3, 2),
            ("all_committed", 1, 2), ("shard_stateroot_match", 1, 2), ("stdout_error_lines", 1, 1),
        ]),
        ("04_security_robustness", "Security & Robustness (Legacy)", [
            ("confirm_bftdest_ms", 1e-3, 2), ("tcl_1s_mean_ms", 1e-3, 2), ("confirm_bft_ms", 1e-3, 2),
            ("all_committed", 1, 2), ("shard_stateroot_match", 1, 2), ("stdout_error_lines", 1, 1),
        ]),
        ("01_uniform_B", "Uniform Same-Cross-Rate Workload (Env B)", [
            ("committed", 1, 0), ("steady_tps", 1, 0), ("tps_active_1s", 1, 0),
            ("ctx_ratio", 100, 1), ("tcl_1s_mean_ms", 1e-3, 2), ("tcl_1s_p95_ms", 1e-3, 2), ("gate_pass", 1, 2),
        ]),
        ("05_fairness_B", "Fairness Controls: RPC Timeout 30s & Common Wire Compression (Env B)", [
            ("committed", 1, 0), ("steady_tps", 1, 0), ("tps_active_1s", 1, 0),
            ("tcl_1s_mean_ms", 1e-3, 2), ("net_rpc_fail_msgs", 1, 0), ("wire_compress_bytes_saved", 1 / 1048576.0, 1),
        ]),
        ("06_sustained_AB", "Sustained 60s Long-Horizon Load (Env A & B)", [
            ("committed", 1, 0), ("steady_tps", 1, 0), ("tps_active_1s", 1, 0),
            ("tcl_1s_mean_ms", 1e-3, 2), ("tcl_1s_p95_ms", 1e-3, 2), ("tcl_1s_p99_ms", 1e-3, 2), ("gate_pass", 1, 2),
        ]),
    ]
    for sname, title, cols in extra_defs:
        rs = data.get(sname, [])
        if not rs:
            continue
        hdr = " | ".join(k for k, _, _ in cols)
        md += [
            "", f"## {title} (`{sname}`)", "",
            f"| case | n | {hdr} |",
            "|---|---|" + "---|" * len(cols),
            *generic_table(rs, cols),
        ]

    # Per-run ledger across all discovered suites
    all_rows = [r for s in suites for r in data[s]]
    if all_rows:
        md += [
            "", "## Per-Run Detail Ledger", "",
            "| case | run | committed | steady TPS | active TPS | finality mean (s) | P95 (s) | P99 (s) | root/height | ERROR | gate |",
            "|---|---|---|---|---|---|---|---|---|---|---|",
            *per_run_table(all_rows),
        ]

    with open(os.path.join(OUT, "RESULTS.md"), "w") as f:
        f.write("\n".join(md) + "\n")

    # Cross-suite flat CSVs: summary_all_suites.csv & summary_agg_all_suites.csv
    flat_rows = []
    flat_cols = ["suite"]
    for s in suites:
        for r in data[s]:
            fr = {"suite": s, **r}
            flat_rows.append(fr)
            for k in fr:
                if k not in flat_cols:
                    flat_cols.append(k)
    if flat_rows:
        with open(os.path.join(OUT, "summary_all_suites.csv"), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=flat_cols)
            w.writeheader()
            w.writerows(flat_rows)

        agg_all = []
        agg_keys = [
            "committed", "steady_tps", "tps_active_1s", "active_tps", "ctx_ratio",
            "tcl_1s_mean_ms", "tcl_1s_p50_ms", "tcl_1s_p95_ms", "tcl_1s_p99_ms",
            "confirm_bftdest_ms", "confirm_bftdest_p50_ms", "confirm_bftdest_p95_ms", "confirm_bftdest_p99_ms",
            "confirm_bft_ms", "cross_auth_ms", "anchor_wait_ms",
            "app_sent_kb_per_tx", "lan_sent_mbit_s", "net_busiest_implied_cap_mbps",
            "all_committed", "shard_stateroot_match", "all_replica_height_match", "gate_pass", "stdout_error_lines",
        ]
        agg_cols = ["suite", "case", "consensus", "S", "N", "runs"]
        for k in agg_keys:
            agg_cols += [f"{k}_mean", f"{k}_std", f"{k}_median"]
        for s in suites:
            for cname, rs in by_case(data[s]).items():
                r0 = rs[0]
                ar = {
                    "suite": s, "case": cname, "consensus": r0.get("consensus", ""),
                    "S": r0.get("S", ""), "N": r0.get("N", ""), "runs": len(rs),
                }
                for k in agg_keys:
                    m, sd, med, n = agg(rs, k)
                    if n > 0:
                        ar[f"{k}_mean"] = round(m, 4)
                        ar[f"{k}_std"] = round(sd, 4)
                        ar[f"{k}_median"] = round(med, 4)
                agg_all.append(ar)
        with open(os.path.join(OUT, "summary_agg_all_suites.csv"), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=agg_cols)
            w.writeheader()
            w.writerows(agg_all)

    manifest = {
        "generated": dt.datetime.now().isoformat(timespec="seconds"),
        "git_commits": commits,
        "binary_sha256_sets": [json.loads(x) for x in shas],
        "integrity": integ,
        "suites": {s: {"runs": len(r), "cases": sorted(by_case(r))} for s, r in data.items() if r},
    }
    with open(os.path.join(OUT, "MANIFEST.json"), "w") as f:
        json.dump(manifest, f, indent=2)

    files = []
    for root, _d, fs in os.walk(OUT):
        for fn in fs:
            if fn == "SHA256SUMS.txt":
                continue
            fp = os.path.join(root, fn)
            files.append(os.path.relpath(fp, OUT))
    with open(os.path.join(OUT, "SHA256SUMS.txt"), "w") as f:
        for rel in sorted(files):
            f.write(f"{sha256(os.path.join(OUT, rel))}  {rel}\n")
    print(f"wrote RESULTS.md, summary_all_suites.csv, summary_agg_all_suites.csv, MANIFEST.json, SHA256SUMS.txt ({len(files)} files)")


if __name__ == "__main__":
    main()
