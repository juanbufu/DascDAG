#!/usr/bin/env python3
"""Recompute the paper's evaluation numbers from data/merged_429_runs.csv and compare them.

Covers every cell of Table 6 (high-load summary) and Table 7 (low-load latency), the batch
composition, the equivocation accounting, and the ratios and percentages quoted in Sections 6.2-6.6.
Means use sample standard deviation (ddof = 1). A value passes when it rounds to the printed one.

Usage: python3 scripts/verify_paper_tables.py [--write]
       --write also regenerates the per-configuration tables in data/audits/
Exit status is non-zero if any number disagrees. Python standard library only.
"""

import csv
import re
import statistics as st
import sys
from collections import Counter, defaultdict
from pathlib import Path

DATA = Path(__file__).resolve().parent.parent / "data"
LAN, LOW, WAN, NODES = "01_main_A_hi", "01_main_A_lo", "01_main_B_hi", "01_scaling_S2_A"
SCHEMES = ["ours", "sharded_dagbft", "clpa_relay", "shardcutter_ftl", "brokerchain", "monoxide"]
NAMES = dict(zip(SCHEMES, ["DascDAG", "Sharded-DAG-BFT", "CLPA-Relay", "ShardCutter-FTL", "BrokerChain", "Monoxide"]))
PBFT = SCHEMES[2:]

# Table 6 as printed: steady TPS | active TPS | mean TCL (s) | P99 TCL (s) | LAN Mbit/s | TPS ratio | TCL ratio
TABLE6 = {
    (LAN, 4, 4): """16,258 849|12,976 1,253|10.75 1.53|19.6 4.7|39.8|1.00|1.00
                    13,706 1,248|13,457 266|12.54 0.84|23.0 1.6|59.0|1.19|1.17
                    3,418 50|3,609 190|70.75 1.94|141.8 8.9|22.6|4.76|6.58
                    3,309 115|3,875 136|64.89 1.65|132.8 4.5|24.5|4.91|6.04
                    3,615 63|3,528 169|71.53 1.77|145.0 6.9|30.1|4.50|6.65
                    3,418 30|3,750 17|71.21 0.59|134.6 0.5|19.3|4.76|6.62""",
    (LAN, 8, 4): """18,324 890|13,815 950|9.13 0.93|15.0 2.5|53.4|1.00|1.00
                    16,050 1,718|13,149 915|12.14 1.03|22.6 1.7|89.7|1.14|1.33
                    6,070 38|5,277 296|39.09 0.47|87.0 5.7|32.0|3.02|4.28
                    6,082 73|5,235 341|39.57 0.93|87.6 7.8|32.2|3.01|4.33
                    5,508 535|4,703 84|45.27 2.55|101.0 4.2|38.1|3.33|4.96
                    5,663 493|4,623 64|43.86 1.77|100.4 2.3|27.6|3.24|4.80""",
    (WAN, 6, 4): """12,463 747|10,589 109|16.73 0.37|33.3 1.5|43.8|1.00|1.00
                    11,891 136|6,908 337|18.70 0.55|58.0 4.6|53.1|1.53|1.12
                    2,747 125|3,153 239|74.55 7.63|159.3 21.1|22.0|3.36|4.46
                    2,685 18|3,171 108|74.44 2.59|164.7 6.7|22.1|3.34|4.45
                    2,937 197|2,960 196|80.40 1.69|175.0 12.8|26.0|3.58|4.81
                    2,680 30|2,542 11|87.31 0.48|205.0 1.0|14.9|4.16|5.22""",
    (WAN, 8, 4): """11,133 498|9,381 293|18.76 0.91|38.3 3.1|46.8|1.00|1.00
                    13,792 846|11,528 1,072|14.10 0.35|25.3 3.5|68.5|0.81|0.75
                    4,238 62|3,766 360|59.03 3.52|133.3 17.9|25.8|2.49|3.15
                    4,175 36|3,379 358|60.95 5.15|148.7 22.4|24.8|2.78|3.25
                    4,297 174|3,646 115|63.66 0.27|138.0 3.6|33.3|2.57|3.39
                    4,222 92|3,442 41|62.96 0.83|144.7 1.5|19.6|2.73|3.36""",
}
# Table 7 as printed: tcl_1s mean and SD (s) for the six schemes, then DascDAG confirm_bftdest
TABLE7 = {
    2: "4.97 0.46|4.85 0.46|3.93 0.29|4.47 0.04|4.36 0.50|3.95 0.56|3.69 0.34",
    4: "6.10 0.82|7.58 0.34|4.43 0.40|4.62 0.23|5.41 0.21|4.65 0.28|4.08 0.40",
    6: "6.49 0.62|7.78 1.15|4.92 0.53|4.99 0.19|5.71 0.43|4.80 0.34|4.16 0.25",
    8: "6.61 0.61|9.90 0.49|4.94 0.26|5.11 0.25|5.49 0.37|4.66 0.21|4.32 0.16",
}

with (DATA / "merged_429_runs.csv").open(newline="", encoding="utf-8") as f:
    ROWS = list(csv.DictReader(f))
GROUPS = defaultdict(list)
for row in ROWS:
    GROUPS[row["suite_canonical"], row["scheme_key"], row["variant"], int(row["S"]), int(row["N"]), row["load"]].append(row)

checked, failures = 0, []


def values(col, suite, S, N, scheme="ours", variant="main", load=None):
    if suite == NODES and N == 4:
        suite = LAN
    load = load or ("lo" if suite in (LOW, "04_security_A") else "hi")
    return [float(r[col]) for r in GROUPS[suite, scheme, variant, S, N, load]]


def mean(*a, **k):
    return st.mean(values(*a, **k))


def sd(*a, **k):
    return st.stdev(values(*a, **k))


def check(label, got, printed):
    """`printed` is the paper's string; `got` must round to it at the printed precision."""
    global checked
    checked += 1
    text = str(printed).replace(",", "")
    half_unit = 0.5 * 10 ** -len(text.partition(".")[2])
    if abs(got - float(text)) > half_unit + 1e-9:
        failures.append(f"{label}: computed {got:.4f}, paper {printed}")


def span(label, vals, low, high):
    check(f"{label} (min)", min(vals), low)
    check(f"{label} (max)", max(vals), high)


def table6():
    out = []
    for (suite, S, N), block in TABLE6.items():
        tps = "active_tps" if suite == WAN else "steady_tps"
        env = "B" if suite == WAN else "A"
        print(f"\nTable 6, Env {env}, {S}x{N}  (TPS ratio uses {tps})")
        for scheme, line in zip(SCHEMES, block.splitlines()):
            a = (suite, S, N, scheme)
            cells = [(c, k, mean(c, *a) * k, sd(c, *a) * k) for c, k in (
                ("steady_tps", 1), ("active_tps", 1), ("tcl_1s_mean_ms", 1e-3), ("tcl_1s_p99_ms", 1e-3))]
            lan = mean("lan_sent_mbit_s", *a)
            r_tps = mean(tps, suite, S, N) / mean(tps, *a)
            r_tcl = mean("tcl_1s_mean_ms", *a) / mean("tcl_1s_mean_ms", suite, S, N)
            printed = [x.split() for x in line.strip().split("|")]
            tag = f"Table 6 {env} {S}x{N} {NAMES[scheme]}"
            for (c, _, m, s), (pm, ps) in zip(cells, printed):
                check(f"{tag} {c} mean", m, pm)
                check(f"{tag} {c} SD", s, ps)
            for name, got, (p,) in zip(("LAN", "TPS ratio", "TCL ratio"), (lan, r_tps, r_tcl), printed[4:]):
                check(f"{tag} {name}", got, p)
            print(f"  {NAMES[scheme]:<16}" + "".join(
                f"{m + 1e-6:>10,.0f} ± {s + 1e-6:<6,.0f}" if k == 1 else f"{m:>8.2f} ± {s:<6.2f}" for _, k, m, s in cells)
                + f"{lan:>6.1f}  {r_tps:.2f}x / {r_tcl:.2f}x")
            row = {"env": env, "topology": f"{S}x{N}", "scheme": NAMES[scheme], "n": len(values(tps, *a))}
            for (_, _, m, s), c in zip(cells, ("steady_tps", "active_tps", "mean_tcl_s", "p99_tcl_s")):
                row.update({f"{c}_mean": f"{m:.4f}", f"{c}_sd": f"{s:.4f}"})
            out.append({**row, "lan_mbit_s_mean": f"{lan:.4f}", "tps_ratio_ours_over_scheme": f"{r_tps:.4f}",
                        "tcl_ratio_scheme_over_ours": f"{r_tcl:.4f}"})
    for suite, S, p in ((LAN, 4, "8.56"), (LAN, 8, "6.55"), (WAN, 6, "14.29"), (WAN, 8, "15.99")):
        check(f"Table 6 note, bftdest {suite} {S}x4", mean("confirm_bftdest_ms", suite, S, 4) / 1e3, p)
    return out


def table7():
    out = []
    print("\nTable 7, low load, tcl_1s mean ± SD (s); last column is DascDAG confirm_bftdest")
    for S, line in TABLE7.items():
        cols = [("tcl_1s_mean_ms", x) for x in SCHEMES] + [("confirm_bftdest_ms", "ours")]
        text = []
        for (col, scheme), printed in zip(cols, line.split("|")):
            m, s = mean(col, LOW, S, 4, scheme) / 1e3, sd(col, LOW, S, 4, scheme) / 1e3
            for got, p, what in zip((m, s), printed.split(), ("mean", "SD")):
                check(f"Table 7 {S}x4 {NAMES[scheme]} {col} {what}", got, p)
            text.append(f"{m:.2f} ± {s:.2f}")
            out.append({"topology": f"{S}x4", "scheme": NAMES[scheme], "metric": col.removesuffix("_ms"),
                        "n": len(values(col, LOW, S, 4, scheme)), "mean_s": f"{m:.4f}", "sd_s": f"{s:.4f}"})
        print(f"  {S}x4  " + "  ".join(text))
    return out


def composition():
    check("runs", len(ROWS), 429)
    by_commit = Counter(r["git_commit"][:7] for r in ROWS)
    by_batch = Counter(r["source_batch"].split("_")[0] for r in ROWS)
    check("runs on 0cec485", by_commit["0cec485"], 267)
    check("runs on 009c86d", by_commit["009c86d"], 162)
    check("Sharded-DAG-BFT batch", by_batch["phaseA"], 64)
    check("CLPA/ShardCutter batch", by_batch["phaseB"], 98)
    notes = Counter(r["true_integrity_note"] for r in ROWS)
    check("PBFT empty-tail runs", notes["pbft_shutdown_empty_tail_false_positive"], 64)
    retry = Counter(r["N"] for r in ROWS if r["true_integrity_note"].startswith("dagbft_largeN"))
    for n, p in (("8", 1), ("12", 2), ("16", 2)):
        check(f"Sharded-DAG-BFT retry runs, N={n}", retry[n], p)
    print(f"Runs: {len(ROWS)}; by commit {dict(by_commit)}; by batch {dict(by_batch)}")


def equivocation():
    a = ("04_security_A", 4, 4, "ours", "equivocate1")
    with (DATA / "audits" / "equivocation_reconciliation.csv").open(newline="", encoding="utf-8") as f:
        audit = list(csv.DictReader(f))
    print("\nEquivocation runs (S=4, N=4, 20,000 transfers)")
    for i, r in enumerate(audit):
        inner, relay1, relay2 = (int(r[c]) for c in ("intra_shard_completed", "relay1_debits", "relay2_credits"))
        check(f"equivocation r{i + 1} intra-shard", inner, "4,904")
        check(f"equivocation r{i + 1} relay-2", relay2, "13,203")
        check(f"equivocation r{i + 1} unique total", inner + relay2, "18,107")
        check(f"equivocation r{i + 1} unmatched debits", relay1 - relay2, "1,893")
        check(f"equivocation r{i + 1} legacy tally", inner + (relay1 + relay2) / 2, "19,053.5")
        check(f"equivocation r{i + 1} table unique", values("unique_e2e_committed", *a)[i], "18,107")
        check(f"equivocation r{i + 1} table unmatched", values("unmatched_relay1_debits", *a)[i], "1,893")
        check(f"equivocation r{i + 1} legacy column", values("committed", *a)[i], "19,054")
        print(f"  run {i + 1}: {inner:,} intra-shard + {relay2:,} relay-2 = {inner + relay2:,} unique; "
              f"{relay1 - relay2:,} unmatched debits; legacy committed = {values('committed', *a)[i]:,.0f}")
    # The paper prints 90.54%; the exact rate is 90.535%.
    check("equivocation completion rate (%)", 100 * mean("unique_e2e_completion_rate", *a), "90.54")
    lat = [mean("confirm_bftdest_ms", *a) / 1e3,
           st.mean(float(r["cross_shard_dest_inclusion_mean_s"]) for r in audit),
           mean("tcl_1s_mean_ms", *a) / 1e3]
    for name, got, p in zip(("bftdest", "cross-shard inclusion", "tcl_1s"), lat, ("4.51", "4.88", "6.59")):
        check(f"equivocation {name} (s)", got, p)
    check("equivocation view changes", mean("committee_view_changes", *a), 1)
    print("  completion {:.3f}%; bftdest {:.2f} s, cross-shard inclusion {:.2f} s, tcl_1s {:.2f} s".format(
        100 * mean("unique_e2e_completion_rate", *a), *lat))
    for variant, bft, tcl, views in (("silent1", "5.88", "7.95", 3), ("spike250", "4.91", "6.67", 0)):
        b = (*a[:4], variant)
        check(f"{variant} bftdest", mean("confirm_bftdest_ms", *b) / 1e3, bft)
        check(f"{variant} tcl_1s", mean("tcl_1s_mean_ms", *b) / 1e3, tcl)
        check(f"{variant} view changes", mean("committee_view_changes", *b), views)
        check(f"{variant} completion (%)", 100 * mean("unique_e2e_completion_rate", *b), "100.0")


def claims():
    def ratio(col, suite, S, scheme, N=4):
        return mean(col, suite, S, N) / mean(col, suite, S, N, scheme)

    def less(col, suite, S, scheme, N=4):
        return 100 * (1 - ratio(col, suite, S, scheme, N))

    tcl, p99, dag = "tcl_1s_mean_ms", "tcl_1s_p99_ms", "sharded_dagbft"
    grid = [(S, b) for S in (2, 4, 6, 8) for b in PBFT]
    span("LAN steady vs PBFT", [ratio("steady_tps", LAN, S, b) for S, b in grid], "3.01", "5.16")
    span("WAN active vs PBFT", [ratio("active_tps", WAN, S, b) for S, b in grid], "2.49", "5.41")
    span("TCL reduction vs PBFT (%)", [less(tcl, e, S, b) for e in (LAN, WAN) for S, b in grid], 68, 86)
    check("LAN steady 2x4", mean("steady_tps", LAN, 2, 4), "10,542")
    span("LAN steady vs DAG-BFT", [ratio("steady_tps", LAN, S, dag) for S in (4, 6, 8)], "1.14", "1.21")
    check("LAN active 8x4 vs DAG-BFT (%)", 100 * (ratio("active_tps", LAN, 8, dag) - 1), "5.1")
    check("LAN active 4x4 deficit vs DAG-BFT (%)", less("active_tps", LAN, 4, dag), "3.6")
    check("LAN TCL cut vs DAG-BFT, best (%)", max(less(tcl, LAN, S, dag) for S in (4, 6, 8)), "25.8")
    span("LAN send-rate cut (%)", [less("lan_sent_mbit_s", LAN, S, dag) for S in (4, 6, 8)], "32.7", "43.7")
    span("WAN active vs DAG-BFT", [ratio("active_tps", WAN, S, dag) for S in (2, 4, 6)], "1.53", "1.83")
    act6, act8 = (mean("active_tps", WAN, S, 4) for S in (6, 8))
    check("WAN active drop 6x4 to 8x4 (%)", 100 * (1 - act8 / act6), "11.4")
    check("WAN active drop 6x4 to 8x4 (TPS)", act6 - act8, "1,208")
    check("DAG-BFT WAN active gain 6x4 to 8x4",
          mean("active_tps", WAN, 8, 4, dag) - mean("active_tps", WAN, 6, 4, dag), "4,620")

    # Node scaling, S = 2
    for N, ours, other in ((8, "11,739", "13,981"), (12, "5,790", "8,556"), (16, "3,595", "5,029")):
        check(f"steady 2x{N} DascDAG", mean("steady_tps", NODES, 2, N), ours)
        check(f"steady 2x{N} DAG-BFT", mean("steady_tps", NODES, 2, N, dag), other)
    check("active 2x16 DascDAG", mean("active_tps", NODES, 2, 16), "4,203")
    check("active 2x16 DAG-BFT", mean("active_tps", NODES, 2, 16, dag), "2,855")
    check("active 2x16 gain (%)", 100 * (ratio("active_tps", NODES, 2, dag, 16) - 1), "47.2")
    check("P99 2x16 DascDAG", mean(p99, NODES, 2, 16) / 1e3, "114.2")
    check("P99 2x16 DascDAG SD", sd(p99, NODES, 2, 16) / 1e3, "8.6")
    check("P99 2x16 DAG-BFT", mean(p99, NODES, 2, 16, dag) / 1e3, "255.6")
    check("P99 2x16 DAG-BFT SD", sd(p99, NODES, 2, 16, dag) / 1e3, "165.6")
    check("P99 2x16 cut (%)", less(p99, NODES, 2, dag, 16), "55.3")
    check("LAN 2x16 DascDAG", mean("lan_sent_mbit_s", NODES, 2, 16), "104.8")
    check("LAN 2x16 cut (%)", less("lan_sent_mbit_s", NODES, 2, dag, 16), "43.0")
    check("LAN 2x12 DAG-BFT", mean("lan_sent_mbit_s", NODES, 2, 12, dag), "194.4")
    votes, rounds, pulls = ([mean(f"dagbft_{c}", NODES, 2, N, dag) for N in (4, 16)]
                            for c in ("votes", "rounds", "missing_pulls"))
    check("DAG-BFT rounds 2x4", rounds[0], "90.8")
    check("DAG-BFT rounds 2x16", rounds[1], "286.8")
    check("DAG-BFT votes 2x16", votes[1], "63,883")
    check("DAG-BFT votes/round 2x4", votes[0] / rounds[0], "15.1")
    check("DAG-BFT votes/round 2x16", votes[1] / rounds[1], "222.7")
    check("DAG-BFT votes/round growth", votes[1] / rounds[1] / (votes[0] / rounds[0]), "14.7")
    check("DAG-BFT pulls 2x4", pulls[0], "4.4")
    check("DAG-BFT pulls 2x16", pulls[1], "10,660")
    ok = {r["seed"] for r in GROUPS[NODES, dag, "main", 2, 16, "hi"] if r["gate_pass"] == "1"}
    for scheme, p in ((dag, "3,906"), ("ours", "4,054")):
        check(f"active 2x16 on non-timeout seeds, {NAMES[scheme]}", st.mean(
            float(r["active_tps"]) for r in GROUPS[NODES, scheme, "main", 2, 16, "hi"] if r["seed"] in ok), p)

    # Low load and 4x8
    span("low-load PBFT TCL", [mean(tcl, LOW, S, 4, b) / 1e3 for S, b in grid], "3.93", "5.71")
    span("low-load TCL cut vs DAG-BFT (%)", [less(tcl, LOW, S, dag) for S in (4, 6, 8)], "16.6", "33.2")
    span("4x8 active vs PBFT", [ratio("active_tps", LAN, 4, b, 8) for b in PBFT], "2.13", "2.59")
    span("4x8 steady vs PBFT", [ratio("steady_tps", LAN, 4, b, 8) for b in PBFT], "1.73", "1.96")
    span("4x8 TCL cut vs PBFT (%)", [less(tcl, LAN, 4, b, 8) for b in PBFT], "56.0", "64.7")
    check("4x8 active DascDAG", mean("active_tps", LAN, 4, 8), "8,086")
    check("4x8 active DAG-BFT", mean("active_tps", LAN, 4, 8, dag), "9,669")
    s_ours, s_dag = sd("active_tps", LAN, 4, 8), sd("active_tps", LAN, 4, 8, dag)
    for label, got, p in (("DascDAG", s_ours, 466), ("DAG-BFT", s_dag, "3,432"), ("ratio", s_dag / s_ours, "7.4"),
                          ("variance ratio", (s_dag / s_ours) ** 2, "54.2")):
        check(f"4x8 active SD {label}", got, p)
    check("4x8 P99 SD DascDAG", sd(p99, LAN, 4, 8) / 1e3, "2.6")
    check("4x8 P99 SD DAG-BFT", sd(p99, LAN, 4, 8, dag) / 1e3, "26.1")

    # Ablation and sensitivity
    kb, opt, route, depth = "app_sent_kb_per_tx", "03_opt_ablation_planA", "03_routing_d6_A", "02_depth_epoch_A"
    full = mean("steady_tps", LAN, 8, 4)
    for variant, tps, traffic in (("off_all_codec", "13,390", "2.10"), ("off_forward", "15,190", "1.69"),
                                  ("off_compact", None, "1.19"), ("off_split", "18,492", None),
                                  ("off_root_limit", "11,045", None)):
        if tps:
            check(f"8x4 {variant} steady", mean("steady_tps", opt, 8, 4, variant=variant), tps)
        if traffic:
            check(f"8x4 {variant} KiB/tx", mean(kb, opt, 8, 4, variant=variant), traffic)
    check("8x4 default KiB/tx", mean(kb, LAN, 8, 4), "1.08")
    check("codecs off vs ShardCutter-FTL", mean("steady_tps", opt, 8, 4, variant="off_all_codec")
          / mean("steady_tps", LAN, 8, 4, "shardcutter_ftl"), "2.20")
    check("root-capacity gain (%)", 100 * (full / mean("steady_tps", opt, 8, 4, variant="off_root_limit") - 1), 66)
    for S, N, variant, col, p in (
            (8, 4, "routing_forced", "steady_tps", "15,190"), (8, 4, "routing_forced", kb, "1.38"),
            (4, 8, "flood", "steady_tps", "10,593"), (4, 8, "flood", "active_tps", "10,405"),
            (4, 8, "flood", kb, "2.25"), (4, 8, "flood_packing", "steady_tps", "10,200"),
            (4, 8, "flood_packing", kb, "2.24")):
        check(f"{S}x{N} {variant} {col}", mean(col, route, S, N, variant=variant), p)
    check("4x8 default steady", mean("steady_tps", LAN, 4, 8), "5,902")
    check("4x8 default KiB/tx", mean(kb, LAN, 4, 8), "2.75")
    for d, bft, unified in ((3, "3.64", "5.44"), (7, "4.77", "7.20"), (13, "7.74", "12.37")):
        check(f"d={d} low-load bftdest", mean("confirm_bftdest_ms", depth, 4, 4, variant=f"d{d}", load="lo") / 1e3, bft)
        check(f"d={d} low-load tcl_1s", mean(tcl, depth, 4, 4, variant=f"d{d}", load="lo") / 1e3, unified)
    check("d=13 high-load steady", mean("steady_tps", depth, 4, 4, variant="d13"), "12,990")


def summary():
    skip = re.compile(r"_ms$")
    cols = [("steady_tps", 1), ("active_tps", 1), ("tcl_1s_mean_ms", 1e-3), ("tcl_1s_p99_ms", 1e-3),
            ("confirm_bftdest_ms", 1e-3), ("lan_sent_mbit_s", 1), ("app_sent_kb_per_tx", 1),
            ("unique_e2e_committed", 1), ("unique_e2e_completion_rate", 1)]
    out = []
    for (suite, scheme, variant, S, N, load), g in GROUPS.items():
        row = {"suite": suite, "scheme": NAMES[scheme], "variant": variant, "env": g[0]["env"], "load": load,
               "S": S, "N": N, "n": len(g)}
        for col, k in cols:
            v = [float(r[col]) * k for r in g if r[col]]
            name = skip.sub("_s", col)
            row[f"{name}_mean"] = f"{st.mean(v):.4f}" if v else ""
            row[f"{name}_sd"] = f"{st.stdev(v):.4f}" if v else ""
        out.append(row)
    return out


def write(name, rows):
    with (DATA / "audits" / name).open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def main():
    composition()
    t6, t7 = table6(), table7()
    equivocation()
    claims()
    if "--write" in sys.argv[1:]:
        write("table6_high_load.csv", t6)
        write("table7_low_load.csv", t7)
        write("summary_by_configuration.csv", summary())
    print(f"\n{checked - len(failures)}/{checked} paper values reproduced")
    for line in failures:
        print("  MISMATCH", line)
    sys.exit(bool(failures))


if __name__ == "__main__":
    main()
