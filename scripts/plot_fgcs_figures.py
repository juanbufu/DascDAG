#!/usr/bin/env python3
"""Redraw the seven evaluation figures of the DascDAG paper from the committed data.

Reads   data/merged_429_runs.csv and data/audits/equivocation_reconciliation.csv
Writes  outputs/figures/fig1..fig7 (vector PDF and 300 DPI PNG) and FIGURE_GUIDE.md with every plotted mean and SD

Usage: python3 scripts/plot_fgcs_figures.py [--out-dir DIR]
"""

import argparse
import csv
import math
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.ticker import MaxNLocator, PercentFormatter, StrMethodFormatter
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT / "data" / "merged_429_runs.csv"
EQUIVOCATION = ROOT / "data" / "audits" / "equivocation_reconciliation.csv"
OUTPUT = ROOT / "outputs" / "figures"

INK = "#1E293B"
GRID_COLOR = "#E2E8F0"
SHADE_BLUE = "#EAF4FC"
ACCENT_RED = "#C0392B"
MUTED_GRAY = "#94A3B8"

# Okabe-Ito colorblind-safe palette & distinct line/marker/hatch identity across all 7 figures
SCHEME_ORDER = [
    "ours",
    "sharded_dagbft",
    "clpa_relay",
    "shardcutter_ftl",
    "brokerchain",
    "monoxide",
]

SCHEME_STYLE = {
    "ours": {
        "label": "Ours (DascDAG)",
        "short": "Ours",
        "color": "#0072B2",
        "ls": "-",
        "lw": 2.4,
        "marker": "o",
        "ms": 5.6,
        "zorder": 10,
        "hatch": "",
    },
    "sharded_dagbft": {
        "label": "Sharded-DAG-BFT",
        "short": "DAG-BFT",
        "color": "#D55E00",
        "ls": "--",
        "lw": 2.0,
        "marker": "D",
        "ms": 5.0,
        "zorder": 8,
        "hatch": "///",
    },
    "clpa_relay": {
        "label": "CLPA-Relay",
        "short": "CLPA-Relay",
        "color": "#009E73",
        "ls": "-.",
        "lw": 1.7,
        "marker": "^",
        "ms": 5.2,
        "zorder": 6,
        "hatch": "\\\\\\",
    },
    "shardcutter_ftl": {
        "label": "ShardCutter-FTL",
        "short": "ShardCutter",
        "color": "#CC79A7",
        "ls": ":",
        "lw": 1.8,
        "marker": "v",
        "ms": 5.2,
        "zorder": 5,
        "hatch": "...",
    },
    "brokerchain": {
        "label": "BrokerChain",
        "short": "BrokerChain",
        "color": "#E69F00",
        "ls": "-",
        "lw": 1.6,
        "marker": "s",
        "ms": 4.8,
        "zorder": 4,
        "hatch": "xxx",
    },
    "monoxide": {
        "label": "Monoxide",
        "short": "Monoxide",
        "color": "#6C757D",
        "ls": "--",
        "lw": 1.6,
        "marker": "X",
        "ms": 5.2,
        "zorder": 3,
        "hatch": "+++",
    },
}

ERR_KW = dict(capsize=2.6, elinewidth=0.95, capthick=0.85, alpha=0.9)

plt.rcParams.update({
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "savefig.facecolor": "white",
    "pdf.fonttype": 42,
    "ps.fonttype": 42,
    "font.family": "DejaVu Sans",
    "font.size": 8.6,
    "mathtext.fontset": "stixsans",
    "axes.titlesize": 10.0,
    "axes.titleweight": "bold",
    "axes.labelsize": 9.2,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.linewidth": 0.85,
    "axes.edgecolor": INK,
    "axes.labelcolor": INK,
    "text.color": INK,
    "xtick.color": INK,
    "ytick.color": INK,
    "xtick.labelsize": 8.4,
    "ytick.labelsize": 8.4,
    "legend.frameon": False,
    "legend.fontsize": 8.3,
    "figure.constrained_layout.h_pad": 0.08,
    "figure.constrained_layout.w_pad": 0.08,
})


def style_panel(ax, title=""):
    if title:
        ax.set_title(title, loc="left", pad=8)
    ax.set_axisbelow(True)
    ax.grid(axis="y", color=GRID_COLOR, ls="--", lw=0.75, zorder=0)
    ax.tick_params(length=3.2, width=0.75)
    ax.yaxis.set_major_locator(MaxNLocator(nbins=5))
    return ax


def format_tps_axis(ax):
    ax.yaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))


class FigureBuilder:
    def __init__(self, rows):
        self.rows = rows
        self.entries = []
        self.current_stats = []

    def select(self, suite, scheme_key, S, N, *, variant="main", load=None, expected_n=None):
        g = [
            r for r in self.rows
            if r["suite_canonical"] == suite
            and r["scheme_key"] == scheme_key
            and int(r["S"]) == S
            and int(r["N"]) == N
            and r["variant"] == variant
            and (load is None or r["load"] == load)
        ]
        if expected_n is not None and len(g) != expected_n:
            raise ValueError(
                f"Expected n={expected_n} for ({suite}, {scheme_key}, {S}x{N}, var={variant}, load={load}), got {len(g)}"
            )
        if not g:
            raise ValueError(f"Empty group for ({suite}, {scheme_key}, {S}x{N}, var={variant}, load={load})")
        return g

    def metric_stats(self, panel_name, groups, field, metric_label, *, scale=1.0, dest_finality=False):
        means, sds = [], []
        for g in groups:
            vals = []
            used_col = field
            for r in g:
                if dest_finality:
                    col = "confirm_bftdest_ms" if r["confirm_bftdest_ms"].strip() != "" else "tcl_1s_mean_ms"
                    used_col = col
                    v = float(r[col]) / 1000.0
                elif field == "commit_rate":
                    # Unique end-to-end completions, not the legacy half-credit `committed` column.
                    v = 100.0 * int(r["unique_e2e_committed"]) / int(r["tx_number"])
                else:
                    v = float(r[field]) * scale
                if not math.isfinite(v):
                    raise ValueError(f"Non-finite value for {field} in {r['source_case']}")
                vals.append(v)
            mean = float(np.mean(vals))
            sd = float(np.std(vals, ddof=1)) if len(vals) > 1 else 0.0
            r0 = g[0]
            # Also record companion tcl_1s_mean_ms when plotting dest_finality for full transparency
            tcl_mean = float(np.mean([float(r["tcl_1s_mean_ms"]) / 1000.0 for r in g]))
            tcl_sd = float(np.std([float(r["tcl_1s_mean_ms"]) / 1000.0 for r in g], ddof=1)) if len(g) > 1 else 0.0
            bft_vals = [float(r["confirm_bftdest_ms"]) / 1000.0 for r in g if r["confirm_bftdest_ms"].strip() != ""]
            bft_mean = float(np.mean(bft_vals)) if bft_vals else None
            bft_sd = float(np.std(bft_vals, ddof=1)) if len(bft_vals) > 1 else (0.0 if bft_vals else None)

            self.current_stats.append({
                "panel": panel_name,
                "suite": r0["suite_canonical"],
                "case": r0["source_case"],
                "scheme": r0["scheme_label"],
                "config": f"{r0['S']}×{r0['N']}",
                "metric": metric_label,
                "column": used_col,
                "n": len(g),
                "gate_pass": sum(int(r["gate_pass"]) for r in g),
                "mean": mean,
                "sd": sd,
                "tcl_mean_s": tcl_mean,
                "tcl_sd_s": tcl_sd,
                "bftdest_mean_s": bft_mean,
                "bftdest_sd_s": bft_sd,
            })
            means.append(mean)
            sds.append(sd)
        return np.array(means), np.array(sds)

    def plot_scheme_line(self, ax, x, mean, sd, scheme_key, *, jitter=0.0):
        st = SCHEME_STYLE[scheme_key]
        h = ax.errorbar(
            x + jitter,
            mean,
            yerr=sd,
            color=st["color"],
            ls=st["ls"],
            lw=st["lw"],
            marker=st["marker"],
            ms=st["ms"],
            markeredgecolor="white",
            markeredgewidth=0.65,
            zorder=st["zorder"],
            **ERR_KW,
        )
        return h

    def save(self, fig, slug, title, caption, takeaway):
        for ext in ("pdf", "png"):
            fig.savefig(
                OUTPUT / f"{slug}.{ext}",
                dpi=300,
                bbox_inches="tight",
                pad_inches=0.08,
            )
        plt.close(fig)
        self.entries.append((slug, title, caption, takeaway, self.current_stats))
        self.current_stats = []

    def write_guide(self):
        total = len(self.rows)
        raw_pass = sum(int(r["gate_pass"]) for r in self.rows)
        true_pass = sum(int(r["true_integrity_pass"]) for r in self.rows)

        guide = [
            "# DascDAG figure guide",
            "",
            f"- **Source**: `data/{SOURCE.name}` ({total} runs).",
            f"- **Integrity**: {raw_pass}/{total} runs pass the raw acceptance gate and {true_pass}/{total} pass after the review described in PROVENANCE.md.",
            "- **Error Bars**: Every error bar shows **±1 sample standard deviation (`ddof = 1`)** across independent replicates.",
            "- **Latency Metric Convention (Full Transparency)**:",
            "  - **All multi-scheme figures (Figs. 1, 2, 3, and 4a–c)**: strict identical-column `tcl_1s_mean_ms` (and `tcl_1s_p99_ms`) across all 6 schemes.",
            "  - **Single-scheme sensitivity & fault figures (Figs. 6–7)**: secondary **Destination-Inclusion Latency** (`confirm_bftdest_ms`, pairing 1 s intra-shard TCL with destination-block insertion of authorized cross-shard credits prior to destination d-depth settlement). Tables below report **both** `confirm_bftdest_ms` and `tcl_1s_mean_ms` side-by-side for Figs. 6–7.",
            "",
        ]

        for idx, (slug, title, caption, takeaway, stats) in enumerate(self.entries, 1):
            guide += [
                f"## Figure {idx}. {title}",
                "",
                f"[PDF]({slug}.pdf) · [PNG]({slug}.png)",
                "",
                f"**Caption.** {caption}",
                "",
                f"**Takeaway.** {takeaway}",
                "",
            ]
            has_dual_lat = any(s["column"] == "confirm_bftdest_ms" for s in stats)
            if has_dual_lat:
                guide += [
                    "| Panel | Suite | Config | Scheme / Case | Metric (Column) | n | Gate | Plotted Mean ± SD | `tcl_1s` Mean ± SD (s) | `confirm_bftdest` Mean ± SD (s) |",
                    "|---|---|---|---|---|---:|---:|---:|---:|---:|",
                ]
                for s in stats:
                    bft_str = f"{s['bftdest_mean_s']:.4f} ± {s['bftdest_sd_s']:.4f}" if s["bftdest_mean_s"] is not None else "—"
                    guide.append(
                        f"| {s['panel']} | `{s['suite']}` | `{s['config']}` | {s['case']} | "
                        f"{s['metric']} (`{s['column']}`) | {s['n']} | {s['gate_pass']}/{s['n']} | "
                        f"{s['mean']:.4f} ± {s['sd']:.4f} | {s['tcl_mean_s']:.4f} ± {s['tcl_sd_s']:.4f} | {bft_str} |"
                    )
            else:
                guide += [
                    "| Panel | Suite | Config | CSV Case | Metric (Column) | n | Gate | Mean | Sample SD |",
                    "|---|---|---|---|---|---:|---:|---:|---:|",
                ]
                for s in stats:
                    guide.append(
                        f"| {s['panel']} | `{s['suite']}` | `{s['config']}` | `{s['case']}` | "
                        f"{s['metric']} (`{s['column']}`) | {s['n']} | {s['gate_pass']}/{s['n']} | "
                        f"{s['mean']:.4f} | {s['sd']:.4f} |"
                    )
            guide.append("")

        (OUTPUT / "FIGURE_GUIDE.md").write_text("\n".join(guide) + "\n", encoding="utf-8")


def legend_handles(schemes):
    return [
        Line2D(
            [], [],
            color=SCHEME_STYLE[sk]["color"],
            ls=SCHEME_STYLE[sk]["ls"],
            lw=SCHEME_STYLE[sk]["lw"],
            marker=SCHEME_STYLE[sk]["marker"],
            ms=SCHEME_STYLE[sk]["ms"],
            markeredgecolor="white",
            markeredgewidth=0.65,
            label=SCHEME_STYLE[sk]["label"],
        )
        for sk in schemes
    ]


def build_shard_scaling_3panel(fb: FigureBuilder, suite: str, slug: str, title: str,
                               env_desc: str, n_runs: int, is_wan: bool = False):
    shards = [2, 4, 6, 8]
    x = np.arange(len(shards), dtype=float)
    x_labels = [f"{s}×4" for s in shards]
    # Small horizontal offsets so overlapping PBFT curves & error bars stay individually legible
    jitters = np.linspace(-0.075, 0.075, len(SCHEME_ORDER))

    fig, axs = plt.subplots(1, 3, figsize=(11.4, 3.65), layout="constrained")
    panels = [
        (axs[0], "a", "(a) Steady-state throughput", "steady_tps", "Steady-state throughput (TPS)", 1.0),
        (axs[1], "b", "(b) Active throughput", "active_tps", "Active throughput (TPS)", 1.0),
        (axs[2], "c", "(c) Mean confirmation latency", "tcl_1s_mean_ms", "Mean confirmation latency, TCL (s)", 1e-3),
    ]

    cache = {}
    for ax, pid, ptitle, col, ylabel, scale in panels:
        style_panel(ax, ptitle)
        for idx, sk in enumerate(SCHEME_ORDER):
            groups = [fb.select(suite, sk, s, 4, expected_n=n_runs) for s in shards]
            mean, sd = fb.metric_stats(pid, groups, col, ylabel, scale=scale)
            cache[(pid, sk)] = (mean, sd)
            fb.plot_scheme_line(ax, x, mean, sd, sk, jitter=jitters[idx])
        ax.set_xticks(x, x_labels)
        ax.set_xlim(-0.42, len(shards) - 0.58)
        ax.set_xlabel("Topology (Shards × Replicas)")
        ax.set_ylabel(ylabel)
        ax.set_ylim(bottom=0)
        if col.endswith("tps"):
            format_tps_axis(ax)
            ax.margins(y=0.14)
        else:
            ax.margins(y=0.12)

    # Clean, non-overlapping callouts
    if not is_wan:
        # Panel (a): annotate Ours peak at 8x4
        o_m, o_s = cache[("a", "ours")]
        axs[0].annotate(
            f"{o_m[-1]:,.0f}",
            (x[-1] + jitters[0], o_m[-1] + o_s[-1]),
            xytext=(-16, 6), textcoords="offset points",
            ha="center", fontsize=7.8, fontweight="bold", color=SCHEME_STYLE["ours"]["color"],
        )
        # Panel (c): annotate Ours 8x4 latency (9.1 s)
        l_m, l_s = cache[("c", "ours")]
        axs[2].annotate(
            f"Ours: {l_m[-1]:.1f} s",
            (x[-1] + jitters[0], l_m[-1]),
            xytext=(-26, 14), textcoords="offset points",
            ha="center", fontsize=7.8, fontweight="bold", color=SCHEME_STYLE["ours"]["color"],
            arrowprops=dict(arrowstyle="-", color=SCHEME_STYLE["ours"]["color"], lw=0.75),
        )
        axs[0].set_ylim(0, 21800)
        axs[1].set_ylim(0, 16800)
        axs[2].set_ylim(0, 145)
        caption = (
            f"{env_desc} (600,000 Ethereum transactions injected at 20,000 tx/s, n = {n_runs} runs per point). "
            "All three panels compare identical columns across all six schemes: steady-state TPS, active TPS, "
            "and 1 s supervisor-side mean confirmation latency (tcl_1s_mean_ms). Error bars denote ±1 sample SD."
        )
        takeaway = (
            "At 8×4 on LAN, DascDAG reaches 18,324 steady TPS (3.01–3.33× over all four PBFT-based baselines "
            "and 1.14× over Sharded-DAG-BFT), 13,815 active TPS, and 9.13 s mean TCL (4.28–4.96× lower than PBFT "
            "baselines and 25% lower than Sharded-DAG-BFT's 12.14 s)."
        )
    else:
        # Env B WAN: highlight lead on 2/4/6x4 and transparent 8x4 trade-off
        axs[0].set_ylim(0, 16200)
        axs[1].set_ylim(0, 14200)
        axs[2].set_ylim(0, 185)
        o_act, o_act_sd = cache[("b", "ours")]
        d_act, d_act_sd = cache[("b", "sharded_dagbft")]
        axs[1].annotate(
            "1.53–1.83× vs.\nDAG-BFT (2–6×4)",
            (x[1] + jitters[0], o_act[1] + o_act_sd[1]),
            xytext=(12, 10), textcoords="offset points",
            ha="center", fontsize=7.5, fontweight="bold", color=SCHEME_STYLE["ours"]["color"],
        )
        axs[2].annotate(
            "8×4: DAG-BFT 14.1 s\nvs. Ours 18.8 s",
            (x[-1] + jitters[1], cache[("c", "sharded_dagbft")][0][-1]),
            xytext=(-44, 24), textcoords="offset points",
            ha="center", fontsize=7.4, color=SCHEME_STYLE["sharded_dagbft"]["color"],
            arrowprops=dict(arrowstyle="-", color=SCHEME_STYLE["sharded_dagbft"]["color"], lw=0.75),
        )
        caption = (
            f"{env_desc} (20 Mbps egress cap and 20 ms one-way delay per logical node, 600,000 txs @ 20,000 tx/s, "
            f"n = {n_runs} runs per point). Identical metrics are plotted across all six schemes. Error bars denote ±1 sample SD."
        )
        takeaway = (
            "Under constrained WAN links, DascDAG outperforms all four PBFT baselines by 2.49–5.41× in active "
            "TPS and 3.15–6.49× in mean TCL across all shard counts, and beats Sharded-DAG-BFT by 1.53–1.83× in active "
            "TPS (and 11–26% lower TCL) at 2×4, 4×4, and 6×4; at 8×4, Sharded-DAG-BFT leads (11,528 vs. 9,381 active TPS; "
            "14.10 vs. 18.76 s TCL)."
        )

    fig.legend(
        handles=legend_handles(SCHEME_ORDER),
        loc="outside upper center",
        ncol=6,
        columnspacing=1.1,
        handlelength=2.1,
    )
    fb.save(fig, slug, title, caption, takeaway)


def build_fig3_node_scaling(fb: FigureBuilder):
    s2_schemes = ["ours", "sharded_dagbft", "brokerchain", "monoxide"]
    configs = [("01_main_A_hi", 2, 4), ("01_scaling_S2_A", 2, 8),
               ("01_scaling_S2_A", 2, 12), ("01_scaling_S2_A", 2, 16)]
    x = np.arange(len(configs), dtype=float)
    x_labels = [f"2×{n}" for _, _, n in configs]
    jitters = np.linspace(-0.06, 0.06, len(s2_schemes))

    fig, axs = plt.subplots(1, 3, figsize=(11.5, 3.8), layout="constrained")

    # (a) Active TPS
    style_panel(axs[0], "(a) Active throughput vs. $N$")
    for i, sk in enumerate(s2_schemes):
        groups = [fb.select(suite, sk, s, n, expected_n=5) for suite, s, n in configs]
        mean, sd = fb.metric_stats("a", groups, "active_tps", "Active throughput (TPS)")
        fb.plot_scheme_line(axs[0], x, mean, sd, sk, jitter=jitters[i])
        if sk == "ours":
            ours_act = (mean, sd)
        elif sk == "sharded_dagbft":
            dag_act = (mean, sd)
    axs[0].set_xticks(x, x_labels)
    axs[0].set_xlim(-0.42, 3.42)
    axs[0].set_xlabel("Topology ($S=2$, varying $N$)")
    axs[0].set_ylabel("Active throughput (TPS)")
    axs[0].set_ylim(0, 15200)
    format_tps_axis(axs[0])
    axs[0].annotate(
        f"+47% vs.\nDAG-BFT",
        (x[-1] + jitters[0], ours_act[0][-1] + ours_act[1][-1]),
        xytext=(-10, 14), textcoords="offset points",
        ha="center", fontsize=7.6, fontweight="bold", color=SCHEME_STYLE["ours"]["color"],
        arrowprops=dict(arrowstyle="-", color=SCHEME_STYLE["ours"]["color"], lw=0.75),
    )

    # (b) Mean & P99 TCL (s)
    style_panel(axs[1], "(b) Mean & P99 latency (TCL)")
    for i, sk in enumerate(s2_schemes):
        st = SCHEME_STYLE[sk]
        groups = [fb.select(suite, sk, s, n, expected_n=5) for suite, s, n in configs]
        m_mean, m_sd = fb.metric_stats("b / mean", groups, "tcl_1s_mean_ms", "Mean TCL (s)", scale=1e-3)
        p_mean, p_sd = fb.metric_stats("b / p99", groups, "tcl_1s_p99_ms", "P99 TCL (s)", scale=1e-3)
        # Mean TCL: solid bold line with filled marker + ±1 SD (clipped >= 0)
        yerr_m_lo = np.minimum(m_sd, m_mean)
        axs[1].errorbar(
            x + jitters[i], m_mean, yerr=[yerr_m_lo, m_sd],
            color=st["color"], ls=st["ls"], lw=st["lw"],
            marker=st["marker"], ms=st["ms"],
            markeredgecolor="white", markeredgewidth=0.65,
            zorder=st["zorder"], **ERR_KW,
        )
        # P99 TCL: thin lighter line with open white-filled marker (subtle upper-only or light errorbar for DAG-BFT/Ours)
        axs[1].plot(
            x + jitters[i], p_mean,
            color=st["color"], ls=":", lw=1.25, alpha=0.82,
            marker=st["marker"], ms=4.5,
            markerfacecolor="white", markeredgecolor=st["color"], markeredgewidth=1.1,
            zorder=st["zorder"] - 1,
        )
        if sk == "sharded_dagbft":
            dag_p99 = (p_mean, p_sd)
        elif sk == "ours":
            ours_p99 = (p_mean, p_sd)

    axs[1].set_xticks(x, x_labels)
    axs[1].set_xlim(-0.38, 4.18)
    axs[1].set_xlabel("Topology ($S=2$, varying $N$)")
    axs[1].set_ylabel("Confirmation latency, TCL (s)")
    axs[1].set_ylim(0, 345)
    # Concise style legend inside panel (b) for Mean vs P99
    style_handles = [
        Line2D([], [], color=INK, ls="-", lw=2.0, marker="o", ms=5, markerfacecolor=INK, markeredgecolor="white", label="Mean TCL (±SD)"),
        Line2D([], [], color=INK, ls=":", lw=1.3, marker="o", ms=4.5, markerfacecolor="white", markeredgecolor=INK, label="P99 TCL (mean)"),
    ]
    axs[1].legend(handles=style_handles, loc="upper left", fontsize=7.4, handlelength=2.0)
    axs[1].annotate(
        f"DAG-BFT\nP99: {dag_p99[0][-1]:.0f} s",
        (x[-1] + jitters[1], dag_p99[0][-1]),
        xytext=(3.28, 272), textcoords="data",
        ha="left", va="center", fontsize=7.3, fontweight="bold", color=SCHEME_STYLE["sharded_dagbft"]["color"],
        arrowprops=dict(arrowstyle="-", color=SCHEME_STYLE["sharded_dagbft"]["color"], lw=0.75),
    )
    axs[1].annotate(
        f"Ours\nP99: {ours_p99[0][-1]:.0f} s",
        (x[-1] + jitters[0], ours_p99[0][-1]),
        xytext=(3.28, 106), textcoords="data",
        ha="left", va="center", fontsize=7.3, fontweight="bold", color=SCHEME_STYLE["ours"]["color"],
        arrowprops=dict(arrowstyle="-", color=SCHEME_STYLE["ours"]["color"], lw=0.75),
    )

    # (c) Cluster LAN Traffic (Mbit/s)
    style_panel(axs[2], "(c) Cluster LAN traffic vs. $N$")
    for i, sk in enumerate(s2_schemes):
        groups = [fb.select(suite, sk, s, n, expected_n=5) for suite, s, n in configs]
        mean, sd = fb.metric_stats("c", groups, "lan_sent_mbit_s", "Cluster LAN traffic (Mbit/s)")
        fb.plot_scheme_line(axs[2], x, mean, sd, sk, jitter=jitters[i])
        if sk == "sharded_dagbft":
            dag_lan = (mean, sd)
        elif sk == "ours":
            ours_lan = (mean, sd)
    axs[2].set_xticks(x, x_labels)
    axs[2].set_xlim(-0.42, 3.42)
    axs[2].set_xlabel("Topology ($S=2$, varying $N$)")
    axs[2].set_ylabel("Cluster LAN traffic (Mbit/s)")
    axs[2].set_ylim(0, 250)
    axs[2].annotate(
        "63.9k votes,\n10.7k pulls",
        (x[-1] + jitters[1], dag_lan[0][-1] + dag_lan[1][-1]),
        xytext=(-52, 12), textcoords="offset points",
        ha="center", fontsize=7.4, fontweight="bold", color=SCHEME_STYLE["sharded_dagbft"]["color"],
        arrowprops=dict(arrowstyle="-", color=SCHEME_STYLE["sharded_dagbft"]["color"], lw=0.75),
    )
    axs[2].annotate(
        f"−43% traffic\n({ours_lan[0][-1]:.1f} Mb/s)",
        (x[-1] + jitters[0], ours_lan[0][-1]),
        xytext=(-48, -26), textcoords="offset points",
        ha="center", fontsize=7.4, fontweight="bold", color=SCHEME_STYLE["ours"]["color"],
        arrowprops=dict(arrowstyle="-", color=SCHEME_STYLE["ours"]["color"], lw=0.75),
    )

    fig.legend(
        handles=legend_handles(s2_schemes),
        loc="outside upper center",
        ncol=4,
        columnspacing=1.5,
        handlelength=2.2,
    )
    fb.save(
        fig,
        "fig3_node_scaling_N",
        "Intra-shard replica scaling (S = 2, N ∈ {4, 8, 12, 16})",
        "Intra-shard node-count scaling in Environment A (LAN, 600,000 txs @ 20,000 tx/s, n = 5 runs per point) across "
        "four schemes. Panel (a) shows active TPS; panel (b) plots mean TCL (filled markers, ±1 SD) alongside P99 TCL "
        "(open markers, dotted lines); panel (c) reports total cluster LAN traffic. Note: Sharded-DAG-BFT's P99 SD at "
        "2×16 is ±165.6 s (omitted from dotted P99 lines for visual clarity; full mean ± SD values are in FIGURE_GUIDE.md).",
        "As N scales from 4 to 16, Sharded-DAG-BFT's vote traffic rises 14.7× per round (63,883 votes and 10,660 "
        "missing pulls per run at 2×16), pushing aggregate LAN send rate to 194.4 Mbit/s (2×12) / 183.7 Mbit/s (2×16) "
        "and P99 TCL to 255.6 s (with two of five 2×16 runs experiencing gRPC catchup timeouts). While Sharded-DAG-BFT "
        "retains higher burst steady TPS at N >= 8, DascDAG sustains +47.2% higher end-to-end active TPS (4,203 vs. "
        "2,855), 55.3% lower P99 TCL (114.2 vs. 255.6 s), and 43.0% lower LAN send rate (104.8 Mbit/s) at 2×16.",
    )


def build_fig4_lowload_and_4x8(fb: FigureBuilder):
    shards = [2, 4, 6, 8]
    x = np.arange(len(shards), dtype=float)
    x_labels = [f"{s}×4" for s in shards]
    jitters = np.linspace(-0.075, 0.075, len(SCHEME_ORDER))

    fig = plt.figure(figsize=(11.4, 3.95), layout="constrained")
    gs = fig.add_gridspec(1, 3, width_ratios=(1.18, 0.92, 0.96), wspace=0.08)
    ax_lo = style_panel(fig.add_subplot(gs[0, 0]), "(a) Low-load confirmation latency (Env A)")
    ax_tps = style_panel(fig.add_subplot(gs[0, 1]), "(b) 4×8 Active TPS")
    ax_lat = style_panel(fig.add_subplot(gs[0, 2]), "(c) 4×8 Mean & P99 TCL")

    # (a) Low-load confirmation latency using identical tcl_1s_mean_ms column across all 6 schemes
    for i, sk in enumerate(SCHEME_ORDER):
        groups = [fb.select("01_main_A_lo", sk, s, 4, expected_n=3) for s in shards]
        mean, sd = fb.metric_stats(
            "a", groups, "tcl_1s_mean_ms", "Mean confirmation latency, TCL (s)",
            scale=1e-3,
        )
        fb.plot_scheme_line(ax_lo, x, mean, sd, sk, jitter=jitters[i])
        if sk == "ours":
            ours_lo = (mean, sd)
        elif sk == "sharded_dagbft":
            dag_lo = (mean, sd)

    ax_lo.set_xticks(x, x_labels)
    ax_lo.set_xlim(-0.42, 3.42)
    ax_lo.set_xlabel("Topology (Shards × Replicas)")
    ax_lo.set_ylabel("Mean confirmation latency, TCL (s)")
    ax_lo.set_ylim(0, 11.8)
    ax_lo.annotate(
        f"Ours: {ours_lo[0][-1]:.2f} s",
        (x[-1] + jitters[0], ours_lo[0][-1] + ours_lo[1][-1]),
        xytext=(-10, 12), textcoords="offset points",
        ha="center", fontsize=7.4, fontweight="bold", color=SCHEME_STYLE["ours"]["color"],
        arrowprops=dict(arrowstyle="-", color=SCHEME_STYLE["ours"]["color"], lw=0.75),
    )
    ax_lo.annotate(
        f"DAG-BFT: {dag_lo[0][-1]:.2f} s",
        (x[-1] + jitters[1], dag_lo[0][-1]),
        xytext=(-44, 6), textcoords="offset points",
        ha="center", fontsize=7.4, fontweight="bold", color=SCHEME_STYLE["sharded_dagbft"]["color"],
    )

    # (b) & (c) 4x8 (32-node, N=8) High-Load 6-Scheme Horizontal Comparison
    y = np.arange(len(SCHEME_ORDER), dtype=float)
    short_labels = [SCHEME_STYLE[sk]["short"] for sk in SCHEME_ORDER]
    colors = [SCHEME_STYLE[sk]["color"] for sk in SCHEME_ORDER]
    hatches = [SCHEME_STYLE[sk]["hatch"] for sk in SCHEME_ORDER]

    groups_4x8 = [fb.select("01_main_A_hi", sk, 4, 8, expected_n=5) for sk in SCHEME_ORDER]
    act_m, act_s = fb.metric_stats("b", groups_4x8, "active_tps", "Active throughput (TPS)")
    tcl_m, tcl_s = fb.metric_stats("c / mean", groups_4x8, "tcl_1s_mean_ms", "Mean TCL (s)", scale=1e-3)
    p99_m, p99_s = fb.metric_stats("c / p99", groups_4x8, "tcl_1s_p99_ms", "P99 TCL (s)", scale=1e-3)

    # Panel (b): Active TPS horizontal bars
    ax_tps.grid(False, axis="y")
    ax_tps.grid(True, axis="x", color=GRID_COLOR, ls="--", lw=0.75, zorder=0)
    bars = ax_tps.barh(
        y, act_m, xerr=act_s, height=0.60, color=colors,
        edgecolor="white", linewidth=0.7, error_kw=ERR_KW, ecolor=INK, zorder=3,
    )
    for bar, h in zip(bars, hatches):
        if h:
            bar.set_hatch(h)
    ax_tps.set_yticks(y, short_labels)
    ax_tps.invert_yaxis()
    ax_tps.set_xlabel("Active TPS (4×8, $N=8$)")
    ax_tps.set_xlim(0, 16200)
    ax_tps.xaxis.set_major_locator(MaxNLocator(nbins=4))
    ax_tps.xaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
    for yi, (m, s) in enumerate(zip(act_m, act_s)):
        ax_tps.annotate(
            f"{m:,.0f}",
            (m + s, yi), xytext=(4, 0), textcoords="offset points",
            va="center", ha="left", fontsize=7.5,
            fontweight="bold" if yi == 0 else "normal",
            color=colors[yi] if yi in (0, 1) else INK,
        )

    # Panel (c): Mean & P99 TCL grouped horizontal bars (sharing scheme order)
    ax_lat.grid(False, axis="y")
    ax_lat.grid(True, axis="x", color=GRID_COLOR, ls="--", lw=0.75, zorder=0)
    bh = 0.34
    ax_lat.barh(
        y - bh / 2, tcl_m, xerr=tcl_s, height=bh, color=colors,
        edgecolor="white", linewidth=0.6, error_kw=ERR_KW, ecolor=INK, zorder=3, label="Mean TCL",
    )
    ax_lat.barh(
        y + bh / 2, p99_m, xerr=p99_s, height=bh, color=colors, alpha=0.38,
        edgecolor=colors, linewidth=0.8, hatch="///", error_kw=ERR_KW, ecolor=INK, zorder=3, label="P99 TCL",
    )
    ax_lat.set_yticks(y, [])
    ax_lat.invert_yaxis()
    ax_lat.set_xlabel("Confirmation latency, TCL (s)")
    ax_lat.set_xlim(0, 218)
    ax_lat.xaxis.set_major_locator(MaxNLocator(nbins=4))
    for yi, (mm, ms, pm, ps) in enumerate(zip(tcl_m, tcl_s, p99_m, p99_s)):
        ax_lat.annotate(
            f"{mm:.1f}", (mm + ms, yi - bh / 2), xytext=(3, 0),
            textcoords="offset points", va="center", ha="left", fontsize=7.0, color=INK,
        )
        ax_lat.annotate(
            f"{pm:.0f}", (pm + ps, yi + bh / 2), xytext=(3, 0),
            textcoords="offset points", va="center", ha="left", fontsize=7.0, color=INK,
        )
    lat_handles = [
        Patch(facecolor="#475569", edgecolor="white", label="Mean TCL"),
        Patch(facecolor="#475569", alpha=0.35, edgecolor="#475569", hatch="///", label="P99 TCL"),
    ]
    ax_lat.legend(handles=lat_handles, loc="upper right", fontsize=7.4)

    fig.legend(
        handles=legend_handles(SCHEME_ORDER),
        loc="outside upper center",
        ncol=6,
        columnspacing=1.05,
        handlelength=2.0,
    )
    fb.save(
        fig,
        "fig4_lowload_and_4x8",
        "Low-load confirmation latency and 4×8 (32-node) high-load comparison",
        "Panel (a) compares low-load mean confirmation latency in Environment A (20,000 txs @ 1,000 tx/s, n = 3) "
        "using the identical 1 s supervisor clock (tcl_1s_mean_ms) across all six schemes. Panels (b)–(c) compare "
        "all six schemes at 4×8 (32 nodes, N = 8, high load, n = 5) on identical active_tps, tcl_1s_mean_ms, and "
        "tcl_1s_p99_ms columns. Error bars denote ±1 sample SD.",
        "Under unified low-load TCL, unsaturated PBFT shards commit in 3.93–5.71 s while DascDAG's d-depth confirmation "
        "adds modest buffering (4.97–6.61 s) and reduces latency by 17–33% relative to Sharded-DAG-BFT for 4–8 shards "
        "(6.10–6.61 s vs. 7.58–9.90 s). At 4×8 high load, DascDAG achieves 2.13–2.59× the active TPS of all four PBFT "
        "baselines with tight variance (SD 466 TPS), whereas Sharded-DAG-BFT reaches higher mean active TPS (9,669) "
        "with wider dispersion (SD 3,432 TPS; P99 SD 26.1 s vs. 2.6 s).",
    )


def build_fig5_ablation(fb: FigureBuilder):
    fig = plt.figure(figsize=(9.8, 4.2), layout="constrained")
    gs = fig.add_gridspec(2, 2, width_ratios=(1.22, 1.0))
    ax_a = style_panel(fig.add_subplot(gs[:, 0]), "(a) Systems optimization ablation (8×4, Env A)")
    ax_b1 = style_panel(fig.add_subplot(gs[0, 1]), "(b) Propagation & owner packing")
    ax_b2 = style_panel(fig.add_subplot(gs[1, 1]), "")

    ablations = [
        ("Full system", fb.select("01_main_A_hi", "ours", 8, 4, expected_n=5)),
        ("w/o outbox split", fb.select("03_opt_ablation_planA", "ours", 8, 4, variant="off_split", expected_n=3)),
        ("w/o compact cross", fb.select("03_opt_ablation_planA", "ours", 8, 4, variant="off_compact", expected_n=3)),
        ("w/o forward gzip", fb.select("03_opt_ablation_planA", "ours", 8, 4, variant="off_forward", expected_n=3)),
        ("w/o all 3 codecs", fb.select("03_opt_ablation_planA", "ours", 8, 4, variant="off_all_codec", expected_n=3)),
        ("w/o root-cap scaling", fb.select("03_opt_ablation_planA", "ours", 8, 4, variant="off_root_limit", expected_n=3)),
    ]
    mean, sd = fb.metric_stats("a", [g for _, g in ablations], "steady_tps", "Steady-state throughput (TPS)")
    order = np.argsort(mean)[::-1]
    bar_colors = [
        SCHEME_STYLE["ours"]["color"] if i == 0
        else "#CC79A7" if i == 4
        else "#64748B"
        for i in order
    ]
    y = np.arange(len(order))
    ax_a.barh(
        y, mean[order], xerr=sd[order], height=0.60, color=bar_colors,
        edgecolor="white", linewidth=0.7, error_kw=ERR_KW, ecolor=INK, zorder=3,
    )
    ax_a.set_yticks(y, [ablations[i][0] for i in order])
    ax_a.invert_yaxis()
    ax_a.set_xlabel("Steady-state throughput (TPS)")
    ax_a.xaxis.set_major_locator(MaxNLocator(nbins=5))
    ax_a.xaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
    ax_a.grid(False, axis="y")
    ax_a.grid(True, axis="x", color=GRID_COLOR, ls="--", lw=0.75, zorder=0)

    # Vertical reference lines: Sharded-DAG-BFT, fastest PBFT (ShardCutter-FTL), Monoxide
    refs = []
    for sk, rlabel in [
        ("sharded_dagbft", "Sharded-DAG-BFT"),
        ("shardcutter_ftl", "Fastest PBFT (ShardCutter)"),
        ("monoxide", "Monoxide"),
    ]:
        rm, _ = fb.metric_stats("a / ref", [fb.select("01_main_A_hi", sk, 8, 4, expected_n=5)], "steady_tps", "Steady-state throughput (TPS)")
        refs.append((sk, rlabel, float(rm[0])))
        ax_a.axvline(rm[0], color=SCHEME_STYLE[sk]["color"], ls=SCHEME_STYLE[sk]["ls"], lw=1.45, zorder=4)

    codec_vs_pbft = mean[4] / refs[1][2]
    for pos, idx in enumerate(order):
        txt = f"{mean[idx]:,.0f}"
        if idx == 4:
            txt += f" ({codec_vs_pbft:.2f}× PBFT)"
        ax_a.annotate(
            txt,
            (mean[idx] + sd[idx], pos),
            xytext=(5, 0), textcoords="offset points",
            va="center", ha="left", fontsize=7.6,
            fontweight="bold" if idx in (0, 4) else "normal",
            color=SCHEME_STYLE["ours"]["color"] if idx == 0 else "#9D174D" if idx == 4 else INK,
        )
    ax_a.set_xlim(0, 26500)
    ref_handles = [
        Line2D([], [], color=SCHEME_STYLE[sk]["color"], ls=SCHEME_STYLE[sk]["ls"], lw=1.5,
               label=f"{lbl} ({val:,.0f})")
        for sk, lbl, val in refs
    ]
    ax_a.legend(handles=ref_handles, loc="lower left", bbox_to_anchor=(-0.02, -0.39), ncol=1, fontsize=7.6)

    # (b) Propagation & D6 packing across 4x4, 8x4, 4x8
    topos = [(4, 4, "routing_forced"), (8, 4, "routing_forced"), (4, 8, "flood")]
    routing_groups = [
        [fb.select("01_main_A_hi", "ours", s, n, expected_n=5) for s, n, _ in topos],
        [fb.select("03_routing_d6_A", "ours", s, n, variant=opp, expected_n=3) for s, n, opp in topos],
        [fb.select("03_routing_d6_A", "ours", s, n, variant="flood_packing", expected_n=3) for s, n, _ in topos],
    ]
    r_styles = [
        (SCHEME_STYLE["ours"]["color"], "", "Default adaptive"),
        ("#64748B", "///", "Forced opposite"),
        ("#009E73", "...", "Flood + owner packing"),
    ]
    xb = np.arange(len(topos))
    bw = 0.25
    b_handles = []
    for ax_p, col, ylabel, pid in [
        (ax_b1, "steady_tps", "Steady TPS", "b / tps"),
        (ax_b2, "app_sent_kb_per_tx", "App traffic (KiB/tx)", "b / traffic"),
    ]:
        h_list = []
        for i, (grp, (colr, hatch, lbl)) in enumerate(zip(routing_groups, r_styles)):
            m, s = fb.metric_stats(pid, grp, col, ylabel)
            bars = ax_p.bar(
                xb + (i - 1) * bw, m, yerr=s, width=bw * 0.92,
                color=colr, hatch=hatch, edgecolor="white", linewidth=0.65,
                error_kw=ERR_KW, ecolor=INK, zorder=3, label=lbl,
            )
            h_list.append(bars)
        b_handles = h_list
        ax_p.set_xticks(xb, ["4×4", "8×4", "4×8"])
        ax_p.set_xlim(-0.48, 2.48)
        ax_p.set_ylabel(ylabel)
        ax_p.set_ylim(bottom=0)
        if col == "steady_tps":
            format_tps_axis(ax_p)
            ax_p.set_ylim(0, 22500)
            ax_p.tick_params(axis="x", labelbottom=False)
        else:
            ax_p.set_ylim(0, 3.35)
            ax_p.set_xlabel("Topology (Shards × Replicas)")

    fig.legend(
        handles=[Patch(facecolor=c, hatch=h, edgecolor="white", label=l) for c, h, l in r_styles],
        loc="outside upper center",
        ncol=3,
        columnspacing=1.6,
    )
    fb.save(
        fig,
        "fig5_ablation",
        "Systems optimization and propagation/owner-packing ablations",
        "Panel (a) shows targeted systems-optimization ablations on steady-state throughput at 8×4 in Environment A "
        "(default and baselines n = 5; ablation interventions n = 3), with vertical reference lines for Sharded-DAG-BFT "
        "(16,050 TPS), ShardCutter-FTL (6,082 TPS), and Monoxide (5,663 TPS). Panel (b) compares adaptive propagation "
        "(flood for N < 8, routing for N ≥ 8) against forced opposite propagation and flood + owner packing on steady TPS "
        "(top) and per-tx application traffic in KiB/tx (bottom). Error bars denote ±1 sample SD.",
        f"Even with all three wire codecs disabled, DascDAG retains 13,390 steady TPS ({codec_vs_pbft:.2f}× ShardCutter-FTL), "
        "showing that the primary gain over PBFT baselines does not depend on wire compression alone. Forward gzip and "
        "root-cap scaling lift throughput from 11,045–15,190 TPS to 18,324 TPS. At 4×8, forced flood boosts steady TPS "
        "from 5,902 to 10,593 while cutting application traffic from 2.75 to 2.25 KiB/tx.",
    )


def build_fig6_depth_epoch(fb: FigureBuilder):
    fig, axs = plt.subplots(1, 2, figsize=(8.8, 3.5), layout="constrained")
    specs = [
        (axs[0], "a", "(a) Confirmation depth $d$", [3, 5, 7, 13], ["d3", "main", "d7", "d13"], "Confirmation depth $d$"),
        (axs[1], "b", "(b) Committee epoch length $E$", [3, 5, 10], ["d5_epoch3", "main", "d5_epoch10"], "Committee epoch length $E$"),
    ]

    bar_color = SCHEME_STYLE["ours"]["color"]
    line_color = SCHEME_STYLE["sharded_dagbft"]["color"]

    for ax, pid, ptitle, levels, variants, xlabel in specs:
        style_panel(ax, ptitle)
        x = np.arange(len(levels), dtype=float)
        ax.axvspan(0.66, 1.34, color=SHADE_BLUE, zorder=0)
        hi_groups, lo_groups = [], []
        for var in variants:
            if var == "main":
                hi_groups.append(fb.select("01_main_A_hi", "ours", 4, 4, expected_n=5))
                lo_groups.append(fb.select("01_main_A_lo", "ours", 4, 4, expected_n=3))
            else:
                hi_groups.append(fb.select("02_depth_epoch_A", "ours", 4, 4, variant=var, load="hi", expected_n=3))
                lo_groups.append(fb.select("02_depth_epoch_A", "ours", 4, 4, variant=var, load="lo", expected_n=3))
        tps_m, tps_s = fb.metric_stats(f"{pid} / hi", hi_groups, "steady_tps", "High-load steady TPS")
        lat_m, lat_s = fb.metric_stats(f"{pid} / lo", lo_groups, "confirm_bftdest_ms", "Low-load dest.-inclusion latency (s)", dest_finality=True)

        ax.bar(
            x, tps_m, yerr=tps_s, width=0.46, color=bar_color, alpha=0.88,
            edgecolor="white", linewidth=0.7, error_kw=ERR_KW, ecolor=INK, zorder=3,
        )
        ax.set_xticks(x, [str(v) for v in levels])
        ax.set_xlim(-0.52, len(levels) - 0.48)
        ax.set_xlabel(xlabel)
        ax.set_ylabel("High-load steady TPS", color=bar_color)
        ax.tick_params(axis="y", colors=bar_color)
        ax.set_ylim(0, 21500)
        format_tps_axis(ax)

        ax_r = ax.twinx()
        ax_r.spines["top"].set_visible(False)
        ax_r.spines["left"].set_visible(False)
        ax_r.spines["right"].set_color(line_color)
        ax_r.tick_params(axis="y", colors=line_color, length=3.2, width=0.75)
        ax_r.yaxis.set_major_locator(MaxNLocator(nbins=5))
        ax_r.patch.set_visible(False)
        ax_r.errorbar(
            x, lat_m, yerr=lat_s, color=line_color, ls="--", lw=2.0,
            marker="D", ms=5.4, markeredgecolor="white", markeredgewidth=0.65,
            zorder=8, **ERR_KW,
        )
        ax_r.set_ylabel("Low-load dest. inclusion (s)", color=line_color)
        ax_r.set_ylim(0, 10.5 if pid == "a" else 6.0)
        ax.text(1.0, 20600, "Default", ha="center", va="top", fontsize=7.5, color=bar_color, fontweight="bold")

    handles = [
        Patch(facecolor=bar_color, alpha=0.88, edgecolor="white", label="High-load steady TPS (left axis)"),
        Line2D([], [], color=line_color, ls="--", lw=2.0, marker="D", ms=5.4,
               markeredgecolor="white", markeredgewidth=0.65, label="Low-load dest. inclusion (right axis)"),
    ]
    fig.legend(handles=handles, loc="outside upper center", ncol=2, columnspacing=1.8)
    fb.save(
        fig,
        "fig6_depth_epoch_sensitivity",
        "GHOSTDAG confirmation depth and committee epoch sensitivity",
        "Sensitivity of DascDAG at 4×4 in Environment A to GHOSTDAG confirmation depth d ∈ {3, 5, 7, 13} "
        "and committee epoch length E ∈ {3, 5, 10}. Shaded columns highlight the default (d = 5, E = 5; high-load n = 5, "
        "all other points n = 3). Right-axis latency reports destination-inclusion latency (confirm_bftdest_ms; both "
        "confirm_bftdest_ms and tcl_1s_mean_ms are listed in FIGURE_GUIDE.md). Error bars denote ±1 sample SD.",
        "Increasing confirmation depth d monotonically raises low-load destination-inclusion latency (3.64 s at d = 3 to "
        "7.74 s at d = 13; tcl_1s: 5.44 to 12.37 s) while throughput remains within 16.3k–16.9k TPS across d ∈ {3, 5, 7} "
        "before dropping to 12,990 TPS at d = 13. Both throughput and latency remain flat across E ∈ {3, 5, 10}.",
    )


def build_fig7_security(fb: FigureBuilder):
    fig, (ax_a, ax_b) = plt.subplots(1, 2, figsize=(9.2, 3.7), layout="constrained")
    style_panel(ax_a, "(a) Latency & throughput under faults")
    style_panel(ax_b, "(b) Completion rate & view-change recovery")

    faults = [
        fb.select("01_main_A_lo", "ours", 4, 4, expected_n=3),
        fb.select("04_security_A", "ours", 4, 4, variant="equivocate1", expected_n=3),
        fb.select("04_security_A", "ours", 4, 4, variant="silent1", expected_n=3),
        fb.select("04_security_A", "ours", 4, 4, variant="spike250", expected_n=3),
    ]
    x = np.arange(4, dtype=float)
    labels = ["Normal\nbaseline", "Equivoc.\n(1 org)", "Silent\nprimary", "250 ms\ndelay spike"]

    bar_color = SCHEME_STYLE["ours"]["color"]
    line_color = SCHEME_STYLE["sharded_dagbft"]["color"]

    # Panel (a): Left bars = destination-inclusion latency; Right line = steady TPS
    lat_m, lat_s = fb.metric_stats("a", faults, "confirm_bftdest_ms", "Dest.-inclusion latency (s)", dest_finality=True)
    tps_m, tps_s = fb.metric_stats("a", faults, "steady_tps", "Steady-state throughput (TPS)")

    ax_a.bar(
        x, lat_m, yerr=lat_s, width=0.48, color=bar_color, alpha=0.88,
        edgecolor="white", linewidth=0.7, error_kw=ERR_KW, ecolor=INK, zorder=3,
    )
    ax_a.set_ylabel("Dest.-inclusion latency (s)", color=bar_color)
    ax_a.tick_params(axis="y", colors=bar_color)
    ax_a.set_ylim(0, 7.8)
    for xi, (m, s) in enumerate(zip(lat_m, lat_s)):
        ax_a.text(
            xi, 1.85, f"{m:.2f} s",
            ha="center", va="center", fontsize=7.6, color="white", fontweight="bold", zorder=5,
        )

    ax_ar = ax_a.twinx()
    ax_ar.spines["top"].set_visible(False)
    ax_ar.spines["left"].set_visible(False)
    ax_ar.spines["right"].set_color(line_color)
    ax_ar.tick_params(axis="y", colors=line_color, length=3.2, width=0.75)
    ax_ar.yaxis.set_major_locator(MaxNLocator(nbins=5))
    ax_ar.patch.set_visible(False)
    ax_ar.errorbar(
        x, tps_m, yerr=tps_s, color=line_color, ls="--", lw=2.0,
        marker="D", ms=5.4, markeredgecolor="white", markeredgewidth=0.65,
        zorder=8, **ERR_KW,
    )
    ax_ar.set_ylabel("Steady-state throughput (TPS)", color=line_color)
    ax_ar.set_ylim(0, 1650)
    format_tps_axis(ax_ar)

    # Panel (b): Left bars = end-to-end completion rate (%); Right line = committee view changes
    rate_m, rate_s = fb.metric_stats("b", faults, "commit_rate", "Completed transactions (%)")
    vc_m, vc_s = fb.metric_stats("b", faults, "committee_view_changes", "Committee view changes")

    ax_b.bar(
        x, rate_m, yerr=rate_s, width=0.48, color=bar_color, alpha=0.88,
        edgecolor="white", linewidth=0.7, error_kw=ERR_KW, ecolor=INK, zorder=3,
    )
    ax_b.set_ylabel("Completed transactions (%)", color=bar_color)
    ax_b.tick_params(axis="y", colors=bar_color)
    ax_b.yaxis.set_major_formatter(PercentFormatter(xmax=100, decimals=0))
    ax_b.set_yticks([0, 25, 50, 75, 100])
    ax_b.set_ylim(0, 128)
    for xi, (m, s) in enumerate(zip(rate_m, rate_s)):
        ax_b.annotate(
            f"{m:.1f}%", (xi, m + s), xytext=(0, 4), textcoords="offset points",
            ha="center", va="bottom", fontsize=7.5, color=bar_color, fontweight="bold",
        )

    ax_br = ax_b.twinx()
    ax_br.spines["top"].set_visible(False)
    ax_br.spines["left"].set_visible(False)
    ax_br.spines["right"].set_color(line_color)
    ax_br.tick_params(axis="y", colors=line_color, length=3.2, width=0.75)
    ax_br.patch.set_visible(False)
    ax_br.errorbar(
        x, vc_m, yerr=vc_s, color=line_color, ls="--", lw=2.0,
        marker="D", ms=5.4, markeredgecolor="white", markeredgewidth=0.65,
        zorder=8, **ERR_KW,
    )
    ax_br.set_ylabel("Committee view changes", color=line_color)
    ax_br.set_ylim(-0.35, 4.6)
    ax_br.set_yticks([0, 1, 2, 3, 4])

    revoked = sorted({r["revoked_orgs"] for r in faults[1] if r["revoked_orgs"]})
    ax_b.text(0.98, 0.97, f"{', '.join(revoked)} revoked (1,893 halted)", transform=ax_b.transAxes,
              ha="right", va="top", fontsize=7.4, fontweight="bold", color=ACCENT_RED)

    for ax in (ax_a, ax_b):
        ax.set_xticks(x, labels)
        ax.set_xlim(-0.55, 3.55)

    handles = [
        Patch(facecolor=bar_color, alpha=0.88, edgecolor="white", label="Left axis (bars): Latency / Completion rate"),
        Line2D([], [], color=line_color, ls="--", lw=2.0, marker="D", ms=5.4,
               markeredgecolor="white", markeredgewidth=0.65, label="Right axis (line): Steady TPS / View changes"),
    ]
    fig.legend(handles=handles, loc="outside upper center", ncol=2, columnspacing=1.6)
    fb.save(
        fig,
        "fig7_security_resilience",
        "Security and fault-tolerance evaluation under Byzantine and network faults",
        "Fault-tolerance evaluation of DascDAG at 4×4 in Environment A under low load (20,000 txs @ 1,000 tx/s, "
        "n = 3 per scenario). Panel (a) plots destination-inclusion latency (confirm_bftdest_ms, bars) and steady TPS (line); "
        "panel (b) plots end-to-end completion rate (bars) and committee view changes (line). Error bars denote ±1 sample SD.",
        "Under 1-org leader equivocation, DascDAG revokes org-0 with 1 view change (18,107/20,000 = 90.54% end-to-end "
        "completed transactions [4,904 intra-shard + 13,203 Relay-2 credits], 4.51 s destination-inclusion / 6.59 s TCL "
        "on completed transactions; 1,893 unmatched source debits encompassing both in-flight and post-revocation submissions "
        "had destination credits halted). Under silent epoch primaries and 250 ms delay spikes (t = 10 s for 10 s), the "
        "committee maintains 100.0% completion with 3 (across three epochs) and 0 view changes, respectively.",
    )


def check_equivocation(rows):
    """The plotted completion rate must equal the per-transaction reconciliation."""
    with EQUIVOCATION.open(newline="", encoding="utf-8") as f:
        audit = sorted(r["unique_e2e_committed"] for r in csv.DictReader(f))
    table = sorted(r["unique_e2e_committed"] for r in rows if r["variant"] == "equivocate1")
    if audit != table:
        raise SystemExit(f"equivocation completions differ: audit {audit}, table {table}")


def main():
    global OUTPUT
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out-dir", type=Path, default=OUTPUT)
    OUTPUT = ap.parse_args().out_dir
    with SOURCE.open(newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 429, f"Expected 429 merged rows, got {len(rows)}"
    check_equivocation(rows)
    OUTPUT.mkdir(parents=True, exist_ok=True)
    fb = FigureBuilder(rows)

    # Fig 1: LAN Shard Scaling
    build_shard_scaling_3panel(
        fb, "01_main_A_hi", "fig1_lan_shard_scaling",
        "Shard scaling on the three-host LAN (Environment A, 6 schemes)",
        "Environment A three-host LAN", n_runs=5, is_wan=False,
    )
    # Fig 2: WAN 20 Mbps Scaling
    build_shard_scaling_3panel(
        fb, "01_main_B_hi", "fig2_wan_20mbps_scaling",
        "Shard scaling on the constrained WAN (Environment B, 6 schemes)",
        "Environment B constrained WAN", n_runs=3, is_wan=True,
    )
    # Fig 3: Node Scaling N
    build_fig3_node_scaling(fb)
    # Fig 4: Low-load & 4x8
    build_fig4_lowload_and_4x8(fb)
    # Fig 5: Ablation
    build_fig5_ablation(fb)
    # Fig 6: Depth & Epoch Sensitivity
    build_fig6_depth_epoch(fb)
    # Fig 7: Security Resilience
    build_fig7_security(fb)

    fb.write_guide()
    print(f"SUCCESS: Generated {len(fb.entries)} figures (PDF + 300 DPI PNG) and FIGURE_GUIDE.md in {OUTPUT}")


if __name__ == "__main__":
    main()
