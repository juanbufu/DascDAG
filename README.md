# DascDAG: reproducibility package

Source code, processed data and analysis scripts for

> **DascDAG: A Dual-Layer Architecture for Sharded Consortium Blockchains with GHOSTDAG Ordering**
> Xingjian Tian, Nur Haliza Binti Abdul Wahab, Jiageng Chen, Chunhua Su, Qianhong Wu, Weizhi Meng
> Under review at *Future Generation Computer Systems*

DascDAG orders blocks inside each shard with GHOSTDAG and uses an elected PBFT committee for cross-shard
authorization, epoch anchoring and organization revocation. This package lets a reader

- recompute every number in Tables 6 and 7 and redraw Figures 5–11 (the seven evaluation figures) on a laptop in a few minutes;
- build and test the prototype and all five baselines from one Go code base;
- rerun the 429 experiments on a three-host cluster.

## Quick verification (about 5 minutes, no cluster)

Requires Go 1.25.7 or later and Python 3.11 or later, on any OS that Go and matplotlib support. Checked on macOS (Apple M5)
with Go 1.27.5 and Python 3.11.0. Allow about 1 GB of disk space for Go modules and the build cache.
For the local smoke test, budget 8 GB of RAM and 5 GB of free disk space including the build cache.
These are planning estimates, not measured minima.

```sh
# 1. Build everything and test the protocol core
go build ./...
go test ./consensus/xdag/... -skip TestCrossBatchReferences
go test ./consensus/xdag -run TestCrossBatchReferences   # known to fail intermittently, see "Known limitations"

# 2. Recompute the paper's numbers (standard library only)
python3 scripts/verify_paper_tables.py

# 3. Redraw the seven evaluation figures into outputs/figures/
python3 -m venv .venv && . .venv/bin/activate
python3 -m pip install -r requirements.txt   # exact versions
python3 scripts/plot_fgcs_figures.py
```

Step 1 spends most of its time in `consensus/xdag` (about 3 minutes), which runs real multi-node clusters in process.
Step 2 ends with `460/460 paper values reproduced` and exits non-zero on any mismatch.
Step 3 also writes `FIGURE_GUIDE.md`, which lists every plotted mean and standard deviation.

Optional checks:

```sh
(cd data && shasum -a 256 -c SHA256SUMS.txt)   # data files are intact
python3 scripts/derive_columns.py   # the derived columns agree with the reconciliation table
scripts/local_smoke.sh              # a live 4x4 DascDAG network on localhost, about 1 minute
```

## Tables and figures

`verify` is `python3 scripts/verify_paper_tables.py`; `plot` is `python3 scripts/plot_fgcs_figures.py`.
Both read `data/merged_429_runs.csv` and `data/audits/equivocation_reconciliation.csv`.
Figure files are written to `outputs/figures/` as PDF and PNG.

| Paper | Content | Command | Output |
|---|---|---|---|
| Table 5 | run counts per batch and commit | `verify` | terminal |
| Table 6 | high-load summary, Environments A and B | `verify` | terminal; `--write` updates `data/audits/table6_high_load.csv` |
| Table 7 | low-load latency | `verify` | terminal; `--write` updates `data/audits/table7_low_load.csv` |
| Figure 5 | LAN shard scaling | `plot` | `fig1_lan_shard_scaling` |
| Figure 6 | WAN shard scaling | `plot` | `fig2_wan_20mbps_scaling` |
| Figure 7 | node scaling, *N* = 4 to 16 | `plot` | `fig3_node_scaling_N` |
| Figure 8 | low-load latency and 4×8 | `plot` | `fig4_lowload_and_4x8` |
| Figure 9 | ablations | `plot` | `fig5_ablation` |
| Figure 10 | depth and epoch sensitivity | `plot` | `fig6_depth_epoch_sensitivity` |
| Figure 11 | fault resilience | `plot` | `fig7_security_resilience` |
| Section 6 text | ratios, percentages, equivocation accounting | `verify` | terminal |

Tables 1–4 and Figures 1–4 are conceptual and have no data. Recomputed values are deterministic and must match the paper at its
printed precision. Rerunning the experiments themselves gives different absolute numbers.

## Repository layout

```
cmd/            entry points: consensusnode, supervisor, txinjector, measurereplay
consensus/
  xdag/         DascDAG: GHOSTDAG shards, root committee, election, cross-shard relay
  dagbft/       Sharded-DAG-BFT baseline
  pbft/         PBFT engine of Monoxide, BrokerChain, CLPA-Relay and ShardCutter-FTL
pkg/ supervisor/ config/    BlockEmulator-X platform code with our extensions
configs/        host template and sample node configurations
data/
  merged_429_runs.csv       one row per run: 60 archived columns and 3 derived columns
  SHA256SUMS.txt            checksums of the data files
  audits/                   integrity and reconciliation tables, per-configuration means and SDs
experiments/    single-host and three-host experiment harness, with fixture tests
scripts/        table verification, figures, data derivation, smoke test, formal run list
docs/baselines/ design notes for the CLPA-Relay, ShardCutter-FTL and Sharded-DAG-BFT ports
PROVENANCE.md   which commit, binary and batch produced each run, and how runs were accepted
```

Scheme names in the code and data:

| Paper | `consensus_type` | `scheme_key` in the data |
|---|---|---|
| DascDAG | `dual_ghostdag_relay` | `ours` |
| Sharded-DAG-BFT | `sharded_dagbft` | `sharded_dagbft` |
| CLPA-Relay | `clpa_relay` | `clpa_relay` |
| ShardCutter-FTL | `shardcutter_ftl` | `shardcutter_ftl` |
| BrokerChain | `clpa_broker` | `brokerchain` |
| Monoxide | `static_relay` | `monoxide` |

The archived `scheme_label` column shows DascDAG under its working title, `ShardingGhostDAG (Ours)`; the archived
columns are left as recorded. The code base also contains a DAGKNIGHT ordering engine, which the paper does not evaluate.

## Metric and accounting notes

**Latency.** Two latency columns must not be mixed:

- `tcl_1s_*` is the supervisor-side time from transaction creation to the terminal commit (intra-shard commit or
  destination-shard Relay-2 commit) at 1 s resolution. It is recorded identically for all six schemes, and every
  cross-scheme latency comparison in the paper uses it.
- `confirm_bftdest_ms` for DascDAG combines the 1 s intra-shard confirmation time with the moment an authorized cross-shard
  credit first enters a destination block, *before* that block reaches depth *d*. It is shorter than `tcl_1s`
  and is used only for DascDAG's own sensitivity and fault results.

**Throughput.** `steady_tps` counts commits between t = 10 s and the end of injection. `active_tps` divides all completed
transactions by the time from first creation to last commit, so it includes tail drain.

**Completion.** Three columns were added to the archived table (`scripts/derive_columns.py`):

| Column | Definition | 426 runs | 3 equivocation runs |
|---|---|---:|---:|
| `unique_e2e_committed` | distinct transactions that reached their terminal commit | = `tx_number` | 18,107 |
| `unique_e2e_completion_rate` | `unique_e2e_committed / tx_number` | 1 | 0.90535 |
| `unmatched_relay1_debits` | source debits without a destination credit | 0 | 1,893 |

The original `committed` column reads **19,054** in the three equivocation runs. It is a legacy tally that counts each
relay stage as half a transaction: 4,904 + (15,096 + 13,203) / 2 = 19,053.5. Only 4,904 intra-shard transfers and 13,203
Relay-2 credits completed, that is 18,107 of 20,000 (90.54 % in the paper). Use `unique_e2e_committed` for completion.
In those runs `cross`, `ctx_ratio`, `steady_tps` and `active_tps` keep their archived values.

**Outside the 429 runs.** The paper's Discussion mentions a single-run exploratory probe that offloads traffic from the
coordinator `n0`. It is not part of the 429 runs, no table or figure uses it, and neither its code nor its data is included.

**Values that need raw logs.** Some quantities in the text come from per-node logs and cannot be recomputed from this
package: block-propagation percentiles, the same-host share of shaped traffic, counts of gRPC timeouts, and committee
authorization latency. The raw archive is about 60 GB and is not included.

## Cluster reproduction

### Environment

- Three hosts on one LAN. The paper used one MacBook Pro (M5) and two Mac mini (M4) hosts over Wi-Fi.
- For a full rerun, budget 16 GB of RAM per host and 20 GB of free disk space per worker.
  Allow 100 GB free on host 0 for the roughly 60 GB archive and working files, plus space for the dataset.
  These are planning estimates. Monitor free space if retaining additional runs.
- Go 1.25.7 or later (the archived binaries were built with Go 1.27.5) on host 0, and Python 3.11 or later on all hosts.
- Key-based SSH from host 0 to the other hosts, and TCP ports 47000–48999 open between them.
- The harness targets macOS on Apple silicon: it cross-builds `darwin/arm64` binaries and calls `caffeinate`,
  `memory_pressure` and BSD `netstat`/`stat`. Other systems need changes in `experiments/run_cluster.py`.
  The Go code itself is portable.

Historical filenames such as `experiments/p6_report.py` and suite names containing `planA` preserve
the original experiment labels. See [batch history](PROVENANCE.md#batches-and-commits) for their meanings.

### Dataset preparation

The workload replays the first Ethereum transfers of the public XBlock-ETH *Block Transaction* data set, the one
supported by BlockEmulator:

1. Download `0to999999_BlockTransaction` from <https://xblock.pro/xblock-eth.html>. See also the
   [BlockEmulator](https://github.com/HuangLab-SYSU/block-emulator) documentation.
2. Extract it to `dataset/0to999999_BlockTransaction.csv`, or set `DASCDAG_TX_CSV` to its location.
3. Our copy has 1,674,262 data rows, 419,051,301 bytes and SHA-256
   `316d3a90416b0f5b478353d5ceb708dceccc9a4057e745c35ceb4da5926c23ba`.

The reader (`supervisor/txsource/csvsource`) skips the header and uses these zero-based columns: 3 `from`, 4 `to`,
5 `toCreate`, 6 `fromIsContract`, 7 `toIsContract`, 8 `value` (wei), 12 `callingFunction`. Contract-related rows and
self-transfers are skipped. The data set is not redistributed here; its use is governed by the terms of XBlock.

### Configuration

```sh
cp configs/hosts.example.json configs/hosts.json   # then edit addresses, SSH names and interfaces
```

Host 0 is the machine that runs the harness. `configs/hosts.json` is ignored by Git. Results are written outside the
repository, to `../dascdag_results` or `$DASCDAG_RESULTS_DIR`.

| Parameter | Value |
|---|---|
| Block limit *B*<sub>max</sub> | 5,000 transactions |
| Target block interval *I*<sub>b</sub> | 2,000 ms |
| PBFT poll, CLPA epoch | 500 ms, 50 s |
| High load, low load | 600,000 tx at 20,000 tx/s; 20,000 tx at 1,000 tx/s |
| DascDAG depth *d*, epoch *E*, Δ, δ | 5, 5 intervals, 1 s, 0.01 |
| GHOSTDAG *k* for *N* = 4, 8, 12, 16 | 9, 15, 21, 26 (derived at start-up) |
| Environment A | unshaped LAN |
| Environment B | 20 Mbps shared egress and 20 ms one-way delay per logical node, same-host traffic included |
| Seeds | 20261221–20261225 (*n* = 5) or 20261221–20261223 (*n* = 3) |

`configs/env_a_lan_4x4.yaml` and `configs/env_b_wan_4x4.yaml` are the archived 4×4 node configurations with relative
paths. The harness generates the configuration of every run itself.

### Running

```sh
# One suite, one seed
python3 experiments/run_cluster.py --suite 01_main_A_lo --runs 1 --seeds 20261221

# All 429 runs (about 21 hours of run time in the archive)
scripts/run_formal_suites.sh
```

Each suite writes `summary.csv` (one row per run) and `summary_agg.csv`. Absolute throughput depends on the
hosts and the wireless link, so expect the relative ordering to carry over better than the exact values.

## Known limitations of this package

- Most archived Monoxide and BrokerChain runs logged state roots only on shard leaders. `PROVENANCE.md` states what the
  64 flagged runs do and do not prove.
- `TestCrossBatchReferences` in `consensus/xdag` is intermittent, and splitting it out does not cure it. The failures we logged
  were all in its two `4x4` cases with lost pushes and a silent first primary: only 100 to 341 of 400 transactions had
  committed when the step limit was reached. On the released code, 2 of 3 uncached runs of the whole package failed, 2 of 3
  runs of this test in a separate process failed while other tests were running, and 6 of 6 runs of the silent-primary
  cases alone passed. On the unmodified frozen commit `0cec485`, whose `consensus/xdag` is identical, 1 of 6 such runs failed.
  We have not established the cause, so a failure here should not be read as a build problem, nor dismissed as only a
  slow machine. `TestDualLayerEndToEnd/equivocating_org_revoked` has also failed under `-race`.
- The upstream demo key for the optional libp2p mode is not shipped. The evaluation uses direct gRPC. If you select
  `communication_mode: libp2p`, a new key is created on first start and `bootstrap_peer` must be updated to match it.

## Citation

```bibtex
@unpublished{tian2026dascdag,
  title  = {{DascDAG}: A Dual-Layer Architecture for Sharded Consortium Blockchains with {GHOSTDAG} Ordering},
  author = {Tian, Xingjian and Abdul Wahab, Nur Haliza Binti and Chen, Jiageng and Su, Chunhua and Wu, Qianhong and Meng, Weizhi},
  note   = {Under review at Future Generation Computer Systems},
  year   = {2026}
}
```

## License and acknowledgements

Code, scripts and the processed data in `data/` are released under the MIT License (see `LICENSE`). The raw Ethereum data set is
not covered. This work extends **BlockEmulator-X** by HuangLab, Sun Yat-sen University
(<https://github.com/HuangLab-SYSU/block-emulator-x>, MIT License), and keeps its module path and copyright notice. If you
use the platform, please also cite:

```bibtex
@article{huang2025blockemulator,
  title   = {{BlockEmulator}: An Emulator Enabling to Test Blockchain Sharding Protocols},
  author  = {Huang, Huawei and Ye, Guang and Yang, Qinglin and Chen, Qinde and Yin, Zhaokang and Luo, Xiaofei and Lin, Jianru and Zheng, Jian and Li, Taotao and Zheng, Zibin},
  journal = {IEEE Transactions on Services Computing},
  volume  = {18},
  number  = {2},
  pages   = {690--703},
  year    = {2025},
  doi     = {10.1109/TSC.2025.3547222}
}
```
