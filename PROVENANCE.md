# Provenance of the 429 runs

## Batches and commits

| Batch (`source_batch`) | Commit | Runs | Schemes and suites | Dates (2026) |
|---|---|---:|---|---|
| `planA_0cec485` | `0cec485` | 267 | DascDAG, Monoxide, BrokerChain; depth/epoch sweep, ablations, faults | 14–15 Dec |
| `phaseA_dagbft_009c86d` | `009c86d` | 64 | Sharded-DAG-BFT | 16 Dec |
| `phaseB_clpa_shardcutter_009c86d` | `009c86d` | 98 | CLPA-Relay, ShardCutter-FTL | 16–17 Dec |
| **Total** | | **429** | | |

The commit identifiers refer to the private development repository. This repository starts from a single clean commit.

Historical labels in the scripts identify the preliminary single-host comparisons (P5), the formal
three-host experiments (P6, hence `experiments/p6_report.py`) and the first formal batch (Plan A,
`planA_0cec485`). Filenames and suite identifiers are retained for compatibility with archived results.

| Suite in the merged table | Runs | Content |
|---|---:|---|
| `01_main_A_hi` | 150 | Environment A, high load, 2×4 to 8×4 and 4×8, six schemes, n = 5 |
| `01_scaling_S2_A` | 60 | Environment A, 2×8, 2×12, 2×16, four schemes, n = 5 |
| `01_main_A_lo` | 72 | Environment A, low load, six schemes, n = 3 |
| `01_main_B_hi` | 72 | Environment B, high load, six schemes, n = 3 |
| `02_depth_epoch_A` | 30 | confirmation depth and epoch length, n = 3 |
| `03_routing_d6_A`, `03_opt_ablation_planA` | 36 | propagation and optimization ablations, n = 3 |
| `04_security_A` | 9 | equivocation, silent primaries, delay spike, n = 3 |

## Relation between the two commits and this repository

- **`0cec485` to `009c86d`.** The later commit adds the Sharded-DAG-BFT, CLPA-Relay and ShardCutter-FTL baselines (43 files).
  The Git tree of `consensus/xdag`, the DascDAG core, is the same object in both commits
  (`92664e88a18162e7e9033ba7ab076cc2e07e0724`).
- **Scope of the equivalence.** It covers `consensus/xdag` only. Shared code in `pkg/chain`, `pkg/message`, `pkg/network`,
  `consensus/pbft`, `supervisor` and `config` was extended for the new baselines, so the binaries of the two commits differ.
  The 267 runs of the first batch were not repeated on `009c86d`.
- **`009c86d` to this repository.** No non-test Go source file was changed. Building this tree reproduces the archived binaries
  byte for byte:

```sh
# Go 1.27.5
CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -buildvcs=false -trimpath -o consensusnode ./cmd/consensusnode
shasum -a 256 consensusnode
```

| Binary | SHA-256, `009c86d` and this repository | SHA-256, `0cec485` |
|---|---|---|
| `consensusnode` | `d6fefe55282b3be36586e227d485d1e79047fdc5f1da66647aeb9ec1e1afe820` | `61e4feaa531fe528144b73ca00c6c0a83cfd0aae940b6afbf7681958d0a104b7` |
| `supervisor` | `cef638e3079f8a12e353eab55f474295d0fa5cd1ecc6e63dbe18f2f21b696ca0` | `7bb71f21e293420a53159c3305ba5ffd22577531425d7d436ed9c137775566bc` |
| `txinjector` | `eef8431b48d9d41b3bb6debaf88c329b2b450a7c12ebc28f4f6eb93b932452fb` | `e9b584aad91d14ec215b323d60bcf9408b329f6ccbb519e602cf4af20f74e8c2` |
| `measurereplay` | `e263698cf2ff8ae6b95c80aec69ca16de1895111187b033ea61a694187120fd3` | `0d350ebe2fbe3113e29260a92c140cc1735f77241d627a2abd8a8bcd03700ad8` |

Changes made for the release: host addresses and local paths in the Python harness became configuration
(`configs/hosts.json`, environment variables); addresses in one Go test became documentation addresses (RFC 5737); internal planning notes, the upstream
manual and CI files, and the upstream libp2p demo key were removed; documentation was rewritten.

## Data files

`data/SHA256SUMS.txt` lists the checksum of every data file; check it with `cd data && shasum -a 256 -c SHA256SUMS.txt`.

`data/merged_429_runs.csv` contains the 60 archived columns with unchanged values (the archived file has SHA-256
`acaadb4484f58197e8d19967241e6ed3b4fad425f05ef6e9bce5b4c14b0de156`) plus three derived columns defined in `README.md`.

| File in `data/audits/` | Content | Produced by |
|---|---|---|
| `equivocation_reconciliation.csv` | per-transaction reconciliation of the 3 equivocation runs | `scripts/audit_raw_archive.py` |
| `pbft_empty_tail_by_run.csv`, `pbft_empty_tail_by_shard.csv` | shutdown heights and state roots of 64 PBFT runs (298 shards) | `scripts/audit_raw_archive.py` |
| `table6_high_load.csv`, `table7_low_load.csv` | mean and SD behind Tables 6 and 7 | `scripts/verify_paper_tables.py --write` |
| `summary_by_configuration.csv` | mean and SD of all 115 configurations | `scripts/verify_paper_tables.py --write` |

`audit_raw_archive.py` needs the raw archive, which is too large to publish here.

## Run acceptance

The strict gate (`gate_pass`) checks clean exits, full transaction commitment, equal final heights within
each shard, agreement of the reported replica roots where available, and absence of error lines.

For the four single-leader PBFT baselines (Monoxide, BrokerChain, CLPA-Relay and ShardCutter-FTL), the archive
records each shard leader’s MPT state root and every replica’s height. The gate did not require independent
follower roots, and the archive contains none. This limitation applies both to the 64 Monoxide and BrokerChain
runs that passed (32 each) and to the separate 64 empty-tail runs discussed below, as well as all 98
CLPA-Relay and ShardCutter-FTL runs.

Of 429 runs, 357 passed. The other 72 were kept after review (`true_integrity_note`).

| Runs | Reason the strict gate failed | Evidence for keeping the run |
|---:|---|---|
| 64 | Monoxide and BrokerChain replicas stopped at heights that differ by one empty block | next section |
| 5 | Sharded-DAG-BFT logged 10 s gRPC send timeouts (2×8: 1, 2×12: 2, 2×16: 2) | all 600,000 transactions committed; final roots equal |
| 3 | equivocation runs do not commit every transaction by design | reconciliation below |

**Reruns.** The first attempt at the CLPA-Relay and ShardCutter-FTL Environment B suite was interrupted: one 4×4 CLPA-Relay run
timed out after 1,800 s, and 21 runs failed to start because ports on the remote hosts were unreachable. These 22 runs were
repeated with the same seeds, and the repeats are the ones in the table. The two runs that had completed were kept. Smoke tests are
excluded from the 429.

**Host address change.** Before the Environment B suite of the first batch, host 0 received a new DHCP address. The suite
ran with the same binaries and an updated address.

### The 64 PBFT runs with an empty tail

At shutdown the leader may have appended one more empty block than some followers. For all 64 runs (298 shards, 1,512 replicas),
the archive shows:

- `max_trailing_empty_diff = 1`: final heights within a shard differ by at most one block;
- every replica finished at least three blocks beyond the last non-empty block of its shard, so none missed a transaction;
- the leader's state root at the last non-empty block equals its final root after shutdown, in every shard;
- no replica logged an error.

**What was not recorded.** In these runs only shard leaders wrote state roots to the block record; followers logged heights.
The archive therefore contains no direct follower-by-follower root comparison. Agreement of the followers is an inference from
the code: a replica executes block *h* + 1 on the state it opens by the root in the header of block *h* (`Chain.getVMExecutor`),
and this fails with an error if its own execution did not produce that root. All replicas executed later blocks without
error.

### The three equivocation runs

| Quantity | Each of the 3 runs |
|---|---:|
| Injected transactions | 20,000 |
| Intra-shard transfers completed | 4,904 |
| Relay-1 debits | 15,096 |
| Relay-2 credits | 13,203 |
| Unique end-to-end completions (4,904 + 13,203) | 18,107 (90.535 %) |
| Debits without a credit (15,096 − 13,203) | 1,893 |
| Legacy half-credit tally, `committed` | 19,053.5, stored as 19,054 |

Completion records contain no duplicate hash, and the Relay-2 commits match the destination-inclusion records one to one. Mean
latency over completed transactions, averaged over the three runs, is 4.51 s (`confirm_bftdest`), 4.88 s (cross-shard
destination inclusion only) and 6.59 s (`tcl_1s`).
