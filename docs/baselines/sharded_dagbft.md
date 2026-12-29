# Sharded DAG-BFT (`sharded_dagbft` — SharDAG / Bullshark) Baseline

`sharded_dagbft` implements a genuine **Sharding + Certified DAG-BFT** SOTA baseline faithfully adapting **SharDAG** (IEEE ICDE 2024; Cheng et al.) directly on the BlockEmulator-X Go platform, Ethereum MPT execution engine, 600k-transaction workload, and 20 Mbps + 20 ms per-logical-node network shaper. This provides a direct apples-to-apples **Sharding+Certified-DAG-BFT vs. Sharding+GHOSTDAG** comparison without cross-language or cross-workload confounds.

## Upstream Protocol Mapping (`SharDAG` -> BlockEmulator-X)

| Component | Upstream SharDAG | BlockEmulator-X (`consensus/dagbft/`) |
| --- | --- | --- |
| Certified DAG messages & Ed25519 signing | `primary/src/messages.rs` (`Header`, `Vote`, `Certificate`, SHA-512/Ed25519 verify) | [`pkg/message/dagbftmsg.go`](../../pkg/message/dagbftmsg.go), [`consensus/dagbft/identity.go`](../../consensus/dagbft/identity.go) (`DAGBFTVertexMsg`, `DAGBFTVoteMsg`, `DAGBFTCertMsg`, deterministic Ed25519 key derivation matching `consensus/xdag/identity.go`) |
| 2-step certification & vote aggregation | `primary/src/core.rs` (`process_header`, `process_vote`, `process_certificate`, `last_voted` equivocation guard), `primary/src/aggregators.rs` (`VotesAggregator`, `CertificatesAggregator`) | [`consensus/dagbft/node.go`](../../consensus/dagbft/node.go) (`handleVertex`, `voteForVertex`, `handleVote`, `handleCert`), equivocation guard `votedFor[(round, author)]`, strict BFT quorum $Q = \lceil(N+f+1)/2\rceil$ ($N=4 \Rightarrow 3$, $N=8 \Rightarrow 6$, $N=12 \Rightarrow 8$, $N=16 \Rightarrow 11$) |
| Round advancement & leader-wait grace | `primary/src/proposer.rs` (`Proposer::run`, `update_leader`, `enough_votes`, `max_header_delay`) | [`consensus/dagbft/node.go`](../../consensus/dagbft/node.go) (`maybePropose`): advances round on $\ge Q$ certs, bounded `leaderGrace` on voting round $2w$ for anchor $A_w$, exact per-validator `block_interval` cadence parity + fast tail-drain flush |
| Missing parent / body synchronization | `primary/src/synchronizer.rs`, `primary/src/header_waiter.rs`, `primary/src/certificate_waiter.rs` | [`consensus/dagbft/node.go`](../../consensus/dagbft/node.go) (`pendingVertices`, `pendingCerts`, `syncMissing`, `handleMissingReq`, `handleMissingResp`) with bounded retry & round-robin peer pulls |
| Bullshark 2-round wave anchor commit & recursive causal commit | `consensus/src/lib.rs` (`Consensus::run`, `order_leaders`, `linked`, `order_dag`) | [`consensus/dagbft/dag.go`](../../consensus/dagbft/dag.go) (`tryCommitWaves`, `orderAnchors`, `hasCausalPath`, `commitSubDAG`): wave $w \ge 1$ has anchor round $r_a = 2w-1$ (author $(w-1) \bmod N$) and voting round $r_v = 2w$; commits on $\ge \max(f+1, N-Q+1)$ voting-round references, recursively chains reachable uncommitted anchors oldest-to-newest, and deterministically linearizes each anchor's uncommitted causal history by `(Round ASC, AuthorID ASC)` |
| Serial shard MPT execution & cross-shard relay | `worker/src/executor_m.rs` / `executor_s.rs`, `worker/src/cs_msg_sender.rs` (Hash state sharding `acc_shard_type: 0`, cross-shard relay forwarding) | [`consensus/dagbft/node.go`](../../consensus/dagbft/node.go) (`applyCommittedAnchors`, `enqueueRelays`, `retryRelays`, `handleRelay`) + [`pkg/chain/chain.go`](../../pkg/chain/chain.go) (`CommitBlockOnce`): single-pass Ethereum MPT execution on wave commit + reliable direct cross-shard `DAGBFTRelayMsg`/`DAGBFTRelayAckMsg` |

## Mandatory Fairness Guarantees (Zero Artificial Handicaps)

1. **True Multi-Proposer Parallelism + Disjoint Tx Partitioning**: All $N$ validators propose concurrently each round. Incoming user and `relay2` transactions are partitioned disjointly across validators by `hash(tx) % N` (matching `xdag`'s `owner_routing`), so every validator packs disjoint batches up to `BlockSizeLimit` (`5000`) without duplicate packing on the happy path. Coordinator `node 0` retains a stale liveness fallback (`staleFallback = max(3 * block_interval, 150ms)`) so $f$ silent validators never stall tx inclusion; straggler-orphaned vertices automatically re-enter packing after 4 rounds while `executed[txHash]` guarantees at-most-once execution.
2. **Header-Only Certificates on the Happy Path**: `DAGBFTCertMsg` carries only the vertex header + $\ge Q$ vote signatures (mirroring Narwhal/Bullshark `Certificate`), avoiding redundant double transmission of raw transaction payloads across the 20 Mbps WAN shaper; missing vertex bodies are pulled on demand.
3. **Exact Platform Cadence Parity + Fast Tail Drain**: Tx-bearing proposals are paced at `block_interval = 2000ms` per validator with `limit = 5000` (exact same per-validator throughput ceiling as `dual_ghostdag_relay`). When local packable backlog is empty while recent certified tx vertices remain uncommitted, validators advance empty/flush rounds at `min(block_interval/10, 200ms)` so final waves commit cleanly without artificial 2s idle stalls.
4. **Single-Pass MPT Execution**: [`Chain.CommitBlockOnce`](../../pkg/chain/chain.go) executes each committed ledger block on the Ethereum MPT **exactly once** at Bullshark wave commit (zero preview double-execution penalty), verified via `Chain.TrieExecutionCount()`.
5. **Same Crypto & Transport Stack**: Uses deterministic Ed25519 signatures for every vertex and vote (identical primitive to `consensus/xdag`), non-blocking 2-lane (`control`/`bulk`) async outbox so votes/certs are never head-of-line blocked behind bulk payloads, and the identical `loadnetwork` shaper (`20 Mbps + 20 ms`) and optional `common_wire_compress` decorator.
6. **Strict Supervisor Stop & Hardened Terminal Closeout**: [`ShardedDAGBFTCommittee`](../../supervisor/committee/dagbftrelay.go) stops only after 100% of injected transactions reach final destination commit (`inner + relay2 >= TxNumber`) plus idle empty heartbeats. [`closeout.go`](../../consensus/dagbft/closeout.go) fences terminal `(Wave, Height, StateRoot, LocationRoot)` across all $N$ replicas with bounded retries, DAG cert+vertex catchup (plus BoltDB fallback if pruned), and a 5s release window. Every replica writes `block_record.csv` and logs `DAGBFT terminal commit` and `DAGBFT telemetry totals`.

## Telemetry & Acceptance Gate

- **Per-run CSV & `gate.json` fields** (appended as optional trailing summary columns without altering legacy columns):
  - `dagbft_rounds`: sum of highest certified round across the $S$ shard leaders (`node 0`).
  - `dagbft_waves`: sum of committed Bullshark waves across the $S$ shard leaders (`node 0`).
  - `dagbft_certs`: total certified vertices formed across all $S \times N$ validators.
  - `dagbft_votes`: total signed votes cast across all $S \times N$ validators.
  - `dagbft_missing_pulls`: total missing cert/vertex/catchup pull requests across all $S \times N$ validators.
- **Destination finality**: Reuses `relaystats.NewCLPARelayStats` (`destTiming=true`), local reports (`report_mode: local`), and `cmd/measurereplay` to record exact `confirm_bftdest_ms`, `confirm_bftdest_p50/p95/p99_ms`, `cross_bftdest_ms`, `bftdest_records`, and `detail_unique_rows` with host clock-offset correction.

## Benchmark Suites (`experiments/run_cluster.py`)

Default output root: `$DASCDAG_RESULTS_DIR/p6_baselines_all_sota`. Hosts and the remote working directory come from `configs/hosts.json` (template: `configs/hosts.example.json`); `--h0-ip` and `--remote-root` override them.

| Suite | Topologies & Environment | Seeds | Cases × Seeds = Runs |
| --- | --- | --- | ---: |
| `00_dagbft_smoke` | `8×4` Env A hi, `8×4` Env B hi, `2×8` Env A hi, `4×8` Env A hi | `20261221` | **4** |
| `01_dagbft_A_hi` | `2×4, 4×4, 6×4, 8×4, 4×8` Env A hi (`600k @ 20k/s`) | `20261221–20261225` | 25 |
| `01_dagbft_scaling_S2_A` | `2×8, 2×12, 2×16` Env A hi (`600k @ 20k/s`, $N$-scaling $O(N^2)$ cert overhead) | `20261221–20261225` | 15 |
| `01_dagbft_A_lo` | `2×4, 4×4, 6×4, 8×4` Env A lo (`20k @ 1k/s`) | `20261221–20261223` | 12 |
| `01_dagbft_B_hi` | `2×4, 4×4, 6×4, 8×4` Env B hi (`20 Mbps + 20 ms`, `600k @ 20k/s`) | `20261221–20261223` | 12 |
| **Formal `sharded_dagbft` total** | | | **64** |

*(Existing `clpa_relay` + `shardcutter_ftl` suites remain completely untouched: 4 smoke + 98 formal runs.)*
