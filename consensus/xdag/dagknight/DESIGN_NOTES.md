# Bounded-window DAGKNIGHT: design notes

This package implements `BoundedWindowDAGKNIGHT`, an engineering adaptation of DAGKNIGHT
for the shard-layer DAG. The guarantees of the paper and the guarantees of this code are
different, and experiment write-ups should keep them apart.

## 1. Paper theoretical guarantee (not provided by this code)

Sompolinsky & Sutton, *The DAG KNIGHT Protocol: A Parameterless Generalization of
Nakamoto Consensus*, IACR ePrint 2022/1494.

- Parameterless: no a-priori latency bound or GHOSTDAG `k`. The protocol searches the
  whole, unbounded DAG history for the **Minimal-k Majority Cluster (MkMC)**: the smallest
  `k` for which some k-cluster covers a majority of blocks. Ties are broken recursively by
  rank.
- Security model: honest nodes hold **> 50% of the hashpower**. Under that assumption the
  paper proves safety and liveness, with confirmation times that track the real, unknown
  network latency.
- Cost: finding MkMC exactly over arbitrary unbounded DAGs is NP-hard in general.

## 2. Engineering approximation guarantee (what the code provides)

| Aspect | Implementation |
|---|---|
| History | Sliding window `W` (`WindowSize`, default 128): the `W` highest blocks of `past(B)` by `(height, hash)`, found with a best-first search |
| k search | Bounded: `k ∈ [0, K_max]` (`MaxK`, default 16). Minimal `k` whose **greedy** k-cluster (topological order `(height, hash)`) covers `≥ ⌈MajorityRatio·|W|⌉` window blocks. Falls back to `K_max` |
| Coloring | Greedy GHOSTDAG (shared `ghostdag.Core`) with the block's own `InferredK`; the virtual block uses `k` inferred from the tips' window |
| Smoothing | Integer EWMA along the selected chain: `k̂(B) = (w·k(B)·1000 + (1000−w)·k̂(sp(B)))/1000`, `w = SmoothingPermille` |
| Confirmation | `d_dyn(t) = max(d_min, min(d_max, ⌈α·k̂(t) + β⌉))`; confirm `past(C) ∪ {C}` for the highest selected-chain block `C` with `SelectedTip.BlueScore − C.BlueScore ≥ d_dyn(t)` |
| Per-block cost | `O(W log W)` window + `O((K_max+1)·W²)` greedy search, independent of total DAG size. With bitset reachability the inner anticone test is O(1), so this is `O(W·K_max)` work per window member |

Guarantees provided by the code (covered by the unit tests):

1. **Determinism.** `InferredK`, colors, total order and the confirmed prefix depend only on
   the block set. The window is the top-W of the past, every tie is broken by hash, and
   smoothing uses integers. Honest nodes holding the same blocks produce identical
   `OrderedBlocks()` and `PopConfirmed()` output, in any arrival order
   (`TestOrderInvariance`).
2. **Fast confirmation on fast networks.** A low-concurrency DAG infers `k ≈ 0–1`, so
   `d_dyn = d_min` (`TestLatencyAdaptation`).
3. **Automatic adaptation.** Wider anticones (latency spikes, bursts) raise `InferredK` and
   `d_dyn` without reconfiguration. Both fall back once the window narrows again.
4. **Bounded update cost**, as in the table above.

What is not guaranteed: the paper's safety proof over unbounded history. An adversary
that sustains a structure wider than `K_max`, or that exploits the finite window, is outside
this model. Confirmed blocks are frozen (the order prefix and colors are pinned), which
assumes that no reorganization goes deeper than `d_dyn`.

## 3. Calibrating `knight_majority_ratio` (coverage target vs. adversarial assumption)

`knight_majority_ratio` (`Config.MajorityRatio`, node default **0.90**, set in `config.yaml`)
and the adversarial assumption are two different quantities. Experiment write-ups should not
mix them up.

- **`knight_majority_ratio = 0.90` is the honest-blue cluster coverage target of the k search.**
  The inferred k is the smallest k whose greedy k-cluster covers at least 90% of the top-W window.
  Equivalently, at most 10% of the window may sit outside the cluster (non-blue / red concurrency)
  before `InferredK`, and with it `d_dyn`, grows.
- **The Byzantine / adversarial assumption is unchanged: the adversary holds < 50% of the
  hashpower** (Section 1). The ratio does not claim that 90% of the hashpower is honest. It only
  decides how much observed concurrency counts as "the network got slower".

Why 0.5 was too lax (Pilot B in Phase C1). With ratio 0.5, a k = 0 chain still covers more than
half the window while about 23% of blocks are off-chain during a 250 ms latency spike. So k̂
stayed at 0, d_dyn never left d_min, and the concurrent blocks were simply colored red.

| Observed off-chain share of the window | ratio 0.5 | ratio 0.90 |
|---|---|---|
| 2–5% (LAN, evenly phased miners) | k = 0, d = d_min | k = 0, d = d_min |
| 20–25% (one concurrent block per fork) | k = 0 (blind) | k = 1 |
| ladder: every block misses its predecessor (delay > one phase gap) | k = 0 (chain covers 50%) | k = 2 |

With the deployed α = 1.5, β = 1 and d_min = 3:
- k̂ ≈ 1 gives ⌈2.5⌉ = 3 = d_min. With k = 1, depth rises above d_min only when d_min ≤ 2.
- k̂ → 2 gives ⌈4.0⌉ = 4 > d_min.
- After the spike, the window narrows again and k and d_dyn shrink back to 0 and d_min.

`TestMajorityRatioCalibration` in `dagknight_test.go` covers these rows. The window is also
reduced from 128 to `knight_window_size = 48` blocks, so the inference reacts within about
48 blocks (about 12 s at 4 miners and BI = 1 s), which is the length scale of a 10 s spike.

## 4. Contrast with fixed-k GHOSTDAG

GHOSTDAG (`consensus/xdag/ghostdag`) must fix `k` for the worst-case latency in advance.
If `k` is too small for the real concurrency, honest blocks are colored red. If `k` and
`d_conf` are tuned for the worst case, confirmation is slow when the network is fast.
DAGKNIGHT infers `k` from the observed structure instead.
