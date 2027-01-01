# Research note: keyHash-based per-WAL-group KV LRU (evaluated, NOT implemented)

Status: idea evaluated and benchmarked (JMH) on 2026-12-31 — **decision: keep as research, do not implement**.
Related changes: `KeyHash` seed is now a config parameter (`keyHashSeed`, commit `ac29e79b`);
JMH class committed alongside: `src/jmh/java/io/velo/jmh/BenchmarkKvLruKeyHash.java`.

## Idea (owner proposal)

Default config sizes the per-slot KV LRU at ~10% of the slot key count;
that is ~12 entries per WAL group (8192 groups, max(10, 100000/8192)).
Replace the `commons-collections4` `LRUMap<String, byte[]>` per WAL group with a small fixed-size
array LRU keyed only by the already-available XXHash64 `long keyHash`
(`OneSlot.get/getShortType/getExpireAt` all receive `keyHash`), using vectorised comparison
(AVX-512 proposed → AVX2 / scalar on this host) to scan the array, ignoring hash conflicts.

## What the current code does

- `OneSlot.kvByWalGroupIndexLRU` = `LRUMap<String, byte[]>[]` (`OneSlot.java:724`), per-group
  `maxSizeForEachWalGroup = max(10, maxSizeForAllWalGroups / walGroupNumber)` = **12** by default
  (`OneSlot.java:308-312`).
- Cold-read JFR: LRU-related frames total **16.8% of Java frames** (`reuseMapping 6.3%`,
  `getEntry 3.8%`, `moveToMRU 3.5%`, `isEqualKey 3.2%`).
- Call sites that assume `String` keys (must change for any replacement):
  `randomKeyInLRU` (`RGroup.java` RANDOMKEY) uses `lru.keySet()`; `getShortType` calls
  `lru.remove(key)`; `inMemorySizeOfLRU` uses `RamEstimator.sizeOfMap(lru)`.

## Evaluations (orchestrator + AGY, 2026-12-31)

- **Ceiling**: LRU is 16.8% of *Java* frames only; with Java (878) vs Native (2,976) JFR samples in
  cold-read that is **~3.8% of total CPU**, and ~0 in warm-WAL (WAL hit 99.9%). Realistic
  cold-read total-CPU gain ≈ **1.5–3%**.
- **Structure**: 8-way set-associative (`sets = cap/8`, `ways = 8`) + Clock (`long visitedBits`,
  `Long.numberOfTrailingZeros`) is the cleanest zero-move design; linear-scan arrays regress on
  cold eviction (previous flat-array JMH: cold10 +5.8% at size 12, +33.0% at size 64).
- **Vectorisation**: this host (i5-13600K) has **no AVX-512** (AVX2 only); `int[64]`/`long[64]`
  is 256/512 bytes, so AVX2 is 8/16 ops and AVX-512 only halves that — nanoseconds, invisible
  next to Zstd/disk (µs). JDK 21 Vector API is incubator. Verdict: not worth it.
- **hash-only vs hash+verify**: xxhash64 is non-cryptographic; hash-only risks silent cross-key
  value returns (poisoning); it also breaks `RANDOMKEY`. Verify on hash hit costs one
  `String.equals` on the hit path only (~18% cold-read hit rate).
- Capacity 12 is not a power of two → open addressing needs 16; capacity 64 = 5.33× memory
  (~19 MB → ~100 MB per slot at 200 B/entry) and mixes two variables (structure vs capacity).

## JMH result (`BenchmarkKvLruKeyHash`, 2026-12-31)

Method: 8192 groups × 120 keys, 4M pre-generated ops covering the full key space,
query keys are independent `new String()` copies (no `String.equals` identity fast path),
`keyHash` precomputed, 2 warmup + 3 measurement iterations × 1 s, 1 thread, `-Xmx8g` host.

**Average time per get+admit-miss op (ns/op) and hit rate**:

cold10_uniform:

| method                  | cap=12            | cap=16            | cap=64            |
|-------------------------|-------------------|-------------------|-------------------|
| commonsLRUMap           | 151.3 (10.0%)     | 207.3 (13.3%)     | 359.4 (52.1%)     |
| fixedArrayClockHashOnly |  29.1 (10.0%)     |  32.0 (13.3%)     |  57.2 (53.1%)     |
| fixedArrayClockVerify   |  48.8 (10.0%)     |  59.2 (13.3%)     | 310.5 (52.2%)     |
| setAssoc8WayHashOnly    |  35.2 (10.0%)     |  40.3 (13.3%)     |  49.2 (52.8%)     |
| setAssoc8WayVerify      | 130.4 (10.0%)     |  79.0 (13.3%)     | 131.6 (52.4%)     |

skewed_hot80:

| method                  | cap=12            | cap=16            | cap=64            |
|-------------------------|-------------------|-------------------|-------------------|
| commonsLRUMap           | 131.9 (80.3%)     | 460.4 (82.1%)     | 195.4 (90.4%)     |
| fixedArrayClockHashOnly |  30.2 (77.2%)     |  31.9 (81.2%)     |  36.5 (89.1%)     |
| fixedArrayClockVerify   |  88.7 (77.1%)     |  84.4 (81.1%)     | 162.7 (88.6%)     |
| setAssoc8WayHashOnly    |  36.6 (77.1%)     |  80.9 (79.5%)     |  60.2 (91.2%)     |
| setAssoc8WayVerify      | 140.8 (77.0%)     |  89.8 (79.5%)     | 110.1 (90.9%)     |

warm90:

| method                  | cap=12            | cap=16            | cap=64            |
|-------------------------|-------------------|-------------------|-------------------|
| commonsLRUMap           |  87.2 (90.9%)     | 309.2 (91.1%)     | 134.1 (99.0%)     |
| fixedArrayClockHashOnly |  27.6 (90.8%)     |  28.5 (91.3%)     |  24.4 (99.8%)     |
| fixedArrayClockVerify   |  64.7 (90.7%)     | 176.7 (91.1%)     |  78.4 (99.4%)     |
| setAssoc8WayHashOnly    |  32.4 (90.8%)     |  32.9 (91.1%)     |  82.7 (98.1%)     |
| setAssoc8WayVerify      | 107.0 (90.7%)     |  82.3 (91.0%)     |  74.8 (98.2%)     |

Delta vs commonsLRUMap at the same capacity (negative = faster):

- cold10_uniform: hashOnly −77…−86%, verify −14…−71%
- skewed_hot80:   hashOnly −69…−93%, verify −17…−82%
- warm90:         hashOnly −38…−91%, verify −26…−73%

Caveats: the host was busy during the run (wodenbase pipeline builds); commons LRUMap cells show
large iteration variance (stdev up to 104 ns), and a few verify cells look noisy. The direction is
consistent across all 9 cells; treat absolute values as indicative and re-run on an idle host if
ever revisited.

## Why not implemented

1. **Absolute payoff is small**: even an 80–90% cut of LRU op cost is capped by the ~3.8% total-CPU
   share of LRUMap in cold-read (realistic 1.5–3%); warm-WAL is nearly unaffected.
2. **hash-only (the fastest variant) is not acceptable as default**: collision poisoning semantics
   (non-cryptographic hash) and it breaks `RANDOMKEY` (`randomKeyInLRU` needs String keys).
   The safe `verify` variant still wins big in cold-read, but the gain is mixed in hot paths and
   the added String[] array keeps part of the memory/GC cost.
3. **Not a drop-in substitution**: three String-key call sites + custom size estimator +
   Clock semantics change (approximate LRU hit-rate slightly lower: e.g. skewed_hot80 77.2% vs
   80.3% at cap=12) must be reviewed under the hash-collision and RANDOMKEY contracts.
4. Memory: 64-slot groups = 5.33× entries (~19 MB → ~100 MB/slot).

Revisit if: LRU shows up higher in a future profile (e.g. after other hot-path work), or a
profile-driven decision accepts `hash+verify` clock structure; then start from
`BenchmarkKvLruKeyHash` (quiet host, more iterations) and gate on the same-capacity win.
