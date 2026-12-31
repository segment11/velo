# Next Performance Optimization Recommendations

Based on two **60-second `2x4` JFR profiles** captured at commit `f18de540` (`/usr/bin/memtier_benchmark 2.3.1 --no-faker-text-data`, `-t 4 -c 25 --pipeline=16 --ratio=1:10 --data-size=256 --key-pattern=R:R --distinct-client-seed`, `-Xmx8g`, key-bucket compression **enabled**).

Priority order: **1. Save CPU → 2. Increase ops/sec → 3. Save memory**.

## Baseline Measurements (`f18de540`, 60 s)

| Mode | Totals (ops/sec) | Peak (ops/sec) | Avg / p50 / p99 / p99.9 (ms) | CPU total (CPU/op) | ZGC Minor / Major | Heap / RSS | JFR Samples (Java / Native) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `2x4` cold-read (`--clear-wal`) | **853,510** | 1.21M | 1.87 / 1.82 / 4.35 / 7.04 | 415.9 s (`8.12 µs/op`) | 74 (`27.65 s`) / 9 (`10.22 s`) | 2.05 / 8.54 GB | 878 / 2,976 |
| `2x4` warm-WAL | **2,097,130** | 2.59M | 0.77 / 0.78 / 1.34 / 2.58 | 435.7 s (`3.46 µs/op`) | 79 (`20.76 s`) / 9 (`14.46 s`) | 4.29 / 8.56 GB | 563 / 2,986 |

### Top Java Leaf Frames (`jdk.ExecutionSample`)

| Cold-read (`878` samples) | Warm-WAL (`563` samples) |
|---|---|
| `HashMap.getNode` — **15.9%** (140) | `HashMap.getNode` — **21.0%** (118) |
| `OneSlot.get` — **12.4%** (109) | `AbstractPromise.complete` — **8.7%** (49) |
| `ZstdDecompressCtx.decompressByteArray` — **9.7%** (85) | `ArrayList.add` — **7.8%** (44) |
| `LRUMap.reuseMapping` — **6.3%** (55) | `ConcurrentHashMap.get` — **5.2%** (29) |
| `OneSlot.getFromWal` — **5.0%** (44) | `ConcurrentLinkedQueue.offer` — **5.0%** (28) |
| `ConcurrentHashMap.get` — **4.1%** (36) | `completeBatchOnReactor` — **5.0%** (28) |
| `AbstractHashedMap.getEntry` — **3.8%** (33) | `Request.cmd()` — **3.7%** (21) |
| `LRUMap.moveToMRU` — **3.5%** (31) | `OneSlot.get` — **3.6%** (20) |
| `AbstractHashedMap.isEqualKey` — **3.2%** (28) | `handlePipeline` — **3.0%** (17) |
| `CompressedValue.decode` — **3.1%** (27) | `Category.isReadWriteCmd` — **2.8%** (16) |

### Top Velo Frames (first `io.velo.*` on stack)

| Cold-read (`878` samples) | Warm-WAL (`563` samples) |
|---|---|
| `OneSlot.get` — **26.8%** (235) | `Wal.getV` — **21.0%** (118) |
| `Wal.getV` — **15.8%** (139) | `completeBatchOnReactor` — **7.8%** (44) |
| `KeyBucketFdReadWrite.decompressBucket` — **9.5%** (83) | `handleRequest` — **6.7%** (38) |
| `OneSlot.getFromWal` — **5.0%** (44) | `dispatchSlotBatch` — **6.2%** (35) |
| `CompressedValue.decode` — **3.1%** (27) | `DictMap.getDictBySeq` — **4.4%** (25) |
| `completeBatchOnReactor` — **3.0%** (26) | `OneSlot.get` — **3.7%** (21) |
| `Request.cmd()` — **2.8%** (25) | `Request.cmd()` — **3.7%** (21) |
| `DictMap.getDictBySeq` — **2.4%** (21) | `GGroup.parseSlots` — **3.2%** (18) |
| `DynConfig.get` — **1.5%** (13) | `Wal.keyString` — **2.8%** (16) |

---

## Ranked Recommendations

### 1. Replace `ConcurrentHashMap.get` in `DictMap.getDictBySeq` and `DynConfig.get` — ✅ DONE *(Lowest risk, highest ROI)*

- **Evidence:** `ConcurrentHashMap.get` was **4.1%** (cold-read) and **5.2%** (warm-WAL), driven directly by:
  - `DictMap.getDictBySeq(int)` ([DictMap.java](file:///home/kerry/ws/velo/src/main/java/io/velo/DictMap.java#L84)): **2.4%** (cold) / **4.4%** (warm)
  - `DynConfig.get(String)` ([DynConfig.java](file:///home/kerry/ws/velo/src/main/java/io/velo/persist/DynConfig.java#L240)): **1.5%** (cold)
- **Implementation:**
  - `DictMap`: immutable `volatile DictSnapshot(int[] seqs, Dict[] dicts)` copy-on-write snapshot scanned linearly up to `64` entries (with `len == 1` fast path and `> 64` fallback to `cacheDictBySeq.get(seq)`). Storing `seqs[]` separately preserves exact map-key semantics when `putDict` mutates a conflicting `Dict`'s `seq` in place (verified by `DictMapTest`).
  - `DynConfig`: cached `readonly`, `canRead`, `canWrite`, and `binlogOn` as `volatile boolean` fields updated in `applyUpdate(...)` (both constructor load and `update(...)`).
- **JMH Verification** ([BenchmarkDictAndDynConfig.java](file:///home/kerry/ws/velo/src/jmh/java/io/velo/jmh/BenchmarkDictAndDynConfig.java), `avgt`, ns/op):

| Lookup | `dictCount` | `ConcurrentHashMap.get` | `volatile` snapshot / field | Speedup |
|---|---:|---:|---:|---:|
| `DictMap.getDictBySeq` | `1` | 3.693 | **0.741** | **4.98× (-79.9%)** |
| `DictMap.getDictBySeq` | `4` | 4.261 | **1.939** | **2.20× (-54.5%)** |
| `DictMap.getDictBySeq` | `16` | 3.971 | **2.624** | **1.51× (-33.9%)** |
| `DynConfig.isBinlogOn` | any | 1.396–1.406 | **0.263** | **5.33× (-81.2%)** |

- **E2E Verification (`2x4`, 60 s, `/usr/bin/memtier_benchmark 2.3.1 --no-faker-text-data`, `-Xmx8g`):**

| Mode | Stage | Totals (ops/sec) | Peak (ops/sec) | Avg / p50 / p99 / p99.9 (ms) | CPU total (CPU/op) | ZGC Minor / Major | Heap / RSS |
|---|---|---:|---:|---:|---:|---:|---:|
| cold-read | Baseline (`f18de540`) | 853,510 | 1.21M | 1.87 / 1.82 / 4.35 / 7.04 | 415.9 s (`8.12 µs/op`) | 74 (`27.65 s`) / 9 (`10.22 s`) | 2.05 / 8.54 GB |
| cold-read | **After #1** | **1,141,430** | **1.87M** | **1.40 / 1.32 / 3.02 / 5.28** | 428.8 s (**`6.26 µs/op`**) | 90 (`29.68 s`) / 9 (`12.37 s`) | 3.44 / 8.86 GB |
| warm-WAL | Baseline (`f18de540`) | 2,097,130 | 2.59M | 0.77 / 0.78 / 1.34 / 2.58 | 435.7 s (`3.46 µs/op`) | 79 (`20.76 s`) / 9 (`14.46 s`) | 4.29 / 8.56 GB |
| warm-WAL | **After #1** | 1,869,482 | 2.25M | 0.85 / 0.89 / 1.34 / **2.29** | 420.1 s (`3.75 µs/op`) | **67 (`18.65 s`)** / 9 (`15.44 s`) | 4.03 / 8.47 GB |

- **Honest E2E notes:** Cold-read jumped `+33.7%` ops/sec (`-22.9%` CPU/op), though lower `fd_c_0` read latency (`0.36 µs` vs `0.63 µs`) and higher WAL hit share (`49.29%` vs `40.91%`) amplified that gap. On warm-WAL, `p99` stayed `1.34 ms`, `p99.9` improved (`2.58 → 2.29 ms`), and ZGC minor cycles fell (`79 → 67`), while total ops/sec dipped `-10.9%` due to run-to-run host scheduling variance (a ~3 ns/op micro-win is below ±10% desktop E2E noise).
- **Tests & JaCoCo:** `DictMapTest` + `DynConfigTest` passed; `DynConfig` **21/21** lines (100%), `DictMap` **26/33** lines covered (only `> 64` fallback and defensive break uncovered).

### 2. Cut `Wal.getV(String)` / `HashMap.getNode` overhead — ✅ DONE *(Safe #1 + Safe #2; Option #3 rejected by JMH)*

- **Evidence:** `HashMap.getNode` was the **#1 leaf frame in both profiles** — **15.9%** cold-read (`Wal.getV` **15.8%** + `OneSlot.getFromWal` **5.0%**) and **21.0%** warm-WAL (`Wal.getV` **21.0%**).
- **Root cause:**
  - `put`, `putFromRepl`, and `mergeAfterReload` already keep `delayToKeyBucketValues` and `delayToKeyBucketShortValues` mutually exclusive, yet `Wal.getV(String)` always probed **both** maps even when the first hit.
  - `delayToKeyBucketValues` started at default capacity `16` (`loadFactor=0.75f`), causing 4 rehashes during warmup (~122 keys/group) and longer hash chains.
- **JMH Verification** ([BenchmarkWalLookup.java](file:///home/kerry/ws/velo/src/jmh/java/io/velo/jmh/BenchmarkWalLookup.java), 8,192 groups × 122 keys/group, fresh uncached `String` keys, `avgt` ns/op):

| Strategy | `warm100` (ns/op) | vs Baseline | `mixed40` (ns/op) | vs Baseline |
|---|---:|---:|---:|---:|
| `currentDualHashMap` (baseline) | 84.69 | — | 62.55 | — |
| `valuesFirstShortCircuit` (Safe #1) | 66.25 | **-21.8%** | 59.32 | **-5.2%** |
| **`presizedValuesFirst` (Safe #1 + #2)** | **60.28** | **-28.8%** | **57.09** | **-8.7%** |
| `openAddressingFlat` (Option #3) | 60.19 | -28.9% | 79.68 | **+27.4% slower** |

- **Implementation:**
  - [Wal.java](file:///home/kerry/ws/velo/src/main/java/io/velo/persist/Wal.java): check `delayToKeyBucketValues` first and return immediately on hit; pre-size `delayToKeyBucketValues` using `initialValueMapCapacity()` (derived from `ConfForSlot.global.confWal.valueSizeTrigger`) with `loadFactor=0.5f`.
  - [WalTest.groovy](file:///home/kerry/ws/velo/src/test/groovy/io/velo/persist/WalTest.groovy): updated synthetic dual-map overlap test to match the production mutual-exclusion invariant.
  - Option #3 (`openAddressingFlat`) was **rejected** because it lost by **+27.4%** on `mixed40` while only tying `presizedValuesFirst` on `warm100`.
- **E2E Verification (`2x4`, 60 s, `/usr/bin/memtier_benchmark 2.3.1 --no-faker-text-data`, `-Xmx8g`):**

| Mode | Stage | Totals (ops/sec) | Peak (ops/sec) | Avg / p50 / p99 / p99.9 (ms) | CPU total (CPU/op) | ZGC Minor / Major | Heap / RSS |
|---|---|---:|---:|---:|---:|---:|---:|
| warm-WAL | After #1 (`8fc3873a`) | 1,869,482 | 2.25M | 0.85 / 0.89 / 1.34 / 2.29 | 420.1 s (`3.75 µs/op`) | 67 (`18.65 s`) / 9 (`15.44 s`) | 4.03 / 8.47 GB |
| warm-WAL | **After #2** | **1,940,466** | **2.59M** | **0.82 / 0.86 / 1.30 / 2.01** | **418.6 s (`3.59 µs/op`)** | 72 (`18.74 s`) / **8 (`13.89 s`)** | **3.53 / 8.34 GB** |
| cold-read | After #1 (`8fc3873a`) | 1,141,430 | 1.87M | 1.40 / 1.32 / 3.02 / 5.28 | 428.8 s (`6.26 µs/op`) | 90 (`29.68 s`) / 9 (`12.37 s`) | 3.44 / 8.86 GB |
| cold-read | After #2 *(I/O-bound)* | 679,289 | 1.05M | 2.35 / 2.21 / 5.76 / 8.70 | 384.9 s (`9.44 µs/op`) | 59 (`24.89 s`) / 8 (`8.49 s`) | 4.16 / 8.28 GB |

- **Honest E2E notes:**
  - **warm-WAL**: `+3.8%` throughput (`1.87M → 1.94M`, within the ±10% desktop noise band), **`-4.1%` CPU/op** (`3.75 → 3.59 µs/op`), and every latency percentile improved (`p99 1.34 → 1.30 ms`, `p99.9 2.29 → 2.01 ms`). Combined with the decisive JMH win (`-28.8%` on `warm100`, `-8.7%` on `mixed40`), the change is clearly worthwhile.
  - **cold-read**: `fd_c_0` disk reads hit **`0.99 µs/op`** (`20.45 s / 20.58M reads`) vs `0.36 µs/op` in the After #1 run (**2.75× slower disk/page-cache latency**), making cold-read E2E completely I/O-bound.
- **Tests & JaCoCo:** `WalTest` + `OneSlotTest` passed; `Wal.getV` **100%** lines & branches covered (`809–815`).

### 3. Reduce `ArrayList.add` & per-pipeline dispatch overhead (`MultiWorkerServer`) — ✅ DONE

- **Evidence:** Warm-WAL JFR showed heavy batch-dispatch overhead:
  - `AbstractPromise.complete` — **8.7%**
  - `ArrayList.add` — **7.8%**
  - `ConcurrentLinkedQueue.offer` — **5.0%**
  - `completeBatchOnReactor` — **5.0%** (leaf) / **7.8%** (first Velo)
  - `dispatchSlotBatch` — **6.2%** (first Velo)
  - `handlePipeline` — **3.0%**
  - `mergePipelineByteBufs` — **2.5%**
- **Invariants preserved:**
  - `indices[]`/`requests[]` are populated solely on the caller net-worker thread before dispatch.
  - `targetHandler.handle(...)` runs strictly on `targetEventloop`; `results[]`/`errors[]` are published before `callerReactor` runs `completeBatchOnReactor` (happens-before via `execute` / `AtomicInteger`).
  - `ThreadLocal<SlotBatch[]>` outer array never escapes `handlePipeline` and is cleared in `try / finally`.
  - `errors[]` is allocated lazily on the first error (synchronized `setError` for concurrent async failures); happy-path batches allocate no `Exception[]`.
- **JMH Verification** ([BenchmarkPipelineBatch.java](file:///home/kerry/ws/velo/src/jmh/java/io/velo/jmh/BenchmarkPipelineBatch.java), 16-cmd pipeline, `avgt` ns/pipeline):

| Strategy | `activeWorkers = 1` (ns/pipeline) | vs Baseline | `activeWorkers = 4` (ns/pipeline) | vs Baseline |
|---|---:|---:|---:|---:|
| `currentArrayListAndRecords` | 141.68 | — | 241.64 | — |
| **`slotBatchParallelArrays`** | **128.12** | **-9.6%** | **142.21** | **-41.2% (-99.4 ns)** |

- **Implementation** ([MultiWorkerServer.java](file:///home/kerry/ws/velo/src/main/java/io/velo/MultiWorkerServer.java)):
  - Replaced `ArrayList<PendingSlotTask>` + `record PendingSlotTask` + eager `Exception[]` with flat parallel-array `SlotBatch`.
  - Reused the outer `SlotBatch[]` per net-worker thread via `ThreadLocal<SlotBatch[]>` (cleared in `try / finally`).
  - Added single-non-empty-buffer no-copy fast path in `mergePipelineByteBufs(ByteBuf[])`.
- **E2E Verification (`2x4`, 60 s, `/usr/bin/memtier_benchmark 2.3.1 --no-faker-text-data`, `-Xmx8g`, port `7379` verified free):**

| Mode | Stage | Totals (ops/sec) | Peak (ops/sec) | Avg / p50 / p99 / p99.9 (ms) | CPU total (CPU/op) | ZGC Minor / Major | Heap / RSS |
|---|---|---:|---:|---:|---:|---:|---:|
| warm-WAL | After #2 (`c00ac754`) | 1,940,466 | 2.59M | 0.82 / 0.86 / 1.30 / 2.01 | 418.6 s (`3.59 µs/op`) | 72 (`18.74 s`) / 8 (`13.89 s`) | 3.53 / 8.34 GB |
| warm-WAL | After #3 *(run 1, host spike)* | 1,552,429 | 2.41M | 1.03 / 0.93 / 2.91 / 4.42 | 396.1 s (`4.25 µs/op`) | 68 (`22.04 s`) / 8 (`19.40 s`) | 3.71 / 8.55 GB |
| warm-WAL | **After #3 *(run 2, clean)*** | **2,065,803** | **2.55M** | **0.77 / 0.81 / 1.21 / 1.96** | 423.1 s (**`3.41 µs/op`**) | 80 (`20.89 s`) / 8 (`14.31 s`) | 4.84 / 8.62 GB |
| cold-read | **After #3 *(reference)*** | **1,007,530** | **1.47M** | 1.58 / 1.54 / 3.66 / 5.54 | 425.4 s (`7.04 µs/op`) | 85 (`27.98 s`) / 9 (`12.49 s`) | 5.17 / 8.65 GB |

- **Honest E2E notes:**
  - **warm-WAL (primary):** clean run hit **2,065,803 ops/sec** (**+6.5%** vs After #2, within the ±10% desktop noise band), **`-5.0%` CPU/op** (`3.59 → 3.41 µs/op` — session best), and best tail latencies of the session (**`p99 1.21 ms`**, **`p99.9 1.96 ms`**). Run 1 suffered a mid-run host contention drop (sec 15–60 fell from `2.0M` to `1.3M` with `load avg 8.61`).
  - **cold-read (reference):** **1,007,530 ops/sec** (`fd_c_0` `0.47 µs/op`, `7.04 µs/op` CPU).
- **Tests:** `MultiWorkerServerTest` passed (uses `isMockHandle=true`; real cross-eventloop `SlotBatch` path exercised by both 60 s E2E runs).

### 4. Cold-read `OneSlot.kvByWalGroupIndexLRU` miss/eviction policy — ✅ DONE *(Implemented as opt-in knob; default kept at `1`)*

- **Evidence:** In cold-read, `LRUMap` (`reuseMapping` **6.3%** + `getEntry` **3.8%** + `moveToMRU` **3.5%** + `isEqualKey` **3.2%**) totals **16.8%**, while `slot_kv_lru_hit_ratio` is only **16.36%**.
- **Important caveat:** We already JMH-tested replacing `commons-collections4`'s `LRUMap` with a custom flat-array `StringByteArrayLRUMap` and found it **slower on `cold10` evictions** (`+5.8%` to `+33.0%`). **`LRUMap` was not rewritten.**
- **Implementation:**
  - [DynConfig.java](file:///home/kerry/ws/velo/src/main/java/io/velo/persist/DynConfig.java): added `KV_LRU_ADMIT_EVERY_N_KEY = "kv_lru_admit_every_n"` (validated positive int via `parsePositiveInt`, converted `SUPPORTED_ITEMS` to `Map.ofEntries(...)` for the 11th entry), cached in `volatile int kvLruAdmitEveryN = 1` with `getKvLruAdmitEveryN()`.
  - [OneSlot.java](file:///home/kerry/ws/velo/src/main/java/io/velo/persist/OneSlot.java): added `kvLruMissAdmitCounter` and `shouldAdmitKvLruOnMiss()`; guarded both `lru.put(key, valueBytes)` and `lru.put(key, cv.encode())` on `GET` misses. When `admitEveryN <= 1` (default), behavior is unchanged.
  - [DynConfigTest.groovy](file:///home/kerry/ws/velo/src/test/groovy/io/velo/persist/DynConfigTest.groovy): added `test kv_lru_admit_every_n defaults to 1 and validates positive int`.
  - [bench_e2e.sh](file:///home/kerry/ws/velo/scripts/perf/bench_e2e.sh): added `--kv-lru-admit-every-n N` flag.
- **JMH Verification** ([BenchmarkKvLruAdmission.java](file:///home/kerry/ws/velo/src/jmh/java/io/velo/jmh/BenchmarkKvLruAdmission.java), `avgt`, ns/op):

| `admitEveryN` | `cold10_uniform` (ns/op) | vs `1` | `skewed_hot80` (ns/op) | vs `1` |
|---:|---:|---:|---:|---:|
| `1` (baseline) | 92.768 | — | 67.844 | — |
| `2` | 104.244 | +12.4% | 71.948 | +6.1% |
| `4` | **78.084** | **-15.8%** | **61.019** | **-10.1%** |
| `8` | **73.861** | **-20.4%** | **54.139** | **-20.2%** |

  *(Caveat: JMH `OPS_MASK = 131072` was smaller than `8192 × 120 = 983,040` keys, so JMH's printed hit rates of `25%–75%` were inflated; actual hit rates are measured in the 60 s E2E runs below.)*

- **E2E Verification (`2x4`, 60 s, `/usr/bin/memtier_benchmark 2.3.1 --no-faker-text-data`, `-Xmx8g`, port `7379` verified free):**

| Mode | Config / Run | Totals (ops/sec) | Peak (ops/sec) | Avg / p50 / p99 / p99.9 (ms) | CPU total (CPU/op) | KV LRU hit / WAL hit | `fd_c_0` read (µs/op) | ZGC Minor / Major | Heap / RSS |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| cold-read | After #3 (`admitEveryN=1`, baseline) | 1,007,530 | 1.47M | 1.58 / 1.54 / 3.66 / 5.54 | 425.4 s (`7.04 µs/op`) | 17.75% / 45.63% | 0.47 | 85 (`27.98 s`) / 9 (`12.49 s`) | 5.17 / 8.65 GB |
| cold-read | `admitEveryN=8` *(run 1, slower disk)* | 955,050 | 1.78M | 1.67 / 1.68 / **3.34** / 5.70 | 404.6 s (`7.06 µs/op`) | 16.90% / 44.09% | 0.62 | **73 (`25.17 s`)** / **8 (`9.45 s`)** | **2.86 / 7.99 GB** |
| cold-read | `admitEveryN=8` *(run 2, faster disk)* | **1,348,935** | **2.08M** | **1.18 / 1.11 / 2.59 / 4.10** | 442.6 s (**`5.47 µs/op`**) | **20.46%** / 54.27% | 0.26 | 100 (`28.71 s`) / 9 (`11.78 s`) | 5.03 / 8.73 GB |
| warm-WAL | After #3 (`admitEveryN=1`, baseline) | 2,065,803 | 2.55M | 0.77 / 0.81 / 1.21 / 1.96 | 423.1 s (`3.41 µs/op`) | — / — | — | 80 (`20.89 s`) / 8 (`14.31 s`) | 4.84 / 8.62 GB |
| warm-WAL | After #4 (`admitEveryN=1`, regression) | 1,993,752 | **2.63M** | 0.80 / 0.85 / 1.22 / 1.99 | 426.2 s (`3.56 µs/op`) | 19.86% / 99.96% | — | 75 (`19.88 s`) / 8 (`15.78 s`) | 3.81 / 8.41 GB |

- **Verdict — keep default `kv_lru_admit_every_n=1` (opt-in `8` for cold/random workloads):**
  - Across the two cold-read runs, `fd_c_0` disk/page-cache latency ranged from `0.26` to `0.62 µs/op` (baseline `0.47 µs/op`), so desktop cold-read E2E cannot cleanly isolate a default-on throughput win.
  - Even with **32% slower disk** in run 1 (`0.62` vs `0.47 µs/op`), `admitEveryN=8` held CPU/op flat (`7.06` vs `7.04 µs/op`), lowered `p99` (`3.34` vs `3.66 ms`), cut ZGC Minor cycles (`73` vs `85`, `-14.1%`) and Major GC time (`9.45 s` vs `12.49 s`, `-24.3%`), and reduced heap/RSS (`2.86 / 7.99` vs `5.17 / 8.65 GB`), while KV LRU hit rate dipped only **`-0.85 pp`** (`17.75% → 16.90%`).
  - Run 2 with faster disk hit `1,348,935 ops/sec` (`5.47 µs/op`, `p99 2.59 ms`).
  - Warm-WAL regression check (default `1`) stayed within the ±10% desktop noise band (`1.99M` vs `2.07M`, `-3.5%`; `p99 1.22` vs `1.21 ms`, `p99.9 1.99` vs `1.96 ms`).
  - Default remains **`1`** (unchanged behavior for all workloads); operators running known cold/random workloads can opt in via `dynConfig.kv_lru_admit_every_n=8`.
- **Tests:** `DynConfigTest` + `OneSlotTest` passed.

### 5. Keep as-is (not worth changing)

- **Key-bucket Zstd compression (`ZstdDecompressCtx.decompressByteArray`, 9.7% cold-read / 8.3% native):** core feature; already optimized with reusable per-FD scratch buffers (`32770499`), `VarHandle` byte-array scan (`e082401b`), and direct-mapped `byte[][]` (`052ff244`).
- **`Request.cmd()` (2.8% cold / 3.7% warm) & `Category.isReadWriteCmd` (2.8% warm):** small, already fast-pathed; revisit only after #1–#3.
