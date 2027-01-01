# Round 2 Performance Optimization Summary (`824ad3f8` → `4982efa7`)

Clean 60-second `2x4` benchmark and JFR verification after completing the outer-layer CPU, allocation, `ThreadLocal`, and JNI optimization series on top of `f18de540`.

## Environment & Conditions

- **Workload:** `/usr/bin/memtier_benchmark --no-faker-text-data -t 4 -c 25 --pipeline=16 --ratio=1:10 --data-size=256 --test-time 60 --jfr --gc-log`
- **Topology:** `net=2`, `slotWorkers=4`, `slots=4`, `keys/slot=1,000,000` (`4M` total), `kv.lru.maxSize/slot=100,000`, `-Xmx8g`
- **Pre-run host check (clean):** `loadavg 0.68 2.24 2.99`, CPU `97.38%` idle (`0.05%` iowait), `nvme0n1` `0.90%` util (`4 r/s`, `0 w/s`), `46 GiB` free RAM, port `7379` free, no stray `velo`/`memtier` processes.

## Optimization Commits in This Round

| Commit | Target | Change | Key JFR Effect |
|---|---|---|---|
| `824ad3f8` | `Wal` short value map | Pre-size `delayToKeyBucketShortValues` with `shortValueSizeTrigger` (`loadFactor=0.5f`) | Avoids resize on short-value warmup |
| `4b86bf4c` | `GGroup`/`SGroup.parseSlots` | Exact-capacity `ArrayList<>(1/2/n/0)` instead of default `Object[10]` | Dropped out of Top 15 |
| `8cfe3b9f` | `ShardOwner.current()` | Dense copy-on-write `threadId` index (`span <= 256`), `ThreadLocal` fallback | `3.3%` → **0 samples** in `ThreadLocalMap.getEntryAfterMiss` |
| `b3d038f9` | `Request.cmd()` | Eagerly resolve `private final String cmd` at construction; merge `handlePipeline` loops | `14.0%` (#1 warm) / `4.9%` (cold) → **dropped out of Top 15** |
| `41d7e305` | `Zstd.getFrameContentSize` | Pure-Java RFC 8878 frame header parser with JNI fallback | `5.4%` leaf / `0.7%` native → **0 samples in both** |
| `e8b4378a` | `acquirePendingByWorkerArray()` | Dense copy-on-write `threadId` index replacing `ThreadLocal<SlotBatch[]>` | **0 samples** in `ThreadLocalMap.getEntryAfterMiss` |
| `d43d98f1` | `mergePipelineByteBufs` / `ByteBuf.wrap` | Defer RESP2 `BulkReply` encoding; write directly into single merged pipeline `byte[]` | Cold `mergePipelineByteBufs` `5.7%` & `ByteBuf.wrap` `4.2%` → **dropped out of Top 15** |
| `a0ecd1be` | `BulkReply.encodedLength()` | Pure-arithmetic `decimalDigits(int)` instead of second `numToBytes` call | Cold `encodedLength()` `2.9%` → **dropped out of Top 15** |
| `248ea8fa` | `OneSlot.java:1664` | Slice already-encoded bytes from `segmentBytes` on LRU miss instead of `cv.encode()` | Avoids full re-encode on admitted misses |
| `4982efa7` | `SlotBatch.add` | Per-net-worker `NetWorkerScratch` pool (max 64 `SlotBatch` + reusable arrays) | Warm `SlotBatch.add` `8.1%` → **1.7%**; ZGC minor cycles `76` → **`60`** |

Skipped after code/JFR verification:
- `CompressedValue.decode`: all decoded fields are actively used on `GET`.
- `Wal.keyString` / `KeyHash.hash`: already called once per request inside `BaseCommand.slot(byte[], int)`, and `Wal.keyString` must preserve UTF-8 decoding.

## Clean 60s `2x4` E2E Comparison (`f18de540` Baseline vs `4982efa7` HEAD)

### Warm-WAL

| Version | Totals (ops/sec) | Peak (ops/sec) | Avg (ms) | p50 (ms) | p99 (ms) | p99.9 (ms) | ZGC Minor | `fd_k_0` / `fd_c_0` Read |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| Baseline `f18de540` | 2,097,130 | 2.59M | 0.77 | 0.78 | 1.34 | 2.58 | 79 | — |
| `4b86bf4c` (after `parseSlots`) | 2,162,812 | 2.50M | 0.74 | 0.77 | 1.29 | 2.53 | 85 | `83.7 ms` / `69.4 ms` |
| `b3d038f9` (after `ShardOwner` + `Request.cmd`) | 2,013,853 | 2.51M | 0.79 | 0.82 | 1.34 | 2.90 | 80 | `66.2 ms` / `61.5 ms` |
| `d43d98f1` (after Zstd + `BulkReply` direct) | **2,243,424** | **2.88M** | **0.71** | **0.75** | 1.23 | **2.26** | 78 | `121.9 ms` / `132.2 ms` |
| `248ea8fa` (after `encodedLength` + `OneSlot` slice) | 2,189,812 | 2.71M | 0.73 | 0.76 | 1.32 | 2.80 | 76 | `103.2 ms` / `91.8 ms` |
| **`4982efa7` (clean run)** | **2,184,775 (+4.2%)** | **2.69M** | **0.73 (-5.2%)** | **0.78** | **1.22 (-8.7%)** | **2.35 (-8.9%)** | **72 (-8.9%)** | `101.9 ms` / `82.5 ms` |

### Cold-Read (`--clear-wal`)

| Version | Totals (ops/sec) | Avg (ms) | p50 (ms) | p99 (ms) | p99.9 (ms) | ZGC Minor | `fd_k_0` / `fd_c_0` Read | Note |
|---|---:|---:|---:|---:|---:|---:|---|---|
| Baseline `f18de540` | 853,510 | 1.87 | 1.82 | 4.35 | 7.04 | 74 | page-cache warm | reference |
| `4b86bf4c` | 1,223,820 | 1.30 | 1.22 | 2.75 | 5.60 | 98 | `1.01 s` / `8.85 s` | page-cache warm |
| `b3d038f9` | 881,831 | 1.81 | 1.50 | 12.42 | 24.96 | 77 | `9.41 s` / `10.65 s` | partial disk cold |
| `d43d98f1` | 718,859 | 2.22 | 1.50 | 25.09 | 47.10 | 62 | `31.48 s` / `10.64 s` | full NVMe cold ramp |
| `248ea8fa` | 744,254 | 2.15 | 1.43 | 24.45 | 49.41 | 66 | `28.53 s` / `10.41 s` | full NVMe cold ramp |
| **`4982efa7` (clean run)** | **751,535** *(steady `1.16–1.38M` after 38s)* | 2.13 | 1.46 | 21.63 | 48.64 | **65 (-12.2%)** | `35.81 s` / `11.61 s` | full NVMe cold ramp (4 GB `fd_k_0` reads) |

> **Cold-read I/O sanity note:** Even on an idle host (`97.4%` CPU idle, `nvme0n1` `0.9%` util), `--clear-wal` flushes ~4 GB of fresh key-bucket files (`fd_k_0`, `4.3 GB`). Reading `~1.05M` random blocks from NVMe until the Linux page cache warms up takes ~`35 s` (`0–20s` at `30k–276k ops/s`), after which throughput jumps to **`1.16–1.38M ops/sec`** (matching the earlier page-cache-warm `4b86bf4c` run of `1.22M`).

## Remaining Hotspots (`4982efa7` Clean JFR)

- **Warm-WAL (`548` samples):**
  1. `java.util.HashMap.getNode` (`Wal.getV`) — **23.9%**
  2. `ZstdDecompressCtx.decompressByteArray` — **11.5%**
  3. `CompressedValue.decompress(Dict)` — **7.5%**
  4. `completeBatchOnReactor$4` — **4.4%**
  5. `ConcurrentLinkedQueue.offer` — **3.6%**
  6. `XXHash64JavaUnsafe.hash` (`KeyHash.hash`) — **3.3%**
- **Cold-read (`403` samples):**
  1. `ZstdDecompressCtx.decompressByteArray` — **16.9%**
  2. `OneSlot.get` — **7.9%**
  3. `HashMap.getNode` (`Wal.getV`) — **5.7%**
  4. `AbstractHashedMap.isEqualKey` / `LRUMap.reuseMapping` — **4.2% / 3.7%**
  5. `XXHash64JavaUnsafe.hash` (`KeyHash.hash`) — **4.0%**

## Conclusion

The outer-layer micro-optimizations (protocol parsing, `ThreadLocal` elimination, JNI frame-header bypass, zero-intermediate `BulkReply` merge, `SlotBatch` pooling) **have converged**:

- **Warm-WAL** improved from `2.10M` to **`2.18M ops/sec` (+4.2%)**, with stronger tail latency (**p99 `1.34 → 1.22 ms`, -8.7%**; **p99.9 `2.58 → 2.35 ms`, -8.9%**) and fewer ZGC minor cycles (**`79 → 72`, -8.9%**, `0` allocation stalls).
- Every previously targeted framework/protocol/JNI/ThreadLocal frame has disappeared from Top 15.
- **All remaining top frames are core storage & compression engine work** (`Wal.getV`, `ZstdDecompressCtx`, `LRUMap`, `KeyHash`, ActiveJ `ConcurrentLinkedQueue`). Any further meaningful gain now requires **design-level changes** (e.g., storage layout/index structure, compression policy, or cross-thread batching model) rather than further micro-optimizations.
