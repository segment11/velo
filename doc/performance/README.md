# Velo performance test

For repeatable end-to-end benchmarks (warm-WAL and cold-read modes, HTTP metrics collection, and JFR profiling), see [e2e_bench_guide.md](./e2e_bench_guide.md) and [scripts/perf/bench_e2e.sh](../../scripts/perf/bench_e2e.sh).

For sample Prometheus metrics captured during these runs, see [doc/monitoring/README.md](../monitoring/README.md).

## Environment

- CPU: 13th Gen Intel(R) Core(TM) i5-13600K (20 threads, max 5.10 GHz, L2 20 MiB, L3 24 MiB)
- Memory: 62 GiB RAM (`MemTotal: 65,572,248 kB`)
- SSD: Samsung SSD 980 PRO 1TB (NVMe, `nvme0n1`, 931.5G)
- OS: Ubuntu 24.04.4 LTS (Linux `7.0.0-44-generic`)
- JDK: OpenJDK 21.0.9 (Temurin)
- JVM flags: `-Xmx8g -Xms8g -XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=64m`
- Benchmark client: `memtier_benchmark 2.1.4` (`kerry/generate-faker-value` branch with `--faker-text-data`)
- Commit: `9e94a6d0` (`main`)

TIPS: Use fio to test your disk performance, for example:

```shell
fio --name=randread --ioengine=libaio --iodepth=32 --rw=randread --bs=4k --direct=1 --size=1G --numjobs=1 --runtime=60
```

## Recent Performance Changes

The benchmark results below reflect the recent series of performance and buffer-allocation optimizations on `main`:

- **Persistence I/O & caching** (`18721aaf`, `c686e362`, `5b1587e5`, `9c2a61bb`, `ee4538a4`)
  - Use positional `FileChannel` read/write in `Wal`, `ChunkFdReadWrite`, and `KeyBucketFdReadWrite` to avoid shared position locking/seeking.
  - Replace boxed `Integer` `LRUMap` with primitive `IntByteArrayLRUMap` in persist FDs.
  - Reuse `ZstdCompressCtx` / `ZstdDecompressCtx` in `KeyBucketFdReadWrite`.
  - Add `manage slot <N> persist-and-clear-wal` for deterministic cold-read benchmarking.
- **Request & pipeline hot path** (`573e340e`, `8e9a069f`, `aab824d2`, `607f1b04`, `bfbe85eb`, `149d6bc0`, `1507a42b`, `587c0462`)
  - Batch cross-eventloop pipeline dispatch per slot worker, bypass `CompletableFuture`, and reuse a single promise + `ByteBuf[]` per pipeline.
  - Expand `BulkReply` length cache and lazily allocate batch counters.
  - Fast-path ASCII command parsing in `Request.fastCmd`, avoid `keyString` allocation for `x_repl` prefix checks in `parseSlots`, and short-circuit empty WAL maps and hot ACL category checks.
  - Remove rolling CKMS quantiles from the `request_time` Prometheus summary (leaving `request_time_count` and `request_time_sum`).
- **Netty ByteBuf removal** (`895b33bb`, `a543c41f`, `c76f6c42`)
  - Replace Netty `ByteBuf` with ActiveJ `ByteBuf` in `decode`/`persist` and `java.nio.ByteBuffer` in `rdb`, dropping the `netty-buffer` dependency.
- **Cold-read lookup & cache follow-ups** (`47a27fae`, `991147a8`, `32770499`, `e082401b`, `052ff244`)
  - Replace `OneSlot.kvByWalGroupIndexLRU` outer `HashMap<Integer, LRUMap>` with a plain `LRUMap[]` array (plus bounds guards for uninitialized mock instances).
  - Reuse per-FD scratch `byte[4096]` buffers (`decompressDstBuf`, `readDstBuf`) in `KeyBucketFdReadWrite.readOneBucketForReadOnly` while keeping key-bucket compression intact.
  - Scan raw key-bucket `byte[]` directly with `VarHandle` (`LONG_BE` / `SHORT_BE`) in `KeyBucket` on read-only lookups, avoiding `new KeyBucket(...)` and `ByteBuffer.wrap`.
  - Use a direct-mapped `byte[bucketsPerSlot][]` cache in `KeyBucketFdReadWrite` when `maxSize >= bucketsPerSlot` (default `bucket.lruPerFd.percent=100`) and in `warmUp()`, eliminating hash probing and doubly-linked LRU updates.

## Benchmark Results

Common workload settings across all runs:

- `memtier_benchmark`: `-t 4 -c 25 --pipeline=16 --ratio=1:10 --data-size=256 --test-time=15 --key-pattern=R:R --distinct-client-seed --faker-text-data`
- Dataset: `1,000,000` unique keys per slot (`estimateKeyNumber=10000000`, `kv.lru.maxSize=100000` per slot, clamped to `12 × 8192 = 98,304`/slot)

### Summary Comparison

| Scenario | Topology (`net×slotW/slots`) | Total Keys | Mode | Totals (ops/sec) | Sets (ops/sec) | Gets (ops/sec) | Avg (ms) | p50 (ms) | p99 (ms) | p99.9 (ms) | Bandwidth (KB/s) | WAL hit share | KV LRU hit | KB LRU hit |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `1x1` baseline | `1×1/1` | 1M | cold-read (`--clear-wal`) | 273,686.98 | 24,882.96 | 248,804.02 | 5.84 | 5.28 | 14.21 | 21.50 | 45,528.08 | 16.57% | 11.52% | 90.78% |
| `2x4` warm-WAL | `2×4/4` | 4M | warm-WAL | 1,943,377.88 | 176,673.73 | 1,766,704.15 | 0.82 | 0.74 | 1.45 | 2.56 | 324,863.84 | 99.92% | 10.49% | 70.78% |
| `2x4` cold-read | `2×4/4` | 4M | cold-read (`--clear-wal`) | 695,517.83 | 63,232.24 | 632,285.59 | 2.30 | 2.02 | 5.50 | 8.10 | 116,265.95 | 10.98% | 10.71% | 86.59% |

All GET operations returned hits (`0.00` misses/sec).

### 1. `1x1` Cold-Read Baseline

```bash
scripts/perf/bench_e2e.sh \
  --net-workers 1 --slot-workers 1 --slot-number 1 \
  --keys-per-slot 1000000 --kv-lru-ratio 10 \
  --clear-wal --build
```

- Throughput: **273,687 ops/sec** (`24,883` SET/s, `248,804` GET/s, `45.5 MB/s`)
- Latency: avg `5.84 ms`, p50 `5.28 ms`, p99 `14.21 ms`, p99.9 `21.50 ms`
- Cache & persistence counters:
  - `wal_key_count`: `311,506`, `persist_key_count`: `1,000,000`, `chunk_segment_used_count`: `40,346`
  - `slot_kv_wal_hit_total`: `618,393` (16.57% share)
  - `slot_kv_lru_hit_total`: `358,690`, `slot_kv_lru_miss_total`: `2,755,653` (11.52% hit rate)
  - `fd_k_0_lru_hit_counter`: `2,503,427`, `fd_k_0_lru_miss_counter`: `254,333` (90.78% hit rate)
  - `fd_c_0_read_count_total`: `2,755,653` (`11.29 GB` read, `112.3 ms` total)
  - `fd_k_0_read_count_total`: `259,915` (`1.84 GB` read, `159.9 ms` total)
  - Disk usage: WAL `536.9 MB`, chunk `178.9 MB`, key loader `1.07 GB`

### 2. `2x4` Warm-WAL

```bash
scripts/perf/bench_e2e.sh \
  --net-workers 2 --slot-workers 4 --slot-number 4 \
  --keys-per-slot 1000000 --kv-lru-ratio 10
```

- Throughput: **1,943,378 ops/sec** (`176,674` SET/s, `1,766,704` GET/s, `324.9 MB/s`)
- Latency: avg `0.82 ms`, p50 `0.74 ms`, p99 `1.45 ms`, p99.9 `2.56 ms`
- Cache & persistence counters:
  - `wal_key_count`: `3,997,726`, `persist_key_count`: `4,480`, `chunk_segment_used_count`: `168`
  - `slot_kv_wal_hit_total`: `26,480,612` (99.92% share)
  - `slot_kv_lru_hit_total`: `2,270`, `slot_kv_lru_miss_total`: `19,371` (10.49% hit rate)
  - `fd_k_0_lru_hit_counter`: `18,481`, `fd_k_0_lru_miss_counter`: `7,628` (70.78% hit rate)
  - Disk usage: WAL `2.15 GB`, chunk `55.2 MB`, key loader `3.68 GB`

### 3. `2x4` Cold-Read (with JFR & GC Log)

```bash
scripts/perf/bench_e2e.sh \
  --net-workers 2 --slot-workers 4 --slot-number 4 \
  --keys-per-slot 1000000 --kv-lru-ratio 10 \
  --clear-wal --jfr --gc-log --keep
```

- Throughput: **695,518 ops/sec** (`63,232` SET/s, `632,286` GET/s, `116.3 MB/s`)
- Latency: avg `2.30 ms`, p50 `2.02 ms`, p99 `5.50 ms`, p99.9 `8.10 ms`
- Cache & persistence counters (aggregated across 4 slots):
  - `wal_key_count`: `844,486`, `persist_key_count`: `4,000,000`, `chunk_segment_used_count`: `164,010`
  - `slot_kv_wal_hit_total`: `1,041,605` (10.98% share)
  - `slot_kv_lru_hit_total`: `904,641`, `slot_kv_lru_miss_total`: `7,538,882` (10.71% hit rate)
  - `fd_k_0_lru_hit_counter`: `6,535,199`, `fd_k_0_lru_miss_counter`: `1,012,141` (86.59% hit rate)
  - `fd_c_0_read_count_total`: `7,538,882` (`30.88 GB` read, `3,446.1 ms` total)
  - `fd_k_0_read_count_total`: `1,037,167` (`7.73 GB` read, `1,314.8 ms` total)
  - `fd_k_0_after_read_compress_time_total_us`: `4,023,331 us`, `fd_k_0_after_lru_read_decompress_time_total_us`: `5,458,348 us`
  - Disk usage: WAL `2.15 GB`, chunk `726.3 MB`, key loader `4.30 GB`

#### JFR Top Frames (`2x4` cold-read)

- `jdk.ExecutionSample` (131 samples) — top leaf frames:
  - `ZstdDecompressCtx.decompressByteArray` — `39` (`29.8%`)
  - `org.apache.commons.collections4.map.LRUMap.reuseMapping` — `14` (`10.7%`)
  - `io.velo.persist.IntByteArrayLRUMap.findIndex` — `9` (`6.9%`)
  - `io.velo.decode.Request.cmd()` — `6` (`4.6%`)
  - `io.velo.persist.KeyBucketFdReadWrite.readByBuffer` — `4` (`3.1%`)
- `jdk.NativeMethodSample` (746 samples) — top leaf frames:
  - `sun.nio.ch.EPoll.wait` — `467` (`62.6%`)
  - `ZstdDecompressCtx.decompressByteArray0` — `84` (`11.3%`)
  - `UnixFileDispatcherImpl.pread0` — `74` (`9.9%`)
  - `ZstdCompressCtx.compressByteArray0` — `55` (`7.4%`)
  - `SocketDispatcher.write0` — `32` (`4.3%`)

#### ZGC Summary (`2x4` cold-read)

- Generational ZGC pauses were consistently sub-millisecond (`0.005 ms` – `0.011 ms` in the final cycles).
- `Allocation Stalls: 0` across all reported cycles.
- Heap used at end of run: `2.79 GB` (with `-Xmx8g -Xms8g`).

## Observations

- **Warm-WAL vs cold-read**: Scaling from `1x1` cold-read (`273.7K ops/s`) to `2x4` cold-read (`695.5K ops/s`) delivers ~**2.54×** throughput and cuts p99 latency from `14.21 ms` to `5.50 ms`. With warm WAL (`99.92%` WAL hit share), `2x4` reaches **1.94M ops/s** at `1.45 ms` p99.
- **Cold-read bottlenecks**: On `2x4` cold-read, Zstd key-bucket decompression/compression (`~30%` of Java execution samples, `~18.7%` of native samples combined) and `pread0` chunk/bucket reads (`9.9%` of native samples) dominate CPU time, followed by LRU map lookups (`LRUMap.reuseMapping` for the KV LRU and `IntByteArrayLRUMap.findIndex` for persist FDs).
- **Compression efficiency**: With `--faker-text-data` (256B values) and a 1 KB Zstd dictionary trained in ~10 ms during warmup, value compression achieved a `~0.779` ratio (`~1.55 us` avg compress, `~0.69 us` avg decompress), and key-bucket recompression achieved a `~0.041` ratio.

## Follow-Up Cold-Read Optimization Progression (`a6eadf98` → `052ff244`)

Apples-to-apples `2x4` cold-read runs (`--test-time 20`, `--clear-wal`, `-Xmx8g`, key-bucket compression **enabled**), measured with `/usr/bin/memtier_benchmark 2.3.1` (`--no-faker-text-data`):

| Stage | Totals (ops/sec) | Peak (ops/sec) | Avg / p50 (ms) | CPU / op | `fd_k_0` decompress / hit | ZGC Minor / 1M ops | Eliminated JFR frames |
|---|---:|---:|---:|---:|---:|---:|---|
| Baseline (`a6eadf98`) | 640,799 | ~811K | 2.49 / 2.45 | 14.10 µs | 1.023 µs | 3.59 | — |
| + `LRUMap[]` + scratch buf + `VarHandle` (`e082401b`) | 830,190 | ~1.09M | 1.92 / 1.78 | 11.07 µs | 0.523 µs | 2.11 | `KeyBucket.<init>` + `getValueXByKey` → `0%` |
| + Direct-mapped `byte[][]` (`052ff244`) | **870,407** | **1.13M** | **1.83 / 1.58** | **10.69 µs** | **0.444 µs** | **2.07** | `IntByteArrayLRUMap` (`12.3%` → `0%`) |

### Key Deltas (`a6eadf98` → `052ff244`)

- **+35.8%** total ops/sec (`640.8K → 870.4K`, peaking **1.13M ops/s** on cold-read)
- **-24.2%** CPU per op (`14.10 µs → 10.69 µs`)
- **-56.6%** `fd_k_0` decompress time per hit (`1.023 µs → 0.444 µs`)
- **-42.3%** ZGC minor cycles per 1M ops (`3.59 → 2.07`)
- Remaining top Java leaf frames on `052ff244` (`jdk.ExecutionSample`, 149 samples): `LRUMap.reuseMapping` (`8.7%`), `ArrayList.add` (`6.7%`), `ZstdDecompressCtx.decompressByteArray` (`6.7%`), `HashMap.getNode` (`5.4%`), `ByteBuf.wrap` (`4.7%`), `OneSlot.get` (`4.7%`), `Zstd.getFrameContentSize` (`4.0%`).

> **Note on `OneSlot` `LRUMap` vs custom `StringByteArrayLRUMap`:** A JMH comparison across 8,192 WAL groups showed a flat-array `StringByteArrayLRUMap` is faster on hit-heavy workloads (`warm90`: `-18.9%` to `-26.0%`), but slower on cold evictions (`cold10`: `+5.8%` at size `12`, `+33.0%` at size `64`), so `commons-collections4`'s `LRUMap` was intentionally kept.
