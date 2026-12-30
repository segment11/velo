# E2E Performance Benchmark Guide

This guide documents how to run repeatable end-to-end benchmarks against Velo using
[bench_e2e.sh](file:///home/kerry/ws/velo/scripts/perf/bench_e2e.sh) and
[parse_jfr.py](file:///home/kerry/ws/velo/scripts/perf/parse_jfr.py).

## Prerequisites

- JDK 21 (with `jcmd` and `jfr` on `PATH` for `--jfr`)
- `redis-cli` and `curl`
- `python3`
- `memtier_benchmark` built at `~/ws/memtier_benchmark/memtier_benchmark` (override with `--memtier`)
  from [segment11/memtier_benchmark (`kerry/generate-faker-value`)](https://github.com/segment11/memtier_benchmark/tree/kerry/generate-faker-value)
  for `--faker-text-data` support (or pass `--no-faker-text-data`)
- Velo JAR built via `./gradlew jar` (or pass `--build`)

## Quick Start

### 1. `1x1` baseline (cold reads, 1M keys, 10% KV LRU)

```bash
scripts/perf/bench_e2e.sh \
  --net-workers 1 --slot-workers 1 --slot-number 1 \
  --keys-per-slot 1000000 --kv-lru-ratio 10 \
  --clear-wal --build
```

### 2. `2x4` warm-WAL (4M keys total, no WAL clear)

```bash
scripts/perf/bench_e2e.sh \
  --net-workers 2 --slot-workers 4 --slot-number 4 \
  --keys-per-slot 1000000 --kv-lru-ratio 10
```

### 3. `2x4` cold-read with JFR + GC log (p99 focus)

```bash
scripts/perf/bench_e2e.sh \
  --net-workers 2 --slot-workers 4 --slot-number 4 \
  --keys-per-slot 1000000 --kv-lru-ratio 10 \
  --clear-wal --jfr --gc-log --keep
```

## Options

| Flag | Default | Description |
|---|---:|---|
| `--net-workers N` | `2` | Number of network worker threads |
| `--slot-workers N` | `4` | Number of slot worker threads |
| `--slot-number N` | `4` | Number of slots |
| `--port N` | `7379` | TCP/HTTP listen port |
| `--keys-per-slot N` | `1000000` | Unique keys populated per slot (`total = N × slot-number`) |
| `--kv-lru-ratio PCT` | `10` | Per-slot `kv.lru.maxSize` as a percentage of `--keys-per-slot` |
| `--kv-lru-max-size N` | *(auto)* | Explicit per-slot `kv.lru.maxSize` (overrides `--kv-lru-ratio`) |
| `--estimate-key-number N` | `10000000` | `estimateKeyNumber` written to `velo.properties` |
| `--clear-wal` | off | Calls `manage slot <N> persist-and-clear-wal` after warmup to force cold reads from key buckets & chunks |
| `--threads N` | `4` | `memtier_benchmark` client threads |
| `--clients N` | `25` | Connections per thread |
| `--pipeline N` | `16` | Pipeline depth |
| `--ratio SET:GET` | `1:10` | Write:read ratio |
| `--data-size N` | `256` | Value size in bytes |
| `--test-time N` | `15` | Benchmark duration in seconds |
| `--no-distinct-client-seed` | off | Disables `--distinct-client-seed` |
| `--no-faker-text-data` | off | Disables `--faker-text-data` |
| `--no-metrics` | off | Skips HTTP metrics collection |
| `--jfr` | off | Records JFR (`settings=profile`) and runs `parse_jfr.py` |
| `--gc-log` | off | Enables ZGC pause/stall logging |
| `--build` | off | Runs `./gradlew jar` before starting Velo |
| `--work-dir DIR` | `/tmp/velo-perf-bench` | Directory for run configs, data, logs, JFR, and metrics |
| `--keep` | off | Preserves `--work-dir` after exit (deleted by default) |

## What the Script Does

1. Creates a clean run/data directory and generates `velo.properties`.
2. Starts Velo with ZGC (`-Xmx8g -Xms8g -XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=64m`).
3. Populates `keys-per-slot × slot-number` unique keys across disjoint sequential ranges (training the Zstd dictionary during warmup).
4. If `--clear-wal` is set, runs `redis-cli manage slot <N> persist-and-clear-wal` on every slot so all warmed keys reside in chunks & key buckets instead of WAL.
5. Starts JFR (if `--jfr`) and runs `memtier_benchmark` with `--key-pattern=R:R --distinct-client-seed`.
6. Fetches HTTP metrics **before** shutting down Velo:
   - Global: `http://127.0.0.1:<port>/?metrics`
   - Per-slot: `http://127.0.0.1:<port>/?manage&slot&<N>&view-metrics`
7. Prints aggregated cache hit rates (WAL hit share, KV LRU hit rate, KeyBucket `fd_k_0` LRU hit rate), file read/write counts/bytes/times, and disk usage.
8. Shuts down Velo cleanly and deletes `--work-dir` (unless `--keep`).

## Common Pitfalls

- **Always use `--distinct-client-seed` for LRU hit-rate tests.** Without it, `memtier_benchmark` clones the same RNG state across all clients (`-t 4 -c 25` = 100 clients), so every client replays the identical key sequence and inflates KV LRU hit rate to ~99%.
- **Key count and `kv.lru.maxSize` are per-slot.** With `--slot-number 4`, `1000K` per slot is `4,000K` total keys.
- **Per-WAL-group LRU floor.** In [OneSlot.java](file:///home/kerry/ws/velo/src/main/java/io/velo/persist/OneSlot.java#L310-L313), `maxSizeForEachWalGroup = max(10, kv.lru.maxSize / walGroupNumber)`. With the default `walGroupNumber = 8192`:
  - `kv.lru.maxSize = 10,000` (`100K/slot`) is clamped to `10 × 8192 = 81,920`/slot (**81.9%** effective capacity, not 10%).
  - `kv.lru.maxSize = 100,000` (`1000K/slot`) becomes `12 × 8192 = 98,304`/slot (**9.83%** effective capacity).
- **Warm-WAL vs cold-read.** Without `--clear-wal`, almost all GETs hit WAL (`99–100%`). Always pass `--clear-wal` when measuring KV LRU, KeyBucket LRU, or disk read/write behavior.
- **OS page cache.** The first cold-read run on a fresh data directory pays cold page-cache latency; subsequent runs measure warm page-cache throughput/p99.

## Standalone JFR Parsing

```bash
python3 scripts/perf/parse_jfr.py /tmp/velo-perf-bench/profile.jfr
```
