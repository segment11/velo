# Velo Metrics Monitoring Design

## Overview

Metrics are exposed through Prometheus collectors and a small HTTP management surface.
The key building blocks are:

- [`SimpleGauge`](/home/kerry/ws/velo/src/main/java/io/velo/metric/SimpleGauge.java)
- [`OneSlot.collect()`](/home/kerry/ws/velo/src/main/java/io/velo/persist/OneSlot.java)
- HTTP handling in [`RequestHandler`](/home/kerry/ws/velo/src/main/java/io/velo/RequestHandler.java)
- JVM collector registration in [`MultiWorkerServer`](/home/kerry/ws/velo/src/main/java/io/velo/MultiWorkerServer.java)

## HTTP Endpoints

Current code paths document two important HTTP usages:

- `/?metrics` for Prometheus-format metrics
- `/?manage&slot&N&view-metrics` for per-slot metric inspection

These are management-style endpoints implemented through normal request handling, not a separate admin server.

The query is parsed **positionally** (`&`-separated tokens become command args, no `=`). To let Prometheus
scrape Velo directly — it can only emit `key=value` params — [`RequestDecoder`](/home/kerry/ws/velo/src/main/java/io/velo/decode/RequestDecoder.java)
keeps only the value part of each token (after the first `=`); tokens without `=` pass through unchanged.
A single repeated key `arg` reproduces the positional command because Prometheus preserves value order within
one key, so `params: {arg: [manage, slot, '0', view-metrics]}` scrapes `/?arg=manage&arg=slot&arg=0&arg=view-metrics`.
See `monitoring/prometheus.yml`.

The old metrics README also included real sample output. That remains useful context: the exposed metrics are a mix of
custom Velo gauges, request summaries, and JVM metrics registered into the default Prometheus registry.

## Collector Model

`SimpleGauge` is a custom Prometheus collector that supports:

- directly set gauges
- dynamically computed gauges through `RawGetter`

This pattern is reused by several subsystems to publish metrics without duplicating collector plumbing.

## Metric Sources

Important current metric producers include:

- [`OneSlot`](/home/kerry/ws/velo/src/main/java/io/velo/persist/OneSlot.java) for global and slot metrics
- [`CompressStats`](/home/kerry/ws/velo/src/main/java/io/velo/CompressStats.java)
- [`DictMap`](/home/kerry/ws/velo/src/main/java/io/velo/DictMap.java)
- [`KeyAnalysisHandler`](/home/kerry/ws/velo/src/main/java/io/velo/persist/index/KeyAnalysisHandler.java)
- persistence-layer collectors such as `Chunk`, `SegmentBatch`, `FdReadWrite`, and `BigStringFiles`

## JVM Metrics

`MultiWorkerServer` registers standard JVM exporters with the default Prometheus registry:

- `StandardExports`
- `BufferPoolsExports`
- `MemoryPoolsExports`
- `GarbageCollectorExports`

## Scope Of Current Metrics

The metrics surface is broader than request counters alone. It includes:

- configuration and runtime environment values
- storage usage
- WAL and binlog positions
- LRU hit/miss statistics
- compression and dictionary metrics
- replication state

This breadth is the main reason the metrics surface should be documented separately from the pure architecture docs.

## Compression Dashboard Metrics

Compression dashboards should use the compression ratio metric as the primary signal. In Prometheus output this is
exported by `CompressStats` as `*_compression_ratio` (for example `net_compression_ratio`), where the value is:

```text
compressed_total_length / total_input_length
```

Supporting compression gauges (emitted when `totalInputLength > 0`):

- `*_total_input_length` — bytes entering compression accounting (all input, compressed or not).
- `*_raw_count` — number of items handled without compression.

Compression-only gauges (emitted when `compressedCount > 0`):

- `*_compressed_count` — number of items that were compressed.
- `*_compressed_total_length` — bytes produced by successful compression.
- `*_compressed_cost_time_total_ms` — total compression time in milliseconds.
- `*_compressed_cost_time_avg_us` — average per-item compression time in microseconds.

The key dashboard item remains `*_compression_ratio`.

Decompression gauges (emitted when `decompressedCount > 0`):

- `*_decompressed_count` — number of items that were decompressed.
- `*_decompressed_cost_time_total_ms` — total decompression time in milliseconds.
- `*_decompressed_cost_time_avg_ns` — average per-item decompression time in nanoseconds.

## Slot Hub Dispatch Counters

`SlotHub` exposes two process-lifetime dispatch counters through the `global` family:

- `global_slot_hub_post_failure_count_total` — `SlotHub.postFailureCount()`, failures observed on the submit path
- `global_slot_hub_handoff_count_total` — `SlotHub.handoffCount()`, hand-offs actually dispatched to a slot worker
  other than the caller's

Both are emitted with the global label convention `slot="-1"` and only by the first initialized slot: the values live in the
`RawGetter` of [`OneSlot.addGlobalMetricsCollect()`](/home/kerry/ws/velo/src/main/java/io/velo/persist/OneSlot.java), the same
getter that publishes `global_up_time` and `global_connected_client_count`.

### Decision: gauge raw getter over a Prometheus Counter

The counters are deliberately **not** `io.prometheus.client.Counter` instances, and this reasoning applies to any future
monotonic metric in this module:

1. **`AtomicLong` stays the single source of truth.** The multi-worker specs assert `handoffCount() == before` exactly, which
   needs an atomic snapshot read. `LongAdder.sum()` is not atomic, and simpleclient's `Counter.Child` is `DoubleAdder` backed —
   the same non-atomic-`sum()` problem. Making a Counter the source of truth would make those specs flaky; keeping both would
   mean two increments per event (double bookkeeping on the dispatch path).

2. **The hot path stays untouched.** Values are computed only when a scrape pulls `/?metrics`: the `RawGetter` runs at collect
   time, and the dispatch path keeps its single `AtomicLong` increment (one `LOCK XADD` per cross-worker hand-off). A
   `Counter.inc()` on that branch would be new per-event work for no scrape-side gain.

3. **No per-metric collector subclasses.** Adding a metric to an existing family is one `map.put` in a `RawGetter`. The
   reusable building blocks stay `SimpleGauge` + `RawGetter`; if strict `TYPE counter` semantics are ever required by a
   monitoring stack, the clean move is one generic counter-style collector next to `SimpleGauge` — not one subclass per metric.

4. **Counter typing is not missed in practice.** These series never reset mid-process, so `rate()` / `increase()` behave as
   expected, and no consumer relies on the `TYPE counter` metadata line. The codebase already ships `_total`-named gauge
   samples (`request_error_reply_count_total` under the `request_handler` family), so dashboards already read them as
   counters.

The assertion covering this is `OneSlotTest 'test global metrics expose slot hub post failure and handoff counters'`.

## Related Documents

- [Persistence](/home/kerry/ws/velo/doc/design/02_persist_layer_design.md)
- [Compression](/home/kerry/ws/velo/doc/design/07_compression_design.md)
- [Replication](/home/kerry/ws/velo/doc/design/09_replication_design.md)
