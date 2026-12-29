# Velo Replication Design (v2)

**Status:** Implemented (Velo Replication v2)  
**Design Spec:** [2026-12-01-velo-replication-v2-design.md](../../docs/plans/2026-12-01-velo-replication-v2-design.md)  
**Related:** [Slot Migration Replication Model](20_slot_migration_replication_model.md), [Protocol Decoding](05_protocol_decoding_design.md), [Cluster Management](16_cluster_management_design.md)

---

## 1. Overview & Architectural Invariant

Velo Replication v2 replaces the v1 replication stack (`ReplPair`, fixed-segment `Binlog`, 5-phase `exists_*`, out-of-band `XBigStrings`, ZooKeeper `LeaderSelector`, and 2N scale-up fan-out) with a clean, self-contained, slot-isolated design under [`src/main/java/io/velo/repl/v2`](../../src/main/java/io/velo/repl/v2) and [`src/main/java/io/velo/repl`](../../src/main/java/io/velo/repl).

### Guiding Invariant

Every physical [`OneSlot`](../../src/main/java/io/velo/persist/OneSlot.java) is an independent replication unit executing on its own slot-worker thread:

- **0 or 1** [`UpstreamSession`](../../src/main/java/io/velo/repl/v2/UpstreamSession.java) — fetches snapshot and incremental binlog streams from a master or migration source.
- **0..N** [`DownstreamSession`](../../src/main/java/io/velo/repl/v2/DownstreamSession.java)s inside [`DownstreamRegistry`](../../src/main/java/io/velo/repl/v2/DownstreamRegistry.java) — serves replicas of this slot from its [`SeqBinlog`](../../src/main/java/io/velo/repl/v2/SeqBinlog.java).
- Holding both simultaneously is the entire dual-role cluster slot migration model (see [20_slot_migration_replication_model.md](20_slot_migration_replication_model.md)).

### Supported Topologies

1. **Equal-slot Master → N Replicas** (`REPLICAOF` / `SLAVEOF` / `FAILOVER` / Redis Sentinel).
2. **Dual-role Cluster Slot Migration** (`Source → Target (upstream + downstream) → Downstream Replicas`).

---

## 2. Component Map

| Component | Package | Responsibility | Execution Thread |
|---|---|---|---|
| [`SeqBinlogRecord`](../../src/main/java/io/velo/repl/v2/SeqBinlogRecord.java) | `io.velo.repl.v2` | Self-framed on-disk record `[4B payloadLen][1B type][payload][4B crc32]` and strict/lenient CRC32 decoding | Slot worker |
| [`SeqBinlog`](../../src/main/java/io/velo/repl/v2/SeqBinlog.java) | `io.velo.repl.v2` | Monotonic LSN append-only log files, rotation, retention, CRC32 torn-tail crash recovery, `onFlushDb()`, `rebase()`, parked long-poll `FetchWaiter`s | Slot worker |
| [`BinlogPayloadCodec`](../../src/main/java/io/velo/repl/v2/BinlogPayloadCodec.java) | `io.velo.repl.v2` | Binary encoders/decoders for the 7 binlog record payload types plus wire items (`WireRecordItem`, `WireBigChunkItem`) | Slot worker |
| [`Repl`](../../src/main/java/io/velo/repl/Repl.java) / [`ReplRequest`](../../src/main/java/io/velo/repl/ReplRequest.java) | `io.velo.repl` | 21-byte `"X-REPL"` header framing/decoding, `ReplReply`, `ReplReplyFromBytes`, structured `Repl.error(...)` | Network / Slot worker |
| [`ReplMessageType`](../../src/main/java/io/velo/repl/v2/ReplMessageType.java) / [`ReplErrorCode`](../../src/main/java/io/velo/repl/v2/ReplErrorCode.java) / [`ReplPayloads`](../../src/main/java/io/velo/repl/v2/ReplPayloads.java) | `io.velo.repl.v2` | Explicit 1-byte opcodes, structured 1-byte error codes, and typed request/response wire payloads | Network / Slot worker |
| [`BigStringStaging`](../../src/main/java/io/velo/repl/v2/BigStringStaging.java) | `io.velo.repl.v2` | Ordered 256 KiB chunk staging into `.tmp` files and atomic rename commit into `BigStringFiles` | Slot worker |
| [`SnapshotItem`](../../src/main/java/io/velo/repl/v2/SnapshotItem.java) / [`SnapshotReader`](../../src/main/java/io/velo/repl/v2/SnapshotReader.java) / [`SnapshotApplier`](../../src/main/java/io/velo/repl/v2/SnapshotApplier.java) | `io.velo.repl.v2` | Unified 1-phase logical snapshot cursor (`DICTS → BUCKETS → WAL → DONE`) and idempotent applier with inline chunked big strings | Slot worker |
| [`UpstreamSession`](../../src/main/java/io/velo/repl/v2/UpstreamSession.java) | `io.velo.repl.v2` | Explicit client state machine (`INIT → HANDSHAKING → SNAPSHOT → STREAMING → CLOSED`), single readiness invariant, backoff reconnect, checkpoint persistence | Slot worker |
| [`UpstreamTransport`](../../src/main/java/io/velo/repl/v2/UpstreamTransport.java) / [`TcpClient`](../../src/main/java/io/velo/repl/TcpClient.java) | `io.velo.repl.v2` / `io.velo.repl` | Outbound ActiveJ `TcpSocket` transport decoding `X-REPL` frames via `ReplDecoder` directly into `UpstreamSession.onMessage` | Slot worker eventloop |
| [`DownstreamSession`](../../src/main/java/io/velo/repl/v2/DownstreamSession.java) / [`DownstreamRegistry`](../../src/main/java/io/velo/repl/v2/DownstreamRegistry.java) | `io.velo.repl.v2` | Session table keyed strictly by 64-bit `sessionId`, snapshot cursor ownership, sync/deferred long-poll `FETCH`, inline big-string expansion, `WAIT` listeners | Slot worker |
| [`RoleController`](../../src/main/java/io/velo/repl/v2/RoleController.java) / [`LocalPersistSlotRoleOperations`](../../src/main/java/io/velo/repl/v2/LocalPersistSlotRoleOperations.java) / [`RoleTransitionState`](../../src/main/java/io/velo/repl/RoleTransitionState.java) | `io.velo.repl.v2` / `io.velo.repl` | Zero-ZooKeeper 2-phase node role transition state machine (`PREPARING → PREPARED → COMMITTING → STABLE`), write fencing, crash recovery, dual-role migration hooks | Coordinator + per-slot `runOnSlot` |
| [`XGroup`](../../src/main/java/io/velo/command/XGroup.java) | `io.velo.command` | Thin (~260-line) server-side `X-REPL` frame dispatcher to `DownstreamRegistry` + `GET x_repl,...` admin helpers | Slot worker |
| [`WGroup`](../../src/main/java/io/velo/command/WGroup.java) | `io.velo.command` | Event-driven Redis `WAIT numreplicas timeout` backed by the per-slot write table and `DownstreamRegistry.registerAckListener` / `registerCloseListener` | Slot worker |

---

## 3. Wire Protocol (`X-REPL` v2)

### Frame Layout

[`Repl`](../../src/main/java/io/velo/repl/Repl.java) encodes and decodes a fixed **21-byte header** followed by a variable-length payload (max payload `MAX_CONTENT_LENGTH = 64 MiB`):

```text
+---------------+---------------+---------+-----------+---------------+---------------+
| 6B "X-REPL"   | 8B sessionId  | 2B slot | 1B opcode | 4B payloadLen | payload bytes |
+---------------+---------------+---------+-----------+---------------+---------------+
```

- `sessionId` is a freshly generated non-zero 64-bit random identifier per `UpstreamSession` instance. Sessions are never keyed by `(host, port)`, eliminating collisions across reconnects or co-located replicas.
- Every frame carries an explicit 1-byte [`ReplMessageType`](../../src/main/java/io/velo/repl/v2/ReplMessageType.java) opcode — there is no length-based message overloading.

### Explicit Message Opcodes (`ReplMessageType`)

| Code | Opcode | Direction | Payload (`ReplPayloads.*`) | Semantics |
|---|---|---|---|---|
| `1` | `HELLO` | Slave → Master | `HelloPayload(slotNumber, bucketsPerSlot, announceAddr, savedReplId, savedLsn)` | In-band topology/capability check and incremental-vs-snapshot negotiation (replaces v1 `JedisPoolHolder` polling). |
| `2` | `HI` | Master → Slave | `HiPayload(mode, replId, baseLsn, headLsn, masterReadonly, serveSlot)` | `mode` is `INCREMENTAL (1)` or `FULL_SNAPSHOT (2)`. Validates compatibility and establishes `(replId, baseLsn)`. |
| `3` | `SNAPSHOT_NEXT` | Slave → Master | `SnapshotNextPayload(maxBytes)` | Pulls the next paginated logical snapshot batch from `DownstreamSession.snapshotCursor`. |
| `4` | `SNAPSHOT_DATA` | Master → Slave | `SnapshotDataPayload(done, batchBytes)` | Carries an encoded `SnapshotBatch` (`DICT`, `BIG_CHUNK`, `KV_ENTRY` items). |
| `5` | `FETCH` | Slave → Master | `FetchPayload(fromLsn, maxBytes, waitMs)` | Long-poll incremental binlog fetch; also acknowledges `fromLsn` for `WAIT` and serves as the liveness heartbeat. |
| `6` | `FETCH_BATCH` | Master → Slave | `FetchBatchPayload(replId, headLsn, nextLsn, masterReadonly, serveSlot, recordBytes)` | Encoded `WireItem` stream (`WireBigChunkItem` + `WireRecordItem`). Empty `recordBytes` on idle long-poll timeout. |
| `7` | `BYE` | Bidirectional | `ByePayload` (0 bytes) | Requests immediate session teardown. |
| `8` | `BYE_ACK` | Bidirectional | `ByeAckPayload` (0 bytes) | Confirms teardown. |
| `9` | `ERROR` | Master → Slave | `ErrorPayload(ReplErrorCode, message)` | Structured error response. |

### Structured Error Codes (`ReplErrorCode`)

| Code | Name | Meaning | Slave Recovery Action |
|---|---|---|---|
| `1` | `INCOMPATIBLE` | `slotNumber` or `bucketsPerSlot` mismatch or malformed request | Log error and transition to `CLOSED` (no retry storm). |
| `2` | `LSN_EXPIRED` | Requested `fromLsn < binlog.earliestLsn()` | Clear saved checkpoint → `HANDSHAKING` → `FULL_SNAPSHOT`. |
| `3` | `REPLID_MISMATCH` | Master `replId` changed (e.g., promotion or post-snapshot rebase) | Clear saved checkpoint → `HANDSHAKING` → `FULL_SNAPSHOT`. |
| `4` | `NOT_SERVING` | Slot is uninitialized or `isServingSlotForDownstream() == false` | Transition to `CLOSED`. |
| `5` | `INTERNAL` | Unexpected server-side error | Reconnect with capped exponential backoff. |
| `6` | `RETRYABLE` | Transient: the slot is not served *yet* (a migration target still catching up), the session is unknown (a registration race), or a parked `FETCH` was cancelled (the registry was closed by a failover, a demotion prepare or a slot release, or the session was evicted while idle — bug 100.3) | Re-handshake with backoff. A cancelled fetch is never the terminal answer: the next `HELLO` carries it (`NOT_SERVING`) when the slot really stopped being served. |

---

## 4. Sequential Binlog (`SeqBinlog` & `SeqBinlogRecord`)

Each `OneSlot` owns a [`SeqBinlog`](../../src/main/java/io/velo/repl/v2/SeqBinlog.java) stored under `<slotDir>/binlog/`:

- **Metadata file (`binlog.meta`):** 32 bytes `[8B "VBINLOG2"][8B big-endian replId][8B big-endian replId2][8B big-endian secondReplOffset]` (backward-compatible with legacy 16-byte files, which default to `replId2 = 0, secondReplOffset = -1`), written atomically via temp-file rename.
- **Log files:** Zero-padded `binlog-<20-digit startLsn>.log`. A logical sequence number (`lsn`) is the exact monotonic byte offset within `replId`.
- **Self-framed on-disk record ([`SeqBinlogRecord`](../../src/main/java/io/velo/repl/v2/SeqBinlogRecord.java)):**
  ```text
  [4B payloadLen (big-endian)][1B recordType][payload (payloadLen bytes)][4B crc32]
  ```
  `crc32` covers `[4B payloadLen][1B recordType][payload]`. Max payload length is 64 MiB.

### Record Types (`SeqBinlogRecord.Type`)

| Code | Type | Payload (`BinlogPayloadCodec.*`) | Notes |
|---|---|---|---|
| `1` | `WAL_PUT` | `WalPutPayload` | Key put or delete tombstone with seq, bucketIndex, keyHash, encoded CV. |
| `2` | `BIG_STRING_REF` | `BigStringRefPayload` | Compact metadata reference `(uuid, bucketIndex, keyHash, key, cvEncoded)`; large value bytes are never duplicated in binlog files. |
| `3` | `DICT` | `DictPayload` | Zstd dictionary `(keyPrefixOrSuffix, seq, dictBytes)`. |
| `4` | `DYN_CONFIG` | `DynConfigPayload` | Per-slot dynamic config update `(key, value)`. |
| `5` | `ACL_UPDATE` | `AclUpdatePayload` | ACL rule update lines. |
| `6` | `FLUSH` | `FlushPayload` | Monotonic `FLUSHDB` marker. |
| `7` | `UPDATE_SEQ` | `UpdateSeqPayload` | Master sequence and timestamp watermark. |

### Key Design Properties

- **Isolated writer & sealed reader channels:** One dedicated `FileChannel` writes to the active file. Sealed files are read through a bounded LRU cache (`READ_CHANNEL_CACHE_MAX = 16`) of read-only `FileChannel`s. The active writer channel is never inserted into the cache, eliminating channel-aliasing and eviction hazards.
- **Rotation & retention:** When appending would exceed `binlogOneFileMaxLength`, `SeqBinlog` seals the active file and opens `binlog-<headLsn>.log`. Oldest sealed files beyond `binlogFileKeepMaxCount` are deleted.
- **Startup crash recovery:** On open, `SeqBinlog` scans the latest log file record by record via `SeqBinlogRecord.tryDecode(...)`, truncating any partial/corrupt tail bytes and setting `headLsn = activeStartLsn + validBytes`.
- **Monotonic `FLUSHDB` (`onFlushDb()`):** Deletes sealed files strictly older than the active file, appends a `FLUSH` record, and keeps `headLsn` monotonic so live replicas stay synchronized without offset resets.
- **PSYNC2 continuity (`resetTo` & `shiftReplId`):**
  - Normal slaves mirror incoming `FETCH_BATCH` records into their local `SeqBinlog` (initialized at `baseLsn` via `resetTo(activeReplId, pendingBaseLsn)` upon snapshot completion) so they retain a rolling replica backlog aligned with the master's exact LSNs.
  - On master promotion (`commitSlotAsMaster`), `SeqBinlog.shiftReplId(newReplId)` keeps all existing files and `headLsn` continuous while recording `replId2 = oldReplId` and `secondReplOffset = headLsn` in `binlog.meta`.
- **Rebase (`rebase(long newReplId)`):** Delegates to `resetTo(newReplId, 0L)`: cancels all parked `FetchWaiter`s, deletes all existing log files, clears secondary PSYNC2 history, assigns a new non-zero `replId`, persists `binlog.meta`, and opens a fresh `binlog-00000000000000000000.log` at `headLsn = 0`. Used after a migration target finishes an upstream snapshot.
- **Long-poll waiters (`FetchWaiter`):** Parked waiters are notified immediately inside `append(...)`, or cancelled on `rebase(...)` / `cleanUp()`.

---

## 5. Unified Logical Snapshot & Inline Chunked Big Strings

### Single-Phase Snapshot (`SnapshotReader` / `SnapshotApplier`)

When `HI` returns `HiMode.FULL_SNAPSHOT`, master captures `baseLsn = seqBinlog.headLsn()` and attaches a [`SnapshotReader`](../../src/main/java/io/velo/repl/v2/SnapshotReader.java) cursor to the `DownstreamSession`. Concurrent writes after `baseLsn` append to `SeqBinlog` and replay during `STREAMING`; `putIfSeqBigger` / `removeIfSeqBigger` deduplicate overlaps.

`SnapshotReader.nextBatch(maxBytes)` advances deterministically through four stages without leaking storage internals onto the wire or writing pagination state into user keyspace:

1. **`DICTS`:** All `DictMap` dictionaries ordered superseded-first and active-last (ascending by `seq` within each group), preserving `Dict.keyPrefixOrSuffix`. Slave applies via `DictMap.putDictIfNotExist(...)`.
2. **`BUCKETS`:** Iterates `KeyLoader` buckets `0 .. bucketsPerSlot - 1`, emitting live non-expired `(key, cv)` entries as `KvEntryItem`.
3. **`WAL`:** Iterates WAL groups `0 .. walGroupNumber - 1`, emitting buffered entries and delete tombstones so newer WAL state overrides earlier bucket entries.
4. **`DONE`:** Terminal stage returning `SnapshotBatch(done = true, items)`.

`SnapshotApplier` applies `KvEntryItem` entries with `appendToBinlog = false` so bulk snapshot ingestion does not bloat the receiving slot's own `SeqBinlog`.

### Inline Chunked Big Strings (`BigStringStaging`)

Both snapshot transfer (`SnapshotItem.BigChunkItem`) and live incremental streaming (`BinlogPayloadCodec.WireBigChunkItem`) carry big-string bytes **inline** immediately ahead of their metadata commit record:

```text
BIG_CHUNK(uuid, bucketIndex, keyHash, totalLen, offset=0,    bytes[256 KiB])
BIG_CHUNK(uuid, bucketIndex, keyHash, totalLen, offset=256K, bytes[256 KiB])
...
-> KV_ENTRY / BIG_STRING_REF(key, cv)
```

- **Master side:** When `SnapshotReader` or `DownstreamRegistry` encounters a big-string entry (`cv.isBigString()` or `BIG_STRING_REF`), it reads the backing file from `BigStringFiles` in 256 KiB chunks (`BigStringStaging.DEFAULT_CHUNK_SIZE`) and emits them inline right before the commit item. If the backing file was already overwritten or deleted by a newer write, master skips emitting the stale value (the newer overwriting record is ahead in `SeqBinlog`).
- **Slave side ([`BigStringStaging`](../../src/main/java/io/velo/repl/v2/BigStringStaging.java)):**
  - Writes ordered chunks to `<bigStringDir>/<bucketIndex>/<uuid>_<keyHash>.tmp`.
  - On the final chunk (`writtenBytes == totalLength`), closes the channel and atomically renames `.tmp` into place via `BigStringFiles.commitStagedFile(...)`.
  - Any bounds mismatch, out-of-order chunk, incomplete transfer at batch boundary, or disk `IOException` aborts immediately, deletes `.tmp`, leaves `appliedLsn` unchanged, keeps `canRead = false`, and triggers reconnect with backoff.
  - Only after atomic file commit does `SnapshotApplier` / `UpstreamSession` invoke `oneSlot.putIfSeqBigger(...)`. If a newer local entry causes `putIfSeqBigger` to return `false`, any unreferenced staged file is cleaned up.

---

## 6. `UpstreamSession` State Machine & Long-Poll Streaming

[`UpstreamSession`](../../src/main/java/io/velo/repl/v2/UpstreamSession.java) owns the outbound replication lifecycle on the slot worker thread:

```text
INIT ──▶ HANDSHAKING ──▶ SNAPSHOT ──▶ STREAMING ──▶ CLOSED
              ▲              │            │
              └──── reconnect / error ────┘
```

All state invariants live inside `transitionTo(State next)`:

- **`INIT → HANDSHAKING`:** Marks `caughtUp = false`, calls `oneSlot.setCanRead(false)`, purges leftover `.tmp` files via `bigStringStaging.purgeAll()`, connects via `UpstreamTransport` ([`TcpClient`](../../src/main/java/io/velo/repl/TcpClient.java)), and sends `HELLO` with the persisted `(savedReplId, savedAppliedLsn)` from `CheckpointStore` (backed by `MetaChunkSegmentIndex`).
- **`HANDSHAKING → SNAPSHOT`:** On `HI(FULL_SNAPSHOT)`, clears persisted checkpoint, flushes `oneSlot`, and loops `SNAPSHOT_NEXT(maxBytes = 1 MiB)` → `SNAPSHOT_DATA` until `done == true`. On completion:
  - If `binlogOn` is enabled (dual-role migration target), calls `seqBinlog.rebase(0L)` so any existing downstream replicas cleanly re-sync from the newly populated snapshot.
  - Persists `(activeReplId, pendingBaseLsn)` and transitions to `STREAMING`.
- **`HANDSHAKING / SNAPSHOT → STREAMING`:** Loops `FETCH(fromLsn = appliedLsn, maxBytes = 1 MiB, waitMs = 1000)`. Request timeout is `fetchWaitMs + fetchTimeoutGraceMs` (default `1000 + 4000 = 5000 ms`). On every `FETCH_BATCH` (data or empty idle heartbeat):
  1. Decodes and applies `WireItem`s (`WireBigChunkItem` → `BigStringStaging`, `WireRecordItem` → `OneSlot` + optional relay to `SeqBinlog`).
  2. Persists `appliedLsn = nextLsn`.
  3. If `!serveSlot`, transitions to `CLOSED`.
  4. Evaluates the **single readiness invariant**:
     ```java
     boolean nowCaughtUp = (batch.headLsn() - this.appliedLsn) <= catchUpLagBytes; // default 64 KiB
     this.caughtUp = nowCaughtUp;
     setSlotCanRead(nowCaughtUp);
     ```
- **`→ CLOSED`:** Sends best-effort `BYE`, cancels timers, closes `TcpClient`, purges `.tmp` files, clears `caughtUp`, and invokes the close callback.

### Reconnect Backoff

Transient network errors, request timeouts, or I/O failures schedule reconnect with capped exponential backoff: `200 ms → 400 ms → 800 ms → 1600 ms → 3200 ms → 5000 ms` (`INITIAL_BACKOFF_MS = 200`, `MAX_BACKOFF_MS = 5000`), resuming incrementally via `HELLO(savedReplId, savedAppliedLsn)`.

---

## 7. `DownstreamRegistry`, Long-Poll `FETCH`, and Event-Driven `WAIT`

[`DownstreamRegistry`](../../src/main/java/io/velo/repl/v2/DownstreamRegistry.java) manages all replicas connected to a slot:

- **Session identity:** Stored in `Map<Long, DownstreamSession>` keyed strictly by `sessionId`. A session is bound to the `replId` of its `HELLO` (`DownstreamSession.replId()`): its `ackedLsn` is an offset in *that* stream. After a rebase the stale session is no longer a caught-up replica (`replicasAtOrAbove`, `OneSlot.downstreamAllCaughtUp()`) until it re-handshakes, and its next `FETCH` is answered `ERROR(REPLID_MISMATCH)` instead of being taken as an acknowledgement or read at a mid-record offset (bug 100.2).
- **`HELLO` validation (PSYNC2):** Checks `isServingSlotForDownstream()` (`NOT_SERVING`), `slotNumber` & `bucketsPerSlot` (`INCOMPATIBLE`), and chooses `HiMode.INCREMENTAL` iff either:
  1. **Primary match:** `savedReplId == binlog.replId() && savedLsn >= binlog.earliestLsn() && savedLsn <= binlog.headLsn()`, or
  2. **Secondary (PSYNC2) match:** `binlog.replId2() != 0L && savedReplId == binlog.replId2() && savedLsn >= binlog.earliestLsn() && savedLsn <= binlog.secondReplOffset() && savedLsn <= binlog.headLsn()`.
  Otherwise returns `HiMode.FULL_SNAPSHOT` with a fresh `SnapshotReader`.
- **Node-wide bandwidth throttling ([`ReplFlowMonitor`](../../src/main/java/io/velo/repl/v2/ReplFlowMonitor.java)):** `LocalPersist` owns a shared 1-second tumbling-window `ReplFlowMonitor` configured by `repl.maxTransferBytesPerSecond` (`ConfForSlot.ConfRepl.maxReplTransferBytesPerSecond`, default `0` = unlimited). When enabled, `handleSnapshotNext` and non-caught-up `handleFetch` (`headLsn - fromLsn > catchUpLagBytes`) reserve byte budget (refunding unused bytes) and return a non-blocking `DeferredResult` paced via `TimerScheduler` when the window is exhausted. Caught-up live `FETCH` and `WAIT` always bypass throttling.
- **Two-path `FETCH` handling (`HandleResult`):**
  1. Updates `session.ackedLsn = fromLsn` and immediately wakes any `WAIT` listeners satisfied by the new `ackedLsn`.
  2. Rejects `fromLsn < binlog.earliestLsn()` with `ERROR(LSN_EXPIRED)` or `fromLsn > binlog.headLsn()` with `ERROR(INCOMPATIBLE)`.
  3. **Fast path (`SyncResult`):** When `fromLsn < binlog.headLsn()`, reads complete records from `SeqBinlog`, expands any `BIG_STRING_REF` records inline into `WireBigChunkItem` + `WireRecordItem`, and returns synchronously with zero `CompletableFuture` / `AsyncReply` allocation. The byte budget (`maxBytes`, 1 MiB by default) is enforced on the **expanded** wire size as well as on the on-disk read: a `BIG_STRING_REF` is ~100 B on disk but up to 1 MiB on the wire, so the batch stops before the record whose unit (one `BIG_STRING_REF` with all of its chunks) would push it past the budget, the first unit always goes in, and `nextLsn` is recomputed over the on-disk bytes of the included records only (bug 100.1 — an unbounded expansion stalled a replica behind ~50 big strings for good).
  4. **Long-poll path (`DeferredResult`):** When `fromLsn == binlog.headLsn()` and `waitMs > 0`, parks a `PendingFetch` waiter on `SeqBinlog` with a slot-eventloop timer. `SeqBinlog.append(...)` wakes it immediately; timer expiry returns an empty `FETCH_BATCH` heartbeat; `SeqBinlog.rebase(...)` completes it with `ERROR(REPLID_MISMATCH)`.
- **Immediate teardown:** `BYE` or socket disconnect (`onDisconnect(sessionId)`) immediately cancels any parked `PendingFetch`, drops any `SnapshotReader`, and removes `sessionId` from the registry — no 60-second reaper delay.
- **Event-driven `WAIT` ([`WGroup`](../../src/main/java/io/velo/command/WGroup.java)):** The net worker keeps a
  per-slot write table in `VeloUserDataInSocket.lastLsnBySlot`. Each write's slot and binlog LSN arrive on the `Request`
  and are applied by the net worker when the reply reaches it, merged with `max` per slot; `wait` is a pipeline barrier,
  so the table is complete before the command runs. `WAIT numreplicas timeout` reads it and answers with the number of
  **distinct replicas** that are at or above the target LSN in **every** written slot (`registry.replicasAtOrAbove(lsn)`,
  the size of the intersection) — at once when that count already reaches `numreplicas`. Otherwise it registers a
  per-ack listener and a close listener on each written slot's registry (`registerAckListener` /
  `registerCloseListener`), evaluates the intersection on one coordinator thread, arms the timeout on that thread's
  loop, and cancels every listener on its owning slot worker once the reply settles. Matching Redis 7.2's
  `c->woff` semantics, the net worker retains the table across `WAIT` replies (including timeouts), so a retried
  `WAIT` continues waiting for the connection's last-written LSNs; each slot entry is bound to the slot's
  `replId` so a `SeqBinlog.rebase()` supersedes stale entries and allows smaller post-rebase LSNs to replace them.
  Two rules follow Redis 7.2's `waitCommand`: a
  written slot that was released or has no registry can never be caught up, so the reply is 0 (the replica error when
  the written slot is as slave); and a session without
  recorded writes waits on offset 0 — its count is the distinct online replicas, given at once when it reaches
  `numreplicas`, otherwise the wait blocks for the timeout (no deadline when it is 0) and wakes when a replica comes
  online. Because the table is retained, the slot worker records every such unsatisfiable slot on the `Request`
  (`recordWaitUnsatisfiableSlot`) and the net worker drops exactly those entries when it produces that reply
  (`MultiWorkerServer.dropUnsatisfiableWaitSlots`, the replica error reply included) — never the whole table — so the
  later `WAIT`s of the connection reflect its live slots instead of answering by that rule for good (bug 101 C1). Verified against Redis 7.2.14 with one replica attached:
  `doc/bug_reviews/logs/20261222_224910_wgroup_differential_redis72_bug_97_wait_replica.log`.

---

## 8. `RoleController` & 2-Phase Role Transitions

[`RoleController`](../../src/main/java/io/velo/repl/v2/RoleController.java) (wired to `LocalPersist` via [`LocalPersistSlotRoleOperations`](../../src/main/java/io/velo/repl/v2/LocalPersistSlotRoleOperations.java)) replaces the v1 ZooKeeper `LeaderSelector` with a zero-ZooKeeper, durable 2-phase state machine persisted in `<persistDir>/role-transition.json` ([`RoleTransitionState`](../../src/main/java/io/velo/repl/RoleTransitionState.java)).

### Transition Lifecycle

```text
PREPARING ──▶ PREPARED ──▶ COMMITTING ──▶ STABLE (file cleared)
    │                            │
    ▼ (prepare failure)          ▼ (commit failure)
 ABORTED (rollback + unfence)  FAILED_FENCED (stays write-fenced; same-direction retry allowed)
```

1. **Validate & Fence:** Rejects self-address (`isSelfAddress`), concurrent transitions, or opposite-direction transitions when `FAILED_FENCED`. Sets node-wide write fencing (`localPersist.setRoleTransitionWriteFenced(true)`).
2. **Prepare phase (`PREPARING → PREPARED`):** Executes per-slot on each slot worker thread (`prepareSlotForMaster` detaches upstream while staying readonly; `prepareSlotForSlave` closes the existing upstream session *and* the downstream sessions and marks readonly/unreadable — on a retarget (`SLAVE A → SLAVE B`) the session to A must not keep mutating the slot or flip `canRead` back on mid-transition, and its checkpoint is kept so an abort re-attaches it incrementally, bug 100.5). Any prepare failure aborts, rolls back prepared slots (`rollbackSlotOnAbort`), lifts the write fence, and restores `masterFailoverState = "no-failover"`. `begin` records what the transition started from (`RoleTransitionState.priorRole`: the node role and, for a slave, its upstream) and the rollback restores *that*: an aborted `SLAVE A → SLAVE B` retarget leaves the node a slave of A (the prepared slot is re-attached to A with its checkpoint intact, so it resumes incrementally) instead of a writable master; a state file from an older build carries no prior role and keeps the previous behaviour (bug 100.4).
3. **Commit phase (`COMMITTING → STABLE`):** Executes per-slot (`commitSlotAsMaster` rebases `SeqBinlog` with the epoch's immutable `newReplId` and enables reads/writes; `commitSlotAsSlave` attaches the new `UpstreamSession` with `binlogOn = false`). On full convergence, clears `role-transition.json`, lifts the write fence, and sets `masterFailoverState = "no-failover"`.
4. **Crash recovery (`recoverOnStartup`):** On restart, if `role-transition.json` exists:
   - `PREPARING` → aborts cleanly and rolls back — the slots *and* the node role, from the recorded `priorRole` (the node boots as `MASTER`, so without the record an interrupted promotion left `role() == MASTER` over slots that stayed readonly with no upstream, and an interrupted retarget left a master flag over slave slots).
   - `PREPARED` / `COMMITTING` → resumes and finishes committing all remaining slots idempotently using the persisted epoch targets.
   - `FAILED_FENCED` → keeps the node write-fenced until an operator or Sentinel retries the same target role.

### Public Operations

- `promoteToMaster(boolean force, Consumer<Exception> cb)` — invoked by `REPLICAOF NO ONE` / `SLAVEOF NO ONE` and Sentinel promotion. Promotes every slot matching `needsPromotion(slot)` (`upstreamSession != null || isReadonly() || !isCanRead()`).
- `demoteToSlave(String host, int port, Consumer<Exception> cb)` — invoked by `REPLICAOF host port` / `SLAVEOF host port` and Sentinel demotion.
- `attachUpstream(short slot, String host, int port)` / `detachUpstream(short slot)` — single-slot dual-role cluster migration hooks without affecting other slots or node-wide role.

---

## 9. Command & Observability Surface

- **[`XGroup`](../../src/main/java/io/velo/command/XGroup.java):** Thin server-side router dispatching inbound `HELLO`, `SNAPSHOT_NEXT`, `FETCH` (sync `ReplReply` or bridged `AsyncReply`), and `BYE` frames to `oneSlot.getDownstreamRegistry()`. Also binds `(downstreamSlot, downstreamSessionId)` into `VeloUserDataInSocket` on `HI` so socket close triggers immediate `DownstreamRegistry.onDisconnect(sessionId)`. Retains `GET x_repl,x_conf_for_slot` and `GET x_repl,slot,<N>,x_get_first_slave_listen_address`.
- **[`SGroup`](../../src/main/java/io/velo/command/SGroup.java) (`SLAVEOF`) & [`RGroup`](../../src/main/java/io/velo/command/RGroup.java) (`REPLICAOF`, `ROLE`):**
  - `REPLICAOF` / `SLAVEOF` delegate directly to `RoleController.promoteToMaster` / `demoteToSlave`.
  - `ROLE` reports `["master", headLsn, [[ip, port, ackedLsn], ...]]` from `DownstreamRegistry` or `["slave", masterHost, masterPort, linkState, appliedLsn]` from `UpstreamSession`.
- **[`FGroup`](../../src/main/java/io/velo/command/FGroup.java) (`FAILOVER`):** Supports coordinated master failover (`TO host port [FORCE]`, `ABORT`, `TIMEOUT`) using `DownstreamRegistry` and `RoleController.setMasterFailoverState(...)`.
- **[`InfoCommand`](../../dyn/src/io/velo/command/InfoCommand.groovy) (`INFO replication`):** Emits Redis- and Sentinel-compatible replication metrics sourced from `RoleController`, `SeqBinlog`, `UpstreamSession`, `DownstreamRegistry`, and `ReplFlowMonitor` (`role`, `connected_slaves`, `slaveN:ip=...,port=...,state=...,offset=...,lag=...`, `master_host`, `master_port`, `master_link_status`, `slave_repl_offset`, `master_failover_state`, `master_replid`, `master_replid2`, `master_repl_offset`, `second_repl_offset`, `repl_backlog_first_byte_offset`, `repl_backlog_histlen`, `repl_transfer_bytes_per_sec`).

---

## 10. Removed v1 Mechanisms

The v2 redesign intentionally removed the following v1 components (no compatibility layer is retained):

- **2N scale-up replication:** `ConfForGlobal.masterSlotNumber`, `LocalPersist.isAsSlaveScaleUp()`, `scaleUpGateLock` / global `canRead` fan-out, and cross-slot async apply fan-out.
- **ZooKeeper leader election:** `LeaderSelector` Curator/`LeaderLatch` integration, `ConfForGlobal.canBeLeader`, `MultiWorkerServer.doReplAfterLeaderSelect()`, and `JedisPoolHolder` config polling.
- **v1 wire/storage layer:** `ReplPair`, `ReplType`, 5-phase `exists_*` messages, out-of-band `XBigStrings` fetch queues, fixed-segment padded `Binlog`, and the 60-second `delayNeedCloseReplPairs` reaper.
