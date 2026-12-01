# Velo Replication v2 Design

**Date:** 2026-12-01
**Status:** Approved design (pre-implementation)
**Replaces:** `doc/design/09_replication_design.md` (v1 `X-REPL` / `Binlog` / `ReplPair` / `LeaderSelector`)
**Related:** `doc/design/20_slot_migration_replication_model.md`, `doc/bug_reviews/bug_95_replication_module_review_round_1.md`

---

## 1. Motivation & Design Goals

Ten review rounds of Velo's replication stack (`bug_7`, `bug_8`, `bug_54`–`58`, `bug_65`, `bug_68`, `bug_95`) repeatedly exposed bugs rooted in accidental architectural complexity rather than isolated typos:

1. **No explicit session state machine:** `XGroup` (~2,170 lines) interleaved equal-slot replication, 2N scale-up fan-out, dual-role cluster migration, and error recovery across scattered booleans (`canRead`, `isAllCaughtUp`, `isSendBye`, `scaleUpGateOpen`, `masterSlotNumber`).
2. **Storage-coupled 5-phase full sync:** `exists_dict` → `exists_big_string` → `exists_short_string` → `exists_chunk_segments` → `exists_wal` → `exists_all_done` leaked internal storage layout onto the wire and stored transient pagination state in user keyspace Sets.
3. **Out-of-band big-string side-channel:** Separating big-string pointers (`XBigStrings`) from async file fetches (`toFetchBigStringIdList` / `doFetchingBigStringIdList` / `incremental_big_string`) created readiness stalls, missing-file races, and dual-role migration relay hazards.
4. **Padded fixed-segment `Binlog` with mutable read-cache mirroring:** `marginFileOffset`, `tempAppendSegmentBytes`, and `prevRafByFileIndex` aliasing `raf` caused restart/truncate/analysis corruption.
5. **Conflated `LeaderSelector`:** ZooKeeper `LeaderLatch`, Sentinel role transitions, `JedisPoolHolder` config polling, and pub/sub notifications lived in one 950-line singleton.

### Explicit Scope & Constraints

- **Clean v2 cutover (no v1 backward compatibility):** Replace `X-REPL` wire framing and on-disk binlog format in place (keep the `"X-REPL"` magic bytes; no v1/v2 compatibility layer).
- **First-class topologies:**
  1. Equal-slot Master → N Replicas (`REPLICAOF` / `FAILOVER` / Sentinel).
  2. Dual-role Cluster Slot Migration (a `OneSlot` simultaneously holds an upstream link to the migration source and downstream links to its shard's replicas).
- **Removed completely (YAGNI):**
  - 2N scale-up replication (`ConfForGlobal.masterSlotNumber`, `LocalPersist.isAsSlaveScaleUp()`, `scaleUpReadGate`, cross-slot `isApplyAsync` fan-out).
  - Built-in ZooKeeper `LeaderLatch` auto-election (`LeaderSelector` Curator/ZK code, `MultiWorkerServer.doReplAfterLeaderSelect()`, `ConfForGlobal.canBeLeader`, `JedisPoolHolder` master-config polling).
  - Slave-of-slave outside dual-role migration.
  - 60-second `delayNeedCloseReplPairs` reaper graveyard.

---

## 2. Architecture & Component Map

### Guiding Invariant
Every physical `OneSlot` is an independent replication unit executing on its own slot-worker thread:
- **0 or 1** `UpstreamSession` (fetching from its master or migration source).
- **0..N** `DownstreamSession`s (serving its replicas).
- Holding both simultaneously is the entire dual-role migration model — no role-swap churn, no cross-slot apply fan-out.

### Components (`io.velo.repl.*`)

| Component | Responsibility | Thread |
|---|---|---|
| `SeqBinlog` | Append-only LSN-indexed log files, rotation, retention, CRC32 crash recovery, `FLUSHDB`, promotion rebase, and parked long-poll `FetchWaiter`s | Slot worker |
| `SnapshotReader` / `SnapshotApplier` | Unified logical snapshot cursor on master (dicts + buckets + WAL + inline chunked big strings) and idempotent applier on slave | Slot worker |
| `UpstreamSession` | Explicit state machine (`INIT → HANDSHAKING → SNAPSHOT → STREAMING → CLOSED`), unique `sessionId`, sole owner of `canRead` / `caughtUp`, `TcpClient` lifecycle | Slot worker |
| `DownstreamRegistry` | `Map<Long, DownstreamSession>` keyed by `sessionId`, `ackedLsn` tracking for `WAIT`, immediate teardown on `BYE`/disconnect | Slot worker |
| `XGroup` (~200 lines) | Thin RESP `X*` admin commands + `X-REPL` frame dispatch to `UpstreamSession` / `DownstreamRegistry` | Slot worker |
| `RoleController` | Node-wide `RoleTransitionState`, write fencing, `promoteToMaster`, `demoteToSlave`, `attachUpstream`, `detachUpstream` — invoked by `REPLICAOF`, `FAILOVER`, Sentinel, and `CLUSTERX` | Coordinator + per-slot `asyncRun` |

---

## 3. Wire Protocol (`X-REPL`) & `SeqBinlog`

### Wire Framing
Fixed 21-byte header (replaces v1 in place, keeping `"X-REPL"` magic):
```
[6B "X-REPL"][8B sessionId][2B slot][1B msgType][4B payloadLen][payload]
```
- `sessionId` is a freshly generated 64-bit random/SnowFlake ID per `UpstreamSession` instance (never matched by `(host, port)` `.equals()`).
- Explicit message opcodes — zero length-based overloading:

| Opcode | Direction | Payload & Semantics |
|---|---|---|
| `HELLO` | Slave → Master | `(slotNumber, bucketsPerSlot, announceAddr, savedReplId, savedLsn)` |
| `HI` | Master → Slave | `(mode: INCREMENTAL \| FULL_SNAPSHOT, replId, baseLsn, headLsn, masterReadonly, serveSlot)` |
| `SNAPSHOT_NEXT` | Slave → Master | `(maxBytes)` — pulls next batch from master's `DownstreamSession.snapshotCursor` |
| `SNAPSHOT_DATA` | Master → Slave | `(done: bool, itemCount, items[])` — typed items: `DICT`, `BIG_CHUNK`, `KV_ENTRY` |
| `FETCH` | Slave → Master | `(fromLsn, maxBytes, waitMs)` — long-poll incremental fetch and heartbeat |
| `FETCH_BATCH` | Master → Slave | `(replId, headLsn, nextLsn, masterReadonly, serveSlot, recordBytes)` — empty `recordBytes` on idle timeout |
| `BYE` / `BYE_ACK` | Bidirectional | Immediate session teardown |
| `ERROR` | Master → Slave | `(ErrorCode, message)`: `INCOMPATIBLE`, `LSN_EXPIRED`, `REPLID_MISMATCH`, `NOT_SERVING`, `INTERNAL` |

In-band capability validation in `HELLO` → `HI` replaces `JedisPoolHolder` config polling completely.

### `SeqBinlog` (Monotonic LSN Log)
- Each slot tracks `(long replId, long headLsn)` where `lsn` is the monotonic logical byte offset within `replId`.
- Files on disk: `binlog-<20-digit startLsn>.log`, rotated when the active file reaches `binlogOneFileMaxLength` (e.g., 64 MB). Older sealed files are deleted by retention count/size.
- Self-framed record layout on disk:
  ```
  [4B payloadLen][1B recordType][payload][4B crc32]
  ```
  Record types: `WAL_PUT`, `BIG_STRING_REF`, `DICT`, `DYN_CONFIG`, `ACL_UPDATE`, `FLUSH`, `UPDATE_SEQ`.
- **No segment padding, no `marginOffset`, no mutable `tempAppendSegmentBytes` mirror, no `prevRafByFileIndex` aliasing `raf`:**
  - Active writes append sequentially to one `FileChannel` and increment `headLsn`.
  - Reads open immutable read-only `FileChannel`s (cached per sealed file, never aliased with the writer) and read complete framed records from `[fromLsn, min(headLsn, fromLsn + maxBytes)]` via OS page cache.
- **Startup crash recovery:** Scan the latest `binlog-*.log` file verifying `[payloadLen][type][payload][crc32]`, truncate any torn tail bytes, and set `headLsn = fileStartLsn + validBytes`.
- **`FLUSHDB`:** Delete sealed files strictly older than the active file, keep `headLsn` monotonic, and append `FLUSH` — live replicas stay synchronized instead of breaking on offset reset.
- **Promotion rebase:** Generate a new `replId`, reset log files cleanly, and start serving downstream replicas from the new lineage.

---

## 4. Unified Logical Snapshot & Inline Chunked Big Strings

### Unified Logical Snapshot (1 Phase)
When `HI` returns `mode = FULL_SNAPSHOT`:
1. Master captures `baseLsn = binlog.headLsn()` before streaming. Any concurrent writes after `baseLsn` append to `SeqBinlog` and replay during `STREAMING`; `putIfSeqBigger` deduplicates overlaps.
2. Slave flushes `oneSlot` and pulls `SNAPSHOT_NEXT` → `SNAPSHOT_DATA` until `done == true`.
3. Master's `SnapshotCursor` (held in memory on `DownstreamSession`) advances through three internal stages:
   - **Stage 0 (`DICTS`):** All `DictMap` entries sorted superseded-first, active-last (preserving `Dict.keyPrefixOrSuffix`). Slave applies via `putDictIfNotExist`.
   - **Stage 1 (`BUCKETS`):** Iterate `KeyLoader` buckets `0 .. bucketsPerSlot - 1`, emitting live non-expired `(key, cv)` pairs.
   - **Stage 2 (`WAL`):** Iterate `Wal` groups `0 .. walGroupNumber - 1`, emitting live entries.
4. On `done == true`, slave persists `(replId, baseLsn)` in slot metadata and transitions to `STREAMING` from `baseLsn`.

### Inline Chunked Big Strings (No Side-Channel Queues)
- **On disk (`SeqBinlog`):** Master logs only compact `BIG_STRING_REF(uuid, bucketIndex, keyHash, key, cvEncoded)` metadata; multi-MB values are never duplicated in binlog files.
- **On the wire (both `SNAPSHOT_DATA` and `FETCH_BATCH`):** Whenever master emits a big-string entry, it reads the file from `BigStringFiles` and emits fixed-size chunks (e.g., 256 KB) inline immediately before the metadata commit record:
  ```
  BIG_CHUNK(uuid, bucketIndex, keyHash, totalLen, offset, bytes) × K
  → KV_COMMIT(key, cv)
  ```
  If the master's big-string file was already overwritten or expired by a newer write, master skips emitting the stale value (the newer overwriting record is already ahead in `SeqBinlog`).
- **On slave (`BigStringStaging`):**
  - Chunks write to `<bigStringDir>/<bucket>/<uuid>_<keyHash>.tmp`.
  - On the final chunk, slave atomically renames `.tmp` → `<uuid>_<keyHash>`. Any `IOException` aborts immediately (never returning swallowed `false`), deletes `.tmp`, leaves `appliedLsn` unchanged, and keeps `canRead = false`.
  - Only after the file is atomically in place does slave call `putIfSeqBigger(cv)`.
- **Dual-role migration relay:** Because the big-string file is already on disk *before* `putIfSeqBigger` executes on the migration target, `OneSlot.put` simply logs `BIG_STRING_REF` to the target's downstream `SeqBinlog` immediately — downstream replicas always find the file on disk.

---

## 5. Long-Poll Streaming, `UpstreamSession` & Migration Relay

### `UpstreamSession` State Machine
```
INIT → HANDSHAKING → SNAPSHOT → STREAMING → CLOSED
             ▲                      │
             └── reconnect / error ─┘
```
One `transitionTo(State next)` method owns all state invariants:
- **→ `HANDSHAKING`:** `caughtUp = false`, `oneSlot.setCanRead(false)`, purge any `.tmp` big-string file, send `HELLO(savedReplId, savedAppliedLsn)`.
- **→ `SNAPSHOT`:** `oneSlot.flush()`, clear saved `(replId, appliedLsn)`, stream `SNAPSHOT_NEXT` until `done == true`, persist `(replId, baseLsn)`, then → `STREAMING`.
- **→ `STREAMING`:** Loop `FETCH(fromLsn = appliedLsn, maxBytes, waitMs = 1000)`. On **every** `FETCH_BATCH` (data or empty idle heartbeat):
  1. Apply records and persist `appliedLsn = nextLsn`.
  2. Single readiness invariant:
     ```java
     boolean nowCaughtUp = (headLsn - appliedLsn) <= catchUpLagBytes;
     this.caughtUp = nowCaughtUp;
     if (oneSlot.isCanRead() != nowCaughtUp) {
         oneSlot.setCanRead(nowCaughtUp);
     }
     ```
  3. If `!serveSlot`, transition to `CLOSED`.
- **→ `CLOSED`:** Best-effort `BYE`, close `TcpClient`, purge `.tmp` files, detach from `oneSlot`.

### Long-Poll `FETCH` & `WAIT`
- `FETCH(waitMs = 1000)` doubles as the liveness heartbeat; no separate `ping`/`pong` loop is needed. Missing a reply for `waitMs + graceMs` (5 s) triggers reconnect with capped exponential backoff (200 ms → 5 s) and incremental resume via `HELLO(savedReplId, savedAppliedLsn)`.
- On master, `FETCH(sessionId, fromLsn, maxBytes, waitMs)`:
  1. Updates `session.ackedLsn = fromLsn` and immediately wakes any `WAIT` command listeners satisfied by the new `ackedLsn`.
  2. If `fromLsn < binlog.earliestLsn()` → replies `ERROR(LSN_EXPIRED)`.
  3. If `fromLsn < binlog.headLsn()` → replies **synchronously** with `FETCH_BATCH` (zero `AsyncReply` overhead under active writes).
  4. If `fromLsn == binlog.headLsn()` → parks one `FetchWaiter` (`AsyncReply`) on `SeqBinlog` with a `waitMs` slot-eventloop timer. `SeqBinlog.append()` wakes all parked waiters immediately; timer expiry sends an empty `FETCH_BATCH`.
- On `BYE` or socket close: cancel the parked `FetchWaiter` and remove `sessionId` from `DownstreamRegistry` immediately.

### Dual-Role Migration Relay
- `attachUpstream(host, port)` installs `oneSlot.upstreamSession` while keeping `downstreamRegistry` and `binlogOn = true`.
- Applied writes (including big strings) append directly to the slot's own `SeqBinlog`, immediately waking downstream `FetchWaiter`s.
- `detachUpstream()` closes `upstreamSession` and sets `readonly = false, canRead = true` at cutover without dropping downstream replicas.

---

## 6. `RoleController` & Error Handling

### `RoleController` (Replaces `LeaderSelector`)
Owns `RoleTransitionState` (2-phase validate → write-fence → prepare → commit → clear fence, startup crash-resume, and `FAILED_FENCED` same-direction recovery) with zero ZooKeeper/Curator dependency:
- `promoteToMaster(boolean force, Consumer<Exception> cb)` — `REPLICAOF NO ONE`, `FAILOVER`, Sentinel promotion. Always sets `masterFailoverState = "no-failover"` on convergence and promotes any slot with `upstreamSession != null || isReadonly() || !isCanRead()`.
- `demoteToSlave(String host, int port, Consumer<Exception> cb)` — `REPLICAOF host port`, Sentinel demotion. Always sets `masterFailoverState = "no-failover"` on convergence.
- `attachUpstream(short slot, String host, int port)` / `detachUpstream(short slot)` — `CLUSTERX` / `manage migrate_from`.

### Error Handling Matrix

| Condition | Action |
|---|---|
| `ERROR(LSN_EXPIRED)` / `ERROR(REPLID_MISMATCH)` | Clear saved `(replId, appliedLsn)` → `HANDSHAKING` → `SNAPSHOT` |
| `ERROR(INCOMPATIBLE)` / `ERROR(NOT_SERVING)` | Log clearly → `CLOSED` (no retry storm) |
| Big-string or apply `IOException` | Delete `.tmp`, keep `appliedLsn` unchanged & `canRead = false`, reconnect with backoff |
| Network drop / `FETCH` timeout | Close `TcpClient`, reconnect with capped backoff (200 ms → 5 s), resume incrementally from `(savedReplId, savedAppliedLsn)` |
| Downstream `BYE` / disconnect | Cancel `FetchWaiter`, remove `sessionId` immediately |

---

## 7. Phased Implementation & Verification

Executed on branch `redesign/repl-v2` in 5 stages (strict TDD + JaCoCo + `test_field_access_check.sh --include-methods` at every stage):

1. **`SeqBinlog`** — sequential append, rotation, retention, CRC32 torn-tail recovery, `FLUSHDB`, rebase, `FetchWaiter` wakeup/timeout.
2. **`SnapshotReader` / `SnapshotApplier` + `BigStringStaging`** — unified snapshot cursor (dicts + buckets + WAL), inline chunked big-string staging/rename, I/O error handling.
3. **`X-REPL` codec + `UpstreamSession` + `DownstreamRegistry`** — explicit state machine, long-poll `FETCH`, `WAIT` wakeup, dual-role live relay.
4. **`RoleController` + Legacy Cleanup** — wire `REPLICAOF`/`FAILOVER`/`INFO`/`WAIT`/`CLUSTERX`; delete v1 `XGroup` handlers, `LeaderSelector` ZK code, `delayNeedCloseReplPairs`, and 2N scale-up code.
5. **Multi-node E2E Verification** — live Master → Replica (full snapshot, incremental, multi-MB big strings, `FLUSHDB`, restart recovery, `WAIT`, failover) and 3-node dual-role migration (`Source → Target → Downstream`).
