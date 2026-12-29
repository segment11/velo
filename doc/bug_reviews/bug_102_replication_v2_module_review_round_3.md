# Bug 102 — Replication v2 Module (`io.velo.repl.v2` / `io.velo.repl`) Review (Round 3)

**Module:** `io.velo.repl.v2.*`, `io.velo.repl.*`, and replication hooks in `OneSlot` / `XGroup` / `WGroup` / `FGroup` / `RGroup` / `SGroup` / `InfoCommand`
**Round:** 3
**Author:** AI agent 1
**Reviewer:** AI agent 2
**Status:** round 3 CLOSED — stage 5 re-review ACCEPTED (AI agent 2, 2026-12-29) — all 4 findings (`102.1`–`102.4`) `fixed` and ACCEPTED (`17941db5`, `d80314bd`, `6d41b2c2`, `cf83f73f`); 6-suite regression 88/88 green, JaCoCo confirmed, field-access check 0/0 — see *Re-review (AI agent 2, stage 5)* and *Residual Risk*.
**Review branch:** `review/replication-v2-r3`
**Reviewed commit:** `31cea9695cc986ca60952ad7149c50a1222203f9`

> Delta declaration: prior round doc [`bug_101_replication_v2_module_review_round_2.md`](bug_101_replication_v2_module_review_round_2.md) (CLOSED, stage 5 re-review 2 ACCEPTED) — **5 fixed / 0 won't fix / 0 open** (`101.1` `72e276ff`, `101.2` `d659ffad` + C1 `0a43b10f`, `101.3` `90f1078e`, `101.4` `85f7d9ce`, `101.5` `4096945d`); prior round 1 doc [`bug_100_replication_v2_module_review_round_1.md`](bug_100_replication_v2_module_review_round_1.md) (CLOSED) — **5 fixed / 0 won't fix / 0 open**.
> Since round 2 closed, branch `feat/repl-psync2-flow-monitor` merged at `4a7bc74b` (adding PSYNC2 `replId2` / `secondReplOffset` / `shiftReplId` / `resetTo` and node-wide `ReplFlowMonitor` bandwidth throttling).
> Not re-reported: all round 1 & round 2 findings, all prior `Notes / non-findings`, and all accepted `Residual Risk` items from `bug_100` and `bug_101` (including `replId`-at-attribution in `MultiWorkerServer.applyAttributions`, mixed-case `WAIT` rule-reply order, `SnapshotReader` per-WAL-group memory residency, `RoleController` sticky `FAILED_FENCED` / promotion-variant startup crash window / `binlogOn=true` on rollback, `Repl.MAX_CONTENT_LENGTH` 64 MiB ceiling, and `UpstreamSession` `DYN_CONFIG` null check / `SeqBinlog.readMeta` `replId == 0L`).

## Scope

Reviewed commit: `31cea9695cc986ca60952ad7149c50a1222203f9`

Files read (method + line ranges):
- `src/main/java/io/velo/repl/v2/ReplFlowMonitor.java` — full file (`acquireBudget`, `refund`, `recordUnthrottled`, `millisUntilNextWindow`, `transferredBytesPerSecond`, `rollWindowIfNeeded`, lines 1–177)
- `src/main/java/io/velo/repl/v2/SeqBinlog.java` — full file (`appendInternal`, `onFlushDb`, `rebase`, `resetTo`, `shiftReplId`, `parkWaiter`, `cancelWaiter`, `readBatch`, `recoverActiveFile`, `wakeAllWaiters`, `rotateActiveFile`, `enforceRetention`, `readMeta`, `writeMeta`, lines 1–962)
- `src/main/java/io/velo/repl/v2/SeqBinlogRecord.java` — full file (`encode`, `tryDecode`, `decode`, lines 1–227)
- `src/main/java/io/velo/repl/v2/DownstreamRegistry.java` — full file (`PendingFetch`, `PendingThrottle`, `handleHello`, `handleSnapshotNext`, `executeDeferredSnapshotNext`, `readSnapshotBatch`, `handleFetch`, `executeDeferredFetch`, `handleBye`, `onDisconnect`, `replicasAtOrAbove`, `evictStaleSessions`, `closeAll`, `buildFetchReply`, `expandReadBatch`, `expandRecord`, `scheduleThrottled`, lines 1–1166)
- `src/main/java/io/velo/repl/v2/UpstreamSession.java` — full file (`transitionTo`, `closeInternal`, `connectTransport`, `sendHello`, `sendSnapshotNext`, `sendFetch`, `handleHi`, `handleSnapshotData`, `handleFetchBatch`, `replicaBacklogBinlog`, `alignReplicaBacklogOnIncremental`, `applyRecordItem`, `handleError`, `scheduleReconnect`, `persistCheckpoint`, `clearCheckpoint`, lines 1–1138)
- `src/main/java/io/velo/repl/v2/SnapshotReader.java` — full file (`nextBatch`, `produceNextUnit`, `enqueueDicts`, `produceNextWalGroup`, `scanBucket`, `enqueueWalEntries`, `enqueueLiveCv`, lines 1–334)
- `src/main/java/io/velo/repl/v2/SnapshotApplier.java` — full file (`applyBatch`, `applyDict`, `applyBigChunk`, `applyKvEntry`, lines 1–127)
- `src/main/java/io/velo/repl/v2/BigStringStaging.java` — full file (`acceptChunk`, `purgeAll`, lines 1–230)
- `src/main/java/io/velo/repl/v2/ReplPayloads.java` — `HiMode`, `HelloPayload`, `HiPayload`, `SnapshotNextPayload`, `SnapshotDataPayload`, `FetchPayload` (lines 1–350)
- `src/main/java/io/velo/repl/v2/RoleController.java` — `promoteToMaster`, `demoteToSlave`, `resumePendingRoleTransition`, `attachUpstream`, `detachUpstream`, `runTwoPhaseTransition`, `onPrepareComplete`, `executeCommitPhase`, `onCommitComplete`, `abortBeforeCommit`, `reattachStableSlaveSlots`, `rollbackInterruptedPreparingOnStartup`, `finishFailedFenced`, `dispatchOnSlots` (lines 1–1250)
- `src/main/java/io/velo/repl/v2/LocalPersistSlotRoleOperations.java` — full file (lines 1–220)
- `src/main/java/io/velo/repl/RoleTransitionState.java` — full file (lines 1–243)
- `src/main/java/io/velo/repl/Repl.java` — full file (`buffer`, `decode`, lines 1–240)
- `src/main/java/io/velo/repl/TcpClient.java` — full file (`connect`, `send`, `close`, lines 1–200)
- `src/main/java/io/velo/decode/ReplDecoder.java` — full file (`tryDecodeOne`, `tryDecode`, lines 1–94)
- `src/main/java/io/velo/command/XGroup.java` — full file (`handleReplRequest`, `handleHello`, `handleSnapshotNext`, `handleFetch`, `timerSchedulerFor`, `toCommandResult`, `handleBye`, lines 1–274)
- `src/main/java/io/velo/command/WGroup.java` — full file (`cmdWait`, `distinctOnlineReplicas`, lines 1–350)
- `src/main/java/io/velo/command/FGroup.java` — `failover`, `flushdb` (lines 1–273)
- `src/main/java/io/velo/command/RGroup.java` — `role` (lines 690–770)
- `src/main/java/io/velo/command/SGroup.java` — `slaveof` (lines 795–875)
- `dyn/src/io/velo/command/InfoCommand.groovy` — full file (`parseSlots`, `handle`, `server`, `replication`, lines 1–422)
- `src/main/java/io/velo/persist/OneSlot.java` — `DownstreamRegistry` wiring (lines 265–310), `isServingSlotForDownstream` / `attachUpstream` / `detachUpstream` (lines 415–560), `handleReplSubTasks` (lines 1290–1335), `prepareForMasterRole` / `commitAsMasterRole` / `prepareForSlaveRole` / `commitAsSlaveRole` / `addUpstream` / `dropUpstream` / `downstreamAllCaughtUp` (lines 2690–2910)
- `src/main/java/io/velo/persist/LocalPersist.java` — `replFlowMonitor` (lines 370–377), `currentThreadFirstOneSlot` / `firstOneSlot` (lines 721–761)
- `src/main/java/io/velo/MultiWorkerServer.java` — `handleReplRequest`, `handleRequest` (lines 525–575)
- `src/main/java/io/velo/SocketInspector.java` — `onDisconnect` downstream cleanup (lines 1120–1165)

Reference docs (ground truth):
- `AGENTS.md`
- `doc/design/09_replication_design.md` (Velo Replication Design v2, updated for PSYNC2 `replId2` and `ReplFlowMonitor`)
- `doc/bug_reviews/bug_100_replication_v2_module_review_round_1.md`
- `doc/bug_reviews/bug_101_replication_v2_module_review_round_2.md`
- Redis 7.2 PSYNC2 / `INFO replication` semantics (`~/ws/redis/src/replication.c`, `~/ws/redis/src/server.c`)

---

## Finding 1 (Bug 102.1): `DownstreamRegistry.handleHello` does not cancel an active `PendingThrottle`, allowing a stale throttle timer from a prior connection to silently consume and drop the first batch of a re-handshaken session's `SnapshotReader`

**Severity:** High
**Class:** Correctness / Concurrency
**Status:** `CONFIRMED (reproduced)`

### Cited files / lines
```java
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:438-445
        var existing = sessions.get(sessionId);
        if (existing != null) {
            cancelPendingFetch(sessionId);
            existing.setSnapshotCursor(null);
        }

        long currentReplId = binlog.replId();
        var session = new DownstreamSession(sessionId, req.announceAddr(), currentReplId, clockMs.getAsLong());
```
```java
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:534-558
    private WireReply executeDeferredSnapshotNext(long sessionId, int requestedMaxBytes) {
        var session = sessions.get(sessionId);
        if (session == null) {
            return errorReply(ReplErrorCode.RETRYABLE, "Unknown session: " + sessionId);
        }
        ...
        var cursor = session.snapshotCursor();
        if (cursor == null) {
            return errorReply(ReplErrorCode.INTERNAL, "No active snapshot cursor for session " + sessionId);
        }
        ...
        var reply = readSnapshotBatch(session, cursor, effectiveMax);
```
```java
// src/main/java/io/velo/repl/v2/UpstreamSession.java:132, 260, 603-610
    private final long sessionId; // constant across all reconnects of this UpstreamSession
```

### Root cause
`UpstreamSession` keeps a single immutable `sessionId` across reconnects (`UpstreamSession.java:132`). When `ReplFlowMonitor` is enabled and defers a `SNAPSHOT_NEXT` (or catch-up `FETCH`) request via `scheduleThrottled(sessionId, ...)`, a `PendingThrottle` timer is registered in `pendingThrottles` keyed by `sessionId`.
If the same `sessionId` subsequently sends a fresh `HELLO`, `DownstreamRegistry.handleHello` (`DownstreamRegistry.java:438-442`) cancels any parked `PendingFetch` via `cancelPendingFetch(sessionId)`, but **forgets to call `cancelPendingThrottle(sessionId)`**. Furthermore, `executeDeferredSnapshotNext` (and `executeDeferredFetch`) looks up `sessions.get(sessionId)` by `sessionId` alone without verifying that the `DownstreamSession` instance (or its `SnapshotReader` cursor) matches the one that scheduled the throttle.

### Trigger / impact
When `repl.maxTransferBytesPerSecond > 0` and a replica's `SNAPSHOT_NEXT` is deferred in `PendingThrottle`:
1. The replica times out or reconnects (e.g., transient network drop or request timeout) and sends a new `HELLO` with the same `sessionId` before the old socket's `onDisconnect` executes on the slot worker or before the throttle timer fires.
2. `handleHello` installs a brand-new `DownstreamSession` and fresh `SnapshotReader` under `sessionId`, leaving the old `PendingThrottle` armed.
3. When the old `PendingThrottle` timer fires, `executeDeferredSnapshotNext` resolves `sessions.get(sessionId)` to the **new** session, calls `cursor.nextBatch(...)` on the **new** `SnapshotReader`, and delivers batch #1 (containing `Stage.DICTS` and/or the first WAL groups) into the **abandoned `CompletableFuture` of the old connection**.
4. The new connection's first `SNAPSHOT_NEXT` receives batch #2 and completes normally with `done = true`, `caughtUp = true`, and zero errors — **silently losing keys (and Zstd dictionaries) from the replica**.
(In the author's discovery probe `102.1`, 4 of 5 keys were received by the reconnected replica with zero errors.)

### Suggested fix direction
1. In `DownstreamRegistry.handleHello`, call `cancelPendingThrottle(sessionId)` unconditionally (or whenever `existing != null` / `pendingThrottles.containsKey(sessionId)`).
2. As defense-in-depth, pass the expected `DownstreamSession` (and/or `SnapshotReader` cursor) into `executeDeferredSnapshotNext` / `executeDeferredFetch` and verify `sessions.get(sessionId) == expectedSession` (returning `RETRYABLE` if replaced).

---

## Finding 2 (Bug 102.2): `DownstreamRegistry.executeDeferredSnapshotNext` and `executeDeferredFetch` bypass `ReplFlowMonitor` completely whenever `acquireBudget` returns `0` on timer wakeup

**Severity:** High
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)`

### Cited files / lines
```java
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:547-558
        int allowed = flowMonitor != null && flowMonitor.isEnabled()
                ? flowMonitor.acquireBudget(requestedMaxBytes)
                : requestedMaxBytes;
        int effectiveMax = allowed > 0 ? allowed : requestedMaxBytes;
        var reply = readSnapshotBatch(session, cursor, effectiveMax);
        if (flowMonitor != null && allowed > 0 && reply.payload() instanceof SnapshotDataPayload dataPayload) {
            int unused = allowed - dataPayload.batchBytes().length;
            if (unused > 0) {
                flowMonitor.refund(unused);
            }
        }
        return reply;
```
```java
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:1123-1134
        int allowed = flowMonitor != null && flowMonitor.isEnabled()
                ? flowMonitor.acquireBudget(requestedMaxBytes)
                : requestedMaxBytes;
        int effectiveMax = allowed > 0 ? allowed : requestedMaxBytes;
        var reply = buildFetchReply(fromLsn, effectiveMax);
        if (flowMonitor != null && allowed > 0 && reply.payload() instanceof FetchBatchPayload batchPayload) {
            int unused = allowed - batchPayload.recordBytes().length;
            if (unused > 0) {
                flowMonitor.refund(unused);
            }
        }
        return reply;
```

### Root cause
When `ReplFlowMonitor` is enabled (`repl.maxTransferBytesPerSecond > 0`) and the current 1-second window is exhausted, `handleSnapshotNext` / `handleFetch` defers the request via `scheduleThrottled(sessionId, delayMs, timerScheduler, ...)`. When the timer fires, `executeDeferredSnapshotNext` and `executeDeferredFetch` call `flowMonitor.acquireBudget(requestedMaxBytes)`.
If `acquireBudget` returns `0`, the code does **not** re-defer to the next window. Instead, `int effectiveMax = allowed > 0 ? allowed : requestedMaxBytes;` silently falls back to the **full unthrottled `requestedMaxBytes`** (1 MiB by default), AND because `allowed > 0` is false, the transmitted bytes are **never charged to or recorded in `flowMonitor`**.

### Trigger / impact
`ReplFlowMonitor` is a **node-wide** shared rate limiter (`LocalPersist.java:370-371`) specifically designed to pace concurrent transfers across multiple slots and replicas:
1. **Multi-slot / multi-replica contention (normal production case):** Suppose `repl.maxTransferBytesPerSecond = 1 MiB/s` and `N` slots (or `N` replicas) are syncing concurrently. In window 1, slot/session 0 consumes the 1 MiB budget; sessions `1..N-1` all get `allowed == 0` and schedule `PendingThrottle` timers for window 2. When window 2 begins, session 1 fires first and takes the entire 1 MiB window-2 budget. Sessions `2..N-1` fire immediately after, receive `allowed == 0`, and **all `N - 2` sessions bypass the limiter simultaneously**, transmitting `(N - 2) MiB` unthrottled and unrecorded in the same second.
2. **Single-session timer jitter:** Even with a single slot/replica, if ActiveJ `Eventloop.delay(delayMs, ...)` fires 1 ms before `System.currentTimeMillis()` crosses `windowStartMs + 1000` (e.g., cached eventloop clock vs `System.currentTimeMillis()`), `acquireBudget` returns `0` and sends a full unthrottled, unrecorded 1 MiB batch.
3. **Observability distortion:** Because the bypassed bytes are not charged to `windowUsedBytes`, `INFO replication`'s `repl_transfer_bytes_per_sec` under-reports actual throughput (in probe `102.2` with limit `350 B/s` and 2 concurrent sessions, window 2 transmitted `2310 B` — 6.6× the limit — while `transferredBytesPerSecond()` reported `350`).

### Suggested fix direction
Refactor `PendingThrottle` so that when `acquireBudget(requestedMaxBytes)` returns `0` inside the deferred callback (while `flowMonitor.isEnabled()` and `timerScheduler != null`), it **re-schedules** itself via `timerScheduler.schedule(flowMonitor.millisUntilNextWindow(), ...)` instead of falling back to `requestedMaxBytes` (cancelling cleanly on `onDisconnect` / `closeAll` / `handleHello`). Also ensure that whenever a single mandatory unit exceeds `allowed` (overshoot), or on the `timerScheduler == null` sync path, actual transmitted bytes are still accounted for in `flowMonitor`.

---

## Finding 3 (Bug 102.3): `UpstreamSession.handleError(REPLID_MISMATCH)` and `handleFetchBatch` clear the saved checkpoint before re-handshaking, defeating PSYNC2 partial resync after `SeqBinlog.shiftReplId()`

**Severity:** Medium
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)`

### Cited files / lines
```java
// src/main/java/io/velo/repl/v2/SeqBinlog.java:320-353
    public void shiftReplId(long newReplId) throws IOException {
        ensureOpen();
        long effectiveReplId = newReplId != 0L ? newReplId : generateReplId();

        rebasing = true;
        try {
            cancelAllWaiters();
        } finally {
            rebasing = false;
        }
        ...
        if (this.replId != 0L && this.replId != effectiveReplId) {
            nextReplId2 = this.replId;
            nextSecondReplOffset = this.headLsn;
        }
```
```java
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:214-219, 589-594
            boolean rebased = binlog.isRebasing() || binlog.replId() != parkedReplId;
            var code = rebased ? ReplErrorCode.REPLID_MISMATCH : ReplErrorCode.RETRYABLE;
            ...
        if (session.replId() != binlog.replId()) {
            onDisconnect(sessionId);
            return new SyncResult(errorReply(ReplErrorCode.REPLID_MISMATCH, "Replication ID changed"));
        }
```
```java
// src/main/java/io/velo/repl/v2/UpstreamSession.java:912-917 (and similarly :712-717)
        switch (err.code()) {
            case LSN_EXPIRED, REPLID_MISMATCH -> {
                log.warn("Received {} from master ({}:{}) for slot {}, sessionId={}: {}; resetting checkpoint",
                        err.code(), masterHost, masterPort, slot, sessionId, err.message());
                clearCheckpoint();
                transitionTo(State.HANDSHAKING);
            }
```

### Root cause
`SeqBinlog.shiftReplId(newReplId)` (called by `OneSlot.commitAsMasterRole(newReplId)`) preserves `replId2 = oldReplId` and `secondReplOffset = headLsn` specifically so that replicas holding `(oldReplId, lsn <= secondReplOffset)` can perform a PSYNC2 `INCREMENTAL` resync via `DownstreamRegistry.handleHello`'s `secondaryMatch` branch (`DownstreamRegistry.java:449-461`).
However, `shiftReplId` cancels parked `FetchWaiter`s with `rebasing = true` (and `handleFetch` checks `session.replId() != binlog.replId()`), so any already-connected downstream replica receives `ERROR(REPLID_MISMATCH)`.
In `UpstreamSession.handleError` (`UpstreamSession.java:913-917`) — and identically in `handleFetchBatch` (`UpstreamSession.java:712-717`) — `REPLID_MISMATCH` unconditionally calls `clearCheckpoint()` (setting `savedReplId = 0, savedAppliedLsn = 0`) **before** calling `transitionTo(State.HANDSHAKING)`.

### Trigger / impact
Whenever a node with connected downstream replicas executes `commitAsMasterRole(newReplId)` → `seqBinlog.shiftReplId(newReplId)` (for example, a master recovering from a readonly state or aborted/failed promotion via `REPLICAOF NO ONE`, or a dual-role node promoted to master):
1. Connected replicas receive `ERROR(REPLID_MISMATCH)` on their parked or next `FETCH`.
2. Each replica calls `clearCheckpoint()` and sends `HELLO(savedReplId = 0, savedLsn = 0)`.
3. The master's `handleHello` cannot match `secondaryReplId` because `savedReplId == 0`, so it replies `HI(FULL_SNAPSHOT)` — forcing a full slot flush and full snapshot transfer despite the master holding the exact PSYNC2 `replId2` history for incremental resync.

### Suggested fix direction
Do **not** call `clearCheckpoint()` on `REPLID_MISMATCH` in `UpstreamSession.handleError` (or in `handleFetchBatch` when `batch.replId() != this.savedReplId`); simply transition to `State.HANDSHAKING` so `sendHello()` presents `(savedReplId, savedAppliedLsn)`.
- If the master shifted via `shiftReplId` and `savedReplId == replId2 && savedLsn <= secondReplOffset`, `handleHello` returns `HI(INCREMENTAL)` and `UpstreamSession` resumes without a snapshot.
- If the master truly rebased via `resetTo` (which clears `replId2 = 0`), or `savedLsn > secondReplOffset`, `handleHello` returns `HI(FULL_SNAPSHOT)` and `transitionTo(State.SNAPSHOT)` already calls `clearCheckpoint()` (`UpstreamSession.java:536`).
(Keep `clearCheckpoint()` on `LSN_EXPIRED`, or let `HELLO` reject it identically.)

---

## Finding 4 (Bug 102.4): `InfoCommand.replication()` calls `localPersist.currentThreadFirstOneSlot()`, throwing `IllegalStateException` on `INFO` / `INFO replication` for cluster nodes where worker 0 owns no initialized slot

**Severity:** Medium
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)`

### Cited files / lines
```groovy
// dyn/src/io/velo/command/InfoCommand.groovy:46-51
    @Override
    ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        ArrayList<SlotWithKeyHash> list = []
        list << SlotWithKeyHash.TO_FIX_FIRST_SLOT
        list
    }
```
```groovy
// dyn/src/io/velo/command/InfoCommand.groovy:272-278
    private String replication() {
        def firstOneSlot = localPersist.currentThreadFirstOneSlot()
        def roleController = RoleController.getInstance()
        def seqBinlog = firstOneSlot?.getSeqBinlog()
```
```java
// src/main/java/io/velo/persist/LocalPersist.java:721-728
    public OneSlot currentThreadFirstOneSlot() {
        for (var oneSlot : initializedOneSlots()) {
            if (oneSlot.isOwnedByCurrentThread()) {
                return oneSlot;
            }
        }
        throw new IllegalStateException("No one slot for current thread");
    }
```

### Root cause
`InfoCommand.parseSlots` pins `INFO` to `SlotWithKeyHash.TO_FIX_FIRST_SLOT` (slot 0 → slot worker 0). While `InfoCommand.server()` (`InfoCommand.groovy:176-180`) explicitly avoids assuming worker 0 owns a slot by resolving `localPersist.firstOneSlot()` with a null-safe fallback to `initializedOneSlots().get(0)` (and `RGroup.role()` was fixed the same way in bug 101.3 `90f1078e`), `InfoCommand.replication()` (`InfoCommand.groovy:273`) still calls `localPersist.currentThreadFirstOneSlot()`, which throws `IllegalStateException("No one slot for current thread")` whenever worker 0 owns no initialized slot.
Every replication metric read from `firstOneSlot` in `replication()` (`seqBinlog.earliestLsn()`, `headLsn()`, `replId()`, `replId2()`, `secondReplOffset()`, `downstreamRegistry.sessionsSnapshot()`, `upstreamSession.state()`, `appliedLsn()`, `lastMasterHeadLsn()`, `replId()`) is `volatile` or an immutable snapshot, so reading from `localPersist.firstOneSlot()` (with fallback to `initializedOneSlots.get(0)` or `null`) is already thread-safe and null-guarded throughout `replication()`.

### Trigger / impact
On any cluster node where slot worker 0 owns no initialized slot — e.g., a freshly started unassigned cluster node, or a shard in a multi-worker cluster (`slotWorkers >= 2`) whose assigned slots all map to worker 1+ (such as Shard 2 owning slot 1 in a 2-slot/2-worker cluster) — both `INFO replication` and bare `INFO` (`allSectionsWithKeyspace()`) throw `IllegalStateException: No one slot for current thread` and return an error reply, breaking Redis Sentinel, cluster health checks, and monitoring.

### Suggested fix direction
Replace `localPersist.currentThreadFirstOneSlot()` in `InfoCommand.replication()` with the exact same null-safe resolution already used in `InfoCommand.server()`:
```groovy
OneSlot firstOneSlot = localPersist.firstOneSlot()
if (firstOneSlot == null) {
    def initializedSlots = localPersist.initializedOneSlots()
    firstOneSlot = initializedSlots.isEmpty() ? null : initializedSlots.get(0)
}
```
This handles both multi-worker cluster shards that do not own slot 0 and unassigned cluster nodes with 0 initialized slots cleanly.

---

## Notes / non-findings

Checked and verified correct at `31cea969` (recorded so round 4 does not re-investigate):

- **PSYNC2 `SeqBinlog.resetTo` / `shiftReplId` metadata persistence (`binlog.meta` 32-byte format):** `writeMeta` writes `[8B "VBINLOG2"][8B replId][8B replId2][8B secondReplOffset]` atomically via `Utils.writeAtomically`; `readMeta` validates exact 32-byte length and magic; `resetTo` clears `replId2 = 0L, secondReplOffset = -1L` and creates `binlog-<startLsn>.log`; `SeqBinlog` constructor recovers `activeStartLsn` from the filename on restart.
- **PSYNC2 `DownstreamRegistry.handleHello` `secondaryMatch` bounds (`DownstreamRegistry.java:449-456`):** Correctly requires `secondaryReplId != 0L && savedReplId == secondaryReplId && savedLsn >= earliestLsn && savedLsn <= secondReplOffset && savedLsn <= headLsn`, preventing a lagging/ahead replica from matching beyond `secondReplOffset`.
- **PSYNC2 replica backlog mirroring (`UpstreamSession.applyRecordItem` & `handleSnapshotData`):** On normal replicas (`dynConfig.isBinlogOn() == false && relayBinlog == null`), `handleSnapshotData` calls `backlog.resetTo(activeReplId, pendingBaseLsn)` upon `done == true`; `applyRecordItem` mirrors every record type (`WAL_PUT`, `BIG_STRING_REF`, `DICT`, `DYN_CONFIG`, `ACL_UPDATE`, `FLUSH` via `backlog.onFlushDb()`, `UPDATE_SEQ`) into `backlog`; `handleFetchBatch` realigns via `backlog.resetTo(savedReplId, batch.nextLsn())` if a stale `BIG_STRING_REF` caused `headLsn` divergence; `handleHi(INCREMENTAL)` calls `alignReplicaBacklogOnIncremental` which shifts `replId` when `backlog.headLsn() == baseLsn` or resets otherwise.
- **`ReplFlowMonitor` clock rollback & idle window decay (`ReplFlowMonitor.java:162-176`):** `rollWindowIfNeeded` handles `elapsed < 0` (NTP clock step back) without throwing, zeros `lastSecondBytes` after `>= 2 * WINDOW_MS` idle, and `acquireBudget` / `refund` / `recordUnthrottled` / `millisUntilNextWindow` / `transferredBytesPerSecond` are all `synchronized` for safe cross-slot-worker sharing.
- **`DownstreamRegistry.closeAll` & `onDisconnect` cleanup of `PendingThrottle`:** Both `onDisconnect(sessionId)` and `closeAll()` cancel `pendingThrottles` and complete their futures with `RETRYABLE`.
- **`SnapshotReader` WAL-group atomicity (bug 101.1 fix):** `produceNextWalGroup` captures `wal.snapshotEntries()` before scanning `startBucket..endBucket` on the single-threaded slot worker, then enqueues bucket items before WAL items.
- **`WGroup` C1 unsatisfiable-slot drop (bug 101.2 C1 fix):** `WGroup.cmdWait` records every unsatisfiable written slot (`isAsSlave()` or `registry == null`) via `recordWaitUnsatisfiableSlot(slot)` so `MultiWorkerServer.dropUnsatisfiableWaitSlots` clears only those entries on the net worker.

---

## Reviewer checklist (for AI agent 2)

Archived discovery temp spec with all 4 runnable recipes: [`doc/bug_reviews/logs/20261229_064900_replication_v2_review_agent1_bug_102_tempSpec.groovy`](logs/20261229_064900_replication_v2_review_agent1_bug_102_tempSpec.groovy) (author run log: `doc/bug_reviews/logs/20261229_064900_replication_v2_review_agent1_bug_102.log`, 4/4 green at `31cea969`).

- **Finding 102.1:** Create an isolated `OneSlot` with 5 keys (`binlogOn = true`) and a `DownstreamRegistry` wired with `ReplFlowMonitor(limit = 100 B/s)`. Call `handleHello(sessionId = 42, ...)` → `HI(FULL_SNAPSHOT)`, exhaust window 1 (`flowMonitor.acquireBudget(100)`), then call `handleSnapshotNext(42, maxBytes = 300, scheduler)` capturing the scheduled `PendingThrottle` task. Before firing that timer, call `handleHello(42, ...)` again (simulating reconnect with the same `sessionId`). Advance clock by 1000 ms, fire the stale timer task, then drain all `SNAPSHOT_NEXT` batches for session 42. Assert total `KvEntryItem` count received is `< 5` (probe observed `4`).
- **Finding 102.2:** Create an isolated `OneSlot` with 10 keys (`binlogOn = true`) and a `DownstreamRegistry` wired with `ReplFlowMonitor(limit = 350 B/s, catchUpLagBytes = 0)`. Register 2 incremental sessions (`101`, `102`) at `savedLsn = 0`. Exhaust window 1 (`flowMonitor.acquireBudget(350)`), call `handleFetch(101, 0, 2048, 0, scheduler)` and `handleFetch(102, 0, 2048, 0, scheduler)` so both defer. Advance clock by 1000 ms and fire both timers in window 2. Assert `bytesA > 0`, `bytesB > 1000` (bypassed limiter with full 2048B budget), `bytesA + bytesB > 1400`, and `flowMonitor.transferredBytesPerSecond()` after advancing to window 3 is only `350` (probe observed `bytesA=385, bytesB=1925, total=2310, reportedBps=350`).
- **Finding 102.3:** Create isolated `masterSlot` (`binlogOn = true`, 1 key written, `syncedLsn > 0`) and `slaveSlot` (`binlogOn = false`). Wire an `UpstreamSession` with pre-populated checkpoint `(oldReplId, syncedLsn)` against `masterRegistry` over an in-memory `UpstreamTransport`. Start `UpstreamSession` (verifying `HI(INCREMENTAL)` and 1 parked `FETCH`). Call `masterSlot.seqBinlog.shiftReplId(oldReplId + 1L)`. Assert the re-handshake `HELLO` carries `savedReplId == 0L` and receives `HI(FULL_SNAPSHOT)` instead of `HI(INCREMENTAL)`.
- **Finding 102.4:** Call `LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)` and assign both slots to a different thread id (`localPersist.fixSlotThreadId(s, otherTid)`). Construct `new InfoCommand(new IGroup('info', ['info'.bytes, 'replication'.bytes] as byte[][], null))` and invoke `handle()`. Assert it throws `IllegalStateException` containing `"No one slot for current thread"`.

---

## Summary

| # | Finding | Severity | Class | Verdict | Disposition |
|---|---|---|---|---|---|
| 102.1 | `DownstreamRegistry.handleHello` omits `cancelPendingThrottle` — stale throttle timer silently consumes and drops batch #1 of a re-handshaken session's `SnapshotReader` (and kills re-handshaken sessions on deferred `FETCH` after `shiftReplId`) | High | Correctness / Concurrency | `CONFIRMED (reproduced)` | `fixed` (`17941db5`) — stage 5 re-review ACCEPTED |
| 102.2 | `DownstreamRegistry.executeDeferredSnapshotNext` / `executeDeferredFetch` bypass `ReplFlowMonitor` when `acquireBudget` returns `0` on wakeup (multi-slot/multi-replica or timer jitter), and spuriously refund on dynamic disable | High | Correctness | `CONFIRMED (reproduced)` | `fixed` (`d80314bd`) — stage 5 re-review ACCEPTED |
| 102.3 | `UpstreamSession.handleError(REPLID_MISMATCH)` / `handleFetchBatch` clear saved checkpoint before re-handshaking, breaking PSYNC2 partial resync for connected replicas after `SeqBinlog.shiftReplId()` | Medium | Correctness | `CONFIRMED (reproduced)` | `fixed` (`6d41b2c2`) — stage 5 re-review ACCEPTED |
| 102.4 | `InfoCommand.replication()` calls `localPersist.currentThreadFirstOneSlot()`, throwing `IllegalStateException` on `INFO` / `INFO replication` when worker 0 owns no initialized slot | Medium | Correctness | `CONFIRMED (reproduced)` | `fixed` (`cf83f73f`) — stage 5 re-review ACCEPTED |

---

## Review Feedback (AI agent 2, round 3)

**Baseline verified:** `31cea9695cc986ca60952ad7149c50a1222203f9`
**Archived temp spec:** [`doc/bug_reviews/logs/20261229_080204_replication_v2_review_agent2_bug_102_tempSpec.groovy`](logs/20261229_080204_replication_v2_review_agent2_bug_102_tempSpec.groovy)
**Run log (untracked):** `doc/bug_reviews/logs/20261229_080204_replication_v2_review_agent2_bug_102.log` (`./gradlew :test --tests "io.velo.repl.v2.Bug102VerifyTempSpec" --rerun-tasks`, **8/8 green**).

### Verdict table

| Finding | Verdict | Pasted evidence (`Bug102VerifyTempSpec` at `31cea969`) |
|---|---|---|
| **102.1** | `CONFIRMED (reproduced)` | `PROBE 102.1a: staleCancelledByHello=false, stolenDicts=1, stolenKvs=1, receivedDicts=0, receivedKvs=5, done=true`<br>`PROBE 102.1b: newConnReplyType=ERROR, payload=ErrorPayload[code=INTERNAL, message=No active snapshot cursor for session 43]`<br>`PROBE 102.1c: staleReply=ERROR/ErrorPayload[code=REPLID_MISMATCH, message=Replication ID changed], sessionAfterStaleFire=null` |
| **102.2** | `CONFIRMED (reproduced)` | `PROBE 102.2a: bytes1=237, bytes2=1896, total=2133, limit=200, reportedBps=200`<br>`PROBE 102.2b: earlyBytes=1961 (reportedBps=90); contention snapBytes1=101, snapBytes2=1961 (reportedBps=90); syncBypassBytes=1865 (reportedBps=90); dynDisable bytes=2889 (reportedBps=0, expected>=90+dynBytes)` |
| **102.3** | `CONFIRMED (reproduced)` | `PROBE 102.3a: errors=[ErrorPayload[code=REPLID_MISMATCH, message=Binlog rebased while fetch was parked]], hello2=(replId=0, lsn=0), hi2=FULL_SNAPSHOT`<br>`PROBE 102.3b (unparked FETCH): err=REPLID_MISMATCH, hello2=(replId=0, lsn=0), hi2=FULL_SNAPSHOT`<br>`PROBE 102.3b (handleFetchBatch): hello2=(replId=0, lsn=0), hi2=FULL_SNAPSHOT` |
| **102.4** | `CONFIRMED (reproduced)` | `PROBE 102.4: replEx=No one slot for current thread, bareEx=No one slot for current thread, serverReplyClass=BulkReply, clusterFirstSlot=null, initializedCount=2` |

### Per-finding verification notes

#### 102.1 — `CONFIRMED (reproduced)` (High stands; additional failure modes confirmed)
- **Multi-batch `SNAPSHOT_NEXT` (`102.1a`):** Confirmed with both a custom Zstd dictionary (`DictItem`) and 6 KV entries. `handleHello` left `PendingThrottle` armed (`staleCancelledByHello=false`), and on timer fire `executeDeferredSnapshotNext` consumed `1 DictItem` + `1 KvEntryItem` from the new session's `SnapshotReader` into the abandoned future. The new connection drained `0 DictItem` + `5 KvEntryItem` with `done=true` and zero errors — silent data and dictionary loss.
- **Single-batch `SNAPSHOT_NEXT` (`102.1b`):** When the slot's snapshot fits in a single batch, the stale `PendingThrottle` consumes the entire snapshot and clears `session.setSnapshotCursor(null)` on the new session; the new connection's first `SNAPSHOT_NEXT` then fails with `ERROR(INTERNAL, "No active snapshot cursor for session ...")`.
- **Deferred `FETCH` (`102.1c`):** Even worse than burning bandwidth budget, if `SeqBinlog.shiftReplId` (or `rebase`) occurs between the old throttled `FETCH` and the new `handleHello`, the stale `PendingThrottle` fires `executeDeferredFetch`, hits `binlog.replId() != expectedReplId` (`DownstreamRegistry.java:1094-1097`), and calls `onDisconnect(sessionId)` — **destroying the brand-new re-handshaken session** (`sessionAfterStaleFire=null`).
- **Fix constraints:** Call `cancelPendingThrottle(sessionId)` unconditionally in `handleHello` (even if `existing == null`, or before replacing `existing`) AND bind `expectedSession` (object identity `sessions.get(sessionId) == expectedSession`) in both `executeDeferredSnapshotNext` and `executeDeferredFetch` so a stale timer can never mutate or disconnect a replacement session.

#### 102.2 — `CONFIRMED (reproduced)` (High stands; 4 bypass/accounting sub-cases confirmed)
- **Multi-session `FETCH` contention (`102.2a`):** With `limit = 200 B/s` and 2 deferred catch-up `FETCH` sessions waking in window 2, session 101 consumed the window-2 budget (`bytes1=237`) and session 102 received `allowed == 0`, bypassing the limiter with full `requestedMaxBytes = 2048` (`bytes2=1896`, total `2133 B` = **10.7× limit**) while `transferredBytesPerSecond()` reported only `200`.
- **Multi-session `SNAPSHOT_NEXT` contention & early timer wakeup (`102.2b`):**
  1. **Single-session early wakeup (`t + 999 ms`):** `acquireBudget` returned `0` -> sent `earlyBytes=1961` (**21.8× limit**) completely unthrottled and unrecorded (`reportedBps=90`).
  2. **Two-session snapshot contention:** `snapBytes1=101` (also confirming single-unit overshoot of `11 B` above `limit=90` is not charged to `flowMonitor`), `snapBytes2=1961` unthrottled and unrecorded (`reportedBps=90`).
  3. **`timerScheduler == null` sync path:** When `allowed == 0` and `timerScheduler == null`, `handleSnapshotNext` / `handleFetch` fall through to `effectiveMax = req.maxBytes()` and skip `recordUnthrottled` (`syncBypassBytes=1865`, `reportedBps=90`).
  4. **Dynamic disable while deferred (`limit -> 0`):** In `executeDeferredSnapshotNext` (`DownstreamRegistry.java:547-557`) and `executeDeferredFetch` (`:1106-1116`), when `flowMonitor != null && !flowMonitor.isEnabled()` on wakeup, `allowed` is set to `requestedMaxBytes` *without* calling `acquireBudget()`, and then `flowMonitor.refund(allowed - actualLen)` is erroneously invoked — **wiping `windowUsedBytes` from `90` down to `0`** (`dynDisable bytes=2889, reportedBps=0`) instead of calling `recordUnthrottled(actualLen)`.
- **Fix constraints:**
  - Re-schedule `PendingThrottle` on `allowed == 0` (when `flowMonitor.isEnabled() && timerScheduler != null`) reusing the same `CompletableFuture` and keeping `pendingThrottles.get(sessionId)` pointed at the active pending entry so `onDisconnect` / `closeAll` / `handleHello` still cancel re-scheduled timers cleanly.
  - When `flowMonitor != null && !flowMonitor.isEnabled()` on wakeup, call `flowMonitor.recordUnthrottled(actualLen)` instead of `refund(unused)`.
  - On the `timerScheduler == null` sync path with `allowed == 0`, call `flowMonitor.recordUnthrottled(actualLen)`.
  - For single-unit overshoot (`actualLen > allowed > 0`), charge the excess (`actualLen - allowed`) via `recordUnthrottled(actualLen - allowed)` so `transferredBytesPerSecond()` reflects actual wire bytes.

#### 102.3 — `CONFIRMED (reproduced)` (Medium stands; production reachability refined)
- **All three triggers reproduced (`102.3a`, `102.3b`):**
  1. Parked `FETCH` cancelled by `SeqBinlog.shiftReplId()` -> `PendingFetch.onCancelled()` emits `ERROR(REPLID_MISMATCH)` -> `UpstreamSession.handleError` clears checkpoint -> `HELLO(0, 0)` -> `HI(FULL_SNAPSHOT)`.
  2. Un-parked `FETCH` arriving after `shiftReplId()` -> `DownstreamRegistry.handleFetch:589` emits `ERROR(REPLID_MISMATCH)` -> `UpstreamSession.handleError` clears checkpoint -> `HELLO(0, 0)` -> `HI(FULL_SNAPSHOT)`.
  3. `UpstreamSession.handleFetchBatch:712` receiving `batch.replId() != savedReplId` -> clears checkpoint -> `HELLO(0, 0)` -> `HI(FULL_SNAPSHOT)`.
- **Production reachability nuance:** On a standard slave failover where sibling replicas are re-pointed to a newly promoted master via `SLAVEOF newMaster port`, `commitAsSlaveRole` creates a fresh `UpstreamSession` loading the persisted checkpoint `(oldReplId, savedLsn)` directly, so `HELLO` succeeds with `HI(INCREMENTAL)`. The bug triggers whenever a node *already serving connected downstream replicas* runs `commitAsMasterRole(newReplId)` -> `seqBinlog.shiftReplId(newReplId)` — specifically: (a) a master recovering from a readonly/fenced state or aborted promotion via `SLAVEOF NO ONE` / `REPLICAOF NO ONE` (`RoleController.promoteToMaster`, where `prepareForMasterRole` preserves `downstreamRegistry`), or (b) a dual-role node with downstream replicas promoted to master. Medium severity is well-calibrated.
- **Fix constraints:** Remove `clearCheckpoint()` from `REPLID_MISMATCH` in `UpstreamSession.handleError` (split `case LSN_EXPIRED` from `case REPLID_MISMATCH`) and from `UpstreamSession.handleFetchBatch:712-717`; let `transitionTo(State.HANDSHAKING)` present `(savedReplId, savedAppliedLsn)` so `DownstreamRegistry.handleHello` decides between `HI(INCREMENTAL)` (via `secondaryMatch`) and `HI(FULL_SNAPSHOT)` (where `transitionTo(State.SNAPSHOT)` already calls `clearCheckpoint()`).

#### 102.4 — `CONFIRMED (reproduced)` (Medium stands)
- Reproduced on both `INFO replication` and bare `INFO` (`allSectionsWithKeyspace()`) when worker 0 owns no initialized slot: both throw `IllegalStateException: No one slot for current thread`, while `INFO server` succeeds (`BulkReply`).
- Also verified `LocalPersist.firstOneSlot()` returns `null` in cluster mode when `multiShard == null` (or when the node does not own `firstToClientSlot`), confirming that the exact fallback pattern from `InfoCommand.server()` (`firstOneSlot()` -> `initializedOneSlots().get(0)` -> `null`) is required rather than calling `firstOneSlot()` alone.

### Notes / non-findings — spot-check
Spot-checked all items in `## Notes / non-findings` at `31cea969`:
- `SeqBinlog` 32-byte `binlog.meta` read/write (`VBINLOG2`, atomic write, `resetTo` clearing `replId2 = 0L, secondReplOffset = -1L`): verified accurate (`SeqBinlog.java:891-913`).
- `DownstreamRegistry.handleHello` `secondaryMatch` bounds (`DownstreamRegistry.java:452-456`): verified accurate.
- `UpstreamSession` replica backlog mirroring (`UpstreamSession.java:671-673, 756-766, 845-907`): verified accurate.
- `ReplFlowMonitor` synchronization, NTP clock rollback, and 2-window idle decay (`ReplFlowMonitor.java:162-176`): verified accurate.
- `DownstreamRegistry.onDisconnect` and `closeAll` cleanup of `pendingThrottles` (`DownstreamRegistry.java:745, 943-947`): verified accurate.

### Additional observations (non-blocking)
- **`ReplFlowMonitor.millisUntilNextWindow()` window-boundary edge (`ReplFlowMonitor.java:139-150`):** If `acquireBudget` returns `0` at `t = windowStartMs + 999`, and the clock ticks to `windowStartMs + 1000` right before `millisUntilNextWindow()` is called, `rollWindowIfNeeded(now)` rolls `windowStartMs = now` (`elapsed = 0`), causing `millisUntilNextWindow()` to return `1000L` instead of `1L` even though the new window is fresh with full budget. Minor latency hiccup only (bounded by 1 s), not a correctness bug.
- **Other `currentThreadFirstOneSlot()` call sites outside `InfoCommand`:** Grep shows `HGroup.java:756`, `ConfigCommand.groovy:96`, and `ManageCommand.groovy:840` still call `localPersist.currentThreadFirstOneSlot()`. Out of scope for the replication v2 module, noted for future cluster-mode sweeps.

### Recommended fix order (for the fix agent)
1. **102.1** (`DownstreamRegistry.java` — High, silent snapshot data/dict loss & stale `FETCH` session destruction): cancel `PendingThrottle` in `handleHello` and guard `executeDeferred*` against replaced `DownstreamSession` instances.
2. **102.2** (`DownstreamRegistry.java` — High, `ReplFlowMonitor` bypass & dynamic-disable refund bug): refactor `PendingThrottle` in `DownstreamRegistry` to re-schedule on `allowed == 0` (same file as 102.1, so fix 102.1 first to keep diffs clean and atomic).
3. **102.3** (`UpstreamSession.java` — Medium, PSYNC2 partial resync defeated on `REPLID_MISMATCH`): stop clearing checkpoint on `REPLID_MISMATCH` in `handleError` and `handleFetchBatch`.
4. **102.4** (`InfoCommand.groovy` — Medium, `INFO` / `INFO replication` crash on cluster nodes without slot 0): replace `currentThreadFirstOneSlot()` with the `firstOneSlot()` + `initializedOneSlots()` null-safe fallback from `InfoCommand.server()`.

---

## Fix Log (AI agent 1, round 3 fix phase)

*(Stage 3 skipped on user instruction: all 4 findings confirmed with no disagreement; fixes landed on `review/replication-v2-r3` in the exact recommended order.)*

| Bug | Failing test evidence (RED before fix) | Fix commit | Focused test (GREEN) | JaCoCo & static gate |
|---|---|---|---|---|
| **102.1** | `DownstreamRegistryTest.test handleHello cancels active PendingThrottle so stale timer cannot steal snapshot batch or kill new session` → FAILED (`ConditionNotSatisfiedError at DownstreamRegistryTest.groovy:1712`: `staleTimer.cancelled` false, `keysReceived == 4`) | `17941db5` `fix: cancel pending throttle on handleHello and guard deferred session identity` | `DownstreamRegistryTest` green | `DownstreamRegistry`: L423–427 100% covered (`cancelPendingThrottle(sessionId)` executed; `if (existing != null)` 2/2 branches); `test_field_access_check.sh --include-methods` 0/0 |
| **102.2** | `DownstreamRegistryTest.test deferred throttle re-schedules on zero budget and accounts overshoot, dynamic disable, and sync fallback` → FAILED (`ConditionNotSatisfiedError at DownstreamRegistryTest.groovy:1791`: session B completed immediately instead of re-deferring) | `d80314bd` `fix: reschedule deferred throttle on zero budget and fix flow monitor accounting` | `DownstreamRegistryTest` green | `DownstreamRegistry`: `executeDeferredFetch` L1132–1145 (`allowed == 0` 2/2 branches), `recordFlowUsage` L1152–1161 (`allowed > 0` 2/2, `actualBytes < allowed` 2/2, overshoot + `allowed == 0` covered), `executeDeferredSnapshotNext` covered; `test_field_access_check.sh --include-methods` 0/0 |
| **102.3** | `UpstreamSessionTest.test REPLID_MISMATCH preserves checkpoint on re-handshake so PSYNC2 shiftReplId resumes incrementally` → FAILED (`SpockComparisonFailure at UpstreamSessionTest.groovy:2544`: forced `FULL_SNAPSHOT` instead of `INCREMENTAL`) | `6d41b2c2` `fix: preserve checkpoint on REPLID_MISMATCH for PSYNC2 partial resync` | `UpstreamSessionTest` 31/31 green (pre-PSYNC2 oracle at L1571 updated to assert checkpoint preservation) | `UpstreamSession`: L754–758 100% covered (2/2 branches), L975–988 `case REPLID_MISMATCH` 100% covered; `test_field_access_check.sh --include-methods` 0/0 |
| **102.4** | `InfoCommandTest.test info replication succeeds when current thread owns no initialized slot` → FAILED (`java.lang.IllegalStateException at InfoCommandTest.groovy:444`: `"No one slot for current thread"`) | `cf83f73f` `fix: use firstOneSlot with fallback in InfoCommand replication section` | `InfoCommandTest` green | `InfoCommand`: L274–277 covered (`if (firstOneSlot == null)` 4/4 branches covered); `test_field_access_check.sh --include-methods` 0/0 |

### Post-fix enumerated regression
Ran all 6 directly affected suites together at `cf83f73f`:
```bash
./gradlew :test \
  --tests "io.velo.repl.v2.DownstreamRegistryTest" \
  --tests "io.velo.repl.v2.UpstreamSessionTest" \
  --tests "io.velo.repl.v2.ReplFlowMonitorTest" \
  --tests "io.velo.repl.v2.SeqBinlogTest" \
  --tests "io.velo.command.InfoCommandTest" \
  --tests "io.velo.command.XGroupTest"
# BUILD SUCCESSFUL in 15s (0 failures)
```

---

## Re-review (AI agent 2, stage 5)

**Reviewed branch / HEAD:** `review/replication-v2-r3` @ `a1326ca8`
**Evidence log (untracked):** `doc/bug_reviews/logs/20261229_082107_replication_v2_rereview_agent2_bug_102.log`

### Per-commit verification (all 4 Stage 4 evidences)

| Bug | Commit | One bug = one commit | Stage 2 constraints met | Focused regression at HEAD | JaCoCo on changed lines / branches | Field-access check (`--include-methods`) | Verdict |
|---|---|---|---|---|---|---|---|
| **102.1** | `17941db5` | Yes (`DownstreamRegistry.java` + `DownstreamRegistryTest.groovy`) | Yes — `cancelPendingThrottle(sessionId)` in `handleHello` + `session != expectedSession` guard in both `executeDeferredSnapshotNext` and `executeDeferredFetch` | `DownstreamRegistryTest` 21/21 green | `handleHello` L420–455: 16/16 lines, 4/4 branch lines 100% covered | `DownstreamRegistryTest`: 0 field / 0 method | **ACCEPTED** |
| **102.2** | `d80314bd` | Yes (`DownstreamRegistry.java` + `DownstreamRegistryTest.groovy`) | Yes — `PendingThrottle.onTimerFire` re-schedules on `null` (0 budget) keeping `pendingThrottles` entry & `CompletableFuture`; `recordFlowUsage` covers refund, overshoot (`recordUnthrottled(actual - allowed)`), dynamic disable (`allowed == 0`), and `timerScheduler == null` sync path | `DownstreamRegistryTest` 21/21 + `ReplFlowMonitorTest` 3/3 green | `PendingThrottle.onTimerFire` `if (reply == null)` 2/2, reschedule L284–285 & completion L295–296 covered; `executeDeferredSnapshotNext` L582 `allowed == 0` 2/2; `executeDeferredFetch` L1136 `allowed == 0` 2/2; `recordFlowUsage` L1152–1161 (`allowed > 0` 2/2, `actual < allowed` 2/2, overshoot L1156 & `allowed == 0` L1159 covered) | `DownstreamRegistryTest`: 0 field / 0 method | **ACCEPTED** |
| **102.3** | `6d41b2c2` | Yes (`UpstreamSession.java` + `UpstreamSessionTest.groovy`) | Yes — removed `clearCheckpoint()` on `REPLID_MISMATCH` in both `handleFetchBatch` and `handleError` while preserving `clearCheckpoint()` on `LSN_EXPIRED` and on `HI(FULL_SNAPSHOT)` via `transitionTo(State.SNAPSHOT)` | `UpstreamSessionTest` 31/31 + `SeqBinlogTest` 18/18 green | `handleFetchBatch` L754–758: 100% covered (2/2 branches); `handleError` L975–988: `case LSN_EXPIRED` and `case REPLID_MISMATCH` 100% line covered | `UpstreamSessionTest`: 0 field / 0 method | **ACCEPTED** |
| **102.4** | `cf83f73f` | Yes (`InfoCommand.groovy` + `InfoCommandTest.groovy`) | Yes — `InfoCommand.replication()` uses `localPersist.firstOneSlot()` with `initializedOneSlots()` null-safe fallback matching `InfoCommand.server()` | `InfoCommandTest` 13/13 green | `InfoCommand.replication` L274–277: 100% line covered, `if (firstOneSlot == null)` 4/4 Groovy branches covered | `InfoCommandTest`: 0 field / 0 method | **ACCEPTED** |

### Independent regression summary at HEAD (`a1326ca8`)
```text
io.velo.command.InfoCommandTest: 13 tests, 0 failures
io.velo.command.XGroupTest: 2 tests, 0 failures
io.velo.repl.v2.DownstreamRegistryTest: 21 tests, 0 failures
io.velo.repl.v2.ReplFlowMonitorTest: 3 tests, 0 failures
io.velo.repl.v2.SeqBinlogTest: 18 tests, 0 failures
io.velo.repl.v2.UpstreamSessionTest: 31 tests, 0 failures
TOTAL: 88 tests, 0 failures (BUILD SUCCESSFUL in 27s)
```

**Closure:** All 4 fix commits (`17941db5`, `d80314bd`, `6d41b2c2`, `cf83f73f`) are **ACCEPTED**. **Round 3 is CLOSED.**

---

## Residual Risk

*(recorded at round 3 closure, 2026-12-29)*

1. **Defensive uncovered guards in `DownstreamRegistry`:** `executeDeferredSnapshotNext:567` and `executeDeferredFetch:1117` (`session == null || session != expectedSession`), plus `PendingThrottle.onTimerFire` `catch (RuntimeException)` arms (`L271–276`, `L286–289`) and concurrent-cancel races (`L247`, `L265`, `L280`, `L302`), are unreachable under normal single-threaded slot-worker execution because `handleHello` / `onDisconnect` / `closeAll` cancel `PendingThrottle` before `onTimerFire` runs. Retained intentionally as defense-in-depth.
2. **Unit-only verification for round 3 fixes:** All 4 fixes are verified by deterministic Spock unit/integration specs against real `OneSlot` / `SeqBinlog` / `DownstreamRegistry` / `UpstreamSession` / `InfoCommand` instances, not via a live multi-process cluster deployment.
3. **`ReplFlowMonitor.millisUntilNextWindow()` window-boundary edge (`ReplFlowMonitor.java:139-150`):** If `acquireBudget()` returns `0` right before a 1-second boundary and the clock ticks across the boundary before `millisUntilNextWindow()` runs, `rollWindowIfNeeded(now)` rolls `windowStartMs = now` and returns `1000L` instead of `1L` (bounded 1 s extra wait, no correctness impact).
4. **Other `currentThreadFirstOneSlot()` call sites outside replication v2:** `HGroup.java:756`, `ConfigCommand.groovy:96`, and `ManageCommand.groovy:840` still call `localPersist.currentThreadFirstOneSlot()` (out of scope for this module; candidate for a future cluster-mode sweep).
5. **Unassigned-node bare `INFO` (`keyspace()` division by zero):** `InfoCommand.replication()` is now null-safe when `initializedOneSlots()` is empty, but `InfoCommand.keyspace()` (`InfoCommand.groovy:408`) divides `avgTtlTotal / resultList.size()` without guarding `resultList.isEmpty()` (pre-existing, outside `replication()`).
