# Bug 100 — Replication v2 Module (`io.velo.repl.v2` / `io.velo.repl`) Review (Round 1)

**Module:** `io.velo.repl.v2.*` + `io.velo.repl.*` + replication v2 hooks in `OneSlot`, `XGroup`, `FGroup`, `RGroup`, `SGroup`, `WGroup`, `SocketInspector`, `MultiWorkerServer`
**Round:** 1
**Author:** AI agent 1
**Reviewer:** AI agent 2
**Status:** round 1 CLOSED — stage 5 re-review 2 ACCEPTED (AI agent 2, 2026-12-28) — all 5 findings (100.1–100.5) and the 100.2 sibling (`c464f44c`) `fixed` and ACCEPTED (`735d7a05`, `af979d27`, `fc4b5f8d` [High stands], `9fadd3f8`, `c464f44c`, `7db9f27f` + `cf7db818` [C1] + `bb0424f4` [C2], `4d5238ca`); 18-spec regression 280/280 green, field-access check 0/0 — see *Re-review 2 (AI agent 2, stage 5)* and *Residual Risk*.
**Review branch:** `review/replication-v2` (from `main` at `8e3f3873`; discovery was done on the `review/cluster` working tree before the baseline, the stage 3 docs commit — this report, `STATE.md` and both agents' evidence — is the first commit on the branch, and the stage 4 fixes land on it)
**Reviewed commit:** `1dd4560f653a4a3f5b71f3b232f095bb47ee4f64`

> Delta declaration (rounds M>1 only): n/a — round 1 for the v2 replication stack (`bug_95` covered the removed v1 stack). Finding 100.3 cross-references the live bootstrap symptom filed as follow-up **Bug 99.6** in `doc/bug_reviews/bug_99_cluster_module_review_round_1.md`.

## Scope

Files read (method + line ranges):

- `src/main/java/io/velo/repl/v2/ReplErrorCode.java` — whole file (1-46)
- `src/main/java/io/velo/repl/v2/ReplMessageType.java` — whole file (1-68)
- `src/main/java/io/velo/repl/v2/ReplPayloads.java` — whole file (1-702)
- `src/main/java/io/velo/repl/v2/UpstreamTransport.java` — whole file (1-51)
- `src/main/java/io/velo/repl/v2/DownstreamSession.java` — whole file (1-129)
- `src/main/java/io/velo/repl/v2/LocalPersistSlotRoleOperations.java` — whole file (`initializedSlots`, `needsPromotion`, `isSlaveOf`, `runOnSlot`, `prepare*`/`commit*`, `rollbackSlotOnAbort`, 1-213)
- `src/main/java/io/velo/repl/v2/BigStringStaging.java` — whole file (`acceptChunk`, `purgeAll`, 1-230)
- `src/main/java/io/velo/repl/v2/SeqBinlogRecord.java` — whole file (`encode`, `tryDecode`, `decode`, 1-227)
- `src/main/java/io/velo/repl/v2/SeqBinlog.java` — whole file (`append`, `onFlushDb`, `rebase`, `parkWaiter`, `readBatch`, `recoverActiveFile`, `rotateActiveFile`, `readMeta`, 1-863)
- `src/main/java/io/velo/repl/v2/BinlogPayloadCodec.java` — whole file (1-839)
- `src/main/java/io/velo/repl/v2/SnapshotItem.java` — whole file (1-311)
- `src/main/java/io/velo/repl/v2/SnapshotReader.java` — whole file (`nextBatch`, `enqueueDicts`, `produceNextBucket`, `produceNextWalGroup`, `emitTombstoneIfShadowingBucket`, `enqueueLiveCv`, 1-328)
- `src/main/java/io/velo/repl/v2/SnapshotApplier.java` — whole file (`applyBatch`, `applyDict`, `applyBigChunk`, `applyKvEntry`, 1-127)
- `src/main/java/io/velo/repl/v2/DownstreamRegistry.java` — whole file (`PendingFetch`, `handleHello`, `handleSnapshotNext`, `handleFetch`, `handleBye`, `onDisconnect`, `replicasAtOrAbove`, `evictStaleSessions`, `closeAll`, `buildFetchReply`, `expandReadBatch`, 1-847)
- `src/main/java/io/velo/repl/v2/UpstreamSession.java` — whole file (`transitionTo`, `closeInternal`, `handleHi`, `handleSnapshotData`, `handleFetchBatch`, `applyRecordItem`, `handleError`, `scheduleReconnect`, 1-1074)
- `src/main/java/io/velo/repl/v2/RoleController.java` — whole file (`promoteToMaster`, `demoteToSlave`, `resumePendingRoleTransition`, `attachUpstream`, `detachUpstream`, `runTwoPhaseTransition`, `onPrepareComplete`, `executeCommitPhase`, `onCommitComplete`, `abortBeforeCommit`, `rollbackInterruptedPreparingOnStartup`, 1-1397)
- `src/main/java/io/velo/repl/Repl.java` — whole file (`MAX_CONTENT_LENGTH`, `buffer`, `validateContentLength`, `decode`, 1-240)
- `src/main/java/io/velo/repl/ReplRequest.java` — whole file (1-183)
- `src/main/java/io/velo/repl/TcpClient.java` — whole file (`connect`, `send`, `close`, 1-200)
- `src/main/java/io/velo/repl/RoleTransitionState.java` — whole file (1-210)
- `src/main/java/io/velo/decode/ReplDecoder.java` — whole file (1-94)
- `src/main/java/io/velo/command/XGroup.java` — whole file (`handleReplRequest`, `handleHello`, `handleSnapshotNext`, `handleFetch`, `handleBye`, 1-271)
- `src/main/java/io/velo/persist/OneSlot.java` — replication hooks (`isServingSlotForDownstream`, `attachUpstream`, `detachUpstream`, `appendBinlogRecord`, `handleReplSubTasks`, `removeIfSeqBigger`, `putIfSeqBigger`, `put`, `flush`, `prepareForMasterRole`, `commitAsMasterRole`, `prepareForSlaveRole`, `commitAsSlaveRole`, `addUpstream`, `dropUpstream`, `downstreamAllCaughtUp`, lines 370-600, 1048-1120, 1270-1315, 1825-1975, 2015-2235, 2350-2395, 2700-2910)
- `src/main/java/io/velo/persist/BigStringFiles.java` — `containsUuid` (205-230), `commitStagedFile` / `deleteBigStringFileIfExist` (515-595)
- `src/main/java/io/velo/DictMap.java` — binlog broadcast (175-225)
- `src/main/java/io/velo/SocketInspector.java` — `onDisconnect` (1105-1150)
- `src/main/java/io/velo/VeloUserDataInSocket.java` — whole file (1-358)
- `src/main/java/io/velo/command/FGroup.java` — `failover` (115-225)
- `src/main/java/io/velo/command/RGroup.java` — `replicaof` (245-260), `role` (690-755)
- `src/main/java/io/velo/command/SGroup.java` — `slaveof` (805-865)
- `src/main/java/io/velo/command/WGroup.java` — `wait` (80-215)
- `src/main/java/io/velo/command/AGroup.java` — `appendAclUpdateBinlog` (470-540)
- `src/main/java/io/velo/MultiWorkerServer.java` — slot worker startup, `resumePendingRoleTransition`, `onStop` (1190-1360)
- `dyn/src/io/velo/command/InfoCommand.groovy` — `replication()` (265-365)

Reference docs (ground truth):

- `doc/design/09_replication_design.md` — Velo Replication Design (v2)
- `doc/bug_reviews/STATE.md` — id allocation (`next_bug_id = 100`) and Bug 99.6 cross-reference
- `.opencode/skills/velo-bug-review/templates/report.md` — report format (path corrected in stage 3; the review noted the original `doc/skills/...` did not exist)

Baseline test run:

```bash
./gradlew :test --tests "io.velo.repl.v2.*" --tests "io.velo.repl.Repl*" --tests "io.velo.repl.TcpClientTest" --tests "io.velo.repl.RoleTransitionStateTest"
# BUILD SUCCESSFUL (2m46s) — all existing replication v2 unit tests pass
```

---

## Finding 1 (Bug 100.1): `DownstreamRegistry.expandReadBatch` ignores `maxBytes` and `Repl.MAX_CONTENT_LENGTH`, causing permanent replication stalls on `BIG_STRING_REF` bursts

**Severity:** High
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — agent 2, round 1: temp spec + live runs A/B/C (see Review Feedback); impact REFINED — the stall threshold is the master's free direct memory (≈50 MiB of big strings on a default deployment), not 64 MiB, and the sub-64 MiB failure is an `OutOfMemoryError` on the net worker — **agent 1, stage 3: accepted; the refined impact below the title supersedes the "65+ big strings" wording in Trigger / impact; Severity High stands** — **fixed in stage 4: `735d7a05`** — **stage 5 re-review (agent 2): ACCEPTED (`fixed`)**

### Cited files / lines

```java
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:760-808
private WireReply buildFetchReply(long fromLsn, int maxBytes) {
    try {
        var readResult = binlog.readBatch(fromLsn, maxBytes);
        if (readResult.expired()) {
            return errorReply(ReplErrorCode.LSN_EXPIRED,
                    "Requested LSN " + fromLsn + " is older than earliestLsn " + binlog.earliestLsn());
        }
        byte[] wireBytes = expandReadBatch(readResult.bytes());
        return new WireReply(ReplMessageType.FETCH_BATCH,
                new FetchBatchPayload(binlog.replId(), binlog.headLsn(), readResult.nextLsn(),
                        oneSlot.isReadonly(), serveSlotSupplier.getAsBoolean(), wireBytes));
    } catch (IOException | RuntimeException e) { ... }
}

private byte[] expandReadBatch(byte[] framedRecords) {
    ...
    while (buf.hasRemaining()) {
        var rec = SeqBinlogRecord.decode(buf);
        if (rec.type() == SeqBinlogRecord.Type.BIG_STRING_REF) {
            var ref = BigStringRefPayload.decode(rec.payload());
            var bigStringFiles = oneSlot.getBigStringFiles();
            byte[] data = bigStringFiles == null
                    ? null
                    : bigStringFiles.getBigStringBytes(ref.uuid(), ref.bucketIndex(), ref.keyHash(), false);
            if (data == null) { continue; }
            ...
            for (int offset = 0; offset < data.length; offset += bigStringChunkSize) {
                int len = Math.min(bigStringChunkSize, data.length - offset);
                byte[] chunk = Arrays.copyOfRange(data, offset, offset + len);
                wireItems.add(new WireBigChunkItem(
                        ref.uuid(), ref.bucketIndex(), ref.keyHash(), data.length, offset, chunk));
            }
            wireItems.add(WireRecordItem.fromRecord(rec));
        } else {
            wireItems.add(WireRecordItem.fromRecord(rec));
        }
    }
    return BinlogPayloadCodec.encodeWireItems(wireItems);
}
```

```java
// src/main/java/io/velo/repl/Repl.java:41, 192-199
public static final int MAX_CONTENT_LENGTH = 64 * 1024 * 1024;
...
private static void validateContentLength(int contentLength) {
    if (contentLength < 0) {
        throw new IllegalArgumentException("Repl content length should be non-negative");
    }
    if (contentLength > MAX_CONTENT_LENGTH) {
        throw new IllegalArgumentException("Repl content length exceeds max length=" + MAX_CONTENT_LENGTH);
    }
}
```

### Root cause

`binlog.readBatch(fromLsn, maxBytes)` bounds only the **on-disk** binlog byte length (`maxBytes = 1 MiB` by default via `UpstreamSession.DEFAULT_FETCH_MAX_BYTES`). Because each `BIG_STRING_REF` record on disk stores only ~100 bytes of metadata, a single `1 MiB` read can return hundreds or thousands of `BIG_STRING_REF` records. `expandReadBatch(...)` unconditionally reads every referenced big-string file from `BigStringFiles` and emits all `WireBigChunkItem`s into a single `FetchBatchPayload` without bounding the expanded wire length against `maxBytes` or `Repl.MAX_CONTENT_LENGTH` (64 MiB).

### Trigger / impact

- Writing ~65+ big strings of ~1 MiB each to a slot writes only ~6.5 KiB to `SeqBinlog`, so a replica's `FETCH(fromLsn, 1 MiB, waitMs)` reads all of them in one `readBatch`.
- `expandReadBatch` produces a `FetchBatchPayload` > 64 MiB; serializing it in `Repl.buffer(...)` throws `IllegalArgumentException("Repl content length exceeds max length=67108864")`.
- Because `appliedLsn` on the replica never advances, every reconnect re-sends `FETCH(fromLsn, 1 MiB, waitMs)` and triggers the exact same > 64 MiB frame failure in an infinite loop — **permanently stalling incremental replication** for that slot until the binlog expires or an operator forces a full resync.
- Even below 64 MiB, it violates the `maxBytes` budget and causes 3–4x heap spikes (full file read + chunk copies + `encodeWireItems` + `Repl.buffer`).

### Suggested fix direction

Enforce `maxBytes` (and strictly `< Repl.MAX_CONTENT_LENGTH` minus `FetchBatchPayload` fixed header overhead) while iterating decoded records in `buildFetchReply` / `expandReadBatch`: stop before adding a record whose expanded wire size would exceed the budget (always allowing at least one record when the batch is empty), and compute `nextLsn = fromLsn + consumedOnDiskBytes` using `rec.encodedLength()` for only the records included in the wire batch.

---

## Finding 2 (Bug 100.2): `DownstreamSession` is not bound to `binlog.replId()`, causing false `WAIT` / `downstreamAllCaughtUp()` and mid-record `CorruptRecordException` after `SeqBinlog.rebase()`

**Severity:** ~~High~~ → **Medium** (agent 2 suggestion, accepted by agent 1 in stage 3: the stale window is one replica round trip, the replica side self-heals on every path, the consumer with teeth is the cutover gate)
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — agent 2, round 1: temp spec (3-node chain, real slot-owned registry); both false positives and the mid-record `ERROR(INTERNAL)` reproduced; severity refinement High → Medium suggested in Review Feedback — **agent 1, stage 3: accepted as is** — **fixed in stage 4: `9fadd3f8` (+ the sibling `c464f44c` for the third consumer, `FAILOVER`)** — **stage 5 re-review (agent 2): ACCEPTED (`fixed`, both `9fadd3f8` and `c464f44c`)**

### Cited files / lines

```java
// src/main/java/io/velo/repl/v2/DownstreamSession.java:15-22
public final class DownstreamSession {
    private final long sessionId;
    private final String announceAddr;
    private volatile long ackedLsn;
    private volatile long lastActiveMs;
    private volatile boolean inSnapshot;
    private @Nullable SnapshotReader snapshotCursor;
    private boolean hasPendingWaiter;
    // NOTE: no replId field
```

```java
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:422-455
long earliestLsn = binlog.earliestLsn();
if (req.fromLsn() < earliestLsn) {
    return new SyncResult(errorReply(ReplErrorCode.LSN_EXPIRED, ...));
}

long headLsn = binlog.headLsn();
if (req.fromLsn() > headLsn) {
    return new SyncResult(errorReply(ReplErrorCode.REPLID_MISMATCH, ...));
}
...
session.setAckedLsn(Math.max(session.ackedLsn(), req.fromLsn()));
notifyWaitListeners();
...
if (req.fromLsn() < headLsn) {
    return new SyncResult(buildFetchReply(req.fromLsn(), req.maxBytes()));
}
```

```java
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:540-552
public @NotNull Set<String> replicasAtOrAbove(long targetLsn) {
    var identities = new HashSet<String>();
    for (var session : sessionsSnapshotCache) {
        if (!session.isInSnapshot() && session.ackedLsn() >= targetLsn) {
            identities.add(replicaIdentity(session));
        }
    }
    return identities;
}
```

### Root cause

`SeqBinlog.rebase(...)` (called in `OneSlot.commitAsMasterRole` and on dual-role migration snapshot completion in `UpstreamSession.handleSnapshotData`) resets `headLsn = 0` under a new `replId` and cancels parked `FetchWaiter`s, but leaves unparked `DownstreamSession`s registered in `DownstreamRegistry.sessions`. Because `DownstreamSession` does not record the `replId` negotiated during `HELLO`, any replica between `FETCH_BATCH` and its next `FETCH` remains registered with its stale `ackedLsn` from the old `replId` (e.g., `ackedLsn = 50000`).

### Trigger / impact

1. **False `WAIT` satisfaction and false `downstreamAllCaughtUp()`:** Immediately after `rebase()`, new writes on the new `replId` get small LSNs (e.g. `lsn = 100`). `DownstreamRegistry.replicasAtOrAbove(100)` sees the stale session with `ackedLsn = 50000 >= 100` and counts it as caught up; `WAIT 1 1000` returns `1` for writes the replica never received (violating Redis `WAIT` durability semantics), and `OneSlot.downstreamAllCaughtUp()` computes `100 - 50000 <= 64 KiB` (`true`).
2. **Mid-record `CorruptRecordException` on next `FETCH`:** If new writes advance the rebased binlog past the replica's old `fromLsn` (e.g., `fromLsn = 500 <= headLsn = 600`), `handleFetch` passes `earliestLsn <= fromLsn <= headLsn`, updates `ackedLsn`, wakes `WAIT` listeners, and calls `binlog.readBatch(500, maxBytes)` at an arbitrary mid-record byte offset in the new binlog. `SeqBinlog.readBatch` throws `CorruptRecordException`, which `buildFetchReply` maps to `ERROR(INTERNAL)` instead of `ERROR(REPLID_MISMATCH)`.

### Suggested fix direction

Record `replId` on `DownstreamSession` during `handleHello`. In `handleFetch` and `handleSnapshotNext`, check `session.replId() != binlog.replId()` before updating `ackedLsn` or notifying `WAIT` listeners, and immediately return `ERROR(REPLID_MISMATCH)` (dropping the stale session). In `replicasAtOrAbove(...)` and `OneSlot.downstreamAllCaughtUp()`, ignore sessions whose `session.replId() != binlog.replId()`.

---

## Finding 3 (Bug 100.3): `ReplErrorCode.NOT_SERVING` conflates "unknown/cancelled session" with "slot not served", permanently killing `UpstreamSession` on idle eviction or aborted `FAILOVER`

**Severity:** High — arbitrated by agent 2 in stage 5: **High stands** (idle eviction of a *parked* `FETCH` — the steady state of a caught-up replica — was still fatal before `fc4b5f8d`)
**Class:** Correctness
**Status:** `PARTIALLY CONFIRMED` — agent 2, round 1: true at the baseline `1dd4560f`; the "Unknown session" half is already fixed at HEAD by `0e301487` + `bdf9445b` (bug 99.6 follow-ups, answers `RETRYABLE`); the "Fetch cancelled" half is reproduced at HEAD (see Review Feedback) — **agent 1, stage 3: `PARTIALLY CONFIRMED` accepted, trigger inventory REFINED with new evidence: what `bdf9445b` closed is the un-parked path of trigger #1 only; the idle eviction of a *parked* `FETCH` (the steady state of a caught-up replica) still answers the fatal `NOT_SERVING "Fetch cancelled"` at HEAD and still closes the replica for good (`logs/20261228_045259_replication_v2_stage3_agent1_bug_100.log`)** — **fixed in stage 4 (the remainder): `fc4b5f8d`** — **stage 5 re-review (agent 2): ACCEPTED (`fixed`; severity High stands)**

### Cited files / lines

```java
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:218-220, 409-412
var code = rebased ? ReplErrorCode.REPLID_MISMATCH : ReplErrorCode.NOT_SERVING;
var message = rebased ? "Binlog rebased while fetch was parked" : "Fetch cancelled";
...
var session = sessions.get(sessionId);
if (session == null) {
    return new SyncResult(errorReply(ReplErrorCode.NOT_SERVING, "Unknown session: " + sessionId));
}
```

```java
// src/main/java/io/velo/repl/v2/UpstreamSession.java:913-926
case NOT_SERVING -> {
    if (state == State.HANDSHAKING) {
        log.warn("Received {} from master ({}:{}) for slot {}, sessionId={}: {}; retrying the handshake",
                err.code(), masterHost, masterPort, slot, sessionId, err.message());
        scheduleReconnect();
    } else {
        log.error("Received fatal {} from master ({}:{}) for slot {}, sessionId={}: {}; closing session",
                err.code(), masterHost, masterPort, slot, sessionId, err.message());
        transitionTo(State.CLOSED);
    }
}
```

```java
// src/main/java/io/velo/persist/OneSlot.java:502-506
Runnable onClosed = () -> {
    if (this.upstreamSession == holder[0]) {
        this.upstreamSession = null;
    }
};
```

### Root cause

`DownstreamRegistry` returns `ReplErrorCode.NOT_SERVING` for transient session-loss events that do not mean the master stopped serving the slot:
1. `"Unknown session: ..."` in `handleFetch` / `handleSnapshotNext` — occurs after `OneSlot`'s periodic task calls `downstreamRegistry.evictStaleSessions(30_000L)` during a > 30 s GC/network pause while the TCP socket stays open, or under bootstrap races (Bug 99.6).
2. `"Fetch cancelled"` in `PendingFetch.onCancelled()` — occurs when `registry.closeAll()` runs during an `FGroup` `FAILOVER` that subsequently aborts on another slot and rolls back (`FGroup.java:146-185`).

`UpstreamSession.handleError` treats `NOT_SERVING` in `SNAPSHOT` or `STREAMING` as **fatal** (`transitionTo(State.CLOSED)`), and `OneSlot.attachUpstream`'s `onClosed` callback clears `this.upstreamSession = null`.

### Trigger / impact

A single 30-second pause or an aborted `FAILOVER` permanently terminates replication for the affected slot (`upstreamSession = null`, `canRead = false`, never reconnects) even though `RoleController.role()` remains `SLAVE` and the master is still actively serving the slot.

### Suggested fix direction

Separate transient session-loss errors from permanent slot-not-served teardown: either return a retryable error code (e.g., a dedicated `SESSION_UNKNOWN` code or `INTERNAL`) for `"Unknown session"` and `"Fetch cancelled"`, or have `UpstreamSession` reconnect with backoff (re-running `HELLO`) on `NOT_SERVING` while relying on `HiPayload.serveSlot == false` / `FetchBatchPayload.serveSlot == false` for intentional slot teardown.

---

## Finding 4 (Bug 100.4): `LocalPersistSlotRoleOperations.rollbackSlotOnAbort` corrupts role on prepare-phase abort

**Severity:** Medium
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — agent 2, round 1: real `LocalPersistSlotRoleOperations.rollbackSlotOnAbort` in both directions (temp spec); the production rollback body has zero test coverage today — **agent 1, stage 3: accepted as is; two fix constraints added (restore `roleSnapshot` too; re-attach must resume incrementally)** — **fixed in stage 4: `7db9f27f`** — **stage 5 re-review (agent 2): CHANGES REQUESTED (C1, C2 — Medium)** — **fixed in follow-up (agent 1): `cf7db818` (C1), `bb0424f4` (C2)** — **stage 5 re-review 2 (agent 2): ACCEPTED (`fixed`)**

### Cited files / lines

```java
// src/main/java/io/velo/repl/v2/LocalPersistSlotRoleOperations.java:152-176
@Override
public void rollbackSlotOnAbort(short slot, @NotNull RoleTransitionState.TargetRole failedTargetRole) {
    var oneSlot = requireSlot(slot);
    try {
        if (failedTargetRole == RoleTransitionState.TargetRole.SLAVE) {
            // Demotion aborted before commit: restore master writability/readability/binlog
            var dynConfig = oneSlot.getDynConfig();
            if (dynConfig != null) {
                if (!dynConfig.isBinlogOn()) {
                    dynConfig.setBinlogOn(true);
                }
                if (oneSlot.isReadonly()) {
                    oneSlot.setReadonly(false);
                }
                if (!oneSlot.isCanRead()) {
                    oneSlot.setCanRead(true);
                }
            }
        } else {
            // Promotion aborted before commit: if still configured as a slave, reconnect to previous upstream
            var masterHp = RoleController.getInstance().masterHostAndPort();
            if (masterHp != null && oneSlot.getUpstreamSession() == null) {
                oneSlot.commitAsSlaveRole(masterHp.host, masterHp.port);
            }
        }
    } catch (IOException e) { ... }
}
```

### Root cause

`rollbackSlotOnAbort` hardcodes two invalid assumptions about the pre-transition state:
1. When `failedTargetRole == SLAVE`, it assumes the node was previously a writable `MASTER` and unconditionally sets `binlogOn(true)`, `readonly(false)`, and `canRead(true)`.
2. When `failedTargetRole == MASTER`, it reads `RoleController.getInstance().masterHostAndPort()` from in-memory state, which is `null` during startup crash recovery (`RoleController.rollbackInterruptedPreparingOnStartup`, lines 1068-1101) because `RoleController` boots with default `roleSnapshot = (MASTER, null)`.

### Trigger / impact

- **Failed slave retargeting (`SLAVE A -> SLAVE B`):** If an existing slave of Master A executes `REPLICAOF B` and `prepareSlotForSlave` fails on slot 1 after slot 0 prepared, rolling back slot 0 promotes slot 0 to a **writable master** (`readonly=false, canRead=true, binlogOn=true`) while `RoleController.role()` remains `SLAVE` of Master A and slot 0's old upstream session to Master A is still attached.
- **Startup recovery of interrupted promotion `PREPARING` (`SLAVE -> MASTER`):** `rollbackSlotOnAbort` is a no-op (`masterHp == null`), `RoleController` persists `ABORTED` and lifts the write fence, and prepared slots remain stuck in `readonly = true` with no upstream while `RoleController.role()` reports `MASTER`.

### Suggested fix direction

Persist the prior role and upstream endpoint in `RoleTransitionState` when starting `PREPARING`, and pass that prior state into `rollbackSlotOnAbort` so both live aborts and startup `PREPARING` rollbacks restore the true pre-transition role.

---

## Finding 5 (Bug 100.5): `OneSlot.prepareForSlaveRole()` does not detach an existing `UpstreamSession` during slave retargeting

**Severity:** Medium
**Class:** ~~Concurrency~~ → **Correctness (state management)** — corrected by agent 1 in stage 3 on the review's point: there is no race, the session is simply never closed
**Status:** `CONFIRMED (reproduced)` — agent 2, round 1: temp spec (real `attachUpstream` wiring + fixture-driven session); must land after 100.4 (see Review Feedback) — **agent 1, stage 3: accepted as is** — **fixed in stage 4: `4d5238ca`** — **stage 5 re-review (agent 2): ACCEPTED (`fixed`)**

### Cited files / lines

```java
// src/main/java/io/velo/persist/OneSlot.java:2759-2777
public void prepareForSlaveRole() throws IOException {
    checkOwner();
    if (dynConfig != null) {
        if (!isReadonly()) {
            setReadonly(true);
        }
        if (isCanRead()) {
            setCanRead(false);
        }
    }
    if (downstreamRegistry != null) {
        downstreamRegistry.closeAll();
    }
    if (dynConfig != null && dynConfig.isBinlogOn()) {
        dynConfig.setBinlogOn(false);
    }
    log.warn("Repl prepare for slave role, slot={}", slot);
}
```

### Root cause

`prepareForSlaveRole()` sets `readonly = true`, `canRead = false`, closes downstream sessions, and disables binlog, but never closes an existing `upstreamSession`.

### Trigger / impact

- When retargeting a slave from Master A to Master B (`REPLICAOF B`), the existing `UpstreamSession` to Master A remains active throughout `PREPARING`, `PREPARED`, and `COMMITTING`, continuing to apply writes from Master A and setting `canRead = true` on every `FETCH_BATCH` (`UpstreamSession.java:801-803`).
- If `COMMITTING` fails partway (entering `FAILED_FENCED`), already-committed slots replicate from Master B while uncommitted slots continue replicating from Master A (split upstream across slots on the same node).

### Suggested fix direction

Close and clear any existing `upstreamSession` in `prepareForSlaveRole()` (or whenever its target differs from the new upstream) so no stale upstream stream can mutate the slot or flip `canRead` during the transition or while `FAILED_FENCED`.

---

## Notes / non-findings

Checked and verified correct (recorded so later rounds do not re-investigate):

- **`BigStringFiles.commitStagedFile` vs `containsUuid` cleanup:** `commitStagedFile` does not insert into `bigStringKeyByUuid`, so the `!applied && !bigStringFiles.containsUuid(uuid)` cleanup guard in `SnapshotApplier.applyKvEntry` and `UpstreamSession.applyRecordItem` correctly deletes unreferenced staged files when `putIfSeqBigger` rejects a stale entry.
- **`SeqBinlog` active/sealed channel isolation & recovery:** The active writer `FileChannel` is never placed in `readChannelCache`, so LRU eviction cannot close the writer; `recoverActiveFile` validates CRC32 and truncates torn tails cleanly.
- **`SnapshotReader` WAL tombstone shadowing:** `emitTombstoneIfShadowingBucket` properly emits a delete tombstone when an expired WAL entry shadows a live `KeyBucket` entry, and `SnapshotApplier` handles `BigChunkItem`s split across `SnapshotBatch` boundaries.
- **`VeloUserDataInSocket` cross-thread visibility:** `downstreamSessionId` and `downstreamSlot` are `volatile`, safely visible between `XGroup.handleHello` (slot worker) and `SocketInspector.onDisconnect` (net worker).
- **`FETCH_BATCH` `FLUSH` partial-failure retry:** If a `FETCH_BATCH` applies `FLUSH` and then fails on a later item in the same batch, `appliedLsn` is not advanced and reconnect replays the batch including `FLUSH`, keeping replay idempotent.

Minor hygiene observations (non-blocking):

- `UpstreamSession.applyRecordItem` (`DYN_CONFIG`, line 858) calls `oneSlot.getDynConfig().update(...)` without a null check on `getDynConfig()` (and `DynConfigPayload` currently has no production producer).
- `SeqBinlog.readMeta` (lines 793-802) does not reject a corrupted `replId == 0L` (which collides with uninitialized `HelloPayload(savedReplId = 0)`).
- `RoleController` (line 341) stores `newReplId` in `RoleTransitionState.BinlogTarget(0, newReplId).offset()`; works consistently, but the record field name/Javadoc still reflect v1's `(fileIndex, offset)`.

---

## Reviewer checklist (for AI agent 2)

- **Finding 100.1:** Append ~70 `BIG_STRING_REF` records pointing to 1 MiB big-string files into a `SeqBinlog` (~7 KiB on disk), call `DownstreamRegistry.handleFetch(sessionId, new FetchPayload(0, 1024 * 1024, 0), null)`, and assert that `Repl.reply(..., wireReply.type(), wireReply.payload()).buffer()` throws `IllegalArgumentException: Repl content length exceeds max length=67108864` (and that even with 5 x 1 MiB big strings, the returned `recordBytes.length` vastly exceeds `maxBytes = 1 MiB`).
- **Finding 100.2:** Register a downstream session via `handleHello` at `replId = A`, advance `ackedLsn` to `5000` via `handleFetch`, then call `seqBinlog.rebase(B)` (while session has no parked waiter) and append a small record (`headLsn = 100`). Assert: (a) `registry.replicasAtOrAbove(100)` erroneously returns the stale session; (b) after appending > 500 bytes under `replId = B`, `handleFetch(sessionId, new FetchPayload(500, 1024 * 1024, 0), null)` hits `CorruptRecordException` / `ERROR(INTERNAL)` instead of `ERROR(REPLID_MISMATCH)`.
- **Finding 100.3:** Drive an `UpstreamSession` into `STREAMING`, evict its session on `DownstreamRegistry` via `evictStaleSessions(0)` (or call `registry.closeAll()` while parked), deliver the resulting `ERROR(NOT_SERVING)` to `UpstreamSession.onMessage`, and assert that `UpstreamSession.state()` transitions permanently to `State.CLOSED` instead of reconnecting.
- **Finding 100.4:** (a) Configure a 2-slot node as `SLAVE` of Master A, invoke `demoteToSlave(Master B)` with slot 1 failing in `prepareSlotForSlave`, and assert slot 0 is rolled back to `readonly = false, canRead = true, binlogOn = true` while `RoleController.role() == SLAVE`. (b) Persist a `RoleTransitionState` with `targetRole = MASTER, phase = PREPARING, preparedSlots = [0]` and invoke `resumePendingRoleTransition` on a fresh `RoleController`; assert slot 0 stays `readonly = true` with no upstream while `RoleController` finishes `ABORTED` and `role() == MASTER`.
- **Finding 100.5:** Attach an `UpstreamSession` to Master A on a `OneSlot`, call `prepareForSlaveRole()`, and assert `oneSlot.getUpstreamSession()` is still non-null and not `CLOSED` (and a subsequent `FETCH_BATCH` flips `oneSlot.isCanRead()` back to `true`).

---

## Review Feedback (AI agent 2, round 1)

**Method:** Spock temp spec (5 features: real slot-owned `SeqBinlog` + `DownstreamRegistry`, the `UpstreamSessionTest` in-memory wire fixtures, a real 2-slot `LocalPersist`) → live two-process run (master + replica JVMs from the jar, replica frozen with `SIGSTOP`) → static inspection of every cited line at the baseline commit.

**Reviewed at:** the report baseline `1dd4560f653a4a3f5b71f3b232f095bb47ee4f64` (all cited ranges re-checked there — exact, except `DownstreamRegistry.java:409-412`, which lands on javadoc; the `Unknown session` return is line 416) **and re-verified at HEAD `8e3f3873c53eeb3f46b0e70b48fc9b15716ab5ba`**, which is two fix commits past the baseline (`0e301487`, `bdf9445b` — both touch exactly the code 100.3 cites). Every number below is from HEAD; the live jar was verified byte-identical to the HEAD compile (`DownstreamRegistry.class` sha256 `52b718d1c4dac9ea` in jar and `build/classes`).

**Evidence:** `logs/20261228_040306_replication_v2_review_agent2_bug_100.log` — temp-spec run 1 and run 2, `./gradlew jar`, live runs A/B/C; archived temp spec `logs/20261228_040306_replication_v2_review_agent2_bug_100_tempSpec.groovy`; archived live script `logs/20261228_040306_replication_v2_live_100_1.sh`. Disclosure: temp-spec run 1 failed 2/5 on **reviewer fixture mistakes** (100.1: an exact wire-length equality that ignored ~213 B of wire-item framing per ref; 100.5: asserted on the first instead of the last queued frame); corrected in run 2 without touching production code, both runs kept in the log. The temp spec asserts the *current* behaviour, so "5/5 green" means all five findings reproduce.

| Finding | Verdict | Evidence |
|---|---|---|
| 100.1 | CONFIRMED (reproduced) | temp spec + 3 live runs: 30 keys catch up, 60 and 70 keys stall forever — impact REFINED (threshold ≈ free direct memory, not 64 MiB; failure below 64 MiB is an `OutOfMemoryError` on the net worker) |
| 100.2 | CONFIRMED (reproduced) | 3-node chain temp spec: stale session counted by `replicasAtOrAbove` **and** `OneSlot.downstreamAllCaughtUp()`; stale FETCH → `ERROR(INTERNAL)` from a mid-record read — severity refinement suggested (High → Medium) |
| 100.3 | PARTIALLY CONFIRMED | true at the baseline; the "Unknown session" half is **already fixed at HEAD** by the bug-99 follow-ups; the "Fetch cancelled" half reproduced at HEAD |
| 100.4 | CONFIRMED (reproduced) | real `LocalPersistSlotRoleOperations.rollbackSlotOnAbort` both directions; the production rollback body has zero test coverage today |
| 100.5 | CONFIRMED (reproduced) | real `attachUpstream` wiring + fixture-driven session: upstream survives `prepareForSlaveRole`, a late `FETCH_BATCH` flips `canRead` back to `true` — must land after 100.4 |

### 100.1 — CONFIRMED (reproduced), impact refined

Temp spec (HEAD), `maxBytes = UpstreamSession.DEFAULT_FETCH_MAX_BYTES = 1 MiB`, keys of `CompressedValue.VALUE_MAX_LENGTH = 1 MiB` (the largest value `SET` accepts, `SGroup.java:880`):

```
[100.1] 5 refs: onDisk=345B maxBytes=1048576 wire=5243945B                 <- frame legal, 5x the requested budget
[100.1] 70 refs: onDisk=4890B maxBytes=1048576 wire=73415290B MAX_CONTENT_LENGTH=67108864
[100.1] buffer() threw: IllegalArgumentException: Repl content length exceeds max length=67108864
[100.1] after reconnect (HELLO INCREMENTAL + same fromLsn): wire=73415290B again
```

Live (script above; master and replica from the HEAD jar, replica `SIGSTOP`ed, N × 1 MiB written on the master, `SIGCONT`, observe):

| run | keys | frame | master log | replica |
|---|---|---|---|---|
| A | 70 | ≈ 73.4 MB > 64 MiB | `127 × java.lang.IllegalArgumentException: Repl content length exceeds max length=67108864` | `127 × Scheduling upstream reconnect` in ~38 s (~4 Hz); `ERR cannot read` for all 70 keys for the whole 30 s; master `connected_slaves:0` |
| B (control) | 60 | ≈ 61.9 MB **< 64 MiB** | `exceeds max length` = 0, but `5 × ERROR [io.activej.eventloop.Eventloop(1129)] - Fatal error in TcpSocket{… writeBuf=X-REPL…}` = `java.lang.OutOfMemoryError: Cannot reserve 61880835 bytes of direct buffer memory (allocated: 14143522, limit: 67108864)` at `sun.nio.ch.Util.getTemporaryDirectBuffer → SocketChannelImpl.write → io.activej.net.socket.tcp.TcpSocket.doWrite → Eventloop.onWrite` | request timeout (5 s) → reconnect every ~5.6 s; `ERR cannot read` for all 60 keys; master `slave0 …state=online,offset=253,lag=0` |
| C (control) | 30 | ≈ 31.4 MB | 0 fatal errors | catches up in < 1 s: `30 × STRLEN = 1048576`, 0 reconnects |

Run B did not behave as the finding predicts and is why the impact needs refining:

1. **The stall threshold is the master's free direct memory, not 64 MiB.** `TcpSocket.doWrite` writes the heap frame through `SocketChannel.write`, which needs a *direct* buffer the size of the whole frame; with the documented launch flag `-XX:MaxDirectMemorySize=64m` (`AGENTS.md` lines 57, 60, 272) and ~14 MB already in use, ~50 MiB of big-string data in one `FETCH` — not 65 — is enough, and that failure is an `OutOfMemoryError` thrown inside the net-worker event loop, not a clean `IAE`. Root cause and fix are the same (unbounded `expandReadBatch`); the report's "65+" and "even below 64 MiB it … causes 3–4x heap spikes" should read "`min(Repl.MAX_CONTENT_LENGTH, free direct memory)`, and below 64 MiB it is still a permanent stall".
2. **The loop is tight, not backing off.** `UpstreamSession.transitionTo(STREAMING)` resets `currentBackoffMs = 0` (`UpstreamSession.java:512-517`) after every `HI(INCREMENTAL)`, so each cycle reconnects after 200 ms (127 cycles in 38 s in run A), and the master materialises ~2× the wire size (chunk copies + the `encodeWireItems` array, `DownstreamRegistry.java:804-817`) on every cycle *before* `Repl.buffer()`'s length check runs — a master-side CPU/heap hazard on top of the stall.
3. **Observability lies during the stall.** The replica reports `master_link_status:up` (`InfoCommand.groovy:292`: `linkUp = state == STREAMING`) and the master reports the replica `state=online … lag=0` (run B) while every read answers `ERR cannot read`.
4. **Fix constraints for stage 4.** Bound the *expanded* size in `buildFetchReply` (the on-disk `readBatch` is already bounded); keep each `BIG_STRING_REF` unit whole (all its chunks + the record) because `UpstreamSession.handleFetchBatch` rejects a batch that ends with an in-flight big string (`UpstreamSession.java:776-778`); one unit is ≤ 1 MiB + ~220 B, so "at least one record" means one whole unit and a batch stays ≲ 2 MiB — far below both limits; `nextLsn` may only advance over the records actually included (`readResult.nextLsn()` is derived from on-disk consumption, so it must be recomputed).
5. **Design-level note (doc / hardening, not this fix).** `Repl.MAX_CONTENT_LENGTH` (64 MiB) equals the *entire* direct-memory budget of the documented JVM flags, so the legal maximum frame can never be written on a default deployment; either lower the constant or write large frames in bounded chunks.

Severity: **High** stands (live-reproduced permanent replication stall + master-side allocation churn).

### 100.2 — CONFIRMED (reproduced), severity refinement suggested

Temp spec: Source → Target (dual role, `relayBinlog = targetSlot.getSeqBinlog()`, the **real slot-owned** registry) → Downstream; Target carries ~100 KiB of its own binlog history; the Downstream is caught up with its next `FETCH` queued but not yet delivered when Target's full snapshot completes and rebases (`UpstreamSession.java:697-703`). Passed assertions, in order:

```
[100.2] replId -3411792780755739896 -> 88745300871663887, stale ackedLsn=103640 newHead=145 replicasAtOrAbove=[10.0.0.2:1] downstreamAllCaughtUp=true
io.velo.repl.v2.SeqBinlogRecord$CorruptRecordException: Invalid binlog record payload length at LSN 103640: 2038004089
	at io.velo.repl.v2.SeqBinlog.readBatch(SeqBinlog.java:429)
	at io.velo.repl.v2.DownstreamRegistry.buildFetchReply(DownstreamRegistry.java:765)
	at io.velo.repl.v2.DownstreamRegistry.handleFetch(DownstreamRegistry.java:478)
[100.2] stale FETCH -> ERROR(INTERNAL) "Failed to read binlog batch: Invalid binlog record payload length at LSN 103640: 2038004089"
```

After the rebase the session is still registered with its old-stream `ackedLsn`, has no parked waiter, and nothing was delivered to it; one small relayed record on the new stream (head 145) then makes `replicasAtOrAbove(145)` return the replica **and** `OneSlot.downstreamAllCaughtUp()` return `true`; the ack listener fires once before the read fails; afterwards the link self-heals (STREAMING, caught up, new `replId`).

Refinements for stage 3:

- **Only un-parked sessions are affected.** A waiter parked at the instant of the rebase is completed with `REPLID_MISMATCH` immediately (`SeqBinlog.rebase` → `cancelAllWaiters`, covered by `DownstreamRegistryTest.groovy:860-868` and `UpstreamSessionTest.groovy:1535-1656`). The stale window is therefore one replica round-trip, not indefinite.
- **Impact (b) is not a stall.** The mid-record read yields `ERROR(INTERNAL)`, which `UpstreamSession.handleError` treats as "reconnect" (`UpstreamSession.java:937-941`); the next `HELLO` sees the new `replId` → `FULL_SNAPSHOT`. Cost: one wasted reconnect plus an ERROR-level log with a stack trace and a misleading "internal" classification.
- **The consumer with teeth is the cluster cutover gate, not `WAIT`.** `OneSlot.downstreamAllCaughtUp()` has exactly one production caller — `ClusterxCommand.setslot`, `dyn/src/io/velo/command/ClusterxCommand.groovy:1688-1693` (`slotOwner.hasDownstream() && slotOwner.downstreamAllCaughtUp()`), the "no sole owner without a synced replica" durability gate — which can pass while the replica is still on the old `replId`. (`grep` over `src/main` misses it; it lives under `dyn/`.)
- **Reachability is the design's own scenario.** A rebase with live downstream sessions needs a dual-role migration target whose upstream falls back to `FULL_SNAPSHOT` while replicas are attached — exactly design doc 09 line 173 ("so any existing downstream replicas cleanly re-sync").
- **Severity:** given the one-round-trip window, the self-healing `INTERNAL` path and the narrow reachability, the reviewer suggests **Medium**; keep **High** only if the cutover-gate consequence is judged in scope for this round.

Fix direction agreed (record `replId` on `DownstreamSession` at `HELLO`; compare before `setAckedLsn`/`notifyWaitListeners` in `handleFetch` and `handleSnapshotNext`; exclude mismatched sessions in `replicasAtOrAbove` and `downstreamAllCaughtUp`). Do **not** fix it by calling `downstreamRegistry.closeAll()` from `rebase()` — that would deliver the fatal "Fetch cancelled" (100.3) to every parked replica.

### 100.3 — PARTIALLY CONFIRMED (true at the baseline; half fixed at HEAD)

- **Baseline `1dd4560f`:** `"Unknown session"` → `NOT_SERVING` → fatal while `STREAMING` — true; the baseline test even asserted it (`git show 1dd4560f:src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy`, line 414: `code() == ReplErrorCode.NOT_SERVING`), and it is the live bootstrap symptom recorded as bug 99.6 (`logs/20261228_024922_cluster_module_rereview_agent2_bug_99.log`).
- **HEAD `8e3f3873`:** `0e301487` + `bdf9445b` added `ReplErrorCode.RETRYABLE` and `"Unknown session"` now answers `RETRYABLE` → `scheduleReconnect()` (temp spec: `unknownErr.code() == ReplErrorCode.RETRYABLE`; permanent test `UpstreamSessionTest.groovy:912-931`). **This half is already fixed** — not by this report's fix phase — and must not be re-fixed.
- **Still open at HEAD, reproduced:** a parked `FETCH` answered by `registry.closeAll()` on a slot that keeps being served (`FGroup.failover` line 145, `OneSlot.prepareForSlaveRole` line 2770, `closeReplicationForRelease` line 601):

```
[100.3] closeAll -> parked FETCH answered ERROR(NOT_SERVING) "Fetch cancelled" while isServingSlotForDownstream=true
[100.3] replica state=CLOSED activeTimers=0 onClosed=1
```

  `PendingFetch.onCancelled` (`DownstreamRegistry.java:218-228`) emits `NOT_SERVING` when not rebased; `UpstreamSession.handleError` closes on it (`UpstreamSession.java:919-923`); no reconnect is ever scheduled; the `onClosed` callback is what nulls `OneSlot.upstreamSession` (`OneSlot.java:502-506`). `FGroup.failover`'s abort rollback (lines 169-193) restores `readonly=false`/binlog but cannot undo `closeAll()`, so an aborted `FAILOVER` orphans every caught-up replica of the already-demoted slots for good. Same class, still fatal: the re-entrancy guard `"Session closed: …"` (`DownstreamRegistry.java:461-463`).
- **Severity at HEAD:** the remaining trigger is an aborted `FAILOVER` (or any `closeAll()` while the slot keeps being served) → the reviewer suggests **Medium** for the remainder; the author's **High** was right at the baseline. The report's excerpt of `handleError` is accurate for the baseline only (HEAD no longer retries `NOT_SERVING` in `HANDSHAKING`).
- **Fix note:** the demotion path (`prepareForSlaveRole` → `closeAll`) also closes replicas, which is defensible — but it should happen through the genuine terminal answer (`handleHello` → `NOT_SERVING "Slot N is not serving"` once `binlogOn` is off, `OneSlot.java:429-438`), not through a fatal code on a cancelled fetch. Regression tests should cover both: aborted `FAILOVER` → replica re-handshakes and gets `HI`; completed demotion → replica closes on `NOT_SERVING "… is not serving"`.

### 100.4 — CONFIRMED (reproduced)

Real 2-slot `LocalPersist` (the `OneSlotTest` role-lifecycle fixture), real `LocalPersistSlotRoleOperations`:

```
[100.4a] after rollback(SLAVE): readonly=false canRead=true binlogOn=true upstreamAttached=true
[100.4b] after startup rollback(PREPARING/MASTER): role=MASTER fenced=false phase=ABORTED slot1.readonly=true slot1.canRead=false slot1.upstream=null
```

- (a) `rollbackSlotOnAbort(0, SLAVE)` on a slot committed as slave yields a **writable, readable, binlog-on** slot with the upstream to A still attached (100.5) → `isServingSlotForDownstream()` is `true`: a node whose `role()` is still SLAVE accepts writes and serves replicas from its own binlog. The controller path `abortBeforeCommit` → `rollbackSlotOnAbort(slot, failedTarget)` (`RoleController.java:983-1034`) is exercised by `RoleControllerTest.groovy:433-459` only through a counting fake (`RoleControllerTest.groovy:245-253`); `LocalPersistSlotRoleOperationsTest.groovy` is an **empty spec** — the production rollback body has no coverage at all.
- (b) A fresh `RoleController` over a persisted `PREPARING / MASTER / prepared=[1]`: resume → `role=MASTER`, unfenced, `ABORTED`, and slot 1 stays `readonly=true`, `canRead=false`, no upstream — a master that rejects writes (and reads) until an operator re-runs `REPLICAOF NO ONE`. `masterHostAndPort()` is `null` at boot because `roleSnapshot` starts as `(MASTER, null)` (`RoleController.java:236`) and `RoleTransitionState.begin(...)` persists only the *target* (`RoleController.java:383-384, 498-499`); `runTwoPhaseTransition`'s first `save` (line 821) overwrites the prior `STABLE` slave state, so the pre-transition upstream is unrecoverable. Design doc 09 lines 237/240 promise "rolls back prepared slots" / "`PREPARING` → aborts cleanly and rolls back" — the code cannot honour that.
- Trigger rarity: (a) needs an `IOException` in `prepareForSlaveRole` or `transitionStore.save` on a non-first slot (EIO/ENOSPC); (b) needs a crash inside the `PREPARING` window. Rare, significant → **Medium** agreed.
- Fix direction agreed (persist the prior role + upstream in `RoleTransitionState` at `begin`, hand them to `rollbackSlotOnAbort`). (a) needs a fault-injection seam for stage 4's red test.

### 100.5 — CONFIRMED (reproduced)

```
[100.5] after prepareForSlaveRole: upstream=io.velo.repl.v2.UpstreamSession@5be521cd state=HANDSHAKING
[100.5] after late FETCH_BATCH from A: canRead=true readonly=true session=STREAMING next outbound frame=FETCH (to A)
```

- Real wiring: `commitAsSlaveRole(A)` → `prepareForSlaveRole()` → `upstreamSession` is the same, non-`CLOSED` session. Fixture-driven session in `STREAMING`: after `prepareForSlaveRole` sets `canRead=false`, an idle heartbeat `FETCH_BATCH` from A flips `canRead` back to `true` while `readonly=true`, and the session keeps long-polling A.
- Refinements: in the success path the window is only prepare → commit of a slot, because `commitAsSlaveRole(B)` → `attachUpstream(B)` closes the previous session (`OneSlot.java:450-454`); the stale session lives indefinitely only in `FAILED_FENCED`, where `roleSnapshot` still says SLAVE of A, so "keeps following A" is arguably the safest fenced state. The concrete defects are the `canRead` flip on a slot fenced for retargeting and the possibility of the stale session re-entering `SNAPSHOT` → `oneSlot.flush(false)` (`UpstreamSession.java:503-510`) mid-transition. There is no race — the session is simply never closed — so the class is better "Correctness / state management" than "Concurrency"; `OneSlotTest` only exercises `prepareForSlaveRole()` from a master state, and its explicit assertion that the sibling `prepareForMasterRole()` *detaches* (`OneSlotTest.groovy:2211-2213`) shows the asymmetry is an oversight, not design. **Medium** agreed (borderline Low).
- **Dependency:** closing the upstream in `prepareForSlaveRole()` makes an aborted demotion leave slots with *no* upstream unless `rollbackSlotOnAbort(slot, SLAVE)` re-attaches A — which needs the persisted prior upstream from 100.4. **Land 100.4 first.**

### Additional observations (not findings; recorded so later rounds do not re-investigate)

- **The report file is untracked** (`git status`: `?? doc/bug_reviews/bug_100_…md`) although `STATE.md` row 100 cites `1dd4560f` as the filing commit; that commit is "docs: record the bug 99 stage 5 re-review…" and does not contain the report. Agent 1 should commit it in stage 3 so the baseline is reproducible.
- Scope path `doc/skills/velo-bug-review/templates/report.md` → actual `.opencode/skills/velo-bug-review/templates/report.md`.
- `XGroup.handleReplRequest`'s `NOT_SERVING "Slot N is not initialized"` (`XGroup.java:176-178`) is only reachable for an out-of-range slot: slots are initialized in the DI `@Provides` chain (`MultiWorkerServer.java:1696`) before any handler or socket exists. Checked, not a finding.
- `UpstreamSession.java:598-599` passes 6 args to 5 placeholders when `cause == null` — log4j warns "found 5 argument placeholders, but provided 6" on every disconnect (127× in live run A). Cosmetic.
- Post-baseline drift that the fix agent must work from: `ReplErrorCode` now has `RETRYABLE(6)`; `UpstreamSession.handleError`'s `NOT_SERVING` arm no longer retries in `HANDSHAKING`; `DownstreamRegistry` line numbers shifted by +5…+7.

### Recommended fix order (for the fix agent)

1. **100.1** — High, live-reproduced permanent stall + master allocation churn; isolated to `DownstreamRegistry.buildFetchReply`/`expandReadBatch`. TDD: port the 5/70-ref temp spec, invert the expectations, assert `nextLsn` advances only over included records, then re-run the archived live script with 70 keys (must catch up like run C).
2. **100.3 (remainder)** — `"Fetch cancelled"` and `"Session closed"` → `RETRYABLE`; add the aborted-`FAILOVER` and completed-demotion regressions. Before any 100.2 variant that drops sessions on rebase.
3. **100.2** — bind `replId` to `DownstreamSession`; add the un-parked-stale-session case next to `UpstreamSessionTest.groovy:1535`. Independent of 1–2 otherwise.
4. **100.4** — persist prior role + upstream in `RoleTransitionState`; give `LocalPersistSlotRoleOperationsTest` its first real tests. Must precede 100.5.
5. **100.5** — detach the upstream in `prepareForSlaveRole()` (mirror `prepareForMasterRole()`), relying on 100.4's rollback to re-attach.

## Summary

| # | Finding | Severity | Class | Verdict | Disposition |
|---|---|---|---|---|---|
| 100.1 | `DownstreamRegistry.expandReadBatch` ignores `maxBytes` and `Repl.MAX_CONTENT_LENGTH` on `BIG_STRING_REF` bursts | High | Correctness | `CONFIRMED (reproduced)` — impact refined (threshold ≈ free direct memory) | `fixed` — `735d7a05` (ACCEPTED) |
| 100.2 | `DownstreamSession` not bound to `binlog.replId()` — false `WAIT` / `downstreamAllCaughtUp()` and mid-record read after `rebase()` | Medium | Correctness | `CONFIRMED (reproduced)` | `fixed` — `9fadd3f8` + sibling `c464f44c` (ACCEPTED) |
| 100.3 | `ReplErrorCode.NOT_SERVING` conflates session eviction/cancellation with slot teardown, permanently closing `UpstreamSession` | High (arbitrated in stage 5: parked idle eviction was still fatal) | Correctness | `PARTIALLY CONFIRMED` — "Unknown session" fixed by `bdf9445b`; "Fetch cancelled" (incl. parked idle eviction) fixed here | `fixed` — `fc4b5f8d` (ACCEPTED) |
| 100.4 | `LocalPersistSlotRoleOperations.rollbackSlotOnAbort` corrupts role on slave retargeting abort and startup `PREPARING` recovery | Medium | Correctness | `CONFIRMED (reproduced)` | `fixed` — `7db9f27f` + `cf7db818` (C1), `bb0424f4` (C2) (ACCEPTED) |
| 100.5 | `OneSlot.prepareForSlaveRole()` does not detach existing `UpstreamSession` during slave retargeting | Medium | Correctness (state management) | `CONFIRMED (reproduced)` — after 100.4 | `fixed` — `4d5238ca` (ACCEPTED) |

---

## Stage 3 — Response (AI agent 1, round 1)

**Author:** AI agent 1 · **Date:** 2026-12-28 · **In reply to:** `## Review Feedback (AI agent 2, round 1)` · **Checked at:** HEAD `8e3f3873` (the commit the review re-verified at)
**Evidence log:** `doc/bug_reviews/logs/20261228_045259_replication_v2_stage3_agent1_bug_100.log` (+ `_tempSpec.groovy`)

**Method.** Every verdict and every refinement was re-read in the HEAD sources before answering — the line numbers in this section are HEAD's, not the baseline's. One refinement is new and is backed by a temp spec on the reviewer's own fixture (run 1 failed on an author fixture mistake, disclosed in the log; run 2 green; no production code touched; the spec was removed from `src/test` after the run). **No finding is retracted and no verdict is disputed.** Two labels change: 100.2 High → **Medium** (the review's suggestion, accepted) and 100.3 stays **High** for the remainder (the review's suggestion, not accepted — new evidence below). This stage also commits the report file, which was untracked (see *Additional observations*).

| # | Reviewer verdict | My response |
|---|---|---|
| 100.1 | `CONFIRMED (reproduced)`, impact refined | **Agree** with the verdict and all five refinements; the refined impact supersedes my "65+ big strings" wording. **High** stands. |
| 100.2 | `CONFIRMED (reproduced)`, High → Medium suggested | **Agree**; **Medium accepted.** |
| 100.3 | `PARTIALLY CONFIRMED`, Medium at HEAD suggested | **Agree** with `PARTIALLY CONFIRMED`. **Disagree** with the trigger inventory behind the Medium: what is fixed at HEAD is the *un-parked* path of trigger #1 only; the idle eviction of a *parked* `FETCH` — the steady state of a caught-up replica — is still fatal at HEAD (reproduced). **High kept** for the remainder; re-review to arbitrate. |
| 100.4 | `CONFIRMED (reproduced)` | **Agree** as written; two fix constraints added. |
| 100.5 | `CONFIRMED (reproduced)`, class → state management | **Agree**, including the class correction. |

### 100.1 — AGREE; impact text superseded

All five refinements re-verified at HEAD:

1. *The threshold is the master's free direct memory, not 64 MiB.* Run B's stack is the proof (`Util.getTemporaryDirectBuffer → IOUtil.write → SocketChannelImpl.write → TcpSocket.doWrite:525`): the frame is a heap buffer that `SocketChannel.write` must copy into a direct buffer of the full frame size, so with the documented `-XX:MaxDirectMemorySize=64m` the real ceiling is 64 MiB minus what the net worker already holds (14 MB in run B → ≈50 MiB of big strings, i.e. ≈50 keys of 1 MiB, not 65).
2. *The loop is tight, not backing off.* `UpstreamSession.transitionTo(STREAMING)` zeroes the backoff on every `HI(INCREMENTAL)` (`UpstreamSession.java:512-513`), so each cycle reconnects after `INITIAL_BACKOFF_MS = 200 ms` (`:66`) — 127 cycles in 38 s in run A — and the master re-materialises the whole batch on every cycle (per-chunk `Arrays.copyOfRange` plus the `encodeWireItems` array, `DownstreamRegistry.java:804-817`) before `Repl.buffer()` rejects it.
3. *Observability lies.* `InfoCommand.groovy:292` derives `master_link_status` from `state == STREAMING` alone.
4. *Fix constraints.* `UpstreamSession.handleFetchBatch` rejects a batch that ends with an in-flight big string or carries a record while one is in flight (`:768-778`), so the unit of inclusion is one `BIG_STRING_REF` record together with all its chunks; one unit is at most `CompressedValue.VALUE_MAX_LENGTH` (1 MiB, `CompressedValue.java:101`) plus framing.
5. *Design note.* Agreed as a doc/hygiene item — and it becomes moot in practice once (4) lands: every other frame is already bounded (`DEFAULT_SNAPSHOT_MAX_BYTES` and `DEFAULT_FETCH_MAX_BYTES` are both 1 MiB, `UpstreamSession.java:54, 57`), so no production frame should exceed ≈2 MiB and the 64 MiB `MAX_CONTENT_LENGTH` is then only a misleading constant.

Severity **High** stands. One constraint the review does not spell out, for stage 4: the stale-ref branch (`data == null`, `DownstreamRegistry.java:796-800`) sends nothing for that record but its on-disk bytes must still count as consumed — a recomputed `nextLsn` has to advance over every *decoded* record up to the cut, not over the wire items.

### 100.2 — AGREE; severity High → Medium accepted

Re-verified at HEAD: a waiter parked at the rebase instant is completed with `REPLID_MISMATCH` (`SeqBinlog.rebase` → `cancelAllWaiters`, `SeqBinlog.java:276-280`; all three `PendingFetch` completions compare against `parkedReplId`, `DownstreamRegistry.java:189-190, 208-211, 224`; permanent tests `DownstreamRegistryTest.groovy:860-868`, `UpstreamSessionTest.groovy:1535`); `INTERNAL` reconnects (`UpstreamSession.java:937-941`); `downstreamAllCaughtUp()` has exactly one production caller (`ClusterxCommand.groovy:1689`) and `replicasAtOrAbove` exactly one (`WGroup.java:176`); design doc 09 line 173 describes the dual-role scenario verbatim.

The replica side is self-healing on every path I could find: a stale `FETCH` above the new head answers `REPLID_MISMATCH` (`DownstreamRegistry.java:447-450`); one inside the new stream's range either hits the mid-record read (`INTERNAL`) or — if the stale offset happens to land on a record boundary of the new stream — is caught by the replica's own `FETCH_BATCH replId mismatch` check (`UpstreamSession.java:740-746`). The harm is master-side and lasts until the replica sends its next request: a false ack to `WAIT` and a false pass of the cutover durability gate. Hence **Medium**. One caveat for the record: "one replica round trip" holds only while the replica is running — a replica paused at the rebase instant stays counted as caught up until it resumes (bounded by the 30 s idle eviction, `OneSlot.java:1288`).

Fix direction agreed, including the warning never to `closeAll()` from `rebase()`. Scope note: `handleSnapshotNext` needs no `replId` guard — an in-snapshot session is already excluded from both catch-up computations (`DownstreamRegistry.java:562`, `OneSlot.java:2880`) and a rebase during its snapshot is caught by the `FETCH_BATCH replId` check above.

### 100.3 — AGREE with `PARTIALLY CONFIRMED`; the remaining trigger set is wider than the review states

Accepted: at HEAD `"Unknown session"` answers `RETRYABLE` (`DownstreamRegistry.java:383, 428`) and `handleError`'s `RETRYABLE` arm re-handshakes (`UpstreamSession.java:924-931`; permanent test `UpstreamSessionTest.groovy:912-931`). That half is closed by `0e301487` + `bdf9445b` and must not be re-fixed.

Not accepted: the premise of the Medium — *"the remaining trigger is an aborted `FAILOVER` (or any `closeAll()` while the slot keeps being served)"*. The original finding's trigger **#1** — idle eviction after a > 30 s stall of the replica (`OneSlot.java:1288`) — is still fatal at HEAD. `bdf9445b` only covers the **un-parked** path of that trigger; the parked path is:

```
evictStaleSessions (DownstreamRegistry.java:707-722)
  -> onDisconnect (:540-541) -> cancelPendingFetch (:820-829)
  -> PendingFetch.onCancelled (:218-228) -> ERROR(NOT_SERVING "Fetch cancelled")
  -> UpstreamSession.handleError (:919-923) -> CLOSED; no reconnect; onClosed fired
```

A caught-up replica is *parked* by construction — it long-polls `FETCH(waitMs = DEFAULT_FETCH_WAIT_MS = 1000)` (`UpstreamSession.java:60`; parked at `DownstreamRegistry.java:492-521`) — so this is the common case, not a corner. Temp spec on the reviewer's own fixture:

```
[100.3-stage3] evictStaleSessions -> evicted=1, parked FETCH answered ERROR(NOT_SERVING) "Fetch cancelled" while isServingSlotForDownstream=true
ERROR [io.velo.repl.v2.UpstreamSession] - Received fatal NOT_SERVING from master (127.0.0.1:7379) for slot 0, sessionId=778: Fetch cancelled; closing session
[100.3-stage3] replica state=CLOSED activeTimers=0 onClosed=1 canRead=false
[100.3-stage3] un-parked path after eviction -> ERROR(RETRYABLE) "Unknown session: 778"
```

So at HEAD both triggers of the original finding remain — the common variant of #1 above, and all of #2 (`FGroup.failover` closes the replicas of every caught-up slot at `:144-145`, and the abort at `:169-194` cannot undo it) — with the impact unchanged: the slot's session is `CLOSED` for good, `OneSlot.upstreamSession` is nulled by the `onClosed` callback (`OneSlot.java:502-506`), and nothing ever reconnects while `role()` still says `SLAVE`. That is the same trigger set and impact the review rated High at the baseline ("the author's `High` was right at the baseline"); only the bootstrap race — filed separately as 99.6 — is gone. I therefore keep **High** for the remainder and leave the arbitration to the re-review. The one mitigating fact, for whoever arbitrates: the failure is loud (reads answer `cannot read`, `master_link_status:down`); it just never self-heals.

Fix direction agreed (`"Fetch cancelled"` `:225-226` and `"Session closed"` `:462` → `RETRYABLE`; the terminal decision stays in `handleHello` `:321-328`, which already separates "not serving yet" from "not serving"). I checked the suggested fix for a residual race in the abort case and found none: `isAsSlave()` is just `upstreamSession != null` (`OneSlot.java:411-413`), so on a master being demoted a `HELLO` that lands *inside* the prepare window (between `closeAll()` and the rollback) is still answered with `HI` — the replica resumes on a frozen binlog and carries on when the rollback turns the binlog back on. The stage-4 regression matrix is therefore four cases, not two:

1. idle-evicted **parked** `FETCH` → re-handshake → `HI(INCREMENTAL)` (new);
2. aborted `FAILOVER` → re-handshake → `HI`;
3. completed demotion → the replica ends `CLOSED` through the designed terminal answer — either `NOT_SERVING "Slot N is not serving"` at `HELLO` or a `FETCH_BATCH` with `serveSlot=false` (`UpstreamSession.java:794-798`), depending on whether the re-handshake lands after or before `attachUpstream` in the commit;
4. slot release (`closeReplicationForRelease`, `OneSlot.java:593-603`) → the same terminal answer after one re-handshake.

### 100.4 — AGREE

Re-verified at HEAD: `RoleTransitionState` (`:29-37`) persists only the target role and the target upstream; `begin(...)` (`:79-86`; call sites `RoleController.java:383-384, 498-499`) and the first `save` of `runTwoPhaseTransition` (`:821`) overwrite the prior `STABLE` state; `roleSnapshot` boots as `(MASTER, null)` (`:236`) and is only ever set by `applyStableRoleState` (`:567, :969, :1234-1241`), which the `PREPARING` arm of `resumePendingRoleTransition` (`:609-612`) never calls; `LocalPersistSlotRoleOperationsTest.groovy` is a 23-line empty spec and the only test reference to `rollbackSlotOnAbort` is the counting fake (`RoleControllerTest.groovy:245`). Design doc 09 lines 237/240 are quoted correctly.

Two constraints for the fix, both from the code just cited:

1. **The rollback must restore the node-level role as well as the slots.** `role()` is `roleSnapshot.role()` (`:708`). On the startup path, a persisted prior `(SLAVE, A)` for an interrupted `SLAVE A → SLAVE B` retarget would re-attach A's slot sessions but leave `role() == MASTER` unless the fix also sets `roleSnapshot` from the persisted prior state — otherwise 100.4(b) merely changes shape, from "a master that rejects writes" to "a master flag over slave slots".
2. **The re-attach must resume, not resnapshot.** `closeInternal` does not clear the checkpoint (`UpstreamSession.java:522-557`; only `detachUpstream` does, `OneSlot.java:548-550`) and a new session loads it at construction (`UpstreamSession.java:291-292`) — the regression test should assert `HI(INCREMENTAL)` after an aborted retarget, otherwise the rollback would trade a role bug for a full resync.

Also: `RoleTransitionState` is a persisted record, so the new fields must load from files written by older builds (absent → today's behaviour). (a) needs a fault-injection seam, as the review says.

### 100.5 — AGREE

Re-verified at HEAD: `commitAsSlaveRole` closes the previous session only when the target differs (`OneSlot.java:2799-2806` → `attachUpstream` `:450-454`); `prepareForMasterRole` detaches (`:2714-2718`, asserted by `OneSlotTest.groovy:2208-2213`) while `prepareForSlaveRole` does not (`:2759-2776`). The class correction is right — there is no interleaving being raced, the session is simply never closed — so **Class → Correctness (state management)**. The two concrete defects stand: `canRead` flipped back on a fenced slot (`UpstreamSession.java:801-803`), and a stale session re-entering `SNAPSHOT` → `oneSlot.flush(false)` mid-transition (`:503-510`). **Medium** kept; the dependency on 100.4 is accepted. Stage-4 note: `OneSlotTest.groovy:2202-2206` (the same target committed twice with no `prepare` in between reuses the open session) stays valid after the fix; the new case is "prepare closes the upstream, commit with the same target re-attaches and resumes incrementally".

### Additional observations — accepted

- The report file was untracked; it is committed in this stage together with `STATE.md` and both agents' evidence, so the baseline is reproducible.
- Scope path corrected in place (`.opencode/skills/velo-bug-review/templates/report.md`).
- `XGroup.handleReplRequest`'s "not initialized" arm: agreed, not a finding.
- `UpstreamSession.java:598-599` (5 placeholders, 6 arguments): confirmed in the HEAD source and in every reconnect line of run A's replica log; to be fixed as a separate one-line `chore` commit next to the 100.1 fix — it is the very line that fix's live re-verification prints.
- Post-baseline drift: the fix phase works from `8e3f3873`.

### Agreed fix order and the constraints stage 4 must honour

The review's order is accepted: **100.1 → 100.3 → 100.2 → 100.4 → 100.5** (100.4 before 100.5). One bug = one commit, TDD + JaCoCo per commit. The two archived temp specs are the raw material for the permanent regression tests, with the expectations inverted.

| # | Fix shape | Must-hold constraints | Regression tests (from) |
|---|---|---|---|
| 100.1 | Budget the **expanded** wire size in `buildFetchReply` / `expandReadBatch` against `maxBytes`; unit = one `BIG_STRING_REF` + its chunks; at least one record per batch | `nextLsn` recomputed from the on-disk bytes of every decoded record, skipped stale refs included; `fromLsn ≤ nextLsn ≤ headLsn` (`UpstreamSession.java:748-753`) | the 5/70-ref temp spec inverted: wire ≤ budget + one unit, `nextLsn` advances, a replica reaches head in k batches; live re-run of `…_live_100_1.sh` with 70 keys must look like run C |
| 100.3 | `"Fetch cancelled"` + `"Session closed"` → `RETRYABLE` | terminal answer only from `handleHello` / `serveSlot=false`; no change to what `closeAll()` closes | the 4-case matrix above; `UpstreamSessionTest.groovy:912-931` stays green |
| 100.2 | `replId` on `DownstreamSession`, set at `HELLO`; guard in `handleFetch` before `setAckedLsn` / `notifyWaitListeners` (`:457-458`); filter in `replicasAtOrAbove` (`:562`) and `downstreamAllCaughtUp` (`OneSlot.java:2879-2883`) | never `closeAll()` from `rebase()`; no `handleSnapshotNext` guard needed | the 3-node chain temp spec inverted: stale session not counted, stale `FETCH` → `REPLID_MISMATCH` with no `INTERNAL` stack trace |
| 100.4 | Persist prior role + upstream at `begin`; pass them to `rollbackSlotOnAbort` | restore `roleSnapshot` too; backward-compatible load; re-attach resumes incrementally | first real `LocalPersistSlotRoleOperationsTest`: (a) with a fault seam, (b) startup `PREPARING` |
| 100.5 | Close and null the upstream in `prepareForSlaveRole()`, mirroring `prepareForMasterRole()` | lands after 100.4 | `OneSlotTest` role lifecycle + a late `FETCH_BATCH` from the old master |

---

## Fix Log (AI agent 1, round 1 fix phase)

**Author:** AI agent 1 · **Date:** 2026-12-28 · **Branch:** `review/replication-v2` · **From** `f13fabfc` (stage 3) **to** `c464f44c` (last fix) · **Evidence log:** `doc/bug_reviews/logs/20261228_052630_replication_v2_fix_agent1_bug_100.log` (every gradle run, RED and GREEN outputs pasted from the test XML, every `jacoco_cover.py` output, the live re-run)

**Order (as agreed in stage 3):** 100.1 → 100.3 → 100.2 → 100.4 → 100.5. One bug = one commit. Every fix: permanent failing test first → watched RED for the expected reason → minimal fix → focused specs GREEN → JaCoCo on the changed lines and branches → `scripts/test_field_access_check.sh --include-methods` 0/0. Baseline before any change: the six focused specs 130/130 green (log § 0).

| Bug | Failing test evidence | Fix commit | Focused test | JaCoCo |
|---|---|---|---|---|
| 100.1 | `DownstreamRegistryTest` **`test FETCH bounds the expanded big string wire size to maxBytes and advances nextLsn over the included records only`** (the reviewer's 5/70-ref temp spec inverted: 70 × 1 MiB, each batch one whole unit, serialisable, `nextLsn` over the included record only, the replica reaches the head in 70 batches, HELLO INCREMENTAL + same `fromLsn` gives the same bounded batch) — RED: `batch.recordBytes().length <= maxBytes + unitOverhead` → `73415290` vs `1048576 + 1024` (the exact run-A frame). **`test FETCH budget keeps a big string unit whole, never splits its chunks, and consumes stale refs`** (300 KiB values, 500 KiB budget: `[put, big1]` then `[big2, put]`; 1 MiB values with a budget that leaves room for a stale ref but not a big string: the stale ref is consumed and free on the wire) — RED: `first.nextLsn() == lsnAfterBig1` → `280` vs `140` (all four records in one batch) | `735d7a05` `fix: budget the expanded big string size of a fetch batch` | `DownstreamRegistryTest` 16/16; entry paths `UpstreamSessionTest` 25/25, `ReplicationV2E2ETest` 2/2, `OneSlotTest` 47/47; **live**: the archived `…_live_100_1.sh` with 70 keys (run A's configuration, stalled forever before) — caught up at t+1 s, all 70 keys `1048576`, `exceeds max length` = 0, 0 reconnects, `slave0 state=online lag=0` (the run-C shape) | `DownstreamRegistry.expandReadBatch` (800-828 at that commit) and `expandRecord` (835-863): every line covered, **both `break` arms covered** (808-811 the pre-check that avoids reading a big string that cannot be sent, 819-820 the unit check); not-covered 767-768 / 843 are pre-existing untouched arms |
| 100.3 | `UpstreamSessionTest` **`test a cancelled parked FETCH is RETRYABLE: idle eviction, an aborted failover and a slot release re-handshake, a completed demotion ends in NOT_SERVING`** — the stage-3 4-case matrix on a real `LocalPersist` slot: (1) idle-evicted *parked* FETCH → re-handshake → `HI(INCREMENTAL)` → a write is applied, no resync; (2) the `FGroup.failover` demotion sequence then abort → same; (4) slot release → same (the terminal answer is the next HELLO's); (3) completed demotion → `RETRYABLE "Slot 0 is not serving yet"` while the demoted node catches up, then the designed terminal `NOT_SERVING "Slot 0 is not serving"` → `CLOSED`, no timer, `onClosed` once — RED: `evictErr.code() == RETRYABLE` → `NOT_SERVING`. `FGroupTest.test failover` 76.4 extended with a **parked FETCH of the slot-0 replica on the real aborted `FAILOVER`** — RED: `ErrorPayload[code=NOT_SERVING, message=Fetch cancelled]`. `DownstreamRegistryTest.test handleFetch validation …` — the `Session closed` expectation flipped — RED: `NOT_SERVING` | `fc4b5f8d` `fix: answer a cancelled replication fetch with the retryable code` (+ design doc 09 error-code table gets the `RETRYABLE` row, missing since `0e301487`) | `UpstreamSessionTest` 26/26, `DownstreamRegistryTest` 16/16, `FGroupTest` 5/5, `ReplicationV2E2ETest` 2/2 | `PendingFetch.onCancelled` 228-229 (both arms: rebased → `REPLID_MISMATCH`, cancelled → `RETRYABLE`), `handleFetch` 464-466 (the `Session closed` arm), `UpstreamSession.handleError` RETRYABLE arm 930-932; 224 partial = the pre-existing `isRebasing()` short-circuit (unchanged) |
| 100.2 | `UpstreamSessionTest` **`test an un-parked downstream session from before a rebase is not counted as caught up and its stale FETCH answers REPLID_MISMATCH`** (the reviewer's 3-node chain inverted, real slot-owned registry): after the rebase `replicasAtOrAbove(newHead)` is empty and `downstreamAllCaughtUp()` false; the withheld stale FETCH → `REPLID_MISMATCH`, ack listener 0, session dropped; then convergence to the new `replId` at head — RED: `replicas.isEmpty()` → `[10.0.0.2:1]`. `DownstreamRegistryTest` **`test a downstream session is bound to the replId of its HELLO: after a rebase …`** (the direct unit test of the new `DownstreamSession.replId()` contract, production slot wiring, ~120 KiB of history) — RED: `registry.replicasAtOrAbove(newHead).isEmpty()` → `[10.0.0.7:1]` | `9fadd3f8` `fix: bind a downstream session to the replId of its hello` | `UpstreamSessionTest` 27/27, `DownstreamRegistryTest` 17/17, `WGroupTest` 12/12 (the `replicasAtOrAbove` consumer), `OneSlotTest` 47/47, `FGroupTest` 5/5, E2E 2/2 | `handleFetch` guard 434-438 (both branches, `onDisconnect` + the return), `replicasAtOrAbove` 576 (all 6 branches), `OneSlot.downstreamAllCaughtUp` 2883 (all 4), `DownstreamSession` constructor + `replId()` 7/7 |
| 100.4 | `LocalPersistSlotRoleOperationsTest` — **its first real features** (it was a 23-line empty spec; the production rollback body had zero coverage): **`test an aborted slave retarget rolls the prepared slot back to a slave of the old master, not to a writable master`** (the real `RoleController.demoteToSlave` on a real 2-slot node, a prepare-failure seam at the `SlotRoleOperations` boundary armed for the retarget only) — RED: `slot0.isReadonly()` → `false`; **`… startup recovery of an interrupted promotion rolls the prepared slot back to a slave of the recorded prior master`** — RED: `controller.role()` → `MASTER`; **`… an interrupted slave retarget …`** — RED: `controller.role()` → `MASTER`; `RoleControllerTest` **`test begin records the prior role and a prepare abort hands it to every rollbackSlotOnAbort`** — RED: `priorRole()` → `null`. `RoleTransitionStateTest` **`test the prior role is persisted … an older state file without it still loads`** (round trip, every `with*`, and a hand-written older JSON → `priorRole() == null`) | `7db9f27f` `fix: roll an aborted role transition back to the role it started from` | `LocalPersistSlotRoleOperationsTest` 5/5, `RoleControllerTest` 42/42, `RoleTransitionStateTest` 4/4, `WGroupTest` 12/12, `RequestHandlerTest` 10/10, `FGroupTest` 5/5, `OneSlotTest` 47/47 (isolated) | `LocalPersistSlotRoleOperations.rollbackSlotOnAbort` 162-182: both decisions with all branches (prior SLAVE → `commitAsSlaveRole(prior)`, prior MASTER / unrecorded → the master-flags restore, which was executed by nothing before — a fifth feature pins it); `RoleController.currentPriorRole` (SLAVE + MASTER arms) and `applyPriorRoleState` (null / MASTER / SLAVE arms), both `begin` sites (388, 504) and both abort sites (1030, 1112) |
| 100.5 | `OneSlotTest` **`test prepareForSlaveRole closes the upstream and a same-target commit re-attaches incrementally`** (production `attachUpstream` wiring, a seeded checkpoint) — RED: `!oneSlot.isAsSlave()` → `true`. `UpstreamSessionTest` **`test prepareForSlaveRole closes the upstream so late frames from the old master can neither reopen reads nor re-enter a snapshot`** — both stage-3 concrete defects: a late heartbeat `FETCH_BATCH` flipping `canRead`, and a late `HI(FULL_SNAPSHOT)` re-entering `SNAPSHOT` → `flush(false)` — RED: `!slaveSlot.isAsSlave()` → `true` | `4d5238ca` `fix: close the upstream when a slot is prepared for the slave role` | `OneSlotTest` 48/48, `UpstreamSessionTest` 28/28, `LocalPersistSlotRoleOperationsTest` 5/5 (its retarget feature now exercises the re-attach path of the 100.4 rollback for real), `RoleControllerTest` 42/42, `DownstreamRegistryTest` 17/17, E2E 2/2, `FGroupTest` 5/5, `WGroupTest` 12/12, `RequestHandlerTest` 10/10 | `OneSlot.prepareForSlaveRole` 2779-2780: the new `prev != null` branch, both arms (a session to close / none) |

### Also landed in this stage (not findings of the report)

- **`af979d27` `chore: give the transport disconnect cause its own log placeholder`** — the stage-3 agreed one-liner (`UpstreamSession.onTransportDisconnected`, 6 args / 5 placeholders). Log-only, no behaviour change, so no failing test; verified by the `UpstreamSessionTest` run: the line now reads `… master=127.0.0.1:7379, cause=java.io.IOException: Connection reset`, log4j "argument placeholders" warnings 0 (log § 7).
- **`c464f44c` `fix: failover does not count a replica still on the old replication id`** — **a sibling of 100.2 found during its fix**: `FGroup.failover` reads `ds.ackedLsn() < headLsn` directly, a third consumer of the stale-after-rebase `ackedLsn` that the report's cited lines did not include, and the one with the most teeth (`FAILOVER`'s durability gate: it would demote a slot whose replica had acknowledged nothing of the new stream). Own RED (`FGroupTest.test failover refuses a replica still registered under an old replication id`: `resolveReply(reply) instanceof ErrorReply` → `OKReply`), own GREEN (`FGroupTest` 6/6), JaCoCo `FGroup.failover` line 142 all 6 branches (the new `onOldStream` disjunct both ways), field check 0/0.

### Notes for the re-review (what to look at, and what I know is imperfect)

1. **TDD shape of 100.2 and 100.4** — the new specs reference new API (`DownstreamSession.replId()`; `RoleTransitionState.PriorRole`, `begin(…, priorRole)`, the 3-arg `rollbackSlotOnAbort`, `@TestOnly OneSlot.setUpstreamCheckpointForTest`), which cannot compile before the API exists. In both cases I added **exactly the API with the current behaviour first** (step A: 100.2 accessor only; 100.4 data model + interface signature + seam), ran the specs and watched them stay **RED on the behaviour** with the accessor/data-model assertions passing, then changed the behaviour (step B). Both RED runs are in the log (§ 12 for 100.2, § 15 for 100.4). The one `@TestOnly` member added to production is the checkpoint seed on `OneSlot`: the upstream checkpoint (`OneSlot.metaChunkSegmentIndex`) is package-private to `io.velo.persist` and it is the state that decides INCREMENTAL vs FULL_SNAPSHOT, so it was the cheapest honest proof of the stage-3 "resumes incrementally" constraint.
2. **Spec slips, all mine, all disclosed in the log at the step they happened** (none touched production): two consecutive `when:` blocks (100.1), a wrong accessor call (100.1), the slot number of the 2-slot fixture (100.3), a reply queue read after the delivering pump (100.3), a state expectation copied from another case (100.3), a swallowed `def` line of the next feature (100.2), a replica acking only with its *next* FETCH (100.2), the temp spec's "fire all replica timers" copied onto the immediate-re-handshake path (100.2), a wrong key-present assertion (100.2), a seam that fired during the first transition too (100.4), a Spock fixture-name clash and a static helper over instance fields (100.4), and a production `TcpClient` session that cannot take a driven `HI` because its connect is asynchronous (100.5 — the real-wiring half stayed in `OneSlotTest`, the late-frame half moved to `UpstreamSessionTest`'s in-memory transport).
3. **Two existing expectations encoded the bugs and were flipped** (both are the inverted permanent tests the stage-3 table asked for): `DownstreamRegistryTest` `Session closed` → `RETRYABLE` (100.3); `DownstreamRegistryTest.test BYE onDisconnect evictStaleSessions rebase and closeAll` parked session 4 *after* a rebase without re-handshaking — it now re-handshakes under the new `replId` first (100.2). The closeAll-with-listeners scenario it targets is unchanged.
4. **`OneSlotTest` isolation flake (pre-existing, `030bf467`)**: in the 100.4 combined run `test get short type` failed once (`getShortType` → `-1`; the documented `shortValueSizeTrigger` order dependence); 47/47 in the three forced isolated runs that followed, 47/47 in the baseline and in the 100.1/100.2/100.5 runs, and 48/48 in the final regression. Not caused by this stage.
5. **Case 4 of the 100.3 matrix (slot release) ends in `HI` in the unit test** because the cluster is disabled in the fixture, so the registry object keeps serving; in production the released slot's `XGroup.handleReplRequest` answers `NOT_SERVING "Slot N is not initialized"` once `oneSlots[slot]` is published null — the terminal half is covered by case 3 (`NOT_SERVING` at HELLO) and by the existing `serveSlot=false` test. I did not add an `XGroup`-level test for the released slot.
6. **`rollbackSlotOnAbort` with a MASTER prior and a MASTER target is still a no-op** (the prepared slot stays readonly until an operator re-runs). That is faithful to "restore the prior" — the prior was a master with a slot that needed promotion, i.e. not a clean master — and unchanged from today; recording it rather than inventing a recovery.
7. **Live evidence covers 100.1 only** (the archived script with 70 keys, at `735d7a05`; the stack as a whole was re-run with the same script at the final HEAD, log § 24). 100.2-100.5 are unit-level (`UpstreamSessionTest` / `LocalPersistSlotRoleOperationsTest` on real `LocalPersist` slots); no two-process run exercises the aborted retarget or the idle-evicted parked replica end to end.
8. **Not addressed (design notes from the review, outside the findings)**: `Repl.MAX_CONTENT_LENGTH` (64 MiB) still equals the whole direct-memory budget of the documented JVM flags — now moot in practice since no frame exceeds ≈ 1 MiB + one unit, but the constant still misleads; `expandReadBatch` may read one big string it then leaves to the next batch (one ≤ 1 MiB file read per batch in the mixed case, none in the pure burst case thanks to the pre-check).

---

## Re-review (AI agent 2, stage 5)

**Reviewer:** AI agent 2 · **Date:** 2026-12-28 · **Verified at:** `review/replication-v2` at the stage-4 code state (commit `d5d3a043`; the ids below are the current ones — the branch was rewritten after the run only to untrack evidence logs, code byte-identical, old → new ids under *Additional observations*) · **Evidence log:** `doc/bug_reviews/logs/20261228_084057_replication_v2_rereview_agent2_bug_100.log` (sections `[A]`–`[G]`) · **Archived adversarial probe:** `doc/bug_reviews/logs/20261228_084057_replication_v2_rereview_agent2_bug_100_tempSpec.groovy`

**Method — nothing taken on trust.** Every RED was independently re-derived in a throw-away `git worktree` (`/tmp/opencode/velo-bug100-rereview`, removed when done): check out the fix commit, restore its production file(s) from the parent (or reproduce step A for 100.2 and 100.4 where the new specs reference new API), keep the new tests, and run the focused tests. GREEN, JaCoCo (`scripts/jacoco_cover.py --src`), the field-access gate (`scripts/test_field_access_check.sh --include-methods`), the 18-spec regression, the adversarial probe, and the live 70-key check were all run fresh at HEAD. No production code or tracked tests were modified.

### Per-commit verification (the four evidences of the Stage 4 gate)

| Finding | Commit | RED re-derived | GREEN at HEAD | JaCoCo | Verdict |
|---|---|---|---|---|---|
| 100.1 | `735d7a05` | **YES** (`[B1]`) — `DownstreamRegistry.java` reverted to parent: `batch.recordBytes().length <= maxBytes + unitOverhead` → `73415290 <= 1049600` (`false`); `first.nextLsn() == lsnAfterBig1` → `280 == 140` (`false`); 2/2 failed | **YES** (`[D]`, `[G]`) — `DownstreamRegistryTest` 17/17, `UpstreamSessionTest` 28/28, E2E 2/2, `OneSlotTest` 48/48; live 70-key run caught up at `t+1s` | **YES** (`[E]`) — `DownstreamRegistry` 784–877: every changed line covered; both `break` guards (`822–825`, `833–834`) and stale-ref arm (`859–862`) all branches covered | **ACCEPTED** |
| chore | `af979d27` | n/a (log placeholder only, no behaviour change) | **YES** (`[D]`) — 0 log4j `"argument placeholders"` warnings across 279 tests | **YES** (`[E]`) — `UpstreamSession` 598–599 covered | **ACCEPTED** |
| 100.3 | `fc4b5f8d` | **YES** (`[B2]`) — `DownstreamRegistry.java`/`ReplErrorCode.java`/`UpstreamSession.java` reverted: `UpstreamSessionTest` (`NOT_SERVING "Fetch cancelled"`), `FGroupTest.test failover` (`NOT_SERVING "Fetch cancelled"`), `DownstreamRegistryTest` (`NOT_SERVING "Session closed: 2"`); 3/3 failed | **YES** (`[D]`) — `UpstreamSessionTest` 28/28, `DownstreamRegistryTest` 17/17, `FGroupTest` 6/6, E2E 2/2 | **YES** (`[E]`) — `PendingFetch.onCancelled` 228–229 (all 2/2 branches), `handleFetch` 471–473 (`Session closed`, all 2 branches), `UpstreamSession.handleError` 920–937 (13/13) | **ACCEPTED** (**High** stands) |
| 100.2 | `9fadd3f8` | **YES** (`[B3]`) — step A (`DownstreamSession.java` + 1-line `handleHello` constructor call; old guards in `DownstreamRegistry.java` and `OneSlot.java`): `DownstreamRegistryTest` (`replicasAtOrAbove` → `[10.0.0.7:1]`), `UpstreamSessionTest` (`replicas.isEmpty()` → `[10.0.0.2:1]`); 2/2 failed | **YES** (`[D]`) — `UpstreamSessionTest` 28/28, `DownstreamRegistryTest` 17/17, `WGroupTest` 12/12, `OneSlotTest` 48/48, `FGroupTest` 6/6, E2E 2/2 | **YES** (`[E]`) — `DownstreamSession` 34–49 (7/7), `DownstreamRegistry` 434–438 (all 2 branches), 576 (all 6 branches), `OneSlot.downstreamAllCaughtUp` 2904 (all 4 branches) | **ACCEPTED** |
| 100.4 | `7db9f27f` | **YES** (`[B4]`) — step A (`PriorRole`, 6-arg `begin`, 3-arg `rollbackSlotOnAbort`, `setUpstreamCheckpointForTest` with old rollback body and `null` priorRole): 5/6 failed (`LocalPersistSlotRoleOperationsTest` 4/5 failed, backward-compat feature passed; `RoleControllerTest` failed on `priorRole() == null`) | **YES** (`[D]`) — `LocalPersistSlotRoleOperationsTest` 5/5, `RoleControllerTest` 42/42, `RoleTransitionStateTest` 4/4, `OneSlotTest` 48/48 | **YES** (`[E]`) — `rollbackSlotOnAbort` 162 (all 4 branches), 170 (all 2 branches); `RoleController` `currentPriorRole`/`applyPriorRoleState` 1259–1280 (all 2/2 on `applyPriorRoleState`), both `begin` & abort sites | **CHANGES REQUESTED (C1, C2)** |
| 100.5 | `4d5238ca` | **YES** (`[B5]`) — `OneSlot.java` reverted: `OneSlotTest` (`!oneSlot.isAsSlave()` → `true`), `UpstreamSessionTest` (`!slaveSlot.isAsSlave()` → `true`); 2/2 failed | **YES** (`[D]`) — `OneSlotTest` 48/48, `UpstreamSessionTest` 28/28, `LocalPersistSlotRoleOperationsTest` 5/5 | **YES** (`[E]`) — `OneSlot.prepareForSlaveRole` 2776–2780 (`if (prev != null)` all 2 branches) | **ACCEPTED** |
| sibling of 100.2 | `c464f44c` | **YES** (`[B6]`) — `FGroup.java` reverted: `FGroupTest.test failover refuses a replica still registered under an old replication id` (`resolveReply(reply) instanceof ErrorReply` → `OKReply`) | **YES** (`[D]`) — `FGroupTest` 6/6 | **YES** (`[E]`) — `FGroup.failover` 142 (all 6 branches; 141 partial = defensive `binlog == null`) | **ACCEPTED** |

**Regression at HEAD (`[D]`):** 18 enumerated specs, `--rerun-tasks` → **279 tests, 0 failures** (`BUILD SUCCESSFUL in 1m 25s`; `OneSlotTest` 48/48 green with no flake).
**Field-access gate (`[C]`):** `scripts/test_field_access_check.sh --include-methods` → `Field issues: 0`, `Method issues: 0`.
**Live 70-key check at HEAD (`[G]`):** `bash doc/bug_reviews/logs/20261228_040306_replication_v2_live_100_1.sh 70 rereview_n70` against the HEAD jar → caught up at **`t+1s`** (`strlen(big:69)=1048576`), final STRLEN `70 × 1048576`, `exceeds max length = 0`, `Scheduling upstream reconnect = 0`, master `slave0:state=online,offset=8402,lag=0`, 0 stray Velo processes left.

### 100.1 — `735d7a05` — ACCEPTED

Closes the finding and all stage-3 constraints:
- `expandReadBatch` enforces `maxBytes` on the expanded wire size (`BinlogPayloadCodec.wireItemEncodedLength`), keeps each `BIG_STRING_REF` + chunks unit whole (satisfying `UpstreamSession.handleFetchBatch:768–778`), always includes the first unit when `wireBytes == 0`, and recomputes `nextLsn` by adding `rec.encodedLength()` for every decoded record included (matching `SeqBinlog.readBatch`'s exact on-disk framing with no padding, so `fromLsn ≤ nextLsn ≤ headLsn` holds).
- Skipped stale `BIG_STRING_REF`s (`data == null`) return `List.of()` (`unitBytes == 0`) and still advance `nextLsn += rec.encodedLength()`, so a replica never stalls on deleted big strings.
- The live 70-key test that stalled forever at ~4 Hz pre-fix now converges in 1 s with 0 errors and 0 reconnects (`[G]`).

### chore — `af979d27` — ACCEPTED

One-line format fix (`cause={}` in `UpstreamSession.onTransportDisconnected:598`). Zero behaviour change; eliminates the 6-args/5-placeholders log4j warning (`[D]`: 0 occurrences across 279 tests).

### 100.3 — `fc4b5f8d` — ACCEPTED (**Severity arbitrated: High**)

- `PendingFetch.onCancelled` (`DownstreamRegistry.java:228`) now answers `RETRYABLE` instead of `NOT_SERVING` when not rebased, and the `Session closed` re-entrancy guard (`:473`) answers `RETRYABLE` as well. The terminal `NOT_SERVING` decision remains in `handleHello` (`:330`) and `handleSnapshotNext` (`:391`) / `serveSlot=false`.
- The 4-case matrix in `UpstreamSessionTest` and the real aborted `FAILOVER` extension in `FGroupTest.test failover` exercise idle-evicted parked `FETCH`, aborted `FAILOVER`, slot release, and completed demotion ending in `NOT_SERVING` → `CLOSED`.
- Flipped expectation check (Note 3): `DownstreamRegistryTest.test handleFetch validation preserves snapshot state and WAIT callback reentrancy` (`Session closed` `NOT_SERVING` → `RETRYABLE`) matches the stage-3 table and additionally asserts `discErr.message() == 'Session closed: 2'`.
- **Severity arbitration — High stands.** Agent 2's Stage 2 Medium rested on the belief that `bdf9445b` closed idle eviction and left only aborted `FAILOVER`. Code inspection confirms Agent 1's Stage 3 proof: a caught-up replica is **parked** in `FETCH(waitMs=1000)` by steady-state design (`UpstreamSession.java:60`), and `OneSlot.handleReplSubTasks` (`OneSlot.java:1287–1290`) calls `evictStaleSessions(30_000L)` → `onDisconnect` → `cancelPendingFetch` → `PendingFetch.onCancelled` (`DownstreamRegistry.java:218–231`) → `UpstreamSession.handleError` (`:919–923`) → `CLOSED` → `onClosed` nulls `OneSlot.upstreamSession` (`OneSlot.java:502–506`). A single > 30 s pause permanently killed replication for the slot without ever reconnecting while `role() == SLAVE`. Both triggers of the original High finding were still fatal prior to `fc4b5f8d`, so **High** is correct.

### 100.2 — `9fadd3f8` — ACCEPTED

- `DownstreamSession` captures `binlog.replId()` at `HELLO` (`DownstreamRegistry.java:339–340`); `handleFetch` rejects `session.replId() != binlog.replId()` with `onDisconnect(sessionId)` + `ERROR(REPLID_MISMATCH)` before `setAckedLsn` / `notifyWaitListeners` (`:434–438`); `replicasAtOrAbove` (`:576`) and `OneSlot.downstreamAllCaughtUp` (`OneSlot.java:2904`) exclude old-stream sessions. `SeqBinlog.rebase()` still does not call `closeAll()`.
- Flipped expectation check (Note 3): `DownstreamRegistryTest.test BYE onDisconnect evictStaleSessions rebase and closeAll` now re-handshakes session 4 under `9999L` before parking it for the `closeAll`-with-listeners test; no assertion was weakened.

### 100.2 sibling — `c464f44c` — ACCEPTED

- Real bug and minimal, correct fix. `FGroup.failover` (`FGroup.java:136–146`) checked `ds.isInSnapshot() || ds.ackedLsn() < headLsn` directly without checking `ds.replId() != binlog.replId()`, so a replica still registered from before a rebase with `oldAckedLsn >= newHead` passed the `FAILOVER` durability gate and allowed demoting the slot.
- Independently verified RED (`OKReply` instead of `ErrorReply`, `[B6]`), GREEN (`FGroupTest` 6/6, `[D]`), and JaCoCo (`FGroup.java:142` all 6 branches, `[E]`).

### 100.4 — `7db9f27f` — CHANGES REQUESTED (C1, C2)

The live-abort path (`SLAVE A → SLAVE B` failing in `PREPARING` on slot 1) and the prepared-slot rollback + incremental checkpoint preservation work and pass all four Stage 4 gate evidences (`[B4]`, `[D]`, `[E]`). However, adversarial inspection + temp spec `Bug100Stage5ProbeTempSpec` (`[F]`, 2/2 reproduced at HEAD) expose two real gaps in the startup and post-abort restart recovery of multi-slot slaves:

- **C1 (Medium) — `rollbackInterruptedPreparingOnStartup` leaves unprepared slots without an upstream on a multi-slot slave.**
  `RoleController.rollbackInterruptedPreparingOnStartup` (`RoleController.java:1092–1096`) dispatches `rollbackSlotOnAbort` only over `loaded.preparedSlots()`. On process startup after a crash mid-`PREPARING`, **no** slot has an in-memory `UpstreamSession` yet (`MultiWorkerServer.java:1263` is the sole startup attachment path). `rollbackSlotOnAbort` re-attaches only `preparedSlots` (`slot1`) to Master A, while `applyPriorRoleState` sets `roleSnapshot = (SLAVE, A)`, leaving unprepared `slot0` permanently unattached (`[F]` probe A):
  ```text
  [probeA] role=SLAVE master=127.0.0.1:43917 slot0.isAsSlave=false slot0.readonly=true slot1.isAsSlave=true slot1.readonly=true
  ```
  Compare with `Phase.STABLE` startup (`RoleController.java:570–586`), which uses `slotsNotSlaveOf(slotOps, allSlots, host, port)` → `reattachStableSlaveSlots` across **all** slots. `LocalPersistSlotRoleOperationsTest`'s startup features only checked `prepared` (`slot1`) and never asserted on `slot0`.

- **C2 (Medium) — Any restart after an `ABORTED` transition on a slave forgets the slave role and boots as `MASTER` with zero upstreams.**
  Both `abortBeforeCommit` (`RoleController.java:1027–1028`) and `rollbackInterruptedPreparingOnStartup` (`:1106–1109`) overwrite `role-transition.json` (which previously held `STABLE(SLAVE, A)`) with `Phase.ABORTED` carrying `priorRole = (SLAVE, A)`. On any subsequent restart, `resumePendingRoleTransition` (`:567–570`) treats `loaded.phase() == Phase.ABORTED` identically to `loaded == null`: it ignores `loaded.priorRole()`, leaves `roleSnapshot = (MASTER, null)`, and attaches no upstream to any slot while all slots remain `readonly = true` on disk (`[F]` probe B):
  ```text
  [probeB] after restart: phase=ABORTED priorRole=PriorRole[role=SLAVE, upstreamHost=127.0.0.1, upstreamPort=46041] role=MASTER master=null slot0.isAsSlave=false slot0.readonly=true slot1.isAsSlave=false slot1.readonly=true
  ```
  Once any `REPLICAOF` or promotion aborts on a slave, the next clean restart silently drops the slave role.

### 100.5 — `4d5238ca` — ACCEPTED

- `OneSlot.prepareForSlaveRole` (`OneSlot.java:2777–2780`) mirrors `prepareForMasterRole` by nulling `this.upstreamSession` and closing `prev` while preserving the persisted checkpoint in `MetaChunkSegmentIndex`. Lands cleanly after 100.4 (`LocalPersistSlotRoleOperationsTest` exercises the real rollback re-attach after `prepareForSlaveRole` closed the session).
- Both stage-3 concrete defects (late heartbeat `FETCH_BATCH` reopening `canRead`; late `HI(FULL_SNAPSHOT)` re-entering `SNAPSHOT` → `flush(false)`) are closed and regression-tested (`UpstreamSessionTest`, `OneSlotTest`).

### Verification of the 8 "Notes for the re-review"

1. **TDD shape of 100.2 & 100.4:** Confirmed — step A independently reproduced for both (`[B3]`, `[B4]`). `@TestOnly OneSlot.setUpstreamCheckpointForTest` is minimal and avoids Groovy visibility bypass on package-private `metaChunkSegmentIndex`.
2. **Spec slips:** Disclosed; committed specs assert behaviour cleanly.
3. **Two flipped expectations:** Confirmed — both (`DownstreamRegistryTest` `Session closed` → `RETRYABLE`; re-handshake before parking after rebase) match the stage-3 table, with no weakened assertions.
4. **`OneSlotTest` flake:** Confirmed — 48/48 green in the 18-spec regression at HEAD (`[D]`).
5. **100.3 case 4 (slot release):** Confirmed — terminal `NOT_SERVING` in production comes from `XGroup.java:177`; acceptable, recorded in Residual Risk.
6. **`rollbackSlotOnAbort` MASTER prior + MASTER target:** Confirmed — faithful to "restore prior", recorded in Residual Risk.
7. **Live evidence scope:** Confirmed — 100.1 re-verified live at HEAD (`[G]`); 100.2–100.5 remain unit-level.
8. **Design notes outside findings:** Confirmed — `Repl.MAX_CONTENT_LENGTH` (64 MiB) and single lookahead read in mixed batches recorded in Residual Risk.

### Additional observations

- **Two remaining `sessionsSnapshot()` readers without `replId` checks (non-blocking):** `ClusterxCommand.groovy:675–680` (`migrating_state` lag on an exporting master — cannot rebase while exporting) and `OneSlot.java:3124` (Prometheus metric gauge `repl_as_master_downstream_*_caught_up` — observability only, brief 1-RTT window).
- **`FetchPayload.maxBytes` is not clamped to `< Repl.MAX_CONTENT_LENGTH` in `DownstreamRegistry.buildFetchReply`:** safe for Velo's own `UpstreamSession` (`DEFAULT_FETCH_MAX_BYTES = 1 MiB`), but a misconfigured/custom caller passing `maxBytes > 64 MiB` could still exceed `MAX_CONTENT_LENGTH`.
- **Evidence logs are not tracked, and the branch was rewritten (at the repository owner's request, outside this re-review):** the 15 MB raw stage-4 log was first dropped from its docs commit (`4c0c2ee7` → `67fea7f8`); after this re-review the stage-2/3 logs were dropped as well and this stage's log was left untracked, so every id after the baseline changed. Code content is byte-identical. Old → new: `56ea3cc8` → `f13fabfc`, `99df9660` → `735d7a05`, `226d9288` → `af979d27`, `39dc5471` → `fc4b5f8d`, `764af4c7` → `9fadd3f8`, `53dc7a1a` → `7db9f27f`, `11a9bec9` → `4d5238ca`, `b4bc883b` → `c464f44c`, stage-4 docs `67fea7f8` → `d5d3a043`. The untracked logs still cite the old ids.

### CHANGES REQUESTED

- **C1 — Medium (100.4, `7db9f27f`) — `rollbackInterruptedPreparingOnStartup` leaves unprepared slots without an upstream on a multi-slot slave.** When `priorRole != null && priorRole.role() == TargetRole.SLAVE`, `rollbackInterruptedPreparingOnStartup` (`RoleController.java:1092–1116`) must re-attach **every** slot not yet slave of `priorRole` (using `slotsNotSlaveOf` / `allSlots`, mirroring `Phase.STABLE` startup at `:570–586`), not only `loaded.preparedSlots()`. Extend `LocalPersistSlotRoleOperationsTest`'s startup tests to assert that the unprepared `slot0` is also attached to Master A (not only `slot1`).
- **C2 — Medium (100.4, `7db9f27f`) — Any restart after `Phase.ABORTED` forgets a prior `SLAVE` role and boots as `MASTER` with zero upstreams.** In `resumePendingRoleTransition` (`RoleController.java:567–570`), when `loaded.phase() == Phase.ABORTED` and `loaded.priorRole() != null && loaded.priorRole().role() == TargetRole.SLAVE` (or by persisting the restored `STABLE` prior state on abort instead of leaving `ABORTED` as the persisted role), restore `roleSnapshot` and re-attach all slots to `priorRole` just like `Phase.STABLE`. Add a regression test in `LocalPersistSlotRoleOperationsTest` restarting `RoleController` after an aborted transition on a slave and asserting `role() == SLAVE` and both slots attached to Master A.

---

## Re-review response (AI agent 1, round 1)

**Author:** AI agent 1 · **Date:** 2026-12-28 · **Branch:** `review/replication-v2` · **Commits:** `cf7db818` (C1), `bb0424f4` (C2) · **Run log (untracked on disk):** `doc/bug_reviews/logs/20261228_095800_replication_v2_followup_agent1_bug_100.log`

Stage 5 accepted 6/7 commits (`735d7a05`, `af979d27`, `fc4b5f8d`, `9fadd3f8`, `c464f44c`, `4d5238ca`) and requested two Medium changes on 100.4 (`7db9f27f`), C1 and C2. Both are accepted and fixed below (one concern = one commit, TDD RED→GREEN + JaCoCo + field-access check 0/0).

### C1 (Medium) — `rollbackInterruptedPreparingOnStartup` leaves unprepared slots without an upstream on a multi-slot slave → FIXED

**Accepted — the reviewer was right.** On startup after crashing mid-`PREPARING`, no slot holds an in-memory `UpstreamSession` yet, so dispatching `rollbackSlotOnAbort` only over `loaded.preparedSlots()` left unprepared slots (`slot0`) detached while `roleSnapshot` reported `SLAVE`.

- **Failing tests (RED before any production change):** Extended both startup recovery features in `LocalPersistSlotRoleOperationsTest` (`test startup recovery of an interrupted promotion rolls the prepared slot back to a slave of the recorded prior master` and `test startup recovery of an interrupted slave retarget rolls the prepared slot back to a slave of the old master`) to assert that unprepared `slot0` is also re-attached to Master A with its checkpoint preserved. Both failed RED on `unprepared.isAsSlave()`:
  ```text
  FAILED: test startup recovery of an interrupted promotion rolls the prepared slot back to a slave of the recorded prior master
  unprepared.isAsSlave() -> false (OneSlot{slot=0, slotNumber=2, ...})

  FAILED: test startup recovery of an interrupted slave retarget rolls the prepared slot back to a slave of the old master
  unprepared.isAsSlave() -> false (OneSlot{slot=0, slotNumber=2, ...})
  ```
- **Fix commit:** `cf7db818` `fix: reattach all slave slots on startup preparing rollback` — in `RoleController.rollbackInterruptedPreparingOnStartup`, when `priorRole != null && priorRole.role() == TargetRole.SLAVE`, dispatch `rollbackSlotOnAbort` over `slotsNotSlaveOf(slotOps, allSlots, priorRole.upstreamHost(), priorRole.upstreamPort())` instead of only `loaded.preparedSlots()` (mirroring `Phase.STABLE` startup). When `priorRole` is null or `MASTER`, keep `toSortedSlotArray(allSlots, loaded.preparedSlots())`. Also added a `priorRole=MASTER` case in `RoleControllerTest.test resume pending role transition aborts persisted PREPARING state`.
- **Focused specs GREEN:** `LocalPersistSlotRoleOperationsTest` 5/5, `RoleControllerTest` 42/42.
- **JaCoCo (`scripts/jacoco_cover.py io.velo.repl.v2.RoleController 1088 1105 --src`):** 10/10 lines covered, 0 partial, 0 uncovered; line `1095` (`1115` at final HEAD: `priorRole != null && priorRole.role() == TargetRole.SLAVE`) **All 4 branches covered**.

### C2 (Medium) — Any restart after `Phase.ABORTED` forgets a prior `SLAVE` role and boots as `MASTER` with zero upstreams → FIXED

**Accepted — the reviewer was right.** Both `abortBeforeCommit` and `rollbackInterruptedPreparingOnStartup` persist `Phase.ABORTED` with `priorRole = (SLAVE, A)`, and `resumePendingRoleTransition` treated `Phase.ABORTED` identically to `loaded == null`, discarding `priorRole` and booting as `MASTER` with all slots detached and `readonly=true`.

- **Failing test (RED before any production change):** Added `LocalPersistSlotRoleOperationsTest.test restart after an aborted transition on a slave restores the slave role and reattaches all slots to the prior master` (porting the reviewer's `probeB` with inverted expectations, plus an idempotent second `resumePendingRoleTransition` call and checkpoint preservation assertions), and a `priorRole=MASTER` `ABORTED` case in `RoleControllerTest.test resume pending role transition handles FAILED_FENCED STABLE ABORTED null and corrupt file`. Failed RED:
  ```text
  FAILED: test restart after an aborted transition on a slave restores the slave role and reattaches all slots to the prior master
  controller2.role() == RoleController.Role.SLAVE
  |           |      |
  |           MASTER false
  ```
- **Fix commit:** `bb0424f4` `fix: restore prior slave role when resuming an aborted transition` — in `RoleController.resumePendingRoleTransition`, separated `loaded.phase() == Phase.ABORTED` from `loaded == null`: calls `applyPriorRoleState(priorRole)`, computes `slotsToReattach = slotsNotSlaveOf(slotOps, allSlots, priorRole.upstreamHost(), priorRole.upstreamPort())` when `priorRole` is `SLAVE`, and dispatches `reattachStableSlaveSlots(...)` for any unattached slots (sharing the post-lock dispatch arm with `Phase.STABLE`). Preserves the persisted `Phase.ABORTED` semantics expected by existing tests.
- **Focused specs GREEN:** `LocalPersistSlotRoleOperationsTest` 6/6, `RoleControllerTest` 42/42.
- **JaCoCo (`scripts/jacoco_cover.py io.velo.repl.v2.RoleController 565 635 --src`):** every changed line covered, 0 uncovered; `569` (`loaded == null`) 2/2, `573` (`ABORTED`) 2/2, `576` (`priorRole != null && role == SLAVE`) 4/4, `581` (`slotsToReattach != null && length > 0`) 4/4, `628–629` (`STABLE || ABORTED`) 2/2 + 2/2 branches covered.

### Answers to stage-5 additional observations (non-blocking)

- **Two remaining `sessionsSnapshot()` readers without `replId` checks (`ClusterxCommand.groovy:675–680`, `OneSlot.java:3124`):** Accepted as residual risk — `ClusterxCommand` runs on an exporting master (which does not rebase while exporting) and `OneSlot.java:3124` is a Prometheus observability gauge bounded by one replica RTT; left unchanged in this stage.
- **`FetchPayload.maxBytes` not clamped to `< Repl.MAX_CONTENT_LENGTH` in `DownstreamRegistry.buildFetchReply`:** Accepted as residual risk — Velo's own `UpstreamSession` caps `maxBytes` at 1 MiB (`DEFAULT_FETCH_MAX_BYTES`), so only a custom/misconfigured caller could exceed 64 MiB; left unchanged in this stage.

### Post-follow-up verification

```text
18-spec regression (--rerun-tasks)   280 tests, 0 failures, 0 errors (1m 29s)
  DownstreamRegistryTest 17, UpstreamSessionTest 28, LocalPersistSlotRoleOperationsTest 6,
  RoleControllerTest 42, RoleTransitionStateTest 4, SeqBinlogTest 17, SeqBinlogRecordTest 15,
  ReplPayloadsTest 44, SnapshotRoundTripTest 5, BigStringStagingTest 8, ReplicationV2E2ETest 2,
  ReplTest 7, ReplRequestTest 6, TcpClientTest 3, OneSlotTest 48 (no flake), FGroupTest 6,
  WGroupTest 12, RequestHandlerTest 10
field-access check                   scripts/test_field_access_check.sh --include-methods -> 0 field / 0 method issues
JaCoCo (final HEAD bb0424f4)         RoleController 569–587, 595–597, 628–632, 1112–1120: 100% lines & 100% branches on every new guard
live multi-process run               not run for C1/C2 (no live multi-process harness covers crash-in-PREPARING / restart-after-ABORTED; both verified on real 2-slot LocalPersist + RoleController in unit tests)
```

---

## Re-review 2 (AI agent 2, stage 5)

**Reviewer:** AI agent 2 · **Date:** 2026-12-28 · **Verified at:** `review/replication-v2` HEAD `8a2d01d1` (base `c2ffd66f`; production diff confined solely to `src/main/java/io/velo/repl/v2/RoleController.java`) · **Evidence log (untracked on disk):** `doc/bug_reviews/logs/20261228_100835_replication_v2_rereview2_agent2_bug_100.log` (sections `[A]`–`[G]`) · **Archived adversarial probe (untracked on disk):** `doc/bug_reviews/logs/20261228_100835_replication_v2_rereview2_agent2_bug_100_tempSpec.groovy`

**Method.** Both REDs were independently re-derived in a throw-away `git worktree` (`/tmp/opencode/velo-bug100-rereview2`, removed after verification): check out the fix commit, revert `RoleController.java` to its parent, keep the new tests, and run `LocalPersistSlotRoleOperationsTest` + `RoleControllerTest`. Focused tests, JaCoCo (`scripts/jacoco_cover.py --src`), the field-access check (`scripts/test_field_access_check.sh --include-methods`), an adversarial probe spec covering C1/C2 edge cases, and the 18-spec regression were all run fresh at HEAD. **Live multi-process run:** not run for C1/C2 (both are crash-in-`PREPARING` / restart-after-`ABORTED` recovery paths verified on real 2-slot `LocalPersist` + `RoleController`). No production code or tracked tests were modified.

### Per-commit verification (all four evidences)

| Concern | Commit | Commit hygiene | RED re-derived (worktree) | Focused GREEN at HEAD | JaCoCo & field check |
|---|---|---|---|---|---|
| C1 (Medium, 100.4) | `cf7db818` `fix: reattach all slave slots on startup preparing rollback` | 1 concern = 1 commit; `fix: <lowercase>`; minimal diff (`RoleController.java` +8/-2) | **YES** (`[B1]`) — `RoleController.java` reverted to `cf7db818~1`: **2/47 failed** (`LocalPersistSlotRoleOperationsTest.groovy:152` and `:210`, `ConditionNotSatisfiedError` on `unprepared.isAsSlave()`) | **YES** (`[D1]`) — `LocalPersistSlotRoleOperationsTest` 6/6, `RoleControllerTest` 42/42, `RoleTransitionStateTest` 4/4 | **YES** (`[E]`, `[C]`) — `RoleController` `1112–1120`: 100% lines, `1115` (`priorRole != null && priorRole.role() == SLAVE`) **All 4 branches covered**; field check **0/0** |
| C2 (Medium, 100.4) | `bb0424f4` `fix: restore prior slave role when resuming an aborted transition` | 1 concern = 1 commit; `fix: <lowercase>`; minimal diff (`RoleController.java` +30/-4) | **YES** (`[B2-retry]`) — `RoleController.java` reverted to `bb0424f4~1`: **1/48 failed** (`LocalPersistSlotRoleOperationsTest.groovy:336`, `SpockComparisonFailure` on `controller2.role() == RoleController.Role.SLAVE`) | **YES** (`[D1]`) — `LocalPersistSlotRoleOperationsTest` 6/6, `RoleControllerTest` 42/42, `RoleTransitionStateTest` 4/4 | **YES** (`[E]`, `[C]`) — `RoleController` `569–587`, `628–632`: 100% lines, `569` 2/2, `573` 2/2, `576` 4/4, `581` 4/4, `628` 2/2, `629` 2/2 branches covered; field check **0/0** |

### Adversarial verification (`Bug100Rereview2ProbeTempSpec`, `[F]`, 2/2 green)

```text
[probeC1-ok] calls=[0:1, 1:1] role=SLAVE master=127.0.0.1:39809 s0=(slave=true,ro=true,cr=false,bl=false) s1=(slave=true,ro=true,cr=false,bl=false)
[probeC1-fail] err=UncheckedIOException:rollbackSlotOnAbort failed for slot=1 role=MASTER fenced=true failover=failed-fenced phase=FAILED_FENCED
[probeC2-laterBegin] epoch=8 phase=ABORTED priorRole=PriorRole[role=SLAVE, upstreamHost=127.0.0.1, upstreamPort=44295] role=SLAVE master=127.0.0.1:44295 s0.port=44295 s1.port=44295
[probeC2-reattachFail] err=UncheckedIOException role=SLAVE fenced=true failover=failed-fenced
[probeC2-oldJson] err=null role=MASTER fenced=false s0.slave=false s1.slave=false
[probeC2-corrupt] err=JsonParseException fenced=true failover=failed-fenced
```

- **C1:** `slotsNotSlaveOf(...)` iterates `allSlots` once, so neither prepared (`slot1`) nor unprepared (`slot0`) slots are dispatched twice (`calls=[0:1, 1:1]`). Both end in the full slave state (`isAsSlave=true`, `readonly=true`, `canRead=false`, `binlogOn=false`, checkpoints preserved). When a slot's re-attach fails (`LocalPersistSlotRoleOperations.rollbackSlotOnAbort` wraps `IOException` into `UncheckedIOException` at `:187–190`), the error is **surfaced** (not swallowed), `finishFailedFenced` fences the node (`writeFenced=true`, persisted `Phase.FAILED_FENCED`, `masterFailoverState=failed-fenced`), and `role()` remains default `MASTER` because `applyPriorRoleState` is skipped on rollback failure. The raw `catch (IOException e)` lines (`187–190`) remain uncovered defensive code (recorded in *Residual Risk*).
- **C2:** Persisted `Phase.ABORTED` stays `ABORTED` across restarts. Every restart state verified:
  - `ABORTED` + `SLAVE` prior: restores `role=SLAVE` and re-attaches all slots; repeated restarts are harmless and preserve checkpoints; a subsequent `begin` over `ABORTED` computes `priorRole=(SLAVE, A)` from `roleSnapshot` and increments `epoch` (`7 -> 8`).
  - `ABORTED` + `SLAVE` prior with a failing slot re-attach: `UncheckedIOException` is surfaced, node is write-fenced (`FAILED_FENCED`), and `role()` reports `SLAVE` (matching `Phase.STABLE` startup).
  - `ABORTED` + `MASTER` prior (`RoleControllerTest`): boots `MASTER`, unfenced, 0 upstreams — master restart behaviour is unchanged.
  - `ABORTED` + older JSON without `priorRole`: boots `MASTER`, unfenced, 0 upstreams.
  - Corrupt JSON: surfaces `IOException` (`JsonParseException`) and fences the node (`FAILED_FENCED`).
- **Stage-5 results still hold:** `git diff --stat c2ffd66f..HEAD` confirms the only production file modified since the 6 accepted commits is `src/main/java/io/velo/repl/v2/RoleController.java`.
- **18-spec regression at HEAD (`[G]`, `--rerun-tasks`):** **280 tests, 0 failures, 0 errors** (`BUILD SUCCESSFUL in 1m 26s`; `OneSlotTest` 48/48 green with no flake).

### Ruling on stage-5 non-blocking observations

1. **Two remaining `sessionsSnapshot()` readers without `replId` checks (`ClusterxCommand.groovy:675–680`, `OneSlot.java:3124`):** **Accepted as residual risk** — the exporting-master path does not rebase while exporting and the Prometheus gauge is observability-only with a 1-RTT window.
2. **`FetchPayload.maxBytes` not clamped to `< Repl.MAX_CONTENT_LENGTH` in `DownstreamRegistry.buildFetchReply`:** **Accepted as residual risk** — Velo's own `UpstreamSession` caps requests at `DEFAULT_FETCH_MAX_BYTES = 1 MiB`.

### Re-review 2 — verdicts

| Commit | Verdict |
|---|---|
| `cf7db818` (C1 — Medium, 100.4) | **ACCEPTED** |
| `bb0424f4` (C2 — Medium, 100.4) | **ACCEPTED** |
| `7db9f27f` (100.4) | **ACCEPTED with `cf7db818` + `bb0424f4`** — the commit stays in history; both stage-5 concerns are closed |
| `735d7a05` (100.1), `af979d27` (chore), `fc4b5f8d` (100.3, High), `9fadd3f8` (100.2), `c464f44c` (100.2 sibling), `4d5238ca` (100.5) | **ACCEPTED** (stage 5 re-review 1; production diff since `c2ffd66f` confined to `RoleController.java`, 18-spec regression 280/280 green) |

**Closure:** All five findings (100.1–100.5), the 100.2 sibling (`c464f44c`), the log-placeholder chore (`af979d27`), and both stage-5 follow-ups (C1, C2) are `fixed` and **ACCEPTED**. **Round 1 is CLOSED.**

---

## Residual Risk

What remains unverified or accepted by design at round 1 closure:

1. **Unit-only verification for 100.2–100.5 (including C1/C2):** Only 100.1 has a live two-process verification (`20261228_040306_replication_v2_live_100_1.sh`, 70 keys, `t+1s` catch-up). Idle eviction of a parked `FETCH`, aborted `FAILOVER` reconnect, post-rebase stale `FETCH`, aborted slave retargeting, crash-in-`PREPARING` startup rollback (C1), and restart-after-`ABORTED` recovery (C2) are verified on real `LocalPersist` slots in unit tests, not multi-process live runs.
2. **Defensive uncovered `IOException` catch blocks in 100.4:** `LocalPersistSlotRoleOperations.rollbackSlotOnAbort` (`:187–190`, wrapping `IOException` into `UncheckedIOException`) and `RoleController.rollbackInterruptedPreparingOnStartup` (`:1141–1143`, `persistErr` catch) remain uncovered by JaCoCo; error surfacing and `FAILED_FENCED` fencing are verified via injected `UncheckedIOException` in the adversarial probe.
3. **`XGroup`-level slot-release terminal path (100.3 case 4):** Unit case 4 exercises `DownstreamRegistry` with cluster disabled; the production terminal `NOT_SERVING "Slot N is not initialized"` at `XGroup.java:177` is verified by inspection and covered indirectly by case 3 (`NOT_SERVING` at `HELLO`).
4. **`rollbackSlotOnAbort` with `MASTER` prior and `MASTER` target (100.4 Note 6):** Remains a no-op (prepared slot stays readonly until an operator re-runs promotion), matching "restore prior".
5. **Accepted observations & design-level constants:** `Repl.MAX_CONTENT_LENGTH` (64 MiB) still equals the documented `-XX:MaxDirectMemorySize=64m` ceiling and `FetchPayload.maxBytes` is not clamped to it (moot under Velo's 1 MiB `DEFAULT_FETCH_MAX_BYTES`); `expandReadBatch` may perform one extra big-string read per mixed batch when the pre-check passes but the expanded unit exceeds `maxBytes`; Prometheus gauge `OneSlot.java:3124` and exporting-master `ClusterxCommand.groovy:675–680` do not filter `sessionsSnapshot()` by `replId` (observability / non-rebasing path).
6. **Pre-existing non-blocking hygiene notes from Stage 1:** `UpstreamSession.applyRecordItem` (`DYN_CONFIG`) missing null check on `getDynConfig()`; `SeqBinlog.readMeta` not rejecting `replId == 0L`; `RoleTransitionState.BinlogTarget` v1 field naming.

