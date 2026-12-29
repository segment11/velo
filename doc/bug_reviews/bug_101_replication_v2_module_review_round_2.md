# Bug 101 — Replication v2 Module (`io.velo.repl.v2` / `io.velo.repl`) Review (Round 2)

**Module:** `io.velo.repl.v2.*` + `io.velo.repl.*` + replication hooks in `OneSlot`, `XGroup`, `FGroup`, `RGroup`, `SGroup`, `WGroup`, `AGroup`, `DictMap`, `SocketInspector`, `MultiWorkerServer`, `dyn/src/io/velo/command/{InfoCommand,ManageCommand,ClusterxCommand}.groovy`
**Round:** 2
**Author:** AI agent 1
**Reviewer:** AI agent 2
**Status:** discovery complete — 4 findings, none verified yet
**Review branch:** `review/replication-v2-r2`
**Reviewed commit:** `ab7c1215b73e4b29497bec67cdd6027f6c297753`

> Delta declaration (round 2): prior round doc [`bug_100_replication_v2_module_review_round_1.md`](bug_100_replication_v2_module_review_round_1.md) — **5 findings fixed** (100.1–100.5) + 1 sibling fixed (`c464f44c`) + 1 chore (`af979d27`) + 2 stage-5 follow-ups fixed (C1 `cf7db818`, C2 `bb0424f4`) / **0 won't fix** / **0 open** (round 1 CLOSED and merged). Prior v1 stack doc: [`bug_95_replication_module_review_round_1.md`](bug_95_replication_module_review_round_1.md).
> **Not re-reported:** 100.1 (`expandReadBatch` unbounded `BIG_STRING_REF` expansion), 100.2 & sibling (`DownstreamSession.replId()` binding across `DownstreamRegistry` / `OneSlot.downstreamAllCaughtUp` / `FGroup.failover`), 100.3 (`PendingFetch.onCancelled` / `Session closed` → `RETRYABLE`), 100.4 & C1/C2 (`RoleTransitionState.priorRole` rollback and startup `PREPARING`/`ABORTED` recovery), 100.5 (`OneSlot.prepareForSlaveRole()` detaching upstream), round-1 non-findings (`BigStringFiles.commitStagedFile` vs `containsUuid`, `SeqBinlog` channel isolation, `SnapshotReader` WAL tombstone shadowing, `VeloUserDataInSocket` volatile visibility, `FLUSH` partial-failure retry), stage-5 additional observations & residual risks (64 MiB `Repl.MAX_CONTENT_LENGTH` / unclamped `FetchPayload.maxBytes`, two non-rebasing/gauge `sessionsSnapshot()` readers at `ClusterxCommand.groovy:675-680` and `OneSlot.java:3124`, defensive uncovered `IOException` catches in 100.4, `DYN_CONFIG` missing null check, `SeqBinlog.readMeta` `replId == 0L`, `BinlogTarget` v1 naming), and bug 76 follow-up (`FGroup.failover` exception path skips rollback).

## Scope

Reviewed commit: `ab7c1215b73e4b29497bec67cdd6027f6c297753`

Files read (method + line ranges):

- `src/main/java/io/velo/repl/v2/SnapshotReader.java` — whole file (`nextBatch`, `produceNextUnit`, `enqueueDicts`, `produceNextBucket`, `produceNextWalGroup`, `emitTombstoneIfShadowingBucket`, `enqueueLiveCv`, 1–328)
- `src/main/java/io/velo/repl/v2/SnapshotApplier.java` — whole file (`applyBatch`, `applyDict`, `applyBigChunk`, `applyKvEntry`, 1–127)
- `src/main/java/io/velo/repl/v2/SnapshotItem.java` — whole file (`DictItem`, `BigChunkItem`, `KvEntryItem`, `SnapshotBatch.encode`/`decode`, 1–311)
- `src/main/java/io/velo/repl/v2/BigStringStaging.java` — whole file (`acceptChunk`, `hasInFlight`, `purgeAll`, `cleanUp`, 1–230)
- `src/main/java/io/velo/repl/v2/DownstreamRegistry.java` — whole file (`PendingFetch`, `handleHello`, `handleSnapshotNext`, `handleFetch`, `handleBye`, `onDisconnect`, `replicasAtOrAbove`, `registerAckListener`, `registerCloseListener`, `evictStaleSessions`, `closeAll`, `buildFetchReply`, `expandReadBatch`, `expandRecord`, 1–916)
- `src/main/java/io/velo/repl/v2/DownstreamSession.java` — whole file (1–144)
- `src/main/java/io/velo/repl/v2/SeqBinlog.java` — whole file (constructor, `append`, `onFlushDb`, `rebase`, `parkWaiter`, `cancelWaiter`, `readBatch`, `recoverActiveFile`, `wakeAllWaiters`, `rotateActiveFile`, `enforceRetention`, `cleanUp`, 1–863)
- `src/main/java/io/velo/repl/v2/SeqBinlogRecord.java` — whole file (`encode`, `tryDecode`, `decode`, 1–227)
- `src/main/java/io/velo/repl/v2/BinlogPayloadCodec.java` — whole file (`WalPutPayload`, `BigStringRefPayload`, `DictPayload`, `DynConfigPayload`, `AclUpdatePayload`, `FlushPayload`, `UpdateSeqPayload`, `WireRecordItem`, `WireBigChunkItem`, `encodeWireItems`, 1–800)
- `src/main/java/io/velo/repl/v2/UpstreamSession.java` — whole file (`start`, `close`, `onMessage`, `transitionTo`, `closeInternal`, `connectTransport`, `sendRequest`, `handleHi`, `handleSnapshotData`, `handleFetchBatch`, `applyRecordItem`, `handleError`, `scheduleReconnect`, `persistCheckpoint`, `clearCheckpoint`, 1–1074)
- `src/main/java/io/velo/repl/v2/RoleController.java` — whole file (`promoteToMaster`, `demoteToSlave`, `resumePendingRoleTransition`, `attachUpstream`, `detachUpstream`, `runTwoPhaseTransition`, `onPrepareComplete`, `executeCommitPhase`, `onCommitComplete`, `abortBeforeCommit`, `reattachStableSlaveSlots`, `rollbackInterruptedPreparingOnStartup`, `finishFailedFenced`, `dispatchOnSlots`, 1–1462)
- `src/main/java/io/velo/repl/v2/LocalPersistSlotRoleOperations.java` — whole file (`initializedSlots`, `needsPromotion`, `isSlaveOf`, `runOnSlot`, `prepare*`/`commit*`, `rollbackSlotOnAbort`, 1–220)
- `src/main/java/io/velo/repl/v2/ReplErrorCode.java` — whole file (1–56)
- `src/main/java/io/velo/repl/v2/ReplMessageType.java` — whole file (1–68)
- `src/main/java/io/velo/repl/v2/ReplPayloads.java` — whole file (1–702)
- `src/main/java/io/velo/repl/RoleTransitionState.java` — whole file (1–243)
- `src/main/java/io/velo/repl/Repl.java` — whole file (1–240)
- `src/main/java/io/velo/repl/ReplRequest.java` — whole file (1–183)
- `src/main/java/io/velo/repl/TcpClient.java` — whole file (`connect`, `send`, `close`, 1–200)
- `src/main/java/io/velo/decode/ReplDecoder.java` — whole file (`tryDecodeOne`, `tryDecode`, 1–94)
- `src/main/java/io/velo/persist/OneSlot.java` — replication hooks, WAL persistence, flush, cleanup (`isServingSlotForDownstream`, `attachUpstream`, `detachUpstream`, `promoteImportedSlot`, `closeReplicationForRelease`, `appendBinlogRecord`, `handleReplSubTasks`, `removeDelay`, `removeIfSeqBigger`, `putIfSeqBigger`, `put`, `doPersist`, `flush`, `cleanUp`, `prepareForMasterRole`, `commitAsMasterRole`, `prepareForSlaveRole`, `commitAsSlaveRole`, `addUpstream`, `dropUpstream`, `downstreamAllCaughtUp`, lines 370–620, 1048–1120, 1265–1340, 1825–2000, 2015–2530, 2700–2960)
- `src/main/java/io/velo/persist/MetaChunkSegmentIndex.java` — whole file (`setUpstreamCheckpoint`, `clearUpstreamCheckpoint`, `clear`, 1–170)
- `src/main/java/io/velo/persist/LocalPersist.java` — `currentThreadFirstOneSlot`, `currentThreadSlots`, `firstOneSlot` (705–745)
- `src/main/java/io/velo/DictMap.java` — `storeDict` binlog broadcast (150–250)
- `src/main/java/io/velo/SocketInspector.java` — `onConnect` (920–990), `onWrite` / `closeIfPending` (1035–1095), `onDisconnect` (1095–1165)
- `src/main/java/io/velo/VeloUserDataInSocket.java` — `lastLsnBySlot`, `downstreamSessionId`, `downstreamSlot` (1–260)
- `src/main/java/io/velo/MultiWorkerServer.java` — `handleRequest` routing (610–675), `applyAttributions` / `clearWaitTableIfWait` (770–805), `onStart` / `resumePendingRoleTransition` / `onStop` (1190–1360)
- `src/main/java/io/velo/BaseCommand.java` — `execute`, `parseLine` (515–630)
- `src/main/java/io/velo/command/XGroup.java` — whole file (`handle`, `handleReplRequest`, `handleHello`, `handleSnapshotNext`, `handleFetch`, `handleBye`, 1–271)
- `src/main/java/io/velo/command/WGroup.java` — whole file (`cmdWait`, `distinctOnlineReplicas`, 1–324)
- `src/main/java/io/velo/command/FGroup.java` — `failover`, `flushdb` (100–250)
- `src/main/java/io/velo/command/RGroup.java` — `parseSlots` (160–225), `replicaof` (240–265), `role` (685–765)
- `src/main/java/io/velo/command/SGroup.java` — `slaveof` (800–875)
- `src/main/java/io/velo/command/AGroup.java` — `parseSlots`, `acl`, `appendAclUpdateBinlog` (1–120, 175–310, 450–550)
- `dyn/src/io/velo/command/InfoCommand.groovy` — `parseSlots`, `slaveConnectState`, `replication` (1–105, 200–413)
- `dyn/src/io/velo/command/ManageCommand.groovy` — `migrateFrom`, `migrateFromAbort` (570–760)
- `dyn/src/io/velo/command/ClusterxCommand.groovy` — `setslot` cutover and durability gate (1585–1710)

Reference docs (ground truth):

- `doc/design/09_replication_design.md` — Velo Replication Design (v2)
- `doc/design/20_slot_migration_replication_model.md` — Velo Slot-Migration Replication Model
- `doc/bug_reviews/bug_100_replication_v2_module_review_round_1.md` — Round 1 report
- `doc/bug_reviews/STATE.md` — id allocation (`next_bug_id = 101`)
- `doc/write_better_test_cases_for_ai_agents.md` — test fixture guidance
- Redis 7.2 official documentation:
  - `REPLICAOF`: https://redis.io/docs/latest/commands/replicaof/
  - `FAILOVER`: https://redis.io/docs/latest/commands/failover/
  - `WAIT`: https://redis.io/docs/latest/commands/wait/
  - `INFO`: https://redis.io/docs/latest/commands/info/
  - Replication protocol: https://redis.io/docs/latest/operate/oss_and_stack/management/replication/
- Local Redis 7.2.14 source: `~/ws/redis/src/replication.c` (`waitCommand`, lines 3537–3567)

Evidence:

- Run log (untracked on disk): `doc/bug_reviews/logs/20261228_202500_replication_v2_review_agent1_bug_101.log`
- Archived temp spec (reproduces all 4 findings on real fixtures): [`20261228_202500_replication_v2_review_agent1_bug_101_tempSpec.groovy`](logs/20261228_202500_replication_v2_review_agent1_bug_101_tempSpec.groovy) (run 1 had 2 fixture typos — bucket search limit 100k vs 262k buckets, and `IntegerReply.REPLY_0` anonymous subclass `equals`; corrected in run 2, 4/4 green)

---

## Finding 1 (Bug 101.1): `SnapshotReader` scans `BUCKETS` before `WAL` across paginated `SNAPSHOT_NEXT` batches, silently losing keys and resurrecting stale/deleted keys on mid-snapshot `doPersist`

**Severity:** High
**Class:** Correctness
**Status:** `OPEN — not verified`

### Cited files / lines

```java
// src/main/java/io/velo/repl/v2/SnapshotReader.java:43-48, 108-157
private enum Stage {
    DICTS,
    BUCKETS,
    WAL,
    DONE
}
...
public SnapshotBatch nextBatch(int maxBytes) {
    ...
    while (true) {
        while (pendingItems.isEmpty() && stage != Stage.DONE) {
            produceNextUnit();
        }
        if (pendingItems.isEmpty()) {
            return new SnapshotBatch(true, List.copyOf(batchItems));
        }
        var next = pendingItems.peekFirst();
        int itemSize = SnapshotBatch.estimateEncodedSize(next);
        if (!batchItems.isEmpty() && currentBytes + itemSize > maxBytes) {
            return new SnapshotBatch(false, List.copyOf(batchItems));
        }
        batchItems.add(pendingItems.pollFirst());
        currentBytes += itemSize;
    }
}
```

```java
// src/main/java/io/velo/persist/OneSlot.java:2262-2276
public void doPersist(int walGroupIndex, @NotNull String key, @NotNull Wal.PutResult putResult) {
    ...
    var targetWal = walArray[walGroupIndex];
    putValueToWal(putResult.isValueShort(), targetWal);
    lastPersistTimeMs = System.currentTimeMillis();

    if (putResult.isValueShort()) {
        targetWal.clearShortValues();
    } else {
        targetWal.clearValues();
    }
    ...
}
```

```java
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:351-357
mode = HiMode.FULL_SNAPSHOT;
baseLsn = headLsn;
session.setAckedLsn(0L);
session.setInSnapshot(true);
session.setSnapshotCursor(snapshotReaderFactory.get());
```

### Root cause

`SnapshotReader` is a paginated cursor that advances over multiple `SNAPSHOT_NEXT` network round-trips in the order `DICTS → BUCKETS (0..bucketsPerSlot-1) → WAL (0..walGroupNumber-1) → DONE`, while the master continues accepting concurrent writes.

When `OneSlot.put` / `removeDelay` fills a WAL group, `OneSlot.doPersist(walGroupIndex, ...)` flushes that WAL group's entries into `KeyBucket`s and immediately **clears the WAL** (`clearShortValues()` / `clearValues()`). Any entry that was sitting in `walArray[walGroupIndex]` **before** `HELLO` (so its binlog LSN is `<= baseLsn`, and it will never appear in subsequent `FETCH(fromLsn = baseLsn)`):

1. Is **absent** from `KeyBucket` when `SnapshotReader` scans its bucket during `Stage.BUCKETS`.
2. Is flushed by `doPersist` into that already-scanned `KeyBucket` and **removed from `walArray[walGroupIndex]`** while `SnapshotReader` is still scanning later buckets.
3. Is **absent** from `wal.snapshotEntries()` when `SnapshotReader` later reaches `Stage.WAL`.

Because the entry's binlog record precedes `baseLsn`, `STREAMING` never replays it either.

### Trigger / impact

Any full snapshot (`REPLICAOF`, initial replica sync, `LSN_EXPIRED` resync, or dual-role cluster slot migration) on a master receiving writes that trigger at least one WAL group flush (`doPersist`) while `SnapshotReader` is in `Stage.BUCKETS` suffers **permanent silent data divergence** between master and replica:

- **Silent key loss:** A new key written into WAL before `HELLO` is completely missing on the replica.
- **Permanent stale value:** An overwrite in WAL shadowing an older `KeyBucket` version is lost; the replica permanently retains the older value.
- **Resurrected deleted key:** A delete tombstone in WAL shadowing a `KeyBucket` entry is lost; the replica permanently serves the deleted key.

This directly violates the replication consistency guarantee in `doc/design/09_replication_design.md` § 5 and Redis replication semantics.

**Reproduced on real `OneSlot` + `SnapshotReader` + `SnapshotApplier` (`Bug101DiscoveryTempSpec`, feature `101.1 repro`):**

```text
[101.1] batches=4 baseLsn=532 masterHead=532 slave(kLost)=null slave(kOverwrite)=v1 slave(kDeleted)=d1
```

Master holds `kLost = "should_exist"`, `kOverwrite = "v2"`, `kDeleted = null`, and `masterHead == baseLsn == 532` (zero binlog records after `baseLsn`), yet the replica ended the snapshot with `kLost = null`, `kOverwrite = "v1"`, and `kDeleted = "d1"`.

### Suggested fix direction

Eliminate the `BUCKETS → WAL` moving-target window. Two clean options:

1. **Snapshot `WAL` before `BUCKETS` (or capture all WAL entries eagerly / per-WAL-group before scanning its buckets):** If a WAL group's entries are captured *before* scanning its buckets, a concurrent `doPersist` moves entries from WAL into buckets — causing them to be seen in **both** places (never neither), which `SnapshotApplier` (`putIfSeqBigger` / `removeIfSeqBigger`) already deduplicates by `seq`. Note: when applying WAL-first, verify `removeIfSeqBigger` leaves a tombstone (or `seq` watermark) so a subsequently emitted older `KeyBucket` entry with smaller `seq` cannot overwrite a newer WAL delete tombstone; alternatively, emit WAL-group-by-WAL-group where each WAL group snapshots its WAL entries first, then scans its 32 buckets, filtering out any bucket key already emitted from that WAL group (or emitting bucket entries first from a WAL snapshot captured before scanning those 32 buckets — keeping the exact `BUCKETS` before `WAL` emission order on the wire with zero extra tombstone semantics!).
2. **Per-WAL-group ordering (`WAL_GROUP 0..N-1`):** For each WAL group `g`, snapshot `wal.snapshotEntries()` into memory **first**, then scan the buckets belonging to WAL group `g` (`g * ONE_WAL_GROUP_SIZE .. (g+1) * ONE_WAL_GROUP_SIZE - 1`), and enqueue the bucket items followed by the pre-captured WAL items. Since `OneSlot` is single-threaded per slot worker, `doPersist` cannot run between capturing `wal.snapshotEntries()` and scanning that single WAL group's buckets — guaranteeing zero missed keys, zero stale values, and zero resurrected tombstones while keeping the wire format and `SnapshotApplier` completely unchanged.

---

## Finding 2 (Bug 101.2): `MultiWorkerServer.clearWaitTableIfWait` clears `lastLsnBySlot` after every `WAIT` reply (including timeouts), causing a retried `WAIT` to return a false-positive replica count for unreplicated writes

**Severity:** Medium
**Class:** Redis protocol compatibility
**Status:** `OPEN — not verified`

### Cited files / lines

```java
// src/main/java/io/velo/MultiWorkerServer.java:627-630, 717-720, 741-744, 797-801
if (result instanceof Reply reply && !(reply instanceof ErrorReply)) {
    applyAttributions(request, socket);
    clearWaitTableIfWait(request, socket);
}
...
private static void clearWaitTableIfWait(Request request, ITcpSocket socket) {
    if (WAIT_COMMAND.equals(request.cmd())) {
        SocketInspector.createUserDataIfNotSet(socket).clearLastLsnBySlot();
    }
}
```

```java
// src/main/java/io/velo/command/WGroup.java:99-108
var lastLsnBySlot = veloUserData.getLastLsnBySlot();
int requiredReplicas = numReplicas <= 0L ? 0 : (int) Math.min(numReplicas, Integer.MAX_VALUE);

final boolean noWrites = lastLsnBySlot.isEmpty();
if (noWrites) {
    var online = distinctOnlineReplicas();
    if (online.size() >= requiredReplicas) {
        return new IntegerReply(online.size());
    }
}
```

### Root cause

`MultiWorkerServer.clearWaitTableIfWait` unconditionally clears `VeloUserDataInSocket.lastLsnBySlot` whenever a `WAIT` reply is written — even when `WAIT` timed out with fewer than `numreplicas` acknowledgements (e.g., returning `0`).

In Redis 7.2 (`~/ws/redis/src/replication.c:3537-3567`, `waitCommand`, and https://redis.io/docs/latest/commands/wait/), the client's write offset `c->woff` is **never cleared** by `WAIT`: subsequent `WAIT` calls on the same connection continue waiting for `c->woff` until a newer write advances it.

*(Spec note: `doc/design/09_replication_design.md:213` documents the current clearing behavior — "The net worker clears the table when it writes the `WAIT` reply" — so this is a design-vs-Redis-7.2 mismatch that produces a concrete durability false positive on retry.)*

### Trigger / impact

1. Master has 1 connected online replica lagging at `ackedLsn = 0`.
2. Client executes `SET k v` (recording `lastLsnBySlot = {0: 250}`).
3. Client executes `WAIT 1 30` → times out and returns `0` because the replica has not yet acknowledged LSN `250`.
4. `clearWaitTableIfWait` wipes `lastLsnBySlot` to `{}`.
5. Client retries `WAIT 1 1000` to keep waiting for `SET k v` to replicate.
6. `WGroup.cmdWait()` sees `lastLsnBySlot.isEmpty()` (`noWrites == true`), calls `distinctOnlineReplicas()` → `1 >= 1` → **immediately returns `1`**, falsely telling the client that `SET k v` is replicated even though the replica's `ackedLsn` is still `0`!

The same divergence occurs when a client does `SET k v` → `WAIT 1 1000` (returns `1`) → `WAIT 2 1000` (expecting a second replica to also acknowledge `SET k v`, but Velo checks offset `0` instead).

**Reproduced on real `WGroup` + `DownstreamRegistry` + `VeloUserDataInSocket` (`Bug101DiscoveryTempSpec`, feature `101.2 repro`):**

```text
[101.2] targetLsn=250 replicaAcked=0 reply1=0 reply2=1
```

### Suggested fix direction

Do not clear `lastLsnBySlot` after `WAIT` (remove `clearWaitTableIfWait` and update `doc/design/09_replication_design.md:213`), matching Redis 7.2 `c->woff` semantics. Because `lastLsnBySlot` has at most `slotNumber` entries per socket and monotonically advances via `Math::max`, retaining it across `WAIT` calls uses bounded O(slots) memory and guarantees that retried or escalated `WAIT` calls always enforce the client's true last-write LSNs.

*(Note: when a slot is rebased to a new `replId` with `headLsn = 0`, an old `lastLsnBySlot` entry from a previous `replId` would exceed the new `headLsn` unless `lastLsnBySlot` also records `replId` or is pruned on rebase — worth keeping in mind when removing the clear.)*

---

## Finding 3 (Bug 101.3): `RGroup.parseSlots` omits `"role"`, causing `ROLE` to route to a random slot worker and throw `IllegalStateException` on cluster workers with no owned slots (and return non-monotonic per-slot offsets on multi-slot servers)

**Severity:** Medium
**Class:** Correctness
**Status:** `OPEN — not verified`

### Cited files / lines

```java
// src/main/java/io/velo/command/RGroup.java:169-208
@Override
public ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
    ArrayList<SlotWithKeyHash> slotWithKeyHashList = new ArrayList<>();
    // handles rename/renamenx/rpoplpush, restore, rpop, rpush/rpushx — does NOT handle "role"
    ...
    return slotWithKeyHashList;
}
```

```java
// src/main/java/io/velo/MultiWorkerServer.java:650-656
if (firstSlot == Request.SLOT_CAN_HANDLE_BY_ANY_WORKER) {
    i = ThreadLocalRandom.current().nextInt(requestHandlerArray.length);
    targetHandler = requestHandlerArray[i];
} else {
    i = firstSlot % requestHandlerArray.length;
    targetHandler = requestHandlerArray[i];
}
```

```java
// src/main/java/io/velo/command/RGroup.java:691-704
@VisibleForTesting
Reply role() {
    if (localPersist.oneSlots() == null) {
        return ROLE_AS_MASTER_REPLY;
    }

    var firstOneSlot = localPersist.currentThreadFirstOneSlot();
    var roleController = RoleController.getInstance();
    var isSelfSlave = roleController.isSlave() || (firstOneSlot != null && firstOneSlot.isAsSlave());
```

```java
// src/main/java/io/velo/persist/LocalPersist.java:713-720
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

Unlike `InfoCommand.parseSlots` (which routes `INFO` to `SlotWithKeyHash.TO_FIX_FIRST_SLOT`, `InfoCommand.groovy:47-51`), `RGroup.parseSlots` does not recognize `"role"` and returns an empty list (`firstSlot == Request.SLOT_CAN_HANDLE_BY_ANY_WORKER`). `MultiWorkerServer.handleRequest` therefore dispatches `ROLE` to a **random** slot worker thread `i`. Inside `RGroup.role()`, `localPersist.currentThreadFirstOneSlot()` scans only slots owned by the current thread and throws `IllegalStateException("No one slot for current thread")` if that worker owns zero initialized slots.

### Trigger / impact

1. **Cluster mode `ROLE` failures:** On any cluster node where `slotWorkers` exceeds the number of workers owning initialized slots (e.g., a 2-worker node owning only slots mapped to worker 0, or a newly joined empty shard before migration), `ROLE` intermittently fails with `ERR No one slot for current thread` whenever `ThreadLocalRandom` picks an empty worker.
2. **Standalone multi-slot non-monotonic offsets:** On a standalone server with `slotWorkers >= 2` and `slotNumber >= 2`, consecutive `ROLE` calls hit different slot workers and return different slots' `headLsn` / `ackedLsn` / `appliedLsn`, making replication offsets jump backward and forward across calls (violating Redis `ROLE` / Sentinel expectations).

**Reproduced on real `RGroup` + 2-slot `LocalPersist` (`Bug101DiscoveryTempSpec`, feature `101.3 repro`):**

```text
[101.3] parseSlots=[] caught=java.lang.IllegalStateException: No one slot for current thread
```

### Suggested fix direction

1. Add `"role"` to `RGroup.parseSlots` returning `SlotWithKeyHash.TO_FIX_FIRST_SLOT` (matching `InfoCommand.parseSlots`), so `ROLE` deterministically routes to slot 0's worker.
2. In `RGroup.role()` (and defensively in `InfoCommand.replication()`), use `localPersist.firstOneSlot()` instead of `localPersist.currentThreadFirstOneSlot()` (all read fields — `downstreamRegistry.sessionsSnapshot()`, `seqBinlog.headLsn()`, `upstreamSession`, `upstream.appliedLsn()` — are already thread-safe `volatile`/immutable snapshots), so `ROLE` never throws even on a cluster node whose worker 0 owns no slots.

---

## Finding 4 (Bug 101.4): `RoleController.abortBeforeCommit` rolls back only `preparedInMemory` / `preparedSlots`, leaving a slot whose `prepareSlotFor*` failed partway through permanently orphaned or stuck readonly

**Severity:** Medium
**Class:** Correctness
**Status:** `OPEN — not verified`

### Cited files / lines

```java
// src/main/java/io/velo/repl/v2/RoleController.java:845-865
var preparedInMemory = ConcurrentHashMap.<Short>newKeySet();
var prepareError = new AtomicReference<Exception>();
dispatchOnSlots(slotOps, allSlots, slot -> {
    if (initialState.targetRole() == RoleTransitionState.TargetRole.MASTER) {
        slotOps.prepareSlotForMaster(slot);
    } else {
        slotOps.prepareSlotForSlave(slot);
    }
    preparedInMemory.add(slot);
    synchronized (transitionLock) {
        var current = Objects.requireNonNull(currentTransitionState);
        var updated = current.withPreparedSlot(slot);
        transitionStore.save(updated);
        currentTransitionState = updated;
    }
}, prepareError, () -> onPrepareComplete(slotOps, transitionStore, allSlots, preparedInMemory,
        prevFailoverState, wasFenced, prepareError.get(), cb));
```

```java
// src/main/java/io/velo/repl/v2/RoleController.java:1007-1017
synchronized (transitionLock) {
    var current = Objects.requireNonNull(currentTransitionState);
    var combinedPrepared = new HashSet<Short>(current.preparedSlots());
    combinedPrepared.addAll(preparedInMemory);
    preparedSlots = toSortedSlotArray(allSlots, combinedPrepared);
    failedTarget = current.targetRole();
    priorRole = current.priorRole();
}

var rollbackError = new AtomicReference<Exception>();
dispatchOnSlots(slotOps, preparedSlots,
        slot -> slotOps.rollbackSlotOnAbort(slot, failedTarget, priorRole), ...);
```

```java
// src/main/java/io/velo/persist/OneSlot.java:2774-2796 (added/updated in bug 100.5)
public void prepareForSlaveRole() throws IOException {
    checkOwner();
    var prev = this.upstreamSession;
    this.upstreamSession = null;
    if (prev != null) {
        prev.close();
    }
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

In `RoleController.runTwoPhaseTransition`, `preparedInMemory.add(slot)` is executed **after** `slotOps.prepareSlotForMaster(slot)` / `slotOps.prepareSlotForSlave(slot)` returns normally. However, both `OneSlot.prepareForMasterRole()` and `OneSlot.prepareForSlaveRole()` perform destructive mutations **before** their `IOException`-throwing `dynConfig` writes:

- `prepareForSlaveRole()` closes and nulls `this.upstreamSession` (lines 2776–2780, added in bug 100.5), then calls `setReadonly(true)` / `setCanRead(false)` / `setBinlogOn(false)` (each persisting `dynConfig` to disk).
- `prepareForMasterRole()` closes and nulls `this.upstreamSession` (lines 2716–2720), then calls `setReadonly(true)`.

If any of those `dynConfig` writes throws `IOException` (e.g., ENOSPC/EIO) on slot `k`, `prepareSlotFor*` throws `UncheckedIOException` **before** `preparedInMemory.add(k)`. `abortBeforeCommit` then runs `rollbackSlotOnAbort` only on `combinedPrepared` (`preparedSlots ∪ preparedInMemory`), **skipping slot `k`**, persists `Phase.ABORTED`, and lifts the write fence.

### Trigger / impact

- **Failed `SLAVE A → SLAVE B` retarget (or `SLAVE A → MASTER` promotion):** Slot `k` already closed and nulled its `UpstreamSession` to Master A before throwing. `abortBeforeCommit` re-attaches all other slots to Master A and unfences the node as `Role.SLAVE(A)`, but **slot `k` is permanently orphaned (`upstreamSession == null`, `canRead == false`)** with nothing ever reconnecting it.
- **Failed `MASTER → SLAVE` demotion:** If `setReadonly(true)` and `setCanRead(false)` succeed on slot `k` and `setBinlogOn(false)` throws `IOException`, `abortBeforeCommit` rolls back all other slots to writable master and unfences the node as `Role.MASTER`, **leaving slot `k` permanently stuck in `readonly = true, canRead = false`**.

*(Contrast with round 1 C1 `cf7db818`, which fixed the startup `PREPARING` rollback to inspect all slots via `slotsNotSlaveOf`, while the live `abortBeforeCommit` path still trusts `preparedInMemory`.)*

**Reproduced on real 2-slot `LocalPersist` + `LocalPersistSlotRoleOperations` + `RoleController` (`Bug101DiscoveryTempSpec`, feature `101.4 repro`):**

```text
[101.4] phase=ABORTED fenced=false role=SLAVE slot0.isAsSlave=true slot1.isAsSlave=false slot1.canRead=false
```

### Suggested fix direction

Record `slot` in the rollback set **before** invoking `prepareSlotForMaster(slot)` / `prepareSlotForSlave(slot)` (e.g., `attemptedInMemory.add(slot)` at the start of the `dispatchOnSlots` lambda, and pass `attemptedInMemory` to `abortBeforeCommit`), since `rollbackSlotOnAbort` is already idempotent for both `SLAVE` (`commitAsSlaveRole` keeps an already-matching open session) and `MASTER` (only flips flags that were actually changed). Keep `current.withPreparedSlot(slot)` persisted only *after* `prepareSlotFor*` succeeds so `PREPARED` / `allSlotsPrepared` invariants remain intact.

---

## Notes / non-findings

Checked and verified correct at `ab7c1215` (recorded so round 3 does not re-investigate):

- **`SocketInspector.onConnect` / `onDisconnect` symmetry for outbound `TcpClient` sockets:** `SocketInspector.onConnect` (`SocketInspector.java:925-931`) returns early when `veloUserData.upstreamSessionInTcpClient != null` without touching `socketMap` or `connectionCount`, matching `onDisconnect` (`SocketInspector.java:1116-1121`) — no connection-count or map leak across `UpstreamSession` reconnects.
- **`DownstreamRegistry.expandReadBatch` budget & stale-ref edge cases (bug 100.1 fix):** Stale `BIG_STRING_REF`s (`data == null`) return `List.of()` (`unitBytes == 0`) while advancing `nextLsn += rec.encodedLength()`, so a batch of only stale refs advances `nextLsn` cleanly without stalling; the first non-stale unit is always included even when `unitBytes > maxBytes`.
- **`SeqBinlog` rotation, retention, `onFlushDb`, and crash recovery:** `onFlushDb` appends `FLUSH` (rotating if needed), deletes strictly older sealed files, then wakes parked waiters; `appendInternal` truncates back to `activeSize` on `writeFullyAt` `IOException`; `readBatch` runs single-threaded on the slot worker so `enforceRetention` cannot delete a file mid-read.
- **`UpstreamSession` dual-role relay (`relayBinlog == null`, `binlogOn == true`):** Verified all 7 `SeqBinlogRecord.Type` arms: `WAL_PUT` and `BIG_STRING_REF` relay via `OneSlot.putIfSeqBigger`/`removeIfSeqBigger`; `DICT` relays via `DictMap.storeDict` broadcast to all `binlogOn` slots; `FLUSH` relays via `OneSlot.flush() → seqBinlog.onFlushDb()`; `ACL_UPDATE` relays via `AGroup.appendAclUpdateBinlog`; `UPDATE_SEQ` is regenerated per master slot by `handleReplSubTasks`.
- **`UpstreamSession.connectTransport` async timeout & `TcpClient.connectAttemptId`:** `connectTransport` arms a connect timeout when `connect` is async; `scheduleReconnect` / `close` increments `connectGeneration` and calls `TcpClient.close()` which increments `connectAttemptId`, so a late `TcpSocket.connect` completion immediately closes the stale socket.
- **`RoleController.reattachStableSlaveSlots` startup failure handling (bug 100.4 C2):** If re-attaching a slave slot fails on startup (`STABLE` or `ABORTED` with `SLAVE` prior), `reattachStableSlaveSlots` keeps `writeFenced = true` and `masterFailoverState = FAILOVER_FAILED_FENCED`, leaving `role-transition.json` intact so a subsequent restart retries reattach.
- **`ManageCommand.migrateFrom` thread affinity:** `ManageCommand.parseSlots` routes `manage slot <toClientSlot> migrate_from ...` to `innerSlot`, so `oneSlot.addUpstream(host, port)` runs on the owning slot worker thread (enforced by `checkOwner()`).
- **`OneSlot.cleanUp` resource teardown:** Closes `upstreamSession`, `downstreamRegistry` (cancelling parked waiters and timers), `seqBinlog` (closing active and cached read channels), and `metaChunkSegmentIndex` in order on the owning slot worker.

---

## Reviewer checklist (for AI agent 2)

Archived temp spec with all 4 recipes ready to run: [`doc/bug_reviews/logs/20261228_202500_replication_v2_review_agent1_bug_101_tempSpec.groovy`](logs/20261228_202500_replication_v2_review_agent1_bug_101_tempSpec.groovy).

- **Finding 101.1:** Use `SnapshotRoundTripTest`'s isolated `OneSlot` fixture (`master` and `slave` with `binlogOn = true`). Find 4 keys in WAL group 0 (`kAnchor`, `kOverwrite`, `kDeleted`, `kLost`) and 1 key in WAL group 10 (`kLaterBucket`). Persist `kAnchor`, `kOverwrite="v1"`, `kDeleted="d1"`, and `kLaterBucket` into `KeyBucket`s via `doPersist`. Then write `kLost="should_exist"`, `kOverwrite="v2"`, and `removeIfSeqBigger(kDeleted)` into WAL group 0 (unpersisted). Capture `baseLsn = master.seqBinlog.headLsn()`, create `SnapshotReader(master)`, drain 3 small batches (`nextBatch(64)`) so `Stage.BUCKETS` advances past WAL group 0 without finishing, call `doPersist(0, ...)` on WAL group 0, then drain and apply the remaining batches to `slave`. Assert `master.seqBinlog.headLsn() == baseLsn`, while `slave` has `kLost == null`, `kOverwrite == "v1"`, and `kDeleted == "d1"`.
- **Finding 101.2:** Use `WGroupTest`'s `LocalPersist` + `Eventloop` + `SocketInspectorTest.mockTcpSocket()` fixture. Append binlog records so `targetLsn > 0`, register 1 online downstream session via `handleHello` at `savedLsn = 0` (lagging), record `ud.recordLastLsn(0, targetLsn)`. Execute `wGroup.execute('wait 1 30')` and assert `((IntegerReply) reply1).integer == 0`. Invoke `ud.clearLastLsnBySlot()` (the exact action of `MultiWorkerServer.clearWaitTableIfWait`). Retry `wGroup.execute('wait 1 1000')` and assert `((IntegerReply) reply2).integer == 1` while the replica's `ackedLsn()` is still `0`.
- **Finding 101.3:** Use `LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)` and assign both slots to a different thread id (`localPersist.fixSlotThreadId(s, otherTid)`). Assert `new RGroup('role', ...).parseSlots('role', ..., 2)` is empty, and calling `rGroup.handle()` throws `IllegalStateException` containing `"No one slot for current thread"`.
- **Finding 101.4:** Use `LocalPersistSlotRoleOperationsTest`'s real 2-slot node + `RoleController`. Converge to `SLAVE` of Master A. Arm a `LocalPersistSlotRoleOperations` override on slot 1 that closes and nulls `oneSlot.upstreamSession` (mirroring `OneSlot.prepareForSlaveRole:2776-2780`) and then throws `UncheckedIOException` (simulating `IOException` in `setCanRead(false)` / `setBinlogOn(false)`). Invoke `controller.demoteToSlave('127.0.0.1', portB, cb)`. Assert `phase == ABORTED`, `!writeFenced`, `role == SLAVE`, `slot0.isAsSlave() == true`, and `slot1.isAsSlave() == false` (`slot1.getUpstreamSession() == null`, `!slot1.isCanRead()`).

---

## Review Feedback (AI agent 2, round 2)

*(pending Stage 2 verification)*

## Fix Log (AI agent 1, round 2 fix phase)

*(pending Stage 4)*

## Re-review (AI agent 2)

*(pending Stage 5)*

## Residual Risk

*(pending Stage 5)*

## Summary

| # | Finding | Severity | Class | Verdict | Disposition |
|---|---|---|---|---|---|
| 101.1 | `SnapshotReader` scans `BUCKETS` before `WAL` across paginated batches — silent key loss / stale values / resurrected deletes on mid-snapshot `doPersist` | High | Correctness | `OPEN — not verified` | |
| 101.2 | `MultiWorkerServer.clearWaitTableIfWait` clears `lastLsnBySlot` after timed-out `WAIT` — retried `WAIT` returns false positive for unreplicated writes | Medium | Redis protocol compatibility | `OPEN — not verified` | |
| 101.3 | `RGroup.parseSlots` omits `"role"` — random worker routing throws `IllegalStateException` on empty cluster workers and returns non-monotonic offsets | Medium | Correctness | `OPEN — not verified` | |
| 101.4 | `RoleController.abortBeforeCommit` skips slot whose `prepareSlotFor*` threw partway through — leaves slot permanently orphaned or stuck readonly | Medium | Correctness | `OPEN — not verified` | |
