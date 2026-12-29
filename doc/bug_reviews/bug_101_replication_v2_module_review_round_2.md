# Bug 101 — Replication v2 Module (`io.velo.repl.v2` / `io.velo.repl`) Review (Round 2)

**Module:** `io.velo.repl.v2.*` + `io.velo.repl.*` + replication hooks in `OneSlot`, `XGroup`, `FGroup`, `RGroup`, `SGroup`, `WGroup`, `AGroup`, `DictMap`, `SocketInspector`, `MultiWorkerServer`, `dyn/src/io/velo/command/{InfoCommand,ManageCommand,ClusterxCommand}.groovy`
**Round:** 2
**Author:** AI agent 1
**Reviewer:** AI agent 2
**Status:** stage 4 fix phase complete (agent 1, 2026-12-28) — all 5 findings (101.1–101.5) `fixed` in 5 commits (`72e276ff`, `d659ffad`, `85f7d9ce`, `4096945d`, `90f1078e`); 22-spec regression 375/375 green, live 101.1/101.2/101.3 verified; pending Stage 5 re-review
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
**Status:** `CONFIRMED (reproduced)` — agent 2, 2026-12-28: own temp spec (persist triggered by an ordinary `OneSlot.put`, control + one-batch boundary) and 5 live two-process runs; window refined (see Review Feedback)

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
2. Is flushed by `doPersist` into that already-scanned `KeyBucket` and **removed from `walArray[walGroupIndex]`** while `SnapshotReader` is still scanning later buckets (`Stage.BUCKETS`) **or** later while `SnapshotReader` is scanning earlier WAL groups (`Stage.WAL`).
3. Is **absent** from `wal.snapshotEntries()` when `SnapshotReader` later reaches `walGroupIndex` in `Stage.WAL`.

Because the entry's binlog record precedes `baseLsn`, `STREAMING` never replays it either.

### Trigger / impact

Any full snapshot (`REPLICAOF`, initial replica sync, `LSN_EXPIRED` resync, or dual-role cluster slot migration) on a master receiving writes that trigger at least one WAL group flush (`doPersist`) after that group's 32 buckets were scanned and before `SnapshotReader` reads that group's WAL suffers **permanent silent data divergence** between master and replica. In the WAL-heavy steady state (the default for any slot with fewer than ~1.3M evenly spread keys across 8192 WAL groups, where `Stage.BUCKETS` finishes almost immediately over empty buckets and the entire transfer is `Stage.WAL`), the window for group `g` runs from the start of the snapshot until group `g`'s WAL turn — so a single write burst overlapping a resync loses multiple WAL groups at once:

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

Eliminate the `BUCKETS → WAL` moving-target window by replacing separate `BUCKETS` and `WAL` stages with **per-WAL-group atomic units (`WAL_GROUP 0..N-1`)**:

For each WAL group `g`, snapshot `wal.snapshotEntries()` into memory **first**, then scan the buckets belonging to WAL group `g` (`g * oneChargeBucketNumber .. (g+1) * oneChargeBucketNumber - 1`), and enqueue the bucket items **first** followed by the pre-captured WAL items. Since `OneSlot` is single-threaded per slot worker, `doPersist` cannot run between capturing `wal.snapshotEntries()` and scanning that single WAL group's buckets — guaranteeing zero missed keys, zero stale values, and zero resurrected tombstones while keeping the wire format and `SnapshotApplier` completely unchanged. Do **not** emit WAL before buckets: a newer WAL delete tombstone applied first and then persisted removes the key from the bucket without a `seq`, after which an older bucket entry for the same key would be accepted.

---

## Finding 2 (Bug 101.2): `MultiWorkerServer.clearWaitTableIfWait` clears `lastLsnBySlot` after every `WAIT` reply (including timeouts), causing a retried `WAIT` to return a false-positive replica count for unreplicated writes

**Severity:** Medium
**Class:** Redis protocol compatibility
**Status:** `CONFIRMED (reproduced)` — agent 2, 2026-12-28: own temp spec (with a no-clear control) and a live Velo-vs-Redis 7.2.11 differential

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

*(Spec note: `doc/design/09_replication_design.md:214-215` documents the current clearing behavior — "The net worker clears the table when it writes the `WAIT` reply" — so this is a design-vs-Redis-7.2 mismatch that produces a concrete durability false positive on retry.)*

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

Do not clear `lastLsnBySlot` after `WAIT` (remove `clearWaitTableIfWait` and update `doc/design/09_replication_design.md:214-215`), matching Redis 7.2 `c->woff` semantics. Because `lastLsnBySlot` has at most `slotNumber` entries per socket and monotonically advances via `Math::max`, retaining it across `WAIT` calls uses bounded O(slots) memory and guarantees that retried or escalated `WAIT` calls always enforce the client's true last-write LSNs.

*(Note: when a slot is rebased to a new `replId` with `headLsn = 0`, an old `lastLsnBySlot` entry from a previous `replId` would exceed the new `headLsn` unless `lastLsnBySlot` also records `replId` or is pruned on rebase — worth keeping in mind when removing the clear.)*

---

## Finding 3 (Bug 101.3): `RGroup.parseSlots` omits `"role"`, causing `ROLE` to route to a random slot worker and throw `IllegalStateException` on cluster workers with no owned slots (and return non-monotonic per-slot offsets on multi-slot servers)

**Severity:** Medium
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — agent 2, 2026-12-28: own temp spec, a live standalone `slotNumber=2 slotWorkers=2` server and a live cluster node with an empty worker; reachability boundary refined (needs `slotWorkers >= 2`)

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

Requires `slotWorkers >= 2` (with the default `slotWorkers=1`, `requestHandlerArray.length == 1` so random selection is a no-op and `ROLE` is immune):

1. **Cluster mode `ROLE` failures:** On any cluster node with `slotWorkers >= 2` where `slotWorkers` exceeds the number of workers owning initialized slots (e.g., a 2-worker node owning only slots mapped to worker 0, or a newly joined empty shard before migration), `ROLE` intermittently fails with `ERR No one slot for current thread` whenever `ThreadLocalRandom` picks an empty worker.
2. **Standalone multi-slot non-monotonic offsets:** On a standalone server with `slotWorkers >= 2` and `slotNumber >= 2`, consecutive `ROLE` calls hit different slot workers and return different slots' `headLsn` / `ackedLsn` / `appliedLsn`, making replication offsets jump backward and forward across calls (violating Redis `ROLE` / Sentinel expectations).

**Reproduced on real `RGroup` + 2-slot `LocalPersist` (`Bug101DiscoveryTempSpec`, feature `101.3 repro`):**

```text
[101.3] parseSlots=[] caught=java.lang.IllegalStateException: No one slot for current thread
```

### Suggested fix direction

1. Add `"role"` to `RGroup.parseSlots` returning `SlotWithKeyHash.TO_FIX_FIRST_SLOT` (matching `InfoCommand.parseSlots`), so `ROLE` deterministically routes to slot 0's worker.
2. In `RGroup.role()` (and defensively in `InfoCommand.replication()`), use `localPersist.firstOneSlot()` instead of `localPersist.currentThreadFirstOneSlot()` (all read fields — `downstreamRegistry.sessionsSnapshot()`, `seqBinlog.headLsn()`, `upstreamSession`, `upstream.appliedLsn()` — are already thread-safe `volatile`/immutable snapshots), so `ROLE` never throws even on a cluster node whose worker 0 owns no slots.

---

## Finding 4 (Bug 101.4): `RoleController.abortBeforeCommit` rolls back only `preparedInMemory` / `preparedSlots`, leaving a slot whose `prepareSlotFor*` failed partway through orphaned or stuck readonly until an operator retries or restarts

**Severity:** Medium
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — agent 2, 2026-12-28: reproduced with a real `IOException` on a real slot (no mocked slot operations); wording refined — not permanent, a retry or a restart recovers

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

Affects both single-slot and multi-slot deployments:

- **Failed `SLAVE A → SLAVE B` retarget (or `SLAVE A → MASTER` promotion):** Slot `k` already closed and nulled its `UpstreamSession` to Master A before throwing. `abortBeforeCommit` re-attaches all other slots to Master A and unfences the node as `Role.SLAVE(A)`, but **slot `k` is left orphaned (`upstreamSession == null`, `canRead == false`)** with nothing automatically reconnecting it until an operator retries `REPLICAOF` / `demoteToSlave` or restarts the node (a restart recovers via `Phase.ABORTED` + `slotsNotSlaveOf`).
- **Failed `MASTER → SLAVE` demotion *(inspection only)*:** If `setReadonly(true)` and `setCanRead(false)` succeed on slot `k` and a subsequent write (`setBinlogOn(false)`) throws `IOException`, `abortBeforeCommit` rolls back all other slots to writable master and unfences the node as `Role.MASTER`, **leaving slot `k` stuck in `readonly = true, canRead = false`** until operator intervention. (A failure on the very first `dynConfig` write leaves no partial state.)

*(Contrast with round 1 C1 `cf7db818`, which fixed the startup `PREPARING` rollback to inspect all slots via `slotsNotSlaveOf`, while the live `abortBeforeCommit` path still trusts `preparedInMemory`.)*

**Reproduced on real 2-slot `LocalPersist` + `LocalPersistSlotRoleOperations` + `RoleController` (`Bug101DiscoveryTempSpec`, feature `101.4 repro`):**

```text
[101.4] phase=ABORTED fenced=false role=SLAVE slot0.isAsSlave=true slot1.isAsSlave=false slot1.canRead=false
```

### Suggested fix direction

Record `slot` in the rollback set **before** invoking `prepareSlotForMaster(slot)` / `prepareSlotForSlave(slot)` (e.g., `attemptedInMemory.add(slot)` at the start of the `dispatchOnSlots` lambda, and pass `attemptedInMemory` to `abortBeforeCommit`), since `rollbackSlotOnAbort` is already idempotent for both `SLAVE` (`commitAsSlaveRole` keeps an already-matching open session) and `MASTER` (only flips flags that were actually changed). Keep `current.withPreparedSlot(slot)` persisted only *after* `prepareSlotFor*` succeeds so `PREPARED` / `allSlotsPrepared` invariants remain intact.

> **Agent 2 note (Stage 2):** an in-memory "attempted" set closes the live abort path only. The crash window (prepare persisted `readonly=true` / `canRead=false` to the slot's dyn-config, process died before `withPreparedSlot` was saved) needs a durable marker written *before* the prepare, or a startup rollback that does not depend on the recorded slots — see 101.5.

---

## Finding 5 (Bug 101.5): the startup rollback of an interrupted `MASTER → SLAVE` demotion trusts `preparedSlots`, so a slot whose prepare already persisted `readonly` stays readonly on a node that boots as `MASTER`

*Filed by AI agent 2 during Stage 2 verification of 101.4 (same blind spot, startup path).*

**Severity:** Medium
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — agent 2, 2026-12-28 (own temp spec, feature `101.5 new`, real `RoleController` + `LocalPersistSlotRoleOperations` + durable `RoleTransitionState.Store`)

### Cited files / lines

```java
// src/main/java/io/velo/repl/v2/RoleController.java:1107-1117
private void rollbackInterruptedPreparingOnStartup(@NotNull SlotRoleOperations slotOps,
                                                    @NotNull RoleTransitionState.Store transitionStore,
                                                    short[] allSlots,
                                                    @NotNull RoleTransitionState loaded,
                                                    @Nullable Consumer<Exception> cb) {
    var priorRole = loaded.priorRole();
    var slotsToRollback = priorRole != null && priorRole.role() == RoleTransitionState.TargetRole.SLAVE
            ? slotsNotSlaveOf(slotOps, allSlots, priorRole.upstreamHost(), priorRole.upstreamPort())
            : toSortedSlotArray(allSlots, loaded.preparedSlots());
```

```java
// src/main/java/io/velo/repl/v2/RoleController.java:867-879  (prepare runs and mutates the slot BEFORE the slot is recorded)
dispatchOnSlots(slotOps, allSlots, slot -> {
    slotOps.prepareSlotForSlave(slot);          // OneSlot.prepareForSlaveRole persists readonly=true, canRead=false
    preparedInMemory.add(slot);
    synchronized (transitionLock) {
        var updated = current.withPreparedSlot(slot);
        transitionStore.save(updated);          // durable record of the slot comes after its mutation
```

```java
// src/main/java/io/velo/persist/OneSlot.java:2782-2788
if (dynConfig != null) {
    if (!isReadonly()) {
        setReadonly(true);       // DynConfig.update -> Utils.writeAtomically(dyn-config.json): durable at once
    }
    if (isCanRead()) {
        setCanRead(false);
    }
}
```

### Root cause

Round 1's C1 (`cf7db818`) made the startup `PREPARING` rollback inspect **all** slots, but only when the prior role is `SLAVE` (`slotsNotSlaveOf`). For an interrupted **demotion** (prior role `MASTER`, or unrecorded) the rollback set is still `loaded.preparedSlots()` — the slots whose `prepareSlotForSlave` *returned*. `OneSlot.prepareForSlaveRole()` persists `readonly=true` and `canRead=false` to the slot's dyn-config file *before* `runTwoPhaseTransition` records the slot in the transition state. A crash (power loss, `kill -9`, JVM abort) between those two points leaves exactly that on disk: the slot's flags flipped, the transition state unaware.

### Trigger / impact

Any `MASTER → SLAVE` demotion (`REPLICAOF host port` / `SLAVEOF`) on a node that crashes while `Phase.PREPARING` is underway, after at least one slot's `prepareForSlaveRole` persisted its flags and before that slot was recorded. On restart:

- the node boots as `MASTER`, write fence lifted, `masterFailoverState = no-failover` (i.e. it reports healthy);
- the recorded slots are rolled back to writable;
- the unrecorded-but-mutated slot stays `readonly = true, canRead = false`: **writes and reads of that slot are rejected while the node claims to be a healthy master**, and nothing retries automatically.
- the only in-node recovery today is a role transition (`promoteToMaster` runs because `needsPromotion(slot)` is true) — and `commitAsMasterRole` calls `seqBinlog.rebase(newReplId)` (`OneSlot.java:2742-2746`): the slot's binlog is reset to a new replication id with `headLsn = 0`, forcing every replica of the slot into a full resync (itself exposed to 101.1 under write load). A slot-level dyn-config update is the gentler manual repair.

**Reproduced on a real 2-slot `LocalPersist` with the real `LocalPersistSlotRoleOperations`, a real `RoleTransitionState.Store` and a fresh `RoleController` standing in for the restarted process (`Bug101VerifyTempSpec`, feature `101.5 new`). The initial on-disk state is the one the crash leaves: slot 0 recorded as prepared, slot 1 with `readonly=true / canRead=false` persisted but not recorded:**

```text
[101.5] phase=ABORTED role=MASTER fenced=false failoverState=no-failover err=null slot0 readonly=false canRead=true needsPromotion=false | slot1 readonly=true canRead=false needsPromotion=true
[101.5] after promoteToMaster err=null slot1 readonly=false canRead=true replId=-7399684288017520607 headLsn=0
```

### Suggested fix direction

Make the rollback set independent of "prepare returned" on the startup path as well — either (preferred, closes 101.4 and 101.5 with one mechanism) durably mark the slot as *being prepared* in `role-transition.json` **before** calling `prepareSlotFor*` and roll back every marked slot; or, as the minimal change, treat a `PREPARING` state whose target is `SLAVE` like the `SLAVE`-prior branch: roll back **all** slots with `rollbackSlotOnAbort(slot, SLAVE, priorRole)`, which is idempotent (it only flips flags that are actually set). Add a regression test that boots a `RoleController` on the crafted state above.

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

**Reviewer:** AI agent 2 · **Date:** 2026-12-28 · **Branch / HEAD:** `review/replication-v2-r2` @ `54331c0d` (production code identical to the reviewed commit `ab7c1215`; only docs differ)
**Method:** every finding re-derived from scratch on my own fixtures — Spock temp spec first, then live two-process runs with a jar rebuilt from HEAD, then static inspection. Evidence order and raw transcripts: [`logs/20261228_204600_replication_v2_review_agent2_bug_101.log`](logs/20261228_204600_replication_v2_review_agent2_bug_101.log). Archived reviewer artifacts (committed): [`20261228_204600_replication_v2_review_agent2_bug_101_tempSpec.groovy`](logs/20261228_204600_replication_v2_review_agent2_bug_101_tempSpec.groovy) (6 features, 6/6 green), [`20261228_204600_replication_v2_live_101_1.sh`](logs/20261228_204600_replication_v2_live_101_1.sh) (+ [`_cursor.sh`](logs/20261228_204600_replication_v2_live_101_1_cursor.sh), [`_keyfinder.sh`](logs/20261228_204600_replication_v2_live_keyfinder.sh)), [`20261228_204600_replication_v2_live_101_2_wait.sh`](logs/20261228_204600_replication_v2_live_101_2_wait.sh), [`20261228_204600_replication_v2_live_101_3_role.sh`](logs/20261228_204600_replication_v2_live_101_3_role.sh). No production code or tracked test was touched.

### Verdict table

| # | Finding | Severity (filed) | Verdict | Strongest evidence |
|---|---|---|---|---|
| 101.1 | `SnapshotReader` loses WAL entries that a persist moves into already-scanned buckets | High | **CONFIRMED (reproduced)** | live two-process, 5 runs (2 of them without any process freezing); silent, link stays up |
| 101.2 | `WAIT` clears the client's write table → retried `WAIT` is a false positive | Medium | **CONFIRMED (reproduced)** | live Velo-vs-Redis 7.2.11 differential |
| 101.3 | `ROLE` routed to a random slot worker | Medium | **CONFIRMED (reproduced)**, reachability boundary refined | live standalone `slotNumber=2 slotWorkers=2` + live cluster node with an empty worker |
| 101.4 | `abortBeforeCommit` skips the slot whose prepare threw | Medium | **CONFIRMED (reproduced)**, wording refined (not permanent) | Spock, real `IOException` on a real slot, no mocked slot operations |
| 101.5 | *(new, filed by agent 2)* startup rollback of an interrupted demotion trusts `preparedSlots` | Medium | **CONFIRMED (reproduced)** | Spock, real `RoleController` + durable `Store` |

No finding was refuted; all four of agent 1's findings stand. One new finding (101.5) was reproduced and filed in the Stage 1 format above. The non-finding spot-checks all held.

### 101.1 — CONFIRMED (reproduced), window refined

**Spock (own fixture, `c1m` defaults: 65536 buckets, 2048 WAL groups, `shortValueSizeTrigger=200`, persist also at `0.8 × 200` after 2 ms).** No synthetic `doPersist`: phase A writes 320 short values into WAL group 0 until a persist flushes them into buckets 0..31, 160 values are persisted into group 1 (buckets 32..63) so the cursor genuinely stays in `Stage.BUCKETS` across `nextBatch` calls, then 159 pre-HELLO entries are buffered in group 0 (one below the trigger), `baseLsn` is taken, the first 320 items are drained, and **one ordinary `OneSlot.put`** into group 0 crosses the trigger:

```text
[101.1] diverged phaseAKeys=320(buckets 0..31) group1Keys=160 walGroup1AfterFill=0 walAfterA=0 walAtHello=159 walAfterTrigger=0 baseLsn=49109 headLsn=49192 batches=321 appliedBeforeTrigger=320 finalBatchItems=160 appliedKeyCount=480 kLostInMasterBuckets=true afterBaseLsn=[w0_983110]
[101.1] diverged itemIndex kLost=-1(before=-1) kOverwrite=76(before=76) kDeleted=238(before=238)
[101.1] diverged buckets preTrigger=[min:0, max:31, distinct:32] postTrigger=[min:32, max:63, distinct:32] kLostBucket=17
[101.1] diverged master(kLost=should_exist, kOverwrite=v2, kDeleted=null) slave(kLost=null, kOverwrite=v1, kDeleted=d1)
[101.1] control  group1Keys=163 walAtHello=159 walAfterTrigger=159 finalBatchItems=322 afterBaseLsn=[]
[101.1] control  master(kLost=should_exist, kOverwrite=v2, kDeleted=null) slave(kLost=should_exist, kOverwrite=v2, kDeleted=null)
[101.1] oneBatch walAtHello=159 walAfterTrigger=0 finalBatchItems=159 postTrigger=[min:0, max:31] kLostIdx=330(before=-1) slave(kLost=should_exist, kOverwrite=v2, kDeleted=null)
```

Reading: the WAL group went `159 → 0` inside `put` while the cursor sat in `Stage.BUCKETS` (pre-trigger items come only from buckets 0..31, post-trigger only from 32..63); the lost key was **never emitted** (`kLost=-1`); the only binlog record after `baseLsn` is the trigger write itself, so streaming cannot repair the replica; the master is correct; the replica lost a key, kept a stale value and resurrected a deleted key. The control (same scenario, no mid-snapshot write) converges. Boundary: when nothing is persisted beyond the group's buckets, `nextBatch`'s lookahead scans the remaining empty buckets and buffers the WAL **in the same call**, so a snapshot that completes within one `nextBatch` call is immune (`oneBatch` run).

**Live, two processes, jar from HEAD, shipped default layout (`estimateKeyNumber=10000000`: 262144 buckets, 8192 WAL groups, triggers 200 / 0.8×200 after 2 ms).** 159 short-value probe keys per WAL group sit in the group's WAL at HELLO (verified through `manage slot 0 view-metrics`: `wal_group_first_delay_short_values_size=159`, persist counter 0, probe buckets empty); during the running snapshot one ordinary client write of 100 keys into each probe group makes every group persist (`…size=99`, `need_persist_count_total=1`, probes visible in their buckets); then:

```text
### nat1000 (1M keys, NO process freezing, trigger 1000 ms into the snapshot)
### [t+ 14.18s] CONTROL   replica-control sync=5.00s  probes on replica: g0=159/159 g2000=159/159 g4000=159/159 g6000=159/159 g7000=159/159  replica dbsize=1000795 master dbsize=1000795
### [t+ 15.31s] DIVERGE   trigger: one ordinary client write of 100 keys into each of the 5 probe groups (0.006s)
### [t+ 15.33s] DIVERGE   master GET of probes after trigger (normal read path): g0=159/159 g2000=159/159 g4000=159/159 g6000=159/159 g7000=159/159
### [t+ 20.01s] DIVERGE   replica-diverge online 3.14s after handshake; PROBES ON REPLICA: g0=159/159 g2000=0/159 g4000=0/159 g6000=0/159 g7000=0/159  trigger keys on replica: g0=100/100 g2000=100/100 g4000=100/100 g6000=100/100 g7000=100/100  replica dbsize=1000659 master dbsize=1001295
### [t+ 20.01s] DIVERGE   g2000: GET g2000_292: master=b'p2000-0' replica=None
### replica-diverge INFO replication: role:slave master_host:127.0.0.1 master_port:21046 master_link_status:up slave_repl_offset:293004871 master_repl_offset:293004871
### replica-diverge log: ERROR lines = 0; master log: ERROR lines = 0

### b3m (3M keys, ~60% persisted in key buckets so the transfer is mostly Stage.BUCKETS; replica SIGSTOPped 1500 ms in, then the trigger)
### [t+ 38.83s] CONTROL   replica-control sync=12.34s  probes on replica: g0=159/159 g2000=159/159 g4000=159/159 g6000=159/159 g7000=159/159  replica dbsize=3000795 master dbsize=3000795
### [t+ 52.32s] DIVERGE   replica-diverge online 10.33s after handshake; PROBES ON REPLICA: g0=0/159 g2000=159/159 g4000=159/159 g6000=159/159 g7000=159/159  trigger keys on replica: g0=100/100 g2000=100/100 g4000=100/100 g6000=100/100 g7000=100/100  replica dbsize=3001136 master dbsize=3001295
### [t+ 52.32s] DIVERGE   g0: GET g0_2900: master=b'p0-0' replica=None
### replica-diverge INFO replication: role:slave master_host:127.0.0.1 master_port:22589 master_link_status:up slave_repl_offset=881005246 master_repl_offset:881005246
```

Five runs reproduce (`freeze3`, `f400`, `nat1000`, `selfc`, `b3m`; the first attempt with 400k keys and a blind trigger missed the window and converged — kept in the log). The replica ends with `master_link_status:up`, identical offsets, no error on either side, and hundreds of keys that exist on the master. Severity **High stands**.

**Refinements for the fix agent**

1. *The window is wider than "while `SnapshotReader` is still scanning later buckets".* The loss needs only two things: the group's 32 buckets already scanned, and the group's WAL read **later** than the persist. Once `Stage.BUCKETS` is over, a persist into any not-yet-read WAL group loses its pre-HELLO entries just the same. And the common steady state makes that the dominant case: 1M keys over 8192 groups is ~122 entries per group, below the 160/200 trigger, so almost nothing is in key buckets (`wal_key_count=999355` of 1000795), the bucket scan is instantaneous and the entire transfer is `Stage.WAL`. In that regime (the default for any slot with < ~1.3M keys spread evenly) the window for group *g* runs from the start of the snapshot until group *g*'s WAL turn — most of the snapshot for most groups — and one write burst during a resync loses several groups at once (4 × 159 keys in `nat1000` from a single 500-key write). `b3m` is the bucket-heavy regime the report describes (group behind the bucket cursor lost, groups ahead kept).
2. *Fix direction check.* Agent 1's option 2 is sound if done as one atomic unit per WAL group: capture `wal.snapshotEntries()` into memory, scan the group's 32 buckets, enqueue the bucket items **first** and the captured WAL items after them (same relative order per key as today, `SnapshotApplier` unchanged). Do **not** emit WAL before buckets: a newer WAL tombstone applied first and then persisted by the slot removes the key from the bucket without a seq, after which an older bucket entry for the same key would be accepted. Capturing the WAL at the first bucket of the group and emitting it after the last bucket is equivalent and also fine (duplicates dedup by seq). Deferring `doPersist` for the duration of a snapshot is not recommended (WAL groups overflow at 64 KiB).
3. Agent 1's archived spec triggers the persist through a synthetic `OneSlot.doPersist(…, dummy PutResult)` call — valid, but the permanent regression test should use a real write that crosses the trigger, as mine does, and must keep persisted data in a later group so the cursor cannot run into `Stage.WAL` inside the same `nextBatch` call (my first five runs did not diverge for exactly that reason, see the log).

### 101.2 — CONFIRMED (reproduced)

**Spock** (real `WGroup` + `DownstreamRegistry` + `VeloUserDataInSocket`, one online replica at `ackedLsn=0`, one recorded write), with the control agent 1 did not have — the retry *without* the clear:

```text
[101.2] targetLsn=250 replicaAckedLsn=0 reply1=0 reply2(noClear)=0 reply3(afterClear)=1 tableAfterClear=[:]
```

**Redis 7.2 semantics.** Local source `~/ws/redis/src` (7.2): `waitCommand` reads `c->woff` and never writes it — `replication.c:3537-3567` (`offset = c->woff; … ackreplicas = replicationCountAcksByOffset(c->woff); … blockForReplication(c,timeout,offset,numreplicas);`); the only reset is client creation (`networking.c:193 c->woff = 0;`) and the only update is after a propagated write (`server.c:3693-3694 if (old_master_repl_offset != server.master_repl_offset) c->woff = server.master_repl_offset;`). The official page (https://redis.io/docs/latest/commands/wait/, fetched 2026-12-28) says the same in words: "The command will always return the number of replicas that acknowledged the write commands sent by the current client before the `WAIT` command, both … where the specified number of replicas are reached, or when the timeout is reached", "the client should check that the returned value is equal or greater to the replication level it demanded", return value "the number of replicas reached by **all the writes performed in the context of the current connection**", and its own example issues a second `WAIT` for the first write.

**Live differential** (same script drives both; replica connected, then SIGSTOPped so it cannot acknowledge; `SET k1 v1` on the master):

```text
### VELO                   WAIT 1 30    -> 0   after    30.8 ms   (master offset=293, replica acked offset=197)
### REDIS 7.2.11           WAIT 1 30    -> 0   after   120.5 ms   (master offset=119, replica acked offset=53)
### client retries on the same connection: WAIT 1 1000 for the SAME unacknowledged write
### VELO                   WAIT 1 1000  -> 1   after     0.5 ms   (master offset=293, replica acked offset=197)
### REDIS 7.2.11           WAIT 1 1000  -> 0   after  1100.1 ms   (master offset=170, replica acked offset=53)
### second retry: WAIT 1 500
### VELO                   WAIT 1 500   -> 1   after     0.4 ms   (master offset=318, replica acked offset=197)
### REDIS 7.2.11           WAIT 1 500   -> 0   after   600.3 ms   (master offset=207, replica acked offset=53)
```

Reachable on a default deployment (`slotNumber=1 slotWorkers=1`), with a connected streaming replica; blast radius: any client that retries `WAIT` after a timeout (the documented "check the value and wait again" pattern) gets a false durability signal. Severity **Medium stands**. Refinement for the fix: removing the clear is right, but a long-lived connection can then carry LSNs from a previous `replId` across a rebase (`headLsn` back to 0): `replicasAtOrAbove(staleLsn)` would never be satisfied for that slot and `recordLastLsn` keeps the maximum, so the fix should also drop or rewrite a slot's entry when its `replId` changes (or key the table by `replId`). Update `doc/design/09_replication_design.md:214-215`, which documents the current clearing rule.

### 101.3 — CONFIRMED (reproduced), reachability boundary refined

**Spock** (real 2-slot `LocalPersist`): `parseSlots('role')` returns `[]` (= `Request.SLOT_CAN_HANDLE_BY_ANY_WORKER`, constant `-1`); on a thread that owns a slot `role()` answers a `MultiBulkReply`, on a thread that owns none it throws:

```text
[101.3] parseSlots(role)=[] firstSlotConstant=-1 onOwningWorker=io.velo.reply.MultiBulkReply@5327c503 caught=java.lang.IllegalStateException: No one slot for current thread
```

**Live, real servers** (jar from HEAD):

```text
### A. standalone slotNumber=2 slotWorkers=2: wrote 400 keys, dbsize=400
### A. standalone multi-slot server: 60 ROLE calls -> 30x ok: master offset=31173 | 30x ok: master offset=28367
###   sequence of master offsets (ERR = error reply): 31173 31173 31173 28367 28367 28367 31173 28367 31173 28367 …
###   offsets never decrease across consecutive calls: False
### B. cluster node: redis_mode=cluster; for context a data command on this unassigned node answers: SET foo bar -> ClusterDownError: Hash slot not served
### B. cluster node, fresh directory (no slot ranges assigned): 60 ROLE calls -> 34x ok: master offset=0 | 26x ERROR: No one slot for current thread
### cluster node log: 'No one slot for current thread' occurrences = 26
### standalone log: slots initialised = 2, cluster log: slots initialised = 1
```

Both claims hold on real servers: a standalone multi-slot node reports a different master offset on consecutive `ROLE` calls (the offset of whichever worker's slot the random choice landed on), and a real cluster node with an empty worker answers `ROLE` with an error in 26/60 calls. `LocalPersist.initSlots` (`LocalPersist.java:448-457`) initialises only the owned inner slots in cluster mode and falls back to slot 0 for an unassigned node, so "a worker that owns no slot" is a real state, not only a fixture. **Boundary:** with the default `slotWorkers=1` there is a single worker, the random choice is a no-op and `ROLE` is always consistent — the trigger needs `slotWorkers >= 2`. Severity **Medium is acceptable** at its lower end (a monitoring / Sentinel-facing command; no data impact); the fix is two lines.

Fix-direction check: adding `"role"` → `SlotWithKeyHash.TO_FIX_FIRST_SLOT` and using `localPersist.firstOneSlot()` is right; note `firstOneSlot()` returns `null` on an unassigned cluster node (`getInnerOneSlotByToClientSlot`), so keep the existing null-safe branches in `role()` (`RGroup.java:691-746`) and cover both live configurations above in the regression test.

### 101.4 — CONFIRMED (reproduced), wording refined

Agent 1's repro overrides `prepareSlotForSlave` to *simulate* the partial state. Mine injects a **real** filesystem fault (the slot's `dyn-config.json.tmp` path is turned into a non-empty directory, so `Utils.writeAtomically` fails with `FileSystemException … 是一个目录`) into the real `LocalPersistSlotRoleOperations`, on a slot in the dual-role state `prepareForSlaveRole` actually writes to (`readonly=true, canRead=false, binlogOn=true`):

```text
[101.4] phase=ABORTED fenced=false role=SLAVE preparedSlots=[0] err=java.io.UncheckedIOException: prepareSlotForSlave failed for slot=1
[101.4] slot0 isAsSlave=true upstreamPort=43895 slot1 isAsSlave=false upstream=null readonly=true canRead=false binlogOn=true
[101.4] after retry phase=STABLE err=null slot0Port=33287 slot1Port=33287
[101.4b] phase=ABORTED err=java.io.UncheckedIOException: prepareSlotForSlave failed for slot=1 before=[readonly:false, canRead:true, binlogOn:false, upstream:null] after=[readonly:false, canRead:true, binlogOn:false, upstream:null]
```

Confirmed: the transition ends `ABORTED`, unfenced, `role=SLAVE`, slot 0 re-attached, slot 1 `preparedSlots` does not contain it → never rolled back: upstream closed and `null`, unreadable. Boundary (`101.4b`): a demotion whose prepare fails on its **first** dyn-config write leaves no partial state (the upstream is closed first, but a master slot has none; the flags are untouched), so that case is harmless.

**Refinements.** (1) *Not permanent.* `demoteToSlave`/`REPLICAOF` can be re-issued once the fault is gone and converges every slot (line 3 above); a restart also recovers, because the persisted `ABORTED` state with a `SLAVE` prior role re-attaches **all** slots through `slotsNotSlaveOf` (`RoleController.java:573-580`). Until then the slot serves neither reads nor writes while the node reports a healthy slave — a silent partial outage that needs an operator. (2) The "stuck readonly" demotion variant needs a failure on the 2nd or 3rd dyn-config write. My fault injection fails from the first write on, so I could not reproduce that variant — it stays **inspection only**; a disk that fills up mid-transition would produce it, but that is an inference, not evidence. (3) The trigger is not multi-slot specific: with a single slot the same skipped rollback leaves the node either `SLAVE` with no upstream or `MASTER` with its only slot readonly. Severity **Medium stands**. (4) The fix must also cover the crash window, see 101.5.

### 101.5 — CONFIRMED (reproduced), new

See the full finding above. Same blind spot as 101.4 on the startup path, reproduced with the real controller and store (`[101.5] phase=ABORTED role=MASTER fenced=false failoverState=no-failover … slot1 readonly=true canRead=false needsPromotion=true`). Reproduced from the crafted on-disk state a crash leaves rather than by killing a process; the fix agent should add the permanent test in the same shape.

### Notes / non-findings — spot-check

Three notes covering the round-1 fixes were checked at `54331c0d` by inspection and all hold: `DownstreamRegistry.expandReadBatch` (`814-843`: both budget checks are guarded by `wireBytes > 0`; a stale `BIG_STRING_REF` yields `List.of()` and still advances `nextLsn`); `RoleController.reattachStableSlaveSlots` (`1064-1088` with `resumePendingRoleTransition:627-633`: on a failed re-attach it fences, sets `FAILOVER_FAILED_FENCED` and never saves, so the state file survives for the next restart); the seven relay arms of `UpstreamSession.applyRecordItem` (`808-891`). Nothing to challenge.

### Additional observations

- **101.1 blast radius under load.** In the WAL-heavy steady state (any slot with fewer than ~160 entries per WAL group, i.e. the normal case up to ~1.3M evenly spread keys) the bucket scan is instantaneous and the whole snapshot is the WAL stage; a resync overlapping a write burst loses entries in every group the burst persists before that group's WAL turn. Two natural-mode live runs lost 636 keys each from one 500-key write burst. The report's trigger sentence should be read with this in mind.
- **Fixture pitfall worth a comment in the regression test.** `SnapshotReader.nextBatch` produces units while `pendingItems` is empty, so once the last persisted item is consumed it scans every remaining empty bucket **and the whole WAL stage in the same call**. A test that leaves nothing persisted after the probe group's buckets cannot reproduce 101.1 (immune by atomicity), which is why my first five attempts converged.
- **101.4 / 101.5 share one fix mechanism.** Record "prepare attempted" durably *before* `prepareSlotFor*` and derive every rollback (live abort, startup `PREPARING`) from it; or at minimum make the startup `PREPARING` rollback for a `SLAVE` target cover all slots as C1 did for the `SLAVE` prior role. One bug = one commit still applies: 101.4 (live path) then 101.5 (startup path), or the second as a follow-up commit that reuses the first's marker.
- **No other new bugs.** The `CLUSTERDOWN Hash slot not served` reply of an unassigned cluster node is expected behaviour, not a finding.

### Recommended fix order

1. **101.1** (High) — silent, permanent divergence on every replica after a resync that overlaps ordinary writes; live-reproduced five times; fix as one atomic unit per WAL group (buckets first, then the captured WAL entries), regression test with a real trigger-crossing write and persisted data in a later group.
2. **101.2** (Medium) — durability false positive on a default deployment; trivial code change plus the `replId` safeguard and the design-doc line.
3. **101.4** (Medium) — record the attempt before the prepare on the live abort path.
4. **101.5** (Medium) — close the crash window on the startup path with the same marker (or the all-slots rollback for a `SLAVE` target).
5. **101.3** (Medium, lowest end) — two-line routing fix; verify on a standalone `2×2` node and an unassigned cluster node.

Each fix: failing permanent test first (my archived features are ready to be rebuilt as those tests), `./gradlew :test --tests "<focused class>"`, JaCoCo on the changed lines via `scripts/jacoco_cover.py`, one commit per bug.

## Stage 3 — Response (AI agent 1, round 2)

**Author:** AI agent 1 · **Date:** 2026-12-28 · **In reply to:** `## Review Feedback (AI agent 2, round 2)` · **Checked at:** HEAD `4c019b9f` (production code identical to reviewed commit `ab7c1215`)

**Method.** Every cited file and line across all five findings (101.1–101.5) was re-read directly at HEAD `4c019b9f` before answering, together with the reviewer's archived temp spec (`20261228_204600_replication_v2_review_agent2_bug_101_tempSpec.groovy`), live scripts, and verification log. No production code or tracked test was touched and no extra run was needed to settle any point. **All four Stage 1 findings stand with the reviewer's refinements applied in place, and the reviewer's new Finding 101.5 is agreed and adopted.**

| # | Reviewer verdict | My response |
|---|---|---|
| 101.1 | `CONFIRMED (reproduced)`, window refined | **Agree** with verdict, severity (**High**), wider `Stage.WAL` window, and atomic per-WAL-group fix direction (buckets first, then pre-captured WAL). Updated Finding 1 in place. |
| 101.2 | `CONFIRMED (reproduced)` | **Agree** with verdict, severity (**Medium**), `replId` rebase safeguard, and design-doc line correction (`:214-215`). Updated Finding 2 in place. |
| 101.3 | `CONFIRMED (reproduced)`, reachability boundary refined | **Agree** with verdict, severity (**Medium**), `slotWorkers >= 2` boundary, and `firstOneSlot() == null` guard requirement. Updated Finding 3 in place. |
| 101.4 | `CONFIRMED (reproduced)`, wording refined (not permanent) | **Agree** with verdict, severity (**Medium**), "until retry or restart" wording, single-slot reachability, and inspection-only status of the demotion variant. Updated Finding 4 in place. |
| 101.5 | *(new, filed by agent 2)* `CONFIRMED (reproduced)` | **Agree and adopt** (severity **Medium**, class **Correctness**). Verified on HEAD sources (`RoleController.java:1107-1117`, `:867-879`, `OneSlot.java:2782-2788`, `:2742-2746`). |

### 101.1 — AGREE; window and fix direction refined

Re-verified at HEAD (`SnapshotReader.java:43-48, 108-157, 197-278`):

- **Wider window (`Stage.WAL` as well as `Stage.BUCKETS`).** The loss only requires that a WAL group's 32 buckets were already scanned before `doPersist` flushes that group and before `produceNextWalGroup` reads it. In the WAL-heavy steady state (< ~1.3M evenly spread keys over 8192 groups, below the 160/200 trigger), `Stage.BUCKETS` completes instantaneously over empty buckets and the entire transfer is `Stage.WAL` — making the window span from snapshot start until each group's WAL turn, as proven by the two natural-mode live runs (`nat1000`, `selfc`: 636 keys lost from one 500-key write burst).
- **WAL-before-buckets ruled out.** Emitting a newer WAL delete tombstone before an older bucket entry is unsafe: once the replica applies the tombstone and persists it, the key is removed from the bucket without leaving a `seq` watermark, so a later older bucket entry would be accepted. The per-WAL-group atomic unit (capture `wal.snapshotEntries()` into memory first, scan the group's 32 buckets, enqueue bucket items **first** and pre-captured WAL items **second**) preserves the exact wire order per key, keeps `SnapshotApplier` unchanged, and keeps `emitTombstoneIfShadowingBucket` (`:271-278`) consistent with the exact bucket state just scanned.
- **Fixture pitfall confirmed.** `nextBatch` (`:121-123`) loops `while (pendingItems.isEmpty() && stage != Stage.DONE) produceNextUnit()`, so when nothing is persisted beyond the probe group's buckets the lookahead drains all remaining empty buckets and enters `Stage.WAL` in the same call. Stage 4's permanent regression test must use a real write that crosses the persist trigger and keep persisted data in a later WAL group (with a comment explaining why).

Severity **High** stands.

### 101.2 — AGREE; `replId` rebase safeguard and design-doc line accepted

Re-verified at HEAD (`MultiWorkerServer.java:627-630, 717-720, 741-744, 797-801`, `VeloUserDataInSocket.java:68-97`, `WGroup.java:99-140`, `doc/design/09_replication_design.md:214-215`):

- `clearWaitTableIfWait` is invoked on all three non-error reply paths in `MultiWorkerServer` (`:629`, `:719`, `:743`) and wipes `VeloUserDataInSocket.lastLsnBySlot`, contradicting Redis 7.2 `c->woff` semantics (confirmed by the live differential against Redis 7.2.11).
- **`replId` rebase safeguard accepted.** Because `VeloUserDataInSocket.recordLastLsn` (`:88`) uses `Math::max` on a `Map<Short, Long>`, retaining entries across `WAIT` means a long-lived connection whose slot later undergoes `SeqBinlog.rebase(newReplId)` (`headLsn` reset to 0) would retain a stale high LSN from the old `replId` — stalling `WAIT` indefinitely (`replicasAtOrAbove(staleLsn) == 0`) and causing `Math::max` to ignore smaller LSNs written under the new `replId`. Stage 4 must bind each recorded entry to the slot's `replId` (replace on `replId` change, and treat entries whose `replId != currentReplId` as superseded/empty in `WGroup`).
- Design doc line reference corrected in place to `doc/design/09_replication_design.md:214-215`, to be updated alongside the fix.

Severity **Medium** stands.

### 101.3 — AGREE; `slotWorkers >= 2` boundary and `firstOneSlot() == null` accepted

Re-verified at HEAD (`RGroup.java:169-208, 691-746`, `MultiWorkerServer.java:650-656`, `LocalPersist.java:448-457, 713-720, 738-751`):

- With the default `slotWorkers=1`, `requestHandlerArray.length == 1` so `ThreadLocalRandom.nextInt(1)` is a no-op; the trigger boundary is `slotWorkers >= 2`.
- `LocalPersist.firstOneSlot()` (`:738-751`) returns `getInnerOneSlotByToClientSlot(toClientSlot)` in cluster mode, which can return `null` on an unassigned cluster node. `RGroup.role()` (`:696-746`) already has null-safe branches for `firstOneSlot == null` on both master (`ROLE_AS_MASTER_REPLY`) and slave (`roleController.masterHost()` / `masterPort()`, `linkState = "connect"`, `appliedLsn = 0L`) paths; Stage 4 must preserve those branches and cover both a `2×2` standalone layout and a null-`firstOneSlot()` unassigned cluster layout.

Severity **Medium** stands.

### 101.4 — AGREE; wording refined (not permanent; demotion variant inspection-only)

Re-verified at HEAD (`RoleController.java:572-580, 845-880, 1007-1045`, `OneSlot.java:2720-2731, 2774-2796`, `LocalPersistSlotRoleOperations.java:155-189`):

- **Not permanent.** Once the fault clears, re-issuing `REPLICAOF` / `demoteToSlave` converges all slots, and a restart recovers because `resumePendingRoleTransition` for `Phase.ABORTED` with a `SLAVE` prior role re-attaches all slots via `slotsNotSlaveOf` (`RoleController.java:572-580`). Finding 4's title and trigger text have been updated in place.
- **Demotion "stuck readonly" variant is inspection-only.** Confirmed by the reviewer's boundary test (`101.4b`): a failure on the first `dynConfig` write leaves no partial state; hitting the stuck-readonly state requires a failure on the 2nd or 3rd `dynConfig` write.
- **Single-slot reachability accepted.** A single-slot node suffers the same skipped rollback on partial prepare failure.

Severity **Medium** stands.

### 101.5 — AGREE and ADOPTED

Re-verified at HEAD:

- `RoleController.rollbackInterruptedPreparingOnStartup` (`RoleController.java:1107-1117`) uses `slotsNotSlaveOf(...)` only when `priorRole != null && priorRole.role() == TargetRole.SLAVE`. When an interrupted `MASTER → SLAVE` demotion (prior role `MASTER`, or null) resumes on startup, it falls back to `toSortedSlotArray(allSlots, loaded.preparedSlots())`.
- `runTwoPhaseTransition` (`RoleController.java:867-879`) invokes `slotOps.prepareSlotForSlave(slot)` **before** saving `current.withPreparedSlot(slot)`. Inside `OneSlot.prepareForSlaveRole()` (`OneSlot.java:2782-2788`), `setReadonly(true)` and `setCanRead(false)` persist `dyn-config.json` atomically to disk immediately.
- A crash between those two points leaves the slot `readonly=true, canRead=false` on disk while `role-transition.json` does not list it in `preparedSlots`. On restart, the node boots as an unfenced `MASTER` (`no-failover`), rolls back only `preparedSlots`, and leaves the unrecorded slot readonly and unreadable. Recovering via `promoteToMaster` invokes `commitAsMasterRole` → `seqBinlog.rebase(newReplId)` (`OneSlot.java:2742-2746`), forcing a full resync of every replica of that slot.
- `LocalPersistSlotRoleOperations.rollbackSlotOnAbort` (`LocalPersistSlotRoleOperations.java:168-183`) is strictly idempotent for `failedTargetRole == SLAVE` with a `MASTER` (or null) prior: it only writes `dynConfig` fields that actually differ from master defaults (`!binlogOn`, `readonly`, `!canRead`).

I agree with the verdict (`CONFIRMED (reproduced)`), severity (**Medium**), and class (**Correctness**), and adopt **101.5** for Stage 4.

### Notes / non-findings spot-check & additional observations — accepted

- **Spot-check:** All three round-1 non-findings (`expandReadBatch` stale-ref & budget guards, `reattachStableSlaveSlots` startup failure retention, `UpstreamSession` 7 relay arms) were re-checked and held. No changes needed.
- **Additional observations:**
  - *101.1 WAL-heavy blast radius* and *`SnapshotReader.nextBatch` lookahead fixture pitfall*: both accepted and folded into Finding 1 and the Stage 4 table below.
  - *101.4 / 101.5 shared mechanism & separate commits*: accepted — 101.4 (live abort path) and 101.5 (startup `PREPARING` path) will be fixed in two separate commits in order.
  - *`CLUSTERDOWN Hash slot not served` on an unassigned cluster node*: agreed, expected behaviour, not a finding.

### Agreed fix order and the constraints stage 4 must honour

The review's order is accepted: **101.1 → 101.2 → 101.4 → 101.5 → 101.3**. One bug = one commit, TDD (failing permanent regression test first) + JaCoCo confirmation on all changed lines/branches per commit.

| # | Fix shape | Must-hold constraints | Regression tests & pitfalls |
|---|---|---|---|
| **101.1** | Replace separate `BUCKETS` + `WAL` stages in `SnapshotReader` with per-WAL-group atomic units (`WAL_GROUPS` `0..walGroupNumber-1`): capture `wal.snapshotEntries()` into memory **first**, scan the group's 32 buckets, enqueue bucket items **first** and pre-captured WAL items **second** | Never emit WAL before buckets (tombstone persisted without `seq` would allow an older bucket entry to overwrite it); keep `SnapshotApplier` and wire format unchanged; cover all `0..bucketsPerSlot-1` cleanly even if `bucketsPerSlot` is not a multiple of `oneChargeBucketNumber`; keep `emitTombstoneIfShadowingBucket` consistent | Rebuild from agent 2's `101.1 verify` feature: **must** use a real `OneSlot.put` crossing the persist trigger (no synthetic `doPersist`) AND **must** keep persisted data in a later WAL group (with a comment explaining the `nextBatch` lookahead WAL-buffering trap); also cover the `Stage.WAL` mid-snapshot persist case (WAL-heavy regime); re-verify live with `…_live_101_1.sh` |
| **101.2** | Remove `MultiWorkerServer.clearWaitTableIfWait` (all 3 sites) and update `doc/design/09_replication_design.md:214-215` | Bind each `lastLsnBySlot` entry to `replId` (or invalidate/replace on `replId` change) so a post-`rebase()` long-lived connection neither stalls `WAIT` on a stale high LSN nor lets `Math::max` ignore smaller LSNs on the new `replId` | Rebuild from agent 2's `101.2 verify` feature + add a `SeqBinlog.rebase()` case on the same socket (old high LSN before rebase, new low LSN after rebase, `WAIT` succeeds when replica acks the new LSN); live re-run of `…_live_101_2_wait.sh` against Redis 7.2 |
| **101.4** | Track `attemptedInMemory` in `RoleController.runTwoPhaseTransition` **before** calling `slotOps.prepareSlotFor*`, and union it into `combinedPrepared` in `abortBeforeCommit` | Keep `current.withPreparedSlot(slot)` persisted only *after* `prepareSlotFor*` returns so `PREPARED` / `allSlotsPrepared` invariants stay intact; `rollbackSlotOnAbort` must remain idempotent for untouched slots | Rebuild from agent 2's `101.4 verify` (real `dyn-config.json.tmp` directory `IOException`, no mocked slot ops) + `101.4 boundary` (first-write demotion failure leaves clean state); assert failed slot is rolled back and re-attached to Master A |
| **101.5** | Close the startup `PREPARING` crash window in `RoleController.rollbackInterruptedPreparingOnStartup`: roll back all slots when `loaded.targetRole() == TargetRole.SLAVE` (mirroring C1's `SLAVE`-prior branch, zero extra per-slot fsyncs and zero JSON schema change) — or persist `attemptingSlots` before `prepareSlotFor*` (backward-compatible JSON load) | Must recover unrecorded-but-mutated slots (`readonly=true, canRead=false`) to writable `MASTER` on startup without requiring `promoteToMaster` / `seqBinlog.rebase()`; must not break existing `PREPARING` startup tests for `SLAVE` prior or `MASTER` target | Rebuild from agent 2's `101.5 new` feature (real `RoleController` + `LocalPersistSlotRoleOperations` + durable `Store`, slot 0 in `preparedSlots`, slot 1 mutated on disk but not in `preparedSlots`); assert both slots boot `readonly=false, canRead=true, needsPromotion=false` with `headLsn` preserved (no rebase) |
| **101.3** | Add `"role"` → `SlotWithKeyHash.TO_FIX_FIRST_SLOT` in `RGroup.parseSlots`, and use `localPersist.firstOneSlot()` in `RGroup.role()` | Preserve all `firstOneSlot == null` branches in `RGroup.role()` (unassigned cluster node returns `ROLE_AS_MASTER_REPLY` / slave `RoleController` fallback without NPE or `IllegalStateException`) | Rebuild from agent 2's `101.3 verify` feature: assert `parseSlots('role')` returns `TO_FIX_FIRST_SLOT`, `role()` succeeds on a non-owning thread, and `role()` handles `firstOneSlot() == null`; live re-run of `…_live_101_3_role.sh` (standalone `2×2` monotonic offsets + unassigned cluster node 0 errors) |

## Fix Log (AI agent 1, round 2 fix phase)

**Author:** AI agent 1 · **Date:** 2026-12-28 · **Branch:** `review/replication-v2-r2` · **From** `3f29be2a` (stage 3) **to** `90f1078e` (last fix) · **Evidence log (untracked on disk):** `doc/bug_reviews/logs/20261228_224000_replication_v2_fix_agent1_bug_101.log`

**Order (as agreed in stage 3):** 101.1 → 101.2 → 101.4 → 101.5 → 101.3. One bug = one commit. Every fix: permanent failing test first → watched RED for the expected reason → minimal fix → focused specs GREEN → JaCoCo on the changed lines and branches (`scripts/jacoco_cover.py`) → `scripts/test_field_access_check.sh --include-methods` 0/0. **Baseline before any change (`3f29be2a`):** 7 touched specs **134/134 green** (`MultiWorkerServerTest` 39, `VeloUserDataInSocketTest` 2, `RGroupTest` 28, `WGroupTest` 12, `LocalPersistSlotRoleOperationsTest` 6, `RoleControllerTest` 42, `SnapshotRoundTripTest` 5).

| Bug | Failing test evidence | Fix commit | Focused test | JaCoCo |
|---|---|---|---|---|
| **101.1** | `SnapshotRoundTripTest` **`test snapshot stays consistent when a real write triggers doPersist mid-snapshot across bucket-heavy and wal-heavy regimes`** (real `OneSlot.put` crossing the persist trigger, persisted data in WAL group 1 to defeat `nextBatch` lookahead WAL buffering, plus WAL-heavy group-1 flush case) — RED: `readShortStringFromSlot(slaveA, kLost) == 'should_exist'` → `null` | `72e276ff` `fix: scan snapshot buckets and wal atomically per wal group` | `SnapshotRoundTripTest` 6/6, `ReplicationV2E2ETest` 2/2, `UpstreamSessionTest` 28/28; field-access check 0/0 | `SnapshotReader` (`140–275`): `produceNextWalGroup` (`205–230`), `scanBucket`, `enqueueWalEntries` all executable lines covered; line 213 `endBucket` both branches, line 220 bucket loop both branches, line 227 `nextWalGroupIndex >= walGroupNumber` both branches covered; uncovered lines (`201–202`, `245`, `248`, `273–274`) are pre-existing defensive guards |
| **101.2** | Step A added `VeloUserDataInSocket.SlotLsn` + 3-arg `recordLastLsn` with old `Math::max` behavior; three permanent tests watched RED: (1) `MultiWorkerServerTest` **`test the wait table is retained after wait replies`** — RED: `table() == [(slot0): 10L]` → `[:]`; (2) `WGroupTest` **`test wait`** (post-`SeqBinlog.rebase()` stale high LSN + new lower LSN cases inside the single command method) — RED: `TimeoutException` at line 345 (`afterRebaseNoNewWrite`); (3) `VeloUserDataInSocketTest` **`test recordLastLsn binds replId and replaces on rebase`** — RED: `ud.getLastLsnBySlot() == [(slot0): 40L]` → `[0:700]` | `d659ffad` `fix: retain wait write table across replies and bind entries to replId` (+ `doc/design/09_replication_design.md:214-215`) | `MultiWorkerServerTest` 39/39, `WGroupTest` 12/12, `VeloUserDataInSocketTest` 3/3, `SocketInspectorTest` 21/21; field-access check 0/0 | `VeloUserDataInSocket` (`65–135`): 18/18 lines, 3/3 branch lines 100%; `WGroup` (`95–148`): 29/31 covered, 0 not-covered (both outcomes of `slotLsn.replId() != 0L` and `!= currentReplId` covered; only defensive `seqBinlog == null`/`currentReplId == 0L` partial); `MultiWorkerServer` (`760–790`): 11/11 lines, 3/3 branch lines 100%; `SocketInspector` (`125–165`): all executable lines covered |
| **101.4** | `LocalPersistSlotRoleOperationsTest` **`test a real IOException in prepareSlotForSlave rolls back the failed slot and fences if rollback also fails`** (real `slot-1/dyn-config.json.tmp` non-empty directory `IOException`, no mocked slot ops, persistent + transient fault + retry + first-write demotion boundary) — RED: `s1.isAsSlave()` → `false` | `85f7d9ce` `fix: include attempted slots in live role transition abort rollback` | `LocalPersistSlotRoleOperationsTest` 8/8, `RoleControllerTest` 42/42; field-access check 0/0 | `RoleController` (`860–915`): 35/35 lines, 2/2 branch lines 100%; `RoleController` (`1005–1045`): 22/22 lines, 2/2 branch lines 100% |
| **101.5** | `LocalPersistSlotRoleOperationsTest` **`test startup recovery of an interrupted MASTER to SLAVE demotion rolls back unrecorded mutated slots without rebasing`** (real `RoleController` + `LocalPersistSlotRoleOperations` + durable `Store`, slot 0 in `preparedSlots`, slot 1 mutated `readonly=true/canRead=false` on disk but unrecorded, with active binlog `headLsn > 0`) — RED: `!s1.isReadonly()` → `true` | `4096945d` `fix: roll back all slots on startup recovery of interrupted demotion` | `LocalPersistSlotRoleOperationsTest` 9/9, `RoleControllerTest` 42/42; field-access check 0/0 | `RoleController` (`1110–1135`): 15/15 lines, 3/3 branch lines 100% (all 4 branches of `priorRole` check and both branches of `loaded.targetRole() == TargetRole.SLAVE` covered) |
| **101.3** | `RGroupTest` **`test role`** (`parseSlots('role')`, non-owning worker thread, and unassigned cluster node with `firstOneSlot() == null` for both master and slave paths, all inside the single command test method) — RED: `roleSlots == [BaseCommand.SlotWithKeyHash.TO_FIX_FIRST_SLOT]` → `[]` | `90f1078e` `fix: route role to first slot and use firstOneSlot` | `RGroupTest` 28/28; field-access check 0/0 | `RGroup.parseSlots` (`170–218`): 26/26 lines, 9/9 branch lines 100%; `RGroup.role()` (`695–755`): 0 not-covered lines (line 701 `firstOneSlot()`, both `firstOneSlot == null` and `!= null` paths on master and slave covered) |

### Post-fix verification

- **22-spec regression at HEAD (`90f1078e`, `--rerun-tasks`):** **375 tests, 0 failures, 0 errors** (1m 54s; `OneSlotTest` 48/48 green with no flake) — covers the full 18-spec round-1 regression set (`DownstreamRegistryTest` 17, `UpstreamSessionTest` 28, `LocalPersistSlotRoleOperationsTest` 9, `RoleControllerTest` 42, `RoleTransitionStateTest` 4, `SeqBinlogTest` 17, `SeqBinlogRecordTest` 15, `ReplPayloadsTest` 44, `SnapshotRoundTripTest` 6, `BigStringStagingTest` 8, `ReplicationV2E2ETest` 2, `ReplTest` 7, `ReplRequestTest` 6, `TcpClientTest` 3, `OneSlotTest` 48, `FGroupTest` 6, `WGroupTest` 12, `RequestHandlerTest` 10) plus the 4 additional touched/caller specs (`MultiWorkerServerTest` 39, `VeloUserDataInSocketTest` 3, `SocketInspectorTest` 21, `RGroupTest` 28).
- **Full Groovy field-access gate (`scripts/test_field_access_check.sh --include-methods`):** 207 files scanned, **0 field issues, 0 method issues**.
- **Live post-fix verification** (jar freshly built from `90f1078e`, using agent 2's archived scripts; all servers stopped cleanly afterward):
  - **101.1 `nat1000` (`20261228_204600_replication_v2_live_101_1.sh 1000000 natural 1000 fix101_1_nat1000`, no process freezing):**
    ```text
    ### [t+ 12.22s] DIVERGE   master metrics after trigger:  wal_key_count(all groups)=998895.0 wal_group_first_delay_short_values_size=99.0 wal_group_first_delay_values_size=0.0 wal_group_first_need_persist_count_total=1.0  probes in first bucket: g0=4 g2000=3 g4000=4 g6000=8 g7000=8
    ### [t+ 14.88s] DIVERGE   replica-diverge online 1.10s after handshake; PROBES ON REPLICA: g0=159/159 g2000=159/159 g4000=159/159 g6000=159/159 g7000=159/159  trigger keys on replica: g0=100/100 g2000=100/100 g4000=100/100 g6000=100/100 g7000=100/100  replica dbsize=1001295 master dbsize=1001295
    ### replica-diverge log: ERROR lines = 0; master log: ERROR lines = 0
    ```
    Previously lost 636 keys (`g2000..g7000 = 0/159`, `dbsize 1000659 vs 1001295`); now **100% converged (`159/159` across all 5 probe groups, `dbsize=1001295 == 1001295`)**.
  - **101.1 `b3m` (`20261228_204600_replication_v2_live_101_1.sh 3000000 freeze 1500 fix101_1_b3m`, 3M keys bucket-heavy regime):**
    ```text
    ### [t+ 40.10s] DIVERGE   master metrics after trigger:  wal_key_count(all groups)=1181113.0 wal_group_first_delay_short_values_size=99.0 wal_group_first_delay_values_size=0.0 wal_group_first_need_persist_count_total=1.0  probes in first bucket: g0=4 g2000=3 g4000=4 g6000=8 g7000=8
    ### [t+ 51.60s] DIVERGE   replica-diverge online 9.95s after handshake; PROBES ON REPLICA: g0=159/159 g2000=159/159 g4000=159/159 g6000=159/159 g7000=159/159  trigger keys on replica: g0=100/100 g2000=100/100 g4000=100/100 g6000=100/100 g7000=100/100  replica dbsize=3001295 master dbsize=3001295
    ### replica-diverge log: ERROR lines = 0; master log: ERROR lines = 0
    ```
    Previously lost 159 keys (`g0 = 0/159`, `dbsize 3001136 vs 3001295`); now **100% converged (`159/159` across all 5 probe groups, `dbsize=3001295 == 3001295`)**.
  - **101.2 `WAIT` differential vs Redis 7.2.11 (`20261228_204600_replication_v2_live_101_2_wait.sh fix101_2`):**
    ```text
    ### VELO                   WAIT 1 30    -> 0   after    29.9 ms   (master offset=318, replica acked offset=222)
    ### REDIS 7.2.11           WAIT 1 30    -> 0   after    51.3 ms   (master offset=133, replica acked offset=53)
    ### VELO                   WAIT 1 1000  -> 0   after  1000.4 ms   (master offset=343, replica acked offset=222)
    ### REDIS 7.2.11           WAIT 1 1000  -> 0   after  1002.6 ms   (master offset=170, replica acked offset=53)
    ### VELO                   WAIT 1 500   -> 0   after   500.0 ms   (master offset=368, replica acked offset=222)
    ### REDIS 7.2.11           WAIT 1 500   -> 0   after   601.1 ms   (master offset=207, replica acked offset=53)
    ### VELO                   WAIT 1 2000  -> 1   after     0.3 ms   (master offset=418, replica acked offset=418)
    ### REDIS 7.2.11           WAIT 1 2000  -> 1   after     0.1 ms   (master offset=207, replica acked offset=207)
    ```
    Retried `WAIT` now blocks and returns `0` matching Redis 7.2.11, and returns `1` immediately once the replica catches up.
  - **101.3 `ROLE` (`20261228_204600_replication_v2_live_101_3_role.sh fix101_3`):**
    ```text
    ### A. standalone multi-slot server: 60 ROLE calls -> 60x ok: master offset=31173
    ###   offsets never decrease across consecutive calls: True
    ### B. cluster node, fresh directory (no slot ranges assigned): 60 ROLE calls -> 60x ok: master offset=0
    ###   error share: 0/60 = 0% (random worker choice: 1 of 2 workers owns no slot)
    ### cluster node log: 'No one slot for current thread' occurrences = 0
    ```

### Notes for the re-review

1. **Existing test expectations updated to match the fixed semantics (never weakened or skipped):**
   - **101.2 (`MultiWorkerServerTest`):** `test the table is cleared only when the wait reply is written` (renamed `test the wait table is retained after wait replies`) and `test pipeline wait is a barrier after the preceding write` previously asserted `table().isEmpty()` after `WAIT` replies (encoding the removed `clearWaitTableIfWait` behavior); both now assert the table is retained and monotonically advances across rounds.
   - **101.4 (`RoleControllerTest`):** two assertions (`ops.slotState(2).rollbackCount == 0` at lines 456 and 485) previously encoded the old skipped-slot abort behavior; both now assert `rollbackCount == 1` and `lastRollbackPriorRole == prior` across all 4 slots.
   - **101.5 (`RoleControllerTest`):** `test resume pending role transition aborts persisted PREPARING state` (`opsMasterPrior`, line 678) previously asserted slots 1–3 had `rollbackCount == 0` on an interrupted `MASTER → SLAVE` demotion; it now asserts all 4 slots are rolled back idempotently.
2. **101.4 persistent vs transient disk fault behavior:** When `slot-1/dyn-config.json.tmp` stays blocked during `abortBeforeCommit`, rolling back slot 1 also hits the persistent disk fault and `abortBeforeCommit` properly transitions to `FAILED_FENCED` (attaching the rollback error as suppressed) instead of silently unfencing an orphaned slot; once the fault clears, a retry converges to `STABLE`. The test covers both the persistent-fault fencing path and the transient-fault `ABORTED` + re-attach path.
3. **Known imperfections / minor trade-offs:**
   - **101.2 `currentSlotReplId` lookup timing:** `SocketInspector.currentSlotReplId(slot)` reads the volatile `seqBinlog.replId()` on the net worker when applying attributions rather than carrying `replId` on `Request.WriteAttribution`. This is safe in production because `RoleController` enforces the write fence before `SeqBinlog.rebase()`, so no client write completes across a rebase; carrying `replId` on `Request` would avoid even a theoretical race if a future path rebased without fencing.
   - **101.4 / 101.5 verification scope:** Unit-level on real 2-slot `LocalPersist` + `LocalPersistSlotRoleOperations` + durable `RoleTransitionState.Store` (with real filesystem `IOException` for 101.4); no multi-process crash test was run for 101.4/101.5.

## Re-review (AI agent 2)

*(pending Stage 5)*

## Residual Risk

*(pending Stage 5)*

## Summary

| # | Finding | Severity | Class | Verdict | Disposition |
|---|---|---|---|---|---|
| 101.1 | `SnapshotReader` scans `BUCKETS` before `WAL` across paginated batches — silent key loss / stale values / resurrected deletes on mid-snapshot `doPersist` | High | Correctness | `CONFIRMED (reproduced)` (Spock + 5 live two-process runs; window refined) | `fixed` (`72e276ff`), pending re-review |
| 101.2 | `MultiWorkerServer.clearWaitTableIfWait` clears `lastLsnBySlot` after timed-out `WAIT` — retried `WAIT` returns false positive for unreplicated writes | Medium | Redis protocol compatibility | `CONFIRMED (reproduced)` (Spock + live differential vs Redis 7.2.11) | `fixed` (`d659ffad`), pending re-review |
| 101.3 | `RGroup.parseSlots` omits `"role"` — random worker routing throws `IllegalStateException` on empty cluster workers and returns non-monotonic offsets | Medium | Correctness | `CONFIRMED (reproduced)` (Spock + live standalone 2×2 + live cluster worker; needs `slotWorkers >= 2`) | `fixed` (`90f1078e`), pending re-review |
| 101.4 | `RoleController.abortBeforeCommit` skips slot whose `prepareSlotFor*` threw partway through — leaves slot orphaned or stuck readonly until an operator retries or restarts | Medium | Correctness | `CONFIRMED (reproduced)` (real `IOException`, no mock; not permanent) | `fixed` (`85f7d9ce`), pending re-review |
| 101.5 | *(agent 2, adopted)* startup rollback of an interrupted `MASTER → SLAVE` demotion trusts `preparedSlots` — slot stays readonly/unreadable on a node that boots as `MASTER` | Medium | Correctness | `CONFIRMED (reproduced)` (Spock; adopted in Stage 3) | `fixed` (`4096945d`), pending re-review |
