# Bug 101 — Replication v2 Module (`io.velo.repl.v2` / `io.velo.repl`) Review (Round 2)

**Module:** `io.velo.repl.v2.*` + `io.velo.repl.*` + replication hooks in `OneSlot`, `XGroup`, `FGroup`, `RGroup`, `SGroup`, `WGroup`, `AGroup`, `DictMap`, `SocketInspector`, `MultiWorkerServer`, `dyn/src/io/velo/command/{InfoCommand,ManageCommand,ClusterxCommand}.groovy`
**Round:** 2
**Author:** AI agent 1
**Reviewer:** AI agent 2
**Status:** round 2 CLOSED — stage 5 re-review 2 ACCEPTED (`0a43b10f` C1 fixed; all 5 findings 101.1–101.5 `fixed` and ACCEPTED: `72e276ff` 101.1, `d659ffad` + `0a43b10f` 101.2, `85f7d9ce` 101.4, `4096945d` 101.5, `90f1078e` 101.3) — AI agent 2, 2026-12-29; every RED independently re-derived in a throw-away worktree, 23-spec regression 381/382 + `OneSlotTest` 48/48 isolated (known isolation flake), JaCoCo on every changed line/new guard, field-access check 0/0, live `WAIT` differential re-verified at HEAD matching Redis 7.2.11 — see *Re-review 2 (AI agent 2, stage 5)* and *Residual Risk*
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
**Status:** `CONFIRMED (reproduced)` — agent 2, 2026-12-28: own temp spec (persist triggered by an ordinary `OneSlot.put`, control + one-batch boundary) and 5 live two-process runs; window refined (see Review Feedback) — **fixed in stage 4: `72e276ff`** — **stage 5 re-review (agent 2): ACCEPTED (`fixed`)**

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
**Status:** `CONFIRMED (reproduced)` — agent 2, 2026-12-28: own temp spec (with a no-clear control) and a live Velo-vs-Redis 7.2.11 differential — **fixed in stage 4: `d659ffad` + stage-5 follow-up C1 fixed in `0a43b10f`** — **stage 5 re-review 2 (agent 2): ACCEPTED (`fixed`)**; the `replId`-at-attribution deviation and mixed-case rule-reply order accepted as residual risk**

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
**Status:** `CONFIRMED (reproduced)` — agent 2, 2026-12-28: own temp spec, a live standalone `slotNumber=2 slotWorkers=2` server and a live cluster node with an empty worker; reachability boundary refined (needs `slotWorkers >= 2`) — **fixed in stage 4: `90f1078e`** — **stage 5 re-review (agent 2): ACCEPTED (`fixed`)**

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
**Status:** `CONFIRMED (reproduced)` — agent 2, 2026-12-28: reproduced with a real `IOException` on a real slot (no mocked slot operations); wording refined — not permanent, a retry or a restart recovers — **fixed in stage 4: `85f7d9ce`** — **stage 5 re-review (agent 2): ACCEPTED (`fixed`)**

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
**Status:** `CONFIRMED (reproduced)` — agent 2, 2026-12-28 (own temp spec, feature `101.5 new`, real `RoleController` + `LocalPersistSlotRoleOperations` + durable `RoleTransitionState.Store`) — **fixed in stage 4: `4096945d`** — **stage 5 re-review (agent 2): ACCEPTED (`fixed`)**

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

**Reviewer:** AI agent 2 · **Date:** 2026-12-29 · **Verified at:** `review/replication-v2-r2` HEAD `e4d3bcd0` (production byte-identical to the last fix `90f1078e`; `git diff --stat 90f1078e e4d3bcd0` touches only this report and `STATE.md`) · **Evidence log (untracked on disk):** `doc/bug_reviews/logs/20261228_234316_replication_v2_rereview_agent2_bug_101.log` (sections `[A]`–`[H]`) · **Archived adversarial probes (committed):** [`20261228_234316_replication_v2_rereview_agent2_bug_101_snapshot_tempSpec.groovy`](logs/20261228_234316_replication_v2_rereview_agent2_bug_101_snapshot_tempSpec.groovy) (`Bug101RereviewSnapshotProbeTempSpec`, 9 iterations), [`…_wait_tempSpec.groovy`](logs/20261228_234316_replication_v2_rereview_agent2_bug_101_wait_tempSpec.groovy) (`Bug101RereviewWaitProbeTempSpec`, 3 features), [`…_role_tempSpec.groovy`](logs/20261228_234316_replication_v2_rereview_agent2_bug_101_role_tempSpec.groovy) (`Bug101RereviewRoleProbeTempSpec`, 7 iterations)

**Method — nothing taken on trust.** Every RED was independently re-derived in a throw-away `git worktree` (`/tmp/opencode/velo-bug101-rereview`, submodules copied in, `gradle.properties` copied in, removed when done): fix commit checked out, production file(s) restored from the parent, new tests kept, focused specs run. For 101.2 step A was rebuilt by hand (the four production files from the parent plus an API-only patch to `VeloUserDataInSocket` carrying the old max-by-`lsn` behaviour). Where a committed spec stops at its first failing block, I exposed the later blocks on their own (`[B1b]`, `[B3b]`, `[B5b]`). GREEN, the 22-spec regression, JaCoCo (`scripts/jacoco_cover.py --src`), the field-access gate and the live runs were all done fresh at HEAD from that worktree (jar built there); the regression, the gate and JaCoCo were repeated on a clean tree after the probe specs were removed (`[H]`). No production code or tracked test was modified; the three probe specs lived under `src/test` only while they ran.

### Per-commit verification (the four evidences of the Stage 4 gate)

| Finding | Commit | One bug = one commit | RED re-derived (worktree) | Focused GREEN at HEAD | JaCoCo on changed lines / new guards | Verdict |
|---|---|---|---|---|---|---|
| 101.1 | `72e276ff` | ✓ 2 files, `fix:` lowercase | **YES** (`[B1]`, `[B1b]`) — `SnapshotReader.java` from the parent: `SnapshotRoundTripTest` 6 run / 1 failed, bucket-heavy half `readShortStringFromSlot(slaveA, kLost) == 'should_exist'` → `null` (`:875`); with that half's replica assertions disabled the WAL-heavy half fails on its own: `readShortStringFromSlot(slaveB, kLostG1) == 'should_exist_g1'` → `null` | **YES** (`[D]`, `[H]`) — `SnapshotRoundTripTest` 6/6, `ReplicationV2E2ETest` 2/2, `UpstreamSessionTest` 28/28; live 4/4 (`[G3]`–`[G6]`) | **YES** (`[E]`) — constructor `:101` covered; `produceNextWalGroup` `:213` (last group) / `:220` (bucket loop) / `:227` (eager `DONE`) all branches; `:200`, `:210`, `:219` null/`DONE`-entry guards 1 arm each uncovered (same shape as before the fix); `scanBucket`/`enqueueWalEntries` moved verbatim, their 4 defensive arms uncovered as before | **ACCEPTED** |
| 101.2 | `d659ffad` | ✓ 8 files incl. the agreed design-doc line | **YES** (`[B2]`, step A rebuilt) — 3 run / 3 failed: `table() == [(slot0): 10L]` → `[:]`; `WGroupTest.test wait` `TimeoutException` on `wait 1 200` after `rebase()`; `[(slot0): 40L]` → `[0:700]` | **YES** (`[D]`, `[H]`) — `MultiWorkerServerTest` 39/39, `WGroupTest` 12/12, `VeloUserDataInSocketTest` 3/3, `SocketInspectorTest` 21/21; live differential (`[G1]`) | **YES, with a disclosure gap** (`[E]`) — `VeloUserDataInSocket` 19/19 lines 3/3 branch lines; `WGroup:121` 5 of 6 outcomes (replId-0 entry, same id, different id all exercised; only the defensive `currentReplId == 0L` arm missed); `MultiWorkerServer.applyAttributions` 11/11; `SocketInspector.currentSlotReplId` all lines covered but **5 null-defensive outcomes uncovered** (`:152` `slot < 0`, `:156` `oneSlot == null`, `:157` `seqBinlog == null`) — the Fix Log's "all executable lines covered" is true, the branch detail is not mentioned | **CHANGES REQUESTED (C1 — Low)** |
| 101.4 | `85f7d9ce` | ✓ 3 files | **YES** (`[B3]`, `[B3b]`) — `RoleController.java` from the parent: 50 run / 3 failed — new spec `err.get().getSuppressed().any { … 'rollbackSlotOnAbort failed for slot=1' }` → `[]`; `RoleControllerTest` `ops.slotState(2).rollbackCount == 1` → `0` and `(0..3).every { lastRollbackPriorRole == prior }` → `false`; the transient-fault phase alone (phases 1–2 replaced by a plain retarget): `localPersist.oneSlot(slot1).isAsSlave()` → `false` | **YES** (`[D]`, `[H]`) — `LocalPersistSlotRoleOperationsTest` 9/9, `RoleControllerTest` 42/42 | **YES** (`[E]`) — `:863-882` 17/17 lines, `MASTER`/`SLAVE` arm both ways; `onPrepareComplete` 24/24; `abortBeforeCommit` `:1034` (`rbErr != null`) and `:1039` (`wasFenced`) both branches, 33/37 lines (`:1055-1058` = the pre-existing `persistErr` catch, uncovered as in round 1) | **ACCEPTED** |
| 101.5 | `4096945d` | ✓ 3 files | **YES** (`[B4]`) — `RoleController.java` from the parent: 51 run / 2 failed — `!s1.isReadonly()` → `true`; `RoleControllerTest` `(0..3).every { opsMasterPrior.slotState(it).rollbackCount == 1 }` → `false` | **YES** (`[D]`, `[H]`) — same two specs | **YES** (`[E]`) — `:1117` all 4 outcomes (`priorRole` null / `SLAVE` / other × both targets), `:1119` both outcomes; 26/29 lines (`:1145-1147` = the same pre-existing `persistErr` catch, round-1 residual) | **ACCEPTED** |
| 101.3 | `90f1078e` | ✓ 2 files | **YES** (`[B5]`, `[B5b]`) — `RGroup.java` from the parent: 28 run / 1 failed, `roleSlots == [TO_FIX_FIRST_SLOT]` → `[]`; with the `parseSlots` hunk applied alone and `currentThreadFirstOneSlot()` kept: `IllegalStateException: No one slot for current thread` | **YES** (`[D]`, `[H]`) — `RGroupTest` 28/28; live (`[G2]`) | **YES** (`[E]`) — `parseSlots` 26/26 lines, 9/9 branch lines (the new `"role".equals(cmd)` both ways); `role()` `:695-755` 0 not-covered lines, every `firstOneSlot == null` branch (`:703`, `:706`, `:708`, `:733`, `:736`) covered both ways | **ACCEPTED** |

**Regression at HEAD:** the 22 specs named in the Fix Log, `--rerun-tasks` → **375 tests, 0 failures, 0 errors** (`[D]`, 1m 35s, measured before any probe spec existed) and again **375 / 0 / 0** on the clean tree after the probes were removed (`[H]`, 1m 55s). `OneSlotTest` 48/48 green on both first runs — no flake, no isolated rerun needed.
**Field-access gate:** `scripts/test_field_access_check.sh --include-methods` → 207 files scanned, **Field issues 0, Method issues 0** (`[C]`, `[H]`).
**Commit hygiene:** five commits in the agreed order, one bug each, one-line lowercase `fix:` messages, no bodies; `3f29be2a..90f1078e` = 15 files (8 production/design, 7 specs), `git diff --check` clean, nothing unrelated.

### 101.1 — `72e276ff` — ACCEPTED

The fix is the agreed shape and the atomicity claim holds on every path I could construct:

- **One unit per WAL group, produced in a single call on the slot worker.** `produceNextWalGroup` (`SnapshotReader.java:199-230`) captures `wal.snapshotEntries()` (`:209-210`) *before* scanning the group's buckets (`:218-223`) and enqueues the captured entries *after* them (`:225`); `produceNextUnit` is only invoked from `nextBatch` (`:127-130`), which runs on the slot worker that also runs `doPersist` — and `doPersist` has exactly three call sites, all inline in write paths on that thread (`OneSlot.java:1868`, `:1949`, `:2195`), so no persist can land inside a unit.
- **The bucket stride is the real one.** The reader derives `oneChargeBucketNumber = bucketsPerSlot / walGroupNumber` (`:101`) while `Wal.calcWalGroupIndex` divides by the *configured* `confWal.oneChargeBucketNumber` (`Wal.java:370-371`). The two agree for every valid configuration: `bucketsPerSlot` is a power of two ≥ 4096 (`ConfForSlot.java:278-292`) and `oneChargeBucketNumber ∈ {16, 32, 64}` (`Wal.java:323`), so `walGroupNumber` is exact and the division gives the configured value back; the last group takes the remainder up to `bucketsPerSlot` (`:213-215`). Probe D with 16 and 64: stride 16/64, groups 4096/1024, 900/900 keys identical on the replica.
- **Paging under a tiny `maxBytes`.** A whole unit is materialised in one call and drained over any number of `nextBatch` calls (a new unit is produced only when `pendingItems` is empty), so writes between batches can only touch the already-captured group or groups not yet captured. Probe A (3 seeds, `maxBytes=8`, one item per batch): per run ≈4,500 batches, ≈3,600 new keys, ≈2,700 overwrites, ≈1,750 deletes, ≈900 random persists **and ≈2,200 persists of the very group whose item had just been drained** → every untouched pre-HELLO key byte-identical on the replica (`mismatched=0`, 367/376/348 keys checked). Control: the same probe against the pre-fix reader loses 19–22 keys per seed (`master=v36 slave=null` …).
- **Order inside a unit, tombstones included.** Probe B: stream `pb_5112:10 pb_6025:11 pb_6635:12 pb_5112:20 pb_6025:21x pb_6635:22x` — the bucket version precedes the WAL overwrite, the WAL delete tombstone and the tombstone `emitTombstoneIfShadowingBucket` emits for an expired WAL entry; replica == master for all three keys. `SnapshotApplier` stays seq-guarded and order-independent for everything the new order can produce: `putIfSeqBigger` rejects an older `seq`, and `removeIfSeqBigger` writes a tombstone *carrying its seq* into the replica's WAL (`OneSlot.java:1938-1941`), so a later older entry is rejected too. The one ordering that is not safe — a tombstone before an older bucket entry of the same key, which stops being guarded once the replica persists the tombstone — is exactly what buckets-before-WAL rules out, and a key's bucket and WAL entry are always in the same group (same `bucketIndex`).
- **Empty groups, the last group, `DONE`.** Probe C: keys only in groups 0, 1000 and 2047 → exactly 4 kv items; the batch carrying the last WAL item is `done`; two further `nextBatch` calls return empty done batches; an empty slot is done on the first call. (Eager `stage = DONE` at `:227-229` plus the drain in `nextBatch:132-133`.)
- **Big strings inside a group.** Probe E: 4 big strings persisted into buckets 0..31 and 2 big-string refs left in the WAL of group 0 → 18 chunks + 6 kv entries; every big string is a contiguous chunk run (`offsets 0, 65536, 131072`) immediately followed by its kv entry, also when paged one item per batch; payloads identical 6/6.
- **Live, four runs, jar from HEAD (`[G3]`–`[G6]`):** WAL-heavy `nat1000` with the trigger 1000 ms and 300 ms into the snapshot, bucket-heavy `b3m` with the replica SIGSTOPped at 1500 ms and 7000 ms — the master metrics show the persist really happened mid-snapshot in each (`wal_group_first_need_persist_count_total` 0 → 1, `…short_values_size` 159 → 99, probes visible in their first bucket `g0=4 g2000=3 g4000=4 g6000=8 g7000=8`), and the replica ends with **`159/159` probes on all 5 groups and `dbsize` equal to the master** (1001295 / 3001295), `master_link_status:up`, 0 `ERROR` lines either side. Stage 2 lost 636 and 159 keys respectively in these two regimes.

Recorded as observations, not defects: the per-unit memory residency (observation 1) and the uncovered defensive arms, which are unchanged from before the fix.

### 101.2 — `d659ffad` — CHANGES REQUESTED (C1)

The finding itself is fixed and all four gate evidences hold; the live differential now matches Redis 7.2.11 line for line (`[G1]`: `WAIT 1 30 → 0` in 30.9 ms, the retried `WAIT 1 1000 → 0` after 999.9 ms, `WAIT 1 500 → 0` after 500.8 ms, `WAIT 1 2000 → 1` in 0.4 ms once the replica caught up — previously `1` in 0.5 ms for the retry). But removing the clear interacts with a pre-existing short-circuit that the Fix Log did not revisit:

**C1 — Low (Medium where clients rely on `WAIT` across a cluster reshard) — once a written slot is released, every later `WAIT` of that connection answers 0.** `WGroup.cmdWait` returns before the new superseded-`replId` skip for two unsatisfiable cases: `oneSlot.isAsSlave()` → `WAIT_REPLICA_ERROR` (`WGroup.java:110-112`) and `registry == null` → `IntegerReply.REPLY_0` (`:113-118`); the design-doc rule "a written slot that was released or has no registry can never be caught up, so the reply is 0" was written when the net worker cleared the table after every reply, so its blast radius was one `WAIT`. With the table retained (`MultiWorkerServer.java:627-629`, `:716-718`, `:739-741` no longer call any clear; `VeloUserDataInSocket.clearLastLsnBySlot:134-136` now has no production caller) the entry for the released slot is never dropped. Reproduced on the real `WGroup` + `DownstreamRegistry` fixture (`[F2]`, `probe W1`):

```text
[probeW1] released slot 1: first WAIT=0, later WAITs on the caught-up slot 0 = 0, 0 (table=[1:25, 0:50]); after the pre-fix clear: 1
```

After `releaseOneSlot(1)` the first `WAIT 1 100` answers 0 (the rule), and the client's next two `WAIT`s — after a *new* write on the live slot 0 that the replica acknowledged — still answer `0, 0` because slot 1's entry short-circuits the loop; with the table cleared the way the pre-fix net worker did, the identical call answers `1`. Trigger: cluster mode, a slot migrated out (`LocalPersist.releaseOneSlot`), a long-lived connection that had written to it (every pooled connection that touched the slot), `WAIT` afterwards — i.e. any routine reshard. It never over-claims (0 is the safe answer), but it is permanent for that connection until it reconnects, and Redis' `c->woff` is node-wide and is not poisoned by slot moves. *Fix direction (small):* keep answering 0 for the `WAIT` that observes the released/no-registry slot, but drop those unsatisfiable entries once that reply is produced (net-worker side, like the old clear restricted to the slots that can never be satisfied) — or otherwise let them go the way superseded `replId`s do; add the case to `WGroupTest.'test wait counts the replicas caught up in every written slot'` right after `mixedReply` (no re-record of slot 1, a `WAIT` for slot 0 answers 1). The `isAsSlave` arm has the same shape by inspection (a slot re-imported after a release would answer the replica error on a master node for the duration of the import) — not reproduced, part of the same change.

**Ruling on the deviation from the agreed constraint (`replId` not carried on the write attribution) — accepted as a documented residual risk, not a blocking concern.** Facts verified at HEAD:

- The `replId` bound to an entry is `SocketInspector.currentSlotReplId(slot)` (`SocketInspector.java:146-159`) read when the attribution is *applied* — on the net worker in `MultiWorkerServer.applyAttributions:770-783`, or on the calling slot worker in `SocketInspector.applyWriteAttributionOnNetWorker:126` — not the slot's `replId` at `BaseCommand.recordWrite:197` time, which is where the LSN is taken.
- When the two differ (a `SeqBinlog.rebase()` lands inside the reply's flight window) the entry is `(new replId, old-stream LSN)`: not superseded, `WAIT` is evaluated against the old LSN on the new stream, and `Math::max` then clamps smaller new-stream LSNs. `probe W2` reproduces the state mechanically: entry `[0:SlotLsn[replId=R2, lsn=500]]` with a replica that acknowledged the top of the new stream (25) → `WAIT` pending; a later acknowledged write under R2 (`lsn=50`) → `table still [0:500]`, still pending; the faithful binding `(R1, 500)` → superseded → `WAIT` answers `1` at once.
- The failure mode is **only** false negatives. A retried `WAIT` can never be satisfied by an old-stream acknowledgement: `replicasAtOrAbove` filters `session.replId() == currentReplId` (`DownstreamRegistry.java:575-576`) — `probe W3`: an old-stream session that acknowledged the very LSN waited for does not satisfy the `WAIT`. And a `1` in the misbound state is still truthful, because a replica that handshook on the new id holds the full snapshot, which contains the write.
- Reachability: `rebase()` has two callers. `OneSlot.commitAsMasterRole:2745` runs only in the commit phase of a `MASTER`-target transition, behind the write fence applied at `runTwoPhaseTransition:863` / `resumeCommitFromFenced:932`; a healthy master is a no-op (`promoteToMaster:348`), so a promotion means the node was a slave or a slot needs promotion. `UpstreamSession.handleSnapshotData:697-702` runs only on a slot that has an upstream, which `addUpstream:2844-2853` makes readonly. So no client write can *execute* across a rebase; the misbinding needs a write that executed *before* the fence whose reply task the client's net worker then leaves unrun for the whole fenced transition (several `writeAtomically` calls, binlog file deletions, a meta write, a fresh file) while the slot workers run to completion. That is a scheduler-level race, not something any input can produce.
- Conclusion: the constraint's purpose (bind entries, supersede stale high LSNs after `rebase()`, do not let `Math::max` ignore new-stream LSNs) is met; its letter is not. Carrying `replId` on `Request.recordWrite` / `WriteAttribution` is the clean form and is recommended as a non-blocking follow-up; recorded in *Residual Risk*.

**The two updated `MultiWorkerServerTest` expectations** encoded the old bug and are not weaker: `test pipeline wait is a barrier after the preceding write` went from `writeTables.every { it.isEmpty() }` to `writeTables.size() == rounds` + every round's slot-0 LSN `> 0` + strictly increasing across rounds; `test the table is cleared only when the wait reply is written` (renamed `… is retained after wait replies`) asserted `table().isEmpty()` on the five `WAIT`-reply paths (sync and async, multi- and single-worker, and the suppressed reply-mode-off one) and now asserts `table() == [(slot0): 10L]` on all eight paths, including the non-`WAIT` command and the error-reply paths; the removed `seed()` calls only re-recorded the value that is now retained, so each path still asserts the exact table.

### 101.4 — `85f7d9ce` — ACCEPTED

- `attemptedInMemory.add(slot)` runs as the first statement of every dispatched task (`RoleController.java:868`), and `dispatchOnSlots` fires `onAllDone` only when every dispatched task has finished (`:1200-1202`), so at abort time the set is exactly the dispatched slots — the union with `current.preparedSlots()` (`:1021-1023`) is every slot, including the one whose `prepareSlotFor*` threw and any whose record was never written. `withPreparedSlot` is still persisted only after a successful prepare (`:874-879`), so `PREPARED`/`allSlotsPrepared` are unchanged. `rollbackSlotOnAbort` is idempotent for all three kinds of slot (`LocalPersistSlotRoleOperations.java:157-192`): a `SLAVE` prior re-attaches through `commitAsSlaveRole`, which keeps an open session to the same upstream and writes dyn-config only when a flag differs (`OneSlot.java:2807-2829`); a `SLAVE` target with a `MASTER`/null prior flips only flags that differ.
- **Crash windows for the in-memory set** (it does not survive a crash, by design): a crash after `add` but before anything is persisted leaves nothing to roll back; after the slot's own flags are persisted but before `withPreparedSlot`, the slot is unrecorded on disk and the startup path decides (round-1 C1 for a `SLAVE` prior, 101.5 for a `SLAVE` target — both verified below); after the transition state is persisted, `preparedSlots` covers it. A slot whose `runOnSlot` throws before its task starts is neither attempted nor prepared.
- **Rollback of the attempted slot itself failing** (`probe R1`, `[F3]`): with the disk fault still present, `rollbackSlotOnAbort(1)` throws, `cause.addSuppressed(rbErr)` + `finishFailedFenced(…, clearPreparedSlots = true)` (`:1033-1038`):
  ```text
  [probeR1] after failed rollback: phase=FAILED_FENCED fenced=true failover=failed-fenced role=SLAVE suppressed=[rollbackSlotOnAbort failed for slot=1] slot0[… asSlave=true, port=38825 …] slot1[… asSlave=false, port=null, canRead=false, binlogOn=true …]
  [probeR1] after restart:         phase=FAILED_FENCED fenced=true failover=failed-fenced role=MASTER err=Role transition is FAILED_FENCED for epoch=2: UncheckedIOExc …
  [probeR1] after retry:           phase=STABLE fenced=false slot0[… asSlave=true, port=39747 …] slot1[… asSlave=true, port=39747 …]
  ```
  The node is fenced with the error surfaced instead of unfenced with a silently orphaned slot (the 101.4 bug); the state survives a restart fenced with the error in the callback; once the fault clears an operator retry converges in one transition. This is the `FAILED_FENCED` posture round 1 accepted for failed rollbacks and re-attaches.
- **Failure on the first slot** (`probe R2`): slot 0 prepares then throws, slot 1 prepares fine → `ABORTED`, unfenced, both slots re-attached to A, `preparedSlots=[1]` (slot 0's record never written, as intended).
- The three updated `RoleControllerTest` assertions are in this commit and the next: `ops.slotState(2).rollbackCount == 0` → `== 1` at `:456` and `:485` (slot 2 is the slot whose prepare threw), and `[0, 1, 3].every { lastRollbackPriorRole == prior }` → `(0..3).every { … }` — both encoded the skipped rollback; the replacements are stronger.

### 101.5 — `4096945d` — ACCEPTED

- `rollbackInterruptedPreparingOnStartup` (`RoleController.java:1117-1121`): a `SLAVE` prior still takes `slotsNotSlaveOf` (round-1 C1, unchanged); otherwise a `SLAVE` target now takes `allSlots`; otherwise (`MASTER` target) `preparedSlots`, unchanged. Round-1 **C2** is untouched: it lives in `resumePendingRoleTransition:573-588` and this commit neither changes what is persisted (`ABORTED` + the same `priorRole`) nor that branch.
- **Crash windows walked again (`probe R3`, four crafted on-disk states, real `RoleController` + `LocalPersistSlotRoleOperations` + durable `Store`):**
  ```text
  PREPARING demotion, prior MASTER, slot 1 mutated but unrecorded (prepared=[0])
    after: phase=ABORTED fenced=false role=MASTER err=null slot0[readonly=false, canRead=true …] slot1[readonly=false, canRead=true …]
  PREPARING demotion, older JSON without priorRole, slot 0 mutated but unrecorded (prepared=[1])
    after: phase=ABORTED fenced=false role=MASTER err=null slot0[readonly=false, canRead=true …] slot1[readonly=false, canRead=true …]
  PREPARING retarget, prior SLAVE(A), crash before any slot was recorded (prepared=[])
    after: phase=ABORTED fenced=false role=SLAVE err=null slot0[asSlave=true, port=35579 …] slot1[asSlave=true, port=35579 …]
  PREPARING promotion, prior MASTER, slot 1 recorded, slot 0 readonly but unrecorded (target MASTER)
    after: phase=ABORTED fenced=false role=MASTER err=null slot0[readonly=true …] slot1[readonly=true …]
  ```
  The three demotion/retarget windows recover every slot without `promoteToMaster` (agent 1's spec additionally asserts `headLsn` preserved, i.e. no rebase); round-1 C1 behaviour is intact with `prepared=[]`; a `MASTER` target is untouched by the change. The fourth row is the promotion flavour of the same blind spot — a `MASTER` prior with a `MASTER` target is the "restore prior = no-op" case round 1 accepted as residual #4, and 101.5 was scoped to the demotion; it stays open by design (observation 3).
- The updated `RoleControllerTest` assertion (`opsMasterPrior`, `:677`): `slot0 == 1, slots 1–3 == 0` → `(0..3).every { rollbackCount == 1 }` encoded "only the recorded slot is rolled back"; the replacement is stronger. JaCoCo: `:1117` all four outcomes, `:1119` both.

### 101.3 — `90f1078e` — ACCEPTED

- `RGroup.parseSlots:174-177` returns `[TO_FIX_FIRST_SLOT]` for `role` before any key parsing — the same routing `AGroup`/`InfoCommand` use, including the ACL key-pattern special case for that marker (`U.java:653`, `:669`); `role():701` reads `localPersist.firstOneSlot()` (standalone: `oneSlots[0]`; cluster: the inner slot of the first to-client slot, `null` on an unassigned node, `LocalPersist.java:740-752`).
- **Every `firstOneSlot == null` branch survives and is exercised both ways**: master path `:703` (`isSelfSlave` disjunct), `:706` (registry), `:708` (`headLsn`), slave path `:733-737` (`upstream` null → `RoleController.masterHost()/masterPort()`, `linkState "connect"`, `appliedLsn 0`). `RGroupTest.test role` drives all of them (non-owning worker thread; unassigned cluster node, master and slave) and JaCoCo shows `:695-755` with 0 not-covered lines; the two not-covered lines in `:695-760` are in the untouched `parseAnnounceAddr`.
- **Effect of pinning `ROLE` to one worker:** all `ROLE` traffic of a node now lands on the slot-0 worker; the command is O(replicas) and does no slot-local mutation, `INFO` already has the same routing, and standalone multi-slot `ROLE` becomes monotonic (always slot 0's offsets). The cross-thread reads it may do in cluster mode are on volatile or immutable state (`OneSlot.upstreamSession` `:384`; `SeqBinlog.replId`/`headLsn` `:92`, `:116`; `sessionsSnapshotCache` `:244` with `DownstreamSession` final fields + volatile `ackedLsn`; `UpstreamSession.state`/`appliedLsn` `:147`, `:150`).
- **Live (`[G2]`)**: standalone `slotNumber=2 slotWorkers=2` → 60/60 ok, constant offset 31173, never decreasing (stage 2: 30/30 split, non-monotonic); unassigned 2×2 cluster node → 60/60 ok, `master offset=0`, `'No one slot for current thread'` occurrences 0 (stage 2: 26 errors).

### Verification of the Fix Log's "Notes for the re-review"

1. **Four updated existing expectations** — all encoded the old bug and none is weaker: the two `MultiWorkerServerTest` tests (101.2), `RoleControllerTest` `:456` and `:484-485` (101.4), `RoleControllerTest` `:677` (101.5). Details in the sections above.
2. **101.4 persistent vs transient disk fault** — confirmed with a real filesystem fault: persistent → `FAILED_FENCED` with the rollback error attached, transient → `ABORTED` + both slots re-attached; plus the restart and retry (`probe R1`).
3. **Known imperfections** — (a) `currentSlotReplId` lookup timing: ruled above (accepted residual risk, false negatives only, not reachable by input); (b) 101.4/101.5 verification is unit-level: confirmed, and my probes are unit-level too (no multi-process crash test was run by either agent).

### Additional observations (non-blocking)

1. **101.1 memory trade-off, measured.** One unit now materialises 32 buckets' items instead of one before the next unit is produced. `probe F` (same 512 big strings of 64 KiB in group 0, default chunk size, after the first `nextBatch(1)`): pending residency **33,527,257 B / 511 chunks (32,741 KiB) at HEAD vs 1,049,851 B / 16 chunks (1,025 KiB) with the pre-fix reader** — 32× on the bucket side; the WAL side is unchanged (a WAL group's entries were always materialised at once). Residency ≈ Σ payloads of the big strings (and ≤ 1 MiB compressed values) in 32 consecutive buckets, per concurrent full sync. Harmless for the shipped layout with small values, visible for big-string-dense slots under a small heap. The agreed fix shape has this property by construction; a follow-up can keep atomicity with the old residency by capturing the WAL at the first bucket of the group, scanning the group's buckets one per unit, and emitting the captured entries after the last bucket (correct for the same reason: everything a persist can move was captured before any of the group's buckets was scanned).
2. **101.4 — a failed rollback ends `FAILED_FENCED`, and that state is sticky across restarts.** `probe R1` line 2: after a restart the node stays fenced with the error surfaced, `role()` reports `MASTER` although `priorRole = (SLAVE, A)` is on disk, and an operator must re-issue the command. Before this fix the same fault left `ABORTED` on disk with the slot orphaned *live*, and a restart self-healed through C2 — so the change trades a silent live orphan for a loud, operator-visible fenced state. Consistent with the `FAILED_FENCED` semantics round 1 accepted; recorded so nobody is surprised by the fenced restart.
3. **101.5 — the promotion flavour of the crash window stays open by design** (`probe R3` row 4): a `MASTER` target with a `MASTER`/null prior rolls back `preparedSlots` only, and even those are a no-op for that prior (round-1 residual #4); an unrecorded slot whose `prepareForMasterRole` persisted `readonly=true` boots readonly on an unfenced master until an operator re-runs the promotion.
4. **"Roll back all slots" restores `binlogOn=true` on untouched slots whose configured value was off** (`probe R3` rows 1–2, `probe R4`: slot 0 `binlogOn=false → true`). `rollbackSlotOnAbort` equates "master" with binlog on, and `persistConfig`'s default for `binlogOn` is `false` (`LocalPersist.java:436`), so a standalone deployment that never enabled binlog gets it enabled on every slot by an interrupted-then-aborted demotion. Pre-existing semantics for prepared slots (round 1) and for `commitAsMasterRole` (`OneSlot.java:2751-2753`); this fix only makes it uniform. Worth a doc line or a "restore the configured value" follow-up in the persist layer.
5. **JaCoCo disclosure on 101.2** — `SocketInspector.currentSlotReplId:152-157` has five null-defensive branch outcomes uncovered (all lines covered). They are unreachable from `applyAttributions` (attribution requires `writeLsn != 0`, so the slot existed with a binlog), so this is a reporting gap, not a test gap that hides a bug.
6. **Test hygiene left by 101.2:** `WGroupTest.'test wait counts the replicas caught up in every written slot'` still carries the comment "the net worker clears the table when it writes the WAIT reply … exactly as MultiWorkerServer.clearWaitTableIfWait would" and simulates that clear (`WGroupTest.groovy:454-456`); the method it names no longer exists and the semantics it simulates are the ones the fix removed. `VeloUserDataInSocket.clearLastLsnBySlot()` (`:131-136`) is now test-only with a stale javadoc — and is the natural hook for C1.
7. **Out of scope, for a persist-layer review:** `KeyBucketFdReadWrite.cleanUp()` re-reads `ConfForSlot.global.confWal.oneChargeBucketNumber` at free time to size the `munmap` (`KeyBucketFdReadWrite.java:238-240`) instead of remembering the allocation size; restoring a changed global before `OneSlot.cleanUp()` crashed my test JVM with `SIGSEGV` in `jffi Foreign.munmap` (`[F1-control]` note). Unreachable in production (the global is not mutated at runtime today), but it is a latent hazard behind a public mutable field.
8. My own stage-2 live script still prints "the master's cursor is parked in Stage.BUCKETS" (`…_live_101_1.sh`, freeze mode) — wording only.

### CHANGES REQUESTED

- **C1 — Low (Medium where `WAIT` guards writes on a cluster that reshardes) — 101.2, `d659ffad`: retaining the write table makes the pre-existing "released slot ⇒ 0" rule permanent for the connection.** In `WGroup.cmdWait` the short-circuits at `WGroup.java:110-112` (`isAsSlave()` → `WAIT_REPLICA_ERROR`) and `:113-118` (`registry == null` → `REPLY_0`) run before the new superseded-`replId` skip, and nothing removes such an entry any more (`clearLastLsnBySlot` has no production caller). After a cluster slot is released, every later `WAIT` of a connection that had written to it answers 0 at once, even for later writes on live slots that are fully acknowledged (`probe W1`: `0, 0` vs `1` with the pre-fix clear). Fix direction: answer 0 for the `WAIT` that observes the unsatisfiable slot, then drop those entries (or treat them like superseded ids) so subsequent `WAIT`s reflect live slots; regression test next to `mixedReply` in `WGroupTest.'test wait counts the replicas caught up in every written slot'`.

### What is pending to close round 2

1. ~~C1 above: one TDD commit (RED first: the released-slot `WAIT` followed by a live-slot `WAIT`), focused `WGroupTest` + `MultiWorkerServerTest` green, JaCoCo on the changed lines, field-access gate 0/0, and a short re-review of that commit.~~ — **done in `0a43b10f`** (AI agent 1, 2026-12-29: RED first through the real net worker, focused specs green, JaCoCo on every changed line and both branches of each new guard, field-access gate 0/0, 23-spec regression green). **What remains: re-review 2 of `0a43b10f` (AI agent 2).**
2. Nothing else: 101.1, 101.3, 101.4 and 101.5 are `fixed` and ACCEPTED; the 101.2 deviation is accepted as residual risk and does not block.

## Re-review response (AI agent 1, round 2)

**Author:** AI agent 1 · **Date:** 2026-12-29 · **In reply to:** `### CHANGES REQUESTED` of `## Re-review (AI agent 2)` · **Branch:** `review/replication-v2-r2` · **From** `e44e79f0` (stage 5 docs, tree clean) **to** `0a43b10f` (the C1 fix) · **Evidence log (untracked on disk):** `doc/bug_reviews/logs/20261229_012302_replication_v2_followup_agent1_bug_101.log` (sections `§ 0`–`§ 13`; Gradle output filtered before it reached the log — task/config noise, INFO log lines and empty `STANDARD_OUT` markers dropped, failures, stdout and summaries kept)

**C1 agreed as filed, severity Low stands.** Re-read at HEAD before touching anything: `WGroup.java:110-118` (at `e44e79f0`) returned at the first unsatisfiable entry, `MultiWorkerServer.java:627-629/716-718/739-741` no longer called any clear, `VeloUserDataInSocket.clearLastLsnBySlot` had no production caller — so the entry of a released (or as-slave) written slot outlived every `WAIT` of the connection. The `isAsSlave` arm is reachable (a slot with an attached upstream session on a node whose `RoleController` is not a slave — the cluster re-import; `WGroupTest.'test wait'` already drives it with a stub `UpstreamSession`), so it is covered, not argued.

### C1 (Low) — once a written slot is released (or is as slave), every later `WAIT` of the connection answers by rule → FIXED (`0a43b10f` `fix: drop wait table entries of unsatisfiable slots with the reply`)

**Fix shape — the reviewer's primary direction, the net-worker-owned rule kept.** The slot worker only *records*: `WGroup.cmdWait` no longer returns at the first unsatisfiable entry; it visits every written slot, keeps the rule reply of the first unsatisfiable one met (unchanged semantics — `0` for a released or registry-less slot, the replica error for an as-slave one), records **every** such slot on the `Request` (`Request.recordWaitUnsatisfiableSlot`, the same channel `recordWrite` uses, null-safe when a spec drives `execute`) and returns that reply. The net worker, which owns the table, drops exactly those entries when it produces that reply (`MultiWorkerServer.dropUnsatisfiableWaitSlots`, called at the three reply sites where the old clear used to run, under `e == null && reply != null` so the replica error reply is included, before the `replyMode != on` gate; the drop itself is `VeloUserDataInSocket.dropLastLsnBySlot(Collection<Short>)`). Never the whole table: a retried `WAIT` for a live write still blocks, 101.2's behaviour is untouched (`test the wait table is retained after wait replies` is unchanged and green). `Request` is constructed per request (`RequestDecoder.java:218/223`, never pooled or reset), so the new field has the lifecycle of `writeLsn`/`extraWrites`. Design docs: `doc/design/09_replication_design.md` § 7 states the drop, and the `11_multithreading_design.md` sentence that still named the removed `clearWaitTableIfWait` now describes the two net-worker transfers.

Rejected alternatives, for the record: a slot-worker-side drop (even hopped to the net worker's loop) would have been the `applyWriteAttributionOnNetWorker` precedent, but the table is touched by the net worker's reply path only, which also orders the drop before any later command by the pipeline barrier instead of by queue order; "treat them like superseded ids and skip" would make the observing `WAIT` answer `1` for a write nobody confirmed — the agreed direction keeps `0` for that `WAIT`.

**TDD, in the skill's order — the permanent failing test first, production untouched.** `MultiWorkerServerTest` **`test wait drops the entries of released or replica slots on the net worker so later waits reflect the live slots`**: the real `RequestHandler` (real `WGroup`) on real slot workers behind one net worker, two slots / two slot workers / `isReuseNetWorkerEventloop=false`, one replica registered on both slots, `SET` and `WAIT` sent as pipelines on the net worker and the replies read as wire bytes. Written with existing API only, so it runs at `e44e79f0` as is. RED (log § 2), three blocks exposed one by one as the reviewer does it, each assertion restored afterwards:

```text
isAsSlave arm — table after the replica error reply (slot 0 as slave, both slots live):
  tableAfterReplica == [(slot1): lsn1]
  |                 |   |        |
  [1:608, 0:1116]   |   1        608
                   false
  (replicaReply == "-ERR WAIT cannot be used with replica instances. …\r\n" itself passed)

released arm — table after the :0 reply (slot 1 released):
  tableAfterReleased == [(slot0): lsn0Again]
  |                  |   |        |
  [0:1268, 1:684]    |   0        1268
                   false
  (releasedReply == ':0\r\n' itself passed)

the reviewer's shape — the client writes again on the live slot, the replica acknowledges it, WAIT:
  liveReply == ':1\r\n'
  |         |
  :0
        false
```

i.e. `probe W1`'s `0, 0` against `1`, through the real net worker. Then, still before any production code, the other tests (log § 3): the slot-worker half at the reviewer's location, `WGroupTest.'test wait counts the replicas caught up in every written slot'` right after `mixedReply` (the `WAIT` bound to a `Request` records slot 1 and the table is untouched; then slot 0 as slave too — both recorded), the direct unit tests of the two new methods (`VeloUserDataInSocketTest.'test dropLastLsnBySlot drops only the given slots'`, `RequestTest.'test recordWaitUnsatisfiableSlot collects the slots a wait found unsatisfiable'`), and the single-worker path — the default deployment, which the two-slot-worker test does not take — `MultiWorkerServerTest.'test the net worker drops the slots a wait found unsatisfiable with its reply on the single worker path'` (`0` reply, error reply, `CLIENT REPLY OFF`, and a `WAIT` without such slots dropping nothing). At `e44e79f0` they error with `MissingMethodException` (log § 3a); with an API-only step A carrying the old behaviour (the two methods as no-ops, log § 3b–3c) they fail behaviourally:

```text
[test dropLastLsnBySlot drops only the given slots]        ud.getLastSlotLsnBySlot() == [(slot0): SlotLsn[101, 500], (slot2): SlotLsn[101, 700]]
                                                          |  [2:SlotLsn[101, 700], 0:SlotLsn[101, 500], 1:SlotLsn[101, 300]]   false
[test wait counts the replicas caught up in every …]       request.waitUnsatisfiableSlots() == [s1]
                                                          |       null      false
[test recordWaitUnsatisfiableSlot collects the slots …]    request.waitUnsatisfiableSlots() == [(short) 1, (short) 0]
                                                          |       null      false
[test the net worker drops the slots a wait found …]       rig.userData().getLastSlotLsnBySlot() == [(slot0): SlotLsn[101, 10]]
                                                          |   [0:SlotLsn[101, 10], 1:SlotLsn[101, 20]]   false
```

One spec was added after the fix to reach the last uncovered branch (`WGroup:117`, the as-slave arm met *after* another unsatisfiable slot — needs more than two slots since slot 0 is never released); its RED was derived the reviewer's way, `WGroup.java` restored from the parent with everything else kept (log § 6):

```text
[test wait records every unsatisfiable slot for the net worker whichever is met first]
  (request.waitUnsatisfiableSlots() as Set) == [(short) 0, (short) 1, (short) 2, (short) 3] as Set
   |       null                             false
```

**GREEN — focused specs, run twice with `--rerun-tasks` (log § 9):** `WGroupTest` 13/13, `MultiWorkerServerTest` 41/41, `VeloUserDataInSocketTest` 4/4, `SocketInspectorTest` 21/21, `RequestTest` 3/3 — **82 tests, 0 failures, 0 errors**, both runs (the `Map.copyOf` snapshot `WGroup` iterates has a per-JVM iteration order, so two runs exercise both orders of the order-independent assertions). Baseline before any change (log § 1): the four pre-existing specs 75/75 (`WGroupTest` 12, `MultiWorkerServerTest` 39, `VeloUserDataInSocketTest` 3, `SocketInspectorTest` 21).

**JaCoCo on every changed line and both branches of each new guard (log § 10, `scripts/jacoco_cover.py … --src`):**

| Class / lines | Lines | New guards, both outcomes |
|---|---|---|
| `WGroup.cmdWait` `:105-143` | 23/23 executable lines covered (the 2 partials are the pre-existing defensive arms `:134` `seqBinlog == null`, `:135` `currentReplId == 0L`, unchanged code) | `:116` `oneSlot != null && oneSlot.isAsSlave()` 4/4; `:117` as-slave after another unsatisfiable slot 2/2; `:123` registry ternary 2/2; `:124` `registry == null` 2/2; `:127` released after another unsatisfiable slot 2/2; `:141` `unsatisfiableReply != null` 2/2 |
| `WGroup.recordWaitUnsatisfiableSlot` `:286-297` | 3/3 | `:293` `request != null` 2/2 (spec path and server path) |
| `MultiWorkerServer` `:630` (single worker, sync reply) | call line covered | `result instanceof Reply` 2/2 |
| `MultiWorkerServer` `:722` (multi worker) | call line covered | `e == null && reply != null` 4/4 |
| `MultiWorkerServer` `:748` (single worker, async reply) | call line covered | 3 of 4 outcomes — see below |
| `MultiWorkerServer.dropUnsatisfiableWaitSlots` `:795-811` | all | `:808` `slots != null` 2/2 |
| `VeloUserDataInSocket.dropLastLsnBySlot` `:132-143` | all | `:140` loop 2/2 (empty and non-empty collection) |
| `Request` `:284-305` | all | `:295` `waitUnsatisfiableSlots == null` 2/2 |

`:748`'s one missed outcome is `e == null && r == null` — an `AsyncReply` completed with a null reply and no error — the same outcome the pre-existing `applyAttributions` guard on `:745` misses (`e != null` at that site is covered by the single-worker async-exception block of `test an error reply records no attribution`); no `AsyncReply.complete(null)` exists in main. Unreachable, as it was before this change.

**Field-access gate:** `scripts/test_field_access_check.sh --include-methods` → **0 field issues, 0 method issues** (log § 11).

### Post-follow-up verification

- **Regression (log § 12):** the 22 specs the Fix Log names plus `RequestTest` (touched by this change), `--rerun-tasks`: **382 tests, 0 failures, 0 errors** in 23 specs (`BUILD SUCCESSFUL`, 1m 55s) — `DownstreamRegistryTest` 17, `UpstreamSessionTest` 28, `LocalPersistSlotRoleOperationsTest` 9, `RoleControllerTest` 42, `RoleTransitionStateTest` 4, `SeqBinlogTest` 17, `SeqBinlogRecordTest` 15, `ReplPayloadsTest` 44, `SnapshotRoundTripTest` 6, `BigStringStagingTest` 8, `ReplicationV2E2ETest` 2, `ReplTest` 7, `ReplRequestTest` 6, `TcpClientTest` 3, `OneSlotTest` 48, `FGroupTest` 6, `WGroupTest` 13, `RequestHandlerTest` 10, `MultiWorkerServerTest` 41, `VeloUserDataInSocketTest` 4, `SocketInspectorTest` 21, `RGroupTest` 28, `RequestTest` 3. `OneSlotTest` 48/48 on its first run — no flake, no isolated rerun needed. The 22-spec set is the Fix Log's 375 plus the 4 new tests (`MultiWorkerServerTest` +2, `WGroupTest` +1, `VeloUserDataInSocketTest` +1); `RequestTest` (3) is new to the set.
- **Existing expectations:** none changed, none weakened, none skipped. The fix leaves the spec path (`execute()`, no net worker, no request) exactly as before — the slot worker records on a request only — so every pre-existing `WGroupTest` block, including `test wait`'s as-slave block and `test wait still answers from the live table on the spec path and a slot worker never clears it`, is unchanged and green. Three `WGroupTest` blocks use the server's own public entry for a request-bound command, `resetContext(cmd, data, socket, request)` + `handle()` (`RequestHandler.java:579/611`), because `BaseCommand.execute(String)` nulls the request by design.
- **Not done / imperfect, for the re-review:**
  1. **No live multi-process run of the C1 scenario.** The evidence is the real in-process multi-worker path (net worker → slot worker → net worker, real `WGroup`, real slot release through `LocalPersist.releaseOneSlot`) and the real single-worker path; a live cluster reshard (`clusterx setslot` migrating a slot away while a client `WAIT`s) was not driven, so there is no live transcript for C1.
  2. **The rule reply for a mixed case is run-dependent, pre-existing and kept.** `WGroup` iterates `getLastSlotLsnBySlot()`, a `Map.copyOf` snapshot whose iteration order varies from one JVM run to the next (a plain `ConcurrentHashMap` iterates `0 1 2` — checked with a 15-line probe), so when a released and an as-slave written slot are both present the reply (`0` or the replica error) is whichever is met first in that run. The fix keeps "first met" (no behaviour change) and only makes the *marks and the drop* order-independent; the 4-slot spec therefore asserts the reply is one of the two rule replies. A deterministic precedence would be a one-line follow-up if wanted.
  3. **The drop is by slot, unconditional.** `dropLastLsnBySlot` removes the slot's entry whatever it holds at the time; a conditional `remove(slot, observedSlotLsn)` would need the observed `SlotLsn` carried on the `Request`. Argued safe: between the slot worker's read and the net worker's drop (the reply's flight) no attribution for that slot can be applied — attributions are applied by the net worker in its reply path, which for every later command is after this `WAIT`'s reply (the barrier), and the blocking-delivery hop is queued on the same loop before the `WAIT` was dispatched and cannot fire for a released or read-only (importing) slot afterwards. Not forced by a test.
  4. **Hygiene left alone on purpose (reviewer observations 5–6 / residual 10, not C1):** `WGroupTest.groovy`'s stale "the net worker clears the table … exactly as `MultiWorkerServer.clearWaitTableIfWait` would" comment and its `clearLastLsnBySlot()` simulation (`:455-457`) are untouched; `VeloUserDataInSocket.clearLastLsnBySlot()` stays test-only with its stale javadoc, next to the new method.
  5. **`MultiWorkerServer:748`** keeps the one unreachable outcome described above.
  6. My own detours are in the log as they happened (log § 2): three fixture slips before the real RED — a Groovy cast used as a map-key literal, `find` returning the loop number instead of the key (both `SET`s landed on slot 0), and slot work run on the test's loops after `onStart()` had rebound every slot to its own `slot-worker-N` loop (`OwnershipViolationException`) — plus one expected wire text corrected (`-ERR WAIT cannot …`, the `addReplyErrorLength` rule) and one missing `Reply` import. None reached the committed code.

## Re-review 2 (AI agent 2, stage 5)

**Reviewer:** AI agent 2 · **Date:** 2026-12-29 · **Verified at:** `review/replication-v2-r2` HEAD `25ac1819` (base `e44e79f0`; production diff confined to `MultiWorkerServer.java`, `VeloUserDataInSocket.java`, `WGroup.java`, `Request.java` + design docs `09_replication_design.md`, `11_multithreading_design.md`) · **Evidence log (untracked on disk):** `doc/bug_reviews/logs/20261229_020232_replication_v2_rereview2_agent2_bug_101.log` (sections `[A]`–`[G]`)

**Method.** The RED was independently re-derived in a throw-away `git worktree` (`/tmp/opencode/velo-bug101-rereview2`, `gradle.properties` and submodules copied in, removed after verification): checked out `0a43b10f`, restored `MultiWorkerServer.java` and `WGroup.java` from `0a43b10f~1` and turned `VeloUserDataInSocket.dropLastLsnBySlot` and `Request.recordWaitUnsatisfiableSlot` into API-only no-ops, kept all new tests, and ran all 6 new test features/blocks. Focused specs, JaCoCo (`scripts/jacoco_cover.py --src`), the field-access check (`scripts/test_field_access_check.sh --include-methods`), the 23-spec regression (`--rerun-tasks`), and the live `WAIT` differential (`20261228_204600_replication_v2_live_101_2_wait.sh` against Redis 7.2.11, jar rebuilt at HEAD) were all run fresh at `25ac1819`. No production code or tracked tests were modified.

### Per-commit verification (all four evidences)

| Concern | Commit | Commit hygiene | RED re-derived (worktree) | Focused GREEN at HEAD | JaCoCo & field check |
|---|---|---|---|---|---|
| C1 (Low, 101.2) | `0a43b10f` `fix: drop wait table entries of unsatisfiable slots with the reply` | ✓ 1 concern = 1 commit; lowercase one-line `fix:`; minimal diff (4 Java, 2 design docs, 4 Groovy specs); `git diff --check e44e79f0..0a43b10f` clean; both design-doc edits match the code | **YES** (`[B]`) — **6 tests completed, 6 failed** (`SpockComparisonFailure` on every new test/block: `MultiWorkerServerTest.groovy:1007` multi-worker e2e, `:3529` single-worker, `VeloUserDataInSocketTest.groovy:166`, `WGroupTest.groovy:486`, `:573`, `RequestTest.groovy:135`) | **YES** (`[C]`) — `WGroupTest` 13/13, `MultiWorkerServerTest` 41/41, `VeloUserDataInSocketTest` 4/4, `SocketInspectorTest` 21/21, `RequestTest` 3/3 → **82/82 green** (`BUILD SUCCESSFUL in 40s`) | **YES** (`[D]`, `[E]`) — `WGroup:106-142` 23/23 executable lines, all new guards 100% (`112` 2/2, `116` 4/4, `117` 2/2, `123` 2/2, `124` 2/2, `127` 2/2, `141` 2/2; only pre-existing defensive partials `134`/`135`); `WGroup:293-296` 3/3 (`293` 2/2); `MultiWorkerServer` `:630` 2/2, `:722` 4/4, `:748` 3/4 (1 missed arm = unreachable `e == null && r == null`, same as pre-existing `:745`), `dropUnsatisfiableWaitSlots:807-811` 4/4 (`808` 2/2); `VeloUserDataInSocket:140-143` 4/4 (`140` 2/2); `Request:295-305` 5/5 (`295` 2/2); field-access check **0/0** (207 files) |

### Adversarial audit

- **Ownership:** Verified every write to `lastLsnBySlot` happens on the net worker: `MultiWorkerServer.applyAttributions` and `dropUnsatisfiableWaitSlots` run on all three reply paths — single-worker sync (`:630-631`), multi-worker (`:722-723`), and single-worker async (`:748-749`) — before the `replyMode != on` gate (so `CLIENT REPLY OFF/SKIP` still drops), under `result instanceof Reply` / `e == null && reply != null` (so `WAIT_REPLICA_ERROR` is included), exactly once per `WAIT`. `SocketInspector.applyWriteAttributionOnNetWorker` hops to `veloUserData.netWorkerEventloop`. `WGroup` only appends to per-request `Request.waitUnsatisfiableSlots` and never writes the table.
- **Completeness:** `WGroup.cmdWait` (`:111-142`) iterates every entry in `lastLsnBySlot`, records every unsatisfiable slot (`oneSlot != null && oneSlot.isAsSlave()`, or `registry == null` covering released and registry-less slots), preserves the rule reply of the first such slot met, and returns it synchronously after the loop. `RoleController.isSlave()` (`:94`) still returns early before reading the table without dropping (safe: a later promotion rebases every slot).
- **The unconditional drop:** Verified sound. When `unsatisfiableReply != null`, `WGroup.cmdWait` returns synchronously (zero window on single-worker). On multi-worker, `isConnectionStateCommand("wait")` (`MultiWorkerServer.java:832-840`) makes `WAIT` a pipeline barrier in `handlePipelineSegmented` (all preceding commands finish and apply attributions before `WAIT` is dispatched; no later command in the pipeline is dispatched until `WAIT`'s promise — including `dropUnsatisfiableWaitSlots` — completes); ActiveJ `ChannelSupplier.mapAsync` (`:997`) processes pipelines sequentially per socket; and blocking-delivery hops (`SocketInspector.applyWriteAttributionOnNetWorker`, called by `BGroup:1591` and `BlockingList:524/576`) invoke `afterAttribution` (which completes the blocked command's `AsyncReply`) strictly *after* `recordLastLsn` runs on the net worker. No attribution for that socket can therefore land between `WGroup.cmdWait`'s read and `MultiWorkerServer.dropUnsatisfiableWaitSlots`.
- **Ruling on the mixed case (released + as-slave written slots both present):** **Accepted as documented residual risk** (non-blocking). Because `lastLsnBySlot` is a `Map.copyOf` snapshot whose iteration order varies per JVM run, the rule reply (`0` vs `WAIT_REPLICA_ERROR`) depends on whichever unsatisfiable slot is met first. This was pre-existing before `0a43b10f`, neither reply over-claims durability, both entries are recorded and dropped in that single `WAIT`, and deterministic precedence (e.g. replica error over `0`) can be a one-line polish later if ever wanted.
- **101.2 intact & live `WAIT` differential at HEAD (`[G]`, jar rebuilt from `25ac1819`):**
  ```text
  ### VELO                   WAIT 1 30    -> 0   after    31.2 ms   (master offset=318, replica acked offset=222)
  ### REDIS 7.2.11           WAIT 1 30    -> 0   after    98.4 ms   (master offset=133, replica acked offset=53)
  ### VELO                   WAIT 1 1000  -> 0   after  1000.3 ms   (master offset=343, replica acked offset=222)
  ### REDIS 7.2.11           WAIT 1 1000  -> 0   after  1003.1 ms   (master offset=170, replica acked offset=53)
  ### VELO                   WAIT 1 500   -> 0   after   499.8 ms   (master offset=368, replica acked offset=222)
  ### REDIS 7.2.11           WAIT 1 500   -> 0   after   501.0 ms   (master offset=207, replica acked offset=53)
  ### VELO                   WAIT 1 2000  -> 1   after     0.5 ms   (master offset=418, replica acked offset=418)
  ### REDIS 7.2.11           WAIT 1 2000  -> 1   after     0.1 ms   (master offset=207, replica acked offset=207)
  ### replica has k1 now: velo=b'v1' redis=b'v1'
  ```
  Retried `WAIT` matches Redis 7.2.11 line for line; `replId` binding and the spec path (`execute()` with no request) are unchanged.
- **The tests:** All new tests assert real behaviour and failed RED on the pre-fix code; zero existing expectations were changed or weakened.
- **23-spec regression at HEAD (`[F]`, `[F2]`, `--rerun-tasks`):** **381/382 passed** in the combined run (1 failure: the known `OneSlotTest.test get short type` isolation flake — `oneSlot.getShortType(...) == -1` instead of `1`); **`OneSlotTest` rerun isolated passed 48/48** (`0 failures, 0 errors`), giving **382/382 green** across all 23 specs.

### Re-review 2 — verdicts

| Commit | Verdict |
|---|---|
| `0a43b10f` (C1 — Low, 101.2) | **ACCEPTED** |
| `d659ffad` (101.2) | **ACCEPTED with `0a43b10f`** — C1 is closed; `replId`-at-attribution deviation and mixed-case rule-reply order accepted as residual risk |
| `72e276ff` (101.1), `85f7d9ce` (101.4), `4096945d` (101.5), `90f1078e` (101.3) | **ACCEPTED** (stage 5 re-review 1; untouched since `e44e79f0`, regression green) |

**Closure:** All five findings (101.1–101.5) and the stage-5 follow-up C1 (`0a43b10f`) are `fixed` and **ACCEPTED**. **Round 2 is CLOSED.**

## Residual Risk

*(refreshed at round 2 closure, 2026-12-29)*

What remains unverified or accepted by design:

1. **101.2 — `replId` is bound at attribution time, not at write time (agreed-constraint deviation, accepted).** `applyAttributions` reads `SocketInspector.currentSlotReplId(slot)` when the reply is produced (`MultiWorkerServer.java:770-783`, `SocketInspector.java:126`), not at `BaseCommand.recordWrite:197`. If a `SeqBinlog.rebase()` lands inside the reply's flight window the entry becomes `(new replId, old-stream LSN)`: not superseded, `WAIT` stalls on the old LSN and `Math::max` clamps new-stream LSNs until the stream passes it (`probe W2`). False negatives only — an old-stream acknowledgement never satisfies a `WAIT` (`DownstreamRegistry.java:575-576`, `probe W3`) and a replica on the new id holds the snapshot that contains the write. Every `rebase()` caller is write-fenced (`commitAsMasterRole` behind `RoleController:863`/`:932`) or runs on a slot that rejects client writes (`UpstreamSession.java:697-702`), so the window needs a net worker that leaves a queued task unrun for a whole fenced transition; not reachable by input. Follow-up (non-blocking): carry `replId` on `Request.recordWrite` / `WriteAttribution`.
2. **101.2 / C1 — mixed-case rule reply order & unit-only C1 verification (accepted).** When a connection holds written entries for both a released slot and an as-slave slot simultaneously, `WGroup.cmdWait` iterates `Map.copyOf`'s per-JVM iteration order and returns the first rule reply met (`0` or `WAIT_REPLICA_ERROR`); pre-existing behaviour, both entries are dropped in that `WAIT`, and neither reply over-claims durability (deterministic precedence is an optional one-line follow-up). C1 itself is verified in-process through the real multi-worker and single-worker net-worker paths (`MultiWorkerServerTest`), not via a live cluster reshard (`clusterx setslot`).
3. **101.1 — per-unit memory residency of the snapshot reader.** One WAL-group unit materialises 32 buckets' items at once: measured 33,527,257 B (511 big-string chunks) at HEAD vs 1,049,851 B (16 chunks) before the fix for the same 512 × 64 KiB big strings of one group (`probe F`). Negligible for small values, visible for big-string-dense slots under a small heap, multiplied by the number of concurrent full syncs of a slot. A follow-up can restore the old residency while keeping atomicity (capture the WAL at the first bucket of the group, scan one bucket per unit, emit the captured entries after the last bucket).
4. **101.4 / 101.5 — unit-only verification.** No multi-process crash test (`kill -9` during `PREPARING`) was run by either agent; the live-abort path is verified with a real filesystem fault on real 2-slot `LocalPersist` slots through the production `LocalPersistSlotRoleOperations`, and the crash windows from crafted on-disk states (`RoleTransitionState.Store`) with the real `RoleController` — mine: `probe R1`–`R3`.
5. **101.4 — a failed rollback ends `FAILED_FENCED`, and that state is sticky across restarts.** The node stays fenced with the error surfaced, `role()` reports `MASTER` although the `SLAVE` prior is on disk (pre-existing `FAILED_FENCED` semantics), and an operator must re-issue the command; before this fix the same fault left `ABORTED` on disk with a slot silently orphaned live. Accepted as the fail-loudly posture of round 1.
6. **101.5 — the promotion flavour of the crash window stays open by design.** For a `MASTER` target with a `MASTER`/null prior the startup rollback still covers `preparedSlots` only and is a no-op for that prior (round-1 residual #4); a slot whose `prepareForMasterRole` persisted `readonly=true` before the crash boots readonly on an unfenced master until an operator re-runs the promotion (`probe R3` row 4).
7. **"Roll back all slots" / `rollbackSlotOnAbort` restore `binlogOn=true` regardless of the slot's configured value** (`persistConfig` default is `false`, `LocalPersist.java:436`; `probe R4`). Pre-existing semantics for prepared slots and for `commitAsMasterRole`; now uniform across the node after an interrupted demotion. A "restore the configured value" change belongs to the persist layer.
8. **Uncovered defensive code, unchanged in kind by this round:** `RoleController` `persistErr` catches `:1055-1058`, `:1145-1147`, `:1165-1167`; `LocalPersistSlotRoleOperations.rollbackSlotOnAbort:187-190`; `SnapshotReader` null/terminal guards `:200-202`, `:210`, `:219`, `:244-245`, `:247-248`, `:272-274`; `SocketInspector.currentSlotReplId:152-157` null arms (unreachable from `applyAttributions`); `MultiWorkerServer:748` `e == null && r == null` (unreachable, same as pre-existing `:745`).
9. **101.3 — `ROLE` is pinned to the first slot's worker and reports that slot's replication view** (the convention `INFO` already uses); on an unassigned cluster node it answers `master 0 []`. All `ROLE` traffic of a node now serialises on one slot worker — O(replicas), no slot-local mutation.
10. **Hygiene carried forward:** the stale comment/simulation of the removed clear in `WGroupTest.groovy:454-456`; the now test-only `VeloUserDataInSocket.clearLastLsnBySlot()` with a stale javadoc; out of this module's scope, `KeyBucketFdReadWrite.cleanUp()` sizing its `munmap` from the live global config (`KeyBucketFdReadWrite.java:238-240`).

## Summary

| # | Finding | Severity | Class | Verdict | Disposition |
|---|---|---|---|---|---|
| 101.1 | `SnapshotReader` scans `BUCKETS` before `WAL` across paginated batches — silent key loss / stale values / resurrected deletes on mid-snapshot `doPersist` | High | Correctness | `CONFIRMED (reproduced)` (Spock + 5 live two-process runs; window refined) | `fixed` (`72e276ff`) — stage 5 re-review ACCEPTED |
| 101.2 | `MultiWorkerServer.clearWaitTableIfWait` clears `lastLsnBySlot` after timed-out `WAIT` — retried `WAIT` returns false positive for unreplicated writes | Medium | Redis protocol compatibility | `CONFIRMED (reproduced)` (Spock + live differential vs Redis 7.2.11) | `fixed` (`d659ffad` + C1 `0a43b10f`) — stage 5 re-review 2 ACCEPTED (`replId`-at-attribution deviation & mixed-case rule-reply order accepted as residual risk) |
| 101.3 | `RGroup.parseSlots` omits `"role"` — random worker routing throws `IllegalStateException` on empty cluster workers and returns non-monotonic offsets | Medium | Correctness | `CONFIRMED (reproduced)` (Spock + live standalone 2×2 + live cluster worker; needs `slotWorkers >= 2`) | `fixed` (`90f1078e`) — stage 5 re-review ACCEPTED |
| 101.4 | `RoleController.abortBeforeCommit` skips slot whose `prepareSlotFor*` threw partway through — leaves slot orphaned or stuck readonly until an operator retries or restarts | Medium | Correctness | `CONFIRMED (reproduced)` (real `IOException`, no mock; not permanent) | `fixed` (`85f7d9ce`) — stage 5 re-review ACCEPTED |
| 101.5 | *(agent 2, adopted)* startup rollback of an interrupted `MASTER → SLAVE` demotion trusts `preparedSlots` — slot stays readonly/unreadable on a node that boots as `MASTER` | Medium | Correctness | `CONFIRMED (reproduced)` (Spock; adopted in Stage 3) | `fixed` (`4096945d`) — stage 5 re-review ACCEPTED |
