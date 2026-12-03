# Bug 97 — Cross-Thread Data-Race Sweep After Bug 96 (Round 1)

**Module:** cross-cutting: `io.velo.command.MyRDBVisitorEventListener`, `io.velo.command.LGroup` (`load-rdb`), `io.velo.repl.cluster.{MultiShard,Shard,Node}`, `io.velo.MultiWorkerServer` (`checkClusterSlot`), `io.velo.persist.LocalPersist` (`initSlotsAgainAfterMultiShardLoadedOrChanged`), `io.velo.SocketInspector` / `io.velo.command.WGroup` (`WAIT`), `io.velo.persist.index.KeyAnalysisHandler`, `io.velo.Debug`, `io.velo.command.FGroup` (`FLUSHDB`)
**Round:** 1
**Author:** AI agent 1
**Reviewer:** AI agent 2
**Status:** fix stage complete — 5 fixed (97.1, 97.4, 97.5, 97.6, 97.7), 2 deferred to design Phase 3 (97.2, 97.3) — pending AI agent 2 re-review
**Reviewed commit:** `3b3f7466` (`main`)
**Scope of this round:** residual bugs of the Bug 96 families that the per-request `BaseCommand` allocation and the target-slot worker-service lookup did **not** remove:

- Bug 96.1 family — slot-owned / worker-owned state touched from a thread that does not own it (closures, slotless commands on a random worker, shared cluster metadata).
- Bug 52.2 family — async results consumed on the wrong thread or dropped.

> Delta declaration: round 1. Cross-references closed rounds without re-reporting them:
> - `bug_96_base_command_reuse_data_race_review_round_1.md` (per-request `BaseCommand`, `xxxForSlot` worker services — closed)
> - `bug_52_activej_usage_review_round_1.md` (socket/reactor affinity — closed; Finding 3 residual re-listed here as 97.7)
> - `bug_36_multithreading_review_round_4.md` (shutdown, per-WAL bulk load, COW dict prefix list — closed)

## Method

1. Enumerated every closure hand-off site in `src/main/java`, `src/main/groovy`, `dyn/src`: `.asyncCall(` 31, `.asyncRun(` 21, `.asyncExecute(` 27, `.doSthInSlots(` 8, `whenComplete(` 52, `Promise.ofFuture` 12, `Reactor.getCurrentReactor` 12, `SettablePromise` 4.
2. For each site determined the executing thread (owner / foreign slot worker / net worker / index worker / primary reactor / Groovy scheduler) and the state captured by the closure.
3. Grepped the remaining direct uses of the worker-owned services (`snowFlake`, `compressStats`, `trainSampleJob`, `sampleToTrainList`) to confirm the Bug 96.1 routing has no command-layer leftovers.
4. Checked every slotless command path (random worker) for direct access to slot-owned or process-shared mutable state.

Baseline facts used below (verified at the reviewed commit):

- Slotless commands go to a random slot worker: `MultiWorkerServer.java:637-639`.
- `OneSlot.put(...)` (6-arg private) calls `checkCurrentThreadId()` first: `OneSlot.java:2270-2272`; the guard throws `IllegalStateException("Thread id not match, ...")`: `OneSlot.java:1599-1603`.
- `BaseCommand.set(...)` → `putToOneSlot(...)` → `oneSlot.put(...)`: `BaseCommand.java:1381-1391`.
- All `VeloUserDataInSocket` fields are `volatile` (`VeloUserDataInSocket.java:64,78,92`).
- `MultiShard` accessors are `synchronized` methods on the `MultiShard` instance (`getShardBySlot` `MultiShard.java:74`, `mySelfShard` `:152`, `saveMeta` `:268`); `getShards()` is **not** synchronized (`:64-66`).

---

## Finding 1 (Bug 97.1): `load-rdb` writes list keys from the loading (random) slot worker without handing off to the slot owner

**Severity:** High (multi-worker deployments, `slotWorkers > 1`)
**Class:** Concurrency — Bug 96.1 family (slot-owned state mutated off the owner thread)
**Status:** `REFINED` — **fixed** (`81cc42b9` hand-off + TTL, `7ec164fc` list TTL, `3a00b5f7` truncation,
`c5b741f0` promise hand-off and `AsyncReply` after all owner writes; see *Fix Log*)

### Cited files / lines

```java
// src/main/java/io/velo/command/MyRDBVisitorEventListener.java:56-70
var slotWithKeyHash = lGroup.slot(key);
var oneSlot = localPersist.oneSlot(slotWithKeyHash.slot());
...
if (event instanceof BatchedKeyStringValueString s) {
    oneSlot.asyncExecute(() -> {                 // handed off to the owner — correct
        lGroup.set(s.getValue(), slotWithKeyHash, 0, ttl);
    });
} else if (event instanceof BatchedKeyStringValueList l) {
    var rl = new RedisList();
    ...
    LGroup.saveRedisList(rl, slotWithKeyHash, lGroup, dictMap);   // direct call, no hand-off
```

```java
// src/main/java/io/velo/command/LGroup.java:443-456 — static saveRedisList
static void saveRedisList(RedisList rl, SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand, DictMap dictMap,
                          long expireAt) {
    if (rl.isEmpty()) {
        baseCommand.removeDelay(slotWithKeyHash);
        return;
    }
    ...
    baseCommand.set(rl.encode(preferDict), slotWithKeyHash, CompressedValue.SP_TYPE_LIST, expireAt);
}
```

```java
// src/main/java/io/velo/command/LGroup.java:1193-1224 — loadRdb runs the parse loop inline
var eventListener = new MyRDBVisitorEventListener(this);
r.addEventListener(new ValueIterableEventListener(batchSize, eventListener));
r.open();
```

```java
// src/main/java/io/velo/persist/OneSlot.java:2270-2272
private void put(@NotNull String key, int bucketIndex, @NotNull CompressedValue cv,
                 boolean isFromMerge, boolean ignoreReadonly, boolean appendToBinlog) {
    checkCurrentThreadId();
```

```java
// redis-replicator 3.10.0, ValueIterableEventListener.java:116-135 (library, verified from the sources jar)
while (it.hasNext()) {
    try {
        next.add(it.next());
        if (next.size() == batchSize) {
            if (prev != null)
                listener.onEvent(replicator, list(lkv, prev, batch++, false));   // inside the try
            prev = next;
            next = new ByteArrayList(batchSize);
        }
    } catch (IllegalStateException ignore) {                                    // swallows the guard exception
        // see ValueIterableRdbVisitor.QuickListIter.next().
    }
}
final boolean last = next.isEmpty();
if (prev != null) listener.onEvent(replicator, list(lkv, prev, batch++, last)); // outside the try
if (!last) listener.onEvent(replicator, list(lkv, next, batch++, true));        // outside the try
```

### Root cause

`load-rdb` has no entry in `LGroup.parseSlots`, so it is slotless and `handle()` runs on a random slot worker (`MultiWorkerServer.java:637-639`). `loadRdb()` parses the RDB file synchronously on that thread (`LGroup.java:1217`). Every other value type is dispatched with `oneSlot.asyncExecute(...)`, but the **list** branch calls `LGroup.saveRedisList(...)` directly (`MyRDBVisitorEventListener.java:70`). That reaches `BaseCommand.set(...)` → `putToOneSlot(...)` → `OneSlot.put(...)`, whose first statement is `checkCurrentThreadId()`. For every list key whose slot is owned by another worker the guard throws `IllegalStateException`.

This was already noted in the Bug 96 review under "Notes / non-findings" ("Line 64 calls `LGroup.saveRedisList(...)` directly without `oneSlot.asyncExecute(...)`") as a follow-up; it is still present at the reviewed commit.

### Trigger / impact

Reproducible with `slotWorkers >= 2` and an RDB that contains list keys (≈ `(slotWorkers-1)/slotWorkers` of them land on foreign slots):

1. **Lists with ≤ 10 000 elements** (single batch): the final `listener.onEvent(...)` call is outside the library's `try`, so the `IllegalStateException` propagates out of `r.open()`. `RequestHandler.handle` turns it into an error reply (`Thread id not match, ...`) and the load **aborts midway**: keys already queued to their owners are written, the rest of the file is never read, and the client gets an error instead of a count.
2. **Lists with > 10 000 elements**: the non-final batches are delivered inside the library's `try { ... } catch (IllegalStateException ignore)`, so the guard exception is **silently swallowed** and those batches are dropped; only the last batch (outside the `try`) throws or is written. Silent partial load.
3. Even when the thread matches (the key happens to be on the loading worker's own slot), the direct write runs **immediately** while earlier keys for the same slot are still queued on the owner, so the relative order of writes to one slot is not the file order.

### Adjacent non-threading defect spotted in the same branch (verify separately)

Each batched list event creates a fresh `RedisList` holding only that batch and `saveRedisList` **replaces** the key's value (`baseCommand.set(...)`), so a list with more than `batchSize` (10 000) elements is truncated to its last batch even on a single-worker deployment. The comment at `LGroup.java:1213` ("because batch is append not replace") suggests the author assumed append semantics.

### Suggested fix direction

- Dispatch the list branch like the others: `oneSlot.asyncRun(() -> LGroup.saveRedisList(rl, slotWithKeyHash, lGroup, dictMap))` (use `asyncRun`, not `asyncExecute`, so the failure of the queued write can at least be logged).
- Do not rely on the library swallowing `IllegalStateException`; if a batch is dropped, log it and reflect it in the returned count.
- For the truncation: accumulate batches per key and write once on the last batch (the listener already receives `isLast` via the batch flags), or append with `RPUSH` semantics on the owner.

---

## Finding 2 (Bug 97.2): Cluster topology (`Shard`, `Node`, `MultiShard.shards`) is mutated without synchronization while every net worker reads it on the request hot path

**Severity:** Medium (cluster mode)
**Class:** Concurrency — shared mutable state without safe publication
**Status:** `DEFERRED to design Phase 3 (docs/plans/2026-12-02-thread-ownership-model-design.md, Revision 1 items 4 and 11) — not fixed`

### Cited files / lines

```java
// src/main/java/io/velo/repl/cluster/Shard.java:118, 138-146
private ArrayList<Node> nodes = new ArrayList<>();
...
public @Nullable Node master() {
    for (var node : nodes) {          // unsynchronized iteration of a plain ArrayList
        if (node.isMaster) {          // plain boolean field
            return node;
        }
    }
    return null;
}
```

```java
// src/main/java/io/velo/repl/cluster/Node.java:140-146
boolean isMaster;
int slaveIndex;
String host;
int port;
boolean isMySelf;
private String followNodeId;
```

```java
// src/main/java/io/velo/repl/cluster/MultiShard.java:57, 64-66
private final ArrayList<Shard> shards = new ArrayList<>();
public @NotNull ArrayList<Shard> getShards() {   // live list, no lock, no copy
    return shards;
}
```

```java
// src/main/java/io/velo/MultiWorkerServer.java:376-426 — runs on the net worker for every keyed request
ErrorReply checkClusterSlot(ArrayList<BaseCommand.SlotWithKeyHash> slotWithKeyHashList) {
    var multiShard = LocalPersist.getInstance().getMultiShard();
    var mySelfShard = multiShard.mySelfShard();
    ...
        var expectRequestShard = multiShard.getShardBySlot(toClientSlot);
    ...
        var master = movedToShard.master();                       // iterates Shard.nodes off the lock
        return ErrorReply.clusterMoved(movedToClientSlot, master.getHost(), master.getPort());
```

```groovy
// dyn/src/io/velo/command/ClusterxCommand.groovy — CLUSTER commands are slotless → a different worker per call
954:  mySelfShard.nodes.remove(mySelfNode)                        // plain ArrayList, no lock
963:  toShard.nodes << mySelfNode
966:  mySelfNode.master = false
967:  mySelfNode.followNodeId = nodeId
1094: multiShard.shards << new Shard(nodes: [node])               // getShards() live list
1382: toShard.importMigratingSlot = Shard.NO_MIGRATING_SLOT
1383: toShard.exportMigratingSlot = Shard.NO_MIGRATING_SLOT
```

```groovy
// dyn/src/io/velo/command/ManageCommand.groovy — written on one slot worker ...
594-598: def importShard = localPersist.multiShard.mySelfShard()
         if (importShard != null && importShard.importMigratingSlot != Shard.NO_MIGRATING_SLOT ...
610-613: controlSlot.asyncRun(() -> { mySelfShard.importMigratingSlot = toClientSlot })
695:     importShard.importMigratingSlot = Shard.NO_MIGRATING_SLOT
// ... and read on another worker in ClusterxCommand.groovy:522, 567, 686
```

### Root cause

Only the `MultiShard` methods are `synchronized`. The objects they return (`Shard`, `Node`) are plain mutable Java beans that are shared by **all** net workers (request gating) and **all** slot workers (`CLUSTER *` / `manage slot ... migrate_*` are slotless and land on a random worker), but are treated as if they were thread-confined:

- `Shard.nodes` is a plain `ArrayList`; `ClusterxCommand` removes/appends nodes directly (`:954`, `:963`) while `checkClusterSlot` → `Shard.master()` iterates it on every net worker.
- `multiShard.shards << ...` (`ClusterxCommand.groovy:1094`) mutates the live internal list through the unsynchronized `getShards()`.
- `Node.isMaster/host/port/followNodeId` and `Shard.importMigratingSlot/exportMigratingSlot/migratingToHost/migratingToPort` are plain fields: written on whichever slot worker runs the topology command, read on other slot workers and on every net worker, with no `volatile` and no common lock.

### Trigger / impact

- A `clusterx replicate ...` / `setnodeid` running concurrently with normal traffic: a net worker executing `Shard.master()` can hit `ConcurrentModificationException` inside `checkClusterSlot`, which fails the request with an internal error. `checkClusterSlot` is on the hot path of every keyed command in cluster mode.
- Right after a role change (`node.master = true/false`, `:326-331`, `:966`, `:1091`) a net worker may keep answering `MOVED` with the **old** master because the plain field write is not yet visible.
- `importMigratingSlot` / `exportMigratingSlot` guards (`ClusterxCommand.groovy:522, 686`, `ManageCommand.groovy:596-598, 678`) may read a stale value on a different worker, so a second concurrent import or a `cancel` can be wrongly accepted or rejected.
- `saveMeta()` serializes the same live `shards` graph (`MultiShard.java:276`) while another worker mutates it; the persisted topology can contain a torn view.

### Suggested fix direction

Publish the topology as an immutable snapshot, the same pattern already used for `AclUsers`:

1. Build a `Topology` record (`List<Shard>` with immutable `List<Node>` and immutable `Node`) and hold it in `AtomicReference<Topology>` inside `MultiShard`.
2. `getShardBySlot` / `mySelfShard` / `getShards` read one snapshot; `checkClusterSlot` works on the snapshot, so the hot path takes no lock and never sees a half-applied change.
3. Topology commands do copy-on-write under the existing `synchronized` writer methods, then `saveMeta()` + publish. This also removes the lock from the request path (see Finding 3).

---

## Finding 3 (Bug 97.3): `MultiShard.saveMeta()` holds the `MultiShard` monitor across JSON serialization, an atomic file write and slot re-initialization, and the re-initialization touches foreign slots

**Severity:** Medium (cluster mode; availability/latency plus a Bug 96.1-family off-thread mutation)
**Class:** Concurrency — lock scope on the request path + slot-owned state touched off the owner thread
**Status:** `DEFERRED to design Phase 3 (docs/plans/2026-12-02-thread-ownership-model-design.md, Revision 1 items 4 and 11) — not fixed`

### Cited files / lines

```java
// src/main/java/io/velo/repl/cluster/MultiShard.java:268-288
public synchronized void saveMeta() throws IOException {
    saveMeta(true);
}
private void saveMeta(boolean bumpMyEpoch) throws IOException {
    ...
    var metaBytes = OBJECT_MAPPER.writeValueAsBytes(tmp);
    var metaFile = new File(persistDir, metaFileName);
    Utils.writeAtomically(metaFile, metaBytes);
    clusterMyEpoch = nextMyEpoch;
    ...
    var localPersist = LocalPersist.getInstance();
    localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged();   // still inside the synchronized block
}
```

```java
// src/main/java/io/velo/repl/cluster/MultiShard.java:74 — same monitor, called by every net worker
public synchronized @Nullable Shard getShardBySlot(int toClientSlot) {
```

```java
// src/main/java/io/velo/persist/LocalPersist.java:511-526
public void initSlotsAgainAfterMultiShardLoadedOrChanged() throws IOException {
    for (var oneSlot : initializedOneSlots()) {          // every slot, not only the caller's
        oneSlot.clearGlobalMetricsCollect();
    }
    var firstOneSlot = firstOneSlot();
    if (firstOneSlot != null) {
        firstOneSlot.addGlobalMetricsCollect();
        if (!ConfForGlobal.initDynConfigItems.isEmpty()) {
            for (var entry : ConfForGlobal.initDynConfigItems.entrySet()) {
                firstOneSlot.getDynConfig().update(entry.getKey(), entry.getValue());   // slot-owned, foreign thread
            }
        }
    }
}
```

```java
// src/main/java/io/velo/persist/DynConfig.java:281-284 — afterUpdate runs on the calling thread
case BigKeyTopK.KEY_IN_DYN_CONFIG -> {
    oneSlot.initBigKeyTopK(Integer.parseInt(value.toString()));
```

### Root cause

`saveMeta()` is called by every topology command (`ClusterxCommand.groovy:276, 293, 335, 383, 969, 1101`), which run on a random slot worker. The whole body is `synchronized` on the `MultiShard` instance — the same monitor that `getShardBySlot` / `mySelfShard` take on every net worker for every keyed request (`MultiWorkerServer.java:378-397`). While one slot worker serializes the topology, writes the meta file atomically and re-initializes slots, **all net workers block** on `checkClusterSlot`.

The trailing `initSlotsAgainAfterMultiShardLoadedOrChanged()` then runs on the calling worker and iterates **all** initialized slots. The `globalGauge` part is harmless (`SimpleGauge.rawGetterList` is a `CopyOnWriteArrayList`, `SimpleGauge.java:40`), but `firstOneSlot.getDynConfig().update(...)` executes the slot-owned `afterUpdate` callbacks (`initBigKeyTopK`, type-limit statics) on a thread that does not own slot 0.

### Trigger / impact

- Any `CLUSTER SETSLOT` / `CLUSTER SETNODES` / failover: for the duration of JSON serialization + `writeAtomically` (temp file, fsync, rename) + slot re-init, every request on every net worker stalls. With a slow disk this is a cluster-wide latency spike triggered by a control-plane command.
- With `initDynConfigItems` configured, slot 0's `BigKeyTopK` is replaced from a foreign thread (`volatile` field replace, `OneSlot.java:1261, 1272-1276` — benign today, but it is the Bug 96.1 pattern with no guard).

### Suggested fix direction

- Shrink the critical section: serialize + write the file **outside** the monitor (build an immutable snapshot under the lock, release, then write), or move `saveMeta` to the primary eventloop / a dedicated control thread.
- Drop the per-request lock entirely by adopting the snapshot design from Finding 2.
- Run `initSlotsAgainAfterMultiShardLoadedOrChanged()` per slot through `oneSlot.asyncRun(...)` (owner thread), as `cleanUpAsync()` already does.

---

## Finding 4 (Bug 97.4): `WAIT` reads a torn `(lastSetLsn, lastSetSlot)` pair because cross-slot writes update the same client socket concurrently from several slot workers

**Severity:** Medium-Low
**Class:** Concurrency — Bug 96.4 family (per-socket write attribution)
**Status:** `REFINED` — **fixed** (`c57ea3b1` per-slot write table and the replica intersection,
`144d240b` `wait` as a pipeline barrier; see *Fix Log*)

### Cited files / lines

```java
// src/main/java/io/velo/SocketInspector.java:103-114 — two volatile writes, not atomic as a pair
public static void updateLastSetLsn(ITcpSocket socket, long lastSetLsn, short lastSetSlot) {
    ...
    veloUserData.lastSetLsn = lastSetLsn;
    veloUserData.lastSetSlot = lastSetSlot;
}
```

```java
// src/main/java/io/velo/BaseCommand.java:1394-1398 — called from whichever slot worker performs the write
private void updateLastSetLsnIfPresent(@NotNull OneSlot oneSlot, short slot) {
    var seqBinlog = oneSlot.getSeqBinlog();
    if (seqBinlog != null && oneSlot.getDynConfig() != null && oneSlot.getDynConfig().isBinlogOn()) {
        SocketInspector.updateLastSetLsn(socket, seqBinlog.headLsn(), slot);
    }
}
```

```java
// src/main/java/io/velo/command/MGroup.java:403-416 — one concurrent task per slot, all using the same socket
for (var entry : groupBySlot.entrySet()) {
    var oneSlot = localPersist.oneSlot(slot);
    var p = oneSlot.asyncRun(() -> {
        for (var one : subList) {
            set(one.valueBytes, one.slotWithKeyHash);
        }
    });
```

```java
// src/main/java/io/velo/command/WGroup.java:94-100
var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
var lastSetLsn = veloUserData.getLastSetLsn();
...
var oneSlot = localPersist.oneSlot(veloUserData.getLastSetSlot());
```

### Root cause

Each slot has its own binlog LSN sequence, so `WAIT` must consult the replicas of the **slot of the write** with the **LSN of that same write**. A cross-slot `MSET` / `DEL` / `INGEST` fans the write out to N slot workers in parallel; each one calls `updateLastSetLsn(socket, headLsn, slot)` on the client's socket. The two fields are written separately, so a concurrent reader (or a later interleaving) can observe `lastSetLsn` from slot A with `lastSetSlot` = slot B. The same applies to `lastSetSeq` / `lastSetSlot` (`SocketInspector.java:84-94`).

### Trigger / impact

`MSET k1 v1 k2 v2 ...` spanning two slots, immediately followed by `WAIT 1 1000` on the same connection (pipelined, which is the normal client pattern):

- With a mismatched pair, `WAIT` asks slot B's registry whether some replica has acked slot A's LSN. Since the two LSN spaces are unrelated, the count is wrong in both directions: it can report the replica as caught up when slot B's write is still in flight, or block until the timeout although both writes are replicated.
- The Bug 96.4 fix made the attribution correct **per write**; this finding is about the pair being inconsistent **across concurrent writes**.

### Suggested fix direction

- Track the last write per slot on the socket (`ConcurrentHashMap<Short, Long> lastLsnBySlot`, or a small array indexed by slot) and have `WAIT` require the replicas of every touched slot to reach their respective LSN; clear the map when `WAIT` completes. This also matches the Redis Cluster semantics of waiting for the writes of the current session.
- If the single-slot contract is kept intentionally, at least publish the pair atomically (one `AtomicReference<(slot, lsn)>` record, or pack both into one `AtomicLong`).

---

## Finding 5 (Bug 97.5): `KeyAnalysisHandler.addKey` increments a plain `long` from all slot worker threads

**Severity:** Low
**Class:** Concurrency — non-atomic counter shared by slot workers
**Status:** `CONFIRMED` — **fixed** (`3880e331`; see *Fix Log*)

### Cited files / lines

```java
// src/main/java/io/velo/persist/index/KeyAnalysisHandler.java:94
long addLoopCount = 0;
```

```java
// src/main/java/io/velo/persist/index/KeyAnalysisHandler.java:181-207 — called from BaseCommand.set / setCv on every slot worker
public void addKey(String key, int valueLengthHigh24WithShortTypeLow8) {
    if (isKeyAnalysisNumberFull) {
        return;
    }
    if (addLoopCount % doAddWhenAddLoopIncreaseCount != 0) {
        addLoopCount++;        // read-modify-write, no atomicity, no visibility guarantee
        return;
    }
    addLoopCount++;
    ...
    eventloop.submit(() -> { synchronized (dbLock) { ... addCount++; ... } });
}
```

### Root cause

`addKey` runs on the calling slot worker (`BaseCommand.java:1130, 1358`), i.e. concurrently on up to `slotWorkers` threads, but `addLoopCount` is a plain `long`. `addCount` and `isKeyAnalysisNumberFull` are `volatile` and the RocksDB write is under `dbLock` on the index thread, so only the sampling counter is affected.

### Trigger / impact

Under concurrent writes from several slot workers the increments are lost and the configured sampling ratio (`doAddWhenAddLoopIncreaseCount`) drifts upward (fewer keys sampled than configured); `GETKEYSINSLOT` / key analysis see a slightly thinner sample. No corruption, no crash.

### Suggested fix direction

Use a `LongAdder` or `AtomicLong` for `addLoopCount`, or compute the sampling decision per slot worker (each worker keeps its own counter).

---

## Finding 6 (Bug 97.6): `Debug` flags and the dyn-config type-limit statics are plain fields written on one slot worker and read on others

**Severity:** Low
**Class:** Concurrency — visibility only
**Status:** `REFINED` — **fixed** (`578e3908`, only `Debug.java:31, 37, 43`; see *Fix Log*)

### Cited files / lines

```java
// src/main/java/io/velo/Debug.java:31-43
public boolean logCmd = false;
public boolean logTrainDict = false;
public boolean logRestore = false;
```

```java
// src/main/java/io/velo/MultiWorkerServer.java:451 — read on net workers
if (debug.logCmd) {
```

```groovy
// dyn/src/io/velo/command/ManageCommand.groovy:1128-1129 — written on one slot worker
case 'logTrainDict' -> debug.logTrainDict = isOn
case 'logRestore' -> debug.logRestore = isOn
```

```java
// src/main/java/io/velo/persist/DynConfig.java:285-304 — static plain fields, read on every slot worker
case "type_zset_member_max_length" -> {
    RedisZSet.ZSET_MEMBER_MAX_LENGTH = Short.parseShort(value.toString());
}
case "type_list_max_size" -> {
    RedisList.LIST_MAX_SIZE = Short.parseShort(value.toString());
}
```

### Root cause

`manage debug log-switch` and `manage dyn-config set` execute on a slot worker; the flags they set are read on net workers and on other slot workers without any happens-before edge (`Debug` fields are plain booleans, the type limits are plain `public static` shorts). This is the same shape as Bug 36 Finding 2 (`Debug.bulkLoad`), minus the durability consequence.

### Trigger / impact

- `logCmd` toggled by `manage` may stay off (or on) on some net workers indefinitely; `logTrainDict`/`logRestore` likewise per slot worker. Observability only.
- After `dyn-config set type_list_max_size ...`, different slot workers can enforce different limits for an unbounded time, so the same command can succeed on one slot and be rejected on another.

### Suggested fix direction

Make the three `Debug` flags and the five type-limit statics `volatile` (they are flags/small integers, no read-modify-write), or route them through the existing COW `DynConfig` snapshot.

---

## Finding 7 (Bug 97.7): `FLUSHDB` / `FLUSHALL` still acknowledge before the key-analysis index is cleared (residual Bug 52 Finding 3)

**Severity:** Low
**Class:** Bug 52.2 family — async result dropped
**Status:** `CONFIRMED` — **fixed** (`788224f7`; re-listed, the Bug 52 doc has no review/fix log for Finding 3; see *Fix Log*)

### Cited files / lines

```java
// src/main/java/io/velo/command/FGroup.java:224-235
return localPersist.doSthInSlots(oneSlot -> {
    oneSlot.flush();
    return true;
}, resultList -> {
    var indexHandlerPool = localPersist.getIndexHandlerPool();
    if (indexHandlerPool != null) {
        indexHandlerPool.getKeyAnalysisHandler().flushdb();     // CompletableFuture<Void> discarded
    }
    return OKReply.INSTANCE;
});
```

```groovy
// dyn/src/io/velo/command/ClusterxCommand.groovy:461-491 — the only remaining reader of the index
def f = localPersist.indexHandlerPool.keyAnalysisHandler.filterKeys(null, count, ...)
```

### Root cause

`KeyAnalysisHandler.flushdb()` returns `eventloop.submit(this::clearAllKeysAfterAnalysis)` (`KeyAnalysisHandler.java:312-313`), a future completed on the index worker. The aggregator ignores it and returns `OK` immediately. `KEYS` no longer reads the index (it scans the real keyspace, `KGroup.java:103-108`), so the impact shrank since Bug 52, but `CLUSTER GETKEYSINSLOT` still does.

### Trigger / impact

`FLUSHALL` immediately followed by `CLUSTER GETKEYSINSLOT <slot> N`: until the index worker runs the clear, the reply still lists flushed keys; if the clear throws, the error is lost. Migration tooling that uses `GETKEYSINSLOT` to enumerate keys can chase keys that no longer exist.

### Suggested fix direction

Have the aggregator return an `AsyncReply` that completes when both the slot flushes and `flushdb()`'s future complete (complete the `AsyncReply`'s `CompletableFuture` from the index thread — it is thread-safe), or clear the index before the slot flush and await it.

---

## Summary

| # | Finding | Severity | Family | Primary risk | Verdict (AI agent 2) |
|---|---------|----------|--------|--------------|----------------------|
| 97.1 | `load-rdb` writes list keys from a random slot worker without hand-off | High (multi-worker) | 96.1 | Load aborts with `Thread id not match` or silently drops list batches | **REFINED** — real off-owner write, but the impact is *silent* loss of the list key (library swallows the guard exception), not an aborted load; also misses an off-thread `SnowFlake` mutation and a dropped list TTL |
| 97.2 | Cluster topology mutated unlocked while read on the request hot path | Medium (cluster) | shared state | `ConcurrentModificationException` in `checkClusterSlot`, stale `MOVED`, stale migration flags | **CONFIRMED** — all cited lines verified; no `synchronized` in `ClusterxCommand`/`ManageCommand`; `FailoverManager` only mutates *local* copies (note is accurate) |
| 97.3 | `saveMeta()` holds the `MultiShard` monitor across file I/O and touches foreign slots | Medium (cluster) | 96.1 + lock scope | All net workers stall during topology save; slot-owned `DynConfig` update off-thread | **CONFIRMED** — plus a second off-owner call site `ClusterxCommand.groovy:1284` the author missed |
| 97.4 | `WAIT` reads a torn `(lastSetLsn, lastSetSlot)` pair under cross-slot writes | Medium-Low | 96.4 | `WAIT` returns a wrong replica count (both directions) | **CONFIRMED** — pair really is two separate `volatile` writes/read; window is narrow but real; `lastSetSeq` half is dead state |
| 97.5 | `KeyAnalysisHandler.addKey` plain `long` counter across slot workers | Low | shared counter | Sampling ratio drift | **CONFIRMED** — field and both call sites verified |
| 97.6 | `Debug` flags / type-limit statics not `volatile` | Low | 36.2 (visibility) | Stale flags and limits across workers | **REFINED** — the three `Debug` flags are confirmed non-`volatile`, but the five type-limit statics are **already `volatile`** (`RedisZSet.java:26,36`, `RedisHashKeys.java:26,36`, `RedisList.java:23`) → that half of the finding is refuted |
| 97.7 | `FLUSHDB` ignores the index clear future | Low | 52.2 | `GETKEYSINSLOT` returns flushed keys transiently | **CONFIRMED** — the window is the whole RocksDB close/delete/recreate on the index eventloop |

## Notes / non-findings

Checked and found safe at the reviewed commit:

- **Worker-service routing has no command-layer leftovers.** Outside `BaseCommand`, `RequestHandler`, `OneSlot` and the persist classes' own `SnowFlake` fields, there is no direct reference to `snowFlake` / `compressStats` / `trainSampleJob` / `sampleToTrainList`; every cross-slot closure reaches them through `set` / `setCv` / `getValueBytesByCv`, which resolve the **target** slot's `RequestHandler` (`BaseCommand.java:426-454, 974, 1115, 1190-1195`).
- **`workerHandlerForSlot` fallback.** It returns `null` (and falls back to the origin worker's services) only when `byPassGetSet != null` or the slot is uninitialized; every production caller goes through `localPersist.oneSlot(slot)` first, which lazy-initializes, so the fallback is not reachable from a foreign thread in production. Worth a one-line assert in `set(...)` that `Thread.currentThread()` owns the slot.
- **Zstd contexts are indexed by the calling thread**, not by `workerId` (`Dict.java:238, 283` → `MultiWorkerServer.java:1789-1797`), so `this`-methods running on a foreign slot worker do not share a context. A non-slot thread would get `-1` and throw `ArrayIndexOutOfBoundsException`; no such call path exists today (all compression goes through slot-worker code).
- **Pub/Sub** writes are dispatched to each subscriber's eventloop (`SocketInspector.java:776-813`); the subscribe maps are `ConcurrentHashMap`.
- **`BlockingList` / `BlockingZSet`** registries: per-worker `Inner` (`HashMap` touched only by that worker via `getInner()`), `allWaiters` is a concurrent set, delivery is arbitrated by `AtomicBoolean`/`AtomicInteger`, and `removeBySocket` runs on each worker's eventloop.
- **`WGroup.wait`** dispatches registry reads to the slot owner (`WGroup.java:115-137`). `countDistinctReplicas()` (`:189-205`) reads every slot's `DownstreamSession` from the calling thread, but only `isInSnapshot()` / `announceAddr()` for a count — informational, not listed.
- **`CLIENT KILL`** closes on the socket's own reactor (`CGroup.java:552-560`, `SocketInspector.java:1013-1021`).
- **Groovy hot reload** (`RefreshLoader.refresh()` on the primary eventloop, `CachedGroovyClassLoader.Loader`): caches are concurrent/synchronized maps, Groovy compiles under its own `sourceCache` lock, and the `dyn/` command classes declare no static mutable state, so in-flight requests on an old class version are self-consistent.
- **`DynConfig.update`** is `synchronized` + `ConcurrentHashMap` + atomic file write; `ConfForGlobal` public statics are all `final` or `volatile`.
- **`FailoverManager` / `Guarder`** (Groovy scheduler + Curator threads) only talk to other nodes via Jedis/HTTP and do not touch local slot state.
- **Replication v2** (`UpstreamSession`, `TcpClient`) runs on the slot's own eventloop; `RoleController` uses `transitionLock` + atomics; `InfoCommand.replication()` reads only `currentThreadFirstOneSlot()`.

Adjacent non-threading issues spotted while reading (not counted as findings, for agent 2 to triage):

- `InfoCommand.server()` dereferences `localPersist.firstOneSlot()` without a null check (`InfoCommand.groovy:169-170`) while every other caller guards it (`AGroup.java:306-307`, `ManageCommand.groovy:606-609`, `FGroup.java:228-229`); in cluster mode on a node that does not own the first to-client slot, `INFO server` throws NPE.
- `load-rdb` truncates lists longer than the 10 000-element batch (see under Finding 1).
- `OneSlot.asyncExecute(...)` used fire-and-forget for writes (`MyRDBVisitorEventListener.java:61-138`, `MGroup.java:738-740`): a `ReadonlyException` raised on the owner is swallowed by the eventloop and never reported.

## Suggested fix order

1. 97.1 — one-line dispatch change, removes both an abort and a silent data loss on an admin path.
2. 97.2 + 97.3 together — the snapshot topology fixes both the race and the hot-path lock; 97.3's slot re-init can be split out first if the snapshot work is deferred.
3. 97.4 — small, self-contained change in `SocketInspector` / `WGroup`.
4. 97.5, 97.6, 97.7 — low-risk hardening, one commit each.

Per `AGENTS.md`, each confirmed bug fix should be handled separately with TDD, relevant focused tests, JaCoCo inspection for the changed lines/branches, and one commit per bug.

## Reviewer checklist (for AI agent 2)

- **97.1**: with `slotWorkers = 2`, seed a real `OneSlot` per worker (as in `LocalPersistTest`'s eventloop setup), call `loadRdb()` from a thread that owns slot 0 only, with an RDB containing a list key hashing to slot 1 and ≤ 10 000 elements → expect `IllegalStateException("Thread id not match ...")` out of `r.open()`; repeat with a > 10 000-element list → expect the command to return without error while the key is missing or truncated. Independently confirm `ValueIterableEventListener` swallow semantics from the 3.10.0 sources.
- **97.2**: hammer `checkClusterSlot(list)` from 2–4 threads while another thread repeatedly runs the body of `ClusterxCommand.replicate`/`setnodeid` (`nodes.remove` / `nodes <<`) → collect `ConcurrentModificationException`; alternatively assert with `jcstress`-style code review that `Node.isMaster` is a plain field.
- **97.3**: instrument `MultiShard.saveMeta()` with a slow `Utils.writeAtomically` (or a large `shards` list) and measure net-worker request latency during a `CLUSTER SETSLOT`; verify `initSlotsAgainAfterMultiShardLoadedOrChanged()` runs on the calling thread and calls `getDynConfig().update` for a slot it does not own (assert `oneSlot.isOwnedByCurrentThread()`).
- **97.4**: with two slot workers and binlog on, run `MSET kA v kB v` (different slots) concurrently many times, then read `lastSetLsn`/`lastSetSlot` and check that the LSN belongs to the slot (compare against `seqBinlog.headLsn()` of each slot); or add a temporary assertion inside `updateLastSetLsn` that the two writes are not interleaved.
- **97.5**: 4 threads × 100k `addKey` calls → `addLoopCount` < 400k.
- **97.6**: code review only (field declarations).
- **97.7**: `FLUSHALL` immediately followed by `CLUSTER GETKEYSINSLOT` in a loop with a slowed index eventloop → non-empty reply.

---

## AI Agent 2 Review Notes

Reviewer: AI agent 2 (MiniMax M3.1)
Date: 2026-12-02
Branch: main
Reviewed commit: 3b3f7466

Method: every cited file was re-opened at the cited line range, every call chain was re-traced from the
thread that owns it, and the redis-replicator 3.10.0 sources were re-extracted
(`/tmp/opencode/rrsrc/com/moilioncircle/redis/replicator/...`, from
`~/.gradle/caches/modules-2/files-2.1/com.moilioncircle/redis-replicator/3.10.0/1f6b1209.../redis-replicator-3.10.0-sources.jar`)
to settle the exception-propagation question in 97.1. No production code, test code or git state was
touched by this review.

Verdict counts: **5 CONFIRMED (97.2, 97.3, 97.4, 97.5, 97.7), 2 REFINED (97.1, 97.6), 0 REFUTED, 0 new `R1-N*` findings.**

| # | Verdict | Reviewer severity | One-line reason |
|---|---------|-------------------|-----------------|
| 97.1 | REFINED | High | Real off-owner write; but the load does **not** abort — the library swallows the guard exception, so the effect is *silent* loss of the list key |
| 97.2 | CONFIRMED | Medium | All cited lines verified; no lock anywhere on the topology writers |
| 97.3 | CONFIRMED | Medium | Monitor really spans JSON + fsync + slot re-init; second off-owner call site found |
| 97.4 | CONFIRMED | Medium-Low | Two separate `volatile` fields written and read separately; window is narrow but real |
| 97.5 | CONFIRMED | Low | Plain `long` incremented from every slot worker |
| 97.6 | REFINED | Low (narrower) | Only the three `Debug` flags are non-`volatile`; the five type-limit statics are **already `volatile`** |
| 97.7 | CONFIRMED | Low | Future really discarded; window is the whole RocksDB close/delete/recreate |

---

### Finding 97.1 — REFINED (Severity: High)

**Verification performed:**

1. **Cited lines are accurate.** `MyRDBVisitorEventListener.java:56-70` — the slot lookup (56-57) and the
   list branch (64-70) are exactly as quoted; every other value type is handed to `oneSlot.asyncExecute(...)`
   / `oneSlot.asyncRun(...)` (61-63, 78-80, 88-94, 104-106, 114-121, 128-130, 136-138) while the list branch
   calls `LGroup.saveRedisList(rl, slotWithKeyHash, lGroup, dictMap)` **directly** at line 70.
   `LGroup.java:443-456` is the 5-arg `saveRedisList` as quoted; `LGroup.java:1193-1224` is `loadRdb()` with
   the inline parse loop (`r.open()` at 1217) and the comment at 1213 ("because batch is append not replace")
   is at 1213 as quoted.
2. **`load-rdb` is slotless.** `LGroup.parseSlots` (`LGroup.java:188-239`) has no `load-rdb` branch and returns
   an empty list → `MultiWorkerServer.java:637-639` picks a random slot worker. Verified.
3. **The guard really trips.** `LGroup.saveRedisList` → `BaseCommand.set(byte[], SlotWithKeyHash, int, long)`
   (`BaseCommand.java:1175`) → `set(..., ignoreReadonly)` (`BaseCommand.java:1187`) → `putToOneSlot`
   (`BaseCommand.java:1381-1392`) → `OneSlot.put(...)` (`BaseCommand.java:1389`) → the private 6-arg
   `OneSlot.put` whose **first statement** is `checkCurrentThreadId()` (`OneSlot.java:2270-2272`), and
   `checkCurrentThreadId()` throws `IllegalStateException("Thread id not match, ...")`
   (`OneSlot.java:1599-1604`). `threadIdProtectedForSafe` is the owning worker's thread id
   (`LocalPersist.java:229`, `LocalPersist.java:332`, `OneSlot.java:2156`), so a foreign worker always fails.
4. **CORRECTION — the exception does *not* escape `r.open()`, so the load does *not* abort.** The RDB events
   are delivered through `RdbParser.parse()` → `replicator.submitEvent(event, ...)`
   (redis-replicator 3.10.0 `RdbParser.java:312`) → `AbstractReplicator.submitEvent`
   (`AbstractReplicator.java:188-198`), whose body is
   `try { dress(...); doEventListener(this, event); } catch (UncheckedIOException e) { throw e; } catch (Throwable e) { doExceptionListener(this, e, event); }`
   (lines 189-197). `doEventListener` (`AbstractReplicatorListener.java:87-92`) calls
   `listener.onEvent(...)` with no catch of its own, so the `IllegalStateException` raised inside
   `MyRDBVisitorEventListener.onEvent` is caught at `AbstractReplicator.java:195-196` and handed to the
   exception listener. `RedisRdbReplicator` adds the default listener
   (`RedisRdbReplicator.java`, constructor: `if (configuration.isUseDefaultExceptionListener()) addExceptionListener(new DefaultExceptionListener())`)
   and `Configuration.useDefaultExceptionListener` defaults to `true` (`Configuration.java:130`); the default
   listener only logs (`DefaultExceptionListener.java:30-33`). `RedisRdbReplicator.doOpen()` catches only
   `EOFException` (`RedisRdbReplicator.java:55-60`) — but it never sees the exception anyway.
   **Consequence: the load continues and the list key is silently not written** (the `OneSlot.put` guard is
   the first statement, so no partial write happens), and `updateKeyCount` is not incremented for that key
   either (the throw happens before `MyRDBVisitorEventListener.java:146`), so the returned count silently
   under-reports. The author's "the load aborts midway ... the client gets an error instead of a count" is
   therefore wrong; the correct impact is *silent data loss on an admin path*, with the stack trace only in
   the library's SLF4J log.
5. **CORRECTION — the author's scenario 2 ("> 10 000 elements ⇒ the exception is swallowed by the library's
   `try` and the batches are dropped ⇒ silent partial load") does not describe what happens.** In
   `ValueIterableEventListener.java:115-136` the list branch keeps `prev`/`next`; `prev` is only assigned
   *inside* the loop (line 125) and is first **delivered** at line 134 — *after* the loop and *outside* the
   `try { } catch (IllegalStateException ignore)` block (lines 120-131). For a list with fewer than
   `batchSize` elements the single delivery is line 135 (`!last`), also outside the `try`. The in-`try`
   delivery at line 124 only happens from the **third** batch onwards (i.e. > 2 × 10 000 elements), and even
   then the subsequent out-of-`try` delivery at line 134 re-throws. So in *every* case the guard exception is
   swallowed by `AbstractReplicator.submitEvent`, and the observable outcome is the same silent loss of that
   one key — not "only the last batch is written" and not an aborted load.
6. **CORRECTION — the error-reply attribution.** The `catch (Exception e) { return new ErrorReply(e.getMessage()); }`
   that the author attributes to `RequestHandler.handle` is in fact `LGroup.handle()`
   (`LGroup.java:265-271`); it only matters for exceptions that really escape, which (per point 4) the guard
   exception does not.

**Blind spots checked:**

- **An off-thread mutation of *worker-owned* state happens *before* the slot guard trips** (missed by the
  author). `BaseCommand.set` resolves the **target slot worker's** services
  (`BaseCommand.java:1190-1195` → `workerHandlerForSlot` (`BaseCommand.java:426-432`) →
  `OneSlot.getRequestHandler()` (`OneSlot.java:650-654`), bound in `LocalPersist.java:234`) and then calls
  `activeSnowFlake.nextId()` at `BaseCommand.java:1292` — **before** `putToOneSlot` at 1306/1334.
  `SnowFlake.nextId()` mutates the plain fields `sequence`, `lastStamp`, `lastNextId`
  (`SnowFlake.java:87`, `SnowFlake.java:96-98`, `SnowFlake.java:148-160`) with no synchronization, so the
  *target* worker's id generator is already corrupted by the foreign worker even though the write itself
  fails. Same root cause and same fix as 97.1 (dispatch the whole branch to the owner) — but a fix that only
  wraps the `OneSlot.put` call would leave this behind.
- **The hash / TTL-hash branches** (`MyRDBVisitorEventListener.java:71-122`) dispatch the *per-field* write
  to `oneSlot` (the hash key's slot) while the write targets `slotWithKeyHashThisField` (the field key's
  slot). I checked whether those can differ: `RedisHashKeys.fieldKey(key, field)` returns
  `"h_f_{" + key + "}." + field` (`RedisHashKeys.java:122-124`), and both Velo's own tag rule
  (`BaseCommand.tagHash`, `BaseCommand.java:639-664`) and `JedisClusterCRC16.getSlot` use the
  first-`{`/first-`}` rule, so the field key normally hashes to the **same** slot as the hash key. Only
  exotic keys containing `}` *before* `{` (e.g. `"a}b{c}"`) would split the slots. I did not find a
  production-reachable case; not counted as a finding, but worth a regression test.
- **The list TTL is dropped** (non-threading, adjacent). `MyRDBVisitorEventListener.java:46-52` parses the
  TTL, but the list branch calls the 4-arg `LGroup.saveRedisList` (`LGroup.java:436-437`) which hardcodes
  `CompressedValue.NO_EXPIRE` (= 0, `CompressedValue.java:20`), so a list with an expiry is loaded as
  non-expiring. The 5-arg overload exists and is used elsewhere (`RGroup.java:618`).
- **The list truncation claim is confirmed** (adjacent defect): every batch builds a fresh `RedisList` and
  `saveRedisList` **replaces** the value (`LGroup.java:455` → `BaseCommand.set`), so a list longer than
  10 000 elements ends up holding only the last batch — also on a single-worker deployment. Confirmed as
  stated by the author.

**Corrections:** impact is silent data loss (not an aborted load); the "> 10 000 elements ⇒ swallowed inside
the library `try`" scenario is mis-described; the error-reply catch lives in `LGroup.handle()`, not
`RequestHandler.handle()`; missed off-thread `SnowFlake.nextId()` mutation; missed dropped list TTL.

**Verdict:** REFINED — the defect itself (a list key written from a slot worker that does not own the slot,
tripping `OneSlot.checkCurrentThreadId()`) is real, correctly located and correctly reasoned, and every cited
line is accurate. What is wrong is the *consequence*: because `AbstractReplicator.submitEvent` catches the
exception and routes it to the library's exception listener, the operator sees a successful `load-rdb`
reply while the list key is silently missing (and the returned count is short) — that is arguably worse than
the aborted load the author described, so High is retained. The fix direction (dispatch the branch to the
owner) is correct, but it must move the whole `saveRedisList` call (so that `SnowFlake.nextId()` also runs on
the owner) and should also stop depending on the library's `catch (IllegalStateException ignore)`.

---

### Finding 97.2 — CONFIRMED (Severity: Medium)

**Verification performed:**

1. **All cited lines are accurate.** `Shard.java:118` (`private ArrayList<Node> nodes = new ArrayList<>();`),
   `Shard.java:138-145` (`master()` — a for-each over the live list, no lock), `Node.java:140-146`
   (`isMaster`, `slaveIndex`, `host`, `port`, `isMySelf`, `followNodeId`, `nodeIdFix` — all plain fields,
   no `volatile`), `MultiShard.java:57` (`private final ArrayList<Shard> shards`), `MultiShard.java:64-66`
   (`getShards()` returns the **live** list, not synchronized), `MultiShard.java:74` (`getShardBySlot`,
   `synchronized`), `MultiShard.java:152` (`mySelfShard`, `synchronized`),
   `MultiWorkerServer.java:376-426` (`checkClusterSlot`, with `movedToShard.master()` at 421 and the
   `master.getHost()` dereference at 422).
2. **The topology writers take no lock at all.** `grep -n "synchronized" dyn/src/io/velo/command/ClusterxCommand.groovy
   dyn/src/io/velo/command/ManageCommand.groovy` returns **nothing** — so `mySelfShard.nodes.remove(mySelfNode)`
   (`ClusterxCommand.groovy:954`), `toShard.nodes << mySelfNode` (`:963`), `mySelfNode.master = false` (`:966`),
   `mySelfNode.followNodeId = nodeId` (`:967`), `multiShard.shards << new Shard(nodes: [node])` (`:1094`),
   `toShard.importMigratingSlot/exportMigratingSlot` (`:1382-1383`), `myNode.master = true` / others
   `node.master = false` (`:326-331`) all run **outside** the `MultiShard` monitor, on whatever random slot
   worker ran the command. The `MultiShard` monitor therefore does not protect `Shard.nodes` at all.
3. **`checkClusterSlot` really is on the net-worker hot path.** `MultiWorkerServer.java:582-583` calls it for
   every keyed request when `ConfForGlobal.clusterEnabled`; it reads `multiShard.mySelfShard()` (383) and
   `multiShard.getShardBySlot(...)` (397) and finally `movedToShard.master()` (421) — a for-each over the
   unsynchronized `ArrayList<Node>`, so a concurrent `remove`/`<<` can raise `ConcurrentModificationException`
   inside the request path. `multiShard.shards << ...` (1094) can equally raise a CME inside
   `getShardBySlot` (which iterates `shards` under the monitor while the writer does not hold it).
4. **The migration flags really are written from three different threads.** `ManageCommand.groovy:594-598`
   reads `importShard.importMigratingSlot` on the command's own worker; `:610-613` writes it on the
   *control* slot's worker (`controlSlot.asyncRun`); `:677-678` reads it again and `:684`/`:695` write it on
   the *target* slot's worker / the calling thread. `ClusterxCommand.groovy:522`, `:567`, `:686` read the
   flags from yet other workers. All plain `int` fields on `Shard` (`Shard.java:120-121`).
5. **The "FailoverManager/Guarder do not touch local slot state" note is accurate.** `FailoverManager.groovy`
   builds a *local* `ArrayList<Shard> shards = []` (`FailoverManager.groovy:660`) and mutates only those
   fresh objects (`:670`, `:708`) before shipping them out; `grep multiShard src/main/groovy/io/velo/repl/cluster/watch/*.groovy`
   returns **nothing**. Good.
6. **Additional writers of the plain `Node` fields are the `Node` setters used from Groovy**
   (`node.master = true` → `Node.setMaster`, `Node.java:28`), i.e. the same plain field.

**Blind spots checked:**

- `checkClusterSlot` dereferences `movedToShard.master()` **without a null check**
  (`MultiWorkerServer.java:421-422`) — an NPE if a shard transiently has no master node. I traced the obvious
  mutation paths (`replicate` refuses to move a master, `ClusterxCommand.groovy:949-951`; `failover` promotes
  a master first, `:326`; `setnodes` builds the master list first, `:1138-1169`) and did **not** find a
  reachable path, so I do not count it as a finding — but it is a cheap hardening item for the fix.
- `Shard.master()` may return a `Node` whose `host`/`port` were concurrently reassigned by another writer, so
  a `MOVED` reply can point at a half-updated address — same root cause, no separate finding.

**Corrections:** none — every cited line number is correct and the reasoning holds.

**Verdict:** CONFIRMED — the cluster topology (`Shard.nodes`, `Shard.importMigratingSlot`/`exportMigratingSlot`,
`Node.isMaster`/`host`/`port`/`followNodeId`, `MultiShard.shards`) is shared mutable state with **no**
synchronization at the mutation sites, while it is read on every net worker (`checkClusterSlot`) and on other
slot workers. The failure modes (CME in the request path, stale `MOVED` target, stale migration flags, torn
`saveMeta()` snapshot) are all reachable. Medium is the right severity: it needs cluster mode plus a
concurrent topology change, and the worst outcome is a failed request rather than data loss. The proposed
immutable-snapshot design is the right direction and also removes the hot-path lock of Finding 3.

---

### Finding 97.3 — CONFIRMED (Severity: Medium)

**Verification performed:**

1. **All cited lines are accurate.** `MultiShard.java:268-288`: `public synchronized void saveMeta()` (268-270)
   delegating to the private `saveMeta(boolean)` (272-288), which does the JSON serialization (280),
   `Utils.writeAtomically(metaFile, metaBytes)` (282) and
   `localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged()` (287) — **all inside the monitor**.
   `MultiShard.java:74` (`getShardBySlot`, `synchronized`) is the same monitor that every net worker takes.
2. **The file write really can block.** `Utils.writeAtomically` (`Utils.java:161-188`) writes a temp file and
   calls `ch.force(true)` (fsync, `Utils.java:176`) before the atomic rename — so the monitor is held across
   an fsync. With `initDynConfigItems` configured, `DynConfig.update` (`DynConfig.java:474-485`) performs a
   **second** atomic file write (`Utils.writeAtomically(dynConfigFile, bytes)`, `DynConfig.java:479`) — also
   with an fsync — inside the same critical section.
3. **The off-owner slot mutation is real.** `LocalPersist.java:511-526`:
   `firstOneSlot.getDynConfig().update(entry.getKey(), entry.getValue())` (522) →
   `DynConfig.update` (474) → `applyUpdate` (460-467) → `afterUpdateCallback.afterUpdate(...)` (465) →
   `AfterUpdateCallbackInner.afterUpdate` (`DynConfig.java:264-306`) → `oneSlot.initBigKeyTopK(...)` (282).
   `OneSlot.getDynConfig()` (`OneSlot.java:968-970`) has **no** owner-thread guard, so the update really runs
   on a thread that does not own that slot.
4. **The author's "the gauge part is harmless" claim is right.** `SimpleGauge.rawGetterList` is a
   `CopyOnWriteArrayList` (`SimpleGauge.java:40`), and `OneSlot.clearGlobalMetricsCollect()` /
   `addGlobalMetricsCollect()` (`OneSlot.java:3116-3123`) only touch that static list.
   `OneSlot.initBigKeyTopK` (`OneSlot.java:1272-1276`) only replaces a `volatile` field
   (`OneSlot.java:1261`) → benign, as the author states.
5. **`saveMeta()` really is called from the topology commands on a random slot worker.**
   `ClusterxCommand.groovy:276, 293, 335, 383, 969, 1101` (all verified) and `ClusterxCommand` is slotless
   except for `countkeysinslot` (`ClusterxCommand.groovy:55-67`).

**Blind spots checked:**

- **A second off-owner call site the author missed**: `ClusterxCommand.groovy:1284`
  (`ensureLocalShardSlotsInitialized` → `localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged()`) calls
  the same method **directly** — not through `saveMeta()`, not under the `MultiShard` monitor — from the
  `clusterx setnodes` worker. Any fix must cover this call site as well, otherwise the off-owner
  `DynConfig`/`BigKeyTopK` mutation simply moves.
- The third call site (`LocalPersist.java:442`) is in the bootstrap path (primary thread) and is fine.
- `initSlotsAgainAfterMultiShardLoadedOrChanged()` → `firstOneSlot()` → `multiShard.firstToClientSlot()`
  (`LocalPersist.java:687`) re-enters the `MultiShard` monitor — reentrant, no deadlock, but it means the
  net-worker stall also covers the shard lookup.

**Corrections:** none to the cited lines; the finding misses the `ClusterxCommand.groovy:1284` call site and
does not mention the second (dyn-config) fsync inside the critical section.

**Verdict:** CONFIRMED — `saveMeta()` holds the `MultiShard` monitor across JSON serialization, an fsync'd
atomic file write and a full slot re-initialization that mutates slot-owned state from a foreign thread,
while every net worker blocks on the same monitor in `checkClusterSlot`. A control-plane command
(`CLUSTER SETSLOT`/`SETNODES`/failover) therefore stalls all traffic for the duration of the fsync, and the
trailing `DynConfig` update runs off-owner. Medium is appropriate; the fix (snapshot + publish, and moving
the slot re-init onto the owner eventloop) is the right one and must also cover
`ClusterxCommand.groovy:1284`.

---

### Finding 97.4 — CONFIRMED (Severity: Medium-Low)

**Verification performed:**

1. **All cited lines are accurate.** `SocketInspector.java:103-114` (`updateLastSetLsn`: two separate
   `volatile` writes, `lastSetLsn` then `lastSetSlot`), `SocketInspector.java:84-94` (`updateLastSetSeq`,
   same shape), `BaseCommand.java:1394-1399` (`updateLastSetLsnIfPresent`, called from `putToOneSlot` at 1390
   — i.e. from whichever slot worker performs the write), `MGroup.java:403-416` (the MSET fan-out: one
   `oneSlot.asyncRun(...)` per slot, all writing the *same* client socket), `WGroup.java:94-100`
   (`getLastSetLsn()` at 94, `getLastSetSlot()` at 100 — two separate reads).
2. **The fields are `volatile` but not atomic as a pair.** `VeloUserDataInSocket.lastSetLsn` (line 78) and
   `lastSetSlot` (line 92) are `volatile long` / `volatile short`; the reader in `WGroup.cmdWait` reads them
   six lines apart, so a writer that updates slot A's LSN and slot B's slot number in between produces a
   mismatched pair.
3. **`WAIT` really runs on a different thread from the writers.** `WGroup.parseSlots` returns an empty list
   for every command (`WGroup.java:51-53`) → `WAIT` is slotless → a random slot worker
   (`MultiWorkerServer.java:637-639`), while the MSET writers are the per-slot owners.
4. **`MSET` really fans out concurrently.** `MGroup.java:404-416` groups by slot and submits one
   `oneSlot.asyncRun(...)` per slot; each runs `set(...)` on its own slot worker and therefore calls
   `updateLastSetLsn` concurrently on the same socket.

**Blind spots checked:**

- `SocketInspector.updateLastSetSeq` also writes `lastSetSlot` (`SocketInspector.java:92-93`) and is called
  from `BaseCommand.set` (`BaseCommand.java:1365`, and the big-string path at 1241) — for the *same* write it
  stores the same slot value, so it does not add a new tearing dimension; but it means the slot field is
  written twice per write.
- `getLastSetSeq()` has **no production reader** (grep over `src/` and `dyn/`: only the definition at
  `VeloUserDataInSocket.java:71` and tests) — so the `lastSetSeq`/`lastSetSlot` half of the author's
  parenthetical is *dead state* and has no impact. Only the `(lastSetLsn, lastSetSlot)` pair matters.
- Even with an atomic pair, `WAIT` would still only account for the **last** write on the connection, not for
  all writes of the session — that semantic gap is larger than the tearing window and should be addressed by
  the proposed per-slot LSN map.

**Corrections:** the `lastSetSeq`/`lastSetSlot` variant has no impact (no production reader); the "wrong count
in both directions" claim is right for the LSN pair.

**Verdict:** CONFIRMED — `(lastSetLsn, lastSetSlot)` is published as two independent `volatile` fields written
by concurrent slot workers and read by a third thread, so `WAIT` can compare slot A's LSN against slot B's
replica registry and return a wrong count. The window is narrow (the reader must observe the LSN write before
the slot write and the slot write before the slot read), so Medium-Low is the right severity. The proposed
per-slot LSN map is the correct fix; making the pair atomic is only a partial mitigation and does not fix the
"last write only" semantics.

---

### Finding 97.5 — CONFIRMED (Severity: Low)

**Verification performed:**

1. **Cited lines are accurate.** `KeyAnalysisHandler.java:94` — `long addLoopCount = 0;` (package-private,
   plain `long`, not `volatile`, not an atomic). `KeyAnalysisHandler.java:181-207` — `addKey(...)`:
   `if (addLoopCount % doAddWhenAddLoopIncreaseCount != 0) { addLoopCount++; return; }` (186-189) and
   `addLoopCount++` (191), i.e. a read-modify-write on a shared plain field, followed by
   `eventloop.submit(() -> { synchronized (dbLock) { ... addCount++; ... } })` (195-207).
2. **The callers really run on every slot worker.** `BaseCommand.java:1130` (in `setCv`) and
   `BaseCommand.java:1358` (in `set`) — both run on the slot worker that owns the target slot, so with
   `slotWorkers > 1` the counter is incremented from several threads concurrently.
3. **The rest of the state is fine.** `addCount` and `isKeyAnalysisNumberFull` are `volatile`
   (`KeyAnalysisHandler.java:95, 97`) and are only mutated inside the index eventloop task under `dbLock`
   (196-206), so only the sampling counter is affected — exactly as the author says.

**Blind spots checked:** `addKey` has no other production caller (grep: only the two `BaseCommand` sites);
the RocksDB write itself is serialized on the index eventloop, so there is no index corruption.

**Corrections:** none.

**Verdict:** CONFIRMED — `addLoopCount` is a plain `long` incremented from all slot workers; updates are lost
and the sampling ratio drifts (both under- and over-sampling are possible). The impact is limited to a
slightly thinner/denser key-analysis sample; no corruption and no crash. Low severity is correct; a
`LongAdder`/`AtomicLong` (or a per-worker counter) is a safe, low-risk fix.

---

### Finding 97.6 — REFINED (Severity: Low, narrower than claimed)

**Verification performed:**

1. **The `Debug` flags are confirmed non-`volatile`.** `Debug.java:31` (`public boolean logCmd = false;`),
   `:37` (`logTrainDict`), `:43` (`logRestore`) — plain public booleans, no `volatile`, no lock.
   Writers: `ManageCommand.groovy:1127` (`case 'logCmd' -> debug.logCmd = isOn`), `:1128` (`logTrainDict`),
   `:1129` (`logRestore`) — executed on a random slot worker; and `MultiWorkerServer.java:1441-1443` at
   startup. Readers: `MultiWorkerServer.java:451` (`if (debug.logCmd)`) on **every net worker**,
   `TrainSampleJob.java:247` (`debug.logTrainDict`) and `RGroup.java:508` (`debug.logRestore`) on slot
   workers. The author's citation `ManageCommand.groovy:1128-1129` covers two of the three cases (the
   `logCmd` case is at 1127).
2. **CORRECTION — the five type-limit statics are already `volatile`.**
   `RedisZSet.ZSET_MAX_SIZE` (`RedisZSet.java:26`), `RedisZSet.ZSET_MEMBER_MAX_LENGTH` (`RedisZSet.java:36`),
   `RedisHashKeys.HASH_MAX_SIZE` (`RedisHashKeys.java:26`), `RedisHashKeys.SET_MEMBER_MAX_LENGTH`
   (`RedisHashKeys.java:36`), `RedisList.LIST_MAX_SIZE` (`RedisList.java:23`) are all declared
   `public static volatile short`. The author's root-cause sentence ("the type limits are plain `public
   static` shorts") and the fix ("make ... the five type-limit statics `volatile`") are therefore wrong — that
   half of the finding is **refuted**. The writes happen in `DynConfig.java:285-304`
   (`RedisZSet.ZSET_MEMBER_MAX_LENGTH = ...`, `RedisList.LIST_MAX_SIZE = ...`, …) and are published safely by
   the `volatile` write, so "different slot workers can enforce different limits for an unbounded time" does
   **not** happen.

**Blind spots checked:** `ConfForGlobal` statics were not re-checked here (the author's note about them
belongs to the "Notes" list, see below); `Debug` has no other readers/writers than the ones listed.

**Corrections:** the type-limit part of the finding is refuted (already `volatile`); the write site is
`ManageCommand.groovy:1127-1129` (not 1128-1129).

**Verdict:** REFINED — the `Debug`-flag half is confirmed: three plain booleans written on one slot worker and
read on net workers and other slot workers with no happens-before edge, so a `manage debug log-switch` can
stay off (or on) on some workers for an unbounded time. The impact is observability only, so Low is right.
The type-limit half is refuted because those five statics are already `volatile`; the fix should therefore
touch only `Debug.java:31, 37, 43` (or route them through the existing `DynConfig` snapshot).

---

### Finding 97.7 — CONFIRMED (Severity: Low)

**Verification performed:**

1. **Cited lines are accurate.** `FGroup.java:224-235`: `localPersist.doSthInSlots(oneSlot -> { oneSlot.flush(); ... },
   resultList -> { ... indexHandlerPool.getKeyAnalysisHandler().flushdb(); ... return OKReply.INSTANCE; })` —
   the `CompletableFuture<Void>` returned by `flushdb()` is indeed discarded.
2. **`flushdb()` really is asynchronous.** `KeyAnalysisHandler.java:312-314`:
   `public CompletableFuture<Void> flushdb() { return eventloop.submit(this::clearAllKeysAfterAnalysis); }`
   (the author's citation 312-313 is right) — the work runs on the **index** eventloop.
3. **The remaining reader of the index is only `CLUSTER GETKEYSINSLOT`.** `ClusterxCommand.groovy:461`:
   `def f = localPersist.indexHandlerPool.keyAnalysisHandler.filterKeys(null, count, ...)` (the author's
   citation 461-491 covers it). `KEYS` no longer reads the index — `KGroup` iterates the real keyspace
   (`KGroup.java:104-109`, `oneSlot.asyncCall(() -> collectMatchedKeys(...))`), matching the author's
   statement.
4. **The window is bigger than "the clear task".** `clearAllKeysAfterAnalysis`
   (`KeyAnalysisHandler.java:287-300`) closes the RocksDB handle, deletes the key directory and reopens the
   DB, and replaces `innerTask` — all on the index eventloop, after the `OK` reply was already produced. So
   `GETKEYSINSLOT` can still return flushed keys for the whole duration of that work, and any exception it
   raises is swallowed by the discarded future.

**Blind spots checked:** `filterKeys` has no other production caller (grep over `src/` and `dyn/` returns only
`ClusterxCommand.groovy:461`); `FGroup.flushdb` is the only place that clears the index.

**Corrections:** none (the impact window is slightly larger than "until the index worker runs the clear").

**Verdict:** CONFIRMED — `FLUSHDB`/`FLUSHALL` acknowledge before the key-analysis index is cleared, and the
clearing future is dropped, so `CLUSTER GETKEYSINSLOT` can return keys that no longer exist and a failure of
the clear is invisible. Low severity is right (transient, admin-only, and the only remaining consumer of the
index). The proposed fix (complete the `AsyncReply` from the index thread) is correct.

---

### Triage of the "Adjacent non-threading issues" list

| # | Author's item | Reviewer verdict |
|---|----------------|------------------|
| A1 | `InfoCommand.server()` dereferences `localPersist.firstOneSlot()` without a null check (`InfoCommand.groovy:169-170`) | **Confirmed as stated.** `InfoCommand.groovy:169-170` is `def firstOneSlot = localPersist.firstOneSlot()` / `firstOneSlot.masterUuid.toString()` with no null check, while `LocalPersist.firstOneSlot()` (`LocalPersist.java:677-689`) returns `null` in cluster mode when this node does not own the cluster's first to-client slot (`multiShard.firstToClientSlot()` is the minimum over *all* shards, `MultiShard.java:295-309`). `INFO server` therefore NPEs on such a node. Not a threading bug → not counted as a finding, but it should be tracked. |
| A2 | `load-rdb` truncates lists longer than the 10 000-element batch | **Confirmed.** Each batch is written with `baseCommand.set(...)` (`LGroup.java:455`), which *replaces* the value; the final value therefore holds only the last batch. The comment at `LGroup.java:1213` shows the append semantics were assumed but never implemented. Same area as 97.1, same fix window. |
| A3 | `OneSlot.asyncExecute(...)` fire-and-forget swallows a `ReadonlyException` raised on the owner (`MyRDBVisitorEventListener.java:61-138`, `MGroup.java:738-740`) | **Confirmed.** `OneSlot.asyncExecute` (`OneSlot.java:711-723`) runs inline when the caller *is* the owner (re-throwing as `RuntimeException`, line 717-719) but otherwise does `slotWorkerEventloop.execute(runnable)` (722) whose failure is only logged by ActiveJ. Not counted as a separate finding (it is the fire-and-forget half of 97.1's dispatch problem). |

**Additional adjacent issue found by the reviewer (not in the author's list):** the `load-rdb` list branch
**drops the key's TTL**. `MyRDBVisitorEventListener.java:46-52` parses the expiry, but the list branch calls
the 4-arg `LGroup.saveRedisList` (`MyRDBVisitorEventListener.java:70` → `LGroup.java:436-437`) which hardcodes
`CompressedValue.NO_EXPIRE` (= 0, `CompressedValue.java:20`), so an expiring list is restored as
non-expiring. The 5-arg overload with `expireAt` already exists and is used by `RGroup.java:618`. Worth
folding into the 97.1 fix.

### Triage of the "Notes / non-findings" list

Checked and **accurate**:

- Worker-service routing: grep over `src/main/java` + `dyn/src` shows no direct use of `snowFlake` /
  `compressStats` / `trainSampleJob` / `sampleToTrainList` outside `BaseCommand` / `RequestHandler` /
  `OneSlot`; every command-layer access goes through `snowFlakeForSlot` / `compressStatsForSlot`
  (`BaseCommand.java:426-454`), e.g. `PGroup.java:366, 388, 396, 428`, `GGroup.java:396`,
  `HGroup.java:869, 1080, 1504`, `EGroup.java:327`.
- Zstd contexts are indexed by the *calling thread*, not by `workerId`: `Dict.java:238` and `Dict.java:282-283`
  call `MultiWorkerServer.STATIC_GLOBAL_V.getSlotThreadLocalIndexByCurrentThread()`
  (`MultiWorkerServer.java:1789-1797`), which returns `-1` for a non-slot thread. Accurate.
- Pub/Sub: `SocketInspector.publish`/`publishOne` (`SocketInspector.java:776-815`) dispatch each write to the
  subscriber's own eventloop. Accurate (the citation stops at 813; the loop ends at 815).
- `WAIT` dispatches registry reads to the slot owner: `WGroup.java:115-137` — accurate; `countDistinctReplicas()`
  is informational only. Accurate.
- `FailoverManager` / `Guarder` do not touch local slot state: `FailoverManager.groovy:660` builds a *local*
  shard list; no `multiShard` reference exists in `src/main/groovy/io/velo/repl/cluster/watch/*.groovy`.
  Accurate.
- `VeloUserDataInSocket` fields are all `volatile`: verified — the only non-`volatile` field is
  `final long connectedTimeMillis` (`VeloUserDataInSocket.java:37`), which is immutable. Accurate.

**Corrections to the notes:**

1. "`localPersist.oneSlot(slot)` ... lazy-initializes" is **wrong**. `LocalPersist.oneSlot(short)`
   (`LocalPersist.java:117-119`) is a plain array read and returns `null` for an uninitialized slot; the
   lazy-init path is `ensureOneSlotInitialized` (`LocalPersist.java:155-177`). The conclusion of the note
   (the `workerHandlerForSlot` fallback is not reachable from a foreign thread in production) still holds —
   `workerHandlerForSlot` itself checks `localPersist.isOneSlotInitialized(slot)`
   (`BaseCommand.java:426-432`) — but for a different reason than the one given.
2. The baseline fact "All `VeloUserDataInSocket` fields are `volatile`" is correct (see above).
3. The baseline fact "`MultiShard` accessors are `synchronized` ... `getShards()` is **not** synchronized" is
   correct, but it should be stated that the *writers* of the topology are not synchronized either — that is
   the essence of 97.2.

### Notes for the fix stage (per `AGENTS.md`, one bug per TDD commit)

1. **97.1** — dispatch the list branch to the owner (`oneSlot.asyncRun(...)` around the *whole*
   `LGroup.saveRedisList(...)` call, so `SnowFlake.nextId()` also runs on the owner), stop relying on the
   library's `catch (IllegalStateException ignore)`, restore the list TTL, and fix the > 10 000-element
   truncation. TDD: seed two slot workers, load an RDB with a list on a foreign slot, assert the key exists
   afterwards (the current behaviour loses it silently, so the "red" test is "the key is missing").
2. **97.2 + 97.3** — publish the topology as an immutable snapshot (removes both the CME risk and the
   hot-path monitor); if the snapshot work is deferred, first shrink `saveMeta()` (serialize + write outside
   the monitor) and move `initSlotsAgainAfterMultiShardLoadedOrChanged()` onto the owner eventloops — and do
   not forget the `ClusterxCommand.groovy:1284` call site.
3. **97.4** — per-slot LSN map on the socket (or an atomic `(slot, lsn)` pair as a partial mitigation).
4. **97.5**, **97.6** (only the three `Debug` flags), **97.7** — low-risk hardening, one commit each.

---

## Fix-stage change notice (from design Revision 1, 2026-12-03)

Source: design review of `docs/plans/2026-12-02-thread-ownership-model-design.md` ("Revision 1", items 2, 4 and 9).
Where this section and "Notes for the fix stage" above disagree, **this section wins**. Unchanged rules
(`AGENTS.md` "Bug Fix Execution Workflow"): one bug per TDD commit, failing test first, JaCoCo on the changed
lines, `scripts/test_field_access_check.sh --include-methods` = 0 issues, the design doc is not edited, and no
work on `ShardOwner` / `SlotHub` / `TopologyService` (that design is still awaiting approval).

### Decision 1 — 97.5, 97.6, 97.7: proceed as written in the Stage-2 notes

97.6 touches **only** `Debug.java:31, 37, 43` (the three booleans become `volatile`). The type-limit statics
(`RedisZSet.java:26,36`, `RedisHashKeys.java:26,36`, `RedisList.java:23`) are already `volatile` and are not touched.

### Decision 2 — 97.1 (`load-rdb`): change of shape, no fire-and-forget

- Every branch of `MyRDBVisitorEventListener.onEvent` becomes a promise-returning hand-off
  (`oneSlot.asyncRun(...)` → `Promise<Void>`; the `asyncExecute` sites are replaced by `asyncRun`). The list
  branch wraps the **whole** `LGroup.saveRedisList(...)` call so `SnowFlake.nextId()` also runs on the owner.
- The promises are collected on the listener. `LGroup.loadRdb` returns a `CommandResult` whose `AsyncReply`
  completes only after `Promises.all(...)` of all writes completes: `IntegerReply(updateKeyCount)` on success,
  `ErrorReply` on failure, so a `ReadonlyException` on any owner is reported instead of swallowed (this also
  closes adjacent item A3). Submission stays concurrent (submit per key/batch, await once at the end).
- Still required from the Stage-2 notes: restore the list TTL (5-arg `saveRedisList` overload, `LGroup.java:443`),
  fix the > 10 000-element truncation (accumulate the batches of one key, write once on the last batch using the
  `BatchedKeyStringValueList` last-batch marker), and do not depend on the library's
  `catch (IllegalStateException ignore)`.
- Red tests: two slot workers, RDB with a list on a foreign slot → the key exists afterwards; RDB with a
  readonly foreign slot → error reply; list with TTL → TTL preserved; 25 000-element list → full length.
- Note: before this notice arrived, the fire-and-forget shape had already been committed in `81cc42b9` (hand-off),
  `7ec164fc` (list TTL) and `3a00b5f7` (truncation). Those commits are kept (history is not rewritten); the
  promise-collecting shape and the two new red tests land as a follow-up commit on top.

### Decision 3 — 97.4 (`WAIT`): must change (the Stage-2 "per-slot LSN map" alone is not sufficient)

Pipelined commands are dispatched concurrently, so the map has to be paired with a barrier.

- **a. Pipeline barrier.** `wait` is added to `isConnectionStateCommand` (`MultiWorkerServer.java:751-756`), because
  `handlePipeline` dispatches all requests of a segment concurrently (`MultiWorkerServer.java:786-792`) and a
  pipelined `MSET k1 v1 k2 v2\r\nWAIT 1 0` would otherwise run `WAIT` before the writes happen. The fix also
  verifies (and cites the lines) that the net worker starts the next socket read only after the previous
  pipeline's reply promise completes, so the barrier is the only ordering hole.
- **b. Per-slot table.** The `(lastSetLsn, lastSetSlot)` pair (`SocketInspector.java:103-114`, written from
  `BaseCommand.java:1394-1398` by several slot workers at once) is replaced by a
  `ConcurrentHashMap<Short, Long> lastLsnBySlot` on `VeloUserDataInSocket`, safe under concurrent writers and
  out-of-order completion, updated with `merge(slot, lsn, Math::max)`. The two reflection tests
  (`DownstreamRegistryTest.groovy:1098-1100`, `VeloUserDataInSocketTest.groovy:105-107`) are updated.
  `lastSetSeq` has no production reader (Stage 2) — `updateLastSetSeq` is removed with it.
- **c. Waiter.** `WGroup.wait` (`WGroup.java:93-139`) takes an immutable snapshot of the table and waits for
  **every** slot in it. The reply count is the number of **distinct** replicas (identified by announce endpoint,
  the same identity as `WGroup.countDistinctReplicas`, `:189-205`) that are at-or-above the target LSN in **every**
  slot of the snapshot — the size of the intersection, not `min(countPerSlot)`. `DownstreamRegistry` gains a
  method returning the replica identities at-or-above an LSN; the waiter is re-evaluated on every ack. An empty
  table behaves as today (`countDistinctReplicas()`). The table is cleared when the `WAIT` reply is produced.
- **d. Red tests.** Pipelined cross-slot `MSET` + `WAIT` on one connection must wait for both slots; out-of-order
  completion must not lower a per-slot LSN; two replicas each caught up on a different slot → count 0; then a
  replica caught up on both → count 1. The live Velo-vs-Redis 7.2 differential for `WAIT` is run and its log
  attached.

### Decision 4 — 97.2 and 97.3: deferred, not fixed in this round

The immutable-snapshot variant is exactly design Phase 3 (`TopologyService`), which is under review and has
constraints a point fix would get wrong: persist-before-publish to keep the rollback in `MultiShard.java:105-123`
and `:193-211` and a monotonic epoch, a single writer thread, transient migration flags split from the persistent
topology, and `ClusterxCommand` callers chaining on `AsyncReply`. Each finding is marked
`Status: DEFERRED to design Phase 3 (docs/plans/2026-12-02-thread-ownership-model-design.md, Revision 1 items 4 and 11) — not fixed`,
and the top Status line reflects the deferral.

---

## AI Agent 1 Response and Fix Log (fix stage, 2026-12-03)

Fix-stage agent: AI agent 1 (implementor). The fix directions follow the *Fix-stage change notice* above
(design Revision 1, items 2, 4 and 9), which overrides the "Notes for the fix stage" section of the Stage-2
review where the two disagree. One bug per commit, failing test first, JaCoCo on the changed lines,
`scripts/test_field_access_check.sh --include-methods` = 0 issues.

### Response per finding

- **97.1 — accepted (REFINED).** The reviewer is right that the impact is a silently missing list key, not an
  aborted load: `AbstractReplicator.submitEvent` (`AbstractReplicator.java:188-198`) routes the guard exception to
  the library exception listener, so `r.open()` completes. The Stage-2 note about the off-thread
  `SnowFlake.nextId()` before the guard was also confirmed and is fixed by moving the whole
  `LGroup.saveRedisList(...)` call to the owner. Per the change notice the fire-and-forget shape was **replaced**
  by a promise collecting hand-off: every branch of `MyRDBVisitorEventListener.onEvent` submits
  `oneSlot.asyncRun(...)`, the promises are collected on the listener and `LGroup.loadRdb` replies with an
  `AsyncReply` that completes after `Promises.all(...)` of all writes, so a `ReadonlyException` on any owner is
  reported (`ErrorReply.READONLY`) instead of swallowed — this closes adjacent item A3 as well.
- **97.2 — deferred, no code change.** See the change notice, decision 4: the immutable-snapshot variant is design
  Phase 3 (`TopologyService`), and a point fix would get the persist-before-publish rollback of
  `MultiShard.java:105-123` and `:193-211`, the monotonic epoch, the single writer thread and the transient
  migration flags wrong. Nothing in this round touches `MultiShard`, `Shard`, `Node` or the cluster commands.
- **97.3 — deferred, no code change.** Same reason as 97.2 (the off-owner slot re-init is part of the
  `TopologyService` scope, both call sites `MultiShard.saveMeta` and `ClusterxCommand.groovy:1284` included).
- **97.4 — accepted, shape changed.** The Stage-2 "per-slot LSN map" was not enough, exactly as the change
  notice says: pipelined commands are dispatched concurrently, so a pipelined `MSET; WAIT` could read a stale
  write table. `wait` is now a pipeline barrier (`isConnectionStateCommand`), the `(lastSetLsn, lastSetSlot)`
  pair is replaced by a per-slot table with `merge(slot, lsn, Math::max)`, `lastSetSeq` is removed, and `WAIT`
  waits for **every** written slot and counts the **distinct** replicas that are caught up in all of them.
- **97.5 — accepted.** The plain `long` sampling counter is now an `AtomicLong`; the sampling ratio is exact
  again (the red test measured 4 584 sampled keys instead of 4 000).
- **97.6 — accepted, narrowed as the Stage-2 verdict says.** Only the three `Debug` booleans became `volatile`
  (`Debug.java:31, 37, 43`); the five type-limit statics were already `volatile` and were not touched.
- **97.7 — accepted.** `FLUSHDB`/`FLUSHALL` now reply only after the key-analysis index clear completed, and a
  failed clear is reported instead of dropped.

### Fix Log

| Finding | Failing-test evidence (RED) | Fix commit | Focused test | JaCoCo on the changed lines |
|---|---|---|---|---|
| 97.1 hand-off | `LGroupTest.test load rdb`: `IllegalStateException: Thread id not match, thread id=1, ...=70` logged by `DefaultExceptionListener`, `update key count=0`, `LRANGE` on the owner returned nothing | `81cc42b9` | `./gradlew :test --tests "io.velo.command.LGroupTest.test load rdb"` green | `MyRDBVisitorEventListener` 64-82: list branch and the `asyncRun` hand-off covered |
| 97.1 list TTL | same test: `ttl` on the owner returned `-1` although the RDB carried a 600 s expiry | `7ec164fc` | same | `LGroup.saveRedisList` 5-arg overload reached |
| 97.1 truncation | same test: `LLEN` was `1` instead of `10 001` (only the last batch survived) | `3a00b5f7` | same | `MyRDBVisitorEventListener` 71-82: `batch == 0` and `isLast` both branches covered |
| 97.1 shape (promise hand-off, `AsyncReply`, error reply) | same test: the reply was a synchronous `IntegerReply` instead of an `AsyncReply`; with a readonly foreign slot the reply was `IntegerReply(1)` while the owner write failed (`update key count=1`, the failure only in the library log) | `c5b741f0` | same + whole `LGroupTest` class (41 tests) | `LGroup` 1211-1260: 23/23 lines, 3/3 branch points; `MyRDBVisitorEventListener` 55-172: 101/103 (the two uncovered lines are the pre-existing unsupported-rdb-type branch) |
| 97.5 | `KeyAnalysisHandlerTest.test addKey sampling counter loses no increment across slot workers`: 4 threads x 100 000 calls sampled **4 584** keys instead of exactly 4 000 | `3880e331` | `./gradlew :test --tests "io.velo.persist.index.KeyAnalysisHandlerTest"` green | `KeyAnalysisHandler` 184-206: the `getAndIncrement()` branch and both sides covered |
| 97.6 | `DebugTest.test all`: `Modifier.isVolatile(Debug.getDeclaredField('logCmd').modifiers)` was false | `578e3908` | `./gradlew :test --tests "io.velo.DebugTest"` green | `Debug` 25-44: 3/3 lines (the three field initialisers) |
| 97.7 | `FGroupTest.test flushdb`: the flush reply was already **completed** while the index clear future was still pending | `788224f7` | `./gradlew :test --tests "io.velo.command.FGroupTest"` green | `FGroup` 222-268: 23/23 lines, 3/3 branch points (index handler absent, clear failed, combined failure) |
| 97.4 per-slot write table and replica intersection | `WGroupTest.test wait counts the replicas caught up in every written slot`: `WAIT` answered **1** although the replica had not replicated the slot-1 write of the same session (the correct answer is 0) | `c57ea3b1` | `./gradlew :test --tests "io.velo.command.WGroupTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.VeloUserDataInSocketTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.repl.v2.DownstreamRegistryTest"` green (42 tests) | `WGroup` 60-200: 83/87 lines, 21/24 branches; `VeloUserDataInSocket` 60-100: 7/7; `SocketInspector` 75-100: 6/8 (the two uncovered lines are the pre-existing defensive null branches); `DownstreamRegistry` 545-640: 23/25 |
| 97.4 pipeline barrier | `MultiWorkerServerTest.test pipeline wait is a barrier after the preceding write`: the write table was left unconsumed in 3 of 10 rounds (`[[:], [0:440], [:], [:], [0:674], ...]`), ie. the `WAIT` ran before the `SET` write | `144d240b` | `./gradlew :test --tests "io.velo.MultiWorkerServerTest"` green (30 tests) | `MultiWorkerServer` 748-762: the new `"wait"` branch covered (both sides) |

Live differential: `doc/bug_reviews/logs/20261203_013235_wait_differential_redis72_bug_97.log` — Velo (this
build) vs Redis 7.2.14, the `WAIT` success replies and the `WAIT` error replies are byte-identical.

### Adjacent items seen while fixing (not fixed in this round)

- **A1** (`InfoCommand.server()` NPE on a node that does not own the first to-client slot) — still open, untouched.
- **A3** (fire-and-forget write errors) — closed by 97.1: the `load-rdb` hand-off is promise based and the
  failure of an owner write is reported to the client.
- **New (not a finding yet):** `MyRDBVisitorEventListener` never fills the `RedisHashKeys` of a split hash
  (`MyRDBVisitorEventListener.java:82-95` and `:112-125`): the `rhk` passed to `hGroup.saveRedisHashKeys(rhk, key)`
  is always empty, and `HGroup.saveRedisHashKeys` removes the hash-keys key for an empty set
  (`HGroup.java:519-527`), so a hash loaded in split mode (`hashSaveMemberTogether = false`) loses its field
  index. Pre-existing, not a threading bug, not fixed here (the reviewer has to file it first).

### Residual risk

- 97.2 and 97.3 are not fixed in this round: the cluster topology is still mutated without synchronization and
  `MultiShard.saveMeta()` still holds the `MultiShard` monitor across the JSON write and the slot re-init. Both are
  covered by the design Phase 3 plan.
- `WAIT` with `timeout = 0` keeps the Velo semantics "no deadline" (Redis returns immediately); this is
  pre-existing behaviour and unchanged by this round.
- The `TTLHash` branch of `MyRDBVisitorEventListener` (the per-field TTL hash rdb type) is not covered by a
  fixture, the available RDB writers produce no such type; the change there is the same one-line conversion as in
  the other five branches.
