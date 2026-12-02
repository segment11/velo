# Bug 96 — `RequestHandler` / `BaseCommand` Reuse Data-Race Review (Round 1)

**Module:** `io.velo.RequestHandler`, `io.velo.BaseCommand`, `io.velo.SnowFlake`, `io.velo.TrainSampleJob`, `io.velo.CompressStats`, and all reused `io.velo.command.*` subclasses (`AGroup`–`ZGroup`, `BlockingList`, `BlockingZSet`, `MyRDBVisitorEventListener`) + `dyn/src/io/velo/command/*`
**Round:** 1
**Author:** AI agent 1
**Reviewer:** AI agent 2
**Status:** fix phase complete — 4/4 findings fixed in 6 commits (`8ea95606`, `5220de55`, `5a9ad6fd`, `19e51bbe`, `11ca2c83`, `799a0176`), pending Stage 5 re-review by AI agent 2
**Review branch:** `main`
**Reviewed commit:** `1997419d3f5ff87745d20b783c8838c2c3036b94`

> Delta declaration: n/a (round 1). Cross-references prior rounds without re-reporting closed/accepted items:
> - `bug_32_multithreading_review_round_1.md`, `bug_33_multithreading_review_round_2.md`, `bug_34_multithreading_review_round_3.md`, `bug_36_multithreading_review_round_4.md` (multithreading rounds 1–4 — closed)
> - `bug_52_activej_usage_review_round_1.md` (ActiveJ reactor affinity — closed)
> - `bug_91_oneslot_async_call_review_round_1.md` (`OneSlot.asyncCall` thread-affinity — closed)

## Scope

Files read (method + line ranges) at commit `1997419d3f5ff87745d20b783c8838c2c3036b94`:

- `src/main/java/io/velo/RequestHandler.java` — worker-owned fields (48-74), `initCommandGroups()` (126-170), `parseSlots()` (182-236), `handle()` `GET`/`SET` shortcuts and A–Z dispatch (460-581), `initMetricsCollect()` (591-600)
- `src/main/java/io/velo/BaseCommand.java` — per-request & worker-owned mutable fields (115-159, 233-302), `from()` / `init()` (371-425), `getCv()` / `getValueBytesByCv()` (775-983), `setCv()` / `set()` / `putToOneSlot()` / `updateLastSetLsnIfPresent()` / `remove()` / `removeDelay()` / `handleTrainSampleResult()` (1065-1437)
- `src/main/java/io/velo/SnowFlake.java` — mutable fields and `nextId()` (89-99, 118, 147-180)
- `src/main/java/io/velo/TrainSampleJob.java` — worker-local mutable caches/lists and `resetSampleToTrainList()` (17-74)
- `src/main/java/io/velo/CompressStats.java` — unsynchronized `long` counters and gauge reader (21-95)
- `src/main/java/io/velo/MultiWorkerServer.java` — `handleRequest()` / `getByteBufPromiseByOtherEventloop()` / `transferAsyncReply()` / `handlePipeline()` (550-780)
- `src/main/java/io/velo/persist/OneSlot.java` — `setRequestHandler()` / `requestHandler` (620-626), `isOwnedByCurrentThread()` / `asyncRun()` / `asyncExecute()` / `asyncCall()` (634-729)
- `src/main/java/io/velo/persist/LocalPersist.java` — `requestHandlerArray` binding (96, 226-227, 251-260), `doSthInSlots()` (281-307)
- `src/main/java/io/velo/command/AGroup.java` — `parseSlots()` (74-107), `appendAclUpdateBinlog()` (489-514)
- `src/main/java/io/velo/command/BGroup.java` — `bitop()` (700-761), `blpop()` (1268-1381), `popOtherKeyAsync()` (1393-1413), `addBlockingWaiter()` / `removeBlockingWaiter()` / `recheckBlockingList()` (1438-1482), `blmpop()` (1586-1662), `popOtherKeyMpopAsync()` (1674-1689), `recheckBlockingListMpop()` (1734-1743), `bzpop()` (1825-1911), `bzmpop()` (1920-2054), `popOtherKeyZAsync()` (2066-2081), `popOtherKeyZMpopAsync()` (2093-2108), `addZSetBlockingWaiter()` / `recheckBlockingZSet()` (2179-2207)
- `src/main/java/io/velo/command/CGroup.java` — `parseSlots()` (89-103), `copy()` cross-worker path (655-689)
- `src/main/java/io/velo/command/DGroup.java` — `del()` (285-338), `dumpBytes()` (492-550)
- `src/main/java/io/velo/command/EGroup.java` — `exists()` (185-239)
- `src/main/java/io/velo/command/FGroup.java` — `failover()` (115-198)
- `src/main/java/io/velo/command/GGroup.java` — `deleteDstKeyAndReplyZero()` (736-756), `geosearch()` store paths (1011-1069)
- `src/main/java/io/velo/command/IGroup.java` — `ingest()` (350-505), `ingestSst()` (558-611)
- `src/main/java/io/velo/command/KGroup.java` — `keys()` (80-140)
- `src/main/java/io/velo/command/LGroup.java` — `loadRdb()` (1145-1163)
- `src/main/java/io/velo/command/MGroup.java` — `mget()` (269-347), `mset()` (378-422), `msetnx()` (435-525), `migrate()` (580-742), `manage()` (744-750)
- `src/main/java/io/velo/command/PGroup.java` — `pfcount()` (515-556), `pfmerge()` (558-660)
- `src/main/java/io/velo/command/RGroup.java` — `rename()` (395-450), `moveCrossWorker()` (782-822), `doBlockWhenMove()` / `moveBlockCrossWorker()` (919-1055)
- `src/main/java/io/velo/command/SGroup.java` — `sdiff()` (1345-1401), `sdiffstore()` (1460-1527), `sintercard()` (1600-1659), `sort()` store paths (1898-2102), `smove()` (2140-2184)
- `src/main/java/io/velo/command/WGroup.java` — `handle()` / `registerEventDrivenWait()` (92-175)
- `src/main/java/io/velo/command/XGroup.java` — `handleFetch()` (221-253)
- `src/main/java/io/velo/command/ZGroup.java` — `saveRedisZSetToDst()` (1256-1267), `zdiff()` (1445-1514), `zintercard()` (1656-1714), `zrange` store paths (2156-2271), `zmpop()` (2780-2859)
- `src/main/java/io/velo/command/BlockingList.java` — `addList()` move delivery (420-520)
- `src/main/java/io/velo/command/BlockingZSet.java` — `onZSetSaved()` / `removeEverywhere()` (338-402)
- `src/main/java/io/velo/command/MyRDBVisitorEventListener.java` — whole class (1-146)
- `dyn/src/io/velo/script/ManageCommandHandle.groovy`, `ClusterxCommandHandle.groovy`, `InfoCommandHandle.groovy` (1-10 each) and `dyn/src/io/velo/command/ManageCommand.groovy` (1015-1055)

Reference docs (ground truth):
- `doc/design/11_multithreading_design.md` — worker domains, `@ThreadNeedLocal` rules, cross-thread coordination
- `doc/design/04_command_processing_design.md` — `RequestHandler` dispatch model, `resetContext(...)`, cross-slot behavior
- `doc/design/01_overall_architecture.md` — request flow and threading model

---

## Finding 1 (Bug 96.1): Cross-thread escape of `@ThreadNeedLocal` `BaseCommand` (`this`) lets foreign slot workers concurrently mutate origin-worker `SnowFlake`, `TrainSampleJob`, and `CompressStats`

**Severity:** High
**Class:** Concurrency
**Status:** `FIXED` (`8ea95606`, `5220de55`)

### Cited files / lines
```java
// src/main/java/io/velo/RequestHandler.java:56-65, 163-166
final SnowFlake snowFlake;
final CompressStats compressStats;
final TrainSampleJob trainSampleJob;
final List<TrainSampleJob.TrainSampleKV> sampleToTrainList = new CopyOnWriteArrayList<>();
...
for (var commandGroup : commandGroups) {
    commandGroup.snowFlake = snowFlake;
    commandGroup.init(this);
}
```
```java
// src/main/java/io/velo/SnowFlake.java:92-98, 147-171 — unsynchronized per-worker ID generator
private long sequence = 0L;
long lastStamp = -1L;
...
public long nextId() {
    long currentStamp = getNewStamp();
    if (currentStamp < lastStamp) {
        throw new RuntimeException("Clock moved backwards. refusing to generate id");
    }
    if (currentStamp == lastStamp) {
        sequence = (sequence + 1) & MAX_SEQUENCE;
        if (sequence == 0L) {
            currentStamp = getNextMill();
        }
    } else {
        sequence = 0L;
    }
    lastStamp = currentStamp;
    lastNextId = (currentStamp - START_STAMP) << TIMESTAMP_LEFT
            | datacenterId << DATACENTER_LEFT
            | machineId << MACHINE_LEFT
            | sequence;
    return lastNextId;
}
```
```java
// src/main/java/io/velo/TrainSampleJob.java:17, 53-73 — unsynchronized per-worker Zstd trainer
// "Each instance of this class is associated with a worker ID, thread local safe."
private final HashMap<String, Dict> cacheDict = new HashMap<>();
private List<TrainSampleKV> sampleToTrainListCopy = new ArrayList<>();
private final List<Long> removedSampleKVSeqList = new ArrayList<>();

public void resetSampleToTrainList(List<TrainSampleKV> list) {
    sampleToTrainListCopy = new ArrayList<>(list);
    removedSampleKVSeqList.clear();
}
```
```java
// src/main/java/io/velo/BaseCommand.java:929-931, 1070, 1240, 1257-1299 — called from foreign slot threads
compressStats.decompressedCount++;
compressStats.decompressedCostTimeTotalNs += costT;
...
var seq = snowFlake.nextId();
...
trainSampleJob.resetSampleToTrainList(sampleToTrainList);
handleTrainSampleResult(trainSampleJob.train());
```
```java
// Representative fan-out and cross-slot call sites executing `this.*` on foreign slot workers:
// src/main/java/io/velo/command/IGroup.java:560-578 — ALL slot workers call this.set(...) in a tight loop
var replyFromSlots = localPersist.doSthInSlots(oneSlot -> {
    ...
    set(valueBytes, slotWithKeyHash);
```
```java
// src/main/java/io/velo/command/MGroup.java:401-405 — foreign slot worker calls this.set(...)
var p = oneSlot.asyncRun(() -> {
    for (var one : subList) {
        set(one.valueBytes, one.slotWithKeyHash);
    }
});
```
```java
// src/main/java/io/velo/command/BlockingList.java:451-453, 497-499 — copies pusher's worker services to dst slot
var rGroup = new RGroup(null, baseCommand.getData(), baseCommand.getSocket());
rGroup.from(baseCommand);
dstOneSlot.asyncExecute(() -> rGroup.moveDstCallback(xx.dstSlotWithKeyHash, xx.dstLeft, leftValueBytes, promise.asyncReply::complete));
```

### Root cause
`RequestHandler` is designed as a thread-local per-slot-worker container (`@ThreadNeedLocal`): its `SnowFlake`, `TrainSampleJob`, and `CompressStats` have **zero synchronization** because they are meant to be used only by their owning slot worker thread. All 26 `commandGroups` on `RequestHandler` share references to those exact three objects.

However, cross-slot commands running on `slot-worker-A` submit closures to foreign `OneSlot` eventloops (`slot-worker-B`, or **all** slot workers via `LocalPersist.doSthInSlots`) that capture `this` (or a `from(this)` copy carrying the exact same `snowFlake` / `trainSampleJob` / `compressStats` references) and invoke `BaseCommand` storage helpers (`set`, `setCv`, `getValueBytesByCv`, `saveRedisList`, `saveRedisSet`, `saveRedisZSet`, `saveRedisGeo`, `saveHll`, `storeBitopResult`, `moveDstCallback`) on **`slot-worker-B`'s thread**. While `slot-worker-B` runs the closure, `slot-worker-A` has already returned `AsyncReply` and is handling subsequent requests on the same `RequestHandler` services:

1. **`SnowFlake.nextId()` data race** (`BaseCommand.java:1070, 1146-1147, 1240`): concurrent unsynchronized reads/writes to `lastStamp`, `sequence`, and `lastNextId` across slot workers can:
   - emit **duplicate sequence numbers / duplicate big-string UUIDs** (two threads observe the same `lastStamp` and read-increment-write the same `sequence`, or one thread resets `sequence = 0` on a millisecond rollover while another thread overwrites it);
   - throw spurious `RuntimeException("Clock moved backwards. refusing to generate id")` when thread 1 reads `t+1` and sets `lastStamp = t+1` before thread 2 (which already read `currentStamp = t`) executes `if (currentStamp < lastStamp)`.
2. **`TrainSampleJob` data race** (`BaseCommand.java:1269-1270, 1293-1294` when `isOnDynTrainDictForCompression` is true): concurrent calls to `resetSampleToTrainList` + `train()` + `handleTrainSampleResult()` mutate unsynchronized `HashMap<String, Dict> cacheDict`, `ArrayList sampleToTrainListCopy`, and `ArrayList removedSampleKVSeqList` from multiple threads (`ConcurrentModificationException`, corrupted `HashMap` bucket chains, or lost dict registration).
3. **`CompressStats` data race** (`BaseCommand.java:930-931, 1157-1176, 1221, 1257-1259, 1299`): non-atomic `long++` / `+=` updates from foreign slot workers lose counts and attribute compression/decompression work to the wrong worker's metrics.

Complete list of verified cross-worker escape sites:
- **All-slot parallel bulk writes (highest contention):** `IGroup.ingest()` (`IGroup.java:352, 406, 444, 487`), `IGroup.ingestSst()` (`IGroup.java:560, 576`), `MyRDBVisitorEventListener.onEvent()` (`MyRDBVisitorEventListener.java:55-132`, constructed by `LGroup.java:1156`).
- **Cross-slot write commands:** `MGroup.mset()` (`MGroup.java:401-405`), `MGroup.msetnx()` (`MGroup.java:497-510`), `RGroup.rename()` (`RGroup.java:417-429`), `RGroup.moveCrossWorker()` / `moveBlockCrossWorker()` (`RGroup.java:816-817, 1024-1025`), `CGroup.copy()` (`CGroup.java:669-677`), `SGroup.sort()` (`SGroup.java:1910-1912, 1996-1998, 2086-2088`), `SGroup.smove()` (`SGroup.java:2162-2170`), `GGroup.geosearch()` (`GGroup.java:1027-1029, 1057-1059`), `ZGroup.saveRedisZSetToDst()` (`ZGroup.java:1257-1258`), `ZGroup.zrange` store paths (`ZGroup.java:2164, 2216, 2267`), `ZGroup.zmpop()` (`ZGroup.java:2850`), `BGroup.bitop()` (`BGroup.java:746`), `BGroup` multi-key pop/recheck (`BGroup.java:1400-1412, 1478-1480, 1681-1688, 1739-1741, 2073-2080, 2100-2107, 2203-2205`), `PGroup.pfmerge()` (`PGroup.java:630-646`), `BlockingList.addList()` move delivery (`BlockingList.java:451-453, 497-499`).
- **Cross-slot read commands (`getValueBytesByCv` → `compressStats`):** `MGroup.mget()` (`MGroup.java:302-315`), `MGroup.migrate()` (`MGroup.java:605-606, 665-684`), `BGroup.bitop()` (`BGroup.java:715`), `PGroup.pfcount()` / `pfmerge()` (`PGroup.java:527, 597`), `SGroup.sdiff()` / `sdiffstore()` / `sintercard()` (`SGroup.java:1367, 1470, 1627`), `ZGroup.zdiff()` / `zintercard()` / `zmpop()` (`ZGroup.java:1456, 1660, 2787`).

### Trigger / impact
- Any multi-worker deployment (`slotWorkers >= 2`) running `INGEST` / `INGEST_SST` / `LOAD_RDB`, or running concurrent `SET`s alongside cross-slot `MSET` / `MSETNX` / `RENAME` / `COPY` / `SMOVE` / `Z*STORE` / `SORT STORE` / `BLMOVE`.
- Duplicate `SnowFlake` IDs can cause WAL/key-bucket sequence tie-breaking anomalies or big-string UUID filename collisions (`BigStringFiles`), and false `"Clock moved backwards"` exceptions fail healthy client writes.
- With dynamic dictionary training enabled, concurrent `TrainSampleJob` access can throw `ConcurrentModificationException` or corrupt `cacheDict`.

### Suggested fix direction
Expose `OneSlot.getRequestHandler()` (note `OneSlot.java:622-626` and `LocalPersist.java:226-227` **already** bind each slot to its owning worker's `RequestHandler`) and execute storage read/write helpers inside `targetOneSlot.asyncCall` / `asyncRun` / `asyncExecute` / `doSthInSlots` using the **target slot's own worker services** (`targetHandler.snowFlake`, `targetHandler.compressStats`, `targetHandler.trainSampleJob`, `targetHandler.sampleToTrainList`) rather than the origin worker's `BaseCommand` instance. That preserves lock-free zero-contention execution on every slot worker without adding synchronization to the single-key `SET` hot path.

---

## Finding 2 (Bug 96.2): Same-thread async interleaving overwrites reused `BaseCommand.data` and `BaseCommand.slotWithKeyHashListParsed` before `whenComplete` callbacks run in `MGroup.mget()`, `BGroup.bitop()`, and `ZGroup.zmpop()`

**Severity:** High
**Class:** Concurrency
**Status:** `FIXED` (`5a9ad6fd`, `19e51bbe`)

### Cited files / lines
```java
// src/main/java/io/velo/RequestHandler.java:555-558 — single reused instance per letter per slot worker
var commandGroup = commandGroups[firstByte - 'a'];
commandGroup.resetContext(cmd, data, socket, request);
var reply = commandGroup.handle();
```
```java
// src/main/java/io/velo/command/MGroup.java:321-344 — reads mutable field `this.data` inside whenComplete
Promises.all(promises).whenComplete((r, e) -> {
    ...
    var replies = new Reply[data.length - 1];
    for (var one : valueList) {
        var index = one.index();
        ...
        replies[index] = ...;
    }
    asyncReply.complete(new MultiBulkReply(replies));
});
```
```java
// src/main/java/io/velo/command/BGroup.java:721-741 — reads mutable field `this.data` inside whenComplete
Promises.all(promises).whenComplete((r, e) -> {
    ...
    try {
        // assemble the reads back into the original argument order
        var srcValues = new byte[data.length - 3][];
        for (var p : promises) {
            var reads = p.getResult();
            ...
            for (var read : reads) {
                srcValues[read.index() - 1] = read.valueBytes();
            }
        }
```
```java
// src/main/java/io/velo/command/ZGroup.java:2809-2856 — reads BOTH `this.slotWithKeyHashListParsed` and `this.data` inside whenComplete
Promises.all(rzPromises).whenComplete((r, e) -> {
    ...
    for (int i = 1; i < numKeys; i++) {
        ...
        var rz = item.rz();
        var slotWithKeyHash = slotWithKeyHashListParsed.get(i);

        var valueReplies = zmpopMemberPairReplies(rz, finalIsMin, finalCount);

        var keyBytes = data[2 + i];
        var keyReply = new BulkReply(keyBytes);
        var arr = new Reply[]{keyReply, new MultiBulkReply(valueReplies)};

        var oneSlot = localPersist.oneSlot(slotWithKeyHash.slot());
        oneSlot.asyncExecute(() -> saveRedisZSet(rz, slotWithKeyHash));
        asyncReply.complete(new MultiBulkReply(arr));
        return;
    }
```

### Root cause
`ThreadLocal`-style per-worker reuse via `resetContext(...)` only prevents concurrent access by two threads; it does **not** prevent **same-thread interleaving** across an `AsyncReply` suspension point.

When any of these three commands crosses slot workers, `handle()` submits `oneSlot.asyncCall(...)` promises and immediately returns `AsyncReply` to `MultiWorkerServer`. The slot worker eventloop immediately dequeues the next request for the same command group letter (`M*`, `B*`, or `Z*`) and calls `commandGroup.resetContext(...)`, overwriting `this.data` and `this.slotWithKeyHashListParsed`. When `Promises.all(...).whenComplete(...)` later resumes on that same slot worker, it reads the **new** request's `this.data` and `this.slotWithKeyHashListParsed` instead of the original request's values.

### Trigger / impact
Reproducible deterministically even with just 2 slot workers and 2 pipelined/concurrent commands on the same worker:
- **`MGroup.mget()` (`MGroup.java:333`)**: Request 1 sends cross-slot `MGET k1 k2 k3` (`data.length == 4`). Before remote slots reply, Request 2 sends `MGET x` (`data.length == 2`) on the same worker. Request 1's `whenComplete` allocates `new Reply[1]` and writes `replies[1]` / `replies[2]` → uncaught `ArrayIndexOutOfBoundsException` inside `whenComplete` (the `AsyncReply` is **never settled**, hanging the client connection forever!). Conversely, if Request 2 has more args (e.g. `MSET a 1 b 2 c 3`, `data.length == 7`), `replies` has trailing `null` entries → `NullPointerException` during `MultiBulkReply.buffer()` encoding.
- **`BGroup.bitop()` (`BGroup.java:730`)**: Request 1 sends cross-slot `BITOP AND dst k1 k2` (`data.length == 5`). While remote reads are pending, Request 2 sends `BITCOUNT k1` (`data.length == 2`) on the same worker. Request 1's `whenComplete` executes `new byte[2 - 3][]` → `NegativeArraySizeException`, failing a valid `BITOP` with an error reply. If Request 2 has more args, `computeBitop` treats trailing `null` slots as extra zero-filled source keys, returning corrupted bitwise results (`AND` returns empty!).
- **`ZGroup.zmpop()` (`ZGroup.java:2836, 2840`)**: Request 1 sends cross-slot `ZMPOP 2 z1 z2 MIN` (`z1` empty, `z2` non-empty). While `z2` is being read on slot worker 1, Request 2 sends `ZADD other1 1 a` or `ZDIFF 2 other1 other2` on slot worker 0. Request 1's `whenComplete` reads Request 2's `slotWithKeyHashListParsed.get(1)` and `data[3]`:
  - if Request 2 had only 1 key (`ZADD`), `slotWithKeyHashListParsed.get(1)` throws uncaught `IndexOutOfBoundsException` → `AsyncReply` **hangs forever** and `z2` is never popped;
  - if Request 2 had `>= 2` keys (`ZDIFF 2 other1 other2`), `zmpop` **silently overwrites `other2` with `z2`'s mutated sorted set** (`saveRedisZSet(rz, slotWithKeyHash)`), fails to persist the pop on `z2`, and returns `other2`'s name in the reply — silent data corruption!

### Suggested fix direction
Capture immutable request snapshots in local `final` variables **before** launching any async work:
- `MGroup.mget()`: `final int keyCount = data.length - 1;`
- `BGroup.bitop()`: `final int srcKeyCount = data.length - 3;`
- `ZGroup.zmpop()`: copy the key `SlotWithKeyHash` entries (already looped at `ZGroup.java:2783-2802`) and `byte[]` key names into local arrays/records before `oneSlot.asyncCall`, and never reference `this.data` or `this.slotWithKeyHashListParsed` inside `whenComplete`.

Longer term, remove mutable per-request fields from `BaseCommand` and pass `(Request, ITcpSocket)` as method parameters (see also Findings 96.3 and 96.4).

---

## Finding 3 (Bug 96.3): Reused `BaseCommand.slotWithKeyHashListParsed` and `BaseCommand.socket` are read across async `.then` / `.whenComplete` / `reactor.delay` boundaries in `BGroup` blocking commands

**Severity:** High
**Class:** Concurrency
**Status:** `FIXED` (`5a9ad6fd`, `11ca2c83`)

### Cited files / lines
```java
// src/main/java/io/velo/command/BGroup.java:1393-1413 — recursive .then() reads this.slotWithKeyHashListParsed
private Promise<Reply> popOtherKeyAsync(int fromIndex, ArrayList<String> keys, boolean isLeft) {
    if (fromIndex >= keys.size()) {
        return Promise.of(null);
    }
    var keyBytes = Wal.keyBytes(keys.get(fromIndex));
    var slotWithKeyHash = slotWithKeyHashListParsed.get(fromIndex);
    return localPersist.oneSlot(slotWithKeyHash.slot()).asyncCall(() -> {
        ...
    }).then(reply -> reply != null ? Promise.of(reply) : popOtherKeyAsync(fromIndex + 1, keys, isLeft));
}
// Same pattern in popOtherKeyMpopAsync (:1674-1689), popOtherKeyZAsync (:2066-2081), popOtherKeyZMpopAsync (:2093-2108)
```
```java
// src/main/java/io/velo/command/BGroup.java:1629-1646 — blmpop reads this.socket & this.slotWithKeyHashListParsed in whenComplete + delay
var one = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(asyncReply, socket, isLeft,
        System.currentTimeMillis(), null, popCount, distinctSlots(slotWithKeyHashListParsed));
var waiter = one;
addBlockingWaiter(keys, waiter);
recheckBlockingListMpop(keys, waiter, isLeft, popCount);

if (!isBlockIndefinitely) {
    ...
    reactor.delay(timeoutMillis, () -> {
        if (one.tryMarkDelivered()) {
            asyncReply.complete(NullArrayReply.INSTANCE);
            removeBlockingWaiter(keys, one);
        }
    });
}
// Same whenComplete read of this.socket & this.slotWithKeyHashListParsed in bzmpop (:2021-2027)
```
```java
// src/main/java/io/velo/command/BGroup.java:1438-1482 — helpers read this.slotWithKeyHashListParsed post-async & on timeout!
private void addBlockingWaiter(ArrayList<String> keys, BlockingList.PromiseWithLeftOrRightAndCreatedTime one) {
    ...
    var slot = slotWithKeyHashListParsed.get(i).slot();
    localPersist.oneSlot(slot).asyncExecute(() -> BlockingList.addOne(key, one));
}

private void removeBlockingWaiter(ArrayList<String> keys, BlockingList.PromiseWithLeftOrRightAndCreatedTime one) {
    for (int i = 0; i < keys.size(); i++) {
        var key = keys.get(i);
        var slot = slotWithKeyHashListParsed.get(i).slot();
        localPersist.oneSlot(slot).asyncExecute(() -> BlockingList.removeOne(key, one));
    }
}
// Same field read in recheckBlockingList (:1477), recheckBlockingListMpop (:1738),
// addZSetBlockingWaiter (:2187), recheckBlockingZSet (:2202)
```

### Root cause
All six blocking commands in `BGroup` (`BLPOP`, `BRPOP`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`) rely on `this.slotWithKeyHashListParsed` (and in `blmpop` / `bzmpop`, also `this.socket`) **after** yielding control of the slot worker thread:
1. **Recursive `.then(...)` continuations** (`popOtherKeyAsync:1399`, `popOtherKeyMpopAsync:1680`, `popOtherKeyZAsync:2072`, `popOtherKeyZMpopAsync:2099`): when `keys.size() >= 3` and key 1 lives on another worker, checking key 1 suspends; when `.then(...)` resumes to check key 2, `slotWithKeyHashListParsed.get(fromIndex)` reads whatever `BGroup` command most recently executed `resetContext(...)` on this worker!
2. **`whenComplete` waiter creation & registration** (`blpop:1331-1333`, `blmpop:1629-1635`, `bzpop:1870-1872`, `bzmpop:2021-2027`): `addBlockingWaiter`, `recheckBlockingList`, `recheckBlockingListMpop`, `addZSetBlockingWaiter`, `recheckBlockingZSet`, and the `PromiseWith*` constructors in `blmpop` / `bzmpop` all read `this.slotWithKeyHashListParsed` (and `this.socket` in `blmpop`/`bzmpop`) after `popOtherKey*Async` settles.
3. **Timeout callback (`reactor.delay`) seconds later** (`blpop:1342`, `blmpop:1644`): `removeBlockingWaiter(keys, one)` reads `this.slotWithKeyHashListParsed.get(i).slot()` **when the timeout expires** (potentially seconds or minutes later!). Any single `BGroup` command (`BITCOUNT`, `BF.ADD`, `BITOP`, another `BLPOP`/`BZPOP*`) executed on that worker anywhere during the entire blocking timeout window guarantees `this.slotWithKeyHashListParsed` belongs to a completely different request when the timer fires!

### Trigger / impact
- **Even without heavy concurrency** — simply issue `BLPOP k1 k2 1` (timeout 1s) followed 100ms later by `BITCOUNT anykey` on the same slot worker:
  - When the 1s timer fires, `removeBlockingWaiter` reads `BITCOUNT`'s 1-element `slotWithKeyHashListParsed` with `i = 1` → `IndexOutOfBoundsException`! The waiter on `k2` (and possibly `k1` if `BITCOUNT` hashed to another slot) is **never removed from `BlockingList`** (permanent waiter leak + corrupted `INFO` blocked-client count).
- When another `BGroup` command runs during `popOtherKey*Async`:
  - `addBlockingWaiter` / `addZSetBlockingWaiter` registers the waiter on the **wrong slot worker** (so future `LPUSH`/`RPUSH`/`ZADD` on the real key's slot worker never sees or wakes it, violating Redis blocking semantics).
  - `blmpop` / `bzmpop` stores the **wrong client's `socket`** in `PromiseWith*`, so disconnecting the blocked client leaks its waiter (and can consume and drop list/zset elements for a dead socket), while disconnecting the unrelated client unblocks this live client.
  - Uncaught `IndexOutOfBoundsException` in `.then` / `whenComplete` leaves `AsyncReply` unsettled (client hangs forever) or returns an internal error reply.

### Suggested fix direction
Snapshot `final List<SlotWithKeyHash> slots = List.copyOf(slotWithKeyHashListParsed);` and `final ITcpSocket reqSocket = this.socket;` at the top of `blpop`, `blmpop`, `bzpop`, and `bzmpop`, and pass `slots` explicitly into `popOtherKey*Async`, `addBlockingWaiter`, `removeBlockingWaiter`, `recheckBlockingList*`, `addZSetBlockingWaiter`, and `recheckBlockingZSet` (for `removeBlockingWaiter`, `one.registeredSlots()` already holds the distinct slots — just like `BlockingZSet.removeEverywhere(one)`). Never read `this.slotWithKeyHashListParsed` or `this.socket` inside `.then`, `.whenComplete`, or `reactor.delay`.

---

## Finding 4 (Bug 96.4): Stale reused `BaseCommand.bigStringNoMemoryCopy` and `BaseCommand.socket` read across async hops in `BaseCommand` write/delete paths, `RGroup.moveBlockCrossWorker()`, and `BlockingList` move wake-ups

**Severity:** High
**Class:** Concurrency
**Status:** `FIXED` (`5a9ad6fd`, `799a0176`)

### Cited files / lines
```java
// src/main/java/io/velo/RequestHandler.java:169, 531 — SET shortcut mutates the SAME SGroup instance!
reuseSGroup = (SGroup) commandGroups[18];
...
reuseSGroup.resetContext(cmd, data, socket, request);
reuseSGroup.set(valueBytes, slotWithKeyHashList.getFirst());
```
```java
// src/main/java/io/velo/BaseCommand.java:1142-1195, 1313, 1342-1347, 1366, 1387
public void set(byte[] valueBytes, @NotNull SlotWithKeyHash slotWithKeyHash, int spType, long expireAt, boolean ignoreReadonly) {
    var key = slotWithKeyHash.rawKey;
    if (bigStringNoMemoryCopy != null) {
        ...
        var isWriteOk = oneSlot.getBigStringFiles().writeBigStringBytes(
                bigStringUuid, slotWithKeyHash.bucketIndex, slotWithKeyHash.keyHash,
                valueBytes, bigStringNoMemoryCopy.offset, bigStringNoMemoryCopy.length);
        ...
        SocketInspector.updateLastSetSeq(socket, cvAsBigString.getSeq(), slotWithKeyHash.slot);
        updateLastSetLsnIfPresent(oneSlot, slotWithKeyHash.slot);
        return;
    }
    ...
    SocketInspector.updateLastSetSeq(socket, seq, slot);
}

private void updateLastSetLsnIfPresent(@NotNull OneSlot oneSlot, short slot) {
    var seqBinlog = oneSlot.getSeqBinlog();
    if (seqBinlog != null && oneSlot.getDynConfig() != null && oneSlot.getDynConfig().isBinlogOn()) {
        SocketInspector.updateLastSetLsn(socket, seqBinlog.headLsn(), slot);
    }
}
```
```java
// src/main/java/io/velo/command/RGroup.java:919-925, 1001-1012 — doBlockWhenMove reads stale this.socket after 2 async hops
private AsyncReply doBlockWhenMove(String srcKey, boolean srcLeft, double timeoutSeconds,
                                   SlotWithKeyHash dstSlotWithKeyHash, boolean dstLeft) {
    var xx = new BlockingList.DstKeyAndDstLeftWhenMove(dstSlotWithKeyHash, dstLeft);
    var asyncReply = new AsyncReply();
    var one = BlockingList.addBlockingListPromiseByKey(srcKey, asyncReply, socket, srcLeft, xx);
...
// inside moveBlockCrossWorker: dstOneSlot.asyncExecute -> srcOneSlot.asyncExecute:
if (memberValueBytes == null) {
    var blockingReply = doBlockWhenMove(srcSlotWithKeyHash.rawKey(), srcLeft, timeoutSeconds,
            dstSlotWithKeyHash, dstLeft);
```
```java
// src/main/java/io/velo/command/BlockingList.java:451-453, 497-499 — move wake-up uses pusher's socket, not waiter's
var rGroup = new RGroup(null, baseCommand.getData(), baseCommand.getSocket());
rGroup.from(baseCommand);
dstOneSlot.asyncExecute(() -> rGroup.moveDstCallback(xx.dstSlotWithKeyHash, xx.dstLeft, leftValueBytes, promise.asyncReply::complete));
```

### Root cause
Two mutable per-request fields on `BaseCommand` — `bigStringNoMemoryCopy` and `socket` — are silently read deep inside `BaseCommand` and `RGroup` helpers when executed asynchronously:

1. **`this.bigStringNoMemoryCopy` cross-request corruption (`BaseCommand.java:1144-1196`)**:
   - `RequestHandler.reuseSGroup` IS `commandGroups['s' - 'a']` (`RequestHandler.java:169`). Every `SET k v` (arity 3) shortcut mutates `reuseSGroup.bigStringNoMemoryCopy` via `resetContext(...)` (`RequestHandler.java:531`).
   - Meanwhile, any cross-slot `SGroup` write (`SGroup.smove:2169`, `SGroup.sdiffstore:1522`, `SGroup.sort:1911, 1997, 2087`) calls `this.set(...)` on that exact `SGroup` instance from a foreign slot worker (or after an async bounce-back).
   - If a big-string `SET` arrives on the origin slot worker while the cross-slot `SGroup` write is in flight, `this.bigStringNoMemoryCopy` becomes **non-null**! The `SGroup` write (encoding a `RedisHashKeys` set or `RedisList` into a small `byte[]`) enters `if (bigStringNoMemoryCopy != null)`, reads `bigStringNoMemoryCopy.offset` / `bigStringNoMemoryCopy.length` against the wrong `valueBytes` array → throws `IndexOutOfBoundsException` or persists a corrupt `SP_TYPE_BIG_STRING` record over a set/list key (losing its `spType`!).
   - Furthermore, the field is non-volatile, so cross-thread reads have no JMM visibility guarantee.
2. **`this.socket` cross-client pollution in `BaseCommand` write/delete paths (`BaseCommand.java:1188-1189, 1313, 1345, 1366, 1387`)**:
   - Every cross-slot `set`, `setCv`, `remove`, or `removeDelay` (`MGroup.mset`/`msetnx`/`migrate`, `DGroup.del`, `RGroup.rename`/`move*`, `CGroup.copy`, `SGroup.smove`/`sdiffstore`/`sort`, `GGroup.geosearch`/`deleteDstKeyAndReplyZero`, `ZGroup.*store`/`zmpop`, `PGroup.pfmerge`, `BGroup.bitop`/`popOtherKey*`, `IGroup.ingest*`) calls `SocketInspector.updateLastSetSeq(this.socket, ...)` and `SocketInspector.updateLastSetLsn(this.socket, ...)` using the mutable field `this.socket`.
   - If another client runs a command on the same command-group instance before the async write completes, `this.socket` now points to **Client B's socket**. Client A's write credits Client B's `lastSetLsn`/`lastSetSlot` instead of Client A's:
     - Client A's subsequent `WAIT` can return early (stale lower LSN or `0`) without waiting for Client A's cross-slot write to replicate!
     - Client B's `WAIT` unexpectedly blocks on Client A's slot/LSN!
3. **`this.socket` in `RGroup.moveBlockCrossWorker()` (`RGroup.java:925, 1001-1012`)**:
   - When cross-worker `BLMOVE` / `BRPOPLPUSH` finds the source list became empty between the initial check and step 2 (after `src -> dst -> src` hops), `doBlockWhenMove` registers the waiter under `this.socket` — which may already have been overwritten by another client's `RGroup` command (`RENAME`, `RPUSH`, `RPOP`, `RESTORE`). That breaks disconnect cleanup (`BlockingList.removeBySocket`) and `CLIENT UNBLOCK` for both clients.
4. **`BlockingList.addList()` move wake-up (`BlockingList.java:451-453, 497-499`)**:
   - When an `LPUSH`/`RPUSH` wakes a blocked `BLMOVE`/`BRPOPLPUSH` waiter, `BlockingList` copies the **pusher's** `baseCommand.getSocket()` onto `rGroup` before writing the destination key, crediting the pusher's socket instead of the waiter's (`promise.socket`) while also escaping the pusher's worker-local services (`from(baseCommand)`) to `dstOneSlot`.

### Trigger / impact
- Concurrent big-string `SET` + cross-slot `SMOVE` / `SDIFFSTORE` / `SORT STORE` on `SGroup`: corrupt big-string write or `IndexOutOfBoundsException` on the set/list key.
- Concurrent clients running cross-slot writes + `WAIT`: silent violation of Redis `WAIT` durability guarantees (wrong client socket credited with `lastSetLsn` / `lastSetSlot`).
- Cross-worker `BLMOVE` / `BRPOPLPUSH` racing with `RPUSH`/`RENAME` on the same worker: blocked waiter bound to the wrong socket, leaking on disconnect.

### Suggested fix direction
- Never consult mutable `this.bigStringNoMemoryCopy` inside general `BaseCommand.set(...)` calls — pass `BigStringNoMemoryCopy` explicitly only from the synchronous `SET` path (or as an explicit parameter on a dedicated overload, never inherited by async/internal `set(...)` calls).
- Pass the captured `final ITcpSocket reqSocket` explicitly into `RGroup.doBlockWhenMove(...)` and into cross-slot `set` / `setCv` / `remove` / `removeDelay` helpers (and use `promise.socket` in `BlockingList.addList` move delivery).
- Combined with Finding 96.1, routing cross-slot writes through a worker-owned storage context on `targetOneSlot.getRequestHandler()` with an explicit immutable `(ITcpSocket reqSocket)` parameter fixes Findings 96.1 and 96.4 together.

---

## Notes / non-findings

Checked and verified safe at commit `1997419d3f5ff87745d20b783c8838c2c3036b94`:

- **`RequestHandler.sampleToTrainList`**: Already backed by `CopyOnWriteArrayList<>` (`RequestHandler.java:65`), so concurrent `.add(...)` / `.size()` / `.removeIf(...)` will not corrupt the list structure itself (the race in Finding 96.1 is on `TrainSampleJob`'s unsynchronized `HashMap`/`ArrayList` fields, `SnowFlake`, and `CompressStats`).
- **`dyn/src/io/velo/command/*` (`ManageCommand`, `ClusterxCommand`, `InfoCommand`)**: The Groovy wrapper scripts (`ManageCommandHandle.groovy`, `ClusterxCommandHandle.groovy`, `InfoCommandHandle.groovy`) allocate a **fresh** command instance per request (`new ManageCommand(mGroup)` etc.), so they are immune to `resetContext` overwriting `this.data` / `this.socket`. Their `asyncCall`/`asyncRun`/`doSthInSlots` closures only invoke `OneSlot` methods (`updateDynConfig`, `setBulkLoad`, `flush`, etc.) and do not call `BaseCommand.set(...)` on foreign workers.
- **`RequestHandler.parseSlots(Request)` shared across `net-worker` threads (`MultiWorkerServer.java:733`, `RequestHandler.java:182-236`)**: Audited all 26 `AGroup`–`ZGroup` `parseSlots` implementations. None currently read or write mutable per-request fields on `BaseCommand` (`AGroup.java:90` calls `requestHandler.parseSlots(redirectRequest)` which recurses purely). However, `RequestHandler.java:182, 205` returns a shared mutable `emptySlotWithKeyHashList` across all net workers (safe only because no caller mutates it) and `RequestHandler.java:186` carries a stale `"This method is not thread safe"` Javadoc — worth cleaning up to an immutable empty list or stateless parser registry in a follow-up, not a live race today.
- **`RequestHandler.errorReplyCountTotal` (`RequestHandler.java:73, 560, 597`) and `CompressStats` Prometheus scrape reads (`CompressStats.java:65-93`)**: Plain non-volatile `long` fields read from HTTP/Prometheus scrape threads without happens-before; low-severity monitoring inconsistency (torn ratio reads on `CompressStats`), secondary to the write-write race in Finding 96.1.
- **`FGroup.failover()`, `KGroup.keys()`, `WGroup.wait()`, `XGroup.handleFetch()`, `AGroup.appendAclUpdateBinlog()`**: Checked all async closures; none read mutable `BaseCommand` per-request fields after suspension or mutate `SnowFlake`/`TrainSampleJob`/`CompressStats` on foreign workers.
- **Secondary non-reuse defect spotted while reading `MyRDBVisitorEventListener.java` (out of scope for Bug 96, noted for follow-up)**: Line 64 calls `LGroup.saveRedisList(...)` directly without `oneSlot.asyncExecute(...)`, and lines 82/108 dispatch split-hash field writes to the parent key's `oneSlot` instead of `localPersist.oneSlot(slotWithKeyHashThisField.slot())`.

---

## Reviewer checklist (for AI agent 2)

- **Finding 96.1**:
  1. Construct a 2-thread test hammering a single `SnowFlake` instance (or 2 slot workers running `IGroup.ingestSst` / `MGroup.mset` sharing one `BaseCommand` instance) for 100k iterations and collect all returned IDs into a `Set` → assert duplicate IDs or `"Clock moved backwards"` exceptions occur; verify `TrainSampleJob.resetSampleToTrainList` + `train()` from 2 threads throws `ConcurrentModificationException` or corrupts `cacheDict`.
  2. Static/runtime check: verify `OneSlot.requestHandler` is bound per worker in `LocalPersist.bindOneSlotIfInitialized` (`LocalPersist.java:226-227`) while every listed cross-slot site invokes `this.set` / `this.setCv` / `this.getValueBytesByCv` on the origin worker's `BaseCommand`.
- **Finding 96.2**:
  1. **MGET**: On one reused `MGroup` instance with `crossRequestWorker = true` and a delayed remote slot `Eventloop`, invoke `mget` with 3 keys (`data.length == 4`) to get `asyncReply1`; BEFORE draining the remote eventloop, call `mGroup.resetContext("mget", [mget, k1], ...)` (`data.length == 2`); then drain eventloops → observe `ArrayIndexOutOfBoundsException` and `asyncReply1` left unsettled (or wrong reply size when `data.length` grows).
  2. **BITOP**: On one reused `BGroup` instance with `crossRequestWorker = true`, invoke `BITOP AND dst k1 k2` (`data.length == 5`) to get `asyncReply1`; BEFORE draining, call `bGroup.resetContext("bitcount", [bitcount, k1], ...)` (`data.length == 2`); then drain → observe `NegativeArraySizeException` completing `asyncReply1` exceptionally.
  3. **ZMPOP**: On one reused `ZGroup` instance with `crossRequestWorker = true`, invoke `ZMPOP 2 zEmpty zPop MIN` (`slot 0`, `slot 1`) to get `asyncReply1`; BEFORE draining, call `zGroup.resetContext("zdiff", [zdiff, 2, other1, other2], ...)` with `other2` in `slotWithKeyHashListParsed[1]`; then drain → observe `asyncReply1` replies with `other2` as the key name and overwrites `other2` instead of `zPop` (or hangs on `IndexOutOfBoundsException` if the interleaving command had 1 key).
- **Finding 96.3**:
  1. **Timeout race**: On one reused `BGroup` instance with 2 keys (`k1` on slot 0, `k2` on slot 1), invoke `BLPOP k1 k2 0.1` so it registers the 100ms `reactor.delay` timeout; immediately call `bGroup.resetContext("bitcount", [bitcount, singleKey], ...)` (1-element `slotWithKeyHashListParsed`); let the 100ms timeout fire → observe `removeBlockingWaiter` throws `IndexOutOfBoundsException` at `BGroup.java:1460` and leaks the waiter in `BlockingList` for `k2`.
  2. **Multi-key `.then` / `whenComplete` race**: Invoke `BLMPOP 0.5 3 k1 k2 k3 LEFT` (keys on slots 0, 1, 0) with a delayed slot 1 worker; before slot 1 replies, call `bGroup.resetContext("bitcount", ..., otherSocket, singleKeyReq)` → observe `popOtherKeyMpopAsync` throws `IndexOutOfBoundsException` at `BGroup.java:1680` (or `blmpop` registers the waiter with `otherSocket` and `singleKey`'s slot at `BGroup.java:1629-1635`).
- **Finding 96.4**:
  1. **`bigStringNoMemoryCopy` race**: On one reused `SGroup` instance (`reuseSGroup`), start a cross-slot `SMOVE srcSet dstSet member` (`dstSet` on delayed slot 1); before slot 1 runs `saveRedisSet` → `this.set(...)`, call `sGroup.resetContext("set", ..., bigStringRequestWithNoMemoryCopy)` on the origin worker → when slot 1 executes `this.set(encodedSetBytes, dstSlotWithKeyHash, SP_TYPE_HASH_KEYS)`, it enters `if (bigStringNoMemoryCopy != null)` at `BaseCommand.java:1144` and fails with `IndexOutOfBoundsException` or writes a corrupt big-string value.
  2. **`socket` race**: On one reused `MGroup` (or `RGroup`), start cross-slot `MSET k1 v1 k2 v2` for `socketA` (or `BLMOVE` on `RGroup`); before the remote slot runs `set(...)` (or before `moveBlockCrossWorker` falls into `doBlockWhenMove`), call `resetContext` with `socketB` → verify `SocketInspector` updates `lastSetSeq`/`lastSetLsn` on `socketB` (or registers `BlockingList` waiter under `socketB`) instead of `socketA`.

---

## Fix Log

Implemented per the approved design ([`2026-12-02-base-command-isolation-design.md`](../../docs/plans/2026-12-02-base-command-isolation-design.md)) and plan ([`2026-12-02-base-command-isolation-plan.md`](../../docs/plans/2026-12-02-base-command-isolation-plan.md)). Every fix followed TDD (RED → GREEN), JaCoCo coverage inspection on all modified lines/branches, and `scripts/test_field_access_check.sh --include-methods` (0 field / 0 method issues):

| Task | Findings | Commit | Summary | Verification |
|---|---|---|---|---|
| 1 | 96.1 (core) | `8ea95606` | Exposed `OneSlot.getRequestHandler()`; added `BaseCommand.workerHandlerForSlot` / `snowFlakeForSlot` / `compressStatsForSlot`; routed `getValueBytesByCv`, `setCv`, `set`, and `handleTrainSampleResult` through target-slot worker services (falling back to `this.*` when `byPassGetSet != null` or slot handler is unbound); made `RequestHandler.stop()` `public`. | `BaseCommandTest` + `OneSlotTest` GREEN; JaCoCo 100% of changed lines (`BaseCommand`, `OneSlot`). |
| 2 | 96.1 (direct callers) | `5220de55` | Exposed `@VisibleForTesting RequestHandler.getCompressStats()`; routed direct `snowFlake` / `compressStats` calls in `PGroup` (`persist`, `saveHllBytes`, `getHllWithBytes`), `EGroup`, `GGroup`, and `HGroup` through target-slot helpers. | `PGroupTest`, `EGroupTest`, `GGroupTest`, `HGroupTest` GREEN; JaCoCo 100% of changed lines. |
| 3 | 96.2 / 96.3 / 96.4 (structural isolation) | `5a9ad6fd` | Kept `RequestHandler.commandGroups[26]` strictly as a read-only parser table; isolated private synchronous `reuseGGroup`/`reuseSGroup` (not aliased to `commandGroups[]`, clearing `reuseSGroup.bigStringNoMemoryCopy = null` in `finally`); added 26-case `createCommandGroup(...)` factory allocating fresh per-request `BaseCommand` instances for A–Z commands; replaced shared mutable `emptySlotWithKeyHashList` in `parseSlots` with `new ArrayList<>(0)`. | `RequestHandlerTest` + `MultiWorkerServerTest` GREEN; JaCoCo 26/26 `a..z` branches + `finally` cleanup covered. |
| 4 | 96.2 (async snapshots) | `19e51bbe` | Snapshotted `keyCount` in `MGroup.mget()`, `srcKeyCount` in `BGroup.bitop()`, and `targetSlots[]`/`targetKeyBytes[]` in `ZGroup.zmpop()` before `Promises.all(...).whenComplete(...)`. RED reproduced `ArrayIndexOutOfBoundsException` + hung `AsyncReply` (`mget`), `NegativeArraySizeException` (`bitop`), and wrong-key overwrite (`zmpop`). | `MGroupTest`, `BGroupTest`, `ZGroupPart2Test` GREEN; JaCoCo 100% of changed lines. |
| 5 | 96.3 (blocking snapshots) | `11ca2c83` | Snapshotted `slots = List.copyOf(slotWithKeyHashListParsed)` and `reqSocket = this.socket` in `BGroup` (`blpop`, `blmpop`, `bzpop`, `bzmpop`); passed `slots` explicitly into `popOtherKey*Async`, `add*BlockingWaiter`, `recheck*`; switched `removeBlockingWaiter(one)` to `one.registeredSlots()`. RED reproduced `IndexOutOfBoundsException` on timeout cleanup and `.then` continuation. | `BGroupTest`, `BlockingListTest`, `BlockingZSetTest` GREEN; JaCoCo 100% of changed lines. |
| 6 | 96.4 (move socket preservation) | `799a0176` | Captured `reqSocket` in `RGroup.moveBlock()` → `moveBlockCrossWorker()` → `doBlockWhenMove(...)`; updated `BlockingList.addList()` move wake-up (`BlockingList.java:451, 497`) to pass `promise.socket()` instead of `baseCommand.getSocket()`. RED reproduced waiter bound to overwritten `socketB` (`RGroupTest`) and destination write credited to pusher socket (`BlockingListTest`). | `RGroupTest`, `BlockingListTest`, `LGroupTest` GREEN; JaCoCo 100% of changed lines (`BlockingList` 49/49). |

### Final Regression & Static Check
- **16-suite enumerated regression run:** **400 tests, 0 failures, 0 errors, 0 skipped** (`BaseCommandTest` 25, `RequestHandlerTest` 9, `MultiWorkerServerTest` 28, `OneSlotTest` 40, `PGroupTest` 24, `EGroupTest` 16, `GGroupTest` 30, `HGroupTest` 57, `MGroupTest` 14, `BGroupTest` 51, `ZGroupPart2Test` 18, `RGroupTest` 27, `BlockingListTest` 8, `BlockingZSetTest` 5, `LGroupTest` 41, `CommandCommandTest` 7).
- **Groovy test visibility check (`scripts/test_field_access_check.sh --include-methods`):** **196 files scanned, 0 field issues, 0 method issues**.
- **Design docs synced:** `doc/design/04_command_processing_design.md`, `doc/design/06_response_encoding_design.md`, and `doc/design/11_multithreading_design.md` (including net/slot worker split rationale and the explicit **strict single-slot atomicity, best-effort cross-slot** contract).
