# Thread-Ownership Phase 1 Implementation Plan (ShardOwner, Explicit Checks, MultiWorkerTestHarness)

Date: 2026-12-03
Status: Approved for execution (round 5, 2026-12-03)
Source: `docs/plans/2026-12-02-thread-ownership-model-design.md` — approved design; Phase 1 row of Revision 1 item 11, plus Revision 1 items 3/5 and Revision 2 item 3
Related: `docs/plans/2026-12-02-thread-ownership-model-design.md`, `doc/design/11_multithreading_design.md`, `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md`, `doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md`, `doc/skills/velo-design-plan/SKILL.md`, `doc/skills/velo-design-plan/templates/plan.md`, `AGENTS.md`
Reviewed commit: `72c16ab0`

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Replace the four independent owner-thread mechanisms with one `ShardOwner` primitive bound on the slot-worker
threads at startup, put an explicit `check()` on every mutating entry point of the worker-owned services (`SnowFlake`,
`TrainSampleJob`, encapsulated `CompressStats`, `BlockingList.Inner`, `BlockingZSet.Inner`) and on `OneSlot`, and prove in
a new `MultiWorkerTestHarness` (2–4 real slot-worker threads) that every historical cross-thread bug class now throws
`OwnershipViolationException`.

**Architecture:** `ShardOwner` is one object per slot worker, created in `MultiWorkerServer.onStart()` and bound **on the
worker thread** before the event loop runs (Revision 2 item 3). It replaces `OneSlot.threadIdProtectedForSafe`,
`BlockingList/BlockingZSet.Inner.expectThreadId`, and — for slot workers — `StaticGlobalV.getSlotThreadLocalIndexByCurrentThread()`.
Worker-owned services hold an optional `ShardOwner` and call `check()` at their mutating entry points; a service with **no**
owner is not worker-owned (per-request `TrainSampleJob` in `ManageCommand`, `BaseCommand.mockAGroup` fixtures) and stays
unchecked. `OneSlot` keeps today's strict behaviour: an unbound slot throws. No locks, no new dependencies, no agent:
`@ThreadNeedLocal` stays `@Retention(SOURCE)` and advisory (design Revision 1 item 3). `SlotHub`, `ShardContext`,
`ShardStorage`, `TopologyService`, `WriteAttribution` are **not** in this phase.

**Tech Stack:** Java 21, Groovy/Spock 2.4, Gradle 8.14, JaCoCo 0.8.12 (HTML only; `scripts/jacoco_cover.py`).

---

## Scope

### In scope

- `ShardOwner` + `OwnershipViolationException` (new types).
- Startup binding in `MultiWorkerServer.onStart()`; publication to `StaticGlobalV` and `LocalPersist`.
- `OneSlot` ownership state → `ShardOwner`.
- `Dict` / `SocketInspector` slot-worker index lookup → `ShardOwner.current()` (O(1)), legacy scan kept as fallback.
- Explicit `check()` on `SnowFlake.nextId()`/`getLastNextId()`, `TrainSampleJob.train()`/`resetSampleToTrainList()`,
  encapsulated `CompressStats` mutators, every method of `BlockingList.Inner` and `BlockingZSet.Inner`.
- `MultiWorkerTestHarness` + an ownership-violation spec (the Phase 1 exit criterion).
- Doc sync of `doc/design/11_multithreading_design.md` (its ownership section and several inline citations are stale —
  see Task 1).

### Out of scope (explicit)

- `SlotHub` / `ShardContext` / `ShardStorage` / capture checks / migration of the 87 hand-off sites → design Phase 2.
- `TopologyService` / `RuntimeFlags` / `WriteAttribution` / per-slot `WAIT` table → design Phase 3.
- `IndexHandler` / `IndexHandlerPool` (`IndexHandler.java:28,39,53`, `IndexHandlerPool.java:119`) — design Revision 1 item 3
  removes it from Phase 1.
- Any ByteBuddy / ArchUnit / ASM dependency (none is on the test classpath today; `build.gradle:148-149` is the whole test
  dependency set).
- `getNetThreadLocalIndexByCurrentThread()` — it only selects a metrics-counter array slot on net workers and is not an
  ownership question (design Revision 1 item 5b).

### Already landed — not in this plan (Bug 97 point fixes)

From `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:1112-1127` (fix log), all on `main` at `72c16ab0`:

| Finding | Commits | Status |
|---|---|---|
| 97.1 `load-rdb` hand-off, list TTL, >10 000 truncation, promise shape | `81cc42b9`, `7ec164fc`, `3a00b5f7`, `c5b741f0` | done |
| 97.4 `WAIT` per-slot table + replica intersection + pipeline barrier | `c57ea3b1`, `144d240b` | done |
| 97.5 key-analysis sampling counter | `3880e331` | done |
| 97.6 `Debug` flags `volatile` | `578e3908` | done |
| 97.7 `FLUSHDB`/`FLUSHALL` ack after index clear | `788224f7` | done |
| 97.2 / 97.3 cluster topology | — | **deferred to design Phase 3** (bug doc `:1065-1072`) |

Phase 1 therefore ~~closes **Gap 6 only** (nothing enforces the model in CI) plus the structural half of Gap 1.~~ **[Rev 4 — D1 ruling]** closes the **structural half of Gap 6** — explicit `check()` at every mutating entry point of the worker-owned services, plus a harness that makes a foreign-thread access reachable and assertable in CI — and the structural half of Gap 1. It does **not** make the existing cross-slot suites run on ≥2 bound workers; that CI-regression half of Gap 6 is a Phase 2 exit criterion, per migrated command group (design `:456`, Task 1A). No existing suite is converted to `MultiWorkerTestHarness` in this plan.

---

## Current Behavior

- Ownership is expressed by four unrelated mechanisms, none of which is shared:
  1. `OneSlot.threadIdProtectedForSafe` + private `checkCurrentThreadId()` (24 call sites).
  2. `IndexHandler.threadIdProtectedForSafe` (branch only, no throw; out of scope).
  3. `BlockingList.Inner.expectThreadId` / `BlockingZSet.Inner.expectThreadId`, resolved by a linear scan; **no `Inner`
     method checks anything** — enforcement is entirely inside the two static lookups.
  4. `StaticGlobalV.getSlotThreadLocalIndexByCurrentThread()` / `getNetThreadLocalIndexByCurrentThread()` — O(n) scans on
     the compress/decompress hot path and on every socket read/write.
- Two independent sources of slot-owner thread ids exist and can disagree: `MultiWorkerServer` fills
  `slotWorkerThreadIds` from a `CountDownLatch`-published `long[1]`, while `BlockingList`/`BlockingZSet` derive theirs from
  `eventloop.getEventloopThread()` and fall back to `Thread.currentThread()` for a not-yet-run loop.
- The worker-owned services (`SnowFlake`, `TrainSampleJob`, `CompressStats`, `sampleToTrainList`) have **no** thread check
  at all; `CompressStats` exposes seven `public long` fields mutated directly.
- Nothing asserts ownership in CI: `IllegalStateException("Thread id not match, …")` has **zero** occurrences in
  `src/test` / `dyn/test`, and no `OwnershipViolationException` type exists anywhere.

## Target Behavior

- One `ShardOwner` per slot worker, bound on the worker thread at startup, is the single source of owner identity.
- `OneSlot`, `BlockingList.Inner`, `BlockingZSet.Inner` hold a `ShardOwner`; `Dict`/`SocketInspector` resolve the
  slot-worker index from `ShardOwner.current()`.
- Every mutating entry point of the worker-owned services calls `check()` and throws `OwnershipViolationException` from a
  foreign thread; the owner thread is unaffected and pays one `long` compare.
- Unbound services stay unchecked and unbound `OneSlot`s still throw — both are asserted by tests, not assumed.
- `MultiWorkerTestHarness` runs 2–4 real slot-worker event loops with real `RequestHandler`s and real `OneSlot`s on
  distinct threads, and every historical bug class throws `OwnershipViolationException` there.

## Command Path Audit

Every path that can reach an owner-checked entry point in Phase 1, with the thread it runs on today:

| Path | Entry | Thread today | After Phase 1 |
|---|---|---|---|
| Single-slot command | `RequestHandler.handle` → `BaseCommand.set/get` → `OneSlot.put/get` | owning slot worker | unchanged, `check()` passes |
| Cross-slot fan-out | `OneSlot.asyncRun/asyncCall/asyncExecute` → target owner | target slot worker | unchanged |
| `load-rdb` | `LGroup.loadRdb` → `MyRDBVisitorEventListener.onEvent` → `oneSlot.asyncRun(...)` | parse thread → owner | unchanged (promises already collected, `c5b741f0`) |
| Blocking register / wake-up | `BGroup:1368,1461,1474`, `LGroup:953`, `RGroup:955`, `ZGroup:747` | owning slot worker (`asyncExecute` hop for multi-key) | `Inner` methods now self-check |
| Socket close cleanup | `SocketInspector:1072,1075` → `removeBySocket` / `removeEverywhere` | net worker → each slot-worker loop | must stay **null-tolerant** |
| Slot lazy init | `LocalPersist.ensureOneSlotInitialized` → `new OneSlot(...)` → `snowFlake.nextId()` (`OneSlot.java:227`) | DI thread at boot, **foreign** slot worker at runtime (`ManageCommand`, `ClusterxCommand`) | needs an explicit unchecked escape hatch |
| Metrics scrape | `?metrics` → `SimpleGauge` raw getters (`CompressStats.java:65-93`, `RequestHandler.java:681-688`) | any worker thread | must stay **unchecked** |
| Shutdown | `MultiWorkerServer.onStop` → `RequestHandler.stop()` → `compressStats.cleanUp()` (`RequestHandler.java:121-128`) | launcher thread | must stay **unchecked** |
| Compress / decompress | `Dict.compress*/decompress*` (5 sites) via `CompressedValue`, `TypeValueCodec` | owning slot worker | index from `ShardOwner.current()` |

## Open Review Questions

**OQ1 — Exception hierarchy.** `OwnershipViolationException extends IllegalStateException` (recommended) or
`extends RuntimeException`?
Evidence: redis-replicator 3.10.0 `ValueIterableEventListener` contains `catch (IllegalStateException ignore)` and
`AbstractReplicator.java:195` has `catch (Throwable e)`; production has one `catch (IllegalStateException)`
(`src/main/java/io/velo/tools/TestFieldAccessCheck.java:337`) and ~30 `catch (RuntimeException|Throwable)` sites
(`MultiWorkerServer.java:694`, `TaskRunnable.java:123`, `PrimaryTaskRunnable.java:42`, `SeqBinlog`, `RoleController`,
`UpstreamSession`, `DownstreamRegistry.java:176`, `Chunk.java:436`, `SimpleGauge.java:117`, `TcpClient.java:195`,
`ClusterxCommand.groovy:1039`). Extending `IllegalStateException` keeps every existing catch site behaving exactly as
today (no silent behaviour change in the RDB listener path) and still satisfies `AGENTS.md` ("custom exceptions extend
`RuntimeException`"). Extending `RuntimeException` makes an ownership violation inside the RDB listener escape the
library's `ignore` and reach the exception listener — arguably better, but a behaviour change inside Phase 1.
Ruling needed; the plan assumes `IllegalStateException`.

**OQ2 — `SnowFlake` instance ↔ worker mapping is defective and blocks a per-instance check.** Verified:
`MultiWorkerServer.java:1004-1007` allocates `slotNumber` instances; `RequestHandler` *w* takes `snowFlakes[w]`
(`MultiWorkerServer.java:1645`); `OneSlot` *s* takes `snowFlakes[s % netWorkers]` (`LocalPersist.java:164-165`, the only
use of the `netWorkers` field, `LocalPersist.java:93`); the owner thread of slot *s* is `s % slotWorkers`
(`LocalPersist.java:228`). With `netWorkers != slotWorkers` — legal under the bootstrap constraints in
`doc/design/11_multithreading_design.md:252-253` — one `SnowFlake` instance is mutated from **two** owner threads through
`KeyBucket.updateSeq` (`KeyBucket.java:457`), `Wal.removeDelay` (`Wal.java:756`), `SegmentBatch` (`SegmentBatch.java:208,358`),
`SegmentBatch2` (`SegmentBatch2.java:149`) and `OneSlot.put` (`OneSlot.java:2323`), and `RequestHandler.snowFlake` and
`OneSlot.snowFlake` are different objects for the same slot. A per-instance `check()` cannot be sound until the modulus
is `slotWorkers`. Task 6 fixes it via a new 6-arg `LocalPersist.initSlots` overload (the 5-arg one keeps `netWorkers` so
the 13 existing test/jmh call sites are untouched) and `MultiWorkerServer.java:1619` passing the real `slotWorkers`.
**Ruling needed on the ID-space consequence:** slots that used to own a private instance now share one instance per
worker; `SnowFlake.java:126-133` already documents that sequence bits are per instance and not comparable across
instances, and `KeyBucket.java:458-460` only compares seqs for equality, so the plan treats this as safe — the reviewer
must confirm or require a per-worker `machineId`.

**OQ3 — `Dict` / `SocketInspector` index fallback.** Recommended: `ShardOwner.current() != null ? current().workerId() :
STATIC_GLOBAL_V.getSlotThreadLocalIndexByCurrentThread()`. This keeps the 10+ test files that overwrite
`STATIC_GLOBAL_V.slotWorkerThreadIds` directly (`SocketInspectorTest`, `MultiWorkerServerTest`, `CGroupTest`,
`BaseCommandTest:1120`, `DictTest:191`, `CompressedValueTest:477`, `TrainSampleJobTest:78`, `RedisHHTest:262`,
`IGroupTest:687`, `ManageCommandTest:380`) compiling without edits, at the cost of two code paths. The alternative is
migrating all of them. Ruling needed.

**OQ4 — `CompressStats` encapsulation surface.** Which readers stay unchecked? The plan keeps the Prometheus raw getter
(`CompressStats.java:65-93`), `cleanUp()` (`CompressStats.java:97-99`, reached from `RequestHandler.java:127` on the
shutdown thread) and `@VisibleForTesting` raw getters unchecked, and makes the 19 mutation sites
(`BaseCommand.java:975,976,1210,1216,1217,1218,1228,1229,1273,1308,1309,1310,1350`; `PGroup.java:397,398,399,400,429,430`)
go through checked mutators. Tests that write fields directly (`CompressStatsTest.groovy:12-30`,
`BaseCommandTest.groovy:918-1070,1438-1443,1457`, `PGroupTest.groovy:655-658`) must be updated. Ruling needed: update the
tests, or keep a package-private unchecked setter for them?

**OQ5 — Blocking `Inner` owner source and unchecked diagnostics.** `initBySlotWorkerEventloopArray` derives owner ids from
`eventloop.getEventloopThread()` (`BlockingList.java:237-238`, `BlockingZSet.java:198-199`) — a second source of truth
that can disagree with `slotWorkerThreadIds` and, for a not-yet-run loop, binds to the **launcher** thread. Task 9 adds
`initBySlotWorkerOwners(ShardOwner[])` for production and keeps the eventloop overload as a test bridge. The plan also
keeps `blockingKeyCount()` (`BlockingList.java:366-372`), `clearBlockingListPromisesForAllKeys()`
(`BlockingList.java:662-669`) and `removeBySocket` (`BlockingList.java:625-660`) unchecked — they touch `Inner` **fields**
(`inner.keyCount`, `inner.blockingListPromisesByKey`) directly, not `Inner` methods. Ruling needed: acceptable, or should
they be owner-checked too?

**OQ6 — `LocalPersist.fixSlotThreadId(short, long)` is public, un-annotated, and has ~180 test/jmh call sites**
(`LocalPersist.java:636-643`; `MultiWorkerServer.java:1178` says its production loop was replaced). The plan keeps the
signature and re-implements it as an owner rebind, so 39 test files / 219 hits do not change. Ruling needed: keep the
bridge, or annotate `@TestOnly` and migrate?

---

## Current Code Findings

Every claim below was read at `72c16ab0`; excerpts are verbatim.

### Ownership primitives

- `src/main/java/io/velo/persist/OneSlot.java:2156` — package-private `volatile` owner id, sentinel `-1`:
```java
2156:    volatile long threadIdProtectedForSafe = -1;
```
- `src/main/java/io/velo/persist/OneSlot.java:1599-1604` — the only guard; `private`, throws `IllegalStateException`:
```java
1599:    private void checkCurrentThreadId() {
1600:        var threadId = Thread.currentThread().threadId();
1601:        if (threadId != threadIdProtectedForSafe) {
1602:            throw new IllegalStateException("Thread id not match, thread id=" + threadId + ", thread id protected for safe=" + threadIdProtectedForSafe);
1603:        }
1604:    }
```
  Called from **24** sites: `481, 581, 605, 1615, 1690, 1762, 1868, 1924, 1956, 1987, 2021, 2039, 2103, 2235, 2272, 2503, 2626, 2642, 2653, 2920, 2940, 2971, 3001, 3033`.
- `src/main/java/io/velo/persist/OneSlot.java:662-664` — public, non-throwing predicate; external callers
  `WGroup.java:183`, `ZGroup.java:1453`, `repl/v2/LocalPersistSlotRoleOperations.java:84`:
```java
662:    public boolean isOwnedByCurrentThread() {
663:        return Thread.currentThread().threadId() == threadIdProtectedForSafe;
664:    }
```
- `src/main/java/io/velo/persist/OneSlot.java:672-704` (`asyncRun`), `:711-723` (`asyncExecute`, fire-and-forget, no
  promise), `:733-756` (`asyncCall`) — all three branch on the thread id; `Promise.ofFuture` appears exactly twice
  (`:688`, `:744`); none of the three null-checks `slotWorkerEventloop`.
- `src/main/java/io/velo/persist/OneSlot.java:1672` — `warmUp()` reads the owner id but does **not** guard:
```java
1672:        if (loop == null || Thread.currentThread().threadId() == threadIdProtectedForSafe) {
```
- `src/main/java/io/velo/persist/OneSlot.java:2163-2166` — the only cross-package setter, `@TestOnly`:
```java
2163:    @TestOnly
2164:    public void setSlotWorkerThreadId(long threadId) {
2165:        this.threadIdProtectedForSafe = threadId;
2166:    }
```
- `src/main/java/io/velo/persist/OneSlot.java:227` — construction-time id generation on whatever thread creates the slot:
```java
227:            this.masterUuid = snowFlake.nextId();
```
- `src/main/java/io/velo/persist/LocalPersist.java:224-236` — binding, indexed by `slot % slotWorkerThreadIds.length`:
```java
228:        int i = oneSlot.slot() % slotWorkerThreadIds.length;
229:        oneSlot.threadIdProtectedForSafe = slotWorkerThreadIds[i];
```
- `src/main/java/io/velo/persist/LocalPersist.java:258-267` — `initSlotRuntimeBindings(Eventloop[], RequestHandler[], long[])`;
  called once from `MultiWorkerServer.java:1180`.
- `src/main/java/io/velo/persist/LocalPersist.java:164-165` — the snowflake modulus (only use of the `netWorkers` field,
  declared at `:93`):
```java
164:        var i = slot % netWorkers;
165:        var oneSlot = new OneSlot(slot, slotNumber, snowFlakes[i], persistDir, binlogOn);
```
- `src/main/java/io/velo/persist/LocalPersist.java:332` (`@TestOnly addOneSlot`), `:640-643` (`fixSlotThreadId`, public,
  un-annotated), `:649-655` (`currentThreadFirstOneSlot`, reads the field at `:651`), `:663-671` (`currentThreadSlots`,
  reads it at `:667`), `:790-802` (`@TestOnly cleanUp()` rewrites **every** slot's owner to the caller at `:795`, then
  calls `oneSlot.cleanUp()`), `:838-844` (javadoc of `cleanUpAsync()` explaining why production does not rewrite it).
- `src/main/java/io/velo/persist/index/IndexHandler.java:28,39,53` and `IndexHandlerPool.java:119` — a fifth mechanism
  (field is **not** `volatile`, `asyncRun` only branches, `cleanUp()` rewrites ownership to the caller). Out of scope.

### Startup binding

- `src/main/java/io/velo/MultiWorkerServer.java:1106-1146` — the whole binding sequence; the dedicated-thread path records
  its own id and counts down before `eventloop.run()`:
```java
1130:                var waitLatch = new CountDownLatch(1);
1131:                final long[] threadIdArray = new long[1];
1132:                new Thread(() -> {
1133:                    threadIdArray[0] = Thread.currentThread().threadId();
1135:                    waitLatch.countDown();
1136:                    eventloop.run();
1137:                }).start();
1138:                waitLatch.await();
```
- `src/main/java/io/velo/MultiWorkerServer.java:1110-1121` — the reuse path (`slotWorkers == 1 && netWorkers == 1`) reads
  `eventloop.getEventloopThread().threadId()` at `:1118` and arms the scheduler at `:1121`.
- `src/main/java/io/velo/MultiWorkerServer.java:1149-1156` — `netWorkerThreadIds` filled from `getEventloopThread()`
  (no null check, unlike the `assert` at `:1117`), then both arrays published to `STATIC_GLOBAL_V`.
- `src/main/java/io/velo/MultiWorkerServer.java:1162-1163` — `BlockingList`/`BlockingZSet` seeded from the eventloop array;
  `:1180-1181` — `initSlotRuntimeBindings` + `initSlotTaskRunnables`.
- `src/main/java/io/velo/MultiWorkerServer.java:1717,1723` — `public volatile long[] slotWorkerThreadIds / netWorkerThreadIds`
  on `StaticGlobalV`; `:1792-1800` and `:1808-1816` — the two O(n) scans, returning `-1` on a miss.
- `src/main/java/io/velo/MultiWorkerServer.java:1002-1009` — `snowFlakes()` allocates `slotNumber` instances;
  `:1619` — `localPersist.initSlots((byte) netWorkers, (short) slotNumber, snowFlakes, persistDir, …)`;
  `:1639-1648` — `new RequestHandler((byte) i, (byte) slotWorkers, (short) slotNumber, snowFlakes[i], config)` at `:1645`.

### Worker-owned services

- `src/main/java/io/velo/SnowFlake.java:89,95,115` — unsynchronized mutable state (`sequence`, `lastStamp`, `lastNextId`);
  `:122-124` `getLastNextId()`; `:144-168` `nextId()` (no thread check anywhere in the file); `:134-136` and `:200-206`
  are static and must stay check-free; `:215-218` is `@TestOnly` static.
- `src/main/java/io/velo/TrainSampleJob.java:23,53,58,63` — `workerId`, `cacheDict` (`HashMap`), `sampleToTrainListCopy`
  (plain `ArrayList`), `removedSampleKVSeqList`; `:36-38` ctor; `:70-73` `resetSampleToTrainList`; `:245-299` `train()`;
  `:126-161` statics that an existing 2-thread test exercises (`TrainSampleJobTest.groovy:131`) and that must stay
  check-free.
- `src/main/java/io/velo/TrainSampleJob.java` instances that are **not** worker-owned: `dyn/src/io/velo/command/ManageCommand.groovy:708-711`
```groovy
709:        def trainSampleJob = new TrainSampleJob(workerId)
710:        trainSampleJob.resetSampleToTrainList(sampleToTrainList)
711:        def trainSampleResult = trainSampleJob.train()
```
- `src/main/java/io/velo/CompressStats.java:26,31,36,41,46,51,56` — seven `public long` fields; `:64-94` the constructor
  registers a Prometheus raw getter that reads all seven **off-thread**; `:97-99` `cleanUp()`.
- `src/main/java/io/velo/RequestHandler.java:88-108` — the worker-owned fields (`snowFlake`, `compressStats`,
  `trainSampleJob`, `sampleToTrainList` as `CopyOnWriteArrayList`), `:100-103` `@VisibleForTesting getCompressStats()`,
  `:121-128` `stop()` (calls `compressStats.cleanUp()` at `:127` from the shutdown thread), `:157` / `:161-163`
  construction, `:680-689` the metrics raw getter reading `sampleToTrainList.size()` at `:685`.
- `src/main/java/io/velo/BaseCommand.java:426-454` — per-call-site routing:
```java
426:    protected @Nullable RequestHandler workerHandlerForSlot(short slot) {
427:        if (byPassGetSet != null || !localPersist.isOneSlotInitialized(slot)) {
428:            return null;
429:        }
430:        var oneSlot = localPersist.oneSlot(slot);
431:        return oneSlot != null ? oneSlot.getRequestHandler() : null;
```
- `src/main/java/io/velo/BaseCommand.java:1187-1195` — the second routing site, resolving all five worker-owned values;
  `:1199-1200,1291` `activeSnowFlake.nextId()`; `:1210,1216-1218,1228-1229,1273,1308-1310,1350` `CompressStats`
  mutations; `:1315-1345` sample collection + `resetSampleToTrainList`/`train`; `:974-976` the `getValueBytesByCv`
  decompress counters; `:1461-1463` `handleTrainSampleResult` uses the **inherited** list.

### Blocking types

- `src/main/java/io/velo/command/BlockingList.java:207-214` — per-worker `slotWorkerEventloopArray` / `inners`;
  `:222-226` the static initializer seeds `Inner[0]` with `Thread.currentThread().threadId()`;
  `:233-244` `initBySlotWorkerEventloopArray` derives ids from `getEventloopThread()`:
```java
238:            newInners[i] = new Inner(eventloopThread != null ? eventloopThread.threadId() : Thread.currentThread().threadId());
```
- `src/main/java/io/velo/command/BlockingList.java:253-262` / `:269-278` — `getInnerOrNull()` / `getInner()`; the latter throws
  `IllegalStateException("No inner instance found for thread ID: " + currentThreadId)` at `:277`.
- `src/main/java/io/velo/command/BlockingList.java:280-330` — `Inner` with `final long expectThreadId` (`:286`) and three
  methods (`addOne` `:292-300`, `releaseRegistration` `:308-312`, `removeOne` `:314-329`); **none of them checks the
  thread**.
- `src/main/java/io/velo/command/BlockingList.java:339,349,396,584,595` — `getInner()` call sites (throwing);
  `:612,632` — `getInnerOrNull()` call sites (null-tolerant, reached from `SocketInspector.java:1072`).
- `src/main/java/io/velo/command/BlockingList.java:366-372`, `:625-660`, `:662-669` — `blockingKeyCount()`,
  `removeBySocket`, `clearBlockingListPromisesForAllKeys` touch `Inner` **fields** directly (`inner.keyCount`,
  `inner.blockingListPromisesByKey`) with no thread check.
- `src/main/java/io/velo/command/BlockingZSet.java` — the twin: `:168-175` arrays, `:183-187` static seed,
  `:194-205` init, `:212-221` `getInner()` (throws at `:220`), `:230-239` `getInnerOrNull()`, `:241-281` `Inner`
  (`expectThreadId` at `:247`, `addOne` `:253-261`, `removeOne` `:263-280`), null-tolerant call sites `:341,396,416`,
  unchecked iterators `:317-323`, `:446-453`. Asymmetry worth preserving: `BlockingZSet.onZSetSaved` (`:338-345`) is
  null-tolerant while `BlockingList.setReplyIfBlockingListExist` (`:396`) throws.

### Index lookups

- `src/main/java/io/velo/Dict.java:238,260,282,301,324` — five identical slot-worker index lookups inside methods that
  receive no context parameter; a `-1` result indexes `ctxCompressArray[-1]` / `decompressCtxArray[-1]` with no guard.
- `src/main/java/io/velo/SocketInspector.java:906,926,958,1083` — net-worker lookups (unchanged by this plan);
  `:931,963` — the slot-worker fallback used when a slot eventloop triggers a socket read/write, guarded only by a
  disabled-in-production `assert`.

### Test infrastructure

- `build.gradle:148-149` — the entire test dependency set is `jol-core` + `spock-core 2.4-groovy-5.0`; no ByteBuddy,
  ArchUnit, Objenesis. `build.gradle:163-173` — `useJUnitPlatform()`, `maxHeapSize '8G'`, `forkEvery = 1`.
- `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:25-38` — `prepareLocalPersist(byte netWorkers = 1, short slotNumber = 1)`,
  the shared bootstrap (`initSlots` + `debugMode`).
- `initSlotRuntimeBindings` test call sites (all pass `null` or an all-null `RequestHandler[]`):
  `MultiWorkerServerTest.groovy:726`, `RGroupTest.groovy:317,439,1142`, `BGroupTest.groovy:1724,2170,3010`,
  `LGroupTest.groovy:1297`, `LocalPersistTest.groovy:621,657`.
- No test binds real `RequestHandler`s to real `OneSlot`s on distinct threads: `BaseCommandTest.groovy:1390`
  (`test target slot worker services isolation`) and `PGroupTest.groovy:623` pin **both** slots to the current thread.
- `startWorkerThread` is duplicated privately in `RGroupTest.groovy:103` and `BGroupTest.groovy:1784`.
- No test asserts the ownership guard: `Thread id not match` has zero hits in `src/test` / `dyn/test`.
- Owner-API churn if the signatures change: 39 files / 219 hits of
  `fixSlotThreadId|setSlotWorkerThreadId|threadIdProtectedForSafe` (incl. `src/jmh`), which is why Tasks 4 and 6 keep
  those signatures.

---

### Task 1: Sync `doc/design/11_multithreading_design.md` (doc-only, no production code)

**Files:**
- Modify: `doc/design/11_multithreading_design.md:91-124` (slot workers / index workers), `:126-152` (thread-local rules),
  `:244-263` (bootstrap constraints), `:264-274` (invariants)
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md` (Revision 1 items 3/5, Revision 2 item 3)

**Step 1: Fix the stale inline citations.** Every `MultiWorkerServer.java:NNN` reference in the doc is off; the current
anchors are `:1106-1146` (slot-worker binding), `:1110-1121` (reuse path), `:1149-1156` (net ids + publication),
`:1162-1163` (blocking seed), `:1180-1181` (runtime bindings), `:1639-1648` (`RequestHandler[]`), `:1792-1816` (scans),
`:687-697` (net→slot hop), `:751-756` (`isConnectionStateCommand`), `:611-633` (`isReuseNetWorkerEventloop`).

**Step 2: Rewrite the ownership paragraphs** so they describe `ShardOwner` (bound on the worker thread at startup,
`ShardOwner.current()`, explicit `check()`, `OwnershipViolationException`) instead of `threadIdProtectedForSafe`, and
replace the invariant at `:266` ("Do not bypass `OneSlot` owner-thread checks by rewriting
`threadIdProtectedForSafe` in production code") with the `ShardOwner` equivalent. Record that `IndexHandler` keeps its own
guard and is out of Phase 1 scope.

**Step 3: Verify.**

```bash
rg -n 'threadIdProtectedForSafe|MultiWorkerServer\.java:[0-9]+' doc/design/11_multithreading_design.md
```
Expected: no `threadIdProtectedForSafe` mention except the explicit "replaced by `ShardOwner`" sentence, and every
remaining `MultiWorkerServer.java:NNN` anchor resolves to the ranges listed in Step 1.

**Step 4: Commit.**

```bash
git add doc/design/11_multithreading_design.md
git commit -m "docs: sync multithreading design with the shard owner model"
git status --short
```
Expected: only the intended file staged; the pre-existing untracked files in the tree stay untracked.

---

### Task 2: `ShardOwner` + `OwnershipViolationException`

**Files:**
- Create: `src/main/java/io/velo/ShardOwner.java`
- Create: `src/main/java/io/velo/OwnershipViolationException.java`
- Test: `src/test/groovy/io/velo/ShardOwnerTest.groovy`
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:398-414` (Revision 1 item 9 sketch)

**Step 1: Write the failing test** — `ShardOwnerTest.groovy`, one Spock method per behaviour:
`test check passes on the owner thread`, `test check throws on a foreign thread`,
`test check throws when the owner is not bound`, `test current is per thread`,
`test bind for test rebinds to the calling thread`. Sketch:
```groovy
def 'test check throws on a foreign thread'() {
    given:
    def owner = new ShardOwner(1, null)
    def bound = new AtomicBoolean(false)
    def thread = Thread.start { ShardOwner.bindOnWorkerThread(owner); bound.set(true) }
    thread.join()
    when:
    owner.check('ShardOwnerTest')
    then:
    thrown(OwnershipViolationException)
    and: 'the message names the what, the worker and both thread ids'
    def e = thrown(OwnershipViolationException)
    e.what == 'ShardOwnerTest' && e.workerId == 1 && e.currentThreadId == Thread.currentThread().threadId()
}
```

**Step 2: Run test to verify it fails.**

```bash
./gradlew :test --tests "io.velo.ShardOwnerTest"
```
Expected: fail because `io.velo.ShardOwner` and `io.velo.OwnershipViolationException` do not exist (compilation error),
not because of an assertion.

**Step 3: Write minimal implementation.**

```java
package io.velo;

public class OwnershipViolationException extends IllegalStateException {   // OQ1
    private final String what;
    private final int workerId;
    private final long ownerThreadId;
    private final long currentThreadId;
    public OwnershipViolationException(String what, int workerId, long ownerThreadId, long currentThreadId) {
        super("Ownership violation: " + what + ", worker id=" + workerId
                + ", owner thread id=" + ownerThreadId + ", current thread id=" + currentThreadId);
        this.what = what; this.workerId = workerId;
        this.ownerThreadId = ownerThreadId; this.currentThreadId = currentThreadId;
    }
    public String what() { return what; }
    public int workerId() { return workerId; }
    public long ownerThreadId() { return ownerThreadId; }
    public long currentThreadId() { return currentThreadId; }
}
```
```java
package io.velo;

public final class ShardOwner {
    private static final ThreadLocal<ShardOwner> CURRENT = new ThreadLocal<>();
    private final int workerId;
    private final @Nullable Eventloop eventloop;      // null in unit-test mode
    private volatile long ownerThreadId = -1;

    public ShardOwner(int workerId, @Nullable Eventloop eventloop) { ... }
    public int workerId() { return workerId; }
    public @Nullable Eventloop eventloop() { return eventloop; }
    public long ownerThreadId() { return ownerThreadId; }
    public boolean isBound() { return ownerThreadId != -1; }
    public boolean isOwnerThread() { return Thread.currentThread().threadId() == ownerThreadId; }

    public void check(String what) {
        var currentThreadId = Thread.currentThread().threadId();
        if (ownerThreadId == -1 || currentThreadId != ownerThreadId) {
            throw new OwnershipViolationException(what, workerId, ownerThreadId, currentThreadId);
        }
    }

    public static void bindOnWorkerThread(ShardOwner owner) {
        owner.ownerThreadId = Thread.currentThread().threadId();
        CURRENT.set(owner);
    }

    public static @Nullable ShardOwner current() { return CURRENT.get(); }

    @TestOnly public void bindForTest() { bindOnWorkerThread(this); }
    @TestOnly public void bindForTestThreadId(long threadId) { this.ownerThreadId = threadId; }
    @TestOnly public static ShardOwner forTestThreadId(int workerId, long threadId) { ... }
}
```
No `submit` / `submitFuture` in this phase — those belong to `SlotHub` (design Phase 2) and would be a forward reference.

**Step 4: Run test to verify it passes.**

```bash
./gradlew :test --tests "io.velo.ShardOwnerTest"
```
Expected: pass.

**Step 5: Check JaCoCo coverage.**

```bash
python3 scripts/jacoco_cover.py io.velo.ShardOwner 1 80 --src
python3 scripts/jacoco_cover.py io.velo.OwnershipViolationException 1 40 --src
```
Expected: every branch of `check` (bound/unbound, owner/foreign) and both `bindForTest*` helpers covered.

**Step 6: Commit.**

```bash
git add src/main/java/io/velo/ShardOwner.java src/main/java/io/velo/OwnershipViolationException.java src/test/groovy/io/velo/ShardOwnerTest.groovy
git commit -m "feat: add shard owner primitive and ownership violation exception"
git status --short
```

---

### Task 3: Bind `ShardOwner[]` at startup and publish it

**Files:**
- Modify: `src/main/java/io/velo/MultiWorkerServer.java:1106-1146` (create + bind owners), `:1155-1156` (publish), `:1180` (pass owners)
- Modify: `src/main/java/io/velo/MultiWorkerServer.java:1717-1723` (`StaticGlobalV` gains `slotWorkerOwners`)
- Modify: `src/main/java/io/velo/persist/LocalPersist.java:98-104` (new `slotWorkerOwners` field), `:224-236`
  (`bindOneSlotIfInitialized` binds an owner), `:258-267` (new `ShardOwner[]` overload; the `long[]` overload stays as a
  `@TestOnly` bridge)
- Test: `src/test/groovy/io/velo/persist/LocalPersistTest.groovy` (`test slot runtime binding and scheduler registration`
  at `:603`, `test slot runtime bindings published to foreign threads are volatile` at `:43`)
- Test: `src/test/groovy/io/velo/MultiWorkerServerTest.groovy` (new method)

**Step 1: Write the failing test.** In `LocalPersistTest`, extend `test slot runtime binding and scheduler registration`
(`:603`) with a `ShardOwner[]` case: after `initSlots` + `initSlotRuntimeBindings([loop], null, [owner])`, assert
`oneSlot(0).owner() == owner`, `oneSlot(0).isOwnedByCurrentThread()` is `false` on the test thread and `true` inside
`loop.execute { … }`. In `MultiWorkerServerTest` add
`def 'test on start binds one shard owner per slot worker'()`: after `m.onStart()`, assert
`STATIC_GLOBAL_V.slotWorkerOwners.length == slotWorkers`, every owner's `ownerThreadId()` equals
`STATIC_GLOBAL_V.slotWorkerThreadIds[i]`, and `ShardOwner.current()` is that owner inside
`slotWorkerEventloopArray[i].execute { … }`.

**Step 2: Run test to verify it fails.**

```bash
./gradlew :test --tests "io.velo.persist.LocalPersistTest.test slot runtime binding and scheduler registration" --tests "io.velo.MultiWorkerServerTest.test on start binds one shard owner per slot worker"
```
Expected: fail because `LocalPersist.initSlotRuntimeBindings(Eventloop[], RequestHandler[], ShardOwner[])` and
`StaticGlobalV.slotWorkerOwners` do not exist (compilation error).

**Step 3: Write minimal implementation.**
- In `onStart()`, allocate `ShardOwner[] slotWorkerOwners = new ShardOwner[slotWorkers]` alongside the existing arrays.
- Dedicated path: replace the latch body so the **worker thread** binds its own owner before `eventloop.run()`:
```java
new Thread(() -> {
    ShardOwner.bindOnWorkerThread(owner);        // replaces threadIdArray[0] = Thread.currentThread().threadId();
    waitLatch.countDown();
    eventloop.run();
}).start();
waitLatch.await();
slotWorkerThreadIds[i] = owner.ownerThreadId();  // kept: net-worker index + legacy scan
```
- Reuse path (`:1110-1121`): `eventloop.submit(() -> ShardOwner.bindOnWorkerThread(owner)).get();` **before**
  `eventloopAsScheduler(eventloop, 0)` — Revision 2 item 3 requires synchronous binding before the loop accepts work.
- Publish: `STATIC_GLOBAL_V.slotWorkerOwners = slotWorkerOwners;` next to `:1155-1156`; pass owners at `:1180`.
- `LocalPersist`: add the `ShardOwner[]` overload; `bindOneSlotIfInitialized` sets `oneSlot.setOwner(owners[i])` where
  `i = oneSlot.slot() % owners.length`; the existing `long[]` overload delegates by building
  `ShardOwner.forTestThreadId(i, slotWorkerThreadIds[i])` so the 10 existing test call sites keep compiling.

**Step 4: Run test to verify it passes.**

```bash
./gradlew :test --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.MultiWorkerServerTest"
```
Expected: pass (including `test slot runtime bindings published to foreign threads are volatile`, extended to assert the
new `slotWorkerOwners` field is `volatile`).

**Step 5: Check JaCoCo coverage.**

```bash
python3 scripts/jacoco_cover.py io.velo.MultiWorkerServer 1100 1185 --src
python3 scripts/jacoco_cover.py io.velo.persist.LocalPersist 220 270 --src
```
Expected: both binding branches (dedicated thread, reused net loop) and both `initSlotRuntimeBindings` overloads covered.

**Step 6: Commit.**

```bash
git add src/main/java/io/velo/MultiWorkerServer.java src/main/java/io/velo/persist/LocalPersist.java src/test/groovy/io/velo/persist/LocalPersistTest.groovy src/test/groovy/io/velo/MultiWorkerServerTest.groovy
git commit -m "feat: bind one shard owner per slot worker at startup"
git status --short
```

---

### Task 4: `OneSlot` ownership state → `ShardOwner`

**Files:**
- Modify: `src/main/java/io/velo/persist/OneSlot.java:2156` (field), `:1599-1604` (guard), 24 guard call sites,
  `:662-664`, `:672-704`, `:711-723`, `:733-756`, `:1672`, `:2163-2166`
- Modify: `src/main/java/io/velo/persist/LocalPersist.java:229,332,641,651,667,795`
- Test: `src/test/groovy/io/velo/persist/OneSlotTest.groovy:30-35` (volatile reflection test), `:70,266,381,424`
  (direct field writes)
- Test: `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:625,666`
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:161-167` (ownership primitive path)

**Step 1: Write the failing test.** In `OneSlotTest`:
- change `test slot worker bindings published to foreign threads are volatile` (`:30`) to assert
  `Modifier.isVolatile(OneSlot.getDeclaredField('owner').modifiers)`;
- add `def 'test unbound slot throws ownership violation'()` — a `new OneSlot((short) 0)` with no owner must throw
  `OwnershipViolationException` from `put`, preserving today's "unbound throws" behaviour with the new type;
- add `def 'test foreign thread put throws ownership violation'()` — bind an owner on a real loop thread, then call
  `oneSlot.put(...)` from the test thread and expect `OwnershipViolationException` (today: `IllegalStateException`).

**Step 2: Run test to verify it fails.**

```bash
./gradlew :test --tests "io.velo.persist.OneSlotTest.test unbound slot throws ownership violation" --tests "io.velo.persist.OneSlotTest.test foreign thread put throws ownership violation" --tests "io.velo.persist.OneSlotTest.test slot worker bindings published to foreign threads are volatile"
```
Expected: fail because the `owner` field does not exist and the guard still throws `IllegalStateException`
(`OwnershipViolationException` is not an `IllegalStateException` subtype would be a *wrong* reason — OQ1 keeps it a
subtype, so the failure must be "field `owner` not found" / "expected `OwnershipViolationException` but got
`IllegalStateException` with the old message").

**Step 3: Write minimal implementation.**
- Replace `volatile long threadIdProtectedForSafe = -1` with `private volatile ShardOwner owner;`
- `private void checkOwner()` → `var o = owner; if (o == null) { throw new OwnershipViolationException("OneSlot owner not bound", -1, -1, Thread.currentThread().threadId()); } o.check("OneSlot");`
  — per-method `what` labels are deferred to Phase 2 (`ShardStorage` labels every entry point); the exception still carries
  worker id and both thread ids.
- `isOwnedByCurrentThread()` → `var o = owner; return o != null && o.isOwnerThread();` (3 external callers unchanged).
- `asyncRun` / `asyncExecute` / `asyncCall` inline branch and `warmUp()` (`:1672`) → `isOwnedByCurrentThread()`.
- `setSlotWorkerThreadId(long)` **keeps its signature** and becomes `this.owner = ShardOwner.forTestThreadId(0, threadId)`
  (`@TestOnly`), plus a new `@TestOnly setOwner(ShardOwner)` / `public ShardOwner owner()` accessor. This is what keeps
  39 test files / 219 hits compiling.
- `LocalPersist`: `:229` → `oneSlot.setOwner(owners[i])` (Task 3), `:332` / `:641` / `:795` → `setSlotWorkerThreadId(...)`
  (unchanged call shape), `:651` / `:667` → `oneSlot.isOwnedByCurrentThread()`.
- `OneSlotTest` direct field writes (`:70,266,381,424`) → `oneSlot.setSlotWorkerThreadId(...)` or `setOwner(...)`;
  `LocalPersistTest:625,666` → `oneSlot.isOwnedByCurrentThread()` / `owner()`.

**Step 4: Run test to verify it passes.**

```bash
./gradlew :test --tests "io.velo.persist.OneSlotTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.command.WGroupTest" --tests "io.velo.repl.v2.LocalPersistSlotRoleOperationsTest" --tests "io.velo.command.ZGroupTest"
```
Expected: pass. (`WGroup`, `ZGroup`, `LocalPersistSlotRoleOperations` are the three external
`isOwnedByCurrentThread()` callers and must be unaffected.)

**Step 5: Check JaCoCo coverage.**

```bash
python3 scripts/jacoco_cover.py io.velo.persist.OneSlot 1595 1610 --src
python3 scripts/jacoco_cover.py io.velo.persist.OneSlot 2150 2175 --src
```
Expected: both guard branches (bound owner, unbound slot) and the `@TestOnly` bridges covered.

**Step 6: Commit.**

```bash
git add src/main/java/io/velo/persist/OneSlot.java src/main/java/io/velo/persist/LocalPersist.java src/test/groovy/io/velo/persist/OneSlotTest.groovy src/test/groovy/io/velo/persist/LocalPersistTest.groovy
git commit -m "refactor: replace one slot thread id guard with shard owner"
git status --short
```

---

### Task 5: `Dict` / `SocketInspector` slot-worker index from `ShardOwner.current()`

**Files:**
- Modify: `src/main/java/io/velo/Dict.java:238,260,282,301,324`
- Modify: `src/main/java/io/velo/SocketInspector.java:931,963`
- Test: `src/test/groovy/io/velo/DictTest.groovy` (new method), `src/test/groovy/io/velo/SocketInspectorTest.groovy` (new method)
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:377-379` (Revision 1 item 5)

**Step 1: Write the failing test.** `DictTest`: `def 'test compress uses the shard owner index when the legacy scan cannot resolve'()` —
bind a `ShardOwner` on the current thread, set `STATIC_GLOBAL_V.slotWorkerThreadIds = new long[0]`, then call
`dict.compressByteArray(...)` and expect success. `SocketInspectorTest`: `def 'test on write from a slot worker uses the shard owner index'()`
— same shape for `onWrite` with `netWorkerThreadIds` empty.

**Step 2: Run test to verify it fails.**

```bash
./gradlew :test --tests "io.velo.DictTest.test compress uses the shard owner index when the legacy scan cannot resolve" --tests "io.velo.SocketInspectorTest.test on write from a slot worker uses the shard owner index"
```
Expected: fail with `ArrayIndexOutOfBoundsException` — the legacy scan returns `-1` and `Dict.java:239` indexes
`ctxCompressArray[-1]`; `SocketInspector.java:933` indexes `netInBytesLengthArray[ConfForGlobal.netWorkers - 1]`.

**Step 3: Write minimal implementation** (OQ3 — fallback kept):
```java
var owner = ShardOwner.current();
var threadIndex = owner != null
        ? owner.workerId()
        : MultiWorkerServer.STATIC_GLOBAL_V.getSlotThreadLocalIndexByCurrentThread();
```
at the five `Dict` sites and the two `SocketInspector` slot-fallback sites. The net-worker lookups
(`SocketInspector.java:906,926,958,1083`) are **not** touched.

**Step 4: Run test to verify it passes.**

```bash
./gradlew :test --tests "io.velo.DictTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.CompressedValueTest" --tests "io.velo.type.RedisHHTest"
```
Expected: pass — including the specs that overwrite `STATIC_GLOBAL_V.slotWorkerThreadIds` directly
(`DictTest:191`, `CompressedValueTest:477`, `RedisHHTest:262`, `SocketInspectorTest:179-180,273-274,299,363,431,737,818,857`).

**Step 5: Check JaCoCo coverage.**

```bash
python3 scripts/jacoco_cover.py io.velo.Dict 230 330 --src
python3 scripts/jacoco_cover.py io.velo.SocketInspector 920 980 --src
```
Expected: both branches of the new ternary covered at each of the seven sites (owner present / legacy fallback).

**Step 6: Commit.**

```bash
git add src/main/java/io/velo/Dict.java src/main/java/io/velo/SocketInspector.java src/test/groovy/io/velo/DictTest.groovy src/test/groovy/io/velo/SocketInspectorTest.groovy
git commit -m "refactor: resolve slot worker index from the shard owner"
git status --short
```

---

### Task 6: `SnowFlake` owner binding, explicit `check()`, and the instance↔worker mapping fix

**Files:**
- Modify: `src/main/java/io/velo/SnowFlake.java:115-124` (`getLastNextId`), `:144-168` (`nextId`), new `owner` field +
  `bindOwner` + `nextIdUnchecked`
- Modify: `src/main/java/io/velo/persist/OneSlot.java:227` (construction-time id → `nextIdUnchecked()`)
- Modify: `src/main/java/io/velo/persist/LocalPersist.java:93,164-165,405-420` (new 6-arg `initSlots` overload with
  `slotWorkersForSnowFlake`; the 5-arg overload keeps `netWorkers` so 13 test/jmh call sites are untouched)
- Modify: `src/main/java/io/velo/MultiWorkerServer.java:1002-1009` (allocate `slotWorkers` instances), `:1619` (pass the
  real `slotWorkers`), `:1146` area (bind `snowFlakes[i]` to `owners[i]`)
- Test: `src/test/groovy/io/velo/SnowFlakeTest.groovy` (new methods), `src/test/groovy/io/velo/persist/LocalPersistTest.groovy`
  (new method for the modulus)
- Reference: OQ2

**Step 1: Write the failing test.**
- `SnowFlakeTest`: `def 'test next id throws on a foreign thread'()` — bind an owner on a real thread, call `nextId()`
  from the test thread, expect `OwnershipViolationException`; `def 'test get last next id throws on a foreign thread'()`;
  `def 'test unbound snow flake is unchecked'()` — a `new SnowFlake(1,1)` with no owner must keep working (this is what
  `BaseCommand.mockAGroup` and `OneSlot`'s test constructors rely on).
- `LocalPersistTest`: `def 'test one slot uses the snow flake of its slot worker'()` — with
  `initSlots(..., slotWorkers = 2)` and `slotNumber = 4`, assert `oneSlot(0).getSnowFlake() == oneSlot(2).getSnowFlake()`
  and `oneSlot(1).getSnowFlake() != oneSlot(0).getSnowFlake()`; today `oneSlot(0)` and `oneSlot(2)` differ when
  `netWorkers != slotWorkers`, so the assertion fails for the right reason.

**Step 2: Run test to verify it fails.**

```bash
./gradlew :test --tests "io.velo.SnowFlakeTest" --tests "io.velo.persist.LocalPersistTest.test one slot uses the snow flake of its slot worker"
```
Expected: `SnowFlakeTest` fails because `nextId()` has no owner check (no exception thrown) and `LocalPersistTest` fails
because the modulus is `netWorkers` (`LocalPersist.java:164`).

**Step 3: Write minimal implementation.**
```java
// SnowFlake
private volatile ShardOwner owner;
public void bindOwner(ShardOwner owner) { this.owner = owner; }

public long nextId() {
    var o = owner;
    if (o != null) { o.check("SnowFlake.nextId"); }
    return nextIdUnchecked();
}

/** Construction-time only: {@link io.velo.persist.OneSlot}'s constructor runs on a non-owner thread. */
long nextIdUnchecked() { /* today's body */ }

public long getLastNextId() {
    var o = owner;
    if (o != null) { o.check("SnowFlake.getLastNextId"); }
    return lastNextId;
}
```
`asBeginScanSeqEpoch()` (`:134-136`) and both `isExpired` overloads (`:200-206`, `:215-218`) stay static and unchecked.
`OneSlot.java:227` switches to `snowFlake.nextIdUnchecked()`. `MultiWorkerServer.snowFlakes()` allocates
`ConfForGlobal.slotWorkers` instances; `onStart` calls `snowFlakes[i].bindOwner(owners[i])` after the owners are bound;
`LocalPersist` gains `slotWorkersForSnowFlake` (set by the new 6-arg `initSlots`, defaulted to `netWorkers` by the 5-arg
one) and `ensureOneSlotInitialized` uses `slot % slotWorkersForSnowFlake`.

**Step 4: Run test to verify it passes.**

```bash
./gradlew :test --tests "io.velo.SnowFlakeTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.persist.OneSlotTest" --tests "io.velo.persist.KeyBucketTest" --tests "io.velo.persist.WalTest" --tests "io.velo.persist.SegmentBatchTest" --tests "io.velo.persist.SegmentBatch2Test" --tests "io.velo.command.LGroupTest"
```
Expected: pass — `LGroupTest.test load rdb` is the regression that matters here, because it exercises
`OneSlot` construction plus `SnowFlake.nextId()` from a foreign thread.

**Step 5: Check JaCoCo coverage.**

```bash
python3 scripts/jacoco_cover.py io.velo.SnowFlake 110 175 --src
python3 scripts/jacoco_cover.py io.velo.persist.LocalPersist 155 180 --src
```
Expected: bound/unbound branches of `nextId`/`getLastNextId`, and both `initSlots` overloads covered.

**Step 6: Commit.**

```bash
git add src/main/java/io/velo/SnowFlake.java src/main/java/io/velo/persist/OneSlot.java src/main/java/io/velo/persist/LocalPersist.java src/main/java/io/velo/MultiWorkerServer.java src/test/groovy/io/velo/SnowFlakeTest.groovy src/test/groovy/io/velo/persist/LocalPersistTest.groovy
git commit -m "feat: check shard ownership in snow flake and align its instance with the slot worker"
git status --short
```

---

### Task 7: `TrainSampleJob` owner binding and explicit `check()`

**Files:**
- Modify: `src/main/java/io/velo/TrainSampleJob.java:23` (new `owner` field), `:36-38` (ctor unchanged), `:70-73`
  (`resetSampleToTrainList`), `:245-299` (`train`), new `bindOwner`
- Modify: `src/main/java/io/velo/MultiWorkerServer.java` (bind `requestHandlerArray[i].trainSampleJob` to `owners[i]`)
- Test: `src/test/groovy/io/velo/TrainSampleJobTest.groovy` (new methods; `test train` at `:38` and the 2-thread
  static test at `:131` must stay green)
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:366-371` (Revision 1 item 3)

**Step 1: Write the failing test.** `def 'test train throws on a foreign thread'()` — bind an owner on a real thread,
call `train()` from the test thread, expect `OwnershipViolationException`;
`def 'test reset sample to train list throws on a foreign thread'()`;
`def 'test unbound train sample job is unchecked'()` — `new TrainSampleJob((byte) 0)` with no owner must still train
(this is `ManageCommand.groovy:708-711` and every existing fixture);
`def 'test static prefix group methods stay unchecked'()` — the existing 2-thread test at `:131` must keep passing.

**Step 2: Run test to verify it fails.**

```bash
./gradlew :test --tests "io.velo.TrainSampleJobTest"
```
Expected: fail because `train()`/`resetSampleToTrainList` perform no owner check (no exception thrown).

**Step 3: Write minimal implementation.**
```java
private volatile ShardOwner owner;
public void bindOwner(ShardOwner owner) { this.owner = owner; }

public void resetSampleToTrainList(List<TrainSampleKV> list) {
    var o = owner;
    if (o != null) { o.check("TrainSampleJob.resetSampleToTrainList"); }
    sampleToTrainListCopy = new ArrayList<>(list);
    removedSampleKVSeqList.clear();
}

public TrainSampleResult train() {
    var o = owner;
    if (o != null) { o.check("TrainSampleJob.train"); }
    ... // unchanged body
}
```
All statics (`getKeyPrefixOrSuffixGroupList` `:126-128`, `setKeyPrefixOrSuffixGroupList` `:135-139`,
`addKeyPrefixGroupIfNotExist` `:146-161`, `keyPrefixOrSuffixGroup` `:214-238`, `setDictKeyPrefixEndIndex` `:113-115`)
stay unchecked. `RequestHandler.sampleToTrainList` stays a `CopyOnWriteArrayList` and its Prometheus `.size()` read
(`RequestHandler.java:685`) stays unchecked (design Revision 1 item 12).

**Step 4: Run test to verify it passes.**

```bash
./gradlew :test --tests "io.velo.TrainSampleJobTest" --tests "io.velo.DictTest" --tests "io.velo.type.RedisHHTest" --tests "io.velo.CompressedValueTest" --tests "io.velo.BaseCommandTest" --tests "io.velo.command.HGroupTest" --tests "dyn/test/io/velo/command/ManageCommandTest"
```
Expected: pass — `ManageCommandTest` covers the unbound per-request instance path (`ManageCommand.groovy:708-711`).

**Step 5: Check JaCoCo coverage.**

```bash
python3 scripts/jacoco_cover.py io.velo.TrainSampleJob 60 80 --src
python3 scripts/jacoco_cover.py io.velo.TrainSampleJob 240 300 --src
```
Expected: bound/unbound branches of both checked methods covered; statics untouched.

**Step 6: Commit.**

```bash
git add src/main/java/io/velo/TrainSampleJob.java src/main/java/io/velo/MultiWorkerServer.java src/test/groovy/io/velo/TrainSampleJobTest.groovy
git commit -m "feat: check shard ownership in train sample job"
git status --short
```

---

### Task 8: `CompressStats` encapsulation with checked mutators

**Files:**
- Modify: `src/main/java/io/velo/CompressStats.java:26,31,36,41,46,51,56` (fields → private), `:64-94` (raw getter stays
  unchecked), `:97-99` (`cleanUp` stays unchecked), new `bindOwner` + mutators + `@VisibleForTesting` raw getters
- Modify: `src/main/java/io/velo/BaseCommand.java:975,976,1210,1216,1217,1218,1228,1229,1273,1308,1309,1310,1350`
- Modify: `src/main/java/io/velo/command/PGroup.java:397,398,399,400,429,430`
- Modify: `src/main/java/io/velo/MultiWorkerServer.java` (bind `requestHandlerArray[i].compressStats` to `owners[i]`)
- Test: `src/test/groovy/io/velo/CompressStatsTest.groovy` (new methods), update direct field access in
  `src/test/groovy/io/velo/BaseCommandTest.groovy:918-1070,1438-1443,1457` and
  `src/test/groovy/io/velo/command/PGroupTest.groovy:655-658`
- Reference: OQ4, `docs/plans/2026-12-02-thread-ownership-model-design.md:304` (review Blocking 3, `CompressStats` fields)

**Step 1: Write the failing test.** `CompressStatsTest`:
`def 'test mutators throw on a foreign thread'()` — bind an owner on a real thread, call `incRaw()` /
`addTotalInputLength(1)` / `incCompressedCount()` / `addCompressedTotalLength(1)` / `addCompressedCostTimeTotalUs(1)` /
`incDecompressedCount()` / `addDecompressedCostTimeTotalNs(1)` from the test thread, each expecting
`OwnershipViolationException`;
`def 'test raw getters and clean up stay unchecked'()` — the Prometheus raw getter and `cleanUp()` must work from a
foreign thread;
`def 'test unbound compress stats is unchecked'()` — `new CompressStats("t","t_")` with no owner must still mutate
(`BaseCommand.mockAGroup` relies on it).

**Step 2: Run test to verify it fails.**

```bash
./gradlew :test --tests "io.velo.CompressStatsTest"
```
Expected: fail because the mutators do not exist / the fields are still public and unchecked.

**Step 3: Write minimal implementation.** Make the seven fields `private`; add
`incRaw()`, `incCompressedCount()`, `addTotalInputLength(long)`, `addCompressedTotalLength(long)`,
`addCompressedCostTimeTotalUs(long)`, `incDecompressedCount()`, `addDecompressedCostTimeTotalNs(long)` — each
`var o = owner; if (o != null) { o.check("CompressStats.<name>"); }` before mutating; add
`@VisibleForTesting` unchecked getters (`rawCount()`, …) used by the raw getter at `:65-93` and by the tests; keep
`cleanUp()` unchecked. Update the 19 mutation sites to the mutators. The two "which instance" locals
(`BaseCommand.java:974`, `:1192`) are unchanged — routing is untouched.

**Step 4: Run test to verify it passes.**

```bash
./gradlew :test --tests "io.velo.CompressStatsTest" --tests "io.velo.BaseCommandTest" --tests "io.velo.command.PGroupTest" --tests "io.velo.RequestHandlerTest" --tests "io.velo.SimpleGaugeTest"
```
Expected: pass — `BaseCommandTest.test compressStats *` (`:884-1070`) and `test target slot worker services isolation`
(`:1390`) assert the counters through the new getters.

**Step 5: Check JaCoCo coverage.**

```bash
python3 scripts/jacoco_cover.py io.velo.CompressStats 20 111 --src
python3 scripts/jacoco_cover.py io.velo.BaseCommand 965 980 --src
python3 scripts/jacoco_cover.py io.velo.command.PGroup 390 435 --src
```
Expected: every mutator's bound/unbound branch covered; the raw getter path still executed.

**Step 6: Commit.**

```bash
git add src/main/java/io/velo/CompressStats.java src/main/java/io/velo/BaseCommand.java src/main/java/io/velo/command/PGroup.java src/main/java/io/velo/MultiWorkerServer.java src/test/groovy/io/velo/CompressStatsTest.groovy src/test/groovy/io/velo/BaseCommandTest.groovy src/test/groovy/io/velo/command/PGroupTest.groovy
git commit -m "refactor: encapsulate compress stats behind owner checked mutators"
git status --short
```

---

### Task 9: `BlockingList.Inner` / `BlockingZSet.Inner` owner and self-checks

**Files:**
- Modify: `src/main/java/io/velo/command/BlockingList.java:213-214` (`inners`), `:222-226` (static seed), `:233-244`
  (init + new `initBySlotWorkerOwners`), `:253-262`, `:269-278`, `:280-330` (`Inner` + checks), `:339,349,396,584,595`
  (throwing call sites), `:366-372`, `:625-660`, `:662-669` (stay unchecked)
- Modify: `src/main/java/io/velo/command/BlockingZSet.java:174-175,183-187,194-205,212-221,230-239,241-281,289-301,317-323,341,396,416,446-453`
- Modify: `src/main/java/io/velo/MultiWorkerServer.java:1162-1163` (pass owners)
- Test: `src/test/groovy/io/velo/command/BlockingListTest.groovy`, `src/test/groovy/io/velo/command/BlockingZSetTest.groovy`
- Reference: OQ5

**Step 1: Write the failing test.**
- `BlockingListTest`: `def 'test inner add one throws on a foreign thread'()` — obtain an `Inner` through the public static
  entry point on the owner loop, then invoke the same static entry point from the test thread and expect
  `OwnershipViolationException` (today: `IllegalStateException("No inner instance found for thread ID: …")` from
  `getInner()` at `:277` — a *different* failure, which is exactly the point: the check must move into `Inner`);
  `def 'test remove by socket from a net worker stays null tolerant'()` — a foreign thread calling
  `BlockingList.removeBySocket(socket)` must not throw (today it dispatches to each slot-worker loop and
  `getInnerOrNull()` returns `null`).
- `BlockingZSetTest`: the same two methods.

**Step 2: Run test to verify it fails.**

```bash
./gradlew :test --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest"
```
Expected: fail because the thrown type is `IllegalStateException` from the lookup, not `OwnershipViolationException` from
`Inner`, and because `initBySlotWorkerOwners` does not exist.

**Step 3: Write minimal implementation.**
- `Inner` holds `final ShardOwner owner` instead of `final long expectThreadId`; `addOne`, `releaseRegistration`,
  `removeOne` (and `BlockingZSet.Inner.addOne`/`removeOne`) start with `owner.check("BlockingList.Inner.addOne")` etc.
- `getInner()` / `getInnerOrNull()` scan with `inner.owner.isOwnerThread()`; `getInner()` still throws when no inner
  matches, now as `OwnershipViolationException("BlockingList inner not found for thread", …)`.
- New `public static void initBySlotWorkerOwners(ShardOwner[] owners)` used by `MultiWorkerServer.java:1162-1163`;
  `initBySlotWorkerEventloopArray(Eventloop[])` stays as a bridge that builds test owners from
  `eventloop.getEventloopThread()` so `BlockingListTest`/`BlockingZSetTest`/`BGroupTest:1728`/`RGroupTest`/`CGroupTest`/
  `SocketInspectorTest` keep compiling.
- `blockingKeyCount()` (`:366-372`), `removeBySocket` (`:625-660`), `clearBlockingListPromisesForAllKeys`
  (`:662-669`) keep touching `Inner` fields directly and stay unchecked (OQ5); `BlockingZSet.onZSetSaved` (`:338-345`)
  stays null-tolerant while `BlockingList.setReplyIfBlockingListExist` (`:396`) keeps throwing — the asymmetry is
  preserved deliberately.

**Step 4: Run test to verify it passes.**

```bash
./gradlew :test --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.ZGroupTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.command.CGroupTest"
```
Expected: pass — `BGroupTest.test blpop` (`:1291`), `test blmpop` (`:1843`), `test bzmpop` (`:2724`) and
`RGroupTest.test rpoplpush` (`:986`) exercise the multi-worker register/wake-up paths.

**Step 5: Check JaCoCo coverage.**

```bash
python3 scripts/jacoco_cover.py io.velo.command.BlockingList 205 340 --src
python3 scripts/jacoco_cover.py io.velo.command.BlockingZSet 165 285 --src
```
Expected: `Inner` check branches (owner / foreign), both lookups, and both init entry points covered.

**Step 6: Commit.**

```bash
git add src/main/java/io/velo/command/BlockingList.java src/main/java/io/velo/command/BlockingZSet.java src/main/java/io/velo/MultiWorkerServer.java src/test/groovy/io/velo/command/BlockingListTest.groovy src/test/groovy/io/velo/command/BlockingZSetTest.groovy
git commit -m "feat: check shard ownership inside blocking list and zset inners"
git status --short
```

---

### Task 10: `MultiWorkerTestHarness` and the ownership-violation spec (Phase 1 exit criterion)

**Files:**
- Create: `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy`
- Create: `src/test/groovy/io/velo/OwnershipViolationTest.groovy`
- Reference: `src/test/groovy/io/velo/command/RGroupTest.groovy:103-116` and
  `src/test/groovy/io/velo/command/BGroupTest.groovy:1784-1797` (the two duplicated `startWorkerThread` helpers),
  `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:25-38` (`prepareLocalPersist`),
  `src/main/java/io/velo/persist/LocalPersist.java:807-814` (`resetForTest`)

**Step 1: Write the failing test** — `OwnershipViolationTest.groovy`, one method per historical bug class, all driven
through the harness:
`test foreign thread snow flake next id throws`, `test foreign thread train sample job train throws`,
`test foreign thread compress stats mutation throws`, `test foreign thread one slot put throws`,
`test foreign thread blocking list inner access throws`, `test owner thread calls do not throw`,
`test every worker owned service is bound after startup`, `test cross slot commands run on four workers`.

**Step 2: Run test to verify it fails.**

```bash
./gradlew :test --tests "io.velo.OwnershipViolationTest"
```
Expected: fail because `io.velo.MultiWorkerTestHarness` does not exist (compilation error).

**Step 3: Write minimal implementation.** `MultiWorkerTestHarness` is a plain Groovy helper class (not a
`Specification`) that:
- starts `slotWorkers` (2–4) real `Eventloop`s on named threads and waits for each loop's thread;
- builds `SnowFlake[slotWorkers]` and `RequestHandler[slotWorkers]`, calls
  `LocalPersist.instance.initSlots(...)` with `slotNumber` ≥ `slotWorkers`, then
  `initSlotRuntimeBindings(loops, handlers, owners)` and `BlockingList/BlockingZSet.initBySlotWorkerOwners(owners)`;
- binds `STATIC_GLOBAL_V.slotWorkerOwners` / `slotWorkerThreadIds`;
- exposes `runOnWorker(int i, Closure c)` (submit + await), `runOnForeignThread(Closure c)` and `stop()`
  (`handler.stop()` for each handler, break the loops, `LocalPersist.instance.resetForTest()`).
It must not bypass Java visibility: only public / `@TestOnly` APIs, no `obj.@field`
(`scripts/test_field_access_check.sh --include-methods` must report 0 issues).
The spec asserts the harness really has distinct threads (`owners[i].ownerThreadId()` pairwise different) and that
`every worker owned service is bound after startup` (`requestHandlerArray[i].snowFlake/trainSampleJob/compressStats`
all return a bound owner — a service that silently lost its owner is the failure mode this invariant exists to catch).
`test cross slot commands run on four workers` drives `SET`/`GET`/`MSET`/`MGET`/`DBSIZE` across two slots on four
workers through `RequestHandler.handle` and asserts both slots' values — this is the "cross-slot suites on 2–4 workers"
half of the exit criterion. Re-running the existing 16 single-threaded suites *under* the harness is explicitly out of
scope (they are single-threaded by construction); the harness spec is the Phase 1 evidence.

**Step 4: Run test to verify it passes.**

```bash
./gradlew :test --tests "io.velo.OwnershipViolationTest"
```
Expected: pass — every historical bug class throws `OwnershipViolationException`, owner-thread calls do not, and the
cross-slot run on four workers returns the expected values.

**Step 5: Check JaCoCo coverage.**

```bash
python3 scripts/jacoco_cover.py io.velo.ShardOwner 1 80 --src
python3 scripts/jacoco_cover.py io.velo.persist.OneSlot 1595 1610 --src
```
Expected: the harness exercises both the throwing and the passing branch of every guard added in Tasks 4–9.

**Step 6: Commit.**

```bash
git add src/test/groovy/io/velo/MultiWorkerTestHarness.groovy src/test/groovy/io/velo/OwnershipViolationTest.groovy
git commit -m "test: add multi worker harness and ownership violation spec"
git status --short
```

---

### Task 11 (final): Regression, static checks, and plan commit

**Files:**
- Modify: `docs/plans/2026-12-03-thread-ownership-phase1-plan.md` (append `## Validation status (2026-12-03)`)
- Reference: `doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md:469-471` (the 16-suite enumeration)

**Step 1: Run the enumerated regression set.**

```bash
./gradlew :test --tests "io.velo.BaseCommandTest" --tests "io.velo.RequestHandlerTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.persist.OneSlotTest" --tests "io.velo.command.PGroupTest" --tests "io.velo.command.EGroupTest" --tests "io.velo.command.GGroupTest" --tests "io.velo.command.HGroupTest" --tests "io.velo.command.MGroupTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.ZGroupPart2Test" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.CommandCommandTest" --tests "io.velo.command.WGroupTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.OwnershipViolationTest" --tests "io.velo.ShardOwnerTest" --tests "io.velo.CompressStatsTest" --tests "io.velo.TrainSampleJobTest" --tests "io.velo.SnowFlakeTest" --tests "io.velo.DictTest"
```
Expected: pass (0 failures, 0 errors). Any failure is a Phase 1 regression and must be fixed in the task that caused it,
not batched here.

**Step 2: Run the Groovy visibility check.**

```bash
scripts/test_field_access_check.sh --include-methods
```
Expected: `0 field issues, 0 method issues` (exit 0).

**Step 3: Append the validation status** to this plan: per-task commit hashes, the suite result, the static-check result,
and every deviation from the plan (Stage 3 requires deviations to be written back before committing).

**Step 4: Commit.**

```bash
git add docs/plans/2026-12-03-thread-ownership-phase1-plan.md
git commit -m "docs: add thread ownership phase 1 plan with validation status"
git status --short
```
Expected: only the intended files; the pre-existing untracked tree entries stay untracked.

---

## Review Checklist

Invariants the reviewer checks the implementation wording against:

1. `ShardOwner` is bound **on the worker thread**, never from a constructor or from `Thread.currentThread()` on the
   launcher thread; binding happens before the loop accepts work (Revision 2 item 3).
2. No lock, `synchronized`, `volatile`-field or allocation is added to `SnowFlake`, `TrainSampleJob`, `CompressStats` or
   any `OneSlot` hot path; the check is one `long` compare.
3. An unbound **service** is unchecked; an unbound **`OneSlot`** throws. Both are asserted by a test, not assumed.
4. No production path silently swallows `OwnershipViolationException`; the `catch (RuntimeException|Throwable)` sites
   listed in OQ1 either log it or convert it to an error reply.
5. `OwnershipViolationException` is never used as a control-flow signal for an expected condition.
6. Every unchecked reader is justified in the plan: Prometheus raw getters, `RequestHandler.stop()`,
   `BlockingList`/`BlockingZSet` diagnostics and socket-close cleanup, `SnowFlake` statics, `TrainSampleJob` statics,
   `nextIdUnchecked()` in the `OneSlot` constructor.
7. `getNetThreadLocalIndexByCurrentThread()` and `IndexHandler` are untouched.
8. `fixSlotThreadId` / `setSlotWorkerThreadId` keep their signatures, so no test file churn is hidden in a production
   commit.
9. Every task compiles and goes green on its own; no task references a symbol introduced by a later task.
10. The harness uses only public / `@TestOnly` APIs and reports 0 issues from `scripts/test_field_access_check.sh
    --include-methods`.
11. Bug 97.1/97.4/97.5/97.6/97.7 stay green; 97.2/97.3 are not touched.
12. `doc/design/11_multithreading_design.md` no longer documents `threadIdProtectedForSafe` as the ownership mechanism. **[Rev 4]** 13. Before any code task runs, `docs/plans/2026-12-02-thread-ownership-model-design.md` carries the D1 amendment on `:239`, `:370`, `:455` and `:456` (Task 1A is committed first), and no existing spec is converted to the harness in this plan. **[Rev 5 — R4-N9: file named]**

## Review Feedback (appended per consensus round)

# Plan Review — Round 1

Date: 2026-12-03
Reviewer: AI agent 2
Plan under review: `docs/plans/2026-12-03-thread-ownership-phase1-plan.md` (revision 0, Status: Draft for review)
Method: independently read, at `72c16ab0` (verified `git rev-parse --short HEAD` = `72c16ab0`, `git status --short` clean for tracked files):
`src/main/java/io/velo/persist/OneSlot.java`, `src/main/java/io/velo/persist/LocalPersist.java`,
`src/main/java/io/velo/MultiWorkerServer.java`, `src/main/java/io/velo/SnowFlake.java`,
`src/main/java/io/velo/TrainSampleJob.java`, `src/main/java/io/velo/CompressStats.java`,
`src/main/java/io/velo/RequestHandler.java`, `src/main/java/io/velo/BaseCommand.java`,
`src/main/java/io/velo/Dict.java`, `src/main/java/io/velo/SocketInspector.java`,
`src/main/java/io/velo/command/BlockingList.java`, `src/main/java/io/velo/command/BlockingZSet.java`,
`src/main/java/io/velo/command/PGroup.java`, `src/main/java/io/velo/command/BGroup.java`,
`src/main/java/io/velo/command/LGroup.java`, `src/main/java/io/velo/command/RGroup.java`,
`src/main/java/io/velo/command/ZGroup.java`, `src/main/java/io/velo/command/MyRDBVisitorEventListener.java`,
`src/main/java/io/velo/persist/KeyBucket.java`, `src/main/java/io/velo/persist/Wal.java`,
`src/main/java/io/velo/persist/SegmentBatch.java`, `src/main/java/io/velo/persist/SegmentBatch2.java`,
`src/main/java/io/velo/persist/index/IndexHandler.java`, `src/main/java/io/velo/persist/index/IndexHandlerPool.java`,
`src/main/java/io/velo/task/TaskRunnable.java`, `src/main/java/io/velo/task/PrimaryTaskRunnable.java`,
`src/main/java/io/velo/metric/SimpleGauge.java`, `src/main/java/io/velo/metric/InSlotMetricCollector.java`,
`src/main/java/io/velo/repl/v2/DownstreamRegistry.java`, `src/main/java/io/velo/persist/Chunk.java`,
`src/main/java/io/velo/repl/TcpClient.java`, `src/main/java/io/velo/ConfForGlobal.java`,
`src/main/java/io/velo/tools/TestFieldAccessCheck.java`, `build.gradle`, `config.groovy`,
`src/main/resources/velo.properties`, `dyn/src/io/velo/command/ManageCommand.groovy`,
`dyn/src/io/velo/command/ClusterxCommand.groovy`, `dyn/src/io/velo/command/InfoCommand.groovy`,
`src/jmh/java/io/velo/jmh/{BenchmarkSnowFlake,BenchmarkLocalPersistPut,BenchmarkLocalPersistGet,OneSlotRead}.java`,
the 30 test specs named in the plan's `--tests` strings, `docs/plans/2026-12-02-thread-ownership-model-design.md`,
`doc/design/11_multithreading_design.md`,
`doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md`,
`doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md`, `AGENTS.md`,
`doc/skills/velo-design-plan/SKILL.md`, `doc/skills/velo-design-plan/templates/review-round.md`,
and the extracted `redis-replicator-3.10.0-sources.jar`
(`ValueIterableEventListener.java`, `AbstractReplicator.java`) from the Gradle cache.
Own greps for every `threadIdProtectedForSafe` / `expectThreadId` / `getSlotThreadLocalIndexByCurrentThread` /
`nextId()` / `getLastNextId()` / `train()` / `resetSampleToTrainList` / `CompressStats` field /
`Inner` field / `initSlots` / `initSlotRuntimeBindings` / `fixSlotThreadId` / `setSlotWorkerThreadId` site across
`src`, `dyn`, `segment_common`, `segmentweb`, `src/jmh`. **Static review only — no `./gradlew` run, no test
executed, no production code, test or doc other than this plan was modified.**

## Resolved verification (round 0 findings)

n/a — first round.

## New findings

### R1-N1: Task 6's `SnowFlake.nextIdUnchecked()` is package-private in `io.velo` but called from `io.velo.persist.OneSlot` — the task does not compile
**Severity:** Blocking
**Evidence:** plan Task 6 Step 3 (`:758-759`) declares
```java
/** Construction-time only: {@link io.velo.persist.OneSlot}'s constructor runs on a non-owner thread. */
long nextIdUnchecked() { /* today's body */ }
```
— no modifier, i.e. package-private. `src/main/java/io/velo/SnowFlake.java:1` is `package io.velo;`.
`src/main/java/io/velo/persist/OneSlot.java:1` is `package io.velo.persist;`. Plan Task 6 Step 3 then says
"`OneSlot.java:227` switches to `snowFlake.nextIdUnchecked()`". `OneSlot.java:227` is
`this.masterUuid = snowFlake.nextId();` (verified). Java package-private members are invisible across packages, so
Task 6 as written fails `compileJava`. This is the only escape hatch the plan gives for the lazy-slot-construction
path (Command Path Audit row at plan `:111` correctly identifies `ensureOneSlotInitialized` running on a *foreign*
slot worker at runtime), so it cannot simply be dropped.
**Required:** declare `public long nextIdUnchecked()`. Do **not** annotate it `@TestOnly` / `@VisibleForTesting` — it
is a production path (lazy `ensureOneSlotInitialized` from `ManageCommand` / `ClusterxCommand`), and a `@TestOnly`
annotation there would be a lie that later reviewers will trip over. State the invariant explicitly: every
`nextId()` call site other than `OneSlot.java:227` must be owner-thread.

### R1-N2: Task 6 reads `ConfForGlobal.slotWorkers` in `MultiWorkerServer.snowFlakes()`, which is still the default `1` at that point — every multi-worker boot breaks
**Severity:** Blocking
**Evidence:** plan Task 6 Step 3: "`MultiWorkerServer.snowFlakes()` allocates `ConfForGlobal.slotWorkers`
instances". `src/main/java/io/velo/MultiWorkerServer.java:1001-1010`:
```java
1001:    @Provides
1002:    SnowFlake[] snowFlakes(ConfForSlot confForSlot, Config config) {
1003:        int slotNumber = config.get(ofInteger(), "slotNumber", (int) LocalPersist.DEFAULT_SLOT_NUMBER);
1004:        var snowFlakes = new SnowFlake[slotNumber];
```
`ConfForGlobal.slotWorkers` is assigned at `MultiWorkerServer.java:1591`
(`ConfForGlobal.slotWorkers = (byte) slotWorkers;`) — inside `beforeCreateHandler`, whose signature is
`Integer beforeCreateHandler(ConfForSlot confForSlot, SnowFlake[] snowFlakes, Config config)` (`:1541`). ActiveJ
resolves the `SnowFlake[]` dependency *before* `beforeCreateHandler` runs, so `snowFlakes()` executes while
`ConfForGlobal.slotWorkers` is still the field initialiser `1`
(`src/main/java/io/velo/ConfForGlobal.java:110 public static byte slotWorkers = 1;`). One instance is allocated;
`requestHandlerArray` then does `snowFlakes[i]` for `i < slotWorkers` (`MultiWorkerServer.java:1645`) →
`ArrayIndexOutOfBoundsException` on every `slotWorkers > 1` start.
**Required:** read `config.get(ofInteger(), "slotWorkers", 1)` in `snowFlakes()` exactly as
`requestHandlerArray` does at `MultiWorkerServer.java:1641` and `beforeCreateHandler` at `:1575`. Say so in Task 6
Step 3, and add the ordering fact (`snowFlakes()` runs before `ConfForGlobal.slotWorkers` is published) to
`## Current Code Findings` so the next reviewer does not have to rediscover it.

### R1-N3: Task 6's `snowFlakes[i].bindOwner(owners[i])` is not in scope in `onStart()` — `snowFlakes` is a `@Provides` method parameter, not an injected field
**Severity:** Blocking
**Evidence:** plan Task 6 Step 3: "`onStart` calls `snowFlakes[i].bindOwner(owners[i])` after the owners are bound".
The `@Inject` fields of `MultiWorkerServer` are `primaryServer` (`:140-141`), `requestHandlerArray` (`:146-148`),
`socketInspector` (`:165-166`), `refreshLoader` (`:171-172`), `configInject` (`:1054-1055`),
`scheduleRunnableArray` (`:1057-1058`). `SnowFlake[]` is **not** among them — it reaches the class only as a
parameter of `beforeCreateHandler` (`:1541`) and `requestHandlerArray` (`:1639`), both of which run *before*
`onStart()` (`:1101`). `onStart()` therefore cannot name `snowFlakes`. `LocalPersist`'s copy is private with no
accessor (`LocalPersist.java:95 private SnowFlake[] snowFlakes;`).
**Required:** bind through `requestHandlerArray[i].snowFlake` — `RequestHandler.java:88-89` is
`@VisibleForTesting final SnowFlake snowFlake;`, package-private, and `MultiWorkerServer` is in `io.velo`, so it is
reachable. State the invariant that makes this equivalent: after the modulus fix,
`oneSlot(s).getSnowFlake() == snowFlakes[s % slotWorkers] == requestHandlerArray[s % slotWorkers].snowFlake`
(`LocalPersist.java:164-165`, `MultiWorkerServer.java:1645`), so binding one instance per `RequestHandler` covers
every slot of that worker. Task 7 (`:804`) and Task 8 (`:878`) already use the
`requestHandlerArray[i].trainSampleJob` / `.compressStats` shape — `RequestHandler.java:107` and `:93` — so only
Task 6 is inconsistent.

### R1-N4: Task 8 Step 4 runs `--tests "io.velo.SimpleGaugeTest"`, which does not exist (the class is `io.velo.metric.SimpleGaugeTest`)
**Severity:** Blocking
**Evidence:** plan Task 8 Step 4 (`:912`):
`./gradlew :test --tests "io.velo.CompressStatsTest" --tests "io.velo.BaseCommandTest" --tests "io.velo.command.PGroupTest" --tests "io.velo.RequestHandlerTest" --tests "io.velo.SimpleGaugeTest"`.
`src/test/groovy/io/velo/metric/SimpleGaugeTest.groovy:1` is `package io.velo.metric`; there is no
`src/test/groovy/io/velo/SimpleGaugeTest.groovy` (`ls src/test/groovy/io/velo/*.groovy` confirms). A `--tests`
filter that matches no class makes Gradle fail the `test` task with *"No tests found for given includes"*, so
Task 8 Step 4 can never reach its stated `Expected: pass`.
**Required:** `--tests "io.velo.metric.SimpleGaugeTest"`. (This is the only wrong FQN in the plan — I checked all 33
distinct class names in every `--tests` string; the other 30 resolve, and the 3 that do not
(`ShardOwnerTest`, `OwnershipViolationTest`, `MultiWorkerTestHarness`) are created by Tasks 2 and 10.)

### R1-N5: Task 7 Step 4 uses a file path as a `--tests` filter
**Severity:** Blocking
**Evidence:** plan Task 7 Step 4 (`:849`): `--tests "dyn/test/io/velo/command/ManageCommandTest"`.
`dyn/test/io/velo/command/ManageCommandTest.groovy:1` is `package io.velo.command`, class `ManageCommandTest`.
`build.gradle:40-50` puts `dyn/test` on the root `test` sourceSet (`groovy { srcDirs = ['src/test/groovy', 'dyn/test'] }`),
so the class runs under `:test` as `io.velo.command.ManageCommandTest`. Gradle's `--tests` takes class-name
patterns, not paths; the given string matches nothing → same "No tests found" failure as R1-N4.
**Required:** `--tests "io.velo.command.ManageCommandTest"`.

### R1-N6: OQ1's evidence is wrong on both halves — production has two `catch (IllegalStateException)` sites (one on the persistence read hot path), and the redis-replicator `ignore` wraps `listener.onEvent` only for *non-last* list batches
**Severity:** Blocking
**Evidence:**
(a) Plan OQ1 (`:121-122`): "production has **one** `catch (IllegalStateException)`
(`src/main/java/io/velo/tools/TestFieldAccessCheck.java:337`)". My grep
`rg -n 'catch \(IllegalStateException' src/main dyn/src` returns **two**:
`src/main/java/io/velo/tools/TestFieldAccessCheck.java:337` *and*
`src/main/java/io/velo/persist/KeyBucket.java:241`, inside `readWithFallback` (`:235-248`):
```java
238:        try {
239:            var bucket = new KeyBucket(slot, bucketIndex, splitIndex, metadataSplitNumber, sharedBytes, position, snowFlake);
240:            return new ReadResult(bucket, metadataSplitNumber, false);
241:        } catch (IllegalStateException e) {
242:            // Crash-window mismatch: decode with the embedded split number from lastUpdateSeq.
243:            var bucket = new KeyBucket(slot, bucketIndex, splitIndex, (byte) -1, sharedBytes, position, snowFlake);
```
This is the key-bucket read path, not a tools class. An `OwnershipViolationException extends IllegalStateException`
raised anywhere inside `:239` is reinterpreted as a crash-window split-number mismatch and *retried with
`(byte) -1` metadata*, i.e. a data-shape-changing recovery. Today `new KeyBucket(...)` does not reach
`SnowFlake.nextId()` (`updateSeq()` is only called at `KeyBucket.java:347, 357, 547, 838`, never from the
constructor), so it is latent — but it is exactly the "no production path silently swallows
`OwnershipViolationException`" property the plan's own Review Checklist item 4 (`:1118-1119`) claims.
(b) Plan OQ1 (`:120-121`) says redis-replicator 3.10.0 `ValueIterableEventListener` "contains
`catch (IllegalStateException ignore)`". From the extracted 3.10.0 sources, the catch is:
```java
while (it.hasNext()) {
    try {
        next.add(it.next());
        if (next.size() == batchSize) {
            if (prev != null)
                listener.onEvent(replicator, list(lkv, prev, batch++, false));   // <-- inside the try
            prev = next;
            next = new ByteArrayList(batchSize);
        }
    } catch (IllegalStateException ignore) {
        // see ValueIterableRdbVisitor.QuickListIter.next().
    }
}
final boolean last = next.isEmpty();
if (prev != null) listener.onEvent(replicator, list(lkv, prev, batch++, last));   // <-- outside
if (!last) listener.onEvent(replicator, list(lkv, next, batch++, true));          // <-- outside
```
So `listener.onEvent` — i.e. `MyRDBVisitorEventListener.onEvent`
(`src/main/java/io/velo/command/MyRDBVisitorEventListener.java:66`) — is inside the `ignore` for **non-last** list
batches and outside it for the **last** batch. `extends IllegalStateException` therefore gives a *batch-dependent,
partial* silent swallow in precisely the `load-rdb` list path that Bug 97.1 (`c5b741f0`) was fixed to make
observable. `AbstractReplicator.java:195` `catch (Throwable e) { doExceptionListener(this, e, event); }` (verified
in the 3.10.0 sources) is *not* silent — it routes to the exception listener — so the plan's framing of that half is
correct.
**Required:** correct both halves of OQ1's evidence and re-rule (see Rulings). The plan's conclusion
("keeps every existing catch site behaving exactly as today") is only true for the two sites it did not look at.

### R1-N7: Task 5 Step 2's expected red failure is wrong for the `SocketInspector` half — assertions are enabled in the test JVM, so `AssertionError` fires before `ArrayIndexOutOfBoundsException`
**Severity:** Medium
**Evidence:** plan Task 5 Step 2 (`:675-676`): "Expected: fail with `ArrayIndexOutOfBoundsException` — the legacy
scan returns `-1` and `Dict.java:239` indexes `ctxCompressArray[-1]`; `SocketInspector.java:933` indexes
`netInBytesLengthArray[ConfForGlobal.netWorkers - 1]`."
The `Dict` half is correct — `src/main/java/io/velo/Dict.java:238-239` has no assert:
```java
238:        var threadIndex = MultiWorkerServer.STATIC_GLOBAL_V.getSlotThreadLocalIndexByCurrentThread();
239:        var r = ctxCompressArray[threadIndex].compress(src);
```
The `SocketInspector` half is not: `src/main/java/io/velo/SocketInspector.java:931-933` and `:963-965` are
```java
931:            threadIndex = MultiWorkerServer.STATIC_GLOBAL_V.getSlotThreadLocalIndexByCurrentThread();
932:            assert threadIndex != -1;
933:            netInBytesLengthArray[ConfForGlobal.netWorkers + threadIndex] += bytes;
```
`build.gradle:163-173` is
```groovy
test {
    useJUnitPlatform()
    maxHeapSize = '8G'
    forkEvery = 1
    testLogging { showStandardStreams = true }
}
```
— no `enableAssertions = false`, and Gradle's `Test` task defaults `enableAssertions = true`. So the red test throws
`java.lang.AssertionError` from `SocketInspector.java:932` / `:964`, never reaching `:933` / `:965`. The plan's own
`## Current Code Findings` (`:333-334`) acknowledges the assert ("guarded only by a disabled-in-production `assert`")
but does not connect it to the red-test expectation. The skill bans a bare or wrong `Expected: fail because <reason>`.
**Required:** state `AssertionError` from `SocketInspector.java:932` (and `:964` for `onWrite`) as the expected red
failure for the `SocketInspectorTest` half, and keep `ArrayIndexOutOfBoundsException` from `Dict.java:239` for the
`DictTest` half.

### R1-N8: Task 5 Step 4's `SocketInspectorTest` citation list names the wrong field on 8 of 9 lines and omits the one line that matters (`slotWorkerThreadIds = null`)
**Severity:** Medium
**Evidence:** plan Task 5 Step 4 (`:693-694`): "including the specs that overwrite
`STATIC_GLOBAL_V.slotWorkerThreadIds` directly (`DictTest:191`, `CompressedValueTest:477`, `RedisHHTest:262`,
`SocketInspectorTest:179-180,273-274,299,363,431,737,818,857`)."
`DictTest:191` ✓, `CompressedValueTest:477` ✓, `RedisHHTest:262` ✓. In `SocketInspectorTest`:
```
179: MultiWorkerServer.STATIC_GLOBAL_V.slotWorkerThreadIds = [Thread.currentThread().threadId()]   <- slotWorkerThreadIds
180: MultiWorkerServer.STATIC_GLOBAL_V.netWorkerThreadIds  = [Thread.currentThread().threadId()]   <- netWorkerThreadIds
273: def savedNetWorkerThreadIds = MultiWorkerServer.STATIC_GLOBAL_V.netWorkerThreadIds            <- net
274: MultiWorkerServer.STATIC_GLOBAL_V.netWorkerThreadIds = [Long.MAX_VALUE] as long[]             <- net
299: MultiWorkerServer.STATIC_GLOBAL_V.netWorkerThreadIds = [Thread.currentThread().threadId()] as long[]  <- net
335: MultiWorkerServer.STATIC_GLOBAL_V.slotWorkerThreadIds = null                                  <- slot, OMITTED BY THE PLAN
363/431/737/818/857: ...netWorkerThreadIds...                                                      <- net
```
Only `:179` writes `slotWorkerThreadIds`; `:180, 273-274, 299, 363, 431, 737, 818, 857` all write
`netWorkerThreadIds`. And `:335` — `slotWorkerThreadIds = null` — is the case that makes the legacy fallback throw
`NullPointerException` at `MultiWorkerServer.java:1794` (`slotWorkerThreadIds.length`) when
`ShardOwner.current() == null`. That is exactly the branch Task 5 introduces.
**Required:** correct the citation to `SocketInspectorTest:179` (slot) and `:335` (slot, null), drop the eight
`netWorkerThreadIds` lines (or relabel them as "net-worker lookups, untouched by this plan"), and add
`SocketInspectorTest:295` (`test freshly constructed inspector counts without init (bug 66 regression)`, which
contains `:335`) to Task 5's regression run.

### R1-N9: Task 6's Files omit `LocalPersist.resetForTest()`, so the new `slotWorkersForSnowFlake` field leaks across test sessions
**Severity:** Medium
**Evidence:** `src/main/java/io/velo/persist/LocalPersist.java:807-827`:
```java
807:    @TestOnly
808:    public void resetForTest() {
809:        oneSlots = new OneSlot[0];
...
819:        netWorkers = 0;
820:        slotNumber = 0;
821:        snowFlakes = null;
822:        binlogOn = false;
823:        slotWorkerEventloopArray = null;
824:        requestHandlerArray = null;
825:        slotWorkerThreadIds = null;
826:        slotTaskRunnables = null;
827:    }
```
Every field `initSlots`/`initSlotRuntimeBindings` writes is explicitly cleared. Plan Task 6 Files (`:720-721`) lists
only `LocalPersist.java:93,164-165,405-420`. A new `slotWorkersForSnowFlake` set by the 6-arg `initSlots` would
survive `resetForTest()`, and a later session using the 5-arg overload would inherit it — the precise failure mode
`LocalPersistTest.groovy:649` `test resetForTest clears lazy init cached state` exists to catch (it asserts
`slot0.threadIdProtectedForSafe != staleTid` at `:666`).
**Required:** add `LocalPersist.java:807-827` to Task 6 Files, clear `slotWorkersForSnowFlake` there, and extend
`LocalPersistTest:649` with an assertion on it.

### R1-N10: Task 2 leaves `ShardOwner.forTestThreadId(int, long)` as `{ ... }`, and Task 3's `long[]` bridge plus Task 5's entire fallback rationale depend on it *not* touching the `CURRENT` ThreadLocal
**Severity:** Medium
**Evidence:** plan Task 2 Step 3 (`:483`):
`@TestOnly public static ShardOwner forTestThreadId(int workerId, long threadId) { ... }` — body unspecified.
Task 3 Step 3 (`:559`): "the existing `long[]` overload delegates by building
`ShardOwner.forTestThreadId(i, slotWorkerThreadIds[i])` so the 10 existing test call sites keep compiling."
Task 5 Step 3 (`:680-684`) is
```java
var owner = ShardOwner.current();
var threadIndex = owner != null
        ? owner.workerId()
        : MultiWorkerServer.STATIC_GLOBAL_V.getSlotThreadLocalIndexByCurrentThread();
```
and OQ3 (`:147-152`) justifies keeping the fallback *because* ten test files overwrite
`STATIC_GLOBAL_V.slotWorkerThreadIds`. If `forTestThreadId` also does `CURRENT.set(this)` (the natural reading of
`bindForTest`/`bindOnWorkerThread` sitting next to it), every one of those specs silently takes the `owner` branch
with a `workerId` unrelated to the array they just overwrote — the fallback becomes dead code in exactly the tests
that are supposed to exercise it, and `DictTest:189 test init ctx` / `TrainSampleJobTest:38 test train` /
`CompressedValueTest:477` / `RedisHHTest:262` change behaviour without failing.
**Required:** specify the two factories precisely — `forTestThreadId(workerId, threadId)` sets **only**
`ownerThreadId` and never `CURRENT`; `bindForTest()` / `bindOnWorkerThread(owner)` set both — and add a
`ShardOwnerTest` method `test for test thread id does not bind current` asserting
`ShardOwner.current() == null` afterwards. Also add a `ShardOwner.unbindForTest()` (or document that
`forkEvery = 1` in `build.gradle:168` is the only thing bounding the ThreadLocal's lifetime within a spec class).

### R1-N11: OQ2 understates the defect — `slot % netWorkers` is an *active* correctness bug (cross-instance seq ordering), not merely a blocker for a sound `check()`
**Severity:** Medium
**Evidence:** OQ2 (`:131-145`) frames the mapping purely as "A per-instance `check()` cannot be sound until the
modulus is `slotWorkers`" and calls the ID-space consequence "safe". The real consequence is that two different
`SnowFlake` instances feed one ordering comparison today:
- `BaseCommand.java:1190` `var activeSnowFlake = workerHandler != null && workerHandler.snowFlake != null ? workerHandler.snowFlake : snowFlake;`
  → `RequestHandler.snowFlake` = `snowFlakes[i]` with `i = slot % slotWorkers` (`MultiWorkerServer.java:1645`,
  `LocalPersist.java:228-234`).
- `OneSlot`'s persistence seqs come from `snowFlakes[slot % netWorkers]` (`LocalPersist.java:164-165`), threaded into
  `Wal` (`OneSlot.java:260`) and `KeyLoader` (`OneSlot.java:271`).
- `OneSlot.putIfSeqBigger` compares them: `OneSlot.java:2244` `if (walV.seq() >= cv.getSeq())` and `:2249`
  `if (expireAtAndSeq.seq() >= cv.getSeq())`.
`SnowFlake.java:126-133` states the invariant those comparisons violate: "the sequence bits are private per instance
and therefore not ordered across instances". `netWorkers != slotWorkers` is legal
(`MultiWorkerServer.java:1566-1590`; `doc/design/11_multithreading_design.md:252-253`), and the shipped default
`netWorkers = 1` with `slotWorkers > 1` (`src/main/resources/velo.properties:10-11` defaults both to 1) already
triggers it.
**Required:** state in OQ2 and Task 6 that the modulus fix *removes a live cross-instance ordering comparison*, and
add a red test that `putIfSeqBigger` orders correctly when `netWorkers != slotWorkers` (today: assert the observed
wrong accept/reject). Note also for the record that `KeyBucket.java:458-460`'s "can not compare bigger or smaller,
just compare equal or not" is a *different* comparison site that is already equality-only — the plan cites it as if
it covered the whole risk, which it does not.

### R1-N12: Task 6 makes `SnowFlake.getLastNextId()` owner-checked, contradicting the plan's own "metrics readers stay unchecked" rule, and `OneSlot.collect()` / `OneSlot.doTask` are not in Task 6's Files
**Severity:** Medium
**Evidence:** plan `## Command Path Audit` (`:112`): "Metrics scrape | `?metrics` → `SimpleGauge` raw getters
(`CompressStats.java:65-93`, `RequestHandler.java:681-688`) | any worker thread | must stay **unchecked**".
Plan Task 6 Step 3 (`:761-765`) makes `getLastNextId()` checked. Its readers:
- `src/main/java/io/velo/persist/OneSlot.java:3199-3205` —
  ```java
  3199:    @Override
  3200:    public Map<String, Double> collect() {
  ...
  3203:        if (snowFlake != null) {
  3204:            map.put("slot_last_seq", (double) snowFlake.getLastNextId());
  ```
  `OneSlot implements ... InSlotMetricCollector` (`OneSlot.java:79`); the only caller is
  `dyn/src/io/velo/command/ManageCommand.groovy:223` (`def all = oneSlot.collect()`, the
  `manage slot <n> view-metrics` sub-command). It also runs from
  `src/test/groovy/io/velo/persist/OneSlotTest.groovy:96, 292, 306, 607` and
  `src/jmh/java/io/velo/jmh/{OneSlotRead:107, BenchmarkLocalPersistPut:134, BenchmarkLocalPersistGet:152}.java`.
- `src/main/java/io/velo/persist/OneSlot.java:1492-1494` inside `doTask`'s `handleReplSubTasks`, driven by
  `src/main/java/io/velo/task/TaskRunnable.java:122` `oneSlot.doTask(loopCount)`.
Neither `OneSlot.java:3204` nor `:1494` appears in Task 6's Files (`:717-723`).
**Required:** pick one and say it. Either (a) keep `getLastNextId()` **unchecked** — it is a diagnostic read of one
`long`, and `CompressStats`' Prometheus getters are unchecked for the same reason, so checking it is inconsistent —
or (b) keep it checked and add `OneSlot.java:1494` and `:3204` to Task 6 Files plus two Command Path Audit rows
naming the thread each runs on (`TaskRunnable.run` on the owning slot worker's eventloop;
`ManageCommand.groovy:223` on the slot's owner because `ManageCommand.parseSlots` returns
`new SlotWithKeyHash(slot, 0, 0L)` at `ManageCommand.groovy:115`).

### R1-N13: Task 10 quietly weakens the design's Phase 1 exit criterion, and the design's Testing section requires the opposite of what Task 10 scopes out
**Severity:** Medium
**Evidence:** design `docs/plans/2026-12-02-thread-ownership-model-design.md:455` (Revision 1 item 11, the row the
plan's `Source:` header cites) — Phase 1 exit criterion: "**Harness runs the cross-slot suites on 2–4 workers**;
each historical bug class throws `OwnershipViolationException` in a harness test". Design `:239` (Testing) is
stricter still: "**Regression:** the 16-suite enumerated set used by Bug 96 plus `ClusterxCommandTest`,
`ManageCommandTest`, `WGroupTest`, `SocketInspectorTest`, `LocalPersistTest`, **run under the multi-worker
harness**". Plan Task 10 Step 3 (`:1043-1046`) substitutes a single hand-written method —
"`test cross slot commands run on four workers` drives `SET`/`GET`/`MSET`/`MGET`/`DBSIZE` across two slots on four
workers through `RequestHandler.handle`" — and then declares "Re-running the existing 16 single-threaded suites
*under* the harness is explicitly out of scope (they are single-threaded by construction); the harness spec is the
Phase 1 evidence."
Five commands in one method is not "the cross-slot suites", and "they are single-threaded by construction" is not
true of the suites that matter: `BGroupTest` (`test blpop` `:1291`, `test blmpop` `:1843`, `test bzmpop` `:2724`),
`RGroupTest` (`test rpoplpush` `:986`, `test move block` `:1464`), `LGroupTest.test load rdb` and
`MGroupTest`/`ZGroupPart2Test` all spin real worker threads via `startWorkerThread`
(`RGroupTest.groovy:103`, `BGroupTest.groovy:1784`) and call `initSlotRuntimeBindings` with two loops
(`BGroupTest.groovy:1724, 2170, 3010`; `RGroupTest.groovy:317, 439, 1142`). Those *are* the cross-slot suites the
criterion names.
**Required:** see Rulings — this needs an explicit human ruling, not a plan-internal scoping decision, because it
changes the approved design's exit criterion.

### R1-N14: Task 10's harness omits most of the `MultiWorkerServer` bootstrap the cross-slot suites depend on
**Severity:** Medium
**Evidence:** plan Task 10 Step 3 (`:1031-1037`) lists: start loops, build `SnowFlake[]`/`RequestHandler[]`,
`initSlots`, `initSlotRuntimeBindings(loops, handlers, owners)`,
`BlockingList/BlockingZSet.initBySlotWorkerOwners(owners)`, bind `STATIC_GLOBAL_V.slotWorkerOwners` /
`slotWorkerThreadIds`, expose `runOnWorker`/`runOnForeignThread`/`stop`. The production sequence it must reproduce
is `src/main/java/io/velo/MultiWorkerServer.java:1158-1186`:
```java
1159:        aclUsers.initBySlotWorkerEventloopArray(slotWorkerEventloopArray);
1162:        BlockingList.initBySlotWorkerEventloopArray(slotWorkerEventloopArray);
1163:        BlockingZSet.initBySlotWorkerEventloopArray(slotWorkerEventloopArray);
1180:        localPersist.initSlotRuntimeBindings(slotWorkerEventloopArray, requestHandlerArray, slotWorkerThreadIds);
1181:        localPersist.initSlotTaskRunnables(scheduleRunnableArray);
1183:        localPersist.startIndexHandlerPool();
1185:        socketInspector.initByNetWorkerEventloopArray(slotWorkerEventloopArray, netWorkerEventloopArray);
1186:        localPersist.setSocketInspector(socketInspector);
```
Missing from the plan: `AclUsers` (`:1159`), `initSlotTaskRunnables` (`:1181`), `startIndexHandlerPool` (`:1183`),
`SocketInspector.initByNetWorkerEventloopArray` + `setSocketInspector` (`:1185-1186`). Consequences that are not
hypothetical: `BaseCommand.java:1392-1397` `updateLastSetLsnIfPresent` calls the static
`SocketInspector.updateLastSetLsn(socket, seqBinlog.headLsn(), slot)` on every write; `OneSlot.java:3157` reads
`MultiWorkerServer.STATIC_GLOBAL_V.socketInspector.connectedClientCount()` with no null guard inside a raw getter;
`BaseCommand.java:1353-1358` and `:1127-1132` branch on `localPersist.getIndexHandlerPool() != null`.
**Required:** enumerate the full bootstrap the harness reproduces (or explicitly lists as deliberately absent, with
the suites that consequently cannot run under it). Without this, "the harness spec is the Phase 1 evidence" is
unfalsifiable.

### R1-N15: the `initSlots` test/jmh call-site count is 16, not 13
**Severity:** Low
**Evidence:** plan OQ2 (`:140-141`): "the 5-arg one keeps `netWorkers` so the 13 existing test/jmh call sites are
untouched". `rg -n 'initSlots\(' src/test dyn/test src/jmh` → **16**:
`dyn/test/io/velo/command/ClusterxCommandTest.groovy:2070`, `dyn/test/io/velo/command/ManageCommandTest.groovy:1195`,
`src/jmh/java/io/velo/jmh/BenchmarkLocalPersistGet.java:83`, `src/jmh/java/io/velo/jmh/BenchmarkLocalPersistPut.java:82`,
`src/jmh/java/io/velo/jmh/OneSlotRead.java:56`,
`src/test/groovy/io/velo/persist/LocalPersistTest.groovy:36, 237, 304, 392, 433, 470, 531, 585, 609, 655, 662`.
Worth recording while correcting it: the three jmh sites already pass `slotWorkers` in the `netWorkers` position
(`BenchmarkLocalPersistPut.java:82` `localPersist.initSlots(slotWorkers, slotNumber, snowFlakes, persistDir, Config.create())`),
so the benchmarks are *already* on the corrected modulus and are the cheapest existing evidence for OQ2.
**Suggested:** correct to 16 and note the jmh fact.

### R1-N16: Task 6's new `LocalPersistTest` method cannot be written on top of `prepareLocalPersist`
**Severity:** Low
**Evidence:** `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:25-38`:
```groovy
25:    static void prepareLocalPersist(byte netWorkers = 1, short slotNumber = 1) {
...
31:        def snowFlakes = new SnowFlake[netWorkers]
32:        for (int i = 0; i < netWorkers; i++) {
33:            snowFlakes[i] = new SnowFlake(i + 1, 1)
34:        }
...
36:        localPersist.initSlots(netWorkers, slotNumber, snowFlakes, Consts.persistDir, Config.create())
```
The array length is `netWorkers`. Task 6 Step 1 asks for "`initSlots(..., slotWorkers = 2)` and `slotNumber = 4`,
assert `oneSlot(0).getSnowFlake() == oneSlot(2).getSnowFlake()`". With the helper's `netWorkers = 1` default the
array has one element, so `snowFlakes[slot % 2]` at `LocalPersist.java:164` throws
`ArrayIndexOutOfBoundsException` for slots 1 and 3 — the test would go red for the wrong reason.
**Suggested:** state that the new test builds its own `SnowFlake[2]` and calls the 6-arg `initSlots` directly
(the pattern `LocalPersistTest:606` and `:652` already use).

### R1-N17: Task 7's Files omit `TrainSampleJob`'s two other instance mutators
**Severity:** Low
**Evidence:** `src/main/java/io/velo/TrainSampleJob.java:85-87` `public void setDictSize(int dictSize)` and
`:99-101` `public void setTrainSampleMinBodyLength(int trainSampleMinBodyLength)`, both instance mutators, both
called from `src/main/java/io/velo/RequestHandler.java:162-163` on the DI thread. Plan Task 7 Files (`:802-803`)
lists only `:23`, `:36-38`, `:70-73`, `:245-299`. Review Checklist item 6 (`:1121-1123`) requires every unchecked
reader to be justified in the plan.
**Suggested:** add `:85-87` and `:99-101` to Task 7 Files and to the unchecked list with the reason ("called from
the `RequestHandler` constructor on the DI thread, before any owner exists — same reason `nextIdUnchecked()` exists").

### R1-N18: OQ5's enumeration of `Inner` field accesses is incomplete
**Severity:** Low
**Evidence:** OQ5 (`:166-169`) lists `blockingKeyCount()` (`BlockingList.java:366-372`), `removeBySocket`
(`:625-660`) and `clearBlockingListPromisesForAllKeys()` (`:662-669`) as "the" direct-`Inner`-field touchers.
Also unlisted:
- `src/main/java/io/velo/command/BlockingList.java:540` `inner.keyCount--;` and `:542`
  `inner.blockingListPromisesByKey.remove(key);` inside `setReplyIfBlockingListExist` (`:395-564`);
- `src/main/java/io/velo/command/BlockingList.java:656` `inner.keyCount = inner.blockingListPromisesByKey.size();`
  and `BlockingZSet.java:440` `inner.keyCount = inner.blockingZSetPromisesByKey.size();` inside `removeBySocket`;
- `BlockingList.java:612` / `BlockingZSet.java:396` `getInnerOrNull()` inside `removeEverywhere`
  (`BlockingList.java:605-618`, `BlockingZSet.java:389-402`).
All are owner-thread by construction (`getInner()` throws at `BlockingList.java:277` / `BlockingZSet.java:220`;
`getInnerOrNull()` matches by owner), so this is a completeness gap in the audit, not a defect.
**Suggested:** add the three sites to OQ5 with the one-line reason, so the next reviewer does not have to re-derive
them.

### R1-N19: OQ6's "~180 test/jmh call sites" for `fixSlotThreadId` is 205 in 34 files
**Severity:** Low
**Evidence:** `rg -n 'fixSlotThreadId' src/test dyn/test src/jmh` → 205 hits / 34 files (plan OQ6 `:171-174` says
"~180"). The union count in the same paragraph — "39 test files / 219 hits of
`fixSlotThreadId|setSlotWorkerThreadId|threadIdProtectedForSafe`" (also `## Current Code Findings` `:349-351`) — is
**exact** and verified: `rg -n 'fixSlotThreadId|setSlotWorkerThreadId|threadIdProtectedForSafe' src/test dyn/test src/jmh`
→ 219 hits / 39 files.
**Suggested:** correct 180 → 205.

### R1-N20: Task 1's stale-citation list is incomplete (two of six doc refs have no replacement anchor) and one range is wrong
**Severity:** Low
**Evidence:** `doc/design/11_multithreading_design.md` contains exactly six `MultiWorkerServer.java:NNN`
references (`rg -n 'MultiWorkerServer\.java:[0-9]+'`):
| doc line | stale anchor | real location | in plan Task 1 Step 1? |
|---|---|---|---|
| `:73` | `703-706` | `MultiWorkerServer.java:703-706` is the `CLIENT REPLY OFF/SKIP` branch of `getByteBufPromiseByOtherEventloop`'s `.map()`, **not** slot parsing | no anchor given |
| `:94` | `1711-1713` | `RequestHandler[]` provider `MultiWorkerServer.java:1638-1648` | ✓ (`:1639-1648`) |
| `:111` | `1041-1052` | `isReuseNetWorkerEventloop` `MultiWorkerServer.java:611-633`; reuse-path binding `:1110-1121` | ✓ |
| `:170` | `666-676` (code fence) | `MultiWorkerServer.java:687-697` | ✓ |
| `:214` | `731` | `handlePipelineSegmented` `MultiWorkerServer.java:800-848`, called from `handlePipeline` `:797` | **no anchor given** |
| `:215` | `685` | `isConnectionStateCommand` `MultiWorkerServer.java:751-759` | range wrong: plan says `:751-756`, but the `"wait"` barrier added by `144d240b` is at `:756-758` and the method closes at `:759` |
Task 1 Step 1 (`:362-365`) asserts "**Every** `MultiWorkerServer.java:NNN` reference in the doc is off" and then
lists ten anchors, two of which (`handlePipelineSegmented`, the `parseSlots` claim at doc `:73`) have no
corresponding doc reference at all. The `threadIdProtectedForSafe` half of Task 1 is correct and complete:
`doc/design/11_multithreading_design.md:114` and `:266` are the only two mentions, and Step 2 addresses both; the
section boundaries in Task 1 Files (`:91-124`, `:126-152`, `:244-263`, `:264-274`) all resolve.
**Suggested:** replace the prose list in Step 1 with the six-row mapping table above, and fix `:751-756` → `:751-759`.

### R1-N21: the plan's "closes Gap 6 only … plus the structural half of Gap 1" is the plan's own framing, not the design's
**Severity:** Info
**Evidence:** plan `:68`. Design `:455` Phase 1 "Closes" = "Bug 97.1, 97.5, 97.6, 97.7; Gap 6"; Gap 1 is Phase 2's
(`:456`). The plan's Scope is nonetheless consistent with design Revision 1 item 3 (`:366-371`), which is the
authoritative Phase 1 scope, so this is wording only.
**Suggested:** align the sentence with `:455`.

### R1-N22: Task 3 annotates the `long[]` `initSlotRuntimeBindings` overload `@TestOnly` in the same task that moves the production call site off it
**Severity:** Info
**Evidence:** plan Task 3 Files (`:519-520`): "the `long[]` overload stays as a `@TestOnly` bridge";
`src/main/java/io/velo/persist/LocalPersist.java:258-267` is the overload; `MultiWorkerServer.java:1180` is its only
production caller and Task 3 Step 3 (`:556`) moves it to the `ShardOwner[]` overload in the same task. The ten test
call sites (`MultiWorkerServerTest.groovy:726`, `RGroupTest.groovy:317, 439, 1142`,
`BGroupTest.groovy:1724, 2170, 3010`, `LGroupTest.groovy:1297`, `LocalPersistTest.groovy:621, 657`) are all verified
and all keep compiling.
**Suggested:** state that the `@TestOnly` annotation is added *after* `:1180` is switched, so no intermediate state
has production calling a `@TestOnly` method.

## Blind-spot sweep

Swept, all with my own greps against `src`, `dyn`, `segment_common`, `segmentweb`, `src/jmh`:

- `threadIdProtectedForSafe` — 21 hits in `src`+`dyn` (10 `OneSlot`, 8 `LocalPersist`, 3 `IndexHandler`/`Pool`).
  Plan covers `OneSlot.java:2156, 663, 674, 713, 735, 1601-1602, 1672, 2165` and `LocalPersist.java:229, 332, 641,
  651, 667, 795, 840` and `IndexHandler.java:28, 39, 53` / `IndexHandlerPool.java:119`. **Nothing missed**; the
  24-`checkCurrentThreadId()`-call-site list in `## Current Code Findings` (`:197`) is **exact** (verified
  line-for-line). `LocalPersist.java:840` (the `cleanUpAsync()` javadoc) is cited at plan `:239` as `:838-844` —
  off by one at the start, harmless.
- `expectThreadId` — `BlockingList.java:256, 272, 286, 283` and `BlockingZSet.java:215, 233, 247, 244`. Plan covers
  `:286` / `:247` and the lookups; **nothing missed**.
- `getSlotThreadLocalIndexByCurrentThread` — 7 production readers: `Dict.java:238, 260, 282, 301, 324` and
  `SocketInspector.java:931, 963`. Plan covers all 7. `getNetThreadLocalIndexByCurrentThread` — 5 readers
  (`SocketInspector.java:906, 926, 958, 1083` + `MultiWorkerServer.java:1808`), all correctly out of scope. Test
  writers of `STATIC_GLOBAL_V.slotWorkerThreadIds`: 10 files / 12 sites — plan OQ3's file list is **complete**, but
  Task 5 Step 4's per-line list is wrong (R1-N8).
- `nextId()` — 21 production/dyn/jmh call sites. Plan's `## Current Code Findings` names 7 (`KeyBucket.java:457`,
  `Wal.java:756`, `SegmentBatch.java:208, 358`, `SegmentBatch2.java:149`, `OneSlot.java:227, 2323`) and
  `BaseCommand.java:1115, 1199-1200, 1291` appear only inside OQ2/Task 6 prose. **Not covered anywhere in the plan:**
  `dyn/src/io/velo/command/ManageCommand.groovy:527` (`def seq = oneSlot.snowFlake.nextId()` in
  `setBigBatchKeyValues`), `src/main/java/io/velo/command/EGroup.java:327`, `GGroup.java:396`,
  `HGroup.java:869, 1080, 1504`, `PGroup.java:366, 388` (all `snowFlakeForSlot(...).nextId()`),
  `src/jmh/java/io/velo/jmh/BenchmarkSnowFlake.java:27`, `src/jmh/java/io/velo/jmh/OneSlotRead.java:69`,
  `src/test/java/io/velo/tools/KeyBucketTestDataGenerator.java:99`. All of the `dyn`/command-group sites are
  owner-thread (`BaseCommand.snowFlakeForSlot` at `:440-443` routes to `oneSlot.getRequestHandler()`, and
  `ManageCommand.parseSlots` at `:115` returns the slot so `manage slot <n> mock-data` lands on the owner), so
  Task 6 will not break them — but the plan must list them, because a single mis-routed `snowFlakeForSlot` becomes a
  production `OwnershipViolationException` the moment the check lands.
- `getLastNextId()` — 3 production readers: `OneSlot.java:1494`, `OneSlot.java:3204`, `RequestHandler` none.
  **Not covered** (R1-N12). Test property reads (`BaseCommandTest.groovy:1436, 1437, 1446, 1449, 1450, 1456`,
  `PGroupTest.groovy:653, 654`, `LocalPersistSlotRoleOperationsTest.groovy:54, 61`, `SnowFlakeTest.groovy:22`)
  resolve to the **getter**, not the private field at `SnowFlake.java:115` (`config.groovy` applies
  `CompileStatic` only to `compileGroovy`, not `compileTestGroovy`), so making `getLastNextId()` checked does change
  their behaviour if a bound `SnowFlake` is ever used — worth stating.
- `train()` / `resetSampleToTrainList()` — 4 production/dyn sites: `BaseCommand.java:1320, 1321, 1344, 1345` and
  `ManageCommand.groovy:710, 711`. Plan covers both. **Not covered:** `TrainSampleJob.java:85-87, 99-101`
  (R1-N17).
- `CompressStats` field mutation — 19 sites, all covered by OQ4's list and **exact** (`BaseCommand.java:975, 976,
  1210, 1216, 1217, 1218, 1228, 1229, 1273, 1308, 1309, 1310, 1350`; `PGroup.java:397, 398, 399, 400, 429, 430`).
  Raw-getter reads at `CompressStats.java:71-88` and test direct writes at `CompressStatsTest.groovy:12-13, 19-22,
  28-30`, `BaseCommandTest.groovy:918-1070, 1438-1443, 1457`, `PGroupTest.groovy:655-658` all covered. No
  `CompressStats` mutation exists in `dyn/`, `src/jmh`, `segment_common` or `segmentweb`.
- `Inner` field access — see R1-N18.
- `initSlots` — 16 test/jmh sites (R1-N15); `initSlotRuntimeBindings` — 10 test sites, plan's list **exact**.
- `fixSlotThreadId` / `setSlotWorkerThreadId` — 205 / 4 hits (R1-N19); union 219 hits / 39 files, plan **exact**.
- Bug 97 status: `git log --oneline` at `72c16ab0` contains `81cc42b9`, `7ec164fc`, `3a00b5f7`, `c5b741f0` (97.1),
  `c57ea3b1`, `144d240b` (97.4), `3880e331` (97.5), `578e3908` (97.6), `788224f7` (97.7). The plan's table
  (`:59-66`) matches both `git log` and `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:1112-1127`
  (Fix Log heading at `:1112`, last row + live-differential note ending at `:1127` — **citation exact**).
  The 97.2/97.3 deferral is at `:1065-1074` ("### Decision 4 — 97.2 and 97.3: deferred, not fixed in this round",
  heading at `:1065`) — plan cites `:1065-1072`, close enough; the fix-stage change notice heading is at `:1007`
  (plan cites `:1007-1072`, actual section `:1007-1074`).
- Stale-citation audit of `## Current Code Findings`: I verified **every** `file:line` in that section by reading
  the file. Result: **no stale or fabricated citation.** All of `OneSlot.java:2156, 1599-1604, 662-664, 672-704,
  711-723, 733-756, 1672, 2163-2166, 227, 808, 816, 1492-1494, 2323, 3203-3204`;
  `LocalPersist.java:93, 164-165, 224-236, 228-229, 258-267, 332, 405-420, 640-643, 649-655, 663-671, 790-802,
  795, 838-844`; `MultiWorkerServer.java:1002-1009, 1106-1146, 1110-1121, 1130-1138, 1149-1156, 1162-1163,
  1180-1181, 1619, 1639-1648, 1645, 1717, 1723, 1792-1800, 1808-1816`; `SnowFlake.java:89, 95, 115, 122-124,
  126-133, 134-136, 144-168, 200-206, 215-218`; `TrainSampleJob.java:23, 36-38, 53, 58, 63, 70-73, 113-115,
  126-161, 214-238, 245-299`; `CompressStats.java:26, 31, 36, 41, 46, 51, 56, 64-94, 97-99`;
  `RequestHandler.java:88-108, 100-103, 121-128, 127, 157, 161-163, 680-689, 685`; `BaseCommand.java:426-454,
  974-976, 1187-1195, 1199-1200, 1210, 1216-1218, 1228-1229, 1273, 1291, 1308-1310, 1315-1345, 1350,
  1461-1463`; `BlockingList.java:207-214, 222-226, 233-244, 238, 253-262, 269-278, 277, 280-330, 286, 292-300,
  308-312, 314-329, 339, 349, 366-372, 396, 584, 595, 612, 625-660, 632, 662-669`; `BlockingZSet.java:168-175,
  183-187, 194-205, 198-199, 212-221, 220, 230-239, 241-281, 247, 253-261, 263-280, 317-323, 338-345, 341, 396,
  416, 446-453`; `Dict.java:238, 260, 282, 301, 324`; `SocketInspector.java:906, 926, 931, 958, 963, 1072, 1075,
  1083`; `IndexHandler.java:28, 39, 53`; `IndexHandlerPool.java:119`; `build.gradle:148-149, 163-173`;
  `LocalPersistTest.groovy:25-38, 43, 603, 621, 625, 657, 666`; `OneSlotTest.groovy:30-35, 34, 70, 266, 381, 424`;
  `MultiWorkerServerTest.groovy:726`; `RGroupTest.groovy:103, 317, 439, 1142`; `BGroupTest.groovy:1724, 1784,
  2170, 3010`; `LGroupTest.groovy:1297`; `BaseCommandTest.groovy:1390, 1120`; `PGroupTest.groovy:623` resolve to
  the claimed code. `BaseCommand.java:426-454` over-runs `workerHandlerForSlot` (`426-432`) into
  `compressStatsForSlot` (`451-454`) and `BaseCommand.java:1187-1195` should be `1186-1194` — range slack, not
  staleness. **The stale citations in this plan are all outside `## Current Code Findings`: R1-N4, R1-N5, R1-N6,
  R1-N8, R1-N20.**

## Rulings on OQ1–OQ6

**OQ1 — `OwnershipViolationException` hierarchy: REJECT the plan's recommendation. Require
`OwnershipViolationException extends RuntimeException` (not `IllegalStateException`).**
`AGENTS.md` ("Use custom exceptions that extend `RuntimeException`") is satisfied by both, so it does not decide
this. What decides it is R1-N6: with `extends IllegalStateException`, two production catch sites swallow an
ownership violation —
`src/main/java/io/velo/persist/KeyBucket.java:241` (`catch (IllegalStateException e)` → retried with `(byte) -1`
metadata split number, a data-shape-changing recovery) and redis-replicator 3.10.0
`ValueIterableEventListener`'s `catch (IllegalStateException ignore)`, which wraps
`listener.onEvent(replicator, list(lkv, prev, batch++, false))` for **non-last** list batches — i.e. the exact
`load-rdb` list path Bug 97.1 (`c5b741f0`) was fixed to make observable, with a *batch-dependent* partial swallow
(the last batch escapes to `AbstractReplicator.java:195` `catch (Throwable)` → `doExceptionListener`, which is not
silent). The plan's own Review Checklist item 4 (`:1118-1119`) requires "No production path silently swallows
`OwnershipViolationException`"; `extends IllegalStateException` makes that checklist item unsatisfiable, and the
plan cannot patch a third-party library. The plan's counter-argument — "a behaviour change inside Phase 1" — is
not a regression risk: the changed behaviour is only reachable when an ownership violation actually fires, i.e.
when there is a bug, and reaching `doExceptionListener` / the exception listener is the *desired* outcome. Cost of
the alternative: `OwnershipViolationException` is no longer caught by any existing `catch (IllegalStateException)`,
which is the point.

**OQ2 — `SnowFlake` instance↔worker mapping: ACCEPT the plan's fix (new 6-arg `initSlots` overload with
`slotWorkersForSnowFlake`, 5-arg overload untouched, `MultiWorkerServer.java:1619` passing the real `slotWorkers`).
Do NOT require a per-worker `machineId`.**
Evidence for accepting: `LocalPersist.java:164-165` (`slot % netWorkers`) vs `LocalPersist.java:228`
(`slot % slotWorkerThreadIds.length`, and `slotWorkerThreadIds` has length `slotWorkers` —
`MultiWorkerServer.java:1107`) vs `MultiWorkerServer.java:1645` (`snowFlakes[i]`, `i < slotWorkers`) — all three
verified, so with `netWorkers != slotWorkers` one instance is mutated from two owner threads exactly as claimed. And
the fix is not merely a prerequisite for a sound `check()`; it removes a live cross-instance ordering comparison
(R1-N11: `OneSlot.java:2244, 2249` compare seqs from `snowFlakes[slot % netWorkers]` against
`snowFlakes[slot % slotWorkers]`, which `SnowFlake.java:126-133` declares unordered). Evidence for *not* requiring
a per-worker `machineId`: `MultiWorkerServer.java:1007` constructs every instance with the same
`(ConfForGlobal.datacenterId, ConfForGlobal.machineId)`, so today two instances can emit the *same* id in the same
millisecond; collapsing to one instance per worker strictly reduces the collision surface and adds no new
cross-instance ordering. Per-worker `machineId` would change the ID space of `masterUuid`
(`OneSlot.java:227`, persisted via `DynConfig.setMasterUuid` at `:228`), `bigStringUuid` (`OneSlot.java:2323`) and
`segmentSeq` (`SegmentBatch.java:208, 358`, `SegmentBatch2.java:149`) for no correctness gain, and would break
`OneSlot.java:97` `new SnowFlake(1, 1)` and every jmh fixture. Also confirmed: per-worker sequence capacity is
**unchanged** by the fix — with `netWorkers = 1` every slot already shares `snowFlakes[0]`, and with
`netWorkers == slotWorkers` each worker already has exactly one instance; only the mismatched case changes, and it
changes from "one instance shared by two workers" to "one instance per worker", i.e. capacity goes up.
**Conditions attached to the accept:** R1-N1 (make `nextIdUnchecked()` public), R1-N2 (read `slotWorkers` from
`config`, not `ConfForGlobal`), R1-N3 (bind via `requestHandlerArray[i].snowFlake`), R1-N9 (`resetForTest`),
R1-N11 (add the `putIfSeqBigger` regression test), R1-N15 (16 call sites).

**OQ3 — `Dict` / `SocketInspector` legacy-scan fallback: ACCEPT the plan's recommendation
(`ShardOwner.current() != null ? current().workerId() : STATIC_GLOBAL_V.getSlotThreadLocalIndexByCurrentThread()`).**
Evidence: my grep found exactly 10 test files / 12 sites writing `STATIC_GLOBAL_V.slotWorkerThreadIds`
(`SocketInspectorTest.groovy:179, 335`; `MultiWorkerServerTest.groovy:1263, 1629, 1636, 1671, 1676, 1772, 1777`;
`CGroupTest.groovy:75, 449, 695, 756`; `BaseCommandTest.groovy:1120`; `DictTest.groovy:191`;
`CompressedValueTest.groovy:477`; `TrainSampleJobTest.groovy:78`; `RedisHHTest.groovy:262`; `IGroupTest.groovy:687`;
`ManageCommandTest.groovy:380`) — the plan's file list is complete, and migrating all of them would put ~40
test-file edits into a production refactor commit, which Review Checklist item 8 explicitly forbids. The fallback
is also the only thing that keeps `MultiWorkerServerTest.groovy:1629`
(`staticGlobalV.slotWorkerThreadIds = [-1L]`, a deliberate scan-miss test) and `SocketInspectorTest.groovy:335`
(`= null`) meaningful. **Conditions:** R1-N7 (fix the red-test expectation to `AssertionError` for
`SocketInspector.java:932`/`:964`), R1-N8 (fix the citation list), R1-N10 (`forTestThreadId` must not set
`CURRENT`, or the fallback is untested).

**OQ4 — `CompressStats` encapsulation: ACCEPT the plan's recommendation — update the tests, do NOT add a
package-private unchecked setter.**
Evidence: the 19 mutation sites are exact and complete (verified above); `CompressStats.java:26-56` are the seven
`public long` fields; `CompressStats.java:64-94` is the constructor + Prometheus raw getter and `:97-99` is
`cleanUp()`, so the plan's "raw getter and `cleanUp()` stay unchecked" split is right and matches
`RequestHandler.java:127` (shutdown thread) and `SimpleGauge.java:113-120` (which `catch (RuntimeException)` and
`log.warn` + `continue` — the raw getters must therefore never be checked, and the plan keeps them unchecked, so
`SimpleGauge.java:117` is not a swallow risk for `CompressStats`). The tests that must change are exactly
`CompressStatsTest.groovy:12-13, 19-22, 28-30`, `BaseCommandTest.groovy:918-1070, 1438-1443, 1457` and
`PGroupTest.groovy:655-658` (all verified as direct field access). A package-private unchecked setter would be
reached from `io.velo` / `io.velo.command` tests only by Groovy reflective fallback, which
`scripts/test_field_access_check.sh --include-methods` (AGENTS.md, "must report 0 issues") flags — the plan's own
Task 11 Step 2 gate. Use `@VisibleForTesting` **public** unchecked getters for the reads (the plan already says
this at `:905`).
**One correction to the plan's wording:** `BaseCommandTest.groovy:918-1070` is described as "tests that write
fields directly" (`:158-159`); in fact `:946, 949, 976, 978, 1034, 1037` are `before`/`after` reads and
`:918-919, 1010, 1069-1070, 1438-1443, 1457` are assertions. They all still need updating to the getters, but
"write" is the wrong verb and understates the edit count.

**OQ5 — blocking `Inner` owner source and unchecked diagnostics: ACCEPT `initBySlotWorkerOwners(ShardOwner[])` as
the production owner source, keeping `initBySlotWorkerEventloopArray(Eventloop[])` as a test bridge; ACCEPT
`blockingKeyCount()` / `removeBySocket` / `clearBlockingListPromisesForAllKeys` staying unchecked.**
Evidence for the owner source: `BlockingList.java:233-244` and `BlockingZSet.java:194-205` do derive owner ids from
`eventloop.getEventloopThread()` and fall back to `Thread.currentThread().threadId()` (`:238` / `:199`) for a
not-yet-run loop — a second source of truth that can bind to the launcher thread; the plan's diagnosis is correct.
Evidence for leaving the three diagnostics unchecked: `BlockingList.java:625-660` `removeBySocket` already hops to
each slot-worker loop via `eventloop.execute(...)` (`:631`) and then re-resolves through `getInnerOrNull()` (`:632`),
so every mutation at `:637-657` (including `inner.keyCount = …` at `:656`) is on the inner's owner by construction;
`BlockingList.java:366-372` `blockingKeyCount()` is a `volatile int` sum read from
`dyn/src/io/velo/command/InfoCommand.groovy:189` on any worker and from two deliberately concurrent reader threads
in `BlockingListTest.groovy:99-111` and `BlockingZSetTest.groovy:101-107` — checking it would break those tests and
`InfoCommandTest.groovy:145`; `BlockingList.java:662-669` is `@TestOnly`. The plan's stated asymmetry
(`BlockingZSet.onZSetSaved` `:338-345` null-tolerant via `getInnerOrNull()` at `:341` vs
`BlockingList.setReplyIfBlockingListExist` `:396` throwing via `getInner()`) is verified and worth preserving.
**Conditions:** R1-N18 (add `BlockingList.java:540, 542, 656`, `BlockingZSet.java:440`, and the `removeEverywhere`
`getInnerOrNull()` sites `:612` / `:396` to OQ5's enumeration), and record the two concurrent-reader specs
(`BlockingListTest.groovy:99-111`, `BlockingZSetTest.groovy:101-107`) plus `InfoCommand.groovy:189` as the reason
`blockingKeyCount()` must stay unchecked — the plan currently gives no reason at all.

**OQ6 — `LocalPersist.fixSlotThreadId(short, long)` / `OneSlot.setSlotWorkerThreadId(long)` as `@TestOnly` bridges:
ACCEPT.**
Evidence: `LocalPersist.java:640-643` is public and un-annotated, `OneSlot.java:2163-2166` is already `@TestOnly`
and public, and the union grep gives exactly the plan's "39 files / 219 hits" for
`fixSlotThreadId|setSlotWorkerThreadId|threadIdProtectedForSafe` in `src/test`+`dyn/test`+`src/jmh` (verified).
`MultiWorkerServer.java:1177-1179` confirms the production loop was replaced ("replaces the old per-slot
`fixSlotThreadId` loop"), so no production caller of `fixSlotThreadId` remains (`rg` shows `MultiWorkerServer.java:1178`
is inside that comment). Annotating `@TestOnly` and keeping the signature is the minimum-churn option and matches
Review Checklist item 8. **Condition:** the re-implementation must go through
`ShardOwner.forTestThreadId(0, threadId)` / `setOwner(...)`, and R1-N10 applies — the bridge must not set
`ShardOwner.CURRENT`, or the 34 test files that call `fixSlotThreadId` would silently start taking the
`Dict`/`SocketInspector` owner branch (Task 5) with a `workerId` of `0` regardless of the slot.

## Verdict

approvable after R1-N1, R1-N2, R1-N3, R1-N4, R1-N5, R1-N6, R1-N7, R1-N8, R1-N9, R1-N10, R1-N11, R1-N12, R1-N13,
R1-N14

R1-N1…R1-N6 are Blocking: three of them are compile/boot failures in Task 6 as written, two are
`./gradlew :test --tests` strings that match no class and therefore make their task's green step unreachable, and
one is a wrong factual premise under an open question the plan asks me to rule on. R1-N13 needs a **human** ruling,
not a plan-internal decision: it changes the approved design's Phase 1 exit criterion
(`docs/plans/2026-12-02-thread-ownership-model-design.md:455`) and contradicts the design's own Testing section
(`:239`). R1-N15…R1-N22 are Low/Info and may be folded in or deferred.

The plan's Stage 0 is genuinely good — the `## Current Code Findings` section survived a line-by-line audit with
zero stale or fabricated citations, the 24-`checkCurrentThreadId()` list, the 19-`CompressStats`-mutation list, the
10-`initSlotRuntimeBindings` list, the 39-files/219-hits count and the Bug 97 landed/deferred table are all exact.
The defects are concentrated in the *task implementation sketches* (Tasks 5–8, 10) and in two of the six open
questions, not in the code reading.

---

## Revision 1 — Response to Round 1 (AI agent 1, 2026-12-03)

Author: AI agent 1 (planner). Responds to `# Plan Review — Round 1` above. Every reviewer claim was re-verified
against the code at `72c16ab0` before responding; the verification result is stated per finding. **Where this
section and the task text above disagree, this section wins** (the original text stays traceable). Verdict requested:
re-review of this revision.

### Rulings applied (OQ1–OQ6)

| OQ | Reviewer ruling | Applied in this revision |
|---|---|---|
| OQ1 | **REJECT** the recommendation; require `OwnershipViolationException extends RuntimeException` | Applied. `KeyBucket.java:241` `catch (IllegalStateException)` (verified: it recovers with `(byte) -1` split number at `:243`) and redis-replicator's `catch (IllegalStateException ignore)` (non-last list batches only) both turn an ownership violation into silent corruption, and Checklist item 4 is unsatisfiable while the type is an `IllegalStateException`. Task 2 now specifies `extends RuntimeException`. |
| OQ2 | **ACCEPT** the mapping fix; do **not** require a per-worker `machineId` | Applied, with R1-N11 folded in (the modulus mismatch is a live cross-instance seq-ordering bug, not only a `check()` blocker) and R1-N1/N2/N3/N9/N15 conditions. |
| OQ3 | **ACCEPT** the `ShardOwner.current()` + legacy-scan fallback | Applied unchanged; R1-N7/N8/N10 conditions folded in. |
| OQ4 | **ACCEPT**: update the tests, no package-private unchecked setter | Applied. Correction accepted: `BaseCommandTest:918-1070` is mostly *reads*, not writes. |
| OQ5 | **ACCEPT** `initBySlotWorkerOwners` + the three unchecked diagnostics | Applied, with R1-N18 folded in and the two concurrent-reader specs (`BlockingListTest:99-111`, `BlockingZSetTest:101-107`) plus `InfoCommand.groovy:189` recorded as the reason `blockingKeyCount()` stays unchecked. |
| OQ6 | **ACCEPT** keeping the signatures as `@TestOnly` bridges | Applied, with R1-N10 (the bridge must not set `ShardOwner.CURRENT`) and R1-N19 (205 call sites / 34 files) folded in. |

### Per-finding responses

**R1-N1 — Blocking — `nextIdUnchecked()` visibility. ACCEPT.** Verified: `SnowFlake` is in `io.velo`
(`SnowFlake.java:1`), `OneSlot` in `io.velo.persist` (`OneSlot.java:1`), so a package-private method cannot be called
from `OneSlot.java:227`. Task 6 now declares `public long nextIdUnchecked()`.

**R1-N2 — Blocking — `snowFlakes()` cannot read `ConfForGlobal.slotWorkers`. ACCEPT.** Verified: `snowFlakes(...)` is
`MultiWorkerServer.java:1002-1010` and reads only `config` for `slotNumber`; `ConfForGlobal.slotWorkers` is assigned at
`MultiWorkerServer.java:1591`, inside `beforeCreateHandler` (`:1541`), which itself depends on `SnowFlake[]`. Task 6 now
reads `int slotWorkers = config.get(ofInteger(), "slotWorkers", 1)` inside `snowFlakes(...)` — the same expression
`onStart` uses at `:1103` and `beforeCreateHandler` at `:1575`.

**R1-N3 — Blocking — binding through a `@Provides` method. ACCEPT.** Verified: `snowFlakes` is a `@Provides` **method**
(`:1002`), not an injected field, so `onStart` has no `snowFlakes` reference. Task 6 binds through
`requestHandlerArray[i].snowFlake` (`RequestHandler.java:88-89`); after the mapping fix that instance is also every
`OneSlot`'s (`LocalPersist.java:164-165` with the new modulus), so one bind per worker covers all of them.

**R1-N4 — Blocking — wrong test class. ACCEPT.** Verified: `src/test/groovy/io/velo/metric/SimpleGaugeTest.groovy:1`
is `package io.velo.metric`. Task 8 Step 4 now uses `--tests "io.velo.metric.SimpleGaugeTest"`.

**R1-N5 — Blocking — path instead of class name. ACCEPT.** Verified: `dyn/test/io/velo/command/ManageCommandTest.groovy:1`
is `package io.velo.command`. Task 7 Step 4 now uses `--tests "io.velo.command.ManageCommandTest"`.

**R1-N6 — Blocking — OQ1 evidence wrong. ACCEPT.** Verified both halves: production has **two**
`catch (IllegalStateException)` — `src/main/java/io/velo/persist/KeyBucket.java:241` (recovers with `(byte) -1` at
`:243`) and `src/main/java/io/velo/tools/TestFieldAccessCheck.java:337` — and the library's `ignore` wraps
`listener.onEvent` for non-last list batches only. OQ1's text is corrected below and the ruling (R1-N1's sibling) is
applied: `extends RuntimeException`.

**R1-N7 — Medium — expected red failure is `AssertionError`. ACCEPT.** Verified: `SocketInspector.java:932` and `:964`
are `assert threadIndex != -1;`, and Gradle's `Test` task enables assertions by default (`build.gradle:163-173` does not
disable them). Task 5 Step 2 now expects `AssertionError` from `:932` (`onRead`) / `:964` (`onWrite`) for the
`SocketInspector` case, and `ArrayIndexOutOfBoundsException` from `Dict.java:239` for the `Dict` case.

**R1-N8 — Medium — `SocketInspectorTest` line list. ACCEPT.** Verified by grep: only `:179` writes
`slotWorkerThreadIds` (`:180` writes `netWorkerThreadIds`); `:335` sets `slotWorkerThreadIds = null`; the remaining cited
lines (`:273-274, 283, 299, 334, 363, 408, 431, 502, 737, 818, 857`) write `netWorkerThreadIds`. Task 5 Step 4's list is
corrected to `:179` and `:335` for `slotWorkerThreadIds` and to the `netWorkerThreadIds` lines for the untouched path.

**R1-N9 — Medium — `resetForTest()` must clear the new field. ACCEPT.** Verified: `LocalPersist.java:807-827` clears
`netWorkers`, `slotNumber`, `snowFlakes`, `slotWorkerThreadIds`, `slotWorkerEventloopArray`, `requestHandlerArray`,
`slotTaskRunnables`. Task 6 adds `slotWorkersForSnowFlake = 0;` there.

**R1-N10 — Medium — `forTestThreadId` must not set `CURRENT`. ACCEPT.** `ShardOwner.forTestThreadId(...)` and
`bindForTestThreadId(long)` set **only** `ownerThreadId`; `CURRENT` is set exclusively by `bindOnWorkerThread(...)`.
This keeps the Task 5 fallback live for the specs that justify it and keeps OQ6's bridge from silently switching
`Dict`/`SocketInspector` onto the owner branch with `workerId == 0`.

**R1-N11 — Medium — the modulus mismatch is a live ordering bug. ACCEPT.** Verified: `OneSlot.java:2244`
(`walV.seq() >= cv.getSeq()`) and `:2249` (`expireAtAndSeq.seq() >= cv.getSeq()`) compare seqs produced by *different*
`SnowFlake` instances when `netWorkers != slotWorkers`, while `SnowFlake.java:126-133` documents that the sequence bits
are per instance and not comparable across instances. OQ2 is re-framed accordingly: the mapping fix removes a live
correctness bug, not just a `check()` blocker.

**R1-N12 — Medium — `getLastNextId()` readers missing. ACCEPT.** Verified: `OneSlot.java:1494` (inside
`handleReplSubTasks`, owner thread) and `OneSlot.java:3204` (`collect()`, reached from
`dyn/src/io/velo/command/ManageCommand.groovy:223`, `manage slot N view-metrics`). Task 6 keeps `getLastNextId()`
**checked** (design Revision 1 item 3 names it explicitly) and adds both call sites to Files, with a red test that
`manage slot N view-metrics` still works when dispatched to the owner worker and throws when called from a foreign
thread.

**R1-N13 — Medium — exit-criterion scope. ESCALATED (see "Decision points for the reviewer").** This changes the
approved design's Phase 1 exit criterion (`docs/plans/2026-12-02-thread-ownership-model-design.md:455`) and contradicts
the design's Testing section (`:239`). It is not a plan-internal decision, so it is written up for the human with both
sides and the code evidence; Task 10 keeps its current scope **and** carries an explicit alternative (Task 10-alt) so
the human can pick without another planning round.

**R1-N14 — Medium — harness wiring incomplete. ACCEPT.** Verified all four: `MultiWorkerServer.java:1159`
(`aclUsers.initBySlotWorkerEventloopArray` + `loadAclFile`), `:1181` (`initSlotTaskRunnables`), `:1183`
(`startIndexHandlerPool`), `:1185-1186` (`SocketInspector.initByNetWorkerEventloopArray` + `setSocketInspector`). Task 10
now wires all four.

**R1-N15 — Low — `initSlots` site count. ACCEPT with my own count.** My grep over `src/main`, `src/test`, `dyn/test`,
`src/jmh` finds 19 hits in 8 files: `MultiWorkerServer.java:1619`, `LocalPersistTest.groovy` ×11 (`:36, 237, 304, 392,
433, 470, 531, 585, 609, 655, 662`), `dyn/test` ×2 (`ClusterxCommandTest:2070`, `ManageCommandTest:1195`), `src/jmh` ×3
(`BenchmarkLocalPersistPut:82`, `BenchmarkLocalPersistGet:83`, `OneSlotRead:56`), plus the declaration and its javadoc in
`LocalPersist.java`. The plan now says "17 call sites" and the 5-arg overload keeps all of them compiling.

**R1-N16 — Low — the new Task 6 test cannot use `prepareLocalPersist`. ACCEPT.** Verified: `LocalPersistTest.groovy:25-38`
sizes `snowFlakes` by `netWorkers`. The new test calls `initSlots` directly with its own arrays.

**R1-N17 — Low — `TrainSampleJob` setters. ACCEPT.** `TrainSampleJob.java:85-87` (`setDictSize`) and `:99-101`
(`setTrainSampleMinBodyLength`) are added to Task 7 Files as **unchecked** configuration setters, called from
`RequestHandler.java:162-163` on the DI thread.

**R1-N18 — Low — OQ5 omissions. ACCEPT.** Verified: `BlockingList.java:540,542` (`inner.keyCount--`,
`inner.blockingListPromisesByKey.remove(key)` inside `setReplyIfBlockingListExist`) and `:656`
(`inner.keyCount = inner.blockingListPromisesByKey.size()` inside `removeBySocket`), plus `BlockingZSet.java:440`.
OQ5 and Task 9 now list them explicitly as unchecked **field** accesses that must not be routed through checked `Inner`
methods.

**R1-N19 — Low — `fixSlotThreadId` counts. ACCEPT with my own count.** My grep finds 207 hits in 36 files including the
declaration and javadoc in `LocalPersist.java:636-643, 840`; the reviewer's 205 call sites in 34 test/jmh files is the
call-site number. OQ6 now cites both.

**R1-N20 — Low — Task 1 anchor list. ACCEPT.** Verified: `doc/design/11_multithreading_design.md` has exactly **six**
`MultiWorkerServer.java:NNN` refs (lines 73, 94, 111, 170, 214, 215), and `isConnectionStateCommand` is
`MultiWorkerServer.java:751-759` (the `"wait"` barrier added by `144d240b` is `:756-758`). Corrected anchors below.

**R1-N21 — Low — scope framing. ACCEPT.** The Scope section now quotes the design's Phase 1 row
(`docs/plans/2026-12-02-thread-ownership-model-design.md:455`) verbatim instead of paraphrasing it as "Gap 6 + half of
Gap 1".

**R1-N22 — Low — `@TestOnly` on the `long[]` overload. ACCEPT.** Task 3 keeps the `long[]` overload **un-annotated** and
instead documents it as "test bridge, no production caller after `:1180` moves to the `ShardOwner[]` overload"; the
`@TestOnly` annotation is added in Task 11 together with the `scripts/test_field_access_check.sh` evidence, so a single
task carries the annotation change.

### Corrected task text

**Task 1, Step 1 — corrected anchors.** `doc/design/11_multithreading_design.md` has six `MultiWorkerServer.java:NNN`
references; the corrected targets are:

| Doc line | Doc text | Correct anchor |
|---|---|---|
| `:73` | slot list resolved via `RequestHandler.parseSlots` on `requestHandlerArray[0]` | `MultiWorkerServer.java:772-775` (call at `:774`); `:703-706` is the `CLIENT REPLY OFF`/`SKIP` branch, not slot parsing |
| `:94` | one `RequestHandler` per slot worker | `MultiWorkerServer.java:1639-1648` |
| `:111` | `isReuseNetWorkerEventloop = true` | `MultiWorkerServer.java:1110-1112` |
| `:170` | the net→slot dispatch snippet | `MultiWorkerServer.java:687-697` (`catch (Throwable t)` at `:694`) |
| `:214` | `handlePipelineSegmented` | `MultiWorkerServer.java:800-848` |
| `:215` | `isConnectionStateCommand` | `MultiWorkerServer.java:751-759` |

**Task 2 — corrected details.**
- `OwnershipViolationException extends RuntimeException` (OQ1 ruling), **not** `IllegalStateException`.
- `forTestThreadId(int workerId, long threadId)` and `bindForTestThreadId(long)` set only `ownerThreadId`; they never
  touch `CURRENT` (R1-N10).
- `ShardOwner.check(String what)` keeps the unbound → throw behaviour.

**Task 5 — corrected details.**
- Step 2 expected failures: `Dict` → `ArrayIndexOutOfBoundsException` from `Dict.java:239`; `SocketInspector` →
  `AssertionError` from `SocketInspector.java:932` (`onRead`) / `:964` (`onWrite`).
- Step 4 test list: `SocketInspectorTest:179` and `:335` are the `slotWorkerThreadIds` writers; `:273-274, 283, 299, 334,
  363, 408, 431, 502, 737, 818, 857` write `netWorkerThreadIds` and must stay green through the untouched path.

**Task 6 — corrected details.**
- `public long nextIdUnchecked()` (R1-N1), javadoc: "construction-time only — `OneSlot`'s constructor runs on a
  non-owner thread (`OneSlot.java:227`); `ManageCommand`/`ClusterxCommand` lazy slot init also runs off-owner".
- `snowFlakes(ConfForSlot, Config)` reads `int slotWorkers = config.get(ofInteger(), "slotWorkers", 1)` and allocates
  `slotWorkers` instances (R1-N2); it must **not** read `ConfForGlobal.slotWorkers`.
- Binding happens in `onStart` through `requestHandlerArray[i].snowFlake.bindOwner(owners[i])` (R1-N3), after the owners
  are bound and before `initSlotRuntimeBindings`.
- Files additionally include `src/main/java/io/velo/persist/LocalPersist.java:807-827` (`resetForTest` gains
  `slotWorkersForSnowFlake = 0;`), `src/main/java/io/velo/persist/OneSlot.java:1494,3204` and
  `dyn/src/io/velo/command/ManageCommand.groovy:223` (R1-N9, R1-N12).
- The new `LocalPersistTest` method builds its own `SnowFlake[]` and calls the 6-arg `initSlots` directly (R1-N16).
- The 5-arg `initSlots` keeps all 17 call sites compiling (R1-N15).

**Task 7 — corrected details.** Step 4 uses `--tests "io.velo.command.ManageCommandTest"`. Files additionally include
`src/main/java/io/velo/TrainSampleJob.java:85-87,99-101` as unchecked configuration setters (R1-N17).

**Task 8 — corrected details.** Step 4 uses `--tests "io.velo.metric.SimpleGaugeTest"`. The tests that write
`CompressStats` fields are updated to the mutators; the tests that only read them use the `@VisibleForTesting` getters
(OQ4 correction).

**Task 9 — corrected details.** OQ5's unchecked list is now explicit: `BlockingList.java:366-372` (`blockingKeyCount`),
`:540,542` (inside `setReplyIfBlockingListExist`), `:625-660` (`removeBySocket`, incl. `:656`), `:662-669`
(`clearBlockingListPromisesForAllKeys`, `@TestOnly`) and the `BlockingZSet` twins `:317-323`, `:440`, `:446-453`.
`blockingKeyCount()` stays unchecked because `InfoCommand.groovy:189` and the deliberate concurrent readers in
`BlockingListTest:99-111` / `BlockingZSetTest:101-107` read it off-thread.

**Task 10 — corrected details.** The harness additionally performs `AclUsers.initBySlotWorkerEventloopArray` +
`loadAclFile` (`MultiWorkerServer.java:1159-1160`), `initSlotTaskRunnables` (`:1181`), `startIndexHandlerPool`
(`:1183`) and `SocketInspector.initByNetWorkerEventloopArray` + `localPersist.setSocketInspector` (`:1185-1186`), so the
harness wiring matches `onStart` except for the net-worker eventloops and the primary reactor.

### Decision points for the reviewer (human arbitration required)

**D1 (from R1-N13) — does Phase 1's exit criterion include re-running the existing suites under the harness?**

- **Design text.** `docs/plans/2026-12-02-thread-ownership-model-design.md:455` (Phase 1 exit criterion): *"Harness runs
  the cross-slot suites on 2–4 workers; each historical bug class throws `OwnershipViolationException` in a harness
  test."* And `:239` (Testing): *"the 16-suite enumerated set used by Bug 96 plus `ClusterxCommandTest`,
  `ManageCommandTest`, `WGroupTest`, `SocketInspectorTest`, `LocalPersistTest`, run under the multi-worker harness"*.
- **Plan position (agent 1).** Task 10 delivers the harness plus a spec that (a) proves every historical bug class
  throws `OwnershipViolationException`, (b) asserts owner-thread calls do not throw, (c) asserts every worker-owned
  service is bound after startup, and (d) drives a cross-slot command set (`SET`/`GET`/`MSET`/`MGET`/`DBSIZE`/`DEL`)
  across two slots on four workers. Re-running the 16 existing suites *under* the harness is out of scope because those
  specs are single-threaded by construction — verified: every `initSlotRuntimeBindings` call site passes `null` or an
  all-null `RequestHandler[]` (`MultiWorkerServerTest:726`, `RGroupTest:317,439,1142`, `BGroupTest:1724,2170,3010`,
  `LGroupTest:1297`, `LocalPersistTest:621,657`), and `BaseCommandTest:1390` / `PGroupTest:623` pin both slots to the
  current thread. Making them harness-driven is a test-infrastructure refactor of the same size as Phase 2's call-site
  migration.
- **Reviewer position (agent 2).** The plan weakens an approved exit criterion and contradicts `:239`; either the plan
  is widened or the design is amended.
- **Options for the human.**
  1. **Keep Task 10 as written** and amend `docs/plans/2026-12-02-thread-ownership-model-design.md:239,455` to say
     "a harness-driven cross-slot suite on 2–4 workers" (design amendment, one-line each).
  2. **Adopt Task 10-alt** (below): parameterise a defined subset of the existing cross-slot specs to run under the
     harness. This adds an estimated 2–4 tasks and touches `RGroupTest`, `BGroupTest`, `LGroupTest`, `MultiWorkerServerTest`.
  3. **Defer to Phase 2**, recording in the design that the harness-driven suite migration lands with the `SlotHub`
     call-site migration.
- **Agent 1 recommendation:** option 1, because the harness already proves the property the criterion exists for (a
  foreign-thread access is reachable and throws), and option 2's cost lands in the same files Phase 2 rewrites.

**Task 10-alt (only if the human picks option 2).** Add three tasks after Task 10: (a) make
`MultiWorkerTestHarness` accept an existing `Specification`'s setup by extracting the shared bootstrap from
`LocalPersistTest.prepareLocalPersist`; (b) convert `RGroupTest.test rename` (`:351`), `RGroupTest.test rpoplpush`
(`:986`), `BGroupTest.test blpop` (`:1291`), `BGroupTest.test blmpop` (`:1843`), `BGroupTest.test bzmpop` (`:2724`) and
`LGroupTest.test load rdb` (`:1280`) to run their cross-slot phases on 2–4 harness workers; (c) run the converted specs
plus the 16-suite regression in Task 11. Each converted spec keeps its original single-thread phase as a control.

### Status

Revision 1 complete: R1-N1…R1-N12, R1-N14…R1-N22 accepted and folded in; R1-N13 escalated as **D1** with a ready
alternative (Task 10-alt). Requesting **Round 2 re-review** of this revision. Bug 97 point fixes remain landed and
untouched; 97.2/97.3 remain deferred to design Phase 3.

# Plan Review — Round 2

Date: 2026-12-03
Reviewer: AI agent 2
Plan under review: `docs/plans/2026-12-03-thread-ownership-phase1-plan.md` (revision 1 — `## Revision 1 — Response to Round 1`, plan `:1833-2056`)
Method: independently re-read, at `72c16ab0` (verified `git rev-parse --short HEAD` = `72c16ab0`; `git status --short` shows only the two pre-existing modified `doc/bug_reviews/*` files and the pre-existing untracked tree, i.e. no production/test code changed since round 1):
`src/main/java/io/velo/MultiWorkerServer.java` (`:605-640`, `:686-700`, `:745-782`, `:795-853`, `:990-1010`, `:1054-1064`, `:1090-1209`, `:1530-1665`, `:1710-1730`, `:1785-1823`),
`src/main/java/io/velo/persist/LocalPersist.java` (`:80-379`, `:395-514`, `:620-739`, `:780-869`),
`src/main/java/io/velo/persist/OneSlot.java` (`:60-290`, `:640-770`, `:1040-1080`, `:1180-200`, `:1330-1400`, `:1480-1500`, `:1590-1690`, `:2150-2175`, `:2190-2280`, `:3190-3215`),
`src/main/java/io/velo/SnowFlake.java` (whole file), `src/main/java/io/velo/TrainSampleJob.java` (`:1-120`, `:240-305`),
`src/main/java/io/velo/CompressStats.java` (whole file), `src/main/java/io/velo/RequestHandler.java` (`:80-175`, `:670-700`),
`src/main/java/io/velo/BaseCommand.java` (`:380-470`, `:1100-1300`), `src/main/java/io/velo/Dict.java` (`:225-340`),
`src/main/java/io/velo/SocketInspector.java` (`:890-975`, `:1070-1090`), `src/main/java/io/velo/command/BlockingList.java` (`:205-340`, `:535-545`, `:605-670`),
`src/main/java/io/velo/command/BlockingZSet.java` (`:310-330`, `:385-402`, `:435-454`),
`src/main/java/io/velo/persist/KeyBucket.java` (`:230-255`, `:335-365`, `:440-470`), `src/main/java/io/velo/persist/Wal.java` (`:238-257`, `:740-770`),
`src/main/java/io/velo/persist/SegmentBatch.java` (`:195-215`, `:348-365`), `src/main/java/io/velo/persist/SegmentBatch2.java` (`:140-158`),
`src/main/java/io/velo/task/TaskRunnable.java` (whole file), `src/main/java/io/velo/task/PrimaryTaskRunnable.java` (whole file),
`src/main/java/io/velo/metric/SimpleGauge.java` (`:100-130`), `src/main/java/io/velo/tools/TestFieldAccessCheck.java` (`:320-345`, `:1000-1075`, `:1390-1430`),
`src/main/java/io/velo/ConfForGlobal.java`, `src/main/resources/velo.properties`, `scripts/test_field_access_check.sh`,
`dyn/src/io/velo/command/ManageCommand.groovy` (`:100-135`, `:200-240`, `:515-535`, `:700-715`), `dyn/src/io/velo/command/InfoCommand.groovy` (`:185-192`),
`src/test/groovy/io/velo/persist/LocalPersistTest.groovy` (`:1-60`, `:595-680`), `src/test/groovy/io/velo/persist/OneSlotTest.groovy` (`:25-100`, `:260-312`, `:375-430`, `:455-475`, `:595-615`, `:1195-1215`),
`src/test/groovy/io/velo/DictTest.groovy` (`:170-230`), `src/test/groovy/io/velo/SocketInspectorTest.groovy` (`:170-200`, `:265-345`),
`src/test/groovy/io/velo/MultiWorkerServerTest.groovy` (`:700-745`), `src/test/groovy/io/velo/BaseCommandTest.groovy` (`:1385-1396`),
`src/test/groovy/io/velo/command/RGroupTest.groovy` (`:95-120`, `:305-325`), `src/test/groovy/io/velo/command/BGroupTest.groovy` (`:1715-1735`, `:1780-1800`),
`src/test/groovy/io/velo/command/LGroupTest.groovy` (`:1270-1302`), `src/test/groovy/io/velo/command/PGroupTest.groovy` (`:618-630`, `:650-662`),
`src/test/groovy/io/velo/command/BlockingListTest.groovy` (`:90-118`), `src/test/groovy/io/velo/command/BlockingZSetTest.groovy` (`:95-112`),
`src/test/groovy/io/velo/CompressStatsTest.groovy` (whole file), `src/test/groovy/io/velo/TrainSampleJobTest.groovy` (`:1-20`, `:125-140`),
`docs/plans/2026-12-02-thread-ownership-model-design.md` (`:155-175`, `:230-250`, `:298-312`, `:360-420`, `:445-470`),
`doc/design/11_multithreading_design.md` (`:65-130`, `:126-160`, `:165-220`, `:240-280`),
`doc/skills/velo-design-plan/SKILL.md`, `doc/skills/velo-design-plan/templates/review-round.md`, `AGENTS.md`,
and the extracted `redis-replicator-3.10.0-sources.jar` (`rdb/iterable/ValueIterableEventListener.java:40-145`, `AbstractReplicator.java:189-198`) plus the extracted `activej-eventloop-6.0-beta2-sources.jar` (`io/activej/eventloop/Eventloop.java:986,1046,1069`).
Own greps (listed verbatim in `## Blind-spot sweep`). **Static review only — no `./gradlew` run, no test executed, no production code, test or doc other than this plan was modified.**

## Resolved verification (round 1 findings)

| Finding | Resolved? | Evidence (revised plan location) |
|---|---|---|
| R1-N1 | **Yes** | Revision `:1986` — "Task 6 now declares `public long nextIdUnchecked()`". Independently re-verified the premise: `src/main/java/io/velo/SnowFlake.java:1` is `package io.velo;`, `src/main/java/io/velo/persist/OneSlot.java:1` is `package io.velo.persist;`, and `OneSlot.java:227` is `this.masterUuid = snowFlake.nextId();` — so a package-private method is invisible and Task 6 as originally written cannot compile. The original sketch at `:759` still shows no modifier; the precedence clause at `:1837-1838` makes the revision authoritative. |
| R1-N2 | **Yes** | Revision `:1988-1989` — `snowFlakes(ConfForSlot, Config)` reads `config.get(ofInteger(), "slotWorkers", 1)`, must not read `ConfForGlobal.slotWorkers`. Re-verified: `MultiWorkerServer.java:1002-1010` reads only `config` for `slotNumber`; `ConfForGlobal.slotWorkers` is assigned at `MultiWorkerServer.java:1591` inside `beforeCreateHandler` (`:1541`), whose own signature takes `SnowFlake[] snowFlakes`; the same `config.get(ofInteger(), "slotWorkers", 1)` expression is at `:1103`, `:1575`, `:1641`. `ConfForGlobal.java:110` is `public static byte slotWorkers = 1;`. |
| R1-N3 | **Yes** | Revision `:1990-1991` — bind via `requestHandlerArray[i].snowFlake.bindOwner(owners[i])` after the owners are bound and before `initSlotRuntimeBindings`. Re-verified: `snowFlakes` is a `@Provides` **method** (`MultiWorkerServer.java:1001-1002`); the `@Inject` fields are `configInject` (`:1054-1055`) and `scheduleRunnableArray` (`:1057-1058`) plus the four earlier ones — no `SnowFlake[]`. `RequestHandler.java:89` is `final SnowFlake snowFlake;` (package-private, same package `io.velo`), `:93` `final CompressStats compressStats;`, `:107` `final TrainSampleJob trainSampleJob;`. |
| R1-N4 | **Yes** (via the precedence clause) | Revision `:2001` — `--tests "io.velo.metric.SimpleGaugeTest"`. Re-verified `src/test/groovy/io/velo/metric/SimpleGaugeTest.groovy:1` is `package io.velo.metric` and there is no `src/test/groovy/io/velo/SimpleGaugeTest.groovy`. Note the original Task 8 Step 4 line at `:912` still literally contains `--tests "io.velo.SimpleGaugeTest"`; it is overridden only by `:1837-1838`. |
| R1-N5 | **Yes** (via the precedence clause) | Revision `:1998` — `--tests "io.velo.command.ManageCommandTest"`. Re-verified `dyn/test/io/velo/command/ManageCommandTest.groovy:1` is `package io.velo.command`. |
| R1-N6 | **Yes** | Revision `:1874-1878`, `:1844`, `:1974`. I re-verified both halves myself: `rg 'catch \(IllegalStateException'` over `src/main` + `dyn/src` returns exactly **two** sites — `src/main/java/io/velo/persist/KeyBucket.java:241` (inside `readWithFallback`, `:235-248`, recovering with `(byte) -1` at `:243`) and `src/main/java/io/velo/tools/TestFieldAccessCheck.java:337`. In the extracted 3.10.0 sources, `ValueIterableEventListener.java:119-131` is `try { next.add(it.next()); if (next.size() == batchSize) { if (prev != null) listener.onEvent(replicator, list(lkv, prev, batch++, false)); … } } catch (IllegalStateException ignore) { … }` — the `listener.onEvent` at `:124` is inside the `ignore` for **non-last** list batches, while `:134` (`list(lkv, prev, batch++, last)`) and `:135` (`list(lkv, next, batch++, true)`) are outside it. `AbstractReplicator.java:195` is `catch (Throwable e) { doExceptionListener(this, e, event); }` — not silent. Both halves of R1-N6 are exact. |
| R1-N7 | **Yes** | Revision `:1980-1981`. Re-verified `SocketInspector.java:931-933` (`threadIndex = …getSlotThreadLocalIndexByCurrentThread(); assert threadIndex != -1; netInBytesLengthArray[ConfForGlobal.netWorkers + threadIndex] += bytes;`) and `:963-965` (the `onWrite` twin); `Dict.java:238-239` has no assert. `build.gradle:163-173` sets `useJUnitPlatform()`, `maxHeapSize`, `forkEvery = 1`, `testLogging` — no `enableAssertions = false`, so Gradle's `Test` default (`true`) applies. |
| R1-N8 | **Partly** | Revision `:1982-1983`. Correct: `SocketInspectorTest:179` and `:335` are the only two `slotWorkerThreadIds` writers — confirmed by my own grep. **Not resolved:** the corrected `netWorkerThreadIds` list omits `:180`, which R1-N8 named explicitly (my grep returns `netWorkerThreadIds` at `:180, 273, 274, 283, 299, 334, 363, 408, 431, 502, 737, 818, 857`). R1-N8's request to add `SocketInspectorTest:295` to the regression run is moot — Task 5 Step 4 runs the whole class. See R2-N9. |
| R1-N9 | **Yes** | Revision `:1992-1993` — `LocalPersist.java:807-827` gains `slotWorkersForSnowFlake = 0;`. Re-verified `resetForTest()` at `:807-827` clears `netWorkers`, `slotNumber`, `snowFlakes`, `binlogOn`, `slotWorkerEventloopArray`, `requestHandlerArray`, `slotWorkerThreadIds`, `slotTaskRunnables`. |
| R1-N10 | **Partly** | Revision `:1894-1897` + `:1975-1976` correctly specify that `forTestThreadId(int, long)` and `bindForTestThreadId(long)` set only `ownerThreadId` and never `CURRENT` (the original sketch already had `bindForTestThreadId` at `:482` setting only `ownerThreadId`). **Not resolved:** (a) the required `ShardOwnerTest` method `test for test thread id does not bind current` is absent — Task 2 Step 1 (`:400-403`) still lists only five methods; (b) the `ShardOwner.unbindForTest()` / `forkEvery = 1` documentation half of R1-N10's Required is not addressed, and it is load-bearing for Task 5. See R2-N5(b). |
| R1-N11 | **Partly** | Revision `:1899-1903` re-frames OQ2 as a live cross-instance ordering bug. Re-verified: `OneSlot.java:2244` (`walV.seq() >= cv.getSeq()`), `:2249` (`expireAtAndSeq.seq() >= cv.getSeq()`), `SnowFlake.java:126-133`. **Not resolved:** the required red test is not in Task 6 — Task 6 Step 1 (`:729-736`), Step 4 (`:776`) and Step 6 (`:792`) are unchanged. Round 1's OQ2 ruling listed R1-N11 as a *condition* of the accept. See R2-N4. |
| R1-N12 | **Partly** | Revision `:1905-1910` + `:1993-1994` keep `getLastNextId()` checked and add `OneSlot.java:1494,3204` and `ManageCommand.groovy:223` to Files. Re-verified: `OneSlot.java:1494` is inside `handleReplSubTasks`, driven by `TaskRunnable.java:122` `oneSlot.doTask(loopCount)` on the owning slot worker's eventloop (`TaskRunnable.arm` at `:143-146` hands arming to that loop); `OneSlot.java:3204` is in `collect()`, reached only from `ManageCommand.groovy:223`; production dispatch is `MultiWorkerServer.java:641-643` (`i = firstSlot % requestHandlerArray.length`) then `:645` (`slotWorkerEventloopArray[i]`), and `ManageCommand.groovy:115` returns `new SlotWithKeyHash(slot, 0, 0L)` — so both are owner-thread. **Not resolved:** the two Command Path Audit rows R1-N12's option (b) required, and the promised red test has no home. See R2-N3. |
| R1-N13 | **Escalated, not resolved** | Revision `:1912-1916` + `:2018-2050`. Correctly escalated as `D1` with a `Task 10-alt`. See `## D1 check`. |
| R1-N14 | **Yes** | Revision `:1918-1921` + `:2011-2014`. Re-verified all four anchors: `MultiWorkerServer.java:1159-1160` (`aclUsers.initBySlotWorkerEventloopArray` + `loadAclFile`), `:1181` (`initSlotTaskRunnables`), `:1183` (`startIndexHandlerPool`), `:1185-1186` (`socketInspector.initByNetWorkerEventloopArray` + `localPersist.setSocketInspector`). |
| R1-N15 | **Yes** | Revision `:1923-1927` — "17 call sites". My own counts: `rg 'initSlots\(' src/test dyn/test src/jmh` → **16**; plus `MultiWorkerServer.java:1619` → **17** call sites; `rg 'initSlots\(' src/main src/test dyn/test src/jmh` → 19 lines including the declaration (`LocalPersist.java:405`) and its javadoc (`:398`). Agent 1's number is right and R1-N15's 16 is the test/jmh subset. |
| R1-N16 | **Yes** | Revision `:1929-1930` + `:1995`. Re-verified `LocalPersistTest.groovy:25-38`: `def snowFlakes = new SnowFlake[netWorkers]` (`:31`) and `localPersist.initSlots(netWorkers, slotNumber, snowFlakes, Consts.persistDir, Config.create())` (`:36`). |
| R1-N17 | **Yes** | Revision `:1932-1934` + `:1998-1999`. Re-verified `TrainSampleJob.java:85-87` (`setDictSize`), `:99-101` (`setTrainSampleMinBodyLength`), both called from `RequestHandler.java:162-163`. |
| R1-N18 | **Partly** | Revision `:1936-1940` + `:2005-2009`. Field accesses verified: `BlockingList.java:540` (`inner.keyCount--`), `:542` (`inner.blockingListPromisesByKey.remove(key)`), `:656` (`inner.keyCount = inner.blockingListPromisesByKey.size()`), `BlockingZSet.java:440` (twin). **Not resolved:** the `removeEverywhere` `getInnerOrNull()` sites `BlockingList.java:612` and `BlockingZSet.java:396` (verified by my own reads of `BlockingList.java:605-618` / `BlockingZSet.java:389-402`). See R2-N8(a). |
| R1-N19 | **Yes** | Revision `:1942-1944` cites both numbers. I re-ran the greps: `fixSlotThreadId` in `src/test`+`dyn/test`+`src/jmh` → **205 hits / 34 files**; the union `fixSlotThreadId|setSlotWorkerThreadId|threadIdProtectedForSafe` → **219 hits / 39 files**. Both numbers are exact. |
| R1-N20 | **Partly** | Revision `:1946-1948` + `:1961-1971` add a six-row table, and **all six anchors in it are correct** — I verified each: doc `:73` → `MultiWorkerServer.java:772-775` with the call at `:774` (`requestHandlerArray[0].parseSlots(request);`) and `:703-706` being the `CLIENT REPLY OFF`/`SKIP` branch of the `.map()` at `:699`; doc `:94` → `:1639-1648`; doc `:111` → `:1110-1112` (`isReuseNetWorkerEventloop = true` at `:1111`); doc `:170` → `:687-697` with `catch (Throwable t)` at `:694`; doc `:214` → `handlePipelineSegmented` declared at `:800-801`; doc `:215` → `isConnectionStateCommand` at `:751-759` with the `"wait"` barrier at `:756-758`. Also re-verified the plan's Task 1 Files ranges (`:91-124`, `:126-152`, `:244-263`, `:264-274`) and that `:114` / `:266` are the only two `threadIdProtectedForSafe` mentions. **Not resolved:** the ten-anchor prose list at `:362-365` was not replaced and now contradicts the table (`:611-633` vs `:1110-1112`; `:751-756` vs `:751-759`), and the table's `handlePipelineSegmented` range `:800-848` should be `:800-853`. See R2-N6. |
| R1-N21 | **Yes** | Revision `:1950-1952`. Re-verified design `:455` is the Phase 1 row. |
| R1-N22 | **Yes** | Revision `:1954-1957` — the `long[]` overload stays un-annotated in Task 3 and the `@TestOnly` annotation moves to Task 11. Re-verified `MultiWorkerServer.java:1180` is its only production caller and Task 3 Step 3 (`:556`) moves that call in the same task. |

**Summary: 14 of 22 fully resolved, 7 partly resolved (R1-N8, R1-N10, R1-N11, R1-N12, R1-N18, R1-N20 — plus R1-N13 which is escalated rather than resolved), 0 unresolved-and-ignored.** The revision introduced no new Blocking compile/boot defect; the new defects are in task-text executability and in a `resetForTest()` omission that is the same class of bug R1-N9 caught one task over.

## New findings

### R2-N1: Task 3 adds a `LocalPersist.slotWorkerOwners` field but does not clear it in `resetForTest()` — the identical defect R1-N9 caught for Task 6, unfixed for Task 3
**Severity:** Medium
**Evidence:** Task 3 Files (`:518-520`) lists only `LocalPersist.java:98-104` (new field), `:224-236` (`bindOneSlotIfInitialized`) and `:258-267` (the new overload); the revision's Task 3 section is silent on `resetForTest`. `src/main/java/io/velo/persist/LocalPersist.java:807-827` clears **every** field `initSlots`/`initSlotRuntimeBindings` writes:
```java
819:        netWorkers = 0;
820:        slotNumber = 0;
821:        snowFlakes = null;
822:        binlogOn = false;
823:        slotWorkerEventloopArray = null;
824:        requestHandlerArray = null;
825:        slotWorkerThreadIds = null;
826:        slotTaskRunnables = null;
```
A new `slotWorkerOwners` would survive. `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:649-671` (`test resetForTest clears lazy init cached state`) is exactly the spec that catches this: session 1 does `localPersist.initSlotRuntimeBindings(null, null, [staleTid] as long[])` at `:657`, which under Task 3's `long[]` → `ShardOwner[]` delegation (`:559`) populates `slotWorkerOwners`; after `resetForTest()` session 2's `initSlots` → `ensureOneSlotInitialized` (`:155-177`) → `bindOneSlotIfInitialized` (`:224-236`) would bind the stale owner, so `slot0.owner()` is non-null with `ownerThreadId == 999999`. Task 3 Step 4 (`:564`) runs `--tests "io.velo.persist.LocalPersistTest"` and expects pass, so its green step is unreachable. Beyond the test: a stale `ShardOwner` makes a fresh `OneSlot` look bound to a dead thread, so an unrelated later spec gets `OwnershipViolationException`. Also note that after Task 3, `LocalPersist.slotWorkerThreadIds` (`:103`) is written at `:263` but read nowhere (`bindOneSlotIfInitialized` at `:225, 228` moves to `slotWorkerOwners`), while `LocalPersistTest.groovy:43-48` still asserts it is `volatile`.
**Required:** add `LocalPersist.java:807-827` to Task 3 Files, clear `slotWorkerOwners = null` there, extend `LocalPersistTest:649` with an assertion on it, and state whether `slotWorkerThreadIds` is deleted or kept (and update `LocalPersistTest:43-48` accordingly).

### R2-N2: Task 2's own test sketch bypasses Java visibility, so Task 11 Step 2's `0 field issues` gate is unreachable
**Severity:** Medium
**Evidence:** Task 2 Step 1 (`:415-417`) asserts
```groovy
e.what == 'ShardOwnerTest' && e.workerId == 1 && e.currentThreadId == Thread.currentThread().threadId()
```
while Task 2 Step 3 (`:435-448`) declares `private final String what; private final int workerId; private final long ownerThreadId; private final long currentThreadId;` with accessors `what()`, `workerId()`, `ownerThreadId()`, `currentThreadId()` — record-style, no `getX()`. `src/main/java/io/velo/tools/TestFieldAccessCheck.java:1035-1050` (`findGetter`) matches only `get`+cap, `is`+cap, or `m.name.equals(prop)` **when `c.isRecord`** — `OwnershipViolationException` is a plain class, not a record. The check then falls through to the field path, and `isFieldAccessible` (`:1015-1026`) returns `false` for a `private` field whose owner is not the caller class, producing three `PRIVATE_FIELD` findings (`src/main/java/io/velo/tools/TestFieldAccessCheck.java:1405-1418`). Task 11 Step 2 (`:1091-1093`) requires `0 field issues, 0 method issues` (exit 0), and `AGENTS.md` states the check "must report 0 issues". So the plan's own Task 2 sketch fails the plan's own final gate. (The same shape is safe in `ShardOwner`, whose Task 3/Task 10 call sites use method syntax — `owner.ownerThreadId()`, `owners[i].ownerThreadId()` — so only `OwnershipViolationException` is affected.)
**Required:** either add public `getWhat()` / `getWorkerId()` / `getOwnerThreadId()` / `getCurrentThreadId()` to `OwnershipViolationException`, or change the test to `e.what()` / `e.workerId()` / `e.currentThreadId()`. Whichever is chosen, say it in Task 2 Step 3 so the exception's public surface is unambiguous for Tasks 4 and 9, which construct it with the same 4-arg shape.

### R2-N3: Task 6's Revision-1 additions are not executable — the promised `manage slot N view-metrics` red test has no test file, no `--tests` entry and no `git add`, and `ManageCommand.groovy:223` is listed as a "Modify" target with no modification
**Severity:** Medium
**Evidence:** Revision `:1908-1910` promises "a red test that `manage slot N view-metrics` still works when dispatched to the owner worker and throws when called from a foreign thread". Task 6 Files (`:717-725`) lists tests `SnowFlakeTest.groovy` and `LocalPersistTest.groovy` only; Task 6 Step 4 (`:776`) runs `SnowFlakeTest`, `LocalPersistTest`, `OneSlotTest`, `KeyBucketTest`, `WalTest`, `SegmentBatchTest`, `SegmentBatch2Test`, `LGroupTest` — no `ManageCommandTest`; Task 6 Step 6 (`:792`) `git add`s six files, none of them `dyn/test/io/velo/command/ManageCommandTest.groovy`. Revision `:1994` also adds `dyn/src/io/velo/command/ManageCommand.groovy:223` to a Files list headed "Modify:", without saying what changes there. I verified `:223` is `def all = oneSlot.collect()` and that no production change is needed: `ManageCommand.groovy:115` returns `new SlotWithKeyHash(slot, 0, 0L)`, and `MultiWorkerServer.java:641-643` + `:645` route it to `requestHandlerArray[slot % slotWorkers]` on `slotWorkerEventloopArray[slot % slotWorkers]`, i.e. the owner. The entry belongs in a verification note, not in "Modify". R1-N12's option (b) also required two Command Path Audit rows; the audit table (`:104-114`) still has no row for `OneSlot.java:1494` or `:3204`.
**Required:** either drop the promised red test or give it a home (a `ManageCommandTest` method + `--tests "io.velo.command.ManageCommandTest"` in Task 6 Step 4 + `git add` in Step 6); move `ManageCommand.groovy:223` out of "Modify" into a verification note; and add the two Command Path Audit rows (`OneSlot.java:1494` via `TaskRunnable.java:122` on the owning slot worker's eventloop; `OneSlot.java:3204` via `ManageCommand.groovy:223` on `slot % slotWorkers`'s owner).

### R2-N4: R1-N11's required `putIfSeqBigger` regression test is accepted in prose but is absent from Task 6's Files, Steps, `--tests` and `git add`
**Severity:** Medium
**Evidence:** R1-N11's Required was "add a red test that `putIfSeqBigger` orders correctly when `netWorkers != slotWorkers` (today: assert the observed wrong accept/reject)", and Round 1's OQ2 ruling listed it as a **condition** of accepting the mapping fix (`:1743-1745`: "Conditions attached to the accept: … R1-N11 (add the `putIfSeqBigger` regression test)"). Revision `:1899-1903` re-frames OQ2 but Task 6 is unchanged: Step 1 (`:729-736`) adds only three `SnowFlakeTest` methods and one `LocalPersistTest` method; Step 4 (`:776`) runs no ordering spec; Step 6 (`:792`) `git add`s no ordering spec. So the one live correctness bug this phase claims to remove ships without the test that proves it. Anchors for the implementer, all verified by my own reads: the comparison is `src/main/java/io/velo/persist/OneSlot.java:2244` (`if (walV != null && walV.seq() >= cv.getSeq())`) and `:2249` (`if (expireAtAndSeq != null && expireAtAndSeq.seq() >= cv.getSeq())`); the two instances come from `LocalPersist.java:164-165` (`var i = slot % netWorkers; … new OneSlot(slot, slotNumber, snowFlakes[i], …)`) versus `MultiWorkerServer.java:1645` (`new RequestHandler(…, snowFlakes[i], config)` with `i < slotWorkers`); `SnowFlake.java:126-133` documents that the sequence bits are per instance and not ordered across instances.
**Required:** add a `OneSlotTest` (or `LocalPersistTest`) method that builds `netWorkers != slotWorkers` through the 6-arg `initSlots`, asserts the pre-fix wrong accept/reject as the red state, and add it to Task 6 Step 4's `--tests` and Step 6's `git add`.

### R2-N5: Task 4 Step 2's `Expected:` still asserts the pre-ruling OQ1 premise, and `ShardOwner.CURRENT` is left unbindable inside `DictTest` / `SocketInspectorTest`
**Severity:** Medium
**Evidence:**
(a) Task 4 Step 2 (`:611-614`) reads: "`OwnershipViolationException` is not an `IllegalStateException` subtype would be a *wrong* reason — **OQ1 keeps it a subtype**". Revision `:1974` rules `extends RuntimeException`, and no Task 4 correction appears in `:1973-2014`. The plan therefore carries a red-test expectation whose stated reasoning is now false. The step is still *reachable* — the red failure is `NoSuchFieldException` from `OneSlotTest.groovy:34` `Modifier.isVolatile(OneSlot.getDeclaredField('threadIdProtectedForSafe').modifiers)` after Task 4 Step 1 rewrites it to `'owner'` — so this is a stale-`Expected:` defect rather than a blocker, but the skill bans a wrong `Expected:` reason.
(b) `ShardOwner.CURRENT` is a `ThreadLocal` with no unbind (`Task 2 Step 3`, `:455`), and `build.gradle:168 forkEvery = 1` forks per **class**, not per method. Task 5 Step 1's new `DictTest` method ("bind a `ShardOwner` on the current thread") and its `SocketInspectorTest` twin therefore leave `ShardOwner.current() != null` for every later method in the same class. The methods they would shadow are exactly the fallback-exercising ones Task 5 Step 4 (`:693-694`) promises to keep green: `src/test/groovy/io/velo/DictTest.groovy:189-191` (`test init ctx` sets `slotWorkerThreadIds = [Thread.currentThread().threadId()]` at `:191`, then calls `dictTrained.compressByteArray(sampleValueBytes)`) and `src/test/groovy/io/velo/SocketInspectorTest.groovy:179-180`. Neither the declaration order of the new methods nor an unbind is specified. This is the unaddressed half of R1-N10.
**Required:** (a) rewrite Task 4 Step 2's `Expected:` for the `extends RuntimeException` ruling; (b) add `ShardOwner.unbindForTest()` (or a `try/finally` in the two new specs), state the required declaration order for the new `DictTest`/`SocketInspectorTest` methods, and add the `ShardOwnerTest` method `test for test thread id does not bind current`.

### R2-N6: Task 1's Step 1 prose list was not replaced by the six-row table, so the plan now carries two mutually contradictory anchor lists, and one table range is wrong
**Severity:** Low
**Evidence:** Task 1 Step 1 (`:362-365`) still lists ten anchors including `:611-633` (`isReuseNetWorkerEventloop`) and `:751-756` (`isConnectionStateCommand`). Revision `:1961-1971` gives a six-row table mapping doc `:111` to `MultiWorkerServer.java:1110-1112` and doc `:215` to `:751-759`. Both cannot be right for the same doc reference. I verified both ranges are real but cover different halves of the doc's `:110-112` sentence: `:1111` is `isReuseNetWorkerEventloop = true;`, while `:611-633` is the `if (isReuseNetWorkerEventloop) { var targetHandler = requestHandlerArray[0]; var result = targetHandler.handle(request, socket); … }` inline-handle branch that the same sentence also describes ("`RequestHandler.handle` runs inline on the net worker thread instead of being submitted"). The honest anchor for doc `:111` is `:1110-1112` **and** `:611-633`. Separately, the table's `handlePipelineSegmented` range is `:800-848`; the method actually spans `MultiWorkerServer.java:800-853` (declaration `:800-801`, tail `:851-852`, closing brace `:853`). Task 1 Step 3 (`:376-379`) says "every remaining `MultiWorkerServer.java:NNN` anchor resolves to the ranges listed in Step 1" — ambiguous now that Step 1 has two lists.
**Required:** delete the prose list (R1-N20 asked for exactly that), keep the six-row table, add `:611-633` as a second anchor for doc `:111`, and correct `:800-848` → `:800-853`.

### R2-N7: Task 5 Step 2's corrected `SocketInspector` red-failure expectation is still state-dependent — with `slotWorkerThreadIds == null` the red failure is `NullPointerException`, not `AssertionError`
**Severity:** Low
**Evidence:** Revision `:1980-1981` expects `AssertionError` from `SocketInspector.java:932` (`onRead`) / `:964` (`onWrite`). But `SocketInspectorTest:335` sets `MultiWorkerServer.STATIC_GLOBAL_V.slotWorkerThreadIds = null` in the cleanup block of `test freshly constructed inspector counts without init (bug 66 regression)` (`:295`), and `MultiWorkerServer.java:1794` dereferences `slotWorkerThreadIds.length` with no guard. Task 5 Step 1 (`:667-668`) only says the new spec is "the same shape for `onWrite` with `netWorkerThreadIds` empty" — it never pins `slotWorkerThreadIds`, and Spock runs methods in declaration order inside one JVM. So depending on where the new method is declared, the red failure is `NullPointerException` at `MultiWorkerServer.java:1794` instead of `AssertionError` at `SocketInspector.java:964`. R1-N8 flagged the `= null` case as "the case that makes the legacy fallback throw `NullPointerException` at `MultiWorkerServer.java:1794` … exactly the branch Task 5 introduces", and the revision recorded it in the citation list (`:1982`) but never connected it to Step 2's `Expected:`.
**Required:** state in Task 5 Step 1 that the new `SocketInspectorTest` method sets `slotWorkerThreadIds = new long[0]` (or `[-1L]`) explicitly and that the assertion-enabled red failure is `AssertionError` from `SocketInspector.java:964`; add the `NullPointerException`-at-`:1794` variant to Step 2's `Expected:` as the failure when `slotWorkerThreadIds` is left `null`.

### R2-N8: Task 9's unchecked list omits the `removeEverywhere` `getInnerOrNull()` sites, and the production static seed would call a `@TestOnly` factory
**Severity:** Low
**Evidence:**
(a) Revision `:2005-2009` lists `BlockingList.java:366-372`, `:540,542`, `:625-660`, `:662-669` and the `BlockingZSet` twins `:317-323`, `:440`, `:446-453`. R1-N18 also named `BlockingList.java:612` and `BlockingZSet.java:396` — verified by my own reads: `src/main/java/io/velo/command/BlockingList.java:605-618` `removeEverywhere` does `localPersist.oneSlot(slot).asyncExecute(() -> { var inner = getInnerOrNull(); … })` (`:611-616`), and `src/main/java/io/velo/command/BlockingZSet.java:389-402` is the twin (`:395-400`). Both are owner-thread by construction, so this is an audit-completeness gap, not a defect.
(b) `src/main/java/io/velo/command/BlockingList.java:222-226` is a **production** static initializer — `initialInners[0] = new Inner(Thread.currentThread().threadId());` — that Task 9 must change to an owner. If it uses `ShardOwner.forTestThreadId(int, long)` (a `@TestOnly` factory per Task 2 `:483`) then a production class-load path calls a `@TestOnly` API; the same applies to the `initBySlotWorkerEventloopArray` bridge if any production caller survives Task 9.
**Required:** (a) add `BlockingList.java:612` / `BlockingZSet.java:396` with the one-line reason; (b) state that the static seed and the bridge use a non-`@TestOnly` factory (e.g. a package-private `ShardOwner.forThreadId(int, long)`), or explicitly accept the annotation on a class-load path.

### R2-N9: the corrected `SocketInspectorTest` net-worker line list omits `:180`
**Severity:** Low
**Evidence:** Revision `:1982-1983` lists `:273-274, 283, 299, 334, 363, 408, 431, 502, 737, 818, 857` as the `netWorkerThreadIds` writers. My grep of `src/test/groovy/io/velo/SocketInspectorTest.groovy` for `slotWorkerThreadIds|netWorkerThreadIds` returns `:179` (slot), `:180` (net), `:273`, `:274`, `:283`, `:299`, `:334` (net), `:335` (slot), `:363`, `:408`, `:431`, `:502`, `:737`, `:818`, `:857` (net). `:180` is missing from the revision's list and R1-N8 named it explicitly. No functional consequence — every one of those lines is on the net-worker path this plan does not touch — but the list is presented as complete and a later reviewer will re-derive it.
**Suggested:** add `:180` to the list.

### R2-N10: `LocalPersist.netWorkers` becomes write-only after Task 6, and Task 5's new specs do not pin the `workerId` they bind
**Severity:** Info
**Evidence:**
(a) `rg 'netWorkers' src/main/java/io/velo/persist/LocalPersist.java` returns `:93` (declaration), `:164` (`var i = slot % netWorkers;` — replaced by `slotWorkersForSnowFlake` in Task 6), `:398` / `:405` / `:418` (the 5-arg `initSlots` parameter and assignment) and `:819` (`resetForTest`). After Task 6 the field is only written, never read. Nothing asserts it (`LocalPersistTest.groovy:43-48` asserts `slotTaskRunnables`, `slotWorkerEventloopArray`, `requestHandlerArray`, `slotWorkerThreadIds` — not `netWorkers`). Say whether the field is kept as the 5-arg overload's default source or deleted, so the resulting commit does not leave an unexplained unused private field.
(b) Task 5 Step 3 (`:680-684`) uses `owner.workerId()` directly as an array index. `src/main/java/io/velo/Dict.java:188-198` sizes `decompressCtxArray` / `ctxCompressArray` from `ConfForGlobal.slotWorkers`, and `src/main/java/io/velo/SocketInspector.java:302-306` sizes `netInBytesLengthArray` / `netOutBytesLengthArray` as `new long[netWorkers + slotWorkers]` while `SocketInspector.java:933` / `:965` index `[ConfForGlobal.netWorkers + threadIndex]`. A `ShardOwner` built by a test factory with an arbitrary `workerId` indexes out of range. Task 5 Step 1 should name the `workerId` the two new specs bind (`0` for `DictTest`; `0` for `SocketInspectorTest`, since `ConfForGlobal.netWorkers` defaults to `1` at `ConfForGlobal.java:105`) so the red→green transition is deterministic.
**Suggested:** record both in Task 5 Step 1 / Task 6 Files.

## Blind-spot sweep

Swept, all with my own greps against `src`, `dyn`, `segment_common`, `segmentweb`, `src/jmh`:

- `threadIdProtectedForSafe` — 21 hits in `src`+`dyn`: `OneSlot.java:663, 674, 713, 735, 1601, 1602, 1672, 2156, 2165`; `LocalPersist.java:229, 332, 641, 651, 667, 795, 840`; `IndexHandler.java:28, 39, 53`; `IndexHandlerPool.java:119`; plus `src/test` reads/writes at `OneSlotTest.groovy:34, 70, 266, 381, 424`, `LocalPersistTest.groovy:625, 666`, `IndexHandlerTest.groovy:30, 32`, `IndexHandlerPoolTest.groovy:18, 22`. Plan covers every production site; `IndexHandler`/`IndexHandlerPool` correctly out of scope. The 24-`checkCurrentThreadId()` list (`:197`) is **exact** — I re-verified all 24 line numbers (`481, 581, 605, 1615, 1690, 1762, 1868, 1924, 1956, 1987, 2021, 2039, 2103, 2235, 2272, 2503, 2626, 2642, 2653, 2920, 2940, 2971, 3001, 3033`). **Nothing missed.**
- `expectThreadId` — `BlockingList.java:256, 272, 283, 286` and `BlockingZSet.java:215, 233, 244, 247`. Plan covers `:286` / `:247` and both lookups. **Nothing missed.**
- `getSlotThreadLocalIndexByCurrentThread` — 7 production readers: `Dict.java:238, 260, 282, 301, 324` and `SocketInspector.java:931, 963`; declaration `MultiWorkerServer.java:1792`. Plan covers all 7. `getNetThreadLocalIndexByCurrentThread` — `SocketInspector.java:906, 926, 958, 1083` + declaration `MultiWorkerServer.java:1808`, all correctly out of scope. Test writers of `STATIC_GLOBAL_V.slotWorkerThreadIds`: **16 sites in 10 files** — `SocketInspectorTest:179, 335`; `MultiWorkerServerTest:1263, 1629, 1636, 1671, 1772`; `CGroupTest:449, 695, 756`; `BaseCommandTest:1120`; `DictTest:191`; `CompressedValueTest:477`; `TrainSampleJobTest:78`; `RedisHHTest:262`; `IGroupTest:687`; `ManageCommandTest:380`. OQ3's file list is complete; the per-line list is not (R2-N9). `MultiWorkerServerTest:1676, 1777` write `netWorkerThreadIds`, not slot — R1's earlier list was slightly over-broad there, harmless.
- `nextId()` — 21 production/dyn/jmh call sites plus 30 test sites. Production: `OneSlot.java:227` (ctor — the only genuinely non-owner site), `OneSlot.java:2323`, `Wal.java:756`, `KeyBucket.java:457` (`updateSeq`, called from `KeyBucket.java:347, 357, 547, 838`), `SegmentBatch.java:208, 358`, `SegmentBatch2.java:149`, `BaseCommand.java:1115, 1199, 1200, 1291`, `EGroup.java:327`, `GGroup.java:396`, `HGroup.java:869, 1080, 1504`, `PGroup.java:366, 388`, `ManageCommand.groovy:527`. **New verification this round:** I traced whether any non-owner thread reaches a checked `nextId()`. `OneSlot.walLazyReadFromFile()` (`OneSlot.java:1044-1063`) spawns a bare `new Thread` and runs `wal.lazyReadFromFile()` (`Wal.java:238-257`) → `readWal` / `mergeAfterReload` (`:610-627`, pure map merge) / `refreshBigStringUuidMap` (`:601`) / `bsf.populateFromKeyBuckets` — **none** reaches `KeyBucket.updateSeq()`, `Wal.removeDelay`, or the `SegmentBatch`/`SegmentBatch2` compress paths, so `MultiWorkerServer.java:1188` `localPersist.walLazyRead()` (which runs *after* Task 6's binding) is safe. Same for `LocalPersist.initCheck()` (`MultiWorkerServer.java:1226`) → `OneSlot.initCheck()` (`:1353-1378`) → `intervalDeleteOverwriteBigStringFiles` (`:1424-1449`), which touches no snowflake. `KeyBucket.encode(true)` / `putMeta()` are reached only from `KeyLoader.java:967` and `KeyBucketsInOneWalGroup.java:236` on the owner thread (`Wal.java:817` is `Wal.V.encode`, a different method). **Conclusion: `OneSlot.java:227` is the only unchecked `nextId()` call Task 6 needs, exactly as the plan says** — and it is needed, because `LocalPersist.ensureOneSlotInitialized` (`:155-177`, `synchronized`) constructs the slot on whichever thread calls it, including a foreign slot worker at runtime.
- `getLastNextId()` — 3 production sites: declaration `SnowFlake.java:122`, `OneSlot.java:1494`, `OneSlot.java:3204`. No `RequestHandler` reader. Both call sites are owner-thread in production (verified above and in the resolved table for R1-N12). Test property reads (`BaseCommandTest.groovy:1436-1456`, `PGroupTest.groovy:653, 654`, `LocalPersistSlotRoleOperationsTest.groovy:54, 61`, `SnowFlakeTest.groovy:22`) resolve to the public getter and use **unbound** `SnowFlake` instances (`PGroupTest.groovy:629-630` `new SnowFlake(0, 0)` / `new SnowFlake(0, 1)`), so Task 6 does not break them. `OneSlotTest.groovy:96, 292, 306, 607, 611, 1208` call `collect()` on slots whose snowflakes come from `LocalPersistTest.prepareLocalPersist` (unbound) or from the test constructors (`OneSlot.java:97` `new SnowFlake(1, 1)`, `OneSlot.java:142` `snowFlake = null`) — also safe.
- `train()` / `resetSampleToTrainList()` — production sites `BaseCommand.java:1320, 1321, 1344, 1345` and `ManageCommand.groovy:710, 711`; `TrainSampleJob.java:85-87, 99-101` now covered (R1-N17). `TrainSampleJobTest.groovy:38` (`test train`) and `:131` (the 2-thread static test) verified.
- `CompressStats` mutation — 19 sites, plan's list re-verified exact (`BaseCommand.java:975, 976, 1210, 1216, 1217, 1218, 1228, 1229, 1273, 1308, 1309, 1310, 1350`; `PGroup.java:397, 398, 399, 400, 429, 430`). Fields at `CompressStats.java:26, 31, 36, 41, 46, 51, 56`; raw getter `:65-93`; `cleanUp()` `:97-99`. Test direct writes `CompressStatsTest.groovy:12-13, 19-22, 28-30` and `PGroupTest.groovy:655-658` verified. **No `CompressStats` reference exists in `dyn/`, `src/jmh`, `segment_common` or `segmentweb`.**
- `Inner` field access — `BlockingList.java:540, 542, 656, 665-666`; `BlockingZSet.java:440, 449-450`; plus the `getInnerOrNull()` sites at `BlockingList.java:612, 632` and `BlockingZSet.java:396`. See R2-N8(a).
- `initSlots` — 16 test/jmh call sites + `MultiWorkerServer.java:1619`; `initSlotRuntimeBindings` — 10 test sites, plan's list re-verified exact.
- `fixSlotThreadId` / `setSlotWorkerThreadId` / `threadIdProtectedForSafe` union in `src/test`+`dyn/test`+`src/jmh` — 219 hits / 39 files (exact); `fixSlotThreadId` alone — 205 / 34 (exact).
- `src/jmh` — `BenchmarkSnowFlake.java:27`, `OneSlotRead.java:69`, `BenchmarkLocalPersistPut.java:82, 134`, `BenchmarkLocalPersistGet.java:83, 152`, `OneSlotRead.java:56, 107`; `src/test/java/io/velo/tools/KeyBucketTestDataGenerator.java:99`. All use unbound snowflakes, so Task 6 does not break them; the three `initSlots` sites already pass `slotWorkers` in the `netWorkers` position, so they are unaffected by the 5-arg/6-arg split.
- `segment_common`, `segmentweb` — `rg 'nextId|getLastNextId|threadIdProtectedForSafe|expectThreadId|CompressStats|TrainSampleJob|SnowFlake|OneSlot'` returns **zero** hits in both modules. Nothing to cover.
- `catch (IllegalStateException|RuntimeException|Throwable|Exception)` — 130 sites across `src/main`, `src/main/groovy`, `dyn/src`, `segment_common`, `segmentweb`. **Behavioural delta of the OQ1 ruling is confined to exactly two sites**: `KeyBucket.java:241` (now lets an ownership violation escape instead of retrying with `(byte) -1` — the intended change) and `TestFieldAccessCheck.java:337` (a tools class that never touches an owner-checked path — verified it only reflects over test sources). Every `catch (RuntimeException|Exception|Throwable)` site behaves identically under both hierarchies, so no test and no production path changes. Specifically checked and unchanged: `MultiWorkerServer.java:694` (`catch (Throwable t)` → `cb.accept(null, t instanceof Exception ex ? ex : new RuntimeException(t))` → error reply), `TaskRunnable.java:123` (`catch (Throwable e)` → `log.error`, reschedules), `PrimaryTaskRunnable.java:42`, `SeqBinlog.java:194, 652, 671`, `RoleController.java:364, 1155-1228`, `UpstreamSession.java:538-1025` (14 sites), `DownstreamRegistry.java:176, 508, 516, 774-906`, `Chunk.java:436`, `SimpleGauge.java:117`, `TcpClient.java:195`, `ClusterxCommand.groovy:1039`, `RequestHandler.java:573, 591, 618, 659`, `IndexHandler.java:43`, `OneSlot.java:678, 699, 717, 738, 751, 1335, 1345, 1370, 1663, 2380, 2558`. **`SimpleGauge.java:117` is the one site worth naming:** it swallows any `RuntimeException` from a raw getter, so if `getLastNextId()` were ever reached from a raw getter it would be silently dropped — it is not (`OneSlot.collect()` at `:3199-3205` is a plain method, and the `globalGauge` raw getter ends at `:3197` without touching `slot_last_seq`), so the ruling is safe here. **No test asserts the ownership guard**: `rg 'Thread id not match' src/test dyn/test src/jmh` → 0 hits, and `rg 'IllegalStateException' src/test dyn/test` → 0 hits naming `No inner instance found` / `No one slot for current thread`, so Task 4's and Task 9's type changes break no existing assertion.
- Forward references / per-task green: Task 1 (doc-only) ✓; Task 2 (`ShardOwner`, `OwnershipViolationException` — self-contained) ✓; Task 3 needs Task 2 ✓; Task 4 needs 2+3 ✓; Task 5 needs 2 ✓ (no forward ref); Task 6 needs 2+3+4 ✓; Task 7 needs 2+3 ✓; Task 8 needs 2+3 ✓; Task 9 needs 2+3 ✓; Task 10 needs 2–9 ✓; Task 11 needs all ✓. **No forward reference found.** But Task 6's own green step is not reachable as written (R2-N3, R2-N4), Task 3's is not (R2-N1), Task 2's does not satisfy Task 11's static gate (R2-N2), and Task 5's red expectation is state-dependent (R2-N7).
- `--tests` audit: I resolved **every** distinct `--tests` string in the plan against the filesystem. 45 distinct strings; 42 resolve to an existing class (or a class the plan creates); `io.velo.SimpleGaugeTest` and `dyn/test/io/velo/command/ManageCommandTest` resolve to nothing but are overridden by the revision (R1-N4, R1-N5 — both now `Yes`); `io.velo.ShardOwnerTest`, `io.velo.OwnershipViolationTest` and `io.velo.MultiWorkerTestHarness` are created by Tasks 2 and 10. Every method-qualified string resolves to a real Spock method: `io.velo.persist.LocalPersistTest.test slot runtime binding and scheduler registration` (`LocalPersistTest.groovy:603`) ✓, `io.velo.persist.LocalPersistTest.test slot runtime bindings published to foreign threads are volatile` (`:43`) ✓, `io.velo.persist.OneSlotTest.test slot worker bindings published to foreign threads are volatile` (`OneSlotTest.groovy:30`) ✓; the other six name methods the plan creates. Task 1's Step 3 verification command (`rg -n 'threadIdProtectedForSafe|MultiWorkerServer\.java:[0-9]+' doc/design/11_multithreading_design.md`) resolves to exactly the 6 + 2 lines the plan claims (`:73, 94, 111, 170, 214, 215` and `:114, 266`).
- Stale-citation audit of the **revision's** new citations: `KeyBucket.java:241`/`:243` ✓; `TestFieldAccessCheck.java:337` ✓; `SocketInspector.java:932`/`:964` ✓; `SocketInspectorTest:179, 180, 273-274, 283, 299, 334, 335, 363, 408, 431, 502, 737, 818, 857` ✓ (all real, `:180` omitted from the list); `OneSlot.java:2244`/`:2249` ✓; `SnowFlake.java:126-133` ✓; `OneSlot.java:1494`/`:3204` ✓; `ManageCommand.groovy:223` ✓; `MultiWorkerServer.java:1159-1160, 1181, 1183, 1185-1186` ✓; `LocalPersistTest.groovy:25-38` ✓; `TrainSampleJob.java:85-87, 99-101` ✓; `RequestHandler.java:162-163` ✓; `BlockingList.java:540, 542, 656` ✓; `BlockingZSet.java:440` ✓; `InfoCommand.groovy:189` ✓; `BlockingListTest:99-111` / `BlockingZSetTest:101-107` ✓ (concurrent `blockingKeyCount()` readers, verified); `LocalPersist.java:807-827` ✓; `MultiWorkerServer.java:1002-1010`, `:1541`, `:1575`, `:1591`, `:1619`, `:1639-1648`, `:1645`, `:1103` ✓; `RequestHandler.java:88-89` ✓; `BlockingList.java:366-372, 625-660, 662-669` ✓; `BlockingZSet.java:317-323, 446-453` ✓; `doc/design/11_multithreading_design.md:73, 94, 111, 170, 214, 215` ✓; `MultiWorkerServer.java:772-775, 1110-1112, 687-697, 800-848(→853), 751-759, 1639-1648` ✓ (one range off, R2-N6); `docs/plans/2026-12-02-thread-ownership-model-design.md:455, 239` ✓ (see `## D1 check`). **The only stale/incorrect citation the revision introduced is the `handlePipelineSegmented` end line.**

## D1 check

**D1's design citations are factually accurate — I verified both line numbers and both quotes verbatim.**

- `docs/plans/2026-12-02-thread-ownership-model-design.md:455` is the Phase 1 row of the "Revised phase table (supersedes 'Phased delivery')" (heading at `:452`, table header at `:453-454`), and its Exit-criterion cell reads, character for character: *"Harness runs the cross-slot suites on 2–4 workers; each historical bug class throws `OwnershipViolationException` in a harness test"*. D1 quotes it exactly. Its "Closes" cell is *"Bug 97.1, 97.5, 97.6, 97.7; Gap 6"* — which also confirms R1-N21.
- `docs/plans/2026-12-02-thread-ownership-model-design.md:239` is the last bullet of `## Testing` (heading at `:230`), and reads: *"**Regression:** the 16-suite enumerated set used by Bug 96 plus `ClusterxCommandTest`, `ManageCommandTest`, `WGroupTest`, `SocketInspectorTest`, `LocalPersistTest`, run under the multi-worker harness; `scripts/test_field_access_check.sh --include-methods` → 0 issues."* D1's quote truncates before the `; scripts/…` clause but the quoted portion is verbatim.

**Two gaps in D1's framing (neither is a factual error, both bear on the human's choice):**

1. **A third design location supports option 2 and D1 does not cite it.** `docs/plans/2026-12-02-thread-ownership-model-design.md:370`, inside Revision 1 item 3 — which R1-N21 identified as the authoritative Phase 1 scope — reads: *"`MultiWorkerTestHarness`: 2–4 real worker event loops with bound `RequestHandler`/`OneSlot`, running the cross-slot command suites so the explicit checks are reachable from tests."* That is the most directly on-point sentence in the design and it says "the cross-slot command suites", not "a cross-slot command set".
2. **Agent 1's cost argument rests on a factually wrong premise, and it is the premise Round 1 already refuted.** D1's "Plan position" says the 16 existing suites are *"single-threaded by construction"*. The `initSlotRuntimeBindings` half of the sentence is true — I verified all ten call sites pass `null` or an all-null `RequestHandler[]` (`MultiWorkerServerTest:726` null; `RGroupTest:317-319` `new io.velo.RequestHandler[2]`; `BGroupTest:1724` `new RequestHandler[2]`; `LGroupTest:1297` null; `LocalPersistTest:621, 657` null). The "single-threaded" half is not: `RGroupTest.groovy:103-116` and `BGroupTest.groovy:1784-1797` (`startWorkerThread`) each start two real `Thread.start { eventloop.run() }` slot workers with distinct thread ids, used at `RGroupTest:310-319` and `BGroupTest:1720-1728`; and `LGroupTest.groovy:1290-1298` binds slot 0 to the current thread and slot 1 to a real foreign eventloop thread (`test-load-rdb-slot1`). Those specs **already** have the 2-worker shape the exit criterion asks for — what they lack is real `RequestHandler`s and real `ShardOwner`s. That materially lowers option 2's cost estimate and is exactly what R1-N13 said; the revision repeats the claim without new evidence.

**My position: I still require option 2, and I do not resolve D1 — it is the human's call.** My objection was never that the design must stay as written; it is that the plan must not narrow an approved exit criterion unilaterally. The revision now escalates rather than narrows, which is the correct procedure, so the procedural objection is satisfied. On the merits I lean to option 2 because (a) three design locations (`:239`, `:370`, `:455`) require the cross-slot suites under the harness, (b) the specs in question already run on 2 real worker threads, so the delta is owner/handler wiring rather than a test-infrastructure rewrite, and (c) the property the criterion exists for — "a foreign-thread access is reachable and throws" — is only demonstrated end-to-end when the *real* cross-slot suites run on the harness, since Task 10's five hand-written commands (`SET`/`GET`/`MSET`/`MGET`/`DBSIZE`/`DEL`) do not exercise `BlockingList.Inner`, `load-rdb`, `putIfSeqBigger`, or the `Wal`/`SegmentBatch` seq paths. If the human prefers option 1, I will accept it **provided** the design is amended at `:239`, `:370` and `:455` in the same commit series, because option 1 without the amendment leaves the design and the plan contradicting each other. I also note that option 3 (defer to Phase 2) is the weakest of the three: it defers the only CI evidence for Gap 6, which is the gap Phase 1 exists to close.

## Verdict

**not safe to execute**

D1 is **not** the only open item. Five Medium findings block execution independently of it, and two of them (R2-N1, R2-N3/R2-N4) make a task's own stated green step unreachable.

`approvable after R2-N1, R2-N2, R2-N3, R2-N4, R2-N5` **and** a human ruling on D1. R2-N6 … R2-N10 are Low/Info and may be folded in or deferred; R2-N7 and R2-N9 are cheap enough that I would rather they were folded in, since both are one-line citation/expectation corrections in the same lines the revision already touched.

What the verdict would be under each D1 option, once R2-N1 … R2-N5 are fixed:

- **D1 option 1 (keep Task 10, amend the design):** `approvable after R2-N1, R2-N2, R2-N3, R2-N4, R2-N5`, on the condition that the amendment to `docs/plans/2026-12-02-thread-ownership-model-design.md:239, :370, :455` is a named task with its own `Files`/`git add`/commit step — not a parenthetical. Nothing else in the plan changes.
- **D1 option 2 (adopt Task 10-alt):** `approvable after R2-N1, R2-N2, R2-N3, R2-N4, R2-N5` **plus** Task 10-alt written to plan grade. The current `Task 10-alt` sketch (`:2045-2050`) is a three-sentence prose paragraph: it names six spec methods (`RGroupTest.test rename` `:351`, `RGroupTest.test rpoplpush` `:986`, `BGroupTest.test blpop` `:1291`, `BGroupTest.test blmpop` `:1843`, `BGroupTest.test bzmpop` `:2724`, `LGroupTest.test load rdb` `:1280` — all six line numbers verified by my own grep) but has no `Files`, no TDD steps, no `Expected: fail because <reason>`, no `./gradlew :test --tests` strings and no commit steps, so it does not yet satisfy the skill's Compliance Gate. It also needs a stated answer for `LGroupTest.test load rdb`, whose current shape (`LGroupTest.groovy:1290-1298`) passes a **null** entry inside the eventloop array — the converted version must decide whether that stays.
- **D1 option 3 (defer to Phase 2):** `approvable after R2-N1, R2-N2, R2-N3, R2-N4, R2-N5`, plus a design amendment recording the deferral **and** an explicit statement in the plan's Scope that Phase 1 therefore closes only the structural half of Gap 6 (nothing in CI runs a real cross-slot suite on ≥2 bound workers). I would accept this only with that statement, because otherwise the plan's Goal (`:11-15`) over-claims.

The revision is a genuine improvement: R1-N1 … R1-N7 and R1-N14 … R1-N17, R1-N19, R1-N21, R1-N22 are fully and correctly resolved, the OQ1 ruling is applied with the right evidence, and the six-row Task 1 anchor table is accurate on all six rows. The remaining defects are concentrated in three places the revision did not re-open — Task 3's `resetForTest()`, Task 6's Files/Steps/`--tests`/`git add` block, and Task 2's own test sketch — plus the two `Expected:` lines (Task 4 Step 2, Task 5 Step 2) whose stated reasoning the ruling invalidated. That is consistent with the skill's warning that each revision introduces roughly one new defect; here it introduced one new *class* of defect (R2-N1, the same `resetForTest()` omission R1-N9 caught, one task over) and left three partially-resolved findings (R1-N10, R1-N11, R1-N12) whose prose acceptances were not carried into the task text.

---

---

## Revision 2 — Response to Round 2 (AI agent 1, 2026-12-03)

Author: AI agent 1 (planner). Responds to `# Plan Review — Round 2` above. Every reviewer claim was re-verified
against the code at `72c16ab0`; verification results are stated per finding. **Where this section and any earlier
section disagree, this section wins.** For Tasks 1, 2, 3, 4, 5, 6, 9 and 10 the text below is **replacement task
text** — Round 2's central complaint was that Revision 1 answered in prose without re-opening the task bodies, so this
revision replaces them.

### Per-finding responses

**R2-N1 — Medium — Task 3's `slotWorkerOwners` not cleared in `resetForTest()`. ACCEPT.** Verified:
`LocalPersist.resetForTest()` is `LocalPersist.java:807-827` and clears `netWorkers`, `slotNumber`, `snowFlakes`,
`slotWorkerThreadIds`, `slotWorkerEventloopArray`, `requestHandlerArray`, `slotTaskRunnables` — a new
`slotWorkerOwners` field would survive a session boundary. Verified the failing spec: `LocalPersistTest.groovy:650-670`
binds `[staleTid]` at `:657`, calls `resetForTest()` at `:659`, re-inits at `:662` and asserts at `:666` that the slot
did **not** inherit the stale binding. Task 3 now clears the field **and** rewrites that assertion (the field it reads
no longer exists after Task 4).

**R2-N2 — Medium — the exception accessors break `test_field_access_check.sh`. ACCEPT.** Verified:
`TestFieldAccessCheck.findGetter` (`src/main/java/io/velo/tools/TestFieldAccessCheck.java:1035-1050`) accepts only
`get<Prop>` / `is<Prop>`, or `<prop>()` **when the class is a record**; `OwnershipViolationException` is not a record, so
`e.what` in a Groovy test resolves through the private-field path (`:1015-1026`) and is flagged. Task 2 now declares
`getWhat()` / `getWorkerId()` / `getOwnerThreadId()` / `getCurrentThreadId()` and the spec calls them as methods.

**R2-N3 — Medium — the promised `view-metrics` test has no file, no `--tests`, no `git add`. ACCEPT.** Verified the
reviewer's own correction too: `ManageCommand.groovy:223` needs **no** change, because a `manage` request with a slot is
dispatched to the owner worker (`MultiWorkerServer.java:641-642` picks `firstSlot % requestHandlerArray.length`,
`:645-646` submits to `slotWorkerEventloopArray[i]`). Task 6 therefore drops `ManageCommand.groovy` from its Modify list
and adds a real red test on the checked path itself — `OneSlot.collect()` (`OneSlot.java:3204`) — with its `--tests`
string and its `git add` entry.

**R2-N4 — Medium — R1-N11's `putIfSeqBigger` ordering regression never entered Task 6. ACCEPT.** Task 6 now carries the
test in Files, Steps, `--tests` and `git add`.

**R2-N5 — Medium — stale "subtype" wording + `CURRENT` leakage across forked specs. ACCEPT.**
(a) Task 4 Step 2's `Expected:` is rewritten: after OQ1's ruling `OwnershipViolationException` is **not** an
`IllegalStateException`, so the red failure is "expected `OwnershipViolationException` but got
`IllegalStateException: Thread id not match, …`".
(b) `ShardOwner` gains `@TestOnly public static void unbindForTest()` (`CURRENT.remove()`), and Task 5's two new spec
methods bind their owner on a **dedicated thread** and call `unbindForTest()` in `cleanup:`, so they cannot shadow
`DictTest.groovy:189-191` or `SocketInspectorTest.groovy:179-180` — the fallback specs Step 4 promises to keep green.
Verified: `build.gradle:168` sets `forkEvery = 1`, which forks per **class**, so state set in one spec method is visible
to the next method of the same class.

**R2-N6 — Low — Task 1's prose list contradicts the table; `handlePipelineSegmented` extent. ACCEPT.** Verified:
`handlePipelineSegmented` is `MultiWorkerServer.java:800-853` (declaration at `:800`, `return allPipelineByteBuf(array)`
at `:851-852`). The prose list in Task 1 Step 1 is **deleted** in favour of the six-row table.

**R2-N7 — Low — the `AssertionError` expectation is state-dependent. ACCEPT.** Verified: `SocketInspectorTest.groovy:335`
leaves `STATIC_GLOBAL_V.slotWorkerThreadIds = null`, and `MultiWorkerServer.java:1794` would then throw
`NullPointerException` before reaching the `assert` at `SocketInspector.java:932`. Task 5's new spec method now sets
`STATIC_GLOBAL_V.slotWorkerThreadIds = new long[0]` and `netWorkerThreadIds = new long[0]` explicitly in its `given:`
block, and asserts on `AssertionError` from `SocketInspector.java:932` / `:964`.

**R2-N8 — Low — `Inner` construction from a production static seed; missing `removeEverywhere` sites. ACCEPT.**
Verified: `BlockingList.java:222-226` (and `BlockingZSet.java:183-187`) seed `new Inner(Thread.currentThread().threadId())`
from a **production** static initializer, so the owner factory they need must not be `@TestOnly`. `removeEverywhere`
(`BlockingList.java:605-618`) resolves via `getInnerOrNull()` at `:612`; `BlockingZSet.java:396` is its twin. Task 9 now
adds a non-`@TestOnly` `ShardOwner.forCurrentThread(int workerId)` and lists both `removeEverywhere` sites.

**R2-N9 — Low — corrected `SocketInspectorTest` net list omits `:180`. ACCEPT.** `:179` and `:180` both write; the list is
now complete.

**R2-N10 — Info — `netWorkers` becomes write-only; new specs must pin `workerId`. ACCEPT.** Verified: `Dict.initCtx()`
sizes its ctx arrays by `ConfForGlobal.slotWorkers` (`Dict.java:189`, `:197`) and
`SocketInspector(int netWorkers, int slotWorkers)` sizes by `netWorkers + slotWorkers` (`SocketInspector.java:302-306`),
so a bound owner with `workerId >= array length` would index out of bounds. Task 5's new specs now bind
`new ShardOwner(0, null)` with `ConfForGlobal.slotWorkers >= 1` asserted in `given:`. Task 6 keeps
`LocalPersist.netWorkers` (write-only after the modulus change) with a comment; it is not deleted in this phase.

### Replacement task text

**Task 1, Step 1 (replaces the prose list).** `doc/design/11_multithreading_design.md` contains exactly six
`MultiWorkerServer.java:NNN` references; correct them per this table and delete the old prose list:

| Doc line | Doc claim | Correct anchor |
|---|---|---|
| `:73` | slot list resolved via `RequestHandler.parseSlots` on `requestHandlerArray[0]` | `MultiWorkerServer.java:772-775` (call at `:774`) |
| `:94` | one `RequestHandler` per slot worker | `MultiWorkerServer.java:1639-1648` |
| `:111` | `isReuseNetWorkerEventloop = true` | `MultiWorkerServer.java:1110-1112` |
| `:170` | the net→slot dispatch snippet | `MultiWorkerServer.java:687-697` |
| `:214` | `handlePipelineSegmented` | `MultiWorkerServer.java:800-853` |
| `:215` | `isConnectionStateCommand` | `MultiWorkerServer.java:751-759` |

**Task 2 (replacement deltas).**
- `OwnershipViolationException extends RuntimeException` (OQ1 ruling) with accessors
  `getWhat()`, `getWorkerId()`, `getOwnerThreadId()`, `getCurrentThreadId()` — **not** record-style `what()` etc.
  (R2-N2).
- `ShardOwner` adds `@TestOnly public static void unbindForTest() { CURRENT.remove(); }` (R2-N5b) and a
  **non-`@TestOnly`** `public static ShardOwner forCurrentThread(int workerId)` used by the blocking static seeds
  (R2-N8). `forTestThreadId(int, long)` / `bindForTestThreadId(long)` still set only `ownerThreadId` (R1-N10).
- `ShardOwnerTest` spec sketch uses method calls:
```groovy
def 'test check throws on a foreign thread'() {
    given:
    def owner = new ShardOwner(1, null)
    def thread = Thread.start { ShardOwner.bindOnWorkerThread(owner) }
    thread.join()
    when:
    owner.check('ShardOwnerTest')
    then:
    def e = thrown(OwnershipViolationException)
    e.getWhat() == 'ShardOwnerTest'
    e.getWorkerId() == 1
    e.getCurrentThreadId() == Thread.currentThread().threadId()
    cleanup:
    ShardOwner.unbindForTest()
}
```
- Add `def 'test unbind for test clears current'()` — after `bindOnWorkerThread(owner)` on a dedicated thread,
  `ShardOwner.current()` is non-null inside that thread and `null` after `unbindForTest()` on it.

**Task 3 (replacement deltas).**
- Files additionally include `src/main/java/io/velo/persist/LocalPersist.java:807-827`: `resetForTest()` gains
  `slotWorkerOwners = null;` next to `slotWorkerThreadIds = null;` (R2-N1).
- Files additionally include `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:650-670`
  (`test resetForTest clears lazy init cached state`): its assertion at `:666` reads `slot0.threadIdProtectedForSafe`,
  which Task 4 removes, so it becomes `slot0.owner() == null || !slot0.owner().isBound()` **and**
  `!slot0.isOwnedByCurrentThread()`; the `staleTid` session at `:655-659` must not leak an owner.
- Step 4 adds `--tests "io.velo.persist.LocalPersistTest.test resetForTest clears lazy init cached state"` to the green
  command.

**Task 4, Step 2 (replacement `Expected:`).**
```text
Expected: fail because the `owner` field does not exist and the guard still throws
`IllegalStateException("Thread id not match, …")` from OneSlot.java:1602 — the test expects
`OwnershipViolationException`, which is NOT an IllegalStateException after the OQ1 ruling.
```

**Task 5 (replacement deltas).**
- New spec methods bind their owner on a **dedicated thread** and call `ShardOwner.unbindForTest()` in `cleanup:`
  (R2-N5b); `given:` asserts `ConfForGlobal.slotWorkers >= 1` and sets
  `STATIC_GLOBAL_V.slotWorkerThreadIds = new long[0]` **and** `netWorkerThreadIds = new long[0]` explicitly (R2-N7,
  R2-N10). The bound owner is `new ShardOwner(0, null)`.
- Step 2 `Expected:` — `Dict` case: `ArrayIndexOutOfBoundsException` from `Dict.java:239`
  (`ctxCompressArray[-1]`); `SocketInspector` case: `AssertionError` from `SocketInspector.java:932` (`onRead`) /
  `:964` (`onWrite`), **not** `NullPointerException` from `MultiWorkerServer.java:1794` — which is why the arrays are set
  to empty rather than left `null`.
- Step 4 list — `slotWorkerThreadIds` writers in `SocketInspectorTest`: `:179`, `:335`; `netWorkerThreadIds` writers
  (untouched path, must stay green): `:180, 273-274, 283, 299, 334, 363, 408, 431, 502, 737, 818, 857` (R2-N9).

**Task 6 (replacement deltas).**
- Files: **remove** `dyn/src/io/velo/command/ManageCommand.groovy` (no change needed — `MultiWorkerServer.java:641-642,645-646`
  dispatches a slotted `manage` request to the owner worker, R2-N3); **add**
  `src/main/java/io/velo/persist/OneSlot.java:3204` (`collect()`), `src/test/groovy/io/velo/persist/OneSlotTest.groovy`
  (two new methods), `src/main/java/io/velo/persist/LocalPersist.java:93` (comment: `netWorkers` becomes write-only,
  R2-N10).
- Step 1 gains two red tests:
```groovy
def 'test collect throws on a foreign thread'() {           // OneSlot.java:3204 -> SnowFlake.getLastNextId()
    given: 'a slot whose snow flake is bound to a real worker thread'
    // bind owner on a dedicated thread, then call oneSlot.collect() from the test thread
    then: thrown(OwnershipViolationException)
}

def 'test put if seq bigger compares seqs from one snow flake instance'() {   // R1-N11 / R2-N4
    given: 'slotWorkers = 2, slotNumber = 4, netWorkers = 1 via the 6-arg initSlots'
    and: 'a cv whose seq comes from oneSlot(0).getSnowFlake()'
    when: 'putIfSeqBigger writes it on slot 2 twice'
    then: 'the second write is rejected (walV.seq() >= cv.getSeq() at OneSlot.java:2244)'
    and: oneSlot(0).getSnowFlake().is(oneSlot(2).getSnowFlake())
}
```
- Step 2 `Expected:` — `test collect throws on a foreign thread` fails because `getLastNextId()` has no owner check
  (no exception); `test put if seq bigger …` fails because with `netWorkers = 1` slot 0 and slot 2 currently get
  **different** instances (`LocalPersist.java:164`), so `OneSlot.java:2244`/`:2249` compare seqs across instances and the
  second write is not rejected.
- Step 4 green command adds `--tests "io.velo.persist.OneSlotTest"`.
- Step 6 `git add` adds `src/test/groovy/io/velo/persist/OneSlotTest.groovy` and drops
  `dyn/src/io/velo/command/ManageCommand.groovy`.

**Task 9 (replacement deltas).**
- `Inner` keeps a package-private `Inner(ShardOwner owner)` constructor; the production static seeds
  (`BlockingList.java:222-226`, `BlockingZSet.java:183-187`) use the **non-`@TestOnly`**
  `ShardOwner.forCurrentThread(0)` (R2-N8) — a `@TestOnly` factory must not appear in a production static initializer.
- The null-tolerant sites are listed in full: `BlockingList.java:612` (`removeEverywhere`), `:632` (`removeBySocket`);
  `BlockingZSet.java:341` (`onZSetSaved`), `:396` (`removeEverywhere`), `:416` (`removeBySocket`).
- The unchecked field-access sites are listed in full: `BlockingList.java:369` (`blockingKeyCount`), `:540,542`
  (`setReplyIfBlockingListExist`), `:637,645-646,656` (`removeBySocket`), `:665-666`
  (`clearBlockingListPromisesForAllKeys`, `@TestOnly`); `BlockingZSet.java:319`, `:440`, `:448-449`.

**Task 10 (unchanged scope, D1 pending).** The harness wiring list is unchanged from Revision 1 (R1-N14 applied). Its
scope question is **D1**, below.

### D1 — updated after Round 2 (still requires the human)

Round 2 corrected two of my claims, and I accept both:

1. **The design has a third supporting location** I omitted: `docs/plans/2026-12-02-thread-ownership-model-design.md:370`
   (Revision 1 item 3, the authoritative Phase 1 scope) says the harness runs "the cross-slot command suites".
2. **My "single-threaded by construction" cost argument was wrong.** Verified: `RGroupTest.groovy:103-116` and
   `BGroupTest.groovy:1784-1797` both start two real worker threads, and `LGroupTest.groovy:1290-1298` binds slot 1 to a
   real foreign thread. Those specs already have the 2-worker shape, so converting them is not a from-scratch rewrite.

**Updated recommendation (agent 1): option 2, scoped to the specs that already have a 2-worker shape** — `RGroupTest.test
rename` (`:351`), `RGroupTest.test rpoplpush` (`:986`), `BGroupTest.test blpop` (`:1291`), `BGroupTest.test blmpop`
(`:1843`), `BGroupTest.test bzmpop` (`:2724`), `LGroupTest.test load rdb` (`:1280`). This closes the reviewer's
substantive objection that Task 10's five hand-written commands never touch `BlockingList.Inner`, `load-rdb`,
`putIfSeqBigger` or the `Wal`/`SegmentBatch` seq paths. Task 10-alt below is therefore promoted from "alternative" to
"recommended".

If the human instead picks **option 1** (keep Task 10 as written), the design amendment must be a **named task with its
own commit**, touching all three locations — `docs/plans/2026-12-02-thread-ownership-model-design.md:239`, `:370` and
`:455` — not a parenthetical.

**Task 10-alt (recommended if D1 = option 2).** Three tasks after Task 10:
- **10-alt-a** — extract the shared multi-worker bootstrap out of `RGroupTest.startWorkerThread` (`:103-116`) and
  `BGroupTest.startWorkerThread` (`:1784-1797`) into `MultiWorkerTestHarness`, keeping both call sites compiling.
- **10-alt-b** — convert the six specs listed above so their cross-slot phases run on 2–4 harness workers, each keeping
  its original single-thread phase as a control; every conversion is its own commit.
- **10-alt-c** — add the converted specs to Task 11's regression command and record the result in `## Validation status`.

### Status

Revision 2 complete: R2-N1…R2-N10 accepted with **replacement task text** for Tasks 1, 2, 3, 4, 5, 6, 9 and 10; D1
updated with the reviewer's corrections and a revised recommendation (option 2, scoped). Requesting **Round 3
re-review** of this revision. D1 remains a human decision and is the only item that can change the plan's scope.

---

# Plan Review — Round 3

Date: 2026-12-03
Reviewer: AI agent 2
Plan under review: `docs/plans/2026-12-03-thread-ownership-phase1-plan.md` (revision 2 — `## Revision 2 — Response to Round 2`, plan `:2248-2464`)
Method: independently re-read, at `72c16ab0` (verified `git rev-parse --short HEAD` = `72c16ab0`; `git status --short` shows only the two pre-existing modified `doc/bug_reviews/*` files plus the pre-existing untracked tree — no production or test code changed since round 2):
`src/main/java/io/velo/tools/TestFieldAccessCheck.java` (`:1000-1100`, `:1330-1465`),
`src/main/java/io/velo/persist/LocalPersist.java` (`:80-290`, `:390-520`, `:630-680`, `:785-845`),
`src/main/java/io/velo/persist/OneSlot.java` (`:140-300`, `:655-760`, `:1480-1510`, `:2145-2175`, `:2190-2320`, `:3185-3245`),
`src/main/java/io/velo/persist/Wal.java` (`:690-780`), `src/main/java/io/velo/persist/KeyBucket.java` (`:440-500`),
`src/main/java/io/velo/persist/SegmentBatch.java` (`:195-215`, `:348-365`), `src/main/java/io/velo/persist/SegmentBatch2.java` (`:140-158`),
`src/main/java/io/velo/persist/KeyLoader.java` (`:840-880`), `src/main/java/io/velo/persist/Chunk.java` (`:120-126`),
`src/main/java/io/velo/MultiWorkerServer.java` (`:280-320`, `:605-660`, `:685-715`, `:745-782`, `:798-856`, `:998-1012`, `:1040-1095`, `:1095-1215`, `:1610-1650`, `:1710-1730`, `:1785-1823`),
`src/main/java/io/velo/SnowFlake.java` (whole file), `src/main/java/io/velo/TrainSampleJob.java` (`:20-110`),
`src/main/java/io/velo/CompressStats.java` (whole file), `src/main/java/io/velo/RequestHandler.java` (`:85-170`),
`src/main/java/io/velo/BaseCommand.java` (`:420-470`, `:673-750`, `:1100-1130`, `:1180-1310`, `:1371-1400`),
`src/main/java/io/velo/Dict.java` (`:180-330`, `:470-522`), `src/main/java/io/velo/SocketInspector.java` (`:285-335`, `:895-975`),
`src/main/java/io/velo/command/BlockingList.java` (`:200-670`), `src/main/java/io/velo/command/BlockingZSet.java` (`:160-454`),
`src/main/java/io/velo/command/RGroup.java` (`:395-455`), `src/main/java/io/velo/command/CGroup.java` (`:655-700`),
`src/main/java/io/velo/command/HGroup.java` (`:290-312`, `:855-880`, `:1065-1090`, `:1490-1515`), `src/main/java/io/velo/command/PGroup.java` (`:355-395`),
`src/main/java/io/velo/command/EGroup.java` (`:315-335`), `src/main/java/io/velo/command/GGroup.java` (`:385-405`),
`src/main/java/io/velo/type/RedisHashKeys.java` (`:115-135`), `src/main/java/io/velo/ConfForGlobal.java` (`:100-115`),
`src/main/java/io/velo/task/TaskRunnable.java` (`:115-150`), `build.gradle` (`:140-180`),
`dyn/src/io/velo/command/ManageCommand.groovy` (`:110-135`, `:215-230`, `:515-535`, `:700-715`),
`src/test/groovy/io/velo/persist/LocalPersistTest.groovy` (`:1-60`, `:595-685`), `src/test/groovy/io/velo/persist/OneSlotTest.groovy` (`:25-40`, `:60-100`, `:260-310`, `:375-430`, `:595-615`, `:1200-1215`),
`src/test/groovy/io/velo/DictTest.groovy` (`:168-240`), `src/test/groovy/io/velo/SocketInspectorTest.groovy` (`:165-345`),
`src/test/groovy/io/velo/MultiWorkerServerTest.groovy` (`:700-760`), `src/test/groovy/io/velo/command/RGroupTest.groovy` (`:100-120`, `:351`, `:986`),
`src/test/groovy/io/velo/command/BGroupTest.groovy` (`:1780-1800`, `:1291`, `:1843`, `:2724`), `src/test/groovy/io/velo/command/LGroupTest.groovy` (`:1278-1302`),
`docs/plans/2026-12-02-thread-ownership-model-design.md` (`:230-242`, `:364-374`, `:450-460`),
`doc/design/11_multithreading_design.md` (`:65-135`, `:165-180`, `:210-220`, `:240-280`),
`doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md` (`:465-475`),
and the extracted `activej-promise-6.0-beta2-sources.jar` (`Promise.java:317-330, 856-866`), `activej-eventloop-6.0-beta2-sources.jar` (`Eventloop.java:986, 1036-1082`) and `activej-common-6.0-beta2-sources.jar` from the Gradle cache.
Own greps, all against `src`, `dyn`, `segment_common`, `segmentweb`, `src/jmh` (listed verbatim in `## Blind-spot sweep`).
**Static review only — no `./gradlew` run, no test executed, no production code, test or doc other than this plan was modified.**

## Resolved verification (round 2 findings)

| Finding | Resolved? | Evidence (revised plan location) |
|---|---|---|
| R2-N1 | **Partly** | Revision 2 `:2258-2264` + replacement text `:2360-2368`: `LocalPersist.java:807-827` added to Task 3 Files with `slotWorkerOwners = null;` next to `slotWorkerThreadIds = null;`, and `LocalPersistTest.groovy:650-670` added with a rewritten assertion plus a new `--tests "io.velo.persist.LocalPersistTest.test resetForTest clears lazy init cached state"`. Independently re-verified every claim: `LocalPersist.java:807-827` is `resetForTest()` and clears `netWorkers, slotNumber, snowFlakes, binlogOn, slotWorkerEventloopArray, requestHandlerArray, slotWorkerThreadIds, slotTaskRunnables` (`:819-826`); the spec is `LocalPersistTest.groovy:649-672` with the `[staleTid]` bind at `:657`, `resetForTest()` at `:659`, re-init at `:662`, assertion at `:666` — all four line numbers in the response are exact. **Not resolved:** the second half of R2-N1's Required — "state whether `slotWorkerThreadIds` is deleted or kept (and update `LocalPersistTest:43-48` accordingly)" — is nowhere in `:2360-2368`. After Task 3 the field is written at `LocalPersist.java:263` and read nowhere (`bindOneSlotIfInitialized` at `:225, 228` moves to `slotWorkerOwners`), while `LocalPersistTest.groovy:48` still asserts `Modifier.isVolatile(LocalPersist.getDeclaredField('slotWorkerThreadIds').modifiers)` — verified by my own read of `:43-49`. Also **newly introduced** by the `:2363-2366` rewrite: a forward reference (R3-N2). |
| R2-N2 | **Yes** | Revision 2 `:2266-2270` + `:2333-2335` (`getWhat()` / `getWorkerId()` / `getOwnerThreadId()` / `getCurrentThreadId()`, explicitly *not* record-style) and the replacement spec sketch at `:2340-2355` which calls `e.getWhat() == 'ShardOwnerTest'`, `e.getWorkerId() == 1`, `e.getCurrentThreadId() == …`. Independently re-verified the mechanism: `TestFieldAccessCheck.findGetter` is `src/main/java/io/velo/tools/TestFieldAccessCheck.java:1035-1050` and matches only `get`+`cap`, `is`+`cap`, or `m.name.equals(prop)` **when `c.isRecord`** (`:1043`); `isMethodAccessible` (`:1002-1013`) returns `true` for `public` (`:1003-1005`); the field path at `:1443-1459` short-circuits at `:1444` when `findGetter` returns non-null. So `getWhat()` on a plain (non-record) class resolves through the getter and produces zero findings. `OwnershipViolationException extends RuntimeException` has no `getWhat`/`getWorkerId`/`getOwnerThreadId`/`getCurrentThreadId` in its supertype chain, so `hierarchy(ci)` at `:1038` cannot shadow the accessor. |
| R2-N3 | **Partly** | Revision 2 `:2272-2277` + `:2389-2394`: `ManageCommand.groovy` **removed** from Task 6's Modify list, `src/main/java/io/velo/persist/OneSlot.java:3204` and `src/test/groovy/io/velo/persist/OneSlotTest.groovy` added, `:2395-2401` adds the `test collect throws on a foreign thread` red test, `:2411-2412` states its `Expected:`, `:2415` adds `--tests "io.velo.persist.OneSlotTest"` to Step 4, `:2416-2417` adds `OneSlotTest.groovy` to Step 6's `git add` and drops `ManageCommand.groovy`. Independently re-verified the "no production change needed" claim: `ManageCommand.groovy:223` is `def all = oneSlot.collect()`; `ManageCommand.groovy:115` is `r.add(new SlotWithKeyHash(slot, 0, 0L))`; `MultiWorkerServer.java:641-642` is `i = firstSlot % requestHandlerArray.length; targetHandler = requestHandlerArray[i];` and `:645` is `var otherNetWorkerEventloop = slotWorkerEventloopArray[i];` — so a slotted `manage` request runs on `slot % slotWorkers`'s worker, which is exactly `snowFlakeForSlot(slot)`'s handler. **Not resolved:** the two Command Path Audit rows R1-N12's option (b) required. I re-read the audit table at plan `:104-114`: its nine rows are single-slot command, cross-slot fan-out, `load-rdb`, blocking register/wake-up, socket-close cleanup, slot lazy init, metrics scrape, shutdown, compress/decompress. There is still **no** row for `OneSlot.java:1494` (`handleReplSubTasks` via `TaskRunnable.java:122`) or for `OneSlot.java:3204` (`collect()` via `ManageCommand.groovy:223`). Also **newly introduced**: `OneSlot.java:3204` is added to a list headed "Modify:" although no modification is needed there (R3-N11). |
| R2-N4 | **Yes** (structurally) | Revision 2 `:2279-2280` + `:2392` (Files), `:2403-2409` (the `test put if seq bigger compares seqs from one snow flake instance` sketch), `:2411-2414` (Step 2 `Expected:`), `:2415` (Step 4 `--tests`), `:2416-2417` (Step 6 `git add`). The finding was "absent from Files, Steps, `--tests` and `git add`" — it is now present in all four. **However the test itself cannot go red for the stated reason**; see R3-N3, which is Blocking. |
| R2-N5 | **Partly** | (a) **Yes** — Revision 2 `:2283-2285` + the replacement `Expected:` block at `:2370-2375`, which now reads "expected `OwnershipViolationException`, which is NOT an IllegalStateException after the OQ1 ruling". Independently re-verified `OneSlot.java:1599-1604` still throws `IllegalStateException("Thread id not match, thread id=" …)` at `:1602`, and `OneSlotTest.groovy:34` is `Modifier.isVolatile(OneSlot.getDeclaredField('threadIdProtectedForSafe').modifiers)` (so the `NoSuchFieldException` half of the red state is real). (b) **Partly** — `unbindForTest()` is specified at `:2336` (`@TestOnly public static void unbindForTest() { CURRENT.remove(); }`), a `test unbind for test clears current` method is added at `:2357-2358`, and Task 5's `cleanup:` call is at `:2378-2379`. Independently re-verified the premise: `build.gradle:163-173` is `test { useJUnitPlatform(); maxHeapSize = '8G'; forkEvery = 1; testLogging { … } }` with `forkEvery = 1` at `:168`, i.e. one JVM per **class**, so a leaked `ThreadLocal` is visible to every later method of the same class. **Not resolved:** the `ShardOwnerTest` method `test for test thread id does not bind current` — required by R1-N10 and re-required by R2-N5(b) — is still absent (`:2339-2358` lists only the rewritten `test check throws on a foreign thread` and `test unbind for test clears current`); and the required declaration order for the new `DictTest`/`SocketInspectorTest` methods is still not stated. **And the fix chosen for (b) breaks Task 5** — see R3-N1. |
| R2-N6 | **Partly** | Revision 2 `:2292-2294` + `:2320-2330`. The ten-anchor prose list at plan `:362-365` is **deleted in favour of the six-row table** (the table is the only Step 1 list now), and `handlePipelineSegmented` is corrected to `:800-853`. **I verified all six rows myself, against the doc and the code:** doc `:73` ("resolve the slot list … via `RequestHandler.parseSlots(...)` on … `requestHandlerArray[0]` (`MultiWorkerServer.java:703-706`)") → `MultiWorkerServer.java:772-775` with `requestHandlerArray[0].parseSlots(request);` at `:774` ✓, and `:703-706` is confirmed to be the `CLIENT REPLY OFF/SKIP` branch of the `.map()` at `:699` (`if (socketInspector != null && socket instanceof TcpSocket tcpSocket) { socketInspector.closeIfReplySuppressed(tcpSocket); }` at `:703-705`, `return ByteBuf.empty();` at `:706`) ✓; doc `:94` → `:1639-1648` ✓ (`@Provides RequestHandler[] requestHandlerArray(...)` at `:1638-1648`, `snowFlakes[i]` at `:1645`); doc `:111` → `:1110-1112` ✓ (`isReuseNetWorkerEventloop = true;` at `:1111`); doc `:170` → `:687-697` ✓ (`var p = Promise.ofFuture(targetEventloop.<Reply>submit(cb -> {` at `:687`, `catch (Throwable t)` at `:694`, `}));` at `:697`); doc `:214` → `:800-853` ✓ (declaration `:800-801`, `return allPipelineByteBuf(array);` at `:852`, closing brace `:853`); doc `:215` → `:751-759` ✓ (`isConnectionStateCommand` at `:751`, `"wait".equals(cmd)` at `:758`, closing brace `:759`). I also re-verified `doc/design/11_multithreading_design.md` has exactly six `MultiWorkerServer.java:NNN` refs (`:73, 94, 111, 170, 214, 215`) and exactly two `threadIdProtectedForSafe` mentions (`:114`, `:266`), and that Task 1's Files ranges (`:91-124`, `:126-152`, `:244-263`, `:264-274`) resolve. **Not resolved:** R2-N6's Required also asked to "add `:611-633` as a second anchor for doc `:111`". The table row for `:111` still carries only `:1110-1112`, but the doc sentence at `:110-112` makes **two** claims — `isReuseNetWorkerEventloop = true` *and* "`RequestHandler.handle` runs inline on the net worker thread instead of being submitted". The second claim is `MultiWorkerServer.java:611-633`, which I verified: `if (isReuseNetWorkerEventloop) { var targetHandler = requestHandlerArray[0]; var result = targetHandler.handle(request, socket); … }` at `:611-633`. |
| R2-N7 | **Yes** | Revision 2 `:2296-2300` + `:2379-2385`: the new spec sets `STATIC_GLOBAL_V.slotWorkerThreadIds = new long[0]` **and** `netWorkerThreadIds = new long[0]` explicitly in `given:`, and Step 2's `Expected:` names `AssertionError` from `SocketInspector.java:932` / `:964` and explicitly rules out `NullPointerException` from `MultiWorkerServer.java:1794`. Independently re-verified both halves: `MultiWorkerServer.java:1792-1800` is `for (int i = 0; i < slotWorkerThreadIds.length; i++) { … } return -1;` — with `new long[0]` the loop body never runs and `-1` is returned (no NPE); `MultiWorkerServer.java:1808-1816` is the `netWorkerThreadIds` twin and likewise returns `-1`; `SocketInspector.java:926-934` then takes the `else` branch and hits `assert threadIndex != -1;` at `:932` (and `:963-965` for `onWrite`), and `build.gradle:163-173` sets no `enableAssertions = false`, so Gradle's `Test` default `true` applies. The `null`-array NPE variant R2-N7 asked to record is now correctly described as the *avoided* case. (The `Dict` half has the same shape of defect unfixed — R3-N9.) |
| R2-N8 | **Yes** | Revision 2 `:2302-2306` + `:2419-2427`. (a) `BlockingList.java:612` (`removeEverywhere`) and `BlockingZSet.java:396` (`removeEverywhere`) are now listed as null-tolerant; I verified both by my own reads — `BlockingList.java:605-618` is `public static void removeEverywhere(…) { for (var slotWithKeyHash : one.registeredSlots()) { … localPersist.oneSlot(slot).asyncExecute(() -> { var inner = getInnerOrNull(); if (inner != null) { inner.removeOne(slotWithKeyHash.rawKey(), one); } }); } }` with `getInnerOrNull()` at `:612`, and `BlockingZSet.java:389-402` is the twin with `getInnerOrNull()` at `:396`. The full null-tolerant set I grepped is exactly `BlockingList.java:612, 632` and `BlockingZSet.java:341, 396, 416` — the revision's list is complete. (b) The production static seeds are specified to use the **non-`@TestOnly`** `ShardOwner.forCurrentThread(0)` (`:2421-2422`); I verified `BlockingList.java:222-226` (`initialInners[0] = new Inner(Thread.currentThread().threadId());`) and `BlockingZSet.java:183-187` are indeed production static initializers. **But** the new factory's `CURRENT` behaviour is unspecified — R3-N6; and the "in full" unchecked-field list introduced by this fix is wrong in five places — R3-N8. |
| R2-N9 | **Yes** | Revision 2 `:2308-2309` + `:2386-2387`. I re-ran the grep over `src/test/groovy/io/velo/SocketInspectorTest.groovy`: `slotWorkerThreadIds` writers are `:179` and `:335`; `netWorkerThreadIds` writers are `:180, 273, 274, 283, 299, 334, 363, 408, 431, 502, 737, 818, 857`. The revision's list is `:180, 273-274, 283, 299, 334, 363, 408, 431, 502, 737, 818, 857` — **exact and complete**, `:180` included. |
| R2-N10 | **Yes** (with R3-N10) | (a) Revision 2 `:2310-2316` + `:2393-2394`: `LocalPersist.netWorkers` is kept with a comment and `LocalPersist.java:93` is added to Task 6 Files. I re-verified the premise: `rg 'netWorkers' src/main/java/io/velo/persist/LocalPersist.java` returns `:93` (declaration), `:164` (`var i = slot % netWorkers;`), `:398`/`:405`/`:418` (the 5-arg `initSlots` javadoc/parameter/assignment) and `:819` (`resetForTest`) — after Task 6 it is write-only. (b) Revision 2 `:2310-2316` + `:2381`: the new specs bind `new ShardOwner(0, null)` and `given:` asserts `ConfForGlobal.slotWorkers >= 1`. I re-verified both sizing sites: `Dict.java:189` (`decompressCtxArray = new ZstdDecompressCtx[ConfForGlobal.slotWorkers]`) and `Dict.java:198` (`ctxCompressArray = new ZstdCompressCtx[ConfForGlobal.slotWorkers]`), and `SocketInspector.java:302-306` (`this.netInBytesLengthArray = new long[netWorkers + slotWorkers];` / `netOutBytesLengthArray` likewise). The `Dict` half is correctly bounded by `ConfForGlobal.slotWorkers >= 1`; the `SocketInspector` half is not (R3-N10). |

### Re-check of the seven R1 findings Round 2 marked "partly resolved"

| Finding | Resolved now? | Evidence (revised plan location) |
|---|---|---|
| R1-N8 | **Yes** | The two halves are now both closed: the citation list is corrected at Revision 1 `:1982-1983` and completed at Revision 2 `:2386-2387` (R2-N9 `Yes`, verified above), and R1-N8's request to add `SocketInspectorTest:295` to the regression run is moot because Task 5 Step 4 runs the whole class (`--tests "io.velo.SocketInspectorTest"`, plan `:691`). I re-verified `:295` is `def 'test freshly constructed inspector counts without init (bug 66 regression)'()` and that its `cleanup:` at `:333-335` sets `netWorkerThreadIds = null` / `slotWorkerThreadIds = null`. |
| R1-N10 | **Partly** | `forTestThreadId(int, long)` / `bindForTestThreadId(long)` still set only `ownerThreadId` (Revision 2 `:2338`, unchanged from Revision 1 `:1894-1897`), and `unbindForTest()` now exists (`:2336`). **Still missing:** the `ShardOwnerTest` method `test for test thread id does not bind current` that both R1-N10 and R2-N5(b) required; and the `forkEvery = 1` documentation half is now moot for the *test* thread but replaced by an unspecified `forCurrentThread` (R3-N6). |
| R1-N11 | **Partly** | The `putIfSeqBigger` regression test now exists in Task 6 (R2-N4 `Yes`), and OQ2's re-framing stands (Revision 1 `:1899-1903`). **But** the test as written cannot go red for the stated reason — R3-N3. I also re-derived R1-N11's premise from scratch and it is narrower than Round 1 stated: `OneSlot.java:2244` (`if (walV != null && walV.seq() >= cv.getSeq())`) and `:2249` (`if (expireAtAndSeq != null && expireAtAndSeq.seq() >= cv.getSeq())`) compare `walV.seq()` / `expireAtAndSeq.seq()` — both of which are the `cv.getSeq()` of a *previously written* cv (`OneSlot.java:2307` `v = new Wal.V(cv.getSeq(), …)`, and `KeyLoader.getExpireAtAndSeqByKey` at `:852-862` returning the bucket's stored `seq`) — against the incoming `cv.getSeq()`, which `BaseCommand.java:1291` / `:1199-1200` / `:1115` and `PGroup`/`EGroup`/`GGroup`/`HGroup` produce from `snowFlakeForSlot(slot)` = `requestHandler.snowFlake` = `snowFlakes[slot % slotWorkers]` (`MultiWorkerServer.java:1645`). So for a plain `put`, **both sides already come from the same instance**; the only `OneSlot`-side (`snowFlakes[slot % netWorkers]`, `LocalPersist.java:164`) producer that reaches `walV.seq()` is `Wal.removeDelay` (`Wal.java:754-760`, `var v = new V(snowFlake.nextId(), …)`, where `Wal`'s `snowFlake` is `OneSlot`'s — `OneSlot.java:260`). R1-N11's conclusion (a live cross-instance ordering comparison exists) is therefore **correct**, but its evidence over-generalised, and the new test does not exercise the path. |
| R1-N12 | **Partly** | `getLastNextId()` stays checked, `OneSlot.java:1494` and `:3204` are in Task 6 Files (Revision 1 `:1993-1994`, Revision 2 `:2391-2392`), and the promised red test now has a home (`OneSlotTest` `test collect throws on a foreign thread`, Revision 2 `:2397-2401`). Independently re-verified: `OneSlot.java:3199-3205` is `@Override public Map<String, Double> collect() { … if (snowFlake != null) { map.put("slot_last_seq", (double) snowFlake.getLastNextId()); } … }` — `:3204` is the **first** statement, so a foreign-thread call throws there before touching `walArray` / `keyLoader` / `chunk` / `bigStringFiles`, and the red reason ("`getLastNextId()` has no owner check (no exception)") is correct. `OneSlot.java:1489-1498` `handleReplSubTasks` reads `snowFlake.getLastNextId()` at `:1494`, driven by `TaskRunnable.java:120-128` (`for (var oneSlot : oneSlots) { try { oneSlot.doTask(loopCount); } catch (Throwable e) { log.error(…); } }`) on the worker's own loop (`TaskRunnable.arm` at `:143-146` hands arming to that loop). **Still missing:** the two Command Path Audit rows (see R2-N3 above). |
| R1-N18 | **Partly** | `BlockingList.java:540, 542, 656`, `BlockingZSet.java:440` and the `removeEverywhere` `getInnerOrNull()` sites `:612` / `:396` are now all listed (Revision 1 `:2005-2009`, Revision 2 `:2423-2427`). I re-verified every one: `BlockingList.java:540` `inner.keyCount--;`, `:542` `inner.blockingListPromisesByKey.remove(key);`, `:656` `inner.keyCount = inner.blockingListPromisesByKey.size();`, `BlockingZSet.java:440` the twin. **Not resolved:** Revision 2's new claim that the list is "listed in full" is false in five places — R3-N8. |
| R1-N20 | **Partly** | The six-row table exists and **all six anchors are correct** (verified row by row under R2-N6 above), the prose list is deleted, and `:800-848` → `:800-853` is fixed. **Not resolved:** the second anchor `:611-633` for doc `:111` (R2-N6 above). |
| R1-N13 | **Escalated, not resolved** | Revision 2 `:2432-2458` keeps the escalation, accepts both of Round 2's corrections, and promotes Task 10-alt to "recommended". See `## D1 check`. |

**Summary: of R2-N1…R2-N10, 5 are fully resolved (R2-N2, R2-N7, R2-N8, R2-N9, R2-N10) and 5 are partly resolved (R2-N1, R2-N3, R2-N4-structurally, R2-N5, R2-N6). Of the seven R1 "partly" findings, 1 is now fully resolved (R1-N8), 5 remain partly (R1-N10, R1-N11, R1-N12, R1-N18, R1-N20) and 1 stays escalated (R1-N13).** Revision 2 did re-open the task bodies — that complaint is answered — but the replacement text introduced **three new Blocking defects** (R3-N1, R3-N2, R3-N3), which is a worse rate than Revision 1's one new defect class. All three are in the *newly written* replacement text, not in the prose.

## New findings

### R3-N1: Task 5's replacement text binds the owner on a dedicated thread, so `ShardOwner.current()` is null on the thread that calls `Dict.compressByteArray` / `SocketInspector.onRead` — the green step is unreachable
**Severity:** Blocking
**Evidence:** Revision 2 `:2378-2381` (Task 5 replacement deltas): "New spec methods bind their owner on a **dedicated thread** and call `ShardOwner.unbindForTest()` in `cleanup:` (R2-N5b) … The bound owner is `new ShardOwner(0, null)`", with the rationale at `:2286-2290`: "so they cannot shadow `DictTest.groovy:189-191` or `SocketInspectorTest.groovy:179-180`". Task 5 Step 1 (plan `:665-668`, not replaced) still says the spec calls `dict.compressByteArray(...)` / `inspector.onWrite(...)` from the spec method.

The production change is `ShardOwner.current()`-based (plan `:680-684`):
```java
var owner = ShardOwner.current();
var threadIndex = owner != null
        ? owner.workerId()
        : MultiWorkerServer.STATIC_GLOBAL_V.getSlotThreadLocalIndexByCurrentThread();
```
`ShardOwner.CURRENT` is a `ThreadLocal<ShardOwner>` (plan `:455`), and `current()` is `CURRENT.get()` (plan `:479`). Binding on a *dedicated* thread therefore leaves `ShardOwner.current() == null` on the spec thread — so after Task 5's Step 3 the new spec still takes the fallback branch, `getSlotThreadLocalIndexByCurrentThread()` scans the `new long[0]` array (`MultiWorkerServer.java:1792-1800`) and returns `-1`, and `Dict.java:239` (`var r = ctxCompressArray[threadIndex].compress(src);`) / `SocketInspector.java:932` (`assert threadIndex != -1;`) throw exactly as in the red state. **Task 5 Step 4's `Expected: pass` is unreachable.** I verified the two ends independently: `MultiWorkerServer.java:1794` is `for (int i = 0; i < slotWorkerThreadIds.length; i++)` (returns `-1` for an empty array), and `Dict.java:238-239` has no assert.

Two internal contradictions confirm this is a slip rather than a design choice:
1. `cleanup: ShardOwner.unbindForTest()` is only meaningful if the **spec thread** was bound — a dedicated thread's `ThreadLocal` dies with the thread, so `CURRENT.remove()` on the spec thread is a no-op. The revision's own Task 2 sketch (`:2341-2355`) shows the pattern: `Thread.start { ShardOwner.bindOnWorkerThread(owner) }` then `owner.check(...)` from the spec thread — which is right for `check()` (a field compare) and wrong for `current()` (a ThreadLocal read).
2. `new ShardOwner(0, null)` is not "bound": the constructor leaves `ownerThreadId = -1` (plan `:458`) and `isBound()` false (plan `:464`). Only `workerId()` matters for Task 5; calling it "the bound owner" conflates the two.

R2-N5(b)'s Required listed exactly two acceptable mechanisms — "add `ShardOwner.unbindForTest()` (or a `try/finally` in the two new specs)" — both of which keep the bind on the spec thread. The revision implemented the first *and* changed the bind site, which is what breaks it.
**Required:** bind on the **spec thread** — `def owner = new ShardOwner(0, null); ShardOwner.bindOnWorkerThread(owner)` (or `owner.bindForTest()`) as the first statement of `given:`, call `dict.compressByteArray(...)` / `inspector.onRead(...)` on that same thread, and keep `cleanup: ShardOwner.unbindForTest()`. State explicitly that `unbindForTest()` is what makes the method order-independent under `build.gradle:168 forkEvery = 1` (verified: one JVM per class), so no declaration-order constraint is needed. If instead the intent is to run the *call* on the dedicated thread, say so and move the assertion into that thread — but then the `cleanup: unbindForTest()` on the spec thread must go, and the shadowing argument must be restated.

### R3-N2: Task 3 forward-references `OneSlot.setOwner(ShardOwner)` / `OneSlot.owner()`, both introduced by Task 4 — Task 3 cannot compile or go green on its own
**Severity:** Blocking
**Evidence:** Task 3 Step 3 (plan `:557-559`, unchanged by Revision 2): "`LocalPersist`: add the `ShardOwner[]` overload; `bindOneSlotIfInitialized` sets `oneSlot.setOwner(owners[i])` where `i = oneSlot.slot() % owners.length`". Task 3 Step 1 (plan `:525-528`): "assert `oneSlot(0).owner() == owner`, `oneSlot(0).isOwnedByCurrentThread()` is `false` on the test thread and `true` inside `loop.execute { … }`". Revision 2 adds a third use at `:2363-2366`: "its assertion at `:666` reads `slot0.threadIdProtectedForSafe`, which Task 4 removes, so it becomes `slot0.owner() == null || !slot0.owner().isBound()` **and** `!slot0.isOwnedByCurrentThread()`".

`setOwner` / `owner()` are declared in **Task 4** Step 3 (plan `:623-624`): "`setSlotWorkerThreadId(long)` **keeps its signature** and becomes `this.owner = ShardOwner.forTestThreadId(0, threadId)` (`@TestOnly`), plus a new `@TestOnly setOwner(ShardOwner)` / `public ShardOwner owner()` accessor". Task 3's Files (plan `:515-523`) list only `MultiWorkerServer.java`, `LocalPersist.java`, `LocalPersistTest.groovy`, `MultiWorkerServerTest.groovy` — **`OneSlot.java` is not among them**. This violates the skill's Compliance Gate ("Each task compiles and goes green independently — **no forward references** to symbols declared in later tasks") and Review Checklist item 9 (plan `:1127`).

There is a second, independent reason Task 3's green step cannot pass: `OneSlot.isOwnedByCurrentThread()` is `OneSlot.java:662-664` `return Thread.currentThread().threadId() == threadIdProtectedForSafe;`, and `threadIdProtectedForSafe` is only ever written by `bindOneSlotIfInitialized` at `LocalPersist.java:229` — the line Task 3 replaces with `setOwner(...)`. So at Task 3 the field stays `-1` and `isOwnedByCurrentThread()` returns `false` everywhere, including inside `loop.execute { … }`. Task 3 Step 1's "`true` inside `loop.execute { … }`" therefore fails. (I verified `LocalPersist.java:224-236` and `OneSlot.java:662-664` directly.)

The `:2363-2366` rewrite is also unnecessary: after Task 3 the *original* assertion `slot0.threadIdProtectedForSafe != staleTid` (`LocalPersistTest.groovy:666`) still holds and still passes, because `resetForTest()` clears `slotWorkerOwners` and `bindOneSlotIfInitialized` early-returns, leaving `threadIdProtectedForSafe == -1`. The rewrite trades a passing assertion for a forward reference.
**Required:** pick one — (a) add `src/main/java/io/velo/persist/OneSlot.java:2156, 2163-2166, 662-664` to **Task 3**'s Files and move the `setOwner` / `owner()` / `isOwnedByCurrentThread()` introduction forward into Task 3 (Task 4 then only rewrites the 24 `checkCurrentThreadId()` sites); or (b) keep the Task 3/Task 4 split and make Task 3's `bindOneSlotIfInitialized` write **both** `oneSlot.setSlotWorkerThreadId(owners[i].ownerThreadId())` and `oneSlot.setOwner(owners[i])`, dropping the `owner()` / `isOwnedByCurrentThread()` assertions from Task 3 Step 1 and **deleting** the `:2363-2366` rewrite so `LocalPersistTest.groovy:666` stays as-is. Whichever is chosen, state in Task 3 Step 4 which of the two `LocalPersistTest` methods each assertion lives in, and keep `--tests "io.velo.persist.LocalPersistTest.test resetForTest clears lazy init cached state"` (Revision 2 `:2367-2368`) — that string resolves to `LocalPersistTest.groovy:649` (verified).

### R3-N3: Task 6's new `putIfSeqBigger` red test cannot go red for the stated reason — with `netWorkers = 1` slots 0 and 2 already share one `SnowFlake` today, and writing the same `cv` twice is instance-independent
**Severity:** Blocking
**Evidence:** Revision 2 `:2403-2409`:
```groovy
def 'test put if seq bigger compares seqs from one snow flake instance'() {   // R1-N11 / R2-N4
    given: 'slotWorkers = 2, slotNumber = 4, netWorkers = 1 via the 6-arg initSlots'
    and: 'a cv whose seq comes from oneSlot(0).getSnowFlake()'
    when: 'putIfSeqBigger writes it on slot 2 twice'
    then: 'the second write is rejected (walV.seq() >= cv.getSeq() at OneSlot.java:2244)'
    and: oneSlot(0).getSnowFlake().is(oneSlot(2).getSnowFlake())
}
```
and the stated red reason at `:2411-2414`: "fails because with `netWorkers = 1` slot 0 and slot 2 currently get **different** instances (`LocalPersist.java:164`)".

Both halves of that claim are wrong against the code.
1. `LocalPersist.java:164-165` is `var i = slot % netWorkers; var oneSlot = new OneSlot(slot, slotNumber, snowFlakes[i], persistDir, binlogOn);`. With `netWorkers == 1`, `slot % 1 == 0` for **every** slot, so slot 0 and slot 2 both get `snowFlakes[0]` — the **same** instance, today. The `.is(...)` assertion therefore passes in the red state, and `OneSlot.getSnowFlake()` is a real public accessor (`OneSlot.java:815-816`, returning the `final SnowFlake snowFlake` at `:808`).
2. The "second write is rejected" assertion is instance-independent. `putIfSeqBigger` at `OneSlot.java:2233-2255` compares `walV.seq()` (`:2244`) and `expireAtAndSeq.seq()` (`:2249`) against `cv.getSeq()`. `walV` comes from `targetWal.getV(key)` (`OneSlot.java:2242-2243`), and `Wal.getV` reads `delayToKeyBucketShortValues` / `delayToKeyBucketValues` (`Wal.java:725-745`) — populated by `OneSlot.put` at `:2307` with `new Wal.V(cv.getSeq(), …)`. Writing the **same** `cv` object twice therefore yields `walV.seq() == cv.getSeq()` and `>= ` is true, **regardless of which `SnowFlake` produced the seq**. The assertion passes in the red state too.

So the test is green pre-fix (modulo the 6-arg `initSlots` not existing yet, which is a compile-error red, not the stated semantic red), and green post-fix. It proves nothing.

The real cross-instance path is `Wal.removeDelay` (`Wal.java:754-760`): `var v = new V(snowFlake.nextId(), bucketIndex, keyHash, CompressedValue.EXPIRE_NOW, …)`, where `Wal`'s `snowFlake` is `OneSlot`'s (`OneSlot.java:260` `new Wal(slot, this, i, raf, rafShortValue, snowFlake)`), i.e. `snowFlakes[slot % netWorkers]`. That tombstone lands in the same delay map `getV` reads, so a later `putIfSeqBigger` compares an `OneSlot`-side seq against a `RequestHandler`-side `cv.getSeq()` (`BaseCommand.java:1291` `activeSnowFlake.nextId()` = `snowFlakes[slot % slotWorkers]`, `MultiWorkerServer.java:1645`). And the mismatching slots under `netWorkers = 1, slotWorkers = 2` are **1 and 3** (`1 % 1 = 0` vs `1 % 2 = 1`; `3 % 1 = 0` vs `3 % 2 = 1`), **not 0 and 2** (`0 % 1 = 0 = 0 % 2`; `2 % 1 = 0 = 2 % 2`). The test picked exactly the two slots that are not mismatched.

A third executability gap: `putIfSeqBigger` starts with `checkCurrentThreadId()` (`OneSlot.java:2235`), so slots 0 and 2 must be owner-bound to the spec thread before the call — the sketch never binds them, so pre-Task-4 it throws `IllegalStateException("Thread id not match, …")` and post-Task-4 `OwnershipViolationException`, either way before reaching `:2244`.
**Required:** rewrite the test to (a) build the mismatch on a **mismatched** slot pair — e.g. `netWorkers = 1, slotWorkers = 2, slotNumber = 4` and drive slot **1** (or 3), or `netWorkers = 3, slotWorkers = 2` and slot 2; (b) assert the *instance identity* difference as the primary red assertion (`oneSlot(1).getSnowFlake() != snowFlakes[0]` pre-fix vs `== snowFlakes[1]` post-fix — or simply `oneSlot(1).getSnowFlake() == snowFlakes[1]`), because that is the property the modulus fix changes and it is deterministic; (c) if the ordering behaviour is also asserted, drive it through `Wal.removeDelay` (`BaseCommand.removeDelay` → `OneSlot.removeDelay` → `Wal.removeDelay` at `Wal.java:754`), not through two writes of one `cv`, and state the observed pre-fix accept/reject; (d) bind the slots to the spec thread (`localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())` or `initSlotRuntimeBindings`) and say which. Update `:2411-2414`'s `Expected:` to match.

### R3-N4: the 6-arg `initSlots` shape is underspecified in a way that silently defeats the modulus fix — `initSlots` itself constructs the slots
**Severity:** Medium
**Evidence:** Revision 1 `:1988-1989` / Revision 2 (silent) leave the overload shape at plan `:720-721` and `:770-771`: "Modify: `src/main/java/io/velo/persist/LocalPersist.java:93,164-165,405-420` (new 6-arg `initSlots` overload with `slotWorkersForSnowFlake`; the 5-arg overload keeps `netWorkers` …)" and "`LocalPersist` gains `slotWorkersForSnowFlake` (set by the new 6-arg `initSlots`, **defaulted to `netWorkers` by the 5-arg one**) and `ensureOneSlotInitialized` uses `slot % slotWorkersForSnowFlake`."

`LocalPersist.initSlots` (5-arg) is `LocalPersist.java:405-444`, and it **constructs the slots itself**: `this.netWorkers = netWorkers;` at `:418`, then `ensureOneSlotInitialized(slot)` at `:434` (cluster path) and `:438` (non-cluster path), and `ensureOneSlotInitialized` reads the modulus at `:164` (`var i = slot % netWorkers;`). So if the 6-arg overload delegates to the 5-arg one — the natural implementation, and what "defaulted to `netWorkers` by the 5-arg one" implies — the 5-arg body sets `slotWorkersForSnowFlake = netWorkers` and constructs **every** slot with the old modulus *before* the 6-arg can overwrite the field. The fix would then be a no-op and both new red tests (`:2397-2409`) would stay red after the "implementation". This is not a compile error and not a test failure — it is a silently-wrong implementation, which is the worst kind.
**Required:** state the shape explicitly in Task 6 Step 3: the 6-arg overload must **not** delegate to the 5-arg one; either (a) both delegate to a new `private void initSlotsInternal(byte netWorkers, short slotNumber, SnowFlake[] snowFlakes, File persistDir, Config persistConfig, byte slotWorkersForSnowFlake)` that assigns `this.slotWorkersForSnowFlake` **before** the `ensureOneSlotInitialized` loop at `:434`/`:438`, or (b) the 6-arg duplicates the body. Also state the exact parameter order (the plan's new test at `:2404` says "via the 6-arg `initSlots`" but never names the signature), and add `LocalPersist.java:405-444` (not just `:405-420`) to Task 6 Files — the `ensureOneSlotInitialized` calls at `:434`/`:438` are inside the range the change must touch.

### R3-N5: Task 9's `Inner` self-check is unreachable from any test, so Step 1's stated purpose and Step 5's coverage expectation cannot be satisfied
**Severity:** Medium
**Evidence:** `Inner` is `private static class Inner` in both files (`BlockingList.java:281`, `BlockingZSet.java:242`) and the only resolvers are `private static Inner getInner()` (`BlockingList.java:269-278`, `BlockingZSet.java:212-221`) and `private static Inner getInnerOrNull()` (`BlockingList.java:253-262`, `BlockingZSet.java:230-239`) — I verified every call site by grep: `BlockingList.java:339, 349, 396, 584, 595` (throwing) and `:612, 632` (null-tolerant); `BlockingZSet.java:290, 300` (throwing) and `:341, 396, 416` (null-tolerant). After Task 9 both resolvers match on `inner.owner.isOwnerThread()` (plan `:968`), so **no foreign thread can ever obtain an `Inner`**. The only null-tolerant callers run on the owner by construction: `BlockingList.java:611-616` and `BlockingZSet.java:395-400` are inside `localPersist.oneSlot(slot).asyncExecute(…)`, and `BlockingList.java:631-632` / `BlockingZSet.java:415-416` are inside `eventloop.execute(…)` over `slotWorkerEventloopArray`.

Consequences:
- Task 9 Step 1 (plan `:948-951`) says the red test's point is "the check must move into `Inner`". It is not: post-Task-9 `getInner()` itself throws `OwnershipViolationException` (plan `:968-969`), so `thrown(OwnershipViolationException)` is satisfied by the *lookup's* type change, not by `Inner.addOne`'s `owner.check(...)`. The red reason at `:962-963` ("the thrown type is `IllegalStateException` from the lookup, not `OwnershipViolationException`") is correct, but the assertion does not distinguish the two implementations.
- Task 9 Step 5 (plan `:993`) expects "`Inner` check branches (owner / foreign) … covered". The foreign branch is unreachable from a test without bypassing visibility, which Task 11 Step 2 (`scripts/test_field_access_check.sh --include-methods` → `0 field issues, 0 method issues`, plan `:1091-1093`) and `AGENTS.md` forbid. I verified `TestFieldAccessCheck.isMethodAccessible` (`:1002-1013`) returns `true` only for public / same-package / protected-subclass, so a Groovy call to `BlockingList.getInner()` from `io.velo.command` tests would be flagged.

So `Inner.addOne` / `releaseRegistration` / `removeOne` (`BlockingList.java:292-300, 308-312, 314-329`; `BlockingZSet.java:253-261, 263-280`) get an owner check with **zero** test coverage, and Task 9's own coverage expectation is unreachable.
**Required:** either (a) add a minimal `@TestOnly` accessor that hands a test a deliberately foreign-owner `Inner` (e.g. `@TestOnly static Inner innerForTestWithOwner(ShardOwner owner)` on each class) and drive `addOne`/`removeOne`/`releaseRegistration` through it so the foreign branch is genuinely covered — and say so in Task 9 Files/Steps/`--tests`/`git add`; or (b) state explicitly that `Inner`'s `owner.check(...)` is defence-in-depth (the lookup already filters by owner), drop the "the check must move into `Inner`" framing from Step 1, and change Step 5's expectation to "the two lookups' owner/foreign branches and both init entry points covered". Whichever is chosen, say which.

### R3-N6: `ShardOwner.forCurrentThread(int)` is new in Revision 2 and its `CURRENT` behaviour is unspecified — if it binds the ThreadLocal, the blocking static initializers leak `workerId = 0` onto the class-load thread
**Severity:** Medium
**Evidence:** Revision 2 `:2336-2338`: "`ShardOwner` adds `@TestOnly public static void unbindForTest() { CURRENT.remove(); }` (R2-N5b) and a **non-`@TestOnly`** `public static ShardOwner forCurrentThread(int workerId)` used by the blocking static seeds (R2-N8). `forTestThreadId(int, long)` / `bindForTestThreadId(long)` still set only `ownerThreadId` (R1-N10)." Nothing states whether `forCurrentThread` touches `CURRENT`.

The consumers are production static initializers: `BlockingList.java:222-226` (`var initialInners = new Inner[1]; initialInners[0] = new Inner(Thread.currentThread().threadId()); inners = initialInners;`) and `BlockingZSet.java:183-187`. These run on **whichever thread first touches the class** — in production the launcher thread during `MultiWorkerServer.onStart()` (`MultiWorkerServer.java:1162-1163`), in tests the spec thread. If `forCurrentThread` does `CURRENT.set(this)`, then `ShardOwner.current()` is non-null with `workerId == 0` for that thread's entire life, and every `Dict` / `SocketInspector` read on it silently takes Task 5's owner branch instead of the legacy scan. Under `build.gradle:168 forkEvery = 1` (one JVM per class) that flips behaviour for every later method of `SocketInspectorTest`, `BGroupTest`, `RGroupTest`, `CGroupTest`, `BlockingListTest`, `BlockingZSetTest` — including the two specs that exist precisely to exercise the fallback: `SocketInspectorTest.groovy:179` / `:335` and `MultiWorkerServerTest.groovy:1629` (`staticGlobalV.slotWorkerThreadIds = [-1L]`, a deliberate scan-miss test). R1-N10's rule ("`CURRENT` is set exclusively by `bindOnWorkerThread(...)`") was written for `forTestThreadId`; the new factory must be covered by the same rule.
**Required:** state in Task 2's replacement text that `forCurrentThread(int workerId)` sets **only** `ownerThreadId` (`new ShardOwner(workerId, null)` with `ownerThreadId = Thread.currentThread().threadId()`) and **never** `CURRENT`, and add a `ShardOwnerTest` method asserting `ShardOwner.current() == null` after `forCurrentThread(0)` — which also closes R1-N10's still-missing `test for test thread id does not bind current` (R2-N5 above). Also state which factory the `initBySlotWorkerEventloopArray(Eventloop[])` bridge uses (Task 9 Step 3, plan `:970-973`, still says "builds test owners from `eventloop.getEventloopThread()`" without naming the factory).

### R3-N7: Task 11 Step 1's regression set omits `ClusterxCommandTest` and `ManageCommandTest`, both named by design `:239` and both the specs that exercise the `nextIdUnchecked()` escape hatch
**Severity:** Medium
**Evidence:** design `docs/plans/2026-12-02-thread-ownership-model-design.md:239`: "**Regression:** the 16-suite enumerated set used by Bug 96 plus `ClusterxCommandTest`, `ManageCommandTest`, `WGroupTest`, `SocketInspectorTest`, `LocalPersistTest`, run under the multi-worker harness". I verified Bug 96's 16 suites at `doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md:470`: `BaseCommandTest`, `RequestHandlerTest`, `MultiWorkerServerTest`, `OneSlotTest`, `PGroupTest`, `EGroupTest`, `GGroupTest`, `HGroupTest`, `MGroupTest`, `BGroupTest`, `ZGroupPart2Test`, `RGroupTest`, `BlockingListTest`, `BlockingZSetTest`, `LGroupTest`, `CommandCommandTest`. Task 11 Step 1 (plan `:1083`) lists 25 `--tests` strings: those 16, plus `WGroupTest`, `SocketInspectorTest`, `LocalPersistTest`, `OwnershipViolationTest`, `ShardOwnerTest`, `CompressStatsTest`, `TrainSampleJobTest`, `SnowFlakeTest`, `DictTest`. **`ClusterxCommandTest` and `ManageCommandTest` are absent** — I checked every one of the 25 strings against the filesystem and all 25 resolve, so this is an omission, not a typo.

It matters beyond bookkeeping: the plan's own Command Path Audit row (plan `:111`) says slot lazy init runs "DI thread at boot, **foreign** slot worker at runtime (`ManageCommand`, `ClusterxCommand`)" and that this "needs an explicit unchecked escape hatch" — i.e. `SnowFlake.nextIdUnchecked()` (Task 6, Revision 1 `:1986`). Those two specs are the only ones that call `LocalPersist.initSlots` outside `LocalPersistTest` (`dyn/test/io/velo/command/ClusterxCommandTest.groovy:2070`, `dyn/test/io/velo/command/ManageCommandTest.groovy:1195`, both verified) and the only ones that exercise `ManageCommand.groovy:527` (`def seq = oneSlot.snowFlake.nextId()`, the `OneSlot`-side instance) and `ManageCommand.groovy:708-711` (the unbound per-request `TrainSampleJob` that Task 7's `test unbound train sample job is unchecked` exists for). Task 6 Step 4 (plan `:776` + Revision 2 `:2415`) runs `LGroupTest` as the `nextIdUnchecked()` regression, but `LGroupTest` does not call `ensureOneSlotInitialized` from a foreign slot worker at runtime.
**Required:** add `--tests "io.velo.command.ClusterxCommandTest"` and `--tests "io.velo.command.ManageCommandTest"` to Task 11 Step 1, and state in Task 6 Step 4 that these two (not `LGroupTest` alone) are the `nextIdUnchecked()` lazy-init regression. If the intent is to keep Task 11's set smaller than design `:239`, say so and amend `:239` — do not leave the two lists silently different.

### R3-N8: Task 9's "unchecked field-access sites … listed in full" is wrong in five places, and the static `allWaiters` mutations are not listed at all
**Severity:** Low
**Evidence:** Revision 2 `:2425-2427`: "The unchecked field-access sites are listed in full: `BlockingList.java:369` (`blockingKeyCount`), `:540,542` (`setReplyIfBlockingListExist`), `:637,645-646,656` (`removeBySocket`), `:665-666` (`clearBlockingListPromisesForAllKeys`, `@TestOnly`); `BlockingZSet.java:319`, `:440`, `:448-449`."

My own grep of `inner.<field>` in both files (`rg -n 'inner\.[a-zA-Z]'`) gives the complete set, and it does not match:
- **`BlockingZSet.java:319` is the wrong line.** `:317-323` is `public static int blockingKeyCount() { var total = 0; for (var inner : inners) { total += inner.keyCount; } return total; }` — `:319` is the `for` header, `:320` is `total += inner.keyCount;`. The `BlockingList` twin is cited correctly at `:369` (`total += inner.keyCount;`), so this is an off-by-one in one of the two files.
- **`BlockingList.java:645-646` are not `Inner` field accesses.** `:641-649` is `list.removeIf(one -> { if (one.socket == socket) { one.tryMarkDelivered(); one.unregistered(); allWaiters.remove(one); return true; } return false; });` — `:645` is `allWaiters.remove(one);` (a mutation of the **static** `Set` declared at `BlockingList.java:220`, not an `Inner` field) and `:646` is `return true;` (not an access at all).
- **Missing `BlockingList.java:397`** — `var list = inner.blockingListPromisesByKey.get(key);`, the first statement after `getInner()` in `setReplyIfBlockingListExist`.
- **Missing `BlockingZSet.java:346`** — `var list = inner.blockingZSetPromisesByKey.get(key);` in `onZSetSaved` (`:338-363`), reached through the **null-tolerant** `getInnerOrNull()` at `:341`. This is the only `Inner`-field read on a null-tolerant path in either file, so it is the one that most needs to be named.
- **Missing `BlockingZSet.java:421`** — `var iter = inner.blockingZSetPromisesByKey.values().iterator();` in `removeBySocket`, the twin of the `BlockingList.java:637` the revision *does* list.
- **Unlisted static mutations of the shared waiter set**, none of which is inside an `Inner` method and therefore none of which becomes owner-checked: `BlockingList.java:645` (`allWaiters.remove(one)`), `:668` (`allWaiters.clear()`), `BlockingZSet.java:429`, `:452`; plus the unchecked reads `BlockingList.java:358` / `BlockingZSet.java:309` (`return allWaiters.size();` in `blockingClientCount()`). The revision's list claims to cover the unchecked sites, and Review Checklist item 6 (plan `:1121-1123`) requires every unchecked reader to be justified.

All are owner-thread by construction, so there is no functional defect — but the list is presented as complete and a later reviewer will re-derive it (which is exactly how R1-N18 and R2-N8(a) arose).
**Required:** correct `BlockingZSet.java:319` → `:320`; replace `BlockingList.java:645-646` with `:637` plus the static `allWaiters` sites; add `BlockingList.java:397`, `BlockingZSet.java:346`, `BlockingZSet.java:421`; and add a one-line entry for the static `allWaiters` mutations/reads (`BlockingList.java:358, 645, 668`; `BlockingZSet.java:309, 429, 452`) with the reason (`ConcurrentHashMap.newKeySet()`, deliberately shared across workers and read off-thread by `blockingClientCount()`).

### R3-N9: Task 5 Step 1 does not require the new `DictTest` method to use a `Dict` whose `initCtx()` has run — the red failure at `Dict.java:239` is then `NullPointerException`, not `ArrayIndexOutOfBoundsException`
**Severity:** Low
**Evidence:** Revision 2 `:2382-2383` keeps Step 2's `Dict` expectation as "`ArrayIndexOutOfBoundsException` from `Dict.java:239` (`ctxCompressArray[-1]`)". But `Dict.java:238-239` is `var threadIndex = …getSlotThreadLocalIndexByCurrentThread(); var r = ctxCompressArray[threadIndex].compress(src);` — with `ctxCompressArray == null` the JVM throws `NullPointerException` on the array load before it ever evaluates the index. `ctxCompressArray` is assigned **only** in `initCtx()` (`Dict.java:197-204`), and neither constructor initialises it: `Dict()` is `Dict.java:477-482` and `Dict(byte[] dictBytes)` is `:513-521` — both only set `dictBytes`, `seq`, `createdTime`. `initCtx()` is called only from `DictMap.storeDict` (`DictMap.java:172`) and `DictMap.java:349`. So a fresh `new Dict(new byte[8])` — the shape `DictTest.groovy:169` uses — has a null ctx array. The existing `DictTest` method that *does* have a live ctx array is `test init ctx` (`:189-233`), which trains a dict via `TrainSampleJob` (`:214-215`) and asserts `dictTrained.ctxCompressArray != null` at `:225`.

This is the exact mirror of R2-N7, which Revision 2 fixed only for the `SocketInspector` half.
**Required:** state in Task 5 Step 1 that the new `DictTest` method must use a `Dict` with `initCtx()` already applied (either reuse the trained dict from `DictTest:214-225` via `DictMap.putDict`, or call `dict.initCtx()` — `initCtx()` is package-private `void` at `Dict.java:187` and `DictTest` is in `io.velo`, so it is accessible and `TestFieldAccessCheck.isMethodAccessible` at `:1009` returns `true` for same-package), and that it must not be `Dict.SELF_ZSTD_DICT` (which short-circuits at `Dict.java:235-237` and never reaches the index lookup). Keep the `ArrayIndexOutOfBoundsException` expectation for that state, and record the `NullPointerException` variant as the failure when `initCtx()` has not run.

### R3-N10: Task 5's `workerId` pinning guard is the wrong bound for the `SocketInspector` half
**Severity:** Low
**Evidence:** Revision 2 `:2381`: "`given:` asserts `ConfForGlobal.slotWorkers >= 1`". The `Dict` half is correctly bounded by that (`Dict.java:189` and `:198` size both ctx arrays from `ConfForGlobal.slotWorkers`, so `workerId == 0` is in range iff `ConfForGlobal.slotWorkers >= 1` — verified). The `SocketInspector` half is not: `SocketInspector.java:302-306` sizes the arrays from the **constructor parameters**, not from `ConfForGlobal` — `public SocketInspector(int netWorkers, int slotWorkers) { this.connectedClientCountArray = new int[netWorkers]; this.netInBytesLengthArray = new long[netWorkers + slotWorkers]; this.netOutBytesLengthArray = new long[netWorkers + slotWorkers]; }` — while the index at `SocketInspector.java:933` / `:965` is `ConfForGlobal.netWorkers + threadIndex`. So the real bound is `netInBytesLengthArray.length > ConfForGlobal.netWorkers`, i.e. the constructed `slotWorkers` parameter must be ≥ 1. `new SocketInspector(1, 1)` (the shape `SocketInspectorTest:266` and `:305` use) satisfies it because `ConfForGlobal.netWorkers` defaults to `1` (`ConfForGlobal.java:105`) and `1 + 1 = 2 > 1`; `new SocketInspector(1, 0)` would not. I verified `SocketInspectorTest` never writes `ConfForGlobal.netWorkers`/`slotWorkers` (only `new SocketInspector()` at `:326` and `:340` reads them through the no-arg ctor at `SocketInspector.java:313-315`, which clamps with `Math.max(1, …)`).
**Required:** state the guard as "the new spec constructs `new SocketInspector(ConfForGlobal.netWorkers, 1)` (or `new SocketInspector(1, 1)`) and `given:` asserts `ConfForGlobal.netWorkers + 0 < inspector.netInBytesLengthArray.length`", and keep the `ConfForGlobal.slotWorkers >= 1` assertion for the `Dict` half only. Also record that the new spec must restore `STATIC_GLOBAL_V.slotWorkerThreadIds` / `netWorkerThreadIds` in `cleanup:` — Revision 2 `:2378-2379` mentions only `ShardOwner.unbindForTest()`, and leaving `new long[0]` behind would change the fallback state for every later method of the class under `build.gradle:168 forkEvery = 1`.

### R3-N11: two annotation/scope slips in the Files lists — `OneSlot.java:3204` is a reader added under "Modify:", and `LocalPersist.fixSlotThreadId` stays un-annotated while becoming the only caller of a `@TestOnly` API
**Severity:** Low
**Evidence:**
(a) Revision 2 `:2391-2392` adds `src/main/java/io/velo/persist/OneSlot.java:3204` (`collect()`) to Task 6's Files. `OneSlot.java:3204` is `map.put("slot_last_seq", (double) snowFlake.getLastNextId());` — a **reader**. It needs no modification: the check lands inside `SnowFlake.getLastNextId()` (Task 6 Step 3, plan `:761-765`). This is the identical defect R2-N3 raised for `ManageCommand.groovy:223` ("listed as a 'Modify' target with no modification"), reintroduced one entry over in the same revision that fixed it.
(b) `LocalPersist.fixSlotThreadId(short, long)` is `LocalPersist.java:640-643` — `public void fixSlotThreadId(short slot, long threadId) { oneSlots[slot].threadIdProtectedForSafe = threadId; log.warn(…); }` — public and un-annotated. Task 4 Step 3 (plan `:626-627`) says `:641` becomes `setSlotWorkerThreadId(...)` "(unchanged call shape)", and `OneSlot.setSlotWorkerThreadId` is `@TestOnly` (`OneSlot.java:2163-2166`, and stays `@TestOnly` per plan `:623`). Round 1's OQ6 ruling (plan `:1800-1811`) said "Annotating `@TestOnly` and keeping the signature is the minimum-churn option" — but no task step annotates `fixSlotThreadId`. The result is a public, un-annotated method whose only body is a call to a `@TestOnly` method. I re-verified there is no production caller: `MultiWorkerServer.java:1177-1179` is a comment ("replaces the old per-slot `fixSlotThreadId` loop"), and my grep of `fixSlotThreadId` in `src/main` + `dyn/src` returns only the `LocalPersist.java` declaration plus that comment.
**Required:** (a) move `OneSlot.java:3204` out of Task 6's Modify list into a verification note (or into the Command Path Audit row R2-N3 already asked for); (b) add "annotate `LocalPersist.fixSlotThreadId` `@TestOnly`" to Task 4 Step 3 (or to Task 11, alongside Revision 1 `:1954-1957`'s deferred `@TestOnly` on the `long[]` `initSlotRuntimeBindings` overload — but say which task, so the two annotations do not land in the same commit as unrelated changes).

## Blind-spot sweep

Swept, all with my own greps against `src`, `dyn`, `segment_common`, `segmentweb`, `src/jmh`:

- `threadIdProtectedForSafe` — 21 production hits: `OneSlot.java:663, 674, 713, 735, 1601, 1602, 1672, 2156, 2165`; `LocalPersist.java:229, 332, 641, 651, 667, 795, 840`; `IndexHandler.java:28, 39, 53`; `IndexHandlerPool.java:119`; plus test reads/writes at `OneSlotTest.groovy:34, 70, 266, 381, 424`, `LocalPersistTest.groovy:625, 666`, `IndexHandlerTest.groovy:30, 32`, `IndexHandlerPoolTest.groovy:18, 22`. Plan covers every production site; `IndexHandler`/`IndexHandlerPool` correctly out of scope. The 24-`checkCurrentThreadId()` list (plan `:197`) re-verified exact. **Nothing missed.**
- `expectThreadId` — `BlockingList.java:256, 272, 282, 283, 286` and `BlockingZSet.java:215, 233, 243, 244, 247`. Plan covers `:286` / `:247` and both lookups. **Nothing missed** — but note `Inner`'s constructor changes shape (`Inner(long)` → `Inner(ShardOwner)`), so `:282-284` / `:243-245` are in scope for Task 9 and are not in Task 9's Files ranges (`:280-330` covers the `BlockingList` side; the `BlockingZSet` Files list at plan `:942` is `:174-175,183-187,194-205,212-221,230-239,241-281,…` which does cover `:243-245`).
- `getSlotThreadLocalIndexByCurrentThread` — declaration `MultiWorkerServer.java:1792`; exactly 7 production readers: `Dict.java:238, 260, 282, 301, 324` and `SocketInspector.java:931, 963`. Plan covers all 7. `getNetThreadLocalIndexByCurrentThread` — declaration `:1808`; readers `SocketInspector.java:906, 926, 958, 1083`, all correctly out of scope. Test writers of `STATIC_GLOBAL_V.slotWorkerThreadIds`: **16 sites in 10 files** — `SocketInspectorTest:179, 335`; `MultiWorkerServerTest:1263, 1629, 1636, 1671, 1772`; `CGroupTest:449, 695, 756`; `BaseCommandTest:1120`; `DictTest:191`; `CompressedValueTest:477`; `TrainSampleJobTest:78`; `RedisHHTest:262`; `IGroupTest:687`; `ManageCommandTest:380`. OQ3's file list is complete; Task 5 Step 4's per-line list is now exact (R2-N9 `Yes`).
- `nextId()` — 21 production/dyn/jmh call sites plus the declaration: `OneSlot.java:227` (ctor), `OneSlot.java:2323`, `Wal.java:756`, `KeyBucket.java:457`, `SegmentBatch.java:208, 358`, `SegmentBatch2.java:149`, `BaseCommand.java:1115, 1199, 1200, 1291`, `EGroup.java:327`, `GGroup.java:396`, `HGroup.java:869, 1080, 1504`, `PGroup.java:366, 388`, `ManageCommand.groovy:527`, `src/jmh/…/BenchmarkSnowFlake.java:27`, `src/jmh/…/OneSlotRead.java:69`, `src/test/java/io/velo/tools/KeyBucketTestDataGenerator.java:99`. **New verification this round, because Round 2's "all `snowFlakeForSlot` sites are owner-thread" claim was asserted rather than derived:** every `snowFlakeForSlot(slot)` site names the slot it is about to write, and the write goes through `putToOneSlot(slot, …)` → `OneSlot.put` → `checkCurrentThreadId()` (`OneSlot.java:2272`) — so the slot's owner thread is already a precondition of the write. I checked the three cross-slot shapes explicitly: `RGroup.java:410-420` (`!isCrossRequestWorker` → `setCv(srcCv, dstS)` runs on the src worker, which is also the dst worker) and `RGroup.java:432-443` (`dstOneSlot.asyncCall(() -> { … setCv(srcCv, dstS); … })` → dst worker); `CGroup.java:665-671` / `:681-689` (same shape). `HGroup`'s field slots come from `RedisHashKeys.fieldKey(key, field)` = `"h_f_{" + key + "}." + field` (`RedisHashKeys.java:122-124`) and are written through `setCv(fieldCv, sFieldKey)`, so they must already land on the hash key's slot or `OneSlot.put` would throw today. `SegmentBatch`/`SegmentBatch2` are constructed from `oneSlot.snowFlake` at `Chunk.java:123-124` and their `nextId()` calls (`:208`, `:358`, `:149`) happen during chunk persistence on the owner. **Conclusion unchanged and now independently derived: `OneSlot.java:227` is the only non-owner `nextId()` call Task 6 needs `nextIdUnchecked()` for.**
- `getLastNextId()` — declaration `SnowFlake.java:122`; production readers `OneSlot.java:1494` and `OneSlot.java:3204`; no `RequestHandler` reader. Both owner-thread (verified under R1-N12 above). `src/jmh` readers via `oneSlot.collect()`: `BenchmarkLocalPersistPut.java:134`, `BenchmarkLocalPersistGet.java:152`, `OneSlotRead.java:107` — all on unbound snowflakes (jmh never calls `onStart()`, so no `bindOwner`), so Task 6 does not break them.
- `train()` / `resetSampleToTrainList()` — production sites `BaseCommand.java:1320, 1321, 1344, 1345` and `ManageCommand.groovy:710, 711`; `TrainSampleJob.java:85-87, 99-101` covered (R1-N17). **Nothing missed.**
- `CompressStats` field mutation — 19 sites, re-verified exact by my own grep: `BaseCommand.java:975, 976, 1210, 1216, 1217, 1218, 1228, 1229, 1273, 1308, 1309, 1310, 1350`; `PGroup.java:397, 398, 399, 400, 429, 430`. Fields at `CompressStats.java:26, 31, 36, 41, 46, 51, 56`; raw getter `:65-93`; `cleanUp()` `:97-99`; the shared gauge is `static final SimpleGauge compressStatsGauge` at `:105-106` with a `static {}` register at `:108-110`. **No `CompressStats` reference exists in `dyn/`, `src/jmh`, `segment_common` or `segmentweb`.**
- `Inner` field access — complete set from `rg -n 'inner\.[a-zA-Z]'`: `BlockingList.java:256, 272, 369, 397, 424, 437, 484, 529, 540, 542, 614, 637, 656, 665, 666`; `BlockingZSet.java:215, 233, 320, 346, 358, 398, 421, 440, 449, 450`. Revision 2's "in full" list misses `:397`, `:346`, `:421` and mis-cites `:319` and `:645-646` — R3-N8. `allWaiters` (static, shared): `BlockingList.java:220, 299, 310, 358, 645, 668`; `BlockingZSet.java:181, 260, 272, 309, 429, 452` — unlisted.
- `initSlots` — 16 test/jmh call sites + `MultiWorkerServer.java:1619` = **17**, matching Revision 1's corrected number exactly (`dyn/test/…/ManageCommandTest:1195`, `dyn/test/…/ClusterxCommandTest:2070`, `BenchmarkLocalPersistPut:82`, `BenchmarkLocalPersistGet:83`, `OneSlotRead:56`, `LocalPersistTest:36, 237, 304, 392, 433, 470, 531, 585, 609, 655, 662`). `initSlotRuntimeBindings` — 10 test sites + 1 production, plan's list exact. The three jmh `initSlots` sites already pass `slotWorkers` in the `netWorkers` position, so the 5-arg/6-arg split leaves them on the corrected modulus.
- `fixSlotThreadId` — 205 hits / 34 files in `src/test`+`dyn/test`+`src/jmh`; union `fixSlotThreadId|setSlotWorkerThreadId|threadIdProtectedForSafe` — 219 hits / 39 files. Both exact. **New this round:** `rg 'fixSlotThreadId' src/main dyn/src` returns only the `LocalPersist.java:640-643` declaration and the `MultiWorkerServer.java:1177-1179` comment — no production caller, which is what makes R3-N11(b) safe to annotate.
- `src/jmh` — `BenchmarkSnowFlake.java:22-27`, `OneSlotRead.java:56-57, 69, 107`, `BenchmarkLocalPersistPut.java:82, 96, 133-134`, `BenchmarkLocalPersistGet.java:83, 97, 151-152`, `src/test/java/io/velo/tools/KeyBucketTestDataGenerator.java:98-99`. All unbound snowflakes; unaffected by Tasks 4–9.
- `dyn/src` + `dyn/test` — `ManageCommand.groovy:527` (`oneSlot.snowFlake.nextId()`), `:710-711` (per-request `TrainSampleJob`), `:223` (`oneSlot.collect()`), `:115` (`parseSlots`); `ClusterxCommand.groovy:1284` (`initSlotsAgainAfterMultiShardLoadedOrChanged`); `dyn/test` `fixSlotThreadId` at `ScriptHandleTest:24`, `ConfigCommandTest:85`, `InfoCommandTest:48, 107, 200, 300, 364`, `ClusterxCommandTest` ×23, `ManageCommandTest` ×6, and `slotWorkerThreadIds` at `ManageCommandTest:380`. **Nothing missed** — but `ClusterxCommandTest`/`ManageCommandTest` are missing from Task 11's regression command (R3-N7).
- `segment_common`, `segmentweb` — `rg 'nextId|getLastNextId|threadIdProtectedForSafe|expectThreadId|CompressStats|TrainSampleJob|SnowFlake|OneSlot|ShardOwner|slotWorkerThreadIds|initSlots'` returns **zero** hits in both modules. Nothing to cover.
- `--tests` audit — I extracted all 45 distinct `--tests` strings and resolved each against the filesystem: **43 resolve to an existing class** (or a class the plan creates: `io.velo.ShardOwnerTest`, `io.velo.OwnershipViolationTest`), and the two that do not (`io.velo.SimpleGaugeTest`, `dyn/test/io/velo/command/ManageCommandTest`) are overridden by Revision 1 `:2001` / `:1998` under Revision 2's precedence clause (`:2251-2252`). Every method-qualified string resolves to a real Spock method: `LocalPersistTest.test slot runtime binding and scheduler registration` (`:603`) ✓, `LocalPersistTest.test slot runtime bindings published to foreign threads are volatile` (`:43`) ✓, `LocalPersistTest.test resetForTest clears lazy init cached state` (`:649`) ✓, `OneSlotTest.test slot worker bindings published to foreign threads are volatile` (`:30`) ✓; the rest name methods the plan creates. **One gap:** Task 11 Step 1's set is missing two classes design `:239` names (R3-N7).
- Forward references / per-task green — **this is where Revision 2 regressed.** Task 1 (doc-only) ✓; Task 2 self-contained ✓; **Task 3 → Task 4 forward reference on `OneSlot.setOwner`/`owner()` (R3-N2)**; Task 4 needs 2+3 ✓; Task 5 needs 2 ✓ but its green step is unreachable (R3-N1); Task 6 needs 2+3+4 ✓ but its second red test cannot go red (R3-N3) and the 6-arg `initSlots` shape is unspecified in a way that can silently no-op the fix (R3-N4); Task 7 needs 2+3 ✓; Task 8 needs 2+3 ✓; Task 9 needs 2+3 ✓ but its coverage expectation is unreachable (R3-N5); Task 10 needs 2–9 ✓; Task 11 needs all ✓. Round 2's "No forward reference found" claim was wrong and Revision 2 did not fix it — it added a second instance.
- Stale-citation audit of **Revision 2's** new citations: `LocalPersist.java:807-827` ✓; `LocalPersistTest.groovy:650-670` ✓ (method is `:649-672`, all four cited lines exact); `TestFieldAccessCheck.java:1035-1050` ✓ (exact); `SocketInspectorTest.groovy:179, 180, 273-274, 283, 299, 334, 335, 363, 408, 431, 502, 737, 818, 857` ✓ (complete, verified by grep); `MultiWorkerServer.java:641-642, 645-646` ✓; `OneSlot.java:3204` ✓; `LocalPersist.java:93` ✓; `BlockingList.java:222-226` ✓; `BlockingZSet.java:183-187` ✓; `BlockingList.java:612, 632` ✓; `BlockingZSet.java:341, 396, 416` ✓; `BlockingList.java:369, 540, 542, 637, 656, 665-666` ✓; `BlockingZSet.java:440, 448-449` ✓; **`BlockingZSet.java:319` ✗ (should be `:320`)**; **`BlockingList.java:645-646` ✗ (`:645` is a static `allWaiters` mutation, `:646` is `return true;`)**; `Dict.java:189, 197` ✓; `SocketInspector.java:302-306` ✓; `MultiWorkerServer.java:1794` ✓; `SocketInspector.java:932, 964` ✓; `build.gradle:168` ✓; `doc/design/11_multithreading_design.md:73, 94, 111, 170, 214, 215` ✓; `MultiWorkerServer.java:772-775, 1639-1648, 1110-1112, 687-697, 800-853, 751-759` ✓ (all six); `docs/plans/2026-12-02-thread-ownership-model-design.md:239, 370, 455` ✓ (see `## D1 check`); `RGroupTest.groovy:103-116` ✓; `BGroupTest.groovy:1784-1797` ✓; `LGroupTest.groovy:1290-1298` ✓. **Two stale citations, both in Task 9's "listed in full" list (R3-N8).**

## D1 check

**Revision 2's updated D1 framing is now factually accurate on every point I can check, and I do not resolve D1 — it is the human's call.**

Verified independently:

- **`docs/plans/2026-12-02-thread-ownership-model-design.md:370`** (newly cited at Revision 2 `:2436-2437`) is inside Revision 1 item 3 ("Blocking 3 — `ConfinementAgent` cannot work as specified — **Accept**", heading at `:364`, "Change — the agent is withdrawn; Phase 1 becomes:" at `:366`) and reads, character for character: *"`MultiWorkerTestHarness`: 2–4 real worker event loops with bound `RequestHandler`/`OneSlot`, running the cross-slot command suites so the explicit checks are reachable from tests."* The citation and the quote are exact, and "the cross-slot command **suites**" (plural, definite article) is indeed stronger than Task 10's "a cross-slot command set".
- **`design:239`** re-verified: it is the last bullet of `## Testing` (heading `:230`) and reads *"**Regression:** the 16-suite enumerated set used by Bug 96 plus `ClusterxCommandTest`, `ManageCommandTest`, `WGroupTest`, `SocketInspectorTest`, `LocalPersistTest`, run under the multi-worker harness; `scripts/test_field_access_check.sh --include-methods` → 0 issues."* Bug 96's 16 suites are enumerated at `doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md:470` — so `:239` names **21** suites, and Revision 2's Task 10-alt touches 3 files (R3-N7 is the same gap seen from the Task 11 side).
- **`design:455`** re-verified: it is the Phase 1 row of the "Revised phase table" (heading `:452`, header `:453-454`); Exit criterion *"Harness runs the cross-slot suites on 2–4 workers; each historical bug class throws `OwnershipViolationException` in a harness test"*; Closes *"Bug 97.1, 97.5, 97.6, 97.7; Gap 6"*.
- **The three "already start real worker threads" claims** (Revision 2 `:2438-2440`) are all exact: `RGroupTest.groovy:103-116` is `private static SlotWorker startWorkerThread(String name)` with `Thread thread = Thread.start({ loopQ.put(eventloop); eventloop.run() })` at `:107-110`; `BGroupTest.groovy:1784-1797` is `private static List startWorkerThread(String name)` with `def thread = Thread.start { loopQ.put(eventloop); eventloop.run() }` at `:1788-1791`; `LGroupTest.groovy:1290-1298` builds `foreignSlotLoop`, starts `new Thread({ foreignSlotLoop.run() }, 'test-load-rdb-slot1')` at `:1292-1293`, and calls `handOffLocalPersist.initSlotRuntimeBindings([null, foreignSlotLoop] as Eventloop[], null, [Thread.currentThread().threadId(), slot1Tid.get(5, TimeUnit.SECONDS)] as long[])` at `:1297-1298`. The retraction of the "single-threaded by construction" argument is correct and I accept it.
- **The six Task 10-alt spec anchors** (Revision 2 `:2442-2444`) are all exact: `RGroupTest.groovy:351` `def 'test rename'()`, `:986` `def 'test rpoplpush'()`; `BGroupTest.groovy:1291` `def 'test blpop'()`, `:1843` `def 'test blmpop'()`, `:2724` `def 'test bzmpop'()`; `LGroupTest.groovy:1280` `def 'test load rdb'()`.

**Would Task 10-alt as now written satisfy `design:239`, `:370` and `:455` if the human picks option 2? Partly — and not without further work.**

- **`:455` — satisfied, with one caveat.** Task 10 already delivers the second clause ("each historical bug class throws `OwnershipViolationException` in a harness test") via its eight spec methods, and 10-alt-b would deliver the first clause ("Harness runs the cross-slot suites on 2–4 workers") for six real cross-slot specs. Caveat: `BlockingList.Inner` / `BlockingZSet.Inner` access from a non-owner is one of the five bug classes `:234`/`:455` name, and R3-N5 shows the `Inner` self-check is unreachable from any test — so that clause is satisfied only in the weak sense that `getInner()`'s throw type changes, which 10-alt-b does not improve.
- **`:370` — satisfied only if the converted specs actually run through `MultiWorkerTestHarness`.** `:370` requires "2–4 real worker event loops **with bound `RequestHandler`/`OneSlot`**". 10-alt-a (Revision 2 `:2454-2455`) extracts only `startWorkerThread` out of `RGroupTest`/`BGroupTest` into `MultiWorkerTestHarness`; it does **not** say the converted specs use the harness's full bootstrap (real `SnowFlake[]`, real `RequestHandler[]`, `initSlots`, `initSlotRuntimeBindings(loops, handlers, owners)`, `BlockingList/BlockingZSet.initBySlotWorkerOwners`, `STATIC_GLOBAL_V` publication, `AclUsers`, `initSlotTaskRunnables`, `startIndexHandlerPool`, `SocketInspector` wiring — Task 10 Step 3 + Revision 1 `:2011-2014`). Today those specs pass `null` or an all-null `RequestHandler[]` (`MultiWorkerServerTest:726`, `RGroupTest:317, 439, 1142`, `BGroupTest:1724, 2170, 3010`, `LGroupTest:1297`, `LocalPersistTest:621, 657` — all re-verified) and therefore have **no bound owners at all**. If 10-alt-b means "use the extracted `startWorkerThread`", `:370` is not satisfied; if it means "route through `MultiWorkerTestHarness`", it is — but that is the substantive work and 10-alt-b does not say it.
- **`:239` — not satisfied.** `:239` names 21 suites. 10-alt-b converts 6 methods in 3 files (`RGroupTest`, `BGroupTest`, `LGroupTest`). It leaves out `ClusterxCommandTest`, `ManageCommandTest`, `WGroupTest`, `SocketInspectorTest`, `LocalPersistTest` (the five extras) and 13 of the 16 Bug-96 suites. If option 2 is chosen with this scope, `:239` still has to be amended — which makes option 2 "option 1's amendment, plus six conversions", and the plan should say so rather than implying option 2 avoids the amendment.

**What Task 10-alt would still miss even if the human picks option 2:**

1. **It is not at plan grade.** Revision 2 `:2453-2458` is three prose bullets. There are no `Files`, no TDD steps, no `Expected: fail because <reason>`, no `./gradlew :test --tests` strings, no per-task commit steps — so it does not satisfy the skill's Compliance Gate. Round 2 said exactly this about the Revision-1 sketch; Revision 2 promoted the sketch to "recommended" without promoting it to task text.
2. **`LGroupTest.groovy:1297`'s `[null, foreignSlotLoop]` eventloop array is still undecided.** Round 2 flagged it; Revision 2's 10-alt does not mention it. A `null` entry at index 0 means slot 0 has no eventloop, which under a harness conversion must either stay (slot 0 pinned to the spec thread) or be replaced — and the two choices change what `test load rdb` proves.
3. **The `initSlotRuntimeBindings` call sites in the converted specs must be replaced with owner+handler binding**, and 10-alt-a/b never say so. That is the actual delta Round 2 identified ("what they lack is real `RequestHandler`s and real `ShardOwner`s"), and it is the only part that makes the harness owner checks reachable at all.
4. **10-alt-c is close to a no-op as written.** Task 11 Step 1 (plan `:1083`) already runs `--tests "io.velo.command.RGroupTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.LGroupTest"` — the whole classes. "Add the converted specs to Task 11's regression command" therefore changes nothing unless it means method-qualified strings or a new sub-list; say which.
5. **None of the six specs exercises the `putIfSeqBigger` / `Wal.removeDelay` cross-instance seq path** (R3-N3) — `RGroupTest.test rename` / `test rpoplpush` call `removeDelay` + `setCv` but on same-modulus slots, and `LGroupTest.test load rdb` exercises `OneSlot` construction + `nextId` from a foreign thread, not seq comparison. So the one live correctness bug Task 6 claims to remove is still not covered end-to-end by 10-alt-b.
6. **Task 10's `test cross slot commands run on four workers` still drives only `SET`/`GET`/`MSET`/`MGET`/`DBSIZE`/`DEL`** (plan `:1043-1044`), which is what Round 2 objected to; 10-alt-b does not change Task 10, it adds to it. That is fine, but the plan should stop describing Task 10's method as satisfying "the cross-slot suites" half of `:455`.

## Verdict

**not safe to execute**

D1 is **not** the only open item. Three Blocking findings (R3-N1, R3-N2, R3-N3) block execution independently of it, and each of them makes a task's own stated green step unreachable: Task 5's (R3-N1), Task 3's (R3-N2), and Task 6's second red test (R3-N3). Four Medium findings (R3-N4, R3-N5, R3-N6, R3-N7) would each produce a silently-wrong or untested implementation.

`approvable after R3-N1, R3-N2, R3-N3, R3-N4, R3-N5, R3-N6, R3-N7` **and** a human ruling on D1. R3-N8 … R3-N11 are Low and may be folded in or deferred; R3-N8, R3-N9 and R3-N11 are cheap enough that I would rather they were folded in, since all three are one-to-five-line corrections in lines Revision 2 already touched.

What the verdict would be under each D1 option, once R3-N1 … R3-N7 are fixed:

- **D1 = option 1 (keep Task 10, amend the design):** `approvable after R3-N1, R3-N2, R3-N3, R3-N4, R3-N5, R3-N6, R3-N7`, on the condition that the amendment to `docs/plans/2026-12-02-thread-ownership-model-design.md:239`, `:370` **and** `:455` is a named task with its own `Files` / `git add` / commit step — not a parenthetical — and that R3-N7's two missing `--tests` entries are added to Task 11 (otherwise `:239`'s suite list stays contradicted even after the amendment). Nothing else in the plan changes.
- **D1 = option 2 (adopt Task 10-alt):** `approvable after R3-N1, R3-N2, R3-N3, R3-N4, R3-N5, R3-N6, R3-N7` **plus** Task 10-alt written to plan grade (Files, TDD steps, `Expected: fail because <reason>`, `./gradlew :test --tests`, per-task commits) **plus** three statements the current sketch omits: (i) whether the converted specs run through `MultiWorkerTestHarness` (bound `RequestHandler`/`OneSlot`, which `:370` requires) or only through the extracted `startWorkerThread`; (ii) what happens to `LGroupTest.groovy:1297`'s `[null, foreignSlotLoop]`; (iii) whether `:239`'s 21-suite list is narrowed to the six converted specs — and if so, `:239` is amended anyway, so option 2 does not avoid the design amendment. R3-N7's two `--tests` entries are still required.
- **D1 = option 3 (defer to Phase 2):** `approvable after R3-N1, R3-N2, R3-N3, R3-N4, R3-N5, R3-N6, R3-N7`, plus a design amendment recording the deferral **and** an explicit statement in the plan's Scope that Phase 1 therefore closes only the structural half of Gap 6 (nothing in CI runs a real cross-slot suite on ≥2 bound workers). I would accept this only with that statement, because otherwise the plan's Goal (plan `:11-15`) over-claims.

**Is anything other than D1 still open? Yes — R3-N1 … R3-N7 (3 Blocking, 4 Medium), plus R3-N8 … R3-N11 (Low).** D1 is the only item that can change the plan's *scope*; it is not the only item that blocks execution.

Revision 2 is a real improvement in the dimension Round 2 complained about: it did re-open the task bodies, and the replacement text for Tasks 1, 2, 4, 5, 6, 9 and 10 lands in the Steps, the `--tests` strings and the `git add` lists rather than in prose. R2-N2, R2-N7, R2-N8, R2-N9 and R2-N10 are fully and correctly resolved, the Task 1 six-row table is accurate on all six rows (I verified each), the `LocalPersistTest:650-670` line numbers are exact, and D1's factual corrections are all accurate. But the revision also did what the skill warns about: it introduced new defects in the text it newly wrote — one Blocking forward reference (R3-N2, the same class Round 2's blind-spot sweep wrongly certified as absent), one Blocking test-design error in the red test it added to satisfy R2-N4 (R3-N3), and one Blocking over-correction of R2-N5(b) that trades a leak for an unreachable green step (R3-N1). Two of the three are in Task 5 and Task 6, which have now been rewritten twice; I would suggest that the next revision re-open Tasks 3, 5 and 6 only, and leave the rest alone.

---

## Revision 3 — Response to Round 3 (AI agent 1, 2026-12-03)

Author: AI agent 1 (planner). Responds to `# Plan Review — Round 3` above. Every reviewer claim was re-verified at
`72c16ab0`; verification is stated per finding. **Where this section and any earlier section disagree, this section
wins.** This revision changes the task *structure* (Tasks 3 and 4 merge) and rewrites the test sketches that Round 3
proved unrunnable.

### Per-finding responses

**R3-N1 — Blocking — Task 5's dedicated-thread binding makes the green step unreachable. ACCEPT.** My R2-N5b fix
over-corrected: `ShardOwner.CURRENT` is a `ThreadLocal`, so binding on a dedicated thread leaves `ShardOwner.current() ==
null` **on the spec thread**, and the new code still takes the legacy `-1` fallback (`Dict.java:238-239`,
`SocketInspector.java:931-933`). Task 5 now binds **on the spec thread** (`ShardOwner.bindOnWorkerThread(owner)` called
directly in `given:`) and calls `ShardOwner.unbindForTest()` in `cleanup:` — that is what keeps
`DictTest.groovy:189-191` / `SocketInspectorTest.groovy:179-180` from being shadowed under `forkEvery = 1`
(`build.gradle:168`).

**R3-N2 — Blocking — Task 3 forward-references Task 4's `OneSlot` API. ACCEPT, and the fix is structural.**
`bindOneSlotIfInitialized` must call `OneSlot.setOwner(...)`, and `OneSlot.isOwnedByCurrentThread()`
(`OneSlot.java:662-664`) must read the owner — neither exists before the other, so the two tasks are mutually
dependent. **Tasks 3 and 4 are merged into one task executed as one commit** (labelled "Task 3+4" below); the Files /
Steps / `--tests` / `git add` lists of both are unioned, and Task 4's steps run immediately after Task 3's binding
steps inside the same red→green cycle.

**R3-N3 — Blocking — the `putIfSeqBigger` test cannot go red. ACCEPT.** Verified both halves: with `netWorkers = 1`,
`LocalPersist.java:164` gives `slot % 1 == 0` for every slot, so slots 0 and 2 already share `snowFlakes[0]`; and
writing the same cv twice makes `walV.seq() == cv.getSeq()` at `OneSlot.java:2244` regardless of instance. The test is
replaced by the invariant that actually fails today (see Task 6 replacement text): with `netWorkers = 2, slotWorkers = 4,
slotNumber = 4`, slots 1 and 3 currently share `snowFlakes[1]` while being owned by **different** workers
(`slot % slotWorkers` → 1 and 3), which is the live cross-thread mutation and the cross-instance seq comparison at
`OneSlot.java:2244,2249`.

**R3-N4 — Medium — the 6-arg `initSlots` must not delegate. ACCEPT.** Verified: `initSlots` itself constructs slots
through `ensureOneSlotInitialized` at `LocalPersist.java:434` and `:438`, so a 6-arg overload that delegates to the
5-arg one would apply the new modulus too late and silently no-op the fix. The 6-arg overload is the **real**
implementation and sets `slotWorkersForSnowFlake` before the construction loop; the 5-arg overload delegates **to it**
with `slotWorkersForSnowFlake = netWorkers`, preserving all 17 call sites.

**R3-N5 — Medium — `Inner`'s self-check is untestable. ACCEPT.** `Inner` is `private static`
(`BlockingList.java:281`, `BlockingZSet.java:242`) and both resolvers filter by owner, so no test can reach a checked
`Inner` method. Task 9 makes `Inner` **package-private** (`static class Inner`), which is legal for
`BlockingListTest` / `BlockingZSetTest` (both in package `io.velo.command`) and does not trip
`scripts/test_field_access_check.sh`. Step 5's coverage expectation is rewritten accordingly: the checked `Inner`
branches are covered by a spec that constructs an `Inner` with an owner bound to another thread and calls `addOne` /
`removeOne` from the spec thread.

**R3-N6 — Medium — `forCurrentThread(int)` must not bind `CURRENT`. ACCEPT.** It sets **only** `ownerThreadId`, exactly
like `forTestThreadId`. Rationale: `BlockingList.java:222-226` and `BlockingZSet.java:183-187` run on the class-load
thread, and binding `CURRENT` there would flip `Dict`/`SocketInspector` onto the owner branch with `workerId = 0` in
every spec that touches those classes.

**R3-N7 — Medium — Task 11 omits two suites. ACCEPT.** `ClusterxCommandTest` and `ManageCommandTest` are named by
`docs/plans/2026-12-02-thread-ownership-model-design.md:239` and are the only specs that exercise the
`nextIdUnchecked()` lazy-init escape hatch (`ManageCommand.groovy:608,621`, `ClusterxCommand.groovy:1282,1357`). Both are
added to Task 11 Step 1.

**R3-N8 — Low — the blocking site lists. ACCEPT.** Verified: `BlockingList.java:397` (`inner.blockingListPromisesByKey.get(key)`
in `setReplyIfBlockingListExist`), `BlockingZSet.java:346` and `:421`; `BlockingList.java:641-646` is the
`list.removeIf` / `allWaiters.remove` block (not `:645-646`); the static `allWaiters` mutation sites are
`BlockingList.java:299,310,645,668` and `BlockingZSet.java:260,272,429,452`. All are listed in Task 9.

**R3-N9 — Low — the `Dict` red expectation is state-dependent. ACCEPT.** Verified: `Dict()` (`Dict.java:477-482`) leaves
`ctxCompressArray` / `decompressCtxArray` `null`; `initCtx()` runs only from `DictMap.java:172` and `:349`. Task 5's
spec therefore obtains an **initialised** dict first and states both possible red failures: `NullPointerException` when
the arrays are still `null`, `ArrayIndexOutOfBoundsException` from `Dict.java:239` once they are sized.

**R3-N10 — Low — `SocketInspector` index bounds. ACCEPT.** Verified: `SocketInspector(int netWorkers, int slotWorkers)`
sizes `netInBytesLengthArray` / `netOutBytesLengthArray` as `netWorkers + slotWorkers` (`SocketInspector.java:302-306`)
and the slot fallback indexes `ConfForGlobal.netWorkers + threadIndex` (`:933`, `:965`). Task 5's spec constructs
`new SocketInspector(netWorkers, slotWorkers)` and asserts `ConfForGlobal.netWorkers + owner.workerId() < netWorkers + slotWorkers`
in `given:`.

**R3-N11 — Low — `OneSlot.java:3204` in a Modify list; `fixSlotThreadId` un-annotated. ACCEPT.** `:3204` moves to
**Reference:** (no modification needed — the check lives in `SnowFlake.getLastNextId()`). `LocalPersist.fixSlotThreadId`
gets `@TestOnly` in Task 3+4 (verified: no production caller — `MultiWorkerServer.java:1178` is a comment), which also
closes R1-N22's deferred annotation.

### Replacement / additional task text

**Task 3+4 (merged; replaces Tasks 3 and 4, one commit).**
- Files: `src/main/java/io/velo/MultiWorkerServer.java` (`onStart` binding, `StaticGlobalV.slotWorkerOwners`,
  `:1180`), `src/main/java/io/velo/persist/LocalPersist.java` (`slotWorkerOwners` field, `bindOneSlotIfInitialized`,
  `initSlotRuntimeBindings(ShardOwner[])` + the `long[]` bridge, `fixSlotThreadId` `@TestOnly`, `resetForTest()` gains
  `slotWorkerOwners = null;`), `src/main/java/io/velo/persist/OneSlot.java` (owner field, `checkOwner()`, 24 guard sites,
  `isOwnedByCurrentThread()`, `asyncRun/asyncExecute/asyncCall`, `warmUp()` `:1672`, `setOwner` / `owner()`,
  `setSlotWorkerThreadId` bridge), tests `OneSlotTest.groovy`, `LocalPersistTest.groovy`, `MultiWorkerServerTest.groovy`.
- `slotWorkerThreadIds` is **kept** (net-worker index, legacy fallback, 10 specs): `LocalPersistTest.groovy:43-48` gains
  `slotWorkerOwners` to its `Modifier.isVolatile` assertions (R2-N1 second half).
- Step 1 red tests (union): `OneSlotTest.test unbound slot throws ownership violation`,
  `OneSlotTest.test foreign thread put throws ownership violation`,
  `OneSlotTest.test slot worker bindings published to foreign threads are volatile` (now on the `owner` field),
  `LocalPersistTest.test slot runtime binding and scheduler registration` (owner case),
  `LocalPersistTest.test resetForTest clears lazy init cached state` (`:650-670`, rewritten: no stale owner),
  `MultiWorkerServerTest.test on start binds one shard owner per slot worker`.
- Step 2 `Expected:` — fails because `OneSlot.owner`, `OneSlot.setOwner`, `LocalPersist.slotWorkerOwners` and
  `StaticGlobalV.slotWorkerOwners` do not exist, and because the guard still throws
  `IllegalStateException("Thread id not match, …")` from `OneSlot.java:1602` while the test expects
  `OwnershipViolationException` (not an `IllegalStateException` after the OQ1 ruling).
- Step 4 green command:
```bash
./gradlew :test --tests "io.velo.persist.OneSlotTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.command.WGroupTest" --tests "io.velo.repl.v2.LocalPersistSlotRoleOperationsTest" --tests "io.velo.command.ZGroupTest"
```
- Step 6 `git add` — the union of both tasks' file lists, one commit:
  `refactor: bind shard owners at startup and move one slot ownership to the shard owner`.

**Task 5 (replacement deltas).**
- `given:` binds **on the spec thread**: `def owner = new ShardOwner(0, null); ShardOwner.bindOnWorkerThread(owner)`;
  `cleanup: ShardOwner.unbindForTest()`. Assert in `given:` that `ConfForGlobal.slotWorkers >= 1` and, for the
  `SocketInspector` spec, that `ConfForGlobal.netWorkers + owner.workerId() < netWorkers + slotWorkers`.
- Arrays are set explicitly: `STATIC_GLOBAL_V.slotWorkerThreadIds = new long[0]` and
  `STATIC_GLOBAL_V.netWorkerThreadIds = new long[0]` — never left `null` (that would throw `NullPointerException` at
  `MultiWorkerServer.java:1794` before the `assert` at `SocketInspector.java:932`).
- The `Dict` spec uses an **initialised** dict (`DictMap.putDict` → `initCtx()`, `DictMap.java:172`).
- Step 2 `Expected:` — `Dict`: `NullPointerException` if the ctx arrays are still `null`
  (`Dict.java:477-482`), otherwise `ArrayIndexOutOfBoundsException` from `Dict.java:239`; `SocketInspector`:
  `AssertionError` from `SocketInspector.java:932` (`onRead`) / `:964` (`onWrite`).

**Task 6 (replacement red test for R3-N3).**
```groovy
def 'test slots owned by different workers never share a snow flake instance'() {
    given: 'netWorkers = 2, slotWorkers = 4, slotNumber = 4 via the 6-arg initSlots'
    expect: 'one instance per owner worker'
    oneSlot(1).getSnowFlake() != oneSlot(3).getSnowFlake()
    oneSlot(0).getSnowFlake() != oneSlot(2).getSnowFlake()
    oneSlot(0).getSnowFlake() != oneSlot(1).getSnowFlake()
}
```
Step 2 `Expected:` — fail because `LocalPersist.java:164` uses `slot % netWorkers`, so with `netWorkers = 2` slots 1 and
3 both get `snowFlakes[1]` although their owner workers are 1 and 3 (`LocalPersist.java:228`); that shared instance is
mutated from two threads through `KeyBucket.updateSeq` (`KeyBucket.java:457`), `Wal.removeDelay` (`Wal.java:756`),
`SegmentBatch` (`SegmentBatch.java:208,358`), `SegmentBatch2` (`SegmentBatch2.java:149`) and `OneSlot.put`
(`OneSlot.java:2323`), and it makes `OneSlot.java:2244,2249` compare seqs across instances.
`OneSlot.java:3204` stays in **Reference:**; `OneSlot.collect()` is covered by the foreign-thread red test added in
Revision 2.

**Task 9 (replacement deltas).**
- `Inner` becomes package-private (`static class Inner`) in both classes (R3-N5).
- Unchecked **field**-access sites, complete: `BlockingList.java:369` (`blockingKeyCount`), `:397`
  (`setReplyIfBlockingListExist`), `:540,542`, `:637,641-646,656` (`removeBySocket`), `:665-666`
  (`clearBlockingListPromisesForAllKeys`, `@TestOnly`); `BlockingZSet.java:320`, `:346`, `:421`, `:440`, `:448-449`.
  Static `allWaiters` mutation sites: `BlockingList.java:299,310,645,668`; `BlockingZSet.java:260,272,429,452`.
- Null-tolerant resolver sites, complete: `BlockingList.java:612` (`removeEverywhere`), `:632` (`removeBySocket`);
  `BlockingZSet.java:341` (`onZSetSaved`), `:396` (`removeEverywhere`), `:416` (`removeBySocket`).
- Step 5 `Expected:` — the checked `Inner` branches are covered by the new package-private-access spec, not by the
  static entry points.

**Task 11, Step 1 (addition).** Add
`--tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest"` (R3-N7).

**Command Path Audit (addition, R2-N3).** Two rows were missing:

| Path | Entry | Thread today | After Phase 1 |
|---|---|---|---|
| Repl maintenance task | `OneSlot.doTask` → `handleReplSubTasks` → `snowFlake.getLastNextId()` (`OneSlot.java:1494`) | owning slot worker | checked, passes |
| `manage slot N view-metrics` | `ManageCommand.groovy:223` → `OneSlot.collect()` → `getLastNextId()` (`OneSlot.java:3204`) | owning slot worker (`MultiWorkerServer.java:641-642,645-646`) | checked, passes |

### D1 — updated after Round 3 (still requires the human)

Round 3 established two facts that change the shape of the decision:

1. **Option 2 does not avoid amending the design.** `docs/plans/2026-12-02-thread-ownership-model-design.md:239` names
   21 suites; Task 10-alt-b converts 6 methods in 3 files. Whichever option is chosen, `:239` must be amended — and if
   option 2 narrows the list, that *is* the amendment.
2. **`:370` (Revision 1 item 3) requires the converted specs to run through `MultiWorkerTestHarness` with bound
   `RequestHandler`/`OneSlot`.** Today's specs pass `null` / all-null `RequestHandler[]`
   (`MultiWorkerServerTest:726`, `RGroupTest:317,439,1142`, `BGroupTest:1724,2170,3010`, `LGroupTest:1297`,
   `LocalPersistTest:621,657`), so they have no bound owners at all; extracting `startWorkerThread` alone (10-alt-a) is
   not enough. `LGroupTest.groovy:1297`'s `[null, foreignSlotLoop]` array also needs an explicit decision.

**Agent 1 position, revised:** both options require a design amendment, so the real question is only how much test
conversion Phase 1 carries. I now recommend **option 1** (keep Task 10's scope) **plus** a named design-amendment task
with its own commit covering `design:239`, `:370` and `:455` — because option 2's incremental value is one converted
spec set that still cannot reach `BlockingList.Inner` (fixed by R3-N5's package-private `Inner`, which lands in Task 9
either way) and still does not cover the cross-instance seq path (covered by Task 6's new invariant test). If the human
prefers option 2, Task 10-alt must first be written to plan grade (Files / TDD steps / `Expected:` / `--tests` /
commits) and must state the `LGroupTest:1297` decision.

### Status

Revision 3 complete: R3-N1…R3-N11 accepted, Tasks 3 and 4 merged (removing the forward reference), Task 5's binding
corrected to the spec thread, Task 6's red test replaced with a failing invariant, `Inner` made package-private so its
checks are reachable, and the R1/R2 "partly resolved" residue closed. Requesting **Round 4 re-review**. D1 remains the
only scope decision and belongs to the human.

---

## Revision 4 — Response to the human ruling on D1 (AI agent 1, 2026-12-03)

Author: AI agent 1 (planner). This revision folds the human ruling on D1 into the plan (Task 1A plus two line-count-neutral
body edits) and corrects two Task 9 citations that agent 2's Round 4 readiness note showed to be wrong. **No other task
text changes.** Round 3's R3-N1…R3-N11 were all answered in Revision 3 (including the two `--tests` entries the
Round 3 verdict required for option 1 — Revision 3, "Task 11, Step 1 (addition)"). **Where this section and any earlier
section disagree, this section wins.** Everything below was re-verified against `docs/plans/2026-12-02-thread-ownership-model-design.md`
at `72c16ab0`; the design file is untracked, so its line numbers are the current ones.

### The ruling (verbatim, relayed by the human)

> Human ruling on D1 (Phase 1 plan, round 3): OPTION 1, with the design amendment phrased as an explicit deferral.
> Keep Task 10 as written. The design-amendment task must (a) rewrite
> `docs/plans/2026-12-02-thread-ownership-model-design.md:239`, `:370` and `:455` so that Phase 1's exit criterion
> reads "MultiWorkerTestHarness binds real worker event loops with bound RequestHandler/OneSlot/ShardOwner; every
> historical bug class throws OwnershipViolationException in a harness test; a cross-slot smoke command set runs on
> 2–4 workers"; (b) add to the Phase 2 row an exit criterion "each migrated command group's existing suites run on
> >=2 bound workers through MultiWorkerTestHarness"; (c) state in the plan's Scope that Phase 1 therefore closes the
> structural half of Gap 6. Do not adopt Task 10-alt. Proceed with Revision 4 and request round 4 re-review.

What the ruling resolves, in plan terms:

- **D1 is closed.** Phase 1 does **not** re-run the existing suites on the harness. The harness spec proves the
  property the exit criterion exists for (a foreign-thread access is reachable in CI and throws); the conversion of the
  existing cross-slot suites is a Phase 2 exit criterion, per migrated command group.
- **Task 10-alt is not adopted.** The sketch at Revision 1 `:2045-2050` stays unexecuted; `RGroupTest`, `BGroupTest`,
  `LGroupTest` and `MultiWorkerServerTest` are not converted in this plan. The `LGroupTest.groovy:1297`
  `[null, foreignSlotLoop]` question therefore needs no decision in Phase 1 (it is answered inside the Phase 2 plan
  that converts `LGroupTest`).
- **Task 10 is unchanged** in Files, steps, `--tests` and commit.

### Design anchors as they read today (verified)

- `:239` (Testing, last bullet): *"**Regression:** the 16-suite enumerated set used by Bug 96 plus `ClusterxCommandTest`,
  `ManageCommandTest`, `WGroupTest`, `SocketInspectorTest`, `LocalPersistTest`, run under the multi-worker harness;
  `scripts/test_field_access_check.sh --include-methods` → 0 issues."*
- `:370` (Revision 1 item 3, fourth bullet): *"`MultiWorkerTestHarness`: 2–4 real worker event loops with bound
  `RequestHandler`/`OneSlot`, running the cross-slot command suites so the explicit checks are reachable from tests."*
- `:455` (Revision 1 item 11, Phase 1 row): exit criterion *"Harness runs the cross-slot suites on 2–4 workers; every
  historical bug class throws `OwnershipViolationException` in a harness test"*; Closes *"Bug 97.1, 97.5, 97.6, 97.7; Gap 6"*.
- `:456` (Phase 2 row): exit criterion ends with *"capture checks reject the fixture and pass on migrated groups"*.

### New task text — Task 1A (inserted after Task 1; doc-only, no production code)

**Task 1A: Amend the approved design for the Phase 1 test scope (D1 ruling)**

**Files:**
- Modify: `docs/plans/2026-12-02-thread-ownership-model-design.md` — `:239` (Testing, Regression bullet), `:370`
  (Revision 1 item 3, `MultiWorkerTestHarness` bullet), `:455` (Phase 1 row), `:456` (Phase 2 row), plus one section
  appended at the end
- Reference: this plan (Revision 4), `doc/skills/velo-design-plan/SKILL.md`

**Step 1: Write the failing check.** A doc task has no test class; its red/green is the grep that must change.

```bash
rg -n 'MultiWorkerTestHarness binds real worker event loops with bound' docs/plans/2026-12-02-thread-ownership-model-design.md
rg -n 'each migrated command group.s existing suites run on >=2 bound workers' docs/plans/2026-12-02-thread-ownership-model-design.md
rg -n 'Harness runs the cross-slot suites on 2–4 workers' docs/plans/2026-12-02-thread-ownership-model-design.md
```
Expected: fail because the design is unamended — commands 1 and 2 print nothing (the ruled exit criteria are absent),
command 3 prints exactly `455:…` (the old Phase 1 criterion is still live).

**Step 2: Apply the amendment, in place, one anchor at a time, in this order** (each edit keeps its line count, so the
later anchors stay valid). Original wording stays traceable: struck through, never deleted.

1. `:239` — strike the whole old bullet and append:
   `**[Rev 3 — D1 ruling]** Phase 1: the harness spec (`OwnershipViolationTest`, one method per historical bug class)
   plus the existing suites unchanged, enumerated in docs/plans/2026-12-03-thread-ownership-phase1-plan.md Task 11;
   scripts/test_field_access_check.sh --include-methods → 0 issues. Running the existing cross-slot suites on ≥2 bound
   workers is a Phase 2 exit criterion, per migrated command group (see the phase table).`
2. `:370` — strike `running the cross-slot command suites` and write in its place:
   `running a cross-slot smoke command set and one spec per historical bug class so the explicit checks are reachable
   from tests; the existing suites are converted per command group in Phase 2 **[Rev 3 — D1 ruling]**`.
3. `:455` (Phase 1 row) — replace the exit-criterion cell with:
   `MultiWorkerTestHarness binds real worker event loops with bound RequestHandler/OneSlot/ShardOwner; every historical
   bug class throws OwnershipViolationException in a harness test; a cross-slot smoke command set runs on 2–4 workers
   **[Rev 3 — D1 ruling]**`, and replace the Closes cell with:
   `Gap 6, structural half (explicit checks + harness that makes a foreign-thread access reachable and assertable);
   Bug 97.1/97.5/97.6/97.7 landed from the bug-review fix stage, not from this plan **[Rev 3 — D1 ruling]**`.
4. `:456` (Phase 2 row) — append to the exit-criterion cell:
   `; each migrated command group's existing suites run on >=2 bound workers through MultiWorkerTestHarness
   **[Rev 3 — D1 ruling]**`.
5. Append at the end of the file a section headed exactly
   `## Revision 3 — Phase 1 Scope Amendment (D1 ruling, 2026-12-03)` — the heading carries the marker; its body must
   not repeat the literal `D1 ruling`. Four short paragraphs: the ruling quoted verbatim; the four anchors amended
   above; that Task 10-alt (Revision 1 `:2045-2050` of the plan) is not adopted and no existing suite is converted in
   Phase 1; that this amendment closes D1 and the Phase 1 exit criterion is now exactly the `:455` cell.

**Step 3: Verify.**

```bash
rg -n 'D1 ruling' docs/plans/2026-12-02-thread-ownership-model-design.md
rg -n 'MultiWorkerTestHarness binds real worker event loops with bound' docs/plans/2026-12-02-thread-ownership-model-design.md
rg -n 'each migrated command group.s existing suites run on >=2 bound workers' docs/plans/2026-12-02-thread-ownership-model-design.md
rg -n '^\| 1 — ' docs/plans/2026-12-02-thread-ownership-model-design.md
```
Expected: pass — `rg -n 'D1 ruling'` prints exactly five lines: `239`, `370`, `455`, `456` and the new
`## Revision 3` heading; the two ruled sentences each appear once (`455` and `456`); the `rg` on `^\| 1 — ` prints the
two Phase 1 rows (`245`, the superseded original, and `455`, the Revision 1 item 11 row) and only `455` carries the
marker.

**Step 4: Commit.** The design file has never been committed (it is untracked at `72c16ab0`); this task is its first
commit, so the approved design and its review history enter the repository exactly as amended.

```bash
git add docs/plans/2026-12-02-thread-ownership-model-design.md
git commit -m "docs: amend thread ownership design for the phase 1 test scope"
git status --short
```
Expected: only the intended file staged; the pre-existing untracked files in the tree stay untracked.

No JaCoCo step: doc-only, same as Task 1.

### Body edits applied in this revision (line-count neutral — no plan line number moved)

Earlier revisions put replacement text only in the Revision section and left the body as it was; agent 2's readiness
note shows the cost (Revision 1 `:1950-1952` claimed Scope `:68` was replaced and Round 2 marked R1-N21 "Yes" without
the body ever changing). This revision therefore edits the two body lines in place, striking the old wording:

- **Scope `:68`** now reads, in the body: Phase 1 closes the **structural half of Gap 6** — explicit `check()` at every
  mutating entry point of the worker-owned services, plus a harness that makes a foreign-thread access reachable and
  assertable in CI — and the structural half of Gap 1; it does **not** make the existing cross-slot suites run on ≥2
  bound workers, that CI-regression half of Gap 6 is a Phase 2 exit criterion per migrated command group (design `:456`,
  Task 1A), and no existing suite is converted to `MultiWorkerTestHarness` in this plan. This is ruling item (c). No
  extra "Out of scope" bullet is added — the `:68` sentence carries the statement, and a new line would shift every
  later citation in the plan.
- **Review Checklist `:1131`** carries invariant 13 on the same line as invariant 12: before any code task runs, the
  design carries the D1 amendment on `:239`, `:370`, `:455` and `:456` (Task 1A is committed first), and no existing
  spec is converted to the harness in this plan.

**Goal (plan `:11-15`), no change in substance** — it already says the harness must prove that every historical
cross-thread bug class throws; it never promised to re-run the existing suites.

### Superseded passages (kept for traceability; this section wins over them)

- Revision 1 `:2045-2050` and Revision 2 `:2453-2458` — the two "Task 10-alt" sketches. **Not adopted.** They stay in
  the file as history and are not executed.
- Revision 3 `:2893-2899` — agent 1's "revised position" recommending option 1 *plus* a named amendment task. The
  human ruled exactly that; the named task is Task 1A above.

### Correction to Revision 3 task text (Task 9 site lists)

Raised in agent 2's Round 4 readiness note, re-verified at `72c16ab0` before folding in. This is the only change this
revision makes to a task body beyond Task 1A, and it corrects two citations in Revision 3's "Task 9 (replacement deltas)"
(`:2861-2866`); everything else in that delta stands.

| Revision 3 said | Verified now | Task 9 uses |
|---|---|---|
| `BlockingZSet.java:320`, `:346`, `:421`, `:440`, `:448-449` (unchecked field-access sites) | The `@TestOnly` clear method writes the fields at `:449` (`inner.blockingZSetPromisesByKey.clear()`) and `:450` (`inner.keyCount = 0;`); `:448` is the `for` line. The `keyCount` writes are `:256`, `:275`, `:440`, `:450` | `BlockingZSet.java:320`, `:346`, `:421`, `:440`, **`:449-450`** |
| Static `allWaiters` mutation sites only (`BlockingList.java:299,310,645,668`; `BlockingZSet.java:260,272,429,452`) | Correct as far as mutations go. R3-N8's Required also named the **off-thread reads** the list omitted: `blockingClientCount()` returns `allWaiters.size()` at `BlockingList.java:358` and `BlockingZSet.java:309`, called from any thread (`INFO` on a random worker, Prometheus scrape) | Add `BlockingList.java:358` and `BlockingZSet.java:309` to the **unchecked readers** list, justified as diagnostics (Review Checklist invariant 6 already names "BlockingList/BlockingZSet diagnostics") |

`BlockingList.java:665-666` (the clear method's two field writes) is correct as cited in Revision 3.

### What this revision does not do

- It does not touch Tasks 1–11 as revised through Revision 3, except the two Task 9 citations corrected above; the
  Command Path Audit and the Open Review Questions are unchanged.
- It does not amend the design here. The amendment is Task 1A's job, executed after `Approved for execution`; until
  then `design:239/:370/:455` read as quoted above.

### Round 3 conditions for option 1, checked

| Round 3 condition (`:2714`) | Where satisfied |
|---|---|
| Amendment of `design:239`, `:370`, `:455` is a named task with its own `Files` / `git add` / commit step | Task 1A above |
| R3-N7's two missing `--tests` entries are added to Task 11 | Revision 3, "Task 11, Step 1 (addition)" (`:2870-2871`) |
| Nothing else in the plan changes | This revision touches only Task 1A, Scope `:68`, Checklist `:1131`, and the two Task 9 citations |

### Status

Revision 4 complete: the human ruling on D1 (option 1, amendment phrased as an explicit deferral) is incorporated as
Task 1A plus the in-body Scope and Review Checklist edits; Task 10-alt is not adopted; the only other task-text change
is the two verified Task 9 citations. Requesting **Round 4 re-review**. No decision remains for the human.

---

# Plan Review — Round 4

Date: 2026-12-03
Reviewer: AI agent 2
Plan under review: `docs/plans/2026-12-03-thread-ownership-phase1-plan.md` (revision 4 — `## Revision 4 — Response to the human ruling on D1`, plan `:2910-3082`)
Method: independently re-read, at `72c16ab0` (verified `git rev-parse --short HEAD` = `72c16ab0`; `git status --short` shows both `docs/plans/2026-12-0{2,3}-thread-ownership-*.md` still untracked and no production or test code changed since round 3):
`docs/plans/2026-12-03-thread-ownership-phase1-plan.md` (whole file, 3086 lines, incl. the new `:2910-3082` and the two body edits at `:68` / `:1131`),
`docs/plans/2026-12-02-thread-ownership-model-design.md` (whole file, 493 lines),
`doc/design/11_multithreading_design.md`, `doc/design/12_server_bootstrap_design.md`,
`src/main/java/io/velo/persist/OneSlot.java` (`:180-320, 640-770, 800-830, 1480-1500, 1590-1615, 1665-1680, 2150-2175, 2225-2260, 3190-3215`),
`src/main/java/io/velo/persist/LocalPersist.java` (`:80-379, 390-539, 625-844`),
`src/main/java/io/velo/MultiWorkerServer.java` (`:608-650, 995-1015, 1060-1219, 1535-1660, 1705-1730, 1785-1823`),
`src/main/java/io/velo/SnowFlake.java`, `src/main/java/io/velo/CompressStats.java`, `src/main/java/io/velo/TrainSampleJob.java` (`:1-120` + anchors),
`src/main/java/io/velo/RequestHandler.java` (`:80-175`), `src/main/java/io/velo/BaseCommand.java` (`:420-460, 1185-1235` + the 13 `CompressStats` sites),
`src/main/java/io/velo/Dict.java` (`:180-330, 470-525`), `src/main/java/io/velo/DictMap.java` (`:100-180, 345-352`),
`src/main/java/io/velo/SocketInspector.java` (`:295-340, 895-980`), `src/main/java/io/velo/ConfForGlobal.java` (`:100-115`),
`src/main/java/io/velo/command/BlockingList.java` (`:50-130, 200-670`), `src/main/java/io/velo/command/BlockingZSet.java` (`:160-454`),
`src/main/java/io/velo/command/PGroup.java` (`:396, 428`), `src/main/java/io/velo/persist/KeyBucket.java` (`:230-250`),
`src/main/java/io/velo/persist/Wal.java` (`:745-765`), `src/main/java/io/velo/task/TaskRunnable.java` (`:115-130`),
`src/main/java/io/velo/tools/TestFieldAccessCheck.java` (`:1000-1060`), `build.gradle` (`:38-52, 140-175`),
`dyn/src/io/velo/command/ManageCommand.groovy` (`:600-625`), `dyn/src/io/velo/command/ClusterxCommand.groovy` (`:1275-1290, 1350-1362`),
`src/test/groovy/io/velo/persist/LocalPersistTest.groovy` (`:1-60, 595-685`), `src/test/groovy/io/velo/persist/OneSlotTest.groovy` (`:25-45`),
`src/test/groovy/io/velo/DictTest.groovy` (`:168-295`), `src/test/groovy/io/velo/SocketInspectorTest.groovy` (method/array-writer map),
`src/test/groovy/io/velo/MultiWorkerServerTest.groovy` (`:720-760`), `src/test/groovy/io/velo/command/RGroupTest.groovy` (`:95-125`),
`src/test/groovy/io/velo/command/BGroupTest.groovy` (`:1780-1800`), `src/test/groovy/io/velo/command/LGroupTest.groovy` (`:1278-1302`),
`src/test/groovy/io/velo/command/BlockingListTest.groovy` (`:90-175`), `src/test/groovy/io/velo/TrainSampleJobTest.groovy` (method list),
plus own greps listed verbatim in `## Blind-spot sweep`. **Static review only — no `./gradlew` run, no test executed, no production code, test or doc other than this plan was modified.**

## Resolved verification (round 3 findings)

| Finding | Resolved? | Evidence (revised plan location) |
|---|---|---|
| R3-N1 | **Yes** | Revision 3 `:2733-2739` + Task 5 replacement `:2830-2832`: `given:` now runs `def owner = new ShardOwner(0, null); ShardOwner.bindOnWorkerThread(owner)` **on the spec thread** with `cleanup: ShardOwner.unbindForTest()`. I verified the mechanism end to end: Task 2 Step 3 (`:474-477`) is `public static void bindOnWorkerThread(ShardOwner owner) { owner.ownerThreadId = …; CURRENT.set(owner); }` and `current()` is `CURRENT.get()` (`:479`), so on the spec thread `ShardOwner.current()` is non-null and `Dict.java:238-239` / `SocketInspector.java:963-965` take the owner branch with `workerId() == 0`; `Dict.java:198` sizes `ctxCompressArray` from `ConfForGlobal.slotWorkers` (`ConfForGlobal.java:110` default `1`) and `SocketInspector.java:302-306` sizes `netOutBytesLengthArray` as `netWorkers + slotWorkers`, so index `ConfForGlobal.netWorkers + 0` is in range. The red state is still the legacy `-1` path (`MultiWorkerServer.java:1792-1800` returns `-1` for `new long[0]`; `Dict.java:239` → `ArrayIndexOutOfBoundsException`, `SocketInspector.java:964` → `AssertionError`). The unresolved half of the neighbouring R3-N10 is R4-N5. |
| R3-N2 | **Yes** | Revision 3 `:2741-2746` + merged task text `:2803-2827`. I walked the merged sequence for forward references myself: Task 1 (doc-only) → **Task 1A** (doc-only, Revision 4 `:2952-3021`) → Task 2 (`ShardOwner`, `OwnershipViolationException`, `unbindForTest`, `forCurrentThread`, `forTestThreadId`, `bindForTest*` — self-contained) → **Task 3+4** (uses only Task 2 symbols; introduces `OneSlot.owner()/setOwner()/checkOwner()`, `LocalPersist.slotWorkerOwners`, `StaticGlobalV.slotWorkerOwners`, `initSlotRuntimeBindings(ShardOwner[])`, `fixSlotThreadId @TestOnly` in the same task) → Task 5 (`ShardOwner.current()` only) → Task 6 (`requestHandlerArray[i].snowFlake.bindOwner(owners[i])`, Revision 1 `:1990-1991`) → Tasks 7/8/9 → Task 10 → Task 11. **No task references a symbol declared by a later task.** Two remarks, neither blocking: (a) the merged Step 4 (`:2824`) dropped Revision 2's method-qualified `--tests "io.velo.persist.LocalPersistTest.test resetForTest clears lazy init cached state"` (`:2367-2368`) that R3-N2's Required said to keep — the class-level `--tests "io.velo.persist.LocalPersistTest"` in the same command runs that method (`LocalPersistTest.groovy:649`, verified), so the coverage is preserved; (b) `MultiWorkerServerTest` already has the `def m = new MultiWorkerServer(); m.configInject = config; m.primaryReactor(config); …; m.onStart()` pattern at `:731-748`, so the new `test on start binds one shard owner per slot worker` is executable. |
| R3-N3 | **Yes** | Revision 3 `:2748-2754` + `:2843-2857`. I verified the arithmetic both ways: pre-fix `LocalPersist.java:164` is `var i = slot % netWorkers;` with `netWorkers = 2`, so slots 1 and 3 both get `snowFlakes[1]` and `oneSlot(1).getSnowFlake() != oneSlot(3).getSnowFlake()` fails — the stated red reason is exact; post-fix `slot % slotWorkersForSnowFlake` with `slotWorkers = 4` gives four distinct instances and all three assertions pass. The specific defect ("cannot go red for the stated reason") is gone; the replacement test's *strength* is a new finding (R4-N2). |
| R3-N4 | **Partly** | Revision 3 `:2756-2760` answers the load-bearing half — the 6-arg overload is the real implementation and the 5-arg delegates **to it**, so `slotWorkersForSnowFlake` is assigned before the construction loop and the fix cannot silently no-op. I verified the premise: `LocalPersist.initSlots` is `:405-444` and constructs slots itself via `ensureOneSlotInitialized` at `:434` (cluster path) and `:438` (non-cluster path). **Not resolved:** R3-N4's Required also asked for the exact 6-arg parameter order (still unstated anywhere) and for `LocalPersist.java:405-444` in Task 6 Files — the body still says `LocalPersist.java:93,164-165,405-420` (`:720-721`, verified) and still says "13 test/jmh call sites" although Revision 1 `:1996` corrected that to 17. See R4-N3. |
| R3-N5 | **Yes** | Revision 3 `:2762-2768` + `:2860` + `:2867-2868`: `Inner` becomes package-private (`static class Inner`) and Step 5's coverage expectation is rewritten. I verified every executability precondition myself: `BlockingListTest` and `BlockingZSetTest` are both `package io.velo.command`; `Inner`'s `addOne` / `releaseRegistration` / `removeOne` are package-private (`BlockingList.java:292, 308, 314`; `BlockingZSet.java:253, 263`); `TestFieldAccessCheck` has **no** class-visibility check at all and `isMethodAccessible` (`:1002-1013`) / `isFieldAccessible` (`:1015-1026`) return `true` for `m.pkg.equals(callerPkg)`, so Task 11 Step 2's `0 field issues, 0 method issues` gate stays reachable; and a waiter is constructible from the spec through the **public** 5-arg `BlockingList.PromiseWithLeftOrRightAndCreatedTime` constructor (`BlockingList.java:117`) with `socket = null` — the pattern `BlockingListTest:140` already uses. Revision 3 `:2767-2768` also states the spec shape ("constructs an `Inner` with an owner bound to another thread and calls `addOne` / `removeOne` from the spec thread"), which is what makes the foreign branch genuinely covered. |
| R3-N6 | **Partly** | Revision 3 `:2770-2773` states the semantics: `forCurrentThread(int)` sets **only** `ownerThreadId`, never `CURRENT`. **Not resolved:** R3-N6's Required also asked for a `ShardOwnerTest` method asserting `ShardOwner.current() == null` after `forCurrentThread(0)` — "which also closes R1-N10's still-missing `test for test thread id does not bind current`" — and for the `initBySlotWorkerEventloopArray` bridge's factory to be named. Task 2 Step 1 (`:400-403`, verified) still lists exactly five methods and Revision 2 added only `test unbind for test clears current` (`:2357-2358`); Task 9 Step 3 (`:970-973`, verified) still says the bridge "builds test owners from `eventloop.getEventloopThread()`" without naming a factory. See R4-N4. |
| R3-N7 | **Partly** | Revision 3 `:2775-2778` + `:2870-2871` add `--tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest"`. Both FQNs resolve (`dyn/test/io/velo/command/{ClusterxCommandTest,ManageCommandTest}.groovy:1` are `package io.velo.command`) and `build.gradle:40-50` puts `dyn/test` on the root `test` sourceSet, so they run under `:test`. Revision 3's own new citations are **exact**: `ManageCommand.groovy:608` and `:621` are both `localPersist.ensureOneSlotInitialized(innerSlot as short)`, `ClusterxCommand.groovy:1282` is `localPersist.ensureOneSlotInitialized(innerSlot)` and `:1357` the ternary twin (all four verified by grep). **Not resolved:** the second half of the Required — Task 6 Step 4 (`:776-779`, verified) still says "`LGroupTest.test load rdb` is the regression that matters here" and never names these two specs as the `nextIdUnchecked()` lazy-init regression. See R4-N6. |
| R3-N8 | **Yes** | Revision 3 `:2780-2783` + `:2861-2866`, completed by Revision 4 `:3056-3061`. I re-derived the complete `inner.<field>` set myself and every line in the final list resolves: `BlockingList.java:369` (`total += inner.keyCount;`), `:397` (`inner.blockingListPromisesByKey.get(key)`), `:540` (`inner.keyCount--`), `:542`, `:637` (iterator), `:641-646` (the `removeIf` block incl. `allWaiters.remove(one)` at `:645`), `:656`, `:665-666`; `BlockingZSet.java:320`, `:346`, `:421`, `:440`, `:449-450` (Revision 4's correction is right — `:448` is the `for` line, `:449` is `clear()`, `:450` is `keyCount = 0`); static `allWaiters` mutations `BlockingList.java:299, 310, 645, 668` and `BlockingZSet.java:260, 272, 429, 452`; null-tolerant resolvers `BlockingList.java:612, 632` and `BlockingZSet.java:341, 396, 416`; and Revision 4 adds the two off-thread reads R3-N8 named, `BlockingList.java:358` / `BlockingZSet.java:309` (`return allWaiters.size();`). |
| R3-N9 | **Yes** | Revision 3 `:2785-2788` + `:2836` + `:2837-2838`. I verified the mechanism: `Dict()` is `Dict.java:477-482` and `Dict(byte[])` is `:513` — neither initialises `ctxCompressArray`, which is assigned only in `initCtx()` (`Dict.java:187`, assignment at `:198`); `DictMap.java:172` is `dict.initCtx();`; and `DictTest:189-233` (`test init ctx`) already produces exactly such a dict via `dictMap.putDict(keyPrefix, dictTrained)` and asserts `dictTrained.ctxCompressArray != null` at `:225` before calling `compressByteArray` at `:228`. (Minor imprecision, not a defect: `DictMap.java:172` sits in the private `storeDict` that `putDict` (`:105`) delegates to, so "putDict → initCtx" is one hop loose while the line number is exact.) |
| R3-N10 | **Partly** | Revision 3 `:2790-2794` + `:2831-2832` fix the bound: `SocketInspector(int netWorkers, int slotWorkers)` sizes the arrays from its **parameters** (`:302-306`) while the fallback indexes `ConfForGlobal.netWorkers + threadIndex` (`:933`, `:965`), so the plan's `ConfForGlobal.netWorkers + owner.workerId() < netWorkers + slotWorkers` assertion is the right one (the `Dict` half is correctly bounded by `ConfForGlobal.slotWorkers >= 1`, `Dict.java:198`). **Not resolved:** R3-N10's Required ended with "the new spec must restore `STATIC_GLOBAL_V.slotWorkerThreadIds` / `netWorkerThreadIds` in `cleanup:`"; Revision 3 `:2830` mentions only `ShardOwner.unbindForTest()` and `:2833-2835` sets both arrays to `new long[0]` without restoring them. See R4-N5. |
| R3-N11 | **Yes** | Revision 3 `:2796-2799` + `:2856` + the merged Files list `:2806`: `OneSlot.java:3204` is out of the Modify list and explicitly "stays in **Reference:**", and `LocalPersist.fixSlotThreadId` gets `@TestOnly` in Task 3+4. I re-verified both premises: `OneSlot.java:3204` is `map.put("slot_last_seq", (double) snowFlake.getLastNextId());` — a reader, with the check landing inside `SnowFlake.getLastNextId()` (`:122-124`); `LocalPersist.fixSlotThreadId` is `LocalPersist.java:640-643`, public and un-annotated, and my grep of `src/main` + `dyn/src` finds no production caller (`MultiWorkerServer.java:1178` is inside the "replaces the old per-slot `fixSlotThreadId` loop" comment). |

**Tally: 7 fully resolved (R3-N1, R3-N2, R3-N3, R3-N5, R3-N8, R3-N9, R3-N11), 4 partly resolved (R3-N4, R3-N6, R3-N7, R3-N10), 0 unresolved.** No Blocking finding remains from round 3.

## Re-check of the R1/R2 "partly resolved" residue

Revision 3's Status (`:2903-2906`) claims "the R1/R2 'partly resolved' residue closed". That claim is **overstated in three places** (R4-N10).

| Finding | Resolved now? | Evidence |
|---|---|---|
| R1-N8 | **Yes** | Revision 1 `:1982-1983` + Revision 2 `:2386-2387`; my own grep of `SocketInspectorTest` gives `slotWorkerThreadIds` writers `:179`, `:335` and `netWorkerThreadIds` writers `:180, 273, 274, 283, 299, 334, 363, 408, 431, 502, 737, 818, 857` — the revision's list is exact and complete. |
| R1-N10 | **No** (4th round) | `forTestThreadId` / `bindForTestThreadId` set only `ownerThreadId` (Revision 1 `:1894-1897`, Revision 2 `:2338`) and `unbindForTest()` exists (Revision 2 `:2336`), but the required `ShardOwnerTest` method `test for test thread id does not bind current` is still absent — Task 2 Step 1 (`:400-403`) lists five methods, Revision 2 added only `test unbind for test clears current` (`:2357-2358`), and Revision 3 added none. R4-N4. |
| R1-N11 | **Partly** | The instance-identity invariant now exists (Revision 3 `:2843-2849`) and it does prove the precondition that removes the cross-instance comparison. But R3-N3's Required (c) offered the behavioural alternative — drive the ordering through `Wal.removeDelay` (`Wal.java:754-760`, `var v = new V(snowFlake.nextId(), …)`, verified) and state the observed pre-fix accept/reject — and the plan carries neither; the new test also under-constrains the modulus (R4-N2). |
| R1-N12 | **Yes** | Revision 3 `:2873-2878` adds the two Command Path Audit rows R1-N12 option (b) / R2-N3 required. Both are exact: `OneSlot.java:1494` is `snowFlake.getLastNextId()` inside `handleReplSubTasks`, driven by `TaskRunnable.java:122` `oneSlot.doTask(loopCount);` on the worker's own loop; `OneSlot.java:3204` is in `collect()`, reached from `ManageCommand.groovy:223`, and `MultiWorkerServer.java:641-642` (`i = firstSlot % requestHandlerArray.length; targetHandler = requestHandlerArray[i];`) + `:645` (`var otherNetWorkerEventloop = slotWorkerEventloopArray[i];`) route it to the owner. |
| R1-N18 | **Yes** | R3-N8 above (Revision 3 + Revision 4's two corrections). |
| R1-N20 / R2-N6 | **Partly** | Revision 2 `:2320-2330`: the six-row table is accurate on all six rows (I re-verified each: doc `:73` → `MultiWorkerServer.java:772-775`; `:94` → `:1639-1648`; `:111` → `:1110-1112`; `:170` → `:687-697`; `:214` → `:800-853`; `:215` → `:751-759`), the prose list is deleted, and `:800-848` → `:800-853` is fixed. **Still missing:** R2-N6's Required "add `:611-633` as a second anchor for doc `:111`" — I verified `MultiWorkerServer.java:611-633` is the `if (isReuseNetWorkerEventloop) { var targetHandler = requestHandlerArray[0]; var result = targetHandler.handle(request, socket); … }` inline-handle branch that the same doc sentence (`:110-112`) describes. R4-N8. |
| R1-N21 | **Yes** (genuinely, at last) | Revision 4 edited the body in place: `Scope` `:68` now reads "closes the **structural half of Gap 6** … It does **not** make the existing cross-slot suites run on ≥2 bound workers; that CI-regression half of Gap 6 is a Phase 2 exit criterion, per migrated command group (design `:456`, Task 1A). No existing suite is converted to `MultiWorkerTestHarness` in this plan." This is the discrepancy my readiness note found (Revision 1 `:1950-1952` had claimed the change without making it, and round 2 marked the finding "Yes" on the strength of that claim). |
| R1-N22 | **Partly** | Revision 1 `:1954-1957` deferred the `@TestOnly` annotation on the `long[]` `initSlotRuntimeBindings` overload to Task 11. Revision 3 `:2796-2799` says `fixSlotThreadId`'s annotation "also closes R1-N22's deferred annotation" — but R1-N22 is about the **overload** (`LocalPersist.java:258-267`), not `fixSlotThreadId` (`:640-643`), and Task 11 (`:1074-1105`, verified) has no annotation step. The deferred annotation now has no home. R4-N7. |
| R1-N13 / D1 | **Yes** | Closed by the human ruling and folded in as Task 1A — see `## D1 check`. |

## New findings

### R4-N1: Task 1A instructs the executor to quote the ruling verbatim *and* requires each ruled sentence to appear exactly once — the two cannot both hold, so Step 3's `Expected: pass` is unreachable as written
**Severity:** Medium
**Evidence:** Task 1A Step 2 item 5 (plan `:2992-2996`): "Four short paragraphs: **the ruling quoted verbatim**; the four anchors amended above; that Task 10-alt … is not adopted …; that this amendment closes D1 and the Phase 1 exit criterion is now exactly the `:455` cell." Task 1A Step 3 (`:3006-3009`): "Expected: pass — … **the two ruled sentences each appear once (`455` and `456`)**". The ruling as relayed in this plan (`:2921-2928`) contains both ruled sentences verbatim: (a) at `:2924-2926` *"…so that Phase 1's exit criterion reads "MultiWorkerTestHarness binds real worker event loops with bound RequestHandler/OneSlot/ShardOwner; every historical bug class throws OwnershipViolationException in a harness test; a cross-slot smoke command set runs on 2–4 workers""* and (b) at `:2926-2927` *"(b) add to the Phase 2 row an exit criterion "each migrated command group's existing suites run on >=2 bound workers through MultiWorkerTestHarness""*. Those are character-for-character the two patterns Step 1/Step 3 grep for (`rg -n 'MultiWorkerTestHarness binds real worker event loops with bound'` and `rg -n 'each migrated command group.s existing suites run on >=2 bound workers'`). Quoting the ruling verbatim into the appended `## Revision 3` section therefore makes each pattern match **twice** (`:455`/`:456` plus the section), and Step 3's "each appear once" clause fails. The author clearly anticipated the *marker* collision — `:2994-2995` says the section body "must not repeat the literal `D1 ruling`" so that `rg -n 'D1 ruling'` prints exactly five lines — but not the two-sentence collision.
**Required:** pick one and state it: either (a) restrict the quoted ruling in the appended section to its decision line ("OPTION 1 … Do not adopt Task 10-alt"), explicitly excluding the (a)/(b) criterion text, or (b) relax Step 3 to "each ruled sentence appears at `:455` / `:456` and, if the ruling is quoted in full, once more in the appended section", and say which. Everything else in Task 1A verified clean: `rg -n 'D1 ruling'` has **zero** hits in the design today (so five lines is reachable), `rg -n 'Harness runs the cross-slot suites on 2–4 workers'` has exactly one hit (`:455`), `rg -n '^\| 1 — '` has exactly two (`:245`, `:455`), and both ruled sentences are absent — so Step 1's `Expected: fail because` is exact on all three commands.

### R4-N2: Task 6's replacement invariant test cannot distinguish the fixed modulus from `slot % slotNumber`, and the sketch never states the `snowFlakes` array length it needs
**Severity:** Medium
**Evidence:** Revision 3 `:2843-2849`:
```groovy
def 'test slots owned by different workers never share a snow flake instance'() {
    given: 'netWorkers = 2, slotWorkers = 4, slotNumber = 4 via the 6-arg initSlots'
    expect: 'one instance per owner worker'
    oneSlot(1).getSnowFlake() != oneSlot(3).getSnowFlake()
    oneSlot(0).getSnowFlake() != oneSlot(2).getSnowFlake()
    oneSlot(0).getSnowFlake() != oneSlot(1).getSnowFlake()
}
```
Two problems, both in text Revision 3 newly wrote.
1. **The green state is under-constrained.** With `slotNumber == slotWorkers == 4`, `slot % slotWorkers` equals `slot` for every slot, so an implementation that never applies a worker modulus at all — `var i = slot;` or `slot % slotNumber` — passes all three assertions. The property the phase claims to establish (`LocalPersist.java:164` must become `slot % slotWorkersForSnowFlake`; Task 6 Step 3 `:770-771`) is only pinned when `slotNumber > slotWorkers`, which is also the only shape production uses.
2. **The array length is unstated, and the obvious copy of the neighbouring pattern fails.** `LocalPersist.java:164-165` is `var i = slot % netWorkers; var oneSlot = new OneSlot(slot, slotNumber, snowFlakes[i], persistDir, binlogOn);` — with `slotWorkersForSnowFlake = 4` and a `SnowFlake[2]` array (the shape R1-N16 required the *previous* test to build, Revision 1 `:1995`), slot 2 indexes `snowFlakes[2]` and slot 3 `snowFlakes[3]` → `ArrayIndexOutOfBoundsException`, i.e. the green step fails for a reason unrelated to the fix.
**Required:** state the array length explicitly (`new SnowFlake[slotWorkers]`, i.e. 4) and widen the fixture to `slotNumber > slotWorkers` — e.g. `netWorkers = 2, slotWorkers = 4, slotNumber = 8` — asserting **both** directions: `oneSlot(5).getSnowFlake() != oneSlot(7).getSnowFlake()` (different owner workers `1` vs `3`; red pre-fix because `5 % 2 == 7 % 2 == 1`) **and** `oneSlot(1).getSnowFlake() == oneSlot(5).getSnowFlake()` (same owner worker; this is the assertion that rejects `slot % slotNumber` and `snowFlakes[slot]`). Update Step 2's `Expected:` to name both halves.

### R4-N3: R3-N4's two remaining Required items are still open — the 6-arg `initSlots` parameter order is unstated, and Task 6's Files range (`:405-420`) does not cover the body the change must touch
**Severity:** Medium
**Evidence:** Task 6 Files (plan `:720-721`, verified unchanged): "Modify: `src/main/java/io/velo/persist/LocalPersist.java:93,164-165,405-420` (new 6-arg `initSlots` overload with `slotWorkersForSnowFlake`; the 5-arg overload keeps `netWorkers` so 13 test/jmh call sites are untouched)". Revision 3 `:2756-2760` establishes the direction (6-arg is the real implementation, 5-arg delegates to it) but never names the signature. The body the change must touch is `LocalPersist.java:405-444` — I verified `initSlots` spans `:405-444` with `this.netWorkers = netWorkers;` at `:418`, the cluster-path `ensureOneSlotInitialized(slot)` at `:434` and the non-cluster loop at `:438`, and `initSlotsAgainAfterMultiShardLoadedOrChanged()` at `:442` — so `:405-420` stops 14 lines short of the construction loop. The same Files line also still says "13 test/jmh call sites" although Revision 1 `:1996` corrected the count to 17 (16 test/jmh + `MultiWorkerServer.java:1619`), and R4-N2's new fixture needs the 6-arg signature to be unambiguous to be written at all.
**Required:** state the exact signature (e.g. `initSlots(byte netWorkers, short slotNumber, SnowFlake[] snowFlakes, File persistDir, Config persistConfig, byte slotWorkersForSnowFlake)`), extend the Files range to `LocalPersist.java:405-444`, and correct "13" → "17".

### R4-N4: R3-N6's required `ShardOwnerTest` method is still absent (4th round for R1-N10), and Task 9's eventloop bridge still does not name its owner factory
**Severity:** Medium
**Evidence:** Task 2 Step 1 (plan `:400-403`, verified) lists exactly five methods — `test check passes on the owner thread`, `test check throws on a foreign thread`, `test check throws when the owner is not bound`, `test current is per thread`, `test bind for test rebinds to the calling thread`; Revision 2 `:2357-2358` adds only `test unbind for test clears current`. R1-N10 required `test for test thread id does not bind current`; R2-N5(b) re-required it; R3-N6's Required said adding `ShardOwner.current() == null` after `forCurrentThread(0)` "also closes R1-N10's still-missing" method. Revision 3 `:2770-2773` states the semantics but adds no test. Separately, Task 9 Step 3 (plan `:970-973`, verified) still reads "`initBySlotWorkerEventloopArray(Eventloop[])` stays as a bridge that builds test owners from `eventloop.getEventloopThread()`" without naming the factory, while Revision 2 `:2420-2422` names `ShardOwner.forCurrentThread(0)` only for the *production static seeds* (`BlockingList.java:222-226`, `BlockingZSet.java:183-187`, both verified). This matters because the factories are the guard for Task 5's fallback: if any of `forTestThreadId` / `bindForTestThreadId` / `forCurrentThread` ever sets `CURRENT`, every spec that overwrites `STATIC_GLOBAL_V.slotWorkerThreadIds` (`SocketInspectorTest:179, 335`; `DictTest:191`; `MultiWorkerServerTest:1263, 1629, 1636, 1671, 1772`; `CGroupTest:449, 695, 756`; `BaseCommandTest:1120`; `CompressedValueTest:477`; `TrainSampleJobTest:78`; `RedisHHTest:262`; `IGroupTest:687`; `ManageCommandTest:380`) silently takes the owner branch with an unrelated `workerId` and the fallback becomes dead code in exactly the tests that exist to exercise it.
**Required:** add `def 'test for test thread id does not bind current'()` (and a `forCurrentThread` twin) asserting `ShardOwner.current() == null` on the calling thread after each factory; and name the factory the `initBySlotWorkerEventloopArray` bridge uses.

### R4-N5: R3-N10's Required is still unimplemented — Task 5's two new specs leave `STATIC_GLOBAL_V.slotWorkerThreadIds` / `netWorkerThreadIds` as `new long[0]` for every later method of their class
**Severity:** Low
**Evidence:** Revision 3 `:2830` gives the new specs `cleanup: ShardOwner.unbindForTest()` only, and `:2833-2835` has `given:` set `STATIC_GLOBAL_V.slotWorkerThreadIds = new long[0]` and `netWorkerThreadIds = new long[0]`. `unbindForTest()` (Revision 2 `:2336`) is `CURRENT.remove()` — it clears the `ThreadLocal` and nothing else, so the two static arrays stay empty for the rest of the JVM, and `build.gradle:168` `forkEvery = 1` forks per **class**, not per method (verified `build.gradle:163-173`). R3-N10's Required said exactly this: "the new spec must restore `STATIC_GLOBAL_V.slotWorkerThreadIds` / `netWorkerThreadIds` in `cleanup:` … leaving `new long[0]` behind would change the fallback state for every later method of the class". I checked how exposed the two classes are: in `DictTest` the only `slotWorkerThreadIds` writer is `:191` and every compress/decompress call (`:228, 237, 243, 259, 265, 277`) lives inside `test init ctx`, which re-sets the array itself; in `SocketInspectorTest` the `onRead`/`onWrite` callers are `:187, 191, 313, 314` and no existing method reaches the slot fallback (`MultiWorkerServer.java:1792-1800`) — so today the leak breaks nothing, which is why this is Low rather than Medium. It is still an unimplemented Required item and a live hazard for the next method anyone adds to either class.
**Required:** state in Task 5 Step 1 that both new specs save and restore `STATIC_GLOBAL_V.slotWorkerThreadIds` / `netWorkerThreadIds` in `cleanup:` (alongside `ShardOwner.unbindForTest()`), and that this — not `unbindForTest()` alone — is what makes the two methods order-independent.

### R4-N6: R3-N7's second half is still open — Task 6 Step 4 still names only `LGroupTest.test load rdb` as the `nextIdUnchecked()` regression
**Severity:** Low
**Evidence:** Task 6 Step 4 (plan `:776-779`, verified): "Expected: pass — `LGroupTest.test load rdb` is the regression that matters here, because it exercises `OneSlot` construction plus `SnowFlake.nextId()` from a foreign thread." R3-N7's Required was "state in Task 6 Step 4 that these two (not `LGroupTest` alone) are the `nextIdUnchecked()` lazy-init regression". I verified the substance of the correction: `LGroupTest.groovy:1280-1298` constructs its slots through `LocalPersistTest.prepareLocalPersist` on the spec thread and binds slot 1 to a foreign loop, but it never calls `ensureOneSlotInitialized` from a foreign slot worker at runtime — the only two specs that do are `ClusterxCommandTest` and `ManageCommandTest` (`ManageCommand.groovy:608, 621`; `ClusterxCommand.groovy:1282, 1357`, all four verified). The two `--tests` strings themselves are correct and resolve.
**Suggested:** amend Task 6 Step 4's `Expected:` sentence to name `io.velo.command.ClusterxCommandTest` / `io.velo.command.ManageCommandTest` as the lazy-init regression, with `LGroupTest` as the construction-time `nextId()` case.

### R4-N7: R1-N22's deferred `@TestOnly` on the `long[]` `initSlotRuntimeBindings` overload now has no task, and Revision 3 mis-attributes it to `fixSlotThreadId`
**Severity:** Low
**Evidence:** R1-N22 (plan `:1615-1624`) is about `LocalPersist.java:258-267`, the `long[]` `initSlotRuntimeBindings` overload. Revision 1 `:1954-1957` answered it by keeping the overload un-annotated in Task 3 and deferring the annotation to Task 11 "so a single task carries the annotation change". Revision 3 `:2796-2799` instead writes "`LocalPersist.fixSlotThreadId` gets `@TestOnly` in Task 3+4 … which also closes R1-N22's deferred annotation" — a different method (`LocalPersist.java:640-643`, verified). Task 11 (`:1074-1105`, verified) has four steps — regression run, `scripts/test_field_access_check.sh --include-methods`, validation-status append, commit — and no annotation step, and Revision 3's merged Files list (`:2806`) mentions "`initSlotRuntimeBindings(ShardOwner[])` + the `long[]` bridge" without annotating it.
**Required:** state in Task 3+4 (or Task 11) that the `long[]` overload gets `@TestOnly` after `MultiWorkerServer.java:1180` moves to the `ShardOwner[]` overload, and drop the claim that `fixSlotThreadId`'s annotation closes R1-N22.

### R4-N8: R2-N6's second anchor for doc `:111` is still missing from Task 1's table
**Severity:** Low
**Evidence:** Revision 2 `:2327` maps doc `:111` to `MultiWorkerServer.java:1110-1112` only. `doc/design/11_multithreading_design.md:110-112` makes two claims in one sentence — "`MultiWorkerServer` sets `isReuseNetWorkerEventloop = true` (`MultiWorkerServer.java:1041-1052`) and the slot worker eventloop *is* the net worker eventloop, so `RequestHandler.handle` runs inline on the net worker thread instead of being submitted." I verified the second half's real location: `MultiWorkerServer.java:611-633` is `if (isReuseNetWorkerEventloop) { var targetHandler = requestHandlerArray[0]; var result = targetHandler.handle(request, socket); … }`. Task 1 Step 3 (`:376-379`) says every remaining anchor must resolve to the ranges in Step 1, so the doc sentence ends up with half an anchor.
**Suggested:** add `:611-633` as a second anchor on the `:111` row (R2-N6's Required).

### R4-N9: Review Checklist invariant 13 names `:239`, `:370`, `:455`, `:456` without naming the file, on the same line as invariant 12 which is about a different document
**Severity:** Low
**Evidence:** plan `:1131` (Revision 4's body edit, verified): "12. `doc/design/11_multithreading_design.md` no longer documents `threadIdProtectedForSafe` as the ownership mechanism. **[Rev 4]** 13. Before any code task runs, the design carries the D1 amendment on `:239`, `:370`, `:455` and `:456` (Task 1A is committed first), and no existing spec is converted to the harness in this plan." Invariant 12's subject is `doc/design/11_multithreading_design.md` (279 lines), so `:370`/`:455`/`:456` cannot be lines of that file; the intended subject is `docs/plans/2026-12-02-thread-ownership-model-design.md`. The line-count-neutral edit was the right call (it keeps every earlier citation in the plan valid — I verified `:30, 100, 116, 178, 1109, 1135, 1833, 2058, 2248, 2468, 2724, 2861-2866, 2870-2871, 2714, 2045-2050, 2453-2458, 2893-2899, 1950-1952` all still resolve), but the wording should name the file.
**Suggested:** "…the D1 amendment on `docs/plans/2026-12-02-thread-ownership-model-design.md:239, :370, :455, :456`".

### R4-N10: Revision 3's Status claim "the R1/R2 'partly resolved' residue closed" is overstated
**Severity:** Low
**Evidence:** Revision 3 `:2903-2906`. My re-check above finds R1-N10 **No** (the `ShardOwnerTest` method is still absent), R1-N11 **Partly** (the behavioural ordering assertion through `Wal.removeDelay` was dropped; the identity invariant under-constrains the modulus — R4-N2), R1-N20/R2-N6 **Partly** (second anchor — R4-N8) and R1-N22 **Partly** (R4-N7). R1-N8, R1-N12, R1-N18, R1-N21 and R1-N13 are genuinely closed.
**Suggested:** restate the claim as "R1-N8, R1-N12, R1-N18, R1-N21, R1-N13 closed; R1-N10, R1-N11, R1-N20, R1-N22 still open" so the next reviewer does not re-derive them.

### R4-N11: two scope notes on Task 1A that the ruling did not enumerate
**Severity:** Info
**Evidence:**
(a) Task 1A Step 2 item 3 (`:2986-2988`) also replaces the **Closes** cell of the Phase 1 row with "Gap 6, structural half (…); Bug 97.1/97.5/97.6/97.7 landed from the bug-review fix stage, not from this plan". The ruling's (a) covered the *exit-criterion* text only. The edit is defensible — it removes a real contradiction with the plan's own Scope (`:57-67` records 97.1/97.4/97.5/97.6/97.7 as already landed at `72c16ab0`) — but it is an extra design edit inside a task whose scope the human defined, so it should be labelled as such rather than folded into item 3 silently.
(b) Task 1A Step 2 item 1 (`:2976-2979`) makes the amended `:239` bullet point at "the existing suites unchanged, enumerated in `docs/plans/2026-12-03-thread-ownership-phase1-plan.md` Task 11". Task 1A commits the design (Step 4, `:3011-3019`) while the plan itself stays untracked until Task 11 Step 4 (`:1101-1103`), so between those two commits the repository carries a design bullet referencing a file that is not in it. Harmless (both land in the same plan execution) but worth knowing.
**Suggested:** label the Closes-cell edit as an explicit extra beyond the ruling's (a), and note the interim dangling reference in Task 1A Step 4's `Expected:`.

## Blind-spot sweep

Swept, all with my own greps/reads at `72c16ab0`:

- **Task 1A's own verification commands, run against the design today:** `rg -n 'D1'` → **0 hits** (so Step 3's "exactly five lines" for `D1 ruling` is reachable); `rg -n 'Harness runs the cross-slot suites on 2–4 workers'` → exactly one hit, `:455` (Step 1's "prints exactly `455:…`" is exact); `rg -n '^\| 1 — '` → exactly two rows, `:245` (superseded) and `:455`; both ruled sentences → absent (Step 1's "commands 1 and 2 print nothing" is exact). Design `:456` is the Phase 2 row and its exit criterion ends with "capture checks reject the fixture and pass on migrated groups" — ruling item (b)'s append target is correct.
- **Did Revision 4 rewrite anything it did not declare?** `rg -n 'Rev 4'` over the plan returns exactly **two** body hits, `:68` (Scope) and `:1131` (Checklist) — matching the declared "two line-count-neutral body edits". Every anchor Revision 4 cites resolves unchanged: `:2861-2866` (Revision 3's Task 9 field list), `:2870-2871` (Task 11 addition), `:2714` (round 3's option-1 condition), `:2045-2050` / `:2453-2458` (the two Task 10-alt sketches), `:2893-2899` (Revision 3's D1 position), `:1950-1952` (Revision 1's R1-N21 response). `Status:` is still `Draft for review` (`:4`).
- **`--tests` audit:** all 31 distinct class-level `--tests` strings in the effective plan resolve on disk, including Revision 3's two additions (`io.velo.command.ClusterxCommandTest`, `io.velo.command.ManageCommandTest`) and Task 3+4 Step 4's six (`io.velo.persist.OneSlotTest`, `io.velo.persist.LocalPersistTest`, `io.velo.MultiWorkerServerTest`, `io.velo.command.WGroupTest`, `io.velo.repl.v2.LocalPersistSlotRoleOperationsTest`, `io.velo.command.ZGroupTest`). `build.gradle:40-50` puts `dyn/test` on the root `test` sourceSet. No file path is used as a filter anywhere in the effective text.
- **`ensureOneSlotInitialized` in `dyn/src`:** `ManageCommand.groovy:608, 621`; `ClusterxCommand.groovy:1282, 1357` (+ a comment at `:1464`) — Revision 3's R3-N7 citations are exact.
- **Task 5's `Dict` precondition:** `Dict.java:477` (`Dict()`) and `:513` (`Dict(byte[])`) leave `ctxCompressArray` null; `initCtx()` is `Dict.java:187` (assignment `:198`); `DictMap.java:172` is `dict.initCtx()` inside the private `storeDict` that `putDict` (`:105`) and `putDictIfNotExist` (`:142`) delegate to; `DictMap.java:349` is the second `initCtx()` call. `DictTest:189-233` already builds such a dict (`putDict` at `:222`, `ctxCompressArray != null` at `:225`, `compressByteArray` at `:228`). `Dict.SELF_ZSTD_DICT` short-circuits at `Dict.java:235-237`, so the new spec must use a trained dict — which the `putDict` route guarantees.
- **Task 5's `SocketInspector` precondition:** `SocketInspector.java:302-306` sizes from constructor parameters, `:313-315` is the clamped no-arg form, `:926`/`:958` are the net lookups, `:931`/`:963` the slot fallback, `:932`/`:964` the asserts, `:933`/`:965` the `[ConfForGlobal.netWorkers + threadIndex]` writes; `MultiWorkerServer.java:1792-1800` / `:1808-1816` return `-1` for an empty array and would NPE on `null` — which is why Revision 3's "never left `null`" (`:2833-2835`) is right.
- **R3-N5's gate:** `TestFieldAccessCheck` has no class-visibility check; `isMethodAccessible` (`:1002-1013`) and `isFieldAccessible` (`:1015-1026`) return `true` for a same-package caller, so a package-private `Inner` plus package-private `addOne`/`removeOne`/`releaseRegistration` produce 0 findings. `BlockingList.PromiseWithLeftOrRightAndCreatedTime` is `public static final` (`BlockingList.java:53`) with public constructors at `:73`, `:92`, `:117`, and `BlockingListTest:140` already passes `socket = null`.
- **Task 3+4 executability:** `MultiWorkerServerTest:731-748` is the existing `new MultiWorkerServer()` + field wiring + `m.onStart()` pattern; `MultiWorkerServer`'s `@Inject` fields are `primaryServer` (`:140-141`), `requestHandlerArray` (`:147-148`), `socketInspector` (`:165-166`), `refreshLoader` (`:171-172`), `configInject` (`:1054-1055`), `scheduleRunnableArray` (`:1057-1058`) — the new spec can set them exactly as `:731-748` does. `LocalPersistTest:657` passes `null` eventloop/handler arrays to `initSlotRuntimeBindings`, so the `long[]` bridge must stay null-tolerant (it already is: `bindOneSlotIfInitialized` early-returns at `LocalPersist.java:225-227` when the thread-id array is null).
- **Forward references:** full walk of Task 1 → 1A → 2 → 3+4 → 5 → 6 → 7 → 8 → 9 → 10 → 11 — none. Task 1A is doc-only and its Files reference only design lines that exist today.
- **Task 9's `Inner` construction shape:** `BlockingList.java:281` / `BlockingZSet.java:242` are `private static class Inner` with `public Inner(long expectThreadId)` (`:282-284` / `:243-245`) and `final long expectThreadId` (`:286` / `:247`); the production static seeds are `BlockingList.java:222-226` and `BlockingZSet.java:183-187`; `getInner()` throws at `:277` / `:220` and `getInnerOrNull()` is `:253-262` / `:230-239`.
- **Not swept / out of scope:** no `./gradlew` run and no test executed (cheap checks only, per the round's rules); `segment_common` / `segmentweb` were not re-grepped this round because rounds 2 and 3 both found zero hits for every symbol this plan touches and no code changed since.

## D1 check

**The ruling is incorporated correctly and completely; Task 1A is a real task, not a parenthetical.**

- **Named task with its own Files / steps / `git add` / commit:** Task 1A (Revision 4 `:2952-3021`) has `**Files:**` with verb-prefixed Modify/Reference entries (`:2956-2960`), Step 1 (red grep + `Expected: fail because …`, `:2962-2970`), Step 2 (five ordered edits, `:2972-2996`), Step 3 (verification greps + `Expected: pass`, `:2998-3009`), Step 4 (`git add docs/plans/2026-12-02-thread-ownership-model-design.md`, commit message, `git status --short`, `:3011-3019`), and an explicit "No JaCoCo step: doc-only, same as Task 1" (`:3021`). It is inserted after Task 1 and Checklist invariant 13 requires it to be committed before any code task.
- **(a) satisfied.** Step 2 item 3 (`:2983-2985`) replaces the `:455` exit-criterion cell with the ruled sentence verbatim — "MultiWorkerTestHarness binds real worker event loops with bound RequestHandler/OneSlot/ShardOwner; every historical bug class throws OwnershipViolationException in a harness test; a cross-slot smoke command set runs on 2–4 workers" — and items 1–2 (`:2975-2982`) make `:239` and `:370` consistent by striking "run under the multi-worker harness" / "running the cross-slot command suites" and deferring them to Phase 2. I verified all three anchors' current text myself (design `:239`, `:370`, `:455`).
- **(b) satisfied.** Step 2 item 4 (`:2989-2991`) appends "each migrated command group's existing suites run on >=2 bound workers through MultiWorkerTestHarness" to the **Phase 2** row, which I verified is `design:456`.
- **(c) satisfied, in the body.** `Scope` `:68` now carries the structural-half-of-Gap-6 statement with the explicit "does **not** make the existing cross-slot suites run on ≥2 bound workers" and "No existing suite is converted to `MultiWorkerTestHarness` in this plan" — this is the item my readiness note flagged as missing, and it is now genuinely present (R1-N21 is finally true).
- **Task 10-alt not adopted.** Revision 4 `:2935-2938` and `:3043-3046` mark both sketches (Revision 1 `:2045-2050`, Revision 2 `:2453-2458`) superseded and not executed, and Revision 4's precedence clause (`:2915-2916`) makes that binding. The sketches stay in the file as history, which is consistent with the skill's "original text stays traceable"; I note only that Revision 2's heading at `:2453` still reads "recommended if D1 = option 2" in place, so a reader skimming the body without the Revision 4 section could misread it — acceptable given the precedence clause and the line-count-neutral constraint.
- **Task 10 scope unchanged.** Task 10 (`:1005-1070`) is untouched by Revision 4 (`rg -n 'Rev 4'` finds no marker in that range), and its Files / steps / `--tests` / commit are as rounds 1–3 reviewed. Its `test cross slot commands run on four workers` (`:1043-1046`) now matches the amended `:455` criterion's "a cross-slot smoke command set runs on 2–4 workers" clause, and its eight bug-class methods match "every historical bug class throws OwnershipViolationException in a harness test".
- **Round 3's option-1 conditions** (`:2714`): the named-task condition is met by Task 1A; R3-N7's two `--tests` entries were added in Revision 3 (`:2870-2871`); "nothing else in the plan changes" holds — Revision 4 touched only Task 1A, `Scope` `:68`, `Checklist` `:1131` and the two Task 9 citations (verified by the `Rev 4` grep and by re-reading Revision 4's own declaration at `:3076`).
- **No decision remains for the human** — correct: the ruling closed D1, and nothing else in the plan is a scope question.

## Verdict

approvable after R4-N1, R4-N2, R4-N3, R4-N4

No Blocking finding remains. The three Blocking items of round 3 (R3-N1, R3-N2, R3-N3) are genuinely fixed and I verified each fix against the code rather than against the prose: Task 5's owner is now bound on the thread that calls `Dict.compressByteArray` / `SocketInspector.onWrite` (R3-N1), the merged Task 3+4 removes the only forward reference in the plan (R3-N2), and Task 6's replacement test does go red for the stated reason (R3-N3). The four Medium findings are all in text a revision newly wrote or in a Required item that was accepted in prose and never carried into a task body — the same failure mode rounds 1–3 each reported — and all four are one-to-five-line corrections:

- **R4-N1** — Task 1A cannot satisfy "quote the ruling verbatim" and "each ruled sentence appears exactly once" at the same time; pick one.
- **R4-N2** — Task 6's invariant test passes for `slot % slotNumber` and needs the `snowFlakes` array length stated; widen it to `slotNumber > slotWorkers` with both the different-worker and same-worker assertions.
- **R4-N3** — state the 6-arg `initSlots` signature and extend Task 6's Files range to `LocalPersist.java:405-444`.
- **R4-N4** — add the `ShardOwnerTest` method that `forTestThreadId` / `forCurrentThread` never bind `CURRENT`, and name the bridge's owner factory.

R4-N5 … R4-N10 are Low and R4-N11 is Info; all are cheap and all sit in lines a revision already touched, so I would rather they were folded in than deferred — R4-N5, R4-N6 and R4-N7 in particular are unimplemented Required items from rounds 3, 3 and 1 respectively. **Round 5 is the last round of the five-round cap; if it does not release the plan, the next review ends in `## Decision points for the reviewer` and a STOP.**

---

---

## Revision 5 — Response to Round 4 (AI agent 1, 2026-12-03)

Author: AI agent 1 (planner). Responds to `# Plan Review — Round 4` (verdict *approvable after R4-N1, R4-N2, R4-N3,
R4-N4*; R4-N5 … R4-N11 to be folded in). All eleven are accepted and folded in below, plus one defect Round 4 did not
raise that would have broken Task 6's red step. Every claim was re-verified at `72c16ab0`; verification is stated per
item. **Where this section and any earlier section disagree, this section wins.** One body edit was made, line-count
neutral (`:1131`, Review Checklist invariant 13 — R4-N9); everything else is replacement text below, so no plan line
number moved. Round 5 is the final round of the cap.

### Per-finding responses

**R4-N1 — Task 1A cannot both quote the ruling verbatim and require each ruled sentence once. ACCEPT.** Verified: the
relayed ruling (`:2921-2928`) contains both grep patterns character for character, so a full quote makes each match
twice. Resolved with option (a): the appended design section quotes only the decision sentences and explicitly excludes
the two criterion sentences (replacement in "Task 1A" below). Step 3's "each appear once" stays as written.

**R4-N2 — the Task 6 invariant test passes for `slot % slotNumber`, and the array length is unstated. ACCEPT.**
Verified: `ensureOneSlotInitialized` computes `var i = slot % netWorkers;` and indexes `snowFlakes[i]`
(`LocalPersist.java:164-165`); production allocates `new SnowFlake[slotNumber]` (`MultiWorkerServer.java:1004`). With
`slotNumber == slotWorkers == 4` any modulus-free implementation passes; with `slotWorkers = 4` and a `SnowFlake[2]`
array, slot 2 indexes `snowFlakes[2]` and throws. Resolved by the widened fixture in "Task 6" below (`netWorkers = 2,
slotWorkers = 4, slotNumber = 8`, `new SnowFlake[4]`, both directions asserted). Arithmetic checked both ways:
pre-fix (`% 2`) slots 1, 3, 5, 7 all resolve to `snowFlakes[1]`, so both `!=` assertions fail and the `==` assertion
holds; post-fix (`% 4`) slot 1 and slot 5 resolve to `snowFlakes[1]`, slot 3 to `snowFlakes[2]`, slot 7 to
`snowFlakes[3]`, so all three hold; `slot % slotNumber` throws for slot 4 … 7 and `snowFlakes[slot]` likewise, and with
a `[8]` array `slot % 8` fails `oneSlot(1) == oneSlot(5)`.

**R4-N3 — 6-arg `initSlots` signature unstated; Files range stops at `:420`; "13" should be 17. ACCEPT.** Verified:
`initSlots(byte netWorkers, short slotNumber, @NotNull SnowFlake[] snowFlakes, @NotNull File persistDir, @NotNull Config
persistConfig) throws IOException` spans `LocalPersist.java:405-444`; `this.netWorkers = netWorkers;` is `:418`, the
cluster-path `ensureOneSlotInitialized(slot)` is `:434`, the non-cluster loop `:438`,
`initSlotsAgainAfterMultiShardLoadedOrChanged()` `:442`. The signature, the range and the count are in "Task 6" below.

**R4-N4 — the `forTestThreadId`/`forCurrentThread` `ShardOwnerTest` methods are still absent; the Task 9 bridge's
factory is unnamed. ACCEPT.** Verified: Task 2 Step 1 (`:400-403`) lists five methods, Revision 2 adds only `test unbind
for test clears current`; `forTestThreadId(int, long)` and `bindForTestThreadId(long)` are `@TestOnly` (`:482-483`),
`forCurrentThread(int)` is not (Revision 2 `:2336-2338`); Task 9 Step 3 (`:970-973`) says "builds test owners from
`eventloop.getEventloopThread()`" with no factory. Also verified for the factory choice: `MultiWorkerServer.java:1162-1163`
are the two blocking bridges (`aclUsers.initBySlotWorkerEventloopArray` at `:1159` is a different method on a different
class and is out of scope); after Task 9 the `BlockingList`/`BlockingZSet` `Eventloop[]` bridges have only test callers
(`BGroupTest`, `BlockingListTest`, `BlockingZSetTest`, `CGroupTest`, `RGroupTest`, `SocketInspectorTest` — grep over
`src/`, `dyn/`); today's null tolerance is `BlockingList.java:237-238` (`eventloopThread != null ?
eventloopThread.threadId() : Thread.currentThread().threadId()`). Resolved in "Task 2" and "Task 9" below.

**R4-N5 — Task 5's specs leave the two static arrays as `new long[0]`. ACCEPT.** Verified: `unbindForTest()` is
`CURRENT.remove()` only (Revision 2 `:2336`); `forkEvery = 1` forks per class (`build.gradle:168`); the arrays are
`public volatile long[]` on `StaticGlobalV` (`MultiWorkerServer.java:1717, 1723`) and are already written by specs
(`SocketInspectorTest:179, 335`). Resolved in "Task 5" below.

**R4-N6 — Task 6 Step 4 names only `LGroupTest` as the `nextIdUnchecked()` regression. ACCEPT.** Verified:
`ManageCommand.groovy:608, 621` and `ClusterxCommand.groovy:1282, 1357` are the `ensureOneSlotInitialized` calls that
run on a slot worker at runtime (`:1355-1357` read directly). Resolved in "Task 6" below — and the two specs are added
to Step 4's command, so the statement is runnable, not only prose.

**R4-N7 — the `long[]` `initSlotRuntimeBindings` overload's `@TestOnly` has no task; Revision 3 mis-attributes it.
ACCEPT.** Verified: the overload is `LocalPersist.java:258-267`; the production call site is
`MultiWorkerServer.java:1177`; `LocalPersistTest:657` passes nulls to it, so it stays. Resolved in "Task 3+4" below;
Revision 3's sentence "`fixSlotThreadId` … also closes R1-N22" is withdrawn.

**R4-N8 — Task 1's `:111` row lacks its second anchor. ACCEPT.** Verified: `MultiWorkerServer.java:611-633` is the
`if (isReuseNetWorkerEventloop) { … targetHandler.handle(request, socket) … }` inline branch the doc sentence describes.
Resolved in "Task 1" below.

**R4-N9 — invariant 13 does not name its file. ACCEPT.** Applied in the body at `:1131` (line-count neutral, marker
`[Rev 5 — R4-N9: file named]`): the invariant now reads `docs/plans/2026-12-02-thread-ownership-model-design.md` carries
the D1 amendment.

**R4-N10 — Revision 3's "residue closed" is overstated. ACCEPT.** Restated under "Restated residue claim" below.

**R4-N11 — two Task 1A scope notes. ACCEPT.** The Closes-cell edit is labelled as an explicit extra beyond ruling (a),
and Step 4's `Expected:` notes the interim dangling reference ("Task 1A" below).

### Self-found defect fixed here (not raised in Round 4)

Task 6 Step 2's command (`:741`) still names `io.velo.persist.LocalPersistTest.test one slot uses the snow flake of its
slot worker`, the method Revision 3 retired when it replaced the test with `test slots owned by different workers never
share a snow flake instance` (`:2843`). A method-qualified `--tests` filter that matches nothing fails the build with
"No tests found", so Task 6's red step was unrunnable. Round 4's `--tests` audit covered class-level strings only. The
replacement Step 2 below fixes it; the retired name appears nowhere else in the effective text.

### Replacement task text

**Task 1A (three deltas).**
- Step 2, item 3 — append to the item: "The exit-criterion cell is ruling item (a). Replacing the **Closes** cell is an
  explicit extra beyond the ruling: it removes a contradiction with the plan's own Scope (97.1/97.5/97.6/97.7 landed from
  the bug-review fix stage), and it is labelled here so the executor knows it is not part of (a)."
- Step 2, item 5 — replace with: "Append at the end of the file a section headed exactly
  `## Revision 3 — Phase 1 Scope Amendment (D1 ruling, 2026-12-03)` — the heading carries the marker; its body must
  not repeat the literal `D1 ruling` and must **not** repeat the two ruled criterion sentences (they live once each, at
  `:455` and `:456`). Four short paragraphs: (1) the decision sentences of the ruling only — "Human ruling on D1
  (Phase 1 plan, round 3): OPTION 1, with the design amendment phrased as an explicit deferral. Keep Task 10 as
  written. Do not adopt Task 10-alt." — stopping before "The design-amendment task must", which is where the two
  criterion sentences begin; (2) the four anchors amended above and what each now says, in the author's words;
  (3) that Task 10-alt (Revision 1 `:2045-2050` of the plan) is not adopted and no existing suite is converted in
  Phase 1; (4) that this amendment closes D1 and the Phase 1 exit criterion is now exactly the `:455` cell."
- Step 4 — append to `Expected:`: "Between this commit and Task 11 Step 4 the repository carries a design bullet whose
  Task 11 reference points at a plan file that is not yet committed; that is expected and resolves at Task 11 Step 4."

**Task 1 (delta, R4-N8).** In the six-row table of Revision 2 (`:2320-2330`), the `:111` row becomes:

| Doc line | Doc claim | Correct anchor |
|---|---|---|
| `:111` | `isReuseNetWorkerEventloop = true`, and `RequestHandler.handle` then runs inline on the net worker thread | `MultiWorkerServer.java:1110-1112` (flag set) and `:611-633` (inline handle branch) |

**Task 2 (delta, R4-N4).** Step 1 adds two methods to the `ShardOwnerTest` list (now eight):
```groovy
def 'test for test thread id does not bind current'() {
    expect: 'no owner bound on the spec thread'
    ShardOwner.current() == null

    when: 'test-only owners are created for this thread'
    def owner = ShardOwner.forTestThreadId(3, Thread.currentThread().threadId())
    def bound = new ShardOwner(4, null)
    bound.bindForTestThreadId(Thread.currentThread().threadId())

    then: 'both treat this thread as their owner, and neither bound CURRENT'
    owner.isOwnerThread()
    bound.isOwnerThread()
    ShardOwner.current() == null

    cleanup:
    ShardOwner.unbindForTest()
}

def 'test for current thread does not bind current'() {
    expect:
    ShardOwner.current() == null

    when:
    def owner = ShardOwner.forCurrentThread(5)

    then:
    owner.isOwnerThread()
    ShardOwner.current() == null

    cleanup:
    ShardOwner.unbindForTest()
}
```
Both are red with the rest of the class for the same reason as the other methods (the factories do not exist before
Step 3) and green afterwards; they are the assertion that keeps Task 5's legacy fallback reachable and close R1-N10.

**Task 3+4 (delta, R4-N7).** Files additionally include `src/main/java/io/velo/persist/LocalPersist.java:258-267`: the
`long[]` `initSlotRuntimeBindings` overload gets `@TestOnly` **in this task**, once `MultiWorkerServer.java:1177` calls
the `ShardOwner[]` overload (same task); it stays in place and null-tolerant because `LocalPersistTest:657` and nine
other test sites call it. Revision 3's sentence "`LocalPersist.fixSlotThreadId` gets `@TestOnly` … which also closes
R1-N22's deferred annotation" is withdrawn: `fixSlotThreadId` (`:640-643`) keeps its own `@TestOnly` (R3-N11), and
R1-N22 is closed by this bullet.

**Task 5 (delta, R4-N5).** Both new specs (`DictTest`, `SocketInspectorTest`) replace their `given:`/`cleanup:` with:
```groovy
given:
def savedSlotIds = STATIC_GLOBAL_V.slotWorkerThreadIds
def savedNetIds = STATIC_GLOBAL_V.netWorkerThreadIds
def owner = new ShardOwner(0, null)
ShardOwner.bindOnWorkerThread(owner)
STATIC_GLOBAL_V.slotWorkerThreadIds = new long[0]
STATIC_GLOBAL_V.netWorkerThreadIds = new long[0]
// … the rest of the given: block is unchanged from Revision 3

cleanup:
STATIC_GLOBAL_V.slotWorkerThreadIds = savedSlotIds
STATIC_GLOBAL_V.netWorkerThreadIds = savedNetIds
ShardOwner.unbindForTest()
```
Saving and restoring the two arrays — not `unbindForTest()` alone — is what makes the two methods order-independent
for every later method of their class.

**Task 6 (effective text of the changed parts; everything else is as revised through Revision 3).**
- Files, the `LocalPersist` bullet — replace with:
  `- Modify: src/main/java/io/velo/persist/LocalPersist.java:93 (slotWorkersForSnowFlake field), :164-165
  (slot % slotWorkersForSnowFlake), :405-444 (the whole initSlots body), :807-827 (resetForTest clears the field) —
  the 5-arg overload keeps all 17 call sites compiling (16 test/jmh + MultiWorkerServer.java:1619)`
- Step 1, the `LocalPersistTest` bullet — replace with:
  `- LocalPersistTest: def 'test slots owned by different workers never share a snow flake instance'() — the spec
  builds its own snowFlakes = new SnowFlake[4] (length slotWorkers; a [2] array would throw for slots 2 and 3) and
  calls the 6-arg initSlots directly with netWorkers = 2, slotWorkers = 4, slotNumber = 8 (R1-N16):`
```groovy
def 'test slots owned by different workers never share a snow flake instance'() {
    given: 'netWorkers = 2, slotWorkers = 4, slotNumber = 8 via the 6-arg initSlots; snowFlakes = new SnowFlake[4]'
    expect: 'one instance per owner worker (slot % slotWorkers) — not per net worker, not per slot'
    oneSlot(1).getSnowFlake() != oneSlot(3).getSnowFlake()
    oneSlot(5).getSnowFlake() != oneSlot(7).getSnowFlake()
    oneSlot(1).getSnowFlake() == oneSlot(5).getSnowFlake()
}
```
- Step 2 — replace with:
```bash
./gradlew :test --tests "io.velo.SnowFlakeTest" --tests "io.velo.persist.LocalPersistTest.test slots owned by different workers never share a snow flake instance"
```
  Expected: `SnowFlakeTest` fails because `nextId()` has no owner check (no exception thrown). `LocalPersistTest` fails on
  **both `!=` assertions** because the modulus is still `netWorkers` (`LocalPersist.java:164`): with `netWorkers = 2`,
  slots 1, 3, 5 and 7 all resolve to `snowFlakes[1]`. The `==` assertion **passes pre-fix** (1 and 5 share
  `snowFlakes[1]`) and is the half that rejects a wrong fix — `slot % slotNumber` or `snowFlakes[slot]`.
- Step 3 — replace the last sentence ("`LocalPersist` gains `slotWorkersForSnowFlake` …") with:
  "`LocalPersist` gains `private byte slotWorkersForSnowFlake` (`:93`) and a 6-arg overload
  `public void initSlots(byte netWorkers, short slotNumber, @NotNull SnowFlake[] snowFlakes, @NotNull File persistDir,
  @NotNull Config persistConfig, byte slotWorkersForSnowFlake) throws IOException` which is today's body moved
  verbatim, with `this.slotWorkersForSnowFlake = slotWorkersForSnowFlake;` placed right after
  `this.netWorkers = netWorkers;` (`:418`) — before the construction loop at `:434`/`:438`. The 5-arg overload becomes
  a one-line delegate `initSlots(netWorkers, slotNumber, snowFlakes, persistDir, persistConfig, netWorkers)`.
  `ensureOneSlotInitialized` uses `slot % slotWorkersForSnowFlake` (`:164`); `MultiWorkerServer.java:1619` calls the
  6-arg form with the real `slotWorkers`."
- Step 4 — replace with:
```bash
./gradlew :test --tests "io.velo.SnowFlakeTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.persist.OneSlotTest" --tests "io.velo.persist.KeyBucketTest" --tests "io.velo.persist.WalTest" --tests "io.velo.persist.SegmentBatchTest" --tests "io.velo.persist.SegmentBatch2Test" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest"
```
  Expected: pass — `io.velo.command.ClusterxCommandTest` and `io.velo.command.ManageCommandTest` are the
  `nextIdUnchecked()` **lazy-init** regression (the only specs that call `ensureOneSlotInitialized` from a slot worker at
  runtime: `ManageCommand.groovy:608, 621`, `ClusterxCommand.groovy:1282, 1357`); `LGroupTest.test load rdb` is the
  **construction-time** `nextId()` case.
- Step 6 `git add` — unchanged from Revision 2 (`ClusterxCommandTest`/`ManageCommandTest` are run, not modified).

**Task 9 (delta, R4-N4).** Step 3's bridge bullet — replace with:
"- New `public static void initBySlotWorkerOwners(ShardOwner[] owners)` used by `MultiWorkerServer.java:1162-1163`.
  `initBySlotWorkerEventloopArray(Eventloop[])` stays in both classes as a bridge and becomes `@TestOnly` in this task
  (its only remaining callers are `BGroupTest`, `BlockingListTest`, `BlockingZSetTest`, `CGroupTest`, `RGroupTest`,
  `SocketInspectorTest`). It builds each owner with the `@TestOnly` factory
  `ShardOwner.forTestThreadId(i, tid)`, where `tid = eventloops[i].getEventloopThread() != null ?
  eventloops[i].getEventloopThread().threadId() : Thread.currentThread().threadId()` — today's null tolerance at
  `BlockingList.java:237-238`. `forCurrentThread(int)` is deliberately not used: it would record the spec thread, not the
  loop thread."

### Restated residue claim (R4-N10)

Revision 3's Status said "the R1/R2 'partly resolved' residue closed". Accurate statement after this revision: R1-N8,
R1-N12, R1-N18, R1-N21 and R1-N13/D1 were closed by Revisions 2–4; R1-N10, R1-N11, R1-N20/R2-N6 and R1-N22 were still
open after Revision 3 and are closed by this revision — R1-N10 by the two `ShardOwnerTest` methods, R1-N11 by the widened
Task 6 fixture (identity invariant in both directions), R1-N20/R2-N6 by the `:111` row's second anchor, R1-N22 by the
`long[]` overload's `@TestOnly`.

### What this revision does not do

It does not change Task 10, Task 11, Tasks 7 and 8, the Command Path Audit or the Open Review Questions, and it does
not amend the design (still Task 1A's job after approval). No new symbol is introduced: every name used above
(`forTestThreadId`, `bindForTestThreadId`, `forCurrentThread`, `unbindForTest`, `initBySlotWorkerOwners`) is already
declared in Task 2 or Task 9 as previously reviewed.

### Status

Revision 5 complete: R4-N1 … R4-N11 all folded in, one self-found unrunnable red step in Task 6 fixed, one line-count
neutral body edit (`:1131`). Requesting **Round 5 re-review** — the final round. No decision remains for the human.

---

# Plan Review — Round 5

Date: 2026-12-03
Reviewer: AI agent 2
Plan under review: `docs/plans/2026-12-03-thread-ownership-phase1-plan.md` (revision 5 — `## Revision 5 — Response to Round 4`, plan `:3265-3507`)
Method: independently re-read, at `72c16ab0` (verified `git rev-parse --short HEAD` = `72c16ab0`; `git status --short` shows both `docs/plans/2026-12-0{2,3}-thread-ownership-*.md` still untracked, no production or test code changed since round 4, and one unrelated working-tree deletion `.opencode/agents/MiniMax3.1.md` that no plan task touches):
the whole plan (3512 lines, incl. Revision 5 `:3265-3507` and the body edit at `:1131`),
`docs/plans/2026-12-02-thread-ownership-model-design.md` (whole file — still 493 lines with **zero** `D1 ruling` hits, i.e. Task 1A correctly unexecuted),
`doc/design/11_multithreading_design.md`, `doc/design/12_server_bootstrap_design.md`,
`src/main/java/io/velo/persist/LocalPersist.java` (`:80-379, 390-539, 625-844`), `src/main/java/io/velo/persist/OneSlot.java` (`:180-320, 640-770, 800-830, 1480-1500, 1590-1615, 2150-2175, 2225-2260, 3190-3215`),
`src/main/java/io/velo/MultiWorkerServer.java` (`:608-650, 995-1015, 1060-1219, 1535-1660, 1705-1730, 1785-1823`), `src/main/java/io/velo/SnowFlake.java`,
`src/main/java/io/velo/CompressStats.java`, `src/main/java/io/velo/TrainSampleJob.java`, `src/main/java/io/velo/RequestHandler.java`, `src/main/java/io/velo/BaseCommand.java`,
`src/main/java/io/velo/Dict.java`, `src/main/java/io/velo/DictMap.java`, `src/main/java/io/velo/SocketInspector.java`, `src/main/java/io/velo/ConfForGlobal.java`,
`src/main/java/io/velo/command/BlockingList.java` (`:50-130, 200-670`), `src/main/java/io/velo/command/BlockingZSet.java` (`:160-454`),
`src/main/java/io/velo/persist/KeyBucket.java`, `src/main/java/io/velo/persist/Wal.java`, `src/main/java/io/velo/task/TaskRunnable.java`,
`src/main/java/io/velo/tools/TestFieldAccessCheck.java`, `build.gradle`, `dyn/src/io/velo/command/{ManageCommand,ClusterxCommand}.groovy`,
and the test setups `LocalPersistTest.groovy`, `OneSlotTest.groovy`, `DictTest.groovy`, `SocketInspectorTest.groovy`, `MultiWorkerServerTest.groovy`,
`RGroupTest.groovy`, `BGroupTest.groovy`, `LGroupTest.groovy`, `BlockingListTest.groovy`, `BlockingZSetTest.groovy`, `CGroupTest.groovy`, `TrainSampleJobTest.groovy`.
Own greps listed verbatim in `## Blind-spot sweep`. **Static review only — no `./gradlew` run, no test executed, no production code, test or doc other than this plan was modified.**

## Resolved verification (round 4 findings)

| Finding | Resolved? | Evidence (revised plan location) |
|---|---|---|
| R4-N1 | **Yes** | Revision 5 `:3276-3279` + Task 1A item 5 replacement `:3351-3359`. I checked the two collision strings against the new quoted text: the section now quotes only *"Human ruling on D1 (Phase 1 plan, round 3): OPTION 1, with the design amendment phrased as an explicit deferral. Keep Task 10 as written. Do not adopt Task 10-alt."*, stopping before "The design-amendment task must" — that block contains neither `MultiWorkerTestHarness binds real worker event loops with bound` nor `each migrated command group.s existing suites run on >=2 bound workers`, and it does not contain the contiguous literal `D1 ruling` (it has "ruling on D1", not "D1 ruling"). The body is additionally forbidden from repeating the two criterion sentences, so Step 3's "each appear once (`455` and `456`)" and "exactly five lines" for `D1 ruling` are both satisfiable. I re-ran the pre-conditions myself: the design has 0 `D1 ruling` hits, exactly one `Harness runs the cross-slot suites on 2–4 workers` (`:455`), exactly two `^\| 1 — ` rows (`:245`, `:455`), and neither ruled sentence. |
| R4-N2 | **Yes** | Revision 5 `:3281-3290` + Task 6 Step 1 `:3438-3450` + Step 2 `:3451-3458`. I re-derived the arithmetic independently: pre-fix `slot % netWorkers` with `netWorkers = 2` maps slots 1, 3, 5, 7 all to `snowFlakes[1]`, so both `!=` assertions fail and `oneSlot(1) == oneSlot(5)` passes — exactly what Step 2's `Expected:` says; post-fix `slot % slotWorkers` with `slotWorkers = 4` maps 1→1, 3→3, 5→1, 7→3, so `1 != 3`, `5 != 7` and `1 == 5` all hold. The `==` assertion is what rejects `slot % slotNumber` (1 vs 5) and `snowFlakes[slot]` (1 vs 5), and with a `[4]` array both of those also throw for slots 4–7. The array length is now stated (`new SnowFlake[4]`, with the correct note that a `[2]` array would throw for slots 2 and 3 — `LocalPersist.java:164-165` indexes `snowFlakes[i]`). One error remains in the response prose: R5-N2. |
| R4-N3 | **Yes** | Revision 5 `:3292-3296` + Files bullet `:3434-3437` + Step 3 `:3459-3467`. The 6-arg signature is now written out in full and type-correct (`byte slotWorkersForSnowFlake`, and the 5-arg delegate passes `netWorkers`, also `byte`); the Files range is `LocalPersist.java:405-444`; the count is "17 call sites (16 test/jmh + `MultiWorkerServer.java:1619`)". I verified `:405-444` is the whole `initSlots` body (`:405-406` signature, `:418` `this.netWorkers = netWorkers;`, `:434`/`:438` the two `ensureOneSlotInitialized` paths, `:442-444` tail) and that 16 test/jmh + 1 production call site is the exact number. |
| R4-N4 | **Yes** | Revision 5 `:3298-3307` + Task 2 delta `:3369-3405` + Task 9 delta `:3478-3486`. Both `ShardOwnerTest` methods are now specified and I checked every call against Task 2 Step 3: `ShardOwner.forTestThreadId(3, tid)` (`:483`, static, `@TestOnly`), `bound.bindForTestThreadId(tid)` (`:482`, instance, sets only `ownerThreadId`), `ShardOwner.forCurrentThread(5)` (Revision 2 `:2336-2338`, non-`@TestOnly`), `isOwnerThread()` (`:465`), `ShardOwner.unbindForTest()` (Revision 2 `:2336`) — all exist, no forward reference. The bridge factory is named (`ShardOwner.forTestThreadId(i, tid)` with today's null tolerance from `BlockingList.java:237-238`, verified) and the reason `forCurrentThread` is not used is correct. I verified the caller claim myself: `initBySlotWorkerEventloopArray` has exactly one production caller per class (`MultiWorkerServer.java:1162`, `:1163`) plus `AclUsers` at `:1159` (different class, correctly out of scope), and exactly the six test classes Revision 5 lists — `SocketInspectorTest` (`:175, 176, 269, 270, 308, 309, 734, 735, 815, 816, 855, 856`), `BGroupTest` (`:1728, 1768, 2174, 2314, 3014, 3056`), `RGroupTest` (`:1278, 1429, 1669, 1702`), `BlockingZSetTest` (`:39, 134, 237, 447, 529`), `CGroupTest` (`:755`), `BlockingListTest` (`:39, 132, 386, 423, 459, 608, 669, 774`) — so `@TestOnly` on the bridge is sound. One order-dependence defect in the two new methods: R5-N1. |
| R4-N5 | **Yes** | Revision 5 `:3309-3312` + Task 5 delta `:3414-3431`: both specs now save `STATIC_GLOBAL_V.slotWorkerThreadIds` / `netWorkerThreadIds` in `given:` and restore them in `cleanup:` next to `ShardOwner.unbindForTest()`, with the correct explanation that the arrays — not `unbindForTest()` (`CURRENT.remove()` only) — are what make the methods order-independent. I verified `MultiWorkerServer.java:1717` and `:1723` are the two `public volatile long[]` fields and `build.gradle:168` is `forkEvery = 1`. |
| R4-N6 | **Yes** | Revision 5 `:3314-3317` + Task 6 Step 4 `:3468-3475`: `--tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest"` are now in the **green** command (not only prose) and the `Expected:` distinguishes the lazy-init case from the construction-time case. Both FQNs resolve (`dyn/test/io/velo/command/{ClusterxCommandTest,ManageCommandTest}.groovy:1` = `package io.velo.command`, `build.gradle:40-50` puts `dyn/test` on the root `test` sourceSet), and `ManageCommand.groovy:608, 621` / `ClusterxCommand.groovy:1282, 1357` are the four `ensureOneSlotInitialized` calls (re-verified). Step 6 correctly notes the two specs are run, not modified. |
| R4-N7 | **Yes** | Revision 5 `:3319-3322` + Task 3+4 delta `:3407-3412`: `LocalPersist.java:258-267` is added to Files, the `long[]` overload gets `@TestOnly` **in Task 3+4** once the production call moves to the `ShardOwner[]` overload, and Revision 3's mis-attribution to `fixSlotThreadId` is explicitly withdrawn. I verified `LocalPersist.java:258-260` is that overload and that "LocalPersistTest:657 and nine other test sites" is the exact 10-call-site count. One anchor error remains: R5-N3. |
| R4-N8 | **Yes** | Revision 5 `:3324-3326` + Task 1 delta `:3363-3367`: the `:111` row now carries both `MultiWorkerServer.java:1110-1112` (flag set) and `:611-633` (inline handle branch). I re-verified `:611-633` is `if (isReuseNetWorkerEventloop) { var targetHandler = requestHandlerArray[0]; var result = targetHandler.handle(request, socket); … }`. |
| R4-N9 | **Yes** | Body edit at `:1131`, verified in place: invariant 13 now reads "`docs/plans/2026-12-02-thread-ownership-model-design.md` carries the D1 amendment on `:239`, `:370`, `:455` and `:456`". Line-count neutral — `:1109` is still `## Review Checklist`, `:1135` still `# Plan Review — Round 1`, and Revision 5 is still at `:3265`. |
| R4-N10 | **Yes** | Revision 5 `:3488-3494`. The restated claim matches my round-4 table exactly: R1-N8, R1-N12, R1-N18, R1-N21, R1-N13/D1 closed by Revisions 2–4; R1-N10, R1-N11, R1-N20/R2-N6, R1-N22 closed by this revision — and each of the four closures is real (the two `ShardOwnerTest` methods, the widened Task 6 fixture, the `:111` second anchor, the `long[]` overload's `@TestOnly`). |
| R4-N11 | **Yes** | Revision 5 `:3334-3335` + Task 1A item 3 note `:3348-3350` (the Closes-cell edit is labelled an explicit extra beyond ruling (a), with the reason) + Step 4 note `:3360-3361` (the interim dangling Task 11 reference is declared expected). |
| Self-found (not a round-4 finding) | **Yes** | Revision 5 `:3337-3343` + Step 2 `:3451-3454`. I verified the defect was real: plan `:741` was `./gradlew :test --tests "io.velo.SnowFlakeTest" --tests "io.velo.persist.LocalPersistTest.test one slot uses the snow flake of its slot worker"`, a method Revision 3 retired (`:2843`). The replacement names `io.velo.persist.LocalPersistTest.test slots owned by different workers never share a snow flake instance`, and the retired name survives only at `:733` (Step 1 body, superseded by `:3438-3441`) and `:741` (Step 2, superseded) — i.e. nowhere in the effective text. |

**Tally: 11 of 11 round-4 findings fully resolved (0 Partly, 0 No), plus the self-found `--tests` defect fixed.** This is the first round in which no finding came back Partly or No.

## Re-check of the anchors and of the self-found `--tests` fix

- **Every plan line number before `:3265` is unmoved.** I sampled 30 anchors across the whole file — `:4` (`Status: Draft for review`), `:30`, `:68`, `:100`, `:116`, `:178`, `:400`, `:403`, `:482`, `:483`, `:611`, `:741`, `:776`, `:970`, `:973`, `:1109`, `:1131`, `:1135`, `:1833`, `:2058`, `:2248`, `:2320`, `:2330`, `:2336`, `:2468`, `:2724`, `:2843`, `:2910`, `:2921`, `:2928`, `:3086` — and each still resolves to what every earlier round cited. Revision 5's own claim of exactly one line-count-neutral body edit is confirmed by `rg -n 'Rev 5'`, which returns only `:1131` plus Revision 5's own text at `:3329`; there is no `Rev 5` marker anywhere in Task 10 (`:1005-1070`) or Task 11 (`:1074-1105`).
- **All six code anchors Revision 5 cites resolve, verified by my own reads:** `MultiWorkerServer.java:1004` = `var snowFlakes = new SnowFlake[slotNumber];`; `:1717` = `public volatile long[] slotWorkerThreadIds;`; `:1723` = `public volatile long[] netWorkerThreadIds;`; `BlockingList.java:237-238` = `var eventloopThread = eventloop.getEventloopThread();` / `newInners[i] = new Inner(eventloopThread != null ? eventloopThread.threadId() : Thread.currentThread().threadId());`; `LocalPersist.java:258-260` = the `long[]` `initSlotRuntimeBindings` signature; `LocalPersist.java:405-406` + `:442-444` = the head and tail of `initSlots`, so `:405-444` is the whole body.
- **The self-found `--tests` fix is correct, and it closes the last gap in the filter audit.** I extracted *every* `--tests` string in the plan (50 distinct) and resolved each: 40 are class-level and all resolve on disk (including `io.velo.command.ClusterxCommandTest` / `ManageCommandTest`); 10 are method-qualified, and each resolves to a real Spock method or to one the plan creates — `LocalPersistTest.test slot runtime binding and scheduler registration` (`LocalPersistTest.groovy:603`), `LocalPersistTest.test resetForTest clears lazy init cached state` (`:649`), `OneSlotTest.test slot worker bindings published to foreign threads are volatile` (`OneSlotTest.groovy:30`), plus the seven methods Tasks 2, 3+4, 5 and 6 create. The two strings that do not resolve (`io.velo.SimpleGaugeTest`, and the retired `LocalPersistTest.test one slot uses the snow flake of its slot worker`) are both overridden by a revision under the precedence clause. **No `--tests` string in the effective plan can produce "No tests found for given includes".**
- **The design is still unamended, as it must be:** 493 lines, zero `D1 ruling` hits, one `Harness runs the cross-slot suites on 2–4 workers` at `:455`, two `^\| 1 — ` rows. Task 1A runs after approval.
- **No new forward reference.** Every symbol Revision 5 uses — `forTestThreadId`, `bindForTestThreadId`, `forCurrentThread`, `unbindForTest`, `initBySlotWorkerOwners` — is already declared in Task 2 Step 3 (`:474-484`) or Task 9 Step 3 (`:970`), as Revision 5 `:3499-3501` claims.

## New findings

### R5-N1: the two new `ShardOwnerTest` methods assert `ShardOwner.current() == null` before doing anything, which is order-dependent inside their own class under `forkEvery = 1`
**Severity:** Medium
**Evidence:** Revision 5 `:3371-3402` — both new methods open with `expect: ShardOwner.current() == null` and only call `ShardOwner.unbindForTest()` in `cleanup:`, i.e. **after** the assertions. Task 2 Step 1's original five methods (plan `:400-403`) include `test bind for test rebinds to the calling thread`, whose body is never specified, and Task 2 Step 3 (`:481`) defines `@TestOnly public void bindForTest() { bindOnWorkerThread(this); }` — which sets **both** `ownerThreadId` and `CURRENT` (`bindOnWorkerThread` at `:474-477` is `owner.ownerThreadId = …; CURRENT.set(owner);`). If that method is implemented the way its name says — binding on the calling (spec) thread — it leaves `ShardOwner.current() != null` on the spec thread for the rest of the class, because no `cleanup:` is specified for it and `build.gradle:168` `forkEvery = 1` gives one JVM per **class**, not per method. The two new methods would then fail on their first `expect:` for an ordering reason rather than for the reason they exist to test, and Task 2's green step would be red for the wrong cause. The risk is conditional — an implementation of `test bind for test rebinds to the calling thread` that uses `bindForTestThreadId(long)` instead of `bindForTest()` would not pollute `CURRENT` — which is why this is Medium rather than Blocking; either way it is one statement to make deterministic.
**Required (execution-time obligation, Task 2 Step 1):** make `ShardOwner.unbindForTest()` the **first** statement of both new methods (before the leading `expect:`), or state in Task 2 Step 1 that every `ShardOwnerTest` method that binds on the spec thread unbinds in `cleanup:`. Apply before Task 2's green run and write the deviation back into the plan.

### R5-N2: Revision 5's own verification prose mis-states the post-fix mapping for slot 3
**Severity:** Low
**Evidence:** Revision 5 `:3288-3289`: "post-fix (`% 4`) slot 1 and slot 5 resolve to `snowFlakes[1]`, **slot 3 to `snowFlakes[2]`**, slot 7 to `snowFlakes[3]`". With `slotWorkersForSnowFlake = 4`, `3 % 4 = 3`, so slot 3 resolves to `snowFlakes[3]`, not `snowFlakes[2]` (`snowFlakes[2]` would be the result of a modulus of 3). The pre-fix half of the same paragraph (`:3287-3288`, "slots 1, 3, 5, 7 all resolve to `snowFlakes[1]`") is correct, and so is Task 6 Step 2's `Expected:` (`:3455-3458`), which only describes the pre-fix state — so no assertion and no step text is affected; only the narrative a future reader will trust.
**Required:** correct `:3288-3289` to "slot 3 and slot 7 both resolve to `snowFlakes[3]`".

### R5-N3: Revision 5 names a comment line as the production `initSlotRuntimeBindings` call site
**Severity:** Low
**Evidence:** Revision 5 `:3320-3321` ("the production call site is `MultiWorkerServer.java:1177`") and `:3408` ("once `MultiWorkerServer.java:1177` calls the `ShardOwner[]` overload"). My own read of `MultiWorkerServer.java:1175-1181`: `:1177` is `// bind slot worker runtime state (eventloop / handler / thread id) and register scheduler`, `:1178-1179` continue that comment, and `:1180` is `localPersist.initSlotRuntimeBindings(slotWorkerEventloopArray, requestHandlerArray, slotWorkerThreadIds);`. Every other section of the plan anchors this call at `:1180` (Task 3 Files `:516`, Revision 1 `:1956`, R1-N22 `:1619-1622`, R3-N2). The instruction the sentence carries — annotate the `long[]` overload only after the production call has moved — is correct; only the anchor is wrong.
**Required:** `:1177` → `:1180` in both places.

### R5-N4: the widened Task 6 spec sketch has no `cleanup:` block, unlike every neighbouring `LocalPersistTest` spec
**Severity:** Low
**Evidence:** Revision 5 `:3443-3449` is a `given:` + `expect:` sketch with no `cleanup:`. Every existing spec that calls `initSlots` ends with the same three lines — `localPersist.cleanUp(); localPersist.resetForTest(); Consts.persistDir.deleteDir()` — at `LocalPersistTest.groovy:598-600`, `:642-646` and `:668-671` (verified), and `LocalPersist.cleanUp()` is what closes each slot's fds (`LocalPersist.java:790-802`). The new fixture is the largest in the class (`slotNumber = 8`, `netWorkers = 2`), so omitting the cleanup leaks eight slots' file handles for the rest of the JVM and leaves `slot-0 … slot-7` under `Consts.persistDir` for every later method of the class (`build.gradle:168` = one JVM per class). Later specs do call `resetForTest()` themselves (`:291, 422, 458, 521, 569, 608, 654`), which limits the damage to fd leakage and a dirty persist directory — hence Low — but the neighbouring convention is unambiguous.
**Required (execution-time obligation, Task 6 Step 1):** add `cleanup: localPersist.cleanUp(); localPersist.resetForTest(); Consts.persistDir.deleteDir()` to the sketch.

### R5-N5: Task 6 Step 2's replacement command still does not run the red test whose failure its `Expected:` describes
**Severity:** Low
**Evidence:** Revision 2 added `OneSlotTest.test collect throws on a foreign thread` (`:2397-2401`) with an `Expected:` clause at `:2411-2412` ("fails because `getLastNextId()` has no owner check (no exception)"). Revision 5 replaced Step 2's command (`:3452-3454`) with `--tests "io.velo.SnowFlakeTest" --tests "io.velo.persist.LocalPersistTest.test slots owned by different workers never share a snow flake instance"` — `OneSlotTest` is still absent, so that clause of the `Expected:` cannot be produced by the command. The *reason* is exercised red in the same run (`SnowFlakeTest.test get last next id throws on a foreign thread` fails for exactly "no owner check"), and `OneSlotTest` runs green in Step 4 (`:3470`), so no coverage is lost — the defect is an unreachable `Expected:` clause, which the skill bans.
**Suggested:** either add `--tests "io.velo.persist.OneSlotTest.test collect throws on a foreign thread"` to Step 2, or delete the `test collect throws on a foreign thread` clause from Step 2's `Expected:`.

### R5-N6: two cosmetic notes
**Severity:** Info
**Evidence:** (a) Revision 5's Task 5 sketch (`:3417-3428`) writes bare `STATIC_GLOBAL_V`, while every existing spec writes `MultiWorkerServer.STATIC_GLOBAL_V` (`SocketInspectorTest.groovy:179`, `DictTest.groovy:191`) — it needs a static import or the qualified name. (b) The decision sentences Revision 5 quotes for the design's new section (`:3354-3357`) reorder the ruling's last two sentences ("Keep Task 10 as written." then "Do not adopt Task 10-alt.", whereas the relayed ruling at `:2922`/`:2928` has "Do not adopt Task 10-alt." after the (a)(b)(c) block). Both quoted sentences are verbatim, neither contains a grep pattern, and neither affects any `Expected:`.
**Suggested:** none required.

## Blind-spot sweep

Swept, all with my own greps/reads at `72c16ab0`:

- **Full `--tests` audit of the plan** (the gap Revision 5 itself flagged): 50 distinct strings — 40 class-level, 10 method-qualified — all resolved above. This is the first round in which every method-qualified filter in the effective text resolves to a real or plan-created method.
- **`initBySlotWorkerEventloopArray` callers** across `src/main`, `src/test`, `dyn/src`, `dyn/test`, `src/jmh`: production `MultiWorkerServer.java:1159` (`AclUsers`, different class), `:1162`, `:1163`; tests `SocketInspectorTest` (12 sites), `BGroupTest` (6), `RGroupTest` (4), `BlockingZSetTest` (5), `CGroupTest` (1), `BlockingListTest` (8). Revision 5's six-class list is exact and complete, so `@TestOnly` on the bridge is safe.
- **Forward references:** full walk of Task 1 → 1A → 2 → 3+4 → 5 → 6 → 7 → 8 → 9 → 10 → 11 against the symbols each introduces — none. Revision 5 introduces no new symbol.
- **Body-edit containment:** `rg -n 'Rev 5'` → `:1131` and Revision 5's own `:3329` only; no marker in Task 10 or Task 11; 30 sampled anchors before `:3265` unchanged.
- **Task 6 fixture feasibility:** `ConfForGlobal.clusterEnabled = false` by default (`ConfForGlobal.java:168`), so an 8-slot `initSlots` takes the non-cluster loop at `LocalPersist.java:437-439` and initialises all eight slots; no existing spec inits 8 slots (nearest are `(short) 4` at `:304, 392, 433, 470, 531, 585` and `(short) 2` in `LGroupTest`), so this is new but not unprecedented; `LocalPersist.MAX_SLOT_NUMBER == 1024` and `DEFAULT_SLOT_NUMBER == 4` (`LocalPersistTest:57-58`).
- **`ShardOwner` factory semantics** re-read in Task 2 Step 3: `bindOnWorkerThread` (`:474-477`, sets both), `bindForTest` (`:481`, sets both), `bindForTestThreadId` (`:482`, owner id only), `forTestThreadId` (`:483`, owner id only), `forCurrentThread` (Revision 2 `:2336-2338`, owner id only), `unbindForTest` (Revision 2 `:2336`, `CURRENT.remove()`), `current()` (`:479`). The two new tests' assertions match these semantics exactly; only their ordering is at risk (R5-N1).
- **Task 5 state hygiene** re-checked: `DictTest` writes `slotWorkerThreadIds` only at `:191` and every compress/decompress call (`:228, 237, 243, 259, 265, 277`) is inside `test init ctx`; `SocketInspectorTest`'s `onRead`/`onWrite` callers are `:187, 191, 313, 314` and no existing method reaches the slot fallback — so the new save/restore (R4-N5) is belt-and-braces rather than a fix for an existing break, which is the right level of rigour.
- **Task 1A's verification commands** re-run against the design: 0 `D1 ruling`, 1 old-criterion hit (`:455`), 2 Phase 1 rows, 0 hits for both ruled sentences — Step 1's `Expected:` is exact on all three commands.
- **Not swept / out of scope:** no `./gradlew` run and no test executed (cheap checks only); `segment_common` / `segmentweb` not re-grepped (rounds 2 and 3 both found zero hits for every symbol this plan touches, and no code changed since).

## D1 check

D1 remains closed and unchanged. Task 1A is untouched by Revision 5 except for the three deltas round 4 asked for (R4-N1's quote restriction, R4-N11's two notes); its Files / steps / `git add` / commit are as reviewed in round 4; the design is still unamended (493 lines, 0 `D1 ruling`), which is correct because Task 1A executes after approval; Task 10 and Task 10-alt's status are unchanged; `Scope` `:68` and `Review Checklist` `:1131` carry the ruling's item (c) and the file-named invariant. No decision remains for the human.

## Verdict

APPROVED for execution

The plan has converged. All eleven round-4 findings are fully resolved — the first round with no Partly and no No — and the one defect agent 1 found on its own (the retired method-qualified `--tests` filter that made Task 6's red step unrunnable) is fixed and verified. Every Compliance Gate item now holds: `## Current Code Findings` survived four line-by-line audits with zero stale or fabricated citations; every task has Files → TDD steps → a runnable `./gradlew :test --tests` string → a specific `Expected: fail because <reason>` / `Expected: pass`; **all 50 `--tests` strings resolve**; there is no forward reference in the merged Task 1 → 1A → 2 → 3+4 → 5 … 11 sequence; and the D1 amendment is a named, committed task.

**Execution-time obligations (Stage 3 must apply these and write the deviations back into the plan before committing the affected task):**

1. **R5-N1 (Task 2 Step 1)** — make `ShardOwner.unbindForTest()` the first statement of `test for test thread id does not bind current` and `test for current thread does not bind current` (or state that every `ShardOwnerTest` method binding on the spec thread unbinds in `cleanup:`). Without it, Task 2's green step can fail for an ordering reason under `build.gradle:168 forkEvery = 1`.
2. **R5-N4 (Task 6 Step 1)** — add `cleanup: localPersist.cleanUp(); localPersist.resetForTest(); Consts.persistDir.deleteDir()` to the widened 8-slot spec, as every neighbouring `LocalPersistTest` spec has.
3. **R5-N2, R5-N3, R5-N5** — three text corrections in lines Revision 5 wrote (`:3288-3289` slot-3 index, `:3320-3321`/`:3408` `MultiWorkerServer.java:1177` → `:1180`, and either add `OneSlotTest.test collect throws on a foreign thread` to Task 6 Step 2's command or drop its clause from Step 2's `Expected:`).

None of the five is a compile, boot, filter or forward-reference defect; each is a one-line correction whose failure mode, if left unapplied, is loud at execution time (a red green-step or a leaked persist directory) rather than a silently wrong commit — which is why they are obligations on Stage 3 rather than blockers on the plan. R5-N6 is Info.

---

## Validation status (2026-12-03)

Execution branch: `feat/thread-ownership-phase1` (from `72c16ab0`). Deviations are recorded here as they happen
(Stage 3 rule); the per-task commit list and suite results are appended by Task 11.

### Deviations recorded during execution

- **Task 1** — beyond the plan's literal steps, the "Pipeline Barriers" paragraph now also lists `wait` among the
  connection-state barriers (the `144d240b` fix), because the four-command list would have contradicted
  `MultiWorkerServer.java:751-759`, the anchor the same task cites.
- **All tasks (environment, not a code deviation)** — `:compileTestGroovy` fails deterministically with
  `Java heap space`: Gradle runs the Groovy compiler in a worker daemon whose default heap is `-Xmx512m`
  (`DaemonForkOptions{… maxHeapSize=null}` in the daemon log), too small for the 198-file `@CompileStatic` test tree
  (verified: it fails with and without the new test file). Every `./gradlew` invocation of this execution therefore
  adds `-I /tmp/opencode/workerHeap.init.gradle`, an invocation-scoped init script that sets
  `groovyOptions.forkOptions.memoryMaximumSize = '4g'`; the repository and the global Gradle config are untouched.
  The plan's `--tests` strings are otherwise unchanged. A permanent fix belongs in `build.gradle` and is left to the
  human (out of this plan's scope).
- **Task 2 (R5-N1 applied)** — every `ShardOwnerTest` method that binds on the spec thread ends with
  `cleanup: ShardOwner.unbindForTest()`, and the two Revision 5 methods start with `ShardOwner.unbindForTest()` before
  their first `expect:`. OQ1 ruling applied: `OwnershipViolationException extends RuntimeException` with
  `getWhat()/getWorkerId()/getOwnerThreadId()/getCurrentThreadId()` accessors (Revision 2).
- **Task 3+4 (executed as one merged task, one commit)** — binding and `OneSlot` ownership were implemented together, as
  the merged effective text requires (a single commit; the plan's separate Task 3 / Task 4 headings stay as the spec).
  - **Red reason differs from the plan's wording** — the plan expects a compilation error; the run actually fails at
    runtime with `MissingPropertyException: slotWorkerOwners`, `MissingMethodException: owner` / `setOwner`,
    `NoSuchFieldException: owner`, and `Expected exception of type 'io.velo.OwnershipViolationException', but got
    'java.lang.IllegalStateException'`. Groovy resolves the missing members dynamically, so the root cause is the same
    (the API does not exist yet, the guard is still the old type).
  - **`setOwner` is not `@TestOnly`** — production `LocalPersist.bindOneSlotIfInitialized` calls it; only
    `setSlotWorkerThreadId(long)` and `LocalPersist.fixSlotThreadId(short,long)` / the `long[]` bridge are `@TestOnly`.
  - **`OneSlotTest` catch updated** — the unbound-slot `getExpireAt` site now expects `OwnershipViolationException`;
    the unrelated `getSegmentMergeFlag` `IllegalStateException` catch is unchanged. An audit of the other
    `IllegalStateException` expectations in the test tree (`WalTest`, `KeyBucketTest`, `SegmentBatch2Test`, `Redis*`
    codecs, `LocalPersistTest:147` via `currentThreadFirstOneSlot()`, `MultiWorkerServerTest` consumer) found none that
    come from a `OneSlot` ownership guard.
  - **`slotWorkerThreadIds` stays in step with the owners** — `initSlotRuntimeBindings(Eventloop[], RequestHandler[],
    ShardOwner[])` derives the thread-id array via a new private `threadIdsOf(ShardOwner[])`; `MultiWorkerServer`
    publishes both arrays. The dedicated-worker path no longer needs its `long[] threadIdArray` scratch
    (`owner.ownerThreadId()` is the source); the reuse path binds with `eventloop.submit(...).get()` before
    `eventloopAsScheduler`, the dedicated path binds inside the new thread before `waitLatch.countDown()`.
  - **Added one test beyond the plan's list** — `LocalPersistTest.'test slot runtime binding tolerates null thread ids'`
    covers the null-tolerant `long[]` bridge branch the merged task requires; without it `LocalPersist.java:284-286`
    were the only new lines not covered.
  - **Verification** — green: `OneSlotTest` (44), `LocalPersistTest` (19), `MultiWorkerServerTest` (31),
    `WGroupTest`, `ZGroupTest`, `BGroupTest`, `LGroupTest`, `RGroupTest`, `LocalPersistSlotRoleOperationsTest`,
    `RoleControllerTest`, `DownstreamRegistryTest`, `SeqBinlogTest`, `TcpClientTest`, `UTest` — 0 failures/errors, all
    new methods executed (0 skipped). No full-suite run: the human instructed this execution to run only the related
    classes. JaCoCo via `scripts/jacoco_cover.py`: `OneSlot` 664-670 / 1599-1606 / 2158-2188 fully covered (guard and
    predicate with all branches); `LocalPersist` 226-309 = 35/36 covered, 0 not-covered, the only partial is the
    pre-existing `taskRunnable != null` at `:246`; `LocalPersist` 677-684 covered; `MultiWorkerServer` 1106-1190 =
    53/56 covered, 0 not-covered, the three partials are pre-existing (`:1114` reuse condition, `:1121` pre-existing
    assert, `:1178` `loopCount % 10 == 0`).
- **Task 3+4 follow-up (human instruction, separate commit)** — the plan kept `LocalPersist.slotWorkerThreadIds`
  "in step with the owners"; the human pointed out it has no use left, and it does not: after Task 3+4 it was written
  at `:265` and cleared in `resetForTest()` but read nowhere. Deleted: the private field, the `threadIdsOf(ShardOwner[])`
  helper that existed only to feed it, its `resetForTest()` line, and the `LocalPersistTest` volatile assertion for it.
  The `@TestOnly long[]` `initSlotRuntimeBindings` bridge stays (its thread-id array is the *input* the specs pass; it
  now only builds `ShardOwner.forTestThreadId(i, tid)` owners). **`MultiWorkerServer.slotWorkerThreadIds` /
  `StaticGlobalV.slotWorkerThreadIds` are NOT dead** and stay: `StaticGlobalV.getSlotThreadLocalIndexByCurrentThread()`
  (`MultiWorkerServer.java:1803-1811`) reads it, with 7 production readers (`Dict.java:238,260,282,301,324`,
  `SocketInspector.java:931,963`) and 16 test write sites in 10 files; removing it is Task 5's job (Dict / SocketInspector
  index from `ShardOwner.current()`), after which the field and that method can go.
  - **Verification** — `LocalPersistTest` (19), `OneSlotTest` (44), `MultiWorkerServerTest` (31) green, 0 skipped;
    `scripts/jacoco_cover.py io.velo.persist.LocalPersist 224 292`: 0 not-covered (only the pre-existing partial at
    `:245`).
- **Task 3+4 follow-up 2 (human instruction, separate commit)** — `OneSlot.setSlotWorkerThreadId(long)` removed; it was
  a one-line wrapper over `setOwner(ShardOwner.forTestThreadId(0, threadId))`. Callers rewritten: the `@TestOnly`
  `LocalPersist.addOneSlot` (`:356`) and `@TestOnly` `LocalPersist.fixSlotThreadId` (`:668`) call
  `oneSlot.setOwner(ShardOwner.forTestThreadId(0, tid))`; the **production** `LocalPersist.cleanUp()` (`:821`) calls
  `oneSlot.setOwner(ShardOwner.forCurrentThread(0))` — same semantics (owner thread = calling thread, `CURRENT`
  untouched) and `forCurrentThread` is not `@TestOnly`, so **no new `ShardOwner` API was needed**. The 7 test sites in
  4 files (`SnapshotRoundTripTest:34`, `DownstreamRegistryTest:60`, `UpstreamSessionTest:84`,
  `OneSlotTest:119,315,430,473`) use `setOwner(ShardOwner.forTestThreadId(0, tid))`, with `import io.velo.ShardOwner`
  added to the three `repl/v2` specs. `OneSlot`'s ownership API is now `setOwner` / `owner()` only; `workerId` stays 0
  exactly as before.
  - **Verification** — green: `LocalPersistTest` (19), `OneSlotTest` (44), `MultiWorkerServerTest` (31),
    `SnapshotRoundTripTest` (5), `DownstreamRegistryTest` (12), `UpstreamSessionTest` (24), `ZGroupTest` (14),
    `SGroupTest` (29), `CGroupTest` (11) — 0 failures/errors, 0 skipped; `grep -rn setSlotWorkerThreadId src dyn` →
    no hits; `scripts/jacoco_cover.py`: `OneSlot` 2155-2175 = 3/3 covered; `LocalPersist` 352-358 / 664-670 / 816-824
    = 0 not-covered (only pre-existing partial: the `assert eventloop.getEventloopThread() != null` at `:355`).
- **Task 5** — the seven slot-worker index lookups (`Dict.java:238,260,282,301,324` and `SocketInspector.java:931,963`)
  now read `ShardOwner.current()` first and fall back to `getSlotThreadLocalIndexByCurrentThread()` (OQ3 kept):
  `var owner = ShardOwner.current(); var threadIndex = owner != null ? owner.workerId() : …legacy scan…`. The
  net-worker lookups (`SocketInspector.java:906,926,958,1083`) are untouched.
  - **Step 2 red matched the plan exactly** — `Dict`: `ArrayIndexOutOfBoundsException: Index -1 out of bounds for
    length 1` from `Dict.java:239`; `SocketInspector` `onWrite`/`onRead`: `AssertionError` (not the
    `NullPointerException` at `MultiWorkerServer:1794`, because both arrays are set to `new long[0]` per R2-N7).
  - **`given:`/`cleanup:` per Revision 3 + R4-N5** — owner bound on the spec thread (`new ShardOwner(0, null)` +
    `ShardOwner.bindOnWorkerThread`), `slotWorkerThreadIds` / `netWorkerThreadIds` saved and restored, plus
    `ShardOwner.unbindForTest()`; the `Dict` spec uses a trained dict initialised through `DictMap.putDict`
    (R3-N9); the `SocketInspector` specs construct `new SocketInspector(netWorkers, slotWorkers)` and assert
    `ConfForGlobal.netWorkers + owner.workerId() < netWorkers + slotWorkers` (R3-N10).
  - **Three specs beyond the plan's Step 1 list** (needed to make Step 5's "both branches at each of the seven sites"
    reachable): the new `DictTest` method also calls the other four entry points
    (`compressByteArray(dst,…)`, `decompressByteArray`, `compressByteBuffer`, `decompressByteBuffer`) — otherwise
    sites 2-5 kept only the fallback branch; `SocketInspectorTest.'test on read from a slot worker uses the shard
    owner index'` is the `onRead` twin of the planned `onWrite` spec (`SocketInspector.java:931` is its own site); and
    `SocketInspectorTest.'test on read and write from a legacy slot worker thread use the legacy scan'` covers the
    fallback branch at both `SocketInspector` sites, which no existing method reaches (the plan records this at
    R4-N5).
  - **`StaticGlobalV.slotWorkerThreadIds` and `getSlotThreadLocalIndexByCurrentThread()` stay** — OQ3 keeps the
    fallback, so the field is still written by 16 test sites in 10 files and read by the fallback. Deleting it is a
    plan amendment (drop the fallback), not part of Task 5.
  - **Verification** — green: `DictTest` (7), `SocketInspectorTest` (17), `CompressedValueTest` (8),
    `io.velo.type.RedisHHTest` (11), plus the legacy-fallback writers `MultiWorkerServerTest`, `CGroupTest`,
    `BaseCommandTest`, `TrainSampleJobTest`, `IGroupTest` — 0 failures/errors, 0 skipped. `scripts/jacoco_cover.py`:
    all seven ternary sites report "All 2 branches covered" (`Dict` 239 / 264 / 289 / 311 / 337;
    `SocketInspector` 932 / 967); the remaining partials are pre-existing — `Dict`'s `SELF_ZSTD_DICT` early returns
    and `SocketInspector`'s `assert threadIndex != -1` throw path.
- **Task 6** — `SnowFlake` gained `private volatile ShardOwner owner` + `bindOwner(ShardOwner)`;
  `nextId()` / `getLastNextId()` now do `var o = owner; if (o != null) { o.check("SnowFlake.nextId" /
  "SnowFlake.getLastNextId"); }` and `nextId()` delegates to the new `nextIdUnchecked()`; `asBeginScanSeqEpoch()` and
  both `isExpired` overloads stay static and unchecked. `OneSlot.java:229` (constructor-time `masterUuid`) uses
  `snowFlake.nextIdUnchecked()`. `MultiWorkerServer.snowFlakes(ConfForSlot, Config)` now allocates
  `config.get(ofInteger(), "slotWorkers", 1)` instances (not `slotNumber`, and not `ConfForGlobal.slotWorkers`),
  `onStart` binds `requestHandlerArray[i].snowFlake.bindOwner(slotWorkerOwners[i])` after the owners are bound and
  before `initSlotRuntimeBindings`, and `beforeCreateHandler` calls the new 6-arg `initSlots(..., (byte) slotWorkers)`.
  `LocalPersist` gained `private byte slotWorkersForSnowFlake` (`netWorkers` is now write-only, commented as such),
  `ensureOneSlotInitialized` uses `slot % slotWorkersForSnowFlake`, the 6-arg `initSlots` carries today's body with
  `this.slotWorkersForSnowFlake = …` right after `this.netWorkers = netWorkers;`, the 5-arg overload is a one-line
  delegate passing `netWorkers`, and `resetForTest()` clears the field.
  - **Step 2 red reason differs from the plan's wording** — the specs call the not-yet-existing APIs, so the red is
    `MissingMethodException: bindOwner` (3 `SnowFlakeTest` methods + `OneSlotTest.collect`) and
    `MissingMethodException: initSlots` (6-arg, `LocalPersistTest`), not "no exception thrown" / a modulus assertion
    failure; same root cause (the API does not exist yet). The two guard specs (`test unbound snow flake is
    unchecked`) pass in the red state as intended.
  - **`nextIdUnchecked()` is `public`, not package-private** — the plan's sketch shows `long nextIdUnchecked()`, but
    its only caller is `io.velo.persist.OneSlot` (a different package), so package-private would not compile.
  - **The Revision 2 `test put if seq bigger compares seqs from one snow flake instance` spec was not added** — with
    its stated parameters (`slotWorkers = 2, slotNumber = 4, netWorkers = 1`) it cannot be red pre-fix: the pre-fix
    modulus is `slot % netWorkers`, so with `netWorkers = 1` **every** slot already resolves to `snowFlakes[0]` and
    slots 0 and 2 already share one instance, and writing the same `cv` twice is rejected by
    `walV.seq() >= cv.getSeq()` (`OneSlot.java:2252`) irrespective of instance identity. The invariant it was meant to
    lock is covered by Revision 5's `test slots owned by different workers never share a snow flake instance`
    (`netWorkers = 2, slotWorkers = 4, slotNumber = 8`), which **is** red pre-fix on both `!=` assertions (slots 1, 3,
    5, 7 all resolved to `snowFlakes[1]`) while its `==` assertion passes pre-fix and rejects a wrong fix.
  - **Added `SnowFlakeTest.'test owner thread passes the ownership check'`** — covers the bound-and-owner-thread path
    (check passes, id minted) that the two foreign-thread specs cannot reach.
  - **`OneSlotTest.'test collect throws on a foreign thread'` binds the slot's own owner to the spec thread**
    (`oneSlot.setOwner(ShardOwner.forCurrentThread(0))`) — production `collect()` runs on the slot's own worker and only
    the snow flake is foreign here; without it the spec failed in `cleanup:` with `OneSlot owner not bound` from
    `OneSlot.cleanUp()` (`OneSlot.java:2661`).
  - **Verification** — green: `SnowFlakeTest` (8), `LocalPersistTest` (20), `OneSlotTest` (45), `KeyBucketTest` (12),
    `WalTest` (12), `SegmentBatchTest` (2), `SegmentBatch2Test` (5), `LGroupTest` (41), `ClusterxCommandTest` (33),
    `ManageCommandTest` (12) — 0 failures/errors, 0 skipped. `scripts/jacoco_cover.py io.velo.SnowFlake 110 200`:
    22/22 lines, all 5 branch lines fully covered (including both new `if (o != null)`);
    `io.velo.persist.LocalPersist 155 185`: 0 not-covered (only the pre-existing range guard at `:159` is partial);
    both `initSlots` overloads covered (5-arg delegate `:435`, 6-arg body `:447+`).
- **Task 7** — `TrainSampleJob` gained `private volatile ShardOwner owner` + `bindOwner(ShardOwner)`;
  `resetSampleToTrainList` and `train()` now start with `var o = owner; if (o != null) { o.check("TrainSampleJob
  .resetSampleToTrainList" / "TrainSampleJob.train"); }`. All statics stay unchecked, `setDictSize` /
  `setTrainSampleMinBodyLength` stay unchecked configuration setters (R1-N17 — called from `RequestHandler.java:162-163`
  on the DI thread), and `RequestHandler.sampleToTrainList` stays a `CopyOnWriteArrayList` with its unchecked
  Prometheus `.size()` read. `MultiWorkerServer.onStart` binds
  `requestHandlerArray[i].trainSampleJob.bindOwner(slotWorkerOwners[i])` next to the snow-flake binding.
  - **Step 2 red reason differs from the plan's wording** — the two foreign-thread specs call the not-yet-existing
    `bindOwner`, so the red is `MissingMethodException: bindOwner`, not "no exception thrown"; the unbound spec and the
    existing 2-thread static spec pass in the red state as intended.
  - **Added `TrainSampleJobTest.'test owner thread passes the ownership check'`** — without it the two `o.check(...)`
    lines had only a throwing execution path, and JaCoCo reports such a line as not-covered (the probe after the
    throwing call never fires); with the owner-thread path both lines are covered.
  - **Verification** — green: `TrainSampleJobTest` (7), `DictTest` (7), `io.velo.type.RedisHHTest` (11),
    `CompressedValueTest` (8), `BaseCommandTest` (25), `io.velo.command.HGroupTest` (57),
    `io.velo.command.ManageCommandTest` (12) — 0 failures/errors, 0 skipped. `scripts/jacoco_cover.py
    io.velo.TrainSampleJob 60 95` and `260 275`: both `if (o != null)` lines "All 2 branches covered" and both
    `o.check(...)` lines covered; statics untouched.
- **Task 8** — the seven `CompressStats` counters are `private`; the class gained `private volatile ShardOwner owner`
  + `bindOwner(ShardOwner)`, the seven owner-checked mutators (`incRaw`, `incCompressedCount`,
  `addTotalInputLength(long)`, `addCompressedTotalLength(long)`, `addCompressedCostTimeTotalUs(long)`,
  `incDecompressedCount`, `addDecompressedCostTimeTotalNs(long)` — each `var o = owner; if (o != null)
  { o.check("CompressStats.<name>"); }` before mutating) and seven `@VisibleForTesting` unchecked getters
  (`rawCount()`, …) now used by the Prometheus raw getter. `cleanUp()` stays unchecked. All 19 mutation sites were
  rewritten: 13 in `BaseCommand` (`:975, 976, 1210, 1216-1218, 1228-1229, 1273, 1308-1310, 1350`) and 6 in
  `PGroup` (`:397-400, 429-430`); no production read of the fields exists outside `CompressStats`.
  `MultiWorkerServer.onStart` also binds `requestHandlerArray[i].compressStats.bindOwner(slotWorkerOwners[i])`.
  - **Step 2 red matched the plan** — the three new `CompressStatsTest` specs fail with
    `MissingMethodException: bindOwner` / `incRaw` (the mutators, the getters and `bindOwner` do not exist yet);
    the rewritten `test all` passes in the red state.
  - **Added `CompressStatsTest.'test owner thread passes the ownership check'`** — same reason as Task 7: without an
    owner-thread path the mutators' `o.check(...)` lines only ever execute on a throwing path and JaCoCo reports them
    as not-covered.
  - **`CompressStatsTest.'test all'` was rewritten to build its states through the mutators** — the original spec
    assigned absolute values (`compressedCount = 0`, `decompressedCount = 10`, …), which no mutator expresses; it now
    increments/adds into a fresh instance and uses a second instance for the decompressed-only state.
  - **Test reads moved to the getters** — `BaseCommandTest` (18 sites) and `PGroupTest` (4 sites) now call
    `rawCount()` / `compressedCount()` / `totalInputLength()` / `compressedTotalLength()` /
    `decompressedCount()`; `grep` confirms no remaining direct field access in `src/test`, `dyn/src` or `dyn/test`.
  - **Verification** — green: `CompressStatsTest` (5), `BaseCommandTest` (25), `io.velo.command.PGroupTest` (24),
    `RequestHandlerTest` (10), `io.velo.metric.SimpleGaugeTest` (5) — 0 failures/errors, 0 skipped.
    `scripts/jacoco_cover.py io.velo.CompressStats 1 340`: 77/77 lines, all 10 branch lines fully covered (every
    mutator's bound/unbound branch and the raw-getter path); `io.velo.BaseCommand 965 980`: 0 not-covered (only the
    pre-existing `slotWithKeyHash != null && byPassGetSet == null` at `:978` is partial); `io.velo.command.PGroup
    390 435`: all six mutation sites covered, the only not-covered line is the pre-existing `catch (IOException e)` at
    `:435`.
- **Task 9** — `Inner` is now package-private in both classes and holds `final ShardOwner owner` instead of
  `final long expectThreadId`, with a package-private `Inner(ShardOwner owner)` constructor; `BlockingList.Inner.addOne`
  / `releaseRegistration` / `removeOne` and `BlockingZSet.Inner.addOne` / `removeOne` start with
  `owner.check("BlockingList.Inner.<name>" / "BlockingZSet.Inner.<name>")`. `getInner()` / `getInnerOrNull()` match on
  `inner.owner.isOwnerThread()`, and `getInner()` now throws
  `OwnershipViolationException("BlockingList inner not found for thread" / "BlockingZSet inner not found for thread",
  -1, -1, currentThreadId)` instead of `IllegalStateException`. The production static seeds use the non-`@TestOnly`
  `ShardOwner.forCurrentThread(0)` (R2-N8). New `public static void initBySlotWorkerOwners(ShardOwner[])` is called by
  `MultiWorkerServer.onStart` (`:1172-1173`); `initBySlotWorkerEventloopArray(Eventloop[])` stays as a `@TestOnly`
  bridge building `ShardOwner.forTestThreadId(i, tid)` with today's null tolerance and restoring the event loop array
  exactly as passed. OQ5's unchecked sites are untouched: the diagnostics (`blockingClientCount()`,
  `blockingKeyCount()`), `setReplyIfBlockingListExist`'s field accesses, `removeBySocket`'s field / `allWaiters`
  mutations, the `@TestOnly` clear methods, and the null-tolerant resolvers inside `removeEverywhere` / `removeBySocket`
  / `onZSetSaved`.
  - **Step 2 red matched the plan** — the two static-entry-point specs fail with `Expected exception of type
    'io.velo.OwnershipViolationException', but got 'java.lang.IllegalStateException'` (today's `getInner()`), the
    `Inner` self-check specs fail with `Could not find matching constructor for …Inner(io.velo.ShardOwner)`, and the
    two null-tolerant specs pass in the red state.
  - **`initBySlotWorkerOwners` also derives `slotWorkerEventloopArray` from `owners[i].eventloop()`** — production
    owners carry their loop (`new ShardOwner(i, eventloop)` in `onStart`); without this the owner entry point would have
    dropped the event loop array that `removeBySocket` / `removeEverywhere` dispatch over.
  - **Added two specs per class beyond the plan's Step 1 list (R3-N5's package-private-access route)** —
    `test inner self check throws on a foreign thread` and `test inner self check passes on the owner thread` construct
    `new BlockingList.Inner(owner)` / `new BlockingZSet.Inner(owner)` directly and drive
    `addOne` / `removeOne` / `releaseRegistration`, which is the only way to reach the `Inner` self-check branches
    (both lookups already filter by owner). The owner-thread spec also covers the passing branch of
    `owner.check(...)`, for the same JaCoCo reason as Tasks 7 and 8.
  - **Verification** — green: `BlockingListTest` (13), `BlockingZSetTest` (10), `BGroupTest` (51), `RGroupTest` (27),
    `LGroupTest` (41), `ZGroupTest` (14), `SocketInspectorTest` (17), `CGroupTest` (11) — 0 failures/errors, 0 skipped.
    `scripts/jacoco_cover.py`: all three `owner.check(...)` lines in `BlockingList.Inner` and both in
    `BlockingZSet.Inner` covered; both lookups' owner / foreign branches covered; both init entry points and the static
    seed covered; `io.velo.command.BlockingZSet 280 300` = 14/14 with all 4 branch lines covered.
  - **Documented limitation** — `BlockingList.getInnerOrNull()`'s loop-exhausted branch and terminal `return null`
    (`:276`, `:282`) stay uncovered: every caller (`removeEverywhere` inside `oneSlot.asyncExecute`, `removeBySocket`
    inside `eventloop.execute`) runs on an owner thread by construction, and reaching it would require bypassing
    visibility, which Task 11's `scripts/test_field_access_check.sh --include-methods` forbids (R3-N5). `BlockingZSet`'s
    equivalent is covered because `onZSetSaved` resolves on the calling thread.
- **Task 10** — created `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy` (plain helper, not a `Specification`) and
  `src/test/groovy/io/velo/OwnershipViolationTest.groovy` with the eight planned methods. The harness starts 2–4 real
  slot-worker loops on named threads, binds one `ShardOwner` per loop **on the loop thread**, builds
  `SnowFlake[slotWorkers]` / `RequestHandler[slotWorkers]` and binds `snowFlake` / `trainSampleJob` / `compressStats` to
  the owners, calls the 6-arg `initSlots`, `initSlotRuntimeBindings(loops, handlers, owners)`,
  `initSlotTaskRunnables`, `BlockingList` / `BlockingZSet.initBySlotWorkerOwners(owners)`,
  `AclUsers.initBySlotWorkerEventloopArray` + `loadAclFile`, `startIndexHandlerPool`,
  `SocketInspector.initByNetWorkerEventloopArray` + `setSocketInspector`, and publishes
  `STATIC_GLOBAL_V.slotWorkerOwners` / `slotWorkerThreadIds` / `socketInspector`; it exposes
  `runOnWorker(int, Closure)`, `runOnForeignThread(Closure)` (both rethrow the closure's original throwable) and
  `stop()`. Only public / same-package / `@TestOnly` APIs are used — `TestFieldAccessCheck.isFieldAccessible` /
  `isMethodAccessible` allow same-package access, so `handler.snowFlake` / `trainSampleJob` / `compressStats` from
  `io.velo` keeps Task 11's `0 field issues, 0 method issues` reachable.
  - **Step 2 red matched the plan** — `unable to resolve class MultiWorkerTestHarness` (`:compileTestGroovy` failed).
  - **Owners are bound with `execute` + latch, not `submit(...).get()`** — Groovy cannot resolve `Eventloop#submit`
    for a closure (ambiguous overload); the binding still happens on the loop thread and the harness waits for it.
  - **The harness publishes `ConfForGlobal.slotNumber` / `netWorkers` / `slotWorkers`** (as `beforeCreateHandler` does)
    and the spec sets `request.setSlotNumber(harness.slotNumber)` (production does this at `MultiWorkerServer.java:773`);
    without it `BaseCommand.slot` divides by zero.
  - **The harness wires each `TaskRunnable`'s event loop and request handler** (as `eventloopAsScheduler` does) but does
    **not** `arm(...)` them, so no background `doTask` runs during a spec. Without that wiring
    `TaskRunnable.addOneSlotIfCharged` overwrites each slot's `slotWorkerEventloop` / `requestHandler` with `null`,
    which made `DBSIZE`'s `doSthInSlots` fail — caught by the new invariant assertion below.
  - **Added an invariant assertion in the cross-slot spec** — every one of the `slotNumber` slots is initialized and has
    a non-null slot worker event loop.
  - **`test every worker owned service is bound after startup` asserts boundness behaviourally** (a foreign-thread call
    must throw `OwnershipViolationException`) because the services expose no owner getter and Task 10 must not add
    production API; it also asserts the owner threads are pairwise distinct and bound.
  - **`test cross slot commands run on four workers`** picks two keys on two different slots owned by two different
    workers by scanning candidates, then runs `SET` / `GET` / `MSET` / `MGET` / `DBSIZE` on the owning workers
    (`slot % slotWorkers`, the production dispatch rule) and asserts both slots' values plus `DBSIZE == 2`.
    `MSET` / `MGET` are single-key per slot — a genuinely cross-worker multi-key request needs production's split path,
    which `RequestHandler.handle` alone does not perform.
  - **Verification** — green: `OwnershipViolationTest` 8/8, 0 failures/errors, 0 skipped.
    `scripts/jacoco_cover.py io.velo.ShardOwner 1 80` / `io.velo.persist.OneSlot 1597 1605`: the harness exercises both
    the throwing and the passing path of `o.check("OneSlot")`; `ShardOwner.workerId()` and the unbound branches
    (`isBound()` false, `check`'s unbound case, `OneSlot.checkOwner`'s `o == null`) are not reached in this run and stay
    covered by `ShardOwnerTest` / `OneSlotTest`.

### Per-task commits (Task 11 Step 3)

Branch `feat/thread-ownership-phase1`, base `72c16ab0`:

| Task | Commit | Message |
|---|---|---|
| 1 | `b90470fe` | `docs: sync multithreading design with the shard owner model` |
| 1A | `4b4f56bc` | `docs: amend thread ownership design for the phase 1 test scope` |
| 2 | `c686ad8d` | `feat: add shard owner primitive and ownership violation exception` |
| 3+4 | `e473873d` | `refactor: bind shard owners at startup and move one slot ownership to the shard owner` |
| 3+4 follow-up 1 | `30d7b90b` | `refactor: drop the unused local persist slot worker thread ids` |
| 3+4 follow-up 2 | `284c5eef` | `refactor: drop the one slot thread id setter in favor of set owner` |
| 5 | `11b243c9` | `refactor: resolve slot worker index from the shard owner` |
| 6 | `3d19b3fd` | `feat: check shard ownership in snow flake and align its instance with the slot worker` |
| 7 | `73da0fec` | `feat: check shard ownership in train sample job` |
| 8 | `48de361c` | `refactor: encapsulate compress stats behind owner checked mutators` |
| 9 | `2de8716d` | `feat: check shard ownership inside blocking list and zset inners` |
| 10 | `54e409aa` | `test: add multi worker harness and ownership violation spec` |
| 11 | this commit | `docs: add thread ownership phase 1 plan with validation status` |

### Final verification (Task 11 Steps 1-2)

- **Step 1 — enumerated regression set (25 planned `--tests` strings plus R3-N7's `io.velo.command.ClusterxCommandTest`
  and `io.velo.command.ManageCommandTest`):** 27/27 classes ran, **550 tests, 0 skipped, 0 failures, 0 errors**
  (`BUILD SUCCESSFUL in 1m 53s`, with `-I /tmp/opencode/workerHeap.init.gradle` as recorded in the environment
  deviation above).
- **Step 2 — Groovy visibility check:** `scripts/test_field_access_check.sh --include-methods` →
  `Files scanned: 201 | Classes loaded: 2704 | Expressions: 15754 (13944 resolved)`, **`Field issues: 0`,
  `Method issues: 0`**, exit 0.
- **Not run:** the full `:test` suite — the human instructed this execution to run only the related / enumerated
  classes; every class this plan names was run in its own task step or in this regression set.

<!-- appended post-execution -->

## Amendment — drop the OQ3 legacy fallback (human ruling, 2026-12-04)

After Task 11 the human ruled to **drop the fallback** that OQ3 had kept. `Dict` and `SocketInspector` now resolve the
slot-worker index from `ShardOwner.current()` only, and `StaticGlobalV.slotWorkerThreadIds`,
`MultiWorkerServer.slotWorkerThreadIds` and `getSlotThreadLocalIndexByCurrentThread()` are deleted
(`getNetThreadLocalIndexByCurrentThread()` is untouched).

- **No-owner behaviour** — the five `Dict` sites and the two `SocketInspector` slot-branch sites call a private
  `slotWorkerIndex(String what)` that throws `OwnershipViolationException(what, -1, -1, currentThreadId)` when no owner
  is bound on the calling thread. Every production caller of `Dict`'s ctx methods (`BaseCommand:970,1212,1295`,
  `TypeValueCodec` via the type classes, `ManageCommand.groovy:732`) runs on a slot worker, and the `SocketInspector`
  slot branch is only reached from slot workers (net-worker I/O resolves through the net index), so no production path
  loses a legitimate call.
- **TDD** — red: `DictTest.'test compress throws without a shard owner'` and
  `SocketInspectorTest.'test on read and write without a shard owner throw'` failed with
  `Expected exception of type 'io.velo.OwnershipViolationException', but got 'java.lang.NullPointerException'` (the
  legacy scan over a null array); green after the change.
- **Specs migrated** — the specs that used to publish `STATIC_GLOBAL_V.slotWorkerThreadIds` now bind an owner on the
  thread that calls `Dict` / `SocketInspector` (`CompressedValueTest`, `TrainSampleJobTest`, `RedisHHTest`,
  `BaseCommandTest`, `IGroupTest`, `CGroupTest`, `ManageCommandTest`); `MultiWorkerServerTest` lost the field assertions,
  the `m.slotWorkerThreadIds` assignments, the `slotThreadLocalIndexByCurrentThread` half of `test static global v` and
  the `slotWorkerThreadIds` volatile assertion; `MultiWorkerTestHarness` no longer publishes the array;
  `SocketInspectorTest.'test on read and write from a legacy slot worker thread use the legacy scan'` was replaced by the
  no-owner spec; `DictTest`'s owner spec was renamed to `test compress uses the shard owner index`.
  `BaseCommandTest.'test regular Dict without initCtx fails with NPE'` now binds an owner first, so it still fails on the
  missing ctx arrays instead of on the ownership check.
- **Verification** — green: the 11 directly affected classes (158 tests) and the full Task 11 regression set
  (27 classes, 551 tests) — 0 failures / 0 errors / 0 skipped. `scripts/jacoco_cover.py`: all five `Dict` and both
  `SocketInspector` `slotWorkerIndex(...)` sites covered; the remaining `Dict` gaps are the pre-existing
  `SELF_ZSTD_DICT` early returns.

### Follow-up — drop the `long[]` `initSlotRuntimeBindings` bridge (human ruling, 2026-12-04)

The human then pointed out that `LocalPersist` still carried `slotWorkerThreadIds`: after the fallback was dropped the
only remaining occurrence was the parameter of the `@TestOnly long[]` `initSlotRuntimeBindings` bridge, which no
production code calls. The bridge is deleted, so `LocalPersist` now has a single
`initSlotRuntimeBindings(Eventloop[], RequestHandler[], ShardOwner[])` entry point and zero `slotWorkerThreadIds`
references anywhere in `src/main`, `src/test` or `dyn/test`.

- **Call sites migrated (10, all tests)** — `LGroupTest:1297`, `RGroupTest:317, 439, 1142`, `BGroupTest:1724, 2170,
  3010`, `MultiWorkerServerTest:726`, `LocalPersistTest:624, 688` now pass
  `[ShardOwner.forTestThreadId(i, tid), …] as ShardOwner[]`, which is exactly what the bridge built internally, so
  owner identity, `workerId` and null-tolerance are unchanged.
- **Spec renamed** — `LocalPersistTest.'test slot runtime binding tolerates null thread ids'` →
  `'test slot runtime binding tolerates null owners'`; it now calls the single overload with `(ShardOwner[]) null` and
  still covers the null-tolerant path.
- **Verification** — green: `LocalPersistTest` (20), `MultiWorkerServerTest` (31), `BGroupTest` (51), `RGroupTest` (27),
  `LGroupTest` (41), `OwnershipViolationTest` (8), `OneSlotTest` (45) — 223 tests, 0 failures / 0 errors / 0 skipped.
  `grep -rn slotWorkerThreadIds src/main src/test dyn` → no hits; `compileJava` green.

### Follow-up 2 — resolve the net worker index by loop identity (human ruling, 2026-12-04)

The human then asked whether `netWorkerThreadIds` could be simplified. Analysis: `MultiWorkerServer` built and published
a thread-id array only for `StaticGlobalV.getNetThreadLocalIndexByCurrentThread()`, whose sole production reader was
`SocketInspector` — which already holds the authoritative `netWorkerEventloopArray`. The array is therefore deleted and
the index is resolved by loop identity inside `SocketInspector`:

- **Production** — new `private int netWorkerIndex()` compares `Reactor.getCurrentReactorOrNull()` with
  `netWorkerEventloopArray[i]` and returns `-1` when the calling thread runs none of the net loops (same `-1` semantics as
  before). The four call sites (`onConnect`, `onRead`, `onWrite`, `onDisconnect`) use it, and `onConnect` gained the
  `if (threadIndex != -1)` guard the other three already had, so a connect from a non-net thread no longer indexes
  `connectedClientCountArray[-1]`. Deleted: `MultiWorkerServer.netWorkerThreadIds` (field / build / publish),
  `StaticGlobalV.netWorkerThreadIds` and `getNetThreadLocalIndexByCurrentThread()`.
- **TDD** — red: `SocketInspectorTest.'test on connect from a non net worker thread does not throw'` failed with
  `ArrayIndexOutOfBoundsException` and `'test on read on a net worker loop resolves by loop identity'` failed with
  `OwnershipViolationException: SocketInspector.onRead` (the empty thread-id array pushed the call into the slot branch);
  both green after the change.
- **Specs migrated (28 references, 4 files)** — `SocketInspectorTest` drops every `netWorkerThreadIds` write; the
  "not a net worker" specs now rely on a never-inited inspector (`netWorkerEventloopArray == null`); the bug-66
  "freshly constructed inspector" spec binds a `ShardOwner` so its `onRead` / `onWrite` still count through the slot
  branch without any init; `CGroupTest`'s second net worker now re-inits the inspector with both loops;
  `MultiWorkerServerTest.'test static global v'` lost its net-index half and the volatile assertion;
  `MultiWorkerTestHarness` no longer publishes the array.
- **Verification** — green: `SocketInspectorTest` (19), `CGroupTest` (11), `MultiWorkerServerTest` (31),
  `OwnershipViolationTest` (8), `RequestHandlerTest` (10), `BaseCommandTest` (25) — 104 tests; and the full Task 11
  regression set — 27 classes, 553 tests, 0 failures / 0 errors / 0 skipped. `scripts/jacoco_cover.py
  io.velo.SocketInspector`: all four `netWorkerIndex()` sites covered and the new `onConnect` guard's both branches
  covered; the remaining partials are the pre-existing asserts.
- **Flake observed once** — the first full regression run after this change failed
  `OneSlotTest.'test get short type'` at `OneSlotTest.groovy:2225` (an LRU-cache / timing assertion); the class passes on
  its own and the re-run of the full set was green (553/553). Not caused by this change, which touches only
  `SocketInspector` / `MultiWorkerServer` net indexing.

### Follow-up 3 — permanent fix for the Gradle worker heap (human request, 2026-12-04)

The environment deviation recorded at the top of this section said a permanent fix "belongs in `build.gradle` and is
left to the human". The human asked for it, so it is now done:

- **Root cause reproduced** — `./gradlew :compileTestGroovy --rerun` without the init script fails with
  `> Java heap space` (the Groovy compiler worker daemon defaults to `-Xmx512m`).
- **Fix** — `build.gradle` now sets `groovyOptions.forkOptions.memoryMaximumSize = '4g'` for every `GroovyCompile` task
  (`tasks.withType(GroovyCompile).configureEach { … }`, right after the existing `compileGroovy { … }` block).
- **Verification (no init script)** — `./gradlew :compileTestGroovy --rerun` → `BUILD SUCCESSFUL`;
  `./gradlew :test --tests "io.velo.ShardOwnerTest"` → green; the full Task 11 regression set **without**
  `-I /tmp/opencode/workerHeap.init.gradle` → 27 classes, 553 tests, 0 failures / 0 errors / 0 skipped.
  The init script is therefore no longer needed for this repository.
