# Thread-Ownership Phase 3 Implementation Plan (Control Plane Snapshots + Net-Worker-Owned `WAIT` Write Table)

Date: 2026-12-08
Status: Approved for execution
Source: `docs/plans/2026-12-02-thread-ownership-model-design.md` — Phase 3 row of Revision 1 item 11 (`:457`), plus Revision 1 items 2 / 4 / 5 / 6 / 7 / 9 and Revision 2 items 1 / 2 / 3 / 4
Related: `docs/plans/2026-12-02-thread-ownership-model-design.md`, `docs/plans/2026-12-03-thread-ownership-phase1-plan.md`, `docs/plans/2026-12-04-thread-ownership-phase2-plan.md`, `doc/design/11_multithreading_design.md`, `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md`, `doc/skills/velo-design-plan/SKILL.md`, `doc/skills/velo-design-plan/templates/plan.md`, `doc/skills/velo-design-plan/templates/review-round.md`, `AGENTS.md`, `scripts/test_field_access_check.sh`, `scripts/slot_hub_capture_check.sh`, `scripts/jacoco_cover.py`, `src/main/java/io/velo/tools/SlotHubCaptureCheck.java`, `src/main/java/io/velo/tools/TestFieldAccessCheck.java`, `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy`, and the four Phase 2 review reports plus the four fix reports under `/tmp/opencode/` (`phase2_code_review.md`, `phase2_fixes_review.md`, `phase2_round3_review.md`, `phase2_fixes_report.md`, `phase2_fixes2_report.md`, `phase2_fixes3_report.md`, `phase2_round4_fixes_report.md`, `phase2_commit_report.md`)
Reviewed commit: `1797918b` (`feat/thread-ownership-phase2`, identical to `main`)

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Close the two structural gaps the design left to Phase 3 — Gap 3 (control-plane state is plain mutable beans mutated on whichever worker ran the last `CLUSTER *`, read on every net worker under a monitor) and Gap 4 (the `WAIT` write table is still written by slot workers) — and discharge the debt the four Phase 2 review rounds left open, including the unmeasured `get` p50 budget.

**Architecture:** Four independent work groups, each internally ordered so every task compiles and goes green alone:

1. **Carry-over debt (Tasks 1–7).** Small, independent, low-risk corrections to `ShardStorage`, `BaseCommand`, `SlotHubCaptureCheck`, `TestFieldAccessCheck` and `SlotHub`. They touch no Phase 3 type, so they can run before anything else and they shrink the diff the later tasks must reason about.
2. **Performance budget (Tasks 8–9).** Measurement first, decision second, optimisation third — the Phase 2 validation status measured `get` p50 at **+7.5 %** against a **≤ 1 %** budget, and the remedy the Phase 2 plan prescribed was implemented, measured **slower**, and reverted. Task 8 records a fresh measurement with the command the Phase 2 plan actually prescribed (`-Pjmh.fork=2`, never run); Task 9 is gated on its recorded decision.
3. **Net-worker-owned `WAIT` write table (Tasks 10–13).** `ShardStorage` returns the binlog LSN instead of writing the client's socket; the net worker applies a `WriteAttribution` in one place on both the multi-worker and the `isReuseNetWorkerEventloop` path; `WGroup` keeps reading the live `ConcurrentHashMap` (D21 / Q5) while the net worker owns both the writes and the clear; the multi-slot listener lifecycle moves onto one coordinator thread.
4. **Control plane (Tasks 14–18).** `TopologyService` owns cluster metadata: mutations are serialised on a dedicated daemon `topology-writer`, **persisted before published**, published as an immutable `TopologySnapshot` carrying `ShardView` / `NodeView` and both epochs (`clusterMyEpoch` / `clusterCurrentEpoch`), and read lock-free by `checkClusterSlot` and all five `LocalPersist` topology readers (`localAssignedInnerSlots`, `isInnerSlotOwnedByMySelfShard`, `firstOneSlot`, `lastOneSlot`, `nextOneSlot`); transient migration flags move to an in-memory `MigrationState` published by the same writer without touching `nodes.json`; slot re-initialisation fans out through `SlotHub.invokeAllFuture`.

**"Do not change" boundary (from code facts):** slot hashing (`BaseCommand.slot`, `tagHash`); the net/slot worker split and the `isReuseNetWorkerEventloop` single-worker inline path (`src/main/java/io/velo/MultiWorkerServer.java:611-633`, `:1086`); `OneSlot` data structures, WAL, key buckets, chunk segments, binlog and their on-disk formats; `AsyncReply`'s `CompletableFuture` bridging (`src/main/java/io/velo/reply/AsyncReply.java:20-21, 74-76, 141`); the wire protocol and Redis command semantics, except the already-landed `WAIT` semantics; `dyn/` Groovy class loading (`CachedGroovyClassLoader`, `RefreshLoader`); `IndexHandler` / `IndexHandlerPool` / `KeyAnalysisHandler` (`persist/index/**`, Phase 2 D6 ruled (a)); `ShardOwner` / `OwnershipViolationException` (Phase 1). No lock, `synchronized`, or new `volatile` field is added to `SnowFlake`, `TrainSampleJob`, `CompressStats` or any `OneSlot` hot path. `build.gradle`'s test dependency set (`:154-155`, the two `testImplementation` lines; `:156` closes `dependencies {`) stays the whole set — no new dependency (Phase 2 D4 option (A) stands). `nodes.json`'s on-disk JSON shape (`TmpForJson`) is unchanged.

**Tech Stack:** Java 21, Groovy 5.1.3 / Spock 2.4, Gradle 8.14, JaCoCo 0.8.12 (HTML only; `scripts/jacoco_cover.py`), ASM via the shaded `groovyjarjarasm.asm` core + `tree` only, Groovy AST via `org.codehaus.groovy.ast`, JMH 1.36 (`build.gradle:158-169`).

---

## Current Behavior

What the code does at `1797918b`, in the four areas this plan touches. Every claim is anchored in `## Current Code Findings` below; this section is the readable summary.

**1. `WAIT`'s write table is written by slot workers.** `ShardStorage`'s four write entry points call the private `updateLastSetLsnIfPresent` (`src/main/java/io/velo/ShardStorage.java:75-81`), which reaches through the client's socket into `VeloUserDataInSocket.recordLastLsn` (`src/main/java/io/velo/SocketInspector.java:90-100` → `src/main/java/io/velo/VeloUserDataInSocket.java:87-89`). The table is a `ConcurrentHashMap` (`:72`) *because* several slot workers write it. `WGroup.cmdWait` reads it at `src/main/java/io/velo/command/WGroup.java:96` and **clears it from a slot worker** at `:121` and `:158`. Nothing on the net-worker reply path (`src/main/java/io/velo/MultiWorkerServer.java:699-714`, `:717-732`) applies an attribution, and the `isReuseNetWorkerEventloop` single-worker path (`:611-633`) bypasses both.

**2. The multi-slot `WAIT` intersection runs on whichever thread fired.** `settled`, `waiters` and `timers` (`src/main/java/io/velo/command/WGroup.java:126-128`) are shared; `evaluate` (`:162-170`) and `settle` (`:147-160`) run on whichever worker fired the ack or armed the timer, and `settle` cancels listeners belonging to other workers (`:151-153`). `DownstreamRegistry`'s listener maps are plain `LinkedHashMap`s (`src/main/java/io/velo/repl/v2/DownstreamRegistry.java:258-260`) owned by the slot's worker, so a foreign-thread `cancel()` races the owner's iteration (`:779-780`, `:901-902`). The timeout is armed on the *first written slot's* loop (`WGroup.java:206-215`), not on one coordinator.

**3. The control plane is mutable beans behind a monitor the request path takes.** `MultiShard.shards` is a plain `ArrayList` (`src/main/java/io/velo/repl/cluster/MultiShard.java:57`); `getShardBySlot` (`:74`), `mySelfShard` (`:152`), `firstToClientSlot` (`:295`), `lastToClientSlot` (`:316`) and `nextToClientSlot` (`:338`) are `synchronized`; the 0-arg `saveMeta()` (`:268-270`, `public synchronized`) delegates to `saveMeta(boolean)` (`:272-288`, **`private void`, not `synchronized`**) and holds the monitor across JSON serialisation, an atomic file write **and** `LocalPersist.initSlotsAgainAfterMultiShardLoadedOrChanged()` (`:287`) — but **only when it is reached through a `synchronized` caller** (`saveMeta()` `:268`, `reset` `:105`, `refreshAllShards` `:193`, `updateClusterVersion` `:223`); on the **constructor** path (`:96` → `addMySelfIfNeed` `:125`, which is `private void` and not synchronized → `saveMeta(bumpMyEpoch)` at `:143`) **no monitor is held at all** while `nodes.json` is written and the slots are re-initialised (**R3-N11**). That re-initialisation mutates **every** slot's metrics and the first slot's `DynConfig` (`src/main/java/io/velo/persist/LocalPersist.java:517-532`). `MultiWorkerServer.checkClusterSlot` (`:376-426`) takes both monitors on every keyed request, and `LocalPersist.firstOneSlot()` (`:685-697`), `lastOneSlot()` (`:704-711`) and `nextOneSlot(short)` (`:719-733`) enter the same monitor from slot workers / Prometheus scrape (`KeyLoader.java:793, 798`, `OneSlot.java:1491, 3047`, `AGroup.java:308, 508`, `InfoCommand.groovy:172`, `ManageCommand.groovy:609`). Groovy mutates the private `shards` field directly (`dyn/src/io/velo/command/ClusterxCommand.groovy:1099`) and reads `mySelfShard()` from 14 sites.

**4. `ShardStorage` has two unguarded entry points, one eagerly-required service pair, and no slot-match check.** `loadBigStringBody` (`:138-157`) and `putToOneSlot` (`:622-634`) take a `ShardContext` and call no `guard`; `set` requires `trainSampleJob` / `sampleToTrainList` at `:409-410` before any branch that uses them; and all ten `localPersist.oneSlot(...)` resolutions (`:106, 144, 202, 208, 265, 415, 578, 627, 650, 675`) ignore `ctx.slot()`.

## Target Behavior

**1. The `WAIT` write table is net-worker-owned.** No slot worker writes or clears it. `ShardStorage`'s six write entry points return the binlog head LSN (`0L` when nothing was written) instead of touching the socket; the net worker applies attributions in **one** place on **both** the multi-worker and the `isReuseNetWorkerEventloop` path, with `Math::max` per slot; the net worker clears the table when the `WAIT` reply is written. `ShardStorage.remove` returns `RemoveResult(boolean removed, long lsn)` so `DEL`'s count stays correct (D16). Bug 96.4's waiter-socket attribution survives through a net-worker hop (D18).

**2. The multi-slot `WAIT` intersection is confined to one coordinator thread.** The coordinator is the worker `cmdWait` runs on, captured once; every per-slot ack / close listener hops back to it before touching `settled` / `waiters` / `timers` / the intersection; every listener cancellation goes through `SlotHub.post` so it runs on the **owning** worker; the timeout is armed on the coordinator's own reactor.

**3. The control plane has one writer and an immutable published snapshot.** `TopologyService` owns the metadata: mutations are serialised on a dedicated daemon `topology-writer`, **persisted before published**, published as an immutable `TopologySnapshot` indexed by `ShardView[MultiShard.TO_CLIENT_SLOT_NUMBER]` (carrying `NodeView`s, defensive `SlotRange` copies, and both epochs `clusterMyEpoch` / `clusterCurrentEpoch`), and read lock-free by `checkClusterSlot` and all five `LocalPersist` topology readers (`localAssignedInnerSlots`, `isInnerSlotOwnedByMySelfShard`, `firstOneSlot`, `lastOneSlot`, `nextOneSlot`). `MultiShard`'s four mutation methods **keep their synchronous `throws IOException` contract** delegating through `TopologyService.applyOnWriterThread(...)` **without holding `MultiShard`'s monitor across the call** (D24) — eliminating any AB-BA deadlock with `topology-writer` and any rolled-back epoch exposure on persist failure, while keeping `MultiShardTest.groovy:195` green and defining the constructor path. Transient migration flags move to an in-memory `MigrationState` published by the same writer without touching `nodes.json`. Slot re-initialisation fans out through `SlotHub.invokeAllFuture`, with the first slot resolved lock-free from `TopologySnapshot` **on the writer thread before the fan-out** and the `null` case handled explicitly and null-tolerantly (D20, D23, Q6). `Shard` stays the control-plane object; `ShardView` / `NodeView` are the immutable reader views (D19).

**4. The carry-over debt is closed or explicitly deferred.** `ShardStorage`'s two unguarded entry points gain `guard`; the eager `require` pair moves into the branches that use them; every entry point records a slot mismatch through a signature-free `@TestOnly` recorder pinned by a spec (D10); `SlotHubCaptureCheck` fails closed on an unmodelled opcode without poisoning `GOTO`; `TestFieldAccessCheck.checkMethodAccess` reports unresolved receivers informationally.

## Command Path Audit

Every production and spec site the changed symbols reach, enumerated at `1797918b`. This is the inventory Tasks 3, 5, 10, 11, 12, 17 and 18 are written against; the Round 2 review found ~60 sites missing from Revision 1, and all of them are here.

### `ShardStorage` write entry points (6) and their 39 external call sites (14 files)

**Rebuilt from the tree in Revision 3 (R3-N1).** Revision 2's table mis-attributed 11 of the 39 sites (the `set` row listed 10 `removeDelay` sites, one `remove` site and one `putToOneSlot` site) and omitted `SGroup.java:1588` entirely, so it enumerated 38 of 39 while the heading claimed 39. Every row below now lists **its own** sites only.

| Entry point | Declaration | External call sites | Count |
|---|---|---|---|
| `set` | `src/main/java/io/velo/ShardStorage.java:402` | `BaseCommand.java:1080`; `BGroup.java:668`; `GGroup.java:589`; `HGroup.java:558, 602`; `IGroup.java:424, 462, 505, 613`; `LGroup.java:492`; `MGroup.java:417, 524`; `MyRDBVisitorEventListener.java:96, 140, 172`; `RGroup.java:800, 964`; `SGroup.java:1267`; `ZGroup.java:789` | **19** |
| `setCv` | `:284` | `BaseCommand.java:1028`; `CGroup.java:692`; `RGroup.java:456` | **3** |
| `setNumber` | `:324` | `BaseCommand.java:1017` | **1** |
| `putToOneSlot` | `:622` | `BaseCommand.java:1098`; `PGroup.java:407` | **2** |
| `remove` | `:644` | `BaseCommand.java:1115`; `BGroup.java:670`; `DGroup.java:323` | **3** |
| `removeDelay` | `:668` | `BaseCommand.java:1124`; `GGroup.java:585, 773`; `HGroup.java:549, 593`; `LGroup.java:483`; `MGroup.java:752`; `RGroup.java:962`; `SGroup.java:1258, 1588`; `ZGroup.java:780` | **11** |
| **Total** | | **14 files** | **39** |

The row counts add up: `19 + 3 + 1 + 2 + 3 + 11 = 39`. The 14 files are `BaseCommand`, `BGroup`, `CGroup`, `DGroup`, `GGroup`, `HGroup`, `IGroup`, `LGroup`, `MGroup`, `MyRDBVisitorEventListener`, `PGroup`, `RGroup`, `SGroup`, `ZGroup` (`CGroup.java` is the 14th; it appears only in the `setCv` row).

Reproduce with the reviewer's own command:

```bash
git grep -nE 'ShardStorage\.(set|setCv|setNumber|putToOneSlot|remove|removeDelay)\(' 1797918b -- src/main dyn/src
```

→ **39 lines in 14 files**. The narrower `rg -n 'ShardStorage\.(set|putToOneSlot|remove|removeDelay)\(' src/main dyn/src | wc -l` → **35 in 13 files** (it omits the 4 `setCv` / `setNumber` sites, `CGroup.java:692` and `RGroup.java:456` being two of them). **18 internal recursive calls** inside `ShardStorage` are listed in D15 (Revision 2 said 15 in three places — **R3-N15**).

**Why the per-entry-point split matters:** Task 10 changes each entry point's return type differently (`long` for `set` / `setCv` / `setNumber` / `putToOneSlot` / `removeDelay`, `RemoveResult` for `remove`), so an executor working from a row that mixes entry points rewrites the wrong call sites.

### `ShardStorage` read entry points (5) and the 9 `guard` sites

`getCv` (`:96`, guard `:98`), `getValueBytesByCv` (`:168`, guard `:170`), `get` (`:233-247`, guard `:235`), `exists` (`:257`, guard `:258`), `loadBigStringBody` (`:138-157`, **no guard** — Task 1). Write guards: `setCv` `:286`, `setNumber` `:326`, `set` `:404`, `remove` `:645`, `removeDelay` `:669`; `putToOneSlot` (`:622-634`) has **no guard** — Task 1. Ten `localPersist.oneSlot(...)` resolutions at `:106, 144, 202, 208, 265, 415, 578, 627, 650, 675` (D10).

### `save*` twins (28) — D15

11 `ShardContext`-taking (the migrated lambdas call these), 7 `BaseCommand`-taking statics, **10** instance wrappers (`11 + 7 + 10 = 28`); all enumerated declaration-by-declaration in D15. **Revision 2 said 23 and listed only 5 instance wrappers (R3-N2).**

### `SocketInspector.updateLastSetLsn` — 1 production caller, 20 spec callers

Production: `ShardStorage.updateLastSetLsnIfPresent` (`:79`) only. Specs: `src/test/groovy/io/velo/SocketInspectorTest.groovy:43, 106, 107, 108, 123` (the last one passes `null`); `src/test/groovy/io/velo/command/WGroupTest.groovy:159, 180, 193, 207, 229, 246, 256, 258, 272, 351, 352, 363, 364, 374` (**14** — Revision 1 named 1, **R2-N5**).

### The `WAIT` table's other readers / writers

`VeloUserDataInSocket.recordLastLsn` (`:87-89`) and `clearLastLsnBySlot` (`:94-96`): readers are `WGroup.java:96`, `SocketInspectorTest.groovy:111, 120`, `ShardStorageTest.groovy:228`, `MultiWorkerServerTest.groovy:779`, `BlockingListTest.groovy:329, 330, 331, 332`; the **only** `clearLastLsnBySlot()` spec caller is `src/test/groovy/io/velo/SocketInspectorTest.groovy:117`. **Private-field bypasses through an untyped receiver** (an `AGENTS.md` violation the field-access check cannot see): `src/test/groovy/io/velo/CrossSlotLsnTest.groovy:49, 54` (receiver `def userData` at `:30`) and `src/test/groovy/io/velo/VeloUserDataInSocketTest.groovy:38` (receiver `def one` at `:30`). Reflection assertions on the field: `VeloUserDataInSocketTest.groovy:125-126` and `src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy:1100-1101`.

### `BaseCommand` `Request` reachability (D17)

`resetContext` `:170-178`; `init(RequestHandler)` `:429-441`; `init(RequestHandler, Request)` `:797-803` (its **first** statement is the delegating `this.init(requestHandler)` at `:798` — the assignment ordering rule is R3-N8 / D17); `from` `:400-423`; `execute` `@TestOnly` `:500-533`; `XGroup` **5-arg** ctor `:77-82` (it copies **2** fields at `:80-81`, not 3 — **R3-N7**); `RequestHandler.java:178-207` (the 26 `commandGroups[]` constructions, loop at `:205-207`), `:211-214` (`reuseGGroup` / `reuseSGroup` — the two instances that really are reused for writes, reached through `resetContext` at `:579` and `:611`), `:247` (`createCommandGroup` → `commandGroup.init(this, request)`), `:369` **and** `:570` (the two `XGroup` 5-arg construction sites — **R3-N26**), `:298` and `:306` (the only two uses of `commandGroups[]`, both read-only `parseSlots`). Specs using the 1-arg `init` and then writing: `src/test/groovy/io/velo/BaseCommandTest.groovy:1414`, `src/test/groovy/io/velo/command/PGroupTest.groovy:638`.

**Correction to Revision 2 (R3-N27):** the 26 `commandGroups[]` instances are **not** a write-attribution staleness risk — they are used only for read-only `parseSlots` at `RequestHandler.java:298` and `:306` and never reach `resetContext` or a write. Revision 2 cited `:200-214`, which shows only 4 of the 26 constructions. The real reuse risk is `reuseGGroup` / `reuseSGroup` (`:211-214`), which D17's `resetContext` row already covers; `:178-207` is now cited for the 26 instances.

### The Groovy topology surface (D4, Task 17)

12 `MultiShard` mutation call sites in 9 methods; 1 private-`shards` **write** (`ClusterxCommand.groovy:1099`) plus 10 reads; 14 `mySelfShard()` readers; 10 epoch reads at 5 ranges; 30 `ClusterxCommand` + 7 `ManageCommand` migration-flag sites. All enumerated in `## Current Code Findings` and Task 17's `Files:`.

### The control-plane spec surface (D19)

79 `.shards` / `getShards()` references across 6 spec files (`MultiShardTest.groovy`, `LocalPersistTest.groovy`, `MultiWorkerServerTest.groovy`, `ClusterxCommandTest.groovy`, `ManageCommandTest.groovy`, `TmpForJsonTest.groovy`), including 4 `Shard`-identity assertions at `MultiShardTest.groovy:25, 26, 27, 67`. **Split (R4-N4):** the 4 `Shard`-identity assertions and `MultiShardTest`'s persisted specs stay unchanged (D19 keeps `Shard` as the control-plane object); the in-memory direct-mutation specs that mutate `multiShard.shards` without `saveMeta()` before querying snapshot-backed readers call `@TestOnly multiShard.syncSnapshotForTest()` (`MultiWorkerServerTest.groovy:1727-1754, 1826-1856` and `LocalPersistTest.groovy:136, 143` in Task 15; `ClusterxCommandTest.groovy:208-219, 812-825, 894-898` in Task 17); and the **32 migration-flag spec lines** (`ClusterxCommandTest.groovy:380-499, 567-716` — 26 lines; `ManageCommandTest.groovy:1011, 1096, 1105, 1150, 1163, 1166` — 6 lines) migrate to `TopologyService.current().migration()` / `updateMigration(...)` in Task 17.

### `SlotHub` hand-off counter readers (D13)

`rg -l 'handoffCount' src/test dyn/test | wc -l` → **26** files, of which 1 is the harness helper (`MultiWorkerTestHarness.groovy:253-255`) → **25 spec files**. Growth assertions (`> before`): `MGroupTest.groovy:905, 914`, `SGroupTest.groovy:3420, 3429`, `DGroupTest.groovy:808, 817`, and the same shape in the other 21 two-bound-worker specs. Exact-equality assertions (`== before` / `== before + 3`): `SlotHubTest.groovy:447, 462, 475, 497, 517, 538`.

### `SlotHub` lambda sites whose `T` changes or whose LSN must be propagated (D15, R2-N40, R3-N3, R3-N6, R3-N18, R4-N6)

**`T` really changes at one site:** `DGroup.java:320-326` (breaks — `ArrayList<Boolean>` → `ArrayList<RemoveResult>`).

**`return null;` lambdas rewritten to return the LSN (or `WriteAttribution`):** `GGroup.java:772-776, 1058-1067, 1090-1099`; `MGroup.java:408-434`; `SGroup.java:1586-1593, 1991-2002, 2080-2091, 2173-2184`; `ZGroup.java:1324-1328, 1978-1981, 2946-2949` (**R4-N17** — closing lines fixed by +1); and **all ten** `MyRDBVisitorEventListener.java` lambdas (`:95-98`, `:115-119`, `:128-131`, `:139-142`, `:145-149`, `:159-162`, `:170-175`, `:178-182`, `:190-193`, `:200-203`, returning `WriteAttribution` into `ArrayList<Promise<WriteAttribution>>` consumed by `LGroup.java:1270-1280` — **R4-N6**).

**Non-`Void` / `SlotHub.post` write lambdas whose LSN is propagated via result record, `AtomicLong` sink, `@Nullable Request`, or `applyWriteAttributionOnNetWorker` (R4-N6, R4-N7):** `BGroup.java:714-715, 762-770` (D26), `:1422-1434, 1504-1506 → 1555-1558, 1638, 1720-1727, 1788-1790 → 1838-1841, 1897, 2055, 2137-2144, 2168-2175, 2290-2292 → 2364-2367`; `BlockingZSet.java:403-405 → 441`; `BlockingList.java:519-522, 568-571` (D18); `CGroup.java:685-702`; `IGroup.java:369-532, 596-640`; `LGroup.java:689-732`; `MGroup.java:514-539, 751-759`; `PGroup.java:665-692`; `RGroup.java:446-491, 760-802, 868-884, 924-925, 957-967, 1078-1104, 1119-1133` (D18); `SGroup.java:2252-2271`. All enumerated per-site in D15 and Task 10.

The 10 Groovy `as ShardFn` sites are `ManageCommand.groovy:618, 705, 1092, 1149`; `ClusterxCommand.groovy:625, 707, 1035, 1486, 1521`; `InfoCommand.groovy:380` — none reaches a `ShardStorage` write (`rg -n 'ShardStorage' dyn/src` → 0).

### `initSlotsAgainAfterMultiShardLoadedOrChanged` — 3 callers (Task 18)

`src/main/java/io/velo/persist/LocalPersist.java:448` (init-time, no worker loop bound), `src/main/java/io/velo/repl/cluster/MultiShard.java:287` (inside `saveMeta(boolean)`), `dyn/src/io/velo/command/ClusterxCommand.groovy:1289`. `MultiShard.saveMeta(boolean)` (`:272-288`) is also reached from `addMySelfIfNeed(boolean)` (`:125-145`, calling `saveMeta(bumpMyEpoch)` at `:143`), which is reached from the constructor (`:93-97`, `addMySelfIfNeed(true)` at `:96`) and from `reset` (`:105-123`, `addMySelfIfNeed(!isResetEpoch)` at `:115`). The method declares `throws IOException` (`LocalPersist.java:517`) **because its body genuinely can throw**: `LocalPersist.java:528` calls `firstOneSlot.getDynConfig().update(entry.getKey(), entry.getValue())` (`src/main/java/io/velo/persist/DynConfig.java:474-485`, writing `dynConfigFile` atomically at `:479`), which declares `throws IOException` (**R4-N2**). `MultiShard.saveMeta` (`:272`) and `ClusterxCommand.groovy:1280` both declare `throws IOException` too. The working precedent for the target fan-out shape is `LocalPersist.java:858`.

## Open Review Question

**Six** questions need a human ruling before execution (Q1–Q3 from Revision 2, plus Q4 / Q5 / Q6 added in Revision 3 for the two design deviations and the `firstOneSlot() == null` target). Each states the options, the plan's provisional ruling and the evidence; none blocks the other tasks from being written.

### Q1 (D1) — Is Phase 2b a task group inside this plan, or a separate plan?

- **Options:** (a) a task group inside this Phase 3 plan; (b) a separate `docs/plans/<date>-thread-ownership-phase2b-plan.md` with its own consensus loop.
- **Plan's provisional ruling:** **(b)**.
- **Evidence:** the field removal is blocked by a 31-file / 174-call-site spec migration (`rg -o 'prepareLocalPersist' src/test dyn/test --glob '*.groovy' | wc -l` → `174`; `rg -l … | wc -l` → `31`), not by a code change; it is coupled to `ShardServices` provenance, which Task 9 may change; it would put two large signature changes on `BaseCommand` + `ShardStorage` in one review cycle; and the human already ruled Phase 2's D7 = (b) (`docs/plans/2026-12-04-thread-ownership-phase2-plan.md:355`).
- **If the human rules (a):** Tasks 1–18 and the final regression task stand unchanged; a task group "2b" is appended after the final task using the shape at `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:1789-1793`.

### Q2 (D11) — Should the standalone ratchet script get runtime dependency jars on `-cp`?

- **Options:** (a) leave `scripts/slot_hub_capture_check.sh` as is and keep printing the `groovy resolve fallbacks: 15` count; (b) append the runtime dependency jars from `build/libs/lib` so the standalone run matches the Gradle run.
- **Plan's provisional ruling:** **(a)**, with **no task scheduled**.
- **Evidence:** (b) changes what `copyDependencies` must have produced before the script can run at all — the branch its `--compile` flag drives (the flag is documented at `scripts/slot_hub_capture_check.sh:13` and parsed at `:25-28`, setting `FORCE_COMPILE`; the branch is `:48-49`) runs only `:compileJava :compileGroovy`, and the stale/missing-class fallback at `:50-51` runs `:compileJava` alone — and makes the ratchet depend on `build/libs/lib` being populated. The failure mode of (a) is a *false negative* in a shell-only run, and the tool now prints the count (`src/main/java/io/velo/tools/SlotHubCaptureCheck.java:1814-1815`), so the degradation is visible. The in-script comment recording option (A) is at `scripts/slot_hub_capture_check.sh:86-87`.
- **If the human rules (b):** it becomes a new task between Task 7 and Task 8 with `scripts/slot_hub_capture_check.sh` as its only production file.

### Q3 (D12) — Should `checkMethodAccess` report unresolved receivers?

- **Options:** (a) leave it — `checkMethodAccess` is a secondary check and `--include-methods` is not the default gate; (b) record unresolved method-call receivers in `unresolvedFindings` exactly as `checkPropAccess` does, informational and excluded from the exit code.
- **Plan's provisional ruling:** **(b)**, scheduled as **Task 6**.
- **Evidence:** `checkMethodAccess` returns silently at `src/main/java/io/velo/tools/TestFieldAccessCheck.java:1972-1974` for any receiver it cannot resolve, while `checkPropAccess` records an `UNRESOLVED_RECEIVER` finding. (b) **cannot** change the exit code by construction: `execute` at `:381-383` computes `hasIssues` from `fieldFindings()` and `methodFindings()` only and never reads `unresolvedFindings`. Cost: the informational `Unresolved rx` count grows; the exact new number is measured in Task 6 Step 5 and written into this plan's Validation status.
- **If the human rules (a):** Task 6 is deleted from the plan and its `Files:` are untouched.

### Q4 (D16) — Does `ShardStorage.remove` return a primitive `long` (as the approved design says), or a `RemoveResult`?

**Added in Revision 3 (Round 3's meta-finding).** D16 is a deviation from an **approved** design and therefore needs a human ruling, not a silent plan assumption.

- **Options:**
  - **(a)** follow design Revision 2 item 2 (`docs/plans/2026-12-02-thread-ownership-model-design.md:479`) literally: `remove(...)` returns a primitive `long`, `0L` when nothing was written, and the "key existed" bit is recovered some other way (out-parameter, a second `exists` call, a `ShardContext` side channel);
  - **(b)** `remove` returns `public record RemoveResult(boolean removed, long lsn)`; `BaseCommand.remove` keeps `public boolean`, so `DEL`'s Redis-visible count and every existing spec stay unchanged.
- **Plan's provisional ruling:** **(b)**.
- **Evidence:** `ShardStorage.remove` returns `boolean` today (`src/main/java/io/velo/ShardStorage.java:644`, javadoc `@return true if the key was found and removed` at `:642`). Under (a) a *successful* `DEL` on a slot with the binlog off returns `0L`, which `DGroup.java:303-305` (`var isRemoved = remove(slotWithKeyHash); if (isRemoved) { n++; }`) would count as not-removed — a Redis-visible reply bug on top of three compile errors. Recovering the bit with a second lookup costs a second lookup on every `DEL` and re-opens the read/write race between the two calls. `ShardStorageTest.groovy:180` (`def r = group.remove(s1)`) and `:185` (`then: removed`) need **no** change under (b).
- **If the human rules (a):** Task 10's `RemoveResult.java` is deleted, `ShardStorage.remove` returns `long`, `BaseCommand.remove(SlotWithKeyHash)` changes from `public boolean` to `public long`, `ShardStorageTest.groovy:180, 185` and `DGroup.java:303-305` must be rewritten, and a new decision must specify how `DEL` recovers the existed bit. That is a larger diff than (b) and it touches a Redis-visible reply.

### Q5 (D21) — Does `WGroup.wait` read a request-attached immutable `WriteTable` snapshot (as the approved design says), or the live table?

**Added in Revision 3 (Round 3's meta-finding).** D21 is the second deviation from an **approved** design.

- **Options:**
  - **(a)** follow design Revision 1 item 2e (`docs/plans/2026-12-02-thread-ownership-model-design.md:186`) literally: the net worker attaches an immutable `WriteTable` snapshot to the `wait` request, `WGroup` reads it, and the net worker clears the live table when the `WAIT` reply is written;
  - **(b)** keep the live `ConcurrentHashMap` read at `src/main/java/io/velo/command/WGroup.java:96` exactly as it is and move **only the two clears** (`:121`, `:158`) to the net worker (with **no** `Request.lastLsnBySlotSnapshot` field).
- **Plan's provisional ruling:** **(b)**.
- **Evidence:** Revision 1 implemented (a) with an **empty-map fallback** when the request carries no snapshot. That fallback makes every one of `WGroupTest`'s 14 seeded cases fall into the `src/main/java/io/velo/command/WGroup.java:97-100` "no writes → count distinct replicas" branch and changes every asserted reply in the file — and it cannot be fixed in the spec, because `WGroupTest` drives `wait` through `BaseCommand.execute` (`src/main/java/io/velo/BaseCommand.java:500-533`), which has no `Request` and no net worker. (b) still satisfies every ownership invariant: after Task 11 the table is *written* only by the net worker, after Task 12 it is *cleared* only by the net worker, and a slot-worker **read** of a `ConcurrentHashMap` is not a write and is already what happens today. The design's own exit criterion is *"No monitor on `checkClusterSlot`; multi-slot `WAIT` test green; old socket write fields removed"* (`docs/plans/2026-12-02-thread-ownership-model-design.md:457`) — none of which requires (a).
- **If the human rules (a):** Task 12 grows a `Request.lastLsnBySlotSnapshot` field, `WGroup.java:96` changes, `WGroupTest`'s 14 seeding sites must be rewritten to go through a net worker (or a new `@TestOnly` snapshot attach), and every asserted reply in `WGroupTest` must be re-derived. That is a rewrite of the plan's single most reply-sensitive spec file.

### Q6 (D23) — When `LocalPersist.firstOneSlot()` returns `null`, which slot (if any) receives `ConfForGlobal.initDynConfigItems`?

**Added in Revision 3 (R3-N9, R3-N23).** Round 3 could not determine the answer from the tree either; this is a genuine design question, not a plan defect, so it belongs here rather than in a silent assumption.

- **Options:**
  - **(a)** **no slot** — preserve today's behaviour exactly. `LocalPersist.java:522-531` applies `addGlobalMetricsCollect()` and the `initDynConfigItems` loop only when `firstOneSlot() != null` (`:523`), so with `null` there is no target and the work is skipped. `applyFirstSlotDynConfig` becomes explicitly null-tolerant and the skip is pinned by a spec.
  - **(b)** fall back to `oneSlots[0]` — the same fallback `firstOneSlot()` itself already uses when the cluster is disabled (`src/main/java/io/velo/persist/LocalPersist.java:691-693`), so the global dyn-config items always land somewhere.
  - **(c)** apply `initDynConfigItems` to **every** initialised slot when there is no first slot.
- **Plan's provisional ruling:** **(a)**.
- **Evidence:** `src/test/groovy/io/velo/command/FGroupTest.groovy:280-302` pins the precondition (`ConfForGlobal.clusterEnabled = true` + `multiShard.mySelfShard().multiSlotRange.list.clear()` → `localPersist.firstOneSlot() == null` at `:284` and `:302`) **with all slots still initialised**. In that state `LocalPersist.java:522-531` has no `OneSlot` to apply `initDynConfigItems` to, so "assert it was applied" names no target (R3-N23). (b) and (c) are behaviour changes with no recorded justification — (b) in particular would apply global dyn-config items to a slot this node does not own in cluster mode, which is exactly what `LocalPersist.java:685-697`'s cluster-aware resolution exists to avoid. `ConfForGlobal.initDynConfigItems` is populated once at startup (`src/main/java/io/velo/MultiWorkerServer.java:1411-1418`) and is empty in most deployments, so the practical impact of (a) is small — but it is a real gap and a human should close it.
- **If the human rules (b) or (c):** Task 18's spec (c) is rewritten to name the target slot, `applyFirstSlotDynConfig` gains the fallback, and the change is recorded as a behaviour change in the Validation status.

**Not human questions, and why:** D14 is ruled by Task 8's measurement, not by a person. D15, D17, D18, D19, D20 and D22 – D26 are this plan's own rulings; each states its options and reasoning inline, and each is overturnable by the reviewer. The two that deviate from the approved design — **D16** (design Revision 2 item 2, `:479`) and **D21** (design Revision 1 item 2e, `:186`) — are now Q4 and Q5 above, and **D23** is Q6.

---

## Scope

### In scope

- **`TopologyService`, `TopologySnapshot`, `ShardView`, `NodeView`, `TopologyBuilder`, `MigrationState`** — new types; they do not exist anywhere in `src/` or `dyn/` today (verified: `rg -l 'TopologyService|MigrationState|WriteAttribution|TopologySnapshot|NodeView' src dyn` → no match).
- **Bug 97.2 / 97.3** (deferred from Phase 1 by `docs/plans/2026-12-03-thread-ownership-phase1-plan.md:66` and `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:1065, 1094-1098`): the `MultiShard` monitor on the request hot path and the unsynchronised `Shard` / `Node` mutation.
- **`WriteAttribution` on `Request`**, the net-worker application of attributions, and the net-worker ownership of the `WAIT` write table — including the **39** external `ShardStorage` write call sites across **14** files (**35** reaching `set` / `putToOneSlot` / `remove` / `removeDelay` in **13** files, plus **4** reaching `setCv` / `setNumber`), the **six** write entry points themselves, and the **28** `save*` twins that wrap them (D15, D16; **Revision 2 said 23 — R3-N2**).
- **The multi-slot `WAIT` listener lifecycle** (design Revision 2 item 4b, `:487`), including the invariant *"no intersection state is touched from more than one thread"*.
- **Carry-over debt from the four Phase 2 review rounds** — N1, N2, N3, N5 and **three of N7's seven sub-items** of `phase2_code_review.md`; FN5's `AtomicLong` note; R3-N2's standalone-classpath exposure; R3-N3's unexercised cycle guard; the residual fail-open paths in `SlotHubCaptureCheck`; `checkMethodAccess`'s silently skipped unresolved receivers.
- **Explicitly deferred carry-over debt** (R2-N21) — **N6** (overstated assertions in `SocketInspectorTest` / `ShardStorageTest`) and **four of N7's seven sub-items**: the ~15 unused `oneSlot` / `dstOneSlot` / `srcOneSlot` locals, the `BGroup` `popZSetOneReply` / `popZSetValuesReply` `private static` delegates, and N6's `SocketInspectorTest` / `ShardStorageTest:296-307` assertion wording. Reasons are recorded in "Deferred scope".
- **The `get` p50 performance budget** — measurement, decision, and (conditionally) the `ShardServices`-per-`RequestHandler`/`OneSlot` optimisation.

### Out of scope (explicit)

- **Phase 2b — removing the worker-owned service fields from `BaseCommand` / `RequestHandler`.** Ruled a **separate plan** (D1 below); recorded in "Deferred scope".
- **`RuntimeFlags` and Bug 97.6** — dropped by design Revision 1 item 9 (`:394`): the three `Debug` flags are already `volatile` (`src/main/java/io/velo/Debug.java:31, 37, 43`) and the five type-limit statics were already `volatile` before Phase 1.
- **Bug 98.1** (`MyRDBVisitorEventListener`'s pre-existing split-hash parent-slot dispatch and always-empty `rhk`) — preserved, not fixed, exactly as Phase 2 recorded it (`docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3410`). Task 3 must not "fix" it as a side effect of the slot-resolution change.
- **Bug 97.1 / 97.5 / 97.7** — fixed in Phase 1; they must stay green.
- **The `BlockingList.removeBySocket` / `BlockingZSet.removeBySocket` net-worker fan-outs** (now at `src/main/java/io/velo/command/BlockingList.java:698` and `src/main/java/io/velo/command/BlockingZSet.java:472` per `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3414`) — recorded residual, untouched.
- **`IndexHandler` / `IndexHandlerPool` / `KeyAnalysisHandler`** — `persist/index/**` stays out, per Phase 2 D6 (a).
- **`FailoverManager`** — verified to hold no `MultiShard` reference (`rg -n 'multiShard|MultiShard|saveMeta' src/main/groovy/io/velo/repl/cluster/watch/FailoverManager.groovy` → no match), so it is not part of the topology-writer surface.
- **Any change to `nodes.json`'s JSON shape, `TmpForJson`, the replication protocol, or the cluster gossip / controller contract.**
- **A live Velo-vs-Redis differential for `WAIT`.** The `WAIT` semantics change already landed with the Bug 97.4 point fix; Phase 3 changes only *which thread* owns the table, not what `WAIT` returns. If Task 13's lifecycle rewrite changes an observable reply, the differential in `AGENTS.md` becomes required for that task — stated in its Validation block.

### Already landed — not in this plan

| Delivered | Where (verified at `1797918b`) |
|---|---|
| **`wait` is a pipeline barrier** (design Revision 1 item 2a) | `src/main/java/io/velo/MultiWorkerServer.java:751-759` (`isConnectionStateCommand`), `\|\| "wait".equals(cmd);` at **`:758`** |
| **`lastSetSeq` / `lastSetLsn` / `lastSetSlot` removed**; `SocketInspector.updateLastSetSeq` gone (design Revision 1 item 2d, Revision 2 item 2) | `rg -n 'lastSetSeq\|lastSetLsn\|lastSetSlot' src/main` → the only hits are the `updateLastSetLsn` javadoc at `src/main/java/io/velo/SocketInspector.java:80-89` and the method declaration at `:90` (body `:90-100`); the fields are gone from `src/main/java/io/velo/VeloUserDataInSocket.java` |
| **Per-slot `WAIT` with replica intersection** (design Revision 1 item 2e) | `src/main/java/io/velo/command/WGroup.java:105-119` (`SlotTarget`s), `:131-145` (`caughtUpReplicas` intersection), `:224-226` (`SlotTarget` record); `src/main/java/io/velo/repl/v2/DownstreamRegistry.java:575` (`replicasAtOrAbove`), `:592` (`replicaIdentity`) |
| **Reusable per-ack listener** (design Revision 2 item 4b, first half) | `src/main/java/io/velo/repl/v2/DownstreamRegistry.java:606` (`registerAckListener`), `:623` (`registerCloseListener`); used at `src/main/java/io/velo/command/WGroup.java:177, 179` |
| **Per-slot table with `max` merge** | `src/main/java/io/velo/VeloUserDataInSocket.java:72` (`ConcurrentHashMap`), `:77` (`getLastLsnBySlot`), `:87-89` (`recordLastLsn` → `merge(slot, lsn, Math::max)`), `:94` (`clearLastLsnBySlot`) |
| **Bug 97.4 point fix** | `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md` — **at `1797918b` the file is 1149 lines**; the `c57ea3b1` / Bug 97.4 fix record the plan previously cited at `:1196` and `:1386` exists **only in the uncommitted working tree** (a single `@@ -1149,0 +1150,290 @@` hunk). Every other citation into that file in this plan (`:1065`, `:1094-1098`, `:133-180`, `:230-270`, `:508`, `:684`, `:743`) is HEAD-resident and valid. **The Bug 97.4 point fix itself is landed code, not a doc line** — its evidence is `src/main/java/io/velo/command/WGroup.java:125-198` plus `src/main/java/io/velo/repl/v2/DownstreamRegistry.java:606-612, 623-629`. |
| **Phase 2 exit criterion** — no deprecated hand-off helper left; `R1 = 0`, `R2 = 0` | `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3376-3378` |
| **`pop()` underflow fails closed; `IntInsnNode`, `CHECKCAST`, `LASTORE`/`DASTORE`, `DUP_X2`, `DUP2_X1`, `DUP2_X2` all modelled** (B3, FN2) | `src/main/java/io/velo/tools/SlotHubCaptureCheck.java:992-1002` (poison on underflow), `:786-799` (`IntInsnNode`; the switch closes at `:797`, `return;` at `:798`), `:770-775` (`CHECKCAST` preserves the `Val`), `:846` (`LASTORE`/`DASTORE` pop 4), `:861` (`DUP_X2`), `:884` (`DUP2_X1`), `:896` (`DUP2_X2`) |
| **`SlotHub` off-reactor race fixed** (B1, FB1) | `src/main/java/io/velo/SlotHub.java:134-156` (`invokeAll` pre-checks before dispatching), `:168` (`wouldDispatchToForeignLoop`), `:191` (`aggregate`), `:226` (`invokeToFuture`), `:330` (`invokeFuture`), `:343` (`invokeAllFuture`) |

### Deferred scope — Phase 2b: remove the worker-owned service fields from `BaseCommand` / `RequestHandler`

**Ruled a separate plan** (D1). Its measured shape, for that plan to start from:

- **Files:** `src/main/java/io/velo/BaseCommand.java:244` (`dictMap`), `:253` (`requestHandler`), `:262` (`workerId`), `:264` (`slotWorkers`), `:277` (`slotNumber`), `:279` (`compressStats`), `:282` (`trainSampleListMaxSize`), `:292` (`snowFlake`), `:294` (`trainSampleJob`), `:296` (`sampleToTrainList`); `src/main/java/io/velo/BaseCommand.java:400-423` (`from`), `:429-441` (`init`, 1-arg), `:797-803` (`init`, 2-arg), `:372-393` (`mockAGroup`, 11-arg); `src/main/java/io/velo/RequestHandler.java:89` (`snowFlake`), `:91` (`trainSampleListMaxSize`), `:93` (`compressStats`), `:107` (`trainSampleJob`), `:108` (`sampleToTrainList`), `:685` (the Prometheus raw getter that reads `sampleToTrainList.size()` off-thread); `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy:89-93` (the `snowFlakes[i]` / `handlers[i]` / three `bindOwner` lines that write the services).
- **The blocking prerequisite:** **174** `prepareLocalPersist` call sites across **31** files bootstrap without binding a `RequestHandler[]` (verified at `1797918b`: `rg -o 'prepareLocalPersist' src/test dyn/test --glob '*.groovy' | wc -l` → `174`; `rg -l 'prepareLocalPersist' src/test dyn/test --glob '*.groovy' | wc -l` → `31`). The bootstrap helper is `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:36-49`, which calls only `initSlots` + `debugMode()`. Under Phase 2's D12 those specs resolve their context through `ShardServices.unbound()` / `BaseCommand.servicesSnapshot()` (`src/main/java/io/velo/BaseCommand.java:777-786`), so the fields cannot be deleted before that spec family binds real handlers.
- **Deferred carry-over debt (R2-N21), with reasons:** `phase2_code_review.md` **N6** (`:275-284`, "Overstated assertions in `SocketInspectorTest` and `ShardStorageTest`") has no task because two of its four sub-items (`ShardStorageTest:169-187`, `:342-370`) are rewritten by Tasks 10–11 anyway and the other two (`SocketInspectorTest:999-1024`, `ShardStorageTest:296-307`) are assertion-wording fixes with no production impact. **Four of N7's seven sub-items** are also deferred: the ~15 unused `oneSlot` / `dstOneSlot` / `srcOneSlot` locals (`BGroup.java:731`, `EGroup.java:214`, `MGroup.java:414, 480, 513, 695`, `PGroup.java:630, 663`, `SGroup.java:1426, 1530, 1705`, `ZGroup.java:1529, 1734, 2879`, `RGroup.java:1056-1057`, `BlockingList.java:515`) each need an independent deadness re-check plus a suite run, and `AGENTS.md` forbids batching unrelated changes into one commit; the `BGroup.java:2199-2204` / `:2240-2245` `popZSetOneReply` / `popZSetValuesReply` `private static` delegates are a behavioural refactor that belongs with Phase 2b. **Task 4b covers the three N7 sub-items that are pure deletions or one-line fixes** (`DGroup.java:8, 13`, `ReplConsts.java:7-9`, `MGroup.java:687` + `:696`).
- **`ShardServices` provenance coupling:** today `ShardContext.of` (`src/main/java/io/velo/ShardContext.java:33-48`) builds a fresh `ShardServices` per call from the bound handler plus the caller's fallback. **Task 9 of this plan changes exactly that** — so if Task 9 lands, Phase 2b inherits a `ShardServices` that no longer comes from `BaseCommand`; if Task 9 is skipped (D14), Phase 2b must introduce it. That coupling is the reason Phase 2b is sequenced after this plan, not merged into it.

---

## Decisions

Each states the options considered and the ruling this plan assumes, so the plan is executable either way. **D1, D11, D12, D16, D21 and D23 are the six that need a human ruling before execution** (Revision 2 said three — the Round 3 meta-finding moved the two design deviations D16 and D21 into `## Open Review Question`, and R3-N9 / R3-N23 moved D23 in); D14 is ruled by Task 8's measurement and the rest are the plan's own judgement, recorded so the reviewer can overturn them. The six human questions are enumerated in one place in `## Open Review Question`; **D16 – D21 are new in Revision 2** and **D22 – D26 are new in Revision 3**.

### D1 — Is Phase 2b a task group inside this plan, or a separate plan? **(needs a human ruling)**

**Options:** (a) a task group inside this Phase 3 plan; (b) a separate `docs/plans/<date>-thread-ownership-phase2b-plan.md` with its own consensus loop.

**Plan assumes (b).** Reasoning, in order of weight:

1. **It is blocked by a 31-file test migration, not by a code change.** The fields cannot be deleted while 174 `prepareLocalPersist` call sites bootstrap without a `RequestHandler[]` (measured above). Folding a 31-file spec rewrite into this plan would make every task in it depend on a test migration that has nothing to do with topology or `WAIT`.
2. **It is coupled to `ShardServices` provenance, which Task 9 of this plan changes.** `BaseCommand.servicesSnapshot()` (`:777-786`) is the only producer of the fallback `ShardServices` today; Task 9 may move that snapshot onto `RequestHandler` / `OneSlot`. Deciding the field removal before Task 9's measurement would commit the plan to a provenance shape the measurement may contradict.
3. **It would put two large signature changes on the same files in one review cycle.** Task 10 changes `ShardStorage`'s **six** write signatures (they start returning a binlog LSN / a `RemoveResult`) and `ShardOpts`'s use of `socket`; Phase 2b changes `BaseCommand`'s field set and both `from` / `init`. Two concurrent signature changes on `BaseCommand` + `ShardStorage` is exactly the shape that produced Rounds 2–5 of the Phase 2 plan.
4. **Phase 2's D7 was already ruled (b) by the human** (`docs/plans/2026-12-04-thread-ownership-phase2-plan.md:355`), and its rationale — "cross-shard capture is already structurally blocked once `SlotHub` + `R1`/`R2 == 0` land" — still holds at `1797918b`.

**If the human rules (a):** Tasks 1–18 and the final regression task of this plan stand unchanged, and a Task group "2b" is appended after the final task, using the Files / red step / green step / JaCoCo / commit shape already written out in `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:1789-1793`. Nothing in Tasks 1–18 depends on it. (**R3-N14:** Revision 2 said "Tasks 1–20 … Nothing in Tasks 1–19", but there is no Task 19 — the task headings are 1, 2, 3, 4, 4b, 5 … 18 and the final regression task. Every cross-reference now says "Tasks 1–18 and the final regression task".)

### D2 — `TopologyService` writer placement and publish ordering

Design open decision 1 (`:267`) and Revision 1 item 4 (`:375`) already ruled: a **dedicated daemon single-thread `topology-writer`**, **persist → publish → fan out**, shut down in `onStop()` / `resetForTest()`. **Adopted, with the shutdown host and ordering specified (R2-N36, R4-N14):** `MultiWorkerServer` has **no** `resetForTest()` — its only shutdown hook is `onStop()` at `src/main/java/io/velo/MultiWorkerServer.java:1252-1253`. `resetForTest()` exists on `src/main/java/io/velo/acl/AclUsers.java:102`, `src/main/java/io/velo/persist/LocalPersist.java:816` and `src/main/java/io/velo/repl/v2/RoleController.java:224`. **The writer executor is shut down from `MultiWorkerServer.onStop()` BEFORE `localPersist.cleanUpAsync().get(30, TimeUnit.SECONDS)` (`:1281`)** (so no in-flight `SlotHub.invokeAllFuture` fan-out races slot cleanup), from `LocalPersist.resetForTest()` (`:816`, when `multiShard != null`, BEFORE setting `multiShard = null` at `:818`), from `LocalPersist.cleanUp()` (`:800-810`), before overwriting any prior `this.multiShard` in `LocalPersist.initSlots()` (`:435`), and via `MultiShard.close()` (`AutoCloseable`) for standalone test constructions; no new `MultiWorkerServer` hook is added. This plan adds only the concrete anchors: the writer must not be slot worker 0 and must not be the primary reactor, and an `IOException` means **no publication** (preserving `MultiShardTest.groovy:195`'s rollback semantics).

**Where `TopologyService` is constructed (corrected in Revision 3, R3-N10; citation fixed in Revision 4, R4-N17).** Revision 2 said it "hangs off `LocalPersist.getMultiShard()` (`src/main/java/io/velo/persist/LocalPersist.java:778`)", but `MultiShard` is itself constructed **inside `LocalPersist.initSlots(...)` (`src/main/java/io/velo/persist/LocalPersist.java:409-450`, construction at `:435`)** and its own constructor calls `addMySelfIfNeed(true)` at `src/main/java/io/velo/repl/cluster/MultiShard.java:96` → `saveMeta(bumpMyEpoch)` at `:143` — i.e. **before** `getMultiShard()` can return anything. So `TopologyService` is constructed **by `MultiShard`'s constructor** (`:93-97`, before `loadMeta()` at `:95`), `MultiShard` exposes `getTopologyService()`, and `LocalPersist.getTopologyService()` delegates to `multiShard.getTopologyService()`. That also makes the writer executor exist on the constructor path, which D24 needs.

**Lock-order / deadlock-freedom invariant (R4-N1):** **no method may hold `MultiShard`'s monitor while waiting on `topology-writer`, and `topology-writer` must never call any `synchronized` method on `MultiShard` during build / persist / publish / fan-out.** Inputs are snapshotted under a brief `synchronized` helper before submitting to `topology-writer` (which owns the canonical `List<Shard>` and epochs). Only after `nodes.json` is written atomically and `TopologySnapshot` is published does `topology-writer` invoke a non-blocking `MultiShard.syncFromWriter(...)` write-back (acquiring `MultiShard`'s monitor briefly to sync legacy `shards`/`clusterMyEpoch`/`clusterCurrentEpoch`, never calling `topology-writer` back). The strict lock order `topology-writer → MultiShard monitor` makes AB-BA deadlock mathematically impossible.

### D3 — `TopologySnapshot` shape: array or map

Design Revision 1 item 4 (`:375`) says index with `ShardView[MultiShard.TO_CLIENT_SLOT_NUMBER]` to avoid `int` boxing on every `checkClusterSlot` call. **Adopted.** `MultiShard.TO_CLIENT_SLOT_NUMBER` is `16384` (`src/main/java/io/velo/repl/cluster/MultiShard.java:26`), so the array is 16384 references — acceptable. The alternative (`Map<Integer, ShardView>`) boxes on every keyed request and is rejected.

### D4 — Does `TopologyService` replace `MultiShard`, or wrap it?

**Options:** (a) `TopologyService` **owns** the metadata and `MultiShard` becomes a persistence-only DTO; (b) `TopologyService` **wraps** an existing `MultiShard` and copies out of it on every publish.

**Plan assumes (a)**, with a migration shape that keeps every intermediate commit compiling and deadlock-free: `MultiShard` keeps its public API and its `nodes.json` read/write format, and its four mutation methods (`reset` `:105`, `refreshAllShards` `:193`, `updateClusterVersion` `:223`, `saveMeta` `:268`) become thin delegates that hand the mutation to `TopologyService.applyOnWriterThread(...)` **without holding `MultiShard`'s monitor across the call** (**R4-N1 / D24** — dropping `synchronized` from those four mutation signatures so no thread ever holds `MultiShard`'s monitor while waiting on `topology-writer`, while keeping `public … throws IOException` and preserving `MultiShardTest.groovy:195`). `MultiShard`'s `Shard`-returning readers (`getShardBySlot` `:74`, `mySelfShard` `:152`, `firstToClientSlot` `:295`, `lastToClientSlot` `:316`, `nextToClientSlot` `:338`) keep `synchronized` for legacy control-plane and spec callers (D19) and are no longer on the request / `LocalPersist` hot path once Task 15 lands. Option (b) is rejected because it would keep the live mutable `ArrayList<Shard> shards` (`src/main/java/io/velo/repl/cluster/MultiShard.java:57`) reachable from Groovy. **Correction to Revision 1 (R2-N6):** `getShards()` (`:64-66`) has **zero** external callers — its only caller anywhere in the repo is `MultiShard.java:175` (`shards.addAll(tmp.getShards())`, i.e. `TmpForJson.getShards()` at `src/main/java/io/velo/repl/cluster/TmpForJson.java:17`). The real leak is **Groovy property access** on the private field: `dyn/src/io/velo/command/ClusterxCommand.groovy` reads `multiShard.shards` at `:283, 507, 721, 845, 860, 887, 929, 1322, 1543, 1607` and **writes** it at **`:1099`** (`multiShard.shards << new Shard(nodes: [node])`) — a production mutation of the private field that bypasses every `synchronized` delegate. Option (b) would leave that write outside the writer thread, which is exactly what Bug 97.2 is.

### D5 — `MigrationState`: inside the snapshot, or beside it?

Design Revision 2 item 4a (`:486`) says `updateMigration(UnaryOperator<MigrationState>)` publishes a new snapshot **without** writing `nodes.json`, and Revision 1 item 9's sketch (`:448-449`) puts `MigrationState` **inside** `TopologySnapshot`. **Adopted as sketched** — one `AtomicReference<TopologySnapshot>` and one publication path, so a reader can never see migration flags from epoch N with shard ranges from epoch N−1. The transient flags today are `Shard.importMigratingSlot` / `exportMigratingSlot` (`src/main/java/io/velo/repl/cluster/Shard.java:120-121`), written without persistence from `dyn/src/io/velo/command/ManageCommand.groovy:616, 689, 702` and `dyn/src/io/velo/command/ClusterxCommand.groovy:1399-1400, 1405-1406`.

### D6 — `WriteAttribution` carrier

Design Revision 1 item 2d (`:360`) and Revision 2 item 2 (`:479`) ruled: primitive `short writeSlot` / `long writeLsn` plus a nullable `List<WriteAttribution> extraWrites` **on `io.velo.decode.Request`**, zero allocation for a single-slot write, no `CommandResult` / `AsyncReply` change. **Adopted unchanged.** `Request` is a plain class (`src/main/java/io/velo/decode/Request.java:17`) that already crosses the slot→net `submit` happens-before edge (`src/main/java/io/velo/MultiWorkerServer.java:681-697`), so it is the correct carrier.

### D7 — Does `ShardOpts` keep its `socket` component?

**Options:** (a) keep `ShardOpts.socket()` for Bug 96.4 waiter-socket attribution and stop using it for LSN recording; (b) remove `socket` from `ShardOpts` entirely.

**Plan assumes (a).** The `socket` record component is `src/main/java/io/velo/ShardOpts.java:28` (the record header spans `:27-28`; the `@param socket` javadoc is at `:25`), and `withSocket(ITcpSocket)` is the factory at `:59`. It is load-bearing for `BlockingList`'s move delivery (`docs/plans/2026-12-04-thread-ownership-phase2-plan.md:1824`, Checklist 22) and for `RGroup`'s blocking chain. Only the **LSN-recording** use disappears: `ShardStorage.updateLastSetLsnIfPresent` (`src/main/java/io/velo/ShardStorage.java:75-81`) is deleted and the **six** write entry points return the LSN instead. Option (b) would re-open Bug 96.4.

**Consequence this revision had to rule (R2-N4) — see D18.** Keeping `ShardOpts.socket()` is **not sufficient** to keep Bug 96.4 green: after Tasks 10–11 no slot worker writes the socket's table, so `src/test/groovy/io/velo/command/BlockingListTest.groovy:329` and `:331` (`getLastLsnBySlot().get((short) 0) > 0L` on the **waiter's** socket after a real move delivery) would become `null > 0L`. D18 rules the net-worker attribution path that keeps them green.

### D8 — Where are attributions applied, and who clears the table?

Design Revision 1 item 2b/2c (`:358-359`) ruled: one place, on **both** the multi-worker and the `isReuseNetWorkerEventloop` path, with `max` per slot; and the net worker clears the table when the `WAIT` reply is written (`:186`). **Adopted**, with the concrete anchors: the multi-worker path is `getByteBufPromiseByOtherEventloop`'s `.map` (`src/main/java/io/velo/MultiWorkerServer.java:699-714`) plus `transferAsyncReply` (`:717-732`), and the single-worker path is `handleRequest`'s `isReuseNetWorkerEventloop` branch (`:611-633`). **Consequence to accept:** `WGroup.cmdWait` currently calls `veloUserData.clearLastLsnBySlot()` itself from a slot worker (`src/main/java/io/velo/command/WGroup.java:121, 158`); Task 12 removes both calls, because a slot worker must not mutate a net-worker-owned table.

### D9 — The multi-slot `WAIT` coordinator thread

`WGroup.parseSlots` returns an empty list (`src/main/java/io/velo/command/WGroup.java:52-54`), so `Request.getSingleSlot()` (`src/main/java/io/velo/decode/Request.java:208-219`, returning `SLOT_CAN_HANDLE_BY_ANY_WORKER` at `:214`; the constant itself is at `:203`) returns `-1` and `handleRequest` picks a **random** worker (`src/main/java/io/velo/MultiWorkerServer.java:637-641`). Design Revision 2 item 4b (`:487`) says the intersection is evaluated on "one coordinator thread (the slot worker that runs `WAIT`)". **Adopted (R4-N10):** resolve `final Eventloop coordinatorLoop = currentLoop != null ? currentLoop : firstWrittenSlotLoop(targets);` **once** at the top of `cmdWait` (renaming `timeoutEventloop` at `src/main/java/io/velo/command/WGroup.java:206-215` to `firstWrittenSlotLoop`). Every per-slot ack / close callback, every remote registration hand-back (`(short slot, Cancellable)`), the `settled` / `waiters` / `timers` state, and the timeout arming all run **strictly on `coordinatorLoop`** (or synchronously on the calling thread when `coordinatorLoop == null`); every listener cancellation goes through `SlotHub.post(...)` (the cleanup category the design allows, `:269`) so it runs on the **owning** worker, keeping `DownstreamRegistry`'s `LinkedHashMap`s and `Cancellable` handles strictly owner-thread-confined.

### D10 — `ShardStorage` slot resolution (review finding N3) versus Bug 98.1

`phase2_code_review.md` N3 asks `ShardStorage` to use `ctx.slot()` instead of `localPersist.oneSlot(s.slot())` and to assert the two match, but says to do so only "once `MyRDBVisitorEventListener`'s pre-existing split-hash slot mismatch is fixed". Bug 98.1 is **not** fixed and is out of scope here.

**Options:** (a) switch to `ctx.slot()` and let `MyRDBVisitorEventListener`'s mismatch throw; (b) keep the resolver and add a `boolean requireSlotMatch` opt-in parameter to every entry point; (c) keep the resolver, change **no** signature, and add a `@TestOnly` mismatch **recorder** plus a spec that pins the mismatch count at exactly the known Bug 98.1 sites.

**Plan assumes (c) — re-ruled in Revision 1, made verifiable in Revision 2 (R2-N7).** Rationale:

- (a) silently converts a known, recorded, out-of-scope bug into a Phase 3 crash.
- (b) reproduces exactly the shape Phase 2's D13 rejected (`docs/plans/2026-12-04-thread-ownership-phase2-plan.md:443`: "a caller that forgets one fails **silently** (wrong store, missing LSN) rather than at compile time"). **Eleven** `public static` entry points plus their `BaseCommand` wrappers plus **28** `save*` twins (**R3-N2** — Revision 2 said 23) would each grow a boolean whose default is the safe value — a *forgotten* `false` is a silent hole, not a compile error.
- (c) makes the mismatch **visible and pinned** with no signature change.

**What "verifiable" now means, precisely.** The claim "a third mismatch site anywhere in production therefore fails the suite" is only true if **every** entry point is instrumented, so Revision 2 fixes the instrumented set and the decision rule:

1. **Instrumented set = all 11 `public static` entry points that resolve a slot, with single-count non-recursive delegation and null-safe `s` (R4-N11).** Nine already call `guard` — `getCv` (`:96`, guard `:98`), `getValueBytesByCv` (`:168`, guard `:170`, `@Nullable s` — **must guard `if (s != null)` before reading `s.slot()`**), `get` (`:233`, guard `:235`), `exists` (`:257`, guard `:258`), `setCv` (`:284`, guard `:286`), `setNumber` (`:324`, guard `:326`), `set` (`:402`, guard `:404`), `remove` (`:644`, guard `:645`), `removeDelay` (`:668`, guard `:669`) — plus the two Task 1 adds a guard to, `loadBigStringBody` (`:138`, also null-check `if (s != null)`) and `putToOneSlot` (`:622`). The recorder call goes **next to each `guard`**, and internal recursive calls inside `ShardStorage` (`get` → `getCvInternal` / `getValueBytesByCvInternal`; `getCv` / `getValueBytesByCv` → `loadBigStringBodyInternal`; `setCv` / `setNumber` / `set` → `setNumberInternal` / `setInternal` / `putToOneSlotInternal`) route through `private static` non-re-recording helpers so every external call increments **at most once** (preventing the 2×–4× double-counting that would break Task 3 Step 1(a)-(b), and aligning cleanly with Task 9's single-guard `get` path).
2. **The ten `localPersist.oneSlot(...)` resolutions are the recorder's sites** — `src/main/java/io/velo/ShardStorage.java:106, 144, 202, 208, 265, 415, 578, 627, 650, 675` (identical to `/tmp/opencode/phase2_code_review.md:249`, N3's own location list). `:202` and `:208` are inside `getValueBytesByCv` and `:578` inside `set`, so instrumenting the entry points covers them.
3. **How the expected count is derived.** It is *not* asserted as a magic number: Task 3 Step 1(b) first runs `load-rdb` with the recorder off, then with it on, and asserts `count_with_recorder == count_without_recorder_baseline`, where the baseline is established by an explicit enumeration. The known Bug 98.1 sites are the `MyRDBVisitorEventListener` split-hash parent-slot dispatches: the three `ShardStorage.set` calls at `src/main/java/io/velo/command/MyRDBVisitorEventListener.java:96, 140, 172` inside the `SlotHub.invoke` lambdas that open at `:95, 139, 170`. `/tmp/opencode/phase2_code_review.md:252` names only `:139, 170` (the 2nd and 3rd lambda opens); whether `:96` is also a mismatch is **not established by any document**, which is why the count must be measured, not asserted.
4. **The executor's decision rule for a count other than 2.**
   - **count == 2** → record it, green, done. This is the expected outcome.
   - **count > 2** → do **not** weaken the assertion. Record every mismatch site (the recorder also logs `slot` + `ctx.slot()` + a stack-trace element on first occurrence per site), decide per site whether it is a *new* Bug-98.1-class pre-existing defect (preserve, add to the doc's out-of-scope list, pin the new count) or a Phase 3 regression (fix it in Task 3). Either way the pinned number in the spec is updated **with the evidence attached**, and the change is a deviation written back into this plan before the commit (`AGENTS.md`, Stage 3).
   - **count < 2** → Bug 98.1's split-hash dispatch no longer reaches `ShardStorage`; that is a behaviour change and must be investigated before green.
   - **The red step cannot reveal a third site** (it is a `MissingPropertyException`); the green step is where a third site shows. Step 5's suite run is therefore mandatory, not optional.

### D11 — Should the standalone ratchet script get runtime dependency jars on `-cp`? **(needs a human ruling)**

`scripts/slot_hub_capture_check.sh` runs with `-cp "$PROJECT_DIR/build/classes/java/main:$GROOVY_JAR"` only, so all 15 `dyn/src` files fall back from semantic analysis to `parseOnly` and the tool prints `groovy resolve fallbacks: 15 [...]` (`/tmp/opencode/phase2_round4_fixes_report.md:84, 167`). Under Gradle the count is 0.

**Options:** (a) leave the script as is and keep printing the fallback count — the standalone run is a **coarser** check than the Gradle one, and the printed count makes the degradation visible; (b) append the runtime dependency jars from `build/libs/lib` to the script's `-cp` so the standalone run matches the Gradle run.

**Plan assumes (a)**, and **does not schedule a task for it**. Reasoning: option (b) changes what `copyDependencies` must have produced before the script can run at all (a bare `./gradlew :compileJava` would no longer suffice — the script's own `--compile` path at `scripts/slot_hub_capture_check.sh:48-49` runs only `:compileJava :compileGroovy`, and `:50-51` is the stale/missing-class fallback that runs `:compileJava` alone), and it makes the ratchet depend on `build/libs/lib` being populated. The `exec java -cp "$PROJECT_DIR/build/classes/java/main:$GROOVY_JAR"` invocation is `scripts/slot_hub_capture_check.sh:88-91`, and the in-script comment recording the D4 option-(A) decision is at `:86-87`. The failure mode of (a) is a *false negative* in a shell-only run, and the tool now prints the count, so it is visible. **The ruling is recorded here so the human decides; if (b) is chosen, it becomes a new task between Task 7 and Task 8 with `scripts/slot_hub_capture_check.sh` as its only production file.**

### D12 — Should `checkMethodAccess` report unresolved receivers? **(needs a human ruling)**

`TestFieldAccessCheck.checkMethodAccess` (`src/main/java/io/velo/tools/TestFieldAccessCheck.java:1954-2011`, with **7** early returns at `:1964, :1969, :1973, :1977, :1982, :1994, :1999`) returns silently for any receiver it cannot resolve — the unresolved-receiver return is `:1972-1974` — while `checkPropAccess` records an `UNRESOLVED_RECEIVER` finding and the `## Unresolved Receivers` section reports it (`/tmp/opencode/phase2_round4_fixes_report.md:213` — "unresolved method-call receivers are still silently skipped while property accesses are reported in `## Unresolved Receivers`"; `:58` is the matching residual-risk line). Property accesses are therefore visible and method-call accesses are not.

**Options:** (a) leave it — `checkMethodAccess` is a secondary check and `--include-methods` is not the default gate; (b) record unresolved method-call receivers in `unresolvedFindings` exactly as `checkPropAccess` does, informational and **excluded from the exit code**. The exclusion is structural, not a filter: `execute`'s exit code at `src/main/java/io/velo/tools/TestFieldAccessCheck.java:381-383` is `boolean hasIssues = !result.fieldFindings().isEmpty() || (options.includeMethods() && !result.methodFindings().isEmpty()); return hasIssues ? 1 : 0;` — it never reads `unresolvedFindings`, so (b) cannot change the exit code by construction. (`:354-356`, cited in Revision 1, is the `execute` javadoc tail plus its declaration at `:355`; the real `hasIssues` computation is `:381-383`.)

**Plan assumes (b)** and schedules it as **Task 6**, because the asymmetry is a silent hole in a check the repo runs as a gate (`scripts/test_field_access_check.sh --include-methods`, `AGENTS.md`), and (b) cannot change the exit code by construction. **If the human rules (a), Task 6 is deleted from the plan and its Files are untouched.** Cost of (b): the informational `Unresolved rx` count grows; the exact new number is measured in Task 6 Step 2 and written into the plan's Validation status.

### D13 — `AtomicLong` contention on the hand-off path

`SlotHub.POST_FAILURE_COUNT` (`:36`) and `HANDOFF_COUNT` (`:38`) are `AtomicLong`s. **Correction to Revision 1 (R2-N15):** the two names were swapped. `HANDOFF_COUNT.incrementAndGet()` is on the three cross-thread dispatch branches — `src/main/java/io/velo/SlotHub.java:109` (`invoke`), `:248` (`invokeToFuture`), `:306` (`post`) — and `POST_FAILURE_COUNT.incrementAndGet()` is on `:281` (uninitialised slot), `:300` (no event loop) and `:311` (the posted body threw), which Revision 1 omitted. `phase2_fixes_review.md` FN5 notes a single shared `AtomicLong` cache line bounces across cores under heavy cross-slot load.

**Options:** (a) switch both to `LongAdder`; (b) keep `AtomicLong`.

**Plan assumes (b) — re-ruled in Revision 1.** The in-code trade-off comment at `src/main/java/io/velo/SlotHub.java:48-62` (the sentence on `:61`) already considered this and chose `AtomicLong` deliberately: *"Exact, monotonic reads are worth more here than the contended-throughput win."* **The 25 is now a measured number, not an assertion (R2-N37).** `rg -l 'handoffCount' src/test dyn/test | wc -l` → **26** files at `1797918b`; one of them is the harness helper itself (`src/test/groovy/io/velo/MultiWorkerTestHarness.groovy:253-255` → `SlotHub.handoffCount()`), leaving **25 spec files**. Two assertion forms exist and both need an exact atomic read: the two-bound-worker command specs assert *growth* (`> before`, e.g. `src/test/groovy/io/velo/command/MGroupTest.groovy:905, 914`, `SGroupTest.groovy:3420, 3429`, `DGroupTest.groovy:808, 817`) while `src/test/groovy/io/velo/SlotHubTest.groovy` asserts *exact equality* (`:447, :462, :475, :497, :517, :538` — `== before` and `== before + 3`). `LongAdder.sum()` gives no happens-before edge, so a read immediately after a dispatch on another thread can legitimately miss the increment — turning 25 green specs into a flake source. The `== before + 3` form is the one that breaks outright. The counters are also **not** on a production decision path. **Task 7 therefore becomes a test-only task** that pins the monotonicity contract the comment relies on, with no production change.

### D14 — The `get` p50 budget: accept the deviation, or fix it?

The design budgets **≤ 1 % p50** on SET / GET / MSET (`docs/plans/2026-12-02-thread-ownership-model-design.md:258`). Phase 2's Task 14 Step 2b recorded `get` p50 **80.000 → ~86.000 ns/op (+7.5 %)** and `set` p50 **733.000 → ~750.000 (+2.3 %)**, and recorded that the plan's own prescribed remedy (memoise the `ShardContext` per `(slot, owner)`) was implemented, measured **slower**, and reverted (`docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3380-3404`).

**This plan does not pre-decide D14.** Task 8 re-runs the measurement with the command the Phase 2 plan actually prescribed — `./gradlew jmh -Pjmh.includes="BenchmarkBaseCommandSetGet" -Pjmh.iterations=10 -Pjmh.fork=2` (`docs/plans/2026-12-04-thread-ownership-phase2-plan.md:1759`) — which was **never run**: the recorded measurement used `-Pjmh.fork=1` (`:3382`). Task 8 Step 4 writes the ruling into the plan, choosing between:

- **(a) accept a documented deviation** — record `get` p50 as the cost of ownership enforcement (`ShardStorage.get` → `getCv` → `getValueBytesByCv` perform three `guard` calls plus the `require(...)` null guards; `phase2_code_review.md` N4 measures four `Thread.currentThread().threadId()` reads per `get` versus one before Phase 2). **Task 9 is then deleted.**
- **(b) the real fix** — resolve `ShardServices` per `RequestHandler` / per `OneSlot` so `ShardContext.of` allocates nothing, and remove the redundant nested `guard` calls on the read path. **Task 9 runs.**

The evidence that would decide it: a `fork=2` p50 that reproduces +7.5 % (→ the deviation is real and (a) is defensible only with the number recorded), or a `fork=2` p50 within 1 % (→ the Phase 2 number was fork noise and (a) is free). **Neither may be assumed.**

---

### D15 — How do the `save*` / `get*` twins propagate the binlog LSN? **(added in Revision 1)**

Task 10 changes `ShardStorage`'s **six** write entry points. The real surface, rebuilt from the tree at `1797918b`:

| Entry point | Declaration | Today returns | After Task 10 |
|---|---|---|---|
| `set` | `src/main/java/io/velo/ShardStorage.java:402` | `void` | `long` |
| `setCv` | `:284` | `void` | `long` |
| `setNumber` | `:324` | `void` | `long` |
| `putToOneSlot` | `:622` | `void` | `long` |
| `remove` | `:644` | `boolean` | `RemoveResult` (**D16**) |
| `removeDelay` | `:668` | `void` | `long` |

**39 external call sites across 14 files.** `rg -n 'ShardStorage\.(set|putToOneSlot|remove|removeDelay)\(' src/main dyn/src | wc -l` → **35** in **13** files (Revision 1 said 14 — **R2-N13**): `BaseCommand.java` 4 (`:1080, 1098, 1115, 1124`), `BGroup.java` 2, `DGroup.java` 1, `GGroup.java` 3, `HGroup.java` 4, `IGroup.java` 4, `LGroup.java` 2, `MGroup.java` 3, `MyRDBVisitorEventListener.java` 3, `PGroup.java` 1, `RGroup.java` 3, `SGroup.java` 3, `ZGroup.java` 2. The regex excludes `setCv` / `setNumber`, which add **4** more (`BaseCommand.java:1017, 1028`, `CGroup.java:692`, `RGroup.java:456`) — `CGroup.java` is the 14th file. **The per-entry-point split is in the `## Command Path Audit` table, which Revision 3 rebuilt from the tree (R3-N1): `set` 19, `setCv` 3, `setNumber` 1, `putToOneSlot` 2, `remove` 3, `removeDelay` 11 = 39.** Do not work from a mixed row — Task 10 changes each entry point's return type differently.

**18 internal recursive calls inside `ShardStorage` itself** must also thread the return (**Revision 2 said 15 in three places while enumerating all 18 — R3-N15**): `setNumber` at `:288` (from `setCv`), `putToOneSlot` at `:299` (from `setCv`) / `:522` / `:550` (from `set`), `set` at `:310` (from `setCv`) and `:331, 337, 341, 348, 352, 356, 363, 367, 371, 375, 381` (the 11 narrowest-representation branches of `setNumber`), and `setNumber` at `:476` / `:484` (the numeric short-circuits of `set`, each followed by `return;` at `:477` / `:485`). `1 + 3 + 1 + 11 + 2 = 18`. **Revision 1 named only the `putToOneSlot` ones (R2-N2).**

**`set`'s big-string branch bypasses `putToOneSlot` entirely** — `oneSlot.put(...)` at `:457`, `updateLastSetLsnIfPresent(...)` at `:458`, `return;` at `:464` — so it needs its own `headLsn` return; the same is true of `remove`'s bypass branch (`:646-648`) and `putToOneSlot`'s (`:624-625`), which today record nothing and must return `0L`.

**28 `save*` twins** wrap the writes (**Revision 2 said 23 and listed only 5 of the 10 instance wrappers — R3-N2, R3-N25**). Every declaration below reaches a `ShardStorage` write, directly or by delegating to one that does; each must grow a `long` return. **Crucially (R4-N6):** every one of the **17 same-slot wrappers** (all 7 `BaseCommand`-taking statics and all 10 instance wrappers) delegates directly to its `ShardContext`-taking static twin → `ShardStorage.*`, bypassing `BaseCommand`'s leaf wrappers — so every leaf `BaseCommand`-taking static (`LGroup:464`, `SGroup:1238`, `ZGroup:761`) and every leaf instance wrapper (`GGroup:570`, `HGroup:524` using `BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumber).slot()`, `HGroup:577`, `PGroup:376`, `PGroup:391`) **MUST call `baseCommand.recordWrite(slot, lsn)` / `recordWrite(slot, lsn)` before returning `lsn`** (the delegating wrappers `LGroup:457, 499`, `SGroup:1219, 1228, 1270`, `ZGroup:754, 795`, `HGroup:517, 570` forward to their leaf and return its `long`, recording once with zero double-recording). Without this, every same-slot caller (`SADD`, `ZADD`, `HSET`, `LPUSH`, `GEOADD`, `PFADD`, etc.) that ignores the return value silently loses `WAIT` attribution.

| Family | Count | Declarations (declaration line; the write lines it reaches) |
|---|---|---|
| `ShardContext` + `ShardOpts`-taking (the migrated lambdas call these) | **11** | `GGroup.saveRedisGeo` `:582` (writes `removeDelay` `:585` / `set` `:589`); `HGroup.saveRedisHashKeys` `:543` (`:549` / `:558`); `HGroup.saveRedisHH` `:590` (`:593` / `:602`); `LGroup.saveRedisList` `:470` (delegates to `:480`) and `:480` (`:483` / `:492`); `PGroup.saveHll` `:380` (delegates to `:395`); `PGroup.saveHllBytes` `:395` (`putToOneSlot` at `:407`); `SGroup.saveRedisSet` `:1244` (delegates to `:1255`) and `:1255` (`:1258` / `:1267`); `ZGroup.saveRedisZSet` `:767` (delegates to `:777`) and `:777` (`:780` / `:789`) |
| `BaseCommand`-taking statics (**recordWrite on leaf**) | **7** | `LGroup.saveRedisList` `:457` (delegates to `:464`), `:464` (calls `:480` + `baseCommand.recordWrite`); `SGroup.saveRedisSet` `:1219` (→ `:1228`), `:1228` (→ `:1238`), `:1238` (calls `:1255` + `baseCommand.recordWrite`); `ZGroup.saveRedisZSet` `:754` (→ `:761`), `:761` (calls `:777` + `baseCommand.recordWrite`) |
| Instance wrappers (**recordWrite on leaf**) | **10** | `GGroup.saveRedisGeo` `:570` (+ `recordWrite`); `HGroup.saveRedisHashKeys` `:517` (→ `:524`), `:524` (+ `recordWrite` on `keysKey` slot); `HGroup.saveRedisHH` `:570` (→ `:577`), `:577` (+ `recordWrite`); `LGroup.saveRedisList` `:499` (→ `:457`); `PGroup.saveHll` `:376` (+ `recordWrite`); `PGroup.saveHllBytes` `:391` (+ `recordWrite`); `SGroup.saveRedisSet` `:1270` (→ `:1219`); `ZGroup.saveRedisZSet` `:795` (→ `:754`) |
| **Total** | **28** | `11 + 7 + 10 = 28` |

**Revision 2's list of 5 instance wrappers was `HGroup.saveRedisHH (:570, 577)`, `SGroup.saveRedisSet (:1270)`, `ZGroup.saveRedisZSet (:795)`, `PGroup.saveHllBytes (:391)` — it counted one family twice and omitted `GGroup.java:570`, `HGroup.java:517`, `HGroup.java:524`, `LGroup.java:499` and `PGroup.java:376`.** `SGroup.save()` (`:576`, `private Reply save()`) and `ZGroup.saveRedisZSetToDst` (`:1321`) are **not** twins: the first reaches no write and the second is a *caller* of a twin, not a twin.

**Options:** (a) every `save*` twin grows a `long` return that propagates the LSN, every same-slot `save*` wrapper calls `recordWrite`, and every cross-slot `SlotHub` write lambda propagates the LSN back to `Request` (or waiter socket via `applyWriteAttributionOnNetWorker`); (b) the twins keep `void` and only `BaseCommand`'s **six leaf** wrappers record an attribution — accepting that every `save*`-routed write stops counting toward `WAIT`; (c) `ShardStorage` records the attribution itself into a `ShardContext`-carried collector.

**Plan assumes (a).** Option (b) would silently delete Bug 97.4's guarantee for `SADD`, `ZADD`, `HSET`, `LPUSH`, `GEOADD`, `PFADD`, `SDIFFSTORE`, `SORT … STORE`, `SMOVE`, `ZDIFFSTORE`, `ZRANGESTORE`, `GEOSEARCHSTORE`, `BITOP`, `RENAME`, `RESTORE`, `MSET`, `MSETNX`, `COPY`, `LMOVE`, `BLPOP`/`BLMPOP`/`BZPOP*`/`BZMPOP`, `load-rdb` and `INGEST`. Option (c) puts a mutable collector on the message-only hand-off channel the design explicitly wants to keep value-only. **(a) is a large but mechanical change** and is why Task 10 is the widest task in this plan; the alternative of splitting it was considered and rejected, because a `save*` that still returns `void` while `ShardStorage.set` returns `long` **compiles and silently drops the LSN**.

**Complete `SlotHub` write-lambda propagation inventory (R2-N40, R3-N3, R3-N6, R3-N18, R3-N30, R4-N6, R4-N7, R4-N17).** Every cross-slot `SlotHub.invoke` / `invokeAll` / `post` lambda in `src/main` that calls a `ShardStorage` write or `save*` twin is enumerated below with its exact compiling propagation pattern (all obeying `R1 = 0` and D25's happens-before ordering rule):

| Site | Write(s) & lambda today | Concrete propagation pattern |
|---|---|---|
| `DGroup.java:320-326` (`DEL`) | `ArrayList<Boolean>` / `ShardStorage.remove` (`:323`) | **`T` changes** to `ArrayList<RemoveResult>` + parallel `ArrayList<Short> promiseSlots`; indexed merge loop calls `recordWrite(slot, r.lsn())` before `:348` (**D16**). |
| `GGroup.java:772-776` (`GEOSEARCHSTORE` empty-result `removeDelay` `:773`), `:1058-1067` (`ZGroup.saveRedisZSet` `:1059`), `:1090-1099` (`saveRedisGeo` `:1091`) | explicit `return null;` | Rewrite to `return <lsn>;` (`T = Long`); call `recordWrite(dstS.slot(), v)` in `whenComplete` before `asyncReply.complete(...)`. |
| `SGroup.java:1586-1593` (`removeDelay` `:1588` / `saveRedisSet` `:1590`), `:1991-2002`, `:2080-2091`, `:2173-2184` (`LGroup.saveRedisList` `:1992, 2081, 2174`) | explicit `return null;` | Rewrite to `return <lsn>;` (`T = Long`); call `recordWrite(dstSlot, v)` in `whenComplete` before `asyncReply.complete(...)`. |
| `SGroup.java:2252-2271` (`SMOVE`, `SGroup.saveRedisSet` `:2259`) | returns unused `dstRhk` | Rewrite to `return SGroup.saveRedisSet(...);` (`T = Long`); in `whenComplete` (`:2269`) call `recordWrite(dstSlotWithKeyHash.slot(), r)` + `saveRedisSet(srcRhk, srcSlotWithKeyHash)` before `asyncReply.complete(IntegerReply.REPLY_1)`. |
| `ZGroup.java:1324-1328`, `:1978-1981`, `:2946-2949` (`ZGroup.saveRedisZSet` — **R4-N17** closing lines fixed) | explicit `return null;` | Rewrite to `return <lsn>;` (`T = Long`); call `recordWrite(slot, v)` in `whenComplete` before `asyncReply.complete(...)`. |
| `MyRDBVisitorEventListener.java:55, 61` + **all 10 lambdas** (`:95-98`, `:115-119`, `:128-131`, `:139-142`, `:145-149`, `:159-162`, `:170-175`, `:178-182`, `:190-193`, `:200-203`) + `LGroup.java:1270-1280` (**R4-N6**) | `ArrayList<Promise<Void>> promises`; each lambda ends `return null;`; `LGroup:1270-1280` ignores results | Change `promises` (`:55, :61`) to `ArrayList<Promise<WriteAttribution>>` / `List<Promise<WriteAttribution>>`. Each lambda returns `new WriteAttribution(<actualWrittenSlot>, lsn)` (carrying `slotWithKeyHashThisField.slot()` for `:140, :172` and `BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumberLocal).slot()` for `:147, :180`, preserving exact written slots for Bug 98.1 split-hash writes). In `LGroup.java:1270-1280`, iterate `writePromises` and call `recordWrite(wa.slot(), wa.lsn())` **before** `asyncReply.complete(new IntegerReply(updateKeyCount))` at `:1279`. |
| `MGroup.java:408-434` (`MSET`, `ShardStorage.set` `:417`) | `ArrayList<Promise<Void>>`, `return null;` | Change to `ArrayList<Promise<Long>>` + parallel `ArrayList<Short> promiseSlots`; track `long maxLsn = 0L; maxLsn = Math.max(maxLsn, ShardStorage.set(...)); return maxLsn;`; indexed merge loop calls `recordWrite(promiseSlots.get(i), promises.get(i).getResult())` before `asyncReply.complete(OKReply.INSTANCE)` at `:433`. |
| `MGroup.java:514-539` (`MSETNX`, `ShardStorage.set` `:524`) | `ArrayList<Promise<Boolean>>` | Change to `ArrayList<Promise<MsetnxSlotResult>>` (where `private record MsetnxSlotResult(short slot, boolean written, long maxLsn) {}`); in `whenComplete` (`:537-538`), record `recordWrite(res.slot(), res.maxLsn())` for each written slot **before** `asyncReply.complete(...)`. |
| `MGroup.java:751-759` (`MIGRATE` without `COPY`, `SlotHub.post` + `removeDelay` `:752`) | `SlotHub.post` fire-and-forget | Inside the posted lambda: `long lsn = ShardStorage.removeDelay(ctx, opts, slotWithKeyHash); SocketInspector.applyWriteAttributionOnNetWorker(opts.socket(), slotWithKeyHash.slot(), lsn);` (`opts.socket()` keeps `R1 = 0`; `MIGRATE` already fires-and-forgets its source `removeDelay` post after `:759` today — preserved). |
| `CGroup.java:685-702` (`COPY`, `SlotHub.post` + `setCv` `:692`) | `SlotHub.post` completing `asyncReply` at `:693` | Hoist `final @Nullable Request req = this.request;` (`Request` is not a `BaseCommand`/`RequestHandler`, so `R1 = 0`); call `long lsn = ShardStorage.setCv(...); if (req != null) req.recordWrite(dstSlot, lsn);` **before** `asyncReply.complete(IntegerReply.REPLY_1)` at `:693`. |
| `IGroup.java:369-532` (`INGEST`, `set` `:424, 462, 505`) & `:596-640` (`INGEST_SST`, `set` `:613`) | `SlotHub.invokeAll` returning `int[2]` | Change return type to `private record IngestSlotResult(short slot, int put, int skip, long maxLsn) {}` tracking `maxLsn = Math.max(maxLsn, ShardStorage.set(...))`; in `whenComplete`, call `recordWrite(r.slot(), r.maxLsn())` for every slot **before** `asyncReply.complete(new MultiBulkReply(replies))` (`:531`, `:641`). |
| `PGroup.java:665-692` (`PFMERGE`, `saveHll` `:680`) | `SlotHub.invoke` returning `Boolean` | Declare `final var dstLsn = new AtomicLong();`, set `dstLsn.set(saveHll(...))` at `:680`; in `whenComplete`, call `recordWrite(dstS.slot(), dstLsn.get())` **before** `asyncReply.complete(OKReply.INSTANCE)` at `:691`. |
| `RGroup.java:446-491` (`RENAME`/`RENAMENX`, `setCv` `:456`) | `SlotHub.invoke` returning `Boolean` | Declare `final var dstLsn = new AtomicLong();`, set `dstLsn.set(ShardStorage.setCv(...))` at `:456`; in `whenComplete` (`:480-483`), call `recordWrite(dstSlot, dstLsn.get())` alongside `removeDelay(srcSlotWithKeyHash)` **before** `asyncReply.complete(...)` at `:483`. |
| `RGroup.java:760-802, 868-884, 924-925, 957-967, 1078-1104, 1119-1133` (`LMOVE`/`RPOPLPUSH`/`BLMOVE`) | `popFromList` (`removeDelay` `:962` / `set` `:964`), `moveDstCallback` (`set` `:800`), `SlotHub.post` | See **D18**: `popFromList`/`popFromSource` return `PopResult(byte[] memberValueBytes, long lsn)` (same-worker `:924-925` calls `recordWrite`); `moveDstCallback` returns `MoveDstResult(Reply reply, long lsn)` with **no** `Consumer<Reply>` callback; cross-worker `:868-884` & `:1078-1104` hoist `final @Nullable Request req = this.request;` (`R1 = 0`), record `popped.lsn()` in step 2 before posting step 3, and pass `req` to `pushToDestination`, which records `r.lsn()` **before** `asyncReply.complete(r.reply())`. |
| `LGroup.java:689-732` (`LMPOP`, `lmpopOneKey` → `saveRedisList` `:713`) | `SlotHub.invoke` returning `Reply` | Static `lmpopOneKey` (`:693`) gains `AtomicLong lsnSink` (setting it from `:713`); instance `:689` passes a local `AtomicLong` + calls `recordWrite`; `lmpopNextKeyAsync` (`:729-731`) passes `final var lsn = new AtomicLong()` and in `.then(reply -> ...)` calls `recordWrite(slotWithKeyHash.slot(), lsn.get())` when `reply != null` before returning `Promise.of(reply)`. |
| `BGroup.java:714-715, 762-770` (`BITOP`, `storeBitopResult`) | same-worker `:714-715` + `SlotHub.invoke` `:762-770` (`T = Reply`) | See **D26**: `storeBitopResult` gains `AtomicLong lsnSink` (`T` stays `Reply`); **both** same-worker `:714-715` and cross-worker `:762-770` pass `dstLsn` and call `recordWrite(dstS.slot(), dstLsn.get())` before returning / completing `asyncReply`. |
| `BGroup.java:1422-1434` (`BLPOP`/`BRPOP`), `:1638, 1720-1727, 1756-1769` (`BLMPOP`), `:1897, 2137-2144, 2199-2212` (`BZPOP*`), `:2055, 2168-2175, 2240-2253` (`BZMPOP`) | `SlotHub.invoke` returning `Reply` + same-slot `pop*Reply` helpers | `popMpopReply` (`:1763`), `popZSetOneReply` (`:2206`), `popZSetValuesReply` (`:2247`) gain `AtomicLong lsnSink`; their `BaseCommand`-taking overloads (`:1756, 2199, 2240`) pass a local `AtomicLong` and call `baseCommand.recordWrite(...)` (covering `:1638, 1897, 2055`); the four `SlotHub.invoke` chains (`:1422, 1720, 2137, 2168`) declare `final var lsn = new AtomicLong()` and call `recordWrite(slotWithKeyHash.slot(), lsn.get())` in `.then(...)` when `reply != null` before returning `Promise.of(reply)`. |
| **4 blocking wake-up `SlotHub.post` paths:** `BGroup.java:1504-1506 → completeIfListNotEmpty :1555-1558`, `:1788-1790 → completeMpopIfListNotEmpty :1838-1841`, `:2290-2292 → completeIfZSetNotEmpty :2364-2367`, `BlockingZSet.java:403-405 → :441` | `SlotHub.post` calling `one.asyncReply().complete(reply)` before `saveRedis*` | All four already use `one.tryMarkDelivered()` (`:1543, 1830, 2352`) as the exclusive one-shot delivery arbiter (every timeout and disconnect checks `tryMarkDelivered()` too) and carry `one.socket()`. Guard `if (one.asyncReply().isDone()) return false;` after `tryMarkDelivered()`, call `long lsn = LGroup.saveRedisList(...)` / `ZGroup.saveRedisZSet(...)` **first**, then call `SocketInspector.applyWriteAttributionOnNetWorker(one.socket(), slotWithKeyHash.slot(), lsn, () -> one.asyncReply().complete(reply))` (**D18**), guaranteeing attribution strictly precedes `one.asyncReply().complete(reply)` on the waiter's net worker! |
| `BlockingList.java:519-522, 568-571` (`BLMOVE` wake-up) | `SlotHub.post` calling `RGroup.moveDstCallback` | See **D18**: `var r = RGroup.moveDstCallback(...); SocketInspector.applyWriteAttributionOnNetWorker(promise.socket(), dstSlot, r.lsn(), () -> promise.asyncReply.complete(r.reply()));`. |

The ten `MyRDBVisitorEventListener` lambdas, with what each one writes and the actual written slot each `WriteAttribution` carries: `:95-98` → `ShardStorage.set` `:96` (`slotWithKeyHash.slot()`); `:115-119` → `LGroup.saveRedisList` `:117` (`slotWithKeyHash.slot()`); `:128-131` → `HGroup.saveRedisHH` `:129` (`slotWithKeyHash.slot()`); `:139-142` → `ShardStorage.set` `:140` (**`slotWithKeyHashThisField.slot()`**); `:145-149` → `HGroup.saveRedisHashKeys` `:147` (**`BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumberLocal).slot()`**); `:159-162` → `HGroup.saveRedisHH` `:160` (`slotWithKeyHash.slot()`); `:170-175` → `ShardStorage.set` `:172` (**`slotWithKeyHashThisField.slot()`**); `:178-182` → `HGroup.saveRedisHashKeys` `:180` (**`BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumberLocal).slot()`**); `:190-193` → `SGroup.saveRedisSet` `:191` (`slotWithKeyHash.slot()`); `:200-203` → `ZGroup.saveRedisZSet` `:201` (`slotWithKeyHash.slot()`).

**Rule for the executor:** a lambda that ends in `return null;` must be rewritten to `return <lsn>;` (`Promise<Long>`) or `return new WriteAttribution(slot, lsn);` (`Promise<WriteAttribution>`). A lambda whose `T` must stay (`Reply`, `Boolean`, etc.) carries the LSN through a captured `AtomicLong` or a small result record, and `recordWrite` must strictly precede `asyncReply.complete(...)` (D25's ordering rule). Bare Groovy `as ShardFn` erases `T` to `Object` (Phase 2 Task 11's finding) — the ten `dyn/src` sites are unaffected because none calls a `ShardStorage` write (`rg -n 'ShardStorage' dyn/src` → 0).

**Correction to Revision 1's Groovy anchor list (not caught by Round 2):** the ten `as ShardFn` sites are `dyn/src/io/velo/command/ManageCommand.groovy:618, 705, 1092, 1149`; `dyn/src/io/velo/command/ClusterxCommand.groovy:625, 707, 1035, 1486, 1521`; `dyn/src/io/velo/command/InfoCommand.groovy:380`. Revision 1 cited `:589, 704, 1032, 1429, 1509` / `:614, 696, 1090, 1146` / `:376`, which are wrong.

### D16 — What does `ShardStorage.remove` return? **(new in Revision 2, R2-N1; corrected in Revision 3, R3-N4, R3-N5; now Q4)**

Design Revision 2 item 2 (`docs/plans/2026-12-02-thread-ownership-model-design.md:479`) rules that `ShardStorage.set(...)` / `remove(...)` "return a primitive `long` — the binlog LSN, `0L` when nothing was written (bypassed, no binlog)". **That ruling is wrong for `remove` and this plan deviates from it** — which is why D16 is now **Q4** in `## Open Review Question` and needs a human ruling, not a silent plan assumption. `remove` returns `boolean` today (`src/main/java/io/velo/ShardStorage.java:644`, javadoc `@return true if the key was found and removed` at `:642`), and the `0L`-means-nothing rule makes a *successful* `DEL` on a slot with binlog off return `0L`, which `DGroup` then counts as not-removed — a Redis-visible reply bug on top of three compile errors.

**Options:**
- **(a)** `remove` returns `long` and the "existed" bit is recovered some other way (out-parameter, a second call, a `ShardContext` side channel).
- **(b)** `remove` returns a small immutable result record carrying both.
- **(c)** `remove` keeps `boolean` and the single-worker `DEL` path loses its `WAIT` attribution.

**Plan assumes (b):**

```java
/** The outcome of a {@code ShardStorage.remove}: whether the key existed, and the binlog head LSN after the removal. */
public record RemoveResult(boolean removed, long lsn) {}
```

- `ShardStorage.remove` (`:644-659`) returns `RemoveResult`; `removed` is exactly today's `boolean` (`opts.bypass().remove(...)` at `:647`, `oneSlot.remove(...)` at `:654`), and `lsn` is `headLsnOrZero(oneSlot)` — `0L` when bypassed, when `seqBinlog == null`, when `dynConfig == null` or when `isBinlogOn()` is false, i.e. **exactly** the condition under which `updateLastSetLsnIfPresent` (`:75-81`) records nothing today. `lsn` is only computed when `removed` is true, matching today's `if (removed) { updateLastSetLsnIfPresent(...); }` at `:655-657`.
- **`BaseCommand.remove(SlotWithKeyHash)` (`src/main/java/io/velo/BaseCommand.java:1114-1116`) keeps `public boolean`** — it becomes `var r = ShardStorage.remove(ctx, opts, slotWithKeyHash); recordWrite(slotWithKeyHash.slot(), r.lsn()); return r.removed();`. This is why `src/test/groovy/io/velo/ShardStorageTest.groovy:180` (`def r = group.remove(s1)`) and `:185` (`then: removed`) need **no** change, and `DGroup.java:303-305` (`var isRemoved = remove(slotWithKeyHash); if (isRemoved) { n++; }`) needs none either.
- **`DGroup`'s cross-slot lambda does change — and Revision 2's prescribed rewrite did not compile (R3-N4).** Revision 2 wrote: "`:341-342` becomes `for (var r : p.getResult()) { if (r.removed()) { n++; } if (r.lsn() != 0L) { mergeExtraWrite(slotWithKeyHash.slot(), r.lsn()); } }`". **`slotWithKeyHash` is not in scope there.** At `1797918b` it is a loop variable of the single-slot `for` at `DGroup.java:300-307` (declared at `:301`) and of the `SlotHub.invoke` lambda at `:320-326` (declared at `:322`); the aggregation block is `:332-349`, and at `:341-342` neither `slotWithKeyHash` nor `slot` (declared at `:316`) is visible, and `p.getResult()` is a `List<RemoveResult>` carrying no slot. `mergeExtraWrite` was also a name no task created (R3-N5).

  **The compiling form — carry the slot alongside each promise.** Declare a parallel list next to `promises` at `:312` and fill it in the `:315-328` loop:

  ```java
  // :311-328 — the two lists are filled together, so index i of one is index i of the other
  final ShardOpts opts = shardOpts();
  ArrayList<Promise<ArrayList<RemoveResult>>> promises = new ArrayList<>();
  ArrayList<Short> promiseSlots = new ArrayList<>();
  var groupBySlot = slotWithKeyHashListParsed.stream().collect(Collectors.groupingBy(SlotWithKeyHash::slot));
  for (var entry : groupBySlot.entrySet()) {
      var slot = entry.getKey();
      var subList = entry.getValue();
      var oneSlot = localPersist.oneSlot(slot);
      var p = SlotHub.invoke(slot, servicesSnapshot(), ctx -> {
          ArrayList<RemoveResult> valueList = new ArrayList<>();
          for (var slotWithKeyHash : subList) {
              valueList.add(ShardStorage.remove(ctx, opts, slotWithKeyHash));
          }
          return valueList;
      });
      promises.add(p);
      promiseSlots.add(slot);
  }
  ```

  and the aggregation block (`:339-346`) becomes an **indexed** loop, because a `for (var p : promises)` loses the index:

  ```java
  int n = 0;
  for (int i = 0; i < promises.size(); i++) {
      short slot = promiseSlots.get(i);
      for (var r : promises.get(i).getResult()) {
          if (r.removed()) { n++; }
          if (r.lsn() != 0L) { recordWrite(slot, r.lsn()); }
      }
  }
  ```

  `promises` and `promiseSlots` are each assigned once, so both are effectively final and capturable by the `whenComplete` lambda at `:332`. `recordWrite` is the single attribution helper defined in **D25** (Revision 2's `mergeExtraWrite` is gone). `:348` (`asyncReply.complete(new IntegerReply(n))`) is unchanged, and because the merge loop precedes `:348` the `CompletableFuture` completion is the happens-before edge that publishes the attributions to the net worker (**D25's ordering rule**). `AsyncReply` and `Promise` are unchanged.
- **Why not (a):** an out-parameter or a second `exists` call costs a second lookup on every `DEL` and re-opens the read/write race between the two calls. **Why not (c):** it silently deletes Bug 97.4's guarantee for `DEL`, the most common write in a Redis workload.

**A spec pins the contract:** `DEL` on a slot with binlog **off** returns the correct removed count (`1` for an existing key, `0` for a missing one) *and* `lsn() == 0L`; `DEL` on a slot with binlog **on** returns the correct count *and* a non-zero `lsn()` that reaches `Request.extraWrites()` (or `Request.writeLsn()`, per D25's first-attribution rule).

### D17 — How is the attribution carrier actually reachable? **(new in Revision 2, R2-N3; corrected in Revision 3, R3-N5, R3-N7, R3-N8, R3-N26, R3-N27)**

Revision 1 (R1-N7) added `protected @Nullable Request request` to `BaseCommand` and set it in `resetContext` and `init(RequestHandler, Request)`. **That is not enough: on every path that actually runs, the field is `null` or stale.** Verified at `1797918b`:

- `src/main/java/io/velo/command/XGroup.java:77-82` — the **5-arg** constructor (`String cmd, byte[][] data, ITcpSocket socket, RequestHandler requestHandler, Request request` — Revision 2 called it 4-arg, **R3-N26**) calls `super.init(requestHandler)` (the **1-arg** overload) at `:79` and copies **two** fields by hand at `:80-81` (`slotWithKeyHashListParsed`, `isCrossRequestWorker`). Reached from **two** sites: `src/main/java/io/velo/RequestHandler.java:369` (the replication path, `new XGroup(Request.REPL_AS_CMD, null, socket, this, request)`) and `:570` (the `X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH` dispatch) — Revision 2 named only `:570`.
- `src/main/java/io/velo/BaseCommand.java:500-533` — `@TestOnly public CommandResult execute(String, DataArrayReplacer)` sets only `this.cmd`, `this.data` and `slotWithKeyHashListParsed`. It is the entry point of ~2400 spec call sites and of **all** of `WGroupTest`.
- `src/main/java/io/velo/BaseCommand.java:400-423` — `from(BaseCommand other)` copies 12 fields and **not** `request`.
- `src/main/java/io/velo/RequestHandler.java:178-207` builds the 26 long-lived `commandGroups[]` instances (declaration at `:169`, the `for (var commandGroup : commandGroups) { commandGroup.init(this); }` loop at `:205-207`) plus `reuseGGroup` / `reuseSGroup` at `:211-214`, and `resetContext` (`:170-178`) does not null the field, so a reused instance would attribute a write to a **stale** `Request`. **Correction (R3-N27):** the 26 `commandGroups[]` instances are used only for read-only `parseSlots` at `RequestHandler.java:298` and `:306` — they never reach `resetContext` or a write, so they are **not** a staleness risk; the real reuse risk is `reuseGGroup` / `reuseSGroup` (`:211-214`, dispatched through `resetContext` at `:579` and `:611`).
- `src/test/groovy/io/velo/BaseCommandTest.groovy:1414` (`c.init(handler0)`) and `src/test/groovy/io/velo/command/PGroupTest.groovy:638` (`slot1PGroup.init(h0)`) use the 1-arg `init` and then exercise write paths.

**Options:**
- **(a)** Drop the `BaseCommand.request` field entirely and carry attributions on a `ShardContext` / `ShardOpts` side channel.
- **(b)** Keep the field on `Request` (design `:360`, `:441`, `:479`) and make it **correct on every path**: set it wherever a `Request` exists, null it wherever one does not, and give specs a `@TestOnly` way to attach one.
- **(c)** Move the carrier onto `CommandResult` / `AsyncReply` — rejected by design `:360` ("`CommandResult`/`AsyncReply` are untouched").

**Plan assumes (b), with the full set of set/null sites made explicit — this is the contract Task 10 implements:**

| Site | Action | Why |
|---|---|---|
| `src/main/java/io/velo/BaseCommand.java:170-178` (`resetContext`) | **set** `this.request = request` | the net-worker dispatch path used by `RequestHandler.java:579` (`reuseGGroup`) and `:611` (`reuseSGroup`) |
| `src/main/java/io/velo/BaseCommand.java:797-803` (`init(RequestHandler, Request)`) | **set** `this.request = request` — **as the LAST statement, after the delegating `this.init(requestHandler)` at `:798` and before `return this;` at `:802`** (**R3-N8**) | the normal path: `RequestHandler.java:247` (`createCommandGroup` → `commandGroup.init(this, request)`). **Ordering is load-bearing:** `:798` calls the **1-arg** `init`, which this same table requires to **null** the field. An assignment placed at the top of `:797-803` is therefore immediately overwritten and `request` is `null` on the normal production path — every production write would attribute nothing and Task 10's exit criterion "`BaseCommand.request` is non-null on every production path" would fail. |
| `src/main/java/io/velo/command/XGroup.java:79` | **do NOT substitute the 2-arg `init`** — keep `super.init(requestHandler)` at `:79`, keep `:80-81`, and **add `this.request = request;` at `:82`** (see D22) | Revision 2 prescribed `super.init(requestHandler)` → `super.init(requestHandler, request)` on the claim that "the 2-arg `init` already copies the three fields `XGroup:80-81` copies by hand". **That is false (R3-N7):** `XGroup:80-81` copies **2** fields; `BaseCommand.init(RequestHandler, Request)` copies **3** (`slotWithKeyHashListParsed` `:799`, `isCrossRequestWorker` `:800`, **`bigStringNoMemoryCopy` `:801`**). The extra field flows through `shardOpts()` (`BaseCommand.java:765` → `new ShardOpts(byPassGetSet, isXGroup, bigStringNoMemoryCopy, socket)`) into `ShardOpts.big` (`ShardOpts.java:28`, read by `ShardOpts.of` at `:37`), so the substitution silently changes `ShardOpts` for every `X-REPL` request that carries a big string. **D22** rules the minimal behaviour-preserving alternative. |
| `src/main/java/io/velo/BaseCommand.java:429-441` (`init(RequestHandler)`, 1-arg) | **null** `this.request = null` | a 1-arg init means no `Request` exists; leaving the previous value would attribute to a stale one |
| `src/main/java/io/velo/BaseCommand.java:500-533` (`execute`, `@TestOnly`) | **null** `this.request = null` | the spec entry point has no `Request`; a stale one from a previous `resetContext` must not leak |
| `src/main/java/io/velo/BaseCommand.java:400-423` (`from(BaseCommand)`) | **copy** `this.request = other.request` | `from` clones a configured instance (`ShardStorageTest`, `BlockingListTest:313`); a clone that dropped the field would silently lose the attribution |
| new `@TestOnly public void attachRequestForTest(@Nullable Request request)` on `BaseCommand` | **add** | `AGENTS.md`: "if internal state is genuinely needed, add a minimal `@TestOnly` / `@VisibleForTesting` accessor … and use that instead" — this is how a spec makes Task 10 Step 1(a) observable without a net worker |
| new `protected void recordWrite(short slot, long lsn)` on `BaseCommand` + `public void recordWrite(short slot, long lsn)` on `Request` | **add** — **D25** | the single attribution helper. Revision 2 used two undefined names (`recordWrite` and `mergeExtraWrite`) that no task created (**R3-N5**); D25 names one, assigns its creation to Task 10 Step 3, and states the null behaviour |
| `src/main/java/io/velo/decode/Request.java` | **add** `@TestOnly public static Request forTest(...)` if no existing constructor fits | the same reason |

**`WGroup` must not depend on this field being non-null — that is D18's job, not this one.**

### D18 — Bug 96.4's waiter-socket attribution after net-worker ownership **(new in Revision 2, R2-N4)**

Checklist 4 promises Bug 96.4 stays green "in every task from 10 onwards", and `src/test/groovy/io/velo/command/BlockingListTest.groovy:329, 331` is its gate:

```groovy
SocketInspector.createUserDataIfNotSet(waiterSockLeft).getLastLsnBySlot().get((short) 0) > 0L
SocketInspector.createUserDataIfNotSet(waiterSockRight).getLastLsnBySlot().get((short) 0) > 0L
```

Those run after a real move delivery whose write goes through `src/main/java/io/velo/command/BlockingList.java:519-522` / `:568-571` — `SlotHub.post(dstSlot, fallback, ctx -> RGroup.moveDstCallback(ctx, opts.withSocket(promise.socket()), …), "BlockingList.moveDstCallback")` — and `moveDstCallback` writes via `ShardStorage.set(...)` at `src/main/java/io/velo/command/RGroup.java:800`. After Tasks 10–11 no slot worker writes the table, and there is **no in-flight `Request` for the blocked waiter**, so the net worker has nothing to attribute from. Both assertions become `null > 0L`.

**Options:**
- **(a)** Record an explicit deviation from Checklist 4 and rewrite `BlockingListTest:329-332` to assert the table stays empty — i.e. accept that the move delivery no longer counts toward the waiter's `WAIT`.
- **(b)** Give `BlockingList` a net-worker hop: `moveDstCallback` returns the LSN, and the posted lambda hands it to the **waiter socket's own net-worker eventloop**.

**Plan assumes (b).** (a) would silently delete a landed bug fix's guarantee and is a human decision, not an implementation detail.

The mechanism, using only existing pieces (**corrected in Revision 4 for R4-N7 & R4-N8 — zero ordering race, zero forward reference to Task 11**):

1. **`RGroup.moveDstCallback` never completes `asyncReply` before attribution (R4-N7).** `RGroup.moveDstCallback(ShardContext, ShardOpts, SlotWithKeyHash, boolean, byte[])` (`src/main/java/io/velo/command/RGroup.java:777-802`) drops its `Consumer<Reply>` parameter and returns package-private `record MoveDstResult(Reply reply, long lsn) {}` — returning `new MoveDstResult(ErrorReply.WRONG_TYPE, 0L)` on `:785-788` and `new MoveDstResult(new BulkReply(memberValueBytes), lsn)` after `ShardStorage.set` at `:800`. Its instance overload (`:760-764`) calls the static twin, calls `recordWrite(dstSlotWithKeyHash.slot(), r.lsn())`, and **then** calls `consumer.accept(r.reply())`. Likewise, `popFromList` (`:957-967`) and `popFromSource` (`:970-987`) return `private record PopResult(byte[] memberValueBytes, long lsn) {}` (same-worker `:924-925` calls `recordWrite(srcSlotWithKeyHash.slot(), popped.lsn())`).
   - Both cross-worker callers (`RGroup.java:868-884` `moveCrossWorker` and `:1078-1104` `moveBlockCrossWorker`, which use **`SlotHub.post`**, returning `void` with no `whenComplete`) hoist `final @Nullable Request req = this.request;` (`Request` is not a `BaseCommand`/`RequestHandler`, so `R1 = 0`), record `if (req != null) req.recordWrite(srcSlotWithKeyHash.slot(), popped.lsn());` in step 2 **before** posting step 3, and pass `req` into `pushToDestination`:

   ```java
   private static void pushToDestination(ShardContext ctx, ShardOpts opts, SlotWithKeyHash dstSlotWithKeyHash,
                                         boolean dstLeft, byte[] memberValueBytes, AsyncReply asyncReply,
                                         @Nullable Request req) {
       try {
           var r = moveDstCallback(ctx, opts, dstSlotWithKeyHash, dstLeft, memberValueBytes);
           if (req != null) {
               req.recordWrite(dstSlotWithKeyHash.slot(), r.lsn());
           }
           asyncReply.complete(r.reply());
       } catch (ReadonlyException e) {
           asyncReply.complete(ErrorReply.READONLY);          // nothing was written
       } catch (Exception e) {
           log.error("Move to destination slot={} failed", dstSlotWithKeyHash.slot(), e);
           asyncReply.completeExceptionally(Utils.wrapException("move", e));
       }
   }
   ```

   Step 2 writes `req` → `SlotHub.post` happens-before → step 3 writes `req` → `asyncReply.complete(r.reply())` happens-before → net worker reads `req`. Both source-slot pop LSN and destination-slot push LSN strictly precede `asyncReply.complete` (obeying D25's ordering rule with zero race).
2. **A new net-worker-only entry point on `SocketInspector`, created in Task 10 (moved from Task 11 to eliminate the forward reference — R4-N8):**

   ```java
   /** Applies one write attribution on the net worker that owns {@code socket}'s connection. */
   public static void applyWriteAttributionOnNetWorker(@Nullable ITcpSocket socket, short slot, long lsn) {
       applyWriteAttributionOnNetWorker(socket, slot, lsn, null);
   }

   /**
    * Applies one write attribution on {@code socket}'s net worker, then invokes {@code afterAttribution}
    * strictly after {@code recordLastLsn} completes (so a waiter's {@code AsyncReply} cannot wake the
    * net worker before its write table is updated).
    */
   public static void applyWriteAttributionOnNetWorker(@Nullable ITcpSocket socket, short slot, long lsn,
                                                       @Nullable Runnable afterAttribution)
   ```

   If `socket == null || lsn == 0L`, it runs `afterAttribution` immediately (if non-null) and returns (null-tolerant, keeping `SocketInspectorTest:123` safe). Otherwise it resolves `VeloUserDataInSocket.netWorkerEventloop` (`src/main/java/io/velo/VeloUserDataInSocket.java:342`, set by `SocketInspector.onConnect` at `src/main/java/io/velo/SocketInspector.java:914-916` — the same resolution `SocketInspector.subscribe` uses at `:556-572`): if `loop == null || loop.inReactorThread()`, it runs `veloUserData.recordLastLsn(slot, lsn)` and then `afterAttribution.run()` inline; otherwise it submits `loop.execute(() -> { veloUserData.recordLastLsn(slot, lsn); if (afterAttribution != null) afterAttribution.run(); })`. **When `netWorkerEventloop` is `null` (a spec mock socket — `SocketInspectorTest.mockTcpSocket` at `src/test/groovy/io/velo/SocketInspectorTest.groovy:31-36` never calls `onConnect`), it records inline before running `afterAttribution`.**
3. **`BlockingList`'s two posted lambdas (`BlockingList.java:519-522, 568-571`)** call:

   ```java
   var r = RGroup.moveDstCallback(ctx, opts.withSocket(promise.socket()),
           xx.dstSlotWithKeyHash, xx.dstLeft, valueBytes);
   SocketInspector.applyWriteAttributionOnNetWorker(promise.socket(), dstSlot, r.lsn(),
           () -> promise.asyncReply.complete(r.reply()));
   ```

   Because `promise.asyncReply.complete(r.reply())` executes inside `afterAttribution` (strictly after `recordLastLsn` on the waiter's net worker, or inline when `netWorkerEventloop == null`), the waiter's net worker is **guaranteed** to observe the attribution before serialising the reply (**R4-N7**). The same 4-arg helper also serves the 4 blocking wake-up `SlotHub.post` paths (`BGroup.completeIfListNotEmpty`, `completeMpopIfListNotEmpty`, `completeIfZSetNotEmpty`, `BlockingZSet.onZSetSaved` — **R4-N6**).

**The inline branch is a slot-worker write, and the plan says so (R3-N17).** `BlockingListTest.groovy:305-308` builds all four sockets with `SocketInspectorTest.mockTcpSocket`, so `netWorkerEventloop` is `null` and the D18 gate at `:329, :331` runs the **inline** branch — inside `BlockingList`'s `SlotHub.post(dstSlot, …)` lambda (`BlockingList.java:519-522`, `:568-571`), i.e. on the **destination slot worker**. That inline branch is an **accepted, test-only fallback** (a socket with no net-worker loop has no net worker to hop to), and is explicitly carved out of Checklist 11.

**Both the inline branch AND the production `loop.execute(...)` hop are exercised in Task 10 Step 1 (moved from Task 11 per R4-N8).** Task 10 Step 1 pins the production hop with a socket that has a real `netWorkerEventloop` (through `SocketInspector.onConnect` or a real `MultiWorkerServerTest` connection), asserting: (i) before the net-worker loop drains, the waiter's table is still empty and `asyncReply` is not yet completed; (ii) once the net-worker loop drains, the table holds the non-zero LSN AND `asyncReply` completes with the moved value.

**Checklist 4 therefore survives unchanged, and `BlockingListTest.groovy:303-332` is in Task 10's and Task 11's `Files:` and in every regression command from Task 10 onwards.**

### D19 — `ShardView` identity: a reader view, not a replacement for `Shard` **(new in Revision 2, R2-N8)**

Task 14 as written in Revision 1 said "`ShardView` is an immutable record carrying the node identities and the slot ranges a reader needs — **not** a live `Shard`". That breaks `src/test/groovy/io/velo/repl/cluster/MultiShardTest.groovy:25, 26, 27, 67` (`multiShard.mySelfShard() == multiShard.shards[0]`, `getShardBySlot(0) == multiShard.shards[0]`, `getShardBySlot(8191) == multiShard.shards[0]`, `mySelfShard() == multiShard.shards[1]`) and would force a rewrite of **79** `.shards` / `getShards()` spec references across 6 files (`MultiShardTest.groovy`, `LocalPersistTest.groovy`, `MultiWorkerServerTest.groovy`, `ClusterxCommandTest.groovy`, `ManageCommandTest.groovy`, `TmpForJsonTest.groovy`).

**Options:**
- **(a)** Replace `Shard` with `ShardView` everywhere and migrate all 79 spec references + the 4 identity assertions.
- **(b)** `ShardView` is a **reader view for the request path only**; `MultiShard`'s existing `Shard`-returning readers stay live and monitor-backed for the control plane and for the Groovy callers until Task 17 moves their mutations onto the writer.

**Plan assumes (b).** The design's Phase 3 exit criterion is "No monitor on `checkClusterSlot`" (`docs/plans/2026-12-02-thread-ownership-model-design.md:457`) — not "no `Shard` object anywhere". Concretely:

- **`TopologySnapshot`, `ShardView`, and `NodeView` — expanded in Revision 4 (R4-N3, R4-N1) so Tasks 15 and 17 compile cleanly without leaking mutable `Shard` / `Node` beans:**

  ```java
  public record NodeView(String nodeId, String host, int port, boolean isMaster,
                         boolean isMySelf, @Nullable String followNodeId, int slaveIndex) {}

  public record ShardView(int shardIndex, List<SlotRange> slotRanges, List<NodeView> nodes) {
      // Compact constructor makes defensive copies of mutable SlotRange (begin/end) and List.copyOf(nodes).
      public boolean contains(int toClientSlot) { ... }
      public @Nullable String masterHost() { ... }
      public int masterPort() { ... }
      public @Nullable NodeView mySelfNode() { ... }
  }

  public record TopologySnapshot(long version, int clusterMyEpoch, int clusterCurrentEpoch,
                                 List<ShardView> shards, ShardView[] slotToShard,
                                 @Nullable ShardView mySelf) {
      // Snapshot-derived equivalents of MultiShard.java:295-354 (closing R4-N1's 5 missed monitor callers)
      public @Nullable Integer firstToClientSlot() { ... }
      public @Nullable Integer lastToClientSlot() { ... }
      public @Nullable Integer nextToClientSlot(int toClientSlot) { ... }
  }
  ```

  Task 16 grows `TopologySnapshot` by one component to `(long version, int clusterMyEpoch, int clusterCurrentEpoch, List<ShardView> shards, ShardView[] slotToShard, @Nullable ShardView mySelf, MigrationState migration)`.

  **Additions to design `:448-449` (recorded in Task 14's `Reference:` and Task 20's doc sync):** `mySelf` (required by `checkClusterSlot`'s `expectRequestShard != mySelfShard` at `MultiWorkerServer.java:402` and `LocalPersist.localAssignedInnerSlots` / `isInnerSlotOwnedByMySelfShard` at `LocalPersist.java:464, 487`), dual epochs (`clusterMyEpoch` and `clusterCurrentEpoch` alongside monotonic publication `version`, required by `ClusterxCommand.groovy:537-538` and the stale-epoch guards), `ShardView.slotRanges()` (defensive `SlotRange` copies, required by `LocalPersist.innerSlotsForClientSlotRanges` at `LocalPersist.java:471, 491, 502-511` and Task 17's `CLUSTER SLOTS`/`SHARDS`/`NODES`), `ShardView.nodes()` (`NodeView`s, required by Task 17's `CLUSTER NODES`/`REPLICAS`/`SHARDS`/`MYID`), and `firstToClientSlot()` / `lastToClientSlot()` / `nextToClientSlot(int)` (required by Task 15's migration of `LocalPersist.firstOneSlot`/`lastOneSlot`/`nextOneSlot`). `ShardView` and `NodeView` hold **no** reference to any live `Shard` or `Node`.
- `MultiShard.getShardBySlot` (`:74`), `mySelfShard` (`:152`), `firstToClientSlot` (`:295`), `lastToClientSlot` (`:316`), and `nextToClientSlot` (`:338`) keep returning the live `Shard` / slot and keep `synchronized` for legacy control-plane tests — so the 4 `Shard`-identity assertions (`MultiShardTest.groovy:25, 26, 27, 67`) and `MultiShardTest.groovy:195` stay green unchanged.
- `MultiWorkerServer.checkClusterSlot` (`:376-426`) and all **five** `LocalPersist` topology readers (`localAssignedInnerSlots` `:459-472`, `isInnerSlotOwnedByMySelfShard` `:483-492`, `firstOneSlot` `:685-697`, `lastOneSlot` `:704-711`, `nextOneSlot` `:719-733`) read `TopologySnapshot` lock-free in Task 15. That removes the monitor from both the request hot path and all 5 missed `firstOneSlot`/`lastOneSlot`/`nextOneSlot` callers (`KeyLoader.java:793, 798`, `OneSlot.java:1491, 3047`, `AGroup.java:308, 508`, `InfoCommand.groovy:172`, `ManageCommand.groovy:609`).
- Bug 97.3 is closed by Task 17 routing every Groovy mutation onto `TopologyService`'s writer (which also keeps `MultiShard.shards` synced via `syncFromWriter`), not by deleting `Shard`.

**Exact spec-migration split (corrected in Revision 4, R4-N4):** Revision 2/3's blanket claim "none of the 79 `.shards` spec references change" breaks 3 existing test suites once Tasks 15 and 17 read from `TopologySnapshot` / `MigrationState`. The exact split:
1. **Unchanged:** the 4 `Shard`-identity assertions (`MultiShardTest.groovy:25, 26, 27, 67`), `MultiShardTest`'s persisted tests, and `TmpForJsonTest.groovy`.
2. **In-memory direct-mutation specs call `@TestOnly multiShard.syncSnapshotForTest()`** (added in Task 14; publishes current in-memory `shards`/epochs to `TopologyService` without writing `nodes.json`):
   - **Task 15:** `MultiWorkerServerTest.groovy:1727-1754` (after `:1733`), `:1826-1856` (after `:1832`); `LocalPersistTest.groovy:136, 143` (after `:136` and after `:143`).
   - **Task 17:** `ClusterxCommandTest.groovy:208-219` (after `:211` and after `:219`), `:812-825` (after `:814` and after `:820`), `:894-898` (after `:894`).
3. **32 migration-flag spec lines migrate in Task 17** to `TopologyService.current().migration()` / `updateMigration(...)`: `ClusterxCommandTest.groovy:380, 381, 389, 390, 391, 417, 418, 426, 427, 437, 446, 447, 498, 499, 567, 568, 569, 576, 582, 589, 649, 657, 666, 674, 709, 716` (26 lines) and `ManageCommandTest.groovy:1011, 1096, 1105, 1150, 1163, 1166` (6 lines).

### D20 — Task 18's fan-out must not re-enter the `MultiShard` monitor from a slot worker **(new in Revision 2, R2-N9)**

Task 18 as written in Revision 1 put `if (ctx.slot() == localPersist.firstOneSlot()) { … }` **inside** the per-slot lambda. Three defects:

1. `LocalPersist.firstOneSlot()` (`src/main/java/io/velo/persist/LocalPersist.java:685-697`) calls `multiShard.firstToClientSlot()` at `:695`, which is a `synchronized` `MultiShard` reader (`:295`). A slot worker would therefore re-enter the very monitor Tasks 15/18 remove.
2. `firstOneSlot()` returns `null` when `firstToClientSlot()` yields nothing — pinned by `src/test/groovy/io/velo/command/FGroupTest.groovy:284` and `:302` (`localPersist.firstOneSlot() == null`). With `null`, the in-lambda check is never true, so `addGlobalMetricsCollect()` and the `ConfForGlobal.initDynConfigItems` loop (`LocalPersist.java:524-530`) are silently skipped.
3. `SlotHub.aggregate` (`src/main/java/io/velo/SlotHub.java:191-210`) pre-filters to initialised slots (`:193-198`) and `CompletableFuture.allOf` over an empty array completes immediately (`:203`), so an empty `initializedSlotNumbers()` never runs the body at all.

**Options:**
- **(a)** Keep the in-lambda `firstOneSlot()` and accept the monitor re-entry plus the silent skip.
- **(b)** Resolve the first slot **once, on the calling thread, before the fan-out**, pass the resolved `short` (or a sentinel) into the lambda, and run the first-slot body as a separate explicit step when the fan-out is empty or the resolved slot is null.

**Plan assumes (b).** The shape, **corrected in Revision 3 (R3-N9) and Revision 4 (R4-N1, R4-N2 — `DynConfig.update` throws `IOException`; `firstOneSlot()` reads `TopologySnapshot` from Task 15)**:

```java
private static final int NO_FIRST_SLOT = -1;

/** The extracted LocalPersist.java:524-530 body. Null-tolerant: with no first slot there is no target. */
private void applyFirstSlotDynConfig(@Nullable OneSlot first) throws IOException {
    if (first == null) {
        // ConfForGlobal.initDynConfigItems has no OneSlot to land on; see D23 / Q6.
        return;
    }
    first.addGlobalMetricsCollect();
    if (!ConfForGlobal.initDynConfigItems.isEmpty()) {
        for (var entry : ConfForGlobal.initDynConfigItems.entrySet()) {
            first.getDynConfig().update(entry.getKey(), entry.getValue());
        }
    }
}

public CompletableFuture<Void> initSlotsAgainAfterMultiShardLoadedOrChangedAsync() {
    // resolved lock-free from TopologySnapshot (Task 15) on the caller (writer) thread, never inside a lambda
    final OneSlot first = firstOneSlot();
    final int firstSlot = first == null ? NO_FIRST_SLOT : first.slot();
    var slots = initializedSlotNumbers();
    if (slots.isEmpty()) {
        // aggregate() would complete immediately. By the invariant below `first` is provably null
        // here, so there is no target slot and no DynConfig.update IOException to handle.
        return CompletableFuture.completedFuture(null);
    }
    return SlotHub.invokeAllFuture(slots, ShardServices.unbound(), ctx -> {
        ctx.slot().clearGlobalMetricsCollect();
        if (ctx.slot().slot() == firstSlot) {
            // ShardFn.apply declares `throws Exception`, so IOException from DynConfig.update compiles
            // and propagates as a failed CompletableFuture without blocking the writer thread.
            applyFirstSlotDynConfig(ctx.slot());
        }
        return null;
    }).thenApply(r -> null);
}
```

**The invariant that makes the sketch correct, proved from the tree.** `firstOneSlot()` returns either `oneSlots[0]` (non-cluster mode, `LocalPersist.java:692`) or `getInnerOneSlotByToClientSlot(toClientSlot)` (`:696` → `:736-746`, which returns `oneSlots[slot]` or `null`); `initializedSlotNumbers()` (`:137-148`) lists exactly the non-null `oneSlots[i]` with `oneSlots[i].slot() == i` (`ensureOneSlotInitialized` constructs `new OneSlot(slot, …)` at `:186` and stores it at `:194`). Therefore:

- **`first != null` ⟹ `first.slot() ∈ initializedSlotNumbers()`** — the fan-out lambda's `ctx.slot().slot() == firstSlot` test hits exactly once, so the first-slot work runs **on its own owner thread** and no off-owner mutation and no `MultiShard` monitor is involved;
- **`initializedSlotNumbers().isEmpty()` ⟹ `first == null`** — the empty-slot branch can never receive a non-null `first`, which is why returning `CompletableFuture.completedFuture(null)` directly there is an explicit no-op (and avoids any checked `IOException` call on a provably `null` target) rather than a dropped write;
- **the remaining case, `first == null` with a non-empty slot list** — is exactly the `src/test/groovy/io/velo/command/FGroupTest.groovy:280-302` precondition Task 18 Step 1(c) pins (`ConfForGlobal.clusterEnabled = true` + `multiShard.mySelfShard().multiSlotRange.list.clear()` → `firstOneSlot() == null` at `:284` and `:302`, **with every slot still initialised**). `firstSlot == NO_FIRST_SLOT`, no slot matches, and `applyFirstSlotDynConfig` is never called — **which is today's behaviour (`LocalPersist.java:523`'s `if (firstOneSlot != null)`), preserved deliberately because there is no target.**

**Three defects Revision 2's sketch had, all fixed here (R3-N9):** (a) it only handled the empty-slot-list case inline, so the `first == null` + non-empty-slots case — the one Task 18 pins — still dropped the work; (b) `applyFirstSlotDynConfig(first)` could be called with `first == null` and NPE, because the plan never said the method was null-tolerant; (c) it claimed the inline path is "exactly today's behaviour … instead of skipping it", which contradicted Task 18 Step 2's own Expected for (c) (today's behaviour *is* the skip). The claim is dropped and replaced by the invariant above.

- The working precedent for the fan-out shape is `src/main/java/io/velo/persist/LocalPersist.java:858` (`cleanUpAsync` → `SlotHub.invokeAllFuture(initializedSlotNumbers(), ShardServices.unbound(), ctx -> { ctx.slot().cleanUp(); return null; })`).
- **`FGroupTest` is added to Task 18's regression command** (it pins `firstOneSlot() == null` at `:284` and `:302`), as is `MultiWorkerServerTest` (which asserts `ConfForGlobal.initDynConfigItems` at `:1463` and `:1896-1927`).
- **The `null` case is a human question, not a plan assumption — see D23 and Q6.** Revision 2's spec (c) asserted "`ConfForGlobal.initDynConfigItems` **was** applied and no slot's `DynConfig` is stale" with `firstOneSlot() == null`, which names no target and is therefore not implementable (**R3-N23**). Task 18 Step 1(c) is rewritten to assert what *is* observable.

### D21 — Where does the `WAIT` write-table read happen? **(new in Revision 2, R2-N3, R2-N5, R2-N23; now Q5)**

Design `:186` says `WGroup.wait` "reads the per-slot table from an immutable `WriteTable` snapshot attached to the request by the net worker … and the net worker clears the table when the `WAIT` reply is written". Revision 1 implemented that literally, with an **empty-map fallback** when the request carries no snapshot — which makes every one of `WGroupTest`'s 14 seeded cases fall into the `src/main/java/io/velo/command/WGroup.java:97-100` "no writes → count distinct replicas" branch and changes every asserted reply in the file.

**Options:**
- **(a)** Keep the empty-map fallback; rewrite all 14 `WGroupTest` seeding sites to go through a net worker.
- **(b)** Keep the table a `ConcurrentHashMap`, keep `WGroup`'s read at `:96` exactly as it is, and move **only the two clears** (`:121`, `:158`) to the net worker (with **no** `Request.lastLsnBySlotSnapshot` field — aligned with Task 12 `Files:` / Step 3, **R4-N13**).

**Plan assumes (b).** Reasons, in order:

1. **(b) still satisfies every ownership invariant.** After Task 11 the table is *written* only by the net worker; after Task 12 it is *cleared* only by the net worker. A slot-worker **read** of a `ConcurrentHashMap` is not a write and is already what happens today. Checklist 11 and Checklist 23 are reworded accordingly (they say "written/cleared", not "read").
2. **(b) keeps `WGroupTest` byte-identical in behaviour.** Its 14 sites seed through `SocketInspector.updateLastSetLsn(socket, targetLsn, slot)` (`src/test/groovy/io/velo/command/WGroupTest.groovy:159, 180, 193, 207, 229, 246, 256, 258, 272, 351, 352, 363, 364, 374`); Task 11 deletes that method, so each site becomes `SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, lsn)` — a public method that survives — and every asserted reply is unchanged.
3. **(a) is not implementable as a spec change.** `WGroupTest` drives `wait` through `BaseCommand.execute` (`:500-533`), which has no `Request` and no net worker; there is nothing to attach a snapshot to.
4. **R2-N23:** Revision 1's "`getLastLsnBySlot()` returns `Map.copyOf(...)`" is a **no-op** — `src/main/java/io/velo/VeloUserDataInSocket.java:77-79` already does exactly that, and no caller mutates the result (`MultiWorkerServerTest.groovy:779` types it `List<Map<Short, Long>>`, `SocketInspectorTest.groovy:111` uses `def table`). The **only** real change to `VeloUserDataInSocket` in this plan is therefore the field type at `:72` — and under (b) even that stays a `ConcurrentHashMap`, so the two reflection assertions (`src/test/groovy/io/velo/VeloUserDataInSocketTest.groovy:125-126`, `src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy:1100-1101`) need **no** change at all. **Task 10 creates `SocketInspector.applyWriteAttributionOnNetWorker` (D18 / R4-N8) and Task 11 deletes `SocketInspector.updateLastSetLsn`.**

**D21 is a deviation from the approved design (`:186`) and is therefore Q5 in `## Open Review Question`.**

### D22 — How does `XGroup` get its `Request` carrier without changing `ShardOpts`? **(new in Revision 3, R3-N7)**

**Options:**
- **(a)** Substitute `super.init(requestHandler)` → `super.init(requestHandler, request)` at `src/main/java/io/velo/command/XGroup.java:79` and delete the two hand copies at `:80-81` (Revision 2's ruling).
- **(b)** Keep `super.init(requestHandler)` at `:79` and the two hand copies at `:80-81`, and **add one line** `this.request = request;` at `:82`.
- **(c)** Substitute as in (a) and then set `this.bigStringNoMemoryCopy = null;` to undo the extra field.

**Plan assumes (b).** Reasoning:

- (a) is **not** behaviour-preserving. `XGroup:80-81` copies **2** fields; `BaseCommand.init(RequestHandler, Request)` (`BaseCommand.java:797-803`) copies **3**, adding `bigStringNoMemoryCopy` at `:801`. That field is `protected BigStringNoMemoryCopy` (`BaseCommand.java:315`) and flows into `shardOpts()` (`BaseCommand.java:765` → `new ShardOpts(byPassGetSet, isXGroup, bigStringNoMemoryCopy, socket)`) and therefore into `ShardOpts.big` (`src/main/java/io/velo/ShardOpts.java:28`, read by `ShardOpts.of` at `:37`). So (a) silently changes `ShardOpts` for every `X-REPL` request that carries a big string — a real behaviour change the plan asserted was a no-op.
- (c) restores today's `ShardOpts` but leaves a dead assignment at `:801` followed by a null-out, which is worse to read and easier to get wrong.
- (b) is one line, keeps `XGroup`'s existing 2-field copy untouched, and sets exactly the field D17 needs. Both construction sites — `src/main/java/io/velo/RequestHandler.java:369` (replication) and `:570` (dispatch) — go through this constructor, so both are covered.

**A spec pins it:** build an `XGroup` through the 5-arg constructor with a `Request` whose `getBigStringNoMemoryCopy()` is non-null, and assert `ShardOpts.of(xGroup).big() == null` (today's shape) **and** `xGroup` carries the `request` (D17's carrier is set).

### D23 — What happens when `firstOneSlot()` is `null`? **(new in Revision 3, R3-N9, R3-N23; now Q6)**

`applyFirstSlotDynConfig` is **explicitly null-tolerant** (`if (first == null) { return; }`), so the `first == null` case preserves today's behaviour (`LocalPersist.java:523`) rather than NPE-ing or inventing a target. **Which slot (if any) should receive `ConfForGlobal.initDynConfigItems` in that state is a genuine design question with no answer in the tree — it is Q6 in `## Open Review Question`, with options (a) no slot / (b) `oneSlots[0]` / (c) every initialised slot, and a provisional ruling of (a).** Task 18's spec (c) is rewritten to assert only what is observable under (a); if the human rules (b) or (c), spec (c) is rewritten to name the target.

### D24 — How do `MultiShard`'s four synchronous `throws IOException` methods survive as delegates of an asynchronous writer? **(new in Revision 3, R3-N10)**

**The problem.** `MultiShard`'s constructor (`src/main/java/io/velo/repl/cluster/MultiShard.java:93-97`) calls `addMySelfIfNeed(true)` at `:96` → `saveMeta(bumpMyEpoch)` at `:143`; `reset` (`:105-123`, `synchronized`) calls `addMySelfIfNeed(!isResetEpoch)` at `:115` and rolls back in `catch (IOException e)` at `:116-122`; `refreshAllShards` (`:193-213`, `synchronized`) calls `saveMeta()` at `:205` and rolls back at `:206-211`; `updateClusterVersion` (`:223-239`, `synchronized`) calls `saveMeta()` at `:234` and rolls back at `:235-238`. All four declare `throws IOException`. A delegate of an async `TopologyService.apply(...)` cannot throw `IOException` synchronously, so the four `catch` blocks become unreachable and `src/test/groovy/io/velo/repl/cluster/MultiShardTest.groovy:195` (`'test reset persists zero epochs, saveMeta failure does not bump epoch, and concurrent reads are safe'`) fails — it asserts at `:228` that `updateClusterVersion(9)` **threw** (`saveThrew`) when a directory blocks `nodes.json.tmp`, and at `:229-231` that the epochs and `nodes.json` are unchanged. The constructor path also runs with **no writer thread and no slots**.

**Options:**
- **(a)** make the four methods asynchronous (return `CompletableFuture`) and let the Groovy callers chain — breaks the synchronous contract, the four `catch` blocks and `MultiShardTest:195`.
- **(b)** keep all four methods synchronous and `throws IOException`, **drop `synchronized` from the four mutation delegates** so no thread ever holds `MultiShard`'s monitor while waiting on `topology-writer` (**R4-N1**), and give `TopologyService` a **synchronous** entry point that submits to the `topology-writer` executor and blocks the caller for the result, rethrowing the writer's `IOException`.
- **(c)** keep the four methods synchronous but persist on the calling thread (no writer) — keeps the contract but does not deliver "mutations serialised on a dedicated `topology-writer`" (design `:375`, D2).

**Plan assumes (b) (hardened in Revision 4 for R4-N1 — zero AB-BA deadlock, zero rolled-back epoch visibility).** Concretely:

```java
// TopologyService — two entry points, one implementation
public CompletableFuture<TopologySnapshot> apply(UnaryOperator<TopologyBuilder> m);          // async, for Task 17's Groovy callers
public TopologySnapshot applyOnWriterThread(UnaryOperator<TopologyBuilder> m) throws IOException;  // submits + blocks, rethrows
```

`applyOnWriterThread` submits the build → persist → publish → `syncFromWriter` pipeline to the `topology-writer` executor, waits for the future, and rethrows the writer's `IOException` (unwrapping `ExecutionException`). It may be called **only** from a thread that is not holding `MultiShard`'s monitor, not a slot worker, and not a net-worker reactor: the `MultiShard` constructor (launcher thread, `MultiShard.java:93-97`), `MultiShardTest` (`:195`, `:202`, `:205`, `:221`, `:260`), and the interim Groovy control-plane path between Task 14 and Task 17.

**Deadlock-freedom & atomicity guarantees (R4-N1):**
1. **No monitor held across `applyOnWriterThread`:** `reset`, `refreshAllShards`, `updateClusterVersion`, and `saveMeta` are **NOT `synchronized`** on the whole method. When `saveMeta()` or `updateClusterVersion()` needs the current `shards` list (for interim pre-Task-17 callers that mutated `shards` in memory), it snapshots `new ArrayList<>(shards)` under a brief `synchronized` helper, **releases `MultiShard`'s monitor**, and then calls `applyOnWriterThread(...)`.
2. **`topology-writer` owns canonical state and commits only after persist succeeds:** `topology-writer` never reads `MultiShard` under `MultiShard`'s monitor and never mutates `MultiShard.shards` / `volatile clusterMyEpoch` / `volatile clusterCurrentEpoch` *before* `nodes.json` is written atomically. Only **after** `Utils.writeAtomically` succeeds and `TopologySnapshot` is published does `topology-writer` call a fast, non-blocking `MultiShard.syncFromWriter(committedShards, nextMyEpoch, nextCurrentEpoch)` (acquiring `MultiShard`'s monitor solely to swap `this.shards` and update the two epochs, never calling `topology-writer` back). On `IOException`, neither `TopologySnapshot` nor `MultiShard`'s fields are touched — eliminating rolled-back epoch visibility to concurrent `getClusterCurrentEpoch()` readers while preserving every `MultiShardTest:195` assertion!
3. **Zero deadlock across Tasks 14, 15, and 18:** In **Task 14**, `applyOnWriterThread(...)` performs persist + publish + `syncFromWriter` ONLY, and `MultiShard.saveMeta(boolean)` runs `localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged()` on the **calling thread** *after* `applyOnWriterThread` returns (holding no lock; matches Task 14's rule that Task 18 owns the fan-out). In **Task 15**, `LocalPersist.firstOneSlot()` / `lastOneSlot()` / `nextOneSlot()` move onto lock-free `TopologySnapshot`. In **Task 18**, `TopologyService.apply` chains `localPersist.initSlotsAgainAfterMultiShardLoadedOrChangedAsync()` on `topology-writer`, where `firstOneSlot()` ALREADY reads `TopologySnapshot` (no monitor!).

**What each of the four methods becomes:**

| Method | New body | `throws IOException` | On `IOException` |
|---|---|---|---|
| constructor → `addMySelfIfNeed(true)` (`:96` → `:143`) | builds initial self-shard list and calls `applyOnWriterThread(...)`; in Task 14 `initSlotsAgain...` runs after (no-op on empty `oneSlots`), in Task 18 D20's `slots.isEmpty()` branch completes immediately | kept | propagates out of constructor |
| `reset(boolean)` (`:105-123`) | builds proposed self-shard + zero/bumped epoch without mutating `this.shards`/epochs, calls `applyOnWriterThread(...)` (NOT `synchronized`); on success `syncFromWriter` updates `this.shards`/epochs | kept | `this.shards`, epochs, `nodes.json`, and snapshot are **never mutated**; rethrows `IOException` |
| `refreshAllShards(ArrayList<Shard>, int)` (`:193-213`) | passes `new ArrayList<>(shardsNew)` and `clusterVersion` to `applyOnWriterThread(...)` (stale check `clusterVersion < canonicalCurrentEpoch` runs inside writer); commits on success via `syncFromWriter` | kept | `this.shards`, epochs, `nodes.json`, and snapshot untouched; rethrows `IOException` |
| `updateClusterVersion(int)` (`:223-239`) | snapshots `shards` under brief `synchronized` helper, releases monitor, calls `applyOnWriterThread(...)` (stale check inside writer); commits on success via `syncFromWriter` | kept | `this.shards`, epochs, `nodes.json`, and snapshot untouched; rethrows `IOException` |

**Which of `MultiShardTest:195`'s assertions still hold:** all of them. `:208-211` (reset persists zeroed epochs), `:228` (`saveThrew`), `:229-230` (epochs unchanged), `:231` (`nodes.json` unchanged), and `:233-265` (concurrent `refreshAllShards` / `reset` + readers never throw — strict `topology-writer → MultiShard monitor` lock order), with the added guarantee that a concurrent `getClusterCurrentEpoch()` reader never observes a rolled-back epoch.

**Why not (a):** it deletes a landed synchronous contract, four `catch` blocks and a green spec, for no benefit the design asks for. **Why not (c):** design `:375` explicitly rules "persist on `topology-writer`", and Task 17's whole point is that Groovy mutations stop running on the calling worker.

**Interim stall, stated explicitly.** Between Task 14 and Task 17 the Groovy callers still reach the four synchronous methods, so a `clusterx` mutation briefly blocks its calling worker for the duration of one `nodes.json` write — which is **exactly today's behaviour** (`saveMeta` writes the file synchronously on the calling thread today). Task 17 moves those callers to the async `apply(...)`, after which no slot worker or net worker calls `applyOnWriterThread`.

### D25 — One attribution helper, named once, null-safe, and ordered before reply completion **(new in Revision 3, R3-N5)**

**The problem.** Revision 2 used `recordWrite` (D16's `BaseCommand.remove` row and Task 10's `Files:`) and `mergeExtraWrite` (D16's `DGroup` row) for the same operation, created **neither** in any task, and never said what happens when `request` is `null` — while D17 makes `request` null on `init(RequestHandler)` (`:429-441`) and on `execute` (`:500-533`), the entry point of ~2400 spec call sites. As written, either the executor invents a third name or the whole spec suite NPEs.

**Ruling — one name, `recordWrite`, two overloads, created in Task 10 Step 3:**

```java
// io.velo.decode.Request
/**
 * Records one write attribution. The first non-zero attribution fills the primitive pair
 * (writeSlot / writeLsn) so a single-slot write allocates nothing; every later one appends a
 * WriteAttribution to extraWrites (the list is allocated on first append).
 */
public void recordWrite(short slot, long lsn) {
    if (lsn == 0L) {
        return;                       // nothing was written (bypassed, or binlog off)
    }
    if (writeLsn == 0L && extraWrites == null) {
        writeSlot = slot;
        writeLsn = lsn;
        return;
    }
    if (extraWrites == null) {
        extraWrites = new ArrayList<>(2);
    }
    extraWrites.add(new WriteAttribution(slot, lsn));
}

// io.velo.BaseCommand
/** Records one write attribution on the attached request. A no-op when no request is attached. */
protected void recordWrite(short slot, long lsn) {
    if (request == null) {
        return;                       // spec path / 1-arg init: nothing to attribute to
    }
    request.recordWrite(slot, lsn);
}
```

**Null behaviour, stated:** `BaseCommand.recordWrite` is a **no-op when `request == null`**. It never throws, never allocates, and is safe to call from every path including `execute` (`:500-533`) and `init(RequestHandler)` (`:429-441`). `Request.recordWrite` is a no-op when `lsn == 0L`.

**The ordering rule (this is the part Revision 2 missed).** `recordWrite` must be called **before** the `asyncReply.complete(...)` / reply construction it belongs to. `AsyncReply` completes a `CompletableFuture` (`src/main/java/io/velo/reply/AsyncReply.java:20-21, 74-76, 141`), so the completion is the happens-before edge that publishes the attributions to the net worker; recording after the completion races the net worker's read and can drop the attribution. This applies at `DGroup.java:339-348` (merge loop before `asyncReply.complete(new IntegerReply(n))` at `:348`), at `BGroup.java:764-770` (`recordWrite` before `asyncReply.complete(r1)` at `:769`), and to every `pushToDestination` caller (D18 step 1).

**Thread-safety:** `Request.recordWrite` is called from `whenComplete` callbacks, which run on whichever thread completed the promise — for a cross-slot fan-out that is a **destination slot worker**, not the origin worker. That is fine: `Request` already crosses the slot→net `submit` happens-before edge (`src/main/java/io/velo/MultiWorkerServer.java:681-697`) and the net worker reads it only after the reply completes. What is **not** fine is a slot worker writing the **socket table** — which is what Tasks 11–12 remove. The plan's earlier phrasing "the origin worker merges into `Request.extraWrites`, never the slot worker" was inaccurate and is corrected here.

### D26 — How does `BGroup`'s `BITOP` destination write carry its LSN without changing `T`? **(new in Revision 3, R3-N6)**

**The problem.** Revision 2's D15 row said `BGroup.java:762-763` "`T` was inferred from a `void` twin; must become `Long`". **That is factually wrong:** `BGroup.storeBitopResult` (`src/main/java/io/velo/command/BGroup.java:666-673`) returns **`Reply`** (`new IntegerReply(result.length)` at `:672`), and its result is completed as `BITOP`'s client reply at `BGroup.java:769` (`asyncReply.complete(r1)`). Changing `T` to `Long` breaks `BITOP`'s client-visible reply. Separately, `BGroup.java:670`'s discarded `ShardStorage.remove(ctx, opts, dstS)` result loses `BITOP`'s `WAIT` attribution for the empty-result case — and `BGroup.java:670` was absent from the plan's `remove` inventory (R3-N1), so Checklist 21 was violated.

**Options:**
- **(a)** change `storeBitopResult` to return a small record carrying both the `Reply` and the LSN, and unwrap it in `whenComplete`;
- **(b)** keep `T = Reply` and carry the LSN through an `AtomicLong` captured by the lambda, read in `whenComplete`.

**Plan assumes (b)** — the smaller diff, and it keeps `asyncReply.complete(r1)` at `:769` byte-identical:

```java
// :666-673 — storeBitopResult gains an lsnSink parameter; its return type stays Reply
private static Reply storeBitopResult(ShardContext ctx, ShardOpts opts, SlotWithKeyHash dstS, byte[] result,
                                      AtomicLong lsnSink) {
    if (result.length > 0) {
        lsnSink.set(ShardStorage.set(ctx, opts, result, dstS, 0, 0L, false));
    } else {
        // the `removed` bit stays deliberately discarded, exactly as today at :670
        lsnSink.set(ShardStorage.remove(ctx, opts, dstS).lsn());
    }
    return new IntegerReply(result.length);
}

// :714-715 — same-worker caller (R4-N6): pass dstLsn and recordWrite before returning
var dstLsn = new AtomicLong();
var reply = storeBitopResult(shardContext(dstS.slot()), shardOpts(), dstS,
        computeBitop(isAnd, isOr, isXor, isNot, srcValues), dstLsn);
recordWrite(dstS.slot(), dstLsn.get());
return reply;

// :762-770 — cross-worker caller: T stays Reply; the LSN is recorded before the reply completes (D25's ordering rule)
final var dstLsn = new AtomicLong();
SlotHub.invoke(dstS.slot(), servicesSnapshot(),
                ctx -> storeBitopResult(ctx, opts, dstS,
                        computeBitop(isAnd, isOr, isXor, isNot, srcValues), dstLsn))
        .whenComplete((r1, e1) -> {
            if (e1 != null) {
                asyncReply.completeExceptionally(Utils.wrapException("bitop", e1));
                return;
            }
            recordWrite(dstS.slot(), dstLsn.get());
            asyncReply.complete(r1);
        });
```

**`BGroup.java:670` is now in the `remove` inventory** (see the `## Command Path Audit` table) and its `removed` bit stays discarded — `BITOP` on an empty result returns `0` from `result.length`, not from `remove`'s boolean, so the reply is unchanged. Both the same-worker caller (`:714-715`, **R4-N6**) and the cross-worker caller (`:762-770`) pass `dstLsn` and call `recordWrite(dstS.slot(), dstLsn.get())`. `AtomicLong` is a captured local, not a `BaseCommand` or `RequestHandler` instance member, so `R1` stays 0.

## Current Code Findings

Every claim below was read at `1797918b`. Line numbers are the files' real line numbers.

### The control plane is mutable beans behind a monitor that the request path takes

- `src/main/java/io/velo/repl/cluster/MultiShard.java:57, 64-66` — the shard list is a plain `ArrayList` handed out live:
```java
57:    private final ArrayList<Shard> shards = new ArrayList<>();
...
64:    public @NotNull ArrayList<Shard> getShards() {
65:        return shards;
66:    }
```
- `src/main/java/io/velo/repl/cluster/MultiShard.java:74` and `:152` — the two readers `checkClusterSlot` calls are `synchronized`:
```java
74:    public synchronized @Nullable Shard getShardBySlot(int toClientSlot) {
...
152:    public synchronized @Nullable Shard mySelfShard() {
```
- `src/main/java/io/velo/repl/cluster/MultiShard.java:268-288` — `saveMeta()` (`:268-270`) is **`public synchronized`**; `saveMeta(boolean)` (`:272-288`) is **`private void` and NOT `synchronized`** (**R3-N11** — Revision 2 asserted it "holds that same monitor", which its own excerpt contradicts). It therefore holds a monitor only when reached through a `synchronized` caller — `saveMeta()` (`:269`), `reset` (`:105`), `refreshAllShards` (`:193`) or `updateClusterVersion` (`:223`) — and holds **no monitor at all** on the constructor path (`MultiShard.java:96` → `addMySelfIfNeed(true)` at `:125`, which is `private void` and not synchronized → `saveMeta(bumpMyEpoch)` at `:143`). So on the constructor path `nodes.json` is written and the slots are re-initialised with **no monitor held**, which is why Task 18's "take the re-initialisation out of the `MultiShard` monitor" framing does not apply to that path:
```java
268:    public synchronized void saveMeta() throws IOException {
269:        saveMeta(true);
270:    }
272:    private void saveMeta(boolean bumpMyEpoch) throws IOException {
...
286:        var localPersist = LocalPersist.getInstance();
287:        localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged();
288:    }
```
- `src/main/java/io/velo/repl/cluster/MultiShard.java:93-97, 125-145` — the constructor path (`:96` `addMySelfIfNeed(true)`) and `addMySelfIfNeed` (`:125`, `private void`, not synchronized; `saveMeta(bumpMyEpoch)` at `:143`). At construction time `LocalPersist` has already allocated `oneSlots = new OneSlot[slotNumber]` (`src/main/java/io/velo/persist/LocalPersist.java:432`) but initialised **none** of them (`:435` constructs `MultiShard`, `:437-446` initialises slots afterwards), so `initializedOneSlots()` is empty, `firstOneSlot()` returns `null`, and today's constructor-path re-initialisation is a **no-op** — which is what makes D24's `applyOnWriterThread` safe there.
- `src/main/java/io/velo/MultiWorkerServer.java:376-426` — `checkClusterSlot`; every keyed request on a net worker takes both monitors (`:383`, `:397`), and then iterates a foreign `Shard`'s node list through `master()`:
```java
383:        var mySelfShard = multiShard.mySelfShard();
...
397:            var expectRequestShard = multiShard.getShardBySlot(toClientSlot);
...
421:            var master = movedToShard.master();
```
- `src/main/java/io/velo/repl/cluster/Shard.java:118, 120-121, 129, 131, 138-145` — `nodes` is a plain `ArrayList`, the two migrating-slot flags and the two `migratingTo*` fields are plain `int` / `String`, and `master()` (`:138-145`) iterates `nodes` unsynchronised:
```java
118:    private ArrayList<Node> nodes = new ArrayList<>();
120:    private int importMigratingSlot = NO_MIGRATING_SLOT;
121:    private int exportMigratingSlot = NO_MIGRATING_SLOT;
...
138:    public @Nullable Node master() {
139:        for (var node : nodes) {
```
- `src/main/java/io/velo/repl/cluster/Node.java:140-146` — every field is package-private and non-`volatile`:
```java
140:    boolean isMaster;
141:    int slaveIndex;
142:    String host;
143:    int port;
144:    boolean isMySelf;
145:    private String followNodeId;
146:    private String nodeIdFix;
```
- `src/main/java/io/velo/persist/LocalPersist.java:517-532` — the re-initialisation `saveMeta` calls inside the monitor touches **every** slot, not only the caller's, and mutates a foreign slot's `DynConfig` (the first-slot block is `:522-531`):
```java
517:    public void initSlotsAgainAfterMultiShardLoadedOrChanged() throws IOException {
518:        for (var oneSlot : initializedOneSlots()) {
519:            oneSlot.clearGlobalMetricsCollect();
...
522:        var firstOneSlot = firstOneSlot();
523:        if (firstOneSlot != null) {
524:            firstOneSlot.addGlobalMetricsCollect();
...
528:                firstOneSlot.getDynConfig().update(entry.getKey(), entry.getValue());
```
- `dyn/src/io/velo/command/ClusterxCommand.groovy:1280-1290` — the second off-owner re-init call site Bug 97 round 1 found, still open (called from `:1217`):
```groovy
1280:    private void ensureLocalShardSlotsInitialized(Shard mySelfShard) throws IOException {
...
1287:            localPersist.ensureOneSlotInitialized(innerSlot)
1289:        localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged()
```
- **The Groovy topology-mutation surface is 12 `MultiShard` mutation call sites in 9 methods** (Revision 1 said "10 methods / 14 call sites" — **R2-N14**; it counted `ensureLocalShardSlotsInitialized`'s **declaration** at `:1280` and its **helper call** at `:1217`, neither of which mutates `MultiShard`). `rg -n 'multiShard\.(saveMeta|reset|refreshAllShards|updateClusterVersion)' dyn/src` → 12 hits, all in `ClusterxCommand.groovy`: `addslots` (`:279`, `:296`), `failover` (`:338`), `flushslots` (`:386`), `replicate` (`:976`), `reset` (`:1018`, `:1053`), `saveconfig` (`:1069`), `setnodeid` (`:1106`), `setnodes` (`:1241`, `:1265`), `setslot` (`:1410`). Separately, the re-init **helper call** is `setnodes` → `ensureLocalShardSlotsInitialized(mySelfShard)` at `:1217` (declaration `:1280-1290`).
- **The Groovy surface is much larger than those 12 sites, and that is the actual Bug 97.2 / 97.3 exposure (R2-N6).** Enumerated at `1797918b`:
  - **A production write to the private `shards` field**, bypassing every `synchronized` delegate: `dyn/src/io/velo/command/ClusterxCommand.groovy:1099` — `multiShard.shards << new Shard(nodes: [node])`. Plus 10 property **reads** of the same private field at `:283, 507, 721, 845, 860, 887, 929, 1322, 1543, 1607`. `MultiShard.getShards()` (`:64-66`) has **zero** external callers — its only caller repo-wide is `MultiShard.java:175` (`TmpForJson.getShards()` at `src/main/java/io/velo/repl/cluster/TmpForJson.java:17`) — so the leak is Groovy property access, not the getter.
  - **14 `mySelfShard()` readers** (each takes the `MultiShard` monitor): `ClusterxCommand.groovy:262, 317, 365, 540, 681, 815, 840, 941, 1015, 1090, 1350` and `dyn/src/io/velo/command/ManageCommand.groovy:597, 615, 682`.
  - **10 epoch reads at 5 ranges** — the read-modify-write guards `TopologyService` exists to serialise: `ClusterxCommand.groovy:537-538` (the `cluster info` reply), `:1199-1200`, `:1317-1318`, `:1393-1394`, `:1446-1447` (the stale-epoch guards that read *before* calling `refreshAllShards` / `updateClusterVersion`).
  - **The transient migration-flag sites `MigrationState` must absorb** — `ClusterxCommand.groovy:525, 527, 528, 530, 531, 541, 543, 553, 555, 556, 570, 571, 580, 595, 601, 633, 691, 692, 755, 756, 757, 758, 759, 762, 763, 764, 1399, 1400, 1405, 1406` and `ManageCommand.groovy:599, 600, 601, 616, 683, 689, 702`. `:755-764` is a **four-field read-modify-write** (`exportMigratingSlot`, `migratingToHost`, `migratingToPort`) that `updateMigration(UnaryOperator<MigrationState>)` must reproduce atomically; the transient-flag **writers** are `ManageCommand.groovy:616, 689, 702` and `ClusterxCommand.groovy:691-692, 762-764, 1399-1400, 1405-1406`.
- `src/main/java/io/velo/persist/LocalPersist.java:464` (inside `localAssignedInnerSlots`, `:459-472`) and `:487` (inside `isInnerSlotOwnedByMySelfShard`, `:483-492`) — two `mySelfShard()` (monitor) readers that move to `TopologySnapshot` in Task 15; **plus three more monitor-entering readers (`R4-N1`)**: `LocalPersist.firstOneSlot()` (`:685-697` → `multiShard.firstToClientSlot()` `:295`), `lastOneSlot()` (`:704-711` → `multiShard.lastToClientSlot()` `:316`), and `nextOneSlot(short)` (`:719-733` → `multiShard.nextToClientSlot(int)` `:338`), called from slot workers / Prometheus scrape at `src/main/java/io/velo/persist/KeyLoader.java:793, 798`, `src/main/java/io/velo/persist/OneSlot.java:1491, 3047`, `src/main/java/io/velo/command/AGroup.java:308, 508`, `dyn/src/io/velo/command/InfoCommand.groovy:172`, and `dyn/src/io/velo/command/ManageCommand.groovy:609` — all five move onto `TopologySnapshot` in Task 15.

### The `WAIT` write table is still written by slot workers

- `src/main/java/io/velo/ShardStorage.java:75-81` — the slot worker records the LSN on the client's socket:
```java
75:    private static void updateLastSetLsnIfPresent(@NotNull OneSlot oneSlot, short slot,
76:                                                 @Nullable io.activej.net.socket.tcp.ITcpSocket socket) {
77:        var seqBinlog = oneSlot.getSeqBinlog();
78:        if (seqBinlog != null && oneSlot.getDynConfig() != null && oneSlot.getDynConfig().isBinlogOn()) {
79:            SocketInspector.updateLastSetLsn(socket, seqBinlog.headLsn(), slot);
80:        }
81:    }
```
  Called from four write entry points: `:458` (`set`, big-string branch — which **bypasses `putToOneSlot`** entirely: `oneSlot.put(...)` at `:457`, `return;` at `:464`), `:632` (`putToOneSlot`), `:656` (`remove`, only when `removed` is true), `:680` (`removeDelay`). The **six** write entry points are `set` (`:402`), `setCv` (`:284`), `setNumber` (`:324`), `putToOneSlot` (`:622`), `remove` (`:644`), `removeDelay` (`:668`); the bypass branches of `putToOneSlot` (`:624-625`), `remove` (`:646-648`) and `removeDelay` (`:670-673`) record nothing today and must return `0L`.
- `src/main/java/io/velo/SocketInspector.java:90-100` — the static entry point that reaches into the socket's user data (its javadoc block is `:80-89` and the declaration is `:90`; `createUserDataIfNotSet` is `:56-63`):
```java
90:    public static void updateLastSetLsn(ITcpSocket socket, long lastSetLsn, short lastSetSlot) {
...
99:        veloUserData.recordLastLsn(lastSetSlot, lastSetLsn);
```
- `src/main/java/io/velo/VeloUserDataInSocket.java:72, 77, 87-89, 94` — the table itself. It is a `ConcurrentHashMap` **because** several slot workers write it; once the net worker owns it, the concurrency is unnecessary:
```java
72:    private final ConcurrentHashMap<Short, Long> lastLsnBySlot = new ConcurrentHashMap<>();
77:    public @NotNull Map<Short, Long> getLastLsnBySlot() {
87:    public void recordLastLsn(short slot, long lsn) {
88:        lastLsnBySlot.merge(slot, lsn, Math::max);
94:    public void clearLastLsnBySlot() {
```
- `src/main/java/io/velo/command/WGroup.java:96, 121, 158` — `WAIT` reads the table (`:96`) and **clears it from a slot worker** (`:121` in the `targets.isEmpty()` branch, `:158` in `settle`). D21 keeps the read and moves only the two clears:
```java
 96:        var lastLsnBySlot = veloUserData.getLastLsnBySlot();
...
121:            veloUserData.clearLastLsnBySlot();
...
158:            veloUserData.clearLastLsnBySlot();
```
- `src/main/java/io/velo/MultiWorkerServer.java:699-714` and `:717-732` — the two places a reply is serialised on the net worker, and neither applies an attribution; `:611-633` is the single-worker path that bypasses both.

### The multi-slot `WAIT` intersection is evaluated from several threads

- `src/main/java/io/velo/command/WGroup.java:125-198` — `settled`, `waiters` and `timers` are shared, `evaluate` / `settle` run on **whichever** worker fired the ack or armed the timer, and `settle` cancels listeners that belong to other workers:
```java
125:        var asyncReply = new AsyncReply();
126:        var settled = new AtomicBoolean(false);
127:        var waiters = new CopyOnWriteArrayList<DownstreamRegistry.Cancellable>();
128:        var timers = new CopyOnWriteArrayList<ScheduledRunnable>();
131:        Supplier<Set<String>> caughtUpReplicas = () -> {
...
147:        Runnable settle = () -> {
...
150:            for (var waiter : waiters) {
151:                waiter.cancel();
...
158:            veloUserData.clearLastLsnBySlot();
...
162:        Runnable evaluate = () -> {
...
177:                waiters.add(target.registry().registerAckListener(evaluate));
179:                waiters.add(target.registry().registerCloseListener(settle));
...
183:            if (oneSlot.isOwnedByCurrentThread() || loop == null) {
184:                register.run();
185:            } else {
186:                loop.execute(register);
```
- `src/main/java/io/velo/repl/v2/DownstreamRegistry.java:258-260` — the listener maps are plain `LinkedHashMap`s owned by the slot's worker, so a foreign-thread `cancel()` (i.e. `ackListeners.remove(id)` at `:611` / `:628`) races the owner's own iteration at `:779-780` (`closeAll`) and `:901-902` (the per-ack fire loop):
```java
258:    private final LinkedHashMap<Long, WaitListener> waitListeners = new LinkedHashMap<>();
259:    private final LinkedHashMap<Long, Runnable> ackListeners = new LinkedHashMap<>();
260:    private final LinkedHashMap<Long, Runnable> closeListeners = new LinkedHashMap<>();
```
- `src/main/java/io/velo/command/WGroup.java:206-215` — the timeout is armed on the **first written slot's** loop, not on a single coordinator reactor:
```java
206:    private Eventloop timeoutEventloop(@NotNull List<SlotTarget> targets) {
207:        for (var target : targets) {
208:            var oneSlot = localPersist.oneSlot(target.slot());
209:            var loop = oneSlot.getSlotWorkerEventloop();
210:            if (loop != null) {
211:                return loop;
```
- `src/main/java/io/velo/repl/v2/DownstreamRegistry.java:566-583` — the one part that **is** thread-safe today, and the reason the intersection can be evaluated anywhere once the *state* is confined: `replicasAtOrAbove` (`:575-583`) reads only the `volatile sessionsSnapshotCache` (`:256`), and its javadoc at `:570` says so.

### Carry-over debt from the four review rounds

- **N1** — `src/main/java/io/velo/ShardStorage.java:138-157` (`loadBigStringBody`) and `:622-634` (`putToOneSlot`) are `public static` entry points taking a `ShardContext` and calling **no** `guard(ctx, ...)`, while every other entry point does — the **9** `guard(ctx, …)` sites are `:98` (`getCv`), `:170` (`getValueBytesByCv`), `:235` (`get`), `:258` (`exists`), `:286` (`setCv`), `:326` (`setNumber`), `:404` (`set`), `:645` (`remove`), `:669` (`removeDelay`). `OneSlot.getBigStringFiles()` has no `checkOwner()` of its own.
- **N2** — `src/main/java/io/velo/ShardStorage.java:409-410` — `set` requires the training services eagerly, before the big-string / numeric / `isOnDynTrainDictForCompression` branches that are the only places they are used:
```java
409:        var activeTrainSampleJob = trainSampleJob(ctx);
410:        var activeSampleToTrainList = sampleToTrainList(ctx);
```
- **N3** — `src/main/java/io/velo/ShardStorage.java:106, 144, 202, 208, 265, 415, 578, 627, 650, 675` — ten `localPersist.oneSlot(...)` resolutions that ignore `ctx.slot()`, so a `ShardContext` for slot A passes `guard` while the body touches slot B's `OneSlot` (including the unguarded `monitorBigKeyByValueLength` / `getBigStringFiles`). The list is identical to `/tmp/opencode/phase2_code_review.md:249`. **The 10 resolutions sit inside 11 entry points** — `:202` and `:208` are both inside `getValueBytesByCv` (`:168-…`) and `:578` inside `set` (`:402-580`) — which is why D10's instrumented set is 11 entry points, not 10.
- **N7** — three dead private members in `src/main/java/io/velo/BaseCommand.java`: `contain` (`:983-990` — the closing brace is `:990`; Revision 1's "correction" to `:983-989` was wrong, **R2-N26**), `MAX_LONG_VALUE_IN_BYTES_LENGTH` (`:1059`), `updateLastSetLsnIfPresent` (`:1101-1106`). Verified dead: `rg -n 'contain\(|MAX_LONG_VALUE_IN_BYTES_LENGTH|updateLastSetLsnIfPresent' src/main/java/io/velo/BaseCommand.java` returns only those three declaration lines. (`ShardStorage` has its own live copies at `:36` and `:214-221`.) **N7 has seven sub-items; three are covered by Task 4, three more by the new Task 4b, and one is deferred** — see "Deferred scope".
- **N5** — `src/main/java/io/velo/tools/SlotHubCaptureCheck.java`: an anonymous `ShardFn` inner class emits no `LambdaMetafactory` indy and escapes `R1`; `visitForLoop` (`:1437-1442`) adds `fs.getCollectionExpression()` instead of `fs.getVariable()` to `locals`; `scanHelperCalls` (`:1697-1729`) scans comments without stripping `//` or `/* */`.
- **Residual fail-open in the bytecode model** — `step()` has five silent `default -> { }` branches at `src/main/java/io/velo/tools/SlotHubCaptureCheck.java:755` (`FieldInsnNode`), `:780` (`TypeInsnNode`), `:795` (`IntInsnNode`, block `:786-799`), `:814` (`JumpInsnNode`, block `:807-818`) and `:969` (`InsnNode`). An opcode the model does not know therefore neither poisons nor is reported. **`run()`'s exit code fails on four conditions, not two (R2-N20):** `src/main/java/io/velo/tools/SlotHubCaptureCheck.java:1819` returns `exitCode(report, LAST_POISONED, LAST_NON_CONVERGED)`, and `exitCode` at `:1832-1835` is `report.r1.isEmpty() && report.r2() == 0 && poisoned.isEmpty() && nonConverged.isEmpty() ? 0 : 1` — the javadoc at `:1825` says so. So a new poison branch **does** change the exit code today; what it does not do is report *which* opcode caused it.
- **A sixth silent `default -> { }` exists and must NOT be "fixed"** — `src/main/java/io/velo/tools/SlotHubCaptureCheck.java:1773-1774`, inside the **CLI argument-parsing** `switch` that starts at `:1764`. It is not an ASM node switch, so it is outside Task 5's scope; the executor must leave it alone. The printed `limits:` line is `:1810-1811` and the `groovy resolve fallbacks:` line is `:1814-1815`.
- **R3-N3** — `src/main/java/io/velo/tools/SlotHubCaptureCheck.java:1276-1284` — `extendsHandOffOwner` fails **closed** on a superclass cycle (`return true` at `:1283`), and no fixture exercises it:
```java
1281:            if (!seen.add(name)) {
1282:                // Fail closed on a cycle in the superclass chain, matching the undecidable branch below.
1283:                return true;
1284:            }
```
- **R3-N2 / D11** — `scripts/slot_hub_capture_check.sh` ends with `exec java -cp "$PROJECT_DIR/build/classes/java/main:$GROOVY_JAR" io.velo.tools.SlotHubCaptureCheck ...`, so the standalone run reports `groovy resolve fallbacks: 15`.
- **D12** — `src/main/java/io/velo/tools/TestFieldAccessCheck.java:1972-1974` — `checkMethodAccess` (`:1954-2011`) returns silently on an unresolved receiver, unlike `checkPropAccess`. `execute`'s exit code at `:381-383` never reads `unresolvedFindings`.
- **FN5 / D13** — `src/main/java/io/velo/SlotHub.java:36` (`POST_FAILURE_COUNT`) and `:38` (`HANDOFF_COUNT`) — the two `AtomicLong`s. `HANDOFF_COUNT` increments at `:109`, `:248`, `:306`; `POST_FAILURE_COUNT` at `:281`, `:300`, `:311`. The trade-off comment is `:48-62` (the sentence on `:61`).

### The performance budget

- `src/jmh/java/io/velo/jmh/BenchmarkBaseCommandSetGet.java:43` (`@BenchmarkMode(Mode.SampleTime)`), `:52` (`SLOT_NUMBER = 4`), `:53` (`SLOT_WORKERS = 1`), `:64-105` (`@Setup(Level.Trial)` at `:64`, `setup()` at `:65-105`; the owner/handler binding loop is `:79-88`), `:118` / `:125` (the `@Benchmark` annotations on `set` / `get`).
- `build.gradle:158-169` — the `jmh` block honours `-Pjmh.iterations` / `-Pjmh.fork` / `-Pjmh.includes`, defaulting to `1` / `1` / `['SlotCalc*']`.
- The recorded numbers are at `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3244-3257` (pre-Task-3 baseline: `get` p50 **80.000**, `set` p50 **733.000**) and `:3384-3388` (post-Task-12: `get` **87.000 / 85.000 / 86.000**, `set` **750.000 / 750.000 / 743.000**), measured with `-Pjmh.fork=1` — **not** the `-Pjmh.fork=2` the plan's Step 2b prescribes at `:1759`.
- `src/main/java/io/velo/ShardContext.java:33-48` — `ShardContext.of` allocates a fresh `ShardServices` on every call when a handler is bound, plus the `ShardContext` record itself. `src/main/java/io/velo/ShardOpts.java:27-28` (the record header) and `src/main/java/io/velo/BaseCommand.java:759-766` — `shardOpts()` is deliberately uncached.
- `src/main/java/io/velo/ShardStorage.java:235 → :98 → :170` — one `get` (`:233-247`) performs three `guard(ctx, ...)` calls (plus `OneSlot`'s own `checkOwner()`), i.e. four `Thread.currentThread().threadId()` reads against one before Phase 2 (`phase2_code_review.md` N4 at `:255-261`).
- `src/main/java/io/velo/RequestHandler.java:89, 91, 93, 107, 108` — the five services; all five are initialised in the constructor (`:148-167`, `trainSampleListMaxSize` written only at `:159`), so an immutable `final @Nullable ShardServices cachedServices` built in the `RequestHandler` constructor when all three nullable services (`snowFlake`, `compressStats`, `trainSampleJob`) are non-null is sound with zero `volatile` and zero `OneSlot` invalidation hooks (when any of the three is `null`, `cachedServices` is `null` and `ShardContext.of` falls back per-component at `ShardContext.java:41-46`). `OneSlot.setRequestHandler` (`:643-645`) naturally exposes the new handler's `cachedServices`, while `OneSlot.setOwner` (`:2076-2078`) updates `ShardContext.owner()` without affecting `services()`.

---

## Tasks

Every task: write the failing test → run it and observe the red → minimal implementation → green → JaCoCo on the changed lines → one commit. `AGENTS.md` gates that apply to **every** task: `scripts/test_field_access_check.sh --include-methods` → `Field issues: 0`, `Method issues: 0`; `scripts/slot_hub_capture_check.sh --no-color` → the exact `R1` / `R2` counts the task states (baseline **0 / 0** throughout this plan, since Phase 2 closed them); never run the full `:test` suite — only the classes a task touches.

### Task 1: `ShardStorage` owner guards on `putToOneSlot` and `loadBigStringBody` (review N1)

**Intent:** make every `public static` `ShardStorage` entry point that takes a `ShardContext` enforce ownership, so `ShardStorage.java:21`'s own contract ("every entry point starts with a null-tolerant `ctx.owner()` check") is true.

**Files:**
- Modify: `src/main/java/io/velo/ShardStorage.java:138-157` (`loadBigStringBody`; add `guard(ctx, "loadBigStringBody")` as the first statement **after** the `if (!cv.isBigString()) { return; }` early return at `:140-142` — putting it before the early return would make a non-big-string call from a foreign thread throw, which is a behaviour change), `:622-634` (`putToOneSlot`; add `guard(ctx, "putToOneSlot")` as the first statement, **before** the `opts.bypass() != null` branch at `:624`, so the bypass path is guarded too)
- Test: `src/test/groovy/io/velo/ShardStorageTest.groovy` (add one method `test put to one slot and load big string body reject a foreign thread`)
- Reference: `/tmp/opencode/phase2_code_review.md` N1 (`:228-235`)

**Steps:**
1. Write the failing test: bind two slots to two real worker loops through `MultiWorkerTestHarness`, then from worker 1's thread call `ShardStorage.putToOneSlot(ctxOfSlot0, ShardOpts.empty(), (short) 0, s, cv, false)` and `ShardStorage.loadBigStringBody(ctxOfSlot0, ShardOpts.empty(), bigStringCv, s)`; assert both throw `OwnershipViolationException` whose message contains `ShardStorage.putToOneSlot` / `ShardStorage.loadBigStringBody`. The spec must use the **public** API only (`scripts/test_field_access_check.sh --include-methods` must stay at 0).
2. Run it:
   ```bash
   ./gradlew :test --tests "io.velo.ShardStorageTest.test put to one slot and load big string body reject a foreign thread"
   ```
   `Expected: fail because no OwnershipViolationException is thrown — both methods reach OneSlot / BigStringFiles without any owner check.`
3. Add the two `guard(...)` calls. Nothing else changes; `guard` is already null-tolerant (`src/main/java/io/velo/ShardStorage.java:41-46`), so the byPass and null-owner spec families keep working. **Note the ordering consequence:** after this task the `guard` set is **11** entry points (`getCv`, `getValueBytesByCv`, `get`, `exists`, `setCv`, `setNumber`, `set`, `remove`, `removeDelay`, plus `loadBigStringBody` and `putToOneSlot`), which is exactly the instrumented set D10 requires for Task 3.
4. Re-run the same command. `Expected: pass.`
5. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.ShardStorage 138 145 --src` and `python3 scripts/jacoco_cover.py io.velo.ShardStorage 622 630 --src`. `Expected: the two new guard lines covered.`
6. Commit: `fix: guard the two unguarded shard storage entry points`.

**Exit criteria:** both entry points throw on a foreign thread; `Field issues: 0`, `Method issues: 0`; `R1: 0`, `R2: 0`; `ShardStorageTest` fully green. **Do not** add a `guard` to `handleTrainSampleResult` (`:588-610`) — it takes no `ShardContext`.

### Task 2: `ShardStorage.set` requires the training services only where it uses them (review N2)

**Intent:** stop `ShardStorage.set` from failing with `IllegalStateException("unbound shard services: trainSampleJob")` on a context whose training services are legitimately absent.

**Files:**
- Modify: `src/main/java/io/velo/ShardStorage.java:409-410` (the two eager `require`-ing reads) and the two branches that actually dereference them — **`:529-541`** (the compressed branch; the dereferences are `:532-538`; its guard is `if (ConfForGlobal.isOnDynTrainDictForCompression)` at `:529`) and **`:552-564`** (the raw branch; the dereferences are `:554-562`; its guard has **two** conditions: `if (ConfForGlobal.isValueSetUseCompression && ConfForGlobal.isOnDynTrainDictForCompression)` at `:552` — **R3-N32**, a spec written from Revision 2's single-condition description would set only `isOnDynTrainDictForCompression` and never enter the raw branch), keeping `activeTrainSampleListMaxSize` (`:411`) where it is. Revision 1's `:529-538` / `:552-562` were the *inner* ranges, not the `if` blocks (**R2-N28**)
- Test: `src/test/groovy/io/velo/ShardStorageTest.groovy` (add `test set with unbound training services still writes when training is off`)
- Reference: `/tmp/opencode/phase2_code_review.md` N2 (`:237-244`)

**Steps:**
1. Write the failing test: build a `ShardContext` whose `ShardServices` has `trainSampleJob == null` and `sampleToTrainList == List.of()` (via `new ShardServices(snowFlake, compressStats, null, List.of(), 0)` — the record's canonical constructor is public), with `ConfForGlobal.isOnDynTrainDictForCompression` false, and assert a plain string `ShardStorage.set(...)` succeeds and the value is readable. Assert the **same** context still fails loudly when training is switched on — setting **both** `ConfForGlobal.isValueSetUseCompression = true` and `ConfForGlobal.isOnDynTrainDictForCompression = true` so the raw branch at `ShardStorage.java:552` is entered (**R4-N17**, matching `Files:` `:1035`) — so the `require(...)` guard is not simply deleted.
2. Run it:
   ```bash
   ./gradlew :test --tests "io.velo.ShardStorageTest.test set with unbound training services still writes when training is off"
   ```
   `Expected: fail because ShardStorage.set calls trainSampleJob(ctx) at :409 before any branch, so the write throws IllegalStateException("unbound shard services: trainSampleJob").`
3. Move the two `require`-ing reads into the branches that use them — i.e. declare `var activeTrainSampleJob = trainSampleJob(ctx);` / `var activeSampleToTrainList = sampleToTrainList(ctx);` **inside** `:529-541` and **inside** `:552-564`. Do not change `require(...)` (`src/main/java/io/velo/ShardStorage.java:48-53`) and do not change `handleTrainSampleResult` (`:588-610`). **Task 10 will add a `long` return to `set`; do not anticipate it here.**
4. Re-run the same command. `Expected: pass.`
5. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.ShardStorage 402 470 --src` and `python3 scripts/jacoco_cover.py io.velo.ShardStorage 525 570 --src`. `Expected: both the training-on and training-off paths of set covered, and both new in-branch declarations executed.`
6. Commit: `fix: require the training services only where shard storage uses them`.

**Exit criteria:** `set` succeeds with unbound training services when training is off and fails loudly when it is on; the whole `ShardStorageTest` and `BaseCommandTest` suites green.

### Task 3: `ShardStorage` slot-mismatch recorder, without touching Bug 98.1 (review N3, D10)

**Intent:** make a `ShardContext` for slot A unable to *silently* operate on slot B, while leaving the recorded `MyRDBVisitorEventListener` split-hash mismatch (Bug 98.1) byte-identical — and pin the mismatch count so a third site cannot appear unnoticed. **No signature change** (D10 re-ruled to option (c) in Revision 1).

**Files:**
- Modify: `src/main/java/io/velo/ShardStorage.java` — add a `@TestOnly` static recorder next to `guard` (`:41-46`): `private static final AtomicLong SLOT_MISMATCH_COUNT`, `public static long slotMismatchCount()`, `public static void resetSlotMismatchCountForTest()`, `public static List<String> slotMismatchSitesForTest()`, and `private static void recordSlotMatch(ShardContext ctx, short slot)` which increments when `ctx.slot() != null && ctx.slot().slot() != slot` **and** appends `"<entryPoint>@slot<ctxSlot>->slot<slot>"` to a bounded `CopyOnWriteArrayList` (cap 64) so a third site is identifiable, not just countable.
- **Instrumented set — all 11 entry points, null-safe on `@Nullable s` and single-counting across internal recursive calls (R2-N7, R4-N11).** Revision 1 named 8 in `Files:` and "nine" in Step 3, and missed `getValueBytesByCv` and `setNumber` entirely, which made D10(c)'s "a third mismatch site anywhere in production therefore fails the suite" false. Revision 4 fixes two execution defects (**R4-N11**): (i) `getValueBytesByCv` (`:168-169`) declares `@Nullable SlotWithKeyHash s` (null-checked at `:201, :207`), so calling `s.slot()` unconditionally would NPE — **guard `if (s != null)`** before recording in `getValueBytesByCv` and `loadBigStringBody`; (ii) internal recursive calls (`get` → `getCv` → `loadBigStringBody` / `getValueBytesByCv`; `setCv` / `setNumber` / `set` → `setNumber` / `set` / `putToOneSlot`) would double- or quadruple-count a single external call, breaking Step 1(a)-(b) — **extract `private static` non-re-recording helpers (`getCvInternal`, `loadBigStringBodyInternal`, `getValueBytesByCvInternal`, `putToOneSlotInternal`, `setNumberInternal`, `setInternal`)** and route internal calls through them so each public entry point records **at most once** per external invocation (which also aligns cleanly with Task 9's single-guard `get` path). The complete set, each instrumented **at the same place it calls `guard`**:

  | Entry point | Declaration | `guard` | Recorder goes at |
  |---|---|---|---|
  | `getCv` | `:96-97` | `:98` | `:99` (calls `getCvInternal` / `loadBigStringBodyInternal`) |
  | `loadBigStringBody` | `:138-139` | added by Task 1 | right after it (`if (s != null) recordSlotMatch(...)`) |
  | `getValueBytesByCv` | `:168-169` | `:170` | `:171` (`if (s != null) recordSlotMatch(...)`; calls `loadBigStringBodyInternal`) |
  | `get` | `:233-234` | `:235` | `:236` (calls `getCvInternal` / `getValueBytesByCvInternal`) |
  | `exists` | `:257` | `:258` | `:259` |
  | `setCv` | `:284-285` | `:286` | `:287` (calls `setNumberInternal` / `putToOneSlotInternal` / `setInternal`) |
  | `setNumber` | `:324-325` | `:326` | `:327` (calls `setInternal`) |
  | `set` | `:402-403` | `:404` | `:405` (calls `setNumberInternal` / `putToOneSlotInternal`) |
  | `putToOneSlot` | `:622-623` | added by Task 1 | right after it |
  | `remove` | `:644` | `:645` | `:646` |
  | `removeDelay` | `:668` | `:669` | `:670` |

  `localPersist.oneSlot(s.slot())` stays the resolver; the ten resolutions (`:106, 144, 202, 208, 265, 415, 578, 627, 650, 675`) are all reached from one of the 11 entries, so no resolution is uninstrumented. **Do not** instrument `handleTrainSampleResult` (`:588-610`) — it resolves no slot.
- Test: `src/test/groovy/io/velo/ShardStorageTest.groovy` (add `test a context for another slot is recorded as a mismatch`, `test every shard storage entry point records a mismatch`, and `test the load rdb listener records exactly the known split hash mismatches`)
- Reference: `/tmp/opencode/phase2_code_review.md` N3 (`:246-253`, location list at `:249`); `doc/bug_reviews/bug_98_rdb_load_split_hash_keys_review_round_1.md` (untracked, informational); `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3410`; the three `ShardStorage.set` calls in `src/main/java/io/velo/command/MyRDBVisitorEventListener.java:96, 140, 172` (lambda opens at `:95, 139, 170`)

**Steps:**
1. Write the failing tests:
   - **(a)** build `ctxA` from slot A's `OneSlot` (bound to worker 0) and a `SlotWithKeyHash` for a key in slot B; reset the counter, call `ShardStorage.get(ctxA, ShardOpts.empty(), sB, true, new Integer[0])` from worker 0, and assert `ShardStorage.slotMismatchCount() == 1`.
   - **(b) `test every shard storage entry point records a mismatch`** — the guard against R2-N7's and R4-N11's defect classes: for **each** of the 11 entry points, call it with a `ctx` for slot A and an `s` for slot B and assert the counter incremented by **exactly 1** (proving no entry point is uninstrumented AND internal recursive calls never double-count); also call `ShardStorage.getValueBytesByCv(ctxA, ShardOpts.empty(), cv, null)` and assert **no `NullPointerException`** and `slotMismatchCount() == 0`.
   - **(c) `test the load rdb listener records exactly the known split hash mismatches`** — reset the counter, run a `load-rdb` through `MyRDBVisitorEventListener` (the `LGroupTest` pattern), and assert `slotMismatchCount() == <pinned>` **and** `slotMismatchSitesForTest()` equals the pinned site list, with the load completing exactly as today.
2. Run them:
   ```bash
   ./gradlew :test --tests "io.velo.ShardStorageTest.test a context for another slot is recorded as a mismatch" --tests "io.velo.ShardStorageTest.test every shard storage entry point records a mismatch" --tests "io.velo.ShardStorageTest.test the load rdb listener records exactly the known split hash mismatches"
   ```
   `Expected: fail to resolve slotMismatchCount — a MissingPropertyException red, because the accessor does not exist yet. (b) and (c) fail for the same reason; (c)'s *count* is not yet asserted at this point because the constant is unknown — see step 4.)`
3. Implement the recorder and the **eleven** call sites. **Do not** add a `boolean` parameter to any entry point and **do not** change any `save*` twin signature — that is the shape Phase 2's D13 rejected (`docs/plans/2026-12-04-thread-ownership-phase2-plan.md:443`).
4. Re-run the same command, then **derive and pin the expected count** (this is the step Revision 1 skipped):
   - Run (c) once with the recorder **disabled** (a `@TestOnly` static `setSlotMismatchRecordingForTest(false)`), then with it enabled, and print `slotMismatchSitesForTest()`.
   - **The pin is `2`** if and only if the recorded sites are exactly the two split-hash parent-slot dispatches of `MyRDBVisitorEventListener`. The three `ShardStorage.set` calls in that file are at `:96, :140, :172`; `/tmp/opencode/phase2_code_review.md:252` names only `:139, 170` (the 2nd and 3rd lambda opens), so **whether `:96` also mismatches is not established by any document** — that is precisely what this step measures.
   - **If the measured count is not 2, apply D10's decision rule** (recorded in full there): `> 2` → do **not** weaken the assertion; classify each extra site as a new Bug-98.1-class pre-existing defect (preserve + pin the new count + add it to the out-of-scope list) or a Phase 3 regression (fix here); `< 2` → Bug 98.1's dispatch no longer reaches `ShardStorage`, which is a behaviour change and must be investigated before green. Either way the pinned number and the site list go into the spec **with the evidence attached**, and the deviation is written back into this plan before the commit.
   - The red step **cannot** reveal a third site (it is a `MissingPropertyException`); the green step is where a third site shows, so step 5's suite run is mandatory.
5. Run the affected suites:
   ```bash
   ./gradlew :test --tests "io.velo.ShardStorageTest" --tests "io.velo.BaseCommandTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.HGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.CrossSlotLsnTest"
   ```
   `Expected: pass (0 failures) — in particular LGroupTest.test load rdb and HGroupTest.` **`io.velo.command.MyRDBVisitorEventListenerTest` does not exist at 1797918b and no task creates it (R3-N24):** `git ls-tree -r 1797918b --name-only | grep -i MyRDBVisitor` returns only `src/main/java/io/velo/command/MyRDBVisitorEventListener.java`. The filter is therefore **removed** rather than disclosed-and-dropped, because `SKILL.md`'s Compliance Gate requires the stated Validation command to be the command that runs. `MyRDBVisitorEventListener` is exercised by `src/test/groovy/io/velo/command/LGroupTest.groovy` (the `load-rdb` spec this task's Step 1(c) uses) and by `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy`.
6. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.ShardStorage 41 75 --src` and `python3 scripts/jacoco_cover.py io.velo.ShardStorage 96 100 --src`, `:138 145`, `:168 175`, `:233 240`, `:257 262`, `:284 290`, `:324 330`, `:402 408`, `:622 628`, `:644 650`, `:668 674`. `Expected: the increment branch, both accessors, and all eleven recorder call sites covered.`
7. Commit: `test: record shard storage slot mismatches without changing behaviour`.

**Exit criteria:** all **eleven** entry points record a mismatch; `test every shard storage entry point records a mismatch` is green (so a future entry point cannot skip the recorder silently); the `load-rdb` count is pinned with its site list and the derivation recorded; no signature changed; `R1: 0`, `R2: 0`; the suites above green.

### Task 4: delete the three dead `BaseCommand` private members (review N7)

**Intent:** remove dead code left by the Phase 2 extraction. **Removal-only task — exempt from red/green per `AGENTS.md`.**

**Files:**
- Modify: `src/main/java/io/velo/BaseCommand.java:983-990` (`private static boolean contain` — the closing brace is `:990`; Revision 1's "correction" to `:983-989` introduced the error, **R2-N26**), `:1059` (`MAX_LONG_VALUE_IN_BYTES_LENGTH`), `:1101-1106` (`private void updateLastSetLsnIfPresent`)
- Reference: `/tmp/opencode/phase2_code_review.md` N7 (`:286-296`, the three `BaseCommand` sub-items at `:290`)

**Steps:**
1. Re-verify deadness at execution time (do not trust this plan's check):
   ```bash
   rg -n 'contain\(|MAX_LONG_VALUE_IN_BYTES_LENGTH|updateLastSetLsnIfPresent' src/main/java/io/velo/BaseCommand.java
   ```
   `Expected: only the three declaration lines (983, 1059, 1101) and no call site. Note that contain( also matches inside the declaration itself at :983; if the rg output shows a call site, stop and re-open the finding instead of deleting.`
2. Delete all three. `ShardStorage` keeps its own live copies (`src/main/java/io/velo/ShardStorage.java:36`, `:214-221`, `:75-81` — the last is deleted by Task 10, not here).
3. Re-run the affected suites:
   ```bash
   ./gradlew :test --tests "io.velo.BaseCommandTest" --tests "io.velo.ShardStorageTest" --tests "io.velo.RequestHandlerTest" --tests "io.velo.command.WGroupTest"
   ```
   `Expected: pass — WGroupTest is included because updateLastSetLsnIfPresent was the last BaseCommand-side LSN recorder.`
4. Commit: `refactor: drop the dead base command storage leftovers`.

**Exit criteria:** the three members gone; the four suites green; no behaviour change.

### Task 4b: the three remaining cheap N7 sub-items (removal-only)

**Intent:** close the three `phase2_code_review.md` N7 sub-items that are pure deletions or one-line fixes. **Removal-only task — exempt from red/green per `AGENTS.md`.** The other four N7 sub-items and all of N6 are deferred with reasons in "Deferred scope" (**R2-N21**).

**Files:**
- Modify: `src/main/java/io/velo/command/DGroup.java:8` and `:13` — the duplicate `import io.velo.SlotHub;`; delete one (keep `:8`, the one grouped with the other `io.velo` imports)
- Modify: `src/main/java/io/velo/repl/ReplConsts.java:7-9` — the orphaned `/** @deprecated … */` javadoc on an empty class body (`ReplConsts` is `:6-9`; nothing references it — verify with `rg -n 'ReplConsts' src dyn` at execution time and, if it is referenced, delete only the javadoc)
- Modify: `src/main/java/io/velo/command/MGroup.java:687` and `:696` — `:687` hoists `final var fallback = servicesSnapshot();` and `:696` calls `servicesSnapshot()` again inside the `SlotHub.invoke(slot, servicesSnapshot(), …)` argument list; use `fallback` at `:696` so the hand-off captures one snapshot, not two
- Reference: `/tmp/opencode/phase2_code_review.md` N7 (`:291`, `:292`, `:293`)

**Steps:**
1. Re-verify each at execution time (do not trust this plan's check):
   ```bash
   rg -n 'import io.velo.SlotHub;' src/main/java/io/velo/command/DGroup.java
   rg -n 'ReplConsts' src dyn
   sed -n '685,700p' src/main/java/io/velo/command/MGroup.java
   ```
   `Expected: exactly two SlotHub imports in DGroup; ReplConsts referenced only by its own file (or not at all); MGroup:687 and :696 as described.`
2. Apply the three changes. **Do not** touch the ~15 unused locals or the `BGroup` delegates — those are deferred.
3. Re-run the affected suites:
   ```bash
   ./gradlew :test --tests "io.velo.command.DGroupTest" --tests "io.velo.command.MGroupTest" --tests "io.velo.BaseCommandTest" --tests "io.velo.RequestHandlerTest"
   ```
   `Expected: pass — DGroupTest and MGroupTest are the two suites that exercise the changed files.`
4. Static gates:
   ```bash
   scripts/test_field_access_check.sh --include-methods
   scripts/slot_hub_capture_check.sh --no-color
   ```
   `Expected: Field issues: 0, Method issues: 0, exit 0; R1: 0, R2: 0, exit 0 — the MGroup change removes a redundant servicesSnapshot() call from a hand-off argument, so R1 must stay 0.`
5. Commit: `refactor: drop the duplicate import, the orphaned javadoc and the double services snapshot`.

**Exit criteria:** the duplicate import, the orphaned javadoc and the double `servicesSnapshot()` are gone; the four suites and both static gates green; no behaviour change.

### Task 5: `SlotHubCaptureCheck` fails closed on an unmodelled opcode, documents the anonymous-`ShardFn` limit, and exercises the cycle guard

**Intent:** close the remaining fail-open paths in the enforcement tool, so a future opcode the model does not know cannot silently report clean.

**Files:**
- Modify: `src/main/java/io/velo/tools/SlotHubCaptureCheck.java:698-712` (`VarInsnNode` — handle `Opcodes.RET` as stack-neutral so it does not fall into the store branch and pop the stack, **R4-N12**), `:755` (`FieldInsnNode`), `:780` (`TypeInsnNode`), `:795` (`IntInsnNode`, block `:786-799`), `:814` (`JumpInsnNode`, block `:807-818` — `GOTO` stack-neutral, `JSR` pushes 1 slot via `push(f, Val.EMPTY, 1)`, poison unknown jump opcodes), `:969` (`InsnNode`) — the five silent `default -> { }` branches; `:1437-1442` (`visitForLoop` **replaces** `fs.getCollectionExpression()` with `fs.getVariable()` — **R4-N12**); `:1697-1729` (`scanHelperCalls` must strip `//` and `/* */` before matching `R2_CALL`); `:1276-1284` (cycle guard — add minimal `@TestOnly public static boolean extendsHandOffOwnerForTest(org.codehaus.groovy.ast.ClassNode cn)` delegating to `extendsHandOffOwner(cn)` so `:1281-1284` is genuinely reachable and covered in JaCoCo, **R4-N12**); and the `limits:` line printed by `run()` at `:1810-1811`.
- **Do NOT modify `src/main/java/io/velo/tools/SlotHubCaptureCheck.java:1773-1774`** — the sixth silent `default -> { }`, which is in the **CLI argument-parsing** `switch` that starts at `:1764`, not an ASM node switch. It is outside this task's scope; "fixing" it would make an unknown CLI flag silently rejected instead of ignored, which is a behaviour change nobody asked for (**R2-N34b**).
- Test: `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy` (package `io.velo`, **not** `io.velo.tools`), `src/test/java/io/velo/SlotHubCaptureFixture.java` (synthetic opcode fixtures are built in-test from ASM, as the existing `DUP_X2` / underflow specs already do)
- Reference: `/tmp/opencode/phase2_code_review.md` B3 + N5 (`:129-173`, `:263-273`); `/tmp/opencode/phase2_round3_review.md` R3-N3 (`:161-173`); `/tmp/opencode/phase2_round4_fixes_report.md` R3-N3 (`:88-111`)

**Steps:**
1. Write the failing tests:
   - **(a)** `test an unmodelled opcode poisons the method instead of reporting clean` — assemble a method containing a hand-off lambda plus one opcode the model deliberately leaves unhandled, assert `LAST_POISONED` is non-empty and `exitCode(...)` returns `1`. **The exit code already fails on `poisoned`** (`src/main/java/io/velo/tools/SlotHubCaptureCheck.java:1832-1835`, four conditions — **R2-N20**), so the red is that `LAST_POISONED` is **empty**, not that the exit code is 0. Assert both, but expect the *poison set* to be the failing one.
   - **(b)** `test a goto does not poison the method` — a method with a loop and a `GOTO` must stay clean.
   - **(c)** `test the limits line records anonymous shard fn inner classes`.
   - **(d) `test an undecidable or cyclic superclass chain is treated as a hand off owner`** — **corrected per R2-N34 and R4-N12.** Keep the public `scanGroovySources(dir, [], false)` test (`SlotHubCaptureCheckTest.groovy:272-299` pattern) for an unresolved superclass (`class UnknownDottedSuper extends com.example.NotOnTheClasspath`, exercising `:1305-1308`). **Why `:1281-1284` cannot be reached from a `.groovy` source fixture alone (R4-N12):** `readClassOrNull` (`:1301`) loads only from `SlotHubCaptureCheck.class.getClassLoader()`, so any unresolved Groovy-source fixture returns `true` at `:1307` on the first iteration before `!seen.add(name)` (`:1281`) can trigger, while Groovy's semantic phase rejects cyclic inheritance before `SEMANTIC_ANALYSIS`. Therefore add a minimal `@TestOnly public static boolean extendsHandOffOwnerForTest(org.codehaus.groovy.ast.ClassNode cn)` delegating to `extendsHandOffOwner(cn)` (explicitly sanctioned by `AGENTS.md`: *"if internal state is genuinely needed, add a minimal `@TestOnly` / `@VisibleForTesting` accessor ... and use that instead"*), construct two mutually linked primary `ClassNode`s (`def a = new ClassNode('pkg.CycleA', 0, null); def b = new ClassNode('pkg.CycleB', 0, a); a.setSuperClass(b)` — primary `ClassNode`s have `isResolved() == true`, so the loop walks `b → a → b` and hits `!seen.add("pkg.CycleB")` at `:1281-1284`), and assert `extendsHandOffOwnerForTest(a) == true`.
   - **(e)** `test a comment containing a helper call is not counted`.
   - **(f)** `test a for loop records the loop variable and does not suppress enclosing field captures` (**R4-N12**) — assert **both** that `for (x in items) { SlotHub.invoke(..., { x }) }` is NOT flagged as R1 (loop variable `x` is local) **and** that `for (x in enclosingField) { SlotHub.invoke(..., { enclosingField }) }` **IS** flagged as R1 (proving `fs.getCollectionExpression()` is no longer added to `locals`).
2. Run them:
   ```bash
   ./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest"
   ```
   `Expected: (a) fails because the unmodelled opcode falls through the silent default branch, so the method is neither poisoned nor reported and the exit code is 0; (b) passes already (it pins the behaviour the next step must not break); (c), (e) and (f) fail because limits: / scanHelperCalls / visitForLoop are unchanged; (d) may already pass — record whichever.`
3. Make the model fail closed **without** poisoning stack-neutral opcodes it already handles implicitly. Concretely:
   - **Enumerate what each switch already omits before poisoning it (R2-N20).** Revision 1 asserted the other four defaults "cover opcode sets that are **exhaustive** for their node type" — an unverified claim about ASM's opcode space. Before changing a `default`, run a one-off scan that assembles one method per opcode of that node type and prints which ones reach the `default`; record that list in the commit message. The four node types and their ASM opcode spaces are: `FieldInsnNode` (`GETSTATIC`/`PUTSTATIC`/`GETFIELD`/`PUTFIELD` — handled at `:745-754`, so the `default` at `:755` is genuinely unreachable for a well-formed `FieldInsnNode`); `TypeInsnNode` (`NEW`/`ANEWARRAY`/`CHECKCAST`/`INSTANCEOF` — handled at `:769-779`); `IntInsnNode` (`BIPUSH`/`SIPUSH`/`NEWARRAY` — handled at `:790-794`); `InsnNode` (the ~90 zero-operand opcodes, handled across `:826-968`). **If the scan shows an opcode that reaches a `default` and is stack-neutral, add it as an explicit no-op case rather than poisoning it** — the same treatment `GOTO` gets.
    - **`JumpInsnNode` (`:807-818`) and `VarInsnNode` (`:698-712`) — corrected per JVMS §6.5 / ASM (R4-N12).** `GOTO` (167) is a stack-neutral `JumpInsnNode`; `JSR` (168) is a `JumpInsnNode` that **pushes 1 stack slot** (`returnAddress`); `RET` (169) is a **`VarInsnNode`**, NOT a `JumpInsnNode`, and is stack-neutral (today `VarInsnNode`'s `else` branch at `:704-710` mistakenly treats `RET` as a store and pops the stack). Therefore:
      - In `JumpInsnNode` (`:807-818`): add `case Opcodes.GOTO -> { }`, `case Opcodes.JSR -> push(f, Val.EMPTY, 1);`, and `default -> { f.poisoned = true; f.stack.clear(); }` (do **not** put `RET` in `JumpInsnNode`).
      - In `VarInsnNode` (`:698-712`): add `if (op == Opcodes.RET) { return; }` before the load/store split at `:701`.
      **A blanket poison on `JumpInsnNode` without `GOTO` would turn the production ratchet from `poisoned methods: 0` into nearly every method in the tree.**
    - The other four defaults (`FieldInsnNode` `:755`, `TypeInsnNode` `:780`, `IntInsnNode` `:795`, `InsnNode` `:969`) become `default -> { f.poisoned = true; f.stack.clear(); }`, identical to the over/under-flow branches at `:975-990` (`push`) and `:992-1010` (`pop`). **Do this only for the opcodes the scan in the bullet above shows are unreachable**; any opcode the scan shows reaching a `default` gets an explicit case first.
   - Add the anonymous-`ShardFn` sentence to the printed `limits:` line. **Fix `visitForLoop` (`:1437-1442`) by REPLACING `fs.getCollectionExpression()` with** `if (fs.getVariable() != null && fs.getVariable() != ForStatement.FOR_LOOP_DUMMY) { locals.add(fs.getVariable().getName()); }` (**R4-N12** — do **not** keep `fs.getCollectionExpression()`, because in `for (x in enclosingField)` the collection expression IS the enclosing field, and adding it to `locals` suppresses real R1 captures). Strip comments in `scanHelperCalls` before matching. Add `@TestOnly public static boolean extendsHandOffOwnerForTest(org.codehaus.groovy.ast.ClassNode cn)` delegating to `extendsHandOffOwner(cn)` (leaving `:1281-1284`'s `return true` intact).
4. Re-run the same command. `Expected: pass, and the real-source ratchet stays clean.`
5. Run the ratchet:
   ```bash
   scripts/slot_hub_capture_check.sh --no-color
   ```
   `Expected: R1: 0, R2: 0, poisoned methods: 0 [], non-converged methods: 0 [], exit 0 — no production method may become poisoned as a side effect of failing closed. If one does, that is a real model gap and must be fixed in this task, not by weakening the new branch.`
6. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.tools.SlotHubCaptureCheck 698 830 --src`, `python3 scripts/jacoco_cover.py io.velo.tools.SlotHubCaptureCheck 1276 1290 --src`, `python3 scripts/jacoco_cover.py io.velo.tools.SlotHubCaptureCheck 1430 1450 --src` and `python3 scripts/jacoco_cover.py io.velo.tools.SlotHubCaptureCheck 1697 1730 --src`. `Expected: the new poison branches, the explicit GOTO / JSR / RET handling, the :1281-1284 cycle guard, the fixed visitForLoop and the comment-stripping loop all covered. Confirm :1773-1774 is NOT in the diff.`
7. Commit: `fix: fail the capture check closed on an unmodelled opcode`.

**Exit criteria:** an unmodelled opcode poisons; the production ratchet is still `R1: 0`, `R2: 0`, `poisoned: 0`; `SlotHubCaptureCheckTest` green; the `limits:` line names the anonymous-inner-class blind spot; the per-node-type opcode scan is recorded; `:1773-1774` untouched.

### Task 6: `TestFieldAccessCheck.checkMethodAccess` reports unresolved receivers (D12 — delete this task if the human rules D12 (a))

**Intent:** make the method-call half of the visibility check as visible as the property half, so a `private` cross-package method call through an untyped receiver stops being invisible.

**Files:**
- Modify: `src/main/java/io/velo/tools/TestFieldAccessCheck.java:1954-2011` (`checkMethodAccess`; its **7** early returns are `:1964, :1969, :1973, :1977, :1982, :1994, :1999` — the one this task changes is the unresolved-receiver return at `:1972-1974`), and the `appendUnresolvedSection` / `Finding` plumbing that `checkPropAccess` already uses. Revision 1's `:1954-1975` covered only the first three returns (**R2-N19**)
- Test: `src/test/groovy/io/velo/tools/TestFieldAccessCheckTest.groovy` (add `test unresolved method call receivers are reported and never change the exit code`)
- Reference: `/tmp/opencode/phase2_round3_review.md` R3-N1 (`:94-119`); `/tmp/opencode/phase2_round4_fixes_report.md` R3-N1 (`:35-58`, `:213`)

**Steps:**
1. Write the failing test: a spec-local holder class with a package-private method, called through an untyped receiver (`def h = makeHolder(); h.pkgMethod()`) and through a typed one; assert the untyped call appears in `unresolvedFindings` with `Category.UNRESOLVED_RECEIVER`, the typed one does not, and the CLI exit code is **0** in both cases.
2. Run it:
   ```bash
   ./gradlew :test --tests "io.velo.tools.TestFieldAccessCheckTest"
   ```
   `Expected: fail because checkMethodAccess returns at :1972-1974 for any receiver it cannot resolve, so nothing is recorded. The typed-receiver call must NOT appear in unresolvedFindings either before or after the change.`
3. Record an `UNRESOLVED_RECEIVER` finding in `checkMethodAccess` using the **same** exclusion `checkPropAccess` applies: `isConcreteExternalType` (`src/main/java/io/velo/tools/TestFieldAccessCheck.java:1403-1412`, called from `checkPropAccess` at `:1820`). **Do not** claim to apply `GROOVY_DEFAULT_IMPORTS` (`:320-321`) directly — it is used **only** at `:1565`, inside `TypeResolver.resolveSimple` (`:1534`), reached indirectly through `tr.inferExprType(objExpr)` at `:1971`; there is no direct call site in `checkPropAccess` or `checkMethodAccess` to copy (**R2-N19**). Do **not** change `execute`'s exit-code logic: `src/main/java/io/velo/tools/TestFieldAccessCheck.java:381-383` computes `hasIssues` from `fieldFindings()` and `methodFindings()` only and never reads `unresolvedFindings`, so the exclusion is structural.
4. Re-run the same command. `Expected: pass.`
5. Measure the tree-wide effect and record it:
   ```bash
   scripts/test_field_access_check.sh --no-color
   ```
   `Expected: Field issues: 0, Method issues: 0, exit 0, and a larger informational "Unresolved rx" count than the 850 / 90 files recorded at /tmp/opencode/phase2_commit_report.md:58, 66. The new number must be written into this plan's Validation status.`
6. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.tools.TestFieldAccessCheck 1954 2011 --src`. `Expected: the new record branch covered, and the other six early returns still exercised.`
7. Commit: `fix: report unresolved method call receivers in the field access check`.

**Exit criteria:** unresolved method-call receivers are reported informationally; the exit code and `Field issues: 0` / `Method issues: 0` are unchanged; `TestFieldAccessCheckTest` green.

### Task 7: pin the `SlotHub` hand-off counter contract (test-only, D13)

**Intent:** the counter contention note in `phase2_fixes_review.md` FN5 was weighed against the deliberate in-code decision at `src/main/java/io/velo/SlotHub.java:48-62` and **the code won** (D13 re-ruled to option (b) in Revision 1). This task makes that decision safe by pinning the contract the **25 spec files** that read `handoffCount()` depend on. **No production code changes.**

**Files:**
- Test: `src/test/groovy/io/velo/SlotHubTest.groovy` (add `test the hand off counter is monotonic under concurrent cross thread dispatch`)
- Reference: `/tmp/opencode/phase2_fixes_review.md` FN5 (`:289-300`); `src/main/java/io/velo/SlotHub.java:36` (`POST_FAILURE_COUNT`), `:38` (`HANDOFF_COUNT`), `:48-62` (the trade-off comment; the sentence is `:61`), `:63-65` (`handoffCount()`), `:109, :248, :306` (the `HANDOFF_COUNT` increments), `:281, :300, :311` (the `POST_FAILURE_COUNT` increments); `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy:253-255`

**Steps:**
1. **First, establish the 25 with a command (R2-N37).** Revision 1 asserted "the 25 two-bound-worker specs" with no way to produce the number:
   ```bash
   rg -l 'handoffCount' src/test dyn/test | wc -l
   rg -l 'handoffCount' src/test dyn/test
   ```
   `Expected: 26 files, of which one is the harness helper src/test/groovy/io/velo/MultiWorkerTestHarness.groovy:253-255 → 25 spec files. Record the list in this plan's Validation status.`
   Two assertion forms exist and both need an exact atomic read: **growth** (`> before`) in the two-bound-worker command specs — `src/test/groovy/io/velo/command/MGroupTest.groovy:905, 914`, `SGroupTest.groovy:3420, 3429`, `DGroupTest.groovy:808, 817` — and **exact equality** (`== before`, `== before + 3`) in `src/test/groovy/io/velo/SlotHubTest.groovy:447, 462, 475, 497, 517, 538`. The `== before + 3` form is the one `LongAdder.sum()` breaks outright; the in-code comment at `src/main/java/io/velo/SlotHub.java:60-61` names it.
2. Write the test: from four threads, each dispatch 1 000 cross-slot `SlotHub.invoke` calls against a harness; sample `SlotHub.handoffCount()` 20 times during the run and after the join, asserting it never decreases and that the final value is `>= before + 4000`. Also assert the three no-crossing branches (`isOwnedByCurrentThread()`, `loop == null`, and a rejected off-reactor `invokeAll`) leave the counter untouched — the existing `test handoff count counts only the branches that cross a thread boundary` already covers the branch split, so this method covers **concurrency**.
3. Run it:
   ```bash
   ./gradlew :test --tests "io.velo.SlotHubTest"
   ```
   `Expected: pass — this is a contract-pinning test, not a red/green bug fix. If it fails, the AtomicLong choice is already unsafe and D13 must be re-opened rather than the assertion weakened.`
4. Run the two-bound-worker suites whose `handoffCount()` assertions this contract protects. **Revision 1 ran only 3 of the 25 and called that the regression guard; it is a sample, not the guard (R2-N37).** Run the full 25-file set enumerated in Step 1, as one command with one `--tests` filter per file, and record the result:
   ```bash
   ./gradlew :test --tests "io.velo.SlotHubTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.DictMapTest" --tests "io.velo.command.AGroupTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest" --tests "io.velo.command.CGroupTest" --tests "io.velo.command.DGroupTest" --tests "io.velo.command.EGroupTest" --tests "io.velo.command.FGroupTest" --tests "io.velo.command.GGroupTest" --tests "io.velo.command.HGroupTest" --tests "io.velo.command.IGroupTest" --tests "io.velo.command.KGroupTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.MGroupTest" --tests "io.velo.command.PGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.SGroupTest" --tests "io.velo.command.ZGroupTest" --tests "io.velo.command.ZGroupPart2Test" --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.InfoCommandTest" --tests "io.velo.command.ManageCommandTest"
   ```
   `Expected: pass (0 failures). If the Step 1 enumeration disagrees with this list, the list wins and this plan is corrected before the commit. If running all 25 is too slow for one commit, state explicitly in the Validation status that three (MGroupTest, SGroupTest, DGroupTest) were run as a deliberate sample and that the full set is deferred to Task 20 — do not claim the guard without running it.`
5. Commit: `test: pin the slot hub hand off counter monotonicity`.

**Exit criteria:** `SlotHubTest` green with the new method; the counter is provably monotonic under concurrency; the 25-file enumeration is recorded; **no production file changed in this task** (`git status --short` shows only the spec).

### Task 8: re-measure the single-slot `SET` / `GET` budget with the prescribed command, and rule D14

**Intent:** produce the measurement the Phase 2 plan prescribed but never ran, and turn D14 from an assumption into a recorded ruling. **No production code changes in this task.**

**Files:**
- Reference: `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:1759` (the prescribed command), `:3244-3257` (the pre-Task-3 baseline), `:3380-3404` (the +7.5 % result and the reverted remedy); `src/jmh/java/io/velo/jmh/BenchmarkBaseCommandSetGet.java:43, 52, 53, 64-105, 118, 125`; `build.gradle:158-169`
- Modify: `docs/plans/2026-12-08-thread-ownership-phase3-plan.md` (append the numbers and the D14 ruling to this plan; the plan is the artifact, not a source file)

**Steps:**
1. Confirm the benchmark and the wiring are as this plan cites:
   ```bash
   rg -n '@BenchmarkMode|SLOT_NUMBER|SLOT_WORKERS|public void set|public void get' src/jmh/java/io/velo/jmh/BenchmarkBaseCommandSetGet.java
   rg -n 'jmh.iterations|jmh.fork|jmh.includes' build.gradle
   ```
   `Expected: Mode.SampleTime, SLOT_NUMBER = 4, SLOT_WORKERS = 1, both benchmark methods, and the three -Pjmh.* properties.`
2. Run the **prescribed** command (this is the first time `-Pjmh.fork=2` is used):
   ```bash
   ./gradlew jmh -Pjmh.includes="BenchmarkBaseCommandSetGet" -Pjmh.iterations=10 -Pjmh.fork=2
   ```
   `Expected: a p0.50 row for both get and set, from 2 forks x 10 iterations. This is a measurement, not a pass/fail gate.`
3. Repeat the run **three** times and record every `p0.50` and mean, so the spread is visible. `Expected: three complete tables.`
4. Rule D14 against the numbers and write the ruling into this plan's Validation status, choosing exactly one of:
   - **(a) accept the deviation** — record `get` p50 and `set` p50 with the measured deltas against the 80.000 / 733.000 baseline, state that the cost is ownership enforcement (three `guard` calls plus `require(...)` on the read path, `phase2_code_review.md` N4), and **delete Task 9**;
   - **(b) fix it** — keep Task 9 and state which of its two halves the numbers justify.
   A ruling is **not** permitted to be "the numbers are noisy" without the three tables attached.
5. Commit: `docs: record the phase 3 single slot set get measurement and the budget ruling`.

**Exit criteria:** three `fork=2` measurement tables are in the plan; D14 is ruled (a) or (b); Task 9 is either kept or explicitly deleted in the plan body.

### Task 9: cache `ShardServices` on `RequestHandler` so `ShardContext.of` allocates nothing — **runs only if D14 rules (b)**

> **DELETED — D14 ruled (a) on 2026-12-16 (see `## Validation status`, Task 8).** This task is not executed. Its text is kept below for traceability only.

**Intent:** remove the per-operation `ShardServices` allocation from `ShardContext.of` and the redundant nested owner checks from the read path, without re-introducing the memo that Phase 2 measured as slower.

**Files:**
- Modify: `src/main/java/io/velo/RequestHandler.java:89-108, 148-167` (add `private final @Nullable ShardServices cachedServices;` built in the constructor **only when** `snowFlake != null && compressStats != null && trainSampleJob != null`, else `null` — no `volatile`, no `OneSlot` invalidation hook needed, **R4-N15**), `src/main/java/io/velo/ShardContext.java:33-48` (`of` reuses `handler.cachedServices` when non-null, and falls back to the exact per-component construction at `:41-46` when any nullable service on `handler` is `null`), `src/main/java/io/velo/ShardStorage.java:233-247` (`get` guards once at entry and delegates to Task 3's `private static` `getCvInternal` / `getValueBytesByCvInternal` — no duplicate guard AND no duplicate slot-mismatch counting, **R4-N11 / R4-N15**)
- Read-only context (NOT modified): `src/main/java/io/velo/persist/OneSlot.java:643-645` (`setRequestHandler` naturally points `slot.getRequestHandler()` to the new handler's `cachedServices`), `:2076-2078` (`setOwner` updates `ShardContext.owner()`, not `services()`)
- Test: `src/test/groovy/io/velo/SlotHubTest.groovy` (add `test shard context of reuses the handler services snapshot`), `src/test/groovy/io/velo/ShardStorageTest.groovy` (add `test get guards once at the entry point`)
- Reference: `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3389-3404` (the reverted memo and why it cannot work); `/tmp/opencode/phase2_code_review.md` N4 (`:255-261`)

**Steps:**
1. Write the failing tests: (a) `test shard context of reuses the handler services snapshot` — assert: (i) two `ShardContext.of(slot, fallback)` calls on a bound slot whose handler has non-null `snowFlake` / `compressStats` / `trainSampleJob` return contexts whose `services()` are the **same instance** (`is`); (ii) replacing `slot.setRequestHandler(handler2)` returns `handler2`'s distinct `services()` instance; (iii) calling `slot.setOwner(owner2)` updates `ctx.owner()` to `owner2` while keeping `ctx.services()` unchanged (**R4-N15**); (iv) a `RequestHandler` constructed with `snowFlake == null` still falls back per-component to `fallback.snowFlake()`; (b) `test get guards once at the entry point` — a foreign-thread `ShardStorage.get` still throws `OwnershipViolationException` with `ShardStorage.get`, a same-thread `get` on an owner-bound slot succeeds, and a cross-slot `get(ctxA, opts, sB, ...)` still increments `ShardStorage.slotMismatchCount()` by **exactly 1** (Task 3 / R4-N11 contract preserved). (`ShardOwner` is `final` at `src/main/java/io/velo/ShardOwner.java:15`, so the guard cannot be counted by subclassing; the observable properties above are the assertions.)
2. Run it:
   ```bash
   ./gradlew :test --tests "io.velo.SlotHubTest" --tests "io.velo.ShardStorageTest"
   ```
   `Expected: fail because ShardContext.of builds a new ShardServices per call (src/main/java/io/velo/ShardContext.java:41-47), so services() are two distinct instances.`
3. Implement: add `final @Nullable ShardServices cachedServices` on `RequestHandler` built in the constructor (`:148-167`) when `snowFlake != null && compressStats != null && trainSampleJob != null` (else `null`, preserving `ShardContext.java:41-46`'s per-component fallback for tests passing `null` `snowFlake`; sound because all five fields are set only in the constructor, with `trainSampleListMaxSize` written only at `:159`). Have `ShardContext.of` reuse `handler.cachedServices` when non-null. Then ensure `ShardStorage.get` (`:233-247`) performs one `guard(ctx, "get")` + one `recordSlotMatch(ctx, s.slot(), "get")` and delegates to Task 3's `private static` `getCvInternal` / `getValueBytesByCvInternal` (neither re-guarding nor double-counting — **R4-N11 / R4-N15**). **Do not** add a per-`BaseCommand` memo — Phase 2 measured it slower (`docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3391-3400`).
4. Re-run the same command. `Expected: pass.`
5. Re-run the affected suites:
   ```bash
   ./gradlew :test --tests "io.velo.BaseCommandTest" --tests "io.velo.ShardStorageTest" --tests "io.velo.SlotHubTest" --tests "io.velo.OwnershipViolationTest" --tests "io.velo.CrossSlotLsnTest" --tests "io.velo.command.SGroupTest" --tests "io.velo.command.MGroupTest"
   ```
   `Expected: pass — OwnershipViolationTest is the guard-weakening gate.`
6. Re-measure with the identical Task 8 command and record both tables. `Expected: get p50 within 1 % of the 80.000 ns/op baseline, or a recorded shortfall.`
7. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.ShardContext 30 50 --src`, `python3 scripts/jacoco_cover.py io.velo.RequestHandler 148 168 --src`, `python3 scripts/jacoco_cover.py io.velo.ShardStorage 233 250 --src`. `Expected: the cache hit, the null-component fallback, and the single-guard get path all covered, and Task 3's single-count slot-mismatch test still green.`
8. Commit: `perf: reuse the handler services snapshot in the shard context`.

**Exit criteria:** `ShardContext.of` allocates no `ShardServices` when the handler's three nullable services are non-null and preserves per-component fallback otherwise; the owner guard is enforced once per `get` without double-counting slot mismatches; `OwnershipViolationTest` green; the re-measured `get` p50 is recorded.

### Task 10: `WriteAttribution`, the `Request` carrier, and the LSN return through all 39 write sites, 6 entry points and 28 `save*` twins

**Intent:** stop every slot worker from writing the client's socket, and give the net worker the information it needs to own the table (design Revision 1 item 2d, Revision 2 item 2, D6/D7/D15/D16/D17). **This is the widest task in the plan** — it is deliberately not split, because a `save*` twin that still returns `void` while `ShardStorage.set` returns `long` compiles and silently drops the LSN.

**The three defects Revision 1 had here, and what replaced them:**
- **R2-N1** — `ShardStorage.remove` `boolean` → `long` breaks `DEL`'s reply and does not compile. Replaced by **D16**: `remove` returns `RemoveResult(boolean removed, long lsn)`; `BaseCommand.remove` keeps `public boolean`; `DGroup`'s cross-slot lambda moves to `ArrayList<RemoveResult>` **and gains a parallel `ArrayList<Short> promiseSlots`** so the aggregation block can name the slot (**R3-N4**).
- **R2-N2** — "four write entry points" omitted `setCv`, `setNumber` and `set`'s big-string branch, so `INCR` / `DECR` / `INCRBYFLOAT` / numeric `SET` / big-string `SET` would silently return `0L`. Replaced by the six-entry-point table in D15 and the full `Files:` below.
- **R2-N3** — `BaseCommand.request` was `null` or stale on every path that runs, so Step 1(a) could not pass. Replaced by **D17**'s set/null/copy table plus a `@TestOnly attachRequestForTest`, and by **D25**'s single, null-safe `recordWrite` helper (**R3-N5**).

**The four defects Revision 2 left here, and what replaced them (Revision 3):**
- **R3-N2** — 5 of the 28 `save*` twins were missing from the change set (`GGroup.java:570`, `HGroup.java:517`, `HGroup.java:524`, `LGroup.java:499`, `PGroup.java:376`), which is exactly the "compiles and silently drops the LSN" failure this task exists to prevent. The full 28-declaration list is in D15 and repeated below.
- **R3-N3** — 7 of `MyRDBVisitorEventListener`'s 10 hand-off lambdas were missing, so `load-rdb`'s `LIST` / `HASH` / `SET` / `ZSET` / hash-member-together writes would have lost their attribution. All ten are listed below.
- **R3-N4 / R3-N5** — D16's prescribed `DGroup.java:341-342` rewrite referenced an out-of-scope `slotWithKeyHash`, and used two undefined helper names. **D16** now carries the compiling form (parallel `promiseSlots` + indexed aggregation) and **D25** names the one helper.
- **R3-N6 / R3-N18** — `BGroup.java:762-763`'s `T` must stay `Reply` (**D26**) and `RGroup.java:1122` is not a lambda at all (**D18**); both are propagation sites, not `ShardFn<T>` hazards.

**Files:**
- Create: `src/main/java/io/velo/WriteAttribution.java` (`public record WriteAttribution(short slot, long lsn)`)
- Create: `src/main/java/io/velo/RemoveResult.java` (`public record RemoveResult(boolean removed, long lsn)`) — **D16**
- Modify: `src/main/java/io/velo/decode/Request.java` — add `short writeSlot`, `long writeLsn`, `@Nullable List<WriteAttribution> extraWrites` plus accessors, and a `@TestOnly` factory for specs; `Request` is a plain class at `:17` and already crosses the slot→net edge
- Modify: `src/main/java/io/velo/BaseCommand.java`
  - **D17 carrier:** add `protected @Nullable Request request;`; **set** it in `resetContext` (`:170-178`) and — **as the LAST statement of** — `init(RequestHandler, Request)` (`:797-803`, i.e. after the delegating `this.init(requestHandler)` at `:798`, **R3-N8**); **null** it in `init(RequestHandler)` (`:429-441`) and in `execute` (`:500-533`); **copy** it in `from(BaseCommand)` (`:400-423`); add `@TestOnly public void attachRequestForTest(@Nullable Request request)`.
  - **D25 — the single attribution helper (R3-N5):** add `protected void recordWrite(short slot, long lsn)` — a **no-op when `request == null`**, and delegating to `Request.recordWrite(short, long)` otherwise. Revision 2's `mergeExtraWrite` name is gone; there is exactly one name.
  - **D22 — `XGroup`:** add `this.request = request;` at `src/main/java/io/velo/command/XGroup.java:82` (after the two hand copies at `:80-81`); **do not** substitute the 2-arg `init` at `:79`.
  - **D16:** `remove` (`:1114-1116`) **keeps `public boolean`** and becomes `var r = ShardStorage.remove(...); recordWrite(slotWithKeyHash.slot(), r.lsn()); return r.removed();`.
  - **The write wrappers — declarations, not call sites (R2-N17, R3-N16).** There are **12** declarations, of which **6 are leaf wrappers** that call `ShardStorage` and record the returned LSN, and **6 are pure delegating overloads** that need no change:

    | Kind | Declarations | `ShardStorage` call |
    |---|---|---|
    | **leaf — change** | `setNumber` `:1016`; `setCv` `:1027`; `set` (5-arg) `:1079`; `putToOneSlot` (4-arg) `:1097`; `remove` `:1114`; `removeDelay` `:1123` | `:1017`, `:1028`, `:1080`, `:1098`, `:1115`, `:1124` |
    | **delegating overload — no change** | `setNumber` `:1007`; `set` `:1038`, `:1046`, `:1055`, `:1067`; `putToOneSlot` `:1089` | none (they forward to a leaf) |

    Revision 2 stated the count as "six", "seven" and "nine" in three places within one task; the numbers above are the reconciled ones. **Only the 6 leaf wrappers gain a `recordWrite(...)` call** (**R4-N16**): the 6 delegating overloads forward parameters down to their leaf and keep returning `void`; the 6 leaf wrappers call `recordWrite(...)` and keep returning **`void`** (5 leaves: `setNumber`, `setCv`, `set`, `putToOneSlot`, `removeDelay`) or **`boolean`** (`remove`).
- Modify: `src/main/java/io/velo/SocketInspector.java` — **add `applyWriteAttributionOnNetWorker(@Nullable ITcpSocket, short, long)` and `applyWriteAttributionOnNetWorker(@Nullable ITcpSocket, short, long, @Nullable Runnable)` here in Task 10 (moved from Task 11 to eliminate the forward reference — R4-N8, D18)**, resolving `VeloUserDataInSocket.netWorkerEventloop` (`:342`, set by `onConnect` at `SocketInspector.java:914-916`) as `subscribe` does at `:556-572`, recording inline when `loop == null || loop.inReactorThread()` and posting `loop.execute(() -> { veloUserData.recordLastLsn(slot, lsn); if (afterAttribution != null) afterAttribution.run(); })` otherwise. (`updateLastSetLsn` stays until Task 11 deletes it.)
- Modify: `src/main/java/io/velo/ShardStorage.java`
  - `:75-81` — delete `updateLastSetLsnIfPresent`; add `private static long headLsnOrZero(@NotNull OneSlot oneSlot)` with **exactly** its condition (`seqBinlog != null && dynConfig != null && dynConfig.isBinlogOn()` → `seqBinlog.headLsn()`, else `0L`).
  - The **six** entry points: `set` (`:402`) → `long`; `setCv` (`:284`) → `long`; `setNumber` (`:324`) → `long`; `putToOneSlot` (`:622`) → `long`; `remove` (`:644`) → `RemoveResult`; `removeDelay` (`:668`) → `long`.
  - The four former `updateLastSetLsnIfPresent` call sites become `return headLsnOrZero(oneSlot)`: `:458` (`set`'s big-string branch, which **bypasses `putToOneSlot`** — `oneSlot.put` at `:457`, `return;` at `:464`), `:632` (`putToOneSlot`), `:656` (`remove`, inside `if (removed)`), `:680` (`removeDelay`).
  - The **bypass branches return `0L`** (today they record nothing): `putToOneSlot` `:624-625`, `remove` `:646-648`, `removeDelay` `:670-673`.
  - The **18 internal recursive calls** thread the return (**R3-N15** — Revision 2 said 15 while enumerating all 18): `setNumber` `:288` (from `setCv`); `putToOneSlot` `:299` (from `setCv`), `:522`, `:550` (from `set`); `set` `:310` (from `setCv`); the 11 `set` calls in `setNumber` at `:331, 337, 341, 348, 352, 356, 363, 367, 371, 375, 381`; and `setNumber` at `:476` / `:484` (each followed by `return;` at `:477` / `:485`). `1 + 3 + 1 + 11 + 2 = 18`.
  - `:19-29` — the class javadoc becomes false after this task ("`SocketInspector.updateLastSetLsn` keeps being called exactly as before, and nothing here returns a binlog LSN"); rewrite it (**R2-N22**).
- Modify — **the 35 non-`BaseCommand` write call sites** (D15 option (a)); `rg -n 'ShardStorage\.(set|putToOneSlot|remove|removeDelay)\(' src/main dyn/src` → **35** in **13** files, plus the **4** `setCv` / `setNumber` sites = **39** in **14**:
  `src/main/java/io/velo/command/HGroup.java:549, 558, 593, 602`; `ZGroup.java:780, 789`; `BGroup.java:668, 670`; `SGroup.java:1258, 1267, 1588`; `DGroup.java:323`; `PGroup.java:407`; `LGroup.java:483, 492`; `MGroup.java:417, 524, 752`; `RGroup.java:800, 962, 964`; `GGroup.java:585, 589, 773`; `IGroup.java:424, 462, 505, 613`; `MyRDBVisitorEventListener.java:96, 140, 172`; **plus `CGroup.java:692` (`setCv`) and `RGroup.java:456` (`setCv`)**.
- Modify — **the 28 `save*` twins** (**R3-N2, R4-N6**; all enumerated declaration-by-declaration in D15's table). Each grows a `long` return that propagates the LSN, **AND every leaf same-slot wrapper calls `recordWrite(slot, lsn)` before returning** (so same-slot callers like `SADD`, `ZADD`, `HSET`, `LPUSH`, `GEOADD`, `PFADD` never drop LSNs):
  - **11 `ShardContext` + `ShardOpts`-taking** (the migrated lambdas call these): `GGroup.java:582`; `HGroup.java:543`, `:590`; `LGroup.java:470`, `:480`; `PGroup.java:380`, `:395`; `SGroup.java:1244`, `:1255`; `ZGroup.java:767`, `:777`.
  - **7 `BaseCommand`-taking statics (leaves `:464, :1238, :761` call `baseCommand.recordWrite(slotWithKeyHash.slot(), lsn)` before returning):** `LGroup.java:457` (→ `:464`), `:464`; `SGroup.java:1219` (→ `:1228`), `:1228` (→ `:1238`), `:1238`; `ZGroup.java:754` (→ `:761`), `:761`.
  - **10 instance wrappers (leaves `GGroup:570`, `HGroup:524` using `BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumber).slot()`, `HGroup:577`, `PGroup:376`, `PGroup:391` call `recordWrite(slot, lsn)` before returning; `LGroup:499`, `SGroup:1270`, `ZGroup:795`, `HGroup:517, 570` delegate to their leaf):** `GGroup.java:570`; `HGroup.java:517`, `:524`, `:570`, `:577`; `LGroup.java:499`; `PGroup.java:376`, `:391`; `SGroup.java:1270`; `ZGroup.java:795`.
  - `SGroup.save()` (`:576`) and `ZGroup.saveRedisZSetToDst` (`:1321`) are **not** twins and are **not** modified here.
- Modify — **ALL cross-slot `SlotHub` write lambdas and `MyRDBVisitorEventListener` + `LGroup.java:1270-1280` (R2-N40, R3-N3, R3-N6, R3-N18, R3-N30, R4-N6, R4-N7, R4-N17; full per-site patterns in D15):**
  - `T` really changes: `src/main/java/io/velo/command/DGroup.java:312, 320-326, 339-346` (`ArrayList<Boolean>` → `ArrayList<RemoveResult>`, plus parallel `ArrayList<Short> promiseSlots` and indexed merge loop, **D16**).
  - `return null;` lambdas rewritten to `return <lsn>;` (`T = Long`): `GGroup.java:772-776, 1058-1067, 1090-1099`; `MGroup.java:408-434` (with parallel `promiseSlots`); `SGroup.java:1586-1593, 1991-2002, 2080-2091, 2173-2184`; `ZGroup.java:1324-1328, 1978-1981, 2946-2949` (**R4-N17**).
  - `MyRDBVisitorEventListener.java:55, 61` (`ArrayList<Promise<Void>>` → `ArrayList<Promise<WriteAttribution>>`), all **10** lambdas (`:95-98`, `:115-119`, `:128-131`, `:139-142`, `:145-149`, `:159-162`, `:170-175`, `:178-182`, `:190-193`, `:200-203` returning `new WriteAttribution(<actualWrittenSlot>, lsn)`), **plus `src/main/java/io/velo/command/LGroup.java:1270-1280`** (merge every `WriteAttribution` via `recordWrite` **before** `asyncReply.complete` at `:1279` — **R4-N6**).
  - Non-`Void` / `SlotHub.post` write lambdas (**R4-N6**): `CGroup.java:685-702` (`final @Nullable Request req = this.request;`, record before `:693`); `IGroup.java:369-532, 596-640` (`IngestSlotResult(short slot, int put, int skip, long maxLsn)`); `MGroup.java:514-539` (`MsetnxSlotResult(short slot, boolean written, long maxLsn)`); `MGroup.java:751-759` (`applyWriteAttributionOnNetWorker(opts.socket(), slot, lsn)`); `PGroup.java:665-692` (`AtomicLong dstLsn`); `RGroup.java:446-491` (`AtomicLong dstLsn`); `SGroup.java:2252-2271` (return `Long` instead of unused `dstRhk`); `LGroup.java:689-732` (`lmpopOneKey` `AtomicLong lsnSink`); `BGroup.java:1422-1434, 1638, 1720-1727, 1756-1769, 1897, 2055, 2137-2144, 2168-2175, 2199-2212, 2240-2253` (`AtomicLong lsnSink` on `pop*Reply` helpers and `.then(...)` chains); and the **4 blocking wake-up `SlotHub.post` paths** (`BGroup.java:1504-1506 → :1555-1558`, `:1788-1790 → :1838-1841`, `:2290-2292 → :2364-2367`, `BlockingZSet.java:403-405 → :441` — save after `tryMarkDelivered()` + `!isDone()`, then `applyWriteAttributionOnNetWorker(one.socket(), slot, lsn, () -> one.asyncReply().complete(reply))`).
- Modify — **`RGroup` move chain & `BlockingList` (D18 / R4-N7):** `RGroup.moveDstCallback` (`:777-802`, drops `Consumer<Reply>`, returns package-private `MoveDstResult(Reply reply, long lsn)`; instance overload `:760-764` calls `recordWrite` before `consumer.accept`), `RGroup.popFromList`/`popFromSource` (`:957-987`, return `PopResult(byte[] memberValueBytes, long lsn)`; same-worker `:924-925` calls `recordWrite`), `RGroup.pushToDestination` (`:1119-1133`, takes `@Nullable Request req`, records `r.lsn()` **before** `asyncReply.complete(r.reply())`; cross-worker `:868-884, 1078-1104` hoist `final @Nullable Request req = this.request;`, record `popped.lsn()` in step 2, pass `req` to step 3), and `BlockingList.java:519-522, 568-571` (call `applyWriteAttributionOnNetWorker(promise.socket(), dstSlot, r.lsn(), () -> promise.asyncReply.complete(r.reply()))`).
- Modify — **`BGroup.storeBitopResult`** (`src/main/java/io/velo/command/BGroup.java:666-673`) and **both** its callers — **same-worker `:714-715` (R4-N6)** and cross-worker `:762-770` (**D26 / R3-N6**): `storeBitopResult` gains an `AtomicLong lsnSink` parameter, keeps returning `Reply`, and records the LSN of **both** the `ShardStorage.set` at `:668` and the previously-discarded `ShardStorage.remove` at `:670`; `:714-715` and `:762-770` both pass `dstLsn` and call `recordWrite(dstS.slot(), dstLsn.get())` **before** returning / completing `asyncReply` at `:769`.
- Modify — **the specs that break by construction:**
  - `src/test/groovy/io/velo/ShardStorageTest.groovy:216-232` (`'test set updates the socket last set lsn'` — its whole premise dies: a slot worker no longer writes the socket, so `getLastLsnBySlot().get(s.slot())` at `:228` becomes `null`. Rewrite it to assert the **returned** LSN from `ShardStorage.set` and that `BaseCommand.set` records it on the attached `Request` via `request.writeLsn()` — **R4-N16**).
  - `src/test/groovy/io/velo/ShardStorageTest.groovy:350-360` (`SGroup.saveRedisSet(...)` at `:357` now returns `long`; `group.remove(s)` at `:355, :359` still returns `boolean`).
  - **`src/test/groovy/io/velo/CrossSlotLsnTest.groovy` — its whole premise is deleted by this task (R3-N12).** The class javadoc at `:8-13` states the contract "A cross-slot write through a `save*` `ShardContext` overload must advance the destination slot's LSN in the requesting client's `VeloUserDataInSocket` — the table `WAIT` iterates. The socket travels inside `ShardOpts`; dropping it silently stops cross-slot writes from counting toward WAIT", and the `then:` block at `:48-54` asserts `userData.lastLsnBySlot[dstS.slot()]` is non-null, `> 0L`, equal to `oneSlot.seqBinlog.headLsn()`, and that the key set is exactly `{dstS.slot()}`. After Task 10 no slot worker writes the socket table, and this spec path has no net worker and no `Request`, so `getLastLsnBySlot()` returns `{}` and `:50-54` fail. **This task rewrites the spec the same way it rewrites `ShardStorageTest:216-232`:**
    - the class javadoc at `:8-13` is rewritten to state the new contract ("the twin must **return** the destination slot's binlog head LSN so the origin worker can attribute it; the client socket still travels inside `ShardOpts`, but no slot worker writes its per-slot table any more");
    - the `when:` block captures the returned value — `def lsn = harness.runOnWorker(dstS.slot() % 2) { … SGroup.saveRedisSet(rhk, dstS, ctx, ShardOpts.of(group), DictMap.instance) }` (`MultiWorkerTestHarness.runOnWorker` returns the closure's value, `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy:137-154`);
    - the `then:` block at `:48-54` becomes `lsn != null` / `lsn > 0L` / `lsn == oneSlot.seqBinlog.headLsn()` / `SocketInspector.createUserDataIfNotSet(sock).getLastLsnBySlot().isEmpty()` (a slot worker no longer writes the table) / `ShardOpts.of(group).socket() == sock` (the socket still travels inside `ShardOpts` — D7 / Bug 96.4).
    The two untyped-receiver private-field reads at `:49, 54` are re-pointed to `getLastLsnBySlot()` here in Task 10 (Task 11 verifies `CrossSlotLsnTest` read-only without re-editing it — **R4-N13**).
  - `src/test/groovy/io/velo/command/BlockingZSetTest.groovy` (**11** `saveRedisZSet` lines) and `src/test/groovy/io/velo/command/GGroupTest.groovy:881` (`saveRedisGeo`) — both gain a `long` return their call sites must tolerate.
  - `src/test/groovy/io/velo/command/BlockingListTest.groovy:303-332` — the Bug 96.4 gate; **D18** keeps it green, and it must be in this task's regression command from here on (**R2-N4**).
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:360, 441, 479` (note `:479`'s "`remove(...)` returns a primitive `long`" is **deviated from** by D16); `src/main/java/io/velo/command/MyRDBVisitorEventListener.java:43` (its javadoc references the deleted `updateLastSetLsn` — update it, **R2-N22**)

**Steps:**
1. Write the failing tests (all in `src/test/groovy/io/velo/ShardStorageTest.groovy` and `src/test/groovy/io/velo/CrossSlotLsnTest.groovy`):
   - **(a) `test a single slot set records the write on the request`** — build a `Request` with the slot/key-hash list for one key, `attachRequestForTest(request)` on the command (D17 — **without this the field is `null` and the test cannot pass, R2-N3**), run `set` on the owner worker, then assert `request.writeSlot() == s.slot()`, `request.writeLsn() == oneSlot.seqBinlog.headLsn()` and `extraWrites() == null` (zero allocation).
   - **(b) `test a bypassed write records nothing`** — with `byPassGetSet` set, `writeLsn() == 0`.
   - **(c) `test a cross slot fan out merges the extra writes`** — two `SlotHub.invoke` lambdas each return a `WriteAttribution` and the origin merges them into `request.extraWrites()`.
   - **(d) `test a save twin propagates the lsn`** — a `SGroup.saveRedisSet(ctx, opts, …)` / `LGroup.saveRedisList(ctx, opts, …)` call inside a cross-slot `invoke` returns a non-zero LSN that reaches `request.extraWrites()`.
   - **(e) `test del counts correctly with the binlog off` (R2-N1)** — a key that exists, `dynConfig.setBinlogOn(false)`, `DEL` returns `1` **and** `RemoveResult.lsn() == 0L`; a key that does not exist returns `0`. With the binlog **on**, `DEL` returns `1` **and** `lsn() > 0L` reaching `request.extraWrites()`. This is the spec that fails if `remove` is naively changed to `long`.
   - **(f) `test every numeric and big string write returns an lsn` (R2-N2)** — `INCR`, `DECR`, `INCRBYFLOAT`, `SET` of a numeric-looking string and `SET` of a big string each produce a non-zero LSN that reaches the request. This is the spec that fails if `setNumber` / `setCv` / `set`'s big-string branch are left `void`.
   - **(g) `test a reused command instance never attributes to a stale request` (R2-N3)** — `resetContext` with request A, then `execute(...)` (which nulls the field), then a write: `request` is `null` and nothing is attributed. Then `init(handler)` (1-arg) after a previous 2-arg init: `request` is `null`.
   - **(h) `test the blocking list move delivery attributes to the waiter socket inline and via net worker hop` (moved from Task 11 per R4-N8, D18 / R4-N7)** — in `SocketInspectorTest.groovy` / `BlockingListTest.groovy`: (i) inline branch (`netWorkerEventloop == null`, `BlockingListTest:303-332`): waiter socket's table holds non-zero LSN for slot 0 and pusher's is empty; (ii) production hop branch (mock socket with a real `netWorkerEventloop` via `SocketInspector.onConnect` or a real `MultiWorkerServerTest` connection): before the net-worker loop drains, the waiter's table is still empty and `afterAttribution` (`asyncReply.complete`) has NOT run yet; after draining that loop, `recordLastLsn` ran strictly **before** `afterAttribution` completed `asyncReply`.
   - **(i) `test same slot save wrappers and cross slot write lambdas record attributions on the request` (R4-N6)** — verify a same-slot `save*` caller (`SADD` / `HSET` / `LPUSH`), a cross-slot `MSET` / `COPY` / `RENAME` / `LMOVE` / `load-rdb`, and `BITOP` (both same-worker `:714-715` and cross-worker `:762-770`) each record a non-zero LSN on the attached `Request` **before** their `AsyncReply` completes.
2. Run them:
   ```bash
   ./gradlew :test --tests "io.velo.ShardStorageTest" --tests "io.velo.CrossSlotLsnTest" --tests "io.velo.SocketInspectorTest"
   ```
   `Expected: fail with MissingPropertyException / MissingMethodException because WriteAttribution, RemoveResult, the Request fields, BaseCommand.request, SocketInspector.applyWriteAttributionOnNetWorker and the long returns do not exist yet — the specs are in io.velo, so Groovy resolves them dynamically and the red is a runtime one, exactly as Phase 2 Task 3 observed.`
3. Implement in this order, so every intermediate compile stays green:
   - `WriteAttribution` + `RemoveResult` + the `Request` fields + `BaseCommand.request` and the whole D17 set/null/copy table — **including the `init(RequestHandler, Request)` ordering rule (assignment last, after `:798`) and D22's `XGroup.java:82` line (NOT a substitution at `:79`)**.
   - **D25's `recordWrite` on both sides** — `Request.recordWrite(short, long)` (first non-zero attribution → `writeSlot` / `writeLsn`; later ones → `extraWrites`) and `BaseCommand.recordWrite(short, long)` (a **no-op when `request == null`**). Every call site records **before** the reply it belongs to completes.
   - **`SocketInspector.applyWriteAttributionOnNetWorker` (3-arg and 4-arg with `@Nullable Runnable afterAttribution` — D18 / R4-N7 / R4-N8)** so Task 10 compiles and passes `BlockingListTest:303-332` standalone with zero forward reference to Task 11.
   - `ShardStorage`'s **six** write entry points return the binlog head LSN (`0L` when nothing was written: bypassed, or binlog off) and **no longer call `SocketInspector.updateLastSetLsn`** (the method itself stays until Task 11 deletes it). Thread the return through all **18** internal recursive calls listed in `Files:`. `remove` returns `RemoveResult` with `lsn` computed only inside `if (removed)`.
   - `BaseCommand`'s **6 leaf** wrappers (`:1016, :1027, :1079, :1097, :1114, :1123`) call `recordWrite(...)` and keep returning `void` / `boolean`; the **6 delegating overloads** (`:1007, :1038, :1046, :1055, :1067, :1089`) are unchanged (**R4-N16**).
   - Every one of the **28** `save*` twins grows a `long` return, **AND every leaf same-slot `save*` wrapper (7 `BaseCommand`-taking statics + 10 instance wrappers) calls `recordWrite(slot, lsn)` before returning** (**R4-N6**). `ShardOpts.socket()` stays (D7).
   - Rewrite **ALL** cross-slot `SlotHub` write lambdas per D15's complete table (**R4-N6 / R4-N7**): `DGroup.java:312, 320-326, 339-346` (`promiseSlots`, **D16**); the `return null;` sites (`GGroup:772-776, 1058-1067, 1090-1099`, `MGroup:408-434`, `SGroup:1586-1593, 1991-2002, 2080-2091, 2173-2184`, `ZGroup:1324-1328, 1978-1981, 2946-2949`); `MyRDBVisitorEventListener.java:55, 61` (`ArrayList<Promise<WriteAttribution>>`, all 10 lambdas) + `LGroup.java:1270-1280`; the non-`Void` / `SlotHub.post` lambdas (`CGroup:685-702`, `IGroup:369-532, 596-640`, `MGroup:514-539, 751-759`, `PGroup:665-692`, `RGroup:446-491`, `SGroup:2252-2271`, `LGroup:689-732`, `BGroup:1422-1434, 1638, 1720-1727, 1756-1769, 1897, 2055, 2137-2144, 2168-2175, 2199-2212, 2240-2253`, and the 4 blocking wake-up `SlotHub.post` paths in `BGroup` / `BlockingZSet`); `BGroup.java:666-673, 714-715, 762-770` (**D26**); and `RGroup.moveDstCallback` / `popFromList` / `popFromSource` / `pushToDestination` + `BlockingList.java:519-522, 568-571` (**D18**).
   - Rewrite `CrossSlotLsnTest` per its `Files:` entry (**R3-N12**).
   - Update `ShardStorage.java:19-29` and `MyRDBVisitorEventListener.java:43` javadoc (**R2-N22**).
   - **Groovy `as ShardFn` sites are unaffected** — verified: none of the ten `dyn/src` closures (`ManageCommand.groovy:618, 705, 1092, 1149`; `ClusterxCommand.groovy:625, 707, 1035, 1486, 1521`; `InfoCommand.groovy:380`) calls a `ShardStorage` write entry point (`rg -n 'ShardStorage' dyn/src` → 0). If one is added, remember Phase 2 Task 11's finding that bare `as ShardFn` erases the return type to `Object` and needs an explicit `as ShardFn<Long>`.
4. Re-run the same command. `Expected: pass.`
5. Run the affected suites:
   ```bash
   ./gradlew :test --tests "io.velo.ShardStorageTest" --tests "io.velo.BaseCommandTest" --tests "io.velo.CrossSlotLsnTest" --tests "io.velo.command.WGroupTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.HGroupTest" --tests "io.velo.command.SGroupTest" --tests "io.velo.command.ZGroupTest" --tests "io.velo.command.ZGroupPart2Test" --tests "io.velo.command.MGroupTest" --tests "io.velo.command.IGroupTest" --tests "io.velo.command.GGroupTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.DGroupTest" --tests "io.velo.command.PGroupTest" --tests "io.velo.command.CGroupTest"
   ```
   `Expected: pass — WGroupTest and SocketInspectorTest are the gates for the LSN path; BlockingListTest (`:303-332`) is the Bug 96.4 gate (green standalone because applyWriteAttributionOnNetWorker is created in this task — R4-N8); BlockingZSetTest and GGroupTest are the save*-return gates; LGroupTest covers MyRDBVisitorEventListener's ten rewritten lambdas and LGroup:1270-1280.`
6. Static gates:
   ```bash
   scripts/test_field_access_check.sh --include-methods
   scripts/slot_hub_capture_check.sh --no-color
   ```
   `Expected: Field issues: 0, Method issues: 0, exit 0; R1: 0, R2: 0, exit 0 — no lambda may start capturing a BaseCommand while its return type changes (Request is not an R1 owner type).`
7. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.ShardStorage 402 470 --src`, `python3 scripts/jacoco_cover.py io.velo.ShardStorage 622 682 --src`, `python3 scripts/jacoco_cover.py io.velo.WriteAttribution 1 20 --src`, `python3 scripts/jacoco_cover.py io.velo.RemoveResult 1 20 --src`, `python3 scripts/jacoco_cover.py io.velo.decode.Request 100 200 --src`, `python3 scripts/jacoco_cover.py io.velo.SocketInspector 80 120 --src`. **The `BaseCommand.request` assignment range is recorded at execution time** — there is no `request` field today, and `BaseCommand.java:165-185` (cited in Revision 1) holds `resetContext`'s javadoc tail plus body (`:165-178`) and the 3-arg constructor's javadoc plus declaration (`:180-185`), not an assignment (**R2-N31**). `Expected: the six return paths, both branches (inline and hop) of applyWriteAttributionOnNetWorker, the new accessors and the D17 set/null/copy sites covered.`
8. Commit: `feat: return the binlog lsn from shard storage and carry it on the request`.

**Exit criteria:** no slot worker calls `SocketInspector.updateLastSetLsn`; all **six** entry points, all **28** `save*` twins (including `recordWrite` on all 17 same-slot wrappers), and all cross-slot `SlotHub` write lambdas propagate their LSN; `DEL`'s count is correct with the binlog off; `extraWrites()` is null for a single-slot write; `BaseCommand.request` is non-null on every production path and null on every path that has no `Request`; **`recordWrite` is a no-op on a null `request` and every call (and every `applyWriteAttributionOnNetWorker` call) precedes its reply's completion**; `XGroup`'s `ShardOpts.big()` is unchanged; `BlockingListTest:303-332` green standalone with zero forward reference to Task 11; `R1: 0`, `R2: 0`; all suites above green.

### Task 11: the net worker applies attributions in one place, on both paths

**Intent:** make the `WAIT` write table net-worker-owned (design Revision 1 item 2b/2c, `:358-359`), so no slot worker writes it.

**Files:**
- Modify: `src/main/java/io/velo/MultiWorkerServer.java:699-714` (`getByteBufPromiseByOtherEventloop`'s `.map`), `:717-732` (`transferAsyncReply(Request, AsyncReply, ITcpSocket)`), `:611-633` (the `isReuseNetWorkerEventloop` branch).
- **Read-only context, NOT modified (R3-N19, R3-N29):** `src/main/java/io/velo/MultiWorkerServer.java:740-749` — the `@VisibleForTesting` annotation is at `:740`, the declaration `public Promise<ByteBuf> transferAsyncReply(Request request, AsyncReply reply, boolean isResp3)` at `:741`, the closing brace at `:749`. **It takes no `ITcpSocket` and never calls `createUserDataIfNotSet`, so `applyAttributions(Request, ITcpSocket)` cannot be called from it.** Revision 2 listed it in `Files:` without saying what changes there, which reads as "the attribution is silently skipped on that path". The ruling: **nothing changes there.** It is a spec-only helper (its callers are the `MultiWorkerServerTest` harness paths, which drive `wait` without a real socket); no production reply reaches it, and no attribution is expected on it. Do not add a socket parameter to it.
- Modify: `src/main/java/io/velo/SocketInspector.java:80-100` — **delete `updateLastSetLsn`** (Task 10 removed its last production caller and already added `applyWriteAttributionOnNetWorker`, **R4-N8**).
- **The `VeloUserDataInSocket` change list is reduced to nothing (R2-N23, D21).** Revision 1 said to make `:72` stop being a `ConcurrentHashMap` and to make `:77-79` "return an immutable snapshot". **`:77-79` already returns `Map.copyOf(lastLsnBySlot)`**, no caller mutates the result, and under D21 the field stays a `ConcurrentHashMap` — so the two reflection assertions at `src/test/groovy/io/velo/VeloUserDataInSocketTest.groovy:125-126` and `src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy:1100-1101` need **no** change and the table's thread-safety is unchanged. `:87-89` (`recordLastLsn` keeps `Math::max`) and `:94-96` (`clearLastLsnBySlot`) are also unchanged.
- **Modify — the specs that break by construction:**
  - `src/test/groovy/io/velo/SocketInspectorTest.groovy:43, 106, 107, 108, 123` — the **5** call sites of the deleted `SocketInspector.updateLastSetLsn`: re-point the 4 non-null sites (`:43, 106, 107, 108`) to `SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, lsn)`, and **re-point `:123` (`null` socket) to `SocketInspector.applyWriteAttributionOnNetWorker(null, (short) 0, 1L)`** (**R4-N9** — `createUserDataIfNotSet(null)` NPEs at `SocketInspector.java:57`, whereas `applyWriteAttributionOnNetWorker` is null-tolerant and preserves `noExceptionThrown()`). `:111`, `:117`, and `:120` already use the public accessors and need no change. **R3-N28:** `:101` is the feature-method name, not a call site.
  - `src/test/groovy/io/velo/command/WGroupTest.groovy` — **all 14 seeding sites** (Revision 1 named one, **R2-N5**): `:159, 180, 193, 207, 229, 246, 256, 258, 272` (inside `'test wait'`) and `:351, 352, 363, 364, 374` (inside `'test wait counts the replicas caught up in every written slot'`). Each becomes `SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(slot, lsn)`.
  - `src/test/groovy/io/velo/VeloUserDataInSocketTest.groovy:30, 38` — `:30` is `def one = new VeloUserDataInSocket()`; `:38` is `one.lastLsnBySlot.isEmpty()` — a dynamic property read of the `private final` field through an untyped receiver, **not** a reflection assertion (the reflection assertions are `:125-126`). `:39` (`one.getLastLsnBySlot() == [:]`) is already correct. Fix `:38` to `one.getLastLsnBySlot().isEmpty()`.
  - **Read-only verification (already migrated in Task 10 — R4-N13):** `src/test/groovy/io/velo/CrossSlotLsnTest.groovy:49, 54` (re-pointed to `getLastLsnBySlot()` in Task 10), `src/test/groovy/io/velo/command/BlockingListTest.groovy:303-332` (Bug 96.4 gate — D18 / Task 10), `src/test/groovy/io/velo/MultiWorkerServerTest.groovy:779`, and `src/test/groovy/io/velo/ShardStorageTest.groovy:228`.
- Test: `src/test/groovy/io/velo/MultiWorkerServerTest.groovy`, `src/test/groovy/io/velo/SocketInspectorTest.groovy`
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:358-359, 185`

**Steps:**
1. Write the failing tests (in `MultiWorkerServerTest.groovy`):
   - **(a)** `test a pipelined cross slot write is recorded by the net worker in completion order with max per slot` — dispatch two writes whose replies complete in the reverse of their pipeline order and assert the table holds the **higher** LSN per slot.
   - **(b)** `test the single worker path records the attribution too` — with `isReuseNetWorkerEventloop = true` (`src/main/java/io/velo/MultiWorkerServer.java:1086`), a write's LSN reaches the table.
   - **(c)** `test an error reply records no attribution` — test **both** an exception (`e != null`) **and** a normal `ErrorReply` returned with `e == null` (e.g. `ErrorReply.WRONG_TYPE` / `ErrorReply.READONLY` / `ErrorReply.FORMAT` taking `case Reply reply` with `e == null`, **R4-N9**) and assert neither writes to the table.
   - **(d)** `test client reply off still records write attribution for subsequent wait` (**R4-N9**) — with `veloUserData.replyMode != ReplyMode.on`, a successful non-error write still records its attribution before returning `ByteBuf.empty()`, preserving both `1797918b` and Redis `c->woff` semantics (`CLIENT REPLY OFF; SET; CLIENT REPLY ON; WAIT`).
2. Run them:
   ```bash
   ./gradlew :test --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.SocketInspectorTest"
   ```
   `Expected: (a), (b), (d) fail because no attribution is applied anywhere — the .map at MultiWorkerServer.java:699-714 and transferAsyncReply at :717-732 only serialise the reply, and the isReuseNetWorkerEventloop branch at :611-633 never applies attributions.`
3. Implement one private `applyAttributions(Request, ITcpSocket)` in `MultiWorkerServer`; it applies `request.writeSlot()/writeLsn()` when `writeLsn != 0` and each `extraWrites` entry, with `Math::max` per slot. Delete `SocketInspector.updateLastSetLsn`. **Do not** change `VeloUserDataInSocket`'s field type or `getLastLsnBySlot()` (**D21**, R2-N23). Re-point the 14 `WGroupTest` seeding sites, the **5** `SocketInspectorTest` call sites (`:43, 106, 107, 108` → `recordLastLsn`; **`:123` → `applyWriteAttributionOnNetWorker(null, (short) 0, 1L)`**), and `VeloUserDataInSocketTest:38`.

   **The exact call position and `ErrorReply` guard (R3-N20, R4-N9).** Redis error replies (`ErrorReply.FORMAT`, `ErrorReply.WRONG_TYPE`, `ErrorReply.READONLY`, etc.) implement `Reply` and travel through `case Reply reply -> cb.accept(reply, null)` (`:691`) / `case Reply reply` (`:630`) with **`e == null`**, reaching `serializeReply(...)`. Checking only `e != null` would falsely attribute failed commands! Furthermore, skipping `applyAttributions` when `veloUserData.replyMode != ReplyMode.on` breaks `CLIENT REPLY OFF; SET; CLIENT REPLY ON; WAIT` relative to `1797918b` and Redis `c->woff`. Therefore, on **all three paths** (`:611-633`, `:699-714`, `:717-732`):

   | Path | Guard before `applyAttributions(request, socket)` | Position relative to `replyMode != on` |
   |---|---|---|
   | `isReuseNetWorkerEventloop` (`:611-633`) | `result instanceof Reply reply && !(reply instanceof ErrorReply)` | **BEFORE** the `veloUserData.replyMode != ReplyMode.on` return at `:618-626` |
   | `getByteBufPromiseByOtherEventloop`'s `.map` (`:699-714`) | `e == null && reply != null && !(reply instanceof ErrorReply)` | **BEFORE** the `veloUserData.replyMode != ReplyMode.on` return at `:701-707` |
   | `transferAsyncReply(Request, AsyncReply, ITcpSocket)` (`:717-732`) | `e == null && r != null && !(r instanceof ErrorReply)` | **BEFORE** the `veloUserData.replyMode != ReplyMode.on` return at `:720-725` |

   Consequences:
   - an exception (`e != null`) OR an `ErrorReply` (`reply instanceof ErrorReply`) records **no** attribution (pinning Step 1(c));
   - a successful write under `CLIENT REPLY OFF` / `SKIP` **still** records its attribution (preserving `1797918b` and Redis `c->woff`, pinning Step 1(d));
   - a successful normal reply records exactly once before `serializeReply(...)`.
4. Re-run the same command. `Expected: pass.`
5. Run the affected suites — **including every spec file the method deletion breaks by construction**:
   ```bash
   ./gradlew :test --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.CrossSlotLsnTest" --tests "io.velo.VeloUserDataInSocketTest" --tests "io.velo.repl.v2.DownstreamRegistryTest" --tests "io.velo.command.WGroupTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.BaseCommandTest" --tests "io.velo.ShardStorageTest"
   ```
   `Expected: pass — the 5 SocketInspectorTest call sites (4 recordLastLsn + :123 applyWriteAttributionOnNetWorker(null, ...)) and the 14 WGroupTest sites pass; CrossSlotLsnTest:49, 54 (already updated in Task 10) and VeloUserDataInSocketTest:38 use the public getLastLsnBySlot(); BlockingListTest:329, 331 still see a non-zero LSN on the waiter socket (D18); and the two reflection assertions at VeloUserDataInSocketTest:125-126 and DownstreamRegistryTest:1100-1101 are UNCHANGED, because the field stays a ConcurrentHashMap.`
6. Static gate:
   ```bash
   scripts/test_field_access_check.sh --include-methods
   ```
   `Expected: Field issues: 0, Method issues: 0, exit 0 — and the Unresolved rx count must not grow, because VeloUserDataInSocketTest:38 is now a typed-receiver public call. Also run rg -n '\.lastLsnBySlot' src/test dyn/test and expect only the two reflection lines VeloUserDataInSocketTest:125-126 and DownstreamRegistryTest:1100-1101.`
7. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.MultiWorkerServer 611 750 --src`. `Expected: all three call sites of applyAttributions, the ErrorReply guard, the CLIENT REPLY OFF path, and the max-merge covered.`
8. Commit: `feat: apply the write attributions on the net worker`.

**Exit criteria:** the table is written only by the net worker — **or by `applyWriteAttributionOnNetWorker`'s inline branch on a socket that has no `netWorkerEventloop` (accepted test-only fallback exercised by `BlockingListTest:329, 331`; production hop exercised in Task 10 Step 1(h))**; attributions are applied iff `e == null && reply != null && !(reply instanceof ErrorReply)`, before `replyMode != on`, on all three paths (`:611-633`, `:699-714`, `:717-732`) (**R4-N9**); `SocketInspector.updateLastSetLsn` is gone; the 3-arg `transferAsyncReply` (`:740-749`) is unchanged (R3-N19); `VeloUserDataInSocket` is unchanged; `BlockingListTest:329, 331` green; `R1: 0`, `R2: 0`.

### Task 12: the net worker clears the `WAIT` write table (`WGroup` keeps its live read, D21 / Q5)

**Intent:** finish net-worker write/clear ownership: `WGroup` stops clearing the `WAIT` table from a slot worker (`:121`, `:158`) and keeps its live `ConcurrentHashMap` read at `:96` (D21 / Q5 — deviation from design `:186`), while the net worker clears the table after a successful `WAIT` reply.

**Files:**
- Modify: `src/main/java/io/velo/command/WGroup.java:121` and `:158` — **delete both `clearLastLsnBySlot()` calls** (`:121` in the `targets.isEmpty()` branch, `:158` in `settle`). **`:96` is NOT changed** — see D21.
- Modify: `src/main/java/io/velo/MultiWorkerServer.java` — clear the table when a `wait` request completes with **`e == null && reply != null && !(reply instanceof ErrorReply)`** (**R4-N9** — guarded identically to `applyAttributions`, before `replyMode != on`), on **all three paths** (`:611-633`, `:699-714`, `:717-732`). The `wait` barrier (`isConnectionStateCommand`, `:751-759`, `"wait".equals(cmd)` at `:758`) guarantees the preceding pipelined writes have already been applied.
- **No `Request.lastLsnBySlotSnapshot` field and no `BaseCommand.request` dependency (D21, R2-N3).** Revision 1 added a snapshot field to `Request` and had `WGroup` read it through `BaseCommand.request` with an **empty-map fallback**. That fallback makes every one of `WGroupTest`'s 14 seeded cases fall into `WGroup.java:97-100` ("no writes → count distinct replicas") and changes every asserted reply in the file — and it cannot be fixed in the spec, because `WGroupTest` drives `wait` through `BaseCommand.execute` (`:500-533`), which has no `Request` and no net worker. **D21 keeps the live read at `:96` and moves only the clears.** This is a deviation from design Revision 1 item 2e (`docs/plans/2026-12-02-thread-ownership-model-design.md:186`); it is recorded as such and the ownership invariant is unchanged (the table is still *written* and *cleared* only by the net worker).
- **Modify — the specs:** `src/test/groovy/io/velo/command/WGroupTest.groovy` (its 14 seeding sites were re-pointed in Task 11; **this task must not change any asserted reply**), and `src/test/groovy/io/velo/SocketInspectorTest.groovy:117` — **the only spec that calls `clearLastLsnBySlot()`** (Revision 1 omitted it from this task's `Files:`, **R2-N5**); it must keep compiling and keep passing, since the method survives.
- Test: `src/test/groovy/io/velo/command/WGroupTest.groovy`, `src/test/groovy/io/velo/MultiWorkerServerTest.groovy`
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:186, 440` (`:186`'s "reads … an immutable `WriteTable` snapshot attached to the request" is **deviated from** by D21; `:440`'s `lastLsnBySlotSnapshot` sketch component is **not** implemented)

**Steps:**
1. Write the failing tests:
   - **(a)** `test the table is cleared only when the wait reply is written` — after a successful `wait` reply is serialised on the net worker, the live table is empty; after a `wait` that returns an `ErrorReply` on argument validation (`data.length != 3`, `WGroup.java:69-71`, which returns `ErrorReply.FORMAT` with `e == null` — **R4-N9**), the table is untouched.
   - **(b)** `test wait still answers from the live table on the spec path` — a `wait` driven through `BaseCommand.execute` with the table seeded via `recordLastLsn` produces **exactly today's reply** (`WGroup.java:97-100` when empty; the intersection count when seeded). This is the spec that fails if anyone re-introduces an empty-map fallback.
   - **(c)** `test a slot worker never clears the table` — after `cmdWait` returns an `AsyncReply` and before the reply is serialised, the table is still populated.
2. Run them:
   ```bash
   ./gradlew :test --tests "io.velo.command.WGroupTest" --tests "io.velo.MultiWorkerServerTest"
   ```
   `Expected: (a) fails because WGroup clears the table itself at :121 and :158, from a slot worker; (b) passes already and must stay passing — it pins the behaviour the D21 deviation preserves; (c) fails for the same reason as (a).`
3. Implement: delete the two `clearLastLsnBySlot()` calls in `WGroup`; add the net-worker clear on all three reply paths (`:611-633`, `:699-714`, `:717-732`), keyed on `"wait".equals(request.cmd())` and guarded by **`e == null && reply != null && !(reply instanceof ErrorReply)`** (**R4-N9** — before the `replyMode != on` early return, matching `applyAttributions`). **Do not** add a snapshot field to `Request` and **do not** change `WGroup.java:96`.
4. Re-run the same command. `Expected: pass.`
5. Run the affected suites:
   ```bash
   ./gradlew :test --tests "io.velo.command.WGroupTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.CrossSlotLsnTest" --tests "io.velo.VeloUserDataInSocketTest" --tests "io.velo.repl.v2.DownstreamRegistryTest" --tests "io.velo.command.BlockingListTest"
   ```
   `Expected: pass — WGroupTest's existing single-slot and multi-slot cases must not move, and its 14 seeding lines (re-pointed in Task 11) must still produce the same replies. BlockingListTest:329, 331 must still see a non-zero LSN on the waiter socket.`
6. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.command.WGroup 90 165 --src` and `python3 scripts/jacoco_cover.py io.velo.MultiWorkerServer 611 760 --src`. `Expected: both former clear sites gone, and all three net-worker clear sites plus the ErrorReply guard covered.`
7. Commit: `feat: hand the wait write table clear to the net worker`.

**Exit criteria:** `WGroup` never clears the table; the net worker owns both the write and the clear (only on non-`ErrorReply` success); `WGroup`'s read at `:96` is unchanged and every `WGroupTest` reply is byte-identical; `SocketInspectorTest:117` still compiles; `BlockingListTest` green.

### Task 13: one coordinator thread for the multi-slot `WAIT` intersection (design Revision 2 item 4b)

**Intent:** make the invariant *"no intersection state is touched from more than one thread"* true, prevent listener leaks when `settle` races remote registration, and stop a foreign thread from cancelling another worker's `LinkedHashMap` listener.

**Files:**
- Modify: `src/main/java/io/velo/command/WGroup.java:125-198` (single coordinator resolution at top of `cmdWait`, coordinator-confined `settled` / `waiters` / `timers`, remote registration hand-back with already-settled immediate cancel, `SlotHub.post` cancellation, guarded timeout arming on `coordinatorLoop`), **`:206-215`** (`timeoutEventloop` is **renamed** to `firstWrittenSlotLoop` — **R4-N10**, replacing the contradictory "deleted" wording)
- Modify: `src/main/java/io/velo/repl/v2/DownstreamRegistry.java:606-629` — **keep `ackListeners` / `closeListeners` and their returned `Cancellable` handles strictly owner-thread-confined** (reconciling R4-N10 with zero contradiction): update the javadoc at `:606-629` to state explicitly that `Cancellable.cancel()` must be invoked on the owning slot worker thread; `WGroup` satisfies this invariant by storing `record SlotWaiter(short slot, DownstreamRegistry.Cancellable handle)` and cancelling every handle via `SlotHub.post(slot, ShardServices.unbound(), ctx -> handle.cancel(), "WGroup.cancelWaitListener")`.
- Test: `src/test/groovy/io/velo/command/WGroupTest.groovy` (add `test the multi slot intersection is evaluated on one coordinator thread`, `test a per slot listener is cancelled on its own worker`, `test late remote registration after settle cancels immediately without leaking`, and `test the wait timeout still fires when the coordinator has no reactor`)
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:487` — **note that `:487`'s own citation is fabricated (R2-N25):** it says the timeout "uses the coordinator's `Reactor.delay` exactly as `WGroup.registerEventDrivenWait` does today (`:141-182`)", and `rg -n 'registerEventDrivenWait' src dyn` returns **no match**. `WGroup`'s real methods are `parseSlots` (`:52-54`), `handle` (`:57-63`), `cmdWait` (`:68-198`), `timeoutEventloop` (`:206-215`, renamed to `firstWrittenSlotLoop`) and `countDistinctReplicas` (`:232-…`). The real precedent for `Reactor.delay` is `WGroup.java:190-195` (`loop.delay(timeoutMillis, settle)`), and `Reactor.getCurrentReactorOrNull()` is real — used at `src/main/java/io/velo/SlotHub.java:108, 135`, `src/main/java/io/velo/BaseCommand.java:1156`, `src/main/java/io/velo/SocketInspector.java:931`, `src/main/java/io/velo/reply/AsyncReply.java:150`, `src/main/java/io/velo/persist/OneSlot.java:684`.

**Steps:**
1. Write the failing tests:
   - **(a)** build two slots on two workers, each with a `DownstreamRegistry`; run `wait 2 2000` on worker 0; ack slot 1's replica from worker 1 and assert that the **intersection evaluation, the `settled` transition, the listener cancellation dispatch and the `AsyncReply` completion all happen on worker 0's thread** (for the deferred path attach `reply.getFuture().whenComplete { … Thread.currentThread().threadId() … }` through public `AsyncReply.getFuture()`; add a minimal `@TestOnly` package-private `WGroup.lastWaitSettleThreadId()` accessor only for the immediate-settle case);
   - **(b)** assert each per-slot listener's `cancel()` runs on **its own** slot worker (leaving `DownstreamRegistry`'s listener maps empty on both slots);
   - **(c) `test late remote registration after settle cancels immediately without leaking` (R4-N10)** — trigger `settle` on slot 0 while slot 1's remote `register` runs after `settle`, and assert slot 1's `DownstreamRegistry` has zero leaked ack/close listeners once slot 1's loop drains;
   - **(d) `test the wait timeout still fires when the coordinator has no reactor` (R3-N21 / R4-N10)** — drive `wait 1 200` through `BaseCommand.execute` (where `Reactor.getCurrentReactorOrNull() == null`) with one seeded written slot that has a bound loop, asserting the reply arrives within ~200 ms with the intersection count and no NPE/hang.
2. Run them:
   ```bash
   ./gradlew :test --tests "io.velo.command.WGroupTest"
   ```
   `Expected: (a) and (b) fail because evaluate (:162-170) and settle (:147-160) run on whichever worker fired the ack, waiters.add(:177, :179) mutates from foreign threads, and settle cancels worker 1's listener from worker 0 while ackListeners/closeListeners are plain LinkedHashMaps (DownstreamRegistry.java:259-260); (c) fails because settle skips any unregistered slot and late register leaks listeners.`
3. Implement the single-coordinator design (**corrected in Revision 4 for R4-N10 — single coordinator resolution, zero off-coordinator mutation, zero listener leak**):

   ```java
   // 1. Resolve coordinatorLoop ONCE at the top of cmdWait (after targets is built):
   final Eventloop currentLoop = Reactor.getCurrentReactorOrNull();
   // On production paths currentLoop is the worker running cmdWait; on BaseCommand.execute spec paths
   // currentLoop is null, so coordinatorLoop falls back to firstWrittenSlotLoop(targets) (renamed from
   // timeoutEventloop at :206-215). When coordinatorLoop is also null (no slot has a loop), everything
   // runs synchronously on the calling thread.
   final Eventloop coordinatorLoop = currentLoop != null ? currentLoop : firstWrittenSlotLoop(targets);

   Consumer<Runnable> runOnCoordinator = task -> {
       if (coordinatorLoop == null || coordinatorLoop.inReactorThread()) {
           task.run();
       } else {
           coordinatorLoop.execute(task);
       }
   };

   // 2. Coordinator-confined state (NO AtomicBoolean / NO CopyOnWriteArrayList):
   final boolean[] settled = {false};
   final var waiters = new ArrayList<SlotWaiter>();       // record SlotWaiter(short slot, DownstreamRegistry.Cancellable handle)
   final var timers = new ArrayList<ScheduledRunnable>();

   BiConsumer<Short, DownstreamRegistry.Cancellable> cancelOnSlot = (slot, handle) ->
           SlotHub.post(slot, ShardServices.unbound(), ctx -> handle.cancel(), "WGroup.cancelWaitListener");

   // 3. settle and evaluate run ONLY on coordinatorLoop (never directly from a foreign worker):
   Runnable settle = () -> {
       if (settled[0]) {
           return;
       }
       settled[0] = true;
       for (var waiter : waiters) {
           cancelOnSlot.accept(waiter.slot(), waiter.handle());
       }
       waiters.clear();
       for (var timer : timers) {
           timer.cancel();
       }
       timers.clear();
       asyncReply.complete(new IntegerReply(caughtUpReplicas.get().size()));
   };

   Runnable evaluate = () -> {
       if (settled[0]) {
           return;
       }
       if (caughtUpReplicas.get().size() < requiredReplicas) {
           return;
       }
       settle.run();
   };

   // 4. Per-target registration: register on target slot worker, hand handles back to coordinatorLoop
   Runnable onAck = () -> runOnCoordinator.accept(evaluate);
   Runnable onClose = () -> runOnCoordinator.accept(settle);
   for (var target : targets) {
       final short slot = target.slot();
       var oneSlot = localPersist.oneSlot(slot);
       var loop = oneSlot.getSlotWorkerEventloop();
       Runnable register = () -> {
           var ackHandle = target.registry().registerAckListener(onAck);
           var closeHandle = target.registry().registerCloseListener(onClose);
           runOnCoordinator.accept(() -> {
               if (settled[0]) {
                   // Already settled before this slot's registration completed — cancel immediately on owning slot
                   cancelOnSlot.accept(slot, ackHandle);
                   cancelOnSlot.accept(slot, closeHandle);
                   return;
               }
               waiters.add(new SlotWaiter(slot, ackHandle));
               waiters.add(new SlotWaiter(slot, closeHandle));
               evaluate.run();
           });
       };
       if (oneSlot.isOwnedByCurrentThread() || loop == null) {
           register.run();
       } else {
           loop.execute(register);
       }
   }

   // 5. Timer arming runs on coordinatorLoop and guards with if (!settled[0]):
   if (timeoutMillis > 0 && coordinatorLoop != null) {
       runOnCoordinator.accept(() -> {
           if (!settled[0]) {
               timers.add(coordinatorLoop.delay(timeoutMillis, settle));
           }
       });
   }
   ```

   `replicasAtOrAbove` stays as is — it is already documented safe from any thread (`src/main/java/io/velo/repl/v2/DownstreamRegistry.java:566-583`). **Ordering with Task 12:** Task 12 removed the `clearLastLsnBySlot()` call at `:158` from `settle`; do not re-introduce it into `settle`.
4. Re-run the same command. `Expected: pass.`
5. Run the affected suites:
   ```bash
   ./gradlew :test --tests "io.velo.command.WGroupTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.repl.v2.DownstreamRegistryTest" --tests "io.velo.CrossSlotLsnTest"
   ```
   `Expected: pass — DownstreamRegistryTest's existing reflection-free specs must not move.`
6. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.command.WGroup 120 220 --src`. `Expected: the coordinator resolution (both non-null and null-reactor fallback), remote registration hand-back including the already-settled cancel branch, post-based cancellation, and guarded timeout arming all covered.`
7. **If any reply value changes** (it should not), run the live Velo-vs-Redis differential from `AGENTS.md` and commit the script + transcripts + diff under `doc/bug_reviews/logs/`.
8. Commit: `fix: evaluate the multi slot wait intersection on one coordinator thread`.

**Exit criteria:** `coordinatorLoop` is resolved once at the top of `cmdWait`; `settled`, `waiters`, `timers`, the intersection, and `AsyncReply` completion are strictly confined to `coordinatorLoop` (or the calling thread when no loop exists); late remote registration after `settle` cancels immediately with zero leaked listeners; every per-slot listener cancellation runs on its owning worker via `SlotHub.post`; `WGroupTest` green.

### Task 14: `TopologyService`, `TopologySnapshot`, `ShardView`, `NodeView`, `TopologyBuilder`

**Intent:** give the control plane a single writer and an immutable published snapshot (design Revision 1 item 4, D2/D3/D4/D19/D24).

**Files:**
- Create: `src/main/java/io/velo/repl/cluster/TopologyService.java`, `src/main/java/io/velo/repl/cluster/TopologySnapshot.java`, `src/main/java/io/velo/repl/cluster/ShardView.java`, `src/main/java/io/velo/repl/cluster/NodeView.java` (**R4-N3**), `src/main/java/io/velo/repl/cluster/TopologyBuilder.java`
- Modify: `src/main/java/io/velo/repl/cluster/MultiShard.java:105-123` (`reset`), **`:193-213`** (`refreshAllShards`), **`:223-239`** (`updateClusterVersion`), `:268-288` (`saveMeta`), `:93-97` + `:125-145` (the constructor path and `addMySelfIfNeed`):
  - **Deadlock-free synchronous delegation (D24 / R4-N1):** keep `public … throws IOException` on the four mutation methods, **drop `synchronized` from those four mutation signatures** so no thread ever holds `MultiShard`'s monitor while waiting on `topology-writer`, snapshot `shards` under a brief `synchronized` helper before calling `TopologyService.applyOnWriterThread(...)`, and never mutate `this.shards` / `volatile clusterMyEpoch` / `volatile clusterCurrentEpoch` before persist succeeds (commit on success via a brief, non-blocking `synchronized` `syncFromWriter(...)` write-back — strict lock order `topology-writer → MultiShard monitor`). On `IOException`, neither `TopologySnapshot` nor `MultiShard`'s fields are mutated, and `applyOnWriterThread` rethrows `IOException` synchronously — keeping `MultiShardTest.groovy:195` (`saveThrew`, epochs unchanged, `nodes.json` unchanged, concurrent readers safe) 100% green without exposing rolled-back epochs!
  - **No Task 14 deadlock on `initSlotsAgainAfterMultiShardLoadedOrChanged` (R4-N1):** in Task 14, `applyOnWriterThread(...)` performs build → persist → publish → `syncFromWriter` ONLY, and `MultiShard.saveMeta(boolean)` calls `localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged()` on the **calling thread** *after* `applyOnWriterThread` returns (holding no lock; Task 18 moves the fan-out onto `topology-writer` after Task 15 moves `firstOneSlot()` onto lock-free `TopologySnapshot`).
  - **Add `@TestOnly public void syncSnapshotForTest()` (R4-N4)** — copies `shards` + epochs under `MultiShard`'s monitor, releases the monitor, and publishes a new `TopologySnapshot` on `TopologyService` without writing `nodes.json` (used by Tasks 15 and 17 for in-memory test mutations).
  - **Implement `AutoCloseable` (`public void close()`) (R4-N14)** — shuts down `topologyService`'s executor cleanly.
- Modify: `src/main/java/io/velo/persist/LocalPersist.java:435` (`initSlots` — close any prior non-null `this.multiShard` before overwriting), `:778` (`getMultiShard` — expose `getTopologyService()`), `:800-810` (`cleanUp` — close `multiShard` if non-null), `:816-818` (`resetForTest` — close `multiShard` when `multiShard != null` **before** setting `multiShard = null` at `:818`), and `src/main/java/io/velo/MultiWorkerServer.java:1252-1282` (`onStop` — shut down `topologyService` **BEFORE** `localPersist.cleanUpAsync().get(30, TimeUnit.SECONDS)` at `:1281` so no in-flight fan-out races slot cleanup, **R4-N14**).
- Modify — **close standalone `new MultiShard(...)` test instances in `cleanup:` blocks (R4-N14):** `src/test/groovy/io/velo/repl/cluster/MultiShardTest.groovy:42, 75, 143, 201, 206`; `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:314, 407, 445, 481, 544, 601`; `dyn/test/io/velo/command/ClusterxCommandTest.groovy:2065`; `dyn/test/io/velo/command/ManageCommandTest.groovy:1193`.
- **Test: `src/test/groovy/io/velo/repl/cluster/TopologyServiceTest.groovy` (new) — this file must be created in Step 1 before Step 2's command runs (R2-N35).**
- **Read-only context in Task 14 (exact split in D19 / R4-N4):** the 4 `Shard`-identity assertions at `MultiShardTest.groovy:25, 26, 27, 67` and `MultiShardTest`'s persisted specs stay unchanged across the entire plan. (In-memory direct-mutation specs in `MultiWorkerServerTest`, `LocalPersistTest`, `ClusterxCommandTest` add `syncSnapshotForTest()` in Tasks 15 and 17; the 32 migration-flag spec lines migrate in Task 17.)
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:375, 443-449` — **note that `:448-449`'s sketch already carries the `MigrationState migration` component, which Task 14 must NOT implement (Task 16 owns it)**; additions to `:448-449` (`mySelf`, dual epochs `clusterMyEpoch`/`clusterCurrentEpoch`, `ShardView.slotRanges()`/`nodes()`, `NodeView`, and `firstToClientSlot()`/`lastToClientSlot()`/`nextToClientSlot(int)`) are recorded in D19 and Task 20's doc sync.

**Steps:**
1. **Create `src/test/groovy/io/velo/repl/cluster/TopologyServiceTest.groovy` first** (it does not exist — R2-N35), then write the failing tests in it: (a) `test apply persists before it publishes` — a mutation whose persist throws `IOException` leaves `current()` at the previous version/epochs, `MultiShard`'s epochs untouched (never transiently exposed rolled-back), and `nodes.json` unchanged; (b) `test concurrent apply and readers see a monotonic version and never a partial mutation` — 1 000 `apply` calls against 16 reader threads, asserting no exception and a monotonic `version`; (c) `test a reader never blocks on the writer` — slow the writer's persist and assert a `current()` read returns immediately; (d) `test snapshot first last next client slot helpers match multi shard` (**R4-N1 / R4-N3**) — verify `firstToClientSlot()`, `lastToClientSlot()`, `nextToClientSlot(int)`, `ShardView.slotRanges()` defensive copies, `NodeView` fields, and both epochs (`clusterMyEpoch` / `clusterCurrentEpoch`).
2. Run them:
   ```bash
   ./gradlew :test --tests "io.velo.repl.cluster.TopologyServiceTest" --tests "io.velo.repl.cluster.MultiShardTest"
   ```
   `Expected: fail to resolve io.velo.repl.cluster.TopologyService — a MissingPropertyException / compile red on the new spec, not a "No tests found for given includes" filter error.`
3. Implement. `TopologyService` holds `AtomicReference<TopologySnapshot>` + a daemon single-thread `topology-writer` executor (owning canonical `List<Shard>` and epochs); `apply(UnaryOperator<TopologyBuilder>)` = build → **persist on the writer** → `snapshot.set(next)` → `syncFromWriter` → fan out (Task 18 owns the fan-out; until then `apply` publishes and returns — no forward reference), and `applyOnWriterThread(...)` is the synchronous wrapper **D24** adds for `MultiShard`'s four `throws IOException` methods. `TopologyService` is constructed by `MultiShard`'s constructor (`:93-97`, before `loadMeta()` at `:95`), exposed as `MultiShard.getTopologyService()`, and reached from `LocalPersist.getTopologyService()` (**D2**).
   - **Declared signatures (R3-N13, R4-N3 — no `MigrationState` yet; Task 16 adds it):**

     ```java
     public record NodeView(String nodeId, String host, int port, boolean isMaster,
                            boolean isMySelf, @Nullable String followNodeId, int slaveIndex) {}

     public record ShardView(int shardIndex, List<SlotRange> slotRanges, List<NodeView> nodes) {
         // defensive copies of SlotRange (begin/end) and List.copyOf(nodes)
         public boolean contains(int toClientSlot) { ... }
         public @Nullable String masterHost() { ... }
         public int masterPort() { ... }
         public @Nullable NodeView mySelfNode() { ... }
     }

     public record TopologySnapshot(long version, int clusterMyEpoch, int clusterCurrentEpoch,
                                    List<ShardView> shards, ShardView[] slotToShard,
                                    @Nullable ShardView mySelf) {
         public @Nullable Integer firstToClientSlot() { ... }
         public @Nullable Integer lastToClientSlot() { ... }
         public @Nullable Integer nextToClientSlot(int toClientSlot) { ... }
     }
     ```

     `slotToShard` is sized `MultiShard.TO_CLIENT_SLOT_NUMBER` (`src/main/java/io/velo/repl/cluster/MultiShard.java:26`, D3). `ShardView` and `NodeView` hold **no** reference to a live `Shard` or `Node` and are built by `TopologyBuilder` from the writer-owned canonical `Shard` list at publish time.
   - `MultiShard`'s four mutation methods (`reset`, `refreshAllShards`, `updateClusterVersion`, `saveMeta`) are **NOT `synchronized`** across `applyOnWriterThread(...)` (**R4-N1 / D24**); `MultiShard`'s `Shard`-returning readers (`getShardBySlot` `:74`, `mySelfShard` `:152`, `firstToClientSlot` `:295`, `lastToClientSlot` `:316`, `nextToClientSlot` `:338`) keep `synchronized` for legacy control-plane/spec callers.
   - **Shutdown lifecycle (R4-N14):** shut down `topologyService` in `MultiWorkerServer.onStop()` **before** `localPersist.cleanUpAsync()` (`:1281`); in `LocalPersist.resetForTest()` (when `multiShard != null`, **before** `:818` sets `multiShard = null`); in `LocalPersist.cleanUp()` (`:800-810`); before overwriting any prior `this.multiShard` in `LocalPersist.initSlots()` (`:435`); and via `MultiShard.close()` in the standalone test `cleanup:` blocks listed in `Files:`. **There is no `MultiWorkerServer.resetForTest()`** — do not add one (**R2-N36**).
4. Re-run the same command. `Expected: pass.`
5. Run the affected suites:
   ```bash
   ./gradlew :test --tests "io.velo.repl.cluster.TopologyServiceTest" --tests "io.velo.repl.cluster.MultiShardTest" --tests "io.velo.repl.cluster.ShardTest" --tests "io.velo.repl.cluster.NodeTest" --tests "io.velo.repl.cluster.TmpForJsonTest" --tests "io.velo.persist.LocalPersistTest"
   ```
   `Expected: pass — MultiShardTest:195 stays green (including with clusterEnabled=true, zero deadlock), and the four identity assertions at :25, :26, :27, :67 are UNCHANGED (D19).`
6. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.repl.cluster.TopologyService 1 160 --src`, `python3 scripts/jacoco_cover.py io.velo.repl.cluster.TopologySnapshot 1 100 --src`, `python3 scripts/jacoco_cover.py io.velo.repl.cluster.ShardView 1 80 --src`, `python3 scripts/jacoco_cover.py io.velo.repl.cluster.NodeView 1 30 --src`. `Expected: apply's persist/publish/syncFromWriter phases, close(), and every snapshot/ShardView/NodeView accessor covered.`
7. Commit: `feat: add the topology service and its immutable snapshot`.

**Exit criteria:** mutations are serialised on one writer thread; persist precedes publish and `syncFromWriter`; no monitor is held across `applyOnWriterThread` (zero deadlock); a reader is lock-free; `nodes.json` is byte-compatible; `topology-writer` shuts down cleanly before `cleanUpAsync()` and in `resetForTest()` / `close()`; the 4 `Shard`-identity assertions stay unchanged; no Groovy caller has changed yet.

### Task 15: `checkClusterSlot` and all five `LocalPersist` topology readers take the snapshot (Bug 97.2)

**Intent:** remove the `MultiShard` monitor from the request hot path (`checkClusterSlot`) **and** from all five `LocalPersist` topology readers — closing both the Phase 3 exit criterion "no monitor on `checkClusterSlot`" and all 5 missed `firstOneSlot` / `lastOneSlot` / `nextOneSlot` monitor callers (**R4-N1**), so Task 18's `firstOneSlot()` on `topology-writer` is also 100% lock-free.

**Files:**
- Modify: `src/main/java/io/velo/MultiWorkerServer.java:376-426` (`checkClusterSlot` reads `topology.current()` once; `:383` and `:397` stop calling `mySelfShard()` / `getShardBySlot()`; **both `:402` (`expectRequestShard != mySelfShard`) AND `:407` (`expectRequestShard != movedToShard`)** compare `shardIndex()` (**R4-N3**); `:421` `movedToShard.master()` becomes `movedToShard.masterHost()` / `movedToShard.masterPort()`).
- Modify: `src/main/java/io/velo/persist/LocalPersist.java` — **all five `MultiShard` monitor readers (R4-N1, R4-N3):**
  - `:459-472` (`localAssignedInnerSlots` — read `snapshot.mySelf().slotRanges()` instead of `multiShard.mySelfShard()`)
  - `:483-492` (`isInnerSlotOwnedByMySelfShard` — read `snapshot.mySelf().slotRanges()` instead of `multiShard.mySelfShard()`)
  - **`:685-697` (`firstOneSlot()` — read `snapshot.firstToClientSlot()` instead of `multiShard.firstToClientSlot()` `:295`)**
  - **`:704-711` (`lastOneSlot()` — read `snapshot.lastToClientSlot()` instead of `multiShard.lastToClientSlot()` `:316`)**
  - **`:719-733` (`nextOneSlot(short)` — read `snapshot.nextToClientSlot(...)` instead of `multiShard.nextToClientSlot(...)` `:338`)**
  Moving these last three onto `TopologySnapshot` eliminates every `MultiShard` monitor acquisition from `KeyLoader.java:793, 798` (`SCAN`), `OneSlot.java:1491, 3047`, `AGroup.java:308, 508`, `InfoCommand.groovy:172`, and `ManageCommand.groovy:609`.
- Modify — **in-memory direct-mutation specs calling `multiShard.syncSnapshotForTest()` (R4-N4):**
  - `src/test/groovy/io/velo/MultiWorkerServerTest.groovy:1727-1754` (call `multiShard.syncSnapshotForTest()` after `:1733`) and `:1826-1856` (call `multiShard.syncSnapshotForTest()` after `:1832`)
  - `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:136, 143` (call `localPersist.multiShard.syncSnapshotForTest()` after `:136` and after `:143`)
- Read-only context: `src/main/java/io/velo/repl/cluster/MultiShard.java:74, 152, 295, 316, 338` — the `synchronized` readers stay for legacy Groovy callers (until Task 17) and `MultiShardTest`, but neither `checkClusterSlot` nor `LocalPersist` reaches them any longer.
- Test: `src/test/groovy/io/velo/MultiWorkerServerTest.groovy`, `src/test/groovy/io/velo/persist/LocalPersistTest.groovy`, `src/test/groovy/io/velo/repl/cluster/TopologyServiceTest.groovy`
- Reference: `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:133-180, 684`

**Steps:**
1. Write the failing tests: (a) `test check cluster slot never blocks on the topology writer` — hold the writer inside a slow persist and assert `checkClusterSlot` returns within a bounded time from another thread; (b) `test check cluster slot answers from a one step stale snapshot` — publish version N+1, then assert a reader either sees N or N+1 but never a half-applied range; (c) `test first last next one slot read from topology snapshot without blocking` (**R4-N1**) — hold the writer inside a slow persist and assert `firstOneSlot()` / `lastOneSlot()` / `nextOneSlot()` return immediately from `TopologySnapshot`.
2. Run them:
   ```bash
   ./gradlew :test --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.repl.cluster.TopologyServiceTest"
   ```
   `Expected: (a) and (c) fail because checkClusterSlot (:383, :397) and firstOneSlot/lastOneSlot/nextOneSlot (:695, :709, :728) still call synchronized MultiShard readers.`
3. Implement: `checkClusterSlot` reads `LocalPersist.getInstance().getTopologyService().current()` **once** and resolves `slotToShard[toClientSlot]` plus `snapshot.mySelf()` from that one snapshot. Both `expectRequestShard != mySelfShard` (`:402`) **and `expectRequestShard != movedToShard` (`:407`, R4-N3)** compare `shardIndex()`, and `mySelf == null` keeps today's `ErrorReply.CLUSTER_SLOT_NOT_SET` at `:384-386`. Migrate all five `LocalPersist` readers (`localAssignedInnerSlots` `:459-472` and `isInnerSlotOwnedByMySelfShard` `:483-492` using `mySelf.slotRanges()`; `firstOneSlot` `:685-697`, `lastOneSlot` `:704-711`, `nextOneSlot` `:719-733` using `snapshot.firstToClientSlot()` / `lastToClientSlot()` / `nextToClientSlot(...)`). Update the in-memory direct-mutation specs in `MultiWorkerServerTest:1733, 1832` and `LocalPersistTest:136, 143` to call `syncSnapshotForTest()` (**R4-N4**). One snapshot per request, never one per key (Checklist 10).
4. Re-run the same command. `Expected: pass.`
5. Run the affected suites:
   ```bash
   ./gradlew :test --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.repl.cluster.TopologyServiceTest" --tests "io.velo.repl.cluster.MultiShardTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest" --tests "io.velo.command.AGroupTest" --tests "io.velo.command.InfoCommandTest"
   ```
   `Expected: pass — the 4 Shard-identity assertions at MultiShardTest.groovy:25, 26, 27, 67 are unchanged (D19); MultiWorkerServerTest:1727-1754, 1826-1856 and LocalPersistTest:136, 143 pass with syncSnapshotForTest().`
6. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.MultiWorkerServer 376 426 --src` and `python3 scripts/jacoco_cover.py io.velo.persist.LocalPersist 459 495 --src` and `python3 scripts/jacoco_cover.py io.velo.persist.LocalPersist 685 735 --src`. `Expected: every branch of checkClusterSlot and all five LocalPersist snapshot readers covered.`
7. Commit: `perf: read the cluster topology from the snapshot on the request path`.

**Exit criteria:** `checkClusterSlot` and all five `LocalPersist` topology readers (`localAssignedInnerSlots`, `isInnerSlotOwnedByMySelfShard`, `firstOneSlot`, `lastOneSlot`, `nextOneSlot`) take no monitor; `MultiShard`'s `synchronized` readers remain only for legacy Groovy callers (until Task 17) and `MultiShardTest`.

### Task 16: `MigrationState` and `TopologyService.updateMigration` (D5)

**Intent:** separate the transient migration flags from the persisted topology, on the same writer thread (design Revision 2 item 4a).

**Files:**
- Create: `src/main/java/io/velo/repl/cluster/MigrationState.java`
- Modify: `src/main/java/io/velo/repl/cluster/TopologyService.java` (add `CompletableFuture<TopologySnapshot> updateMigration(UnaryOperator<MigrationState>)` — publish only, **no** `nodes.json` write), `src/main/java/io/velo/repl/cluster/TopologySnapshot.java` (the `migration` component)
- **Read-only context — the 37 migration-flag sites `MigrationState` must be able to represent (R2-N6).** Revision 1 named only the 6 writers. The full set at `1797918b` is `dyn/src/io/velo/command/ClusterxCommand.groovy:525, 527, 528, 530, 531, 541, 543, 553, 555, 556, 570, 571, 580, 595, 601, 633, 691, 692, 755, 756, 757, 758, 759, 762, 763, 764, 1399, 1400, 1405, 1406` and `dyn/src/io/velo/command/ManageCommand.groovy:599, 600, 601, 616, 683, 689, 702`. **`:755-764` is a four-field read-modify-write** (`exportMigratingSlot`, `migratingToHost`, `migratingToPort`, plus the idempotent-retry comparison) that `updateMigration(UnaryOperator<MigrationState>)` must reproduce **atomically** — a `UnaryOperator` that reads `current().migration()` and writes a new record is exactly the right shape, but the executor must confirm no site reads a flag outside the operator. **These sites are migrated in Task 17, not here; this task only makes the state representable.**
- Test: `src/test/groovy/io/velo/repl/cluster/TopologyServiceTest.groovy` (created by Task 14)
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:446, 486` (`:486` cites `ManageCommand.groovy:610-613, 695`, which are **stale**: the real sites are `:614-618` and `:696-705`; the design's own numbers shifted)

**Steps:**
1. Write the failing test **in the `TopologyServiceTest.groovy` that Task 14 created** (R2-N35 — the file must exist before the command below runs): `test update migration publishes without writing nodes json` — call `updateMigration`, assert `current().migration()` reflects the change while `nodes.json`'s bytes and mtime are unchanged, and that `apply(...)` still writes. Add `test update migration reproduces the four field read modify write atomically` — the `:755-764` shape: two concurrent `updateMigration` calls setting `exportMigratingSlot` + `migratingToHost` + `migratingToPort` must leave exactly one of them applied, never a mix.
2. Run it:
   ```bash
   ./gradlew :test --tests "io.velo.repl.cluster.TopologyServiceTest"
   ```
   `Expected: fail to resolve MigrationState / updateMigration — a MissingPropertyException / compile red on the spec, not a "No tests found for given includes" filter error.`
3. Implement `MigrationState` as an immutable record carrying the per-shard `importMigratingSlot` / `exportMigratingSlot` / `migratingToHost` / `migratingToPort` values (`src/main/java/io/velo/repl/cluster/Shard.java:120, 121, 129, 131` — Revision 1's `:120-121, 129, 131` is right), keyed by shard index so a `UnaryOperator` can address one shard, and `updateMigration` publishing on the writer thread with no persist.
4. Re-run the same command. `Expected: pass.`
5. JaCoCo: `python3 scripts/jacoco_cover.py io.velo.repl.cluster.TopologyService <updateMigration range> --src` — **the exact range is recorded at execution time**, as Revision 1 already said. `Expected: the publish-only path and the atomic four-field operator covered.`
6. Commit: `feat: add the transient migration state to the topology snapshot`.

**Exit criteria:** `updateMigration` never touches `nodes.json`; `apply` is still the only persisting path; the four-field read-modify-write is atomic; `Shard`'s plain `int` flags are untouched until Task 17 migrates their writers.

### Task 17: migrate the Groovy topology mutation sites to `TopologyService` (Bug 97.3)

**Intent:** move every topology mutation off the calling worker onto the writer thread, and take the `MultiShard` monitor out of the mutation path.

**Files:**
- Modify: `dyn/src/io/velo/command/ClusterxCommand.groovy`
  - **The 12 `MultiShard` mutation call sites in 9 methods** — `addslots` (`:279`, `:296`), `failover` (`:338`), `flushslots` (`:386`), `replicate` (`:976`), `reset` (`:1018`, `:1053`), `saveconfig` (`:1069`), `setnodeid` (`:1106`), `setnodes` (`:1241`, `:1265`), `setslot` (`:1410`). Plus the re-init **helper call** `ensureLocalShardSlotsInitialized(mySelfShard)` at `:1217` (declaration `:1280-1290`).
  - **The 5 `@CompileStatic` signature updates in `ClusterxCommand.groovy` (R4-N5 — `AsyncReply` implements `CommandResult`, NOT `Reply`):**
    - `addslots` (`:212`): `private Reply` → `private CommandResult`
    - `flushslots` (`:355`): `private Reply` → `private CommandResult`
    - `saveconfig` (`:1063`): `Reply` → `CommandResult`
    - `setnodeid` (`:1078`): `Reply` → `CommandResult`
    - `setslot`'s `mutateMetadata` (`:1385`): `Closure<Reply>` → `Closure<CompletableFuture<Reply>>`, chained into `asyncReply.complete(...)` via `.whenComplete(...)` at `:1425` and `:1493`
  - **The private-`shards` property access (R2-N6)** — the **write** at **`:1099`** (`multiShard.shards << new Shard(nodes: [node])`, inside **`setnodeid()`** `:1078-1109`) and the 10 reads at `:283, 507, 721, 845, 860, 887, 929, 1322, 1543, 1607`. Every one must go through `TopologyService` / `TopologySnapshot` / `TopologyBuilder` (`ShardView` + `NodeView`); **`:1099` is a production mutation of a private field that bypasses every `synchronized` delegate, and it is the single most important site in this task.**
  - **The 11 `mySelfShard()` readers in `ClusterxCommand.groovy` (of the 14 total — the other 3 are in `ManageCommand.groovy`, R4-N17)** — `:262, 317, 365, 540, 681, 815, 840, 941, 1015, 1090, 1350`.
  - **The 10 epoch reads at 5 ranges** — `:537-538` (the `cluster info` reply, reading `snapshot.clusterCurrentEpoch()` / `snapshot.clusterMyEpoch()`), `:1199-1200`, `:1317-1318`, `:1393-1394`, `:1446-1447` (the stale-epoch guards that read inside the `apply` operator).
  - **The 30 migration-flag sites** — `:525, 527, 528, 530, 531, 541, 543, 553, 555, 556, 570, 571, 580, 595, 601, 633, 691, 692, 755-764, 1399, 1400, 1405, 1406`, including the four-field RMW at `:755-764`.
  - `setslot` (`:1385-1493`): `mutateMetadata` at `:1385`, `updateClusterVersion` at `:1410`, `applyCutover` at `:1422`, the two `SlotHub.invoke` hops at `:1429` and `:1509`.
- Modify: `dyn/src/io/velo/command/ManageCommand.groovy` — **6th `@CompileStatic` signature update (`migrateFrom` at `:573`: `Reply` → `CommandResult`, R4-N5)**; the 3 transient-flag **writers** `:616, 689, 702` → `updateMigration`; the 4 flag **readers** `:599, 600, 601, 683`; the 3 `mySelfShard()` readers `:597, 615, 682`.
- Modify — **specs updated by construction (R4-N4, R4-N5):**
  - **In-memory direct-mutation specs calling `multiShard.syncSnapshotForTest()` (R4-N4):** `dyn/test/io/velo/command/ClusterxCommandTest.groovy:208-219` (after `:211` and after `:219`), `:812-825` (after `:814` and after `:820`), `:894-898` (after `:894`).
  - **32 migration-flag spec lines migrating to `TopologyService.current().migration()` / `updateMigration(...)` (R4-N4):** `dyn/test/io/velo/command/ClusterxCommandTest.groovy:380, 381, 389, 390, 391, 417, 418, 426, 427, 437, 446, 447, 498, 499, 567, 568, 569, 576, 582, 589, 649, 657, 666, 674, 709, 716` (26 lines) and `dyn/test/io/velo/command/ManageCommandTest.groovy:1011, 1096, 1105, 1150, 1163, 1166` (6 lines).
  - **Synchronous `OK` assertions updated to unwrap `AsyncReply` via `.future.get(5, TimeUnit.SECONDS)` (R4-N5, matching `ClusterxCommandTest.groovy:957-961`):** `dyn/test/io/velo/command/ClusterxCommandTest.groovy:172, 177, 198, 233, 809, 842, 848, 890, 897` (awaiting before the immediate `shards` reads at `:891, :898`, plus any other sync `addslots`/`delslots`/`flushslots`/`saveconfig`/`setnodeid`/`reset` calls) and `dyn/test/io/velo/command/ManageCommandTest.groovy:1010, 1032, 1046, 1053, 1094, 1169` (note `:1094` must await `migrateFrom()` before checking `:1096`).
- Test: `dyn/test/io/velo/command/ClusterxCommandTest.groovy`, `dyn/test/io/velo/command/ManageCommandTest.groovy`, `src/test/groovy/io/velo/repl/cluster/MultiShardTest.groovy`
- Reference: `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:230-270, 743, 508` (all three anchors are HEAD-resident — the file is 1149 lines at `1797918b`; **do not** cite `:1196` or `:1386`, which exist only in the uncommitted working tree, **R2-N11**)

**Steps:**
1. Write the failing tests:
   - **(a)** `test a topology mutation is serialised on the writer thread` — drive `clusterx setnodeid` / `clusterx addslots` from two workers concurrently and assert no `ConcurrentModificationException` and a monotonic `version`.
   - **(b)** `test setslot commits the metadata only after the local cutover` — pin the existing ordering (`applyCutover` then `mutateMetadata`, `dyn/src/io/velo/command/ClusterxCommand.groovy:1425, 1493`).
   - **(c)** `test migrate from sets the import flag through update migration and writes no nodes json`.
   - **(d)** `test setnodeid adds a shard through the topology service` (**R2-N6, R4-N17** — `:1099` is inside `setnodeid()`, `:1078-1109`) — the `:1099` `multiShard.shards << new Shard(nodes: [node])` path must go through `apply(...)`, so two concurrent `setnodeid` calls never lose a shard and never throw `ConcurrentModificationException`.
   - **(e)** `test a stale epoch guard reads inside the apply operator` (**R2-N6**) — the `:1199-1200` / `:1317-1318` / `:1393-1394` / `:1446-1447` guards must re-read the epoch **inside** the operator, so two concurrent `setslot`s cannot both pass a stale-version check.
   - **(f)** `test the four field export migration read modify write is atomic` (**R2-N6**) — the `:755-764` shape, driven concurrently.
2. Run them:
   ```bash
   ./gradlew :test --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest"
   ```
   `Expected: (a) fails because ClusterxCommand mutates Shard / Node beans directly with no lock (Bug 97.2 CONFIRMED, doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:508) and calls multiShard.saveMeta() from the calling worker; (c) fails because ManageCommand.groovy:616 writes Shard.importMigratingSlot directly; (d) fails because :1099 appends to the private shards list from the calling worker; (e) and (f) fail because the epoch guards and the four-field RMW read and write outside any serialisation point.`
3. Migrate every site listed in `Files:` to `TopologyService.apply(...)` (persisting mutations) or `updateMigration(...)` (the transient flags), returning an `AsyncReply` chained on the returned future — **never** `join()` on a slot worker (design Revision 1 item 4, `:312`).
   - **Update all 6 `@CompileStatic` return types (R4-N5):** `ClusterxCommand.addslots` (`:212`), `flushslots` (`:355`), `saveconfig` (`:1063`), `setnodeid` (`:1078`), `ManageCommand.migrateFrom` (`:573`) from `Reply` → `CommandResult`, and `setslot`'s `mutateMetadata` (`:1385`) from `Closure<Reply>` → `Closure<CompletableFuture<Reply>>` chained into `asyncReply.complete(...)` at `:1425, :1493`.
   - **Explicit `RoleController` ordering split (R4-N5 — do NOT invert `setnodes`!):**
     - `failover` (`:338 → :343`), `replicate` (`:976 → :981`), `reset` (`:1018 → :1022`): chain `RoleController.promoteToMaster` / `demoteToSlave` **AFTER** `apply(...)` succeeds (preserving today's order).
     - **`setnodes` (`:1235 → :1241`, `:1259 → :1265`):** keep `RoleController.promoteToMaster` / `demoteToSlave` **BEFORE** `apply(...)` (inside the `RoleController` callback's `else` branch, chain `apply(...)` and complete `asyncReply` on its future), preserving `ClusterxCommandTest.groovy:948-963` so a failed role transition never mutates topology!
   - Hoist `servicesSnapshot()` / `localPersist` outside every hand-off closure exactly as the current code does (`:1371`, `:1377`, `:1508`), so `R1` stays 0.
   - **The `mySelfShard()` and epoch readers:** migrate all 14 `mySelfShard()` readers (11 in `ClusterxCommand.groovy`, 3 in `ManageCommand.groovy`), all 10 `.shards` reads, and all 10 epoch reads onto `TopologySnapshot` / `ShardView` / `NodeView` (reading `clusterMyEpoch()` / `clusterCurrentEpoch()` / `slotRanges()` / `nodes()`). **If any reader must keep the live `Shard` for a reason the executor can state, record it as a deviation in the Validation status** — do not leave it silent (**R2-N6**).
   - **Migrate the specs listed in `Files:` (R4-N4, R4-N5):** add `multiShard.syncSnapshotForTest()` for the in-memory direct mutations (`ClusterxCommandTest:208-219, 812-825, 894-898`), migrate the 32 migration-flag spec lines to `TopologyService.current().migration()` / `updateMigration(...)`, and unwrap `AsyncReply` via `.future.get(5, TimeUnit.SECONDS)` on the ~15 synchronous `OK` assertions in `ClusterxCommandTest` and `ManageCommandTest`.
   - **The `as ShardFn` sites are unaffected** — the ten Groovy closures (`ManageCommand.groovy:618, 705, 1092, 1149`; `ClusterxCommand.groovy:625, 707, 1035, 1486, 1521`; `InfoCommand.groovy:380`) call no `ShardStorage` write.
4. Re-run the same command. `Expected: pass.`
5. Run the affected suites:
   ```bash
   ./gradlew :test --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest" --tests "io.velo.repl.cluster.MultiShardTest" --tests "io.velo.repl.cluster.TopologyServiceTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.persist.LocalPersistTest"
   ```
   `Expected: pass — including both two-bound-worker specs (dyn/test/io/velo/command/ClusterxCommandTest.groovy:2374, dyn/test/io/velo/command/ManageCommandTest.groovy:1235) and ClusterxCommandTest.groovy:948-963 (setnodes role-transition failure leaves topology unchanged).`
6. Static gates:
   ```bash
   scripts/test_field_access_check.sh --include-methods
   scripts/slot_hub_capture_check.sh --no-color
   ```
   `Expected: Field issues: 0, Method issues: 0, exit 0; R1: 0, R2: 0, poisoned methods: 0, exit 0.`
7. Commit: `refactor: route the groovy topology mutations through the topology service`.

**Exit criteria:** no Groovy site mutates `Shard` / `Node` / `MultiShard.shards` directly (including the private-field write at `ClusterxCommand.groovy:1099`); every mutation runs on the writer thread; all 6 `@CompileStatic` signatures compile cleanly; `setnodes` keeps `RoleController` before `apply` (`ClusterxCommandTest:948-963` green) while `failover`/`replicate`/`reset` chain `RoleController` after `apply`; every epoch guard and the four-field RMW read inside the serialisation point; the 32 migration-flag spec lines and ~15 synchronous `OK` spec assertions are migrated; the 4 `Shard`-identity assertions at `MultiShardTest:25, 26, 27, 67` stay unchanged (D19); both static gates clean.

### Task 18: slot re-initialisation fans out through `SlotHub.invokeAllFuture` (Bug 97.3)

**Intent:** stop touching foreign slots' `DynConfig` and metrics from the calling thread, and move the re-initialisation fan-out onto `topology-writer` after snapshot publication.

**Files:**
- Modify: `src/main/java/io/velo/persist/LocalPersist.java:517-532` (`initSlotsAgainAfterMultiShardLoadedOrChanged`; the first-slot block is `:522-531`, the `throws IOException` declaration is `:517` — genuinely needed because `:528` calls `DynConfig.update`, `DynConfig.java:474-485`, **R4-N2**)
- Modify: `src/main/java/io/velo/repl/cluster/TopologyService.java` (chain `localPersist.initSlotsAgainAfterMultiShardLoadedOrChangedAsync()` after publish), `src/main/java/io/velo/repl/cluster/MultiShard.java:286-287` (remove the direct `localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged()` call from `saveMeta(boolean)` now that `TopologyService` owns the fan-out)
- Modify: `dyn/src/io/velo/command/ClusterxCommand.groovy:1280-1290` (`ensureLocalShardSlotsInitialized`; `ensureOneSlotInitialized(innerSlot)` at `:1287`, `initSlotsAgainAfterMultiShardLoadedOrChanged()` at `:1289`)
- **The `MultiShard` constructor path and the `throws IOException` chain (R2-N24, R4-N2).** `initSlotsAgainAfterMultiShardLoadedOrChanged` has 3 callers — `src/main/java/io/velo/persist/LocalPersist.java:448`, `src/main/java/io/velo/repl/cluster/MultiShard.java:287`, `dyn/src/io/velo/command/ClusterxCommand.groovy:1289`. `LocalPersist.java:528` calls `firstOneSlot.getDynConfig().update(entry.getKey(), entry.getValue())` (`src/main/java/io/velo/persist/DynConfig.java:474-485`, atomic file write at `:479`), which genuinely declares `throws IOException` (**R4-N2**). Therefore: `initSlotsAgainAfterMultiShardLoadedOrChanged()` keeps `throws IOException` (for synchronous init-time `LocalPersist.java:448`), `applyFirstSlotDynConfig(@Nullable OneSlot first)` declares `throws IOException`, and `initSlotsAgainAfterMultiShardLoadedOrChangedAsync()` returns `CompletableFuture<Void>` (in `slots.isEmpty()`, `first` is provably `null`, returning `CompletableFuture.completedFuture(null)`; inside `SlotHub.invokeAllFuture`, `ShardFn.apply` declares `throws Exception`, propagating any `DynConfig.update` `IOException` as a failed future). Because Task 15 already moved `LocalPersist.firstOneSlot()` onto lock-free `TopologySnapshot`, calling `firstOneSlot()` on `topology-writer` before the fan-out takes **zero** monitors and cannot deadlock (**R4-N1**).
- **The working precedent for the target shape:** `src/main/java/io/velo/persist/LocalPersist.java:858` (`cleanUpAsync` → `SlotHub.invokeAllFuture(initializedSlotNumbers(), ShardServices.unbound(), ctx -> { ctx.slot().cleanUp(); return null; })`), with its own explanatory comment at `:855-857`.
- Test: `src/test/groovy/io/velo/persist/LocalPersistTest.groovy`, `src/test/groovy/io/velo/repl/cluster/TopologyServiceTest.groovy` (created by Task 14), `dyn/test/io/velo/command/ClusterxCommandTest.groovy`
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:177, 223, 375`

**Steps:**
1. Write the failing tests:
   - **(a)** `test the slot reinitialisation runs on each slot owner` — after a topology change, assert every slot's `clearGlobalMetricsCollect` / `addGlobalMetricsCollect` / `DynConfig.update` ran on that slot's owner thread.
   - **(b)** `test a topology change does not block a net worker while slots reinitialise`.
   - **(c) `test the first slot dyn config is skipped when first one slot is null` (rewritten in Revision 3, R3-N9 / R3-N23; R2-N9)** — set `ConfForGlobal.clusterEnabled = true`, clear `multiShard.mySelfShard().multiSlotRange.list` (and call `multiShard.syncSnapshotForTest()`), assert `localPersist.firstOneSlot() == null` (exactly the `src/test/groovy/io/velo/command/FGroupTest.groovy:284, 302` precondition, **with every slot still initialised**), snapshot every initialised slot's `DynConfig` values, run the re-initialisation, then assert: (i) the returned future completes without throwing; (ii) **every** initialised slot's `clearGlobalMetricsCollect()` ran on **its own owner thread**; (iii) **no** slot's `DynConfig` value changed (today's behaviour is preserved — there is no target); (iv) `applyFirstSlotDynConfig(null)` returns without throwing. Under Q6 option (a) — the provisional ruling — this asserts the skip; if the human rules Q6 (b) or (c), this spec is rewritten to name the target slot.
   - **(d) Folded into (a) and into a static gate (R3-N22):**
     ```bash
     rg -n 'firstOneSlot\(\)|firstToClientSlot\(\)|mySelfShard\(\)' src/main/java/io/velo/persist/LocalPersist.java
     ```
     `Expected: no hit appears lexically inside a SlotHub.invoke / invokeAll / post / invokeAllFuture lambda in LocalPersist.java. firstOneSlot() is called exactly once in initSlotsAgainAfterMultiShardLoadedOrChangedAsync, before the fan-out, on the caller thread, and reads lock-free TopologySnapshot (Task 15).`
   - **(e)** `test the init time caller still works with no bound event loop` — `LocalPersist.java:448` path.
2. Run them:
   ```bash
   ./gradlew :test --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.repl.cluster.TopologyServiceTest" --tests "io.velo.command.FGroupTest"
   ```
   `Expected: (a) fails because initSlotsAgainAfterMultiShardLoadedOrChanged iterates initializedOneSlots() and mutates every slot's DynConfig from the calling thread (LocalPersist.java:518-531), including slots it does not own; (c) fails because initSlotsAgainAfterMultiShardLoadedOrChangedAsync / applyFirstSlotDynConfig do not exist yet, so assertion (ii) cannot hold; (e) passes already and must stay passing.`
3. Implement per **D20** — the compiling shape is written out there in full (**reconciled in Revision 4 for R4-N2 and R4-N13**). In summary:
   - Resolve `firstOneSlot()` **once, lock-free from `TopologySnapshot`, on the calling (writer) thread, before the fan-out**, computing `firstSlot = first == null ? NO_FIRST_SLOT : first.slot()`.
   - When `initializedSlotNumbers().isEmpty()`, `first` is provably `null` (D20's invariant), so return `CompletableFuture.completedFuture(null)` immediately (skipping `applyFirstSlotDynConfig` — no target slot and no checked `IOException` escape).
   - Otherwise fan out via `SlotHub.invokeAllFuture(slots, ShardServices.unbound(), ctx -> { ctx.slot().clearGlobalMetricsCollect(); if (ctx.slot().slot() == firstSlot) { applyFirstSlotDynConfig(ctx.slot()); } return null; }).thenApply(r -> null)`. When `first == null` with non-empty `slots`, `firstSlot == NO_FIRST_SLOT`, so `applyFirstSlotDynConfig` is skipped (preserving today's `LocalPersist.java:523` behaviour per D23 / Q6(a)).
   - Declare `private void applyFirstSlotDynConfig(@Nullable OneSlot first) throws IOException` (null-tolerant; `DynConfig.update` at `DynConfig.java:474` genuinely declares `throws IOException`, and `ShardFn.apply` declares `throws Exception` so calling it inside the `SlotHub.invokeAllFuture` lambda compiles cleanly and propagates any `IOException` as a failed `CompletableFuture`). Keep `throws IOException` on synchronous `initSlotsAgainAfterMultiShardLoadedOrChanged()` (`LocalPersist.java:517`, used by `LocalPersist.java:448`).
   - `TopologyService.apply` chains `initSlotsAgainAfterMultiShardLoadedOrChangedAsync()` after publication, `MultiShard.saveMeta(boolean)` drops its direct `:286-287` call, and `ClusterxCommand.ensureLocalShardSlotsInitialized` (`:1289`) uses the same async path.
4. Re-run the same command. `Expected: pass.`
5. Run the affected suites:
   ```bash
   ./gradlew :test --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.repl.cluster.TopologyServiceTest" --tests "io.velo.repl.cluster.MultiShardTest" --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.FGroupTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.persist.OneSlotTest" --tests "io.velo.SlotHubTest"
   ```
   `Expected: pass — including LocalPersistTest's init-time path (the no-event-loop branch) and FGroupTest's firstOneSlot() == null pins at :284, :302. MultiWorkerServerTest is included because it asserts ConfForGlobal.initDynConfigItems at :1463 and :1896-1927 (Revision 1 omitted both FGroupTest and MultiWorkerServerTest, R2-N9).`
6. Static gate + JaCoCo:
   ```bash
   rg -n 'firstOneSlot\(\)|firstToClientSlot\(\)|mySelfShard\(\)' src/main/java/io/velo/persist/LocalPersist.java
   python3 scripts/jacoco_cover.py io.velo.persist.LocalPersist 510 555 --src
   ```
   `Expected: the rg shows no call lexically inside a SlotHub lambda — firstOneSlot() is resolved once, lock-free from TopologySnapshot, on the caller thread before the fan-out; the JaCoCo run covers the fan-out body, the slots.isEmpty() short-circuit, the first == null skip (firstSlot == NO_FIRST_SLOT), and applyFirstSlotDynConfig.`
7. Commit: `fix: run the slot reinitialisation on each slot owner`.

**Exit criteria:** no off-owner slot mutation on a topology change; **no `MultiShard` monitor is taken during re-initialisation** (`firstOneSlot()` reads `TopologySnapshot`); when `firstOneSlot()` is `null` or `initializedSlotNumbers()` is empty, `applyFirstSlotDynConfig` is safely skipped without NPE (preserving `LocalPersist.java:523` per D23 / Q6(a)), while every initialised slot's `clearGlobalMetricsCollect()` still runs on its own owner thread; `FGroupTest` and `MultiWorkerServerTest` green; `R1: 0`, `R2: 0`.

### Task 20 (final): regression, static checks, doc sync, and plan commit

**Files:**
- Modify: `docs/plans/2026-12-08-thread-ownership-phase3-plan.md` (append `## Validation status (<date>)`)
- Modify: `doc/design/11_multithreading_design.md` — **the real line ranges, read at `1797918b` (R2-N10).** Revision 1 told the executor to re-derive them with `rg -n 'saveMeta|MultiShard|lastLsnBySlot|checkClusterSlot' doc/design/11_multithreading_design.md`, which returns **zero hits** — the file has no control-plane paragraph and no `WAIT`-write-table paragraph, so Step 4's gate was vacuously true and could never fail. What the file actually contains that this task must touch:
  - `:195-200` — "When adding new shared state, prefer one of these explicit patterns": `:197` (keep it owned by a worker and use eventloop handoff), `:198` (publish immutable snapshots with `volatile` or atomic references), `:199` (use concurrent collections/atomic counters for true shared accounting), `:200` (avoid exposing mutable live collections across worker boundaries). **Add two bullets here** naming `TopologyService` / `TopologySnapshot` and the net-worker-owned `WAIT` table as the two instances of `:198` and `:197` this plan introduces.
  - `:259-267` — `### Pipeline Barriers`, whose `:263-264` already says `wait` is a barrier "since the per-slot `WAIT` table has to be snapshotted after the writes of the preceding pipelined commands (`isConnectionStateCommand`, `MultiWorkerServer.java:751-759`)". **Amend `:263-264` in the same step and then append the net-worker-ownership sentence (R3-N31).** D21 keeps a **live** read at `WGroup.java:96` and moves only the clears, so appending "the table is written and cleared only by the net worker; `WGroup` reads it but never clears it" without amending `:263-264` leaves the doc asserting both a snapshot and a live read. The amend replaces "has to be snapshotted after the writes of the preceding pipelined commands" with "has to be fully applied by the net worker before `wait` runs, after the writes of the preceding pipelined commands", keeping the rest of the sentence and the `isConnectionStateCommand` / `MultiWorkerServer.java:751-759` citation unchanged.
  - `:316-332` — `## Invariants For New Multithreaded Code`: `:326` (do not close slot-owned resources from a non-owner thread), `:328` (do not publish mutable shared collections to net/slot workers), `:332` (prefer existing eventloop handoff helpers). **Add two invariants here**: control-plane mutations run on a single `topology-writer` and are persisted before publication; the multi-slot `WAIT` intersection is evaluated on one coordinator thread.
- Reference: `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3354-3416` (the Phase 2 final-verification shape)

**Steps:**
1. Run the enumerated regression set:
   ```bash
   ./gradlew :test --tests "io.velo.BaseCommandTest" --tests "io.velo.RequestHandlerTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.persist.OneSlotTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.ShardOwnerTest" --tests "io.velo.OwnershipViolationTest" --tests "io.velo.SlotHubTest" --tests "io.velo.ShardStorageTest" --tests "io.velo.SlotHubCaptureCheckTest" --tests "io.velo.CrossSlotLsnTest" --tests "io.velo.CompressStatsTest" --tests "io.velo.TrainSampleJobTest" --tests "io.velo.SnowFlakeTest" --tests "io.velo.DictTest" --tests "io.velo.DictMapTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.CompressedValueTest" --tests "io.velo.type.RedisHHTest" --tests "io.velo.metric.SimpleGaugeTest" --tests "io.velo.repl.cluster.MultiShardTest" --tests "io.velo.repl.cluster.TopologyServiceTest" --tests "io.velo.repl.cluster.ShardTest" --tests "io.velo.repl.cluster.NodeTest" --tests "io.velo.repl.v2.DownstreamRegistryTest" --tests "io.velo.VeloUserDataInSocketTest" --tests "io.velo.tools.TestFieldAccessCheckTest" --tests "io.velo.command.AGroupTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest" --tests "io.velo.command.CGroupTest" --tests "io.velo.command.DGroupTest" --tests "io.velo.command.EGroupTest" --tests "io.velo.command.FGroupTest" --tests "io.velo.command.GGroupTest" --tests "io.velo.command.HGroupTest" --tests "io.velo.command.IGroupTest" --tests "io.velo.command.KGroupTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.MGroupTest" --tests "io.velo.command.PGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.RGroupMoveChainThreadTest" --tests "io.velo.command.SGroupTest" --tests "io.velo.command.ZGroupTest" --tests "io.velo.command.ZGroupPart2Test" --tests "io.velo.command.WGroupTest" --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest" --tests "io.velo.command.InfoCommandTest" --tests "io.velo.command.CommandCommandTest"
   ```
   `Expected: pass (0 failures, 0 errors). Any failure is a Phase 3 regression and must be fixed in the task that caused it, not batched here.`
2. Run the static checks:
   ```bash
   scripts/test_field_access_check.sh --include-methods
   scripts/slot_hub_capture_check.sh --no-color
   rg -n 'updateLastSetLsn|clearLastLsnBySlot|getLastLsnBySlot|applyWriteAttributionOnNetWorker' src/main dyn/src
   rg -n '\.lastLsnBySlot' src/test dyn/test
   rg -n 'ShardStorage\.(set|setCv|setNumber|putToOneSlot|remove|removeDelay)\(' src/main dyn/src | wc -l
   ```
   `Expected: Field issues: 0, Method issues: 0, exit 0; R1: 0, R2: 0, poisoned methods: 0, non-converged methods: 0, exit 0; the first rg shows updateLastSetLsn gone, clearLastLsnBySlot reachable only from the net-worker side (MultiWorkerServer), getLastLsnBySlot still read by WGroup.java:96 (D21), and applyWriteAttributionOnNetWorker present (D18); the second rg shows ONLY the two reflection lines VeloUserDataInSocketTest.groovy:125-126 and DownstreamRegistryTest.groovy:1100-1101 — any other hit is an untyped-receiver private-field bypass (Checklist 23); the third rg shows 39 (35 + the 4 setCv/setNumber sites).`
3. Sync `doc/design/11_multithreading_design.md` at the **real** anchors listed in `Files:`: add the two pattern bullets after `:195-200`; **amend `:263-264`** and append the net-worker-ownership sentence to the `### Pipeline Barriers` section at `:259-267`; and add the two invariants to `## Invariants For New Multithreaded Code` at `:316-332`. **Record the D1 ruling (Phase 2b is a separate plan), the D11 / D12 rulings, the D14 ruling, the D16 / D21 / D23 human rulings (Q4 / Q5 / Q6), and the two design deviations D16 and D21** — the design doc is where a future reader will look for why `remove` returns `RemoveResult`, why `WGroup` still reads the live table, and why `TopologySnapshot` carries a `mySelf` component the design's `:448-449` sketch does not.
4. **Verify the doc sync with a gate that can fail (R2-N10).** Revision 1's gate was `rg -n 'saveMeta|MultiShard|checkClusterSlot|lastLsnBySlot' doc/design/11_multithreading_design.md` with "no hit that still describes the pre-Phase-3 behaviour" — **vacuous**, because that `rg` returns zero hits before *and* after. Replace it with an assertion on the new sentences:
   ```bash
   rg -n 'topology-writer|TopologySnapshot|TopologyService' doc/design/11_multithreading_design.md
   rg -n 'net-worker-owned|net worker owns' doc/design/11_multithreading_design.md
   rg -n 'coordinator thread' doc/design/11_multithreading_design.md
   ```
   `Expected: each rg returns at least one hit — the new sentences are present. An empty result is a FAILURE of this step, not a pass. Additionally assert the file length grew: wc -l doc/design/11_multithreading_design.md must be > 338 (its length at 1797918b).`
5. Append the validation status: per-task commit hashes (Tasks 1–18 incl. Task 4b, plus Task 20 final), the suite result, both static-check results, the Task 8 / Task 9 JMH tables, the Task 6 unresolved-receiver count, the Task 3 pinned mismatch count **with its site list**, the Task 7 25-file `handoffCount` enumeration, the D1 / D11 / D12 / D14 rulings, the **D16 – D26** rulings (**R4-N13**), and every deviation (Stage 3 requires deviations to be written back before committing). **Two deviations from the design must be recorded explicitly:** D16 (`remove` returns `RemoveResult`, not design `:479`'s primitive `long`) and D21 (`WGroup` reads the live table, not design `:186`'s request-attached snapshot).
6. Commit:
   ```bash
   git add docs/plans/2026-12-08-thread-ownership-phase3-plan.md doc/design/11_multithreading_design.md
   git commit -m "docs: add thread ownership phase 3 plan with validation status"
   git status --short
   ```
   `Expected: only the intended files; the pre-existing untracked tree entries stay untracked.`

**Exit criteria (plan-level):** all 20 tasks committed (**Tasks 1–18 incl. Task 4b, plus Task 20 final** — no Task 19, **R4-N13**); the regression set green; `Field issues: 0` / `Method issues: 0`; `R1: 0` / `R2: 0` / `poisoned: 0`; `checkClusterSlot` and all five `LocalPersist` topology readers take no monitor; the `WAIT` write table is net-worker-owned; the multi-slot intersection runs on one coordinator thread; Bug 97.2 and 97.3 are closed; the `get` p50 budget is either met or a recorded, ruled deviation; `doc/design/11_multithreading_design.md` matches the code.

---

## Review Checklist

Invariants the reviewer checks the implementation wording against:

1. **No forward references.** Every task compiles and goes green alone. In particular: Task 10 creates `SocketInspector.applyWriteAttributionOnNetWorker` (**R4-N8**) so Task 10 compiles and passes `BlockingListTest:303-332` standalone; Task 14 does **not** reference `SlotHub.invokeAllFuture` (Task 18 owns the fan-out); Task 15 does not reference `MigrationState` (Task 16); Task 16's `updateMigration` is created before Task 17's Groovy callers; Task 9 does not reference `WriteAttribution` (Task 10); Task 12 does not reference a coordinator (Task 13).
2. **Every `file:line` anchor in this plan was read at `1797918b`**, and the anchors are re-verified at execution time because Tasks 1–13 shift line numbers inside `ShardStorage.java`, `BaseCommand.java`, `WGroup.java`, `MultiWorkerServer.java` and `DownstreamRegistry.java`. The re-verification command for each task is `sed -n '<start>,<end>p' <file>` before editing. **Baseline note:** at `1797918b` the only tracked file that differs from the working tree and is cited by this plan is `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md` (1149 lines at HEAD, 1439 in the tree, one `@@ -1149,0 +1150,290 @@` hunk). Every `src/`, `dyn/`, `scripts/`, `build.gradle`, `doc/design/` and `docs/plans/` anchor in this plan is valid in **both**.
3. `ShardStorage`'s owner guard is `var o = ctx.owner(); if (o != null) { o.check("ShardStorage.<name>"); }` (`src/main/java/io/velo/ShardStorage.java:41-46`) and stays null-tolerant (Phase 2 Checklist 5); Task 1 only **adds** guards, Task 2 only **moves** `require` calls, Task 3 only **adds** a recorder. After Task 1 the `guard` set is **11** entry points, which is exactly Task 3's instrumented set (D10).
4. `ShardOpts.socket()` (`src/main/java/io/velo/ShardOpts.java:28`) survives Phase 3 (D7): only the LSN-recording use disappears. **Bug 96.4's waiter-socket attribution must stay green in every task from 10 onwards, and D18 is the mechanism that makes that possible** — `src/test/groovy/io/velo/command/BlockingListTest.groovy:303-332` (assertions at `:329, 330, 331, 332`) is in Task 10's and Task 11's `Files:` and in every regression command from Task 10 onwards.
5. **`R1` and `R2` stay 0 for the whole plan.** No task adds a `SlotHub` call site that captures a `BaseCommand` or a `RequestHandler`; Task 17's Groovy closures hoist `servicesSnapshot()` / `localPersist` outside the lambda exactly as `dyn/src/io/velo/command/ClusterxCommand.groovy:1371, 1377, 1508` do today. Task 4b's `MGroup.java:687` / `:696` change removes a redundant `servicesSnapshot()` from a hand-off argument, so it must be re-checked by the ratchet.
6. No lock, `synchronized`, or new `volatile` field is added to `SnowFlake`, `TrainSampleJob`, `CompressStats` or any `OneSlot` hot path. The only monitors that change are `MultiShard`'s, and only in the direction of *fewer* (Tasks 15, 17, 18). **Precise statement of what holds a monitor today (R3-N11):** the 0-arg `saveMeta()` (`src/main/java/io/velo/repl/cluster/MultiShard.java:268`) is `public synchronized`; `saveMeta(boolean)` (`:272`) is `private void` and **not** `synchronized`, so it holds a monitor only when reached through `saveMeta()` (`:269`), `reset` (`:105`), `refreshAllShards` (`:193`) or `updateClusterVersion` (`:223`). On the **constructor** path (`:96` → `addMySelfIfNeed` `:125` → `saveMeta(bumpMyEpoch)` `:143`) **no monitor is held at all** during the `nodes.json` write and the slot re-initialisation — so Task 18's "take the re-initialisation out of the `MultiShard` monitor" does not describe that path, and the monitor count on that path is already zero.
7. `nodes.json`'s JSON shape and `TmpForJson` are unchanged; `TopologyService` writes the same bytes `MultiShard.saveMeta` writes today.
8. **`TopologyService.apply` persists before it publishes**, and an `IOException` means no publication, no mutation of `MultiShard`'s legacy `shards`/`clusterMyEpoch`/`clusterCurrentEpoch` (eliminating rolled-back epoch exposure — **R4-N1**), and a failed future / rethrown `IOException`. **And (R3-N10 / R4-N1 / D24):** `MultiShard`'s four mutation methods (`reset` `:105-123`, `refreshAllShards` `:193-213`, `updateClusterVersion` `:223-239`, `saveMeta` `:268-288`, plus constructor `:96 → :143`) **keep `throws IOException`**, **drop `synchronized` from their signatures so no thread ever holds `MultiShard`'s monitor across `applyOnWriterThread(...)`**, and delegate through `TopologyService.applyOnWriterThread(...)` (strict lock order `topology-writer → MultiShard monitor`, zero AB-BA deadlock). `MultiShardTest.groovy:195` (`saveThrew`, epochs unchanged, `nodes.json` unchanged, concurrent readers safe) stays green unchanged. No `MultiShard` method becomes asynchronous in this plan.
9. The `topology-writer` is a daemon single thread, is **not** slot worker 0 and is **not** the primary reactor, and is shut down cleanly (**R4-N14**): in `MultiWorkerServer.onStop()` **before** `localPersist.cleanUpAsync()` (`:1281`), in `LocalPersist.resetForTest()` (when `multiShard != null`, **before** `:818` sets `multiShard = null`), in `LocalPersist.cleanUp()` (`:800-810`), before overwriting any prior `this.multiShard` in `LocalPersist.initSlots()` (`:435`), and via `MultiShard.close()` (`AutoCloseable`) for standalone test constructions. **`MultiWorkerServer` has no `resetForTest()`; do not add one (R2-N36).**
10. `checkClusterSlot` reads exactly **one** snapshot per request (not one per key), so a single request cannot observe two different epochs.
11. The `WAIT` write table is **written only** by the net worker after Task 11, and **cleared only** by the net worker after Task 12 (guarded by `e == null && reply != null && !(reply instanceof ErrorReply)` before `replyMode != on`, **R4-N9**). `WGroup` **reads** the live table at `src/main/java/io/velo/command/WGroup.java:96` and never writes or clears it (D21 — a documented deviation from design `:186`, now Q5). **Two explicit carve-outs (R3-N17 / R4-N8):** (i) `SocketInspector.applyWriteAttributionOnNetWorker`'s **inline** branch — taken when the socket has no `netWorkerEventloop`, i.e. only for a spec mock socket that never called `SocketInspector.onConnect` — records from whatever thread called it, which for the `BlockingListTest:329, 331` gate is the **destination slot worker**. That is an accepted, test-only fallback, because a socket with no net-worker loop has no net worker to hop to; (ii) the production `loop.execute(...)` hop (recording strictly before `afterAttribution` completes `asyncReply`, **R4-N7**) is exercised by **Task 10 Step 1(h)**.
12. Attributions are applied in **one** place, on **both** the multi-worker and the `isReuseNetWorkerEventloop` path, with `max` per slot (design Revision 1 item 2b/2c).
13. After Task 13, *"no intersection state is touched from more than one thread"*: the intersection, the `settled` transition, the listener list, the timer list and the `AsyncReply` completion are all confined to the coordinator; every per-slot listener cancellation runs on its owning worker through `SlotHub.post`.
14. A single-slot `SET` stays allocation-free on the attribution path: primitive `writeSlot` / `writeLsn` on `Request`, `extraWrites == null` unless a cross-slot fan-out happened.
15. Bug 97.1 / 97.4 / 97.5 / 97.6 / 97.7 stay green; Bug 97.2 / 97.3 are closed by Tasks 14–18; **Bug 98.1 is preserved, not fixed** (D10).
16. `IndexHandler` / `IndexHandlerPool` / `KeyAnalysisHandler`, `BlockingList.removeBySocket`, `BlockingZSet.removeBySocket` and `FailoverManager` are untouched.
17. No new test or implementation dependency (Phase 2 D4 option (A) stands); `build.gradle:154-155` (the two `testImplementation` lines) stays the whole test dependency set.
18. The full `:test` suite is never run — only the classes a task touches, or the explicitly enumerated final-regression-task set. (**R3-N14:** Revision 2 said "the explicitly enumerated Task 19 set", but there is no Task 19; the task headings are 1, 2, 3, 4, 4b, 5 … 18 plus the final regression task. Every cross-reference in the plan now says "the final regression task".)
19. Every task that touches a test file re-runs `scripts/test_field_access_check.sh --include-methods` and reports `Field issues: 0`, `Method issues: 0`.
20. **D1, D11, D12, D16, D21 and D23 are the six decisions that need a human ruling before execution; D14 is the seventh decision that must be ruled, by Task 8's measurement, not by a person.** The six human questions are enumerated once in `## Open Review Question` as Q1–Q6. D15, D17, D18, D19, D20, D22, D24, D25 and D26 are this plan's own rulings (each states its options and reasoning) and are overturnable by the reviewer. **D16 (design `:479`) and D21 (design `:186`) are deviations from the approved design and are therefore human questions, not plan assumptions (Round 3's meta-finding); D23 is a human question because the tree does not determine which slot receives `ConfForGlobal.initDynConfigItems` when `firstOneSlot()` is `null`.** All three must be recorded as such in Task 20's doc sync. No task silently assumes an unruled decision.
21. **No write site or `SlotHub` lambda loses its LSN (R4-N6, R4-N7, R4-N17).** After Task 10: every one of the **28** `save*` twins returns `long`, **all 17 same-slot wrappers** (7 `BaseCommand`-taking statics + 10 instance wrappers) call `recordWrite` on their leaf before returning, and **all** cross-slot `SlotHub` write lambdas propagate their LSN per D15's complete table — including `DGroup.java:320-326` (`ArrayList<RemoveResult>` + `promiseSlots`), the `return null;` sites (`GGroup:772-776, 1058-1067, 1090-1099`, `MGroup:408-434`, `SGroup:1586-1593, 1991-2002, 2080-2091, 2173-2184`, `ZGroup:1324-1328, 1978-1981, 2946-2949`), all **10** `MyRDBVisitorEventListener` lambdas (`ArrayList<Promise<WriteAttribution>>` merged by `LGroup.java:1270-1280`), the non-`Void` / `SlotHub.post` lambdas (`CGroup:685-702`, `IGroup:369-532, 596-640`, `MGroup:514-539, 751-759`, `PGroup:665-692`, `RGroup:446-491, 760-802, 868-884, 924-925, 957-967, 1078-1104, 1119-1133`, `SGroup:2252-2271`, `LGroup:689-732`, `BGroup:714-715, 762-770, 1422-1434, 1504-1506, 1638, 1720-1727, 1788-1790, 1897, 2055, 2137-2144, 2168-2175, 2290-2292`, `BlockingZSet:403-405`, `BlockingList:519-522, 568-571`). Every attribution strictly precedes its `asyncReply.complete(...)`.
22. **`GOTO` / `JSR` / `RET` are modelled accurately per JVMS §6.5 / ASM (R4-N12).** `SlotHubCaptureCheck`'s `JumpInsnNode` switch (`src/main/java/io/velo/tools/SlotHubCaptureCheck.java:807-818`, conditional families at `:809-813`) handles `case Opcodes.GOTO -> { }` (stack-neutral) and `case Opcodes.JSR -> push(f, Val.EMPTY, 1);` (1 slot) before poisoning unknown jump opcodes; `Opcodes.RET` (169) is a **`VarInsnNode`** (`:698-712`), NOT a `JumpInsnNode`, and is handled as stack-neutral (`if (op == Opcodes.RET) return;`) before the load/store split. **The sixth silent `default -> { }` at `:1773-1774` (the CLI arg switch at `:1764`) must stay untouched.**
23. **A slot worker never writes or clears the `WAIT` table** after Tasks 11 and 12, and no spec reads `VeloUserDataInSocket.lastLsnBySlot` directly. The three untyped-receiver private-field reads are `CrossSlotLsnTest.groovy:49, 54` (receiver `def userData` at `:30`) and **`VeloUserDataInSocketTest.groovy:38`** (receiver `def one` at `:30`) — all three must use `getLastLsnBySlot()`. Because `scripts/test_field_access_check.sh` cannot resolve an untyped receiver, also run `rg -n '\.lastLsnBySlot' src/test dyn/test` and expect only the two reflection lines `VeloUserDataInSocketTest.groovy:125-126` and `DownstreamRegistryTest.groovy:1100-1101`.
24. **`ShardStorage.remove`'s contract is `RemoveResult(boolean removed, long lsn)` (D16), and `BaseCommand.remove` keeps `public boolean`.** `DEL`'s count must be correct with the binlog off; `ShardStorageTest.groovy:180, 185` must stay unchanged.
25. **`BaseCommand.request` is non-null on every production path and null on every path with no `Request` (D17).** `resetContext` sets it; `init(RequestHandler, Request)` sets it **as its last statement, after the delegating `this.init(requestHandler)` at `BaseCommand.java:798` (R3-N8 — an assignment at the top is immediately nulled and `request` is `null` on the normal production path `RequestHandler.java:247`)**; `init(RequestHandler)` and `execute` null it; `from` copies it; **`XGroup` sets it at `XGroup.java:82` and does NOT substitute the 2-arg `init` at `:79` (D22 / R3-N7 — the 2-arg `init` copies a third field `bigStringNoMemoryCopy` (`BaseCommand.java:801`) that flows into `ShardOpts.big`, so the substitution is not behaviour-preserving)**; specs attach one through `@TestOnly attachRequestForTest`. **The recording helper is `recordWrite(short, long)` on `BaseCommand` and on `Request`, created in Task 10 Step 3; it is a no-op when `request == null` and every call precedes its reply's completion (D25 / R3-N5).**
26. **`ShardView` / `NodeView` do not replace `Shard` (D19, R4-N3, R4-N4).** The 4 `Shard`-identity assertions at `MultiShardTest.groovy:25, 26, 27, 67` and `MultiShardTest`'s persisted specs stay **unchanged**; in-memory direct-mutation specs call `@TestOnly multiShard.syncSnapshotForTest()` (`MultiWorkerServerTest:1733, 1832` and `LocalPersistTest:136, 143` in Task 15; `ClusterxCommandTest:208-219, 812-825, 894-898` in Task 17); and the 32 migration-flag spec lines (`ClusterxCommandTest` 26 + `ManageCommandTest` 6) migrate to `TopologyService.current().migration()` / `updateMigration(...)` in Task 17.
27. **No `MultiShard` monitor is taken during slot re-initialisation or from `LocalPersist` topology readers (D20, R4-N1, R4-N2).** Task 15 moves `firstOneSlot()` / `lastOneSlot()` / `nextOneSlot(short)` onto lock-free `TopologySnapshot`; Task 18 resolves `firstOneSlot()` once on `topology-writer` before the fan-out — **never inside a `SlotHub` lambda** (enforced by Step 6's static gate). `applyFirstSlotDynConfig(@Nullable OneSlot first) throws IOException` is **null-tolerant** and genuinely propagates `DynConfig.update`'s `IOException` (`DynConfig.java:474-485`) via `SlotHub.invokeAllFuture` (`ShardFn.apply throws Exception`), while `slots.isEmpty()` returns `CompletableFuture.completedFuture(null)` and `first == null` skips `applyFirstSlotDynConfig` (preserving `LocalPersist.java:523` per D23 / Q6(a)). `FGroupTest.groovy:284, 302` and `MultiWorkerServerTest.groovy:1463, 1896-1927` stay green.

## Review Feedback (appended per consensus round)

# Plan Review — Round 1 (adversarial self-review)

Date: 2026-12-08
Reviewer: AI agent 1 acting as its own adversarial reviewer (the plan-authoring instruction required one self-review round before hand-off)
Plan under review: `docs/plans/2026-12-08-thread-ownership-phase3-plan.md` (revision 0)
Method: re-read the draft as a reviewer, then re-verified **every** `file:line` anchor in the draft against the working tree at `1797918b` — 91 anchors across 80 referenced paths, checked first mechanically (file exists, line in range) and then semantically (`sed -n '<line>p'` on every anchor whose *content* the plan asserts). Also swept for missing call sites with `rg` over `src/main`, `dyn/src`, `src/test` and `dyn/test`. **No build, test or benchmark was run; no file other than this plan was modified.**

## Resolved verification (round 0 findings)

None — this is the first round.

## New findings

### R1-N1: D13 ruled the wrong way — `LongAdder` contradicts a deliberate in-code decision and risks 25 specs
**Severity:** Blocking
**Evidence:** `src/main/java/io/velo/SlotHub.java:55-62` — the trade-off comment already considered `LongAdder` and rejected it: *"Exact, monotonic reads are worth more here than the contended-throughput win."* `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy:253-255` reads `SlotHub.handoffCount()`, and 25 two-bound-worker specs assert it **grew**. `LongAdder.sum()` provides no happens-before edge, so a read immediately after a dispatch on another thread can legitimately miss the increment.
**Required:** re-rule D13 to option (b) and turn Task 7 into a test-only monotonicity pin. **Fixed.**

### R1-N2: Task 7's Step 5 named a non-test class in a `--tests` filter
**Severity:** Medium
**Evidence:** `MultiWorkerTestHarness` is a helper, not a `Specification`. Gradle fails a `--tests` filter that matches nothing ("No tests found for given includes") rather than no-op'ing, so the step would have failed for the wrong reason.
**Required:** drop that filter. **Fixed** (Task 7 was rewritten).

### R1-N3: Task 9's `Files:` named a new spec file its own `Steps:` never ran
**Severity:** Low
**Evidence:** the draft listed `src/test/groovy/io/velo/ShardContextTest.groovy (new)` while Step 2 ran `--tests "io.velo.SlotHubTest" --tests "io.velo.ShardStorageTest"`.
**Required:** put both new methods in `SlotHubTest.groovy` / `ShardStorageTest.groovy`. **Fixed.**

### R1-N4: Task 5's blanket "poison every `default`" would poison almost every method in the tree
**Severity:** Blocking
**Evidence:** `src/main/java/io/velo/tools/SlotHubCaptureCheck.java:806-818` — the `JumpInsnNode` switch handles only the conditional jumps. `GOTO` is a `JumpInsnNode` that falls into the silent `default -> { }` **by design**, and `GOTO` appears in essentially every method containing a loop. The other four defaults (`FieldInsnNode` `:755`, `TypeInsnNode` `:780`, `IntInsnNode` `:795`, `InsnNode` `:969`) cover opcode sets that are exhaustive for their node type.
**Required:** enumerate `GOTO` / `JSR` / `RET` as stack-neutral, poison only genuinely unknown jump opcodes, and poison the other four. **Fixed** — and the task now states the failure mode explicitly, plus adds a `test a goto does not poison the method` guard.

### R1-N5: D10's opt-in `boolean requireSlotMatch` reproduces the exact shape Phase 2's D13 rejected
**Severity:** Medium
**Evidence:** `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:443` — *"a caller that forgets one fails **silently** (wrong store, missing LSN) rather than at compile time."* Seven `public static` entry points plus their `BaseCommand` wrappers plus ~20 `save*` / `get*` twins would each grow a boolean defaulting to the safe value.
**Required:** re-rule D10 to a signature-free `@TestOnly` mismatch recorder pinned at exactly the two known Bug 98.1 sites. **Fixed** — D10 option (c) and Task 3 rewritten.

### R1-N6: Task 10's scope was 4 entry points; the real surface is 35 call sites in 14 files
**Severity:** Blocking
**Evidence:** `rg -n 'ShardStorage\.(set|putToOneSlot|remove|removeDelay)\(' src/main dyn/src | wc -l` → **35**, across `BaseCommand`, `HGroup`, `ZGroup`, `BGroup`, `SGroup`, `DGroup`, `PGroup`, `LGroup`, `MGroup`, `RGroup`, `GGroup`, `IGroup` and `MyRDBVisitorEventListener`. The `save*` twins (`LGroup.java:492`, `SGroup.java:1267`, `ZGroup.java:789`, `HGroup.java:558` / `:602`, `GGroup.java:589`, `RGroup.java:800` / `:964`, `IGroup.java:424` / `:462` / `:505` / `:613`, `MyRDBVisitorEventListener.java:96` / `:140` / `:172`) are how most cross-slot writes reach storage. A twin that keeps `void` while `ShardStorage.set` returns `long` **compiles and silently drops the LSN**, deleting Bug 97.4's guarantee for `SDIFFSTORE`, `SORT … STORE`, `SMOVE`, `ZDIFFSTORE`, `ZRANGESTORE`, `GEOSEARCHSTORE`, `BITOP`, `RENAME`, `RESTORE`, `load-rdb` and `INGEST`.
**Required:** add a decision (D15) and enumerate all 35 sites in Task 10's `Files:`. **Fixed.**

### R1-N7: neither Task 10 nor Task 12 can reach the `Request` — `BaseCommand` does not retain it
**Severity:** Blocking
**Evidence:** `src/main/java/io/velo/BaseCommand.java:170-178` (`resetContext`) and `:797-803` (`init(RequestHandler, Request)`) read `getSlotWithKeyHashList()`, `isCrossRequestWorker()` and `getBigStringNoMemoryCopy()` from the `Request` and **discard it**; `rg -n 'Request request|this.request|protected Request|private Request' src/main/java/io/velo/BaseCommand.java` returns only those two parameter declarations. So "stash the returned LSN on the request" (Task 10) and `request.lastLsnBySlotSnapshot()` (Task 12) were both unreachable.
**Required:** Task 10 creates `protected @Nullable Request request` and sets it in both entry points; Task 12 reuses it and adds no field. **Fixed.**

### R1-N8: Task 18's rewrite drops the `firstOneSlot()` special case and the init-time caller
**Severity:** Medium
**Evidence:** `src/main/java/io/velo/persist/LocalPersist.java:517-532` clears metrics on every slot (`:518-519`) but adds the global metrics collect and applies `ConfForGlobal.initDynConfigItems` on the **first** slot only (`:522-526`, via `firstOneSlot()` at `:685`). Separately, `LocalPersist.java:448` calls the method during slot initialisation, before any worker loop exists.
**Required:** state both in the task. **Fixed.**

### R1-N9: Task 11 breaks four spec files the draft did not list
**Severity:** Blocking
**Evidence:** `src/test/groovy/io/velo/VeloUserDataInSocketTest.groovy:125-126` and `src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy:1100-1101` assert by reflection that `lastLsnBySlot` is `final` **and** of type `java.util.concurrent.ConcurrentHashMap`; `src/test/groovy/io/velo/SocketInspectorTest.groovy:43, 101-123` and `src/test/groovy/io/velo/command/WGroupTest.groovy:159` call the deleted `SocketInspector.updateLastSetLsn`; `src/test/groovy/io/velo/MultiWorkerServerTest.groovy:779` and `src/test/groovy/io/velo/ShardStorageTest.groovy:228` read `getLastLsnBySlot()`.
**Required:** add all of them to Task 11's `Files:`, to its regression command, and to Task 12's and Task 19's. **Fixed.**

### R1-N10: `CrossSlotLsnTest` reads a private field through an untyped receiver — a live `AGENTS.md` bypass
**Severity:** Medium
**Evidence:** `src/test/groovy/io/velo/CrossSlotLsnTest.groovy:31` declares `def userData = SocketInspector.createUserDataIfNotSet(sock)`, and `:49` / `:54` read `userData.lastLsnBySlot` — `private final` at `src/main/java/io/velo/VeloUserDataInSocket.java:72`. `scripts/test_field_access_check.sh` reports `Field issues: 0` because the receiver is untyped, so the check cannot see it. This is exactly the class `AGENTS.md` forbids ("never read/write non-public fields").
**Required:** Task 11 switches both lines to `getLastLsnBySlot()` and the task's static gate asserts the `Unresolved rx` count does not grow. **Fixed.**

### R1-N11: sixteen stale or wrong anchors
**Severity:** Low
**Evidence:** the draft inherited several anchors from the Phase 2 plan and the review reports, which were written at older commits. Verified corrections: `WGroup.java:51-56` → `:52-54`; `WGroup.java:206-217` → `:206-215`; `WGroup.java:125-188` → `:125-198`; `LocalPersist.java:517-533` → `:517-532`; `LocalPersist.java:481-495` → `:483-492`; `ShardStorage.java:622-636` → `:622-634`; `ShardStorage.java:138-156` → `:138-157`; `BaseCommand.java:983-990` → `:983-989`; `SlotHubCaptureCheck.java:1428-1433` → `:1437-1442` (the round-3 review's number was pre-round-4); `SlotHubCaptureCheck.java:1334-1342` → `:1697-1729`; `SlotHubCaptureCheck.java:976-990` → `:975-990`; `SlotHub.java:55-61` → `:55-62`; `DownstreamRegistry.java:566-582` → `:566-583`; `MultiWorkerTestHarness.groovy:85-87` → `:88-91`; `MultiWorkerTestHarness.groovy:253-256` → `:253-255`; `LocalPersistTest.groovy:28-43` → `:36-49`; `BenchmarkBaseCommandSetGet.java:65-107` → `:64-104`; `scripts/slot_hub_capture_check.sh:47-49` → `:48-51`. The draft's `WGroup.java:30-38` was dropped because the plan never cited it.
**Required:** apply all sixteen. **Fixed.**

### R1-N12: Task 2's `Files:` named only the source lines, not the destination branches
**Severity:** Low
**Evidence:** `src/main/java/io/velo/ShardStorage.java:529-538` and `:552-562` are the two `if (ConfForGlobal.isOnDynTrainDictForCompression)` blocks that dereference `activeTrainSampleJob` / `activeSampleToTrainList` (`:532-538`, `:554-562`).
**Required:** pin both destination ranges. **Fixed.**

## Blind-spot sweep

Swept, and the following were **added** to the plan as a result: the 35-site `ShardStorage` write surface and the `save*` twins (R1-N6); `BaseCommand`'s missing `Request` field (R1-N7); the four reflection / caller specs Task 11 breaks (R1-N9); `CrossSlotLsnTest`'s private-field read (R1-N10). Also swept and found **already covered**: every `MultiShard` mutation site in `dyn/src` (14 call sites in 10 methods, all enumerated in the Current Code Findings); `LocalPersist.java:464` / `:487` (the two extra `mySelfShard()` readers, in Task 15's Files); `FailoverManager` (verified to hold no `MultiShard` reference, listed as out of scope); `AsyncReply.complete` (verified thread-safe via `CompletableFuture`, so the coordinator rewrite needs no change there); `BaseCommand`'s three dead members (verified dead by `rg`, in Task 4); the `dyn/src` `as ShardFn` sites (verified none reaches a `ShardStorage` write, so Task 10's `void` → `long` change does not break them).

## Verdict

**approvable after R1-N1, R1-N4, R1-N6, R1-N7, R1-N9** — all five were Blocking and all five are fixed in Revision 1 below. R1-N2, R1-N3, R1-N5, R1-N8, R1-N10, R1-N11 and R1-N12 are also fixed. **One round only was performed, as the instruction specified; a second agent should still review the revised plan, because every revision introduces its own defect class and the Phase 2 plan needed six rounds.**

---

## Revision 1 — Response to Round 1 (AI agent 1, 2026-12-08)

All twelve findings verified against the code at `1797918b` and fixed. Summary of what changed in the plan body:

| Finding | Change |
|---|---|
| **R1-N1** | D13 re-ruled to option (b) (`AtomicLong` stays); Task 7 rewritten as a **test-only** monotonicity pin with **no production change**; the trade-off comment anchor corrected to `SlotHub.java:55-62`. |
| **R1-N2** | The bogus `--tests "io.velo.MultiWorkerTestHarness"` filter is gone with the Task 7 rewrite. |
| **R1-N3** | Task 9's `Files:` now names `SlotHubTest.groovy` + `ShardStorageTest.groovy`, matching its own Steps. |
| **R1-N4** | Task 5 Step 3 now enumerates `GOTO` / `JSR` / `RET` as stack-neutral in the `JumpInsnNode` switch and poisons only genuinely unknown jump opcodes, with the failure mode stated; added `test a goto does not poison the method`; added `test a comment containing a helper call is not counted` for `scanHelperCalls`. |
| **R1-N5** | D10 re-ruled to option (c); Task 3 rewritten as a signature-free `@TestOnly` mismatch recorder pinned at exactly 2 for a `load-rdb` run. |
| **R1-N6** | New **D15**; Task 10 rewritten to enumerate all **35** write sites across **14** files and the `save*` / `get*` twins, plus the Groovy `as ShardFn` note and the 20-suite regression command. |
| **R1-N7** | Task 10 now creates `protected @Nullable Request request` on `BaseCommand` (set in `resetContext` and `init(RequestHandler, Request)`); Task 12 reuses it and adds no field. |
| **R1-N8** | Task 18 Step 3 now states the `firstOneSlot()` per-slot special case and the init-time no-event-loop caller (`LocalPersist.java:448`). |
| **R1-N9** | Task 11's `Files:` lists all four broken spec files and its regression command runs them; Task 12's and Task 19's regression commands gained `VeloUserDataInSocketTest` and `DownstreamRegistryTest`. |
| **R1-N10** | Task 11's `Files:` names `CrossSlotLsnTest.groovy:49, 54` as a live visibility bypass and requires `getLastLsnBySlot()`; added a static gate asserting `Unresolved rx` does not grow; new Checklist 23. |
| **R1-N11** | All sixteen anchor corrections applied. |
| **R1-N12** | Task 2's `Files:` pins `:529-538` and `:552-562`. |

Also added: **Checklist 21** (no `SlotHub` call site loses its LSN), **Checklist 22** (`GOTO` must never poison), **Checklist 23** (no slot worker touches the table, no direct private-field read).

### What this revision does not do

- It does not re-verify anything that needs a build. The JMH numbers, the `SlotHubCaptureCheck` poison behaviour on the real sources, the `Unresolved rx` count after Task 6, and the `slotMismatchCount() == 2` expectation in Task 3 are all **unproven without a run** — Task 3's expected count of exactly 2 is derived from the two recorded split-hash sites, and if a third exists the task's red step will show it (which is the point).
- It does not decide D1, D11, D12 or D14. D1 / D11 / D12 need a human ruling; D14 is ruled by Task 8's measurement.
- It does not commit anything. This plan is **untracked** in the working tree, so its revision cannot be diffed — the same process gap the Phase 2 plan recorded at `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3003`.

## Validation status (<date>)

<!-- appended post-execution -->

---

## Review — Round 2 (independent reviewer, 2026-12-08)

Date: 2026-12-08
Reviewer: AI agent 2 (independent; did not author this plan)
Plan under review: `docs/plans/2026-12-08-thread-ownership-phase3-plan.md` (revision 1)
Method: independent Stage 0 — see the method note below. **No build, test or benchmark was run; no file other than this appended section was modified; no git state was mutated.**

### Method note

I did **not** trust the plan's or `/tmp/opencode/phase3_plan_report.md`'s code facts. Everything below was re-derived by me from the working tree at `1797918b` (`feat/thread-ownership-phase2`, identical to `main`).

Read in full: `doc/skills/velo-design-plan/SKILL.md`, `templates/plan.md`, `templates/review-round.md`; the plan under review (1091 lines); `docs/plans/2026-12-02-thread-ownership-model-design.md` (513 lines); `docs/plans/2026-12-04-thread-ownership-phase2-plan.md` (3416 lines); `doc/design/11_multithreading_design.md` (338 lines); `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md` (1439 lines working tree / **1149 lines at `1797918b`**); `/tmp/opencode/phase2_code_review.md` (366), `phase2_fixes_review.md` (389), `phase2_round3_review.md` (283), `phase2_round4_fixes_report.md` (213), `phase2_commit_report.md` (280).

Swept with `rg`/`sed -n`/`javap` over `src/main`, `src/main/groovy`, `src/test`, `dyn/src`, `dyn/test`, `segment_common`, `segmentweb`, `scripts`, `build.gradle`, `src/jmh`: every caller of the symbols the plan changes, every spec that asserts on the fields it deletes or renames, every reflection-based assertion, every `as ShardFn` site, every `MultiShard` / `mySelfShard` / `getShards` / `.shards` / `clusterCurrentEpoch` / `importMigratingSlot` reference, every `updateLastSetLsn` / `lastLsnBySlot` / `getLastLsnBySlot` / `clearLastLsnBySlot` reference, every `prepareLocalPersist` site, and the existence of every class named in a `--tests` filter.

**Stage 0 facts the prompt asked me to re-derive — all independently confirmed:**

| Claim | Verdict | My evidence |
|---|---|---|
| `wait` is a pipeline barrier | **TRUE** | `MultiWorkerServer.java:751` `isConnectionStateCommand`; `\|\| "wait".equals(cmd);` at **`:758`** (plan says `:756` — see R2-N12) |
| `lastSetSeq` / `lastSetLsn` / `lastSetSlot` removed | **TRUE** | `rg -n 'lastSetSeq\|lastSetLsn\|lastSetSlot' src/main` → only the `updateLastSetLsn` javadoc `SocketInspector.java:87-88` and the method itself at `:90`; the fields are gone from `VeloUserDataInSocket.java` |
| `SocketInspector.updateLastSetSeq` removed | **TRUE** | `rg -n 'updateLastSetSeq' src dyn` → **no match** |
| Per-slot `WAIT` intersection | **TRUE** | `WGroup.java:105-119` (`targets` loop), `:131-145` (`caughtUpReplicas` intersection), `:224-226` (`SlotTarget` record); `DownstreamRegistry.java:575` `replicasAtOrAbove`, `:592` `replicaIdentity` — all exact |
| `RuntimeFlags` out of scope | **TRUE** | `rg -n 'RuntimeFlags' src dyn` → no match; `Debug.java:31, 37, 43` are the `volatile` flags the design's `:394` names |
| `BaseCommand` discards the `Request` | **TRUE** | `resetContext` `:170-178`, `init(RequestHandler, Request)` `:797-803`; `rg -n 'Request request\|this\.request\|protected Request\|private Request'` → only the two **parameter** declarations |
| `ShardStorage.remove` boolean contract | **TRUE** | `:644` `public static boolean remove(ShardContext, ShardOpts, SlotWithKeyHash)`; javadoc `:642` "@return true if the key was found and removed"; `javap` confirms |
| 35 write sites | **TRUE (35)** | `rg -n 'ShardStorage\.(set\|putToOneSlot\|remove\|removeDelay)\(' src/main dyn/src` → exactly 35 lines |
| 14 files | **FALSE — 13** | BaseCommand 4, BGroup 2, DGroup 1, GGroup 3, HGroup 4, IGroup 4, LGroup 2, MGroup 3, MyRDBVisitorEventListener 3, PGroup 1, RGroup 3, SGroup 3, ZGroup 2 = 35 in **13** files (R2-N13) |
| 10 Groovy topology methods / 14 call sites | **FALSE — 12 sites / 9 mutating methods** | `rg` for `multiShard.(saveMeta\|reset\|refreshAllShards\|updateClusterVersion)` in `dyn/src` → 12 hits in `ClusterxCommand.groovy` (`:279, 296, 338, 386, 976, 1018, 1053, 1069, 1106, 1241, 1265, 1410`). The plan's `:1217` is a call to `ensureLocalShardSlotsInitialized`, and `:1280` is a **method declaration** (R2-N14) |
| 174 `prepareLocalPersist` sites / 31 files | **TRUE** | `rg -o 'prepareLocalPersist' src/test dyn/test --glob '*.groovy' \| wc -l` → `174`; `rg -l … \| wc -l` → `31`. Bootstrap helper `LocalPersistTest.groovy:36-49` calls only `initSlots` + `debugMode()` and binds no `RequestHandler[]` |

### Anchor audit

185 unique `path:line` / `path:start-end` tokens were extracted from the plan (backticked and bare, `.java/.groovy/.md/.sh/.py/.gradle`). **182 resolve inside the repo and every cited line number is in range; the remaining 3 are `/tmp/opencode/...` absolute paths, all present and in range. Zero out-of-range anchors.** All 31 line numbers in Task 10's `Files:` enumeration were individually confirmed to contain a `ShardStorage.<write>` call — zero mismatches there.

The mechanical audit is therefore clean. **The semantic audit is not: ~40 anchors assert content that the cited lines do not contain.** They are R2-N11 through R2-N33 below.

### Resolved verification (Round 1 findings)

| Finding | Resolved? | Evidence (revised plan location) |
|---|---|---|
| R1-N1 — D13 `LongAdder` vs the in-code decision | **Yes** | D13 re-ruled to (b) at plan:154-160; Task 7 rewritten test-only at plan:536-558. The in-code comment at `SlotHub.java:55-62` (sentence on `:61`) really does say *"Exact, monotonic reads are worth more here than the contended-throughput win."* Residual defects: the counter **names** are swapped (R2-N15) and the "25 specs" figure is unverified (R2-N39) |
| R1-N2 — `--tests "io.velo.MultiWorkerTestHarness"` | **Yes** | No such filter remains anywhere in the plan |
| R1-N3 — Task 9 `Files:` vs `Steps:` | **Yes** | plan:595 names `SlotHubTest.groovy` + `ShardStorageTest.groovy`; plan:602 runs exactly those two |
| R1-N4 — blanket "poison every `default`" | **Yes, in intent** | plan:494 enumerates `GOTO`/`JSR`/`RET`; Checklist 22 at plan:974. Verified: the `JumpInsnNode` switch (`:807-818`) handles only the conditional families at `:809-813`; `GOTO`/`JSR`/`RET` are unhandled. Residual: the "exhaustive opcode set" claim is unverified and `exitCode` is mischaracterised (R2-N20) |
| R1-N5 — D10's opt-in `boolean requireSlotMatch` | **Yes** | D10 option (c) at plan:130-136; Task 3 rewritten at plan:425-451. Residual: Task 3's new shape has its own defects (R2-N7) |
| R1-N6 — Task 10's real surface is 35 sites | **Partially** | The count 35 is right and all 31 enumerated lines are exact. But "14 files" is 13 (R2-N13) and the surface omits `setCv`, `setNumber`, `set`'s big-string branch and 15 internal recursive calls (R2-N2) |
| R1-N7 — `BaseCommand` does not retain the `Request` | **Partially** | The field is added (plan:625), but `XGroup.java:77-82`, `BaseCommand.execute` `:500-533`, `BaseCommand.from` `:400-423` and instance reuse leave it `null` or stale on every path that actually runs (R2-N3) |
| R1-N8 — Task 18 drops `firstOneSlot()` / the init caller | **Partially** | Both are now stated (plan:897-898), but the in-lambda `firstOneSlot()` re-enters the `MultiShard` monitor and the `null` case silently skips the work (R2-N9) |
| R1-N9 — Task 11 breaks four unlisted spec files | **Partially** | The two reflection specs and `SocketInspectorTest` / `MultiWorkerServerTest` / `ShardStorageTest` are listed. `BlockingListTest` is missing entirely and `WGroupTest` has **14** seeding sites, not the one named (R2-N4, R2-N5) |
| R1-N10 — `CrossSlotLsnTest` private-field bypass | **Partially** | `CrossSlotLsnTest.groovy:49, 54` handled. `VeloUserDataInSocketTest.groovy:38` is a **third** unlisted bypass of the same class (R2-N5) |
| R1-N11 — sixteen stale anchors | **No** | `WGroup.java:206-217` is still in Task 13's `Files:` (plan:733); and the claimed correction `BaseCommand.java:983-990` → `:983-989` **introduced a new error** — `contain`'s closing brace is `:990`. ~20 further stale anchors the round did not catch (R2-N26 and R2-N11..R2-N33) |
| R1-N12 — Task 2's destination branches | **Partially** | Both pinned, but the real blocks are `:529-541` / `:552-564`, not `:529-538` / `:552-562` (R2-N28) |

### New findings

#### R2-N1: `ShardStorage.remove` `boolean` → `long` breaks the `DEL` reply and cannot compile
**Severity:** Blocking
**Task / decision:** Task 10 (plan:626), D15
**Evidence:**
- `src/main/java/io/velo/ShardStorage.java:644` `public static boolean remove(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s)`; javadoc `:642` *"@return true if the key was found and removed"*; `:647` `return opts.bypass().remove(s.slot(), s.rawKey());` and `:658` `return removed;`.
- `src/main/java/io/velo/command/DGroup.java:312` `ArrayList<Promise<ArrayList<Boolean>>> promises`; `:321` `ArrayList<Boolean> valueList = new ArrayList<>();`; `:323` `valueList.add(ShardStorage.remove(ctx, opts, slotWithKeyHash));`; `:341-342` `for (var b : p.getResult()) { if (b) { n++; } }`; `:349` `asyncReply.complete(new IntegerReply(n));`.
- `src/main/java/io/velo/BaseCommand.java:1114-1115` `public boolean remove(SlotWithKeyHash slotWithKeyHash) { return ShardStorage.remove(...); }`, consumed at `DGroup.java:303-305` `var isRemoved = remove(slotWithKeyHash); if (isRemoved) { n++; }`.
- `src/test/groovy/io/velo/ShardStorageTest.groovy:180` `def r = group.remove(s1)` → `:185` `then: removed` (Groovy truthiness).
**What is wrong:** three compile errors (`List<Boolean>.add(long)`, the generic types at `:312`/`:321`, and `if (b)` on a `Long` at `:342`) plus a Redis-visible reply bug: the plan's own rule (plan:640) returns `0L` "when nothing was written: bypassed, or binlog off", so a **successful** `DEL` on a slot with binlog off counts as not-removed and `DEL` returns the wrong integer. Worse, Task 10's `Files:` (plan:625) states the four wrappers "**keep their public signatures** and record the returned LSN onto `request`" — impossible for `remove`, which is a bare `return`. Either it stays `boolean` (the whole single-worker `DEL` path silently loses its `WAIT` attribution) or it becomes `long` (`DGroup.java:304` stops compiling).
**Required:** split the LSN from the removal result (a `long` return plus a separate removal flag, an out-parameter, or a small result record); add `DGroup.java:303-305, 312, 321, 323, 341-342`, `BaseCommand.java:1114-1115` and `ShardStorageTest.groovy:169-187` to Task 10's `Files:`; add a spec that pins `DEL`'s count with binlog off.

#### R2-N2: Task 10's "four write entry points" omits `setCv`, `setNumber` and `set`'s big-string branch
**Severity:** Blocking
**Task / decision:** Task 10 (plan:626, plan:640), D15
**Evidence:**
- `src/main/java/io/velo/ShardStorage.java:324` `public static void setNumber(ShardContext ctx, ShardOpts opts, Number value, SlotWithKeyHash s, long expireAt)` — `void`, with **11** internal `set(...)` statements at `:331, :337, :341, :348, :352, :356, :363, :367, :371, :375, :381`.
- `ShardStorage.java:476` `setNumber(ctx, opts, longValue, s, expireAt);` then `:477` `return;`; `:484` `setNumber(ctx, opts, doubleValue, s, expireAt);` then `:485` `return;`; `:288` `setNumber(ctx, opts, cv.numberValue(), s, cv.getExpireAt());` (inside `setCv`).
- `ShardStorage.java:457` `oneSlot.put(key, s.bucketIndex(), cvAsBigString);`, `:458` `updateLastSetLsnIfPresent(oneSlot, slot, opts.socket());`, `:464` `return;` — the big-string branch **bypasses `putToOneSlot` entirely**.
- `src/main/java/io/velo/BaseCommand.java:1016-1017` (`setNumber` wrapper) and `:1027-1028` (`setCv` wrapper) — two more write wrappers the plan's "four wrappers" list omits. `setCv` is also called from `RGroup.java:456` and `CGroup.java:692`.
**What is wrong:** Task 10 Step 3 says only "`putToOneSlot` is called from `set` / `setCv` internally, so its return must be threaded through those two as well". `setNumber` is not mentioned, so `INCR`, `DECR`, `INCRBYFLOAT` and `SET` of a numeric-looking string silently return `0L` and lose their `WAIT` attribution; the big-string branch does the same for `SET` of a big string. The true write-entry-point set is **six** (`set`, `setCv`, `setNumber`, `putToOneSlot`, `remove`, `removeDelay`), not four.
**Required:** enumerate `ShardStorage.java:288, 324, 331-381, 457-464, 476-485` and `BaseCommand.java:1016-1017, 1027-1028` in Task 10's `Files:`; state the return for all six entry points; add `setNumber` / `setCv` callers (`RGroup.java:456`, `CGroup.java:692`, `DGroup.java:459, 483, 498`) to the regression set.

#### R2-N3: `BaseCommand.request` is `null` or stale on every path that actually runs
**Severity:** Blocking
**Task / decision:** Task 10 (plan:625), Task 12 (plan:705)
**Evidence:**
- `src/main/java/io/velo/command/XGroup.java:77-82` — the 4-arg constructor calls `super.init(requestHandler)` (**1-arg**) at `:79` and reads the `Request` itself at `:80-81`. Reached from `RequestHandler.java:570`. **Not mentioned anywhere in the plan.**
- `src/main/java/io/velo/BaseCommand.java:500-533` — `@TestOnly public CommandResult execute(String allDataString, DataArrayReplacer replacer)` sets only `this.cmd`, `this.data`, `slotWithKeyHashListParsed`. This is the entry point of ~2400 spec call sites (`WGroupTest` 20, `HGroupTest` 476, `SGroupTest` 261, `RGroupTest` 90, …) and of **all four** `WGroupTest` methods.
- `src/main/java/io/velo/BaseCommand.java:400-423` — `from(BaseCommand other)` copies 11 fields and **not** `request`. `RequestHandler.java:200-214` builds 26 long-lived `commandGroups[]` plus `reuseGGroup` / `reuseSGroup`, and `resetContext` (`:170-178`) does not null the field, so a reused instance would attribute a write to a **stale** `Request`.
- `src/test/groovy/io/velo/BaseCommandTest.groovy:1414` `c.init(handler0)` and `src/test/groovy/io/velo/command/PGroupTest.groovy:638` `slot1PGroup.init(h0)` use the 1-arg `init` and then exercise write paths.
**What is wrong:** Task 10 Step 1(a) ("a single-slot `set` through `BaseCommand` leaves `request.writeSlot() == s.slot()`") cannot pass through any existing harness. Task 12's `WGroup.cmdWait` reading `request.lastLsnBySlotSnapshot()` with an empty-map fallback (plan:716) makes every one of `WGroupTest`'s 14 seeded cases fall into the `WGroup.java:97-100` "no writes → count distinct replicas" branch, changing every asserted reply in the file.
**Required:** enumerate `XGroup.java:77-82`, `BaseCommand.java:400-423, 500-533`, `RequestHandler.java:200-214, 247, 570, 579, 611`, `BaseCommandTest.groovy:1414`, `PGroupTest.groovy:638`; state the null/stale policy for `from()` and for reused instances; add a `@TestOnly` way for a spec to attach a `Request`.

#### R2-N4: Task 11 breaks `BlockingListTest`'s Bug 96.4 gate, which is in no `Files:` list
**Severity:** Blocking
**Task / decision:** Task 11 (plan:665-670), D7, Checklist 4 (plan:956)
**Evidence:** `src/test/groovy/io/velo/command/BlockingListTest.groovy:329` and `:331`:
```groovy
SocketInspector.createUserDataIfNotSet(waiterSockLeft).getLastLsnBySlot().get((short) 0) > 0L
SocketInspector.createUserDataIfNotSet(waiterSockRight).getLastLsnBySlot().get((short) 0) > 0L
```
asserted after a real `BlockingList` move delivery that writes through `RGroup.moveDstCallback(ctx, opts.withSocket(promise.socket()), …)` (`BlockingList.java:520, 569`).
**What is wrong:** after Tasks 10–11 no slot worker writes the table, so both become `null > 0L`. `BlockingListTest` appears only in Task 10's and Task 13's *regression commands*, never in a `Files:` list, while Checklist 4 asserts "Bug 96.4's waiter-socket attribution (`BlockingList`, `RGroup`) must stay green in every task from 10 onwards". D7 keeps `ShardOpts.socket()` but the plan has no mechanism that makes the *waiter's* socket receive the move's LSN once the net worker owns the table.
**Required:** add `BlockingListTest.groovy:303-332` to Task 11's `Files:` and state how the net worker attributes the move's LSN to the waiter socket (not the pusher socket), or record an explicit, ruled deviation from Checklist 4.

#### R2-N5: Task 11's spec inventory is materially incomplete
**Severity:** Blocking
**Task / decision:** Task 11 (plan:669), Task 12 (plan:706), Checklist 23 (plan:975)
**Evidence:**
- `src/test/groovy/io/velo/command/WGroupTest.groovy` calls the deleted `SocketInspector.updateLastSetLsn` at **14** sites: `:159, :180, :193, :207, :229, :246, :256, :258, :272` (inside `'test wait'` at `:66`) and `:351, :352, :363, :364, :374` (inside `'test wait counts the replicas caught up in every written slot'` at `:292`). The plan names only `:159`.
- `src/test/groovy/io/velo/VeloUserDataInSocketTest.groovy:38` `one.lastLsnBySlot.isEmpty()` reads the `private final` field (`VeloUserDataInSocket.java:72`) through an untyped receiver (`def one` at `:30`) — the same `AGENTS.md` bypass the plan flags for `CrossSlotLsnTest.groovy:49, 54`. Plan:669 describes `:38-39` as "asserts by **reflection** that `lastLsnBySlot` is `final` **and** of type `java.util.concurrent.ConcurrentHashMap`", which is wrong for `:38` (a dynamic property read; the reflection assertions are at `:125-126`) and it is not classified as a bypass.
- `src/test/groovy/io/velo/SocketInspectorTest.groovy:117` is the **only** spec calling `clearLastLsnBySlot()`; Task 12's `Files:` does not mention `SocketInspectorTest`.
**Required:** enumerate all 14 `WGroupTest` sites; add `VeloUserDataInSocketTest.groovy:30, 38` to Task 11's `Files:` and to Checklist 23's bypass list; add `SocketInspectorTest.groovy:117` to Task 12's `Files:`.

#### R2-N6: Task 17's `Files:` misses the Groovy sites that keep the topology race alive, plus a production write to the private `shards` field
**Severity:** Blocking
**Task / decision:** Task 14 (plan:766), Task 16 (plan:824-842), Task 17 (plan:849-850), D4 (plan:102)
**Evidence:**
- `dyn/src/io/velo/command/ClusterxCommand.groovy:1099` `multiShard.shards << new Shard(nodes: [node])` — a production **write** to the private field via Groovy property access, bypassing `getShards()`. `getShards()` has **zero** external callers (`MultiShard.java:175` is `TmpForJson.getShards()`), so D4's stated reason for rejecting option (b) — "would keep the live mutable `ArrayList<Shard> shards` reachable through `getShards()` (`:64-66`)" — names the wrong leak and misses the real one.
- 12 unlisted epoch read sites: `ClusterxCommand.groovy:537-538` (`clusterCurrentEpoch` / `clusterMyEpoch` in the `cluster info` reply), `:1199-1200`, `:1317-1318`, `:1393-1394`, `:1446-1447` (the stale-epoch guards that read **before** calling `refreshAllShards` / `updateClusterVersion`).
- 14 unlisted `mySelfShard()` readers: `ClusterxCommand.groovy:262, 317, 365, 540, 681, 815, 840, 941, 1015, 1090, 1350`; `ManageCommand.groovy:597, 615, 682`.
- 25 unlisted migration-flag sites Task 16's `MigrationState` must absorb: `ClusterxCommand.groovy:525-531, 541-556, 570-571, 595, 601, 633, 691-692, 755-764`; `ManageCommand.groovy:595, 599-601, 683`. `:755-764` is a **four-field read-modify-write** (`migratingToHost`, `migratingToPort`, `exportMigratingSlot`) that `updateMigration(UnaryOperator<MigrationState>)` must reproduce atomically.
**What is wrong:** the plan's own blind-spot sweep (plan:1054) claims "every `MultiShard` mutation site in `dyn/src` (14 call sites in 10 methods, all enumerated in the Current Code Findings)". The enumeration covers only the `saveMeta` / `reset` / `refreshAllShards` / `updateClusterVersion` calls; the epoch guards, the `mySelfShard()` readers, the flag readers/writers and the `shards <<` write are all absent, and they are precisely the read-modify-write races `TopologyService` exists to serialise.
**Required:** extend Task 17's `Files:` to `ClusterxCommand.groovy:262, 317, 365, 525-531, 537-538, 540, 570-571, 595, 601, 633, 681, 691-692, 755-764, 815, 840, 941, 1015, 1090, 1099, 1199-1200, 1317-1318, 1350, 1393-1394, 1446-1447` and `ManageCommand.groovy:595, 597, 599-601, 615, 682, 683`; extend Task 16's `Files:` to the flag sites; or state explicitly that they stay on the mutable beans and why that satisfies Bug 97.2.

#### R2-N7: Task 3's "exactly 2" pin is not a tree-wide guarantee, and its own step count is inconsistent
**Severity:** Blocking
**Task / decision:** Task 3 (plan:430, plan:441-442), D10 option (c) (plan:136)
**Evidence:**
- Task 3's `Files:` names **8** entry points (`getCv :96`, `get :233`, `exists :257`, `setCv :284`, `set :402`, `putToOneSlot :622`, `remove :644`, `removeDelay :668`) while Step 3 says "Implement the recorder and the **nine** call sites".
- The 9 `guard(` sites are `:98, :170, :235, :258, :286, :326, :404, :645, :669` (verified complete). So `getValueBytesByCv` (decl `:168`, guard `:170`) and `setNumber` (decl `:324`, guard `:326`) are **not** instrumented, and neither is `loadBigStringBody` (`:138`), which Task 1 gives a guard.
- `/tmp/opencode/phase2_code_review.md:246-253` (N3) gives **no count**; it names `MyRDBVisitorEventListener:139,170` — the two `SlotHub.invoke` **lambda-open** lines. The actual `ShardStorage.set` calls in that file are at `:96, :140, :172`, so whether `:96` is a mismatch is nowhere established.
**What is wrong:** D10 (c) claims "A **third** mismatch site anywhere in production therefore fails the suite". That is false for a mismatch entering through `getValueBytesByCv`, `setNumber` or `loadBigStringBody`. And "exactly 2" is an unverified constant with no fallback: Step 4's `Expected: pass — and the count is exactly 2, not "at least 2"` leaves the executor with no decision rule if the green step yields 3. (Plan:1085 concedes the number is unproven, but the red step it points at is a `MissingPropertyException` and cannot reveal a third site.)
**Required:** instrument all 10 guarded entry points plus `loadBigStringBody`; state how the expected count is derived; give the executor an explicit rule for a count ≠ 2.

#### R2-N8: `ShardView` breaks four `Shard`-identity spec assertions and ~25 direct `shards` mutations
**Severity:** Blocking
**Task / decision:** Task 14 (plan:766, plan:778, plan:784)
**Evidence:** `src/test/groovy/io/velo/repl/cluster/MultiShardTest.groovy:25` `multiShard.mySelfShard() == multiShard.shards[0]`; `:26` `multiShard.getShardBySlot(0) == multiShard.shards[0]`; `:27` `multiShard.getShardBySlot(8191) == multiShard.shards[0]`; `:67` `multiShard.mySelfShard() == multiShard.shards[1]`. Task 14 Step 3 says "`ShardView` is an immutable record … — **not** a live `Shard`".
**What is wrong:** the four identity assertions become unfixable without a spec rewrite, and Task 14 Step 5 pins only `:195` (`'test reset persists zero epochs, saveMeta failure does not bump epoch, and concurrent reads are safe'` — verified exact). Also unlisted: ~25 spec sites that mutate `multiShard.shards` directly — `MultiShardTest.groovy:51, 87-88, 103-106, 115-121, 144`; `LocalPersistTest.groovy:136, 143, 605`; `MultiWorkerServerTest.groovy:1733, 1763-1764, 1783, 1788, 1832`; `ClusterxCommandTest.groovy:208-219, 493, 1334, 1388, 1447, 1502, 1572-1968, 2131-2132, 2286-2317`.
**Required:** add these to Task 14's `Files:` and state the identity/equality contract the specs must move to.

#### R2-N9: Task 18's in-lambda `firstOneSlot()` re-enters the `MultiShard` monitor, and the `null` case silently skips the work
**Severity:** Blocking
**Task / decision:** Task 18 (plan:896-898)
**Evidence:**
- `src/main/java/io/velo/persist/LocalPersist.java:685-697` — `firstOneSlot()` calls `multiShard.firstToClientSlot()` at `:695`, a `synchronized` `MultiShard` reader. Task 18 Step 3 puts `if (ctx.slot() == localPersist.firstOneSlot()) { … }` **inside** the per-slot lambda, so a slot worker re-enters the monitor Tasks 15/18 are removing.
- `firstOneSlot()` returns `null` when `firstToClientSlot()` yields nothing; `src/test/groovy/io/velo/command/FGroupTest.groovy:280-302` pins exactly that (`localPersist.firstOneSlot() == null` at `:284` and `:302`). With `null`, the in-lambda check is never true, so `addGlobalMetricsCollect()` and the `ConfForGlobal.initDynConfigItems` loop (`LocalPersist.java:524-530`) are silently skipped. `FGroupTest` is in **no** task's regression command.
- `src/main/java/io/velo/SlotHub.java:191-210` — `aggregate` skips uninitialised slots and `CompletableFuture.allOf` over an empty array completes immediately, so `invokeAllFuture(initializedSlotNumbers(), …)` on an empty list never runs the first-slot body at all.
- `src/main/java/io/velo/persist/LocalPersist.java:858` already uses the target shape — `SlotHub.invokeAllFuture(initializedSlotNumbers(), ShardServices.unbound(), ctx -> { ctx.slot().cleanUp(); return null; })` — a working precedent the plan does not cite.
**Required:** hoist the `firstOneSlot()` resolution onto the writer thread before the fan-out and pass the resolved slot into the lambda; handle `firstOneSlot() == null` explicitly; add `FGroupTest` and `MultiWorkerServerTest` (which asserts `ConfForGlobal.initDynConfigItems` at `:1463, 1896-1927`) to Task 18's regression command.

#### R2-N10: Task 19's doc-sync step targets a document the plan never read, and its gate cannot fail
**Severity:** Blocking
**Task / decision:** Task 19 (plan:914, plan:930-935)
**Evidence:** `doc/design/11_multithreading_design.md` is 338 lines. `rg -n 'saveMeta|MultiShard|lastLsnBySlot|checkClusterSlot|updateLastSetLsn' doc/design/11_multithreading_design.md` → **zero hits**. The only related content is `:263-264` (`wait` is a barrier, citing `MultiWorkerServer.java:751-759`), `:198` ("publish immutable snapshots with `volatile` or atomic references"), `:288`, `:309`, `:329`.
**What is wrong:** Task 19 Step 4 prescribes exactly that `rg` with `Expected: no hit that still describes the pre-Phase-3 behaviour` — it is vacuously true before and after Phase 3, so it can never fail. Task 19 Step 3 says "the control-plane paragraph must say … the `WAIT` paragraph must say … the invariants must say …", but there is no control-plane paragraph and no `WAIT`-write-table paragraph in that file. Step 3's own instruction to "re-derive the exact line ranges at execution time with `rg -n 'saveMeta|MultiShard|lastLsnBySlot|checkClusterSlot' …`" would return nothing.
**Required:** read the doc, cite the real line ranges (`doc/design/11_multithreading_design.md:16, 198, 263-264, 288, 309, 326, 329`), and replace Step 4 with a gate that can fail (assert the new sentences are present).

#### R2-N11: two "verified at `1797918b`" anchors do not exist at that commit
**Severity:** Blocking
**Task / decision:** "Already landed" table (plan:58)
**Evidence:** plan:58 asserts `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:1196` (`c57ea3b1`) and `:1386` under a table headed "(verified at `1797918b`)". At `1797918b` the file is **1149 lines**; `git diff -U0` on the working tree shows a single hunk `@@ -1149,0 +1150,290 @@`, so `:1196` and `:1386` exist **only in the uncommitted working tree**. Lines 1–1149 are byte-identical between HEAD and the working tree, so the plan's other citations into that file (`:1065`, `:1094-1098`, `:133-180`, `:230-270`, `:508`, `:684`, `:743`) are all valid at HEAD.
**What is wrong:** `doc/skills/velo-design-plan/SKILL.md:39` — "a stale/fabricated citation is Blocking". The plan's own header says "Reviewed commit: `1797918b`".
**Required:** cite `:1196` / `:1386` as working-tree-only, or cite the HEAD-resident equivalent.

#### R2-N12: the `wait` barrier anchor is wrong by two lines, and the design doc already has the correct range
**Severity:** Blocking
**Task / decision:** "Already landed" table (plan:53)
**Evidence:** plan:53 asserts `src/main/java/io/velo/MultiWorkerServer.java:751-757`, `"wait".equals(cmd)` at `:756`. Actual: `private static boolean isConnectionStateCommand(String cmd) {` at `:751`; `|| "wait".equals(cmd);` at **`:758`**; the method closes at `:759`. `doc/design/11_multithreading_design.md:264` already cites `MultiWorkerServer.java:751-759`.
**Required:** `MultiWorkerServer.java:751-759`, `"wait".equals(cmd)` at `:758`.

#### R2-N13: "35 write sites across 14 files" is 13 files, and the real write surface is larger than 35
**Severity:** Medium
**Task / decision:** plan:32, plan:177, plan:620, plan:1017, plan:1073; D15
**Evidence:** `rg -n 'ShardStorage\.(set|putToOneSlot|remove|removeDelay)\(' src/main dyn/src` → 35 lines in **13** files: `BaseCommand.java` 4 (`:1080, 1098, 1115, 1124`), `BGroup.java` 2, `DGroup.java` 1, `GGroup.java` 3, `HGroup.java` 4, `IGroup.java` 4, `LGroup.java` 2, `MGroup.java` 3, `MyRDBVisitorEventListener.java` 3, `PGroup.java` 1, `RGroup.java` 3, `SGroup.java` 3, `ZGroup.java` 2. The regex also excludes `ShardStorage.setCv` (`:284`) and `setNumber` (`:324`) callers — `BaseCommand.java:1017, 1028`, `RGroup.java:456`, `CGroup.java:692` — and 15 internal recursive calls inside `ShardStorage` itself (`:288, 299, 310, 331-381, 476, 484, 522, 550`).
**Required:** correct 14 → 13 everywhere; state that 35 counts only the four `void`/`boolean` entry points and that the full write surface is larger (see R2-N2).

#### R2-N14: "10 methods / 14 call sites" counts a declaration and a non-`MultiShard` helper call
**Severity:** Medium
**Task / decision:** Current Code Findings (plan:257), blind-spot sweep (plan:1054)
**Evidence:** `rg -n 'multiShard\.(saveMeta|reset|refreshAllShards|updateClusterVersion)' dyn/src` → **12** hits, all in `ClusterxCommand.groovy` (`:279, 296, 338, 386, 976, 1018, 1053, 1069, 1106, 1241, 1265, 1410`) in **9** methods (`addslots`, `failover`, `flushslots`, `replicate`, `reset`, `saveconfig`, `setnodeid`, `setnodes`, `setslot`). The plan's 14 additionally counts `:1217` — `ensureLocalShardSlotsInitialized(mySelfShard)`, a helper call that mutates no `MultiShard` state — and `:1280`, which is the **method declaration** of `ensureLocalShardSlotsInitialized`, not a call site.
**Required:** "12 mutation call sites in 9 methods", plus the `ensureLocalShardSlotsInitialized` call at `:1217` listed separately as a re-init site.

#### R2-N15: `SlotHub` counter names are swapped and the increment set is incomplete
**Severity:** Medium
**Task / decision:** D13 (plan:156), Current Code Findings (plan:362), Task 7 `Files:` (plan:542)
**Evidence:** `src/main/java/io/velo/SlotHub.java:36` is `private static final AtomicLong POST_FAILURE_COUNT`; `:38` is `private static final AtomicLong HANDOFF_COUNT`. The plan says "**`HANDOFF_COUNT` and `POST_FAILURE_COUNT`** are `AtomicLong`s (`SlotHub.java:36, 38`)" — the reverse. `HANDOFF_COUNT.incrementAndGet()` is at `:109, :248, :306` (correct); `POST_FAILURE_COUNT.incrementAndGet()` is also at `:281, :300, :311`, which the plan's "incremented only on the three cross-thread dispatch branches" omits.
**Required:** swap the names; state the `POST_FAILURE_COUNT` increment set.

#### R2-N16: `SlotHub.invokeAll` range is wrong
**Severity:** Medium
**Task / decision:** "Already landed" table (plan:61)
**Evidence:** plan:61 cites `SlotHub.java:134-166` for `invokeAll`. Actual: declared at `:134`, closing brace at `:156`; `:168` is `wouldDispatchToForeignLoop`. The other five cited methods (`wouldDispatchToForeignLoop :168`, `aggregate :191`, `invokeToFuture :226`, `invokeFuture :330`, `invokeAllFuture :343`) are exact.
**Required:** `SlotHub.java:134-156`.

#### R2-N17: `BaseCommand` write-wrapper anchors are call sites, not declarations, and the overload set is larger
**Severity:** Medium
**Task / decision:** Task 10 `Files:` (plan:625)
**Evidence:** plan:625 lists "the four write wrappers `set` (`:1067`, `:1080`), `putToOneSlot` (`:1098`), `remove` (`:1115`), `removeDelay` (`:1124`)". Actual declarations: `set` ×3 at `:1055` (3-arg), `:1067` (4-arg), `:1079` (5-arg); `putToOneSlot` ×2 at `:1089`, `:1097` (both `protected`); `remove` at `:1114`; `removeDelay` at `:1123`. `:1080`, `:1098`, `:1115`, `:1124` are the `ShardStorage.*` **call** lines. Plus the unlisted `setNumber` (`:1016`) and `setCv` (`:1027`) wrappers.
**Required:** cite the declaration lines and enumerate all seven wrappers.

#### R2-N18: `Request.java:203-218` mixes a constant with a truncated method
**Severity:** Medium
**Task / decision:** D9 (plan:124)
**Evidence:** `src/main/java/io/velo/decode/Request.java:203` is `public static final byte SLOT_CAN_HANDLE_BY_ANY_WORKER = -1;`; `getSingleSlot()` is `:208-219`; the `return SLOT_CAN_HANDLE_BY_ANY_WORKER;` statement is at `:214`.
**Required:** `Request.java:203` (constant) and `:208-219` (`getSingleSlot`).

#### R2-N19: three `TestFieldAccessCheck` anchors are wrong
**Severity:** Medium
**Task / decision:** D12 (plan:150), Current Code Findings (plan:361), Task 6 (plan:513, plan:524)
**Evidence:**
- plan:513 cites `:1954-1975` as "`checkMethodAccess`'s early returns". The method is `:1954-2011` with **7** early returns at `:1964, :1969, :1973, :1977, :1982, :1994, :1999`; `:1954-1975` covers only the first three. (`:1972-1974`, cited at plan:150 and plan:361, is exact.)
- plan:150 and plan:524 cite `:354-356` as "already excludes `unresolvedFindings` from `execute`". `:354-356` is the javadoc tail plus `public static int execute(String[] args, PrintStream out, PrintStream err)`. The exclusion is at **`:381-383`**: `boolean hasIssues = !result.fieldFindings().isEmpty() \|\| (options.includeMethods() && !result.methodFindings().isEmpty()); return hasIssues ? 1 : 0;`.
- plan:524 says to apply "the **same** exclusions `checkPropAccess` applies (`isConcreteExternalType`, `GROOVY_DEFAULT_IMPORTS`)". `isConcreteExternalType` (`:1403-1412`) is used by `checkPropAccess` at `:1820`; `GROOVY_DEFAULT_IMPORTS` (`:320-321`) is used **only** at `:1565` inside `TypeResolver.resolveSimple` (`:1534`), reached indirectly.
**Required:** `:1954-2011` (or `:1954-2000` for the returns); `:381-383`; state that `GROOVY_DEFAULT_IMPORTS` is indirect.

#### R2-N20: `SlotHubCaptureCheck.exitCode` is understated and the `IntInsnNode` range is short
**Severity:** Medium
**Task / decision:** Current Code Findings (plan:352), "Already landed" table (plan:60), Task 5 Step 3 (plan:495)
**Evidence:** plan:352 says `run()`'s exit code "only fails on `poisoned` / `nonConverged`". `SlotHubCaptureCheck.java:1819` `return exitCode(report, LAST_POISONED, LAST_NON_CONVERGED);` and `:1832-1835`:
```java
return report.r1.isEmpty() && report.r2() == 0 && poisoned.isEmpty() && nonConverged.isEmpty() ? 0 : 1;
```
— four conditions, and the javadoc at `:1825` says so. Plan:60 cites `:786-796` for `IntInsnNode`; the block is `:786-799` (the switch closes at `:797`). Plan:495 asserts the other four defaults "cover opcode sets that are **exhaustive** for their node type" — an unverified claim about ASM's opcode space, with no enumeration of which opcodes each switch currently omits; Task 5 Step 5's only mitigation is "that is a real model gap and must be fixed in this task".
**Required:** correct the `exitCode` description; correct `:786-799`; enumerate the unhandled opcodes per node type before poisoning, or state how the executor identifies them.

#### R2-N21: N6 is in scope with no task, and N7 is 1/7 covered
**Severity:** Medium
**Task / decision:** In scope (plan:34), Task 4 (plan:453-475)
**Evidence:** plan:34 claims "**N1, N2, N3, N5, N6, N7** of `phase2_code_review.md`".
- **N6** (`/tmp/opencode/phase2_code_review.md:275-284`, "Overstated assertions in `SocketInspectorTest` and `ShardStorageTest`", Low) has **no task and no mention anywhere in the plan body** — `rg -n 'N6' docs/plans/2026-12-08-thread-ownership-phase3-plan.md` returns only plan:34 and plan:1017/1020/1073 (which are R1-N6, a different finding).
- **N7** (`:286-296`) has 7 sub-items; Task 4 covers only the 3 dead `BaseCommand` members. Still present in the tree and uncovered: `src/main/java/io/velo/command/DGroup.java:8` **and** `:13` (duplicate `import io.velo.SlotHub;` — verified); `src/main/java/io/velo/repl/ReplConsts.java:7-9` (orphaned `@deprecated` javadoc on an empty class body — verified); `src/main/java/io/velo/command/MGroup.java:687` `final var fallback = servicesSnapshot();` plus `:696` `SlotHub.invoke(slot, servicesSnapshot(), …)` (the double call — verified); the ~15 unused `oneSlot` / `dstOneSlot` / `srcOneSlot` locals in `BGroup.java:731`, `EGroup.java:214`, `MGroup.java:414, 480, 513, 695`, `PGroup.java:630, 663`, `SGroup.java:1426, 1530, 1705`, `ZGroup.java:1529, 1734, 2879`, `RGroup.java:1056-1057`, `BlockingList.java:515`; and the `BGroup.java:2199-2204, 2240-2244` `private static` delegates.
**Required:** either add tasks for N6 and the six remaining N7 sub-items, or narrow plan:34 to what the plan actually delivers.

#### R2-N22: `ShardStorage`'s class javadoc and `MyRDBVisitorEventListener`'s javadoc become false, and neither is in any `Files:`
**Severity:** Medium
**Task / decision:** Task 10 (plan:626), Task 1 Intent (plan:381)
**Evidence:** `src/main/java/io/velo/ShardStorage.java:27-28` states as fact: *"`SocketInspector.updateLastSetLsn` keeps being called exactly as before, and nothing here returns a binlog LSN or introduces a write attribution."* Both halves become false in Task 10. `src/main/java/io/velo/command/MyRDBVisitorEventListener.java:43` references `updateLastSetLsn` in prose. `ShardStorage.java:21` — the contract Task 1's Intent quotes — also changes meaning once `setNumber` / `getValueBytesByCv` are instrumented.
**Required:** add `ShardStorage.java:19-29` and `MyRDBVisitorEventListener.java:43` to Task 10's / Task 11's `Files:` as javadoc updates.

#### R2-N23: Task 11's "`getLastLsnBySlot()` returns `Map.copyOf(...)`" is a no-op
**Severity:** Medium
**Task / decision:** Task 11 (plan:667, plan:680)
**Evidence:** `src/main/java/io/velo/VeloUserDataInSocket.java:77-79` already reads `public @NotNull Map<Short, Long> getLastLsnBySlot() { return Map.copyOf(lastLsnBySlot); }`. No caller mutates the result (`rg` for `.put|.remove|.clear|.merge|.putAll|.compute` on the returned map → 0 hits); `MultiWorkerServerTest.groovy:765` types it as `List<Map<Short, Long>>` and `SocketInspectorTest.groovy:111` uses `def table`, so no spec asserts a concrete type or mutability.
**Required:** drop `:77-79` from the change list, or state that the only real change is the field type at `:72`.

#### R2-N24: Task 18 misses the `MultiShard` constructor path and the `throws IOException` contract
**Severity:** Medium
**Task / decision:** Task 18 (plan:883-885, plan:896)
**Evidence:** `initSlotsAgainAfterMultiShardLoadedOrChanged` has exactly 3 callers: `LocalPersist.java:448`, `MultiShard.java:287`, `ClusterxCommand.groovy:1289`. But `MultiShard.saveMeta(boolean)` (`:272-288`) is also reached from `addMySelfIfNeed(boolean)` (`MultiShard.java:125-145`, calling `saveMeta(bumpMyEpoch)` at `:143`), which is reached from the `MultiShard` **constructor** (`:96`) and from `reset()` (`:115`) — before slots are bound. The method declares `throws IOException` (`LocalPersist.java:517`) although its body cannot throw; `MultiShard.saveMeta` (`:272`) and `ClusterxCommand.groovy:1280` both declare it, so dropping it is a signature change across three sites.
**Required:** add `MultiShard.java:96, 115, 125-145, 143, 272` to Task 18's `Files:`; state the `throws IOException` decision; cite `LocalPersist.java:858` as the working precedent.

#### R2-N25: Task 13's cited design reference contains a fabricated anchor
**Severity:** Medium
**Task / decision:** Task 13 `Reference:` (plan:736), D9 (plan:124)
**Evidence:** plan:736 cites `docs/plans/2026-12-02-thread-ownership-model-design.md:487`, which says the timeout "uses the coordinator's `Reactor.delay` exactly as `WGroup.registerEventDrivenWait` does today (`:141-182`)". `rg -n 'registerEventDrivenWait' src dyn` → **no match**; `WGroup`'s methods are `parseSlots :52`, `handle :57`, `cmdWait :68`, `timeoutEventloop :206`, `countDistinctReplicas :232`. (`Reactor.getCurrentReactorOrNull()` itself is real — used at `SlotHub.java:108, 135`, `BaseCommand.java:1156`, `SocketInspector.java:931`, `AsyncReply.java:150`, `OneSlot.java:684`.)
**Required:** note that design `:487`'s `registerEventDrivenWait` citation is fabricated, and cite `WGroup.java:191-193` (today's `timeoutEventloop` + `loop.delay`) as the real precedent.

#### R2-N26: R1-N11's "sixteen anchor corrections" were not all applied, and one introduced a new error
**Severity:** Medium
**Task / decision:** Round 1 self-review (plan:1044, plan:1078), Task 4 (plan:458, plan:466), Task 13 (plan:733)
**Evidence:** plan:1044 claims `WGroup.java:206-217` → `:206-215` and `BaseCommand.java:983-990` → `:983-989`. Task 13's `Files:` (plan:733) still reads `:206-217` (`timeoutEventloop` is `:206-215`; `:216` is blank, `:217` is the `SlotTarget` javadoc). And `contain`'s real range is `:983-990` — `:990` is the closing brace — so the "correction" to `:983-989` made it wrong; plan:458 and plan:466 both carry `:983-989`.
**Required:** apply `:206-215` in Task 13; revert `:983-989` → `:983-990` in Task 4.

#### R2-N27: `ShardOpts` anchors
**Severity:** Low
**Task / decision:** D7 (plan:116), Current Code Findings (plan:369)
**Evidence:** `src/main/java/io/velo/ShardOpts.java:27-28` is the record header; the `socket` component is on **`:28`**, not `:27`. `:59` is `public ShardOpts withSocket(@Nullable ITcpSocket s)` — a factory method, not a component. The `@param socket` javadoc is at `:25`.
**Required:** `ShardOpts.java:28` (component) and `:59` (`withSocket`).

#### R2-N28: `ShardStorage` branch ranges and `mockAGroup` range are short
**Severity:** Low
**Task / decision:** Task 2 (plan:407), R1-N12 (plan:1049), Deferred scope (plan:67)
**Evidence:** the two `isOnDynTrainDictForCompression` blocks are `ShardStorage.java:529-541` and `:552-564` (plan says `:529-538` / `:552-562`; the dereferences at `:532-538` / `:554-562` are inside, so the claim is directionally right). `BaseCommand.mockAGroup` is `:372-393` (plan says `:372-391`); the 11-arg count is correct, and `compressLevel` at `:373` is never used in the body.
**Required:** `:529-541`, `:552-564`, `:372-393`.

#### R2-N29: five range-end anchors are off by one or two
**Severity:** Low
**Task / decision:** plan:102, plan:204, plan:209, plan:223, plan:215, plan:795, plan:242, plan:960
**Evidence:** `MultiShard.refreshAllShards` is `:193-213` (plan says `:193-211`); `MultiShard.updateClusterVersion` is `:223-239` (plan says `:223-238`); `Shard.master()` is `:138-145` (plan says `:138-146`); `MultiWorkerServer.checkClusterSlot` is `:376-426` (plan says `:376-425` — the three inner lines `:383`, `:397`, `:421` are exact); `LocalPersist.initSlotsAgainAfterMultiShardLoadedOrChanged`'s first-slot block is `:522-531` (plan says `:522-526`).
**Required:** apply the five corrected ranges.

#### R2-N30: `ClusterxCommand.groovy:1288` is wrong
**Severity:** Low
**Task / decision:** Current Code Findings (plan:254), Task 17 (plan:849)
**Evidence:** plan:254 quotes `1288: localPersist.ensureOneSlotInitialized(innerSlot as short)`. Actual: `ensureLocalShardSlotsInitialized` is `:1280-1290`; `localPersist.ensureOneSlotInitialized(innerSlot)` is at **`:1287`** and the argument is `innerSlot` with **no** `as short` cast; `:1289` `localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged()` is correct.
**Required:** `:1287`, argument `innerSlot`.

#### R2-N31: `BaseCommand.java:165-185` is mislabelled as the `BaseCommand.request` assignment range
**Severity:** Low
**Task / decision:** Task 10 Step 7 (plan:656)
**Evidence:** `:165-185` holds `resetContext`'s javadoc tail + body (`:165-178`) and the 3-arg constructor's javadoc + declaration (`:180-185`). There is no `request` field today; the three `request.getX()` reads are at `:175-177`. After Task 10 the assignment will land near `:174`, so the JaCoCo range is a guess.
**Required:** state the range as "to be recorded at execution time", as Task 16 Step 5 already does.

#### R2-N32: `scripts/slot_hub_capture_check.sh:48-51` and `build.gradle:154-156`
**Severity:** Low
**Task / decision:** D11 (plan:144), Architecture (plan:20), Checklist 17 (plan:969)
**Evidence:** `scripts/slot_hub_capture_check.sh:48-49` is the `--compile` path (`./gradlew :compileJava :compileGroovy -q`); `:50-51` is the stale/missing-class fallback running `:compileJava` only. The `exec java -cp "$PROJECT_DIR/build/classes/java/main:$GROOVY_JAR"` line is **`:88`** (invocation `:88-91`), and `:86-87` carries an in-script comment documenting the D4 option-(A) decision. `build.gradle:154-155` are the two `testImplementation` lines; `:156` closes `dependencies {`. The `jmh` block `:158-169` and its `1 / 1 / ['SlotCalc*']` defaults are exact.
**Required:** `:48-49` / `:50-51` / `:88`; `build.gradle:154-155`.

#### R2-N33: `BenchmarkBaseCommandSetGet` setup range is short by one
**Severity:** Low
**Task / decision:** Current Code Findings (plan:366), Task 8 (plan:565)
**Evidence:** `setup()` is `:64-105` (`@Setup(Level.Trial)` at `:64`, decl `:65`, closing brace `:105`); the owner/handler binding loop is `:79-88`. `:43`, `:52`, `:53`, `:118`, `:125` are exact.
**Required:** `:64-105`.

#### R2-N34: Task 5 Step 1(d) cannot be written as specified
**Severity:** Medium
**Task / decision:** Task 5 (plan:483, plan:487)
**Evidence:** plan:487 says "two `.class` files whose `superName` points at each other, asserting `extendsHandOffOwner` returns `true` (fail closed)". `src/main/java/io/velo/tools/SlotHubCaptureCheck.java:1276` is `private static boolean extendsHandOffOwner(org.codehaus.groovy.ast.ClassNode cn)` — it takes a **Groovy AST `ClassNode`**, not bytecode, and its only caller is `:1397`. A `.class`-file fixture cannot reach it. A direct assertion on a `private static` method is exactly what `AGENTS.md` forbids ("never call private or cross-package non-accessible methods from tests"), and no `@TestOnly` accessor is listed in `Files:`. The existing spec at `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy:272` (`'test the superclass chain walk decides the inherited member rule'`) exercises the guard **indirectly** via `scanGroovySources` with unresolvable superclasses — the pattern Task 5 should copy.
**Required:** rewrite Step 1(d) as an indirect `scanGroovySources` fixture (or list a `@TestOnly` accessor in `Files:`); note that a Groovy source whose superclass chain cannot be resolved is the reachable cycle, not two `.class` files.

#### R2-N35: Task 14's and Task 16's red steps cannot produce the asserted red
**Severity:** Medium
**Task / decision:** Task 14 Step 2 (plan:777), Task 16 Step 2 (plan:836)
**Evidence:** `src/test/groovy/io/velo/repl/cluster/` contains no `TopologyServiceTest.groovy` (verified: the directory holds `ClusterMigrationFailoverManualTest`, `ClusterMigrationStressManualTest`, `ClusterOperationProcessManualTest`, `ClusterxBase`, `MultiShardTest`, `MultiSlotRangeTest`, `NodeTest`, `ShardTest`, `SlotRangeTest`, `TmpForJsonTest`, plus `tmp/` and `watch/`), and `TopologyService` does not exist anywhere in `src/` or `dyn/`. `./gradlew :test --tests "io.velo.repl.cluster.TopologyServiceTest"` therefore fails Gradle with "No tests found for given includes" **before** any compilation — not with the `Expected: fail to resolve io.velo.repl.cluster.TopologyService — a compile / MissingPropertyException red` the plan asserts. Task 14 Step 1 lists the file as `(new)` but does not say it must be created before Step 2's command runs.
**Required:** state that Step 1 creates the spec file (and a minimal `TopologyService` stub if a `MissingPropertyException` red is wanted rather than a filter error), or change the asserted red.

#### R2-N36: the `resetForTest()` hook does not exist on `MultiWorkerServer`
**Severity:** Medium
**Task / decision:** D2 (plan:92), Checklist 9 (plan:961), Task 14 Step 3 (plan:778)
**Evidence:** `src/main/java/io/velo/MultiWorkerServer.java:1252-1253` — `@Override protected void onStop() throws Exception {` — a real hook. `rg -n 'resetForTest'` finds it only on `src/main/java/io/velo/acl/AclUsers.java:102`, `src/main/java/io/velo/persist/LocalPersist.java:816` and `src/main/java/io/velo/repl/v2/RoleController.java:224` (plus ~30 `ClusterxCommandTest.groovy` callers). There is no `MultiWorkerServer.resetForTest()`, and `TopologyService` has no host class yet.
**Required:** state which existing `resetForTest()` the writer executor is shut down from (most plausibly `LocalPersist.resetForTest` at `:816`, since `TopologyService` would hang off `LocalPersist.getMultiShard()` at `:778`), or add one.

#### R2-N37: Task 7's "25 two-bound-worker specs" is asserted without a command, and Step 3 covers 3 of them
**Severity:** Medium
**Task / decision:** D13 (plan:160), Task 7 (plan:538, plan:551-555)
**Evidence:** plan:160 and plan:538 assert "the 25 two-bound-worker specs" read `SlotHub.handoffCount()` via `MultiWorkerTestHarness.groovy:253-255` (that anchor is exact). The plan gives no command that produces 25. Task 7 Step 3 runs only `MGroupTest`, `SGroupTest`, `DGroupTest` — three of the asserted 25 — so the regression guard does not actually protect the claim.
**Required:** add `rg -l 'handoffCount' src/test dyn/test | wc -l` (or the real enumeration) to Task 7 Step 1, and either run all of them or state that three is a deliberate sample.

#### R2-N38: the plan omits three large-plan lead sections and has no `## Open Review Question`
**Severity:** Medium
**Task / decision:** plan structure
**Evidence:** `doc/skills/velo-design-plan/templates/plan.md:13` — "Large plans insert here: `## Current Behavior` / `## Target Behavior` / `## Command Path Audit` / `## Open Review Question`". The plan's top-level headings are `## Scope`, `## Decisions`, `## Current Code Findings`, `## Tasks`, `## Review Checklist`, `## Review Feedback`, `## Validation status` — none of the four. `## Current Code Findings` satisfies the Compliance Gate (`SKILL.md:27`), but for a 19-task plan touching 13+ production files and 35+ write sites the missing **Command Path Audit** is material: my blind-spot sweep found ~60 unlisted production and spec sites (R2-N2, R2-N3, R2-N5, R2-N6, R2-N8).
**Required:** add `## Current Behavior`, `## Target Behavior`, `## Command Path Audit` and `## Open Review Question`.

#### R2-N39: the plan contradicts itself on how many decisions need a human ruling, and no open questions are enumerated for the human
**Severity:** Medium
**Task / decision:** plan:75 vs Checklist 20 (plan:972); D1, D11, D12, D14
**Evidence:** plan:75 — "**D1, D11 and D12 are the three that need a human ruling before execution**". Checklist 20 (plan:972) — "**D11 and D12 are the two the plan flags as needing a human ruling**". D1's own heading (plan:77) says "**(needs a human ruling)**". There is no `## Open Review Question` section, so the questions the human is expected to answer are scattered across four `### D…` subsections and one Checklist item.
**Required:** reconcile the count; add a single `## Open Review Question` list with the exact question, the options, the plan's provisional ruling and the evidence for each of D1, D11, D12, D14.

#### R2-N40: D15's lambda-inference hazard is stated as an invariant but not enumerated
**Severity:** Low
**Task / decision:** D15 (plan:181), Task 10 Step 3 (plan:642), Checklist 21 (plan:973)
**Evidence:** plan:643 correctly verifies that none of the ten `dyn/src` `as ShardFn` closures calls a `ShardStorage` write (`rg -n 'ShardStorage' dyn/src` → 0 matches — confirmed). But D15 option (a) makes ~20 `save*` / `get*` twins return `long`, and every `SlotHub.invoke` lambda whose `T` was inferred from a `void` call now infers `Long`. Checklist 21 states the invariant without listing the lambda sites; examples: `BGroup.java:763` (`ctx -> storeBitopResult(ctx, opts, dstS, computeBitop(...))`), `RGroup.java:1122` (`moveDstCallback`), `GGroup.java:772-776` (explicit `return null` — safe), `SGroup.java:1586-1590`, `ZGroup.java:1326 / 1979 / 2947`, `DGroup.java:320-326` (`T = ArrayList<Boolean>` — breaks, see R2-N1).
**Required:** enumerate the affected `SlotHub.invoke` / `invokeAll` / `post` lambda sites in Task 10's `Files:` or in a Command Path Audit.

### Blind-spot sweep

Swept with `rg` over `src/main`, `src/main/groovy`, `src/test`, `dyn/src`, `dyn/test`, `segment_common`, `segmentweb`, `scripts`, `build.gradle`, `src/jmh`. **Found (all folded into the findings above):**

- **Other production callers of the symbols the plan changes:** `ShardStorage.setNumber` / `setCv` callers (`ShardStorage.java:288, 476, 484`; `BaseCommand.java:1017, 1028`; `RGroup.java:456`; `CGroup.java:692`; `DGroup.java:459, 483, 498`) and 15 internal recursive calls — R2-N2. `ShardStorage.remove`'s boolean consumers (`DGroup.java:303-305, 312, 321, 323, 341-342`; `BaseCommand.java:1114-1115`) — R2-N1. `XGroup.java:77-82`, `BaseCommand.from` `:400-423`, `BaseCommand.execute` `:500-533` — R2-N3. `MultiShard.addMySelfIfNeed` `:125-145` and the constructor `:96` — R2-N24. `LocalPersist.firstOneSlot` `:685-697` — R2-N9.
- **Other specs that assert on the fields the plan deletes or renames:** `WGroupTest.groovy` 14 `updateLastSetLsn` sites (plan names 1); `SocketInspectorTest.groovy:43, 106-108, 123`; `BlockingListTest.groovy:329-332`; `ShardStorageTest.groovy:169-187, 216-232` (`'test set updates the socket last set lsn'` — its whole premise dies in Tasks 10–11, and the plan mentions `:228` only as "reads `getLastLsnBySlot()`"); `CrossSlotLsnTest.groovy:45` and `ShardStorageTest.groovy:357` call `SGroup.saveRedisSet`; `BlockingZSetTest.groovy` has 12 `ZGroup.saveRedisZSet` calls and `GGroupTest.groovy:881` one `saveRedisGeo` call — none in Task 10's `Files:` or its 20-suite regression command.
- **Reflection-based assertions:** exactly 4 target `VeloUserDataInSocket` — `VeloUserDataInSocketTest.groovy:125-126` and `DownstreamRegistryTest.groovy:1100-1101` (both in the plan), plus `:98` (`connectedTimeMillis`) and `:121` (a 20-name `isVolatile` list at `:99-120`) which the plan does not mention but which the `HashMap` change does not affect. `getDeclaredFields` is used **nowhere** in `src/test` or `dyn/test`, so no spec asserts a field *set*. No spec reflects on `BaseCommand`.
- **`dyn/src` and `dyn/test` Groovy sites:** `ClusterxCommand.groovy:1099` (`multiShard.shards <<`), 12 unlisted epoch reads, 14 unlisted `mySelfShard()` readers, 25 unlisted migration-flag sites — R2-N6. All 10 `as ShardFn` closures verified to call no `ShardStorage` write (`rg -n 'ShardStorage' dyn/src` → 0). The two two-bound-worker specs cited at plan:867 (`dyn/test/io/velo/command/ClusterxCommandTest.groovy:2374`, `ManageCommandTest.groovy:1235`) are exact.
- **Submodules:** `rg -n 'ShardStorage|BaseCommand|MultiShard|SocketInspector|VeloUserDataInSocket|WGroup|SlotHub|LocalPersist|OneSlot' segment_common segmentweb` → no match. Nothing to migrate.
- **Scripts:** `scripts/slot_hub_capture_check.sh`, `scripts/test_field_access_check.sh` (102 lines, `--include-methods` / `--no-color` forwarded to the Java tool at `TestFieldAccessCheck.java:393-455`), `scripts/jacoco_cover.py` (197 lines, argparse `<class> <start> <end> [--src] [--dir]` at `:176-181`) all exist and accept the arguments the plan uses.
- **Design Phase 3 exit criteria (`docs/plans/2026-12-02-thread-ownership-model-design.md:457`):** "No monitor on `checkClusterSlot`" → Task 15 delivers it (though 14 Groovy `mySelfShard()` readers and 12 epoch reads stay on the monitor — R2-N6); "multi-slot `WAIT` test green" → Task 13; "old socket write fields removed" → already landed at `1797918b`. The design cell also lists `TopologyService`, `MigrationState`, `WriteAttribution` on `Request`, the `wait` barrier, per-slot `WAIT` and the `lastSet*` removal — the last three are correctly excluded as already landed.
- **`--tests` filter existence:** all 47 fully-qualified names in the plan's validation commands resolve to a real Spock `Specification`, **except** `io.velo.repl.cluster.TopologyServiceTest`, which does not exist (R2-N35). `io.velo.SlotHubCaptureCheckTest` is at package `io.velo` (not `io.velo.tools`) and `io.velo.tools.TestFieldAccessCheckTest` at `io.velo.tools` — both match the plan's filters. `src/test/java/io/velo/SlotHubCaptureFixture.java` exists. `dyn/test` is on the root test source set (`build.gradle:45`).

### Verdict

**not safe to execute**

Twelve Blocking findings. The five that most change the plan's shape: **R2-N1** (`remove`'s `boolean` contract cannot become `long` without breaking `DEL`'s reply), **R2-N2** (the write surface is six entry points, not four), **R2-N3** (`BaseCommand.request` is `null` on every path that runs), **R2-N6** (Task 17's `Files:` omits the Groovy sites that keep the topology race alive), and **R2-N9** (Task 18's `firstOneSlot()` re-enters the monitor it is meant to remove). **R2-N4** additionally breaks the Bug 96.4 gate that Checklist 4 promises to keep green.

The plan's *decisions* are largely sound — D1 (consistent with Phase 2's D7 = (b) at `phase2-plan:355`), D2/D3/D5/D6/D8/D9/D14/D15 (all consistent with the design), D10 (correctly re-ruled away from the shape Phase 2's D13 rejected at `phase2-plan:443`), D11 (consistent with the in-script comment at `slot_hub_capture_check.sh:86-87`), D12, D13 (consistent with the deliberate in-code comment at `SlotHub.java:55-62`). The defects are in the *execution surface*: the anchor set is mechanically clean but semantically wrong in ~40 places, the write/reader inventories are incomplete, and three tasks (5, 14, 16) have red steps that cannot produce the red they assert.

Per `SKILL.md:43`, every revision requires re-review. This plan has had one self-review round; the Phase 2 plan needed six. Round 3 should re-verify R2-N1..R2-N12 against the revised plan before any execution.

---

## Revision 2 — Response to Round 2 (AI agent 1, 2026-12-08)

All 40 findings (`R2-N1` … `R2-N40`) were re-verified against the tree at `1797918b` before responding. Every code fact below was read with `sed -n` / `rg` / `git show 1797918b:<path>`; **no build, test or benchmark was run, and no file other than this plan was modified.**

### Method and baseline

- **Baseline is `1797918b`, not the working tree.** `git diff --name-only 1797918b` (excluding the two submodules) returns exactly three tracked files: `.opencode/agents/MiniMax3.1.md`, `doc/bug_reviews/STATE.md`, and `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md` (+290 lines, one `@@ -1149,0 +1150,290 @@` hunk). **Every `src/`, `dyn/`, `scripts/`, `build.gradle`, `doc/design/` and `docs/plans/` anchor in this plan is therefore valid in both HEAD and the working tree**; only the `bug_97` doc differs, and R2-N11 is about exactly that.
- **Counts were re-derived, not copied.** Where Round 2 gave a number, I re-ran the command; where Round 2's own number was wrong, I used mine and say so (`BlockingZSetTest` has **11** `saveRedisZSet` lines, not 12; `BGroup.java:2240-2245`, not `:2240-2244`).
- **Three anchor errors that Round 2 did not catch were found and fixed** (see "Defects this revision found that Round 2 missed").

### Findings table

| ID | Severity | Disposition | What changed | Evidence |
|---|---|---|---|---|
| **R2-N1** | Blocking | **fixed** | New **D16**: `ShardStorage.remove` returns `public record RemoveResult(boolean removed, long lsn)`; `BaseCommand.remove` keeps `public boolean`; `DGroup`'s cross-slot lambda becomes `ArrayList<RemoveResult>`. Task 10 gains a `DEL`-with-binlog-off spec. This is an explicit **deviation from design `:479`**'s "returns a primitive `long`", recorded as such. | `ShardStorage.java:644` (`boolean`, javadoc `:642`); `BaseCommand.java:1114-1116`; `DGroup.java:303-305, 312, 321, 323, 341-342, 348`; `ShardStorageTest.groovy:180, 185` (unchanged — the wrapper stays `boolean`) |
| **R2-N2** | Blocking | **fixed** | D15 rebuilt: **six** write entry points (`set :402`, `setCv :284`, `setNumber :324`, `putToOneSlot :622`, `remove :644`, `removeDelay :668`), **15** internal recursive calls, `set`'s big-string branch (`:457`/`:458`/`:464`, which bypasses `putToOneSlot`), and the three bypass branches. Task 10 gains `test every numeric and big string write returns an lsn`. | `ShardStorage.java:288, 299, 310, 331-381, 457-464, 476-485, 522, 550`; `BaseCommand.java:1016-1017, 1027-1028`; `CGroup.java:692`; `RGroup.java:456`; `DGroup.java:459, 483, 498` |
| **R2-N3** | Blocking | **fixed** | New **D17**: the full set/null/copy table for `BaseCommand.request` (`resetContext` set, `init(2-arg)` set, `init(1-arg)` null, `execute` null, `from` copy, `XGroup.java:79` → 2-arg `init`, `@TestOnly attachRequestForTest`). Task 10 Step 1(a) is rewritten to attach a `Request`, and Step 1(g) pins the no-stale-attribution property. | `XGroup.java:77-82`; `BaseCommand.java:400-423, 429-441, 500-533, 797-803`; `RequestHandler.java:200-214, 247, 570, 579, 611`; `BaseCommandTest.groovy:1414`; `PGroupTest.groovy:638` |
| **R2-N4** | Blocking | **fixed** | New **D18**: `RGroup.moveDstCallback` returns `long`; a new `SocketInspector.applyWriteAttributionOnNetWorker(ITcpSocket, short, long)` hops to the socket's own `netWorkerEventloop` (or records inline for a spec mock); `BlockingList`'s two posted lambdas call it. `BlockingListTest.groovy:303-332` is now in Task 10's and Task 11's `Files:` and in every regression command from Task 10 on. | `BlockingListTest.groovy:329, 330, 331, 332`; `BlockingList.java:519-522, 568-571`; `RGroup.java:777-802, 800, 1119-1133`; `VeloUserDataInSocket.java:342`; `SocketInspector.java:556-572, 914-916`; `SocketInspectorTest.groovy:31-36` |
| **R2-N5** | Blocking | **fixed** | All **14** `WGroupTest` seeding sites enumerated; `VeloUserDataInSocketTest.groovy:30, 38` added as a **third** untyped-receiver bypass and correctly labelled (a dynamic property read, not a reflection assertion — the reflection assertions are `:125-126`); `SocketInspectorTest.groovy:117` added to Task 12's `Files:`; Checklist 23 extended; Task 11's static gate gains `rg -n '\.lastLsnBySlot' src/test dyn/test`. | `WGroupTest.groovy:159, 180, 193, 207, 229, 246, 256, 258, 272, 351, 352, 363, 364, 374`; `VeloUserDataInSocketTest.groovy:30, 38, 39, 125-126`; `SocketInspectorTest.groovy:117` |
| **R2-N6** | Blocking | **fixed** | Task 17's `Files:` and the Command Path Audit now enumerate the whole Groovy surface: the private-`shards` **write** at `ClusterxCommand.groovy:1099` plus 10 reads, 14 `mySelfShard()` readers, 10 epoch reads at 5 ranges, 30 `ClusterxCommand` + 7 `ManageCommand` migration-flag sites incl. the four-field RMW at `:755-764`. D4's rationale corrected: `getShards()` has **zero** external callers; the leak is Groovy property access. Task 17 gains 3 new specs (d)/(e)/(f). | `ClusterxCommand.groovy:262, 283, 317, 365, 507, 525-531, 537-538, 540, 570-571, 595, 601, 633, 681, 691-692, 721, 755-764, 815, 840, 845, 860, 887, 929, 941, 1015, 1090, 1099, 1199-1200, 1317-1318, 1322, 1350, 1393-1394, 1399-1400, 1405-1406, 1446-1447, 1543, 1607`; `ManageCommand.groovy:595, 597, 599-601, 615, 616, 682, 683, 689, 702`; `MultiShard.java:64-66, 175`; `TmpForJson.java:17` |
| **R2-N7** | Blocking | **fixed** | D10 rewritten to be verifiable: instrumented set = **all 11** entry points (the 9 guarded + `loadBigStringBody` + `putToOneSlot`), with a table of declaration/guard/recorder lines; the recorder also records the site so a third mismatch is *identifiable*; an explicit four-branch decision rule for a count ≠ 2; and a new spec `test every shard storage entry point records a mismatch`. Task 3's `Files:` and Step 3 now agree (11, not 8-or-9). | `ShardStorage.java:96, 98, 138, 168, 170, 233, 235, 257, 258, 284, 286, 324, 326, 402, 404, 622, 644, 645, 668, 669`; `MyRDBVisitorEventListener.java:95, 96, 139, 140, 170, 172`; `/tmp/opencode/phase2_code_review.md:249, 252` |
| **R2-N8** | Blocking | **fixed** | New **D19**: `ShardView` is a **request-path reader view**, `Shard` stays the control-plane object, `getShardBySlot`/`mySelfShard` keep returning the live `Shard`. **The 4 identity assertions and all 79 `.shards` / `getShards()` spec references are explicitly NOT modified**, and are listed in Task 14's `Files:` as read-only context with the equality contract a future migration would use. | `MultiShardTest.groovy:25, 26, 27, 67` (+51, 64, 65, 70, 77, 80, 82, 87, 88, 95, 103-106, 115-121, 144, 174, 180, 187, 188); `LocalPersistTest.groovy:136, 143, 605`; `MultiWorkerServerTest.groovy:1733, 1763-1764, 1783, 1788, 1832`; `ClusterxCommandTest.groovy` (37 sites) |
| **R2-N9** | Blocking | **fixed** | New **D20**: `firstOneSlot()` is resolved **once on the writer thread before the fan-out** and passed in as a `short`; `applyFirstSlotDynConfig(OneSlot)` is extracted and called **inline** when `firstOneSlot()` is `null` or `initializedSlotNumbers()` is empty (so `aggregate`'s empty-array short-circuit cannot drop it); `FGroupTest` and `MultiWorkerServerTest` added to Task 18's regression command; two new specs (c)/(d) pin the null case and the no-monitor property. `LocalPersist.java:858` cited as the working precedent. | `LocalPersist.java:517-532, 522-531, 524-530, 685-697, 695, 858`; `SlotHub.java:191-210, 193-198, 203, 343-346`; `FGroupTest.groovy:284, 302`; `MultiWorkerServerTest.groovy:1463, 1896-1927` |
| **R2-N10** | Blocking | **fixed** | Task 20's doc-sync is rewritten against the **real** content of `doc/design/11_multithreading_design.md`: the pattern list at `:195-200`, `### Pipeline Barriers` at `:259-267`, `## Invariants For New Multithreaded Code` at `:316-332`. The vacuous gate is replaced by three `rg` assertions on the **new** sentences plus a length assertion (`wc -l` > 338). | `doc/design/11_multithreading_design.md:195-200, 197, 198, 199, 200, 259-267, 263-264, 316-332, 326, 328, 332` (338 lines; zero hits for `saveMeta|MultiShard|lastLsnBySlot|checkClusterSlot|updateLastSetLsn`) |
| **R2-N11** | Blocking | **fixed** | The two fabricated anchors are removed from the "Already landed" table and replaced by an explicit statement that at `1797918b` the file is 1149 lines and `:1196` / `:1386` exist only in the uncommitted working tree, plus HEAD-resident evidence for the Bug 97.4 point fix. Task 17's `Reference:` is annotated the same way. Checklist 2 gains the baseline note. | `git show 1797918b:doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md \| wc -l` → `1149`; `git diff -U0` → `@@ -1149,0 +1150,290 @@`; HEAD-resident `:1065, 1094-1098, 133-180, 230-270, 508, 684, 743` all verified |
| **R2-N12** | Blocking | **fixed** | `MultiWorkerServer.java:751-757` / `:756` → **`:751-759`** / **`:758`**, and the design doc's already-correct range is cited. | `MultiWorkerServer.java:751` (`isConnectionStateCommand`), `:758` (`\|\| "wait".equals(cmd);`), `:759`; `doc/design/11_multithreading_design.md:264` |
| **R2-N13** | Medium | **fixed** | "35 sites / 14 files" corrected everywhere to **39 external sites across 14 files** (35 in 13 files + 4 `setCv`/`setNumber`, `CGroup.java` being the 14th), with the per-file breakdown. | `rg -n 'ShardStorage\.(set\|putToOneSlot\|remove\|removeDelay)\(' src/main dyn/src` → 35 lines in 13 files; `rg -n 'ShardStorage\.(setCv\|setNumber)\(' src/main dyn/src` → 4 lines |
| **R2-N14** | Medium | **fixed** | "10 methods / 14 call sites" → **12 `MultiShard` mutation call sites in 9 methods**, with `ensureLocalShardSlotsInitialized`'s helper call at `:1217` and its declaration at `:1280-1290` listed separately. | `rg -n 'multiShard\.(saveMeta\|reset\|refreshAllShards\|updateClusterVersion)' dyn/src` → 12 hits, all in `ClusterxCommand.groovy` |
| **R2-N15** | Medium | **fixed** | Counter names un-swapped (`POST_FAILURE_COUNT` `:36`, `HANDOFF_COUNT` `:38`) and the `POST_FAILURE_COUNT` increment set (`:281, :300, :311`) added, in D13, Current Code Findings and Task 7's `Reference:`. | `SlotHub.java:36, 38, 109, 248, 281, 300, 306, 311` |
| **R2-N16** | Medium | **fixed** | `SlotHub.invokeAll` `:134-166` → **`:134-156`**. | `SlotHub.java:134` (decl), `:156` (closing brace), `:168` (`wouldDispatchToForeignLoop`) |
| **R2-N17** | Medium | **fixed** | Task 10's `Files:` now cites the **seven** wrapper **declarations** (`set` ×3 at `:1055, 1067, 1079`; `putToOneSlot` ×2 at `:1089, 1097`; `remove` `:1114`; `removeDelay` `:1123`; plus the omitted `setNumber` `:1016` and `setCv` `:1027`) and marks `:1080, 1098, 1115, 1124` as the call lines. | `BaseCommand.java:1016, 1017, 1027, 1028, 1055, 1067, 1079, 1080, 1089, 1097, 1098, 1114, 1115, 1123, 1124` |
| **R2-N18** | Medium | **fixed** | `Request.java:203-218` → **`:203`** (the constant) and **`:208-219`** (`getSingleSlot`, returning at `:214`). | `Request.java:203, 208-219, 214` |
| **R2-N19** | Medium | **fixed** | `checkMethodAccess` `:1954-1975` → **`:1954-2011`** with all 7 early returns listed; the `unresolvedFindings` exclusion re-anchored to `:381-383` **and** corrected in substance (it is structural — `execute` never reads `unresolvedFindings`, not a filter); `GROOVY_DEFAULT_IMPORTS` stated as **indirect** (used only at `:1565` inside `resolveSimple` `:1534`). | `TestFieldAccessCheck.java:355, 381-383, 393, 1403-1412, 1534, 1565, 1820, 1954-2011, 1964, 1969, 1972-1974, 1977, 1982, 1994, 1999, 320-321` |
| **R2-N20** | Medium | **fixed** | `exitCode` described as **four** conditions (`:1832-1835`, javadoc `:1825`, `run()` at `:1819`); `IntInsnNode` `:786-796` → **`:786-799`**; Task 5 Step 3 now requires an **opcode scan per node type** before poisoning, and states that a stack-neutral opcode reaching a `default` gets an explicit case rather than a poison. | `SlotHubCaptureCheck.java:755, 780, 786-799, 795, 807-818, 814, 969, 1819, 1825, 1832-1835` |
| **R2-N21** | Medium | **fixed** | Scope narrowed to N1/N2/N3/N5 + **three of N7's seven** sub-items; **new Task 4b** covers the duplicate `DGroup` import, the orphaned `ReplConsts` javadoc and the double `MGroup` `servicesSnapshot()`; N6 and the other four N7 sub-items are recorded as **deferred with reasons** in "Deferred scope". | `/tmp/opencode/phase2_code_review.md:275-284` (N6), `:286-296` (N7); `DGroup.java:8, 13`; `ReplConsts.java:7-9`; `MGroup.java:687, 696`; `BGroup.java:2199-2204, 2240-2245` |
| **R2-N22** | Medium | **fixed** | `ShardStorage.java:19-29` (class javadoc) and `MyRDBVisitorEventListener.java:43` (javadoc) added to Task 10's `Files:` as javadoc updates. | `ShardStorage.java:19-29` ("`SocketInspector.updateLastSetLsn` keeps being called exactly as before, and nothing here returns a binlog LSN"); `MyRDBVisitorEventListener.java:43` |
| **R2-N23** | Medium | **fixed** | Task 11's `VeloUserDataInSocket` change list is **emptied**: `:77-79` already returns `Map.copyOf(...)`, no caller mutates it, and under D21 the field stays a `ConcurrentHashMap` — so the two reflection assertions need no change. | `VeloUserDataInSocket.java:72, 77-79, 87-89, 94-96`; `VeloUserDataInSocketTest.groovy:125-126`; `DownstreamRegistryTest.groovy:1100-1101`; `MultiWorkerServerTest.groovy:779`; `SocketInspectorTest.groovy:111` |
| **R2-N24** | Medium | **fixed** | Task 18's `Files:` gains the `MultiShard` constructor path (`:93-97`, `loadMeta()` `:95`, `addMySelfIfNeed(true)` `:96`), `addMySelfIfNeed` (`:125-145`, `saveMeta(bumpMyEpoch)` `:143`), `reset` (`:105-123`, `addMySelfIfNeed(!isResetEpoch)` `:115`) and `saveMeta(boolean)` (`:272-288`); the `throws IOException` decision is ruled (keep it) and `LocalPersist.java:858` is cited as the working precedent. | `MultiShard.java:93-97, 95, 96, 105-123, 115, 125-145, 143, 272-288`; `LocalPersist.java:448, 517, 858`; `ClusterxCommand.groovy:1280, 1289` |
| **R2-N25** | Medium | **fixed** | Task 13's `Reference:` now states that design `:487`'s `WGroup.registerEventDrivenWait` citation is **fabricated** (`rg -n 'registerEventDrivenWait' src dyn` → no match) and cites the real precedent `WGroup.java:190-195` (`loop.delay`) plus the six real `Reactor.getCurrentReactorOrNull()` production sites. | `docs/plans/2026-12-02-thread-ownership-model-design.md:487`; `WGroup.java:52-54, 57-63, 68-198, 190-195, 206-215, 232`; `SlotHub.java:108, 135`; `BaseCommand.java:1156`; `SocketInspector.java:931`; `AsyncReply.java:150`; `OneSlot.java:684` |
| **R2-N26** | Medium | **fixed** | Task 13's `:206-217` → **`:206-215`**; Task 4's `:983-989` reverted to **`:983-990`** (the closing brace is `:990`). | `WGroup.java:206-215` (`:216` blank, `:217` the `SlotTarget` javadoc); `BaseCommand.java:983-990` |
| **R2-N27** | Low | **fixed** | `ShardOpts.java:27, 59` → **`:28`** (the `socket` component) and **`:59`** (`withSocket`), with the record header `:27-28` and the `@param socket` javadoc `:25` named. | `ShardOpts.java:25, 27-28, 28, 59` |
| **R2-N28** | Low | **fixed** | Task 2's branches `:529-538` / `:552-562` → **`:529-541`** / **`:552-564`**; `mockAGroup` `:372-391` → **`:372-393`**. | `ShardStorage.java:529-541, 532-538, 552-564, 554-562`; `BaseCommand.java:372-393` |
| **R2-N29** | Low | **fixed** | `refreshAllShards` `:193-213`; `updateClusterVersion` `:223-239`; `Shard.master()` `:138-145`; `checkClusterSlot` `:376-426`; `LocalPersist` first-slot block `:522-531`. | `MultiShard.java:193-213, 223-239`; `Shard.java:138-145`; `MultiWorkerServer.java:376-426, 383, 397, 421`; `LocalPersist.java:522-531` |
| **R2-N30** | Low | **fixed** | `ClusterxCommand.groovy:1288` → **`:1287`**, and the `as short` cast removed from the excerpt. | `ClusterxCommand.groovy:1280-1290, 1287, 1289` |
| **R2-N31** | Low | **fixed** | Task 10 Step 7's `BaseCommand.java:165-185` JaCoCo range replaced by "recorded at execution time", with the reason stated. | `BaseCommand.java:165-178` (`resetContext` javadoc tail + body), `:180-185` (3-arg ctor javadoc + declaration); the three `request.getX()` reads are `:175-177` |
| **R2-N32** | Low | **fixed** | `slot_hub_capture_check.sh:48-51` split into `:48-49` (`--compile`) / `:50-51` (fallback) / `:88-91` (`exec java -cp`) / `:86-87` (the D4 comment); `build.gradle:154-156` → **`:154-155`**. | `scripts/slot_hub_capture_check.sh:48-49, 50-51, 86-87, 88-91`; `build.gradle:154-155, 156, 158-169` |
| **R2-N33** | Low | **fixed** | `BenchmarkBaseCommandSetGet.java:64-104` → **`:64-105`**, with the binding loop `:79-88` named. | `BenchmarkBaseCommandSetGet.java:43, 52, 53, 64-105, 79-88, 118, 125` |
| **R2-N34** | Medium | **fixed** | Task 5 Step 1(d) rewritten as an **indirect** `scanGroovySources` fixture (an unresolvable superclass chain is the reachable "cycle"), copying the existing spec's pattern; no `@TestOnly` accessor is added. | `SlotHubCaptureCheck.java:1276, 1281-1284, 1283, 1397`; `SlotHubCaptureCheckTest.groovy:272` (`'test the superclass chain walk decides the inherited member rule'`), `:286-296` |
| **R2-N35** | Medium | **fixed** | Task 14 Step 1 now **creates `TopologyServiceTest.groovy` before** Step 2's command runs, and the asserted red is restated as a `MissingPropertyException` on the new spec rather than a filter error. Task 16 says the same. | `src/test/groovy/io/velo/repl/cluster/` contains no `TopologyServiceTest.groovy`; `rg -n 'class TopologyService' src dyn` → no match |
| **R2-N36** | Medium | **fixed** | D2, Checklist 9 and Task 14 Step 3 now say the writer executor is shut down from `MultiWorkerServer.onStop()` (`:1252-1253`) and `LocalPersist.resetForTest()` (`:816`), and explicitly that **no `MultiWorkerServer.resetForTest()` exists and none is added**. | `MultiWorkerServer.java:1252-1253`; `AclUsers.java:102`; `LocalPersist.java:816`; `RoleController.java:224` |
| **R2-N37** | Medium | **fixed** | Task 7 Step 1 now **produces** the 25 with `rg -l 'handoffCount' src/test dyn/test \| wc -l` → 26 (minus the harness helper = 25 spec files) and records the list; the two assertion forms (growth `> before` in the command specs, exact `== before` / `== before + 3` in `SlotHubTest`) are named; Step 4 now runs the **full 25-file set** with an explicit fallback if only three are run. | `MultiWorkerTestHarness.groovy:253-255`; `MGroupTest.groovy:905, 914`; `SGroupTest.groovy:3420, 3429`; `DGroupTest.groovy:808, 817`; `SlotHubTest.groovy:447, 462, 475, 497, 517, 538`; `SlotHub.java:60-61` |
| **R2-N38** | Medium | **fixed** | All four large-plan lead sections added: `## Current Behavior`, `## Target Behavior`, `## Command Path Audit` (9 sub-sections, the material one) and `## Open Review Question`. | `doc/skills/velo-design-plan/templates/plan.md:13`; `doc/skills/velo-design-plan/SKILL.md:23` |
| **R2-N39** | Medium | **fixed** | The contradiction is resolved: "**D1, D11 and D12 are the three** that need a human ruling" (Decisions preamble) and Checklist 20 now says the same, with D14 named as the fourth decision ruled by measurement. The three questions are enumerated once in `## Open Review Question` with options, provisional ruling and evidence. | plan `## Decisions` preamble; Checklist 20; `## Open Review Question` Q1/Q2/Q3 |
| **R2-N40** | Low | **fixed** | D15 now carries a **table of the affected `SlotHub` lambda sites** with a per-site break/no-break verdict, and Task 10's `Files:` lists them; Checklist 21 references the table. | `DGroup.java:320-326` (breaks — `ArrayList<Boolean>`); `BGroup.java:762-763` (breaks); `RGroup.java:1122` (breaks); `GGroup.java:772-776`; `SGroup.java:1586-1593`; `ZGroup.java:1324-1327, 1978-1980, 2946-2948`; `MyRDBVisitorEventListener.java:95-97, 139-141, 170-173` |

### Defects this revision found that Round 2 missed

Round 2's anchor audit was reported as mechanically clean with ~40 semantic errors. Re-running it myself found **three further errors in the plan body that Round 2 did not flag**, all fixed here:

1. **The ten `dyn/src` `as ShardFn` anchors were wrong.** Revision 1 cited `ClusterxCommand.groovy:589, 704, 1032, 1429, 1509` / `ManageCommand.groovy:614, 696, 1090, 1146` / `InfoCommand.groovy:376`. The real sites are `ManageCommand.groovy:618, 705, 1092, 1149` / `ClusterxCommand.groovy:625, 707, 1035, 1486, 1521` / `InfoCommand.groovy:380` (`rg -n 'as ShardFn' dyn/src`). Corrected in D15, Task 10 Step 3, Task 17 Step 3 and the Command Path Audit.
2. **`MultiWorkerTestHarness.groovy:88-91` was wrong** — the `snowFlakes[i]` / `handlers[i]` / three `bindOwner` lines are at **`:89-93`**. Round 2 verified `:253-255` as exact and did not check `:88-91`. Corrected in "Deferred scope".
3. **Two anchors I introduced while fixing Round 2 were themselves wrong on the first pass** and were caught by this revision's own audit: `MultiShard.java:94-98` / `:96` / `:97` (the constructor is `:93-97`, `loadMeta()` `:95`, `addMySelfIfNeed(true)` `:96`) and `DGroup.java:349` (the `IntegerReply` is at `:348`). Both corrected before the audit was run.

### New decisions ruled in this revision

| ID | Question | Ruling | Reasoning in one line |
|---|---|---|---|
| **D16** | What does `ShardStorage.remove` return? | `RemoveResult(boolean removed, long lsn)`; `BaseCommand.remove` keeps `public boolean` | The only shape that keeps `DEL`'s Redis-visible count correct **and** carries the LSN; deviates from design `:479`, recorded as such. |
| **D17** | How is the attribution carrier reachable? | Keep `Request` as the carrier; set/null/copy `BaseCommand.request` on **every** path; add `@TestOnly attachRequestForTest` | Rejecting the field would need a mutable side channel on the value-only hand-off; the set/null table is 7 lines and makes staleness impossible. |
| **D18** | How does Bug 96.4's waiter-socket attribution survive? | `moveDstCallback` returns `long`; a new `SocketInspector.applyWriteAttributionOnNetWorker` hops to the socket's own `netWorkerEventloop` (inline when absent) | Option (a) — rewriting `BlockingListTest:329-332` to expect an empty table — would silently delete a landed bug fix and is a human decision, not an implementation detail. |
| **D19** | `ShardView` identity | `ShardView` is the **request-path reader view**; `Shard` stays the control-plane object | The design's Phase 3 exit criterion is "no monitor on `checkClusterSlot`", not "no `Shard`"; this keeps 4 identity assertions and 79 spec references untouched. |
| **D20** | Task 18's fan-out | Resolve `firstOneSlot()` on the writer thread **before** the fan-out; run the first-slot body inline when it is `null` or the slot list is empty | The in-lambda form re-enters the monitor the task removes and silently skips the `DynConfig` work in the null case. |
| **D21** | Where does the `WAIT` table read happen? | Keep `WGroup`'s live read at `:96`; move **only** the two clears to the net worker; no `Request` snapshot field | The empty-map fallback changes every `WGroupTest` reply and cannot be fixed in the spec, because `execute` has no `Request`; the ownership invariant (write + clear on the net worker) is unchanged. Deviates from design `:186`, recorded as such. |

**Two of these are deviations from the approved design and are flagged for the human in `## Still open for the human`:** D16 (design `:479`) and D21 (design `:186`).

### What this revision deliberately does not do

- **It does not run anything.** Every claim about runtime behaviour is a static prediction: whether `slotMismatchCount()` is 2 or 3 for a `load-rdb` run, whether `BlockingListTest:329` actually goes green under D18, whether `WGroupTest`'s 14 replies are byte-identical under D21, the `Unresolved rx` count after Task 6, the `fork=2` p50, whether a new poison branch poisons a real production method. **D10's decision rule exists precisely because the first of these cannot be predicted.**
- **It does not decide D1, D11, D12 or D14.** The first three are in `## Open Review Question`; D14 is ruled by Task 8's measurement.
- **It does not migrate the 79 `.shards` spec references or the 4 `Shard`-identity assertions.** D19 rules them out of scope and records the equality contract a future migration would need.
- **It does not add tasks for N6 or the four deferred N7 sub-items.** They are recorded in "Deferred scope" with reasons; Task 4b covers the three that are pure deletions or one-line fixes.
- **It does not commit anything.** This plan is **untracked** in the working tree, so neither revision can be diffed — the same process gap the Phase 2 plan recorded at `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3003`. **Committing the plan before Stage 3 is recommended.**
- **It does not touch the appended `## Review — Round 2` section.** That section is the reviewer's record and is byte-identical to what was appended.

### Post-edit anchor audit

Baseline: **`1797918b`**, plan body lines 1–1573 (the appended Round 2 section excluded).

| Metric | Result |
|---|---|
| Unique `path:line` / `path:start-end` tokens extracted from the plan body | **307** |
| Resolve inside the repo **and** every cited line in range | **307** |
| Absolute `/tmp/opencode/...` paths (all present, all in range) | **5** |
| **Out of range** | **0** |
| **Unresolvable** | **0** |
| Tokens the extractor matched but that are not anchors (regex artifacts: `org.codehaus.groovy.ast`, `multiShard.shards`, `ShardView.shardIndex`, `<date>-thread-ownership-phase2b-plan.md`, `*.groovy` globs, and the bare `TopologyServiceTest.groovy` the plan creates) | 31, all inspected and dismissed |
| **Semantic audit** — content assertions checked (`path:start-end` + a required regex) | **589** |
| **Semantic audit** — assertions that hold | **589** |
| **Semantic audit** — assertions that fail | **0** |
| `--tests` filters in the task bodies and Task 20 | **54** distinct |
| resolving to a real Spock `Specification` | **52** |
| not resolving | **2** — `io.velo.repl.cluster.TopologyServiceTest` (Task 14 Step 1 creates it before Step 2 runs, R2-N35) and `io.velo.command.MyRDBVisitorEventListenerTest` (Task 3 and Task 10 both say "drop the filter if it does not exist") |
| **Forward references** | **0** — one was found and fixed: Task 14 named `MigrationState` in the `TopologySnapshot` signature, which Task 16 creates. Task 14's snapshot now has three components and Task 16 grows it. |
| Round 1's sixteen anchor corrections (R1-N11) still applied | **18 / 18** (stale form absent, corrected form present) |

### Round 1 re-check after this revision

| R1 finding | Holds? | Note |
|---|---|---|
| **R1-N1** — D13 `LongAdder` vs the in-code decision | **Yes** | D13 = (b); Task 7 test-only, no production change. The two residuals Round 2 flagged (swapped names R2-N15, unverified "25" R2-N37) are fixed. |
| **R1-N2** — bogus `--tests "io.velo.MultiWorkerTestHarness"` | **Yes** | 0 occurrences in any task body (the two remaining mentions are Round 1 / Round 2 history text). |
| **R1-N3** — Task 9 `Files:` vs `Steps:` | **Yes** | `SlotHubTest.groovy` + `ShardStorageTest.groovy` in both. |
| **R1-N4** — blanket "poison every `default`" | **Yes** | `GOTO`/`JSR`/`RET` enumerated; Checklist 22; plus the new per-node-type opcode-scan requirement (R2-N20) and the "leave `:1773-1774` alone" rule (R2-N34b). |
| **R1-N5** — D10's opt-in `boolean requireSlotMatch` | **Yes** | D10 (c); Task 3 rewritten. The new shape's own defects (R2-N7) are fixed. |
| **R1-N6** — Task 10's real surface is 35 sites | **Yes, now fully** | 39 external sites / 14 files, 6 entry points, 15 internal calls, 23 `save*` twins, the affected lambdas enumerated. |
| **R1-N7** — `BaseCommand` does not retain the `Request` | **Yes, now fully** | D17's set/null/copy table + `@TestOnly attachRequestForTest`. |
| **R1-N8** — Task 18 drops `firstOneSlot()` / the init caller | **Yes, now fully** | D20; both stated and both defects (monitor re-entry, silent null skip) removed. |
| **R1-N9** — Task 11 breaks four unlisted spec files | **Yes, now fully** | `BlockingListTest` added; all 14 `WGroupTest` sites; `VeloUserDataInSocketTest:30, 38`; `SocketInspectorTest:117` in Task 12. |
| **R1-N10** — `CrossSlotLsnTest` private-field bypass | **Yes, now fully** | The third bypass (`VeloUserDataInSocketTest:38`) is listed and classified correctly. |
| **R1-N11** — sixteen stale anchors | **Yes, now fully** | All 18 stale/corrected pairs verified present/absent; plus the ~40 Round 2 found and the 3 more this revision found. |
| **R1-N12** — Task 2's destination branches | **Yes, now fully** | `:529-541` / `:552-564`. |

**Score: 12 / 12 hold.** Round 2's assessment (4 fully, 6 partially, 1 not) no longer applies.

---

## Review — Round 3 (independent reviewer, 2026-12-08)

Date: 2026-12-08
Reviewer: AI agent 2 (independent; did not author this plan, and did not write Round 1 or Round 2)
Plan under review: `docs/plans/2026-12-08-thread-ownership-phase3-plan.md` (Revision 2)
Verdict: **not safe to execute**

### Method note

I did **not** trust the plan body, Round 1, Round 2, Revision 2, or any of the `/tmp/opencode/` reports. Every code fact below was re-derived by me from the tree **at `1797918b`** (`git show 1797918b:<path>` / `git grep <pattern> 1797918b -- …`), not from the working tree, because the working tree carries 41 unrelated uncommitted entries.

Read in full: `doc/skills/velo-design-plan/SKILL.md`, `templates/plan.md`, `templates/review-round.md`; the plan under review (2067 lines, all of it); `docs/plans/2026-12-02-thread-ownership-model-design.md` (513 lines at `1797918b`); `doc/design/11_multithreading_design.md` (338 lines at `1797918b`); `AGENTS.md`.

Read at `1797918b` in full or in the cited ranges: `src/main/java/io/velo/ShardStorage.java` (682), `BaseCommand.java` (1163), `RequestHandler.java`, `MultiWorkerServer.java`, `SlotHub.java` (347), `WGroup.java` (248), `SocketInspector.java`, `VeloUserDataInSocket.java` (358), `ShardOpts.java` (62), `ShardContext.java` (74), `decode/Request.java` (252), `repl/cluster/MultiShard.java` (355), `repl/v2/DownstreamRegistry.java`, `persist/LocalPersist.java` (868), `persist/OneSlot.java`, `command/{XGroup,DGroup,BGroup,RGroup,GGroup,HGroup,LGroup,PGroup,SGroup,ZGroup,MyRDBVisitorEventListener,BlockingList}.java`, `tools/{SlotHubCaptureCheck,TestFieldAccessCheck}.java`, `src/test/groovy/io/velo/{CrossSlotLsnTest,SocketInspectorTest,ShardStorageTest,MultiShardTest}.groovy`, `src/test/groovy/io/velo/command/{BlockingListTest,BlockingZSetTest,FGroupTest,GGroupTest}.groovy`, `dyn/src/io/velo/command/ClusterxCommand.groovy`, `scripts/slot_hub_capture_check.sh` (91), `build.gradle` (271), `src/jmh/java/io/velo/jmh/BenchmarkBaseCommandSetGet.java`.

Swept with `git grep` at `1797918b` over `src/main`, `src/main/groovy`, `src/test`, `dyn/src`, `dyn/test`: every caller of the six `ShardStorage` write entry points; every `save*` declaration and call site; every `SlotHub.invoke`/`invokeAll`/`post` site in `io.velo.command` (73); every `handoffCount` / `updateLastSetLsn` / `lastLsnBySlot` / `getLastLsnBySlot` / `clearLastLsnBySlot` reference; every `.shards` / `getShards()` / `mySelfShard()` / `multiShard.(saveMeta|reset|refreshAllShards|updateClusterVersion)` reference; every `super.init(` site; every `Request` field; and the existence of every class named in a `--tests` filter.

**No build, test or benchmark was run. No git state was mutated. No file other than this appended section was modified.**

Stage 0 facts I re-derived independently (all confirmed, several contradicting the plan):

| Fact | My result | Evidence |
|---|---|---|
| `ShardStorage` write entry points | **6**, guards on 5 (not `putToOneSlot`, not `loadBigStringBody`) | `ShardStorage.java:284, 324, 402, 622, 644, 668`; guards `:286, :326, :404, :645, :669`; `guard` impl `:41-46` |
| External write call sites | **39 in 14 files** — `set` 19, `setCv` 3, `setNumber` 1, `putToOneSlot` **2**, `remove` **3**, `removeDelay` **11** | `git grep -nE 'ShardStorage\.(set\|setCv\|setNumber\|putToOneSlot\|remove\|removeDelay)\(' 1797918b -- src/main dyn/src` |
| Internal recursive write calls inside `ShardStorage` | **18**, not 15 | `ShardStorage.java:288, 299, 310, 331, 337, 341, 348, 352, 356, 363, 367, 371, 375, 381, 476, 484, 522, 550` |
| `save*` twins that reach a `ShardStorage` write | **28** (11 ctx + 7 `BaseCommand` statics + **10** instance), not 23 | declarations listed in R3-N2 |
| `SlotHub` lambdas in `MyRDBVisitorEventListener` reaching a write or a twin | **10**, not 3 | `MyRDBVisitorEventListener.java:95, 115, 128, 139, 145, 159, 170, 178, 190, 200` |
| `MultiShard.saveMeta(boolean)` is `synchronized` | **FALSE** — `private void`, no monitor | `MultiShard.java:272` |
| `XGroup` 5-arg ctor copies how many `Request` fields | **2**; `init(RequestHandler, Request)` copies **3** | `XGroup.java:80-81` vs `BaseCommand.java:799-801` |
| `handoffCount` files | **26** (25 specs + harness) | `git grep -l 'handoffCount' 1797918b -- src/test dyn/test` |
| `.shards` / `getShards()` spec references | **79 across 6 files** | `git grep -oE '\.shards\|getShards\(\)' 1797918b -- src/test dyn/test \| wc -l` |
| `WGroupTest` `updateLastSetLsn` sites | **14**, exactly as listed | `WGroupTest.groovy:159, 180, 193, 207, 229, 246, 256, 258, 272, 351, 352, 363, 364, 374` |
| `BlockingZSetTest` `saveRedisZSet` lines | **11** | `BlockingZSetTest.groovy:258, 272, 295, 312, 343, 360, 373, 387, 484, 505, 547` |
| `MyRDBVisitorEventListenerTest` | **does not exist** anywhere at `1797918b` | `git ls-tree -r 1797918b --name-only \| grep -i MyRDBVisitor` → only the main source |

### Anchor audit

Extraction: every `path:line` / `path:start-end` token, **including** the plan's dominant `File.java:1, 2, 3` list form (each comma-separated number expanded into its own token). Resolution against `git show 1797918b:<path>` for repo paths and the filesystem for the 14 `/tmp/opencode/...` tokens.

| Metric | Result |
|---|---|
| Total tokens (expanded) | **1677** |
| — plan body (lines 1–1573) | **974** |
| — `## Review — Round 2` section (1574–1942) | 304 |
| — `## Revision 2` section (1943–2067) | 399 |
| Unique raw tokens | **981** |
| Resolve **and** every cited line in range at `1797918b` | **1676** |
| **Out of range** | **1** |
| **Unresolvable** | **0** |
| Ambiguous bare `SKILL.md` basename (resolves to `doc/skills/velo-bug-review/SKILL.md`; the plan means `doc/skills/velo-design-plan/SKILL.md`, whose `:27` and `:43` do contain the asserted text) | 2 |
| **Plan-body out-of-range / unresolvable** | **0 / 0** |

The single out-of-range token is `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:1196` at **plan:1732** — inside Round 2's own evidence for R2-N11, i.e. the reviewer's citation of the fabricated anchor, not a plan-body claim. **The mechanical audit of the plan body is clean.**

The **semantic** audit is not. I read the cited lines for every anchor whose *content* the plan asserts and found the defects below. The most consequential are R3-N1, R3-N2, R3-N3, R3-N7, R3-N11.

`--tests` filters: **60 distinct** filter strings appear in the plan; **55** are class-level. Of those 55, **53** resolve to a real Spock `Specification` at `1797918b`; **2** do not — `io.velo.repl.cluster.TopologyServiceTest` (created by Task 14 Step 1, so resolvable from Task 14 Step 2 onwards) and `io.velo.command.MyRDBVisitorEventListenerTest` (never created; see R3-N24). The 5 method-level filters (`io.velo.ShardStorageTest.test …`) resolve once their Step 1 creates the feature method. Revision 2's "54 distinct / 52 resolving / 2 not resolving" is close; my class-level count is 55/53/2 because I count `io.velo.MultiWorkerTestHarness`, which appears only in Round 1 / Round 2 / Revision 2 history text.

**Note on the prompt's premise:** Revision 2's post-edit audit contains no "8 execution notes" list. I re-read `## Revision 2` in full (plan:1944–2067); the only enumerated lists are the 40-row findings table, the 6-row new-decisions table, the 3 "defects Round 2 missed", the 6 "what this revision deliberately does not do" bullets, and the post-edit anchor-audit table. If such a list exists elsewhere I did not find it; I checked the 2 non-resolving filters instead, which is what that item appears to refer to.

### Resolved verification (Revision 2's 40 dispositions, `R2-N1` … `R2-N40`)

| Finding | Revision 2 claim | **My verdict** | Evidence |
|---|---|---|---|
| R2-N1 `remove` `boolean`→`long` | fixed | **fixed but newly broken** | D16 is the right shape (`RemoveResult(boolean, long)`, `BaseCommand.remove` stays `boolean`), but its prescribed `DGroup.java:341-342` rewrite does not compile (R3-N4) and `mergeExtraWrite` is undefined (R3-N5). |
| R2-N2 four entry points | fixed | **fixed** (count residual) | D15's six-entry-point table matches my census exactly (`ShardStorage.java:284, 324, 402, 622, 644, 668`); all 18 internal calls are enumerated, though counted as 15 (R3-N15). |
| R2-N3 `BaseCommand.request` null/stale | fixed | **partially fixed** | D17's set/null/copy table is right in substance, but the `XGroup.java:79` substitution is **not** behaviour-preserving (R3-N7), the 2-arg `init` ordering hazard is unstated (R3-N8), and the recording helper is undefined + not stated null-safe (R3-N5). |
| R2-N4 `BlockingListTest` Bug 96.4 | fixed | **fixed in shape, unproven** | D18 exists and `BlockingListTest:305-308` really does use `SocketInspectorTest.mockTcpSocket`, whose `netWorkerEventloop` is null, so `:329, :331` stay green — but only via the **inline** branch, i.e. a slot worker writing the table (R3-N17); and the LSN has no exit from `pushToDestination` (R3-N18). |
| R2-N5 Task 11 spec inventory | fixed | **fixed** | 14 `WGroupTest` sites ✓; `VeloUserDataInSocketTest.groovy:30, 38` ✓ and correctly classified (dynamic property read, not reflection — the reflection assertions are `:125-126` ✓); `SocketInspectorTest.groovy:117` in Task 12's `Files:` ✓. Residual: `:101` mislabelled a call site (R3-N28). |
| R2-N6 Task 17 Groovy surface | fixed | **fixed** | I re-ran `git grep` for `multiShard.shards` in `dyn/src`: reads at `ClusterxCommand.groovy:283, 507, 721, 845, 860, 887, 929, 1322, 1543, 1607` (exactly 10) and the write at `:1099` (`multiShard.shards << new Shard(nodes: [node])`) — the plan's list is exact. 12 mutation sites in 9 methods ✓. |
| R2-N7 Task 3 instrumented set | fixed | **fixed** | Task 3's 11-row table matches my guard census; `getValueBytesByCv` and `setNumber` are now included. |
| R2-N8 `ShardView` identity | fixed | **fixed** (residual) | 79 `.shards`/`getShards()` references across exactly 6 files ✓; the 4 identity assertions at `MultiShardTest.groovy:25, 26, 27, 67` ✓. Residual: D19 and Task 14 disagree on `TopologySnapshot`'s components (R3-N13). |
| R2-N9 Task 18 `firstOneSlot()` | fixed | **fixed in intent, broken in the sketch** | R3-N9 (the sketch drops the work in the `first == null` + non-empty-slots case), R3-N22 (Step 2's Expected for (d) describes a defect that is not in the tree), R3-N23 (spec (c) is not implementable). |
| R2-N10 doc-sync | fixed | **fixed** (residual) | `doc/design/11_multithreading_design.md` is 338 lines; `:195-200`, `:259-267` (`:263-264`), `:316-332` (`:326, :328, :332`) all verified. Residual R3-N31. |
| R2-N11 `bug_97…:1196/:1386` | fixed | **fixed** | The plan body carries zero out-of-range anchors; the only one in the file is inside Round 2's own evidence. |
| R2-N12 `wait` barrier anchor | fixed | **fixed** | `MultiWorkerServer.java:751` `isConnectionStateCommand`, `:758` `\|\| "wait".equals(cmd);`, `:759` `}` — exact. |
| R2-N13 35/14 files | fixed | **fixed** | D15:311's per-file breakdown sums to 35 in 13 files and is **exactly** right; +4 `setCv`/`setNumber` = 39 in 14 (`CGroup.java` is the 14th) ✓. |
| R2-N14 12 sites / 9 methods | fixed | **fixed** | Verified 12 hits in `ClusterxCommand.groovy` (`:279, 296, 338, 386, 976, 1018, 1053, 1069, 1106, 1241, 1265, 1410`). |
| R2-N15 counter names | fixed | **fixed** | `SlotHub.java:36` `POST_FAILURE_COUNT`, `:38` `HANDOFF_COUNT`; increments `:109, :248, :306` / `:281, :300, :311` — all exact. |
| R2-N16 `invokeAll` range | fixed | **fixed** | `SlotHub.java:134` decl, `:156` closing brace, `:168` `wouldDispatchToForeignLoop` ✓. |
| R2-N17 wrapper declarations | fixed | **partially fixed** | The declaration lines are now cited, but "seven" is 9 and three delegating declarations are omitted (R3-N16). |
| R2-N18 `Request.java:203-218` | fixed | **fixed** | `:203` constant, `:208-219` `getSingleSlot`, `:214` the `return` ✓. |
| R2-N19 `TestFieldAccessCheck` anchors | fixed | **fixed** | `:1954-2011` with early returns at `:1964, :1969, :1973, :1977, :1982, :1994, :1999` ✓; `:381-383` `hasIssues` ✓; `isConcreteExternalType` `:1403-1412` used by `checkPropAccess` at `:1820` ✓. |
| R2-N20 `exitCode` / `IntInsnNode` | fixed | **fixed** | `SlotHubCaptureCheck.java:1819` call, `:1825` javadoc, `:1832-1835` four conditions ✓; `:786-799` (switch closes `:797`, `return;` `:798`) ✓. |
| R2-N21 N6 / N7 | fixed | **fixed** | Task 4b covers `DGroup.java:8, 13`, `ReplConsts.java:7-9`, `MGroup.java:687, 696`; N6 + 4 N7 sub-items deferred with reasons. |
| R2-N22 stale javadoc | fixed | **fixed** | `ShardStorage.java:19-29` really does say *"`SocketInspector.updateLastSetLsn` keeps being called exactly as before, and nothing here returns a binlog LSN or introduces a write attribution."* at `:27-28` ✓; `MyRDBVisitorEventListener.java:43` references `updateLastSetLsn` ✓. |
| R2-N23 `Map.copyOf` no-op | fixed | **fixed** | `VeloUserDataInSocket.java:77-79` is `return Map.copyOf(lastLsnBySlot);` ✓; the field stays a `ConcurrentHashMap` under D21. |
| R2-N24 `MultiShard` ctor + `throws` | fixed | **fixed** | `MultiShard.java:93-97` (`:95` `loadMeta()`, `:96` `addMySelfIfNeed(true)`), `:105-123` (`:115`), `:125-145` (`:143`), `:272-288` — all exact; `LocalPersist.java:858` `cleanUpAsync` is the working precedent ✓. |
| R2-N25 design `:487` fabricated | fixed | **fixed** | `registerEventDrivenWait` is absent from `src` and `dyn`; the real `loop.delay` precedent is `WGroup.java:190-195` ✓. |
| R2-N26 `:206-217` / `:983-989` | fixed | **fixed** | `WGroup.java:206-215` (`:216` blank, `:217` `SlotTarget` javadoc) ✓; `BaseCommand.java:983-990` (`contain`, closing brace `:990`) ✓. |
| R2-N27 `ShardOpts` anchors | fixed | **fixed** | `:25` `@param socket`, `:27-28` record header, `:28` the component, `:59` `withSocket` ✓. |
| R2-N28 branch ranges / `mockAGroup` | fixed | **fixed** | `ShardStorage.java:529-541` and `:552-564` are the two `if` blocks (dereferences `:532-538` / `:554-562`) ✓; `BaseCommand.java:372-393` `mockAGroup` ✓. |
| R2-N29 five range ends | fixed | **fixed** | `MultiShard.java:193-213`, `:223-239`; `Shard.java:138-145`; `MultiWorkerServer.java:376-426` (`:383, :397, :421`); `LocalPersist.java:522-531` — all exact. |
| R2-N30 `ClusterxCommand:1288` | fixed | **fixed** | `:1287` `localPersist.ensureOneSlotInitialized(innerSlot)`, no `as short`; `:1289` ✓. |
| R2-N31 `BaseCommand:165-185` | fixed | **fixed** | Replaced with "recorded at execution time" ✓. |
| R2-N32 script / `build.gradle` | fixed | **fixed** | `scripts/slot_hub_capture_check.sh:48-49` `--compile`, `:50-51` fallback, `:86-87` D4 comment, `:88-91` `exec java` ✓; `build.gradle:154-155` the two `testImplementation` lines, `:156` closes `dependencies`, `:158-169` the `jmh` block ✓. |
| R2-N33 JMH setup range | fixed | **fixed** | `:64` `@Setup(Level.Trial)`, `:65` decl, `:79-88` binding loop, `:43`, `:52`, `:53` ✓. |
| R2-N34 Task 5 Step 1(d) | fixed | **fixed** | Rewritten as an indirect `scanGroovySources` fixture; `extendsHandOffOwner` is `private static boolean extendsHandOffOwner(org.codehaus.groovy.ast.ClassNode cn)` at `SlotHubCaptureCheck.java:1276`, caller `:1397` ✓. |
| R2-N34b the sixth `default` | fixed | **fixed** | `:1764` is the CLI arg switch, `:1773-1774` its `default -> { }`; plan:676, :865, Checklist 22 all say leave it alone ✓. |
| R2-N35 `TopologyServiceTest` red | fixed | **fixed** | Task 14 Step 1 creates the file before Step 2's command; Tasks 15–18 and 20 run after Task 14, so their filters resolve. |
| R2-N36 `resetForTest` | fixed | **fixed** | `MultiWorkerServer` has no `resetForTest`; `onStop()` at `:1252-1253` ✓; `LocalPersist.resetForTest()` at `:816` ✓; `AclUsers.java:102`, `RoleController.java:224` ✓. |
| R2-N37 the 25 specs | fixed | **fixed** | `git grep -l 'handoffCount'` → 26 files, 25 specs + `MultiWorkerTestHarness.groovy`; Task 7 Step 4's command names **exactly** those 25 ✓. |
| R2-N38 lead sections | fixed | **fixed** | `## Current Behavior`, `## Target Behavior`, `## Command Path Audit`, `## Open Review Question` all present. |
| R2-N39 human-ruling count | fixed | **fixed** | Decisions preamble, Checklist 20 and `## Open Review Question` now agree on D1/D11/D12. |
| R2-N40 lambda enumeration | fixed | **partially fixed** | The table exists but omits 7 `MyRDBVisitorEventListener` lambdas (R3-N3), mis-classifies `BGroup.java:762-763` (R3-N6) and `RGroup.java:1122` (R3-N18). |

**Score: 30 fully fixed, 6 partially fixed, 2 fixed-but-newly-broken, 2 fixed-in-intent-only (R2-N1, R2-N9 folded into the above).** Revision 2's claim of "all 40 fixed" is not supported by the body.

### Resolved verification (Round 1 findings, `R1-N1` … `R1-N12`)

| Finding | Holds after two revisions? | Evidence |
|---|---|---|
| R1-N1 D13 `LongAdder` | **Yes** | D13 = (b); Task 7 is test-only; the in-code sentence is at `SlotHub.java:61` inside `:48-62` ✓. |
| R1-N2 bogus `--tests "io.velo.MultiWorkerTestHarness"` | **Yes** | The string appears only at plan:1548, 1616, 2055 — all history text; no task body uses it. |
| R1-N3 Task 9 `Files:` vs `Steps:` | **Yes** | `SlotHubTest.groovy` + `ShardStorageTest.groovy` in both (plan:992, 999). |
| R1-N4 blanket poison | **Yes** | `GOTO`/`JSR`/`RET` enumerated; Checklist 22; the per-node-type opcode scan is required first. |
| R1-N5 opt-in `requireSlotMatch` | **Yes** | D10 = (c); Task 3 is signature-free. |
| R1-N6 35-site surface | **Yes for the count, no for the per-symbol attribution** | 39/14 and the per-file breakdown are right; the **Command Path Audit table** mis-attributes 11 sites (R3-N1). |
| R1-N7 `BaseCommand` retains no `Request` | **Partially** | D17 is right in substance; R3-N5, R3-N7, R3-N8 remain. |
| R1-N8 Task 18 `firstOneSlot()` / init caller | **Partially** | Both stated; D20's sketch still drops the work in the case Task 18 pins (R3-N9). |
| R1-N9 Task 11's four unlisted spec files | **Yes** | `BlockingListTest`, the 14 `WGroupTest` sites, `VeloUserDataInSocketTest:30, 38`, `SocketInspectorTest:117` all listed. |
| R1-N10 `CrossSlotLsnTest` bypass | **Yes, but the spec's premise is still unhandled** | `:49, 54` re-pointed to `getLastLsnBySlot()`; R3-N12. |
| R1-N11 sixteen stale anchors | **Yes** | I re-checked every one of the 18 stale/corrected pairs; all present. |
| R1-N12 Task 2's destination branches | **Yes** | `:529-541` / `:552-564` ✓. |

### New findings

#### R3-N1: the Command Path Audit table mis-attributes 11 of the 39 `ShardStorage` write call sites and omits one
**Severity:** Blocking
**Task / decision:** `## Command Path Audit` (plan:52-63)
**Evidence:** my own `git grep -nE 'ShardStorage\.(set|setCv|setNumber|putToOneSlot|remove|removeDelay)\(' 1797918b -- src/main dyn/src` gives:
- `putToOneSlot` — **2** sites: `BaseCommand.java:1098`, **`PGroup.java:407`**. The table (plan:59) lists only `BaseCommand.java:1098`.
- `remove` — **3** sites: `BaseCommand.java:1115`, **`BGroup.java:670`**, `DGroup.java:323`. The table (plan:60) lists only the first and third.
- `removeDelay` — **11** sites: `BaseCommand.java:1124`, `GGroup.java:585, 773`, `HGroup.java:549, 593`, `LGroup.java:483`, `MGroup.java:752`, `RGroup.java:962`, `SGroup.java:1258`, **`SGroup.java:1588`**, `ZGroup.java:780`. The table (plan:61) lists only `BaseCommand.java:1124`.
- The `set` row (plan:56) lists 30 line numbers, of which **11 are not `set`**: `BGroup.java:670` (`remove`), `GGroup.java:585, 773`, `HGroup.java:549, 593`, `LGroup.java:483`, `MGroup.java:752`, `RGroup.java:962`, `SGroup.java:1258`, `ZGroup.java:780` (all `removeDelay`), and `PGroup.java:407` (`putToOneSlot`).
- `SGroup.java:1588` appears in **no row at all**; the table enumerates 38 of the 39 sites while the heading claims 39.
**What is wrong:** the table is the inventory Task 10 is written against, and Task 10 changes each entry point's return type differently (`long` for five, `RemoveResult` for `remove`). An executor working from the `set` row would rewrite 11 `removeDelay` / `remove` / `putToOneSlot` sites as if they were `set`. The totals (35/13, 39/14) and D15:311's per-file breakdown are correct, so the table is the only wrong artefact — which is why it survived two rounds.
**Required:** rebuild the table with one row per entry point and the exact per-entry-point site list above; move `PGroup.java:407` to the `putToOneSlot` row, `BGroup.java:670` to the `remove` row, and the 10 `removeDelay` sites (including `SGroup.java:1588`) to the `removeDelay` row.

#### R3-N2: the `save*` twin count is 23 in the plan and 28 in the tree; five instance wrappers are missing from the change set
**Severity:** Blocking
**Task / decision:** `## Command Path Audit` (plan:69-71), D15 (plan:317), Task 10 `Files:` (plan:1041), Checklist 21 (plan:1448)
**Evidence:** every `save*` **declaration** in `io.velo.command` at `1797918b` that reaches a `ShardStorage` write:
- **11 `ShardContext`-taking** (matches the plan): `GGroup.java:582`, `HGroup.java:543`, `HGroup.java:590`, `LGroup.java:470`, `LGroup.java:480`, `PGroup.java:380`, `PGroup.java:395`, `SGroup.java:1244`, `SGroup.java:1255`, `ZGroup.java:767`, `ZGroup.java:777`.
- **7 `BaseCommand`-taking statics** (matches the plan): `LGroup.java:457, 464`, `SGroup.java:1219, 1228, 1238`, `ZGroup.java:754, 761`.
- **10 instance wrappers** (the plan says 5): `GGroup.java:570`, `HGroup.java:517`, `HGroup.java:524`, `HGroup.java:570`, `HGroup.java:577`, `LGroup.java:499`, `PGroup.java:376`, `PGroup.java:391`, `SGroup.java:1270`, `ZGroup.java:795`.
- **Total 28.** The plan's list of 5 instance wrappers is `HGroup.saveRedisHH (:570, 577)`, `SGroup.saveRedisSet (:1270)`, `ZGroup.saveRedisZSet (:795)`, `PGroup.saveHllBytes (:391)` — it omits `GGroup.java:570`, `HGroup.java:517`, `HGroup.java:524`, `LGroup.java:499`, `PGroup.java:376`.
**What is wrong:** the plan's stated reason for not splitting Task 10 is *"a `save*` twin that still returns `void` while `ShardStorage.set` returns `long` **compiles and silently drops the LSN**"* (plan:321, 1017). Five twins that must change are absent from the enumerated change set, so the exact failure mode the plan exists to prevent is left open. Checklist 21's "every one of the **23** `save*` twins" is unverifiable against the tree.
**Required:** change 23 → 28 everywhere (plan:71, 140, 317, 1041, 1089, 1448) and enumerate the 10 instance wrappers with their declaration lines.

#### R3-N3: D15's lambda table lists 3 `MyRDBVisitorEventListener` lambdas; there are 10
**Severity:** Blocking
**Task / decision:** D15 (plan:333), Task 10 `Files:` (plan:1042), Checklist 21 (plan:1448)
**Evidence:** `MyRDBVisitorEventListener.java` has ten `SlotHub.invoke` lambdas that reach a `ShardStorage` write or a `save*` twin, each ending in `return null;`:
`:95-98` (`ShardStorage.set` `:96`), `:115-118` (`LGroup.saveRedisList` `:117`), `:128-131` (`HGroup.saveRedisHH` `:129`), `:139-142` (`ShardStorage.set` `:140`), `:145-148` (`HGroup.saveRedisHashKeys` `:147`), `:159-162` (`HGroup.saveRedisHH` `:160`), `:170-175` (`ShardStorage.set` `:172`), `:178-181` (`HGroup.saveRedisHashKeys` `:180`), `:190-193` (`SGroup.saveRedisSet` `:191`), `:200-203` (`ZGroup.saveRedisZSet` `:201`).
D15's table (plan:333) names only `:95-97, :139-141, :170-173`.
**What is wrong:** D15's own "Rule for the executor" (plan:335) says every `return null;` lambda "**drops the LSN** — so every such lambda must be rewritten to `return <lsn>;`". Seven lambdas that must be rewritten are not in the table, so `load-rdb`'s `LIST` / `HASH` / `SET` / `ZSET` / hash-member-together writes silently lose their `WAIT` attribution — the exact Bug 97.4 regression D15 option (b) was rejected for.
**Required:** extend D15's table and Task 10's `Files:` to all ten lambdas with their real ranges.

#### R3-N4: D16's prescribed `DGroup.java:341-342` rewrite references a variable that is not in scope
**Severity:** Blocking
**Task / decision:** D16 (plan:357)
**Evidence:** `DGroup.java:300-351` at `1797918b`. `slotWithKeyHash` is a loop variable at `:301` (inside the single-slot `for` at `:300-307`) and at `:322` (inside the `SlotHub.invoke` lambda at `:320-326`). The aggregation block is `:332-349`: `Promises.all(promises).whenComplete((r, e) -> { … int n = 0; for (var p : promises) { for (var b : p.getResult()) { if (b) { n++; } } } asyncReply.complete(new IntegerReply(n)); })`. At `:341-342` neither `slotWithKeyHash` nor `slot` (`:316`) is in scope, and `p.getResult()` is a `List<RemoveResult>` carrying no slot.
D16 (plan:357) prescribes `:341-342` becomes `for (var r : p.getResult()) { if (r.removed()) { n++; } if (r.lsn() != 0L) { mergeExtraWrite(slotWithKeyHash.slot(), r.lsn()); } }`.
**What is wrong:** the prescribed code does not compile, and there is no slot to merge the LSN against. D16 also states `:312` becomes `ArrayList<Promise<ArrayList<RemoveResult>>>` — correct — but does not add a per-promise slot carrier.
**Required:** add a parallel `List<Short> promiseSlots` (or a small record) filled in the `:315-328` loop, and use it at `:341-342`; state the merge target explicitly.

#### R3-N5: `recordWrite` / `mergeExtraWrite` are used by D16 but created by no task, under two different names, with no stated null-safety
**Severity:** Blocking
**Task / decision:** D16 (plan:356-357), D17 (plan:379-388), Task 10 `Files:` (plan:1028-1031) and Step 3 (plan:1069)
**Evidence:** `recordWrite` appears only at plan:356 and plan:1030; `mergeExtraWrite` only at plan:357. `rg` over the whole plan finds **no** task that declares either. Task 10's `BaseCommand` `Files:` (plan:1028-1031) lists the `request` field, the set/null/copy sites, `attachRequestForTest`, the D16 `remove` change and the wrapper declarations — no recording helper. Step 3 (plan:1069) says only "`BaseCommand`'s **seven** wrappers record `(s.slot(), lsn)` onto `request`", naming no method.
Meanwhile D17 makes `request` **null** on `init(RequestHandler)` (`:429-441`) and on `execute` (`:500-533`), and `BaseCommand.execute` is "the entry point of ~2400 spec call sites" (plan:367). So the recording helper is invoked with `request == null` on essentially every spec write.
**What is wrong:** two names for one operation, neither created by any task, and no statement that the helper tolerates a null `request`. As written, either the executor invents a third name or the whole spec suite NPEs.
**Required:** pick one name, add it to Task 10's `Files:` as a `BaseCommand` member with its signature, and state explicitly that it is a no-op when `request == null`.

#### R3-N6: D15's prescribed change to `BGroup.java:762-763` is not implementable, and its stated reason is wrong
**Severity:** Blocking
**Task / decision:** D15 (plan:328, 335), Task 10 `Files:` (plan:1042), Checklist 21 (plan:1448)
**Evidence:** `BGroup.java:666-673` — `private static Reply storeBitopResult(ShardContext ctx, ShardOpts opts, SlotWithKeyHash dstS, byte[] result)` returns `new IntegerReply(result.length)` at `:672`; it calls `ShardStorage.set` at `:668` and `ShardStorage.remove` at `:670`. `BGroup.java:762-770` — `SlotHub.invoke(dstS.slot(), servicesSnapshot(), ctx -> storeBitopResult(ctx, opts, dstS, computeBitop(...))).whenComplete((r1, e1) -> { … asyncReply.complete(r1); })`.
D15 (plan:328) says: "`T` was inferred from a `void` twin; must become `Long` (or `ctx -> { …; return lsn; }`)" and plan:335 repeats "a lambda whose body is a bare twin call (`BGroup:763`, `RGroup:1122`) changes `T` silently".
**What is wrong:** (a) `storeBitopResult` is **not** a `save*` twin and does **not** return `void` — it returns `Reply`, so `T` is already `Reply`, not inferred from a void call; the stated break reason is false. (b) Changing `T` to `Long` breaks `asyncReply.complete(r1)` at `:769`, i.e. `BITOP`'s client-visible reply. (c) `BGroup.java:670`'s discarded `remove` result loses `BITOP`'s `WAIT` attribution for the empty-result case, and `BGroup.java:670` is absent from the plan's `remove` inventory (R3-N1) — so Checklist 21's "No `SlotHub` call site loses its LSN" is violated.
**Required:** replace the "must become `Long`" prescription with a shape that carries both (a small record, or an `AtomicLong` captured by the lambda plus an explicit `return reply`), and add `BGroup.java:670` to the `remove` inventory with a stated merge.

#### R3-N7: D17's `XGroup.java:79` substitution is not behaviour-preserving
**Severity:** Blocking
**Task / decision:** D17 (plan:383), Task 10 Step 3 (plan:1067), Checklist 25 (plan:1452)
**Evidence:** `XGroup.java:77-82` at `1797918b`:
```java
77: public XGroup(String cmd, byte[][] data, ITcpSocket socket, RequestHandler requestHandler, Request request) {
78:     super(cmd, data, socket);
79:     super.init(requestHandler);
80:     this.slotWithKeyHashListParsed = request.getSlotWithKeyHashList();
81:     this.isCrossRequestWorker = request.isCrossRequestWorker();
82: }
```
`BaseCommand.init(RequestHandler, Request)` at `:797-803`:
```java
797: public BaseCommand init(RequestHandler requestHandler, Request request) {
798:     this.init(requestHandler);
799:     this.slotWithKeyHashListParsed = request.getSlotWithKeyHashList();
800:     this.isCrossRequestWorker = request.isCrossRequestWorker();
801:     this.bigStringNoMemoryCopy = request.getBigStringNoMemoryCopy();
802:     return this;
803: }
```
D17 (plan:383) says: "the 2-arg `init` already copies the three fields `XGroup:80-81` copies by hand, so the two lines become redundant".
**What is wrong:** `XGroup` copies **two** fields, not three, and the 2-arg `init` copies a **third** field `XGroup` does not: `bigStringNoMemoryCopy` (`BaseCommand.java:315`), which flows into `shardOpts()` (`BaseCommand.java:765` → `new ShardOpts(byPassGetSet, isXGroup, bigStringNoMemoryCopy, socket)`) and into `ShardOpts.big` (`ShardOpts.java:28`, `:37`). So the substitution silently changes `ShardOpts` for every `X-REPL` request that carries a big string. The plan asserts the change is a no-op; it is not.
**Required:** either state the `bigStringNoMemoryCopy` behaviour change as an accepted, reviewed deviation, or set `this.bigStringNoMemoryCopy = null` after the 2-arg `init` to preserve today's shape.

#### R3-N8: D17 does not state the ordering requirement inside `init(RequestHandler, Request)`
**Severity:** Blocking
**Task / decision:** D17 (plan:382, 384)
**Evidence:** `BaseCommand.java:798` — `init(RequestHandler, Request)`'s **first** statement is `this.init(requestHandler);`, i.e. the 1-arg overload that D17 (plan:384) requires to **null** `this.request = null`.
**What is wrong:** D17's table says "set `this.request = request`" at `:797-803` without saying where. If the executor adds the assignment at the top of the method, the delegated 1-arg `init` at `:798` immediately nulls it, and `request` is `null` on the **normal production path** (`RequestHandler.java:247`, `createCommandGroup` → `commandGroup.init(this, request)`). Every production write then attributes nothing, and Task 10's exit criterion "`BaseCommand.request` is non-null on every production path" (plan:1089) fails.
**Required:** state that the assignment must come **after** the `this.init(requestHandler)` delegation at `:798`.

#### R3-N9: D20's code sketch does not handle `firstOneSlot() == null` with a non-empty slot list, and calls `applyFirstSlotDynConfig` with a possibly-null argument
**Severity:** Blocking
**Task / decision:** D20 (plan:456-480), Task 18 Steps 1(c) / 2 / 3 (plan:1357, 1364-1365)
**Evidence:** D20's sketch (plan:457-474):
```java
final OneSlot first = firstOneSlot();
final short firstSlot = first == null ? -1 : first.slot();
var slots = initializedSlotNumbers();
if (slots.isEmpty()) { applyFirstSlotDynConfig(first); return CompletableFuture.completedFuture(null); }
return SlotHub.invokeAllFuture(slots, ShardServices.unbound(), ctx -> {
    ctx.slot().clearGlobalMetricsCollect();
    if (ctx.slot().slot() == firstSlot) { applyFirstSlotDynConfig(ctx.slot()); }
    return null;
}).thenApply(r -> null);
```
The `FGroupTest.groovy:280-302` precondition (the one Task 18 Step 1(c) reuses) is `ConfForGlobal.clusterEnabled = true` + `multiShard.mySelfShard().multiSlotRange.list.clear()` → `localPersist.firstOneSlot() == null` (`:284`, `:302`) **with all slots still initialised**. In that state `slots.isEmpty()` is false, `firstSlot == -1`, no slot matches, and `applyFirstSlotDynConfig` is never called.
D20 (plan:477) claims `applyFirstSlotDynConfig(first)` "so the `null` case runs it on the caller thread — **exactly today's behaviour** — instead of skipping it."
**What is wrong:** three defects in one sketch. (a) the `first == null` + non-empty-slots case — exactly what spec (c) pins — still drops the work; (b) `applyFirstSlotDynConfig(first)` in the empty-slots branch can be called with `first == null` and NPEs unless the method is null-guarded, which the plan never says; (c) "exactly today's behaviour" contradicts Task 18 Step 2's own Expected for (c), which says today's behaviour *skips* the body and is the defect. Also, `LocalPersist.java:517-532` today applies `ConfForGlobal.initDynConfigItems` only to `firstOneSlot`; with `firstOneSlot() == null` there is no slot to apply it to, so the "inline" path has no defined target.
**Required:** state which slot receives the `initDynConfigItems` work when `firstOneSlot() == null` (or rule that case out and delete spec (c)); make `applyFirstSlotDynConfig` explicitly null-tolerant or guard the call; and drop the "exactly today's behaviour" claim.

#### R3-N10: Task 14 turns four synchronous `throws IOException` `MultiShard` methods into delegates of an asynchronous writer, with no stated contract
**Severity:** Blocking
**Task / decision:** Task 14 `Files:` (plan:1209) and Step 3 (plan:1222), D2 (plan:202), D4 (plan:212), Checklist 8 (plan:1435)
**Evidence:** `MultiShard.java:93-97` (constructor) → `addMySelfIfNeed(true)` at `:96` → `saveMeta(bumpMyEpoch)` at `:143`; `reset` `:105-123` → `addMySelfIfNeed(!isResetEpoch)` at `:115`; `refreshAllShards` `:193-213` → `saveMeta()` at `:205`; `updateClusterVersion` `:223-239` → `saveMeta()` at `:234`. All four declare `throws IOException` and all four roll back in-memory state in a `catch (IOException e)` block. `MultiShardTest.groovy:195` (`'test reset persists zero epochs, saveMeta failure does not bump epoch, and concurrent reads are safe'`) pins the synchronous failure, and the constructor path runs before any slot worker or writer thread exists.
Design `:445` / `:375` make `TopologyService.apply` return `CompletableFuture<TopologySnapshot>` and run "persist on `topology-writer`".
**What is wrong:** Task 14 says the four methods "become thin delegates that build a new immutable snapshot and hand it to `TopologyService.apply(...)`". A delegate of an async method cannot throw `IOException` synchronously, so the `catch (IOException e)` rollback blocks at `:116-122`, `:206-211`, `:235-238` become unreachable, `MultiShardTest:195` fails, and the constructor path (`MultiShard.java:93-97`, which has no writer thread and no slots) has no defined behaviour. The plan never states how the synchronous contract survives.
**Required:** state the delegation shape explicitly — e.g. keep the four methods synchronous by having them `join()` the writer's future off-reactor only on the constructor/`reset` path and return an `AsyncReply` on the Groovy path — and say which of `MultiShardTest:195`'s assertions still hold.

#### R3-N11: the Current Code Findings assert `MultiShard.saveMeta(boolean)` holds the monitor; it does not
**Severity:** Blocking
**Task / decision:** `## Current Code Findings` (plan:518-527), Target Behavior item 3 (plan:44), Checklist 6 (plan:1433)
**Evidence:** plan:518-527 asserts "`saveMeta()` (`:268-270`) delegates to `saveMeta(boolean)` (`:272-288`), which holds that same monitor across JSON serialisation, an atomic file write **and** the slot re-initialisation", and its own excerpt shows `272: private void saveMeta(boolean bumpMyEpoch) throws IOException {`. At `1797918b`:
```java
268: public synchronized void saveMeta() throws IOException { saveMeta(true); }
272: private void saveMeta(boolean bumpMyEpoch) throws IOException {
```
Only the 0-arg `saveMeta()` is `synchronized`. `addMySelfIfNeed` (`:125`) is `private void`, not synchronized, so on the constructor path (`MultiShard.java:96` → `:143`) **no monitor is held at all** while `nodes.json` is written and `initSlotsAgainAfterMultiShardLoadedOrChanged()` runs.
**What is wrong:** this is the load-bearing claim behind Gap 3 ("the control plane is mutable beans behind a monitor that the request path takes") and behind Checklist 6's "the only monitors that change are `MultiShard`'s, and only in the direction of *fewer*". It is contradicted by the very line the plan quotes. It also means the constructor-path re-initialisation is already off-monitor, which Task 18's "take the re-initialisation out of the `MultiShard` monitor" framing mis-describes for that path.
**Required:** correct the assertion to "`saveMeta()` (`:268`) is `synchronized`; `saveMeta(boolean)` (`:272`) inherits the monitor only when reached through `saveMeta()` / `reset` (`:105`), and holds **no** monitor on the constructor path (`MultiShard.java:96` → `:143`)".

#### R3-N12: `CrossSlotLsnTest`'s premise is deleted by Task 10, and the plan only re-points its private-field reads
**Severity:** Blocking
**Task / decision:** Task 10 `Files:` (plan:1047), Task 11 `Files:` (plan:1102), Task 10 Step 5 (plan:1077), Task 11 Step 5 (plan:1124)
**Evidence:** `CrossSlotLsnTest.groovy` (55 lines at `1797918b`) — the class javadoc at `:8-13` states the contract: "A cross-slot write through a `save*` `ShardContext` overload must advance the destination slot's LSN in the requesting client's `VeloUserDataInSocket` — the table `WAIT` iterates. The socket travels inside `ShardOpts`; dropping it silently stops cross-slot writes from counting toward WAIT." The `then:` block at `:48-54` asserts `userData.lastLsnBySlot[dstS.slot()]` is non-null, `> 0L` and equal to `oneSlot.seqBinlog.headLsn()`, and that the key set is exactly `{dstS.slot()}`.
The plan's only treatment is plan:1047 ("`:45` … returns `long`; `:49, 54` read the private field and are re-pointed in Task 11") and plan:1102 ("Both must switch to `getLastLsnBySlot()`").
**What is wrong:** re-pointing `:49, 54` to the public accessor fixes the `AGENTS.md` bypass but not the assertion. After Task 10 no slot worker writes the socket table, and there is no net worker and no `Request` on this spec path, so `getLastLsnBySlot()` returns `{}` and `:50-54` fail. `CrossSlotLsnTest` is in Task 10's and Task 11's regression commands, so both tasks go red. The plan performs the equivalent rewrite for `ShardStorageTest:216-232` (`'test set updates the socket last set lsn'`) but not here.
**Required:** rewrite `CrossSlotLsnTest` to assert the **returned** LSN from `SGroup.saveRedisSet(...)` (the shape Task 10 prescribes for `ShardStorageTest:216-232`), and say so in Task 10's `Files:`.

#### R3-N13: D19 and Task 14 disagree on `TopologySnapshot`'s component set
**Severity:** Blocking
**Task / decision:** D19 (plan:434) vs Task 14 Step 3 (plan:1222); Task 15 Step 3 (plan:1255)
**Evidence:** D19 (plan:434): "`TopologySnapshot` carries `ShardView[] slotToShard` (sized `MultiShard.TO_CLIENT_SLOT_NUMBER`, D3) **plus a `ShardView mySelf` and a `List<ShardView> shards`**, all immutable". Task 14 Step 3 (plan:1222): "`TopologySnapshot(long epoch, List<ShardView> shards, ShardView[] slotToShard)` — **three components, no `migration`**". Task 15 Step 3 (plan:1255): "`checkClusterSlot` reads … `current()` once and resolves `slotToShard[toClientSlot]` **plus the local shard view** from that one snapshot."
**What is wrong:** `mySelf` is required by D19 and by Task 15's implementation step but is absent from the record signature Task 14 tells the executor to write. Design `:448-449` also has no `mySelf` component, so the plan is internally split and neither half matches the design. Task 15 also needs the `epoch` for Checklist 10 ("reads exactly one snapshot per request"), which is present.
**Required:** reconcile — either add `ShardView mySelf` to Task 14's declared signature (and note it as an addition to design `:448-449`), or state how Task 15 derives the local shard view from `shards` + `slotToShard` alone.

#### R3-N14: there is no Task 19, and three cross-references still point at it
**Severity:** Medium
**Task / decision:** plan structure
**Evidence:** the task headings are Task 1, 2, 3, 4, 4b, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, **20 (final)** — no Task 19. Dangling references: Checklist 18 (plan:1445) "or the explicitly enumerated **Task 19** set"; D1 (plan:198) "Nothing in **Tasks 1–19** depends on it"; plan:114 "**Tasks 1–20** stand unchanged". Task 20's exit criteria (plan:1420) says "all 20 tasks committed (Tasks 1–20, including the new Task 4b)" — arithmetically 20 headings, but "Tasks 1–20" reads as a contiguous range.
**What is wrong:** Revision 2 added Task 4b and renumbered the final task from 19 to 20 without updating every reference. An executor reading Checklist 18 will look for a Task 19 that does not exist.
**Required:** renumber the final task to 19, or update the three references to "Task 20".

#### R3-N15: "15 internal recursive calls" is 18, in three places
**Severity:** Medium
**Task / decision:** `## Command Path Audit` (plan:63), D15 (plan:313), Task 10 `Files:` (plan:1037)
**Evidence:** `ShardStorage.java` at `1797918b` has **18** internal recursive write calls: `setNumber` at `:288`; `putToOneSlot` at `:299, :522, :550`; `set` at `:310` and the 11 `setNumber` branches `:331, :337, :341, :348, :352, :356, :363, :367, :371, :375, :381`; `setNumber` at `:476, :484`. All three plan locations state 15 while enumerating all 18.
**What is wrong:** the enumeration is complete and correct; only the count is wrong, and it is repeated three times (including the Task 10 `Files:` the executor works from).
**Required:** 15 → 18 in all three places.

#### R3-N16: the `BaseCommand` write-wrapper count is stated as 6, 7 and 9 in one task
**Severity:** Medium
**Task / decision:** Task 10 `Files:` (plan:1031), Task 10 Step 3 (plan:1069), D15 option (b) (plan:319)
**Evidence:** the wrapper **declarations** that call `ShardStorage` at `1797918b` are 9: `setNumber` `:1016`, `setCv` `:1027`, `set` `:1079`, `putToOneSlot` `:1097`, `remove` `:1114`, `removeDelay` `:1123` — plus the delegating overloads `setNumber` `:1007`, `set` `:1038`, `:1046`, `:1055`, `:1067`, `putToOneSlot` `:1089`. Plan:1031 says "**The six write wrappers** … All **seven** keep their public signatures"; plan:1069 says "`BaseCommand`'s **seven** wrappers"; plan:319 says "only `BaseCommand`'s **six** wrappers record an attribution".
**What is wrong:** three different counts for one set, and the enumeration at plan:1031 omits `setNumber:1007`, `set:1038`, `set:1046` (delegates — harmless, but the plan claims to enumerate declarations).
**Required:** state 6 leaf wrappers (or 9 including the `set`/`putToOneSlot`/`setNumber` overloads) consistently, and list the delegates as "no change".

#### R3-N17: D18's production hop is exercised by no named spec, and its inline fallback is a slot-worker write
**Severity:** Medium
**Task / decision:** D18 (plan:409-422), Task 11 `Files:` (plan:1097) and Step 1(d) (plan:1114), Checklist 11 (plan:1438)
**Evidence:** `SocketInspectorTest.mockTcpSocket` (`SocketInspectorTest.groovy:31-36`) calls `createUserDataIfNotSet` but never `SocketInspector.onConnect`, so `VeloUserDataInSocket.netWorkerEventloop` (`VeloUserDataInSocket.java:342`, set only at `SocketInspector.java:914-916`) stays `null`. `BlockingListTest.groovy:305-308` builds all four sockets with `mockTcpSocket`, so the D18 gate at `:329, :331` runs the **inline** branch — inside `BlockingList`'s `SlotHub.post(dstSlot, …)` lambda (`BlockingList.java:519-522`, `:568-571`), i.e. on the **destination slot worker**.
Task 11's exit criteria (plan:1135) say "the table is written only by the net worker (or by `applyWriteAttributionOnNetWorker` **on a socket's own net worker**, for the D18 waiter-socket case)"; Checklist 11 (plan:1438) says the same.
**What is wrong:** (a) the `loop.execute(...)` hop — the only branch that runs in production — is never exercised by any spec the plan names, so a broken hop is invisible; (b) the inline branch the gate does exercise is a slot worker writing a net-worker-owned table, which the plan's own invariant forbids and which the exit criteria's carve-out does not cover ("on a socket's own net worker" is false for an inline write from a slot worker).
**Required:** add a spec that sets `netWorkerEventloop` on a mock socket and asserts the attribution lands after the hop; and reword Checklist 11 / Task 11's exit criteria to name the inline-from-a-slot-worker fallback explicitly as an accepted, test-only path (or eliminate it).

#### R3-N18: D18 does not state how the LSN leaves `RGroup.pushToDestination`, and D15 mis-classifies `RGroup.java:1122`
**Severity:** Medium
**Task / decision:** D18 step 1 (plan:411), D15 table (plan:329)
**Evidence:** `RGroup.java:1119-1133` — `private static void pushToDestination(ShardContext ctx, ShardOpts opts, SlotWithKeyHash dstSlotWithKeyHash, boolean dstLeft, byte[] memberValueBytes, AsyncReply asyncReply)` with `moveDstCallback(ctx, opts, dstSlotWithKeyHash, dstLeft, memberValueBytes, asyncReply::complete);` at `:1122` as a bare statement. `pushToDestination` is not itself a `SlotHub` lambda.
D15's table (plan:329) classifies `RGroup.java:1122` as "`moveDstCallback(...)` inside `pushToDestination` | Yes — `moveDstCallback` gains a `long` return (D18)" under the heading "The `ShardFn<T>` inference hazard", and plan:335 says "a lambda whose body is a bare twin call (`BGroup:763`, `RGroup:1122`) changes `T` silently".
**What is wrong:** `:1122` is not a lambda body, so no `T` changes there. And D18 step 1 says only "its caller `pushToDestination` (`:1119-1133`, call at `:1122`) follow[s]" — it never says where the LSN goes, since `pushToDestination` returns `void` and has no attribution sink. So `RPOPLPUSH` / `LMOVE`'s destination write silently loses its `WAIT` attribution.
**Required:** move `RGroup.java:1122` out of the `ShardFn<T>` table into a "propagation" list, and state the sink for `pushToDestination`'s LSN (an `AtomicLong`, a returned record, or the `AsyncReply`).

#### R3-N19: Task 11 lists a `transferAsyncReply` overload that cannot call `applyAttributions`
**Severity:** Medium
**Task / decision:** Task 11 `Files:` (plan:1096)
**Evidence:** `MultiWorkerServer.java:740-749` — `@VisibleForTesting public Promise<ByteBuf> transferAsyncReply(Request request, AsyncReply reply, boolean isResp3)` takes **no** `ITcpSocket` and never calls `createUserDataIfNotSet`. Task 11 Step 3 (plan:1120) prescribes "one private `applyAttributions(Request, ITcpSocket)` in `MultiWorkerServer`, called from **both** reply paths".
**What is wrong:** the 3-arg overload is in `Files:` but has no socket, so `applyAttributions(Request, ITcpSocket)` cannot be called from it, and the plan does not say what (if anything) changes there. Either it is a stale entry or the attribution is silently skipped on that path.
**Required:** either drop `:740-749` from `Files:` with a note that it is not a reply path, or state how the attribution is applied there.

#### R3-N20: Task 11's `applyAttributions` call site is under-specified against the reply-suppression and error branches
**Severity:** Medium
**Task / decision:** Task 11 Step 3 (plan:1120), Step 1(c) (plan:1113)
**Evidence:** both reply paths early-return before serialisation: `MultiWorkerServer.java:701-707` and `:720-725` (`veloUserData.replyMode != ReplyMode.on` → `ByteBuf.empty()`), and both have an error branch at `:709-711` / `:726-728` (`if (e != null) return serializeError(request, e);`). Task 11 Step 3 says only "called from **both** reply paths before serialisation". Step 1(c) requires "test an error reply records no attribution".
**What is wrong:** "before serialisation" does not disambiguate the three exits. Placing the call at the top of the `.map` records an attribution for a `CLIENT REPLY OFF/SKIP` reply that is never written, and for an error reply that Step 1(c) forbids.
**Required:** state the exact position — after the `replyMode` check and after `e != null` — and say what happens for a discarded reply.

#### R3-N21: Task 13 arms the timeout on a reactor the coordinator may not have
**Severity:** Medium
**Task / decision:** D9 (plan:236), Task 13 Step 3 (plan:1190)
**Evidence:** D9 establishes that the coordinator is a **random** worker (`WGroup.parseSlots` returns empty at `:52-54` → `Request.getSingleSlot()` returns `SLOT_CAN_HANDLE_BY_ANY_WORKER` at `Request.java:214` → `MultiWorkerServer.java:637-641` picks `ThreadLocalRandom.current().nextInt(requestHandlerArray.length)`). Task 13 Step 3 says "the timeout uses the coordinator's `Reactor.delay` — the shape already at `WGroup.java:190-195` — and `timeoutEventloop` (`:206-215`) is deleted". `WGroup.java:190-195` is `var loop = timeoutEventloop(targets); if (loop != null) { timers.add(loop.delay(timeoutMillis, settle)); }`, i.e. the timer is armed only when a loop is found.
**What is wrong:** on the spec path (`BaseCommand.execute`, which is how `WGroupTest` drives `wait`) `Reactor.getCurrentReactorOrNull()` returns `null`, so no timer is armed — a behaviour change from today, where `timeoutEventloop` finds a written slot's loop and arms it. `WGroupTest`'s timeout cases would then hang or change reply. The plan does not address the null-reactor case.
**Required:** state the fallback when the coordinator has no reactor (arm on the first written slot's loop as today, or fail the assertion), and add a spec that pins it.

#### R3-N22: Task 18 Step 2's Expected for spec (d) describes a defect that is not in the tree
**Severity:** Medium
**Task / decision:** Task 18 Step 2 (plan:1364)
**Evidence:** plan:1364 — "(d) fails because the in-lambda `firstOneSlot()` call reaches `multiShard.firstToClientSlot()` (`LocalPersist.java:695`), a synchronized `MultiShard` reader, **from a slot worker**". At `1797918b`, `LocalPersist.initSlotsAgainAfterMultiShardLoadedOrChanged` (`:517-532`) iterates `initializedOneSlots()` at `:518` and calls `firstOneSlot()` at `:522` **on the calling thread** — there is no in-lambda form. The in-lambda form is what Revision 1 of the *plan* proposed; D20 exists precisely because Revision 1 wrote it that way.
**What is wrong:** spec (d) ("`test no slot worker enters the multi shard monitor during reinitialisation`") would **pass already** against the tree, not fail, so Task 18 has no red for (d). Its suggested assertion — "by asserting the resolved first slot was captured before any `SlotHub` body ran" — is not a monitor assertion and has no public observation point.
**Required:** re-derive (d)'s red from the tree (it is that the re-initialisation runs on the *calling* thread and mutates foreign slots, which is (a)), or state that (d) is a contract-pinning test that may pass already, like Task 7 Step 3 and Task 13 Step 1(b).

#### R3-N23: Task 18 Step 1(c)'s assertion is not implementable when `firstOneSlot()` is `null`
**Severity:** Medium
**Task / decision:** Task 18 Step 1(c) (plan:1357), D20 (plan:477, 480)
**Evidence:** plan:1357 — "assert `ConfForGlobal.initDynConfigItems` **was** applied and no slot's `DynConfig` is stale", with `localPersist.firstOneSlot() == null` as the precondition (`FGroupTest.groovy:284, 302`). `LocalPersist.java:522-531` applies `initDynConfigItems` to `firstOneSlot.getDynConfig()` — with `firstOneSlot() == null` there is no `OneSlot` to apply it to.
**What is wrong:** the assertion names no target. "No slot's `DynConfig` is stale" is satisfiable by applying to every slot; "was applied" is not observable without a target.
**Required:** name the target slot (or rule that the `null` case is out of scope and delete (c) together with D20's inline branch).

#### R3-N24: a non-resolving `--tests` filter remains in two Validation commands
**Severity:** Medium
**Task / decision:** Task 3 Step 5 (plan:793), Task 10 Step 5 (plan:1077)
**Evidence:** `git ls-tree -r 1797918b --name-only | grep -i MyRDBVisitor` returns only `src/main/java/io/velo/command/MyRDBVisitorEventListener.java`. `MyRDBVisitorEventListener` is exercised only by `src/test/groovy/io/velo/command/LGroupTest.groovy` and `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy`.
**What is wrong:** the plan discloses the problem and instructs the executor to "drop that filter and record the omission", which means the stated Validation command is not the command that runs. `SKILL.md`'s Compliance Gate requires "exact runnable `./gradlew :test --tests "<full name>"`". Revision 2's own audit counts it as one of the "2 not resolving" and treats the disclosure as the fix.
**Required:** remove `io.velo.command.MyRDBVisitorEventListenerTest` from both commands now and note that `LGroupTest` is the covering suite.

#### R3-N25: D15's instance-wrapper list is wrong even at its own count of 5
**Severity:** Medium
**Task / decision:** D15 (plan:317)
**Evidence:** plan:317 — "The 5 instance wrappers: `HGroup.saveRedisHH` (`:570, 577`), `SGroup.saveRedisSet` (`:1270`), `ZGroup.saveRedisZSet` (`:795`), `PGroup.saveHllBytes` (`:391`)". `HGroup.java:570` and `:577` are two declarations of `saveRedisHH`, so the list names 5 declarations by counting one family twice, while omitting `GGroup.java:570`, `HGroup.java:517`, `HGroup.java:524`, `LGroup.java:499` and `PGroup.java:376`.
**What is wrong:** see R3-N2; recorded separately because the specific anchor list is independently checkable in one read.
**Required:** replace with the 10 declarations listed in R3-N2.

#### R3-N26: the Command Path Audit's `XGroup` bullet cites one construction site and miscounts the parameters
**Severity:** Medium
**Task / decision:** `## Command Path Audit` (plan:83), D17 (plan:366)
**Evidence:** plan:83 — "`XGroup` 4-arg ctor `:77-82` … Reached from `src/main/java/io/velo/RequestHandler.java:570`." `XGroup.java:77` is `public XGroup(String cmd, byte[][] data, ITcpSocket socket, RequestHandler requestHandler, Request request)` — **5** parameters. And `RequestHandler.java` constructs it twice: `:369` (`new XGroup(Request.REPL_AS_CMD, null, socket, this, request)`) and `:570` (`new XGroup(XGroup.X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH, dataTransfer, socket, this, request)`).
**What is wrong:** the second site is unmentioned. It is affected by the same D17 change, and `RequestHandler.java:369` is the replication path, so an incomplete audit there is a real coverage gap.
**Required:** cite both `:369` and `:570`, and say "5-arg ctor".

#### R3-N27: `RequestHandler.java:200-214` is cited as the site that builds 26 reused instances
**Severity:** Low
**Task / decision:** `## Command Path Audit` (plan:83), D17 (plan:369)
**Evidence:** `RequestHandler.java:169` declares `private final BaseCommand[] commandGroups = new BaseCommand[26];`; the 26 constructions are `:178-203`; `:205-207` is the `for (var commandGroup : commandGroups) { commandGroup.init(this); }` loop; `reuseGGroup` / `reuseSGroup` are `:211-214`. The 26 instances are used only at `RequestHandler.java:298` (`commandGroups[firstByte - 'a']`) and `:306` (`commandGroups[23].parseSlots(...)`) — both read-only `parseSlots` calls, never `resetContext` or a write.
**What is wrong:** `:200-214` shows only 4 of the 26 constructions plus the loop, so the anchor does not support the claim; and the 26 instances are not a write-attribution staleness risk at all. The real reuse risk is `reuseGGroup` / `reuseSGroup`, which D17's `resetContext` row already covers.
**Required:** cite `:178-207` for the 26 instances and `:211-214` for the two reused write instances; drop the staleness claim for `commandGroups[]`.

#### R3-N28: `SocketInspectorTest.groovy:101` is a feature-method name, not a call site
**Severity:** Low
**Task / decision:** Task 11 `Files:` (plan:1100), Step 3 (plan:1120)
**Evidence:** `SocketInspectorTest.groovy:101` is `def 'test updateLastSetLsn keeps the highest lsn of every slot'() {`. The real calls are `:43, 106, 107, 108, 123` (5 sites). Plan:1100 lists `:43, 101, 106, 107, 108, 123` as "call the deleted `SocketInspector.updateLastSetLsn`"; plan:1120 says "the 6 `SocketInspectorTest` sites".
**What is wrong:** a Groovy feature-method name is a string and needs no change, so the executor would look for a call that is not there.
**Required:** 6 → 5 call sites; `:101` may stay in the rename list as an optional cosmetic change.

#### R3-N29: `MultiWorkerServer.java:741-749` omits the annotation line
**Severity:** Low
**Task / decision:** Task 11 `Files:` (plan:1096)
**Evidence:** `MultiWorkerServer.java:740` is `@VisibleForTesting`; `:741` is the declaration; `:749` is the closing brace.
**Required:** `:740-749` (or `:741-749` with the annotation noted).

#### R3-N30: D15's `MyRDBVisitorEventListener` lambda ranges are short
**Severity:** Low
**Task / decision:** D15 (plan:333), Task 10 `Files:` (plan:1042)
**Evidence:** the real lambda spans are `:95-98`, `:139-142`, `:170-175`; the plan says `:95-97`, `:139-141`, `:170-173`. The `return null;` lines (`:97`, `:141`, `:174`) are inside the plan's ranges, so the claim is directionally right.
**Required:** `:95-98`, `:139-142`, `:170-175`.

#### R3-N31: Task 20's doc sync leaves `doc/design/11_multithreading_design.md` self-contradictory
**Severity:** Low
**Task / decision:** Task 20 `Files:` (plan:1384) and Step 3 (plan:1403)
**Evidence:** `doc/design/11_multithreading_design.md:263-264` says `wait` is a barrier "since the per-slot `WAIT` table **has to be snapshotted** after the writes of the preceding pipelined commands". D21 keeps a **live** read at `WGroup.java:96` and moves only the clears.
**What is wrong:** Task 20 appends "the table is written and cleared only by the net worker; `WGroup` reads it but never clears it" to the same section without amending `:263-264`, so the doc ends up asserting both a snapshot and a live read.
**Required:** amend `:263-264` in the same step.

#### R3-N32: Task 2's guard description omits a condition
**Severity:** Low
**Task / decision:** Task 2 `Files:` (plan:731)
**Evidence:** plan:731 says the two blocks are "both guarded by `if (ConfForGlobal.isOnDynTrainDictForCompression)`". `ShardStorage.java:529` is `if (ConfForGlobal.isOnDynTrainDictForCompression) {`; `:552` is `if (ConfForGlobal.isValueSetUseCompression && ConfForGlobal.isOnDynTrainDictForCompression) {`.
**What is wrong:** the second block has two conditions; a spec written from the plan's description could set only `isOnDynTrainDictForCompression` and miss that `isValueSetUseCompression` also gates it.
**Required:** state both guards.

### Blind-spot sweep

Swept at `1797918b` with `git grep` over `src/main`, `src/main/groovy`, `src/test`, `dyn/src`, `dyn/test`. Found and folded into the findings above:

- **Other production callers of the changed symbols:** `BGroup.java:670` (`ShardStorage.remove`, discarded) — R3-N1, R3-N6. `PGroup.java:407` (`putToOneSlot`) — R3-N1. `SGroup.java:1588` (`removeDelay`) — R3-N1. `MyRDBVisitorEventListener.java`'s 7 unlisted lambdas — R3-N3. `RequestHandler.java:369` (second `XGroup` 5-arg construction) — R3-N26. `GGroup.java:570`, `HGroup.java:517, 524`, `LGroup.java:499`, `PGroup.java:376` (5 unlisted `save*` instance wrappers) — R3-N2.
- **Specs asserting on deleted or renamed fields:** `CrossSlotLsnTest.groovy:48-54` — R3-N12. `ShardStorageTest.groovy:216-232` and `:350-360` are correctly listed. `BlockingListTest.groovy:303-332` is correctly listed. `BlockingZSetTest.groovy` (11 `saveRedisZSet` lines) and `GGroupTest.groovy:881` are listed but their lines are not enumerated.
- **Reflection-based assertions:** `VeloUserDataInSocketTest.groovy:125-126` and `DownstreamRegistryTest.groovy:1100-1101` are correctly identified as needing no change under D21; the plan also correctly does not touch the `:98` / `:99-120` `isVolatile` assertions. `getDeclaredFields` is used nowhere in `src/test` or `dyn/test`.
- **`dyn/src` / `dyn/test` Groovy sites:** `ClusterxCommand.groovy`'s `.shards` reads/writes, `mySelfShard()` readers, epoch reads and migration-flag sites all match the plan's enumeration exactly. The 10 `as ShardFn` sites are correctly identified as calling no `ShardStorage` write.
- **Submodules:** `git grep -nE 'ShardStorage|BaseCommand|MultiShard|SocketInspector|VeloUserDataInSocket|WGroup|SlotHub|LocalPersist|OneSlot' 1797918b -- segment_common segmentweb` → no match. Nothing to migrate.
- **Scripts:** `scripts/slot_hub_capture_check.sh` (91 lines), `scripts/test_field_access_check.sh`, `scripts/jacoco_cover.py` (197 lines) all exist and accept the arguments the plan uses.
- **Design Phase 3 exit criteria (`docs/plans/2026-12-02-thread-ownership-model-design.md:457`):** "No monitor on `checkClusterSlot`" → Task 15 delivers it; "multi-slot `WAIT` test green" → Task 13; "old socket write fields removed" → already landed. The design cell also names `TopologyService`, `MigrationState`, `WriteAttribution` on `Request` — all delivered. The `wait` barrier, per-slot `WAIT` and `lastSet*` removal are correctly excluded as landed. **No design Phase 3 exit criterion is omitted.**
- **Forward references:** none found. Task 14 does not reference `MigrationState` (Task 16); Task 12 does not reference a coordinator (Task 13); Task 9 does not reference `WriteAttribution` (Task 10); Task 15 does not reference `MigrationState`. The two deviations from the design (D16 vs `:479`, D21 vs `:186`) are recorded in the plan body, in `## Open Review Question`, and in Task 20 Step 5.

### Conformance

- **Delivers the design's Phase 3 cell:** yes, in scope. `TopologyService` + `TopologySnapshot` + `ShardView` + `TopologyBuilder` (Task 14), `MigrationState` (Task 16), `WriteAttribution` on `Request` (Task 10), the net-worker-owned table (Tasks 11–12), the single coordinator (Task 13), and the two exit criteria that are not already landed.
- **Correctly excludes what Phase 2 landed:** yes. The `wait` barrier, the `lastSetSeq`/`lastSetLsn`/`lastSetSlot` removal, the per-slot intersection, the reusable per-ack listener and the `max` merge are all in the "Already landed" table with anchors I verified.
- **Does not re-do merged work:** correct. No task touches `SlotHub`'s hand-off primitives, `ShardOwner`, `IndexHandler`, `BlockingList.removeBySocket`, or `FailoverManager`.
- **Scope creep:** Task 8 / Task 9 (the `get` p50 budget) are carry-over debt from Phase 2's Validation status, not Phase 3 scope; the plan justifies them and gates Task 9 on D14. Acceptable, but worth flagging to the human as a scope question, since the design's Phase 3 cell does not include a performance task.
- **Open questions:** Q1 (D1, Phase 2b), Q2 (D11, ratchet classpath) and Q3 (D12, `checkMethodAccess`) are the right three, and D14 is correctly excluded as measurement-ruled. **Missing:** D16 and D21 are deviations from an *approved* design (`docs/plans/2026-12-02-thread-ownership-model-design.md:479` and `:186`) and are flagged for the human in Revision 2's prose, but they are **not** in `## Open Review Question` as questions with options. Given that the design doc is approved and the skill treats human rulings as round-0 verdicts, these two belong in the open-question list alongside Q1–Q3, not only in a "still open for the human" aside.

### Verdict

**not safe to execute**

Thirteen Blocking findings. The five that most change the plan's shape:

- **R3-N1** — the Command Path Audit table mis-attributes 11 of 39 write sites and omits `SGroup.java:1588`; Task 10 is written against it.
- **R3-N2** — 5 of the 28 `save*` twins are missing from the change set, which is exactly the "compiles and silently drops the LSN" failure the plan says it exists to prevent.
- **R3-N3** — 7 of `MyRDBVisitorEventListener`'s 10 hand-off lambdas are missing from D15's table, silently dropping `load-rdb`'s attribution.
- **R3-N4 / R3-N5 / R3-N6** — three of the six new decisions (D16, D17, D15's `BGroup` row) prescribe code that does not compile or does not exist.
- **R3-N9 / R3-N10 / R3-N11 / R3-N13** — D20's sketch drops the case Task 18 pins; Task 14 breaks a synchronous `IOException` contract that `MultiShardTest:195` and the constructor path depend on; a Current Code Findings claim is contradicted by the line it quotes; and `TopologySnapshot`'s components disagree between D19 and Task 14.

Revision 2 fixed 30 of Round 2's 40 findings outright and improved 6 more — the anchor set is now mechanically clean, the `save*`/`mySelfShard()`/`.shards`/epoch/migration-flag Groovy inventories are exact, and the `--tests` filters are almost all real. But the six decisions created under review pressure (D16–D21) each carry at least one defect, and the three that prescribe code (D16, D17, D15's `BGroup` row, D20's sketch) prescribe code that cannot be written as stated. Per `SKILL.md:43`, every revision requires re-review; this is round 3 of a maximum 5.

**Recommended path to approval:** R3-N1 … R3-N13 are all local, mechanical corrections to text the plan already has — no new tasks, no new decisions. Round 4 should be able to reach `approvable after <ids>` or better if Revision 3 fixes them and re-runs the anchor audit against `1797918b`.

---

## Revision 3 — Response to Round 3 (AI agent 1, 2026-12-08)

All 13 Blocking findings, all 14 Medium findings, all 5 Low findings and the meta-finding were re-verified against the tree **at `1797918b`** (`git show 1797918b:<path>` / `git grep <pattern> 1797918b -- …`) before responding. **No build, test or benchmark was run; no file other than this plan was modified; no git state was mutated.** The two review sections (`## Review — Round 2`, `## Review — Round 3`) and `## Revision 2` are byte-identical to what was appended — verified by `diff` against `/tmp/opencode/phase3_plan_before_rev3.md` restricted to lines 1842–2897.

### Method

- **Every count Round 3 asserted was re-run, not copied.** Where Round 3's own number was wrong, I used mine and say so (R3-N16's "9" wrapper declarations is 12 — the reviewer's own anchor list `BaseCommand.java:1007, 1016, 1027, 1038, 1046, 1055, 1067, 1079, 1089, 1097, 1114, 1123` has 12 entries; R3-N3's `MyRDBVisitorEventListener` lambda ranges `:115-118`, `:145-148`, `:178-181` are one line short — the real closing `}));` lines are `:119`, `:149`, `:182`).
- **Three facts Round 3 did not have were derived and are load-bearing:** (i) `firstOneSlot() != null ⟹ first.slot() ∈ initializedSlotNumbers()`, and `initializedSlotNumbers().isEmpty() ⟹ firstOneSlot() == null` (from `LocalPersist.java:137-148, 186, 194, 685-697, 736-746`) — this is what makes D20's corrected sketch provably correct; (ii) `SlotHub.invoke`'s `whenComplete` callback runs on the **completing** thread, which for a cross-slot fan-out is a destination slot worker, not the origin — which is why D25 adds the "record before the reply completes" ordering rule; (iii) `MultiShard` is constructed **inside** `LocalPersist`'s constructor (`LocalPersist.java:435`) and its own constructor publishes through `saveMeta` (`:96` → `:143`), so `TopologyService` cannot hang off `LocalPersist.getMultiShard()` — corrected in D2.
- **One thing I could not resolve from the tree, and did not fake:** which slot (if any) should receive `ConfForGlobal.initDynConfigItems` when `firstOneSlot()` is `null`. It is now **Q6 / D23** with options and a provisional ruling, not a silent assumption.

### Findings table

| ID | Severity | Disposition | What changed | Evidence |
|---|---|---|---|---|
| **R3-N1** | Blocking | **fixed** | The `## Command Path Audit` write table is **rebuilt from the tree**: one row per entry point, each listing its own sites only, with a count column that adds up (`set` 19, `setCv` 3, `setNumber` 1, `putToOneSlot` 2, `remove` 3, `removeDelay` 11 = **39** in **14** files). `PGroup.java:407` moved to `putToOneSlot`; `BGroup.java:670` to `remove`; the 10 `removeDelay` sites including **`SGroup.java:1588`** to `removeDelay`. The reproduce command is now `git grep -nE 'ShardStorage\.(set\|setCv\|setNumber\|putToOneSlot\|remove\|removeDelay)\(' 1797918b -- src/main dyn/src`. | `BaseCommand.java:1017, 1028, 1080, 1098, 1115, 1124`; `BGroup.java:668, 670`; `CGroup.java:692`; `DGroup.java:323`; `GGroup.java:585, 589, 773`; `HGroup.java:549, 558, 593, 602`; `IGroup.java:424, 462, 505, 613`; `LGroup.java:483, 492`; `MGroup.java:417, 524, 752`; `MyRDBVisitorEventListener.java:96, 140, 172`; `PGroup.java:407`; `RGroup.java:456, 800, 962, 964`; `SGroup.java:1258, 1267, 1588`; `ZGroup.java:780, 789` |
| **R3-N2** | Blocking | **fixed** | `23` → **28** `save*` twins in every plan-body location (the Command Path Audit heading, the Scope bullet, D10 option (b), D15, Task 10's heading / `Files:` / exit criteria, Checklist 21). D15 now carries a **28-row declaration table** grouped 11 / 7 / **10**, naming all ten instance wrappers. | `GGroup.java:570, 582`; `HGroup.java:517, 524, 543, 570, 577, 590`; `LGroup.java:457, 464, 470, 480, 499`; `PGroup.java:376, 380, 391, 395`; `SGroup.java:1219, 1228, 1238, 1244, 1255, 1270`; `ZGroup.java:754, 761, 767, 777, 795` — `11 + 7 + 10 = 28` |
| **R3-N3** | Blocking | **fixed** | D15's lambda table, the Command Path Audit's lambda section, Task 10's `Files:` and Checklist 21 now list **all ten** `MyRDBVisitorEventListener` lambdas with their real ranges and what each writes. D15's own "must be rewritten to `return <lsn>;`" rule now applies to all ten. | `MyRDBVisitorEventListener.java:95-98` (`set` `:96`), `:115-119` (`LGroup.saveRedisList` `:117`), `:128-131` (`HGroup.saveRedisHH` `:129`), `:139-142` (`set` `:140`), `:145-149` (`HGroup.saveRedisHashKeys` `:147`), `:159-162` (`HGroup.saveRedisHH` `:160`), `:170-175` (`set` `:172`), `:178-182` (`HGroup.saveRedisHashKeys` `:180`), `:190-193` (`SGroup.saveRedisSet` `:191`), `:200-203` (`ZGroup.saveRedisZSet` `:201`) |
| **R3-N4** | Blocking | **fixed** | D16's `DGroup` rewrite is replaced by a **compiling** form: a parallel `ArrayList<Short> promiseSlots` filled in the `:315-328` loop next to `promises`, and an **indexed** aggregation loop at `:339-346` that reads `promiseSlots.get(i)`. `slotWithKeyHash` (`:301` / `:322`) and `slot` (`:316`) are no longer referenced from `:332-349`. | `DGroup.java:300-307` (`:301`), `:312`, `:315-328` (`:316`, `:322`), `:332-349` (`:341-342`, `:348`) |
| **R3-N5** | Blocking | **fixed** | **New D25.** One name, `recordWrite(short, long)`, on `Request` (first non-zero attribution → the primitive pair; later ones → `extraWrites`) and on `BaseCommand` (**a no-op when `request == null`**). Creation is assigned to Task 10 Step 3; `mergeExtraWrite` is gone from the plan. D25 also adds the **ordering rule**: `recordWrite` must precede the `asyncReply.complete(...)` it belongs to, because the `CompletableFuture` completion is the happens-before edge to the net worker. | `BaseCommand.java:429-441, 500-533` (the two paths where `request` is null); `AsyncReply.java:20-21, 74-76, 141`; `MultiWorkerServer.java:681-697` (the slot→net edge); `DGroup.java:339-348`; `BGroup.java:764-770` |
| **R3-N6** | Blocking | **fixed** | **New D26.** D15's "`T` was inferred from a `void` twin; must become `Long`" is deleted as factually wrong. `storeBitopResult` keeps returning `Reply`; `T` stays `Reply`; `asyncReply.complete(r1)` at `:769` is untouched. The LSN travels through a captured `AtomicLong`, and `BGroup.java:670`'s previously-discarded `remove` now contributes its `lsn()` (its `removed` bit stays discarded, so `BITOP`'s reply is unchanged). `BGroup.java:670` is added to the `remove` inventory. | `BGroup.java:666-673` (`:666` `private static Reply`, `:668` `set`, `:670` `remove`, `:672` `return new IntegerReply(result.length)`), `:762-770` (`:763` lambda, `:769` `asyncReply.complete(r1)`) |
| **R3-N7** | Blocking | **fixed** | **New D22.** D17's `XGroup.java:79` → 2-arg `init` substitution is **withdrawn**. The row now says: keep `super.init(requestHandler)` at `:79`, keep the two hand copies at `:80-81`, and add `this.request = request;` at `:82`. The reason is stated precisely: `XGroup` copies **2** fields, `init(RequestHandler, Request)` copies **3**, adding `bigStringNoMemoryCopy` (`:801`), which flows through `shardOpts()` (`:765`) into `ShardOpts.big` (`ShardOpts.java:28`, read at `:37`). A new spec pins `ShardOpts.of(xGroup).big() == null`. | `XGroup.java:77-82`; `BaseCommand.java:315, 765, 797-803` (`:801`); `ShardOpts.java:28, 37` |
| **R3-N8** | Blocking | **fixed** | D17's `init(RequestHandler, Request)` row now states the assignment must be the **last** statement, after the delegating `this.init(requestHandler)` at `:798` and before `return this;` at `:802`, with the failure mode spelled out (an assignment at the top is immediately nulled, so `request` is `null` on the normal production path and every write attributes nothing). | `BaseCommand.java:797-803` (`:798`, `:802`); `RequestHandler.java:247` |
| **R3-N9** | Blocking | **fixed** | D20's sketch is corrected on all three defects. (a) the `first == null` + non-empty-slots case — the one `FGroupTest:280-302` pins — is now handled explicitly; (b) `applyFirstSlotDynConfig` is declared **null-tolerant**; (c) the "exactly today's behaviour … instead of skipping it" claim is dropped and replaced by the **proved invariant** (`first != null ⟹ first.slot() ∈ initializedSlotNumbers()`; `initializedSlotNumbers().isEmpty() ⟹ first == null`) plus a `NO_FIRST_SLOT` sentinel. Which slot (if any) receives `initDynConfigItems` when `firstOneSlot()` is `null` is now **Q6 / D23**, not an assumption. | `LocalPersist.java:137-148, 186, 194, 432-435, 517-532, 685-697, 736-746`; `SlotHub.java:191-210, 343-346`; `FGroupTest.groovy:280-302` (`:284`, `:302`) |
| **R3-N10** | Blocking | **fixed** | **New D24.** The four `MultiShard` mutation methods **keep `public synchronized … throws IOException`** and **keep their `catch (IOException e)` rollbacks reachable** (`:116-122`, `:206-211`, `:235-238`); they delegate through a new synchronous `TopologyService.applyOnWriterThread(...) throws IOException` that submits to the writer executor, blocks and rethrows. A per-method table states the new body, the `throws`, and the rollback. `MultiShardTest:195`'s assertions (`:208-211`, `:228` `saveThrew`, `:229-231`, `:233-265`) are enumerated as preserved. The interim stall between Task 14 and Task 17 is stated explicitly (it equals today's behaviour). D2's `TopologyService` construction site is corrected to `MultiShard`'s constructor. | `MultiShard.java:93-97` (`:96`), `:105-123` (`:115`, `:116-122`), `:125-145` (`:143`), `:193-213` (`:205`, `:206-211`), `:223-239` (`:234`, `:235-238`), `:268-288`; `MultiShardTest.groovy:195-231`; `LocalPersist.java:435, 778`; design `:375, 445` |
| **R3-N11** | Blocking | **fixed** | The false monitor claim is corrected in all three places it appeared: Current Behavior item 3, Target Behavior item 3, the `## Current Code Findings` bullet (with the `saveMeta` / `saveMeta(boolean)` excerpt), and Checklist 6. The corrected statement: `saveMeta()` (`:268`) is `public synchronized`; `saveMeta(boolean)` (`:272`) is `private void` and **not** `synchronized`, so it holds a monitor only when reached through a `synchronized` caller, and holds **none** on the constructor path (`:96` → `addMySelfIfNeed` `:125` → `:143`). A new finding bullet records that at construction time `initializedOneSlots()` is empty, so today's constructor-path re-initialisation is already a no-op. | `MultiShard.java:125` (`private void addMySelfIfNeed`), `:143`, `:268-270`, `:272`, `:287`; `LocalPersist.java:432, 435, 437-446` |
| **R3-N12** | Blocking | **fixed** | Task 10's `Files:` now **rewrites `CrossSlotLsnTest` the way it rewrites `ShardStorageTest:216-232`**: the class javadoc at `:8-13` is rewritten to the new contract, the `when:` block captures the returned `long` from `SGroup.saveRedisSet(...)` at `:45` (via `harness.runOnWorker`, which returns the closure's value), and the `then:` block at `:48-54` becomes `lsn != null` / `lsn > 0L` / `lsn == oneSlot.seqBinlog.headLsn()` / `getLastLsnBySlot().isEmpty()` / `ShardOpts.of(group).socket() == sock`. The two untyped-receiver private-field reads at `:49, 54` are re-pointed here so Task 10's own regression command stays green. | `CrossSlotLsnTest.groovy:8-13, 30, 45, 48-54`; `MultiWorkerTestHarness.groovy:137-154`; `ShardStorageTest.groovy:216-232` |
| **R3-N13** | Blocking | **fixed** | The `TopologySnapshot` component set is now stated in exactly **one** place. Task 14 Step 3 declares `TopologySnapshot(long epoch, List<ShardView> shards, ShardView[] slotToShard, @Nullable ShardView mySelf)` — four components, no `migration`; Task 16 grows it to five. D19, Task 14's `Reference:` and Task 20's doc sync all record `mySelf` as an **addition to design `:448-449`**, with the reason (`checkClusterSlot` needs the identity comparison `expectRequestShard != mySelfShard` at `MultiWorkerServer.java:402`, which `slotToShard` cannot supply for a shard owning no client-slot range; `mySelf` must be `@Nullable` because `mySelfShard()` is and `:383-386` already handles null). Task 15 Step 3 now says `snapshot.mySelf()`. | plan D19 / Task 14 Step 3 / Task 15 Step 3; design `:448-449`; `MultiShard.java:152`; `MultiWorkerServer.java:383-386, 402` |
| **Meta** | — | **fixed** | **D16 and D21 are now Q4 and Q5 in `## Open Review Question`**, each with options, a provisional ruling, evidence and the "if the human rules the other way" consequence. **D23 is Q6** (R3-N9 / R3-N23). The section preamble, the Decisions preamble and Checklist 20 all now say **six** human rulings, and the "Not human questions, and why" paragraph is rewritten. | plan `## Open Review Question` Q4/Q5/Q6; `## Decisions` preamble; Checklist 20; design `:479`, `:186` |
| **R3-N14** | Medium | **fixed** | No Task 19 exists, so every cross-reference now says "Tasks 1–18 and the final regression task": Q1's "If the human rules (a)", D1's "Nothing in Tasks 1–19", and Checklist 18's "the explicitly enumerated Task 19 set". Each site carries a one-line note explaining the renumbering. | plan Q1, D1, Checklist 18; task headings |
| **R3-N15** | Medium | **fixed** | `15` → **18** internal recursive calls in all three places (Command Path Audit, D15, Task 10 `Files:` / Step 3), with the arithmetic `1 + 3 + 1 + 11 + 2 = 18` shown. | `ShardStorage.java:288, 299, 310, 331, 337, 341, 348, 352, 356, 363, 367, 371, 375, 381, 476, 484, 522, 550` |
| **R3-N16** | Medium | **fixed (with a correction to the reviewer's own count)** | Task 10's `Files:` now carries a **table of all 12 declarations**: **6 leaf** wrappers that call `ShardStorage` and record the LSN (`:1016, :1027, :1079, :1097, :1114, :1123`) and **6 delegating overloads that need no change** (`:1007, :1038, :1046, :1055, :1067, :1089`). Task 10 Step 3 says "6 leaf" and "6 delegating overloads". D15 option (b) says "six leaf". **Round 3 said "9"; its own anchor list has 12 entries, and I used 12.** | `BaseCommand.java:1007, 1016, 1017, 1027, 1028, 1038, 1046, 1055, 1067, 1079, 1080, 1089, 1097, 1098, 1114, 1115, 1123, 1124` |
| **R3-N17** | Medium | **fixed** | (a) Task 11 gains **Step 1(e)**, a spec that gives a mock socket a real `netWorkerEventloop` and asserts the attribution is **not** visible synchronously from the calling slot worker and **is** visible after the loop drains — the production `loop.execute(...)` hop is no longer unexercised. (b) Task 11's exit criteria and Checklist 11 are reworded to name the **inline-from-a-slot-worker** branch explicitly as an accepted, test-only fallback (a socket with no `netWorkerEventloop` has no net worker to hop to) rather than claiming it runs "on a socket's own net worker". | `SocketInspectorTest.groovy:31-36`; `VeloUserDataInSocket.java:342`; `SocketInspector.java:914-916`; `BlockingListTest.groovy:305-308, 329-332`; `BlockingList.java:519-522, 568-571` |
| **R3-N18** | Medium | **fixed** | `RGroup.java:1122` is moved **out** of the `ShardFn<T>` table into D15's new "LSN propagation out of a non-lambda caller" list, with the note that `pushToDestination` is `private static void` and `:1122` is a bare statement, so no `T` changes there. D18 step 1 now states the sink: `pushToDestination` gains an `AtomicLong lsnSink` parameter, sets it from the `:1122` call, and every caller records it before completing its own `AsyncReply`. | `RGroup.java:1119-1133` (`:1122`), `:760-764`, `:777-802` (`:800`) |
| **R3-N19** | Medium | **fixed** | `MultiWorkerServer.java:740-749` is moved from `Files:` to **read-only context, NOT modified**, with the reason stated: the 3-arg `transferAsyncReply` takes no `ITcpSocket` and never calls `createUserDataIfNotSet`, so `applyAttributions(Request, ITcpSocket)` cannot be called from it; it is a spec-only helper and no production reply reaches it. Task 11's exit criteria say so explicitly. | `MultiWorkerServer.java:740` (`@VisibleForTesting`), `:741` (declaration), `:749` (closing brace) |
| **R3-N20** | Medium | **fixed** | Task 11 Step 3 now carries a **table of the three exits** of each reply path (reply-suppressed `:701-707` / `:720-725`; error `:709-711` / `:726-728`; success `:713` / `:730`) and the rule: `applyAttributions` runs **only on the success exit, immediately before `serializeReply(...)`**. A discarded `CLIENT REPLY OFF/SKIP` reply and an error reply both record **no** attribution, which is what Step 1(c) pins. The `isReuseNetWorkerEventloop` branch is placed the same way. | `MultiWorkerServer.java:699-714, 717-732, 611-633` (`:618-626`, `:628-632`) |
| **R3-N21** | Medium | **fixed** | Task 13 Step 3 now states the null-reactor fallback: when `Reactor.getCurrentReactorOrNull()` is `null` (the spec path — `BaseCommand.execute`, which is how all of `WGroupTest` drives `wait`) the timer is armed on the **first written slot's loop**, exactly as `timeoutEventloop` did; `timeoutEventloop` (`:206-215`) is renamed `firstWrittenSlotLoop` and kept, and a new spec `test the wait timeout still fires when the coordinator has no reactor` pins it. The failure mode (no timer at all ⇒ `WGroupTest`'s timeout cases hang) is stated. | `WGroup.java:52-54, 190-195, 206-215`; `Request.java:203, 208-219` (`:214`); `MultiWorkerServer.java:637-641`; `BaseCommand.java:500-533` |
| **R3-N22** | Medium | **fixed** | Spec (d) is **deleted as a runtime spec** and its intent folded into (a) plus a **new Step 6 static gate** (`rg -n 'firstOneSlot\(\)\|firstToClientSlot\(\)\|mySelfShard\(\)' src/main/java/io/velo/persist/LocalPersist.java` must show no call lexically inside a `SlotHub` lambda). The plan states plainly that the in-lambda defect is **not in the tree** — `LocalPersist.java:517-532` calls `firstOneSlot()` at `:522` on the calling thread — and that the in-lambda form was Revision 1's plan, which is why D20 exists. Task 18 Step 2's Expected is rewritten accordingly. | `LocalPersist.java:517-532` (`:518`, `:522`), `:695` |
| **R3-N23** | Medium | **fixed** | Task 18 Step 1(c) is rewritten to assert only what is observable under Q6 option (a): the future completes without throwing; every initialised slot's `clearGlobalMetricsCollect()` ran on its own owner thread; **no** slot's `DynConfig` value changed; `applyFirstSlotDynConfig(null)` returns without throwing. The plan states that Revision 2's "`initDynConfigItems` **was** applied" names no target and is not implementable, and that under Q6 (b)/(c) the spec is rewritten to name the target. | `LocalPersist.java:522-531` (`:523`); `FGroupTest.groovy:280-302` |
| **R3-N24** | Medium | **fixed** | `--tests "io.velo.command.MyRDBVisitorEventListenerTest"` is **removed** from both Task 3 Step 5 and Task 10 Step 5, and each command now names `LGroupTest` as the covering suite. The plan no longer discloses-and-drops a filter. | `git ls-tree -r 1797918b --name-only \| grep -i MyRDBVisitor` → only the main source; `src/test/groovy/io/velo/command/LGroupTest.groovy` |
| **R3-N25** | Medium | **fixed** | D15's instance-wrapper list is replaced by the 10 declarations (see R3-N2). The specific defect — counting `HGroup.saveRedisHH (:570, 577)` as two entries of one family while omitting five real declarations — is called out by name. | `GGroup.java:570`; `HGroup.java:517, 524, 570, 577`; `LGroup.java:499`; `PGroup.java:376, 391`; `SGroup.java:1270`; `ZGroup.java:795` |
| **R3-N26** | Medium | **fixed** | The Command Path Audit and D17 now say **5-arg** constructor and cite **both** construction sites — `RequestHandler.java:369` (the replication path) and `:570` (the dispatch path). | `XGroup.java:77`; `RequestHandler.java:369, 570` |
| **R3-N27** | Medium | **fixed** | The Command Path Audit now cites `:178-207` for the 26 `commandGroups[]` constructions (declaration `:169`, loop `:205-207`) and `:211-214` for `reuseGGroup` / `reuseSGroup`, and **drops the staleness claim for `commandGroups[]`** with the reason (its only uses are read-only `parseSlots` at `:298` and `:306`). D17's bullet is corrected the same way. | `RequestHandler.java:169, 178-207, 205-207, 211-214, 298, 306, 579, 611` |
| **R3-N28** | Low | **fixed** | "6 `SocketInspectorTest` sites" → **5** call sites (`:43, 106, 107, 108, 123`); `:101` is identified as the **feature-method name** and marked an optional cosmetic rename, not a required change. | `SocketInspectorTest.groovy:43, 101, 106, 107, 108, 123` |
| **R3-N29** | Low | **fixed** | The 3-arg `transferAsyncReply` entry now cites `:740-749` with the annotation line named. | `MultiWorkerServer.java:740` (`@VisibleForTesting`), `:741`, `:749` |
| **R3-N30** | Low | **fixed** | All ten `MyRDBVisitorEventListener` lambda ranges are the real ones (`:95-98`, `:115-119`, `:128-131`, `:139-142`, `:145-149`, `:159-162`, `:170-175`, `:178-182`, `:190-193`, `:200-203`). **Round 3's own ranges for `:115-118`, `:145-148` and `:178-181` were one line short of the closing `}));`; I used the real ones.** | `MyRDBVisitorEventListener.java:95-203` |
| **R3-N31** | Low | **fixed** | Task 20's `Files:` and Step 3 now **amend `:263-264` in the same step** as the appended sentence, replacing "has to be snapshotted after the writes of the preceding pipelined commands" with "has to be fully applied by the net worker before `wait` runs, after the writes of the preceding pipelined commands", so the doc no longer asserts both a snapshot and D21's live read. | `doc/design/11_multithreading_design.md:259-267` (`:263-264`), 338 lines at `1797918b` |
| **R3-N32** | Low | **fixed** | Task 2's `Files:` states **both** guards: `:529` is `if (ConfForGlobal.isOnDynTrainDictForCompression)`; `:552` is `if (ConfForGlobal.isValueSetUseCompression && ConfForGlobal.isOnDynTrainDictForCompression)`, with the warning that a spec written from a single-condition description never enters the raw branch. | `ShardStorage.java:529, 552` |

### New decisions ruled in this revision

| ID | Question | Ruling | Reasoning in one line |
|---|---|---|---|
| **D22** | How does `XGroup` get its `Request` carrier without changing `ShardOpts`? | Keep `super.init(requestHandler)` at `XGroup.java:79` and the two hand copies at `:80-81`; **add `this.request = request;` at `:82`** | The 2-arg `init` copies a **third** field (`bigStringNoMemoryCopy`, `BaseCommand.java:801`) that flows into `ShardOpts.big`, so the substitution is not behaviour-preserving; one line sets exactly the field D17 needs and covers both construction sites. |
| **D23** | What happens when `firstOneSlot()` is `null`? | `applyFirstSlotDynConfig` is **explicitly null-tolerant**; the `null` case preserves today's skip (`LocalPersist.java:523`). **The target question is Q6.** | With `firstOneSlot() == null` there is no `OneSlot` to apply `initDynConfigItems` to; (b) `oneSlots[0]` and (c) every slot are behaviour changes with no recorded justification, so they need a human ruling rather than a plan assumption. |
| **D24** | How do `MultiShard`'s four synchronous `throws IOException` methods survive as delegates of an asynchronous writer? | Keep all four **synchronous and `throws IOException`**; add `TopologyService.applyOnWriterThread(UnaryOperator<TopologyBuilder>) throws IOException` (submit, block, rethrow); keep every `catch (IOException e)` rollback reachable | Deleting a landed synchronous contract and four `catch` blocks to satisfy `MultiShardTest:195` for no benefit the design asks for is a bad trade; the constructor path has no slot workers and its re-initialisation is already a no-op, so blocking on the writer future there is safe. |
| **D25** | One attribution helper, named once, null-safe, and correctly ordered | `recordWrite(short, long)` on `Request` **and** on `BaseCommand`; `BaseCommand`'s is a **no-op when `request == null`**; every call **precedes** the reply completion it belongs to | Two undefined names would have become a third; a null `request` on `execute` (the entry point of ~2400 spec call sites) would have NPE'd the suite; and recording after `asyncReply.complete(...)` races the net worker's read because the `CompletableFuture` completion **is** the happens-before edge. |
| **D26** | How does `BGroup`'s `BITOP` destination write carry its LSN without changing `T`? | `storeBitopResult` keeps returning `Reply` and gains an `AtomicLong lsnSink`; `T` stays `Reply`; `recordWrite(dstS.slot(), dstLsn.get())` runs **before** `asyncReply.complete(r1)` | Revision 2's "must become `Long`" would have broken `BITOP`'s client-visible reply at `:769`; the captured `AtomicLong` is not a `BaseCommand` instance member, so `R1` stays 0, and `BGroup.java:670`'s discarded `remove` finally contributes its LSN. |

### What this revision deliberately does not do

- **It does not run anything.** Every claim about runtime behaviour is a static prediction: whether `slotMismatchCount()` is 2 or 3 for a `load-rdb` run, whether `BlockingListTest:329` actually goes green under D18's inline branch, whether Task 11 Step 1(e)'s hop spec can observe the hop through the public `onConnect` path, whether `WGroupTest`'s 14 replies are byte-identical under D21, the `Unresolved rx` count after Task 6, the `fork=2` p50, whether a new poison branch poisons a real production method, and whether `MultiShardTest:195` survives D24's `applyOnWriterThread`.
- **It does not decide Q1–Q6.** Q1 / Q2 / Q3 were already open; Q4 (D16), Q5 (D21) and Q6 (D23) are new. D14 is ruled by Task 8's measurement, not by a person.
- **It does not migrate the 79 `.shards` spec references or the 4 `Shard`-identity assertions.** D19 rules them out of scope and records the equality contract a future migration would need.
- **It does not add a task for N6 or the four deferred N7 sub-items**, and it does not add tasks for any Round 3 finding — all 32 findings were local corrections to text the plan already had.
- **It does not change `MultiShard`'s public signatures.** D24 keeps all four mutation methods synchronous; no method becomes asynchronous in this plan.
- **It does not touch the appended `## Review — Round 2`, `## Revision 2` or `## Review — Round 3` sections.** They are the reviewers' record and are byte-identical to what was appended (verified by `diff`).
- **It does not commit anything.** This plan is **untracked** in the working tree, so neither revision can be diffed — the same process gap the Phase 2 plan recorded at `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3003`. **Committing the plan before Stage 3 is still recommended.**

### Post-edit anchor audit

Baseline: **`1797918b`**. Extractor: every `path:line` / `path:start-end` token, **including** the plan's dominant `File.java:1, 2, 3` list form (each comma-separated number expanded into its own token) and the `jacoco_cover.py <FQCN> <start> <end>` form. Resolution via `git show 1797918b:<path>` for repo paths (the path index is built from `git ls-tree -r 1797918b`, **not** from the working tree, which carries 41 unrelated uncommitted entries plus untracked runtime artifacts such as `velo-data/persist/nodes.json`) and the filesystem for the `/tmp/opencode/...` tokens. Bare `:NNN` continuations are attributed to the nearest preceding path token on the line, then re-tried against every other path token on the line, every class name mentioned on the line, and every path in the enclosing markdown block; a token is reported bad only when it is out of range for **all** of them.

| Metric | Whole file | **Plan body (1–1841)** |
|---|---|---|
| Total tokens (expanded) | 4218 | **2114** |
| Unique raw tokens | 1780 | — |
| Resolve **and** in range at `1797918b` | 4116 | **2102** |
| Out of range (mechanical) | 38 | **12** |
| Unresolvable | 0 | **0** |
| Ambiguous basenames | 0 | **0** |
| Bare tokens resolved via a non-nearest candidate (all in range) | 1232 | — |
| Intentionally-quoted stale / fabricated anchors, skipped | 10 | — |
| Paths the plan creates (expected to be absent at HEAD) | 32 refs / 13 distinct | — |

**By section:**

| Section | Tokens | Mechanically out of range |
|---|---|---|
| **Plan body (1–1841)** | **2114** | **12** |
| `## Review Feedback` / Round 1 / Revision 1 (1842–1959) | 89 | 0 |
| `## Review — Round 2` (1960–2329) | 552 | 22 |
| `## Revision 2` (2330–2456) | 516 | 1 |
| `## Review — Round 3` (2457–2900) | 509 | 3 |
| `## Revision 3` (2901–3053) | 438 | 0 |

**The 12 plan-body tokens flagged by the mechanical pass are all bare `:NNN` continuations whose subject is a class named in prose rather than as a `path:line` token. Each was hand-verified against its true subject:**

| Plan line | Token(s) | True subject | Lines at `1797918b` | Verdict |
|---|---|---|---|---|
| 467 | `:332`, `:348` (×2) | `src/main/java/io/velo/command/DGroup.java` | 626 | **in range** — `Promises.all(promises).whenComplete` at `:332`; `asyncReply.complete(new IntegerReply(n))` at `:348` |
| 772 | `:666-673` | `src/main/java/io/velo/command/BGroup.java` | 2371 | **in range** — `private static Reply storeBitopResult(...)` at `:666`; `return new IntegerReply(result.length)` at `:672` |
| 784 | `:762-770` | `src/main/java/io/velo/command/BGroup.java` | 2371 | **in range** — the `SlotHub.invoke(...).whenComplete(...)` BITOP lambda; `asyncReply.complete(r1)` at `:769` |
| 1028 | `:588-610` | `src/main/java/io/velo/ShardStorage.java` | 683 | **in range** — `handleTrainSampleResult` declaration at `:588`, closing brace at `:610` |
| 1200 | `:1773-1774` | `src/main/java/io/velo/tools/SlotHubCaptureCheck.java` | 1838 | **in range** — the CLI-arg `default -> { }` at `:1773-1774` |
| 1462 | `:717-732`, `:720-725`, `:726-728`, `:730` | `src/main/java/io/velo/MultiWorkerServer.java` | 1789 | **in range** — `transferAsyncReply` at `:717`; the `replyMode` branch `:720-725`; the `e != null` branch `:726-728`; `serializeReply` at `:730` |
| 1532 | `:197` | `src/main/java/io/velo/command/WGroup.java` | 249 | **in range** — `return asyncReply.isDone() ? asyncReply.getFuture().join() : asyncReply;` |

**Plan-body effective out-of-range / unresolvable: 0 / 0.** The 26 remaining mechanically-flagged tokens are all inside the reviewers' own sections (Round 2's, Revision 2's and Round 3's evidence), not plan-body claims.

**Semantic audit** — every anchor whose *content* the plan asserts was read at `1797918b` and checked against a required regex:

| Metric | Result |
|---|---|
| Content assertions checked | **301** |
| Assertions that hold | **301** |
| Assertions that fail | **0** |

The 301 assertions cover: the 39 write call sites and the 6 entry-point declarations (R3-N1); all 28 `save*` declarations (R3-N2); all 10 `MyRDBVisitorEventListener` lambdas with their closing lines (R3-N3, R3-N30); D16's `DGroup` scope facts (R3-N4); D17's set/null/copy sites and the `:798` ordering (R3-N5, R3-N8); `storeBitopResult`'s `Reply` return and the `:769` completion (R3-N6); `XGroup`'s 5-arg constructor, its 2 hand copies, the 3-arg `init`, and `ShardOpts.big` (R3-N7, R3-N26); D20's invariant inputs (R3-N9); all four `MultiShard` mutation methods with their `catch` blocks and `MultiShardTest:195`'s assertions (R3-N10); `saveMeta()` `synchronized` vs `saveMeta(boolean)` not (R3-N11); `CrossSlotLsnTest`'s javadoc, call and `then:` block plus `runOnWorker`'s return value (R3-N12); the design's `TopologySnapshot` sketch and `checkClusterSlot`'s null / identity handling (R3-N13); the 18 internal recursive calls (R3-N15); the 12 `BaseCommand` wrapper declarations (R3-N16); D18's hop and inline branches (R3-N17); `pushToDestination`'s signature and bare statement (R3-N18); the 3-arg `transferAsyncReply` and both reply paths' three exits (R3-N19, R3-N20, R3-N29); the coordinator's null-reactor path (R3-N21); `LocalPersist:518-522`'s calling-thread form (R3-N22); `SocketInspectorTest:101` as a feature-method name (R3-N28); the design doc's `:263-264` snapshot sentence (R3-N31); both training-branch guards (R3-N32); plus every Round 1 / Round 2 fix anchor that the plan still asserts.

**`--tests` filters — plan body (the filters a task actually runs):**

| Metric | Result |
|---|---|
| Distinct filter strings in the plan body | **58** |
| Class-level | **53** |
| Method-level | **5** |
| Class-level resolving to a real Spock `Specification` at `1797918b` | **52** |
| Class-level **not** resolving | **1** |

The one is `io.velo.repl.cluster.TopologyServiceTest`, which Task 14 Step 1 creates before Step 2's command runs (R2-N35). **`io.velo.command.MyRDBVisitorEventListenerTest` is gone from the plan body (R3-N24)** — it was the only other non-resolving filter Revision 2 carried.

Whole-file (which additionally counts the reviewers' and this revision's own quoted strings): **62** distinct, **56** class-level, **6** method-level, **4** not resolving — `io.velo.repl.cluster.TopologyServiceTest`, plus `io.velo.MultiWorkerTestHarness`, `io.velo.command.MyRDBVisitorEventListenerTest` and the elided `io.velo.ShardStorageTest.test …`, all of which appear **only** in history / review / revision prose (plan lines 1934, 2002, 2441, 2514, 2571, 3029 and this section), never in a task body. R1-N2 therefore still holds.

**Forward references: 0.** Checked: Task 9 does not reference `WriteAttribution` / `RemoveResult` / `recordWrite` (Task 10); Task 14's `TopologySnapshot` signature does not name `MigrationState` (Task 16); Task 15 does not reference `MigrationState`; Task 12 does not reference the coordinator (Task 13); Task 14 does not reference `SlotHub.invokeAllFuture` (Task 18); Task 16 states that the migration-flag sites are Task 17's.

### Round 1 / Round 2 re-check after this revision

Every Round 1 fix (`R1-N1` … `R1-N12`) and every Round 2 fix (`R2-N1` … `R2-N40`, including `R2-N34b`) was re-checked by an automated assertion over the plan body. **53 / 53 hold.** The three Round 2 fixes Round 3 scored as "partially fixed" now hold in full: **R2-N3** (D17 — R3-N5 / R3-N7 / R3-N8 are closed), **R2-N9** (D20 — R3-N9 / R3-N22 / R3-N23 are closed), and **R2-N17** (the wrapper counts are reconciled at 12 = 6 leaf + 6 delegates). **R2-N1**, **R2-N4** and **R2-N40** — the three Round 3 scored as "fixed but newly broken" or "fixed in intent only" — are closed by R3-N4 / R3-N5 (D16), R3-N17 / R3-N18 (D18) and R3-N3 / R3-N6 / R3-N18 (D15).

**Round 1: 12 / 12 hold** (R1-N1 `AtomicLong` + test-only Task 7; R1-N2 the bogus `--tests "io.velo.MultiWorkerTestHarness"` is in no task body; R1-N3 Task 9's `Files:` matches its `Steps:`; R1-N4 `GOTO`/`JSR`/`RET` + Checklist 22; R1-N5 D10 (c); R1-N6 the 39 / 14 / 6 / 18 / 28 surface; R1-N7 `attachRequestForTest`; R1-N8 both `firstOneSlot()` and the init-time caller; R1-N9 all four unlisted spec files; R1-N10 the `CrossSlotLsnTest` bypass + static gate; R1-N11 all 18 stale/corrected anchor pairs; R1-N12 Task 2's destination branches).

**Round 2: 41 / 41 hold** (`R2-N1` … `R2-N40` plus `R2-N34b`).

### Still open for the human

- **Q4 (D16)** — does `ShardStorage.remove` return a primitive `long` (design `:479`) or `RemoveResult`? Provisional ruling: `RemoveResult`. Ruling the other way deletes `RemoveResult.java`, changes `BaseCommand.remove` from `public boolean` to `public long`, and rewrites `ShardStorageTest.groovy:180, 185` and `DGroup.java:303-305`.
- **Q5 (D21)** — does `WGroup.wait` read a request-attached immutable `WriteTable` snapshot (design `:186`) or the live table? Provisional ruling: the live table, with only the two clears moved. Ruling the other way rewrites `WGroupTest`'s 14 seeding sites and every asserted reply in that file.
- **Q6 (D23)** — when `firstOneSlot()` is `null`, which slot (if any) receives `ConfForGlobal.initDynConfigItems`? Provisional ruling: none (today's behaviour). Ruling (b) or (c) rewrites Task 18's spec (c) to name the target and adds the fallback to `applyFirstSlotDynConfig`.
- **Q1 (D1)** — Phase 2b inside this plan, or a separate plan? Provisional ruling: separate.
- **Q2 (D11)** — runtime dependency jars on the standalone ratchet script's `-cp`? Provisional ruling: leave as is, no task.
- **Q3 (D12)** — should `checkMethodAccess` report unresolved receivers? Provisional ruling: yes, as Task 6.
- **Scope question raised by Round 3 (not a decision of this plan):** Tasks 8–9 (the `get` p50 budget) are Phase 2 carry-over debt, not Phase 3 scope. They are justified and gated on D14, but the design's Phase 3 cell does not include a performance task, so the human may want to confirm they belong here.
- **Process:** this plan is **untracked**. Committing it before Stage 3 is recommended, so Revision 4 can be diffed against Revision 3.


---

## Review — Round 4 (independent reviewer, 2026-12-13)

Date: 2026-12-13
Reviewer: AI agent 2 (independent reviewer)
Plan under review: `docs/plans/2026-12-08-thread-ownership-phase3-plan.md` (Revision 3, baseline commit `1797918b`)
Method: Completed Stage 0 independently — read `docs/plans/2026-12-02-thread-ownership-model-design.md`, `doc/design/11_multithreading_design.md`, and directly inspected every touched file at `1797918b` (`ShardStorage.java`, `BaseCommand.java`, `RequestHandler.java`, `Request.java`, `XGroup.java`, `DGroup.java`, `BGroup.java`, `CGroup.java`, `GGroup.java`, `HGroup.java`, `IGroup.java`, `LGroup.java`, `MGroup.java`, `PGroup.java`, `RGroup.java`, `SGroup.java`, `ZGroup.java`, `BlockingList.java`, `BlockingZSet.java`, `MyRDBVisitorEventListener.java`, `WGroup.java`, `DownstreamRegistry.java`, `MultiWorkerServer.java`, `SocketInspector.java`, `VeloUserDataInSocket.java`, `SlotHubCaptureCheck.java`, `TestFieldAccessCheck.java`, `SlotHub.java`, `ShardContext.java`, `MultiShard.java`, `Shard.java`, `Node.java`, `LocalPersist.java`, `DynConfig.java`, `KeyLoader.java`, `OneSlot.java`, `AGroup.java`, `ClusterxCommand.groovy`, `ManageCommand.groovy`, and the corresponding specs). No source files or git state were modified.

### Resolved verification (Round 3 findings)

| Finding | Resolved? | Evidence (revised plan location & verification) |
|---|---|---|
| R3-N1 | **Yes** | `## Command Path Audit` (`:52-76`) rebuilt cleanly: `19+3+1+2+3+11 = 39` across 14 files verified exact against `git grep` at `1797918b`. |
| R3-N2 | **Partial** | All 28 `save*` declarations are enumerated (`:374-383`, `:1360-1364`), **but** Task 10 never tells the 17 same-slot wrappers to call `recordWrite`, and misses 13+ `SlotHub` lambdas calling `save*` twins — see **`R4-N6`**. |
| R3-N3 | **Partial** | All 10 `MyRDBVisitorEventListener` lambdas are listed (`:116, :397-399, :1367`), **but** `MyRDBVisitorEventListener.promises` (`:55, :61`) is `ArrayList<Promise<Void>>` and `LGroup.java:1270-1280` is omitted — see **`R4-N6`**. |
| R3-N4 | **Yes** | D16 (`:430-467`) uses parallel `promiseSlots` + indexed aggregation loop; compiles cleanly. |
| R3-N5 | **Yes** | D25 (`:717-759`) defines single `recordWrite(short, long)` on `Request` and null-safe `BaseCommand`, with happens-before ordering rule. |
| R3-N6 | **Partial** | D26 (`:761-799`) keeps `T = Reply` and captures `dstLsn` for `:762-770`, **but** misses the same-worker caller `BGroup.java:714-715` — see **`R4-N6`**. |
| R3-N7 | **Yes** | D22 (`:664-677`) keeps `super.init(requestHandler)` + `:80-81` and adds `this.request = request;` at `XGroup.java:82`. |
| R3-N8 | **Yes** | D17 (`:492`) and Task 10 (`:1339, :1398`) place `this.request = request` last in `init(RequestHandler, Request)`, after `:798`. |
| R3-N9 | **Partial** | D20 (`:597-645`) handles `first == null` and introduces Q6/D23, **but** D20's code block fails to compile (`DynConfig.update` throws `IOException`, **`R4-N2`**), deadlocks with D24 via `firstToClientSlot()` (**`R4-N1`**), and Task 18 Step 3/Step 6/Exit Criteria (`:1746, :1759, :1762`) still carry stale contradictory text (**`R4-N13`**). |
| R3-N10 | **Partial** | D24 (`:683-716`) preserves `MultiShard`'s synchronous `throws IOException` contract and `catch` blocks, **but** keeping `synchronized` while blocking in `applyOnWriterThread` creates a guaranteed AB-BA deadlock with `MultiShard.firstToClientSlot()` (`:295`) — see **`R4-N1`**. |
| R3-N11 | **Yes** | `saveMeta()` vs `saveMeta(boolean)` monitor claim corrected in `:34`, `:821-832`, `:1819`. |
| R3-N12 | **Yes** | `CrossSlotLsnTest` rewrite is specified in Task 10 (`:1374-1378`), though Task 11 still carries duplicate edit instructions for `:49, :54` (**`R4-N13`**). |
| R3-N13 | **Partial** | `TopologySnapshot` now has 4 components including `@Nullable ShardView mySelf` (`:569-570, :1593-1594`), **but** `ShardView` still lacks `slotRanges()` / node views and `TopologySnapshot` lacks dual epochs (`clusterMyEpoch` / `clusterCurrentEpoch`) required by Tasks 15 and 17 — see **`R4-N3`**. |
| Meta | **Yes** | Q4 (D16), Q5 (D21), and Q6 (D23) are added to `## Open Review Question` (`:151-184`). |
| R3-N14 | **Yes** | "Task 19" removed (`:135, :253, :1831`), minor leftover "Tasks 1–20" at `:1806` (**`R4-N13`**). |
| R3-N15 | **Yes** | 18 internal recursive calls verified (`:370, :1356`). |
| R3-N16 | **Partial** | 12 `BaseCommand` declarations split 6 leaf / 6 delegate (`:1343-1350`), **but** `:1350` and `:1372` misstate return types as `long`/`RemoveResult` instead of `void`/`boolean` (**`R4-N16`**). |
| R3-N17 | **Partial** | Step 1(e) and inline-fallback wording added (`:550-552, :1448-1449, :1484`), **but** `applyWriteAttributionOnNetWorker` is a forward reference from Task 10 to Task 11 (**`R4-N8`**). |
| R3-N18 | **No (broken)** | `RGroup.pushToDestination` sketch (`:522-539`) violates D25's ordering rule (`asyncReply::complete` fires at `RGroup.java:801` *before* `lsnSink.set(...)`) and assumes a `whenComplete` that neither `SlotHub.post` caller (`RGroup.java:881-883, 1101-1103`) has — see **`R4-N7`**. |
| R3-N19 | **Yes** | 3-arg `transferAsyncReply` (`:740-749`) moved to read-only context (`:1430`). |
| R3-N20 | **No (broken)** | Exit table (`:1459-1469`) ignores that `ErrorReply` is returned as a normal `Reply` with `e == null`, breaking Task 11 Step 1(c) and Task 12 Step 1(a) — see **`R4-N9`**. |
| R3-N21 | **No (broken)** | Null-reactor fallback (`:1545-1557`) claims `settle` still hops back to the coordinator when `coordinatorLoop == null`, which is impossible; fails to resolve coordinator loop once at the top of `cmdWait` — see **`R4-N10`**. |
| R3-N22 | **Yes** | Spec (d) replaced by Step 6 static gate (`:1733-1739, :1756`). |
| R3-N23 | **Partial** | Step 1(c) rewritten (`:1732`), **but** Step 3 (`:1746`), Step 6 (`:1759`), and Exit Criteria (`:1762`) still state the old behaviour (**`R4-N13`**). |
| R3-N24 | **Yes** | `MyRDBVisitorEventListenerTest` removed from Task 3 (`:1097`) and Task 10 (`:1410`). |
| R3-N25 | **Yes** | All 10 instance `save*` declarations listed (`:380, :1363`). |
| R3-N26 | **Yes** | 5-arg `XGroup` ctor and both `RequestHandler.java:369, 570` sites cited (`:96, :476`). |
| R3-N27 | **Yes** | `commandGroups[]` `:178-207` and `reuseGGroup`/`reuseSGroup` `:211-214` corrected (`:96-98, :479`). |
| R3-N28 | **Partial** | Fixed to 5 call sites in `:1434, :1455`, **but** Step 5 (`:1475`) still says "6" (**`R4-N13`**) and `:123` (`null` socket) NPEs if re-pointed to `createUserDataIfNotSet(null)` (**`R4-N9`**). |
| R3-N29 | **Yes** | `:740-749` cited accurately (`:1430`). |
| R3-N30 | **Yes** | All 10 `MyRDBVisitorEventListener` lambda ranges verified exact (`:397-399`). |
| R3-N31 | **Yes** | `doc/design/11_multithreading_design.md:263-264` amend added to Task 20 (`:1770, :1789`). |
| R3-N32 | **Yes** | Both guards (`:529`, `:552`) stated in Task 2 `Files:` (`:1035`); minor omission in Step 1 (`:1040`, **`R4-N17`**). |

---

### New findings

#### R4-N1: D24 (`synchronized` `MultiShard` delegates) × Task 14/18 (`firstToClientSlot`) is a 100% AB-BA deadlock, and 5 `MultiShard` monitor callers are missed
**Severity:** Blocking
**Task / decision:** D2, D4, D20, D24, Task 14, Task 15, Task 18
**Evidence:**
- `src/main/java/io/velo/repl/cluster/MultiShard.java:105` (`reset`), `:193` (`refreshAllShards`), `:223` (`updateClusterVersion`), `:268` (`saveMeta()`) AND `:295` (`firstToClientSlot()`), `:316` (`lastToClientSlot()`), `:338` (`nextToClientSlot(int)`) are ALL `public synchronized` on `MultiShard`:
  ```java
  105: public synchronized void reset(boolean isResetEpoch) throws IOException {
  193: public synchronized boolean refreshAllShards(@NotNull ArrayList<Shard> shardsNew, int clusterVersion) throws IOException {
  223: public synchronized void updateClusterVersion(int clusterVersion) throws IOException {
  268: public synchronized void saveMeta() throws IOException {
  295: public synchronized @Nullable Integer firstToClientSlot() {
  ```
- `src/main/java/io/velo/persist/LocalPersist.java:685-697`: `firstOneSlot()` calls `multiShard.firstToClientSlot()` at `:695` whenever `ConfForGlobal.clusterEnabled == true`.
- Under D24 (`plan:694-710`, Task 14 `:1576`), those four `synchronized` methods hold `MultiShard`'s monitor while blocking in `TopologyService.applyOnWriterThread(...)` waiting for `topology-writer`. In Task 14 (via `saveMeta` `:287` → `LocalPersist.java:522`) and Task 18 (via D20 `:616` `firstOneSlot()`), `topology-writer` calls `LocalPersist.firstOneSlot()` → `multiShard.firstToClientSlot()` (`:295`, `synchronized`), attempting to acquire the exact monitor held by the blocked caller → **guaranteed deadlock whenever `ConfForGlobal.clusterEnabled == true`**.
- **Missed monitor readers:** `LocalPersist.firstOneSlot()` (`:685-697`), `lastOneSlot()` (`:704-711`), and `nextOneSlot(short)` (`:719-733`) all enter `MultiShard`'s `synchronized` monitor (`:295, :316, :338`) and are called from slot workers / Prometheus scrape: `src/main/java/io/velo/persist/KeyLoader.java:793, 798` (`SCAN`), `src/main/java/io/velo/persist/OneSlot.java:1491, 3047`, `src/main/java/io/velo/command/AGroup.java:308, 508`, `dyn/src/io/velo/command/InfoCommand.groovy:172`, `dyn/src/io/velo/command/ManageCommand.groovy:609`.
- **Two secondary D4/D24 defects:** (a) D4 (`plan:269`) says *"The `synchronized` monitors stay on those delegates during the migration ... and are removed in Task 15"*, contradicting D19 (`:577`), D24 (`:694-710`), and Task 15 (`:1619`); (b) D24 (`plan:707-709`) mutates `volatile clusterCurrentEpoch` (`MultiShard.java:261`) *before* `applyOnWriterThread(...)` persists, exposing rolled-back epochs to concurrent `getClusterCurrentEpoch()` (`:255-257`) readers on persist failure.
**Required:**
1. State as an explicit invariant in D2/D24/Task 14 that **`topology-writer` must never call any `synchronized` method on `MultiShard`** (inputs are snapshotted/copied before submitting, and `TopologyService` persists + publishes from its own writer-owned state; `MultiShard`'s `volatile clusterCurrentEpoch`/`clusterMyEpoch` and `shards` are updated only after `applyOnWriterThread` succeeds, or under the writer's own completion).
2. Move `LocalPersist.firstOneSlot()` (`:685-697`), `lastOneSlot()` (`:704-711`), and `nextOneSlot(short)` (`:719-733`) onto `TopologySnapshot` in Task 15 (using snapshot-derived `firstToClientSlot()` / `lastToClientSlot()` / `nextToClientSlot(int)` — see `R4-N3`), eliminating both the AB-BA deadlock and all 5 missed monitor callers. In Task 14 (before Task 15 switches `firstOneSlot()`), pass the pre-resolved `firstOneSlot` or run `initSlotsAgainAfterMultiShardLoadedOrChanged()` on the calling thread *after* `applyOnWriterThread` returns (or move `firstOneSlot()` to `TopologySnapshot` in Task 14/15 before `applyOnWriterThread` ever triggers it).
3. Remove the contradictory "removed in Task 15" sentence from D4 (`:269`).

#### R4-N2: D20 / Task 18 compile error — `DynConfig.update` declares `throws IOException`
**Severity:** Blocking
**Task / decision:** Command Path Audit (`:124`), D20 (`:601-632`), Task 18 (`:1723, :1747`)
**Evidence:**
- `src/main/java/io/velo/persist/DynConfig.java:474-485`:
  ```java
  474: public synchronized void update(@NotNull String key, @NotNull Object value) throws IOException {
  ...
  479:     Utils.writeAtomically(dynConfigFile, bytes);
  ```
- `src/main/java/io/velo/persist/LocalPersist.java:528` calls `firstOneSlot.getDynConfig().update(entry.getKey(), entry.getValue())`.
- Plan `:124`, `:1723`, and `:1747` all assert falsely that `initSlotsAgainAfterMultiShardLoadedOrChanged()` declares `throws IOException` *"although its body cannot throw"*.
- D20's prescribed code block (`plan:601-632`) declares `private void applyFirstSlotDynConfig(@Nullable OneSlot first)` **without `throws IOException`**, so `:609` (`first.getDynConfig().update(...)`) fails to compile, and calling it at `:622` inside `initSlotsAgainAfterMultiShardLoadedOrChangedAsync()` (which does not declare `throws IOException`) also fails to compile.
**Required:** Correct the false "cannot throw" claim at `:124, :1723, :1747`; declare `private void applyFirstSlotDynConfig(@Nullable OneSlot first) throws IOException` (`ShardFn.apply` already declares `throws Exception`, so `:628` compiles); in the `slots.isEmpty()` branch (`:619-624`), `first` is provably `null` per D20's invariant so simply return `CompletableFuture.completedFuture(null)` (or wrap any `IOException` into `CompletableFuture.failedFuture(e)`).

#### R4-N3: Task 14 `ShardView` and `TopologySnapshot` lack fields required by Tasks 15 and 17
**Severity:** Blocking
**Task / decision:** D19 (`:566-578`), Task 14 (`:1590-1599`), Task 15 (`:1617-1630`), Task 17 (`:1674-1697`)
**Evidence:**
- Task 14 (`:1593-1598`) restricts `ShardView` to **only** `contains(int)`, `masterHost()`, `masterPort()`, `shardIndex()`, and gives `TopologySnapshot` only one `long epoch`.
- `src/main/java/io/velo/persist/LocalPersist.java:464-472` (`localAssignedInnerSlots`) and `:487-492` (`isInnerSlotOwnedByMySelfShard`) — both migrated in Task 15 — call `mySelfShard.getMultiSlotRange().getList().isEmpty()` (`:465, :488`) and `innerSlotsForClientSlotRanges(mySelfShard.getMultiSlotRange().getList())` (`:471, :491`, reading `range.getBegin()` / `range.getEnd()` at `:506-507`). `ShardView` has no `slotRanges()` accessor, so Task 15 cannot compile.
- `MultiWorkerServer.java:407` also compares `expectRequestShard != movedToShard` (Task 15 Step 3 `:1630` only mentions `:402` `!= mySelfShard`).
- `MultiShard` (`:259-261`) maintains **two** epochs (`clusterMyEpoch` and `clusterCurrentEpoch`), both read by `ClusterxCommand.groovy:537-538`. And Task 17 Step 3 (`:1697`) requires the 11 `ClusterxCommand` `mySelfShard()` readers and 10 `.shards` readers (`info`, `nodes`, `replicas`, `shards`, `slots`, `myid`, `migrate`, `setslot`, `flushslots`) to move onto `TopologySnapshot`/`ShardView`, which require immutable `List<SlotRange> slotRanges()` and immutable `List<NodeView> nodes()` (`nodeId`, `host`, `port`, `isMaster`, `isMySelf`, `followNodeId`, `slaveIndex`).
**Required:** Expand Task 14 / D19's `ShardView` and `TopologySnapshot` definitions cleanly:
- `ShardView` carries `int shardIndex`, `List<SlotRange> slotRanges` (immutable defensive copies), `List<NodeView> nodes` (immutable `NodeView` record with `nodeId`, `host`, `port`, `isMaster`, `isMySelf`, `followNodeId`, `slaveIndex`), plus convenience `contains(int)`, `masterHost()`, `masterPort()`, `mySelfNode()`.
- `TopologySnapshot` carries both `int clusterMyEpoch` and `int clusterCurrentEpoch` (plus monotonic `long version` / `epoch` if used for publication ordering) and snapshot-derived `firstToClientSlot()` / `lastToClientSlot()` / `nextToClientSlot(int)` helpers (closing `R4-N1`).
- Note `MultiWorkerServer.java:407` alongside `:402` in Task 15 Step 3.

#### R4-N4: D19's "all 79 `.shards` spec references stay unchanged" breaks 3 existing test suites in Tasks 15 and 17
**Severity:** Blocking
**Task / decision:** D19 (`:581`), Task 14 (`:1579`), Task 15 (`:1636`), Task 17 (`:1713`)
**Evidence:**
- `src/test/groovy/io/velo/MultiWorkerServerTest.groovy:1727-1754` and `:1826-1856` mutate `multiShard.mySelfShard().multiSlotRange.addSingle(0, 8191)` and `multiShard.shards << shard1` directly in memory **without calling `saveMeta()`**, then call `m.checkClusterSlot(...)` asserting `MOVED ... localhost:7380` (`:1753, :1856`). Once Task 15 switches `checkClusterSlot` to `TopologySnapshot`, the snapshot still has the empty initial range → returns `CLUSTER_SLOT_NOT_SET` → **both tests fail**.
- `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:136, 143` mutate `localPersist.multiShard.shards` directly without `saveMeta()` before asserting `firstOneSlot()`/`lastOneSlot()`/`nextOneSlot()`.
- `dyn/test/io/velo/command/ClusterxCommandTest.groovy:208-215, 812-825, 894-898` mutate `multiShard.shards` directly without `saveMeta()`, AND **32 migration-flag spec lines** (`ClusterxCommandTest.groovy:380-499, 567-716` — 26 lines; `ManageCommandTest.groovy:1011, 1096, 1105, 1150, 1163, 1166` — 6 lines) directly write/assert `shard.importMigratingSlot` / `exportMigratingSlot` / `migratingToHost` / `migratingToPort` on live `Shard` beans.
**Required:** Replace D19's blanket "none of the 79 spec references change" with the exact split:
- Keep the 4 `Shard`-identity assertions (`MultiShardTest.groovy:25, 26, 27, 67`) and `MultiShardTest`'s persisted tests unchanged;
- Add `@TestOnly MultiShard.syncSnapshotForTest()` (or call `saveMeta()`) for the in-memory direct-mutation specs in `MultiWorkerServerTest:1727-1754, 1826-1856` (Task 15), `LocalPersistTest:136, 143` (Task 15), and `ClusterxCommandTest:208-215, 812-825, 894-898` (Task 17);
- Explicitly list and migrate the 32 migration-flag spec lines in `ClusterxCommandTest` and `ManageCommandTest` to `TopologyService.current().migration()` / `updateMigration(...)` in Task 17.

#### R4-N5: Task 17 inverts `setnodes`'s `RoleController` order and breaks 6 `@CompileStatic` `Reply` return types + ~15 synchronous spec assertions
**Severity:** Blocking
**Task / decision:** Task 17 (`:1671-1713`)
**Evidence:**
- **Ordering bug (`plan:1696`):** Instructs chaining `RoleController.promoteToMaster` / `demoteToSlave` **after** `apply` succeeds for `:343, 981, 1022, 1235, 1259`. At `dyn/src/io/velo/command/ClusterxCommand.groovy:1235-1249` and `:1259-1273` (`setnodes`), `RoleController` runs **before** `multiShard.refreshAllShards(shards, clusterVersion)` (`:1241, :1265`) so a failed role transition does not mutate topology — pinned by `dyn/test/io/velo/command/ClusterxCommandTest.groovy:948-963` (`shards[0].nodes.size() == 1` and `shards[0].nodes[0].nodeId() == 'new_node_id2'`). Inverting `:1235, :1259` breaks that test and leaves topology diverged on role-transition failure.
- **6 `@CompileStatic` compile errors:** `AsyncReply` implements `CommandResult`, not `Reply`. Returning `AsyncReply` fails compilation on `ClusterxCommand.addslots` (`:212`, `private Reply`), `flushslots` (`:355`, `private Reply`), `saveconfig` (`:1063`, `Reply`), `setnodeid` (`:1078`, `Reply`), `setslot`'s `Closure<Reply> mutateMetadata` (`:1385`, passed synchronously to `asyncReply.complete(mutateMetadata())` at `:1425, :1493`), and `ManageCommand.migrateFrom` (`ManageCommand.groovy:573`, `Reply`).
- **Synchronous `OK` spec assertions:** `ClusterxCommandTest.groovy:172, 177, 198, 233, 809, 842, 848, 890, 897` (plus immediate `shards` reads at `:891, :898`) and `ManageCommandTest.groovy:1010, 1032, 1046, 1053, 1169` assert `reply == ClusterxCommand.OK` synchronously without awaiting `AsyncReply`.
**Required:**
1. Split the `RoleController` ordering rule explicitly: `failover` (`:338 → :343`), `replicate` (`:976 → :981`), `reset` (`:1018 → :1022`) chain `RoleController` **after** `apply`; `setnodes` (`:1235 → :1241`, `:1259 → :1265`) keeps `RoleController` **before** `apply`.
2. Change the 5 Groovy command method signatures from `Reply` to `CommandResult` (and `mutateMetadata` from `Closure<Reply>` to `Closure<CompletableFuture<Reply>>` chained into `asyncReply.complete(...)` at `:1425, :1493`).
3. List and update the affected synchronous `OK` assertions in `ClusterxCommandTest` and `ManageCommandTest` to unwrap `AsyncReply` (matching how `ClusterxCommandTest.groovy:957-961` already does it).

#### R4-N6: Task 10 / D15 drops LSNs on all 17 same-slot `save*` wrappers, misses 22+ `SlotHub` write lambdas, breaks `BGroup.java:714-715`, and omits `LGroup.java:1270-1280`
**Severity:** Blocking
**Task / decision:** D15 (`:355-409`), D26 (`:761-799`), Task 10 (`:1319-1422`), Checklist 21 (`:1834`)
**Evidence:**
1. **17 same-slot `save*` wrappers bypass `BaseCommand` leaf wrappers and silently drop LSNs:** Direct reads of `GGroup.java:570-572`, `LGroup.java:457-501`, `PGroup.java:376-393`, `SGroup.java:1219-1272` (plus `HGroup.java:517-527, 570-579`, `ZGroup.java:754-797`) confirm all 10 instance wrappers and all 7 `BaseCommand`-taking statics delegate directly to the `ShardContext`-taking static twin → `ShardStorage.*`, never calling `BaseCommand.set`/`removeDelay`/`putToOneSlot`. Task 10 only adds `long` returns and never instructs them to call `recordWrite(slotWithKeyHash.slot(), lsn)`, so every same-slot caller (`SADD`, `ZADD`, `HSET`, `LPUSH`, `GEOADD`, `PFADD`, etc.) that ignores the return value loses `WAIT` attribution.
2. **22+ cross-slot `SlotHub` write lambdas omitted from D15 / Task 10:**
   - Direct `ShardStorage` write lambdas: `CGroup.java:685-702` (`SlotHub.post` + `setCv` `:692` before `asyncReply.complete` `:693`), `IGroup.java:369-532` (`invokeAll` + `set` `:424, 462, 505`, returns `int[]`), `IGroup.java:596-640` (`invokeAll` + `set` `:613`, returns `int[]`), `MGroup.java:408-434` (`ArrayList<Promise<Void>>` + `set` `:417`, `return null;`), `MGroup.java:514-539` (`Promise<Boolean>` + `set` `:524`), `MGroup.java:751-759` (`SlotHub.post` `removeDelay` `:752` racing `asyncReply.complete` `:759`), `RGroup.java:446-491` (`setCv` `:456`, returns `Boolean`), `RGroup.java:868-884` & `:1078-1104` (`popFromSource` → `removeDelay` `:962` / `set` `:964`, plus same-worker `:924-925`).
   - `save*` twin lambdas: `GGroup.java:1058-1067` (`ZGroup.saveRedisZSet`, `return null;`), `GGroup.java:1090-1099` (`saveRedisGeo`, `return null;`), `PGroup.java:665-692` (`saveHll`, returns `Boolean`), `SGroup.java:1991-2002, 2080-2091, 2173-2184` (`LGroup.saveRedisList`, `return null;`), `SGroup.java:2252-2271` (`SGroup.saveRedisSet`, returns `dstRhk`), `LGroup.java:689, 729-731` (`lmpopOneKey` → `saveRedisList`, returns `Reply`), `BGroup.java:1422-1434` (`BLPOP`/`BRPOP`, returns `Reply`), `:1638, 1720-1727` (`BLMPOP`, returns `Reply`), `:1897, 2137-2144` (`BZPOP*`, returns `Reply`), `:2168-2175` (`BZMPOP`, returns `Reply`), plus the 4 blocking wake-up `SlotHub.post` lambdas (`BGroup.java:1504-1506 → :1555-1557`, `:1788-1790 → :1838-1840`, `:2290-2292 → :2364-2366`, `BlockingZSet.java:403-405`, where `one.asyncReply().complete(...)` currently runs before `saveRedis*`!).
3. **`BGroup.java:714-715` compile break (D26):** `BGroup.java:714-715` calls `storeBitopResult(...)` on the same-worker path. Adding `AtomicLong lsnSink` in D26 breaks `:714-715` unless updated to pass `dstLsn` and call `recordWrite(dstS.slot(), dstLsn.get())`.
4. **`MyRDBVisitorEventListener.java:55, 61` + `LGroup.java:1270-1280`:** `promises` is `ArrayList<Promise<Void>>` (`:55, :61`), and `LGroup.java:1270-1280` (omitted from Task 10 `Files:`) waits on `Promises.all(eventListener.getPromises())` without recording any LSN before `asyncReply.complete(new IntegerReply(updateKeyCount))` (`:1279`). Moreover, returning bare `Long` loses the actual written slot for Bug 98.1 split-hash writes (`:140, :147, :172, :180`).
**Required:**
1. Make every `BaseCommand`-taking static and instance `save*` wrapper call `recordWrite(slotWithKeyHash.slot(), lsn)` before returning.
2. Add all 22+ missed `SlotHub` write lambdas to D15 and Task 10 `Files:` + Step 3 with concrete per-site propagation: `return <lsn>;` for `return null;` lambdas (`MGroup:408-434` with parallel `promiseSlots`, `GGroup:1058, 1090`, `SGroup:1991, 2080, 2173`), `AtomicLong` sink or result record for non-`Void` lambdas (`IGroup`, `MGroup:514`, `PGroup:665`, `RGroup:446`, `SGroup:2252`, `LGroup:689/729`, `BGroup:1422/1720/2137/2168`), `SlotHub.invoke` or `@Nullable Request` pass-through before `asyncReply.complete` for `CGroup:685-702` and `RGroup:868/1078` (preserving `R1 = 0`), and `applyWriteAttributionOnNetWorker` (or explicit documented ordering) for `MGroup:751-759` and the 4 blocking wake-up `SlotHub.post` paths.
3. Add `BGroup.java:714-715` to D26 and Task 10.
4. Change `MyRDBVisitorEventListener.promises` (`:55, :61`) to `ArrayList<Promise<WriteAttribution>>` (carrying the actual written slot + LSN) and add `LGroup.java:1270-1280` to Task 10 to merge them via `recordWrite` before `:1279`.

#### R4-N7: D18's `moveDstCallback` / `pushToDestination` / `BlockingList` design violates D25's ordering rule and assumes a nonexistent `whenComplete`
**Severity:** Blocking
**Task / decision:** D18 (`:520-555`), D25 (`:757`), Task 10 (`:1369, :1403`)
**Evidence:**
- `src/main/java/io/velo/command/RGroup.java:800-801`:
  ```java
  800: ShardStorage.set(ctx, opts, rlDst.encode(), dstSlotWithKeyHash, CompressedValue.SP_TYPE_LIST, 0L, false);
  801: consumer.accept(new BulkReply(memberValueBytes));
  ```
- D18 step 1 (`plan:529`) prescribes `lsnSink.set(moveDstCallback(..., asyncReply::complete));`. Because `consumer.accept(...)` (= `asyncReply.complete(...)`) executes at `:801` **inside `moveDstCallback` before it returns**, `asyncReply` completes and wakes the net worker **before `lsnSink.set(...)` even runs**, directly violating D25's happens-before rule (`plan:757`).
- Furthermore, D18 (`plan:522, :539`) asserts *"every caller of `pushToDestination` declares the `AtomicLong`, calls `recordWrite(...)` before completing its own `AsyncReply`."* In reality, **both** callers of `pushToDestination` — `RGroup.java:881-883` (`moveCrossWorker`) and `RGroup.java:1101-1103` (`moveBlockCrossWorker`) — invoke `pushToDestination` through **`SlotHub.post(...)`**, which returns `void`, has **no `whenComplete`**, and never completes `asyncReply`!
- Same ordering race in D18 step 3 (`plan:548`) for `BlockingList.java:519-522, 568-571`: calling `SocketInspector.applyWriteAttributionOnNetWorker(promise.socket(), dstSlot, lsn)` *after* `moveDstCallback` returns posts the attribution *after* `promise.asyncReply.complete(...)` at `:801` has already woken the waiter's net worker.
**Required:** Change `moveDstCallback` so it **never** calls `consumer.accept(...)` before attribution: either return `MoveDstResult(Reply reply, long lsn)` without taking a `Consumer<Reply>`, or accept a `LongConsumer onWritten` called between `:800` and `:801`. Then:
- In `RGroup.pushToDestination` (`:1119-1133`): pass `@Nullable Request req` (not a `BaseCommand`/`RequestHandler`, so `R1 = 0` — and also record the source-slot pop LSN from `popFromSource` before `asyncReply.complete(...)`!) and call `if (req != null) req.recordWrite(dstSlot, lsn);` **before** `asyncReply.complete(reply)` (or switch the two `RGroup` `SlotHub.post` calls to `SlotHub.invoke` and record in `whenComplete` before `asyncReply.complete`).
- In `BlockingList.java:519-522, 568-571`: call `SocketInspector.applyWriteAttributionOnNetWorker(promise.socket(), dstSlot, lsn)` **before** `promise.asyncReply.complete(reply)` (and when hopping via `loop.execute(...)` onto the waiter's net worker, complete `promise.asyncReply` *after* or inside the hop so the waiter's net worker sees the attribution before writing the reply to the socket).

#### R4-N8: Forward reference from Task 10 to Task 11 breaks Task 10 (`SocketInspector.applyWriteAttributionOnNetWorker`)
**Severity:** Blocking
**Task / decision:** Task 10 (`:1369, :1380, :1402, :1410`), Task 11 (`:1431, :1454`), Checklist 1 (`:1814`)
**Evidence:**
- Task 10 deletes `ShardStorage.updateLastSetLsnIfPresent` (`plan:1352, :1400`), modifies `BlockingList.java:519-522, 568-571` (`plan:1369`), and runs `BlockingListTest` (`:303-332`, Bug 96.4 gate asserting `getLastLsnBySlot().get((short) 0) > 0L` at `:329, :331`) in Step 5 (`plan:1410`), stating *"D18 adds the net-worker hop that keeps Bug 96.4 green"* (`plan:1380, :1402`).
- Yet Task 11 `Files:` (`plan:1431`) is the task that adds `SocketInspector.applyWriteAttributionOnNetWorker`, and Task 11 Step 2 (`plan:1454`) explicitly expects *"(d) fails because `applyWriteAttributionOnNetWorker` does not exist."*
- Task 10 therefore either fails to compile (forward reference) or fails `BlockingListTest:329, 331` — violating Checklist 1 and `SKILL.md`'s Compliance Gate.
**Required:** Create `SocketInspector.applyWriteAttributionOnNetWorker` (together with its inline and hop tests, currently Task 11 Steps 1(d)-(e)) in **Task 10** so Task 10 compiles and passes `BlockingListTest` standalone; update Task 11 `Files:` and Steps 1–3 so Task 11 focuses cleanly on `MultiWorkerServer.applyAttributions` and deleting `SocketInspector.updateLastSetLsn`.

#### R4-N9: `ErrorReply` is a normal `Reply` with `e == null` (breaks Task 11 Step 1(c) & Task 12 Step 1(a)), and `SocketInspectorTest:123` NPEs on `null`
**Severity:** Blocking
**Task / decision:** Task 11 (`:1434, :1457-1469`), Task 12 (`:1500, :1508`)
**Evidence:**
- `src/main/java/io/velo/MultiWorkerServer.java:628-632`, `:689-714`, `:717-732`: Redis error replies (`ErrorReply.FORMAT`, `ErrorReply.INVALID_INTEGER`, `ErrorReply.WRONG_TYPE`, `ErrorReply.READONLY`, `WGroup.WAIT_REPLICA_ERROR` at `WGroup.java:69-92`) implement `Reply` and take `case Reply reply -> cb.accept(reply, null)` (`:691`) / `case Reply reply` (`:630`) with **`e == null`**, reaching `serializeReply(...)` (`:630, :713, :730`).
- Task 11 Step 3 (`plan:1459-1469`) checks only `replyMode == on` and `e != null`, so any `ErrorReply` (including `WAIT` argument errors at `WGroup.java:69-71`, which Task 12 Step 1(a) `:1500` explicitly tests!) still runs `applyAttributions` and clears the `WAIT` table, failing both Task 11 Step 1(c) and Task 12 Step 1(a).
- `src/test/groovy/io/velo/SocketInspectorTest.groovy:123` calls `SocketInspector.updateLastSetLsn(null, 1L, (short) 0)` expecting `noExceptionThrown()`. Task 11 `Files:` (`plan:1434`) re-points all 5 call sites including `:123` to `SocketInspector.createUserDataIfNotSet(socket).recordLastLsn(...)`, which throws `NullPointerException` at `src/main/java/io/velo/SocketInspector.java:57` (`((TcpSocket) socket).getUserData()`).
- Also note: skipping `applyAttributions` on `veloUserData.replyMode != ReplyMode.on` (`plan:1465`) changes behaviour relative to `1797918b` (where `ShardStorage.set` records LSN regardless of `CLIENT REPLY OFF/SKIP`) and Redis (`c->woff` still advances under `CLIENT REPLY OFF`).
**Required:**
1. Require `reply != null && !(reply instanceof ErrorReply)` before `applyAttributions` (Task 11) and before clearing the `WAIT` table (Task 12) on all three paths (`:630, :713, :730`).
2. Re-point `SocketInspectorTest.groovy:123` to `SocketInspector.applyWriteAttributionOnNetWorker(null, (short) 0, 1L)` (null-tolerant), not `createUserDataIfNotSet(null)`.
3. Either apply attributions *before* the `replyMode != on` early return (preserving today's and Redis's `CLIENT REPLY OFF` → `CLIENT REPLY ON` → `WAIT` semantics) or explicitly record the behaviour change in Task 11.

#### R4-N10: Task 13's `coordinatorLoop == null` hop-back is impossible, and remote `register` mutates `waiters` off-coordinator and can leak listeners
**Severity:** Blocking
**Task / decision:** D9 (`:291-293`), Task 13 (`:1525-1568`), Checklist 13 (`:1826`)
**Evidence:**
- Task 13 (`plan:1545-1557`) resolves `var coordinatorLoop = Reactor.getCurrentReactorOrNull()` inside `if (timeoutMillis > 0)`, falls back to `firstWrittenSlotLoop(targets)`, and claims *"`settle` still runs on the coordinator (the hop-back applies to the timer callback too), so the invariant holds either way."* When `Reactor.getCurrentReactorOrNull()` is `null` (`BaseCommand.execute` spec path), there is no coordinator reactor to post back to — `coordinatorLoop.execute(...)` either NPEs or runs inline on foreign slot threads.
- `src/main/java/io/velo/command/WGroup.java:173-188`: `loop.execute(register)` executes on each target slot's worker and mutates `waiters.add(...)` at `:177, :179` from foreign threads (violating Checklist 13: *"the listener list ... are all confined to the coordinator"*). If `settle` fires on the coordinator *before* another slot's queued `register` runs, `settle` skips the unregistered slot and `register` then installs listeners into `DownstreamRegistry` that are **never cancelled (permanent leak)**.
- `WGroup.java:190-195` arms the timer without checking `settled` (if registration settled synchronously, a stale timer is armed and leaked).
- `plan:1526` (make `DownstreamRegistry.Cancellable` thread-safe via owner's loop) and `plan:1539` (`WGroup` cancels via `SlotHub.post(slot, ..., cancellable.cancel())`, while `waiters` at `:127` carries no `slot`) are unreconciled.
**Required:**
1. Resolve `final Eventloop coordinatorLoop = Reactor.getCurrentReactorOrNull() != null ? Reactor.getCurrentReactorOrNull() : firstWrittenSlotLoop(targets);` **once** at the top of `cmdWait` (before registration and timer arming). When `coordinatorLoop != null`, every `evaluate` / `settle` / registration-handback / timer runs on `coordinatorLoop`; when `coordinatorLoop == null` (no slot has a loop either), everything runs synchronously on the calling thread.
2. Confine `settled` (plain `boolean`), `waiters` (plain `ArrayList`, storing `(short slot, DownstreamRegistry.Cancellable)`), and `timers` (plain `ArrayList`) strictly to `coordinatorLoop`: remote `register` registers on the target slot's worker and posts the resulting `Cancellable` handles back to `coordinatorLoop`, where if `settled` is already `true` they are immediately cancelled on their owning slot via `SlotHub.post` (preventing leaks). Guard timer arming with `if (!settled)` on `coordinatorLoop` (and remove the duplicate "delete `timeoutEventloop`" phrasing at `:1525, :1539` in favour of "rename `timeoutEventloop` to `firstWrittenSlotLoop`").
3. Reconcile `DownstreamRegistry.java:606-629`: either make `Cancellable.cancel()` hop onto `oneSlot.getSlotWorkerEventloop()` when `!oneSlot.isOwnedByCurrentThread()` OR keep `Cancellable` owner-confined and store `(short slot, Cancellable)` in `WGroup` cancelled via `SlotHub.post` (or both, stated explicitly without contradiction).

#### R4-N11: Task 3 has a guaranteed NPE in `getValueBytesByCv` (`@Nullable s`) and double/quadruple-counts nested `ShardStorage` calls
**Severity:** Blocking
**Task / decision:** D10 (`:307-316`), Task 3 (`:1058-1103`), Task 9 (`:1306`)
**Evidence:**
- `src/main/java/io/velo/ShardStorage.java:168-171`:
  ```java
  168: public static byte[] getValueBytesByCv(ShardContext ctx, ShardOpts opts, CompressedValue cv,
  169:                                        @Nullable SlotWithKeyHash s) {
  170:     guard(ctx, "getValueBytesByCv");
  ```
  `s` is `@Nullable` (null-checked at `:201, :207`). Inserting `recordSlotMatch(ctx, s.slot())` unconditionally at `:171` (`plan:1065`) throws `NullPointerException` when `s == null`.
- `ShardStorage` entry points call each other internally: `get` (`:233`) → `getCv` (`:96`) [→ `loadBigStringBody` (`:138`)] → `getValueBytesByCv` (`:168`) (2–4 increments per `get`!); `set` (`:402`) → `putToOneSlot` (`:622`) (2 increments) or `set` → `setNumber` (`:324`) → `set` → `putToOneSlot` (4 increments); `setCv` (`:284`) → `setNumber`/`putToOneSlot`/`set` (2–4 increments).
- Therefore Task 3 Step 1(a) (`plan:1081`: `ShardStorage.get(ctxA, ..., sB, ...)` asserts `slotMismatchCount() == 1`) and Step 1(b) (`plan:1082`: every one of the 11 entry points increments by **exactly 1**) **cannot pass** as specified.
**Required:**
1. Guard `if (s != null)` before reading `s.slot()` in `getValueBytesByCv` (and `loadBigStringBody` if `s` is nullable).
2. Avoid nested double-counting cleanly — e.g. either route internal recursive calls (`get` → `getCvInternal`/`getValueBytesByCvInternal`, `set` → `putToOneSlotInternal`/`setNumberInternal`) through package/private unchecked-for-recording helpers so each external entry point increments **exactly once** (which also aligns cleanly with Task 9's `getCvUnchecked`/`getValueBytesByCvUnchecked`!), OR record at the `localPersist.oneSlot(...)` sites and specify the exact expected count per entry point in Step 1(a)-(b).

#### R4-N12: Task 5's `visitForLoop` fix preserves the false-negative bug, misclassifies `JSR`/`RET`, and cannot reach `:1281-1284` via Step 1(d)
**Severity:** Blocking
**Task / decision:** Task 5 (`:1168-1200`), Checklist 22 (`:1835`)
**Evidence:**
- `src/main/java/io/velo/tools/SlotHubCaptureCheck.java:1437-1442`:
  ```java
  1437: public void visitForLoop(ForStatement fs) {
  1438:     if (fs.getCollectionExpression() instanceof VariableExpression ve) {
  1439:         locals.add(ve.getName());
  1440:     }
  1441:     super.visitForLoop(fs);
  1442: }
  ```
  Task 5 Step 3 (`plan:1190`) instructs: *"Fix `visitForLoop` to record `fs.getVariable().getName()` **in addition to** `fs.getCollectionExpression()` (removing the latter would re-open the enclosing-field suppression)."* That is **backwards**: in `for (x in enclosingField)`, `fs.getCollectionExpression()` IS the enclosing field! Adding it to `locals` suppresses real R1 captures of `enclosingField` inside closures in that method.
- Task 5 Step 3 (`plan:1188`) and Checklist 22 (`plan:1835`) classify `GOTO`, `JSR`, and `RET` as stack-neutral `JumpInsnNode`s. In JVMS §6.5 / ASM: `RET` (169) is a **`VarInsnNode`**, not a `JumpInsnNode`, and `JSR` (168) **pushes 1 stack slot** (`returnAddress`), not stack-neutral.
- In `extendsHandOffOwner` (`SlotHubCaptureCheck.java:1276-1310`), `readClassOrNull` (`:1301`) loads only from `SlotHubCaptureCheck.class.getClassLoader()`. For an unresolved Groovy-source fixture (`plan:1178`), `sup == null` returns `true` at `:1307` on the first iteration, so the cycle guard `!seen.add(name)` at `:1281-1284` is **never reached**.
**Required:**
1. Replace `fs.getCollectionExpression()` with `if (fs.getVariable() != null && fs.getVariable() != ForStatement.FOR_LOOP_DUMMY) { locals.add(fs.getVariable().getName()); }` (do **not** keep `getCollectionExpression()`), and add a test asserting `for (x in enclosingField) { SlotHub.invoke(..., { enclosingField }) }` IS flagged as R1.
2. Fix `JumpInsnNode` (`:807-818`): `case Opcodes.GOTO -> { }`, `case Opcodes.JSR -> push(f, Val.OTHER)` (1 slot), and remove `RET` from the `JumpInsnNode` switch (verify `VarInsnNode` handles `RET` as stack-neutral if needed).
3. Fix Step 1(d) so `:1281-1284` is actually exercised and verified by JaCoCo on `:1276-1285` (e.g. a Groovy source fixture with resolved mutual cycle `class A extends B {}` / `class B extends A {}` if the parser resolves them, or a minimal `@VisibleForTesting` cycle hook / ASM-generated `.class` cycle loaded via a test classloader).

#### R4-N13: Stale internal contradictions left behind by Revision 3 in Tasks 11, 12, 18, and 20
**Severity:** Medium
**Task / decision:** Architecture (`:17`), D21 (`:653`), Task 11 (`:1436, :1455, :1475`), Task 12 (`:1486, :1488, :1493, :1508`), Task 18 (`:1746, :1759, :1762`), Task 20 (`:1797, :1806`)
**Evidence:**
- Architecture (`:17`), D21 (`:653`), Task 12 heading (`:1486`), and Task 12 Intent (`:1488`) claim `WGroup` reads a net-worker-attached snapshot / net worker attaches an observability snapshot to `Request`, directly contradicting Task 12 `Files:` (`:1493`) and Step 3 (`:1508`) (*"No `Request.lastLsnBySlotSnapshot` field ... Do not add a snapshot field to `Request`"*).
- Task 18 Step 3 (`:1746`), Step 6 (`:1759`), and Exit Criteria (`:1762`: *"the first-slot `DynConfig` work runs even when `firstOneSlot()` is `null` or no slot is initialised"*) directly contradict D20 (`:601-605, :639`), D23 (`:681`), Q6 (`:178-181`), and Task 18 Step 1(c) (`:1732`).
- Task 11 (`:1436, :1455, :1475`) still tells the executor to fix `CrossSlotLsnTest:49, 54`, which Task 10 (`:1378`) already fixed; and Task 11 Step 5 (`:1475`) still says "the 6 `SocketInspectorTest` sites" (should be 5 per R3-N28).
- Task 20 Step 5 (`:1797`) enumerates "D16 – D21" and omits **D22 – D26**; `:1806` says "Tasks 1–20" instead of "Tasks 1–18 (incl. 4b) and Task 20 (final)" (per R3-N14).
**Required:** Reconcile all four groups of stale text so the plan body is 100% self-consistent.

#### R4-N14: `topology-writer` shutdown ordering and standalone `MultiShard` executor leaks
**Severity:** Medium
**Task / decision:** D2 (`:257-259`), Task 14 (`:1577, :1600`), Checklist 9 (`:1822`)
**Evidence:**
- `MultiWorkerServer.onStop()` (`:1252-1289`) calls `localPersist.cleanUpAsync().get(30, TimeUnit.SECONDS)` at `:1281` and breaks slot eventloops at `:1289`. Shutting down `topology-writer` *after* `:1281` allows an in-flight `SlotHub.invokeAllFuture` fan-out to race slot cleanup.
- `LocalPersist.resetForTest()` (`:816-836`) sets `multiShard = null` at `:818` and is called when `multiShard == null` (`LocalPersistTest.groovy:594, 633`); `LocalPersist.initSlots()` (`:435`) overwrites `this.multiShard` without closing any prior instance; `LocalPersist.cleanUp()` (`:800-810`) does not close it; and 6 standalone `new MultiShard(...)` test constructions (`MultiShardTest.groovy:42, 75, 143, 201, 206`, `LocalPersistTest.groovy:601`) never go through `LocalPersist.resetForTest()`.
**Required:** Specify in Task 14: (1) `MultiWorkerServer.onStop()` shuts down `topologyService` **before** `localPersist.cleanUpAsync()` (`:1281`); (2) `LocalPersist.resetForTest()` shuts down `multiShard` (when `!= null`) **before** setting `multiShard = null` at `:818`, and `LocalPersist.initSlots()` / `cleanUp()` close any existing `multiShard`; (3) `MultiShard` exposes `close()` (implementing `AutoCloseable` or `shutdown()`) called in `MultiShardTest` / `LocalPersistTest` `cleanup:` blocks.

#### R4-N15: Task 9 cache-host / `setOwner` invalidation mismatch and null-component fallback edge case
**Severity:** Medium
**Task / decision:** Task 9 (`:1295-1317`)
**Evidence:**
- Task 9 Step 1(a) (`:1300`) asserts `ShardContext.of(slot, fallback).services()` is rebuilt after `OneSlot.setRequestHandler` **and** `OneSlot.setOwner`, while Step 3 (`:1306`) caches `ShardServices` on **`RequestHandler`** (which `OneSlot.setOwner` at `OneSlot.java:2076-2078` never touches!).
- `src/main/java/io/velo/ShardContext.java:41-46` falls back **per component** when `handler.snowFlake == null` (which unit tests pass to `new RequestHandler(..., null, config)`). A `RequestHandler`-cached `ShardServices` is only valid when all three nullable fields (`snowFlake`, `compressStats`, `trainSampleJob`) are non-null.
- Also note Task 9 Step 3 (`:1306`) says `getCvUnchecked`/`getValueBytesByCvUnchecked` must still call `recordSlotMatch` — reconcile this with `R4-N11`'s single-count fix so Task 9 does not re-introduce double-counting.
**Required:** Specify the cache host unambiguously (either cache `ShardServices` on `RequestHandler` when all 3 nullable services are non-null and drop the `setOwner`-rebuilds-`services` claim — `setOwner` updates `ShardContext.owner()`, not `services()` — OR cache a `ShardContext` on `OneSlot` invalidated by both `setRequestHandler` and `setOwner`), preserve the null-component fallback, and align `getCvUnchecked` with `R4-N11`.

#### R4-N16: Task 10 misstates `BaseCommand` wrapper return types (`void`/`boolean`, not `long`/`RemoveResult`)
**Severity:** Medium
**Task / decision:** Task 10 (`:1350, :1372`)
**Evidence:** `src/main/java/io/velo/BaseCommand.java:1007-1125`: all 6 delegating overloads (`:1007, 1038, 1046, 1055, 1067, 1089`) and 5 of the 6 leaf wrappers (`:1016, 1027, 1079, 1097, 1123`) return **`void`** (`remove` at `:1114` returns `boolean`). Plan `:1350` falsely says *"the 6 delegates forward the `long` / `RemoveResult` up to their leaf"*, and `:1372` (`ShardStorageTest:216-232`) says *"assert the returned LSN from `ShardStorage.set` / `BaseCommand.set`"*.
**Required:** Correct `:1350` (delegates forward parameters down to the leaf; leaves call `recordWrite` and keep returning `void`/`boolean`) and `:1372` (`ShardStorage.set` returns `long`; `BaseCommand.set` records on `this.request`).

#### R4-N17: Five minor citation / naming inaccuracies
**Severity:** Low
**Task / decision:** D2 (`:259`), Task 2 (`:1040`), D15 / Task 10 (`:116, :396, :1367, :1834`), Task 17 (`:1675, :1688`)
**Evidence:**
1. D2 (`:259`): `LocalPersist.java:435` is inside `LocalPersist.initSlots(...)` (`:409-450`), not `LocalPersist`'s constructor.
2. Task 2 Step 1 (`:1040`): should mention setting `ConfForGlobal.isValueSetUseCompression = true` alongside `isOnDynTrainDictForCompression = true` to hit the raw branch at `ShardStorage.java:552` (matching `Files:` `:1035`).
3. D15 / Task 10 (`:116, :396, :1367, :1834`): `ZGroup` lambda closing lines are `:1324-1328`, `:1978-1981`, `:2946-2949` (off by 1).
4. Task 17 `Files:` (`:1675`): says "The 14 `mySelfShard()` readers" before listing only the 11 in `ClusterxCommand.groovy` (the other 3 are in `ManageCommand.groovy` at `:1679`).
5. Task 17 Step 1(d) (`:1688`): misnames `ClusterxCommand.groovy:1099` as `setnodes` — `:1099` is inside `setnodeid()` (`:1078-1109`).
**Required:** Fix all five.

---

### Blind-spot sweep

Independently swept `src/main`, `dyn/src`, `src/test`, and `dyn/test` at `1797918b`:
- **Write lambdas & `save*` callers:** Found 22+ missed `SlotHub` write lambdas (`CGroup`, `IGroup`, `MGroup`, `RGroup`, `GGroup`, `PGroup`, `SGroup`, `LGroup`, `BGroup`, `BlockingZSet`), 17 same-slot `save*` wrappers bypassing `BaseCommand` leaf wrappers, `BGroup.java:714-715`, and `LGroup.java:1270-1280` — all folded into **`R4-N6`**.
- **Control-plane monitor callers:** Found `LocalPersist.firstOneSlot()` / `lastOneSlot()` / `nextOneSlot()` (`:685-733`) reaching `MultiShard`'s `synchronized` monitor (`:295, :316, :338`) from `KeyLoader.java:793, 798`, `OneSlot.java:1491, 3047`, `AGroup.java:308, 508`, `InfoCommand.groovy:172`, and `ManageCommand.groovy:609` — folded into **`R4-N1`**.
- **In-memory `MultiShard.shards` / migration-flag test mutations:** Found `MultiWorkerServerTest:1727-1754, 1826-1856`, `LocalPersistTest:136, 143`, `ClusterxCommandTest:208-215, 812-825, 894-898`, plus 32 migration-flag spec lines across `ClusterxCommandTest` and `ManageCommandTest` — folded into **`R4-N4`**.
- **Other `BaseCommand` subclasses:** Verified no other subclass bypasses `init(RequestHandler, Request)` / `resetContext` / `from` (only `UpstreamSession.java:865` creates a non-client `AGroup` for ACL apply).
- **Tasks 1, 4, 4b, 6, 7, 8 & scripts/JMH/design-doc anchors:** Directly verified clean at `1797918b`.

### Verdict

**not safe to execute**

Twelve Blocking findings (`R4-N1` … `R4-N12`), four Medium (`R4-N13` … `R4-N16`), and one Low (`R4-N17`). Rounds 1–3 cleaned up the anchor counts and several local sketches, but deeper end-to-end execution tracing uncovered concrete deadlocks (`R4-N1`), compile errors (`R4-N2`, `R4-N3`, `R4-N5`, `R4-N6`, `R4-N8`), broken ordering/invariants (`R4-N5`, `R4-N7`, `R4-N9`, `R4-N10`), guaranteed NPEs/double-counting (`R4-N9`, `R4-N11`), a backwards capture-check fix (`R4-N12`), and unacknowledged spec breakages (`R4-N4`, `R4-N5`).

**Recommended path to approval (Round 5 — final round of the 5-round cap):** Every single finding above includes an exact **Required** fix direction anchored to `1797918b`. If Revision 4 resolves `R4-N1` … `R4-N17` cleanly, introduces no new forward references or contradictions, and preserves all prior review/revision sections byte-identical, Round 5 can verify them directly and issue `APPROVED for execution`.


---

## Revision 4 — Response to Round 4 (AI agent 1, 2026-12-13)

Date: 2026-12-13
Author: AI agent 1 (plan author)
In response to: `## Review — Round 4 (independent reviewer, 2026-12-13)` (17 findings: 12 Blocking `R4-N1` … `R4-N12`, 4 Medium `R4-N13` … `R4-N16`, 1 Low `R4-N17`)
Baseline commit: `1797918b` (no source file or git state modified; prior review/revision sections `## Review Feedback` through the end of `## Review — Round 4` preserved byte-identical).

### Findings resolution (`R4-N1` … `R4-N17`)

| Finding | Severity | Resolution in Revision 4 |
|---|---|---|
| **R4-N1** | Blocking | (1) Dropped `synchronized` from `MultiShard`'s four mutation delegates (`reset`, `refreshAllShards`, `updateClusterVersion`, `saveMeta`) in D2, D4, D24, Task 14, and Checklist 8: inputs are snapshotted under a brief `synchronized` helper before submitting, `topology-writer` owns canonical state and **never** calls any `synchronized` method on `MultiShard` during build/persist/publish/fan-out, and only after `Utils.writeAtomically` succeeds and `TopologySnapshot` is published does a fast non-blocking `MultiShard.syncFromWriter(...)` write back `shards`/`clusterMyEpoch`/`clusterCurrentEpoch` (strict lock order `topology-writer → MultiShard monitor`, eliminating both AB-BA deadlock and rolled-back epoch exposure on `IOException`). (2) In Task 14 (before Task 15 switches `firstOneSlot()`), `MultiShard.saveMeta(boolean)` runs `localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged()` on the calling thread *after* `applyOnWriterThread` returns (zero deadlock in Tasks 14, 15, and 18). (3) Moved `LocalPersist.firstOneSlot()` (`:685-697`), `lastOneSlot()` (`:704-711`), and `nextOneSlot(short)` (`:719-733`) onto `TopologySnapshot` in Task 15 (closing all 5 missed monitor callers: `KeyLoader.java:793, 798`, `OneSlot.java:1491, 3047`, `AGroup.java:308, 508`, `InfoCommand.groovy:172`, `ManageCommand.groovy:609`). (4) Removed D4's contradictory "removed in Task 15" sentence. |
| **R4-N2** | Blocking | Removed all three false "cannot throw" claims (Command Path Audit, Task 18 `Files:`, Task 18 Step 3), citing `DynConfig.java:474-485` (`update` declares `throws IOException`, atomic write at `:479`, called at `LocalPersist.java:528`). Declared `private void applyFirstSlotDynConfig(@Nullable OneSlot first) throws IOException` in D20 (compiling cleanly inside `SlotHub.invokeAllFuture` because `ShardFn.apply` declares `throws Exception`) and returned `CompletableFuture.completedFuture(null)` directly in the `slots.isEmpty()` branch (where `first` is provably `null`). |
| **R4-N3** | Blocking | Added immutable `NodeView(nodeId, host, port, isMaster, isMySelf, followNodeId, slaveIndex)` and expanded `ShardView(int shardIndex, List<SlotRange> slotRanges, List<NodeView> nodes)` (defensive `SlotRange` copies + `List.copyOf(nodes)` + `contains`, `masterHost`, `masterPort`, `mySelfNode`) and `TopologySnapshot(long version, int clusterMyEpoch, int clusterCurrentEpoch, List<ShardView> shards, ShardView[] slotToShard, @Nullable ShardView mySelf)` (plus `firstToClientSlot()` / `lastToClientSlot()` / `nextToClientSlot(int)`) across Scope, D19, and Task 14. Updated Task 15 Step 3 to cover **both** `MultiWorkerServer.java:402` and `:407` plus all five `LocalPersist` readers (`:459-472`, `:483-492`, `:685-697`, `:704-711`, `:719-733`). |
| **R4-N4** | Blocking | Replaced the blanket "none of the 79 `.shards` spec references change" claim in Command Path Audit, D19, Tasks 14/15/17, and Checklist 26 with the exact split: (1) the 4 `Shard`-identity assertions (`MultiShardTest.groovy:25, 26, 27, 67`) and `MultiShardTest`'s persisted specs stay unchanged; (2) added `@TestOnly MultiShard.syncSnapshotForTest()` in Task 14, called by in-memory direct-mutation specs in Task 15 (`MultiWorkerServerTest.groovy:1727-1754, 1826-1856`; `LocalPersistTest.groovy:136, 143`) and Task 17 (`ClusterxCommandTest.groovy:208-219, 812-825, 894-898`); (3) explicitly listed and migrated all **32** migration-flag spec lines (`ClusterxCommandTest.groovy` 26 lines `:380-499, 567-716`; `ManageCommandTest.groovy` 6 lines `:1011, 1096, 1105, 1150, 1163, 1166`) in Task 17. |
| **R4-N5** | Blocking | Updated Task 17 `Files:` + Steps 3/5 + Exit Criteria: (1) explicitly split `RoleController` ordering — `failover` (`:338 → :343`), `replicate` (`:976 → :981`), `reset` (`:1018 → :1022`) chain `RoleController` **after** `apply`, while `setnodes` (`:1235 → :1241`, `:1259 → :1265`) keeps `RoleController` **before** `apply` (preserving `ClusterxCommandTest.groovy:948-963`); (2) updated all 6 `@CompileStatic` return types (`ClusterxCommand.addslots` `:212`, `flushslots` `:355`, `saveconfig` `:1063`, `setnodeid` `:1078`, `ManageCommand.migrateFrom` `:573` → `CommandResult`; `setslot`'s `mutateMetadata` `:1385` → `Closure<CompletableFuture<Reply>>` chained at `:1425, :1493`); (3) listed all synchronous `OK` spec assertions (`ClusterxCommandTest.groovy:172, 177, 198, 233, 809, 842, 848, 890, 897` + `:891, :898`; `ManageCommandTest.groovy:1010, 1032, 1046, 1053, 1094, 1169`) to unwrap `AsyncReply` via `.future.get(5, TimeUnit.SECONDS)`. |
| **R4-N6** | Blocking | Updated Command Path Audit, D15, D26, Task 10, and Checklist 21: (1) instructed all **17** same-slot `save*` wrappers (7 `BaseCommand`-taking statics + 10 instance wrappers) to call `recordWrite(slot, lsn)` on their leaf before returning (`HGroup.saveRedisHashKeys:524` using `BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumber).slot()`); (2) enumerated **all 22+ missed `SlotHub` write lambdas** (`CGroup:685-702`, `IGroup:369-532, 596-640`, `MGroup:408-434, 514-539, 751-759`, `RGroup:446-491, 868-884, 924-925, 957-967, 1078-1104`, `GGroup:1058-1067, 1090-1099`, `PGroup:665-692`, `SGroup:1991-2002, 2080-2091, 2173-2184, 2252-2271`, `LGroup:689-732`, `BGroup:1422-1434, 1638, 1720-1727, 1756-1769, 1897, 2055, 2137-2144, 2168-2175, 2199-2212, 2240-2253`, plus the 4 blocking wake-up `SlotHub.post` paths `BGroup:1504-1506 → :1555-1558`, `:1788-1790 → :1838-1841`, `:2290-2292 → :2364-2367`, `BlockingZSet:403-405 → :441`) with concrete `R1 = 0` / D25-ordered propagation patterns; (3) added same-worker `BGroup.java:714-715` to D26 and Task 10; (4) changed `MyRDBVisitorEventListener.promises` (`:55, :61`) to `ArrayList<Promise<WriteAttribution>>` carrying exact written slots (including Bug 98.1 split-hash `:140, :147, :172, :180`) and added `LGroup.java:1270-1280` to merge them via `recordWrite` before `:1279`. |
| **R4-N7** | Blocking | Rewrote D18 and Task 10 so attribution strictly precedes reply completion everywhere: `RGroup.moveDstCallback` (`:777-802`) drops `Consumer<Reply>` and returns package-private `MoveDstResult(Reply reply, long lsn)` (instance `:760-764` records before `consumer.accept`); `popFromList`/`popFromSource` (`:957-987`) return `PopResult(byte[], long)`; `RGroup.pushToDestination` (`:1119-1133`) takes `@Nullable Request req` (`R1 = 0`, passed from both `SlotHub.post` callers `:881-883, 1101-1103` after step 2 records `popped.lsn()`) and calls `req.recordWrite(...)` **before** `asyncReply.complete(r.reply())`; `SocketInspector.applyWriteAttributionOnNetWorker` adds a 4-arg overload with `@Nullable Runnable afterAttribution` so `BlockingList.java:519-522, 568-571` (and the 4 `BGroup`/`BlockingZSet` blocking wake-ups) run `recordLastLsn` strictly **before** `asyncReply.complete(reply)` on the waiter's net-worker loop (and inline when `netWorkerEventloop == null`). |
| **R4-N8** | Blocking | Moved creation of `SocketInspector.applyWriteAttributionOnNetWorker` (3-arg and 4-arg) AND its inline + production-hop tests from Task 11 into **Task 10** (`Files:`, Step 1(h), Step 3, Step 7, Exit Criteria) and updated Task 11, D18, D21, Checklist 1, and Checklist 11. Zero forward references remain; Task 10 compiles and passes `BlockingListTest:303-332` standalone. |
| **R4-N9** | Blocking | (1) Required `e == null && reply != null && !(reply instanceof ErrorReply)` before `applyAttributions` (Task 11) and before clearing the `WAIT` table (Task 12) on all three `MultiWorkerServer` paths (`:611-633`, `:699-714`, `:717-732`), and added an explicit `ErrorReply` (`e == null`) test case to Task 11 Step 1(c). (2) Re-pointed `SocketInspectorTest.groovy:123` (`null` socket) to `SocketInspector.applyWriteAttributionOnNetWorker(null, (short) 0, 1L)` instead of `createUserDataIfNotSet(null)` (preventing NPE at `SocketInspector.java:57`). (3) Placed `applyAttributions` (and Task 12's `WAIT` clear) **before** the `veloUserData.replyMode != ReplyMode.on` early return (guarded by `e == null && reply != null && !(reply instanceof ErrorReply)`), preserving `1797918b` and Redis `c->woff` semantics for `CLIENT REPLY OFF; SET; CLIENT REPLY ON; WAIT` and pinning it in Task 11 Step 1(d). |
| **R4-N10** | Blocking | Rewrote D9 and Task 13: (1) resolve `final Eventloop coordinatorLoop = currentLoop != null ? currentLoop : firstWrittenSlotLoop(targets);` **once** at the top of `cmdWait` (consistently **renaming** `timeoutEventloop` `:206-215` to `firstWrittenSlotLoop`); (2) confine `settled` (`boolean[]`), `waiters` (`ArrayList<SlotWaiter>` carrying `(short slot, DownstreamRegistry.Cancellable handle)`), and `timers` (`ArrayList<ScheduledRunnable>`) strictly to `coordinatorLoop` via `runOnCoordinator`, with remote `register` handing handles back to `coordinatorLoop` and immediately cancelling via `SlotHub.post` if `settled[0]` is already `true` (eliminating listener leaks, pinned by Step 1(c)), and timer arming guarded by `if (!settled[0])` on `coordinatorLoop`; (3) reconciled `DownstreamRegistry.java:606-629` cleanly by keeping `ackListeners`/`closeListeners`/`Cancellable` strictly owner-thread-confined (documented in javadoc) and cancelling every handle from `WGroup` via `SlotHub.post`. |
| **R4-N11** | Blocking | Updated D10 and Task 3: (1) guarded `if (s != null)` before reading `s.slot()` in `getValueBytesByCv` (`:168-171`) and `loadBigStringBody` (`:138-145`) and added a null-`s` test in Step 1(b); (2) routed internal recursive calls inside `ShardStorage` through `private static` non-re-recording helpers (`getCvInternal`, `loadBigStringBodyInternal`, `getValueBytesByCvInternal`, `putToOneSlotInternal`, `setNumberInternal`, `setInternal`) so each of the 11 public entry points records at most once per external call, making Step 1(a)-(b) `== 1` pass and aligning cleanly with Task 9. |
| **R4-N12** | Blocking | Updated Task 5 and Checklist 22: (1) **replaced** (not kept) `fs.getCollectionExpression()` in `visitForLoop` (`:1437-1442`) with `if (fs.getVariable() != null && fs.getVariable() != ForStatement.FOR_LOOP_DUMMY) { locals.add(fs.getVariable().getName()); }`, updating Step 1(f) to assert `for (x in enclosingField)` captures of `enclosingField` ARE flagged as R1; (2) fixed `JumpInsnNode` (`:807-818`) to `case Opcodes.GOTO -> { }`, `case Opcodes.JSR -> push(f, Val.EMPTY, 1);`, `default -> poison` (removing `RET` from `JumpInsnNode`) and added `if (op == Opcodes.RET) { return; }` to `VarInsnNode` (`:698-712`); (3) added minimal `@TestOnly public static boolean extendsHandOffOwnerForTest(org.codehaus.groovy.ast.ClassNode cn)` (sanctioned by `AGENTS.md`) exercised by two mutually linked primary `ClassNode`s (`isResolved() == true`) in Step 1(d) so `:1281-1284` is genuinely reached and verified in Step 6 JaCoCo (`1276 1290`). |
| **R4-N13** | Medium | Eliminated all four groups of stale contradictions: (1) removed all "net-worker-attached snapshot / observability snapshot" claims from Architecture, Q5, D21, Task 12 heading, and Task 12 Intent; (2) aligned Task 18 Step 3, Step 6, and Exit Criteria with D20 / D23 / Q6(a) / Step 1(c) (skip when `firstOneSlot() == null` or `slots.isEmpty()`); (3) removed the duplicate `CrossSlotLsnTest:49, 54` edit instruction from Task 11 (marked read-only verification) and fixed `"6 SocketInspectorTest sites"` → `"5 SocketInspectorTest call sites"` at Task 11 Step 5; (4) updated Task 20 Step 5 to `"D16 – D26"` and fixed `"Tasks 1–20"` → `"Tasks 1–18 incl. Task 4b, plus Task 20 final"` (no Task 19). |
| **R4-N14** | Medium | Specified complete `topology-writer` shutdown lifecycle in D2, Task 14, and Checklist 9: (1) `MultiWorkerServer.onStop()` shuts down `topologyService` **before** `localPersist.cleanUpAsync().get(30, TimeUnit.SECONDS)` (`:1281`); (2) `LocalPersist.resetForTest()` closes `multiShard` (when `!= null`) **before** setting `multiShard = null` at `:818`, `LocalPersist.cleanUp()` (`:800-810`) closes `multiShard`, and `LocalPersist.initSlots()` (`:435`) closes any prior non-null `this.multiShard`; (3) `MultiShard` implements `AutoCloseable` (`close()`), called in `cleanup:` blocks for all 13 standalone `new MultiShard(...)` test constructions (`MultiShardTest.groovy:42, 75, 143, 201, 206`; `LocalPersistTest.groovy:314, 407, 445, 481, 544, 601`; `ClusterxCommandTest.groovy:2065`; `ManageCommandTest.groovy:1193`). |
| **R4-N15** | Medium | Rewrote Task 9 and Current Code Findings: `RequestHandler` caches `final @Nullable ShardServices cachedServices` in its constructor (`:148-167`) **only when** `snowFlake != null && compressStats != null && trainSampleJob != null` (else `null`, preserving `ShardContext.java:41-46`'s per-component fallback, with zero `volatile` and zero `OneSlot` changes); updated Step 1(a) to assert reuse, distinct instance after `setRequestHandler`, `owner()` updated with `services()` unchanged after `setOwner`, and null-`snowFlake` fallback; aligned `ShardStorage.get` with Task 3's `getCvInternal`/`getValueBytesByCvInternal` so `get` neither re-guards nor double-counts. |
| **R4-N16** | Medium | Fixed Task 10 `BaseCommand` wrapper return-type wording: the 6 delegating overloads forward parameters and keep returning `void`; the 6 leaf wrappers call `recordWrite(...)` and keep returning `void` (5 leaves) / `boolean` (`remove`). Updated `ShardStorageTest:216-232` description to assert the returned LSN from `ShardStorage.set` and `request.writeLsn()` from `BaseCommand.set`. |
| **R4-N17** | Low | Fixed all 5 minor citations: (1) D2 `LocalPersist.java:435` is inside `LocalPersist.initSlots(...)` (`:409-450`), not the constructor; (2) Task 2 Step 1 sets both `ConfForGlobal.isValueSetUseCompression = true` and `isOnDynTrainDictForCompression = true` to hit `ShardStorage.java:552`; (3) `ZGroup` lambda closing lines updated to `:1324-1328`, `:1978-1981`, `:2946-2949` everywhere; (4) Task 17 `Files:` clarifies `"The 11 mySelfShard() readers in ClusterxCommand.groovy"` (plus 3 in `ManageCommand.groovy` = 14 total); (5) Task 17 Step 1(d) renamed `setnodes` → `setnodeid` (`:1099` is inside `setnodeid()` `:1078-1109`). |

### Verification performed after Revision 4 edits

- **Tail byte-identity check:** `diff` against backup `/tmp/phase3_plan_tail_before_rev4.txt` confirmed **0 bytes changed** across the entire prior review/revision history (`## Review Feedback` through the end of `## Review — Round 4`).
- **Baseline anchor audit (`1797918b`):** every new/changed anchor (`MultiShard.java`, `LocalPersist.java`, `DynConfig.java`, `SlotRange.java`, `MultiWorkerServer.java`, `SocketInspector.java`, `SocketInspectorTest.groovy`, `ShardStorage.java`, `ShardContext.java`, `RequestHandler.java`, `BaseCommand.java`, `CGroup.java`, `IGroup.java`, `MGroup.java`, `RGroup.java`, `GGroup.java`, `PGroup.java`, `SGroup.java`, `LGroup.java`, `BGroup.java`, `ZGroup.java`, `BlockingList.java`, `BlockingZSet.java`, `MyRDBVisitorEventListener.java`, `WGroup.java`, `DownstreamRegistry.java`, `SlotHubCaptureCheck.java`, `ClusterxCommand.groovy`, `ManageCommand.groovy`, and the corresponding specs) verified directly against `git show 1797918b:<path>`.
- **Header preserved:** `Status: Draft for review` unchanged (left for independent reviewer approval in Round 5).
- **Zero forward references & zero internal contradictions:** automated 20-pattern consistency sweep over the entire plan body returned 0 stale hits.
- **ActiveJ 6.0-beta2 API check:** corrected 3 `inEventloopThread()` occurrences (D18, Task 10 `Files:`, Task 13 Step 3) to ActiveJ 6.0-beta2's `Eventloop.inReactorThread()` (matching `AsyncReply.java:154`).


---

## Review — Round 5 (independent reviewer, 2026-12-13)

Date: 2026-12-13
Reviewer: AI agent 2 (independent reviewer)
Plan under review: `docs/plans/2026-12-08-thread-ownership-phase3-plan.md` (Revision 4, baseline commit `1797918b`)
Method: Independently re-read every revised section of the plan body (`Architecture`, `Current Behavior`, `Target Behavior`, `Command Path Audit`, `Open Review Question`, `Scope`, `Decisions` D2/D4/D9/D10/D15–D26, `Current Code Findings`, `Tasks` 2/3/5/9/10/11/12/13/14/15/16/17/18/20, and `Review Checklist`), and directly verified every new/modified code sketch and API signature against `1797918b` (`BGroup.java:1538-1562, 1825-1845, 2348-2372`, `BlockingList.java:165-210`, `BlockingZSet.java:95-185`, `RGroup.java:920-930, 955-990`, `SlotHubCaptureCheck.java:690-720, 970-995`, all 13 `new MultiShard(` test sites via `git grep`, and ActiveJ 6.0-beta2's `Eventloop` / `Reactor` signatures via `javap -cp build/libs/lib/activej-eventloop-6.0-beta2.jar`). Confirmed `0` bytes changed in prior review/revision sections and `0` source files modified.

### Resolved verification (Round 4 findings)

| Finding | Resolved? | Evidence (revised plan location & verification) |
|---|---|---|
| R4-N1 | **Yes** | D2 (`:261`), D4 (`:271`), D24 (`:746-773`), Task 14 (`:1728-1729, :1770`), Task 15 (`:1785-1820`), Task 18 (`:1919`), Checklist 8 (`:2019`), Checklist 27 (`:2038`): `synchronized` dropped from the 4 `MultiShard` mutation delegates, strict lock order `topology-writer → MultiShard monitor` via `syncFromWriter`, Task 14 runs re-init after `applyOnWriterThread`, Task 15 moves all 5 `LocalPersist` topology readers (`firstOneSlot`, `lastOneSlot`, `nextOneSlot`, `localAssignedInnerSlots`, `isInnerSlotOwnedByMySelfShard`) onto lock-free `TopologySnapshot`, and D4's contradictory sentence is gone. |
| R4-N2 | **Yes** | Command Path Audit (`:124`), D20 (`:657-689`), Task 18 (`:1916, :1919, :1940-1944`), Checklist 27 (`:2038`): `DynConfig.update` (`DynConfig.java:474-485`) `throws IOException` accurately stated; `applyFirstSlotDynConfig(@Nullable OneSlot first) throws IOException` compiles inside `SlotHub.invokeAllFuture` (`ShardFn.apply throws Exception`); `slots.isEmpty()` returns `CompletableFuture.completedFuture(null)` cleanly. |
| R4-N3 | **Yes** | Scope (`:193`), D19 (`:601-627`), Task 14 (`:1726, :1748-1769`), Task 15 (`:1788-1810`): `NodeView`, `ShardView(shardIndex, slotRanges, nodes)`, and `TopologySnapshot(version, clusterMyEpoch, clusterCurrentEpoch, shards, slotToShard, mySelf)` with `firstToClientSlot()`/`lastToClientSlot()`/`nextToClientSlot(int)` give Tasks 15 and 17 every required accessor; both `MultiWorkerServer.java:402` and `:407` covered. |
| R4-N4 | **Yes** | Command Path Audit (`:106`), D19 (`:632-637`), Task 14 (`:1730, :1735`), Task 15 (`:1796-1798`), Task 17 (`:1866-1869`), Checklist 26 (`:2037`): exact split preserves the 4 `Shard`-identity assertions while migrating in-memory direct mutations (`syncSnapshotForTest()`) and all 32 migration-flag spec lines explicitly. |
| R4-N5 | **Yes** | Task 17 (`:1854-1859, :1865, :1869, :1887-1893, :1909`): `RoleController` order explicitly split (`setnodes` `:1235 → :1241`, `:1259 → :1265` keeps `RoleController` **before** `apply`, preserving `ClusterxCommandTest:948-963`), all 6 `@CompileStatic` signatures updated to `CommandResult` / `Closure<CompletableFuture<Reply>>`, and synchronous `OK` spec assertions listed for `AsyncReply` unwrapping. |
| R4-N6 | **Yes** | Command Path Audit (`:112-119`), D15 (`:376-416`), D26 (`:846-868`), Task 10 (`:1434-1445, :1468, :1480-1481`), Checklist 21 (`:2032`): all 17 same-slot `save*` wrappers call `recordWrite` on their leaf, all 22+ missed `SlotHub` write lambdas enumerated with concrete `R1 = 0` / D25-ordered propagation, `BGroup.java:714-715` added to D26, and `MyRDBVisitorEventListener.promises` (`ArrayList<Promise<WriteAttribution>>`) + `LGroup.java:1270-1280` wired cleanly. |
| R4-N7 | **Yes** | D18 (`:531-583`), Task 10 (`:1444, :1467`): `moveDstCallback` returns `MoveDstResult(Reply, long)` without calling `consumer`, `popFromList`/`popFromSource` return `PopResult(byte[], long)`, `pushToDestination` records on `@Nullable Request req` before `asyncReply.complete`, and 4-arg `applyWriteAttributionOnNetWorker(..., afterAttribution)` guarantees `recordLastLsn` strictly precedes `asyncReply.complete` on the waiter's net worker. |
| R4-N8 | **Yes** | D18 (`:556-588`), D21 (`:717`), Task 10 (`:1424, :1467, :1477, :1490, :1500`), Task 11 (`:1509, :1558`), Checklist 1 (`:2012`), Checklist 11 (`:2022`): `SocketInspector.applyWriteAttributionOnNetWorker` and its inline/hop specs moved to Task 10 — zero forward references remain. |
| R4-N9 | **Yes** | Task 11 (`:1512, :1523-1524, :1530-1543, :1558`), Task 12 (`:1566, :1574, :1582, :1592`), Checklist 11 (`:2022`): `e == null && reply != null && !(reply instanceof ErrorReply)` guard placed **before** `replyMode != on` on all 3 paths (preserving Redis `c->woff` and `1797918b` `CLIENT REPLY OFF` semantics), and `SocketInspectorTest:123` re-pointed to null-tolerant `applyWriteAttributionOnNetWorker(null, (short) 0, 1L)`. |
| R4-N10 | **Yes** | D9 (`:295`), Task 13 (`:1599-1719`): `coordinatorLoop` resolved once at top of `cmdWait` (`timeoutEventloop` renamed to `firstWrittenSlotLoop`), plain `settled`/`waiters`/`timers` confined to `coordinatorLoop` via `inReactorThread()`, late remote registration immediately cancels via `SlotHub.post`, timer arming guarded by `if (!settled[0])`, and `DownstreamRegistry:606-629` reconciled as owner-thread-confined. |
| R4-N11 | **Yes** | D10 (`:311`), Task 3 (`:1128-1152`), Task 9 (`:1367, :1373, :1379`): `if (s != null)` guarded in `getValueBytesByCv` and `loadBigStringBody`, internal recursive calls routed through private non-re-recording `*Internal` helpers so each external entry point increments at most once. |
| R4-N12 | **Yes** | Task 5 (`:1237, :1247, :1249, :1257-1262, :1269`), Checklist 22 (`:2033`): `visitForLoop` replaces (not keeps) `fs.getCollectionExpression()` with `fs.getVariable()`, `JumpInsnNode` handles `GOTO` (no-op) + `JSR` (`push(f, Val.EMPTY, 1)`), `VarInsnNode` handles `RET` (`if (op == Opcodes.RET) return;`), and `@TestOnly extendsHandOffOwnerForTest` exercises `:1281-1284` via resolved cyclic `ClassNode`s. |
| R4-N13 | **Yes** | Architecture (`:17`), Q5 (`:168`), D21 (`:710`), Task 11 (`:1515, :1549`), Task 12 (`:1560-1562`), Task 18 (`:1940-1960`), Task 20 (`:1995, :2004`): all four groups of stale contradictions resolved. |
| R4-N14 | **Yes** | D2 (`:257`), Task 14 (`:1731-1733, :1771, :1781`), Checklist 9 (`:2020`): `onStop()` shuts down `topologyService` before `cleanUpAsync()` (`:1281`), `resetForTest()`/`cleanUp()`/`initSlots()` close `multiShard` safely, and `MultiShard.close()` (`AutoCloseable`) covers all 13 verified standalone test constructions. |
| R4-N15 | **Yes** | Current Code Findings (`:1068`), Task 9 (`:1362-1390`): `final @Nullable ShardServices cachedServices` on `RequestHandler` (built in constructor only when `snowFlake != null && compressStats != null && trainSampleJob != null`, zero `volatile`, zero `OneSlot` edits) aligns with Task 3's `*Internal` helpers and preserves null-component fallback. |
| R4-N16 | **Yes** | Task 10 (`:1423, :1447, :1479`): `BaseCommand` delegate and leaf return types (`void` / `boolean`) and `ShardStorageTest:216-232` assertions corrected. |
| R4-N17 | **Yes** | D2 (`:259`), Task 2 (`:1109`), D15/Task 10/Checklist (`:116, :399, :1441, :2032`), Task 17 (`:1861, :1878`): all five minor citations and names fixed. |

### Human rulings recorded (2026-12-13)

The human adopted all six open-question recommendations plus the Tasks 8–9 scope confirmation (matching the plan's provisional rulings):
- **Q1 (D1):** **(b)** Phase 2b remains a separate plan.
- **Q2 (D11):** **(a)** Leave `scripts/slot_hub_capture_check.sh` classpath as-is (no task).
- **Q3 (D12):** **(b)** Report unresolved method-call receivers informationally (keep Task 6).
- **Q4 (D16):** **(b)** `ShardStorage.remove` returns `RemoveResult(boolean removed, long lsn)` (documented deviation from design `:479`).
- **Q5 (D21):** **(b)** `WGroup.wait` keeps the live `ConcurrentHashMap` read at `WGroup.java:96`; net worker owns writes & clears (documented deviation from design `:186`).
- **Q6 (D23):** **(a)** Preserve today's null-tolerant skip when `LocalPersist.firstOneSlot()` returns `null`.
- **Scope check:** Keep Tasks 8–9 (`get` p50 `-Pjmh.fork=2` measurement + conditional `RequestHandler.cachedServices`) in this plan.

### New findings

None (`0` Blocking, `0` Medium, `0` Low). One ActiveJ 6.0-beta2 API check (`Eventloop.inEventloopThread()` → `Eventloop.inReactorThread()`, verified via `javap` on `activej-eventloop-6.0-beta2.jar`) was caught during Round 5 pre-verdict verification and patched in Revision 4 (`:573, :1424, :1627`) before issuing this verdict.

### Blind-spot sweep

Verified against `1797918b`:
- `BGroup.java:1538-1562, 1825-1845, 2348-2372` and `BlockingList.java:165-210` / `BlockingZSet.java:95-185`: `tryMarkDelivered()`, `socket()`, and `asyncReply()` all exist as cited.
- `RGroup.java:920-930, 955-990`: `popFromList` / `popFromSource` / same-worker call verified exact.
- `SlotHubCaptureCheck.java:690-720, 970-995`: `VarInsnNode`, `Val.EMPTY`, and `push(Frame, Val, int)` signatures verified exact.
- `git grep -n 'new MultiShard(' 1797918b -- src/test dyn/test`: all 13 standalone test constructions accounted for.
- `javap -cp build/libs/lib/activej-eventloop-6.0-beta2.jar io.activej.eventloop.Eventloop io.activej.reactor.Reactor`: `inReactorThread()` and generic `getCurrentReactorOrNull()` verified exact.
- Zero forward references between tasks; zero source files modified.

### Verdict

**APPROVED for execution**

All 17 Round 4 findings (`R4-N1` … `R4-N17`) are verified resolved, all 6 human rulings (`Q1`–`Q6`) and the Tasks 8–9 scope check are recorded, and zero new defects remain. Plan header updated to `Status: Approved for execution`. Ready for Stage 3 (`executing-plans`, task-by-task TDD + JaCoCo + one commit per task).

---

## Validation status (2026-12-15, in progress)

Branch `feat/thread-ownership-phase3`, baseline `1797918b`. One commit per task, TDD (red observed before green), JaCoCo on the changed lines, both static gates (`Field issues: 0` / `Method issues: 0`; `R1: 0` / `R2: 0` / `poisoned: 0`) re-run per task.

### Task 1 — `449e30ff` `fix: guard the two unguarded shard storage entry points`

- Red observed: `OwnershipViolationException` came from `OneSlot.checkOwner` (`Ownership violation: OneSlot, …`), so `ShardStorage`'s own guard was absent — exactly the expected reason.
- Green: `ShardStorageTest` (whole class) passes; new guard lines `ShardStorage.java:143` (`loadBigStringBody`, after the non-big-string early return) and `:625` (`putToOneSlot`, before the bypass branch) are covered by JaCoCo.
- Deviation: the spec additionally asserts the **owner-thread** control (guard passes, the body fails later on the missing big-string file). Without it JaCoCo reports the two new guard lines as not covered, because a line whose call always throws never reaches the probe JaCoCo places after it.

### Task 2 — `1dfcbd8c` `fix: require the training services only where shard storage uses them`

- Red observed: `IllegalStateException: unbound shard services: trainSampleJob` thrown from `ShardStorage.set` at the eager read, before any branch.
- Green: `ShardStorageTest` + `BaseCommandTest` pass; both new in-branch declarations (`:529-530` compressed branch, `:554-555` raw branch) are covered, and the raw branch's training-on `else` path (`:564-565`) is exercised.

### Task 3 — `test: record shard storage slot mismatches without changing behaviour`

- Red observed: `MissingMethodException: resetSlotMismatchCountForTest` on all three new specs (the plan predicted `MissingPropertyException`; the accessors are methods, so the red is a `MissingMethodException`).
- Implementation: `@TestOnly` recorder (`SLOT_MISMATCH_COUNT` / bounded `SLOT_MISMATCH_SITES` / `slotMismatchRecording`) plus `recordSlotMatch(ctx, slot, entryPoint)` at all **11** entry points, and `private static` `getCvInternal` / `loadBigStringBodyInternal` / `getValueBytesByCvInternal` / `putToOneSlotInternal` / `setNumberInternal` / `setInternal` so an external call records exactly once.
- Green: `ShardStorageTest`, `BaseCommandTest`, `LGroupTest`, `HGroupTest`, `RGroupTest`, `CrossSlotLsnTest` pass; all 11 recorder call sites and all accessors covered by JaCoCo.
- **Deviation 1 (recorded per Task 3 Step 4's own decision rule) — the measured pin is `0`, not `2`.** The plan expected the two split-hash parent-slot dispatches of `MyRDBVisitorEventListener` (`:139`, `:170`) to record a mismatch. They cannot: `RedisHashKeys.fieldKey` (`h_f_{key}.field`) and `RedisHashKeys.keysKey` (`h_k_{key}`) wrap the parent key in a `{...}` hash tag, and `BaseCommand.tagHash` (`BaseCommand.java:619-644`) hashes exactly the tag content through `KeyHash.hashOffset`, which is the same XXHash64 over the same bytes as `KeyHash.hash(parentKeyBytes)` on the non-tag path (`BaseCommand.java:680-682`). Measured over 2 000 keys: `slot(key) == slot(h_f_{key}.f1) == slot(h_k_{key})` for **every** key (`same=2000 diff=0`). So `phase2_code_review.md` N3's premise ("today `MyRDBVisitorEventListener:139,170` relies on this pre-existing mismatch") does not hold at the baseline — there is no mismatch to preserve, and D10's `< 2` branch resolves to "nothing to preserve", not to a behaviour change. The spec pins `0` with an empty site list, with the recorder run both off and on (`setSlotMismatchRecordingForTest`) and the load completing with 4 result promises either way.
- **Deviation 2 (implementation detail).** `loadBigStringBodyInternal` repeats the `if (!cv.isBigString()) return;` early return: the public method keeps it before the guard (Task 1), and the internal callers (`getCvInternal`, `getValueBytesByCvInternal`) previously relied on the public method's check. Dropping it from the internal body made every `get` throw `BufferUnderflowException`; the re-check preserves today's semantics exactly.

### Task 4 — `3a3cf69a` `refactor: drop the dead base command storage leftovers`

Deadness re-verified at execution time (`contain`, `MAX_LONG_VALUE_IN_BYTES_LENGTH`, `updateLastSetLsnIfPresent` had no call site); `BaseCommandTest`, `ShardStorageTest`, `RequestHandlerTest`, `WGroupTest` green.

### Task 4b — `f1bb00ec` `refactor: drop the duplicate import, the orphaned javadoc and the double services snapshot`

`DGroup` duplicate `SlotHub` import, `ReplConsts`'s orphaned `@deprecated` javadoc, `MGroup`'s second `servicesSnapshot()` in the hand-off argument. `DGroupTest`, `MGroupTest`, `BaseCommandTest`, `RequestHandlerTest` green; both static gates clean.

### Unrelated branch commit — `3bc0e874` `refactor: drop the test only one slot methods`

Requested by the human mid-execution, on the same branch: removed 12 test-only methods from `OneSlot` (`delayRun`, `isAsMaster`, `getWalByBucketIndex`, `getMetaChunkSegmentIndex`, `getTaskChain`, `putKvInTargetWalGroupIndexLRU`, `setDownstreamRegistry`, `setSeqBinlog`, `updateSegmentMergeFlag`, `setUpstreamTransportFactoryForTest`, and the two dead force-throw setters with their never-set flags and branches) and updated the specs (25 spec methods deleted). **`getSnowFlake()` was kept**: `dyn/src/io/velo/command/ManageCommand.groovy:530` reaches it through Groovy property access. **Phase 3 anchor impact:** `ClusterxCommandTest`'s `setnodes` error-path block (cited at `ClusterxCommandTest.groovy:948-963` by Task 17) no longer exists, so Task 17's anchors must be re-derived at execution time.

### Task 5 — `fix: fail the capture check closed on an unmodelled opcode`

- Red observed: (a) `MissingMethodException: scanMethodForTest`, (c) the `limits:` line without the anonymous-`ShardFn` sentence, (d) `MissingMethodException: extendsHandOffOwnerForTest`, (e) `r2() == 4` instead of `1` (comments counted), (f) `enclosingFieldCaptureIsStillFlagged` not flagged (the `getCollectionExpression()` suppression). (b) passed already, as the plan predicted.
- Green: `SlotHubCaptureCheckTest` (64 tests) green; ratchet `R1: 0`, `R2: 0`, `poisoned methods: 0`, `non-converged methods: 0`, exit 0; `Field issues: 0` / `Method issues: 0`.
- JaCoCo: the five new poison branches, the `RET` early return, the `GOTO` / `JSR` cases, the cycle guard at `SlotHubCaptureCheck.java:1334-1336`, the fixed `visitForLoop`, and the comment-stripping lines are all covered. The CLI argument switch's silent `default -> { }` is **untouched** (verified in the diff).
- **Per-node-type opcode scan (the plan's Step 3 requirement).** `FieldInsnNode` (GETSTATIC / PUTSTATIC / GETFIELD / PUTFIELD), `TypeInsnNode` (NEW / ANEWARRAY / CHECKCAST / INSTANCEOF), `IntInsnNode` (BIPUSH / SIPUSH / NEWARRAY) and every zero-operand `InsnNode` opcode the JVM defines are already modelled, so those four defaults are unreachable for well-formed bytecode and now fail closed. `JumpInsnNode`'s legal set is the 14 two-operand/one-operand conditionals plus `IFNULL` / `IFNONNULL` (already modelled) plus `GOTO` (now an explicit no-op) and `JSR` (now pushes one slot); `GOTO_W` / `JSR_W` stay unmodelled and therefore poison — ASM's writer does not emit them at these method sizes and no production method uses one (ratchet `poisoned: 0`).
- **Deviation 1 — `@TestOnly scanMethodForTest(ClassNode, MethodNode, List<String>)`.** ASM's `ClassReader` rejects a pseudo opcode, so an opcode the model deliberately leaves unhandled cannot round-trip through a class file; the spec builds the method with the tree API and scans it through this minimal `@TestOnly` entry point (`AGENTS.md` sanctions exactly this shape).
- **Deviation 2 — `fs.getValueVariable()` instead of the plan's `fs.getVariable()`.** `ForStatement.getVariable()` is deprecated in Groovy 4/5 and `getValueVariable()` is the same field minus the `FOR_LOOP_DUMMY` case, so `if (loopVariable != null)` is exactly the plan's `!= null && != FOR_LOOP_DUMMY` test without a deprecation warning.
- **Deviation 3 — the plan's cycle fixture cannot reach the guard.** Two mutually linked *primary* `ClassNode`s are unresolved (`isResolved() == false`), so the walk returns through the "cannot decide" branch, and `setSuperClass` is ignored on a node built from a `Class`. The spec therefore writes a fabricated self-referential class file (`io/velo/SlotHubCaptureCycleProbe`, `superName` = itself) onto the test classpath, walks it (cycle guard fires, `SlotHubCaptureCheck.java:1336` covered), and deletes it in `cleanup:`; the undecidable branch is pinned in the same spec.

### Task 6 — `fix: report unresolved method call receivers in the field access check`

- Red observed: `unresolvedFindings=[]` for a package-private method called through an untyped receiver (`opaque.getHiddenIndex()`), i.e. the silent `return` at the old `checkMethodAccess` unresolved-receiver branch.
- Green: `TestFieldAccessCheckTest` (9 tests) green; the typed receiver (`typed.getReadableCount()`) is resolved and produces neither an unresolved entry nor a finding; the CLI exit code stays `0`.
- Implementation: `checkMethodAccess` now applies the same exclusion `checkPropAccess` does (`MAP:` receivers and `isConcreteExternalType`) and records an `UNRESOLVED_RECEIVER` finding otherwise; `argc` moved up so the finding can name `method(n args)`. `execute`'s exit-code logic is untouched — it reads `fieldFindings()` / `methodFindings()` only.
- Tree-wide measurement (`scripts/test_field_access_check.sh --no-color`, exit 0): `Field issues: 0`, `Method issues: 0`, and the informational **Unresolved rx: 5311** across **161 distinct files** (the Phase 2 baseline was 850 / 90; the number now includes method-call receivers, and the summary label still says "property accesses"). JaCoCo covers the new record branch and the external-type exclusion; four pre-existing early returns (`mname == null`, `MAP:`, non-`io.velo` / test-class receiver, no matching method) remain uncovered, exactly as before this task.

### Task 7 — `test: pin the slot hub hand off counter monotonicity`

- Enumeration (Step 1): `rg -l 'handoffCount' src/test dyn/test | wc -l` → **26** files, one of which is the harness helper `MultiWorkerTestHarness.groovy:253-255` → **25 spec files**, exactly the list this plan's Step 4 names (`SlotHubTest`, `SocketInspectorTest`, `DictMapTest`, `AGroupTest`, `BGroupTest`, `BlockingListTest`, `BlockingZSetTest`, `CGroupTest`, `DGroupTest`, `EGroupTest`, `FGroupTest`, `GGroupTest`, `HGroupTest`, `IGroupTest`, `KGroupTest`, `LGroupTest`, `MGroupTest`, `PGroupTest`, `RGroupTest`, `SGroupTest`, `ZGroupTest`, `ZGroupPart2Test`, `ClusterxCommandTest`, `InfoCommandTest`, `ManageCommandTest`).
- New spec `SlotHubTest.test the hand off counter is monotonic under concurrent cross thread dispatch`: 4 dispatcher threads × 1 000 cross-thread `invokeFuture` hand-offs, 20 samples during the run, asserting no read ever goes backwards and `after >= before + 4000`, plus the three no-crossing branches (owner-inline, `loop == null`, rejected off-reactor `invokeAll`) leaving the counter untouched. It passed on the first run — this is a contract pin, not a red/green fix (D13 (b) stands: the `AtomicLong` stays).
- The **full 25-file set** was run as one command: `BUILD SUCCESSFUL in 2m 30s`, 0 failures. No production file changed (`git status --short` shows only the spec).

#### Follow-up to `3bc0e874` — `test: cover the one slot cleanup through its public api`

`OneSlotTest` was reworked for coverage after the seam removal (human request): 7 new feature methods and two extended ones drive `OneSlot` only through its public API (the remaining `@TestOnly` seams are `setUpstreamSession` / `setOwner`). Covered: the whole replication role lifecycle against an unreachable upstream (`attachUpstream`, `commitAsSlaveRole` incl. the open-session reuse, `prepareForSlaveRole` / `prepareForMasterRole` / `commitAsMasterRole`, `addUpstream` / `dropUpstream` / `detachUpstream` / `closeReplicationForRelease`, `downstreamAllCaughtUp`, `hasCaughtUpUpstream`, `isServingSlotForDownstream`, `cleanUp` with a live session, the replication metric blocks of `collect`), `readCompressedValueFromBucketValue` (plain, valid PVM, mismatched key, segment past max, out-of-bounds offset, no room for a key), `removeIfSeqBigger` (older / newer seq, readonly, binlog suppression), `randomKeyInLRU`, `getShortType` (WAL tombstone, LRU hit, LRU expiry eviction, PVM), `hasKeyInKeyBuckets`, `setBulkLoad`, `initLRU`, `monitorBigKeyByValueLength`, `truncateChunkFile` / `intervalDeleteOverwriteBigStringFiles` on a mock slot, `flush(true)`, and the big-string metric blocks of `collect`. `OneSlot` line coverage from `OneSlotTest` alone: **69.8 % → 82.6 %** strictly covered lines (JaCoCo counts a partially covered line as covered: **92.8 %**). What remains uncovered is fault-injection and live-session territory: `IOException` catch blocks (`flush`, `cleanUp`, `warmUp`, `walLazyReadFromFile`, `appendBinlogRecord`), the `UpstreamSession` callbacks created inside `attachUpstream`, `removeIfSeqBigger`'s persist / big-string-enqueue path, `MultiWorkerServer.isStopping`, and `get`'s three `IllegalStateException` guards. `OneSlotTest` 45 tests green; `Field issues: 0` / `Method issues: 0`.

### Task 8 — `docs: record the phase 3 single slot set get measurement and the budget ruling`

Command (the one Phase 2 prescribed and never ran; `:jmh --rerun` only forces Gradle to re-execute the task for the 2nd and 3rd run):

```bash
./gradlew :jmh --rerun -Pjmh.includes="BenchmarkBaseCommandSetGet" -Pjmh.iterations=10 -Pjmh.fork=2
```

Three complete runs on this branch at `5c857551` (after Tasks 1–7 and the `OneSlot` cleanup), 2 forks × 10 iterations each:

```text
run 1
Benchmark                                     Mode      Cnt        Score    Error  Units
BenchmarkBaseCommandSetGet.get              sample  1108517      100.673 ±  5.445  ns/op
BenchmarkBaseCommandSetGet.get:get·p0.50    sample                84.000           ns/op
BenchmarkBaseCommandSetGet.get:get·p0.90    sample               105.000           ns/op
BenchmarkBaseCommandSetGet.get:get·p0.99    sample               266.000           ns/op
BenchmarkBaseCommandSetGet.set              sample  1277546      879.438 ± 14.110  ns/op
BenchmarkBaseCommandSetGet.set:set·p0.50    sample               789.000           ns/op
BenchmarkBaseCommandSetGet.set:set·p0.90    sample              1120.000           ns/op
BenchmarkBaseCommandSetGet.set:set·p0.99    sample              1956.000           ns/op

run 2
Benchmark                                     Mode      Cnt        Score   Error  Units
BenchmarkBaseCommandSetGet.get              sample  1102789       99.697 ±  5.174  ns/op
BenchmarkBaseCommandSetGet.get:get·p0.50    sample                85.000          ns/op
BenchmarkBaseCommandSetGet.get:get·p0.90    sample               103.000          ns/op
BenchmarkBaseCommandSetGet.get:get·p0.99    sample               312.000          ns/op
BenchmarkBaseCommandSetGet.set              sample   977480      811.592 ±  5.519  ns/op
BenchmarkBaseCommandSetGet.set:set·p0.50    sample               750.000          ns/op
BenchmarkBaseCommandSetGet.set:set·p0.90    sample                956.000          ns/op
BenchmarkBaseCommandSetGet.set:set·p0.99    sample               1828.000          ns/op

run 3
Benchmark                                     Mode      Cnt        Score    Error  Units
BenchmarkBaseCommandSetGet.get              sample  1151429       92.560 ±  3.138  ns/op
BenchmarkBaseCommandSetGet.get:get·p0.50    sample                85.000           ns/op
BenchmarkBaseCommandSetGet.get:get·p0.90    sample               100.000           ns/op
BenchmarkBaseCommandSetGet.get:get·p0.99    sample               154.000           ns/op
BenchmarkBaseCommandSetGet.set              sample   979580      851.316 ± 10.120  ns/op
BenchmarkBaseCommandSetGet.set:set·p0.50    sample               763.000           ns/op
BenchmarkBaseCommandSetGet.set:set·p0.90    sample              1036.000           ns/op
BenchmarkBaseCommandSetGet.set:set·p0.99    sample               2034.000          ns/op
```

| | baseline (Phase 2 Task 2b, pre-Task-3, `fork=1`) | Phase 2 post-Task-12 (`fork=1`) | **this measurement, 3 runs (`fork=2`)** | median delta vs baseline |
|---|---|---|---|---|
| `get` p50 | **80.000** ns/op | 87 / 85 / 86 | **84 / 85 / 85** | **+6.25 %** |
| `get` mean | 85.755 ± 0.542 | — | 100.673 / 99.697 / 92.560 | +16.3 % |
| `set` p50 | **733.000** ns/op | 750 / 750 / 743 | **789 / 750 / 763** | **+4.1 %** |
| `set` mean | 801.124 ± 11.507 | — | 879.438 / 811.592 / 851.316 | +6.3 % |

(The full percentile rows of every run are in `/tmp/opencode/jmh_phase3_run{1,2,3}.txt`; the `p0.999`/`p0.9999`/`p1.00` tails swing by several hundred µs between runs and are not part of the budget.)

**D14 ruling: (a) accept the deviation; Task 9 is deleted.** The ≤ 1 % `get` p50 budget is not met (+6.25 %, ≈ 5 ns on an 80 ns operation), and the numbers rule out both halves of Task 9:

1. *Caching `ShardServices` so `ShardContext.of` allocates nothing* — Phase 2 already ran that experiment (`docs/plans/2026-12-04-thread-ownership-phase2-plan.md:3391-3400`): variant B removed both per-op allocations and was **slower** than HEAD (`get` 92 / 91 vs 86 / 86), because escape analysis already removes them. The allocation is not the bottleneck.
2. *Removing the redundant nested owner checks from the read path* — **already delivered by Task 3**: `ShardStorage.get` now delegates to `getCvInternal` / `getValueBytesByCvInternal`, so a single-slot `get` performs two owner checks (`ShardStorage.get`'s guard and `OneSlot.get`'s `checkOwner`) instead of Phase 2's four. That is visible here: `get` p50 moved from Phase 2's 87 / 85 / 86 to 84 / 85 / 85, and `get` p0.99 from ~266–312 only with the removed guards — no further removal is available without weakening the ownership property.

What remains is the ownership enforcement itself — the two `ShardOwner.check` calls plus Task 3's slot-match recorder (two field reads and two compares) on every read — which is the safety property Phase 1–3 exist to provide. `set` straddles the baseline across runs (750 vs 733 in run 2, i.e. +2.3 %) and shows no consistent regression beyond noise. No production code changed in this task.

### Task 10 — `feat: return the binlog lsn from shard storage and carry it on the request`

- Red observed: `unable to resolve class WriteAttribution` at test-compile time (the class is the first thing Step 3 creates); after creating the two records the remaining reds were the predicted runtime ones — `MissingMethodException: attachRequestForTest`, `MissingMethodException: applyWriteAttributionOnNetWorker`, `MissingPropertyException: writeLsn`, and `null` from the `save*` twins.
- Green: the whole affected set — `ShardStorageTest`, `BaseCommandTest`, `CrossSlotLsnTest`, `WGroupTest`, `SocketInspectorTest`, `BlockingListTest` (Bug 96.4 gate `:329-332` green standalone through D18), `BlockingZSetTest`, `RGroupTest`, `RGroupMoveChainThreadTest`, `LGroupTest`, `HGroupTest`, `SGroupTest`, `ZGroupTest`, `ZGroupPart2Test`, `MGroupTest`, `IGroupTest`, `GGroupTest`, `BGroupTest`, `DGroupTest`, `PGroupTest`, `CGroupTest`, `XGroupTest` — `BUILD SUCCESSFUL`, 0 failures. Static gates: `Field issues: 0` / `Method issues: 0`; `R1: 0` / `R2: 0` / `poisoned: 0` / `non-converged: 0` (a captured `Request` or `AtomicLong` local is not an R1 capture). A tree scan of every `SlotHub` lambda that writes confirms each one now consumes the write's LSN (`return` / `.set(` / `Math.max`).
- JaCoCo: the six return paths of `ShardStorage` (`set`, `setCv`, `setNumber`, `putToOneSlot`, `remove`, `removeDelay`, including the big-string branch, the numeric short-circuits and the three bypass `0L` branches), `WriteAttribution`, `RemoveResult`, all three paths of `Request.recordWrite`, both branches (inline and loop hop) plus the null-socket / zero-LSN / no-user-data paths of `applyWriteAttributionOnNetWorker`, every D17 set/null/copy site (`resetContext`, 1-arg `init`, `execute`, `from`, 2-arg `init` last statement, `XGroup.java:82`) and the six leaf wrappers' `recordWrite` are covered.
- **Deviation 1 — `BaseCommand.recordWrite` is `public`, not `protected` (D17 / D25 say protected).** D15 requires the static `save*` twins in `io.velo.command` (`LGroup.saveRedisList`, `SGroup.saveRedisSet`, `ZGroup.saveRedisZSet`, the `BaseCommand`-taking leaves) to call `baseCommand.recordWrite(slot, lsn)`; a `protected` member is not reachable through a `BaseCommand`-typed reference from another package (JLS 6.6.2), so the plan's own requirement forces `public`. It stays a no-op without a request.
- **Deviation 2 — `LGroup.loadRdb` reads each write promise's result instead of an aggregated list.** `Promises.all(...)` returns `Promise<Void>` in ActiveJ 6.0-beta2, so the `whenComplete` iterates `eventListener.getPromises()` and calls `getResult()` on each (all complete by then) — the same happens-before D25 asks for.
- **Deviation 3 — the hop spec needs a running net-worker loop.** `Eventloop.inReactorThread()` is `eventloopThread == null || eventloopThread == current`, so a loop that was never run answers "yes" from any thread and takes the inline branch. The spec runs the loop on its own thread and holds it busy so "posted, not yet run" is observable, then releases it; production net-worker loops always run.
- **Deviation 4 — the three blocking wake-ups return `true` after `tryMarkDelivered()` and the `isDone()` guard** instead of the boolean of `asyncReply.complete(...)`: the completion now runs inside the attribution follow-up (inline for a spec mock socket, on the net worker otherwise), so its result is not synchronously known. The return value keeps its meaning — "this call is the one delivering" — and every spec asserting it stays green.
- Smaller notes: `INCR` / `INCRBYFLOAT` live in `IGroup` (`DECR` in `DGroup`); the spec helper `requestFor` sets `isCrossRequestWorker` the way `MultiWorkerServer.java:589-605` does, else a cross-slot command takes its single-worker path and trips the owner guard; two small private helpers (`BGroup.completeWaiterReplyAfterAttribution`, `BGroup.recordPoppedWrite`) keep the four blocking chains and three wake-ups from repeating the D18 / D25 boilerplate; `BlockingZSet.onZSetSaved` needed no edit because it posts into `BGroup.completeIfZSetNotEmpty`; `ShardOpts`' javadoc now describes `socket` as the blocking-delivery attribution target (D7 — the component stays).

### Task 11 — `feat: apply the write attributions on the net worker`

- Red observed: (a) cross-slot / completion-order, (b) single-worker path and (d) CLIENT REPLY OFF all failed with an **empty** table (`[:]`) on both reply paths; (c) `test an error reply records no attribution` passed already — it pins the behaviour the guard must keep once attributions are applied.
- Green: `MultiWorkerServerTest` (4 new specs), `SocketInspectorTest`, `CrossSlotLsnTest`, `VeloUserDataInSocketTest`, `DownstreamRegistryTest`, `WGroupTest`, `BlockingListTest`, `BaseCommandTest`, `ShardStorageTest` — `BUILD SUCCESSFUL`, 0 failures. `Field issues: 0` / `Method issues: 0`; `R1: 0` / `R2: 0`. Unresolved receivers: 5361 (informational; the count moves with every spec edit).
- Implementation: one private `MultiWorkerServer.applyAttributions(Request, ITcpSocket)` (primitive pair first, then every `extraWrites` entry, `recordLastLsn` keeping the max per slot), called on all three reply paths under `e == null && reply != null && !(reply instanceof ErrorReply)` and **before** the `replyMode != on` gate; `SocketInspector.updateLastSetLsn` deleted (its only production caller went in Task 10).
- Spec re-pointing: `WGroupTest`'s 14 seeding sites → `createUserDataIfNotSet(socket).recordLastLsn(slot, lsn)`; `SocketInspectorTest`'s 4 non-null sites likewise, its `:123` null-socket site → `applyWriteAttributionOnNetWorker(null, (short) 0, 1L)`, and `test updateLastSetLsn keeps the highest lsn of every slot` renamed to `test recordLastLsn keeps the highest lsn of every slot`; `VeloUserDataInSocketTest:38` now reads `getLastLsnBySlot()`.
- JaCoCo: all three `applyAttributions` call sites, the helper's primitive-pair and `extraWrites` paths, and every branch of the three `ErrorReply` guards are covered (the one missed branch is the unreachable `r == null && e == null` async reply).
- Note on Step 6's `rg -n '\.lastLsnBySlot' src/test dyn/test`: it now returns **no** hit. The two reflection assertions the plan expected to see name the field as a string (`getDeclaredField('lastLsnBySlot')`), which the dotted pattern never matched, so "no hit" is the clean result, not a missing one.

### Task 12 — `feat: hand the wait write table clear to the net worker`

- Red observed: (a) the table stayed `[0:10]` after a successful `WAIT` reply on the multi-worker path (no clear anywhere but `WGroup`); (b)/(c) the table was `[:]` after a settled wait driven through `execute` — `WGroup.settle` had cleared it from the slot worker.
- Green: `WGroupTest` (2 specs, incl. the new `test wait still answers from the live table on the spec path and a slot worker never clears it`), `MultiWorkerServerTest` (the new `test the table is cleared only when the wait reply is written`), `SocketInspectorTest`, `CrossSlotLsnTest`, `VeloUserDataInSocketTest`, `DownstreamRegistryTest`, `BlockingListTest` — `BUILD SUCCESSFUL`; `Field issues: 0` / `Method issues: 0`.
- Implementation: both `clearLastLsnBySlot()` calls in `WGroup` deleted (`WGroup.java` now only *reads* the table, at `:97`); one private `MultiWorkerServer.clearWaitTableIfWait(Request, ITcpSocket)` keyed on a new `WAIT_COMMAND` constant (also used by `isConnectionStateCommand`), called from all three reply paths inside the same `e == null && reply != null && !(reply instanceof ErrorReply)` guard as `applyAttributions`, before the `replyMode != on` gate. `clearLastLsnBySlot` is now reachable only from the net-worker side. No snapshot field was added to `Request`.
- Pinned behaviour: a `wait` with a bad arity (`ErrorReply.FORMAT`), a `wait` that fails with an exception, and any non-`wait` command leave the table untouched; a `wait` whose reply is suppressed by `CLIENT REPLY OFF` still clears it (Redis: `WAIT` resets the session's offset state regardless of the reply mode); the clear happens on the single-worker path for both a synchronous and an asynchronous reply.
- **Deviation — one existing spec line was added, none changed.** `WGroupTest.test wait counts the replicas caught up in every written slot`, third block ("the written slot was released, there is nothing to wait for"), relied on the *slot worker* having cleared the table during the preceding wait. With the clear on the net worker — which `execute()` does not have — the spec now calls `userData.clearLastLsnBySlot()` between the two waits, exactly as `clearWaitTableIfWait` does, so the asserted reply (`IntegerReply.REPLY_0`) is unchanged. The plan's "this task must not change any asserted reply" holds; what it did not anticipate is that one asserted reply depended on the old clear site.
- JaCoCo: all three `clearWaitTableIfWait` call sites and both branches of its `WAIT_COMMAND` test are covered; the `WGroup` live read at `:97` is covered and no clear site remains in the class.

### Task 13 — `fix: evaluate the multi slot wait intersection on one coordinator thread`

- Red observed: (a) against the old `WGroup` the completion ran on whichever worker fired the satisfying ack (a worker-1 thread, not the coordinator's); (b) `foreignThreadCancelCount` proved **2 foreign-thread cancels** per multi-slot wait (settle cancelled worker 1's listener from worker 0); (c) the late-registration spec hung the pre-change code's `Eventloop.delay` arming from a foreign thread, wedging that loop until the harness timeout. All three were first observed with a **rig bug** (a `runOnWorker` nested inside another `runOnWorker`, deadlocking the loop) — fixed by never nesting, then re-observed for the right reasons against the reverted `WGroup`.
- Green: `WGroupTest` (4 plan specs + `test a second close after the wait settled is a no-op`), `DownstreamRegistryTest` (+ `test wait listener cancellation is owner thread confined`), `MultiWorkerServerTest`, `CrossSlotLsnTest`, `SocketInspectorTest`, `VeloUserDataInSocketTest`, `BlockingListTest` — `BUILD SUCCESSFUL`; `Field issues: 0` / `Method issues: 0`; `R1: 0` / `R2: 0`.
- Implementation: matches the plan's Revision 4 sketch — one `coordinatorLoop` resolution at the top of `cmdWait` (`Reactor.getCurrentReactorOrNull()`, falling back to `firstWrittenSlotLoop(targets)`, the renamed `timeoutEventloop`); coordinator-confined `settled`/`waiters`/`timers` (plain `boolean[]`, `ArrayList`, no `AtomicBoolean`/`CopyOnWriteArrayList`); ack/close listener callbacks only *hop* to the coordinator (`runOnCoordinator`); registration hands the handles back to the coordinator and an already-settled slot cancels them at once on its owner (no leak); every cancel dispatched via `SlotHub.post(slot, …, ctx -> handle.cancel(), "WGroup.cancelWaitListener")`; the timeout is armed on the coordinator only, guarded by `settled`. New `record SlotWaiter(short slot, Cancellable handle)`.
- **Deviation — `DownstreamRegistry` got a small test seam beyond the plan's javadoc-only change:** `foreignThreadCancelCount` (an `AtomicInteger` incremented by `countCancelIfForeignThread()` inside both `Cancellable` lambdas) plus `@TestOnly ackAndCloseListenerCount()` / `@TestOnly foreignThreadCancelCount()`. These are the evidence mechanisms for plan step 1(b) ("assert each per-slot listener's `cancel()` runs on its own worker"): the specs assert `foreignCancels == 0` after every settle path, so a future regression that cancels off-owner is *visible*, not silent. The new accessor is named `ackAndCloseListenerCount()` because an unrelated `waitListenerCount()` (`waitListeners`, the timeout-wait mechanism) already exists.
- **Deviation — no `WGroup.lastWaitSettleThreadId()` accessor was needed.** Plan step 1(a) suggested one for the immediate-settle case; the completion thread is observable through the public `AsyncReply.getFuture().whenComplete` in every path, because the immediate-settle runs inline on the coordinator before the future can be attached-then-resolved elsewhere.
- Test-shape notes: the client `WAIT` table's copy order is salted per JVM (`Map.copyOf`), so the null-reactor fallback coordinator (first written slot's loop) varies run to run — specs that need a deterministic coordinator run the wait **on worker 0 with its reactor current** (the production shape, as plan step 1(a) intended: `coordinatorLoop == currentLoop`), and the null-reactor fallback stays exercised by the timeout spec and the double-close spec, which drive `execute()` from a bare thread. `SlotHub.post` inlines on the owner thread, so post-settle ack listeners on the coordinator slot are removed synchronously; the double-close spec still covers the `settled` guards deterministically because `closeAll()` fires **both** the ack and the close listener of *each* registry — exactly one settle proceeds and every later hop hits a guard. The plan's step 1(b) spec name is hyphenated (`test a per-slot listener is cancelled on its own worker`) to match the file's style.
- JaCoCo (`io.velo.command.WGroup 128-245`): **0 not-covered lines** — coordinator resolution both branches (`:136`), settle/evaluate with both `settled` guards, registration hand-back incl. the already-settled cancel branch, post-based cancellation, guarded timeout arming. Two partial branches remain, both pre-existing shapes unchanged by this task: the `intersection == null ? Set.of() : intersection` null branch and the `isOwnedByCurrentThread() || loop == null` `loop == null` combos; the `continue` on a null registry in the targets-building loop is likewise pre-existing. `DownstreamRegistry`'s seam (`countCancelIfForeignThread` both branches, both `@TestOnly` accessors) is fully covered by the new registry spec.

### Task 14 — `feat: add the topology service and its immutable snapshot`

- Red observed: the new spec failed to compile with `unable to resolve class TopologyService` / `NodeView` (the plan's expected red); after the first implementation pass, `LocalPersistTest.test firstOneSlot is null when peer owns lower client slot range` went red because `updateClusterVersion`'s operator did not seed the builder from the **live** shard list — the old `saveMeta` always persisted `shards` as-is, and specs append shards directly between mutations (a `shards << peerShard` was silently dropped from `nodes.json`).
- Green: `TopologyServiceTest` (9 specs), `MultiShardTest`, `ShardTest`, `NodeTest`, `TmpForJsonTest`, `LocalPersistTest`, `MultiWorkerServerTest`, `ClusterxCommandTest`, `ManageCommandTest` — `BUILD SUCCESSFUL`; `Field issues: 0` / `Method issues: 0`; `R1: 0` / `R2: 0`. `MultiShardTest:195` (`saveThrew`) stays green, and the four `Shard`-identity assertions at `:25-27, :67` are unchanged (identity preserved because `syncFromWriter` installs the operator's live `Shard` instances).
- Implementation: `TopologyService` (single daemon `topology-writer`, canonical shards + epochs confined to it, `applyOnWriterThread` persist-before-publish with synchronous `IOException`, async `apply` returning `CompletableFuture<CommittedTopology>`, `seedCanonical` publish-without-persist, `close()`), `TopologySnapshot`/`ShardView`/`NodeView` records with the D19 helper surface, `TopologyBuilder` (null-return rejects a mutation without persisting or publishing). `MultiShard`: the four mutation methods lost `synchronized`, snapshot `shards` under a brief monitor before the writer wait, commit via a brief `syncFromWriter` after success, fan out (`initSlotsAgainAfterMultiShardLoadedOrChanged`) on the calling thread; `reset` rebuilds from scratch (`replaceShards(List.of())` + add-self); `updateClusterVersion` seeds the live list like `saveMeta` always did; `close()`/`syncSnapshotForTest()`/`getTopologyService()` added. `LocalPersist`: `initSlots` closes a prior `multiShard` before overwriting, `getTopologyService()`, `cleanUp`/`resetForTest` close before clearing. `MultiWorkerServer.onStop` shuts the service down before `cleanUpAsync().get(30s)`.
- **Deviation — close-site anchors re-derived:** the standalone `new MultiShard(...)` sites moved since the plan was written. Actual sites: `MultiShardTest` `:42, :75, :143, :201, :206` (as planned), `LocalPersistTest` `:314, :357, :395, :431, :494, :551` (plan cited `:314, :407, :445, :481, :544, :601`), `ClusterxCommandTest` `:1414` (plan `:2065`), `ManageCommandTest` `:1000` (plan `:1193`). Each enclosing spec's `cleanup:` got `multiShard?.close()` (plus `multiShard2?.close()` / `reloadedAfterReset?.close()` where those locals exist).
- **Deviation — extra specs beyond the plan's (a)-(d):** `test reset via the writer chain...` (covers `resetEpochs` and the reset chain, pins zero-epoch reload), `test the writer wrapper rethrows operator failures and interrupted waits`, `test a rejected operator persists and publishes nothing`, `test an interrupted seeding wait reports the interrupt`, and `test snapshot slot helpers on unsorted shard orders` (covers the `TopologySnapshot` min/max branch combos a fixed two-shard topology cannot reach). They pin two semantics worth recording: **interrupting a caller only fails that caller's wait — queued writer work still commits in order** (the interrupted seeder's task lands afterwards), and a rejecting operator leaves version, epochs and `nodes.json` untouched.
- JaCoCo (`TopologyServiceTest` run last): `TopologySnapshot` 26/26, `TopologyBuilder` 36/36, `NodeView` 9/9, `ShardView` 36/37 (one partial branch), `TopologyService` 65/77 — the 10 uncovered lines are defensive plumbing only: `close()`'s `shutdownNow`/interrupt branches (fire on a stuck or interrupted shutdown), `runOnWriterAndWait`'s `ExecutionException` unwrap (its task cannot throw today), and `applyOnWriterThread`'s `Error`-cause unwrap. `apply`'s persist/publish/syncFromWriter phases, the interrupt paths of both wrappers, the rejected-mutation branch and every snapshot/view accessor are covered.

### Task 15 — `perf: read the cluster topology from the snapshot on the request path`

- Red observed: (a) `test check cluster slot never blocks on the topology writer` — `elapsed` ≈ 300 ms against a 400 ms held `MultiShard` monitor (the old `mySelfShard()`/`getShardBySlot()` took the monitor); (b) `test check cluster slot answers from a one step stale snapshot` — the old code produced a **wrong `MOVED 12539 localhost:7379`** (a MOVED back to *itself*) when a topology flip landed between the once-per-request `mySelfShard()` and the per-key `getShardBySlot()`, because the shard *identity* comparison broke across publishes; (c) `test first last next one slot read from topology snapshot without blocking` — same ≈ 300 ms monitor wait on `firstToClientSlot()`/`lastToClientSlot()`/`nextToClientSlot()`.
- Green: `MultiWorkerServerTest` (+ 3 specs), `LocalPersistTest` (+ 1 spec), `TopologyServiceTest`, `MultiShardTest`, `AGroupTest`, `ClusterxCommandTest`, `ManageCommandTest`, `InfoCommandTest` — `BUILD SUCCESSFUL`; `Field issues: 0` / `Method issues: 0`; `R1: 0` / `R2: 0`.
- Implementation: `checkClusterSlot` reads `getTopologyService().current()` **once per request** (Checklist 10), resolves `slotToShard[toClientSlot]` + `snapshot.mySelf()` from that snapshot, compares **`shardIndex()`** on both moved checks (R4-N3), and answers `MOVED` from `movedToShard.masterHost()/masterPort()`; all three `CLUSTER_SLOT_NOT_SET` guards keep their meaning (no service, no my-self view, uncovered slot). All five `LocalPersist` readers (`localAssignedInnerSlots`, `isInnerSlotOwnedByMySelfShard`, `firstOneSlot`, `lastOneSlot`, `nextOneSlot`) now read `snapshot.mySelf().slotRanges()` / `snapshot.firstToClientSlot()` / `lastToClientSlot()` / `nextToClientSlot(...)` — no `MultiShard` monitor anywhere on these paths.
- **Deviation — more `syncSnapshotForTest()` call sites than the plan listed:** the plan anchored `MultiWorkerServerTest:1733, 1832` and `LocalPersistTest:136, 143`. In the current tree the direct-mutation specs needing the sync are: the first `check cluster slot` spec (3 sync points — one after each live-mutation block, because `handleRequest` itself reads the snapshot), `test cluster slot cross shards from non slot thread` (1), `LocalPersistTest.test multi slot` (2), plus two specs the plan did not list: `test isInnerSlotOwnedByMySelfShard` (after `multiSlotRange.list.clear()`) and `ClusterxCommandTest.test info` (after `addSingle(0, 16383)` — INFO's `firstOneSlot()` is snapshot-based now, so an unsynced range mutation changed its migration-state line). The `test info` anchor is the same drift noted for Task 17: the plan cites `:2065` / `:1193` anchors that no longer match the tree.
- Pinned semantics worth keeping: the globally-first client slot drives `firstOneSlot()` regardless of owner — in `test first last next one slot read from topology snapshot without blocking` the peer owns `0-8191`, so `firstOneSlot()` answers the locally initialized inner slot 0 while `lastOneSlot()`/`nextOneSlot()` answer inner slot 1 (the my-self range).
- JaCoCo: `MultiWorkerServer 376-426` **30/30 covered** (all three `CLUSTER_SLOT_NOT_SET` guards covered by the new degenerate-topology spec). `LocalPersist 459-495` all lines covered (3 partial branch combos, pre-existing shapes: `cluster enabled && multiShard == null`, `mySelf == null`). `LocalPersist 685-740` — Task 15's changed lines all covered; the two uncovered lines (`oneSlots == null` unit-test guard in `firstOneSlot`, the non-cluster bounds guard in `nextOneSlot`) are pre-existing guards unchanged by this task.

### Task 16 — `feat: add the transient migration state to the topology snapshot`

- Red observed: `unable to resolve class MigrationState.ShardMigration` on the new specs (the plan's expected compile red).
- Green: `TopologyServiceTest` (+ 2 specs, 11 total), `MultiShardTest`, `MultiWorkerServerTest`, `LocalPersistTest` — `BUILD SUCCESSFUL`; `Field issues: 0` / `Method issues: 0`; `R1: 0` / `R2: 0`.
- Implementation: `MigrationState` — an immutable record of per-shard `ShardMigration(shardIndex, importMigratingSlot, exportMigratingSlot, migratingToHost, migratingToPort)` entries (defaults from `Shard.NO_MIGRATING_SLOT`), with `shardMigration(int)` answering the default for never-migrated shards and `withShardMigration(...)` publishing a sorted immutable copy. `TopologySnapshot` carries the `migration` component; `TopologyService` holds a writer-confined `canonicalMigration` (starting `EMPTY`), `updateMigration(UnaryOperator<MigrationState>)` publishes a new snapshot on the writer thread **without touching `nodes.json`** (reusing the published shards/epochs, bumping the version), and `apply`/`seedCanonical` carry the current migration into every newly built snapshot — so `apply` stays the only persisting path and a persisted topology change never drops in-flight migration flags.
- The `:755-764` four-field read-modify-write is reproduced atomically: the operator reads `state.shardMigration(0)` and returns a full replacement, serialized on the writer; the spec pins that two racing RMWs (one with the plan's idempotent-retry skip shape) leave exactly one operator's full `(export, host, port)` triple, never a mix.
- The 37 migration-flag sites are **not** migrated here (Task 17 owns them); `Shard`'s plain `int` flags are untouched.
- JaCoCo: `TopologyService.updateMigration` fully covered (publish-only path, version bump, carry-over into a later `apply`); `MigrationState` 23/24 with one pre-existing ternary partial. The `ExecutionException` unwrap lines inside the covered `updateMigration` window belong to `runOnWriterAndWait`'s defensive catch (its task cannot throw today), already recorded in Task 14.

### Task 17 — `refactor: route the groovy topology mutations through the topology service`

- Red observed: (c) `test migrate from sets the import flag through update migration and writes no nodes json` — pre-migration the import flag landed only on the live `Shard` bean (written inside the `SlotHub` hand-off) and the published snapshot's migration state stayed default; (b)-shape `test setslot commits the metadata only after the local cutover` initially failed for the wrong reason (slot 100 is a skip-slot under the fixture's `slotNumber` — only margin slots are processed — so the command returned OK without mutating anything; re-anchored to slot 0). (a), (d) and (f) are racy stress pins: they passed pre-migration in this run (non-deterministic reds) and pin the post-migration serialization instead.
- Green: `ClusterxCommandTest` (32 specs), `ManageCommandTest` (11), `MultiShardTest`, `TopologyServiceTest`, `MultiWorkerServerTest`, `LocalPersistTest`, `InfoCommandTest` — `BUILD SUCCESSFUL`; `Field issues: 0` / `Method issues: 0`; `R1: 0` / `R2: 0`. `grep -c 'mySelfShard()|multiShard.shards'` returns **0** for both Groovy files — no live-`Shard` reader or writer remains, so no deviation under the plan's "record any reader that must keep the live Shard" clause was needed.
- Implementation: every persisting Groovy mutation now goes through `TopologyService.apply(UnaryOperator<TopologyBuilder>)` chained into an `AsyncReply` — `addslots`/`delslots`, `failover`, `flushslots`, `replicate`, `setnodeid` (the `:1099` private-list append is gone: the operator adds the fresh self shard on the writer), `saveconfig` (via new `MultiShard.saveMetaAsync()`), `reset` (unchanged `MultiShard.reset`, already writer-serialised), `setnodes` (the two `refreshAllShards` calls inside the RoleController callbacks became apply operators with the stale check on `builder.clusterCurrentEpoch()`), and `setslot`'s `mutateMetadata` (now `Closure<CompletableFuture<Reply>>`: the stale commit re-check reads the operator's canonical epoch, the range/flag mutation is serialized, `applyCutover` completes through the future). The transient flags go through `updateMigration`: `migrate` set/cancel, `migrateFrom` (inside the `SlotHub` hand-off, service hoisted out of the closure), `migrateFromAbort` (both the caller-thread and hand-off writes). All 14 `mySelfShard()` readers, all 12 live `.shards` reads (`nodes`, `replicas`, `shards`, `slots`, `info`, `migrate`, `myshardid`, `setslot`) and all epoch reads now use the snapshot; `setnodes` keeps `RoleController` **before** `apply` (topology unchanged when the role transition fails — its spec stays green) while `failover`/`replicate` chain it **after**. `TopologyBuilder` now carries the migration state (`migration()` / `setShardMigration(...)`), so an `apply` publishes the flags mutated in the same operator; the commit-time flag clears preserve the import flag.
- View support added (needed to keep replies byte-compatible off the live beans): `NodeView` carries the **computed** node id (mirrors `Node.nodeId()`, fixed id or host/port derived) and `nodeInfoPrefix()`; `ShardView` gained `masterNode()` and `clusterNodesSlotRangeList()`. The `:208-219` / `:812-825` / `:894-898` sync anchors were re-derived: the syncs landed in the specs that actually mutate live state in the current tree — `test addslots` (3), `test migrate` (3), `test migrate rejects when another migration is in progress` (1), `test migrate rejects a slot not owned` (2), `test myid and myshardid...` (3), `test replicas` (3), the four setslot failure-injection specs (1 each), `test setslot does not change local role...` (1), `test reset surfaces promote and flush errors cleanly` (4), `test clusterx command runs on two bound workers` (1), plus `test info` (1) and `ClusterxCommandTest.test isInnerSlotOwnedByMySelfShard`'s sibling in `LocalPersistTest` from Task 15. The plan's migration-flag spec-line list (`:380...:1166`) was re-derived the same way: `test info`'s six flag writes/reads and the migrate specs' flag reads now go through `updateMigration(...)` / `current().migration()` with `awaitTrue` on the fire-and-forget publishes; the ~15 synchronous `OK` assertions unwrap via a shared `awaitClusterxReply(CommandResult)` helper (typed `CommandResult` — the R4-N5 trap: `AsyncReply` is not a `Reply`).
- One checker-driven fix: the new specs read `nodes.json` via the literal file name instead of the package-private `MultiShard.metaFileName` (cross-package field access).

### Task 18 — `fix: run the slot reinitialisation on each slot owner`

- Red observed: `initSlotsAgainAfterMultiShardLoadedOrChangedAsync` / `applyFirstSlotDynConfig` did not exist (`MissingMethodException` on the new specs — the plan's expected red); the init-time sync-path spec (e) passed before and after, as the plan predicted.
- Green: `LocalPersistTest` (+ 3 specs), `TopologyServiceTest`, `MultiShardTest`, `ClusterxCommandTest`, `FGroupTest`, `MultiWorkerServerTest`, `OneSlotTest`, `SlotHubTest` — `BUILD SUCCESSFUL`; `Field issues: 0` / `Method issues: 0`; `R1: 0` / `R2: 0`.
- Implementation per D20 / R4-N2 / R4-N13: `initSlotsAgainAfterMultiShardLoadedOrChangedAsync()` resolves `firstOneSlot()` **once, lock-free from the published snapshot, on the calling thread** before fanning out via `SlotHub.invokeAllFuture(slots, ShardServices.unbound(), ...)` — each owner clears its own metrics and, when it owns `firstSlot`, applies the first-slot dyn config (`ShardFn.apply` declares `throws Exception`, so `DynConfig.update`'s `IOException` propagates as a failed future). Empty `initializedSlotNumbers()` short-circuits to `completedFuture(null)` (first provably null); a null first with non-empty slots uses the `NO_FIRST_SLOT` sentinel, preserving the old skip behaviour (D23 / Q6(a)). `applyFirstSlotDynConfig(@Nullable OneSlot)` is package-private, null-tolerant, and keeps `throws IOException`; the synchronous init-time path (`LocalPersist.initSlots`, no bound loops) keeps `throws IOException` and delegates to the same helper. `TopologyService.applyOnWriter` chains `initSlotsAgainAfterMultiShardLoadedOrChangedAsync()` right after snapshot publication; `MultiShard`'s four mutation methods dropped their direct fan-out (the `initSlotsAgainOnCallingThread` helper is deleted); `ClusterxCommand.ensureLocalShardSlotsInitialized` uses the async path.
- JaCoCo (`LocalPersist 536-590`): **23/23 covered** — the fan-out body, the empty-slots short-circuit, the `NO_FIRST_SLOT` skip, and `applyFirstSlotDynConfig`'s dyn-config loop (covered by writing a real `type_zset_max_size` item through the fan-out and reading it back on the first slot). The rg gate shows `firstOneSlot()` only on the init-time path and once before the fan-out — never inside a `SlotHub` lambda.

## Validation status (final, 2026-12-16)

### Task 20 — final regression, static checks, doc sync

- **Regression set:** all 53 enumerated test classes green — `BUILD SUCCESSFUL in 4m 23s`, 0 failures, 0 errors.
- **Static checks:** `Field issues: 0` / `Method issues: 0` (exit 0); `R1: 0` / `R2: 0` / `poisoned methods: 0` / `non-converged methods: 0` (exit 0). Gate rg 1: `updateLastSetLsn` **gone**; `clearLastLsnBySlot` reachable only from the net-worker side (`MultiWorkerServer.clearWaitTableIfWait` → `VeloUserDataInSocket`); `getLastLsnBySlot` still read by `WGroup.java:100` (D21 — the plan cited `:96`, shifted by Task 12's javadoc edits); `applyWriteAttributionOnNetWorker` present (`SocketInspector`, called from `BGroup`/`BlockingList`/`MGroup`). Gate rg 2: `\.lastLsnBySlot` returns **zero hits** — the two reflection assertions the plan expected to see (`VeloUserDataInSocketTest`, `DownstreamRegistryTest`) name the field as a string literal (`getDeclaredField('lastLsnBySlot')`), which the dotted pattern never matched; zero is the clean result, same finding as Task 11. Gate rg 3: `ShardStorage.(set|setCv|setNumber|putToOneSlot|remove|removeDelay)(` = **39** (35 + the 4 `setCv`/`setNumber` sites), exactly as expected.
- **Doc sync** (`doc/design/11_multithreading_design.md`, 338 → 353 lines): the two pattern bullets added after the `:195-200` list (naming `TopologyService`/`TopologySnapshot` as pattern 2 and the net-worker-owned `WAIT` table as pattern 1); `:263-264` amended to "has to be fully applied by the net worker before `wait` runs" with the net-worker-ownership sentence appended to `### Pipeline Barriers`; the two new invariants added to `## Invariants For New Multithreaded Code` (persist-before-publish on one `topology-writer`; one coordinator thread for the multi-slot `WAIT` intersection with owner-thread listener cancellation). Verification gate: all three rg checks return hits (`topology-writer|TopologySnapshot|TopologyService` at `:203, :338-339`; net-worker ownership at `:273-274`; coordinator thread at `:274, :341`) and `wc -l` = 353 > 338.

### Per-task commit hashes

| Task | Commit | Task | Commit |
|---|---|---|---|
| 1 `449e30ff` | guard the two unguarded shard storage entry points | 10 `c86716c7` | return the binlog lsn from shard storage |
| 2 `1dfcbd8c` | require the training services only where used | 11 `0e24a4ed` | apply the write attributions on the net worker |
| 3 `d7d73e8a` | record shard storage slot mismatches | 12 `e6d3efc4` | hand the wait write table clear to the net worker |
| 4 `3a3cf69a` | drop the dead base command storage leftovers | 13 `7d0cca43` | evaluate the multi slot wait intersection on one coordinator thread |
| 4b `f1bb00ec` | drop the duplicate import / orphaned javadoc / double services snapshot | 14 `a694dd51` | add the topology service and its immutable snapshot |
| 5 `d6463e6c` | fail the capture check closed on an unmodelled opcode | 15 `12fc1d74` | read the cluster topology from the snapshot on the request path |
| 6 `2abcd823` | report unresolved method call receivers | 16 `b964e41d` | add the transient migration state to the topology snapshot |
| 7 `1f540842` | pin the slot hub hand off counter monotonicity | 17 `ed3ecc80` | route the groovy topology mutations through the topology service |
| 8 `e190d864` | record the single slot set/get measurement + budget ruling | 18 `87dfa2ee` | run the slot reinitialisation on each slot owner |
| 9 | **deleted** (D14) | 20 | this commit (doc sync + plan + final validation) |

Side commits: `3bc0e874` (OneSlot test-only removal), `5c857551` (OneSlotTest coverage), `7fea64ca` (Closure typing).

### Rulings and deviations (summary; details in the per-task entries above)

- **D1** — Phase 2b is a separate plan (recorded at plan review). **D11 / D12** — recorded in the Task 5 / Task 6 entries of the earlier validation sections. **D14** — the `get` p50 deviation (+6.25%, 84/85/85 ns vs 80 ns baseline) is accepted; Task 9 deleted; measurement recorded at `e190d864`.
- **D16 (design deviation, required):** `ShardStorage.remove` returns `RemoveResult`, not design `:479`'s primitive `long` — the caller needs both the removed flag and the LSN, and `Object` boxing would allocate on the write path.
- **D21 (design deviation, required):** `WGroup` **reads the live `lastLsnBySlot` table** (design `:186`'s request-attached snapshot is not implemented) — the net worker owns writes and clears; the slot worker that settles a `WAIT` only reads. The doc's Pipeline Barriers paragraph was amended accordingly.
- **D23 / Q6(a) (provisional ruling, implemented):** when `firstOneSlot()` is null the first-slot dyn config is skipped (no target slot named); `applyFirstSlotDynConfig(null)` is a safe no-op.
- D17 / D18 / D19 / D20 / D22 / D24 / D25 / D26 are implemented as written in the Revision 4 plan text and recorded in their per-task entries (request-carried write table, net-worker attribution helper, snapshot `mySelf` component, invokeAllFuture fan-out shape, slot-owner-confined clears, synchronous deadlock-free delegation, `setnodes` role ordering, auto-closeable lifecycle).
