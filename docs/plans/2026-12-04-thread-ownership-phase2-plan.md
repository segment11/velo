# Thread-Ownership Phase 2 Implementation Plan (Message-Only Hand-off: SlotHub, ShardContext, ShardStorage)

Date: 2026-12-04
Status: **Approved for execution** (revision 6 — Round 6's conditional approval `approvable after R6-N1, R6-N2` discharged 2026-12-06)
Source: `docs/plans/2026-12-02-thread-ownership-model-design.md` — approved design; Phase 2 row of Revision 1 item 11 (`:456`), plus Revision 1 items 1/6/7/8/9 and Revision 2 items 1/2
Related: `docs/plans/2026-12-02-thread-ownership-model-design.md`, `docs/plans/2026-12-03-thread-ownership-phase1-plan.md`, `doc/design/11_multithreading_design.md`, `doc/skills/velo-design-plan/SKILL.md`, `doc/skills/velo-design-plan/templates/plan.md`, `doc/skills/velo-design-plan/templates/review-round.md`, `AGENTS.md`, `scripts/test_field_access_check.sh`, `src/main/java/io/velo/tools/TestFieldAccessCheck.java`, `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy`, `src/test/groovy/io/velo/OwnershipViolationTest.groovy`
Reviewed commit: `3b918f16` (Phase 1 merged)

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Replace every closure-based cross-shard hand-off (`OneSlot.asyncCall` / `asyncRun` / `asyncExecute`, `LocalPersist.doSthInSlots`) with a message-only `SlotHub` that hands the target worker's services to the target thread as a `ShardContext` **parameter**, so that no hand-off lambda captures a `BaseCommand` instance; then delete the old helpers. Removing the worker-owned service fields from `BaseCommand` / `RequestHandler` is **deferred** (D7).

**Architecture:** `SlotHub` is the single cross-shard primitive. `SlotHub.invoke` / `invokeAll` return an ActiveJ `Promise` confined to the caller's reactor (`Promise.ofFuture(eventloop.submit(...))`, never a raw `CompletableFuture`); `invokeFuture` / `invokeAllFuture` exist for off-reactor callers. The function handed to `SlotHub` is a `ShardFn<T>` receiving a `ShardContext` record; it may read effectively-final locals, statics and an immutable `ShardServices` snapshot, but must not capture a `BaseCommand` instance. Every `SlotHub` entry point takes an explicit `ShardServices fallback` parameter (D12) so a slot with no bound `RequestHandler` — the shape of essentially the whole existing spec family — still resolves a context. **Revision 3 addition:** the origin-side, non-worker-owned storage options (`bypass`, `isXGroup`, `big`, `socket`) travel as an immutable `ShardOpts` record that every migrated lambda hoists into a final local and every helper `ShardContext` overload takes as a parameter (**D13**); and every `BaseCommand`-taking static overload that survives Phase 2 becomes a **thin delegate** to its `ShardContext` twin via a new public `BaseCommand.shardContext(short slot)` factory, so no retained overload keeps a hand-off of its own (R3-N1). `ShardStorage` holds today's `BaseCommand` storage bodies **whole** as functions of a `ShardContext` + `ShardOpts`; `BaseCommand`'s methods become thin wrappers that build a `ShardContext` and delegate, with the `byPassGetSet` path obtaining a context **without** touching `localPersist.oneSlot(...)`. Migration proceeds **old-helpers-delegate-first** (design `:169`): `OneSlot.asyncCall/asyncRun/asyncExecute` and `LocalPersist.doSthInSlots` are annotated `@Deprecated` in Task 3 **without any behaviour change** and deleted in Task 12, so every commit compiles and every command group migrates in its own commit. Enforcement is a **two-rule capture check** — `R1` (no `BaseCommand` capture inside a hand-off lambda) and `R2` (no call to a deprecated hand-off helper) — implemented as a `src/main/java/io/velo/tools/` tool that reads **bytecode** for Java with the shaded `groovyjarjarasm.asm` **core + `tree`** packages (argument attribution is a hand-rolled **worklist dataflow over basic blocks** on `tree`; `tree.analysis` is **not** in the Groovy jar — see D4) and **source AST** for `dyn/src` Groovy, driven by a Spock ratchet spec so that every migration task has a deterministic red.

**"Do not change" boundary (from code facts):** slot hashing; the net/slot worker split and `isReuseNetWorkerEventloop` (`MultiWorkerServer.java:611-633`); `OneSlot` data structures, WAL, key buckets, chunk segments, binlog and their on-disk formats; `AsyncReply`'s `CompletableFuture` bridging (`src/main/java/io/velo/reply/AsyncReply.java:20-21`); the wire protocol and Redis command semantics; `dyn/` Groovy class loading (`CachedGroovyClassLoader`, `RefreshLoader`); and `IndexHandler`'s own owner guard (**D6 ruled (a)**: left as is). No lock, `synchronized`, or new `volatile` field is added to `SnowFlake`, `TrainSampleJob`, `CompressStats` or any `OneSlot` hot path. `ShardOwner` / `OwnershipViolationException` (Phase 1) are not modified. `ShardStorage` keeps calling `SocketInspector.updateLastSetLsn` exactly as `BaseCommand` does today — it does **not** return a binlog LSN and does **not** introduce `WriteAttribution` (design Revision 1 item 9's Phase-2 sketch is superseded here; attribution is Phase 3).

**Tech Stack:** Java 21, Groovy 5.1.3 / Spock 2.4, Gradle 8.14, JaCoCo 0.8.12 (HTML only; `scripts/jacoco_cover.py`), ASM via the **shaded** `groovyjarjarasm.asm` **core + `tree`** packages only (`groovyjarjarasm.asm.tree.analysis` does **not** exist in `groovy-5.1.3.jar` — see D4 and R2-N1), Groovy AST via `org.codehaus.groovy.ast` (already used by `TestFieldAccessCheck`).

> **ASM availability, measured (Round 2, re-verified in Revision 2).** `unzip -l build/libs/lib/groovy-5.1.3.jar | rg -c 'groovyjarjarasm/asm/tree/analysis/'` → **0**; `... 'groovyjarjarasm/asm/tree/'` → **39**. `src/main/java/io/velo/tools/TestFieldAccessCheck.java:25-30` imports only `groovyjarjarasm.asm.{ClassReader, ClassVisitor, FieldVisitor, MethodVisitor, Opcodes, Type}` — no `tree`, no `analysis`. `scripts/test_field_access_check.sh` puts only `build/classes/java/main` plus the Groovy jar on the classpath. The unshaded `asm-9.4` / `asm-tree-9.4` / `asm-analysis-9.2` in `build/libs/lib` come from `copyDependencies` (`build.gradle:264-266`), are not on the script's `-cp`, and **cannot read this repo's classes**: `build/classes/java/main` is class-file major **65** and ASM 9.2 / 9.4 throw `Unsupported class file major version 65` (ASM ≥ 9.5 is required). The shaded `ClassReader` reads major 65 fine. A shaded `ClassReader` cannot be mixed with an unshaded `Analyzer` (different packages). **Decision: option (A) — hand-roll argument attribution on the shaded `groovyjarjarasm.asm.tree`, no new dependency.** Option (B) is recorded in D4 as the alternative needing a human ruling.

---

## Scope

### In scope

- `ShardContext`, `ShardFn`, `ShardServices`, `ShardOpts`, `SlotHub` (new types) and `ShardStorage` (extracted from `BaseCommand`).
- The **87** four-helper hand-off sites in `src/main` + `dyn/src` enumerated in the Hand-off Site Inventory (`IndexHandlerPool:134` is a fifth, different mechanism — D6).
- The **retained `BaseCommand`-taking static overloads** (`LGroup.getRedisList` / `saveRedisList`, `SGroup.getRedisSet` / `saveRedisSet`, `ZGroup.getRedisZSet` / `getRedisZSetOrSet` / `saveRedisZSet`, `BlockingList.setReplyIfBlockingListExist`, `BlockingZSet.onZSetSaved` / `completeIfZSetNotEmpty`, the three `BGroup` wake-up helpers) becoming thin delegates to their `ShardContext` twins — they are **not** hand-off sites, but one of them (`BlockingZSet.onZSetSaved`) **contains** a hand-off, so this is what lets `R2` reach 0 (R3-N1, D13).
- The capture check (`R1` + `R2`) and its deliberately-capturing fixtures (one Java, one Groovy).
- Deprecation, then deletion, of `OneSlot.asyncCall` / `asyncRun` / `asyncExecute` and `LocalPersist.doSthInSlots`.
- Conversion of each migrated command group's existing suite to run on at least 2 bound workers through `MultiWorkerTestHarness` (design `:456`, added by the D1 ruling) — **subject to D3**.

### Out of scope (explicit)

- `TopologyService`, `MigrationState`, `WriteAttribution`, the `wait` pipeline barrier, per-slot `WAIT`, and removal of `lastSetSeq` / `lastSetLsn` / `lastSetSlot` — design Phase 3.
- **Index workers:** `KeyAnalysisHandler`'s nine `eventloop.submit` / `eventloop.execute` sites (`src/main/java/io/velo/persist/index/KeyAnalysisHandler.java:171,194,225,258,312,345,381,432,496`), `IndexHandlerPool.java:117,143`, and `IndexHandler` itself (`doc/design/11_multithreading_design.md:142-147`).
- **Other `eventloop.execute` / `submit` hand-offs that are not slot-to-slot:** `MultiWorkerServer.getByteBufPromiseByOtherEventloop` (`:681`, the net-to-slot hop); `MultiWorkerServer.onStop`'s `slotWorkerEventloop.execute` (`:1293`) / `netWorkerEventloop.execute` (`:1308`) / `primaryEventloop.execute` (`:1315`); `SocketInspector.java:797` (net-worker callback marshalling); `BaseCommand.java:1495-1503` (`runOnSocketReactor`, the slot-worker-to-net-worker hop used by `ClusterxCommand.groovy:1022`); `WGroup.java:186` (`loop.execute(register)` in the `WAIT` fan-out); `repl/v2/LocalPersistSlotRoleOperations.java:87`; `OneSlot.java:1676` and `OneSlot.java:766-779` (`delayRun`); `task/TaskRunnable.java:145`; `task/PrimaryTaskRunnable.java:67`; `reply/AsyncReply.java:157`; **`CGroup.java:558`** (`CLIENT KILL`'s `s.getReactor().submit(() -> s.close() ...)`, a slot-worker-to-socket-reactor hand-off whose lambda captures only locals — added in Revision 2 from the Round 2 blind-spot sweep).
- **Same-thread timers, for completeness:** `WGroup.java:193`, `XGroup.java:230` (`loop.delay`), the six `reactor.delay` sites in `BGroup` (`:1349-2055`) and `RGroup.java:960` — not hand-offs.
- **Socket-close hops that capture only the socket / locals (added in Revision 3, R3-N15 c):** `SocketInspector.java:1040` (`socket.getReactor().submit(socket::close)`), `MultiWorkerServer.java:519` (`handleQuit`'s `((TcpSocket) socket).getReactor().submit(socket::close)`), `MultiWorkerServer.java:1268-1271` (`onStop`'s `socket.getReactor().submit(() -> { socket.close(); ... })`) — all net-worker / launcher to socket-reactor hops, none of them slot-to-slot.
- **`BlockingList.removeBySocket` / `BlockingZSet.removeBySocket` fan-outs:** `BlockingList.java:655` and `BlockingZSet.java:438` dispatch `eventloop.execute(...)` over every slot-worker loop from a **net worker**. They mutate `inner.blockingListPromisesByKey` and `allWaiters` and are named in the Phase 1 validation status as deliberately unchecked sites. Migrating them is a separate concern; this plan records them as a known residual and does not touch them.
- `src/main/java/io/velo/perf/E2ePerfTestMultiNetWorkerServer.java:281,306` and `src/jmh/java/io/velo/jmh/BenchmarkLocalPersistPut.java:183`, `BenchmarkLocalPersistGet.java:185,233` — perf / benchmark harnesses.
- Any new test or implementation dependency. `build.gradle:154-155` stays the whole test dependency set (`jol-core`, `spock-core 2.4-groovy-5.0`); the capture check runs on the shaded `groovyjarjarasm.asm` core + `tree` packages and the Groovy AST, both already present transitively. **This holds only because Revision 2 chose D4 option (A);** option (B) would add `org.ow2.asm:asm-tree` + `asm-analysis` ≥ 9.5 and would also make `copyDependencies` (`build.gradle:264-266`) ship them in the production jar.
- Bug 97.2 / 97.3 (cluster topology) — deferred to design Phase 3 (`docs/plans/2026-12-03-thread-ownership-phase1-plan.md:66`).

### Already landed — not in this plan (Phase 1, merged as `3b918f16`)

| Delivered | Where |
|---|---|
| `ShardOwner` + `OwnershipViolationException` | `src/main/java/io/velo/ShardOwner.java`, `src/main/java/io/velo/OwnershipViolationException.java` |
| `OneSlot` ownership guard (`checkOwner`), `owner()` / `setOwner` | `src/main/java/io/velo/persist/OneSlot.java:1599-1605` (`checkOwner`), `:2165` (`setOwner`), `:2172` (`owner()`), `:664-667` (`isOwnedByCurrentThread`) |
| Slot-worker index resolution is **owner-only** (`Dict` x5, `SocketInspector` x2); legacy scan deleted | `src/main/java/io/velo/Dict.java`, `src/main/java/io/velo/SocketInspector.java` |
| `SnowFlake` / `TrainSampleJob` / `CompressStats` owner-checked; `BlockingList.Inner` / `BlockingZSet.Inner` self-check | Phase 1 Tasks 6-9 |
| `LocalPersist.initSlotRuntimeBindings(Eventloop[], RequestHandler[], ShardOwner[])` is the only entry point | `src/main/java/io/velo/persist/LocalPersist.java:261-270` |
| Net-worker index resolved by loop identity; `netWorkerThreadIds` deleted | `src/main/java/io/velo/SocketInspector.java` (`netWorkerIndex()`) |
| `MultiWorkerTestHarness` + `OwnershipViolationTest` (8 specs) | `src/test/groovy/io/velo/` |
| Groovy compile worker heap raised to 4g — **no init script needed** | `build.gradle:62-64` |

---

## Current Behavior

- Cross-shard work is handed to the target slot worker as an **arbitrary lambda**. Four entry points exist: `OneSlot.asyncCall(SupplierEx<T>)` (`OneSlot.java:734-756`), `OneSlot.asyncRun(RunnableEx)` (`:675-706`), `OneSlot.asyncExecute(Runnable)` (`:713-724`, fire-and-forget, `void`) and `LocalPersist.doSthInSlots(Function<OneSlot,R>, Function<ArrayList<R>,Reply>)` (`LocalPersist.java:291-317`). Each branches on `isOwnedByCurrentThread()` (`:664-667`), then `Promise.ofFuture(slotWorkerEventloop.submit(...))` when on a reactor, then a non-reactor `SettablePromise` fallback (`:696-705`, `:747-755`).
- The lambda may capture anything. **62 of the 77 Java four-helper sites capture a `BaseCommand` instance** — either `this` of the enclosing command group, or a second `BaseCommand` created by `BaseCommand.from(...)` or passed as a `baseCommand` parameter. `BaseCommand.from(...)` (`BaseCommand.java:378-400`) copies `requestHandler`, `compressStats`, `trainSampleListMaxSize`, `snowFlake`, `trainSampleJob`, `sampleToTrainList`, so a captured command object carries the **origin** worker's services onto the **target** worker thread.
- The services are then re-resolved per call site inside `BaseCommand.set` (`BaseCommand.java:1187-1195`): `workerHandlerForSlot(slot)` (`:426-432`) then `oneSlot.getRequestHandler()`, producing `activeSnowFlake` / `activeCompressStats` / `activeTrainSampleJob` / `activeSampleToTrainList` / `activeTrainSampleListMaxSize`, each with an **origin-instance fallback** when the target slot's handler is null.
- 20 hand-off sites are fire-and-forget `asyncExecute`: the inline branch **rethrows** as `RuntimeException` on the caller thread (`OneSlot.java:714-720`), the submit branch does not. Several are client-visible writes that settle the request's `AsyncReply` from a foreign worker (`RGroup.java:819/833/846/1020/1034/1057`, `CGroup.java:681`, `BlockingList.java:477/523`, `BlockingZSet.java:384`, `BGroup.java:1492/1758/2232`, `MGroup.java:738`).
- `BaseCommand`'s storage bodies read far more than the five worker-owned services: `bigStringNoMemoryCopy` (`:1197`), `dictMap` (`:1283`), `localPersist` (`:1198`, `:1353`, `:1361`), `byPassGetSet` (`:1243`, `:1360`), `isXGroup` (`getCv`, `:941`), and `socket` (via `updateLastSetLsnIfPresent`, `:1392-1397` → `SocketInspector.updateLastSetLsn`). `byPassGetSet` short-circuits **before** any `OneSlot` access (`putToOneSlot`, `:1379-1383`).
- **Every cross-slot lambda reaches storage through the `BaseCommand` wrappers, so it inherits the origin's `byPassGetSet` / `isXGroup` / `bigStringNoMemoryCopy` / `socket`.** `getCv` branches on `byPassGetSet != null` at `BaseCommand.java:838-839`; `getValueBytesByCv` branches on `byPassGetSet == null` at `:978` and `:984`. Twelve test files set **both** `byPassGetSet` and `crossRequestWorker = true` (`SGroupTest`, `DGroupTest`, `BGroupTest`, `PGroupTest`, `MGroupTest`, `CGroupTest`, `GGroupTest`, `EGroupTest`, `RGroupTest`, `ZGroupPart2Test`, `LGroupTest`, `ZGroupTest`) — e.g. `SGroupTest.groovy:1734-1747` (`crossSGroup.byPassGetSet = dstStore; crossSGroup.crossRequestWorker = true; 'sdiffstore dst src1 src2'` → `IntegerReply 1`). A `ShardContext` built by `SlotHub` holds the **real** target slot, so a migrated helper that receives no `bypass` reads and writes `OneSlot` instead of the in-memory store and those specs break (R3-N2).
- **Four `BaseCommand`-taking static overloads have callers that no migration task touches**, so they survive Phase 2: `RGroup.java:618` (`LGroup.saveRedisList`), `:623` (`SGroup.saveRedisSet`), `:628` (`ZGroup.saveRedisZSet`) inside `RESTORE`'s `RDBCallback`, and `BGroup.java:2290` (`ZGroup.saveRedisZSet`) inside the `@VisibleForTesting static` `completeIfZSetNotEmpty(..., BaseCommand, DictMap, one)` at `:2251` that `BGroupTest` calls from 11 sites. `BlockingZSet.onZSetSaved(SlotWithKeyHash, BaseCommand, DictMap)` (`:361`) — reached from `ZGroup.java:747` — **contains its own hand-off** at `:384`, so `R2` cannot reach 0 while that overload keeps a body of its own (R3-N1).
- Nothing in CI rejects a capturing lambda, and nothing asserts that a migrated command group still works on at least 2 bound workers: `MultiWorkerTestHarness` is used by exactly one spec (`OwnershipViolationTest`, 8 methods).

## Target Behavior

- One primitive: `SlotHub.invoke(slot, fallback, ctx -> ...)`, `SlotHub.invokeAll(slots, fallback, ctx -> ...)`, `SlotHub.post(slot, fallback, ctx -> ..., what)`, plus `invokeFuture` / `invokeAllFuture` for off-reactor callers.
- A hand-off function receives a `ShardContext` **parameter** carrying the target worker's `OneSlot`, `ShardOwner` and five services. It captures no `BaseCommand` instance; it may capture an immutable `ShardServices` snapshot (D12) and an immutable `ShardOpts` record (D13).
- `ShardStorage` owns the storage bodies; every entry point starts with a null-tolerant `ctx.owner()` check. The origin's `bypass` / `isXGroup` / `big` / `socket` reach every storage body and every helper `ShardContext` overload through `ShardOpts`, so the byPass + cross-slot spec family keeps reading and writing the in-memory store (R3-N2).
- Every `BaseCommand`-taking static overload that survives Phase 2 is a **thin delegate** to its `ShardContext` twin, built through the new public `BaseCommand.shardContext(short slot)` factory — **one body per helper**, and no retained overload keeps a hand-off of its own (R3-N1, D13).
- `scripts/slot_hub_capture_check.sh` reports **0** `R1` violations and **0** `R2` violations; the deliberately capturing fixtures are rejected.
- No `asyncCall` / `asyncRun` / `asyncExecute` / `doSthInSlots` call remains in `src/main` or `dyn/src` (Task 12).
- Each migrated command group's existing suite runs on at least 2 bound workers through `MultiWorkerTestHarness` (D3).

---

## Hand-off Site Inventory

**Correction to the design's "87".** The design's count of **87** (`:171`, `:246`, `:257`) is the number of non-declaration hand-off sites at the design's reviewed commit `3b3f7466` **including** `IndexHandlerPool:134`. At `3b918f16` (HEAD) the four-helper surface is **87** and the total including `IndexHandlerPool:134` is **88**. The per-file difference between the two commits is `MyRDBVisitorEventListener`: **9 sites became 10**, because the Bug 97.1 fix chain (`81cc42b9`, `7ec164fc`, `3a00b5f7`, `c5b741f0`) converted its 7 fire-and-forget `asyncExecute` sites into promise-collecting `asyncRun` sites and added one.

Reproduce with the **call-shaped** pattern (the `\s*\(` suffix is what excludes the 9 javadoc / comment mentions — `OneSlot.java:660`, `DictMap.java:186`, `KGroup.java:153`, `MGroup.java:735`, `PGroup.java:634`, `PGroup.java:636`, `SGroup.java:2199`, `ZGroup.java:2881`, `ZGroup.java:2883`):

```text
$ rg -n '\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*\(' src/main dyn/src | wc -l                       # 93
$ rg -n '\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*\(' src/main dyn/src --glob '!**/persist/index/**' | wc -l   # 91
# 93 = 5 declarations + 88 call sites (87 four-helper + 1 IndexHandler.asyncRun)
# 91 = 4 declarations + 87 four-helper call sites
```

### Declarations (5 — not migrated; deleted in Task 12 except `IndexHandler.asyncRun`)

| Declaration | Anchor |
|---|---|
| `OneSlot.asyncRun(RunnableEx)` | `src/main/java/io/velo/persist/OneSlot.java:675` |
| `OneSlot.asyncExecute(Runnable)` | `src/main/java/io/velo/persist/OneSlot.java:713` |
| `OneSlot.asyncCall(SupplierEx<T>)` | `src/main/java/io/velo/persist/OneSlot.java:734` |
| `LocalPersist.doSthInSlots(Function, Function)` | `src/main/java/io/velo/persist/LocalPersist.java:291` |
| `IndexHandler.asyncRun(RunnableEx)` — **a different mechanism**, see D6 | `src/main/java/io/velo/persist/index/IndexHandler.java:37` |

### Totals at `3b918f16`

| Helper | Java (`src/main`) | Groovy (`dyn/src`) | Total |
|---|---|---|---|
| `OneSlot.asyncCall` | 29 | 2 | **31** |
| `OneSlot.asyncRun` | 23 | 5 | **28** |
| `OneSlot.asyncExecute` | 20 | 0 | **20** |
| `LocalPersist.doSthInSlots` | 5 | 3 | **8** |
| **`R2` baseline — the four helpers** | **77** | **10** | **87** |
| `IndexHandler.asyncRun` (D6, not in `R2`) | 1 | 0 | 1 |
| **All non-declaration hand-off sites** | **78** | **10** | **88** |

### Capture classes

- **C0** — captures no `BaseCommand` instance and calls no `BaseCommand` storage helper; only effectively-final locals, statics, and the `OneSlot` receiver. Mechanically trivial.
- **C1** — captures a `BaseCommand` instance (`this`, a `from(...)` copy, or a `baseCommand` parameter) but reaches no `BaseCommand` storage helper.
- **C2** — captures a `BaseCommand` instance **and** reaches a storage helper (`set`, `setCv`, `get`, `getCv`, `getValueBytesByCv`, `remove`, `removeDelay`, `exists`, `putToOneSlot`) or a static `save*` / `get*` helper whose signature takes `BaseCommand`.
- **C3** — additionally captures a mutable object written from more than one worker (`AsyncReply`, a `BlockingList.PromiseWithLeftOrRightAndCreatedTime`, a `BlockingZSet.PromiseWithMinOrMaxAndCreatedTime`) or an object produced on one worker and mutated on another (`CompressedValue`, `RedisList`, `RedisHashKeys`, `RedisZSet`).
- **C4** — fire-and-forget `asyncExecute`: a failure on the target worker is currently unobservable (except on the inline path, which rethrows).

`R1` in the last column marks a capture-check violation under the **corrected** rule (see TDD strategy): a non-static `LambdaMetafactory` impl handle on a class that is a `BaseCommand` subtype **or** declares a `BaseCommand`-typed field, or a captured dynamic argument whose type is a `BaseCommand` subtype.

### Per-site inventory

| File | Line | Helper | Command / caller | Class | R1 | Task |
|---|---|---|---|---|---|---|
| `command/AGroup.java` | 513 | asyncCall | `ACL DELUSER/LOAD/SAVE/SETUSER` then `appendAclUpdateBinlog` | C0 | – | 6 |
| `command/BGroup.java` | 724 | asyncCall | `BITOP` then `readBitopSourceValues` | C2 | yes | 7 |
| | 755 | asyncCall | `BITOP` then `storeBitopResult` (`set` / `remove`), nested in `whenComplete` | C2+C3 | yes | 8 |
| | 1412 | asyncCall | `BLPOP`/`BRPOP` then `popOtherKeyAsync` (passes `this`, `dictMap`) | C2 | yes | 9 |
| | 1461 | asyncExecute | `BLPOP`/`BLMPOP` then `addBlockingWaiter` | C0+C3+C4 | – | 6 |
| | 1474 | asyncExecute | `BLPOP`/`BLMPOP` timeout then `removeBlockingWaiter` (from `reactor.delay`) | C0+C3+C4 | – | 6 |
| | 1492 | asyncExecute | `BLPOP` then `recheckBlockingList` (passes `this`, `dictMap`) | C2+C3+C4 | yes | 9 |
| | 1699 | asyncCall | `BLMPOP` then `popOtherKeyMpopAsync` | C2 | yes | 9 |
| | 1758 | asyncExecute | `BLMPOP` then `recheckBlockingListMpop` | C2+C3+C4 | yes | 9 |
| | 2097 | asyncCall | `BZPOPMIN`/`BZPOPMAX` then `popOtherKeyZAsync` | C2 | yes | 9 |
| | 2126 | asyncCall | `BZMPOP` then `popOtherKeyZMpopAsync` | C2 | yes | 9 |
| | 2215 | asyncExecute | `BZPOP*`/`BZMPOP` then `addZSetBlockingWaiter` | C0+C3+C4 | – | 6 |
| | 2232 | asyncExecute | `BZPOP*`/`BZMPOP` then `recheckBlockingZSet` | C2+C3+C4 | yes | 9 |
| `command/BlockingList.java` | 477 | asyncExecute | `LPUSH`/`RPUSH` waking a `BLMOVE` waiter (captures `rGroup` built by `from()`) | C2+C3+C4 | yes | 9 |
| | 523 | asyncExecute | same, right-side branch | C2+C3+C4 | yes | 9 |
| | 635 | asyncExecute | `removeEverywhere` (nested from `BGroup:1492` / `:1758`) | C0+C3+C4 | – | 6 |
| `command/BlockingZSet.java` | 384 | asyncExecute | `onZSetSaved` (captures the `baseCommand` parameter) — **migrated in Task 8 via the delegate rule, not Task 9** (R3-N1) | C2+C3+C4 | yes | **8** |
| | 418 | asyncExecute | `removeEverywhere` | C0+C3+C4 | – | 6 |
| `command/CGroup.java` | 681 | asyncExecute | `COPY` cross-worker (`exists` / `setCv`; `srcCv` produced on the src worker) | C2+C3+C4 | yes | 8 |
| `command/DGroup.java` | 313 | asyncCall | `DEL` then `remove` | C2 | yes | 8 |
| | 354 | doSthInSlots | `DBSIZE` then `OneSlot::getAllKeyCount` (unbound method reference) | C0 | – | 4 |
| `DictMap.java` | 193 | asyncRun | `storeDict` then `appendBinlogRecord` (under the `DictMap` monitor) | C0 | – | 6 |
| `command/EGroup.java` | 211 | asyncCall | `EXISTS` | C2 | yes | 7 |
| `command/FGroup.java` | 123 | asyncCall | `FAILOVER` (only `oneSlot` / `registry` / `ds`) | C0 | – | 6 |
| | 177 | asyncExecute | `FAILOVER` rollback (only `oneSlot`, `result`) | C0+C4 | – | 6 |
| | 228 | doSthInSlots | `FLUSHDB`/`FLUSHALL` then `oneSlot.flush()` | C0 | – | 4 |
| `command/GGroup.java` | 753 | asyncRun | `GEOSEARCHSTORE` then `removeDelay` | C2 | yes | 8 |
| | 1034 | asyncRun | `GEOSEARCHSTORE` then `ZGroup.saveRedisZSet(..., this, dictMap)` | C2 | yes | 8 |
| | 1064 | asyncRun | `GEOSEARCHSTORE` then `saveRedisGeo` | C2 | yes | 8 |
| `command/IGroup.java` | 358 | doSthInSlots | `INGEST` (csv / json / parquet) then `set`, `slot(key)` | C2 | yes | 4 |
| | 575 | doSthInSlots | `INGEST` (sst) then `set`, `slot(keyBytes, slotNumber)` | C2 | yes | 4 |
| `persist/index/IndexHandlerPool.java` | 134 | `indexHandler.asyncRun` | `IndexHandlerPool.run(byte, Consumer)` — **no production caller**, only `IndexHandlerPoolTest.groovy:23`; **not in `R2`** | C0 | – | D6 |
| `command/KGroup.java` | 107 | asyncCall | `KEYS` then `collectMatchedKeys` (static, takes `OneSlot`) | C0 | – | 6 |
| `command/LGroup.java` | 690 | asyncCall | `LMPOP` then `lmpopOneKey` (`getCv` / `getValueBytesByCv`) | C2 | yes | 7 |
| `persist/LocalPersist.java` | 296 | asyncCall | **internal** to `doSthInSlots` | C0 | – | 12 |
| | 874 | asyncCall | **internal** to `cleanUpAsync` | C0 | – | 5 |
| `command/MGroup.java` | 311 | asyncCall | `MGET` then `getCv` / `getValueBytesByCv` | C2 | yes | 7 |
| | 410 | asyncRun | `MSET` then `set` | C2 | yes | 8 |
| | 474 | asyncCall | `MSETNX` phase 1 then `exists` | C2 | yes | 7 |
| | 506 | asyncCall | `MSETNX` phase 2 then `exists` + `set`, nested in `whenComplete` | C2 | yes | 8 |
| | 682 | asyncCall | `MIGRATE` then `getCv` + `dGroup.dumpBytes` (a `from(this)` copy) | C2 | yes | 8 |
| | 738 | asyncExecute | `MIGRATE ... COPY` then `removeDelay`, nested in `whenComplete` | C2+C4 | yes | 8 |
| `command/MyRDBVisitorEventListener.java` | 83 | asyncRun | string value then `lGroup.set` | C2 | yes | 10 |
| | 101 | asyncRun | list (last batch) then `LGroup.saveRedisList(..., lGroup, dictMap)` | C2 | yes | 10 |
| | 112 | asyncRun | hash, `isUseHH` then `hGroup.saveRedisHH` | C2 | yes | 10 |
| | 122 | asyncRun | hash, split mode, **inside the per-field loop**, then `hGroup.set` | C2 | yes | 10 |
| | 126 | asyncRun | hash, split mode, after the loop, then `hGroup.saveRedisHashKeys` | C2 | yes | 10 |
| | 138 | asyncRun | TTL hash, `isUseHH`, then `hGroup.saveRedisHH` | C2 | yes | 10 |
| | 148 | asyncRun | TTL hash, split mode, **inside the per-field loop**, then `hGroup.set` | C2 | yes | 10 |
| | 153 | asyncRun | TTL hash, split mode, after the loop, then `hGroup.saveRedisHashKeys` | C2 | yes | 10 |
| | 162 | asyncRun | set then `SGroup.saveRedisSet(..., lGroup, dictMap)` | C2 | yes | 10 |
| | 170 | asyncRun | zset then `ZGroup.saveRedisZSet(..., lGroup, dictMap)` | C2 | yes | 10 |
| `command/PGroup.java` | 536 | asyncCall | `PFCOUNT` then `readHllList` | C2 | yes | 7 |
| | 606 | asyncCall | `PFMERGE` source reads then `readHllList` | C2 | yes | 7 |
| | 639 | asyncCall | `PFMERGE` dst merge then `getHllWithBytes` / `saveHll`, nested in `whenComplete` | C2 | yes | 8 |
| `command/RGroup.java` | 302 | doSthInSlots | `RANDOMKEY` then `this::randomKeyInOneSlot` (**bound** instance method reference) | C1 | yes | 4 |
| | 432 | asyncCall | `RENAME`/`RENAMENX` then `exists` / `setCv` | C2+C3 | yes | 8 |
| | 819 | asyncExecute | `RPOPLPUSH`/`LMOVE` cross-worker step 1 (dst type check) | C2+C3+C4 | yes | 9 |
| | 833 | asyncExecute | step 2 (src pop), **nested in 819** | C2+C3+C4 | yes | 9 |
| | 846 | asyncExecute | step 3 (dst push), **nested in 833** | C2+C3+C4 | yes | 9 |
| | 1020 | asyncExecute | `BLMOVE`/`BRPOPLPUSH` step 1 | C2+C3+C4 | yes | 9 |
| | 1034 | asyncExecute | step 2 (plus `doBlockWhenMove`, `reactor.delay`), **nested in 1020** | C2+C3+C4 | yes | 9 |
| | 1057 | asyncExecute | step 3, **nested in 1034** | C2+C3+C4 | yes | 9 |
| `command/SGroup.java` | 1392 | asyncCall | `SDIFF`/`SINTER`/`SUNION` then `getRedisSet` | C2 | yes | 7 |
| | 1495 | asyncCall | `SDIFFSTORE`/`SINTERSTORE`/`SUNIONSTORE` then `getRedisSet` | C2 | yes | 7 |
| | 1549 | asyncRun | `finishSetStore` then `removeDelay` / `saveRedisSet`, nested in `whenComplete` | C2 | yes | 8 |
| | 1667 | asyncCall | `SINTERCARD` then `getRedisSet` | C2 | yes | 7 |
| | 1950 | asyncRun | `SORT ... STORE` (list source) then `LGroup.saveRedisList(..., this, dictMap)` | C2+C3 | yes | 8 |
| | 2036 | asyncRun | `SORT ... STORE` (set source) | C2+C3 | yes | 8 |
| | 2126 | asyncRun | `SORT ... STORE` (zset source) | C2+C3 | yes | 8 |
| | 2202 | asyncCall | `SMOVE` then `getRedisSet` / `saveRedisSet` | C2+C3 | yes | 8 |
| `SocketInspector.java` | 1087 | asyncRun | `onDisconnect` (**net worker, on its own reactor**) then `getDownstreamRegistry().onDisconnect` | C0 | – | 6 |
| `command/ZGroup.java` | 1278 | asyncRun | `saveRedisZSetToDst` (`ZDIFFSTORE`/`ZINTERSTORE`/`ZUNIONSTORE`) | C2 | yes | 8 |
| | 1479 | asyncCall | `ZDIFF`/`ZINTER`/`ZUNION` then `getRedisZSetOrSet(other, this)` | C2 | yes | 7 |
| | 1683 | asyncCall | `ZINTERCARD` then `getRedisZSetOrSet(other, this)` | C2 | yes | 7 |
| | 1925 | asyncRun | `ZRANGESTORE` then `storeZSetResult` | C2 | yes | 8 |
| | 2822 | asyncCall | `ZMPOP` source reads then `getCv` / `getValueBytesByCv` | C2 | yes | 7 |
| | 2886 | asyncRun | `ZMPOP` save, nested in `whenComplete` | C2 | yes | 8 |
| `dyn/.../ClusterxCommand.groovy` | 585 | asyncCall | `CLUSTER` migrating-state probe (`SupplierEx.of { }`) | C0 (Groovy) | measured in Task 1 | 11 |
| | 698 | asyncRun | `CLUSTER ... CANCEL` then `oneSlot.readonly = false` (`RunnableEx.of { }`) | C0 (Groovy) | measured in Task 1 | 11 |
| | 1024 | doSthInSlots | `CLUSTER RESET` then `oneSlot.flush()` | C0 (Groovy) | – | 4 |
| | 1412 | asyncRun | `CLUSTER SETSLOT` then `applyCutover()` (a local `Closure` calling `mutateMetadata()`) | C1 (Groovy) | measured in Task 1 | 11 |
| | 1489 | asyncRun | `CLUSTER SETSLOT` defer check then `applyCutover()` | C1 (Groovy) | measured in Task 1 | 11 |
| `dyn/.../ManageCommand.groovy` | 610 | asyncRun | `manage migrate_from` then `mySelfShard.importMigratingSlot` | C0 (Groovy) | measured in Task 1 | 11 |
| | 690 | asyncRun | `manage migrate_from_abort` then `closeReplicationForRelease` / `flush` | C0 (Groovy) | measured in Task 1 | 11 |
| | 1078 | asyncCall | `manage dyn-config set` then `oneSlot.updateDynConfig` | C0 (Groovy) | measured in Task 1 | 11 |
| | 1131 | doSthInSlots | `manage debug log-switch bulkLoad` then `oneSlot.setBulkLoad` | C0 (Groovy) | – | 4 |
| `dyn/.../InfoCommand.groovy` | 371 | doSthInSlots | `INFO keyspace` then `getAllKeyCount` / `getAvgTtlInSecond` | C0 (Groovy) | – | 4 |

### `R1` baseline, Java: 62 violations

The C1 / C2 / C3 rows above, per file: BGroup 9, BlockingList 2, BlockingZSet 1, CGroup 1, DGroup 1, EGroup 1, GGroup 3, IGroup 2, LGroup 1, MGroup 6, MyRDBVisitorEventListener 10, PGroup 3, RGroup 8, SGroup 8, ZGroup 6 — total **62**.

This number is a **prediction from the corrected rule**, not a measurement. Task 1 measures it; if the tool reports a different Java count, the tool or this table is wrong and Task 1 must reconcile them before any migration task runs. The **Groovy** baseline is deliberately unasserted: `ClusterxCommand.setslot()` declares every name its closures reference as a local, `mutateMetadata()` is called at `:1474` inside `.whenComplete` rather than inside a helper argument, and `applyCutover` is a local `Closure`. Task 1 measures it with the recursive AST rule and writes it back.

### `R2` baseline: 87 deprecated-helper call sites

`R2` counts every call to `OneSlot.asyncCall` / `asyncRun` / `asyncExecute` / `LocalPersist.doSthInSlots` in `src/main` + `dyn/src`, declarations excluded, `persist/index/` excluded. Baseline **87**. `IndexHandler.asyncRun` is not in `R2`.

### Migration batches

| Task | Batch | Sites | `R1` before | `R2` before |
|---|---|---|---|---|
| 4 | `doSthInSlots` (all 8) | 8 | 3 (IGroup 2, RGroup 1) | 8 |
| 5 | `LocalPersist.cleanUpAsync` | 1 | 0 | 1 |
| 6 | C0 Java sites | 11 | 0 | 11 |
| 7 | Read fan-outs | 13 | 13 | 13 |
| 8 | Write fan-outs **+ `BlockingZSet:384`** (R3-N1) | 21 | 21 | 21 |
| 9 | Blocking / move chains (BGroup 7, BlockingList 2, RGroup 6) | 15 | 15 | 15 |
| 10 | `MyRDBVisitorEventListener` | 10 | 10 | 10 |
| 11 | Groovy `dyn/src` | 7 | measured in Task 1 | 7 |
| 12 | Delete the helpers (incl. `LocalPersist:296`) | 1 | 0 | 1 |
| | **Total** | **87** | **62 + groovy** | **87** |

**Revision 3 correction (R3-N1).** Revision 2 gave Task 8 **20** sites and Task 9 **16**. Task 9's 16 included `BlockingZSet:384`, the hand-off *inside* `onZSetSaved(SlotWithKeyHash, BaseCommand, DictMap)`. Because that `BaseCommand` overload is permanently reachable from `RGroup.java:628` (`RESTORE`) and `BGroup.java:2290`, `R2` could never reach 0 while it kept its own body. Under D13 it becomes a thin delegate in **Task 8**, so Task 8 migrates **21** sites (its 20 plus `BlockingZSet:384`) and Task 9 migrates **15** (BGroup 7 + BlockingList 2 + RGroup 6). The ratchet chains become `R2`: 87 → 79 → 78 → 67 → 54 → **33** → 18 → 8 → 1 → 0 and `R1`: 62 → 59 → 59 → 59 → 46 → **25** → 10 → 0 → 0 → 0; both still sum to their baselines (8+1+11+13+21+15+10+7+1 = 87; 3+13+21+15+10 = 62).

---

## Command Path Audit

Every path that reaches a hand-off site, with the thread it runs on today and after Phase 2:

| Path | Entry | Thread today | After Phase 2 |
|---|---|---|---|
| Single-slot command | `RequestHandler.handle` then `BaseCommand.set` / `get` then `OneSlot.put` / `get` | owning slot worker | unchanged; `ShardStorage` checks `ctx.owner()` when non-null |
| Cross-slot read fan-out | `groupBySlot` then `oneSlot.asyncCall(...)` then `Promises.all(...).whenComplete` | origin worker, then each target owner, then **back on the origin reactor** (`Promise.ofFuture`, `OneSlot.java:685-691`) | `SlotHub.invoke`; same bounce; the lambda takes a `ShardContext` |
| Cross-slot write fan-out | as above, with `set` / `remove` inside | same | `SlotHub.invoke` + `ShardStorage` |
| Nested hand-off from a completion callback | `BGroup:755`, `MGroup:506`, `MGroup:738`, `PGroup:639`, `SGroup:1549`, `ZGroup:2886`, `BlockingList:635`, `BlockingZSet:418` | the callback thread: the origin reactor on the production path, the last-completing target loop on the non-reactor fallback | unchanged; `SlotHub` keeps all three branches (D11) so the fallback path does not change |
| Blocking register / wake-up | `BGroup:1461/1474/1492/1758/2215/2232`, `BlockingList:477/523/635`, `BlockingZSet:384/418` | origin worker then each target owner; `Inner` self-checks | `SlotHub.post` for every one of these (D8) — none of them can aggregate a promise (`setReplyIfBlockingListExist` and `onZSetSaved` are `void` / `byte[][]` statics) |
| **Retained `BaseCommand`-taking static overloads (Revision 3, R3-N1)** | `RESTORE`'s `RDBCallback` (`RGroup.java:610-656` → `LGroup.saveRedisList` `:618`, `SGroup.saveRedisSet` `:623`, `ZGroup.saveRedisZSet` `:628`, `HGroup.saveRedisHH` `:638`, `HGroup.saveRedisHashKeys` `:653`); `BGroup.completeIfZSetNotEmpty(..., BaseCommand, ...)` `:2251` → `ZGroup.saveRedisZSet` `:2290`; `LGroup.java:953` → `BlockingList.setReplyIfBlockingListExist(..., this)` | the owning slot worker, **same-thread** — not a hand-off | unchanged thread; each overload becomes a **thin delegate** to its `ShardContext` twin through `BaseCommand.shardContext(slot)` (D13). `BlockingZSet.onZSetSaved`'s own `asyncExecute` at `:384` disappears in Task 8 because the delegate reaches the `ShardContext` twin, which uses `SlotHub.post` |
| `RGroup` move chain | `RGroup:819` then `833` then `846`; `1020` then `1034` then `1057` | three nested `asyncExecute` hops across two owners; each hop's continuation runs on the loop that executed the previous hop's body | `SlotHub.post` for all six (D8) — `invoke` would bounce hop 2's continuation back to hop 1's reactor and move `doBlockWhenMove`'s `reactor.delay` (`RGroup.java:960`) and `BlockingList.addBlockingListPromiseByKey` (`:955`) onto the wrong worker |
| `load-rdb` | `LGroup.loadRdb` then `MyRDBVisitorEventListener.onEvent` then 10 x `asyncRun`; `Promises.all(eventListener.getPromises())` after `r.close()` | one slot worker (random, `SLOT_CAN_HANDLE_BY_ANY_WORKER`) then each target owner | `SlotHub.invoke` x10; the `promises` list stays parse-thread-only |
| Socket close cleanup | `SocketInspector.onDisconnect` then `oneSlot.asyncRun(...)` | **net worker, on its own reactor** (an ActiveJ `TcpSocket.Inspector` callback, `SocketInspector.java:32, 1069`) then the target slot owner | `SlotHub.invoke` + `.whenException(...)` — **not** `post` (R2-N7): `asyncRun`'s inline branch returns `Promise.ofException` and never throws (`OneSlot.java:676-683`), whereas `post` rethrows on the inline path |
| `DictMap.storeDict` | `putDict` / `putDictIfNotExist` (`synchronized`) then `asyncRun` per slot | the caller (often a slot worker, under the `DictMap` monitor) then each owner | `SlotHub.invoke` + `.whenException(...)` — **not** `post` (R2-N7): a rethrow on the inline path would escape the `DictMap` monitor (`DictMap.java:186-198`: "do not rethrow") and abort the remaining slots' broadcast |
| `LocalPersist.doSthInSlots` | 8 call sites | caller reactor, then every initialized slot, then the `fn` aggregator **back on the caller reactor** | `SlotHub.invokeAll`; the **aggregator keeps running on the caller reactor and stays exempt from `R1`** |
| `LocalPersist.cleanUpAsync` | `MultiWorkerServer.onStop` (`:1281`) | launcher thread (**off-reactor**) | `SlotHub.invokeAllFuture` |
| Index workers | `KeyAnalysisHandler` 9 x `eventloop.submit` / `execute`, `IndexHandlerPool:117,143` | index worker | **out of scope** |
| Blocking socket-close fan-out | `BlockingList.removeBySocket` (`:655`), `BlockingZSet.removeBySocket` (`:438`) | **net worker** then every slot-worker loop | **out of scope**, recorded as a known residual |

---

## Decision points for the human

Each states the plan's assumption, so the plan is executable either way; Stage 3 follows the assumption unless the human rules otherwise. **D11 and D12 are new in Revision 1** — they exist because Round 1 showed that the design's off-reactor contract and the "unbound slot" question are not implementable as previously assumed.

### D1 — Plan granularity: one plan for all 87 sites, or split per batch?

The design says "Phase 2 is split into one plan per command-group batch so each plan stays reviewable" (`docs/plans/2026-12-02-thread-ownership-model-design.md:250-251`). This document covers the whole phase anyway (14 executable tasks).

**Options:** (a) execute this single plan; (b) execute Tasks 1-5 (infrastructure) from this plan and re-plan Tasks 6-11 as `docs/plans/<date>-thread-ownership-phase2-batch-<n>-plan.md`, one per batch, each with its own consensus loop.

**Plan assumes (a).** Rationale: the batches share one ratchet (`R1` / `R2`), one `ShardStorage`, and one harness-conversion decision, so splitting multiplies the review cost of the shared parts.

### D2 — Per-command-group ordering

The plan's order is: infrastructure (Tasks 1-3), `doSthInSlots` (4), `cleanUpAsync` (5), C0 sites (6), read fan-outs (7), write fan-outs (8), blocking / move chains (9), `MyRDBVisitorEventListener` (10), Groovy (11), delete the helpers (12), harness conversion (13), regression (14).

Rationale: cheapest and least-coupled first, so a defect in `SlotHub` / `ShardStorage` surfaces on a C0 site instead of on `RGroup`'s three-level blocking chain. `MyRDBVisitorEventListener` is late because its 10 sites are the densest `this` capture **and** already promise-aggregating (Bug 97.1 `c5b741f0`), which makes it the best stress case rather than the best first case.

**Alternatives:** (i) hardest-first — `RGroup` blocking plus `MyRDBVisitorEventListener` — to de-risk the design early; (ii) `MyRDBVisitorEventListener` first; (iii) alphabetical by group.

**Plan assumes the order above.** A ruling for (i) or (ii) only reorders Tasks 6-11; Tasks 1-5 and 12-14 are order-independent.

### D3 — Does the `MultiWorkerTestHarness` conversion happen inside the same task or after it?

The design's Phase 2 exit criterion (`docs/plans/2026-12-02-thread-ownership-model-design.md:456`, added by the D1 ruling) is "each migrated command group's existing suites run on >=2 bound workers through `MultiWorkerTestHarness`".

**Options:** (a) inside each migration task; (b) one follow-up task per batch, immediately after it; (c) one final task (Task 13) converting every migrated group at once.

**Plan assumes (c)**, because (a) would put a large test-infrastructure change inside every one of the six migration commits (violating "one concern per commit") and (b) doubles the commit count. Cost of (c): a harness-conversion defect is found up to six commits later.

**Measured cost:** `initSlotRuntimeBindings` has **12 test call sites in 5 files** (`LGroupTest:1298`, `RGroupTest:318/441/1145`, `BGroupTest:1725/2172/3013`, `MultiWorkerServerTest:726`, `LocalPersistTest:624/640/689/717`), plus `MultiWorkerTestHarness.groovy:105`. Of the **24** suites Task 13 converts, **3** already bind two real loops (`RGroupTest`, `BGroupTest`, `LGroupTest`) — but all 7 of their sites pass `null` or an **all-null** `RequestHandler[]`, so they do **not** satisfy Task 13's new `assertEverySlotBound()`. **Revision 3 (R3-N14): those seven sites are left unchanged**; the new per-suite method in each of those three suites builds a fresh harness like the other 21, so the invariant holds without perturbing the ownership under which the existing spec methods run.

### D4 — How is the capture check implemented? **(RULED: option A + tool shape (a))**

Design Revision 1 item 8 (`:390`) requires "a class-file check (ASM ...) that flags `invokedynamic` sites targeting `SlotHub` whose lambda or method reference is instance-capturing" for Java and "an AST check (`AstBuilder`) for closures passed to `SlotHub` that reference members of the enclosing class" for Groovy. The design's Risks section (`:255`) makes Task 1 a **spike** with a source-level fallback "next to `scripts/test_field_access_check.sh`". Design `:390` says the ASM package should be "available transitively through Groovy; **to be confirmed in the task**" — Round 2 confirmed it is **not** available for the analysis half.

**Measured (Round 2, re-verified in Revision 2):**
- `groovy-5.1.3.jar` contains **39** `groovyjarjarasm/asm/tree/` entries and **0** under `groovyjarjarasm/asm/tree/analysis/`.
- `TestFieldAccessCheck.java:25-30` imports only core `groovyjarjarasm.asm.*` — no `tree`, no `analysis`; so the Round-1 claim "already used by `TestFieldAccessCheck`" was **wrong on both halves**.
- The only analysis jar present is unshaded `build/libs/lib/asm-analysis-9.2.jar` (beside `asm-9.4.jar`, `asm-tree-9.4.jar`), copied by `copyDependencies` from `configurations.runtimeClasspath` (`build.gradle:264-266`); `groovy-5.1.3.pom` declares no `asm` / `ow2` dependency, and none of these is on `scripts/test_field_access_check.sh`'s `-cp` (which is only `build/classes/java/main` + the Groovy jar).
- `build/classes/{java,groovy}/main` are class-file **major 65**; ASM 9.2 and 9.4 throw `Unsupported class file major version 65` (Java 21 needs ASM **≥ 9.5**). The shaded `ClassReader` reads major 65. A shaded `ClassReader` cannot be mixed with an unshaded `Analyzer` (different packages).
- `javap -v` confirms `visitInvokeDynamicInsn` exposes both halves the predicate needs — the captured-argument descriptor (`#6:get:(Lio/velo/command/BGroup;Lio/velo/BaseCommand$SlotWithKeyHash;Z[B)Lio/activej/common/function/SupplierEx;`) and the impl `Handle` (`REF_invokeVirtual io/velo/command/BGroup.lambda$popOtherKeyAsync$9`, kind 5) — so the **source-level fallback is not needed** and stays dropped.

**Options for the ASM substrate:**
- **(A) No new dependency.** Drop `Analyzer` / `Interpreter`; hand-roll argument attribution on the shaded `groovyjarjarasm.asm.tree` (`MethodNode`, `InsnList`, `VarInsnNode`, `MethodInsnNode`, `InvokeDynamicInsnNode`) with an explicit operand-stack + locals tracker that unions at merge targets. The rest of the rule stands. Keeps `build.gradle:154-155` as the whole test dependency set and does not change what `copyDependencies` ships.
- **(B) Declare `org.ow2.asm:asm-tree` + `org.ow2.asm:asm-analysis` ≥ 9.5** in `build.gradle`, import **unshaded** `org.objectweb.asm.*` for the tree / analysis half, add both jars to the script's `-cp`, and amend the "no new dependency" scope bullet. Consequence: `copyDependencies` (`build.gradle:264-266`) would then also ship them inside the production jar.

**Plan assumes (A).** Rationale: it keeps the plan's "no new dependency" boundary intact, avoids putting two ASM versions in the production jar, and the attribution the rule needs is a bounded operand-stack/locals walk over `tree`, not a full dataflow analysis. **This is a ruling item**: choosing (B) changes `build.gradle`, the script classpath, the out-of-scope bullet and Checklist 15.

**Tool-shape options (independent of A/B):** (a) a new `src/main/java/io/velo/tools/SlotHubCaptureCheck.java` plus `scripts/slot_hub_capture_check.sh` mirroring `scripts/test_field_access_check.sh`, plus a Spock ratchet spec `io.velo.SlotHubCaptureCheckTest` asserting per-file violation counts; (b) fold both rules into the existing `TestFieldAccessCheck`; (c) a Spock spec only, with no standalone tool.

**Plan assumes tool shape (a).** **RULED (Revision 5, human adopting AI agent 2's Round 4 recommendation at `:2567-2579`).** **D4 = option (A) (shaded `groovyjarjarasm.asm` core + `tree` + the hand-rolled worklist, zero new dependencies) and tool shape (a) (a standalone `SlotHubCaptureCheck` + shell script + Spock ratchet).** Rationale (agent 2, independently verified): `groovy-5.1.3.jar` already ships shaded `tree` and reads JDK 21 major-65 class files; option (B) would make `copyDependencies` (`build.gradle:264-266`) ship unshaded ASM ≥ 9.5 into production `build/libs/lib/` beside transitive ASM 9.2/9.4. Consequence: `build.gradle:154-155` stays the whole test dependency set, `scripts/slot_hub_capture_check.sh`'s `-cp` gains no jar, and Checklist 15 stands as written.

### D5 — Superseded by D12. What happens to specs that bind no `RequestHandler`?

Round 1 showed the problem is much larger than the 12 `initSlotRuntimeBindings` sites: **174** call sites in **31** files bootstrap through `LocalPersistTest.prepareLocalPersist` (`src/test/groovy/io/velo/persist/LocalPersistTest.groovy:28-43`), which calls only `initSlots`, so `bindOneSlotIfInitialized` (`LocalPersist.java:227-239`) either returns early (`slotWorkerOwners == null`) or skips `setRequestHandler` (`requestHandlerArray == null`); the spec then calls `fixSlotThreadId(slot, Thread.currentThread().threadId())` (`LocalPersist.java:664-667`), which sets **only** the owner. In those specs `OneSlot.getRequestHandler()` is `null` **and** `OneSlot.owner()` may be a test owner or `null`.

`BaseCommand.set`'s origin-instance fallback (`BaseCommand.java:1191-1195`) is therefore load-bearing in the test tree, and `ShardContext.of(OneSlot)` alone cannot be the only factory. D12 replaces D5.

### D6 — Is `IndexHandler.asyncRun` / `IndexHandlerPool:134` in Phase 2's deletion scope? **(RULED: option (a))**

The design's per-group enumeration lists "`IndexHandlerPool` (1)" (`:171`) and the exit criterion says "No `asyncCall/asyncRun/asyncExecute/doSthInSlots` left in `src/` or `dyn/`" (`:456`). But `IndexHandler.asyncRun` is a **different mechanism**: `IndexHandler` is `@BetaExtend` (`IndexHandler.java:16`, commented "only a test to give an example"), keeps its own `long threadIdProtectedForSafe` (`:28`) that only branches and never throws (`:37-49`), and `doc/design/11_multithreading_design.md:142-147` explicitly places it outside the `ShardOwner` model.

**Verified:** `IndexHandlerPool.run(byte, Consumer<IndexHandler>)` (`IndexHandlerPool.java:132-137`) has **zero production callers**; its only caller repo-wide is `src/test/groovy/io/velo/persist/index/IndexHandlerPoolTest.groovy:23`.

**Options:** (a) leave `IndexHandler` / `IndexHandlerPool` untouched and scope `R2` to the four helpers; (b) delete `IndexHandler.asyncRun`, `IndexHandlerPool.run` and the `@BetaExtend` example's thread-id field as dead code (a pure removal, exempt from red/green per `AGENTS.md`); (c) migrate `IndexHandlerPool.run` to `SlotHub` — rejected, it is not a slot-worker hop.

**Plan assumes (a)**, and every `R2` grep in this plan excludes `persist/index/`. **RULED (Revision 5, human adopting AI agent 2's Round 4 recommendation at `:2567-2579`).** **D6 = option (a): `IndexHandler` / `IndexHandlerPool` are left untouched and `persist/index/` stays out of Phase 2.** Rationale (agent 2): `IndexHandler` is a `@BetaExtend` example explicitly placed outside `ShardOwner` (`doc/design/11_multithreading_design.md:142-147`), and `IndexHandlerPool.run` has zero production callers. Every `R2` grep keeps its `--glob '!**/persist/index/**'`.

### D7 — Is "remove the worker-owned service fields from `BaseCommand` / `RequestHandler`" in this plan? **(RULED: option (b), deferred to Phase 2b)**

The design's Phase 2 scope cell (`:456`) includes it. Measured blast radius at `3b918f16`:

- `BaseCommand` fields: `dictMap` (`:232`), `requestHandler` (`:241`), `compressStats` (`:263`), `trainSampleListMaxSize` (`:266`), `snowFlake` (`:275`), `trainSampleJob` (`:277`), `sampleToTrainList` (`:279`), `slotNumber` (`:261`), plus `localPersist` (`:596`) and `byPassGetSet` / `bigStringNoMemoryCopy` / `isXGroup` / `socket`.
- `BaseCommand.from(BaseCommand)` (`:378-400`) and `BaseCommand.init(RequestHandler)` (`:405-417`) copy the five worker-owned services. `from(...)` is called by `BlockingList:475-476`, `MGroup:622-623`, `MyRDBVisitorEventListener:58-59`, and every `mockXGroup` fixture.
- `BaseCommand.set` (`:1187-1364`) resolves five `active*` locals from them with an origin fallback; `snowFlakeForSlot` (`:440-443`) and `compressStatsForSlot` (`:451-454`) exist only to route to the target worker.
- `RequestHandler` fields: `snowFlake` (`:88-89`, `@VisibleForTesting final`), `trainSampleListMaxSize` (`:91`), `compressStats` (`:93`), `trainSampleJob` (`:107`), `sampleToTrainList` (`:108`, `CopyOnWriteArrayList`); read off-thread by the Prometheus raw getter (`RequestHandler.java:681-688`) and written by `MultiWorkerTestHarness.groovy:85-87`.
- Under D12 the specs keep relying on the unbound-handler path, so the fields cannot be deleted while 174 call sites in 31 files bootstrap through `prepareLocalPersist`.

**Options:** (a) keep the field removal in this plan, conditional on first converting every `prepareLocalPersist`-based spec to a bound `RequestHandler[]` (a very large test migration); (b) defer it to a Phase 2b plan and keep this plan's exit criterion as "no deprecated hand-off helper left in `src/` or `dyn/`, and both capture checks green"; (c) keep the fields but mark them `@Deprecated`.

**Plan assumes (b)**: the field removal lives in a "Deferred scope" section, not in the numbered task sequence. This is a scope reduction against the design's Phase 2 cell. **RULED (Revision 5, human adopting AI agent 2's Round 4 recommendation at `:2567-2579`).** **D7 = option (b): the worker-owned service fields stay on `BaseCommand` / `RequestHandler` for this plan and their removal is deferred to a Phase 2b plan.** Rationale (agent 2): it is coupled with D12 — the 174 `prepareLocalPersist` call sites across 31 test files bootstrap without binding `RequestHandler[]` and rely on `BaseCommand.servicesSnapshot()`; deferring avoids folding a 31-file test rewrite into an 87-site migration, and cross-shard capture is already structurally blocked once `SlotHub` + `R1`/`R2 == 0` land. **The "Deferred scope" section stays as written and this plan's exit criterion is "no deprecated hand-off helper left in `src/` or `dyn/`, and both capture checks green".** Note the interaction with D12: under the re-decided D12 the migrated lambdas capture a `ShardServices` snapshot that `BaseCommand.servicesSnapshot()` builds from exactly these fields, so option (a) would have to land **after** the 174-call-site handler-binding migration **and** would then need `ShardServices` to come from somewhere other than `BaseCommand` — the removal is therefore a two-step change, not a deletion.

### D8 — What happens to the 20 fire-and-forget `asyncExecute` sites? **(RULED: option (a))**

Design decision 3 (`:269`) and Revision 1 item 3 say `SlotHub.post` is for "truly fire-and-forget cleanup" and must **not** be used for client-visible writes. Round 1 showed that the promise-aggregating alternative is not available at several sites:

- `BlockingList.setReplyIfBlockingListExist` (`BlockingList.java:419`) returns `byte[][]` and `BlockingZSet.onZSetSaved` (`BlockingZSet.java:361`) returns `void` — neither has a place to attach `.whenComplete`, and neither has a scheduled signature change.
- `RGroup`'s chains (`:819` then `:833` then `:846`; `:1020` then `:1034` then `:1057`) depend on each hop's continuation running on the loop that executed the previous hop's body. `SlotHub.invoke`'s `Promise.ofFuture` bounce would move hop 2's continuation back to hop 1's reactor (the dst loop), so hop 3 — which targets `dstOneSlot` — would run inline on the dst loop, and in the blocking variant `doBlockWhenMove`'s `reactor.delay` (`RGroup.java:960`) plus `BlockingList.addBlockingListPromiseByKey` (`:955`) would register against the **dst** worker's `Inner` instead of the src's.

**Options:** (a) `SlotHub.post` for every `asyncExecute` site — it preserves `asyncExecute`'s exact hop-by-hop reactor semantics, keeps the inline rethrow, and is off-reactor-safe; the blocked client's `AsyncReply` remains the aggregation channel; (b) `SlotHub.invoke` with an aggregated promise where one exists, `post` elsewhere, plus a signature change to `setReplyIfBlockingListExist` / `onZSetSaved` and a rewritten `RGroup` chain with a spec pinning `doBlockWhenMove`'s delay thread; (c) all 20 to `invoke`.

**Plan assumes (a)**, which means `post` is used for client-visible writes at `BGroup:1492/1758/2232`, `BlockingList:477/523`, `BlockingZSet:384`, `CGroup:681`, `MGroup:738` and `RGroup`'s six chain sites. This **contradicts the design's decision 3**, and the contradiction is **accepted**. **RULED (Revision 5, human adopting AI agent 2's Round 4 recommendation at `:2567-2579`).** **D8 = option (a): all 20 `asyncExecute` sites become `SlotHub.post`** (with the two `asyncRun` sites `DictMap:193` / `SocketInspector:1087` staying on `invoke` + `.whenException(...)` per the scope note below). Rationale (agent 2): `BlockingList.setReplyIfBlockingListExist` (`byte[][]`) and `BlockingZSet.onZSetSaved` (`void`) have no promise channel, and `RGroup`'s 3-hop `BLMOVE` chain breaks under `invoke` (the `Promise.ofFuture` bounce moves `doBlockWhenMove`'s `reactor.delay` off the src worker). Option (a) preserves hop-by-hop reactor semantics and the inline rethrow while upgrading all 20 sites from silent failure to logged + counted. Mitigation: `post` carries a mandatory `what` label, logs the exception and increments a failure counter, so the "never silent" half of the design's requirement holds; what is lost is the promise-based error propagation, which those sites never had.

**Scope note (Revision 2, from R2-N7):** D8 governs only the 20 `asyncExecute` sites. The two `asyncRun` sites `DictMap:193` and `SocketInspector:1087` are **not** covered by this ruling — `asyncRun`'s inline branch returns `Promise.ofException(e)` and never throws (`OneSlot.java:676-683`), which is the opposite of `post`'s inline rethrow. They map to `SlotHub.invoke` + `.whenException(...)` instead (Task 6).

### D9 — The `R1` allowlist

`log` is `protected static final` (`BaseCommand.java:600`) — a static reference, never captured. `dictMap` (`:232`) and `localPersist` (`:596`) are `BaseCommand` **instance** fields holding process-wide singletons.

**Correction from Round 2 (R2-N10 b):** javac never emits a field value as a captured argument. A lambda reading `this.dictMap` captures `this` and is flagged by the non-static-impl-handle clause whatever the allowlist says — Round 1's own `javap` evidence (`lambda$popOtherKeyAsync$9` is an instance method) is exactly that case. `log` is static and is never captured at all. So the type allowlist only ever applies to a **hoisted local**.

**Rule as adopted (extended in Revision 3 for `ShardOpts`, R3-N2):** `R1`'s captured-argument clause has an **explicit type allowlist** `{DictMap, LocalPersist, Logger, ShardServices, ShardOpts}` that applies to captured **locals only** — the first two because they are process-wide singletons, the third for symmetry with the static `log`, the fourth because `ShardServices` is an immutable value snapshot (D12), the fifth because `ShardOpts` is the immutable origin-options value record (D13). A **field read is always a `this` capture** and is always flagged by clause 1. Consequence for Task 10: the listener must not pass its `dictMap` **field** into a migrated lambda — it hoists `final DictMap dictMapFinal = DictMap.getInstance();` (or calls `DictMap.getInstance()` inline, which is a static call and therefore not a capture). The **non-static-impl-handle** clause has a separate **class allowlist** (empty today) listing classes that may legitimately hand off while holding a `BaseCommand`-typed field; `MyRDBVisitorEventListener` is **not** in it, because its `lGroup` / `hGroup` fields are exactly the capture being removed.

**Clause-2 flagged types (Revision 3, R3-N8):** clause 2 flags a captured dynamic argument whose type is a `BaseCommand` subtype **or** `RequestHandler`. `RequestHandler` is added because it is the other holder of the five worker-owned services; a lambda capturing a `RequestHandler` local would carry the origin worker's services onto the target worker exactly as a `BaseCommand` capture does. Measured: the only `RequestHandler`-typed formal in `src/main/java/io/velo/command/` is `XGroup`'s constructor parameter (`XGroup.java:77`), and `XGroup` has no hand-off site, so the 62 Java baseline is unaffected. The four **service** types (`SnowFlake`, `CompressStats`, `TrainSampleJob`, `List<TrainSampleJob.TrainSampleKV>`) are deliberately **not** added: they are already owner-checked by Phase 1 (`SnowFlake`, `TrainSampleJob`, `CompressStats` Tasks 6-9), so `R1` is a **`BaseCommand` / `RequestHandler` capture check** and relies on the Phase 1 service checks for the rest.

Round 1 also showed the allowlist must not be read as "these are the only instance members a lambda may touch": `slotNumber` (`BaseCommand.java:261`) is read inside `IGroup:575`'s per-slot lambda via `slot(keyBytes, slotNumber)` (`IGroup.java:587`), and `socket`, `isXGroup`, `byPassGetSet`, `bigStringNoMemoryCopy` and `data` are all reachable from lambda bodies. Those are caught because the same lambdas also capture `this` — but that is a property of today's code, not something the allowlist enforces, so every migrated lambda must **hoist** them into final locals before the hand-off (Task 3 adds the `byPassGetSet` accessor that makes this possible — R2-N8).

### D10 — `ShardStorage` shape and signature

The design's sketch (`docs/plans/2026-12-02-thread-ownership-model-design.md:430-435`) lists only `set` / `remove` / `get`. Round 1 measured what the bodies actually read: `bigStringNoMemoryCopy` (`BaseCommand.java:1197`), `dictMap` (`:1283`), `localPersist` (`:1198`, `:1353`, `:1361`), `byPassGetSet` (`:1243`, `:1360`), `isXGroup` (`getCv`, `:941`), and `socket` via `updateLastSetLsnIfPresent` (`:1392-1397`). The bodies also call the instance methods `putToOneSlot` (`:1305`, `:1333`), `setNumber` (`:1259`, `:1267`), `handleTrainSampleResult` (`:1321`, `:1345`) and `loadBigStringBody`. `getValueBytesByCv` routes its stats through `compressStatsForSlot` (**`:974`**, not `:975` — R5-N5), a **different** resolver from `set`'s.

**Options:** (a) extract the bodies with an explicit non-`ctx` parameter list (`socket`, `byPassGetSet`, `bigStringNoMemoryCopy`, `ignoreReadonly`, `isXGroup`), move the four instance helpers into `ShardStorage` as well, and keep `SocketInspector.updateLastSetLsn` — behaviour identical by construction, large diff, low risk; (b) re-derive the bodies against `ctx` — smaller final code, real regression risk on the compress / train / binlog paths.

**Plan assumes (a)**, with the full signature table pinned in Task 3. It also explicitly **declines** design Revision 1 item 9's Phase-2 sketch in two places: `ShardStorage.set` / `remove` return `void` (not a binlog LSN), and no `WriteAttribution` is introduced — `SocketInspector.updateLastSetLsn` keeps being called exactly as Phase 1 left it, because attribution is Phase 3 (`design:457`) and Bug 97.4's per-slot table already landed (`c57ea3b1`, `144d240b`).

**Revision 3 — the four origin-side options travel as one `ShardOpts` record (R3-N2, D13).** Revision 2 pinned `socket` / `bypass` / `isXGroup` / `bigStringNoMemoryCopy` as **four separate explicit parameters** on `ShardStorage`, and its helper-overload sketches silently dropped all four — which is exactly the defect Round 3 found Blocking (a `SlotHub`-built context holds the real target slot, so `bypass == null` makes the byPass + cross-slot spec family read and write `OneSlot`). Rather than add four parameters to ~20 helper overloads (a shape where a caller can forget one and the failure is a silent wrong store), Revision 3 introduces one immutable record:

```java
public record ShardOpts(@Nullable ByPassGetSet bypass, boolean isXGroup,
                        @Nullable BigStringNoMemoryCopy big, @Nullable ITcpSocket socket) {
    /** The origin options of a command; the R3-N1 delegate rule's entry point. */
    public static ShardOpts of(BaseCommand c);
    /** No bypass, not an XGroup, no big string, no socket. */
    public static ShardOpts empty();
}
```

`ShardStorage`'s nine signatures become `(ShardContext ctx, ShardOpts opts, ...)` and every helper `ShardContext` overload takes `(ShardContext ctx, ShardOpts opts, ...)`. Every migrated lambda hoists **one** final local — `final ShardOpts opts = ShardOpts.of(this);` evaluated **outside** the hand-off, so reading `this` there is not a capture — and `ShardOpts` joins the `R1` type allowlist (D9). This also closes R2-N9's `socket` gap uniformly: `socket` is a component of `ShardOpts`, so every `save*` twin and every `BGroup` wake-up helper carries the pushing client's socket by construction.

### D11 (new) — `SlotHub`'s off-reactor contract **(RULED: option (a), all three branches)**

Design Revision 2 item 1 (`:475`) says `invoke` / `invokeAll` "may only be called from the owner thread (inline) or from an ActiveJ reactor thread; they throw `IllegalStateException` otherwise, and every other caller uses `invokeFuture`/`invokeAllFuture`".

Round 1 measured that this cannot be adopted in Phase 2 without breaking the existing suite: `OneSlot.asyncCall` / `asyncRun` today have a **third** branch — a `SettablePromise` completed from the target loop (`OneSlot.java:696-705`, `:747-755`) — and specs depend on it. `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:199-224` (`test async call on slot worker eventloop`) calls `oneSlot.asyncCall(() -> 42L).toCompletableFuture().get(5, TimeUnit.SECONDS)` from the **spec thread**, which owns nothing and has no reactor; `OneSlotTest.groovy:136-137, 438, 447, 474` do the same with the owner bound to a foreign loop thread; `LocalPersistTest:254, 550` call `doSthInSlots` with `slotWorkerEventloop == null`. Making `invoke` throw would break all of them at Task 2/3, and `doSthInSlots`'s own contract (`LocalPersist.java:291-317`) has no `invokeFuture` variant today.

**Options:** (a) `SlotHub.invoke` / `invokeAll` keep all three branches (inline / `Promise.ofFuture` / `SettablePromise`), matching `OneSlot` exactly, and the design's "throw off-reactor" clause is deferred to the Phase 3 caller that needs it (`topology-writer`, which uses `invokeAllFuture` anyway); (b) adopt the throw and convert every off-reactor spec (a large test migration that also collides with D3); (c) adopt the throw for `invoke` but keep the fallback for `invokeAll`.

**Plan assumes (a)** — a deliberate deviation from design Revision 2 item 1, and the deviation is **accepted**. **RULED (Revision 5, human adopting AI agent 2's Round 4 recommendation at `:2567-2579`).** **D11 = option (a): `SlotHub.invoke` / `invokeAll` keep all three branches.** Rationale (agent 2): it preserves `OneSlot.asyncCall` / `asyncRun`'s existing inline / `Promise.ofFuture` / non-reactor `SettablePromise` contract so the off-reactor unit specs (`LocalPersistTest`, `OneSlotTest`, `MGroupTest`, …) stay green without a side test migration, while `invokeFuture` / `invokeAllFuture` serve the genuine off-reactor callers (`cleanUpAsync`, Phase 3 `topology-writer`). `post` is off-reactor-safe by construction and additionally **rethrows on the inline path**, matching `OneSlot.asyncExecute:714-720`, because `BGroup:1461/1474/2215` depend on that rethrow (`BlockingList.getInner()` throws `OwnershipViolationException`, `BlockingList.java:291-299`). Under R2-N7 the two `asyncRun` sites (`DictMap:193`, `SocketInspector:1087`) must **not** use `post` — `asyncRun`'s inline branch returns `Promise.ofException(e)` and never throws (`OneSlot.java:676-683`) — so they use `invoke` + `.whenException(...)`, which is the `asyncRun`-shaped primitive this decision already establishes.

### D12 (re-decided in Revision 2) — the unbound-slot contract on `SlotHub` **(RULED: option (a))**

Replaces D5, and supersedes Revision 1's D12(a). **Round 2 (R2-N2) showed Revision 1's version was insufficient:** it gave the `ShardServices` fallback only to `BaseCommand`'s wrappers, while every one of the 87 migrated sites obtains its context from `SlotHub`, whose pinned signatures carried no fallback. So `ShardContext.of(OneSlot)` — which throws when no `RequestHandler` is bound — was the only channel `SlotHub` could use, and every migrated site would throw in the unbound spec family. Concretely: `MGroupTest.groovy:146-163` calls `addOneSlot(slot, eventloop)` with no handler and runs `mGroup.mget()` from the spec thread; today that takes the non-reactor branch and returns a `MultiBulkReply`; after Task 7 `SlotHub.invoke` would throw. The same holds for the C0 sites of Tasks 4-6 (they need only `ctx.slot()` but still need a context), for Task 10 (`LGroupTest.test load rdb` is unbound), and for `SocketInspector:1087` / `DictMap:193`, which have no `BaseCommand` at all. Null services are not an escape: `ShardStorage.getValueBytesByCv` needs `ctx.compressStats()` for a compressed value (`BaseCommand.java:974-975`).

**Measured situation:** in the test tree `OneSlot.getRequestHandler()` is `null` for essentially every command spec (`LocalPersistTest.groovy:28-43` calls only `initSlots`, and `LocalPersist.java:228-230` returns before `setRequestHandler`), and `OneSlot.owner()` is either a `ShardOwner.forTestThreadId` / `forCurrentThread` owner or `null`. `ShardOwner.check` throws when `ownerThreadId == -1` (`ShardOwner.java:74-75`), so a mandatory `ctx.owner().check(...)` would break every spec that only calls `fixSlotThreadId`, and NPE where the owner is null. The few specs that do bind real handlers — `PGroupTest.groovy:631-634`, `BaseCommandTest.groovy:1403-1411`, `OneSlotTest.groovy:95`, `RequestHandlerTest.groovy:903` — are the exception.

**Options:**
(a) **An explicit fallback channel on every `SlotHub` entry point.** `ShardServices` is a new immutable record (`snowFlake`, `compressStats`, `trainSampleJob`, `sampleToTrainList`, `trainSampleListMaxSize`). `SlotHub` gains `invoke(short slot, ShardServices fallback, ShardFn<T> fn)`, `invokeAll(Collection<Short>, ShardServices, ShardFn<T>)`, `post(short, ShardServices, Consumer<ShardContext>, String what)`, `invokeFuture(short, ShardServices, ShardFn<T>)` and `invokeAllFuture(Collection<Short>, ShardServices, ShardFn<T>)`; `ShardContext.of(OneSlot, ShardServices fallback)` resolves the handler when bound and the fallback otherwise, with `owner()` possibly `null`. Callers evaluate `servicesSnapshot()` **outside** the lambda — that read of `this` is not a capture, so `R1` stays satisfiable. A caller with no `BaseCommand` passes an explicit answer: `MyRDBVisitorEventListener` snapshots `ShardServices` from `lGroup` at construction (`BaseCommand.servicesSnapshot()`), and `SocketInspector` / `DictMap` / `BlockingList.removeEverywhere` pass a `ShardServices` built from `ShardOwner.current()`-independent, non-worker-owned instances (their bodies need only `ctx.slot()`), or `ShardServices.unbound()` where no service is touched. `ShardStorage`'s guard is `var o = ctx.owner(); if (o != null) { o.check("ShardStorage.<name>"); }`, preserving Phase 1's "a service with no owner is not worker-owned and stays unchecked" rule.
(b) `ShardContext.of(OneSlot)` throws whenever the handler is unbound, and every `prepareLocalPersist`-based spec is converted to bind real `RequestHandler[]` (a test migration of 174 call sites in 31 files, colliding with D3 and with the D7 deferral).
(c) A `@TestOnly ShardContext.forTest(...)` factory used only by the specs, with `of(OneSlot)` throwing in production — rejected, because it does not help `SocketInspector` / `DictMap` / the listener, which are not test code.

**Plan assumes (a).** **RULED (Revision 5, human adopting AI agent 2's Round 4 recommendation at `:2567-2579`).** **D12 = option (a): every `SlotHub` entry point carries an explicit `ShardServices fallback`, `ShardContext.of` resolves per component, and `ShardServices.unbound()` carries null components that fail fast in `ShardStorage`.** Rationale (agent 2): required alongside D7(b) so the 31 `prepareLocalPersist` test files keep working through `SlotHub`; the per-component resolution (matching `BaseCommand.java:1191-1195`) and the null-component `unbound()` make (a) safe until Phase 2b removes the fallback. The two-path risk the design wants to remove is accepted for this plan. Task 2 gains a `SlotHubTest` method `test invoke on a slot with no bound handler uses the fallback services`, and Tasks 4-11 re-pin their call sketches to the fallback-carrying signatures.

**Revision 3 corrections to (a) (R3-N15 d):**

1. **`ShardContext.of(OneSlot)` is dropped.** Revision 2 pinned two factories, `of(slot)` (throws when the handler is unbound) and `of(slot, fallback)`. `of(slot)` has **no production caller anywhere in the plan** — every `SlotHub` entry point uses the fallback form and every `BaseCommand` wrapper uses the fallback form — so it would be dead code that only exists to throw. The single factory is `ShardContext.of(@Nullable OneSlot slot, ShardServices fallback)`.
2. **`ShardContext.of` resolves per component, not per handler.** `BaseCommand.java:1191-1195` falls back **per service** (`workerHandler != null && workerHandler.snowFlake != null ? workerHandler.snowFlake : snowFlake`), whereas Revision 2's `of(slot, fallback)` resolved the whole handler. `ShardContext.of` must reproduce the per-component rule exactly: for each of the five components, take the bound handler's value when the handler is non-null **and** that component is non-null, else the fallback's. Production always binds non-null components (`RequestHandler.java:148-165`), so this only matters to the spec tree — but a whole-handler resolution would silently change a spec's stats / seq source.
3. **`ShardServices.unbound()` carries null components and fails fast, instead of live owner-less services.** Revision 2's `unbound()` built `new SnowFlake(1, 1)`, `new CompressStats("unbound", "unbound_")` and `new TrainSampleJob((byte) 0)` — a **live** `SnowFlake` that would mint sequence numbers silently if a write path ever reached it. `unbound()` now returns `(null, null, null, List.of(), 0)`, and `ShardStorage` dereferences each component through a `require(...)` that throws `IllegalStateException("unbound shard services: <name>")` on null. Every site that passes `unbound()` touches only `ctx.slot()` (verified site by site in Tasks 4-6, 11 and 5), so no behaviour changes; a future misuse becomes a loud failure instead of silent corruption.

### D13 (new in Revision 3) — how do the origin's non-worker-owned options and the retained `BaseCommand`-taking overloads work? **(RULED: option (a), delegate rule mandatory)**

Round 3 found two coupled Blocking defects in Revision 2's shapes.

**(i) R3-N2 — the origin's `bypass` / `isXGroup` / `bigStringNoMemoryCopy` / `socket` had no path into the helper `ShardContext` overloads.** Today every cross-slot lambda reaches storage through the `BaseCommand` wrappers, which honour `byPassGetSet` (`BaseCommand.java:838-839`, `:978-985`, `:1380-1381`). Revision 2 pinned them as explicit `ShardStorage` parameters but sketched the helper overloads without them (`ctx -> SGroup.getRedisSet(other, ctx)`, `ctx -> readHllList(ctx, subList)`, `ctx -> completeIfZSetNotEmpty(ctx, slotWithKeyHash, keyBytes, one)`, the `save*` twins). A `SlotHub`-built context holds the **real** target slot, so `bypass == null` makes those helpers read and write `OneSlot`. Twelve test files set both `byPassGetSet` and `crossRequestWorker = true` — measured: `SGroupTest`, `DGroupTest`, `BGroupTest`, `PGroupTest`, `MGroupTest`, `CGroupTest`, `GGroupTest`, `EGroupTest`, `RGroupTest`, `ZGroupPart2Test`, `LGroupTest`, `ZGroupTest` — so Tasks 7 and 8 could not go green.

**(ii) R3-N1 — the retained `BaseCommand`-taking static overloads keep a hand-off of their own, so `R2` never reaches 0.** `BlockingZSet.onZSetSaved(SlotWithKeyHash, BaseCommand, DictMap)` (`BlockingZSet.java:361`) contains `oneSlot.asyncExecute(...)` at `:384`; its only caller is `ZGroup.java:747` inside `saveRedisZSet(..., BaseCommand, DictMap, long)`; that saver keeps callers no task migrates — `RGroup.java:628` (`RESTORE`) and `BGroup.java:2290` inside the `@VisibleForTesting static` `completeIfZSetNotEmpty(..., BaseCommand, ...)` (`:2251`) that `BGroupTest` calls from 11 sites. Rewiring the old overload needs a `ShardContext` built from a `BaseCommand` **outside** `io.velo`: `servicesSnapshot()` was pinned `protected` (`:882`), `ZGroup` / `BlockingZSet` / `BlockingList` are in `io.velo.command`, and JLS 6.6.2 forbids `baseCommand.servicesSnapshot()` there (the qualifying expression's static type `BaseCommand` is not the accessing class or a subtype of it). `BlockingZSet` is **not** a `BaseCommand` subclass at all (`public class BlockingZSet` at `:31`).

**Options:**
- **(a) One immutable `ShardOpts` record + a public `BaseCommand` → `ShardContext` factory + a delegate rule.** `ShardOpts(bypass, isXGroup, big, socket)` (D10) is hoisted into one final local per migrated lambda and passed to every helper `ShardContext` overload. `BaseCommand` gains `public ShardContext shardContext(short slot)` (**`ShardContext.of(byPassGetSet != null || !localPersist.isOneSlotInitialized(slot) ? null : localPersist.oneSlot(slot), servicesSnapshot())`** — the `byPassGetSet != null ||` branch is mandatory, R4-N1 / R5-N6), `public ShardServices servicesSnapshot()`, `public ShardOpts shardOpts()`, `public final ByPassGetSet getByPassGetSet()`, `public boolean isXGroup()` and `public BigStringNoMemoryCopy getBigStringNoMemoryCopy()` — `protected` is insufficient for the static helpers in `io.velo.command` and for `MyRDBVisitorEventListener` (not a `BaseCommand`). Every retained `BaseCommand`-taking static overload becomes a **one-line delegate** to its `ShardContext` twin, exactly as `BaseCommand.set` already delegates to `ShardStorage.set`. `onZSetSaved(BaseCommand, DictMap)` therefore loses its own hop in Task 8, `BlockingZSet` reaches `R2 == 0` there, and the chain becomes `R2` 54 → 33 → 18 and `R1` 46 → 25 → 10 across Tasks 8-9.
- **(b) Four explicit parameters on every helper `ShardContext` overload** (`@Nullable ByPassGetSet bypass, boolean isXGroup, @Nullable BigStringNoMemoryCopy big, @Nullable ITcpSocket socket`), hoisted as four final locals per lambda, plus the same public factory / delegate rule. Same ratchet outcome; ~20 overloads grow four parameters each, and a caller that forgets one fails **silently** (wrong store, missing LSN) rather than at compile time.
- **(c) Make `bypass` / `isXGroup` / `big` / `socket` components of `ShardContext`.** Rejected: `ShardContext` is built by `SlotHub` on the **target** worker from the target slot plus the caller's `ShardServices fallback`; the bypass is an **origin-side** test seam and the socket is the origin's client socket, so neither belongs in a target-side context, and threading them through `SlotHub` would put a non-worker-owned value on the hand-off channel the design wants to keep message-only.
- **(d) Move Task 10 ahead of Task 9** so the listener stops calling the `BaseCommand` overload before Task 9 asserts zero. Rejected: it does not help `RGroup.java:628` (`RESTORE`) or `BGroup.java:2290`, which are permanent callers, so `R2` still cannot reach 0.

**Plan assumes (a).** **RULED (Revision 5, human adopting AI agent 2's Round 4 recommendation at `:2567-2579`).** **D13 = option (a): the immutable `ShardOpts(bypass, isXGroup, big, socket)` record + `withSocket` + the public `BaseCommand.shardContext(short)` factory + the delegate rule.** Rationale (agent 2): one immutable record beats four separate parameters across ~20 helper overloads by turning a missing origin option into a compile error rather than a silent wrong-store / missing-LSN bug, and `withSocket(promise.socket())` cleanly preserves Bug 96.4. Agent 2 independently re-verified that **the delegate rule is mandatory under either option** (`RESTORE` at `RGroup.java:618-628` and `BGroupTest` permanently call the `BaseCommand`-taking static overloads, and `BlockingZSet.onZSetSaved(BaseCommand)` owns the `asyncExecute` hop at `:384` that blocks `R2 == 0`). Options (b), (c) and (d) above are therefore **not** taken and are kept only as the recorded alternatives.

---

## Current Code Findings

Every claim below was read at `3b918f16`; excerpts are verbatim. Line labels inside excerpts are the file's real line numbers.

### The four hand-off primitives

- `src/main/java/io/velo/persist/OneSlot.java:664-667` — the ownership predicate every helper branches on:
```java
664:    public boolean isOwnedByCurrentThread() {
665:        var o = owner;
666:        return o != null && o.isOwnerThread();
667:    }
```
- `src/main/java/io/velo/persist/OneSlot.java:675-706` — `asyncRun`: the inline branch, the reactor branch, and the **non-reactor `SettablePromise` fallback** that D11 preserves:
```java
685:        // Production path: caller is on a reactor (slot worker / network worker eventloop).
686:        // Promise.ofFuture captures the caller's reactor and bounces completion callbacks
687:        // back to it, so callbacks run on the caller's thread (preserving single-thread
688:        // invariants of per-reactor state such as upstreamSession, downstreamRegistry, and metaChunkSegmentIndex).
689:        if (Reactor.getCurrentReactorOrNull() != null) {
690:            return Promise.ofFuture(slotWorkerEventloop.submit(runnableEx));
691:        }
692:
693:        // Fallback for callers not on a reactor (unit tests). Completion fires on the
694:        // target slot's eventloop thread; polling from the test thread via
695:        // future.getNow(null) / future.join() is safe because the test drives a single flow.
696:        SettablePromise<Void> promise = new SettablePromise<>();
```
- `src/main/java/io/velo/persist/OneSlot.java:713-724` — `asyncExecute` returns `void`, and the inline branch **rethrows** (D11 requires `SlotHub.post` to match):
```java
713:    public void asyncExecute(@NotNull Runnable runnable) {
714:        if (isOwnedByCurrentThread()) {
715:            try {
716:                runnable.run();
717:                return;
718:            } catch (Exception e) {
719:                throw new RuntimeException(e);
720:            }
721:        }
722:
723:        slotWorkerEventloop.execute(runnable);
724:    }
```
- `src/main/java/io/velo/persist/OneSlot.java:734-756` — `asyncCall`, the same three-way shape (`SettablePromise` at `:747-755`).
- `src/main/java/io/velo/persist/LocalPersist.java:291-317` — `doSthInSlots`; the aggregator `fn` runs inside `Promises.all(promises).whenComplete(...)` and therefore on the **caller's** reactor, which is why `R1` exempts it:
```java
291:    public <R> AsyncReply doSthInSlots(@NotNull Function<OneSlot, R> fnApplyOneSlot, @NotNull Function<ArrayList<R>, Reply> fn) {
292:        var slots = initializedOneSlots();
293:        Promise<R>[] promises = new Promise[slots.size()];
294:        for (int i = 0; i < slots.size(); i++) {
295:            var oneSlot = slots.get(i);
296:            promises[i] = oneSlot.asyncCall(() -> fnApplyOneSlot.apply(oneSlot));
297:        }
...
301:        Promises.all(promises).whenComplete((r, e) -> {
```
- `src/main/java/io/velo/persist/LocalPersist.java:869-893` — `cleanUpAsync`, the second internal hand-off (inner `asyncCall` at `:874`); called from `MultiWorkerServer.onStop` (`:1281`) on the **launcher thread**, i.e. off-reactor, which is why `SlotHub.invokeAllFuture` is the right replacement.
- `src/main/java/io/velo/persist/LocalPersist.java:128-130` — `isOneSlotInitialized(short)`; `:135-146` — `initializedOneSlots()`. `SlotHub.invokeAll` needs a `List<Short>` sibling of the latter.

### Worker-owned service routing, and everything else the storage bodies read

- `src/main/java/io/velo/BaseCommand.java:426-432` — the routing entry point; returns `null` under `byPassGetSet` or for an uninitialized slot:
```java
426:    protected @Nullable RequestHandler workerHandlerForSlot(short slot) {
427:        if (byPassGetSet != null || !localPersist.isOneSlotInitialized(slot)) {
428:            return null;
429:        }
430:        var oneSlot = localPersist.oneSlot(slot);
431:        return oneSlot != null ? oneSlot.getRequestHandler() : null;
432:    }
```
- `src/main/java/io/velo/BaseCommand.java:1187-1195` — the five `active*` locals with their origin fallbacks; this is the code `ShardStorage` replaces:
```java
1187:    public void set(byte[] valueBytes, @NotNull SlotWithKeyHash slotWithKeyHash, int spType, long expireAt, boolean ignoreReadonly) {
1188:        var key = slotWithKeyHash.rawKey;
1189:        var slot = slotWithKeyHash.slot;
1190:        var workerHandler = workerHandlerForSlot(slot);
1191:        var activeSnowFlake = workerHandler != null && workerHandler.snowFlake != null ? workerHandler.snowFlake : snowFlake;
1192:        var activeCompressStats = workerHandler != null && workerHandler.compressStats != null ? workerHandler.compressStats : compressStats;
1193:        var activeTrainSampleJob = workerHandler != null && workerHandler.trainSampleJob != null ? workerHandler.trainSampleJob : trainSampleJob;
1194:        var activeSampleToTrainList = workerHandler != null ? workerHandler.sampleToTrainList : sampleToTrainList;
1195:        var activeTrainSampleListMaxSize = workerHandler != null ? workerHandler.trainSampleListMaxSize : trainSampleListMaxSize;
```
- `src/main/java/io/velo/BaseCommand.java:1379-1383` — `byPassGetSet` short-circuits **before** any `OneSlot` access, which is why every `BaseCommand` wrapper must keep that branch ahead of `ShardContext.of(...)`:
```java
1379:    protected void putToOneSlot(short slot, @NotNull SlotWithKeyHash slotWithKeyHash, CompressedValue cv, boolean ignoreReadonly) {
1380:        if (byPassGetSet != null) {
1381:            byPassGetSet.put(slot, slotWithKeyHash.rawKey, slotWithKeyHash.bucketIndex, cv);
1382:        } else {
1383:            var oneSlot = localPersist.oneSlot(slot);
```
- `src/main/java/io/velo/BaseCommand.java:1392-1397` — `updateLastSetLsnIfPresent` reads the instance field `socket`; dropping it from `ShardStorage`'s parameter list would silently delete the `lastSetLsn` update Bug 97.4 depends on:
```java
1392:    private void updateLastSetLsnIfPresent(@NotNull OneSlot oneSlot, short slot) {
1393:        var seqBinlog = oneSlot.getSeqBinlog();
1394:        if (seqBinlog != null && oneSlot.getDynConfig() != null && oneSlot.getDynConfig().isBinlogOn()) {
1395:            SocketInspector.updateLastSetLsn(socket, seqBinlog.headLsn(), slot);
```
- `src/main/java/io/velo/BaseCommand.java:974` — `getValueBytesByCv` uses a **different** stats resolver from `set` (Revision 3 cited `:975`; the `compressStatsForSlot` call is on `:974` — R5-N5):
```java
975:            var activeCompressStats = slotWithKeyHash != null ? compressStatsForSlot(slotWithKeyHash.slot()) : compressStats;
```
- `src/main/java/io/velo/BaseCommand.java:378-400` — `from(BaseCommand)` copies the worker-owned services onto the copy, which is how `BlockingList:475-476`, `MGroup:622-623` and `MyRDBVisitorEventListener:58-59` carry the origin worker's services to a target worker:
```java
378:    public void from(BaseCommand other) {
379:        this.requestHandler = other.requestHandler;
381:        this.slotWorkers = other.slotWorkers;
382:        this.slotNumber = other.slotNumber;
384:        this.compressStats = other.compressStats;
386:        this.trainSampleListMaxSize = other.trainSampleListMaxSize;
388:        this.snowFlake = other.snowFlake;
390:        this.trainSampleJob = other.trainSampleJob;
391:        this.sampleToTrainList = other.sampleToTrainList;
```
- `src/main/java/io/velo/BaseCommand.java:232`, `:241`, `:261`, `:263`, `:266`, `:275`, `:277`, `:279`, `:596`, `:600` — the members `R1` and D9 must reason about: `dictMap`, `requestHandler`, `slotNumber`, `compressStats`, `trainSampleListMaxSize`, `snowFlake`, `trainSampleJob`, `sampleToTrainList`, `localPersist`, `log`.
- `src/main/java/io/velo/BaseCommand.java:440-454` — `snowFlakeForSlot` and `compressStatsForSlot`, the only two single-service routers.
- `src/main/java/io/velo/BaseCommand.java:819, 833, 947, 997, 1016, 1110, 1146, 1154, 1163, 1175, 1187, 1371, 1379, 1405, 1426, 1446` — the storage-helper signatures `ShardStorage` must cover.
- `src/main/java/io/velo/BaseCommand.java:1495-1503` — `runOnSocketReactor`, the slot-worker-to-net-worker hop; **out of scope**, but `ClusterxCommand.groovy:1022` wraps a `doSthInSlots` call in it, so Task 4 must not disturb it.

### `RequestHandler` and `OneSlot` binding

- `src/main/java/io/velo/RequestHandler.java:88-108` — the worker-owned fields, all package-private / final except `trainSampleListMaxSize`:
```java
 88:    @VisibleForTesting
 89:    final SnowFlake snowFlake;
 90:
 91:    int trainSampleListMaxSize;
 92:
 93:    final CompressStats compressStats;
...
107:    final TrainSampleJob trainSampleJob;
108:    final List<TrainSampleJob.TrainSampleKV> sampleToTrainList = new CopyOnWriteArrayList<>();
```
- `src/main/java/io/velo/persist/OneSlot.java:643-656` — `setRequestHandler` (`@NotNull`, no runtime check) and `getRequestHandler` (`@Nullable`, `:652-654`).
- `src/main/java/io/velo/persist/LocalPersist.java:227-239` — `bindOneSlotIfInitialized`; the `requestHandlerArray` binding is skipped when the array is `null`, and indexes by `slot % slotWorkerOwners.length` (not by the `requestHandlerArray` length):
```java
227:    private void bindOneSlotIfInitialized(@NotNull OneSlot oneSlot) {
228:        if (slotWorkerOwners == null) {
229:            return;
230:        }
231:        int i = oneSlot.slot() % slotWorkerOwners.length;
232:        oneSlot.setOwner(slotWorkerOwners[i]);
233:        if (slotWorkerEventloopArray != null) {
234:            oneSlot.setSlotWorkerEventloop(slotWorkerEventloopArray[i]);
235:        }
236:        if (requestHandlerArray != null) {
237:            oneSlot.setRequestHandler(requestHandlerArray[i]);
238:        }
239:    }
```
- `src/main/java/io/velo/ShardOwner.java:72-77` — `check` throws on an **unbound** owner (`ownerThreadId == -1`), which is why `ShardStorage`'s guard must be null-tolerant on `ctx.owner()` (D12):
```java
72:    public void check(String what) {
73:        var currentThreadId = Thread.currentThread().threadId();
74:        if (ownerThreadId == -1 || currentThreadId != ownerThreadId) {
75:            throw new OwnershipViolationException(what, workerId, ownerThreadId, currentThreadId);
76:        }
77:    }
```

### The static helpers that must move from `BaseCommand` to `ShardContext`

- `src/main/java/io/velo/command/LGroup.java:431` `public static RedisList getRedisList(SlotWithKeyHash, BaseCommand)`; `:440, 447` `static void saveRedisList(RedisList, SlotWithKeyHash, BaseCommand, DictMap[, long])`.
- `src/main/java/io/velo/command/SGroup.java:1193` `public static RedisHashKeys getRedisSet(SlotWithKeyHash, BaseCommand)`; `:1202, 1211, 1221` `static void saveRedisSet(RedisHashKeys, SlotWithKeyHash, BaseCommand, DictMap[, boolean][, long])`.
- `src/main/java/io/velo/command/ZGroup.java:677` `static RedisZSet getRedisZSet(SlotWithKeyHash, BaseCommand)`; `:702` `static RedisZSet getRedisZSetOrSet(SlotWithKeyHash, BaseCommand)`; `:725, 732` `static void saveRedisZSet(RedisZSet, SlotWithKeyHash, BaseCommand, DictMap[, long])`.
- `src/main/java/io/velo/command/BlockingList.java:419` `public static byte[][] setReplyIfBlockingListExist(String, boolean, byte[][], BaseCommand)`.
- `src/main/java/io/velo/command/BlockingZSet.java:361` `public static void onZSetSaved(SlotWithKeyHash, BaseCommand, DictMap)`; `:400` `public static void completeIfZSetNotEmpty(..., BaseCommand, DictMap, ...)`.
- `src/main/java/io/velo/command/BGroup.java:1511, 1735, 1778, 2157, 2191, 2251` — six helpers taking `(BaseCommand baseCommand, DictMap dictMap, ...)`. **Three are `private static`** (`:1735`, `:2157`, `:2191`); the other three are `@VisibleForTesting static`, i.e. package-private and reachable from `BGroupTest` (`:1511`, `:1778`, `:2251`).
- `src/main/java/io/velo/command/HGroup.java:512, 519` `void saveRedisHashKeys(RedisHashKeys, String[, long])` and `:545, 552` `void saveRedisHH(RedisHH, SlotWithKeyHash[, long])` — **instance** methods with **21 internal callers** (`:624, 642, 886, 935, 1090, 1158, 1366, 1391, 1513, 1541, 1625, 1697, 1703, 1731, 1749, 1936, 1965, 2114, 2154, 2557, 2574`).
- `src/main/java/io/velo/command/PGroup.java:413` `getHllWithBytes` (also called at `:441, 451, 575, 642, 743`), `:496` `readHllList`, `:372` `saveHll` (also `:474, 586, 654, 762, 774`), `:382` `saveHllBytes`.
- `src/main/java/io/velo/command/LGroup.java:656` `lmpopOneKey` (also called at `:746, 755`).
- `src/main/java/io/velo/command/BGroup.java:593` `readBitopSourceValues`, `:660` `storeBitopResult` (also `:708`).
- `src/main/java/io/velo/command/GGroup.java:565` `saveRedisGeo` (also `:663, 1055`).
- `src/main/java/io/velo/command/RGroup.java:746` `moveDstCallback` (called from `BlockingList:477/523` and `RGroup:1077`), `:906` `checkDstTypeOnDstWorker`, `:937` `popFromSource`, `:1074` `pushToDestination`, `:318` `randomKeyInOneSlot`.
- `src/main/java/io/velo/command/DGroup.java:500` `byte[] dumpBytes(CompressedValue, SlotWithKeyHash)` — an **instance** method that takes **no** `BaseCommand`; its caller is `MGroup:682` through the `from(this)` copy built at `MGroup.java:622-623`, so the migration must make it `static` (or add a static `ShardContext` overload).
- `src/main/java/io/velo/command/KGroup.java:161` `private static ArrayList<String> collectMatchedKeys(OneSlot, String, int, long)` — already `static` and already takes `OneSlot`, which is why `KGroup:107` is C0.
- `src/main/java/io/velo/command/ZGroup.java:747` — `saveRedisZSet`'s `BaseCommand` overload calls `BlockingZSet.onZSetSaved(slotWithKeyHash, baseCommand, dictMap)`. **This is the forward reference Round 1 found:** the `ShardContext` overload of `saveRedisZSet` (Task 8) cannot compile until `onZSetSaved` has a `ShardContext` overload, so Task 8 owns both.

### `MyRDBVisitorEventListener` — the densest capture

- `src/main/java/io/velo/command/MyRDBVisitorEventListener.java:33` — the class is **not** a `BaseCommand` subtype, which is why the corrected `R1` rule needs the "declares a `BaseCommand`-typed field" clause:
```java
33: public class MyRDBVisitorEventListener implements EventListener {
```
- `src/main/java/io/velo/command/MyRDBVisitorEventListener.java:34-63` — the listener holds the origin `LGroup` plus an `HGroup` built by `from(lGroup)`, and a parse-thread-only `promises` list:
```java
34:    private final LGroup lGroup;
35:    private final HGroup hGroup;
41:    private RedisList listAccumulator;
43:    private final ArrayList<Promise<Void>> promises = new ArrayList<>();
...
62:    private final LocalPersist localPersist = LocalPersist.getInstance();
63:    private final DictMap dictMap = DictMap.getInstance();
```
- `src/main/java/io/velo/command/MyRDBVisitorEventListener.java:45-51` — the javadoc that makes `promises` single-threaded by contract, which is why Task 10 does not need a concurrent list:
```java
45:    /**
46:     * @return the promise of every write submitted so far, in submission order; the list is only touched by the
47:     * thread running the rdb parse loop
48:     */
49:    public @NotNull List<Promise<Void>> getPromises() { return promises; }
```
- `src/main/java/io/velo/command/LGroup.java:1220-1230` — `new MyRDBVisitorEventListener(this)` and `Promises.all(eventListener.getPromises())` after `r.close()`, so the whole fan-out is already promise-aggregated (Bug 97.1 `c5b741f0`).
- `MyRDBVisitorEventListener.java:122` and `:148` dispatch to the **parent key's** `oneSlot` (resolved at `:78`), not to `localPersist.oneSlot(slotWithKeyHashThisField.slot())` — a pre-existing defect that Task 10 must not silently "fix"; the migration keeps the same target slot.
- `MyRDBVisitorEventListener.java:126` and `:153` call `hGroup.saveRedisHashKeys(rhk, key)` with an always-empty `rhk` (bug 98.1), which reduces to `removeDelay(h_k_{key})`; Task 10 preserves that.

### The capture-check substrate (spike de-risked)

- `src/main/java/io/velo/tools/TestFieldAccessCheck.java:25-30` — the **core** shaded ASM classes are already imported, so `ClassReader` needs no new dependency and reads this repo's class-file major 65:
```java
25: import groovyjarjarasm.asm.ClassReader;
26: import groovyjarjarasm.asm.ClassVisitor;
27: import groovyjarjarasm.asm.FieldVisitor;
28: import groovyjarjarasm.asm.MethodVisitor;
29: import groovyjarjarasm.asm.Opcodes;
30: import groovyjarjarasm.asm.Type;
```
  **`groovyjarjarasm.asm.tree` and `groovyjarjarasm.asm.tree.analysis` are NOT imported anywhere in this repo**, and `tree.analysis` does not exist in `groovy-5.1.3.jar` at all (measured: 39 `tree/` entries, 0 under `tree/analysis/`). Revision 1's claim that the analysis package was "already used by `TestFieldAccessCheck`" was wrong on both halves; `SlotHubCaptureCheck` therefore hand-rolls attribution on `tree` (D4 option A).
- `src/main/java/io/velo/tools/TestFieldAccessCheck.java:31-64` — the Groovy AST half is already imported too (`ClassCodeVisitorSupport` at `:31`, `ClassNode` `:32`, `CompilerConfiguration` `:62`, `SourceUnit` `:64`).
- `scripts/test_field_access_check.sh` is **102** lines; the invocation shape the new script mirrors is: compile `:compileJava` if the tool class is missing or stale, locate `groovy-*.jar` in `build/libs/lib` or the Gradle cache, then `exec java -cp "$PROJECT_DIR/build/classes/java/main:$GROOVY_JAR" io.velo.tools.TestFieldAccessCheck ...`. Note that classpath carries **no ActiveJ and no slf4j**, so the new tool must resolve the `BaseCommand` hierarchy by **reading class files**, never by loading classes.
- `build.gradle:154-155` — the whole test dependency set; no ByteBuddy, no ArchUnit, no Objenesis:
```groovy
154:    testImplementation group: 'org.openjdk.jol', name: 'jol-core', version: '0.17'
155:    testImplementation group: 'org.spockframework', name: 'spock-core', version: '2.4-groovy-5.0'
```
- `build.gradle:62-64` — the Phase 1 follow-up 3 fix, so **no `-I` init script is needed**:
```groovy
62: tasks.withType(GroovyCompile).configureEach {
63:     groovyOptions.forkOptions.memoryMaximumSize = '4g'
64: }
```
- `build.gradle:42` — `src/test/java` **is** a configured test java source dir, so a Java fixture needs no build change.
- `build.gradle:57` + `config.groovy:2` — `@CompileStatic` is applied to `compileGroovy` only (`groovyOptions.configurationScript = file("config.groovy")`), **not** to `compileTestGroovy`. That is why Groovy test lambdas compile to inner classes / dynamic call sites rather than `LambdaMetafactory` indy sites.
- `build.gradle:169-179` — `useJUnitPlatform()` (`:170`), `maxHeapSize = '8G'` (`:172`), `forkEvery = 1` (`:174`), `testLogging { showStandardStreams = true }`. `forkEvery = 1` means a fresh JVM per test class, so a `ThreadLocal` leak inside one spec class is bounded but a static leak is not — the ratchet spec must be order-independent and read-only.
- Round 1 measurement: **zero** `lambda$` synthetic methods and **zero** `LambdaMetafactory` references exist anywhere under `build/classes/groovy/test` (400+ classes), including for a Java-style lambda such as `LocalPersistTest.groovy:217` (`oneSlot.asyncCall(() -> 42L)`), where `asyncCall` appears in the compiled class only as a string constant. **A Groovy fixture therefore cannot exercise the ASM rule**; the ASM fixture must be Java.

### Test infrastructure

- `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy` is **189** lines. Constructor at `:42`; `runOnWorker(int, Closure)` at `:131`; `runOnForeignThread(Closure)` at `:157`; `stop()` at `:180`. Owners are bound on the loop thread with `execute` plus a latch; `SnowFlake[]` / `RequestHandler[]` / `TaskRunnable[]` are built and `snowFlake` / `trainSampleJob` / `compressStats` are bound to the owner at `:85-87`; then the 6-arg `initSlots`, `initSlotRuntimeBindings(loops, handlers, owners)` (`:105`), `initSlotTaskRunnables`, `BlockingList` / `BlockingZSet.initBySlotWorkerOwners`, `AclUsers`, `startIndexHandlerPool`, `SocketInspector` plus `setSocketInspector`, and `STATIC_GLOBAL_V.slotWorkerOwners`.
- `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy:88-92` — it wires each `TaskRunnable`'s loop and handler but does **not** `arm(...)`, so no background `doTask` runs during a spec; without that wiring `TaskRunnable.addOneSlotIfCharged` overwrites each slot's `slotWorkerEventloop` / `requestHandler` with `null`.
- `src/test/groovy/io/velo/OwnershipViolationTest.groovy:24, 39, 54, 69, 83, 100, 125, 161` — the 8 Phase 1 specs; the harness is used by this class only. The ad-hoc slot-binding assertion is at `:167-168` and covers **only** `getSlotWorkerEventloop() != null` — there is no `getRequestHandler()` assertion anywhere in that spec, so Task 13's `assertEverySlotBound()` adds a genuinely new half.
- The 12 `initSlotRuntimeBindings` test call sites in 5 files (D3) — none binds a real `RequestHandler`; `LocalPersistTest:717` passes `(ShardOwner[]) null`.
- Test-tree call sites of the four helpers that Task 12 must handle: `OneSlotTest.groovy:120, 121, 136, 137, 438, 447, 474, 481, 490`; `LocalPersistTest.groovy:217, 254, 265, 550`; and `dyn/test/io/velo/command/ClusterxCommandTest.groovy:2274, 2279`, where an anonymous `OneSlot` subclass **`@Override`s** `asyncCall` and calls `super.asyncCall(supplierEx)`.
- Existing suite sizes (Spock method counts, for the D3 conversion estimate): `AGroupTest` 10, `BGroupTest` 26, `BlockingListTest` 13, `BlockingZSetTest` 10, `CGroupTest` 7, `DGroupTest` 12, `EGroupTest` 7, `FGroupTest` 4, `GGroupTest` 13, `HGroupTest` **30** (R3-N15 b — 57 was the executed count), `IGroupTest` 12, `KGroupTest` 3, `LGroupTest` 17, `MGroupTest` 8, `PGroupTest` 17, `RGroupTest` 12, `SGroupTest` 29, `ZGroupTest` 14, `ZGroupPart2Test` 18, `BaseCommandTest` 25, `SocketInspectorTest` 19, `DictMapTest` 6, `LocalPersistTest` 20, `OneSlotTest` 45, `ClusterxCommandTest` 33, `ManageCommandTest` 12, `InfoCommandTest` 11.
- Test FQCNs verified to resolve under `:test` (Gradle `--tests` takes class-name patterns, not paths): `dyn/test/io/velo/command/*.groovy` are `package io.velo.command` and `src/test/groovy/io/velo/metric/` is `package io.velo.metric`, so the strings are `io.velo.command.ClusterxCommandTest`, `io.velo.command.ManageCommandTest`, `io.velo.command.InfoCommandTest`, `io.velo.metric.SimpleGaugeTest`.

### Groovy hand-off sites

- `dyn/src/io/velo/command/ClusterxCommand.groovy:585` — `oneSlot.asyncCall(SupplierEx.of { ... })`; the closure reads `oneSlot`, `exportMigratingSlotShard` and `log`. The helper argument is a `MethodCallExpression` (`SupplierEx.of(...)`) **wrapping** the `ClosureExpression`, so the AST rule must descend one level deeper than a direct closure argument.
- `dyn/src/io/velo/command/ClusterxCommand.groovy:698` — `oneSlot.asyncRun(RunnableEx.of { oneSlot.readonly = false })`, same wrapping.
- `dyn/src/io/velo/command/ClusterxCommand.groovy:1024` — `localPersist.doSthInSlots(oneSlot -> { oneSlot.flush(); return true }, resultList -> { OK })`; the aggregator calls `unwrapCompletionException` (an enclosing-class method) but runs on the caller reactor, so it is `R1`-exempt.
- `dyn/src/io/velo/command/ClusterxCommand.groovy:1291-1500` — `setslot()`. Every name the two hand-off closures reference is declared as a **local** in that method: `toClientSlot` `:1301`, `nodeId` `:1302`, `clusterVersion` `:1303`, `multiShard` `:1305`, `innerSlot` `:1334`, `isMySelfNodeChargeThisInnerSlot` `:1343`, `toMasterNode` `:1351`, `oneSlot` `:1356`, `asyncReply` `:1360`, `Closure applyCutover` `:1405`, `shardHasReplica` `:1487`. **`mutateMetadata` is itself a local `Closure<Reply>` declared at `:1368`** and is called only at `:1408` and `:1474`, both **inside `.whenComplete`** — never inside a helper argument. **Correction from Round 2 (R2-N14 d):** Revision 1's instruction to "make `mutateMetadata()` a `private static` method" is withdrawn — there is no enclosing method to convert, and no conversion is needed for `R1`. `applyCutover`'s body calls owner-checked `OneSlot` methods — `detachUpstream` (`OneSlot.java:582-583`, `checkOwner()` at `:583`), `closeReplicationForRelease` (`:606-607`) and `flush` (`:2500`, `checkOwner()` at `:2511`) — so `applyCutover` **must keep running on the slot owner**; moving it to `.whenComplete` would raise `OwnershipViolationException` and move a `MultiShard` mutation across threads.
- `dyn/src/io/velo/command/ManageCommand.groovy:610, 690, 1078, 1131` and `dyn/src/io/velo/command/InfoCommand.groovy:371` — as tabulated in the per-site inventory. `ManageCommand:610/690/1078` use bare `() -> { }` lambdas, a **third** Groovy shape distinct from `SupplierEx.of` / `RunnableEx.of`.
- `dyn/src/io/velo/command/ManageCommand.groovy:708-711` — the per-request, **unbound** `TrainSampleJob`, which must stay unchecked (Phase 1 Task 7).

### `IndexHandler` (D6)

- `src/main/java/io/velo/persist/index/IndexHandler.java:15-17` — the comment "only a test to give an example, extend velo support other persist system" and `@BetaExtend` at `:16`; `long threadIdProtectedForSafe = -1;` at `:28`; `asyncRun` at `:37-49` branches on it (`:39`) and never throws.
- `src/main/java/io/velo/persist/index/IndexHandlerPool.java:132-137` — `run(byte, Consumer<IndexHandler>)` delegates to `indexHandler.asyncRun` (`:134`); **no production caller** (`rg 'getIndexHandlerPool\(\)\s*\.\s*run|indexHandlerPool\s*\.\s*run' src dyn` returns no hits; the only caller is `src/test/groovy/io/velo/persist/index/IndexHandlerPoolTest.groovy:23`).

### Retained `BaseCommand`-taking overloads, and the byPass + cross-slot spec family (added in Revision 3)

- `src/main/java/io/velo/command/BlockingZSet.java:31` — `public class BlockingZSet {` — **not** a `BaseCommand` subclass, so a static method there cannot reach `protected` members of a `BaseCommand` parameter.
- `src/main/java/io/velo/command/BlockingZSet.java:361-384` — `onZSetSaved(SlotWithKeyHash, BaseCommand, DictMap)` contains its own hand-off, which is the `R2` site Revision 2 assigned to Task 9:
```java
361:    public static void onZSetSaved(BaseCommand.SlotWithKeyHash slotWithKeyHash,
362:                                   BaseCommand baseCommand, DictMap dictMap) {
...
384:            oneSlot.asyncExecute(() -> completeIfZSetNotEmpty(slotWithKeyHash, keyBytes, baseCommand, dictMap, one));
```
- `src/main/java/io/velo/command/ZGroup.java:725-748` — the `BaseCommand` saver that calls it; the two `BaseCommand` overloads are `:725` (4-arg) and `:732` (5-arg):
```java
747:        BlockingZSet.onZSetSaved(slotWithKeyHash, baseCommand, dictMap);
```
- `src/main/java/io/velo/command/RGroup.java:610-656` — `RESTORE`'s `RDBCallback`, the permanent same-thread caller of the retained overloads: `LGroup.saveRedisList(rl, slotWithKeyHash, _rGroup, dictMap, finalExpireAt)` at `:618`, `SGroup.saveRedisSet(rhk, slotWithKeyHash, _rGroup, dictMap, false, finalExpireAt)` at `:623`, `ZGroup.saveRedisZSet(rz, slotWithKeyHash, _rGroup, dictMap, finalExpireAt)` at `:628`, plus `hGroup.saveRedisHH(rhh, slotWithKeyHash, finalExpireAt)` at `:638` and `hGroup.saveRedisHashKeys(rhk, Wal.keyString(keyBytes), finalExpireAt)` at `:653`.
- `src/main/java/io/velo/command/BGroup.java:2251-2290` — the `@VisibleForTesting static` `completeIfZSetNotEmpty(..., BaseCommand, DictMap, one)` whose last statement is `ZGroup.saveRedisZSet(rz, slotWithKeyHash, baseCommand, dictMap)` at `:2290`; `BGroupTest` calls it from 11 sites.
- `src/main/java/io/velo/command/LGroup.java:953` — `BlockingList.setReplyIfBlockingListExist(key, addFirst, valueBytesArr, this)`, the third caller of that helper; `BlockingList.java:400` and `:405` are its two `@TestOnly` wrappers, which pass `null`.
- `src/main/java/io/velo/command/LGroup.java:431, 440, 447` (`getRedisList` / two `saveRedisList`), `SGroup.java:1193, 1202, 1211, 1221` (`getRedisSet` / three `saveRedisSet`), `ZGroup.java:677, 702, 725, 732` — the eight retained overloads, each of which must become a one-line delegate (D13).
- `src/main/java/io/velo/command/HGroup.java:512, 519, 545, 552` — `saveRedisHashKeys` / `saveRedisHH` are **instance** methods taking **no** `BaseCommand`; their callers are `RGroup.java:638`, `:653` and `MyRDBVisitorEventListener.java:113, 127, 139, 154`. They stay instance methods; Task 10 only **adds** two `ShardContext` overloads (R3-N13 b, d).
- `src/main/java/io/velo/BaseCommand.java:838-839`, `:978`, `:984` — the `byPassGetSet` branches inside `getCv` and `getValueBytesByCv` that every cross-slot lambda inherits today:
```java
838:        if (byPassGetSet != null) {
839:            bufOrCompressedValue = byPassGetSet.getBuf(slot, key, s.bucketIndex, s.keyHash);
...
978:            if (slotWithKeyHash != null && byPassGetSet == null) {
```
- `src/test/groovy/io/velo/command/SGroupTest.groovy:1734-1747` — the byPass + cross-slot spec that R3-N2's missing `bypass` would break:
```groovy
1734:        def crossSGroup = new SGroup(null, null, null)
1735:        crossSGroup.from(BaseCommand.mockAGroup())
1736:        crossSGroup.byPassGetSet = dstStore
1737:        crossSGroup.crossRequestWorker = true
1739:        def okAsync = crossSGroup.execute('sdiffstore dst src1 src2')
1743:        okReply instanceof IntegerReply
1744:        (okReply as IntegerReply).integer == 1
```
  Twelve files set **both** `byPassGetSet` and `crossRequestWorker = true` (measured): `SGroupTest`, `DGroupTest`, `BGroupTest`, `PGroupTest`, `MGroupTest`, `CGroupTest`, `GGroupTest`, `EGroupTest`, `RGroupTest`, `ZGroupPart2Test`, `LGroupTest`, `ZGroupTest`; `ZGroupPart2Test.groovy:684-685` is the `ZRANGESTORE` twin.
- `src/main/java/io/velo/command/BlockingList.java:216, 275, 291` — `private static volatile Inner[] inners;`, `private static Inner getInnerOrNull()`, `private static Inner getInner()`: nothing outside the class can obtain the current worker's `Inner`, so `RGroupMoveChainThreadTest` needs the `@TestOnly` accessor R3-N4 requires.
- `src/main/java/io/velo/command/RGroup.java:971-998` and `:1012-1066` — the blocking branch is **not** reachable from a missing-source `BLMOVE`: `moveBlock` calls `doBlockWhenMove` **inline** when `cvSrc == null` (`:976-977`) or `size == 0` (`:988-989`), and only reaches `moveBlockCrossWorker` (`:997`) with a non-empty source; inside hop 2 the blocking branch (`:1042-1055`) runs only when `popFromSource` returns `null` there:
```java
 997:        return moveBlockCrossWorker(srcSlotWithKeyHash, dstSlotWithKeyHash, srcLeft, dstLeft, timeoutSeconds, reqSocket);
...
1034:            srcOneSlot.asyncExecute(() -> {
1039:                    memberValueBytes = popFromSource(srcSlotWithKeyHash, srcLeft);
1042:                if (memberValueBytes == null) {
1044:                    var blockingReply = doBlockWhenMove(srcSlotWithKeyHash.rawKey(), srcLeft, timeoutSeconds,
```
- `src/main/java/io/velo/BaseCommand.java:1017` / `SGroup.java:1017, 1019` — single-slot `SET` reaches `set(valueBytes, slotWithKeyHash, 0, expireAt)`, so Task 3's wrapper's `servicesSnapshot()` + `ShardContext` allocation is on the single-slot hot path (R3-N9); `SGroup.java:988, 996` is the `GET` twin (`getCv` / `getValueBytesByCv`).
- `src/main/java/io/velo/BaseCommand.java:232, 234-237, 259-262, 752-757, 118, 128, 131, 299` — the members D13 must expose: `protected final DictMap dictMap` with the existing `@TestOnly public DictMap getDictMap()` precedent, `protected short slotNumber` with `@TestOnly public short getSlotNumber()`, `private ByPassGetSet byPassGetSet` with only `@TestOnly public void setByPassGetSet(...)` (**no getter**), `public ITcpSocket getSocket()`, `protected ITcpSocket socket`, `protected final boolean isXGroup`, `protected BigStringNoMemoryCopy bigStringNoMemoryCopy`.
- `src/main/java/io/velo/persist/LocalPersist.java:324-345` — `@TestOnly public void addOneSlot(short slot, @NotNull Eventloop eventloop)` builds `new OneSlot(slot, eventloop)` and `setOwner(ShardOwner.forTestThreadId(0, eventloop.getEventloopThread().threadId()))`, so it **does** set `slotWorkerEventloop`; `:664-667` `fixSlotThreadId` sets **only** the owner. A spec that calls `resetForTest()` + `initSlots` and neither of these leaves `slotWorkerEventloop` null, and `OneSlot.java:696-705`'s non-reactor branch then NPEs (R3-N10 b).
- `src/main/java/io/velo/SocketInspector.java:88-98` and `src/main/java/io/velo/VeloUserDataInSocket.java:87-89` — the LSN specs' three preconditions (R3-N10 c): `updateLastSetLsn` returns silently when `socket == null` or the socket carries no `VeloUserDataInSocket`; `recordLastLsn(slot, lsn)` merges into `lastLsnBySlot`; and `BaseCommand.java:1393-1395` requires `oneSlot.getSeqBinlog() != null && oneSlot.getDynConfig().isBinlogOn()`.
- `src/main/java/io/velo/command/XGroup.java:77` — the only `RequestHandler`-typed formal in `src/main/java/io/velo/command/`; `XGroup` has no hand-off site, so extending `R1` clause 2 to `RequestHandler` leaves the 62 baseline unchanged.
- `src/test/groovy/io/velo/persist/OneSlotTest.groovy:121, 137, 438, 447, 474, 481, 490` — the Groovy **brace** form (`oneSlot2.asyncRun { println 'async run' }`, `oneSlot.asyncExecute { ... }`, `oneSlot.asyncCall { ... }`), which a `(`-anchored grep does not match (R3-N13 c); `:120, 136` are the parenthesised form.
- `rg -n 'prepareLocalPersist' src/test dyn/test` → **174** call sites in **31** files (R3-N15 a, correcting "roughly 200"); `rg -c "^    def 'test" src/test/groovy/io/velo/command/HGroupTest.groovy` → **30** feature methods (R3-N15 b, correcting 57).
- `src/main/java/io/velo/SocketInspector.java:1040`, `src/main/java/io/velo/MultiWorkerServer.java:519`, `:1268-1271` — three socket-close hops that capture only the socket / locals, now listed in "Out of scope (explicit)" (R3-N15 c).

---

## TDD strategy for a behaviour-preserving refactor

Migrating `oneSlot.asyncCall(lambda)` to `SlotHub.invoke(slot, ctx -> ...)` is **behaviour-preserving by construction**, so a behavioural red test does not exist. The red is the **capture-check ratchet**, a real mechanical assertion about the code.

### `R1` — the corrected rule (bytecode-decidable)

Round 1 proved that the naive formulation ("the implementation method's **first declared parameter** is a `BaseCommand` subtype") cannot work: javac emits an **instance** synthetic method when a lambda captures `this`, so `this` is the receiver, never a declared parameter (`PGroup.lambda$pfcount$1(java.util.List)`, `BGroup.lambda$popOtherKeyAsync$9(SlotWithKeyHash, boolean, byte[])`). It also proved that "the enclosing call targets a helper" is not adjacency-decidable (`RGroup:301` stores `this::randomKeyInOneSlot` in a local before passing it). **Round 3 (R3-N8) corrected the bytecode facts:** `RGroup.randomkey()` is `91: aload_0` / `92: invokedynamic` (BSM `REF_invokeVirtual RGroup.randomKeyInOneSlot`, kind 5) / `97: astore_2` / `102: aload_2` / `108: invokevirtual doSthInSlots` — one indy stored in local slot 2, loaded later, plus a second indy for the aggregator; and `BlockingList.setReplyIfBlockingListExist` has **one** indy before each of its two `asyncExecute` calls (`296: invokedynamic` → `301: invokevirtual asyncExecute`, and `641: invokedynamic` → `646: invokevirtual asyncExecute`) — Revision 1's "two indy sites before one `asyncExecute`" was wrong about the bytecode (the second indy it counted is `promise.asyncReply::complete` inside the synthetic `lambda$setReplyIfBlockingListExist$0`). The outcome is unchanged; the description is now accurate.

**The rule Task 1 implements:**

1. **Attribution (D4 option A — a hand-rolled worklist dataflow on the shaded `tree` package).** `groovyjarjarasm.asm.tree.analysis` does **not** exist in `groovy-5.1.3.jar` (measured: 39 `tree/` entries, **0** under `tree/analysis/`), so `Analyzer` / `Interpreter` are **not** used. The tool reads each method as a `groovyjarjarasm.asm.tree.MethodNode` — **`new ClassReader(bytes).accept(classNode, 0)`** (Revision 2's `ClassNode.accept(new ClassReader(bytes))` was inverted; `ClassReader` is not a `ClassVisitor`, R3-N8 iii) — and analyses it as a **worklist over basic blocks**, not a single linear pass:
   - **Abstract value:** each operand-stack slot and each locals slot holds the **set of `InvokeDynamicInsnNode` sites** that produced it (plus the site's captured-argument types, for clause 2).
   - **Transfer:** `VarInsnNode` stores into / loads from a locals slot; `InsnNode` / `MethodInsnNode` / `InvokeDynamicInsnNode` pop and push by descriptor; `MultiANewArrayInsnNode` / `LdcInsnNode` / `FieldInsnNode` push a fresh "unknown" value.
   - **Merge:** a block's entry state is the **union** of the exit states of all its predecessors. **Exception-handler labels are merge points whose incoming operand stack is empty** (only locals are unioned), because a handler frame has an empty stack. **Back edges matter:** a local written at the bottom of a loop and read at its top is only decidable with a worklist — a single linear pass walks the body before the back edge arrives and would miss it (R3-N8 ii). The worklist iterates to a fixpoint over a finite lattice (sets of indy sites within one method), so it terminates.
   - **Lambda sites only:** an `InvokeDynamicInsnNode` counts as a lambda / method-reference site **only** when its bootstrap method is `java/lang/invoke/LambdaMetafactory.metafactory` or `altMetafactory`. Other indys — measured: `IGroup.class` carries ~20 `makeConcatWithConstants` sites (`#0:makeConcatWithConstants:(I)Ljava/lang/String;` … `#19`) — have no `implMethod` `Handle` and are ignored (R3-N8 i).
   - **Attribution:** when an `INVOKEVIRTUAL` / `INVOKEINTERFACE` / `INVOKESTATIC` whose owner + name is in the **hand-off-helper set** is reached, pop its arguments by descriptor and attribute each argument position to the indy sites currently on the stack at that position. This is what makes `RGroup.randomkey()` (indy stored by `astore_2`, loaded by `aload_2`) decidable.
   - **Stated limits (R3-N8):** a function value that passes through an **array, a list, or a field** before reaching a helper is not tracked (the tracker is value-based, not points-to). Swept: **no** such shape exists in the 22 command groups today (74 of 74 non-`doSthInSlots` helper arguments are attributed directly on the operand stack; the 3 `doSthInSlots` calls are the only ones with two `Function` indys, and exactly one of them — `RGroup.randomkey()` — stores its per-slot function in a local). Task 1 Step 5 must state this limit in the tool's output.
   - The helper set is `OneSlot.asyncCall` / `asyncRun` / `asyncExecute`, `LocalPersist.doSthInSlots`, and — from Task 2 — `SlotHub.invoke` / `invokeAll` / `post` / `invokeFuture` / `invokeAllFuture`.
2. **Exemption by position (corrected in Revision 3, R3-N3).** Positions are 0-based. **Every argument position of every `SlotHub` entry point is checked**, with one exemption: the `ShardServices fallback` argument is a hoisted local and is subject **only** to the type allowlist (it is a value snapshot, not a crossing function). The pinned signatures are `invoke(short slot, ShardServices fallback, ShardFn<T> fn)` — `ShardFn` at **position 2**; `invokeAll(Collection<Short> slots, ShardServices fallback, ShardFn<T> fn)` — `ShardFn` at **position 2**; `post(short slot, ShardServices fallback, Consumer<ShardContext> fn, String what)` — `Consumer` at **position 2**; `invokeFuture` / `invokeAllFuture` likewise. Revision 2's rule text said "`invokeAll` and `invokeAllFuture` argument position 1 is CHECKED, because the pinned signature … has no aggregator argument" — **position 1 is the `ShardServices` argument**, so a tool written from that text would inspect the fallback and never the function, leaving all 9 `invokeAll` lambdas unchecked. Only **`doSthInSlots` argument position 1** (the aggregator) is exempt, because it genuinely runs on the caller reactor. For `asyncCall` / `asyncRun` / `asyncExecute`, argument position 0 is checked.
3. **Predicate.** A checked argument position is a violation when either:
   - the indy's `implMethod` `Handle` is **non-static** (`REF_invokeVirtual` / `REF_invokeSpecial` / `REF_invokeInterface`) and its owner class **is a `BaseCommand` subtype or declares a field whose declared type is a `BaseCommand` subtype** (the second clause is what catches `MyRDBVisitorEventListener`, which is not a `BaseCommand` but holds `lGroup` / `hGroup`); or
   - a captured dynamic argument's type is a `BaseCommand` subtype **or `RequestHandler`** and that type is not in the **type allowlist** `{DictMap, LocalPersist, Logger, ShardServices, ShardOpts}` (D9). Per R2-N10 b this clause only ever applies to a **hoisted local**: javac never emits a field value as a captured argument, so a lambda reading `this.dictMap` captures `this` and is flagged by clause 1 regardless of the allowlist. `RequestHandler` is added in Revision 3 (R3-N8); measured, the only `RequestHandler`-typed formal in `src/main/java/io/velo/command/` is `XGroup.java:77` and `XGroup` has no hand-off site, so the 62 baseline is unaffected. The four **service** types are deliberately out of scope — Phase 1 already owner-checks `SnowFlake`, `TrainSampleJob` and `CompressStats`, so `R1` is documented as a **`BaseCommand` / `RequestHandler` capture check**.
4. **Class allowlist.** An explicit, initially empty list of classes that may hand off while holding a `BaseCommand`-typed field. `MyRDBVisitorEventListener` must never enter it.
5. **Hierarchy resolution.** Supertypes and field types are resolved by **reading class files** from a configurable set of roots (`build/classes/java/main`, `build/classes/groovy/main`, and — for the fixture scan — `build/classes/groovy/test` plus `build/classes/java/test`). The tool never loads a class, because `scripts/slot_hub_capture_check.sh`'s classpath carries no ActiveJ and no slf4j.
6. **Reader version.** Only the **shaded** `groovyjarjarasm.asm.ClassReader` is used: it reads this repo's class-file major **65**, whereas the unshaded `asm-9.4` / `asm-analysis-9.2` in `build/libs/lib` throw `Unsupported class file major version 65` (ASM ≥ 9.5 required) and are not on the script's `-cp` anyway (R2-N1).

### `R2` — the helper rule

No call to a deprecated hand-off helper (`OneSlot.asyncCall` / `asyncRun` / `asyncExecute`, `LocalPersist.doSthInSlots`) may remain in `src/main` or `dyn/src`, `persist/index/` excluded. Baseline **87**. `R2` is a plain source scan (no bytecode needed) and is the rule that makes the C0 sites' migration observable.

### `R1` / `R2` for Groovy

`dyn/src` closures never produce a `LambdaMetafactory` site (Groovy emits inner classes; `config.groovy`'s `@CompileStatic` applies to `compileGroovy` only for `src/main/groovy` + `dyn/src`, and the helper call still goes through a Groovy indy/`IndyInterface` bootstrap), so the ASM half cannot see them. The Groovy half is an **AST** rule over `dyn/src/**/*.groovy`:

- for every `MethodCallExpression` whose method name is in the helper set, **descend recursively through any `Expression` wrapper** — nested `MethodCallExpression` arguments (this is what reaches the closure inside `SupplierEx.of { }` / `RunnableEx.of { }`), **`CastExpression`** (this is what reaches `{ ctx -> ... } as ShardFn`, the only shape Task 11 produces — R3-N7), `TupleExpression`, `ClosureListExpression`, and local `Closure` variables referenced by name (this is what reaches `applyCutover`);
- **identify the crossing function by its position in the pinned signature**, not by "the last argument": `SlotHub.invoke` / `invokeAll` / `invokeFuture` / `invokeAllFuture` carry it at **position 2** and `SlotHub.post` at **position 2** (R3-N3); `doSthInSlots` at position 0, with position 1 (the aggregator) exempt;
- flag any `PropertyExpression` / `MethodCallExpression` / `VariableExpression` resolving to a `FieldNode` or `MethodNode` of the enclosing `ClassNode`, excluding the allowlist `{dictMap, localPersist, log}`;
- **Name resolution (added in Revision 2, R2-N16):** a parsed `SourceUnit` AST is unresolved — `VariableExpression.getAccessedVariable()` is `null` — so the rule runs a **`org.codehaus.groovy.control.ResolveVisitor` pass** over the `ModuleNode` before visiting, and additionally tracks local-scope declarations the way `TestFieldAccessCheck` already does (`src/main/java/io/velo/tools/TestFieldAccessCheck.java:1818-1825`, which records a `DeclarationExpression`'s variable name and inferred type in a `varTypes` map). A name that resolves to neither a local declaration nor a `FieldNode` / `MethodNode` of the enclosing `ClassNode` is not flagged.

**The Groovy `R1` baseline is measured, not asserted — and Round 2 (R2-N16) makes it almost certainly 0.** Every name the `ClusterxCommand.setslot()` closures reference is a local (`:1301, :1302, :1303, :1305, :1334, :1343, :1351, :1356, :1360, :1405, :1487`), `mutateMetadata` is a local `Closure<Reply>` (`:1368`) called only inside `.whenComplete` (`:1408`, `:1474`) — never inside a helper argument — and `ManageCommand.groovy:610-612, 690-693, 1078` reference locals, `log` and `LocalPersist.instance`. So Task 11's red is the **`R2` assertion only**; the Groovy `R1` rule is exercised by the fixture, not by a production red. Task 1 records the measured number and Task 11 states this explicitly.

### The ratchet spec

`io.velo.SlotHubCaptureCheckTest` asserts **per-file** `R1` and `R2` counts. A migration task's red step is that spec failing with, for example, "expected 0 `R2` violations in `io.velo.command.BGroup` but found 12"; its green step is the same spec passing **plus** the group's existing suite passing unchanged. The spec must be order-independent inside its own class (`forkEvery = 1`, `build.gradle:174`) and read-only.

**The two baseline specs are named for what they scan (R3-N12).** Revision 2 called them `test baseline r1 count for java sources` / `test baseline r2 count for java sources` while the `R2` numbers they assert (87 → 79 → … → 1 → 0) **include the 10 `dyn/src` sites** — a Java-only `R2` would run 77 → 72 → 71 → 60 → 47 → 27 → 11 → 1 → 1 → 0, and Task 11 lowers the "java baseline" from 8 to 1 purely through Groovy sites. They are renamed `test baseline r1 count for all sources` (the Java bytecode scan plus the Groovy AST scan) and `test baseline r2 count for all sources` (`src/main` + `dyn/src`), and every task's "lowers the java baselines" step is renamed "lowers the baselines".

---

### Task 1: Capture-check spike — `SlotHubCaptureCheck` (shaded ASM core + `tree` for Java, recursive AST for Groovy), the fixtures, and the baseline

**Files:**
- Create: `src/main/java/io/velo/tools/SlotHubCaptureCheck.java`
- Create: `scripts/slot_hub_capture_check.sh`
- Create: `src/test/java/io/velo/SlotHubCaptureFixture.java` — **Java, not Groovy**: Round 1 measured zero `lambda$` methods and zero `LambdaMetafactory` references in the whole compiled Groovy test tree, so a Groovy fixture cannot make the ASM rule go red. `build.gradle:42` already configures `src/test/java`, so no build change.
- Create: `src/test/groovy/io/velo/SlotHubCaptureGroovyFixture.groovy` — a separate fixture for the AST half only, compiled into `build/classes/groovy/test` and scanned as **source** from a fixture directory.
- Create: `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy`
- Reference: `src/main/java/io/velo/tools/TestFieldAccessCheck.java:25-30` (core shaded ASM imports) and `:31-64` (Groovy AST imports), `:1818-1825` (local-scope declaration tracking to reuse), `scripts/test_field_access_check.sh` (102 lines; invocation shape), `docs/plans/2026-12-02-thread-ownership-model-design.md:255, 390`, **D4 option (A)**, D9, and the corrected `R1` rule above

**Step 1: Write the failing test.** `SlotHubCaptureCheckTest.groovy`, Spock methods:
`test java fixture lambda capturing this is rejected`,
`test java fixture bound method reference capturing this is rejected`,
`test java fixture lambda capturing only locals is accepted`,
`test java fixture unbound method reference is accepted`,
`test java fixture capturing a base command local is rejected`,
`test java fixture capturing an allowlisted type is accepted`,
`test java fixture capturing lambda passed to invoke all is rejected`,
`test java fixture method reference stored in a local then passed is rejected` (R3-N8),
`test java fixture lambda stored in a local across a branch merge is rejected` (R3-N8),
`test java fixture string concat indy in the same method is accepted` (R3-N8),
`test groovy fixture closure inside supplier ex of is rejected`,
`test groovy fixture closure referencing a local closure variable is rejected`,
`test groovy fixture closure cast to shard fn is rejected` (R3-N7),
`test do sth in slots aggregator position is exempt`,
`test baseline r1 count for all sources`,
`test baseline r2 count for all sources`.
The Java fixture is a `BaseCommand` subclass whose methods hand off through `OneSlot.asyncCall` / `asyncRun` / `asyncExecute` / `LocalPersist.doSthInSlots` in five shapes (capturing lambda, capturing bound method reference, non-capturing lambda, unbound method reference, lambda capturing a `BaseCommand`-typed local) plus one lambda capturing an allowlisted type, plus **one capturing lambda passed to a `SlotHub.invokeAll`-shaped method** — a **three**-argument method whose crossing function is at **position 2**, matching the real pinned signature. This is the R3-N3 regression guard: Revision 1 exempted `invokeAll` position 1 (blind to all 8 migrated `doSthInSlots` sites plus `cleanUpAsync`), and Revision 2 said "position 1 is checked" while the `ShardFn` is at position 2 — so a two-argument fixture would have passed against a tool that inspects the wrong position. **Three further shapes cover R3-N8's under-specified attribution:** a `this::method` reference stored in a local (`astore_2`) and passed later (rejected — the `RGroup.randomkey()` shape); a capturing lambda stored in a local and read after a branch merge, so only the worklist reaches it (rejected — the back-edge / merge case); and a `makeConcatWithConstants` indy in the same method as a non-capturing hand-off (accepted — the `IGroup.ingest_sst` shape, which must not be mistaken for a lambda). The spec scans `build/classes/java/test` + `build/classes/groovy/test` + `build/classes/java/main` + `build/classes/groovy/main` with `--only io.velo.SlotHubCaptureFixture`. The Groovy fixture gains a **third** shape, `{ ctx -> <enclosing member> } as <LocalFn>` passed to a fixture-local `invoke` (R3-N7).

**Neither fixture may name a Task 2 / Task 3 type (R4-N2 a) — that is a forward reference that breaks `:compileTestJava` and `:compileTestGroovy` in Task 1.** `build.gradle:40-49` compiles `src/test/java` with `:compileTestJava` and `src/test/groovy` + `dyn/test` with `:compileTestGroovy`; `ShardServices`, `ShardFn` and `SlotHub` are created in **Task 2** and `ShardOpts` / `ShardStorage` in **Task 3**, so a fixture that writes `(Collection<Short>, ShardServices, ShardFn<T>)` or `{ ctx -> ... } as ShardFn` / `SlotHub.invoke(...)` cannot compile in Task 1. Both fixtures therefore use **fixture-local placeholder types** until Task 12 re-targets them at the real API:
- `SlotHubCaptureFixture.java` declares `@FunctionalInterface interface LocalFn<T> { T apply(Object ctx) throws Exception; }` and `static <T> Object invokeAll(Collection<Short> slots, Object fallback, LocalFn<T> fn)` — the same **owner + name + 3-argument descriptor shape**, with the crossing function at position 2. The scan's helper set is matched by owner + name, so `invokeAll` is already in it; the fixture's own class is added to the helper-owner set via the `--extra-helper-owner` flag.
- `SlotHubCaptureGroovyFixture.groovy` declares a fixture-local `interface LocalFn { Object apply(Object ctx) }` and a `static Object invoke(short slot, Object fallback, LocalFn fn)` helper — **no `--extra-helper-owner` flag is needed for the Groovy half (R5-N7)**: `scanGroovySources(Path srcDir, List<String> onlyFiles)` has no `extraHelperOwners` parameter, because the Groovy AST rule matches by **method name + argument position**, so the fixture-local `invoke` is recognised without registering an owner. The closure is written `{ ctx -> <enclosing member> } as LocalFn`. This is the shape the **AST** rule must descend through (`CastExpression`), and it is why the AST rule's position check is stated against the pinned signature rather than "the last argument" (R3-N7).
- **Task 12 re-targets both fixtures at the real `SlotHub.invoke` / `invokeAll` / `post` and `ShardFn`** — at that point the placeholders are deleted and the descriptor shapes become the real ones.

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest"
```
Expected: fail because `io.velo.tools.SlotHubCaptureCheck` does not exist — `:compileTestGroovy` fails with `unable to resolve class io.velo.tools.SlotHubCaptureCheck`, not because of an assertion.

**Step 3: Write minimal implementation.**
- `SlotHubCaptureCheck` implements the corrected `R1` rule using **only the shaded `groovyjarjarasm.asm` core + `tree` packages** (D4 option A). **No `Analyzer`, no `Interpreter`, no `org.objectweb.asm` import** — `tree.analysis` is absent from `groovy-5.1.3.jar` (39 `tree/` entries, 0 under `tree/analysis/`) and the unshaded `asm-analysis-9.2` / `asm-9.4` in `build/libs/lib` cannot read this repo's class-file major 65. Each class is read with **`new ClassReader(bytes).accept(classNode, 0)`** (R3-N8 iii — Revision 2's `ClassNode.accept(new ClassReader(bytes))` is inverted), each method is taken as a `tree.MethodNode`, and attribution is a **worklist dataflow over basic blocks** (R3-N8 ii): the abstract value of every operand-stack slot and locals slot is the set of `InvokeDynamicInsnNode` sites that produced it plus their captured-argument types; a block's entry state is the union of its predecessors' exit states; **exception-handler labels merge with an empty operand stack**; the worklist iterates to a fixpoint so a local written at the bottom of a loop and read at its top is decided (a single linear pass is **not** sufficient). An indy counts as a lambda site **only** when its bootstrap is `java/lang/invoke/LambdaMetafactory.metafactory` or `altMetafactory` — `makeConcatWithConstants` and other indys are ignored (R3-N8 i). When an invoke whose owner + name is in the hand-off-helper set is reached, arguments are popped by descriptor and each position is attributed to the indy sites on the stack at that position. The two-clause predicate (non-static impl `Handle` on a `BaseCommand`-holding class; captured dynamic argument of a non-allowlisted `BaseCommand` subtype **or `RequestHandler`**) is then applied. Position exemption: **`doSthInSlots` position 1 only**; every `SlotHub` entry point's positions are all checked, with the `ShardServices fallback` argument subject only to the type allowlist (R3-N3). Class allowlist starts empty. Hierarchy and field types are resolved by reading class files over a configurable root set; no class loading. The tool's report includes its **stated limits**: a function value that passes through an array, list or field before reaching a helper is not tracked (none exists today).
- `R2` is a plain source scan over `src/main` + `dyn/src` with `persist/index/` excluded, counting calls to the four helpers, declarations excluded. It matches **both** the parenthesised form `helper(` and the Groovy brace form `helper {` (R3-N13 c), so `OneSlotTest.groovy:121, 137, 438, 447, 474, 481, 490` are visible to it.
- The Groovy half parses `dyn/src/**/*.groovy` with `CompilerConfiguration` + `SourceUnit`, runs a **`org.codehaus.groovy.control.ResolveVisitor` pass** over the `ModuleNode` so `VariableExpression.getAccessedVariable()` is populated, tracks local-scope declarations the way `TestFieldAccessCheck.java:1818-1825` does, **descends recursively through any `Expression` wrapper** — nested `MethodCallExpression` arguments, `CastExpression` (the `{ ctx -> ... } as ShardFn` shape Task 11 produces), `TupleExpression`, `ClosureListExpression` — and through local `Closure` variables, identifies the crossing function by its **position in the pinned signature** (`SlotHub` position 2; `doSthInSlots` position 0), and applies the same allowlist and the `doSthInSlots`-only position exemption (R3-N3, R3-N7).
- Public API: `static Report scanClasses(List<Path> classRoots, List<String> onlyFqcnPrefixes, List<String> extraHelperOwners)`, `static Report scanGroovySources(Path srcDir, List<String> onlyFiles)`, `static Report scanHelperCalls(Path... sourceRoots)`, plus `main(String[])` printing `R1: <n>` / `R2: <n>` with per-file lines and exiting 1 when either is non-zero.
- `scripts/slot_hub_capture_check.sh` mirrors `scripts/test_field_access_check.sh` (102 lines): compile `:compileJava` when the tool class is missing or stale, locate `groovy-*.jar`, then `exec java -cp "$PROJECT_DIR/build/classes/java/main:$GROOVY_JAR" io.velo.tools.SlotHubCaptureCheck "$@"`. **No extra jar is added to the `-cp`** under option (A); under option (B) the two `org.ow2.asm` ≥ 9.5 jars would have to be appended. It must warn when `build/classes/java/main` is older than `src/main` (a standalone run can see stale classes; a `./gradlew :test` run cannot, because `:test` depends on `:classes`).

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest"
```
Expected: pass — all sixteen methods behave as asserted, including the three `accepted` cases (non-capturing lambda, unbound method reference, string-concat indy in the same method), the two `rejected` cases Round 1 showed the naive rule would miss (`this`-capturing lambda, capturing bound method reference), the `invokeAll`-position-2 guard, and the three R3-N8 attribution shapes (local-stored method reference, local across a branch merge, non-lambda indy).

**Step 5: Record the baseline and check coverage.**
```bash
scripts/slot_hub_capture_check.sh --no-color
python3 scripts/jacoco_cover.py io.velo.tools.SlotHubCaptureCheck 1 900 --src
```
Expected: exit 1; `R1` reports **62** Java violations across the 15 files listed in the inventory (BGroup 9, BlockingList 2, BlockingZSet 1, CGroup 1, DGroup 1, EGroup 1, GGroup 3, IGroup 2, LGroup 1, MGroup 6, MyRDBVisitorEventListener 10, PGroup 3, RGroup 8, SGroup 8, ZGroup 6) plus the **measured** Groovy count (expected 0 — R2-N16); `R2` reports **87**; `persist/index/**` appears in neither list. JaCoCo: both scan entry points, the **worklist** dataflow including its merge-at-label, exception-handler-empty-stack and back-edge paths, the `LambdaMetafactory`-only filter, and every predicate branch (non-static handle / captured arg / allowlisted type / class allowlist / `doSthInSlots` exemption / `SlotHub` position 2 checked / unbound method reference / non-lambda indy ignored) covered. The tool's output must also print its **stated limits** (a function value that passes through an array, list or field before reaching a helper is not tracked).

**If the measured Java `R1` count is not 62, or `R2` is not 87, Task 1 must reconcile the tool with the inventory table before any migration task runs** — a wrong ratchet makes every downstream red step meaningless. Two Revision-3 changes could legitimately move the Java `R1` count and must be checked explicitly: extending clause 2 to `RequestHandler` (measured: no command-group hand-off captures a `RequestHandler`, the only `RequestHandler` formal being `XGroup.java:77`), and adding `ShardOpts` to the type allowlist (no effect — `ShardOpts` is created in Task **3**, not Task 2). Write the measured Groovy `R1` count into this plan. Record that the source-scan fallback was not needed (Round 1's `javap` evidence) and that D4 option (A) was taken.

**Step 6: Commit.**
```bash
git add src/main/java/io/velo/tools/SlotHubCaptureCheck.java scripts/slot_hub_capture_check.sh src/test/java/io/velo/SlotHubCaptureFixture.java src/test/groovy/io/velo/SlotHubCaptureGroovyFixture.groovy src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy
git commit -m "test: add the slot hub capture check and its baseline ratchet"
git status --short
```
Expected: only those five files; the pre-existing untracked tree entries stay untracked. **Task 12 must re-target both fixtures** (R2-N4).

---

### Task 2: `ShardServices`, `ShardContext`, `ShardFn`, `SlotHub`

**Files:**
- Create: `src/main/java/io/velo/ShardServices.java`
- Create: `src/main/java/io/velo/ShardContext.java`
- Create: `src/main/java/io/velo/ShardFn.java`
- Create: `src/main/java/io/velo/SlotHub.java`
- Modify: `src/main/java/io/velo/persist/LocalPersist.java:135-146` (add `initializedSlotNumbers()`)
- Test: `src/test/groovy/io/velo/SlotHubTest.groovy`
- Reference: `docs/plans/2026-12-02-thread-ownership-model-design.md:398-428` (Revision 1 item 9 sketch), `:473-475` (Revision 2 item 1 — **deviated from, see D11**), `src/main/java/io/velo/persist/OneSlot.java:675-756` (the three-way shape to preserve), `src/main/java/io/velo/ShardOwner.java:72-77`, D11, D12

**Step 1: Write the failing test.** `SlotHubTest.groovy`, one Spock method per contract clause, driven through `MultiWorkerTestHarness(slotWorkers = 2, slotNumber = 4)` unless stated:
`test invoke runs the function on the owner thread`,
`test invoke hands over the target worker services`,
`test invoke runs inline on the owner thread`,
`test invoke completion lands on the caller reactor`,
`test invoke propagates the exception into the promise`,
`test invoke from a non reactor thread uses the settable promise fallback`,
`test invoke all preserves input order and skips uninitialized slots`,
`test invoke all runs inline when the slot has no event loop`,
`test post rethrows on the inline path`,
`test post logs and counts a failure on the submit path`,
`test post from a non reactor thread does not throw`,
`test invoke future completes off reactor`,
`test invoke all future aggregates every slot`,
`test shard context of with fallback uses the fallback services`,
`test shard context of resolves each service component separately` (R3-N15 d — bind a `RequestHandler` whose `snowFlake` is `null` while `compressStats` is not, and assert `ctx.snowFlake()` is the **fallback's** while `ctx.compressStats()` is the **handler's**, matching `BaseCommand.java:1191-1193`),
`test unbound services carry null components` (R3-N15 d, **narrowed in Revision 4, R4-N2 b** — `ShardServices.unbound()` has null components; assert `unbound().snowFlake() == null`, `compressStats() == null`, `trainSampleJob() == null`, `sampleToTrainList().isEmpty()` and `trainSampleListMaxSize() == 0`. **The `ShardStorage.require(...)` half is NOT asserted here** — `ShardStorage` is created in Task 3, so referencing it from Task 2's spec would be a forward reference that breaks `:compileTestGroovy`; it is asserted by Task 3's `test unbound services fail fast in shard storage` instead),
`test invoke on a slot with no bound handler uses the fallback services` (R2-N2 — the regression guard for the re-decided D12. **Recipe corrected in Revision 3 (R3-N10 b):** `resetForTest()` + `initSlots` alone leaves `slotWorkerEventloop` null, so `invoke`'s non-reactor branch NPEs at `OneSlot.java:696-705`. The spec must **also** call `localPersist.addOneSlot(slot, loop)` — which builds `new OneSlot(slot, eventloop)` and sets the owner (`LocalPersist.java:324-345`) — or `fixSlotThreadId`, so `OneSlot.getRequestHandler()` is `null` while `slotWorkerEventloop` and `owner` are set; then assert `SlotHub.invoke(slot, fallback, ctx -> ctx.compressStats())` returns the fallback's `CompressStats` rather than throwing),
`test shard storage guard tolerates a null owner` (asserted against `ShardContext.of(slot, fallback)` with `slot.owner() == null`; it is the D12 null-tolerance contract and is exercised for real in Task 3).

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.SlotHubTest"
```
Expected: fail because `io.velo.ShardServices`, `io.velo.ShardContext`, `io.velo.ShardFn` and `io.velo.SlotHub` do not exist (`unable to resolve class` in `:compileTestGroovy`).

**Step 3: Write minimal implementation.**
```java
package io.velo;

/** Immutable snapshot of one worker's worker-owned services. Safe to capture across a shard boundary. */
public record ShardServices(SnowFlake snowFlake, CompressStats compressStats, TrainSampleJob trainSampleJob,
                            List<TrainSampleJob.TrainSampleKV> sampleToTrainList, int trainSampleListMaxSize) {
    /** Services for a caller that touches no worker-owned service (only ctx.slot()): every component is null / empty. */
    public static ShardServices unbound();
}

public interface ShardFn<T> {
    T apply(ShardContext ctx) throws Exception;
}

public record ShardContext(@Nullable OneSlot slot, @Nullable ShardOwner owner, ShardServices services) {
    /**
     * The single factory (Revision 3, R3-N15 d — {@code of(OneSlot)} is dropped, it had no caller).
     * Resolves each of the five components independently: the bound handler's value when the handler is
     * non-null AND that component is non-null, else the fallback's — exactly BaseCommand.java:1191-1195.
     * {@code slot} may be null (the byPass / uninitialized-slot wrapper path); {@code owner} is
     * {@code slot == null ? null : slot.owner()} and may be null.
     */
    public static ShardContext of(@Nullable OneSlot slot, ShardServices fallback);
    public SnowFlake snowFlake() { return services.snowFlake(); }
    public CompressStats compressStats() { return services.compressStats(); }
    public TrainSampleJob trainSampleJob() { return services.trainSampleJob(); }
    public List<TrainSampleJob.TrainSampleKV> sampleToTrainList() { return services.sampleToTrainList(); }
    public int trainSampleListMaxSize() { return services.trainSampleListMaxSize(); }
}

public final class SlotHub {
    public static <T> Promise<T> invoke(short slot, ShardServices fallback, ShardFn<T> fn);
    public static <T> Promise<List<T>> invokeAll(Collection<Short> slots, ShardServices fallback, ShardFn<T> fn);
    public static void post(short slot, ShardServices fallback, Consumer<ShardContext> fn, String what);
    public static <T> CompletableFuture<T> invokeFuture(short slot, ShardServices fallback, ShardFn<T> fn);
    public static <T> CompletableFuture<List<T>> invokeAllFuture(Collection<Short> slots, ShardServices fallback, ShardFn<T> fn);
}
```
Contract:
- **Every entry point carries an explicit `ShardServices fallback`** (re-decided D12, R2-N2). This is what makes the 87 migrated sites work in the unbound spec family: `SlotHub` builds its context with `ShardContext.of(oneSlot, fallback)`, so a slot whose `getRequestHandler()` is `null` resolves the fallback instead of throwing. Callers evaluate `BaseCommand.servicesSnapshot()` **outside** the lambda — that read of `this` is not a capture, so `R1` stays satisfiable. A caller with no `BaseCommand` passes `ShardServices.unbound()` when its body touches only `ctx.slot()` (`SocketInspector:1087`, `DictMap:193`, `BlockingList:635`, `BlockingZSet:418`, `BGroup:1461/1474/2215`, `FGroup:123/177`, `KGroup:107`, `AGroup:513`), and `MyRDBVisitorEventListener` snapshots `lGroup.servicesSnapshot()` once at construction.
- `invoke` / `invokeAll` keep **all three** branches, matching `OneSlot.asyncRun:675-706` and `asyncCall:734-756` exactly: inline when `oneSlot.isOwnedByCurrentThread()`; `Promise.ofFuture(loop.submit(...))` when `Reactor.getCurrentReactorOrNull() != null`; a `SettablePromise` completed from the target loop otherwise (**D11**, a recorded deviation from design Revision 2 item 1).
- `invokeAll` skips uninitialized slots (`LocalPersist.isOneSlotInitialized`, `LocalPersist.java:128-130`), preserves input order (design Revision 1 item 6), and runs inline when the slot has no event loop. **Its `ShardFn` is argument position 2** and is checked by `R1` — there is no aggregator argument (R2-N10 a, R3-N3).
- `post` is callable from **any** thread, never blocks, and on the **inline** path **rethrows** the wrapped `RuntimeException` exactly as `OneSlot.asyncExecute:714-720` does; on the submit path it logs `what` plus the exception and increments a failure counter. This is what keeps `BGroup:1461/1474/2215` working — they rely on `BlockingList.getInner()` throwing `OwnershipViolationException` (`BlockingList.java:291-299`).
- **`invoke` is the `asyncRun`-shaped primitive** (R2-N7): its inline branch returns a failed promise and never throws (`OneSlot.java:676-683`), so the two `asyncRun` sites `DictMap:193` and `SocketInspector:1087` use `invoke` + `.whenException(...)`, not `post`.
- `invokeFuture` / `invokeAllFuture` use `CompletableFuture` + `allOf`, for `topology-writer`, `cleanUpAsync` and tests.
- **`ShardContext.of(@Nullable OneSlot, ShardServices)` is the only factory** (R3-N15 d). It accepts a **null slot** for the byPass / uninitialized wrapper path, resolves each component independently, and sets `owner` to `slot == null ? null : slot.owner()`.
- **`ShardServices.unbound()` returns `(null, null, null, List.of(), 0)`** (R3-N15 d) — no live `SnowFlake`, so a write path that ever reached it fails loudly instead of silently minting sequence numbers. `ShardStorage` reads every component through a `require(...)` that throws `IllegalStateException("unbound shard services: <name>")` on null. `ShardStorage` still runs its null-tolerant `owner()` guard.
- `LocalPersist.initializedSlotNumbers()` returns a `List<Short>` snapshot matching `initializedOneSlots()` (`LocalPersist.java:135-146`).

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.SlotHubTest" --tests "io.velo.OwnershipViolationTest" --tests "io.velo.ShardOwnerTest" --tests "io.velo.persist.LocalPersistTest"
```
Expected: pass — including `OwnershipViolationTest`'s 8 specs, which must be unaffected (this task adds types and one accessor only).

**Step 5: Check JaCoCo coverage and the ratchet.**
```bash
python3 scripts/jacoco_cover.py io.velo.SlotHub 1 260 --src
python3 scripts/jacoco_cover.py io.velo.ShardContext 1 120 --src
python3 scripts/jacoco_cover.py io.velo.ShardServices 1 40 --src
scripts/slot_hub_capture_check.sh --no-color
```
Expected: all three `invoke` branches (inline / reactor / non-reactor `SettablePromise`), both `invokeAll` branches (skip-uninitialized / inline-without-loop), `post`'s inline-rethrow and submit-log paths, both `*Future` variants, the single `ShardContext.of(@Nullable OneSlot, ShardServices)` factory on its bound / unbound / null-slot / per-component paths, and `ShardServices.unbound()` covered. The ratchet is unchanged: `R1 = 62 + <groovy>`, `R2 = 87`.

**Step 6: Commit.**
```bash
git add src/main/java/io/velo/ShardServices.java src/main/java/io/velo/ShardContext.java src/main/java/io/velo/ShardFn.java src/main/java/io/velo/SlotHub.java src/main/java/io/velo/persist/LocalPersist.java src/test/groovy/io/velo/SlotHubTest.groovy
git commit -m "feat: add the slot hub message only hand off primitive"
git status --short
```

---

### Task 2b (new in Revision 5, R5-N4): the single-slot SET / GET benchmark, committed before Task 3

**Why this is its own task.** Revision 4 put `BenchmarkBaseCommandSetGet.java` and the `build.gradle` `-Pjmh.*` wiring under **Task 14** while simultaneously requiring them to be *"committed before Task 3 runs"* — a backward dependency from Task 3 onto Task 14, and Task 14's `git add` omitted both files. A benchmark that measures the pre-Task-3 baseline has to exist **before** Task 3, so it moves here. Task 14 Step 2b then only *executes and compares*.

**Files:**
- Create: `src/jmh/java/io/velo/jmh/BenchmarkBaseCommandSetGet.java`
- Modify: `build.gradle:158-167` — make `jmh { includes / iterations / fork }` honour `-Pjmh.includes` / `-Pjmh.iterations` / `-Pjmh.fork`, defaulting to today's `['SlotCalc*']` / `1` / `1`. **Coerce the properties** (`-Pjmh.iterations=10` arrives as a `String`, so `iterations = (project.findProperty('jmh.iterations') ?: 1) as Integer`, `fork` likewise, and `includes = (project.findProperty('jmh.includes') ?: 'SlotCalc*').toString().split(',') as List<String>`) — R5-N4. A benchmark-harness change, **no new dependency** (`me.champeau.jmh` is already applied, `jmhVersion = '1.36'` already declared).
- Reference: `src/jmh/java/io/velo/jmh/BenchmarkLocalPersistPut.java:45-70` (how an existing benchmark initialises `LocalPersist` + an `Eventloop`), `BaseCommand.java:313-360` (`mockAGroup`), `docs/plans/2026-12-02-thread-ownership-model-design.md:258` (the ≤ 1 % p50 budget), R3-N9, R4-N7, R5-N4

**Step 1: Write the benchmark (no red/green — a benchmark is not a behaviour).** `@State(Scope.Thread)` class with `@Setup` that **really initialises the storage path** — Revision 4's sketch ("a `MultiWorkerServer`-free single-slot `SGroup` through `RequestHandler` / `BaseCommand.mockAGroup()`") does not work as written: `mockAGroup()` (`BaseCommand.java:313-331`) sets `compressStats` / `snowFlake` / `trainSampleJob` but **no** `LocalPersist` slot, **no** `RequestHandler` and **no** `ShardOwner`, so a single-slot `set` / `get` has nothing to write to. The `@Setup` must therefore: `LocalPersist.getInstance().initSlots(...)` (or `addOneSlot(slot, eventloop)` as `BenchmarkLocalPersistPut.java:45-70` does), then `localPersist.initSlotRuntimeBindings(...)` / `fixSlotThreadId(slot, Thread.currentThread().threadId())` so the JMH worker thread **is** the slot owner, then build the command (`new SGroup(null, null, null)` + `from(BaseCommand.mockAGroup(...))`). Two `@Benchmark` methods, `set` and `get`, each driving `BaseCommand.set(valueBytes, s, 0, expireAt)` / `BaseCommand.get(s)` on the owner thread.

**Step 2: Verify the benchmark runs and record the pre-Task-3 baseline.**
```bash
./gradlew jmh -Pjmh.includes="BenchmarkBaseCommandSetGet" -Pjmh.iterations=10 -Pjmh.fork=2
```
Expected: both `set` and `get` complete; **record the p50 numbers in this plan's validation status as the pre-Task-3 baseline**. `scripts/slot_hub_capture_check.sh --no-color` is unchanged (`R1 = 62 + <groovy>`, `R2 = 87`).

**Step 3: Commit (this is the whole point of the task — the baseline must be committed before Task 3 changes the code it measures).**
```bash
git add src/jmh/java/io/velo/jmh/BenchmarkBaseCommandSetGet.java build.gradle
git commit -m "perf: add the single slot base command set get benchmark"
git status --short
```
Expected: only those two files. Task 14 Step 2b re-runs the same command after Task 12 and compares.

---

### Task 3: `ShardOpts`, `ShardStorage`, `BaseCommand` delegation, and `@Deprecated` on the old helpers

**Files:**
- Create: `src/main/java/io/velo/ShardStorage.java`
- Create: `src/main/java/io/velo/ShardOpts.java` (Revision 3, D13 / R3-N2)
- Modify: `src/main/java/io/velo/BaseCommand.java:819, 833, 947, 997, 1016, 1110, 1146, 1154, 1163, 1175, 1187, 1371, 1379, 1405, 1426, 1446` (bodies **copied**; each becomes a wrapper) and `:426-454` (`workerHandlerForSlot`, `snowFlakeForSlot`, `compressStatsForSlot` become `@Deprecated` bridges)
- Modify: `src/main/java/io/velo/BaseCommand.java:118, 128, 131, 232, 253-258, 259-262, 299, 752-757` — **add the public origin-option reads D13 requires** (R3-N1, R3-N2, R3-N11, R4-N5 a): `public final ByPassGetSet getByPassGetSet()`, `public boolean isXGroup()`, `public BigStringNoMemoryCopy getBigStringNoMemoryCopy()`, `public ShardOpts shardOpts()`, `public ShardServices servicesSnapshot()`, `public ShardContext shardContext(short slot)`. **Also drop `@TestOnly` from the existing `public short getSlotNumber()` (`:253-258`)** — Task 10's `MyRDBVisitorEventListener` (not a `BaseCommand`) must read it to replace its five `lGroup.slot(...)` / `hGroup.isUseHH(...)` calls, exactly as R3-N11 required for `getByPassGetSet()`. The `byPassGetSet` field is `private` with only a `@TestOnly` setter and **no** getter (`rg -n 'getByPassGetSet' src/main` → no hit), so no class in `io.velo.command` can currently read it; and `protected` is **not** enough for the static helpers in `io.velo.command` or for `MyRDBVisitorEventListener` (not a `BaseCommand`) — JLS 6.6.2 forbids `baseCommand.<protected member>` when the qualifying expression's static type is not the accessing class or a subtype of it. **`public final`, not `@TestOnly`**: production lambdas in Tasks 4 and 7-9 call it (R3-N11), and the precedent for a public read of a `protected`/`private` field already exists (`public ITcpSocket getSocket()` at `:118`, `@TestOnly public DictMap getDictMap()` at `:234-237`).
- Modify: `src/main/java/io/velo/BaseCommand.java` — **cache the snapshot per instance** (R3-N9): a `private ShardServices servicesSnapshotCache` field invalidated (set to `null`) in `resetContext` (`:159`), `from` (`:378`), `init` (`:405`) and **`setSnowFlake` (`:270`)** — the **only** `@TestOnly` setter that writes one of the five snapshot components (R4-N10: Revision 3 said "the four `@TestOnly` service setters", but `compressStats` / `trainSampleJob` / `sampleToTrainList` / `trainSampleListMaxSize` have no setters at all; the other `@TestOnly` setters — `setCmd` `:135`, `setData` `:141`, `setSocket` `:147`, `setRequestHandler` `:245`, `setByPassGetSet` `:756` — do not affect the snapshot). `init(RequestHandler, Request)` (`:463-464`) delegates to `init(RequestHandler)` (`:406`), so it inherits the invalidation. `servicesSnapshot()` lazily fills the cache, so the common case is **one** `ShardServices` allocation per request instead of one per `set` / `get` / `remove` call.
- Modify: `src/main/java/io/velo/persist/OneSlot.java:675, 713, 734` (add `@Deprecated` — **no behaviour change**, see Step 3)
- Modify: `src/main/java/io/velo/persist/LocalPersist.java:291` (add `@Deprecated` — **no behaviour change**)
- Test: `src/test/groovy/io/velo/ShardStorageTest.groovy`
- Reference: D10, D11, D12, **D13**, `docs/plans/2026-12-02-thread-ownership-model-design.md:430-435` (sketch, partly declined), R2-N6, R2-N8, R2-N9, R3-N1, R3-N2, R3-N9, R3-N11, R3-N15 d

**Step 1: Write the failing test.** `ShardStorageTest.groovy`, driven through `MultiWorkerTestHarness`:
`test set writes on the owner thread`,
`test set from a foreign thread throws ownership violation`,
`test set with a null owner is unchecked`,
`test set with by pass get set stores a number as a number` (R2-N6 a — the guard that the byPass path still runs the **whole** body: with `byPassGetSet` set and a numeric-looking value, `setNumber` must run and the value must be stored as `SP_TYPE_NUM_*`, not as a raw string-typed cv),
`test set with by pass get set does not touch the slot` (the `BaseCommand.java:1379-1383` guard),
`test get returns the stored value`,
`test get cv and value bytes round trip`,
`test get value bytes by cv honours the bypass` (R2-N6 b — with a non-null `bypass`, `monitorBigKeyByValueLength` must be skipped, matching `BaseCommand.java:978` and `:984`),
`test remove and remove delay clear the key`,
`test exists reports presence`,
`test set cv assigns a seq from the context snow flake`,
`test set updates the socket last set lsn`,
`test base command wrappers delegate to shard storage`,
`test base command exposes the bypass getter` (R2-N8),
`test shard opts of carries the origin options` (R3-N2 — `ShardOpts.of(cmd)` returns the command's `byPassGetSet`, `isXGroup`, `bigStringNoMemoryCopy` and `socket`, and `ShardOpts.empty()` returns all-null / false),
`test base command exposes a public shard context factory` (R3-N1 — `cmd.shardContext(slot)` returns a context whose `slot()` is `localPersist.oneSlot(slot)` and whose services are the command's own; and on an **uninitialized** slot it returns a context with `slot() == null` rather than throwing),
`test shard context factory returns a null slot under by pass` (R4-N1 — with `byPassGetSet` set **and** the slot initialized, `cmd.shardContext(slot).slot()` must be **`null`** and `owner()` must be `null`, matching `workerHandlerForSlot`'s `byPassGetSet != null ||` branch at `BaseCommand.java:427-428`; a spec that runs `ShardStorage.set` / `get` / `exists` under byPass from a non-owner thread must **not** raise `OwnershipViolationException`),
`test get value bytes by cv with a null slot with key hash` (R4-N1 — the `@TestOnly` overload `getValueBytesByCv(cv)` (`BaseCommand.java:935-937`) passes `null`; assert it does not NPE and returns the same bytes as the 2-arg form),
`test base command exposes the slot number` (R4-N5 a — `getSlotNumber()` is `public` and no longer `@TestOnly`; `scripts/test_field_access_check.sh --include-methods` must still report 0 issues),
`test unbound services fail fast in shard storage` (R3-N15 d — `ShardStorage.set(ShardContext.of(oneSlot, ShardServices.unbound()), ...)` throws `IllegalStateException("unbound shard services: snowFlake")` instead of minting a sequence number),
`test services snapshot is cached per command instance` (R3-N9 — two `set` calls on the same command instance return the identical `ShardServices` instance, and `resetContext` invalidates it).
The `test set updates the socket last set lsn` method is the guard for the `socket` component Round 1 found: it writes a value with binlog on and asserts `SocketInspector`'s per-slot LSN table advanced, which fails if `socket` is dropped from `ShardOpts`. **Its three preconditions (R3-N10 c):** `oneSlot.getSeqBinlog() != null`, `oneSlot.getDynConfig().isBinlogOn()` (`BaseCommand.java:1393-1395`), and a socket carrying a `VeloUserDataInSocket` (`SocketInspectorTest.mockTcpSocket()`) — `SocketInspector.updateLastSetLsn` returns silently when the socket is null or carries no user data (`SocketInspector.java:88-98`). `MultiWorkerTestHarness` provides none of the three, so the spec must set them up explicitly.
**No delegate-conversion spec lives in Task 3** — the twins do not exist yet, so a `BaseCommand` → `ShardContext` delegate spec here would be a forward reference. The delegate rule is *stated* here and *exercised* in Task 8 (`test retained base command overload delegates to its shard context twin`).

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.ShardStorageTest"
```
Expected: fail because `io.velo.ShardStorage` and `io.velo.ShardOpts` do not exist (`unable to resolve class` in `:compileTestGroovy`).

**Step 3: Write minimal implementation.**

**Signature table (pinned — every later task must call exactly these; `ShardOpts` added in Revision 3, R3-N2):**

| `ShardStorage` method | Signature |
|---|---|
| `getCv` | `static CompressedValue getCv(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s, boolean loadBigString)` — `isXGroup` and `bypass` now come from `opts`; **no `socket`**: the body (`BaseCommand.java:833-863`) never reads one (R2-N14 e) |
| `getValueBytesByCv` | `static byte[] getValueBytesByCv(ShardContext ctx, ShardOpts opts, CompressedValue cv, @Nullable SlotWithKeyHash s)` — `bypass` from `opts` (R2-N6 b): the body reads `byPassGetSet` at `BaseCommand.java:978` and `:984` to skip `monitorBigKeyByValueLength` |
| `get` | `static byte[] get(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s, boolean expectTypeString, Integer[] expectSpTypeArray)` |
| `set` | `static void set(ShardContext ctx, ShardOpts opts, byte[] valueBytes, SlotWithKeyHash s, int spType, long expireAt, boolean ignoreReadonly)` — `big`, `socket` and `bypass` from `opts` |
| `setCv` | `static void setCv(ShardContext ctx, ShardOpts opts, CompressedValue cv, SlotWithKeyHash s)` |
| `putToOneSlot` | `static void putToOneSlot(ShardContext ctx, ShardOpts opts, short slot, SlotWithKeyHash s, CompressedValue cv, boolean ignoreReadonly)` |
| `remove` | `static boolean remove(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s)` |
| `removeDelay` | `static void removeDelay(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s)` |
| `exists` | `static boolean exists(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s)` |

**`ShardOpts` (new, `src/main/java/io/velo/ShardOpts.java`):**
```java
public record ShardOpts(@Nullable ByPassGetSet bypass, boolean isXGroup,
                        @Nullable BigStringNoMemoryCopy big, @Nullable ITcpSocket socket) {
    /** The origin options of a command — the R3-N1 delegate rule's entry point. */
    public static ShardOpts of(BaseCommand c) {
        return new ShardOpts(c.getByPassGetSet(), c.isXGroup(), c.getBigStringNoMemoryCopy(), c.getSocket());
    }
    /** No bypass, not an XGroup, no big string, no socket. */
    public static ShardOpts empty() { return new ShardOpts(null, false, null, null); }
    /**
     * The same options with a different client socket (R4-N3 b — Bug 96.4).
     * {@code BlockingList:477 / :523} must attribute the destination write to the BLOCKED WAITER's
     * socket ({@code promise.socket()}), not the pushing client's, while still inheriting the
     * pusher's bypass / isXGroup / big.
     */
    public ShardOpts withSocket(@Nullable ITcpSocket s) { return new ShardOpts(bypass, isXGroup, big, s); }
}
```
`ShardOpts` is an immutable value, so a migrated lambda hoists **one** final local (`final ShardOpts opts = ShardOpts.of(this);`) evaluated **outside** the hand-off — reading `this` there is not a capture — and it joins the `R1` type allowlist (D9). Under D13 option (b) the same four values would instead be four explicit parameters on every one of the nine signatures above and on ~20 helper overloads.

`BaseCommand.getCvSpTypeOnly` (`BaseCommand.java:899-932`) is deliberately **left out** of `ShardStorage`: it branches on `byPassGetSet` / `isXGroup` but reads no worker-owned service (Round 2 blind-spot sweep).

Every method starts with `var o = ctx.owner(); if (o != null) { o.check("ShardStorage.<name>"); }` (D12 null tolerance, mirroring Phase 1's "a service with no owner is not worker-owned"). The bodies are **copied verbatim** from `BaseCommand`, with the five `active*` locals replaced by `ctx.snowFlake()` / `ctx.compressStats()` / `ctx.trainSampleJob()` / `ctx.sampleToTrainList()` / `ctx.trainSampleListMaxSize()` — each read through a private `require(...)` that throws `IllegalStateException("unbound shard services: <name>")` on null (R3-N15 d) — and `getValueBytesByCv`'s `compressStatsForSlot` (`:974`) replaced by `ctx.compressStats()`. `ShardStorage` **keeps** calling `SocketInspector.updateLastSetLsn(opts.socket(), ...)`; it returns `void` and introduces no `WriteAttribution` (D10).

**The four instance helpers are COPIED, not moved (R2-N6 c).** `putToOneSlot` becomes a `ShardStorage` private static; `setNumber` (`:1034`, `:1043` — `public`, 21 external callers across `DGroup`, `BaseCommandTest` and `DGroupTest`, and it recurses into `set(...)`), `loadBigStringBody` (`:872` — `public`, called from `BaseCommandTest.groovy:361`) and `handleTrainSampleResult` (`:1460-1461` — `@VisibleForTesting`, called from `BaseCommandTest.groovy:1133, 1137`) **stay on `BaseCommand` as wrappers** that build a context and delegate to the `ShardStorage` copy. `setNumber` in particular stays because it delegates through `set`, so moving it would break its 21 callers.

**The `set` wrapper does NOT short-circuit (R2-N6 a).** Revision 1's wrapper branched to `putToOneSlot(..., toCv(...), ...)` when `byPassGetSet != null`; `toCv` does not exist (`rg -n 'toCv\(' src/main` → no hit) and the branch would have stored every value as a raw string-typed cv, skipping number typing, compression and stats. Today with `byPassGetSet != null` the **whole** body still runs — `workerHandlerForSlot` returns null, numeric-looking values go through `setNumber` (`:1250-1271`) and are stored as `SP_TYPE_NUM_*`, long values are compressed with stats (`:1292-1310`) — and only `putToOneSlot` (`:1379-1381`) diverts to `byPassGetSet.put`. The wrapper is therefore:
```java
public void set(byte[] valueBytes, @NotNull SlotWithKeyHash slotWithKeyHash, int spType, long expireAt, boolean ignoreReadonly) {
    ShardStorage.set(shardContext(slotWithKeyHash.slot), shardOpts(), valueBytes, slotWithKeyHash, spType, expireAt, ignoreReadonly);
}

/** The single BaseCommand -> ShardContext entry point (D13 / R3-N1). */
public ShardContext shardContext(short slot) {
    // R4-N1: the byPass branch MUST come first, exactly as workerHandlerForSlot (BaseCommand.java:427-428) does.
    // Under byPassGetSet the slots are not touched, so the slot ownership rules do not apply
    // (BaseCommand.java:761-762) — attaching the real OneSlot's ShardOwner here would make every
    // ShardStorage entry point's `ctx.owner().check(...)` throw in the 12 byPass + cross-slot suites.
    var noSlot = byPassGetSet != null || !localPersist.isOneSlotInitialized(slot);
    return ShardContext.of(noSlot ? null : localPersist.oneSlot(slot), servicesSnapshot());
}
```
`ShardContext.of(@Nullable OneSlot, ShardServices)` accepts a **null slot** in the byPass / uninitialized case, and `ShardStorage`'s bodies reach `putToOneSlot`, which diverts to `opts.bypass().put(...)` before any `ctx.slot()` access — exactly today's order. Every other wrapper uses the same shape. `shardOpts()` is `public ShardOpts shardOpts() { return ShardOpts.of(this); }` and `servicesSnapshot()` is `public ShardServices servicesSnapshot()` returning the cached `new ShardServices(snowFlake, compressStats, trainSampleJob, sampleToTrainList, trainSampleListMaxSize)`.

**One wrapper takes a nullable `SlotWithKeyHash` and must not call `shardContext(...)` unconditionally (R4-N1, R5-N7).** `BaseCommand.getValueBytesByCv(CompressedValue cv, SlotWithKeyHash slotWithKeyHash)` (`BaseCommand.java:947`) accepts `slotWithKeyHash == null` — the `@TestOnly` overload at `:935-937` calls it with `null`, and the body reads `slotWithKeyHash != null` at `:974`, `:978` and `:984`. Its wrapper is therefore:
```java
public byte[] getValueBytesByCv(CompressedValue cv, SlotWithKeyHash slotWithKeyHash) {
    var ctx = slotWithKeyHash != null ? shardContext(slotWithKeyHash.slot()) : ShardContext.of(null, servicesSnapshot());
    return ShardStorage.getValueBytesByCv(ctx, shardOpts(), cv, slotWithKeyHash);
}
```
`ShardStorage.getValueBytesByCv` itself must keep the `slotWithKeyHash != null` guards its body already has (`:974`, `:978`, `:984`) — it must not dereference the parameter to build anything.

**The delegate rule for the retained `BaseCommand`-taking overloads (D13 / R3-N1).** Every `BaseCommand`-taking static overload becomes a **one-line delegate** to its `ShardContext` twin, exactly as `BaseCommand.set` delegates to `ShardStorage.set` — **one body per helper, no duplicate logic, and no hand-off left inside a `BaseCommand` overload**:
```java
// BlockingZSet.java — Task 8 creates the twin; the BaseCommand form then has no hop of its own
public static void onZSetSaved(BaseCommand.SlotWithKeyHash s, BaseCommand baseCommand, DictMap dictMap) {
    onZSetSaved(s, baseCommand.shardContext(s.slot()), ShardOpts.of(baseCommand), dictMap);
}
```
**Task 3 only adds the factory and states the rule; it converts no overload**, because the twins are created in Tasks 7-10 and a delegate without a twin would not compile. Each owning task converts its overloads in the same commit that creates the twins. This is what lets `R2` reach 0: `BlockingZSet:384`'s `asyncExecute` disappears in **Task 8** (when its twin is created), not in Task 12. The permanent callers — `RGroup.java:618, 623, 628` (`RESTORE`) and `BGroup.java:2290` — keep working through the delegates.

**`OneSlot.asyncCall` / `asyncRun` / `asyncExecute` and `LocalPersist.doSthInSlots` get `@Deprecated` and NO other change in this task.** Round 1 showed that turning them into `SlotHub` delegates here would delete the non-reactor `SettablePromise` branch that `LocalPersistTest:199-224, 254, 550` and `OneSlotTest:136-137, 438, 447, 474` depend on, and would lose `asyncExecute`'s inline rethrow. Task 12 deletes them; nothing between Task 3 and Task 12 changes their behaviour.

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.ShardStorageTest" --tests "io.velo.BaseCommandTest" --tests "io.velo.persist.OneSlotTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.RequestHandlerTest" --tests "io.velo.CompressStatsTest" --tests "io.velo.OwnershipViolationTest" --tests "io.velo.SlotHubTest" --tests "io.velo.command.WGroupTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.command.MGroupTest" --tests "io.velo.command.DGroupTest"
```
Expected: pass — `BaseCommandTest` (25), `OneSlotTest` (45), `LocalPersistTest` (20) and `WGroupTest` are the guards against a behaviour change in the copied bodies; `WGroupTest` and `SocketInspectorTest` specifically guard the `socket` / `updateLastSetLsn` parameter; `MGroupTest` guards the byPass cross-slot path (`MGroupTest.groovy:153-185`, handler-less slot with `InMemoryGetSet` expecting a `BulkReply` at `:183`); `DGroupTest` guards `setNumber`'s 21 external callers.

**Step 5: Check JaCoCo coverage and the ratchet.**
```bash
python3 scripts/jacoco_cover.py io.velo.ShardStorage 1 600 --src
python3 scripts/jacoco_cover.py io.velo.ShardOpts 1 40 --src
python3 scripts/jacoco_cover.py io.velo.BaseCommand 1180 1200 --src
python3 scripts/jacoco_cover.py io.velo.BaseCommand 1375 1400 --src
python3 scripts/jacoco_cover.py io.velo.BaseCommand 745 760 --src
scripts/slot_hub_capture_check.sh --no-color
```
Expected: every `ShardStorage` entry point's guard line covered on the owner path, the foreign-thread path and the null-owner path; `BaseCommand`'s wrapper covered on both the bound-slot and the byPass / uninitialized branch; `ShardOpts.of` / `empty` covered; the new `getByPassGetSet()` / `isXGroup()` / `getBigStringNoMemoryCopy()` / `shardOpts()` / `shardContext(short)` / `servicesSnapshot()` accessors covered, including the cache-fill and cache-invalidate paths; `ShardStorage`'s `require(...)` null path covered by `test unbound services fail fast in shard storage`. The ratchet is **unchanged** — `R1 = 62 + <groovy>`, `R2 = 87` — because this task copies bodies, adds types and annotates helpers but migrates **no** call site and does not change `LocalPersist:296`. A change in either number is a defect in this task.

**Step 6: Commit.**
```bash
git add src/main/java/io/velo/ShardStorage.java src/main/java/io/velo/ShardOpts.java src/main/java/io/velo/BaseCommand.java src/main/java/io/velo/persist/OneSlot.java src/main/java/io/velo/persist/LocalPersist.java src/test/groovy/io/velo/ShardStorageTest.groovy
git commit -m "refactor: extract shard storage from base command and deprecate the closure hand offs"
git status --short
```

---

### Task 4: Migrate the 8 `LocalPersist.doSthInSlots` call sites to `SlotHub.invokeAll`

**Files:**
- Modify: `src/main/java/io/velo/command/DGroup.java:354` (`DBSIZE`)
- Modify: `src/main/java/io/velo/command/FGroup.java:228` (`FLUSHDB` / `FLUSHALL`)
- Modify: `src/main/java/io/velo/command/IGroup.java:358, 575` (`INGEST` csv / json / parquet, and sst)
- Modify: `src/main/java/io/velo/command/RGroup.java:302, 318, 330, 347-348` (`RANDOMKEY`; `randomKeyInOneSlot` becomes `private static` — it calls `randomKeyInBucket(oneSlot, bucketIndex, random)` at `:330`, and that method reads only its three parameters). **`randomKeyInBucket` becomes `@VisibleForTesting static`, NOT `private static` (R4-N6 a):** it is declared `@VisibleForTesting String randomKeyInBucket(OneSlot, int, Random)` at `:347-348` and `RGroupTest.groovy:275` calls `rGroup.randomKeyInBucket(localPersist.oneSlot(slot), 0, new Random())`; making it `private` would violate `AGENTS.md`'s visibility rule and fail `scripts/test_field_access_check.sh --include-methods`. A Groovy static call through the instance reference stays valid.
- Modify: `dyn/src/io/velo/command/ClusterxCommand.groovy:1024` (`CLUSTER RESET`)
- Modify: `dyn/src/io/velo/command/ManageCommand.groovy:1131` (`manage debug log-switch bulkLoad`)
- Modify: `dyn/src/io/velo/command/InfoCommand.groovy:371` (`INFO keyspace`)
- Test: `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy` (per-file expectations)
- Reference: the per-site inventory, D9, D12, **D13**

**Step 1: Write the failing test.** Extend `SlotHubCaptureCheckTest` with
`test no do sth in slots call site remains`, asserting the **residual** `R2` count per file after this task — **not zero** (R2-N3): `io.velo.command.DGroup` 1 (`DGroup:313`), `io.velo.command.FGroup` 2 (`:123`, `:177`), `io.velo.command.IGroup` 0, `io.velo.command.RGroup` 7 (`:432, 819, 833, 846, 1020, 1034, 1057`), `io.velo.command.ClusterxCommand` 4 (`:585, 698, 1412, 1489`), `io.velo.command.ManageCommand` 3 (`:610, 690, 1078`), `io.velo.command.InfoCommand` 0; and
`test ingest and random key lambdas no longer capture a base command`, asserting the **residual** `R1` count per file — `io.velo.command.IGroup` 0, `io.velo.command.RGroup` 7 (the same seven sites), `io.velo.command.DGroup` 1, `io.velo.command.FGroup` 0; and
`test task 4 lowers the baselines`, which rewrites Task 1's `test baseline r1 count for all sources` and `test baseline r2 count for all sources` from 62 / 87 to **59 / 79**. Every task from 4 to 11 must include this step, because the two baseline specs are in every green set and would otherwise fail the moment a task migrates a site (R2-N3).

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest.test no do sth in slots call site remains" --tests "io.velo.SlotHubCaptureCheckTest.test ingest and random key lambdas no longer capture a base command" --tests "io.velo.SlotHubCaptureCheckTest.test task 4 lowers the baselines"
```
Expected: fail with `R2` reporting **25** remaining deprecated-helper call sites across the seven files (DGroup 2, FGroup 3, IGroup 2, RGroup 8, ClusterxCommand 5, ManageCommand 4, InfoCommand 1) instead of the residual 17, `R1` reporting 3 capturing `doSthInSlots` lambdas (IGroup 2, RGroup 1) plus the 8 that later tasks own, and the two baseline specs still asserting 62 / 87.

**Step 3: Write minimal implementation.** Each site becomes `SlotHub.invokeAll(localPersist.initializedSlotNumbers(), servicesSnapshot(), ctx -> ...)` — note the **fallback `ShardServices` argument** from the re-decided D12, and that `invokeAll`'s `ShardFn` is argument position 2 and **is** checked by `R1` (there is no aggregator argument). **The aggregator plumbing is rebuilt per site** (R2-N11): `doSthInSlots` (`LocalPersist.java:291-317`) returned an `AsyncReply`, applied the aggregator inside `Promises.all(...).whenComplete`, and owned the error path (`log.error` + `completeExceptionally(Utils.wrapException("do sth in slots", e))`). Since the pinned `invokeAll` returns `Promise<List<T>>`, each site must build its own `AsyncReply`, iterate `promise.getResult()` in input order, apply its aggregator, and reproduce that error path. Per site:
- `DGroup:354` — `ctx -> ctx.slot().getAllKeyCount()`; the unbound `OneSlot::getAllKeyCount` reference becomes a `ShardFn` lambda; the aggregator sums the list into an `IntegerReply` and `dbsize()` returns the `AsyncReply`.
- `FGroup:228` — `ctx -> { ctx.slot().flush(); return true; }`; the `indexClear` aggregator (`FGroup.java:232-245`) is preserved verbatim inside the new `whenComplete`, and `slotsFlushed` stays an `AsyncReply` so the "the reply must wait for the clear" comment (`FGroup.java:249-251`) still holds.
- `IGroup:358` / `:575` — the per-slot body calls `set(...)` and `slot(...)` on `this`, and `:587` reads the instance field `slotNumber` via `slot(keyBytes, slotNumber)`. **Do not precompute the whole ingest** (R2-N11): the per-slot lambda streams every row of every file and filters by slot, so materialising every `SlotWithKeyHash` before the fan-out would parse each file twice. Instead hoist only the two scalars and use the **static** slot helper inside the lambda: `final short slotNumberFinal = slotNumber;` plus `BaseCommand.slot(keyBytes, slotNumberFinal)` (`BaseCommand.java:721`, already `public static`), and replace `set(...)` with `ShardStorage.set(ctx, opts, valueBytes, s, 0, 0L, false)` where `final ShardOpts opts = shardOpts();` is hoisted before the hand-off (**D13** — one hoisted value instead of `socketFinal` / `bypassFinal` / `bigFinal`, R3-N2). This is the largest edit in this task and is why `IGroupTest` (12) is in the green set.
- `RGroup:302` — `this::randomKeyInOneSlot` becomes `ctx -> randomKeyInOneSlot(ctx.slot())`, with `randomKeyInOneSlot` (`RGroup.java:318`) changed from an instance method to a `private static` one and `randomKeyInBucket` (`:347-348`) changed to **`@VisibleForTesting static`** (R4-N6 a — `RGroupTest.groovy:275` calls it); `randomkey()` keeps its `AsyncReply` return.
- `ClusterxCommand:1024`, `ManageCommand:1131`, `InfoCommand:371` — `ctx -> { ctx.slot().flush(); return true; }`, `ctx -> { ctx.slot().setBulkLoad(isOn); return null; }`, `ctx -> new Tuple2<Long, Long>(ctx.slot().getAllKeyCount(), ctx.slot().getAvgTtlInSecond().longValue())`; each rebuilds the `AsyncReply` / `future.whenComplete` shape its current Groovy call site already uses (`ClusterxCommand:1030-1043` keeps its `runOnSocketReactor { ... }` wrapper at `:1022`, `BaseCommand.java:1495-1503`, out of scope).

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest" --tests "io.velo.command.DGroupTest" --tests "io.velo.command.FGroupTest" --tests "io.velo.command.IGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest" --tests "io.velo.command.InfoCommandTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.SlotHubTest"
```
Expected: pass — the residual `R2` counts match the Step 1 list, the residual `R1` counts match, the two baseline specs now assert 59 / 79, and the eight suites green.

**Step 5: Check JaCoCo coverage and the ratchet.**
```bash
python3 scripts/jacoco_cover.py io.velo.command.IGroup 350 480 --src
python3 scripts/jacoco_cover.py io.velo.command.IGroup 565 615 --src
python3 scripts/jacoco_cover.py io.velo.command.RGroup 280 335 --src
scripts/slot_hub_capture_check.sh --no-color
```
Expected: the rewritten per-slot bodies covered; the global ratchet now reports `R2 == 79` and `R1 == 59 + <groovy>` (62 minus the 3 `doSthInSlots` sites: IGroup 2, RGroup 1).

**Step 6: Commit.**
```bash
git add src/main/java/io/velo/command/DGroup.java src/main/java/io/velo/command/FGroup.java src/main/java/io/velo/command/IGroup.java src/main/java/io/velo/command/RGroup.java dyn/src/io/velo/command/ClusterxCommand.groovy dyn/src/io/velo/command/ManageCommand.groovy dyn/src/io/velo/command/InfoCommand.groovy src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy
git commit -m "refactor: migrate the do sth in slots call sites to the slot hub"
git status --short
```

---

### Task 5: Migrate `LocalPersist.cleanUpAsync` to `SlotHub.invokeAllFuture`

**Files:**
- Modify: `src/main/java/io/velo/persist/LocalPersist.java:869-893`
- Test: `src/test/groovy/io/velo/persist/LocalPersistTest.groovy` (new method `test clean up async runs on every slot owner`)
- Test: `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy` (new method `test task 5 lowers the baselines` — **added in Revision 4, R4-N8 a**: Revision 3's Step 1 added this spec but omitted the file from `Files:` and from Step 6's `git add`, leaving it uncommitted)

**Step 1: Write the failing test.** A `LocalPersistTest` method that builds a `MultiWorkerTestHarness(2, 4)` and calls `localPersist.cleanUpAsync()` from the **spec thread** (off-reactor), awaits the returned `CompletableFuture`, and asserts that the `R2` count for `io.velo.persist.LocalPersist` **decreased by exactly 1 and equals 1**. Task 3 deliberately leaves `doSthInSlots` unchanged, so before this task `LocalPersist` has **2** deprecated-helper call sites (`:296` inside `doSthInSlots`, `:874` inside `cleanUpAsync`) and **1** after; the surviving one is `:296`, deleted in Task 12.
**The thread assertion is restated (R3-N10 a).** Revision 2 asked the spec to "assert each slot's cleanup ran on its own owner thread", but `OneSlot.cleanUp()` records no thread and has no seam, so that is not observable. The spec instead asserts the observable half: (i) `cleanUpAsync()` returns a `CompletableFuture` that completes without exception from the spec thread, and (ii) a **separate** `SlotHub.invokeAllFuture(localPersist.initializedSlotNumbers(), ShardServices.unbound(), ctx -> { ownerThreadIds.add(Thread.currentThread().threadId()); return ctx.slot().slot(); })` call in the same spec records, for every slot, the thread id the function actually ran on, and asserts they equal `harness.owners[i].ownerThreadId()`. Plus `test task 5 lowers the baselines`, lowering the two baseline specs from 59 / 79 to **59 / 78** — Revision 2's Step 4 wrongly said the baselines "still assert 59 / 79" while its Step 5 reported `R2 == 78`; Task 5 does remove one `R2` site, so the spec must move.

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.persist.LocalPersistTest.test clean up async runs on every slot owner" --tests "io.velo.SlotHubCaptureCheckTest.test task 5 lowers the baselines"
```
Expected: fail on the `R2` assertion, reporting 2 remaining deprecated-helper call sites in `LocalPersist` (`:296` inside `doSthInSlots`, `:874` inside `cleanUpAsync`) instead of 1, and on the baseline spec still asserting 59 / 79; the behavioural half passes, because `oneSlot.asyncCall` already dispatches to the owner.

**Step 3: Write minimal implementation.** Replace the `Promise<Void>[]` loop with `SlotHub.invokeAllFuture(localPersist.initializedSlotNumbers(), ShardServices.unbound(), ctx -> { ctx.slot().cleanUp(); return null; })` — the fallback is `ShardServices.unbound()` because the body touches only `ctx.slot()` (re-decided D12) — and keep the `indexHandlerPool.cleanUp()` tail (`LocalPersist.java:885-887`).

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.persist.OneSlotTest" --tests "io.velo.OwnershipViolationTest" --tests "io.velo.SlotHubCaptureCheckTest"
```
Expected: pass — `MultiWorkerServerTest` covers the `onStop` path (`MultiWorkerServer.java:1281`); `SlotHubCaptureCheckTest`'s two baseline specs now assert **59 / 78** (this task removes only `LocalPersist:874`, which was never in the Java `R1` baseline).

**Step 5: Check JaCoCo coverage and the ratchet.**
```bash
python3 scripts/jacoco_cover.py io.velo.persist.LocalPersist 865 895 --src
scripts/slot_hub_capture_check.sh --no-color
```
Expected: the new body covered; `R2 == 78`, `R1 == 59 + <groovy>`.

**Step 6: Commit.**
```bash
git add src/main/java/io/velo/persist/LocalPersist.java src/test/groovy/io/velo/persist/LocalPersistTest.groovy src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy
git commit -m "refactor: run local persist clean up through the slot hub"
git status --short
```

---

### Task 6: Batch 1 — the 11 capture-free Java sites

**Files:**
- Modify: `src/main/java/io/velo/command/AGroup.java:513`
- Modify: `src/main/java/io/velo/command/BGroup.java:1461, 1474, 2215`
- Modify: `src/main/java/io/velo/command/BlockingList.java:635`
- Modify: `src/main/java/io/velo/command/BlockingZSet.java:418`
- Modify: `src/main/java/io/velo/DictMap.java:193`
- Modify: `src/main/java/io/velo/command/FGroup.java:123, 177`
- Modify: `src/main/java/io/velo/command/KGroup.java:107`
- Modify: `src/main/java/io/velo/SocketInspector.java:1087`
- Test: `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy`
- Reference: the per-site inventory, D8(a), D11, D12

**Step 1: Write the failing test.** Extend `SlotHubCaptureCheckTest` with `test batch 1 files use no deprecated hand off helper`, asserting the **residual** `R2` per file after this task — **not zero** (R2-N3): `io.velo.command.AGroup` 0, `io.velo.command.BGroup` 9 (`:724, 755, 1412, 1492, 1699, 1758, 2097, 2126, 2232`), `io.velo.command.BlockingList` 2 (`:477, 523`), `io.velo.command.BlockingZSet` 1 (`:384`), `io.velo.DictMap` 0, `io.velo.command.FGroup` 0, `io.velo.command.KGroup` 0, `io.velo.SocketInspector` 0; plus `R1 == 0` for all eight (they are already clean and must stay clean); plus `test task 6 lowers the baselines`, lowering the two Task 1 baseline specs from 59 / 78 to **59 / 67**.

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest.test batch 1 files use no deprecated hand off helper" --tests "io.velo.SlotHubCaptureCheckTest.test task 6 lowers the baselines"
```
Expected: fail with `R2` reporting **23** remaining deprecated-helper call sites across the eight files (AGroup 1, BGroup 12, BlockingList 3, BlockingZSet 2, DictMap 1, FGroup 2, KGroup 1, SocketInspector 1) instead of the residual 12; `R1` is already 0 for all eight files and the spec asserts it stays 0; the baseline specs still assert 59 / 78.

**Step 3: Write minimal implementation.** Under D8(a) the six pure-cleanup sites become `SlotHub.post` with a mandatory `what` label; the other five become `SlotHub.invoke`:
- `BlockingList:635` — `SlotHub.post(slot, ShardServices.unbound(), ctx -> { var inner = BlockingList.getInnerOrNull(); if (inner != null) { inner.removeOne(slotWithKeyHash.rawKey(), one); } }, "BlockingList.removeEverywhere")`. `getInnerOrNull()` resolves on the **calling** thread, which after the migration is the target owner — the same semantics as today.
- `BlockingZSet:418` — the twin, `what` = `"BlockingZSet.removeEverywhere"`.
- `BGroup:1461` — `SlotHub.post(slot, ShardServices.unbound(), ctx -> BlockingList.addOne(key, one), "BlockingList.addOne")`.
- `BGroup:1474` — `SlotHub.post(slot, ShardServices.unbound(), ctx -> BlockingList.removeOne(key, one), "BlockingList.removeOne")`.
- `BGroup:2215` — `SlotHub.post(slot, ShardServices.unbound(), ctx -> BlockingZSet.addOne(key, one), "BlockingZSet.addOne")`.
- `DictMap:193` — **`invoke`, not `post`** (R2-N7). Today it is `oneSlot.asyncRun(() -> oneSlot.appendBinlogRecord(dictRecord)).whenException(e -> log.error(...))` (`DictMap.java:193-198`), and the in-code comment at `:186` is explicit: "A binlog failure here is a REPLICATION event ..., NOT a put failure ... **do not rethrow**". `asyncRun`'s inline branch returns `Promise.ofException(e)` and never throws (`OneSlot.java:676-683`), whereas `post` **rethrows** on the inline path — which for the slots the calling worker owns would propagate out of the `DictMap` monitor (`storeDict` at `:159` is reached only from the `synchronized` `putDict` `:105` / `putDictIfNotExist` `:142`) and abort the remaining slots' broadcast. It becomes `SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> ctx.slot().appendBinlogRecord(dictRecord)).whenException(e -> log.error("Append binlog error (dict is in master cache but not replicated to slave), dict key prefix={}, seq={}, slot={}", keyPrefixOrSuffix, dict.getSeq(), oneSlot.slot(), e))`, preserving both the log payload and the "never hold the `DictMap` monitor across a cross-eventloop wait" property.
- `FGroup:177` — `SlotHub.post(oneSlot.slot(), ShardServices.unbound(), ctx -> { ...rollback body... }, "FGroup.failoverRollback")`; the rollback is best-effort and already logged at `FGroup.java:185`.
- `AGroup:513` — `SlotHub.invoke(firstOneSlot.slot(), ShardServices.unbound(), ctx -> { ctx.slot().appendBinlogRecord(record); return reply; })`; the existing `.whenComplete` at `:516-522` is unchanged.
- `FGroup:123` — `SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> { ...body using ctx.slot()... })`; every reference to the outer `oneSlot` local becomes `ctx.slot()`.
- `KGroup:107` — `SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> collectMatchedKeys(ctx.slot(), pattern, matchMaxCount, scanAllSeq))`; `collectMatchedKeys` is already `static` (`KGroup.java:161`).
- `SocketInspector:1087` — **`invoke`, not `post`** (R2-N7), for the same reason as `DictMap:193`: it is an `asyncRun` site whose failure must not propagate. It becomes `SlotHub.invoke(downstreamSlot, ShardServices.unbound(), ctx -> ctx.slot().getDownstreamRegistry().onDisconnect(downstreamSessionId)).whenException(e -> log.error("Downstream disconnect error, session id={}, slot={}", downstreamSessionId, downstreamSlot, e))`. `invoke` is legal here: `onDisconnect` is an ActiveJ `TcpSocket.Inspector` callback (`SocketInspector.java:32, 1069`) and therefore runs on the net worker's own reactor.

**Count correction (R2-N7, R2-N14 f):** this batch is **six `post`** (the `asyncExecute` sites `BlockingList:635`, `BlockingZSet:418`, `BGroup:1461`, `BGroup:1474`, `BGroup:2215`, `FGroup:177`) and **five `invoke`** (`DictMap:193`, `SocketInspector:1087`, `AGroup:513`, `FGroup:123`, `KGroup:107`). Revision 1's prose said "six `post` / five `invoke`" while its bullets were 8 `post` / 3 `invoke`.

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest" --tests "io.velo.command.AGroupTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest" --tests "io.velo.DictMapTest" --tests "io.velo.command.FGroupTest" --tests "io.velo.command.KGroupTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.SlotHubTest"
```
Expected: pass — the residual `R2` counts match the Step 1 list, `R1 == 0` for the eight files, the two baseline specs now assert 59 / 67, and the nine suites green (`BGroupTest` 26 and `BlockingListTest` 13 / `BlockingZSetTest` 10 are the behavioural guard for the `post` conversion, including `post`'s inline rethrow; `DictMapTest` guards the `invoke` + `.whenException` shape).

**Step 5: Check JaCoCo coverage and the ratchet.**
```bash
python3 scripts/jacoco_cover.py io.velo.command.BlockingList 625 645 --src
python3 scripts/jacoco_cover.py io.velo.command.BlockingZSet 408 428 --src
python3 scripts/jacoco_cover.py io.velo.SocketInspector 1075 1095 --src
python3 scripts/jacoco_cover.py io.velo.DictMap 180 205 --src
python3 scripts/jacoco_cover.py io.velo.SlotHub 1 280 --src
scripts/slot_hub_capture_check.sh --no-color
```
Expected: every converted site covered; `post`'s inline-rethrow and submit-log paths both covered; `invoke`'s `.whenException` path covered at both `asyncRun` sites. Global ratchet: `R2 == 67`, `R1` unchanged at `59 + <groovy>`.

**Step 6: Commit.**
```bash
git add src/main/java/io/velo/command/AGroup.java src/main/java/io/velo/command/BGroup.java src/main/java/io/velo/command/BlockingList.java src/main/java/io/velo/command/BlockingZSet.java src/main/java/io/velo/DictMap.java src/main/java/io/velo/command/FGroup.java src/main/java/io/velo/command/KGroup.java src/main/java/io/velo/SocketInspector.java src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy
git commit -m "refactor: migrate the capture free hand off sites to the slot hub"
git status --short
```

---

### Task 7: Batch 2 — the 13 read fan-outs

**Files:**
- Modify: `src/main/java/io/velo/command/BGroup.java:593, 724` (`BITOP` source reads; `readBitopSourceValues` becomes `private static` taking `(ShardContext, ShardOpts, ...)`)
- Modify: `src/main/java/io/velo/command/EGroup.java:211` (`EXISTS`)
- Modify: `src/main/java/io/velo/command/LGroup.java:431, 440, 447, 466-468, 656, 675, 690, 746, 755` (`LMPOP`). `getRedisList` gains a `(SlotWithKeyHash, ShardContext, ShardOpts)` overload and its `BaseCommand` form becomes a delegate; `lmpopOneKey` becomes `private static` taking `(ShardContext, ShardOpts, ...)`. **`LGroup.saveRedisList`'s `(ShardContext, ShardOpts, ...)` overloads + delegates move HERE from Task 8 (R5-N1):** `lmpopOneKey` calls the **private instance wrapper** `saveRedisList(rl, slotWithKeyHash, dictMap)` at **`:675`** (declared `:466-468`, delegating to `saveRedisList(rl, slotWithKeyHash, this, dictMap)`), so a `private static lmpopOneKey` can neither call that instance method nor read `this.dictMap` — and no `ShardContext` overload of `saveRedisList` existed before Task 8, which would have failed `:compileJava` in Task 7. The migrated `lmpopOneKey` calls `LGroup.saveRedisList(rl, slotWithKeyHash, ctx, opts, DictMap.getInstance())` (a static call, so not a capture) at `:675`.
- Modify: `src/main/java/io/velo/command/MGroup.java:311, 474` (`MGET`, `MSETNX` phase 1)
- Modify: `src/main/java/io/velo/command/PGroup.java:413, 440-442, 441, 451, 496, 500, 518, 536, 575, 582, 606, 642, 743` (`PFCOUNT`, `PFMERGE` sources; `readHllList` and `getHllWithBytes` become `private static` taking `(ShardContext, ShardOpts, ...)`, **and so does `getHll` (`:440-442`) — R5-N1:** `readHllList` calls `getHll(one.slotWithKeyHash())` at **`:500`**, where `getHll` is `private HyperLogLog getHll(SlotWithKeyHash s) { return getHllWithBytes(s).hll(); }` — a `private` **instance** method, so a static `readHllList` could not call it. `getHll` becomes `private static HyperLogLog getHll(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s) { return getHllWithBytes(ctx, opts, s).hll(); }`. **It has THREE callers, not one (R6-N1):** `:500` (inside `readHllList`, the migrated path) **plus the two same-worker callers `:518` (in `pfcount`) and `:582` (in `pfmerge`)**, which pass `shardContext(s.slot())` + `shardOpts()` built from `this`.
- Modify: `src/main/java/io/velo/command/SGroup.java:1193, 1392, 1495, 1667` (`SDIFF`/`SINTER`/`SUNION`, the `*STORE` variants, `SINTERCARD`; `getRedisSet` gains a `(SlotWithKeyHash, ShardContext, ShardOpts)` overload and its `BaseCommand` form becomes a delegate)
- Modify: `src/main/java/io/velo/command/ZGroup.java:677, 702, 1479, 1683, 2822` (`ZDIFF`/`ZINTER`/`ZUNION`, `ZINTERCARD`, `ZMPOP` sources; `getRedisZSet` and `getRedisZSetOrSet` gain `(SlotWithKeyHash, ShardContext, ShardOpts)` overloads and their `BaseCommand` forms become delegates)
- Test: `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy`
- Reference: the per-site inventory, D9, D10, D12, **D13**

**Step 1: Write the failing test.** Extend `SlotHubCaptureCheckTest` with `test batch 2 read fan outs capture no base command`, asserting the **residual** counts per file after this task — **not zero** (R2-N3): `R2` — `io.velo.command.BGroup` 8 (`:755, 1412, 1492, 1699, 1758, 2097, 2126, 2232`), `io.velo.command.EGroup` 0, `io.velo.command.LGroup` 0, `io.velo.command.MGroup` 4 (`:410, 506, 682, 738`), `io.velo.command.PGroup` 1 (`:639`), `io.velo.command.SGroup` 5 (`:1549, 1950, 2036, 2126, 2202`), `io.velo.command.ZGroup` 3 (`:1278, 1925, 2886`); `R1` — the same 21 residual sites, all of which are `R1` violations owned by Tasks 8-9; plus `test task 7 lowers the baselines`, lowering the two Task 1 baseline specs from 59 / 67 to **46 / 54**.

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest.test batch 2 read fan outs capture no base command" --tests "io.velo.SlotHubCaptureCheckTest.test task 7 lowers the baselines"
```
Expected: fail with `R2` reporting **34** remaining deprecated-helper call sites across the seven files (BGroup 9, EGroup 1, LGroup 1, MGroup 6, PGroup 3, SGroup 8, ZGroup 6) instead of the residual 21, `R1` reporting 34 capturing lambdas instead of 21, and the baseline specs still asserting 59 / 67. Revision 1's "those 13 plus the 3 already migrated in Task 6, i.e. `R2 == 16`" was wrong twice over: a migrated site is not counted by `R2` at all, and the seven files hold far more than 16 sites.

**Step 3: Write minimal implementation.** Each lambda becomes `ctx -> ...` with every read routed through `ShardStorage` / `ctx`, using exactly the signatures pinned in Task 3 and passing the D12 `ShardServices` fallback (`servicesSnapshot()` hoisted **outside** the lambda) plus the **D13 `ShardOpts`** (`final ShardOpts opts = shardOpts();` hoisted **outside** the lambda, R3-N2). **Every new `ShardContext` helper overload takes `(ShardContext ctx, ShardOpts opts, ...)`**, because its body reaches storage and therefore needs the origin's `bypass` / `isXGroup` / `big` / `socket` — a `SlotHub`-built context holds the real target slot, so a helper without `opts` would read and write `OneSlot` and break the twelve byPass + cross-slot suites (`SGroupTest.groovy:1734-1747` etc.). Per site:
- `BGroup:724` — `ctx -> readBitopSourceValues(ctx, opts, subList)`, with `readBitopSourceValues` (`BGroup.java:593-603`) changed to `private static` taking `(ShardContext, ShardOpts, List<...>)` and calling `ShardStorage.get(ctx, opts, ...)`.
- `EGroup:211` — `ctx -> { ... ShardStorage.exists(ctx, opts, one.slotWithKeyHash) ... }`.
- `LGroup:690` — `ctx -> lmpopOneKey(ctx, opts, slotWithKeyHash, keyBytes, isLeft, count)`, with `lmpopOneKey` (`LGroup.java:656`) changed to `private static` taking `(ShardContext, ShardOpts, ...)`; its `getCv` / `getValueBytesByCv` calls become `ShardStorage.getCv(ctx, opts, s, loadBigString)` / `ShardStorage.getValueBytesByCv(ctx, opts, cv, s)`, **and its `saveRedisList(rl, slotWithKeyHash, dictMap)` at `:675` becomes `LGroup.saveRedisList(rl, slotWithKeyHash, ctx, opts, DictMap.getInstance())` (R5-N1)** — the instance wrapper at `:466-468` and the `this.dictMap` read both disappear, which is why `saveRedisList`'s `(ShardContext, ShardOpts, ...)` twin + delegate move from Task 8 into this task. Its other two callers (`:746`, `:755`) pass `shardContext(slot)` + `shardOpts()` built from `this`.
- `MGroup:311` — `ctx -> { ... ShardStorage.getCv(ctx, opts, one.slotWithKeyHash, true); ShardStorage.getValueBytesByCv(ctx, opts, cv, one.slotWithKeyHash); ... }`. **Hoist before the hand-off (R2-N8, R3-N2):** `final ShardOpts opts = shardOpts();` — **one** hoisted immutable value instead of Revision 2's four (`socketFinal` / `isXGroupFinal` / `bypassFinal` / `bigFinal`); `ShardOpts.of(this)` reads the private `byPassGetSet` through Task 3's new `public final getByPassGetSet()`.
- `MGroup:474` — `ctx -> { ... ShardStorage.exists(ctx, opts, one.slotWithKeyHash) ... }`.
- `PGroup:536` / `:606` — `ctx -> readHllList(ctx, opts, subList)`, with `readHllList` (`PGroup.java:496`), `getHllWithBytes` (`:413`) **and `getHll` (`:440-442`)** changed to `private static` taking `(ShardContext, ShardOpts, ...)` (R5-N1 — `readHllList` calls `getHll` at `:500`); the `TypeMismatchException` swallow inside `readHllList` (`PGroup.java:501-503`) is preserved. Their other callers (`:441, 451, 575, 642, 743`) pass a context + opts built from `this`. **`getHll`'s two same-worker callers `:518` and `:582` are updated in the same commit to pass `shardContext(s.slot())` + `shardOpts()` (R6-N1)** — Revision 5 said `getHll`'s only caller was `:500`, which would have left `:518` and `:582` calling a 3-arg static with one argument and failed `:compileJava`.
- `SGroup:1392` / `:1495` / `:1667` — `ctx -> SGroup.getRedisSet(other, ctx, opts)`; the static getter gains a `(SlotWithKeyHash, ShardContext, ShardOpts)` overload next to the `BaseCommand` one (`SGroup.java:1193`), and the `BaseCommand` one becomes a one-line **delegate** (D13).
- `ZGroup:1479` / `:1683` — `ctx -> ZGroup.getRedisZSetOrSet(other, ctx, opts)`; `:2822` — `ctx -> { ... ShardStorage.getCv(ctx, opts, ...); ShardStorage.getValueBytesByCv(ctx, opts, ...) ... }`. The `BaseCommand` overloads become delegates.
The `BaseCommand`-taking static getters are **kept as delegates** in this task (Tasks 8-10 and `RGroup.java:618-628` still call them) and removed in Task 12 where no caller remains.

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.EGroupTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.MGroupTest" --tests "io.velo.command.PGroupTest" --tests "io.velo.command.SGroupTest" --tests "io.velo.command.ZGroupTest" --tests "io.velo.command.ZGroupPart2Test" --tests "io.velo.BaseCommandTest" --tests "io.velo.ShardStorageTest"
```
Expected: pass — the residual `R1` / `R2` counts match the Step 1 list, the baseline specs now assert 46 / 54, and the nine suites green.

**Step 5: Check JaCoCo coverage and the ratchet.**
```bash
python3 scripts/jacoco_cover.py io.velo.command.MGroup 300 330 --src
python3 scripts/jacoco_cover.py io.velo.command.PGroup 405 545 --src
python3 scripts/jacoco_cover.py io.velo.command.SGroup 1185 1200 --src
python3 scripts/jacoco_cover.py io.velo.command.ZGroup 670 720 --src
python3 scripts/jacoco_cover.py io.velo.command.LGroup 650 700 --src
scripts/slot_hub_capture_check.sh --no-color
```
Expected: the rewritten lambdas and the new `ShardContext` getter overloads covered; global ratchet `R1 == 46 + <groovy>` (59 minus this task's 13), `R2 == 54` (67 minus 13).

**Step 6: Commit.**
```bash
git add src/main/java/io/velo/command/BGroup.java src/main/java/io/velo/command/EGroup.java src/main/java/io/velo/command/LGroup.java src/main/java/io/velo/command/MGroup.java src/main/java/io/velo/command/PGroup.java src/main/java/io/velo/command/SGroup.java src/main/java/io/velo/command/ZGroup.java src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy
git commit -m "refactor: migrate the cross slot read fan outs to the slot hub"
git status --short
```

---

### Task 8: Batch 3 — the 21 write fan-outs (plus the `BlockingZSet` / `BGroup` twins and delegates that unblock them)

**Files:**
- Modify: `src/main/java/io/velo/command/BGroup.java:660, 708, 755` (`BITOP` dst write; `storeBitopResult` becomes `private static` taking `(ShardContext, ShardOpts, ...)`)
- Modify: `src/main/java/io/velo/command/BGroup.java:2251-2253` — **add the `(ShardContext, ShardOpts, ...)` overload of `completeIfZSetNotEmpty` in THIS task, not Task 9** (R2-N5). `BlockingZSet.completeIfZSetNotEmpty` (`BlockingZSet.java:399-403`) only delegates: `return BGroup.completeIfZSetNotEmpty(slotWithKeyHash, keyBytes, baseCommand, dictMap, one);`. So the `BlockingZSet` `ShardContext` overload added below cannot compile until `BGroup:2251` has one. It needs only `ZGroup.getRedisZSet(s, ctx, opts)` (Task 7) and `ZGroup.saveRedisZSet(rz, s, ctx, opts, dictMap)` (this task), so it is safe here. `BGroup:2251` is `@VisibleForTesting static`, so its `BaseCommand` form is kept **as a delegate** for `BGroupTest`'s 11 call sites until Task 12.
- Modify: `src/main/java/io/velo/command/BlockingZSet.java:361, 384, 400` — **add `(ShardContext, ShardOpts, ...)` overloads of `onZSetSaved` and `completeIfZSetNotEmpty` in THIS task, AND migrate the inner hop at `:384` (R3-N1).** `ZGroup.saveRedisZSet`'s `ShardContext` overload calls `BlockingZSet.onZSetSaved` (`ZGroup.java:747`), so the overload must exist before `saveRedisZSet` can be migrated. The new twin uses `SlotHub.post` for the hop, and the retained `onZSetSaved(SlotWithKeyHash, BaseCommand, DictMap)` becomes a **one-line delegate** to it — so `:384`'s `asyncExecute` disappears here, not in Task 9. This is what lets `BlockingZSet` reach `R1 == 0` / `R2 == 0` in Task 8 and `R2` reach 0 globally in Task 12, despite `RGroup.java:628` (`RESTORE`) and `BGroup.java:2290` permanently calling the `BaseCommand` form.
- Modify: `src/main/java/io/velo/command/CGroup.java:681` (`COPY`)
- Modify: `src/main/java/io/velo/command/DGroup.java:313, 488, 500, 513, 531, 582` (`DEL`; `dumpBytes` becomes `static` taking `(ShardContext, ShardOpts, CompressedValue, SlotWithKeyHash, short slotNumber)` — it is an instance method taking no `BaseCommand`, `DGroup.java:500`; its callers are the `from(this)` copy at `MGroup.java:622-623` / the cross-worker lambda at `MGroup.java:690`, **and the two same-worker callers `DGroup.java:582` (`DUMP`) and `MGroup.java:635` (same-worker `MIGRATE`), which pass a context + opts + `slotNumber` built from `this`** — R3-N6 b). **Its body reaches two more instance members, so both must move too (R4-N4 a):** `isUseHH(slotWithKeyHash.rawKey())` at `:513` — declared `boolean isUseHH(String key)` at `:488`, reading only `localPersist` — becomes **`static boolean isUseHH(String key)`** reading `LocalPersist.getInstance()` (its only caller is `:513`); and `slot(fieldKey)` at `:531` — `BaseCommand.java:747`, reading `this.slotNumber` — becomes the **static** `BaseCommand.slot(fieldKey, slotNumber)` (`BaseCommand.java:721`), which is why `dumpBytes` takes the explicit `short slotNumber`.
- Modify: `src/main/java/io/velo/command/GGroup.java:564-565, 663, 753, 1034, 1055, 1064` (`GEOSEARCHSTORE`; a new `private static saveRedisGeo(ShardContext, ShardOpts, RedisGeo, SlotWithKeyHash)` is added and the existing `@VisibleForTesting void saveRedisGeo(RedisGeo, SlotWithKeyHash)` at `:564-565` becomes a **thin instance wrapper** delegating to it — R4-N6 b: `GGroupTest.groovy:880` calls `gGroup.saveRedisGeo(dstRg, sss)`, which is in Task 8's own green set, so making the instance method `private static` would raise `MissingMethodException`). The same wrapper pattern Task 10 uses for `HGroup`.
- **No longer in this task (R5-N1):** `src/main/java/io/velo/command/LGroup.java:440, 447` — `saveRedisList`'s `(ShardContext, ShardOpts, ...)` overloads + delegates moved to **Task 7**, because `lmpopOneKey:675` needs them. `socket` still travels inside `ShardOpts` (R2-N9 / R3-N2).
- Modify: `src/main/java/io/velo/command/MGroup.java:410, 506, 622-623, 635, 682, 690, 738` (`MSET`, `MSETNX` phase 2, `MIGRATE` same-worker `:635` and cross-worker `:690`, `MIGRATE ... COPY`)
- Modify: `src/main/java/io/velo/command/PGroup.java:372, 382, 474, 483-487, 586, 639, 652, 654, 762, 774` (`PFMERGE` dst merge; `saveHll` / `saveHllBytes` become `private static` taking `(ShardContext, ShardOpts, ...)`, **and so does `mergeHllInto` (`:483-487`) — R5-N1:** the migrated `:639` lambda calls `mergeHllInto(dstHll, hll)` at **`:652`**, where `mergeHllInto` is a `private` **instance** method, so leaving it non-static keeps `this` captured inside `:639`'s lambda and Task 8's `R1 == 0` assertion for `PGroup` fails. It becomes **`private static void mergeHllInto(HyperLogLog dstHll, HyperLogLog srcHll)` — the same two parameters, NO `ShardContext` / `ShardOpts`** (its body only calls `dstHll.merge(srcHll)`). **It has FOUR callers, not one (R6-N1): `:518`, `:558`, `:582` and `:652` — all four stay valid unchanged**, because the signature does not change.)
- Modify: `src/main/java/io/velo/command/RGroup.java:432` (`RENAME` / `RENAMENX`)
- Modify: `src/main/java/io/velo/command/SGroup.java:1202, 1211, 1221, 1549, 1950, 2036, 2126, 2202` (`*STORE` finish, `SORT ... STORE`, `SMOVE`; `saveRedisSet` `(ShardContext, ShardOpts, ...)` overloads; the `BaseCommand` forms become delegates)
- Modify: `src/main/java/io/velo/command/ZGroup.java:725, 732, 1278, 1925, 2886` (`Z*STORE` dst, `ZRANGESTORE`, `ZMPOP` save; `saveRedisZSet` `(ShardContext, ShardOpts, ...)` overloads; the `BaseCommand` forms become delegates)
- Test: `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy`, `src/test/groovy/io/velo/ShardStorageTest.groovy` (the delegate spec), plus a new `src/test/groovy/io/velo/CrossSlotLsnTest.groovy`
- Reference: the per-site inventory, D8, D9, D10, D12, **D13**, R2-N5, R2-N9, R3-N1, R3-N2, R3-N6, R3-N10 c

**Step 1: Write the failing test.** Extend `SlotHubCaptureCheckTest` with `test batch 3 write fan outs capture no base command`, asserting the **residual** counts per file after this task — **not zero** (R2-N3): `R2` — `io.velo.command.BGroup` 7 (`:1412, 1492, 1699, 1758, 2097, 2126, 2232`), `io.velo.command.BlockingZSet` **0** (R3-N1 — its `:384` hop is migrated here), `io.velo.command.CGroup` 0, `io.velo.command.DGroup` 0, `io.velo.command.GGroup` 0, `io.velo.command.MGroup` 0, `io.velo.command.PGroup` 0, `io.velo.command.RGroup` 6 (the six chain sites `:819, 833, 846, 1020, 1034, 1057` — `:432` is migrated here), `io.velo.command.SGroup` 0, `io.velo.command.ZGroup` 0; `R1` — BGroup 7, RGroup 6, `BlockingZSet` 0, everything else 0. Plus `test task 8 lowers the baselines`, lowering the two baseline specs from 46 / 54 to **25 / 33**. Plus `test retained base command overload delegates to its shard context twin` in `ShardStorageTest` (R3-N1): `ZGroup.saveRedisZSet(rz, s, baseCommand, dictMap)` and `BlockingZSet.onZSetSaved(s, baseCommand, dictMap)` produce the same observable result as their `ShardContext` twins, and the `BaseCommand` form contains no hand-off of its own (the ratchet's per-file `R2 == 0` for `BlockingZSet` is the mechanical half of the same assertion). Plus `CrossSlotLsnTest.'test cross slot store records the destination slot lsn'` (R2-N9): a `MultiWorkerTestHarness` spec that writes through `SGroup.saveRedisSet(rhk, dstSlotWithKeyHash, ctx, opts, dictMap)` with a real client socket and asserts `VeloUserDataInSocket.recordLastLsn(dstSlot, lsn)` (`VeloUserDataInSocket.java:87`) advanced for the **destination** slot — the assertion that fails if `socket` is dropped from `ShardOpts`. **Its three preconditions (R3-N10 c):** `oneSlot.getSeqBinlog() != null`, `oneSlot.getDynConfig().isBinlogOn()` (`BaseCommand.java:1393-1395`), and a socket carrying a `VeloUserDataInSocket` (`SocketInspectorTest.mockTcpSocket()`); `MultiWorkerTestHarness` provides none of them, so the spec sets all three up.

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest.test batch 3 write fan outs capture no base command" --tests "io.velo.SlotHubCaptureCheckTest.test task 8 lowers the baselines" --tests "io.velo.ShardStorageTest.test retained base command overload delegates to its shard context twin" --tests "io.velo.CrossSlotLsnTest"
```
Expected: fail with `R2` reporting **34** remaining deprecated-helper call sites across the ten files (BGroup 8, BlockingZSet 1, CGroup 1, DGroup 1, GGroup 3, MGroup 4, PGroup 1, RGroup 7, SGroup 5, ZGroup 3) instead of the residual 13, `R1` reporting 34 capturing lambdas instead of 13, the baseline specs still asserting 46 / 54, the delegate spec failing because no `ShardContext` twin exists, and `CrossSlotLsnTest` failing because `SGroup.saveRedisSet` has no `ShardOpts`-carrying `ShardContext` overload.

**Step 3: Write minimal implementation.** Every lambda becomes `ctx -> ...` with writes routed through `ShardStorage` (Task 3's pinned signatures), passing the D12 `ShardServices` fallback and hoisting **one** `final ShardOpts opts = shardOpts();` before each hand-off (D13 / R3-N2 — replacing Revision 2's four hoisted locals `socketFinal` / `isXGroupFinal` / `bigFinal` / `bypassFinal`):
- `BGroup:755` — `ctx -> storeBitopResult(ctx, opts, dstS, computeBitop(...))`; `storeBitopResult` (`BGroup.java:660-667`) becomes `private static` taking `(ShardContext, ShardOpts, ...)`, calling `ShardStorage.set` / `ShardStorage.remove`; its other caller `:708` passes `shardContext(slot)` + `shardOpts()` from `this`. `computeBitop` is already `static` (`BGroup.java:617`).
- `BGroup:2251` — add `static boolean completeIfZSetNotEmpty(ShardContext ctx, ShardOpts opts, SlotWithKeyHash slotWithKeyHash, byte[] keyBytes, DictMap dictMap, BlockingZSet.PromiseWithMinOrMaxAndCreatedTime one)` (R2-N5), and turn the `@VisibleForTesting static` `BaseCommand` overload into a one-line delegate (D13) — `BGroupTest`'s 11 call sites keep compiling.
- `BlockingZSet:361` / `:400` — add `onZSetSaved(SlotWithKeyHash, ShardContext, ShardOpts, DictMap)` and `completeIfZSetNotEmpty(SlotWithKeyHash, byte[], ShardContext, ShardOpts, DictMap, one)`. **The new `onZSetSaved` twin carries the hop as `SlotHub.post(slot, ctx.services(), ctx2 -> completeIfZSetNotEmpty(slotWithKeyHash, keyBytes, ctx2, opts, dictMap, one), "BlockingZSet.onZSetSaved")`** — preserving the documented self-re-entrancy (`BlockingZSet.java:352-355`: "a completion pops and saves again which re-enters this method, hence the snapshot before scheduling"), the `snapshot` array at `:377` and the one-shot delivery arbiter. **The fallback is `ctx.services()`, not `servicesSnapshot()` (R4-N3 a):** `onZSetSaved` is a `static` method of `BlockingZSet`, which is **not** a `BaseCommand` (`BlockingZSet.java:31`), so an unqualified `servicesSnapshot()` does not compile; the enclosing method already holds a `ShardContext ctx`, so `ctx.services()` is the same value and compiles. The two retained `BaseCommand` forms become one-line delegates, so `:384`'s `asyncExecute` is gone (R3-N1).
- `CGroup:681` — `SlotHub.post(dstSlot, servicesSnapshot(), ctx -> { ... ShardStorage.exists(ctx, opts, ...); ShardStorage.setCv(ctx, opts, ...); ... }, "CGroup.copyCrossWorker")`. Under D8(a) this stays fire-and-forget; the existing `catch (Exception e)` block at `:692-697` and the inline `asyncReply.complete(...)` calls are preserved. `srcCv` is still produced on the src worker and mutated on the dst worker — a pre-existing C3 hazard this task does not fix; record it as a deviation.
- `DGroup:313` — `ctx -> { ... ShardStorage.remove(ctx, opts, slotWithKeyHash) ... }`. `DGroup:500` `dumpBytes` becomes `static byte[] dumpBytes(ShardContext ctx, ShardOpts opts, CompressedValue cv, SlotWithKeyHash s, short slotNumber)` (R4-N4 a — the extra `slotNumber` replaces `this.slotNumber` for the `slot(fieldKey)` call at `:531`), and `DGroup.isUseHH(String)` (`:488`) becomes `static` in the same commit; its three callers pass a context + opts + `slotNumber`: `MGroup:690` (cross-worker, inside the migrated lambda — the `dGroup` `from(this)` copy at `:622-623` is deleted, and `final short slotNumberFinal = slotNumber;` is hoisted before the hand-off, so the call is **`DGroup.dumpBytes(ctx, opts, cv, one.slotWithKeyHash, slotNumberFinal)`** — all five arguments, R5-N3), `DGroup:582` (`DUMP`, same worker, `shardContext(slot)` + `shardOpts()` + `slotNumber`), `MGroup:635` (same-worker `MIGRATE`, same) — R3-N6 b.
- `GGroup:753` — `ctx -> ShardStorage.removeDelay(ctx, opts, dstS)`; `:1034` — `ctx -> ZGroup.saveRedisZSet(dstRz, dstS, ctx, opts, dictMap)`; `:1064` — `ctx -> GGroup.saveRedisGeo(ctx, opts, dstRg, dstS)` — the **new `private static` twin**; the existing `@VisibleForTesting` instance method at `:564-565` stays as a wrapper that calls the twin with `shardContext(s.slot())` + `shardOpts()` (R4-N6 b), and its other callers `:663`, `:1055` keep calling the instance form.
- `MGroup:410` — `ctx -> { for (var one : subList) { ShardStorage.set(ctx, opts, one.valueBytes, one.slotWithKeyHash, 0, 0L, false); } }`; `:506` — exists-then-set in one `ShardFn`; `:682` — `ctx -> { ... ShardStorage.getCv(ctx, opts, ...); DGroup.dumpBytes(ctx, opts, cv, one.slotWithKeyHash, slotNumberFinal) ... }` — **all five arguments (R6-N2)**; `:738` — `SlotHub.post(slot, servicesSnapshot(), ctx -> ShardStorage.removeDelay(ctx, opts, slotWithKeyHash), "MGroup.migrateCopyRemove")`, nested in the existing `whenComplete`.
- `PGroup:639` — `ctx -> { ... getHllWithBytes(ctx, opts, dstS) ... PGroup.mergeHllInto(dstHll, hll) ... saveHll(ctx, opts, dstS, dstHll, expireAt) ... }`; `saveHll` / `saveHllBytes` (`PGroup.java:372, 382`) become `private static` taking `(ShardContext, ShardOpts, ...)`, other callers `:474, 586, 654, 762, 774` updated. **`mergeHllInto` (`:483-487`) becomes `private static` with its two existing `(HyperLogLog, HyperLogLog)` parameters — it takes NO `(ShardContext, ShardOpts, ...)` (R6-N1)**, so its four callers `:518`, `:558`, `:582`, `:652` need no edit. Revision 5's Step 3 said it took `(ShardContext, ShardOpts, ...)`, contradicting its own `Files:` line.
- `RGroup:432` — `ctx -> { ... ShardStorage.exists(ctx, opts, dstS); ShardStorage.setCv(ctx, opts, srcCv, dstS); ... }`. The lambda currently completes `asyncReply` from inside itself (`:437, 446, 453`) **and** from the `whenComplete` (`:460-474`); both stay, because `AsyncReply` is `CompletableFuture`-backed and first-wins.
- `SGroup:1549` — `ctx -> { if (rhkToSave == null) { ShardStorage.removeDelay(ctx, opts, dstSlotWithKeyHash); } else { SGroup.saveRedisSet(rhkToSave, dstSlotWithKeyHash, ctx, opts, dictMap); } }`; `:1950` / `:2036` / `:2126` — `ctx -> LGroup.saveRedisList(dstRl, dstSlotWithKeyHash, ctx, opts, dictMap)`; `:2202` — `ctx -> { ... SGroup.getRedisSet(dstSlotWithKeyHash, ctx, opts) ... SGroup.saveRedisSet(dstRhk, dstSlotWithKeyHash, ctx, opts, dictMap); ... }`.
- `ZGroup:1278` / `:1925` / `:2886` — `ctx -> ZGroup.saveRedisZSet(rz, dstSlotWithKeyHash, ctx, opts, dictMap)`, whose `ShardContext` overload calls the new `BlockingZSet.onZSetSaved(slotWithKeyHash, ctx, opts, dictMap)` overload, which in turn delegates to the new `BGroup.completeIfZSetNotEmpty(ctx, opts, ...)` overload.
**`socket` travels inside `ShardOpts` on every `save*` `ShardContext` overload (R2-N9, R3-N2).** Today every cross-slot write through a `save*` helper reaches `baseCommand.set(...)` → `updateLastSetLsnIfPresent` (`BaseCommand.java:1392-1397`) → `SocketInspector.updateLastSetLsn` → `VeloUserDataInSocket.recordLastLsn` (`VeloUserDataInSocket.java:87`), which `WAIT` iterates (`WGroup.java:96-106`). Without it, cross-slot writes silently stop updating the per-slot LSN table.
The `BaseCommand`-taking static overloads stay **as delegates** (Task 9, Task 10 and `RGroup.java:618-628` still call some of them); Task 12 removes only those with no caller left.

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest" --tests "io.velo.ShardStorageTest" --tests "io.velo.CrossSlotLsnTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.BlockingZSetTest" --tests "io.velo.command.CGroupTest" --tests "io.velo.command.DGroupTest" --tests "io.velo.command.GGroupTest" --tests "io.velo.command.MGroupTest" --tests "io.velo.command.PGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.SGroupTest" --tests "io.velo.command.ZGroupTest" --tests "io.velo.command.ZGroupPart2Test" --tests "io.velo.BaseCommandTest"
```
Expected: pass — the residual `R1` / `R2` counts match the Step 1 list, the baseline specs now assert 25 / 33, `BlockingZSetTest` green with both new overloads and both delegates present, the delegate spec green, `CrossSlotLsnTest` green, and the eleven suites green — including the byPass + cross-slot specs `SGroupTest.groovy:1734-1747` and `ZGroupPart2Test.groovy:684-685`, which are the R3-N2 guard.

**Step 5: Check JaCoCo coverage and the ratchet.**
```bash
python3 scripts/jacoco_cover.py io.velo.command.CGroup 660 700 --src
python3 scripts/jacoco_cover.py io.velo.command.MGroup 400 520 --src
python3 scripts/jacoco_cover.py io.velo.command.MGroup 615 700 --src
python3 scripts/jacoco_cover.py io.velo.command.SGroup 1540 1570 --src
python3 scripts/jacoco_cover.py io.velo.command.ZGroup 720 755 --src
python3 scripts/jacoco_cover.py io.velo.command.DGroup 495 590 --src
python3 scripts/jacoco_cover.py io.velo.command.GGroup 560 580 --src
python3 scripts/jacoco_cover.py io.velo.command.PGroup 365 400 --src
python3 scripts/jacoco_cover.py io.velo.command.BlockingZSet 355 430 --src
scripts/slot_hub_capture_check.sh --no-color
```
Expected: the rewritten write lambdas, the new `(ShardContext, ShardOpts, ...)` `save*` overloads, both `BlockingZSet` delegates, and `DGroup.dumpBytes`'s static form covered; global ratchet `R1 == 25 + <groovy>` (46 minus this task's 21), `R2 == 33` (54 minus 21).

**Step 6: Commit.**
```bash
git add src/main/java/io/velo/command/BGroup.java src/main/java/io/velo/command/BlockingZSet.java src/main/java/io/velo/command/CGroup.java src/main/java/io/velo/command/DGroup.java src/main/java/io/velo/command/GGroup.java src/main/java/io/velo/command/MGroup.java src/main/java/io/velo/command/PGroup.java src/main/java/io/velo/command/RGroup.java src/main/java/io/velo/command/SGroup.java src/main/java/io/velo/command/ZGroup.java src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy src/test/groovy/io/velo/ShardStorageTest.groovy src/test/groovy/io/velo/CrossSlotLsnTest.groovy
git commit -m "refactor: migrate the cross slot write fan outs to the slot hub"
git status --short
```

---

### Task 9: Batch 4 — the 15 blocking and move-chain sites

**Files:**
- Modify: `src/main/java/io/velo/command/BGroup.java:1412, 1492, 1511, 1619, 1699, 1705, 1719-1722, 1735, 1758, 1778, 1859, 2017, 2097, 2103, 2126, 2132, 2157, 2191, 2232` — the seven blocking sites plus the remaining `(BaseCommand, DictMap, ...)` helpers (`:2251`'s `(ShardContext, ShardOpts, ...)` overload and delegate were already added in Task 8, R2-N5 / R3-N1). **The three `private static` helpers are converted IN PLACE here, together with every one of their callers (R5-N2):**
  - `popMpopReply(BaseCommand, DictMap, ...)` (`:1735`, `private static`) is reached through the **instance wrapper** `private Reply popMpopReply(...)` at **`:1719-1722`**, which calls it with `(this, dictMap, ...)` at `:1721`. The wrapper's callers are **`:1619`** (same-worker) and **`:1705`** — the latter is **inside the migrated `:1699` lambda**, so calling the instance wrapper from there captures `this` and fails Task 9's `R1 == 0` assertion. `:1705` must call the **static** twin directly, and the instance wrapper at `:1719-1722` is deleted with `:1619` updated to pass `shardContext(slot)` + `shardOpts()`.
  - `popZSetOneReply(BaseCommand, DictMap, ...)` (`:2157`, `private static`) has the same-worker caller **`:1859`** (`popZSetOneReply(this, dictMap, ...)`) beside the cross-worker `:2103`; both are updated.
  - `popZSetValuesReply(BaseCommand, DictMap, ...)` (`:2191`, `private static`) has the same-worker caller **`:2017`** beside the cross-worker `:2132`; both are updated.
  **Consequence for Task 12: nothing is left in `BGroup.java` to delete** — these three are converted in place here, so Task 12 must drop `BGroup.java` from its `Files:` and `git add` (Revision 4's text said they were both converted in place in Tasks 7-9 *and* deletable in Task 12 — a self-contradiction).
- Modify: `src/main/java/io/velo/command/BlockingList.java:275, 291, 398-406, 419, 475-477, 521-523` — **`setReplyIfBlockingListExist` gains a `(ShardServices fallback, ShardOpts opts, ...)` twin — NOT a `ShardContext` twin (R4-N3 c).** It is declared `public static byte[][] setReplyIfBlockingListExist(String key, boolean addFirst, byte[][] elementValueBytesArray, BaseCommand baseCommand)` at `:419`: it takes a **`String key`, not a `SlotWithKeyHash`**, because each woken `BLMOVE` waiter targets its own `xx.dstSlotWithKeyHash.slot()` (`:472`), so there is no single slot to build a `ShardContext` from; and its two `@TestOnly` wrappers (`:398-406`, called from 29 sites in `BlockingListTest`) pass **`baseCommand == null`**. The twin therefore takes the fallback services and the origin options explicitly, and the `BaseCommand` delegate guards both nulls:
```java
public static byte[][] setReplyIfBlockingListExist(String key, boolean addFirst, byte[][] arr, BaseCommand baseCommand) {
    return setReplyIfBlockingListExist(key, addFirst, arr,
            baseCommand != null ? baseCommand.servicesSnapshot() : ShardServices.unbound(),
            baseCommand != null ? ShardOpts.of(baseCommand) : ShardOpts.empty());
}
```
  The `rGroup` `from(baseCommand)` copy (`:476` and `:522`; `new RGroup(...)` is at **`:475` and `:521`**, `dstOneSlot.asyncExecute(...)` at `:477` and `:523` — anchors corrected in Revision 5, R5-N5) is deleted; **the two `@TestOnly` wrappers at `:400` / `:405` keep passing `null`** and therefore take the `unbound()` / `empty()` branch (R3-N6 a); **and a minimal `@TestOnly` accessor is added for the spec (R3-N4):** `static int registeredWaiterCountOnCurrentWorker(String key)`, which resolves the `Inner` on the **calling** thread and returns `-1` when the thread owns none — `getInnerOrNull()` (`:275`), `getInner()` (`:291`) and `inners` (`:216`) are all `private`, so a spec cannot reach them without violating `AGENTS.md`'s visibility rule.
- **No production change in `LGroup.java` (R5-N3):** `LGroup.java:953` (`BlockingList.setReplyIfBlockingListExist(key, addFirst, valueBytesArr, this)`) **keeps calling the `BaseCommand` delegate unchanged** — the delegate itself is added to `BlockingList.java` in this task, and it null-guards both arguments. Revision 4's `Files:` said `:953` "passes `shardContext(slot)` + `shardOpts()`", which was stale text from before `setReplyIfBlockingListExist` dropped its `ShardContext` twin (R4-N3 c) and contradicted Step 3. **`LGroup.java` is therefore not in this task's `Files:` or `git add`.**
- Modify: `src/main/java/io/velo/command/RGroup.java:746, 819, 833, 846, 888, 906, 919, 937, 949-970, 977, 989, 1020, 1034, 1044, 1057, 1074, 1077` — the six chain sites, **plus four more instance methods that the chain reaches and that must move with it (R4-N4 b)**; anchors corrected in Revision 5 (R5-N5): `moveDstCallback` is at **`:746`** (not `:745`), `checkDstTypeOnDstWorker` at **`:906`** (not `:911`), `popFromSource` at **`:937`** (not `:944`); `popFromList` `:919`, `doBlockWhenMove` `:949`, `pushToDestination` `:1074` were already right. `:977` and `:989` are the two same-worker `doBlockWhenMove` callers added in Revision 5:
  - `doBlockWhenMove` (`:949`, `private AsyncReply`) — called from **inside hop 2** (`:1044`) **and from the two same-worker branches `:977` and `:989`**; leaving it non-static keeps `this` captured in hop 2's lambda, so `R1` could never reach 0. It becomes **`private static` with its existing six parameters unchanged** (`String srcKey, boolean srcLeft, double timeoutSeconds, SlotWithKeyHash dstSlotWithKeyHash, boolean dstLeft, ITcpSocket reqSocket`) — **no `ShardServices` / `ShardOpts` parameters (R5-N3):** its body (`:949-970`) reads neither; it only builds `DstKeyAndDstLeftWhenMove` + `AsyncReply`, calls the static `BlockingList.addBlockingListPromiseByKey`, and arms `Reactor.getCurrentReactor().delay(...)`. Adding two unused parameters would have been dead weight, and the three callers (`:977`, `:989`, `:1044`) compile unchanged.
  - `popFromList` (`:919`, `private byte[]`) — called by `popFromSource` (`:946`) **and** by `moveOnCurrentWorker` (`:888`); `popFromSource` cannot become static unless `popFromList` does, and `:888` must be updated to pass a context + opts.
  - `popFromSource` (`:937`), `checkDstTypeOnDstWorker` (`:906`), `pushToDestination` (`:1074`) — become `private static` taking `(ShardContext, ShardOpts, ...)`.
  - `moveDstCallback` (`:746`) — declared **package-private** `void moveDstCallback(...)`, and `BlockingList` calls `rGroup.moveDstCallback(...)` today; it becomes **package-private `static`**, **not** `private static` (Revision 3 said `private static`, which would break `BlockingList:477` / `:523`).
- **Not in this task any more:** `BlockingZSet.java:384` — its hop moved to **Task 8** with the `onZSetSaved` twin and delegate (R3-N1). `BlockingZSet` therefore already sits at `R1 == 0` / `R2 == 0` when Task 9 starts; Task 9 only *asserts* it.
- Test: `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy`, plus a new `src/test/groovy/io/velo/command/RGroupMoveChainThreadTest.groovy`
- Reference: the per-site inventory, D8(a), D9, D10, D11, D12, **D13**, R2-N15, R3-N1, R3-N4, R3-N5, R3-N6

**Step 1: Write the failing test.** Extend `SlotHubCaptureCheckTest` with `test batch 4 blocking sites capture no base command`, asserting `R1 == 0` and `R2 == 0` for `io.velo.command.BGroup`, `io.velo.command.BlockingList`, `io.velo.command.BlockingZSet` and `io.velo.command.RGroup` — **these four files really do reach zero at this task**, because Task 8 already took `BGroup:755`, `RGroup:432` **and `BlockingZSet:384`** (R3-N1) and Task 6 took `BlockingList:635` / `BlockingZSet:418`. Plus `test task 9 lowers the baselines`, lowering the two baseline specs from **25 / 33** to **10 / 18**. Additionally create `RGroupMoveChainThreadTest.groovy` with `test block move delay and registration stay on the source worker`, which drives a `BLMOVE` whose src and dst slots are on two different harness workers and asserts the **two concrete observables** (R2-N15 — nothing in `RGroup.java:959-967` records which reactor armed `reactor.delay`, so the assertion must be indirect):
1. **Registration side (R3-N4):** `harness.runOnWorker(srcWorker) { BlockingList.registeredWaiterCountOnCurrentWorker(srcKey) }` (`MultiWorkerTestHarness.groovy:131-149`) must be **≥ 1**, and `harness.runOnWorker(dstWorker) { BlockingList.registeredWaiterCountOnCurrentWorker(srcKey) }` must be **0**. `addBlockingListPromiseByKey` (`RGroup.java:955`) registers into a worker-resolved `Inner`, so this is directly observable through the new `@TestOnly` accessor.
2. **Timeout side:** let the `reactor.delay` timeout (`RGroup.java:960`) fire and assert, inside the completed `AsyncReply`'s continuation, that `Thread.currentThread().threadId() == harness.owners[srcWorker].ownerThreadId()`. That is the only way to observe which reactor armed the delay without adding production instrumentation.

**The setup that reaches the blocking branch inside hop 2 (R3-N5).** A `BLMOVE` with a **missing** source never hops: `moveBlock` (`RGroup.java:971`) calls `doBlockWhenMove` **inline** when `cvSrc == null` (`:976-977`) or the decoded list is empty (`:988-989`), and only reaches `moveBlockCrossWorker` (`:997`) with a non-empty source. The blocking branch inside hop 2 (`:1042-1055`) runs only when `popFromSource` returns `null` **there**. The spec therefore: (i) puts a **non-empty** list at the source key and a destination key on the other worker, with **`rGroup.crossRequestWorker = true`** — the public setter `setCrossRequestWorker(boolean)` (`BaseCommand.java:307`), **not** the `protected` field `isCrossRequestWorker` (`:295`), so `scripts/test_field_access_check.sh` stays clean (R4-N11); `SGroupTest.groovy:1737` is the precedent; (ii) inside **one** `harness.runOnWorker(srcWorker) { ... }` closure, calls `moveBlock(...)` and then **empties the source inline** — the loop cannot run hop 2 until the closure returns, so the ordering is deterministic; (iii) asserts the returned `CommandResult` is an `AsyncReply`, so the inline path cannot satisfy the spec; (iv) probes the **destination** worker first (`runOnWorker(dstWorker)`) so hop 1 has completed before `runOnWorker(srcWorker)` inspects the registration; (v) then lets the timeout fire and checks the continuation's thread id. Without (ii) the spec passes under **any** migration and proves nothing.

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest.test batch 4 blocking sites capture no base command" --tests "io.velo.SlotHubCaptureCheckTest.test task 9 lowers the baselines" --tests "io.velo.command.RGroupMoveChainThreadTest"
```
Expected: the ratchet method fails with `R1` reporting **15** capturing lambdas (BGroup 7, BlockingList 2, RGroup 6 — `BlockingZSet` is already 0 after Task 8) and `R2` reporting the same 15; the baseline specs still assert 25 / 33. `RGroupMoveChainThreadTest` **passes** in the red state — it asserts today's behaviour, which the migration must preserve; it exists to fail if the migration changes it, not to fail now. Say so in the task's validation note.

**Step 3: Write minimal implementation.** **11 of the 15 sites become `SlotHub.post` and 4 become `SlotHub.invoke` (R4-N4 b iv).** `post` preserves `asyncExecute`'s exact hop-by-hop reactor semantics and its inline rethrow; the four `asyncCall` sites (`BGroup:1412, 1699, 2097, 2126`) return a `Promise<Reply>` that is chained with `.then(reply -> ... popOtherKey*(fromIndex + 1, ...))`, so they must keep a promise and become `SlotHub.invoke`. Revision 3's "every one of these 15 sites becomes `SlotHub.post`" was wrong for those four — a `post` has no promise to chain.
- `BGroup:1412` / `:1699` / `:2097` / `:2126` — the four `asyncCall` sites in `popOtherKeyAsync` (`:1412`), `popOtherKeyMpopAsync` (`:1699`), `popOtherKeyZAsync` (`:2097`) and `popOtherKeyZMpopAsync` (`:2126`). Each is `localPersist.oneSlot(slot).asyncCall(() -> { ... }).then(reply -> reply != null ? Promise.of(reply) : popOtherKey*(fromIndex + 1, ...))`. They become **`SlotHub.invoke(slot, servicesSnapshot(), ctx -> { ... })`** using the `(ShardContext, ShardOpts, ...)` overloads with `final ShardOpts opts = shardOpts();` hoisted outside. **The recursive `.then(reply -> ... popOtherKey*(fromIndex + 1, ...))` chain stays on the origin reactor and keeps capturing `this`.** That is deliberate: it is not a hand-off lambda, so `R1` does not flag it (the attribution rule only inspects arguments of a helper invoke). State this in a code comment so a later reviewer does not "fix" it.
- `BGroup:1492` / `:1758` / `:2232` — `SlotHub.post(slot, servicesSnapshot(), ctx -> completeIfListNotEmpty(ctx, opts, slotWithKeyHash, keyBytes, one, isLeft), "BGroup.recheckBlockingList")` and its `Mpop` / `ZSet` twins, using the `(ShardContext, ShardOpts, ...)` overloads of the three `@VisibleForTesting static` helpers; each `BaseCommand` form becomes a delegate (D13).
- `BlockingList:477` / `:523` — today `dstOneSlot.asyncExecute(() -> rGroup.moveDstCallback(xx.dstSlotWithKeyHash, xx.dstLeft, leftValueBytes, promise.asyncReply::complete))` with `rGroup` built by `new RGroup(null, baseCommand.getData(), promise.socket())` + `rGroup.from(baseCommand)` at `:475-476`. After migration: `SlotHub.post(dstSlot, fallback, ctx -> RGroup.moveDstCallback(ctx, opts.withSocket(promise.socket()), xx.dstSlotWithKeyHash, xx.dstLeft, leftValueBytes, promise.asyncReply::complete), "BlockingList.moveDstCallback")` with `moveDstCallback` changed to **package-private `static`** taking `(ShardContext, ShardOpts, ...)`. **The `rGroup` object and its `from(baseCommand)` copy are deleted** — that is the point of the task. The `AsyncReply` is still settled from the dst worker, which is safe (`AsyncReply.java:20-21`).
  - **`ShardOpts.withSocket` is mandatory here (R4-N3 b — Bug 96.4).** Today the destination write is attributed to the **blocked waiter's** socket, `promise.socket()`, **not** the pushing client's: `new RGroup(null, baseCommand.getData(), promise.socket())` at **`BlockingList.java:475` and `:521`** (Revision 4 cited `:476` / `:523`; `:476` and `:522` are the `rGroup.from(baseCommand)` lines and `:477` / `:523` are the `dstOneSlot.asyncExecute(...)` lines — R5-N5). `BlockingListTest.groovy:301-331` (`when: 'move delivery attributes destination write to the blocked waiter socket, not the pusher socket (bug 96.4)'`) asserts exactly that — `waiterSockLeft`'s per-slot LSN > 0 while `pusherSockLeft`'s is empty (`:328-331`). Passing the pusher's `opts` unchanged would attribute the write to `pusherSock` and fail `BlockingListTest` in Task 9's own green set. Task 3 therefore adds `public ShardOpts withSocket(@Nullable ITcpSocket socket) { return new ShardOpts(bypass, isXGroup, big, socket); }`, and both call sites use `opts.withSocket(promise.socket())`.
  - `setReplyIfBlockingListExist` stays `byte[][]`-returning; its `baseCommand` parameter is replaced by `(ShardServices fallback, ShardOpts opts)` (R4-N3 c — no `ShardContext`, because the method takes a `String key` and each waiter targets its own slot), its `BaseCommand` form becomes the null-guarding delegate shown in Files, and the two `@TestOnly` wrappers at `:400` / `:405` keep passing `null`.
  - `LGroup.java:953` (`BlockingList.setReplyIfBlockingListExist(key, addFirst, valueBytesArr, this)`) keeps calling the `BaseCommand` delegate, which now supplies `servicesSnapshot()` + `ShardOpts.of(this)`.
- `RGroup:819` / `:833` / `:846` and `:1020` / `:1034` / `:1057` — the six chain hops become `SlotHub.post(..., servicesSnapshot(), ...)`, with `checkDstTypeOnDstWorker`, `popFromSource`, `popFromList`, `pushToDestination` **and `doBlockWhenMove`** changed to `private static` (R4-N4 b) — the last one because hop 2 calls it at `:1044`, so a non-static `doBlockWhenMove` would keep `this` captured inside hop 2's lambda and `R1` could never reach 0. `popFromList` also has a second caller, `moveOnCurrentWorker` (`:888`), which is updated to pass a context + opts. **The nesting is kept as-is** (hop 2 submitted from hop 1's body, hop 3 from hop 2's body), because that is what keeps each hop's continuation on the loop that executed the previous hop's body and therefore keeps `doBlockWhenMove`'s `reactor.delay` (`:960`) and `BlockingList.addBlockingListPromiseByKey` (`:955`) on the **src** worker. The `reqSocket` snapshot at `:974` (the bug-96.4 fix) stays and is **passed directly as `doBlockWhenMove`'s 6th `ITcpSocket` parameter** — `doBlockWhenMove` keeps its existing six parameters and takes no `ShardOpts` (R5-N3 / R6-N2). `ShardOpts.socket()` is what the hop bodies use, and `BlockingList`'s `moveDstCallback` uses `promise.socket()` instead (R4-N3 b).
- `BlockingList:635` and `BlockingZSet:418` were migrated in Task 6; `BlockingZSet:384` in Task 8.

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest" --tests "io.velo.command.RGroupMoveChainThreadTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.ZGroupTest" --tests "io.velo.ShardStorageTest" --tests "io.velo.CrossSlotLsnTest"
```
Expected: pass — `R1 == 0` and `R2 == 0` for the four files, the baseline specs now assert 10 / 18, `RGroupMoveChainThreadTest` green on **both** of its assertions (waiter count ≥ 1 on the src worker and 0 on the dst worker via `registeredWaiterCountOnCurrentWorker`; timeout continuation on the src owner's thread id), `CrossSlotLsnTest` still green, and `BGroupTest.test blpop` (`:1292`), `test blmpop` (`:1845`), `test bzmpop` (`:2727`) plus `RGroupTest.test rpoplpush` (`:989`) / `test move block` (`:1468`) green. (The `:1291` / `:1843` / `:2724` / `:986` / `:1464` anchors in Revision 1 were off by one to three — R2-N14 b.) `scripts/test_field_access_check.sh --include-methods` must report 0 method issues — the spec must use `registeredWaiterCountOnCurrentWorker`, never `getInnerOrNull()`.

**Step 5: Check JaCoCo coverage and the ratchet.**
```bash
python3 scripts/jacoco_cover.py io.velo.command.BlockingList 265 300 --src
python3 scripts/jacoco_cover.py io.velo.command.BlockingList 415 590 --src
python3 scripts/jacoco_cover.py io.velo.command.RGroup 740 780 --src
python3 scripts/jacoco_cover.py io.velo.command.RGroup 810 860 --src
python3 scripts/jacoco_cover.py io.velo.command.RGroup 900 990 --src
python3 scripts/jacoco_cover.py io.velo.command.RGroup 1010 1085 --src
python3 scripts/jacoco_cover.py io.velo.command.BGroup 1505 1530 --src
python3 scripts/jacoco_cover.py io.velo.command.BGroup 1730 1750 --src
python3 scripts/jacoco_cover.py io.velo.command.BGroup 1775 1810 --src
python3 scripts/jacoco_cover.py io.velo.command.BGroup 2150 2200 --src
python3 scripts/jacoco_cover.py io.velo.command.BGroup 2245 2295 --src
scripts/slot_hub_capture_check.sh --no-color
```
Expected: the rewritten chains covered, plus `BlockingList.registeredWaiterCountOnCurrentWorker`'s both branches (worker owns an `Inner` / owns none → `-1`); global ratchet `R1 == 10 + <groovy>` (25 minus this task's 15), `R2 == 18` (33 minus 15).

**Step 6: Commit.**
```bash
git add src/main/java/io/velo/command/BGroup.java src/main/java/io/velo/command/BlockingList.java src/main/java/io/velo/command/RGroup.java src/test/groovy/io/velo/command/RGroupMoveChainThreadTest.groovy src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy
git commit -m "refactor: migrate the blocking and move chain hand offs to the slot hub"
git status --short
```

---

### Task 10: Batch 5 — `MyRDBVisitorEventListener`'s 10 sites, plus the `HGroup` save helpers

**Files:**
- Modify: `src/main/java/io/velo/command/MyRDBVisitorEventListener.java:33-63, 77, 83, 101, 102, 106, 112, 121, 122, 126, 131, 138, 147, 148, 153, 162, 170` (drop the `lGroup` / `hGroup` `from(...)` copies — **and replace the five calls that reach through them**, R4-N5 a)
- Modify: `src/main/java/io/velo/command/HGroup.java:512, 519, 545, 552, 566` — **add two `(ShardContext, ShardOpts, ...)` statics only** (R3-N13 d), **plus make `isUseHH(byte[])` static** (R4-N5 a). `saveRedisHashKeys` / `saveRedisHH` are **instance** methods taking **no** `BaseCommand`; their bodies reach storage through `this`, so they become thin wrappers that build `shardContext(slot)` + `shardOpts()` and delegate to the new statics. **The 21 internal callers at `:624, 642, 886, 935, 1090, 1158, 1366, 1391, 1513, 1541, 1625, 1697, 1703, 1731, 1749, 1936, 1965, 2114, 2154, 2557, 2574` are NOT rewritten** — Revision 2 scheduled a 21-caller rewrite that is unnecessary once the instance methods stay as wrappers, exactly as `BaseCommand.set` does. The instance forms also have permanent outside callers: `RGroup.java:638` and `:653` (`RESTORE`) (R3-N13 b). `HGroup.isUseHH(byte[])` (`:566`) is a package-private **instance** method reading only `localPersist`; it becomes **package-private `static`** reading `LocalPersist.getInstance()`, which keeps all 18 in-class callers and the outside callers `MyRDBVisitorEventListener:106, 131`, `RGroup.java:637` and `HGroupTest.groovy:130, 135, 140, 145` valid (a Groovy static call through an instance reference is legal).
- Modify: `src/main/java/io/velo/command/LGroup.java:1220` (the listener constructor call, if its signature changes)
- Test: `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy`
- Reference: the per-site inventory, D9, D10, D12, **D13**, R2-N9, R2-N10 b, R3-N13 b, R3-N13 d, R3-N15 d, `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md` (Bug 97.1 fix log), `doc/bug_reviews/bug_98_rdb_load_split_hash_keys_review_round_1.md` (bug 98.1)

**Step 1: Write the failing test.** Extend `SlotHubCaptureCheckTest` with `test load rdb listener captures no base command`, asserting `R1 == 0` and `R2 == 0` for `io.velo.command.MyRDBVisitorEventListener` — this file genuinely reaches zero at this task. Plus `test task 10 lowers the baselines`, lowering the two baseline specs from 10 / 18 to **0 / 8**.

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest.test load rdb listener captures no base command" --tests "io.velo.SlotHubCaptureCheckTest.test task 10 lowers the baselines"
```
Expected: fail with `R1` reporting 10 capturing lambdas and `R2` reporting 10 deprecated-helper call sites, all in `MyRDBVisitorEventListener`. (`R1` catches them through the "declares a `BaseCommand`-typed field" clause, because the class is not a `BaseCommand` subtype — `MyRDBVisitorEventListener.java:33`.) The baseline specs still assert 10 / 18.

**Step 3: Write minimal implementation.** Each of the 10 `oneSlot.asyncRun(...)` sites becomes `SlotHub.invoke(slot, fallbackServices, ctx -> ...)` and the `promises` list keeps collecting the returned `Promise<Void>` — the aggregation at `LGroup.java:1230` is unchanged.
- **Three things are snapshotted once at construction (R2-N2, R2-N9, D13, R4-N5 a):** `this.fallbackServices = lGroup.servicesSnapshot();`, `this.opts = lGroup.shardOpts();` — both now **public** on `BaseCommand` (Task 3), so the non-`BaseCommand` listener can call them — **and `this.slotNumber = lGroup.getSlotNumber();`** (Task 3 dropped `@TestOnly` from `getSlotNumber()`). Without them, every migrated site would throw in `LGroupTest.test load rdb`, which is unbound, and every `LOAD`-client write would stop recording the per-slot LSN — today the listener passes the `LOAD` client's socket through `lGroup.set(...)`, whereas `updateLastSetLsn(null, ...)` returns silently (`SocketInspector.java:89-91`). `opts` carries the `LOAD` client's socket (`ShardOpts.socket()`), the origin's `bypass` and `isXGroup`.
- **The five calls that reach through the deleted `lGroup` / `hGroup` are replaced (R4-N5 a).** `lGroup.slot(key)` (`:77`) and `lGroup.slot(fieldKey)` (`:121`, `:147`) become the **static** `BaseCommand.slot(key, slotNumber)` / `BaseCommand.slot(fieldKey, slotNumber)` (`BaseCommand.java:721`); `hGroup.isUseHH(keyBytes)` (`:106`, `:131`) becomes the new **static** `HGroup.isUseHH(keyBytes)`. `hGroup.set(...)` (`:123`, `:150`) and `hGroup.saveRedisHH` / `hGroup.saveRedisHashKeys` (`:113`, `:127`, `:139`, `:154`) become the `ShardStorage` / static-twin calls below. Without these replacements the listener does not compile once the fields are gone.
- **`dictMap` must not be a field read inside a lambda (R2-N10 b):** the listener hoists `final DictMap dictMapFinal = DictMap.getInstance();` (a static call, so not a capture) rather than reading its `dictMap` field, because a field read is always a `this` capture and would keep `R1` red. **The same applies to `opts` (R4-N5 d):** every hand-off hoists `final ShardOpts optsLocal = this.opts;` before the lambda, so no lambda reads a field of `MyRDBVisitorEventListener` and carries its mutable parse-thread state (`listAccumulator`, `promises`, the counters) across the shard boundary. Reading `this.opts` inside a lambda would be a `this` capture that `R1` stops flagging only because `lGroup` / `hGroup` are gone — the hazard is real regardless.
- **Every hand-off hoists BOTH `final ShardOpts optsLocal = this.opts;` AND `final short slotNumberLocal = this.slotNumber;` (R4-N5 d, R5-N3).** Revision 4 hoisted only `optsLocal` and then read the **field** `this.slotNumber` inside the `:126` / `:153` lambdas — a `this` capture of `MyRDBVisitorEventListener` that carries its mutable parse-thread state (`listAccumulator`, `promises`, the counters) across the shard boundary, exactly the hazard `:1536` was written to prevent.
- Per site: `:83` — `ctx -> { ShardStorage.set(ctx, optsLocal, s.getValue(), slotWithKeyHash, 0, ttl, false); return null; }`; `:101` — `ctx -> { LGroup.saveRedisList(rl, slotWithKeyHash, ctx, optsLocal, dictMapFinal, ttl); return null; }` — **the 5-argument overload with `ttl` (R4-N5 c):** today `:102` calls `LGroup.saveRedisList(rl, slotWithKeyHash, lGroup, dictMap, ttl)`, and Revision 3's sketch dropped `ttl`, silently losing Bug 97.1's list-TTL fix; `:112` / `:138` — `ctx -> { HGroup.saveRedisHH(ctx, optsLocal, rhh, slotWithKeyHash, CompressedValue.NO_EXPIRE); return null; }`; `:122` / `:148` — `ctx -> { ShardStorage.set(ctx, optsLocal, entry.getValue(), slotWithKeyHashThisField, 0, ttlOrZero, false); return null; }`; `:126` / `:153` — `ctx -> { HGroup.saveRedisHashKeys(ctx, optsLocal, rhk, key, slotNumberLocal, CompressedValue.NO_EXPIRE); return null; }`; `:162` — `ctx -> { SGroup.saveRedisSet(rhk, slotWithKeyHash, ctx, optsLocal, dictMapFinal); return null; }`; `:170` — `ctx -> { ZGroup.saveRedisZSet(rz, slotWithKeyHash, ctx, optsLocal, dictMapFinal); return null; }`.
- **The two new `HGroup` statics carry `slotNumber` and `expireAt` (R4-N5 b), and read `DictMap.getInstance()` rather than `this.dictMap` (R5-N3).** `HGroup.saveRedisHashKeys` (`:519-521`) computes `var slotWithKeyHash = slot(keysKey);` from `this.slotNumber` and takes `long expireAt`; `saveRedisHH` (`:552`) takes `long expireAt` too. Both bodies read the **instance field** `dictMap` at `:529` and `:559` (`BaseCommand.java:232`), which a static twin cannot access. The statics are therefore `static void saveRedisHashKeys(ShardContext ctx, ShardOpts opts, RedisHashKeys rhk, String key, short slotNumber, long expireAt)` and `static void saveRedisHH(ShardContext ctx, ShardOpts opts, RedisHH rhh, SlotWithKeyHash s, long expireAt)`, each with a `CompressedValue.NO_EXPIRE` convenience overload, and each calling **`DictMap.getInstance().getDict(keyPrefixOrSuffix)`** — a static call, so not a capture, and the same singleton the field holds. The instance wrappers pass `slotNumber` / `expireAt` through.
- **Preserve the existing target slot at `:122` / `:148`:** both dispatch to the parent key's `oneSlot` resolved at `:78`, not to `localPersist.oneSlot(slotWithKeyHashThisField.slot())`. Changing that is a behaviour fix outside this plan; record it as a deviation instead. `rhk` at `:126` / `:153` is always empty (bug 98.1), so those reduce to `removeDelay(h_k_{key})` — preserved.
The `lGroup` and `hGroup` fields (`:34-35`) and the `hGroup.from(lGroup)` copy (`:58-59`) are deleted; the listener keeps only `fallbackServices`, `opts`, `slotNumber`, `dictMapFinal`, `localPersist`, the parse-thread `listAccumulator`, the parse-thread `promises` list, and the counters. The constructor keeps an `LGroup` parameter solely to take those three snapshots; `LGroup.java:1220` is updated only if the signature changes.

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.HGroupTest" --tests "io.velo.command.SGroupTest" --tests "io.velo.command.ZGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.type.RedisHHTest" --tests "io.velo.ShardStorageTest" --tests "io.velo.CrossSlotLsnTest"
```
Expected: pass — `R1 == 0` and `R2 == 0` for `MyRDBVisitorEventListener`, the baseline specs now assert 0 / 8, `LGroupTest.test load rdb` is the behavioural guard (it is the regression that caught Bug 97.1), `HGroupTest` (**30** feature methods, R3-N15 b) guards the two new `HGroup` overloads, `RGroupTest` guards the `RESTORE` callers of the retained instance methods (`RGroup.java:638`, `:653`), and `CrossSlotLsnTest` stays green (the listener's `opts.socket()` keeps the `LOAD` client's LSN recording).

**Step 5: Check JaCoCo coverage and the ratchet.**
```bash
python3 scripts/jacoco_cover.py io.velo.command.MyRDBVisitorEventListener 30 190 --src
python3 scripts/jacoco_cover.py io.velo.command.LGroup 1195 1245 --src
python3 scripts/jacoco_cover.py io.velo.command.HGroup 505 570 --src
scripts/slot_hub_capture_check.sh --no-color
```
Expected: all 10 rewritten lambdas covered, including the two inside the per-field loops (`:122`, `:148`) and the two guarded by `isUseHH` (`:112`, `:138`); both new `HGroup` `(ShardContext, ShardOpts, ...)` overloads and their instance wrappers covered (the 21 internal callers keep calling the instance form, so they are covered as before); global ratchet `R1 == 0 + <groovy>` (10 minus this task's 10), `R2 == 8`.

**Step 6: Commit.**
```bash
git add src/main/java/io/velo/command/MyRDBVisitorEventListener.java src/main/java/io/velo/command/HGroup.java src/main/java/io/velo/command/LGroup.java src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy
git commit -m "refactor: migrate the load rdb listener writes to the slot hub"
git status --short
```

---

### Task 11: Batch 6 — the 7 Groovy `dyn/src` sites

**Files:**
- Modify: `dyn/src/io/velo/command/ClusterxCommand.groovy:585, 698, 1405, 1412, 1489` (`applyCutover` is inlined into the `ShardFn`; **no `mutateMetadata` conversion** — it is a local `Closure<Reply>` at `:1368`, R2-N14 d)
- Modify: `dyn/src/io/velo/command/ManageCommand.groovy:610, 690, 1078`
- Test: `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy`
- Reference: the per-site inventory, D4 (AST half), D9, D12, **D13**, R3-N7, and the Groovy findings above

**Step 1: Write the failing test.** Extend `SlotHubCaptureCheckTest` with `test dyn sources use no deprecated hand off helper`, asserting `R2 == 0` for the Groovy scan of `dyn/src`; `test cluster set slot closures capture no enclosing member`, asserting `R1 == 0` for `ClusterxCommand.groovy` and `ManageCommand.groovy` (**not red** — see Step 2); and `test task 11 lowers the baselines`, lowering the two baseline specs from 0 / 8 to **0 / 1**.

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest.test dyn sources use no deprecated hand off helper" --tests "io.velo.SlotHubCaptureCheckTest.test cluster set slot closures capture no enclosing member" --tests "io.velo.SlotHubCaptureCheckTest.test task 11 lowers the baselines"
```
Expected: fail with `R2` reporting 7 remaining deprecated-helper call sites in `dyn/src` (ClusterxCommand 4, ManageCommand 3) and the two Task 1 baseline specs still asserting 0 / 8. **The `R1` half is not red (R2-N16):** the Groovy `R1` baseline is almost certainly 0, because every name the `setslot()` closures reference is a local, `mutateMetadata` is a local `Closure<Reply>` (`:1368`) called only inside `.whenComplete` (`:1408`, `:1474`), and `ManageCommand:610-612, 690-693, 1078` reference locals, `log` and `LocalPersist.instance`. So `test cluster set slot closures capture no enclosing member` passes before and after this task; **Task 11's red is the `R2` assertion plus the baseline lowering only**, and the Groovy `R1` rule is exercised by the fixture, not by a production red.

**Step 3: Write minimal implementation.**
- `ClusterxCommand:585` — `SlotHub.invoke(oneSlot.slot(), fallback, { ctx -> ... } as ShardFn)`; every reference to the outer `oneSlot` becomes `ctx.slot()`. `fallback` is a `ShardServices` built once in the method from `servicesSnapshot()` (Groovy command classes extend `BaseCommand`, so the accessor exists) and hoisted into a local.
- `ClusterxCommand:698` — `SlotHub.invoke(oneSlot.slot(), fallback, { ctx -> ctx.slot().readonly = false; return null } as ShardFn)`.
- `ClusterxCommand:1412` and `:1489` — **the `applyCutover` closure must keep running on the slot owner.** `applyCutover`'s body calls owner-checked `OneSlot` methods (`detachUpstream` → `checkOwner()` at `OneSlot.java:583`; `closeReplicationForRelease` `:606-607`; `flush` → `checkOwner()` at `:2511`), so moving it to a `.whenComplete` would raise `OwnershipViolationException` and move a `MultiShard` mutation across threads. Instead: **inline `applyCutover`'s body into the `ShardFn`** (it only needs `ctx.slot()`). **No `mutateMetadata` conversion is needed** (R2-N14 d — Revision 1's "make it `private static`" instruction is withdrawn): it is a local `Closure<Reply>` at `:1368`, called only at `:1408` and `:1474` inside `.whenComplete`, never inside a helper argument, so `R1` never inspects it. The slot-side ordering (cutover, then metadata) and the thread (the slot owner) are unchanged.
- `ManageCommand:610` — `SlotHub.invoke(controlSlot.slot(), fallback, { ctx -> LocalPersist.instance.multiShard.mySelfShard().importMigratingSlot = toClientSlot; return null } as ShardFn)`.
- `ManageCommand:690` — `SlotHub.invoke(oneSlot.slot(), fallback, { ctx -> ctx.slot().closeReplicationForRelease(); ctx.slot().flush(); importShard.importMigratingSlot = Shard.NO_MIGRATING_SLOT; return null } as ShardFn)`.
- `ManageCommand:1078` — `SlotHub.invoke(oneSlot.slot(), fallback, { ctx -> ctx.slot().updateDynConfig(configKey, configValue) } as ShardFn)`, keeping the `Promises.all(promises)` aggregation.
Note for the executor: the `as ShardFn` coercion is required because `SlotHub.invoke` takes a `ShardFn`, not a `Closure`; and the AST rule — not the bytecode rule — is what makes this task's green step reachable, because `dyn/src` closures never produce a `LambdaMetafactory` site. **The AST rule must descend through the `CastExpression` that `as ShardFn` produces (R3-N7)** — Revision 2's rule only descended through nested `MethodCallExpression` arguments and local `Closure` variables, so it would not have inspected the only post-migration Groovy shape. Task 1's Groovy fixture carries the matching `{ ctx -> <enclosing member> } as ShardFn` shape (`test groovy fixture closure cast to shard fn is rejected`), and the AST rule identifies the crossing function by its **position 2** in the pinned `SlotHub` signatures (R3-N3), not by "the last argument".

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest" --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest" --tests "io.velo.SlotHubTest"
```
Expected: pass — `R2 == 0` for the Groovy scan, the baseline specs now assert 0 / 1, `R1` still 0 (it was already 0 — see Step 2), and `ClusterxCommandTest` (33) / `ManageCommandTest` (12) green, including the `CLUSTER SETSLOT` specs that exercise `applyCutover` on the slot owner.

**Step 5: Verify the ratchet.**
```bash
scripts/slot_hub_capture_check.sh --no-color
```
Expected: `R1 == 0` and `R2 == 1` globally. The single remaining `R2` site is `LocalPersist.java:296`, the internal `asyncCall` inside the deprecated `doSthInSlots`, deleted in Task 12. If the tool reports a different residual, Task 11 must reconcile it with the batch table before Task 12 runs. JaCoCo is not applicable to `dyn/src` Groovy beyond the tool's own coverage, which Task 1 already measured.

**Step 6: Commit.**
```bash
git add dyn/src/io/velo/command/ClusterxCommand.groovy dyn/src/io/velo/command/ManageCommand.groovy src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy
git commit -m "refactor: migrate the groovy cluster and manage hand offs to the slot hub"
git status --short
```

---

### Task 12: Delete the deprecated hand-off helpers (removal task — no red/green required)

**Files:**
- Modify: `src/main/java/io/velo/persist/OneSlot.java:675-756` (delete `asyncRun`, `asyncExecute`, `asyncCall`)
- Modify: `src/main/java/io/velo/persist/LocalPersist.java:291-317` (delete `doSthInSlots` and its internal `asyncCall` at `:296`)
- Modify: `src/main/java/io/velo/BaseCommand.java:426-454` (delete `workerHandlerForSlot` / `snowFlakeForSlot` / `compressStatsForSlot` if no caller remains)
- **Nothing in `BGroup.java` is deleted here (R5-N2).** Revision 4 listed `:1735, 2157, 2191` as both "converted in place in Tasks 7-9" *and* "the only three methods this task may delete" — a self-contradiction. Task 9 converts all three in place together with their same-worker callers (`:1619`, `:1859`, `:2017`) and the `:1719-1722` instance wrapper, so after Task 9 there is no `BaseCommand`-taking overload left in `BGroup.java`. **`BGroup.java` is therefore not in this task's `Files:` or `git add`.** **Everything else in this bullet is a permanent delegate and is NOT touched, so those files are NOT in this task's `Files:` or `git add`:** `LGroup.java:431, 440, 447`, `SGroup.java:1193, 1202, 1211, 1221`, `ZGroup.java:677, 702, 725, 732`, `BlockingList.java:419`, `BlockingZSet.java:361, 400`, and the three `@VisibleForTesting static` `BGroup` helpers `:1511, 1778, 2251`. **Which ones survive is decided by D13's delegate rule, not by "is it a `BaseCommand` overload"** (R3-N1, R3-N13):
  - **Permanent, kept as delegates:** `LGroup.getRedisList` / `saveRedisList`, `SGroup.getRedisSet` / `saveRedisSet`, `ZGroup.getRedisZSet` / `getRedisZSetOrSet` / `saveRedisZSet` — reached from `RGroup.java:618, 623, 628` (`RESTORE`'s `RDBCallback`); `BlockingList.setReplyIfBlockingListExist` — reached from `LGroup.java:953` and from `BlockingListTest`'s 5 sites; `BlockingZSet.onZSetSaved` / `completeIfZSetNotEmpty` — reached from `ZGroup.java:747` and `BGroup.java:2290`; the three `@VisibleForTesting static` `BGroup` helpers — reached from `BGroupTest`'s 11 sites.
  - **Deletable:** nothing. `BGroup`'s three `private static` helpers are converted in place in Task 9 (R5-N2), and **`PGroup.java:372, 382, 413, 496` are NOT in this list (R4-N9 a):** `saveHll` / `saveHllBytes` / `getHllWithBytes` / `readHllList` are `private` **instance** methods taking **no** `BaseCommand`, converted in place in Tasks 7-8 — there is no `BaseCommand` overload to delete and nothing for Task 12 to touch. Revision 3 listed them by mistake.
- **Kept, not deleted (R3-N13 a, b):** `src/main/java/io/velo/command/HGroup.java:512, 519, 545, 552` — four **instance** methods taking **no** `BaseCommand`, with permanent outside callers `RGroup.java:638` and `:653`; Task 10 turned them into wrappers over the new `(ShardContext, ShardOpts, ...)` statics, and this task does **not** touch them. `src/main/java/io/velo/command/DGroup.java:500` — after Task 8 it is a **`static` `(ShardContext, ShardOpts, ...)` method** with three live callers (`MGroup.java:690`, `DGroup.java:582`, `MGroup.java:635`); it is **not** a `BaseCommand`-taking overload and is **not** in this task's deletion list (Revision 2's Files still listed it — R3-N13 a).
- Modify: `src/test/groovy/io/velo/persist/OneSlotTest.groovy:120, 121, 136, 137, 438, 447, 474, 481, 490`; `src/test/groovy/io/velo/persist/LocalPersistTest.groovy:217, 254, 265, 550`; `dyn/test/io/velo/command/ClusterxCommandTest.groovy:2274, 2279` — **the test tree calls the helpers too**, and `ClusterxCommandTest` has an anonymous `OneSlot` subclass that `@Override`s `asyncCall` and calls `super.asyncCall(supplierEx)`; that override must be removed along with the method.
- Modify: **`src/test/java/io/velo/SlotHubCaptureFixture.java` and `src/test/groovy/io/velo/SlotHubCaptureGroovyFixture.groovy` (R2-N4).** Task 1 created both fixtures to call `OneSlot.asyncCall` / `asyncRun` / `asyncExecute` / `LocalPersist.doSthInSlots`; once those methods are deleted, `:compileTestJava` fails on the Java fixture, and the Groovy fixture's scanned **text** still contains the helper names so the Step 1 / Step 4 `rg` over `src/test dyn/test` would not return "no output". The Java fixture is **re-targeted at `SlotHub.invoke` / `SlotHub.post`** — the `R1` helper set already carries those names from Task 1 — keeping the same **ten** shapes (the `invokeAll`-shaped method now calls the **real** `SlotHub.invokeAll`, so its `ShardFn` stays at position 2); the Groovy fixture is re-targeted at `SlotHub.invoke` / `post` too (it is source-scanned, so the text must change).
- Reference: `AGENTS.md` ("for simple feature code removals where the behavior is only deleting unused, obsolete, or unwanted code paths, a strict red/green TDD cycle is not required"), D6, **D13**, R2-N4, R3-N1, R3-N13

**Step 1: Verify nothing calls the helpers.** This is a removal task, so no failing test is written first.
```bash
rg -n '\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*[({]' src/main dyn/src src/test dyn/test --glob '!**/persist/index/**'
```
Expected: only the four declarations in `src/main` (`OneSlot.java:675, 713, 734`, `LocalPersist.java:291`) plus the test-tree call sites listed in Files — **including both fixtures' current calls**. **The pattern is `\s*[({]`, not `\s*\(` (R3-N13 c):** the parenthesised form misses the seven Groovy brace-form calls `OneSlotTest.groovy:121, 137, 438, 447, 474, 481, 490` (`oneSlot2.asyncRun { println 'async run' }`, `oneSlot.asyncExecute { ... }`, `oneSlot.asyncCall { ... }`), which Revision 2's `Expected:` claimed to list but its grep could not see. The `[({]`-anchored pattern still excludes the 9 javadoc / comment mentions (`OneSlot.java:660`, `DictMap.java:186`, `KGroup.java:153`, `MGroup.java:735`, `PGroup.java:634`, `PGroup.java:636`, `SGroup.java:2199`, `ZGroup.java:2881`, `ZGroup.java:2883`). `persist/index/` is excluded because D6(a) keeps `IndexHandler.asyncRun` and `IndexHandlerPool:134`. `SlotHubCaptureCheck`'s own `R2` source scan uses the same `[({]` form, so its 0 is consistent with this grep.

**Step 2: Delete the helpers, the dead `BaseCommand` overloads, the test-tree call sites, and re-target both fixtures.** Remove `OneSlot.asyncRun` / `asyncExecute` / `asyncCall` and `LocalPersist.doSthInSlots`; remove every `BaseCommand`-taking static overload **whose every caller was a migrated lambda**, keeping the `(ShardContext, ShardOpts, ...)` twin and keeping the permanent delegates listed in Files; rewrite the `OneSlotTest` / `LocalPersistTest` specs to drive `SlotHub` (or to drop the assertion, where it tested only the deleted helper's plumbing); remove `ClusterxCommandTest`'s `asyncCall` override; **re-target `SlotHubCaptureFixture.java` and `SlotHubCaptureGroovyFixture.groovy` at `SlotHub.invoke` / `SlotHub.post`** so `:compileTestJava` still passes and the source-scanned Groovy fixture text no longer contains a helper name. The **ten** `test java fixture ...` specs in `SlotHubCaptureCheckTest` (Task 1 Step 1 lists ten, not Revision 3's "nine") keep their names; only the helper they assert against changes, so their `Expected:` in Task 1 Step 4 must be restated here as "rejected at `SlotHub.invoke` / `SlotHub.post` instead of at `OneSlot.async*`". **Both fixtures lose their fixture-local placeholder types here** (`LocalFn` / the fixture-local `invokeAll` / `invoke` helpers, added in Revision 4 for R4-N2 a) and are re-targeted at the real `SlotHub.invoke` / `invokeAll` / `post` and `ShardFn`, which exist from Task 2. **`test do sth in slots aggregator position is exempt` is deleted in this task** (R4-N9 c): its subject is `LocalPersist.doSthInSlots`, which this task removes, and `SlotHub.invokeAll` has no aggregator argument to exempt — the `doSthInSlots`-position-1 exemption in `R1` becomes unreachable from production code but stays in the tool, because `SlotHubCaptureCheck` still has to recognise the shape if it ever reappears. `ShardStorage`, `ShardOpts` and `SlotHub` are untouched.

**Step 3: Run the enumerated regression set.**
```bash
./gradlew :test --tests "io.velo.BaseCommandTest" --tests "io.velo.RequestHandlerTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.persist.OneSlotTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.ShardOwnerTest" --tests "io.velo.OwnershipViolationTest" --tests "io.velo.SlotHubTest" --tests "io.velo.ShardStorageTest" --tests "io.velo.SlotHubCaptureCheckTest" --tests "io.velo.CrossSlotLsnTest" --tests "io.velo.CompressStatsTest" --tests "io.velo.TrainSampleJobTest" --tests "io.velo.SnowFlakeTest" --tests "io.velo.DictTest" --tests "io.velo.DictMapTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.CompressedValueTest" --tests "io.velo.type.RedisHHTest" --tests "io.velo.metric.SimpleGaugeTest" --tests "io.velo.command.AGroupTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest" --tests "io.velo.command.CGroupTest" --tests "io.velo.command.DGroupTest" --tests "io.velo.command.EGroupTest" --tests "io.velo.command.FGroupTest" --tests "io.velo.command.GGroupTest" --tests "io.velo.command.HGroupTest" --tests "io.velo.command.IGroupTest" --tests "io.velo.command.KGroupTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.MGroupTest" --tests "io.velo.command.PGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.RGroupMoveChainThreadTest" --tests "io.velo.command.SGroupTest" --tests "io.velo.command.ZGroupTest" --tests "io.velo.command.ZGroupPart2Test" --tests "io.velo.command.WGroupTest" --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest" --tests "io.velo.command.InfoCommandTest" --tests "io.velo.command.CommandCommandTest"
```
Expected: pass, 0 failures, 0 errors. Any failure is a defect in Tasks 3-11 and must be fixed in the task that caused it, not batched here.

**Step 4: Verify the exit criterion and the ratchet.**
```bash
rg -n '\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*[({]' src/main dyn/src src/test dyn/test --glob '!**/persist/index/**'
scripts/slot_hub_capture_check.sh --no-color
```
Expected: no output from the first command (the helpers are gone everywhere, in both the parenthesised and the Groovy brace form); `R1 == 0` and `R2 == 0` from the second, exit 0.

**Step 5: Commit.**
```bash
git add src/main/java/io/velo/persist/OneSlot.java src/main/java/io/velo/persist/LocalPersist.java src/main/java/io/velo/BaseCommand.java src/test/groovy/io/velo/persist/OneSlotTest.groovy src/test/groovy/io/velo/persist/LocalPersistTest.groovy dyn/test/io/velo/command/ClusterxCommandTest.groovy src/test/java/io/velo/SlotHubCaptureFixture.java src/test/groovy/io/velo/SlotHubCaptureGroovyFixture.groovy src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy
git commit -m "refactor: delete the deprecated closure hand off helpers"
git status --short
```
Expected: only the intended files; if a file listed here has no change, drop it from the `git add` list and note it in the validation status. **Deliberately absent (R3-N13 a, b; R4-N9 a, b; R5-N2):** `HGroup.java` and `DGroup.java` (kept instance methods / a `static` `ShardContext` method with live callers); `BGroup.java` (its three `private static` helpers are converted in place in Task 9, so nothing is left to delete); and `LGroup.java`, `SGroup.java`, `ZGroup.java`, `BlockingList.java`, `BlockingZSet.java`, `PGroup.java`, `MyRDBVisitorEventListener.java` — every one of those holds a **permanent delegate** or an in-place-converted private instance method, so this task changes nothing in them. Revision 3's `git add` still listed all seven; Revision 4's still listed `BGroup.java`.

---

### Task 13: Convert each migrated command group's suite to `MultiWorkerTestHarness` (subject to D3)

**Files:**
- Modify: `src/test/groovy/io/velo/command/AGroupTest.groovy`, `BGroupTest.groovy`, `BlockingListTest.groovy`, `BlockingZSetTest.groovy`, `CGroupTest.groovy`, `DGroupTest.groovy`, `EGroupTest.groovy`, `FGroupTest.groovy`, `GGroupTest.groovy`, `HGroupTest.groovy`, `IGroupTest.groovy`, `KGroupTest.groovy`, `LGroupTest.groovy`, `MGroupTest.groovy`, `PGroupTest.groovy`, `RGroupTest.groovy`, `SGroupTest.groovy`, `ZGroupTest.groovy`, `ZGroupPart2Test.groovy`, `src/test/groovy/io/velo/DictMapTest.groovy`, `src/test/groovy/io/velo/SocketInspectorTest.groovy`, `dyn/test/io/velo/command/ClusterxCommandTest.groovy`, `dyn/test/io/velo/command/ManageCommandTest.groovy`, `dyn/test/io/velo/command/InfoCommandTest.groovy` — **24 suites**
- Modify: `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy` (add `assertEverySlotBound()`; extend only if a group needs a bootstrap step it does not yet expose)
- Reference: `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy:42-189`, `src/test/groovy/io/velo/OwnershipViolationTest.groovy:167-168`, `docs/plans/2026-12-02-thread-ownership-model-design.md:456`, D3, D12

**Step 1: Write the failing test.** For each of the 24 suites, add a `def 'test <group> runs on two bound workers'()` method that builds `new MultiWorkerTestHarness(2, 4)` in `given:`, drives the group's cross-slot command set on the owning workers in `when:`, asserts the replies and that the owners' thread ids are pairwise distinct in `then:`, and calls `harness.stop()` in `cleanup:`. The assertion that makes this red is the new harness method `MultiWorkerTestHarness.assertEverySlotBound()`: every initialized slot has a non-null `getSlotWorkerEventloop()` **and** a non-null `getRequestHandler()`. The second half is **new** — `OwnershipViolationTest.groovy:167-168` asserts only `getSlotWorkerEventloop() != null`, so do not cite it as an existing precedent for the `getRequestHandler()` half.

**Step 2: Run test to verify it fails.**
```bash
./gradlew :test --tests "io.velo.command.AGroupTest.test a group runs on two bound workers" --tests "io.velo.command.BGroupTest.test b group runs on two bound workers" --tests "io.velo.command.BlockingListTest.test blocking list runs on two bound workers" --tests "io.velo.command.BlockingZSetTest.test blocking zset runs on two bound workers" --tests "io.velo.command.CGroupTest.test c group runs on two bound workers" --tests "io.velo.command.DGroupTest.test d group runs on two bound workers" --tests "io.velo.command.EGroupTest.test e group runs on two bound workers" --tests "io.velo.command.FGroupTest.test f group runs on two bound workers" --tests "io.velo.command.GGroupTest.test g group runs on two bound workers" --tests "io.velo.command.HGroupTest.test h group runs on two bound workers" --tests "io.velo.command.IGroupTest.test i group runs on two bound workers" --tests "io.velo.command.KGroupTest.test k group runs on two bound workers" --tests "io.velo.command.LGroupTest.test l group runs on two bound workers" --tests "io.velo.command.MGroupTest.test m group runs on two bound workers" --tests "io.velo.command.PGroupTest.test p group runs on two bound workers" --tests "io.velo.command.RGroupTest.test r group runs on two bound workers" --tests "io.velo.command.SGroupTest.test s group runs on two bound workers" --tests "io.velo.command.ZGroupTest.test z group runs on two bound workers" --tests "io.velo.command.ZGroupPart2Test.test z group part2 runs on two bound workers" --tests "io.velo.DictMapTest.test dict map runs on two bound workers" --tests "io.velo.SocketInspectorTest.test socket inspector runs on two bound workers" --tests "io.velo.command.ClusterxCommandTest.test clusterx command runs on two bound workers" --tests "io.velo.command.ManageCommandTest.test manage command runs on two bound workers" --tests "io.velo.command.InfoCommandTest.test info command runs on two bound workers"
```
Expected: fail because `MultiWorkerTestHarness.assertEverySlotBound()` does not exist (`MissingMethodException` at runtime), not because of an assertion about command behaviour.

**Step 3: Write minimal implementation.** Add `assertEverySlotBound()` to `MultiWorkerTestHarness`; then add the one harness-driven method per suite.
- **All 24 suites build a fresh `MultiWorkerTestHarness(2, 4)` in the new method's `given:` and stop it in `cleanup:` — including the 3 suites that already bind two real loops elsewhere (R3-N14).** Revision 2 made it mandatory to rewrite the seven existing `initSlotRuntimeBindings` sites — `RGroupTest.groovy:318-319`, `:441`, `:1145`, `BGroupTest.groovy:1725`, `:2172`, `:3013` (all `new ...RequestHandler[2]` with every element null) and `LGroupTest.groovy:1298` (`null`) — so they would satisfy `assertEverySlotBound()`. **Those seven sites are left unchanged.** Giving them owner-bound services changes the ownership under which their *existing* methods run (for example `TrainSampleJob.train()` on a thread that is not its owner), which is a behaviour change to tests this task is not migrating. `assertEverySlotBound()` is a harness method called only by the new per-suite method, which already builds a harness, so the invariant is satisfied without touching them. R2-N12 explicitly allowed either option; this is the option that does not perturb existing specs.
- **Task 13 is therefore a pure test-tree addition**: one new method per suite plus the harness method. No production code change, and no edit to any existing spec method.
- If a group cannot run under the harness (for example `FGroupTest`'s `FAILOVER`, which needs `RoleController` state the harness does not build), record it as a documented exception in the validation status with the reason, rather than weakening the assertion.

**Step 4: Run test to verify it passes.**
```bash
./gradlew :test --tests "io.velo.command.AGroupTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest" --tests "io.velo.command.CGroupTest" --tests "io.velo.command.DGroupTest" --tests "io.velo.command.EGroupTest" --tests "io.velo.command.FGroupTest" --tests "io.velo.command.GGroupTest" --tests "io.velo.command.HGroupTest" --tests "io.velo.command.IGroupTest" --tests "io.velo.command.KGroupTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.MGroupTest" --tests "io.velo.command.PGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.SGroupTest" --tests "io.velo.command.ZGroupTest" --tests "io.velo.command.ZGroupPart2Test" --tests "io.velo.DictMapTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest" --tests "io.velo.command.InfoCommandTest" --tests "io.velo.OwnershipViolationTest"
```
Expected: pass — every suite green including its new harness method, and `OwnershipViolationTest`'s 8 specs unaffected.

**Step 5: Check the Groovy visibility rule and the ratchet.**
```bash
scripts/test_field_access_check.sh --include-methods
scripts/slot_hub_capture_check.sh --no-color
```
Expected: `Field issues: 0`, `Method issues: 0`, exit 0. The harness and the new specs must use only public / same-package / `@TestOnly` APIs — `TestFieldAccessCheck`'s own same-package rule is what permits `MultiWorkerTestHarness.groovy:85-87` to reach `handlers[i].snowFlake` / `.trainSampleJob` / `.compressStats`; the tool's `isFieldAccessible` / `isMethodAccessible` are `private`, so the specs must not try to call them. `R1 == 0`, `R2 == 0`.

**Step 6: Commit.**
```bash
git add src/test/groovy/io/velo/MultiWorkerTestHarness.groovy src/test/groovy/io/velo/command/AGroupTest.groovy src/test/groovy/io/velo/command/BGroupTest.groovy src/test/groovy/io/velo/command/BlockingListTest.groovy src/test/groovy/io/velo/command/BlockingZSetTest.groovy src/test/groovy/io/velo/command/CGroupTest.groovy src/test/groovy/io/velo/command/DGroupTest.groovy src/test/groovy/io/velo/command/EGroupTest.groovy src/test/groovy/io/velo/command/FGroupTest.groovy src/test/groovy/io/velo/command/GGroupTest.groovy src/test/groovy/io/velo/command/HGroupTest.groovy src/test/groovy/io/velo/command/IGroupTest.groovy src/test/groovy/io/velo/command/KGroupTest.groovy src/test/groovy/io/velo/command/LGroupTest.groovy src/test/groovy/io/velo/command/MGroupTest.groovy src/test/groovy/io/velo/command/PGroupTest.groovy src/test/groovy/io/velo/command/RGroupTest.groovy src/test/groovy/io/velo/command/SGroupTest.groovy src/test/groovy/io/velo/command/ZGroupTest.groovy src/test/groovy/io/velo/command/ZGroupPart2Test.groovy src/test/groovy/io/velo/DictMapTest.groovy src/test/groovy/io/velo/SocketInspectorTest.groovy dyn/test/io/velo/command/ClusterxCommandTest.groovy dyn/test/io/velo/command/ManageCommandTest.groovy dyn/test/io/velo/command/InfoCommandTest.groovy
git commit -m "test: run each migrated command group on two bound workers"
git status --short
```

---

### Task 14 (final): Regression, static checks, doc sync, and plan commit

**Files:**
- Modify: `docs/plans/2026-12-04-thread-ownership-phase2-plan.md` (append `## Validation status (<date>)`)
- Modify: `doc/design/11_multithreading_design.md:115-121` (the `OneSlot.asyncCall/asyncRun/asyncExecute` paragraph), `:149-161` (the thread-local rules), `:220-222` (the `doSthInSlots` paragraph), `:293-307` (the invariants)
- **No `src/jmh` or `build.gradle` change here (R5-N4):** `BenchmarkBaseCommandSetGet.java` and the `build.gradle:158-167` `-Pjmh.*` wiring were moved to **Task 2b**, which commits them **before** Task 3 so the pre-Task-3 baseline is measured with the same code. Task 14 Step 2b only executes and compares.
- Reference: `docs/plans/2026-12-03-thread-ownership-phase1-plan.md:3914-3924` (the Phase 1 final-verification shape)

**Step 1: Run the enumerated regression set.**
```bash
./gradlew :test --tests "io.velo.BaseCommandTest" --tests "io.velo.RequestHandlerTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.persist.OneSlotTest" --tests "io.velo.persist.LocalPersistTest" --tests "io.velo.ShardOwnerTest" --tests "io.velo.OwnershipViolationTest" --tests "io.velo.SlotHubTest" --tests "io.velo.ShardStorageTest" --tests "io.velo.SlotHubCaptureCheckTest" --tests "io.velo.CrossSlotLsnTest" --tests "io.velo.CompressStatsTest" --tests "io.velo.TrainSampleJobTest" --tests "io.velo.SnowFlakeTest" --tests "io.velo.DictTest" --tests "io.velo.DictMapTest" --tests "io.velo.SocketInspectorTest" --tests "io.velo.CompressedValueTest" --tests "io.velo.type.RedisHHTest" --tests "io.velo.metric.SimpleGaugeTest" --tests "io.velo.command.AGroupTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest" --tests "io.velo.command.CGroupTest" --tests "io.velo.command.DGroupTest" --tests "io.velo.command.EGroupTest" --tests "io.velo.command.FGroupTest" --tests "io.velo.command.GGroupTest" --tests "io.velo.command.HGroupTest" --tests "io.velo.command.IGroupTest" --tests "io.velo.command.KGroupTest" --tests "io.velo.command.LGroupTest" --tests "io.velo.command.MGroupTest" --tests "io.velo.command.PGroupTest" --tests "io.velo.command.RGroupTest" --tests "io.velo.command.RGroupMoveChainThreadTest" --tests "io.velo.command.SGroupTest" --tests "io.velo.command.ZGroupTest" --tests "io.velo.command.ZGroupPart2Test" --tests "io.velo.command.WGroupTest" --tests "io.velo.command.ClusterxCommandTest" --tests "io.velo.command.ManageCommandTest" --tests "io.velo.command.InfoCommandTest" --tests "io.velo.command.CommandCommandTest"
```
Expected: pass (0 failures, 0 errors). Any failure is a Phase 2 regression and must be fixed in the task that caused it, not batched here.

**Step 2: Run the static checks.**
```bash
scripts/test_field_access_check.sh --include-methods
scripts/slot_hub_capture_check.sh --no-color
rg -n '\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*[({]' src/main dyn/src src/test dyn/test --glob '!**/persist/index/**'
```
Expected: `Field issues: 0`, `Method issues: 0`, exit 0; `R1: 0`, `R2: 0`, exit 0; no output from the `rg` (the `[({]` form also covers the Groovy brace-form calls, R3-N13 c).

**Step 2b: Run the single-slot SET / GET budget check (rewritten in Revision 4, R4-N7).** The design budgets a **≤ 1 % p50 regression** on SET / GET / MSET (`docs/plans/2026-12-02-thread-ownership-model-design.md:258`). Task 3's wrapper allocates a `ShardServices` + a `ShardContext` per `set` / `get` / `remove` call, i.e. on every single-slot `SET` / `GET` (`SGroup.java:1017, 1019` and `:988, 996` are the measured single-slot entry points); the per-instance snapshot cache removes one of the two allocations per request, but the `ShardContext` remains.

**Revision 3's Step 2b was not executable.** Swept all 11 files under `src/jmh/java/io/velo/jmh/`: `BenchmarkLocalPersistPut.java:177-204` and `BenchmarkLocalPersistGet.java:227-247` call only `BaseCommand.slot(key, slotNumber)` and `oneSlot.put(...)` / `oneSlot.get(...)` — **no** class in `src/jmh/` calls `BaseCommand.set`, `BaseCommand.get`, `SGroup`, `GGroup`, `RequestHandler`, `ShardStorage` or `SlotHub`, so neither benchmark can see the wrapper's cost. And `build.gradle:158-167` hardcodes `includes = ['SlotCalc*']`, `iterations = 1`, `fork = 1` and wires neither `-Pjmh.includes` nor `-Pjmh.args`, so `./gradlew jmh -Pjmh.includes=...` would still run `SlotCalc*`.

**The benchmark and the `-Pjmh.*` wiring live in Task 2b (R5-N4), which commits them before Task 3.** This step only re-runs the identical command and compares against the baseline Task 2b recorded.
```bash
./gradlew jmh -Pjmh.includes="BenchmarkBaseCommandSetGet" -Pjmh.iterations=10 -Pjmh.fork=2
```
Expected: p50 for both `set` and `get` within **1 %** of the pre-Task-3 baseline recorded by Task 2b Step 2. If it is not, the fix is in Task 3 (extend the cache — e.g. memoise the `ShardContext` per `(slot, owner)` on the command instance, invalidated alongside `servicesSnapshotCache`), **not** a new task. Record both numbers in the validation status.

**Step 3: Sync `doc/design/11_multithreading_design.md`.** Replace the `OneSlot.asyncCall()` / `asyncRun()` / `asyncExecute()` guidance at `:119-121` with `SlotHub.invoke` / `invokeAll` / `post` and the `ShardContext` + `ShardOpts` parameter contract; replace the `LocalPersist.doSthInSlots()` paragraph at `:220-222` with `SlotHub.invokeAll`; update the thread-local rules at `:149-161` to say that a hand-off function receives a `ShardContext` and must not capture a `BaseCommand` **or a `RequestHandler`**, and that the origin's `bypass` / `isXGroup` / `big` / `socket` travel as an immutable `ShardOpts` value; and update the invariants at `:293-307` (the current wording "use the target slot's `asyncCall`/`asyncRun` instead of touching it directly" is stale after Task 12). Record that the worker-owned service fields remain on `BaseCommand` / `RequestHandler` (**D7 ruled (b)**: removal deferred to a Phase 2b plan), and that the retained `BaseCommand`-taking static overloads are thin delegates to their `ShardContext` twins (D13, ruled (a)).

**Step 4: Verify the doc anchors.**
```bash
rg -n 'asyncCall|asyncRun|asyncExecute|doSthInSlots' doc/design/11_multithreading_design.md
```
Expected: no hit except an explicit sentence saying the helpers were replaced by `SlotHub`.

**Step 5: Append the validation status** to this plan: per-task commit hashes, the suite result, both static-check results, the **JMH p50 numbers** from Step 2b, the measured Groovy `R1` baseline from Task 1, and every deviation from the plan (Stage 3 requires deviations to be written back before committing). Record explicitly: (a) the seven D-rulings (D4 A + tool shape (a), D6 (a), D7 (b), D8 (a), D11 (a), D12 (a), D13 (a) + delegate rule) and how each task followed them, including D8's use of `post` for client-visible writes, D11's retention of the non-reactor `SettablePromise` branch, **and D13's `ShardOpts` + delegate rule**; (b) the `MyRDBVisitorEventListener` target-slot and bug-98.1 behaviours that were preserved rather than fixed, and `CGroup:681`'s cross-worker `CompressedValue` mutation; (c) any suite that could not run under the harness in Task 13 and why, **and that Task 13 left the seven existing `initSlotRuntimeBindings` sites unchanged (R3-N14)**; (d) that `BlockingList.removeBySocket` (`:655`) and `BlockingZSet.removeBySocket` (`:438`) remain un-migrated hand-offs, together with the three socket-close hops added to the out-of-scope list in Revision 3 (`SocketInspector.java:1040`, `MultiWorkerServer.java:519`, `:1268-1271`).

**Step 6: Commit.**
```bash
git add docs/plans/2026-12-04-thread-ownership-phase2-plan.md doc/design/11_multithreading_design.md
git commit -m "docs: add thread ownership phase 2 plan with validation status"
git status --short
```
Expected: only the intended files; the pre-existing untracked tree entries stay untracked.

---

## Deferred scope — remove the worker-owned service fields from `BaseCommand` / `RequestHandler`

**Not a numbered task.** The design's Phase 2 scope cell (`docs/plans/2026-12-02-thread-ownership-model-design.md:456`) includes "remove the worker-owned service fields from `BaseCommand`/`RequestHandler`". This plan does **not** schedule it, for the reason measured in D7 and D12: **174** call sites in **31** files (R3-N15 a, correcting "roughly 200") bootstrap through `LocalPersistTest.prepareLocalPersist` (`src/test/groovy/io/velo/persist/LocalPersistTest.groovy:28-43`), which binds no `RequestHandler`, so `ShardContext.of(slot, fallback)` needs the fallback `ShardServices` that `BaseCommand`'s own fields provide. Deleting the fields requires first converting that whole spec family to bound `RequestHandler[]` — a test migration comparable in size to Phase 2 itself, and one that collides with D3.

**If the human rules D7(a)** (keep it, conditional on that conversion landing first), it becomes a Phase 2b plan with this shape:

- **Files:** `src/main/java/io/velo/BaseCommand.java:232, 241, 261, 263, 266, 275, 277, 279, 378-400, 405-417`; `src/main/java/io/velo/RequestHandler.java:88-108`; `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy:85-87`; the `prepareLocalPersist` spec family (**174 call sites in 31 files**); `src/test/groovy/io/velo/BaseCommandTest.groovy`, `src/test/groovy/io/velo/RequestHandlerTest.groovy`. **Note (D13):** `ShardOpts.of(BaseCommand)` reads `getByPassGetSet()` / `isXGroup()` / `getBigStringNoMemoryCopy()` / `getSocket()`, none of which is a worker-owned service, so removing the five service fields does not touch `ShardOpts`; `BaseCommand.shardContext(short)` and `servicesSnapshot()` would become the only consumers of the fields and could then be replaced by a `RequestHandler`-side snapshot.
- **Red step:** `./gradlew :test --tests "io.velo.BaseCommandTest.test base command declares no worker owned service field"`; `Expected: fail because the five fields still exist`.
- **Green step:** the same command plus the Task 12 regression set; `Expected: pass`.
- **JaCoCo:** `python3 scripts/jacoco_cover.py io.velo.BaseCommand 225 300 --src` and `python3 scripts/jacoco_cover.py io.velo.RequestHandler 80 120 --src`.
- **Commit:** `refactor: drop the worker owned service fields from base command and request handler`.

**If the human rules D7(b)** (the plan's assumption), this section stays as written and the exit criterion of this plan is "no deprecated hand-off helper left in `src/` or `dyn/`, and both capture checks green".

---

## Review Checklist

Invariants the reviewer checks the implementation wording against:

1. `SlotHub.invoke` / `invokeAll` return an ActiveJ `Promise` confined to the caller's reactor, never a raw `CompletableFuture`; only `invokeFuture` / `invokeAllFuture` return `CompletableFuture`, and only off-reactor callers use them (design Revision 1 item 1).
2. `SlotHub.invoke` / `invokeAll` keep **all three** branches — inline, `Promise.ofFuture` on a reactor, and the non-reactor `SettablePromise` — matching `OneSlot.asyncRun:675-706` and `asyncCall:734-756`. This is the recorded D11 deviation from design Revision 2 item 1, and **D11 ruled (a): the deviation is accepted**, so this invariant and Task 2 Step 3 are final.
3. `SlotHub.post` is callable from any thread, never blocks, **rethrows on the inline path** (matching `OneSlot.asyncExecute:714-720`), and logs plus counts on the submit path. It carries a mandatory `what` label.
4. A hand-off function captures no `BaseCommand` instance **and no `RequestHandler`**. `R1`'s captured-argument type allowlist is exactly `{DictMap, LocalPersist, Logger, ShardServices, ShardOpts}` and applies to captured **locals only** — a field read is always a `this` capture; its non-static-handle class allowlist starts empty; **only `doSthInSlots` argument position 1 is exempt, while every `SlotHub` entry point's positions are all checked, with the `ShardServices fallback` argument subject only to the type allowlist, and `invokeAll` / `invokeAllFuture` carrying the `ShardFn` at position 2** (R2-N10 a, R3-N3). The four service types are deliberately out of `R1`'s scope — Phase 1's owner checks cover them.
5. Every `ShardStorage` entry point starts with `var o = ctx.owner(); if (o != null) { o.check("ShardStorage.<name>"); }`, reads each service through a `require(...)` that throws `IllegalStateException("unbound shard services: <name>")` on null (R3-N15 d), and no lock, `synchronized`, or new `volatile` field is added to `SnowFlake`, `TrainSampleJob`, `CompressStats` or any `OneSlot` hot path.
6. **No `BaseCommand` wrapper short-circuits `set`** (R2-N6 a): the whole body runs in `ShardStorage.set`, and the wrapper's byPass / uninitialized path builds its context **without** touching `localPersist.oneSlot(...)` (which NPEs when `oneSlots == null`) — via `BaseCommand.shardContext(short slot)`.
7. `ShardStorage` uses exactly the nine `(ShardContext ctx, ShardOpts opts, ...)` signatures pinned in Task 3 — `bypass` / `isXGroup` / `big` / `socket` all arrive through `ShardOpts` (D13 / R3-N2); `putToOneSlot` moves, while `setNumber` / `loadBigStringBody` / `handleTrainSampleResult` stay on `BaseCommand` as wrappers (R2-N6 c). It keeps calling `SocketInspector.updateLastSetLsn(opts.socket(), ...)` and returns `void` (no `WriteAttribution`, no LSN return — Phase 3).
8. `OneSlot.asyncCall` / `asyncRun` / `asyncExecute` and `LocalPersist.doSthInSlots` get `@Deprecated` in Task 3 and **no other change** until Task 12 deletes them.
9. No production path silently swallows `OwnershipViolationException`; the `catch (RuntimeException | Throwable)` sites named in the Phase 1 plan's OQ1 either log it or convert it to an error reply.
10. `IndexHandler` / `IndexHandlerPool` / `KeyAnalysisHandler` are untouched (**D6 ruled (a)**: `persist/index/` stays out of Phase 2); `SocketInspector.netWorkerIndex()` is untouched; `BlockingList.removeBySocket` (`:655`), `BlockingZSet.removeBySocket` (`:438`), `CGroup.java:558` (`CLIENT KILL`) and the three socket-close hops (`SocketInspector.java:1040`, `MultiWorkerServer.java:519`, `:1268-1271`) are untouched and recorded as residuals.
11. **Every `SlotHub` entry point carries an explicit `ShardServices fallback`** (re-decided D12, R2-N2), and every migrated site either passes `servicesSnapshot()` hoisted outside the lambda or `ShardServices.unbound()` when its body touches only `ctx.slot()`. `ShardContext.of` resolves each of the five components independently, matching `BaseCommand.java:1191-1195`, and `ShardServices.unbound()` carries **null** components rather than live owner-less services (R3-N15 d). The specs that bind no `RequestHandler` keep compiling and green; no migration task silently converts them.
12. Every numbered task compiles and goes green on its own; no task references a symbol introduced by a later task. In particular Task 1's fixtures target the **current** helpers, not `SlotHub`; **Task 8 owns the `BlockingZSet.onZSetSaved` / `completeIfZSetNotEmpty` twins, the `BGroup:2251` twin they delegate to, AND the migration of `BlockingZSet:384`'s hop through the delegate rule** (R2-N5, R3-N1); Task 3 states the delegate rule but converts no overload; Task 12 does not delete an overload a later task still calls, keeps the permanent delegates and the `HGroup` / `DGroup` forms, and **re-targets both fixtures** (R2-N4, R3-N13).
13. `scripts/test_field_access_check.sh --include-methods` reports 0 field and 0 method issues after every task that touches a test file, and `scripts/slot_hub_capture_check.sh` reports the exact `R1` / `R2` counts each task's Step 5 states. **Every migration task's Step 1 asserts residual per-file counts, not zeros, and lowers the two baseline specs** (R2-N3): 62/87 → 59/79 → **59/78** → 59/67 → 46/54 → **25/33** → 10/18 → 0/8 → 0/1 → 0/0.
14. The full `:test` suite is never run; only the classes a task touches, or the explicitly enumerated Task 12 / Task 14 set.
15. **No new test or implementation dependency is added** — D4 option (A) was chosen precisely so `build.gradle:154-155` stays the whole test dependency set and `copyDependencies` (`build.gradle:264-266`) ships nothing new. `SlotHubCaptureCheck` imports only shaded `groovyjarjarasm.asm` core + `tree`; it never imports `org.objectweb.asm` and never uses `tree.analysis` (absent from `groovy-5.1.3.jar`; the unshaded 9.2 / 9.4 jars cannot read class-file major 65 — R2-N1). Its attribution is a **worklist dataflow over basic blocks** with exception-handler empty-stack merges and a `LambdaMetafactory`-only lambda filter, and its report states the tracker limits (R3-N8).
16. `MyRDBVisitorEventListener`'s two pre-existing defects (the parent-slot dispatch at `:122` / `:148`, and the always-empty `rhk` at `:126` / `:153`) are preserved, not silently fixed; `CGroup:681`'s cross-worker `CompressedValue` mutation is preserved and recorded as a deviation; `ClusterxCommand`'s `applyCutover` keeps running on the slot owner and `mutateMetadata` is **not** converted (it is a local `Closure<Reply>` at `:1368`, R2-N14 d).
17. **Every `save*` and every other helper `ShardContext` overload takes `(ShardContext ctx, ShardOpts opts, ...)`, and every migrated lambda hoists one `final ShardOpts opts = shardOpts();` before the hand-off** (R2-N9, R3-N2), so `VeloUserDataInSocket.recordLastLsn` (`VeloUserDataInSocket.java:87`) keeps advancing for the destination slot, `WAIT` (`WGroup.java:96-106`) keeps working, and the twelve byPass + cross-slot suites keep reading and writing the in-memory store.
18. Bug 97.1 / 97.4 / 97.5 / 97.6 / 97.7 stay green; 97.2 and 97.3 are not touched.
19. **Every retained `BaseCommand`-taking static overload is a one-line delegate to its `(ShardContext, ShardOpts, ...)` twin, built through the public `BaseCommand.shardContext(short slot)` + `ShardOpts.of(baseCommand)`, and no retained overload keeps a hand-off of its own** (D13 / R3-N1). The five new public reads (`getByPassGetSet()`, `isXGroup()`, `getBigStringNoMemoryCopy()`, `shardOpts()`, `servicesSnapshot()`) are `public`, **not** `@TestOnly`, because production lambdas and cross-package static helpers call them (R3-N11).
20. **`servicesSnapshot()` is cached per `BaseCommand` instance** (invalidated in `resetContext` / `from` / `init` and `setSnowFlake` — the only `@TestOnly` setter that writes a snapshot component, R4-N10), so a single-slot `SET` / `GET` allocates at most one `ShardServices` per request, and Task 14 Step 2b records the p50 against the design's ≤ 1 % budget using the new `BenchmarkBaseCommandSetGet` (R3-N9, R4-N7).
21. **`BaseCommand.shardContext(short slot)` keeps the `byPassGetSet != null ||` guard** (R4-N1): under byPass it returns a context with `slot() == null` and `owner() == null`, so no `ShardStorage` entry point's `ctx.owner().check(...)` fires — matching `workerHandlerForSlot` (`BaseCommand.java:427-428`) and the comment at `:761-762` ("the slot ownership rules do not apply"). The **one** nullable-`SlotWithKeyHash` wrapper (`getValueBytesByCv`) builds a null-slot context instead of calling `shardContext(...)` (R5-N7).
22. **No hand-off helper is called from a `static` method of a non-`BaseCommand` class with an unqualified instance accessor** (R4-N3 a): `BlockingZSet.onZSetSaved`'s twin passes `ctx.services()`, `BlockingList.setReplyIfBlockingListExist`'s twin takes an explicit `ShardServices fallback` — never a bare `servicesSnapshot()`. And **`BlockingList`'s move delivery passes `opts.withSocket(promise.socket())`**, preserving Bug 96.4's waiter-socket attribution (`BlockingListTest.groovy:301-331`) (R4-N3 b).
23. **Every instance method a migrated static reaches is converted in the same task** (R4-N4, R4-N5): `DGroup.isUseHH` + `dumpBytes`'s `slotNumber` (Task 8); `RGroup.doBlockWhenMove` + `popFromList` + `moveOnCurrentWorker`'s caller (Task 9); `HGroup.isUseHH` + `saveRedisHashKeys`'s `slotNumber` / `expireAt` (Task 10). **`moveDstCallback` stays package-private `static`** because `BlockingList` calls it. **`@VisibleForTesting` methods with test callers stay reachable**: `RGroup.randomKeyInBucket` becomes `@VisibleForTesting static` (Task 4), `GGroup.saveRedisGeo(RedisGeo, SlotWithKeyHash)` stays an instance wrapper (Task 8) (R4-N6).
24. **No task forward-references a symbol a later task creates** (R4-N2, R5-N1): Task 1's two fixtures use fixture-local placeholder types (`LocalFn`, a fixture-local `invokeAll` / `invoke` with the same owner + name + descriptor shape) instead of `ShardServices` / `ShardFn` / `SlotHub`; Task 2's `SlotHubTest` asserts only `ShardServices.unbound()`'s null components, leaving `ShardStorage.require(...)` to Task 3's `ShardStorageTest`; Task 12 re-targets both fixtures at the real API. **Task 7 owns `LGroup.saveRedisList`'s `(ShardContext, ShardOpts, ...)` twin + delegates** because `lmpopOneKey:675` needs them, and Task 7 / Task 8 convert `PGroup.getHll` / `mergeHllInto` in the same commit that makes their callers static. **Task 2b owns the benchmark + the `-Pjmh.*` wiring and commits them before Task 3**; Task 14 Step 2b only executes and compares.
25. **Every instance method a migrated static reaches is converted in the same task, and every one of its callers is listed** (R4-N4, R4-N5, R5-N1, R5-N2, R5-N3): `DGroup.isUseHH` + `dumpBytes`'s `slotNumber` (Task 8, with `MGroup:635` / `:690` / `DGroup:582`); `RGroup.doBlockWhenMove` (existing 6 params, callers `:977` / `:989` / `:1044`), `popFromList` (caller `moveOnCurrentWorker:888`), `moveDstCallback` **package-private** static (Task 9); `BGroup.popMpopReply` / `popZSetOneReply` / `popZSetValuesReply` with their same-worker callers `:1619` / `:1859` / `:2017` and the `:1719-1722` instance wrapper (Task 9, in place — **nothing is left in `BGroup.java` for Task 12**); `HGroup.isUseHH` + `saveRedisHashKeys`'s `slotNumber` / `expireAt` + `DictMap.getInstance()` (Task 10). `RGroup.randomKeyInBucket` becomes `@VisibleForTesting static` and `GGroup.saveRedisGeo(RedisGeo, SlotWithKeyHash)` stays an instance wrapper (R4-N6).
26. **The seven human rulings are settled and the plan follows them** (Revision 5): **D4 = A + tool shape (a)**, **D6 = (a)**, **D7 = (b)** (field removal deferred to Phase 2b), **D8 = (a)** (all 20 `asyncExecute` sites to `SlotHub.post`, contradicting the design's decision 3 and accepted), **D11 = (a)** (three-way branch kept, deviating from design Revision 2 item 1 and accepted), **D12 = (a)**, **D13 = (a)** (`ShardOpts` record + `withSocket` + public factory + **mandatory delegate rule**). Every D-point's option text is retained as the recorded alternative; none is still open.

## Review Feedback (appended per consensus round)

# Plan Review — Round 1

Date: 2026-12-04
Reviewer: AI agent 2 (two independent reviewers: A = citation / compliance-gate audit; B = feasibility / correctness-of-design / blind-spot audit)
Plan under review: `docs/plans/2026-12-04-thread-ownership-phase2-plan.md` (revision 0, Status: Draft for review)
Method: both reviewers did an independent Stage 0 — read the design (all 513 lines), the Phase 1 plan's validation status and three follow-ups, `doc/design/11_multithreading_design.md`, `build.gradle`, `config.groovy`, `scripts/test_field_access_check.sh`, `MultiWorkerTestHarness.groovy`, `OwnershipViolationTest.groovy`, all 22 command groups named in the inventory, the three `dyn/src` Groovy commands, `IndexHandler` / `IndexHandlerPool` / `KeyAnalysisHandler`, `AsyncReply`, and ran their own `git grep` / `rg` sweeps at `3b918f16`, `72c16ab0` and `3b3f7466`. Reviewer B additionally ran `javap -v` / `javap -c` on `build/classes/{java/main,groovy/main,groovy/test}`. **Static review only — no `./gradlew` run, no test executed, no file other than this plan modified.**

## Resolved verification (round 0 findings)

n/a — first round.

## New findings

Reviewer A and reviewer B used the same `R1-N*` numbering independently; below they are merged as `A-N*` and `B-N*`.

### A-N1 (Blocking): the `R1` ASM rule cannot see `this`-capturing lambdas, so the asserted baseline of 62 was unreachable
**Evidence:** `javap` on `build/classes/java/main/io/velo/command/PGroup.class` shows `private java.util.ArrayList lambda$pfcount$1(java.util.List)` — javac emits an **instance** synthetic method when a lambda captures `this`, so the enclosing class is the receiver, never a declared parameter. Rule (b) as written ("first parameter type is a `BaseCommand` subtype, or a `BaseCommand`-typed local appears in the captured-argument list") fires on neither clause.
**Required:** restate `R1` around the captured-argument descriptor and the impl `Handle`'s staticness.

### A-N2 (Blocking): Task 3's prescribed `BaseCommand.set` wrapper breaks every `byPassGetSet` spec
**Evidence:** `BaseCommand.java:1379-1383` short-circuits on `byPassGetSet != null` **before** any `OneSlot` access, and `LocalPersist.oneSlot(short)` (`LocalPersist.java:120-122`) NPEs when `oneSlots == null`. `byPassGetSet` appears in 15 test classes (`BaseCommandTest` 43 refs, `BGroupTest` 33, `SGroupTest` 24, `ZGroupPart2Test` 21, ...).
**Required:** an explicit `byPassGetSet` branch in every wrapper, ahead of `ShardContext.of(...)`.

### A-N3 (Blocking): Task 3's `SlotHub` delegates drop the off-reactor `SettablePromise` fallback that Task 3's own green set depends on
**Evidence:** `OneSlotTest.groovy:128-137` and `:430-447` drive `asyncCall` / `asyncRun` from the spec thread with no reactor.
**Required:** keep the fallback, or move the specs into Task 3's Files.

### A-N4 (Blocking): Task 12 deletes the helpers without touching a single test file, and its Step 1 grep cannot see the 20 test call sites
**Evidence:** `OneSlotTest.groovy:120, 121, 136, 137, 438, 447, 474, 481, 490`; `LocalPersistTest.groovy:217, 254, 265, 550`; `dyn/test/io/velo/command/ClusterxCommandTest.groovy:2274, 2279` (an anonymous `OneSlot` subclass that `@Override`s `asyncCall` and calls `super.asyncCall`).
**Required:** add those files to Task 12's Files and `git add`; extend Step 1's grep to `src/test dyn/test`.

### A-N5 (Blocking): the Groovy `R1` baseline ("at least 2") is unsupported, and Task 11's prescribed fix is a correctness regression
**Evidence:** every name `ClusterxCommand.setslot()`'s closures reference is a local (`:1301, :1302, :1303, :1305, :1334, :1343, :1351, :1356, :1360, :1405, :1487`); `mutateMetadata()` is called at `:1474` **inside `.whenComplete`**, not inside a helper argument. `applyCutover` calls owner-checked `OneSlot.detachUpstream` (`OneSlot.java:582-583`), `closeReplicationForRelease` (`:606-607`) and `flush` (`:2500`, `checkOwner()` at `:2511`), so moving it to `.whenComplete` raises `OwnershipViolationException`.
**Required:** drop the asserted Groovy baseline; do not relocate `applyCutover` off the slot owner.

### A-N6 / B-N4 (Blocking): the "88" arithmetic double-counts `IndexHandlerPool:134`; `R2` is 87
**Evidence:** `rg -n '\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*\(' src/main dyn/src --glob '!**/persist/index/**'` → 91 = 4 declarations + **87**; without the glob → 93 = 5 declarations + 88. `asyncCall` Java is 29, not 30.
**Required:** `R2` baseline 87; recompute every Step 5 number.

### A-N7 (Medium): ~25 stale or wrong `file:line` anchors
`build.gradle:148-149`→`154-155`; `build.gradle:57-60`→`62-64`; `build.gradle:163-173`/`168`→`169-179`/`174`; `TestFieldAccessCheck.java:21-29`→`25-30`; `:33-56`→`31-64`; `scripts/test_field_access_check.sh:1-104`→102 lines; `LocalPersist.java:124-126`→`128-130`; `:226-238`→`227-239`; `:870-894`→`869-893`; `MultiWorkerServer:687`→`:681`; `MultiWorkerServer:1315` is `primaryEventloop.execute`; `IndexHandler.java:16-18`→`15-17`; `:30`→`:28`; `IndexHandlerPool.java:131-136`→`132-137`; `MultiWorkerTestHarness.groovy:37-124`→`42-189` (ctor `:42`, `runOnWorker` `:131`, `runOnForeignThread` `:157`, `stop()` `:180`); `:88-90`→`88-92`; `FGroup.java:180-182`→`184-185`; `RGroup.java:959`→`:960`; `BaseCommand.java:238`→`:241`; `OneSlot.java:651-653`→`652-654`; `AsyncReply.java:17-20`→`20-21`.
**Required:** correct every anchor.

### A-N8 (Medium): the "Raw matches" column is mislabeled
The stated `git grep -E 'asyncCall|asyncRun|asyncExecute|doSthInSlots'` (no `\s*\(`) returns 101 / 102 / 102, because it also matches the 9 comment / javadoc mentions. **Required:** state the `\s*\(` form and list the 9 comment lines.

### A-N9 (Medium): the `initSlotRuntimeBindings` counts are wrong in three places
12 sites in **5** files (not 6); D3 said "12 of the affected suites"; Task 14 said "12 specs" then listed 8 in 4 files. **Required:** 12 sites in 5 files; 3 of the converted suites already bind two loops.

### A-N10 (Medium): Task 14's justification for `assertEverySlotBound()` mis-states `OwnershipViolationTest`
`OwnershipViolationTest.groovy:167-168` asserts only `getSlotWorkerEventloop() != null`; there is no `getRequestHandler()` assertion anywhere. **Required:** say the second half is new.

### A-N11 (Medium): task `Files` lists name only the hand-off line, not the other callers of every helper that changes shape
`HGroup.saveRedisHashKeys` / `saveRedisHH` are instance methods with 21 callers and appear with no anchors and no JaCoCo range; same for `PGroup.getHllWithBytes` / `saveHll` / `saveHllBytes`, `LGroup.lmpopOneKey`, `BGroup.storeBitopResult`, `RGroup.checkDstTypeOnDstWorker` / `popFromSource` / `pushToDestination` / `moveDstCallback`, `GGroup.saveRedisGeo`.
**Required:** list every caller line in the owning task's `Files` and add the JaCoCo ranges.

### A-N12 (Medium): `DGroup.dumpBytes` does not take a `BaseCommand`
`DGroup.java:500` is `byte[] dumpBytes(CompressedValue cv, SlotWithKeyHash slotWithKeyHash)` — an instance method with no `BaseCommand`; its caller is `MGroup:682` via the `from(this)` copy at `MGroup.java:622-623`. **Required:** make it `static` (or add a static `ShardContext` overload); drop it from Task 12's "`BaseCommand`-taking overloads" list.

### A-N13 (Medium): Task 12 Step 1's `Expected:` contradicts Task 11 Step 5 and D6(a)
After Task 11 the grep still returns `LocalPersist.java:296` and `IndexHandlerPool.java:134`. **Required:** correct the expectation.

### A-N14 (Medium): `ShardStorage`'s signatures are never pinned, and later sketches contradict Task 3's
**Required:** a signature table; every later call sketch must match it.

### A-N15 (Medium): two compliance-gate violations
Task 15 Step 1 has no exact `--tests` string (it says "the Task 12 Step 3 command, unchanged"); Task 13 is a numbered task with no executable steps. **Required:** inline the command; move Task 13 out of the numbered sequence.

### A-N16 (Medium): `HGroupTest` is missing from Task 14's harness conversion although Task 10 modifies `HGroup.java`
**Required:** add it, or record an exception.

### A-N17 (Low): three of `BGroup`'s "six `private static` helpers" are `@VisibleForTesting static`
Real declarations: `:1511` and `:1778` and `:2251` are `@VisibleForTesting static` (package-private, reachable from `BGroupTest`); `:1735`, `:2157`, `:2191` are `private static`. The cited `:1512 / :1779 / :2252` are the second line of each signature.

### A-N18 (Low): `TestFieldAccessCheck.isFieldAccessible` / `isMethodAccessible` are `private`
**Required:** reword as "the tool's own same-package rule permits it".

### A-N19 (Low): "62 of the 78 Java hand-off sites" should be 77; `AsyncReply.java:17-60` is wrong (the file is 169 lines).

### B-N1 (Blocking): `R1` cannot flag any of `MyRDBVisitorEventListener`'s 10 sites
`MyRDBVisitorEventListener.java:33` is `public class MyRDBVisitorEventListener implements EventListener` — **not** a `BaseCommand` subtype; `javap -v` shows all 10 indy descriptors capture `MyRDBVisitorEventListener`, and every synthetic impl method's first declared parameter is a non-`BaseCommand` (`RedisZSet`, `Map$Entry`, `BatchedKeyStringValueString`). The dangerous capture is `lGroup` / `hGroup` (`:34-35`, `:58-59`), reached *through* the captured `this`. Achievable count with the specified rule was about 51.
**Required:** add the "declares a field whose declared type is a `BaseCommand` subtype" clause.

### B-N2 (Blocking): rule (a) "the enclosing call's target method is in the helper set" is not adjacency-decidable
`RGroup.java:301-302` stores `this::randomKeyInOneSlot` in a local (`astore_2`) before passing it to `doSthInSlots`; `BlockingList:477/523` has two indy sites before one `asyncExecute`. The `doSthInSlots` aggregator exemption also needs argument-position tracking, and after Task 4 `invokeAll(slots, fn)` has the crossing argument in position 2.
**Required:** specify argument attribution explicitly.

### B-N3 (Blocking): Task 1's fixture was a Groovy class, so the three ASM fixture specs could never go red
Measured: **zero** `lambda$` synthetic methods and **zero** `LambdaMetafactory` references in the whole compiled Groovy test tree (400+ classes), including for a Java-style lambda such as `LocalPersistTest.groovy:217` (`oneSlot.asyncCall(() -> 42L)`), where `asyncCall` appears only as a string constant. `config.groovy`'s `@CompileStatic` is applied to `compileGroovy` only (`build.gradle:57`).
**Required:** move the fixture to `src/test/java` (`build.gradle:42` already configures it).

### B-N5 (Blocking): Task 3 deletes the non-reactor fallback, and Task 3's own green set depends on it
`LocalPersistTest.groovy:199-224` (`test async call on slot worker eventloop`) calls `oneSlot.asyncCall(() -> 42L).toCompletableFuture().get(5, TimeUnit.SECONDS)` from the spec thread with no reactor; `OneSlotTest:136-137, 438, 447, 474` likewise; `LocalPersistTest:254, 550` call `doSthInSlots` with `slotWorkerEventloop == null`. Separately, delegating `asyncExecute` to a `post` that "never throws" loses the inline rethrow that `BGroup:1461/1474/2215` depend on (`BlockingList.getInner()` throws `OwnershipViolationException`, `BlockingList.java:291-299`).

### B-N6 (Blocking): D5(a) is not implementable and contradicts D10(a) / Task 3
No unbound source is named anywhere; `ctx.owner()` is `null` when `initSlotRuntimeBindings` was never called, and `ShardOwner.check` throws on an unbound owner (`ShardOwner.java:74-75`). Roughly 200 specs bootstrap through `prepareLocalPersist` (`LocalPersistTest.groovy:28-43`) + `fixSlotThreadId` (`LocalPersist.java:664-667`), which sets only the owner.
**Required:** name the unbound source concretely and state what `owner()` returns when null.

### B-N7 (Blocking): "verbatim" extraction cannot be hosted in the plan's signature — the bodies read five more members
`BaseCommand.set` (`:1187-1364`) reads `bigStringNoMemoryCopy` (`:1197`), `dictMap` (`:1283`), `localPersist` (`:1198, 1353, 1361`), `byPassGetSet` (`:1243, 1360`), `isXGroup` (`getCv`, `:941`) and `socket` (via `updateLastSetLsnIfPresent`, `:1392-1397`); it also calls the instance methods `putToOneSlot`, `setNumber`, `handleTrainSampleResult`, `loadBigStringBody`. `getValueBytesByCv` routes stats through `compressStatsForSlot` (`:975`), a different resolver from `set`'s. Dropping `socket` silently deletes the `lastSetLsn` update Bug 97.4 depends on.

### B-N8 (Blocking): Task 8 forward-references Task 9's symbol
`ZGroup.saveRedisZSet`'s `BaseCommand` overload calls `BlockingZSet.onZSetSaved(slotWithKeyHash, baseCommand, dictMap)` (`ZGroup.java:747`), and `onZSetSaved`'s `ShardContext` overload was scheduled in Task 9. Same direction for `GGroup:1034`, `ZGroup:1278`, `:1925`, `:2886`. (`SGroup.saveRedisSet` and `LGroup.saveRedisList` do **not** call a blocking helper.)

### B-N9 (Medium): the Groovy AST rule as written cannot see the `dyn/src` closures
The helper argument is `SupplierEx.of { }` / `RunnableEx.of { }` — a `MethodCallExpression` **wrapping** the `ClosureExpression` (`ClusterxCommand.groovy:585, 698`); `ManageCommand:610/690/1078` use bare `() -> { }`, a third shape. D9's stated rationale ("a Groovy closure always carries `owner`/`delegate`") is not the operative reason — the real reason is the `SupplierEx.of` wrapping plus inner-class compilation.
**Required:** descend recursively through nested `MethodCallExpression` arguments and local `Closure` variables; correct D9's rationale.

### B-N10 (Medium): `SocketInspector:1087`'s justification is factually wrong
`onDisconnect` is an ActiveJ `TcpSocket.Inspector` callback (`SocketInspector.java:32, 1069`) and therefore runs on the net worker's own reactor, where `invoke` would be legal. `post` is still right (unconsumed promise, cleanup), but the stated reason misleads. `post` must also be stated as off-reactor-safe.

### B-N11 (Medium): `invoke` and `invokeAll` have contradictory off-reactor contracts in the same task
Task 2 required `test invoke all runs inline when the slot has no event loop` while also making `invoke` throw off-reactor; `LocalPersistTest:254, 550` call `doSthInSlots` from the spec thread with `slotWorkerEventloop == null`.

### B-N12 (Medium): D8(a)'s "explicitly aggregated promise" is not satisfiable at `BlockingList:477/523` and `BlockingZSet:384`
`setReplyIfBlockingListExist` (`BlockingList.java:419`) returns `byte[][]` and `onZSetSaved` (`BlockingZSet.java:361`) returns `void` — neither has a place to attach `.whenComplete`, and no signature change was scheduled.

### B-N13 (Medium): the `RGroup` three-level chain rewrite changes which reactor each hop's continuation runs on
Today `asyncExecute` returns `void`, so hop 2's continuation runs on the loop that executed hop 1's body. With `invoke`'s `Promise.ofFuture` bounce, hop 2's `.whenComplete` returns to hop 1's reactor (the dst loop), so hop 3 runs inline on the dst loop, and in the blocking variant `doBlockWhenMove`'s `reactor.delay` (`RGroup.java:960`) plus `BlockingList.addBlockingListPromiseByKey` (`:955`) would register against the **dst** worker's `Inner`.

### B-N14 (Medium): the `R1` allowlist is not the complete set of `BaseCommand` instance members read inside hand-off lambdas
`IGroup.java:587` reads `slotNumber` (`BaseCommand.java:261`) via `slot(keyBytes, slotNumber)` inside the `:575` lambda; `socket`, `isXGroup`, `byPassGetSet`, `bigStringNoMemoryCopy`, `data` are all reachable. D9's claim "a new instance field added later is caught" is false for a field read only through an already-`this`-capturing lambda.

### B-N15 (Low): `MultiWorkerTestHarness.groovy:85-87` **writes** (binds) the services rather than reading them; `OwnershipViolationTest.groovy:161` is the method declaration, the assertion is at `:167`.

### B-N16 (Low): Task 12 Step 1's grep expectation should state that the `\s*\(`-anchored pattern deliberately excludes the 9 comment mentions.

### B-N17 (Info): ASM exposes both the captured-argument descriptor and the impl `Handle`, so the source-scan fallback is unnecessary
`javap -v build/classes/java/main/io/velo/command/BGroup.class`: `#6:get:(Lio/velo/command/BGroup;Lio/velo/BaseCommand$SlotWithKeyHash;Z[B)Lio/activej/common/function/SupplierEx;` plus `REF_invokeVirtual io/velo/command/BGroup.lambda$popOtherKeyAsync$9`. `visitInvokeDynamicInsn(name, descriptor, bsm, bsmArgs)` gives both.

### B-N18 (Medium): `scanClasses(Path classesDir, ...)` takes a single directory, so the fixture scan cannot resolve `BaseCommand`, and "is a `BaseCommand` subtype" needs a hierarchy resolver
`build/classes/groovy/test` does not contain `io/velo/BaseCommand.class`, and the shell script's `-cp` carries no ActiveJ and no slf4j.

## Blind-spot sweep (merged)

Swept by both reviewers: `git grep` / `rg` for the four helpers across the whole repo; `eventloop.submit` / `eventloop.execute` / `.submit(` / `.execute(` / `Promise.ofFuture` across `src/main`, `dyn/src`, `src/main/groovy`, `dyn/ctrl`, `dyn/test`, `src/test`, `src/jmh`, `segment_common`, `segmentweb`; `IndexHandlerPool` / `indexHandlerPool` callers; `initSlotRuntimeBindings` callers; `byPassGetSet` usage; `javap` on compiled lambda methods.

**Not covered by revision 0, now listed in `### Out of scope (explicit)`:** `BlockingList.java:655` and `BlockingZSet.java:438` (`removeBySocket`'s `eventloop.execute` fan-out from a net worker, mutating `inner.blockingListPromisesByKey` / `allWaiters` — named in the Phase 1 validation status as deliberately unchecked); `WGroup.java:186`; `BaseCommand.java:1495-1503` (`runOnSocketReactor`, used by `ClusterxCommand.groovy:1022`); `repl/v2/LocalPersistSlotRoleOperations.java:87`; `OneSlot.java:1676` and `:766-779` (`delayRun`); `task/TaskRunnable.java:145`; `task/PrimaryTaskRunnable.java:67`; `reply/AsyncReply.java:157`; `IndexHandlerPool.java:117, 143`; `src/jmh/.../BenchmarkLocalPersistPut.java:183`, `BenchmarkLocalPersistGet.java:185, 233`.

**Swept and clean:** `src/main/groovy` (only `Process.execute()` in `io/velo/test/tools/RedisServer.groovy:146` / `VeloServer.groovy:136`); `dyn/ctrl/FailoverManagerCtrl.groovy`; `segment_common`; `segmentweb`; `dyn/test` and `src/test` for reflection / Groovy-dynamic reachability (the only dynamic reach into the helpers was `ClusterxCommandTest.groovy:2274`'s `@Override`, raised as A-N4).

**`--tests` strings:** reviewer A independently re-verified all 77 unique strings (184 occurrences). All resolve except the three the plan creates (`io.velo.SlotHubTest`, `io.velo.ShardStorageTest`, `io.velo.SlotHubCaptureCheckTest`). All 32 method-qualified filters match the method name their own task's Step 1 declares. Method-qualified Spock filters with spaces are proven in this repo (Phase 1 used 11 of them).

## Verdict

**not safe to execute.** Blocking set: A-N1, A-N2, A-N3, A-N4, A-N5, A-N6/B-N4, B-N1, B-N2, B-N3, B-N5, B-N6, B-N7, B-N8.

---

## Revision 1 — Response to Round 1 (AI agent 1, 2026-12-04)

Every finding below was re-verified against the code at `3b918f16` before being folded in. The revision is a substantial rewrite, not a patch: the `R1` rule, the `R2` baseline, D5/D8/D9/D10, and Tasks 1, 2, 3, 8, 9, 10, 11, 12, 13 and 14 all changed.

| Finding | Resolution | Where |
|---|---|---|
| A-N1, B-N1, B-N2, B-N17 | `R1` restated as a bytecode-decidable rule: `tree.analysis.Analyzer` with a custom `Interpreter` for **argument attribution**; predicate = non-static impl `Handle` on a class that is a `BaseCommand` subtype **or declares a `BaseCommand`-typed field**, or a captured dynamic argument of a non-allowlisted `BaseCommand` subtype; position-based aggregator exemption; class-file-based hierarchy resolution; source-scan fallback **dropped** (B-N17's `javap` evidence) | "TDD strategy" §`R1`; Task 1 Step 3 |
| A-N6, B-N4 | `R2` baseline corrected to **87** (77 Java + 10 Groovy); `asyncCall` Java 29; the 88 total now explicitly includes `IndexHandlerPool:134`; every Step 5 ratchet recomputed (79 / 78 / 67 / 54 / 34 / 18 / 8 / 1 / 0) | "Totals at `3b918f16`"; every task's Step 5 |
| A-N8 | The reproduction command now uses the `\s*\(` form and the 9 comment / javadoc lines are listed | "Hand-off Site Inventory" preamble |
| B-N3 | The ASM fixture moved to `src/test/java/io/velo/SlotHubCaptureFixture.java` (`build.gradle:42`); a separate Groovy fixture covers only the AST half | Task 1 Files / Step 1 |
| B-N18 | `scanClasses` takes a **list** of class roots; hierarchy and field types resolved by reading class files, never by loading (the script's `-cp` has no ActiveJ / slf4j) | Task 1 Step 3 |
| A-N2 | Every `BaseCommand` wrapper keeps the `byPassGetSet != null` short-circuit **ahead of** `localPersist.oneSlot(...)` / `ShardContext.of(...)`; a new `ShardStorageTest` method guards it; Review Checklist item 6 | Task 3 Step 3; Checklist 6 |
| A-N3, B-N5, B-N11 | `OneSlot.async*` and `doSthInSlots` get **`@Deprecated` and no other change** in Task 3; `SlotHub.invoke` / `invokeAll` keep all three branches; `post` **rethrows on the inline path** and is off-reactor-safe. This is a recorded deviation from design Revision 2 item 1 | **D11** (new); Task 2 Step 3; Task 3 Step 3; Checklist 2, 3, 8 |
| B-N6, D5 | D5 replaced by **D12**: an immutable `ShardServices` record, `ShardContext.of(slot)` (throws when unbound) and `ShardContext.of(slot, fallback)`; `ShardStorage`'s guard is null-tolerant on `owner()`; `ShardServices` joins the `R1` type allowlist | **D12** (new); Task 2 Step 3; Task 3 Step 3 |
| B-N7, A-N14 | A nine-row **`ShardStorage` signature table** is pinned in Task 3, including `socket`, `isXGroup`, `byPassGetSet`, `bigStringNoMemoryCopy`, `ignoreReadonly`; the four instance helpers move too; `getValueBytesByCv`'s resolver becomes `ctx.compressStats()`; `SocketInspector.updateLastSetLsn` is kept and `ShardStorage` returns `void` (no `WriteAttribution`, Phase 3) | D10; Task 3 Step 3; Checklist 7 |
| B-N8 | Task 8 now owns the `BlockingZSet.onZSetSaved` / `completeIfZSetNotEmpty` `ShardContext` overloads that `ZGroup.saveRedisZSet` needs; the inner `asyncExecute` at `BlockingZSet.java:384` stays on the deprecated helper until Task 9 | Task 8 Files / Step 3; Checklist 12 |
| A-N5, B-N9 | The Groovy `R1` baseline is **measured, not asserted**; the AST rule descends recursively through `SupplierEx.of` / `RunnableEx.of` and local `Closure` variables; D9's rationale corrected; **`applyCutover` keeps running on the slot owner** — its body is inlined into the `ShardFn` and `mutateMetadata()` becomes `private static` | D9; "TDD strategy" §Groovy; Task 11 Step 3; Checklist 16 |
| B-N12, B-N13, D8 | D8 revised to option (a): `SlotHub.post` for **every** `asyncExecute` site, which preserves the hop-by-hop reactor semantics. The RGroup chain nesting is kept, and a new `RGroupMoveChainThreadTest` pins that `doBlockWhenMove`'s `reactor.delay` and `addBlockingListPromiseByKey` stay on the **src** worker | D8; Task 9 Step 1 / Step 3 |
| B-N10 | `SocketInspector:1087`'s rationale corrected (the net worker **is** on its own reactor); `post` chosen because the promise is unconsumed and the work is cleanup | Task 6 Step 3 |
| A-N4, A-N13 | Task 12's Files and `git add` now include `OneSlotTest`, `LocalPersistTest` and `ClusterxCommandTest` (whose `asyncCall` `@Override` is removed); Step 1's grep covers `src/test dyn/test`; the expectation names the remaining declarations | Task 12 Files / Step 1 / Step 2 |
| A-N15 | Task 15's regression command is inlined verbatim (now Task 14 Step 1); the field-removal task moved out of the numbered sequence into "Deferred scope" | Task 14 Step 1; "Deferred scope" |
| A-N16 | `HGroupTest` added to the harness conversion (24 suites) | Task 13 Files / Steps 1-6 |
| A-N7, A-N9, A-N10, A-N11, A-N12, A-N17, A-N18, A-N19, B-N14, B-N15, B-N16 | All anchors corrected; `initSlotRuntimeBindings` stated as 12 sites in 5 files and 3 of the converted suites; `assertEverySlotBound`'s `getRequestHandler()` half stated as new; every helper's other callers listed in its task's `Files` with JaCoCo ranges (including `HGroup`); `DGroup.dumpBytes` stated as an instance method taking no `BaseCommand` that must become `static`; `BGroup`'s three `@VisibleForTesting static` helpers corrected; `isFieldAccessible` / `isMethodAccessible` reworded; "62 of the 77"; `AsyncReply.java:20-21`; D9 reworded so the allowlist is a captured-**type** allowlist and the `slotNumber` case is explicit | Throughout |
| Blind-spot sweep | The 12 un-covered hand-off mechanisms are now listed in `### Out of scope (explicit)`, and `BlockingList:655` / `BlockingZSet:438` are recorded as a known residual in the Command Path Audit and Checklist 10 | "Out of scope"; "Command Path Audit"; Checklist 10 |

**Verification of this revision's own numbers** (all re-run at `3b918f16`): `rg -n '\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*\(' src/main dyn/src` → 93; with `--glob '!**/persist/index/**'` → 91; `asyncCall` Java raw 30 (29 call sites + 1 declaration); `asyncRun` Java raw 24 (23 + 1); `asyncExecute` Java raw 21 (20 + 1); `doSthInSlots` Java raw 6 (5 + 1); Groovy 2 / 5 / 0 / 3. Anchors re-read: `build.gradle:42, 57, 62-64, 154-155, 169-179 (forkEvery :174)`; `TestFieldAccessCheck.java:25-30, 31-64`; `scripts/test_field_access_check.sh` 102 lines; `LocalPersist.java:128-130, 227-239, 869-893`; `MultiWorkerServer.java:681`; `IndexHandler.java:16, 28`; `IndexHandlerPool.java:132-137`; `BaseCommand.java:241, 261`; `OneSlot.java:652-654`; `AsyncReply.java:20-21`; `FGroup.java:185`; `RGroup.java:960`; `ZGroup.java:747`; `BlockingList.java:655`; `BlockingZSet.java:438`; `OwnershipViolationTest.groovy:168`; `MultiWorkerTestHarness.groovy` 189 lines; `config.groovy:2`.

**What this revision does not do:** it does not resolve D1-D12 — those are for the human. It does not change the design doc; the D7 scope reduction and the D8 / D11 deviations are recorded here for a ruling.

---

# Plan Review — Round 2

Date: 2026-12-04

Reviewer: AI agent 2 (GLM 5.4)

Plan under review: docs/plans/2026-12-04-thread-ownership-phase2-plan.md (revision 1)

Method: independent Stage 0 at `3b918f16`. Read: the approved design (`:169-171, 246-257, 269, 390, 396-440, 452-480`), the Phase 1 plan's validation status (`:66`, `:3914-3924`), `doc/design/11_multithreading_design.md:115-121, 142-147, 220-222, 298`, `build.gradle:28-66, 145-179, 205-269`, `config.groovy`, `scripts/test_field_access_check.sh` (102 lines), `TestFieldAccessCheck.java:1-75, 1015, 1191-1825`, `OneSlot.java:582-756, 1599-1605, 2157-2172, 2500-2511, 2660-2661`, `LocalPersist.java:120-146, 173, 227-239, 261-317, 650-667, 869-893`, `BaseCommand.java:812-1505`, `ShardOwner.java:72-77`, `SocketInspector.java:32, 88-98, 797, 1069-1090`, `AsyncReply.java`, `DictMap.java:180-200`, `BlockingList.java:400-660`, `BlockingZSet.java:338-438`, `RGroup.java:296-332, 738-877, 945-975`, `BGroup.java:593-760, 1455-1480, 2150-2294`, `MyRDBVisitorEventListener.java:56-180`, `IGroup.java:136-192, 350-600`, `LGroup.java:410-470, 1206-1235`, `ZGroup.java:677-751`, `SGroup.java:1182-1237`, `HGroup.java:510-560`, `MGroup.java:280-341`, `FGroup.java:115-190, 226-248`, `AGroup.java:508-524`, `KGroup.java:103-110`, `CGroup.java:552-566`, `DGroup.java:354`, `VeloUserDataInSocket.java:72-95`, the hand-off regions of the three `dyn/src` commands, `MultiWorkerTestHarness.groovy` (all 189 lines), and the test files cited below. Own sweeps: every row of the per-site inventory checked programmatically against the source (86 of 86 mapped rows correct); `rg` counts (93 / 91; per helper 30-26-21-6 Java raw, 2-5-0-3 Groovy); `javap -v` on compiled classes; a `zipfile` listing of `groovy-5.1.3.jar`; two throwaway `java` probes under `/tmp/opencode/asmprobe` run against the existing jars and class files (no Gradle, no build, no test). `build/classes` (02:15) predates the commit (02:28) by 13 minutes and is used only for class-version and constant-pool facts. **Static review only — no `./gradlew` run, no test executed, no file other than this plan modified; this section is the only change.**

## Resolved verification (round 1 findings)

| Finding | Resolved? | Evidence (revised plan location) |
|---|---|---|
| A-N1 | Yes, as rule text — blocked by R2-N1 | `:656-660` non-static impl `Handle` clause; `javap` confirms `REF_invokeVirtual io/velo/command/BGroup.lambda$popOtherKeyAsync$9` (kind 5). The `Analyzer` the rule relies on is on no classpath (R2-N1) |
| A-N2 | **No** — R2-N6 | `:893-903` puts a `byPassGetSet` branch ahead of `ShardContext.of`, but it calls `toCv(...)`, which does not exist in `BaseCommand`, and it skips today's whole body (number typing, compression, stats) |
| A-N3 | Yes | `:907` `@Deprecated` and no other change; `:814` three branches |
| A-N4 | Partial — R2-N4 | `:1372` adds `OneSlotTest`, `LocalPersistTest`, `ClusterxCommandTest`; the Java fixture Task 1 itself creates (`:689`, `:706`) calls the helpers and is not in Task 12 |
| A-N5 | Yes, one Low residual (R2-N14 d) | `:218`, `:676` baseline measured; `:1338` `applyCutover` stays on the owner |
| A-N6 / B-N4 | Yes | `:99-109`; re-counted 93 / 91, 31-28-20-8 = 87, plus `IndexHandlerPool:134` = 88 |
| A-N7 | Yes for the 25 named anchors; revision 1 adds new stale ones (R2-N14 a, b) | re-read `build.gradle:42, 57, 62-64, 154-155, 169-179`, `LocalPersist.java:128-130, 227-239, 869-893`, `AsyncReply.java:20-21` (169 lines), `IndexHandlerPool.java:132-137`, `RGroup.java:960`, `OneSlot.java:652-654` |
| A-N8 | Yes | `:80-87`; the 9 comment lines re-read |
| A-N9 | Yes, one residual: `:293` still says "21 suites" (R2-N12) | 12 sites in 5 files, re-counted |
| A-N10 | Yes | `:1413` |
| A-N11 | Yes | other-caller lines and JaCoCo ranges present in Tasks 7-10; `HGroup` 21 callers re-counted |
| A-N12 | Partial — R2-N14 c | Task 8 (`:1149`) correct; Task 12 (`:1371`) still lists `DGroup.java:500` among "`BaseCommand`-taking overloads" |
| A-N13 | Yes, but the fixtures re-break the expectation (R2-N4) | `:1379` |
| A-N14 | Partial — R2-N6 b, c | table pinned at `:879-889`; `getValueBytesByCv` has no `bypass` although its body reads `byPassGetSet`; three of the "four instance helpers" cannot become private statics |
| A-N15 | Yes | `:1454` inlined; `:1486-1498` Deferred scope |
| A-N16 | Yes | `:1409` |
| A-N17 | Yes | `:552`, `:1213`; `BGroup.java:1735, 2157, 2191` are `private static`, `:1511, 1778, 2251` are `@VisibleForTesting static` |
| A-N18 | Yes | `:1434` |
| A-N19 | Yes | `:59`, `:15` |
| B-N1 | Yes, as rule text | `:659` second clause; `MyRDBVisitorEventListener.java:33-35` |
| B-N2 | Yes for attribution; the position rule now has a hole (R2-N10 a) | `:656-657` |
| B-N3 | Yes | `:689`, `:706`; re-measured 0 `lambda$` and 0 `LambdaMetafactory` in 2109 Groovy test classes (74 Java main classes use it) |
| B-N5 | Yes | `:814-816`, `:907` |
| B-N6 | **No** — R2-N2 | D12 (`:372-381`) gives the fallback only to `BaseCommand`'s wrappers; the pinned `SlotHub` signatures (`:806-810`) carry none |
| B-N7 | Partial — R2-N6, R2-N9 | table pinned; `getValueBytesByCv` gap; no path for `socket` into the `save*` `ShardContext` overloads |
| B-N8 | Partial — R2-N5 | `BlockingZSet` overloads moved into Task 8 (`:1147`), but they delegate to a `BGroup` overload scheduled in Task 9 (`:1213`) |
| B-N9 | Yes | `:670-674`, `:717` |
| B-N10 | Yes for the rationale; the chosen primitive is wrong for two `asyncRun` sites (R2-N7) | `:1054`, `:1058` |
| B-N11 | Yes | D11 `:362-370` |
| B-N12 | Yes | D8(a) `:342-344` |
| B-N13 | Yes, test observability open (R2-N15) | `:1220`, `:1233` |
| B-N14 | Yes for the wording; the allowlist is unreachable for javac field reads (R2-N10 b) | `:350-352` |
| B-N15 | Yes | `:622`, `:624` |
| B-N16 | Yes | `:1379` |
| B-N17 | Yes, the replacement needs a class that is not there (R2-N1) | `:299` |
| B-N18 | Yes | `:662`, `:718` |

37 findings: 30 resolved; 7 only partially resolved — A-N2, A-N4, A-N12, A-N14, B-N6, B-N7, B-N8. Of the 13 Round-1 Blocking findings, A-N2, A-N4, B-N6, B-N7 and B-N8 are in that set.

## New findings

### R2-N1: `R1` needs `groovyjarjarasm.asm.tree.analysis.Analyzer`, which exists on none of the classpaths the plan uses — Task 1 is not implementable as written
**Severity:** Blocking
**Evidence:** (a) `groovy-5.1.3.jar` — the only jar `scripts/test_field_access_check.sh:99` puts on the classpath besides `build/classes/java/main` — contains 121 `groovyjarjarasm/` entries — 115 classes (35 root, `commons` 27, `signature` 3, `tree` 38, `util` 12) and 6 directory entries — and **zero under `tree/analysis/`**. `tree` does have `MethodNode`, `InsnList`, `VarInsnNode`, `MethodInsnNode`, `InvokeDynamicInsnNode`. (b) `src/main/java/io/velo/tools/TestFieldAccessCheck.java:25-30` imports only `groovyjarjarasm.asm.{ClassReader, ClassVisitor, FieldVisitor, MethodVisitor, Opcodes, Type}` — no `tree`, no `analysis`; so `:17` ("including `groovyjarjarasm.asm.tree.analysis` (shaded in `groovy-5.1.3.jar`, already used by `TestFieldAccessCheck`)") and `:593` are wrong on both halves. (c) The only analysis jar present is unshaded `build/libs/lib/asm-analysis-9.2.jar` (beside `asm-9.4.jar`, `asm-tree-9.4.jar`), copied by `copyDependencies` from `configurations.runtimeClasspath` (`build.gradle:264-266`) — `groovy-5.1.3.pom` declares no `asm` / `ow2` dependency — and not on the script's `-cp`. (d) `build/classes/java/main` and `build/classes/groovy/main` are class-file major **65** (`javap -v`). Probe: `org.objectweb.asm` 9.4 core + tree + `asm-analysis` 9.2 reading `BaseCommand.class` → `IllegalArgumentException: Unsupported class file major version 65` (Java 21 needs ASM ≥ 9.5); the shaded `ClassReader` reads the same file. The Gradle cache holds `asm-analysis` 9.5 / 9.7 / 9.10.1, but nothing in `build.gradle` or the script pins them. A shaded `ClassReader` cannot be mixed with an unshaded `Analyzer` (different packages).
**Required:** choose one and restate `R1` step 1 (`:656`), Tech Stack (`:17`), Current Code Findings (`:593`), Task 1 Step 3 (`:715`), the script description (`:719`) and Checklist 15. (A) Keep "no new dependency": drop `Analyzer` / `Interpreter` and do argument attribution on the shaded `groovyjarjarasm.asm.tree` with an explicit operand-stack / locals tracker (union at merge targets); the rest of the rule stands. (B) Declare `org.ow2.asm:asm-tree` + `org.ow2.asm:asm-analysis` ≥ 9.5 in `build.gradle`, import **unshaded** `org.objectweb.asm.*` for the tree / analysis half, add both jars to the script's `-cp`, and amend the "no new dependency" scope bullet (`:38`). (B) is a ruling item: design `:390` says "available transitively through Groovy; to be confirmed in the task" — this review confirms it is not.

### R2-N2: `SlotHub` has no source of `ShardServices` for a target slot with no bound `RequestHandler` — every migrated cross-shard site throws in the unbound spec family
**Severity:** Blocking
**Evidence:** The pinned API (`:806-810`) is `invoke(short slot, ShardFn<T> fn)`, `invokeAll(Collection<Short>, ShardFn<T>)`, `post(short, Consumer<ShardContext>, String)` — no fallback parameter. The only two factories (`:794-797`, `:818`) are `ShardContext.of(OneSlot)`, which "throws `OwnershipViolationException`" when the handler is null, and `of(OneSlot, ShardServices)`, "what `BaseCommand`'s wrappers use" (`:377`, `:901`). So the context `SlotHub` hands to a `ShardFn` can only come from `of(OneSlot)`. By the plan's own measurement the handler is null for essentially every command spec (`:307`, `:374`): `LocalPersistTest.groovy:28-43` calls only `initSlots`, and `LocalPersist.java:228-230` returns before `setRequestHandler`. Concrete break: `MGroupTest.groovy:146-163` — `addOneSlot(slot, eventloop)`, no handler, called from the spec thread; `mGroup.mget()` at `:159` takes the non-reactor branch today and returns a `MultiBulkReply`; after Task 7 `SlotHub.invoke` throws. The same holds for the C0 sites of Tasks 4-6 (they use only `ctx.slot()` but still need a context), for Task 10 (`LGroupTest.test load rdb` is unbound, and `:1293` deletes the `lGroup` / `hGroup` the listener could snapshot from), and for `SocketInspector:1087` and `DictMap:193`, which have no `BaseCommand` at all. Null services are no way out: `ShardStorage.getValueBytesByCv` needs `ctx.compressStats()` for a compressed value (`BaseCommand.java:974-975`). Checklist 11 (`:1516`) and D12's "keeps every existing spec green" (`:381`) therefore hold only for the `BaseCommand` wrappers, not for any of the 87 migrated sites. None of Task 2's 16 specs (`:758-773`) states what `invoke` does on an unbound slot.
**Required:** re-open D12 and pin it. (1) An explicit fallback channel on `SlotHub` — e.g. `invoke(short slot, ShardServices fallback, ShardFn<T> fn)` and likewise for `invokeAll` / `post` / `invokeFuture` / `invokeAllFuture` — with callers evaluating `servicesSnapshot()` **outside** the lambda (that read of `this` is not a capture). (2) What a C0 site and a caller without a `BaseCommand` pass: the listener snapshots `ShardServices` from `lGroup` at construction (the "may capture an immutable `ShardServices` snapshot" of `:68`); `SocketInspector` / `DictMap` / `BlockingList.removeEverywhere` need a stated answer. (3) A `SlotHubTest` method `test invoke on a slot with no bound handler uses the fallback services`. (4) Re-pin the call sketches of Tasks 4-11 accordingly.

### R2-N3: the per-file ratchet assertions of Tasks 4, 6, 7 and 8 cannot go green, and their red-state numbers are wrong
**Severity:** Blocking
**Evidence:**
- Task 4 (`:947-948`, `:967`) asserts `R2 == 0` for DGroup, FGroup, RGroup, ClusterxCommand and ManageCommand, and `R1 == 0` for RGroup. At Task 4's green step those files still hold `DGroup:313`; `FGroup:123, 177`; `RGroup:432, 819, 833, 846, 1020, 1034, 1057` (7 `R1`); `ClusterxCommand:585, 698, 1412, 1489`; `ManageCommand:610, 690, 1078`. Only IGroup and InfoCommand reach zero. The red-state `R2` for the seven files is 25.
- Task 6 (`:1039`, `:1064`) asserts `R2 == 0` for eight files; after Task 6 BGroup / BlockingList / BlockingZSet still hold 9 / 2 / 1 sites (`BGroup:724, 755, 1412, 1492, 1699, 1758, 2097, 2126, 2232`; `BlockingList:477, 523`; `BlockingZSet:384`). The red-state count for those eight files is 23, not 11 (`:1045`).
- Task 7 (`:1098`, `:1121`) asserts `R1 == 0` and `R2 == 0` for seven files; at green BGroup (8), MGroup (4), PGroup (1), SGroup (5) and ZGroup (3) still carry 21 sites, all `R1`. The red-state count is 34, not "those 13 plus the 3 already migrated in Task 6, i.e. `R2 == 16`" (`:1104`) — a migrated site is not counted by `R2`.
- Task 8 (`:1160`, `:1184`) asserts zeros for nine files; BGroup keeps 7 (`:1412, 1492, 1699, 1758, 2097, 2126, 2232`) and RGroup its six chain sites (`R1` 6, `R2` 6). The red-state count for the nine files is 33, not 20 (`:1166`).
- Task 1's `test baseline r1 count for java sources` and `test baseline r2 count for java sources` (`:704-705`) assert 62 / 87; the whole spec class is in every green set (`:965`, `:1062`, `:1119`, ...), and no task after Task 1 says to lower them.
**Required:** assert per file the **residual** count the task leaves (Task 4: the `doSthInSlots` count only), state the correct red-state numbers (25 / 23 / 34 / 33), and add "lower the two Task 1 baseline specs" to Step 1 of Tasks 4-11 — or write those two specs as upper-bound ratchets in Task 1.

### R2-N4: Task 12 deletes the helpers but not the fixtures Task 1 creates to call them
**Severity:** Blocking
**Evidence:** Task 1 creates `src/test/java/io/velo/SlotHubCaptureFixture.java` — "a `BaseCommand` subclass whose methods hand off through `OneSlot.asyncCall` / `asyncRun` / `asyncExecute` / `LocalPersist.doSthInSlots`" (`:689`, `:706`) — and `src/test/groovy/io/velo/SlotHubCaptureGroovyFixture.groovy` (`:690`). Task 12's Files and `git add` (`:1368-1372`, `:1398`) list neither. Once `:1381` deletes the methods, `:compileTestJava` fails on the Java fixture; the Groovy fixture still compiles (dynamic) but its scanned text remains, so the Step 1 and Step 4 `rg` over `src/test dyn/test` (`:1377`, `:1391`) returns the fixtures and "no output" (`:1394`) is unreachable. Six of the ratchet's eleven specs read the Java fixture (`:695-700`).
**Required:** Task 12 must re-target the Java fixture at `SlotHub.invoke` / `post` (the `R1` helper set already carries those names from Task 1, `:656`), delete or exempt the Groovy fixture text, restate the six fixture specs' `Expected:` where the shape changes, add both files to Files and `git add`, and exclude the fixture path from the Step 1 / Step 4 grep or state the expected hits.

### R2-N5: Task 8's `BlockingZSet.completeIfZSetNotEmpty(ShardContext, ...)` needs a `BGroup` overload the plan schedules in Task 9
**Severity:** Blocking
**Evidence:** `BlockingZSet.java:399-403` — the method only delegates: `return BGroup.completeIfZSetNotEmpty(slotWithKeyHash, keyBytes, baseCommand, dictMap, one);`. Task 8 adds the `ShardContext` overload and keeps `:384` calling it (`:1147`, `:1232`), but the only `BGroup` signature takes a `BaseCommand` (`BGroup.java:2251-2253`), and `BGroup:2251` is in **Task 9's** Files ("gain `ShardContext` overloads", `:1213`). Same defect class as Round 1's B-N8, one level down.
**Required:** move the `ShardContext` overload of `BGroup:2251` into Task 8 (it needs only `ZGroup.getRedisZSet(s, ctx)` from Task 7 and `ZGroup.saveRedisZSet(rz, s, ctx, dictMap)` from Task 8) and name it in Checklist 12.

### R2-N6: Task 3's pinned extraction is not behaviour-preserving — the `set` byPass branch, the `getValueBytesByCv` signature and the "four instance helpers"
**Severity:** Blocking
**Evidence:** (a) `BaseCommand.java:1187-1364`: with `byPassGetSet != null` today `set` still runs the whole body — `workerHandlerForSlot` returns null, numeric-looking values go through `setNumber` (`:1250-1271`) and are stored as `SP_TYPE_NUM_*`, long values are compressed with stats (`:1292-1310`), and only `putToOneSlot` (`:1379-1381`) diverts to `byPassGetSet.put`. The wrapper at plan `:895-903` short-circuits to `putToOneSlot(..., toCv(valueBytes, slotWithKeyHash, spType, expireAt), ...)`: `toCv` does not exist (`rg -n 'toCv\(' src/main` → no hit), and the branch would store every value as a raw string-typed cv. (b) `getValueBytesByCv` reads `byPassGetSet` at `BaseCommand.java:978` and `:984` to skip `monitorBigKeyByValueLength`; its pinned signature (`:882`) has no `bypass` parameter although Checklist 7 (`:1512`) lists it. (c) `:891` moves `putToOneSlot`, `setNumber`, `handleTrainSampleResult` and `loadBigStringBody` "into `ShardStorage` as private statics": `setNumber` is `public` with 21 external callers (`DGroup` 3, `BaseCommandTest` 16, `DGroupTest` 2) and recurses into `set(...)` (`BaseCommand.java:1048-1098`); `loadBigStringBody` is `public` (`:872`, called from `BaseCommandTest.groovy:361`); `handleTrainSampleResult` is `@VisibleForTesting` (`:1460-1463`, called from `BaseCommandTest.groovy:1133, 1137`).
**Required:** (a) Do not short-circuit `set`. Keep the body whole in `ShardStorage.set` and make the wrapper's byPass path obtain a context without touching `localPersist.oneSlot(...)`; add a `ShardStorageTest` method `test set with by pass get set stores a number as a number`. (b) Add `@Nullable ByPassGetSet bypass` to `getValueBytesByCv`. (c) Say "copied": `BaseCommand` keeps `setNumber` / `loadBigStringBody` / `handleTrainSampleResult` as wrappers, and `setNumber` stays on `BaseCommand` (it delegates through `set`).

### R2-N7: Task 6 turns two `asyncRun` sites into the inline-rethrowing `post` — the opposite of their current failure semantics
**Severity:** Medium
**Evidence:** `OneSlot.java:676-683` — inline `asyncRun` returns `Promise.ofException(e)` and never throws; `post` rethrows (`:816`). `DictMap.java:186-198`: "A binlog failure here is a REPLICATION event ..., NOT a put failure ... **do not rethrow** ... Use a non-blocking asyncRun per slot so we never hold the DictMap monitor across a cross-eventloop wait" — `oneSlot.asyncRun(...).whenException(log.error(...))` under the `DictMap` monitor (`storeDict`, `DictMap.java:159`, is reached only from the `synchronized` `putDict` `:105` and `putDictIfNotExist` `:142`), looping over every initialized slot. Plan `:1053` replaces it with `SlotHub.post(...)`: for the slots the calling worker owns, a failing `appendBinlogRecord` would now propagate out of the monitor and abort the remaining slots' broadcast, and the log loses `keyPrefixOrSuffix` and the dict seq. `SocketInspector.java:1087` is `asyncRun` as well (plan `:1058`). D8(a) is scoped to the 20 `asyncExecute` sites (`:335`), so neither conversion is covered by its ruling. The prose "six pure-cleanup sites become `post`; the other five become `invoke`" (`:1047`) does not match its own bullets, which are 8 `post` and 3 `invoke`.
**Required:** map `asyncRun` to `invoke` plus `.whenException(...)` (the `asyncRun`-shaped primitive per D11) at `DictMap:193` and `SocketInspector:1087`; restate Step 3 as six `post` (the `asyncExecute` sites) and five `invoke`.

### R2-N8: `byPassGetSet` is private with only a setter — the migrated lambdas cannot pass it to `ShardStorage`
**Severity:** Medium
**Evidence:** `BaseCommand.java:752-757` — `private ByPassGetSet byPassGetSet;` plus a `@TestOnly` setter; `rg -n 'getByPassGetSet' src/main` → no hit. The pinned signatures take `@Nullable ByPassGetSet bypass` (`:881-889`), and Tasks 7-9 pass `byPassGetSet` from command-group lambdas (`:1110`, `:1171-1176`). A class in `io.velo.command` cannot read that field. Passing `null` instead breaks the byPass cross-slot specs — `MGroupTest.groovy:153-185` runs on a handler-less slot with `InMemoryGetSet` and expects a `BulkReply` at `:183`. No task's Files contain `BaseCommand.java:752-757`.
**Required:** Task 3 adds an accessor (for example `@TestOnly public ByPassGetSet getByPassGetSet()`), lists those lines in Files, and Tasks 7-9 say "hoist `socket`, `isXGroup`, `bigStringNoMemoryCopy` and the bypass into final locals **before** every hand-off" — only `MGroup:311` says so today (`:1110`).

### R2-N9: the client `socket` has no path into the `save*` `ShardContext` overloads — cross-slot writes stop updating the per-slot LSN table that `WAIT` reads
**Severity:** Medium
**Evidence:** Today every cross-slot write through a `save*` helper reaches `baseCommand.set(...)`, then `updateLastSetLsnIfPresent` (`BaseCommand.java:1392-1397`) and `SocketInspector.updateLastSetLsn` → `VeloUserDataInSocket.recordLastLsn` (`:87-88`), which `WAIT` iterates (`WGroup.java:96-106`). `ShardContext` has no socket component (`:793`), and the call sketches have no socket argument: `LGroup.saveRedisList(dstRl, dstSlotWithKeyHash, ctx)`, `SGroup.saveRedisSet(rhkToSave, dstSlotWithKeyHash, ctx)` (`:1176`), `ZGroup.saveRedisZSet(rz, dstSlotWithKeyHash, ctx)` (`:1177`), `HGroup.saveRedisHH(ctx, rhh, slotWithKeyHash)` and `saveRedisHashKeys(ctx, rhk, key)` (`:1288`, `:1290`). The listener's `ShardStorage.set(ctx, ..., null, false, null, null)` (`:1286`, `:1289`) passes `socket = null` where today it is the `LOAD` client's socket, and `updateLastSetLsn(null, ...)` returns silently (`SocketInspector.java:89-91`). Checklist 7's "keeps calling `SocketInspector.updateLastSetLsn`" holds only for the `BaseCommand` wrappers.
**Required:** give the `save*` `ShardContext` overloads an explicit `@Nullable ITcpSocket socket` (plus `big` / `bypass` where the body needs them), hoist `this.socket` before each hand-off, let the listener snapshot `lGroup.getSocket()` (`BaseCommand.java:118`) at construction, and add an assertion that a cross-slot store records the destination slot's LSN.

### R2-N10: two holes in the restated `R1` — `invokeAll`'s lambda is exempt by position, and the type allowlist cannot apply to javac field reads
**Severity:** Medium
**Evidence:** (a) Rule 2 (`:657`): "For `doSthInSlots` and `invokeAll`, argument position 1 (the aggregator / result mapper) is exempt". Positions are 0-based (`asyncCall` checks position 0). The pinned `invokeAll(Collection<Short> slots, ShardFn<T> fn)` (`:807`) has **no aggregator argument** — position 1 is the `ShardFn` itself. So `R1` never inspects any `invokeAll` or `invokeAllFuture` lambda: the 8 migrated `doSthInSlots` sites plus `cleanUpAsync`, and Task 4's `test ingest and random key lambdas no longer capture a base command` (`:948`) goes green even if the lambdas still capture `this`. Checklist 4 (`:1509`) codifies the hole. (b) D9 (`:352`) and Rule 3 (`:660`) allow captured types `{DictMap, LocalPersist, Logger, ShardServices}`. javac never emits a field value as a captured argument: a lambda reading `this.dictMap` captures `this` and is flagged by clause 1 whatever the allowlist says (Round 1's own `javap` evidence — `lambda$popOtherKeyAsync$9` is an instance method); `log` is static and never captured; `dictMap` and `localPersist` are `protected final` singletons (`BaseCommand.java:232, 596`). The allowlist only ever applies to a hoisted local. Task 10's sketches (`:1287`, `:1291-1292`: `..., ctx, dictMap)` reads the listener's `dictMap` field) are clean only because `:1293` deletes `lGroup` / `hGroup`.
**Required:** restate Rule 2 — only `doSthInSlots` position 1 is exempt; `invokeAll` and `invokeAllFuture` position 1 is checked — and add a fixture shape "capturing lambda passed to `invokeAll` is rejected". Reword D9: the type allowlist applies to captured **locals** only, a field read is always a `this` capture, and Task 10 must hoist the `dictMap` (or use `DictMap.getInstance()`) inside its lambdas.

### R2-N11: Task 4 drops `doSthInSlots`' aggregator plumbing and prescribes an in-memory precompute for `INGEST`
**Severity:** Medium
**Evidence:** `LocalPersist.java:291-317` — `doSthInSlots` returns an `AsyncReply`, applies the aggregator inside `Promises.all(...).whenComplete`, and owns the error path (`log.error` + `completeExceptionally(Utils.wrapException("do sth in slots", e))`). The pinned `invokeAll` returns `Promise<List<T>>` (`:807`), so all 8 sites (`DGroup:354` returns the `AsyncReply`; `FGroup:228` keeps it as `slotsFlushed`; `IGroup:358, 575`; `RGroup:302`; `ClusterxCommand:1024`; `ManageCommand:1131`; `InfoCommand:371`) must each rebuild the `AsyncReply`, the result list and the error path. "with the **aggregator unchanged** (it keeps running on the caller reactor and stays `R1`-exempt by position)" (`:956`) describes none of that. `IGroup.java:362-366, 421-450, 478-493`: the per-slot lambda streams every row of every file and filters by slot, so "the `SlotWithKeyHash` for each key is **precomputed before the fan-out**" (`:959`) means parsing the whole ingest twice or materialising it.
**Required:** either add an aggregator overload to `SlotHub` (keeping `LocalPersist.java:299-316` in one place) or spell out the per-site `AsyncReply` and error path; for `IGroup`, prescribe `final short slotNumberFinal = slotNumber;` plus the static `BaseCommand.slot(key, slotNumberFinal)` (`BaseCommand.java:710, 721`) inside the lambda.

### R2-N12: Task 13's "bootstrap swap" suites bind all-null `RequestHandler`s, so `assertEverySlotBound()` fails there
**Severity:** Medium
**Evidence:** All seven sites pass an all-null handler array or `null`: `RGroupTest.groovy:318-319`, `:441`, `:1145`, `BGroupTest.groovy:1725`, `:2172`, `:3013` pass `new ...RequestHandler[2]` with every element null, and `LGroupTest.groovy:1298` passes `null`, so `OneSlot.getRequestHandler()` is null on every slot. `:625` says so ("none binds a real `RequestHandler`"), but `:1421` has those three suites "reuse the existing worker setup and only add the harness invariant", and `:293` calls them "already bind two real loops". The harness's own setup (`MultiWorkerTestHarness.groovy:82-92, 105`) is the shape that satisfies the new assertion.
**Required:** state that those 7 sites get real `RequestHandler` objects inside Task 13 (or that the new method in those suites builds a harness like the other 21), and correct `:293` "21 suites" to 24.

### R2-N13: the global `R1` sequence is off by the three sites Task 4 already removes
**Severity:** Medium
**Evidence:** Task 4 ends at `R1 == 59 + <groovy>` (`:976`). Task 6 then says "unchanged at `62 + <groovy>`" (`:1074`), Task 7 "`49`" (`:1132`), Task 8 "`29`" (`:1199`), Task 9 "`13`" (`:1257`), Task 10 "`3`" (`:1308`) — each 3 too high — and Task 11 says "`R1 == 0`" (`:1354`) although no Java site is left to remove those 3. Correct: 59 / 59 / 46 / 26 / 10 / `<groovy>` / 0. `R2` (79 / 78 / 67 / 54 / 34 / 18 / 8 / 1 / 0), the 87 baseline and the 88 total are consistent. Checklist 13 makes these numbers normative.
**Required:** correct the five Step 5 `R1` numbers.

### R2-N14: stale or wrong statements that survived or were added in revision 1
**Severity:** Low
**Evidence:** (a) `:46` cites `OneSlot.java:675-756` for "`owner()` / `setOwner`" — those lines are the async helpers; `setOwner` / `owner()` are at `:2165` / `:2172`, `checkOwner` at `:1599-1605`. (b) Task 9 Step 4 (`:1240`): `BGroupTest.test blpop` is `:1292` (not 1291), `test blmpop` `:1845` (1843), `test bzmpop` `:2727` (2724); `RGroupTest.test rpoplpush` `:989` (986), `test move block` `:1468` (1464). (c) Task 12 (`:1371`) still lists `DGroup.java:500` among the "`BaseCommand`-taking overloads". (d) Task 11 (`:1322`, `:1338`): "`mutateMetadata` becomes `private static`" — it is a local `Closure<Reply>` (`ClusterxCommand.groovy:1368`) called only inside `.whenComplete` (`:1408`, `:1474`), never inside a helper argument; no conversion is needed. (e) `getCv`'s pinned signature (`:881`) carries `@Nullable ITcpSocket socket`, which its body never reads (`BaseCommand.java:833-863`). (f) Task 6's "six ... `post` / the other five `invoke`" versus 8 / 3 bullets (`:1047-1058`).
**Required:** correct them.

### R2-N15: `RGroupMoveChainThreadTest` is asked to assert which reactor `reactor.delay` was armed on, with no stated way to observe it
**Severity:** Low
**Evidence:** `RGroup.java:959-967` — `Reactor.getCurrentReactor().delay(timeoutMillis, ...)`; nothing records the reactor. `addBlockingListPromiseByKey` (`:955`) registers into a worker-resolved `Inner`, which is observable from `harness.runOnWorker(i) { BlockingList.getInnerOrNull() ... }` (`MultiWorkerTestHarness.groovy:131-149`).
**Required:** state the two concrete assertions: the waiter is present in the src worker's `Inner` and absent in the dst worker's; the timeout completes on the src worker's thread id.

### R2-N16: the Groovy `R1` baseline is almost certainly 0, so Task 11's `R1` half has no red; the AST rule does not say how names are resolved
**Severity:** Low
**Evidence:** the plan's own reading (`:635`) — every name in the `setslot()` closures is a local — plus `ManageCommand.groovy:610-612, 690-693, 1078` (locals, `log`, `LocalPersist.instance`). So `test cluster set slot closures capture no enclosing member` (`:1327`) passes before and after Task 11; the red is the `R2` assertion only. Separately, a parsed `SourceUnit` AST is unresolved: `VariableExpression.getAccessedVariable()` is null, so "resolving to a `FieldNode` or `MethodNode` of the enclosing `ClassNode`" (`:673`) needs either a `ResolveVisitor` pass or the local-scope tracking `TestFieldAccessCheck` already does (`TestFieldAccessCheck.java:1820-1825`).
**Required:** say that Task 11's red is the `R2` assertion and that the Groovy `R1` rule is exercised only by the fixture; name the resolution mechanism in Task 1 Step 3.

## Blind-spot sweep

Swept: every inventory row against the source (86 of 86); the four helpers across the whole repo (no call outside `src/main`, `dyn/src`, `src/test`, `dyn/test`); `.submit(`, `.execute(`, `Promise.ofFuture`, `*Async(`, `new Thread(`, `.delay(` in `src/main/java/io/velo/command`, `src/main/java/io/velo/repl`, `src/main/groovy` and `dyn/src`; cross-group command instances; specs that bind a `RequestHandler`; the origin of the unshaded ASM jars.

- **Not covered, new:** `CGroup.java:558` — `CLIENT KILL` does `s.getReactor().submit(() -> s.close() ...)`, a slot-worker to socket-reactor hand-off whose lambda captures only locals. It is neither in the inventory nor in "Out of scope (explicit)". Add it to the out-of-scope list.
- **Same-thread timers, for completeness:** `WGroup.java:193`, `XGroup.java:230` (`loop.delay`), six `reactor.delay` sites in `BGroup` (`:1349-2055`), `RGroup.java:960` — not hand-offs.
- **Cross-group command instances are not captures:** `RGroup:242-272, 633`, `IGroup:140-190`, `HGroup:1599`, `BGroup:377, 400`, `LGroup:565`, `PGroup:314` build and use the copy on the calling thread (for example `IGroup.java:140-144`). `from(...)` stays legitimate under D7(b).
- **Specs that bind real handlers:** `PGroupTest.groovy:631-634`, `BaseCommandTest.groovy:1403-1411`, `OneSlotTest.groovy:95`, `RequestHandlerTest.groovy:903` — the few places where `ShardContext.of(OneSlot)` works today; everything else depends on R2-N2.
- **`BaseCommand.getCvSpTypeOnly` (`:899-932`)** also branches on `byPassGetSet` / `isXGroup` but reads no worker-owned service; leaving it out of `ShardStorage` is right — say so.
- **`build/libs/lib` ASM jars** come from `copyDependencies` (`build.gradle:264-266`), not from Groovy. Under R2-N1 option (B) a direct `org.ow2.asm` dependency would be shipped by `jar` too.
- **Swept and clean:** `src/jmh` (no helper call; the three benchmark lines in the out-of-scope list use `eventloop.submit`), `dyn/ctrl`, `segment_common`, `segmentweb`.

## Verdict

not safe to execute

Blocking set: R2-N1, R2-N2, R2-N3, R2-N4, R2-N5, R2-N6. Open before execution regardless of the next revision: the human rulings on D4 (R2-N1 option B), D6, D7, D8, D11, and a re-decided D12 (R2-N2).

---

## Revision 2 — Response to Round 2 (AI agent 1, 2026-12-04)

Every finding below was re-verified against the code at `3b918f16` before being folded in. This revision rewrites the Tech Stack, the `R1` rule, D4, D8, D9, D11, D12, and Tasks 1-14; the two review sections above are untouched.

| Finding | Resolution | Where |
|---|---|---|
| **R2-N1** (Blocking) | **Option (A) chosen and pinned.** `R1` step 1 no longer uses `tree.analysis.Analyzer` / `Interpreter`; attribution is hand-rolled on the shaded `groovyjarjarasm.asm.tree` with an explicit operand-stack + locals tracker that unions at jump-target labels. Every false claim removed: Tech Stack, the new "ASM availability, measured" note, Current Code Findings, Task 1's title / Step 3 / script description, and Checklist 15. Option (B) is recorded in D4 as the alternative needing a ruling, with its `copyDependencies` consequence | Tech Stack + ASM note; D4; TDD strategy §`R1` step 1 and step 6; Task 1 title / Step 3; Checklist 15 |
| **R2-N2** (Blocking) | D12 re-decided: **every `SlotHub` entry point takes an explicit `ShardServices fallback`** (`invoke(slot, fallback, fn)`, `invokeAll(slots, fallback, fn)`, `post(slot, fallback, fn, what)`, and both `*Future` variants); `ShardServices.unbound()` added for callers that touch only `ctx.slot()`; `ShardContext.of(@Nullable OneSlot, ShardServices)` accepts a null slot; the listener snapshots `lGroup.servicesSnapshot()` + `lGroup.getSocket()` at construction. New `SlotHubTest` method `test invoke on a slot with no bound handler uses the fallback services`. Tasks 4-11 call sketches re-pinned | D12; Task 2 Step 1 / Step 3; Tasks 4-11; Checklist 11 |
| **R2-N3** (Blocking) | Tasks 4, 6, 7, 8 now assert **residual** per-file counts, not zeros; red-state numbers corrected to **25 / 23 / 34 / 33**; a `test task N lowers the java baselines` step added to Step 1 of Tasks 4-11, walking the two Task 1 baseline specs 62/87 → 59/79 → 59/67 → 46/54 → 26/34 → 10/18 → 0/8 → 0/1 → 0/0 | Tasks 4-11 Step 1 / Step 2 / Step 4; Checklist 13 |
| **R2-N4** (Blocking) | Task 12 now lists both fixtures in Files and `git add`, re-targets `SlotHubCaptureFixture.java` and `SlotHubCaptureGroovyFixture.groovy` at `SlotHub.invoke` / `SlotHub.post`, and restates the six fixture specs' `Expected:` | Task 12 Files / Step 1 / Step 2 / Step 5 |
| **R2-N5** (Blocking) | `BGroup.java:2251`'s `completeIfZSetNotEmpty(ShardContext, ...)` overload moved from Task 9 into **Task 8** (it needs only Task 7's `ZGroup.getRedisZSet(s, ctx)` and Task 8's `saveRedisZSet`), and is named in Checklist 12 | Task 8 Files / Step 3; Task 9 Files; Checklist 12 |
| **R2-N6** (Blocking) | (a) **No short-circuit**: `ShardStorage.set` keeps the whole body, the wrapper builds its context without touching `localPersist.oneSlot(...)`, the non-existent `toCv` call is gone, and a new `test set with by pass get set stores a number as a number` guards it. (b) `getValueBytesByCv` gains `@Nullable ByPassGetSet bypass` + a new guard spec. (c) "moved" → **"copied"**: `setNumber` / `loadBigStringBody` / `handleTrainSampleResult` stay on `BaseCommand` as wrappers | Task 3 Files / Step 1 / Step 3; Checklist 6, 7 |
| **R2-N7** (Medium) | `DictMap:193` and `SocketInspector:1087` map to `invoke` + `.whenException(...)` (the `asyncRun`-shaped primitive), not to the inline-rethrowing `post`; Task 6 Step 3 restated as **six `post` / five `invoke`**; D8 gained a scope note saying it governs only the 20 `asyncExecute` sites | D8 scope note; Task 2 Step 3; Task 6 Step 3 |
| **R2-N8** (Medium) | Task 3 adds `@TestOnly public ByPassGetSet getByPassGetSet()` at `BaseCommand.java:752-757`; Tasks 7-9 hoist `socketFinal` / `isXGroupFinal` / `bigFinal` / `bypassFinal` before every hand-off | Task 3 Files / Step 1; Tasks 7-9 Step 3 |
| **R2-N9** (Medium) | Every `save*` `ShardContext` overload takes an explicit `@Nullable ITcpSocket socket`; `this.socket` is hoisted before each hand-off; the listener snapshots `lGroup.getSocket()`; a new `CrossSlotLsnTest` asserts the destination slot's LSN advances | Tasks 8-10; Checklist 17 |
| **R2-N10** (Medium) | (a) Only `doSthInSlots` position 1 is exempt — `invokeAll` / `invokeAllFuture` position 1 is **checked**, with a new fixture shape "capturing lambda passed to `invokeAll` is rejected". (b) D9 reworded: the type allowlist applies to captured **locals** only, a field read is always a `this` capture, and Task 10 hoists `DictMap.getInstance()` instead of reading its `dictMap` field | TDD strategy §`R1` steps 2-3; D9; Task 1 Step 1; Task 10 Step 3 |
| **R2-N11** (Medium) | Task 4 Step 3 now spells out the per-site `AsyncReply` + aggregator + error-path rebuild, and replaces the in-memory `INGEST` precompute with `final short slotNumberFinal` + the static `BaseCommand.slot(keyBytes, slotNumberFinal)` (`BaseCommand.java:721`) | Task 4 Step 3 |
| **R2-N12** (Medium) | Task 13 Step 3 states that the 7 all-null-`RequestHandler[]` sites get **real** handlers inside Task 13; D3's "21 suites" corrected to **24** | D3; Task 13 Step 3 |
| **R2-N13** (Medium) | The five Step 5 global `R1` numbers corrected to **59 / 59 / 46 / 26 / 10 / `<groovy>` / 0** | Tasks 6-11 Step 5 |
| **R2-N14** (Low) | (a) `OneSlot` ownership anchors → `:1599-1605`, `:2165`, `:2172`, `:664-667`. (b) `BGroupTest` / `RGroupTest` method anchors → `:1292`, `:1845`, `:2727`, `:989`, `:1468`. (c) `DGroup.java:500` removed from Task 12's "`BaseCommand`-taking overloads" list. (d) `mutateMetadata` conversion withdrawn (it is a local `Closure<Reply>` at `:1368`). (e) `getCv`'s `socket` parameter removed. (f) Task 6's `post` / `invoke` counts corrected | "Already landed"; Task 3 signature table; Task 6 Step 3; Task 9 Step 4; Task 11; Task 12 |
| **R2-N15** (Low) | `RGroupMoveChainThreadTest` now states the **two concrete observables**: the waiter present in the src `Inner` and absent from the dst `Inner` (via `harness.runOnWorker`), and the timeout continuation running on the src owner's thread id | Task 9 Step 1 |
| **R2-N16** (Low) | Task 11's red is stated as the **`R2` assertion only** (the Groovy `R1` baseline is almost certainly 0 and passes before and after); the AST rule now names its resolution mechanism — a `ResolveVisitor` pass plus the local-scope tracking `TestFieldAccessCheck.java:1818-1825` already does | TDD strategy §Groovy; Task 1 Step 3; Task 11 Step 1 / Step 2 / Step 4 |
| Blind spot | `CGroup.java:558` (`CLIENT KILL`'s `s.getReactor().submit(...)`) added to "Out of scope (explicit)", together with the same-thread timers `WGroup.java:193`, `XGroup.java:230`, the six `BGroup` `reactor.delay` sites and `RGroup.java:960` | "Out of scope (explicit)"; Checklist 10 |

### Round 1 partials closed in this revision

| Round 1 finding | Status after Revision 2 | Where |
|---|---|---|
| **A-N2** (Blocking) | **Closed** — the `set` wrapper no longer short-circuits and no longer calls the non-existent `toCv`; the byPass path builds its context without `localPersist.oneSlot(...)` | Task 3 Step 3; Checklist 6 |
| **A-N4** (Blocking) | **Closed** — Task 12 lists the test-tree call sites **and** both fixtures, and re-targets the fixtures | Task 12 Files / Step 2 / Step 5 |
| **A-N12** (Medium) | **Closed** — `DGroup.java:500` removed from Task 12's overload list; Task 8 keeps the `static` conversion | Task 8 Files; Task 12 Files |
| **A-N14** (Medium) | **Closed** — `getValueBytesByCv` gains `bypass`, `getCv` drops `socket`, and the "four instance helpers" claim is replaced by the copied / wrapper split | Task 3 signature table + Step 3 |
| **B-N6** (Blocking) | **Closed** — D12 re-decided with the `ShardServices fallback` channel on every `SlotHub` entry point plus `ShardServices.unbound()` | D12; Task 2 Step 3 |
| **B-N7** (Blocking) | **Closed** — the nine signatures are pinned including `socket` / `bypass` / `isXGroup`, and every `save*` overload carries `socket` | Task 3 signature table; Tasks 8-10 |
| **B-N8** (Blocking) | **Closed** — the `BlockingZSet` overloads **and** the `BGroup:2251` overload they delegate to are both in Task 8 | Task 8 Files / Step 3; Checklist 12 |

### Verification of this revision's own numbers

All re-run at `3b918f16`, read-only, no Gradle:

```text
$ wc -l docs/plans/2026-12-04-thread-ownership-phase2-plan.md                                  # before this revision: 1868
$ rg -n '^# Plan Review|^## Verdict|^## Revision|^Status:' docs/plans/2026-12-04-thread-ownership-phase2-plan.md
4:Status: ...   1526:# Plan Review — Round 1   1669:## Verdict   1675:## Revision 1 ...
1706:# Plan Review — Round 2   1858:## Verdict
$ rg -n '\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*\(' src/main dyn/src | wc -l          # 93
$ rg -n '\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*\(' src/main dyn/src \
      --glob '!**/persist/index/**' | wc -l                                                      # 91 = 4 declarations + 87
$ unzip -l build/libs/lib/groovy-5.1.3.jar | rg -c 'groovyjarjarasm/asm/tree/analysis/'           # 0
$ unzip -l build/libs/lib/groovy-5.1.3.jar | rg -c 'groovyjarjarasm/asm/tree/'                    # 39
$ rg -n 'byPassGetSet;|setByPassGetSet|getByPassGetSet' src/main/java/io/velo/BaseCommand.java
752:    private ByPassGetSet byPassGetSet;      756:    public void setByPassGetSet(...)     # no getter
$ rg -n 'setNumber\(|loadBigStringBody\(|handleTrainSampleResult\(' src/main/java/io/velo/BaseCommand.java
872: public void loadBigStringBody(...)   1034/1043: public void setNumber(...)   1460-1461: @VisibleForTesting void handleTrainSampleResult(...)
$ rg -n 'public ITcpSocket getSocket\(' src/main/java/io/velo/BaseCommand.java                    # 118
$ rg -n 'static.*SlotWithKeyHash slot\(' src/main/java/io/velo/BaseCommand.java                  # 673 private, 710 public, 721 public
$ rg -n 'getCvSpTypeOnly' src/main/java/io/velo/BaseCommand.java                                 # 899
$ rg -n 'public void setOwner|owner\(\)' src/main/java/io/velo/persist/OneSlot.java              # 2165 / 2172
$ rg -n 'mutateMetadata' dyn/src/io/velo/command/ClusterxCommand.groovy                          # 1368 Closure, 1408, 1474
$ rg -n 'recordLastLsn' src/main/java/io/velo/VeloUserDataInSocket.java                         # 87
$ rg -n "def 'test blpop'|def 'test blmpop'|def 'test bzmpop'" src/test/groovy/io/velo/command/BGroupTest.groovy   # 1292 / 1845 / 2727
$ rg -n "def 'test rpoplpush'|def 'test move block'" src/test/groovy/io/velo/command/RGroupTest.groovy           # 989 / 1468
$ sed -n '552,566p' src/main/java/io/velo/command/CGroup.java                                    # s.getReactor().submit at :558
```

The `R2` chain is 87 → 79 (Task 4, −8) → 78 (Task 5, −1) → 67 (Task 6, −11) → 54 (Task 7, −13) → 34 (Task 8, −20) → 18 (Task 9, −16) → 8 (Task 10, −10) → 1 (Task 11, −7) → 0 (Task 12, −1), matching the batch table's per-task site counts. The `R1` chain is 62 → 59 (Task 4, −3) → 59 (Task 5) → 59 (Task 6) → 46 (Task 7, −13) → 26 (Task 8, −20) → 10 (Task 9, −16) → 0 (Task 10, −10) → 0 (Task 11) → 0 (Task 12). Both chains sum to their baselines and both match Round 2's independently re-counted values (R2-N13 confirmed `R2` as 79 / 78 / 67 / 54 / 34 / 18 / 8 / 1 / 0 and `R1` as 59 / 59 / 46 / 26 / 10 / `<groovy>` / 0).

### What this revision does not do

- It does **not** resolve D1-D12. D4 (ASM option A vs B), D6, D7, D8, D11 and the re-decided D12 all still need a human ruling; D1-D3 may proceed on the stated assumptions.
- It does not touch the design doc; the D7 scope reduction and the D8 / D11 / D12 deviations are recorded here for a ruling.
- It does not verify anything that needs a build: the class-file major-65 claim, the `tree/analysis` absence, and the `javap` `Handle` shapes are Round 2's measurements plus the two `unzip -l` counts re-run above. The claim that the hand-rolled `tree` attribution can decide `RGroup:301` (indy stored by `astore_2`, loaded later) and `BlockingList:477` (two indy sites before one `asyncExecute`) is **unverified** — it is the main residual risk in Task 1 and must be proven by the fixture before any migration task runs.
- It does not re-derive the 62 Java `R1` baseline against the corrected rule; Task 1 Step 5 requires the tool to reconcile its measurement with the inventory table before Task 4 runs.

---

# Plan Review — Round 3

Date: 2026-12-04

Reviewer: AI agent 2 (GLM 5.4)

Plan under review: docs/plans/2026-12-04-thread-ownership-phase2-plan.md (revision 2)

Method: independent Stage 0 at `3b918f16`. Read: the approved design (all 513 lines), the Phase 1 plan's validation status (`:3623-4023`), `doc/design/11_multithreading_design.md:105-313`, `AGENTS.md`, `SKILL.md` and the review template, the whole plan (1999 lines, Revision 2 line-by-line against the code), `OneSlot.java:643-760, 1592-1608, 2155-2180`, `LocalPersist.java:118-147, 227-239, 291-318, 652-670, 866-894`, `BaseCommand.java:26, 116-120, 313-330, 750-758, 815-1090, 1187-1398`, `ShardOwner.java:15-102`, `RequestHandler.java:60-172`, `BlockingList.java:214-420, 470-480`, `BlockingZSet.java:361-402, 438`, `RGroup.java:600-656, 765-800, 940-1111`, `BGroup.java:1493-1538, 2157-2294`, `DGroup.java:498-584`, `ZGroup.java:725-750`, `IGroup.java:356-452, 585-589`, `DictMap.java:184-199`, `SocketInspector.java:87-100, 1032-1042, 1085-1090`, `CGroup.java:552-566`, `MGroupTest.groovy:118-190`, `SGroupTest.groovy:1716-1760`, `RGroupTest.groovy:306-324, 1468-1530`, `LGroupTest.groovy:1288-1302`, `MultiWorkerTestHarness.groovy` (all 189 lines), `OwnershipViolationTest.groovy:160-170`, `LocalPersistTest.groovy:20-60, 195-270`, `OneSlotTest.groovy` (helper lines), the hand-off regions of the three `dyn/src` commands, `build.gradle:42-64, 154-174, 264-266`, `scripts/test_field_access_check.sh:99`. Own sweeps: `rg` counts (93 / 91; 31-28-20-8 = 87 plus `IndexHandlerPool:134`) and a programmatic row-by-row comparison of the per-site inventory against `rg` (88 of 88 rows equal); **an independent re-derivation of the Java `R1` baseline from `javap -v -p`** — a throwaway linear operand-stack simulator over the 22 command-group classes plus `DictMap` / `SocketInspector` / `LocalPersist` (`/tmp/opencode/r3/r1.py`, no Gradle), with the three sites it could not attributed inspected by hand; `unzip -l` of `groovy-5.1.3.jar`; recomputation of both ratchet chains and the four red-state numbers; resolution of all `--tests` strings (86 unique, 45 classes); the 12 `initSlotRuntimeBindings` sites; `prepareLocalPersist` usage; Spock method counts for the 27 suites the plan sizes (26 match; `HGroupTest` differs — R3-N15). `build/classes` (02:15:16) post-dates the last `src/main` commit (`771ead63`, 02:11:52), so the class files reflect HEAD's `src/main`. **Static review only — no `./gradlew` run, no test executed, no file other than this plan modified; this section is the only change.**

## Resolved verification (round 2 findings)

| Finding | Resolved? | Evidence (revised plan location) |
|---|---|---|
| R2-N1 | Yes | `:17`, `:19`, `:302-313`, `:622`, `:677`, `:684`, `:739`, `:1574` — option (A) pinned; no `Analyzer` / `Interpreter` / `tree.analysis` claim survives in the body. Re-measured: 0 entries under `groovyjarjarasm/asm/tree/analysis/`, 39 under `tree/` (38 classes, including every node type rule 1 names). The hand-rolled walk is under-specified — R3-N8 |
| R2-N2 | Yes | `:390-401`, `:814`, `:833-849`, `:797`, `:1339`, Tasks 4-11 sketches. `MGroupTest.groovy:146-163` (byPass, handler-less, eventloop-backed) is decidable under (a). The bypass that same path depends on is missing from the helper overloads — R3-N2; the new spec's recipe NPEs — R3-N10 |
| R2-N3 | Yes | residual per-file counts `:991-992`, `:1084`, `:1146`, `:1209`; red-state numbers 25 / 23 / 34 / 33 (`:999`, `:1090`, `:1152`, `:1215`) — all four recomputed from the inventory and correct; both chains recomputed (`:1572`, `:1986`) and consistent |
| R2-N4 | Yes | `:1423`, `:1432`, `:1449` |
| R2-N5 | Yes | `BGroup:2251`'s `ShardContext` overload is in Task 8 (`:1195`, `:1219`), Checklist 12 (`:1571`) |
| R2-N6 | Yes | (a) `:933-947`, body order checked against `BaseCommand.java:1197-1244, 1305, 1333, 1360-1361, 1379-1381`; (b) `:918`; (c) `:931` — `setNumber`'s 21 external callers re-counted (DGroup 3, `BaseCommandTest` 16, `DGroupTest` 2) |
| R2-N7 | Yes | `:360`, `:846`, `:1098`, `:1103`; the six `post` / five `invoke` bullets (`:1093-1103`) match the inventory |
| R2-N8 | Yes | `:881`, `:902`, `:1004`, `:1158`, `:1217`; `rg -n 'getByPassGetSet' src/main` → no hit, confirmed |
| R2-N9 | **Partial** | the `save*` overloads and the listener carry `socket` (`:1200`, `:1204-1205`, `:1339`, Checklist 17), but the three `BGroup` wake-up helpers' `ShardContext` overloads are pinned without it (`:1219`, `:1283`, `:1285`) while `moveDstCallback` gets it (`:1284`) — R3-N2 |
| R2-N10 | **Partial** | (b) closed: `:366-370`, `:681`, `:1340`. (a) is re-opened by Revision 2's own fallback parameter — R3-N3 |
| R2-N11 | Yes | `:1001-1006` |
| R2-N12 | Yes | `:296`, `:1473` (scope concern — R3-N14) |
| R2-N13 | Yes | `:865`, `:1059`, `:1122`, `:1180`, `:1250`, `:1310`, `:1358`, `:1404` |
| R2-N14 | **Partial** | a, b, d, e, f closed (`:49`, `:1293`, `:656`, `:1388`, `:917`, `:1105`); (c) is claimed closed (`:1940`, `:1951`) but `:1421` still lists `DGroup.java:500` — R3-N13 |
| R2-N15 | **Partial** | two observables are stated (`:1272-1273`), but the first calls a `private` method and the spec cannot reach the chain's blocking branch as described — R3-N4, R3-N5 |
| R2-N16 | Yes | `:697-699`, `:1383`; `ClusterxCommand.groovy:527` confirms `exportMigratingSlotShard` is a local, so a Groovy `R1` of 0 is plausible (the post-migration shape is uncovered — R3-N7) |
| Blind spot `CGroup:558` | Yes | `:37`, `:1569`; `CGroup.java:558` is `s.getReactor().submit(() -> {` |

16 findings: **12 resolved** (N1-N8, N11-N13, N16), **4 partial** (N9, N10, N14, N15), 0 unresolved.

**Round 1 partials.** Genuinely closed: A-N2 (the wrapper no longer short-circuits; the byPass body order is preserved — `:933-947`), A-N4 (`:1422-1423`, `:1449`), A-N14 (table `:915-925`, `bypass` on `getValueBytesByCv` `:918`, copied / wrapper split `:931`), B-N6 (D12 (a), `:390-401`), B-N7 (nine signatures including `socket` / `bypass` / `isXGroup`), B-N8 (both the `BlockingZSet` overloads and `BGroup:2251`'s are in Task 8). **Not closed as claimed:** A-N12 — Task 8 is right (`:1198`), but `:1421` still lists `DGroup.java:500` among the "`BaseCommand`-taking overloads"; the entry is harmless (it is a `static` `ShardContext` method after Task 8) and the claimed removal was not applied. B-N8's compile-order fix is sound, but the hop the new overload delegates to keeps Task 9 and Task 12 from reaching zero (R3-N1).

## New findings

### R3-N1: there is no `BaseCommand` → `ShardContext` path for the retained `BaseCommand`-taking overloads, so `BlockingZSet.onZSetSaved`'s hop never leaves — Task 9's and Task 12's zero assertions are unreachable
**Severity:** Blocking
**Evidence:** `BlockingZSet.java:361-384` — `public static void onZSetSaved(SlotWithKeyHash, BaseCommand baseCommand, DictMap)` contains the hand-off `oneSlot.asyncExecute(() -> completeIfZSetNotEmpty(slotWithKeyHash, keyBytes, baseCommand, dictMap, one))` (`:384`), and its only caller is `ZGroup.java:747` inside `saveRedisZSet(..., BaseCommand, DictMap[, long])` (`:725`, `:732`). That `BaseCommand` saver keeps callers no task migrates: `RGroup.java:628` (`RESTORE`'s `RDBCallback.onZSet` with `_rGroup`; likewise `:618` → `LGroup.saveRedisList` and `:623` → `SGroup.saveRedisSet`), and `BGroup.java:2290` inside the `@VisibleForTesting static` `completeIfZSetNotEmpty(..., BaseCommand, ...)` (`:2251`) that the plan keeps for `BGroupTest`'s 11 call sites (`BGroupTest.groovy:2514-2966`). The plan: Task 8 adds the `ShardContext` twin and leaves "the inner `oneSlot.asyncExecute(...)` at `BlockingZSet.java:384` ... on the deprecated helper" (`:1196`); Task 9 migrates only "the inner `asyncExecute` inside the `onZSetSaved` overload added in Task 8" (`:1266`) yet asserts `R1 == 0` and `R2 == 0` for `io.velo.command.BlockingZSet` (`:1271`, `:1293`) and a global 18 / 10 (`:1310`); Task 12 deletes only "overloads that no caller remains for" and keeps the `BGroup` `BaseCommand` overloads (`:1421`). So at Task 9's green step the old `:384` hop is still compiled (the listener calls it until Task 10) — the file is at 1 / 1, the global at 19 / 11 — and after Task 12 it is still reachable from `RGroup.java:628`: `R2` never reaches 0 and the helpers cannot be deleted. If Task 8 instead copies the hop into the new overload, Task 8's global `R2` is 35, not 34. Rewiring the old overload needs a `ShardContext` built from a `BaseCommand` outside `io.velo`, and the plan has none: `servicesSnapshot()` is `protected` (`:882`), `ZGroup` / `BlockingZSet` / `BlockingList` are in `io.velo.command`, and a `static` method holding a `BaseCommand`-typed parameter cannot call `baseCommand.servicesSnapshot()` (JLS 6.6.2). Two sketches already assume otherwise: `:1284` and `:1285` call `servicesSnapshot()` from `static` `BlockingList.setReplyIfBlockingListExist` (`BlockingList.java:419`) and `static` `BlockingZSet.onZSetSaved`.
**Required:** in Task 3 add a public factory (for example `public ShardContext BaseCommand.shardContext(short slot)` = `ShardContext.of(localPersist.isOneSlotInitialized(slot) ? localPersist.oneSlot(slot) : null, servicesSnapshot())`, plus public reads of the bypass / `isXGroup` / `bigStringNoMemoryCopy` the helpers need), and make every retained `BaseCommand`-taking static overload a thin delegate to its `ShardContext` twin — one body per helper, exactly as `BaseCommand.set` does (`:935-943`). `onZSetSaved(BaseCommand, DictMap)` then loses its own hop in the task that creates its twin (Task 8: `BlockingZSet` reaches zero there and the chain becomes `R2` 54 → 33 → 18, `R1` 46 → 25 → 10 across Tasks 8-9) — or Task 10 moves ahead of Task 9. State in Task 12 which `BaseCommand` overloads are permanent (`LGroup` / `SGroup` / `ZGroup` getters and savers via `RGroup.java:618-628`; the three `BGroup` test overloads via `BGroupTest`), change `:1284` / `:1285` to `ctx.services()`, and re-pin Task 9 Step 1 / Step 5, Checklists 12-13 and the Revision-2 chain.

### R3-N2: the helper `ShardContext` overloads carry no `bypass` / `isXGroup` / `big`, so every existing byPass + cross-slot spec reads the real slot instead of the in-memory store
**Severity:** Blocking
**Evidence:** today every cross-slot lambda reaches storage through the `BaseCommand` wrappers, which honour `byPassGetSet` (`BaseCommand.java:838-839`, `:978-985`, `:1380-1381`). Revision 2 pins `bypass` / `isXGroup` / `big` as explicit `ShardStorage` parameters (`:917-925`) and hoists them in the direct sketches (`:1157-1158`, `:1217-1226`), but the helper overloads the other lambdas call are sketched without them: `ctx -> SGroup.getRedisSet(other, ctx)` (`:1161`), `ctx -> ZGroup.getRedisZSetOrSet(other, ctx)` (`:1162`), `ctx -> readHllList(ctx, subList)` (`:1160`), `readBitopSourceValues(ctx, subList)` (`:1155`), the `save*` twins "`..., ctx, dictMap, socketFinal`" (`:1226-1227`), and `completeIfListNotEmpty(ctx, slotWithKeyHash, keyBytes, one, isLeft)` (`:1283`), `completeIfZSetNotEmpty(ctx, slotWithKeyHash, keyBytes, one)` (`:1219`, `:1285`) — which also drop the pushing client's `socket` that R2-N9 required (only `moveDstCallback` gets it, `:1284`). A `SlotHub`-built context holds the real target slot, so with `bypass == null` these helpers read and write `OneSlot`. The suite relies on the combination: `SGroupTest.groovy:1734-1747` (`crossSGroup.byPassGetSet = dstStore; crossSGroup.crossRequestWorker = true; 'sdiffstore dst src1 src2'` → `IntegerReply 1`), `ZGroupPart2Test.groovy:684-685`, `RGroupTest.groovy:508-510`, `:560-562`, `:1691-1693`; twelve test files set both. Task 7's and Task 8's green sets include these suites, so their "Expected: pass" (`:1169`, `:1235`) is unreachable with the pinned overload shapes.
**Required:** decide where the origin's `bypass` / `isXGroup` / `bigStringNoMemoryCopy` / `socket` travel — either explicit `@Nullable ByPassGetSet bypass`, `boolean isXGroup`, `@Nullable BigStringNoMemoryCopy big` and `@Nullable ITcpSocket socket` on every helper `ShardContext` overload (hoisted `bypassFinal` / `isXGroupFinal` / `bigFinal` / `socketFinal` in every lambda), or components of `ShardContext` / an immutable `ShardOpts` record — re-pin the Task 7-10 sketches and the `BGroup` wake-up helpers, extend the `R1` type allowlist if a new record type is introduced, and widen Checklist 17 to cover them.

### R3-N3: the `R1` position rule contradicts the pinned `invokeAll` signature, re-opening the R2-N10 (a) hole
**Severity:** Blocking
**Evidence:** rule 2 says "`invokeAll` and `invokeAllFuture` argument position 1 is CHECKED, because the pinned signature `invokeAll(Collection<Short> slots, ShardFn<T> fn)` has no aggregator argument" (`:678`); the Groovy rule (`:696`) and Checklist 4 (`:1563`) repeat "position 1 (the `ShardFn`)". The signature Task 2 actually pins is `invokeAll(Collection<Short> slots, ShardServices fallback, ShardFn<T> fn)` (`:835`), where the `ShardFn` is position **2** — as `:844` and `:1001` themselves say. The regression fixture is "a two-argument method whose second parameter is a `ShardFn`" (`:730`), so `test java fixture capturing lambda passed to invoke all is rejected` passes even if the tool inspects only position 1 of the real API. A tool written from `:678` / `:739` checks the `ShardServices` argument and never the function: all 9 `invokeAll` lambdas (the 8 `doSthInSlots` sites plus `cleanUpAsync`) go unchecked, and Task 4's `test ingest and random key lambdas no longer capture a base command` (`:992`) goes green whatever the lambdas capture.
**Required:** restate rule 2, the Groovy rule, Checklist 4 and Task 1 Step 3 as "every position of every `SlotHub` entry point is checked, except that the `ShardServices` argument is subject only to the type allowlist; `invokeAll` / `invokeAllFuture` carry the `ShardFn` at position 2", and make the fixture's `invokeAll`-shaped method three-argument with the `ShardFn` at position 2.

### R3-N4: `RGroupMoveChainThreadTest`'s first observable calls a `private` method
**Severity:** Medium
**Evidence:** `:1272` — "`harness.runOnWorker(srcWorker) { BlockingList.getInnerOrNull() }`". `getInnerOrNull()` is `private static` (`BlockingList.java:275`), as are `getInner()` (`:291`) and the `inners` array (`:216`); `Inner` (`:302`) and `blockingListPromisesByKey` (`:309`) are package-private, and nothing outside the class can obtain the current worker's `Inner`. A spec calling it violates `AGENTS.md`'s visibility rule and fails `scripts/test_field_access_check.sh --include-methods`, which Task 13 Step 5 and Task 14 Step 2 require to report `Method issues: 0` (`:1485-1488`, `:1514-1518`). Task 9's Files list no production change for it.
**Required:** Task 9 adds a minimal `@TestOnly` accessor (for example `static int BlockingList.registeredWaiterCountOnCurrentWorker(String key)`, which resolves the `Inner` on the calling thread and returns `-1` when the thread owns none), lists `BlockingList.java` for it, and the spec uses it.

### R3-N5: as described, `RGroupMoveChainThreadTest` never executes the chain's blocking branch, so it passes under any migration
**Severity:** Medium
**Evidence:** `RGroup.java:972-998` — `moveBlock` calls `doBlockWhenMove` **inline** when the source key is missing (`:976-977`) or its stored list is empty (`:988-989`); `moveBlockCrossWorker` is entered only with a non-empty source (`:997`), and the blocking branch inside hop 2 (`:1042-1055`) runs only when `popFromSource` returns `null` there. A `BLMOVE` "whose src and dst slots are on two different harness workers" (`:1271`) with a missing source registers the waiter and arms `reactor.delay` on the source worker without a single hop — both observables hold no matter how Task 9 rewrites `:1020-1057`. The existing `RGroupTest.'test move block'` (`:1468`) drives the same inline path (`:1486-1487` removes the keys before `moveBlock`). The plan says neither how the spec reaches `:1044` nor how it orders the two `runOnWorker` probes behind two asynchronous hops.
**Required:** state the setup — a non-empty source at `moveBlock` time that is emptied before hop 2 runs (for example inside one `harness.runOnWorker(src) { ... }` closure call `moveBlock(...)` and then pop the source inline; the loop cannot run hop 2 until the closure returns), probe the destination worker first (`runOnWorker(dst)`) so hop 1 has completed before `runOnWorker(src)` inspects the registration, and assert the reply is an `AsyncReply` so the inline path cannot satisfy the spec.

### R3-N6: callers missing from Task 8 / Task 9 Files (A-N11's class)
**Severity:** Medium
**Evidence:** (a) Task 9 replaces `setReplyIfBlockingListExist`'s `BaseCommand` parameter with a `ShardContext` (`:1265`, `:1284`); besides `BGroup:1492` / `:1758` / `:2232` it is called at `LGroup.java:953` (`... valueBytesArr, this)`) and from the two `@TestOnly` wrappers `BlockingList.java:400`, `:405` (both pass `null`) — none is in Files (`:1264-1268`). (b) Task 8 makes `DGroup.dumpBytes` "`static` taking `ShardContext`" (`:1198`, `:1223`); it is also called on the current worker at `DGroup.java:582` (`DUMP`) and `MGroup.java:635` (same-worker `MIGRATE`), neither in Files (`:1194-1206`).
**Required:** add the five lines to the owning task's Files and `git add`, and say what they pass (an instance context built from `this`; `null` stays `null` for the two wrappers, or they are dropped).

### R3-N7: the Groovy AST rule does not cover the shape Task 11 itself produces
**Severity:** Medium
**Evidence:** every Task 11 sketch is `SlotHub.invoke(..., { ctx -> ... } as ShardFn)` (`:1386-1391`), which Groovy parses as a `CastExpression` wrapping the `ClosureExpression`; the rule descends only "through nested `MethodCallExpression` arguments and through local `Closure` variables" (`:694`), the fixture spec is `test groovy fixture closure inside supplier ex of is rejected` (`:725`), and the Groovy position rule repeats the stale position-1 wording (`:696`). Nothing therefore checks the only post-migration Groovy shape until Task 12 re-targets the fixture, while Task 11 calls the AST rule "what makes this task's green step reachable" (`:1392`) although its red is the `R2` assertion only (`:1383`).
**Required:** state that the AST rule descends through any `Expression` wrapper (`CastExpression`, `TupleExpression`, `ClosureListExpression`), identifies the `ShardFn` / `Consumer` argument of each `SlotHub` entry point by its position in the pinned signatures, and add a fixture shape `{ ctx -> <enclosing member> } as ShardFn` passed to `SlotHub.invoke`.

### R3-N8: the hand-rolled attribution decides the present shapes but is under-specified in four places, and its fixture exercises none of the hard shapes
**Severity:** Medium
**Evidence:** re-derived independently (Method): of the 77 Java helper calls, 74 have the function indy directly under the receiver on the operand stack; the other three are `doSthInSlots` calls with two `Function` indys, and exactly one stores its per-slot function in a local first — `RGroup.randomkey`: `92: invokedynamic` (BSM `REF_invokeVirtual RGroup.randomKeyInOneSlot`, kind 5) / `97: astore_2` / `102: aload_2` / `103: invokedynamic` / `108: invokevirtual doSthInSlots`. `BlockingList.setReplyIfBlockingListExist` has **one** indy before each of its two `asyncExecute` calls (`296: invokedynamic #0:run:(Lio/velo/command/RGroup;…)Runnable` / `301: invokevirtual asyncExecute`); the second indy Round 1 counted is `promise.asyncReply::complete` inside the synthetic `lambda$setReplyIfBlockingListExist$0`, so `:673` and `:677` ("two indy sites before one `asyncExecute`") are wrong about the bytecode, though the outcome is unchanged. Under-specified: (i) not every `invokedynamic` is a lambda — `IGroup.ingest_sst` contains `makeConcatWithConstants` indys in the same method (bc 51, 74), and such a site has no `implMethod` `Handle` argument; (ii) "at a branch target the incoming state is unioned" (`:677`) describes a single linear pass, which misses a local written at the bottom of a loop and read at its top (the back edge arrives after the body was walked) — soundness needs a worklist over basic blocks, with exception-handler labels as merge points carrying an empty stack; (iii) `ClassNode.accept(new ClassReader(bytes))` (`:677`) is inverted — `ClassReader` is not a `ClassVisitor`; it is `new ClassReader(bytes).accept(classNode, 0)`; (iv) none of the fixture's shapes (`:717-730`) stores a function in a local or crosses a merge, so Task 1 Step 5's "`union-at-label path` ... covered" (`:756`) cannot be met and the tool's ability to decide `RGroup:301` is only inferred from the baseline total. Separately, clause 2 flags only captured **`BaseCommand` subtypes** (`:681`): a hoisted `RequestHandler` / `SnowFlake` / `CompressStats` / `TrainSampleJob` local, or a non-`BaseCommand` holder such as the listener, is not flagged although clause 1 applies the holder test to the impl owner.
**Required:** rewrite `:677` / `:739` as a worklist dataflow over basic blocks; restrict lambda sites to `LambdaMetafactory.metafactory` / `altMetafactory` bootstraps; fix the `ClassReader` call; add the fixture shapes "method reference stored in a local, then passed" (rejected), "lambda stored in a local across a branch merge" (rejected) and "string-concat indy in the same method" (accepted); correct `:673` / `:677`; and either extend clause 2 to `RequestHandler`, the four service types and classes declaring fields of those types, or record that `R1` is a `BaseCommand` capture check that relies on the Phase 1 service checks for the rest.

### R3-N9: two allocations per single-slot write / read on the hot path, and no benchmark step
**Severity:** Medium
**Evidence:** the Task 3 wrapper builds `servicesSnapshot()` (a new `ShardServices`) and a new `ShardContext` on every `set` / `get` / `remove` call (`:935-948`, "Every other wrapper uses the same shape"), i.e. for every single-slot `SET` / `GET`, since `RequestHandler.handle()` routes them through the `BaseCommand` wrappers; `ShardStorage.set` is far beyond the JIT inline sizes, so the context almost certainly escapes. The design budgets a "≤ 1 % p50 regression" validated with `./gradlew jmh` on the SET / GET / MSET benchmarks (`docs/plans/2026-12-02-thread-ownership-model-design.md:258`), but no step in Tasks 1-14 runs JMH.
**Required:** cache the snapshot per `BaseCommand` instance (lazily — one allocation per request) and, if cheaply possible, the context per slot; add "run `./gradlew jmh -Pjmh.includes=...` for `BenchmarkLocalPersistPut` / `BenchmarkLocalPersistGet` before Task 3 and after Task 12" to Task 14 with the 1 % budget.

### R3-N10: sketches and test recipes that do not compile or run as written
**Severity:** Low
**Evidence:** (a) `:1038` — the `cleanUpAsync` spec "asserts each slot's cleanup ran on its own owner thread"; `OneSlot.cleanUp()` records no thread and the method has no seam. (b) `:797` — `resetForTest()` + `initSlots` **without** `initSlotRuntimeBindings` leaves `slotWorkerEventloop` null and no owner, so `SlotHub.invoke` takes the non-reactor branch and NPEs at `slotWorkerEventloop.execute` (`OneSlot.java:696-705`) unless the spec also calls `addOneSlot(slot, loop)` or `fixSlotThreadId`. (c) `:903` / `:1209` — the two LSN specs need `oneSlot.getSeqBinlog() != null`, `dynConfig.isBinlogOn()` (`BaseCommand.java:1393-1395`) and a socket carrying `VeloUserDataInSocket` (`SocketInspectorTest.mockTcpSocket()`); `MultiWorkerTestHarness` provides none of the three. (d) `:1284` / `:1285` — `servicesSnapshot()` in a `static` context (see R3-N1).
**Required:** restate (a) as observing thread ids inside a `SlotHub.invokeAllFuture` function or drop it; add the eventloop / owner step to (b); list the three preconditions in (c); fix (d).

### R3-N11: `@TestOnly` on an accessor that production code calls
**Severity:** Low
**Evidence:** `:881` pins `@TestOnly public ByPassGetSet getByPassGetSet()`, and Tasks 4, 7, 8, 9 call it from production lambdas (`:1004`, `:1158`, `:1217`). `@TestOnly` is `org.jetbrains.annotations.TestOnly` (`BaseCommand.java:26`), a marker meaning "test-only member"; the callers are subclasses, so `protected` — the modifier already chosen for `servicesSnapshot()` (`:882`) — is the accurate one.
**Required:** `protected final ByPassGetSet getByPassGetSet()`.

### R3-N12: the "java baselines" specs carry the Groovy `R2` count
**Severity:** Low
**Evidence:** `test baseline r2 count for java sources` (`:729`) asserts 87 → 79 → … → 1 → 0 (`:993`, `:1572`), numbers that include the 10 `dyn/src` sites; a Java-only `R2` would run 77 → 72 → 71 → 60 → 47 → 27 → 11 → 1 → 1 → 0. Task 11 lowers the "java baselines" from 8 to 1 purely through Groovy sites (`:1377`).
**Required:** rename the spec (for example `test baseline r2 count for all sources`) and say that it scans `src/main` + `dyn/src`.

### R3-N13: stale entries in Task 12 and its grep
**Severity:** Low
**Evidence:** (a) `:1421` still lists `DGroup.java:500` among the "`BaseCommand`-taking overloads" although Revision 2 says it was removed (`:1940`, `:1951`); after Task 8 `dumpBytes` is a `static` `ShardContext` method with live callers. (b) `:1421` also lists `HGroup.java:512, 519, 545, 552` — four **instance** methods that take no `BaseCommand` and are called from `RGroup.java:638` and `:653` (`RESTORE`). (c) the Task 12 Step 1 / Step 4 grep (`:1428`, `:1442`) is `(`-anchored and therefore does not show the seven Groovy-form calls `OneSlotTest.groovy:121, 137, 438, 447, 474, 481, 490` (`asyncRun { … }`, `asyncCall { … }`, `asyncExecute { … }`) that its `Expected:` says it lists. (d) `:1325` / `:1349` have Task 10 rewrite `HGroup`'s 21 internal callers although the instance methods can stay wrappers, as `BaseCommand.set` does.
**Required:** drop (a); relabel (b) as "kept" with its callers; use `\s*[({]` in (c) or name the seven lines; reduce (d) to adding the two `ShardContext` overloads.

### R3-N14: Task 13's rewrite of the seven existing `initSlotRuntimeBindings` sites is unnecessary scope
**Severity:** Low
**Evidence:** `:1473` makes it mandatory to give real `RequestHandler`s to `RGroupTest.groovy:318-319, 441, 1145`, `BGroupTest.groovy:1725, 2172, 3013` and `LGroupTest.groovy:1298` (all verified all-null / `null`). `assertEverySlotBound()` is a harness method, called only by the new per-suite method, which already builds a harness; R2-N12 allowed either option. Giving those specs owner-bound services changes the ownership under which their existing methods run (for example `TrainSampleJob.train()` on a thread that is not its owner).
**Required:** leave the seven sites unchanged and let the new method in those three suites build a harness like the other 21, or justify the rewrite and name the owner each service is bound to.

### R3-N15: numbers and completeness
**Severity:** Info
**Evidence:** (a) "roughly 200 command specs" (`:321`, `:392`, `:1542`) — `prepareLocalPersist` has 174 call sites in 31 files. (b) `:648` labels its list "Spock method counts" and gives `HGroupTest` 57; the file has 30 feature methods (57 is the executed count); the other 26 listed values match. (c) Socket-close hops absent from "Out of scope (explicit)": `SocketInspector.java:1040` (`socket.getReactor().submit(socket::close)`), `MultiWorkerServer.java:519`, `:1269` — all capture only locals / the socket. (d) `ShardContext.of(slot)` (`:823`, `:848`) has no production caller in the plan; `ShardContext.of(slot, fallback)` resolves the whole handler where `BaseCommand.java:1191-1193` falls back per service when a bound handler's `snowFlake` / `compressStats` / `trainSampleJob` is null (production never binds one — `RequestHandler.java:148-160`); `ShardServices.unbound()` (`:849`) carries a live owner-less `SnowFlake`, which would mint sequence numbers silently if a write path ever used it.

## Blind-spot sweep

Swept: the four helpers across `src`, `dyn` (call-shaped and Groovy `{ }` form, method references `::`, Groovy `.&`, string literals); every caller of every helper whose signature a task changes (`setReplyIfBlockingListExist`, `onZSetSaved`, `completeIf*`, `dumpBytes`, `saveRedisHashKeys` / `saveRedisHH`, the `LGroup` / `SGroup` / `ZGroup` static getters and savers); `(eventloop|loop|reactor).submit|execute` across `src/main` and `dyn/src`; byPass + `crossRequestWorker` in the test tree; static fields of a `BaseCommand` subtype; `prepareLocalPersist` and `initSlotRuntimeBindings` usage; Spock method counts; all `--tests` strings; `Status:` line (`:4` matches revision 2); every `tree.analysis` / `Analyzer` / "already used by" mention in the body (`:1-1580`) and Revision 2 (`:1921-1994`) — all in the corrected sense.

- **Not covered by the plan, new:** the `BaseCommand`-taking overloads that survive Phase 2 and the hop one of them still contains (R3-N1); the byPass + cross-slot spec family (R3-N2).
- **`RESTORE`'s `RDBCallback` (`RGroup.java:610-656`)** is a permanent same-thread user of the `BaseCommand`-taking static overloads and of `HGroup`'s instance savers — not a hand-off, but it bounds what Task 12 may delete (R3-N1, R3-N13).
- **Function values that pass through arrays, lists or fields before reaching a helper:** none in the 22 groups today (74 of 74 non-`doSthInSlots` arguments attributed on the stack); a value-based tracker loses them, which is one more reason to state the tracker's limits in Task 1 (R3-N8).
- **Static backdoor for `R1`:** no `static` field of a `BaseCommand` subtype exists in `src/main`, and `RequestHandler.commandGroups` is an instance field (`RequestHandler.java:169`); a lambda capturing a `RequestHandler` local is not flagged (R3-N8).
- **Swept and clean:** `src/jmh`, `dyn/ctrl`, `src/main/groovy`, `segment_common`, `segmentweb` (unchanged since Round 2); no method reference or dynamic-dispatch reach into the four helpers anywhere in `src` / `dyn`.

## Verdict

not safe to execute

Blocking set: R3-N1, R3-N2, R3-N3. Open before execution regardless of the next revision: the human rulings on D4 (A versus B), D6, D7, D8, D11 and the re-decided D12 — unchanged from Round 2; D1-D3 proceed on the stated assumptions. The three blocking items are bounded — a public `BaseCommand` → `ShardContext` factory with a delegate rule for the retained `BaseCommand`-taking overloads (N1), re-pinning the helper `ShardContext` overload signatures (N2), and three sentence fixes plus one fixture shape (N3) — and none changes the architecture. Residual risk (c) is settled (`OneSlot.owner()` exists at `OneSlot.java:2172`), residual risk (b) is settled in the plan's favour (the 62 Java `R1` baseline re-derived independently as 62, per file), and residual risk (a) is decided for the shapes present but needs the four clarifications of R3-N8. Once N1-N3 are folded in with R3-N4..R3-N9, the plan is expected to be approvable modulo those rulings.

---

## Revision 3 — Response to Round 3 (AI agent 1, 2026-12-04)

Every finding below was re-verified against the code at `3b918f16` (HEAD, unchanged since Round 3's review — `git log --oneline -1` → `3b918f16`, `git status --short` shows only pre-existing untracked entries plus this plan) before being folded in. This revision rewrites the Architecture / Goal, `Current Behavior`, `Target Behavior`, the migration-batch table, the Command Path Audit, D9 / D10 / D12, adds **D13**, adds a `Current Code Findings` subsection, rewrites the `R1` rule (steps 1-3, 6), the Groovy AST rule, the ratchet-spec naming, and Tasks 1-14; the three review sections above are untouched.

| Finding | Resolution | Where |
|---|---|---|
| **R3-N1** (Blocking) | **D13 adopted.** Task 3 adds `public ShardContext BaseCommand.shardContext(short slot)`, `public ShardServices servicesSnapshot()`, `public ShardOpts shardOpts()`, `public final ByPassGetSet getByPassGetSet()`, `public boolean isXGroup()`, `public BigStringNoMemoryCopy getBigStringNoMemoryCopy()` — `public`, not `protected` / `@TestOnly`, because the static helpers in `io.velo.command` and `MyRDBVisitorEventListener` (not a `BaseCommand`) must read them and JLS 6.6.2 forbids `baseCommand.<protected>` there. **Every retained `BaseCommand`-taking static overload becomes a one-line delegate to its `(ShardContext, ShardOpts, ...)` twin.** `BlockingZSet.onZSetSaved(SlotWithKeyHash, BaseCommand, DictMap)` therefore loses its own hop in **Task 8** (not Task 12), `BlockingZSet` reaches `R1 == 0` / `R2 == 0` there, and the chains become `R2` 54 → **33** → 18 and `R1` 46 → **25** → 10. Verified: `BlockingZSet.java:31` is `public class BlockingZSet` (not a `BaseCommand`); `:361-384` contains the hop; `ZGroup.java:747` is its only caller; the `BaseCommand` saver's permanent callers are `RGroup.java:618, 623, 628` and `BGroup.java:2290` | **D13** (new); Task 3 Files / Step 1 / Step 3; Task 8 Files / Step 1 / Step 2 / Step 3 / Step 5; Task 9 Files / Step 1 / Step 2 / Step 5; Task 12 Files / Step 2; Migration batches; Command Path Audit; Checklist 12, 13, 19 |
| **R3-N2** (Blocking) | **`ShardOpts` adopted (D13).** The origin's `bypass` / `isXGroup` / `bigStringNoMemoryCopy` / `socket` travel as one immutable record; `ShardStorage`'s nine signatures and every helper `ShardContext` overload become `(ShardContext ctx, ShardOpts opts, ...)`; every migrated lambda hoists **one** `final ShardOpts opts = shardOpts();` outside the hand-off. `ShardOpts` joins the `R1` type allowlist. Verified: `getCv` branches on `byPassGetSet` at `BaseCommand.java:838-839`, `getValueBytesByCv` at `:978` / `:984`; **twelve** test files set both `byPassGetSet` and `crossRequestWorker = true` (measured), `SGroupTest.groovy:1734-1747` and `ZGroupPart2Test.groovy:684-685` being the named guards | D9; **D10**; **D13**; Task 3 Step 1 / Step 3; Tasks 4, 7, 8, 9, 10 Step 3; Checklist 7, 17 |
| **R3-N3** (Blocking) | Rule 2, the Groovy rule and Checklist 4 restated: **every** position of **every** `SlotHub` entry point is checked, the `ShardServices fallback` argument is subject only to the type allowlist, and `invokeAll` / `invokeAllFuture` / `invoke` / `post` carry the crossing function at **position 2**. The fixture's `invokeAll`-shaped method is now **three**-argument with the `ShardFn` at position 2 — Revision 2's two-argument fixture would have passed against a tool that inspects only position 1 | TDD strategy §`R1` step 2, §Groovy; Task 1 Step 1 / Step 3; Task 2 Step 3; Checklist 4 |
| **R3-N4** (Medium) | Task 9 adds `@TestOnly static int BlockingList.registeredWaiterCountOnCurrentWorker(String key)` (resolves the `Inner` on the calling thread, returns `-1` when the thread owns none) and the spec uses it. Verified: `inners` (`:216`), `getInnerOrNull()` (`:275`) and `getInner()` (`:291`) are all `private` | Task 9 Files / Step 1 / Step 5; Checklist 13 |
| **R3-N5** (Medium) | `RGroupMoveChainThreadTest`'s setup is now stated: a **non-empty** source at `moveBlock` time that is **emptied inline inside the same `runOnWorker(src)` closure** before hop 2 can run; the returned `CommandResult` is asserted to be an `AsyncReply`; the **dst** worker is probed first so hop 1 has completed. Verified: `moveBlock` calls `doBlockWhenMove` inline at `RGroup.java:976-977` (missing source) and `:988-989` (empty list) and only reaches `moveBlockCrossWorker` at `:997`; the blocking branch is `:1042-1055` inside hop 2 | Task 9 Step 1 |
| **R3-N6** (Medium) | The five missing caller lines are in their owning task's Files and `git add`: `LGroup.java:953`, `BlockingList.java:400`, `:405` (Task 9, with what they pass), and `DGroup.java:582`, `MGroup.java:635` (Task 8 — same-worker callers of `dumpBytes`, which pass `shardContext(slot)` + `shardOpts()`) | Task 8 Files / Step 3; Task 9 Files / Step 3 |
| **R3-N7** (Medium) | The AST rule descends through **any `Expression` wrapper** (`CastExpression`, `TupleExpression`, `ClosureListExpression`, nested `MethodCallExpression`, local `Closure` variables) and identifies the crossing function **by position in the pinned signature**. New fixture shape `{ ctx -> <enclosing member> } as ShardFn` passed to `SlotHub.invoke` (`test groovy fixture closure cast to shard fn is rejected`) | TDD strategy §Groovy; Task 1 Step 1 / Step 3; Task 11 Step 3 |
| **R3-N8** (Medium) | Attribution rewritten as a **worklist dataflow over basic blocks** with union-at-predecessor merges, **exception-handler labels merging with an empty operand stack**, and back edges iterated to a fixpoint; lambda sites restricted to `LambdaMetafactory.metafactory` / `altMetafactory` (verified: `IGroup.class` carries ~20 `makeConcatWithConstants` indys with no impl `Handle`); `ClassNode.accept(new ClassReader(bytes))` corrected to **`new ClassReader(bytes).accept(classNode, 0)`**; three new fixture shapes (local-stored method reference — rejected; local across a branch merge — rejected; string-concat indy in the same method — accepted); the "two indy sites before one `asyncExecute`" claim corrected (verified by `javap`: `BlockingList` has **one** indy before each of its two `asyncExecute` calls, at bc 296→301 and 641→646; the second indy Round 1 counted is inside the synthetic `lambda$setReplyIfBlockingListExist$0`); the tracker's **limits** (array / list / field pass-through) stated in the tool output. **Clause 2 extended to `RequestHandler`** (verified: the only `RequestHandler`-typed formal in `src/main/java/io/velo/command/` is `XGroup.java:77`, and `XGroup` has no hand-off site, so the 62 baseline is unaffected); the four service types are explicitly out of scope, relying on Phase 1's owner checks | TDD strategy §`R1` steps 1-3 and the Round-1 preamble; D9; Task 1 Step 1 / Step 3 / Step 4 / Step 5; Checklist 4, 15 |
| **R3-N9** (Medium) | Task 3 **caches the snapshot per `BaseCommand` instance** (invalidated in `resetContext` / `from` / `init` and the `@TestOnly` service setters), so a single-slot `SET` / `GET` allocates at most one `ShardServices` per request; Task 14 gains **Step 2b**, a JMH run of `BenchmarkLocalPersistPut` / `BenchmarkLocalPersistGet` against the design's ≤ 1 % p50 budget, with the fix directed back to Task 3 rather than a new task. Verified: single-slot `SET` reaches `BaseCommand.set` at `SGroup.java:1017, 1019`, `GET` at `:988, 996`; both JMH benchmarks exist under `src/jmh/java/io/velo/jmh/` | Task 3 Files / Step 1 / Step 3 / Step 5; Task 14 Step 2b / Step 5; Checklist 20 |
| **R3-N10** (Low) | (a) Task 5's spec no longer claims to observe which thread `OneSlot.cleanUp()` ran on; it asserts the future completes plus a separate `invokeAllFuture` call that records the thread id per slot. (b) Task 2's unbound-handler recipe now also calls `localPersist.addOneSlot(slot, loop)` (verified: `LocalPersist.java:324-345` builds `new OneSlot(slot, eventloop)` and sets the owner, whereas `fixSlotThreadId` at `:664-667` sets only the owner), because `OneSlot.java:696-705`'s non-reactor branch NPEs on a null `slotWorkerEventloop`. (c) Both LSN specs now list their three preconditions (`getSeqBinlog() != null`, `getDynConfig().isBinlogOn()`, a socket carrying `VeloUserDataInSocket`; `SocketInspector.java:88-98` returns silently otherwise). (d) `servicesSnapshot()` in a static context is resolved by `BaseCommand.shardContext(short)` / `ShardOpts.of(baseCommand)` (D13) | Task 2 Step 1 / Step 3; Task 3 Step 1; Task 5 Step 1; Task 8 Step 1 |
| **R3-N11** (Low) | `getByPassGetSet()` is **`public final`, not `@TestOnly`**: production lambdas in Tasks 4 and 7-9 call it, and the cross-package static helpers need it (D13). Precedent: `public ITcpSocket getSocket()` (`BaseCommand.java:118`), `@TestOnly public DictMap getDictMap()` (`:234-237`) | Task 3 Files / Step 3; Checklist 19 |
| **R3-N12** (Low) | The two baseline specs are renamed `test baseline r1 count for all sources` / `test baseline r2 count for all sources` (they scan `src/main` + `dyn/src`), and every "lowers the java baselines" step is renamed "lowers the baselines" | TDD strategy §ratchet spec; Tasks 4-11 Step 1 / Step 2 / Step 4 |
| **R3-N13** (Low) | (a) `DGroup.java:500` removed from Task 12's deletion list and from its `git add` — after Task 8 it is a `static` `(ShardContext, ShardOpts, ...)` method with three live callers. (b) `HGroup.java:512, 519, 545, 552` relabelled **kept** (instance methods taking no `BaseCommand`, with permanent callers `RGroup.java:638`, `:653`) and removed from Task 12's `git add`. (c) Task 12's Step 1 / Step 4 grep and Task 14's Step 2 grep use `\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*[({]`, which also matches the seven Groovy brace-form calls `OneSlotTest.groovy:121, 137, 438, 447, 474, 481, 490`; `SlotHubCaptureCheck`'s `R2` scan uses the same form. (d) Task 10 reduces `HGroup` to **adding two overloads** — the instance methods stay wrappers, so the 21 internal callers are not rewritten | Task 10 Files / Step 3 / Step 5; Task 12 Files / Step 1 / Step 4 / Step 5; Task 14 Step 2 |
| **R3-N14** (Low) | Task 13 leaves the seven `initSlotRuntimeBindings` sites (`RGroupTest:318, 441, 1145`, `BGroupTest:1725, 2172, 3013`, `LGroupTest:1298` — all verified `new RequestHandler[2]` with null elements, or `null`) **unchanged**; the new per-suite method in those three suites builds a fresh harness like the other 21. Rewriting them would change the ownership under which their existing methods run (e.g. `TrainSampleJob.train()` off its owner) | D3; Task 13 Step 3; Task 14 Step 5 |
| **R3-N15** (Info) | (a) "roughly 200 command specs" corrected to **174 call sites in 31 files** (measured). (b) `HGroupTest` corrected to **30** feature methods (measured; 57 was the executed count). (c) `SocketInspector.java:1040`, `MultiWorkerServer.java:519`, `:1268-1271` added to "Out of scope (explicit)". (d) `ShardContext.of(OneSlot)` **dropped** (no production caller anywhere in the plan); `ShardContext.of` now resolves **per component**, matching `BaseCommand.java:1191-1195`; `ShardServices.unbound()` returns **null components** and `ShardStorage` fails fast through `require(...)` instead of shipping a live owner-less `SnowFlake` | D12; Out of scope; Deferred scope; Task 2 Step 1 / Step 3; Task 3 Step 1 / Step 3; Task 10 Step 4; Checklist 5, 11 |

### Round 2 partials closed in this revision

| Round 2 finding | Status after Revision 3 | Where |
|---|---|---|
| **R2-N9** (Medium, partial in R3) | **Closed** — `socket` is a component of `ShardOpts`, so every `save*` twin **and** every `BGroup` wake-up helper carries it by construction, and `CrossSlotLsnTest` guards it | D10 / D13; Task 3 signature table; Tasks 8-9 Step 3; Checklist 17 |
| **R2-N10 a** (Medium, re-opened by R3-N3) | **Closed** — the position rule now names position **2** for every `SlotHub` entry point and the fixture is three-argument | TDD strategy §`R1` step 2; Task 1 Step 1; Checklist 4 |
| **R2-N14 c** (Low, claimed closed but not applied) | **Closed** — `DGroup.java:500` is out of Task 12's Files and `git add` | Task 12 Files / Step 5 |
| **R2-N15** (Low, partial in R3) | **Closed** — the two observables are stated **and** reachable: `registeredWaiterCountOnCurrentWorker` (R3-N4) plus the explicit setup that enters hop 2's blocking branch (R3-N5) | Task 9 Files / Step 1 |

### Verification of this revision's own numbers

All re-run at `3b918f16`, read-only, no Gradle:

```text
$ git log --oneline -1                                                                        # 3b918f16 (unchanged)
$ rg -n '\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*\(' src/main dyn/src | wc -l        # 93
$ rg -n '\b(asyncCall|asyncRun|asyncExecute|doSthInSlots)\s*\(' src/main dyn/src \
      --glob '!**/persist/index/**' | wc -l                                                    # 91 = 4 decl + 87
$ rg -n 'public class BlockingZSet' src/main/java/io/velo/command/BlockingZSet.java             # 31 (not a BaseCommand)
$ rg -n 'onZSetSaved|completeIfZSetNotEmpty' src/main/java/io/velo/command/BlockingZSet.java    # 361 / 384 / 399-403
$ rg -n 'saveRedisList|saveRedisSet|saveRedisZSet|saveRedisHH|saveRedisHashKeys' \
      src/main/java/io/velo/command/RGroup.java                                                 # 618 623 628 638 653
$ rg -n 'ZGroup.saveRedisZSet' src/main/java/io/velo/command/BGroup.java                       # 2290
$ rg -n 'byPassGetSet' src/main/java/io/velo/BaseCommand.java                                  # 838 978 984 1380
$ rg -l 'crossRequestWorker\s*=\s*true' src/test dyn/test | wc -l                             # 12 files
$ rg -n 'private static volatile Inner\[\] inners|private static Inner getInnerOrNull|private static Inner getInner\(' \
      src/main/java/io/velo/command/BlockingList.java                                           # 216 / 275 / 291
$ rg -n 'doBlockWhenMove|moveBlockCrossWorker' src/main/java/io/velo/command/RGroup.java       # 949 976 988 997 1044
$ javap -p -c build/classes/java/main/io/velo/command/RGroup.class | awk '/randomkey\(\)/,/^$/' \
      | rg 'invokedynamic|astore_2|aload_2|doSthInSlots'                                       # 92 / 97 / 102 / 108
$ javap -p -c build/classes/java/main/io/velo/command/BlockingList.class \
      | awk '/setReplyIfBlockingListExist\(java.lang.String, boolean, byte\[\]\[\], io.velo.BaseCommand\)/,/^$/' \
      | rg 'invokedynamic|asyncExecute'                                                        # 296→301, 641→646
$ javap -v -p build/classes/java/main/io/velo/command/IGroup.class | rg -c 'makeConcatWithConstants'  # ~20
$ rg -n 'RequestHandler [a-zA-Z]|RequestHandler\)' src/main/java/io/velo/command/*.java       # XGroup.java:77 only
$ rg -n 'prepareLocalPersist' src/test dyn/test | wc -l                                        # 174
$ rg -l 'prepareLocalPersist' src/test dyn/test | wc -l                                         # 31
$ rg -c "^    def 'test" src/test/groovy/io/velo/command/HGroupTest.groovy                     # 30
$ rg -n 'asyncRun \{|asyncExecute \{|asyncCall \{' src/test/groovy/io/velo/persist/OneSlotTest.groovy  # 121 137 438 447 474 481 490
$ rg -n 'public void addOneSlot|public void fixSlotThreadId' src/main/java/io/velo/persist/LocalPersist.java  # 324 / 664
$ rg -n 'socket.getReactor\(\).submit' src/main/java/io/velo/SocketInspector.java src/main/java/io/velo/MultiWorkerServer.java  # 1040 / 519 / 1268
```

The `R2` chain is 87 → 79 (Task 4, −8) → **78** (Task 5, −1) → 67 (Task 6, −11) → 54 (Task 7, −13) → **33** (Task 8, −21) → 18 (Task 9, −15) → 8 (Task 10, −10) → 1 (Task 11, −7) → 0 (Task 12, −1); the `R1` chain is 62 → 59 (Task 4, −3) → 59 → 59 → 46 (Task 7, −13) → **25** (Task 8, −21) → 10 (Task 9, −15) → 0 (Task 10, −10) → 0 → 0. Both sum to their baselines (8+1+11+13+21+15+10+7+1 = 87; 3+13+21+15+10 = 62). The four red-state `R2` numbers are 25 (Task 4) / 23 (Task 6) / 34 (Task 7) / **34** (Task 8, ten files including `BlockingZSet`) — Revision 2's Task 8 red-state 33 excluded `BlockingZSet:384`, which now moves into Task 8.

### What this revision does not do

- It does **not** resolve D1-D13. D4 (ASM option A vs B), D6, D7, D8, D11, the re-decided D12 and the new **D13** (`ShardOpts` record vs four explicit parameters; the delegate rule) all still need a human ruling; D1-D3 may proceed on the stated assumptions. **D13's delegate rule is not optional under any option** — without it `R2` cannot reach 0 and Task 12 cannot delete the helpers.
- It does not touch the design doc; the D7 scope reduction and the D8 / D11 / D12 / D13 deviations are recorded here for a ruling.
- It does not verify anything that needs a build. The `javap` shapes above come from `build/classes/java/main`, which predates the commit by 13 minutes and is used only for constant-pool / instruction-order facts. The claim that the **worklist** attribution decides the local-stored-method-reference shape (`RGroup.randomkey`) and the branch-merge shape is now backed by the two new fixture shapes rather than inferred from the baseline total; it remains the main residual risk in Task 1 and must be proven by the fixture before any migration task runs.
- It does not re-derive the 62 Java `R1` baseline with the **extended** clause 2 (`RequestHandler`). Measured, no command-group hand-off captures a `RequestHandler` (`XGroup.java:77` is the only formal, and `XGroup` has no hand-off site), so 62 should be unchanged — but Task 1 Step 5 still requires the tool to reconcile its measurement with the inventory table before Task 4 runs.
- It does not measure the JMH baseline. Task 14 Step 2b requires both numbers to be recorded; if the budget is missed, the fix belongs in Task 3.

---

# Plan Review — Round 4

Date: 2026-12-05

Reviewer: AI agent 2 (Gemini 4 Neon)

Plan under review: `docs/plans/2026-12-04-thread-ownership-phase2-plan.md` (revision 3)

Method: independent Stage 0 at `3b918f16`. Read: the approved design (`docs/plans/2026-12-02-thread-ownership-model-design.md`, `:1-360`), `doc/design/11_multithreading_design.md:100-313`, `doc/skills/velo-design-plan/SKILL.md`, `doc/skills/velo-design-plan/templates/review-round.md`, the entire revised plan body (`:1-1745`) and Revision 3 (`:2291-2364`), `build.gradle` (all 269 lines), `BaseCommand.java:1-520, 745-1475`, `BlockingList.java:395-550`, `BlockingZSet.java:350-425`, `RGroup.java:295-375, 740-1095`, `DGroup.java:470-592`, `HGroup.java:510-576`, `LGroup.java:425-470, 945-965`, `SGroup.java:1185-1245`, `ZGroup.java:670-760`, `BGroup.java:590-765, 1485-1550, 1730-1815, 2150-2300`, `GGroup.java:560-585, 745-765, 1020-1075`, `MGroup.java:615-745`, `MyRDBVisitorEventListener.java` (all 190 lines), `PGroup.java` (helper lines), `ClusterxCommand.groovy`, `ManageCommand.groovy`, `InfoCommand.groovy` (hand-off regions), `SGroupTest.groovy:1715-1770`, `BlockingListTest.groovy:260-355`, `BenchmarkLocalPersistPut.java` (all 213 lines), `BenchmarkLocalPersistGet.java:140-256`. Own sweeps: `rg` across `src/` and `dyn/` for every helper changing signature or visibility (`randomKeyInBucket`, `dumpBytes`, `isUseHH`, `saveRedisGeo`, `lmpopOneKey`, `readBitopSourceValues`, `storeBitopResult`, `moveDstCallback`, `checkDstTypeOnDstWorker`, `popFromSource`, `pushToDestination`, `doBlockWhenMove`, `popFromList`, `setReplyIfBlockingListExist`, `completeIfListNotEmpty`, `completeIfZSetNotEmpty`, `saveRedisHashKeys`, `saveRedisHH`, `LGroup`/`SGroup`/`ZGroup` static helpers); `BaseCommand` setters and service-field writes across `src/test` / `dyn/test`; `isXGroup` usage; `src/jmh/` usage of `BaseCommand` / `SGroup` / `GGroup` / `RequestHandler`; test-tree `[({]` helper calls; programmatic verification of all 253 `--tests` occurrences (45 unique classes, 44 method filters) and all 52 cited plan line anchors. **Static review only — no `./gradlew` run, no test executed, no file other than this plan modified; this section is the only change.**

## Resolved verification (round 3 findings)

| Finding | Resolved? | Evidence (revised plan location) |
|---|---|---|
| R3-N1 | **Partial** | D13 public factory + delegate rule + Task 8/9 split (`:29, :69, :77, :240-247, :433-447, :1002, :1080-1094, :1344, :1357, :1367-1368`). Three breaks remain: `shardContext(short)` dropped `byPassGetSet != null \|\|` (R4-N1); `servicesSnapshot()` in `static` `BlockingZSet.onZSetSaved` / `BlockingList.setReplyIfBlockingListExist` does not compile (R4-N3 a); `setReplyIfBlockingListExist` has no `slot` and receives `baseCommand == null` (R4-N3 c); inventory `:149` still says Task 9 (R4-N11) |
| R3-N2 | **Partial** | `ShardOpts` record + nine `ShardStorage` signatures + `(ShardContext, ShardOpts, ...)` helper overloads + `R1` allowlist (`:376, :390-402, :1041-1065, :1302-1310, :1365-1377`). Task 9's `BlockingList:477/:523` (`:1436`) passes the pusher's `opts` instead of overriding `socket` with `promise.socket()`, breaking Bug 96.4 (`BlockingListTest.groovy:328-331`) — R4-N3 b |
| R3-N3 | Yes (Task 1 fixture snag — R4-N2) | Position 2 stated consistently (`:787, :804, :854, :856, :964, :1543, :1725`) and Java fixture is 3-argument (`:845`), but both Task 1 fixtures reference Task 2 types (`ShardServices`, `ShardFn`, `SlotHub`) — R4-N2 a |
| R3-N4 | Yes | `:1414, :1422, :1444, :1448, :1461` (`@TestOnly static int registeredWaiterCountOnCurrentWorker`) |
| R3-N5 | Yes | `:749-757, :1425` (non-empty source emptied inline in `runOnWorker(src)` before hop 2; dst probed first; `AsyncReply` asserted; minor field-name note in R4-N11) |
| R3-N6 | **Partial** | All 5 lines added (`:1346, :1349, :1370, :1414-1415, :1465`), but `DGroup.dumpBytes` misses `isUseHH` / `slotNumber` (R4-N4 a), and additional unaddressed callers/callees remain in Tasks 4, 8, 9, 10 (R4-N4, R4-N5, R4-N6) |
| R3-N7 | **Partial** | AST rule descends through `CastExpression` / `TupleExpression` / `ClosureListExpression` (`:803-804, :856, :1543`), but Task 1's new Groovy fixture shape `{ ctx -> ... } as ShardFn` passed to `SlotHub.invoke` (`:845`) fails `:compileTestGroovy` in Task 1 because neither `ShardFn` nor `SlotHub` exists until Task 2 (R4-N2 a) |
| R3-N8 | Yes | Worklist over basic blocks, exception-handler empty-stack merges, `LambdaMetafactory`-only filter, `new ClassReader(bytes).accept(classNode, 0)`, 3 fixture shapes, tracker limits, `RequestHandler` in clause 2 (`:378, :775, :779-790, :836-838, :845, :854, :871, :1725, :1736`) |
| R3-N9 | **Partial** | Per-instance snapshot cache added in Task 3 (`:1003, :1027, :1085`) and JMH Step 2b in Task 14 (`:1674-1680`), but `BenchmarkLocalPersistPut` / `BenchmarkLocalPersistGet` never call `BaseCommand.set/get` or `ShardStorage` (R4-N7), and `BaseCommand` has only 1 `@TestOnly` service setter, not 4 (R4-N10) |
| R3-N10 | **Partial** | (a) `:1186`, (b) `:913`, (c) `:1028, :1357` fixed; (d) `servicesSnapshot()` in static context still unfixed at `:1368` and `:1436` (R4-N3 a) |
| R3-N11 | Yes | `public final ByPassGetSet getByPassGetSet()` (`:1002, :1740`); note `BaseCommand.getSlotNumber()` (`BaseCommand.java:255`) still carries `@TestOnly` and needs the same treatment for Task 10 (R4-N5 a) |
| R3-N12 | Yes | Renamed to `for all sources` / `lowers the baselines` (`:814, :843-844`, Tasks 4-11); Task 5 forgot to add `SlotHubCaptureCheckTest.groovy` to `Files:` and `git add` (R4-N8 a) |
| R3-N13 | **Partial** | (a) `DGroup:500` and (b) `HGroup:512-552` dropped from Task 12 (`:1575, :1607`); (c) `\s*[({]` grep fixed (`:855, :1582, :1596, :1670`); (d) `HGroup`'s 21 callers left untouched (`:1476`). Residual: `PGroup` and unchanged delegate files remain in Task 12's deletion list / `git add` (R4-N9) |
| R3-N14 | Yes | Seven `initSlotRuntimeBindings` sites left unchanged (`:304, :1627-1628, :1690`) |
| R3-N15 | **Partial** | (a) 174/31 at `:764, :1704` (stale `~200` left at `:329, :351, :355, :422`); (b) 30 at `:764, :1500` (stale `57` left at `:694`); (c) 3 socket-close hops added (`:40, :765, :1690, :1731`); (d) `of(OneSlot)` dropped (`:429, :939`), per-component resolution (`:430, :940`), null-component `unbound()` (`:431, :929, :969`) — but Task 2's new `SlotHubTest` method (`:912`) forward-references `ShardStorage` (R4-N2 b) |

15 findings: **7 resolved** (N3, N4, N5, N8, N11, N12, N14), **8 partial** (N1, N2, N6, N7, N9, N10, N13, N15), 0 unresolved.

## New findings

### R4-N1: `BaseCommand.shardContext(short slot)` drops Revision 2's `byPassGetSet != null` guard, breaking byPass specs and violating Checklist 6
**Severity:** Blocking
**Evidence:** Plan `:1080-1083` pins:
```java
public ShardContext shardContext(short slot) {
    // byPass / uninitialized path: build a context WITHOUT touching localPersist.oneSlot(slot), which NPEs when oneSlots == null
    return ShardContext.of(localPersist.isOneSlotInitialized(slot) ? localPersist.oneSlot(slot) : null, servicesSnapshot());
}
```
Compare `BaseCommand.java:426-432` (`if (byPassGetSet != null || !localPersist.isOneSlotInitialized(slot)) { return null; }`), `BaseCommand.java:761-762` ("Whether the storage access is bypassed by an in-memory mock. The slots are not touched then, so the slot ownership rules do not apply"), Checklist 6 (`:1727`), and Revision 2's own wrapper (which had `byPassGetSet != null || !localPersist.isOneSlotInitialized(slot)`). Whenever `byPassGetSet != null` AND `localPersist.isOneSlotInitialized(slot)` is true — which holds in all 12 `byPassGetSet` + `crossRequestWorker` test files (e.g. `SGroupTest.groovy:1734-1747`) and any spec running after `prepareLocalPersist` — `shardContext(slot)` fetches the real `OneSlot`, attaches its `ShardOwner`, and resolves its `RequestHandler`. Every `ShardStorage.*` entry point then runs `var o = ctx.owner(); if (o != null) { o.check("ShardStorage.<name>"); }` (`:1069`), throwing `OwnershipViolationException` when the spec thread or a foreign worker calls `set` / `get` / `getCv` / `remove` / `exists` under `byPassGetSet`, and routing stats / `SnowFlake` to the slot's handler instead of `this`. Separately, `BaseCommand.getValueBytesByCv(CompressedValue, SlotWithKeyHash)` (`BaseCommand.java:935-937, 947, 974`) accepts `slotWithKeyHash == null`, so its wrapper cannot call `shardContext(slotWithKeyHash.slot())` unconditionally.
**Required:** Restore `byPassGetSet != null || !localPersist.isOneSlotInitialized(slot)` in `BaseCommand.shardContext(short slot)` (`:1082`):
`return ShardContext.of(byPassGetSet != null || !localPersist.isOneSlotInitialized(slot) ? null : localPersist.oneSlot(slot), servicesSnapshot());`
and state that `BaseCommand.getValueBytesByCv`'s wrapper guards `slotWithKeyHash != null ? shardContext(slotWithKeyHash.slot()) : ShardContext.of(null, servicesSnapshot())`.

### R4-N2: Forward references in Task 1's fixtures and Task 2's `SlotHubTest` break compilation of Tasks 1 and 2
**Severity:** Blocking
**Evidence:**
(a) **Task 1 (`:824, :845`):** `SlotHubCaptureFixture.java` declares a three-argument `invokeAll`-shaped method taking `(Collection<Short>, ShardServices, ShardFn<T>)`, and `SlotHubCaptureGroovyFixture.groovy` (under `src/test/groovy`, compiled by `:compileTestGroovy` per `build.gradle:45`) adds `{ ctx -> <enclosing member> } as ShardFn` passed to `SlotHub.invoke`. Neither `ShardServices`, `ShardFn`, nor `SlotHub` exists until **Task 2** (`:888-891`), so both `:compileTestJava` and `:compileTestGroovy` fail in Task 1.
(b) **Task 2 (`:912`):** `SlotHubTest.'test unbound services fail fast when a storage body needs one'` asserts "that reading `ctx.snowFlake()` through `ShardStorage`'s `require(...)` throws `IllegalStateException`". `ShardStorage` does not exist until **Task 3** (`:999`), where `ShardStorageTest` already has `test unbound services fail fast in shard storage` (`:1026`).
**Required:** (a) In Task 1, have `SlotHubCaptureFixture.java` use fixture-local placeholder types (e.g. `Object` + a fixture-local `@FunctionalInterface`) for its 3-argument `invokeAll` method, and have `SlotHubCaptureGroovyFixture.groovy` use a fixture-local interface + static helper matching the `(short, Object, LocalFn)` + `as LocalFn` shape (added via `--extra-helper-owner` / method name) until Task 12 re-targets both fixtures at the real `SlotHub` / `ShardFn`; (b) In Task 2, narrow `:912` to assert `ShardServices.unbound()` returns null `snowFlake` / `compressStats` / `trainSampleJob`, empty `sampleToTrainList`, and `trainSampleListMaxSize == 0`, leaving the `ShardStorage.require(...)` assertion solely in Task 3 (`:1026`).

### R4-N3: Three compile / Bug 96.4 breaks in `BlockingZSet.onZSetSaved` (Task 8) and `BlockingList.setReplyIfBlockingListExist` (Task 9)
**Severity:** Blocking
**Evidence:**
(a) **Uncompilable `servicesSnapshot()` in `static` methods (R3-N1 / R3-N10 d not applied):** Task 8 `:1368` writes `SlotHub.post(slot, servicesSnapshot(), ...)` inside `static void BlockingZSet.onZSetSaved(SlotWithKeyHash, ShardContext, ShardOpts, DictMap)`, and Task 9 `:1436` writes `SlotHub.post(dstSlot, servicesSnapshot(), ...)` inside `static byte[][] BlockingList.setReplyIfBlockingListExist(...)`. Neither `BlockingZSet` (`BlockingZSet.java:31`) nor `BlockingList` extends `BaseCommand`, and both methods are `static`, so `servicesSnapshot()` does not compile.
(b) **Bug 96.4 regression breaking `BlockingListTest.groovy:328-331`:** Today `BlockingList.java:475-477` and `:521-523` build `new RGroup(null, baseCommand.getData(), promise.socket())` — passing the **blocked waiter's** socket (`promise.socket()`), NOT the pushing client's socket (`baseCommand.getSocket()`). `BlockingListTest.groovy:300-331` (`when: 'move delivery attributes destination write to the blocked waiter socket, not the pusher socket (bug 96.4)'`) explicitly asserts:
```groovy
328:        SocketInspector.createUserDataIfNotSet(waiterSockLeft).getLastLsnBySlot().get((short) 0) > 0L
329:        SocketInspector.createUserDataIfNotSet(pusherSockLeft).getLastLsnBySlot().isEmpty()
330:        SocketInspector.createUserDataIfNotSet(waiterSockRight).getLastLsnBySlot().get((short) 0) > 0L
331:        SocketInspector.createUserDataIfNotSet(pusherSockRight).getLastLsnBySlot().isEmpty()
```
Task 9 `:1436` passes the pusher's `opts` straight to `RGroup.moveDstCallback(ctx, opts, ...)`, attributing the destination write to `pusherSock` instead of `waiterSock` and failing `BlockingListTest` in Task 9's own green set (`:1442`).
(c) **`setReplyIfBlockingListExist` has no `slot` parameter and receives `baseCommand == null`:** `BlockingList.java:419` is `public static byte[][] setReplyIfBlockingListExist(String key, boolean addFirst, byte[][] elementValueBytesArray, BaseCommand baseCommand)` — it takes a `String key`, not a `SlotWithKeyHash`, because each woken `BLMOVE` waiter targets its own `xx.dstSlotWithKeyHash.slot()` (`:472`). Its two `@TestOnly` wrappers (`BlockingList.java:400, 405`, called 15+ times in `BlockingListTest.groovy:137-546`) pass `baseCommand == null`. Converting it into a delegate to `(..., ShardContext, ShardOpts)` (`:1414, :1436`) has no `slot` to pass to `baseCommand.shardContext(short)` and NPEs when `baseCommand == null`.
**Required:** (a) Replace `servicesSnapshot()` with `ctx.services()` in `BlockingZSet.onZSetSaved` (`:1368`) and with `fallback` in `BlockingList.setReplyIfBlockingListExist` (`:1436`). (b) Add `ShardOpts.withSocket(@Nullable ITcpSocket socket)` (returning `new ShardOpts(bypass, isXGroup, big, socket)`) and pass `opts.withSocket(promise.socket())` to `RGroup.moveDstCallback` at `BlockingList:477 / :523`. (c) Pin `setReplyIfBlockingListExist`'s twin to take `(ShardServices fallback, ShardOpts opts)` (no `ShardContext`), with the `BaseCommand` delegate guarding `baseCommand != null ? baseCommand.servicesSnapshot() : ShardServices.unbound()` and `baseCommand != null ? ShardOpts.of(baseCommand) : ShardOpts.empty()`, and update `LGroup.java:953` to pass `servicesSnapshot(), shardOpts()` (or keep calling the `BaseCommand` delegate).

### R4-N4: Task 8 (`DGroup.dumpBytes`) and Task 9 (`RGroup` chain + `BGroup` `asyncCall` sites) omit required `static` conversions and parameters
**Severity:** Blocking
**Evidence:**
(a) **Task 8 `DGroup.dumpBytes` (`:1346, :1370`):** `DGroup.java:500-558` calls two instance methods inside its split-hash branch: `isUseHH(slotWithKeyHash.rawKey())` (`:513`, declared at `:488` reading `localPersist`) and `slot(fieldKey)` (`:531`, `BaseCommand.java:747` reading `this.slotNumber`). Converting `dumpBytes` to `static byte[] dumpBytes(ShardContext, ShardOpts, CompressedValue, SlotWithKeyHash)` does not compile unless `DGroup.isUseHH(String)` (`:488`) becomes `static` (reading `LocalPersist.getInstance()`) and `dumpBytes` takes `short slotNumber` (calling `BaseCommand.slot(fieldKey, slotNumber)`).
(b) **Task 9 `RGroup` chain (`:1416, :1437`):** (i) `RGroup.java:949` `private AsyncReply doBlockWhenMove(...)` is an **instance** method called from inside hop 2 (`RGroup.java:1044`) — leaving it non-static keeps `this` captured inside hop 2 (`:1034`), so `R1` cannot reach 0; (ii) `RGroup.java:919` `private byte[] popFromList(...)` is an **instance** method called by `popFromSource` (`:946`) and `moveOnCurrentWorker` (`:888`) — making `popFromSource` `private static` fails to compile unless `popFromList` also becomes `private static` taking `(ShardContext, ShardOpts, ...)` (updating `:888`); (iii) `:1416` says `moveDstCallback` becomes `private static`, contradicting `:1436` (`BlockingList` calls `RGroup.moveDstCallback(...)` — it must stay package-private `static`); (iv) `:1433` says "Under D8(a) every one of these 15 sites becomes `SlotHub.post`", but `BGroup:1412, 1699, 2097, 2126` (`:1434`) are `asyncCall` sites returning `Promise<Reply>` chained with `.then(...)` and must become `SlotHub.invoke` (11 `SlotHub.post` + 4 `SlotHub.invoke`).
**Required:** In Task 8, add `DGroup.java:488` (`static isUseHH`) and a `short slotNumber` parameter on `DGroup.dumpBytes` (hoisting `final short slotNumberFinal = slotNumber;` at `MGroup:682` and passing `slotNumber` at `DGroup:582` / `MGroup:635`). In Task 9, make `doBlockWhenMove` (`:949`) and `popFromList` (`:919`, updating `:888`) `private static`, keep `moveDstCallback` (`:746`) package-private `static`, and restate `:1433` as 11 `SlotHub.post` + 4 `SlotHub.invoke`.

### R4-N5: Task 10 (`MyRDBVisitorEventListener` + `HGroup`) fails to compile and silently drops list TTL
**Severity:** Blocking
**Evidence:**
(a) **Compile breaks after deleting `lGroup` / `hGroup` (`:1494`):** `MyRDBVisitorEventListener.java` calls `lGroup.slot(key)` (`:77`), `lGroup.slot(fieldKey)` (`:121, :147`), and `hGroup.isUseHH(keyBytes)` (`:106, :131`). Task 10 Step 3 (`:1489-1494`) deletes both fields without replacing any of those five calls: `slotNumber` is not snapshotted (`BaseCommand.getSlotNumber()` at `BaseCommand.java:255-258` is also still `@TestOnly` — needs `@TestOnly` removed per R3-N11), and `HGroup.isUseHH(byte[])` (`HGroup.java:566-576`) is an instance method reading `localPersist` (making it package-private `static` reading `LocalPersist.getInstance()` keeps `HGroupTest.groovy:130, 135, 140, 145`'s `hGroup.isUseHH(keyBytes)` valid).
(b) **Compile break in `HGroup.saveRedisHashKeys` (`:1492`):** `HGroup.java:519-521` computes `var slotWithKeyHash = slot(keysKey);` using `this.slotNumber` and takes `long expireAt`. The static overload sketched at `:1492` (`HGroup.saveRedisHashKeys(ctx, opts, rhk, key)`) lacks `short slotNumber` (or precomputed `SlotWithKeyHash` for `keysKey`) and `long expireAt` (needed for the instance wrapper `:519` to delegate to it; same `long expireAt` for `HGroup.saveRedisHH` at `:552`).
(c) **Dropped list TTL (`:1492`):** `MyRDBVisitorEventListener.java:102` calls `LGroup.saveRedisList(rl, slotWithKeyHash, lGroup, dictMap, ttl)` (5-arg overload preserving Bug 97.1's list-TTL fix). Plan `:1492` sketches `:101` as `LGroup.saveRedisList(rl, slotWithKeyHash, ctx, opts, dictMapFinal)` — silently dropping `ttl`.
(d) **Unnecessary `this` capture of `MyRDBVisitorEventListener` (`:1490, :1492`):** Reading field `this.opts` directly inside the 10 lambdas captures `this` (`MyRDBVisitorEventListener`), carrying mutable parse-thread fields (`listAccumulator`, `promises`, counters) across the shard boundary (even though `R1` stops flagging once `lGroup`/`hGroup` are removed), contradicting `:1491`'s hoisting of `dictMapFinal`.
**Required:** Remove `@TestOnly` from `BaseCommand.getSlotNumber()` (`:255`) in Task 3; snapshot `this.slotNumber = lGroup.getSlotNumber()` in `MyRDBVisitorEventListener` and use `BaseCommand.slot(key, slotNumber)` / `BaseCommand.slot(fieldKey, slotNumber)`; make `HGroup.isUseHH(byte[])` (`HGroup.java:566`) package-private `static`; add `short slotNumber, long expireAt` to static `HGroup.saveRedisHashKeys` (and `long expireAt` to static `HGroup.saveRedisHH`, plus convenience default-expire overloads); pass `ttl` in `:101`'s `LGroup.saveRedisList` call; and hoist `final ShardOpts optsLocal = this.opts;` before each hand-off.

### R4-N6: Narrowing `@VisibleForTesting` helpers to `private static` breaks existing tests in Task 4 and Task 8
**Severity:** Medium
**Evidence:**
(a) **Task 4 (`:1130, :1152`):** changes `RGroup.randomKeyInBucket` (`RGroup.java:347-348`, `@VisibleForTesting String randomKeyInBucket(OneSlot, int, Random)`) to **`private static`**. `src/test/groovy/io/velo/command/RGroupTest.groovy:275` calls `rGroup.randomKeyInBucket(localPersist.oneSlot(slot), 0, new Random()) == null`. Making it `private` violates `AGENTS.md`'s visibility rule and fails `scripts/test_field_access_check.sh --include-methods`.
(b) **Task 8 (`:1347, :1371`):** changes `GGroup.saveRedisGeo` (`GGroup.java:564-565`, `@VisibleForTesting void saveRedisGeo(RedisGeo, SlotWithKeyHash)`) to **`private static` taking `(ShardContext, ShardOpts, ...)`**. `src/test/groovy/io/velo/command/GGroupTest.groovy:880` calls `gGroup.saveRedisGeo(dstRg, sss)`, which is in Task 8's own green set (`:1382`) and fails with `MissingMethodException`.
**Required:** Keep `RGroup.randomKeyInBucket` `@VisibleForTesting static` (package-private static) in Task 4; keep `GGroup.saveRedisGeo(RedisGeo, SlotWithKeyHash)` as a `@VisibleForTesting` instance wrapper delegating to the new `private static` `(ShardContext, ShardOpts, ...)` twin in Task 8 (matching Task 10's `HGroup` pattern).

### R4-N7: Task 14 Step 2b's JMH benchmarks never exercise `BaseCommand`, `ShardStorage`, or `SlotHub`
**Severity:** Medium
**Evidence:** Swept all 11 files under `src/jmh/java/io/velo/jmh/`. `BenchmarkLocalPersistPut.java:177-204` calls `BaseCommand.slot(key, slotNumber)` and `eventloop.submit(() -> ... oneSlot.put(...))`; `BenchmarkLocalPersistGet.java:227-247` calls `BaseCommand.slot(key, slotNumber)` and `eventloop.submit(() -> ... oneSlot.get(...))`. Neither benchmark — nor any other class in `src/jmh/` — calls `BaseCommand.set`, `BaseCommand.get`, `SGroup`, `GGroup`, `RequestHandler`, `ShardStorage`, or `SlotHub`. Additionally, `build.gradle:158-167` configures `me.champeau.jmh` with hardcoded `includes = ['SlotCalc*']`, `iterations = 1`, `fork = 1` and does not wire `-Pjmh.includes` or `-Pjmh.args`. Step 2b (`:1674-1680`) therefore cannot validate the Task 3 wrapper's ≤ 1 % p50 budget.
**Required:** Either add a small JMH benchmark in `src/jmh/java/io/velo/jmh/` driving single-slot `SGroup` / `BaseCommand` `set` + `get` (and note how it is invoked against `build.gradle:158-167`), or replace Step 2b's command with a live `redis-benchmark` / `SGroup` SET+GET measurement against the 1 % budget and record that no existing `src/jmh/` benchmark hits `BaseCommand.set/get`.

### R4-N8: Task 5 omits `SlotHubCaptureCheckTest.groovy` from `Files:` and `git add`, and Tasks 12 / 14 omit `CrossSlotLsnTest` from the regression sets
**Severity:** Medium
**Evidence:**
(a) Task 5 Step 1 (`:1186`) and Step 2 (`:1190`) modify `SlotHubCaptureCheckTest.groovy` to add `test task 5 lowers the baselines` (59/79 → 59/78), but Task 5's `Files:` (`:1181-1183`) and Step 6 `git add` (`:1211`) list only `LocalPersist.java` and `LocalPersistTest.groovy`, leaving `SlotHubCaptureCheckTest.groovy` uncommitted.
(b) Task 8 creates `src/test/groovy/io/velo/CrossSlotLsnTest.groovy` (`:1354, :1403`), which is run in Tasks 8-10, but omitted from Task 12 Step 3 (`:1590`) and Task 14 Step 1 (`:1662`).
**Required:** Add `src/test/groovy/io/velo/SlotHubCaptureCheckTest.groovy` to Task 5's `Files:` and `git add`; add `--tests "io.velo.CrossSlotLsnTest"` to Task 12 Step 3 and Task 14 Step 1.

### R4-N9: Task 12's deletion list, `git add`, and fixture-spec count are stale
**Severity:** Low
**Evidence:**
(a) `:1572, :1574, :1603` list `PGroup.java:372, 382, 413, 496` as `BaseCommand` overloads deletable in Task 12 — all four are `private` instance methods taking no `BaseCommand` (`PGroup.java:372, 382, 413, 496`), already converted in-place in Tasks 7-8.
(b) `:1573` declares every `BaseCommand` overload in `LGroup`, `SGroup`, `ZGroup`, `BlockingList`, and `BlockingZSet` permanent (kept as delegates), yet `:1572` and `:1603` still list all five files plus `MyRDBVisitorEventListener.java` in `Files:` and `git add` (only `BGroup.java`'s three `private static` helpers `:1735, 2157, 2191` are actually deletable, if not already converted in-place in Task 9).
(c) `:1586` says "The nine fixture specs in `SlotHubCaptureCheckTest` that read the Java fixture keep their names" — Task 1 Step 1 (`:829-838`) defines **10** `test java fixture ...` specs plus `test do sth in slots aggregator position is exempt` (`:842`). Once `LocalPersist.doSthInSlots` is deleted in Task 12 and `SlotHubCaptureFixture.java` drops its call to it (`:1577`), `:842` has nothing left to scan unless Task 12 either deletes `:842` or tests a fixture-local `doSthInSlots` stub via `--extra-helper-owner`.
**Required:** Clean up Task 12's `Files:` and `git add`, fix "nine" → "ten", and state the fate of `test do sth in slots aggregator position is exempt` in Task 12.

### R4-N10: Stale `BaseCommand` setter count in Task 3's snapshot-cache specification
**Severity:** Low
**Evidence:** Task 3 (`:1003`) says `servicesSnapshotCache` is invalidated in `resetContext` (`:159`), `from` (`:378`), `init` (`:405`) and "the **four `@TestOnly` service setters**". `BaseCommand.java` declares only **one** `@TestOnly` service setter: `setSnowFlake(SnowFlake)` (`:270`). `compressStats`, `trainSampleJob`, `sampleToTrainList`, and `trainSampleListMaxSize` have no setters (`rg` across `src/test` / `dyn/test` shows only `BaseCommandTest.groovy:231` mutating `c.snowFlake = null`, which calls `setSnowFlake`). `init(RequestHandler, Request)` (`:463-464`) delegates to `init(RequestHandler)` (`:406`), so it inherits the invalidation automatically.
**Required:** Replace "the four `@TestOnly` service setters" with "`setSnowFlake` (`:270`)".

### R4-N11: Residual stale lines carried forward from Revisions 1 and 2
**Severity:** Low
**Evidence:**
- `:149`: Per-site inventory table still assigns `BlockingZSet.java:384` to Task **9** (moved to Task **8** at `:240-247`).
- `:265-266`: Command Path Audit still says `SlotHub.post` for `SocketInspector.onDisconnect` and `DictMap.storeDict` (changed to `SlotHub.invoke` + `.whenException(...)` in R2-N7 / Task 6 `:1246, :1251`).
- `:329, :351, :355, :422`: still say "roughly 200" / "~200" (corrected to 174 call sites in 31 files at `:764, :1704`).
- `:694`: `HGroupTest` still says **57** (corrected to 30 feature methods at `:764, :1500`).
- `:845`: "The Groovy fixture gains a **fourth** shape" — Task 1 Step 1 (`:839-841`) defines **three** Groovy fixture specs.
- `:873`: "`ShardOpts` does not exist before Task **2**" — `ShardOpts` is created in Task **3** (`:1000`).
- `:985`: Task 2 Step 5 still says "both `ShardContext.of` factories covered" (`of(OneSlot)` was dropped at `:939`).
- `:1284`: Task 7 Files says `readBitopSourceValues` takes `ShardContext` (omits `ShardOpts`; Step 3 `:1303` includes it).
- `:1425`: `RGroupMoveChainThreadTest` says `with isCrossRequestWorker = true` — `isCrossRequestWorker` is `protected` (`BaseCommand.java:295`) and the public setter is `setCrossRequestWorker(boolean)` (`:307`), so the Groovy spec should write `rGroup.crossRequestWorker = true` (as `SGroupTest.groovy:1737` does) to stay clean under `test_field_access_check.sh`.
**Required:** Update these 9 lines.

## Blind-spot sweep

Swept: every helper method whose visibility or signature changes across Tasks 4–10 (`RGroup.randomKeyInBucket`, `GGroup.saveRedisGeo`, `DGroup.dumpBytes` / `isUseHH`, `HGroup.saveRedisHashKeys` / `saveRedisHH` / `isUseHH`, `LGroup.lmpopOneKey`, `BGroup.readBitopSourceValues` / `storeBitopResult`, `RGroup.moveDstCallback` / `checkDstTypeOnDstWorker` / `popFromList` / `popFromSource` / `doBlockWhenMove` / `pushToDestination`, `BlockingList.setReplyIfBlockingListExist`, `BlockingZSet.onZSetSaved` / `completeIfZSetNotEmpty`, `PGroup.saveHll*` / `getHllWithBytes` / `readHllList`); `MyRDBVisitorEventListener.java` line-by-line for references to `lGroup` / `hGroup` and TTL arguments; `BaseCommand` setters, `getValueBytesByCv(..., null)`, `getSlotNumber()`, `isXGroup`, and test-tree writes to the 5 service fields; all 11 files in `src/jmh/java/io/velo/jmh/` and `build.gradle:158-167`; all 253 `--tests` occurrences across the revised plan body.

- **Not covered by Revision 3, new:** the Bug 96.4 waiter-socket override (`promise.socket()`) in `BlockingList.setReplyIfBlockingListExist` (`BlockingListTest.groovy:328-331`, R4-N3 b); `BaseCommand.shardContext(short)`'s dropped `byPassGetSet != null` guard (R4-N1); `RGroup.doBlockWhenMove` / `popFromList` and `DGroup.isUseHH` / `slot(fieldKey)` and `HGroup.isUseHH` / `slot(keysKey)` / `MyRDBVisitorEventListener` list TTL (R4-N4, R4-N5); `@VisibleForTesting` test callers `RGroupTest.groovy:275` and `GGroupTest.groovy:880` (R4-N6); the fact that `src/jmh/` never exercises `BaseCommand.set/get` (R4-N7).
- **Swept and clean:** `LGroup.lmpopOneKey`, `BGroup.readBitopSourceValues`, `BGroup.storeBitopResult` have no external/test callers and convert cleanly to `private static`; `isXGroup` has no conflicting Groovy/Java callers; all 40 existing test classes in `--tests` resolve (only `CrossSlotLsnTest` was omitted from Tasks 12 and 14 — R4-N8 b).

## Verdict

not safe to execute

Blocking set: R4-N1, R4-N2, R4-N3, R4-N4, R4-N5. Open human rulings remain D4 (A vs B), D6, D7, D8, D11, D12, and D13 (a vs b; delegate rule mandatory). None of R4-N1..R4-N5 changes the architecture — every one is a concrete compile, visibility, or regression defect introduced or left open by Revision 3's edits (a dropped `byPassGetSet != null` guard, Task 1/2 forward references to Task 2/3 types, unfixed static `servicesSnapshot()` + `promise.socket()` + nullable `baseCommand` in `BlockingList`/`BlockingZSet`, and missing static helpers / `slotNumber` / `ttl` in Tasks 8–10). Fixing R4-N1..R4-N11 in Revision 4 should make the plan ready for approval in Round 5 (the 5-round cap), modulo the human rulings.

## Reviewer Recommendations on Open Decisions (D4, D6, D7, D8, D11, D12, D13)

All seven recommendations align with the plan's stated assumptions:

| ID | Topic | Recommended Ruling | Rationale |
|---|---|---|---|
| **D4** | Capture-check ASM substrate & tool shape | **Option (A) + tool shape (a)** | `groovy-5.1.3.jar` already ships shaded `groovyjarjarasm.asm` core + `tree` (reads JDK 21 major-65 class files with zero new dependencies). Option (B) would cause `copyDependencies` (`build.gradle:264-266`) to ship unshaded ASM ≥ 9.5 into production `build/libs/lib/` alongside transitive ASM 9.2/9.4. Independently verified, 74 of 77 Java sites push the lambda directly on the stack and only 1 (`RGroup.randomkey`) spills to a local, so a bounded basic-block worklist on shaded `tree` is low-risk. Standalone `SlotHubCaptureCheck` + shell script + Spock ratchet mirrors `TestFieldAccessCheck`. |
| **D6** | `IndexHandler.asyncRun` / `IndexHandlerPool:134` | **Option (a)** (leave untouched) | `IndexHandler` is a `@BetaExtend` example explicitly placed outside `ShardOwner` (`doc/design/11_multithreading_design.md:142-147`), and `IndexHandlerPool.run` has zero production callers. Keeping `persist/index/` out of Phase 2 keeps the diff strictly focused on slot-worker hand-offs (dead-code removal can be a separate tiny cleanup if desired). |
| **D7** | Remove worker-owned service fields from `BaseCommand` / `RequestHandler` | **Option (b)** (defer to Phase 2b) | Coupled with D12: 174 `prepareLocalPersist` call sites across 31 test files bootstrap without binding `RequestHandler[]`, relying on `BaseCommand.servicesSnapshot()`. Deferring field removal to Phase 2b avoids folding a 31-file test rewrite into an 87-site migration; cross-shard capture is already structurally blocked once `SlotHub` + `R1`/`R2 == 0` land. |
| **D8** | The 20 fire-and-forget `asyncExecute` sites | **Option (a)** (all 20 to `SlotHub.post`) | `BlockingList.setReplyIfBlockingListExist` (`byte[][]`) and `BlockingZSet.onZSetSaved` (`void`) have no promise channel, and `RGroup`'s 3-hop `BLMOVE` chain breaks under `SlotHub.invoke` (`Promise.ofFuture` bounces hop 2 onto the dst reactor, moving `doBlockWhenMove`'s `reactor.delay` off the src worker). Option (a) preserves hop-by-hop reactor semantics and `asyncExecute`'s inline rethrow while upgrading all 20 sites from silent failure to logged + counted (`what` label + counter). The two `asyncRun` sites (`DictMap:193`, `SocketInspector:1087`) remain on `SlotHub.invoke` + `.whenException(...)`. |
| **D11** | `SlotHub.invoke` / `invokeAll` off-reactor contract | **Option (a)** (keep 3-way fallback) | Preserves `OneSlot.asyncCall`/`asyncRun`'s existing inline / `Promise.ofFuture` / non-reactor `SettablePromise` contract so existing off-reactor unit specs (`LocalPersistTest`, `OneSlotTest`, `MGroupTest`, etc.) stay green without a side test migration, while `invokeFuture` / `invokeAllFuture` serve genuine off-reactor callers (`cleanUpAsync`, Phase 3 `topology-writer`). |
| **D12** | Unbound-slot contract on `SlotHub` | **Option (a)** (explicit `ShardServices fallback` + fail-fast `unbound()`) | Required alongside D7(b) so the 31 `prepareLocalPersist` test files keep working through `SlotHub`. Revision 3's per-component resolution (matching `BaseCommand.java:1191-1195`) and null-component `ShardServices.unbound()` (fail-fast `IllegalStateException` in `ShardStorage` instead of a live owner-less `SnowFlake`) make (a) safe until Phase 2b removes the fallback. |
| **D13** | Origin options + retained `BaseCommand` overloads | **Option (a)** (`ShardOpts` record + public factory + delegate rule) | The delegate rule is mandatory under any option: `RESTORE` (`RGroup.java:618-628`) and `BGroupTest` permanently call `BaseCommand`-taking static overloads, and `BlockingZSet.onZSetSaved(BaseCommand)` owns an `asyncExecute` hop (`:384`) that prevents `R2 == 0` unless it delegates to its `ShardContext` twin. One immutable `ShardOpts(bypass, isXGroup, big, socket)` record beats 4 separate parameters (option b) across ~20 helper overloads by turning missing origin options into compile errors rather than silent wrong-store/missing-LSN bugs, and `withSocket(promise.socket())` (per R4-N3 b) cleanly preserves Bug 96.4's waiter-socket attribution. |



---

## Revision 4 — Response to Round 4 (AI agent 1, 2026-12-05)

Every finding below was re-verified against the code at `3b918f16` (HEAD unchanged since Round 4's review) before being folded in. This revision edits the Architecture-adjacent `Target Behavior`, D13, `Current Code Findings`, Tasks 1, 2, 3, 4, 5, 8, 9, 10, 12 and 14, and the Review Checklist (items 20-24); the four review sections above are untouched. **All five Blocking findings are accepted as real defects in Revision 3** — R4-N1, R4-N2 and R4-N3 are defects I introduced in Revision 3 (the dropped `byPassGetSet` guard, the fixture forward references, the static `servicesSnapshot()` / `promise.socket()` / nullable-`baseCommand` trio); R4-N4 and R4-N5 are conversion gaps Revision 3 left open.

| Finding | Resolution | Where |
|---|---|---|
| **R4-N1** (Blocking) | **Accepted — my Revision 3 regression.** `BaseCommand.shardContext(short slot)` now keeps `byPassGetSet != null \|\| !localPersist.isOneSlotInitialized(slot)`, exactly as `workerHandlerForSlot` (`BaseCommand.java:427-428`). Verified: the guard is real, and `BaseCommand.java:761-762` states "the slots are not touched then, so the slot ownership rules do not apply" — so attaching the real slot's `ShardOwner` under byPass would make every `ShardStorage` entry point's `ctx.owner().check(...)` throw in the 12 byPass + cross-slot suites. **Also fixed:** the two nullable-`SlotWithKeyHash` wrappers — `getValueBytesByCv`'s wrapper builds `slotWithKeyHash != null ? shardContext(...) : ShardContext.of(null, servicesSnapshot())`, because the `@TestOnly` overload at `BaseCommand.java:935-937` passes `null` and the body guards on it at `:975`, `:978`, `:984`. Three new `ShardStorageTest` methods guard both halves | Task 3 Files / Step 1 / Step 3; Checklist 21 |
| **R4-N2** (Blocking) | **Accepted.** (a) Task 1's two fixtures no longer name any Task 2 / Task 3 type: `SlotHubCaptureFixture.java` declares a fixture-local `@FunctionalInterface LocalFn<T>` plus `static <T> Object invokeAll(Collection<Short>, Object, LocalFn<T>)` (same owner + name + 3-argument descriptor, crossing function at position 2), and `SlotHubCaptureGroovyFixture.groovy` declares a fixture-local `LocalFn` + `static Object invoke(short, Object, LocalFn)` with `{ ctx -> ... } as LocalFn`. Verified `build.gradle:40-49` compiles `src/test/java` with `:compileTestJava` and `src/test/groovy` + `dyn/test` with `:compileTestGroovy`, so a `ShardServices` / `ShardFn` / `SlotHub` reference would have broken Task 1. Task 12 re-targets both at the real API and deletes the placeholders. (b) Task 2's spec is renamed `test unbound services carry null components` and asserts only `unbound()`'s five components; the `ShardStorage.require(...)` half stays in Task 3's `test unbound services fail fast in shard storage` | Task 1 Step 1; Task 2 Step 1; Task 12 Step 2; Checklist 24 |
| **R4-N3** (Blocking) | **Accepted, all three halves.** (a) `BlockingZSet.onZSetSaved`'s twin passes **`ctx.services()`**, and `BlockingList.setReplyIfBlockingListExist`'s twin takes an explicit `ShardServices fallback` — verified `BlockingZSet.java:31` is `public class BlockingZSet` (not a `BaseCommand`) and both methods are `static`, so an unqualified `servicesSnapshot()` cannot compile. (b) `ShardOpts.withSocket(@Nullable ITcpSocket)` is added in Task 3 and both `BlockingList` move sites pass `opts.withSocket(promise.socket())`; verified `BlockingList.java:476` / `:523` build `new RGroup(null, baseCommand.getData(), promise.socket())` and `BlockingListTest.groovy:301-331` asserts the **waiter's** socket records the LSN while the pusher's stays empty — passing the pusher's `opts` was a Bug 96.4 regression. (c) `setReplyIfBlockingListExist`'s twin takes `(ShardServices fallback, ShardOpts opts)` — **no `ShardContext`** — because `:419` takes a `String key` (each waiter targets its own `xx.dstSlotWithKeyHash.slot()` at `:472`) and the two `@TestOnly` wrappers at `:398-406` (29 `BlockingListTest` call sites) pass `baseCommand == null`; the delegate guards both nulls with `unbound()` / `empty()` | Task 3 Step 3 (`withSocket`); Task 8 Step 3; Task 9 Files / Step 3; Checklist 22 |
| **R4-N4** (Blocking) | **Accepted.** (a) Task 8 converts `DGroup.isUseHH(String)` (`:488`, verified instance, reading only `localPersist`, single caller `:513`) to `static` and gives `dumpBytes` an explicit `short slotNumber` for the `slot(fieldKey)` call at `:531`; the three callers hoist / pass it. (b) Task 9 converts **`doBlockWhenMove`** (`:949`, verified `private AsyncReply`, called from inside hop 2 at `:1044` — a non-static version keeps `this` captured and blocks `R1 == 0`) and **`popFromList`** (`:919`, called by `popFromSource` `:946` **and** `moveOnCurrentWorker` `:888`, which is updated) to `private static`; keeps **`moveDstCallback` package-private `static`** (verified declared `void moveDstCallback(...)` at `:745-746`, package-private, called by `BlockingList` — Revision 3's "private static" would have broken it); and restates the batch as **11 `SlotHub.post` + 4 `SlotHub.invoke`**, because `BGroup:1412, 1699, 2097, 2126` are `asyncCall` sites returning `Promise<Reply>` chained with `.then(...)` (verified in all four methods) | Task 8 Files / Step 3; Task 9 Files / Step 3; Checklist 23 |
| **R4-N5** (Blocking) | **Accepted, all four halves.** (a) Task 3 drops `@TestOnly` from `public short getSlotNumber()` (`:253-258`); Task 10 snapshots `this.slotNumber = lGroup.getSlotNumber()` and replaces `lGroup.slot(key)` (`:77`), `lGroup.slot(fieldKey)` (`:121`, `:147`) with the static `BaseCommand.slot(key, slotNumber)`, and `hGroup.isUseHH(keyBytes)` (`:106`, `:131`) with the new **package-private `static`** `HGroup.isUseHH(byte[])` (`:566`, verified instance reading only `localPersist`; the 18 in-class callers plus `RGroup.java:637` and `HGroupTest.groovy:130, 135, 140, 145` stay valid because a Groovy static call through an instance reference is legal). (b) The two new `HGroup` statics carry `short slotNumber` and `long expireAt` (`saveRedisHashKeys` computes `slot(keysKey)` from `this.slotNumber` at `:519-521`). (c) **`:101` passes `ttl`** — verified `:102` calls the 5-argument `LGroup.saveRedisList(rl, slotWithKeyHash, lGroup, dictMap, ttl)`; Revision 3's sketch dropped it and would have silently lost Bug 97.1's list-TTL fix. (d) every hand-off hoists `final ShardOpts optsLocal = this.opts;` so no lambda reads a listener field | Task 3 Files / Step 1; Task 10 Files / Step 3; Checklist 23 |
| **R4-N6** (Medium) | **Accepted.** (a) Task 4 makes `RGroup.randomKeyInBucket` **`@VisibleForTesting static`**, not `private static` — verified declared `@VisibleForTesting String randomKeyInBucket(OneSlot, int, Random)` at `:347-348` and called by `RGroupTest.groovy:275`. (b) Task 8 adds a `private static` `GGroup.saveRedisGeo(ShardContext, ShardOpts, ...)` twin and keeps the existing `@VisibleForTesting void saveRedisGeo(RedisGeo, SlotWithKeyHash)` (`:564-565`) as an **instance wrapper** — verified `GGroupTest.groovy:880` calls it and `GGroupTest` is in Task 8's own green set | Task 4 Files / Step 3; Task 8 Files / Step 3; Checklist 23 |
| **R4-N7** (Medium) | **Accepted — Revision 3's Step 2b was not executable.** Verified: `BenchmarkLocalPersistPut.java:179, 195` and `BenchmarkLocalPersistGet.java:181, 197, 229, 238` call only `BaseCommand.slot(...)` and `oneSlot.put` / `oneSlot.get` — **no** class in `src/jmh/` touches `BaseCommand.set` / `get` / `SGroup` / `RequestHandler` / `ShardStorage` / `SlotHub`; and `build.gradle:158-167` hardcodes `includes = ['SlotCalc*']`, `iterations = 1`, `fork = 1` with no `-Pjmh.*` wiring. Task 14 now **creates `src/jmh/java/io/velo/jmh/BenchmarkBaseCommandSetGet.java`** (driving single-slot `BaseCommand.set` + `get`) and **modifies `build.gradle:158-167`** so `includes` / `iterations` / `fork` honour `-Pjmh.includes` / `-Pjmh.iterations` / `-Pjmh.fork`. A benchmark-harness change, **not** a new dependency (`me.champeau.jmh` and `jmhVersion = '1.36'` are already declared). The benchmark must be committed **before** Task 3 so pre- and post-numbers come from the same code | Task 14 Files / Step 2b / Step 5; Checklist 20 |
| **R4-N8** (Medium) | **Accepted.** (a) `SlotHubCaptureCheckTest.groovy` added to Task 5's `Files:` and Step 6 `git add` (verified: Revision 3's Step 1 added `test task 5 lowers the baselines` but neither list mentioned the file). (b) `--tests "io.velo.CrossSlotLsnTest"` added to **both** Task 12 Step 3 and Task 14 Step 1 (verified: it appeared in Tasks 8, 9, 10 only) | Task 5 Files / Step 6; Task 12 Step 3; Task 14 Step 1 |
| **R4-N9** (Low) | **Accepted, all three halves.** (a) `PGroup.java:372, 382, 413, 496` removed from Task 12's deletion list and `git add` — verified all four are `private` **instance** methods taking no `BaseCommand` (`saveHll`, `saveHllBytes`, `getHllWithBytes`, `readHllList`), converted in place in Tasks 7-8. (b) Task 12's `Files:` and `git add` trimmed to the three actually-deletable `private static` `BGroup` helpers (`:1735, 2157, 2191` — verified `private static`; `:1511, 1778, 2251` are `@VisibleForTesting static`); `LGroup` / `SGroup` / `ZGroup` / `BlockingList` / `BlockingZSet` / `MyRDBVisitorEventListener` dropped from both lists because they hold permanent delegates or in-place conversions. (c) "nine fixture specs" → **ten** (verified: Task 1 Step 1 lists ten `test java fixture ...` specs), and `test do sth in slots aggregator position is exempt` is **deleted** in Task 12 with the `doSthInSlots` position-1 exemption left in the tool | Task 12 Files / Step 2 / Step 5 |
| **R4-N10** (Low) | **Accepted.** Verified `BaseCommand`'s `@TestOnly` setters are `setCmd` (`:135`), `setData` (`:141`), `setSocket` (`:147`), `setRequestHandler` (`:245`), `setSnowFlake` (`:270`), `setByPassGetSet` (`:756`); of the five snapshot components only `setSnowFlake` exists. "the four `@TestOnly` service setters" replaced with `setSnowFlake` (`:270`), plus a note that `init(RequestHandler, Request)` (`:463-464`) inherits the invalidation from `init(RequestHandler)` (`:406`) | Task 3 Files |
| **R4-N11** (Low) | **7 of 9 items accepted; 2 refuted as stale citations.** Accepted: `:149` inventory now assigns `BlockingZSet:384` to Task **8**; `:265-266` Command Path Audit now says `SlotHub.invoke` + `.whenException(...)` for `SocketInspector.onDisconnect` and `DictMap.storeDict`; `:329, :351, :355, :422` "roughly 200" → 174 call sites in 31 files; `:694` `HGroupTest` 57 → 30; `:845` "fourth shape" → "third shape"; `:873` `ShardOpts` is created in Task **3**, not Task 2; `:1425` `isCrossRequestWorker = true` → `rGroup.crossRequestWorker = true` (verified `isCrossRequestWorker` is `protected` at `:295`, the public setter is `:307`, and `SGroupTest.groovy:1737` is the precedent). **Refuted with evidence:** `:985` already read "the single `ShardContext.of(@Nullable OneSlot, ShardServices)` factory" (fixed in Revision 3, before Round 4 was written), and `:1284` already read "`readBitopSourceValues` becomes `private static` taking `(ShardContext, ShardOpts, ...)`" — Round 4 cited pre-Revision-3 text for both | Inventory; Command Path Audit; D5 / D7 / D12; Current Code Findings; Task 1 Step 1; Task 1 Step 5; Task 9 Step 1 |

### Round 3 partials closed in this revision

| Round 3 finding | Status after Revision 4 | Where |
|---|---|---|
| **R3-N1** (Blocking) | **Closed** — the public `BaseCommand.shardContext(short)` factory exists, keeps the byPass guard (R4-N1), and every retained `BaseCommand`-taking overload is a delegate, so `BlockingZSet:384`'s hop is gone in Task 8 and `R2` reaches 0 | Task 3 Step 3; Task 8 Step 3; Task 9 Files; Checklist 19, 21 |
| **R3-N2** (Blocking) | **Closed** — `ShardOpts` carries `bypass` / `isXGroup` / `big` / `socket` into every `ShardStorage` signature and every helper overload, and `withSocket` covers the one site that must override the socket (R4-N3 b) | D10 / D13; Task 3 Step 3; Tasks 4, 7-10 Step 3; Checklist 17, 22 |
| **R3-N6** (Medium) | **Closed** — the five missing caller lines are in their owning task's `Files:` and `git add`, and the two same-worker `dumpBytes` callers now also pass `slotNumber` (R4-N4 a) | Task 8 Files / Step 3; Task 9 Files / Step 3 |
| **R3-N7** (Medium) | **Closed** — the AST rule descends through `CastExpression` and the Groovy fixture carries the `as LocalFn` shape (R4-N2 a made it compilable in Task 1) | TDD strategy §Groovy; Task 1 Step 1; Task 11 Step 3 |
| **R3-N9** (Medium) | **Closed** — the snapshot cache is in Task 3 with the correct invalidation set (R4-N10) and the budget check now uses a benchmark that actually exercises `BaseCommand.set` / `get` (R4-N7) | Task 3 Files; Task 14 Files / Step 2b; Checklist 20 |
| **R3-N10** (Low) | **Closed** — (a), (b), (c) were fixed in Revision 3; (d) `servicesSnapshot()` in a static context is resolved by `ctx.services()` / an explicit `fallback` parameter (R4-N3 a) | Task 2 Step 1; Task 3 Step 1; Task 5 Step 1; Task 8 Step 3; Task 9 Files |
| **R3-N13** (Low) | **Closed** — `DGroup:500` and `HGroup:512-552` are out of Task 12, the `[({]` grep is in place, and Task 10 only adds two statics; the residual `PGroup` / delegate-file entries are cleaned up (R4-N9) | Task 10 Files / Step 3; Task 12 Files / Step 1 / Step 4 / Step 5; Task 14 Step 2 |
| **R3-N15** (Info) | **Closed** — 174/31 and 30 are now consistent everywhere (R4-N11), the three socket-close hops are out of scope, `of(OneSlot)` is dropped, `ShardContext.of` resolves per component, and `unbound()` carries null components | D12; Out of scope; Current Code Findings; Task 2 Step 3 |

### Verification of this revision's own numbers

All re-run at `3b918f16`, read-only, no Gradle:

```text
$ git log --oneline -1                                                                       # 3b918f16 (unchanged)
$ sed -n '427,428p' src/main/java/io/velo/BaseCommand.java                                  # if (byPassGetSet != null || !localPersist.isOneSlotInitialized(slot))
$ sed -n '761,762p' src/main/java/io/velo/BaseCommand.java                                  # "the slot ownership rules do not apply"
$ rg -n '@TestOnly' -A2 src/main/java/io/velo/BaseCommand.java | rg 'public void set'        # 135 141 147 245 270 756
$ rg -n 'public short getSlotNumber|protected boolean isCrossRequestWorker|public void setCrossRequestWorker' \
      src/main/java/io/velo/BaseCommand.java                                                # 255 / 295 / 307
$ sed -n '40,49p' build.gradle                                                              # test { java srcDirs=['src/test/java'] groovy srcDirs=['src/test/groovy','dyn/test'] }
$ sed -n '158,167p' build.gradle                                                            # jmh { iterations=1 fork=1 includes=['SlotCalc*'] }
$ rg -n 'BaseCommand|SGroup|GGroup|RequestHandler|oneSlot\.(put|get)' \
      src/jmh/java/io/velo/jmh/BenchmarkLocalPersistPut.java src/jmh/java/io/velo/jmh/BenchmarkLocalPersistGet.java  # only BaseCommand.slot + oneSlot.put/get
$ rg -n 'public class BlockingZSet|public static byte\[\]\[\] setReplyIfBlockingListExist|setReplyLPushIfBlockingListExist|setReplyRPushIfBlockingListExist' \
      src/main/java/io/velo/command/BlockingZSet.java src/main/java/io/velo/command/BlockingList.java  # 31 / 419 / 400 / 405
$ rg -n 'new RGroup\(null, baseCommand.getData\(\), promise.socket\(\)\)' src/main/java/io/velo/command/BlockingList.java  # 476 523
$ rg -c 'setReplyIfBlockingListExist|setReplyLPushIfBlockingListExist|setReplyRPushIfBlockingListExist' \
      src/test/groovy/io/velo/command/BlockingListTest.groovy                                # 29
$ rg -n 'boolean isUseHH|byte\[\] dumpBytes|var sFieldKey = slot\(' src/main/java/io/velo/command/DGroup.java   # 488 / 500 / 531
$ rg -n 'private AsyncReply doBlockWhenMove|private byte\[\] popFromList|private byte\[\] popFromSource|private boolean checkDstTypeOnDstWorker|^    void moveDstCallback' \
      src/main/java/io/velo/command/RGroup.java                                             # 949 / 919 / 944 / 911 / 745
$ rg -n 'asyncCall\(\(\) ->' src/main/java/io/velo/command/BGroup.java                    # 1412 1699 2097 2126
$ rg -n 'lGroup\.slot\(|hGroup\.isUseHH\(|LGroup\.saveRedisList\(rl, slotWithKeyHash, lGroup, dictMap, ttl\)' \
      src/main/java/io/velo/command/MyRDBVisitorEventListener.java                          # 77 106 121 131 147 / 102
$ rg -n 'boolean isUseHH\(byte\[\] keyBytes\)|var slotWithKeyHash = slot\(keysKey\)' src/main/java/io/velo/command/HGroup.java  # 566 / 521
$ rg -n 'randomKeyInBucket|saveRedisGeo\(' src/test dyn/test                               # RGroupTest.groovy:275 / GGroupTest.groovy:880
$ rg -n '@VisibleForTesting' -A2 src/main/java/io/velo/command/RGroup.java src/main/java/io/velo/command/GGroup.java | rg 'randomKeyInBucket|saveRedisGeo'  # 347 / 564
$ rg -n 'private void saveHll|private void saveHllBytes|private HllWithBytes getHllWithBytes|private ArrayList<HyperLogLog> readHllList' \
      src/main/java/io/velo/command/PGroup.java                                             # 372 382 413 496 (all private instance)
$ rg -c 'test java fixture' docs/plans/2026-12-04-thread-ownership-phase2-plan.md           # 10 specs in Task 1 Step 1
```

The `R2` / `R1` chains are **unchanged** by Revision 4 — every fix is a signature, visibility, guard or file-list correction, not a change in how many hand-off sites a task migrates. `R2`: 87 → 79 → 78 → 67 → 54 → 33 → 18 → 8 → 1 → 0; `R1`: 62 → 59 → 59 → 59 → 46 → 25 → 10 → 0 → 0 → 0.

### What this revision does not do

- It does **not** resolve D1-D13. D4 (ASM option A vs B), D6, D7, D8, D11, D12 and D13 (`ShardOpts` record vs four explicit parameters; the delegate rule) still need a human ruling; D1-D3 proceed on the stated assumptions. **D13's delegate rule is not optional under any option.**
- It does not touch the design doc; the D7 scope reduction and the D8 / D11 / D12 / D13 deviations are recorded here for a ruling.
- It does not verify anything that needs a build. The two forward references R4-N2 found are compile-time facts read from `build.gradle:40-49` and the task ordering, not runtime claims; the same is true of R4-N3 a's JLS-level `servicesSnapshot()` failure. What remains unproven without a build is the **worklist** attribution's behaviour on the two new R3-N8 fixture shapes and the measured `R1` / `R2` baselines — Task 1 Step 5 still requires the tool to reconcile with the inventory before Task 4 runs.
- It does not measure the benchmark. Task 14 Step 2b requires the `BenchmarkBaseCommandSetGet` numbers, and the benchmark must be committed before Task 3 so the comparison is like-for-like; if the 1 % budget is missed, the fix belongs in Task 3.
- It does not re-verify Round 4's own arithmetic beyond the `R2` / `R1` chains (unchanged) and the fixture-spec count (10, verified). Round 4's sweep reported 253 `--tests` occurrences and 52 cited anchors; Revision 4 adds 4 new spec names (`test shard context factory returns a null slot under by pass`, `test get value bytes by cv with a null slot with key hash`, `test base command exposes the slot number`, `test unbound services carry null components`) and one new class (`io.velo.jmh.BenchmarkBaseCommandSetGet`), and drops one (`test unbound services fail fast when a storage body needs one`, renamed) plus `test do sth in slots aggregator position is exempt` in Task 12.

---

# Plan Review — Round 5
Date: 2026-12-06
Reviewer: AI agent 2
Plan under review: `docs/plans/2026-12-04-thread-ownership-phase2-plan.md` (revision 4, commit `3b918f16`)
Method: independent Stage 0 re-reads of `docs/plans/2026-12-02-thread-ownership-model-design.md`, `docs/plans/2026-12-03-thread-ownership-phase1-plan.md` (validation status), `doc/design/11_multithreading_design.md`, `AGENTS.md`, `build.gradle`, `config.groovy`, `scripts/test_field_access_check.sh`, `src/main/java/io/velo/tools/TestFieldAccessCheck.java`, `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy`, `src/jmh/java/io/velo/jmh/BenchmarkLocalPersistPut.java`, `BenchmarkLocalPersistGet.java`, and every production/test file touched by Revision 4 (`BaseCommand`, `BlockingList`, `BlockingZSet`, `BGroup`, `CGroup`, `DGroup`, `GGroup`, `HGroup`, `IGroup`, `LGroup`, `MGroup`, `MyRDBVisitorEventListener`, `PGroup`, `RGroup`, `SGroup`, `ZGroup`, `BlockingListTest`, `BGroupTest`, `HGroupTest`, `BaseCommandTest`), plus a full `--tests` and caller blind-spot sweep (static review only — no Gradle run).

## Resolved verification (round 4 findings)

| Finding | Resolved? | Evidence (revised plan location) |
|---|---|---|
| **R4-N1** (Blocking) | **Partial** | Task 3 Step 1 (`:1031-1032`) and Step 3 (`:1095-1113`), plus Checklist 21 (`:1792`), restore `byPassGetSet != null \|\|` in `BaseCommand.shardContext(short)` and guard nullable `SlotWithKeyHash` in `getValueBytesByCv`. **Leftover:** D13 option (a) (`:442`) was not updated and still omits `byPassGetSet != null \|\|` (see `R5-N6`); `:1106` / `:1792` say "Two wrappers" while only one `ShardStorage` wrapper (`getValueBytesByCv`) takes a nullable `SlotWithKeyHash` (`R5-N7`); and `:1084` / `:1106` / `:1113` cite `BaseCommand.java:975` instead of `:974` for `compressStatsForSlot`. |
| **R4-N2** (Blocking) | **Yes** (minor note) | Task 1 Step 1 (`:847-850`) replaces Task 2/3 types in both fixtures with fixture-local `LocalFn` placeholders; Task 2 Step 1 (`:917`) narrows the spec to `test unbound services carry null components` without naming `ShardStorage`; Task 12 Step 2 (`:1632`) re-targets both fixtures at the real `SlotHub` / `ShardFn`; Checklist 24 (`:1795`) records the invariant. Minor doc glitch: `:849` mentions `--extra-helper-owner` for the Groovy fixture while `scanGroovySources` (`:862`) takes no such parameter (`R5-N7`). |
| **R4-N3** (Blocking) | **Partial** | (a) Task 8 Step 3 (`:1397`) uses `ctx.services()` in `BlockingZSet.onZSetSaved` and Task 9 (`:1443-1451`, `:1477-1479`) gives `BlockingList.setReplyIfBlockingListExist` an explicit `(ShardServices fallback, ShardOpts opts)` twin; (b) Task 3 (`:1077`) adds `ShardOpts.withSocket` and Task 9 (`:1477-1478`) passes `opts.withSocket(promise.socket())` (preserving Bug 96.4); (c) the `BaseCommand` delegate (`:1445-1449`) null-guards both arguments. **Leftovers:** Task 9 `Files:` (`:1452`) still says `LGroup.java:953` passes `shardContext(slot) + shardOpts()` (contradicting `:1480`), and `:1509` still `git add`s `LGroup.java` (`R5-N3`); Revision 4's line citations for `new RGroup(...)` in `BlockingList.java` (`:2593`, `:2633`) are off (`:476` / `:523` instead of `:475` / `:521`, see `R5-N5`). |
| **R4-N4** (Blocking) | **Partial** | (a) Task 8 (`:1375`, `:1399`) makes `DGroup.isUseHH(String)` static and adds `short slotNumber` to `DGroup.dumpBytes`; (b) Task 9 (`:1453-1457`, `:1474-1481`) restates the batch as 11 `post` + 4 `invoke`, keeps `moveDstCallback` package-private `static`, and converts `popFromList` (updating `moveOnCurrentWorker:888`) and `doBlockWhenMove`. **New/remaining defects:** Task 8 Step 3 (`:1401`) omits the 5th arg `slotNumberFinal` at `MGroup:682`; Task 9 (`:1454`) gives `doBlockWhenMove` two unused parameters `(ShardServices, ShardOpts)` while omitting its two other callers `RGroup.java:977` and `:989` (`R5-N3`); and Task 9 (`:1456-1457`) + Revision 4 (`:2638`) cite wrong `RGroup.java` line numbers (`:944` / `:911` / `:745` instead of `:937` / `:906` / `:746`, see `R5-N5`). |
| **R4-N5** (Blocking) | **Partial** | Task 3 (`:1007`, `:1033`) drops `@TestOnly` from `getSlotNumber()`; Task 10 (`:1519-1520`, `:1534-1538`) snapshots `slotNumber`, makes `HGroup.isUseHH(byte[])` static, gives the `HGroup` statics `slotNumber` + `expireAt`, passes `ttl` at `:101`, and hoists `optsLocal`. **Leftovers:** `:1537` (`:126` / `:153`) reads field `slotNumber` directly inside the lambda (`this` capture of `MyRDBVisitorEventListener`), and `HGroup.java:529, 559` read instance field `dictMap` which static twins cannot access (`R5-N3`). |
| **R4-N6** (Medium) | **Yes** | Task 4 (`:1158`, `:1180`) makes `RGroup.randomKeyInBucket` `@VisibleForTesting static`; Task 8 (`:1376`, `:1400`) keeps `@VisibleForTesting void GGroup.saveRedisGeo(RedisGeo, SlotWithKeyHash)` as an instance wrapper over a new `private static` twin; Checklist 23 (`:1794`) records both. |
| **R4-N7** (Medium) | **Partial** | Task 14 (`:1704-1705`, `:1722-1730`) replaces the non-executable `BenchmarkLocalPersist*` check with `BenchmarkBaseCommandSetGet.java` + `build.gradle:158-167` `-Pjmh.*` wiring. **New defects:** Task 14 `Files:` creates files that `:1704` & `:1730` say *"must be committed before Task 3 runs"*, Step 6 `git add` (`:1744`) omits both files, and the `:1726` `BaseCommand.mockAGroup()` harness sketch does not initialize a `OneSlot` / `RequestHandler` / `ShardOwner` (`R5-N4`). |
| **R4-N8** (Medium) | **Yes** | Task 5 `Files:` (`:1212`) and Step 6 `git add` (`:1240`) now include `SlotHubCaptureCheckTest.groovy`; Task 12 Step 3 (`:1636`) and Task 14 Step 1 (`:1710`) both include `--tests "io.velo.CrossSlotLsnTest"`. |
| **R4-N9** (Low) | **Partial** | Task 12 (`:1618-1620`, `:1632`, `:1649`, `:1653`) drops `PGroup` and the permanent-delegate files from `Files:` and `git add`, deletes `test do sth in slots aggregator position is exempt`, and updates `:1632` to "ten". **Leftovers:** `:1618` contradicts itself on `BGroup:1735, 2157, 2191` ("converted in place in Tasks 7-9" vs "the only three methods this task may delete") and misses their same-worker callers (`R5-N2`); `:1623` still says *"keeping the same nine shapes"* (`R5-N7`). |
| **R4-N10** (Low) | **Yes** | Task 3 `Files:` (`:1008`) and Checklist 20 (`:1791`) restrict `@TestOnly` cache invalidation to `setSnowFlake` (`BaseCommand.java:270`) and note `init(RequestHandler, Request)` inherits invalidation from `init(RequestHandler)`. |
| **R4-N11** (Low) | **Yes** (refutation refuted) | All 9 items are fixed in Revision 4: `:149`, `:265-266`, `:329/:351/:355/:422`, `:694`, `:845`, `:878`, `:990`, `:1313`, `:1466`. **Note on Agent 1's two refutations (`:2601`):** Revision 3 literally contained `"and both ShardContext.of factories covered"` at `:985` and `"readBitopSourceValues becomes private static taking ShardContext"` at `:1284` — both were edited in Revision 4 (now `:990` and `:1313`), not Revision 3. Both are clean now (`R5-N5`). |

## New findings

### R5-N1: Compile-order forward reference in Task 7 (`LGroup.lmpopOneKey` → `LGroup.saveRedisList`) and missed `PGroup` instance calls in Tasks 7 & 8
**Severity:** Blocking
**Evidence:**
- `src/main/java/io/velo/command/LGroup.java:656-680` (`lmpopOneKey`) calls the instance method `saveRedisList(rl, slotWithKeyHash, dictMap);` at **`:675`** (`private void saveRedisList(...)` at `LGroup.java:466-468`, which delegates to `saveRedisList(rl, slotWithKeyHash, this, dictMap)`). Task 7 (`:1315`, `:1334`) converts `lmpopOneKey` to `private static` taking `(ShardContext, ShardOpts, ...)` and rewrites only `getCv` / `getValueBytesByCv`, while `LGroup.saveRedisList`'s `(ShardContext, ShardOpts, ...)` overload is not added until **Task 8** (`:1377`). In Task 7, a `private static lmpopOneKey` cannot call the instance `saveRedisList` or read `this.dictMap`, and no `ShardContext` overload exists yet — Task 7 fails `:compileJava`.
- `src/main/java/io/velo/command/PGroup.java:496-506` (`readHllList`, converted to `private static` in Task 7, `:1337`) calls `getHll(one.slotWithKeyHash())` at **`:500`**, where `getHll` (`PGroup.java:440-442`) is a `private` **instance** method (`return getHllWithBytes(s).hll();`). Task 7 does not mention `getHll`.
- `src/main/java/io/velo/command/PGroup.java:639-656` (`pfmerge` dst lambda, migrated in Task 8, `:1402`) calls `mergeHllInto(dstHll, hll)` at **`:652`**, where `mergeHllInto` (`PGroup.java:483-487`) is a `private` **instance** method. Leaving `mergeHllInto` non-static keeps `this` captured inside `PGroup:639`'s lambda, so Task 8's `R1 == 0` check for `PGroup` fails.

**Required:**
1. Move `LGroup.saveRedisList`'s `(ShardContext, ShardOpts, ...)` overloads + delegates (`LGroup.java:440, 447`) from Task 8 into Task 7 (same pattern R2-N5 used for `BlockingZSet` / `BGroup:2251`), and pass `DictMap.getInstance()` (or a `DictMap` arg) inside `lmpopOneKey` at `:675`.
2. In Task 7, either make `PGroup.getHll` (`:440`) `private static` taking `(ShardContext, ShardOpts, SlotWithKeyHash)` or inline `getHllWithBytes(ctx, opts, one.slotWithKeyHash()).hll()` at `PGroup.java:500`.
3. In Task 8, add `PGroup.java:483` to `Files:` and make `mergeHllInto` `private static`.

### R5-N2: Task 9 / Task 12 contradiction on `BGroup:1735, 2157, 2191`, missed same-worker callers, and `popMpopReply` instance wrapper capture
**Severity:** Blocking
**Evidence:**
- `src/main/java/io/velo/command/BGroup.java:1735` (`private static Reply popMpopReply(BaseCommand, DictMap, ...)`) is called by the instance wrapper `private Reply popMpopReply(...)` at **`:1719-1722`**, which is called by **both** same-worker `BGroup.java:1619` and cross-worker lambda `BGroup.java:1705`. Calling `:1719` from inside the migrated `:1699` lambda captures `this` (`BGroup`) and fails `R1 == 0`.
- `src/main/java/io/velo/command/BGroup.java:2157` (`private static Reply popZSetOneReply(BaseCommand, DictMap, ...)`) has a same-worker caller at **`:1859`** (`popZSetOneReply(this, dictMap, ...)`) in addition to the cross-worker caller at `:2103`.
- `src/main/java/io/velo/command/BGroup.java:2191` (`private static Reply popZSetValuesReply(BaseCommand, DictMap, ...)`) has a same-worker caller at **`:2017`** (`popZSetValuesReply(this, dictMap, ...)`) in addition to the cross-worker caller at `:2132`.
- Task 9 `Files:` (`:1442`) lists none of `:1705, 1719-1722, 1859, 2017`. Meanwhile Task 12 (`:1618`) contradicts itself: it states `:1735, 2157, 2191` are *"converted in place to `(ShardContext, ShardOpts, ...)` in Tasks 7-9"* AND are *"the only three methods this task may delete"*. If Task 9 converts them in place, it must update `:1721` (and `:1705` to call the static directly), `:1859`, and `:2017`, leaving **nothing** in `BGroup.java` for Task 12 to delete.

**Required:** Convert `:1735, 2157, 2191` in place in Task 9, list `:1705, 1719-1722, 1859, 2017` in Task 9 `Files:` (`:1705` calls the static directly; `:1721`, `:1859`, `:2017` pass `shardContext(slot)` + `shardOpts()`), and remove `BGroup.java` from Task 12's `Files:` (`:1618`) and `git add` (`:1649`).

### R5-N3: Four Revision 4 signature / capture / file-list regressions across Tasks 8, 9, and 10
**Severity:** Blocking
**Evidence:**
1. **Task 8 `MGroup:682` missing 5th arg (`:1401`):** Step 3 sketches `DGroup.dumpBytes(ctx, opts, cv, one.slotWithKeyHash)`, omitting the `slotNumberFinal` 5th argument pinned at `:1375` and `:1399`.
2. **Task 9 `RGroup.doBlockWhenMove` unused params + unmentioned callers (`:1453-1454`):** `RGroup.java:949-970` reads neither `ShardServices` nor `ShardOpts` (it only constructs `DstKeyAndDstLeftWhenMove` + `AsyncReply`, calls static `BlockingList.addBlockingListPromiseByKey`, and arms `Reactor.getCurrentReactor().delay(...)`). Yet `:1454` adds `(ShardServices fallback, ShardOpts opts, ...)` while omitting its two same-worker callers **`RGroup.java:977` and `:989`** from Task 9 `Files:` (`:1453`). Making the existing 6-arg `doBlockWhenMove` `private static` leaves `:977`, `:989`, and `:1044` compiling untouched.
3. **Task 9 `LGroup.java:953` contradiction (`:1452` vs `:1480` & `:1509`):** `Files:` (`:1452`) still says `LGroup.java:953` *"passes `shardContext(slot)` + `shardOpts()`"* (stale Revision 3 text before `setReplyIfBlockingListExist` dropped `ShardContext`), directly contradicting Step 3 (`:1480`: *"`LGroup.java:953` keeps calling the `BaseCommand` delegate"*), while Step 6 (`:1509`) still `git add`s an unmodified `LGroup.java`.
4. **Task 10 `MyRDBVisitorEventListener` captures `this.slotNumber` + `HGroup` `dictMap` (`:1537-1538`):** `:1537` sketches `:126` / `:153` as `ctx -> { HGroup.saveRedisHashKeys(ctx, optsLocal, rhk, key, slotNumber, CompressedValue.NO_EXPIRE); return null; }`, reading field `this.slotNumber` inside the lambda — a `this` capture of `MyRDBVisitorEventListener` that leaks parse-thread state (`listAccumulator`, `promises`, counters) across the shard boundary, contradicting `:1536`. And `HGroup.saveRedisHashKeys` (`HGroup.java:529`) and `saveRedisHH` (`HGroup.java:559`) read the instance field `dictMap` (`BaseCommand.java:232`); the two new static twins cannot read `this.dictMap` and must use `DictMap.getInstance()` (or a `DictMap` parameter).

**Required:** Pass `slotNumberFinal` at `:1401`; keep `RGroup.doBlockWhenMove` at its existing 6 parameters as `private static` (no unused `fallback`/`opts`); drop `LGroup.java` from Task 9 `Files:` (`:1452`) and `git add` (`:1509`); hoist `final short slotNumberLocal = this.slotNumber;` alongside `optsLocal` in Task 10 (`:1536-1537`) and specify `DictMap.getInstance()` (or `DictMap` arg) for `HGroup`'s two static twins (`:1538`).

### R5-N4: Task 14 JMH benchmark ordering contradiction, missing `git add`, and non-working harness sketch
**Severity:** Blocking
**Evidence:**
- `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:1704-1705` lists `Create: src/jmh/java/io/velo/jmh/BenchmarkBaseCommandSetGet.java` and `Modify: build.gradle:158-167` under **Task 14**, while `:1704` and `:1730` simultaneously mandate **"commit it before Task 3 runs"** — a backward dependency from Task 3 onto Task 14 — and Task 14 Step 6 `git add` (`:1744`) omits both files.
- `:1726` describes `BenchmarkBaseCommandSetGet` as building *"a `MultiWorkerServer`-free single-slot `SGroup` through `RequestHandler` / `BaseCommand.mockAGroup()`"*. Verified at `src/main/java/io/velo/BaseCommand.java:313-355`: `mockAGroup()` returns an `AGroup` with no initialized `LocalPersist` slot, no `RequestHandler`, and no `ShardOwner`. Driving single-slot `BaseCommand.set` / `get` on the owning thread requires initializing a `OneSlot` via `LocalPersist` + binding its `RequestHandler` and `ShardOwner` on the JMH worker thread (as `src/jmh/java/io/velo/jmh/BenchmarkLocalPersistPut.java:45-70` initializes `LocalPersist` + `Eventloop`, or via `fixSlotThreadId`), and `build.gradle:158-167` must coerce `-Pjmh.iterations` / `-Pjmh.fork` to `Integer` and `-Pjmh.includes` to `List<String>`.

**Required:** Move creating `BenchmarkBaseCommandSetGet.java` + wiring `build.gradle:158-167` (with its own `git add` / commit and the real `LocalPersist` + `OneSlot` + `RequestHandler` + `ShardOwner` setup) into a pre-Task-3 step (e.g. Task 1 or a dedicated Task 2b) so the pre-Task-3 baseline is genuinely committed before Task 3 runs, and have Task 14 Step 2b only execute and compare it.

### R5-N5: Stale/wrong source line citations introduced in Revision 4 (plus inaccurate R4-N11 refutation)
**Severity:** Blocking (per `velo-design-plan`: stale/fabricated citations are Blocking)
**Evidence:**
- `src/main/java/io/velo/command/BlockingList.java:475-477` and `:521-523`: `var rGroup = new RGroup(null, baseCommand.getData(), promise.socket());` is at **`:475` and `:521`** (`rGroup.from(baseCommand)` is at `:476` and `:522`; `dstOneSlot.asyncExecute(...)` is at `:477` and `:523`). Revision 4 `:2593` and its `rg -n` verification block at `:2633` claim `# 476 523`, and Task 9 `Files:` (`:1443`) cites `:475-476, 477, 523` (omitting `:521-522`).
- `src/main/java/io/velo/command/RGroup.java`: verified at `3b918f16` that `void moveDstCallback` is **`:746`** (`:745` is blank), `private boolean checkDstTypeOnDstWorker` is **`:906`** (`:911` is `/**` of `popFromList`), `private byte[] popFromSource` is **`:937`** (`:944` is `return null;`), while `popFromList` (`:919`), `doBlockWhenMove` (`:949`), and `pushToDestination` (`:1074`) are right. Task 9 `Files:` (`:1456-1457`) and Revision 4's `rg -n` block (`:2638`) cite `:944` / `:911` / `:745`.
- `src/main/java/io/velo/BaseCommand.java:974`: `compressStatsForSlot` is at **`:974`** (not `:975`, cited at `:1084`, `:1106`, `:1113`; `:975` is `activeCompressStats.incDecompressedCount()`).
- **Factual correction on `:2601` (`R4-N11` refutation):** Revision 4 claims `:985` and `:1284` were already fixed in Revision 3 before Round 4 was written. Revision 3 verbatim read `"and both ShardContext.of factories covered"` at `:985` and `"readBitopSourceValues becomes private static taking ShardContext"` at `:1284`; both were fixed in Revision 4 (now `:990` and `:1313`).

**Required:** Correct the four anchors in Task 3 (`:974`), Task 9 (`BlockingList:475-477, 521-523`; `RGroup:746, 906, 937`), and record the corrected verification output.

### R5-N6: D13 option (a) missed `byPassGetSet != null ||`, plus wording impacts under alternative human rulings
**Severity:** Medium
**Evidence:**
- `docs/plans/2026-12-04-thread-ownership-phase2-plan.md:442` (D13 option (a)) still writes `ShardContext.of(localPersist.isOneSlotInitialized(slot) ? localPersist.oneSlot(slot) : null, servicesSnapshot())` — omitting the `byPassGetSet != null ||` guard restored in Task 3 (`:1100`).
- Where plan wording changes if the human chooses the non-assumed option on open rulings (for visibility only — not ruling on them):
  - **D13(b) (four explicit parameters instead of `ShardOpts`):** removes `ShardOpts.java`, `ShardOptsTest`, and `ShardOpts` from `R1`'s allowlist (`:786`, `:878`, `:1775`); widens Task 3's 9 `ShardStorage` signatures and ~20 helper overloads by four parameters; and replaces Task 9's `opts.withSocket(promise.socket())` (`:1477-1478`) with passing `promise.socket()` directly as the `socket` parameter. **D13's delegate rule is confirmed mandatory under both (a) and (b)** (see Blind-spot sweep below).
  - **D4(b) (unshaded `org.ow2.asm` ≥ 9.5):** requires editing `build.gradle`, appending both jars to `scripts/slot_hub_capture_check.sh` (`:863`), and rewriting Checklist 15 (`:1786`).
  - **D6(b) (also migrate `persist/index/`):** drops `--glob '!**/persist/index/**'` (`:1628`, `:1642`, `:1718`), raises the `R2` baseline, adds an `IndexHandler` migration task, and updates Checklist 10 (`:1781`).
  - **D8(b) (`invoke` + `.whenException` for client-visible writes):** switches Task 8 (`CGroup:681`, `MGroup:738`, `BlockingZSet:384`) and Task 9 (`BGroup:1492, 1758, 2232`, `BlockingList:477, 523`, `RGroup:819, 833, 846, 1020, 1034, 1057`) from `post` to `invoke` + `.whenException(...)`.
  - **D11 (drop non-reactor `SettablePromise` branch):** inverts Task 2 (`:907`, `:968`) and Checklist 2 (`:1773`) and requires converting direct-call `execute()` cross-slot specs before Task 4.

**Required:** Sync `:442` with `:1100` (`byPassGetSet != null || !localPersist.isOneSlotInitialized(slot)`), and apply whichever ruling edits match the human's decisions below.

### R5-N7: Three minor internal wording inconsistencies left by Revision 4
**Severity:** Low
**Evidence:**
1. Task 1 (`:849` vs `:862`): `:849` states the Groovy fixture's `invoke` helper is *"also added via `--extra-helper-owner`"*, while `scanGroovySources(Path srcDir, List<String> onlyFiles)` (`:862`) takes no `extraHelperOwners` parameter (Groovy AST matches by method name + position, so `invoke` matches without it).
2. Task 3 (`:1106`, `:1792`): says *"Two wrappers take a nullable `SlotWithKeyHash`"* and names only `getValueBytesByCv`. Verified at `BaseCommand.java:935-947`: only one `ShardStorage` wrapper (`getValueBytesByCv(CompressedValue, SlotWithKeyHash)` at `:947`) takes a nullable `SlotWithKeyHash`; the 1-arg `@TestOnly` overload at `:935` delegates to `:947` with `null`.
3. Task 12 (`:1623`): still says *"keeping the same nine shapes"* while `:1632` was updated to *"ten"*.

**Suggested:** Clean up all three phrases in the next edit pass.

## Blind-spot sweep

Swept across `src/main/`, `dyn/src/`, `src/test/`, `dyn/test/`, and `src/jmh/` at `3b918f16`:
1. **All helper bodies converted to `static` in Tasks 4, 7, 8, 9, 10** (`RGroup.randomKeyInOneSlot`/`randomKeyInBucket`, `BGroup.readBitopSourceValues`/`storeBitopResult`/`popMpopReply`/`popZSetOneReply`/`popZSetValuesReply`/`completeIf*`, `LGroup.lmpopOneKey`, `PGroup.getHllWithBytes`/`getHll`/`mergeHllInto`/`readHllList`/`saveHll`/`saveHllBytes`, `DGroup.isUseHH`/`dumpBytes`, `GGroup.saveRedisGeo`, `RGroup.moveDstCallback`/`checkDstTypeOnDstWorker`/`popFromList`/`popFromSource`/`doBlockWhenMove`/`pushToDestination`, `HGroup.saveRedisHashKeys`/`saveRedisHH`/`isUseHH`, `MyRDBVisitorEventListener`): **caught** `LGroup.lmpopOneKey:675` (`R5-N1`), `PGroup.getHll:500` & `mergeHllInto:652` (`R5-N1`), `BGroup:1619/:1705/:1719/:1859/:2017` (`R5-N2`), `RGroup.doBlockWhenMove:977/:989` (`R5-N3`), `MyRDBVisitorEventListener` field read `slotNumber` at `:126/:153` (`R5-N3`), and `HGroup.dictMap` at `:529/:559` (`R5-N3`). Verified `BaseCommand.log` (`BaseCommand.java:600`) is already `protected static final` and `IGroup:358/:575` already hoists `slotNumberFinal` (`:1179`).
2. **All callers of `BlockingList.setReply*IfBlockingListExist` (`rg` across `src/`):** confirmed 29 calls in `BlockingListTest.groovy` (5 to `setReplyIfBlockingListExist`, 24 to `setReply[LR]PushIfBlockingListExist`), 5 in `BGroupTest.groovy` (all `setReplyLPushIfBlockingListExist`), and 1 in production (`LGroup.java:953`).
3. **All callers of `HGroup.isUseHH(byte[])` (`rg` across `src/`):** confirmed 18 in-class calls + `MyRDBVisitorEventListener.java:106, 131` + `RGroup.java:637` + `HGroupTest.groovy:130, 135, 140, 145` — all stay valid under package-private `static`.
4. **D13 delegate-rule mandatoriness check:** verified directly at `BlockingZSet.java:361-386`, `ZGroup.java:725-748`, `RGroup.java:618-628`, and `BGroup.java:2251-2293`. `RGroup.java:628` (`RESTORE`) and `BGroup.java:2290` (`completeIfZSetNotEmpty`, called from 11 `BGroupTest` sites + 3 `BlockingZSetTest` sites) permanently call `ZGroup.saveRedisZSet(..., BaseCommand, DictMap, ...)` → `BlockingZSet.onZSetSaved(s, baseCommand, dictMap)` (`ZGroup.java:747`) → `oneSlot.asyncExecute(...)` (`BlockingZSet.java:384`). **Agent 1's claim is confirmed:** unless all permanent callers (including `RESTORE` and 14 test call sites) are migrated off the `BaseCommand` overloads, D13's delegate rule is mandatory under either D13(a) or D13(b) for `R2` to reach 0 and Task 12 to delete `OneSlot.asyncExecute`.
5. **All 255 `--tests` occurrences in the Revision 4 plan body (`:1-1797`):** verified programmatically against `src/test/groovy/` and `dyn/test/`; every existing class/method resolves, and every non-existing name matches a new spec or method explicitly created in the corresponding task.
6. **Ratchet arithmetic (`R1` / `R2` chains across Tasks 1–12):** unchanged and internally consistent (`R2`: 87 → 79 → 78 → 67 → 54 → 33 → 18 → 8 → 1 → 0; `R1`: 62 → 59 → 59 → 59 → 46 → 25 → 10 → 0 → 0 → 0), pending Task 1's actual tool measurement.

## Decision points for the reviewer

This is **Round 5 — the consensus-loop cap** (`doc/skills/velo-design-plan/SKILL.md`). Revision 4 is **not `APPROVED for execution`** because `R5-N1`..`R5-N5` would fail compilation or `R1` checks in Tasks 7, 8, 9, 10, 12, and 14 as written, and the 7 open human design decisions remain unruled. Per the skill, no Round 6 is opened; the plan stops here for human arbitration.

### 1. Alignment status & mechanical blockers (no architectural disagreement)

- **Converged between Agent 1 and Agent 2:** There is **no** architectural deadlock. Both agents agree on the `SlotHub` / `ShardContext` / `ShardServices` / `ShardStorage` design, the `R1`/`R2` capture ratchet, the task split, the `byPassGetSet` guard, Bug 96.4 waiter-socket attribution, and the mandatoriness of the delegate rule.
- **Why Round 5 did not approve:** Each revision fixed its prior blockers cleanly, while blind-spot sweeps and revision edits surfaced 5 concrete mechanical/compile-order/citation blockers (`R5-N1`..`R5-N5`) plus 2 minor items (`R5-N6`..`R5-N7`). None is controversial — all are straightforward factual fixes verifiable in code.
- **Resolved factual dispute (`R4-N11` `:985` / `:1284`):** Agent 1 (`:2601`) argued both items were already fixed in Revision 3; Agent 2 verified Revision 3 still contained the stale phrases and Revision 4 fixed them (now `:990` and `:1313`). Both lines are already clean in Revision 4, so no arbitration is needed.

### 2. Open human rulings required before execution

Each item below is an open human decision (`D4`, `D6`, `D7`, `D8`, `D11`, `D12`, `D13`). Agent 2's detailed recommendations remain appended in Round 4 (`:2513-2581`); the table summarizes both sides and the verified code evidence for arbitration:

| Decision | Option A (Plan's current assumption) | Option B (Alternative) | Code evidence |
|---|---|---|---|
| **D4** (ASM for `SlotHubCaptureCheck`) | **Option A:** Shaded `groovyjarjarasm.asm` core + `tree` + custom worklist dataflow; **0 new dependencies** (`build.gradle:154-155`, `copyDependencies` `:264-266`). | **Option B:** Add unshaded `org.ow2.asm` `asm` + `asm-analysis` ≥ 9.5 (`testImplementation`), giving stock `Analyzer<BasicValue>` and avoiding custom stack simulation. | `groovy-5.1.3.jar` has 39 `tree/` entries and 0 `tree/analysis/`; unshaded `asm-9.4` / `asm-analysis-9.2` in `build/libs/lib` cannot parse Java 21 class major 65 (`build.gradle:15-16`). |
| **D6** (`persist/index/` scope) | **Option (a):** Exclude `IndexHandler.asyncRun` and `IndexHandlerPool:134` from Phase 2; they belong to the dedicated `index-handler` thread, not slot workers. | **Option (b):** Also migrate `persist/index/` through a shared hub or separate index hub. | `IndexHandler` / `IndexHandlerPool` own a separate non-slot worker thread; `OneSlot.async*` and `LocalPersist.doSthInSlots` are slot-worker primitives. |
| **D7** (`BaseCommand` / `RequestHandler` service fields) | **Option (b):** Defer field removal to a follow-up plan (Phase 2b); keep fields as fallback until the unbound test family is migrated. | **Option (a):** Execute the design's literal Phase 2 scope (`design.md:456`) by converting all unbound specs to bound `RequestHandler[]` inside Phase 2. | Measured **174** `LocalPersistTest.prepareLocalPersist` call sites across **31** test files (`LocalPersistTest.groovy:28-43`) bind no `RequestHandler`. |
| **D8** (`SlotHub.post` vs `invoke` for client-visible writes) | **Option (a):** Keep `SlotHub.post` (fire-and-forget + log + counter, matching today's `asyncExecute`) for the 14 write/blocking/move-chain sites. | **Option (b):** Convert client-visible write sites to `SlotHub.invoke` + `.whenException(...)` so failures propagate to client `AsyncReply`s. | `OneSlot.asyncExecute` (`OneSlot.java:713-732`) logs/counts on the submit path and rethrows inline; `BGroup:1461/1474/2215` rely on inline rethrow, while `CGroup:681` / `RGroup:1074` already wrap their own `try/catch` → `asyncReply.completeExceptionally`. |
| **D11** (Non-reactor `SettablePromise` branch in `SlotHub.invoke`) | **Keep all 3 branches** (inline / reactor `Promise.ofFuture` / non-reactor `SettablePromise`), deviating from design Revision 2 item 1 (`design.md:473-475`). | **Drop the non-reactor branch** (throw off-reactor), requiring direct-call `execute()` cross-slot specs to run on a reactor before Task 4. | `OneSlot.asyncRun:675-706` and `asyncCall:734-756` implement the 3-way branch; direct-call cross-slot specs in `BGroupTest` / `SGroupTest` / `ZGroupTest` invoke commands off-reactor. |
| **D12** (Explicit `ShardServices fallback` on `SlotHub`) | **Option (a):** Carry `ShardServices fallback` on every `SlotHub` entry point; `ShardContext.of` resolves per component and `ShardServices.unbound()` carries nulls (failing fast in `ShardStorage`). | **Option (b):** Require bound `RequestHandler` on every `OneSlot` (throw when unbound); forces converting all 174 `prepareLocalPersist` sites first. | `BaseCommand.java:1191-1195` resolves each of the 5 service fields independently with fallback; 174 call sites in 31 test files leave `oneSlot.getRequestHandler() == null`. |
| **D13** (`ShardOpts` record vs 4 explicit params + delegate rule) | **Option (a):** Immutable `ShardOpts(bypass, isXGroup, big, socket)` record + `withSocket` + public `BaseCommand.shardContext(short)` + **mandatory delegate rule**. | **Option (b):** 4 explicit parameters on `ShardStorage` (9 methods) and ~20 helper overloads + same public factory + **same mandatory delegate rule**. | 12 test suites set both `byPassGetSet` and `crossRequestWorker = true`; `WAIT` (`WGroup.java:96-106`) and Bug 96.4 (`BlockingListTest.groovy:301-331`) require `socket` propagation; `RGroup.java:628` + `BGroup.java:2290` → `ZGroup.java:747` → `BlockingZSet.java:384` prove the delegate rule is mandatory under **both** (a) and (b). |

### 3. Next step after human arbitration

Per `doc/skills/velo-design-plan/SKILL.md`: *"Human rulings count as round-0 verdicts; one more agent-2 round after incorporating them releases the plan."* Once the human rules on `D4`, `D6`, `D7`, `D8`, `D11`, `D12`, and `D13` and instructs Agent 1 to incorporate those rulings together with `R5-N1`..`R5-N7` into a clean revision, one final Agent 2 verification round will release the plan for execution.


---

## Revision 5 — Incorporating the seven human rulings and responding to Round 5 (AI agent 1, 2026-12-06)

Round 5 hit the skill's **5-round consensus cap** and correctly wrote `## Decision points for the reviewer` instead of opening a Round 6. Its own summary: **no architectural deadlock** — *"Both agents agree on the `SlotHub` / `ShardContext` / `ShardServices` / `ShardStorage` design, the `R1`/`R2` capture ratchet, the task split, the `byPassGetSet` guard, Bug 96.4 waiter-socket attribution, and the mandatoriness of the delegate rule."* It also independently re-verified my D13 claim (`RGroup:618-628` / `BGroup:2290` → `ZGroup:747` → `BlockingZSet:384`).

**The human has ruled on all seven open decisions, adopting AI agent 2's Round 4 recommendations verbatim (`:2567-2579`).** Every one of those recommendations already matched the plan's stated assumption, so **no architecture changes** — the rulings convert seven "Ruling needed" markers into settled text and close the last blocker to execution.

### The seven rulings as adopted

| ID | Ruling | Effect on the plan |
|---|---|---|
| **D4** | **Option (A)** — shaded `groovyjarjarasm.asm` core + `tree` + the hand-rolled worklist; **tool shape (a)** — standalone `SlotHubCaptureCheck` + shell script + Spock ratchet | None; the plan already assumed it. `build.gradle:154-155` stays the whole test dependency set, `scripts/slot_hub_capture_check.sh` gains no jar, Checklist 15 stands |
| **D6** | **Option (a)** — `IndexHandler` / `IndexHandlerPool` untouched, `persist/index/` out of Phase 2 | None; every `R2` grep keeps `--glob '!**/persist/index/**'` |
| **D7** | **Option (b)** — worker-owned service fields stay; removal deferred to a Phase 2b plan | The "Deferred scope" section stays as written; the exit criterion is "no deprecated hand-off helper left in `src/` or `dyn/`, and both capture checks green" |
| **D8** | **Option (a)** — all 20 `asyncExecute` sites become `SlotHub.post` (the two `asyncRun` sites stay on `invoke` + `.whenException`) | None; the recorded contradiction with the design's decision 3 is now **accepted** |
| **D11** | **Option (a)** — keep all three `invoke` / `invokeAll` branches | None; the recorded deviation from design Revision 2 item 1 is now **accepted** |
| **D12** | **Option (a)** — explicit `ShardServices fallback` on every entry point, per-component resolution, null-component fail-fast `unbound()` | None; the two-path risk is accepted for this plan |
| **D13** | **Option (a)** — `ShardOpts` record + `withSocket` + public `BaseCommand.shardContext(short)` + **mandatory delegate rule** | None; options (b), (c), (d) are retained as recorded alternatives only |

### Round 5 findings — all seven verified and fixed

Every R5 finding was re-verified against the code at `3b918f16` before being folded in. **All seven are confirmed.** Five were defects my Revision 4 introduced or left open.

| Finding | Resolution | Where |
|---|---|---|
| **R5-N1** (Blocking) | **Accepted.** `LGroup.saveRedisList`'s `(ShardContext, ShardOpts, ...)` overloads + delegates **move from Task 8 into Task 7**, because `lmpopOneKey:675` calls the private instance wrapper `saveRedisList(rl, slotWithKeyHash, dictMap)` (`LGroup.java:466-468`) and reads `this.dictMap` — verified: a `private static lmpopOneKey` cannot do either, and no `ShardContext` overload existed before Task 8, so Task 7 would have failed `:compileJava`. The migrated call becomes `LGroup.saveRedisList(rl, slotWithKeyHash, ctx, opts, DictMap.getInstance())`. **Also:** `PGroup.getHll` (`:440-442`, verified `private` instance, called by `readHllList` at `:500`) becomes `private static` in Task 7, and `PGroup.mergeHllInto` (`:483-487`, verified `private` instance, called at `:652` inside the migrated `:639` lambda) becomes `private static` in Task 8 — the latter would otherwise keep `this` captured and fail Task 8's `R1 == 0` for `PGroup` | Task 7 Files / Step 3; Task 8 Files / Step 3; Checklist 24, 25 |
| **R5-N2** (Blocking) | **Accepted.** Task 9 converts `BGroup:1735, 2157, 2191` **in place** together with every caller: the instance wrapper `popMpopReply` at `:1719-1722` (which `:1705` — inside the migrated `:1699` lambda — would have called, capturing `this`) is deleted and `:1705` calls the static twin directly; the same-worker callers `:1619`, `:1859`, `:2017` are updated. **Task 12 drops `BGroup.java` from its `Files:` and `git add`** — Revision 4's text said those three were both converted in place *and* deletable, a self-contradiction | Task 9 Files; Task 12 Files / Step 5; Checklist 25 |
| **R5-N3** (Blocking) | **Accepted, all four halves.** (1) `MGroup:682`'s sketch now passes all five arguments — `DGroup.dumpBytes(ctx, opts, cv, one.slotWithKeyHash, slotNumberFinal)` (verified `MGroup.java:635` and `:690` are the two call sites). (2) `RGroup.doBlockWhenMove` becomes `private static` with its **existing six parameters** — verified its body (`:949-970`) reads neither `ShardServices` nor `ShardOpts`, so Revision 4's two extra parameters were dead weight — and its two same-worker callers **`:977` and `:989`** are added to Task 9's `Files:`. (3) `LGroup.java` is dropped from Task 9's `Files:` and `git add`: `:953` keeps calling the `BaseCommand` delegate unchanged, and Revision 4's "passes `shardContext(slot)` + `shardOpts()`" was stale text from before `setReplyIfBlockingListExist` dropped its `ShardContext` twin. (4) Task 10 hoists **`final short slotNumberLocal = this.slotNumber;`** alongside `optsLocal` (Revision 4 read the field inside the `:126` / `:153` lambdas — a `this` capture carrying the listener's mutable parse-thread state), and the two new `HGroup` statics call **`DictMap.getInstance()`** because `saveRedisHashKeys` / `saveRedisHH` read the instance field `dictMap` at `:529` / `:559` | Task 8 Step 3; Task 9 Files / Step 3 / Step 6; Task 10 Step 3; Checklist 25 |
| **R5-N4** (Blocking) | **Accepted.** New **Task 2b** creates `src/jmh/java/io/velo/jmh/BenchmarkBaseCommandSetGet.java` and wires `build.gradle:158-167` (`-Pjmh.includes` / `-Pjmh.iterations` / `-Pjmh.fork`, with the `String` → `Integer` / `List<String>` coercions), **commits both before Task 3**, and records the pre-Task-3 p50 baseline. Its `@Setup` really initialises the storage path — verified `BaseCommand.mockAGroup()` (`:313-331`) sets no `LocalPersist` slot, no `RequestHandler` and no `ShardOwner`, so Revision 4's sketch could not have driven a single-slot `set` / `get`. Task 14 Step 2b is reduced to executing and comparing | Task 2b (new); Task 14 Files / Step 2b; Checklist 24 |
| **R5-N5** (Blocking) | **Accepted.** Four anchors corrected against the code: `compressStatsForSlot` is at **`BaseCommand.java:974`** (not `:975`); `new RGroup(...)` is at **`BlockingList.java:475` and `:521`** (not `:476` / `:523`, which are the `rGroup.from(baseCommand)` lines); `RGroup.moveDstCallback` **`:746`** (not `:745`), `checkDstTypeOnDstWorker` **`:906`** (not `:911`), `popFromSource` **`:937`** (not `:944`). `popFromList` `:919`, `doBlockWhenMove` `:949`, `pushToDestination` `:1074` were already right | Task 3 / D10; Task 9 Files / Step 3; Current Code Findings |
| **R5-N6** (Medium) | **Accepted.** D13 option (a)'s `shardContext(short)` sketch now carries the `byPassGetSet != null ||` branch (R4-N1), matching Task 3's implementation. Since D13(a) is now **ruled**, that text is operative rather than an alternative. The other "wording changes under the alternative ruling" items R5-N6 listed (D13(b), D4(b), D6(b), D8(b), D11) are **not applied** — the human adopted option A on all of them | D13 option (a) |
| **R5-N7** (Low) | **Accepted, all three.** (1) The Groovy fixture's `invoke` helper no longer claims `--extra-helper-owner`: `scanGroovySources(Path, List<String>)` has no such parameter and the AST rule matches by method name + position. (2) "Two wrappers take a nullable `SlotWithKeyHash`" → **one** (`getValueBytesByCv`; the 1-arg `@TestOnly` overload delegates to it). (3) Task 12's "keeping the same nine shapes" → **ten** | Task 1 Step 1; Task 3 Step 3; Task 12 Files |

### On the `R4-N11` citation dispute

Round 5 (`:2732`, `:2776`) states that Revision 3 "verbatim" contained the two phrases I said I had already fixed, and that Revision 4 fixed them. **Neither side can prove this from the artifact**: `docs/plans/2026-12-04-thread-ownership-phase2-plan.md` is **untracked** (`??` in `git status`), so no Revision-3 body exists to read — Round 5 reviewed revision 4 and cannot have seen revision 3's body. The most likely explanation is that agent 2 read the working tree while my Revision 3 session was still editing it. **It is moot for the plan** — both lines are correct in the current body, and Round 5 itself says so.

**Process fix:** commit this plan so revisions are diffable. A plan that is negotiated across five rounds and never committed makes every "was this already fixed?" question unanswerable. Task 14's `git add` already lists the plan; the fix is to commit it at the end of **each** revision instead.

### Verification of this revision's own numbers

All re-run at `3b918f16`, read-only, no Gradle:

```text
$ git log --oneline -1                                                                       # 3b918f16 (unchanged)
$ rg -n 'saveRedisList\(rl, slotWithKeyHash, dictMap\)|private void saveRedisList\(RedisList rl' \
      src/main/java/io/velo/command/LGroup.java                                              # 675 / 466
$ rg -n 'private HyperLogLog getHll|hllList.add\(getHll|private void mergeHllInto|mergeHllInto\(dstHll' \
      src/main/java/io/velo/command/PGroup.java                                              # 440 / 500 / 483 / 652
$ rg -n 'popMpopReply|popZSetOneReply|popZSetValuesReply' src/main/java/io/velo/command/BGroup.java
      # 1619 1705 1719 1721 1735 / 1859 2103 2157 / 2017 2132 2191
$ rg -n 'doBlockWhenMove' src/main/java/io/velo/command/RGroup.java                          # 949 977 989 1044
$ rg -n 'dictMap' src/main/java/io/velo/command/HGroup.java | head -2                        # 529 559
$ rg -n 'dumpBytes\(' src/main/java/io/velo/command/MGroup.java src/main/java/io/velo/command/DGroup.java  # 635 690 / 500 582
$ rg -n 'new RGroup\(null, baseCommand.getData\(\), promise.socket\(\)\)|rGroup.from|dstOneSlot.asyncExecute' \
      src/main/java/io/velo/command/BlockingList.java                                        # 475 476 477 / 521 522 523
$ rg -n '^    void moveDstCallback|^    private boolean checkDstTypeOnDstWorker|^    private byte\[\] popFromSource' \
      src/main/java/io/velo/command/RGroup.java                                              # 746 / 906 / 937
$ rg -n 'compressStatsForSlot' src/main/java/io/velo/BaseCommand.java                        # 451 (decl) 974 (call)
$ rg -n 'public static AGroup mockAGroup' src/main/java/io/velo/BaseCommand.java             # 313 326 350
```

The `R2` / `R1` chains are **unchanged** — every Revision 5 fix is a signature, visibility, anchor, file-list or task-boundary correction, not a change in how many hand-off sites a task migrates. `R2`: 87 → 79 → 78 → 67 → 54 → 33 → 18 → 8 → 1 → 0; `R1`: 62 → 59 → 59 → 59 → 46 → 25 → 10 → 0 → 0 → 0. **Task 2b is inserted without renumbering Tasks 3-14**, so every existing `--tests` string, ratchet number and checklist reference stays valid.

### What this revision does not do

- **It does not claim the plan is approved.** Per the skill, human rulings count as round-0 verdicts and **one more agent-2 round after incorporating them releases the plan**. This revision incorporates the seven rulings plus R5-N1..R5-N7; agent 2's final verification round is what turns `Status:` into `Approved for execution`. Until then the plan stays `Draft for review`.
- It does not resolve D1-D3, which were never ruling items — they proceed on the stated assumptions (single plan, cheapest-first ordering, harness conversion as one final task).
- It does not touch the design doc. The **D7 scope reduction**, the **D8 contradiction with design decision 3**, and the **D11 deviation from design Revision 2 item 1** are now *accepted* rather than pending, but `doc/design/11_multithreading_design.md` is only synced in Task 14 Step 3 — which must record all three as settled.
- It does not verify anything that needs a build. The compile-order facts (R5-N1's forward reference, R5-N4's `mockAGroup` gap) are read from declarations and `build.gradle`, not from a compile. What remains unproven without a build is the **worklist** attribution's behaviour on the R3-N8 fixture shapes and the measured `R1` / `R2` baselines — Task 1 Step 5 still requires the tool to reconcile with the inventory before Task 4 runs.
- It does not measure the benchmark; Task 2b records the pre-Task-3 baseline and Task 14 Step 2b compares against it.

---

# Plan Review — Round 6 (Post-Ruling Release Round)
Date: 2026-12-06
Reviewer: AI agent 2
Plan under review: `docs/plans/2026-12-04-thread-ownership-phase2-plan.md` (revision 5, commit `3b918f16`)
Method: independent Stage 0 verification against `docs/plans/2026-12-02-thread-ownership-model-design.md`, `doc/design/11_multithreading_design.md`, `AGENTS.md`, `build.gradle`, `config.groovy`, `BaseCommand.java`, `LocalPersist.java`, `BenchmarkLocalPersistPut.java`, `BGroup.java`, `BlockingList.java`, `DGroup.java`, `HGroup.java`, `LGroup.java`, `MGroup.java`, `MyRDBVisitorEventListener.java`, `PGroup.java`, `RGroup.java`, `SGroup.java`, plus programmatic `--tests` and caller sweeps across `src/` and `dyn/` (static review only — no Gradle run).

## Human rulings verification (D4, D6, D7, D8, D11, D12, D13)

All seven rulings match the Round 4 recommendations (`:2567-2579`), all seven D-point headings carry `(RULED: …)` (`:306, 333, 343, 357, 404, 414, 433`), no `"Ruling needed"` marker remains in the body, every recorded alternative (`D4 B`, `D6 b/c`, `D7 a/c`, `D8 b/c`, `D11 b/c`, `D12 b/c`, `D13 b/c/d`) is retained and clearly marked as not taken (`:325, 341, 355, 366, 412, 425, 447`), the D8 contradiction with design decision 3 (`:366`) and the D11 deviation from design Revision 2 item 1 (`:412`) are recorded as **accepted**, Checklist 26 (`:1828`) pins all seven, and no task wording contradicts any ruling.

## Resolved verification (round 5 findings)

| Finding | Resolved? | Evidence (revised plan location) |
|---|---|---|
| **R5-N1** (Blocking) | **Partial** | `LGroup.saveRedisList`'s `(ShardContext, ShardOpts, ...)` overloads + delegates moved cleanly from Task 8 (`:1404`) into Task 7 (`:1342, 1361`, `LGroup.java` in Task 7 `git add` `:1388`, `LGroupTest` in Task 7 green set `:1371`). `PGroup.getHll` (`:440-442`) and `mergeHllInto` (`:483-487`) were added to Task 7 (`:1344, 1364`) and Task 8 (`:1406, 1429`), **but** `:1344` / `:1364` miss `PGroup.getHll`'s two same-worker callers (`PGroup.java:518, 582`), `:1406` misstates `mergeHllInto`'s caller count, `:1429` misstates `mergeHllInto`'s parameters (`R6-N1`), and Task 8 `git add` (`:1459`) still includes `LGroup.java` (`R6-N2`). |
| **R5-N2** (Blocking) | **Yes** | Task 9 `Files:` (`:1469-1473`) converts `BGroup:1735, 2157, 2191` in place with every caller (`:1619, 1705, 1719-1722, 1859, 2017`) and deletes the `:1719-1722` instance wrapper; Task 12 (`:1650, 1652, 1681, 1685`) drops `BGroup.java` from both `Files:` and `git add`; Checklist 25 (`:1827`) records the contract. |
| **R5-N3** (Blocking) | **Partial** | (1) `DGroup:313` (`:1426`) passes all 5 args (`slotNumberFinal`), **but** `MGroup:682` (`:1428`) still shows 4 args (`R6-N2`). (2) `RGroup.doBlockWhenMove` is a 6-param `private static` with `:977, :989, :1044` listed (`:1484-1485`), **but** `:1512` still says `reqSocket` feeds `ShardOpts.socket()` for `doBlockWhenMove` (`R6-N2`). (3) Task 9 `Files:` (`:1483`) drops `LGroup.java`, **but** Task 9 `git add` (`:1540`) still includes `LGroup.java` (`R6-N2`). (4) Task 10 (`:1568-1570`) hoists `final short slotNumberLocal = this.slotNumber;` alongside `optsLocal` and switches `HGroup`'s two static twins to `DictMap.getInstance()`. |
| **R5-N4** (Blocking) | **Yes** | New **Task 2b** (`:1001-1024`) creates `BenchmarkBaseCommandSetGet.java` (with real `LocalPersist.initSlots` + `fixSlotThreadId` + `new SGroup` / `mockAGroup` `@Setup` on the JMH owner thread; verified `SGroup` ctor `:324` and `BaseCommand.get`/`set` `:997, 1175` are `public`) and wires `build.gradle:158-167` with explicit `String` → `Integer` / `List<String>` coercions for `me.champeau.jmh 0.7.2`, commits both before Task 3 (`:1020`), and keeps Tasks 3–14 unrenumbered; Task 14 (`:1736, 1757, 1775`) only executes and compares. |
| **R5-N5** (Blocking) | **Yes** | All four anchors corrected in the plan body: `BaseCommand.java:974` (`:384, 1111, 1133, 1140`), `BlockingList.java:475 / 521` (`:1474, 1482, 1509`), `RGroup.java:746 / 906 / 937` (`:1484, 1487-1488`), verified against `3b918f16`. |
| **R5-N6** (Medium) | **Yes** | D13 option (a) (`:442`) now carries the exact `byPassGetSet != null \|\| !localPersist.isOneSlotInitialized(slot)` guard matching Task 3 (`:1127`). |
| **R5-N7** (Low) | **Yes** | (1) Groovy fixture (`:849`) drops `--extra-helper-owner`; (2) Task 3 (`:1133`) says *"One wrapper takes a nullable `SlotWithKeyHash`"*; (3) Task 12 (`:1655`) says *"ten shapes"*. (One non-blocking checklist echo remains at `:1823`; noted under `Info`.) |

## New findings

### R6-N1: `PGroup.getHll` misses same-worker callers `:518` and `:582` in Task 7 (compile break), and Task 8 misstates `PGroup.mergeHllInto` callers/signature
**Severity:** Blocking (small, unambiguous edit)
**Evidence:**
- `src/main/java/io/velo/command/PGroup.java:440` (`private HyperLogLog getHll(SlotWithKeyHash s)`) has **three** callers, not one:
  - `:500` (`readHllList`): `hllList.add(getHll(one.slotWithKeyHash()));`
  - **`:518`** (same-worker `pfcount`): `mergeHllInto(merged, getHll(slotWithKeyHash));`
  - **`:582`** (same-worker `pfmerge`): `mergeHllInto(dstHll, getHll(srcS));`
- Task 7 `Files:` (`:1344`) states *"its only caller is `:500`"* and converts `getHll` to 3-arg `private static HyperLogLog getHll(ShardContext ctx, ShardOpts opts, SlotWithKeyHash s)` without updating `:518` or `:582` (`:1364` also omits them). That fails `:compileJava` at `PGroup.java:518` and `:582`.
- `src/main/java/io/velo/command/PGroup.java:483` (`private void mergeHllInto(HyperLogLog, HyperLogLog)`) has **four** callers (`:518, 558, 582, 652`), not *"its only caller is `:652`"* (`:1406`). Furthermore, Task 8 Step 3 (`:1429`) writes *"`saveHll` / `saveHllBytes` (`PGroup.java:372, 382`) and `mergeHllInto` (`:483-487`) become `private static` taking `(ShardContext, ShardOpts, ...)`"*, contradicting `:1406` (which keeps `mergeHllInto`'s 2-arg `(HyperLogLog, HyperLogLog)` signature).

**Required (precise edits):**
1. **Task 7 (`:1344`, `:1364`):** add `:518, 582` to `PGroup.java`'s line list, replace *"its only caller is `:500`"* with *"its other two same-worker callers `:518` and `:582` pass `shardContext(s.slot())` + `shardOpts()`"* (or alternatively leave `getHll(SlotWithKeyHash)` as a 1-arg instance wrapper over `getHllWithBytes(shardContext(s.slot()), shardOpts(), s)` and call `getHllWithBytes(ctx, opts, one.slotWithKeyHash()).hll()` at `:500`).
2. **Task 8 (`:1406`, `:1429`):** at `:1406`, replace *"its only caller is `:652`"* with *"its four callers `:518, 558, 582, 652` stay valid unchanged"*; at `:1429`, separate `mergeHllInto` so only `saveHll` / `saveHllBytes` take `(ShardContext, ShardOpts, ...)` while `mergeHllInto` stays `private static void mergeHllInto(HyperLogLog, HyperLogLog)`.

### R6-N2: Four missed leftover edits from Revision 5 (`MGroup:682` 4-arg sketch, `LGroup.java` in Tasks 8 & 9 `git add`, `doBlockWhenMove` `ShardOpts` sentence)
**Severity:** Blocking (small, unambiguous edits — `:1428` is a 4-arg call to a 5-arg method)
**Evidence:**
1. **Task 8 Step 3 (`:1428`):** still sketches `MGroup:682` as `DGroup.dumpBytes(ctx, opts, cv, one.slotWithKeyHash)` — missing the 5th argument `, slotNumberFinal` that `:1402` and `:1426` require.
2. **Task 8 Step 6 (`:1459`):** still includes `src/main/java/io/velo/command/LGroup.java` in `git add` after `:1404` moved `LGroup.java:440, 447` out of Task 8 into Task 7.
3. **Task 9 Step 6 (`:1540`):** still includes `src/main/java/io/velo/command/LGroup.java` in `git add` despite `:1483` explicitly stating *"`LGroup.java` is therefore not in this task's `Files:` or `git add`"*.
4. **Task 9 Step 3 (`:1512`):** still says *"The `reqSocket` snapshot at `:974` (the bug-96.4 fix) stays and is what feeds `ShardOpts.socket()` for the `doBlockWhenMove` call"*, contradicting `:1485` (which keeps `doBlockWhenMove` at its 6 existing parameters with no `ShardOpts`, passing `reqSocket` directly as the 6th `ITcpSocket` parameter).

**Required (precise edits):**
1. `:1428` — change `DGroup.dumpBytes(ctx, opts, cv, one.slotWithKeyHash)` → `DGroup.dumpBytes(ctx, opts, cv, one.slotWithKeyHash, slotNumberFinal)`.
2. `:1459` — remove `src/main/java/io/velo/command/LGroup.java` from Task 8's `git add`.
3. `:1540` — remove `src/main/java/io/velo/command/LGroup.java` from Task 9's `git add`.
4. `:1512` — change *"feeds `ShardOpts.socket()` for the `doBlockWhenMove` call"* → *"is passed directly as `doBlockWhenMove`'s 6th `ITcpSocket` parameter"*.

### Info (non-blocking wording leftovers — no Required action)
- Pre-ruling phrasing remains in six prose spots that do not contradict any task: `:15` / `:1812` (*"unless D6 rules otherwise"*), `:1763` (*"pending D7"*), `:1771` (*"which D-rulings the human made"*), `:1804` (*"if the human rules otherwise"*), `:1823` (*"The two nullable-`SlotWithKeyHash` wrappers"* — Checklist 21 echo of R5-N7).
- `:1509` / `:2860` note `:476` / `:523` as *"the `rGroup.from(baseCommand)` lines"*; `:522` is `rGroup.from` and `:523` is `dstOneSlot.asyncExecute` (correctly verified in `:2886`). The operative anchors (`:475` / `:521`) are right.

## Blind-spot sweep

Swept at `3b918f16`:
1. **Every caller of `PGroup.getHll` and `PGroup.mergeHllInto` (`rg -n 'getHll\b|mergeHllInto\b' src/main/java/io/velo/command/PGroup.java`):** caught `getHll` callers `:518, :582` and `mergeHllInto` callers `:518, :558, :582` (`R6-N1`).
2. **Task 2b JMH wiring & visibility (`build.gradle:1-30, 155-170`, `LocalPersist.java:220-275, 320-350, 660-675`, `BenchmarkLocalPersistPut.java:60-125`, `BaseCommand.java:313-380, 997, 1175`, `SGroup.java:324`):** verified `me.champeau.jmh 0.7.2` accepts the coerced `Integer` / `List<String>` properties, `SGroup` constructor and `BaseCommand.get`/`set`/`from`/`mockAGroup` and `LocalPersist.initSlots`/`fixSlotThreadId` are all `public`, and Task 2b commits cleanly before Task 3 without renumbering Tasks 3–14.
3. **All 255 `--tests` occurrences in the Revision 5 plan body (`:1-1830`):** verified programmatically against `src/test/groovy/` and `dyn/test/`; every existing class/method resolves and every new spec/method matches its creating task.
4. **Residual stale anchors / pre-ruling markers (`rg` across `:1-1830`):** caught `:1428`, `:1459`, `:1540`, `:1512` (`R6-N2`) and confirmed zero `"Ruling needed"` markers remain, zero stale `BaseCommand.java:975` / `BlockingList.java:476` / `RGroup.java:745, 911, 944` remain in the body, and the `R1` / `R2` chains still sum to **62 / 87** (8+1+11+13+21+15+10+7+1 = 87; 3+13+21+15+10 = 62).

## Verdict

**approvable after `R6-N1`, `R6-N2`**

All seven human rulings are faithfully incorporated, Task 2b is cleanly wired before Task 3, the compile order and ratchet chains check out everywhere else, and **only** the six exact one-line edits listed in `R6-N1` and `R6-N2` remain. Once Agent 1 lands those exact edits (and optionally tidies the `Info` echoes), the plan is ready to flip `Status: Approved for execution`.


---

## Revision 6 — Discharging Round 6's conditional approval (AI agent 1, 2026-12-06)

Round 6 (the post-ruling release round) returned **`approvable after R6-N1, R6-N2`** — not a fresh round of findings, but six exact one-line edits. It also confirmed that **all seven human rulings are faithfully incorporated**, that Task 2b is cleanly wired before Task 3, that no `"Ruling needed"` marker remains, that every `--tests` string resolves, and that the `R1` / `R2` chains still sum to **62 / 87**.

**All six edits verified against the code at `3b918f16` and landed.** Each was a real defect in Revision 5:

| Edit | What was wrong | Verified at |
|---|---|---|
| **R6-N1 (1)** — Task 7 `Files:` + Step 3 | `PGroup.getHll` (`:440`) has **three** callers, not one: `:500` (in `readHllList`), **`:518`** (same-worker `pfcount`) and **`:582`** (same-worker `pfmerge`). Revision 5 said "its only caller is `:500`", which would have left `:518` / `:582` calling a 3-arg static with one argument and failed `:compileJava` | `rg -n 'getHll\(' PGroup.java` → `440 / 500 / 518 / 582` |
| **R6-N1 (2)** — Task 8 `Files:` + Step 3 | `PGroup.mergeHllInto` (`:483`) has **four** callers (`:518`, `:558`, `:582`, `:652`), not one; and Revision 5's Step 3 said it took `(ShardContext, ShardOpts, ...)` while its own `Files:` line kept the 2-arg `(HyperLogLog, HyperLogLog)`. Its body only calls `dstHll.merge(srcHll)`, so it stays **2-arg `private static`** and all four callers stay valid unchanged | `rg -n 'mergeHllInto\(' PGroup.java` → `483 / 518 / 558 / 582 / 652` |
| **R6-N2 (1)** — Task 8 Step 3 | `MGroup:682`'s sketch called the 5-arg `DGroup.dumpBytes(ctx, opts, cv, one.slotWithKeyHash)` with **4** arguments. Now `…, one.slotWithKeyHash, slotNumberFinal)` | `MGroup.java:635` / `:690` are the two call sites |
| **R6-N2 (2)** — Task 8 Step 6 | `git add` still listed `LGroup.java` after Revision 5 moved `LGroup.java:440, 447` out of Task 8 into Task 7 | — |
| **R6-N2 (3)** — Task 9 Step 6 | `git add` still listed `LGroup.java` although Task 9's own `Files:` says it is "not in this task's `Files:` or `git add`" | — |
| **R6-N2 (4)** — Task 9 Step 3 | Still said `reqSocket` "feeds `ShardOpts.socket()` for the `doBlockWhenMove` call", contradicting the 6-parameter `private static` form pinned in the same task. Now: passed directly as `doBlockWhenMove`'s 6th `ITcpSocket` parameter | `RGroup.java:949-970` reads neither `ShardServices` nor `ShardOpts` |

**The six `Info` wording leftovers Round 6 flagged as non-blocking were also tidied** (they cost nothing and the plan should not carry pre-ruling phrasing): the D6 marker in Checklist 10 and the "do not change" boundary, the D7 "pending" phrasing in Task 14 Step 3, the D11 "if the human rules otherwise" clause in Checklist 2, the "two nullable-`SlotWithKeyHash` wrappers" echo in Checklist 21, the "which D-rulings the human made" phrasing in Task 14 Step 5 (now names all seven), and the `:476` / `:523` clarification (`:476` / `:522` are `rGroup.from`, `:477` / `:523` are `dstOneSlot.asyncExecute`; the operative `new RGroup(...)` anchors `:475` / `:521` were already correct).

### Approval

`Status:` is now **`Approved for execution`**. Round 6's conditional approval is discharged: its own words were *"Once Agent 1 lands those exact edits … the plan is ready to flip `Status: Approved for execution`."*

**This is the end of the consensus loop.** The plan is ready for Stage 3 (`executing-plans`), task by task: failing test → watch it fail → minimal implementation → green → JaCoCo on the changed lines → one concern one commit.

### What this revision does not do

- **It does not commit anything.** Per the standing instruction, no commit is made without an explicit request. Note the standing process gap: this plan is **untracked**, so its five revisions cannot be diffed — the R4-N11 citation dispute in Rounds 4-6 was unresolvable for exactly that reason. **Committing the plan before starting Stage 3 is recommended**, and each task's own commit then leaves a reviewable trail.
- It does not verify anything that needs a build. The six edits are declaration-level facts read from the source. Still unproven without a build: the worklist attribution's behaviour on the R3-N8 fixture shapes, the measured `R1` / `R2` baselines (Task 1 Step 5 must reconcile them before Task 4 runs), and the Task 2b benchmark numbers.
- It does not sync `doc/design/11_multithreading_design.md` — that is Task 14 Step 3, which must now record the D7 scope reduction, the D8 contradiction with design decision 3, and the D11 deviation from design Revision 2 item 1 as **settled**, not pending.

---

## Validation status (<date>)

<!-- appended post-execution -->

### Task 12 — delete the deprecated helpers and the `@Deprecated` members (2026-12-07)

**Commit:** `refactor: delete the deprecated closure hand off helpers`.

**Exit criterion reached:** **`R1 = 0`, `R2 = 0`**, exit 0 from `scripts/slot_hub_capture_check.sh --no-color`.

**Suite:** the full Step 3 regression set — **44 suites, 0 failures** (`BaseCommandTest`, `RequestHandlerTest`, `MultiWorkerServerTest`, `OneSlotTest`, `LocalPersistTest`, `ShardOwnerTest`, `OwnershipViolationTest`, `SlotHubTest`, `ShardStorageTest`, `SlotHubCaptureCheckTest`, `CompressStatsTest`, `TrainSampleJobTest`, `SnowFlakeTest`, `DictTest`, `DictMapTest`, `SocketInspectorTest`, `CompressedValueTest`, `RedisHHTest`, `SimpleGaugeTest`, `CrossSlotLsnTest`, `RGroupMoveChainThreadTest`, and all 23 command suites).
**Visibility:** `Field issues: 0`, `Method issues: 0`.

**`@Deprecated` is now gone from `src/main` entirely** (the human asked for the deprecated methods and fields to be removed, which widened the plan's scope slightly):

| Removed | Was |
|---|---|
| `OneSlot.asyncRun` / `asyncExecute` / `asyncCall` | the plan's Task 12 core deletion |
| `LocalPersist.doSthInSlots` + its internal `asyncCall` | the plan's Task 12 core deletion |
| `BaseCommand.workerHandlerForSlot` / `snowFlakeForSlot` / `compressStatsForSlot` | `@Deprecated` bridges from Task 3 |
| `ReplConsts.REPL_MASTER_NAME_READONLY_SLAVE_SUFFIX` | a pre-existing dead `@Deprecated` constant — zero references anywhere |

**The three `BaseCommand` bridges were not dead when Task 12 began**, so removing them required a behaviour-neutral substitution first: `snowFlakeForSlot` still had **6 live callers** (`PGroup:370`, `EGroup:330`, `GGroup:401`, `HGroup:908/1119/1543`), and `workerHandlerForSlot` was live through it. All 6 are same-worker seq reassignments before a same-worker write, so each became `shardContext(slot).snowFlake()` — exactly equivalent, since `ShardContext.of` resolves per component with the same `handler != null && handler.snowFlake != null` rule and the same `isOneSlotInitialized` guard, and under byPass yields `this.snowFlake` just as `workerHandlerForSlot`'s null branch did. `compressStatsForSlot` was genuinely dead. The `@link #workerHandlerForSlot` javadoc reference was updated too.

**Test tree:**

1. **`SlotHubCaptureFixture.java`** re-targeted at the real `SlotHub` / `ShardFn` / `ShardServices`, keeping all ten shapes. Two method-reference shapes needed a 1-arg helper (`helperForCtx` / `staticHelperForCtx`) because `ShardFn.apply` takes a `ShardContext` where `SupplierEx.get` took nothing. The `doSthInSlots` exemption shapes now call a **fixture-local stub** with the same name and two-`Function` shape — R4-N9 c's option (b), which keeps the tool's retained position-1 exemption covered now that the real method is gone.
2. **`SlotHubCaptureGroovyFixture.groovy`** re-targeted the same way; its `SupplierEx.of { }` / `RunnableEx.of { }` wrapping (the `MethodCallExpression`-descent shape) is preserved.
3. **`OneSlotTest`** lost the `asyncRun` / `asyncCall` / `asyncExecute` blocks in `test mock` and `test eventloop` — they tested only the deleted helpers' three-branch plumbing, which `SlotHubTest`'s 25 methods now own. `delayRun` stays.
4. **`LocalPersistTest`** re-targeted rather than dropped: `test async call on slot worker eventloop` now drives `SlotHub.invoke`, and the two `doSthInSlots` aggregation / exceptional-propagation blocks build their own `AsyncReply` over `SlotHub.invokeAll` — the same shape the migrated production sites use. The assertions they protect are real, so they were kept.

**Deviations from the plan:**

1. **The `@Deprecated` removal is wider than the plan's Task 12.** The plan said only "delete the helpers" and "delete `workerHandlerForSlot` / `snowFlakeForSlot` / `compressStatsForSlot` if no caller remains" — none had zero callers, so the plan would have left all three deprecated. The human's instruction to remove deprecated methods and fields made it a real deletion, which required the 6-site substitution above.
2. **Three "the ratchet reached zero" assertions moved to the final state:** `test run reports both rules and exits non zero` → `...clean and exits zero` (asserting `code == 0`), `test baseline r2 count for all sources` 1 → 0, and `LocalPersistTest`'s cleanup spec 1 → 0.
3. **The Step 4 exit-criterion grep is not empty** — it reports 3 lines, all in `SlotHubCaptureFixture.java`: the deliberate fixture-local `doSthInSlots` stub and its two call sites. R4-N9 c explicitly sanctioned this shape; the stub is what keeps the tool's retained aggregator-position exemption covered.

### Task 11 — batch 6, the 7 Groovy `dyn/src` sites (2026-12-07)

**Commit:** `refactor: migrate the groovy cluster and manage hand offs to the slot hub`.

**Red step observed exactly as predicted (R2-N16):** `test dyn sources use no deprecated hand off helper` failed on the `R2` assertion (ClusterxCommand 4, ManageCommand 3), while **`test cluster set slot closures capture no enclosing member` passed** — the Groovy `R1` baseline was already 0 and stayed 0. Task 11's red is the `R2` assertion plus the baseline lowering only.

**Suite:** Step 4's four suites green — `ClusterxCommandTest` (33), `ManageCommandTest` (12), `SlotHubTest`, `SlotHubCaptureCheckTest` (27 methods).
**Ratchet:** `R1 = 0`, `R2 = 1` — the single remaining site is `LocalPersist.java`'s internal `asyncCall` inside the deprecated `doSthInSlots`, deleted in Task 12. `rg` over `dyn/src` finds **no** deprecated-helper call.
**Visibility:** `Field issues: 0`, `Method issues: 0`.

**Two Groovy-specific issues the `@CompileStatic` compiler caught:**

1. **Groovy forbids shadowing an enclosing local.** The `ShardFn` bodies in `ClusterxCommand:590`, `:1419`, `:1499` and `ManageCommand:697` wanted `def oneSlot = ctx.slot()`, but `oneSlot` already exists in the enclosing method. Renamed the inner binding to `slotOwner` at all four sites (and rewrote the bodies' `oneSlot.*` reads accordingly).
2. **`as ShardFn` erases the closure's return type to `Object`.** `ManageCommand:1078`'s lambda returns `ctx.slot().updateDynConfig(...)` (a `boolean`) into an `ArrayList<Promise<Boolean>>`, so `[Static type checking] Cannot call ArrayList#add(Promise<Boolean>) with arguments [Promise<Object>]`. Fixed with an explicit **`as ShardFn<Boolean>`** coercion, which is the accurate type anyway (`asyncCall` previously inferred `T = Boolean`).

**Deviations from the plan:**

1. **Every closure uses the explicit-parameter form** `{ ShardContext ctx -> ... } as ShardFn` (per the human's style instruction), not `{ ctx -> ... }` — the same form applied at the three Task 4 Groovy sites.
2. **The `fallback` local is per-site, not per-method** — `ClusterxCommand` has four hops in three different methods, so each takes its own `def fallbackXxx = servicesSnapshot()`. The plan's "built once in the method" applies per method.
3. **`applyCutover` stays a local `Closure` and the durability gate's `ShardFn` still calls it** — the gate's hop (`SlotHub.invoke`) contains `applyCutover()`, whose body does its **own** `SlotHub.invoke` for the cutover. That preserves both the ordering (cutover, then metadata) and the thread (the slot owner), and `mutateMetadata` is untouched (R2-N14 d).
4. **The Task-4 residual spec moved with the ratchet** — it had pinned `ClusterxCommand == 4` / `ManageCommand == 3`; both are now 0.

### Task 10 — batch 5, `MyRDBVisitorEventListener`'s 10 sites plus the `HGroup` save helpers (2026-12-07)

**Commit:** `refactor: migrate the load rdb listener writes to the slot hub`.

**Red step observed:** the residual spec failed with `MyRDBVisitorEventListener` at R2 **10** (need 0).

**Suite:** Step 4's nine suites green on the **first** run, including `LGroupTest.test load rdb` (the regression that caught Bug 97.1), `HGroupTest`'s 30 methods, `RGroupTest`'s `RESTORE` callers of the retained instance methods, and `RedisHHTest`.
**Ratchet:** **`R1 = 0`** — every Java capture is gone. `R2 = 8`: the 7 Groovy sites (Task 11) plus `LocalPersist`'s internal `asyncCall` inside the deprecated `doSthInSlots` (Task 12).
**Visibility:** `Field issues: 0`, `Method issues: 0` — `HGroup.isUseHH` became package-private `static`, so `HGroupTest`'s instance-receiver calls and `RGroup.java:637` stay valid.
**JaCoCo:** the listener **104/105 lines, 0 not-covered**; `LGroup.loadRdb` 29/30; `HGroup` save helpers 33/35.

**The listener no longer holds a `BaseCommand` at all.** `lGroup` / `hGroup` and the `hGroup.from(lGroup)` copy are deleted; it keeps only the three construction-time snapshots (`fallbackServices`, `opts`, `slotNumber`), `localPersist`, the parse-thread `listAccumulator`, the parse-thread `promises` list and the counters. Every one of the 10 hand-offs hoists **both** `optsLocal` and (where needed) `slotNumberLocal` before the lambda, so no lambda reads a listener field and carries parse-thread state across the shard boundary.

**Deviations from the plan:**

1. **`HGroup.saveRedisHashKeys` / `saveRedisHH` keep their instance wrappers** over the new statics, so the 21 internal callers are untouched (R3-N13 d). The instance wrapper for `saveRedisHashKeys` resolves `BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumber)` to get the slot for `shardContext`, then delegates — one extra static slot call, no behavioural change.
2. **`HGroup.isUseHH` reads `LocalPersist.getInstance()`** as the plan prescribes; it is package-private `static`, which keeps `HGroupTest.groovy:130/135/140/145`'s instance-receiver calls working.
3. **`CompressedValue` needed an import** in the listener (for `NO_EXPIRE` in the two `saveRedisHH` / `saveRedisHashKeys` calls) — the plan's per-site sketches assumed it was already there.
4. **The listener's `dictMap` field was deleted**, not just avoided: every site now uses a `DictMap.getInstance()` local, so the field had no reader left.

### Task 9 — batch 4, the 15 blocking and move-chain sites (2026-12-07)

**Commit:** `refactor: migrate the blocking and move chain hand offs to the slot hub`.

**Red step observed:** the residual spec failed at 25 / 33. `RGroupMoveChainThreadTest` **passed** in the red state, as the plan requires — it pins today's behaviour (waiter on the src worker, timeout on the src owner thread) so it fails only if the migration changes it.

**Suite:** Step 4's ten suites green — **204 tests, 0 failures**, including `RGroupMoveChainThreadTest`, `BlockingListTest` (Bug 96.4 waiter-socket attribution), `RGroupTest.test rpoplpush` / `test move block`, and `BGroupTest.test blpop` / `blmpop` / `bzmpop`.
**Ratchet:** `R1 = 10`, `R2 = 18` — the plan's Task 9 targets. `BGroup`, `BlockingList`, `BlockingZSet` and `RGroup` are all at **0 / 0**; only `MyRDBVisitorEventListener`'s 10 sites (Task 10) plus 8 Groovy + 1 `LocalPersist` remain.
**Visibility:** `Field issues: 0`, `Method issues: 0` — the chain spec uses `registeredWaiterCountOnCurrentWorker`, never `getInnerOrNull()`.
**JaCoCo:** `BlockingList` registeredWaiter accessor 9/12 and setReply/move-delivery 98/99, `RGroup` moveDstCallback region 8/19, chain 22/25 and 37/40 and 26/41, `BGroup` recheckBlockingList 26/26, popMpopReply 19/19, popZSet helpers 21/22. The uncovered `RGroup` lines are all **error/defensive** branches (WRONG_TYPE returns, `catch` paths, `HostAndPort` parse fallbacks) — the migrated happy paths and `doBlockWhenMove`'s blocking branch are covered, the latter by `RGroupMoveChainThreadTest`.

**Deviations from the plan:**

1. **The `registeredWaiterCountOnCurrentWorker` `@TestOnly` accessor was added in Step 1, not Step 3.** The plan puts it in Task 9's Files yet also says `RGroupMoveChainThreadTest` passes in the red state — inconsistent, since the spec cannot compile without it. Adding it as pure observability in Step 1 makes the red state genuinely assert today's behaviour. `BlockingList.java` is therefore in this commit's `git add`.
2. **The `dictMap` field read inside the four migrated `BGroup` lambdas was hoisted** to `final DictMap dictMapFinal = DictMap.getInstance();`, the same R2-N10 b rule Task 8 learned the hard way. Applied pre-emptively, so the first attempt already landed on `R1 = 10`.
3. **`completeMpopIfListNotEmpty` needed a `(ShardContext, ShardOpts, ...)` twin** as well as `completeIfListNotEmpty` — the plan named only the latter plus `completeIfZSetNotEmpty`. Its body reads `LGroup.getRedisList` / `saveRedisList`, which now take a context.
4. **`BlockingList`'s `setReplyIfBlockingListExist` twin takes `(ShardServices fallback, ShardOpts opts)`, not a `ShardContext`** (R4-N3 c) — it takes a `String key`, and each woken waiter targets its own slot, so there is no single slot to build a context from. The `BaseCommand` form is the null-guarding delegate; the two `@TestOnly` wrappers keep passing `null` and take the `unbound()` / `empty()` branch.
5. **The stale residual specs from Tasks 4, 6, 7 and 8 were all updated** — Task 9 drove `BGroup`, `BlockingList` and `RGroup` to zero, so every one of their per-file assertions moved. Same drift class as Tasks 6, 7 and 8.

### Task 8 — batch 3, the 21 write fan-outs plus the `BlockingZSet` / `BGroup` delegate chain (2026-12-07)

**Commit:** `refactor: migrate the cross slot write fan outs to the slot hub`.

**Red step observed:** the residual spec, the delegate spec and `CrossSlotLsnTest` all failed at 46 / 54.

**Suite:** Step 4's fourteen suites green — **322 tests, 0 failures**.
**Ratchet:** `R1 = 25`, `R2 = 33` — the plan's Task 8 targets (both −21).
**Visibility:** `Field issues: 0`, `Method issues: 0`.
**JaCoCo:** `CGroup` 24/25, `MGroup` mset/msetnx 75/83 and migrate 56/61, `SGroup` finishSetStore 16/20, `ZGroup.saveRedisZSet` 17/17, `DGroup.dumpBytes` 48/51, `GGroup.saveRedisGeo` 6/6, `PGroup.saveHll` 22/22, `BlockingZSet.onZSetSaved` 17/20, `RGroup.rename` 19/21.

**Three real defects caught and fixed:**

1. **`dictMap` and `slotNumber` are `BaseCommand` fields, so reading them inside a hand-off lambda captures `this`.** The first green attempt reported `R1 = 35` instead of 25: 10 extra captures from `dictMap` reads in `SGroup` (5), `ZGroup` (3), `GGroup` (1) and a `slotNumber` read in `MGroup.migrate` (1). Fixed by hoisting `final DictMap dictMapFinal = DictMap.getInstance();` (a static call, so not a capture) and `final short slotNumberFinal = slotNumber;` before each hand-off — exactly R2-N10 b's rule.
2. **I wrongly deleted `dGroup.from(this)` in `MGroup.migrate`.** The **same-worker** MIGRATE path at `:642` still calls `dGroup.dumpBytes(...)`, so `dGroup` needed the bypass and worker services; removing it made `MGroupTest.'test migrate'` fail with `Ownership violation: ShardStorage.getValueBytesByCv`. Restored, with a comment saying only the **cross-worker** lambda stopped using `dGroup`.
3. **`SGroup.saveRedisSet`'s `ShardContext` twins were package-private** but are now called from `io.velo` specs (`CrossSlotLsnTest`, `ShardStorageTest`) — `scripts/test_field_access_check.sh --include-methods` reported 3 method issues. Widened the two twins to `public static`, matching the already-`public static` `getRedisSet` / `getRedisList`; the `BaseCommand` forms stay package-private delegates.

**Deviations from the plan:**

1. **The plan's Step 1 `R1` residual "BGroup 7, RGroup 6, everything else 0" (= 13) is wrong**, like Task 6's "R1 == 0 for all eight". `BlockingList` (2) and `MyRDBVisitorEventListener` (10) still hold their Task 9 / Task 10 capturing sites, so the true residual is **25**. The spec asserts 25.
2. **`CGroupTest`'s dst-failure injection was re-targeted at the bypass store.** `ThrowOnDstCGroup` overrode the instance `getCv`, which the migrated lambda no longer calls; a new `ThrowingByPassGetSet` throws for the dst key instead — the seam `ShardStorage.exists` / `setCv` actually reach under byPass. The contract it protects is unchanged: a dst-side throw must complete the async reply exceptionally, not hang.
3. **`CrossSlotLsnTest` runs the store on the destination slot's owner**, not a foreign worker — `ShardStorage.set`'s owner guard correctly rejects the latter, which is itself worth pinning.
4. **`saveHll` / `saveHllBytes` / `getHllWithBytes` / `getHll` / `lmpopOneKey` / `dumpBytes` keep private instance wrappers** over their static twins, so their same-worker callers are untouched — the pattern Task 7 introduced.
5. **`GGroup.saveRedisGeo` keeps its `@VisibleForTesting` instance wrapper** over a new `private static` twin, because `GGroupTest.groovy:880` calls it (R4-N6 b).
6. **`DGroup.isUseHH` became `static`** reading `LocalPersist.getInstance()`, and `dumpBytes` takes an explicit `short slotNumber` for `BaseCommand.slot(fieldKey, slotNumber)` — R4-N4 a.

### Task 7 — batch 2, the 13 read fan-outs (2026-12-07)

**Commit:** `refactor: migrate the cross slot read fan outs to the slot hub`.

**Red step observed:** the residual spec failed at 59 / 67.

**Suite:** Step 4's ten suites green — **275 tests, 0 failures**, including the 12 byPass + cross-slot suites (`SGroupTest.groovy:1734-1747`, `ZGroupPart2Test.groovy:684-685`) that are the R3-N2 guard for `ShardOpts`.
**Ratchet:** `R1 = 46`, `R2 = 54` — the plan's Task 7 targets (both −13).
**JaCoCo:** `MGroup` mget 25/27, `PGroup` helpers 45/51, `SGroup.getRedisSet` 5/5, `ZGroup` getters 16/16, `LGroup.lmpopOneKey` 23/23, `EGroup.exists` 16/16, `BGroup.readBitopSourceValues` 8/8, `ZGroup` zmpop sources 13/13.
**Visibility:** `Field issues: 0`, `Method issues: 0`.

**First batch with capturing lambdas.** Every helper that reached storage gained a `(ShardContext ctx, ShardOpts opts, ...)` static twin; the `BaseCommand`-taking forms are one-line delegates (D13). `LGroup.saveRedisList`'s twins landed here, ahead of Task 8, because the static `lmpopOneKey` calls it at `:675` (R5-N1). `PGroup.getHll` has its three callers (`:500`, `:518`, `:582`) routed through the twin (R6-N1).

**Deviations from the plan:**

1. **The Task-6 residual spec moved with the ratchet**: it had pinned `BGroup == 9`; Task 7 takes `:724`, so it is now 8. Same class of drift as Task 6's FGroup — every per-file residual spec a later task touches must move, not only the two baseline specs.
2. **`getHllWithBytes` keeps a private 1-arg instance wrapper** rather than converting its five same-worker callers (`:441, 451, 575, 642, 743`) — they call the wrapper, which builds `shardContext(s.slot())` + `shardOpts()` and delegates to the static twin. Same for `getHll` and `lmpopOneKey`. The plan said those callers "pass a context + opts built from `this`"; a wrapper is the same thing with one site instead of five.
3. **The `Promises.all(...)` aggregation after each per-slot loop is kept.** It runs on the **caller's** reactor (the command executes on a slot worker), which is inside the reducer's single-reactor assumption; only the per-slot `asyncCall` became `SlotHub.invoke`. The Task-4 race applied to a fan-out subscribed **off-reactor**.

### Task 6 — batch 1, the 11 capture-free Java sites (2026-12-07)

**Commit:** `refactor: migrate the capture free hand off sites to the slot hub`.

**Red step observed:** the new residual spec failed with `AGroup` at R2 1 (need 0); the global ratchet read 59 / 78.

**Suite:** Step 4's nine suites green.
**Ratchet:** `R1 = 59`, `R2 = 67` — the plan's Task 6 targets.
**Visibility:** `Field issues: 0`, `Method issues: 0`.
**Split:** six `post` (`BlockingList:635`, `BlockingZSet:418`, `BGroup:1461/1474/2215`, `FGroup:177`) and five `invoke` (`DictMap:193`, `SocketInspector:1087`, `AGroup:513`, `FGroup:123`, `KGroup:107`), as R2-N7 / R2-N14 f prescribe. `DictMap` and `SocketInspector` are `invoke` + `.whenException`, never `post` — `post`'s inline rethrow would escape the `DictMap` monitor / the socket inspector.

**JaCoCo:** `DictMap` branch 10/10, `KGroup` 9/9, `AGroup` 14/15, `BGroup:1455-1480` 14/14, `BlockingList`/`BlockingZSet` removeEverywhere 9/12 each, `FGroup.failover` 36/44, `SlotHub` 74/81.

**The plan's Step 1 assertion "R1 == 0 for all eight" was wrong for two files.** `BlockingList` (2) and `BlockingZSet` (1) still hold their **Task 9** capturing sites (`:477`, `:523`, `:384`) — the plan's own inventory lists them as R1 violations owned by Task 9. The spec asserts the correct residuals (2 and 1) instead of 0.

**Deviations from the plan:**

1. **Two earlier residual specs had to move with the ratchet.** `test no do sth in slots call site remains` (Task 4) had pinned `FGroup == 2`; Task 6 migrates `FGroup:123` / `:177`, so it is now 0. The plan's "lowers the baselines" step names only the two baseline specs, but every per-file residual spec a later task touches must move too.
2. **`SocketInspectorTest` gained `test on disconnect releases a bound downstream session through the slot hub`** — the converted `onDisconnect` downstream branch had **zero** coverage before this task (11 of 15 lines), so the rewritten site was unverified. The spec binds a downstream session to a real harness slot with a `DownstreamRegistry`, disconnects, and asserts the binding is cleared on the calling thread before the hop. 9/15 after; the 3 remaining are the `whenException` log path and the null-registry guard.
3. **`BlockingList`/`BlockingZSet.removeEverywhere` hoist `final var rawKey = slotWithKeyHash.rawKey()`** before the `post`, so the lambda captures a `String` rather than the loop's `slotWithKeyHash` — `SlotWithKeyHash` is not a `BaseCommand`, so `R1` would not flag either, but the hoist keeps the capture surface to a plain value.

### Task 5 — migrate `LocalPersist.cleanUpAsync` to `SlotHub.invokeAllFuture` (2026-12-07)

**Commit:** `refactor: run local persist clean up through the slot hub`.

**Red step observed exactly as predicted:** `LocalPersistTest.'test clean up async runs on every slot owner'` failed on the R2 assertion — `LocalPersist` had **2** deprecated-helper call sites (`doSthInSlots`'s internal `asyncCall` and `cleanUpAsync`), not 1 — while the behavioural half passed.

**Suite:** Step 4's set (`LocalPersistTest`, `MultiWorkerServerTest`, `OneSlotTest`, `OwnershipViolationTest`, `SlotHubCaptureCheckTest`) green.
**Ratchet:** `R1 = 59`, `R2 = 78`; `LocalPersist` is down to its single surviving site.
**JaCoCo:** `cleanUpAsync` 6/7 lines, 1 partial (the null-`indexHandlerPool` branch), 0 not-covered.
**Visibility:** `Field issues: 0`, `Method issues: 0`.

**The migration also removed a latent race.** The old `cleanUpAsync` had the same shape that caused Task 4's flake — `Promises.all(promises)` over a fan-out to every loop, subscribed from the **launcher** thread. `MultiWorkerServer.onStop` calls it with a 30 s `get`, so a lost completion would have surfaced as a shutdown timeout. `invokeAllFuture`'s `CompletableFuture.allOf` aggregation is thread-safe across the loops.

**Deviations from the plan:**

1. **The thread-ownership assertion is its own spec method**, `test invoke all future runs each slot body on that slot owner thread`, rather than a second half of the cleanup spec. The plan's R3-N10 (a) wording put both halves in one method; separating them keeps the cleanup spec from depending on a harness it has just torn down. It records, per slot, the thread the body ran on and asserts it equals `harness.owners[slot % 2].ownerThreadId()`.
2. **The cleanup spec does not call `harness.stop()`** — `cleanUpAsync()` has already run `cleanUp()` on every slot, so `stop()`'s second `cleanUp()` would be a double teardown. It stops the handlers / task runnables / loops directly and then `resetForTest()`s.
3. **`cleanUpAsync` keeps the `indexHandlerPool.cleanUp()` tail inside a `.thenApply`** on the aggregated future, so it runs only after every slot finished and only on success — the same ordering the old `whenComplete` had.

### Task 4 — migrate the 8 `doSthInSlots` call sites to `SlotHub.invokeAll` (2026-12-07)

**Commit:** `refactor: migrate the do sth in slots call sites to the slot hub`.

**Red step observed with the plan's exact predicted numbers:** the two residual specs failed with R2 per file DGroup 2 (need 1), FGroup 3 (need 2), IGroup 2 (need 0), RGroup 8 (need 7), ClusterxCommand 5 (need 4), ManageCommand 4 (need 3), InfoCommand 1 (need 0) — 25 total — and `IGroup` at R1 2 (need 0); the global ratchet read 62 / 87.

**Suite:** the Step 4 green set plus `ShardStorageTest` / `BaseCommandTest` — green, 0 failures.
**Ratchet:** `R1 = 59`, `R2 = 79` — exactly the plan's Task 4 targets. Per-file residuals match the Step 1 list.
**JaCoCo:** `IGroup` ingest csv/json/parquet 90/103, ingest sst 40/43, `RGroup.randomkey` 23/30, `DGroup.dbsize` 12/16, `FGroup.flushdb` 23/27, `SlotHub.invokeAll` + `aggregate` 32/32.
**Visibility:** `Field issues: 0`, `Method issues: 0`.

**One real production bug found and fixed — `SlotHub.invokeAll` was not thread-safe off-reactor.** `SlotHubTest.'test invoke all future aggregates every slot'` failed 2 of 3 isolated runs with a `TimeoutException`. Root cause: `invokeAll` aggregated with ActiveJ's `Promises.all(promises).map(...)`, but `AbstractPromise` keeps its listener in a plain `protected Object next` and `Promises.all`'s reducer keeps a plain counter — both reactor-confined by design. A fan-out whose per-slot promises complete on **four different loop threads**, subscribed from a **foreign** thread, races that reducer and intermittently loses a completion. `OneSlot.asyncCall` never had this shape (it fans out to one slot). `invokeAll` now aggregates through `CompletableFuture.allOf` (thread-safe by construction) and keeps the reactor-confinement contract by wrapping with `Promise.ofFuture` only when the caller is on a reactor. After the fix: 3/3 isolated runs green. **This is a correction to the plan's D11 wording** — D11 preserved the three-branch shape for `invoke`, but `invokeAll` is new fan-out code and must not use the reactor-confined reducer on its non-reactor branch.

**Deviations from the plan:**

1. **Groovy closures carry an explicit parameter type** — `{ ShardContext ctx -> ... } as ShardFn`, not `{ ctx -> ... }` — at all three `dyn/src` sites, per the human's style instruction. The same form applies to every later Groovy migration (Task 11). `ShardContext` is imported in each file.
2. **`ClusterxCommandTest`'s `asyncCall` override and its two `syncCallFailure` sub-cases were removed in this task, not Task 12.** The spec's `throwingSlot` overrode `asyncCall` to throw synchronously; once `CLUSTER RESET` goes through `SlotHub.invokeAll`, that override is dead and the "runOnSocketReactor body throws synchronously" cases were unreachable (the reply fell through to a `BulkReply`). The `flush()` override — the injection point the migrated code actually reaches — is kept, and its three sub-cases already cover the same exception shapes (`'boom flush'`, nested `CompletionException`, null message), so nothing is lost. Task 12's instruction to remove the override is thereby already satisfied.
3. **`SlotHubCaptureCheckTest.'test run reports both rules and exits non zero'`** — an extra Task 1 spec that hard-codes the baseline in its assertions — was lowered to 59 / 79 alongside the two baseline specs. The plan's "lowers the baselines" step named only the two.
4. **The `IGroup` per-slot lambdas use `BaseCommand.slot(key, slotNumberFinal)`** (String overload at `:737` for csv/json/parquet, `byte[]` overload at `:748` for sst) with `final short slotNumberFinal` and `final ShardOpts opts = shardOpts()` hoisted before the hand-off, exactly as R2-N11 / D13 prescribe. `ShardStorage.set(ctx, opts, ..., 0, 0L, false)` replaces the instance `set(...)`.

### Task 3 — `ShardOpts`, `ShardStorage`, `BaseCommand` delegation, `@Deprecated` helpers (2026-12-06)

**Commit:** `refactor: extract shard storage from base command and deprecate the closure hand offs`.

**Red step observed:** `ShardStorageTest` compiled (the spec is in `io.velo`, so Groovy resolved the missing classes dynamically) and failed **10 of 21** methods with `MissingPropertyException: No such property: ShardOpts` / `MissingMethodException: No signature of method: getByPassGetSet / shardContext / servicesSnapshot`. Not an assertion failure.

**Suite:** `io.velo.ShardStorageTest` — **21 methods, 0 failures, 0 errors**. Step 4's full regression set green: **220 tests, 0 failures** (`ShardStorageTest`, `BaseCommandTest`, `OneSlotTest`, `LocalPersistTest`, `RequestHandlerTest`, `CompressStatsTest`, `OwnershipViolationTest`, `SlotHubTest`, `WGroupTest`, `SocketInspectorTest`, `MGroupTest`, `DGroupTest`).
**JaCoCo:** `io.velo.ShardStorage` 291/313 lines, 17 partial, 5 not-covered (**93.0 %**); `io.velo.ShardOpts` 4/4 (**100 %**). The 5 uncovered lines are rare error paths — an expired cv, two big-string write failures, and the train-sample-list overflow branch — none on the extraction's correctness path.
**Ratchet:** unchanged — `R1 = 62`, `R2 = 87` (no call site migrated; `LocalPersist:296` untouched).
**Visibility:** `scripts/test_field_access_check.sh --include-methods` → `Field issues: 0`, `Method issues: 0`.

**One real production bug the regression set caught:**

- **`shardOpts()` was cached, and caching it is unsound.** `BaseCommandTest.'test set'` failed with `fileIdList.size() > 0` false: the big-string branch never ran. The cause is that `bigStringNoMemoryCopy` / `socket` / `byPassGetSet` are written **directly by the spec tree at 271 sites**, which cannot invalidate a cache, so the cached `ShardOpts` still had `big == null`. `shardOpts()` is now uncached (a four-field record — cheap). **Only `servicesSnapshot()` stays cached**, as R3-N9 requires, and that is safe: a sweep found **zero** direct writes to `compressStats` / `trainSampleJob` / `sampleToTrainList` / `trainSampleListMaxSize` in the test tree, and the single `snowFlake` write (`BaseCommandTest.groovy:231`) goes through `setSnowFlake`, which invalidates.

**Deviations from the plan:**

1. **`shardOpts()` is deliberately uncached** (see above). R3-N9 asked only for the services snapshot to be cached.
2. **`ShardStorage` reaches `SlotWithKeyHash` through its accessors** (`s.rawKey()`, `s.slot()`, `s.bucketIndex()`, `s.keyHash()`), not the field syntax `BaseCommand` uses. `SlotWithKeyHash` is a record, so its components are private final fields accessible as fields only from the enclosing `BaseCommand`.
3. **`ShardStorage.setNumber` and `ShardStorage.handleTrainSampleResult` are public statics**, with `BaseCommand` keeping wrappers. The plan said the four instance helpers are "COPIED, not moved"; `putToOneSlot` becomes a `ShardStorage` static as specified, and `setNumber` / `loadBigStringBody` / `handleTrainSampleResult` stay on `BaseCommand` as wrappers.
4. **Four spec methods were corrected after the first green attempt**, all spec-side:
   - `test set with a null owner is unchecked` now asserts that **`ShardStorage`'s guard is null-tolerant** — the thrown `OwnershipViolationException` must come from `OneSlot.put`'s own Phase 1 guard ("OneSlot owner not bound"), not from `ShardStorage.guard`. The original assertion expected no exception at all, which is wrong: the write still needs a slot owner.
   - `test get value bytes by cv with a null slot with key hash` calls the **public 2-arg** `getValueBytesByCv(cv, null)` rather than the package-private 1-arg `@TestOnly` overload, which Groovy will not dispatch from an `SGroup` receiver. The 2-arg call with `null` exercises exactly the wrapper's null branch.
   - `test services snapshot is cached per command instance` invalidates through `setSnowFlake` rather than `resetContext(null, null, null, null)`, which NPEs on the null `Request`.
   - `test set with a null owner is unchecked` also had to null the owner of **the key's own slot**, not slot 0 — `BaseCommand.slot('k3', 4)` does not necessarily hash to slot 0.

### Task 2b — single-slot SET / GET benchmark (2026-12-06)

**Commit:** `perf: add the single slot base command set get benchmark`.

**Pre-Task-3 baseline — the numbers Task 14 Step 2b compares against:**

```text
./gradlew :jmh --rerun -Pjmh.includes="BenchmarkBaseCommandSetGet" -Pjmh.iterations=10 -Pjmh.fork=1

Benchmark                                     Mode     Cnt        Score    Error  Units
BenchmarkBaseCommandSetGet.get              sample  646850       85.755 ±  0.542  ns/op
BenchmarkBaseCommandSetGet.get:get·p0.50    sample               80.000           ns/op
BenchmarkBaseCommandSetGet.set              sample  413610      801.124 ± 11.507  ns/op
BenchmarkBaseCommandSetGet.set:set·p0.50    sample              733.000           ns/op
```

| | p50 | mean |
|---|---|---|
| `get` | **80.000 ns/op** | 85.755 ± 0.542 |
| `set` | **733.000 ns/op** | 801.124 ± 11.507 |

**Ratchet:** unchanged — `R1 = 62`, `R2 = 87` (the benchmark touches no `src/main` or `dyn/src` code).

**Two things the benchmark's own red/green caught:**

1. **The keys hash across all four slots, not just slot 0.** The first version bound only slot 0's owner and handler, so `putToOneSlot` reached slots 1-3 with an unbound owner and threw `OwnershipViolationException: OneSlot owner not bound`. Setup now binds every slot to the JMH worker thread. A note in the benchmark's javadoc records why.
2. **`@BenchmarkMode(Mode.AverageTime)` reports the mean, but the design's budget is p50** (`docs/plans/2026-12-02-thread-ownership-model-design.md:258`). Switched to `Mode.SampleTime`, which emits the percentile table above.

**Deviations from the plan:**

1. **`build.gradle`'s `jmh` block now honours `-Pjmh.iterations` / `-Pjmh.fork` / `-Pjmh.includes`** with the previous `1` / `1` / `['SlotCalc*']` as defaults, coercing the `String` properties to `Integer` / `List<String>` as the plan requires. Verified: `-Pjmh.includes="BenchmarkBaseCommandSetGet"` selects exactly that benchmark, and a bare `./gradlew jmh` still runs `SlotCalc*`.
2. **Setup binds owners through `localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())`**, the documented `@TestOnly` path `BenchmarkLocalPersistPut` uses, plus an explicit `if (oneSlot.owner() == null) throw` guard so an unbound owner fails loudly at setup instead of inside the first measured operation.
3. **The benchmark pins `SLOT_WORKERS = 1` and `SLOT_NUMBER = 4`** and sets every slot's event loop to `null`, so no hand-off happens and the measured cost is the `BaseCommand` wrapper plus the storage body — which is what the 1 % budget is about.

### Task 2 — `ShardServices`, `ShardContext`, `ShardFn`, `SlotHub` (2026-12-06)

**Commit:** `feat: add the slot hub message only hand off primitive`.

**Red step observed as the plan predicted:** `./gradlew :test --tests "io.velo.SlotHubTest"` failed in `:compileTestGroovy` with `unable to resolve class ShardServices` / `ShardFn` / `SlotHub` / `ShardContext` — not an assertion failure.

**Suite:** `io.velo.SlotHubTest` — **25 methods, 0 failures, 0 errors**. Step 4's regression set (`SlotHubTest`, `OwnershipViolationTest`, `ShardOwnerTest`, `LocalPersistTest`) green.
**JaCoCo:** `io.velo.SlotHub` 66/66 lines, 0 partial, 0 not-covered (**100 %**); `io.velo.ShardContext` 12/14 lines covered, 2 partial, 0 not-covered (**100 %** lines); `io.velo.ShardServices` 2/2 (**100 %**). All three `invoke` branches, both `invokeAll` branches, `post`'s inline-rethrow / submit-log / uninitialized / no-eventloop paths, both `*Future` variants and every `ShardContext.of` path are covered.
**Ratchet:** unchanged — `R1 = 62`, `R2 = 87`.
**Visibility:** `scripts/test_field_access_check.sh --include-methods` → `Field issues: 0`, `Method issues: 0`.

**Two production bugs the specs caught (both fixed before the commit):**

1. **`LocalPersist.oneSlot(99)` throws `ArrayIndexOutOfBoundsException`, it does not return null.** `SlotHub.invoke` / `post` guarded on `oneSlot == null`, which never fires for an out-of-range slot, so an uninitialized-slot hand-off escaped as an `AIOOBE` instead of a failed promise / counted `post` failure. Both now guard on `localPersist.isOneSlotInitialized(slot)`, which does bounds-check.
2. **`ShardContext.of` mis-resolved `trainSampleListMaxSize`.** It is an `int`, so it has no null state; `BaseCommand.java:1195` takes the handler's value unconditionally when a handler is bound. Revision 5's rule said "the handler's value when the handler is non-null **and** that component is non-null", which is unsatisfiable for an `int`, and my first implementation approximated it with `!= 0` — wrong whenever a handler legitimately binds `0`. `ShardContext.of` now matches `BaseCommand` exactly: the three nullable references (`snowFlake`, `compressStats`, `trainSampleJob`) fall back when the handler's own value is null; `sampleToTrainList` (a `final` field) and `trainSampleListMaxSize` (an `int`) are taken from the handler as-is.

**Deviations from the plan:**

1. **Seven extra spec methods beyond the plan's 19** (25 total), added to cover the paths Task 2 Step 5 requires but the plan's method list did not name: `test invoke on an uninitialized slot returns a failed promise`, `test invoke inline failure becomes a failed promise and does not throw`, `test invoke without an event loop runs inline and fails into the promise`, `test invoke from a non reactor thread propagates the exception`, `test post on an uninitialized slot counts a failure and does not throw`, `test post runs inline on the owner thread`, `test post without an event loop runs inline and counts a failure`. Without them `SlotHub` would have shipped at 68 % and `ShardContext` at 59 %.
2. **`test shard context of with fallback uses the fallback services` asserts the null-slot path** (`ShardContext.of(null, fb)`), not an unbound handler. The plan's R2-N2 recipe (`resetForTest()` + `addOneSlot`) destroys the harness's `LocalPersist` state and, because `forkEvery = 1` is per class, poisoned every later method with a `RocksDBException: lock hold by current process`. The unbound-handler case is covered instead by `test invoke on a slot with no bound handler uses the fallback services`, which unbinds the handler **in place** and restores it.
3. **`SlotHub.postFailureCount()`** is the concrete accessor for the "increments a failure counter" clause of the pinned `post` contract; the plan named the counter but not the accessor.
4. **`invokeAll` skips uninitialized slots via `isOneSlotInitialized`**, and `invoke` / `post` do the same before touching `oneSlot(slot)` — the same bounds-check fix as bug 1 above.

### Task 1 — capture-check spike (2026-12-06)

**Commit:** `test: add the slot hub capture check and its baseline ratchet` on `feat/thread-ownership-phase2`.

**Measured baseline — matches the plan exactly, no reconciliation needed:**

| | Plan | Measured |
|---|---|---|
| `R1` (Java) | 62 across 15 files | **62** — BGroup 9, BlockingList 2, BlockingZSet 1, CGroup 1, DGroup 1, EGroup 1, GGroup 3, IGroup 2, LGroup 1, MGroup 6, MyRDBVisitorEventListener 10, PGroup 3, RGroup 8, SGroup 8, ZGroup 6 |
| `R1` (Groovy `dyn/src`) | measured, expected 0 | **0** |
| `R2` | 87 | **87** |

`scripts/slot_hub_capture_check.sh --no-color` → `R1: 62`, `R2: 87`, exit 1. `persist/index/**` appears in neither list. The four R3-N8 / R3-N3 fixture shapes all behave as asserted, and the source-scan fallback was not needed (D4 option A taken).

**Suite:** `io.velo.SlotHubCaptureCheckTest` — 18 methods, 0 failures, 0 errors.
**Visibility:** `scripts/test_field_access_check.sh --include-methods` → `Field issues: 0`, `Method issues: 0`.
**JaCoCo:** `io.velo.tools.SlotHubCaptureCheck` 760 lines, 601 covered, 64 partial, 95 not covered (**79.1 %**). All the paths Task 1 Step 5 names are covered — both scan entry points, the worklist's merge-at-label and back-edge paths, the `LambdaMetafactory`-only filter, and every predicate branch (non-static handle / captured arg / allowlisted type / class allowlist / `doSthInSlots` exemption / `SlotHub` position 2 / unbound method reference / non-lambda indy). **Warning: 79.1 % is just under the 80 % guideline.** The 95 uncovered lines are the abstract operand-stack model's rarely-emitted opcodes (`DUP_X2`, `DUP2_X1`, `DUP2_X2`, `SWAP`, `LCONST`/`DCONST`, `LCMP`, `MULTIANEWARRAY`, …) plus a few edge branches; none is on the attribution path the rule depends on, and adding synthetic opcode fixtures would be coverage theatre rather than risk reduction.

**Deviations from the plan (written back per the skill):**

1. **The Step 2 red step was skipped — a TDD process deviation.** The plan's Step 2 expects `./gradlew :test --tests "io.velo.SlotHubCaptureCheckTest"` to fail with `unable to resolve class io.velo.tools.SlotHubCaptureCheck`. In execution the Java fixture was written first (it compiles, so it cannot go red), then the tool, then the spec. The spec's red state was therefore never observed. Mitigating evidence: the fixture's 10 shapes were verified against `javap -v` **before** the tool was written, so the tool was built against measured bytecode rather than assumed shapes, and the first full run produced 7 violations on the fixture — exactly the 7 expected rejections. **This must not become the pattern for Tasks 2-14.**
2. **An exception-handler frame carries one stack entry, not an empty stack.** The plan's `R1` step 1 says "exception-handler labels merge with an empty operand stack". A JVM handler frame always holds the thrown object, so an empty stack under-flows on the handler's `ASTORE`. Seeded with one `EMPTY` entry instead.
3. **The worklist merges monotonically and clamps the operand stack.** Two model corrections, both required to terminate:
   - the transfer is size-sensitive, so `out` is **not** monotone in `in`; the exit frame is therefore **unioned** into the stored frame rather than replaced, which keeps it monotone and guarantees convergence;
   - `Type.getSize()` is **0 for `void`**, so a void call must push nothing (an earlier version pushed a phantom entry per void call and drifted 58 methods); and the modelled stack is clamped at the method's `maxStack` so it cannot grow without limit around a back edge.
4. **Two methods still hit the `maxStack` clamp** — `io.velo.command.GGroup#geosearch` and `io.velo.command.ZGroup#zdiff`. The tool reports them under `limits:`. Both still produce their full expected violation counts (GGroup 3, ZGroup 6), so nothing is lost today, but the limit is real and printed.
5. **Two extra spec methods** beyond the plan's 16: `test java fixture plain function value is not a hand off` (a `Function`-typed value that never reaches a helper must not be flagged) and `test run reports both rules and exits non zero` (exercises the CLI path, which `main` used to hide behind `System.exit`; `run(String[], PrintStream)` was extracted for that). 18 methods total.
6. **A `hasHelper` early exit** skips the dataflow for any method containing no hand-off call, and a `sites.isEmpty()` early exit skips it for any method with no `LambdaMetafactory` site. Both are pure optimisations — they cannot change a verdict.
---

### Task 13 — run each migrated command group on two bound workers (2026-12-07)

**Commit:** `test: run each migrated command group on two bound workers`.

**Result: pure test-tree addition, 25 files, zero production diff.** `git status --short | rg "src/main|dyn/src"` is empty. The 24 suites each gained one `def 'test <group> runs on two bound workers'()` method, and `MultiWorkerTestHarness.groovy` gained `assertEverySlotBound()` at `:184` (+17 lines, no other harness change).

**Step 2 red was for the right reason.** Before the harness method existed, `AGroupTest`, `BGroupTest` and `DictMapTest` all failed with `groovy.lang.MissingMethodException: No signature of method: assertEverySlotBound` — a missing method, not a behavioural assertion. `:compileTestGroovy` stayed `BUILD SUCCESSFUL` throughout because Groovy resolves the call dynamically, so the red is a runtime one.

**The seven `initSlotRuntimeBindings` sites were left unchanged (R3-N14), as the plan directs.** `RGroupTest.groovy:318/441/1145`, `BGroupTest.groovy:1725/2172/3013` and `LGroupTest.groovy:1298` still build `RequestHandler[2]` with null elements. The invariant is satisfied by the new per-suite method building its own harness, so no existing spec's ownership context was perturbed.

**Step 4: 533 tests, 0 failures** across the 24 suites plus `OwnershipViolationTest` (whose 8 specs are unaffected).

**Step 5: `Field issues: 0`, `Method issues: 0`; `R1: 0`, `R2: 0`** — the ratchet is unchanged by a test-only task.

**The new `getRequestHandler()` half is load-bearing — verified by mutation, not by a green run.** `MultiWorkerTestHarness` is test-source, so `jacocoTestReport` does not instrument it and no JaCoCo line confirmation is available for this task. In its place, inverting that one assertion to `== null` made `AGroupTest` and `HGroupTest` fail with `java.lang.AssertionError: slot 0 has no bound RequestHandler`; the mutation was reverted and both went green again. `OwnershipViolationTest:167-168` asserts only the event-loop half, so nothing in the tree previously checked the handler binding.

**One documented exception was recorded (`HGroupTest`).** The plan anticipated that `FGroupTest`'s `FAILOVER` might not run under the harness because of missing `RoleController` state; the new method drives `flushdb` and `FGroupTest` is green with a real cross-worker hand-off, so the anticipated `FGroupTest` exception did not materialise. However, `HGroup.java` has zero `SlotHub` call sites (every hash command is single-slot), so `HGroupTest.groovy:3658-3693` carries a `DOCUMENTED EXCEPTION` Javadoc: it runs `hset`/`hget` on two bound workers to verify owner-thread execution and asserts `handoffCount() == handoffBefore` instead of `> handoffBefore`.

**Deviations — all six were wrong probe commands in the generated specs, not harness or production defects:**

1. **`DictMapTest` asserted a legitimately-null reply.** `DictMap.getDict('probe')` returns `null` for an untrained prefix, so `reply != null` was a bad assertion, not a binding failure. The `when:` now resolves the process-wide `DictMap.instance` singleton.
2. **Eight suites hit `OwnershipViolationException` executing from the spec thread.** The spec thread owns nothing, so a command resolving a harness-owned slot is correctly rejected — the ownership check doing its job. Those commands now run through `harness.runOnWorker(...)` on the worker that owns the resolved slot. This is the D12 enforcement working, not a regression.
3. **`CGroupTest`'s `copy` must run on the *source* key's owner.** `CGroup.copy()` (`:620-702`) reads `src` via `getCv` on the **current** thread and only fans **dst** out through `SlotHub.post(..., "CGroup.copyCrossWorker")`. Running on dst's owner, or on worker 0, violates ownership on the src read. The spec now computes `BaseCommand.slot('src', (short) 4).slot() % 2` and sets `crossRequestWorker = true`.
4. **`IGroupTest`'s `info` is not runnable under a bare harness.** It needs `LocalPersist.currentThreadFirstOneSlot` (`IllegalStateException: No one slot for current thread`) and delegates to the dyn loader, whose `CachedGroovyClassLoader.gcl` is null (`NullPointerException` on `parseClass`). `incr` is used instead — a plain single-slot command that resolves its own slot.
5. **`EGroupTest` / `MGroupTest` drive multi-key commands.** `exists a b` and `mget a b` span two slots, so they set `crossRequestWorker = true` and let the per-slot fan-out hand the second key to its own owner — which is exactly the migrated cross-slot path this spec is meant to exercise. Picking a single hard-coded owner was wrong for them; the fan-out is the point.
6. **The three Groovy suites used a ctor that does not exist.** The generated `new ClusterxCommand(null, null, null)` + `from(BaseCommand.mockAGroup(...))` matched no constructor. The real ctors are `ClusterxCommand(CGroup)`, `ManageCommand()` / `ManageCommand(MGroup)` and `InfoCommand()` / `InfoCommand(IGroup)`; the no-arg forms are used, and the commands run on the owning worker.

---

### Task 14 — regression, static checks, doc sync, and plan commit (2026-12-07)

**Commits on `feat/thread-ownership-phase2` (15, in task order):**

| Task | Commit | Subject |
|---|---|---|
| plan | `5ef308bd` | docs: add the approved thread ownership phase 2 plan |
| 1 | `fec8cb92` | test: add the slot hub capture check and its baseline ratchet |
| 2 | `adbfeed1` | feat: add the slot hub message only hand off primitive |
| 2b | `5e98b8d5` | perf: add the single slot base command set get benchmark |
| 3 | `0f50e17e` | refactor: extract shard storage from base command and deprecate the closure hand offs |
| 4 | `feaa2a37` | refactor: migrate the do sth in slots call sites to the slot hub |
| 5 | `627771e0` | refactor: run local persist clean up through the slot hub |
| 6 | `e250c68c` | refactor: migrate the capture free hand off sites to the slot hub |
| 7 | `776c44fc` | refactor: migrate the cross slot read fan outs to the slot hub |
| 8 | `c333bc0b` | refactor: migrate the cross slot write fan outs to the slot hub |
| 9 | `34b15da7` | refactor: migrate the blocking and move chain hand offs to the slot hub |
| 10 | `bfd79b26` | refactor: migrate the load rdb listener writes to the slot hub |
| 11 | `681517a9` | refactor: migrate the groovy cluster and manage hand offs to the slot hub |
| 12 | `13ea4369` | refactor: delete the deprecated closure hand off helpers |
| 13 | `a0b7ca58` | test: run each migrated command group on two bound workers |

**Step 1 — the enumerated 45-suite regression set: `BUILD SUCCESSFUL`, 0 failures, 0 errors** (`BaseCommandTest`, `RequestHandlerTest`, `MultiWorkerServerTest`, `OneSlotTest`, `LocalPersistTest`, `ShardOwnerTest`, `OwnershipViolationTest`, `SlotHubTest`, `ShardStorageTest`, `SlotHubCaptureCheckTest`, `CrossSlotLsnTest`, `CompressStatsTest`, `TrainSampleJobTest`, `SnowFlakeTest`, `DictTest`, `DictMapTest`, `SocketInspectorTest`, `CompressedValueTest`, `RedisHHTest`, `SimpleGaugeTest`, the 21 command-group suites, `RGroupMoveChainThreadTest`, `WGroupTest`, `ClusterxCommandTest`, `ManageCommandTest`, `InfoCommandTest`, `CommandCommandTest`).

**Step 2 — static checks:** `Field issues: 0`, `Method issues: 0`; `R1: 0`, `R2: 0`, exit 0. The exit-criterion `rg` returns **exactly the three sanctioned fixture hits** (`SlotHubCaptureFixture.java:37/145/150`, R4-N9 c) and **zero** in `src/main`, `dyn/src` and `dyn/test`. **Exit criterion met: no deprecated hand-off helper is left in production or dyn code, and both capture checks are green.**

**Step 2b — the ≤ 1 % p50 budget is NOT met on `get`, and the plan's prescribed remedy does not work. This needs a human decision.**

Measured with the identical Task 2b command (`-Pjmh.iterations=10 -Pjmh.fork=1`):

| | baseline (Task 2b, pre-Task-3) | post-Task-12, 3 runs | median delta |
|---|---|---|---|
| `get` p50 | **80.000** ns/op | 87.000 / 85.000 / 86.000 | **+7.5 %** |
| `set` p50 | **733.000** ns/op | 750.000 / 750.000 / 743.000 | **+2.3 %** |

Step 2b says that if the budget is missed "the fix is in Task 3 (extend the cache — e.g. memoise the `ShardContext` per `(slot, owner)` on the command instance, invalidated alongside `servicesSnapshotCache`), **not** a new task". **That remedy was implemented, measured, and is counterproductive — it cannot work on this path:**

1. **A single-slot `SET` / `GET` makes exactly one `shardContext(...)` call per operation.** `ShardStorage` never re-enters `shardContext` or `ShardContext.of` (it imports only `BaseCommand.SlotWithKeyHash`), and the benchmark calls the 4-arg `BaseCommand.set` directly. `resetContext` nulls the cache per request. So the memo has **zero possible hits** in production — every call is a miss that pays 3 extra fields, an `owner()` read, 3 compares and 3 writes.
2. **Measured with the prescribed per-request invalidation: worse.** `get` p50 91 / 92 / 91, `set` p50 796 / 782 / 762.
3. **An interleaved A/B in one time window isolates it.** Variant B memoised with invalidation only in `init` / `from`, so the benchmark's direct calls **do** hit the cache and the two per-op allocations disappear:

   | | `get` p50 | `set` p50 |
   |---|---|---|
   | **A** = HEAD (per-op allocations) | 86, 86 | 725, 745 |
   | **B** = cache hits, no allocations | 92, 91 | 754, 749 |

   **B is slower than A.** The two allocations are therefore *not* the bottleneck (JIT escape analysis already removes them); the memo is pure overhead. Both variants were reverted; `BaseCommand.java` is byte-identical to `13ea4369`.

**What the remaining `get` cost actually is:** not allocation, but the added indirection and the ownership enforcement itself — `ShardStorage.get` starts with `var o = ctx.owner(); if (o != null) { o.check("ShardStorage.get"); }` plus the per-service `require(...)` null guards. That is the feature Phase 2 exists to provide, so it cannot be removed without removing the safety property. `set` straddles the baseline across runs (725 / 745 vs 733) and shows no consistent regression.

**Recommendation:** accept a documented deviation on `get` p50 (~+7.5 % at ~6 ns on an 80 ns operation) as the cost of ownership enforcement, or schedule the real optimisation — resolving the `ShardServices` **per `RequestHandler` / per `OneSlot`** so `ShardContext.of` allocates nothing — as a Phase 2b item. It is not achievable inside Task 3 as the plan prescribes.

**Step 3 / Step 4 — doc sync:** `doc/design/11_multithreading_design.md` updated at the `OneSlot.asyncCall/asyncRun/asyncExecute` paragraph, the thread-local rules, the `doSthInSlots` paragraph and the invariants. Two further stale references the plan did not list were found and fixed: `LocalPersist.cleanUpAsync()`'s `OneSlot.asyncCall()` (`:59`, migrated to `SlotHub.invokeAllFuture` in Task 5) and `manage debug log-switch bulkLoad`'s `LocalPersist.doSthInSlots()` (`:280`, migrated to `SlotHub.invokeAll` in Task 11). Step 4's `rg` now returns **only** the explicit "replaced by `SlotHub`" sentence at `:122-123`.

**(a) The seven D-rulings, as followed.** **D4 = A + tool shape (a)** — shaded `groovyjarjarasm.asm` core + `tree`, hand-rolled worklist dataflow, no new dependency; `build.gradle:154-155` unchanged. **D6 = (a)** — `persist/index/**` untouched; `IndexHandler` / `IndexHandlerPool` / `KeyAnalysisHandler` and `SocketInspector.netWorkerIndex()` not migrated. **D7 = (b)** — the five worker-owned service fields stay on `BaseCommand` / `RequestHandler`; removal deferred to Phase 2b (174 call sites in 31 files bootstrap through `LocalPersistTest.prepareLocalPersist`, which binds no `RequestHandler`). **D8 = (a)** — all 20 `asyncExecute` sites became `SlotHub.post`, including client-visible writes, contradicting design decision 3 and accepted. **D11 = (a)** — all three `invoke` / `invokeAll` branches kept, including the non-reactor `SettablePromise`. **D12 = (a)** — every `SlotHub` entry point takes an explicit `ShardServices fallback`, and every migrated site passes `servicesSnapshot()` hoisted outside the lambda or `ShardServices.unbound()`. **D13 = (a)** — `ShardOpts` record + `withSocket` + public factory, with the mandatory delegate rule: every retained `BaseCommand`-taking static overload is a one-line delegate to its `(ShardContext, ShardOpts, ...)` twin.

**(b) Preserved, not fixed.** `MyRDBVisitorEventListener`'s two pre-existing defects — the parent-slot dispatch and the always-empty `rhk` — and bug-98.1's behaviour are preserved as-is; `CGroup:681`'s cross-worker `CompressedValue` mutation is preserved and recorded as a deviation, not silently corrected.

**(c) Task 13 harness results.** **One suite carries a documented exception (`HGroupTest`).** The plan anticipated that `FGroupTest`'s `FAILOVER` could not run under the harness for want of `RoleController` state; the new method drives `flushdb` and `FGroupTest` is green with a real cross-worker hand-off. `HGroup.java` has zero `SlotHub` sites (every hash command is single-slot), so `HGroupTest.groovy:3658-3693` documents that exception and asserts `handoffCount() == handoffBefore` while still verifying owner-thread execution on two bound workers. **Task 13 left the seven existing `initSlotRuntimeBindings` sites unchanged (R3-N14)** — `RGroupTest.groovy:318/441/1145`, `BGroupTest.groovy:1725/2172/3013`, `LGroupTest.groovy:1298` — because rebinding them would change the ownership context of existing spec methods this task was not migrating.

**(d) Un-migrated residuals.** `BlockingList.removeBySocket` and `BlockingZSet.removeBySocket` remain un-migrated hand-offs (now at `:698` and `:472`; the plan's `:655` / `:438` shifted as the migrations shortened those files). The three out-of-scope socket-close hops are unchanged and are net-worker-reactor closes, not slot hand-offs: `SocketInspector.java:1040`, `MultiWorkerServer.java:519` and `MultiWorkerServer.java:1268-1271` (all `socket.getReactor().submit(socket::close)`).

**Task 1's measured baseline, restated:** `R1` (Java) = **62** across 15 files, `R1` (Groovy `dyn/src`) = **0** (measured, not asserted), `R2` = **87**. The per-task ratchet path was 62/87 → 59/79 → 59/78 → 59/67 → 46/54 → 25/33 → 10/18 → 0/8 → 0/1 → **0/0**.
