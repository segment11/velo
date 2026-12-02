# Per-Request `BaseCommand` Isolation & Target-Slot Worker Services Implementation Plan
Date: 2026-12-02
Status: Executed (Tasks 1–7 complete)
Source: doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md (Bug 96.1–96.4)
Related: docs/plans/2026-12-02-base-command-isolation-design.md, doc/design/04_command_processing_design.md, doc/design/11_multithreading_design.md, doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Eliminate all four `RequestHandler` / `BaseCommand` reuse data-race classes in Bug 96 (`96.1`–`96.4`) by resolving worker-owned services (`SnowFlake`, `CompressStats`, `TrainSampleJob`, `sampleToTrainList`) from the target slot's owning `OneSlot.getRequestHandler()`, allocating fresh per-request `BaseCommand` instances in `RequestHandler.handle()` while keeping zero-alloc private sync `GET`/`SET` fast paths, and snapshotting mutable request fields before async boundaries.

**Architecture:** Keep `OneSlot` thread-per-slot ownership and lock-free `SnowFlake` / `TrainSampleJob` / `CompressStats` intact. Expose `OneSlot.getRequestHandler()` and look up worker services per target slot in `BaseCommand` (falling back to `this.*` when `byPassGetSet != null` or `oneSlot.getRequestHandler() == null` for unit tests). Separate `RequestHandler.commandGroups[26]` (strictly read-only `parseSlots` table), private synchronous `reuseGGroup`/`reuseSGroup` (`GET` and 3-arg `SET` shortcuts only), and per-request `createCommandGroup(...)` instances for all A–Z commands. **Do not change:** 3-arg `*Group(cmd, data, socket)` constructors, `dyn/src/io/velo/command/*.groovy`, `BaseCommand.execute(...)`/`from(...)`/`mockAGroup(...)`/`resetContext(...)`, `RequestHandler.getA_ZGroupCommand(byte)`, `AsyncReply`/`CommandResult`/`MultiWorkerServer` handoff, or add locks to `SnowFlake`/`TrainSampleJob`.

**Tech Stack:** Java 21, Groovy/Spock, Gradle, JaCoCo (`scripts/jacoco_cover.py`), `scripts/test_field_access_check.sh`

---

## Current Behavior

- `RequestHandler` creates 26 `BaseCommand` instances in `commandGroups[26]` and aliases `reuseGGroup = commandGroups[6]` and `reuseSGroup = commandGroups[18]` (`RequestHandler.java:126-170`).
- Every A–Z command in `RequestHandler.handle()` mutates `commandGroups[firstByte - 'a']` via `resetContext(cmd, data, socket, request)` (`RequestHandler.java:499, 531, 556`).
- Cross-slot lambdas (`oneSlot.asyncCall`/`asyncRun`/`asyncExecute`, `LocalPersist.doSthInSlots`) capture `this` (origin worker's `BaseCommand`), so:
  - Foreign slot workers mutate origin-worker unsynchronized `SnowFlake`, `TrainSampleJob`, and `CompressStats` (Bug 96.1).
  - Interleaved requests on the same slot worker overwrite `this.data`, `this.slotWithKeyHashListParsed`, `this.socket`, and `this.bigStringNoMemoryCopy` before `whenComplete` / `.then` / `reactor.delay` callbacks finish (Bugs 96.2, 96.3, 96.4).
- `BlockingList.addList()` move wake-up copies the pusher's `baseCommand.getSocket()` instead of the waiter's `promise.socket()` onto a temporary `RGroup` (`BlockingList.java:451-453, 497-499`).

## Target Behavior

- Every storage read/write helper (`BaseCommand.set`, `setCv`, `getValueBytesByCv`, `handleTrainSampleResult`, plus direct `PGroup`/`EGroup`/`GGroup`/`HGroup` callers) resolves worker services via `OneSlot.getRequestHandler()` for `slotWithKeyHash.slot()`, guaranteeing `SnowFlake`, `CompressStats`, and `TrainSampleJob` are touched exclusively by their owning slot worker thread (with clean `this.*` fallback for `byPassGetSet` and unbound test slots).
- `RequestHandler.handle()` allocates a fresh per-request `BaseCommand` for every A–Z command via `createCommandGroup(...)` initialized with `BaseCommand.init(this, request)`; `reuseGGroup` and `reuseSGroup` are dedicated private instances used exclusively by the synchronous `GET` and 3-arg `SET` shortcuts (with `reuseSGroup.bigStringNoMemoryCopy = null` in `finally`).
- `RequestHandler.commandGroups[26]` is strictly a read-only parser table (never mutated by `resetContext` or `handle()`), and `parseSlots` returns a fresh `new ArrayList<>(0)` for slotless commands.
- Async and blocking command methods in `MGroup`, `BGroup`, `ZGroup`, `RGroup`, and `BlockingList` snapshot request counts, `SlotWithKeyHash` lists, key bytes, and `reqSocket` locally before async suspension, making them race-free even under direct single-instance test reuse.

## Command Path Audit

Every production entry point reaching `BaseCommand` mutable state or worker-owned services at commit `1997419d`:

1. **`RequestHandler.handle()` (`RequestHandler.java:473-580`)**:
   - `GET` shortcut (`:474-515`) → private `reuseGGroup` (sync only; `x_repl` already allocates `new XGroup(...)` at `:490`).
   - 3-arg `SET` shortcut (`:519-544`) → private `reuseSGroup` (sync only; clear `bigStringNoMemoryCopy` in `finally`).
   - All A–Z commands (`:547-579`) → `createCommandGroup(firstByte, cmd, data, socket, request)` (fresh per-request instance).
2. **`RequestHandler.parseSlots()` (`RequestHandler.java:190-236`) & `CommandCommand.groovy:198`**:
   - Reads `commandGroups[26]` only for pure `parseSlots(...)`; never touches per-request fields.
3. **Worker-owned service consumers (`SnowFlake`, `CompressStats`, `TrainSampleJob`, `sampleToTrainList`)**:
   - `BaseCommand.getValueBytesByCv` (`BaseCommand.java:929-931`) → `compressStatsForSlot`
   - `BaseCommand.setCv` (`BaseCommand.java:1070`) → `snowFlakeForSlot`
   - `BaseCommand.set` (`BaseCommand.java:1146-1176, 1221, 1240, 1257-1299`) → `workerHandlerForSlot`
   - `BaseCommand.handleTrainSampleResult` (`BaseCommand.java:1411-1437`) → target `sampleToTrainList`
   - `PGroup.persist` (`PGroup.java:359`), `saveHllBytes` (`:381, 389-392`), `getHllWithBytes` (`:420-421`) → `snowFlakeForSlot` / `compressStatsForSlot`
   - `EGroup.expire` (`EGroup.java:322`), `GGroup.getex` (`GGroup.java:389`), `HGroup` field-TTL updates (`HGroup.java:857, 1068, 1492`) → `snowFlakeForSlot`
4. **Async / delayed command continuations reading per-request fields**:
   - `MGroup.mget` (`MGroup.java:333`: `data.length - 1`)
   - `BGroup.bitop` (`BGroup.java:730`: `data.length - 3`)
   - `ZGroup.zmpop` (`ZGroup.java:2836, 2840`: `slotWithKeyHashListParsed.get(i)`, `data[2 + i]`)
   - `BGroup` blocking commands: `blpop` (`:1314-1346`), `popOtherKeyAsync` (`:1399`), `addBlockingWaiter` (`:1446`), `removeBlockingWaiter` (`:1460`), `recheckBlockingList` (`:1477`), `blmpop` (`:1629-1645`), `popOtherKeyMpopAsync` (`:1680`), `recheckBlockingListMpop` (`:1738`), `bzpop` (`:1852-1885`), `bzmpop` (`:2021-2027`), `popOtherKeyZAsync` (`:2072`), `popOtherKeyZMpopAsync` (`:2099`), `addZSetBlockingWaiter` (`:2187`), `recheckBlockingZSet` (`:2202`)
   - `RGroup.moveBlockCrossWorker` → `doBlockWhenMove` (`RGroup.java:925, 1011`)
   - `BlockingList.addList` move delivery (`BlockingList.java:451-453, 497-499`)
5. **Dynamic Groovy scripts (`dyn/src/io/velo/script/*Handle.groovy`)**:
   - Already allocate fresh `ManageCommand` / `ClusterxCommand` / `InfoCommand` per request; unaffected.

## Open Review Question

None — Approach 1 was selected and approved by the user prior to plan authoring.

## Current Code Findings

- `src/main/java/io/velo/persist/OneSlot.java:620-626` — `OneSlot` already stores `requestHandler` (bound by `LocalPersist.bindOneSlotIfInitialized` at `LocalPersist.java:226-227`) but has no getter:
```java
    public void setRequestHandler(@NotNull RequestHandler requestHandler) {
        this.requestHandler = requestHandler;
    }

    private volatile RequestHandler requestHandler;
```

- `src/main/java/io/velo/RequestHandler.java:126-170, 499-558` — aliases `reuseGGroup`/`reuseSGroup` to `commandGroups[]` and reuses `commandGroups[firstByte - 'a']` via `resetContext`:
```java
        reuseGGroup = (GGroup) commandGroups[6];
        reuseSGroup = (SGroup) commandGroups[18];
...
            reuseSGroup.resetContext(cmd, data, socket, request);
            reuseSGroup.set(valueBytes, slotWithKeyHashList.getFirst());
...
            var commandGroup = commandGroups[firstByte - 'a'];
            commandGroup.resetContext(cmd, data, socket, request);
            var reply = commandGroup.handle();
```

- `src/main/java/io/velo/BaseCommand.java:929-931, 1070, 1240, 1257-1299` — always uses origin worker's `this.snowFlake`, `this.compressStats`, `this.trainSampleJob`, `this.sampleToTrainList` regardless of `slotWithKeyHash.slot()`:
```java
            compressStats.decompressedCount++;
            compressStats.decompressedCostTimeTotalNs += costT;
...
            var seq = snowFlake.nextId();
...
            trainSampleJob.resetSampleToTrainList(sampleToTrainList);
            handleTrainSampleResult(trainSampleJob.train());
```

- `src/main/java/io/velo/command/PGroup.java:359, 381, 389-392, 420-421` — directly mutates `snowFlake` and `compressStats` inside `persist`, `saveHllBytes`, and `getHllWithBytes` (called cross-slot by `pfcount`/`pfmerge`).
- `src/main/java/io/velo/command/MGroup.java:333`, `BGroup.java:730`, `ZGroup.java:2836, 2840` — read `this.data` and `this.slotWithKeyHashListParsed` inside `Promises.all(...).whenComplete(...)`.
- `src/main/java/io/velo/command/BGroup.java:1399, 1446, 1460, 1477, 1629-1630, 1680, 1738, 2021-2022, 2072, 2099, 2187, 2202` — read `this.slotWithKeyHashListParsed` and `this.socket` inside `.then`, `.whenComplete`, and `reactor.delay`.
- `src/main/java/io/velo/command/RGroup.java:925, 1011` — `doBlockWhenMove` reads `this.socket` after two async hops in `moveBlockCrossWorker`.
- `src/main/java/io/velo/command/BlockingList.java:451-453, 497-499` — copies pusher's `baseCommand.getSocket()` instead of `promise.socket()` onto `rGroup`.

---

### Task 1: Expose `OneSlot.getRequestHandler()` and route `BaseCommand` worker services by target slot (Bug 96.1 core)

**Files:**
- Modify: `src/main/java/io/velo/persist/OneSlot.java:620-628`
- Modify: `src/main/java/io/velo/RequestHandler.java:48-66` (verify visibility of worker-service fields for `io.velo` package access — already package-private in `io.velo`)
- Modify: `src/main/java/io/velo/BaseCommand.java:395-410, 903-944, 1065-1092, 1142-1314, 1410-1437`
- Test: `src/test/groovy/io/velo/BaseCommandTest.groovy`
- Reference: `doc/design/11_multithreading_design.md`

**Step 1: Write the failing test**
In `src/test/groovy/io/velo/BaseCommandTest.groovy`, add a test method `def 'test target slot worker services isolation'()` that:
1. Initializes `LocalPersist` with 2 slots (`slot 0`, `slot 1`) pinned to the current thread for deterministic unit execution.
2. Creates two distinct `RequestHandler` instances (`handler0` with `snowFlake0 = new SnowFlake(0, 0)`, `handler1` with `snowFlake1 = new SnowFlake(0, 1)`), binds `oneSlot0.setRequestHandler(handler0)` and `oneSlot1.setRequestHandler(handler1)`.
3. Creates a `BaseCommand` (`SubCommand`) initialized with `handler0` (`c.init(handler0)`).
4. Calls `c.set(compressibleValue, slot1Key)` and `c.getValueBytesByCv(c.getCv(slot1Key), slot1Key)` and `c.setCv(cv, slot1Key)` targeting `slot 1`.
5. Asserts:
   - `oneSlot1.getRequestHandler() === handler1`
   - `handler1.snowFlake.lastNextId > 0` and `handler0.snowFlake.lastNextId == 0` (origin worker's `SnowFlake` was NOT touched!)
   - `handler1.compressStats.totalInputLength > 0` and `handler1.compressStats.decompressedCount > 0` while `handler0.compressStats.totalInputLength == 0` and `handler0.compressStats.decompressedCount == 0`
   - When `oneSlot1.setRequestHandler(null)` or `byPassGetSet != null`, `c.set(...)` cleanly falls back to `handler0`'s `snowFlake` / `compressStats`.
6. Cleans up `oneSlot0`/`oneSlot1`/`handler0.stop()`/`handler1.stop()` in `cleanup:`.

**Step 2: Run test to verify it fails**
```bash
./gradlew :test --tests "io.velo.BaseCommandTest.test target slot worker services isolation"
```
Expected: fail because `OneSlot.getRequestHandler()` does not exist yet (and even after adding it, `BaseCommand.set`/`setCv`/`getValueBytesByCv` still mutate `handler0.snowFlake` and `handler0.compressStats` instead of `handler1`).

**Step 3: Write minimal implementation**
1. In `src/main/java/io/velo/persist/OneSlot.java`:
   - Add `@Nullable public RequestHandler getRequestHandler() { return requestHandler; }` and allow `@Nullable` on `setRequestHandler` (or keep existing non-null setter + add `@TestOnly` reset if needed; keep `@NotNull` on `setRequestHandler` and test fallback on an unbound slot).
2. In `src/main/java/io/velo/BaseCommand.java`:
   - In `init(RequestHandler)`, also set `this.workerId = requestHandler.workerId;`.
   - Add protected slot-aware helpers:
     ```java
     protected @Nullable RequestHandler workerHandlerForSlot(short slot) {
         if (byPassGetSet != null || !localPersist.isOneSlotInitialized(slot)) {
             return null;
         }
         var oneSlot = localPersist.oneSlot(slot);
         return oneSlot != null ? oneSlot.getRequestHandler() : null;
     }

     protected SnowFlake snowFlakeForSlot(short slot) {
         var rh = workerHandlerForSlot(slot);
         return rh != null && rh.snowFlake != null ? rh.snowFlake : snowFlake;
     }

     protected CompressStats compressStatsForSlot(short slot) {
         var rh = workerHandlerForSlot(slot);
         return rh != null && rh.compressStats != null ? rh.compressStats : compressStats;
     }
     ```
   - Update `getValueBytesByCv(cv, slotWithKeyHash)` to increment `activeCompressStats = slotWithKeyHash != null ? compressStatsForSlot(slotWithKeyHash.slot()) : compressStats`.
   - Update `setCv(cv, slotWithKeyHash)` to use `snowFlakeForSlot(slotWithKeyHash.slot()).nextId()`.
   - Update `set(valueBytes, slotWithKeyHash, spType, expireAt, ignoreReadonly)` to resolve `workerHandler = workerHandlerForSlot(slotWithKeyHash.slot())` once and use `activeSnowFlake`, `activeCompressStats`, `activeTrainSampleJob`, `activeSampleToTrainList`, and `activeTrainSampleListMaxSize` throughout (both big-string and normal/compressed branches).
   - Add overload `void handleTrainSampleResult(TrainSampleJob.TrainSampleResult result, List<TrainSampleJob.TrainSampleKV> targetSampleToTrainList)` and have the existing 1-arg `@VisibleForTesting` method delegate to it.

**Step 4: Run test to verify it passes**
```bash
./gradlew :test --tests "io.velo.BaseCommandTest"
```
Expected: pass

**Step 5: Check JaCoCo coverage**
```bash
python3 scripts/jacoco_cover.py io.velo.BaseCommand 900 1440 --src
python3 scripts/jacoco_cover.py io.velo.persist.OneSlot 615 635 --src
```
Expected: changed lines/branches in `BaseCommand` and `OneSlot.getRequestHandler()` covered.

---

### Task 2: Route direct `snowFlake` / `compressStats` accesses in `PGroup`, `EGroup`, `GGroup`, `HGroup` through slot-aware helpers (Bug 96.1 completion)

**Files:**
- Modify: `src/main/java/io/velo/command/PGroup.java:357-429`
- Modify: `src/main/java/io/velo/command/EGroup.java:320-329`
- Modify: `src/main/java/io/velo/command/GGroup.java:388-396`
- Modify: `src/main/java/io/velo/command/HGroup.java:855-862, 1067-1072, 1491-1497`
- Test: `src/test/groovy/io/velo/command/PGroupTest.groovy`
- Reference: `doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md`

**Step 1: Write the failing test**
In `src/test/groovy/io/velo/command/PGroupTest.groovy`, inside the existing `pfmerge` / `pfcount` test or a dedicated test `def 'test hll cross slot uses target worker services'()`:
1. Bind distinct `RequestHandler`s (`handler0`, `handler1`) onto `slot 0` and `slot 1`.
2. Initialize `pGroup` with `handler0`.
3. Store an HLL key on `slot 1` via `pfadd` / `pfmerge` and read it via `pfcount`.
4. Assert `handler1.snowFlake.lastNextId > 0`, `handler1.compressStats.compressedCount > 0`, `handler1.compressStats.decompressedCount > 0`, while `handler0.snowFlake.lastNextId == 0` and `handler0.compressStats.compressedCount == 0` and `handler0.compressStats.decompressedCount == 0`.

**Step 2: Run test to verify it fails**
```bash
./gradlew :test --tests "io.velo.command.PGroupTest.test hll cross slot uses target worker services"
```
Expected: fail because `PGroup.saveHllBytes` (`:381, 389-392`) and `PGroup.getHllWithBytes` (`:420-421`) mutate `handler0.snowFlake` and `handler0.compressStats` directly.

**Step 3: Write minimal implementation**
1. In `PGroup.java`:
   - Line 359 (`persist`): `cv.setSeq(snowFlakeForSlot(slotWithKeyHash.slot()).nextId());`
   - Line 381 & 389-392 (`saveHllBytes`): use `snowFlakeForSlot(s.slot()).nextId()` and `var stats = compressStatsForSlot(s.slot());`.
   - Line 420-421 (`getHllWithBytes`): use `var stats = compressStatsForSlot(s.slot());`.
2. In `EGroup.java:322`, `GGroup.java:389`, and `HGroup.java:857, 1068, 1492`:
   - Replace `snowFlake.nextId()` with `snowFlakeForSlot(<slotWithKeyHash>.slot()).nextId()`.

**Step 4: Run tests to verify they pass**
```bash
./gradlew :test --tests "io.velo.command.PGroupTest" --tests "io.velo.command.EGroupTest" --tests "io.velo.command.GGroupTest" --tests "io.velo.command.HGroupTest"
```
Expected: pass

**Step 5: Check JaCoCo coverage**
```bash
python3 scripts/jacoco_cover.py io.velo.command.PGroup 350 430 --src
```
Expected: changed lines/branches in `PGroup` covered.

---

### Task 3: Per-request `BaseCommand` allocation in `RequestHandler.handle()`, private sync `GET`/`SET` fast paths, and read-only `parseSlots` table (Bugs 96.1–96.4 structural fix)

**Files:**
- Modify: `src/main/java/io/velo/BaseCommand.java:411-425` (remove `@TestOnly` from `init(RequestHandler, Request)`)
- Modify: `src/main/java/io/velo/RequestHandler.java:126-236, 473-580`
- Test: `src/test/groovy/io/velo/RequestHandlerTest.groovy`
- Reference: `doc/design/04_command_processing_design.md`, `doc/design/11_multithreading_design.md`

**Step 1: Write the failing test**
In `src/test/groovy/io/velo/RequestHandlerTest.groovy`, add `def 'test per request command isolation and dedicated get set shortcuts'()`:
1. Verify `requestHandler.getA_ZGroupCommand((byte) 'm')` (parser instance) still has `data == null` and `cmd == null` AFTER executing `MGET` / `GET` / `SET` through `requestHandler.handle(...)` (proving `commandGroups[]` is strictly a read-only parser table, never mutated by `handle()`).
2. Verify a 3-arg big-string `SET` shortcut followed by a normal `SET` shortcut clears `bigStringNoMemoryCopy`, and verify an `SGroup` command (e.g., `SADD` / `SMOVE`) executed through `requestHandler.handle(...)` does not share `reuseSGroup` (its `commandGroups['s'-'a']` parser remains untouched and concurrent `SGroup` commands do not clobber each other).
3. Verify `parseSlots` for `PING` / `ECHO` returns an empty list that is not a shared mutable list between two distinct `Request` instances (`req1.slotWithKeyHashList !== req2.slotWithKeyHashList`).
4. Verify all 26 letters `'a'..'z'` dispatch cleanly through `createCommandGroup` (existing `'a'..'z'` loop in `RequestHandlerTest` already exercises every letter!).

**Step 2: Run test to verify it fails**
```bash
./gradlew :test --tests "io.velo.RequestHandlerTest.test per request command isolation and dedicated get set shortcuts"
```
Expected: fail because `RequestHandler.handle()` mutates `commandGroups[firstByte - 'a']` via `resetContext(...)` (so `getA_ZGroupCommand('m').data != null`) and `parseSlots` returns the shared `emptySlotWithKeyHashList` field.

**Step 3: Write minimal implementation**
1. In `src/main/java/io/velo/BaseCommand.java:418`: remove `@TestOnly` from `public BaseCommand init(RequestHandler requestHandler, Request request)` so production dispatch can call it directly.
2. In `src/main/java/io/velo/RequestHandler.java`:
   - In `initCommandGroups()`: keep `commandGroups[0..25]` as the read-only parser table (initialized via `init(this)`), and instantiate **separate** dedicated fast-path objects:
     ```java
     reuseGGroup = new GGroup(null, null, null);
     reuseGGroup.init(this);
     reuseSGroup = new SGroup(null, null, null);
     reuseSGroup.init(this);
     ```
   - In the 3-arg `SET` shortcut (`:531-543`), wrap `reuseSGroup.set(...)` in `try { ... } finally { reuseSGroup.bigStringNoMemoryCopy = null; }` so `bigStringNoMemoryCopy` never lingers on `reuseSGroup`.
   - Add `private BaseCommand createCommandGroup(byte firstByte, String cmd, byte[][] data, ITcpSocket socket, Request request)` with a 26-case `switch (firstByte)` constructing `new AGroup(cmd, data, socket)` through `new ZGroup(cmd, data, socket)` and calling `commandGroup.init(this, request)`.
   - Replace `var commandGroup = commandGroups[firstByte - 'a']; commandGroup.resetContext(...);` at `:555-556` with `var commandGroup = createCommandGroup(firstByte, cmd, data, socket, request);`.
   - In `parseSlots(Request)` (`:182-207`): remove the shared mutable `emptySlotWithKeyHashList` field, pass `new ArrayList<>(0)` to `request.setSlotWithKeyHashList(...)`, and update the Javadoc comment (`:186`) to document that `parseSlots` uses the read-only `commandGroups` parser table and is safe for concurrent `net-worker` calls.

**Step 4: Run tests to verify they pass**
```bash
./gradlew :test --tests "io.velo.RequestHandlerTest" --tests "io.velo.MultiWorkerServerTest"
```
Expected: pass

**Step 5: Check JaCoCo coverage**
```bash
python3 scripts/jacoco_cover.py io.velo.RequestHandler 125 240 --src
python3 scripts/jacoco_cover.py io.velo.RequestHandler 470 590 --src
```
Expected: all 26 `createCommandGroup` branches and `GET`/`SET` shortcut cleanup lines covered.

---

### Task 4: Snapshot `data` and `slotWithKeyHashListParsed` before async fan-out in `MGroup.mget()`, `BGroup.bitop()`, and `ZGroup.zmpop()` (Bug 96.2)

**Files:**
- Modify: `src/main/java/io/velo/command/MGroup.java:289-346`
- Modify: `src/main/java/io/velo/command/BGroup.java:703-760`
- Modify: `src/main/java/io/velo/command/ZGroup.java:2780-2858`
- Test: `src/test/groovy/io/velo/command/MGroupTest.groovy`, `src/test/groovy/io/velo/command/BGroupTest.groovy`, `src/test/groovy/io/velo/command/ZGroupPart2Test.groovy`

**Step 1: Write the failing tests**
Add deterministic interleaving regressions (calling `resetContext` on the same command instance *before* draining the remote slot eventloop) to each existing command test method (`test mget`, `test bitop`, `test zmpop` per `doc/how_to_write_high_coverage_test_cases_for_commands.md`):
1. `MGroupTest`: start cross-slot 3-key `MGET k1 k2 k3` (`asyncReply`), then call `mGroup.resetContext('mget', shorterData, null, shorterReq)` (`data.length == 2`), then drain eventloops → assert `asyncReply` resolves to a 3-element `MultiBulkReply` with the original 3 values.
2. `BGroupTest`: start cross-slot `BITOP AND dst k1 k2` (`asyncReply`), then call `bGroup.resetContext('bitcount', bitcountData, null, bitcountReq)` (`data.length == 2`), then drain eventloops → assert `asyncReply` resolves to the expected `IntegerReply` (no `NegativeArraySizeException`).
3. `ZGroupPart2Test`: start cross-slot `ZMPOP 2 zEmpty zPop MIN` (`asyncReply`), then call `zGroup.resetContext('zdiff', otherTwoKeyData, null, otherTwoKeyReq)` with `other2` at `slotWithKeyHashListParsed[1]`, then drain eventloops → assert `asyncReply` returns `zPop` (not `other2`), `zPop` is persisted with the popped element removed, and `other2` is untouched.

**Step 2: Run tests to verify they fail**
```bash
./gradlew :test --tests "io.velo.command.MGroupTest.test mget" --tests "io.velo.command.BGroupTest.test bitop" --tests "io.velo.command.ZGroupPart2Test.test zmpop"
```
Expected: fail because `MGroup.java:333` throws `ArrayIndexOutOfBoundsException` (hangs `asyncReply`), `BGroup.java:730` throws `NegativeArraySizeException`, and `ZGroup.java:2836, 2840` returns/overwrites `other2` instead of `zPop`.

**Step 3: Write minimal implementation**
1. `MGroup.java:289-333`: capture `final int keyCount = data.length - 1;` before the `asyncCall` loop and use `new Reply[keyCount]` inside `whenComplete`.
2. `BGroup.java:703-730`: capture `final int srcKeyCount = data.length - 3;` before the `asyncCall` loop and use `new byte[srcKeyCount][]` inside `whenComplete`.
3. `ZGroup.java:2780-2852`: capture `var targetSlots = new SlotWithKeyHash[numKeys]; var targetKeyBytes = new byte[numKeys][];` for `i = 1..numKeys-1` before `oneSlot.asyncCall(...)` and read `targetSlots[i]` and `targetKeyBytes[i]` inside `whenComplete` instead of `slotWithKeyHashListParsed.get(i)` and `data[2 + i]`.

**Step 4: Run tests to verify they pass**
```bash
./gradlew :test --tests "io.velo.command.MGroupTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.ZGroupPart2Test"
```
Expected: pass

**Step 5: Check JaCoCo coverage**
```bash
python3 scripts/jacoco_cover.py io.velo.command.MGroup 288 347 --src
python3 scripts/jacoco_cover.py io.velo.command.BGroup 702 761 --src
python3 scripts/jacoco_cover.py io.velo.command.ZGroup 2780 2859 --src
```
Expected: all changed lines/branches covered.

---

### Task 5: Snapshot `slots` and `socket` across `.then` / `.whenComplete` / `reactor.delay` in `BGroup` blocking commands (Bug 96.3)

**Files:**
- Modify: `src/main/java/io/velo/command/BGroup.java:1305-1483, 1608-1744, 1842-2208`
- Test: `src/test/groovy/io/velo/command/BGroupTest.groovy`

**Step 1: Write the failing tests**
In `src/test/groovy/io/velo/command/BGroupTest.groovy` (inside the existing `blpop`, `blmpop`, `bzpop`, `bzmpop` test methods):
1. **Timeout cleanup after `resetContext` (`blpop` & `blmpop`)**: Start 2-key `BLPOP k1 k2 0.1` (`slot 0`, `slot 1`), wait until registered, then call `bGroup.resetContext('bitcount', singleKeyData, otherSocket, singleKeyReq)` (1-element `slotWithKeyHashListParsed`), then let the 0.1s timeout fire and drain → assert `asyncReply` completes with `NullArrayReply.INSTANCE`, no `IndexOutOfBoundsException`, and `BlockingList` has 0 remaining waiters on both `k1` and `k2`.
2. **Multi-key `.then` & `whenComplete` waiter creation after `resetContext` (`blmpop` & `bzmpop`)**: Start 3-key `BLMPOP 0.5 3 k1 k2 k3 LEFT` (and `BZMPOP 0.5 3 z1 z2 z3 MIN`) with delayed remote slot 1, call `bGroup.resetContext('bitcount', singleKeyData, otherSocket, singleKeyReq)` before slot 1 replies, then drain → assert no `IndexOutOfBoundsException`, waiters register on all 3 original slots with the **original** `socket` (not `otherSocket`), and pushing to `k3` / `z3` wakes the waiter.

**Step 2: Run tests to verify they fail**
```bash
./gradlew :test --tests "io.velo.command.BGroupTest"
```
Expected: fail because `removeBlockingWaiter` (`:1460`), `popOtherKey*Async` (`:1399, 1680, 2072, 2099`), `add*BlockingWaiter` (`:1446, 2187`), `recheck*` (`:1477, 1738, 2202`), and `blmpop`/`bzmpop` (`:1629-1630, 2021-2022`) read overwritten `this.slotWithKeyHashListParsed` and `this.socket`.

**Step 3: Write minimal implementation**
In `src/main/java/io/velo/command/BGroup.java`:
1. Snapshot `final var slots = List.copyOf(slotWithKeyHashListParsed);` and `final var reqSocket = this.socket;` before launching async checks in `blpop`, `blmpop`, `bzpop`, and `bzmpop`.
2. Pass `List<SlotWithKeyHash> slots` explicitly into `popOtherKeyAsync`, `popOtherKeyMpopAsync`, `popOtherKeyZAsync`, `popOtherKeyZMpopAsync`, `addBlockingWaiter`, `recheckBlockingList`, `recheckBlockingListMpop`, `addZSetBlockingWaiter`, and `recheckBlockingZSet` (eliminating every `this.slotWithKeyHashListParsed` access inside async callbacks/helpers).
3. In `blmpop` (`:1629-1630`) and `bzmpop` (`:2021-2022`), construct `PromiseWith*` using `reqSocket` and `distinctSlots(slots)`.
4. In `removeBlockingWaiter(BlockingList.PromiseWithLeftOrRightAndCreatedTime one)` (or passing `slots`), iterate `one.registeredSlots()` (matching `BlockingZSet.removeEverywhere(one)`) so timeout cleanup never reads `this.slotWithKeyHashListParsed`.

**Step 4: Run tests to verify they pass**
```bash
./gradlew :test --tests "io.velo.command.BGroupTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest"
```
Expected: pass

**Step 5: Check JaCoCo coverage**
```bash
python3 scripts/jacoco_cover.py io.velo.command.BGroup 1300 2210 --src
```
Expected: all modified lines/branches covered.

---

### Task 6: Capture `reqSocket` in `RGroup.moveBlockCrossWorker()` and use `promise.socket()` in `BlockingList.addList()` move delivery (Bug 96.4 completion)

**Files:**
- Modify: `src/main/java/io/velo/command/RGroup.java:919-940, 980-1030`
- Modify: `src/main/java/io/velo/command/BlockingList.java:448-455, 494-501`
- Test: `src/test/groovy/io/velo/command/RGroupTest.groovy`, `src/test/groovy/io/velo/command/BlockingListTest.groovy`

**Step 1: Write the failing tests**
1. In `src/test/groovy/io/velo/command/RGroupTest.groovy` (inside the `blmove` / `moveBlock` test): start cross-worker `moveBlock` for `socketA` where `src` becomes empty before step 2; before step 1 finishes, call `rGroup.resetContext('rpop', ..., socketB, ...)` so `rGroup.socket` changes to `socketB`; drain → assert the registered `BlockingList` waiter is associated with `socketA` (disconnecting `socketA` via `BlockingList.removeBySocket(socketA)` removes it, while `removeBySocket(socketB)` does not).
2. In `src/test/groovy/io/velo/command/BlockingListTest.groovy`: register a move waiter (`xx != null`) with `waiterSocket`, trigger `BlockingList.addList` using a `baseCommand` carrying `pusherSocket` and a bound `dstOneSlot` with binlog/LSN tracking → assert `SocketInspector` updates `lastSetSeq` / `lastSetLsn` on `waiterSocket` (not `pusherSocket`).

**Step 2: Run tests to verify they fail**
```bash
./gradlew :test --tests "io.velo.command.RGroupTest" --tests "io.velo.command.BlockingListTest"
```
Expected: fail because `RGroup.doBlockWhenMove` (`:925`) reads overwritten `this.socket` (`socketB`), and `BlockingList.addList` (`:451, 497`) constructs `RGroup` with `baseCommand.getSocket()` (`pusherSocket`).

**Step 3: Write minimal implementation**
1. In `src/main/java/io/velo/command/RGroup.java`:
   - Add `ITcpSocket reqSocket` parameter to `doBlockWhenMove(String srcKey, boolean srcLeft, double timeoutSeconds, SlotWithKeyHash dstSlotWithKeyHash, boolean dstLeft, ITcpSocket reqSocket)` and pass `reqSocket` to `BlockingList.addBlockingListPromiseByKey(...)`.
   - Capture `final var reqSocket = this.socket;` at the top of `moveBlockCrossWorker(...)` and pass it into `doBlockWhenMove(...)` at `:1011`.
2. In `src/main/java/io/velo/command/BlockingList.java:451, 497`:
   - Replace `new RGroup(null, baseCommand.getData(), baseCommand.getSocket())` with `new RGroup(null, baseCommand.getData(), promise.socket())` (keeping `rGroup.from(baseCommand)` for test fallback; in production `dstOneSlot.getRequestHandler()` provides the destination worker's `SnowFlake`/`CompressStats`/`TrainSampleJob` per Task 1!).

**Step 4: Run tests to verify they pass**
```bash
./gradlew :test --tests "io.velo.command.RGroupTest" --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.LGroupTest"
```
Expected: pass

**Step 5: Check JaCoCo coverage**
```bash
python3 scripts/jacoco_cover.py io.velo.command.RGroup 918 1032 --src
python3 scripts/jacoco_cover.py io.velo.command.BlockingList 440 505 --src
```
Expected: all changed lines/branches covered.

---

### Task 7 (final): Sync design docs, run full verification, and commit

**Files:**
- Modify: `doc/design/04_command_processing_design.md` (update Dispatch Model to reflect per-request `BaseCommand` allocation, dedicated sync `GET`/`SET` fast paths, and read-only `commandGroups` parser table)
- Modify: `doc/design/11_multithreading_design.md` (update Slot Workers / `@ThreadNeedLocal` notes for per-request `BaseCommand` and `OneSlot.getRequestHandler()` target-slot worker services)
- Modify: `doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md` (record Fix Log once executed)
- Reference: `docs/plans/2026-12-02-base-command-isolation-design.md`, `docs/plans/2026-12-02-base-command-isolation-plan.md`

**Step 1: Run focused regression suite & field-access check**
```bash
./gradlew :test --tests "io.velo.BaseCommandTest" --tests "io.velo.RequestHandlerTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.command.*"
scripts/test_field_access_check.sh --include-methods
```
Expected: all tests pass; `test_field_access_check.sh` reports 0 issues.

**Step 2: Commit (per bug/task during execution; final doc+plan commit at completion)**
```bash
git add docs/plans/2026-12-02-base-command-isolation-design.md docs/plans/2026-12-02-base-command-isolation-plan.md doc/design/04_command_processing_design.md doc/design/11_multithreading_design.md doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md doc/bug_reviews/STATE.md
git commit -m "docs: add base command isolation design, plan, and bug 96 review"
git status --short
```
Expected: only intended files modified/committed.

---

## Review Checklist

- `OneSlot.getRequestHandler()` is non-null for every initialized production slot and `BaseCommand.workerHandlerForSlot(slot)` returns `null` whenever `byPassGetSet != null` or `oneSlot.getRequestHandler() == null` (preserving all mock tests).
- No production cross-slot path mutates the origin worker's `SnowFlake`, `CompressStats`, or `TrainSampleJob` from a foreign slot worker thread.
- `RequestHandler.commandGroups[26]` is never passed to `resetContext` or `handle()`; it serves purely as a read-only `parseSlots` table.
- `RequestHandler.reuseGGroup` and `reuseSGroup` are dedicated private instances (not aliased to `commandGroups[6]`/`commandGroups[18]`), used only by synchronous single-key `GET` and 3-arg `SET`, and `reuseSGroup.bigStringNoMemoryCopy` is cleared in `finally`.
- `MGroup.mget`, `BGroup.bitop`, `ZGroup.zmpop`, `BGroup` blocking commands, and `RGroup.moveBlockCrossWorker` never read mutable `this.data`, `this.slotWithKeyHashListParsed`, or `this.socket` inside `.then`, `.whenComplete`, or `reactor.delay`.
- `BlockingList.addList` move wake-up attributes writes to `promise.socket()`, not `baseCommand.getSocket()`.
- `scripts/test_field_access_check.sh --include-methods` reports 0 issues.

## Review Feedback (appended per consensus round)

*(Pending Stage 2 review by AI agent 2.)*

## Validation status (2026-12-02)

All 6 code tasks executed via TDD (RED → GREEN) + JaCoCo line/branch confirmation + visibility check, followed by Task 7 documentation sync and final regression verification:

- **Task 1 (`8ea95606`):** `OneSlot.getRequestHandler()` + `BaseCommand` target-slot worker service routing (`BaseCommandTest`, `OneSlotTest` GREEN; JaCoCo 100% of changed lines).
- **Task 2 (`5220de55`):** `PGroup`/`EGroup`/`GGroup`/`HGroup` direct `snowFlake`/`compressStats` routing (`PGroupTest`, `EGroupTest`, `GGroupTest`, `HGroupTest` GREEN; JaCoCo 100% of changed lines).
- **Task 3 (`5a9ad6fd`):** Per-request `BaseCommand` allocation (`createCommandGroup`), isolated private sync `reuseGGroup`/`reuseSGroup`, read-only `commandGroups[26]` parser table, fresh `new ArrayList<>(0)` in `parseSlots` (`RequestHandlerTest`, `MultiWorkerServerTest` GREEN; JaCoCo 26/26 `a..z` branches + `finally` cleanup covered).
- **Task 4 (`19e51bbe`):** Async snapshots in `MGroup.mget`, `BGroup.bitop`, `ZGroup.zmpop` (`MGroupTest`, `BGroupTest`, `ZGroupPart2Test` GREEN; JaCoCo 100% of changed lines).
- **Task 5 (`11ca2c83`):** Async/delay snapshots + `registeredSlots()` cleanup in `BGroup` blocking commands (`BGroupTest`, `BlockingListTest`, `BlockingZSetTest` GREEN; JaCoCo 100% of changed lines).
- **Task 6 (`799a0176`):** `reqSocket` capture in `RGroup.moveBlockCrossWorker()` and `promise.socket()` in `BlockingList.addList()` move wake-ups (`RGroupTest`, `BlockingListTest`, `LGroupTest` GREEN; JaCoCo 100% of changed lines).
- **Final enumerated regression (16 suites):** **400 tests, 0 failures, 0 errors, 0 skipped**.
- **Groovy test visibility check (`scripts/test_field_access_check.sh --include-methods`):** **196 files scanned, 0 field issues, 0 method issues**.
