# `CommandResult` & `CompletableFuture`-Backed `AsyncReply` Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans or superpowers:subagent-driven-development to implement this plan task-by-task.

**Goal:** Replace `SettablePromise`-backed `AsyncReply implements Reply` with a Java 21 `sealed interface CommandResult permits Reply, AsyncReply`, a purely `CompletableFuture`-backed thread-safe `AsyncReply`, single-hop `MultiWorkerServer` dispatch, and CAS-atomic blocking command settlement across all 22 production files and 23 test files.

**Architecture:** Introduce `CommandResult` as the zero-allocation sealed supertype for `Reply` (always concrete/serializable) and `AsyncReply` (always `CompletableFuture<Reply>`-backed). Roll out cleanly across 6 compiling, green commits on branch `refactor/async-reply-command-result` so every commit is reviewable and verified with Spock tests, JaCoCo >= 80%, and `scripts/test_field_access_check.sh --include-methods`, ending with a 100% clean break (no `SettablePromise` in `AsyncReply`, no `AsyncReply implements Reply`, no `completePromiseOnSocketReactor`).

**Tech Stack:** Java 21 (sealed interfaces, switch pattern matching), Groovy 5.1.3 (`@CompileStatic`), ActiveJ 6.0-beta2 (`Eventloop`, `Promise`, `AsyncComputation`, `Callback`), Spock 2.3 / JUnit 5, JaCoCo 0.8.12.

**Design Doc:** `docs/plans/2026-12-01-async-reply-command-result-design.md`

---

## Global Rules & Verification Conventions

- Prefix every Gradle invocation with `_JAVA_OPTIONS="-Xmx2g"` to avoid forked `compileTestGroovy` OOM.
- Never run Gradle tasks concurrently in the same workspace (they overwrite `build/jacoco/test.exec`).
- Always follow TDD: add/update tests first, verify failure, implement minimal production change, verify green, check JaCoCo with `python3 scripts/jacoco_cover.py <ClassName> <start> <end>`, and check `scripts/test_field_access_check.sh --include-methods <TestFilter>` (must report 0 field / 0 method issues).
- Never stage pre-existing dirty submodules (`segment_common`, `segmentweb`) or unrelated untracked files.

---

### Task 1: Introduce `CommandResult` and `CompletableFuture`-Native `AsyncReply` API

**Files:**
- Create: `src/main/java/io/velo/reply/CommandResult.java`
- Modify: `src/main/java/io/velo/reply/Reply.java`
- Modify: `src/main/java/io/velo/reply/AsyncReply.java`
- Test: `src/test/groovy/io/velo/reply/AsyncReplyTest.groovy`

**Step 1: Write failing tests in `AsyncReplyTest.groovy`**

Add test cases covering:
- `AsyncReply()` default constructor (`!isDone()`, `complete(reply)` returns `true` first time and `false` on second call, `future.join()` returns `reply`).
- `AsyncReply(CompletableFuture<Reply>)` constructor (including `NullPointerException` on `null`).
- `AsyncReply.from(Promise<Reply>)` for: already-completed result promise, already-failed exception promise, pending promise completing normally, pending promise failing exceptionally.
- `completeExceptionally(Throwable)` propagates unwrapped exception through `toPromiseOnCurrentReactor()` and `pipeTo(Callback<Reply>)`.
- `pipeTo(Callback<Reply>)` for: already-completed result, already-failed exception, pending result, pending exception (including non-`Exception` `Throwable` wrapping).
- Concurrent multi-thread `complete(...)` atomicity (N threads race to complete the same `AsyncReply`; exactly 1 returns `true`).
- `CommandResult` supertype checks (`OKReply.INSTANCE instanceof CommandResult`, `new AsyncReply() instanceof CommandResult`).

**Step 2: Run test to verify it fails**

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.reply.AsyncReplyTest"`
Expected: Compilation failure (`CommandResult` not found, `new AsyncReply()` / `AsyncReply.from(...)` / `pipeTo(...)` not found).

**Step 3: Implement `CommandResult`, update `Reply`, and expand `AsyncReply`**

- Create `src/main/java/io/velo/reply/CommandResult.java`:
  ```java
  package io.velo.reply;

  /**
   * Sealed result hierarchy returned by command handlers: either a concrete serializable {@link Reply}
   * or a pending {@link AsyncReply}.
   */
  public sealed interface CommandResult permits Reply {
  }
  ```
  *(Note: `permits Reply` temporarily while `AsyncReply` still `implements Reply` during migration commits 1–5; Commit 6 removes `implements Reply` from `AsyncReply` and seals `permits Reply, AsyncReply`.)*
- Update `Reply.java`: `public non-sealed interface Reply extends CommandResult`.
- Update `AsyncReply.java`:
  - Add `public AsyncReply()`, `public AsyncReply(@NotNull CompletableFuture<Reply> future)`, `public static @NotNull AsyncReply from(@NotNull Promise<Reply> promise)`, `public boolean complete(@NotNull Reply reply)`, `public boolean completeExceptionally(@NotNull Throwable ex)`, `public boolean isDone()`, `public void pipeTo(@NotNull Callback<Reply> callback)`.
  - Temporarily retain `AsyncReply(SettablePromise<Reply>)` and `getSettablePromise()` (marked `@Deprecated(forRemoval = true)`) only until Task 6 deletes them.

**Step 4: Run test, check JaCoCo, and check field access**

Run:
```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.reply.AsyncReplyTest"
python3 scripts/jacoco_cover.py io.velo.reply.AsyncReply 1 200
scripts/test_field_access_check.sh --include-methods AsyncReplyTest
```
Expected: All tests PASS, `AsyncReply` line coverage >= 90%, 0 field / 0 method issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/reply/CommandResult.java src/main/java/io/velo/reply/Reply.java src/main/java/io/velo/reply/AsyncReply.java src/test/groovy/io/velo/reply/AsyncReplyTest.groovy
git commit -m "feat: add CommandResult and CompletableFuture API on AsyncReply"
```

---

### Task 2: Wire `CommandResult` Return Types & Single-Hop `MultiWorkerServer` Dispatch

**Files:**
- Modify: `src/main/java/io/velo/BaseCommand.java` (`public abstract CommandResult handle();`)
- Modify: `src/main/java/io/velo/RequestHandler.java` (`public @NotNull CommandResult handle(...)`)
- Modify: `src/main/java/io/velo/MultiWorkerServer.java` (`handleRequest`, `getByteBufPromiseByOtherEventloop`, `transferAsyncReply`, private `serializeReply`)
- Modify async-capable command groups' `handle()` return type from `Reply` to `CommandResult` (and dynamic eval casts `(CommandResult) cl.eval(...)`):
  - `AGroup.java`, `BGroup.java`, `CGroup.java`, `DGroup.java`, `EGroup.java`, `FGroup.java`, `GGroup.java`, `IGroup.java`, `KGroup.java`, `MGroup.java`, `PGroup.java`, `RGroup.java`, `SGroup.java`, `WGroup.java`, `XGroup.java`, `ZGroup.java`
  - `dyn/src/io/velo/command/ClusterxCommand.groovy`, `InfoCommand.groovy`, `ManageCommand.groovy`
- Test: `src/test/groovy/io/velo/MultiWorkerServerTest.groovy`, `src/test/groovy/io/velo/reply/AsyncReplyTest.groovy`

**Step 1: Write failing tests in `MultiWorkerServerTest.groovy` / `AsyncReplyTest.groovy`**

Add tests exercising `MultiWorkerServer.getByteBufPromiseByOtherEventloop(...)` (or `handleRequest(...)` with two real ActiveJ `Eventloop`s — `net-worker` and `slot-worker`):
- Slot-worker returns `AsyncReply` completed asynchronously from another thread → `net-worker` receives serialized `ByteBuf` on the `net-worker` reactor thread in a single hop.
- Slot-worker returns `AsyncReply` that completes exceptionally → `net-worker` receives `-ERR <msg>\r\n` (or HTTP error response when `request.isHttp()`).
- Slot-worker returns `AsyncReply` with `ErrorReply.FORMAT` → rewritten to `ErrorReply.WRONG_NUMBER(cmd)`.
- Slot-worker returns `AsyncReply` when `veloUserData.replyMode != ReplyMode.on` → returns `ByteBuf.empty()`.
- Slot-worker returns synchronous `Reply` (RESP2, RESP3, HTTP, `ErrorReply.FORMAT`) → serialized properly.

**Step 2: Run test to verify it fails / establishes baseline**

Run: `_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.reply.AsyncReplyTest"`

**Step 3: Implement `CommandResult` signatures & single-hop `MultiWorkerServer` dispatch**

- Change `BaseCommand.handle()` to `public abstract CommandResult handle();`.
- Change `RequestHandler.handle(Request, ITcpSocket)` to `public @NotNull CommandResult handle(...)` (and `XGroup.handleReplRequest(...)` to `CommandResult`).
- Change async-capable `handle()` methods and internal helper methods that return `AsyncReply` or `Reply` to return `CommandResult` (sync-only groups keep covariant `Reply`).
- Update `(Reply) cl.eval(...)` in `CGroup`, `EGroup`, `IGroup`, `MGroup` to `(CommandResult) cl.eval(...)`.
- In `MultiWorkerServer.java`:
  - Extract `private ByteBuf serializeReply(Request request, Reply reply, boolean isResp3)`.
  - Update `getByteBufPromiseByOtherEventloop` to use `Promise.ofFuture(targetEventloop.submit((Callback<Reply> cb) -> { ... asyncReply.pipeTo(cb) ... }))` followed by `p.map((reply, e) -> ...)` checking `replyMode`, `e != null`, `reply == null`, and `serializeReply(...)`.
  - Update `transferAsyncReply` to use `serializeReply(...)`.

**Step 4: Run tests, check JaCoCo, and check field access**

Run:
```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.reply.AsyncReplyTest" --tests "io.velo.RequestHandlerTest"
python3 scripts/jacoco_cover.py io.velo.MultiWorkerServer 590 730
scripts/test_field_access_check.sh --include-methods MultiWorkerServerTest
```
Expected: All tests PASS, changed lines in `MultiWorkerServer` covered, 0 field / 0 method issues.

**Step 5: Commit**

```bash
git add src/main/ dyn/src/ src/test/groovy/io/velo/MultiWorkerServerTest.groovy src/test/groovy/io/velo/reply/AsyncReplyTest.groovy
git commit -m "refactor: wire CommandResult and single-hop MultiWorkerServer dispatch"
```

---

### Task 3: Migrate `LocalPersist`, `BlockingList`, `BlockingZSet`, `BGroup`, and `RGroup`

**Files:**
- Modify: `src/main/java/io/velo/persist/LocalPersist.java` (`doSthInSlots`)
- Modify: `src/main/java/io/velo/command/BlockingList.java` (replace `SettablePromise<Reply>` with `AsyncReply` or `CompletableFuture<Reply>`)
- Modify: `src/main/java/io/velo/command/BlockingZSet.java` (replace `SettablePromise<Reply>` with `AsyncReply` or `CompletableFuture<Reply>`)
- Modify: `src/main/java/io/velo/command/BGroup.java`
- Modify: `src/main/java/io/velo/command/RGroup.java`
- Test:
  - `src/test/groovy/io/velo/persist/LocalPersistTest.groovy`
  - `src/test/groovy/io/velo/command/BlockingListTest.groovy`
  - `src/test/groovy/io/velo/command/BlockingZSetTest.groovy`
  - `src/test/groovy/io/velo/command/BGroupTest.groovy`
  - `src/test/groovy/io/velo/command/RGroupTest.groovy`

**Step 1: Update tests first (TDD) to use `AsyncReply.getFuture()` / `AsyncReply()` + add multi-slot concurrent winner test**

- Update `LocalPersistTest`, `BlockingListTest`, `BlockingZSetTest`, `BGroupTest`, `RGroupTest` from `settablePromise` to `future` (`getNow(null)` / `join()` / `isDone()` / `whenComplete`).
- Add a concurrent multi-thread wakeup test for `BlockingList` / `BlockingZSet` proving that when two threads race to settle the same blocking waiter via `complete(...)`, exactly one wins and the other gets `false` without throwing or racing.

**Step 2: Run tests to verify failure before production migration**

Run:
```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test --tests "io.velo.command.BlockingListTest" --tests "io.velo.command.BlockingZSetTest"
```
Expected: FAIL (constructors/accessors still expect `SettablePromise`).

**Step 3: Migrate `LocalPersist`, `BlockingList`, `BlockingZSet`, `BGroup`, `RGroup`**

- `LocalPersist.doSthInSlots`: use `var asyncReply = new AsyncReply();` with `asyncReply.complete(...)` / `asyncReply.completeExceptionally(...)` (zero `SettablePromise`).
- `BlockingList.PromiseWithLeftOrRightAndCreatedTime`: replace `SettablePromise<Reply>` with `AsyncReply` (accessors `asyncReply()` / `isDone()` / `complete(Reply)`). In `BlockingList.java:458,511`, pass `promise.asyncReply()::complete`.
- `BlockingZSet.PromiseWithMinOrMaxAndCreatedTime`: replace `SettablePromise<Reply>` with `AsyncReply`.
- `BGroup`: migrate all 7 `new AsyncReply(finalPromise)` sites and `BGroup.java:1503,1525,1767,1784,2217,2232,2250,2252` to `asyncReply.complete(...)` / `isDone()`.
- `RGroup`: migrate all 4 `new AsyncReply(finalPromise)` sites and `RGroup.java:1017` (`blockingReply.getFuture().whenComplete(...)`) — note in `RGroup.java:1017` unwrap `CompletionException` if `e2 != null`.

**Step 4: Run tests, check JaCoCo, and check field access**

Run:
```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test \
  --tests "io.velo.persist.LocalPersistTest" \
  --tests "io.velo.command.BlockingListTest" \
  --tests "io.velo.command.BlockingZSetTest" \
  --tests "io.velo.command.BGroupTest" \
  --tests "io.velo.command.RGroupTest"
python3 scripts/jacoco_cover.py io.velo.command.BlockingList 1 700
python3 scripts/jacoco_cover.py io.velo.command.BlockingZSet 1 450
scripts/test_field_access_check.sh --include-methods "LocalPersistTest|BlockingListTest|BlockingZSetTest|BGroupTest|RGroupTest"
```
Expected: All tests PASS, coverage >= 80% on changed code, 0 field / 0 method issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/persist/LocalPersist.java src/main/java/io/velo/command/BlockingList.java src/main/java/io/velo/command/BlockingZSet.java src/main/java/io/velo/command/BGroup.java src/main/java/io/velo/command/RGroup.java src/test/groovy/io/velo/persist/LocalPersistTest.groovy src/test/groovy/io/velo/command/BlockingListTest.groovy src/test/groovy/io/velo/command/BlockingZSetTest.groovy src/test/groovy/io/velo/command/BGroupTest.groovy src/test/groovy/io/velo/command/RGroupTest.groovy
git commit -m "refactor: migrate LocalPersist and blocking commands to CompletableFuture AsyncReply"
```

---

### Task 4: Migrate Remaining Java Command Groups (`AGroup`–`ZGroup`) & Their Tests

**Files:**
- Modify production:
  - `src/main/java/io/velo/command/AGroup.java`
  - `src/main/java/io/velo/command/CGroup.java`
  - `src/main/java/io/velo/command/DGroup.java`
  - `src/main/java/io/velo/command/EGroup.java`
  - `src/main/java/io/velo/command/FGroup.java`
  - `src/main/java/io/velo/command/GGroup.java`
  - `src/main/java/io/velo/command/IGroup.java`
  - `src/main/java/io/velo/command/KGroup.java`
  - `src/main/java/io/velo/command/MGroup.java`
  - `src/main/java/io/velo/command/PGroup.java`
  - `src/main/java/io/velo/command/SGroup.java`
  - `src/main/java/io/velo/command/WGroup.java`
  - `src/main/java/io/velo/command/XGroup.java`
  - `src/main/java/io/velo/command/ZGroup.java`
- Modify tests:
  - `AGroupTest.groovy`, `CGroupTest.groovy`, `DGroupTest.groovy`, `EGroupTest.groovy`, `FGroupTest.groovy`, `GGroupTest.groovy`, `IGroupTest.groovy`, `KGroupTest.groovy`, `LGroupTest.groovy`, `MGroupTest.groovy`, `PGroupTest.groovy`, `SGroupTest.groovy`, `WGroupTest.groovy`, `XGroupTest.groovy`, `ZGroupTest.groovy`, `ZGroupPart2Test.groovy`

**Step 1: Migrate production call sites in each Java command group**

- `AGroup.java:514`: `return promise.isComplete() ? promise.getResult() : AsyncReply.from(promise);` (note: check exception case too!).
- `FGroup.java`, `SGroup.java`, `WGroup.java`, `XGroup.java`: replace `SettablePromise` + `completePromiseOnSocketReactor(...)` / `failPromiseOnSocketReactor(...)` with `var asyncReply = new AsyncReply();` + `asyncReply.complete(...)` / `asyncReply.completeExceptionally(...)`.
- `CGroup.java`, `DGroup.java`, `EGroup.java`, `GGroup.java`, `KGroup.java`, `MGroup.java`, `PGroup.java`, `SGroup.java` (multi-slot), `ZGroup.java` (including `saveRedisZSetToDst` returning `Promise<Reply>` wrapped via `AsyncReply.from(...)` or `AsyncReply`): replace `SettablePromise<Reply> finalPromise` with `var asyncReply = new AsyncReply();` or `AsyncReply.from(...)`.
- `IGroup.java:605`: replace `asyncReply.getSettablePromise().whenComplete(...)` with `asyncReply.getFuture().whenComplete(...)`.

**Step 2: Migrate all 16 corresponding Groovy test files**

Replace `.settablePromise.getResult()` / `.settablePromise.whenResult { ... }` / `.settablePromise.getException()` / `.settablePromise.isComplete()` with `.future.getNow(null)` / `.future.join()` / `.future.whenComplete { r, e -> ... }` / `.future.isCompletedExceptionally()` / `.future.isDone()`.

**Step 3: Run all 16 test classes in a single Gradle invocation, check JaCoCo & field access**

Run:
```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test \
  --tests "io.velo.command.AGroupTest" \
  --tests "io.velo.command.CGroupTest" \
  --tests "io.velo.command.DGroupTest" \
  --tests "io.velo.command.EGroupTest" \
  --tests "io.velo.command.FGroupTest" \
  --tests "io.velo.command.GGroupTest" \
  --tests "io.velo.command.IGroupTest" \
  --tests "io.velo.command.KGroupTest" \
  --tests "io.velo.command.LGroupTest" \
  --tests "io.velo.command.MGroupTest" \
  --tests "io.velo.command.PGroupTest" \
  --tests "io.velo.command.SGroupTest" \
  --tests "io.velo.command.WGroupTest" \
  --tests "io.velo.command.XGroupTest" \
  --tests "io.velo.command.ZGroupTest" \
  --tests "io.velo.command.ZGroupPart2Test"
scripts/test_field_access_check.sh --include-methods "Group"
```
Expected: All tests PASS, 0 field / 0 method issues. Verify JaCoCo on modified line ranges of `FGroup`, `WGroup`, `XGroup`, `MGroup`, `IGroup`.

**Step 4: Commit**

```bash
git add src/main/java/io/velo/command/ src/test/groovy/io/velo/command/
git commit -m "refactor: migrate Java command groups to CompletableFuture AsyncReply"
```

---

### Task 5: Migrate Dynamic Groovy Commands & Remove `completePromiseOnSocketReactor`

**Files:**
- Modify: `dyn/src/io/velo/command/ClusterxCommand.groovy`
- Modify: `dyn/src/io/velo/command/InfoCommand.groovy`
- Modify: `dyn/src/io/velo/command/ManageCommand.groovy`
- Modify: `src/main/java/io/velo/BaseCommand.java` (remove `completePromiseOnSocketReactor` and `failPromiseOnSocketReactor`; keep `runOnSocketReactor`)
- Modify tests:
  - `dyn/test/io/velo/command/ClusterxCommandTest.groovy`
  - `dyn/test/io/velo/command/InfoCommandTest.groovy`
  - `dyn/test/io/velo/command/ManageCommandTest.groovy`
  - `src/test/groovy/io/velo/BaseCommandTest.groovy`

**Step 1: Migrate `ClusterxCommand.groovy`, `InfoCommand.groovy`, `ManageCommand.groovy`**

- `ClusterxCommand.groovy`: replace all 9 `SettablePromise` + `new AsyncReply(finalPromise)` + `completePromiseOnSocketReactor` / `failPromiseOnSocketReactor` sites with `var asyncReply = new AsyncReply()` + `asyncReply.complete(...)` / `asyncReply.completeExceptionally(...)`. Replace line 1000 `flushReply.settablePromise.whenComplete(...)` with `flushReply.future.whenComplete(...)`. Keep `runOnSocketReactor` at line 993 for `fGroup.flushdb()`.
- `ManageCommand.groovy`: replace all 3 `SettablePromise` + `completePromiseOnSocketReactor` sites with `var asyncReply = new AsyncReply()` + `asyncReply.complete(...)`.
- `InfoCommand.groovy`: verify `handle()` returns `CommandResult`, `StringOrReply` cleanly holds `String` or `AsyncReply`.
- `BaseCommand.java`: remove `completePromiseOnSocketReactor` and `failPromiseOnSocketReactor` (and unused `SettablePromise` import if no longer referenced).

**Step 2: Update tests (`ClusterxCommandTest`, `InfoCommandTest`, `ManageCommandTest`, `BaseCommandTest`)**

- Migrate `.settablePromise` usages in `dyn/test/io/velo/command/*Test.groovy` to `.future`.
- Update `BaseCommandTest.groovy` to remove assertions for the deleted `completePromiseOnSocketReactor` / `failPromiseOnSocketReactor` methods while keeping `runOnSocketReactor` tests.

**Step 3: Run tests, check JaCoCo & field access**

Run:
```bash
_JAVA_OPTIONS="-Xmx2g" ./gradlew :test \
  --tests "io.velo.command.ClusterxCommandTest" \
  --tests "io.velo.command.InfoCommandTest" \
  --tests "io.velo.command.ManageCommandTest" \
  --tests "io.velo.BaseCommandTest"
python3 scripts/jacoco_cover.py io.velo.BaseCommand 1440 1465
scripts/test_field_access_check.sh --include-methods "ClusterxCommandTest|InfoCommandTest|ManageCommandTest|BaseCommandTest"
```
Expected: All tests PASS, 0 field / 0 method issues.

**Step 4: Commit**

```bash
git add dyn/ src/main/java/io/velo/BaseCommand.java src/test/groovy/io/velo/BaseCommandTest.groovy
git commit -m "refactor: migrate dyn commands and remove completePromiseOnSocketReactor"
```

---

### Task 6: Clean-Break Finalization — Seal `CommandResult` & Remove `SettablePromise` From `AsyncReply`

**Files:**
- Modify: `src/main/java/io/velo/reply/CommandResult.java` (`public sealed interface CommandResult permits Reply, AsyncReply`)
- Modify: `src/main/java/io/velo/reply/AsyncReply.java` (remove `implements Reply`, remove `buffer()`, remove `settablePromise` field, remove `AsyncReply(SettablePromise)` constructor, remove `getSettablePromise()`, make class `final`)
- Modify: `src/main/java/io/velo/MultiWorkerServer.java` (use exhaustive Java 21 `switch (CommandResult)` without any `default` branch or `instanceof AsyncReply` fallback)
- Modify: `src/main/java/io/velo/persist/OneSlot.java` (update stale comment at line 665)
- Modify: `src/test/groovy/io/velo/reply/RESPReplyTest.groovy` (migrate line 159 `AsyncReply` test off `SettablePromise` and verify `!(asyncReply instanceof Reply)`)
- Modify: `src/test/groovy/io/velo/reply/AsyncReplyTest.groovy` (remove deprecated `SettablePromise` constructor tests; add assertion `!(new AsyncReply() instanceof Reply)` and `new AsyncReply() instanceof CommandResult`)

**Step 1: Verify zero remaining `getSettablePromise` / `settablePromise` / `new AsyncReply(promise)` references**

Run: `git grep -n "getSettablePromise\|settablePromise" src/ dyn/`
Expected: Only `AsyncReply.java`, `OneSlot.java` comment, `RESPReplyTest.groovy`, `AsyncReplyTest.groovy`.

**Step 2: Apply clean-break edits**

- `CommandResult.java`: `public sealed interface CommandResult permits Reply, AsyncReply {}`
- `AsyncReply.java`: `public final class AsyncReply implements CommandResult` — no `Reply`, no `buffer()`, no `SettablePromise` constructor or getter.
- `MultiWorkerServer.java`: exhaustive `switch` over `CommandResult` in both `handleRequest` (`isReuseNetWorkerEventloop`) and `getByteBufPromiseByOtherEventloop`.
- Update `OneSlot.java` comment, `RESPReplyTest.groovy`, `AsyncReplyTest.groovy`.

**Step 3: Full verification suite**

1. Combined test run across all affected unit + E2E test classes:
   ```bash
   _JAVA_OPTIONS="-Xmx2g" ./gradlew :test \
     --tests "io.velo.reply.AsyncReplyTest" \
     --tests "io.velo.reply.RESPReplyTest" \
     --tests "io.velo.MultiWorkerServerTest" \
     --tests "io.velo.RequestHandlerTest" \
     --tests "io.velo.BaseCommandTest" \
     --tests "io.velo.persist.LocalPersistTest" \
     --tests "io.velo.command.*Test" \
     --tests "io.velo.repl.v2.ReplicationV2E2ETest"
   ```
2. JaCoCo line coverage inspection (`>= 80%`) on `AsyncReply`, `MultiWorkerServer` (changed range), `BlockingList`, `BlockingZSet`, `LocalPersist` (`doSthInSlots`).
3. Repo-wide Groovy visibility check:
   ```bash
   scripts/test_field_access_check.sh --include-methods
   ```
   Expected: 0 field issues, 0 method issues.
4. Build fresh JAR:
   ```bash
   _JAVA_OPTIONS="-Xmx2g" ./gradlew jar
   ```
5. Live multi-worker `-Dchk=on` verification (`slotNumber=4`, `netWorkers=2`, `slotWorkers=2`) with `redis-cli`:
   - `MSET` / `MGET` across slots
   - `DBSIZE`, `INFO keyspace`
   - `BLPOP` + concurrent `RPUSH` across connections & multi-key `BLPOP`
   - `DEL` multi-key, `SHUTDOWN`
   - Verify 0 errors / 0 `Not in reactor thread` exceptions in `velo.log`.

**Step 4: Commit**

```bash
git add src/main/ src/test/
git commit -m "refactor: seal CommandResult and remove SettablePromise from AsyncReply"
```
