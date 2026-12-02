# Per-Request `BaseCommand` Isolation & Target-Slot Worker Services Design
Date: 2026-12-02
Status: Approved design
Related: `doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md`, `doc/design/04_command_processing_design.md`, `doc/design/11_multithreading_design.md`, `src/main/java/io/velo/RequestHandler.java`, `src/main/java/io/velo/BaseCommand.java`, `src/main/java/io/velo/persist/OneSlot.java`

## Problem

`RequestHandler` is annotated `@ThreadNeedLocal` and maintains 26 reused `BaseCommand` instances (`AGroup`–`ZGroup`, `RequestHandler.java:126-170`), mutating six per-request fields (`cmd`, `data`, `socket`, `slotWithKeyHashListParsed`, `isCrossRequestWorker`, `bigStringNoMemoryCopy`) via `BaseCommand.resetContext(...)` (`BaseCommand.java:152-159`) on every incoming request. It also aliases `reuseGGroup = commandGroups[6]` and `reuseSGroup = commandGroups[18]` (`RequestHandler.java:168-169`) for the `GET` and 3-arg `SET` shortcuts, and exposes `requestHandlerArray[0].parseSlots(...)` to all `net-worker` threads (`MultiWorkerServer.java:733`).

Thread-local reuse is only safe for synchronous single-slot commands. Once commands return an `AsyncReply` or dispatch work to foreign `OneSlot` eventloops (`asyncCall`, `asyncRun`, `asyncExecute`, `LocalPersist.doSthInSlots`), four distinct concurrency bugs occur (documented in `bug_96_base_command_reuse_data_race_review_round_1.md`):

1. **Bug 96.1 — Cross-thread escape of worker-owned services:** Foreign slot workers invoke `this.set(...)`, `this.setCv(...)`, `this.getValueBytesByCv(...)`, and `PGroup` HLL helpers on the origin worker's `BaseCommand`, concurrently mutating unsynchronized `SnowFlake.nextId()` (`SnowFlake.java:147-171`), unsynchronized `TrainSampleJob` (`TrainSampleJob.java:53-73`), and non-atomic `CompressStats` (`CompressStats.java:26-56`) across threads (most severely under `IGroup.ingest`, `IGroup.ingestSst`, `MyRDBVisitorEventListener`, and all cross-slot writes/reads).
2. **Bug 96.2 — Same-thread async interleaving of `this.data` / `this.slotWithKeyHashListParsed`:** After returning `AsyncReply`, the same slot worker processes the next request and overwrites `this.data` and `this.slotWithKeyHashListParsed` via `resetContext(...)` before `Promises.all(...).whenComplete(...)` resumes in `MGroup.mget()` (`MGroup.java:333`), `BGroup.bitop()` (`BGroup.java:730`), and `ZGroup.zmpop()` (`ZGroup.java:2836, 2840`).
3. **Bug 96.3 — Stale `this.slotWithKeyHashListParsed` and `this.socket` across `.then` / `.whenComplete` / `reactor.delay` in `BGroup` blocking commands:** Recursive checks (`popOtherKey*Async`), post-async waiter creation (`blmpop`, `bzmpop`), waiter registration/recheck helpers, and timeout cleanup (`removeBlockingWaiter` inside `reactor.delay`) read mutable `BaseCommand` fields after suspension or seconds later.
4. **Bug 96.4 — Stale `this.bigStringNoMemoryCopy` and `this.socket` across async hops:** `reuseSGroup` is aliased to `commandGroups[18]`, so a big-string `SET` on the origin worker sets `bigStringNoMemoryCopy != null` while a foreign slot worker runs cross-slot `SGroup` writes (`smove`, `sdiffstore`, `sort store`) on the same `SGroup` instance. Likewise, cross-slot `set`/`remove`/`removeDelay`, `RGroup.moveBlockCrossWorker` → `doBlockWhenMove`, and `BlockingList.addList` move wake-ups attribute `lastSetSeq`/`lastSetLsn` or waiter ownership to a stale or wrong `socket`.

## Chosen Approach

Adopt **Approach 1: Per-request `BaseCommand` allocation + dedicated zero-allocation sync `GET`/`SET` fast paths + target-slot `OneSlot.getRequestHandler()` worker-services resolution**, combined with defensive local snapshotting in async command paths.

### Key Design Decisions

1. **Expose `OneSlot.getRequestHandler()` and resolve worker services by target slot:**
   - `OneSlot` already stores `private volatile RequestHandler requestHandler` (`OneSlot.java:622-626`), bound per worker by `LocalPersist.bindOneSlotIfInitialized` (`LocalPersist.java:226-227`).
   - Add `@Nullable public RequestHandler getRequestHandler()` on `OneSlot`.
   - Add slot-aware lookup helpers on `BaseCommand`:
     ```java
     protected @Nullable RequestHandler workerHandlerForSlot(short slot) {
         if (byPassGetSet != null || !localPersist.isOneSlotInitialized(slot)) {
             return null;
         }
         var oneSlot = localPersist.oneSlot(slot);
         return oneSlot != null ? oneSlot.getRequestHandler() : null;
     }
     ```
     and thin accessors `snowFlakeForSlot(short slot)` / `compressStatsForSlot(short slot)` / `trainSampleJobForSlot(...)` / `sampleToTrainListForSlot(...)` that use the target slot's owning `RequestHandler` when non-null and fall back to `this.*` when `byPassGetSet != null` or in unit tests without a bound `RequestHandler`.
   - Because `OneSlot.threadIdProtectedForSafe` guarantees storage calls run on `oneSlot`'s owning thread, resolving services via `oneSlot.getRequestHandler()` guarantees `SnowFlake`, `CompressStats`, and `TrainSampleJob` are **never** touched by a foreign thread — with zero locks added to hot paths.
2. **Per-request `BaseCommand` allocation in `RequestHandler.handle()`:**
   - Keep `commandGroups[26]` strictly as a **read-only parser table** used only by `parseSlots(...)` and `getA_ZGroupCommand(byte)` (never passed to `resetContext` or `handle()`).
   - Create two dedicated private fast-path instances `reuseGGroup = new GGroup(null, null, null)` and `reuseSGroup = new SGroup(null, null, null)` (NOT aliased to `commandGroups[6]` / `commandGroups[18]`), used strictly by the synchronous single-key `GET` and 3-arg `SET` shortcuts. Clear `reuseSGroup.bigStringNoMemoryCopy = null` in `finally` after `SET`.
   - For all other A–Z commands in `RequestHandler.handle()`, instantiate a fresh per-request `BaseCommand` via `createCommandGroup(firstByte, cmd, data, socket, request)` (26-way switch calling `new AGroup(cmd, data, socket)` .. `new ZGroup(cmd, data, socket)` + `init(this, request)`). Each request owns its own `BaseCommand` instance for the full lifetime of its `AsyncReply` and timers, eliminating cross-request field clobbering.
3. **Defensive local snapshots & explicit socket ownership in async command methods:**
   - Even if a direct caller or Spock test reuses one `*Group` instance via `execute(...)` / `resetContext(...)`, capture immutable local snapshots before launching async work:
     - `MGroup.mget()`: `final int keyCount = data.length - 1;`
     - `BGroup.bitop()`: `final int srcKeyCount = data.length - 3;`
     - `ZGroup.zmpop()`: capture local `SlotWithKeyHash[]` and `byte[][]` keys before `oneSlot.asyncCall(...)`
     - `BGroup` blocking commands (`blpop`, `blmpop`, `bzpop`, `bzmpop`): capture `final List<SlotWithKeyHash> slots = List.copyOf(slotWithKeyHashListParsed)` and `final ITcpSocket reqSocket = this.socket`, pass `slots` explicitly to `popOtherKey*Async` / `add*BlockingWaiter` / `recheck*`, and remove waiters using `one.registeredSlots()` on timeout
     - `RGroup.moveBlockCrossWorker()`: capture `final ITcpSocket reqSocket = this.socket` and pass it to `doBlockWhenMove(...)`
     - `BlockingList.addList()` move delivery: pass `promise.socket()` (the blocked waiter's socket) instead of `baseCommand.getSocket()` when constructing the move `RGroup`
4. **Net-worker `parseSlots` hygiene:**
   - Replace the shared mutable `emptySlotWithKeyHashList` field (`RequestHandler.java:182, 205`) with a fresh empty list `new ArrayList<>(0)` (or keep empty allocation local) and update the stale `"This method is not thread safe"` Javadoc (`RequestHandler.java:186`) to reflect the read-only parser contract.

### Explicit "Do Not Change" Boundary

- **Do not** change the 3-arg constructor signature `(String cmd, byte[][] data, ITcpSocket socket)` on any of the 26 Java `*Group` classes or 6 Groovy `dyn/` command classes.
- **Do not** delete `BaseCommand.resetContext(...)`, `BaseCommand.from(...)`, `BaseCommand.execute(...)`, `BaseCommand.mockAGroup(...)`, or `RequestHandler.getA_ZGroupCommand(byte)` — existing tests and `dyn/src/io/velo/command/CommandCommand.groovy` rely on them.
- **Do not** add `synchronized` or `Atomic*` locks to `SnowFlake`, `TrainSampleJob`, or `OneSlot` hot paths.
- **Do not** alter `AsyncReply` / `CommandResult` / `MultiWorkerServer` net-to-slot routing or `OneSlot.threadIdProtectedForSafe`.
- **Do not** mix unrelated `MyRDBVisitorEventListener` list/split-hash routing fixes (noted in Bug 96 non-findings) into this refactor.

## Affected Paths

### 1. Slot Worker Services Path (`OneSlot`, `BaseCommand`, `PGroup`, `EGroup`, `GGroup`, `HGroup`)
- `OneSlot.getRequestHandler()` exposes the bound `RequestHandler` for each initialized slot.
- `BaseCommand.set(...)`, `BaseCommand.setCv(...)`, `BaseCommand.getValueBytesByCv(...)`, and `BaseCommand.handleTrainSampleResult(...)` resolve `snowFlake`, `compressStats`, `trainSampleJob`, `sampleToTrainList`, and `trainSampleListMaxSize` via `workerHandlerForSlot(slot)`.
- `PGroup.persist()`, `PGroup.saveHllBytes()`, and `PGroup.getHllWithBytes()` use `snowFlakeForSlot(slot)` and `compressStatsForSlot(slot)`.
- `EGroup.expire()`, `GGroup.getex()`, and `HGroup` field-TTL update paths (`hpersist`/`hexpire`/`hgetex`) use `snowFlakeForSlot(slot)` for uniform discipline.

### 2. Command Dispatch & Parse Path (`RequestHandler`, `BaseCommand`)
- `RequestHandler.initCommandGroups()` builds `commandGroups[26]` purely for `parseSlots` / `getA_ZGroupCommand`, and constructs separate private `reuseGGroup` / `reuseSGroup` instances for the synchronous `GET` / 3-arg `SET` fast paths.
- `RequestHandler.handle()` dispatches A–Z commands through `createCommandGroup(...)` returning a fresh `BaseCommand` initialized via `init(this, request)` (removing `@TestOnly` from `BaseCommand.init(RequestHandler, Request)` and also setting `this.workerId = requestHandler.workerId` inside `BaseCommand.init(RequestHandler)`).
- `RequestHandler.parseSlots()` never shares mutable state with `handle()` and returns a fresh empty `ArrayList<>(0)` for slotless commands.

### 3. Cross-Slot Async & Blocking Command Paths (`MGroup`, `BGroup`, `ZGroup`, `RGroup`, `BlockingList`)
- `MGroup.mget()`, `BGroup.bitop()`, and `ZGroup.zmpop()` snapshot `data`-derived counts, `SlotWithKeyHash` entries, and key bytes before launching async promises.
- `BGroup` blocking commands (`blpop`, `blmpop`, `bzpop`, `bzmpop`) snapshot `slots` and `reqSocket` before `popOtherKey*Async` and pass them into recursive checks, registration, rechecks, and timeout cleanup.
- `RGroup.moveBlockCrossWorker()` captures `reqSocket` before stepping across slots and passes it to `doBlockWhenMove(...)`.
- `BlockingList.addList()` passes `promise.socket()` onto the move `RGroup` instead of the pusher's `baseCommand.getSocket()`.

### 4. Design Documentation Sync (`doc/design/`)
- Update `doc/design/04_command_processing_design.md` and `doc/design/11_multithreading_design.md` to document per-request `BaseCommand` allocation, dedicated sync `GET`/`SET` fast paths, read-only `commandGroups` parser table, and target-slot worker service resolution.

## Compatibility / Migration

- **Wire / Redis protocol:** 100% unchanged; fixes latent crashes, hangs, wrong-key overwrites, wrong-socket `WAIT` / blocking attributions, and duplicate `SnowFlake` sequences.
- **Dynamic Groovy commands (`dyn/`):** Zero changes required; `CommandCommand.groovy` continues using `requestHandler.getA_ZGroupCommand(firstByte)` for `parseSlots`, and `ManageCommand`/`ClusterxCommand`/`InfoCommand` continue instantiating per-request objects.
- **Existing tests:** All ~2,620 existing test calls using `BaseCommand.execute(...)`, `resetContext`, `mockAGroup`, and `byPassGetSet` continue compiling and passing unchanged because `workerHandlerForSlot(slot)` falls back to `this.*` when `OneSlot.getRequestHandler()` is `null` or `byPassGetSet != null`.

## Data Flow

```text
Single-key GET / 3-arg SET (zero-alloc sync fast path):
  net-worker (parseSlots via read-only commandGroups[26])
    -> slot-worker-i (RequestHandler.handle)
    -> private reuseGGroup / reuseSGroup (synchronous, never escapes thread; bigStringNoMemoryCopy cleared in finally)
    -> OneSlot[s] (workerHandlerForSlot(s) == slot-worker-i's RequestHandler)
    -> Reply -> net-worker encode

Cross-slot / async command (e.g. MGET, MSET, SMOVE, ZMPOP, BLPOP, INGEST_SST):
  net-worker (parseSlots via read-only commandGroups[26])
    -> slot-worker-A (RequestHandler.handle -> new <X>Group(cmd, data, socket).init(handlerA, req))
    -> captures local immutable request snapshots (keyCount / slots / reqSocket)
    -> dispatches closure to OneSlot[slotB] on slot-worker-B
       -> BaseCommand.set / setCv / getValueBytesByCv resolves workerHandlerForSlot(slotB) == handlerB
       -> uses handlerB.snowFlake / handlerB.compressStats / handlerB.trainSampleJob (100% thread-confined to slot-worker-B)
       -> updates lastSetSeq/lastSetLsn on reqSocket (immutable per-request socket)
    -> settles AsyncReply -> pipeTo(cb) -> net-worker encode
```

## Testing

- **Bug 96.1 (target-slot worker services):** Multi-worker Spock tests binding distinct `RequestHandler`s (`handler0`, `handler1`, with distinct `SnowFlake`, `CompressStats`, `TrainSampleJob`) onto `slot 0` and `slot 1`, proving:
  - `BaseCommand.set` / `setCv` / `getValueBytesByCv` executed from a `slot 0` command on `slot 1` consumes `handler1`'s `SnowFlake`, `CompressStats`, and `TrainSampleJob` — leaving `handler0`'s untouched.
  - `PGroup` HLL `pfcount` / `pfmerge` on `slot 1` consumes `handler1`'s `SnowFlake` and `CompressStats`.
  - Concurrent multi-slot `IGroup.ingestSst` / `MGroup.mset` produces strictly unique `SnowFlake` IDs with zero collisions or exceptions.
- **Per-request `RequestHandler.handle()` isolation:** Spock tests proving:
  - Interleaving a big-string `SET` shortcut on `RequestHandler` while a cross-slot `SGroup` command (`SMOVE` / `SORT STORE`) is in flight does not corrupt `bigStringNoMemoryCopy` or `socket`.
  - Two interleaved `MGET` / `ZMPOP` / `BLPOP` commands through `RequestHandler.handle()` do not share a `BaseCommand` instance or overwrite each other's `data` / `slotWithKeyHashListParsed` / `socket`.
  - `RequestHandler.getA_ZGroupCommand(firstByte)` remains a read-only parser instance never mutated by `handle()`.
- **Bug 96.2 / 96.3 / 96.4 direct-reuse regressions:** Deterministic Spock regressions calling `resetContext(...)` on a single reused `MGroup` / `BGroup` / `ZGroup` / `RGroup` instance while an `AsyncReply` or `reactor.delay` timeout is pending, plus `BlockingList` move wake-up verifying `promise.socket()` attribution.
- **Static & coverage gates:** JaCoCo line/branch inspection (`scripts/jacoco_cover.py`) on every modified class and `scripts/test_field_access_check.sh --include-methods` reporting 0 issues.

## Risks / Validation

- **Allocation overhead on non-`GET`/`SET` commands:** Each non-shortcut command allocates one `BaseCommand` subclass (~64 bytes in young-gen TLAB). Because `GET` and 3-arg `SET` keep dedicated zero-allocation fast paths and every command already allocates `Request`, `SlotWithKeyHash`, `Promise`/`CompletableFuture`, and `Reply`, the marginal overhead is negligible under ZGC; validate with focused tests and optional JMH/throughput sanity check if needed.
- **`workerHandlerForSlot(slot)` fallback in tests:** Must return `null` whenever `byPassGetSet != null` or `oneSlot.getRequestHandler() == null` so mock tests injecting custom `SnowFlake` / `CompressStats` onto a standalone `BaseCommand` retain exact existing behavior.
- **Groovy visibility rules:** Expose `OneSlot.getRequestHandler()` publicly and keep `RequestHandler` worker-service accessors package-private or `@VisibleForTesting` as appropriate so tests never bypass Java visibility (`scripts/test_field_access_check.sh`).
