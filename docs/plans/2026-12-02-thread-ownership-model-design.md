# Thread-Ownership Model Hardening Design (Sharded Services, Message-Only Hand-off, Control-Plane Snapshots, Net-Worker-Owned WAIT Write Table)
Date: 2026-12-02
Status: Approved design — re-review verdict "Approved (with 4 small spec corrections)"; Revision 2 folds them in. Ready for Phase 1 task-level planning. Phases 1–3 executed (`2026-12-03-thread-ownership-phase1-plan.md`, `2026-12-04-thread-ownership-phase2-plan.md`, `2026-12-08-thread-ownership-phase3-plan.md`); Phase 4 closed by the Revision 4 ruling (2026-12-22).
Related: doc/design/11_multithreading_design.md, doc/design/01_overall_architecture.md, doc/design/04_command_processing_design.md, doc/design/20_slot_migration_replication_model.md, docs/plans/2026-12-02-base-command-isolation-design.md, doc/bug_reviews/bug_36_multithreading_review_round_4.md, doc/bug_reviews/bug_52_activej_usage_review_round_1.md, doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md, doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md
Reviewed commit: `3b3f7466` (code; `70ea8b35` only touched `.opencode/agents/`)

## Problem

The slot→thread binding does deliver lock-free single-slot execution, but ownership is expressed by
convention instead of by structure. Every concurrency bug found in rounds 36/52/96/97 is one of six
structural gaps; each gap is anchored below at the reviewed commit.

**Gap 1 — owner-thread checks are per class, not per owner.** Five unrelated mechanisms answer "am I on
the owner thread?":
- `OneSlot.threadIdProtectedForSafe` (`OneSlot.java:2156`, checked by `checkCurrentThreadId()` `:1599-1603`,
  `isOwnedByCurrentThread()` `:662-664`, `asyncRun/asyncExecute/asyncCall` `:672-756`)
- `IndexHandler.threadIdProtectedForSafe` (`IndexHandler.java:28, 37-48`)
- `BlockingList.Inner.expectThreadId` looked up by linear scan (`BlockingList.java:253-286`), same in `BlockingZSet`
- `StaticGlobalV.getSlotThreadLocalIndexByCurrentThread()` / `getNetThreadLocalIndexByCurrentThread()`
  (`MultiWorkerServer.java:1789-1813`), used for zstd contexts (`Dict.java:238`) and socket counters
- advisory `@ThreadNeedLocal` (18 sites), enforced nowhere

Only `OneSlot` and `IndexHandler` methods check anything. The worker-owned services reach each other
through plain fields — `RequestHandler.snowFlake/compressStats/trainSampleJob/sampleToTrainList`
(`RequestHandler.java:89, 93, 107, 108`) — routed per call site by `BaseCommand.workerHandlerForSlot`
(`BaseCommand.java:426-454, 1190-1195`). A call site that forgets the routing touches a foreign
worker's unsynchronized state (Bug 96.1: `SnowFlake.nextId`, `TrainSampleJob.train`, `CompressStats.*`).

**Gap 2 — closures cross the shard boundary, not messages.** `OneSlot.asyncCall/asyncRun/asyncExecute`
accept arbitrary lambdas (79 call sites: 31 / 21 / 27) plus `LocalPersist.doSthInSlots` (8). The lambda
may capture anything; `this` capture is routine (`SGroup.java:1951, 2037, 2127`, `RGroup.java:301, 819-849`,
`MyRDBVisitorEventListener.java:61-138`). Bug 96.1/96.4 are exactly "the lambda carried a mutable owner".
Fire-and-forget `asyncExecute` discards the outcome (`OneSlot.java:711-723`): a `ReadonlyException` on
the owner is swallowed; the direct `LGroup.saveRedisList` call on a random worker (`MyRDBVisitorEventListener.java:70`,
Bug 97.1) ~~aborts or silently drops list batches~~ **[Rev 1 correction]** silently loses the list key: the library's `AbstractReplicator.submitEvent` (`AbstractReplicator.java:188-198`) routes listener exceptions to its exception listener, so `r.open()` completes and the command replies with a short count (Stage-2 verdict 97.1 REFINED). See Revision 1, item 2.

**Gap 3 — slotless commands land on a random worker and mutate process-global state.**
`MultiWorkerServer.java:637-639` picks `ThreadLocalRandom` for any command with an empty slot list.
Cluster topology is plain mutable beans — `Shard.nodes` `ArrayList` (`Shard.java:118`), `Node.isMaster/host/port`
(`Node.java:140-146`), `Shard.importMigratingSlot/exportMigratingSlot` — written on whichever worker ran
the last `CLUSTER *` (`ClusterxCommand.groovy:326-331, 954-967, 1094, 1382-1389`, `ManageCommand.groovy:610-613, 695`)
and read on every net worker for every keyed request (`MultiWorkerServer.checkClusterSlot` `:376-426` →
`Shard.master()` iterates `nodes` `Shard.java:138-146`). `MultiShard.saveMeta()` holds the `MultiShard`
monitor across JSON + atomic file write + slot re-init (`MultiShard.java:268-288`), and `getShardBySlot`
uses the same monitor (`:74`): all net workers stall during every topology save (Bug 97.2/97.3).
`Debug` flags (`Debug.java:31-43`) ~~and type-limit statics (`DynConfig.java:285-304`)) are plain fields~~ **[Rev 1 correction]** are plain fields
written on one worker, read on others (Bug 97.6, Debug half); the five type-limit statics are already `volatile` (`RedisZSet.java:26,36`, `RedisHashKeys.java:26,36`, `RedisList.java:23`; Stage-2 verdict 97.6 REFINED) and are out of scope.

**Gap 4 — socket state has two writers.** Net workers own `VeloUserDataInSocket`, but slot workers write
`lastSetSeq/lastSetSlot/lastSetLsn` from `BaseCommand.set/putToOneSlot/remove`
(`BaseCommand.java:1241-1242, 1365, 1394-1398` → `SocketInspector.java:84-114`). Cross-slot writes from
several workers interleave the `(lsn, slot)` pair that `WGroup.wait` reads (`WGroup.java:93-100`, Bug 97.4).

**Gap 5 — a request is a closure chain, not a stack.** Run-to-completion holds only for synchronous
single-slot commands. Everything that suspends (`then`/`whenComplete`/`reactor.delay`) resumes with
whatever it captured; the Bug 96 fix (per-request `BaseCommand` + hand-written snapshots at
`BGroup.java:1309-1310`, `MGroup.java`, `ZGroup.java`) is a mitigation that every new async command must
remember to repeat (Bugs 96.2–96.4).

**Gap 6 — nothing enforces the model in CI.** Most tests run single-threaded with one event loop, so a
foreign-thread access is unreachable in the suite and only shows up under live multi-worker traffic.

Reference models that close the same gaps structurally (verified from source):
- Seastar `include/seastar/core/sharded.hh:44-48`: each core runs its own event loop and services;
  shards communicate by explicit message passing; `:76-78` cross-shard functions are **copied** per
  shard; `:920-940` cross-shard pointers must be wrapped in move-only `foreign_ptr<>` that remembers
  the home shard.
- Dragonfly `src/server/transaction.h:40-44`: callbacks dispatched to shard threads ("hops") "are not
  allowed to keep any possibly dangling pointers to data within the shards - it must be copied
  explicitly" and must never wait for each other; `:140-162` multi-key atomicity is an explicit mode
  (`GLOBAL` / `LOCK_AHEAD` / `NON_ATOMIC` / `SHARD_LOCAL`), never an implicit default.
- Redis I/O threads touch only socket buffers; `client` state and the dataset stay on the main thread
  (single-writer principle).

## Chosen Approach

Keep the slot→slot-worker binding, the ActiveJ event loops, the net/slot worker split, slot hashing,
on-disk formats and the wire protocol. Change **how ownership is expressed** and **what may cross a shard
boundary**:

1. **One owner primitive.** A `ShardOwner` object per slot worker replaces every thread-id field and
   thread→index lookup. Worker-local services hold their `ShardOwner` and call `check()` at their public
   entry points. `@ThreadNeedLocal` becomes the target of a **test-time instrumentation agent** that
   throws on cross-thread access, so the annotation is enforced in CI at zero production cost.
2. **Message-only hand-off.** `SlotHub.invoke(slot, ctx -> ...)` runs a function on the slot's owner and
   hands it a `ShardContext` with the owner-local services as a **parameter**, so nothing needs to capture
   `this`. Storage helpers move from `BaseCommand` instance methods to `ShardStorage` functions of the
   context. Fire-and-forget becomes `SlotHub.post(...)` with failure logging and a counter — never silent.
   An ArchUnit rule (fallback: a script check next to `scripts/test_field_access_check.sh`) rejects
   `invoke`/`post` lambdas that reference instance members of `BaseCommand` subclasses.
3. **Control plane = single writer thread + immutable snapshots.** `TopologyService` owns cluster
   metadata: mutations are serialized on one writer thread, published as `AtomicReference<TopologySnapshot>`,
   persisted after publication off every event loop; net workers read the snapshot lock-free. `RuntimeFlags`
   (debug flags, type limits) is one immutable record in an `AtomicReference`. Slot→slot re-initialization
   after a topology change fans out through `SlotHub`, per owner.
4. **Single-writer socket state.** Slot workers return a `WriteAttribution(slot, seq, lsn)` with the
   reply; the net worker applies it to its own socket state in pipeline order. `WAIT` receives an
   immutable per-slot LSN table from the net worker and waits for every slot written since the previous
   `WAIT`.
5. **Request-on-stack is evaluated, not adopted now.** Dragonfly's fiber model removes Gap 5 structurally,
   but on JDK 21 virtual threads cannot be pinned to a per-slot single carrier without holding a lock
   across `await` (a blocked `BLPOP` would stall its slot). It depends on a custom virtual-thread
   scheduler API; tracked as Phase 4 spike.

### Interface sketches

```java
public final class ShardOwner {                       // one per slot worker thread
    private final int workerId;
    private final Eventloop eventloop;
    private volatile long ownerThreadId = -1;         // set once, on the worker thread, at startup

    public boolean isOwnerThread() { return Thread.currentThread().threadId() == ownerThreadId; }
    public void check(String what) {                  // throws OwnershipViolationException(what, workerId, ownerThreadId)
        if (!isOwnerThread()) throw new OwnershipViolationException(what, workerId, ownerThreadId);
    }
    public <T> CompletableFuture<T> submit(Callable<T> task);   // inline when on the owner thread, else eventloop.submit(task)
}

public record ShardContext(OneSlot slot, ShardOwner owner, SnowFlake snowFlake, CompressStats compressStats,
                           TrainSampleJob trainSampleJob, List<TrainSampleJob.TrainSampleKV> sampleToTrainList) {}

public interface ShardFn<T> { T apply(ShardContext ctx) throws Exception; }

public final class SlotHub {
    static <T> CompletableFuture<T> invoke(short slot, ShardFn<T> fn);                 // owner thread, exceptions propagated
    static CompletableFuture<Void> invokeAll(Collection<Short> slots, Consumer<ShardContext> fn); // gather
    static void post(short slot, Consumer<ShardContext> fn, String what);              // logged + counted on failure
}

public final class ShardStorage {                     // today's BaseCommand.set/get/remove, as functions of ctx
    static long set(ShardContext ctx, byte[] value, SlotWithKeyHash s, int spType, long expireAt, WriteAttribution out);
    static byte[] get(ShardContext ctx, SlotWithKeyHash s);
    // ctx.owner().check("ShardStorage.set") on entry
}

public final class TopologyService {
    private final AtomicReference<TopologySnapshot> snapshot = new AtomicReference<>(TopologySnapshot.EMPTY);
    private final ExecutorService writer = Executors.newSingleThreadExecutor(/* "topology-writer" */);
    public TopologySnapshot current();                                       // lock-free, for net workers
    public CompletableFuture<TopologySnapshot> apply(UnaryOperator<TopologyBuilder> mutation); // serialized, persisted after publish
}
public record TopologySnapshot(long epoch, List<ShardView> shards, Map<Integer, ShardView> slotToShard) {} // immutable
public record WriteAttribution(short slot, long seq, long lsn) {}
```

> **[Rev 1]** This sketch is superseded in four places by Revision 1: (1) `SlotHub.invoke`/`invokeAll` return an ActiveJ `Promise<T>` confined to the caller's reactor (a `CompletableFuture` variant exists only for non-reactor callers); (2) `WriteAttribution` is returned by `ShardStorage`, never passed as a mutable `out` parameter; (3) `TopologyService.apply` persists **before** it publishes the snapshot; (4) `invokeAll` aggregates per-slot results (`Promise<List<T>>`). The revised sketch is in Revision 1, item 9.

### "Do not change" boundary (from code facts)

- Slot hashing (`BaseCommand.slot`, `tagHash`), slot count / worker count validation (`MultiWorkerServer` bootstrap constraints).
- Net/slot worker split and `isReuseNetWorkerEventloop` single-worker inline path (`MultiWorkerServer.java:611-633`). **Decided, not open:** sockets stay on net workers even if storage I/O becomes asynchronous, because slot workers spend real CPU on Zstd compress/decompress and dictionary training (`doc/design/11_multithreading_design.md:34-38`, `doc/rewrite_velo_2_0_discussion.md` §9.2 line 211 and §7.3 line 161: async I/O removes the *wait*, not the compression CPU). The Seastar/Dragonfly "connection and data on the same thread" layout is therefore out of scope for this design and for V2.
- `OneSlot` data structures, WAL, key buckets, chunk segments, binlog and their on-disk formats.
- `AsyncReply`'s `CompletableFuture` bridging (`AsyncReply.java:105-161`) — only its producer side moves to `SlotHub`.
- Wire protocol and Redis command semantics; the only intentional semantic change is `WAIT` across slots (see Compatibility).
- `dyn/` Groovy class loading (`CachedGroovyClassLoader`, `RefreshLoader`).
- No locks added to `SnowFlake`, `TrainSampleJob`, `CompressStats`, or `OneSlot` hot paths; the owner check is a `long` compare.

## Affected paths

### Ownership primitive path (`ShardOwner`)
- Replace thread-id state: `OneSlot.threadIdProtectedForSafe` → `OneSlot.owner()` (`ShardOwner`);
  `IndexHandler.threadIdProtectedForSafe`; `BlockingList.Inner.expectThreadId` and `BlockingZSet` twin → `Inner.owner`;
  `StaticGlobalV.getSlot/NetThreadLocalIndexByCurrentThread` → `ShardOwner.workerId` (`Dict` ctx arrays keep their per-worker index, obtained from the owner).
- Add `owner.check(...)` at the entry of every public method of `SnowFlake`, `CompressStats`, `TrainSampleJob`, `RequestHandler` service accessors, `BlockingList/BlockingZSet.Inner`.
- `LocalPersist.bindOneSlotIfInitialized` (`LocalPersist.java:224-234`) binds `owner` instead of a thread id; the test-only `threadIdProtectedForSafe` rewrites (`LocalPersist.java:332, 641, 795`) become `owner.attachForTest()`.

### Cross-shard hand-off path (`SlotHub`, `ShardStorage`)
- `OneSlot.asyncCall/asyncRun/asyncExecute` and `LocalPersist.doSthInSlots` are re-implemented on `SlotHub` and deprecated; during migration both exist and the old ones delegate, so every commit compiles.
- `BaseCommand.set/setCv/get/getValueBytesByCv/remove/removeDelay/exists` become thin synchronous wrappers that require the owner thread (`ShardOwner.check`) and call `ShardStorage`.
- Call sites migrate per command group (one commit per group): `MGroup` (6), `BGroup` (12), `SGroup` (8), `RGroup` (8), `ZGroup` (6), `PGroup`/`GGroup`/`FGroup` (3 each), `DGroup`/`IGroup` (2), `CGroup`/`EGroup`/`KGroup`/`LGroup`/`AGroup` (1), `BlockingList` (3), `BlockingZSet` (2), `MyRDBVisitorEventListener` (9 — Bug 97.1 is fixed by this migration), `SocketInspector.onDisconnect` (1), `DictMap` (1), `IndexHandlerPool` (1); Groovy: `ClusterxCommand` (5), `ManageCommand` (4), `InfoCommand` (1).
- `TaskRunnable.chargeOneSlots/addOneSlotIfCharged` (`TaskRunnable.java:48-73`) keep per-worker charging; `doTask` runs under the owner.

### Control-plane path (`TopologyService`, `RuntimeFlags`)
- `MultiShard`/`Shard`/`Node` mutation code moves into `TopologyService.apply(...)` builders; `getShards()`/`Shard.master()` readers switch to `TopologySnapshot`.
- `MultiWorkerServer.checkClusterSlot` (`:376-426`) reads `topology.current()`; no monitor on the request path.
- `MultiShard.saveMeta` persistence runs on the writer thread after publication; `LocalPersist.initSlotsAgainAfterMultiShardLoadedOrChanged` (`LocalPersist.java:511-526`) becomes `SlotHub.invokeAll(..., ctx -> ...)` on each owner (closes Bug 97.3).
- `Debug` booleans and the five type-limit statics become `RuntimeFlags` (one `AtomicReference<RuntimeFlags>`); `manage debug log-switch` / `manage dyn-config set` publish a new record (closes Bug 97.6).
- Slotless routing (`MultiWorkerServer.java:637-639`) stays random: with a single writer thread it is no longer a correctness issue.

### Socket attribution path (`WriteAttribution)

> **[Rev 1]** Superseded by Revision 1 items 2 and 9: attributions live on `Request` (primitive `writeSlot`/`writeLsn` + nullable `extraWrites`), are applied by the net worker in one place on both the multi-worker and `isReuseNetWorkerEventloop` paths with `max` per slot, `wait` becomes a pipeline barrier, `lastSetSeq` is removed, and only this write table is net-worker-owned — all other `VeloUserDataInSocket` fields keep `volatile` because `AUTH`/`HELLO`/`READONLY`/`CLIENT`/`SCAN`/`X-REPL` still write them from slot workers.
- `BaseCommand.set/putToOneSlot/remove` stop calling `SocketInspector.updateLastSetSeq/Lsn`; they append to a per-request `ArrayList<WriteAttribution>` that travels with the `Reply` (`CommandResult` gains an optional attribution list; `AsyncReply.complete(reply, attributions)`).
- The net worker applies attributions when it serializes the reply (`MultiWorkerServer.getByteBufPromiseByOtherEventloop` `:681-715`, `transferAsyncReply` `:717-732`): `VeloUserDataInSocket.recordWrite(slot, seq, lsn)` keeps `long[] lastSeqBySlot` / `long[] lastLsnBySlot`, written only by the net worker (fields may drop `volatile`).
- `WGroup.wait` reads the per-slot table from an immutable `WriteTable` snapshot attached to the request by the net worker, fans out to each slot's `DownstreamRegistry` through `SlotHub`, and the net worker clears the table when the `WAIT` reply is written (closes Bug 97.4).

### Enforcement path (test-time)

> **[Rev 1]** The `ConfinementAgent` below is withdrawn (Revision 1, item 3): `@ThreadNeedLocal` is `@Retention(SOURCE)` (`ThreadNeedLocal.java:11`), 14 of its 18 usages are on fields, the services are constructed before worker threads exist, and `CompressStats` exposes public fields. Phase 1 uses explicit `ShardOwner.check()` at the service entry points plus `MultiWorkerTestHarness` instead.

- `ConfinementAgent`: a test-runtime ByteBuddy `AgentBuilder` (registered from a Spock extension / JUnit Platform `LauncherSessionListener`, or as `-javaagent` on the test JVM) that instruments every non-static method of `@ThreadNeedLocal` classes to call `ShardOwner.check`-equivalent logic (owner thread recorded at construction) and throw `OwnershipViolationException`. Denylist for classes that are legitimately shared.
- `MultiWorkerTestHarness`: spins `slotWorkers = 2..4` real `Eventloop`s with bound `RequestHandler`/`OneSlot`s so foreign-thread paths are reachable in unit tests.
- ArchUnit rule `ShardHandOffRules`: no instance-member reference inside lambdas passed to `SlotHub.invoke/invokeAll/post`.

## Compatibility / Migration

- **Wire protocol, on-disk formats, configuration keys:** unchanged. No new `velo.properties` knobs (the agent is test-only).
- **Internal API churn:** `OneSlot.asyncCall/asyncRun/asyncExecute` and `LocalPersist.doSthInSlots` are deprecated first and deleted in the last task of Phase 2. Groovy tests must not bypass visibility (AGENTS.md): new APIs are public or `@VisibleForTesting`.
- **Semantic change — `WAIT`:** today it waits for one `(lsn, slot)` pair; after the change it waits for every slot written since the previous `WAIT` on that client. This matches Redis (`WAIT` returns when the *previous writes* of the session are replicated), which velo only approximates today.
- **Semantic change — topology visibility:** net workers may answer `MOVED` from a snapshot that is up to one publication old (the publication happens before persistence). Today they can read a half-applied mutation; a one-step-stale, consistent snapshot is strictly better.
- **Rollout:** Phase 1 is pure enforcement + the seven Bug 97 fixes, each independently deployable. Phases 2–3 are internal refactors behind existing command semantics; each task is one commit and keeps the suite green.
- **Ordering with Bug 97:** the seven findings are instances of Gaps 1–4. Fix them inside Phase 1 as their own TDD commits (after the Bug 97 stage-2 verdicts land) **[Rev 1: landed — `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:556-1001`, 5 confirmed / 2 refined]**, then Phase 2/3 remove the *class*.

## Data Flow

```text
Single-slot SET (unchanged shape):
  net-worker (parseSlots) -> slot-worker-i (RequestHandler.handle, fresh BaseCommand)
    -> ShardStorage.set(ctx_i, ...)            ctx_i.owner().check()
    -> Reply + [WriteAttribution(slot, seq, lsn)]
    -> net-worker applies attributions to its own VeloUserDataInSocket -> encode -> socket

Cross-slot MSET k1 v1 k2 v2 (k2 on slot-worker-j):
  slot-worker-i: ShardStorage.set(ctx_i, k1)  +  f = SlotHub.invoke(slot(k2), ctx_j -> ShardStorage.set(ctx_j, k2))
  slot-worker-j: runs fn on owner thread with ctx_j services
  slot-worker-i: allOf(f).whenComplete -> Reply + attributions of both writes
  net-worker: applies attributions in reply order

CLUSTER SETSLOT (topology change):
  any slot-worker -> topology.apply(b -> b.setSlot(...))     // serialized on topology-writer
  topology-writer: build new TopologySnapshot(epoch+1) -> write meta file -> snapshot.set(next)   [Rev 1: persist before publish; I/O failure = no publish]
                   -> SlotHub.invokeAllFuture(slots, ctx -> ctx.slot().refreshTopology(next))   [Rev 2: the writer thread is off-reactor]
  net-worker (same instant): checkClusterSlot -> topology.current()   // lock-free

Blocking BLPOP / reactor.delay continuation:
  unchanged mechanism; the waiter record is an immutable snapshot (already the case after Bug 96)
```

## Testing

Intent only — task-level tests live in the plan.

- **Confinement harness proves each historical bug class is now caught:** foreign-thread `SnowFlake.nextId`, `TrainSampleJob.train`, `CompressStats.*`, direct `OneSlot.put` from a non-owner, `BlockingList.Inner` access from a non-owner each throw `OwnershipViolationException` under the agent; a control run without the agent shows the same code does not throw (proves the agent is what catches it).
- **`SlotHub` contract:** the function runs on the owner thread (assert inside the lambda); the `ShardContext` services are the owner's; exceptions surface in the returned future and in the command's error reply; `post` failures are logged and counted; `invokeAll` fails fast and cancels nothing that was already queued (documented).
- **ArchUnit rule:** a deliberately capturing lambda in a fixture class is rejected; the migrated command groups pass.
- **Topology:** `checkClusterSlot` latency is unaffected by a slowed persistence executor (fail if p99 grows); a reader never observes a partially applied mutation (iteration during 1 000 concurrent `apply` calls); stale publication ordering by epoch.
- **Attribution:** pipelined `MSET` across two slots followed by `WAIT 1 0` waits for both slots' replicas; a `WAIT` with no prior writes returns immediately; the table is cleared after `WAIT`.
- **Regression:** ~~the 16-suite enumerated set used by Bug 96 plus `ClusterxCommandTest`, `ManageCommandTest`, `WGroupTest`, `SocketInspectorTest`, `LocalPersistTest`, run under the multi-worker harness~~; `scripts/test_field_access_check.sh --include-methods` → 0 issues. **[Rev 3 — D1 ruling]** Phase 1: the harness spec (`OwnershipViolationTest`, one method per historical bug class) plus the existing suites unchanged, enumerated in docs/plans/2026-12-03-thread-ownership-phase1-plan.md Task 11. Running the existing cross-slot suites on ≥2 bound workers is a Phase 2 exit criterion, per migrated command group (see the phase table).

## Phased delivery

| Phase | Scope | Closes | Exit criterion |
|---|---|---|---|
| 1 — Enforcement + point fixes **[Rev 1: row superseded — see Revision 1 item 11]** | `ShardOwner` (introduced, used by `OneSlot`/`IndexHandler`/`BlockingList` only), `ConfinementAgent`, `MultiWorkerTestHarness`; Bug 97.1/97.5/97.6/97.7 as separate TDD commits | Bug 97 point findings; Gap 6 | ~~Every existing multi-worker-reachable bug class throws under the agent; zero production-path behaviour change~~ |
| 2 — Message-only hand-off | `SlotHub`, `ShardContext`, `ShardStorage`; migrate the 87 hand-off sites per command group; ArchUnit rule; deprecate then delete the old helpers | Gaps 2 and 1 (services) | No `asyncCall/asyncRun/asyncExecute/doSthInSlots` left in `src/` or `dyn/`; ArchUnit rule green |
| 3 — Control plane + attribution | `TopologyService`, `RuntimeFlags`, `WriteAttribution`, per-slot `WAIT` | Gaps 3 and 4 (Bug 97.2/97.3/97.4 structurally) | No lock on `checkClusterSlot`; `WAIT` multi-slot test green; `Debug`/type-limit statics removed |
| 4 — Evaluation only | Spike: per-slot single-carrier virtual-thread scheduler (requires the custom scheduler API; not in JDK 21 GA) vs. status quo; write-up with numbers | Gap 5 (decision) | A decision doc, not code **[Rev 4 — closed by human ruling 2026-12-22: the promise-based model stays, no spike]** |

Each phase gets its own task-level plan doc (`templates/plan.md`) after this design is approved; Phase 2
is split into one plan per command-group batch so each plan stays reviewable.

## Risks / Validation

- **ArchUnit lambda coverage is unproven on this codebase.** Task 1 of Phase 2 is a spike; if ArchUnit does not see instance-member references inside lambdas, fall back to a source-level check beside `scripts/test_field_access_check.sh`. Validation: the rule must reject a deliberately capturing fixture.
- **Confinement agent false positives** on classes that are legitimately shared (static utilities, `DictMap`). Mitigation: explicit denylist; the agent runs only on the test JVM; a failing denylist entry is a review finding, not a silent pass.
- **Migration size (87 hand-off sites, 26 command groups).** Mitigation: old helpers delegate to `SlotHub` first, so behaviour is identical before any call site moves; one commit per group; the Bug 96 sixteen-suite regression set runs after each commit.
- **Owner-check cost.** One `threadId()` read plus compare per entry point (no allocation, no lock). Validate with `./gradlew jmh -Pjmh.includes="*"` on the SET/GET/MSET benchmarks before and after Phase 2; budget ≤ 1 % p50 regression.
- **Attribution allocation.** One record per write plus a small list per request; `GET`/`SET` shortcuts stay allocation-free by reusing a per-request mutable holder. Validate with JMH and `-Xmx` sanity runs as in `doc/rewrite_velo_2_0_discussion.md` §benchmarks.
- **Topology writer becomes a new single point of serialization.** It only serves control-plane mutations (low rate); data-path reads never touch it. Validation: 1 000 concurrent `apply` + 16 reader threads under `jcstress`-style loop produce no exception and a monotonic epoch.
- **`WAIT` semantic change** could surprise clients relying on the single-slot approximation; document in `doc/design/11_multithreading_design.md` and the Redis differential log per AGENTS.md.

## Open design decisions for the reviewer

Not open (already decided, see the "Do not change" boundary): keeping the net/slot worker split.

1. **Control-plane writer placement.** Recommended: a dedicated single-thread `topology-writer` (not slot worker 0, not the primary reactor) so control-plane I/O never shares a thread with slot 0's data path or with `RefreshLoader`. Alternative: reuse the primary eventloop (`MultiWorkerServer.java:1157`) — fewer threads, but `saveMeta`'s file write would stall Groovy refresh and bootstrap coordination.
2. **`ShardContext` breadth.** Recommended: bundle exactly the services that are worker-owned today (`SnowFlake`, `CompressStats`, `TrainSampleJob`, `sampleToTrainList`) plus `OneSlot` and `ShardOwner`. Alternative: pass only `ShardOwner` and let code reach services through it — fewer fields, but every helper grows a lookup.
3. **Fire-and-forget.** Recommended: keep one `SlotHub.post` with mandatory `what` label, failure logging and a metric. Alternative: remove fire-and-forget entirely — safer, but `MyRDBVisitorEventListener`/`removeDelay` paths then need explicit joins.
4. **Phase 4 scheduling.** Recommended: evaluation only until the project's JDK baseline offers a per-scheduler virtual-thread API; re-evaluate when moving past JDK 21.
5. **Enforcement scope of the agent.** Recommended: instrument all `@ThreadNeedLocal` classes plus the services listed above, with a denylist; alternatively start with `SnowFlake`/`TrainSampleJob`/`CompressStats`/`BlockingList.Inner` only and widen per phase.


---

## Review Notes (Gemini Neon)

Reviewer: Gemini Neon
Date: 2026-12-03
Reviewed commit: `70ea8b35` (code at `3b3f7466`)
Verdict: **Needs revision before approval**

The overall direction is right — unifying owner checks, passing worker-local services explicitly via `ShardContext`, removing the `MultiShard` monitor from the request hot path, and fixing cross-slot `WAIT` attribution all target real structural gaps. However, verifying the design against the current codebase turned up **five blocking technical flaws**, several API/scope mismatches, and drift against the already-completed Bug 97 Stage-2 verdicts.

### Blocking Issues (must resolve before creating phase plans)

#### 1. `SlotHub.invoke` returning raw `CompletableFuture` breaks caller-reactor confinement (re-introduces Bug 52.2)
- **Plan:** `ShardOwner.submit` and `SlotHub.invoke`/`invokeAll` return `CompletableFuture` (`L117-L129`), and the data flow assumes `allOf(f).whenComplete` runs back on `slot-worker-i` (`L208-L210`).
- **Reality:** `CompletableFuture.allOf(f).whenComplete(...)` executes on **whichever thread completes the last future** (`slot-worker-j`), *not* `slot-worker-i`. Today, `OneSlot.java:683-689` specifically wraps `slotWorkerEventloop.submit(...)` in `Promise.ofFuture(...)` so continuations bounce back to the caller's ActiveJ `Reactor`. Returning raw `CompletableFuture` will run continuations (blocking waiter registration, `reactor.delay`, destination writes in `SDIFFSTORE`/`SMOVE`/`RENAME`, non-thread-safe result accumulation) on the wrong worker thread.
- **Fix:** Have `SlotHub.invoke` / `invokeAll` return ActiveJ `Promise<T>` (using `Promise.ofFuture` when on a reactor, matching `OneSlot.asyncCall`/`asyncRun`), and only provide a `CompletableFuture`-returning variant (e.g., `invokeFuture`) for non-reactor callers like `topology-writer` and tests.

#### 2. Pipelined `MSET; WAIT` races with net-worker `WriteAttribution`, plus single-worker & multi-slot `WAIT` gaps
- **Pipeline race:** In `MultiWorkerServer.java:751-795`, `handlePipeline` only inserts barriers for `isConnectionStateCommand` (`AUTH`, `HELLO`, `READONLY`, `READWRITE`) — **`WAIT` is not a barrier**. For pipelined `MSET k1 v1 k2 v2; WAIT 1 1000`, `WAIT` is dispatched *before* `MSET` finishes and returns its `WriteAttribution` to the net worker, so the `WriteTable` snapshot attached to `WAIT` misses `MSET`'s writes completely.
- **Completion order != pipeline order:** `getByteBufPromiseByOtherEventloop` (`MultiWorkerServer.java:699-714`) fires `.map(...)` in completion order, not pipeline order. Recording must use `Math.max` per slot, and `"wait"` must become a pipeline barrier so prior writes settle before `WAIT` snapshots and clears the table.
- **Missing single-worker path:** `isReuseNetWorkerEventloop` (`MultiWorkerServer.java:611-633`) handles sync replies inline without calling `getByteBufPromiseByOtherEventloop` or `transferAsyncReply`. If attribution is only applied in those two methods (`L181`), `WAIT` breaks in default `slotWorkers=1, netWorkers=1` mode.
- **Singleton `Reply` contradiction:** `CommandResult.java:7` is `sealed interface CommandResult permits Reply, AsyncReply`, and `OKReply.INSTANCE` / `IntegerReply.REPLY_1` are shared static singletons — you cannot attach an attribution list to `Reply` without allocating a wrapper per `SET`, contradicting `L252`. **Better:** store a primitive `(short writeSlot, long writeLsn)` plus nullable `List<WriteAttribution> extraWrites` on `Request` (which already transfers slot-worker -> net-worker across the `submit` happens-before edge) — zero allocation for single-slot writes, no `CommandResult`/`AsyncReply` churn. Also drop `lastSetSeq` / `long[] lastSeqBySlot` (confirmed dead state in Bug 97.4).
- **Multi-slot `WAIT` count semantics undefined:** If slot 0 is caught up on replica `{A}` and slot 1 on replica `{B}`, `min(countPerSlot)` returns `1` even though *zero* replicas have both writes. Specify whether `WAIT` computes the **intersection** of distinct replica identities at-or-above each slot's target LSN (which requires returning replica IDs/endpoints from `DownstreamRegistry`, not just `int` counts).

#### 3. `ConfinementAgent` as specified cannot work against Velo's codebase
- **`@ThreadNeedLocal` is `@Retention(RetentionPolicy.SOURCE)`** (`ThreadNeedLocal.java:11-16`) — it does not exist in bytecode at test runtime.
- **14 of 18 `@ThreadNeedLocal` usages are on fields**, not classes (`SocketInspector`, `MultiWorkerServer`, `Dict`, `BlockingList`/`BlockingZSet` arrays). Only 4 classes carry it (`BaseCommand`, `RequestHandler`, `BlockingList.Inner`, `BlockingZSet.Inner`).
- **"Owner thread recorded at construction" (`L185`) fails on startup:** `RequestHandler`, `SnowFlake`, `CompressStats`, `TrainSampleJob`, `BlockingList.Inner`, and `OneSlot` are all constructed on the startup/DI thread *before* slot worker threads exist (`MultiWorkerServer.java:999-1143`). Ownership must come from the explicit `ShardOwner` bound at worker startup, not the constructor thread.
- **Legitimate cross-thread callers on `RequestHandler` and `BaseCommand`:** All net workers call `requestHandlerArray[0].parseSlots(request)` -> `commandGroups[26]` (`MultiWorkerServer.java:771`), shutdown calls `RequestHandler.stop()`, and Prometheus scrapes `CompressStats` (`CompressStats.java:65`) and `RequestHandler` metrics from its HTTP thread. Also, during Phase 1 (before Phase 2 migrates the 87 hand-off sites), per-request `BaseCommand` instances are still invoked from foreign slot workers.
- **`CompressStats` has no mutating methods:** All 7 counters are `public long` fields (`CompressStats.java:26-56`) mutated directly (`activeCompressStats.rawCount++`). Neither `owner.check()` on public methods (`L163`) nor method instrumentation (`L185`) catches a single `CompressStats` race unless the fields are encapsulated behind methods first.
- **Tooling cost vs. value:** ByteBuddy is not in `build.gradle`, and `forkEvery = 1` (`build.gradle:168`) spawns a fresh JVM per test class, so a `-javaagent` adds boot/instrumentation overhead to every spec. Since explicit `owner.check()` is already being added on `OneSlot`, `SnowFlake`, `TrainSampleJob`, encapsulated `CompressStats`, and `BlockingList`/`BlockingZSet.Inner`, clarify what concrete class of bugs the agent catches beyond explicit `ShardOwner.check()`.

#### 4. `TopologyService` publish-before-persist breaks durability/rollback and monotonic epochs
- **Plan:** `snapshot.set(next)` runs *before* writing `nodes.json` (`L93`, `L215`).
- **Problem:** Today `MultiShard.java:105-123` and `193-239` explicitly roll back memory if `saveMeta()` throws `IOException`. Publishing before persisting either leaves memory diverged from disk on I/O failure or forces rolling back `snapshot` after readers already observed `epoch+1` — violating the monotonic-epoch invariant (`L230`, `L253`).
- **Fix:** Persist **first** on `topology-writer`, then `snapshot.set(next)` on success, then fan out `SlotHub.invokeAll`. Because `topology-writer` is already off every event loop, persisting before publishing still adds **zero** blocking to net workers while preserving rollback safety and strict epoch monotonicity.
- **Additional topology gaps to specify:**
  - `ClusterxCommand` callers must return `AsyncReply` chained on `TopologyService.apply(...)` (never `.join()` on a slot worker) and chain `RoleController.promoteToMaster`/`demoteToSlave` after `apply` succeeds.
  - Separate persistent mutations from transient migration flags (`importMigratingSlot`/`exportMigratingSlot` in `ManageCommand.groovy:610-613, 695`, which currently do not write `nodes.json`).
  - Cover the second off-owner slot re-init call site missed in Bug 97 round 1: `ensureLocalShardSlotsInitialized` at `ClusterxCommand.groovy:1275-1285`.
  - Replace `Map<Integer, ShardView>` (`L143`) with `ShardView[16384]` to avoid `int` boxing on every `checkClusterSlot` call, and explicitly shut down the `topology-writer` executor in `onStop()`/`resetForTest()`.

#### 5. `StaticGlobalV.getSlot/NetThreadLocalIndexByCurrentThread` cannot be replaced by `ShardOwner.workerId` as written
- `Dict.java:238-324` is invoked deep inside `CompressedValue` and `RedisList`/`RedisZSet`/`RedisHashKeys`/`RedisHH` encode/decode paths that do not receive a `ShardOwner` or `ShardContext`. Replacing the lookup cleanly requires a `ThreadLocal<ShardOwner>` (`ShardOwner.current()`) set once per slot-worker thread at startup (which is also O(1) vs. the current linear scan).
- `SocketInspector.java:923-980` calls `getNetThreadLocalIndexByCurrentThread()` on **net-worker threads**, which do not have a `ShardOwner`. Either keep a `NetWorkerOwner` / unified `WorkerOwner` thread-local or leave net-worker index lookup out of `ShardOwner`'s scope.

### Important API, Scope & Accuracy Gaps

- **`SlotHub.invokeAll` cannot replace `LocalPersist.doSthInSlots`:** `doSthInSlots` aggregates a per-slot return value `R` (`DBSIZE`, `RANDOMKEY`, `InfoCommand`, `ClusterxCommand`), whereas `SlotHub.invokeAll` (`L127`) takes `Consumer<ShardContext>` and returns `Void`. Add `<T> Promise<List<T>> invokeAll(Collection<Short> slots, ShardFn<T> fn)` and define behavior for uninitialized slots and `eventloop == null` unit-test mode.
- **`ShardStorage` & `ShardContext` sketch inconsistencies:**
  - `WriteAttribution` is a `record` (`L144`) yet passed as a mutable `out` parameter in `ShardStorage.set` (`L132`).
  - For cross-slot fan-out, foreign `SlotHub.invoke` calls must **return** their attributions rather than appending to a shared `ArrayList<WriteAttribution>` (`L180` phrasing risks introducing a concurrent `ArrayList` write).
  - `ShardContext` (`L120`) omits `trainSampleListMaxSize`, and `ShardStorage` needs to account for `byPassGetSet` (tests), `bigStringNoMemoryCopy`, and `ignoreReadonly`.
- **"Single-writer socket state" is overstated:** Slot workers still write `VeloUserDataInSocket` in `AUTH` (`RequestHandler.java:417,528,548`), `HELLO` (`HGroup.java:652-690`), `READONLY`/`READWRITE` (`RGroup.java:220,229`), `CLIENT *` (`CGroup.java:166-259,552`), `SCAN` (`SGroup.java:576,625`), and `XGroup`. Only the `WAIT` write-tracking state becomes net-worker single-writer; the rest of `VeloUserDataInSocket` must remain `volatile`. Also note existing reflection tests (`DownstreamRegistryTest.groovy:1098-1100`, `VeloUserDataInSocketTest.groovy:105-107`) that check `lastSetLsn`/`lastSetSlot`/`lastSetSeq`.
- **ArchUnit + Groovy closures:** ArchUnit is not in `build.gradle`, and Groovy closures in `dyn/src/` (`ClusterxCommand`, `ManageCommand`, `InfoCommand` — 10 sites) always capture `this` via `Closure.owner`/`delegate` at bytecode level. Rather than a speculative ArchUnit spike, a small ASM bytecode test (checking `LambdaMetafactory` captured args on Java `SlotHub` call sites) plus a static-helper or AST check for Groovy is much more reliable.
- **Stale / inaccurate Bug 97 citations:**
  - `L196` says *"after the Bug 97 stage-2 verdicts land"*, but Stage-2 verdicts are already in `doc/bug_reviews/bug_97_cross_thread_data_race_review_round_1.md:556-1001`.
  - **Bug 97.6 (`L46`, `L176`, `L240`):** All 5 type-limit statics (`RedisZSet.java:26,36`, `RedisHashKeys.java:26,36`, `RedisList.java:23`) are **already `volatile`**. Only `Debug.java:31-43`'s 3 booleans are plain fields. Drop `RuntimeFlags` — making those 3 `Debug` flags `volatile` completely solves Bug 97.6 without unnecessary indirection.
  - **Bug 97.1 (`L35`):** `load-rdb` does not abort (the library swallows the exception in `AbstractReplicator.submitEvent`); it silently drops the list key (and also drops TTL and truncates >10k lists). Also reconsider whether `load-rdb` should use fire-and-forget `SlotHub.post` vs. bounded-concurrency futures so `load-rdb` doesn't reply before writes complete or swallow `ReadonlyException`.
  - **Phase 1 table (`L238`):** Contradicts itself by bundling Bug 97.1/97.5/97.6/97.7 fixes while claiming *"zero production-path behaviour change"*; includes `@BetaExtend` example class `IndexHandler.java:16` while omitting `BlockingZSet`.

### Input on the 5 Open Design Decisions

1. **Control-plane writer placement:** **Agree** with dedicated single-thread `topology-writer` (daemon thread, explicitly shut down on `onStop`/`resetForTest`), **with persist-before-publish**.
2. **`ShardContext` breadth:** **Agree** with bundling the worker-owned services directly (include `trainSampleListMaxSize`; consider changing `sampleToTrainList` from `CopyOnWriteArrayList` to plain `ArrayList` once confined).
3. **Fire-and-forget (`SlotHub.post`):** **Keep only for truly fire-and-forget cleanup** (e.g., disconnect/expiry notifications) with mandatory `what` + metric/log; **do not** use it for client-visible write commands like `load-rdb` or `MGroup` writes where errors (`ReadonlyException`) and completion order matter.
4. **Phase 4 scheduling:** **Agree** — evaluation/decision doc only on JDK 21.
5. **Enforcement scope of the agent:** **Do not** instrument all `@ThreadNeedLocal` classes blindly (see Blocking Issue #3). Start with explicit `ShardOwner.check()` on `OneSlot`, `SnowFlake`, `TrainSampleJob`, encapsulated `CompressStats`, and `BlockingList`/`BlockingZSet.Inner` under `MultiWorkerTestHarness`; only add a ByteBuddy agent if a concrete unguarded gap remains after Phase 2.

---

## Revision 1 — Response to Review Notes (Gemini Neon)

Author: AI agent 1
Date: 2026-12-03
Responds to: "Review Notes (Gemini Neon)" above. Every claim was re-verified against the code at `3b3f7466` before responding; verification results are stated per item. Inline `**[Rev 1 …]**` markers in the original text point here; original wording is kept (struck through where wrong).

### 1. Blocking 1 — raw `CompletableFuture` breaks caller-reactor confinement — **Accept**
Verified: `OneSlot.java:683-689` wraps `eventloop.submit(...)` in `Promise.ofFuture(...)` so that completion bounces back to the caller's reactor; a raw `CompletableFuture.allOf(...).whenComplete(...)` runs on whichever thread completes the last future.
Change: `SlotHub.invoke`/`invokeAll` return ActiveJ `Promise<T>`. Implementation keeps the three-way shape of `OneSlot.asyncCall` (`:733-756`): inline when already on the owner thread, `Promise.ofFuture(eventloop.submit(task))` when on a reactor, a `SettablePromise` completed on the target loop otherwise. `invokeFuture(...)` (returning `CompletableFuture`) exists only for callers that are not on a reactor: `topology-writer` and tests. Data flow corrected: the gathering `whenComplete` runs on the calling slot worker.

### 2. Blocking 2 — `WAIT` / `WriteAttribution` — **Accept** (all five sub-points)
- **2a `WAIT` is not a barrier.** Verified: `isConnectionStateCommand` (`MultiWorkerServer.java:751-756`) lists only `auth/hello/readonly/readwrite`; the non-barrier branch dispatches every request concurrently (`:786-792`). Change: `wait` joins the barrier set, so the write table is snapshotted after the preceding pipelined writes settled. This also fixes today's behaviour, where a pipelined `MSET; WAIT` can already read a stale `lastSetLsn`.
- **2b Completion order ≠ pipeline order.** Verified: `.map(...)` in `getByteBufPromiseByOtherEventloop` (`:699-714`) fires in completion order. Change: the net worker records `max(recorded, incoming)` per slot.
- **2c Single-worker path.** Verified: `isReuseNetWorkerEventloop` (`:611-633`) never goes through `getByteBufPromiseByOtherEventloop`/`transferAsyncReply`. Change: attribution is applied in one place — the `handleRequest` wrapper — on both paths.
- **2d Sealed `CommandResult` / singleton replies.** Verified: `CommandResult.java:7` is `sealed … permits Reply, AsyncReply`. Adopted the reviewer's shape: `Request` (`io.velo.decode.Request`, already handed slot→net across the `submit` happens-before edge) carries primitive `writeSlot`/`writeLsn` plus nullable `List<WriteAttribution> extraWrites`; single-slot `SET` stays allocation-free; `CommandResult`/`AsyncReply` are untouched. `lastSetSeq` has no production reader (Stage 2, 97.4) and is removed together with `SocketInspector.updateLastSetSeq`; the two reflection tests the reviewer names are updated in the same task.
- **2e Multi-slot count semantics.** Defined: the reply is the number of **distinct replicas** (identified by announce endpoint, the same identity `WGroup.countDistinctReplicas` uses at `:189-205`) that are at-or-above the target LSN in **every** slot of the table — i.e. the size of the intersection. `DownstreamRegistry` gains `replicasAtOrAbove(long lsn) -> Set<Endpoint>`; the waiter is re-evaluated on every ack and completes when the intersection size reaches `numreplicas`, or on timeout with the current size.
- **2f "Single-writer socket state" overstated.** Verified slot-worker writers: `AUTH` (`RequestHandler.java:417, 528, 548`), `HELLO` (`HGroup`, four `SocketInspector.set*` sites), `READONLY`/`READWRITE` (`RGroup`, two sites), plus `CLIENT *`/`SCAN` (`CGroup`, `SGroup`) and `X-REPL`. Only the `WAIT` write table becomes net-worker-owned; every other `VeloUserDataInSocket` field keeps `volatile`. Title, "Chosen Approach" wording and the affected-path section are reworded to "net-worker-owned WAIT write table".

### 3. Blocking 3 — `ConfinementAgent` cannot work as specified — **Accept**
Verified: `@ThreadNeedLocal` is `@Retention(SOURCE)` (`ThreadNeedLocal.java:11`); 14 of its 18 usages are on fields; `CompressStats` exposes seven `public long` fields mutated directly (`CompressStats.java:26-56`, `BaseCommand.java:1351`); neither ByteBuddy nor ArchUnit is in `build.gradle`; `forkEvery = 1` (`build.gradle:168`); `IndexHandler` is the `@BetaExtend` example (`IndexHandler.java:15-16`).
Change — the agent is withdrawn; Phase 1 becomes:
- `ShardOwner` whose owner thread is bound by a task posted to the worker event loop at startup (replacing the `slotWorkerThreadIds` capture at `MultiWorkerServer.java:1080-1083`), never by a constructor-time `Thread.currentThread()`.
- `ShardOwner.current()` — a `ThreadLocal<ShardOwner>` set in that same task — for deep call paths that carry no context parameter (see item 5).
- Explicit `check()` at `SnowFlake.nextId()`/`getLastNextId()`, `TrainSampleJob.train()`/`resetSampleToTrainList()`, every method of `BlockingList.Inner` and `BlockingZSet.Inner`, and — after encapsulation — `CompressStats` (fields private; `incRaw()`, `addTotalInput(n)`, … carry the check; the Prometheus raw getters keep reading racy values exactly as today). `IndexHandler` leaves the scope.
- `MultiWorkerTestHarness`: 2–4 real worker event loops with bound `RequestHandler`/`OneSlot`, running ~~the cross-slot command suites~~ a cross-slot smoke command set and one spec per historical bug class so the explicit checks are reachable from tests; the existing suites are converted per command group in Phase 2 **[Rev 3 — D1 ruling]**.
What this catches relative to the agent: the same entry points, and no less — the checks sit on every mutating entry of the worker-owned services; checking `SnowFlake.nextId()` also covers the off-thread id-generator mutation Stage 2 found in 97.1, which happens *before* the `OneSlot.put` guard. A bytecode agent is reconsidered only if Phase 2 leaves a concrete field-level gap (the reviewer's decision-5 position, adopted).

### 4. Blocking 4 — publish-before-persist — **Accept**
Verified: `MultiShard.reset` (`:105-123`) and `refreshAllShards` (`:193-211`) restore the previous `shards` and epochs when `saveMeta()` throws.
Change: `TopologyService.apply` = build → **persist on `topology-writer`** → `snapshot.set(next)` → fan out through `SlotHub` **[Rev 2: via `invokeAllFuture` — the writer thread is not on a reactor]**. An `IOException` means no publication and a failed future, which keeps today's rollback semantics and strict epoch monotonicity while still blocking no event loop. Also adopted: `ClusterxCommand` callers return an `AsyncReply` chained on `apply(...)` (no `join()` on a slot worker) and chain `RoleController` transitions after `apply` succeeds; the transient migration flags (`importMigratingSlot`/`exportMigratingSlot`, set without `saveMeta` at `ManageCommand.groovy:610-613, 695`) move to an in-memory `MigrationState` owned by the same writer thread and are never persisted; the second off-owner re-init site `ensureLocalShardSlotsInitialized` (`ClusterxCommand.groovy:1275-1285`, verified) joins the scope; `TopologySnapshot` indexes with `ShardView[MultiShard.TO_CLIENT_SLOT_NUMBER]`; the writer executor is a daemon and is shut down in `onStop()`/`resetForTest()`.

### 5. Blocking 5 — thread-index lookup cannot move to `ShardOwner.workerId` as written — **Accept**
Verified: `Dict.java:238-324` computes its context index from `STATIC_GLOBAL_V` deep inside type encode/decode with no context parameter; `SocketInspector.java:923-980` uses the net-worker index on threads that have no `ShardOwner`.
Change: (a) `ShardOwner.current()` (item 3) replaces `getSlotThreadLocalIndexByCurrentThread()` for slot workers — O(1) and ownership-aware; (b) `getNetThreadLocalIndexByCurrentThread()` stays as is: it only selects a metrics-counter array slot on net workers, is not an ownership question, and is explicitly out of `ShardOwner`'s scope.

### 6. `invokeAll` must aggregate — **Accept**
Verified: `doSthInSlots` returns per-slot values (`LocalPersist.java:288-314`; `DBSIZE` `DGroup.java:354`, `RANDOMKEY` `RGroup.java:302`, `InfoCommand.keyspace` `:371`). Signature becomes `<T> Promise<List<T>> invokeAll(Collection<Short> slots, ShardFn<T> fn)`. Uninitialized slots are skipped (as `initializedOneSlots()` does today); a slot whose `eventloop == null` (unit-test mode) runs inline; the result preserves input order.

### 7. Sketch inconsistencies — **Accept**
`WriteAttribution` stays an immutable record and is **returned** by `ShardStorage.set/remove` (`null` when `byPassGetSet` suppressed the write). A cross-slot fan-out returns its list from each `invoke` and the origin worker merges the lists into `Request.extraWrites`; no collection is written from two workers. `ShardContext` gains `trainSampleListMaxSize`. `ShardStorage` takes `byPassGetSet` (tests), `bigStringNoMemoryCopy` and `ignoreReadonly` as explicit parameters instead of reading `BaseCommand` fields.

### 8. ArchUnit + Groovy closures — **Accept with modification**
Agreed that ArchUnit on bytecode is the wrong tool for Groovy closures (they always carry `owner`/`delegate`). The design now separates two mechanisms:
- **Primary (structural):** after Phase 2, `BaseCommand`/`RequestHandler` no longer hold the worker-owned services as fields, so there is nothing dangerous left to capture — the Seastar property, not a lint.
- **Secondary (defence in depth):** Java call sites — a class-file check (ASM, which should be available transitively through Groovy; to be confirmed in the task) that flags `invokedynamic` sites targeting `SlotHub` whose lambda or method reference is instance-capturing (first parameter of the implementation method is the enclosing class). Groovy call sites — an AST check (`AstBuilder`) for closures passed to `SlotHub` that reference members of the enclosing class. Both must reject a deliberately capturing fixture before any call site migrates.

### 9. Stale / inaccurate Bug 97 citations — **Accept** (all four)
- Stage-2 verdicts have landed (5 confirmed, 2 refined); the compatibility sentence is marked and Phase 1 starts from those verdicts.
- **Bug 97.6:** the five type-limit statics are `volatile` (verified `RedisZSet.java:26,36`, `RedisHashKeys.java:26,36`, `RedisList.java:23`). My root-cause sentence was wrong — I read the `DynConfig` assignments, not the declarations. `RuntimeFlags` is dropped; the fix is `volatile` on `Debug.java:31, 37, 43`.
- **Bug 97.1:** corrected in place with strikethrough. The swallow is `AbstractReplicator.submitEvent`'s `catch (Throwable)` (`AbstractReplicator.java:188-198`, verified from the 3.10.0 sources), not the `ValueIterableEventListener` `try`; the consequence is a silently missing list key, plus — per Stage 2 — an off-thread `SnowFlake.nextId()` before the guard, a dropped list TTL and the >10 000-element truncation. `load-rdb` will use bounded-concurrency `SlotHub.invoke` futures and reply after all writes complete; never `post`.
- **Phase 1 row:** the "zero production-path behaviour change" claim is struck (the row bundles bug fixes); `IndexHandler` removed; `BlockingZSet` added.

### 10. Revised sketch (supersedes the sketch in "Interface sketches")
```java
public final class ShardOwner {
    private static final ThreadLocal<ShardOwner> CURRENT = new ThreadLocal<>();
    private final int workerId;
    private final Eventloop eventloop;
    private volatile long ownerThreadId = -1;
    static void bindOnWorkerThread(ShardOwner owner) {   // [Rev 2] bound synchronously at startup, never fire-and-forget — see Revision 2 item 3
        owner.ownerThreadId = Thread.currentThread().threadId();
        CURRENT.set(owner);
    }
    public static @Nullable ShardOwner current() { return CURRENT.get(); }   // deep call paths (Dict ctx index)
    public boolean isOwnerThread();
    public void check(String what);                    // throws OwnershipViolationException
    public <T> Promise<T> submit(Callable<T> task);          // inline on owner, else Promise.ofFuture(eventloop.submit(task))
    public <T> CompletableFuture<T> submitFuture(Callable<T> task);   // non-reactor callers only
}

public interface ShardFn<T> { T apply(ShardContext ctx) throws Exception; }

public record ShardContext(OneSlot slot, ShardOwner owner, SnowFlake snowFlake, CompressStats compressStats,
                           TrainSampleJob trainSampleJob, List<TrainSampleJob.TrainSampleKV> sampleToTrainList,
                           int trainSampleListMaxSize) {}

public final class SlotHub {
    static <T> Promise<T> invoke(short slot, ShardFn<T> fn);                        // completion on the caller's reactor
    static <T> Promise<List<T>> invokeAll(Collection<Short> slots, ShardFn<T> fn);   // replaces doSthInSlots
    static void post(short slot, Consumer<ShardContext> fn, String what);           // cleanup only; logs + counts failures
    static <T> CompletableFuture<T> invokeFuture(short slot, ShardFn<T> fn);        // topology-writer / tests
    static <T> CompletableFuture<List<T>> invokeAllFuture(Collection<Short> slots, ShardFn<T> fn);   // [Rev 2] topology-writer fan-out (allOf)
}

public final class ShardStorage {                     // every method starts with ctx.owner().check(...)
    static long set(ShardContext ctx, byte[] value, SlotWithKeyHash s, int spType, long expireAt,   // [Rev 2] returns the binlog LSN, 0L = no write
                                          @Nullable BigStringNoMemoryCopy big, boolean ignoreReadonly, @Nullable ByPassGetSet bypass);
    static long remove(ShardContext ctx, SlotWithKeyHash s, boolean ignoreReadonly, @Nullable ByPassGetSet bypass);   // [Rev 2] returns the binlog LSN, 0L = no write
    static byte[] get(ShardContext ctx, SlotWithKeyHash s, @Nullable ByPassGetSet bypass);
}

// io.velo.decode.Request gains (read by the net worker after the reply promise completes):
//   short writeSlot; long writeLsn;                         — single-slot write, zero allocation
//   @Nullable List<WriteAttribution> extraWrites;           — cross-slot fan-out, merged by the origin worker
//   @Nullable long[] lastLsnBySlotSnapshot;                 — set by the net worker for WAIT only
public record WriteAttribution(short slot, long lsn) {}   // [Rev 2] seq dropped — lastSetSeq is removed (Revision 1 item 2d)

public final class TopologyService {
    public TopologySnapshot current();                                                 // lock-free read for net workers
    public CompletableFuture<TopologySnapshot> apply(UnaryOperator<TopologyBuilder> m); // persist -> publish -> fan out
    public CompletableFuture<TopologySnapshot> updateMigration(UnaryOperator<MigrationState> m);   // [Rev 2] transient: publish only, no nodes.json write
}
public record TopologySnapshot(long epoch, List<ShardView> shards,
                               ShardView[] slotToShard /* indexed by to-client slot */, MigrationState migration) {}
```

### 11. Revised phase table (supersedes "Phased delivery")
| Phase | Scope | Closes | Exit criterion |
|---|---|---|---|
| 1 — `ShardOwner` + harness + Bug 97 point fixes | `ShardOwner` (bound on worker threads, `current()`), explicit `check()` on `SnowFlake`/`TrainSampleJob`/encapsulated `CompressStats`/`BlockingList.Inner`/`BlockingZSet.Inner`; `MultiWorkerTestHarness`; Bug 97.1/97.5/97.6/97.7 as separate TDD commits from the Stage-2 verdicts | ~~Bug 97.1, 97.5, 97.6, 97.7; Gap 6~~ Gap 6, structural half (explicit checks + harness that makes a foreign-thread access reachable and assertable); Bug 97.1/97.5/97.6/97.7 landed from the bug-review fix stage, not from this plan **[Rev 3 — D1 ruling, explicit extra beyond item (a)]** | ~~Harness runs the cross-slot suites on 2–4 workers~~ MultiWorkerTestHarness binds real worker event loops with bound RequestHandler/OneSlot/ShardOwner; every historical bug class throws OwnershipViolationException in a harness test; a cross-slot smoke command set runs on 2–4 workers **[Rev 3 — D1 ruling]** |
| 2 — Message-only hand-off | `SlotHub` (Promise-confined), `ShardContext`, `ShardStorage`; migrate the 87 hand-off sites per command group; capture checks (ASM for Java, AST for Groovy); deprecate then delete the old helpers; remove the worker-owned service fields from `BaseCommand`/`RequestHandler` | Gaps 1 and 2 | No `asyncCall/asyncRun/asyncExecute/doSthInSlots` left in `src/` or `dyn/`; capture checks reject the fixture and pass on migrated groups; each migrated command group's existing suites run on >=2 bound workers through MultiWorkerTestHarness **[Rev 3 — D1 ruling]** |
| 3 — Control plane + `WAIT` table | `TopologyService` (persist-before-publish), `MigrationState`, `WriteAttribution` on `Request`, `wait` pipeline barrier, per-slot `WAIT` with replica intersection, removal of `lastSetSeq/lastSetLsn/lastSetSlot` | Gaps 3 and 4 (Bug 97.2/97.3/97.4 structurally) | No monitor on `checkClusterSlot`; multi-slot `WAIT` test green; old socket write fields removed |
| 4 — Evaluation only | Per-slot single-carrier virtual-thread scheduler spike / decision doc | Gap 5 (decision) | A decision doc, not code **[Rev 4 — closed by human ruling 2026-12-22: the promise-based model stays, no spike]** |

### 12. Open design decisions after this revision
The reviewer's positions 1–5 are adopted: dedicated daemon `topology-writer` with persist-before-publish; bundled `ShardContext` including `trainSampleListMaxSize`; `post` only for cleanup, never for client-visible writes; Phase 4 evaluation only; no agent in Phase 1. One modification: `sampleToTrainList` stays a `CopyOnWriteArrayList`, because the Prometheus raw getter reads `.size()` off-thread (`RequestHandler.java:685`); a plain `ArrayList` requires that getter to become owner-confined first and is out of scope.

No decision needs the human at this point; what remains is the reviewer's re-review of items 1–12.

---

## Revision 2 — Re-review Corrections (folded in)

Author: AI agent 1
Date: 2026-12-03
Responds to: re-review verdict *"Approved (with 4 small spec corrections to fold in before Phase 1–3 plans)"*. All four accepted; each was checked against the code before being folded in. Inline `// [Rev 2 …]` / `[Rev 2: …]` markers in the Revision 1 sketch and in the data flow carry the change.

### 1. `SlotHub.invokeAllFuture` for the off-reactor `topology-writer` — Accept
The Revision 1 data flow let `topology-writer` fan out through the Promise-returning `invokeAll`, but the writer is a plain executor thread and ActiveJ `SettablePromise`s completed concurrently from several slot workers are not thread-safe off-reactor.
Change: `static <T> CompletableFuture<List<T>> invokeAllFuture(Collection<Short> slots, ShardFn<T> fn)`, backed by `CompletableFuture.allOf(...)`; the CLUSTER SETSLOT fan-out uses it. Contract made explicit for the plans: the Promise-returning `invoke`/`invokeAll` may only be called from the owner thread (inline) or from an ActiveJ reactor thread; they throw `IllegalStateException` otherwise, and every other caller uses `invokeFuture`/`invokeAllFuture`.

### 2. Zero-allocation single-slot `SET` — Accept
The Revision 1 sketch still allocated a `WriteAttribution` per `set`/`remove` and kept the dead `seq` component.
Change: `WriteAttribution(short slot, long lsn)`; `ShardStorage.set(...)`/`remove(...)` return a primitive `long` — the binlog LSN, `0L` when nothing was written (bypassed, no binlog) — consistent with today's "`lastSetLsn == 0` means no writes" in `WGroup.java:95`. A single-slot `SET` stores `(s.slot(), lsn)` straight into `Request.writeSlot/writeLsn`; only cross-slot `invoke` lambdas construct `new WriteAttribution(s.slot(), lsn)` for `Request.extraWrites`.

### 3. Bind `ShardOwner` synchronously during startup — Accept
Today's binding is already synchronous: a dedicated slot-worker thread records its own thread id and counts down a `CountDownLatch` *before* `eventloop.run()` (`MultiWorkerServer.java:1128-1141`), and the reused net-worker loop is read from `eventloop.getEventloopThread()` (`:1115`); `initSlotRuntimeBindings(...)` (`:1177`) and `eventloopAsScheduler(...)` (`:1069-1077`) run afterwards. Posting `bindOnWorkerThread` as a fire-and-forget task would have introduced exactly the race the reviewer describes (the reused net loop is already accepting connections).
Change: `ShardOwner.bindOnWorkerThread(owner)` replaces the latch body for dedicated threads (bound before `eventloop.run()`); for the reused net-worker loop it runs as `eventloop.submit(() -> bindOnWorkerThread(owner)).get()`; in both cases before `initSlotRuntimeBindings(...)`/`eventloopAsScheduler(...)` and before the server accepts connections. `StaticGlobalV.slotWorkerThreadIds`/`netWorkerThreadIds` (`:1152-1153`) remain only for the net-worker counter index (Revision 1 item 5b).

### 4. Phase 3 details kept explicit — Accept
- **4a Transient topology mutations.** `TopologyService.updateMigration(UnaryOperator<MigrationState>) -> CompletableFuture<TopologySnapshot>` publishes a new snapshot on the writer thread **without** writing `nodes.json`; `ManageCommand.groovy:610-613, 695` use it. `apply(...)` remains the only path that persists.
- **4b Multi-slot `WAIT` listener lifecycle.** Verified: `DownstreamRegistry.registerWaiter` (`:575-596`) is one-shot — it unregisters as soon as that single slot reaches `numReplicas`, so a later ack on slot A could no longer complete an intersection with slot B. Change: add a reusable per-ack listener, `Cancellable registerAckListener(Consumer<Set<Endpoint>> onAck)`, that fires on every ack until cancelled. The intersection is evaluated on **one** coordinator thread (the slot worker that runs `WAIT`), each per-slot listener is cancelled with `SlotHub.post(...)` (cleanup category) when the coordinator reaches the threshold or times out, and the timeout uses the coordinator's `Reactor.delay` exactly as `WGroup.registerEventDrivenWait` does today (`:141-182`). Phase 3's plan carries this as an invariant: *no intersection state is touched from more than one thread*.

### Effect on the in-flight Bug 97 point fixes
Point 4b also applies to the Bug 97.4 point fix now being implemented from the bug review doc: "re-evaluate on every ack" cannot be built on `registerWaiter`. The fix-stage change notice should say so (reusable per-ack listener, or re-register after each fire).

### Status
Design approved. Next artifact: the Phase 1 task-level plan (`templates/plan.md`), scoped to `ShardOwner` + explicit checks + `MultiWorkerTestHarness`; the Bug 97 point fixes land from the bug-review fix stage, and 97.2/97.3 are deferred to Phase 3 of this design.

---

## Revision 3 — Phase 1 Scope Amendment (D1 ruling, 2026-12-03)

Decision (quoted from the human): "Human ruling on D1 (Phase 1 plan, round 3): OPTION 1, with the design amendment
phrased as an explicit deferral. Keep Task 10 as written. Do not adopt Task 10-alt."

Four anchors of this document were amended in place, original wording struck through and kept for traceability: the
Testing "Regression" bullet no longer promises that 21 existing suites run under the multi-worker harness in Phase 1;
Revision 1 item 3's `MultiWorkerTestHarness` bullet now describes a cross-slot smoke command set plus one spec per
historical bug class, with the existing suites converted per command group in Phase 2; the Phase 1 row of the revised
phase table carries the ruled exit criterion and a corrected "Closes" cell (an explicit extra beyond the ruling's
item (a): the Bug 97 point fixes landed from the bug-review fix stage, not from the Phase 1 plan); the Phase 2 row
gained the exit criterion that each migrated command group's existing suites run on ≥2 bound workers.

Task 10-alt (the optional conversion of six existing cross-slot specs) is not adopted, and no existing suite is
converted to the harness in Phase 1.

This amendment closes D1. The Phase 1 exit criterion is now exactly the Phase 1 row's exit-criterion cell above.

---

## Revision 4 — Phase 4 Outcome (human ruling, 2026-12-22)

Decision (quoted from the human): "I think currently 'promise' based cross thread is ok, no need to change"

Phase 4 ("evaluation only", `:248`, `:458`) is closed by this ruling without the spike. Gap 5 stays with the
promise-based continuation model — `AsyncReply`, `SlotHub.invoke` / `invokeAll` / `post`, the per-request
`BaseCommand` and the hand-written snapshots — and request-on-stack is **not** pursued. No production code changes.

What Stage 0 of the withdrawn evaluation plan established (`docs/plans/2026-12-22-thread-ownership-phase4-plan.md`,
read at `bf916ca2`; the probes were throwaway runs outside the repo):

- **JDK 21.0.9 offers no per-virtual-thread scheduler.** `Thread.Builder.OfVirtual` declares only `name`,
  `inheritInheritableThreadLocals` and `uncaughtExceptionHandler` (`java.base/java/lang/Thread.java:1063-1075`), and
  OpenJDK `master` as fetched on 2026-12-22 is the same. The "re-evaluate when moving past JDK 21" recommendation
  (`:270`) therefore has no API to wait for yet.
- **Both request-on-stack routes on JDK 21 need a JDK-internal flag.** A raw `jdk.internal.vm.Continuation`
  (`--add-exports`) keeps `Thread.currentThread()` and the thread-locals of the carrier, so `ShardOwner` and the
  ActiveJ current reactor would work unchanged. A virtual thread with an injected scheduler (`--add-opens` on the
  package-private `java.lang.VirtualThread` constructor) resumes on its home loop but its `Thread.currentThread()`
  is the virtual thread, so `ShardOwner.isOwnerThread()` fails even for the home slot.
- **The suspension surface the ruling keeps** (lexical counts): 88 `SlotHub` hand-off sites in 25 files, 69
  `new AsyncReply(` sites outside `AsyncReply.java` in seven shapes, 142 `asyncReply.complete*` completion sites,
  7 `reactor.delay` continuations in the command groups, 5 `= this.socket;` hoists. No checker covers continuations
  attached inside a command: `SlotHubCaptureCheck` R1 / R2 inspect `SlotHub` hand-off lambdas only.

Re-evaluation triggers (any one): the JDK baseline moves to a release whose `Thread.Builder.OfVirtual` offers a
scheduler hook; a production dependency on a JDK-internal flag becomes acceptable; or thread-placement bugs
reappear in promise-based commands.

Follow-up, closed the same day: a static capture rule for continuations was considered and not pursued. With
per-request command instances the two remaining hazards — which thread a continuation runs on, and exactly-once
completion — are not lambda-capture properties, and a foreign-thread slot access already fails at runtime through the
owner checks. The two rules are written into `doc/design/11_multithreading_design.md` (`### Request Suspension` and
its two invariants) instead.
