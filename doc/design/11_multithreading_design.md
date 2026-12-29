# Velo Multithreading Design

## Overview

The runtime uses several worker domains:

- a primary ActiveJ reactor
- net workers for socket ownership, request decoding, and reply writing
- slot workers for command execution and slot-owned persistence access
- index workers inside the persistence layer

This split is visible in [`MultiWorkerServer`](/home/kerry/ws/velo/src/main/java/io/velo/MultiWorkerServer.java)
and [`LocalPersist`](/home/kerry/ws/velo/src/main/java/io/velo/persist/LocalPersist.java).

The current design is mostly thread-affine: mutable slot state is owned by one slot worker and cross-thread work is
scheduled onto the owner eventloop. A few shared structures intentionally use immutable snapshots, concurrent maps, or
atomic counters instead of per-thread copies.

The net/slot boundary is worth stating plainly, because it is a common source of confusion:

| Stage | Thread | Responsibility |
|---|---|---|
| Net worker | `net-worker-<id>` | decode, slot parsing, auth/ACL/gates, cross-worker detection, reply encoding, socket write |
| Slot worker | `slot-worker-<i>` | command dispatch, `OneSlot` access, compression samples, binlog work |

## Why Split Net Workers And Slot Workers (vs. Unified Thread-Per-Core)

Other shared-nothing KV stores such as Dragonfly and ScyllaDB (Seastar) use a **unified thread-per-core** model where
each core owns both client sockets and one data shard: a request whose key hashes to the connection's own thread takes
**0 hops**, and remote keys take **1 hop**.

Velo deliberately keeps **dedicated `net-worker` and `slot-worker` pools** instead:

1. **Stall and tail-latency isolation:** Unlike purely in-memory engines, Velo's slot workers perform disk I/O (WAL
   appends/flushes, key-bucket and chunk segment reads, `BigStringFiles` spill I/O), Zstd compression/decompression, and
   synchronous dictionary training (`TrainSampleJob.train()`). Keeping TCP sockets on separate `net-worker` eventloops
   ensures a slow disk flush, big-string read, or dictionary training spike on one slot worker does not stall TCP
   reads, `PING`/`ECHO` fast paths, health checks, or connections targeting other slots.
2. **Independent scaling of I/O and storage:** `netWorkers` can be tuned for connection count and RESP/HTTP parsing
   independently from `slotWorkers`, which scales with slot count and storage/compression throughput.
3. **Clean protocol vs. storage separation:** Socket ownership, auth/ACL/cluster `MOVED` gates, pipeline barriers, and
   RESP2/RESP3/HTTP reply encoding stay confined to `net-worker` threads; command handlers remain protocol-agnostic and
   only return a `CommandResult` (`Reply` or `AsyncReply`).
4. **Accepted trade-off:** Whenever `slotWorkers > 1` or `netWorkers > 1`, every command pays two cross-thread eventloop
   hops (`net-worker -> slot-worker -> net-worker`) plus promise/callback scheduling overhead. For disk-backed and
   compressed workloads this latency isolation is worth the extra hop; for single-worker deployments
   (`slotWorkers == 1 && netWorkers == 1`), `isReuseNetWorkerEventloop` collapses both stages onto one reactor with
   zero hops.

## Worker Domains

### Primary Reactor

The primary reactor owns bootstrap and shutdown coordination. It creates worker eventloops, initializes shared
singletons, and stops the server.

Production shutdown must not directly close slot-owned persistence from the primary thread. `MultiWorkerServer.onStop()`
stops request/scheduled work first, then calls `LocalPersist.cleanUpAsync()` and waits for it before breaking slot
eventloops. `LocalPersist.cleanUpAsync()` submits each `OneSlot.cleanUp()` through `SlotHub.invokeAllFuture(...)` (the
off-reactor primitive, since shutdown runs off every slot-worker loop), so cleanup
runs on the owning slot worker. The synchronous `LocalPersist.cleanUp()` path is marked test-only because it rewrites
the slot thread guard and should not be used as production cleanup.

### Net Workers

Net workers are ActiveJ worker reactors (thread name `net-worker-<id>`). They:

- own client sockets
- decode RESP, HTTP, and replication requests
- perform request gating that can be decided before slot execution — auth, ACL, `shutdown`, `echo`/`ping`,
  readonly connections, cluster `MOVED`, cross-worker detection
- **resolve the slot list** for every request in a pipeline, via
  `RequestHandler.parseSlots(...)` on the command groups owned by `requestHandlerArray[0]`
  (`MultiWorkerServer.java:772-775`). This is safe on the net worker only because slot parsing is pure
  computation over the request bytes — it never touches slot-owned state
- forward requests to the owning slot worker
- encode and write replies

Encoding is deliberately on this side of the handoff, so command code returns `Reply` objects rather than writing
to sockets. See [Reply Encoding](/home/kerry/ws/velo/doc/design/04_command_processing_design.md#reply-encoding).

Socket state lives on the socket user-data object (`VeloUserDataInSocket`) and is accessed through `SocketInspector`.
Most socket fields are expected to be touched by the owning net worker. Some state can be read or updated from command
code running on slot workers; current code accepts that `isResp3` and `replyMode` can change during a pipeline and that
some replies in that pipeline may use the old mode. This is an accepted compatibility/performance tradeoff, not a
strict cross-thread synchronization guarantee.

Connection admission and socket maps are shared across workers through concurrent/atomic state in `SocketInspector`.
`SocketInspector.clearAll()` must reset both the socket map and admission counters so later max-connection checks do
not drift.

### Slot Workers

Slot workers execute command logic (thread name `slot-worker-<i>`). `RequestHandler` instances are created one per
slot worker (`MultiWorkerServer.java:1639-1648`) and are marked with `@ThreadNeedLocal` because each owns
unsynchronized per-worker services (`SnowFlake`, `CompressStats`, `TrainSampleJob`) and dedicated private synchronous
fast-path instances (`reuseGGroup` for single-key `GET`, `reuseSGroup` for 3-arg `SET`).

This is the main execution domain for:

- per-request A–Z command dispatch (`RequestHandler.createCommandGroup(...)`), plus the zero-allocation synchronous
  `GET` and 3-arg `SET` shortcuts on private `reuseGGroup`/`reuseSGroup`
- persistence access through `OneSlot`
- worker-local compression sample collection and dictionary training
- slot-owned replication/binlog work

Note what is *not* on this list: **slot parsing happens on the net worker**, not here. `RequestHandler.commandGroups[26]`
is strictly a read-only parser table (never mutated by `handle()`), and `parseSlots` is pure computation completed
before the handoff.

When `slotWorkers == 1 && netWorkers == 1`, `MultiWorkerServer` sets `isReuseNetWorkerEventloop = true`
(`MultiWorkerServer.java:1110-1112`) and the slot worker eventloop *is* the net worker eventloop, so
`RequestHandler.handle` runs inline on the net worker thread instead of being submitted
(`MultiWorkerServer.java:611-633`).

`OneSlot` protects slot-owned state with a `ShardOwner` (`OneSlot.owner()`): every owner-checked method starts with
`owner.check(...)`, which throws `OwnershipViolationException` when it runs on any thread other than the slot's owning
slot worker (it replaced the former `OneSlot.threadIdProtectedForSafe` thread-id guard). `OneSlot` also exposes `OneSlot.getRequestHandler()` so any cross-slot command closure running on a target
slot worker resolves the **target slot worker's** own `SnowFlake`, `CompressStats`, `TrainSampleJob`, and
`sampleToTrainList` rather than mutating the origin worker's services. Direct calls into `OneSlot` must happen on the
owning slot worker; cross-slot command paths schedule work onto the target slot eventloop through `SlotHub`, which
replaced the former `OneSlot.asyncCall()`, `OneSlot.asyncRun()` and `OneSlot.asyncExecute()` helpers (all three were
deleted, together with `LocalPersist.doSthInSlots()`):

- `SlotHub.invoke` / `SlotHub.invokeAll` return an ActiveJ `Promise` confined to the caller's reactor and keep all
  three settlement branches — inline, `Promise.ofFuture` on a reactor, and the non-reactor `SettablePromise`.
- `SlotHub.invokeFuture` / `SlotHub.invokeAllFuture` return a `CompletableFuture`, for off-reactor callers only.
- `SlotHub.post` is callable from any thread, never blocks, rethrows on the inline path, and logs plus counts on the
  submit path. It carries a mandatory `what` label.

Every hand-off function is a `ShardFn` and receives the target worker's view as a `ShardContext` parameter
(`slot` / `owner` / `services`, each service resolved independently against the bound `RequestHandler`, falling back
per component). The origin's `bypass` / `isXGroup` / `big` / `socket` travel as an immutable `ShardOpts` value, hoisted
once before the hand-off. `ShardStorage` holds the nine storage bodies and takes `(ShardContext ctx, ShardOpts opts, ...)`.

### Shard Owner

There is exactly one `ShardOwner` per slot worker. It is created in `MultiWorkerServer.onStart()` and bound **on the
worker thread** before the event loop runs (never from a constructor or from the launcher thread), then published to
`StaticGlobalV.slotWorkerOwners` and `LocalPersist.slotWorkerOwners` before any request is handled.

- `ShardOwner.current()` is the `ThreadLocal` view of the owner; it serves deep call paths that carry no owner
  parameter, such as the `Dict` zstd-context lookup and the slot-worker counters in `SocketInspector`, in O(1) instead
  of the former thread-id scan.
- `ShardOwner.check(what)` is one `long` compare. On a foreign thread it throws `OwnershipViolationException` (a
  `RuntimeException` carrying `what`, `workerId`, `ownerThreadId` and `currentThreadId`).
- The worker-owned services (`SnowFlake`, `TrainSampleJob`, the encapsulated `CompressStats`, and every
  `BlockingList`/`BlockingZSet.Inner`) hold the worker's `ShardOwner` and call `check()` at every mutating entry point,
  so an off-owner mutation fails loudly instead of corrupting unsynchronized state. A service with **no** owner bound
  (the per-request `TrainSampleJob` in `ManageCommand`, the `mockAGroup` fixtures) is not worker-owned and stays
  unchecked, while an unbound `OneSlot` throws.
- `@ThreadNeedLocal` stays `@Retention(SOURCE)` and advisory; the runtime guarantee comes from the explicit checks,
  and `MultiWorkerTestHarness` makes a foreign-thread access reachable from tests.

### Index Workers

Index workers are separate from the net/slot ActiveJ worker pools. They are created inside the persistence subsystem
through `IndexHandlerPool` and are used for index-oriented or background work. `IndexHandler` keeps its own separate
owner-thread guard and is out of scope of the `ShardOwner` model (it is a `@BetaExtend` example); it should be accessed
through the index worker eventloop APIs.

## Thread-Local And Shared-State Rules

`RequestHandler` is marked `@ThreadNeedLocal`: its `SnowFlake`, `CompressStats`, and `TrainSampleJob` are unsynchronized
and must only be mutated by the owning slot worker thread — a rule each of them now enforces itself through its
`ShardOwner` `check()`. Storage read/write helpers on `BaseCommand` (`set`, `setCv`,
`getValueBytesByCv`, `handleTrainSampleResult`) and direct callers in command groups resolve the target worker's
services through `BaseCommand.shardContext(slot)` / `ShardContext.of(...)`, keeping every worker's services lock-free
even during cross-slot fan-outs (`MSET`, `INGEST`, `RENAME`, `BLMOVE`, etc.).

A hand-off function receives a `ShardContext` parameter and **must not capture a `BaseCommand` instance or a
`RequestHandler`** — a field read is always a `this` capture, so a lambda that reads an instance field captures the
origin command. The origin's `bypass` / `isXGroup` / `big` / `socket` therefore travel as an immutable `ShardOpts`
value (built by the public `shardOpts()`), not as reads off a captured command. The five worker-owned service fields
remain on `BaseCommand` / `RequestHandler` and are read through the cached `servicesSnapshot()`; removing them is
deferred to a Phase 2b plan, because 174 call sites in 31 files bootstrap through
`LocalPersistTest.prepareLocalPersist`, which binds no `RequestHandler`, so `ShardContext.of(slot, fallback)` still
needs the fallback services those fields provide. The retained `BaseCommand`-taking static overloads are thin
one-line delegates to their `(ShardContext, ShardOpts, ...)` twins.

For request state isolation, `RequestHandler.handle()` allocates a fresh `BaseCommand` per A–Z request (and never
mutates `commandGroups[26]`). Only the strictly synchronous `GET` and 3-arg `SET` shortcuts reuse private
`reuseGGroup`/`reuseSGroup` instances, and async/blocking command methods also snapshot request counts,
`SlotWithKeyHash` lists, and `ITcpSocket` locally before suspending.

Not all shared runtime state is thread-local:

- `AclUsers` is a singleton backed by an `AtomicReference<Map<String, U>>` immutable snapshot.
- `TrainSampleJob` prefix/suffix groups are published as immutable `List` snapshots through an `AtomicReference`.
- `SocketInspector` uses concurrent maps and atomic counters for cross-worker socket accounting.
- `BlockingList` and `BlockingZSet` are global state coordinated across slot workers via slot-worker eventloop handoffs
  and thread-safe completion (`AsyncReply`); their per-worker `Inner` registries are owner-checked, and only the
  diagnostic counters and socket-close cleanup read them without a check.

When adding new shared state, prefer one of these explicit patterns:

- keep it owned by a worker and use eventloop handoff;
- publish immutable snapshots with `volatile` or atomic references;
- use concurrent collections/atomic counters for true shared accounting;
- avoid exposing mutable live collections across worker boundaries.

Two instances of these patterns introduced by the thread-ownership work: the control plane publishes an
immutable `TopologySnapshot` through a single `topology-writer` thread (`TopologyService`, pattern 2 —
persisted before publication, readable without locks), and the per-client `WAIT` write table
(`VeloUserDataInSocket.lastLsnBySlot`) is owned by the net worker (pattern 1 — slot workers apply write
attributions through `SocketInspector.applyWriteAttributionOnNetWorker`).

## ACL Snapshot Design

ACL users intentionally use one global copy-on-write snapshot instead of per-slot copies. Readers on net workers, slot
workers, and tests read from the same `AtomicReference`. Writers build new immutable `U` objects, freeze them, create a
new immutable map, and CAS-publish it.

This removes async ACL propagation and avoids per-slot `AclUsers.Inner` instances. The accepted tradeoff is that a
request may read the previous ACL snapshot at the exact moment a rule changes. That can allow or deny one in-flight
operation according to the old rule, but it keeps ACL reads lock-free and simple on hot command paths.

## Cross-Thread Coordination

The net-to-slot handoff submits a callback-based computation to the owning slot eventloop and bridges both synchronous
`Reply` and deferred `AsyncReply` (`CompletableFuture`-backed) results back to the net-worker reactor in a single hop:

```java
// MultiWorkerServer.java:687-697
var p = Promise.ofFuture(targetEventloop.<Reply>submit(cb -> {
    try {
        switch (targetHandler.handle(request, socket)) {
            case null -> cb.accept(null, null);
            case Reply reply -> cb.accept(reply, null);
            case AsyncReply asyncReply -> asyncReply.pipeTo(cb);
        }
    } catch (Throwable t) {
        cb.accept(null, t instanceof Exception ex ? ex : new RuntimeException(t));
    }
}));
```

The target worker is `slot % slotWorkerCount`, chosen from `request.getSingleSlot()`. Commands with no slot
(`Request.SLOT_CAN_HANDLE_BY_ANY_WORKER == -1`: `ping`, `echo`, `hello`, `auth`, and anything else with an empty slot
list) get a random worker, because they touch no slot state.

Command handlers return the sealed `CommandResult` (`permits Reply, AsyncReply`). Cross-slot, cross-worker, blocking,
and long-poll operations (such as `MGroup`, `PGroup`, `SGroup`, `ZGroup`, `BGroup`, `WGroup`, and replication `XGroup`
`FETCH`) return an `AsyncReply`. On the multi-worker path `asyncReply.pipeTo(cb)` settles the submitted future directly
so `Promise.ofFuture(...)` marshals completion straight back onto the owning `net-worker` reactor; on the single-worker
inline path (`isReuseNetWorkerEventloop`), `transferAsyncReply` uses `reply.toPromiseOnCurrentReactor()` with the same
HTTP/RESP3/RESP2 serialization rules.

`SlotHub.invokeAll()` dispatches one `ShardFn` to each slot and aggregates the results. Code running inside that
function is on the owning slot worker and may access the matching `OneSlot` directly. Code outside that function should
not assume it owns slot state.

### Atomicity Contract: Strict Single-Slot, Best-Effort Cross-Slot

Velo intentionally trades cross-slot linearizability for lock-free throughput:

- **Strict single-slot atomicity:** Every single-slot command (and every multi-key command whose keys co-locate onto
  one slot via Redis `{hash_tag}` tags) executes run-to-completion on that slot's owning `slot-worker` eventloop.
- **Best-effort cross-slot execution:** Multi-key commands spanning multiple slots (`MGET`, `MSET`, `MSETNX`, `DEL`,
  `RENAME`, `COPY`, `SMOVE`, `SDIFF*`, `PFCOUNT`/`PFMERGE`, `BITOP`, `ZDIFF`/`ZINTERCARD`/`ZMPOP`, blocking multi-key
  pops/moves) scatter independent tasks to each target `OneSlot` eventloop without cross-slot locks or distributed
  transactions. Cross-slot reads do not form an atomic global snapshot, and cross-slot writes may expose intermediate
  states or partial writes across slots.

### Pipeline Barriers

One decode produces a pipeline of `Request` objects, and `handlePipelineSegmented`
(`MultiWorkerServer.java:859-912`) splits it at connection-state commands — `auth`, `hello`, `readonly`, `readwrite`,
and `wait` (a barrier since the per-slot `WAIT` table has to be fully applied by the net worker before `wait`
runs, after the writes of the preceding pipelined commands) (`isConnectionStateCommand`,
`MultiWorkerServer.java:810-818`). The barrier's reply is awaited before later
requests in the pipeline run, so a connection-state change is visible to everything after it. The `WAIT`
table is written only by the net worker (`MultiWorkerServer.applyAttributions`; the entries a `WAIT` finds
unsatisfiable are dropped there too, `dropUnsatisfiableWaitSlots`, from the slots `WGroup` recorded on the `Request`);
`WGroup` reads it but never writes it, and the multi-slot intersection is evaluated on one coordinator thread.

This is a narrow guarantee, not a general atomicity one. Protocol mode and reply mode remain socket-level state
outside those barriers, so a pipeline is **not** an atomic snapshot of those fields, and replies already in flight may
use the older value.

### Request Suspension

A request that has to wait — a cross-slot fan-out, a blocking pop, `WAIT`, a replication long-poll — is a chain of
promise continuations: it returns an `AsyncReply` and the next step runs where the previous promise completes. This is
the permanent model. Request-on-stack (suspending the request's own stack and resuming it on its slot worker) was
evaluated and declined (`docs/plans/2026-12-02-thread-ownership-model-design.md`, Revision 4): on JDK 21 every route
to it depends on a JDK-internal flag.

Two rules keep a continuation chain correct. Both are conventions: nothing checks them statically.

- **Write each continuation for the thread it will run on.** A callback attached with `whenComplete` / `then`, or a
  timer armed with `delay`, runs on the loop that completed the previous step: the caller's own reactor after
  `SlotHub.invoke` / `invokeAll`, whose promise is confined to it, but the **target** worker inside a `SlotHub.post`
  body. A continuation may only touch the slots that thread owns; anything else takes another `SlotHub` hop. The
  `ShardOwner` check turns a foreign-thread access into an `OwnershipViolationException`, but an operation that is
  valid on the *wrong* owner — registering a blocking waiter on the destination worker's registry instead of the
  source one — is caught only by a spec.
- **Complete every `AsyncReply` exactly once on every path.** An exception thrown inside a continuation is not seen
  by `RequestHandler.handle`, whose `catch` covers only the synchronous part of the command, so an unsettled reply
  hangs the client. Record write attributions with `recordWrite` before completing the reply: the completion is the
  happens-before edge through which the net worker reads them.

## Bulk Load And WAL Durability

Bulk-load WAL skipping is slot/persistence-owned state, not a global debug flag. `Wal.bulkLoad` is a per-WAL volatile
flag. Ingest commands call `OneSlot.setBulkLoad(true)` on the slot worker before ingesting that slot, and call
`OneSlot.resetWritePositionAfterBulkLoad()` in `finally`.

`Wal.put()` skips direct WAL file writes only when that WAL's own `bulkLoad` flag is true.
`Wal.resetWritePositionAfterBulkLoad()` rewrites delayed values to the WAL file and then clears the flag. This prevents
ingest on one slot from making normal writes on another slot skip WAL.

The manage command `manage debug log-switch bulkLoad ...` is wired to `SlotHub.invokeAll(...)` and sets the
per-slot WAL flags through `OneSlot.setBulkLoad()`. There is no longer a global `Debug.bulkLoad` durability switch.

## Dictionary Prefix/Suffix Publication

Dictionary prefix/suffix groups are shared by slot command paths and management/config paths. They are stored in
`TrainSampleJob` as an `AtomicReference<List<String>>`. Writers sort and publish an immutable copied list. Readers take
one snapshot and iterate it without locking.

Do not mutate or expose a live `ArrayList` for this state. New code should preserve copy-on-write publication so slot
workers cannot observe concurrent list mutation while selecting dictionaries.

## Bootstrap Constraints

`MultiWorkerServer` validates worker counts against:

- configured slot count
- CPU count
- max supported worker constants

Slot count must be `1` or a power of two. Slot count must be greater than or equal to both net worker count and slot
worker count, and it must divide cleanly by each of those worker counts.

During bootstrap:

- `ConfForGlobal.netWorkers` and `ConfForGlobal.slotWorkers` publish the validated counts.
- `LocalPersist.initSlots(...)` creates slot-owned persistence state.
- `AclUsers.initBySlotWorkerEventloopArray(...)` is kept as an API-compatible no-op because ACL now uses one global
  snapshot.
- one `ShardOwner` per slot worker is bound **on the worker thread** before its event loop runs, and
  `LocalPersist.initSlotRuntimeBindings(..., ShardOwner[])` publishes the owners to every initialized `OneSlot` before
  the server accepts connections.
- `BlockingList` / `BlockingZSet` take the same owners through `initBySlotWorkerOwners(ShardOwner[])` for blocking
  coordination.

## Invariants For New Multithreaded Code

- Do not rebind a `ShardOwner` in production code, and never bind one from a constructor or from the launcher thread;
  the owner is bound once, on the worker thread, at startup. An owner-checked service (`OneSlot`, `SnowFlake`,
  `TrainSampleJob`, `CompressStats`, `BlockingList`/`BlockingZSet.Inner`) is mutated on its owner thread only — use
  `SlotHub.invoke` / `invokeAll` / `post` with a `ShardContext` parameter instead of touching it directly.
- Do not capture a `BaseCommand` or a `RequestHandler` in a hand-off function; take the `ShardContext` parameter and
  pass the origin's flags as a hoisted `ShardOpts`.
- Do not swallow `OwnershipViolationException` and never use it as a control-flow signal for an expected condition; a
  production path that can see it either logs it or converts it into an error reply.
- Do not close slot-owned resources from a non-owner thread; submit cleanup to the owner eventloop and wait for it.
- Do not use global flags to change durability behavior for slot-owned WALs.
- Do not publish mutable shared collections to net/slot workers.
- Control-plane mutations run on a single `topology-writer` thread (`TopologyService`) and are persisted to
  `nodes.json` before the new `TopologySnapshot` is published; the transient migration flags ride the same
  writer but are never persisted.
- The multi-slot `WAIT` intersection is evaluated on one coordinator thread (the worker running the command,
  or the first written slot's loop on the execute path), and every per-slot listener handle is cancelled on
  its owning slot worker.
- A continuation runs on the loop that completed the previous step (`SlotHub.invoke` / `invokeAll`: the caller's
  reactor; inside a `SlotHub.post` body: the target worker); write it for that thread and never let it touch a slot
  that thread does not own.
- Complete every `AsyncReply` exactly once on every path; an exception thrown inside a continuation is not caught by
  `RequestHandler.handle` and leaves the client hanging.
- Do not assume socket protocol metadata is stable for an entire pipeline unless the code explicitly snapshots it.
- Do not move slot parsing onto the slot worker, or command execution onto the net worker, without re-checking the
  thread-affinity assumptions on both sides of the handoff.
- Prefer existing eventloop handoff helpers over ad hoc thread creation or direct cross-thread access.

## Related Documents

- [Command Processing](/home/kerry/ws/velo/doc/design/04_command_processing_design.md)
- [Server Bootstrap](/home/kerry/ws/velo/doc/design/12_server_bootstrap_design.md)
- [Persistence](/home/kerry/ws/velo/doc/design/02_persist_layer_design.md)
