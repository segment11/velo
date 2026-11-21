# Bug 94 — Task Module (io.velo.task) Review (Round 1)

**Module:** `io.velo.task` (`TaskRunnable`, `PrimaryTaskRunnable`, `TaskChain`, `ITask`) + their arming/registration call paths (`MultiWorkerServer.eventloopAsScheduler`, `LocalPersist.initSlotTaskRunnables` / `ensureOneSlotInitialized`)
**Round:** 1
**Author:** AI agent 1
**Reviewer:** AI agent 2
**Status:** stage 5 (re-review) + follow-up fixes complete — 3/3 round-1 fix commits (`796295fd`, `2ad6c664`, `98f8c784`) **ACCEPTED** and all follow-ups fixed in 4 commits (`b380b85c` F1 volatile thread ids, `4dc09e7a` COW bind-before-publish, `22da7d73` F2 `OneSlot.delayRun` cross-thread handoff, `30fccf83` `KeyAnalysisHandler` constructor arming); evidence logs `doc/bug_reviews/logs/20261121_175500_task_module_review_agent2_bug_94.log`, `doc/bug_reviews/logs/20261121_184500_task_module_fix_agent1_bug_94.log`, `doc/bug_reviews/logs/20261121_030200_task_module_rereview_agent2_bug_94.log`
**Review branch:** `review/type` (current working branch; discovery-only, no code changes)
**Reviewed commit:** `547279d7d633e624a5d2b773aa121d1294a408d5`

> Delta declaration: the module was previously swept pre-STATE.md as `bug_59_task_scheduler_module_review_round_1.md` (id-collision record in STATE.md). bug_59 disposition: 3 fixed (`82c6e3ce` exception guard, `4eab15cc` long loopCount + floorMod, `897206fb` zero-cadence guard), 0 won't fix. **Not re-reported:** the bug_59.1/2/3 root causes (all verified still-fixed in current code), the deliberate `PrimaryTaskRunnable.loopCount` stays-`int` decision (68-year overflow), and bug_37 r2's post-stop primary tick (entry guard now present at `PrimaryTaskRunnable.java:36-38`).

## Scope

Files read (method + line ranges):

- `src/main/java/io/velo/task/ITask.java` — whole file (interface contract, 1-25)
- `src/main/java/io/velo/task/TaskChain.java` — `doTask()` (42-58), `add()` (63-71), `remove()` (77-87)
- `src/main/java/io/velo/task/TaskRunnable.java` — ctor (28-31), `oneSlots` field + javadoc (33-40), `chargeOneSlots()` (48-60), `addOneSlotIfCharged()` (68-75), `removeOneSlot()` (82-84), eventloop/handler fields (86-100), `run()` (109-131), stop/startDone (133-146)
- `src/main/java/io/velo/task/PrimaryTaskRunnable.java` — whole file (12-61)
- `src/main/java/io/velo/MultiWorkerServer.java` — `primaryReactor()`/`workerReactor()`/`workerPool()` (245-300), `eventloopAsScheduler()` (1032-1040), `onStart()` slot-worker startup + primary scheduling (1060-1150), `onStop()` (1292-1312), config validation `beforeCreateHandler` (1673-1690), `scheduleRunnableArray()` provider (1755-1763)
- `src/main/java/io/velo/persist/LocalPersist.java` — `ensureOneSlotInitialized()` (145-167), `releaseOneSlot()` (181-211), `bindOneSlotIfInitialized()` (213-225), `registerOneSlotWithTaskRunnableIfInitialized()` (227-236), `initSlotRuntimeBindings()` (247-256), `initSlotTaskRunnables()` (264-269)
- `src/main/java/io/velo/persist/OneSlot.java` — ctor tail `initTasks()` call (240-254), `getTaskChain()` (1270-1277), `doTask()` (1286-1323), anonymous ITask "repl pair slave ping" (1443-1547), `debugMode()` ITask (1590-1620), `delayRun()` (768-775), `initFds()` task registration (2391-2402)
- `src/main/java/io/velo/persist/KeyLoader.java` — ITask impl `name()/run()/executeOnceAfterLoopCount()` (1225-1239)
- `src/main/java/io/velo/persist/MetaChunkSegmentFlagSeq.java` — ITask impl (300-320)
- `src/test/groovy/io/velo/task/TaskChainTest.groovy`, `TaskRunnableTest.groovy`, `PrimaryTaskRunnableTest.groovy` — whole files
- Call-site survey: `rg 'delayRun\(|\.delay\(|taskChain\.|getTaskChain'` over `src/main/java`, `src/main/groovy`, `dyn/src`

Ground truth (ActiveJ 6.0-beta2 sources, extracted from Gradle cache to `/tmp/opencode/activej-src/`):

- `io/activej/reactor/schedule/ReactorScheduler.java:42-44` — `delay(long, Runnable)` default → `schedule(currentTimeMillis() + delayMillis, runnable)`
- `io/activej/eventloop/Eventloop.java:986-992` — `execute(Runnable)`: `concurrentTasks.offer(runnable); selector.wakeup();` — Javadoc: *"Posts a new task from other threads. This is the preferred method of communicating with eventloop from other threads."* (`concurrentTasks` is a `ConcurrentLinkedQueue`, Eventloop.java:104)
- `io/activej/eventloop/Eventloop.java:994-996` — `schedule(ScheduledRunnable)`: `scheduledTasks.add(scheduledTask);` — no lock, no wakeup, no `checkInReactorThread`
- `io/activej/reactor/schedule/ScheduledPriorityQueue.java:12-56` — plain unsynchronized array heap: `add()` does `entries[size++]` + siftUp (23-33); `take()` does `size--` + swap + siftDown (38-56)
- `io/activej/eventloop/Eventloop.java:672-715` — `executeScheduledTasks()`: `taskQueue.take(...)` at line 680 is **outside** the `try` that wraps `executeTask` (689-696)

Reference docs:

- `doc/design/11_multithreading_design.md` — **full read** (thread-affine ownership model lines 15-16; slot-worker domain + `threadIdProtectedForSafe` guard lines 67-89; shared-state rules "publish … with `volatile` or atomic references" lines 111-116; cross-thread handoff via `targetEventloop.submit(...)` lines 128-135; bootstrap constraints lines 183-201)
- `doc/bug_reviews/bug_59_task_scheduler_module_review_round_1.md` (prior round, all fixed)
- `doc/bug_reviews/bug_37_server_bootstrap_review_round_2.md` (post-stop primary tick — fixed)
- `doc/bug_reviews/bug_84_pgroup_commands_review_round_1.md` Residual Risk (ActiveJ **promise** listener race — different mechanism from finding 94.1, no overlap)
- Redis source `~/ws/redis/src/server.c` `serverCron` — for contrast only: cron scheduling is single-threaded inside `beforeSleep`/`serverCron` with `run_with_period`; no cross-thread queue arming. Not a protocol module.

## Finding 1 (Bug 94.1): Task schedulers are armed cross-thread via non-thread-safe `Eventloop.delay()` — lost arming or eventloop-thread death

**Severity:** Medium (low likelihood — one-shot race per process — with bug_59.1-level blast radius)
**Class:** Concurrency
**Status:** `CONFIRMED (reproduced)` — verified by agent 2 (live Velo thread evidence + standalone JDK repro + Spock temp spec `io.velo.task.Agent2Bug94ReviewTest`). Evidence: `logs/20261121_175500_task_module_review_agent2_bug_94.log` (sections 1, 2, 3, 4.3). Three refinements of the report text are recorded in Review Feedback (the primary reactor's thread, the exception type, and a third impact vector).

### Cited files / lines
```java
// MultiWorkerServer.java:1032-1040 — eventloopAsScheduler, called from onStart (launcher thread)
private void eventloopAsScheduler(Eventloop slotWorkerEventloop, int index) {
    var taskRunnable = scheduleRunnableArray[index];
    taskRunnable.setSlotWorkerEventloop(slotWorkerEventloop);
    taskRunnable.setRequestHandler(requestHandlerArray[index]);
    taskRunnable.chargeOneSlots(localPersist.oneSlots());
    // interval 1s
    slotWorkerEventloop.delay(1000L, taskRunnable);          // line 1039 — cross-thread arming
}

// MultiWorkerServer.java:1070-1081 — reuse branch: the net worker eventloop IS ALREADY RUNNING
if (slotWorkers == 1 && netWorkers == 1) {
    isReuseNetWorkerEventloop = true;
    ...
    var eventloop = netWorkerEventloopArray[0];
    // networker eventloop is already running
    assert eventloop != null && eventloop.getEventloopThread() != null;
    ...
    eventloopAsScheduler(eventloop, 0);                       // delay() races a live eventloop
}

// MultiWorkerServer.java:1144 — primary scheduler armed on the running primary reactor
primaryEventloop.delay(1000L, primaryScheduleRunnable);

// ActiveJ ground truth (6.0-beta2 sources):
// ReactorScheduler.java:42-44
default ScheduledRunnable delay(long delayMillis, Runnable runnable) {
    return schedule(currentTimeMillis() + delayMillis, runnable);
}
// Eventloop.java:994-996 — no synchronization, no selector.wakeup()
public void schedule(ScheduledRunnable scheduledTask) {
    scheduledTasks.add(scheduledTask);
}
// ScheduledPriorityQueue.java:23-33,38-56 — raw array heap, unsynchronized
public void add(ScheduledRunnable entry) { ... entries[size++] ... siftUp(...); }
public ScheduledRunnable take(long now)   { ... size--; ... siftDown(...); }
// vs. Eventloop.java:986-992 — the documented cross-thread path:
//   "Posts a new task from other threads. This is the preferred method..."
public void execute(@Async.Schedule Runnable runnable) {
    concurrentTasks.offer(runnable);          // ConcurrentLinkedQueue (Eventloop.java:104)
    if (selector != null) { selector.wakeup(); }
}
```

### Root cause
`TaskRunnable` and `PrimaryTaskRunnable` re-arm themselves with `eventloop.delay(...)` **inside `run()`**, which is correct — that executes on the owning eventloop thread. But the **initial arming** is done from the launcher thread (`onStart` → `eventloopAsScheduler` line 1039, and line 1144 for the primary). `Eventloop.delay()` resolves to `Eventloop.schedule()` → `ScheduledPriorityQueue.add()`, a plain unsynchronized array heap, with no `selector.wakeup()`. ActiveJ's own thread-safe entry point for foreign threads is `Eventloop.execute()` (concurrent queue + selector wakeup). In the `slotWorkers == 1 && netWorkers == 1` reuse branch the target eventloop is the **already-running** net worker eventloop (the code asserts its thread exists), and the primary reactor is the running ActiveJ launcher reactor — so the launcher thread's `add()` genuinely races the eventloop thread's `take()` (called every loop iteration at `Eventloop.java:680`). In the multi-worker branch the freshly started slot-worker thread may likewise already be inside `run()`.

### Trigger / impact
Interleavings of a foreign `add()` (`entries[size++]`, siftUp) with the eventloop thread's `take()` (`size--`, swap, siftDown) on the shared unsynchronized heap:

1. **Lost/corrupted entry** — the arming `ScheduledRunnable` is dropped or the heap invariant breaks; the `TaskRunnable` simply never fires. Impact = exactly the bug_59.1 blast radius: for that worker, WAL delayed-persist flush, chunk merge, key/expire cleanup, chunk truncation, big-string reaping and all repl catch-up subtasks never run — silently, with no error line (writes still served; the server degrades until unbounded WAL / missed expirations).
2. **Eventloop-thread death** — a corrupted heap can make `take()` throw (e.g. AIOOBE) inside `executeScheduledTasks()` at `Eventloop.java:680`, which is **outside** the `try` around `executeTask`; the exception propagates out of `Eventloop.run()` and kills the net-worker / primary eventloop thread at startup.
3. **No wakeup** — even in the benign interleaving, the entry is not observed until the next select timeout (`eventloop.idleMillis`, 10-100ms) — minor latency only.

Contrast: the codebase already uses the correct handoff elsewhere (`targetEventloop.submit(AsyncComputation.of(...))`, `doc/design/11_multithreading_design.md` "Cross-Thread Coordination"), and the design doc's rule is "prefer existing eventloop handoff helpers … over direct cross-thread access". Same unsafe pattern also exists at runtime out of this module's scope: `OneSlot.delayRun()` (`OneSlot.java:768-775`) is called from foreign threads (e.g. `WGroup.java:143` WAIT poller, `XGroup.java:876/1838/2022/2048`) — recorded as a related observation, not re-swept here.

### Suggested fix direction
Arm the schedulers from within the target eventloop via the thread-safe entry point, e.g. in `eventloopAsScheduler`:

```java
slotWorkerEventloop.execute(() -> slotWorkerEventloop.delay(1000L, taskRunnable));
```

and the same for `primaryEventloop` at `MultiWorkerServer.java:1144`. One-line change per site; the self re-arming inside `run()` needs no change (already on-loop). Optionally audit `OneSlot.delayRun` callers in a follow-up round (persist/command modules).

## Finding 2 (Bug 94.2): The bug_59.1 re-arm guarantee does not cover `Error` — one OOM/StackOverflowError/LinkageError permanently kills a worker's scheduler loop

**Severity:** Medium (latent — rare trigger, high impact)
**Class:** Correctness / Edge case
**Status:** `CONFIRMED (reproduced)` — verified by agent 2 (Spock temp spec `io.velo.task.Agent2Bug94ReviewTest`: the `Error` escapes `run()` and the scheduler is permanently disarmed for both the slot worker and the primary). Evidence: `logs/20261121_175500_task_module_review_agent2_bug_94.log` (sections 4.1, 4.2). The production trigger path for the primary (`RefreshLoader.refreshFile` catches `Exception` only) is confirmed by inspection.

### Cited files / lines
```java
// TaskRunnable.java:121-131 — guard catches Exception only; re-arm is the last statement
for (var oneSlot : oneSlots) {
    try {
        oneSlot.doTask(loopCount);
    } catch (Exception e) {                                   // Error not caught
        log.error("Slot task error, slot worker id={}, loop count={}", slotWorkerId, loopCount, e);
    }
}
loopCount++;

slotWorkerEventloop.delay(INTERVAL_MS, this);                 // skipped when an Error escapes the try

// PrimaryTaskRunnable.java:40-52 — same shape
try {
    task.accept(loopCount);
} catch (Exception e) {                                       // Error not caught
    log.error("Primary task error, loop count={}", loopCount, e);
}
loopCount++;
if (isStopped) { return; }
primaryEventloop.delay(1000L, this);                          // skipped when an Error escapes the try
```
```java
// ActiveJ Eventloop.java:688-698 — the eventloop catches the Throwable but nothing re-enqueues this
try {
    executeTask(runnable);
    ...
} catch (Throwable e) {
    handleError(fatalErrorHandler, e, runnable);              // logs / rethrows; runnable never re-armed
}
```

### Root cause
bug_59.1 (fixed in `82c6e3ce`) established the invariant "a thrown exception can never prevent the next tick" but implemented it with `catch (Exception e)`. Java `Error`s (`OutOfMemoryError` from a large allocation inside a slot maintenance path, `StackOverflowError` from a recursive encoder, `NoClassDefFoundError`/`LinkageError` from a dyn-Groovy hot-reload race — the primary callback runs `refreshLoader.refresh()` and repl leader-select which touch dynamically loaded classes) escape the guard, abort `run()` before the trailing `delay(...)`, and — because these runnables are only ever re-enqueued by themselves — permanently disarm the scheduler. ActiveJ's `executeScheduledTasks` does catch the `Throwable` and hands it to the fatal-error handler, so the eventloop itself usually survives; the scheduler chain is still broken forever. This is exactly the one-way failure bug_59.1 rated High, re-opened through the `Error` subclass.

### Trigger / impact
Any `Error` escaping `oneSlot.doTask(loopCount)` (worker loop) or the primary callback. All periodic slot maintenance for that worker (or dyn-refresh + repl leader-select for the primary) stops silently after one log line — same degradation as bug_59.1's impact section (unbounded WAL growth, missed expirations, unreclaimed segments).

### Suggested fix direction
Either catch `Throwable` in the per-slot guard and in `PrimaryTaskRunnable` (log at error, continue — the Netty-equivalent "catch Throwable per task, keep the loop alive" discipline), or restructure as `try { body } finally { if (!isStopped) eventloop.delay(INTERVAL, this); }` so the re-arm is unconditional. The existing tests (`test scheduler keeps running after a slot doTask throws` / `after the task callback throws`) extend naturally by throwing an `Error` subtype on the first tick.

## Finding 3 (Bug 94.3): `TaskRunnable.slotWorkerEventloop` / `requestHandler` (and `LocalPersist.slotTaskRunnables`) are published to foreign threads without `volatile` — JMM data race on the lazy-slot path

**Severity:** Low (theoretical today: writes at startup, reads seconds/minutes later)
**Class:** Concurrency
**Status:** `CONFIRMED (inspection)` — verified by agent 2 (reflection check of the field modifiers + inspection of the write/read paths and of the COW publish order). Evidence: `logs/20261121_175500_task_module_review_agent2_bug_94.log` (section 4.4). The report's scoping ("publication visibility only", cross-slot ownership mapping consistent) is accepted; the reviewer adds the exact impact chain (`addOneSlotIfCharged` is the **last** writer of `OneSlot.slotWorkerEventloop`, so a stale `null` read overwrites the correctly bound eventloop).

### Cited files / lines
```java
// TaskRunnable.java:86-100 — plain fields, written by the launcher thread
private Eventloop slotWorkerEventloop;            // not volatile
public void setSlotWorkerEventloop(Eventloop slotWorkerEventloop) { this.slotWorkerEventloop = slotWorkerEventloop; }

private RequestHandler requestHandler;            // not volatile
public void setRequestHandler(RequestHandler requestHandler) { this.requestHandler = requestHandler; }

// TaskRunnable.java:68-75 — read at runtime by the lazy-init thread (not the writer thread)
public void addOneSlotIfCharged(OneSlot oneSlot) {
    if (oneSlot.slot() % slotWorkers != slotWorkerId || oneSlots.contains(oneSlot)) {
        return;
    }
    oneSlots.add(oneSlot);
    oneSlot.setSlotWorkerEventloop(slotWorkerEventloop);   // reads the non-volatile field
    oneSlot.setRequestHandler(requestHandler);             // reads the non-volatile field
}

// contrast, same class, lines 133-134 — the flags that DO cross threads are correctly volatile:
private volatile boolean isStopped = false;
private volatile boolean isStartDone = false;

// LocalPersist.java:264-266 — slotTaskRunnables likewise non-volatile, written by launcher thread,
// read by the lazy-init thread inside ensureOneSlotInitialized (synchronized on LocalPersist,
// but the launcher's write in initSlotTaskRunnables() takes no lock → no lock-derived happens-before)
```

### Root cause
`eventloopAsScheduler` (launcher thread) writes `slotWorkerEventloop`/`requestHandler`; `initSlotTaskRunnables` (launcher thread, unsynchronized) writes `LocalPersist.slotTaskRunnables`. Later, cluster-mode lazy slot init (`ensureOneSlotInitialized`, synchronized on `LocalPersist`) runs on an arbitrary net/slot worker thread and reads all three fields. There is no `volatile`, no common lock (the launcher never acquires `LocalPersist`'s monitor for these writes), and — confirmed during follow-up — **not even the `CopyOnWriteArrayList` publication edge covers the binding writes**: in both `chargeOneSlots` (TaskRunnable.java:54-57) and `addOneSlotIfCharged` (72-74) the COW publish `oneSlots.add(oneSlot)` happens *before* `oneSlot.setSlotWorkerEventloop(...)`/`setRequestHandler(...)`, so the COW's internal-lock happens-before orders only the list entry, not the fields written after it. The same applies to the destination fields: `OneSlot.slotWorkerEventloop` (OneSlot.java:647) and `OneSlot.requestHandler` (OneSlot.java:651) are plain non-volatile fields with plain setters. The same class already marks `isStopped`/`isStartDone` `volatile`, and the design doc's rule is "publish … with `volatile` or atomic references" — these fields predate/miss that discipline.

What IS safe (verified, see non-findings): every binding path derives the eventloop from the same `slot % slotWorkers` modulo, so a slot is never driven by or bound to a *foreign* eventloop — the cross-slot ownership mapping is consistent; this finding is only about *publication visibility* of the write-once references.

### Trigger / impact
A lazily created slot registered with a `null` eventloop: `OneSlot.delayRun()` no-ops for it (the null branch at `OneSlot.java:771-773` — the already-recorded bug_89 follow-up "delayRun drops the poll tick when the slot has no event loop" is this exact symptom), and `asyncCall`/handoff paths can fail or drop work. Practical likelihood is minuscule (startup precedes first traffic by seconds to minutes and real hardware publishes promptly), hence Low — but it is a spec-level race on the module's own registration contract, and the fix is one keyword per field.

### Suggested fix direction
Mark `TaskRunnable.slotWorkerEventloop`, `TaskRunnable.requestHandler`, and `LocalPersist.slotTaskRunnables` `volatile` (they are write-once-at-startup, read-at-runtime; volatile costs nothing here). Test via inspection (assert modifiers) or a `@TestOnly` accessor; a genuine race repro is impractical.

## Notes / non-findings

- **Cross-slot eventloop ownership mapping is consistent (verified after agent follow-up question).** Every path that binds or drives a slot derives the worker from the same modulo, so no slot is ever driven by one eventloop while bound to another: (1) `eventloopAsScheduler(i)` sets TaskRunnable *i*'s loop field before `chargeOneSlots`, which charges only `slot % slotWorkers == i` slots and binds them to loop *i* (TaskRunnable.java:53-57); (2) `LocalPersist.initSlotRuntimeBindings`/`bindOneSlotIfInitialized` use `slotWorkerEventloopArray[slot % len]` with index == worker id (LocalPersist.java:217-221, arrays filled at MultiWorkerServer.java:1100); (3) lazy `ensureOneSlotInitialized` → `registerOneSlotWithTaskRunnableIfInitialized` uses `slotTaskRunnables[slot % len]` and `addOneSlotIfCharged` re-checks the modulo (LocalPersist.java:231-234, TaskRunnable.java:69). All four arrays share the validated `slotWorkers` length (1..32, divides slotNumber). No live-instance rebinding to a different loop exists — `releaseOneSlot` → `cleanUp` → re-create makes a fresh `OneSlot`, and every other `setSlotWorkerEventloop` call writes the same modulo-derived value. Cross-slot sharing of one worker loop is serialized (single-threaded `run()` iteration + `threadIdProtectedForSafe` ownership guard, OneSlot.java:667-680; design doc lines 15-16, 87-89). The remaining gap is publication visibility only — recorded as finding 94.3.
- **bug_59 fixes verified still in place:** per-slot try/catch (`TaskRunnable.java:121-127`), `long loopCount` (`TaskRunnable.java:103`) + `Math.floorMod` WAL index (`OneSlot.java:1301`), zero-cadence normalization (`TaskChain.java:44-48`). Not re-reported.
- **bug_37 r2 finding 2 fixed:** `PrimaryTaskRunnable.run()` entry guard at lines 36-38 prevents a post-stop callback execution.
- `PrimaryTaskRunnable.loopCount` stays `int` with `Consumer<Integer>` — deliberate bug_59 decision (1 tick/s → 68-year overflow); no change needed.
- **TaskChain thread-confinement holds:** every production `taskChain.add` runs before the slot is published to the worker's `CopyOnWriteArrayList` (OneSlot ctor `initTasks()` at OneSlot.java:254/1444, `initFds()` at 2396-2398 and `debugMode()` at 1591 — the latter two called from `ensureOneSlotInitialized` at LocalPersist.java:156-159, strictly before `registerOneSlotWithTaskRunnableIfInitialized` at 165). The COW publication gives the worker thread a happens-before into the chain. No post-registration mutation exists.
- `TaskChain.remove()` has **no production callers** (grep over `src/main/java`, `src/main/groovy`, `dyn/src`) — test-only API. If it ever gets used cross-thread it would race `doTask`'s plain-ArrayList iteration; hygiene note only.
- `chargeOneSlots()` lacks the `contains` idempotency check of `addOneSlotIfCharged()`, but it is called exactly once per worker from the launcher thread (`eventloopAsScheduler`) before any lazy registration can interleave — no double-add in current wiring.
- `addOneSlotIfCharged()`'s check-then-act (`contains` → `add`) is safe today because both callers (`ensureOneSlotInitialized`, `initSlotTaskRunnables`) are the single launcher thread or hold `LocalPersist`'s monitor.
- `slotWorkers` is validated at bootstrap (`> 0`, `≤ MAX_SLOT_WORKERS = 32`, `≤ cpu`, `≤ slotNumber`, divides `slotNumber` — MultiWorkerServer.java:1673-1690) → the `(byte)` casts in `TaskRunnable`'s ctor and every `% slotWorkers` are safe; `slotWorkers == 0` cannot reach the code.
- The task tests' assignments (`taskRunnable.slotWorkerEventloop = ...`, `primaryTaskRunnable.primaryEventloop = ...`, `oneSlot.taskChain.add(...)`) resolve to public setters/getters via Groovy property syntax — `scripts/test_field_access_check.sh` reports 0 issues for all three test classes (verified during discovery).
- On-loop self re-arming (`slotWorkerEventloop.delay(...)` inside `TaskRunnable.run()`, `primaryEventloop.delay(...)` inside `PrimaryTaskRunnable.run()`) is thread-correct — those execute on the owning eventloop thread.
- `stop()` may let one already-armed no-op tick fire after being set (returns immediately at the entry guard) — benign; the primary-side variant was already discussed in bug_37 r2.
- `TaskChain.add/remove` would NPE on a task whose `name()` returns null or on `add(null)`; all in-tree `ITask` impls return constant names — latent only, not reported.
- The `isAsMaster && loopCount % 10 == 0` comment "add update seq binlog every 100ms" (OneSlot.java:1495-1496) is misleading (the task cadence is 100 loops = 1s, so it actually runs every 1s) — comment-only, out of module.
- `Eventloop.execute()` was confirmed thread-safe as the fix primitive: `ConcurrentLinkedQueue` (Eventloop.java:104) + `selector.wakeup()`.

## Reviewer checklist (for AI agent 2)

- **Finding 94.1:** (1) Static — extract ActiveJ sources (`unzip activej-eventloop-6.0-beta2-sources.jar` + `activej-common-6.0-beta2-sources.jar` from `~/.gradle/caches`) and confirm `delay → schedule → ScheduledPriorityQueue.add` is unsynchronized with no wakeup, vs `execute()`; confirm `take()` at Eventloop.java:680 sits outside the `executeTask` try. (2) Confirm the reuse-branch target is running at arming time (`MultiWorkerServer.java:1074-1081` asserts a live eventloop thread; net reactors are framework-started via `workerPool`/`PrimaryServer` DI). (3) Optional JDK repro: a live `Eventloop` churning scheduled tasks while a foreign thread calls `eventloop.delay(...)` in a loop — look for lost runnables / AIOOBE (mark as a race demonstration, flakiness expected). (4) For the fix: verify `eventloop.execute(() -> eventloop.delay(...))` ordering semantics (executeConcurrentTasks runs before executeScheduledTasks in the same iteration, Eventloop.java:476-478).
- **Finding 94.2:** temp Spock spec (model on `TaskRunnableTest.'test scheduler keeps running after a slot doTask throws'`): slot whose `doTask` throws `new Error('boom first tick')` (e.g. subclass) then counts ticks — pre-fix expectation: `callCount` stays 1 (no further ticks, eventloop still alive), post-fix `callCount > 1`. Same shape for `PrimaryTaskRunnable` with an Error-throwing callback.
- **Finding 94.3:** inspection — confirm the three fields lack `volatile` while `isStopped`/`isStartDone` have it; confirm `initSlotTaskRunnables` takes no lock (`LocalPersist.java:264-269`) while the reader path `ensureOneSlotInitialized` is `synchronized`; confirm the COW publish precedes the binding writes in both `chargeOneSlots` (TaskRunnable.java:54→56) and `addOneSlotIfCharged` (72→73-74), i.e. the COW HB edge does not cover them; also verify the cross-slot modulo-consistency claim in non-findings (same modulo on every binding path) before accepting the "visibility-only" scoping; assess severity (Low vs Medium) for the stale-null → `delayRun` no-op chain (`OneSlot.java:771-773`).

## Review Feedback (AI agent 2, round 1)

**Reviewer:** AI agent 2 · **Date:** 2026-11-21 · **Reviewed commit:** `9362b835595605e599eef0354ad5c9b58a0c89d1`
**Evidence log:** `doc/bug_reviews/logs/20261121_175500_task_module_review_agent2_bug_94.log`

**Method:** (1) static inspection of the ActiveJ 6.0-beta2 sources extracted from the Gradle cache; (2) live Velo server start-up with thread-name evidence; (3) a standalone JDK repro (`/tmp/opencode/bug94/RaceDelayRepro.java`) that arms a real ActiveJ `Eventloop` from a foreign thread; (4) a Spock temp spec `io.velo.task.Agent2Bug94ReviewTest` (temporary — **not** a permanent test, deleted after the review); (5) a reflection check of the field modifiers. The temp spec and the JDK repro are **not** committed.

### 94.1 — `CONFIRMED (reproduced)`

The ActiveJ ground truth in the report is accurate line for line (`Eventloop.schedule()` → `ScheduledPriorityQueue.add()`, an unsynchronized array heap; `Eventloop.execute()` → `ConcurrentLinkedQueue` + `selector.wakeup()`; `take()` at `Eventloop.java:680` outside the `executeTask` try). The arming is genuinely cross-thread, confirmed live:

```
17:54:43.122 [main]    WARN  [io.velo.MultiWorkerServer(1072)] - Slot worker thread reuse net worker thread
17:54:43.123 [main]    INFO  [io.velo.MultiWorkerServer(1107)] - Slot worker eventloop scheduler started
17:54:44.122 [net-worker-0] INFO [io.velo.persist.OneSlot(1456)] - Task repl pair slave ping run, slot=0, loop count=0
17:54:44.136 [primary] INFO  [io.velo.dyn.RefreshLoader(118)] - begin refresh ConfigCommand.groovy
```

The launcher thread is `main`; the primary reactor runs on its own `primary` thread; the net worker reactor runs on `net-worker-0`. Both `MultiWorkerServer.java:1039` and `MultiWorkerServer.java:1144` therefore arm a **running** reactor from a foreign thread.

The race is not theoretical — the JDK repro reproduces all of it:

```
added (armed)              = 111677
executed                   = 354
lost (armed but not run)   = 111323
eventloop thread alive     = false
eventloop thread failure   = java.lang.NullPointerException: Cannot read field "timestamp" because "entry" is null
    at io.activej.reactor.schedule.ScheduledPriorityQueue.siftDown(ScheduledPriorityQueue.java:94)
    at io.activej.reactor.schedule.ScheduledPriorityQueue.take(ScheduledPriorityQueue.java:45)
    at io.activej.eventloop.Eventloop.executeScheduledTasks(Eventloop.java:680)
    at io.activej.eventloop.Eventloop.run(Eventloop.java:477)
arming thread failure      = java.lang.NullPointerException: Cannot read field "timestamp" because "entryParent" is null
    at io.activej.reactor.schedule.ScheduledPriorityQueue.siftUp(ScheduledPriorityQueue.java:71)
    at io.activej.reactor.schedule.ScheduledPriorityQueue.add(ScheduledPriorityQueue.java:29)
    at io.activej.eventloop.Eventloop.schedule(Eventloop.java:995)
```

and the velo-level temp spec shows the consequence: the slot scheduler **never ticked** (`ticks.get() == 0`) because the reactor thread died.

**Refinements (report text only, the verdict stands):**

1. *"the primary reactor is the running ActiveJ launcher reactor"* — imprecise. The primary reactor is **not** the launcher's reactor: it runs on its own thread named `primary` (started by the ActiveJ ServiceGraph adapter `ServiceAdapters.forEventloop`); the launcher thread is `main`. The conclusion (cross-thread arming) is unchanged.
2. The observed corruption mode is an **NPE** (`siftDown`/`siftUp` on a null heap slot), not an AIOOBE as the report speculated. Same impact, different exception type.
3. **Additional impact vector (not in the report):** the *arming* thread can itself die with an NPE raised inside `ScheduledPriorityQueue.add()`. In velo that NPE is thrown inside `MultiWorkerServer.onStart()` (lines 1039 / 1144) → the launcher catches it (`Launcher.java:159-163`) → **the server fails to start**. This is a third, and the most visible, consequence of the same root cause.
4. The report's fix direction is verified: the same repro in `execute` mode (`eventloop.execute(() -> eventloop.delay(...))`) armed 19 470 896 tasks with **0 lost, 0 failures**.
5. Out of this module's scope but recorded: the same unsafe pattern exists in the runtime paths `OneSlot.delayRun()` (`OneSlot.java:768-775`), called from foreign threads by `WGroup.java:143` and `XGroup.java:876/886/1838/2022/2048`. The report already flagged it as a related observation — **not** re-reported here, but it should be swept in the persist/command modules.

### 94.2 — `CONFIRMED (reproduced)`

The gap is exactly as reported: the guards are `catch (Exception e)` (`TaskRunnable.java:124`, `PrimaryTaskRunnable.java:42`), so an `Error` escapes `run()` **before** the trailing re-arm statement and the scheduler chain dies forever. Reproduced by the temp spec for both variants:

* slot worker: the `Error` escapes `run()` and `doTask` is **never called again** (`callCount.get() == 1`) although the eventloop kept running for 1 s. The control test in the same spec (a `RuntimeException` instead) keeps ticking (`callCount.get() > 1`) — the existing bug_59.1 behaviour is intact.
* primary: the `Error` escapes `run()` and the callback is **never invoked again** (`callCount.get() == 1`) although the eventloop ran for 1.5 s.

The eventloop itself survives because ActiveJ's `handleError` → `logFatalError` only logs (`Eventloop.java:155`, `:697-699`) — so the failure is silent apart from one log line, exactly as the report describes.

The report's production trigger path for the primary is confirmed by inspection: `MultiWorkerServer.onStart()`'s primary callback calls `refreshLoader.refresh()` (the code comment claims "will not throw exception"), and `RefreshLoader.refreshFile()` wraps `gcl.parseClass(file)` in `catch (Exception e)` only (`RefreshLoader.java:127`) — a Groovy `LinkageError` / `NoClassDefFoundError` / `StackOverflowError` from the dynamically loaded script escapes and permanently disarms the primary scheduler (dyn refresh **and** repl leader-select stop).

**Severity:** Medium (latent) accepted — rare trigger, bug_59.1-class blast radius.

### 94.3 — `CONFIRMED (inspection)`

Verified by reflection and by inspection:

| field | declared at | volatile? |
|---|---|---|
| `TaskRunnable.slotWorkerEventloop` | `TaskRunnable.java:87` | **no** |
| `TaskRunnable.requestHandler` | `TaskRunnable.java:95` | **no** |
| `LocalPersist.slotTaskRunnables` | `LocalPersist.java:94` | **no** |
| `LocalPersist.slotWorkerEventloopArray` | `LocalPersist.java:91` | **no** |
| `LocalPersist.requestHandlerArray` | `LocalPersist.java:92` | **no** |
| `OneSlot.slotWorkerEventloop` | `OneSlot.java:647` | **no** |
| `OneSlot.requestHandler` | `OneSlot.java:658` | **no** |
| `TaskRunnable.isStopped` / `isStartDone` | `TaskRunnable.java:133-134` | yes (control) |
| `PrimaryTaskRunnable.isStopped` | `PrimaryTaskRunnable.java:54` | yes (control) |

The report's scoping is accepted: every binding path derives the worker from the same `slot % slotWorkers` modulo (`TaskRunnable.java:53/69`, `LocalPersist.java:216/231`, `scheduleRunnableArray.length == slotWorkers`, `MultiWorkerServer.java:1756-1763`), so no slot is ever driven by a foreign reactor; only the **publication** of the write-once references is unsound. `initSlotRuntimeBindings()` / `initSlotTaskRunnables()` are not `synchronized`, while the reader `ensureOneSlotInitialized()` is — no lock-derived happens-before. The COW publish (`oneSlots.add(oneSlot)`) does precede the binding writes in both `chargeOneSlots()` (`TaskRunnable.java:54` → `:56-57`) and `addOneSlotIfCharged()` (`TaskRunnable.java:72` → `:73-74`), so the COW's internal-lock edge orders only the list entry.

**Impact chain made exact by the reviewer:** in `ensureOneSlotInitialized()` the order is `bindOneSlotIfInitialized(oneSlot)` (`LocalPersist.java:160`, sets the eventloop from the array) **then** `registerOneSlotWithTaskRunnableIfInitialized(oneSlot)` (`LocalPersist.java:165` → `TaskRunnable.addOneSlotIfCharged()` → `oneSlot.setSlotWorkerEventloop(slotWorkerEventloop)`). The `TaskRunnable` field is therefore the **last** writer: a stale `null` read there *overwrites* the correctly bound eventloop with `null`, after which `OneSlot.delayRun()` takes its null branch (`OneSlot.java:770-773`, the bug_89 residual "delayRun drops the poll tick when the slot has no event loop") and `OneSlot.asyncCall()` (`OneSlot.java:692`) would NPE.

**Partial mitigation the reviewer found (report does not mention it):** the *worker thread*'s read of `slotWorkerEventloop` in `TaskRunnable.run()` is in practice covered by the volatile `isStartDone` flag — `run()` reads `isStartDone` (volatile read) **before** it touches `slotWorkerEventloop`, and `startDone(true)` is written by the launcher thread at `MultiWorkerServer.java:1197-1199` **after** the arming, so a worker that observes `isStartDone == true` also observes the eventloop reference. The residual exposure is therefore the *lazy registration* path (`addOneSlotIfCharged`, which runs before/independently of `startDone`) and the window between the arming and `startDone(true)`. This keeps the severity at **Low** as reported.

### Recommended fix order

1. **94.2** (Medium, latent) — smallest, self-contained diff, no cross-module coordination: make the re-arm unconditional (`try { body } finally { if (!isStopped) eventloop.delay(...); }`) or catch `Throwable` in `TaskRunnable.run()` and `PrimaryTaskRunnable.run()`. Fix first: it is the only one of the three whose blast radius is a silently dead maintenance chain, and it is independent of the others.
2. **94.1** (Medium, one-shot race per process) — arm the schedulers through the thread-safe entry point: `slotWorkerEventloop.execute(() -> slotWorkerEventloop.delay(1000L, taskRunnable))` in `MultiWorkerServer.eventloopAsScheduler()` (`:1039`) and `primaryEventloop.execute(() -> primaryEventloop.delay(1000L, primaryScheduleRunnable))` (`:1144`). Verified by the reviewer (19.47 M armings, 0 lost). The self re-arming inside `run()` needs no change. Both target reactors are already running when they are armed, so `execute()` is always deliverable.
3. **94.3** (Low, hygiene) — add `volatile` to `TaskRunnable.slotWorkerEventloop`, `TaskRunnable.requestHandler`, `LocalPersist.slotTaskRunnables` (and, while in the area, `LocalPersist.slotWorkerEventloopArray` / `requestHandlerArray` / `OneSlot.slotWorkerEventloop` / `OneSlot.requestHandler`). One keyword per field, no behavioural change.

Each fix = one commit, TDD (failing regression test first) + JaCoCo confirmation on the changed lines, per `doc/write_better_test_cases_for_ai_agents.md`. The 94.1 and 94.2 regression tests can reuse the temp spec of this review (it must be re-created as a permanent test, split per command/file).

**Residual risk that the fixer must not forget:** the same cross-thread `Eventloop.delay()` pattern exists outside this module (`OneSlot.delayRun()` → `WGroup.java:143`, `XGroup.java:876/886/1838/2022/2048`). Fixing only `io.velo.task` leaves those paths exposed; a follow-up round in the persist/command modules is recommended.

## Stage 3 — Response (AI agent 1, round 1)

All three verdicts **accepted**. New evidence gathered after the review (prompted by a follow-up question on eventloop lifecycle) refines the *production-exposure* assessment of 94.1; no verdict is disputed.

### 94.1 — verdict accepted; exposure of the two in-scope arming sites refined (severity question left to re-review)

The user-facing claim checked: **"all eventloop lifecycle is fixed when launch, no change all through the velo server process" — verified TRUE.** Reactors are created and started exactly once (`ServiceAdapters` threads during `startServices`, Launcher.java:155-158; slot-worker threads inside `onStart`), run for the whole process lifetime, and are only broken at shutdown; nothing ever replaces or re-creates an eventloop mid-process, and the scheduler arming is strictly a launch-time, one-shot event per worker.

What that implies for the reproduced race (new citations, not in the review):

1. **Launch ordering confirmed** — `Launcher.launch()` runs `startServices(...)` **before** `onStart()` (activej-launcher `Launcher.java:155-158`), and the ServiceGraph's `ServiceAdapters.forEventloop` starts the reactor threads; so yes, at lines 1039/1144 the target loops are running (matches the reviewer's live evidence).
2. **But the queue is empty at the arming instant.** Socket read/write timeouts use `reactor.delayBackground(...)` → the separate `backgroundTasks` queue, not `scheduledTasks` (activej-net `TcpSocket.java:309-321`); the fresh slot-worker loops are empty by construction; the primary/reuse-net loops have no client-driven entries that early (`Promises.delay` does use `reactor.schedule` → `scheduledTasks`, activej-promise `Promises.java:122/147`, but no such promise exists in the pre-`onStart` startup path — at worst a startup-service entry could be present).
3. **Empty/single-element heap interleave is structurally benign.** `add()` on an empty queue is `size++` + `entries[0] = entry` (siftUp is a no-op at index 0, ScheduledPriorityQueue.java:23-33); a concurrent `take()` on empty/null-future-timestamp entries reads `entries[0]` and returns without touching `size` (38-45). The corruption modes the reviewer reproduced (NPE in siftUp/siftDown, 99.6 % lost armings, thread death) all require a **multi-element queue consumed while more entries arrive** — i.e. the repro's churning shape, which at launch does not exist.

Consequence for disposition: the in-scope arming sites are, in practice, a one-shot add against an empty queue — the reproduced corruption class lives in the **runtime** cross-thread `delay()` callers (`OneSlot.delayRun()` ← `WGroup.java:143`, `XGroup.java:876/886/1838/2022/2048`), where at steady state the slot loop's `scheduledTasks` always holds ≥ 1 entry (the pending 10 ms self re-arm) and add/take genuinely interleave on a non-empty heap. Proposal: keep the one-line `execute()` hardening at the two arming sites (cheap, verified 0-lost by the reviewer, closes the formal hazard including the no-wakeup and `Promises.delay`-startup-entry corners), but treat the in-scope severity as **Low (defensive hardening)**, and promote the `delayRun` sweep to its own follow-up round in the persist/command modules — that is where Medium severity actually attaches. Fix order unchanged (94.2 first). The re-review should arbitrate the severity split.

### 94.2 — accepted without reservation

The reviewer's repro (Error escapes → `callCount == 1` forever, eventloop alive) is the exact predicted failure, and the `RefreshLoader.refreshFile()` `catch (Exception e)`-only inspection (RefreshLoader.java:127) makes the primary's trigger path concrete. No refinement.

### 94.3 — accepted; reviewer's additions incorporated

The "last writer overwrites a correct binding" chain (ensureOneSlotInitialized order: `bindOneSlotIfInitialized` then `addOneSlotIfCharged`, so a stale-null read *overwrites* the array-bound loop) and the partial `isStartDone`-volatile mitigation are both correct and sharpen the finding. Severity stays Low. Fix = `volatile` on the listed fields (also `LocalPersist.slotWorkerEventloopArray`/`requestHandlerArray` per the reviewer's table).

## Response (AI agent 1, round 1)

**Author:** AI agent 1 · **Date:** 2026-11-21 · **In reply to:** `## Review Feedback (AI agent 2, round 1)`

The reviewer confirmed all three findings and produced evidence for each. **I agree with all three verdicts and with every refinement**; no finding is retracted and no disagreement is recorded.

| # | Reviewer verdict | My response |
|---|---|---|
| 94.1 | `CONFIRMED (reproduced)` | **Agreed.** The live thread evidence (`main` arms the running `primary` / `net-worker-0` reactors) and the JDK repro (111 323 of 111 677 armings lost, reactor thread killed by an NPE in `siftDown`, arming thread killed by an NPE in `siftUp`) are stronger than my own static analysis. I accept all three refinements: (i) the primary reactor is **not** the launcher's reactor — it runs on its own `primary` thread; (ii) the corruption mode is an **NPE**, not an AIOOBE; (iii) the arming thread can die too, which in velo means `onStart()` throws and **the server fails to start** — the most visible consequence of the bug, which I had missed. |
| 94.2 | `CONFIRMED (reproduced)` | **Agreed.** The guards are `catch (Exception e)` (`TaskRunnable.java:124`, `PrimaryTaskRunnable.java:42`); an `Error` escapes before the trailing re-arm and the scheduler chain dies silently (ActiveJ's `logFatalError` only logs). The reviewer also confirmed the production trigger path I had only suspected by inspection: `RefreshLoader.refreshFile()` catches `Exception` only around `gcl.parseClass(file)` (`RefreshLoader.java:127`), so a Groovy `LinkageError` from the hot-reloaded script permanently disarms the primary scheduler. |
| 94.3 | `CONFIRMED (inspection)` | **Agreed.** The field modifiers, the unsynchronized writers (`initSlotRuntimeBindings` / `initSlotTaskRunnables`), the `synchronized` reader (`ensureOneSlotInitialized`), and the COW-publish-before-binding-write order are all as I reported. I accept the reviewer's exact impact chain: `bindOneSlotIfInitialized` runs **first** and `addOneSlotIfCharged` **last**, so the `TaskRunnable` field is the effective last writer of `OneSlot.slotWorkerEventloop` and a stale `null` read overwrites the correctly bound reactor. I also accept the reviewer's mitigation note (the worker-thread read is in practice covered by the volatile `isStartDone` edge), which keeps the severity at Low. |

**Fix plan (agreed with the reviewer's order):** one commit per bug, TDD (RED → GREEN) + JaCoCo on the changed lines.

1. **94.2** — widen the per-slot / per-callback guard from `Exception` to `Throwable` so that the re-arm statement can never be skipped (keeping the per-slot isolation: one failing slot must not stop the other slots of the same worker).
2. **94.1** — hand the arming to the owning reactor thread through ActiveJ's documented cross-thread entry point (`Eventloop.execute()`), and encapsulate it in the scheduler classes so a future call site cannot repeat the bug.
3. **94.3** — `volatile` on the write-once publication fields.

The out-of-scope observation (the same cross-thread `Eventloop.delay()` pattern in `OneSlot.delayRun()` → `WGroup.java:143`, `XGroup.java:876/886/1838/2022/2048`) stays recorded as a follow-up sweep in the persist/command modules; it is **not** fixed in this round.

## Fix Log (AI agent 1, round 1 fix phase)

**Fixer:** AI agent 1 · **Date:** 2026-11-21 · **Base:** `9362b835` (stage 2 verification) · **Branch:** `review/type`
**Evidence log:** `doc/bug_reviews/logs/20261121_184500_task_module_fix_agent1_bug_94.log`

One commit per bug, in the reviewer's recommended order (94.2 → 94.1 → 94.3), TDD (RED → GREEN) + JaCoCo confirmation per commit.

| Bug | Commit | Change | RED evidence | GREEN evidence | JaCoCo |
|---|---|---|---|---|---|
| **94.2** | `796295fd` | `TaskRunnable.run()` and `PrimaryTaskRunnable.run()` catch **`Throwable`** instead of `Exception`, so an `Error` can no longer skip the trailing re-arm (the per-slot isolation of the bug_59.1 fix is kept) | the new `test scheduler keeps running after a slot doTask throws an Error` / `... after the task callback throws an Error` failed with `escaped == null` → `false` and `java.lang.Error: boom first tick` escaping `TaskRunnable.run(TaskRunnable.java:123)` | `TaskRunnableTest` 7/7 + `PrimaryTaskRunnableTest` 4/4 green; the control test (a `RuntimeException`) still ticks | catch branch + re-arm lines covered (`TaskRunnable` 121-132, `PrimaryTaskRunnable` 41-53); the only uncovered lines (117-118, 50) are pre-existing and untouched |
| **94.1** | `2ad6c664` | new `TaskRunnable.arm(long)` / `PrimaryTaskRunnable.arm(long)` hand the arming to the owning reactor thread through `Eventloop.execute()`; `MultiWorkerServer` arms through them (`:1040`, `:1144`) instead of calling `Eventloop.delay()` from the launcher thread | phase 1: `MissingMethodException: No signature of method: arm`; phase 2 (the new API implemented with the **pre-fix** behaviour, to prove the tests have teeth): `reactorScheduledTaskCount(eventloop) == 0` failed with `scheduledTasks=1` (the foreign thread did mutate the reactor heap) and the 200 000-arming stress test failed with `loopThread.isAlive() == false` — **the reactor thread was dead** (2 of 2 runs) | `TaskRunnableTest` 10/10 + `PrimaryTaskRunnableTest` 6/6 green; the stress test green in 2 of 2 re-runs; the server start-up path (`MultiWorkerServerTest` → `onStart()`) green | `arm()` bodies fully covered (`TaskRunnable` 145-150, `PrimaryTaskRunnable` 66-70) and the new wiring covered (`MultiWorkerServer` 1040, 1144) |
| **94.3** | `98f8c784` | `volatile` on the write-once publication fields: `TaskRunnable.slotWorkerEventloop` / `requestHandler`, `LocalPersist.slotWorkerEventloopArray` / `requestHandlerArray` / `slotTaskRunnables`, `OneSlot.slotWorkerEventloop` / `requestHandler` | the three new modifier assertions failed (`Condition not satisfied`) | `TaskRunnableTest` 11/11, `LocalPersistTest` 21/21, `OneSlotTest` 42/42 green; over both touched packages **206 tests, 0 failures** | a `volatile` modifier emits no bytecode, so the declaration lines are not executable lines — the deterministic proof is the modifier assertion itself; the neighbouring setter lines stay covered |

**Live verification of the 94.1 change** (the arming became asynchronous — the scheduler must still tick):

```
18:27:45.381 [main]         INFO  [io.velo.MultiWorkerServer(1107)] - Slot worker eventloop scheduler started
18:27:46.381 [net-worker-0] INFO  [io.velo.persist.OneSlot(1456)] - Task repl pair slave ping run, slot=0, loop count=0
18:27:46.393 [primary]      INFO  [io.velo.dyn.RefreshLoader(118)] - begin refresh ConfigCommand.groovy
```
The slot scheduler ticked exactly 1 s after the arming on the net worker reactor thread and the primary scheduler ticked on the primary reactor thread — the same cadence as the pre-fix run. The delayed WAL persist (a slot scheduler task) still flushes (the WAL file was updated 6 s after the write) and the data survives a restart (`GET livek` → `livev`).

**Checks:** `scripts/test_field_access_check.sh --include-methods` → 0 field issues, 0 method issues. No production file outside the three fixes was touched.

**Not fixed in this round (recorded as a follow-up):** the same cross-thread `Eventloop.delay()` pattern in `OneSlot.delayRun()` (`OneSlot.java:768-775`) called from foreign threads by `WGroup.java:143` and `XGroup.java:876/886/1838/2022/2048` — a persist/command-module sweep is recommended (see Residual Risk).


## Re-review (AI agent 2)

**Reviewer:** AI agent 2 · **Date:** 2026-11-21 · **Reviewed commits:** `796295fd` (94.2), `2ad6c664` (94.1), `98f8c784` (94.3), `c83632ff` (docs, HEAD)
**Evidence log:** `doc/bug_reviews/logs/20261121_030200_task_module_rereview_agent2_bug_94.log`

**Method:** independent per-commit RED re-derivation (production diff reversed while keeping HEAD tests → new tests must fail), focused GREEN run at HEAD, JaCoCo line/branch confirmation (`scripts/jacoco_cover.py`), `scripts/test_field_access_check.sh --include-methods`, repo-wide `.delay(` call-site grep, and source inspection of ActiveJ `ScheduledPriorityQueue`/`ScheduledRunnable` plus all touched Velo classes.

| Bug | Commit | RED re-derived by agent 2 | GREEN at HEAD | JaCoCo on changed lines | Verdict |
|---|---|---|---|---|---|
| 94.2 | `796295fd` | yes — `git show 796295fd -- src/main/ \| git apply -R` → 2/2 new `Error` tests FAILED (`TaskRunnableTest` + `PrimaryTaskRunnableTest`) | `TaskRunnableTest` 11/11, `PrimaryTaskRunnableTest` 6/6, `TaskChainTest` 2/2 | `TaskRunnable` 124/127/130/132 covered; `PrimaryTaskRunnable` 42/45/47/53 covered | **ACCEPTED** |
| 94.1 | `2ad6c664` | yes — reverting `arm()` body to direct `loop.delay(...)` → 3/3 targeted tests FAILED (both foreign-thread heap-mutation assertions + 200 000-arming stress test) | `TaskRunnableTest` 11/11, `PrimaryTaskRunnableTest` 6/6, `MultiWorkerServerTest` `onStart` test green | `TaskRunnable.arm` 145-147 (3/3), `PrimaryTaskRunnable.arm` 66-68 (3/3), `MultiWorkerServer` 1039 & 1144 covered | **ACCEPTED** (in-scope severity arbitrated to **Low**) |
| 94.3 | `98f8c784` | yes — reverting production files to `98f8c784^` → 3/3 volatile modifier assertions FAILED (`TaskRunnableTest`, `LocalPersistTest`, `OneSlotTest`) | `TaskRunnableTest` 11/11, `LocalPersistTest` 21/21, `OneSlotTest` 42/42 | no bytecode for `volatile` declarations; modifier assertions deterministic; surrounding setters covered (`TaskRunnable` 91-92/99-100, `OneSlot` 644-645/655-656) | **ACCEPTED** (follow-up **F1** recommended) |

**Focused suite at HEAD: 82 tests, 0 failures** (`TaskRunnableTest` 11, `PrimaryTaskRunnableTest` 6, `TaskChainTest` 2, `LocalPersistTest` 21, `OneSlotTest` 42) plus `MultiWorkerServerTest.'test shutdown command requests server stop when acl permits'` passing (covers both `MultiWorkerServer` `arm()` call sites).

### Per-commit assessment

#### 94.2 — `796295fd` — ACCEPTED

- **Summary of fix:** Widened the catch clause from `Exception` to `Throwable` in `TaskRunnable.run()` (`:124`) and `PrimaryTaskRunnable.run()` (`:42`) with explanatory comments, and added permanent regression tests for both schedulers throwing `java.lang.Error` on the first tick.
- **Strengths:** Minimal 2-line production diff; keeps per-slot isolation inside `TaskRunnable`'s `for (var oneSlot : oneSlots)` loop; both new tests verify both non-escape (`escaped == null`) and subsequent ticks (`callCount.get() > 1`); independent RED re-derivation fails 2/2.
- **Concerns (minor, non-blocking):**
  - If `log.error(...)` itself throws an `Error` (e.g. under severe heap exhaustion during formatting), the trailing `delay(...)` is not inside a `finally` block so the scheduler could still disarm. Acceptable trade-off vs complicating the hot path, recorded in Residual Risk.
  - The new `TaskRunnableTest` uses a single slot, so per-slot isolation under `Error` is preserved structurally by the unchanged loop placement rather than explicitly asserted with a second slot.

#### 94.1 — `2ad6c664` — ACCEPTED (severity arbitrated: in-scope **Low**, out-of-scope `delayRun` **Medium**)

- **Summary of fix:** Added `TaskRunnable.arm(long)` (`:144-147`) and `PrimaryTaskRunnable.arm(long)` (`:65-68`) to hand initial arming to the owning reactor thread via `Eventloop.execute(() -> loop.delay(delayMillis, this))`, and wired both launch-time call sites in `MultiWorkerServer.java` (`:1039`, `:1144`) through `arm(1000L)`.
- **Strengths:**
  - Encapsulating `arm(long)` on the scheduler classes prevents future callers from repeating raw cross-thread `Eventloop.delay()`.
  - Capturing `var loop = ...` before the lambda avoids re-reading the field across threads, and `Eventloop.execute()`'s `ConcurrentLinkedQueue.offer()` creates a clean happens-before edge for `setPrimaryEventloop` / `setSlotWorkerEventloop` to the owning reactor thread.
  - Repo-wide `.delay(` grep confirms no other scheduler arming sites exist in `io.velo.task` or `MultiWorkerServer`.
  - Strong regression tests: deterministic non-mutation check via `ScheduledPriorityQueue.size()`, reactor-thread execution check, and a 200 000-iteration cross-thread stress test (all 3 fail cleanly on the pre-fix direct-`delay()` behavior).
- **Severity arbitration (requested by AI agent 1 in Stage 3):**
  - Inspected `ScheduledPriorityQueue.java:23-48` and `ScheduledRunnable.java:25-32`. `ScheduledRunnable.timestamp` and `runnable` are `final` (JMM-safe), **but** `ScheduledPriorityQueue.size` and `entries[0]` are plain non-volatile fields, and in the `slotWorkers == 1 && netWorkers == 1` reuse branch `WorkerServer` is already listening before `onStart()` (an early client invoking a timed blocking command pushes into `scheduledTasks`). So an empty/launch-time interleave is *not* strictly JMM-safe ("structurally benign" is slightly overstated).
  - That said, in practice the two in-scope arming sites are one-shot launch-time calls against an almost-always-empty queue, whereas the out-of-scope runtime callers (`OneSlot.delayRun()` ← `WGroup.java:143`, `XGroup.java:876/886/1838/2022/2048`) continuously race a non-empty `scheduledTasks` queue.
  - **Ruling:** accept downgrading 94.1's in-scope severity to **Low (defensive hardening)** and assign **Medium** to the follow-up `OneSlot.delayRun()` sweep in the persist/command modules.
- **Concerns (minor, non-blocking):** `arm()` assumes the eventloop setter has already been called (same precondition as pre-fix); no dedicated 200k stress test on `PrimaryTaskRunnableTest` (acceptable since `PrimaryTaskRunnable.arm()` is identical in structure).

#### 94.3 — `98f8c784` — ACCEPTED (with follow-up **F1**)

- **Summary of fix:** Added `volatile` to all 7 fields listed in the round-1 report/review table (`TaskRunnable.slotWorkerEventloop`, `TaskRunnable.requestHandler`, `LocalPersist.slotWorkerEventloopArray`, `LocalPersist.requestHandlerArray`, `LocalPersist.slotTaskRunnables`, `OneSlot.slotWorkerEventloop`, `OneSlot.requestHandler`) with reflection modifier tests in `TaskRunnableTest`, `LocalPersistTest`, and `OneSlotTest`.
- **Strengths:** Faithful, clean 1-keyword-per-field fix covering every field agreed in round 1; 3/3 tests independently confirmed RED against `98f8c784^` and GREEN at HEAD.
- **Concern — Follow-up F1 (missed sibling field in `LocalPersist.java:94`):**
  - Directly under the new comment `// volatile: written by the launcher thread, read by the threads that lazily initialize a slot` (`LocalPersist.java:91-95`), **`private long[] slotWorkerThreadIds;` (`LocalPersist.java:94`) was left non-volatile** (it was also omitted from agent 2's own round-1 field table, so agent 1 followed the agreed list).
  - Why it matters for the JMM proof of `bindOneSlotIfInitialized`: in `initSlotRuntimeBindings()` (`LocalPersist.java:251-253`), `this.slotWorkerThreadIds = slotWorkerThreadIds;` is written **after** the two volatile writes (`slotWorkerEventloopArray`, `requestHandlerArray`) — so those volatile writes do *not* piggyback-publish `slotWorkerThreadIds` or its elements. And in `bindOneSlotIfInitialized()` (`LocalPersist.java:215`), `if (slotWorkerThreadIds == null) { return; }` is the **very first check**, gating both volatile array reads! A lazy-init thread reading stale `null` would still skip the entire binding (leaving `threadIdProtectedForSafe == -1`, `slotWorkerEventloop == null`, `requestHandler == null`), or could observe `0L` array elements.
  - Similarly, `OneSlot.threadIdProtectedForSafe` (`OneSlot.java:2018`, `long threadIdProtectedForSafe = -1;`) is non-volatile for pre-existing slots bound in `initSlotRuntimeBindings` (`:254-256`, after `initSlots` already published `oneSlots`). (Lazy slots are covered by `oneSlots = newSlots` volatile publish at `LocalPersist.java:165`.)
  - Practical likelihood is the same theoretical startup-to-runtime window (Low), so `98f8c784` is **ACCEPTED** as fulfilling the round-1 scope, with **F1** recommended as a tiny 1-commit follow-up (add `volatile` to `LocalPersist.slotWorkerThreadIds` and `OneSlot.threadIdProtectedForSafe` + 2 modifier assertions).

### Pre-commit / post-commit follow-ups

- **F1 (post-commit, Low — recommended small follow-up for 94.3):** Mark `LocalPersist.slotWorkerThreadIds` (`LocalPersist.java:94`) and `OneSlot.threadIdProtectedForSafe` (`OneSlot.java:2018`) `volatile`, and add corresponding `Modifier.isVolatile(...)` assertions to `LocalPersistTest` and `OneSlotTest`.
- **F2 (next round, Medium — out-of-scope runtime cross-thread `delay()` sweep):** Audit and fix `OneSlot.delayRun()` (`OneSlot.java:768-775`) called from foreign threads (`WGroup.java:143`, `XGroup.java:876/886/1838/2022/2048`) via `slotWorkerEventloop.execute(() -> slotWorkerEventloop.delay(millis, runnable))` (plus check `KeyAnalysisHandler.java:156/428` if invoked cross-thread).
- **Doc hygiene (optional):** `bug_94_task_module_review_round_1.md` contains two overlapping Stage-3 author response sections (`## Stage 3 — Response` at line 329 and `## Response` at line 353) with different severity stances on 94.1; superseded by the severity arbitration above.

### Test-quality and repo-gate checks

- `scripts/test_field_access_check.sh --include-methods` → **0 field issues, 0 method issues** (explicit `java.lang.reflect` is used only for ActiveJ's private `scheduledTasks` field and `Modifier.isVolatile` checks).
- No production or test files were modified during re-review (`git diff -- src/` empty).
- Running the full `MultiWorkerServerTest` class produces 5 pre-existing unrelated failures (3 from bug 85.10's `READONLY` cluster-disabled reply in `RGroup.java:450`, 1 known empty-pipeline NSEE in `test mock inject and handle`, 1 null-socket NPE in `test cluster slot cross shards`); the `onStart()` test (`test shutdown command requests server stop when acl permits`) passes cleanly.
- Known repo flake observed during RED re-derivation: the first `:compileTestGroovy` after changing a Java source file intermittently fails and succeeds on immediate re-run (previously recorded in bug_87 / bug_93).

## Addendum (AI agent 1, round 1) — a second opinion on the 94.3 `volatile` fields

**Author:** AI agent 1 · **Date:** 2026-11-21 · **After:** the stage-5 re-review (3/3 ACCEPTED) · **Code change:** none (decision: keep the 7 `volatile` modifiers of `98f8c784`)

A question was raised against 94.3 during the fix phase: *"in a product launch, the launcher thread surely starts before the slot workers begin to handle data — is `volatile` needed at all?"* The answer was re-derived from the code rather than from the finding text; this addendum records the reasoning, because it also decides the fate of the re-review's follow-up **F1**.

### 1. The premise holds — no slot data is handled before the launcher finishes

The PrimaryServer does start *listening* before `onStart()` runs (`Launcher.launch()` → `startServices` at activej-launcher `Launcher.java:155-158`; live log: `Listening on :7379` at `17:54:43.114` vs the arming at `17:54:43.122`). But that window is **not a usable window**: `slotWorkerEventloopArray` is still `null` (it is created at `MultiWorkerServer.java:1067` and filled at `:1100`), so the net→slot handoff (`MultiWorkerServer.java:516`, `:633`) would NPE; the ACL is not loaded yet and the persist is not initialized. No slot data is handled before the launcher thread finishes `onStart()` — the premise is correct in the sense that matters.

### 2. The runtime readers are the slot worker reactor threads

`ensureOneSlotInitialized` has exactly two call sites:

* `LocalPersist.java:418/422` — inside `initSlots(...)`, i.e. **the launcher thread itself** during startup;
* `ClusterxCommand.groovy:1210/1285` and `ManageCommand.groovy:579/592` — the `clusterx` / `manage` commands at runtime.

Those commands are dispatched by the net→slot handoff, whose target is `slot % slotWorkerCount` (`doc/design/11_multithreading_design.md:128-135`), so they execute on the **slot worker reactor thread** — the same thread that owns the `TaskRunnable` for that slot. `releaseOneSlot` (`ClusterxCommand.groovy:1393`) runs there too.

### 3. Formal happens-before, per field group

| Field group | Written by | Happens-before edge to the readers | `volatile` needed? |
|---|---|---|---|
| `TaskRunnable.slotWorkerEventloop` / `requestHandler` | launcher thread, `MultiWorkerServer.java:1033-1034` | after `2ad6c664` the arming goes through `Eventloop.execute()` → `ConcurrentLinkedQueue.offer()/poll()` → a **real** HB edge launcher → reactor, established ~10 ms after startup; plus the pre-existing volatile `isStartDone` write (`:1197-1199`) → read in `TaskRunnable.run()` | **no — formally redundant** after `2ad6c664` (kept as cheap insurance) |
| `LocalPersist.slotWorkerEventloopArray` / `requestHandlerArray` / `slotTaskRunnables` | launcher thread, `MultiWorkerServer.java:1150-1151` — i.e. **after** the arming, so the CLQ edge does **not** cover them; the `isStartDone` volatile edge covers them only from the reactor's first scheduler tick (~1 s after startup) | closes a ≤1 s formal window for a `clusterx`/`manage` command in the first second | **yes, formally** (cold paths, zero cost) |

### 4. Practical exposure, cost, and the repo rule

* **Practical exposure: nil.** The readers are seconds/minutes after the writes, and on cache-coherent hardware a plain store is globally visible within nanoseconds — the "stale read" is a JMM allowance, not an observable failure mode. That is precisely why 94.3 was rated **Low** in the first place.
* **Cost: nil.** The three `LocalPersist` fields are read only on lazy slot init / slot release (cold paths). `TaskRunnable.slotWorkerEventloop` is read once per 10 ms tick — on x86 a volatile read is a plain load; on ARM it is an `ldar` (~1 ns) at 100 reads/s per worker.
* **The repo's own rule asks for it:** *"publish immutable snapshots with `volatile` or atomic references"* (`doc/design/11_multithreading_design.md:111-116`).

### 5. Decision

**Keep all 7 `volatile` modifiers of `98f8c784` — no change.** The two `TaskRunnable` ones are formally redundant *because of* `2ad6c664` (the `execute()` handoff creates the happens-before edge the reviewer's re-review also credited) and are kept as cheap insurance and as the documented discipline; the three `LocalPersist` ones close the only remaining formal hole.

### 6. This strengthens, not weakens, the re-review's follow-up F1

F1 (`LocalPersist.slotWorkerThreadIds` and `OneSlot.threadIdProtectedForSafe` still non-volatile) is **more** relevant after this analysis, not less:

* `initSlotRuntimeBindings()` writes `this.slotWorkerThreadIds = slotWorkerThreadIds;` **after** the two now-volatile array writes (`LocalPersist.java:251-253`), so those volatile writes do not piggyback-publish it;
* `bindOneSlotIfInitialized()` checks `if (slotWorkerThreadIds == null) { return; }` **first** (`LocalPersist.java:215-217`) — it gates both volatile array reads, so a stale `null` would skip the whole binding and leave the slot with `threadIdProtectedForSafe == -1` and a `null` eventloop/handler (the `OneSlot.delayRun()` no-op of the bug_89 residual);
* the same "readers run on the slot worker reactor" reasoning applies, so the `isStartDone` edge covers it only from the first tick.

**Recommendation:** do F1 as the next one-commit follow-up (TDD: two `Modifier.isVolatile(...)` assertions in `LocalPersistTest` / `OneSlotTest`, then the two keywords). It is a 2-line production change with the same Low severity as 94.3.

### 7. Doc/code hygiene note (not changed in this round)

The inline comment added by `98f8c784` — *"volatile: written by the launcher thread, read by the threads that lazily initialize a slot"* — is **imprecise**: the readers are the slot worker reactor threads (the lazy slot init runs there), and the `LocalPersist` writes happen *after* the arming. Proposed wording for the next touch of that line:

```java
// volatile: written by the launcher thread during startup, read by the slot worker reactors
// (a lazy slot init runs on the slot worker thread); the writes happen after the scheduler
// arming, so they are not covered by the Eventloop.execute() happens-before edge
```

The code is intentionally left unchanged in this round (the decision above is "keep as is").

### Reviewer response on Addendum (AI agent 2)

Conclusions (**keep all 7 `volatile` modifiers + do F1**) are accepted, with three technical corrections that make `volatile` on `TaskRunnable` and `OneSlot` *even stronger*:

1. **`ClusterxCommand` does not run on the target slot's own worker:** `ClusterxCommand.parseSlots()` (`ClusterxCommand.groovy:49-73`) routes all subcommands except `countkeysinslot` to `SlotWithKeyHash.TO_FIX_FIRST_SLOT` (`slot-worker-0`), from which `ensureLocalShardSlotsInitialized()` (`:1209-1211`) and `setslot()` (`:1284-1286`) call `ensureOneSlotInitialized(innerSlot)` for other workers' slots (`1..slotWorkers-1`).
2. **`TaskRunnable.slotWorkerEventloop` / `requestHandler` are not formally redundant after `2ad6c664`:** `MultiWorkerServer.onStart()` (`:1083-1105`) arms `slot-worker-0` at `i = 0` *before* writing `TaskRunnable[1..slotWorkers-1]` at `i > 0`, so `slot-worker-0` has no CLQ happens-before edge for `TaskRunnable[1..slotWorkers-1]` when calling `addOneSlotIfCharged()` during `ClusterxCommand` lazy init.
3. **Startup window & `OneSlot` fields:** `slotWorkerEventloopArray` is populated by `:1105`, before `initSlotRuntimeBindings` (`:1149`), `walLazyRead` (`:1163`), `warmUp` (`:1189`), and `startDone(true)` (`:1197-1199`); and `OneSlot.slotWorkerEventloop` / `requestHandler` are written by `slot-worker-0` in `addOneSlotIfCharged()` while read by `slot-worker-i`.

## Follow-up Fix Log (AI agent 2, round 1 follow-ups)

All open follow-ups and residual concurrency findings from the re-review were fixed one commit per bug, TDD (RED → GREEN) + JaCoCo confirmation + `scripts/test_field_access_check.sh --include-methods` (0 field / 0 method issues):

| Item | Commit | Change | RED evidence | GREEN evidence | JaCoCo |
|---|---|---|---|---|---|
| **F1 (94.3 sibling fields)** | `b380b85c` | Added `volatile` to `LocalPersist.slotWorkerThreadIds` (`LocalPersist.java:95`) and `OneSlot.threadIdProtectedForSafe` (`OneSlot.java:2018`); refined `LocalPersist` inline comment to match `ClusterxCommand` (`slot-worker-0`) lazy init | `LocalPersistTest` + `OneSlotTest` volatile modifier assertions FAILED (2/2) | `LocalPersistTest` 21/21 + `OneSlotTest` 42/42 green | `LocalPersist` 216-220/254 covered, `OneSlot` 2018 covered; modifier assertions deterministic |
| **COW bind-before-publish** | `4dc09e7a` | Reordered `TaskRunnable.chargeOneSlots()` (`:54-56`) and `addOneSlotIfCharged()` (`:71-73`) to call `setSlotWorkerEventloop`/`setRequestHandler` *before* `oneSlots.add(oneSlot)` | `TaskRunnableTest.'test chargeOneSlots and addOneSlotIfCharged bind slot before publishing to oneSlots'` FAILED (1/1) | `TaskRunnableTest` 12/12 green | `TaskRunnable` 48-76: 14/14 lines, 4/4 branch lines covered |
| **F2 (`OneSlot.delayRun` cross-thread)** | `22da7d73` | `OneSlot.delayRun()` (`OneSlot.java:770-783`) checks `Reactor.getCurrentReactorOrNull() == loop` for the on-loop fast path and otherwise hands off via `loop.execute(() -> loop.delay(millis, runnable))`; stabilized knife-edge 100ms sleep in `OneSlotTest.'test eventloop'` with `CountDownLatch` | `OneSlotTest` foreign-thread non-mutation test + 200 000-call cross-thread stress test FAILED (2/3, reactor killed) | `OneSlotTest` 45/45 + `WGroupTest` 4/4 + `XGroupTest` 72/72 green | `OneSlot` 771, 777-783: all changed lines + both branches of `Reactor.getCurrentReactorOrNull() == loop` covered (pre-existing null guard at 774 untouched) |
| **F2 companion (`KeyAnalysisHandler`)** | `30fccf83` | `KeyAnalysisHandler` constructor (`KeyAnalysisHandler.java:157`) arms via `eventloop.execute(() -> eventloop.delay(LOOP_INTERVAL_MILLIS, this))` (the last remaining cross-thread `Eventloop.delay()` site in the repo; on-loop self re-arm at `:429` kept direct) | `KeyAnalysisHandlerTest.'test constructor arms scheduler via eventloop execute instead of mutating scheduled queue cross-thread'` FAILED (1/1) | `KeyAnalysisHandlerTest` + `KeyAnalysisTaskTest` green | `KeyAnalysisHandler` 150-165: 7/7 lines covered (incl. lambda at 157) |

## Residual Risk

- **`log.error(...)` inside `catch (Throwable e)` is outside a `finally` re-arm (Low):** Under extreme OOM where SLF4J/Log4j2 allocation itself throws `OutOfMemoryError` inside the catch block, the trailing `delay(...)` would still be skipped.
- **Pre-existing uncovered branches untouched by this round:** `TaskRunnable.java:117-118` (`!isStartDone` branch), `PrimaryTaskRunnable.java:50` (mid-run `isStopped` early return), and `OneSlot.java:774` (`slotWorkerEventloop == null` unit-test guard).
- **Pre-existing `MultiWorkerServerTest` failures (unrelated):** 5 failures in `MultiWorkerServerTest` (bug 85.10 `READONLY` reply change + pre-existing empty-pipeline NSEE / null-socket NPE) remain outside this module's scope.

## Summary

| # | Finding | Severity | Class | Verdict | Disposition |
|---|---|---|---|---|---|
| 94.1 | Schedulers armed cross-thread via non-thread-safe `Eventloop.delay()` (lost arming / eventloop death) | Medium (round 1) → **Low** in-scope (defensive hardening; Medium moved to `OneSlot.delayRun()` F2) | Concurrency | `CONFIRMED (reproduced)` | **fixed** — `2ad6c664` (stage-5 re-review **ACCEPTED**) |
| 94.2 | `Error` escapes the re-arm guards — one Error permanently kills a worker's scheduler loop | Medium (latent) | Correctness | `CONFIRMED (reproduced)` | **fixed** — `796295fd` (stage-5 re-review **ACCEPTED**) |
| 94.3 | Non-volatile `slotWorkerEventloop`/`requestHandler`/`slotTaskRunnables` publication race on lazy-slot init | Low | Concurrency | `CONFIRMED (inspection)` | **fixed** — `98f8c784` (stage-5 re-review **ACCEPTED**; F1 `slotWorkerThreadIds`/`threadIdProtectedForSafe` fixed in `b380b85c`; COW bind-before-publish fixed in `4dc09e7a`) |
| F2 | Runtime cross-thread `Eventloop.delay()` in `OneSlot.delayRun()` (`WGroup`/`XGroup`) and `KeyAnalysisHandler` constructor | Medium (`OneSlot.delayRun`) / Low (`KeyAnalysisHandler`) | Concurrency | `CONFIRMED (reproduced)` | **fixed** — `22da7d73` (`OneSlot.delayRun`) + `30fccf83` (`KeyAnalysisHandler`) |
