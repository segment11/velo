# Thread-Ownership Phase 4 — Request-on-Stack Evaluation (Gap 5 Decision) Implementation Plan

> **WITHDRAWN — do not execute.** Closed by human ruling on 2026-12-22 before review: the promise-based
> cross-thread model stays. This file is kept only as the evidence record for Revision 4 of
> `docs/plans/2026-12-02-thread-ownership-model-design.md`. The tasks below were never approved and never run.
Date: 2026-12-22
Status: Withdrawn 2026-12-22 — human ruling: "I think currently 'promise' based cross thread is ok, no need to change". Not approved, never executed. Kept only as the Stage 0 evidence record for Revision 4 of the design doc; the decision itself lives there (`docs/plans/2026-12-02-thread-ownership-model-design.md`, "Revision 4 — Phase 4 Outcome").
Related: docs/plans/2026-12-02-thread-ownership-model-design.md (full), doc/design/11_multithreading_design.md (full), doc/design/04_command_processing_design.md (`:85-105`, `:166-176`, `:246-268`), doc/design/01_overall_architecture.md (`:26-52`), docs/plans/2026-12-08-thread-ownership-phase3-plan.md (`:186-260`, `:1333-1394`), docs/plans/2026-12-04-thread-ownership-phase2-plan.md (`:263`, `:343-355`, `:362`, `:425`, `:1495-1519`, `:1763`, `:1787-1793`, `:1949-1950`, `:2604-2611`), doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md (`:235-256`, `:317-335`, `:456-467`), AGENTS.md, doc/skills/velo-design-plan/templates/plan.md, `$JAVA_HOME/lib/src.zip` (Temurin 21.0.9: `java.base/java/lang/VirtualThread.java`, `Thread.java`, `jdk/internal/vm/Continuation.java`, `module-info.java`), `io.activej:activej-eventloop:6.0-beta2` (javap)

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** decide Gap 5 of the thread-ownership design — "a request is a closure chain, not a stack" (`docs/plans/2026-12-02-thread-ownership-model-design.md:54-58`) — with numbers, by evaluating a per-slot single-carrier *request-on-stack* (the request body suspends on its home slot worker and resumes there) against the status quo on JDK 21, and deliver the design's Phase 4 exit criterion: *a decision doc, not code* (`:248`, `:458`).

**Architecture:** evaluation only — no production path changes. Three instruments: (1) an audit of the suspension surface by exact `rg` commands; (2) the JDK 21 facts the decision rests on, as a public-API Spock spec in the normal test tree (kept, as the re-evaluation tripwire); (3) a quarantined Gradle source set `spike` (not wired into `test` / `check`) holding two request-on-stack runners — **C** (raw `jdk.internal.vm.Continuation` resumed by the home loop; needs `--add-exports java.base/jdk.internal.vm=ALL-UNNAMED`) and **V** (a virtual thread whose scheduler is the home loop, injected through the package-private `VirtualThread` constructor; needs `--add-opens java.base/java.lang=ALL-UNNAMED`) — plus a closed-loop measurement runner and two representative command rewrites. The decision is made by a rule pre-registered in this plan (D4), applied to the numbers. **Do not change:** anything under `src/main` or `dyn/src`; `src/test` except the one new probe spec; the wire protocol and command semantics; the `AsyncReply` / `CommandResult` contract, `SlotHub`, `ShardOwner`, `ShardOpts`, `ShardStorage`; the `test`, `jmh` and `jar` blocks of `build.gradle`; both static gates keep reporting 0.

**Tech Stack:** Java 21 (Temurin 21.0.9+10, the only JDK on the machine), Groovy/Spock, Gradle 8.14, JaCoCo (relevant to the kept probe spec only), JFR public API (`jdk.jfr`).

<!-- Large plan: Current Behavior / Target Behavior / Suspension-Surface Audit (the Phase 4 analogue of a Command Path Audit) / Open Review Question -->

## Current Behavior

1. **A request that never suspends** runs to completion on one slot worker with a per-request `BaseCommand` (`src/main/java/io/velo/RequestHandler.java:640-646`; the reuse bug that motivated this is Bug 96, fixed by `5a9ad6fd`, `doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md:464`). Gap 5 does not apply to it.
2. **A request that suspends** returns an `AsyncReply` and continues through closures. The audit below lists seven shapes; four carry the structure Gap 5 is about: cross-slot fan-out + combine (`MGroup.java:418, 429-431, 502-560`); blocking waiter + timeout with a one-shot arbiter (`BGroup.java:1336-1378`, `RGroup.java:1026-1047`, `BlockingList.java:203-205`); a multi-hop chain whose hops nest and whose blocking step must stay on the source worker (`RGroup.java:1089-1151`); and a coordinator with listener and timer lists (`WGroup.java:129-243`).
3. **What Bug 96 left open.** Bugs 96.2–96.4 were *reused-instance* races (`doc/bug_reviews/bug_96_...:235-237`, `:317-325`); per-request instances (`:464`) plus hand-written snapshots (`:465-467`) closed them. With per-request instances the residual of Gap 5 is **structure**, not a data race on a command: (a) each continuation runs on whichever loop completes the previous step, and the code must reason about it (`RGroup.java:1114-1116`, pinned by `src/test/groovy/io/velo/command/RGroupMoveChainThreadTest.groovy:38-84`); (b) one reply is completed from several places — **142** lexical `asyncReply.complete*` / `Reply.complete*` sites in `src/main` + `dyn/src` (command below), and an uncaught exception in a continuation leaves the client hanging (Bug 96.2, `doc/bug_reviews/bug_96_base_command_reuse_data_race_review_round_1.md:241-246`); (c) suspension forces hand-written hoists of the request state the continuation will need (`RGroup.java:1051, 1096-1099`; `BGroup.java:1328-1329`).
4. **Nothing structural guards (a)–(c) for new async commands.** `scripts/slot_hub_capture_check.sh` runs `io.velo.tools.SlotHubCaptureCheck` (`scripts/slot_hub_capture_check.sh:88-91`), whose R1/R2 rules reject capturing a `BaseCommand` / `RequestHandler` inside a `SlotHub` hand-off lambda only; continuations attached with `whenComplete` / `then` / `reactor.delay` *inside* the command are unchecked; thread placement is pinned only by dedicated specs (for example `src/test/groovy/io/velo/command/RGroupMoveChainThreadTest.groovy:38-84` and `src/test/groovy/io/velo/command/WGroupTest.groovy:533`), not by any checker.
5. **JDK 21 gives no supported way to confine a virtual thread to one carrier** (JDK facts J1–J3 below), which is why the design scheduled an evaluation instead of an implementation (`docs/plans/2026-12-02-thread-ownership-model-design.md:100-103`, `:270`).

## Target Behavior

- The suspension surface of the code base is counted at a named commit by re-runnable commands, and classified by shape.
- Every JDK 21 fact the decision rests on is an executable spec; the ones that a future JDK can change act as the re-evaluation tripwire (Q3).
- Two request-on-stack runners exist in a quarantined source set and are characterised: where a resumed body runs, whether a parked request stalls its slot, whether the ownership model survives unchanged, what a suspension costs (throughput, p50/p99 latency, allocation per request, retained heap per parked request).
- Two representative commands are rewritten in request-on-stack style and measured for structure (nesting, completion sites, hoists) against their production counterparts, with parity specs.
- A decision doc records the pre-registered rule, the numbers, the decision and the re-evaluation triggers; the design doc and the multithreading design doc point at it.
- **No production code changes.** `git diff --stat bf916ca2..HEAD -- src/main dyn/src` prints nothing after every task.

## Suspension-Surface Audit (at `bf916ca2`, lexical, upper bound)

Exact commands are in Task 1. Numbers:

| Measure | Count | Note |
|---|---|---|
| `SlotHub.(invoke\|invokeAll\|invokeFuture\|invokeAllFuture\|post)(` in `src/main` + `dyn/src` | **88** in 25 files | `invoke` 57, `invokeAll` 8, `invokeFuture` 0, `invokeAllFuture` 2, `post` 21 |
| `new AsyncReply(` | **72** in 21 files | 69 outside `src/main/java/io/velo/reply/AsyncReply.java` |
| `reactor.delay(` in `src/main/java/io/velo/command` | **7** | `BGroup.java:1368, 1392, 1725, 1994, 2018, 2151`; `RGroup.java:1037`; plus `WGroup.java:237` (`coordinatorLoop.delay`) and `XGroup.java:231` (`loop.delay`, replication long-poll) |
| `.then(\|.whenComplete(\|.thenCompose(\|.thenApply(\|.thenAccept(\|.exceptionally(\|.handle(` | **89** in 35 files | 55 inside `src/main/java/io/velo/command` |
| `asyncReply.complete*(` / `Reply.complete*(` | **142** | completion sites |
| `Promises.all(` / `Promise.all(` / `Promises.toArray(` | **21** | combine points |
| `= this.socket;` hoists | **5** | `RGroup.java:1051`; `BGroup.java:1329, 1679, 1944, 2104` |
| `final … = servicesSnapshot();` hoists | **5** | |
| `List.copyOf(slotWithKeyHashListParsed)` hoists | **5** | |
| `synchronized` | **78** in 16 files, **0** on the command path | command path = `src/main/java/io/velo/command`, `SlotHub.java`, `BaseCommand.java`, `RequestHandler.java`, `ShardStorage.java`, `reply/` |

Shapes (the entry points that suspend; `new AsyncReply(` sites are counted per shape and sum to 69, the `SlotHub` column is per file and overlaps between shapes):

| Shape | Production anchors | `new AsyncReply(` | `SlotHub.*(` in these files |
|---|---|---|---|
| S1 cross-slot fan-out + combine | `MGroup.java:333-335` (`mget`), `:408-431` (`mset`), `:502-560` (`msetnx`, two nested `Promises.all(...).whenComplete`); `SGroup.java:1435, 1539, 1714, 1991-2173, 2247`; `ZGroup.java:1512, 1537, 1742, 1978`; `BGroup.java:743` (`bitop`); `RGroup.java:309` (`randomkey`), `:447` (`rename`); `PGroup`, `FGroup`, `GGroup`, `IGroup`, `DGroup`, `KGroup`, `LGroup`, `EGroup`, `CGroup`, `AGroup` | 37 | 58 |
| S2 blocking waiter + timeout | `BGroup.java:1296` (`blpop`), `:1612` (`blmpop`), `:1911` (`bzpop`), `:2037` (`bzmpop`); `ZGroup.java:2788` (`zmpop`); `BlockingList.java:385-397, 461-645` | 7 | 23 |
| S3 multi-hop chain with a blocking step | `RGroup.java:828-1151` (`move`, `doBlockWhenMove`, `moveBlockCrossWorker`), `BlockingList.java:520, 573` (move wake-up) | 3 | 11 |
| S4 coordinator (listener + timer lists) | `WGroup.java:129-243` | 1 | 1 |
| S5 replication long-poll | `XGroup.java:222-236` | 1 | 0 |
| S6 bulk load (bounded-concurrency futures, replies after all writes) | `MyRDBVisitorEventListener.java:97-196` | 0 | 10 |
| S7 control plane — Groovy topology apply and `SLAVEOF` | `dyn/src/io/velo/command/ClusterxCommand.groovy` (13), `ManageCommand.groovy` (4), `InfoCommand.groovy` (1); `SGroup.java:803-852` (`slaveof`, 2) | 18 (+2) | 10 |

The remaining `SlotHub` sites sit in files with no `AsyncReply`: `LocalPersist.java` (2), `SocketInspector.java` (1), `DictMap.java` (1).

## Open Review Question

### Q1 — Which request-on-stack runners does the spike build? **(needs a human ruling)**

**Options:** (a) both C and V; (b) V only — the design's literal wording, "per-slot single-carrier virtual-thread scheduler spike" (`docs/plans/2026-12-02-thread-ownership-model-design.md:248`); (c) C only.

**Plan assumes (a).** V is the proxy for "what a future public per-scheduler API would buy": even with a public scheduler hook, everything else observed under V stays (`Thread.currentThread()` is the virtual thread; carrier thread-locals are invisible). C is the only shape that works on JDK 21 *today* with the ownership model untouched. Measuring one without the other cannot answer "wait for the API, or not". **If ruled (b):** delete the C runner, its specs and the `--add-exports` flag; R2 predicts no compatible variant. **If ruled (c):** delete the V runner, its specs and the `--add-opens` flag; the decision doc's "future JDK" section rests on static JDK facts only.

### Q2 — Is a JDK-internal API dependency admissible in production on JDK 21? **(needs a human ruling)**

**Options:** (a) no — neither `--add-exports java.base/jdk.internal.vm` nor `--add-opens java.base/java.lang` may appear in a production launch; (b) `--add-exports java.base/jdk.internal.vm=ALL-UNNAMED` is acceptable (C only); (c) both are acceptable.

**Plan assumes (a).** Consequence: neither runner is *adoptable now*; the best outcome of Phase 4 is then "defer with triggers", and the numbers decide whether a trigger is worth writing and what adoption would cost. The question is still put to the human because it is a policy call, not a technical one. **If ruled (b) or (c):** the `adopt-now` branch of D4 becomes reachable for C (b) or for C and V (c); nothing else in the plan changes — `adopt-now` still produces no production code inside this plan (D4).

### Q3 — What happens to the spike artifacts after the decision? **(needs a human ruling)**

**Options:** (a) delete `src/spike/**`, the `spike` block of `build.gradle` and the bench script; keep the public-API probe spec and the decision doc; the prototype stays reachable through git history (the decision doc names the commit); (b) keep everything in-tree, quarantined, for re-runs; (c) delete everything, including the probe spec.

**Plan assumes (a).** Quarantined code that no gate runs rots silently (a Gradle or JDK upgrade breaks it and nobody notices); the probe spec is the one artifact whose failure is *meaningful*. Under (a) the probe spec's methods that pin an absence (no scheduler hook, no export, no open) or a pinning behaviour fail loudly after a JDK upgrade — that is the re-evaluation signal, stated in its class Javadoc. **If ruled (b):** Task 6 keeps the source set and the block and records how to re-run it. **If ruled (c):** the decision doc embeds the probe output instead.

### Q4 — Status-quo guardrail follow-up? **(needs a human ruling)**

**Options:** (a) the decision doc lists the candidate — a third capture rule for `SlotHubCaptureCheck` covering continuations attached inside a command (`whenComplete` / `then` / `reactor.delay`), scoped from the audit — as a follow-up plan candidate, not a task here; (b) add it to this plan as a task.

**Plan assumes (a).** The design's Phase 4 row is "evaluation only … A decision doc, not code" (`:248`, `:458`); a new checker rule is production tooling with its own TDD and ratchet, i.e. a plan of its own. **If ruled (b):** the rule is appended as Task 7 after the decision is written, with its own failing fixture first (`src/test/java/io/velo/SlotHubCaptureFixture.java` is the precedent).

## Scope

### In scope

- The three instruments and the two rewrites described under Target Behavior.
- The decision doc `docs/plans/2026-12-22-thread-ownership-phase4-decision.md` (D7).
- Doc sync at the real anchors: a "Revision 4 — Phase 4 outcome" section in `docs/plans/2026-12-02-thread-ownership-model-design.md`; a request-suspension subsection plus two invariants in `doc/design/11_multithreading_design.md`; and the cross-slot pattern paragraph `doc/design/04_command_processing_design.md:251-253`, which still names the three hand-off helpers Phase 2 deleted — Phase 2's doc sync covered only `11_multithreading_design.md` (`docs/plans/2026-12-04-thread-ownership-phase2-plan.md:1763`).
- Execution starts on a new branch `feat/thread-ownership-phase4` created from `feat/thread-ownership-phase3` at `bf916ca2` (Phase 3 is not merged; the spike needs its `SlotHub` / `ShardOwner` code). On approval this plan is committed first, as `docs: add the approved thread ownership phase 4 plan` (the Phase 2 precedent, `5ef308bd`), before Task 1.

### Out of scope (explicit)

- Any production change, including the adoption of a runner. `adopt-now` opens a new design, not a task here.
- Phase 2b (removing the worker-owned service fields from `BaseCommand` / `RequestHandler`; ruled a separate plan, `docs/plans/2026-12-08-thread-ownership-phase3-plan.md:242-253`).
- Rewriting real commands. The two rewrites live in the spike source set and are deleted or kept with it (Q3).
- The Groovy control plane (S7) and bulk load (S6): counted in the audit, not prototyped — Groovy closures are not Java continuations and S6 already replies after all writes complete.
- Running on a JDK newer than 21: the machine has only Temurin 21.0.9 (`ls /home/kerry/.jdks/` → `temurin-21.0.9`). JDK-24+ facts enter the decision doc as web-verified statements, clearly labelled.

## Decisions

### D1 — The request-on-stack contract

Both runners implement one test-side interface, `io.velo.spike.RequestStack`:

```java
public interface RequestStack {
    /** Runs the body on the home thread, suspending only inside await / awaitAll; calls done exactly once. */
    void start(Supplier<Reply> body, BiConsumer<Reply, Throwable> done);
    /** Suspends until future completes; the body resumes on the home thread. */
    <T> T await(CompletableFuture<T> future);
    /** Suspends until every future completes; results in input order — the parallel twin of Promises.all. */
    <T> List<T> awaitAll(List<CompletableFuture<T>> futures);
}
```

Rules, each pinned by a spec in Task 3: the body runs **only** on its home slot worker's thread; cross-slot work still goes through `SlotHub` (`invokeFuture` from a body — the same `invokeToFuture` dispatch as the reactor branch, `SlotHub.java:226-250`); a request is resumed only from the home loop's queue (`Eventloop.execute` always enqueues — A2); a runner that cannot suspend **fails closed** by the JDK's own behaviour (C: a pinned stack makes `Continuation.yield` throw `IllegalStateException: Pinned: MONITOR` — `Continuation.java:392-402`, observed in P5 — so the body never continues with a missing result); `awaitAll` exists so a fan-out under request-on-stack stays parallel, otherwise the comparison against `Promises.all` would be unfair.

### D2 — Spike code lives in a quarantined `spike` source set

`src/spike/java` + `src/spike/groovy`, a `spikeTest` `Test` task carrying the two module flags, `jacoco { enabled = false }`. Not wired into `test` or `check`. Rejected alternatives: (i) the normal test tree with global `jvmArgs` — the flags would reach every spec and the regression set would run spike classes; (ii) a standalone script with a hand-assembled classpath — no reuse of `MultiWorkerTestHarness`, no `./gradlew --tests` shape. The block was verified by a throwaway run on 2026-12-22 (P4 below) and the working tree was restored afterwards.

### D3 — What each runner is a proxy for

- **C — `ContinuationRequestStack`:** "request-on-stack today". One JDK-internal class (`jdk.internal.vm.Continuation`: `Continuation.java:130` ctor, `:229` `run()`, `:343` `yield(scope)`, `:414` `isDone()`), one flag. `Thread.currentThread()` and thread-locals stay the carrier's (P1), so `ShardOwner`, `ShardOwner.current()` and ActiveJ's current reactor are expected to work unchanged (R2).
- **V — `VirtualThreadRequestStack`:** "request-on-stack once the JDK offers a scheduler hook". The hook is reached reflectively: `java.lang.VirtualThread(Executor, String, int, Runnable)` (`VirtualThread.java:164`), scheduler = `home::execute`. Additionally bridges ActiveJ's current reactor with the **public** `Reactor.setCurrentReactor(Reactor)` at body start, because that thread-local is invisible inside a virtual thread (P2). It does **not** touch `ShardOwner`: inside a mounted virtual thread `Thread.currentThread()` is the virtual thread (`VirtualThread.java:377-378`), so `ShardOwner.isOwnerThread()` (`ShardOwner.java:62-64`) is false even for the home slot. Consequence, recorded and not fixed: `OneSlot.isOwnedByCurrentThread()` (`src/main/java/io/velo/persist/OneSlot.java:622-625`) is false, so a V body reaches even its **home** slot only through a `SlotHub` hop, and owner-lookups such as `BlockingList.getInner()` (`src/main/java/io/velo/command/BlockingList.java:314-320`) throw. The interop differences the decision doc must carry for V are therefore: (1) the reactor bridge, one public call per request; (2) no inline home-slot access; (3) `ShardOwner.current()` is `null`; (4) `Thread.currentThread()` identity changes, so an existing spec that asserts a continuation's thread (`RGroupMoveChainThreadTest`) fails under V; (5) owner-lookups throw. For C the list is empty apart from the flag itself.

### D4 — The decision rule (pre-registered before any number exists)

Inputs, all from the artifacts of Tasks 4–5: `T(v,w)` = median over forks of the median-iteration throughput of variant `v ∈ {P,C,V}` on workload `w` (`P2`, the status quo on the runner's primitive, is reported next to them and never used as a baseline — D5); `L(v,w)` = the same aggregation of in-loop p50 latency; `A(v,w)` = allocated bytes per request on the carrier threads; `M(v)` = retained heap per parked request; `S(v,r)` = code-shape metrics of rewrite `r ∈ {mset, blmove}`.

- **R1 — admissibility (human, Q2).** A variant is adoptable only if Q2 admits its flag.
- **R2 — ownership compatibility.** *Compatible* iff, inside a resumed body on its home loop with zero production changes: (i) `ShardOwner.check` passes for the home owner; (ii) `ShardOwner.current()` returns it; (iii) `Reactor.getCurrentReactorOrNull()` returns the home loop; (iv) the home slot is owned inline — `SlotHub.invokeFuture(homeSlot, …)` called from the body does **not** increment `SlotHub.handoffCount()` (the inline branch, `SlotHub.java:231-236`, versus the counted remote branch at `:248`). **Prediction, stated before measurement: C compatible on all four; V incompatible on (i), (ii) and (iv)** — (iii) is bridged by D3 and counted as one interop difference. Task 3 asserts the prediction; a wrong prediction is a finding, not a failure.
- **R3 — cost budget.** Cells fixed in advance, at `workers = 4`: throughput `T` on `fanout@2, inflight 64` (saturated — every request suspends): `T(v) ≥ 0.9 × T(P)`; latency `L` on `fanout@2, inflight 1` (unqueued) and on `wakeup, inflight 1`: `L(v) ≤ 1.1 × L(P)` in both. `A` and `M` are recorded without a hard budget, except `M(v) > 4 × M(P)`, which is flagged as a scaling risk for many blocked clients.
- **R4 — Gap 5 burden.** For each rewrite and variant: (i) hand-off nesting depth ≤ 1 — no hand-off lambda submitted from inside another hand-off lambda; (ii) 0 `asyncReply.complete*` sites in the orchestration code; (iii) 0 request-owned shared mutable cells (the `BlockingList` waiter's `tryMarkDelivered` is part of the wake-up protocol, not of the request, and is not counted); (iv) parity spec green. If (iv) cannot be made green for a variant, the claim "request-on-stack removes Gap 5" is **refuted for that shape**.
- **Outcome.** `adopt-now` = R1 admits the flag ∧ R2 compatible ∧ R3 pass ∧ R4 met for both rewrites → the decision doc says so and **stops**; adoption is a new design. `defer` = any other outcome whose failed gate a future JDK or a human ruling could lift (R1; pinning under R2) → triggers are written. `reject` = R4 refuted, or R3 fails by ≥ 2× (`T(v) < 0.5 × T(P)` or `L(v) > 2 × L(P)`) → no triggers. The rule may be changed only by a human ruling **before** Task 4 runs.

### D5 — Measurement instrument: a closed-loop runner in the spike source set, not JMH

Rejected JMH because (i) its worker thread would have to block on every request, so a measured op carries two or three futex wake-ups that dwarf a park/resume difference; (ii) `src/jmh` cannot see `MultiWorkerTestHarness` without classpath surgery and the JMH run-jar packaging; (iii) the two module flags would have to enter the shared `jmh { }` block (`build.gradle:158-169`). The runner instead keeps the loop **closed on the home thread**: a request's completion starts the next request of the same worker, so no driver wake-up is measured, and latencies are `nanoTime` deltas taken on the slot worker. It mirrors the house JMH discipline — warmup iterations, measured iterations, one fork per JVM, `-Pjmh.fork`-style repetition — of `BenchmarkBaseCommandSetGet` (`src/jmh/java/io/velo/jmh/BenchmarkBaseCommandSetGet.java:43-48`) and of Phase 3 Task 8's three-run rule (`docs/plans/2026-12-08-thread-ownership-phase3-plan.md:1348-1353`). One confound is isolated rather than argued away: the status quo combines through ActiveJ `Promise`s while the runners combine through `CompletableFuture`, so Task 4 measures a fourth variant **P2** — the production shape on the runner's primitive (`invokeFuture` + `CompletableFuture.allOf(...).whenComplete`, no suspension) — and reports `P2 − P` (the combine cost) separately from `C − P2` (the suspension mechanism).

### D6 — Representative rewrites: `MSET` and cross-worker `BLMOVE`

`MSET` is the plainest S1 shape (one `invoke` per slot, one combine — `MGroup.java:408-431`) and shows whether `awaitAll` restores a straight line. Cross-worker `BLMOVE` is the hardest shape in the tree: three nested `SlotHub.post` hops with a blocking step that must stay on the source worker (`RGroup.java:1089-1151`), and the only command whose thread placement has a spec. `WGroup.cmdWait` and the multi-key `blpop` are audited, not rewritten: a coordinator still needs a condition object under request-on-stack, so the gain there is expected to be smaller and a rewrite would not change the decision.

### D7 — Documents

Decision doc: `docs/plans/2026-12-22-thread-ownership-phase4-decision.md`, created by Task 1 with `Status: In progress — numbers being collected`, one section appended per task, finalised by Task 6 (same file, the single source of truth). Design doc: append-only "Revision 4" (`docs/plans/2026-12-02-thread-ownership-model-design.md` keeps original wording for traceability — `:502-508`).

### D8 — What TDD and the per-task gates mean for an evaluation phase

Every artifact that is kept is written test-first (Task 2). Spike artifacts are written spec-first inside the spike source set (Tasks 3–5): the spec exists and fails before the runner exists. Where no production class changes, the template's JaCoCo step is replaced by the **production-free check** `git diff --stat bf916ca2..HEAD -- src/main dyn/src` → empty, the same adaptation Phase 3 used for measurement tasks (`docs/plans/2026-12-08-thread-ownership-phase3-plan.md:1333-1360`). Both static gates run after every task.

## Current Code Findings

### Velo code (at `bf916ca2`)

- `src/main/java/io/velo/command/RGroup.java:1089-1151` — the three-hop chain (abridged; `...` marks elided lines); hops nest, each hop's body submits the next, and the comment states the placement requirement.
```java
SlotHub.post(dstSlotWithKeyHash.slot(), fallback, ctx -> {            // step 1, destination worker
    ...
    SlotHub.post(srcSlotWithKeyHash.slot(), fallback, ctx2 -> {       // step 2, submitted from hop 1's body
        ...
        var blockingReply = doBlockWhenMove(srcSlotWithKeyHash.rawKey(), srcLeft, timeoutSeconds,
                dstSlotWithKeyHash, dstLeft, reqSocket);
        blockingReply.getFuture().whenComplete((r, e2) -> { ... asyncReply.complete(r); });
        ...
        SlotHub.post(dstSlotWithKeyHash.slot(), fallback, ctx3 -> pushToDestination(...));   // step 3
    }, "RGroup.moveBlockCrossWorkerStep2");
}, "RGroup.moveBlockCrossWorkerStep1");
```
- `src/main/java/io/velo/command/RGroup.java:1114-1116` — placement is load-bearing: "Submitted from hop 1's body so that doBlockWhenMove's reactor.delay and addBlockingListPromiseByKey register against the SRC worker, not the dst one".
- `src/main/java/io/velo/command/RGroup.java:1026-1047` — the blocking step: waiter + `reactor.delay` + one-shot arbiter.
```java
var one = BlockingList.addBlockingListPromiseByKey(srcKey, asyncReply, reqSocket, srcLeft, xx);
if (timeoutSeconds > 0) {
    ...
    var reactor = Reactor.getCurrentReactor();
    reactor.delay(timeoutMillis, () -> {
        if (one.tryMarkDelivered()) {
            asyncReply.complete(NilReply.INSTANCE);
            BlockingList.removeBlockingListPromiseByKey(srcKey, one);
        }
    });
}
```
- `src/main/java/io/velo/command/MGroup.java:502-560` — `msetnx`: two nested `Promises.all(...).whenComplete`, four completion sites (`:507, :513, :545, :556`).
- `src/main/java/io/velo/command/BGroup.java:1328-1376` — `blpop`, multi-key path: `popOtherKeyAsync(...).whenComplete` → `addBlockingWaiter` → `recheckBlockingList` ("close the check then register window", `:1362`) → `reactor.delay` (`:1368`).
- `src/main/java/io/velo/command/WGroup.java:129-243` — coordinator: `settled` flag array, waiter and timer lists, `runOnCoordinator`, listener registration hops (`:206-231`).
- `src/main/java/io/velo/reply/AsyncReply.java:105-126, 141-161` — `pipeTo` invokes the callback "on whichever thread completes the future"; `toPromiseOnCurrentReactor` bounces to a reactor only when there is one (`:150-158`).
- `src/main/java/io/velo/SlotHub.java:86-114` — `invoke`: inline on the owner (`:91-97`), `Promise.ofFuture(loop.submit(...))` on a reactor (`:108-111`), a failed `offReactor` promise otherwise (`:113`).
- `src/main/java/io/velo/SlotHub.java:226-250, 330-332` — `invokeToFuture` / `invokeFuture`: the thread-safe twin a request body can await.
- `src/main/java/io/velo/SlotHub.java:279-315` — `post`: fire-and-forget, the primitive the `RGroup` chain is built on.
- `src/main/java/io/velo/ShardOwner.java:16, 62-64, 72-77, 94-96` — ownership is `Thread.currentThread().threadId() == ownerThreadId` plus a plain `ThreadLocal`.
```java
public boolean isOwnerThread() {
    return Thread.currentThread().threadId() == ownerThreadId;
}
```
- `src/main/java/io/velo/persist/OneSlot.java:622-625` — `isOwnedByCurrentThread()` delegates to the owner; `src/main/java/io/velo/ShardStorage.java:47` — `guard(ctx, what)` behind every storage body.
- `src/main/java/io/velo/RequestHandler.java:640-646` — per-request command; `src/main/java/io/velo/MultiWorkerServer.java:693-703` — the net → slot handoff and its `AsyncReply` branch (`:698`).
- `src/test/groovy/io/velo/MultiWorkerTestHarness.groovy:36-128` — 2–4 real worker loops with bound owners and handlers; Groovy default visibility makes its API public. `src/test/groovy/io/velo/command/RGroupMoveChainThreadTest.groovy:38-84` — the two thread-placement observables.
- `build.gradle:28-46` (source sets), `:158-169` (`jmh`), `:171-181` (`test`: no `jvmArgs`), `:206-213` (`jar` manifest: no `Add-Exports` / `Add-Opens`).
- `doc/design/04_command_processing_design.md:251` — stale: "submit work to the owning slot worker via `OneSlot.asyncCall(...)` / `asyncRun(...)` / `asyncExecute(...)`", all three deleted in Phase 2.

### JDK 21.0.9 facts (`unzip -p /home/kerry/.jdks/temurin-21.0.9/lib/src.zip <path>`)

- **J1** `java.base/java/lang/Thread.java:1063-1075` — `Builder.OfVirtual` declares only `name(String)`, `name(String, long)`, `inheritInheritableThreadLocals(boolean)`, `uncaughtExceptionHandler(...)`; `Builder` (`:887-977`) adds `unstarted`, `start`, `factory`. **No scheduler hook.** `:188-215`: the scheduler is configurable only through `jdk.virtualThreadScheduler.parallelism` and `.maxPoolSize`.
- **J2** `java.base/java/lang/VirtualThread.java:68, 81, 164-178` — `final class VirtualThread` is package-private, yet its constructor takes the scheduler: `VirtualThread(Executor scheduler, String name, int characteristics, Runnable task)`. `:262-269` — every resume is `scheduler.execute(runContinuation)`. `:1145-1177` — the default scheduler is one `ForkJoinPool`.
- **J3** `java.base/java/lang/VirtualThread.java:377-378` — `mount()` "set Thread.currentThread() to return this virtual thread". `:585-609, 660-694` — a park that cannot yield parks the **carrier** and commits `VirtualThreadPinnedEvent`. `:1203-1212` — `jdk.tracePinnedThreads`.
- **J4** `java.base/module-info.java:241` — `exports jdk.internal.vm to jdk.internal.vm.ci, …` (qualified): `Continuation` is `public` (`java.base/jdk/internal/vm/Continuation.java:43`) but unreachable without `--add-exports`.
- **J5** Web-verified, not a repo anchor: on OpenJDK `master` as fetched on 2026-12-22, `Thread.Builder.OfVirtual` still has the same four methods and the implNote still lists only the two system properties (https://raw.githubusercontent.com/openjdk/jdk/master/src/java.base/share/classes/java/lang/Thread.java, copyright 2026). The design's re-evaluation trigger "when moving past JDK 21" (`docs/plans/2026-12-02-thread-ownership-model-design.md:270`) has **not** fired.

### ActiveJ 6.0-beta2 facts (`javap -c -p` on `io.activej:activej-eventloop:6.0-beta2`)

- **A1** `Eventloop.run()` calls `Reactor.setCurrentReactor(this)`; `Reactor.getCurrentReactorOrNull()` reads `ThreadLocalReactor.CURRENT_REACTOR`, a plain `static final ThreadLocal<Reactor>`. So the current reactor is a thread-local of the loop's platform thread.
- **A2** `Eventloop.execute(Runnable)` always offers to `concurrentTasks` and wakes the selector — it never runs inline, even on the loop thread.
- **A3** `Eventloop.inReactorThread()` is `Thread.currentThread() == eventloopThread`.

### Throwaway feasibility probes (run on 2026-12-22 under `/tmp/opencode/phase4_probe/`, nothing committed, working tree restored and verified with `git diff --stat -- build.gradle` → empty)

- **P1** raw `Continuation`: without the flag — compile error "package jdk.internal.vm is not visible" and `IllegalAccessError: … does not export jdk.internal.vm to unnamed module`; with `--add-exports` — a continuation started on thread `slot-worker-0` (thread-local `A`), yielded, and resumed on thread `slot-worker-1` (thread-local `B`), `yield` returned `true`, then `isDone() == true`; re-running a finished continuation throws `IllegalStateException: Continuation terminated`. A continuation is **not** bound to a thread — the runner must confine it.
- **P2** reflective `VirtualThread` with a one-thread queue as scheduler: without the flag — `InaccessibleObjectException: Unable to make java.lang.VirtualThread(…) accessible: module java.base does not "opens java.lang" to unnamed module`; with `--add-opens` — the virtual thread ran and resumed only on `slot-worker-0`, the loop thread was free while it was parked, and inside it `Thread.currentThread()` was `VirtualThread[#29,request-1]` with both probed thread-locals `null`.
- **P3** JFR via the public `jdk.jfr.Recording` API, no flags: parking 150 ms inside a `synchronized` block then outside one produced `jdk.VirtualThreadPinned events=1`.
- **P4** the Gradle block of Task 3 with a one-spec smoke test: `./gradlew spikeTest --tests "io.velo.spike.SpikeSmokeTest"` → `tests="1" … failures="0"`; `build/jacoco/` contained only `test.exec`; a JavaExec task with the same flags ran; `./gradlew :test --tests "io.velo.SnowFlakeTest"` stayed green with the block present.
- **P5** the assertions Task 2 and Task 3 will make, checked against the JDK first: `Thread.Builder.OfVirtual.getMethods()` names are exactly `[factory, inheritInheritableThreadLocals, name, start, uncaughtExceptionHandler, unstarted]`; without flags `jdk.internal.vm` is not exported and both `Continuation`'s constructor and `run()` report `trySetAccessible() == false`, the `VirtualThread` constructor likewise; two separate JFR recordings give `sync=1 plain=0`; `Continuation.yield` inside a `synchronized` block throws `IllegalStateException: Pinned: MONITOR` out of `Continuation.run()` on the carrier thread.

---

## Tasks

Baseline for every production-free check: `bf916ca2`.

### Task 1: record the suspension-surface audit and open the decision doc

**Intent:** turn the numbers above into a re-runnable table at a named commit. **No code.**

**Files:**
- Create: `docs/plans/2026-12-22-thread-ownership-phase4-decision.md` (header, `Status: In progress — numbers being collected`, section 1)
- Reference: this plan's "Suspension-Surface Audit"

**Steps:**
1. Re-run every command and compare with the table in this plan:
   ```bash
   cd /home/kerry/ws/velo
   rg -o 'SlotHub\.(invoke|invokeAll|invokeFuture|invokeAllFuture|post)\(' src/main dyn/src | wc -l            # 88
   for m in invoke invokeAll invokeFuture invokeAllFuture post; do printf "%s: " $m; rg -o "SlotHub\.$m\(" src/main dyn/src | wc -l; done
   rg -o 'new AsyncReply\(' src/main dyn/src | wc -l                                                             # 72
   rg -n 'reactor\.delay\(' src/main/java/io/velo/command | wc -l                                                 # 7
   rg -o '\.(then|whenComplete|thenCompose|thenApply|thenAccept|exceptionally|handle)\(' src/main dyn/src | wc -l  # 89
   rg -o 'asyncReply\.complete( Exceptionally)?\(|Reply\.complete( Exceptionally)?\(' src/main dyn/src | wc -l     # 142
   rg -o 'Promises\.all\(|Promise\.all\(|Promises\.toArray\(' src/main dyn/src | wc -l                             # 21
   rg -n '= this\.socket;' src/main dyn/src | wc -l                                                               # 5
   rg -o '\bsynchronized\b' src/main dyn/src | wc -l                                                              # 78
   rg -l '\bsynchronized\b' src/main/java/io/velo/command src/main/java/io/velo/SlotHub.java src/main/java/io/velo/BaseCommand.java src/main/java/io/velo/RequestHandler.java src/main/java/io/velo/ShardStorage.java src/main/java/io/velo/reply | wc -l   # 0
   ```
   `Expected: every count equal to this plan's table. A differing count is written into the plan (drift note) before it is written into the decision doc.`
2. Write section 1 of the decision doc: the commands, the counts, the seven shapes with their anchors, and one sentence per shape on what request-on-stack would and would not change there.
3. Gates (must stay at their baseline): `scripts/test_field_access_check.sh --include-methods` → `Field issues : 0` / `Method issues : 0`; `scripts/slot_hub_capture_check.sh --no-color` → `R1: 0` / `R2: 0` / `poisoned methods: 0`.
4. Commit: `git add docs/plans/2026-12-22-thread-ownership-phase4-decision.md` → `git commit -m "docs: record the phase 4 suspension surface audit"` → `git status --short` shows no new entry beyond the pre-existing unrelated ones.

**Exit criteria:** the decision doc exists with section 1; every count is reproducible by a command written next to it.

### Task 2: the JDK 21 facts as an executable spec (kept)

**Files:**
- Test: `src/test/groovy/io/velo/spike/Jdk21RequestStackFactsTest.groovy` (public APIs only: `Thread.Builder` reflection, `jdk.jfr.Recording`, `io.activej.reactor.Reactor`; no JVM flag)
- Modify: `docs/plans/2026-12-22-thread-ownership-phase4-decision.md` (section 2)

**Step 1: Write the failing spec.** Class Javadoc states its role: the Phase 4 tripwire — after a JDK upgrade, a failing method means a premise of the Phase 4 decision changed, it is not a bug. Five methods:
- `test the public virtual thread builder exposes no scheduler hook` — the set of method names of `Thread.Builder.OfVirtual` (including inherited) is exactly `[name, inheritInheritableThreadLocals, uncaughtExceptionHandler, unstarted, start, factory]`; no parameter type is `java.util.concurrent.Executor`; `System.getProperty('jdk.virtualThreadScheduler')` is null.
- `test parking inside a synchronized block pins the carrier and parking outside does not` — two separate `jdk.jfr.Recording`s with `jdk.VirtualThreadPinned` enabled; a virtual thread holds `latch.await()` for 150 ms inside `synchronized` (first recording: ≥ 1 event) and outside it (second recording: 0 events), as in P3.
- `test a virtual thread does not see the carrier thread locals nor the activej current reactor` — the spec thread sets a `ThreadLocal` and calls `Reactor.setCurrentReactor(loop)` on an `Eventloop` it built without starting; inside `Thread.ofVirtual().start(...)` both read `null`; on the spec thread both read back.
- `test the raw continuation api is not exported to the unnamed module` — `Class.forName('jdk.internal.vm.Continuation')` loads; `!module.isExported('jdk.internal.vm')`; `getDeclaredConstructor(ContinuationScope, Runnable).trySetAccessible()` is `false`.
- `test the virtual thread scheduler constructor is not reachable without add opens` — `Class.forName('java.lang.VirtualThread')` loads; `getDeclaredConstructor(Executor, String, int, Runnable).trySetAccessible()` is `false`; `!Thread.module.isOpen('java.lang', getClass().module)`.

**Step 2: Run it to verify it fails**
```bash
./gradlew :test --tests "io.velo.spike.Jdk21RequestStackFactsTest"
```
Expected: fail because the spec class does not exist yet — Gradle reports `No tests found for given includes: io.velo.spike.Jdk21RequestStackFactsTest` and `:test` fails.

**Step 3: Write the spec** as described in Step 1. Reflection uses `trySetAccessible()` (returns a boolean) — never `setAccessible(true)` — so the spec bypasses no visibility; `scripts/test_field_access_check.sh` stays at 0.

**Step 4: Run it to verify it passes**
```bash
./gradlew :test --tests "io.velo.spike.Jdk21RequestStackFactsTest"
```
Expected: pass — 5 tests, 0 failures.

**Step 5: Gates and checks.** Production-free check (empty). `scripts/test_field_access_check.sh --include-methods` → 0 / 0. `./gradlew :test --tests "io.velo.SlotHubTest" --tests "io.velo.OwnershipViolationTest"` → pass (the normal test tree still compiles and runs with the new package). JaCoCo: not applicable — no production line changed (D8).

**Step 6:** Append section 2 to the decision doc (the five facts, the spec name, the JFR event counts). Commit: `git add src/test/groovy/io/velo/spike/Jdk21RequestStackFactsTest.groovy docs/plans/2026-12-22-thread-ownership-phase4-decision.md` → `git commit -m "test: pin the jdk 21 request stack facts"`.

**Exit criteria:** the spec is green under plain `./gradlew :test`; its Javadoc names it the re-evaluation tripwire.

### Task 3: the quarantined `spike` source set, the two runners and their confinement specs

**Files:**
- Modify: `build.gradle` (append the `spike` block below — the only build change of this plan besides Task 4's `spikeBench`)
- Create: `src/spike/java/io/velo/spike/RequestStack.java`, `ContinuationRequestStack.java`, `VirtualThreadRequestStack.java`
- Test: `src/spike/groovy/io/velo/spike/RequestStackConfinementTest.groovy`
- Modify: `docs/plans/2026-12-22-thread-ownership-phase4-decision.md` (section 3)

**Step 1: Write the failing spec** against the `RequestStack` contract of D1, driven by `MultiWorkerTestHarness`, data-driven over both runners where the property is shared:
- `test a request that awaits a foreign completion resumes on its home worker` — the awaited future is completed from `harness.runOnForeignThread`; the body records `Thread.currentThread()` before and after the await. C: both equal `harness.owners[home].ownerThreadId()`. V: the body's thread is the same virtual thread before and after, and the runner's carrier record (the thread that ran the scheduler's task) is the home owner.
- `test a parked request does not stall its home slot` — request A awaits a future completed later; a plain `loops[home].execute` task runs and counts down within 2 s while A is parked.
- `test await of an already completed future does not suspend` (both).
- `test a completion that arrives inline during await is safe` — the future is completed by the `whenComplete` registration itself (a subclass hook); C regression for re-entering a mounted continuation (`Continuation.java:217-220` throws `Mounted!!!!`).
- `test two suspensions in one body` (both) and `test a body that throws completes once with the error` (both, `done` called exactly once).
- `test await inside a synchronized block fails closed` — C: `done` receives the `IllegalStateException` whose message is `Pinned: MONITOR`, never a reply built from a missing result.
- `test a stale resume after the request finished is a no op` — C.
- `test the owner check the shard owner thread local and the activej reactor stay valid for the continuation runner` — inside a resumed C body started through `harness.runOnWorker`: `owners[home].check('spike')` passes, `ShardOwner.current() == owners[home]`, `Reactor.getCurrentReactorOrNull() == harness.loops[home]` (A1: the loop's `run()` sets it on the thread), and `SlotHub.invokeFuture(homeSlot, …)` leaves `SlotHub.handoffCount()` unchanged.
- `test the owner check the shard owner thread local and the home slot inline path are invisible to the virtual thread runner` — inside a resumed V body: `owners[home].check('spike')` throws `OwnershipViolationException`, `ShardOwner.current()` is `null`, and `SlotHub.invokeFuture(homeSlot, …)` increments `SlotHub.handoffCount()` by exactly 1; `Reactor.getCurrentReactorOrNull()` returns the home loop only because the runner bridged it.

**Step 2: Run it to verify it fails**
```bash
./gradlew spikeTest --tests "io.velo.spike.RequestStackConfinementTest"
```
Expected: fail because `spikeTest` is not registered — `Task 'spikeTest' not found in root project 'velo'`. After the `build.gradle` block is added and before the runners exist, it fails again for the plan's expected red: `:compileSpikeGroovy FAILED` — unable to resolve class `io.velo.spike.RequestStack`.

**Step 3: Add the `spike` block to `build.gradle`** (verified shape, P4):
```groovy
// ---- Thread-ownership Phase 4 spike: request-on-stack evaluation ----
// Quarantined: not wired into `test` / `check`. Run with:
//   ./gradlew spikeTest --tests "io.velo.spike.<Spec>"
// The two module flags are the object of the evaluation (the JDK-internal API surface); nothing else uses them.
sourceSets {
    spike {
        java { srcDirs = ['src/spike/java'] }
        groovy { srcDirs = ['src/spike/groovy'] }
        compileClasspath += sourceSets.main.output + sourceSets.test.output
        runtimeClasspath += sourceSets.main.output + sourceSets.test.output
    }
}

configurations {
    spikeImplementation.extendsFrom(testImplementation)
    spikeRuntimeOnly.extendsFrom(testRuntimeOnly)
}

tasks.named('compileSpikeJava', JavaCompile) {
    options.compilerArgs.addAll(['--add-exports', 'java.base/jdk.internal.vm=ALL-UNNAMED'])
}

tasks.register('spikeTest', Test) {
    description = 'Runs the quarantined Phase 4 spike specs.'
    group = 'verification'
    testClassesDirs = sourceSets.spike.output.classesDirs
    classpath = sourceSets.spike.runtimeClasspath
    useJUnitPlatform()
    maxHeapSize = '8G'
    forkEvery = 1
    jvmArgs '--add-exports', 'java.base/jdk.internal.vm=ALL-UNNAMED',
            '--add-opens', 'java.base/java.lang=ALL-UNNAMED'
    jacoco { enabled = false }
    testLogging { showStandardStreams = true }
}
```
`jacoco { enabled = false }` because the agent may instrument the bootstrap classes whose behaviour is being measured.

**Step 4: Write the runners** per D1/D3. C: a `ContinuationScope` shared by all requests, one `Continuation` per request, `await` = register `whenComplete → home.execute(resume)`, `Continuation.yield(SCOPE)` (a pin throws by itself); resume task checks the request state before `cont.run()`. V: the constructor of J2 obtained once (`setAccessible(true)` under `--add-opens`), scheduler `home::execute`, `Reactor.setCurrentReactor((Reactor) home)` as the body's first statement, `await` = `join()`.

**Step 5: Run it to verify it passes**
```bash
./gradlew spikeTest --tests "io.velo.spike.RequestStackConfinementTest"
```
Expected: pass — all methods green for both runners, which **confirms R2's prediction**. If V passes (i), (ii) or (iv), or C fails one, stop and record the finding in the decision doc before continuing: the D4 rule reads the prediction, not the hope.

**Step 6: Gates and checks.** Production-free check (empty). `grep -c 'add-exports\|add-opens' build.gradle` → 3 (one in `compileSpikeJava`, two in `spikeTest`) and `git diff bf916ca2 -- build.gradle | grep '^-' | grep -v '^---' | wc -l` → 0 (nothing removed from the existing blocks). Both static gates at 0 — record in the decision doc whether `SlotHubCaptureCheck` sees `src/spike` at all. `./gradlew :test --tests "io.velo.SlotHubTest" --tests "io.velo.SnowFlakeTest"` → pass (the normal `test` task is untouched, P4).

**Step 7:** Append section 3 to the decision doc (runner contract, the R2 table with observed results, P1/P2 observations). Commit: `git add build.gradle src/spike docs/plans/2026-12-22-thread-ownership-phase4-decision.md` → `git commit -m "test: add the quarantined request on stack spike runners"`.

**Exit criteria:** `spikeTest` green for both runners; R2 observed and recorded; `test` / `check` do not depend on the spike; the two flags exist only in the spike block.

### Task 4: the closed-loop measurement runner and the cost numbers

**Files:**
- Modify: `build.gradle` (add `spikeBench` to the spike block)
- Create: `src/spike/java/io/velo/spike/RequestStackBench.java` (a `main`), `scripts/phase4_request_stack_bench.sh`
- Modify: `docs/plans/2026-12-22-thread-ownership-phase4-decision.md` (section 4)

**Step 1: Write the failing check**
```bash
./gradlew spikeBench -Pspike.variant=C -Pspike.workload=fanout
```
Expected: fail because `spikeBench` is not registered — `Task 'spikeBench' not found in root project 'velo'`.

**Step 2: Add the task** (one JVM = one fork):
```groovy
tasks.register('spikeBench', JavaExec) {
    description = 'Runs the Phase 4 request-on-stack measurement runner (one JVM = one fork).'
    group = 'verification'
    classpath = sourceSets.spike.runtimeClasspath
    mainClass = 'io.velo.spike.RequestStackBench'
    maxHeapSize = '2g'
    jvmArgs '--add-exports', 'java.base/jdk.internal.vm=ALL-UNNAMED',
            '--add-opens', 'java.base/java.lang=ALL-UNNAMED'
    ['spike.variant', 'spike.workload', 'spike.workers', 'spike.fanout', 'spike.inflight', 'spike.warmup',
     'spike.iterations', 'spike.iterationSeconds', 'spike.parked', 'spike.fork', 'spike.label']
            .each { systemProperty it, (project.findProperty(it) ?: '') }
}
```

**Step 3: Write the runner.** Wiring: `new MultiWorkerTestHarness(workers, (short) 8)`; `workers` ∈ {2, 4} (the harness allows 2–4, `MultiWorkerTestHarness.groovy:49`). Workloads, identical for the four variants `P`, `P2`, `C`, `V` except for the body mechanics:
- `fanout` — each request writes a 64-byte value through `ShardStorage.set` on `fanout` ∈ {1, 2, 4} slots owned by other workers. `P`: one `SlotHub.invoke` per slot + `Promises.all(...).whenComplete` (the `MGroup.mset` shape); `P2`: one `SlotHub.invokeFuture` per slot + `CompletableFuture.allOf(...).whenComplete`; `C` / `V`: `awaitAll(invokeFuture …)` with the **same** body text.
- `wakeup` — a real `BlockingList` waiter (the `blpop` single-key shape) registered through `SlotHub.invokeFuture(homeSlot, …)`, so the same body text runs under both runners — under V that registration is one hop, because the home slot is not owned inline (R2 iv); another worker performs a real `LPUSH` through `LGroup` right after the registration, which delivers through `setReplyLPushIfBlockingListExist` (`BlockingList.java:422`). `P` / `P2` complete on the waiter's `AsyncReply` future; `C` / `V` `await` it.
- `nosuspend` — a body that returns at once; measures the runners' own setup and teardown.
- `parked` — `parked` (default 10 000) requests await a never-completing future; after two `System.gc()` calls the heap-used delta divided by the count is `M(v)`; then all are completed and drained.

Driver: closed loop on the home thread (D5). Per iteration one line: `variant workload workers fanout inflight iteration ops elapsedMs opsPerSec p50ns p99ns allocBytesPerOp`, written to stdout and to `build/spike/bench/<label>-<variant>-<workload>-<fork>.log`. Allocation = `com.sun.management.ThreadMXBean.getThreadAllocatedBytes` deltas of the loop threads. Defaults: warmup 5, iterations 10, 2 s per iteration, inflight 64.

**Step 4: Run it to verify it passes**
```bash
./gradlew spikeBench -Pspike.variant=P -Pspike.workload=fanout -Pspike.fork=1
./gradlew spikeBench -Pspike.variant=P2 -Pspike.workload=fanout -Pspike.fork=1
./gradlew spikeBench -Pspike.variant=C -Pspike.workload=fanout -Pspike.fork=1
./gradlew spikeBench -Pspike.variant=V -Pspike.workload=fanout -Pspike.fork=1
scripts/phase4_request_stack_bench.sh     # 3 forks × {P,P2,C,V} × {workers 2,4} × {fanout@1,2,4 × inflight 1,64; wakeup × inflight 1,16; nosuspend; parked}, variant order rotated per fork
```
Expected: pass — three complete forks per cell; the script prints one aggregated table (median over forks of the per-fork medians, plus `P2 − P` and `C − P2`) and leaves the logs under `build/spike/bench/`. A latency at `inflight 64` includes queueing; the unqueued park/resume cost is the `inflight 1` column. This is a measurement, not a pass/fail gate.

**Step 5: Record and rule.** Append section 4 to the decision doc: environment (Temurin 21.0.9+10, Linux, 20 logical CPUs, 62 GB, idle machine), the aggregated table, the raw-log path, and the R3 outcome per variant computed from the table against `P` (`P2` is reported, never used as the baseline). Numbers are pasted as measured.

**Step 6: Gates and checks.** Production-free check (empty); `grep -c 'add-exports\|add-opens' build.gradle` → 5; both static gates at 0; `./gradlew :test --tests "io.velo.SnowFlakeTest"` → pass. Commit: `git add build.gradle src/spike scripts/phase4_request_stack_bench.sh docs/plans/2026-12-22-thread-ownership-phase4-decision.md` → `git commit -m "test: add the request on stack measurement runner"`.

**Exit criteria:** three forks per cell recorded; R3 evaluated per variant with the arithmetic shown.

### Task 5: the two representative rewrites, their parity specs and the structure numbers

**Files:**
- Create: `src/spike/java/io/velo/spike/proto/MsetOnStack.java`, `src/spike/java/io/velo/spike/proto/BlmoveOnStack.java` (orchestration only; hop bodies call the public `ShardStorage` API — the production hop bodies are `private static` in `RGroup`, `RGroup.java:978-1024, 1163`)
- Test: `src/spike/groovy/io/velo/spike/RequestOnStackRewriteParityTest.groovy`
- Modify: `docs/plans/2026-12-22-thread-ownership-phase4-decision.md` (section 5)

**Step 1: Write the failing spec**
- `test the mset rewrite writes every slot and records each lsn` — two keys on two workers; after `start` both keys read back on their owners and the passed `Request` carries one `recordWrite` per slot (the `CrossSlotLsnTest` contract).
- `test the blmove rewrite moves a value across workers` — non-empty source: the element appears on the destination and the source write's LSN is recorded.
- `test the blmove rewrite keeps the waiter on the source worker and the timeout on the source owner thread` — the two observables of `RGroupMoveChainThreadTest.groovy:38-84`, ported: waiter count ≥ 1 on the source worker and 0 on the destination; then (a) for C the completion callback runs on `owners[srcWorker].ownerThreadId()`; (b) for V the completion callback runs on a virtual thread (`Thread.currentThread().isVirtual()`), recorded as V's deviation from the existing spec.

**Step 2: Run it to verify it fails**
```bash
./gradlew spikeTest --tests "io.velo.spike.RequestOnStackRewriteParityTest"
```
Expected: fail because `io.velo.spike.proto.MsetOnStack` / `BlmoveOnStack` do not exist — `:compileSpikeGroovy FAILED`, unable to resolve the classes.

**Step 3: Write the rewrites.** `MsetOnStack` = group keys by slot → `invokeFuture` per slot → `awaitAll` → `recordWrite` per slot → one `return`. `BlmoveOnStack` = `await` destination type check → `await` source pop → if `null`, register the `BlockingList` waiter through `invokeFuture(home, …)` (the same text under both runners; one hop under V), arm the timeout with `Reactor.getCurrentReactor().delay(...)` exactly as production does (`RGroup.java:1036-1043`; under V the reactor is the one the runner bridged) and `await` the waiter's future → `await` destination push → one `return`. Target shape:
```java
if (!stack.await(invokeFuture(dst, fallback, ctx -> dstIsList(ctx, opts, dst)))) { return ErrorReply.WRONG_TYPE; }
var popped = stack.await(invokeFuture(src, fallback, ctx -> popFromSource(ctx, opts, src, srcLeft)));
if (popped == null) { return stack.await(blockUntilElement(src, srcLeft, timeoutSeconds)); }
req.recordWrite(src.slot(), popped.lsn());
return stack.await(invokeFuture(dst, fallback, ctx -> push(ctx, opts, dst, dstLeft, popped.member())));
```

**Step 4: Run it to verify it passes**
```bash
./gradlew spikeTest --tests "io.velo.spike.RequestOnStackRewriteParityTest"
```
Expected: pass for C on all three methods; for V the first two pass and the third passes on its own assertion (b).

**Step 5: Structure numbers.** Append section 5 to the decision doc: for production vs. rewrite (C and V share one text), per command — lines of orchestration, hand-off lambdas, maximum hand-off nesting depth, `asyncReply.complete*` sites, request-owned shared mutable cells, hoisted snapshot locals — each produced by a command (`rg -c -- '->'`, `rg -c 'asyncReply\.complete'`, `wc -l` over the cited ranges; nesting and cells stated by hand with a pointer to the lines), then the R4 outcome per variant.

**Step 6: Gates and checks.** Production-free check (empty); both static gates at 0; `./gradlew :test --tests "io.velo.command.RGroupMoveChainThreadTest" --tests "io.velo.CrossSlotLsnTest"` → pass (the production counterparts are untouched). Commit: `git add src/spike docs/plans/2026-12-22-thread-ownership-phase4-decision.md` → `git commit -m "test: add the request on stack rewrite prototypes"`.

**Exit criteria:** parity green for C; V's parity result recorded as observed; R4 evaluated per variant.

### Task 6 (final): the decision, the doc sync, the disposition, the plan close-out

**Files:**
- Modify: `docs/plans/2026-12-22-thread-ownership-phase4-decision.md` (sections 6–8, `Status: Decided`), `docs/plans/2026-12-02-thread-ownership-model-design.md` (append "Revision 4 — Phase 4 outcome"), `doc/design/11_multithreading_design.md`, `doc/design/04_command_processing_design.md:251-253`, this plan (validation status)
- Modify or delete (per Q3): `build.gradle`, `src/spike/**`, `scripts/phase4_request_stack_bench.sh`

**Steps:**
1. **Apply D4 as written.** Section 6 of the decision doc states each gate's outcome with a pointer to the number or spec that decided it, the resulting `adopt-now` / `defer` / `reject`, and — for `defer` — the triggers: (i) a JDK baseline move **and** `Thread.Builder.OfVirtual` gaining a scheduler hook (the probe spec's first method fails); (ii) a JDK that no longer pins on `synchronized` (the second method fails — JEP 491 did this in JDK 24 per the web sources checked on 2026-12-22, so this trigger is expected to fire first and is *not* sufficient on its own); (iii) a human ruling changing Q2. For `reject`: no triggers. For `adopt-now`: stop and open the adoption design.
2. **Write section 7 — what adoption would cost**, from the evidence only: the net → slot handoff (`MultiWorkerServer.java:693-703`) must learn "suspended" without `AsyncReply.pipeTo`; the Groovy control plane stays on continuations; under C only `await` may block a body (a stray `join()` stalls the slot — a new lint rule); under V `ShardOwner` becomes carrier-aware, which on JDK 21 needs a second internal surface.
3. **Write section 8 — status-quo guardrail candidate** (Q4): the continuation-capture rule, scoped from section 1's numbers.
4. **Disposition per Q3.** Under (a): `git rm -r src/spike scripts/phase4_request_stack_bench.sh`, remove the spike block from `build.gradle`, record the prototype's commit hash in the decision doc; own commit `chore: remove the phase 4 spike scaffolding`. Under (b) or (c): record why and how to re-run (b), or embed the probe output (c) and delete the spec in its own commit.
5. **Doc sync.** `docs/plans/2026-12-02-thread-ownership-model-design.md`: append "Revision 4 — Phase 4 outcome (<date>)" with the decision, the three or four numbers that decided it, and a pointer to the decision doc; annotate the Phase 4 rows `:248` and `:458` in place with `→ decided, see Revision 4`, original wording kept. `doc/design/11_multithreading_design.md`: a `### Request Suspension (Gap 5)` subsection placed after the per-request isolation paragraph at `:181-184`, stating the decision and the rule for new async commands; in `## Invariants For New Multithreaded Code` (`:325-347`) two lines — a request's continuation runs on the loop that completed the previous step and must be written for that thread, and every `AsyncReply` has exactly one place that completes it on each path. `doc/design/04_command_processing_design.md:251-253`: replace the three deleted helpers with `SlotHub.invoke` / `invokeAll` / `post` and the `ShardContext` / `ShardOpts` contract, as `11_multithreading_design.md:120-134` already says.
6. **Final gates.** Production-free check: `git diff --stat bf916ca2..HEAD -- src/main dyn/src` → empty. `scripts/test_field_access_check.sh --include-methods` → 0 / 0. `scripts/slot_hub_capture_check.sh --no-color` → `R1: 0` / `R2: 0` / `poisoned: 0`. `./gradlew :test --tests "io.velo.spike.Jdk21RequestStackFactsTest" --tests "io.velo.SlotHubTest" --tests "io.velo.command.RGroupMoveChainThreadTest" --tests "io.velo.command.WGroupTest" --tests "io.velo.command.BGroupTest" --tests "io.velo.command.MGroupTest" --tests "io.velo.CrossSlotLsnTest" --tests "io.velo.MultiWorkerServerTest" --tests "io.velo.RequestHandlerTest"` → pass (or without the probe spec under Q3 (c)). After a disposition deletion: `grep -c 'spike' build.gradle` → 0 and `ls src/` → `jmh main test`.
7. **Close the plan:** append `## Validation status (2026-12-xx)` with every task's commit hash, the gate outputs and the decision in one line. Commit: `git add <explicit doc paths> docs/plans/2026-12-22-thread-ownership-phase4-plan.md` → `git commit -m "docs: record the phase 4 request on stack decision"` → `git status --short` shows only the pre-existing unrelated entries.

**Exit criteria:** the decision doc is `Status: Decided` with every gate's evidence; both design docs point at it; the production tree is byte-identical to `bf916ca2`; the spike is kept or removed exactly as Q3 ruled.

---

## Review Checklist

- **Zero production diff** at every task commit: `git diff --stat bf916ca2..HEAD -- src/main dyn/src` is empty.
- **No flag leaks:** `add-exports` / `add-opens` appear only inside the `spike` block of `build.gradle`; `test`, `jmh`, `jar` and their manifests are untouched; nothing is removed from an existing block.
- **`test` and `check` never run spike classes**; `./gradlew :test` on the regression subset stays green throughout.
- **The decision rule (D4) is applied as written**, with the R2 prediction stated before measurement; a changed rule needs a human ruling dated before Task 4.
- **Every number in the decision doc is reproducible by a command recorded next to it**, at a named commit.
- **Both static gates report 0** after every task; the spike bypasses no Velo visibility (public harness API only) — the JDK visibility bypass is the object of study and lives only under the two flags.
- **C is confined:** a continuation is only ever resumed from its home loop's queue and fails closed when it cannot suspend.
- **No forward references:** Task 2 needs nothing from later tasks; Task 3 compiles and is green without Tasks 4–5; Task 4 needs only Task 3's runners; Task 5 needs only Task 3's runners.
- **The rewrites orchestrate only** — hop bodies go through the public `ShardStorage` API; the comparison against production is like for like.
- **The tripwire is documented:** the probe spec's Javadoc says a failure after a JDK upgrade is the re-evaluation signal.

## Review Feedback (appended per consensus round)

<!-- use templates/review-round.md; rounds append here; revisions append "## Revision <k> — Response to Round <k>" sections -->

## Validation status (<date>)   <!-- appended post-execution -->
