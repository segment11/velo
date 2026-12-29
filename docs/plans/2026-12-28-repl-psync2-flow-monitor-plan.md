# Replication v2 PSYNC2 (`replId2`) & Node-Wide `ReplFlowMonitor` Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Eliminate unnecessary full-snapshot resyncs after clean failovers/promotions via PSYNC2 (`replId2` + `secondReplOffset` backed by a rolling replica `SeqBinlog` backlog), and protect foreground latency with a non-blocking, node-wide `ReplFlowMonitor` bandwidth limiter for snapshot and catch-up replication traffic.

**Architecture:**
1. **PSYNC2 (`replId2` + `secondReplOffset`):** Extend `SeqBinlog`'s `binlog.meta` backward-compatibly from 16 bytes to 32 bytes (`[8B "VBINLOG2"][8B replId][8B replId2][8B secondReplOffset]`), add `resetTo(replId, startLsn)` and `shiftReplId(newReplId)` so LSNs stay continuous across master promotion, mirror incoming `FETCH_BATCH` records into a normal slave's `SeqBinlog`, and accept either primary or secondary `(replId, lsn)` matches in `DownstreamRegistry.handleHello`.
2. **Node-Wide `ReplFlowMonitor`:** Introduce a lock-free 1-second tumbling-window byte-rate limiter (`ReplFlowMonitor`) owned by `LocalPersist` and injected into each slot's `DownstreamRegistry`. When `maxReplTransferBytesPerSecond > 0`, `handleSnapshotNext` and non-caught-up `handleFetch` cap batches to the available window budget (refunding unused bytes) and return a `DeferredResult` paced via `TimerScheduler` when the window is exhausted — zero blocking on slot-worker eventloops and zero added latency for caught-up live streaming or `WAIT`.

**Tech Stack:** Java 21, Groovy/Spock 2.3 (JUnit 5), ActiveJ 6.0-beta2 eventloop (`loop.delay`), Gradle 8.14 (`./gradlew :test --tests ...`), JaCoCo (`scripts/jacoco_cover.py`).

**Workflow Rules (from `AGENTS.md`):**
- Strict TDD for every task: write failing test → run and confirm failure → implement minimal code → run and confirm pass → inspect JaCoCo coverage (`python3 scripts/jacoco_cover.py <Class> <startLine> <endLine>`) → run `scripts/test_field_access_check.sh` → commit.
- Never bypass Java visibility in Groovy tests (no `.@field`, no private/package-private calls across packages).

---

### Task 1: `SeqBinlog` — Extended `binlog.meta`, `resetTo(replId, startLsn)`, and `shiftReplId(newReplId)`

**Files:**
- Modify: `src/main/java/io/velo/repl/v2/SeqBinlog.java`
- Test: `src/test/groovy/io/velo/repl/v2/SeqBinlogTest.groovy`

**Step 1: Write failing tests in `SeqBinlogTest.groovy`**

Add test cases covering:
1. Backward-compatible open of a legacy 16-byte `binlog.meta` → `replId2() == 0L`, `secondReplOffset() == -1L`.
2. `resetTo(newReplId, startLsn)` → deletes prior files, cancels parked waiters, sets `replId == newReplId`, `replId2 == 0L`, `secondReplOffset == -1L`, `earliestLsn == startLsn`, `headLsn == startLsn`; subsequent `append(...)` advances from `startLsn`, persists across reopen, and `readBatch(startLsn, maxBytes)` reads the appended records.
3. `shiftReplId(newReplId)` → retains all existing sealed & active files and keeps `headLsn` unchanged; sets `replId2 = oldReplId`, `secondReplOffset = headLsn`, `replId = newReplId`; cancels parked waiters; persists all 3 fields (`replId`, `replId2`, `secondReplOffset`) in 32-byte `binlog.meta` across reopen; subsequent `append(...)` continues monotonically from `headLsn` and `readBatch(oldLsn, maxBytes)` reads seamlessly across the `secondReplOffset` boundary.
4. `rebase(newReplId)` clears `replId2 = 0L`, `secondReplOffset = -1L` and resets to LSN `0`.
5. Edge cases: `resetTo` with `startLsn < 0` throws `IllegalArgumentException`; `shiftReplId` when `newReplId == replId` is a no-op for `replId2` (does not set `replId2 = replId`).

**Step 2: Run test to verify it fails**

```bash
./gradlew :test --tests "io.velo.repl.v2.SeqBinlogTest"
```
Expected: FAIL (missing `replId2()`, `secondReplOffset()`, `resetTo(...)`, `shiftReplId(...)`).

**Step 3: Implement minimal changes in `SeqBinlog.java`**

- Add fields:
  - `private volatile long replId2 = 0L;`
  - `private volatile long secondReplOffset = -1L;`
- Update `binlog.meta` constants and read/write:
  - `META_LENGTH_V2 = META_MAGIC.length + Long.BYTES` (16 bytes)
  - `META_LENGTH_V2_EXT = META_MAGIC.length + 3 * Long.BYTES` (32 bytes)
  - `readMeta(File)` accepts both 16-byte (sets `replId2 = 0L, secondReplOffset = -1L`) and 32-byte files; rejects any other size or bad magic.
  - `writeMeta(long replId, long replId2, long secondReplOffset)` writes 32 bytes atomically via temp-file rename.
- Add getters: `public long replId2()` and `public long secondReplOffset()`.
- Add `public void resetTo(long newReplId, long startLsn) throws IOException`:
  - Validates `startLsn >= 0`, `ensureOpen()`.
  - Detaches `activeChannel`, sets `rebasing = true`, cancels waiters, closes read cache & old channel.
  - Deletes existing log files, resets `activeStartLsn = startLsn`, `activeSize = 0L`, `headLsn = startLsn`.
  - Sets `replId = effectiveReplId`, `replId2 = 0L`, `secondReplOffset = -1L`, persists `writeMeta(...)`.
  - Opens `binlogFileForStartLsn(startLsn)` and puts it into `filesByStartLsn`, publishes file metrics.
- Add `public void shiftReplId(long newReplId) throws IOException`:
  - Validates `ensureOpen()`.
  - `long effectiveReplId = newReplId != 0L ? newReplId : generateReplId();`
  - Cancels parked waiters (under `rebasing = true` guard so no re-entrant park/append occurs).
  - If `this.replId != 0L && this.replId != effectiveReplId`: sets `this.replId2 = this.replId; this.secondReplOffset = this.headLsn;`.
  - Sets `this.replId = effectiveReplId;` and persists `writeMeta(this.replId, this.replId2, this.secondReplOffset)`.
  - Keeps all existing `filesByStartLsn`, `activeChannel`, `activeStartLsn`, `activeSize`, `headLsn` intact.
- Update `rebase(long newReplId)` to delegate to `resetTo(newReplId, 0L)` (eliminating code duplication).

**Step 4: Run tests and inspect JaCoCo**

```bash
./gradlew :test --tests "io.velo.repl.v2.SeqBinlogTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.SeqBinlog 1 920
scripts/test_field_access_check.sh SeqBinlogTest
```
Expected: PASS, 0 field-access issues, all new lines/branches covered.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/SeqBinlog.java src/test/groovy/io/velo/repl/v2/SeqBinlogTest.groovy
git commit -m "feat(repl): add PSYNC2 replId2 metadata, resetTo, and shiftReplId to SeqBinlog"
```

---

### Task 2: `DownstreamRegistry` — PSYNC2 Secondary Match in `handleHello`

**Files:**
- Modify: `src/main/java/io/velo/repl/v2/DownstreamRegistry.java`
- Test: `src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy`

**Step 1: Write failing tests in `DownstreamRegistryTest.groovy`**

Add test cases covering:
1. After `binlog.shiftReplId(newReplId)` at `L`:
   - `HELLO(savedReplId = oldReplId, savedLsn = L)` → returns `HI(INCREMENTAL, replId = newReplId, baseLsn = L, headLsn = binlog.headLsn())` and subsequent `FETCH(fromLsn = L)` streams new writes under `newReplId`.
   - `HELLO(savedReplId = oldReplId, savedLsn = L' < L)` where `L' >= earliestLsn` → returns `HI(INCREMENTAL, replId = newReplId, baseLsn = L', headLsn = binlog.headLsn())` and `FETCH(fromLsn = L')` streams seamlessly across `[L' .. L)` and `[L .. headLsn)`.
   - `HELLO(savedReplId = oldReplId, savedLsn = L + 1)` (`> secondReplOffset`) → returns `HI(FULL_SNAPSHOT)` (prevents diverging replica from claiming incremental).
   - `HELLO(savedReplId = oldReplId, savedLsn < earliestLsn)` → returns `HI(FULL_SNAPSHOT)`.
   - `HELLO(savedReplId = unrelatedReplId, savedLsn = L)` → returns `HI(FULL_SNAPSHOT)`.

**Step 2: Run test to verify it fails**

```bash
./gradlew :test --tests "io.velo.repl.v2.DownstreamRegistryTest"
```
Expected: FAIL (`HELLO` with `oldReplId` currently returns `FULL_SNAPSHOT`).

**Step 3: Implement minimal change in `DownstreamRegistry.handleHello`**

Update incremental eligibility check in `DownstreamRegistry.java`:
```java
boolean primaryMatch = req.savedReplId() != 0L
        && req.savedReplId() == currentReplId
        && req.savedLsn() >= earliestLsn
        && req.savedLsn() <= headLsn;

long secondaryReplId = binlog.replId2();
long secondReplOffset = binlog.secondReplOffset();
boolean secondaryMatch = secondaryReplId != 0L
        && req.savedReplId() == secondaryReplId
        && req.savedLsn() >= earliestLsn
        && req.savedLsn() <= secondReplOffset
        && req.savedLsn() <= headLsn;

boolean canIncremental = primaryMatch || secondaryMatch;
```
Reply always sends `currentReplId` in `HiPayload`, and binds `session` to `currentReplId` with `ackedLsn = req.savedLsn()`.

**Step 4: Run tests and inspect JaCoCo**

```bash
./gradlew :test --tests "io.velo.repl.v2.DownstreamRegistryTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.DownstreamRegistry 310 385
scripts/test_field_access_check.sh DownstreamRegistryTest
```
Expected: PASS, 0 field-access issues, new branches covered.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/DownstreamRegistry.java src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy
git commit -m "feat(repl): accept PSYNC2 replId2 match in DownstreamRegistry handleHello"
```

---

### Task 3: `UpstreamSession` & `OneSlot` — Replica Binlog Backlog Mirroring & Promotion Continuity

**Files:**
- Modify: `src/main/java/io/velo/repl/v2/UpstreamSession.java`
- Modify: `src/main/java/io/velo/persist/OneSlot.java` (`commitAsMasterRole`)
- Modify: `dyn/src/io/velo/command/InfoCommand.groovy` (`master_replid2` & `second_repl_offset`)
- Test: `src/test/groovy/io/velo/repl/v2/UpstreamSessionTest.groovy`
- Test: `src/test/groovy/io/velo/repl/v2/LocalPersistSlotRoleOperationsTest.groovy`
- Test: `src/test/groovy/io/velo/repl/v2/ReplicationV2E2ETest.groovy`

**Step 1: Write failing tests**

1. In `UpstreamSessionTest.groovy`:
   - Normal slave (`relayBinlog == null`, `binlogOn == false`, `oneSlot.getSeqBinlog() != null`):
     - After `FULL_SNAPSHOT` completes at `(replId = A, baseLsn = L)`, `oneSlot.getSeqBinlog()` has `replId == A`, `headLsn == L`, `earliestLsn == L`.
     - After applying `FETCH_BATCH` records (including duplicate records where `putIfSeqBigger` returns `false`), `oneSlot.getSeqBinlog()` mirrors every record and has `headLsn == batch.nextLsn()`.
     - On `HI(INCREMENTAL)` after master failover (`replId` changes `A → B` at `baseLsn == L` where `seqBinlog.headLsn() == L`), `seqBinlog.shiftReplId(B)` preserves prior files and shifts `replId2 = A, secondReplOffset = L`.
     - If `seqBinlog.headLsn() != batch.nextLsn()` after a batch (simulated stale `BIG_STRING_REF` skipped by master), `seqBinlog.resetTo(savedReplId, batch.nextLsn())` realigns `headLsn` without crashing.
   - Dual-role migration target (`relayBinlog != null` or `binlogOn == true`): retains existing `rebase(0L)` + `relayBinlog.append(...)` behavior unchanged.
2. In `LocalPersistSlotRoleOperationsTest.groovy`:
   - `commitSlotAsMaster(slot, newReplId)` preserves `seqBinlog` files and shifts `replId2 = oldReplId`, `secondReplOffset = oldHeadLsn`.
3. In `ReplicationV2E2ETest.groovy`:
   - **End-to-end PSYNC2 failover test (3 nodes: Master A, Replica B, Lagging Replica C):**
     - Master A writes batch 1 (B and C both sync to `L1`), then batch 2 (B syncs to `L2`, C stays at `L1`).
     - Promote B to Master (`newReplId = B_id`); write batch 3 on B (advances to `L3`).
     - Reconnect lagging Replica C (at `(A_id, L1)`) and demoted old Master A (at `(A_id, L2)`) to B.
     - Assert **both** C and A receive `HI(INCREMENTAL)` (zero `SNAPSHOT` state transitions) and converge to identical data at `(B_id, L3)`.

**Step 2: Run tests to verify they fail**

```bash
./gradlew :test --tests "io.velo.repl.v2.UpstreamSessionTest" --tests "io.velo.repl.v2.LocalPersistSlotRoleOperationsTest" --tests "io.velo.repl.v2.ReplicationV2E2ETest"
```
Expected: FAIL.

**Step 3: Implement minimal changes**

- **`UpstreamSession.java`:**
  - Helper `private @Nullable SeqBinlog replicaBacklogBinlog()`: returns `oneSlot.getSeqBinlog()` when `relayBinlog == null && (oneSlot.getDynConfig() == null || !oneSlot.getDynConfig().isBinlogOn())`, otherwise `null` (so dual-role migration keeps its existing `relayBinlog` path untouched).
  - In `handleHi` (`HiMode.INCREMENTAL`): align `replicaBacklogBinlog()` if non-null:
    - If `backlog.replId() == hi.replId() && backlog.headLsn() == hi.baseLsn()`: already aligned.
    - Else if `backlog.headLsn() == hi.baseLsn() && backlog.replId() != 0L`: `backlog.shiftReplId(hi.replId())`.
    - Else: `backlog.resetTo(hi.replId(), hi.baseLsn())`.
  - In `handleSnapshotData` (`data.done() == true`): if `replicaBacklogBinlog() != null`, call `backlog.resetTo(this.activeReplId, this.pendingBaseLsn)` (else existing `rebase(0L)` path for dual-role migration).
  - In `applyRecordItem`: if `backlog != null`, always `backlog.append(rec.toRecord())` (for all record types including deduplicated `WAL_PUT`/`BIG_STRING_REF`, `DICT`, `DYN_CONFIG`, `ACL_UPDATE`, `FLUSH`, `UPDATE_SEQ`).
  - In `handleFetchBatch`: after applying all items, if `backlog != null && backlog.headLsn() != batch.nextLsn()`, call `backlog.resetTo(this.savedReplId, batch.nextLsn())`.
- **`OneSlot.java` (`commitAsMasterRole`):**
  - Replace `seqBinlog.rebase(newReplId)` with `seqBinlog.shiftReplId(newReplId)`.
- **`InfoCommand.groovy`:**
  - Replace hardcoded `'0' * 40` and `-1` with `formatReplId(seqBinlog != null ? seqBinlog.replId2() : 0L)` and `(seqBinlog != null ? seqBinlog.secondReplOffset() : -1L)` in both slave and master branches.

**Step 4: Run tests and inspect JaCoCo**

```bash
./gradlew :test --tests "io.velo.repl.v2.UpstreamSessionTest" --tests "io.velo.repl.v2.LocalPersistSlotRoleOperationsTest" --tests "io.velo.repl.v2.ReplicationV2E2ETest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.UpstreamSession 640 870
scripts/test_field_access_check.sh UpstreamSessionTest LocalPersistSlotRoleOperationsTest ReplicationV2E2ETest
```
Expected: PASS, 0 field-access issues, all changed lines/branches covered.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/UpstreamSession.java src/main/java/io/velo/persist/OneSlot.java dyn/src/io/velo/command/InfoCommand.groovy src/test/groovy/io/velo/repl/v2/UpstreamSessionTest.groovy src/test/groovy/io/velo/repl/v2/LocalPersistSlotRoleOperationsTest.groovy src/test/groovy/io/velo/repl/v2/ReplicationV2E2ETest.groovy
git commit -m "feat(repl): mirror replica binlog backlog and enable PSYNC2 failover resync"
```

---

### Task 4: `ReplFlowMonitor` — Lock-Free Node-Wide Bandwidth Limiter & Config

**Files:**
- Create: `src/main/java/io/velo/repl/v2/ReplFlowMonitor.java`
- Modify: `src/main/java/io/velo/ConfForSlot.java` (`ConfRepl.maxReplTransferBytesPerSecond`)
- Modify: `src/main/java/io/velo/MultiWorkerServer.java` (load `repl.maxTransferBytesPerSecond` from `velo.properties`)
- Test: `src/test/groovy/io/velo/repl/v2/ReplFlowMonitorTest.groovy`

**Step 1: Write failing test in `ReplFlowMonitorTest.groovy`**

Test cases (using injectable `AtomicLong fakeClockMs`):
1. Unlimited mode (`maxBytesPerSecond == 0`): `acquireBudget(1 MiB)` always returns `1 MiB`; `recordTransferred(...)` still tracks `transferredBytesPerSecond()`.
2. Limited mode (e.g. `maxBytesPerSecond = 1 MiB`):
   - First `acquireBudget(600 KiB)` returns `600 KiB`.
   - Second `acquireBudget(600 KiB)` returns `424 KiB` (clamped to remaining).
   - Third `acquireBudget(600 KiB)` returns `0`; `millisUntilNextWindow()` returns remaining ms in the 1000ms window (`>= 1`).
   - `refund(200 KiB)` makes `200 KiB` immediately available again in the same window.
   - Advancing `fakeClockMs` by 1000ms rolls the window, saves previous window total in `transferredBytesPerSecond()`, and restores full `1 MiB` budget.
   - Advancing `fakeClockMs` by >= 2000ms resets `transferredBytesPerSecond()` to `0`.
3. Concurrent multi-thread `acquireBudget` calls never exceed `maxBytesPerSecond` in a single window.
4. Negative `maxBytesPerSecond` or `requestedBytes <= 0` validation.

**Step 2: Run test to verify it fails**

```bash
./gradlew :test --tests "io.velo.repl.v2.ReplFlowMonitorTest"
```
Expected: FAIL (`ReplFlowMonitor` does not exist).

**Step 3: Implement `ReplFlowMonitor.java` and config wiring**

- Create `src/main/java/io/velo/repl/v2/ReplFlowMonitor.java`:
  - Lock-free 1-second tumbling window using `AtomicLong windowStartMs`, `AtomicLong windowUsedBytes`, `AtomicLong lastSecondBytes`, and `LongSupplier maxBytesPerSecondSupplier` + `LongSupplier clockMs`.
  - `public int acquireBudget(int requestedBytes)`
  - `public void refund(int unusedBytes)`
  - `public void recordUnthrottled(int bytes)` (optional throughput accounting)
  - `public long millisUntilNextWindow()`
  - `public long transferredBytesPerSecond()`
  - `public boolean isEnabled()` (`maxBytesPerSecondSupplier.getAsLong() > 0`)
- Add `public long maxReplTransferBytesPerSecond = 0L;` to `ConfForSlot.ConfRepl` (with `< 0` validation in `checkIfValid()` and `toString()`).
- Load `repl.maxTransferBytesPerSecond` (default `0L`) in `MultiWorkerServer.java` alongside `repl.binlogOneFileMaxLength`.

**Step 4: Run tests and inspect JaCoCo**

```bash
./gradlew :test --tests "io.velo.repl.v2.ReplFlowMonitorTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.ReplFlowMonitor 1 200
scripts/test_field_access_check.sh ReplFlowMonitorTest
```
Expected: PASS, >= 90% coverage, 0 field-access issues.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/repl/v2/ReplFlowMonitor.java src/main/java/io/velo/ConfForSlot.java src/main/java/io/velo/MultiWorkerServer.java src/test/groovy/io/velo/repl/v2/ReplFlowMonitorTest.groovy
git commit -m "feat(repl): add lock-free ReplFlowMonitor and maxReplTransferBytesPerSecond config"
```

---

### Task 5: Wire `ReplFlowMonitor` into `DownstreamRegistry`, `XGroup`, `OneSlot`, and `LocalPersist`

**Files:**
- Modify: `src/main/java/io/velo/persist/LocalPersist.java` (hold shared node-wide `ReplFlowMonitor`)
- Modify: `src/main/java/io/velo/persist/OneSlot.java` (pass shared `ReplFlowMonitor` into `DownstreamRegistry`)
- Modify: `src/main/java/io/velo/repl/v2/DownstreamRegistry.java` (throttle `handleSnapshotNext` and non-caught-up `handleFetch`, cancel deferred snapshot timers on `onDisconnect`/`closeAll`)
- Modify: `src/main/java/io/velo/command/XGroup.java` (bridge `HandleResult` for both `SNAPSHOT_NEXT` and `FETCH` via shared helper)
- Modify: `dyn/src/io/velo/command/InfoCommand.groovy` (expose `repl_transfer_bytes_per_sec` when `flowMonitor != null`)
- Test: `src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy`
- Test: `src/test/groovy/io/velo/command/XGroupTest.groovy` (if present — verify `SNAPSHOT_NEXT` `DeferredResult` → `AsyncReply`)

**Step 1: Write failing tests in `DownstreamRegistryTest.groovy`**

Add test cases covering:
1. `handleSnapshotNext` with `ReplFlowMonitor`:
   - When budget > 0: caps `cursor.nextBatch(allowed)` and refunds unused bytes (`allowed - batchBytes.length`).
   - When budget == 0: returns `DeferredResult` scheduled via `timerScheduler` after `millisUntilNextWindow()`; when timer fires after window roll, completes with `SNAPSHOT_DATA`.
   - `onDisconnect(sessionId)` or `closeAll()` while a throttled `SNAPSHOT_NEXT` is deferred cancels the timer and completes the future with `ERROR(RETRYABLE)`.
2. `handleFetch` with `ReplFlowMonitor`:
   - **Caught-up fetch** (`headLsn - fromLsn <= catchUpLagBytes`): **never throttled** even when `ReplFlowMonitor` budget is 0 — returns `SyncResult` immediately.
   - **Catch-up fetch** (`headLsn - fromLsn > catchUpLagBytes`):
     - When budget > 0: caps `maxBytes` to `allowed` and refunds unused bytes (`allowed - wireBytes.length`).
     - When budget == 0: returns `DeferredResult` scheduled via `timerScheduler` after `millisUntilNextWindow()`; completes with `FETCH_BATCH` when timer fires.
     - `onDisconnect(sessionId)` / `rebase` while deferred cancels timer and fails cleanly (`RETRYABLE` / `REPLID_MISMATCH`).
3. Two `DownstreamRegistry` instances sharing one `ReplFlowMonitor` share the same node-wide byte budget.

**Step 2: Run tests to verify they fail**

```bash
./gradlew :test --tests "io.velo.repl.v2.DownstreamRegistryTest"
```
Expected: FAIL.

**Step 3: Implement minimal changes**

- **`LocalPersist.java`:** Create one `private final ReplFlowMonitor replFlowMonitor = new ReplFlowMonitor(() -> ConfForSlot.global.confRepl.maxReplTransferBytesPerSecond);` with `public ReplFlowMonitor getReplFlowMonitor()`.
- **`OneSlot.java`:** Pass `LocalPersist.getInstance().getReplFlowMonitor()` into `DownstreamRegistry` constructor (overload keeping existing constructor defaulting to `null`/unlimited for unit tests).
- **`DownstreamRegistry.java`:**
  - Change `handleSnapshotNext(long sessionId, SnapshotNextPayload req, @Nullable TimerScheduler timerScheduler)` to return `HandleResult` (keep 2-arg overload delegating with `null` scheduler for backward-compatible callers/tests).
  - Track deferred throttled requests per `sessionId` (cancelling timer on `onDisconnect`, `closeAll`, or replacement request).
  - In `handleSnapshotNext`: acquire budget from `flowMonitor`; if `allowed == 0 && timerScheduler != null`, return `DeferredResult` scheduled after `flowMonitor.millisUntilNextWindow()`; otherwise call `cursor.nextBatch(allowed)` and refund `Math.max(0, allowed - batchBytes.length)`.
  - In `handleFetch`: when `req.fromLsn() < headLsn`, check `boolean catchingUp = (headLsn - req.fromLsn()) > catchUpLagBytes`. If `catchingUp && flowMonitor != null && flowMonitor.isEnabled()`: acquire budget; if `allowed == 0 && timerScheduler != null`, return `DeferredResult` scheduled after `flowMonitor.millisUntilNextWindow()`; otherwise call `buildFetchReply(req.fromLsn(), allowed)` and refund unused bytes.
- **`XGroup.java`:** Extract `toCommandResult(long sessionId, short slot, DownstreamRegistry.HandleResult result)` and use it for both `handleSnapshotNext` and `handleFetch`.
- **`InfoCommand.groovy`:** Add `repl_transfer_bytes_per_sec` from `LocalPersist.getInstance().getReplFlowMonitor().transferredBytesPerSecond()`.

**Step 4: Run tests and inspect JaCoCo**

```bash
./gradlew :test --tests "io.velo.repl.v2.DownstreamRegistryTest" --tests "io.velo.repl.v2.ReplicationV2E2ETest" --tests "io.velo.command.XGroupTest"
python3 scripts/jacoco_cover.py io.velo.repl.v2.DownstreamRegistry 385 600
scripts/test_field_access_check.sh DownstreamRegistryTest XGroupTest
```
Expected: PASS, 0 field-access issues, all changed lines/branches covered.

**Step 5: Commit**

```bash
git add src/main/java/io/velo/persist/LocalPersist.java src/main/java/io/velo/persist/OneSlot.java src/main/java/io/velo/repl/v2/DownstreamRegistry.java src/main/java/io/velo/command/XGroup.java dyn/src/io/velo/command/InfoCommand.groovy src/test/groovy/io/velo/repl/v2/DownstreamRegistryTest.groovy
git commit -m "feat(repl): wire node-wide ReplFlowMonitor into DownstreamRegistry and XGroup"
```

---

### Task 6: Update Architecture Design Doc & Final Verification

**Files:**
- Modify: `doc/design/09_replication_design.md` (document 32-byte `binlog.meta`, PSYNC2 `replId2`/`secondReplOffset`, replica backlog mirroring, and `ReplFlowMonitor`)

**Step 1: Update `doc/design/09_replication_design.md`**

Keep the design doc synchronized with the implemented PSYNC2 and `ReplFlowMonitor` behavior.

**Step 2: Run full replication v2 test suite + field access check**

```bash
./gradlew :test --tests "io.velo.repl.v2.*" --tests "io.velo.command.XGroupTest" --tests "io.velo.command.WGroupTest"
scripts/test_field_access_check.sh
```
Expected: All tests PASS, 0 field-access issues.

**Step 3: Commit**

```bash
git add doc/design/09_replication_design.md
git commit -m "docs(repl): document PSYNC2 replId2 and ReplFlowMonitor in 09_replication_design.md"
```
