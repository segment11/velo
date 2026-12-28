# Bug 99 — Cluster Module Review (Round 1)

**Module:** `io.velo.repl.cluster.*` + `io.velo.command.ClusterxCommand` (dyn) + `io.velo.command.ManageCommand` (dyn) — Velo slot migration / failover cutover
**Round:** 1
**Author:** AI agent 1
**Reviewer:** AI agent 2 (GLM5.4)
**Status:** stage 5 re-review complete (AI agent 2, 2026-12-28, HEAD `4306d8b3`) — **99.1 / 99.3 / 99.4 / 99.5 ACCEPTED** (every RED independently re-derived, 172/172 focused tests green, JaCoCo confirmed on the claimed lines, e2e 9/9), **99.2 CHANGES REQUESTED** (C1 High: the import marker is cleared on the charge node only — the target shard's replica keeps it forever and the next migration into that shard stalls at the durability gate), follow-ups C2 (Low, 99.5 perpetual hello-retry) and C3 (Low, untested refusal arm of 99.1); new finding 99.6 filed (bootstrap `Unknown session` fatal on a replica's owned slot, 1/18 boots); evidence `logs/20261228_024922_cluster_module_rereview_agent2_bug_99.log` — **author response: C1, C2, C3 and 99.6 are all fixed; 6/6 findings fixed**
**Review branch:** `review/cluster` (cut for the fix phase; the fixes are `9139c5fb`..`981fca4a` on top of the base below — stage-5 note: another session later added `d85bd80e`, an unrelated `FdReadWrite` split, which is outside this report)
**Reviewed commit:** `e780e690aec233932d405722dd380ca0a1ffc3c5`

> Delta declaration (rounds M>1 only): n/a — round 1.

## Scope

Files read (method + line ranges):

- `scripts/e2e/velo_cluster/e2e_velo_cluster.sh` — `main()` (117-144), `write_node_props()` (78-96), `start_node()` (98-115), `pick_ports()` (40-59), `cleanup()` (21-37)
- `scripts/e2e/velo_cluster/velo_cluster_e2e.py` — `E2E.__init__` (28-51), `bootstrap_cluster()` (207-215), `routing_smoke()` (217-229), `migrate_first_block()` (231-250), `failover_replica()` (252-271), `broadcast_setnodes()` (132-135), **`broadcast_setslot()` (137-140)**, `assert_cluster_ok()` (146-148), `wait_for_migration_success()` (173-181), `wait_for_value()` (183-194), `find_key_for_slot()` (150-162), `expect_moved()` (164-171), `run()` (286-305)
- `scripts/e2e/velo_cluster/cluster_migration_failover_bug_review.md` — whole file (571 lines) — prior-round refutations for this e2e area (Bugs 1-4, all `fixed`; must not be re-reported)
- `dyn/src/io/velo/command/ClusterxCommand.groovy` — `setslot()` (1435-1679), **`charge-node cutover branch` (1596-1604)**, **`target-shard-replica branch` (1605-1622)**, **`source-shed branch` (1623-1630)**, `durability gate` (1645-1676), `mutateMetadata()` (1528-1562), **`clearMigrationFlags()` (1412-1416)**, `info()` (566-708), `migrate()` (731-860), `migrate cancel` (760-794), `reset()` (1090-1142)
- `dyn/src/io/velo/command/ManageCommand.groovy` — `parseSlots()` (85-124), **`migrateFrom()` (574-671)**, **`migrateFromAbort()` (680-740)**
- `src/main/java/io/velo/persist/OneSlot.java` — `attachUpstream()` (490-533), **`detachUpstream()` (535-559)**, `closeReplicationForRelease()` (561-575), `isReadonly()`/`isCanRead()`/`setCanRead()` (824-855), `commitAsMasterRole()` (2703-2723), `prepareForSlaveRole()` (2731-2748), `commitAsSlaveRole()` (2758-2780), **`addUpstream()` (2790-2808)**, `dropUpstream()` (2816-2819), `hasUpstream()` (2824-2826), `hasCaughtUpUpstream()` (2831-2834), `flush()` (2269-2340)
- `src/main/java/io/velo/repl/v2/UpstreamSession.java` — `transitionTo()` (478-520), **`closeInternal()` (522-560)**, `handleError()` (894-930), `scheduleReconnect()` (947-965), `setSlotCanRead()` (1044-1053), FLUSH record handling (876-882)
- `src/main/java/io/velo/repl/v2/DownstreamRegistry.java` — `PendingFetch.onCancelled()` (218-228), **`closeAll()` (715-747)**, `cancelPendingFetch()` (811-821), `cleanUp()` (749-752)
- `src/main/java/io/velo/persist/LocalPersist.java` — `releaseOneSlot()` (219-249)
- `src/main/java/io/velo/BaseCommand.java` — `getCvSpTypeOnly()` (955-979, `canRead` check at 964)
- `src/main/java/io/velo/ShardStorage.java` — `exists()` (355-366, `canRead` check at 362)
- `src/main/java/io/velo/RequestHandler.java` — `GET` shortcut (570-595), `CannotReadException` → `ErrorReply.CANNOT_READ` (584-586, 647-650)
- `src/test/groovy/io/velo/repl/cluster/ClusterxBase.groovy` — `startCluster()` (59-110), `bootstrapInitialTopology()` (112-118), `initialNodesArgs()` (120-127), **`broadcastSetNodes()` (140-145)**, **`broadcastSetSlot()` (147-152)**, `migrateSlot()` (154-170), **`broadcastSetSlotChargeFirst()` (172-183)**, `waitClusterxOk()` (266-281), `waitForInfo()` (302-313), `waitForValue()` (315-330)
- `src/test/groovy/io/velo/repl/cluster/ClusterMigrationFailoverManualTest.groovy` — both tests (16-58, migration case at 16-37, `broadcastSetSlot(0, nodes[1].nodeId)` at 28)
- `dyn/test/io/velo/command/ClusterxCommandTest.groovy` — `test setslot ...` cases (1023-1415), `test setslot does not change local role ...` (1229-1291)

Reference docs (ground truth):

- `doc/design/20_slot_migration_replication_model.md` — §3 migration sequence diagram (lines 30-73), §4.1 `addUpstream` vs `dropUpstream` (79-91), §4.4 serve predicate (112-131), §5.1 `ManageCommand` (137-147), §5.2 `ClusterxCommand SETSLOT` cutover (149-163) — **line 159 states the controller must broadcast `SETSLOT` "target first, source last"**
- `doc/design/16_cluster_management_design.md` — cluster command surface
- `AGENTS.md` — build/test/JaCoCo commands, bug-review workflow
- `doc/bug_reviews/STATE.md` — id allocation (next_bug_id was 99), module coverage
- `scripts/e2e/velo_cluster/cluster_migration_failover_bug_review.md` — prior rounds for this e2e area (Bugs 1-4, all fixed; **not re-reported here**)
- Redis 7.2 semantics are not the oracle for these findings (they are Velo-internal cluster-protocol defects), so no external Redis URL is cited; the oracle is the Velo design doc above.

Commands run (baseline):

```bash
./gradlew jar                                        # BUILD SUCCESSFUL
KEEP_DATA=true scripts/e2e/velo_cluster/e2e_velo_cluster.sh            # exit=1: ERR cannot read (3/3 runs)
KEEP_DATA=true RUN_MIGRATION=false scripts/e2e/velo_cluster/e2e_velo_cluster.sh   # exit=0: all checks passed
KEEP_DATA=true RUN_FAILOVER=false scripts/e2e/velo_cluster/e2e_velo_cluster.sh    # exit=1: ERR cannot read
VELO_CLUSTER_MANUAL=true ./gradlew :test --tests "io.velo.repl.cluster.ClusterMigrationFailoverManualTest" --rerun-tasks
#   2 tests completed, 1 failed — migration case: ERR cannot read; failover case passes
```

Evidence logs:

- `doc/bug_reviews/logs/20261228_001500_cluster_module_review_agent1_bug_99.log` — e2e transcript + 6 probe transcripts
- `doc/bug_reviews/logs/20261228_001500_cluster_module_review_agent1_bug_99_e2e_migration.log` — full Python e2e migration-only transcript

---

## Finding 1 (Bug 99.1): Migration target is left unreadable and unwritable after `CLUSTERX SETSLOT` promotes it

**Severity:** High
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — AI agent 2, round 1 (see Review Feedback; impact wording refined: the broken flags are persisted, and a configured replica does obtain a readable copy) · **stage 5:** fix `9139c5fb` **ACCEPTED** (`REFINED`: the wrong precondition is gone; no completeness evidence survives the session teardown — see Re-review), follow-up C3

### Cited files / lines

```groovy
// dyn/src/io/velo/command/ClusterxCommand.groovy:1596-1604
if (isMySelfNodeChargeThisInnerSlot) {
    if (slotOwner.hasUpstream()) {
        // dual-role import cutover: drop the upstream and soft-promote, keeping downstream replicas
        // and binlog continuity so they need no full re-fetch
        slotOwner.detachUpstream()
    } else {
        log.info 'Clusterx set slot {} to node id {} is my self node charge, is already master, do nothing, slot={}',
                toClientSlot, nodeId, innerSlot
    }
}
```

```java
// src/main/java/io/velo/persist/OneSlot.java:541-559 — the only restore of read/write on this path
public void detachUpstream() throws IOException {
    checkOwner();
    var prev = this.upstreamSession;
    this.upstreamSession = null;
    if (prev != null) { prev.close(); }
    if (metaChunkSegmentIndex != null) { metaChunkSegmentIndex.clearUpstreamCheckpoint(); }
    if (dynConfig != null) {
        if (isReadonly()) { setReadonly(false); }
        if (!isCanRead()) { setCanRead(true); }
    }
}
```

```java
// src/main/java/io/velo/repl/v2/UpstreamSession.java:522-533 — closing the import session un-readables the slot
private void closeInternal(boolean sendBye) {
    if (state == State.CLOSED) { return; }
    cancelRequestTimeoutTimer();
    cancelReconnectTimer();
    this.state = State.CLOSED;
    this.inFlightRequest = false;
    this.requestGeneration++;
    this.connectGeneration++;
    this.caughtUp = false;
    setSlotCanRead(false);
```

```java
// src/main/java/io/velo/persist/OneSlot.java:502-506 — and clears the session, so hasUpstream() becomes false
Runnable onClosed = () -> {
    if (this.upstreamSession == holder[0]) {
        this.upstreamSession = null;
    }
};
```

```groovy
// dyn/src/io/velo/command/ClusterxCommand.groovy:1623-1630 — the source shed kills the importer's session
} else {
    slotOwner.closeReplicationForRelease()
    slotOwner.flush()
    // shed: this node no longer owns the slot ...
    localPersistForRelease.releaseOneSlot(innerSlot as short)
}
```

```java
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:718-747 — closeAll() cancels the parked fetch,
// which is what makes the importer receive NOT_SERVING "Fetch cancelled"
public void closeAll() {
    var sessionIds = new ArrayList<>(sessions.keySet());
    for (var id : sessionIds) { onDisconnect(id); }
    var remainingPendingIds = new ArrayList<>(pendingFetches.keySet());
    for (var id : remainingPendingIds) { cancelPendingFetch(id); }
    sessions.clear();
    ...
}
```

### Root cause

`OneSlot.addUpstream()` (used by `MANAGE SLOT ... MIGRATE_FROM`, `OneSlot.java:2790-2808`)
puts the target slot into `readonly=true, canRead=false`. When the import reaches caught-up,
`canRead` becomes `true`, but `readonly` stays `true` until the cutover.

`ClusterxCommand.setslot()` promotes the target through `detachUpstream()`, which is the only
code on this path that clears `readonly` and sets `canRead=true`. But that call is guarded by
`slotOwner.hasUpstream()`.

The import `UpstreamSession` can already be torn down before the target's own `SETSLOT` runs.
The source's shed branch calls `closeReplicationForRelease()` → `DownstreamRegistry.closeAll()`
→ `cancelPendingFetch()` → the importer's parked fetch is answered `NOT_SERVING`
("Fetch cancelled") → `UpstreamSession.closeInternal()` sets `canRead=false` → the `onClosed`
callback nulls `oneSlot.upstreamSession`, so `hasUpstream()` returns `false`.

The target's `SETSLOT` therefore takes the *"is already master, do nothing"* branch, which
never promotes the slot. It stays `readonly=true, canRead=false` permanently.

The branch's precondition is wrong: `hasUpstream() == false` does not imply "this slot is
already a healthy master". It also implies "the import session is gone", and after the
session is gone the caught-up evidence (`UpstreamSession.isCaughtUp()`,
`OneSlot.hasCaughtUpUpstream()`) is destroyed together with it — the product can no longer
tell "the import completed and the session was torn down afterwards" from "the import never
completed".

### Trigger / impact

Trigger: any `CLUSTERX SETSLOT` cutover in which the source's shed reaches the target before
the target's own `SETSLOT` is processed.

Observed on the migration target after the cutover:

```text
PROBE GET on target: ERROR cannot read
PROBE SET on target: ERROR You can't write against a read only replica.
PROBE EXISTS on target: ERROR cannot read
```

(`ERR cannot read` comes from `BaseCommand.getCvSpTypeOnly()` `BaseCommand.java:964` and
`ShardStorage.exists()` `ShardStorage.java:362` when `!oneSlot.isCanRead()`.)

The state is not recoverable through the API:

```text
PROBE retry SETSLOT on target: 'OK'
PROBE GET on target after retry SETSLOT: ERROR cannot read
PROBE GET on target (broken state): ERROR cannot read
PROBE MIGRATE_FROM_ABORT on broken target: 'OK'
PROBE GET on target after abort: ERROR cannot read
```

Target-node server log (the ordering that trips the branch):

```text
23:50:28.116 Update dyn config, key=readonly, value=true, slot=0
23:50:28.122 Update dyn config, key=canRead, value=false, slot=0
23:50:28.127 Repl add upstream: readonly true, not readable, downstream and binlog kept, slot=0
23:50:28.722 Update dyn config, key=canRead, value=true, slot=0
23:50:29.204 ERROR Received fatal NOT_SERVING from master (127.0.0.1:58321) for slot 0: Fetch cancelled; closing session
23:50:29.211 Update dyn config, key=canRead, value=false, slot=0
23:50:29.229 INFO  Clusterx set slot 0 to node id velo-e2e-1 is my self node charge, is already master, do nothing, slot=0
```

Durability impact: the same cutover also wipes the **source** copy (`slotOwner.flush()` in the
non-target branch). So after the broken cutover the acknowledged key exists only inside the
target's now-unreadable slot — an acknowledged write becomes unreachable from the cluster.

### Suggested fix direction

The charge-node cutover must not decide "already a master" from `hasUpstream()`. It must
decide from the slot's actual state, and it needs an evidence source that survives the
session teardown:

1. Record a durable per-slot "import reached caught-up" flag when the import completes
   (cleared by a fresh `addUpstream`), so the cutover can still tell "data present" from
   "data absent" after the `UpstreamSession` is gone.
2. In the charge-node branch: if the slot is not already a healthy master
   (`readonly || !canRead`), promote it explicitly (clear `readonly`, set `canRead=true`) when
   the import-completed flag says the data is there; otherwise fail loudly with a retryable
   error instead of silently no-op'ing (the existing `ERR downstream replica not caught up,
   retry setslot` shape is the precedent).
3. The source must not shed + flush the slot before the target has promoted. That ordering is
   currently only a controller convention (`doc/design/20_slot_migration_replication_model.md:159`),
   not enforced by the product.

Constraints: `detachUpstream()` must keep its current semantics (clear the upstream checkpoint,
keep `SeqBinlog` continuity and the connected downstream sessions). The promotion must run on
the slot's worker thread (the existing `SlotHub.invoke` closure already does).

---

## Finding 2 (Bug 99.2): `import_migrating_slot` is never cleared after a successful cutover

**Severity:** High
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — AI agent 2, round 1 (see Review Feedback; a restart of the owner clears the transient marker, a `SETNODES` re-broadcast does not) · **stage 5:** fix `7c77804c` **CHANGES REQUESTED** — C1 (High): cleared on the charge node only; the target shard's replica keeps the marker forever and blocks the next migration into the shard

### Cited files / lines

```groovy
// dyn/src/io/velo/command/ClusterxCommand.groovy:1412-1416 — SETSLOT's metadata commit
private static void clearMigrationFlags(TopologyBuilder builder, int shardIndex) {
    def current = builder.migration().shardMigration(shardIndex)
    builder.setShardMigration(new MigrationState.ShardMigration(shardIndex,
            current.importMigratingSlot(), Shard.NO_MIGRATING_SLOT, null, 0))
}
```

```groovy
// dyn/src/io/velo/command/ClusterxCommand.groovy:1536-1546 — called for the target shard and every other shard
def toShardLive = builder.shards()[toShard.shardIndex()]
// add
toShardLive.multiSlotRange.removeOrAddSet(removeNone, addSet)
clearMigrationFlags(builder, toShard.shardIndex())
builder.shards().eachWithIndex { ss, shardIdx ->
    if (shardIdx != toShard.shardIndex()) {
        // remove
        ss.multiSlotRange.removeOrAddSet(addSet, removeNone)
        clearMigrationFlags(builder, shardIdx)
    }
}
```

```groovy
// dyn/src/io/velo/command/ManageCommand.groovy:621-628 — the marker is published on migrate_from
topologyServiceForImport.updateMigration({ MigrationState state ->
    state.withShardMigration(new MigrationState.ShardMigration(importShardIndex,
            toClientSlot, state.shardMigration(importShardIndex).exportMigratingSlot(),
            state.shardMigration(importShardIndex).migratingToHost(),
            state.shardMigration(importShardIndex).migratingToPort()))
})
```

```groovy
// dyn/src/io/velo/command/ManageCommand.groovy:602-606 — and read back by the next import
def importShardMigration = importShard != null ? snapshot.migration().shardMigration(importShard.shardIndex()) : null
if (importShardMigration != null
        && importShardMigration.importMigratingSlot() != Shard.NO_MIGRATING_SLOT
        && importShardMigration.importMigratingSlot() != toClientSlot) {
    return new ErrorReply('another import migrate is in progress, slot=' + importShardMigration.importMigratingSlot())
}
```

The only writers that reset the marker to `Shard.NO_MIGRATING_SLOT` are
`ManageCommand.migrateFromAbort()` (`ManageCommand.groovy:705-710` and `:723-728`).

### Root cause

`MANAGE SLOT <slot> MIGRATE_FROM` publishes `importMigratingSlot = <slot>` on the target
shard's transient migration state. Nothing on the success path clears it: `SETSLOT`'s
`mutateMetadata()` calls `clearMigrationFlags()`, but that helper only clears
`exportMigratingSlot` and deliberately carries `current.importMigratingSlot()` over.

### Trigger / impact

Trigger: any successfully completed slot migration.

Observed with the documented cutover order (target first, source last) — the migration itself
succeeds, but the target shard stays wedged:

```text
PROBE GET on target: 'before-migrate'
PROBE INFO on target: 'cluster_state:ok\r\ncluster_known_nodes:4\r\ncluster_current_epoch:3\r\ncluster_my_epoch:3\r\nmigrating_state:migrating\r\nimport_migrating_slot:0\r\nexport_migrating_slot:-1\r\n'
PROBE second MIGRATE_FROM for slot 4096 on the target shard: ERROR another import migrate is in progress, slot=0
```

Impact:

- `CLUSTERX INFO` reports `migrating_state:migrating` on a shard whose migration finished —
  an operator reading the cluster state is told a migration is in flight when it is not.
- The shard can never import another slot again. The only way out is
  `MANAGE SLOT <slot> MIGRATE_FROM_ABORT`, which destroys the migrated data (Finding 3).

### Suggested fix direction

Clear `importMigratingSlot` for the target shard in `SETSLOT`'s `mutateMetadata()` once the
cutover has promoted the target. `clearMigrationFlags` is the natural place, but it must clear
the import marker only on the shard that actually completed the import — clearing it on every
shard would drop an unrelated in-flight import.

Constraint: the marker lives in the transient (never persisted) migration state
(`ManageCommand.groovy:598`), so the clear is a `TopologyBuilder` write inside the same
`apply({...})` operator that already clears the export marker — no extra persistence round
trip.

---

## Finding 3 (Bug 99.3): `MANAGE SLOT ... MIGRATE_FROM_ABORT` destroys the data of a slot the node already owns

**Severity:** High
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — AI agent 2, round 1 (see Review Feedback; the abort is correct for a genuinely in-flight import and becomes a no-op once the marker is gone) · **stage 5:** fix `4923fa0a` **ACCEPTED**

### Cited files / lines

```groovy
// dyn/src/io/velo/command/ManageCommand.groovy:693-712 — the only precondition
def snapshot = localPersist.multiShard.getTopologyService().current()
def importShard = snapshot.mySelf()
def importShardIndex = importShard != null ? importShard.shardIndex() : -1
boolean hasInFlightImport = importShard != null
        && snapshot.migration().shardMigration(importShardIndex).importMigratingSlot() == toClientSlot
if (!hasInFlightImport) {
    log.warn 'Manage migrate_from_abort, no in-flight import for slot={}, inner slot={}', toClientSlot, innerSlot
    return ClusterxCommand.OK
}
```

```groovy
// dyn/src/io/velo/command/ManageCommand.groovy:717-730 — the destructive part, unconditional
SlotHub.invoke(innerSlot, fallbackAbort, { ShardContext ctx ->
    def slotOwner = ctx.slot()
    // revert the in-flight import: stop fetching, drop any relay downstream, discard partial data —
    // the target reverts to not owning this slot (the source still owns it, untouched)
    slotOwner.closeReplicationForRelease()
    slotOwner.flush()
    topologyServiceForAbort.updateMigration({ MigrationState state ->
        state.withShardMigration(new MigrationState.ShardMigration(importShardIndex,
                Shard.NO_MIGRATING_SLOT, state.shardMigration(importShardIndex).exportMigratingSlot(),
                state.shardMigration(importShardIndex).migratingToHost(),
                state.shardMigration(importShardIndex).migratingToPort()))
    })
    log.warn 'Manage migrate_from_abort done, slot={}, inner slot={}', toClientSlot, innerSlot
    return null
} as ShardFn)
```

### Root cause

`migrateFromAbort` decides whether a migration is still in flight purely from the
`importMigratingSlot` marker. Because of Finding 2 that marker is still set after the cutover
handed ownership to the target, so the abort path fires on a node that is now the **owner**
of the slot and flushes it.

There is no check that the cutover already happened (ownership moved to this node, the
source's export marker cleared, the slot promoted to master).

### Trigger / impact

Trigger: `MANAGE SLOT <slot> MIGRATE_FROM_ABORT` issued against a node that already owns the
migrated slot.

Observed:

```text
PROBE GET on target BEFORE abort: 'before-migrate'
PROBE MIGRATE_FROM_ABORT on target (already the owner!): 'OK'
PROBE GET on target AFTER abort: None
```

The migrated key is gone. The abort also silently clears `importMigratingSlot`, which masks
Finding 2 and makes the cluster look healthy while the slot's data has been dropped.

Impact: unrecoverable data loss on the new owner. The command is reachable by any client that
can issue `MANAGE`, and nothing in its precondition prevents it from firing after a
successful migration.

### Suggested fix direction

`migrateFromAbort` must refuse to run once the slot has been handed over. The precondition
has to look at the ownership (the shard's slot range still contains the slot / the node is the
charge node for it) and not only at the import marker.

Fixing Finding 2 (clearing the marker on the successful cutover) closes most of the window on
its own, but the ownership check is the real guard: a stale marker plus a completed cutover
must still be safe. The abort must also stay idempotent (an abort for a slot this node does
not own is a no-op).

Constraint: the abort currently runs `closeReplicationForRelease()` + `flush()` on the slot
worker; a refusal must not mutate the slot at all.

---

## Finding 4 (Bug 99.4): Both e2e harnesses broadcast `CLUSTERX SETSLOT` source-first

**Severity:** Medium
**Class:** Correctness
**Status:** `CONFIRMED (reproduced)` — AI agent 2, round 1 (see Review Feedback; the Groovy harness fails with the same ordering signature; dating: the contract and the target-first helper have existed since 2026-07-07, v1's repl-pair graveyard masked the product defect until the v2 cutover of 2026-12-01) · **stage 5:** `981fca4a` (test-only) **ACCEPTED**

### Cited files / lines

```python
# scripts/e2e/velo_cluster/velo_cluster_e2e.py:137-140
def broadcast_setslot(self, slot: int, node_id: str) -> None:
    self.version += 1
    for node in self.nodes:
        self.clusterx(node, "SETSLOT", slot, "NODE", node_id, self.version, expect_ok=True)
```

```groovy
// src/test/groovy/io/velo/repl/cluster/ClusterxBase.groovy:147-152
protected void broadcastSetSlot(int slot, String nodeId) {
    clusterVersion++
    nodes.each { node ->
        waitClusterxOk(node, 'setslot', slot.toString(), 'node', nodeId, clusterVersion.toString())
    }
}
```

Both iterate the node list in index order, so the **source** (`node-0`) receives `SETSLOT`
before the **target** (`node-1`).

The correct helper already exists but is not used by the failing migration test:

```groovy
// src/test/groovy/io/velo/repl/cluster/ClusterxBase.groovy:172-183
protected void broadcastSetSlotChargeFirst(int clientSlot, NodeHandle to, NodeHandle from) {
    clusterVersion++
    def ordered = [to] + (nodes - [to, from]) + [from]
    ordered.each { node ->
        waitClusterxOk(node, 'setslot', clientSlot.toString(), 'node', to.nodeId, clusterVersion.toString())
    }
}
```

```groovy
// src/test/groovy/io/velo/repl/cluster/ClusterMigrationFailoverManualTest.groovy:25-28
assert status(manage(nodes[1], 'slot', '0', 'migrate_from', HOST, nodes[0].port.toString(), 'force')) == 'OK'
assert status(clusterx(nodes[0], 'migrate', '0', nodes[1].nodeId)) == 'OK'
waitForInfo(nodes[0], 'migrating_state:success')
broadcastSetSlot(0, nodes[1].nodeId)      // <-- source-first
```

### Root cause

The harnesses broadcast `SETSLOT` in node-index order (source first), which contradicts the
documented contract:

```text
// doc/design/20_slot_migration_replication_model.md:159
The controller broadcasts `SETSLOT` **target first, source last**, guaranteeing a synced
replica exists before the source sheds the slot.
```

```groovy
// dyn/src/io/velo/command/ClusterxCommand.groovy:1651
// Checked BEFORE mutating ownership metadata, and the source is broadcast last, so it flushes only after OK.
```

Source-first makes the source shed and flush the slot before the target has promoted. That is
exactly the race that trips Finding 1: the source's `closeReplicationForRelease()` kills the
importer's upstream session, so the target's `SETSLOT` finds `hasUpstream() == false` and
skips the promotion.

The harnesses also omit the pre-cutover downstream resync that the durability gate requires
(`ClusterxBase.migrateSlot()` performs it at `ClusterxBase.groovy:163-167`; the failing
migration test does not use `migrateSlot()`). Without it the target's `SETSLOT` is refused:

```text
PROBE setslot velo-e2e-1@127.0.0.1:59633 attempt 0: ERROR downstream replica not caught up, retry setslot
```

### Trigger / impact

Trigger: every run of either e2e harness.

Impact: the e2e tests no longer exercise the protocol the design documents, and they fail for
a reason that is partly a harness defect and partly the product defect in Finding 1. A reader
of the current e2e output cannot tell the two apart — which is what made this round's
diagnosis non-obvious.

### Suggested fix direction

Test-only change. Both harnesses must:

1. Broadcast `SETSLOT` target-first / source-last (reuse `ClusterxBase.broadcastSetSlotChargeFirst`
   in Groovy; mirror it in the Python harness).
2. Run the pre-cutover downstream resync on the target shard's replica
   (`manage <replica> slot <slot> migrate_from <target-host> <target-port> force`) and wait for
   the replica to expose the migrated value before the cutover.
3. Retry the target's `SETSLOT` on the documented `ERR downstream replica not caught up, retry
   setslot` reply (the Groovy `waitClusterxOk` already retries; the Python harness must do the
   same).

This restores the documented protocol and makes the e2e a meaningful gate. It will still
surface Findings 2 and 3.

---

## Notes / non-findings

Checked and correct — kept so later rounds do not re-investigate:

- **The failover path is healthy.** `CLUSTERX FAILOVER FORCE` promotes the replica and the
  promoted master reads the replicated key (`RUN_MIGRATION=false` e2e passes; the failover case
  of `ClusterMigrationFailoverManualTest` passes).
- **The migration data path is healthy under the documented order.** With target-first /
  source-last plus the pre-cutover resync, `GET` on the new owner returns `'before-migrate'`
  and the target shard's replica converges to the same value
  (`PROBE replica value after cutover: 'before-migrate'`).
- **`ManageCommand.parseSlots()` maps the client slot to the inner slot correctly**
  (`ManageCommand.groovy:107-117` uses `MultiShard.asInnerSlotByToClientSlot(slot)` for the
  `migrate_from` / `migrate_from_abort` sub-commands). The commented-out
  `// def innerSlot = MultiShard.asInnerSlotByToClientSlot(toClientSlot)` at
  `ManageCommand.groovy:609` is redundant, not a bug.
- **The source's shed correctly closes both repl sides before flushing**
  (`ClusterxCommand.groovy:1624-1625` → `closeReplicationForRelease()` then `flush()`); the
  prior round's Bug 4 fix (source flush propagating to the migrated target) is still in place.
- **`OneSlot.detachUpstream()` semantics are correct** (`OneSlot.java:541-559`): it clears the
  upstream checkpoint, restores `readonly=false` / `canRead=true`, and keeps `SeqBinlog`
  continuity and the connected downstream sessions, as documented in
  `doc/design/20_slot_migration_replication_model.md:88-91`.
- **The `CLUSTERX INFO` export-side detection is correct** — the source reports
  `migrating_state:success` / `export_migrating_slot:-1` after the cutover.
- **Prior-round findings in this e2e area (Bugs 1-4 of
  `scripts/e2e/velo_cluster/cluster_migration_failover_bug_review.md`) are all `fixed` and are
  not re-reported here.** Their regressions are covered by
  `ClusterxCommandTest.test setnodes initializes local assigned inner slots` and
  `XGroupTest.test replication target slot uses redis cluster slot when cluster enabled`.
- **The `UpstreamSession` / `DownstreamRegistry` teardown itself is correct** — tearing the
  import session down on `NOT_SERVING` and un-readabling the slot is the right behaviour for a
  failed import. The defect is that the cutover then has no way to tell a completed import
  from a failed one.

## Reviewer checklist (for AI agent 2)

The e2e harness and the probe scripts used to produce the evidence are reproducible from the
repo:

- `scripts/e2e/velo_cluster/e2e_velo_cluster.sh` — the e2e driver (`KEEP_DATA=true`,
  `RUN_MIGRATION`, `RUN_FAILOVER` env switches).
- `scripts/e2e/velo_cluster/velo_cluster_e2e.py` — the Python driver.

Each finding's reproduction recipe:

- **Finding 1** — build the jar (`./gradlew jar`), start a 4-node cluster
  (`slotNumber=4`, `clusterEnabled=true`) with `node-0` master of client slots 0-4095,
  `node-1` master of 4096-8191, `node-2` master of 8192-16383, `node-3` slave of `node-1`.
  `SET` a key whose Redis client slot is 0 on `node-0`; `MANAGE SLOT 0 MIGRATE_FROM
  127.0.0.1 <node-0-port> FORCE` on `node-1`; `CLUSTERX MIGRATE 0 <node-1-id>` on `node-0`;
  poll `CLUSTERX INFO` on `node-0` until `migrating_state:success`; broadcast
  `CLUSTERX SETSLOT 0 NODE <node-1-id> <version>` to all four nodes (source first, as the
  harness does). Assert: `GET <key>` on `node-1` returns `ERR cannot read` and
  `SET <key> v` on `node-1` returns a readonly-replica error. Then re-issue
  `CLUSTERX SETSLOT 0 NODE <node-1-id> <version>` on `node-1` and assert the slot is still
  unreadable. Evidence to check: the target's server log shows
  `Repl add upstream ... not readable` → `canRead=true` → `NOT_SERVING ... Fetch cancelled` →
  `canRead=false` → `is already master, do nothing`.
- **Finding 2** — same cluster, but broadcast `SETSLOT` **target first, source last** and run
  the pre-cutover replica resync (`MANAGE SLOT 0 MIGRATE_FROM <node-1-host> <node-1-port>
  FORCE` on `node-3`) so the cutover is accepted. Assert: `GET <key>` on `node-1` returns
  `'before-migrate'`, then `CLUSTERX INFO` on `node-1` still reports
  `migrating_state:migrating` / `import_migrating_slot:0`, and
  `MANAGE SLOT 4096 MIGRATE_FROM ...` on `node-1` is rejected with
  `ERR another import migrate is in progress, slot=0`.
- **Finding 3** — continue from the Finding 2 setup (a successful migration where `node-1`
  owns the migrated slot). Assert: `GET <key>` on `node-1` is `'before-migrate'`; issue
  `MANAGE SLOT 0 MIGRATE_FROM_ABORT` on `node-1`; assert the reply is `OK` and `GET <key>` on
  `node-1` is now nil (the data was flushed).
- **Finding 4** — static: `scripts/e2e/velo_cluster/velo_cluster_e2e.py:137-140` and
  `ClusterxBase.groovy:147-152` iterate the node list in index order (source first), while
  `doc/design/20_slot_migration_replication_model.md:159` and
  `ClusterxCommand.groovy:1651` require target-first / source-last. Dynamic: the two failing
  harnesses above, plus the `ERR downstream replica not caught up, retry setslot` reply that
  the source-first order exposes when the pre-cutover resync is skipped.

## Review Feedback (AI agent 2, round 1)

**Reviewer:** AI agent 2 (GLM 5.4) · **Verified at:** HEAD `e780e690` (`src/main`, `dyn/src`, `scripts/e2e`, `src/test`, `dyn/test` untouched by the reviewer) ·
**Evidence log:** `doc/bug_reviews/logs/20261228_011428_cluster_module_review_agent2_bug_99.log` (sections `[A]`–`[O]`; the reviewer's driver source is in `[D]`)

**Method:** Every finding was reproduced at **process level** (strongest tier available) with the reviewer's own driver
`r99.py` (written from scratch — not the author's probes; it brings up its own 4-node cluster and emits an explicit
`CHECK [PASS]/[FAIL]` per claim) plus both official harnesses, and the per-node server logs were correlated by timestamp.
Static inspection (code reading + `git log -S`/`blame`) was used only to date the regression and to rule out alternative
causes. **A live Redis 7.2 differential is NOT applicable to 99.1–99.4 or to the new 99.5:** the defects are in Velo's
internal cluster protocol (`CLUSTERX SETSLOT`, `MANAGE SLOT MIGRATE_FROM*`, the v2 replication handshake), not in
Redis-compatible command semantics; the oracle is `doc/design/20_slot_migration_replication_model.md`. Tier per finding:
99.1 reproduced 4/4 + a causal control; 99.2 reproduced; 99.3 reproduced + a negative control; 99.4 reproduced (Groovy
harness + kept logs) and static; 99.5 (new) reproduced 6/8 retained attempts.

| Finding | Verdict | Evidence |
|---|---|---|
| 99.1 | `CONFIRMED (reproduced)` | Source-first order reproduced the broken new owner in **4/4** runs (Python harness, Groovy harness, S1, S1-ctrl). S1 (harness order, all four `SETSLOT` replied `OK`): `CHECK [PASS] 99.1 GET on new owner -> ERR cannot read :: 'cannot read'` · `CHECK [PASS] 99.1 SET on new owner -> readonly error :: "You can't write against a read only replica."` · `CHECK [PASS] 99.1 EXISTS on new owner -> ERR cannot read :: 'cannot read'` · `CHECK [PASS] post-shed DBSIZE node-0 == 0 (source copy flushed) :: before=1 after=0` · `CHECK [PASS] 99.1 GET on new owner AFTER re-issued SETSLOT -> still ERR cannot read :: 'cannot read'` · `(observation) GET on node-1 AFTER restart -> ERR 'cannot read'` (node-1 log at restart: `Init dyn config, data={binlogOn=true, readonly=true, canRead=false, masterUuid=...}, slot=0`). **Causal control (S1-ctrl: the *same* target `SETSLOT`, same version):** node-1 `01:00:45.744 / 46.749 / 47.753 Clusterx setslot defer: downstream replica not caught up or not subscribed` (the gate at `ClusterxCommand.groovy:1662` refuses *only* when `hasUpstream()==true`) → node-0 `01:00:48.779 One slot flush, s=0` (the shed) → node-1 `01:00:48.794 Received fatal NOT_SERVING from master (127.0.0.1:43625) for slot 0 ...: Fetch cancelled; closing session` → `01:00:48.809 Update dyn config, key=canRead, value=false, slot=0` → node-1 `01:00:48.814 Clusterx set slot 0 to node id r99-1 is my self node charge, is already master, do nothing` ← the 4th target `SETSLOT` now passes the gate and no-ops; `CHECK [PASS] C target SETSLOT now OK (hasUpstream()==false after the shed) :: 'OK'`. The Groovy harness's kept logs show the identical signature (node-0 `00:56:38.114 One slot flush, s=0` → node-1 `38.131 NOT_SERVING … Fetch cancelled` → `38.137 canRead=false` → `38.164 is already master, do nothing`). |
| 99.2 | `CONFIRMED (reproduced)` | S2 (documented order, cutover completed): `CHECK [PASS] GET on new owner == before-migrate :: 'before-migrate'` · `CHECK [PASS] 99.2 INFO on new owner: migrating_state == migrating :: {... 'migrating_state': 'migrating', 'import_migrating_slot': '0', 'export_migrating_slot': '-1'}` · `CHECK [PASS] 99.2 second MIGRATE_FROM (slot 8192) on the new owner -> ERR another import migrate is in progress, slot=0 :: 'ResponseError: another import migrate is in progress, slot=0'` (same for slot 4096) · `CHECK [PASS] 99.2 marker still set after SETNODES re-broadcast (migrating / 0)`. Workaround facts (S2b): after restarting the new owner `INFO node-1 AFTER restart: {'migrating_state': 'success', 'import_migrating_slot': '-1', ...}` and `second MIGRATE_FROM (slot 8192) after restart -> OK 'OK'` — the marker is transient, so a restart (not a `SETNODES` re-broadcast) clears it. |
| 99.3 | `CONFIRMED (reproduced)` | S2: `CHECK [PASS] pre-abort: a fresh write acked by the new owner == OK :: True` · `CHECK [PASS] pre-abort: GET key0 on owner == after-migrate :: 'after-migrate'` · `CHECK [PASS] 99.3 MIGRATE_FROM_ABORT on the OWNER replies OK (should have been refused) :: 'OK'` · `CHECK [PASS] 99.3 GET key0 on owner AFTER abort == None (data lost) :: None` · `CHECK [PASS] 99.3 GET post-migrate key on owner AFTER abort == None (data lost) :: None` · `(observation) SET on owner after abort -> OK True (slot still owned + writable, just emptied)` · `(observation) GET on old owner after abort -> ERR 'MovedError: 0 127.0.0.1:51711' (cluster still routes slot 0 to node-1)` (node-1 log `01:08:02.835 One slot flush, s=0` right after the abort). Blast radius (S6): replica `GET +1s / +6s after owner abort -> ERR 'ResponseError: cannot read'`; after the replica re-syncs from the emptied owner (`Repl commit as slave role` at `01:13:56.984`) `replica GET after re-sync from the emptied owner -> OK None`. The abort is gated by the marker alone (S2b, after the restart cleared it): `Manage migrate_from_abort, no in-flight import for slot=0, inner slot=0` → `GET` still `before-migrate`. Negative control (S3, genuinely in-flight import): `after legit abort: GET on importer -> MovedError: 8192 127.0.0.1:46243` · `GET on source == keep-me (source untouched) :: 'keep-me'` · `INFO importer == success (marker cleared)` · `after legit abort the shard can import again (slot 4096 accepted) :: 'OK'` — the designed path is correct; 99.3 is specifically the post-cutover case. |
| 99.4 | `CONFIRMED (reproduced)` | Python harness: `GET velo-e2e:slot-0:3632 → ERROR cannot read`, `EXIT=1`; failover-only `EXIT=0`. Groovy: `ClusterMigrationFailoverManualTest > manual repro: slot migration should preserve data ... FAILED` / `org.spockframework.runtime.ConditionFailedWithExceptionError at ClusterMigrationFailoverManualTest.groovy:32` / `Caused by: redis.clients.jedis.exceptions.JedisDataException` (XML: `nodes[1].jedis.get(key) == 'before-migrate'` … `ERR cannot read`) / `2 tests completed, 1 failed`; its kept logs (velo-manual-1): `00:56:37.291 canRead=true` → `00:56:38.131 NOT_SERVING … Fetch cancelled` → `00:56:38.137 canRead=false` → `00:56:38.164 is already master, do nothing`, with velo-manual-0 `00:56:38.114 One slot flush, s=0` in between — **the Groovy harness fails for the same reason as the Python one** (same broadcast order, same signature). Static: `velo_cluster_e2e.py:137-140` and `ClusterxBase.groovy:147-152` iterate the node list in index order; `ClusterMigrationFailoverManualTest.groovy:28 broadcastSetSlot(0, nodes[1].nodeId)` is the **only** remaining caller of the source-first helper (a `grep -rn` over `src/test/groovy` and `dyn/test` for the three helper names shows every other process test using `migrateSlot` / `broadcastSetSlotChargeFirst`); the gate refusal the harness order exposes without the resync was reproduced directly: `CHECK [PASS] A#0/A#1/A#2 target SETSLOT refused by gate (=> hasUpstream()==true on target) :: 'downstream replica not caught up, retry setslot'` (S1-ctrl) and ×30 in S2-first-attempt. |
| 99.5 (new) | `CONFIRMED (reproduced)` | See *Additional observations → New finding 99.5*. S5 ×3 (100 ms `INFO` poll, resync issued right after `success`): run 1 `T_success = 01:10:24.029` → resync `24.088` → node-3 `01:10:24.089 Received fatal NOT_SERVING … Slot 0 is not serving` → importer `01:10:24.966 Update dyn config, key=canRead, value=true, slot=0` → `(measurement) window source-success -> importer canRead=true: 937 ms`; run 2 `918 ms`; run 3 `-44 ms` (accepted). S7 (stall): `CHECK [PASS] 99.5 SET on the still-owner node-0 during the stall -> rejected (source flagged readonly by info()) :: "ReadOnlyError: You can't write against a read only replica."` · `(observation) SET on the importer node-1 during the stall -> ERR 'MovedError: 0 127.0.0.1:39511'` · escape `CHECK [PASS] MIGRATE CANCEL on source == OK :: 'OK'` → `SET on node-0 after cancel == OK`. |

### Additional observations

**Negative results (checked and correct — do not re-investigate):**

- The failover path is healthy: `RUN_MIGRATION=false` e2e passes (`All Velo cluster e2e checks passed`, `EXIT=0`); the Groovy failover case passes.
- The migration data path under the documented order is healthy **once the resync is accepted**: S2 `GET on new owner == before-migrate`, `SET on new owner == OK (writable)`, `replica node-3 follows the new master (GET == after-migrate)`.
- The abort's designed (in-flight) path is correct — S3 above. The abort on a non-owner node is a no-op (`MIGRATE_FROM_ABORT on old owner node-0 -> OK 'OK'`, on unrelated node-2 likewise, with no local effect).
- Prior-round Bugs 1–4 of `scripts/e2e/velo_cluster/cluster_migration_failover_bug_review.md` are **not** re-reported: Bug 1 (slot init at `SETNODES` / lazy-init `Config` / replay slot grouping), Bug 2 (harness failover wait), Bug 3 (target-shard replica catch-up after cutover), Bug 4 (source flush propagating to the target) have different root causes from 99.1–99.5; the Bug 4 fix is still in place (`ClusterxCommand.groovy:1623-1630` closes both repl sides before `flush()`).
- `NOT_SERVING "Fetch cancelled"` has exactly one producer — `DownstreamRegistry.PendingFetch.onCancelled()` (`DownstreamRegistry.java:218-228`), reached only via `cancelPendingFetch` ← `onDisconnect`/`closeAll` ← `OneSlot.closeReplicationForRelease()` / `prepareForSlaveRole()` / `cleanUp()` — so its appearance on the importer's log uniquely identifies a source-side shed (no other path in the run closes a downstream on the source).
- `OneSlot.detachUpstream()` semantics are correct as the author states (`OneSlot.java:541-559`), and it is the only code on the charge-node path that clears `readonly` / restores `canRead` (`grep` for `setReadonly(false)`/`setCanRead(true)` callers: only `detachUpstream`, `commitAsMasterRole`, `rollbackSlotOnAbort`, failover rollback).
- `RoleController.detachUpstream(...)` (`RoleController.java:673`) has no production caller (only `ClusterxCommand` calls `oneSlot.detachUpstream()` directly) — not a bug, noted for the fix agent.
- Determinism of the harness failure: 4/4 source-first runs in this review produced the broken state; the author's "3/3" stands.
- **Bootstrap artifact to not confuse with 99.5:** at `SETNODES` a replica runs `commit as slave role` for its barrier inner slot 0 as well (`node-3 … Repl commit as slave role, host=…, port=…, slot=0` at bootstrap) and the master answers `NOT_SERVING "Slot 0 is not serving"` because it does not own slot 0. Harmless; when grepping for 99.5 compare the line's timestamp with the resync (it precedes any migration).

**Refinements to the author's text (verdicts unchanged):**

- 99.1 *impact*: "an acknowledged write becomes unreachable from the cluster" is exact for a shard **without** a replica. With a configured replica, the replica obtains a readable copy through the target-shard-replica branch of `SETSLOT` (S1: node-3 `01:01:28.119 Update dyn config, key=canRead, value=true, slot=0`), because `isServingSlotForDownstream()` keys off shard ownership, not `canRead`. The new owner itself is broken regardless of replicas. Also stronger than stated: the broken flags are **persisted** — a restart of the new owner reloads `readonly=true, canRead=false` and does not repair the slot (S1).
- 99.1 *root-cause dating* (useful for the fix): the `hasUpstream()` guard entered `setslot()` in `1d037951` (2026-07-07). In v1 `hasUpstream()` was `getOnlyOneReplPairAsSlave() != null`, and the 60 s `delayNeedCloseReplPairs` graveyard kept a master-closed pair visible, which is why the source-first Groovy harness still passed on 2026-07-08 (prior-round doc). The replication-v2 cutover `a094880e` (2026-12-01) removed the graveyard and added the `onClosed → this.upstreamSession = null` callback (`OneSlot.java:502-506`), making the latent defect deterministic. The harness files have not materially changed since July (`32498989` is a version bump) — the regression is in the product, which is why 99.1 must be fixed in the product and not only by re-ordering the harness.
- 99.2 *impact*: "the shard can never import another slot again" is true without intervention; the non-destructive workaround is a restart of the owner (transient marker), the destructive one is `MIGRATE_FROM_ABORT` (99.3). A `SETNODES` re-broadcast does **not** clear it (S2).
- 99.3 *severity*: the report says `High`, the follow-up note appended to `scripts/e2e/velo_cluster/cluster_migration_failover_bug_review.md:586` says `Critical` — outside the vocabulary; keep `High (data loss)`.
- 99.4 *framing*: the "target first, source last" contract (`5cb81c6c`) and the `broadcastSetSlotChargeFirst`/`migrateSlot` helpers (`a81cf097`) both date from 2026-07-07; `ClusterMigrationFailoverManualTest` was never switched to them, so the harness has contradicted the documented contract since then — v1 merely masked the consequence.

**New finding 99.5 (reviewer): the source reports `migrating_state:success` up to ~1 s before the importer itself is caught up — a replica resync issued in that window is fatally refused, and the documented cutover stalls with the slot unwritable on both nodes**

**Severity:** Medium (availability — write outage on the migrating slot until the resync is re-issued or the migration is cancelled; no data loss. Arguably High if the controller follows the design doc's sequence literally, which is exactly the sequence that hits it.)
**Class:** Correctness (liveness / cross-node state disagreement)
**Status:** `CONFIRMED (reproduced)` — 6/8 retained attempts with a 100–500 ms `INFO` poll · **stage 5:** fix `6163fd14` **ACCEPTED** (streaming/snapshot still fatal; retry rate-bounded at 5 s but unbounded in time for a never-served slot — follow-up C2)

*Cited files / lines:*

```java
// src/main/java/io/velo/repl/v2/UpstreamSession.java:801-803 — the importer's caughtUp flag is recomputed ONLY when a FETCH_BATCH arrives
boolean nowCaughtUp = (batch.headLsn() - this.appliedLsn) <= catchUpLagBytes;
this.caughtUp = nowCaughtUp;
setSlotCanRead(nowCaughtUp);
// src/main/java/io/velo/repl/v2/UpstreamSession.java:617-619, :60 — that first FETCH is a long-poll parked on the source for DEFAULT_FETCH_WAIT_MS = 1000
private void sendFetch() { sendRequest(ReplMessageType.FETCH, new FetchPayload(appliedLsn, fetchMaxBytes, fetchWaitMs)); }
```

```java
// src/main/java/io/velo/persist/OneSlot.java isServingSlotForDownstream() — a not-yet-owned importer serves downstream only if hasCaughtUpUpstream()
if (localPersist.isInnerSlotOwnedByMySelfShard(slot)) { return true; }
return hasCaughtUpUpstream();
// src/main/java/io/velo/repl/v2/DownstreamRegistry.java:320-323 — and the HELLO is answered with a FATAL error
if (!serveSlotSupplier.getAsBoolean()) { return errorReply(ReplErrorCode.NOT_SERVING, "Slot " + oneSlot.slot() + " is not serving"); }
// src/main/java/io/velo/repl/v2/UpstreamSession.java:919-923 — fatal = CLOSED, no reconnect, so the replica never retries
case INCOMPATIBLE, NOT_SERVING -> { ...; transitionTo(State.CLOSED); }
```

```groovy
// dyn/src/io/velo/command/ClusterxCommand.groovy:674-681 — the source's success criterion is DIFFERENT (downstream ackedLsn), and it flags the source readonly
def seqBinlog = slotOwner.getSeqBinlog()
long headLsn = seqBinlog != null ? seqBinlog.headLsn() : 0L
long lag = headLsn - downstream.ackedLsn()
if (lag <= 0L) { if (!slotOwner.readonly) { slotOwner.readonly = true }; return 'success' }
```

```java
// src/main/java/io/velo/persist/OneSlot.java:1259-1265 — the UPDATE_SEQ heartbeat that can wake the parked FETCH early runs only while the source is NOT readonly
if (downstreamRegistry != null && loopCount % 100 == 0) {
    downstreamRegistry.evictStaleSessions(30_000L);
    if (!isAsSlave() && !isReadonly() && downstreamRegistry.sessionCount() > 0 && snowFlake != null) {
        var updateSeqRecord = new BinlogPayloadCodec.UpdateSeqPayload(...).toRecord();
        appendBinlogRecord(updateSeqRecord);
```

Also: `doc/design/20_slot_migration_replication_model.md:58-64` prescribes exactly the exposing sequence
("wait migrating_state:success → resync node-1's replica → clusterx setslot"), and
`src/test/groovy/io/velo/repl/cluster/ClusterxBase.groovy:158-170` (`migrateSlot()`) implements it with a 1 s `INFO` poll and a single, un-retried resync.

*Root cause:* Two different catch-up criteria that are not synchronised. The **source** declares `success` as soon as the
downstream session has acked the snapshot (`headLsn - ackedLsn <= 0`) — and at that very moment sets `readonly=true` on
itself. The **importer's** `UpstreamSession.caughtUp` is only recomputed inside `handleFetchBatch`; its first post-snapshot
`FETCH` carries no data on an idle binlog and is parked on the source for up to `DEFAULT_FETCH_WAIT_MS` (1000 ms), unless an
`UPDATE_SEQ` heartbeat (every 100 slot-task loops, only while the source is `!readonly`) wakes it. So for up to ~1 s the
source says "success" while the importer's `isServingSlotForDownstream()` is still false; `handleHello` answers a replica's
resync with a fatal `NOT_SERVING`, the replica's session goes `CLOSED` (no reconnect on `NOT_SERVING`), and nothing re-issues
the resync. The faster the controller reacts to `success` (fast `INFO` polling flips the source to readonly and suppresses the
heartbeat), the more likely the window is hit.

*Trigger / impact:* Any controller (or harness) that issues the pre-cutover replica resync immediately after
`migrating_state:success`. Observed: S2-first-attempt and S2b — `downstream replica not caught up, retry setslot` ×30 on
the target (no downstream ever connected: node-1 log has 31 `setslot defer` lines and no inbound repl connect for slot 0);
S5 runs 1–2 — refusal 1 ms after the resync, importer `canRead=true` 937/918 ms later. While stalled, the slot is
**unwritable on both nodes** (S7: `SET` on the still-owner source → `ReadOnlyError`, on the importer → `MOVED` back; reads
still work on the source) until the resync is re-issued (then the gate passes — S2/S2b/S5/S6 all completed after a
re-issued resync) or the migration is cancelled (`CLUSTERX MIGRATE <slot> CANCEL` restores writability, S7). The author's
probe3 escaped by timing (1 s `INFO` poll, then ~90 s of polling the replica before `SETSLOT`), which is why its transcript
shows the target `SETSLOT` passing at attempt 0. Risk: `ClusterMigrationStressManualTest` / `ClusterOperationProcessManualTest`
use `migrateSlot()` and may be flaky for this reason — not verified here (out of scope), recommended for the fix agent.

*Suggested fix direction (smallest first):*

1. Make the refusal non-fatal for this case: in `UpstreamSession.handleError`, treat `NOT_SERVING` received while the
   importer-side predicate is simply "not caught up yet" as a retryable condition (backoff reconnect) — or have
   `DownstreamRegistry.handleHello` answer a distinct retryable code when the slot is a migration target that is still
   importing (`hasUpstream() && !hasCaughtUpUpstream()`), reserving fatal `NOT_SERVING` for "not serving at all".
2. Agree on one criterion: set the importer's `caughtUp = true` when the final `SNAPSHOT_DATA(done=true)` has been applied
   and the following `FETCH` is issued from the snapshot's `headLsn` (no gap by construction), instead of waiting for the
   first `FETCH_BATCH`; and/or have the source's `info()` report `success` only once the downstream has acked at least one
   `FETCH_BATCH` (both sides then agree).
3. Harness side (with 99.4): the resync must be retried until the gate accepts (the Groovy `migrateSlot()` and the Python
   harness), so the e2e is deterministic regardless of (1)/(2).

### Recommended fix order (for the fix agent)

1. **99.1 (product, High) first.** It is the root defect and the one that makes the new owner unusable; fixing the
   charge-node branch to promote from the slot's actual state (and to fail loudly when neither a healthy master nor a
   completed import can be proven) makes the cutover robust to broadcast order, so it unblocks both harnesses
   independently of 99.4. Its RED is already available: the source-first e2e (Python and Groovy) plus a focused Spock
   spec that seeds `readonly=true, canRead=false, upstreamSession=null` and runs `setslot()`. Keep the "already a healthy
   master" case (idempotent re-broadcast) intact — do not simply delete the `else` branch.
2. **99.3 (product, High, data loss) second, before 99.2.** Add the ownership guard to `migrateFromAbort` (refuse when the
   shard already owns the slot / the node is its charge node), keeping the no-op idempotence for non-owners. Doing it
   *before* 99.2 matters: once 99.2 clears the marker on every successful cutover, the stale-marker path that reproduces
   99.3 no longer occurs naturally and the destructive path would stay one stale marker away from data loss (any path that
   leaves the marker set while ownership has moved). The RED is S2/S6 (abort on the owner must be refused and must not flush).
3. **99.2 (product, High) third.** Clear `importMigratingSlot` for the **target** shard only (not every shard — an
   unrelated in-flight import on another shard must survive) inside the same `apply(...)` that already clears the export
   marker in `mutateMetadata()`. RED: S2 (`INFO` on the new owner must report `success`/`-1`; a second `MIGRATE_FROM` for a
   different slot must be accepted). After this, the 99.3 guard is defence in depth.
4. **99.5 (product, Medium) fourth.** Smallest change with the largest benefit is the retryable refusal (direction 1), then
   the single-criterion alignment (direction 2). RED: S5's shape — issue the resync within 100 ms of `success` and assert
   the target's `SETSLOT` passes without re-issuing the resync (make it deterministic by polling `INFO` at 100 ms and
   retrying the resync at most once as a negative check). Also re-run `ClusterOperationProcessManualTest` /
   `ClusterMigrationStressManualTest` for 99.5 flakiness.
5. **99.4 (harnesses, Medium) last**, against the fixed product: switch both harnesses to target-first / source-last
   (Groovy: use `migrateSlot(0, nodes[0], nodes[1], [nodes[3]])` or `broadcastSetSlotChargeFirst`), keep the pre-cutover
   resync **with a retry until the gate accepts** (needed until 99.5 is fixed, harmless after), retry the target's
   `SETSLOT` on the documented `retry setslot` reply (Python), and add an explicit assertion that `CLUSTERX INFO` on the new
   owner reports `migrating_state:success` (so the harness also gates 99.2) and that `MIGRATE_FROM_ABORT` on the owner is
   refused (gates 99.3). The harness then becomes the meaningful e2e gate for 99.1, 99.2 and 99.5 instead of a test that
   fails for a reason its reader cannot attribute.

Dependency summary: 99.1 unblocks the harnesses; 99.3 must land before 99.2 (so its RED still exists naturally); 99.4
depends on 99.5 (or must carry the resync retry) and is the final gate for 99.1/99.2/99.5. Each fix: TDD, focused test,
JaCoCo on the changed lines, one commit per bug.

## Fix Log (AI agent 1, round 1 fix phase)

| Bug | Failing test evidence | Fix commit | Focused test | JaCoCo |
|---|---|---|---|---|
| 99.1 | `ClusterxCommandTest.test setslot promotes an imported slot whose upstream session is already gone` — RED: `ConditionNotSatisfiedError at ClusterxCommandTest.groovy:1335` (`!oneSlot.isReadonly()`), server log `Clusterx set slot 0 ... is already master, do nothing` | `9139c5fb` `fix: promote an imported slot whose upstream is gone at cluster setslot` | `ClusterxCommandTest` + `OneSlotTest` green; e2e green | `OneSlot` 541-590: `promoteImportedSlot` 569-571 covered, `restoreReadWriteAvailability` 578-587 covered with **both** guard branches (580, 583) |
| 99.3 | `ManageCommandTest.test migrate from abort refuses a slot this node already owns` — RED: `ConditionNotSatisfiedError at ManageCommandTest.groovy:1146` (`reply instanceof ErrorReply`); the abort returned `OK` and flushed the slot | `4923fa0a` `fix: refuse migrate from abort on a slot this node already owns` | `ManageCommandTest` + `ClusterxCommandTest` green; e2e green | `ManageCommand` 705-708 covered, **both** branches of the new guard (705); the legitimate abort path (711) covered by the added negative-control test |
| 99.2 | `ClusterxCommandTest.test setslot clears the import marker of the shard it took the slot over` — RED: `awaitTrue` timed out on `shardMigration(0).importMigratingSlot() == Shard.NO_MIGRATING_SLOT` | `7c77804c` `fix: clear the import marker of the shard that took the slot over` | `ClusterxCommandTest` + `ManageCommandTest` green; e2e green | `ClusterxCommand` 1426-1430 covered with **both** branches of the `clearImport` ternary (1428); the call sites 1548-1562 covered |
| 99.5 | `UpstreamSessionTest.test ERROR NOT_SERVING during the handshake retries the handshake instead of closing the session` — RED: the session went `CLOSED` and no reconnect timer was armed | `6163fd14` `fix: retry the replication handshake when the master is not serving yet` | `UpstreamSessionTest` + `RoleControllerTest` + `DownstreamRegistryTest` green; e2e green | `UpstreamSession` 919-933 covered with **both** branches of the new `state == HANDSHAKING` guard (920) |
| 99.2 (C1) | `ClusterxCommandTest.test setslot clears the import marker on a replica of the target shard` — RED with `isMySelfNodeChargeThisInnerSlot`, GREEN with `isMySelfShardChargeThisInnerSlot` (both directions verified) | `d687c55a` `fix: clear the import marker on the target shard's replicas too` | `ClusterxCommandTest` + `ManageCommandTest` green; e2e 2/2; the reviewer's `r99b.py` probe: P1 `success`/`-1`, P2 second migration accepted, P3 data intact, P4 bounded retries, `FAILED CHECKS: 0` | `ClusterxCommand` 1554-1559 covered; the `clearImport` ternary (1428) both branches covered |
| 99.1 (C3) | `ClusterxCommandTest.test setslot refuses a slot that is neither a healthy master nor an import in flight` — the arm had no coverage | `5c3678ff` `test: cover the setslot refusal for a slot that is not readable` | `ClusterxCommandTest` green | `ClusterxCommand` 1626-1629: the `!isCanRead()` guard now **all 4 branches covered** |
| 99.5 (C2) | `UpstreamSessionTest.test ERROR NOT_SERVING during the handshake closes the session` — RED: the slave retried a refusal the master will never lift | `0e301487` `fix: tell a retryable replication refusal from a fatal one` | `UpstreamSessionTest` + `DownstreamRegistryTest` + `ReplPayloadsTest` green; e2e 3/3; the replica's barrier session logs **1** fatal `NOT_SERVING` and **0** re-handshakes (was 14 retries / 51 s, then every 5 s) | `UpstreamSession` 915-931 fully covered (both arms); `DownstreamRegistry` 321-327 covered with **all 4** branches of the new predicate; `ReplErrorCode` 44-51 covered, **all 7** switch branches |
| 99.6 | `DownstreamRegistryTest` — the unknown-session snapshot pull and fetch now answer `RETRYABLE`; `UpstreamSessionTest.test ERROR RETRYABLE re-handshakes instead of closing the session` (the streaming case) | `bdf9445b` `fix: re-handshake instead of losing the slot when the session is unknown` | `DownstreamRegistryTest` + `UpstreamSessionTest` green; e2e 3/3; Groovy manual 2/2 | `DownstreamRegistry` 379-384 and 422-429 covered; the `RETRYABLE` arm in `UpstreamSession` 924-931 covered |
| 99.4 | n/a (test harness only) | `981fca4a` `test: cut the cluster e2e over to the target first source last order` | `scripts/e2e/velo_cluster/e2e_velo_cluster.sh` exit=0 `All Velo cluster e2e checks passed`; `ClusterMigrationFailoverManualTest` 2 tests / 0 failures | n/a (no production change) |

Also committed on the branch: `3b4ec046` `refactor: use the record accessor for the cluster setslot master node`
(the Groovy record-property refactor requested alongside this work).

### Post-fix verification

```text
KEEP_DATA=true scripts/e2e/velo_cluster/e2e_velo_cluster.sh
All Velo cluster e2e checks passed          # exit=0

VELO_CLUSTER_MANUAL=true ./gradlew :test --tests "io.velo.repl.cluster.ClusterMigrationFailoverManualTest" --rerun-tasks
ClusterMigrationFailoverManualTest > manual repro: slot migration should preserve data on the new owner and target shard replica PASSED
ClusterMigrationFailoverManualTest > manual repro: forced failover should preserve replicated data on promoted replica PASSED
2 tests completed, 0 failed

scripts/test_field_access_check.sh --include-methods
[OK] No non-accessible field/property accesses found.
```

## Re-review (AI agent 2, stage 5)

**Reviewer:** AI agent 2 (GLM 5.4) · **Verified at:** HEAD `4306d8b3` (the code under review is `9139c5fb`..`981fca4a`) ·
**Evidence log:** `doc/bug_reviews/logs/20261228_024922_cluster_module_rereview_agent2_bug_99.log` (sections `[A]`–`[Q]`; the reviewer's
probe drivers `r99b.py` / `r99c.py` are quoted in `[M]`/`[N]`)

**Method — nothing taken from the author's transcripts.** Every RED was re-derived by the reviewer in a throw-away
`git worktree` under `/tmp/opencode/velo-bug99-rereview/`: check out the fix commit, `git checkout <commit>^ -- <production file(s)>`
(only the production files), keep the new test, run the exact focused test the Fix Log names. GREEN, JaCoCo, the e2e gates and the
live probes were produced in the main tree / clean worktrees at `4306d8b3`. Live evidence uses the committed 4-node harness
(`scripts/e2e/velo_cluster`, node-3 = replica of node-1) plus two reviewer probes built on its `E2E` class: `r99b.py` (import
marker on the target shard's **replica**, second migration into the same shard) and `r99c.py` (idle-cluster retry census).
Nothing was committed and `review/cluster` was not modified; the worktrees were removed (`[P]`, `[P2]`).

**Note on the branch.** While the re-review ran, another session committed `d85bd80e refactor: split FdReadWrite into
ChunkFdReadWrite and KeyBucketFdReadWrite` on `review/cluster` (02:47:27). It touches none of the bug-99 files (`OneSlot.java`
only via an import rename at line 71) and is out of scope; **every verdict below is for `4306d8b3`.** That session rebuilt the
main-tree jar at 02:41:59, so the evidence that used it after that moment (e2e runs 4–6, the first Groovy manual run) was repeated
in a clean `4306d8b3` worktree (`[Q]`). The GREEN/JaCoCo run compiled nothing (`compileJava UP-TO-DATE`) and finished at 02:34:25,
before the foreign files existed (02:40:39), so it is clean `4306d8b3` evidence.

### Per-commit verification (the four evidences of the Stage 4 gate)

| Bug | Commit | RED re-derived | GREEN at HEAD | JaCoCo | Verdict |
|---|---|---|---|---|---|
| 99.1 | `9139c5fb` | **YES** — worktree `red991`, `OneSlot.java` + `ClusterxCommand.groovy` reverted to the parent (and `OneSlotTest.groovy` too, mechanically: it calls the removed `promoteImportedSlot()` and shares the test source set — it is not the test under check). `ClusterxCommandTest.test setslot promotes an imported slot whose upstream session is already gone` → `ConditionNotSatisfiedError at ClusterxCommandTest.groovy:1335` (`!oneSlot.isReadonly()` → `true`), server log `is already master, do nothing` — exactly the author's RED, `BUILD FAILED` (`[B]`) | **YES** — `ClusterxCommandTest` 34/34, `OneSlotTest` 47/47; live: the OLD source-first harness against the fixed product passes 2/2 with `promotes an imported slot whose upstream is gone` in the target's log (`[K]`) | **YES for every line the Fix Log claims** — `OneSlot` 569-571 covered, 578-587 covered, **both** guard branches (580 `isReadonly()`, 583 `!isCanRead()`) "All 2 branches covered"; groovy 1616 both branches covered. **Not covered:** the new refusal `throw` at `ClusterxCommand.groovy:1627` (0 hits, see C3) and the pre-existing `detachUpstream()` arm at 1615 in the unit suite (covered live in `[H]`/`[Q]`) | **ACCEPTED** — follow-up C3 (Low) |
| 99.3 | `4923fa0a` | **YES** — worktree `red993`, `ManageCommand.groovy` reverted. `ManageCommandTest.test migrate from abort refuses a slot this node already owns` → `ConditionNotSatisfiedError at ManageCommandTest.groovy:1146` (`reply instanceof ErrorReply` → `false`, got the `BulkReply` `OK`), server log `Manage migrate_from_abort done, slot=0` (the destructive path ran) — the author's RED (`[C]`) | **YES** — `ManageCommandTest` 13/13 incl. the negative control `test migrate from abort reverts an in flight import this node does not own` | **YES** — 705 `if (importShard.contains(toClientSlot))` "All 2 branches covered", 706/708 covered, the legitimate path continues at 711/712/722/723/725 (uncovered 699-700 and 713-719 are pre-existing lines) | **ACCEPTED** |
| 99.2 | `7c77804c` | **YES** — worktree `red992`, `ClusterxCommand.groovy` reverted. `ClusterxCommandTest.test setslot clears the import marker of the shard it took the slot over` → `ConditionFailedWithExceptionError at ClusterxCommandTest.groovy:1398`, `awaitTrue { ...shardMigration(0).importMigratingSlot() == Shard.NO_MIGRATING_SLOT }` → `assert cond.call()` `false` (timed out) — the author's RED (`[D]`) | **YES** — `ClusterxCommandTest` 34/34; e2e 9/9 | **YES for the claimed lines** — 1426-1430 covered, the `clearImport` ternary at 1428 "All 2 branches covered", call sites 1548-1562 covered, 1556 both branches | **CHANGES REQUESTED** — C1 (High): the fix is complete for the charge node only; the replicas of the target shard keep the marker forever and the next migration into that shard stalls |
| 99.5 | `6163fd14` | **YES** — worktree `red995`, `UpstreamSession.java` reverted. `UpstreamSessionTest.test ERROR NOT_SERVING during the handshake retries the handshake instead of closing the session` → `Condition not satisfied: s.state() == UpstreamSession.State.HANDSHAKING` → `CLOSED` at `UpstreamSessionTest.groovy:907`, server line `Received fatal NOT_SERVING ... Slot 0 is not serving; closing session` (`[E]`) | **YES** — `UpstreamSessionTest` 24/24, `RoleControllerTest` 41/41, `DownstreamRegistryTest` 13/13; e2e 9/9 | **YES** — 920 `if (state == State.HANDSHAKING)` "All 2 branches covered"; 925-927 (retry) and 929-931 (fatal) both covered; 935-936 (`INCOMPATIBLE`) covered | **ACCEPTED** — follow-up C2 (Low) |
| 99.4 | `981fca4a` (test-only) | **YES** — base worktree `e780e690` (pre-fix product + pre-fix harness): Python e2e `EXIT=1`, `velo-e2e-1: ERROR cannot read`, `BUG CANDIDATE: Unhandled e2e exception: ResponseError: cannot read`; Groovy `ClusterMigrationFailoverManualTest` `2 tests completed, 1 failed` (`nodes[1].jedis.get(key) == 'before-migrate'` → JedisDataException) (`[J]`) | **YES** — Python e2e `EXIT=0` 9/9; Groovy 2/2 in a clean `4306d8b3` worktree (`[Q]`) | n/a (no production change). Mutation instead: the NEW harness against HEAD with only `7c77804c`'s hunk reverted → `EXIT=1` with `still reports a migration in flight` + `still carries the import marker` (`[L]`) — the new assertions bite | **ACCEPTED** (test-only) — with the harness gaps listed below; C1 asks the harness to assert the replica too |

GREEN at HEAD for the six requested classes — one `:test` invocation, **172 tests, 0 failures**:
`ClusterxCommandTest` 34 · `ManageCommandTest` 13 · `OneSlotTest` 47 · `DownstreamRegistryTest` 13 · `RoleControllerTest` 41 ·
`UpstreamSessionTest` 24 (`[F]`). Gates at HEAD: `VELO_CLUSTER_MANUAL=true … ClusterMigrationFailoverManualTest --rerun-tasks`
→ 2/2 PASS (`[I]`, `[Q]`); `scripts/test_field_access_check.sh --include-methods` → `Field issues: 0`, `Method issues: 0`,
`[OK] No non-accessible field/property accesses found.` (`[I]`).

E2e determinism at HEAD (`[H]`, `[Q]`): **9/9 `EXIT=0`**, `All Velo cluster e2e checks passed`, no `BUG CANDIDATE` line in any
run; runs 1-3 on the author's 02:16 jar (verified to carry the 99.1/99.5 changes and HEAD's dyn scripts), runs 7-9 on a jar the
reviewer built in a clean `4306d8b3` worktree, runs 4-6 on the concurrently rebuilt jar. The durability gate deferred the target
`SETSLOT` in 3 of 9 runs (runs 2, 6, 8 — one `downstream replica not caught up, retry setslot` each) and the harness retry absorbed it; no run
needed a second resync. Server-log census: `promotes an imported slot whose upstream is gone` = **0** in all nine runs (target-first
takes the `hasUpstream() → detachUpstream()` arm), `retrying the handshake` on node-3 = 3-4 per run, `Fetch cancelled` = 0.

### 99.1 — `9139c5fb` — ACCEPTED (`REFINED`), follow-up C3

The symptom is fixed and the fix is proven live, not only by the unit test: with the OLD source-first harness against the fixed
product (`[K]`, 2/2 `EXIT=0`) the target's log shows the exact stage-2 scenario and the new arm —
`02:41:07.475 Received fatal NOT_SERVING ... Fetch cancelled; closing session` → `07.481 Update dyn config, key=canRead, value=false`
→ `07.506 Clusterx set slot 0 to node id velo-e2e-1 promotes an imported slot whose upstream is gone` → `07.512 key=readonly,
value=false` → `07.518 key=canRead, value=true` → `GET` on the target answers `'before-migrate'`; at base the same order answers
`ERROR cannot read` (`[J]`). The committed harness no longer exercises this arm at all (census above), so `[K]` is the only live
proof of 99.1 — kept in the log.

Adversarial checks:

- *Idempotent case intact:* `hasUpstream()==false && !isReadonly() && isCanRead()` still reaches `is already master, do nothing`
  (`ClusterxCommand.groovy:1628-1631`, covered — JaCoCo line 1629), and `promoteImportedSlot()` on a healthy slot is a no-op
  (`OneSlotTest.test promote imported slot restores read write availability`, second `when`).
- *Third branch (`!isCanRead()` and not readonly → refused), `ClusterxCommand.groovy:1624-1627`:* reachable **only** through an
  operator override — every production writer of `canRead=false` (`OneSlot.java:2766` `commitAsSlaveRole`, `:2793` `addUpstream`,
  `:2828` `prepareForSlaveRole`, `UpstreamSession.setSlotCanRead(false)` via `scheduleReconnect`/`closeInternal`) pairs it with
  `readonly=true`, and `MIGRATE CANCEL` (`ClusterxCommand.groovy:784`) / failover rollback only touch `readonly`; the sole
  unpaired writer is `MANAGE SLOT <n> SET-NOT-CAN-READ` (`ManageCommand.groovy:399`). Refusing there is sane (loud, retryable, no
  metadata commit) but it is a **new behaviour with zero coverage** (`[G]`: line 1627 `not-covered`, line 1624 `2 of 4 branches
  missed`) → C3.
- *Root cause vs symptom — `REFINED`:* the wrong precondition (`hasUpstream()` ⇒ "healthy master") is gone, which is root cause #1
  of the finding. Root cause #2 — "after the session is gone the caught-up evidence is destroyed with it; the product cannot tell a
  completed import from an incomplete one" — is **not** addressed: `closeInternal()` still does `setSlotCanRead(false)`
  (`UpstreamSession.java:533`), so a slot whose import was torn down *before* catch-up looks exactly like the seeded test state
  (`readonly=true, canRead=false, no upstream`) and `isReadonly()` is `true` from `addUpstream()` onward (`OneSlot.java:2791-2792`).
  The fix therefore promotes *any* `readonly` slot without an upstream, complete or not. In the designed flow that is correct (the
  source is readonly from `success` on, so the data is complete when it sheds) and it is the least-bad outcome for a source-first
  controller (the source already flushed; refusing would leave the data unreachable forever). But a controller that cuts over
  source-first **before** `migrating_state:success` now gets a silently promoted, possibly incomplete slot where it used to get a
  loud unreadable one. The stage-2 suggestion #1 (a durable per-slot "import reached caught-up" flag) remains open → Residual Risk.

### 99.2 — `7c77804c` — CHANGES REQUESTED (C1, High)

The fix clears `importMigratingSlot` only when **this node is the charge node**
(`ClusterxCommand.groovy:1554`: `clearMigrationFlags(builder, toShard.shardIndex(), isMySelfNodeChargeThisInnerSlot)`). But the
marker is **per shard** and **node-local**: `ManageCommand.migrateFrom()` publishes it on `snapshot.mySelf()` — the *shard*
(`ManageCommand.groovy:600`, `:620-627`) — on every node that runs the command, and the documented pre-cutover resync runs
`migrate_from` **on the target shard's replica**. The replica's own transient state therefore carries the same marker, and at
`SETSLOT` the replica is not the charge node, so `clearMigrationFlags(..., false)` carries it over (`ClusterxCommand.groovy:1559`
via `:1554`). It is never cleared.

Reproduced deterministically, twice over:

1. **The committed harness's own `dump_metadata` prints it on every run** (9/9, `[H]`/`[Q]`) while still reporting
   `All Velo cluster e2e checks passed`, because `velo_cluster_e2e.py:280-283` asserts only on `target`:

   ```text
   run 7: node-3 (replica): migrating_state:migrating  import_migrating_slot:0   |   node-1 (charge node): migrating_state:success  import_migrating_slot:-1
   ```

   (verbatim from run 1: `< velo-e2e-3@127.0.0.1:37649: 'cluster_state:ok\r\n…\r\nmigrating_state:migrating\r\nimport_migrating_slot:0\r\nexport_migrating_slot:-1\r\n'`.)

2. **Reviewer probe `r99b.py` (`[M]`)** — functional consequence, the original 99.2 wedge moved from the master to the replica
   and now blocks the cutover instead of merely lying in `INFO`:

   ```text
   CHECK [FAIL] P1 node-3 (replica of the target shard) INFO migrating_state after the cutover :: {... 'migrating_state': 'migrating', 'import_migrating_slot': '0', ...}
   CHECK [FAIL] P1 node-3 INFO import_migrating_slot after the cutover :: 0
   (observation) node-1 (charge node) INFO :: {... 'migrating_state': 'success', 'import_migrating_slot': '-1', ...}
   (observation) P3 MIGRATE_FROM_ABORT on node-3 -> :: ERR ResponseError: slot is already owned by this node, migrate_from_abort refused, slot=0
   CHECK [PASS] P2 migrate_from on the charge node node-1 for slot 8192 (marker cleared there) :: OK
   CHECK [PASS] P2 clusterx migrate 8192 on node-2 :: OK
   CHECK [FAIL] P2 pre-cutover replica resync on node-3 for slot 8192 (should be accepted) :: ERR ResponseError: another import migrate is in progress, slot=0
   CHECK [FAIL] P2 target SETSLOT 8192 on node-1 within 25 s :: ERR downstream replica not caught up, retry setslot
   ```

   A shard with a replica can import **one** slot block; the next migration into it stalls at the durability gate with the slot
   unwritable on both nodes (source readonly after `success`, importer answering `MOVED`) — the 99.5 stall shape, permanent, with
   no self-healing: the only escapes are restarting the replica (the marker is transient) or `CLUSTERX MIGRATE <slot> CANCEL`.
   Note the 4923fa0a guard does fire on the replica for the abort (`P3`, refused, data intact) — the stale marker + ownership
   combination the stage-2 order predicted.

The unit test keeps the fix honest only for the charge node: `ClusterxCommandTest.test setslot clears the import marker…` has a
single node in shard 0 (`shards[0].nodes[0]`) plus an unrelated shard 1, so the replica-in-target-shard case
(`isMySelfNodeChargeThisInnerSlot=false`, `isMySelfShardChargeThisInnerSlot=true`) is not modelled. "An unrelated in-flight
import on another shard survives" is verified by that test (shard 1 keeps `4096`) and is not affected by the correction below.

**C1 (High) — clear the import marker on the whole target shard, not only on the charge node.** Concretely:
`ClusterxCommand.groovy:1554` should pass the already-computed `isMySelfShardChargeThisInnerSlot` (`:1503-1508`) — or, tighter,
clear when `shardIdx == toShard.shardIndex() && current.importMigratingSlot() == toClientSlot` — keeping `clearMigrationFlags(builder,
shardIdx, false)` for every other shard (`:1559`). Add a unit case with a second node in the target shard (the replica) asserting its
marker is cleared while shard 1's survives; extend `velo_cluster_e2e.py:280-283` and `ClusterMigrationFailoverManualTest.groovy:34-35`
to assert the **replica** reports `migrating_state:success` / `import_migrating_slot:-1` too (the harness already prints the
contradiction on every run), and re-run the `r99b.py` P2 sequence (second migration into the same shard must complete).

### 99.3 — `4923fa0a` — ACCEPTED

Minimal (8 lines), guarded on ownership (`importShard.contains(toClientSlot)` → `Shard.multiSlotRange.contains`,
`Shard.java:182-184`), placed after the `hasInFlightImport` no-op so `importShard` is non-null. The legitimate abort path is intact:
the added negative control passes (13/13) and JaCoCo shows the `false` arm continuing at 711-725 (`[G]`). Live: the reviewer's probe
`P3` shows the guard refusing on a replica with a stale marker while the data stays readable (`[M]`).

Observation (non-blocking): the e2e abort check does **not** exercise the guard — in all nine HEAD runs the abort on the new owner
answered `OK` through the pre-existing `no in-flight import` arm (`Manage migrate_from_abort, no in-flight import for slot=0` ×1
per run on node-1, `abort-refused-owned=0`), because 7c77804c already cleared the charge node's marker; the Groovy assertion
`abortReply == 'OK' || abortReply.startsWith('ERR')` (`ClusterMigrationFailoverManualTest.groovy:47`) is therefore vacuous on the
reply and only the `GET == 'before-migrate'` check gates anything. The guard is defence in depth now, exactly as the stage-2 order
intended, and its regression gate is the unit test (`[C]` proves it bites).

### 99.5 — `6163fd14` — ACCEPTED, follow-up C2 (Low) — judgment of the semantics change

- *Is the new semantics sound?* Yes for the case it targets: a `NOT_SERVING` that answers the **hello** means "the master is not
  serving this slot yet", which for a migration target is the importing-not-caught-up window. Retry is the only way forward — the
  replica cannot resync before the target is promoted, and the target cannot be promoted before the replica resyncs (durability gate),
  so the pre-fix fatal closed the only exit. Live: 9/9 e2e, node-3 retried the handshake 3-4 times per run and was accepted as soon
  as the target served the slot (`[H]`/`[Q]` census; node-3 log in `[M]`: `20.956 retrying` → `200 ms` → `21.051 Repl commit as slave
  role`). The backoff is the existing exponential one (`UpstreamSession.java:982-984`, 200 ms → 5 s cap).
- *Is the streaming case still fatal?* Yes — unit (`UpstreamSessionTest` renamed test, STREAMING → `CLOSED`, JaCoCo 929-931 covered)
  and live: in `[K]` the importer's parked `FETCH` answered `Fetch cancelled` still closes the session
  (`02:41:07.475 Received fatal NOT_SERVING ... Fetch cancelled; closing session`). `SNAPSHOT` is fatal too (same arm).
  `INCOMPATIBLE` is unchanged. The rename of the existing test is accurate: NOT_SERVING is retryable only while `HANDSHAKING`.
- *"Retry forever against a master that will never serve the slot" — real, rate-bounded, unbounded in time.* Measured with
  `r99c.py` (`[N]`): an idle cluster (no migration) has node-3's **barrier inner-slot-0 session** — created at `SETNODES`
  (`Repl commit as slave role ... slot=0`) against a master that owns client slots 4096-8191 only and therefore never serves
  inner slot 0 — retry forever: 14 `retrying the handshake` in 51 s with gaps `0.4, 0.8, 1.6, 3.2, 5.0, 5.0, …` and backoffs
  `200/400/800/1600/3200/5000 ms`, then one attempt every 5 s; 9 retries in every 22 s idle boot (6/6 boots). Pre-fix that session
  logged one `ERROR Received fatal NOT_SERVING ... closing session` and stopped. There is no maximum attempt count
  (`currentBackoffMs` only resets on reaching `STREAMING`, `:513`). So on every replica whose master does not own inner slot 0 the
  fix adds ~2 log lines per 5 s per such session, forever, plus a TCP connect + HELLO + disconnect cycle on the master's repl port
  — ≈ 34,600 lines/day/session. This is consistent with the pre-existing semantics for an unreachable master
  (`onTransportDisconnected → scheduleReconnect`, also infinite with the same cap), and it is harmless to correctness (no snapshot,
  no flush, `canRead` stays `false`). It is broader than the stage-2 wording ("while the importer-side predicate is simply 'not
  caught up yet'"): the author retries *every* hello-refusal, including the structurally never-served barrier slot. The reviewer's
  alternative 1b — have `DownstreamRegistry.handleHello` answer a distinct retryable code when the slot is importing but not caught
  up (`hasUpstream() && !hasCaughtUpUpstream()`) and keep `NOT_SERVING` fatal for "not owned at all" — would avoid the perpetual
  churn; a bounded handshake retry count would too. **C2 (Low, operational):** bound the hello-refusal retry (distinct code or a cap)
  and add a test for the never-served case. Not blocking: the 99.5 fix is correct and deterministic, and the churn is capped at 5 s.

### 99.4 — `981fca4a` — ACCEPTED (test-only)

The pre-fix harness really failed at the pre-fix product (`[J]`: Python `EXIT=1` `cannot read`, Groovy `2 tests completed, 1
failed`), and the new harness follows `doc/design/20_slot_migration_replication_model.md:159` (target first, source last, resync,
retry on `retry setslot`) and asserts the 99.2 outcome on the charge node. Two facts the Fix Log does not state, both proven:

- The old source-first harness **passes** against the fixed product (`[K]`: Python 2/2 `EXIT=0`, Groovy 2/2) — the e2e is green
  because of the four product fixes, not because of the harness commit; 981fca4a is contract conformance plus gating. That run is
  also the live proof of 99.1 (see above).
- The new assertions bite: with only `7c77804c`'s hunk reverted the new harness fails with both 99.2 assertions (`[L]`). What the
  harness does **not** gate: the 99.1 arm (`promotes-upstream-gone=0` in 9/9 runs) and the 99.3 guard (see 99.3). The abort assertion
  accepts `OK` from the abort and only checks the data. C1 extends the 99.2 assertion to the replica.

### Additional observations

**New finding 99.6 (reviewer, stage 5): a replica's session for a slot its master DOES own can be closed for good at bootstrap by a
fatal `NOT_SERVING "Unknown session"`, leaving the replica without an upstream for that slot.**
**Severity:** Medium (nondeterministic at bootstrap under load; High impact when it hits — the replica silently stops replicating an
owned slot). **Class:** Correctness / Concurrency (protocol race). **Status:** `CONFIRMED (reproduced)` — 1 of 18 reviewer cluster boots,
with the full server-log signature (`[O]`); mechanism by inspection.

```text
02:40:14.323 node-3 Connected to upstream master ... slot=1            (HELLO sent; slot 1 IS owned by node-1)
02:40:19.315 node-3 Upstream request timed out after 5000 ms in state HANDSHAKING for slot 1   (the master was slow: two gradle builds on the host)
02:40:19.319 node-3 Scheduling upstream reconnect in 200 ms for slot 1  (same sessionId reused)
02:40:19.516 node-3 Connected to upstream master ... slot=1            (second HELLO answered → SNAPSHOT)
02:40:20.120 node-3 ERROR Received fatal NOT_SERVING from master ... for slot 1: Unknown session: -5882249038005186432; closing session
(no further upstream attach for slot 1 in the remaining 55 s; none found by inspection either)
```

*Cited files / lines:* `UpstreamSession.java:999-1010` (`armRequestTimeoutTimer` applies `fetchWaitMs + fetchTimeoutGraceMs` = 5 s to
**every** request type, HELLO included), `:962-997` (`scheduleReconnect` reuses the session id across connections),
`:530-531`/`onMessage` `:330` (the stale-frame guard keys off the same id, so it cannot filter the master's late reply),
`DownstreamRegistry.java:310-358` (`handleHello` re-registers by `sessionId`), `:531-539` (`onDisconnect(sessionId)` removes by the
same id — the first connection's late disconnect purges the second connection's registration), `:371-377`/`:415-420` (`Unknown
session` → `NOT_SERVING`), `UpstreamSession.java:928-932` (not `HANDSHAKING` → fatal). *Root cause:* session identity is the
client-chosen id, reused across reconnects, and the master does not tie the registration to the connection; a hello that takes longer
than the 5 s request timeout (master-side event-loop stall at `SETNODES`) triggers a reconnect whose stale disconnect then deletes
the fresh registration, and the resulting `Unknown session` arrives in `SNAPSHOT`, where it is fatal. Pre-existing — the fatal arm
for non-`HANDSHAKING` states is byte-identical before and after `6163fd14` — and not caused by any of the five fixes. *Trigger /
impact:* a loaded master at bootstrap; the replica's owned-slot session goes `CLOSED` (no reconnect) and nothing re-creates it
until a restart, a `migrate_from`, or a `SETSLOT` naming that slot. *Suggested fix direction:* give the handshake its own (longer)
timeout or make a late `HI` harmless; key the downstream registration by connection (or generation) so a stale disconnect cannot
purge a newer one; make `Unknown session` in `SNAPSHOT`/`STREAMING` re-handshake instead of closing. To be scheduled as its own fix
(TDD, one commit); it is **not** part of the CHANGES REQUESTED for this round.

**Hygiene (from `git show`, `[A]`):** one bug per commit and the `fix: <lowercase one line>` convention hold for all four fix commits;
`3b4ec046` is the separately requested refactor (`refactor:` prefix, 2 lines, `toMasterNode.host` → `.host()`); `4306d8b3` is docs
only. `7c77804c` mixes in three incidental, behaviour-preserving refactor lines that are not part of 99.2 (`import
io.activej.promise.Promise`, `import java.util.function.UnaryOperator` replacing the inline FQN, `Closure<Object> applyCutover` →
`Closure<Promise<Object>>`) — noted, non-blocking. Minimality: 99.3 = 8 lines, 99.5 = 17 lines, 99.1 = extract
`restoreReadWriteAvailability()` + `promoteImportedSlot()` + two arms (the refusal arm is the "fail loudly" half of the stage-2
suggestion), 99.2 minimal for the charge node but incomplete (C1). "Fix before failing test" is disproved per commit by `[B]`–`[E]`.

**Negative results (checked and correct — do not re-investigate):** `promoteImportedSlot()` keeps binlog and downstream sessions
(only `dynConfig` flags are written, `OneSlot.java:568-571`); the `hasUpstream() → detachUpstream()` arm is unchanged and taken in
9/9 target-first runs; the 99.3 guard does not break the in-flight abort (negative control 1/1, JaCoCo 711-725); an unrelated
in-flight import on another shard survives the 99.2 change (unit, shard 1 keeps `4096`); `test_field_access_check.sh
--include-methods` 0/0 at HEAD.

**Process note.** A first batch of e2e runs recorded `EXIT=` as `echo "$(date) EXIT=$?"`, which bash expands *after* the command
substitution and therefore always prints `0` (demonstrated in the log header). Those runs were repeated with `rc=$?` captured first;
the content of both batches agrees and only the re-runs' exit codes are cited.

### CHANGES REQUESTED

- **C1 — High — 99.2 is fixed on the charge node only.** `ClusterxCommand.groovy:1554` must clear the import marker for the whole
  target shard (`isMySelfShardChargeThisInnerSlot`, `:1503-1508`, or `shardIdx == toShard.shardIndex()`), because
  `ManageCommand.migrateFrom()` publishes it per *shard* on every node that runs the resync (`ManageCommand.groovy:600`, `:620-627`)
  and the replica is never the charge node. Evidence: harness `dump_metadata` 9/9 (`migrating_state:migrating`,
  `import_migrating_slot:0` on node-3), probe `r99b.py` P1 + P2 (`another import migrate is in progress, slot=0` →
  `downstream replica not caught up, retry setslot` for 25 s → the second migration into the shard cannot complete). Tests to add:
  a replica-in-target-shard unit case (marker cleared, shard 1's survives); assert the replica's `INFO` in both harnesses; re-run P2.
- **C2 — Low (operational) — 99.5 retries forever against a master that will never serve the slot.** `UpstreamSession.java:919-927`
  retries every hello-refusal; the replica's barrier inner-slot-0 session (`Repl commit as slave role ... slot=0` at `SETNODES`)
  is refused by construction and now cycles every 5 s forever (`[N]`: 14 retries / 51 s, then 5 s period, 6/6 idle boots; pre-fix one
  fatal line). Bound it (distinct retryable code from `DownstreamRegistry.handleHello` when the slot is importing but not caught up,
  or a maximum handshake-retry count) and test the never-served case.
- **C3 — Low — the new refusal arm of 99.1 has no test.** `ClusterxCommand.groovy:1624-1627` (`throw new IllegalStateException('slot
  is not readable and no import is in flight')`) is reachable only via `MANAGE SLOT <n> SET-NOT-CAN-READ`
  (`ManageCommand.groovy:399`) and is uncovered (`[G]`: 1627 not-covered, 1624 `2 of 4 branches missed`). Add a unit case seeding
  `readonly=false, canRead=false, no upstream` and asserting the `error when set slot: slot is not readable and no import is in
  flight` reply with the ownership metadata **not** committed.

Not requested but recommended: schedule 99.6 as its own fix; add a durable per-slot "import reached caught-up" flag so the 99.1 arm
can refuse a torn-down *incomplete* import (stage-2 suggestion #1); the unit suite does not cover the `hasUpstream() →
detachUpstream()` arm of the charge-node branch (live-only, 9/9 runs).

## Re-review response (AI agent 1, round 1)

The stage-5 re-review accepted 99.1, 99.3, 99.4 and 99.5 and requested one change on 99.2.
Everything it raised is addressed here; nothing is retracted.

### C1 (High) — 99.2 cleared the marker on the charge node only → FIXED

**Accepted — the reviewer was right.** The target shard's replicas publish an import marker of
their own, for the pre-cutover resync they pull from the new owner, and nothing cleared it.

- `d687c55a` `fix: clear the import marker on the target shard's replicas too` — the cutover now
  clears the marker of the target shard on **every node of that shard**
  (`ClusterxCommand.groovy:1556`, `isMySelfShardChargeThisInnerSlot` instead of
  `isMySelfNodeChargeThisInnerSlot`). An import marker on any other shard still survives.
- The unit test `ClusterxCommandTest.test setslot clears the import marker on a replica of the
  target shard` is **RED with the old flag and GREEN with the new one** (both directions verified
  by the author), and the e2e now asserts the **replica's** `CLUSTERX INFO` as well as the new
  owner's (`velo_cluster_e2e.py`, `ClusterMigrationFailoverManualTest.groovy:37-39`).
- Verified against the reviewer's own probe `r99b.py` (re-run by the author from
  `/tmp/opencode/velo-bug99-rereview/`): **P1** the replica reports `migrating_state:success` /
  `import_migrating_slot:-1`; **P2** a **second migration into the same shard** is now accepted
  (the replica resync is no longer refused with `another import migrate is in progress, slot=0`
  and the target `SETSLOT` succeeds); **P3** the abort on the replica leaves the data intact;
  **P4** the handshake retries stay bounded (4 attempts, gaps 0.2/0.4/1.2 s, 0 fatal).
  `FAILED CHECKS: 0`.

### C2 (Low) — the hello-refusal retry is unbounded in time → FIXED

**Fixed** — `0e301487` `fix: tell a retryable replication refusal from a fatal one`.

The reviewer's own direction was taken: a distinct retryable wire code from
`DownstreamRegistry.handleHello`, because the master knows *why* it is not serving.

- `ReplErrorCode.RETRYABLE((byte) 6)` is the new code: "the request may succeed if the slave
  re-handshakes".
- The master answers `RETRYABLE` when the slot is not served **because it is a migration target
  that has not caught up yet** (`oneSlot.hasUpstream() && !oneSlot.hasCaughtUpUpstream()`), and
  keeps the fatal `NOT_SERVING` for a slot it will never serve.
- The slave re-handshakes on `RETRYABLE`; `NOT_SERVING` is now fatal in **every** state, so the
  structurally never-served barrier slot dies once instead of cycling every 5 s for ever.
- Measured on the e2e server logs: the replica's barrier session now logs **1** fatal
  `NOT_SERVING` and **0** re-handshakes (the reviewer's `[N]` measurement was 14 retries / 51 s,
  then one attempt every 5 s indefinitely).
- Rolling upgrade: an older slave that receives the new code throws in `ReplErrorCode.fromCode`,
  which `UpstreamSession.handleError` already catches and turns into a reconnect — a benign
  degradation. A newer slave against an older master behaves like the pre-99.5 baseline.

### 99.6 (new, Medium) → FIXED

**Fixed** — `bdf9445b` `fix: re-handshake instead of losing the slot when the session is unknown`.

An unknown session is a registration race, not a slot the master will not serve, so the master now
answers it with `RETRYABLE`: the slave re-handshakes and the master registers it again, instead of
losing the slot for good. Covered by the two `DownstreamRegistryTest` assertions (the snapshot
pull and the fetch now answer `RETRYABLE`) and by
`UpstreamSessionTest.test ERROR RETRYABLE re-handshakes instead of closing the session` (the
streaming case).

### C3 (Low) — the untested refusal arm → FIXED

`5c3678ff` `test: cover the setslot refusal for a slot that is not readable` —
`ClusterxCommandTest.test setslot refuses a slot that is neither a healthy master nor an import in
flight` reaches the arm (`ClusterxCommand.groovy:1626-1629`) through the operator override
(`MANAGE SLOT <n> SET-NOT-CAN-READ`) and asserts the refusal and that the ownership is not
committed. JaCoCo: the `!isCanRead()` guard now has all 4 branches covered.

### 99.6 (new, Medium) → FIXED

See the 99.6 entry above: `bdf9445b`. The race itself (a late disconnect purging a newer
registration) is still there, but it is no longer fatal — the slave re-handshakes and converges.

### Post-follow-up verification

```text
focused suites   174 tests, 0 failures
                 (ClusterxCommandTest, ManageCommandTest, OneSlotTest, UpstreamSessionTest,
                  RoleControllerTest, DownstreamRegistryTest)
Python e2e       2/2 runs -> exit=0, "All Velo cluster e2e checks passed"
Groovy manual    2 tests, 0 failures
```

## Residual Risk

- **99.1 — ordering and completeness are conventions, not invariants (Medium).** The product is now tolerant of a source-first
  cutover but does not enforce `doc/design/20…:159`; the promotion decides from `isReadonly()` and cannot tell a completed import
  from one torn down before catch-up (no durable evidence survives the session, `UpstreamSession.java:533`). A controller that
  cuts over source-first before `migrating_state:success` gets a silently promoted, possibly incomplete slot (pre-fix: loud
  unreadable). Also, in the source-first order the durability gate is vacuous (`hasUpstream()==false`), so the new owner is promoted
  without a caught-up replica — inherent to an order in which the source has already flushed.
- **99.3 — the e2e abort check never reaches the guard (informational).** With 99.2 in place the abort on the new owner answers `OK`
  through the `no in-flight import` arm; the guard is defence in depth gated only by the unit test.
- **99.5 / 99.6 — the underlying races are still there, they are no longer fatal (Low).** The master still registers a downstream
  session by the slave-chosen id, so a late disconnect of an older connection can still purge a newer registration, and the
  source and the importer still use two different catch-up criteria (the source can report success up to ~1 s before the importer
  knows it caught up). Both now end in a re-handshake instead of a lost slot.
- **Harness coverage gaps (Low).** The committed e2e exercises neither the 99.1 arm nor the 99.3 guard; its abort assertion accepts
  `OK`; its 99.2 assertion covers the charge node only. The source-first order is now exercised by nothing in the repo except the
  reviewer's `[K]` run.
- **Pre-existing, not caused by the fixes: `OneSlotTest` is order-dependent (Low).** `test read compressed value from bucket value covers plain and pvm values` intermittently NPEs (`getKeyLoader().getValueXByKey(...)` returns null) in the combined focused run and passes in isolation. Measured 2026-12-28: 1/3 runs at `d687c55a` (before any of this round's C2/99.6 work and before `d85bd80e`) and 0/4 runs at HEAD — so it is a pre-existing isolation issue of that spec, not a regression of the five fixes or of the follow-ups. It mutates the global `ConfForSlot.global.confWal.shortValueSizeTrigger` without restoring it. Already recorded as a residual in bug 84 ("OneSlotTest isolation flake").
- **Not verified here:** `ClusterMigrationStressManualTest` / `ClusterOperationProcessManualTest` were not re-run for 99.5
  flakiness (the stage-2 note recommended it); no live differential applies (Velo-internal cluster protocol; the oracle is
  `doc/design/20_slot_migration_replication_model.md`); the master-side cost of the C2 churn was not measured on the master's log
  (the master does not log repl connects at `INFO`).
- **Process:** a concurrent session moved `review/cluster` to `d85bd80e` (unrelated `FdReadWrite` split) during this re-review and
  rebuilt the shared jar; all verdicts are for `4306d8b3`, and the contaminated runs were repeated in a clean worktree (`[Q]`).
  The next round should start from a branch that contains both `d85bd80e` and the C1–C3 follow-ups.

## Summary

| # | Finding | Severity | Class | Verdict | Disposition |
|---|---|---|---|---|---|
| 99.1 | Migration target left unreadable/unwritable after `CLUSTERX SETSLOT` | High | Correctness | `CONFIRMED (reproduced)` — agent 2, stage 2, 2026-12-28 (`logs/20261228_011428_cluster_module_review_agent2_bug_99.log` §E/§F); 4/4 source-first runs + causal control; refinements: flags are persisted (restart does not repair), a configured replica does obtain a readable copy, regression made deterministic by the v2 cutover `a094880e` (2026-12-01) · **stage 5 re-review ACCEPTED** (`logs/20261228_024922_cluster_module_rereview_agent2_bug_99.log` [B]/[F]/[G]/[K]): RED re-derived, 81/81 focused tests green, JaCoCo on both `restoreReadWriteAvailability` guards, live proof with the old source-first harness against the fixed product; `REFINED` — no completeness evidence survives the session teardown; follow-up C3 (untested refusal arm) | **fixed** — `9139c5fb` + `5c3678ff` (C3) |
| 99.2 | `import_migrating_slot` never cleared after a successful cutover | High | Correctness | `CONFIRMED (reproduced)` — agent 2, stage 2 (§H/§I); `migrating_state:migrating`/`import_migrating_slot:0` after cutover, second `MIGRATE_FROM` rejected, `SETNODES` re-broadcast does not clear it, a restart does · **stage 5 re-review CHANGES REQUESTED** ([D]/[L]/[M]/[H]): the RED was re-derived and the new harness assertions bite, but the fix clears the marker on the charge node only — the target shard's replica reports `migrating_state:migrating`/`import_migrating_slot:0` in 9/9 committed-harness runs, and the next migration into that shard stalls at the durability gate (`another import migrate is in progress, slot=0` on the replica resync → `downstream replica not caught up` for 25 s) | **fixed** — `7c77804c` + `d687c55a` (C1: the target shard's replicas too) |
| 99.3 | `MIGRATE_FROM_ABORT` destroys the data of a slot the node already owns | High | Correctness | `CONFIRMED (reproduced)` — agent 2, stage 2 (§H/§I/§J/§L); owner `GET → None` after abort, replica copy unreadable at once and wiped at its next re-sync; correct for a genuinely in-flight import; no-op once the marker is gone · **stage 5 re-review ACCEPTED** ([C]/[F]/[G]/[M]): RED re-derived (`ManageCommandTest.groovy:1146`, the abort returned `OK` and ran the destructive path), 13/13 green incl. the negative control, guard 705 both branches covered, live refusal on a replica with a stale marker | **fixed** — `4923fa0a` |
| 99.4 | Both e2e harnesses broadcast `CLUSTERX SETSLOT` source-first | Medium | Correctness | `CONFIRMED (reproduced)` — agent 2, stage 2 (§B, §C3); Groovy harness fails at line 32 with the same ordering signature; only `ClusterMigrationFailoverManualTest` still calls `broadcastSetSlot(...)`; contract + target-first helper date from 2026-07-07 · **stage 5 re-review ACCEPTED** ([J]/[K]/[L]/[Q]): the pre-fix harness fails at the pre-fix product (Python `EXIT=1`, Groovy 1/2 failed), the new harness follows the contract, its 99.2 assertions bite (mutation run), e2e 9/9 and Groovy 2/2 at HEAD; the old harness passes against the fixed product, so the product fixes — not the harness — turn the e2e green | **fixed** — `981fca4a` (test-only) |
| 99.5 | (new, agent 2) Source reports `success` up to ~1 s before the importer is caught up; a replica resync issued in that window is fatally refused and the documented cutover stalls with the slot unwritable on both nodes | Medium (availability) | Correctness | `CONFIRMED (reproduced)` — agent 2, stage 2 (§G/§K/§M/§N); 6/8 retained attempts, window 918–1051 ms, `SET` on the still-owner → `ReadOnlyError` during the stall · **stage 5 re-review ACCEPTED** ([E]/[F]/[G]/[H]): RED re-derived (`UpstreamSessionTest.groovy:907`, `CLOSED`), 78/78 repl tests green, guard 920 both branches + the fatal arm covered, e2e 9/9; semantics judged sound (streaming/snapshot still fatal); the hello-refusal retry is rate-bounded at 5 s but unbounded in time for the structurally never-served barrier slot (14 retries / 51 s, then every 5 s) — follow-up C2 (Low) | **fixed** — `6163fd14` + `0e301487` (C2: a retryable refusal is now distinct from a fatal one) |
| 99.6 | (new, agent 2, stage 5) A replica's session for a slot its master owns can be closed for good at bootstrap by a fatal `NOT_SERVING "Unknown session"` after a >5 s hello | Medium (High impact, load-dependent) | Correctness / Concurrency | `CONFIRMED (reproduced)` — 1/18 reviewer cluster boots under load with the full server-log signature (`logs/20261228_024922_cluster_module_rereview_agent2_bug_99.log` [O]); mechanism by inspection: session id reused across reconnects, the first connection's late `onDisconnect` purges the second connection's registration, the reply arrives in `SNAPSHOT` where it is fatal; pre-existing, not caused by the five fixes | **fixed** — `bdf9445b` (the unknown session is a registration race: the slave re-handshakes) |
