# Velo Slot-Migration Replication Model — Dual-Role `OneSlot` (Upstream / Downstream)

**Status:** Implemented in Velo Replication v2  
**Related:** [Velo Replication Design (v2)](09_replication_design.md), [Velo Replication v2 Design Spec](../../docs/plans/2026-12-01-velo-replication-v2-design.md), [Cluster Management](16_cluster_management_design.md)

---

## 1. Goal & Core Invariant

Velo's cluster slot migration is **replication-based** rather than Redis-style key-by-key migration. In Replication v2, every [`OneSlot`](../../src/main/java/io/velo/persist/OneSlot.java) natively supports holding **two orthogonal replication links simultaneously** on its owning slot-worker thread:

- **0 or 1 Upstream link** ([`UpstreamSession`](../../src/main/java/io/velo/repl/v2/UpstreamSession.java)) — fetches data from a master or a cluster migration source shard.
- **0..N Downstream links** ([`DownstreamRegistry`](../../src/main/java/io/velo/repl/v2/DownstreamRegistry.java) holding [`DownstreamSession`](../../src/main/java/io/velo/repl/v2/DownstreamSession.java)s) — serves data from this slot's [`SeqBinlog`](../../src/main/java/io/velo/repl/v2/SeqBinlog.java) to its shard's replicas.

A migration target imports a slot by **adding a temporary upstream while keeping its downstream registry and `binlogOn = true` intact**, rather than performing a full failover demotion (`prepareForSlaveRole` / `commitAsSlaveRole`) that would tear down downstream replicas and disable binlog propagation.

---

## 2. Terminology — Upstream / Downstream vs Failover Role Swap

Replication v2 uses **data-flow direction** consistently across `OneSlot`, `RoleController`, `UpstreamSession`, and `DownstreamRegistry`:

| Concept | Meaning | Implementation in v2 |
|---|---|---|
| **Upstream** | Peer this slot *fetches from* (intra-shard master or migration source) | `OneSlot.getUpstreamSession()`, `OneSlot.addUpstream(host, port)`, `OneSlot.dropUpstream()`, `RoleController.attachUpstream(slot, host, port)` / `detachUpstream(slot)` |
| **Downstream** | Peers this slot *serves* (this shard's replicas) | `OneSlot.getDownstreamRegistry()`, `DownstreamSession` (keyed by 64-bit `sessionId`), `OneSlot.hasDownstream()`, `OneSlot.downstreamAllCaughtUp()` |
| **Dual-role migration** | Fetch from migration source while keeping downstream sessions and `binlogOn = true` | `OneSlot.addUpstream` → snapshot + live relay → `OneSlot.dropUpstream` (soft-promote) |
| **Failover demotion** | Full role swap: drop all downstream sessions, disable binlog, attach upstream | `RoleController.demoteToSlave` → `OneSlot.prepareForSlaveRole()` + `OneSlot.commitAsSlaveRole(host, port)` |

---

## 3. Dual-Role Migration Data Flow (v2 Protocol)

Migration reuses the exact same `X-REPL` v2 protocol primitives (`HELLO → HI → SNAPSHOT_NEXT/SNAPSHOT_DATA → FETCH/FETCH_BATCH`) as normal replication:

```text
 controller                 node-1 (TARGET / importer)                     node-0 (SOURCE / owner)
   manage slot S
   migrate_from node-0 ───▶ ensureOneSlotInitialized(innerSlot)
                            oneSlot.addUpstream(node-0):
                              clearUpstreamCheckpoint()
                              readonly=true, canRead=false, binlogOn=true
                              KEEP downstreamRegistry
                            ── HELLO (savedReplId=0, savedLsn=0) ─────────▶|
                            ◀─ HI (FULL_SNAPSHOT, replId, baseLsn) ────────|
                            ── SNAPSHOT_NEXT (1 MiB) ─────────────────────▶|
                            ◀─ SNAPSHOT_DATA (DICTS, BUCKETS+BIG_CHUNK, ───|
                                              WAL, done=true)
                              SnapshotApplier applies with appendToBinlog=false
                              on done=true: seqBinlog.rebase(0L)
                                (forces any existing downstream to resync
                                 via ERROR(REPLID_MISMATCH) -> FULL_SNAPSHOT)
                            ── FETCH (fromLsn=baseLsn, waitMs=1000) ──────▶|
                            ◀─ FETCH_BATCH (WireBigChunkItem + records) ───|
                              live applied writes append to target SeqBinlog
                              -> immediately wake target's downstream FetchWaiters
   clusterx migrate ──────────────────────────────────────────────────────▶ set exportMigratingSlot
   wait migrating_state:success (source sees target caught up)             |
   resync node-1's replica (node-3):
     node-1 now serves (isServingSlotForDownstream() == hasCaughtUpUpstream())
     node-3 fetches SNAPSHOT + live FETCH_BATCH from node-1's SeqBinlog
   clusterx setslot ──────▶ Durability gate on node-1:
   (target first,             if shardHasReplica && hasUpstream():
    source last)                require hasDownstream() && downstreamAllCaughtUp()
                            Soft-promote on node-1:
                              oneSlot.detachUpstream()
                                -> closes UpstreamSession (sends BYE)
                                -> readonly=false, canRead=true
                                -> KEEPS SeqBinlog continuity & DownstreamSessions
   clusterx setslot ──────────────────────────────────────────────────────▶ closeReplicationForRelease()
   (on source last)                                                         oneSlot.flush()
                                                                            localPersist.releaseOneSlot(innerSlot)
```

---

## 4. Key v2 Dual-Role Mechanics

### 4.1 `OneSlot.addUpstream` vs `dropUpstream` (`RoleController.attachUpstream` / `detachUpstream`)

[`RoleController`](../../src/main/java/io/velo/repl/v2/RoleController.java) exposes per-slot `attachUpstream(short slot, String host, int port)` and `detachUpstream(short slot)` backed by [`LocalPersistSlotRoleOperations`](../../src/main/java/io/velo/repl/v2/LocalPersistSlotRoleOperations.java):

- **`OneSlot.addUpstream(host, port)`:**
  - Clears `metaChunkSegmentIndex.clearUpstreamCheckpoint()` so the import starts with a clean `FULL_SNAPSHOT` from the migration source.
  - Sets `readonly = true`, `canRead = false`, and ensures `dynConfig.setBinlogOn(true)`.
  - **Does not** close or clear `downstreamRegistry`.
  - Creates and starts a new `UpstreamSession` connected to `(host, port)`.
- **`OneSlot.dropUpstream()` / `detachUpstream()` (soft-promote at cutover):**
  - Closes the `UpstreamSession` (sending best-effort `BYE` and detaching it from `oneSlot`).
  - Sets `readonly = false` and `canRead = true`.
  - **Does not** call `seqBinlog.rebase(...)` and **does not** disconnect downstream sessions — downstream replicas already following the target's `SeqBinlog` keep streaming continuously across cutover with zero re-sync.

### 4.2 Snapshot Binlog Suppression & Post-Snapshot `seqBinlog.rebase(0L)`

Bulk snapshot items must not be echoed into the target's `SeqBinlog`, yet any downstream replica connected to the target must never observe a partial gap between pre-migration and post-snapshot state:

1. **Snapshot suppression:** [`SnapshotApplier`](../../src/main/java/io/velo/repl/v2/SnapshotApplier.java) invokes `oneSlot.putIfSeqBigger(..., ignoreReadonly = true, appendToBinlog = false)` and `oneSlot.removeIfSeqBigger(..., ignoreReadonly = true, appendToBinlog = false)` while ingesting `SNAPSHOT_DATA` batches.
2. **Post-snapshot rebase:** As soon as the final `SNAPSHOT_DATA(done = true)` batch is applied inside `UpstreamSession.handleSnapshotData(...)`, if the slot has `binlogOn == true` (or an explicit `relayBinlog`), `UpstreamSession` calls:
   ```java
   seqBinlog.rebase(0L);
   ```
   `rebase(0L)` assigns a new random `replId`, resets the target's binlog files cleanly to LSN `0`, and cancels all parked downstream `FetchWaiter`s. Any downstream replica that had previously followed an older `replId` receives `ERROR(REPLID_MISMATCH)` on its next `FETCH` (or wakes immediately from a parked `FETCH`), clears its checkpoint, and performs a clean `FULL_SNAPSHOT` from the newly populated target.

### 4.3 Inline Big-String Atomic Staging & Live `BIG_STRING_REF` Relay

In v1, out-of-band `XBigStrings` queues created missing-file races when a migration target attempted to relay big strings to downstream replicas. In v2 this hazard is eliminated by construction:

1. During both `SNAPSHOT_DATA` and `FETCH_BATCH`, the source sends 256 KiB big-string chunks inline (`BigChunkItem` / `WireBigChunkItem`) **before** the metadata commit item (`KvEntryItem` / `BIG_STRING_REF`).
2. [`BigStringStaging`](../../src/main/java/io/velo/repl/v2/BigStringStaging.java) writes chunks to `<bigStringDir>/<bucket>/<uuid>_<keyHash>.tmp` and atomically commits via `BigStringFiles.commitStagedFile(...)` on the final chunk — strictly **before** `oneSlot.putIfSeqBigger(...)` executes.
3. During `STREAMING`, `oneSlot.putIfSeqBigger(...)` (with `appendToBinlog = true` when `binlogOn == true`) writes a compact `BIG_STRING_REF` record to the target's `SeqBinlog` and wakes parked downstream `FetchWaiter`s. When `DownstreamRegistry` expands that `BIG_STRING_REF` for a downstream replica, the committed backing file is guaranteed to exist on disk.

### 4.4 Serve Predicate & Chained Readiness

[`OneSlot.isServingSlotForDownstream()`](../../src/main/java/io/velo/persist/OneSlot.java) controls whether `DownstreamRegistry` accepts downstream `HELLO` / serves `FETCH`:

```java
public boolean isServingSlotForDownstream() {
    if (isAsSlave() && (dynConfig == null || !dynConfig.isBinlogOn())) {
        return false;
    }
    var localPersist = LocalPersist.getInstance();
    if (localPersist.isInnerSlotOwnedByMySelfShard(slot)) {
        return true;
    }
    return hasCaughtUpUpstream();
}
```

- A pure replica (`isAsSlave() && !binlogOn`) never serves downstream sessions (`ERROR(NOT_SERVING)`).
- A migration target (`binlogOn == true`) refuses downstream subscriptions while still importing its snapshot/backlog (`hasCaughtUpUpstream() == false`), preventing downstream replicas from syncing an incomplete slot. Once `upstreamSession.isCaughtUp()` becomes `true`, the target serves downstream replicas cleanly.
- If a slot is no longer served mid-stream, `DownstreamRegistry` sets `serveSlot = false` in `FETCH_BATCH`, causing the remote `UpstreamSession` to close cleanly instead of spinning.

---

## 5. Command & Cutover Integration

### 5.1 `ManageCommand` (`migrate_from` & `migrate_from_abort`)

Implemented in [`ManageCommand.groovy`](../../dyn/src/io/velo/command/ManageCommand.groovy):

- **`manage slot <toClientSlot> migrate_from <host> <port> [force]`:**
  - Rejects concurrent imports of a different slot (`Shard.importMigratingSlot`).
  - Initializes the target `OneSlot` lazily via `localPersist.ensureOneSlotInitialized(innerSlot)`.
  - Calls `oneSlot.addUpstream(host, port)` to attach/replace the upstream session while preserving downstream replicas and `binlogOn = true`. With `force`, clears the checkpoint and forces a fresh full snapshot even from the same master (used to resync the target shard's replicas after import).
- **`manage slot <toClientSlot> migrate_from_abort`:**
  - Runs on the slot worker thread: calls `oneSlot.closeReplicationForRelease()`, `oneSlot.flush()`, and resets `importShard.importMigratingSlot = Shard.NO_MIGRATING_SLOT`.
  - Combined with `clusterx migrate <slot> cancel` on the source (which clears the export marker and lifts readonly), rollback leaves both sides clean. Because v2 tears down sessions immediately on `BYE`/disconnect (with no 60-second `delayNeedCloseReplPairs` graveyard), an immediate re-migration to the same target starts with a brand-new `sessionId` and never reuses stale state.

### 5.2 `ClusterxCommand` (`SETSLOT` Cutover)

Implemented in [`ClusterxCommand.groovy`](../../dyn/src/io/velo/command/ClusterxCommand.groovy):

1. **Durability gate (no post-cutover no-replica window):** When the target charge node receives `CLUSTERX SETSLOT` and its shard has configured replica nodes (`shardHasReplica`), it verifies on the slot worker:
   ```groovy
   boolean downstreamReady = shardHasReplica
           ? (oneSlot.hasDownstream() && oneSlot.downstreamAllCaughtUp())
           : true
   ```
   If `oneSlot.hasUpstream() && !downstreamReady`, `SETSLOT` returns a retryable error (`downstream replica not caught up, retry setslot`) *before* mutating cluster ownership metadata. The controller broadcasts `SETSLOT` **target first, source last**, guaranteeing a synced replica exists before the source sheds the slot.
2. **Target charge node promotion:** Calls `oneSlot.detachUpstream()` (soft-promote), preserving `SeqBinlog` continuity and connected `DownstreamSession`s.
3. **Target shard's replica node:** If its `UpstreamSession` is already connected to the new master (`toMasterNode`) and `upstream.isCaughtUp()` is `true`, it simply sets `oneSlot.canRead = true` without triggering a re-fetch. Otherwise it detaches any old upstream and runs `prepareForSlaveRole()` + `commitAsSlaveRole(toMasterNode.host, toMasterNode.port)`.
4. **Source node shedding:** Runs `oneSlot.closeReplicationForRelease()`, `oneSlot.flush()`, and `localPersist.releaseOneSlot(innerSlot)` (reclaiming resources and restoring the lazy-init invariant; inner slot `0` is exempt as the fallback barrier).

---

## 6. Verification Coverage

The dual-role migration relay and cutover behaviors are verified by:

- Unit tests in `UpstreamSessionTest`, `DownstreamRegistryTest`, `RoleControllerTest`, `ClusterxCommandTest`, and `ManageCommandTest`.
- Live 3-node E2E migration tests (`Source → Target (dual-role) → Downstream`) in `SlaveofTest` verifying snapshot suppression + post-snapshot `rebase(0L)` resync, live incremental writes, multi-MB big-string relay, `detachUpstream()` cutover continuity, and durability.
