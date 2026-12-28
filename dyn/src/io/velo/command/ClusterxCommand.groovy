package io.velo.command

import io.activej.promise.Promise

import java.io.IOException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException

import groovy.transform.CompileStatic
import io.activej.common.function.RunnableEx
import io.activej.common.function.SupplierEx
import io.velo.BaseCommand
import io.velo.ShardContext
import io.velo.ShardFn
import io.velo.SlotHub
import io.velo.ConfForGlobal
import io.velo.HostAndPort
import io.velo.persist.LocalPersist
import io.velo.persist.Wal
import io.velo.repl.cluster.MigrationState
import io.velo.repl.cluster.MultiShard
import io.velo.repl.cluster.TopologyBuilder
import io.velo.repl.cluster.Node
import io.velo.repl.cluster.NodeView
import io.velo.repl.cluster.Shard
import io.velo.repl.cluster.ShardView
import io.velo.repl.cluster.SlotRange
import io.velo.repl.cluster.TopologyService
import io.velo.repl.v2.RoleController
import io.velo.repl.v2.UpstreamSession
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.CommandResult
import io.velo.reply.ErrorReply
import io.velo.reply.IntegerReply
import io.velo.reply.MultiBulkReply
import io.velo.reply.Reply
import org.apache.commons.codec.digest.DigestUtils
import org.jetbrains.annotations.VisibleForTesting
import redis.clients.jedis.util.JedisClusterCRC16

import java.util.function.UnaryOperator

// act same as kvrocks clusterx commands
/**
 * Implements the CLUSTER family (clusterx) commands.
 */
@CompileStatic
class ClusterxCommand extends BaseCommand {

    /**
     * Creates a ClusterxCommand with no bound group (used for dispatch).
     */
    ClusterxCommand() {
        super(null, null, null)
    }

    /**
     * Creates a ClusterxCommand from the given CGroup, copying its command data and socket.
     *
     * @param cGroup the group providing the command context
     */
    ClusterxCommand(CGroup cGroup) {
        super(cGroup.cmd, cGroup.data, cGroup.socket)
    }

    @Override
    ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        ArrayList<SlotWithKeyHash> list = []

        if (data.length > 2) {
            def subCmd = new String(data[1]).toLowerCase()
            if ('countkeysinslot' == subCmd) {
                int toClientSlot
                try {
                    toClientSlot = Integer.parseInt(new String(data[2]))
                } catch (NumberFormatException ignored) {
                    return list
                }
                if (toClientSlot < 0 || toClientSlot >= MultiShard.TO_CLIENT_SLOT_NUMBER) {
                    return list
                }

                def innerSlot = MultiShard.asInnerSlotByToClientSlot(toClientSlot)
                list << new SlotWithKeyHash(innerSlot, 0, 0L, null)
                return list
            }
        }

        list << SlotWithKeyHash.TO_FIX_FIRST_SLOT
        list
    }

    @Override
    CommandResult handle() {
        if (data.length < 2) {
            return ErrorReply.FORMAT
        }

        def subCmd = new String(data[1]).toLowerCase()

        if ('addslots' == subCmd) {
            return addslots(false, false)
        }

        if ('addslotsrange' == subCmd) {
            return addslots(true, false)
        }

        if ('countkeysinslot' == subCmd) {
            return countkeysinslot()
        }

        if ('delslots' == subCmd) {
            return addslots(false, true)
        }

        if ('delslotsrange' == subCmd) {
            return addslots(true, true)
        }

        if ('failover' == subCmd) {
            return failover()
        }

        if ('flushslots' == subCmd) {
            return flushslots()
        }

        if ('getkeysinslot' == subCmd) {
            return getkeysinslot()
        }

        if ('info' == subCmd) {
            return info()
        }

        if ('keyslot' == subCmd) {
            return keyslot()
        }

        if ('migrate' == subCmd) {
            return migrate()
        }

        if ('meet' == subCmd) {
            return meet()
        }

        if ('myid' == subCmd) {
            return myid()
        }

        if ('myshardid' == subCmd) {
            return myshardid()
        }

        if ('nodes' == subCmd) {
            return nodes()
        }

        if ('replicas' == subCmd || 'slaves' == subCmd) {
            return replicas()
        }

        if ('replicate' == subCmd) {
            return replicate()
        }

        if ('reset' == subCmd) {
            return reset()
        }

        if ('saveconfig' == subCmd) {
            return saveconfig()
        }

        if ('setnodeid' == subCmd) {
            return setnodeid()
        }

        if ('setnodes' == subCmd) {
            return setnodes()
        }

        if ('setslot' == subCmd) {
            return setslot()
        }

        if ('shards' == subCmd) {
            return shards()
        }

        if ('slots' == subCmd) {
            return slots()
        }

        return ErrorReply.SYNTAX
    }

    @VisibleForTesting
    static final BulkReply OK = new BulkReply('OK'.bytes)

    /*
cluster_state:fail
cluster_slots_assigned:0
cluster_slots_ok:0
cluster_slots_pfail:0
cluster_slots_fail:0
cluster_known_nodes:1
cluster_size:0
cluster_current_epoch:0
cluster_my_epoch:0
cluster_stats_messages_sent:0
cluster_stats_messages_received:0
migrating_state:ok
     */
    @VisibleForTesting
    static final ErrorReply CLUSTER_DISABLED = new ErrorReply('This instance has cluster support disable')


    private CommandResult addslots(boolean isRange, boolean isDelete) {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (isRange) {
            if (data.length < 4 || data.length % 2 != 0) {
                return ErrorReply.FORMAT
            }
        } else {
            if (data.length < 3) {
                return ErrorReply.FORMAT
            }
        }

        TreeSet<Integer> toClientSlots = []
        if (isRange) {
            for (int i = 2; i < data.length - 1; i += 2) {
                int begin
                int end
                try {
                    begin = Integer.parseInt(new String(data[i]))
                    end = Integer.parseInt(new String(data[i + 1]))
                } catch (NumberFormatException ignored) {
                    return ErrorReply.INVALID_INTEGER
                }
                if (begin < 0 || end >= MultiShard.TO_CLIENT_SLOT_NUMBER || begin > end) {
                    return ErrorReply.INVALID_INTEGER
                }
                for (int slot = begin; slot <= end; slot++) {
                    toClientSlots << slot
                }
            }
        } else {
            for (int i = 2; i < data.length; i++) {
                int slot
                try {
                    slot = Integer.parseInt(new String(data[i]))
                } catch (NumberFormatException ignored) {
                    return ErrorReply.INVALID_INTEGER
                }
                if (slot < 0 || slot >= MultiShard.TO_CLIENT_SLOT_NUMBER) {
                    return ErrorReply.INVALID_INTEGER
                }
                toClientSlots << slot
            }
        }

        def multiShard = localPersist.multiShard
        def snapshot = multiShard.getTopologyService().current()
        def mySelfShard = snapshot.mySelf()
        if (mySelfShard == null) {
            return new ErrorReply('not in cluster')
        }
        def mySelfNode = mySelfShard.mySelfNode()
        if (!mySelfNode.isMaster()) {
            return new ErrorReply('only master can add or delete slots')
        }

        if (isDelete) {
            for (slot in toClientSlots) {
                if (!mySelfShard.contains(slot)) {
                    return new ErrorReply("slot ${slot} is not in my range, node: ${mySelfNode.nodeId()}")
                }
            }
        } else {
            for (sv in snapshot.shards()) {
                for (slot in toClientSlots) {
                    if (sv.contains(slot)) {
                        return new ErrorReply("slot ${slot} is already busy, node: ${sv.masterNode().nodeId()}")
                    }
                }
            }
        }

        // the range mutation runs on the writer thread: the operator mutates the live shard beans
        // captured from the current committed state, then the same apply persists them
        def topologyService = multiShard.getTopologyService()
        def asyncReply = new AsyncReply()
        topologyService.apply({ TopologyBuilder builder ->
            def mySelfLive = builder.shards().find { it.mySelfNode() != null }
            if (mySelfLive == null) {
                return null
            }
            if (isDelete) {
                TreeSet<Integer> addNone = []
                mySelfLive.multiSlotRange.removeOrAddSet(toClientSlots, addNone)
                log.warn 'Cluster delete slots success, slots={}, node={}', toClientSlots, mySelfNode.nodeId()
            } else {
                for (toClientSlot in toClientSlots) {
                    mySelfLive.multiSlotRange.addOneSlot(toClientSlot)
                }
                log.warn 'Cluster add slots success, slots={}, node={}', toClientSlots, mySelfNode.nodeId()
            }
            builder.setBumpMyEpochOnPersist(true)
            builder
        } as java.util.function.UnaryOperator<TopologyBuilder>).whenComplete { committed, e ->
            if (e != null) {
                log.error 'Cluster add/delete slots persist failed', e
                asyncReply.complete(new ErrorReply('error when save cluster meta: ' + e.message))
            } else if (committed == null) {
                asyncReply.complete(new ErrorReply('not in cluster'))
            } else {
                asyncReply.complete(OK)
            }
        }
        asyncReply
    }

    // need broadcast by gossip, prefer use a central controller to change all cluster nodes
    /**
     * Handles CLUSTER FAILOVER, initiating a manual failover for this node's shard.
     */
    @VisibleForTesting
    CommandResult failover() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 2 && data.length != 3) {
            return ErrorReply.FORMAT
        }

        def force = data.length == 3 && 'force'.equalsIgnoreCase(new String(data[2]))

        def multiShard = localPersist.multiShard
        def mySelfShard = multiShard.getTopologyService().current().mySelf()
        if (mySelfShard == null) {
            return new ErrorReply('not in cluster')
        }

        def myNode = mySelfShard.mySelfNode()
        if (myNode.isMaster()) {
            log.warn 'I am master, can not failover'
            return OK
        }

        // the flag mutation runs on the writer thread, persisted by the same apply; the role promotion
        // is chained after the topology mutation succeeds (today's order)
        def asyncReply = new AsyncReply()
        multiShard.getTopologyService().apply({ TopologyBuilder builder ->
            def mySelfLive = builder.shards().find { it.mySelfNode() != null }
            def mySelfNodeLive = mySelfLive.mySelfNode()
            // set follow node id for new slaves
            mySelfNodeLive.master = true
            mySelfNodeLive.followNodeId = null
            for (node in mySelfLive.nodes) {
                if (node != mySelfNodeLive) {
                    node.master = false
                    node.followNodeId = mySelfNodeLive.nodeId()
                }
            }
            builder.setBumpMyEpochOnPersist(true)
            builder
        } as java.util.function.UnaryOperator<TopologyBuilder>).whenComplete { committed, e ->
            if (e != null) {
                log.error('Failover topology mutation failed', e)
                asyncReply.complete(new ErrorReply('error when save cluster meta: ' + e.message))
                return
            }

            def roleController = RoleController.instance
            roleController.promoteToMaster(force, (er) -> {
                if (er != null) {
                    log.error('Reset as master failed', er)
                    asyncReply.complete(new ErrorReply('error when reset as master: ' + er.message))
                } else {
                    log.warn('Reset as master success')
                    asyncReply.complete(OK)
                }
            })
        }
        return asyncReply
    }

    private CommandResult flushslots() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 2) {
            return ErrorReply.FORMAT
        }

        def multiShard = localPersist.multiShard
        def mySelfShard = multiShard.getTopologyService().current().mySelf()
        if (mySelfShard == null) {
            return new ErrorReply('not in cluster')
        }

        // check if has data
        for (slotRange in mySelfShard.slotRanges()) {
            for (toClientSLot in slotRange.begin..slotRange.end) {
                def innerSlot = MultiShard.asInnerSlotByToClientSlot(toClientSLot)
                def oneSlot = localPersist.oneSlot(innerSlot)
                if (oneSlot == null) {
                    continue
                }
                // thread not safe, but is ok
                if (oneSlot.getAllKeyCount() > 0) {
                    return new ErrorReply('there are data in slot: ' + toClientSLot + ', inner slot: ' + innerSlot)
                }
            }
        }

        def allToClientSlots = new TreeSet<Integer>()
        for (slotRange in mySelfShard.slotRanges()) {
            for (toClientSLot in slotRange.begin..slotRange.end) {
                allToClientSlots << toClientSLot
            }
        }

        def asyncReply = new AsyncReply()
        multiShard.getTopologyService().apply({ TopologyBuilder builder ->
            def mySelfLive = builder.shards().find { it.mySelfNode() != null }
            TreeSet<Integer> addNone = []
            mySelfLive.multiSlotRange.removeOrAddSet(allToClientSlots, addNone)
            builder.setBumpMyEpochOnPersist(true)
            builder
        } as java.util.function.UnaryOperator<TopologyBuilder>).whenComplete { committed, e ->
            if (e != null) {
                log.error('Flush slots persist failed', e)
                asyncReply.complete(new ErrorReply('error when save cluster meta: ' + e.message))
            } else if (committed == null) {
                asyncReply.complete(new ErrorReply('not in cluster'))
            } else {
                asyncReply.complete(OK)
            }
        }
        asyncReply
    }

    /**
     * Handles CLUSTER COUNTKEYSINSLOT, returning the number of keys hashing to the given slot.
     */
    @VisibleForTesting
    Reply countkeysinslot() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 3) {
            return ErrorReply.FORMAT
        }

        int toClientSlot
        try {
            toClientSlot = Integer.parseInt(new String(data[2]))
        } catch (NumberFormatException ignored) {
            return ErrorReply.INVALID_INTEGER
        }
        if (toClientSlot < 0 || toClientSlot >= MultiShard.TO_CLIENT_SLOT_NUMBER) {
            return ErrorReply.INVALID_INTEGER
        }

        def innerSlot = MultiShard.asInnerSlotByToClientSlot(toClientSlot)
        def oneInnerSlotIncludeToClientSlotCount = (MultiShard.TO_CLIENT_SLOT_NUMBER / ConfForGlobal.slotNumber).intValue()

        def oneSlot = localPersist.oneSlot(innerSlot)
        if (oneSlot == null) {
            // slot not initialized locally (not owned, or transient pre-init) — no keys here
            return new IntegerReply(0)
        }
        def avgKeyCount = (oneSlot.allKeyCount / oneInnerSlotIncludeToClientSlotCount).intValue()

        new IntegerReply(avgKeyCount)
    }

    /**
     * Handles CLUSTER GETKEYSINSLOT, returning up to the requested count of keys in the given slot.
     */
    @VisibleForTesting
    CommandResult getkeysinslot() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 4) {
            return ErrorReply.FORMAT
        }

        int toClientSlot
        try {
            toClientSlot = Integer.parseInt(new String(data[2]))
        } catch (NumberFormatException ignored) {
            return ErrorReply.INVALID_INTEGER
        }
        if (toClientSlot < 0 || toClientSlot >= MultiShard.TO_CLIENT_SLOT_NUMBER) {
            return ErrorReply.INVALID_INTEGER
        }

        int count
        try {
            count = Integer.parseInt(new String(data[3]))
        } catch (NumberFormatException ignored) {
            return ErrorReply.INVALID_INTEGER
        }
        if (count <= 0) {
            return ErrorReply.INVALID_INTEGER
        }

        final int maxCount = 10000
        if (count > maxCount) {
            return new ErrorReply("count must be less than ${maxCount}")
        }

        def f = localPersist.indexHandlerPool.keyAnalysisHandler.filterKeys(null, count,
                key -> {
                    JedisClusterCRC16.getSlot(Wal.keyBytes(key)) == toClientSlot
                },
                valueBytesAsInt -> {
                    true
                })

        def asyncReply = new AsyncReply()

        f.whenComplete((keys, e) -> {
            if (e != null) {
                log.error('scan error={}', e.message)
                asyncReply.completeExceptionally(e)
                return
            }

            if (keys.isEmpty()) {
                asyncReply.complete(MultiBulkReply.EMPTY)
                return
            }

            def replies = new Reply[keys.size()]
            for (int i = 0; i < keys.size(); i++) {
                replies[i] = new BulkReply(keys.get(i).bytes)
            }

            asyncReply.complete(new MultiBulkReply(replies))
        })

        return asyncReply
    }

    /**
     * Handles CLUSTER INFO, returning cluster state and statistics information.
     */
    @VisibleForTesting
    CommandResult info() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        def multiShard = localPersist.multiShard
        def snapshot = multiShard.getTopologyService().current()
        def shards = snapshot.shards()
        def migration = snapshot.migration()

        TreeSet<Integer> slotSet = []
        TreeSet<String> hostWithPortSet = []
        shards.each { sv ->
            sv.slotRanges().each { sr ->
                for (i in sr.begin..sr.end) {
                    slotSet << i
                }
            }

            sv.nodes().each { nv ->
                hostWithPortSet << (nv.host() + ':' + nv.port())
            }
        }
        def isAllToClientSlotSet = slotSet.size() == MultiShard.TO_CLIENT_SLOT_NUMBER

        def isMigrateOk = shards.every { sv ->
            migration.shardMigration(sv.shardIndex()).isNoMigration()
        }
        def importMigratingSlotShardIndex = shards.find { sv ->
            migration.shardMigration(sv.shardIndex()).importMigratingSlot() >= 0
        }?.shardIndex()
        def exportMigratingSlotShardIndex = shards.find { sv ->
            migration.shardMigration(sv.shardIndex()).exportMigratingSlot() >= 0
        }?.shardIndex()

        Map<String, Object> r = [:]
        r.cluster_state = isAllToClientSlotSet ? 'ok' : 'fail'
        r.cluster_known_nodes = hostWithPortSet.size()
        r.cluster_current_epoch = snapshot.clusterCurrentEpoch()
        r.cluster_my_epoch = snapshot.clusterMyEpoch()

        def mySelfShard = snapshot.mySelf()
        if (mySelfShard != null && importMigratingSlotShardIndex == mySelfShard.shardIndex()) {
            r.migrating_state = 'migrating'
            r.import_migrating_slot = migration.shardMigration(importMigratingSlotShardIndex).importMigratingSlot()
            r.export_migrating_slot = Shard.NO_MIGRATING_SLOT

            def lines = r.collect { entry ->
                entry.key + ':' + entry.value
            }.join("\r\n") + "\r\n"

            return new BulkReply(lines.bytes)
        }

        if (mySelfShard == null || exportMigratingSlotShardIndex != mySelfShard.shardIndex()) {
            r.migrating_state = isMigrateOk ? 'success' : 'migrating'
            r.import_migrating_slot = importMigratingSlotShardIndex != null ? migration.shardMigration(importMigratingSlotShardIndex).importMigratingSlot() : Shard.NO_MIGRATING_SLOT
            r.export_migrating_slot = exportMigratingSlotShardIndex != null ? migration.shardMigration(exportMigratingSlotShardIndex).exportMigratingSlot() : Shard.NO_MIGRATING_SLOT

            def lines = r.collect { entry ->
                entry.key + ':' + entry.value
            }.join("\r\n") + "\r\n"

            return new BulkReply(lines.bytes)
        }

        // my self shard is doing export migrating slot
        // check if already done
        def asyncReply = new AsyncReply()

        // check if repl pair as master, slave is catch up
        def exportMigration = migration.shardMigration(mySelfShard.shardIndex())
        def exportMigratingSlot = exportMigration.exportMigratingSlot()
        def exportTargetHost = exportMigration.migratingToHost()
        def exportTargetPort = exportMigration.migratingToPort()
        def innerSlot = MultiShard.asInnerSlotByToClientSlot(exportMigratingSlot)
        def oneSlot = localPersist.oneSlot(innerSlot)

        if (oneSlot == null) {
            // Export marker set for a slot not initialized locally (lazy-init / released, or stale metadata).
            // migrate() now rejects exporting an unowned slot, but guard defensively so info never NPEs: the
            // migration cannot be complete without a local slot, so report it as still migrating.
            r.migrating_state = 'migrating'
            r.import_migrating_slot = Shard.NO_MIGRATING_SLOT
            r.export_migrating_slot = exportMigratingSlot
            def lines = r.collect { entry ->
                entry.key + ':' + entry.value
            }.join("\r\n") + "\r\n"
            asyncReply.complete(new BulkReply(lines.bytes))
            return asyncReply
        }

        def fallback = servicesSnapshot()
        SlotHub.invoke(oneSlot.slot(), fallback, { ShardContext ctx ->
            def slotOwner = ctx.slot()
            def registry = slotOwner.getDownstreamRegistry()
            if (registry == null) {
                return 'migrating'
            }
            def targetAddr = exportTargetHost + ':' + exportTargetPort
            def downstream = registry.sessionsSnapshot().find {
                it.announceAddr() == targetAddr
            }
            if (!downstream) {
                log.debug 'Clusterx downstream session not found, wait slave connect to master, slave host={}, slave port={}',
                        exportTargetHost, exportTargetPort
                return 'migrating'
            }

            if (downstream.isInSnapshot()) {
                return 'migrating'
            }

            def seqBinlog = slotOwner.getSeqBinlog()
            long headLsn = seqBinlog != null ? seqBinlog.headLsn() : 0L
            long lag = headLsn - downstream.ackedLsn()
            if (lag <= 0L) {
                if (!slotOwner.readonly) {
                    slotOwner.readonly = true
                }
                return 'success'
            } else if (lag <= UpstreamSession.DEFAULT_CATCH_UP_LAG_BYTES) {
                if (!slotOwner.readonly) {
                    slotOwner.readonly = true
                }
                return 'migrating'
            } else {
                return 'migrating'
            }
        } as ShardFn).whenComplete { state, e ->
            if (e) {
                asyncReply.complete(new ErrorReply('error when check downstream session: ' + e.message))
                return
            }

            r.migrating_state = state
            r.import_migrating_slot = Shard.NO_MIGRATING_SLOT
            r.export_migrating_slot = exportMigratingSlot

            def lines = r.collect { entry ->
                entry.key + ':' + entry.value
            }.join("\r\n") + "\r\n"

            asyncReply.complete(new BulkReply(lines.bytes))
        }

        asyncReply
    }

    /**
     * Handles CLUSTER KEYSLOT, returning the hash slot a given key maps to.
     */
    @VisibleForTesting
    Reply keyslot() {
        if (data.length != 3) {
            return ErrorReply.FORMAT
        }

        def keyBytes = data[2]
        def toClientSlot = JedisClusterCRC16.getSlot(keyBytes)
        new IntegerReply(toClientSlot)
    }

    // refer to segment_kvrocks_controller
    // after call 'clusterx migrate 0 toNodeId', need call 'manage slot 0 migrate_from host port force'
    // refer ManageCommand
    /**
     * Handles CLUSTER MIGRATE-related slot data migration between nodes.
     */
    @VisibleForTesting
    CommandResult migrate() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        // clusterx migrate slot toNodeId
        if (data.length != 4) {
            return ErrorReply.FORMAT
        }

        def toClientSlot = (short) Integer.parseInt(new String(data[2]))
        def toNodeId = new String(data[3])

        def multiShard = localPersist.multiShard
        def snapshot = multiShard.getTopologyService().current()
        def migration = snapshot.migration()

        def mySelfShard = snapshot.mySelf()
        if (mySelfShard == null) {
            return new ErrorReply('not in cluster')
        }
        def mySelfNode = mySelfShard.mySelfNode()
        if (!mySelfNode.isMaster()) {
            return new ErrorReply('only master can migrate slot')
        }

        // clusterx migrate slot cancel — abort an in-flight export. The source keeps ownership and data
        // untouched (it never flushed); just clear the export marker so the slot is migratable again. The
        // target reverts its partial import via `manage slot N migrate_from_abort`.
        if ('cancel'.equalsIgnoreCase(toNodeId)) {
            def myMigration = migration.shardMigration(mySelfShard.shardIndex())
            if (myMigration.exportMigratingSlot() == toClientSlot) {
                multiShard.getTopologyService().updateMigration({ state ->
                    state.withShardMigration(new MigrationState.ShardMigration(mySelfShard.shardIndex(),
                            state.shardMigration(mySelfShard.shardIndex()).importMigratingSlot(),
                            Shard.NO_MIGRATING_SLOT, null, 0))
                })
                log.warn 'Clusterx migrate cancel export migrating slot={}', toClientSlot

                // The export path sets the source slot readonly once its migrating slave caught up (see
                // info()). Cancel keeps the slot owned locally, so restore writability; otherwise the slot
                // is stuck rejecting writes with ERR readonly. readonly is persisted via the slot DynConfig,
                // so reset it on the slot thread.
                def innerSlot = MultiShard.asInnerSlotByToClientSlot(toClientSlot)
                def oneSlot = localPersist.oneSlot(innerSlot)
                if (oneSlot != null && oneSlot.readonly) {
                    def asyncReply = new AsyncReply()
                    def fallbackCancel = servicesSnapshot()
                    SlotHub.invoke(oneSlot.slot(), fallbackCancel, { ShardContext ctx ->
                        ctx.slot().readonly = false
                        return null
                    } as ShardFn).whenComplete { done, e ->
                        if (e) {
                            log.error 'Clusterx migrate cancel reset readonly failed, slot={}, inner slot={}', toClientSlot, innerSlot, e
                            asyncReply.complete(new ErrorReply('error when cancel migrate: ' + e.message))
                        } else {
                            asyncReply.complete(OK)
                        }
                    }
                    return asyncReply
                }
            }
            return OK
        }

        def shards = snapshot.shards()
        def toShard = shards.find { sv ->
            sv.nodes().find { nn ->
                nn.nodeId() == toNodeId
            } != null
        }

        if (toShard == null) {
            return new ErrorReply('node id not found: ' + toNodeId)
        }

        if (mySelfShard.shardIndex() == toShard.shardIndex()) {
            return new ErrorReply('self shard and target shard are the same')
        }

        def toShardMasterNode = toShard.masterNode()
        if (toShardMasterNode == null) {
            return new ErrorReply('to shard master node not found')
        }

        if (MultiShard.isToClientSlotSkip(toClientSlot)) {
            return OK
        }

        // Reject exporting a slot this shard does not own. Otherwise a misrouted/stale migrate would mark this
        // shard as exporting a slot it holds no data for, and the clusterx info export path would dereference a
        // null (lazy-init / released) local slot.
        if (!mySelfShard.contains(toClientSlot)) {
            return new ErrorReply('slot ' + toClientSlot + ' is not owned by this shard')
        }

        // Reject a new migrate while one is already in progress on this shard, unless it is the exact
        // same request (idempotent retry). A single exportMigratingSlot can only track one migration;
        // overwriting it would abandon the in-flight migration and corrupt its completion detection.
        // The four-field write is one atomic updateMigration on the writer thread.
        def myMigration = migration.shardMigration(mySelfShard.shardIndex())
        if (myMigration.exportMigratingSlot() != Shard.NO_MIGRATING_SLOT
                && (myMigration.exportMigratingSlot() != toClientSlot
                || myMigration.migratingToHost() != toShardMasterNode.host()
                || myMigration.migratingToPort() != toShardMasterNode.port())) {
            return new ErrorReply('another migrate is in progress, slot=' + myMigration.exportMigratingSlot())
        }

        multiShard.getTopologyService().updateMigration({ state ->
            state.withShardMigration(new MigrationState.ShardMigration(mySelfShard.shardIndex(),
                    state.shardMigration(mySelfShard.shardIndex()).importMigratingSlot(),
                    toClientSlot, toShardMasterNode.host(), toShardMasterNode.port()))
        })
        log.warn 'Clusterx set my self shard export migrating slot {} to node id {}', toClientSlot, toNodeId

        OK
    }

    /**
     * Handles CLUSTER MEET, introducing a new node into the cluster.
     */
    @VisibleForTesting
    Reply meet() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 4) {
            return ErrorReply.FORMAT
        }

        def host = new String(data[2])
        def matcher = SGroup.IPv4_PATTERN.matcher(host)
        if (!matcher.matches()) {
            return ErrorReply.SYNTAX
        }

        int port
        try {
            port = Integer.parseInt(new String(data[3]))
        } catch (NumberFormatException ignored) {
            return ErrorReply.INVALID_INTEGER
        }
        if (port < 0 || port > 65535) {
            return ErrorReply.INVALID_INTEGER
        }

        // MEET is not yet implemented; Velo uses a central controller for cluster topology,
        // so users should configure nodes via setnodes instead of gossip meet.
        new ErrorReply('CLUSTER MEET is not implemented, use clusterx setnodes instead')
    }

    /**
     * Handles CLUSTER MYID, returning this node's unique id.
     */
    @VisibleForTesting
    Reply myid() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        def multiShard = localPersist.multiShard

        def mySelfShard = multiShard.getTopologyService().current().mySelf()
        if (mySelfShard == null) {
            def node = new Node()
            def hostAndPort = ConfForGlobal.announcedHostPort()
            node.host = hostAndPort.host
            node.port = hostAndPort.port
            return new BulkReply(node.nodeId().bytes)
            // return new ErrorReply('not in cluster')
        }

        def mySelfNode = mySelfShard.mySelfNode()
        new BulkReply(mySelfNode.nodeId().bytes)
    }

    /**
     * Handles CLUSTER MYSHARDID, returning the shard id this node belongs to.
     */
    @VisibleForTesting
    Reply myshardid() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        def multiShard = localPersist.multiShard

        def mySelfShard = multiShard.getTopologyService().current().mySelf()
        if (mySelfShard == null) {
            return new ErrorReply('not in cluster')
        }

        def shardIndex = mySelfShard.shardIndex()
        def shardId = DigestUtils.sha256Hex("shard_${shardIndex}")
        new BulkReply(shardId.bytes)
    }

    /**
     * Handles CLUSTER NODES, returning the cluster topology as a textual node list.
     */
    @VisibleForTesting
    Reply nodes() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        def multiShard = localPersist.multiShard
        def shards = multiShard.getTopologyService().current().shards()

        List<String> list = []
        shards.each { sv ->
            list.addAll sv.clusterNodesSlotRangeList()
        }

        def lines = list.join("\r\n") + "\r\n"
        new BulkReply(lines.bytes)
    }

    /**
     * Handles CLUSTER REPLICAS, returning the list of replicas for a master node.
     */
    @VisibleForTesting
    Reply replicas() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 3) {
            return ErrorReply.FORMAT
        }

        def nodeId = new String(data[2])

        def multiShard = localPersist.multiShard
        def shards = multiShard.getTopologyService().current().shards()

        def shard = shards.find { sv ->
            sv.masterNode()?.nodeId() == nodeId
        }
        if (shard == null) {
            return new ErrorReply('master node id not found: ' + nodeId)
        }

        def replicaNodes = shard.nodes().findAll { !it.isMaster() }
        if (!replicaNodes) {
            return MultiBulkReply.EMPTY
        }

        def allSlotRange = shard.slotRanges().collect { it.toString() }.join(' ')

        def replies = new Reply[replicaNodes.size()]
        for (int i = 0; i < replicaNodes.size(); i++) {
            def str = replicaNodes[i].nodeInfoPrefix() + ' - ' + allSlotRange
            replies[i] = new BulkReply(str.bytes)
        }
        new MultiBulkReply(replies)
    }

    /**
     * Handles CLUSTER REPLICATE, configuring this node as a replica of the specified master.
     */
    @VisibleForTesting
    CommandResult replicate() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 3) {
            return ErrorReply.FORMAT
        }

        def nodeId = new String(data[2])

        def multiShard = localPersist.multiShard
        def snapshot = multiShard.getTopologyService().current()
        ShardView toShard = null
        NodeView toMasterNode = null
        for (sv in snapshot.shards()) {
            def masterNode = sv.masterNode()
            if (masterNode?.nodeId() == nodeId) {
                toShard = sv
                toMasterNode = masterNode
            }
        }

        if (toMasterNode == null) {
            return new ErrorReply('master node id not found: ' + nodeId)
        }

        def mySelfShard = snapshot.mySelf()
        // need meet first
        if (mySelfShard == null) {
            return new ErrorReply('not in cluster')
        }

        def mySelfNode = mySelfShard.mySelfNode()
        if (mySelfNode.nodeId() == nodeId) {
            return new ErrorReply('self node id is: ' + nodeId)
        }

        // the shard-membership mutation runs on the writer thread, persisted by the same apply; the
        // demotion is chained after it succeeds (today's order)
        def asyncReply = new AsyncReply()
        multiShard.getTopologyService().apply({ TopologyBuilder builder ->
            def mySelfLive = builder.shards().find { it.mySelfNode() != null }
            def toShardLive = builder.shards()[toShard.shardIndex()]
            def mySelfNodeLive = mySelfLive.mySelfNode()
            if (mySelfLive != toShardLive) {
                // remove from old shard
                mySelfLive.nodes.remove(mySelfNodeLive)

                // assign smallest unused non-negative slave index in destination shard
                def usedIndexes = toShardLive.nodes.findAll { !it.isMaster() }.collect { it.slaveIndex } as Set
                int nextSlaveIndex = 0
                while (usedIndexes.contains(nextSlaveIndex)) {
                    nextSlaveIndex++
                }
                mySelfNodeLive.slaveIndex = nextSlaveIndex
                toShardLive.nodes << mySelfNodeLive
            }

            mySelfNodeLive.master = false
            mySelfNodeLive.followNodeId = nodeId
            builder.setBumpMyEpochOnPersist(true)
            builder
        } as java.util.function.UnaryOperator<TopologyBuilder>).whenComplete { committed, e ->
            if (e != null) {
                log.error('Replicate topology mutation failed', e)
                asyncReply.complete(new ErrorReply('error when save cluster meta: ' + e.message))
                return
            }

            def roleController = RoleController.instance
            roleController.demoteToSlave(toMasterNode.host(), toMasterNode.port(), (er) -> {
                if (er != null) {
                    log.error('Reset as slave failed', er)
                    asyncReply.complete(new ErrorReply('error when reset as slave: ' + er.message))
                } else {
                    log.warn('Reset as slave success')
                    asyncReply.complete(OK)
                }
            })
        }
        return asyncReply
    }

    private static Throwable unwrapCompletionException(Throwable ex) {
        Throwable cause = ex
        while (cause instanceof CompletionException && cause.cause != null) {
            cause = cause.cause
        }
        return cause
    }

    /**
     * Handles CLUSTER RESET, resetting the cluster state of this node.
     */
    @VisibleForTesting
    CommandResult reset() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        def isHard = data.length == 3 && 'hard' == new String(data[2]).toLowerCase()

        def multiShard = localPersist.multiShard

        // do not be slave again
        def mySelfShard = multiShard.getTopologyService().current().mySelf()
        def mySelfNode = mySelfShard?.mySelfNode()
        if (!mySelfNode?.master) {
            multiShard.reset(isHard)

            def asyncReply = new AsyncReply()

            RoleController.instance.promoteToMaster(true, (e) -> {
                if (e != null) {
                    log.error('Clusterx reset promote to master failed', e)
                    asyncReply.complete(new ErrorReply('error when reset as master: ' + e.message))
                    return
                }

                runOnSocketReactor { ->
                    try {
                        def fallback = servicesSnapshot()
                        SlotHub.invokeAll(fallback, { ShardContext ctx ->
                            ctx.slot().flush()
                            return true
                        } as ShardFn).whenComplete((resultList, flushEx) -> {
                            if (flushEx != null) {
                                def cause = unwrapCompletionException(flushEx)
                                log.error('Clusterx reset flush slots failed', cause)
                                asyncReply.complete(new ErrorReply('error when flush slots on reset: ' + (cause.message ?: cause.class.simpleName)))
                            } else {
                                asyncReply.complete(OK)
                            }
                        })
                    } catch (Throwable ex) {
                        def cause = unwrapCompletionException(ex)
                        log.error('Clusterx reset flush slots failed', cause)
                        asyncReply.complete(new ErrorReply('error when flush slots on reset: ' + (cause.message ?: cause.class.simpleName)))
                    }
                }
            })
            return asyncReply
        } else {
            multiShard.reset(isHard)
        }

        OK
    }

    /**
     * Handles CLUSTER SAVECONFIG, persisting the current cluster nodes configuration to disk.
     */
    @VisibleForTesting
    CommandResult saveconfig() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        def multiShard = localPersist.multiShard
        def asyncReply = new AsyncReply()
        multiShard.saveMetaAsync().whenComplete { committed, e ->
            if (e != null) {
                log.error('Cluster saveconfig persist failed', e)
                asyncReply.complete(new ErrorReply('error when save cluster meta: ' + e.message))
            } else {
                asyncReply.complete(OK)
            }
        }
        asyncReply
    }

    /**
     * Handles CLUSTER SETNODEID, setting this node's unique id.
     */
    @VisibleForTesting
    CommandResult setnodeid() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 3) {
            return ErrorReply.FORMAT
        }

        def nodeIdFix = new String(data[2])
        def multiShard = localPersist.multiShard
        def topologyService = multiShard.getTopologyService()
        def hasMySelfShard = topologyService.current().mySelf() != null

        // the shard add / node-flag mutation runs on the writer thread — the old code appended to the
        // private shards list from the calling worker, racing every reader and writer
        def asyncReply = new AsyncReply()
        topologyService.apply({ TopologyBuilder builder ->
            def mySelfLive = builder.shards().find { it.mySelfNode() != null }
            if (mySelfLive == null && !hasMySelfShard) {
                def node = new Node()
                def hostAndPort = ConfForGlobal.announcedHostPort()
                node.host = hostAndPort.host
                node.port = hostAndPort.port
                node.master = true
                node.mySelf = true
                node.nodeIdFix = nodeIdFix
                builder.addShard(new Shard(nodes: [node]))
            } else {
                def mySelfNodeLive = mySelfLive.mySelfNode()
                mySelfNodeLive.nodeIdFix = nodeIdFix
            }
            log.warn 'Clusterx set node id={} for my self', nodeIdFix
            builder.setBumpMyEpochOnPersist(true)
            builder
        } as java.util.function.UnaryOperator<TopologyBuilder>).whenComplete { committed, e ->
            if (e != null) {
                log.error('Clusterx setnodeid persist failed', e)
                asyncReply.complete(new ErrorReply('error when save cluster meta: ' + e.message))
            } else if (committed == null) {
                asyncReply.complete(new ErrorReply('not in cluster'))
            } else {
                asyncReply.complete(OK)
            }
        }
        asyncReply
    }

    /**
     * Handles CLUSTER SETNODES, applying a provided cluster node view to this node.
     */
    @VisibleForTesting
    CommandResult setnodes() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 4) {
            return ErrorReply.FORMAT
        }

        // clusterx setnodes ** \n ** clusterVersion
        /*
${nodeId} ${ip} ${port} master -
${nodeId} ${ip} ${port} master - 0
${nodeId} ${ip} ${port} master - 0-8191 10000
${nodeId} ${ip} ${port} slave ${primaryNodeId}
         */
        def args = new String(data[2])
        def lines = args.readLines().collect { it.trim() }.findAll { it }
        log.info '--- setnodes ---'
        lines.each {
            log.info it
        }

        def clusterVersion = new String(data[3]) as int

        def mySelfHostAndPort = ConfForGlobal.announcedHostPort()

        ArrayList<Shard> shards = []
        lines.findAll { it.contains('master') }.each {
            def arr = it.split(' ')
            def node = new Node()
            node.nodeIdFix = arr[0]
            node.host = arr[1]
            node.port = arr[2] as int
            node.master = true
            node.mySelf = node.host == mySelfHostAndPort.host && node.port == mySelfHostAndPort.port

            def shard = new Shard()
            shard.nodes << node

            def multiSlotRange = shard.multiSlotRange
            if (arr.length > 4) {
                for (i in 4..<arr.length) {
                    def tmp = arr[i]
                    if (tmp[0] == '-') {
                        continue
                    }

                    if (tmp.contains('-')) {
                        def subArr = tmp.split('-')
                        multiSlotRange.addSingle(subArr[0] as int, subArr[1] as int)
                        continue
                    }

                    multiSlotRange.addSingle(tmp as int, tmp as int)
                }
            }

            shards << shard
        }

        lines.findAll { !it.contains('master') }.each {
            def arr = it.split(' ')
            def node = new Node()
            node.nodeIdFix = arr[0]
            node.host = arr[1]
            node.port = arr[2] as int
            node.master = false
            node.mySelf = node.host == mySelfHostAndPort.host && node.port == mySelfHostAndPort.port
            def followNodeId = arr[4]
            node.followNodeId = followNodeId

            def shard = shards.find { ss ->
                ss.nodes.find { nn ->
                    nn.nodeId() == followNodeId
                } != null
            }
            shard.nodes << node
        }

        def multiShard = localPersist.multiShard
        def publishedEpoch = multiShard.getTopologyService().current().clusterCurrentEpoch()

        // Reject a stale (strictly older) topology broadcast before any repl role change, so a
        // reordered/delayed controller broadcast cannot roll this node's topology back.
        if (clusterVersion < publishedEpoch) {
            log.warn 'clusterx setnodes ignore stale cluster version={}, current epoch={}', clusterVersion, publishedEpoch
            return OK
        }

        boolean resetMySelfAsMaster = false
        boolean resetMySelfAsSlave = false

        def mySelfShard = shards.find { ss ->
            ss.nodes.find { nn ->
                nn.mySelf
            } != null
        }
        if (!mySelfShard) {
            // delete my self node from cluster, reset as master
            resetMySelfAsMaster = true
        } else {
            try {
                ensureLocalShardSlotsInitialized(mySelfShard)
            } catch (Exception e) {
                log.error('Init local slots for setnodes failed', e)
                return new ErrorReply('error when init local slots: ' + e.message)
            }

            def mySelfNode = mySelfShard.mySelfNode()
            if (mySelfNode.master) {
                resetMySelfAsMaster = true
            } else {
                resetMySelfAsSlave = true
            }
        }

        if (resetMySelfAsMaster) {
            def asyncReply = new AsyncReply()

            def roleController = RoleController.instance
            roleController.promoteToMaster(true, (e) -> {
                if (e != null) {
                    log.error('Reset as master failed', e)
                    asyncReply.complete(new ErrorReply('error when reset as master: ' + e.message))
                } else {
                    // the topology apply runs on the writer thread; the stale-epoch re-check happens
                    // inside the operator, so two concurrent broadcasts cannot both commit
                    multiShard.getTopologyService().apply({ TopologyBuilder builder ->
                        builder.replaceShards(shards)
                        builder.setClusterCurrentEpoch(clusterVersion)
                        builder.setBumpMyEpochOnPersist(true)
                        builder
                    } as java.util.function.UnaryOperator<TopologyBuilder>).whenComplete { committed2, ex2 ->
                        if (ex2 != null) {
                            log.error('Refresh clusterx meta after reset as master failed', ex2)
                            asyncReply.complete(new ErrorReply('error when refresh clusterx meta: ' + ex2.message))
                        } else if (committed2 == null) {
                            log.warn 'clusterx setnodes ignored stale cluster version={}, current epoch={}', clusterVersion, builderEpoch(multiShard)
                            asyncReply.complete(OK)
                        } else {
                            log.warn('Reset as master success')
                            asyncReply.complete(OK)
                        }
                    }
                }
            })
            return asyncReply
        }

        if (resetMySelfAsSlave) {
            def toMasterNode = mySelfShard.master()

            def asyncReply = new AsyncReply()

            def roleController = RoleController.instance
            roleController.demoteToSlave(toMasterNode.host, toMasterNode.port, (e) -> {
                if (e != null) {
                    log.error('Reset as slave failed', e)
                    asyncReply.complete(new ErrorReply('error when reset as slave: ' + e.message))
                } else {
                    multiShard.getTopologyService().apply({ TopologyBuilder builder ->
                        builder.replaceShards(shards)
                        builder.setClusterCurrentEpoch(clusterVersion)
                        builder.setBumpMyEpochOnPersist(true)
                        builder
                    } as java.util.function.UnaryOperator<TopologyBuilder>).whenComplete { committed2, ex2 ->
                        if (ex2 != null) {
                            log.error('Refresh clusterx meta after reset as slave failed', ex2)
                            asyncReply.complete(new ErrorReply('error when refresh clusterx meta: ' + ex2.message))
                        } else if (committed2 == null) {
                            log.warn 'clusterx setnodes ignored stale cluster version={}, current epoch={}', clusterVersion, builderEpoch(multiShard)
                            asyncReply.complete(OK)
                        } else {
                            log.warn('Reset as slave success')
                            asyncReply.complete(OK)
                        }
                    }
                }
            })
            return asyncReply
        }

        OK
    }

    private static int builderEpoch(MultiShard multiShard) {
        return multiShard.getTopologyService().current().clusterCurrentEpoch()
    }

    /**
     * Clears the migration markers of one shard.
     *
     * @param builder the topology builder the markers are written to
     * @param shardIndex the shard whose markers are cleared
     * @param clearImport whether the import marker is cleared too: only the shard that took the slot
     *                     over completed the import, so an unrelated in-flight import on another
     *                     shard must survive
     */
    private static void clearMigrationFlags(TopologyBuilder builder, int shardIndex, boolean clearImport) {
        def current = builder.migration().shardMigration(shardIndex)
        builder.setShardMigration(new MigrationState.ShardMigration(shardIndex,
                clearImport ? Shard.NO_MIGRATING_SLOT : current.importMigratingSlot(),
                Shard.NO_MIGRATING_SLOT, null, 0))
    }

    private void ensureLocalShardSlotsInitialized(Shard mySelfShard) throws IOException {
        def ranges = mySelfShard.multiSlotRange.list
        if (ranges.isEmpty()) {
            return
        }

        LocalPersist.innerSlotsForClientSlotRanges(ranges).each { short innerSlot ->
            localPersist.ensureOneSlotInitialized(innerSlot)
        }
        // the re-initialisation fans out to each slot owner instead of mutating foreign slots here
        localPersist.initSlotsAgainAfterMultiShardLoadedOrChangedAsync()
    }

    /**
     * Handles CLUSTER SETSLOT, assigning or migrating a slot between nodes.
     */
    @VisibleForTesting
    CommandResult setslot() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        // clusterx setslot slot node nodeId clusterVersion
        if (data.length != 6) {
            return ErrorReply.FORMAT
        }

        def toClientSlot = (short) Integer.parseInt(new String(data[2]))
        def nodeId = new String(data[4])
        def clusterVersion = Integer.parseInt(new String(data[5]))

        def multiShard = localPersist.multiShard

        // Reject a stale (strictly older) setslot before mutating slot ranges or repl pairs, so a
        // reordered/delayed/duplicate controller broadcast cannot roll this node's ownership back. The
        // controller drives setslot to a node one at a time (serialized per node), so processed alone a stale
        // request is caught right here, before any async work. A zero version means "leave the epoch unchanged"
        // and is not treated as stale.
        def snapshot = multiShard.getTopologyService().current()
        if (clusterVersion != 0 && clusterVersion < snapshot.clusterCurrentEpoch()) {
            log.warn 'clusterx setslot ignore stale cluster version={}, current epoch={}', clusterVersion, snapshot.clusterCurrentEpoch()
            return OK
        }

        def shards = snapshot.shards()
        def toShard = shards.find { sv ->
            sv.nodes().find { nn ->
                nn.nodeId() == nodeId
            }
        }

        if (toShard == null) {
            return new ErrorReply('node id not found: ' + nodeId)
        }

        if (MultiShard.isToClientSlotSkip(toClientSlot)) {
            // already set batch when margin
            return OK
        }

        // set batch
        def innerSlot = MultiShard.asInnerSlotByToClientSlot(toClientSlot)
        int toClientSlotEnd = toClientSlot + (MultiShard.TO_CLIENT_SLOT_NUMBER / ConfForGlobal.slotNumber).intValue()
        TreeSet<Integer> addSet = []
        TreeSet<Integer> removeNone = []
        for (int i = toClientSlot; i < toClientSlotEnd; i++) {
            addSet << i
        }

        // check local role before mutating metadata
        boolean isMySelfNodeChargeThisInnerSlot = false
        boolean isMySelfShardChargeThisInnerSlot = false
        def mySelfShard = snapshot.mySelf()
        if (mySelfShard != null) {
            def mySelfNode = mySelfShard.mySelfNode()
            isMySelfNodeChargeThisInnerSlot = mySelfNode.nodeId() == nodeId
            isMySelfShardChargeThisInnerSlot = mySelfShard.shardIndex() == toShard.shardIndex()
        }
        def toMasterNode = toShard.masterNode()

        // initialize the local slot BEFORE persisting ownership when this node is in the target shard,
        // so a failed init does not leave cluster metadata advertising a slot this node cannot serve.
        // nodes outside the target shard only flush an existing local copy, if any.
        def oneSlot = isMySelfShardChargeThisInnerSlot
                ? localPersist.ensureOneSlotInitialized(innerSlot as short)
                : localPersist.oneSlot(innerSlot)

        def asyncReply = new AsyncReply()

        // Hoisted out of applyCutover: servicesSnapshot() reads and writes this BaseCommand's non-volatile
        // servicesSnapshotCache, and applyCutover is invoked from inside the durability gate's ShardFn below
        // (i.e. on the target slot worker thread). Evaluating it here keeps the read on the origin thread,
        // exactly as every other migrated hand-off site does.
        def fallbackCutover = servicesSnapshot()

        // Hoisted for the same reason: `localPersist` is a protected final INSTANCE field of BaseCommand, so
        // reading it inside the cutover ShardFn dereferences this command on the target slot worker thread.
        // The value is a process-wide singleton and the field is final, so hoisting the read onto the origin
        // thread is behaviour-preserving and keeps the R1 capture check clean.
        def localPersistForRelease = localPersist

        // Commits the ownership/topology change: move the slot to the target shard, clear migration markers, and
        // bump the epoch. Done ONLY after the local cutover succeeds (below), so a failed cutover never leaves
        // metadata advertising a slot this node cannot serve (routing must not run ahead of local state).
        // Returns the reply to send: OK on success (or when a newer setslot already won), an ErrorReply if
        // persisting the metadata fails — so callers surface a clean error instead of letting the checked
        // IOException escape the async callback.
        // Commits through the writer: the stale re-check reads the operator's canonical epoch, so two
        // concurrent setslots cannot both pass it, and the range/flag mutation is serialized with every
        // other topology mutation. Returns a future of the reply to send.
        Closure<CompletableFuture<Reply>> mutateMetadata = {
            def commitFuture = new CompletableFuture<Reply>()
            multiShard.getTopologyService().apply({ TopologyBuilder builder ->
                if (clusterVersion != 0 && clusterVersion < builder.clusterCurrentEpoch()) {
                    log.warn 'clusterx setslot ignore stale cluster version={} at commit, current epoch={}', clusterVersion, builder.clusterCurrentEpoch()
                    commitFuture.complete(OK)
                    return null
                }
                def toShardLive = builder.shards()[toShard.shardIndex()]
                // add
                toShardLive.multiSlotRange.removeOrAddSet(removeNone, addSet)
                // the target shard completed the import: the charge node promoted the slot and its
                // replicas re-synced it, so the import marker of that shard is done on every node of
                // the shard - the replicas publish one too, for the pre-cutover resync
                clearMigrationFlags(builder, toShard.shardIndex(), isMySelfShardChargeThisInnerSlot)
                builder.shards().eachWithIndex { ss, shardIdx ->
                    if (shardIdx != toShard.shardIndex()) {
                        // remove
                        ss.multiSlotRange.removeOrAddSet(addSet, removeNone)
                        clearMigrationFlags(builder, shardIdx, false)
                    }
                }
                builder.setClusterCurrentEpoch(clusterVersion)
                builder.setBumpMyEpochOnPersist(true)
                builder
            } as UnaryOperator<TopologyBuilder>).whenComplete { committed, e ->
                if (e != null) {
                    // persisting metadata failed after the local cutover already succeeded — return a clean error and
                    // let the controller retry setslot, rather than throwing out of the async completion callback
                    log.error 'clusterx setslot failed to persist cluster metadata, slot={}, inner slot={}', toClientSlot, innerSlot, e
                    commitFuture.complete(new ErrorReply('error when set slot: ' + e.message))
                } else {
                    // committed, or a newer setslot already won and the operator published nothing — reply OK
                    commitFuture.complete(OK)
                }
            }
            commitFuture
        }

        // Performs the local cutover first, then commits the metadata only on success. Split into a closure so
        // the durability gate below can defer it (leaving no half-applied state) until the replica has caught up.
        Closure<Promise<Object>> applyCutover = {
            if (oneSlot == null) {
                // not owned locally and not initialized — no local state to cut over, just apply the topology
                mutateMetadata().whenComplete { reply, e ->
                    asyncReply.complete(e != null ? new ErrorReply('error when set slot: ' + e.message) : reply)
                }
                return
            }

            SlotHub.invoke(oneSlot.slot(), fallbackCutover, { ShardContext ctx ->
                def slotOwner = ctx.slot()
                // Defense-in-depth re-check on the slot's own thread, immediately before the destructive local
                // cutover (dropUpstream/resetAsSlave/flush/releaseOneSlot). The primary guarantee is controller
                // per-node setslot serialization, so no concurrent setslot advances the epoch during this one's
                // async window; this only bites if that invariant is violated (manual/duplicate/out-of-order or a
                // second controller). Then a superseded request would otherwise tear down or promote local
                // replication state and only be discarded at commit. Skip the cutover entirely — the no-error
                // completion still runs mutateMetadata, whose matching guard drops the ownership commit, so
                // neither local state nor metadata changes.
                //
                // Note the guard is not atomic with the destructive op: it reads a global epoch that another
                // thread could in principle advance in the few non-yielding instructions before the op. Given
                // serialization there is no such concurrent writer, so the window is unreachable in normal
                // operation; if the invariant were violated, closing it would need serialization under the
                // multiShard monitor (fights the run-to-completion model) or the durable intent-record redesign,
                // with the residual resting on idempotent retry + the migration counterpart staying authoritative.
                if (clusterVersion != 0 && clusterVersion < multiShard.clusterCurrentEpoch) {
                    log.warn 'clusterx setslot ignore stale cluster version={} before local cutover, current epoch={}', clusterVersion, multiShard.clusterCurrentEpoch
                    return
                }
                if (isMySelfNodeChargeThisInnerSlot) {
                    if (slotOwner.hasUpstream()) {
                        // dual-role import cutover: drop the upstream and soft-promote, keeping downstream replicas
                        // and binlog continuity so they need no full re-fetch
                        slotOwner.detachUpstream()
                    } else if (slotOwner.isReadonly()) {
                        // The import upstream is already gone: the source shed the slot before this cutover reached
                        // the target, so the importer's upstream session was torn down (NOT_SERVING) and the slot
                        // was left in the import state (readonly, not readable). Promote it, otherwise the migrated
                        // data stays unreachable forever (ERR cannot read / readonly replica).
                        log.warn 'Clusterx set slot {} to node id {} promotes an imported slot whose upstream is gone, slot={}',
                                toClientSlot, nodeId, innerSlot
                        slotOwner.promoteImportedSlot()
                    } else if (!slotOwner.isCanRead()) {
                        // neither a healthy master nor an import in flight: refuse instead of claiming a slot that
                        // cannot serve reads (the ownership metadata is not committed, the controller may retry)
                        throw new IllegalStateException('slot is not readable and no import is in flight')
                    } else {
                        log.info 'Clusterx set slot {} to node id {} is my self node charge, is already master, do nothing, slot={}',
                                toClientSlot, nodeId, innerSlot
                    }
                } else if (isMySelfShardChargeThisInnerSlot) {
                    def upstream = slotOwner.getUpstreamSession()
                    if (upstream != null
                            && upstream.state() != UpstreamSession.State.CLOSED
                            && upstream.masterHost() == toMasterNode.host() && upstream.masterPort() == toMasterNode.port()
                            && upstream.isCaughtUp()) {
                        // already synced to the new master via the pre-cutover downstream resync — keep the session,
                        // just allow reads (become a normal readable replica) instead of a full re-fetch
                        if (!slotOwner.isCanRead()) {
                            slotOwner.canRead = true
                        }
                    } else {
                        if (upstream != null) {
                            slotOwner.detachUpstream()
                        }
                        slotOwner.prepareForSlaveRole()
                        slotOwner.commitAsSlaveRole(toMasterNode.host(), toMasterNode.port())
                    }
                } else {
                    slotOwner.closeReplicationForRelease()
                    slotOwner.flush()
                    // shed: this node no longer owns the slot — reclaim its resources and restore the
                    // lazy-init invariant (only owned slots stay initialized). Slot 0 is exempt (kept as the
                    // barrier). A later migrate-back re-creates it via ensureOneSlotInitialized.
                    localPersistForRelease.releaseOneSlot(innerSlot as short)
                }
                return null
            } as ShardFn).whenComplete { done, e ->
                if (e) {
                    // local cutover failed — do NOT commit the ownership change, so metadata never runs ahead of
                    // local state (the controller retries setslot)
                    asyncReply.complete(new ErrorReply('error when set slot: ' + e.message))
                    return
                }
                mutateMetadata().whenComplete { reply, commitEx ->
                    asyncReply.complete(commitEx != null ? new ErrorReply('error when set slot: ' + commitEx.message) : reply)
                }
            }
        }

        // Durability gate: a charge node promoting a slot it imported (has an upstream) must not cut over while
        // its downstream replicas are unsynced — that would make it the sole owner with no synced replica (a
        // crash window). When the shard has replica nodes configured, require an established AND caught-up
        // downstream (downstreamAllCaughtUp alone is vacuously true when no pair has subscribed yet, which would
        // let it promote before the replica resynced). When the shard has no replicas configured, there is no
        // such window, so proceed. Defer is retryable (controller / waitClusterxOk retries setslot). Checked
        // BEFORE mutating ownership metadata, and the source is broadcast last, so it flushes only after OK.
        // replicas = shard nodes other than the new owner (the charge node's own master flag may still be stale
        // mid-promotion, so key off the target nodeId rather than the master flag)
        def shardHasReplica = mySelfShard != null && mySelfShard.nodes().any { it.nodeId() != nodeId }
        if (isMySelfNodeChargeThisInnerSlot && oneSlot != null) {
            def fallbackGate = servicesSnapshot()
            SlotHub.invoke(oneSlot.slot(), fallbackGate, { ShardContext ctx ->
                def slotOwner = ctx.slot()
                boolean downstreamReady = shardHasReplica
                        ? (slotOwner.hasDownstream() && slotOwner.downstreamAllCaughtUp())
                        : true
                if (slotOwner.hasUpstream() && !downstreamReady) {
                    log.warn 'Clusterx setslot defer: downstream replica not caught up or not subscribed, slot={}, inner slot={}', toClientSlot, innerSlot
                    asyncReply.complete(new ErrorReply('downstream replica not caught up, retry setslot'))
                } else {
                    applyCutover()
                }
                return null
            } as ShardFn).whenComplete { done, e ->
                if (e && !asyncReply.isDone()) {
                    asyncReply.complete(new ErrorReply('error when set slot: ' + e.message))
                }
            }
        } else {
            applyCutover()
        }

        asyncReply
    }

    /**
     * Handles CLUSTER SHARDS, returning shard grouping information for the cluster.
     */
    @VisibleForTesting
    Reply shards() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        def multiShard = localPersist.multiShard
        def shards = multiShard.getTopologyService().current().shards().findAll { !it.slotRanges().isEmpty() }
        if (!shards) {
            return MultiBulkReply.EMPTY
        }

        def replies = new Reply[shards.size()]

        for (i in 0..<shards.size()) {
            def subReplies = new Reply[4]
            replies[i] = new MultiBulkReply(subReplies)

            subReplies[0] = new BulkReply('slots'.bytes)

            def shard = shards.get(i)
            def slotRangeSubReplies = new Reply[shard.slotRanges().size() * 2]
            subReplies[1] = new MultiBulkReply(slotRangeSubReplies)
            shard.slotRanges().eachWithIndex { sr, j ->
                slotRangeSubReplies[j * 2] = new IntegerReply(sr.begin)
                slotRangeSubReplies[j * 2 + 1] = new IntegerReply(sr.end)
            }

            subReplies[2] = new BulkReply('nodes'.bytes)

            def nodeSubReplies = new Reply[shard.nodes().size()]
            subReplies[3] = new MultiBulkReply(nodeSubReplies)
            shard.nodes().eachWithIndex { nn, j ->
                def nodeDetailReplies = new Reply[14]
                nodeDetailReplies[0] = new BulkReply('id'.bytes)
                nodeDetailReplies[1] = new BulkReply(nn.nodeId().bytes)
                nodeDetailReplies[2] = new BulkReply('port'.bytes)
                nodeDetailReplies[3] = new IntegerReply(nn.port())
                nodeDetailReplies[4] = new BulkReply('ip'.bytes)
                nodeDetailReplies[5] = new BulkReply(nn.host().bytes)
                nodeDetailReplies[6] = new BulkReply('endpoint'.bytes)
                nodeDetailReplies[7] = new BulkReply(nn.host().bytes)
                nodeDetailReplies[8] = new BulkReply('role'.bytes)
                nodeDetailReplies[9] = new BulkReply((nn.isMaster() ? 'master' : 'slave').bytes)
                nodeDetailReplies[10] = new BulkReply('replication-offset'.bytes)
                // todo
                nodeDetailReplies[11] = new IntegerReply(0)
                nodeDetailReplies[12] = new BulkReply('health'.bytes)
                nodeDetailReplies[13] = new BulkReply('online'.bytes)

                nodeSubReplies[j] = new MultiBulkReply(nodeDetailReplies)
            }
        }

        new MultiBulkReply(replies)
    }

    /**
     * Handles CLUSTER SLOTS, returning the slot-to-node mapping of the cluster.
     */
    @VisibleForTesting
    Reply slots() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 2) {
            return ErrorReply.FORMAT
        }

        def multiShard = localPersist.multiShard
        def shards = multiShard.getTopologyService().current().shards()

        List<SlotRange> slotRangeList = []
        shards.each { sv ->
            sv.slotRanges().each { sr ->
                slotRangeList << sr
            }
        }

        def replies = new Reply[slotRangeList.size()]
        for (i in 0..<slotRangeList.size()) {
            def slotRange = slotRangeList.get(i)

            def shardHasThisSlotRange = shards.find { sv ->
                sv.slotRanges().find { sr -> sr.begin == slotRange.begin && sr.end == slotRange.end }
            }
            def subReplies = new Reply[2 + shardHasThisSlotRange.nodes().size()]

            subReplies[0] = new IntegerReply(slotRange.begin)
            subReplies[1] = new IntegerReply(slotRange.end)

            shardHasThisSlotRange.nodes().eachWithIndex { node, j ->
                def ss = new Reply[3]
                subReplies[2 + j] = new MultiBulkReply(ss)

                ss[0] = new BulkReply(node.host().bytes)
                ss[1] = new IntegerReply(node.port())
                ss[2] = new BulkReply(node.nodeId().bytes)
            }

            replies[i] = new MultiBulkReply(subReplies)
        }

        new MultiBulkReply(replies)
    }
}
