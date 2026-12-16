package io.velo.command

import java.io.IOException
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
import io.velo.repl.cluster.MultiShard
import io.velo.repl.cluster.Node
import io.velo.repl.cluster.Shard
import io.velo.repl.cluster.SlotRange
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


    private Reply addslots(boolean isRange, boolean isDelete) {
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

        def mySelfShard = multiShard.mySelfShard()
        def mySelfNode = mySelfShard.mySelfNode()
        if (!mySelfNode.master) {
            return new ErrorReply('only master can add or delete slots')
        }

        if (isDelete) {
            for (slot in toClientSlots) {
                if (!mySelfShard.multiSlotRange.contains(slot)) {
                    return new ErrorReply("slot ${slot} is not in my range, node: ${mySelfNode.nodeId()}")
                }
            }

            TreeSet<Integer> addNone = []
            mySelfShard.multiSlotRange.removeOrAddSet(toClientSlots, addNone)

            log.warn 'Cluster delete slots success, slots={}, node={}', toClientSlots, mySelfNode.nodeId()
            multiShard.saveMeta()
            return OK
        }

        for (ss in multiShard.shards) {
            for (slot in toClientSlots) {
                if (ss.multiSlotRange.contains(slot)) {
                    return new ErrorReply("slot ${slot} is already busy, node: ${ss.master().nodeId()}")
                }
            }
        }

        for (toClientSlot in toClientSlots) {
            mySelfShard.multiSlotRange.addOneSlot(toClientSlot)
        }

        log.warn 'Cluster add slots success, slots={}, node={}', toClientSlots, mySelfNode.nodeId()
        multiShard.saveMeta()
        OK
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
        def mySelfShard = multiShard.mySelfShard()
        if (!mySelfShard) {
            return new ErrorReply('not in cluster')
        }

        def myNode = mySelfShard.mySelfNode()
        if (myNode.isMaster()) {
            log.warn 'I am master, can not failover'
            return OK
        }

        // set follow node id for new slaves
        myNode.master = true
        myNode.followNodeId = null
        for (node in mySelfShard.nodes) {
            if (node != myNode) {
                node.master = false
                node.followNodeId = myNode.nodeId()
            }
        }

        multiShard.saveMeta()

        def asyncReply = new AsyncReply()

        def roleController = RoleController.instance
        roleController.promoteToMaster(force, (e) -> {
            if (e != null) {
                log.error('Reset as master failed', e)
                asyncReply.complete(new ErrorReply('error when reset as master: ' + e.message))
            } else {
                log.warn('Reset as master success')
                asyncReply.complete(OK)
            }
        })
        return asyncReply
    }

    private Reply flushslots() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 2) {
            return ErrorReply.FORMAT
        }

        def multiShard = localPersist.multiShard
        def mySelfShard = multiShard.mySelfShard()

        // check if has data
        for (slotRange in mySelfShard.multiSlotRange.list) {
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

        def allToClientSlots = mySelfShard.multiSlotRange.toTreeSet()
        TreeSet<Integer> addNone = []
        mySelfShard.multiSlotRange.removeOrAddSet(allToClientSlots, addNone)

        multiShard.saveMeta()
        OK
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
        def shards = multiShard.shards

        TreeSet<Integer> slotSet = []
        TreeSet<String> hostWithPortSet = []
        shards.each { ss ->
            ss.multiSlotRange.list.each { sr ->
                for (i in sr.begin..sr.end) {
                    slotSet << i
                }
            }

            ss.nodes.each { node ->
                hostWithPortSet << (node.host + ':' + node.port)
            }
        }
        def isAllToClientSlotSet = slotSet.size() == MultiShard.TO_CLIENT_SLOT_NUMBER

        def isMigrateOk = shards.every { ss ->
            ss.importMigratingSlot == Shard.NO_MIGRATING_SLOT && ss.exportMigratingSlot == Shard.NO_MIGRATING_SLOT
        }
        def importMigratingSlotShard = shards.find { ss ->
            ss.importMigratingSlot >= 0
        }
        def exportMigratingSlotShard = shards.find { ss ->
            ss.exportMigratingSlot >= 0
        }

        Map<String, Object> r = [:]
        r.cluster_state = isAllToClientSlotSet ? 'ok' : 'fail'
        r.cluster_known_nodes = hostWithPortSet.size()
        r.cluster_current_epoch = multiShard.clusterCurrentEpoch
        r.cluster_my_epoch = multiShard.clusterMyEpoch

        def mySelfShard = multiShard.mySelfShard()
        if (importMigratingSlotShard == mySelfShard) {
            r.migrating_state = 'migrating'
            r.import_migrating_slot = importMigratingSlotShard.importMigratingSlot
            r.export_migrating_slot = Shard.NO_MIGRATING_SLOT

            def lines = r.collect { entry ->
                entry.key + ':' + entry.value
            }.join("\r\n") + "\r\n"

            return new BulkReply(lines.bytes)
        }

        if (exportMigratingSlotShard != mySelfShard) {
            r.migrating_state = isMigrateOk ? 'success' : 'migrating'
            r.import_migrating_slot = importMigratingSlotShard ? importMigratingSlotShard.importMigratingSlot : Shard.NO_MIGRATING_SLOT
            r.export_migrating_slot = exportMigratingSlotShard ? exportMigratingSlotShard.exportMigratingSlot : Shard.NO_MIGRATING_SLOT

            def lines = r.collect { entry ->
                entry.key + ':' + entry.value
            }.join("\r\n") + "\r\n"

            return new BulkReply(lines.bytes)
        }

        // my self shard is doing export migrating slot
        // check if already done
        def asyncReply = new AsyncReply()

        // check if repl pair as master, slave is catch up
        def exportMigratingSlot = exportMigratingSlotShard.exportMigratingSlot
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
            def targetAddr = exportMigratingSlotShard.migratingToHost + ':' + exportMigratingSlotShard.migratingToPort
            def downstream = registry.sessionsSnapshot().find {
                it.announceAddr() == targetAddr
            }
            if (!downstream) {
                log.debug 'Clusterx downstream session not found, wait slave connect to master, slave host={}, slave port={}',
                        exportMigratingSlotShard.migratingToHost, exportMigratingSlotShard.migratingToPort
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

        def mySelfShard = multiShard.mySelfShard()
        def mySelfNode = mySelfShard.mySelfNode()
        if (!mySelfNode.master) {
            return new ErrorReply('only master can migrate slot')
        }

        // clusterx migrate slot cancel — abort an in-flight export. The source keeps ownership and data
        // untouched (it never flushed); just clear the export marker so the slot is migratable again. The
        // target reverts its partial import via `manage slot N migrate_from_abort`.
        if ('cancel'.equalsIgnoreCase(toNodeId)) {
            if (mySelfShard.exportMigratingSlot == toClientSlot) {
                mySelfShard.exportMigratingSlot = Shard.NO_MIGRATING_SLOT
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

        def shards = multiShard.shards
        def toShard = shards.find { ss ->
            ss.nodes.find { nn ->
                nn.nodeId() == toNodeId
            } != null
        }

        if (!toShard) {
            return new ErrorReply('node id not found: ' + toNodeId)
        }

        if (mySelfShard == toShard) {
            return new ErrorReply('self shard and target shard are the same')
        }

        def toShardMasterNode = toShard.master()
        if (!toShardMasterNode) {
            return new ErrorReply('to shard master node not found')
        }

        if (MultiShard.isToClientSlotSkip(toClientSlot)) {
            return OK
        }

        // Reject exporting a slot this shard does not own. Otherwise a misrouted/stale migrate would mark this
        // shard as exporting a slot it holds no data for, and the clusterx info export path would dereference a
        // null (lazy-init / released) local slot.
        if (!mySelfShard.multiSlotRange.contains(toClientSlot)) {
            return new ErrorReply('slot ' + toClientSlot + ' is not owned by this shard')
        }

        // Reject a new migrate while one is already in progress on this shard, unless it is the exact
        // same request (idempotent retry). A single exportMigratingSlot can only track one migration;
        // overwriting it would abandon the in-flight migration and corrupt its completion detection.
        if (mySelfShard.exportMigratingSlot != Shard.NO_MIGRATING_SLOT
                && (mySelfShard.exportMigratingSlot != toClientSlot
                || mySelfShard.migratingToHost != toShardMasterNode.host
                || mySelfShard.migratingToPort != toShardMasterNode.port)) {
            return new ErrorReply('another migrate is in progress, slot=' + mySelfShard.exportMigratingSlot)
        }

        mySelfShard.migratingToHost = toShardMasterNode.host
        mySelfShard.migratingToPort = toShardMasterNode.port
        mySelfShard.exportMigratingSlot = toClientSlot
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

        def mySelfShard = multiShard.mySelfShard()
        if (!mySelfShard) {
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

        def mySelfShard = multiShard.mySelfShard()
        if (!mySelfShard) {
            return new ErrorReply('not in cluster')
        }

        def shardIndex = multiShard.shards.indexOf(mySelfShard)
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
        def shards = multiShard.shards

        List<String> list = []
        shards.each { ss ->
            list.addAll ss.clusterNodesSlotRangeList()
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
        def shards = multiShard.shards

        def shard = shards.find { ss ->
            ss.master().nodeId() == nodeId
        }
        if (!shard) {
            return new ErrorReply('master node id not found: ' + nodeId)
        }

        def replicaNodes = shard.nodes.findAll { !it.master }
        if (!replicaNodes) {
            return MultiBulkReply.EMPTY
        }

        def allSlotRange = shard.multiSlotRange.list.collect { it.toString() }.join(' ')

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
        Shard toShard = null
        Node toMasterNode = null
        for (ss in multiShard.shards) {
            def masterNode = ss.master()
            if (masterNode.nodeId() == nodeId) {
                toShard = ss
                toMasterNode = masterNode
            }
        }

        if (!toMasterNode) {
            return new ErrorReply('master node id not found: ' + nodeId)
        }

        def mySelfShard = multiShard.mySelfShard()
        // need meet first
        if (!mySelfShard) {
            return new ErrorReply('not in cluster')
        }

        def mySelfNode = mySelfShard.mySelfNode()
        if (mySelfNode.nodeId() == nodeId) {
            return new ErrorReply('self node id is: ' + nodeId)
        }

        if (mySelfShard == toShard) {
            // like do failover
            assert !mySelfNode.isMaster()
        } else {
            if (mySelfNode.isMaster()) {
                return new ErrorReply('self node is master')
            }

            // remove from old shard
            mySelfShard.nodes.remove(mySelfNode)

            // assign smallest unused non-negative slave index in destination shard
            def usedIndexes = toShard.nodes.findAll { !it.isMaster() }.collect { it.slaveIndex } as Set
            int nextSlaveIndex = 0
            while (usedIndexes.contains(nextSlaveIndex)) {
                nextSlaveIndex++
            }
            mySelfNode.slaveIndex = nextSlaveIndex
            toShard.nodes << mySelfNode
        }

        mySelfNode.master = false
        mySelfNode.followNodeId = nodeId

        multiShard.saveMeta()

        def asyncReply = new AsyncReply()

        def roleController = RoleController.instance
        roleController.demoteToSlave(toMasterNode.host, toMasterNode.port, (e) -> {
            if (e != null) {
                log.error('Reset as slave failed', e)
                asyncReply.complete(new ErrorReply('error when reset as slave: ' + e.message))
            } else {
                log.warn('Reset as slave success')
                asyncReply.complete(OK)
            }
        })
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
        def mySelfShard = multiShard.mySelfShard()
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
                        SlotHub.invokeAll(localPersist.initializedSlotNumbers(), fallback, { ShardContext ctx ->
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
    Reply saveconfig() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        def multiShard = localPersist.multiShard
        multiShard.saveMeta()

        OK
    }

    /**
     * Handles CLUSTER SETNODEID, setting this node's unique id.
     */
    @VisibleForTesting
    Reply setnodeid() {
        if (!ConfForGlobal.clusterEnabled) {
            return CLUSTER_DISABLED
        }

        if (data.length != 3) {
            return ErrorReply.FORMAT
        }

        def nodeIdFix = new String(data[2])
        def multiShard = localPersist.multiShard

        def mySelfShard = multiShard.mySelfShard()
        if (!mySelfShard) {
            def node = new Node()
            def hostAndPort = ConfForGlobal.announcedHostPort()
            node.host = hostAndPort.host
            node.port = hostAndPort.port
            node.master = true
            node.mySelf = true
            node.nodeIdFix = nodeIdFix
            multiShard.shards << new Shard(nodes: [node])
        } else {
            def mySelfNode = mySelfShard.mySelfNode()
            mySelfNode.nodeIdFix = nodeIdFix
        }

        log.warn 'Clusterx set node id={} for my self', nodeIdFix
        multiShard.saveMeta()

        OK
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

        // Reject a stale (strictly older) topology broadcast before any repl role change, so a
        // reordered/delayed controller broadcast cannot roll this node's topology back.
        if (clusterVersion < multiShard.clusterCurrentEpoch) {
            log.warn 'clusterx setnodes ignore stale cluster version={}, current epoch={}', clusterVersion, multiShard.clusterCurrentEpoch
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
                    try {
                        multiShard.refreshAllShards(shards, clusterVersion)
                        log.warn('Reset as master success')
                        asyncReply.complete(OK)
                    } catch (Exception ex) {
                        log.error('Refresh clusterx meta after reset as master failed', ex)
                        asyncReply.complete(new ErrorReply('error when refresh clusterx meta: ' + ex.message))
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
                    try {
                        multiShard.refreshAllShards(shards, clusterVersion)
                        log.warn('Reset as slave success')
                        asyncReply.complete(OK)
                    } catch (Exception ex) {
                        log.error('Refresh clusterx meta after reset as slave failed', ex)
                        asyncReply.complete(new ErrorReply('error when refresh clusterx meta: ' + ex.message))
                    }
                }
            })
            return asyncReply
        }

        OK
    }

    private void ensureLocalShardSlotsInitialized(Shard mySelfShard) throws IOException {
        def ranges = mySelfShard.multiSlotRange.list
        if (ranges.isEmpty()) {
            return
        }

        LocalPersist.innerSlotsForClientSlotRanges(ranges).each { short innerSlot ->
            localPersist.ensureOneSlotInitialized(innerSlot)
        }
        localPersist.initSlotsAgainAfterMultiShardLoadedOrChanged()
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
        if (clusterVersion != 0 && clusterVersion < multiShard.clusterCurrentEpoch) {
            log.warn 'clusterx setslot ignore stale cluster version={}, current epoch={}', clusterVersion, multiShard.clusterCurrentEpoch
            return OK
        }

        def shards = multiShard.shards
        def toShard = shards.find { ss ->
            ss.nodes.find { nn ->
                nn.nodeId() == nodeId
            }
        }

        if (!toShard) {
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
        def mySelfShard = multiShard.mySelfShard()
        if (mySelfShard) {
            def mySelfNode = mySelfShard.mySelfNode()
            isMySelfNodeChargeThisInnerSlot = mySelfNode.nodeId() == nodeId
            isMySelfShardChargeThisInnerSlot = mySelfShard == toShard
        }
        def toMasterNode = toShard.master()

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
        Closure<Reply> mutateMetadata = {
            // Defense-in-depth re-check at commit time. The primary guarantee is that the controller serializes
            // setslot per node, so no concurrent setslot advances clusterCurrentEpoch during this one's async
            // window and the arrival check (line ~1217) already rules out a stale request. This guard only bites
            // if that invariant is violated (a manual clusterx setslot, a duplicate/out-of-order delivery
            // processed concurrently, or more than one controller): committing an older request's ownership would
            // roll routing back, since updateClusterVersion would ignore the stale epoch bump but the slot-range
            // mutation below has no such guard. Drop it — the newer state already won.
            if (clusterVersion != 0 && clusterVersion < multiShard.clusterCurrentEpoch) {
                log.warn 'clusterx setslot ignore stale cluster version={} at commit, current epoch={}', clusterVersion, multiShard.clusterCurrentEpoch
                return OK
            }
            // add
            toShard.multiSlotRange.removeOrAddSet(removeNone, addSet)
            toShard.importMigratingSlot = Shard.NO_MIGRATING_SLOT
            toShard.exportMigratingSlot = Shard.NO_MIGRATING_SLOT
            shards.each { ss ->
                if (ss != toShard) {
                    // remove
                    ss.multiSlotRange.removeOrAddSet(addSet, removeNone)
                    ss.importMigratingSlot = Shard.NO_MIGRATING_SLOT
                    ss.exportMigratingSlot = Shard.NO_MIGRATING_SLOT
                }
            }
            try {
                multiShard.updateClusterVersion(clusterVersion)
            } catch (IOException e) {
                // persisting metadata failed after the local cutover already succeeded — return a clean error and
                // let the controller retry setslot, rather than throwing out of the async completion callback
                log.error 'clusterx setslot failed to persist cluster metadata, slot={}, inner slot={}', toClientSlot, innerSlot, e
                return new ErrorReply('error when set slot: ' + e.message)
            }
            OK
        }

        // Performs the local cutover first, then commits the metadata only on success. Split into a closure so
        // the durability gate below can defer it (leaving no half-applied state) until the replica has caught up.
        Closure<Object> applyCutover = {
            if (oneSlot == null) {
                // not owned locally and not initialized — no local state to cut over, just apply the topology
                asyncReply.complete(mutateMetadata())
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
                    } else {
                        log.info 'Clusterx set slot {} to node id {} is my self node charge, is already master, do nothing, slot={}',
                                toClientSlot, nodeId, innerSlot
                    }
                } else if (isMySelfShardChargeThisInnerSlot) {
                    def upstream = slotOwner.getUpstreamSession()
                    if (upstream != null
                            && upstream.state() != UpstreamSession.State.CLOSED
                            && upstream.masterHost() == toMasterNode.host && upstream.masterPort() == toMasterNode.port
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
                        slotOwner.commitAsSlaveRole(toMasterNode.host, toMasterNode.port)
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
                asyncReply.complete(mutateMetadata())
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
        def shardHasReplica = mySelfShard != null && mySelfShard.nodes.any { it.nodeId() != nodeId }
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
        def shards = multiShard.shards.findAll { !it.multiSlotRange.list.isEmpty() }
        if (!shards) {
            return MultiBulkReply.EMPTY
        }

        def replies = new Reply[shards.size()]

        for (i in 0..<shards.size()) {
            def subReplies = new Reply[4]
            replies[i] = new MultiBulkReply(subReplies)

            subReplies[0] = new BulkReply('slots'.bytes)

            def shard = shards.get(i)
            def slotRangeSubReplies = new Reply[shard.multiSlotRange.list.size() * 2]
            subReplies[1] = new MultiBulkReply(slotRangeSubReplies)
            shard.multiSlotRange.list.eachWithIndex { sr, j ->
                slotRangeSubReplies[j * 2] = new IntegerReply(sr.begin)
                slotRangeSubReplies[j * 2 + 1] = new IntegerReply(sr.end)
            }

            subReplies[2] = new BulkReply('nodes'.bytes)

            def nodeSubReplies = new Reply[shard.nodes.size()]
            subReplies[3] = new MultiBulkReply(nodeSubReplies)
            shard.nodes.eachWithIndex { nn, j ->
                def nodeDetailReplies = new Reply[14]
                nodeDetailReplies[0] = new BulkReply('id'.bytes)
                nodeDetailReplies[1] = new BulkReply(nn.nodeId().bytes)
                nodeDetailReplies[2] = new BulkReply('port'.bytes)
                nodeDetailReplies[3] = new IntegerReply(nn.getPort())
                nodeDetailReplies[4] = new BulkReply('ip'.bytes)
                nodeDetailReplies[5] = new BulkReply(nn.host.bytes)
                nodeDetailReplies[6] = new BulkReply('endpoint'.bytes)
                nodeDetailReplies[7] = new BulkReply(nn.host.bytes)
                nodeDetailReplies[8] = new BulkReply('role'.bytes)
                nodeDetailReplies[9] = new BulkReply((nn.master ? 'master' : 'slave').bytes)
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
        def shards = multiShard.shards

        List<SlotRange> slotRangeList = []
        shards.each { ss ->
            ss.multiSlotRange.list.each { sr ->
                slotRangeList << sr
            }
        }

        def replies = new Reply[slotRangeList.size()]
        for (i in 0..<slotRangeList.size()) {
            def slotRange = slotRangeList.get(i)

            def shardHasThisSlotRange = shards.find { ss ->
                ss.multiSlotRange.list.find { sr -> sr == slotRange }
            }
            def subReplies = new Reply[2 + shardHasThisSlotRange.nodes.size()]

            subReplies[0] = new IntegerReply(slotRange.begin)
            subReplies[1] = new IntegerReply(slotRange.end)

            shardHasThisSlotRange.nodes.eachWithIndex { node, j ->
                def ss = new Reply[3]
                subReplies[2 + j] = new MultiBulkReply(ss)

                ss[0] = new BulkReply(node.host.bytes)
                ss[1] = new IntegerReply(node.port)
                ss[2] = new BulkReply(node.nodeId().bytes)
            }

            replies[i] = new MultiBulkReply(subReplies)
        }

        new MultiBulkReply(replies)
    }
}
