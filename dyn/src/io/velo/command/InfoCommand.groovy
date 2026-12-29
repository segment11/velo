package io.velo.command

import java.lang.management.ManagementFactory
import java.lang.management.MemoryUsage

import groovy.transform.CompileStatic
import org.apache.lucene.util.RamUsageEstimator
import oshi.SystemInfo

import io.velo.BaseCommand
import io.velo.ConfForGlobal
import io.velo.HostAndPort
import io.velo.MultiWorkerServer
import io.velo.ShardContext
import io.velo.ShardFn
import io.velo.SlotHub
import io.velo.monitor.RuntimeCpuCollector
import io.velo.persist.OneSlot
import io.velo.repl.v2.DownstreamSession
import io.velo.repl.v2.RoleController
import io.velo.repl.v2.UpstreamSession
import io.velo.reply.AsyncReply
import io.velo.reply.BulkReply
import io.velo.reply.CommandResult

/**
 * Implements the INFO command, returning server statistics and runtime information sections.
 */
@CompileStatic
class InfoCommand extends BaseCommand {
    /**
     * Creates an InfoCommand with no bound group (used for dispatch).
     */
    InfoCommand() {
        super(null, null, null)
    }

    /**
     * Creates an InfoCommand from the given IGroup, copying its command data and socket.
     *
     * @param iGroup the group providing the command context
     */
    InfoCommand(IGroup iGroup) {
        super(iGroup.cmd, iGroup.data, iGroup.socket)
    }

    @Override
    ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        ArrayList<SlotWithKeyHash> list = []
        list << SlotWithKeyHash.TO_FIX_FIRST_SLOT
        list
    }

    // exclude keyspace (async reply)
    private static final String[] sections = ['server', 'clients', 'memory', 'replication', 'cpu', 'cluster']

    private class StringOrReply {
        String s
        AsyncReply reply

        StringOrReply(String s) {
            this.s = s
        }

        StringOrReply(AsyncReply reply) {
            this.reply = reply
        }
    }

    private StringOrReply getOneSection(String section) {
        if ('server' == section) {
            return new StringOrReply(server())
        } else if ('clients' == section) {
            return new StringOrReply(clients())
        } else if ('memory' == section) {
            return new StringOrReply(memory())
        } else if ('replication' == section) {
            return new StringOrReply(replication())
        } else if ('cpu' == section) {
            return new StringOrReply(cpu())
        } else if ('cluster' == section) {
            return new StringOrReply(cluster())
        } else if ('keyspace' == section) {
            return new StringOrReply(keyspace())
        } else {
            // Unknown section. Redis 7.2 emits nothing for it: genRedisInfoString only renders
            // sections whose (case-insensitive) name matches a known section, so a request
            // containing only unknown names produces an empty reply (bug 79.10).
            return new StringOrReply('')
        }
    }

    /**
     * Every section Velo can produce, including keyspace. Used for the no-argument form and
     * for the all/everything/default keywords, which redis handles first-class.
     */
    private AsyncReply allSectionsWithKeyspace() {
        List<StringOrReply> infoList = []
        for (section in sections) {
            infoList << getOneSection(section)
        }

        def prefixContent = infoList.collect { it.s }.join('\r\n')
        return keyspace(prefixContent)
    }

    @Override
    CommandResult handle() {
        // redis matches section names case-insensitively (upstream server.c dictCStrKeyCaseCompare)
        if (data.length == 2) {
            def section = new String(data[1]).toLowerCase()
            if (section in ['all', 'everything', 'default']) {
                return allSectionsWithKeyspace()
            }

            def stringOrReply = getOneSection(section)
            if (stringOrReply.s != null) {
                return new BulkReply(stringOrReply.s.bytes)
            } else {
                return stringOrReply.reply
            }
        } else if (data.length == 1) {
            return allSectionsWithKeyspace()
        } else {
            boolean hasKeyspace = false
            boolean hasAll = false
            List<StringOrReply> infoList = []
            for (int i = 1; i < data.length; i++) {
                def bytes = data[i]
                // for unit test
                if (bytes == null) {
                    continue
                }

                def section = new String(bytes).toLowerCase()
                if (section in ['all', 'everything', 'default']) {
                    hasAll = true
                    continue
                }
                if ('keyspace' == section) {
                    hasKeyspace = true
                    continue
                }
                def stringOrReply = getOneSection(section)
                if (stringOrReply.s == '') {
                    // unknown section, redis ignores it in a multi-section request
                    continue
                }
                infoList << stringOrReply
            }

            if (hasAll) {
                return allSectionsWithKeyspace()
            }

            def prefixContent = infoList.collect { it.s }.join('\r\n')
            if (hasKeyspace) {
                return keyspace(prefixContent)
            } else {
                return new BulkReply(prefixContent.bytes)
            }
        }
    }

    private String server() {
        // a copy one
        def list = MultiWorkerServer.STATIC_GLOBAL_V.infoServerList

        def upSeconds = ((System.currentTimeMillis() - MultiWorkerServer.UP_TIME) / 1000).intValue()
        def upDays = (upSeconds / 3600 / 24).intValue()
        list << new Tuple2<>('uptime_in_seconds', upSeconds.toString())
        list << new Tuple2<>('uptime_in_days', upDays.toString())

        // the run id is the master uuid of the first slot; a cluster node that does not own the first to-client
        // slot has no first slot, so fall back to the first initialized slot
        OneSlot firstOneSlot = localPersist.firstOneSlot()
        if (firstOneSlot == null) {
            def initializedSlots = localPersist.initializedOneSlots()
            firstOneSlot = initializedSlots.isEmpty() ? null : initializedSlots.get(0)
        }
        list << new Tuple2<>('run_id', firstOneSlot == null ? '0' * 40 : firstOneSlot.masterUuid.toString().padLeft(40, '0'))

        def sb = new StringBuilder()
        sb << "# Server\r\n"
        list.each { Tuple2<String, String> tuple ->
            sb << tuple.v1 << ':' << tuple.v2 << '\r\n'
        }

        sb.toString()
    }

    private static String clients() {
        def socketInspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector

        def r = """# Clients
connected_clients:${socketInspector.connectedClientCount()}
cluster_connections:0
maxclients:${socketInspector.maxConnections}
blocked_clients:${BlockingList.blockingClientCount() + BlockingZSet.blockingClientCount()}
total_blocking_keys:${BlockingList.blockingKeyCount() + BlockingZSet.blockingKeyCount()}
"""
        r.toString()
    }

    private static HostAndPort parseAnnounceAddr(String announceAddr) {
        if (announceAddr == null || announceAddr.isEmpty()) {
            return new HostAndPort('', 0)
        }
        int lastColon = announceAddr.lastIndexOf(':')
        if (lastColon <= 0 || lastColon == announceAddr.length() - 1) {
            return new HostAndPort(announceAddr, 0)
        }
        try {
            int port = Integer.parseInt(announceAddr.substring(lastColon + 1))
            return new HostAndPort(announceAddr.substring(0, lastColon), port)
        } catch (NumberFormatException ignored) {
            return new HostAndPort(announceAddr, 0)
        }
    }

    private static String formatReplId(long replId) {
        Long.toHexString(replId).padLeft(40, '0')
    }

    private static Tuple2<String, Object> slaveConnectState(DownstreamSession session, int slaveIndex) {
        def hp = parseAnnounceAddr(session.announceAddr())
        def stateStr = session.isInSnapshot() ? 'wait_bgsave' : 'online'
        def state = "ip=${hp.host},port=${hp.port},state=${stateStr},offset=${session.ackedLsn()},lag=0".toString()
        new Tuple2<String, Object>("slave${slaveIndex}".toString(), state)
    }

    static String memory() {
        def memoryMXBean = ManagementFactory.getMemoryMXBean()
        memory(memoryMXBean.heapMemoryUsage, memoryMXBean.nonHeapMemoryUsage)
    }

    // Package-private so tests can drive the arithmetic with crafted MemoryUsage (e.g. max == -1,
    // the JVM "undefined" sentinel) instead of depending on the live JVM values.
    static String memory(MemoryUsage heapMemoryUsage, MemoryUsage nonHeapMemoryUsage) {
        def totalUsed = heapMemoryUsage.used + nonHeapMemoryUsage.used
        def totalUsedHumanReadable = RamUsageEstimator.humanReadableUnits(totalUsed).replace(' ', '')

        // MemoryUsage.getMax() returns -1 when the maximum is undefined (typical for non-heap).
        // Clamp -1 to 0 so the sentinel does not corrupt totalMax / usedPercent, and guard the
        // division so an all-undefined maximum cannot divide by zero or yield a negative percent.
        long heapMax = Math.max(0L, heapMemoryUsage.max)
        long nonHeapMax = Math.max(0L, nonHeapMemoryUsage.max)
        def totalMax = heapMax + nonHeapMax
        def totalMaxHumanReadable = RamUsageEstimator.humanReadableUnits(totalMax).replace(' ', '')

        def usedPercent = (totalMax > 0 ? (totalUsed / totalMax) * 100 : 0.0) as BigDecimal

        def si = new SystemInfo()
        def globalMemory = si.hardware.memory
        long totalPhysicalMemory = globalMemory.total
        def totalPhysicalMemoryHumanReadable = RamUsageEstimator.humanReadableUnits(totalPhysicalMemory).replace(' ', '')

        def r = """# Memory
used_memory:${totalUsed}
used_memory_human:${totalUsedHumanReadable}
used_memory_rss:${totalUsed}
used_memory_rss_human:${totalUsedHumanReadable}
used_memory_peak:${totalMax}
used_memory_peak_human:${totalMaxHumanReadable}
used_memory_peak_perc:${usedPercent.round(2)}%
total_system_memory:${totalPhysicalMemory}
total_system_memory_human:${totalPhysicalMemoryHumanReadable}
maxmemory:${totalMax}
maxmemory_human:${totalMaxHumanReadable}
"""
        r.toString()
    }

    private String replication() {
        OneSlot firstOneSlot = localPersist.firstOneSlot()
        if (firstOneSlot == null) {
            def initializedSlots = localPersist.initializedOneSlots()
            firstOneSlot = initializedSlots.isEmpty() ? null : initializedSlots.get(0)
        }
        def roleController = RoleController.getInstance()
        def seqBinlog = firstOneSlot?.getSeqBinlog()
        long earliestLsn = seqBinlog != null ? seqBinlog.earliestLsn() : 0L
        long headLsn = seqBinlog != null ? seqBinlog.headLsn() : 0L
        long histlen = Math.max(0L, headLsn - earliestLsn)

        LinkedList<Tuple2<String, Object>> list = []

        def isSelfSlave = roleController.isSlave() || (firstOneSlot != null && firstOneSlot.isAsSlave())
        list << new Tuple2<String, Object>('role', isSelfSlave ? 'slave' : 'master')

        if (isSelfSlave) {
            def upstream = firstOneSlot?.getUpstreamSession()
            String masterHost = upstream != null
                    ? upstream.masterHost()
                    : (roleController.masterHost() ?: '')
            int masterPort = upstream != null ? upstream.masterPort() : roleController.masterPort()
            boolean linkUp = upstream != null && upstream.state() == UpstreamSession.State.STREAMING
            long appliedLsn = upstream != null ? upstream.appliedLsn() : 0L
            long masterHeadLsn = upstream != null ? upstream.lastMasterHeadLsn() : 0L
            long replId = upstream != null ? upstream.replId() : 0L

            list << new Tuple2<String, Object>('master_host', masterHost)
            list << new Tuple2<String, Object>('master_port', masterPort)
            list << new Tuple2<String, Object>('master_link_status', linkUp ? 'up' : 'down')
            list << new Tuple2<String, Object>('slave_read_repl_offset', appliedLsn)
            list << new Tuple2<String, Object>('slave_repl_offset', appliedLsn)
            list << new Tuple2<String, Object>('slave_read_only', 1)
            list << new Tuple2<String, Object>('slave_priority', ConfForGlobal.sentinelReplicaPriority)
            list << new Tuple2<String, Object>('replica_priority', ConfForGlobal.sentinelReplicaPriority)

            // Sentinel-configured announce host/port, with fall-back to local listen address.
            def announcedHp = ConfForGlobal.announcedHostPort()
            list << new Tuple2<String, Object>('replica_announced', 1)
            list << new Tuple2<String, Object>('replica-announce-ip', announcedHp.host ?: '')
            list << new Tuple2<String, Object>('replica-announce-port', String.valueOf(announcedHp.port))

            list << new Tuple2<String, Object>('connected_slaves', 0)
            list << new Tuple2<String, Object>('master_failover_state', roleController.masterFailoverState())
            long replId2 = seqBinlog != null ? seqBinlog.replId2() : 0L
            long secondReplOffset = seqBinlog != null ? seqBinlog.secondReplOffset() : -1L
            list << new Tuple2<String, Object>('master_replid', formatReplId(replId))
            list << new Tuple2<String, Object>('master_replid2', formatReplId(replId2))
            list << new Tuple2<String, Object>('master_repl_offset', masterHeadLsn)
            list << new Tuple2<String, Object>('second_repl_offset', secondReplOffset)
            list << new Tuple2<String, Object>('repl_backlog_active', 1)
            list << new Tuple2<String, Object>('repl_backlog_size', 1048576)
            list << new Tuple2<String, Object>('repl_backlog_first_byte_offset', earliestLsn)
            list << new Tuple2<String, Object>('repl_backlog_histlen', histlen)
        } else {
            def registry = firstOneSlot?.getDownstreamRegistry()
            List<DownstreamSession> sessions = registry != null
                    ? registry.sessionsSnapshot()
                    : Collections.<DownstreamSession>emptyList()
            long replId = seqBinlog != null ? seqBinlog.replId() : 0L

            // Real Redis emits all slaveN: lines consecutively immediately after connected_slaves
            // and before master_replid; keep the same order so Redis Sentinel's line-based parser
            // sees every replica in the expected position. One line per replica, so that
            // connected_slaves and the emitted slaveN lines always agree (no hard cap).
            list << new Tuple2<String, Object>('connected_slaves', sessions.size())
            for (int i = 0; i < sessions.size(); i++) {
                list << slaveConnectState(sessions.get(i), i)
            }

            // Master mode: prefer replicaAnnounceIp/Port so Sentinel sees a reachable address.
            def announcedHp = ConfForGlobal.announcedHostPort()
            list << new Tuple2<String, Object>('master_host', announcedHp.host ?: '')
            list << new Tuple2<String, Object>('master_port', String.valueOf(announcedHp.port))

            list << new Tuple2<String, Object>('master_failover_state', roleController.masterFailoverState())
            long replId2 = seqBinlog != null ? seqBinlog.replId2() : 0L
            long secondReplOffset = seqBinlog != null ? seqBinlog.secondReplOffset() : -1L
            list << new Tuple2<String, Object>('master_replid', formatReplId(replId))
            list << new Tuple2<String, Object>('master_replid2', formatReplId(replId2))
            list << new Tuple2<String, Object>('master_repl_offset', headLsn)
            list << new Tuple2<String, Object>('second_repl_offset', secondReplOffset)
            list << new Tuple2<String, Object>('repl_backlog_active', 1)
            list << new Tuple2<String, Object>('repl_backlog_size', 1048576)
            list << new Tuple2<String, Object>('repl_backlog_first_byte_offset', earliestLsn)
            list << new Tuple2<String, Object>('repl_backlog_histlen', histlen)
        }

        def flowMonitor = localPersist.getReplFlowMonitor()
        if (flowMonitor != null) {
            list << new Tuple2<String, Object>('repl_transfer_bytes_per_sec', flowMonitor.transferredBytesPerSecond())
        }

        def sb = new StringBuilder()
        sb << "# Replication\r\n"
        list.each { Tuple2<String, Object> tuple ->
            sb << tuple.v1 << ':' << tuple.v2 << '\r\n'
        }

        sb.toString()
    }

    private static String cpu() {
        def process = RuntimeCpuCollector.collect()

        def r = """# CPU
used_cpu_sys:${(process.getKernelTime() / 1000).round(6)}
used_cpu_user:${(process.getUserTime() / 1000).round(6)}
"""
        r.toString()
    }

    private static String cluster() {
        def r = """# Cluster
cluster_enabled:${ConfForGlobal.clusterEnabled ? 1 : 0}
"""
        return r.toString()
    }

    private AsyncReply keyspace(String prefixContent = null) {
        def fallback = servicesSnapshot()
        def asyncReply = new AsyncReply()
        SlotHub.invokeAll(fallback, { ShardContext ctx ->
            def n1 = ctx.slot().getAllKeyCount()
            def n2 = ctx.slot().getAvgTtlInSecond().longValue()
            return new Tuple2<Long, Long>(n1, n2)
        } as ShardFn).whenComplete((resultList, e) -> {
            if (e != null) {
                log.error('Info keyspace failed', e)
                asyncReply.completeExceptionally(e)
                return
            }
            long keysTotal = 0
            long avgTtlTotal = 0
            for (one in resultList) {
                Tuple2<Long, Long> tuple2 = one as Tuple2<Long, Long>
                keysTotal += tuple2.v1
                avgTtlTotal += tuple2.v2
            }
            def avgTtlFinal = (avgTtlTotal / resultList.size()).longValue()

            def content = """# Keyspace
db0:keys=${keysTotal},expires=0,avg_ttl=${avgTtlFinal}
"""
            if (prefixContent) {
                asyncReply.complete(new BulkReply((prefixContent + "\r\n" + content.toString()).bytes))
            } else {
                asyncReply.complete(new BulkReply(content.toString().bytes))
            }
        })
        return asyncReply
    }
}
