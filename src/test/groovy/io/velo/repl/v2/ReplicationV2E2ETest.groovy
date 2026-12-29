package io.velo.repl.v2

import java.nio.charset.StandardCharsets

import redis.clients.jedis.Jedis
import redis.clients.jedis.exceptions.JedisDataException
import spock.lang.Specification

import io.velo.repl.support.ExtendProtocolCommand
import io.velo.test.tools.VeloServer

class ReplicationV2E2ETest extends Specification {
    private static final String HOST = '127.0.0.1'
    private static final int JEDIS_TIMEOUT_MILLIS = 30_000

    def 'test master to replica full snapshot incremental big string flushdb wait restart and failover'() {
        given:
        if (!VeloServer.isJarExists()) {
            println 'velo jar not built, skip'
            expect:
            true
            return
        }

        def suffix = System.nanoTime()
        def masterDir = new File("/tmp/velo-repl-v2-e2e-master-${suffix}")
        def replicaDir = new File("/tmp/velo-repl-v2-e2e-replica-${suffix}")
        def replica2Dir = new File("/tmp/velo-repl-v2-e2e-replica2-${suffix}")

        VeloServer master = null
        VeloServer replica = null
        VeloServer replicaRestarted = null
        VeloServer replica2 = null
        Thread masterThread = null
        Thread replicaThread = null
        Thread replicaRestartedThread = null
        Thread replica2Thread = null
        Jedis masterJedis = null
        Jedis replicaJedis = null
        Jedis replica2Jedis = null

        master = new VeloServer('repl-v2-master')
                .randomPort()
                .dir(masterDir.absolutePath)
        master.arg('replicaAnnounceIp', HOST)
                .arg('replicaAnnouncePort', master.port)

        replica = new VeloServer('repl-v2-replica')
                .randomPort()
                .dir(replicaDir.absolutePath)
        replica.arg('replicaAnnounceIp', HOST)
                .arg('replicaAnnouncePort', replica.port)

        def replicaPort = replica.port

        masterThread = Thread.start {
            master.run()
        }
        replicaThread = Thread.start {
            replica.run()
        }

        masterJedis = connectJedis(master.port)
        replicaJedis = connectJedis(replicaPort)

        and: 'pre-populate Master with 50 short strings, empty string, hash/list/set/zset, 1 MiB big string, and an expired key'
        for (int i = 0; i < 50; i++) {
            assert masterJedis.set("short:${i}", "val-${i}") == 'OK'
        }
        assert masterJedis.set('empty:key', '') == 'OK'
        assert masterJedis.hset('hash:key', [f1: 'v1', f2: 'v2', f3: 'v3']) == 3L
        assert masterJedis.rpush('list:key', 'a', 'b', 'c') == 3L
        assert masterJedis.sadd('set:key', 'm1', 'm2', 'm3') == 3L
        assert masterJedis.zadd('zset:key', [z1: 1.5d, z2: 2.5d, z3: 3.5d]) == 3L

        // 1 MiB (CompressedValue.VALUE_MAX_LENGTH) exceeds bigStringNoCompressMinSize (256 KiB)
        // and spans 4 x 256 KiB BigStringStaging chunks during snapshot transfer.
        def bigPre = 'B' * (1024 * 1024)
        assert masterJedis.set('big:pre', bigPre) == 'OK'
        assert bigStringFilesIn(masterDir).size() >= 1

        assert masterJedis.psetex('expired:pre', 50L, 'ephemeral') == 'OK'
        Thread.sleep(150L)
        assert masterJedis.get('expired:pre') == null

        when: 'issue REPLICAOF on Replica'
        def slaveofResult = replicaJedis.slaveof(HOST, master.port)

        then: 'Replica transitions to slave with link up and ROLE agrees on both Master and Replica'
        slaveofResult == 'OK'
        waitUntil(60, 250L) {
            try {
                def info = replicaJedis.info('replication')
                if (!info.contains('role:slave') || !info.contains('master_link_status:up')
                        || !info.contains("master_port:${master.port}")) {
                    return false
                }
                def masterRole = masterJedis.role()
                def replicaRole = replicaJedis.role()
                if (masterRole.isEmpty() || masterRole[0] != 'master') {
                    return false
                }
                def connectedReplicas = masterRole[2] as List
                if (connectedReplicas.isEmpty()) {
                    return false
                }
                return replicaRole.size() >= 5 &&
                        replicaRole[0] == 'slave' &&
                        replicaRole[1] == HOST &&
                        ((replicaRole[2] as Number).intValue() == master.port) &&
                        replicaRole[3] == 'connected' &&
                        replicaJedis.get('short:0') == 'val-0'
            } catch (Exception ignored) {
                return false
            }
        }

        and: 'every pre-populated key matches byte-for-byte on Replica and expired key is absent'
        for (int i = 0; i < 50; i++) {
            assert replicaJedis.get("short:${i}") == "val-${i}"
        }
        replicaJedis.get('empty:key') == ''
        replicaJedis.hgetAll('hash:key') == [f1: 'v1', f2: 'v2', f3: 'v3']
        replicaJedis.lrange('list:key', 0, -1) == ['a', 'b', 'c']
        replicaJedis.smembers('set:key') == (['m1', 'm2', 'm3'] as Set<String>)
        replicaJedis.zscore('zset:key', 'z1') == 1.5d
        replicaJedis.zscore('zset:key', 'z2') == 2.5d
        replicaJedis.zscore('zset:key', 'z3') == 3.5d
        replicaJedis.get('big:pre') == bigPre
        replicaJedis.get('expired:pre') == null
        bigStringFilesIn(replicaDir).size() >= 1

        when: 'stream live incremental writes, deletion, and 900 KiB big string, then run WAIT on Master and Replica'
        // 900 KiB spans 4 chunks (3 x 256 KiB + 132 KiB) in FETCH_BATCH inline big-string streaming.
        def bigInc = 'C' * (900 * 1024)
        assert masterJedis.set('inc:1', 'one') == 'OK'
        assert masterJedis.set('inc:2', 'two') == 'OK'
        assert masterJedis.del('short:0') == 1L
        assert masterJedis.set('big:inc', bigInc) == 'OK'

        def waitStartMs = System.currentTimeMillis()
        def waitAcked = masterJedis.waitReplicas(1, 5_000L)
        def waitElapsedMs = System.currentTimeMillis() - waitStartMs

        String replicaWaitErr = null
        try {
            replicaJedis.waitReplicas(1, 1_000L)
        } catch (JedisDataException e) {
            replicaWaitErr = e.message
        }

        then: 'WAIT wakes up promptly via event-driven ack, Replica rejects WAIT, and incremental changes match'
        waitAcked >= 1L
        waitElapsedMs < 3_000L
        replicaWaitErr != null
        replicaWaitErr.contains('WAIT cannot be used with replica instances')
        replicaJedis.get('inc:1') == 'one'
        replicaJedis.get('inc:2') == 'two'
        replicaJedis.get('short:0') == null
        replicaJedis.get('big:inc') == bigInc
        bigStringFilesIn(replicaDir).size() >= 2

        when: 'FLUSHDB on Master followed by post-flush writes'
        def postFlushBig = 'F' * (300 * 1024)
        assert masterJedis.flushDB() == 'OK'
        assert masterJedis.set('post:flush', 'alive') == 'OK'
        assert masterJedis.set('post:flush:big', postFlushBig) == 'OK'

        then: 'Replica survives FLUSHDB with link still up, drops old keys, and receives post:flush and post:flush:big'
        waitUntil(40, 250L) {
            try {
                def info = replicaJedis.info('replication')
                info.contains('master_link_status:up') &&
                        replicaJedis.get('post:flush') == 'alive' &&
                        replicaJedis.get('post:flush:big') == postFlushBig &&
                        replicaJedis.get('short:1') == null &&
                        replicaJedis.get('big:pre') == null &&
                        replicaJedis.get('inc:1') == null
            } catch (Exception ignored) {
                false
            }
        }

        when: 'stop Replica cleanly preserving data dir, write on Master during downtime, then restart Replica on same port and data dir'
        def masterReplIdBeforeRestart = extractInfoField(masterJedis.info('replication'), 'master_replid')
        def replicaOffsetBeforeStop = Long.parseLong(extractInfoField(replicaJedis.info('replication'), 'slave_repl_offset'))
        def replicaBigFilesBeforeStop = bigStringFilesIn(replicaDir).collectEntries { f -> [(f.absolutePath): f.lastModified()] }
        assert !replicaBigFilesBeforeStop.isEmpty()

        replicaJedis.close()
        replicaJedis = null
        replica.stop()
        replicaThread.join(10_000)
        replica = null
        replicaThread = null

        def bigDowntime = 'D' * (600 * 1024)
        assert masterJedis.set('during:downtime', 'ok') == 'OK'
        assert masterJedis.set('during:downtime:big', bigDowntime) == 'OK'

        replicaRestarted = new VeloServer('repl-v2-replica-restarted')
                .port(replicaPort)
                .dir(replicaDir.absolutePath)
        replicaRestarted.arg('replicaAnnounceIp', HOST)
                .arg('replicaAnnouncePort', replicaPort)
        replicaRestartedThread = Thread.start {
            replicaRestarted.run()
        }
        replicaJedis = connectJedis(replicaPort)

        then: 'restarted Replica automatically reattaches via STABLE SLAVE and resumes incrementally without full snapshot flush'
        waitUntil(60, 250L) {
            try {
                def info = replicaJedis.info('replication')
                info.contains('role:slave') &&
                        info.contains('master_link_status:up') &&
                        info.contains("master_port:${master.port}") &&
                        extractInfoField(info, 'master_replid') == masterReplIdBeforeRestart &&
                        Long.parseLong(extractInfoField(info, 'slave_repl_offset')) > replicaOffsetBeforeStop &&
                        replicaJedis.get('post:flush') == 'alive' &&
                        replicaJedis.get('post:flush:big') == postFlushBig &&
                        replicaJedis.get('during:downtime') == 'ok' &&
                        replicaJedis.get('during:downtime:big') == bigDowntime
            } catch (Exception ignored) {
                false
            }
        }
        // Pre-restart big-string files remain untouched at their exact path & mtime, proving
        // incremental HI resume ran instead of a destructive FULL_SNAPSHOT flush.
        replicaBigFilesBeforeStop.every { String path, long mtime ->
            def f = new File(path)
            f.isFile() && f.lastModified() == mtime
        }
        bigStringFilesIn(replicaDir).size() >= 2

        when: 'promote Replica via REPLICAOF NO ONE, write on new Master2, and attach 3rd node Replica2'
        def promoteResult = replicaJedis.slaveofNoOne()

        then: 'promoted node is master with no-failover, new replId lineage, and accepts writes'
        promoteResult == 'OK'
        def promotedInfo = replicaJedis.info('replication')
        promotedInfo.contains('role:master')
        promotedInfo.contains('master_failover_state:no-failover')
        def newReplId = extractInfoField(promotedInfo, 'master_replid')
        newReplId != null
        newReplId != masterReplIdBeforeRestart
        replicaJedis.set('after:promote', 'yes') == 'OK'

        when: 'start 3rd node Replica2 and attach it to promoted Master2'
        replica2 = new VeloServer('repl-v2-replica2')
                .randomPort()
                .dir(replica2Dir.absolutePath)
        replica2.arg('replicaAnnounceIp', HOST)
                .arg('replicaAnnouncePort', replica2.port)
        replica2Thread = Thread.start {
            replica2.run()
        }
        replica2Jedis = connectJedis(replica2.port)
        def replica2Slaveof = replica2Jedis.slaveof(HOST, replicaPort)

        then: 'Replica2 replicates post-promotion and pre-promotion keys under the new replId lineage'
        replica2Slaveof == 'OK'
        waitUntil(60, 250L) {
            try {
                def info = replica2Jedis.info('replication')
                info.contains('role:slave') &&
                        info.contains('master_link_status:up') &&
                        info.contains("master_port:${replicaPort}") &&
                        extractInfoField(info, 'master_replid') == newReplId &&
                        replica2Jedis.get('after:promote') == 'yes' &&
                        replica2Jedis.get('post:flush') == 'alive' &&
                        replica2Jedis.get('during:downtime') == 'ok' &&
                        replica2Jedis.get('during:downtime:big') == bigDowntime
            } catch (Exception ignored) {
                false
            }
        }

        cleanup:
        masterJedis?.close()
        replicaJedis?.close()
        replica2Jedis?.close()
        replica2?.stop()
        replicaRestarted?.stop()
        replica?.stop()
        master?.stop()
        replica2Thread?.join(5_000)
        replicaRestartedThread?.join(5_000)
        replicaThread?.join(5_000)
        masterThread?.join(5_000)
        deletePropertiesFile(master?.port)
        deletePropertiesFile(replicaPort)
        deletePropertiesFile(replica2?.port)
        masterDir?.deleteDir()
        replicaDir?.deleteDir()
        replica2Dir?.deleteDir()
    }

    def 'test three node dual role migration live relay and cutover'() {
        given:
        if (!VeloServer.isJarExists()) {
            println 'velo jar not built, skip'
            expect:
            true
            return
        }

        def suffix = System.nanoTime()
        def sourceDir = new File("/tmp/velo-repl-v2-mig-source-${suffix}")
        def targetDir = new File("/tmp/velo-repl-v2-mig-target-${suffix}")
        def downstreamDir = new File("/tmp/velo-repl-v2-mig-downstream-${suffix}")

        VeloServer source = null
        VeloServer target = null
        VeloServer downstream = null
        Thread sourceThread = null
        Thread targetThread = null
        Thread downstreamThread = null
        Jedis sourceJedis = null
        Jedis targetJedis = null
        Jedis downstreamJedis = null

        source = new VeloServer('repl-v2-mig-source')
                .randomPort()
                .dir(sourceDir.absolutePath)
        source.arg('replicaAnnounceIp', HOST)
                .arg('replicaAnnouncePort', source.port)

        target = new VeloServer('repl-v2-mig-target')
                .randomPort()
                .dir(targetDir.absolutePath)
        target.arg('replicaAnnounceIp', HOST)
                .arg('replicaAnnouncePort', target.port)
                .arg('clusterEnabled', true)

        downstream = new VeloServer('repl-v2-mig-downstream')
                .randomPort()
                .dir(downstreamDir.absolutePath)
        downstream.arg('replicaAnnounceIp', HOST)
                .arg('replicaAnnouncePort', downstream.port)

        sourceThread = Thread.start {
            source.run()
        }
        targetThread = Thread.start {
            target.run()
        }
        downstreamThread = Thread.start {
            downstream.run()
        }

        sourceJedis = connectJedis(source.port)
        targetJedis = connectJedis(target.port)
        downstreamJedis = connectJedis(downstream.port)

        and: 'configure Target cluster topology so Target owns slot 0 with Downstream registered as its replica'
        def targetNodeId = 'target-node-0'
        def downstreamNodeId = 'downstream-node-0'
        def nodesArgs = [
                "${targetNodeId} ${HOST} ${target.port} master - 0-16383",
                "${downstreamNodeId} ${HOST} ${downstream.port} slave ${targetNodeId}",
        ].join('\n')
        assert sendStatus(targetJedis, 'clusterx', 'setnodes', nodesArgs, '1') == 'OK'

        and: 'pre-populate Source with mig:pre:1 and a 1 MB big string mig:pre:big'
        def migPreBig = 'M' * (1024 * 1024)
        assert sourceJedis.set('mig:pre:1', 'pre-val-1') == 'OK'
        assert sourceJedis.set('mig:pre:big', migPreBig) == 'OK'

        and: 'attach Downstream as replica of Target, write target:old on Target, and verify Downstream replicates it'
        assert downstreamJedis.slaveof(HOST, target.port) == 'OK'
        assert targetJedis.set('target:old', 'old-target-val') == 'OK'
        assert waitUntil(60, 250L) {
            try {
                def info = downstreamJedis.info('replication')
                info.contains('role:slave') &&
                        info.contains('master_link_status:up') &&
                        downstreamJedis.get('target:old') == 'old-target-val'
            } catch (Exception ignored) {
                false
            }
        }

        when: 'start dual-role migration on Target slot 0 pulling from Source'
        def migrateFromReply = sendStatus(targetJedis, 'manage', 'slot', '0', 'migrate_from', HOST, source.port.toString(), 'force')

        then: 'Target snapshots Source, rebases downstream SeqBinlog, and BOTH Target and Downstream drop target:old and receive mig:pre:1 and 1 MB mig:pre:big'
        migrateFromReply == 'OK'
        waitUntil(60, 250L) {
            try {
                targetJedis.get('target:old') == null &&
                        targetJedis.get('mig:pre:1') == 'pre-val-1' &&
                        targetJedis.get('mig:pre:big') == migPreBig &&
                        downstreamJedis.info('replication').contains('master_link_status:up') &&
                        downstreamJedis.get('target:old') == null &&
                        downstreamJedis.get('mig:pre:1') == 'pre-val-1' &&
                        downstreamJedis.get('mig:pre:big') == migPreBig
            } catch (Exception ignored) {
                false
            }
        }
        bigStringFilesIn(targetDir).size() >= 1
        bigStringFilesIn(downstreamDir).size() >= 1

        when: 'while still dual-role, write live key, 1 MB big string, FLUSHDB, then post-flush key and 600 KB big string on Source'
        def migLiveBig = 'L' * (1024 * 1024)
        def migPostBig = 'P' * (600 * 1024)
        assert sourceJedis.set('mig:live:1', 'live-val-1') == 'OK'
        assert sourceJedis.set('mig:live:big', migLiveBig) == 'OK'

        assert waitUntil(60, 250L) {
            try {
                targetJedis.get('mig:live:1') == 'live-val-1' &&
                        targetJedis.get('mig:live:big') == migLiveBig &&
                        downstreamJedis.get('mig:live:1') == 'live-val-1' &&
                        downstreamJedis.get('mig:live:big') == migLiveBig
            } catch (Exception ignored) {
                false
            }
        }

        assert sourceJedis.flushDB() == 'OK'
        assert sourceJedis.set('mig:post:flush', 'post-flush-val') == 'OK'
        assert sourceJedis.set('mig:post:big', migPostBig) == 'OK'

        then: 'BOTH Target and Downstream survive FLUSHDB and receive mig:post:flush and 600 KB mig:post:big while Downstream stays connected'
        waitUntil(60, 250L) {
            try {
                targetJedis.get('mig:live:1') == null &&
                        targetJedis.get('mig:post:flush') == 'post-flush-val' &&
                        targetJedis.get('mig:post:big') == migPostBig &&
                        downstreamJedis.info('replication').contains('master_link_status:up') &&
                        downstreamJedis.get('mig:live:1') == null &&
                        downstreamJedis.get('mig:post:flush') == 'post-flush-val' &&
                        downstreamJedis.get('mig:post:big') == migPostBig
            } catch (Exception ignored) {
                false
            }
        }

        when: 'cutover on Target via CLUSTERX SETSLOT (detaches upstream while preserving downstream and binlog continuity)'
        assert waitUntil(60, 250L) {
            try {
                sendStatus(targetJedis, 'clusterx', 'setslot', '0', 'node', targetNodeId, '2') == 'OK'
            } catch (Exception ignored) {
                false
            }
        }
        def afterCutoverWrite = targetJedis.set('after:cutover', 'ok')

        then: 'Target accepts direct writes and Downstream seamlessly receives after:cutover without losing prior migrated data'
        afterCutoverWrite == 'OK'
        waitUntil(40, 250L) {
            try {
                downstreamJedis.info('replication').contains('master_link_status:up') &&
                        downstreamJedis.get('after:cutover') == 'ok' &&
                        downstreamJedis.get('mig:post:flush') == 'post-flush-val' &&
                        downstreamJedis.get('mig:post:big') == migPostBig
            } catch (Exception ignored) {
                false
            }
        }

        cleanup:
        sourceJedis?.close()
        targetJedis?.close()
        downstreamJedis?.close()
        downstream?.stop()
        target?.stop()
        source?.stop()
        downstreamThread?.join(5_000)
        targetThread?.join(5_000)
        sourceThread?.join(5_000)
        deletePropertiesFile(source?.port)
        deletePropertiesFile(target?.port)
        deletePropertiesFile(downstream?.port)
        sourceDir?.deleteDir()
        targetDir?.deleteDir()
        downstreamDir?.deleteDir()
    }

    private static Jedis connectJedis(int port) {
        long deadline = System.currentTimeMillis() + 60_000L
        Exception lastErr = null
        while (System.currentTimeMillis() < deadline) {
            Jedis jedis = null
            try {
                jedis = new Jedis(HOST, port, JEDIS_TIMEOUT_MILLIS)
                if (jedis.ping() == 'PONG') {
                    return jedis
                }
                jedis.close()
            } catch (Exception e) {
                lastErr = e
                jedis?.close()
                Thread.sleep(250L)
            }
        }
        throw new AssertionError("Timed out connecting to Velo on ${HOST}:${port}, lastErr=${lastErr}")
    }

    private static String sendStatus(Jedis jedis, String cmd, String... args) {
        def rawArgs = args.collect { it.getBytes(StandardCharsets.UTF_8) } as byte[][]
        def reply = jedis.sendCommand(new ExtendProtocolCommand(cmd), rawArgs)
        if (reply instanceof byte[]) {
            return new String(reply as byte[], StandardCharsets.UTF_8)
        }
        return String.valueOf(reply)
    }

    private static String extractInfoField(String info, String fieldName) {
        if (info == null) {
            return null
        }
        def prefix = fieldName + ':'
        for (def line : info.readLines()) {
            def trimmed = line.trim()
            if (trimmed.startsWith(prefix)) {
                return trimmed.substring(prefix.length())
            }
        }
        return null
    }

    private static boolean waitUntil(int retryCount = 40, long sleepMillis = 250L, Closure<Boolean> condition) {
        for (int i = 0; i < retryCount; i++) {
            if (condition.call()) {
                return true
            }
            Thread.sleep(sleepMillis)
        }
        return false
    }

    private static void deletePropertiesFile(Integer port) {
        if (port != null && port > 0) {
            new File("velo-port${port}.properties").delete()
        }
    }

    private static List<File> bigStringFilesIn(File dataDir) {
        List<File> result = []
        if (dataDir == null || !dataDir.exists()) {
            return result
        }
        dataDir.eachDirRecurse { File d ->
            if (d.name == 'big-string') {
                d.eachFileRecurse { File f ->
                    if (f.isFile() && !f.name.endsWith('.tmp')) {
                        result << f
                    }
                }
            }
        }
        result
    }
}
