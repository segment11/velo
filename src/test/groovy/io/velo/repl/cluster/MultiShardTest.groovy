package io.velo.repl.cluster

import java.nio.file.Files
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

import spock.lang.Specification

import io.velo.ConfForGlobal
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest

class MultiShardTest extends Specification {
    def 'test shard lookup by slot'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def multiShard = localPersist.getMultiShard()

        when:
        multiShard.mySelfShard().multiSlotRange.addSingle(0, 8191)
        then:
        multiShard.mySelfShard() == multiShard.shards[0]
        multiShard.getShardBySlot(0) == multiShard.shards[0]
        multiShard.getShardBySlot(8191) == multiShard.shards[0]
        multiShard.getShardBySlot(8192) == null

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test all'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance

        and:
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def multiShard = new MultiShard(Consts.persistDir)

        expect:
        MultiShard.isToClientSlotSkip(1)
        !MultiShard.isToClientSlotSkip(0)
        MultiShard.asInnerSlotByToClientSlot(0) == 0
        MultiShard.asInnerSlotByToClientSlot(1) == 0

        when:
        multiShard.shards << new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7380)])
        multiShard.saveMeta()
        def epochBefore = multiShard.getClusterMyEpoch()
        multiShard.updateClusterVersion(0)
        def epochAfter1 = multiShard.getClusterMyEpoch()
        multiShard.updateClusterVersion(1)
        def epochAfter2 = multiShard.getClusterMyEpoch()
        then:
        multiShard.clusterCurrentEpoch == 1
        epochAfter1 - epochBefore == 1
        epochAfter2 - epochAfter1 == 1

        when:
        multiShard.shards[0].nodes[0].mySelf = false
        multiShard.shards[1].nodes[0].mySelf = true
        then:
        multiShard.mySelfShard() == multiShard.shards[1]

        when:
        multiShard.shards[1].nodes[0].mySelf = false
        then:
        multiShard.mySelfShard() == null

        when:
        def multiShard2 = new MultiShard(Consts.persistDir)
        then:
        multiShard2.shards.size() == 2

        when:
        multiShard2.refreshAllShards(multiShard.shards, 1)
        then:
        multiShard2.shards.size() == 2
        multiShard2.clusterCurrentEpoch == 1
        multiShard2.clusterMyEpoch > 0

        when:
        multiShard.shards.clear()
        multiShard.shards << new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7380)])
        then:
        multiShard.firstToClientSlot() == null
        multiShard.lastToClientSlot() == null
        multiShard.nextToClientSlot(0) == null

        when:
        multiShard.shards[0].multiSlotRange.addSingle(1024, 2047)
        then:
        multiShard.firstToClientSlot() == 1024
        multiShard.lastToClientSlot() == 2047
        multiShard.nextToClientSlot(0) == 1024
        multiShard.nextToClientSlot(1024) == null

        when:
        multiShard.shards << new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7381)])
        multiShard.shards << new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7382)])
        multiShard.shards[1].multiSlotRange.addSingle(2048, 3071)
        multiShard.shards[2].multiSlotRange.addSingle(0, 1023)
        then:
        multiShard.firstToClientSlot() == 0
        multiShard.lastToClientSlot() == 3071
        multiShard.nextToClientSlot(1024) == 2048

        when:
        // shards inserted in non-slot order: first shard's begin > second shard's begin
        // nextToClientSlot must return the minimum first-slot > input, not the first match
        multiShard.shards.clear()
        multiShard.shards << new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7390)])
        multiShard.shards << new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7391)])
        multiShard.shards << new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7392)])
        multiShard.shards[0].multiSlotRange.addSingle(2048, 3071)
        multiShard.shards[1].multiSlotRange.addSingle(512, 1023)
        multiShard.shards[2].multiSlotRange.addSingle(1024, 2047)
        then:
        multiShard.firstToClientSlot() == 512
        multiShard.nextToClientSlot(0) == 512

        when:
        multiShard.reset(false)
        multiShard.reset(true)
        then:
        multiShard.clusterMyEpoch == 0
        multiShard.clusterCurrentEpoch == 0

        cleanup:
        multiShard?.close()
        multiShard2?.close()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test cluster version rejects stale updates'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def multiShard = new MultiShard(Consts.persistDir)
        multiShard.shards << new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7380)])

        when: 'advance the epoch to 5'
        multiShard.updateClusterVersion(5)
        then:
        multiShard.clusterCurrentEpoch == 5

        when: 'a stale (lower) version is ignored'
        multiShard.updateClusterVersion(3)
        then:
        multiShard.clusterCurrentEpoch == 5

        when: 'an equal version is accepted as an idempotent no-op (epoch unchanged)'
        multiShard.updateClusterVersion(5)
        then:
        multiShard.clusterCurrentEpoch == 5

        when: 'version 0 leaves the epoch unchanged but still bumps my epoch (persist)'
        def myEpochBefore = multiShard.clusterMyEpoch
        multiShard.updateClusterVersion(0)
        then:
        multiShard.clusterCurrentEpoch == 5
        multiShard.clusterMyEpoch == myEpochBefore + 1

        when: 'a newer version is applied'
        multiShard.updateClusterVersion(6)
        then:
        multiShard.clusterCurrentEpoch == 6

        when: 'refreshAllShards with a stale version is rejected and shards are unchanged'
        def sizeBefore = multiShard.shards.size()
        def other = [new Shard(nodes: [new Node(master: true, host: 'localhost', port: 9999)])] as ArrayList<Shard>
        def refreshedStale = multiShard.refreshAllShards(other, 4)
        then:
        !refreshedStale
        multiShard.clusterCurrentEpoch == 6
        multiShard.shards.size() == sizeBefore

        when: 'refreshAllShards with a newer version applies the new shard list'
        def refreshedNew = multiShard.refreshAllShards(other, 7)
        then:
        refreshedNew
        multiShard.clusterCurrentEpoch == 7
        multiShard.shards.size() == 1
        multiShard.shards[0].nodes[0].port == 9999

        cleanup:
        multiShard?.close()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test reset persists zero epochs, saveMeta failure does not bump epoch, and concurrent reads are safe'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        ConfForGlobal.netListenAddress = 'localhost:7379'
        def tmpDir = Files.createTempDirectory('multishard-p1-').toFile()
        def multiShard = new MultiShard(tmpDir)
        multiShard.updateClusterVersion(5)

        when: 'reset(true) persists zeroed epochs to nodes.json'
        multiShard.reset(true)
        def reloadedAfterReset = new MultiShard(tmpDir)
        then:
        multiShard.clusterMyEpoch == 0
        multiShard.clusterCurrentEpoch == 0
        reloadedAfterReset.clusterMyEpoch == 0
        reloadedAfterReset.clusterCurrentEpoch == 0

        when: 'saveMeta fails due to IO error: clusterMyEpoch and previous nodes.json are preserved'
        def validBefore = new File(tmpDir, MultiShard.metaFileName).text
        def myEpochBefore = multiShard.clusterMyEpoch
        def currentEpochBefore = multiShard.clusterCurrentEpoch
        def tmpBlocker = new File(tmpDir, MultiShard.metaFileName + '.tmp')
        assert tmpBlocker.mkdir()
        boolean saveThrew = false
        try {
            multiShard.updateClusterVersion(9)
        } catch (IOException ignored) {
            saveThrew = true
        } finally {
            tmpBlocker.deleteDir()
        }
        then:
        saveThrew
        multiShard.clusterMyEpoch == myEpochBefore
        multiShard.clusterCurrentEpoch == currentEpochBefore
        new File(tmpDir, MultiShard.metaFileName).text == validBefore

        when: 'concurrent refreshAllShards/reset and slot lookup readers never throw'
        def stop = new AtomicBoolean(false)
        def failure = new AtomicReference<Throwable>()
        def ready = new CountDownLatch(2)

        def reader = Thread.start {
            ready.countDown()
            try {
                while (!stop.get() && failure.get() == null) {
                    multiShard.getShardBySlot(0)
                    multiShard.mySelfShard()
                    multiShard.firstToClientSlot()
                    multiShard.lastToClientSlot()
                    multiShard.nextToClientSlot(0)
                }
            } catch (Throwable t) {
                failure.compareAndSet(null, t)
            }
        }

        ready.countDown()
        ready.await(5, TimeUnit.SECONDS)
        for (int i = 1; i <= 30 && failure.get() == null; i++) {
            def s1 = new Shard(nodes: [new Node(master: true, mySelf: true, host: 'localhost', port: 7379)])
            s1.multiSlotRange.addSingle(0, 8191)
            def s2 = new Shard(nodes: [new Node(master: true, host: 'localhost', port: 7380)])
            s2.multiSlotRange.addSingle(8192, 16383)
            multiShard.refreshAllShards([s1, s2] as ArrayList<Shard>, i)
        }
        stop.set(true)
        reader.join(5000)

        then:
        failure.get() == null
        multiShard.clusterCurrentEpoch == 30

        cleanup:
        multiShard?.close()
        reloadedAfterReset?.close()
        tmpDir?.deleteDir()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }
}
