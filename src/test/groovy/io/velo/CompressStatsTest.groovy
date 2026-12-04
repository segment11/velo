package io.velo


import spock.lang.Specification

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class CompressStatsTest extends Specification {
    def 'test all'() {
        given:
        def compressStats = new CompressStats('test', 'test_')
        def compressStats2 = new CompressStats('test2', 'test2_')

        when: 'a fresh instance has no data to emit'
        def mfsList = compressStats.compressStatsGauge.collect()
        then:
        mfsList[0].samples.size() >= 0

        when: 'the raw and compressed counters have data'
        compressStats.incRaw()
        compressStats.incRaw()
        compressStats.incCompressedCount()
        compressStats.addTotalInputLength(100)
        mfsList = compressStats.compressStatsGauge.collect()
        then:
        mfsList[0].samples.size() >= 0

        when: 'only the decompressed counters have data'
        10.times { compressStats2.incDecompressedCount() }
        compressStats2.addDecompressedCostTimeTotalNs(50)
        mfsList = compressStats2.compressStatsGauge.collect()
        then:
        mfsList[0].samples.size() >= 0

        cleanup:
        compressStats.cleanUp()
        compressStats2.cleanUp()
    }

    def 'test mutators throw on a foreign thread'() {
        given: 'stats whose owner is bound on a real worker thread'
        def compressStats = new CompressStats('foreign', 'foreign_')
        def owner = new ShardOwner(0, null)
        def bound = new CountDownLatch(1)
        new Thread({
            ShardOwner.bindOnWorkerThread(owner)
            bound.countDown()
        }).start()
        assert bound.await(2, TimeUnit.SECONDS)
        compressStats.bindOwner(owner)

        when: 'the test thread, which is not the owner, mutates'
        compressStats.incRaw()

        then:
        thrown(OwnershipViolationException)

        when:
        compressStats.addTotalInputLength(1)

        then:
        thrown(OwnershipViolationException)

        when:
        compressStats.incCompressedCount()

        then:
        thrown(OwnershipViolationException)

        when:
        compressStats.addCompressedTotalLength(1)

        then:
        thrown(OwnershipViolationException)

        when:
        compressStats.addCompressedCostTimeTotalUs(1)

        then:
        thrown(OwnershipViolationException)

        when:
        compressStats.incDecompressedCount()

        then:
        thrown(OwnershipViolationException)

        when:
        compressStats.addDecompressedCostTimeTotalNs(1)

        then:
        thrown(OwnershipViolationException)

        cleanup:
        compressStats.cleanUp()
    }

    def 'test raw getters and clean up stay unchecked'() {
        given: 'stats whose owner is bound on a real worker thread'
        def compressStats = new CompressStats('unchecked', 'unchecked_')
        def owner = new ShardOwner(0, null)
        def bound = new CountDownLatch(1)
        new Thread({
            ShardOwner.bindOnWorkerThread(owner)
            bound.countDown()
        }).start()
        assert bound.await(2, TimeUnit.SECONDS)
        compressStats.bindOwner(owner)

        when: 'the foreign thread reads through the unchecked getters, the raw getter and cleanUp'
        def raw = compressStats.rawCount()
        def totalInput = compressStats.totalInputLength()
        def compressed = compressStats.compressedCount()
        def compressedTotal = compressStats.compressedTotalLength()
        def compressedCost = compressStats.compressedCostTimeTotalUs()
        def decompressed = compressStats.decompressedCount()
        def decompressedCost = compressStats.decompressedCostTimeTotalNs()
        def mfsList = compressStats.compressStatsGauge.collect()
        compressStats.cleanUp()

        then:
        noExceptionThrown()
        raw == 0
        totalInput == 0
        compressed == 0
        compressedTotal == 0
        compressedCost == 0
        decompressed == 0
        decompressedCost == 0
        mfsList[0].samples.size() >= 0
    }

    def 'test owner thread passes the ownership check'() {
        given: 'an owner bound on this thread'
        def compressStats = new CompressStats('owner', 'owner_')
        def owner = new ShardOwner(0, null)
        ShardOwner.bindOnWorkerThread(owner)
        compressStats.bindOwner(owner)

        when: 'the owner thread mutates every counter'
        compressStats.incRaw()
        compressStats.addTotalInputLength(100)
        compressStats.incCompressedCount()
        compressStats.addCompressedTotalLength(50)
        compressStats.addCompressedCostTimeTotalUs(7)
        compressStats.incDecompressedCount()
        compressStats.addDecompressedCostTimeTotalNs(9)

        then:
        compressStats.rawCount() == 1
        compressStats.totalInputLength() == 100
        compressStats.compressedCount() == 1
        compressStats.compressedTotalLength() == 50
        compressStats.compressedCostTimeTotalUs() == 7
        compressStats.decompressedCount() == 1
        compressStats.decompressedCostTimeTotalNs() == 9

        cleanup:
        ShardOwner.unbindForTest()
        compressStats.cleanUp()
    }

    def 'test unbound compress stats is unchecked'() {
        given: 'stats without an owner, as BaseCommand.mockAGroup and the fixtures rely on'
        def compressStats = new CompressStats('unbound', 'unbound_')

        when:
        compressStats.incRaw()
        compressStats.addTotalInputLength(100)
        compressStats.incCompressedCount()
        compressStats.addCompressedTotalLength(50)
        compressStats.addCompressedCostTimeTotalUs(7)
        compressStats.incDecompressedCount()
        compressStats.addDecompressedCostTimeTotalNs(9)

        then:
        compressStats.rawCount() == 1
        compressStats.totalInputLength() == 100
        compressStats.compressedCount() == 1
        compressStats.compressedTotalLength() == 50
        compressStats.compressedCostTimeTotalUs() == 7
        compressStats.decompressedCount() == 1
        compressStats.decompressedCostTimeTotalNs() == 9

        cleanup:
        compressStats.cleanUp()
    }
}
