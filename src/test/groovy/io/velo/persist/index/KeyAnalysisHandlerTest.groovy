package io.velo.persist.index

import java.nio.ByteBuffer
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

import io.activej.config.Config
import io.activej.eventloop.Eventloop
import io.activej.reactor.schedule.ScheduledPriorityQueue
import spock.lang.Specification

import io.velo.ConfForGlobal
import io.velo.persist.Consts

class KeyAnalysisHandlerTest extends Specification {
    def 'test clean up unregisters metrics collector'() {
        given:
        KeyAnalysisHandler.keyAnalysisGauge.clearRawGetterList()
        def keyDir = new File(Consts.persistDir, 'keys-for-analysis')
        if (!keyDir.exists()) {
            keyDir.mkdirs()
        }

        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }

        def keyAnalysisHandler = new KeyAnalysisHandler(keyDir, eventloop, Config.create())
        boolean cleaned = false

        expect:
        KeyAnalysisHandler.keyAnalysisGauge.rawGetterList.size() == 1

        when:
        keyAnalysisHandler.cleanUp()
        cleaned = true

        then:
        KeyAnalysisHandler.keyAnalysisGauge.rawGetterList.size() == 0

        cleanup:
        if (keyAnalysisHandler != null && !cleaned) {
            keyAnalysisHandler.cleanUp()
        }
        KeyAnalysisHandler.keyAnalysisGauge.clearRawGetterList()
        eventloop.breakEventloop()
    }

    def 'test add count increments for sampled add events'() {
        given:
        def keyDir = new File(Consts.persistDir, 'keys-for-analysis')
        if (!keyDir.exists()) {
            keyDir.mkdirs()
        }

        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }

        // 100% sampling, enough budget to count repeated add events
        ConfForGlobal.keyAnalysisNumberPercent = 100
        ConfForGlobal.estimateKeyNumber = 20
        def keyAnalysisHandler = new KeyAnalysisHandler(keyDir, eventloop, Config.create())

        when: 'write the same key 10 times'
        int valueLen = 10 << 8
        10.times {
            keyAnalysisHandler.addKey('hot:key', valueLen)
            Thread.sleep(20)
        }
        Thread.sleep(500)

        and: 'write a different new key'
        keyAnalysisHandler.addKey('new:key', valueLen)
        Thread.sleep(500)

        and:
        def metrics = KeyAnalysisHandler.keyAnalysisGauge.collect()
        def samples = metrics[0].samples

        then: 'addCount should count sampled add events, including rewrites'
        samples.find { it.name == 'key_analysis_add_count' }.value == 11
        !keyAnalysisHandler.isKeyAnalysisNumberFull

        cleanup:
        keyAnalysisHandler.flushdb()
        Thread.sleep(1000)
        keyAnalysisHandler.cleanUp()
        Thread.sleep(1000)
        KeyAnalysisHandler.keyAnalysisGauge.clearRawGetterList()
        eventloop.breakEventloop()
    }

    def 'test add key sampling counter loses no increment across slot workers'() {
        given: '1% sampling with a budget far above the expected sample count'
        def keyDir = new File(Consts.persistDir, 'keys-for-analysis')
        if (!keyDir.exists()) {
            keyDir.mkdirs()
        }

        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }

        ConfForGlobal.keyAnalysisNumberPercent = 1
        ConfForGlobal.estimateKeyNumber = 1_000_000L
        def keyAnalysisHandler = new KeyAnalysisHandler(keyDir, eventloop, Config.create())

        when: '4 slot workers call addKey 100 000 times each'
        int callsPerThread = 100_000
        def workers = (1..4).collect {
            Thread.start {
                callsPerThread.times {
                    keyAnalysisHandler.addKey('hot:key', 10 << 8)
                }
            }
        }
        workers*.join()
        // the eventloop is fifo, when the barrier ran every submitted write ran too
        // the eventloop is fifo, when the barrier ran every submitted write ran too
        def barrier = new CountDownLatch(1)
        eventloop.execute { barrier.countDown() }
        barrier.await(30, TimeUnit.SECONDS)

        then: 'exactly 1% of the calls are sampled, no increment of the sampling counter is lost'
        keyAnalysisHandler.addCount == 4 * callsPerThread / 100
        !keyAnalysisHandler.isKeyAnalysisNumberFull

        cleanup:
        keyAnalysisHandler.flushdb()
        Thread.sleep(1000)
        keyAnalysisHandler.cleanUp()
        Thread.sleep(1000)
        KeyAnalysisHandler.keyAnalysisGauge.clearRawGetterList()
        ConfForGlobal.keyAnalysisNumberPercent = 1
        ConfForGlobal.estimateKeyNumber = 1_000_000L
        eventloop.breakEventloop()
    }

    def 'test all'() {
        given:
        def keyDir = new File(Consts.persistDir, 'keys-for-analysis')
        if (!keyDir.exists()) {
            keyDir.mkdirs()
        }

        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }

        ConfForGlobal.keyAnalysisNumberPercent = 50
        ConfForGlobal.estimateKeyNumber = 20
        def keyAnalysisHandler = new KeyAnalysisHandler(keyDir, eventloop, Config.create())
        def innerTask = keyAnalysisHandler.innerTask

        expect:
        keyAnalysisHandler.topKPrefixCounts.get().size() == 0

        when:
        keyAnalysisHandler.resetInnerTask(Config.create())
        keyAnalysisHandler.run()
        then:
        keyAnalysisHandler.innerTask != innerTask

        when:
        int valueBytesInit = 10 << 8
        10.times {
            def kk = 'key:' + (it.toString().padLeft(12, '0'))
            keyAnalysisHandler.addKey(kk, valueBytesInit)
            Thread.sleep(10)
            keyAnalysisHandler.addKey(kk, valueBytesInit)
            Thread.sleep(10)
        }
        // full
        def kk11 = 'key:000000000011'
        keyAnalysisHandler.addKey(kk11, valueBytesInit)

        keyAnalysisHandler.removeKey('key:000000000000')
        keyAnalysisHandler.removeKey('key:000000000001')
        Thread.sleep(2000)
        def metrics = KeyAnalysisHandler.keyAnalysisGauge.collect()
        def samples = metrics[0].samples
        then:
        samples.size() == 2
        samples.find { it.name == 'key_analysis_add_count' }.value == 10
        samples.find { it.name == 'key_analysis_all_key_count' }.value == 8

        when:
        keyAnalysisHandler.innerTask.doMyTaskSkipTimes = 0
        def isAnalysisEnd = keyAnalysisHandler.innerTask.doMyTask()
        then:
        isAnalysisEnd
        keyAnalysisHandler.innerTask.doMyTaskSkipTimes > 0

        when:
        int iterateKeyCount = 0
        def f = keyAnalysisHandler.iterateKeys(null, 10, true, { bb, valueLength ->
            println new String(bb) + ': ' + valueLength
            iterateKeyCount++
        })
        f.get()
        then:
        iterateKeyCount == 8

        when:
        def pattern2 = ~/key:.+/
        def f2 = keyAnalysisHandler.prefixMatch('key:', pattern2, 10)
        def keyList = f2.get()
        then:
        keyList.size() == 8

        when:
        def f3 = keyAnalysisHandler.prefixMatch('key:', pattern2, 5)
        def keyList3 = f3.get()
        then:
        keyList3.size() == 5

        when:
        def f4 = keyAnalysisHandler.prefixMatch('key:000000000002', pattern2, 5)
        def keyList4 = f4.get()
        then:
        keyList4.size() == 1

        // test filter keys
        when:
        def f5 = keyAnalysisHandler.filterKeys(null, 5,
                key -> {
                    true
                }, valueBytesAsInt -> {
            true
        })
        def keyList5 = f5.get()
        then:
        keyList5.size() == 5

        when:
        // exclude
        def f6 = keyAnalysisHandler.filterKeys('key:000000000008'.bytes, 5,
                key -> {
                    true
                }, valueBytesAsInt -> {
            true
        })
        def keyList6 = f6.get()
        then:
        keyList6.size() == 1

        when:
        def bytes = new byte[2 + 4 + 4 + 2 + 4 + 4]
        def buffer = ByteBuffer.wrap(bytes)
        buffer.putShort((short) 4)
        buffer.put('1234'.bytes)
        buffer.putInt(1)
        buffer.putShort((short) 4)
        buffer.put('4321'.bytes)
        buffer.putInt(1)
        def f7 = keyAnalysisHandler.addBatch(bytes)
        def resultF7 = f7.get()
        then:
        resultF7.keyCount() == 2
        resultF7.lastKeyBytes() == '4321'.bytes

        when:
        def f8 = keyAnalysisHandler.flushdb()
        f8.get()
        f5 = keyAnalysisHandler.filterKeys(null, 5,
                key -> {
                    true
                }, valueBytesAsInt -> {
            true
        })
        keyList5 = f5.get()
        then:
        keyList5.size() == 0

        cleanup:
        keyAnalysisHandler.flushdb()
        Thread.sleep(1000)
        keyAnalysisHandler.cleanUp()
        Thread.sleep(1000)
        eventloop.breakEventloop()
    }

    def 'test constructor arms scheduler via eventloop execute instead of mutating scheduled queue cross thread'() {
        given:
        KeyAnalysisHandler.keyAnalysisGauge.clearRawGetterList()
        def keyDir = new File(Consts.persistDir, 'keys-for-analysis-arm')
        keyDir.deleteDir()
        keyDir.mkdirs()

        def eventloop = Eventloop.builder()
                .withThreadName('test-key-analysis-arm-foreign')
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        eventloop.keepAlive(true)

        when: 'constructed from a foreign thread while eventloop is not on this thread'
        def keyAnalysisHandler = new KeyAnalysisHandler(keyDir, eventloop, Config.create())

        then: 'the reactor scheduled queue is untouched until the reactor thread runs the handoff'
        reactorScheduledTaskCount(eventloop) == 0

        cleanup:
        if (keyAnalysisHandler != null) {
            keyAnalysisHandler.cleanUp()
        }
        KeyAnalysisHandler.keyAnalysisGauge.clearRawGetterList()
        keyDir.deleteDir()
    }

    private static int reactorScheduledTaskCount(Eventloop eventloop) {
        var field = Eventloop.getDeclaredField('scheduledTasks')
        field.setAccessible(true)
        return ((ScheduledPriorityQueue) field.get(eventloop)).size()
    }

    def 'test null pattern prefix match idempotent clean up and post clean up safety'() {
        given:
        KeyAnalysisHandler.keyAnalysisGauge.clearRawGetterList()
        def keyDir = new File(Consts.persistDir, 'keys-for-analysis-p1')
        keyDir.deleteDir()
        keyDir.mkdirs()

        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(10))
                .build()
        eventloop.keepAlive(true)
        def loopThread = Thread.start {
            eventloop.run()
        }

        def handler = new KeyAnalysisHandler(keyDir, eventloop, Config.create())

        when: 'addBatch writes keys and prefixMatch is called with null pattern'
        def batchBytes = new byte[(2 + 5 + 4) * 2]
        def buf = ByteBuffer.wrap(batchBytes)
        buf.putShort((short) 5)
        buf.put('pfx:a'.bytes)
        buf.putInt(10)
        buf.putShort((short) 5)
        buf.put('pfx:b'.bytes)
        buf.putInt(20)
        def addResult = handler.addBatch(batchBytes).get(5, TimeUnit.SECONDS)
        def matched = handler.prefixMatch('pfx:', null, 10).get(5, TimeUnit.SECONDS)

        then:
        addResult.keyCount() == 2
        matched == ['pfx:a', 'pfx:b']

        when: 'cleanUp is called twice and operations run after cleanUp'
        handler.cleanUp()
        handler.cleanUp()
        long countAfterClose = handler.allKeyCount()
        def matchedAfterClose = handler.prefixMatch('pfx:', null, 10).get(5, TimeUnit.SECONDS)
        def filteredAfterClose = handler.filterKeys(null, 10, null, null).get(5, TimeUnit.SECONDS)
        handler.iterateKeys(null, 10, true, { k, v -> }).get(5, TimeUnit.SECONDS)

        then: 'no JNI crash or exception; cleanUp closes db & options cleanly and post-close reads degrade safely'
        countAfterClose == -1L
        matchedAfterClose.isEmpty()
        filteredAfterClose.isEmpty()
        handler.db == null

        cleanup:
        handler?.cleanUp()
        KeyAnalysisHandler.keyAnalysisGauge.clearRawGetterList()
        eventloop.breakEventloop()
        loopThread?.join(5000)
        keyDir.deleteDir()
    }
}
