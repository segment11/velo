package io.velo.persist.index

import java.time.Duration

import io.activej.config.Config
import io.activej.eventloop.Eventloop
import org.rocksdb.WriteBatch
import org.rocksdb.WriteOptions
import spock.lang.Specification

import io.velo.ConfForGlobal
import io.velo.persist.Consts
import io.velo.persist.LocalPersist

class KeyAnalysisTaskTest extends Specification {
    def 'test all'() {
        given:
        def config = Config.create()
                .with('notBusyBeginTime', '00:00:00.0')
                .with('notBusyEndTime', '00:00:00.0')
        def persistConfig = Config.create()
                .with('keyAnalysis', config)

        and:
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }

        and:
        def keyDir = new File(Consts.persistDir, 'keys-for-analysis')
        if (!keyDir.exists()) {
            keyDir.mkdirs()
        }

        ConfForGlobal.keyAnalysisNumberPercent = 100
        ConfForGlobal.estimateKeyNumber = 1_000_000
        def keyAnalysisHandler = new KeyAnalysisHandler(keyDir, eventloop, persistConfig)
        def keyAnalysisTask = keyAnalysisHandler.innerTask as KeyAnalysisTask
        keyAnalysisTask.addTopKPrefixCount('test:', 0)

        and:
        def localPersist = LocalPersist.instance
        localPersist.addOneSlot((short) 0, eventloop)
        localPersist.debugMode()

        when:
        Thread.sleep(100)
        100.times {
            keyAnalysisTask.run(it)
        }
        then:
        // now if not in time range
        !keyAnalysisTask.isNotBusyAfterRun

        when:
        def config2 = Config.create()
                .with('notBusyBeginTime', '00:00:00.0')
                .with('notBusyEndTime', '23:59:59.0')
        def persistConfig2 = Config.create()
                .with('keyAnalysis', config2)

        def keyAnalysisTask2 = new KeyAnalysisTask(keyAnalysisHandler, keyAnalysisHandler.db, persistConfig2)
        def keyAnalysisTask3 = new KeyAnalysisTask(keyAnalysisHandler, keyAnalysisHandler.db, keyAnalysisTask2)
        keyAnalysisHandler.addCount = 10000
        keyAnalysisTask2.run(1)
        then:
        // now is in time range, but add count increased is > 1000
        !keyAnalysisTask2.isNotBusyAfterRun

        when:
        keyAnalysisTask2.run(2)
        then:
        keyAnalysisTask2.isNotBusyAfterRun

        when:
        def random = new Random()
        def wb = new WriteBatch()
        19000.times {
            def xx = random.nextInt(10).toString() + it.toString().padLeft(12, '0')
            def key = 'key:' + xx
            def value = 'value:' + xx
            wb.put(key.bytes, value.bytes)
        }
        keyAnalysisHandler.db.write(new WriteOptions(), wb)
        println 'done write batch, count 19000'
        keyAnalysisTask2.doMyTaskSkipTimes = 1
        // skip one time
        keyAnalysisTask2.run(3)
        keyAnalysisTask2.run(3)
        then:
        keyAnalysisTask2.topKPrefixCounts.size() > 0

        when:
        keyAnalysisTask2.run(4)
        then:
        keyAnalysisTask2.topKPrefixCounts.size() > 0

        when: 'sortMapByValues returns descending order — highest count first'
        def map = new HashMap<String, Integer>()
        map.put('low', 1)
        map.put('mid', 50)
        map.put('high', 100)
        def sorted = KeyAnalysisTask.sortMapByValues(map)
        then:
        sorted[0].key == 'high'
        sorted[1].key == 'mid'
        sorted[2].key == 'low'

        when: 'trim: set small cap, pre-fill with low counts, run a batch to trigger trim keeping highest'
        keyAnalysisTask2.maxTmpSaveTopKSize = 3
        keyAnalysisTask2.topKPrefixCounts.clear()
        keyAnalysisTask2.addTopKPrefixCount('low_0', 10)
        keyAnalysisTask2.addTopKPrefixCount('low_1', 11)
        keyAnalysisTask2.addTopKPrefixCount('low_2', 12)
        // reset skip so doMyTask actually runs
        keyAnalysisTask2.doMyTaskSkipTimes = 0
        // doMyTask clears map when lastIterateKeyBytes is null,
        // so run doMyTask once to populate and set lastIterateKeyBytes
        keyAnalysisTask2.doMyTask()
        then:
        keyAnalysisTask2.topKPrefixCounts.size() <= 3

        cleanup:
        keyAnalysisHandler.flushdb()
        Thread.sleep(1000)
        eventloop.breakEventloop()
        localPersist.cleanUp()
        keyDir.deleteDir()
    }
}
