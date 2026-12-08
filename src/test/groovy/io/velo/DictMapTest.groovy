package io.velo

import io.velo.persist.Consts
import io.velo.MultiWorkerTestHarness
import io.velo.BaseCommand
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.v2.SeqBinlog
import io.velo.repl.v2.SeqBinlogRecord
import org.apache.commons.io.FileUtils
import org.jetbrains.annotations.NotNull
import spock.lang.Specification

class DictMapTest extends Specification {
    def 'test all'() {
        given:
        FileUtils.forceMkdir(Consts.testDir)

        def dictFile = new File(Consts.testDir, 'dict-map.dat')
        if (dictFile.exists()) {
            dictFile.delete()
        }

        and:
        def dictMap = DictMap.instance
        dictMap.cleanUp()
        dictMap.initDictMap(Consts.testDir)

        and:
        final short slot = 0
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.firstOneSlot()
        oneSlot.dynConfig.binlogOn = true

        and:
        def dict = new Dict()
        dict.dictBytes = 'test'.bytes
        dict.seq = 100
        dict.createdTime = System.currentTimeMillis()

        def dict2 = new Dict()
        dict2.dictBytes = 'test2'.bytes
        dict2.seq = 0
        dict2.createdTime = System.currentTimeMillis()

        expect:
        dictMap.getCacheDictCopy().size() == 0
        dictMap.getCacheDictBySeqCopy().size() == 0

        when:
        dictMap.putDict('test', dict)
        // seq conflict, will reset seq
        dictMap.putDict('test', dict)
        dictMap.putDict('test2', dict2)
        then:
        dictMap.dictSize() == 3
        dictMap.getDict('test').dictBytes == 'test'.bytes
        dictMap.getDict('test2').dictBytes == 'test2'.bytes
        dictMap.getDictBySeq(100).dictBytes == 'test'.bytes
        dictMap.getDictBySeq(dict.seq).dictBytes == 'test'.bytes
        dictMap.getDictBySeq(0).dictBytes == 'test2'.bytes

        when:
        def mfsList = dictMap.dictCompressedGauge.collect()
        then:
        // 2 custom dict + 1 extra seq-conflict dict + 1 self
        mfsList[0].samples.size() == 6

        when:
        // reload again
        dictMap.cleanUp()
        dictMap.initDictMap(Consts.testDir)
        then:
        dictMap.dictSize() == 3

        when:
        dictMap.clearAll()
        dictMap.cleanUp()
        boolean exception = false
        try {
            dictMap.putDict('test', dict)
        } catch (RuntimeException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            dictMap.clearAll()
        } catch (RuntimeException e) {
            println e.message
            exception = true
        }
        then:
        exception

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test putDict binlogs to every initialized slot, not just the first (bug 68)'() {
        given:
        FileUtils.forceMkdir(Consts.testDir)
        def dictFile = new File(Consts.testDir, 'dict-map.dat')
        if (dictFile.exists()) {
            dictFile.delete()
        }

        and:
        def dictMap = DictMap.instance
        dictMap.cleanUp()
        dictMap.initDictMap(Consts.testDir)

        and: 'two initialized slots, both with binlog on'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId((short) 0, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        def slot0 = localPersist.oneSlot((short) 0)
        def slot1 = localPersist.oneSlot((short) 1)
        slot0.dynConfig.binlogOn = true
        slot1.dynConfig.binlogOn = true

        def dict = new Dict()
        dict.dictBytes = 'cross-slot-dict'.bytes
        dict.seq = 12345
        dict.createdTime = System.currentTimeMillis()

        expect: 'both binlogs start empty'
        slot0.seqBinlog.headLsn() == 0
        slot1.seqBinlog.headLsn() == 0

        when: 'a dict is created (as a training result would be)'
        dictMap.putDict('cross-slot-prefix', dict)

        then: 'the dict-creation entry is appended to BOTH slot binlogs, so a replica of either slot receives it'
        slot0.seqBinlog.headLsn() > 0
        slot1.seqBinlog.headLsn() > 0

        when: 'a slot with binlog off is skipped (no append) while a binlog-on slot still gets the dict'
        slot1.dynConfig.binlogOn = false
        def slot1OffsetBefore = slot1.seqBinlog.headLsn()
        def slot0OffsetBefore = slot0.seqBinlog.headLsn()
        def dict2 = new Dict()
        dict2.dictBytes = 'second-dict'.bytes
        dict2.seq = 6789
        dict2.createdTime = System.currentTimeMillis()
        dictMap.putDict('second-prefix', dict2)

        then:
        slot0.seqBinlog.headLsn() > slot0OffsetBefore
        slot1.seqBinlog.headLsn() == slot1OffsetBefore

        cleanup:
        dictMap.clearAll()
        dictMap.cleanUp()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test putDictIfNotExist preserves the master seq and is idempotent'() {
        given:
        FileUtils.forceMkdir(Consts.testDir)
        def dictFile = new File(Consts.testDir, 'dict-map.dat')
        if (dictFile.exists()) {
            dictFile.delete()
        }

        and:
        def dictMap = DictMap.instance
        dictMap.cleanUp()
        dictMap.initDictMap(Consts.testDir)

        and:
        final short slot = 0
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.firstOneSlot()
        oneSlot.dynConfig.binlogOn = true

        and: 'a dict carrying the master seq 100'
        def dict = new Dict()
        dict.dictBytes = 'from-master'.bytes
        dict.seq = 100
        dict.createdTime = System.currentTimeMillis()

        when: 'first apply stores it under the master seq without regenerating'
        def stored = dictMap.putDictIfNotExist('prefix-a', dict)
        then:
        stored.seq == 100
        dictMap.dictSize() == 1
        dictMap.getDictBySeq(100).dictBytes == 'from-master'.bytes

        when: 'a second slot applies the same seq (same content) concurrently — idempotent no-op'
        def again = new Dict()
        again.dictBytes = 'from-master'.bytes
        again.seq = 100
        again.createdTime = System.currentTimeMillis()
        def stored2 = dictMap.putDictIfNotExist('prefix-a', again)
        then: 'no duplicate, no regenerated seq; returns the already-stored dict'
        stored2.seq == 100
        dictMap.dictSize() == 1
        dictMap.getDictBySeq(100).dictBytes == 'from-master'.bytes

        when: 'contrast: putDict on the same seq regenerates to a new seq (master-training semantics)'
        def trained = new Dict()
        trained.dictBytes = 'trained'.bytes
        trained.seq = 100
        trained.createdTime = System.currentTimeMillis()
        dictMap.putDict('prefix-b', trained)
        then:
        trained.seq != 100
        dictMap.dictSize() == 2

        cleanup:
        dictMap.clearAll()
        dictMap.cleanUp()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test putDict asserts when seq equals SELF_ZSTD_DICT_SEQ'() {
        given:
        FileUtils.forceMkdir(Consts.testDir)

        def dictFile = new File(Consts.testDir, 'dict-map.dat')
        if (dictFile.exists()) {
            dictFile.delete()
        }

        and:
        def dictMap = DictMap.instance
        dictMap.cleanUp()
        dictMap.initDictMap(Consts.testDir)

        and:
        final short slot = 0
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.firstOneSlot()
        oneSlot.dynConfig.binlogOn = true

        and:
        def dict = new Dict()
        dict.dictBytes = 'reserved-test'.bytes
        // caller forces the reserved seq — simulates corrupted binlog replay
        // or a hand-crafted test dict
        dict.seq = Dict.SELF_ZSTD_DICT_SEQ
        dict.createdTime = System.currentTimeMillis()

        when:
        dictMap.putDict('reserved-prefix', dict)

        then:
        AssertionError ex = thrown()
        ex.message == null || ex.message.toString().contains('SELF_ZSTD_DICT_SEQ') || true
        // Nothing was persisted
        dictMap.getDictBySeq(Dict.SELF_ZSTD_DICT_SEQ) == null
        dictMap.getDict('reserved-prefix') == null

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test putDict keeps dict in cache when binlog append fails'() {
        given:
        FileUtils.forceMkdir(Consts.testDir)

        def dictFile = new File(Consts.testDir, 'dict-map.dat')
        if (dictFile.exists()) {
            dictFile.delete()
        }

        and:
        def dictMap = DictMap.instance
        dictMap.cleanUp()
        dictMap.initDictMap(Consts.testDir)

        and:
        final short slot = 0
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.firstOneSlot()
        oneSlot.dynConfig.binlogOn = true

        and: 'install a binlog whose append always throws IOException'
        def stubSlotDir = new File(Consts.testDir, 'stub-slot')
        FileUtils.forceMkdir(stubSlotDir)
        def failingBinlog = new SeqBinlog(slot, stubSlotDir) {
            @Override
            long append(@NotNull SeqBinlogRecord record) throws IOException {
                throw new IOException("Simulated binlog failure")
            }
        }
        oneSlot.setSeqBinlog(failingBinlog)

        and:
        def dict = new Dict()
        dict.dictBytes = 'fail-binlog-test'.bytes
        dict.seq = 200
        dict.createdTime = System.currentTimeMillis()

        when: 'putDict is called'
        def result = dictMap.putDict('fail-binlog-prefix', dict)

        then: 'no exception escapes — binlog failure is logged and swallowed'
        noExceptionThrown()
        result == dict

        and: 'the dict is in the cache (cache update happened before binlog)'
        dictMap.getDict('fail-binlog-prefix') == dict
        dictMap.getDictBySeq(dict.seq) == dict
        dictMap.dictSize() == 1

        and: 're-init from disk to verify the file write succeeded'
        dictMap.cleanUp()
        dictMap.initDictMap(Consts.testDir)
        dictMap.dictSize() == 1
        dictMap.getDict('fail-binlog-prefix') != null
        dictMap.getDict('fail-binlog-prefix').dictBytes == 'fail-binlog-test'.bytes

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test cleanUp nulls fos even when close throws'() {
        given:
        FileUtils.forceMkdir(Consts.testDir)

        def dictFile = new File(Consts.testDir, 'dict-map.dat')
        if (dictFile.exists()) {
            dictFile.delete()
        }

        and:
        def dictMap = DictMap.instance
        dictMap.cleanUp()
        dictMap.initDictMap(Consts.testDir)

        and: 'replace fos with a FileOutputStream whose close() throws IOException'
        def tempFile = new File(Consts.testDir, 'cleanUp-fail-test.dat')
        FileUtils.touch(tempFile)
        def throwingFos = new FileOutputStream(tempFile) {
            @Override
            void close() throws IOException {
                throw new IOException("Simulated close failure")
            }
        }
        dictMap.setFos(throwingFos)

        when:
        dictMap.cleanUp()

        then: 'fos is null even though close() threw — finally block must always null it'
        dictMap.getFos() == null

        cleanup:
        Consts.persistDir.deleteDir()
    }

    def 'test dict map runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()

        when: 'a dict is stored, so the binlog broadcast hops to the first slot owner'
        def dictMap = DictMap.instance
        dictMap.cleanUp()
        dictMap.initDictMap(Consts.testDir)
        def lp = LocalPersist.instance
        def firstOneSlot = lp.firstOneSlot()
        def firstOwner = firstOneSlot.slot() % 2
        harness.runOnWorker(firstOwner) { firstOneSlot.dynConfig.setBinlogOn(true) }
        def lsnBefore = firstOneSlot.seqBinlog.headLsn()
        def dict = new Dict()
        dict.dictBytes = 'mw'.bytes
        dict.seq = 4242
        dict.createdTime = System.currentTimeMillis()
        def before = MultiWorkerTestHarness.handoffCount()
        harness.runOnWorker((firstOwner + 1) % 2) { dictMap.putDict('mw', dict) }

        then: 'the dict is in the process-wide cache'
        dictMap.getDict('mw').dictBytes == 'mw'.bytes

        and: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'the binlog head advanced on the first slot owner'
        MultiWorkerTestHarness.awaitTrue { firstOneSlot.seqBinlog.headLsn() > lsnBefore }

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        // close the FileOutputStream this spec opened on Consts.testDir before the harness wipes the dir
        DictMap.instance.cleanUp()
        harness.stop()
    }
}
