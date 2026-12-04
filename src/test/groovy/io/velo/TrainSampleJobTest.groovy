package io.velo

import spock.lang.Specification

import java.util.concurrent.CountDownLatch
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit

class TrainSampleJobTest extends Specification {

    def 'test key prefix or suffix'() {
        given:
        TrainSampleJob.dictKeyPrefixEndIndex = 6

        TrainSampleJob.addKeyPrefixGroupIfNotExist 'key:'
        TrainSampleJob.addKeyPrefixGroupIfNotExist 'key2:'
        TrainSampleJob.keyPrefixOrSuffixGroup('test.xxx.yyy') == 'test.xxx'
        TrainSampleJob.keyPrefixOrSuffixGroupList = ['key:', 'key2:']
        TrainSampleJob.addKeyPrefixGroupIfNotExist 'key:'

        expect:
        TrainSampleJob.keyPrefixOrSuffixGroup('key:1234567890') == 'key:'
        TrainSampleJob.keyPrefixOrSuffixGroup('test.xxx.yyy') == 'test.xxx'
        TrainSampleJob.keyPrefixOrSuffixGroup('test:xxx') == 'test:'
        TrainSampleJob.keyPrefixOrSuffixGroup('xxxyyyzzz') == 'xxxyyy'

        when:
        TrainSampleJob.keyPrefixOrSuffixGroupList = ['_zzz']
        then:
        TrainSampleJob.keyPrefixOrSuffixGroup('xxxyyy_zzz') == '_zzz'

        when:
        TrainSampleJob.keyPrefixOrSuffixGroupList = []
        then:
        TrainSampleJob.keyPrefixOrSuffixGroup('xxxyyyzzz') == 'xxxyyy'
    }

    def 'test train'() {
        given:
        TrainSampleJob.keyPrefixOrSuffixGroupList = []
        TrainSampleJob.setDictKeyPrefixEndIndex(5)

        TrainSampleJob.keyPrefixOrSuffixGroupList

        and:
        def job = new TrainSampleJob((byte) 0)
        job.dictSize = 512
        job.trainSampleMinBodyLength = 1024

        and:
        final String sampleValue = 'xxxx' * 5 + 'yyyy' * 5 + 'zzzz' * 5
        final byte[] sampleValueBytes = sampleValue.bytes

        final String longSampleValue = 'xxxx' * 200 + 'yyyy' * 200 + 'zzzz' * 200
        final byte[] longSampleValueBytes = longSampleValue.bytes

        def snowFlake = new SnowFlake(0, 0)

        TrainSampleJob.keyPrefixOrSuffixGroupList = ['key:']
        List<TrainSampleJob.TrainSampleKV> sampleToTrainList = []
        11.times {
            sampleToTrainList << new TrainSampleJob.TrainSampleKV("key:$it", null, snowFlake.nextId(), sampleValueBytes)
        }
        // will not be trained
        sampleToTrainList << new TrainSampleJob.TrainSampleKV("prefix:11", 'prefix:', snowFlake.nextId(), longSampleValueBytes)

        job.resetSampleToTrainList(sampleToTrainList)
        def result = job.train()

        expect:
        result.cacheDict().size() == 1
        result.removedSampleKVSeqList().size() == 11
        result.removedSampleKVSeqList() == sampleToTrainList.findAll { it.key().startsWith('key:') }.collect { it.seq() }

        when:
        def dict = result.cacheDict().get('key:')
        dict.initCtx()
        MultiWorkerServer.STATIC_GLOBAL_V.slotWorkerThreadIds = [Thread.currentThread().threadId()]
        def cr = CompressedValue.compress(sampleValueBytes, dict)
        def cv = new CompressedValue()
        cv.dictSeqOrSpType = dict.seq
        cv.compressedData = cr.data()
        def decompressBytes = cv.decompress(dict)
        then:
        Arrays.equals(sampleValueBytes, decompressBytes)

        when:
        Debug.instance.logTrainDict = true
        sampleToTrainList.clear()
        10.times {
            sampleToTrainList << new TrainSampleJob.TrainSampleKV("key:$it", null, snowFlake.nextId(), sampleValueBytes)
        }
        job.resetSampleToTrainList(sampleToTrainList)
        // skip train, sample count not enough
        result = job.train()
        then:
        result == null

        when:
        Debug.instance.logTrainDict = true
        job.trainCount = 99
        // skip train, sample count not enough
        result = job.train()
        then:
        result == null

        when:
        TrainSampleJob.keyPrefixOrSuffixGroupList = ['prefix:']
        sampleToTrainList.clear()
        10.times {
            sampleToTrainList << new TrainSampleJob.TrainSampleKV("key:$it", null, snowFlake.nextId(), sampleValueBytes)
        }
        sampleToTrainList << new TrainSampleJob.TrainSampleKV("key:11", null, snowFlake.nextId(), longSampleValueBytes)
        job.resetSampleToTrainList(sampleToTrainList)
        // skip, dict already exists: do not re-emit previously trained dicts
        result = job.train()
        then:
        result.cacheDict().isEmpty()
        result.removedSampleKVSeqList().size() == 11

        when:
        job = new TrainSampleJob((byte) 0)
        job.dictSize = 512
        job.trainSampleMinBodyLength = 1024
        job.resetSampleToTrainList(sampleToTrainList)
        result = job.train()
        then:
        result.cacheDict().size() == 1
    }

    def 'test concurrent add and iterate keyPrefixOrSuffixGroupList does not throw ConcurrentModificationException'() {
        given:
        TrainSampleJob.keyPrefixOrSuffixGroupList = []
        def errors = new CopyOnWriteArrayList<Throwable>()
        def iterations = 1000
        def latch = new CountDownLatch(2)

        when:
        // Thread 1: writer — repeatedly adds prefixes
        Thread.start {
            try {
                for (int i = 0; i < iterations; i++) {
                    TrainSampleJob.addKeyPrefixGroupIfNotExist("prefix_${i % 10}:")
                }
            } catch (Throwable t) {
                errors << t
            } finally {
                latch.countDown()
            }
        }

        // Thread 2: reader — repeatedly iterates the list
        Thread.start {
            try {
                for (int i = 0; i < iterations; i++) {
                    TrainSampleJob.keyPrefixOrSuffixGroup("key_${i}")
                }
            } catch (Throwable t) {
                errors << t
            } finally {
                latch.countDown()
            }
        }

        def completed = latch.await(10, TimeUnit.SECONDS)

        then:
        completed
        errors.isEmpty()

        cleanup:
        TrainSampleJob.keyPrefixOrSuffixGroupList = []
    }

    def 'test train throws on a foreign thread'() {
        given: 'a job whose owner is bound on a real worker thread'
        def job = new TrainSampleJob((byte) 0)
        def owner = new ShardOwner(0, null)
        def bound = new CountDownLatch(1)
        new Thread({
            ShardOwner.bindOnWorkerThread(owner)
            bound.countDown()
        }).start()
        assert bound.await(2, TimeUnit.SECONDS)
        job.bindOwner(owner)

        when: 'the test thread, which is not the owner, trains'
        job.train()

        then:
        thrown(OwnershipViolationException)
    }

    def 'test reset sample to train list throws on a foreign thread'() {
        given: 'a job whose owner is bound on a real worker thread'
        def job = new TrainSampleJob((byte) 0)
        def owner = new ShardOwner(0, null)
        def bound = new CountDownLatch(1)
        new Thread({
            ShardOwner.bindOnWorkerThread(owner)
            bound.countDown()
        }).start()
        assert bound.await(2, TimeUnit.SECONDS)
        job.bindOwner(owner)

        when: 'the test thread, which is not the owner, resets the sample list'
        job.resetSampleToTrainList([])

        then:
        thrown(OwnershipViolationException)
    }

    def 'test owner thread passes the ownership check'() {
        given: 'an owner bound on this thread'
        TrainSampleJob.keyPrefixOrSuffixGroupList = ['key:']
        TrainSampleJob.setDictKeyPrefixEndIndex(5)
        def job = new TrainSampleJob((byte) 0)
        job.dictSize = 512
        job.trainSampleMinBodyLength = 1024
        def owner = new ShardOwner(0, null)
        ShardOwner.bindOnWorkerThread(owner)
        job.bindOwner(owner)

        def sampleValueBytes = ('xxxx' * 5 + 'yyyy' * 5 + 'zzzz' * 5).bytes
        def snowFlake = new SnowFlake(0, 0)
        def sampleToTrainList = []
        11.times {
            sampleToTrainList << new TrainSampleJob.TrainSampleKV("key:$it", null, snowFlake.nextId(), sampleValueBytes)
        }

        when: 'the owner thread resets the sample list and trains'
        job.resetSampleToTrainList(sampleToTrainList)
        def result = job.train()

        then:
        result.cacheDict().size() == 1

        cleanup:
        ShardOwner.unbindForTest()
        TrainSampleJob.keyPrefixOrSuffixGroupList = []
    }

    def 'test unbound train sample job is unchecked'() {
        given: 'a job without an owner, as the per-request instances and the fixtures rely on'
        TrainSampleJob.keyPrefixOrSuffixGroupList = ['key:']
        TrainSampleJob.setDictKeyPrefixEndIndex(5)
        def job = new TrainSampleJob((byte) 0)
        job.dictSize = 512
        job.trainSampleMinBodyLength = 1024
        def sampleValueBytes = ('xxxx' * 5 + 'yyyy' * 5 + 'zzzz' * 5).bytes
        def snowFlake = new SnowFlake(0, 0)
        def sampleToTrainList = []
        11.times {
            sampleToTrainList << new TrainSampleJob.TrainSampleKV("key:$it", null, snowFlake.nextId(), sampleValueBytes)
        }
        job.resetSampleToTrainList(sampleToTrainList)

        when:
        def result = job.train()

        then:
        result.cacheDict().size() == 1

        cleanup:
        TrainSampleJob.keyPrefixOrSuffixGroupList = []
    }
}
