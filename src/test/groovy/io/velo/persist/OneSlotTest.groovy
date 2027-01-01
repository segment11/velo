package io.velo.persist

import java.lang.reflect.Modifier
import java.nio.ByteBuffer
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicReference

import io.activej.config.Config
import io.activej.eventloop.Eventloop
import io.activej.reactor.schedule.ScheduledPriorityQueue
import org.jetbrains.annotations.NotNull
import org.jetbrains.annotations.Nullable
import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.CompressedValue
import io.velo.ConfForGlobal
import io.velo.ConfForSlot
import io.velo.ConfVolumeDirsForSlot
import io.velo.Dict
import io.velo.KeyHash
import io.velo.KeyHashTest
import io.velo.MultiWorkerServer
import io.velo.OwnershipViolationException
import io.velo.RequestHandler
import io.velo.ShardOwner
import io.velo.SlotHub
import io.velo.SnowFlake
import io.velo.SocketInspector
import io.velo.monitor.BigKeyTopK
import io.velo.repl.v2.BinlogPayloadCodec
import io.velo.repl.v2.ReplPayloads
import io.velo.repl.v2.UpstreamSession

class OneSlotTest extends Specification {
    final short slot = 0
    final short slotNumber = 1

    def 'test slot worker bindings published to foreign threads are volatile'() {
        expect: 'the write-once slot bindings must be published safely to the other threads'
        Modifier.isVolatile(OneSlot.getDeclaredField('slotWorkerEventloop').modifiers)
        Modifier.isVolatile(OneSlot.getDeclaredField('requestHandler').modifiers)
        Modifier.isVolatile(OneSlot.getDeclaredField('owner').modifiers)
    }

    def 'test unbound slot throws ownership violation'() {
        given:
        def oneSlot = new OneSlot(slot)

        when:
        oneSlot.put('key', 0, new CompressedValue())

        then:
        thrown(OwnershipViolationException)
        !oneSlot.isOwnedByCurrentThread()
    }

    def 'test foreign thread put throws ownership violation'() {
        given:
        def oneSlot = new OneSlot(slot)
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start { eventloop.run() }
        Thread.sleep(100)
        oneSlot.setOwner(new ShardOwner(0, eventloop))
        def bound = new CountDownLatch(1)
        eventloop.execute {
            ShardOwner.bindOnWorkerThread(oneSlot.owner())
            bound.countDown()
        }
        assert bound.await(2, TimeUnit.SECONDS)

        when: 'put from the test thread, which is not the owner'
        oneSlot.put('key', 0, new CompressedValue())

        then:
        thrown(OwnershipViolationException)
        !oneSlot.isOwnedByCurrentThread()

        when: 'the ownership predicate on the owner thread'
        def ownedOnOwnerThread = new AtomicReference<Boolean>()
        def checked = new CountDownLatch(1)
        eventloop.execute {
            ownedOnOwnerThread.set(oneSlot.isOwnedByCurrentThread())
            checked.countDown()
        }
        assert checked.await(2, TimeUnit.SECONDS)

        then:
        ownedOnOwnerThread.get()
    }

    def 'test get request handler'() {
        given:
        def oneSlot = new OneSlot(slot)
        def handler = new RequestHandler((byte) 0, (byte) 1, (short) 1, new SnowFlake(1, 1), Config.create())

        expect:
        oneSlot.getRequestHandler() == null

        when:
        oneSlot.setRequestHandler(handler)
        then:
        oneSlot.getRequestHandler().is(handler)

        cleanup:
        handler.stop()
    }

    def 'test mock'() {
        given:
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)

        expect:
        oneSlot.allKeyCount == 0

        when:
        oneSlot.metaChunkSegmentFlagSeq.cleanUp()

        and: 'a slot on the current thread eventloop, and a bare slot'
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def oneSlot2 = new OneSlot(slot, eventloopCurrent)
        oneSlot2.setOwner(ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))
        def oneSlot4 = new OneSlot(slot)
        oneSlot4.collect()
        then:
        oneSlot4.slot() == slot

        cleanup:
        oneSlot2.flush()
        oneSlot2.cleanUp()
    }

    def 'test healthy warn collection'() {
        given:
        Consts.slotDir.deleteDir()
        def keyLoader = new KeyLoader(slot, ConfForSlot.global.confBucket.bucketsPerSlot, Consts.slotDir, new SnowFlake(1, 1))

        expect:
        new OneSlot(slot).collectHealthWarnings().isEmpty()
        keyLoader.calcKeyCountSkew() == null

        when:
        keyLoader.initFds()
        def oneSlot = new OneSlot(slot, Consts.slotDir, keyLoader, null)

        then:
        oneSlot.collectHealthWarnings().isEmpty()

        when:
        keyLoader.updateKeyCountBatch(0, 0, [(short) (KeyBucket.INIT_CAPACITY * KeyLoader.MAX_SPLIT_NUMBER)] as short[])
        def warnings = oneSlot.collectHealthWarnings()

        then:
        warnings.size() == 1
        warnings[0].contains('key_bucket_key_count_max=432')

        when:
        keyLoader.updateKeyCountBatch(0, 0, [(short) KeyBucket.INIT_CAPACITY] as short[])
        warnings = oneSlot.collectHealthWarnings()

        then:
        warnings.size() == 1
        warnings[0].contains('key_bucket_skew_ratio_max_to_avg=')

        when:
        oneSlot.chunk = new Chunk(slot, Consts.slotDir, oneSlot)
        def warnUsedSegmentCount = (int) Math.ceil((oneSlot.chunk.maxSegmentIndex + 1) * OneSlot.HEALTH_WARN_CHUNK_SEGMENT_FILL_RATE)
        oneSlot.metaChunkSegmentFlagSeq.setSegmentMergeFlagBatch(0, warnUsedSegmentCount, Chunk.SEGMENT_FLAG_HAS_DATA, null, 0)
        warnings = oneSlot.collectHealthWarnings()

        then:
        warnings.size() == 2
        warnings.any { it.contains('chunk_segment_fill_rate=') }
        warnings.any { it.contains('key_bucket_skew_ratio_max_to_avg=') }

        cleanup:
        keyLoader.cleanUp()
        oneSlot.metaChunkSegmentFlagSeq.cleanUp()
    }

    def 'test do task wal array index stays valid for negative loop count'() {
        given:
        // a real slot with multiple wal groups (default c1m -> walGroupNumber > 1)
        def persistConfig = Config.create()
        ConfVolumeDirsForSlot.initFromConfig(persistConfig, slotNumber)
        new File(Consts.persistDir, "slot-${slot}").deleteDir()

        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, slotNumber, snowFlake, Consts.persistDir, persistConfig)

        expect:
        oneSlot.walGroupNumber > 1

        when:
        // negative loopCount values (the shape loopCount takes after int overflow ~248 days),
        // all multiples of 10 so the wal-array index line is reached.
        // pre-fix: walArray[loopCount % length] uses a negative index -> AIOOBE
        oneSlot.doTask(-10)
        oneSlot.doTask(-2147483640)
        oneSlot.doTask(-20000)

        then:
        noExceptionThrown()
    }

    def 'test init'() {
        given:
        def persistConfig = Config.create()
        ConfVolumeDirsForSlot.initFromConfig(persistConfig, slotNumber)

        Consts.slotDir.deleteDir()

        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, slotNumber, snowFlake, Consts.persistDir, persistConfig)
        def oneSlot1 = new OneSlot(slot, slotNumber, snowFlake, Consts.persistDir, persistConfig)
        println oneSlot.toString()
        println oneSlot1.toString()

        expect:
        oneSlot.slot() == slot
        oneSlot1.slot() == slot
        oneSlot.snowFlake == snowFlake
        oneSlot.masterUuid > 0
        !oneSlot.isAsSlave()
        !oneSlot.isAsSlave()
        oneSlot.upstreamSession == null
        !oneSlot.isHasDownstreamReplicas()
        oneSlot.avgTtlInSecond == 0

        when:
        def persistConfig2 = Config.create().with('volumeDirsBySlot',
                '/tmp/data0:0-31,/tmp/data1:32-63,/tmp/data2:64-95,/tmp/data3:96-127')
        def volumeDirs = ['/tmp/data0', '/tmp/data1', '/tmp/data2', '/tmp/data3'].collect { new File(it) }
        volumeDirs.each {
            it.deleteDir()
            it.mkdirs()
        }
        def tmpTestSlotNumber = (short) 128
        ConfVolumeDirsForSlot.initFromConfig(persistConfig2, tmpTestSlotNumber)
        def oneSlot0 = new OneSlot(slot, slotNumber, snowFlake, Consts.persistDir, persistConfig2)
        def oneSlot32 = new OneSlot((byte) 32, tmpTestSlotNumber, snowFlake, Consts.persistDir, persistConfig2)
        def oneSlot32_ = new OneSlot((byte) 32, tmpTestSlotNumber, snowFlake, Consts.persistDir, persistConfig2)
        then:
        oneSlot0.slot() == slot
        oneSlot32.slot() == (byte) 32
        oneSlot32_.slot() == (byte) 32
        oneSlot0.slotDir.absolutePath == '/tmp/data0/slot-0'
        oneSlot32.slotDir.absolutePath == '/tmp/data1/slot-32'

        when:
        // test big key top k init
        oneSlot.dynConfig.update(BigKeyTopK.KEY_IN_DYN_CONFIG, '100')
        oneSlot.initBigKeyTopK(10)
        oneSlot.monitorBigKeyByValueLength('test', 2048)
        then:
        oneSlot.bigKeyTopK != null
        oneSlot.bigKeyTopK.size() == 1

        when: 'runtime DynConfig update to k=20 should recreate the tracker'
        oneSlot.initBigKeyTopK(20)
        for (i in 0..<20) {
            oneSlot.monitorBigKeyByValueLength('big:' + i, 4096 + i)
        }
        then:
        oneSlot.bigKeyTopK.size() == 20

        when:
        oneSlot.handleWhenCvExpiredOrDeleted('', null, null)
        oneSlot.handlersRegisteredList << new HandlerWhenCvExpiredOrDeleted() {
            @Override
            void handleWhenCvExpiredOrDeleted(@NotNull String key, @Nullable CompressedValue shortStringCv, @Nullable PersistValueMeta pvm) {
                println "test handle when cv expired or deleted, key: $key, cv: $shortStringCv, pvm: $pvm"
            }
        }
        oneSlot.handleWhenCvExpiredOrDeleted('', null, null)
        then:
        1 == 1

        when:
        oneSlot.ttlTotalInSecond = 100
        oneSlot.putCountTotal = 1
        then:
        oneSlot.avgTtlInSecond == 100

        when:
        def f = oneSlot.walLazyReadFromFile()
        f.join()
        then:
        f.get()

        cleanup:
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))
        oneSlot.cleanUp()
        Consts.persistDir.deleteDir()
        volumeDirs?.each { it.deleteDir() }
    }

    def 'test eventloop'() {
        given:
        def persistConfig = Config.create()
        ConfVolumeDirsForSlot.initFromConfig(persistConfig, slotNumber)

        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, slotNumber, snowFlake, Consts.persistDir, persistConfig)

        and:
        def requestHandler = new RequestHandler((byte) 0, (byte) 1, slotNumber, null, Config.create())
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start {
            eventloop.run()
        }
        oneSlot.slotWorkerEventloop = eventloop
        oneSlot.requestHandler = requestHandler
        Thread.sleep(100)
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, eventloop.eventloopThread.threadId()))

        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()

        when:
        int[] array = [0]
        def delayLatch = new CountDownLatch(1)
        def slotWorkerEventloop = oneSlot.getSlotWorkerEventloop()
        slotWorkerEventloop.execute {
            slotWorkerEventloop.delay(100, {
                array[0] = 1
                delayLatch.countDown()
            })
        }
        eventloopCurrent.run()
        delayLatch.await(2, TimeUnit.SECONDS)
        then:
        array[0] == 1

        when:
        oneSlot.slotWorkerEventloop = eventloopCurrent
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))
        eventloopCurrent.run()
        then:
        oneSlot.slotWorkerEventloop == eventloopCurrent

        cleanup:
        eventloop.breakEventloop()
        Consts.persistDir.deleteDir()
    }

    static List<String> batchPut(OneSlot oneSlot, int n = 300, int length = 10, int bucketIndex = 0, int slotNumber = 1) {
        // refer KeyHashTest
        // mock key list and bucket index is 0
        // 300 keys will cause wal refresh to key buckets file
        ConfForSlot.global.confWal.shortValueSizeTrigger = 100
        def bucketIndex0KeyList = Mock.prepareTargetBucketIndexKeyList(n, bucketIndex)
        def random = new Random(42L)
        int i = 0
        for (key in bucketIndex0KeyList) {
            def s = BaseCommand.slot(key, slotNumber)
            def cv = new CompressedValue()
            cv.keyHash = s.keyHash()
            cv.compressedData = new byte[length]
            cv.seq = oneSlot.snowFlake.nextId()

            // 10% short int except the first two keys (used directly as live non-short string keys by tests)
            if (i > 1 && random.nextInt(10) == 1) {
                cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_INT
                def bytes = new byte[4]
                ByteBuffer.wrap(bytes).putInt(random.nextInt(10000))
                cv.compressedData = bytes
            }

            // 10% expired except the first two keys (keyList[0]/keyList[1] asserted live by callers)
            if (i > 1) {
                cv.expireAt = random.nextInt(10) == 1 ? CompressedValue.EXPIRE_NOW : CompressedValue.NO_EXPIRE
            }
            oneSlot.put(key, s.bucketIndex(), cv)

            i++
        }
        bucketIndex0KeyList
    }

    def 'test dyn config and big string files and kv lru'() {
        given:
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        // not include global metrics if not the first slot
        def oneSlot2 = localPersist.oneSlot((byte) 1)

        expect:
        oneSlot.bigStringFiles != null
        oneSlot.bigStringDir != null
        oneSlot.clearKvInTargetWalGroupIndexLRU(0) == 0
        oneSlot.clearKvInTargetWalGroupIndexLRU(1) == 0
        oneSlot.dynConfig != null
        !oneSlot.readonly
        oneSlot.canRead
        oneSlot.updateDynConfig(BigKeyTopK.KEY_IN_DYN_CONFIG, '100')
        oneSlot.updateDynConfig('testKey', '1')

        when:
        oneSlot.readonly = true
        oneSlot.canRead = false
        then:
        oneSlot.readonly
        !oneSlot.canRead

        when:
        oneSlot.prepareForMasterRole()
        oneSlot.commitAsMasterRole(100L)
        then:
        oneSlot.canRead
        !oneSlot.readonly

        when:
        // just for log
        oneSlot.lruClearedCount = 9
        then:
        oneSlot.clearKvInTargetWalGroupIndexLRU(0) == 0

        when:
        oneSlot.readonly = false
        oneSlot.canRead = true
        def bucketIndex0KeyList = batchPut(oneSlot)
        // so read must be from key buckets file
        oneSlot.getWalByGroupIndex(0).clear()
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(0)).clear()
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(1)).clear()
        for (key in bucketIndex0KeyList) {
            def s = BaseCommand.slot(key, slotNumber)
            oneSlot.get(key, s.bucketIndex(), s.keyHash())
        }
        then:
        oneSlot.kvByWalGroupIndexLRUCountTotal() > 0
        oneSlot.clearKvInTargetWalGroupIndexLRU(0) > 0

        when:
        def bigStringKey = 'kerry-test-big-string-key'
        def sBigString = BaseCommand.slot(bigStringKey, slotNumber)
        def cvBigString = Mock.prepareCompressedValueList(1)[0]
        cvBigString.keyHash = sBigString.keyHash()
        def rBigString = oneSlot.get(bigStringKey, sBigString.bucketIndex(), sBigString.keyHash())
        then:
        rBigString == null

        when:
        oneSlot.put(bigStringKey, sBigString.bucketIndex(), cvBigString)
        rBigString = oneSlot.get(bigStringKey, sBigString.bucketIndex(), sBigString.keyHash())
        then:
        rBigString != null

        when:
        def cvBigString2 = Mock.prepareCompressedValueList(1)[0]
        cvBigString2.keyHash = sBigString.keyHash()
        cvBigString2.compressedData = new byte[oneSlot.chunk.chunkSegmentLength]
        oneSlot.put(bigStringKey, sBigString.bucketIndex(), cvBigString2)
        rBigString = oneSlot.get(bigStringKey, sBigString.bucketIndex(), sBigString.keyHash())
        then:
        rBigString != null

        when:
        def cvBigString3 = Mock.prepareCompressedValueList(1)[0]
        cvBigString3.seq = oneSlot.snowFlake.nextId()
        cvBigString3.expireAt = System.currentTimeMillis() + 10000
        cvBigString3.keyHash = sBigString.keyHash()
        cvBigString3.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cvBigString3.setCompressedDataAsBigString(cvBigString3.seq, Dict.SELF_ZSTD_DICT_SEQ)
        oneSlot.put(bigStringKey, sBigString.bucketIndex(), cvBigString3)
        rBigString = oneSlot.get(bigStringKey, sBigString.bucketIndex(), sBigString.keyHash())
        then:
        rBigString != null
        CompressedValue.decode(rBigString.buf(), bigStringKey.bytes, sBigString.keyHash()).seq == cvBigString3.seq

        when:
        def inspector = new SocketInspector()
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Eventloop[] eventloopArray = [eventloopCurrent]
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = inspector
        oneSlot.extCvListCheckCountTotal = 1
        oneSlot.extCvValidCountTotal = 1
        oneSlot.extCvInvalidCountTotal = 1
        oneSlot.clearGlobalMetricsCollect()
        oneSlot.addGlobalMetricsCollect()
        oneSlot.globalGauge.collect()
        oneSlot.collect()
        oneSlot.kvLRUHitTotal = 1
        oneSlot.collect()
        then:
        1 == 1

        when:
        def t = oneSlot.walLazyReadFromFile().get()
        def n = oneSlot.warmUp().get()
        then:
        t
        n >= 0

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test promote imported slot restores read write availability'() {
        given:
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        when: 'the slot is left in the migration import state (readonly, not readable)'
        oneSlot.readonly = true
        oneSlot.canRead = false
        oneSlot.promoteImportedSlot()

        then: 'it becomes a readable and writable master'
        !oneSlot.readonly
        oneSlot.canRead

        when: 'promoting an already healthy master again is a no-op'
        oneSlot.promoteImportedSlot()

        then:
        !oneSlot.readonly
        oneSlot.canRead

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test global metrics expose slot hub post failure and handoff counters'() {
        given:
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        localPersist.fixSlotThreadId((short) 1, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        when:
        oneSlot.clearGlobalMetricsCollect()
        oneSlot.addGlobalMetricsCollect()
        def samples = oneSlot.globalGauge.collect().first().samples

        then:
        def postFailure = samples.find { it.name == 'global_slot_hub_post_failure_count_total' }
        postFailure != null
        postFailure.value == (double) SlotHub.postFailureCount()
        postFailure.labelValues == ['-1']

        def handoff = samples.find { it.name == 'global_slot_hub_handoff_count_total' }
        handoff != null
        handoff.value == (double) SlotHub.handoffCount()
        handoff.labelValues == ['-1']

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test big string uuid is not key hash'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketIndex = 0
        def forcedKeyHash = 123456789L
        def key1 = 'big-string-key-1'
        def key2 = 'big-string-key-2'

        and:
        def cv1 = new CompressedValue()
        cv1.seq = oneSlot.snowFlake.nextId()
        cv1.keyHash = forcedKeyHash
        cv1.compressedData = new byte[oneSlot.chunk.chunkSegmentLength]

        def cv2 = new CompressedValue()
        cv2.seq = oneSlot.snowFlake.nextId()
        cv2.keyHash = forcedKeyHash
        cv2.compressedData = new byte[oneSlot.chunk.chunkSegmentLength]

        when:
        oneSlot.put(key1, bucketIndex, cv1)
        oneSlot.put(key2, bucketIndex, cv2)

        then:
        def uuid1 = oneSlot.bigStringFiles.bigStringUuidByKey.get(key1)
        def uuid2 = oneSlot.bigStringFiles.bigStringUuidByKey.get(key2)
        uuid1 != null
        uuid2 != null
        uuid1 != forcedKeyHash
        uuid2 != forcedKeyHash
        uuid1 != uuid2
        oneSlot.bigStringFiles.getBigStringFileIdList(bucketIndex).size() == 2
        new File(oneSlot.bigStringFiles.bigStringDir, bucketIndex + '/' + uuid1 + '_' + forcedKeyHash).exists()
        new File(oneSlot.bigStringFiles.bigStringDir, bucketIndex + '/' + uuid2 + '_' + forcedKeyHash).exists()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test overwrite same big string key deletes stale uuid on first cleanup tick'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketIndex = 0
        def key = 'kerry-test-big-string-overwrite-key'

        and:
        def cv1 = new CompressedValue()
        cv1.seq = oneSlot.snowFlake.nextId()
        cv1.keyHash = 222222222L
        cv1.compressedData = new byte[oneSlot.chunk.chunkSegmentLength]
        oneSlot.put(key, bucketIndex, cv1)
        def firstUuid = oneSlot.bigStringFiles.bigStringUuidByKey.get(key)

        def cv2 = new CompressedValue()
        cv2.seq = oneSlot.snowFlake.nextId()
        cv2.keyHash = 222222222L
        cv2.compressedData = new byte[oneSlot.chunk.chunkSegmentLength]
        oneSlot.put(key, bucketIndex, cv2)
        def currentUuid = oneSlot.bigStringFiles.bigStringUuidByKey.get(key)

        when:
        def count = oneSlot.intervalDeleteOverwriteBigStringFiles(bucketIndex)

        then:
        firstUuid != currentUuid
        count == 0
        oneSlot.bigStringFiles.getBigStringFileIdList(bucketIndex)*.uuid() == [currentUuid]

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test overwrite big string with normal long value enqueues stale file for deletion'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketIndex = 0
        def key = 'big-str-oversize-key'
        def s = BaseCommand.slot(key, slotNumber)
        def keyHash = s.keyHash()

        and: 'write a big-string value (oversized triggers big-string path via isPersistLengthOverSegmentLength)'
        def cvBig = new CompressedValue()
        cvBig.seq = oneSlot.snowFlake.nextId()
        cvBig.keyHash = keyHash
        cvBig.compressedData = new byte[oneSlot.chunk.chunkSegmentLength]
        oneSlot.put(key, bucketIndex, cvBig)
        def bigStringUuid = oneSlot.bigStringFiles.bigStringUuidByKey.get(key)
        assert bigStringUuid != null

        when: 'overwrite with a normal long value (not short, not big-string, not oversized)'
        def cvNormal = new CompressedValue()
        cvNormal.seq = oneSlot.snowFlake.nextId()
        cvNormal.keyHash = keyHash
        cvNormal.compressedData = ('x' * 200).bytes
        oneSlot.put(key, bucketIndex, cvNormal)

        then: 'old big-string file should be enqueued for immediate deletion'
        !oneSlot.delayToDeleteBigStringFileIds.isEmpty()
        oneSlot.delayToDeleteBigStringFileIds.first.uuid() == bigStringUuid

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test overwrite short big string meta deletes stale uuid on first cleanup tick'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketIndex = 0
        def key = 'short-big-string-overwrite-key'
        def keyHash = 333333333L

        and:
        def firstUuid = 9001L
        oneSlot.bigStringFiles.writeBigStringBytes(firstUuid, bucketIndex, keyHash, 'first'.bytes)
        def cv1 = new CompressedValue()
        cv1.seq = oneSlot.snowFlake.nextId()
        cv1.keyHash = keyHash
        cv1.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cv1.setCompressedDataAsBigString(firstUuid, CompressedValue.NULL_DICT_SEQ)
        oneSlot.put(key, bucketIndex, cv1)

        def secondUuid = 9002L
        oneSlot.bigStringFiles.writeBigStringBytes(secondUuid, bucketIndex, keyHash, 'second'.bytes)
        def cv2 = new CompressedValue()
        cv2.seq = oneSlot.snowFlake.nextId()
        cv2.keyHash = keyHash
        cv2.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cv2.setCompressedDataAsBigString(secondUuid, CompressedValue.NULL_DICT_SEQ)
        oneSlot.put(key, bucketIndex, cv2)

        when:
        def count = oneSlot.intervalDeleteOverwriteBigStringFiles(bucketIndex)

        then:
        count == 0
        oneSlot.bigStringFiles.getBigStringFileIdList(bucketIndex)*.uuid() == [secondUuid]

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test meta and key loader and task'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        expect:
        oneSlot.metaChunkSegmentFlagSeq != null
        oneSlot.keyLoader != null
        oneSlot.walKeyCount == 0
        oneSlot.allKeyCount == 0
        oneSlot.chunkWriteSegmentIndexInt == 0

        when:
        oneSlot.setMetaChunkSegmentIndexInt(0)
        oneSlot.updateChunkSegmentIndexFromMeta()
        then:
        oneSlot.chunk.segmentIndex == 0

        when:
        oneSlot.setMetaChunkSegmentIndexInt(1, true)
        then:
        oneSlot.chunk.segmentIndex == 1

        when:
        boolean exception = false
        try {
            oneSlot.setMetaChunkSegmentIndexInt(-1)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            oneSlot.setMetaChunkSegmentIndexInt(oneSlot.chunk.maxSegmentIndex + 1)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        oneSlot.doTask(100)
        then:
        noExceptionThrown()

        when: 'maintenance task appends UPDATE_SEQ only when writable master with downstream, not when readonly or slave'
        def bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot
        oneSlot.dynConfig.setBinlogOn(true)
        oneSlot.downstreamRegistry.handleHello(1L,
                new ReplPayloads.HelloPayload((short) 1, bucketsPerSlot, '127.0.0.1:6380', 0L, 0L))
        oneSlot.setReadonly(true)
        long headBeforeReadonly = oneSlot.seqBinlog.headLsn()
        oneSlot.doTask(100)
        then:
        oneSlot.seqBinlog.headLsn() == headBeforeReadonly

        when:
        oneSlot.setReadonly(false)
        long headBeforeMaster = oneSlot.seqBinlog.headLsn()
        oneSlot.doTask(100)
        then:
        oneSlot.seqBinlog.headLsn() > headBeforeMaster

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test put and get and remove'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
//        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        println 'in memory size estimate: ' + oneSlot.estimate(new StringBuilder())

        and:
        def key = 'key'
        def sKey = BaseCommand.slot(key, slotNumber)

        def v = Mock.prepareValueList(1)[0]
        def walRecord = new BinlogPayloadCodec.WalPutPayload(
                v.seq(), v.bucketIndex(), v.keyHash(), v.expireAt(), v.spType(),
                v.key(), v.cvEncoded(), v.isRemove()).toRecord()
        oneSlot.appendBinlogRecord(walRecord)

        expect:
        oneSlot.seqBinlog != null

        when:
        boolean exception = false
        try {
            oneSlot.getExpireAt(key, sKey.bucketIndex(), sKey.keyHash())
        } catch (OwnershipViolationException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        then:
        oneSlot.getExpireAt(key, sKey.bucketIndex(), sKey.keyHash()) == null

        when:
        def cv = new CompressedValue()
        cv.keyHash = sKey.keyHash()
        cv.compressedData = new byte[10]
        cv.expireAt = System.currentTimeMillis() + 1000
        oneSlot.put(key, sKey.bucketIndex(), cv)
        then:
        oneSlot.getExpireAt(key, sKey.bucketIndex(), sKey.keyHash()) == cv.expireAt
        oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash()) != null

        when:
        def expiredWalKey = 'expired-wal-key'
        def sExpiredWalKey = BaseCommand.slot(expiredWalKey, slotNumber)
        def expiredWalCv = new CompressedValue()
        expiredWalCv.keyHash = sExpiredWalKey.keyHash()
        expiredWalCv.compressedData = new byte[10]
        expiredWalCv.expireAt = System.currentTimeMillis() - 1
        oneSlot.put(expiredWalKey, sExpiredWalKey.bucketIndex(), expiredWalCv)
        then:
        oneSlot.getExpireAt(expiredWalKey, sExpiredWalKey.bucketIndex(), sExpiredWalKey.keyHash()) == null

        when:
        oneSlot.removeDelay(key, sKey.bucketIndex(), sKey.keyHash())
        then:
        oneSlot.getExpireAt(key, sKey.bucketIndex(), sKey.keyHash()) == null
        oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash()) == null

        when:
        def bucketIndex0KeyList = batchPut(oneSlot)
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(0)).clear()
        // get to lru
        def firstKey = bucketIndex0KeyList[0]
        def sFirstKey = BaseCommand.slot(firstKey, slotNumber)
        2.times {
            oneSlot.get(firstKey, sFirstKey.bucketIndex(), sFirstKey.keyHash())
        }
        println 'in memory size estimate: ' + oneSlot.estimate(new StringBuilder())
        then:
        oneSlot.getExpireAt(firstKey, sFirstKey.bucketIndex(), sFirstKey.keyHash()) != null

        when:
        oneSlot.clearKvInTargetWalGroupIndexLRU(0)
        then:
        oneSlot.getExpireAt(firstKey, sFirstKey.bucketIndex(), sFirstKey.keyHash()) != null

        when:
        def notExistKey = 'not-exist-key'
        def sNotExistKey = BaseCommand.slot(notExistKey, slotNumber)
        then:
        oneSlot.get(notExistKey, sNotExistKey.bucketIndex(), sNotExistKey.keyHash()) == null

        when:
        def testPvm = new PersistValueMeta()
        def keyBytes = oneSlot.getOnlyKeyBytesFromSegment(testPvm)
        then:
        keyBytes == null

        when:
        cv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv.compressedData = new byte[CompressedValue.SP_TYPE_SHORT_STRING_MIN_LEN * 100]
        cv.expireAt = CompressedValue.NO_EXPIRE
        // hot key always in wal cache
        100.times {
            oneSlot.put(key, sKey.bucketIndex(), cv)
        }
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(sKey.bucketIndex())).clear()
        then:
        oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash()) == null

        when:
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(sKey.bucketIndex())).isOnRewrite = false
        // make sure do persist
        100.times {
            oneSlot.put(key, sKey.bucketIndex(), cv)
        }
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(sKey.bucketIndex())).clear()
        then:
        oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash()) != null

        when:
        def keyLoader = oneSlot.keyLoader
        def valueBytesWithExpireAtAndSeq = keyLoader.getValueXByKey(sKey.bucketIndex(), key, sKey.keyHash())
        then:
        valueBytesWithExpireAtAndSeq != null
        PersistValueMeta.isPvm(valueBytesWithExpireAtAndSeq.valueBytes())

        when:
        def testPvm2 = PersistValueMeta.decode(valueBytesWithExpireAtAndSeq.valueBytes())
        def keyBytes2 = oneSlot.getOnlyKeyBytesFromSegment(testPvm2)
        then:
        keyBytes2 == key.bytes

        when:
        oneSlot.readonly = true
        exception = false
        try {
            oneSlot.put(key, sKey.bucketIndex(), cv)
        } catch (ReadonlyException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        oneSlot.readonly = false
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_NUM_INT
        cv.compressedData = new byte[4]
        oneSlot.put(key, sKey.bucketIndex(), cv)
        def buf = oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash())
        then:
        buf != null
        CompressedValue.decode(buf.buf(), key.bytes, sKey.keyHash()).compressedData.length == 4

        when:
        2000.times {
            oneSlot.removeDelay(key, sKey.bucketIndex(), sKey.keyHash())
        }
        then:
        oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash()) == null
        !oneSlot.exists(key, sKey.bucketIndex(), sKey.keyHash())
        !oneSlot.remove(key, sKey.bucketIndex(), sKey.keyHash())

        when:
        // cv is int -> short string
        oneSlot.put(key, sKey.bucketIndex(), cv)
        then:
        oneSlot.exists(key, sKey.bucketIndex(), sKey.keyHash())
        oneSlot.remove(key, sKey.bucketIndex(), sKey.keyHash())

        when:
        cv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv.compressedData = new byte[CompressedValue.SP_TYPE_SHORT_STRING_MIN_LEN * 100]
        cv.expireAt = CompressedValue.NO_EXPIRE
        oneSlot.put(key, sKey.bucketIndex(), cv)
        then:
        oneSlot.exists(key, sKey.bucketIndex(), sKey.keyHash())
        oneSlot.remove(key, sKey.bucketIndex(), sKey.keyHash())

        when:
        cv.expireAt = System.currentTimeMillis() + 1000
        100.times {
            oneSlot.put(key, sKey.bucketIndex(), cv)
        }
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(sKey.bucketIndex())).clear()
        Thread.sleep(1000 + 1)
        then:
        // remove from key loader, already expired
        oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash()) == null
        !oneSlot.exists(key, sKey.bucketIndex(), sKey.keyHash())
        !oneSlot.remove(key, sKey.bucketIndex(), sKey.keyHash())
        !oneSlot.exists(key + 'not-exist', sKey.bucketIndex(), sKey.keyHash())
        !oneSlot.remove(key + 'not-exist', sKey.bucketIndex(), sKey.keyHash())

        when:
        cv.expireAt = CompressedValue.NO_EXPIRE
        100.times {
            oneSlot.put(key, sKey.bucketIndex(), cv)
        }
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(sKey.bucketIndex())).clear()
        then:
        oneSlot.exists(key, sKey.bucketIndex(), sKey.keyHash())
        oneSlot.remove(key, sKey.bucketIndex(), sKey.keyHash())

        cleanup:
        oneSlot.resetWritePositionAfterBulkLoad()
        oneSlot.flush()
        oneSlot.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test put if seq bigger'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def key = 'seq-guard-key'
        def sKey = BaseCommand.slot(key, slotNumber)
        def keyHashGiven = sKey.keyHash()
        def makeCv = { long seq, byte marker, long keyHash = keyHashGiven ->
            def cv = new CompressedValue()
            cv.seq = seq
            cv.keyHash = keyHash
            cv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
            cv.expireAt = CompressedValue.NO_EXPIRE
            cv.compressedData = [marker] as byte[]
            cv
        }

        when:
        oneSlot.put(key, sKey.bucketIndex(), makeCv(100L, (byte) 100))
        def stalePut = oneSlot.putIfSeqBigger(key, sKey.bucketIndex(), makeCv(99L, (byte) 99), true)
        def equalPut = oneSlot.putIfSeqBigger(key, sKey.bucketIndex(), makeCv(100L, (byte) 101), true)
        def higherPut = oneSlot.putIfSeqBigger(key, sKey.bucketIndex(), makeCv(101L, (byte) 101), true)
        def result = CompressedValue.decode(oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash()).buf(), key.bytes, sKey.keyHash())

        def persistedKey = 'seq-guard-persisted-key'
        def sPersistedKey = BaseCommand.slot(persistedKey, slotNumber)
        def persistedCurrent = new CompressedValue()
        persistedCurrent.seq = 200L
        persistedCurrent.keyHash = sPersistedKey.keyHash()
        persistedCurrent.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        persistedCurrent.expireAt = CompressedValue.NO_EXPIRE
        persistedCurrent.compressedData = [(byte) 10] as byte[]
        oneSlot.keyLoader.putValueByKey(sPersistedKey.bucketIndex(), persistedKey, sPersistedKey.keyHash(),
                persistedCurrent.expireAt, persistedCurrent.seq, persistedCurrent.encodeAsShortString())
        def stalePersistedPut = oneSlot.putIfSeqBigger(persistedKey, sPersistedKey.bucketIndex(), makeCv(199L, (byte) 11, sPersistedKey.keyHash()), true)
        def equalPersistedPut = oneSlot.putIfSeqBigger(persistedKey, sPersistedKey.bucketIndex(), makeCv(200L, (byte) 12, sPersistedKey.keyHash()), true)
        def newerPersistedPut = oneSlot.putIfSeqBigger(persistedKey, sPersistedKey.bucketIndex(),
                makeCv(201L, (byte) 13, sPersistedKey.keyHash()), true)
        oneSlot.readonly = true
        boolean readonlyRejected = false
        try {
            oneSlot.putIfSeqBigger(key, sKey.bucketIndex(), makeCv(102L, (byte) 102), false)
        } catch (ReadonlyException ignored) {
            readonlyRejected = true
        } finally {
            oneSlot.readonly = false
        }

        then:
        !stalePut
        !equalPut
        higherPut
        result.seq == 101L
        result.compressedData[0] == (byte) 101
        !stalePersistedPut
        !equalPersistedPut
        newerPersistedPut
        readonlyRejected

        cleanup:
        oneSlot.resetWritePositionAfterBulkLoad()
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test flush clears kv lru cache so post flush get returns null'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and: 'put many keys to trigger persist to key loader, then clear WAL so get reads from LRU'
        ConfForSlot.global.confWal.shortValueSizeTrigger = 100
        def bucketIndex0KeyList = batchPut(oneSlot, 300, 10, 0, slotNumber)
        def firstKey = bucketIndex0KeyList[0]
        def sFirstKey = BaseCommand.slot(firstKey, slotNumber)

        when: 'clear WAL so subsequent get will read from LRU cache (not WAL)'
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(0)).clear()

        and: 'get the key to populate LRU cache from key loader'
        def resultBeforeFlush = oneSlot.get(firstKey, sFirstKey.bucketIndex(), sFirstKey.keyHash())
        then: 'key should be readable from LRU after being loaded from key loader'
        resultBeforeFlush != null

        when: 'flush the slot'
        oneSlot.flush()

        and: 'get the key after flush - should return null since slot data was cleared'
        def resultAfterFlush = oneSlot.get(firstKey, sFirstKey.bucketIndex(), sFirstKey.keyHash())

        then: 'post-flush get should return null (bug: currently returns stale LRU value)'
        resultAfterFlush == null

        cleanup:
        oneSlot.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test flush resets WAL write positions so post flush writes are not lost on reload'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and: 'set high triggers to avoid auto-persist during test'
        def originalShortValueSizeTrigger = ConfForSlot.global.confWal.shortValueSizeTrigger
        def originalValueSizeTrigger = ConfForSlot.global.confWal.valueSizeTrigger
        ConfForSlot.global.confWal.shortValueSizeTrigger = 100000
        ConfForSlot.global.confWal.valueSizeTrigger = 100000

        when: 'put keys via direct WAL access to build up write position'
        def wal = oneSlot.getWalByGroupIndex(0)
        def vList = Mock.prepareValueList(10, 0)
        wal.put(false, vList[0].key(), vList[0])
        wal.put(false, vList[1].key(), vList[1])
        def posAfterPuts = wal.writePosition
        then: 'write position should be non-zero after puts'
        posAfterPuts > 0

        when: 'flush the slot'
        oneSlot.flush()
        def posAfterFlush = wal.writePosition
        then: 'write position should be 0 after flush (bug: currently still non-zero)'
        posAfterFlush == 0

        cleanup:
        ConfForSlot.global.confWal.shortValueSizeTrigger = originalShortValueSizeTrigger
        ConfForSlot.global.confWal.valueSizeTrigger = originalValueSizeTrigger
        oneSlot.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test direct methods call'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        expect:
        !oneSlot.hasData(0, 10)

        when:
        def bytesForMerge = oneSlot.readForMerge(0, 10)
        def bytesForRepl = oneSlot.readForRepl(0)
        then:
        bytesForMerge == null
        bytesForRepl == null

        when:
        def exception = false
        try {
            oneSlot.getSegmentMergeFlag(oneSlot.chunk.maxSegmentIndex + 1)
        } catch (IllegalStateException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        oneSlot.setSegmentMergeFlag(0, Chunk.SEGMENT_FLAG_HAS_DATA, 1L,
                oneSlot.getSegmentMergeFlag(0).walGroupIndex())
        List<Long> segmentSeqList = [1L]
        oneSlot.setSegmentMergeFlagBatch(0, 1,
                Chunk.SEGMENT_FLAG_HAS_DATA, segmentSeqList, 0)
        then:
        1 == 1

        cleanup:
        oneSlot.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test before persist wal read for merge'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def metaChunkSegmentFlagSeq = oneSlot.metaChunkSegmentFlagSeq

        def ext = new OneSlot.BeforePersistWalExtFromMerge([], [], [], -1)
        expect:
        ext.isEmpty()

        when:
        final int walGroupIndex = 0
        def e = oneSlot.readSomeSegmentsBeforePersistWal(walGroupIndex)
        then:
        e == null

        when:
        metaChunkSegmentFlagSeq.isOverHalfSegmentNumberForFirstReuseLoop = true
        metaChunkSegmentFlagSeq.markPersistedSegmentIndexToTargetWalGroup(walGroupIndex, 0, (short) 10)
        oneSlot.setSegmentMergeFlagBatch(0, 10, Chunk.SEGMENT_FLAG_HAS_DATA,
                (0..<10).collect { 1L }, walGroupIndex)
        e = oneSlot.readSomeSegmentsBeforePersistWal(walGroupIndex)
        then:
        e != null

        cleanup:
        oneSlot.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test interval delete overwrite big string files'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        def future = oneSlot.initCheck()
        future.get()

        when:
        oneSlot.intervalDeleteOverwriteBigStringFiles()
        then:
        oneSlot.deleteOverwriteBigStringFilesLastBucketIndex == 1

        when:
        oneSlot.deleteOverwriteBigStringFilesLastBucketIndex = oneSlot.keyLoader.bucketsPerSlot - 1
        oneSlot.delayToDeleteBigStringFileIds << new BigStringFiles.IdWithKey(1234L, 0, 1234L, "")
        oneSlot.intervalDeleteOverwriteBigStringFiles()
        then:
        oneSlot.deleteOverwriteBigStringFilesLastBucketIndex == 0

        when:
        oneSlot.bigStringFiles.writeBigStringBytes(1234L, 0, 1234L, '1234'.bytes)
        oneSlot.bigStringFiles.writeBigStringBytes(2345L, 0, 2345L, '2345'.bytes)
        oneSlot.bigStringFiles.bigStringUuidByKey.put('1234', 1234L)
        oneSlot.bigStringFiles.bigStringKeyByUuid.put(1234L, '1234')
        oneSlot.intervalDeleteOverwriteBigStringFiles()
        then:
        oneSlot.delayToDeleteBigStringFileIds.size() == 1

        when:
        oneSlot.bigStringFiles.deleteAllBigStringFiles()
        oneSlot.delayToDeleteBigStringFileIds.clear()
        oneSlot.bigStringFiles.writeBigStringBytes(1234L, 0, 1234L, '1234'.bytes)
        oneSlot.bigStringFiles.writeBigStringBytes(2345L, 0, 2345L, '2345'.bytes)
        oneSlot.bigStringFiles.writeBigStringBytes(3456L, 0, 3456L, '3456'.bytes)
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(0)).clear()
        oneSlot.bigStringFiles.bigStringUuidByKey.put('2345', 2345L)
        oneSlot.bigStringFiles.bigStringKeyByUuid.put(2345L, '2345')
        def sKey = BaseCommand.slot('1234', slotNumber)
        def cv = new CompressedValue()
        cv.seq = 1234L
        cv.keyHash = sKey.keyHash()
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cv.setCompressedDataAsBigString(1234L, CompressedValue.NULL_DICT_SEQ)
        oneSlot.keyLoader.putValueByKey(0, '1234', sKey.keyHash(), 0L, 1234L, cv.encode())
        oneSlot.bigStringFiles.bigStringUuidByKey.put('1234', 1234L)
        oneSlot.bigStringFiles.bigStringKeyByUuid.put(1234L, '1234')
        oneSlot.deleteOverwriteBigStringFilesLastBucketIndex = 0
        oneSlot.intervalDeleteOverwriteBigStringFiles()
        then:
        oneSlot.delayToDeleteBigStringFileIds.size() == 1
        oneSlot.delayToDeleteBigStringFileIds.first.uuid() == 3456L

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test binlog not appended and need put V not recovered when do persist throws'() {
        given:
        def originalSegmentNumberPerFd = ConfForSlot.global.confChunk.segmentNumberPerFd
        def originalFdPerChunk = ConfForSlot.global.confChunk.fdPerChunk
        def originalValueSizeTrigger = ConfForSlot.global.confWal.valueSizeTrigger

        ConfForSlot.global.confChunk.segmentNumberPerFd = 8
        ConfForSlot.global.confChunk.fdPerChunk = (byte) 1
        // high trigger so persist is triggered by WAL buffer overflow, not value count
        ConfForSlot.global.confWal.valueSizeTrigger = 10000

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        // enable binlog so assertions are non-vacuous
        oneSlot.dynConfig.setBinlogOn(true)

        and:
        def bucketIndex = 0
        def targetKeyList = Mock.prepareTargetBucketIndexKeyList(100, bucketIndex)
        def random = new Random(42L)

        // do some successful writes to fill segments
        for (int i = 0; i < 50; i++) {
            def key = targetKeyList[i]
            def cv = new CompressedValue()
            cv.keyHash = KeyHash.hash(key.bytes)
            cv.compressedData = new byte[100]
            random.nextBytes(cv.compressedData)
            cv.seq = oneSlot.snowFlake.nextId()
            oneSlot.put(key, bucketIndex, cv)
        }

        // record binlog offset before failure — should be > 0 since successful writes were binlogged
        def binlogOffsetBefore = oneSlot.seqBinlog.headLsn()
        println "Binlog on=${oneSlot.dynConfig.isBinlogOn()}, offset before failure writes=${binlogOffsetBefore}"

        // mark ALL segments as HAS_DATA (non-reusable) so next persist will fail
        def maxSegIndex = oneSlot.chunk.maxSegmentIndex
        for (int i = 0; i <= maxSegIndex; i++) {
            oneSlot.setSegmentMergeFlag(i, Chunk.SEGMENT_FLAG_HAS_DATA, 0L, 0)
        }
        def flagSeq = oneSlot.metaChunkSegmentFlagSeq
        for (def bitSet : flagSeq.segmentCanReuseBitSet) {
            bitSet.clear()
        }

        def wal = oneSlot.getWalByGroupIndex(0)

        when:
        // fill WAL buffer until it overflows — the overflowing put returns needPutV != null
        // then doPersist() is called and putValueToWal() throws SegmentOverflowException
        boolean exceptionThrown = false
        String failedKey = null
        long binlogOffsetRightBeforeFail = 0L
        for (int i = 50; i < 100; i++) {
            def key = targetKeyList[i]
            def cv = new CompressedValue()
            cv.keyHash = KeyHash.hash(key.bytes)
            cv.compressedData = new byte[2000]
            random.nextBytes(cv.compressedData)
            cv.seq = oneSlot.snowFlake.nextId()

            // capture offset before each attempt
            binlogOffsetRightBeforeFail = oneSlot.seqBinlog.headLsn()

            try {
                oneSlot.put(key, bucketIndex, cv)
            } catch (SegmentOverflowException e) {
                exceptionThrown = true
                failedKey = key
                println "SegmentOverflowException caught for key=${key}, binlog offset before this write=${binlogOffsetRightBeforeFail}"
                break
            }
        }

        then:
        exceptionThrown
        failedKey != null

        // the failed write is NOT in the WAL delay maps (not recovered)
        !wal.delayToKeyBucketValues.containsKey(failedKey)
        !wal.delayToKeyBucketShortValues.containsKey(failedKey)

        // binlog was NOT appended for the failed write — offset should be the same as
        // right before the failing put (since the failing put throws before appending)
        def binlogOffsetAfter = oneSlot.seqBinlog.headLsn()
        binlogOffsetAfter == binlogOffsetRightBeforeFail

        cleanup:
        ConfForSlot.global.confChunk.segmentNumberPerFd = originalSegmentNumberPerFd
        ConfForSlot.global.confChunk.fdPerChunk = originalFdPerChunk
        ConfForSlot.global.confWal.valueSizeTrigger = originalValueSizeTrigger
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test merge marker survives failed persist and consumed after success'() {
        given:
        def originalSegmentNumberPerFd = ConfForSlot.global.confChunk.segmentNumberPerFd
        def originalFdPerChunk = ConfForSlot.global.confChunk.fdPerChunk
        def originalValueSizeTrigger = ConfForSlot.global.confWal.valueSizeTrigger

        // small segment count so writes fill segments deterministically
        ConfForSlot.global.confChunk.segmentNumberPerFd = 8
        ConfForSlot.global.confChunk.fdPerChunk = (byte) 1
        // low trigger so each batch triggers doPersist → chunk.persist → HAS_DATA + auto-markers
        ConfForSlot.global.confWal.valueSizeTrigger = 10

        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def metaChunkSegmentFlagSeq = oneSlot.metaChunkSegmentFlagSeq

        and:
        def walGroupIndex = 0
        def wal = oneSlot.getWalByGroupIndex(walGroupIndex)
        def bucketIndex = 0
        def random = new Random(42L)

        // write non-short data — each batch of 10 triggers persist, creating HAS_DATA segments
        def targetKeyList = Mock.prepareTargetBucketIndexKeyList(50, bucketIndex)
        for (int i = 0; i < 50; i++) {
            def key = targetKeyList[i]
            def cv = new CompressedValue()
            cv.keyHash = KeyHash.hash(key.bytes)
            cv.compressedData = new byte[100]
            random.nextBytes(cv.compressedData)
            cv.seq = oneSlot.snowFlake.nextId()
            oneSlot.put(key, bucketIndex, cv)
        }

        // ensure merge loop is enabled
        metaChunkSegmentFlagSeq.isOverHalfSegmentNumberForFirstReuseLoop = true

        // clear all auto-markers created by chunk.persist
        while (true) {
            def result = metaChunkSegmentFlagSeq.findThoseNeedToMerge(walGroupIndex)
            if (result[0] == -1) break
            metaChunkSegmentFlagSeq.commitMergedRangeWithMarkerIdx(walGroupIndex, result[0], result[1], result[2])
        }
        assert metaChunkSegmentFlagSeq.countMarkersForWalGroup(walGroupIndex) == 0

        // find first HAS_DATA segment for our manual marker
        def maxSegIndex = oneSlot.chunk.maxSegmentIndex
        int firstDataSeg = -1
        for (int i = 0; i <= maxSegIndex; i++) {
            def flag = metaChunkSegmentFlagSeq.getSegmentMergeFlag(i)
            if (flag.flagByte() == Chunk.SEGMENT_FLAG_HAS_DATA && flag.walGroupIndex() == walGroupIndex) {
                firstDataSeg = i
                break
            }
        }
        assert firstDataSeg >= 0: "Expected HAS_DATA segment, found none"

        // add ONE manual marker for a single segment
        metaChunkSegmentFlagSeq.markPersistedSegmentIndexToTargetWalGroup(walGroupIndex, firstDataSeg, (short) 1)
        assert metaChunkSegmentFlagSeq.countMarkersForWalGroup(walGroupIndex) == 1

        when: 'call putValueToWal with no reusable segments — should fail'
        for (def bitSet : metaChunkSegmentFlagSeq.segmentCanReuseBitSet) {
            bitSet.clear()
        }

        def cv1 = new CompressedValue()
        cv1.keyHash = KeyHash.hash('marker-fail-key'.bytes)
        cv1.compressedData = new byte[200]
        random.nextBytes(cv1.compressedData)
        cv1.seq = oneSlot.snowFlake.nextId()
        wal.delayToKeyBucketValues.put('marker-fail-key',
                new Wal.V(cv1.seq, bucketIndex, cv1.getKeyHash(), cv1.getExpireAt(),
                        cv1.getDictSeqOrSpType(), 'marker-fail-key', cv1.encode()))

        boolean persistThrew = false
        try {
            oneSlot.putValueToWal(false, wal)
        } catch (SegmentOverflowException e) {
            persistThrew = true
        }

        then: 'persist threw and our manual marker still exists'
        persistThrew
        metaChunkSegmentFlagSeq.countMarkersForWalGroup(walGroupIndex) >= 1

        when: 'restore reuse bitsets so putValueToWal can succeed'
        for (int i = 0; i <= maxSegIndex; i++) {
            metaChunkSegmentFlagSeq.segmentCanReuseBitSet[0].set(i)
        }

        boolean successPersist = false
        try {
            oneSlot.putValueToWal(false, wal)
            successPersist = true
        } catch (SegmentOverflowException e) {
            println "Second putValueToWal still failed: ${e.message}"
        }

        then: 'persist succeeded'
        successPersist

        and: 'our manual marker was consumed by commitMergedRange (new auto-marker may exist but total <= 1)'
        // chunk.persist auto-creates a new marker for the new segments, so total might be 1
        // the key invariant: our original marker was consumed, and at most 1 new auto-marker exists
        def finalMarkerCount = metaChunkSegmentFlagSeq.countMarkersForWalGroup(walGroupIndex)
        finalMarkerCount <= 1

        cleanup:
        ConfForSlot.global.confChunk.segmentNumberPerFd = originalSegmentNumberPerFd
        ConfForSlot.global.confChunk.fdPerChunk = originalFdPerChunk
        ConfForSlot.global.confWal.valueSizeTrigger = originalValueSizeTrigger
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test overwrite big string when WAL buffer full schedules old file for deletion'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketIndex = 0
        def key = 'kerry-test-big-string-overwrite-buffer-full-key'

        and: 'write first big string value'
        def cv1 = new CompressedValue()
        cv1.seq = oneSlot.snowFlake.nextId()
        cv1.keyHash = 333333333L
        cv1.compressedData = new byte[oneSlot.chunk.chunkSegmentLength]
        oneSlot.put(key, bucketIndex, cv1)
        def firstUuid = oneSlot.bigStringFiles.bigStringUuidByKey.get(key)
        assert firstUuid != null

        and: 'manipulate WAL state so next short-value put triggers buffer-full early return'
        def wal = oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(bucketIndex))
        wal.writePositionShortValue = Wal.ONE_GROUP_BUFFER_SIZE - 10
        wal.isOnRewrite = false

        when: 'overwrite with second big string — triggers needPersist=true (buffer full)'
        def cv2 = new CompressedValue()
        cv2.seq = oneSlot.snowFlake.nextId()
        cv2.keyHash = 333333333L
        cv2.compressedData = new byte[oneSlot.chunk.chunkSegmentLength]
        oneSlot.put(key, bucketIndex, cv2)

        then: 'old big-string file should be scheduled for deletion'
        !oneSlot.delayToDeleteBigStringFileIds.isEmpty()
        oneSlot.delayToDeleteBigStringFileIds.any { it.uuid() == firstUuid }

        and: 'new UUID should be in the WAL map'
        def currentUuid = oneSlot.bigStringFiles.bigStringUuidByKey.get(key)
        currentUuid != null
        currentUuid != firstUuid

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test put big string with WAL buffer full and do persist throw enqueues new uuid for cleanup'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketIndex = 0
        def key = 'kerry-test-big-string-orphan-on-dopersist-throw'

        and: 'write first big string value so the overwrite snapshot is not null'
        def cv1 = new CompressedValue()
        cv1.seq = oneSlot.snowFlake.nextId()
        cv1.keyHash = 666666666L
        cv1.compressedData = new byte[oneSlot.chunk.chunkSegmentLength]
        oneSlot.put(key, bucketIndex, cv1)
        def firstUuid = oneSlot.bigStringFiles.bigStringUuidByKey.get(key)
        assert firstUuid != null
        // drain pending delete so we can count delta for the new uuid
        oneSlot.delayToDeleteBigStringFileIds.clear()

        and: 'manipulate WAL state so next short-value put triggers buffer-full early return'
        def wal = oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(bucketIndex))
        wal.writePositionShortValue = Wal.ONE_GROUP_BUFFER_SIZE - 10
        wal.isOnRewrite = false

        and: 'force doPersist to throw — simulates BucketFullException or other bucket persist failure'
        oneSlot.doPersistForceThrowForTest = true

        when: 'put a second big string value; needPutV != null path; doPersist throws'
        def cv2 = new CompressedValue()
        cv2.seq = oneSlot.snowFlake.nextId()
        cv2.keyHash = 666666666L
        cv2.compressedData = new byte[oneSlot.chunk.chunkSegmentLength]
        oneSlot.put(key, bucketIndex, cv2)

        then: 'RuntimeException propagates out of put'
        def thrown = thrown(RuntimeException)
        thrown.message.contains('doPersist forced throw for test')

        and: 'the new big-string file uuid is enqueued for deletion (size delta == +1)'
        oneSlot.delayToDeleteBigStringFileIds.size() == 1
        def newIdEntry = oneSlot.delayToDeleteBigStringFileIds.peekFirst()
        newIdEntry.uuid() != firstUuid
        newIdEntry.bucketIndex() == bucketIndex
        newIdEntry.keyHash() == 666666666L
        newIdEntry.key() == key

        and: 'the orphan big-string file is on disk and exists at the expected path'
        new File(oneSlot.bigStringFiles.bigStringDir, bucketIndex + '/' + newIdEntry.uuid() + '_' + 666666666L).exists()

        and: 'the new uuid was NOT promoted into the BigStringFiles UUID map (WAL did not accept v)'
        oneSlot.bigStringFiles.bigStringUuidByKey.get(key) == firstUuid

        cleanup:
        oneSlot.doPersistForceThrowForTest = false
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test interval delete re enqueues big string id when delete returns false'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketIndex = 0
        def keyHash = 777777777L

        and: 'write a big string file on disk so delete is even attempted'
        def orphanUuid = 8001L
        oneSlot.bigStringFiles.writeBigStringBytes(orphanUuid, bucketIndex, keyHash, 'orphan-bytes'.bytes)
        assert new File(oneSlot.bigStringFiles.bigStringDir, bucketIndex + '/' + orphanUuid + '_' + keyHash).exists()

        and: 'enqueue the id for deletion and force the underlying delete to return false'
        oneSlot.delayToDeleteBigStringFileIds.clear()
        def queuedId = new BigStringFiles.IdWithKey(orphanUuid, bucketIndex, keyHash, 'kerry-test-big-string-stuck-on-delete-fail')
        oneSlot.delayToDeleteBigStringFileIds.add(queuedId)
        oneSlot.bigStringFiles.deleteForceReturnFalseForTest = true

        when: 'one interval tick processes the queue'
        oneSlot.intervalDeleteOverwriteBigStringFiles(bucketIndex)

        then: 'the original queued id with its key is preserved (re-enqueued at the head) — fix must not drop it'
        oneSlot.delayToDeleteBigStringFileIds.size() >= 1
        def first = oneSlot.delayToDeleteBigStringFileIds.peekFirst()
        first.uuid() == orphanUuid
        first.bucketIndex() == bucketIndex
        first.keyHash() == keyHash
        first.key() == 'kerry-test-big-string-stuck-on-delete-fail'

        and: 'underlying file is still on disk (delete was forced to return false)'
        new File(oneSlot.bigStringFiles.bigStringDir, bucketIndex + '/' + orphanUuid + '_' + keyHash).exists()

        cleanup:
        oneSlot.bigStringFiles.deleteForceReturnFalseForTest = false
        // re-attempt delete for real so the file does not leak into the next test
        oneSlot.bigStringFiles.deleteBigStringFileIfExist(orphanUuid, bucketIndex, keyHash)
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test get reads TIGHT segment correctly after is segment use compression flipped to false'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and: 'enable segment compression'
        ConfForSlot.global.confChunk.isSegmentUseCompression = true

        when: 'put a value large enough to go to segment storage (not short value)'
        def key = 'tight-segment-config-flip-key'
        def sKey = BaseCommand.slot(key, slotNumber)
        def cv = new CompressedValue()
        cv.keyHash = sKey.keyHash()
        cv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv.compressedData = new byte[CompressedValue.SP_TYPE_SHORT_STRING_MIN_LEN * 100]
        cv.expireAt = CompressedValue.NO_EXPIRE

        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(sKey.bucketIndex())).isOnRewrite = false
        100.times {
            cv.seq = oneSlot.snowFlake.nextId()
            oneSlot.put(key, sKey.bucketIndex(), cv)
        }
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(sKey.bucketIndex())).clear()

        then: 'value persisted as PVM (segment), get reads it'
        def result1 = oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash())
        result1 != null

        when: 'verify it is a PVM entry'
        def keyLoader = oneSlot.keyLoader
        def vx = keyLoader.getValueXByKey(sKey.bucketIndex(), key, sKey.keyHash())
        then:
        vx != null
        PersistValueMeta.isPvm(vx.valueBytes())

        when: 'flip config: compression off, but on-disk segment is TIGHT'
        ConfForSlot.global.confChunk.isSegmentUseCompression = false

        and: 'clear LRU so get must re-read from segment'
        def walGroupIndex = Wal.calcWalGroupIndex(sKey.bucketIndex())
        oneSlot.clearKvInLRU(walGroupIndex)

        and: 'get the key — should use data marker, not config flag, to detect TIGHT'
        def result2 = oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash())
        then:
        result2 != null
        result2.cv() != null
        result2.cv().seq > 0
        result2.cv().compressedData.length == CompressedValue.SP_TYPE_SHORT_STRING_MIN_LEN * 100

        cleanup:
        ConfForSlot.global.confChunk.isSegmentUseCompression = false
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test get throws persist value meta corrupted exception when PVM bytes are corrupted in key bucket'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def key = 'corrupt-pvm-test-key'
        def sKey = BaseCommand.slot(key, slotNumber)

        def cv = new CompressedValue()
        cv.keyHash = sKey.keyHash()
        cv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv.compressedData = new byte[CompressedValue.SP_TYPE_SHORT_STRING_MIN_LEN * 100]
        cv.expireAt = CompressedValue.NO_EXPIRE
        100.times {
            oneSlot.put(key, sKey.bucketIndex(), cv)
        }
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(sKey.bucketIndex())).isOnRewrite = false
        100.times {
            oneSlot.put(key, sKey.bucketIndex(), cv)
        }
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(sKey.bucketIndex())).clear()

        and:
        def keyLoader = oneSlot.keyLoader
        def vx = keyLoader.getValueXByKey(sKey.bucketIndex(), key, sKey.keyHash())
        assert vx != null
        assert PersistValueMeta.isPvm(vx.valueBytes())

        and: 'corrupt subBlockIndex to -1 in the stored PVM bytes'
        def corruptedBytes = vx.valueBytes()
        corruptedBytes[3] = (byte) -1
        keyLoader.putValueByKey(sKey.bucketIndex(), key, sKey.keyHash(), vx.expireAt(), vx.seq(), corruptedBytes)

        and: 'clear LRU so get must read from the key bucket'
        oneSlot.clearKvInLRU(Wal.calcWalGroupIndex(sKey.bucketIndex()))

        when:
        oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash())
        then:
        def e = thrown(PersistValueMetaCorruptedException)
        e.message.contains('subBlockIndex')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test get throws persist value meta corrupted exception when segment index exceeds max'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and:
        def key = 'corrupt-segment-index-key'
        def sKey = BaseCommand.slot(key, slotNumber)

        def cv = new CompressedValue()
        cv.keyHash = sKey.keyHash()
        cv.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv.compressedData = new byte[CompressedValue.SP_TYPE_SHORT_STRING_MIN_LEN * 100]
        cv.expireAt = CompressedValue.NO_EXPIRE
        100.times {
            oneSlot.put(key, sKey.bucketIndex(), cv)
        }
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(sKey.bucketIndex())).isOnRewrite = false
        100.times {
            oneSlot.put(key, sKey.bucketIndex(), cv)
        }
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(sKey.bucketIndex())).clear()

        and:
        def keyLoader = oneSlot.keyLoader
        def vx = keyLoader.getValueXByKey(sKey.bucketIndex(), key, sKey.keyHash())
        assert vx != null
        assert PersistValueMeta.isPvm(vx.valueBytes())

        and: 'corrupt segmentIndex to Integer.MAX_VALUE (0x7FFFFFFF) in the stored PVM bytes'
        def corruptedBytes = vx.valueBytes()
        corruptedBytes[4] = (byte) 0x7F
        corruptedBytes[5] = (byte) 0xFF
        corruptedBytes[6] = (byte) 0xFF
        corruptedBytes[7] = (byte) 0xFF
        keyLoader.putValueByKey(sKey.bucketIndex(), key, sKey.keyHash(), vx.expireAt(), vx.seq(), corruptedBytes)

        and: 'clear LRU so get must read from the key bucket'
        oneSlot.clearKvInLRU(Wal.calcWalGroupIndex(sKey.bucketIndex()))

        when:
        oneSlot.get(key, sKey.bucketIndex(), sKey.keyHash())
        then:
        def e = thrown(PersistValueMetaCorruptedException)
        e.message.contains('segmentIndex')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test tombstoning unpersisted big string enqueues file for deletion'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketIndex = 0
        def key = 'kerry-test-big-string-del-before-persist'
        def s = BaseCommand.slot(key, slotNumber)
        def keyHash = s.keyHash()

        when: 'put a big-string value that stays in WAL (not yet persisted to key bucket)'
        def cvBig = new CompressedValue()
        cvBig.seq = oneSlot.snowFlake.nextId()
        cvBig.keyHash = keyHash
        cvBig.compressedData = new byte[oneSlot.chunk.chunkSegmentLength]
        oneSlot.put(key, bucketIndex, cvBig)
        def bigStringUuid = oneSlot.bigStringFiles.bigStringUuidByKey.get(key)

        then: 'big-string uuid was recorded in WAL'
        bigStringUuid != null

        when: 'delete the key before the first persist'
        oneSlot.delayToDeleteBigStringFileIds.clear()
        oneSlot.removeDelay(key, bucketIndex, keyHash)

        then: 'the big-string file uuid should be enqueued for deletion'
        !oneSlot.delayToDeleteBigStringFileIds.isEmpty()
        oneSlot.delayToDeleteBigStringFileIds.any { it.uuid() == bigStringUuid }

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test do task does not propagate exception from wal interval delete expired big string files'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bucketIndex = 0
        def keyHash = 888888888L
        def key = 'kerry-test-do-task-wal-expired-bs'

        and: 'write a big-string file so the delete path is reached'
        def bigStringUuid = 9001L
        oneSlot.bigStringFiles.writeBigStringBytes(bigStringUuid, bucketIndex, keyHash, 'do-task-wal-bytes'.bytes)

        and: 'inject an expired big-string entry into the first WAL short values'
        def cv = new CompressedValue()
        cv.seq = oneSlot.snowFlake.nextId()
        cv.keyHash = keyHash
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cv.setCompressedDataAsBigString(bigStringUuid, CompressedValue.NULL_DICT_SEQ)
        def expiredV = new Wal.V(cv.seq, bucketIndex, keyHash,
                System.currentTimeMillis() - 60_000L,
                CompressedValue.SP_TYPE_BIG_STRING,
                key, cv.encode())
        def wal = oneSlot.getWalByGroupIndex(0)
        wal.delayToKeyBucketShortValues.put(key, expiredV)
        oneSlot.bigStringFiles.bigStringUuidByKey.put(key, bigStringUuid)
        oneSlot.bigStringFiles.bigStringKeyByUuid.put(bigStringUuid, key)

        and: 'force the underlying delete to return false so handleWhenCvExpiredOrDeleted throws'
        oneSlot.bigStringFiles.deleteForceReturnFalseForTest = true

        when: 'doTask is called with loopCount=0 (loopCount % 10 == 0 fires the 100ms tick, walArray[0] is the WAL group we populated)'
        oneSlot.doTask(0)

        then: 'no RuntimeException propagates out of doTask'
        noExceptionThrown()

        cleanup:
        oneSlot.bigStringFiles.deleteForceReturnFalseForTest = false
        // re-attempt delete for real so the file does not leak into the next test
        oneSlot.bigStringFiles.deleteBigStringFileIfExist(bigStringUuid, bucketIndex, keyHash)
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test do task does not propagate exception from interval delete overwrite big string files'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and: 'force intervalDeleteOverwriteBigStringFiles to throw so the doTask catch is exercised'
        oneSlot.intervalDeleteOverwriteBigStringFilesForceThrowForTest = true

        when: 'doTask is called with loopCount=0 (fires the 10ms tick intervalDeleteOverwriteBigStringFiles)'
        oneSlot.doTask(0)

        then: 'no exception propagates from intervalDeleteOverwriteBigStringFiles'
        noExceptionThrown()

        cleanup:
        oneSlot.intervalDeleteOverwriteBigStringFilesForceThrowForTest = false
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test do task visits odd WAL groups for expired big string cleanup'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        def bucketIndex = ConfForSlot.global.confWal.oneChargeBucketNumber // belongs to WAL group 1 (odd)
        def key = Mock.prepareTargetBucketIndexKeyList(1, bucketIndex)[0]
        def keyHash = KeyHash.hash(key.bytes)
        def bigStringUuid = 123456789L
        assert oneSlot.bigStringFiles.writeBigStringBytes(bigStringUuid, bucketIndex, keyHash, ('b' * 5000).bytes)

        def cv = new CompressedValue()
        cv.seq = oneSlot.snowFlake.nextId()
        cv.keyHash = keyHash
        cv.dictSeqOrSpType = CompressedValue.SP_TYPE_BIG_STRING
        cv.setCompressedDataAsBigString(bigStringUuid, CompressedValue.NULL_DICT_SEQ)
        def expiredV = new Wal.V(cv.seq, bucketIndex, keyHash,
                System.currentTimeMillis() - 60_000L,
                CompressedValue.SP_TYPE_BIG_STRING,
                key, cv.encode())
        def walGroup1 = oneSlot.getWalByGroupIndex(1)
        walGroup1.delayToKeyBucketShortValues.put(key, expiredV)
        oneSlot.bigStringFiles.bigStringUuidByKey.put(key, bigStringUuid)
        oneSlot.bigStringFiles.bigStringKeyByUuid.put(bigStringUuid, key)

        when: 'second 100ms tick (loopCount=10) must clean WAL group 1 (loopCount / 10 == 1)'
        oneSlot.doTask(10)

        then:
        oneSlot.bigStringFiles.getBigStringBytes(bigStringUuid, bucketIndex, keyHash) == null

        cleanup:
        oneSlot.bigStringFiles.deleteBigStringFileIfExist(bigStringUuid, bucketIndex, keyHash)
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test get short type'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        def key = 'short-type-key'
        def sKey = BaseCommand.slot(key, slotNumber)

        when: 'the key does not exist'
        then:
        oneSlot.getShortType(key, sKey.bucketIndex(), sKey.keyHash()) == -1

        when: 'the key holds a string'
        def cv = new CompressedValue()
        cv.keyHash = sKey.keyHash()
        cv.compressedData = 'hello'.bytes
        oneSlot.put(key, sKey.bucketIndex(), cv)
        then:
        oneSlot.getShortType(key, sKey.bucketIndex(), sKey.keyHash()) == KeyLoader.typeAsByteString

        when: 'the key holds a hash'
        def cvHash = new CompressedValue()
        cvHash.keyHash = sKey.keyHash()
        cvHash.compressedData = 'hello'.bytes
        cvHash.dictSeqOrSpType = CompressedValue.SP_TYPE_HH
        oneSlot.put(key, sKey.bucketIndex(), cvHash)
        then:
        oneSlot.getShortType(key, sKey.bucketIndex(), sKey.keyHash()) == KeyLoader.typeAsByteHash

        when: 'the key is removed'
        oneSlot.removeDelay(key, sKey.bucketIndex(), sKey.keyHash())
        then:
        oneSlot.getShortType(key, sKey.bucketIndex(), sKey.keyHash()) == -1

        when: 'the keys are in the key buckets file, the wal is cleared'
        def keyList = batchPut(oneSlot)
        oneSlot.getWalByGroupIndex(0).clear()
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(0)).clear()
        oneSlot.getWalByGroupIndex(Wal.calcWalGroupIndex(1)).clear()

        then: 'the key loader holds the value'
        def loaderKey = keyList[0]
        def sLoaderKey = BaseCommand.slot(loaderKey, slotNumber)
        oneSlot.getShortType(loaderKey, sLoaderKey.bucketIndex(), sLoaderKey.keyHash()) == KeyLoader.typeAsByteString

        when: 'the key is read, so it is in the lru cache'
        def lruKey = keyList[1]
        def sLruKey = BaseCommand.slot(lruKey, slotNumber)
        oneSlot.get(lruKey, sLruKey.bucketIndex(), sLruKey.keyHash())
        then:
        oneSlot.getShortType(lruKey, sLruKey.bucketIndex(), sLruKey.keyHash()) == KeyLoader.typeAsByteString

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test put if seq bigger append to binlog flag controls binlog emission bug 95 14'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.dynConfig.binlogOn = true

        def key = 'seq-bigger-binlog-flag'
        def keyHash = KeyHash.hash(key.bytes)
        def bucketIndex = KeyHash.bucketIndex(keyHash)

        def cv1 = new CompressedValue()
        cv1.seq = 10L
        cv1.keyHash = keyHash
        cv1.expireAt = CompressedValue.NO_EXPIRE
        cv1.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv1.compressedData = 'v1'.bytes

        when: 'putIfSeqBigger with appendToBinlog=false stores value without appending binlog'
        def written1 = oneSlot.putIfSeqBigger(key, bucketIndex, cv1, true, false)

        then:
        written1
        oneSlot.get(key, bucketIndex, keyHash) != null
        oneSlot.seqBinlog.headLsn() == 0L

        when: 'putIfSeqBigger with appendToBinlog=true appends binlog'
        def cv2 = new CompressedValue()
        cv2.seq = 20L
        cv2.keyHash = keyHash
        cv2.expireAt = CompressedValue.NO_EXPIRE
        cv2.dictSeqOrSpType = CompressedValue.NULL_DICT_SEQ
        cv2.compressedData = 'v2'.bytes
        def written2 = oneSlot.putIfSeqBigger(key, bucketIndex, cv2, true, true)

        then:
        written2
        oneSlot.seqBinlog.headLsn() > 0L

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test warm up runs on slot worker eventloop instead of spawning a racing thread'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        def oneSlot = localPersist.oneSlot(slot)

        def slotEventloop = Eventloop.builder()
                .withThreadName('test-slot-worker-warmup')
                .withIdleInterval(Duration.ofMillis(20))
                .build()
        slotEventloop.keepAlive(true)

        def startedLatch = new CountDownLatch(1)
        long[] workerTid = new long[1]
        def workerThread = Thread.start {
            workerTid[0] = Thread.currentThread().threadId()
            startedLatch.countDown()
            slotEventloop.run()
        }
        assert startedLatch.await(5, TimeUnit.SECONDS)

        oneSlot.setSlotWorkerEventloop(slotEventloop)
        localPersist.fixSlotThreadId(slot, workerTid[0])

        def inSlotWorker = new CountDownLatch(1)
        def releaseSlotWorker = new CountDownLatch(1)
        slotEventloop.execute {
            inSlotWorker.countDown()
            releaseSlotWorker.await(5, TimeUnit.SECONDS)
        }
        assert inSlotWorker.await(5, TimeUnit.SECONDS)

        when: 'warmUp is triggered from a foreign thread while slot worker is busy'
        def warmUpFuture = oneSlot.warmUp()
        boolean timedOutWhileWorkerBusy = false
        try {
            warmUpFuture.get(200, TimeUnit.MILLISECONDS)
        } catch (TimeoutException ignored) {
            timedOutWhileWorkerBusy = true
        }

        then: 'warmUp waits for the slot worker instead of running concurrently on a new thread'
        timedOutWhileWorkerBusy
        !warmUpFuture.isDone()

        when: 'slot worker finishes its current task'
        releaseSlotWorker.countDown()
        def warmedCount = warmUpFuture.get(5, TimeUnit.SECONDS)

        then:
        warmedCount >= 0

        cleanup:
        releaseSlotWorker.countDown()
        slotEventloop.breakEventloop()
        workerThread.join(5000)
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        oneSlot.setSlotWorkerEventloop(null)
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    private static int reactorScheduledTaskCount(Eventloop eventloop) {
        var field = Eventloop.getDeclaredField('scheduledTasks')
        field.setAccessible(true)
        return ((ScheduledPriorityQueue) field.get(eventloop)).size()
    }

    def 'test collect throws on a foreign thread'() {
        given: 'a slot whose snow flake is bound to a real worker thread'
        def persistConfig = Config.create()
        ConfVolumeDirsForSlot.initFromConfig(persistConfig, slotNumber)
        new File(Consts.persistDir, "slot-${slot}").deleteDir()

        def snowFlake = new SnowFlake(1, 1)
        def oneSlot = new OneSlot(slot, slotNumber, snowFlake, Consts.persistDir, persistConfig)
        // collect() runs on the slot's own worker; only the snow flake is owned by the foreign thread here
        oneSlot.setOwner(ShardOwner.forCurrentThread(0))
        def owner = new ShardOwner(0, null)
        def bound = new CountDownLatch(1)
        new Thread({
            ShardOwner.bindOnWorkerThread(owner)
            bound.countDown()
        }).start()
        assert bound.await(2, TimeUnit.SECONDS)
        snowFlake.bindOwner(owner)

        when: 'collect runs on the test thread, which is not the snow flake owner'
        oneSlot.collect()

        then:
        thrown(OwnershipViolationException)

        cleanup:
        oneSlot.cleanUp()
        Consts.persistDir.deleteDir()
    }

    private static int freeClosedPort() {
        def ss = new ServerSocket(0)
        int port = ss.getLocalPort()
        ss.close()
        return port
    }

    /** A 12-byte {@code PersistValueMeta} encoding: short 0 marker, shortType, subBlockIndex, segmentIndex, segmentOffset. */
    private static byte[] craftPvm(int segmentIndex, int segmentOffset) {
        def bytes = new byte[12]
        def buf = ByteBuffer.wrap(bytes)
        buf.putShort((short) 0)
        buf.put(KeyLoader.typeAsByteString)
        buf.put((byte) 0)
        buf.putInt(segmentIndex)
        buf.putInt(segmentOffset)
        bytes
    }

    def 'test replication role transitions and upstream lifecycle'() {
        given: 'a slot bound to this thread with a loop, and an upstream port nothing listens on'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.setSlotWorkerEventloop(Eventloop.builder().withCurrentThread().build())
        def closedPort = freeClosedPort()
        def hello = new ReplPayloads.HelloPayload((short) 2, ConfForSlot.global.confBucket.bucketsPerSlot,
                'localhost:6380', 0L, 0L)

        when: 'a downstream replica registers through HELLO'
        oneSlot.getDownstreamRegistry().handleHello(11L, hello)

        then: 'the slot serves it and is not caught up yet'
        oneSlot.hasDownstream()
        oneSlot.isHasDownstreamReplicas()
        oneSlot.isServingSlotForDownstream()
        !oneSlot.downstreamAllCaughtUp()
        !oneSlot.isAsSlave()

        when: 'the slot is demoted to slave'
        oneSlot.prepareForSlaveRole()

        then: 'it is fenced, downstream is closed and binlog is off'
        oneSlot.isReadonly()
        !oneSlot.isCanRead()
        !oneSlot.hasDownstream()
        !oneSlot.dynConfig.isBinlogOn()

        when: 'the slave role is committed against an unreachable upstream'
        oneSlot.commitAsSlaveRole('127.0.0.1', closedPort)
        def firstSession = oneSlot.upstreamSession

        then: 'an upstream session is attached and the slot is not serving downstream'
        oneSlot.isAsSlave()
        oneSlot.hasUpstream()
        oneSlot.upstreamSession != null
        !oneSlot.hasCaughtUpUpstream()
        !oneSlot.isServingSlotForDownstream()
        and: 'with no downstream, every downstream replica is trivially caught up'
        oneSlot.downstreamAllCaughtUp()

        when: 'the same target is committed again while the session is still open'
        oneSlot.commitAsSlaveRole('127.0.0.1', closedPort)

        then: 'the open session is reused instead of re-attaching'
        oneSlot.upstreamSession.is(firstSession)

        when: 'the slot is promoted back to master'
        oneSlot.prepareForMasterRole()

        then: 'the upstream is detached and the slot stays fenced'
        !oneSlot.isAsSlave()
        oneSlot.isReadonly()

        when: 'the master role is committed'
        oneSlot.commitAsMasterRole(999L)

        then: 'reads and writes reopen and the binlog is rebased'
        !oneSlot.isReadonly()
        oneSlot.isCanRead()
        oneSlot.dynConfig.isBinlogOn()
        oneSlot.seqBinlog.replId() == 999L

        when: 'a dual-role migration link is added and dropped'
        oneSlot.addUpstream('127.0.0.1', closedPort)

        then:
        oneSlot.hasUpstream()
        oneSlot.isReadonly()
        !oneSlot.isCanRead()
        oneSlot.dynConfig.isBinlogOn()

        when:
        oneSlot.dropUpstream()

        then:
        !oneSlot.hasUpstream()
        !oneSlot.isReadonly()
        oneSlot.isCanRead()

        when: 'the replication pair is torn down for slot release'
        oneSlot.getDownstreamRegistry().handleHello(12L, hello)
        oneSlot.attachUpstream('127.0.0.1', closedPort)
        oneSlot.closeReplicationForRelease()

        then:
        !oneSlot.hasUpstream()
        !oneSlot.hasDownstream()
        oneSlot.downstreamAllCaughtUp()

        when: 'the test-only session setter clears the session'
        oneSlot.setUpstreamSession(null)

        then:
        !oneSlot.isAsSlave()

        when: 'collect exports the replication metrics'
        oneSlot.attachUpstream('127.0.0.1', closedPort)
        oneSlot.getDownstreamRegistry().handleHello(13L, hello)
        def metrics = oneSlot.collect()

        then:
        metrics.containsKey('repl_as_slave_is_all_caught_up')
        metrics.containsKey('repl_as_master_downstream_count')
        metrics['repl_as_master_downstream_count'] == 1.0d

        when: 'an upstream session is live and the slot is cleaned up'
        oneSlot.getDownstreamRegistry().closeAll()
        oneSlot.attachUpstream('127.0.0.1', closedPort)
        oneSlot.cleanUp()

        then: 'the live session is cleaned up with the slot'
        !oneSlot.hasUpstream()

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test prepare for slave role closes the upstream and a same target commit re attaches incrementally'() {
        given: 'a slot bound to this thread with a loop, a slave of A through the production attachUpstream, with a replication checkpoint'
        LocalPersistTest.prepareLocalPersist((byte) 1, (short) 2)
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        oneSlot.setSlotWorkerEventloop(Eventloop.builder().withCurrentThread().build())
        def closedPort = freeClosedPort()
        oneSlot.setUpstreamCheckpointForTest(55L, 2048L)
        oneSlot.commitAsSlaveRole('127.0.0.1', closedPort)
        def upstreamToA = oneSlot.upstreamSession

        expect: 'a slave of A'
        oneSlot.isAsSlave()
        oneSlot.upstreamSession.is(upstreamToA)
        oneSlot.isReadonly()
        upstreamToA.replId() == 55L

        when: 'REPLICAOF B prepares the slot for the slave role'
        oneSlot.prepareForSlaveRole()

        then: 'the upstream to A is closed and cleared, mirroring prepareForMasterRole - the slot no longer follows anything'
        !oneSlot.isAsSlave()
        oneSlot.upstreamSession == null
        upstreamToA.state() == UpstreamSession.State.CLOSED
        oneSlot.isReadonly()
        !oneSlot.isCanRead()
        !oneSlot.dynConfig.isBinlogOn()

        when: 'the transition aborts and the slot is committed back as a slave of the same master A'
        oneSlot.commitAsSlaveRole('127.0.0.1', closedPort)
        def reattached = oneSlot.upstreamSession

        then: 'a new session is attached that carries the untouched checkpoint, so it handshakes with it and resumes incrementally'
        reattached != null
        !reattached.is(upstreamToA)
        reattached.state() == UpstreamSession.State.HANDSHAKING
        reattached.replId() == 55L
        reattached.appliedLsn() == 2048L
        oneSlot.isAsSlave()

        when: 'the same target is committed again while that session is open'
        oneSlot.commitAsSlaveRole('127.0.0.1', closedPort)

        then: 'the open session is reused'
        oneSlot.upstreamSession.is(reattached)

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test read compressed value from bucket value covers plain and pvm values'() {
        given: 'a slot whose key buckets hold persisted values'
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        and: 'a plain encoded value that is not a PVM'
        def key = 'plain-key'
        def sKey = BaseCommand.slot(key, slotNumber)
        def cv = new CompressedValue()
        cv.keyHash = sKey.keyHash()
        cv.compressedData = 'hello'.bytes
        cv.expireAt = CompressedValue.NO_EXPIRE

        when: 'a non-PVM value is read back'
        def plain = oneSlot.readCompressedValueFromBucketValue(key, sKey.keyHash(), cv.encode())

        then:
        plain != null

        when: 'enough keys are written that the key buckets hold PVM entries'
        ConfForSlot.global.confWal.shortValueSizeTrigger = 100
        def keyList = batchPut(oneSlot, 300, 200, 0, slotNumber)
        def persistedKey = keyList[0]
        def sPersisted = BaseCommand.slot(persistedKey, slotNumber)
        def valueBytes = oneSlot.getKeyLoader()
                .getValueXByKey(sPersisted.bucketIndex(), persistedKey, sPersisted.keyHash()).valueBytes()

        then: 'the bucket entry really is a PVM'
        PersistValueMeta.isPvm(valueBytes)

        when: 'the PVM is read with its own key'
        def decoded = oneSlot.readCompressedValueFromBucketValue(persistedKey, sPersisted.keyHash(), valueBytes)

        then:
        decoded != null

        when: 'the short type is read for a segment-backed key once the WAL no longer shadows it'
        oneSlot.getWalByGroupIndex(0).clear()
        def shortType = oneSlot.getShortType(persistedKey, sPersisted.bucketIndex(), sPersisted.keyHash())

        then:
        shortType == KeyLoader.typeAsByteString

        when: 'the same PVM is read with a different key'
        def mismatched = oneSlot.readCompressedValueFromBucketValue('another-key', sPersisted.keyHash(), valueBytes)

        then: 'the persisted key check rejects it'
        mismatched == null

        when: 'a PVM points past the last segment'
        def beyondMax = oneSlot.readCompressedValueFromBucketValue(persistedKey, sPersisted.keyHash(),
                craftPvm(oneSlot.getChunk().getMaxSegmentIndex() + 1, 0))

        then:
        beyondMax == null

        when: 'a PVM offset is out of bounds for its segment'
        def pvm = PersistValueMeta.decode(valueBytes)
        def segmentBytes = oneSlot.getChunk().readOneSegment(pvm.segmentIndex, false)
        def outOfBounds = oneSlot.readCompressedValueFromBucketValue(persistedKey, sPersisted.keyHash(),
                craftPvm(pvm.segmentIndex, segmentBytes.length))

        then:
        outOfBounds == null

        when: 'a PVM offset leaves no room for a persisted key'
        def noRoomForKey = oneSlot.readCompressedValueFromBucketValue(persistedKey, sPersisted.keyHash(),
                craftPvm(pvm.segmentIndex, segmentBytes.length - 2))

        then:
        noRoomForKey == null

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test remove if seq bigger writes a tombstone only for a newer seq'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def key = 'tombstone-key'
        def sKey = BaseCommand.slot(key, slotNumber)
        def cv = new CompressedValue()
        cv.keyHash = sKey.keyHash()
        cv.compressedData = 'v'.bytes
        cv.expireAt = CompressedValue.NO_EXPIRE
        cv.seq = oneSlot.snowFlake.nextId()
        oneSlot.put(key, sKey.bucketIndex(), cv)

        when: 'the tombstone seq is older than the WAL entry'
        def older = oneSlot.removeIfSeqBigger(key, sKey.bucketIndex(), sKey.keyHash(), cv.seq - 1, false)

        then:
        !older
        oneSlot.exists(key, sKey.bucketIndex(), sKey.keyHash())

        when: 'the tombstone seq is newer'
        def newer = oneSlot.removeIfSeqBigger(key, sKey.bucketIndex(), sKey.keyHash(), cv.seq + 1, false)

        then:
        newer
        !oneSlot.exists(key, sKey.bucketIndex(), sKey.keyHash())

        when: 'the slot is readonly and the caller does not bypass it'
        oneSlot.setReadonly(true)
        oneSlot.removeIfSeqBigger(key, sKey.bucketIndex(), sKey.keyHash(), cv.seq + 2, false)

        then:
        thrown(ReadonlyException)

        when: 'the caller bypasses readonly and suppresses the binlog append'
        oneSlot.setReadonly(false)
        oneSlot.dynConfig.setBinlogOn(true)
        def headBefore = oneSlot.seqBinlog.headLsn()
        def bypassed = oneSlot.removeIfSeqBigger(key, sKey.bucketIndex(), sKey.keyHash(), cv.seq + 3, true, false)

        then:
        bypassed
        oneSlot.seqBinlog.headLsn() == headBefore

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test lru random key short type and key bucket presence'() {
        given: 'a slot whose key buckets hold short values, with the WAL cleared so reads come from the buckets and then the LRU'
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        ConfForSlot.global.confWal.shortValueSizeTrigger = 100
        def keyList = batchPut(oneSlot, 300, 10, 0, slotNumber)
        oneSlot.getWalByGroupIndex(0).clear()
        def firstKey = keyList[0]
        def sFirst = BaseCommand.slot(firstKey, slotNumber)

        expect: 'nothing is cached yet, so the LRU yields no key and an unknown key is in no bucket'
        oneSlot.randomKeyInLRU(0) == null
        oneSlot.randomKeyInLRU(99) == null
        oneSlot.clearKvInTargetWalGroupIndexLRU(99) == 0
        !oneSlot.hasKeyInKeyBuckets(0, 'no-such-key', 1L)

        when: 'the key is read, which caches it in the LRU'
        def bytes = oneSlot.get(firstKey, sFirst.bucketIndex(), sFirst.keyHash())

        then:
        bytes != null
        oneSlot.randomKeyInLRU(0) != null
        oneSlot.hasKeyInKeyBuckets(sFirst.bucketIndex(), firstKey, sFirst.keyHash())
        oneSlot.getShortType(firstKey, sFirst.bucketIndex(), sFirst.keyHash()) == KeyLoader.typeAsByteString

        when: 'a tombstone for another key sits in the WAL'
        def goneKey = 'gone-key'
        def sGone = BaseCommand.slot(goneKey, slotNumber)
        def cvGone = new CompressedValue()
        cvGone.keyHash = sGone.keyHash()
        cvGone.compressedData = 'v'.bytes
        cvGone.seq = oneSlot.snowFlake.nextId()
        oneSlot.put(goneKey, sGone.bucketIndex(), cvGone)
        oneSlot.dynConfig.setBinlogOn(true)
        oneSlot.removeDelay(goneKey, sGone.bucketIndex(), sGone.keyHash())

        then: 'the WAL answers with the tombstone'
        oneSlot.getShortType(goneKey, sGone.bucketIndex(), sGone.keyHash()) == -1
        oneSlot.get(goneKey, sGone.bucketIndex(), sGone.keyHash()) == null

        when: 'a short value with a near expiry is persisted and cached in the LRU'
        def ttlKey = 'ttl-lru-key'
        def sTtl = BaseCommand.slot(ttlKey, slotNumber)
        def expireAtSoon = System.currentTimeMillis() + 600
        def ttlList = Mock.prepareShortValueList(1, sTtl.bucketIndex()) { v ->
            // the expiry must live inside the encoded value, because the LRU only sees the encoded bytes
            def cvTtl = new CompressedValue()
            cvTtl.keyHash = sTtl.keyHash()
            cvTtl.compressedData = new byte[8]
            cvTtl.seq = v.seq()
            cvTtl.expireAt = expireAtSoon
            new Wal.V(v.seq(), v.bucketIndex(), sTtl.keyHash(), expireAtSoon,
                    v.spType(), ttlKey, cvTtl.encode())
        }
        oneSlot.keyLoader.persistShortValueListBatchInOneWalGroup(Wal.calcWalGroupIndex(sTtl.bucketIndex()), ttlList)
        def cached = oneSlot.get(ttlKey, sTtl.bucketIndex(), sTtl.keyHash())

        then: 'it is cached and reported as a string'
        cached != null
        oneSlot.getShortType(ttlKey, sTtl.bucketIndex(), sTtl.keyHash()) == KeyLoader.typeAsByteString

        when: 'the expiry passes'
        Thread.sleep(700)
        def afterExpiry = oneSlot.getShortType(ttlKey, sTtl.bucketIndex(), sTtl.keyHash())

        then: 'the cached entry is reported as gone and evicted from the LRU'
        afterExpiry == -1
        oneSlot.kvLRUMissTotal > 0

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test bulk load lru re init and big key monitoring'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def savedMaxSize = ConfForSlot.global.lruKeyAndCompressedValueEncoded.maxSize

        when: 'bulk-load mode is toggled'
        oneSlot.setBulkLoad(true)
        oneSlot.resetWritePositionAfterBulkLoad()
        oneSlot.setBulkLoad(false)

        then:
        noExceptionThrown()

        when: 'the LRU is re-initialised with stats removal and a tiny max size'
        ConfForSlot.global.lruKeyAndCompressedValueEncoded.maxSize = 1
        oneSlot.initLRU(true)

        then: 'the per-group floor of 10 is applied'
        oneSlot.kvByWalGroupIndexLRUCountTotal() == 0

        when: 'a key is tracked as big, then overwritten by a small value'
        oneSlot.monitorBigKeyByValueLength('big', ConfForGlobal.bigKeyLengthCheckMinSize)
        oneSlot.bigKeyTopK.size() == 1
        oneSlot.monitorBigKeyByValueLength('big', 1)

        then: 'the small overwrite drops it again'
        oneSlot.bigKeyTopK.size() == 0

        when: 'the LRU is re-initialised without stats removal'
        oneSlot.initLRU(false)

        then:
        noExceptionThrown()

        when: 'the slot is flushed with the binlog append requested while the binlog is on'
        oneSlot.dynConfig.setBinlogOn(true)
        oneSlot.flush(true)
        oneSlot.dynConfig.setBinlogOn(false)
        oneSlot.flush(false)

        then:
        noExceptionThrown()

        cleanup:
        ConfForSlot.global.lruKeyAndCompressedValueEncoded.maxSize = savedMaxSize
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test interval delete and truncate tolerate a slot without key loader or chunk'() {
        given: 'a mock slot with no key loader and no chunk'
        def oneSlot = new OneSlot(slot, Consts.slotDir, null, null)
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))

        when:
        oneSlot.intervalDeleteOverwriteBigStringFiles()
        oneSlot.truncateChunkFile(0)
        oneSlot.doTask(0)

        then:
        noExceptionThrown()
        oneSlot.getWalGroupNumber() == 1

        when: 'a bare slot with no big key index monitors a big value'
        def bare = new OneSlot(slot)
        bare.monitorBigKeyByValueLength('k', ConfForGlobal.bigKeyLengthCheckMinSize)

        then: 'there is nothing to record it in'
        noExceptionThrown()
        bare.bigKeyTopK == null

        cleanup:
        oneSlot.cleanUp()
    }

    def 'test collect exports big string file metrics'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def bigStringFiles = oneSlot.getBigStringFiles()
        def key = 'collect-big-string-key'
        def sKey = BaseCommand.slot(key, slotNumber)
        long uuid = 123456789L
        def payload = new byte[4096]

        when: 'a big string file is written, read back and deleted'
        bigStringFiles.writeBigStringBytes(uuid, sKey.bucketIndex(), sKey.keyHash(), payload)
        def readBack = bigStringFiles.getBigStringBytes(uuid, sKey.bucketIndex(), sKey.keyHash())
        def deleted = bigStringFiles.deleteBigStringFileIfExist(uuid, sKey.bucketIndex(), sKey.keyHash())
        def metrics = oneSlot.collect()

        then: 'every big string metric block is exported'
        readBack.length == payload.length
        deleted
        metrics['big_string_files_read_file_count'] == 1.0d
        metrics['big_string_files_write_file_count'] == 1.0d
        metrics['big_string_files_delete_file_count'] == 1.0d
        metrics.containsKey('big_string_files_read_file_cost_us_avg')
        metrics.containsKey('big_string_files_write_byte_length_avg')
        metrics.containsKey('big_string_files_delete_byte_length_avg')

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test persist and clear wal persists entries and clears wal'() {
        given:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)
        def shortKey = 'wal-clear-short'
        def longKey = 'wal-clear-long'
        def shortSKey = BaseCommand.slot(shortKey, slotNumber)
        def longSKey = BaseCommand.slot(longKey, slotNumber)
        def shortCv = new CompressedValue()
        shortCv.seq = oneSlot.snowFlake.nextId()
        shortCv.keyHash = shortSKey.keyHash()
        shortCv.compressedData = 'short'.bytes
        def longCv = new CompressedValue()
        longCv.seq = oneSlot.snowFlake.nextId()
        longCv.keyHash = longSKey.keyHash()
        longCv.compressedData = ('v' * 200).bytes
        oneSlot.put(shortKey, shortSKey.bucketIndex(), shortCv)
        oneSlot.put(longKey, longSKey.bucketIndex(), longCv)
        assert oneSlot.getWalKeyCount() == 2

        when:
        def persistedCount = oneSlot.persistAndClearWal()

        then:
        persistedCount == 2
        oneSlot.getWalKeyCount() == 0
        oneSlot.get(shortKey, shortSKey.bucketIndex(), shortSKey.keyHash()) != null
        oneSlot.get(longKey, longSKey.bucketIndex(), longSKey.keyHash()) != null

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }
}
