package io.velo.persist

import org.apache.commons.io.FileUtils
import spock.lang.Specification

import io.velo.ConfForSlot

class KeyBucketFdReadWriteTest extends Specification {
    def 'test write and read'() {
        given:
        def oneFile2 = new File('/tmp/test-key-bucket-fd-read-write-1')
        if (oneFile2.exists()) {
            oneFile2.delete()
        }
        FileUtils.touch(oneFile2)
        def oneFile22 = new File('/tmp/test-key-bucket-fd-read-write-2')
        if (oneFile22.exists()) {
            oneFile22.delete()
        }

        ConfForSlot.global.confBucket.lruPerFd.maxSize = 10

        and:
        def fdKeyBucket = new KeyBucketFdReadWrite('test2', oneFile2)
        fdKeyBucket.initByteBuffers(0)
        println fdKeyBucket
        println 'in memory size estimate: ' + fdKeyBucket.estimate(new StringBuilder())

        def metricsBefore = fdKeyBucket.collect()
        fdKeyBucket.afterReadCompressCountTotal = 1
        fdKeyBucket.afterReadCompressBytesTotalLength = 100
        fdKeyBucket.afterReadCompressedBytesTotalLength = 50
        fdKeyBucket.readCountTotal = 1
        fdKeyBucket.writeCountTotal = 1
        fdKeyBucket.lruHitCounter = 1
        fdKeyBucket.lruMissCounter = 1
        def metricsAfter = fdKeyBucket.collect()

        def bucketLength = KeyLoader.KEY_BUCKET_ONE_COST_SIZE
        def oneChargeBucketNumber = ConfForSlot.global.confWal.oneChargeBucketNumber

        when:
        // lru off
        ConfForSlot.global.confBucket.lruPerFd.maxSize = 0
        def fdKeyBucket22 = new KeyBucketFdReadWrite('test22', oneFile22)
        fdKeyBucket22.initByteBuffers(0)
        then:
        metricsBefore.containsKey('fd_k_0_write_index')
        metricsAfter.containsKey('fd_k_0_after_read_compress_ratio')
        metricsAfter.containsKey('fd_k_0_read_count_total')
        metricsAfter.containsKey('fd_k_0_write_count_total')
        metricsAfter.containsKey('fd_k_0_lru_hit_ratio')
        metricsAfter.containsKey('fd_k_0_after_lru_read_decompress_time_avg_us')
        fdKeyBucket22 != null
        fdKeyBucket22.estimate(new StringBuilder()) > 0

        when:
        int loop = 10
        int[] array = new int[loop]
        loop.times { i ->
            byte[] bytes
            if (i == 0) {
                bytes = new byte[bucketLength - 1]
            } else {
                bytes = new byte[bucketLength]
                Arrays.fill(bytes, (byte) i)
            }

            array[i] = fdKeyBucket.writeOneBucket(i, bytes)
            fdKeyBucket22.writeOneBucket(i, bytes)
        }
        fdKeyBucket.writeSharedBytesForKeyBucketsInOneWalGroup(1 * oneChargeBucketNumber, new byte[oneChargeBucketNumber * bucketLength])
        then:
        array.every { it == bucketLength }
        fdKeyBucket.readOneBucket(0, false).length == bucketLength
        fdKeyBucket.readOneBucket(0, true).length == bucketLength
        fdKeyBucket.readOneBucket(0, true).length == bucketLength
        fdKeyBucket22.readOneBucket(0, true).length == bucketLength
        fdKeyBucket.readKeyBucketsSharedBytesInOneWalGroup(1 * oneChargeBucketNumber) != null

        when:
        // write evicts from LRU
        fdKeyBucket.writeOneBucket(0, new byte[bucketLength])
        then:
        !fdKeyBucket.oneBucketBytesByIndexLRU.containsKey(0)

        when:
        boolean exception = false
        try {
            fdKeyBucket.writeOneBucket(0, new byte[bucketLength * 2])
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            fdKeyBucket.writeSharedBytesForKeyBucketsInOneWalGroup(0, new byte[bucketLength])
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            fdKeyBucket.readOneBucket(-1, true)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            fdKeyBucket.readOneBucket(ConfForSlot.global.confBucket.bucketsPerSlot, true)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        def oldWriteIndex = fdKeyBucket.writeIndex
        fdKeyBucket.writeIndex = 1
        def bytesNull = fdKeyBucket.readKeyBucketsSharedBytesInOneWalGroup(oneChargeBucketNumber)
        fdKeyBucket.writeIndex = oldWriteIndex
        then:
        bytesNull == null

        when:
        oldWriteIndex = fdKeyBucket.writeIndex
        fdKeyBucket.writeIndex = bucketLength
        def bytesPartial = fdKeyBucket.readKeyBucketsSharedBytesInOneWalGroup(0)
        fdKeyBucket.writeIndex = oldWriteIndex
        then:
        bytesPartial.length == bucketLength

        cleanup:
        fdKeyBucket.truncate()
        fdKeyBucket.cleanUp()
        fdKeyBucket22.truncate()
        fdKeyBucket22.cleanUp()
        oneFile2.delete()
        oneFile22.delete()
    }

    def 'test warm up'() {
        given:
        def oneFile2 = new File('/tmp/test-key-bucket-fd-read-write-warmup')
        if (oneFile2.exists()) {
            oneFile2.delete()
        }
        FileUtils.touch(oneFile2)

        ConfForSlot.global.confBucket.lruPerFd.maxSize = 0

        def fdKeyBucket = new KeyBucketFdReadWrite('test2', oneFile2)
        fdKeyBucket.initByteBuffers(0)

        when:
        // no data
        fdKeyBucket.warmUp()
        fdKeyBucket.warmUp()
        then:
        fdKeyBucket.lruSize() == 0

        when:
        fdKeyBucket.writeOneBucket(0, new byte[KeyLoader.KEY_BUCKET_ONE_COST_SIZE])
        fdKeyBucket.writeOneBucket(1, new byte[KeyLoader.KEY_BUCKET_ONE_COST_SIZE])
        def n0 = fdKeyBucket.warmUp()
        then:
        n0 != 0
        fdKeyBucket.lruSize() == 2

        cleanup:
        fdKeyBucket.truncate()
        fdKeyBucket.cleanUp()
        oneFile2.delete()
    }

    def 'test read one bucket for read only reuses buffer'() {
        given:
        def oneFile = new File('/tmp/test-key-bucket-fd-read-write-ro')
        if (oneFile.exists()) {
            oneFile.delete()
        }
        FileUtils.touch(oneFile)

        ConfForSlot.global.confBucket.lruPerFd.maxSize = 10

        def fdKeyBucket = new KeyBucketFdReadWrite('test-ro', oneFile)
        fdKeyBucket.initByteBuffers(0)

        def bucketLength = KeyLoader.KEY_BUCKET_ONE_COST_SIZE
        byte[] payload0 = new byte[bucketLength]
        byte[] payload1 = new byte[bucketLength]
        Arrays.fill(payload0, (byte) 7)
        Arrays.fill(payload1, (byte) 19)

        when:
        fdKeyBucket.writeOneBucket(0, payload0)
        fdKeyBucket.writeOneBucket(1, payload1)
        def missRead = fdKeyBucket.readOneBucketForReadOnly(0, true)
        def copyMiss = Arrays.copyOf(missRead, missRead.length)
        def hitRead0 = fdKeyBucket.readOneBucketForReadOnly(0, true)
        def copyHit0 = Arrays.copyOf(hitRead0, hitRead0.length)
        def missRead1 = fdKeyBucket.readOneBucketForReadOnly(1, true)
        def hitRead1 = fdKeyBucket.readOneBucketForReadOnly(1, true)

        then:
        Arrays.equals(copyMiss, payload0)
        Arrays.equals(copyHit0, payload0)
        Arrays.equals(missRead1, payload1)
        Arrays.equals(hitRead1, payload1)
        missRead.is(missRead1)
        hitRead0.is(hitRead1)
        fdKeyBucket.lruMissCounter == 2
        fdKeyBucket.lruHitCounter == 2

        when:
        def owningRead = fdKeyBucket.readOneBucket(0, true)
        then:
        Arrays.equals(owningRead, payload0)
        !owningRead.is(hitRead1)

        cleanup:
        fdKeyBucket.truncate()
        fdKeyBucket.cleanUp()
        oneFile.delete()
    }

    def 'test full capacity direct mapped cache'() {
        given:
        def oneFile = new File('/tmp/test-key-bucket-fd-read-write-full')
        if (oneFile.exists()) {
            oneFile.delete()
        }
        FileUtils.touch(oneFile)

        def oldMaxSize = ConfForSlot.global.confBucket.lruPerFd.maxSize
        ConfForSlot.global.confBucket.lruPerFd.maxSize = ConfForSlot.global.confBucket.bucketsPerSlot

        def fdKeyBucket = new KeyBucketFdReadWrite('test-full', oneFile)
        fdKeyBucket.initByteBuffers(0)

        def bucketLength = KeyLoader.KEY_BUCKET_ONE_COST_SIZE
        byte[] payload = new byte[bucketLength]
        Arrays.fill(payload, (byte) 9)

        when:
        fdKeyBucket.writeOneBucket(0, payload)
        def r1 = fdKeyBucket.readOneBucket(0, true)
        def r2 = fdKeyBucket.readOneBucket(0, true)

        then:
        fdKeyBucket.isFullBucketCache
        fdKeyBucket.lruContainsKey(0)
        fdKeyBucket.lruSize() == 1
        Arrays.equals(r1, payload)
        Arrays.equals(r2, payload)
        fdKeyBucket.lruMissCounter == 1
        fdKeyBucket.lruHitCounter == 1
        fdKeyBucket.estimate(new StringBuilder()) > 0

        when:
        fdKeyBucket.writeOneBucket(0, payload)
        then:
        !fdKeyBucket.lruContainsKey(0)
        fdKeyBucket.lruSize() == 0

        when:
        fdKeyBucket.readOneBucket(0, true)
        fdKeyBucket.truncate()
        then:
        !fdKeyBucket.lruContainsKey(0)
        fdKeyBucket.lruSize() == 0

        cleanup:
        ConfForSlot.global.confBucket.lruPerFd.maxSize = oldMaxSize
        fdKeyBucket.cleanUp()
        oneFile.delete()
    }
}
