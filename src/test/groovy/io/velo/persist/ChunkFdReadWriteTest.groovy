package io.velo.persist

import spock.lang.Specification

import io.velo.ConfForSlot

class ChunkFdReadWriteTest extends Specification {
    def 'test write and read'() {
        given:
        def oneFile1 = new File('/tmp/test-chunk-fd-read-write-1')
        if (oneFile1.exists()) {
            oneFile1.delete()
        }
        def oneFile11 = new File('/tmp/test-chunk-fd-read-write-2')
        if (oneFile11.exists()) {
            oneFile11.delete()
        }

        ConfForSlot.global.confChunk.segmentLength = KeyLoader.KEY_BUCKET_ONE_COST_SIZE
        ConfForSlot.global.confChunk.lruPerFd.maxSize = 10

        and:
        def fdChunk = new ChunkFdReadWrite('test', oneFile1)
        fdChunk.initByteBuffers(0)
        println fdChunk
        println 'in memory size estimate: ' + fdChunk.estimate(new StringBuilder())

        def metricsBefore = fdChunk.collect()
        fdChunk.readCountTotal = 1
        fdChunk.writeCountTotal = 1
        fdChunk.lruHitCounter = 1
        fdChunk.lruMissCounter = 1
        def metricsAfter = fdChunk.collect()

        def segmentLength = ConfForSlot.global.confChunk.segmentLength

        when:
        // lru off
        ConfForSlot.global.confChunk.lruPerFd.maxSize = 0
        def fdChunk11 = new ChunkFdReadWrite('test11', oneFile11)
        fdChunk11.initByteBuffers(0)
        then:
        metricsBefore.containsKey('fd_c_0_write_index')
        metricsAfter.containsKey('fd_c_0_read_count_total')
        metricsAfter.containsKey('fd_c_0_write_count_total')
        metricsAfter.containsKey('fd_c_0_lru_hit_ratio')
        fdChunk11 != null
        fdChunk11.estimate(new StringBuilder()) > 0

        when:
        int loop = 10
        int[] array = new int[loop]
        loop.times { i ->
            byte[] bytes
            if (i == 0) {
                bytes = new byte[segmentLength - 1]
            } else {
                bytes = new byte[segmentLength]
                Arrays.fill(bytes, (byte) i)
            }

            def f1 = fdChunk.writeOneSegment(i, bytes, false)
            fdChunk11.writeOneSegment(i, bytes, false)
            if (i == 9) {
                f1 = fdChunk.writeOneSegment(i, bytes, true)
            }
            array[i] = f1
        }
        then:
        array.every { it == segmentLength }
        fdChunk.readOneSegment(0, false).length == segmentLength
        fdChunk.readOneSegment(0, true).length == segmentLength
        fdChunk.readOneSegment(0, true).length == segmentLength
        fdChunk11.readOneSegment(0, true).length == segmentLength
        fdChunk.readSegmentsForMerge(0, loop).length == segmentLength * loop
        fdChunk.readBatchForRepl(0).length == segmentLength * loop

        when:
        fdChunk.writeSegmentsBatch(100, new byte[segmentLength * ChunkFdReadWrite.BATCH_ONCE_SEGMENT_COUNT_WRITE], false)
        then:
        fdChunk.readOneSegment(100 + ChunkFdReadWrite.BATCH_ONCE_SEGMENT_COUNT_WRITE - 1, false).length == segmentLength

        when:
        fdChunk.writeSegmentsBatch(100, new byte[segmentLength * ChunkFdReadWrite.BATCH_ONCE_SEGMENT_COUNT_WRITE], true)
        then:
        fdChunk.readOneSegment(100 + ChunkFdReadWrite.BATCH_ONCE_SEGMENT_COUNT_WRITE - 1, false).length == segmentLength

        when:
        boolean exception = false
        try {
            fdChunk.writeSegmentsBatch(0, new byte[segmentLength * 2], true)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            fdChunk.writeOneSegment(0, new byte[segmentLength * 2], true)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            fdChunk.readOneSegment(-1, false)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            fdChunk.readOneSegment(ConfForSlot.global.confChunk.segmentNumberPerFd, false)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            fdChunk.readSegmentsForMerge(0, ChunkFdReadWrite.BATCH_ONCE_SEGMENT_COUNT_FOR_MERGE + 1)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        def oldWriteIndex = fdChunk.writeIndex
        fdChunk.writeIndex = 1
        def bytesForMerge = fdChunk.readSegmentsForMerge(10, loop)
        fdChunk.writeIndex = oldWriteIndex
        then:
        bytesForMerge == null

        when:
        oldWriteIndex = fdChunk.writeIndex
        fdChunk.writeIndex = 4096
        def bytesX = fdChunk.readSegmentsForMerge(0, 10)
        fdChunk.writeIndex = oldWriteIndex
        then:
        bytesX.length == 4096

        when:
        exception = false
        oldWriteIndex = fdChunk.writeIndex
        fdChunk.writeIndex = 10
        try {
            fdChunk.readSegmentsForMerge(0, 10)
        } catch (RuntimeException e) {
            println e.message
            exception = true
        } finally {
            fdChunk.writeIndex = oldWriteIndex
        }
        then:
        !exception

        cleanup:
        fdChunk.truncate()
        fdChunk.cleanUp()
        fdChunk11.truncate()
        fdChunk11.cleanUp()
        oneFile1.delete()
        oneFile11.delete()
    }
}
