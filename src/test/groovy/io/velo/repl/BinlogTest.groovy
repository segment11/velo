package io.velo.repl

import io.velo.ConfForSlot
import io.velo.persist.*
import io.velo.repl.incremental.XFlush
import io.velo.repl.incremental.XSkipApply
import io.velo.repl.incremental.XWalV
import spock.lang.Specification
import spock.lang.Stepwise

import java.nio.ByteBuffer

@Stepwise
class BinlogTest extends Specification {
    final short slot = 0

    def 'test append'() {
        given:
        ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount = 2

        println Binlog.oneFileMaxSegmentCount()

        def bytesWithFileIndexAndOffset = new Binlog.BytesWithFileIndexAndOffset(new byte[10], 0, 0)
        println bytesWithFileIndexAndOffset
        def fileIndexAndOffset = new Binlog.FileIndexAndOffset(1, 1)
        println fileIndexAndOffset
        println fileIndexAndOffset.asReplOffset()

        expect:
        !fileIndexAndOffset.equals(null)
        !fileIndexAndOffset.equals(new Object())
        fileIndexAndOffset != bytesWithFileIndexAndOffset
        fileIndexAndOffset == new Binlog.FileIndexAndOffset(1, 1)
        fileIndexAndOffset != new Binlog.FileIndexAndOffset(1, 0)
        fileIndexAndOffset != new Binlog.FileIndexAndOffset(0, 1)
        new Binlog.BytesWithFileIndexAndOffset(new byte[10], 1, 0) > new Binlog.BytesWithFileIndexAndOffset(new byte[10], 0, 0)
        new Binlog.BytesWithFileIndexAndOffset(new byte[10], 1, 1) > new Binlog.BytesWithFileIndexAndOffset(new byte[10], 1, 0)
        Binlog.marginFileOffset(100) == 0
        Binlog.marginFileOffset(1024 * 1024 + 100) == 1024 * 1024

        when:
        def oneSlot = new OneSlot(slot)
        def dynConfig = new DynConfig(slot, DynConfigTest.tmpFile, oneSlot)
        def dynConfig2 = new DynConfig(slot, DynConfigTest.tmpFile2, oneSlot)
        dynConfig.binlogOn = true
        dynConfig2.binlogOn = false
        def binlog = new Binlog(slot, Consts.slotDir, dynConfig)
        println binlog
        println binlog.currentFileIndexAndOffset()
        println binlog.earliestFileIndexAndOffset()
        println binlog.currentReplOffset()
        println binlog.diskUsage
        println 'in memory size estimate: ' + binlog.estimate(new StringBuilder())
        println binlog.readTimeAvgUs

        final File slotDir2 = new File('/tmp/velo-data/test-persist/test-slot2')
        if (!slotDir2.exists()) {
            slotDir2.mkdir()
            def binlogDir2 = new File(slotDir2, 'binlog')
            if (!binlogDir2.exists()) {
                binlogDir2.mkdir()
            }
            new File(binlogDir2, 'test.txt').text = 'test'
        }
        def binlog2 = new Binlog(slot, slotDir2, dynConfig2)
        and:
        def vList = Mock.prepareValueList(11)
        for (v in vList[0..9]) {
            binlog.append(new XWalV(v))
            binlog2.append(new XWalV(v))
        }
        then:
        1 == 1

        when:
        boolean exception = false
        try {
            binlog.readPrevRafOneSegment(1, 0)
        } catch (IOException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            binlog.readPrevRafOneSegment(-1, 0)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        try {
            binlog.prevRaf(-1) == null
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        def oneFileMaxLength = ConfForSlot.global.confRepl.binlogOneFileMaxLength
        def oneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength
        binlog.resetCurrentFileOffset oneFileMaxLength - 1
        for (v in vList[0..9]) {
            binlog.append(new XWalV(v))
        }
        then:
        binlog.currentFileIndex == 1
        binlog.prevRaf(0) != null
        binlog.readPrevRafOneSegment(0, 0).length == oneSegmentLength
        binlog.readPrevRafOneSegment(1, 0).length < oneSegmentLength
        binlog.readTimeAvgUs > 0

        when:
        binlog.resetCurrentFileOffset oneSegmentLength - 1
        for (v in vList[0..9]) {
            binlog.append(new XWalV(v))
        }
        binlog.resetCurrentFileOffset oneSegmentLength * 2 - 1
        for (v in vList[0..9]) {
            binlog.append(new XWalV(v))
        }
        binlog.resetCurrentFileOffset oneSegmentLength * 3 - 1
        for (v in vList[0..9]) {
            binlog.append(new XWalV(v))
        }
        def lastAppendFileOffset = binlog.currentFileOffset
        binlog.resetCurrentFileOffset oneSegmentLength * 4
        // for cache
        def bytes = binlog.readPrevRafOneSegment(binlog.currentFileIndex, oneSegmentLength)
        then:
        bytes != null

        when:
        exception = false
        try {
            binlog.readPrevRafOneSegment(binlog.currentFileIndex, oneSegmentLength * 10)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        final File slotDir3 = new File('/tmp/velo-data/test-persist/test-slot3')
        if (!slotDir3.exists()) {
            slotDir3.mkdir()
        }
        def exactEofBinlog = new Binlog(slot, slotDir3, dynConfig2)
        exactEofBinlog.prevRaf(exactEofBinlog.currentFileIndex).setLength(oneSegmentLength)
        def exactFileLength = oneSegmentLength
        bytes = exactEofBinlog.readPrevRafOneSegment(exactEofBinlog.currentFileIndex, exactFileLength)
        then:
        bytes == null

        when:
        exception = false
        try {
            exactEofBinlog.readPrevRafOneSegment(exactEofBinlog.currentFileIndex, exactFileLength + oneSegmentLength)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exactEofBinlog.cleanUp()
        slotDir3.deleteDir()
        then:
        true

        when:
        exception = false
        try {
            binlog.readPrevRafOneSegment(0, 1)
        } catch (IllegalArgumentException ignored) {
            exception = true
        }
        then:
        exception

        when:
        // current file index == 1
        def oldCurrentFileIndex = binlog.currentFileIndex
        binlog.cleanUp()
        // load again
        binlog = new Binlog(slot, Consts.slotDir, dynConfig)
        then:
        binlog.currentFileIndex == oldCurrentFileIndex
        binlog.currentFileOffset == lastAppendFileOffset
        binlog.prevRaf(0) != null

        when:
        ConfForSlot.global.confRepl.binlogFileKeepMaxCount = 1
        binlog.resetCurrentFileOffset oneFileMaxLength - 1
        // trigger remove old file
        for (v in vList[0..9]) {
            binlog.append(new XWalV(v))
        }
        then:
        binlog.currentFileIndex == 2

        when:
        binlog.resetCurrentFileOffset oneSegmentLength
        def xWalV = new XWalV(vList[0])
        binlog.append(xWalV)
        then:
        binlog.currentFileOffset == oneSegmentLength + xWalV.encodedLength()

        when:
        exception = false
        def testBinlogContent = new BinlogContent() {
            @Override
            BinlogContent.Type type() {
                return null
            }

            @Override
            int encodedLength() {
                return 0
            }

            @Override
            byte[] encodeWithType() {
                new byte[oneSegmentLength]
            }

            @Override
            void apply(short slot, ReplPair replPair) {

            }
        }
        try {
            binlog.append(testBinlogContent)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        // write from master
        when:
        def oneSegmentBytes = new byte[oneSegmentLength]
        // write to current file index
        binlog.writeFromMasterOneSegmentBytes(oneSegmentBytes, 2, 0)
        then:
        binlog.currentFileOffset == oneSegmentLength

        when:
        binlog.writeFromMasterOneSegmentBytes(oneSegmentBytes, 2, oneFileMaxLength - oneSegmentLength)
        then:
        // create next file
        binlog.currentFileIndex == 3
        binlog.currentFileOffset == 0

        when:
        // write perv again
        binlog.writeFromMasterOneSegmentBytes(oneSegmentBytes, 2, 0)
        then:
        // not change
        binlog.currentFileIndex == 3
        binlog.currentFileOffset == 0

        when:
        // write to next file not created yet
        binlog.writeFromMasterOneSegmentBytes(oneSegmentBytes, 4, 0)
        then:
        // change to bigger file index
        binlog.currentFileIndex == 4
        binlog.currentFileOffset == oneSegmentLength

        when:
        // write to next file not created yet
        binlog.writeFromMasterOneSegmentBytes(oneSegmentBytes, 5, oneFileMaxLength - oneSegmentLength)
        then:
        // create next file
        binlog.currentFileIndex == 6
        binlog.currentFileOffset == 0

        when:
        oneSegmentBytes = new byte[oneSegmentLength / 2]
        binlog.writeFromMasterOneSegmentBytes(oneSegmentBytes, 5, oneFileMaxLength - oneSegmentLength)
        then:
        // not change as current file index is bigger
        binlog.currentFileIndex == 6
        binlog.currentFileOffset == 0

        when:
        // test padding binlog content
        def paddingBinlogContent = new Binlog.PaddingBinlogContent(new byte[10])
        paddingBinlogContent.apply(slot, null)
        then:
        paddingBinlogContent.type() == null
        paddingBinlogContent.encodedLength() == 10
        paddingBinlogContent.encodeWithType().length == 10

        when:
        binlog.moveToNextSegment(true)
        then:
        binlog.currentFileIndex == 6
        binlog.currentFileOffset == oneSegmentLength

        when:
        binlog.resetCurrentFileOffset oneSegmentLength + 1
        binlog.moveToNextSegment()
        then:
        binlog.currentFileIndex == 6
        binlog.currentFileOffset == oneSegmentLength * 2

        when:
        binlog.resetCurrentFileOffset oneFileMaxLength - oneSegmentLength + 1
        binlog.moveToNextSegment()
        then:
        binlog.currentFileIndex == 7
        binlog.currentFileOffset == 0

        when:
        binlog.moveToNextSegment(false)
        then:
        binlog.currentFileIndex == 7
        binlog.currentFileOffset == 0

        when:
        binlog.moveToNextSegment(true)
        then:
        binlog.currentFileIndex == 7
        binlog.currentFileOffset == oneSegmentLength

        when:
        binlog.resetCurrentFileOffset oneFileMaxLength - oneSegmentLength
        binlog.moveToNextSegment(true)
        then:
        binlog.currentFileIndex == 8
        binlog.currentFileOffset == 0

        when:
        binlog.reopenAtFileIndexAndMarginOffset(9, 0)
        then:
        binlog.currentFileIndex == 9
        binlog.currentFileOffset == 0

        when:
        binlog.reopenAtFileIndexAndMarginOffset(9, oneSegmentLength)
        then:
        binlog.currentFileIndex == 9
        binlog.currentFileOffset == oneSegmentLength

        when:
        binlog.reopenAtFileIndexAndMarginOffset(9, 0)
        then:
        binlog.currentFileIndex == 9
        binlog.currentFileOffset == 0

        when:
        exception = false
        oneSegmentBytes = new byte[oneSegmentLength + 1]
        try {
            binlog.writeFromMasterOneSegmentBytes(oneSegmentBytes, 5, 0)
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        dynConfig.binlogOn = false
        binlog.writeFromMasterOneSegmentBytes(oneSegmentBytes, 5, 0)
        then:
        1 == 1

        cleanup:
        println 'in memory size estimate: ' + binlog.estimate(new StringBuilder())
        binlog.truncateAll()
        binlog.cleanUp()
        Consts.slotDir.deleteDir()
        slotDir2.deleteDir()

        ConfForSlot.global.confRepl.binlogFileKeepMaxCount = 10
    }

    def 'test reopen at file index and margin offset is destructive above rebase point (bug 68)'() {
        given:
        def savedCacheMaxCount = ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount
        ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount = 100
        def oneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength

        def oneSlot = new OneSlot(slot)
        def dynConfig = new DynConfig(slot, DynConfigTest.tmpFile, oneSlot)
        dynConfig.binlogOn = true
        def slotDir = new File('/tmp/velo-data/test-persist/test-slot-rebase')
        slotDir.deleteDir()
        slotDir.mkdirs()
        def binlog = new Binlog(slot, slotDir, dynConfig)
        def binlogDir = new File(slotDir, 'binlog')

        and: 'write one segment into files 0..3 plus a stale second segment into file 3'
        def fillBytes = new byte[oneSegmentLength]
        Arrays.fill(fillBytes, (byte) 7)
        (0..3).each { fi -> binlog.writeFromMasterOneSegmentBytes(fillBytes, fi, 0) }
        binlog.writeFromMasterOneSegmentBytes(fillBytes, 3, oneSegmentLength)
        // cache a raf for a stale higher file so the rebase must close it before deleting the file
        binlog.prevRaf(2)

        expect:
        binlog.currentFileIndex == 3
        new File(binlogDir, 'binlog-2').exists()
        new File(binlogDir, 'binlog-3').exists()

        when: 'rebase down to an older master position: file 1 at offset 0'
        binlog.reopenAtFileIndexAndMarginOffset(1, 0)

        then: 'current position is the rebase point'
        binlog.currentFileIndex == 1
        binlog.currentFileOffset == 0
        and: 'files above the rebase file are deleted'
        !new File(binlogDir, 'binlog-2').exists()
        !new File(binlogDir, 'binlog-3').exists()
        and: 'the target file is truncated to the margin offset'
        new File(binlogDir, 'binlog-1').length() == 0
        and: 'stale read-cache bytes at the rebased current file are gone (no stale segment returned)'
        binlog.readPrevRafOneSegment(1, 0) == null

        when: 'reserve a fresh segment as OneSlot.resetAsMaster does right after the rebase'
        binlog.moveToNextSegment(true)

        then: 'diskUsage stays in sync with the actual on-disk bytes (bug 68, finding 2)'
        binlog.currentFileOffset == oneSegmentLength
        binlog.diskUsage == 2 * oneSegmentLength

        when: 'a newly constructed Binlog reopens at the rebased position, not the stale high file'
        binlog.cleanUp()
        binlog = new Binlog(slot, slotDir, dynConfig)

        then:
        binlog.currentFileIndex == 1
        binlog.diskUsage == 2 * oneSegmentLength

        cleanup:
        binlog.cleanUp()
        slotDir.deleteDir()
        ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount = savedCacheMaxCount
    }

    def 'test rebase fails when a stale higher file can not be deleted (bug 68, finding 1)'() {
        given:
        def oneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength
        def oneSlot = new OneSlot(slot)
        def dynConfig = new DynConfig(slot, DynConfigTest.tmpFile, oneSlot)
        dynConfig.binlogOn = true
        def slotDir = new File('/tmp/velo-data/test-persist/test-slot-rebase-fail')
        slotDir.deleteDir()
        slotDir.mkdirs()
        def binlog = new Binlog(slot, slotDir, dynConfig)
        def binlogDir = new File(slotDir, 'binlog')

        and: 'files 0 and 1 exist, and a non-empty directory named binlog-2 that File.delete() can not remove'
        def fillBytes = new byte[oneSegmentLength]
        binlog.writeFromMasterOneSegmentBytes(fillBytes, 0, 0)
        binlog.writeFromMasterOneSegmentBytes(fillBytes, 1, 0)
        def staleDir = new File(binlogDir, 'binlog-2')
        staleDir.mkdirs()
        new File(staleDir, 'keep.txt').text = 'x'

        when: 'rebasing down to file 0 must delete files 1 and 2, but 2 can not be deleted'
        binlog.reopenAtFileIndexAndMarginOffset(0, 0)

        then: 'the rebase fails loudly instead of promoting with a reachable stale file'
        thrown(IOException)

        cleanup:
        staleDir.deleteDir()
        binlog.cleanUp()
        slotDir.deleteDir()
    }

    def 'test apply'() {
        given:
        def oneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength
        def oneSegmentBytes = new byte[oneSegmentLength]
        def buffer = ByteBuffer.wrap(oneSegmentBytes)

        and:
        def vList = Mock.prepareValueList(10)
        vList.each { v ->
            def xWalV = new XWalV(v)
            def encoded = xWalV.encodeWithType()
            buffer.put(encoded)
        }

        and:
        LocalPersistTest.prepareLocalPersist()
        def localPersist = LocalPersist.instance
        localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId())
        def oneSlot = localPersist.oneSlot(slot)

        when:
        def replPair = ReplPairTest.mockAsSlave()
        Binlog.decodeAndApply(slot, oneSegmentBytes, 0, replPair)
        then:
        oneSlot.getWalKeyCount() == 10

        when:
        def n = Binlog.decodeAndApply(slot, oneSegmentBytes, oneSegmentBytes.length, replPair)
        then:
        n == 0

        when:
        def testBinlogFile = new File(Consts.persistDir, 'test-binlog.dat')
        testBinlogFile.bytes = oneSegmentBytes
        def n2 = Binlog.analyseBinlogFile(testBinlogFile)
        then:
        n2 == 10

        cleanup:
        localPersist.cleanUp()
        Consts.persistDir.deleteDir()
    }

    def 'test truncateAll resets offset buffer cache diskUsage and keeps rebased raf open (bug 95.1)'() {
        given:
        def savedCacheMaxCount = ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount
        ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount = 10
        def oneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength

        def oneSlot = new OneSlot(slot)
        def dynConfig = new DynConfig(slot, DynConfigTest.tmpFile, oneSlot)
        dynConfig.binlogOn = true
        def slotDir = new File('/tmp/velo-data/test-persist/test-slot-truncate-all-95-1')
        slotDir.deleteDir()
        slotDir.mkdirs()
        def binlog = new Binlog(slot, slotDir, dynConfig)

        and: 'append a full segment (into read cache) plus a partial segment so offset, buffer, cache and diskUsage are all non-zero'
        binlog.append(new XSkipApply(1L))
        binlog.moveToNextSegment()
        binlog.append(new XSkipApply(2L))

        when: 'truncateAll and immediately append XFlush as OneSlot.flush() does'
        binlog.truncateAll()
        def xFlush = new XFlush()
        binlog.append(xFlush)

        then: 'offset, diskUsage, buffer, and read cache were reset cleanly'
        binlog.currentFileOffset == xFlush.encodedLength()
        binlog.diskUsage == xFlush.encodedLength()
        def seg0 = binlog.readPrevRafOneSegment(binlog.currentFileIndex, 0)
        seg0 != null
        def decoded = Binlog.decode(seg0, 0)
        decoded.size() == 1
        decoded[0].type() == BinlogContent.Type.flush

        when: 'rebase to a different file index (which assigns raf from prevRafByFileIndex), then truncateAll and append'
        def fillBytes = new byte[oneSegmentLength]
        binlog.writeFromMasterOneSegmentBytes(fillBytes, 0, 0)
        binlog.writeFromMasterOneSegmentBytes(fillBytes, 1, 0)
        binlog.reopenAtFileIndexAndMarginOffset(0, 0)
        binlog.truncateAll()
        binlog.append(new XFlush())

        then: 'active raf was not closed by prevRafByFileIndex cleanup and append succeeds'
        noExceptionThrown()
        binlog.currentFileIndex == 0
        binlog.currentFileOffset == xFlush.encodedLength()
        binlog.diskUsage == xFlush.encodedLength()
        Binlog.decode(binlog.readPrevRafOneSegment(0, 0), 0).size() == 1

        cleanup:
        binlog.cleanUp()
        slotDir.deleteDir()
        ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount = savedCacheMaxCount
    }

    def 'test restart binlog preserves read cache for mid-segment and exact-boundary files (bug 95-2)'() {
        given:
        def savedCacheMaxCount = ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount
        ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount = 10

        def oneSlot = new OneSlot(slot)
        def dynConfig = new DynConfig(slot, DynConfigTest.tmpFile, oneSlot)
        dynConfig.binlogOn = true
        def slotDir = new File('/tmp/velo-data/test-persist/test-slot-restart-cache-95-2')
        slotDir.deleteDir()
        slotDir.mkdirs()

        when: 'mid-segment restart: write entry 1, close, reopen, write entry 2, advance segment to populate read cache'
        def binlog1 = new Binlog(slot, slotDir, dynConfig)
        def entry1 = new XSkipApply(1L)
        binlog1.append(entry1)
        binlog1.cleanUp()

        def binlog2 = new Binlog(slot, slotDir, dynConfig)
        def entry2 = new XSkipApply(2L)
        binlog2.append(entry2)
        binlog2.moveToNextSegment()
        binlog2.append(new XSkipApply(3L))

        def seg0 = binlog2.readPrevRafOneSegment(0, 0)
        def decodedAll = Binlog.decode(seg0, 0)
        def decodedAfterEntry1 = Binlog.decode(seg0, entry1.encodedLength())

        then: 'read cache for segment 0 contains both pre-restart entry 1 and post-restart entry 2 at their true offsets'
        decodedAll.size() == 2
        ((XSkipApply) decodedAll[0]).seq == 1L
        ((XSkipApply) decodedAll[1]).seq == 2L
        decodedAfterEntry1.size() == 1
        ((XSkipApply) decodedAfterEntry1[0]).seq == 2L

        when: 'exact-boundary restart: fill segment 0 to exact boundary, close, reopen, append into segment 1'
        binlog2.cleanUp()
        slotDir.deleteDir()
        slotDir.mkdirs()

        def binlog3 = new Binlog(slot, slotDir, dynConfig)
        binlog3.append(new XSkipApply(10L))
        binlog3.moveToNextSegment()
        binlog3.cleanUp()

        def binlog4 = new Binlog(slot, slotDir, dynConfig)
        binlog4.append(new XSkipApply(20L))

        def seg0Exact = binlog4.readPrevRafOneSegment(0, 0)
        def decodedExact = Binlog.decode(seg0Exact, 0)

        then: 'first post-restart append does not overwrite segment 0 read cache with all zeros'
        decodedExact.size() == 1
        ((XSkipApply) decodedExact[0]).seq == 10L

        cleanup:
        binlog4?.cleanUp()
        slotDir.deleteDir()
        ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount = savedCacheMaxCount
    }

    def 'test analyseBinlogFile limits buffer to partial final segment bytes (bug 95-15)'() {
        given:
        def oneSlot = new OneSlot(slot)
        def dynConfig = new DynConfig(slot, DynConfigTest.tmpFile, oneSlot)
        dynConfig.binlogOn = true
        def slotDir = new File('/tmp/velo-data/test-persist/test-slot-analyse-95-15')
        slotDir.deleteDir()
        slotDir.mkdirs()

        def binlog = new Binlog(slot, slotDir, dynConfig)
        def binlogFile = new File(slotDir, 'binlog/binlog-0')

        when: 'empty binlog file is analysed'
        def emptyCount = Binlog.analyseBinlogFile(binlogFile)

        then:
        emptyCount == 0L

        when: 'segment 0 holds 5 entries (padded to full segment) and segment 1 holds 1 entry (partial final segment)'
        5.times { binlog.append(new XSkipApply(it + 1L)) }
        binlog.moveToNextSegment()
        binlog.append(new XSkipApply(100L))
        binlog.cleanUp()

        def totalCount = Binlog.analyseBinlogFile(binlogFile)

        then: 'only the 6 real entries are counted, not stale bytes from segment 0'
        totalCount == 6L

        cleanup:
        slotDir.deleteDir()
    }
}
