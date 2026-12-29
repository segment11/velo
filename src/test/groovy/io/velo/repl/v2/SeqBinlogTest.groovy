package io.velo.repl.v2

import spock.lang.Specification
import spock.lang.TempDir

import java.lang.reflect.Modifier
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.StandardOpenOption
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class SeqBinlogTest extends Specification {

    @TempDir
    File tempDir

    private static List<SeqBinlogRecord> decodeAll(byte[] batchBytes) {
        def result = new ArrayList<SeqBinlogRecord>()
        def buf = ByteBuffer.wrap(batchBytes)
        while (buf.hasRemaining()) {
            def rec = SeqBinlogRecord.decode(buf)
            result.add(rec)
        }
        return result
    }

    private static class RecordingWaiter implements SeqBinlog.FetchWaiter {
        final AtomicInteger dataAvailableCount = new AtomicInteger()
        final AtomicInteger cancelledCount = new AtomicInteger()
        final Runnable onDataAction
        final Runnable onCancelAction

        RecordingWaiter(Runnable onDataAction = null, Runnable onCancelAction = null) {
            this.onDataAction = onDataAction
            this.onCancelAction = onCancelAction
        }

        @Override
        void onDataAvailable() {
            dataAvailableCount.incrementAndGet()
            if (onDataAction != null) {
                onDataAction.run()
            }
        }

        @Override
        void onCancelled() {
            cancelledCount.incrementAndGet()
            if (onCancelAction != null) {
                onCancelAction.run()
            }
        }
    }

    private static SeqBinlogRecord walRecord(String text) {
        return new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, text.getBytes(StandardCharsets.UTF_8))
    }

    def 'test fresh directory init creates meta and initial log file and persists replId across reopen'() {
        given:
        def slotDir = new File(tempDir, 'slot-0')
        long explicitReplId = 0x1122334455667788L

        when:
        def binlog = new SeqBinlog((short) 0, slotDir, 4096L, 10, explicitReplId)

        then:
        binlog.slot() == (short) 0
        binlog.binlogDir() == new File(slotDir, SeqBinlog.DIR_NAME)
        binlog.replId() == explicitReplId
        binlog.headLsn() == 0L
        binlog.earliestLsn() == 0L
        binlog.fileCount() == 1

        and: 'binlog.meta has exact 32-byte layout [8B VBINLOG2][8B replId][8B replId2][8B secondReplOffset]'
        def metaFile = new File(binlog.binlogDir(), SeqBinlog.META_FILE_NAME)
        metaFile.isFile()
        def metaBytes = Files.readAllBytes(metaFile.toPath())
        metaBytes.length == 32
        new String(metaBytes, 0, 8, StandardCharsets.US_ASCII) == 'VBINLOG2'
        ByteBuffer.wrap(metaBytes, 8, 8).getLong() == explicitReplId
        ByteBuffer.wrap(metaBytes, 16, 8).getLong() == 0L
        ByteBuffer.wrap(metaBytes, 24, 8).getLong() == -1L

        and: 'initial log file is zero-padded to 20 digits'
        new File(binlog.binlogDir(), 'binlog-00000000000000000000.log').isFile()

        when: 'closed and reopened with a different initialReplId parameter'
        binlog.cleanUp()
        def reopened = new SeqBinlog((short) 0, slotDir, 4096L, 10, 999L)

        then: 'persisted replId is loaded from binlog.meta'
        reopened.replId() == explicitReplId
        reopened.headLsn() == 0L
        reopened.earliestLsn() == 0L
        reopened.fileCount() == 1

        cleanup:
        binlog?.cleanUp()
        reopened?.cleanUp()
    }

    def 'test fresh init with zero initialReplId generates non-zero replId and convenience constructor works'() {
        given:
        def slotDir = new File(tempDir, 'slot-auto')

        when:
        def binlog = new SeqBinlog((short) 2, slotDir)
        def generatedId = binlog.replId()

        then:
        binlog.slot() == (short) 2
        generatedId != 0L
        binlog.headLsn() == 0L
        binlog.earliestLsn() == 0L
        binlog.fileCount() == 1

        when: 'reopened via convenience constructor'
        binlog.cleanUp()
        def reopened = new SeqBinlog((short) 2, slotDir)

        then:
        reopened.replId() == generatedId

        cleanup:
        binlog?.cleanUp()
        reopened?.cleanUp()
    }

    def 'test append advances headLsn by exact encodedLength and survives reopen'() {
        given:
        def slotDir = new File(tempDir, 'slot-append')
        def binlog = new SeqBinlog((short) 1, slotDir, 4096L, 10, 42L)
        def r1 = walRecord('first-entry')
        def r2 = new SeqBinlogRecord(SeqBinlogRecord.Type.DICT, 'dict-payload'.getBytes(StandardCharsets.UTF_8))
        def r3 = new SeqBinlogRecord(SeqBinlogRecord.Type.FLUSH, new byte[0])

        when:
        def lsn1 = binlog.append(r1)
        def lsn2 = binlog.append(r2)
        def lsn3 = binlog.append(r3)

        then:
        lsn1 == (long) r1.encodedLength()
        lsn2 == (long) (r1.encodedLength() + r2.encodedLength())
        lsn3 == (long) (r1.encodedLength() + r2.encodedLength() + r3.encodedLength())
        binlog.headLsn() == lsn3
        binlog.earliestLsn() == 0L
        binlog.fileCount() == 1

        when: 'closed and reopened, then append one more record'
        binlog.cleanUp()
        def reopened = new SeqBinlog((short) 1, slotDir, 4096L, 10, 0L)
        def r4 = new SeqBinlogRecord(SeqBinlogRecord.Type.ACL_UPDATE, 'acl-data'.getBytes(StandardCharsets.UTF_8))
        def lsn4 = reopened.append(r4)
        def read = reopened.readBatch(0L, 65536)
        def decoded = decodeAll(read.bytes())

        then:
        reopened.replId() == 42L
        reopened.headLsn() == lsn3 + r4.encodedLength()
        lsn4 == lsn3 + r4.encodedLength()
        !read.expired()
        read.nextLsn() == lsn4
        decoded.size() == 4
        decoded[0].type() == r1.type() && decoded[0].payload() == r1.payload()
        decoded[1].type() == r2.type() && decoded[1].payload() == r2.payload()
        decoded[2].type() == r3.type() && decoded[2].payload() == r3.payload()
        decoded[3].type() == r4.type() && decoded[3].payload() == r4.payload()

        cleanup:
        binlog?.cleanUp()
        reopened?.cleanUp()
    }

    def 'test rotation creates zero-padded files and handles oversized single record without infinite rotation'() {
        given:
        def slotDir = new File(tempDir, 'slot-rotate')
        def smallPayload = new byte[11] // encodedLength = 5 + 11 + 4 = 20 bytes
        def r1 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, smallPayload)
        def r2 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, smallPayload)
        def r3 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, smallPayload)
        // maxFileLength = 45 -> r1(20) + r2(20) = 40 <= 45; r3 triggers rotation to startLsn=40
        def binlog = new SeqBinlog((short) 0, slotDir, 45L, 10, 100L)

        when:
        def lsn1 = binlog.append(r1)
        def lsn2 = binlog.append(r2)
        def lsn3 = binlog.append(r3)

        then:
        lsn1 == 20L
        lsn2 == 40L
        lsn3 == 60L
        binlog.fileCount() == 2
        new File(binlog.binlogDir(), 'binlog-00000000000000000000.log').isFile()
        new File(binlog.binlogDir(), 'binlog-00000000000000000040.log').isFile()

        when: 'append an oversized record larger than maxFileLength (rotates once, then writes into empty new file)'
        def oversized = new SeqBinlogRecord(SeqBinlogRecord.Type.BIG_STRING_REF, new byte[80]) // encodedLength = 89 > 45
        def lsn4 = binlog.append(oversized)
        def r5 = walRecord('after-big')
        def lsn5 = binlog.append(r5)

        then:
        lsn4 == 60L + oversized.encodedLength()
        lsn5 == lsn4 + r5.encodedLength()
        binlog.fileCount() == 4
        new File(binlog.binlogDir(), 'binlog-00000000000000000060.log').isFile()
        new File(binlog.binlogDir(), String.format('binlog-%020d.log', lsn4)).isFile()

        and: 'oversized record on completely fresh empty active file writes directly without rotating'
        def freshSlotDir = new File(tempDir, 'slot-oversized-first')
        def freshBinlog = new SeqBinlog((short) 0, freshSlotDir, 30L, 5, 101L)
        def firstBigLsn = freshBinlog.append(oversized)

        expect:
        firstBigLsn == (long) oversized.encodedLength()
        freshBinlog.fileCount() == 1
        decodeAll(freshBinlog.readBatch(0L, 1024).bytes())[0].payload() == oversized.payload()

        cleanup:
        binlog?.cleanUp()
        freshBinlog?.cleanUp()
    }

    def 'test retention deletes oldest sealed files, advances earliestLsn, and marks expired reads'() {
        given:
        def slotDir = new File(tempDir, 'slot-retain')
        // Each record is 20 bytes (11-byte payload); maxFileLength = 25 -> 1 record per file
        // maxKeepFiles = 3 -> keep at most 3 files total (2 sealed + 1 active)
        def binlog = new SeqBinlog((short) 0, slotDir, 25L, 3, 77L)
        def records = (0..<6).collect { int i ->
            def p = String.format('rec-%07d', i).getBytes(StandardCharsets.UTF_8) // 11 bytes -> frame 20 bytes
            new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, p)
        }

        when:
        records.each { binlog.append(it) }

        then: 'only the last 3 files remain (LSNs 60, 80, 100)'
        binlog.fileCount() == 3
        binlog.earliestLsn() == 60L
        binlog.headLsn() == 120L
        !new File(binlog.binlogDir(), 'binlog-00000000000000000000.log').exists()
        !new File(binlog.binlogDir(), 'binlog-00000000000000000020.log').exists()
        !new File(binlog.binlogDir(), 'binlog-00000000000000000040.log').exists()
        new File(binlog.binlogDir(), 'binlog-00000000000000000060.log').isFile()
        new File(binlog.binlogDir(), 'binlog-00000000000000000080.log').isFile()
        new File(binlog.binlogDir(), 'binlog-00000000000000000100.log').isFile()

        when: 'reading from an expired LSN'
        def expiredRead = binlog.readBatch(20L, 1024)

        then:
        expiredRead.expired()
        expiredRead.bytes().length == 0
        expiredRead.nextLsn() == 20L

        when: 'reading from earliestLsn returns the remaining 3 records'
        def validRead = binlog.readBatch(60L, 1024)
        def decoded = decodeAll(validRead.bytes())

        then:
        !validRead.expired()
        validRead.nextLsn() == 120L
        decoded.size() == 3
        decoded[0].payload() == records[3].payload()
        decoded[1].payload() == records[4].payload()
        decoded[2].payload() == records[5].payload()

        when: 'reading from a sealed file caches its channel, then further rotations expire and delete it cleanly'
        def cachedRetainDir = new File(tempDir, 'slot-retain-cached')
        def cachedRetain = new SeqBinlog((short) 0, cachedRetainDir, 25L, 2, 79L)
        cachedRetain.append(records[0]) // file 0..20
        cachedRetain.append(records[1]) // rotates -> file 20..40 (file 0..20 is now sealed)
        def sealedBeforeExpire = cachedRetain.readBatch(0L, 20) // opens & caches sealed file 0..20
        cachedRetain.append(records[2]) // rotates -> file 40..60, expires & closes cached file 0..20

        then:
        decodeAll(sealedBeforeExpire.bytes())[0].payload() == records[0].payload()
        cachedRetain.fileCount() == 2
        cachedRetain.earliestLsn() == 20L
        !new File(cachedRetain.binlogDir(), 'binlog-00000000000000000000.log').exists()
        cachedRetain.readBatch(0L, 20).expired()

        when: 'reopening a rotated multi-file binlog directory restores earliestLsn, headLsn, fileCount, and reads cleanly'
        cachedRetain.cleanUp()
        def reopenedMulti = new SeqBinlog((short) 0, cachedRetainDir, 25L, 2, 0L)
        def multiRead = reopenedMulti.readBatch(20L, 1024)
        def multiDecoded = decodeAll(multiRead.bytes())

        then:
        reopenedMulti.replId() == 79L
        reopenedMulti.fileCount() == 2
        reopenedMulti.earliestLsn() == 20L
        reopenedMulti.headLsn() == 60L
        multiDecoded.size() == 2
        multiDecoded[0].payload() == records[1].payload()
        multiDecoded[1].payload() == records[2].payload()

        when: 'maxKeepFiles = 1 never deletes the active file'
        def keepOneDir = new File(tempDir, 'slot-keep-one')
        def keepOne = new SeqBinlog((short) 0, keepOneDir, 25L, 1, 78L)
        keepOne.append(records[0])
        keepOne.append(records[1])
        keepOne.append(records[2])

        then:
        keepOne.fileCount() == 1
        keepOne.earliestLsn() == 40L
        keepOne.headLsn() == 60L
        decodeAll(keepOne.readBatch(40L, 1024).bytes())[0].payload() == records[2].payload()

        cleanup:
        binlog?.cleanUp()
        cachedRetain?.cleanUp()
        reopenedMulti?.cleanUp()
        keepOne?.cleanUp()
    }

    def 'test readBatch spans rotated files, respects maxBytes without splitting, handles oversized first record, and validates args'() {
        given:
        def slotDir = new File(tempDir, 'slot-readbatch')
        // Records of varying sizes across multiple files
        def r0 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, new byte[11]) // 20 bytes, LSN 0..20
        def r1 = new SeqBinlogRecord(SeqBinlogRecord.Type.DICT, new byte[16])    // 25 bytes, LSN 20..45
        def r2 = new SeqBinlogRecord(SeqBinlogRecord.Type.DYN_CONFIG, new byte[21]) // 30 bytes, LSN 45..75 (file 2)
        def r3 = new SeqBinlogRecord(SeqBinlogRecord.Type.ACL_UPDATE, new byte[11]) // 20 bytes, LSN 75..95 (file 2)
        def r4 = new SeqBinlogRecord(SeqBinlogRecord.Type.UPDATE_SEQ, new byte[41]) // 50 bytes, LSN 95..145 (file 3)
        def allRecords = [r0, r1, r2, r3, r4]

        def binlog = new SeqBinlog((short) 0, slotDir, 50L, 10, 55L)
        allRecords.each { binlog.append(it) }

        expect: '3 rotated files exist'
        binlog.fileCount() == 3
        binlog.headLsn() == 145L

        when: 'read all across 3 files in one batch'
        def full = binlog.readBatch(0L, 4096)
        def fullDecoded = decodeAll(full.bytes())

        then:
        !full.expired()
        full.nextLsn() == 145L
        fullDecoded.size() == 5
        (0..<5).every { fullDecoded[it].type() == allRecords[it].type() && fullDecoded[it].payload() == allRecords[it].payload() }

        when: 'read with maxBytes = 50 -> fits r0(20) + r1(25) = 45, stops before r2(30) without splitting'
        def batch1 = binlog.readBatch(0L, 50)
        def batch2 = binlog.readBatch(batch1.nextLsn(), 50)
        def batch3 = binlog.readBatch(batch2.nextLsn(), 50)
        def atHead = binlog.readBatch(batch3.nextLsn(), 50)

        then:
        !batch1.expired()
        batch1.nextLsn() == 45L
        batch1.bytes().length == 45
        decodeAll(batch1.bytes()).size() == 2

        and: 'second batch fits r2(30) + r3(20) = 50 exact'
        !batch2.expired()
        batch2.nextLsn() == 95L
        batch2.bytes().length == 50
        decodeAll(batch2.bytes()).size() == 2

        and: 'third batch fits r4(50) exact'
        !batch3.expired()
        batch3.nextLsn() == 145L
        batch3.bytes().length == 50
        decodeAll(batch3.bytes()).size() == 1

        and: 'reading at headLsn returns empty non-expired result'
        !atHead.expired()
        atHead.bytes().length == 0
        atHead.nextLsn() == 145L

        when: 'first record is larger than maxBytes (r4 is 50 bytes, maxBytes = 10)'
        def singleOversized = binlog.readBatch(95L, 10)
        def singleDecoded = decodeAll(singleOversized.bytes())

        then: 'emits that 1 complete record so replication never stalls'
        !singleOversized.expired()
        singleOversized.nextLsn() == 145L
        singleOversized.bytes().length == 50
        singleDecoded.size() == 1
        singleDecoded[0].type() == r4.type()
        singleDecoded[0].payload() == r4.payload()

        when: 'fromLsn > headLsn'
        binlog.readBatch(146L, 100)

        then:
        thrown(IllegalArgumentException)

        when: 'fromLsn < 0'
        binlog.readBatch(-1L, 100)

        then:
        thrown(IllegalArgumentException)

        when: 'maxBytes <= 0'
        binlog.readBatch(0L, 0)

        then:
        thrown(IllegalArgumentException)

        when: 'maxBytes negative'
        binlog.readBatch(0L, -5)

        then:
        thrown(IllegalArgumentException)

        cleanup:
        binlog?.cleanUp()
    }

    def 'test reading across more than READ_CHANNEL_CACHE_MAX sealed files evicts old channels without affecting activeChannel'() {
        given:
        def slotDir = new File(tempDir, 'slot-lru')
        int totalFiles = SeqBinlog.READ_CHANNEL_CACHE_MAX + 6 // 22 files: 21 sealed + 1 active
        // Each record is 20 bytes; maxFileLength = 25 -> 1 record per file
        def binlog = new SeqBinlog((short) 0, slotDir, 25L, totalFiles + 5, 888L)
        def records = new ArrayList<SeqBinlogRecord>()
        for (int i = 0; i < totalFiles; i++) {
            def rec = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT,
                    String.format('msg-%07d', i).getBytes(StandardCharsets.UTF_8))
            records.add(rec)
            binlog.append(rec)
        }

        expect:
        binlog.fileCount() == totalFiles

        when: 'read all files from 0 to head (opens all 21 sealed files in LRU cache, forcing eviction)'
        def firstPass = binlog.readBatch(0L, 1024 * 1024)
        def firstDecoded = decodeAll(firstPass.bytes())

        then:
        !firstPass.expired()
        firstPass.nextLsn() == binlog.headLsn()
        firstDecoded.size() == totalFiles
        (0..<totalFiles).every { firstDecoded[it].payload() == records[it].payload() }

        when: 'append a new record to activeChannel after LRU evictions and read both active and evicted oldest sealed file'
        def extraRec = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'after-evict'.getBytes(StandardCharsets.UTF_8))
        def prevHead = binlog.headLsn()
        def newHead = binlog.append(extraRec)
        def activeRead = binlog.readBatch(prevHead, 1024)
        def evictedOldestRead = binlog.readBatch(0L, 20)

        then:
        newHead == prevHead + extraRec.encodedLength()
        decodeAll(activeRead.bytes())[0].payload() == extraRec.payload()
        decodeAll(evictedOldestRead.bytes())[0].payload() == records[0].payload()

        cleanup:
        binlog?.cleanUp()
    }

    def 'test invalid binlog meta magic or length throws IOException on open'() {
        given:
        def badMagicSlot = new File(tempDir, 'slot-bad-magic')
        def badMagicDir = new File(badMagicSlot, SeqBinlog.DIR_NAME)
        badMagicDir.mkdirs()
        def badMagicBytes = new byte[16]
        System.arraycopy('BADMAGIC'.getBytes(StandardCharsets.US_ASCII), 0, badMagicBytes, 0, 8)
        Files.write(new File(badMagicDir, SeqBinlog.META_FILE_NAME).toPath(), badMagicBytes)

        when:
        new SeqBinlog((short) 0, badMagicSlot, 4096L, 10, 1L)

        then:
        thrown(IOException)

        when: 'truncated binlog.meta'
        def shortMetaSlot = new File(tempDir, 'slot-short-meta')
        def shortMetaDir = new File(shortMetaSlot, SeqBinlog.DIR_NAME)
        shortMetaDir.mkdirs()
        Files.write(new File(shortMetaDir, SeqBinlog.META_FILE_NAME).toPath(), 'VBINLOG2'.getBytes(StandardCharsets.US_ASCII))
        new SeqBinlog((short) 0, shortMetaSlot, 4096L, 10, 1L)

        then:
        thrown(IOException)
    }

    def 'test invalid constructor arguments, null record, unrelated files ignored, and idempotent cleanUp'() {
        when:
        new SeqBinlog((short) 0, null, 1024L, 2, 1L)
        then:
        thrown(IllegalArgumentException)

        when:
        new SeqBinlog((short) 0, new File(tempDir, 'bad-len'), 0L, 2, 1L)
        then:
        thrown(IllegalArgumentException)

        when:
        new SeqBinlog((short) 0, new File(tempDir, 'bad-keep'), 1024L, 0, 1L)
        then:
        thrown(IllegalArgumentException)

        when: 'append null throws IllegalArgumentException'
        def slotDir = new File(tempDir, 'slot-misc')
        def binlog = new SeqBinlog((short) 0, slotDir, 1024L, 5, 123L)
        def rec = walRecord('hello')
        binlog.append(rec)
        // Create unrelated files that should be ignored on reopen
        Files.writeString(new File(binlog.binlogDir(), 'notes.txt').toPath(), 'ignore')
        Files.writeString(new File(binlog.binlogDir(), 'binlog-123.log').toPath(), 'short-name')
        Files.writeString(new File(binlog.binlogDir(), 'binlog-0000000000000000000x.log').toPath(), 'non-digit')
        Files.writeString(new File(binlog.binlogDir(), 'other--00000000000000000000.log').toPath(), 'bad-prefix')
        Files.writeString(new File(binlog.binlogDir(), 'binlog-00000000000000000000.txt').toPath(), 'bad-suffix')
        Files.writeString(new File(binlog.binlogDir(), 'binlog-99999999999999999999.log').toPath(), 'long-overflow')
        new File(binlog.binlogDir(), 'binlog-00000000000000000099.log').mkdir()
        binlog.append(null)
        then:
        thrown(IllegalArgumentException)

        when: 'cleanUp is idempotent and subsequent operations throw IllegalStateException'
        binlog.cleanUp()
        binlog.cleanUp()
        binlog.append(rec)
        then:
        thrown(IllegalStateException)

        when:
        binlog.readBatch(0L, 100)
        then:
        thrown(IllegalStateException)

        when: 'reopen ignores unrelated files and reads original record cleanly'
        def reopened = new SeqBinlog((short) 0, slotDir, 1024L, 5, 0L)
        def read = reopened.readBatch(0L, 1024)

        then:
        reopened.fileCount() == 1
        reopened.headLsn() == (long) rec.encodedLength()
        decodeAll(read.bytes())[0].payload() == rec.payload()

        cleanup:
        binlog?.cleanUp()
        reopened?.cleanUp()
    }

    def 'test readBatch throws CorruptRecordException on truncated or malformed record on disk'() {
        given: 'a rotated binlog whose sealed file is replaced with only 3 bytes (truncated header)'
        def r1 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000001'.getBytes(StandardCharsets.UTF_8)) // 20 bytes
        def r2 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000002'.getBytes(StandardCharsets.UTF_8)) // 20 bytes

        def truncHeaderSlot = new File(tempDir, 'slot-trunc-header')
        def b1 = new SeqBinlog((short) 0, truncHeaderSlot, 25L, 5, 1L)
        b1.append(r1)
        b1.append(r2)
        b1.cleanUp()
        Files.write(new File(b1.binlogDir(), 'binlog-00000000000000000000.log').toPath(), [1, 2, 3] as byte[])
        def reopened1 = new SeqBinlog((short) 0, truncHeaderSlot, 25L, 5, 0L)

        when:
        reopened1.readBatch(0L, 1024)

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)

        when: 'a sealed file has negative payload length in header'
        def badLenSlot = new File(tempDir, 'slot-bad-len')
        def b2 = new SeqBinlog((short) 0, badLenSlot, 25L, 5, 2L)
        b2.append(r1)
        b2.append(r2)
        b2.cleanUp()
        def negHeader = ByteBuffer.allocate(9).putInt(-5).put(SeqBinlogRecord.Type.WAL_PUT.code).putInt(0).array()
        Files.write(new File(b2.binlogDir(), 'binlog-00000000000000000000.log').toPath(), negHeader)
        def reopened2 = new SeqBinlog((short) 0, badLenSlot, 25L, 5, 0L)
        reopened2.readBatch(0L, 1024)

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)

        when: 'a sealed file has truncated body (header claims 50 bytes but file has only 10 bytes)'
        def truncBodySlot = new File(tempDir, 'slot-trunc-body')
        def b3 = new SeqBinlog((short) 0, truncBodySlot, 25L, 5, 3L)
        b3.append(r1)
        b3.append(r2)
        b3.cleanUp()
        def shortBody = ByteBuffer.allocate(10).putInt(50).put(SeqBinlogRecord.Type.WAL_PUT.code).put(new byte[5]).array()
        Files.write(new File(b3.binlogDir(), 'binlog-00000000000000000000.log').toPath(), shortBody)
        def reopened3 = new SeqBinlog((short) 0, truncBodySlot, 25L, 5, 0L)
        reopened3.readBatch(0L, 1024)

        then:
        thrown(SeqBinlogRecord.CorruptRecordException)

        cleanup:
        b1?.cleanUp()
        b2?.cleanUp()
        b3?.cleanUp()
        reopened1?.cleanUp()
        reopened2?.cleanUp()
        reopened3?.cleanUp()
    }

    def 'test failed rotation preserves activeChannel and rotation truncates pre-existing target file'() {
        given:
        def slotDir = new File(tempDir, 'slot-rotate-safe')
        def r1 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000001'.getBytes(StandardCharsets.UTF_8)) // 20 bytes
        def r2 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000002'.getBytes(StandardCharsets.UTF_8)) // 20 bytes
        def r3 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000003'.getBytes(StandardCharsets.UTF_8)) // 20 bytes
        def binlog = new SeqBinlog((short) 0, slotDir, 25L, 5, 321L)
        binlog.append(r1)

        and: 'block the target rotated filename with a directory so FileChannel.open fails'
        def blockedPath = new File(binlog.binlogDir(), 'binlog-00000000000000000020.log')
        assert blockedPath.mkdir()

        when: 'append triggers rotation and fails opening target file'
        binlog.append(r2)

        then:
        thrown(IOException)

        and: 'previous activeChannel remains open and healthy'
        binlog.headLsn() == 20L
        binlog.fileCount() == 1
        decodeAll(binlog.readBatch(0L, Integer.MAX_VALUE).bytes())[0].payload() == r1.payload()

        when: 'remove obstructing directory and pre-populate stale trailing bytes at next rotation target'
        assert blockedPath.delete()
        binlog.append(r2)
        def staleTarget = new File(binlog.binlogDir(), 'binlog-00000000000000000040.log')
        Files.write(staleTarget.toPath(), new byte[256])
        binlog.append(r3)
        def allRead = binlog.readBatch(0L, Integer.MAX_VALUE)
        def decoded = decodeAll(allRead.bytes())

        then: 'rotation succeeds and truncates stale target file cleanly'
        binlog.headLsn() == 60L
        binlog.fileCount() == 3
        staleTarget.length() == 20L
        allRead.nextLsn() == 60L
        decoded.size() == 3
        decoded[0].payload() == r1.payload()
        decoded[1].payload() == r2.payload()
        decoded[2].payload() == r3.payload()

        cleanup:
        binlog?.cleanUp()
    }

    def 'test startup CRC32 torn-tail crash recovery truncates partial and corrupt tails and preserves large records'() {
        given: '3 valid records written to active file, followed by 7 trailing garbage bytes'
        def slotDir = new File(tempDir, 'slot-recover-garbage')
        def binlog = new SeqBinlog((short) 0, slotDir, 4096L, 10, 505L)
        def r1 = walRecord('alpha-record')
        def r2 = walRecord('beta-record')
        def r3 = walRecord('gamma-record')
        binlog.append(r1)
        def lsnAfter2 = binlog.append(r2)
        def lsnAfter3 = binlog.append(r3)
        def activeFile = new File(binlog.binlogDir(), 'binlog-00000000000000000000.log')
        binlog.cleanUp()

        // Append 7 bytes: valid-looking header claiming 100 bytes + 2 partial payload bytes
        def tornTail = ByteBuffer.allocate(7).putInt(100).put(SeqBinlogRecord.Type.WAL_PUT.code).putShort((short) 0x1234).array()
        Files.write(activeFile.toPath(), tornTail, StandardOpenOption.APPEND)
        assert activeFile.length() == lsnAfter3 + 7L

        when: 'reopen triggers torn-tail crash recovery'
        def reopened = new SeqBinlog((short) 0, slotDir, 4096L, 10, 0L)
        def r4 = walRecord('delta-after-recovery')
        def lsnAfter4 = reopened.append(r4)
        def decoded = decodeAll(reopened.readBatch(0L, 65536).bytes())

        then:
        reopened.replId() == 505L
        reopened.headLsn() == lsnAfter4
        activeFile.length() == lsnAfter4
        decoded.size() == 4
        decoded[0].payload() == r1.payload()
        decoded[1].payload() == r2.payload()
        decoded[2].payload() == r3.payload()
        decoded[3].payload() == r4.payload()

        when: 'flip a CRC byte in the 3rd (last) record of a 3-record active file'
        def crcSlotDir = new File(tempDir, 'slot-recover-crc')
        def crcBinlog = new SeqBinlog((short) 1, crcSlotDir, 4096L, 10, 606L)
        crcBinlog.append(r1)
        crcBinlog.append(r2)
        crcBinlog.append(r3)
        def crcFile = new File(crcBinlog.binlogDir(), 'binlog-00000000000000000000.log')
        crcBinlog.cleanUp()

        byte[] raw = Files.readAllBytes(crcFile.toPath())
        raw[raw.length - 1] = (byte) (raw[raw.length - 1] ^ 0xFF)
        Files.write(crcFile.toPath(), raw)

        def reopenedCrc = new SeqBinlog((short) 1, crcSlotDir, 4096L, 10, 0L)
        def decodedCrc = decodeAll(reopenedCrc.readBatch(0L, 65536).bytes())

        then: 'corrupt 3rd record is truncated back to exact end of 2nd record'
        reopenedCrc.headLsn() == lsnAfter2
        crcFile.length() == lsnAfter2
        decodedCrc.size() == 2
        decodedCrc[0].payload() == r1.payload()
        decodedCrc[1].payload() == r2.payload()

        when: 'active file ends with incomplete header (< 5 bytes), invalid payload length, or unknown type code'
        reopenedCrc.cleanUp()
        // 3 trailing bytes (incomplete header)
        Files.write(crcFile.toPath(), [0, 1, 2] as byte[], StandardOpenOption.APPEND)
        def reopenedShortHdr = new SeqBinlog((short) 1, crcSlotDir, 4096L, 10, 0L)
        def headAfterShortHdr = reopenedShortHdr.headLsn()
        reopenedShortHdr.cleanUp()

        // Invalid negative payload length
        def badLenTail = ByteBuffer.allocate(9).putInt(-1).put(SeqBinlogRecord.Type.WAL_PUT.code).putInt(0).array()
        Files.write(crcFile.toPath(), badLenTail, StandardOpenOption.APPEND)
        def reopenedBadLen = new SeqBinlog((short) 1, crcSlotDir, 4096L, 10, 0L)
        def headAfterBadLen = reopenedBadLen.headLsn()
        reopenedBadLen.cleanUp()

        // Unknown record type code
        def badTypeTail = ByteBuffer.allocate(9).putInt(0).put((byte) 99).putInt(0).array()
        Files.write(crcFile.toPath(), badTypeTail, StandardOpenOption.APPEND)
        def reopenedBadType = new SeqBinlog((short) 1, crcSlotDir, 4096L, 10, 0L)
        def headAfterBadType = reopenedBadType.headLsn()
        reopenedBadType.cleanUp()

        // Payload length exceeding MAX_PAYLOAD_LENGTH
        def tooBigLenTail = ByteBuffer.allocate(9)
                .putInt(SeqBinlogRecord.MAX_PAYLOAD_LENGTH + 1)
                .put(SeqBinlogRecord.Type.WAL_PUT.code)
                .putInt(0).array()
        Files.write(crcFile.toPath(), tooBigLenTail, StandardOpenOption.APPEND)
        def reopenedTooBigLen = new SeqBinlog((short) 1, crcSlotDir, 4096L, 10, 0L)
        def headAfterTooBigLen = reopenedTooBigLen.headLsn()

        then:
        headAfterShortHdr == lsnAfter2
        headAfterBadLen == lsnAfter2
        headAfterBadType == lsnAfter2
        headAfterTooBigLen == lsnAfter2
        crcFile.length() == lsnAfter2

        when: 'rotated active file (activeStartLsn > 0) has torn tail'
        def rotRecoverDir = new File(tempDir, 'slot-recover-rotated')
        def rotRecover = new SeqBinlog((short) 3, rotRecoverDir, 25L, 5, 818L)
        def recA = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000001'.getBytes(StandardCharsets.UTF_8)) // 20 bytes
        def recB = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000002'.getBytes(StandardCharsets.UTF_8)) // 20 bytes
        rotRecover.append(recA)
        def rotExpectedHead = rotRecover.append(recB)
        def rotatedActiveFile = new File(rotRecover.binlogDir(), 'binlog-00000000000000000020.log')
        rotRecover.cleanUp()
        Files.write(rotatedActiveFile.toPath(), [9, 8, 7, 6] as byte[], StandardOpenOption.APPEND)

        def reopenedRot = new SeqBinlog((short) 3, rotRecoverDir, 25L, 5, 0L)
        def decodedRot = decodeAll(reopenedRot.readBatch(0L, 4096).bytes())

        then: 'headLsn equals activeStartLsn + validBytes and both files decode cleanly'
        reopenedRot.headLsn() == rotExpectedHead
        rotatedActiveFile.length() == 20L
        decodedRot.size() == 2
        decodedRot[0].payload() == recA.payload()
        decodedRot[1].payload() == recB.payload()

        when: 'active file contains a large record (> 64 KB) followed by a partial tail'
        def bigSlotDir = new File(tempDir, 'slot-recover-big')
        def bigBinlog = new SeqBinlog((short) 2, bigSlotDir, 1024 * 1024L, 5, 707L)
        def bigPayload = new byte[128 * 1024]
        for (int i = 0; i < bigPayload.length; i++) {
            bigPayload[i] = (byte) (i * 31 + 7)
        }
        def bigRec = new SeqBinlogRecord(SeqBinlogRecord.Type.BIG_STRING_REF, bigPayload)
        def lsnAfterBig = bigBinlog.append(bigRec)
        def bigFile = new File(bigBinlog.binlogDir(), 'binlog-00000000000000000000.log')
        bigBinlog.cleanUp()

        def bigTornTail = ByteBuffer.allocate(15).putInt(500).put(SeqBinlogRecord.Type.WAL_PUT.code).put(new byte[10]).array()
        Files.write(bigFile.toPath(), bigTornTail, StandardOpenOption.APPEND)

        def reopenedBig = new SeqBinlog((short) 2, bigSlotDir, 1024 * 1024L, 5, 0L)
        def decodedBig = decodeAll(reopenedBig.readBatch(0L, 256 * 1024).bytes())

        then: 'valid 128 KB record is preserved intact and only torn tail is truncated'
        reopenedBig.headLsn() == lsnAfterBig
        bigFile.length() == lsnAfterBig
        decodedBig.size() == 1
        decodedBig[0].type() == SeqBinlogRecord.Type.BIG_STRING_REF
        decodedBig[0].payload() == bigPayload

        cleanup:
        binlog?.cleanUp()
        reopened?.cleanUp()
        crcBinlog?.cleanUp()
        reopenedCrc?.cleanUp()
        reopenedShortHdr?.cleanUp()
        reopenedBadLen?.cleanUp()
        reopenedBadType?.cleanUp()
        reopenedTooBigLen?.cleanUp()
        rotRecover?.cleanUp()
        reopenedRot?.cleanUp()
        bigBinlog?.cleanUp()
        reopenedBig?.cleanUp()
    }

    def 'test onFlushDb deletes older sealed files, keeps headLsn monotonic, appends FLUSH, and wakes waiters'() {
        given: 'binlog rotated across 3 files with room in active file for FLUSH record'
        def slotDir = new File(tempDir, 'slot-flushdb')
        // 20-byte records; maxFileLength = 35 -> 1 record per file (20 + 20 > 35), but 20 + 9 (FLUSH) <= 35
        def binlog = new SeqBinlog((short) 0, slotDir, 35L, 10, 808L)
        def r0 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000000'.getBytes(StandardCharsets.UTF_8))
        def r1 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000001'.getBytes(StandardCharsets.UTF_8))
        def r2 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000002'.getBytes(StandardCharsets.UTF_8))
        binlog.append(r0) // file 0..20
        binlog.append(r1) // file 20..40
        binlog.append(r2) // file 40..60
        // Read oldest sealed file so its readChannelCache entry is populated and exercised during cleanup
        assert !binlog.readBatch(0L, 20).expired()

        long beforeFlushLsn = binlog.headLsn()
        def waiter = new RecordingWaiter()
        binlog.parkWaiter(101L, waiter)

        when:
        long afterFlushLsn = binlog.onFlushDb()
        def batch = binlog.readBatch(beforeFlushLsn, 4096)
        def decoded = decodeAll(batch.bytes())

        then:
        afterFlushLsn > beforeFlushLsn
        binlog.headLsn() == afterFlushLsn
        binlog.fileCount() == 1
        binlog.earliestLsn() == 40L
        binlog.earliestLsn() <= beforeFlushLsn
        !new File(binlog.binlogDir(), 'binlog-00000000000000000000.log').exists()
        !new File(binlog.binlogDir(), 'binlog-00000000000000000020.log').exists()
        new File(binlog.binlogDir(), 'binlog-00000000000000000040.log').isFile()
        waiter.dataAvailableCount.get() == 1
        waiter.cancelledCount.get() == 0
        binlog.parkedWaiterCount() == 0
        !batch.expired()
        batch.nextLsn() == afterFlushLsn
        decoded.size() == 1
        decoded[0].type() == SeqBinlogRecord.Type.FLUSH
        decoded[0].payload().length == 0

        when: 'onFlushDb when FLUSH record itself triggers rotation removes pre-flush file too and keeps earliestLsn <= beforeFlushLsn'
        def rotSlotDir = new File(tempDir, 'slot-flushdb-rotate')
        // 20-byte records; maxFileLength = 25 -> 20 + 9 (FLUSH) = 29 > 25 triggers rotation on FLUSH
        def rotBinlog = new SeqBinlog((short) 1, rotSlotDir, 25L, 10, 809L)
        rotBinlog.append(r0)
        rotBinlog.append(r1)
        rotBinlog.append(r2)
        long rotBeforeFlush = rotBinlog.headLsn()
        long rotAfterFlush = rotBinlog.onFlushDb()
        def rotBatch = rotBinlog.readBatch(rotBeforeFlush, 4096)
        def rotDecoded = decodeAll(rotBatch.bytes())

        then:
        rotAfterFlush == rotBeforeFlush + SeqBinlogRecord.encodedLength(0)
        rotBinlog.fileCount() == 1
        rotBinlog.earliestLsn() == rotBeforeFlush
        !rotBatch.expired()
        rotDecoded.size() == 1
        rotDecoded[0].type() == SeqBinlogRecord.Type.FLUSH

        when: 'consecutive onFlushDb with no older sealed files still appends FLUSH monotonically'
        long secondFlushLsn = rotBinlog.onFlushDb()

        then:
        secondFlushLsn == rotAfterFlush + SeqBinlogRecord.encodedLength(0)
        rotBinlog.fileCount() == 1

        when: 'onFlushDb after cleanUp throws IllegalStateException'
        rotBinlog.cleanUp()
        rotBinlog.onFlushDb()

        then:
        thrown(IllegalStateException)

        cleanup:
        binlog?.cleanUp()
        rotBinlog?.cleanUp()
    }

    def 'test rebase cancels waiters, resets LSN and files, updates replId on disk, and supports auto-generated replId'() {
        given:
        def slotDir = new File(tempDir, 'slot-rebase')
        def binlog = new SeqBinlog((short) 0, slotDir, 25L, 10, 11111L)
        def r0 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000000'.getBytes(StandardCharsets.UTF_8))
        def r1 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000001'.getBytes(StandardCharsets.UTF_8))
        def r2 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000002'.getBytes(StandardCharsets.UTF_8))
        binlog.append(r0)
        binlog.append(r1)
        binlog.append(r2)
        // Populate readChannelCache for sealed file
        assert !binlog.readBatch(0L, 20).expired()

        def waiter = new RecordingWaiter()
        binlog.parkWaiter(55L, waiter)

        when: 'rebase to explicit newReplId = 99999L'
        binlog.rebase(99999L)

        then:
        waiter.cancelledCount.get() == 1
        waiter.dataAvailableCount.get() == 0
        binlog.parkedWaiterCount() == 0
        binlog.replId() == 99999L
        binlog.headLsn() == 0L
        binlog.earliestLsn() == 0L
        binlog.fileCount() == 1
        new File(binlog.binlogDir(), 'binlog-00000000000000000000.log').length() == 0L
        !new File(binlog.binlogDir(), 'binlog-00000000000000000020.log').exists()
        !new File(binlog.binlogDir(), 'binlog-00000000000000000040.log').exists()

        when: 'append a record after rebase, close, and reopen'
        def postRebase = walRecord('post-rebase-entry')
        def newHead = binlog.append(postRebase)
        binlog.cleanUp()
        def reopened = new SeqBinlog((short) 0, slotDir, 25L, 10, 0L)
        def decoded = decodeAll(reopened.readBatch(0L, 4096).bytes())

        then:
        reopened.replId() == 99999L
        reopened.headLsn() == newHead
        reopened.earliestLsn() == 0L
        reopened.fileCount() == 1
        decoded.size() == 1
        decoded[0].payload() == postRebase.payload()

        when: 'rebase(0L) auto-generates a non-zero replId'
        reopened.rebase(0L)
        def autoId = reopened.replId()

        then:
        autoId != 0L
        reopened.headLsn() == 0L
        reopened.earliestLsn() == 0L
        reopened.fileCount() == 1

        when: 'rebase after cleanUp throws IllegalStateException'
        reopened.cleanUp()
        reopened.rebase(12345L)

        then:
        thrown(IllegalStateException)

        cleanup:
        binlog?.cleanUp()
        reopened?.cleanUp()
    }

    def 'test FetchWaiter park, cancel, replace, re-park during wakeup, exception isolation, and cleanUp cancellation'() {
        given:
        def slotDir = new File(tempDir, 'slot-waiters')
        def binlog = new SeqBinlog((short) 0, slotDir, 4096L, 5, 222L)
        def w10 = new RecordingWaiter()
        def w20 = new RecordingWaiter()

        when: 'park 2 waiters, cancel session 10 twice, then append'
        binlog.parkWaiter(10L, w10)
        binlog.parkWaiter(20L, w20)
        int countAfterPark = binlog.parkedWaiterCount()
        boolean firstCancel = binlog.cancelWaiter(10L)
        boolean secondCancel = binlog.cancelWaiter(10L)
        binlog.append(walRecord('wake-20'))

        then:
        countAfterPark == 2
        firstCancel
        !secondCancel
        w10.cancelledCount.get() == 1
        w10.dataAvailableCount.get() == 0
        w20.dataAvailableCount.get() == 1
        w20.cancelledCount.get() == 0
        binlog.parkedWaiterCount() == 0

        when: 're-parking same sessionId cancels prior waiter first'
        def prior = new RecordingWaiter()
        def replacement = new RecordingWaiter()
        binlog.parkWaiter(30L, prior)
        binlog.parkWaiter(30L, replacement)

        then:
        prior.cancelledCount.get() == 1
        replacement.cancelledCount.get() == 0
        binlog.parkedWaiterCount() == 1

        when: 'waiter re-parks inside onDataAvailable without CME and stays parked after append'
        binlog.cancelWaiter(30L)
        def followUp = new RecordingWaiter()
        def reparking = new RecordingWaiter({
            binlog.parkWaiter(40L, followUp)
        } as Runnable)
        binlog.parkWaiter(40L, reparking)
        binlog.append(walRecord('trigger-repark'))

        then:
        reparking.dataAvailableCount.get() == 1
        followUp.dataAvailableCount.get() == 0
        followUp.cancelledCount.get() == 0
        binlog.parkedWaiterCount() == 1

        when: 'exception thrown by one waiter onDataAvailable does not prevent other waiters from waking'
        def throwingWaiter = new RecordingWaiter({
            throw new RuntimeException('boom-data')
        } as Runnable)
        def healthyWaiter = new RecordingWaiter()
        binlog.parkWaiter(50L, throwingWaiter)
        binlog.parkWaiter(60L, healthyWaiter)
        binlog.append(walRecord('trigger-isolation'))

        then:
        followUp.dataAvailableCount.get() == 1
        throwingWaiter.dataAvailableCount.get() == 1
        healthyWaiter.dataAvailableCount.get() == 1
        binlog.parkedWaiterCount() == 0

        when: 'null waiter throws IllegalArgumentException'
        binlog.parkWaiter(70L, null)

        then:
        thrown(IllegalArgumentException)

        when: 'cleanUp cancels all parked waiters even if one onCancelled throws'
        def throwingCancel = new RecordingWaiter(null, {
            throw new RuntimeException('boom-cancel')
        } as Runnable)
        def normalCancel = new RecordingWaiter()
        binlog.parkWaiter(80L, throwingCancel)
        binlog.parkWaiter(90L, normalCancel)
        binlog.cleanUp()

        then:
        throwingCancel.cancelledCount.get() == 1
        normalCancel.cancelledCount.get() == 1
        binlog.parkedWaiterCount() == 0

        when: 'parkWaiter after cleanUp throws IllegalStateException'
        binlog.parkWaiter(99L, new RecordingWaiter())

        then:
        thrown(IllegalStateException)

        cleanup:
        binlog?.cleanUp()
    }

    def 'test re-entrant callbacks in onFlushDb, rebase, parkWaiter, and cleanUp'() {
        given: 'onFlushDb with a woken waiter that synchronously appends records triggering rotation'
        def flushDir = new File(tempDir, 'slot-flush-reentrant')
        // 20-byte WAL records, 9-byte FLUSH, maxFileLength = 35 -> r0(20) in file 0, r1(20) in file 20, FLUSH(9) fits in file 20 (total 29),
        // then waiter appends r2(20) which rotates to file 49!
        def flushBinlog = new SeqBinlog((short) 0, flushDir, 35L, 10, 901L)
        def r0 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000000'.getBytes(StandardCharsets.UTF_8))
        def r1 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000001'.getBytes(StandardCharsets.UTF_8))
        def r2 = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'rec-0000002'.getBytes(StandardCharsets.UTF_8))
        flushBinlog.append(r0)
        flushBinlog.append(r1)
        long beforeFlushLsn = flushBinlog.headLsn()
        int observedFilesDuringWake = -1
        def rotatingWaiter = new RecordingWaiter({
            observedFilesDuringWake = flushBinlog.fileCount()
            flushBinlog.append(r2)
        } as Runnable)
        flushBinlog.parkWaiter(1L, rotatingWaiter)

        when:
        long flushHead = flushBinlog.onFlushDb()
        def batch = flushBinlog.readBatch(beforeFlushLsn, 4096)
        def decoded = decodeAll(batch.bytes())

        then: 'FLUSH record file is preserved even though woken waiter rotated to a newer file'
        observedFilesDuringWake == 1
        flushHead == beforeFlushLsn + SeqBinlogRecord.encodedLength(0)
        flushBinlog.earliestLsn() <= beforeFlushLsn
        !batch.expired()
        decoded.size() == 2
        decoded[0].type() == SeqBinlogRecord.Type.FLUSH
        decoded[1].payload() == r2.payload()

        when: 'parkWaiter replacement whose prior onCancelled re-parks an intermediate waiter for the same session'
        def parkDir = new File(tempDir, 'slot-park-reentrant')
        def parkBinlog = new SeqBinlog((short) 1, parkDir, 4096L, 5, 902L)
        def intermediate = new RecordingWaiter()
        def prior = new RecordingWaiter(null, {
            parkBinlog.parkWaiter(10L, intermediate)
        } as Runnable)
        def replacement = new RecordingWaiter()
        parkBinlog.parkWaiter(10L, prior)
        parkBinlog.parkWaiter(10L, replacement)

        then: 'both prior and intermediate waiters were cancelled and only replacement remains parked'
        prior.cancelledCount.get() == 1
        intermediate.cancelledCount.get() == 1
        replacement.cancelledCount.get() == 0
        parkBinlog.parkedWaiterCount() == 1

        when: 'cleanUp with a waiter whose onCancelled attempts to re-park'
        def reentrantOnCleanUp = new RecordingWaiter(null, {
            parkBinlog.parkWaiter(20L, new RecordingWaiter())
        } as Runnable)
        parkBinlog.parkWaiter(20L, reentrantOnCleanUp)
        parkBinlog.cleanUp()

        then: 're-entrant park fails and leaves zero orphaned waiters'
        reentrantOnCleanUp.cancelledCount.get() == 1
        replacement.cancelledCount.get() == 1
        parkBinlog.parkedWaiterCount() == 0

        when: 'parkWaiter replacement whose prior onCancelled calls cleanUp throws IllegalStateException with zero orphans'
        def closeOnReplaceDir = new File(tempDir, 'slot-park-close-reentrant')
        def closeOnReplaceBinlog = new SeqBinlog((short) 2, closeOnReplaceDir, 4096L, 5, 903L)
        def closingPrior = new RecordingWaiter(null, {
            closeOnReplaceBinlog.cleanUp()
        } as Runnable)
        closeOnReplaceBinlog.parkWaiter(30L, closingPrior)
        closeOnReplaceBinlog.parkWaiter(30L, new RecordingWaiter())

        then:
        thrown(IllegalStateException)
        closingPrior.cancelledCount.get() == 1
        closeOnReplaceBinlog.parkedWaiterCount() == 0

        when: 'rebase with a waiter whose onCancelled attempts to re-park succeeds with zero orphaned waiters'
        def rebaseParkDir = new File(tempDir, 'slot-rebase-park-reentrant')
        def rebaseParkBinlog = new SeqBinlog((short) 3, rebaseParkDir, 4096L, 5, 904L)
        def reentrantOnRebase = new RecordingWaiter(null, {
            rebaseParkBinlog.parkWaiter(40L, new RecordingWaiter())
        } as Runnable)
        rebaseParkBinlog.parkWaiter(40L, reentrantOnRebase)
        rebaseParkBinlog.rebase(55555L)

        then:
        reentrantOnRebase.cancelledCount.get() == 1
        rebaseParkBinlog.parkedWaiterCount() == 0
        rebaseParkBinlog.replId() == 55555L
        rebaseParkBinlog.headLsn() == 0L

        when: 'rebase with a waiter whose onCancelled calls cleanUp aborts cleanly with IllegalStateException and no NPE'
        def rebaseCloseDir = new File(tempDir, 'slot-rebase-close-reentrant')
        def rebaseCloseBinlog = new SeqBinlog((short) 4, rebaseCloseDir, 4096L, 5, 905L)
        def closingOnRebase = new RecordingWaiter(null, {
            rebaseCloseBinlog.cleanUp()
        } as Runnable)
        rebaseCloseBinlog.parkWaiter(50L, closingOnRebase)
        rebaseCloseBinlog.rebase(66666L)

        then:
        thrown(IllegalStateException)
        closingOnRebase.cancelledCount.get() == 1
        rebaseCloseBinlog.parkedWaiterCount() == 0

        when: 'rebase fails opening fresh binlog file after writeMeta updates replId and resets LSNs without NoSuchElementException'
        def rebaseFailDir = new File(tempDir, 'slot-rebase-fail-open')
        def rebaseFailBinlog = new SeqBinlog((short) 5, rebaseFailDir, 25L, 2, 906L)
        rebaseFailBinlog.append(r0)
        rebaseFailBinlog.append(r1)
        rebaseFailBinlog.append(r2) // expires binlog-00000000000000000000.log
        assert new File(rebaseFailBinlog.binlogDir(), 'binlog-00000000000000000000.log').mkdir()
        rebaseFailBinlog.rebase(77777L)

        then:
        thrown(IOException)
        rebaseFailBinlog.replId() == 77777L
        rebaseFailBinlog.headLsn() == 0L
        rebaseFailBinlog.earliestLsn() == 0L
        rebaseFailBinlog.fileCount() == 0

        when: 'woken waiter re-entrantly calls append, original append returns LSN immediately after its own record'
        def appendRetDir = new File(tempDir, 'slot-append-reentrant-return')
        def appendRetBinlog = new SeqBinlog((short) 6, appendRetDir, 4096L, 5, 907L)
        def recFirst = walRecord('first-rec')
        def recSecond = walRecord('second-rec-from-waiter')
        def reentrantAppendWaiter = new RecordingWaiter({
            appendRetBinlog.append(recSecond)
        } as Runnable)
        appendRetBinlog.parkWaiter(1L, reentrantAppendWaiter)
        long returnedLsn = appendRetBinlog.append(recFirst)

        then:
        returnedLsn == (long) recFirst.encodedLength()
        appendRetBinlog.headLsn() == (long) (recFirst.encodedLength() + recSecond.encodedLength())

        when: 'first woken waiter calls cleanUp, remaining snapshotted waiters receive onCancelled instead of onDataAvailable'
        def closeDuringWakeDir = new File(tempDir, 'slot-wake-close')
        def closeDuringWakeBinlog = new SeqBinlog((short) 7, closeDuringWakeDir, 4096L, 5, 908L)
        def wCloseFirst = new RecordingWaiter({
            closeDuringWakeBinlog.cleanUp()
        } as Runnable)
        def wCloseSecond = new RecordingWaiter()
        closeDuringWakeBinlog.parkWaiter(1L, wCloseFirst)
        closeDuringWakeBinlog.parkWaiter(2L, wCloseSecond)
        closeDuringWakeBinlog.append(walRecord('trigger-close'))

        then:
        wCloseFirst.dataAvailableCount.get() == 1
        wCloseFirst.cancelledCount.get() == 0
        wCloseSecond.dataAvailableCount.get() == 0
        wCloseSecond.cancelledCount.get() == 1

        when: 'first woken waiter calls rebase, remaining snapshotted waiters receive onCancelled instead of onDataAvailable'
        def rebaseDuringWakeDir = new File(tempDir, 'slot-wake-rebase')
        def rebaseDuringWakeBinlog = new SeqBinlog((short) 8, rebaseDuringWakeDir, 4096L, 5, 909L)
        def wRebaseFirst = new RecordingWaiter({
            rebaseDuringWakeBinlog.rebase(88888L)
        } as Runnable)
        def wRebaseSecond = new RecordingWaiter()
        rebaseDuringWakeBinlog.parkWaiter(1L, wRebaseFirst)
        rebaseDuringWakeBinlog.parkWaiter(2L, wRebaseSecond)
        rebaseDuringWakeBinlog.append(walRecord('trigger-rebase'))

        then:
        wRebaseFirst.dataAvailableCount.get() == 1
        wRebaseFirst.cancelledCount.get() == 0
        wRebaseSecond.dataAvailableCount.get() == 0
        wRebaseSecond.cancelledCount.get() == 1
        rebaseDuringWakeBinlog.replId() == 88888L

        cleanup:
        flushBinlog?.cleanUp()
        parkBinlog?.cleanUp()
        closeOnReplaceBinlog?.cleanUp()
        rebaseParkBinlog?.cleanUp()
        rebaseCloseBinlog?.cleanUp()
        rebaseFailBinlog?.cleanUp()
        appendRetBinlog?.cleanUp()
        closeDuringWakeBinlog?.cleanUp()
        rebaseDuringWakeBinlog?.cleanUp()
    }

    def 'test cross-thread visibility fields are volatile and concurrent readers never throw'() {
        expect: 'fields read by INFO/ROLE/metrics from foreign threads must be volatile'
        Modifier.isVolatile(SeqBinlog.getDeclaredField('replId').modifiers)
        Modifier.isVolatile(SeqBinlog.getDeclaredField('headLsn').modifiers)
        Modifier.isVolatile(SeqBinlog.getDeclaredField('earliestLsn').modifiers)
        Modifier.isVolatile(SeqBinlog.getDeclaredField('fileCount').modifiers)
        Modifier.isVolatile(SeqBinlog.getDeclaredField('closed').modifiers)
        Modifier.isVolatile(SeqBinlog.getDeclaredField('rebasing').modifiers)

        when: 'a writer rotates, flushes, and rebases while a foreign reader inspects metadata'
        def slotDir = new File(tempDir, 'slot-concurrent-vis')
        def binlog = new SeqBinlog((short) 0, slotDir, 32L, 3, 100L)
        def stop = new AtomicBoolean(false)
        def failure = new AtomicReference<Throwable>()
        def ready = new CountDownLatch(2)

        def reader = Thread.start {
            ready.countDown()
            try {
                while (!stop.get() && failure.get() == null) {
                    long head = binlog.headLsn()
                    long earliest = binlog.earliestLsn()
                    int count = binlog.fileCount()
                    long id = binlog.replId()
                    binlog.isRebasing()
                    assert head >= 0L
                    assert earliest >= 0L
                    assert count >= 0
                    assert id != 0L
                }
            } catch (Throwable t) {
                failure.compareAndSet(null, t)
            }
        }

        ready.countDown()
        ready.await(5, TimeUnit.SECONDS)
        def rec = new SeqBinlogRecord(SeqBinlogRecord.Type.WAL_PUT, 'payload-12345678'.getBytes(StandardCharsets.UTF_8))
        for (int i = 0; i < 60 && failure.get() == null; i++) {
            binlog.append(rec)
            if (i % 15 == 10) {
                binlog.onFlushDb()
            }
            if (i % 25 == 24) {
                binlog.rebase(200L + i)
            }
        }
        stop.set(true)
        reader.join(5000)

        then:
        failure.get() == null
        binlog.fileCount() >= 1
        binlog.headLsn() >= binlog.earliestLsn()

        cleanup:
        binlog?.cleanUp()
    }

    def 'test PSYNC2 replId2 metadata, resetTo, shiftReplId, and legacy 16-byte meta compatibility'() {
        expect: 'PSYNC2 fields read by INFO/ROLE are volatile'
        Modifier.isVolatile(SeqBinlog.getDeclaredField('replId2').modifiers)
        Modifier.isVolatile(SeqBinlog.getDeclaredField('secondReplOffset').modifiers)

        when: 'a legacy 16-byte binlog.meta file is opened'
        def legacySlotDir = new File(tempDir, 'slot-legacy-meta')
        def legacyBinlogDir = new File(legacySlotDir, SeqBinlog.DIR_NAME)
        legacyBinlogDir.mkdirs()
        def legacyBytes = new byte[16]
        System.arraycopy('VBINLOG2'.getBytes(StandardCharsets.US_ASCII), 0, legacyBytes, 0, 8)
        ByteBuffer.wrap(legacyBytes, 8, 8).putLong(777L)
        Files.write(new File(legacyBinlogDir, SeqBinlog.META_FILE_NAME).toPath(), legacyBytes)
        def legacyBinlog = new SeqBinlog((short) 0, legacySlotDir, 4096L, 5, 0L)

        then:
        legacyBinlog.replId() == 777L
        legacyBinlog.replId2() == 0L
        legacyBinlog.secondReplOffset() == -1L

        when: 'resetTo initializes a stream at a non-zero startLsn and appends records'
        def resetSlotDir = new File(tempDir, 'slot-reset-to')
        def resetBinlog = new SeqBinlog((short) 1, resetSlotDir, 4096L, 5, 100L)
        resetBinlog.append(walRecord('before-reset'))
        def resetWaiter = new RecordingWaiter()
        resetBinlog.parkWaiter(1L, resetWaiter)
        resetBinlog.resetTo(200L, 5000L)

        then:
        resetWaiter.cancelledCount.get() == 1
        resetBinlog.replId() == 200L
        resetBinlog.replId2() == 0L
        resetBinlog.secondReplOffset() == -1L
        resetBinlog.earliestLsn() == 5000L
        resetBinlog.headLsn() == 5000L
        resetBinlog.fileCount() == 1

        when: 'appending after resetTo and reopening'
        def r1 = walRecord('after-reset-1')
        long headAfterR1 = resetBinlog.append(r1)
        def batch = resetBinlog.readBatch(5000L, 1024)
        resetBinlog.cleanUp()
        def reopenedReset = new SeqBinlog((short) 1, resetSlotDir, 4096L, 5, 0L)

        then:
        headAfterR1 == 5000L + r1.encodedLength()
        !batch.expired()
        batch.nextLsn() == headAfterR1
        reopenedReset.replId() == 200L
        reopenedReset.replId2() == 0L
        reopenedReset.secondReplOffset() == -1L
        reopenedReset.earliestLsn() == 5000L
        reopenedReset.headLsn() == headAfterR1

        when: 'resetTo rejects negative startLsn'
        reopenedReset.resetTo(300L, -1L)

        then:
        thrown(IllegalArgumentException)

        when: 'shiftReplId preserves sealed and active files while recording replId2 and secondReplOffset'
        def shiftSlotDir = new File(tempDir, 'slot-shift-replid')
        def shiftBinlog = new SeqBinlog((short) 2, shiftSlotDir, 40L, 5, 1000L)
        def s1 = walRecord('first-epoch-1')
        def s2 = walRecord('first-epoch-2')
        def s3 = walRecord('first-epoch-3')
        long lsn1 = shiftBinlog.append(s1)
        long lsn2 = shiftBinlog.append(s2)
        long lsn3 = shiftBinlog.append(s3)
        int filesBeforeShift = shiftBinlog.fileCount()
        def shiftWaiter = new RecordingWaiter()
        shiftBinlog.parkWaiter(2L, shiftWaiter)

        shiftBinlog.shiftReplId(2000L)

        then:
        shiftWaiter.cancelledCount.get() == 1
        shiftBinlog.replId() == 2000L
        shiftBinlog.replId2() == 1000L
        shiftBinlog.secondReplOffset() == lsn3
        shiftBinlog.headLsn() == lsn3
        shiftBinlog.fileCount() == filesBeforeShift
        filesBeforeShift >= 2

        when: 'appending under new replId, reading across secondReplOffset, and reopening'
        def s4 = walRecord('second-epoch-4')
        long lsn4 = shiftBinlog.append(s4)
        def crossBatch = shiftBinlog.readBatch(0L, 4096)
        shiftBinlog.cleanUp()
        def reopenedShift = new SeqBinlog((short) 2, shiftSlotDir, 40L, 5, 0L)

        then:
        !crossBatch.expired()
        crossBatch.nextLsn() == lsn4
        reopenedShift.replId() == 2000L
        reopenedShift.replId2() == 1000L
        reopenedShift.secondReplOffset() == lsn3
        reopenedShift.headLsn() == lsn4

        when: 'shiftReplId with same replId does not overwrite replId2'
        reopenedShift.shiftReplId(2000L)

        then:
        reopenedShift.replId() == 2000L
        reopenedShift.replId2() == 1000L
        reopenedShift.secondReplOffset() == lsn3

        when: 'rebase clears replId2 and secondReplOffset and resets to 0'
        reopenedShift.rebase(3000L)

        then:
        reopenedShift.replId() == 3000L
        reopenedShift.replId2() == 0L
        reopenedShift.secondReplOffset() == -1L
        reopenedShift.earliestLsn() == 0L
        reopenedShift.headLsn() == 0L

        cleanup:
        legacyBinlog?.cleanUp()
        resetBinlog?.cleanUp()
        reopenedReset?.cleanUp()
        shiftBinlog?.cleanUp()
        reopenedShift?.cleanUp()
    }
}
