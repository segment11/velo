package io.velo.repl.v2

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermissions

import spock.lang.Specification
import spock.lang.TempDir

import io.velo.persist.BigStringFiles

class BigStringStagingTest extends Specification {
    static final short SLOT = 0

    @TempDir
    Path tempDir

    private BigStringFiles newBigStringFiles(String subDirName = 'slot-0') {
        def slotDir = tempDir.resolve(subDirName).toFile()
        slotDir.mkdirs()
        return new BigStringFiles(SLOT, slotDir)
    }

    private static byte[] patternBytes(int length, int seed = 31) {
        def bytes = new byte[length]
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) ((i * seed + 7) & 0xff)
        }
        return bytes
    }

    def 'test reassemble 600 KB payload across 3 chunks atomically commits on final chunk'() {
        given:
        def bigStringFiles = newBigStringFiles()
        def staging = new BigStringStaging(bigStringFiles)

        long uuid = 1001L
        int bucketIndex = 3
        long keyHash = 987654321L
        int totalLength = 600 * 1024
        def payload = patternBytes(totalLength)

        int chunk1Len = BigStringStaging.DEFAULT_CHUNK_SIZE
        int chunk2Len = BigStringStaging.DEFAULT_CHUNK_SIZE
        int chunk3Len = totalLength - chunk1Len - chunk2Len
        def chunk1 = Arrays.copyOfRange(payload, 0, chunk1Len)
        def chunk2 = Arrays.copyOfRange(payload, chunk1Len, chunk1Len + chunk2Len)
        def chunk3 = Arrays.copyOfRange(payload, chunk1Len + chunk2Len, totalLength)

        def bucketDir = new File(bigStringFiles.getBigStringDir(), String.valueOf(bucketIndex))
        def tmpFile = new File(bucketDir, "${uuid}_${keyHash}${BigStringStaging.TMP_SUFFIX}")
        def finalFile = new File(bucketDir, "${uuid}_${keyHash}")

        expect:
        !staging.hasInFlight()
        chunk1Len == 256 * 1024
        chunk3Len == 88 * 1024

        when: 'chunk 1 is accepted'
        boolean done1 = staging.acceptChunk(uuid, bucketIndex, keyHash, totalLength, 0, chunk1)

        then: 'in-flight tmp exists and final file does not yet exist'
        !done1
        staging.hasInFlight()
        tmpFile.exists()
        !finalFile.exists()

        when: 'chunk 2 is accepted'
        boolean done2 = staging.acceptChunk(uuid, bucketIndex, keyHash, totalLength, chunk1Len, chunk2)

        then: 'still in-flight and final file still does not exist'
        !done2
        staging.hasInFlight()
        tmpFile.exists()
        !finalFile.exists()

        when: 'chunk 3 completes the payload'
        boolean done3 = staging.acceptChunk(uuid, bucketIndex, keyHash, totalLength, chunk1Len + chunk2Len, chunk3)

        then: 'tmp is atomically moved to final file and stats are updated'
        done3
        !staging.hasInFlight()
        !tmpFile.exists()
        finalFile.exists()
        bigStringFiles.getBigStringBytes(uuid, bucketIndex, keyHash) == payload
        bigStringFiles.getWriteFileCountTotal() == 1L
        bigStringFiles.getWriteByteLengthTotal() == (long) totalLength
        bigStringFiles.getBigStringFilesCount() == 1
        bigStringFiles.getDiskUsage() == (long) totalLength
    }

    def 'test single chunk and zero length big string commits'() {
        given:
        def bigStringFiles = newBigStringFiles()
        def staging = new BigStringStaging(bigStringFiles)

        def singlePayload = patternBytes(4096, 17)
        def bucketDir = new File(bigStringFiles.getBigStringDir(), '1')

        when: 'single-chunk big string arrives at offset 0'
        boolean doneSingle = staging.acceptChunk(10L, 1, 100L, singlePayload.length, 0, singlePayload)

        then:
        doneSingle
        !staging.hasInFlight()
        !new File(bucketDir, "10_100${BigStringStaging.TMP_SUFFIX}").exists()
        bigStringFiles.getBigStringBytes(10L, 1, 100L) == singlePayload
        bigStringFiles.getBigStringFilesCount() == 1
        bigStringFiles.getWriteFileCountTotal() == 1L
        bigStringFiles.getWriteByteLengthTotal() == 4096L

        when: 'zero-length big string arrives'
        boolean doneZero = staging.acceptChunk(20L, 1, 200L, 0, 0, new byte[0])

        then:
        doneZero
        !staging.hasInFlight()
        !new File(bucketDir, "20_200${BigStringStaging.TMP_SUFFIX}").exists()
        new File(bucketDir, '20_200').exists()
        bigStringFiles.getBigStringBytes(20L, 1, 200L) == new byte[0]
        bigStringFiles.getBigStringFilesCount() == 2
        bigStringFiles.getWriteFileCountTotal() == 2L
        bigStringFiles.getWriteByteLengthTotal() == 4096L

        when: 'zero-length big string is overwritten with another zero-length big string'
        boolean doneZeroOverwrite = staging.acceptChunk(20L, 1, 200L, 0, 0, new byte[0])

        then: 'bigStringFilesCount is not double-counted'
        doneZeroOverwrite
        !staging.hasInFlight()
        bigStringFiles.getBigStringFilesCount() == 2
        bigStringFiles.getWriteFileCountTotal() == 3L
    }

    def 'test overwrite existing committed big string updates bytes and evicts stale LRU entry'() {
        given:
        def bigStringFiles = newBigStringFiles()
        def staging = new BigStringStaging(bigStringFiles)

        long uuid = 55L
        int bucketIndex = 2
        long keyHash = 555L
        def oldBytes = patternBytes(1024, 5)
        def newBytes = patternBytes(2048, 9)

        assert staging.acceptChunk(uuid, bucketIndex, keyHash, oldBytes.length, 0, oldBytes)

        when: 'read twice with LRU enabled to confirm LRU is seeded'
        def firstRead = bigStringFiles.getBigStringBytes(uuid, bucketIndex, keyHash, true)
        long readsAfterFirst = bigStringFiles.getReadFileCountTotal()
        def secondRead = bigStringFiles.getBigStringBytes(uuid, bucketIndex, keyHash, true)
        long readsAfterSecond = bigStringFiles.getReadFileCountTotal()

        then:
        firstRead == oldBytes
        secondRead == oldBytes
        readsAfterFirst == 1L
        readsAfterSecond == 1L

        when: 'overwrite same big string via staging'
        boolean committed = staging.acceptChunk(uuid, bucketIndex, keyHash, newBytes.length, 0, newBytes)
        def afterOverwrite = bigStringFiles.getBigStringBytes(uuid, bucketIndex, keyHash, true)

        then: 'stale LRU entry was evicted and new bytes are returned from disk'
        committed
        afterOverwrite == newBytes
        bigStringFiles.getReadFileCountTotal() == 2L
        bigStringFiles.getBigStringFilesCount() == 1
        bigStringFiles.getDiskUsage() == (long) newBytes.length
        bigStringFiles.getWriteFileCountTotal() == 2L
        bigStringFiles.getWriteByteLengthTotal() == (long) (oldBytes.length + newBytes.length)
    }

    def 'test invalid offsets mismatches and oversized chunks throw ioexception and clean up tmp'() {
        given:
        def bigStringFiles = newBigStringFiles()
        def staging = new BigStringStaging(bigStringFiles)

        def bucketDir = new File(bigStringFiles.getBigStringDir(), '0')
        def tmpFile = new File(bucketDir, "77_777${BigStringStaging.TMP_SUFFIX}")

        when: 'continuation chunk arrives with no active staging'
        staging.acceptChunk(77L, 0, 777L, 100, 10, new byte[10])

        then:
        thrown(IOException)
        !staging.hasInFlight()

        when: 'out-of-order offset after chunk 1'
        assert !staging.acceptChunk(77L, 0, 777L, 100, 0, new byte[20])
        assert tmpFile.exists()
        staging.acceptChunk(77L, 0, 777L, 100, 30, new byte[20])

        then:
        thrown(IOException)
        !staging.hasInFlight()
        !tmpFile.exists()

        when: 'mismatched uuid on chunk 2'
        assert !staging.acceptChunk(77L, 0, 777L, 100, 0, new byte[20])
        staging.acceptChunk(78L, 0, 777L, 100, 20, new byte[20])

        then:
        thrown(IOException)
        !staging.hasInFlight()
        !tmpFile.exists()

        when: 'mismatched bucketIndex on chunk 2'
        assert !staging.acceptChunk(77L, 0, 777L, 100, 0, new byte[20])
        staging.acceptChunk(77L, 1, 777L, 100, 20, new byte[20])

        then:
        thrown(IOException)
        !staging.hasInFlight()
        !tmpFile.exists()

        when: 'mismatched keyHash on chunk 2'
        assert !staging.acceptChunk(77L, 0, 777L, 100, 0, new byte[20])
        staging.acceptChunk(77L, 0, 888L, 100, 20, new byte[20])

        then:
        thrown(IOException)
        !staging.hasInFlight()
        !tmpFile.exists()

        when: 'mismatched totalLength on chunk 2'
        assert !staging.acceptChunk(77L, 0, 777L, 100, 0, new byte[20])
        staging.acceptChunk(77L, 0, 777L, 200, 20, new byte[20])

        then:
        thrown(IOException)
        !staging.hasInFlight()
        !tmpFile.exists()

        when: 'negative totalLength aborts active staging'
        assert !staging.acceptChunk(77L, 0, 777L, 100, 0, new byte[20])
        staging.acceptChunk(77L, 0, 777L, -1, 0, new byte[0])

        then:
        thrown(IOException)
        !staging.hasInFlight()
        !tmpFile.exists()

        when: 'negative offset aborts active staging'
        assert !staging.acceptChunk(77L, 0, 777L, 100, 0, new byte[20])
        staging.acceptChunk(77L, 0, 777L, 100, -5, new byte[10])

        then:
        thrown(IOException)
        !staging.hasInFlight()
        !tmpFile.exists()

        when: 'oversized chunk beyond totalLength aborts active staging'
        assert !staging.acceptChunk(77L, 0, 777L, 100, 0, new byte[20])
        staging.acceptChunk(77L, 0, 777L, 100, 20, new byte[81])

        then:
        thrown(IOException)
        !staging.hasInFlight()
        !tmpFile.exists()

        when: 'integer overflow on offset + chunk length is caught via long arithmetic'
        assert !staging.acceptChunk(77L, 0, 777L, 100, 0, new byte[20])
        staging.acceptChunk(77L, 0, 777L, Integer.MAX_VALUE, Integer.MAX_VALUE, new byte[10])

        then:
        thrown(IOException)
        !staging.hasInFlight()
        !tmpFile.exists()

        when: 'null chunkBytes aborts active staging and throws IOException'
        assert !staging.acceptChunk(77L, 0, 777L, 100, 0, new byte[20])
        staging.acceptChunk(77L, 0, 777L, 100, 20, null)

        then:
        thrown(IOException)
        !staging.hasInFlight()
        !tmpFile.exists()
    }

    def 'test abandoned in flight tmp is cleaned up when new offset zero starts'() {
        given:
        def bigStringFiles = newBigStringFiles()
        def staging = new BigStringStaging(bigStringFiles)

        def abandonedTmp = new File(bigStringFiles.getBigStringDir(), "1_10${BigStringStaging.TMP_SUFFIX}")
        def abandonedFinal = new File(bigStringFiles.getBigStringDir(), '0/1_10')
        def bucket0AbandonedTmp = new File(bigStringFiles.getBigStringDir(), "0/1_10${BigStringStaging.TMP_SUFFIX}")

        when: 'start first big string and leave it incomplete'
        boolean done1 = staging.acceptChunk(1L, 0, 10L, 100, 0, patternBytes(40))

        then:
        !done1
        staging.hasInFlight()
        bucket0AbandonedTmp.exists()
        !abandonedTmp.exists()

        when: 'a new big string starts at offset 0'
        def payload2 = patternBytes(64, 13)
        boolean done2 = staging.acceptChunk(2L, 4, 20L, payload2.length, 0, payload2)

        then: 'abandoned tmp is deleted and new big string commits cleanly'
        done2
        !staging.hasInFlight()
        !bucket0AbandonedTmp.exists()
        !abandonedFinal.exists()
        bigStringFiles.getBigStringBytes(2L, 4, 20L) == payload2
    }

    def 'test commit and open failures throw ioexception loudly and delete tmp'() {
        given:
        def bigStringFiles = newBigStringFiles('slot-fail')
        def staging = new BigStringStaging(bigStringFiles)

        and: 'target path is blocked by a non-empty directory'
        def bucketDir = new File(bigStringFiles.getBigStringDir(), '5')
        def blockingDir = new File(bucketDir, '99_999')
        blockingDir.mkdirs()
        new File(blockingDir, 'blocker.txt').text = 'keep non-empty'
        def tmpFile = new File(bucketDir, "99_999${BigStringStaging.TMP_SUFFIX}")

        when: 'staging attempts to commit over the non-empty directory'
        staging.acceptChunk(99L, 5, 999L, 16, 0, patternBytes(16))

        then: 'IOException propagates loudly and tmp file is removed'
        thrown(IOException)
        !staging.hasInFlight()
        !tmpFile.exists()
        bigStringFiles.getWriteFileCountTotal() == 0L
        bigStringFiles.getWriteByteLengthTotal() == 0L

        when: 'commitStagedFile called directly with negative totalLength'
        def validTmp = new File(bucketDir, 'dummy.tmp')
        validTmp.bytes = [1, 2, 3] as byte[]
        bigStringFiles.commitStagedFile(100L, 5, 1000L, validTmp, -1)

        then:
        thrown(IOException)

        when: 'commitStagedFile called directly with missing stagedTmpFile'
        bigStringFiles.commitStagedFile(100L, 5, 1000L, new File(bucketDir, 'missing.tmp'), 3)

        then:
        thrown(IOException)

        when: 'commitStagedFile called directly with a directory instead of a regular file'
        bigStringFiles.commitStagedFile(100L, 5, 1000L, blockingDir, 3)

        then:
        thrown(IOException)

        when: 'commitStagedFile called directly with mismatched totalLength'
        def mismatchedTmp = new File(bucketDir, '102_1002.tmp')
        mismatchedTmp.bytes = [1, 2, 3, 4] as byte[]
        def mismatchedTarget = new File(bucketDir, '102_1002')
        bigStringFiles.commitStagedFile(102L, 5, 1002L, mismatchedTmp, 10)

        then: 'throws IOException without moving tmp file or altering stats'
        thrown(IOException)
        mismatchedTmp.exists()
        !mismatchedTarget.exists()
        bigStringFiles.getWriteFileCountTotal() == 0L
        bigStringFiles.getWriteByteLengthTotal() == 0L
        bigStringFiles.getBigStringFilesCount() == 0
        bigStringFiles.getDiskUsage() == 0L

        when: 'staging attempts to open tmp file in a read-only bucket directory'
        def roBucketDir = new File(bigStringFiles.getBigStringDir(), '6')
        roBucketDir.mkdirs()
        Files.setAttribute(roBucketDir.toPath(),
                'posix:permissions', PosixFilePermissions.fromString('r-xr-xr-x'))
        staging.acceptChunk(101L, 6, 1001L, 16, 0, patternBytes(16))

        then:
        thrown(IOException)
        !staging.hasInFlight()

        cleanup:
        if (roBucketDir != null && roBucketDir.exists()) {
            Files.setAttribute(roBucketDir.toPath(),
                    'posix:permissions', PosixFilePermissions.fromString('rwxrwxrwx'))
        }
    }

    def 'test purge all and clean up delete active and leftover tmp files while keeping committed files'() {
        given:
        def bigStringFiles = newBigStringFiles()
        def staging = new BigStringStaging(bigStringFiles)

        def committed0 = patternBytes(128, 3)
        def committed2 = patternBytes(256, 7)
        assert staging.acceptChunk(1L, 0, 11L, committed0.length, 0, committed0)
        assert staging.acceptChunk(2L, 2, 22L, committed2.length, 0, committed2)

        and: 'leftover tmp files across multiple bucket subdirs and root'
        def bucket0Tmp = new File(bigStringFiles.getBigStringDir(), "0/9_99${BigStringStaging.TMP_SUFFIX}")
        bucket0Tmp.bytes = [1, 2, 3] as byte[]
        def bucket1Dir = new File(bigStringFiles.getBigStringDir(), '1')
        bucket1Dir.mkdirs()
        def bucket1Tmp = new File(bucket1Dir, "8_88${BigStringStaging.TMP_SUFFIX}")
        bucket1Tmp.bytes = [4, 5, 6] as byte[]
        def rootTmp = new File(bigStringFiles.getBigStringDir(), "stray${BigStringStaging.TMP_SUFFIX}")
        rootTmp.bytes = [7, 8] as byte[]

        and: 'an active in-flight staging in bucket 3'
        assert !staging.acceptChunk(3L, 3, 33L, 500, 0, patternBytes(100))
        def activeTmp = new File(bigStringFiles.getBigStringDir(), "3/3_33${BigStringStaging.TMP_SUFFIX}")
        assert activeTmp.exists()
        assert staging.hasInFlight()

        when: 'purgeAll is called'
        staging.purgeAll()

        then: 'all active and leftover tmp files are gone while committed files remain intact'
        !staging.hasInFlight()
        !activeTmp.exists()
        !bucket0Tmp.exists()
        !bucket1Tmp.exists()
        !rootTmp.exists()
        bigStringFiles.getBigStringBytes(1L, 0, 11L) == committed0
        bigStringFiles.getBigStringBytes(2L, 2, 22L) == committed2

        when: 'another active staging is started and cleanUp is called'
        assert !staging.acceptChunk(4L, 4, 44L, 500, 0, patternBytes(50))
        def activeTmp2 = new File(bigStringFiles.getBigStringDir(), "4/4_44${BigStringStaging.TMP_SUFFIX}")
        assert activeTmp2.exists()
        staging.cleanUp()

        then:
        !staging.hasInFlight()
        !activeTmp2.exists()
        bigStringFiles.getBigStringBytes(1L, 0, 11L) == committed0
        bigStringFiles.getBigStringBytes(2L, 2, 22L) == committed2

        when: 'purgeAll is called when a leftover tmp file is inside a read-only bucket directory'
        def roDir = new File(bigStringFiles.getBigStringDir(), '7')
        roDir.mkdirs()
        def lockedTmp = new File(roDir, "7_77${BigStringStaging.TMP_SUFFIX}")
        lockedTmp.bytes = [1] as byte[]
        Files.setAttribute(roDir.toPath(),
                'posix:permissions', PosixFilePermissions.fromString('r-xr-xr-x'))
        staging.purgeAll()

        then: 'purgeAll handles delete failure gracefully without throwing'
        noExceptionThrown()
        lockedTmp.exists()

        when: 'purgeAll encounters an unreadable bucket dir alongside readable sibling bucket with tmp files'
        def unreadableDir = new File(bigStringFiles.getBigStringDir(), '8')
        unreadableDir.mkdirs()
        def siblingDir = new File(bigStringFiles.getBigStringDir(), '9')
        siblingDir.mkdirs()
        def siblingTmp = new File(siblingDir, "9_900${BigStringStaging.TMP_SUFFIX}")
        siblingTmp.bytes = [9, 8, 7] as byte[]
        Files.setAttribute(unreadableDir.toPath(),
                'posix:permissions', PosixFilePermissions.fromString('---------'))
        staging.purgeAll()

        then: 'purgeAll does not throw and still cleans sibling bucket tmp files'
        noExceptionThrown()
        !siblingTmp.exists()
        bigStringFiles.getBigStringBytes(1L, 0, 11L) == committed0

        when: 'purgeAll is called after bigStringDir is removed'
        Files.setAttribute(roDir.toPath(),
                'posix:permissions', PosixFilePermissions.fromString('rwxrwxrwx'))
        Files.setAttribute(unreadableDir.toPath(),
                'posix:permissions', PosixFilePermissions.fromString('rwxrwxrwx'))
        bigStringFiles.getBigStringDir().deleteDir()
        staging.purgeAll()

        then:
        noExceptionThrown()

        cleanup:
        if (roDir != null && roDir.exists()) {
            Files.setAttribute(roDir.toPath(),
                    'posix:permissions', PosixFilePermissions.fromString('rwxrwxrwx'))
        }
        if (unreadableDir != null && unreadableDir.exists()) {
            Files.setAttribute(unreadableDir.toPath(),
                    'posix:permissions', PosixFilePermissions.fromString('rwxrwxrwx'))
        }
    }

    def 'test big string files reopen ignores leftover tmp files'() {
        given:
        def slotDir = tempDir.resolve('slot-reopen').toFile()
        slotDir.mkdirs()
        def initial = new BigStringFiles(SLOT, slotDir)
        def staging = new BigStringStaging(initial)

        def committedBytes = patternBytes(512, 11)
        assert staging.acceptChunk(10L, 0, 100L, committedBytes.length, 0, committedBytes)

        and: 'leftover tmp files exist on disk in same bucket and another bucket'
        assert !staging.acceptChunk(20L, 0, 200L, 1000, 0, patternBytes(200))
        def leftoverOtherBucketDir = new File(initial.getBigStringDir(), '1')
        leftoverOtherBucketDir.mkdirs()
        new File(leftoverOtherBucketDir, "30_300${BigStringStaging.TMP_SUFFIX}").bytes = patternBytes(150)

        when: 'BigStringFiles is reopened on the same slot directory'
        def reopened = new BigStringFiles(SLOT, slotDir)
        def bucket0Ids = reopened.getBigStringFileIdList(0)
        def bucket1Ids = reopened.getBigStringFileIdList(1)

        then: 'reopen succeeds and does not count or list leftover tmp files'
        reopened.getBigStringFilesCount() == 1
        reopened.getDiskUsage() == (long) committedBytes.length
        bucket0Ids.size() == 1
        bucket0Ids[0].uuid() == 10L
        bucket0Ids[0].bucketIndex() == 0
        bucket0Ids[0].keyHash() == 100L
        bucket1Ids.isEmpty()
        reopened.getBigStringBytes(10L, 0, 100L) == committedBytes

        cleanup:
        staging.cleanUp()
    }
}
