package io.velo.persist;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;

import com.kenai.jffi.MemoryIO;
import com.kenai.jffi.PageManager;
import org.apache.commons.io.FileUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.ConfForSlot;
import io.velo.NeedCleanUp;
import io.velo.StaticMemoryPrepareBytesStats;
import io.velo.metric.InSlotMetricCollector;

/**
 * Manages file read and write operations for chunk data files with off-heap I/O buffers and an in-memory LRU cache.
 */
public class ChunkFdReadWrite implements InMemoryEstimate, InSlotMetricCollector, NeedCleanUp {

    private static final Logger log = LoggerFactory.getLogger(ChunkFdReadWrite.class);

    /**
     * The number of segments to batch write at once.
     */
    public static final int BATCH_ONCE_SEGMENT_COUNT_WRITE = 4;

    /**
     * The number of segments to batch read during the merge process.
     */
    static final int BATCH_ONCE_SEGMENT_COUNT_FOR_MERGE = 32;

    /**
     * The name of the file descriptor.
     */
    @VisibleForTesting
    final String name;

    /**
     * The RandomAccessFile instance used for file operations.
     */
    private final RandomAccessFile raf;

    /**
     * The current write index in the file.
     */
    @VisibleForTesting
    long writeIndex;

    /**
     * Indicates whether the LRU cache is enabled.
     */
    private boolean isLRUOn = false;

    // Metric stats
    private long readBytesTotal;
    private long readTimeTotalUs;
    @VisibleForTesting
    long readCountTotal;

    private long writeBytesTotal;
    private long writeTimeTotalUs;
    @VisibleForTesting
    long writeCountTotal;

    @VisibleForTesting
    long lruHitCounter;
    @VisibleForTesting
    long lruMissCounter;

    // Reusable off-heap I/O buffers
    private ByteBuffer oneSegmentBuffer;
    private long oneSegmentAddress;

    private ByteBuffer writeSegmentBatchBuffer;
    private long writeSegmentBatchAddress;

    private ByteBuffer forReplBuffer;
    private long forReplAddress;

    private ByteBuffer readForMergeBatchBuffer;
    private long readForMergeBatchAddress;

    private int segmentLength;
    private int fdIndex;

    /**
     * LRUMap for caching segment bytes by relative segment index.
     */
    @VisibleForTesting
    IntByteArrayLRUMap oneSegmentBytesByIndexLRU;

    /**
     * Creates a chunk file descriptor reader/writer for the given file.
     *
     * @param name the name of the file descriptor
     * @param file the file to be read from and written to
     * @throws IOException if there is an error during file operations
     */
    public ChunkFdReadWrite(String name, @NotNull File file) throws IOException {
        this.name = name;
        if (!file.exists()) {
            FileUtils.touch(file);
        }
        this.writeIndex = file.length();

        this.raf = new RandomAccessFile(file, "rw");
        log.info("Opened name={}, file length={}MB", name, this.writeIndex / 1024 / 1024);
    }

    /**
     * Initializes off-heap I/O buffers and the optional per-FD LRU cache.
     *
     * @param fdIndex the index of this fd in the chunk fd array
     */
    public void initByteBuffers(int fdIndex) {
        this.segmentLength = ConfForSlot.global.confChunk.segmentLength;
        this.fdIndex = fdIndex;

        initLRU(segmentLength);

        long initMemoryN = 0;

        var pageManager = PageManager.getInstance();
        var m = MemoryIO.getInstance();

        var npagesOneSegment = segmentLength / LocalPersist.PAGE_SIZE;

        this.oneSegmentAddress = pageManager.allocatePages(npagesOneSegment, LocalPersist.PROTECTION);
        this.oneSegmentBuffer = m.newDirectByteBuffer(oneSegmentAddress, segmentLength);
        initMemoryN += oneSegmentBuffer.capacity();

        // chunk write segment batch
        var npagesWriteSegmentBatch = npagesOneSegment * BATCH_ONCE_SEGMENT_COUNT_WRITE;
        this.writeSegmentBatchAddress = pageManager.allocatePages(npagesWriteSegmentBatch, LocalPersist.PROTECTION);
        this.writeSegmentBatchBuffer = m.newDirectByteBuffer(writeSegmentBatchAddress, npagesWriteSegmentBatch * LocalPersist.PAGE_SIZE);

        // chunk repl
        var npagesRepl = npagesOneSegment * ConfForSlot.global.confChunk.onceReadSegmentCountWhenRepl;
        this.forReplAddress = pageManager.allocatePages(npagesRepl, LocalPersist.PROTECTION);
        this.forReplBuffer = m.newDirectByteBuffer(forReplAddress, npagesRepl * LocalPersist.PAGE_SIZE);

        // merge worker batch read
        int npagesMerge = npagesOneSegment * BATCH_ONCE_SEGMENT_COUNT_FOR_MERGE;
        this.readForMergeBatchAddress = pageManager.allocatePages(npagesMerge, LocalPersist.PROTECTION);
        this.readForMergeBatchBuffer = m.newDirectByteBuffer(readForMergeBatchAddress, npagesMerge * LocalPersist.PAGE_SIZE);

        initMemoryN += writeSegmentBatchBuffer.capacity() + forReplBuffer.capacity() + readForMergeBatchBuffer.capacity();

        int initMemoryMB = (int) (initMemoryN / 1024 / 1024);
        log.info("Static memory init, type={}, MB={}, name={}", StaticMemoryPrepareBytesStats.Type.fd_read_write_buffer, initMemoryMB, name);
        StaticMemoryPrepareBytesStats.add(StaticMemoryPrepareBytesStats.Type.fd_read_write_buffer, initMemoryMB, false);
    }

    private void initLRU(int segmentLength) {
        // per fd, if one chunk has too many fd files, may OOM
        int maxSize = ConfForSlot.global.confChunk.lruPerFd.maxSize;
        var lruMemoryRequireMB = ((long) maxSize * segmentLength) / 1024 / 1024;
        log.info("Chunk lru max size for one chunk fd={}, segment length={}, memory require={}MB, name={}",
                maxSize, segmentLength, lruMemoryRequireMB, name);
        log.info("LRU prepare, type={}, MB={}, fd={}, chunk", LRUPrepareBytesStats.Type.fd_chunk_data, lruMemoryRequireMB, name);
        LRUPrepareBytesStats.add(LRUPrepareBytesStats.Type.fd_chunk_data, name, (int) lruMemoryRequireMB, true);

        if (maxSize > 0) {
            this.oneSegmentBytesByIndexLRU = new IntByteArrayLRUMap(maxSize);
            this.isLRUOn = true;
        }
    }

    @Override
    public Map<String, Double> collect() {
        final String prefix = "fd_c_" + fdIndex + "_";

        var map = new HashMap<String, Double>();
        map.put(prefix + "write_index", (double) writeIndex);

        if (readCountTotal > 0) {
            map.put(prefix + "read_bytes_total", (double) readBytesTotal);
            map.put(prefix + "read_time_total_us", (double) readTimeTotalUs);
            map.put(prefix + "read_count_total", (double) readCountTotal);
            map.put(prefix + "read_time_avg_us", (double) readTimeTotalUs / readCountTotal);
        }

        if (writeCountTotal > 0) {
            map.put(prefix + "write_bytes_total", (double) writeBytesTotal);
            map.put(prefix + "write_time_total_us", (double) writeTimeTotalUs);
            map.put(prefix + "write_count_total", (double) writeCountTotal);
            map.put(prefix + "write_time_avg_us", (double) writeTimeTotalUs / writeCountTotal);
        }

        if (lruHitCounter > 0) {
            map.put(prefix + "lru_hit_counter", (double) lruHitCounter);

            var hitMissTotal = lruHitCounter + lruMissCounter;
            map.put(prefix + "lru_hit_ratio", (double) lruHitCounter / hitMissTotal);
        }
        if (lruMissCounter > 0) {
            map.put(prefix + "lru_miss_counter", (double) lruMissCounter);
        }

        return map;
    }

    @Override
    public long estimate(@NotNull StringBuilder sb) {
        long size = 0;
        size += oneSegmentBuffer.capacity();
        size += writeSegmentBatchBuffer.capacity();
        size += forReplBuffer.capacity();
        size += readForMergeBatchBuffer.capacity();
        sb.append("Chunk fd read write buffer, name: ").append(name).append(", size: ").append(size).append("\n");

        if (isLRUOn) {
            var size2 = oneSegmentBytesByIndexLRU.estimateBytes();
            sb.append("LRU cache: ").append(size2).append("\n");
            size += size2;
        }
        return size;
    }

    @Override
    public void cleanUp() {
        var npagesOneSegment = segmentLength / LocalPersist.PAGE_SIZE;

        var pageManager = PageManager.getInstance();
        if (oneSegmentAddress != 0) {
            pageManager.freePages(oneSegmentAddress, npagesOneSegment);
            log.info("Clean up chunk fd read, name={}, one segment address={}", name, oneSegmentAddress);

            oneSegmentAddress = 0;
            oneSegmentBuffer = null;
        }

        if (writeSegmentBatchAddress != 0) {
            var npagesWriteSegmentBatch = npagesOneSegment * BATCH_ONCE_SEGMENT_COUNT_WRITE;
            pageManager.freePages(writeSegmentBatchAddress, npagesWriteSegmentBatch);
            log.info("Clean up chunk fd write, name={}, write segment batch address={}", name, writeSegmentBatchAddress);

            writeSegmentBatchAddress = 0;
            writeSegmentBatchBuffer = null;
        }

        if (forReplAddress != 0) {
            var npagesRepl = npagesOneSegment * ConfForSlot.global.confChunk.onceReadSegmentCountWhenRepl;
            pageManager.freePages(forReplAddress, npagesRepl);
            log.info("Clean up chunk fd read, name={}, for repl address={}", name, forReplAddress);

            forReplAddress = 0;
            forReplBuffer = null;
        }

        if (readForMergeBatchAddress != 0) {
            var npagesMerge = npagesOneSegment * BATCH_ONCE_SEGMENT_COUNT_FOR_MERGE;
            pageManager.freePages(readForMergeBatchAddress, npagesMerge);
            log.info("Clean up chunk fd read, name={}, read for merge batch address={}", name, readForMergeBatchAddress);

            readForMergeBatchAddress = 0;
            readForMergeBatchBuffer = null;
        }

        if (raf != null) {
            try {
                raf.close();
                log.info("Closed raf, name={}", name);
            } catch (IOException e) {
                log.error("Close raf error, name={}", name, e);
            }
        }
    }

    @Override
    public String toString() {
        return "ChunkFdReadWrite{" +
                "name='" + name + '\'' +
                ", writeIndex=" + writeIndex +
                ", isLRUOn=" + isLRUOn +
                ", segmentLength=" + segmentLength +
                '}';
    }

    private interface WriteBufferPrepare {
        void prepare(ByteBuffer buffer);
    }

    private void checkSegmentIndex(int segmentIndex) {
        if (segmentIndex < 0 || segmentIndex >= ConfForSlot.global.confChunk.segmentNumberPerFd) {
            throw new IllegalArgumentException("Segment index=" + segmentIndex + " must be in [0, " + ConfForSlot.global.confChunk.segmentNumberPerFd + ")");
        }
    }

    private byte[] readByBuffer(int segmentIndex, @NotNull ByteBuffer buffer, boolean isRefreshLRUCache) {
        return readByBuffer(segmentIndex, buffer, isRefreshLRUCache, buffer.capacity(), false);
    }

    private byte[] readByBuffer(int segmentIndex, @NotNull ByteBuffer buffer, boolean isRefreshLRUCache, int length) {
        return readByBuffer(segmentIndex, buffer, isRefreshLRUCache, length, false);
    }

    // Reused only by readOneSegmentForRead when !isLRUOn and readLength == segmentLength.
    private byte[] oneSegmentReadScratch;

    private byte[] readByBuffer(int segmentIndex, @NotNull ByteBuffer buffer, boolean isRefreshLRUCache, int length,
                                boolean reuseScratch) {
        checkSegmentIndex(segmentIndex);
        if (length > buffer.capacity()) {
            throw new IllegalArgumentException("Read length must be less than buffer capacity=" + buffer.capacity() + ", read length=" + length + ", name=" + name);
        }

        var isOnlyOneSegment = length == segmentLength;
        int segmentCount;
        if (isOnlyOneSegment) {
            segmentCount = 1;

            if (isLRUOn) {
                var bytesCached = oneSegmentBytesByIndexLRU.get(segmentIndex);
                if (bytesCached != null) {
                    lruHitCounter++;
                    return bytesCached;
                } else {
                    lruMissCounter++;
                }
            }
        } else {
            segmentCount = length / segmentLength;
        }

        long offset = (long) segmentIndex * segmentLength;
        if (offset >= writeIndex) {
            return null;
        }

        int readLength = length;
        long lastSegmentOffset = offset + ((long) segmentCount * segmentLength);
        if (writeIndex <= lastSegmentOffset) {
            readLength = (int) (writeIndex - offset);
        }
        if (readLength < 0) {
            throw new IllegalArgumentException("Read length must be greater than 0, read length=" + readLength);
        }
        if (readLength > length) {
            throw new IllegalArgumentException("Read length must be less than given length=" + length + ", read length=" + readLength);
        }

        buffer.clear();

        var beginT = System.nanoTime();
        int n;
        try {
            n = raf.getChannel().read(buffer, offset);
        } catch (IOException e) {
            throw new RuntimeException("Read error, name=" + name, e);
        }
        var costT = (System.nanoTime() - beginT) / 1000;

        readTimeTotalUs += costT;
        readCountTotal++;
        readBytesTotal += n;

        if (n < readLength) {
            log.error("Read error, n={}, read length={}, name={}", n, readLength, name);
            throw new RuntimeException("Read error, n=" + n + ", read length=" + readLength + ", name=" + name);
        }

        buffer.rewind();
        byte[] bytesRead;
        if (reuseScratch && isOnlyOneSegment && !isLRUOn && readLength == segmentLength) {
            if (oneSegmentReadScratch == null) {
                oneSegmentReadScratch = new byte[segmentLength];
            }
            bytesRead = oneSegmentReadScratch;
        } else {
            bytesRead = new byte[readLength];
        }
        buffer.get(bytesRead);

        if (isOnlyOneSegment && isRefreshLRUCache && isLRUOn) {
            oneSegmentBytesByIndexLRU.put(segmentIndex, bytesRead);
        }
        return bytesRead;
    }

    private int writeByBuffer(int segmentIndex, @NotNull ByteBuffer buffer, @NotNull WriteBufferPrepare prepare, boolean isRefreshLRUCache) {
        checkSegmentIndex(segmentIndex);

        int capacity = buffer.capacity();
        var segmentCount = capacity / segmentLength;
        var isOnlyOneSegment = segmentCount == 1;
        var isWriteBatch = segmentCount == BATCH_ONCE_SEGMENT_COUNT_WRITE;

        long offset = (long) segmentIndex * segmentLength;

        buffer.clear();

        prepare.prepare(buffer);
        if (buffer.position() < capacity) {
            var bytes0 = new byte[capacity - buffer.position()];
            buffer.put(bytes0);
        }
        buffer.rewind();

        var beginT = System.nanoTime();
        int n;
        try {
            n = raf.getChannel().write(buffer, offset);
        } catch (IOException e) {
            throw new RuntimeException("Write error, name=" + name, e);
        }
        var costT = (System.nanoTime() - beginT) / 1000;

        writeTimeTotalUs += costT;
        writeCountTotal++;
        writeBytesTotal += n;

        if (n != capacity) {
            log.error("Write error, n={}, buffer capacity={}, name={}", n, capacity, name);
            throw new RuntimeException("Write error, n=" + n + ", buffer capacity=" + capacity + ", name=" + name);
        }

        if (offset + capacity > writeIndex) {
            writeIndex = offset + capacity;
        }

        if (isLRUOn) {
            if (isRefreshLRUCache && (isOnlyOneSegment || isWriteBatch)) {
                for (int i = 0; i < segmentCount; i++) {
                    var bytes = new byte[segmentLength];
                    buffer.position(i * segmentLength);
                    buffer.get(bytes);

                    // chunk data is already compressed
                    oneSegmentBytesByIndexLRU.put(segmentIndex + i, bytes);
                }
            } else {
                for (int i = 0; i < segmentCount; i++) {
                    oneSegmentBytesByIndexLRU.remove(segmentIndex + i);
                }
            }
        }

        return n;
    }

    /**
     * Reads a single segment from this file descriptor.
     *
     * @param segmentIndex      the relative segment index within this fd
     * @param isRefreshLRUCache whether the LRU cache should be refreshed
     * @return the read bytes, or null if beyond writeIndex
     */
    public byte[] readOneSegment(int segmentIndex, boolean isRefreshLRUCache) {
        return readByBuffer(segmentIndex, oneSegmentBuffer, isRefreshLRUCache);
    }

    /**
     * Reads one segment, reusing a per-fd scratch array when chunk LRU is disabled and the caller
     * consumes/copies the bytes synchronously before the next read on this fd.
     *
     * @param segmentIndex the segment index within this fd
     * @return the segment bytes (may be a reused scratch buffer when LRU is off), or null past EOF
     */
    public byte[] readOneSegmentForRead(int segmentIndex) {
        return readByBuffer(segmentIndex, oneSegmentBuffer, true, oneSegmentBuffer.capacity(), true);
    }

    /**
     * Reads a contiguous batch of segments for merge compaction.
     *
     * @param beginSegmentIndex the starting segment index
     * @param segmentCount      the number of segments to read
     * @return the read bytes, or null if beyond writeIndex
     */
    public byte[] readSegmentsForMerge(int beginSegmentIndex, int segmentCount) {
        return readByBuffer(beginSegmentIndex, readForMergeBatchBuffer, false, segmentCount * segmentLength);
    }

    /**
     * Reads a batch of segments for replication.
     *
     * @param beginSegmentIndex the starting segment index
     * @return the read bytes, or null if beyond writeIndex
     */
    public byte[] readBatchForRepl(int beginSegmentIndex) {
        return readByBuffer(beginSegmentIndex, forReplBuffer, false);
    }

    /**
     * Writes a single segment to this file descriptor.
     *
     * @param segmentIndex      the relative segment index within this fd
     * @param bytes             the segment bytes to write
     * @param isRefreshLRUCache whether the LRU cache should be refreshed
     * @return the number of bytes written
     */
    public int writeOneSegment(int segmentIndex, byte[] bytes, boolean isRefreshLRUCache) {
        if (bytes.length > segmentLength) {
            throw new IllegalArgumentException("Write bytes length must be less than segment length");
        }

        return writeByBuffer(segmentIndex, oneSegmentBuffer, (buffer) -> buffer.put(bytes), isRefreshLRUCache);
    }

    /**
     * Writes a full batch of segments to this file descriptor.
     *
     * @param beginSegmentIndex the starting segment index
     * @param bytes             the batch bytes to write
     * @param isRefreshLRUCache whether the LRU cache should be refreshed
     * @return the number of bytes written
     */
    public int writeSegmentsBatch(int beginSegmentIndex, byte[] bytes, boolean isRefreshLRUCache) {
        var segmentCount = bytes.length / segmentLength;
        if (segmentCount != BATCH_ONCE_SEGMENT_COUNT_WRITE) {
            throw new IllegalArgumentException("Batch write bytes length not match once batch write segment count");
        }

        return writeByBuffer(beginSegmentIndex, writeSegmentBatchBuffer, (buffer) -> buffer.put(bytes), isRefreshLRUCache);
    }

    /**
     * Truncates the backing file to zero length and clears the in-memory LRU cache.
     */
    public void truncate() {
        if (raf != null) {
            try {
                raf.setLength(0);
                log.info("Truncate raf, name={}", name);
            } catch (IOException e) {
                throw new RuntimeException("Truncate error, name=" + name, e);
            }
        }
        writeIndex = 0;

        if (isLRUOn) {
            oneSegmentBytesByIndexLRU.clear();
            log.info("LRU cache clear, name={}", name);
        }
    }
}
