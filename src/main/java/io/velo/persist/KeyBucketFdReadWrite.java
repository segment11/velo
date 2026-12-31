package io.velo.persist;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdCompressCtx;
import com.github.luben.zstd.ZstdDecompressCtx;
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
 * Manages file read and write operations for key bucket files with off-heap I/O buffers and a Zstd-compressed LRU cache.
 */
public class KeyBucketFdReadWrite implements InMemoryEstimate, InSlotMetricCollector, NeedCleanUp {

    private static final Logger log = LoggerFactory.getLogger(KeyBucketFdReadWrite.class);

    private static final int ONE_BUCKET_LENGTH = KeyLoader.KEY_BUCKET_ONE_COST_SIZE;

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
    private long afterLRUReadDecompressTimeTotalUs;
    private long afterReadCompressTimeTotalUs;

    @VisibleForTesting
    long afterReadCompressCountTotal;
    @VisibleForTesting
    long afterReadCompressBytesTotalLength;
    @VisibleForTesting
    long afterReadCompressedBytesTotalLength;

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
    private ByteBuffer oneBucketBuffer;
    private long oneBucketAddress;

    private ByteBuffer forOneWalGroupBatchBuffer;
    private long forOneWalGroupBatchAddress;

    private int fdIndex;

    /**
     * LRUMap for caching Zstd-compressed key bucket bytes by bucket index when maxSize &lt; bucketsPerSlot.
     */
    @VisibleForTesting
    IntByteArrayLRUMap oneBucketBytesByIndexLRU;

    /**
     * Direct-mapped cache used when maxSize &gt;= bucketsPerSlot, eliminating hashing and LRU list maintenance.
     */
    private byte[][] fullBucketCache;
    private int fullBucketCacheSize;
    @VisibleForTesting
    boolean isFullBucketCache;

    @VisibleForTesting
    int lruSize() {
        return isFullBucketCache ? fullBucketCacheSize : (oneBucketBytesByIndexLRU == null ? 0 : oneBucketBytesByIndexLRU.size());
    }

    @VisibleForTesting
    boolean lruContainsKey(int bucketIndex) {
        if (isFullBucketCache) {
            return fullBucketCache[bucketIndex] != null;
        }
        return oneBucketBytesByIndexLRU != null && oneBucketBytesByIndexLRU.containsKey(bucketIndex);
    }

    private void putCachedBucket(int bucketIndex, byte[] compressedBytes) {
        if (isFullBucketCache) {
            if (fullBucketCache[bucketIndex] == null) {
                fullBucketCacheSize++;
            }
            fullBucketCache[bucketIndex] = compressedBytes;
        } else {
            oneBucketBytesByIndexLRU.put(bucketIndex, compressedBytes);
        }
    }

    /**
     * Creates a key-bucket file descriptor reader/writer for the given file.
     *
     * @param name the name of the file descriptor
     * @param file the file to be read from and written to
     * @throws IOException if there is an error during file operations
     */
    public KeyBucketFdReadWrite(String name, @NotNull File file) throws IOException {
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
     * @param fdIndex the split index of this fd in the key loader fd array
     */
    public void initByteBuffers(int fdIndex) {
        this.fdIndex = fdIndex;

        initLRU();

        long initMemoryN = 0;

        var pageManager = PageManager.getInstance();
        var m = MemoryIO.getInstance();

        var npagesOneBucket = ONE_BUCKET_LENGTH / LocalPersist.PAGE_SIZE;

        this.oneBucketAddress = pageManager.allocatePages(npagesOneBucket, LocalPersist.PROTECTION);
        this.oneBucketBuffer = m.newDirectByteBuffer(oneBucketAddress, ONE_BUCKET_LENGTH);
        initMemoryN += oneBucketBuffer.capacity();

        int npagesOneWalGroup = ConfForSlot.global.confWal.oneChargeBucketNumber;
        this.forOneWalGroupBatchAddress = pageManager.allocatePages(npagesOneWalGroup, LocalPersist.PROTECTION);
        this.forOneWalGroupBatchBuffer = m.newDirectByteBuffer(forOneWalGroupBatchAddress, npagesOneWalGroup * LocalPersist.PAGE_SIZE);
        initMemoryN += forOneWalGroupBatchBuffer.capacity();

        int initMemoryMB = (int) (initMemoryN / 1024 / 1024);
        log.info("Static memory init, type={}, MB={}, name={}", StaticMemoryPrepareBytesStats.Type.fd_read_write_buffer, initMemoryMB, name);
        StaticMemoryPrepareBytesStats.add(StaticMemoryPrepareBytesStats.Type.fd_read_write_buffer, initMemoryMB, false);
    }

    private void initLRU() {
        // per fd, if one key loader has too many fd files as split number is big, may OOM
        int maxSize = ConfForSlot.global.confBucket.lruPerFd.maxSize;
        // need to compare with metrics
        final var compressRatio = 0.25;
        var lruMemoryRequireMB = (double) ((long) maxSize * ONE_BUCKET_LENGTH) / 1024 / 1024 * compressRatio;
        log.info("Key bucket lru max size for one key bucket fd={}, one bucket length={}, compress ratio maybe={}, memory require={}MB, name={}",
                maxSize, ONE_BUCKET_LENGTH, compressRatio, lruMemoryRequireMB, name);
        log.info("LRU prepare, type={}, MB={}, fd={}, key buckets", LRUPrepareBytesStats.Type.fd_key_bucket, lruMemoryRequireMB, name);
        LRUPrepareBytesStats.add(LRUPrepareBytesStats.Type.fd_key_bucket, name, (int) lruMemoryRequireMB, false);

        if (maxSize > 0) {
            int bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot;
            if (maxSize >= bucketsPerSlot) {
                this.fullBucketCache = new byte[bucketsPerSlot][];
                this.fullBucketCacheSize = 0;
                this.isFullBucketCache = true;
            } else {
                this.oneBucketBytesByIndexLRU = new IntByteArrayLRUMap(maxSize);
                this.isFullBucketCache = false;
            }
            this.isLRUOn = true;
        }
    }

    @Override
    public Map<String, Double> collect() {
        final String prefix = "fd_k_" + fdIndex + "_";

        var map = new HashMap<String, Double>();
        map.put(prefix + "write_index", (double) writeIndex);

        if (afterReadCompressCountTotal > 0) {
            map.put(prefix + "after_read_compress_time_total_us", (double) afterReadCompressTimeTotalUs);
            map.put(prefix + "after_read_compress_count_total", (double) afterReadCompressCountTotal);
            double avgUs = (double) afterReadCompressTimeTotalUs / afterReadCompressCountTotal;
            map.put(prefix + "after_read_compress_time_avg_us", avgUs);

            double compressRatio = (double) afterReadCompressedBytesTotalLength / afterReadCompressBytesTotalLength;
            map.put(prefix + "after_read_compress_ratio", compressRatio);
        }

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

            map.put(prefix + "after_lru_read_decompress_time_total_us", (double) afterLRUReadDecompressTimeTotalUs);
            map.put(prefix + "after_lru_read_decompress_time_avg_us", (double) afterLRUReadDecompressTimeTotalUs / lruHitCounter);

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
        size += oneBucketBuffer.capacity();
        size += forOneWalGroupBatchBuffer.capacity();
        sb.append("Key bucket fd read write buffer, name: ").append(name).append(", size: ").append(size).append("\n");

        if (isLRUOn) {
            long size2;
            if (isFullBucketCache) {
                size2 = 64L + (long) fullBucketCache.length * 8L;
                for (byte[] v : fullBucketCache) {
                    if (v != null) {
                        size2 += 16L + v.length;
                    }
                }
            } else {
                size2 = oneBucketBytesByIndexLRU.estimateBytes();
            }
            sb.append("LRU cache: ").append(size2).append("\n");
            size += size2;
        }
        return size;
    }

    @Override
    public void cleanUp() {
        var npagesOneBucket = ONE_BUCKET_LENGTH / LocalPersist.PAGE_SIZE;

        var pageManager = PageManager.getInstance();
        if (oneBucketAddress != 0) {
            pageManager.freePages(oneBucketAddress, npagesOneBucket);
            log.info("Clean up key bucket fd read, name={}, one bucket address={}", name, oneBucketAddress);

            oneBucketAddress = 0;
            oneBucketBuffer = null;
        }

        if (forOneWalGroupBatchAddress != 0) {
            var npagesOneWalGroup = ConfForSlot.global.confWal.oneChargeBucketNumber;
            pageManager.freePages(forOneWalGroupBatchAddress, npagesOneWalGroup);
            log.info("Clean up key bucket fd read, name={}, for one wal group address={}", name, forOneWalGroupBatchAddress);

            forOneWalGroupBatchAddress = 0;
            forOneWalGroupBatchBuffer = null;
        }

        if (raf != null) {
            try {
                raf.close();
                log.info("Closed raf, name={}", name);
            } catch (IOException e) {
                log.error("Close raf error, name={}", name, e);
            }
        }

        if (zstdCompressCtx != null) {
            zstdCompressCtx.close();
            zstdCompressCtx = null;
            compressDstBuf = null;
        }
        if (zstdDecompressCtx != null) {
            zstdDecompressCtx.close();
            zstdDecompressCtx = null;
            decompressDstBuf = null;
        }
        readDstBuf = null;
    }

    private ZstdCompressCtx zstdCompressCtx;
    private ZstdDecompressCtx zstdDecompressCtx;
    private byte[] compressDstBuf;
    private byte[] decompressDstBuf;
    private byte[] readDstBuf;

    private byte[] compressBucket(byte[] src) {
        if (zstdCompressCtx == null) {
            zstdCompressCtx = new ZstdCompressCtx();
            zstdCompressCtx.setLevel(Zstd.defaultCompressionLevel());
            compressDstBuf = new byte[(int) Zstd.compressBound(ONE_BUCKET_LENGTH)];
        }
        int compressedSize = zstdCompressCtx.compressByteArray(
                compressDstBuf, 0, compressDstBuf.length, src, 0, src.length);
        if (Zstd.isError(compressedSize)) {
            throw new RuntimeException("Zstd compress key bucket error: " + Zstd.getErrorName(compressedSize));
        }
        return Arrays.copyOf(compressDstBuf, compressedSize);
    }

    private byte[] decompressBucket(byte[] src, boolean reuseBuffer) {
        if (zstdDecompressCtx == null) {
            zstdDecompressCtx = new ZstdDecompressCtx();
            decompressDstBuf = new byte[ONE_BUCKET_LENGTH];
        }
        var dst = reuseBuffer ? decompressDstBuf : new byte[ONE_BUCKET_LENGTH];
        int decompressedSize = zstdDecompressCtx.decompressByteArray(
                dst, 0, dst.length, src, 0, src.length);
        if (Zstd.isError(decompressedSize)) {
            throw new RuntimeException("Zstd decompress key bucket error: " + Zstd.getErrorName(decompressedSize));
        }
        return dst;
    }

    @Override
    public String toString() {
        return "KeyBucketFdReadWrite{" +
                "name='" + name + '\'' +
                ", writeIndex=" + writeIndex +
                ", isLRUOn=" + isLRUOn +
                ", oneBucketLength=" + ONE_BUCKET_LENGTH +
                '}';
    }

    private interface WriteBufferPrepare {
        void prepare(ByteBuffer buffer);
    }

    private void checkBucketIndex(int bucketIndex) {
        if (bucketIndex < 0 || bucketIndex >= ConfForSlot.global.confBucket.bucketsPerSlot) {
            throw new IllegalArgumentException("Bucket index=" + bucketIndex + " must be in [0, " + ConfForSlot.global.confBucket.bucketsPerSlot + ")");
        }
    }

    /**
     * Reads all key buckets from disk in WAL-group batches and populates the compressed LRU cache.
     *
     * @return the number of buckets processed
     */
    public int warmUp() {
        if (oneBucketBytesByIndexLRU == null && fullBucketCache == null) {
            this.fullBucketCache = new byte[ConfForSlot.global.confBucket.bucketsPerSlot][];
            this.fullBucketCacheSize = 0;
            this.isFullBucketCache = true;
        }

        var oneChargeBucketNumber = ConfForSlot.global.confWal.oneChargeBucketNumber;
        var walGroupNumber = Wal.calcWalGroupNumber();

        long readN = 0;
        long compressedN = 0;
        int n = 0;
        for (int i = 0; i < walGroupNumber; i++) {
            var beginBucketIndex = i * oneChargeBucketNumber;
            var sharedBytes = readKeyBucketsSharedBytesInOneWalGroup(beginBucketIndex);

            if (sharedBytes == null) {
                n += oneChargeBucketNumber;
                continue;
            }

            for (int j = 0; j < oneChargeBucketNumber; j++) {
                var bucketIndex = beginBucketIndex + j;
                var start = ONE_BUCKET_LENGTH * j;
                var end = start + ONE_BUCKET_LENGTH;

                if (start >= sharedBytes.length) {
                    n++;
                    continue;
                }

                var bytes = Arrays.copyOfRange(sharedBytes, start, end);
                var compressedBytes = compressBucket(bytes);
                readN += ONE_BUCKET_LENGTH;
                compressedN += compressedBytes.length;

                putCachedBucket(bucketIndex, compressedBytes);
                n++;

                if (n % (1024 * 10 * 4) == 0) {
                    log.info("Warm up key bucket fd, name={}, bucket index={}, n={}", name, bucketIndex, n);
                }
            }
        }
        log.warn("Warm up key bucket fd, name={}, read bytes={}, compressed bytes={}, compressed ratio={}", name,
                readN, compressedN, (double) compressedN / readN);

        return n;
    }

    private byte[] readByBuffer(int bucketIndex, @NotNull ByteBuffer buffer, boolean isRefreshLRUCache) {
        return readByBuffer(bucketIndex, buffer, isRefreshLRUCache, buffer.capacity(), false);
    }

    private byte[] readByBuffer(int bucketIndex, @NotNull ByteBuffer buffer, boolean isRefreshLRUCache, boolean reuseBuffer) {
        return readByBuffer(bucketIndex, buffer, isRefreshLRUCache, buffer.capacity(), reuseBuffer);
    }

    private byte[] readByBuffer(int bucketIndex, @NotNull ByteBuffer buffer, boolean isRefreshLRUCache, int length, boolean reuseBuffer) {
        checkBucketIndex(bucketIndex);
        if (length > buffer.capacity()) {
            throw new IllegalArgumentException("Read length must be less than buffer capacity=" + buffer.capacity() + ", read length=" + length + ", name=" + name);
        }

        var isOnlyOneBucket = length == ONE_BUCKET_LENGTH;
        int bucketCount;
        if (isOnlyOneBucket) {
            bucketCount = 1;

            if (isLRUOn) {
                var bytesCached = isFullBucketCache
                        ? fullBucketCache[bucketIndex]
                        : oneBucketBytesByIndexLRU.get(bucketIndex);
                if (bytesCached != null) {
                    lruHitCounter++;

                    var beginT = System.nanoTime();
                    var bytesDecompressedCached = decompressBucket(bytesCached, reuseBuffer);
                    var costT = (System.nanoTime() - beginT) / 1000;

                    afterLRUReadDecompressTimeTotalUs += costT;
                    return bytesDecompressedCached;
                } else {
                    lruMissCounter++;
                }
            }
        } else {
            bucketCount = length / ONE_BUCKET_LENGTH;
        }

        long offset = (long) bucketIndex * ONE_BUCKET_LENGTH;
        if (offset >= writeIndex) {
            return null;
        }

        int readLength = length;
        long lastBucketOffset = offset + ((long) bucketCount * ONE_BUCKET_LENGTH);
        if (writeIndex <= lastBucketOffset) {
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
        if (reuseBuffer && readLength == ONE_BUCKET_LENGTH) {
            if (readDstBuf == null) {
                readDstBuf = new byte[ONE_BUCKET_LENGTH];
            }
            bytesRead = readDstBuf;
        } else {
            bytesRead = new byte[readLength];
        }
        buffer.get(bytesRead);

        if (isOnlyOneBucket && isRefreshLRUCache && isLRUOn) {
            var beginT2 = System.nanoTime();
            var bytesCompressed = compressBucket(bytesRead);
            var costT2 = (System.nanoTime() - beginT2) / 1000;

            afterReadCompressTimeTotalUs += costT2;
            afterReadCompressCountTotal++;

            afterReadCompressBytesTotalLength += bytesRead.length;
            afterReadCompressedBytesTotalLength += bytesCompressed.length;

            putCachedBucket(bucketIndex, bytesCompressed);
        }
        return bytesRead;
    }

    private int writeByBuffer(int bucketIndex, @NotNull ByteBuffer buffer, @NotNull WriteBufferPrepare prepare) {
        checkBucketIndex(bucketIndex);

        int capacity = buffer.capacity();
        var bucketCount = capacity / ONE_BUCKET_LENGTH;

        long offset = (long) bucketIndex * ONE_BUCKET_LENGTH;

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
            if (isFullBucketCache) {
                for (int i = 0; i < bucketCount; i++) {
                    int idx = bucketIndex + i;
                    if (fullBucketCache[idx] != null) {
                        fullBucketCache[idx] = null;
                        fullBucketCacheSize--;
                    }
                }
            } else {
                for (int i = 0; i < bucketCount; i++) {
                    oneBucketBytesByIndexLRU.remove(bucketIndex + i);
                }
            }
        }

        return n;
    }

    /**
     * Reads a single key bucket from this file descriptor.
     *
     * @param bucketIndex       the bucket index
     * @param isRefreshLRUCache whether the LRU cache should be refreshed on a cache miss
     * @return the read bytes, or null if beyond writeIndex
     */
    public byte[] readOneBucket(int bucketIndex, boolean isRefreshLRUCache) {
        return readByBuffer(bucketIndex, oneBucketBuffer, isRefreshLRUCache);
    }

    /**
     * Reads a single key bucket into a reusable per-FD scratch buffer for read-only lookups.
     * Callers must not retain or mutate the returned array across subsequent calls.
     *
     * @param bucketIndex       the bucket index
     * @param isRefreshLRUCache whether the LRU cache should be refreshed on a cache miss
     * @return the read bytes (reusable buffer when full bucket), or null if beyond writeIndex
     */
    byte[] readOneBucketForReadOnly(int bucketIndex, boolean isRefreshLRUCache) {
        return readByBuffer(bucketIndex, oneBucketBuffer, isRefreshLRUCache, true);
    }

    /**
     * Reads the shared key-bucket bytes for one WAL group.
     *
     * @param beginBucketIndex the starting bucket index of the WAL group
     * @return the read shared bytes, or null if beyond writeIndex
     */
    public byte[] readKeyBucketsSharedBytesInOneWalGroup(int beginBucketIndex) {
        return readByBuffer(beginBucketIndex, forOneWalGroupBatchBuffer, false);
    }

    /**
     * Writes a single key bucket to this file descriptor.
     *
     * @param bucketIndex the bucket index
     * @param bytes       the key bucket bytes to write
     * @return the number of bytes written
     */
    public int writeOneBucket(int bucketIndex, byte[] bytes) {
        if (bytes.length > ONE_BUCKET_LENGTH) {
            throw new IllegalArgumentException("Write bytes length must be less than one bucket length");
        }

        return writeByBuffer(bucketIndex, oneBucketBuffer, (buffer) -> buffer.put(bytes));
    }

    /**
     * Writes the shared key-bucket bytes for one WAL group.
     *
     * @param bucketIndex the starting bucket index of the WAL group
     * @param sharedBytes the shared bytes for all buckets in one WAL group
     * @return the number of bytes written
     */
    public int writeSharedBytesForKeyBucketsInOneWalGroup(int bucketIndex, byte[] sharedBytes) {
        var keyBucketCount = sharedBytes.length / ONE_BUCKET_LENGTH;
        if (keyBucketCount != ConfForSlot.global.confWal.oneChargeBucketNumber) {
            throw new IllegalArgumentException("Batch write bytes length not match one charge bucket number in one wal group");
        }

        return writeByBuffer(bucketIndex, forOneWalGroupBatchBuffer, (buffer) -> buffer.put(sharedBytes));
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
            if (isFullBucketCache) {
                Arrays.fill(fullBucketCache, null);
                fullBucketCacheSize = 0;
            } else {
                oneBucketBytesByIndexLRU.clear();
            }
            log.info("LRU cache clear, name={}", name);
        }
    }
}
