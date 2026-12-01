package io.velo.persist;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;

import org.apache.commons.io.FileUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.NeedCleanUp;

/**
 * Manages chunk segment index and upstream replication checkpoint {@code (upstreamReplId, upstreamAppliedLsn)}
 * metadata for a specific slot.
 */
public class MetaChunkSegmentIndex implements NeedCleanUp {
    private static final String META_CHUNK_SEGMENT_INDEX_FILE = "meta_chunk_segment_index.dat";

    private final short slot;

    // 4 bytes for chunk segment index int (offset 0)
    // 8 bytes for upstreamReplId long (offset 4)
    // 8 bytes for upstreamAppliedLsn long (offset 12)
    final int allCapacity = 4 + 8 + 8;
    private final byte[] inMemoryCachedBytes;
    private final ByteBuffer inMemoryCachedByteBuffer;
    private final RandomAccessFile raf;

    private static final Logger log = LoggerFactory.getLogger(MetaChunkSegmentIndex.class);

    /**
     * Opens or creates the chunk segment index metadata file for {@code slot}.
     *
     * @param slot    slot index
     * @param slotDir directory of the slot
     * @throws IOException if an I/O error occurs during file operations
     */
    public MetaChunkSegmentIndex(short slot, @NotNull File slotDir) throws IOException {
        this.slot = slot;
        this.inMemoryCachedBytes = new byte[allCapacity];

        boolean needRead = false;
        var file = new File(slotDir, META_CHUNK_SEGMENT_INDEX_FILE);
        if (!file.exists()) {
            FileUtils.touch(file);
            FileUtils.writeByteArrayToFile(file, this.inMemoryCachedBytes, true);
        } else {
            needRead = true;
        }
        this.raf = new RandomAccessFile(file, "rw");

        if (needRead) {
            raf.seek(0);
            int read = raf.read(inMemoryCachedBytes);
            if (read < allCapacity) {
                raf.seek(0);
                raf.write(inMemoryCachedBytes);
            }
            ByteBuffer tmpBuffer = ByteBuffer.wrap(inMemoryCachedBytes);
            log.warn("Read meta chunk segment index file success, file={}, slot={}, segment index={}, " +
                            "upstreamReplId={}, upstreamAppliedLsn={}",
                    file, slot, tmpBuffer.getInt(0), tmpBuffer.getLong(4), tmpBuffer.getLong(12));
        }

        this.inMemoryCachedByteBuffer = ByteBuffer.wrap(inMemoryCachedBytes);
    }

    /**
     * Persists the current chunk segment index.
     *
     * @param segmentIndex the chunk segment index to set
     */
    void set(int segmentIndex) {
        try {
            raf.seek(0);
            raf.writeInt(segmentIndex);
            inMemoryCachedByteBuffer.putInt(0, segmentIndex);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Persists the upstream replication checkpoint {@code (replId, appliedLsn)}.
     *
     * @param replId     upstream replication stream ID
     * @param appliedLsn last fully applied binlog LSN
     */
    public void setUpstreamCheckpoint(long replId, long appliedLsn) {
        setAll(get(), replId, appliedLsn);
    }

    /**
     * Clears the persisted upstream replication checkpoint back to {@code (0, 0)}.
     */
    public void clearUpstreamCheckpoint() {
        setUpstreamCheckpoint(0L, 0L);
        log.warn("Repl meta chunk segment index clear upstream checkpoint done, slot={}", slot);
    }

    /**
     * Persists all metadata fields atomically in a single write.
     *
     * @param segmentIndex       chunk segment index
     * @param upstreamReplId     upstream replication stream ID
     * @param upstreamAppliedLsn last fully applied binlog LSN
     */
    @VisibleForTesting
    void setAll(int segmentIndex, long upstreamReplId, long upstreamAppliedLsn) {
        var updatedBytes = new byte[allCapacity];
        ByteBuffer updatedBuffer = ByteBuffer.wrap(updatedBytes);
        updatedBuffer.putInt(segmentIndex);
        updatedBuffer.putLong(upstreamReplId);
        updatedBuffer.putLong(upstreamAppliedLsn);

        try {
            raf.seek(0);
            raf.write(updatedBytes);
            inMemoryCachedByteBuffer.position(0).put(updatedBytes);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Returns the persisted chunk segment index.
     *
     * @return the chunk segment index
     */
    int get() {
        return inMemoryCachedByteBuffer.getInt(0);
    }

    /**
     * Returns the persisted upstream replication stream ID, or {@code 0} if unset.
     *
     * @return upstream replication ID
     */
    public long getUpstreamReplId() {
        return inMemoryCachedByteBuffer.getLong(4);
    }

    /**
     * Returns the persisted upstream applied LSN, or {@code 0} if unset.
     *
     * @return upstream applied LSN
     */
    public long getUpstreamAppliedLsn() {
        return inMemoryCachedByteBuffer.getLong(12);
    }

    void clear() {
        setAll(0, 0L, 0L);
        System.out.println("Meta chunk segment index clear done, set 0 from the beginning. Clear upstream checkpoint.");
    }

    @Override
    public void cleanUp() {
        try {
            raf.close();
            System.out.println("Meta chunk segment index file closed");
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
