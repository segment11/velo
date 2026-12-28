package io.velo.repl.v2;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Objects;

import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.NeedCleanUp;
import io.velo.persist.BigStringFiles;

/**
 * Stages chunked big-string transfers into temporary {@code .tmp} files and atomically commits
 * each completed payload into {@link BigStringFiles}.
 *
 * <p>Owned by a single slot worker thread; not thread-safe for concurrent access.
 */
public class BigStringStaging implements NeedCleanUp {
    /** Default transfer chunk size in bytes (256 KiB). */
    public static final int DEFAULT_CHUNK_SIZE = 256 * 1024;

    /** File name suffix used for in-flight staged big-string files. */
    public static final String TMP_SUFFIX = BigStringFiles.TMP_SUFFIX;

    private static final Logger log = LoggerFactory.getLogger(BigStringStaging.class);

    private final BigStringFiles bigStringFiles;

    private long activeUuid;
    private int activeBucketIndex;
    private long activeKeyHash;
    private int activeTotalLength;
    private int writtenBytes;
    private File activeTmpFile;
    private FileChannel activeChannel;

    /**
     * Creates a new staging area backed by the given {@link BigStringFiles}.
     *
     * @param bigStringFiles the slot's big-string file store
     */
    public BigStringStaging(@NotNull BigStringFiles bigStringFiles) {
        this.bigStringFiles = Objects.requireNonNull(bigStringFiles, "bigStringFiles must not be null");
    }

    /**
     * Accepts a single ordered chunk of a big-string transfer.
     *
     * <p>When {@code offset == 0}, any previously abandoned in-flight staging file is closed and deleted
     * before opening a new temporary file. When the final chunk brings the written byte count to
     * {@code totalLength}, the temporary file is closed and atomically committed via
     * {@link BigStringFiles#commitStagedFile(long, int, long, File, int)}.
     *
     * @param uuid        the big-string UUID
     * @param bucketIndex the bucket index
     * @param keyHash     the owning key hash
     * @param totalLength the total payload length in bytes
     * @param offset      the byte offset of this chunk within the full payload
     * @param chunkBytes  the chunk payload bytes
     * @return {@code true} if the full payload has been received and committed; {@code false} if more chunks remain
     * @throws IOException if arguments are invalid, chunks arrive out of order/mismatched, or disk I/O fails
     */
    public boolean acceptChunk(long uuid, int bucketIndex, long keyHash,
                               int totalLength, int offset, @NotNull byte[] chunkBytes) throws IOException {
        if (chunkBytes == null || totalLength < 0 || offset < 0 || (long) offset + chunkBytes.length > totalLength) {
            abortActive();
            throw new IOException("Invalid big string chunk bounds: uuid=" + uuid
                    + ", bucketIndex=" + bucketIndex
                    + ", totalLength=" + totalLength
                    + ", offset=" + offset
                    + ", chunkLength=" + (chunkBytes == null ? -1 : chunkBytes.length));
        }

        if (offset == 0) {
            abortActive();
            var bucketDir = new File(bigStringFiles.getBigStringDir(), String.valueOf(bucketIndex));
            Files.createDirectories(bucketDir.toPath());
            var tmpFile = new File(bucketDir, uuid + "_" + keyHash + TMP_SUFFIX);
            var channel = FileChannel.open(tmpFile.toPath(),
                    StandardOpenOption.WRITE, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);

            this.activeUuid = uuid;
            this.activeBucketIndex = bucketIndex;
            this.activeKeyHash = keyHash;
            this.activeTotalLength = totalLength;
            this.writtenBytes = 0;
            this.activeTmpFile = tmpFile;
            this.activeChannel = channel;
        } else {
            if (activeChannel == null
                    || activeUuid != uuid
                    || activeBucketIndex != bucketIndex
                    || activeKeyHash != keyHash
                    || activeTotalLength != totalLength
                    || offset != writtenBytes) {
                abortActive();
                throw new IOException("Unexpected big string chunk: uuid=" + uuid
                        + ", bucketIndex=" + bucketIndex
                        + ", keyHash=" + keyHash
                        + ", totalLength=" + totalLength
                        + ", offset=" + offset);
            }
        }

        try {
            var buf = ByteBuffer.wrap(chunkBytes);
            while (buf.hasRemaining()) {
                activeChannel.write(buf);
            }
            writtenBytes += chunkBytes.length;
        } catch (IOException e) {
            abortActive();
            throw e;
        }

        if (writtenBytes == totalLength) {
            var channelToClose = activeChannel;
            var tmpFileToCommit = activeTmpFile;
            clearActiveState();
            try {
                channelToClose.close();
                bigStringFiles.commitStagedFile(uuid, bucketIndex, keyHash, tmpFileToCommit, totalLength);
            } catch (IOException e) {
                closeQuietly(channelToClose);
                deleteQuietly(tmpFileToCommit);
                throw e;
            }
            return true;
        }
        return false;
    }

    /**
     * Returns whether a big-string transfer is currently open and waiting for more chunks.
     *
     * @return {@code true} if an in-flight staging file is open
     */
    public boolean hasInFlight() {
        return activeChannel != null;
    }

    /**
     * Aborts any in-flight staging transfer and deletes all {@code .tmp} files under the
     * slot's big-string directory while preserving committed big-string files.
     */
    public void purgeAll() {
        abortActive();

        var root = bigStringFiles.getBigStringDir();
        if (root == null || !root.exists()) {
            return;
        }
        try {
            Files.walkFileTree(root.toPath(), new SimpleFileVisitor<Path>() {
                @Override
                public @NotNull FileVisitResult visitFile(@NotNull Path file, @NotNull BasicFileAttributes attrs) {
                    if (attrs.isRegularFile() && file.getFileName().toString().endsWith(TMP_SUFFIX)) {
                        try {
                            Files.deleteIfExists(file);
                        } catch (IOException e) {
                            log.warn("Failed to delete leftover big string tmp file: {}", file, e);
                        }
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public @NotNull FileVisitResult visitFileFailed(@NotNull Path file, @NotNull IOException exc) {
                    log.warn("Failed to access path during big string purgeAll: {}", file, exc);
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException e) {
            log.warn("Failed to walk big string dir during purgeAll: {}", root, e);
        }
    }

    @Override
    public void cleanUp() {
        purgeAll();
    }

    private void abortActive() {
        var channel = activeChannel;
        var tmpFile = activeTmpFile;
        clearActiveState();
        closeQuietly(channel);
        deleteQuietly(tmpFile);
    }

    private void clearActiveState() {
        activeUuid = 0L;
        activeBucketIndex = 0;
        activeKeyHash = 0L;
        activeTotalLength = 0;
        writtenBytes = 0;
        activeTmpFile = null;
        activeChannel = null;
    }

    private static void closeQuietly(FileChannel channel) {
        if (channel != null) {
            try {
                channel.close();
            } catch (IOException e) {
                log.warn("Failed to close staged big string channel", e);
            }
        }
    }

    private static void deleteQuietly(File file) {
        if (file != null) {
            try {
                Files.deleteIfExists(file.toPath());
            } catch (IOException e) {
                log.warn("Failed to delete staged big string tmp file: {}", file, e);
            }
        }
    }
}
