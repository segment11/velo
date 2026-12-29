package io.velo.repl.v2;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.zip.CRC32;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.ConfForSlot;
import io.velo.NeedCleanUp;
import io.velo.Utils;

/**
 * Sequential append-only binary log for Velo Replication v2.
 *
 * <p>Stores self-framed {@link SeqBinlogRecord}s in zero-padded sequential log files named
 * {@code binlog-<20-digit startLsn>.log} under {@code <slotDir>/binlog/}, alongside a 16-byte
 * {@code binlog.meta} file ({@code [8B "VBINLOG2"][8B big-endian replId]}).
 *
 * <p>Uses one dedicated active writer {@link FileChannel} for the current log file and a separate
 * bounded LRU cache of read-only {@link FileChannel}s strictly for sealed files, ensuring cache
 * eviction never closes or disturbs the active writer channel.
 */
public class SeqBinlog implements NeedCleanUp {
    /** Subdirectory name inside the slot directory holding binlog files and metadata. */
    public static final String DIR_NAME = "binlog";

    /** Metadata filename storing the format magic header and replication stream ID. */
    public static final String META_FILE_NAME = "binlog.meta";

    /** Maximum number of read-only {@link FileChannel}s cached for sealed binlog files. */
    public static final int READ_CHANNEL_CACHE_MAX = 16;

    private static final byte[] META_MAGIC = "VBINLOG2".getBytes(StandardCharsets.US_ASCII);
    private static final int META_LENGTH_V2 = META_MAGIC.length + Long.BYTES;
    private static final int META_LENGTH_V2_EXT = META_MAGIC.length + 3 * Long.BYTES;
    private static final String FILE_PREFIX = "binlog-";
    private static final String FILE_SUFFIX = ".log";
    private static final int FILE_LSN_DIGITS = 20;
    private static final int EXPECTED_FILE_NAME_LENGTH =
            FILE_PREFIX.length() + FILE_LSN_DIGITS + FILE_SUFFIX.length();
    private static final int RECOVERY_BUFFER_SIZE = 64 * 1024;

    private static final Logger log = LoggerFactory.getLogger(SeqBinlog.class);

    /**
     * Callback notified when new binlog records become available or when a parked fetch waiter is cancelled.
     */
    public interface FetchWaiter {
        /**
         * Invoked after one or more new records have been appended to the binlog.
         */
        void onDataAvailable();

        /**
         * Invoked when this waiter is explicitly cancelled, replaced, or invalidated by rebase or cleanup.
         */
        void onCancelled();
    }

    /**
     * Result of reading a contiguous batch of framed records from {@link SeqBinlog}.
     *
     * @param bytes   concatenated complete encoded {@link SeqBinlogRecord} frames (empty when caught up or expired)
     * @param nextLsn LSN immediately following the last returned record, or {@code fromLsn} when empty/expired
     * @param expired {@code true} if {@code fromLsn} is older than {@link #earliestLsn()} and no longer retained
     */
    public record ReadResult(byte[] bytes, long nextLsn, boolean expired) {
    }

    private final short slot;
    private final File binlogDir;
    private final long maxFileLength;
    private final int maxKeepFiles;
    private volatile long replId;
    private volatile long replId2 = 0L;
    private volatile long secondReplOffset = -1L;

    private record MetaData(long replId, long replId2, long secondReplOffset) {
    }

    private final TreeMap<Long, File> filesByStartLsn = new TreeMap<>();
    private final LinkedHashMap<Long, FetchWaiter> parkedWaiters = new LinkedHashMap<>();

    /**
     * LRU cache of read-only channels for sealed files only.
     * The active writer channel is never inserted into this map.
     */
    private final LinkedHashMap<Long, FileChannel> readChannelCache =
            new LinkedHashMap<>((int) Math.ceil(READ_CHANNEL_CACHE_MAX / 0.75f) + 1, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<Long, FileChannel> eldest) {
                    if (size() > READ_CHANNEL_CACHE_MAX) {
                        closeQuietly(eldest.getValue());
                        return true;
                    }
                    return false;
                }
            };

    private FileChannel activeChannel;
    private volatile long activeStartLsn;
    private long activeSize;
    private volatile long headLsn;
    private volatile long earliestLsn;
    private volatile int fileCount;
    private volatile boolean closed;
    private volatile boolean rebasing;

    /**
     * Opens or initializes a sequential binlog using default limits from {@link ConfForSlot#global}.
     *
     * @param slot    slot index owning this binlog
     * @param slotDir slot persistence directory (binlog files are stored in {@code <slotDir>/binlog/})
     * @throws IOException if the binlog directory or files cannot be created, read, or validated
     */
    public SeqBinlog(short slot, File slotDir) throws IOException {
        this(slot, slotDir,
                ConfForSlot.global.confRepl.binlogOneFileMaxLength,
                ConfForSlot.global.confRepl.binlogFileKeepMaxCount,
                0L);
    }

    /**
     * Opens an existing sequential binlog directory or initializes a fresh one.
     *
     * @param slot          slot index owning this binlog
     * @param slotDir       slot persistence directory (binlog files are stored in {@code <slotDir>/binlog/})
     * @param maxFileLength maximum byte size per binlog file before rotating to a new file (must be &gt; 0)
     * @param maxKeepFiles  maximum number of binlog files to retain including the active file (must be &gt;= 1)
     * @param initialReplId replication ID to persist on fresh initialization; if {@code 0}, a random non-zero ID is generated
     * @throws IOException              if directory creation, metadata validation, or file channel open fails
     * @throws IllegalArgumentException if {@code slotDir} is null, {@code maxFileLength <= 0}, or {@code maxKeepFiles < 1}
     */
    public SeqBinlog(short slot, File slotDir, long maxFileLength, int maxKeepFiles, long initialReplId)
            throws IOException {
        if (slotDir == null) {
            throw new IllegalArgumentException("slotDir must not be null");
        }
        if (maxFileLength <= 0) {
            throw new IllegalArgumentException("maxFileLength must be > 0, given: " + maxFileLength);
        }
        if (maxKeepFiles < 1) {
            throw new IllegalArgumentException("maxKeepFiles must be >= 1, given: " + maxKeepFiles);
        }

        this.slot = slot;
        this.binlogDir = new File(slotDir, DIR_NAME);
        this.maxFileLength = maxFileLength;
        this.maxKeepFiles = maxKeepFiles;

        Files.createDirectories(binlogDir.toPath());

        var metaFile = new File(binlogDir, META_FILE_NAME);
        if (metaFile.exists()) {
            var meta = readMeta(metaFile);
            this.replId = meta.replId();
            this.replId2 = meta.replId2();
            this.secondReplOffset = meta.secondReplOffset();
        } else {
            this.replId = initialReplId != 0L ? initialReplId : generateReplId();
            this.replId2 = 0L;
            this.secondReplOffset = -1L;
            writeMeta(this.replId, this.replId2, this.secondReplOffset);
        }

        discoverExistingFiles();

        File activeFile;
        if (filesByStartLsn.isEmpty()) {
            activeStartLsn = 0L;
            activeFile = binlogFileForStartLsn(0L);
            filesByStartLsn.put(0L, activeFile);
        } else {
            var lastEntry = filesByStartLsn.lastEntry();
            activeStartLsn = lastEntry.getKey();
            activeFile = lastEntry.getValue();
        }

        var opened = FileChannel.open(activeFile.toPath(),
                StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.CREATE);
        try {
            activeSize = recoverActiveFile(opened, activeFile);
            activeChannel = opened;
            headLsn = activeStartLsn + activeSize;
            publishFileMetrics();
        } catch (Throwable t) {
            closeQuietly(opened);
            throw t;
        }
    }

    /**
     * Appends one record to the binlog, rotating, enforcing file retention, and waking parked waiters as needed.
     *
     * @param record record to encode and append
     * @return the new {@link #headLsn()} immediately after this record
     * @throws IOException              if writing or rotating binlog files fails
     * @throws IllegalArgumentException if {@code record} is null
     * @throws IllegalStateException    if this binlog has been cleaned up
     */
    public long append(SeqBinlogRecord record) throws IOException {
        return appendInternal(record, true);
    }

    private long appendInternal(SeqBinlogRecord record, boolean wakeWaiters) throws IOException {
        if (record == null) {
            throw new IllegalArgumentException("Record must not be null");
        }
        ensureOpen();

        byte[] framed = record.encode();
        if (activeSize > 0 && activeSize + framed.length > maxFileLength) {
            rotateActiveFile();
        }

        try {
            writeFullyAt(activeChannel, ByteBuffer.wrap(framed), activeSize);
        } catch (IOException e) {
            try {
                activeChannel.truncate(activeSize);
            } catch (IOException truncateEx) {
                e.addSuppressed(truncateEx);
            }
            throw e;
        }
        activeSize += framed.length;
        headLsn += framed.length;
        long newHead = headLsn;
        if (wakeWaiters) {
            wakeAllWaiters();
        }
        return newHead;
    }

    /**
     * Handles a {@code FLUSHDB} / slot-flush event by pruning older sealed files and appending a
     * {@link SeqBinlogRecord.Type#FLUSH} marker while keeping {@link #headLsn()} strictly monotonic.
     *
     * @return the new {@link #headLsn()} immediately after the appended {@code FLUSH} record
     * @throws IOException           if appending the {@code FLUSH} record or rotating fails
     * @throws IllegalStateException if this binlog has been cleaned up
     */
    public long onFlushDb() throws IOException {
        ensureOpen();
        long newHead = appendInternal(new SeqBinlogRecord(SeqBinlogRecord.Type.FLUSH, new byte[0]), false);
        deleteSealedFilesBefore(activeStartLsn);
        wakeAllWaiters();
        return newHead;
    }

    /**
     * Rebases this binlog onto a new replication stream ID and resets the stream to LSN {@code 0}.
     *
     * <p>Cancels all parked {@link FetchWaiter}s, deletes all existing binlog files, clears PSYNC2
     * secondary history ({@code replId2 = 0}, {@code secondReplOffset = -1}), and persists the new
     * {@code replId} into {@code binlog.meta}.
     *
     * @param newReplId new replication stream ID; if {@code 0}, a random non-zero ID is generated
     * @throws IOException           if deleting old files, persisting metadata, or creating the fresh file fails
     * @throws IllegalStateException if this binlog has been cleaned up
     */
    public void rebase(long newReplId) throws IOException {
        resetTo(newReplId, 0L);
    }

    /**
     * Resets this binlog to a fresh stream starting at {@code startLsn} under {@code newReplId}.
     *
     * <p>Used when a replica finishes a full snapshot at {@code baseLsn} or realigns its rolling
     * replica backlog to a master's exact LSN. Cancels parked waiters, deletes existing files,
     * clears secondary PSYNC2 history, and creates {@code binlog-<startLsn>.log}.
     *
     * @param newReplId new replication stream ID; if {@code 0}, a random non-zero ID is generated
     * @param startLsn  starting byte offset (LSN) for the new stream (must be {@code >= 0})
     * @throws IOException              if deleting old files, persisting metadata, or opening the fresh file fails
     * @throws IllegalArgumentException if {@code startLsn < 0}
     * @throws IllegalStateException    if this binlog has been cleaned up
     */
    public void resetTo(long newReplId, long startLsn) throws IOException {
        if (startLsn < 0L) {
            throw new IllegalArgumentException("startLsn must be >= 0, given: " + startLsn);
        }
        ensureOpen();
        long effectiveReplId = newReplId != 0L ? newReplId : generateReplId();

        // Detach activeChannel before cancelling waiters so re-entrant parkWaiter/append calls fail fast.
        var oldActiveChannel = activeChannel;
        activeChannel = null;
        rebasing = true;
        try {
            cancelAllWaiters();
        } finally {
            rebasing = false;
            for (var ch : readChannelCache.values()) {
                closeQuietly(ch);
            }
            readChannelCache.clear();
            closeQuietly(oldActiveChannel);
        }
        if (closed) {
            throw new IllegalStateException("SeqBinlog is closed for slot " + slot);
        }

        var it = filesByStartLsn.values().iterator();
        while (it.hasNext()) {
            File file = it.next();
            Files.deleteIfExists(file.toPath());
            it.remove();
        }
        this.activeStartLsn = startLsn;
        this.activeSize = 0L;
        this.headLsn = startLsn;
        publishFileMetrics();

        writeMeta(effectiveReplId, 0L, -1L);
        this.replId = effectiveReplId;
        this.replId2 = 0L;
        this.secondReplOffset = -1L;

        var freshFile = binlogFileForStartLsn(startLsn);
        var freshChannel = FileChannel.open(freshFile.toPath(),
                StandardOpenOption.READ, StandardOpenOption.WRITE,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);

        this.activeChannel = freshChannel;
        this.filesByStartLsn.put(startLsn, freshFile);
        publishFileMetrics();
    }

    /**
     * Shifts this binlog onto a new primary replication ID while keeping all existing files and
     * {@link #headLsn()} continuous (PSYNC2 promotion).
     *
     * <p>Records the previous {@code replId} as {@link #replId2()} and the current {@link #headLsn()}
     * as {@link #secondReplOffset()} (when {@code effectiveReplId != replId}), persists {@code binlog.meta},
     * and cancels any parked waiters.
     *
     * @param newReplId new primary replication stream ID; if {@code 0}, a random non-zero ID is generated
     * @throws IOException           if persisting metadata fails
     * @throws IllegalStateException if this binlog has been cleaned up
     */
    public void shiftReplId(long newReplId) throws IOException {
        ensureOpen();
        long effectiveReplId = newReplId != 0L ? newReplId : generateReplId();

        rebasing = true;
        try {
            cancelAllWaiters();
        } finally {
            rebasing = false;
        }
        if (closed) {
            throw new IllegalStateException("SeqBinlog is closed for slot " + slot);
        }

        long nextReplId2 = this.replId2;
        long nextSecondReplOffset = this.secondReplOffset;
        if (this.replId != 0L && this.replId != effectiveReplId) {
            nextReplId2 = this.replId;
            nextSecondReplOffset = this.headLsn;
        }

        writeMeta(effectiveReplId, nextReplId2, nextSecondReplOffset);
        this.replId2 = nextReplId2;
        this.secondReplOffset = nextSecondReplOffset;
        this.replId = effectiveReplId;
    }

    /**
     * Parks a long-poll {@link FetchWaiter} for the given replication session until the next append,
     * cancellation, rebase, or cleanup.
     *
     * <p>If a waiter was already parked for {@code sessionId}, it is removed and cancelled before storing
     * the replacement waiter.
     *
     * @param sessionId unique replication session identifier
     * @param waiter    callback to notify when data arrives or the wait is cancelled
     * @throws IllegalArgumentException if {@code waiter} is null
     * @throws IllegalStateException    if this binlog has been cleaned up
     */
    public void parkWaiter(long sessionId, FetchWaiter waiter) {
        if (waiter == null) {
            throw new IllegalArgumentException("FetchWaiter must not be null");
        }
        ensureOpen();
        while (true) {
            var prior = parkedWaiters.remove(sessionId);
            if (prior == null) {
                break;
            }
            invokeOnCancelled(prior);
            ensureOpen();
        }
        parkedWaiters.put(sessionId, waiter);
    }

    /**
     * Cancels and removes the parked {@link FetchWaiter} for {@code sessionId}, if present.
     *
     * @param sessionId unique replication session identifier
     * @return {@code true} if a waiter was parked and cancelled, {@code false} otherwise
     */
    public boolean cancelWaiter(long sessionId) {
        var waiter = parkedWaiters.remove(sessionId);
        if (waiter == null) {
            return false;
        }
        invokeOnCancelled(waiter);
        return true;
    }

    /**
     * Returns the number of {@link FetchWaiter}s currently parked awaiting new data.
     *
     * @return parked waiter count
     */
    public int parkedWaiterCount() {
        return parkedWaiters.size();
    }

    /**
     * Reads complete framed records starting at {@code fromLsn}, spanning across sealed and active files as needed.
     *
     * <p>Never splits a record mid-frame. Stops before adding a subsequent record that would cause the
     * returned byte count to exceed {@code maxBytes}. If the very first record at {@code fromLsn} is itself
     * larger than {@code maxBytes}, that single complete record is still emitted so replication never stalls.
     *
     * @param fromLsn  starting byte offset (LSN) in the replication stream
     * @param maxBytes soft byte cap for the returned batch (must be &gt; 0)
     * @return a {@link ReadResult} containing complete framed record bytes, the next LSN, and expiration status
     * @throws IOException              if reading from binlog files fails
     * @throws IllegalArgumentException if {@code maxBytes <= 0}, {@code fromLsn < 0}, or {@code fromLsn > headLsn()}
     * @throws IllegalStateException    if this binlog has been cleaned up
     */
    public ReadResult readBatch(long fromLsn, int maxBytes) throws IOException {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be > 0, given: " + maxBytes);
        }
        if (fromLsn < 0) {
            throw new IllegalArgumentException("fromLsn must be >= 0, given: " + fromLsn);
        }
        ensureOpen();
        if (fromLsn > headLsn) {
            throw new IllegalArgumentException("fromLsn (" + fromLsn + ") exceeds headLsn (" + headLsn + ")");
        }
        if (fromLsn < earliestLsn()) {
            return new ReadResult(new byte[0], fromLsn, true);
        }
        if (fromLsn == headLsn) {
            return new ReadResult(new byte[0], fromLsn, false);
        }

        int initialCap = (int) Math.min(Math.min(maxBytes, headLsn - fromLsn), 64 * 1024);
        var out = new ByteArrayOutputStream(Math.max(initialCap, 64));
        var headerBytes = new byte[SeqBinlogRecord.HEADER_LENGTH];
        long cursorLsn = fromLsn;
        int recordCount = 0;

        while (cursorLsn < headLsn) {
            var entry = filesByStartLsn.floorEntry(cursorLsn);
            if (entry == null) {
                throw new IOException("No binlog file covers LSN " + cursorLsn + " for slot " + slot);
            }

            long fileStartLsn = entry.getKey();
            var ch = getReadChannel(fileStartLsn, entry.getValue());
            long fileSize = fileStartLsn == activeStartLsn ? activeSize : ch.size();
            long posInFile = cursorLsn - fileStartLsn;
            if (posInFile >= fileSize) {
                throw new IOException("Binlog file gap at LSN " + cursorLsn
                        + " (fileStartLsn=" + fileStartLsn + ", fileSize=" + fileSize + ")");
            }

            while (posInFile < fileSize && cursorLsn < headLsn) {
                if (fileSize - posInFile < SeqBinlogRecord.HEADER_LENGTH) {
                    throw new SeqBinlogRecord.CorruptRecordException(
                            "Truncated binlog record header at LSN " + cursorLsn);
                }

                readFullyAt(ch, ByteBuffer.wrap(headerBytes), posInFile);
                int payloadLen = readIntBigEndian(headerBytes, 0);
                if (payloadLen < 0 || payloadLen > SeqBinlogRecord.MAX_PAYLOAD_LENGTH) {
                    throw new SeqBinlogRecord.CorruptRecordException(
                            "Invalid binlog record payload length at LSN " + cursorLsn + ": " + payloadLen);
                }
                SeqBinlogRecord.Type.fromCode(headerBytes[4]);

                int frameLen = SeqBinlogRecord.encodedLength(payloadLen);
                if (posInFile + frameLen > fileSize) {
                    throw new SeqBinlogRecord.CorruptRecordException(
                            "Truncated binlog record body at LSN " + cursorLsn
                                    + ": need " + frameLen + ", available " + (fileSize - posInFile));
                }

                if (recordCount > 0 && (long) out.size() + frameLen > maxBytes) {
                    return new ReadResult(out.toByteArray(), cursorLsn, false);
                }

                var bodyAndCrc = new byte[payloadLen + SeqBinlogRecord.CRC_LENGTH];
                readFullyAt(ch, ByteBuffer.wrap(bodyAndCrc), posInFile + SeqBinlogRecord.HEADER_LENGTH);
                out.write(headerBytes, 0, SeqBinlogRecord.HEADER_LENGTH);
                out.write(bodyAndCrc, 0, bodyAndCrc.length);

                posInFile += frameLen;
                cursorLsn += frameLen;
                recordCount++;

                if (out.size() >= maxBytes) {
                    return new ReadResult(out.toByteArray(), cursorLsn, false);
                }
            }
        }

        return new ReadResult(out.toByteArray(), cursorLsn, false);
    }

    /**
     * Returns whether a {@link #rebase(long)} operation is currently in progress (for example, while
     * cancelling parked {@link FetchWaiter}s).
     *
     * @return {@code true} while rebasing, {@code false} otherwise
     */
    public boolean isRebasing() {
        return rebasing;
    }

    /**
     * Returns the persistent replication stream identifier stored in {@code binlog.meta}.
     *
     * @return the replication ID
     */
    public long replId() {
        return replId;
    }

    /**
     * Returns the previous replication stream identifier retained for PSYNC2 partial resync,
     * or {@code 0} if no prior stream history is recorded.
     *
     * @return the secondary replication ID
     */
    public long replId2() {
        return replId2;
    }

    /**
     * Returns the highest LSN inherited from {@link #replId2()} for PSYNC2 partial resync,
     * or {@code -1} if no prior stream history is recorded.
     *
     * @return the secondary replication offset cutoff
     */
    public long secondReplOffset() {
        return secondReplOffset;
    }

    /**
     * Returns the current end-of-log LSN (total byte offset of the next record to be appended).
     *
     * @return the head LSN
     */
    public long headLsn() {
        return headLsn;
    }

    /**
     * Returns the earliest LSN still retained on disk (start LSN of the oldest file).
     *
     * @return the earliest retained LSN
     */
    public long earliestLsn() {
        return earliestLsn;
    }

    /**
     * Returns the number of binlog files currently retained (sealed files plus the active file).
     *
     * @return the retained file count
     */
    public int fileCount() {
        return fileCount;
    }

    private void publishFileMetrics() {
        this.earliestLsn = filesByStartLsn.isEmpty() ? activeStartLsn : filesByStartLsn.firstKey();
        this.fileCount = filesByStartLsn.size();
    }

    /**
     * Returns the slot index associated with this binlog.
     *
     * @return the slot index
     */
    public short slot() {
        return slot;
    }

    /**
     * Returns the directory containing {@code binlog.meta} and {@code binlog-*.log} files.
     *
     * @return the binlog directory
     */
    public File binlogDir() {
        return binlogDir;
    }

    /**
     * Cancels all parked {@link FetchWaiter}s and closes all cached read-only channels and the active
     * writer channel idempotently.
     */
    @Override
    public void cleanUp() {
        closed = true;
        var chToClose = activeChannel;
        activeChannel = null;

        try {
            cancelAllWaiters();
        } finally {
            for (var ch : readChannelCache.values()) {
                closeQuietly(ch);
            }
            readChannelCache.clear();

            if (chToClose != null) {
                closeQuietly(chToClose);
            }
        }
    }

    private void ensureOpen() {
        if (closed || activeChannel == null || !activeChannel.isOpen()) {
            throw new IllegalStateException("SeqBinlog is closed for slot " + slot);
        }
    }

    private long recoverActiveFile(FileChannel ch, File activeFile) throws IOException {
        long fileSize = ch.size();
        if (fileSize == 0L) {
            return 0L;
        }

        long validPos = 0L;
        var headerBytes = new byte[SeqBinlogRecord.HEADER_LENGTH];
        var crcBytes = new byte[SeqBinlogRecord.CRC_LENGTH];
        var chunkBuf = new byte[RECOVERY_BUFFER_SIZE];
        var crc = new CRC32();
        String reason = null;

        ch.position(0L);
        var in = new BufferedInputStream(Channels.newInputStream(ch), RECOVERY_BUFFER_SIZE);

        while (validPos < fileSize) {
            long remaining = fileSize - validPos;
            if (remaining < SeqBinlogRecord.HEADER_LENGTH) {
                reason = "incomplete record header (" + remaining + " trailing bytes)";
                break;
            }

            readExact(in, headerBytes, SeqBinlogRecord.HEADER_LENGTH);
            int payloadLen = readIntBigEndian(headerBytes, 0);
            if (payloadLen < 0 || payloadLen > SeqBinlogRecord.MAX_PAYLOAD_LENGTH) {
                reason = "invalid payload length " + payloadLen;
                break;
            }
            try {
                SeqBinlogRecord.Type.fromCode(headerBytes[4]);
            } catch (SeqBinlogRecord.CorruptRecordException e) {
                reason = e.getMessage();
                break;
            }

            long frameLen = SeqBinlogRecord.encodedLength(payloadLen);
            if (remaining < frameLen) {
                reason = "incomplete record body (need " + frameLen + " bytes, available " + remaining + ")";
                break;
            }

            crc.reset();
            crc.update(headerBytes, 0, SeqBinlogRecord.HEADER_LENGTH);

            int payloadRemaining = payloadLen;
            while (payloadRemaining > 0) {
                int toRead = Math.min(payloadRemaining, chunkBuf.length);
                readExact(in, chunkBuf, toRead);
                crc.update(chunkBuf, 0, toRead);
                payloadRemaining -= toRead;
            }

            readExact(in, crcBytes, SeqBinlogRecord.CRC_LENGTH);
            int expectedCrc = readIntBigEndian(crcBytes, 0);
            int actualCrc = (int) crc.getValue();
            if (actualCrc != expectedCrc) {
                reason = "CRC32 mismatch (expected=" + Integer.toHexString(expectedCrc)
                        + ", actual=" + Integer.toHexString(actualCrc) + ")";
                break;
            }

            validPos += frameLen;
        }

        if (validPos < fileSize) {
            long discardedBytes = fileSize - validPos;
            log.warn("Truncating torn/corrupt active binlog tail for slot {}: "
                            + "file={}, originalSize={}, truncatedSize={}, discardedBytes={}, reason={}",
                    slot, activeFile.getName(), fileSize, validPos, discardedBytes, reason);
            ch.truncate(validPos);
        }

        return validPos;
    }

    private void wakeAllWaiters() {
        if (parkedWaiters.isEmpty()) {
            return;
        }
        long snapshotReplId = replId;
        var snapshot = new ArrayList<>(parkedWaiters.values());
        parkedWaiters.clear();
        for (var waiter : snapshot) {
            if (closed || replId != snapshotReplId) {
                invokeOnCancelled(waiter);
                continue;
            }
            try {
                waiter.onDataAvailable();
            } catch (RuntimeException e) {
                log.warn("FetchWaiter.onDataAvailable failed for slot {}", slot, e);
            }
        }
    }

    private void cancelAllWaiters() {
        while (!parkedWaiters.isEmpty()) {
            var snapshot = new ArrayList<>(parkedWaiters.values());
            parkedWaiters.clear();
            for (var waiter : snapshot) {
                invokeOnCancelled(waiter);
            }
        }
    }

    private void invokeOnCancelled(FetchWaiter waiter) {
        try {
            waiter.onCancelled();
        } catch (RuntimeException e) {
            log.warn("FetchWaiter.onCancelled failed for slot {}", slot, e);
        }
    }

    private void deleteSealedFilesBefore(long cutoffStartLsn) {
        var older = filesByStartLsn.headMap(cutoffStartLsn, false);
        if (older.isEmpty()) {
            return;
        }
        var it = older.entrySet().iterator();
        while (it.hasNext()) {
            var entry = it.next();
            long startLsn = entry.getKey();
            File file = entry.getValue();
            it.remove();
            var cached = readChannelCache.remove(startLsn);
            if (cached != null) {
                closeQuietly(cached);
            }
            deleteFileQuietly(file);
        }
        publishFileMetrics();
    }

    private void rotateActiveFile() throws IOException {
        long newStartLsn = headLsn;
        var newFile = binlogFileForStartLsn(newStartLsn);
        var newChannel = FileChannel.open(newFile.toPath(),
                StandardOpenOption.READ, StandardOpenOption.WRITE,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);

        var oldChannel = activeChannel;
        activeChannel = newChannel;
        activeStartLsn = newStartLsn;
        activeSize = 0L;
        filesByStartLsn.put(newStartLsn, newFile);

        closeQuietly(oldChannel);
        enforceRetention();
        publishFileMetrics();
    }

    private void enforceRetention() {
        while (filesByStartLsn.size() > maxKeepFiles) {
            Long oldestStartLsn = filesByStartLsn.firstKey();
            if (oldestStartLsn == activeStartLsn) {
                break;
            }
            var oldestFile = filesByStartLsn.remove(oldestStartLsn);
            var cached = readChannelCache.remove(oldestStartLsn);
            if (cached != null) {
                closeQuietly(cached);
            }
            if (oldestFile != null) {
                deleteFileQuietly(oldestFile);
            }
        }
    }

    private void deleteFileQuietly(File file) {
        try {
            Files.deleteIfExists(file.toPath());
        } catch (IOException e) {
            log.warn("Failed to delete binlog file {} for slot {}", file.getName(), slot, e);
        }
    }

    private FileChannel getReadChannel(long fileStartLsn, File file) throws IOException {
        if (fileStartLsn == activeStartLsn) {
            return activeChannel;
        }
        var cached = readChannelCache.get(fileStartLsn);
        if (cached != null && cached.isOpen()) {
            return cached;
        }
        var opened = FileChannel.open(file.toPath(), StandardOpenOption.READ);
        readChannelCache.put(fileStartLsn, opened);
        return opened;
    }

    private void discoverExistingFiles() throws IOException {
        var listed = binlogDir.listFiles();
        if (listed == null) {
            throw new IOException("Failed to list binlog directory: " + binlogDir.getAbsolutePath());
        }
        for (var file : listed) {
            if (!file.isFile()) {
                continue;
            }
            long startLsn = parseStartLsn(file.getName());
            if (startLsn >= 0L) {
                filesByStartLsn.put(startLsn, file);
            }
        }
    }

    private File binlogFileForStartLsn(long startLsn) {
        return new File(binlogDir, String.format(Locale.ROOT, "binlog-%020d.log", startLsn));
    }

    private static long parseStartLsn(String fileName) {
        if (fileName.length() != EXPECTED_FILE_NAME_LENGTH
                || !fileName.startsWith(FILE_PREFIX)
                || !fileName.endsWith(FILE_SUFFIX)) {
            return -1L;
        }
        int start = FILE_PREFIX.length();
        int end = start + FILE_LSN_DIGITS;
        for (int i = start; i < end; i++) {
            char c = fileName.charAt(i);
            if (c < '0' || c > '9') {
                return -1L;
            }
        }
        try {
            return Long.parseLong(fileName, start, end, 10);
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    private static MetaData readMeta(File metaFile) throws IOException {
        byte[] bytes = Files.readAllBytes(metaFile.toPath());
        if (bytes.length != META_LENGTH_V2 && bytes.length != META_LENGTH_V2_EXT) {
            throw new IOException("Invalid binlog.meta length: expected " + META_LENGTH_V2
                    + " or " + META_LENGTH_V2_EXT + ", actual " + bytes.length);
        }
        if (!Arrays.equals(bytes, 0, META_MAGIC.length, META_MAGIC, 0, META_MAGIC.length)) {
            throw new IOException("Invalid binlog.meta magic header");
        }
        var buf = ByteBuffer.wrap(bytes, META_MAGIC.length, bytes.length - META_MAGIC.length);
        long id = buf.getLong();
        if (bytes.length == META_LENGTH_V2) {
            return new MetaData(id, 0L, -1L);
        }
        long id2 = buf.getLong();
        long secondOffset = buf.getLong();
        return new MetaData(id, id2, secondOffset);
    }

    private void writeMeta(long id, long id2, long secondOffset) throws IOException {
        var metaBytes = new byte[META_LENGTH_V2_EXT];
        System.arraycopy(META_MAGIC, 0, metaBytes, 0, META_MAGIC.length);
        var buf = ByteBuffer.wrap(metaBytes, META_MAGIC.length, 3 * Long.BYTES);
        buf.putLong(id);
        buf.putLong(id2);
        buf.putLong(secondOffset);

        Utils.writeAtomically(new File(binlogDir, META_FILE_NAME), metaBytes);
    }

    private static long generateReplId() {
        long id = 0L;
        while (id == 0L) {
            id = ThreadLocalRandom.current().nextLong();
        }
        return id;
    }

    private static void writeFullyAt(FileChannel ch, ByteBuffer buf, long startPos) throws IOException {
        long pos = startPos;
        while (buf.hasRemaining()) {
            int written = ch.write(buf, pos);
            if (written <= 0) {
                throw new IOException("Failed to write bytes to binlog channel at pos=" + pos);
            }
            pos += written;
        }
    }

    private static void readFullyAt(FileChannel ch, ByteBuffer buf, long startPos) throws IOException {
        long pos = startPos;
        while (buf.hasRemaining()) {
            int read = ch.read(buf, pos);
            if (read < 0) {
                throw new IOException("Unexpected EOF reading binlog channel at pos=" + pos);
            }
            pos += read;
        }
    }

    private static void readExact(InputStream in, byte[] dst, int len) throws IOException {
        int read = in.readNBytes(dst, 0, len);
        if (read < len) {
            throw new IOException("Unexpected EOF reading binlog stream: expected " + len + ", read " + read);
        }
    }

    private static int readIntBigEndian(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xFF) << 24)
                | ((bytes[offset + 1] & 0xFF) << 16)
                | ((bytes[offset + 2] & 0xFF) << 8)
                | (bytes[offset + 3] & 0xFF);
    }

    private void closeQuietly(FileChannel ch) {
        try {
            ch.close();
        } catch (IOException e) {
            log.warn("Failed to close binlog channel for slot {}", slot, e);
        }
    }
}
