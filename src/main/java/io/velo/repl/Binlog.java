package io.velo.repl;

import io.velo.ConfForSlot;
import io.velo.NeedCleanUp;
import io.velo.persist.DynConfig;
import io.velo.persist.InMemoryEstimate;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.ByteBuffer;
import java.util.*;

/**
 * Binlog for replication, slave pull mode, each one slot has one binlog.
 */
public class Binlog implements InMemoryEstimate, NeedCleanUp {

    private final short slot;
    private final DynConfig dynConfig;
    private final File binlogDir;
    private RandomAccessFile raf;

    /**
     * Old binlog files, key is file index
     */
    private final TreeMap<Integer, RandomAccessFile> prevRafByFileIndex = new TreeMap<>();

    // for cache, ignore when pure memory mode
    private final LinkedList<BytesWithFileIndexAndOffset> latestAppendForReadCacheSegmentBytesSet = new LinkedList<>();
    private final short forReadCacheSegmentMaxCount;

    private static final String BINLOG_DIR_NAME = "binlog";

    private long diskUsage = 0L;

    /**
     * Get disk usage for stats
     *
     * @return disk usage
     */
    public long getDiskUsage() {
        return diskUsage;
    }

    /** Cache entry for last written segment bytes. */
    @VisibleForTesting
    record BytesWithFileIndexAndOffset(byte[] bytes, int fileIndex,
                                       long offset) implements Comparable<BytesWithFileIndexAndOffset> {
        @Override
        public @NotNull String toString() {
            return "BytesWithFileIndexAndOffset{" +
                    "fileIndex=" + fileIndex +
                    ", offset=" + offset +
                    ", bytes.length=" + bytes.length +
                    '}';
        }

        @Override
        public int compareTo(@NotNull Binlog.BytesWithFileIndexAndOffset o) {
            if (fileIndex != o.fileIndex) {
                return Integer.compare(fileIndex, o.fileIndex);
            }
            return Long.compare(offset, o.offset);
        }
    }

    /**
     * @param fileIndex file index
     * @param offset    file offset
     */
    public record FileIndexAndOffset(int fileIndex, long offset) {
        @Override
        public @NotNull String toString() {
            return "FileIndexAndOffset{" +
                    "fileIndex=" + fileIndex +
                    ", offset=" + offset +
                    '}';
        }

        public long asReplOffset() {
            return (long) fileIndex * ConfForSlot.global.confRepl.binlogOneFileMaxLength + offset;
        }
    }

    private static final Logger log = LoggerFactory.getLogger(Binlog.class);

    /**
     * List binlog files
     *
     * @return binlog files, sorted by file index
     */
    private ArrayList<PersistFile> listFiles() {
        ArrayList<PersistFile> list = new ArrayList<>();
        var files = binlogDir.listFiles();
        if (files == null) {
            return list;
        }

        for (var file : files) {
            if (file.getName().startsWith(FILE_NAME_PREFIX)) {
                list.add(new PersistFile(file, fileIndex(file)));
            }
        }
        list.sort(Comparator.comparingInt(PersistFile::fileIndex));
        return list;
    }

    /**
     * @param slot      the slot index
     * @param slotDir   the slot directory
     * @param dynConfig dynamic configuration
     * @throws IOException if directory creation fails
     */
    public Binlog(short slot, @NotNull File slotDir, @NotNull DynConfig dynConfig) throws IOException {
        this.slot = slot;
        this.dynConfig = dynConfig;

        this.binlogDir = new File(slotDir, BINLOG_DIR_NAME);
        if (!binlogDir.exists()) {
            if (!binlogDir.mkdirs()) {
                throw new IOException("Repl create binlog dir error, slot=" + slot);
            }
        }

        PersistFile latestFile;
        var files = listFiles();
        if (!files.isEmpty()) {
            latestFile = files.getLast();
            this.currentFileIndex = latestFile.fileIndex();
            this.currentFileOffset = latestFile.length();

            for (var file : files) {
                this.diskUsage += file.length();
            }
        } else {
            // begin from 0
            File file = new File(binlogDir, fileName(currentFileIndex));
            FileUtils.touch(file);
            latestFile = new PersistFile(file, 0);
        }
        this.raf = new RandomAccessFile(latestFile.file(), "rw");

        this.forReadCacheSegmentMaxCount = ConfForSlot.global.confRepl.binlogForReadCacheSegmentMaxCount;
        int oneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength;
        this.tempAppendSegmentBytes = new byte[oneSegmentLength];
        this.tempAppendSegmentBuffer = ByteBuffer.wrap(tempAppendSegmentBytes);
        if (this.currentFileOffset > 0) {
            int mod = (int) (this.currentFileOffset % oneSegmentLength);
            if (mod > 0) {
                this.raf.seek(this.currentFileOffset - mod);
                this.raf.readFully(this.tempAppendSegmentBytes, 0, mod);
                this.tempAppendSegmentBuffer.position(mod);
            }
        }
    }

    /**
     * Estimate memory cost size
     *
     * @param sb string builder
     * @return memory cost size
     */
    @Override
    public long estimate(@NotNull StringBuilder sb) {
        long size = 0;
        size += tempAppendSegmentBytes.length;
        for (var one : latestAppendForReadCacheSegmentBytesSet) {
            size += one.bytes.length;
        }

        sb.append("Binlog buffer: ").append(size).append("\n");
        return size;
    }

    /**
     * Get current file index
     *
     * @return current file index
     */
    @TestOnly
    public int getCurrentFileIndex() {
        return currentFileIndex;
    }

    /**
     * Get current file offset
     *
     * @return current file offset
     */
    @TestOnly
    public long getCurrentFileOffset() {
        return currentFileOffset;
    }

    private int currentFileIndex = 0;

    private long currentFileOffset = 0;

    @Override
    public String toString() {
        return "Binlog{" +
                "slot=" + slot +
                ", binlogDir=" + binlogDir +
                ", currentFileIndex=" + currentFileIndex +
                ", currentFileOffset=" + currentFileOffset +
                ", latestAppendForReadCacheSegmentBytesSet.size=" + latestAppendForReadCacheSegmentBytesSet.size() +
                ", prevRafByFileIndex.size=" + prevRafByFileIndex.size() +
                '}';
    }

    /**
     * Get current file index and offset wrap
     *
     * @return one file index and offset object
     */
    public FileIndexAndOffset currentFileIndexAndOffset() {
        return new FileIndexAndOffset(currentFileIndex, currentFileOffset);
    }

    /**
     * Get current repl offset
     *
     * @return current repl offset, calculated by file index and offset
     */
    public long currentReplOffset() {
        var binlogOneFileMaxLength = ConfForSlot.global.confRepl.binlogOneFileMaxLength;
        return (long) currentFileIndex * binlogOneFileMaxLength + currentFileOffset;
    }

    /**
     * Get the earliest file index and offset, not 0 because old binlog files may be deleted
     *
     * @return the earliest file index and offset
     */
    public FileIndexAndOffset earliestFileIndexAndOffset() {
        // at least have one file, self created
        var files = listFiles();
        var file = files.getFirst();
        return new FileIndexAndOffset(file.fileIndex(), 0);
    }

    @TestOnly
    void resetCurrentFileOffset(long offset) {
        this.currentFileOffset = offset;
        this.clearByteBuffer();
    }

    /** Padding content for completing a segment. */
    @VisibleForTesting
    static class PaddingBinlogContent implements BinlogContent {
        private final byte[] paddingBytes;

        public PaddingBinlogContent(byte[] paddingBytes) {
            this.paddingBytes = paddingBytes;
        }

        @Override
        public Type type() {
            // need not decode
            return null;
        }

        @Override
        public int encodedLength() {
            return paddingBytes.length;
        }

        @Override
        public byte[] encodeWithType() {
            return paddingBytes;
        }

        @Override
        public void apply(short slot, ReplPair replPair) {
            // do nothing
        }
    }

    /**
     * Moves to the next segment.
     *
     * @throws IOException if an I/O error occurs
     */
    public void moveToNextSegment() throws IOException {
        moveToNextSegment(false);
    }

    /**
     * @param forceEvenIfMargin force move even if at segment boundary
     * @throws IOException if an I/O error occurs
     */
    public void moveToNextSegment(boolean forceEvenIfMargin) throws IOException {
        var oneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength;
        var mod = currentFileOffset % oneSegmentLength;
        if (mod != 0) {
            var paddingN = oneSegmentLength - mod;
            var paddingBytes = new byte[(int) paddingN];
            var paddingContent = new PaddingBinlogContent(paddingBytes);
            append(paddingContent);
        } else {
            if (!forceEvenIfMargin) {
                return;
            }

            currentFileOffset += oneSegmentLength;
            // padding
            raf.setLength(currentFileOffset);
            // setLength extended the current file by one reserved segment; keep diskUsage in sync
            diskUsage += oneSegmentLength;
            clearByteBuffer();

            var oneFileMaxLength = ConfForSlot.global.confRepl.binlogOneFileMaxLength;
            var isLastSegment = currentFileOffset == oneFileMaxLength;
            if (isLastSegment) {
                createAndUseNextFile();
            }
        }
        log.warn("Repl binlog move to next segment, file index={}, offset={}, slot={}",
                currentFileIndex, currentFileOffset, slot);
    }

    /**
     * @param resetFileIndex target file index
     * @param marginOffset   target file offset aligned to segment
     * @throws IOException if an I/O error occurs
     */
    public void reopenAtFileIndexAndMarginOffset(int resetFileIndex, long marginOffset) throws IOException {
        if (currentFileIndex == resetFileIndex) {
            // truncate to target offset
            raf.setLength(marginOffset);
            currentFileOffset = marginOffset;
            clearByteBuffer();

            // rebase is destructive above the chosen position: drop any stale history from a previous
            // master epoch so it can neither be read by downstream replicas nor re-selected on restart
            removeFilesAndReadCacheAbove(resetFileIndex, marginOffset);
            recomputeDiskUsage();

            log.warn("Repl binlog reopen at file index and margin offset, file index={}, offset={}, slot={}",
                    currentFileIndex, currentFileOffset, slot);
            return;
        }

        IOUtils.closeQuietly(raf);
        var rafRemoved = prevRafByFileIndex.remove(currentFileIndex);
        if (rafRemoved != null) {
            if (rafRemoved != raf) {
                IOUtils.closeQuietly(rafRemoved);
            }
        }

        // delete stale files/rafs above the rebase point (the old current file may be one of them) and
        // clear read-cache entries at or after the rebase point, before reopening the target file
        removeFilesAndReadCacheAbove(resetFileIndex, marginOffset);

        var prevRaf = prevRaf(resetFileIndex, true);
        // drop any stale tail in the target file so the reserved segment is not a mix of new and old bytes
        prevRaf.setLength(marginOffset);
        prevRaf.seek(marginOffset);

        currentFileIndex = resetFileIndex;
        currentFileOffset = marginOffset;
        clearByteBuffer();
        raf = prevRaf;

        recomputeDiskUsage();

        log.warn("Repl binlog reopen at file index and margin offset, file index={}, offset={}, slot={}",
                currentFileIndex, currentFileOffset, slot);
    }

    /**
     * Makes a binlog rebase destructive above {@code (resetFileIndex, marginOffset)}: deletes every file with
     * an index greater than {@code resetFileIndex} (closing any cached raf), and drops read-cache segments at
     * or after the rebase point so a downstream replica can never receive stale history from a previous epoch.
     *
     * @param resetFileIndex the rebase target file index
     * @param marginOffset   the rebase target offset within {@code resetFileIndex}, aligned to a segment
     */
    private void removeFilesAndReadCacheAbove(int resetFileIndex, long marginOffset) throws IOException {
        latestAppendForReadCacheSegmentBytesSet.removeIf(one ->
                one.fileIndex() > resetFileIndex
                        || (one.fileIndex() == resetFileIndex && one.offset() >= marginOffset));

        String failedToDeleteFile = null;
        for (var persistFile : listFiles()) {
            if (persistFile.fileIndex() <= resetFileIndex) {
                continue;
            }

            var rafRemoved = prevRafByFileIndex.remove(persistFile.fileIndex());
            if (rafRemoved != null) {
                IOUtils.closeQuietly(rafRemoved);
            }

            if (!persistFile.delete()) {
                log.error("Repl binlog rebase delete stale file error, file={}, slot={}", persistFile.getName(), slot);
                failedToDeleteFile = persistFile.getName();
            } else {
                log.warn("Repl binlog rebase delete stale file, file={}, slot={}", persistFile.getName(), slot);
            }
        }

        // A surviving stale higher file would be re-selected as current on restart (constructor picks
        // files.getLast()), reproducing bug 68-2. Fail the rebase loudly rather than promote into a state
        // that silently exposes prior-epoch history.
        if (failedToDeleteFile != null) {
            throw new IOException("Repl binlog rebase could not delete stale file=" + failedToDeleteFile + ", slot=" + slot);
        }
    }

    private void recomputeDiskUsage() {
        long total = 0;
        for (var persistFile : listFiles()) {
            total += persistFile.length();
        }
        diskUsage = total;
    }

    // binlog file name prefix
    static final String FILE_NAME_PREFIX = "binlog-";

    private static String fileName(int fileIndex) {
        return FILE_NAME_PREFIX + fileIndex;
    }

    private static int fileIndex(File file) {
        return Integer.parseInt(file.getName().substring(FILE_NAME_PREFIX.length()));
    }

    // for batch
    private final byte[] tempAppendSegmentBytes;
    private final ByteBuffer tempAppendSegmentBuffer;

    private void clearByteBuffer() {
        var position = tempAppendSegmentBuffer.position();
        if (position > 0) {
            tempAppendSegmentBuffer.clear();

            Arrays.fill(tempAppendSegmentBytes, 0, position, (byte) 0);
        }
    }

    private void addForReadCacheSegmentBytes(int fileIndex, long offset, byte[] givenBytes) {
        // copy one
        byte[] bytes;
        if (givenBytes != null) {
            bytes = givenBytes;
        } else {
            bytes = new byte[tempAppendSegmentBytes.length];
            System.arraycopy(tempAppendSegmentBytes, 0, bytes, 0, tempAppendSegmentBytes.length);
        }

        if (latestAppendForReadCacheSegmentBytesSet.size() >= forReadCacheSegmentMaxCount) {
            latestAppendForReadCacheSegmentBytesSet.removeFirst();
        }
        latestAppendForReadCacheSegmentBytesSet.add(new BytesWithFileIndexAndOffset(bytes, fileIndex, offset));
    }

    /**
     * Returns the maximum number of segments that fit in a single binlog file.
     *
     * @return the max segment count per file
     */
    public static int oneFileMaxSegmentCount() {
        return ConfForSlot.global.confRepl.binlogOneFileMaxLength / ConfForSlot.global.confRepl.binlogOneSegmentLength;
    }

    /**
     * Align to one segment
     *
     * @param fileOffset file offset
     * @return the margin offset
     */
    public static int marginFileOffset(long fileOffset) {
        var oneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength;
        return (int) (fileOffset - fileOffset % oneSegmentLength);
    }

    /**
     * Append binlog content
     *
     * @param content the binlog content
     * @throws IOException when io error
     */
    public void append(@NotNull BinlogContent content) throws IOException {
        if (!dynConfig.isBinlogOn()) {
            return;
        }

        var oneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength;
        var oneFileMaxLength = ConfForSlot.global.confRepl.binlogOneFileMaxLength;

        var encoded = content.encodeWithType();
        if (encoded.length >= oneSegmentLength) {
            throw new IllegalArgumentException("Repl append binlog content error, encoded length must be less than one segment length, slot=" +
                    slot + ", encoded length=" + encoded.length);
        }

        var mod = currentFileOffset % oneSegmentLength;
        if (mod == 0 && currentFileOffset != 0) {
            if (tempAppendSegmentBuffer.position() > 0) {
                addForReadCacheSegmentBytes(currentFileIndex, currentFileOffset - oneSegmentLength, null);
                clearByteBuffer();
            }
        } else {
            var currentSegmentLeft = oneSegmentLength - mod;
            var isCrossSegment = encoded.length > currentSegmentLeft;
            if (isCrossSegment) {
                // need padding
                var padding = new byte[(int) currentSegmentLeft];

                raf.seek(currentFileOffset);
                raf.write(padding);
                currentFileOffset += padding.length;

                diskUsage += padding.length;

                tempAppendSegmentBuffer.put(padding);
                addForReadCacheSegmentBytes(currentFileIndex, currentFileOffset - oneSegmentLength, null);
                clearByteBuffer();

                if (currentFileOffset == oneFileMaxLength) {
                    createAndUseNextFile();
                }
            }
        }

        raf.seek(currentFileOffset);
        raf.write(encoded);
        currentFileOffset += encoded.length;

        diskUsage += encoded.length;

        tempAppendSegmentBuffer.put(encoded);

        if (currentFileOffset == oneFileMaxLength) {
            addForReadCacheSegmentBytes(currentFileIndex, currentFileOffset - oneSegmentLength, null);
            clearByteBuffer();

            createAndUseNextFile();
        }
    }

    /**
     * Write binlog one segment bytes received from master, as slave, but also as master to another slave, need do binlog just same as master
     *
     * @param oneSegmentBytes one segment bytes
     * @param toFileIndex     to file index
     * @param toFileOffset    to file offset
     * @throws IOException when io error
     */
    public void writeFromMasterOneSegmentBytes(byte[] oneSegmentBytes, int toFileIndex, long toFileOffset) throws IOException {
        if (!dynConfig.isBinlogOn()) {
            return;
        }

        int binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength;
        if (oneSegmentBytes.length > binlogOneSegmentLength) {
            throw new IllegalArgumentException("Repl write binlog one segment bytes error, length must be less than " + binlogOneSegmentLength + ", slot=" + slot);
        }

        var oneFileMaxLength = ConfForSlot.global.confRepl.binlogOneFileMaxLength;

        if (currentFileIndex == toFileIndex) {
            raf.seek(toFileOffset);
            raf.write(oneSegmentBytes);

            diskUsage += oneSegmentBytes.length;

            // because when master reset, self will write binlog from wal
            // need margin so can use a new beginning segment
            currentFileOffset = toFileOffset + binlogOneSegmentLength;
            clearByteBuffer();

            var isLastSegment = currentFileOffset == oneFileMaxLength;
            if (isLastSegment) {
                createAndUseNextFile();
            }
        } else {
            var prevRaf = prevRaf(toFileIndex, true);

            prevRaf.seek(toFileOffset);
            prevRaf.write(oneSegmentBytes);

            diskUsage += oneSegmentBytes.length;

            if (currentFileIndex < toFileIndex) {
                IOUtils.closeQuietly(raf);
                var rafRemoved = prevRafByFileIndex.remove(currentFileIndex);
                if (rafRemoved != null) {
                    if (rafRemoved != raf) {
                        IOUtils.closeQuietly(rafRemoved);
                    }
                }

                // set current to latest, because when master reset, self will write binlog from wal
                // need margin so can use a new beginning segment
                currentFileIndex = toFileIndex;
                currentFileOffset = toFileOffset + binlogOneSegmentLength;
                clearByteBuffer();
                raf = prevRaf;

                var isLastSegment = currentFileOffset == oneFileMaxLength;
                if (isLastSegment) {
                    createAndUseNextFile();
                }
            }
        }

        addForReadCacheSegmentBytes(toFileIndex, toFileOffset, oneSegmentBytes);
    }

    private void createAndUseNextFile() throws IOException {
        raf.close();
        log.info("Repl close current binlog file as overflow, file={}, slot={}", fileName(currentFileIndex), slot);

        var prevRaf = prevRafByFileIndex.remove(currentFileIndex);
        if (prevRaf != null) {
            if (prevRaf != raf) {
                IOUtils.closeQuietly(prevRaf);
            }
        }

        currentFileIndex++;

        var nextFile = new File(binlogDir, fileName(currentFileIndex));
        FileUtils.touch(nextFile);
        log.info("Repl create new binlog file, file={}, slot={}", nextFile.getName(), slot);
        raf = new RandomAccessFile(nextFile, "rw");

        // reset offset beginning at 0
        currentFileOffset = 0;

        // check file keep max count
        var files = listFiles();
        if (files.size() > ConfForSlot.global.confRepl.binlogFileKeepMaxCount) {
            // already sorted
            var firstFile = files.getFirst();
            var rafRemoved = prevRafByFileIndex.remove(firstFile.fileIndex());
            if (rafRemoved != null) {
                rafRemoved.close();
                log.info("Repl close binlog old raf success, file index={}, slot={}", firstFile.fileIndex(), slot);
            }

            var fileLength = firstFile.length();
            if (!firstFile.delete()) {
                log.error("Repl delete binlog file error, file={}, slot={}", firstFile.getName(), slot);
            } else {
                log.info("Repl delete binlog file success, file={}, slot={}", firstFile.getName(), slot);
                diskUsage -= fileLength;
            }
        }
    }

    @VisibleForTesting
    RandomAccessFile prevRaf(int fileIndex) {
        return prevRaf(fileIndex, false);
    }

    private RandomAccessFile prevRaf(int fileIndex, boolean createIfNotExists) {
        if (fileIndex < 0) {
            throw new IllegalArgumentException("Repl read binlog prev raf, file index must be >= 0, slot=" + slot);
        }

        return prevRafByFileIndex.computeIfAbsent(fileIndex, k -> {
            var file = new File(binlogDir, FILE_NAME_PREFIX + fileIndex);
            if (!file.exists()) {
                if (!createIfNotExists) {
                    return null;
                } else {
                    try {
                        FileUtils.touch(file);
                    } catch (IOException e) {
                        throw new RuntimeException("Repl touch new binlog file error, file index=" + fileIndex + ", slot=" + slot, e);
                    }
                }
            }

            try {
                return new RandomAccessFile(file, "rw");
            } catch (FileNotFoundException e) {
                // never happen
                throw new RuntimeException(e);
            }
        });
    }

    private byte[] getLatestAppendForReadCacheSegmentBytes(int fileIndex, long offset) {
        var one = Collections.binarySearch(latestAppendForReadCacheSegmentBytesSet,
                new BytesWithFileIndexAndOffset(null, fileIndex, offset));
        return one >= 0 ? latestAppendForReadCacheSegmentBytesSet.get(one).bytes : null;
    }

    /**
     * The total time spent reading (in microseconds).
     */
    private long readTimeTotalUs;

    /**
     * The total count of read operations.
     */
    private long readCountTotal;

    /**
     * Get the average time spent reading (in microseconds).
     *
     * @return the average time spent reading (in microseconds)
     */
    public double getReadTimeAvgUs() {
        if (readCountTotal == 0) {
            return 0;
        }
        return (double) readTimeTotalUs / readCountTotal;
    }

    /**
     * Read one segment bytes from previous binlog file
     *
     * @param fileIndex the file index
     * @param offset    the file offset
     * @return one segment bytes
     * @throws IOException when read error
     */
    public byte[] readPrevRafOneSegment(int fileIndex, long offset) throws IOException {
        if (fileIndex < 0) {
            throw new IllegalArgumentException("Repl read binlog segment bytes, file index must be >= 0, slot=" + slot);
        }

        var oneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength;
        var modGiven = offset % oneSegmentLength;
        if (modGiven != 0) {
            throw new IllegalArgumentException("Repl read binlog segment bytes, offset must be multiple of one segment length, offset=" + offset + ", slot=" + slot);
        }

        // get from cache first, only consider current file or previous file
        if (currentFileIndex == fileIndex || currentFileIndex - 1 == fileIndex) {
            // check cache
            var segmentBytes = getLatestAppendForReadCacheSegmentBytes(fileIndex, offset);
            if (segmentBytes != null) {
                return segmentBytes;
            }
        }

        // need not close
        var prevRaf = prevRaf(fileIndex);
        if (prevRaf == null) {
            // keep max count = 10 or 100, if write too fast, may be lost some files
            // so slave will get error repl reply, then need re-fetch all exists data from master and re-catch up
            throw new IOException("Repl read binlog segment bytes, file not exist, file index=" + fileIndex + ", slot=" + slot);
        }

        var fileLength = prevRaf.length();
        if (fileLength == offset) {
            return null;
        }
        if (fileLength < offset) {
            throw new IllegalArgumentException("Repl read binlog segment bytes, offset is beyond file length, offset=" +
                    offset + ", file length=" + fileLength + ", slot=" + slot);
        }

        var bytes = new byte[oneSegmentLength];

        var beginT = System.nanoTime();
        prevRaf.seek(offset);
        var n = prevRaf.read(bytes);
        var costT = (System.nanoTime() - beginT) / 1000;

        // stats
        readTimeTotalUs += costT;
        readCountTotal++;

        if (n < 0) {
            throw new IOException("Repl read binlog segment bytes error, file index=" + fileIndex + ", offset=" + offset + ", slot=" + slot);
        }
        if (n < oneSegmentLength) {
            var readBytes = new byte[n];
            System.arraycopy(bytes, 0, readBytes, 0, n);
            return readBytes;
        }
        return bytes;
    }

    /**
     * @param oneSegmentBytes segment bytes
     * @param skipBytesN      bytes to skip
     * @return list of decoded content
     */
    public static ArrayList<BinlogContent> decode(byte[] oneSegmentBytes,
                                                  int skipBytesN) {
        var byteBuffer = ByteBuffer.wrap(oneSegmentBytes);
        byteBuffer.position(skipBytesN);

        var contents = new ArrayList<BinlogContent>();
        while (true) {
            if (byteBuffer.remaining() == 0) {
                break;
            }

            var code = byteBuffer.get();
            if (code == 0) {
                break;
            }

            var type = BinlogContent.Type.fromCode(code);
            var content = type.decodeFrom(byteBuffer);
            contents.add(content);
        }
        return contents;
    }

    /**
     * Decodes binlog contents from a single segment and applies them to the given repl pair.
     *
     * @param slot            the slot index
     * @param oneSegmentBytes the bytes of one binlog segment
     * @param skipBytesN      the number of bytes to skip at the beginning
     * @param replPair        the repl pair to apply contents to
     * @return the number of decoded and applied contents
     */
    public static int decodeAndApply(short slot,
                                     byte[] oneSegmentBytes,
                                     int skipBytesN,
                                     @NotNull ReplPair replPair) {
        var contents = decode(oneSegmentBytes, skipBytesN);
        for (var content : contents) {
            content.apply(slot, replPair);
        }
        return contents.size();
    }

    /**
     * @param binlogFile the binlog file
     * @return total content count
     * @throws IOException if read error
     */
    public static long analyseBinlogFile(@NotNull File binlogFile) throws IOException {
        var binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength;
        var oneSegmentBytes = new byte[binlogOneSegmentLength];
        var byteBuffer = ByteBuffer.wrap(oneSegmentBytes);

        Map<BinlogContent.Type, Long> countByType = new HashMap<>();
        Map<BinlogContent.Type, Long> encodedLengthByType = new HashMap<>();

        try (var is = new BufferedInputStream(new FileInputStream(binlogFile))) {
            while (true) {
                var n = is.readNBytes(oneSegmentBytes, 0, binlogOneSegmentLength);
                if (n == 0) {
                    break;
                }
                byteBuffer.position(0).limit(n);

                while (true) {
                    if (byteBuffer.remaining() == 0) {
                        break;
                    }

                    var code = byteBuffer.get();
                    if (code == 0) {
                        break;
                    }

                    var type = BinlogContent.Type.fromCode(code);
                    var content = type.decodeFrom(byteBuffer);

                    // add count
                    countByType.put(type, countByType.getOrDefault(type, 0L) + 1);
                    encodedLengthByType.put(type, encodedLengthByType.getOrDefault(type, 0L) + content.encodedLength());
                }

                if (n < binlogOneSegmentLength) {
                    break;
                }
            }
        }

        long totalCount = 0L;
        for (var entry : countByType.entrySet()) {
            var type = entry.getKey();
            System.out.println(type + ": count - " + entry.getValue() + ", encoded length - " + encodedLengthByType.get(type));
            totalCount += entry.getValue();
        }
        System.out.println("Total count - " + totalCount);
        return totalCount;
    }

    /**
     * Truncates all binlog data including the current file and all previous files.
     */
    @SlaveNeedReplay
    @SlaveReplay
    public void truncateAll() {
        try {
            raf.setLength(0);
            raf.seek(0);
        } catch (IOException e) {
            log.error("Repl clear binlog raf error, file index={}, slot={}", currentFileIndex, slot, e);
        }

        currentFileOffset = 0;
        clearByteBuffer();
        latestAppendForReadCacheSegmentBytesSet.clear();

        var it = prevRafByFileIndex.entrySet().iterator();
        while (it.hasNext()) {
            var entry = it.next();
            var prevRaf = entry.getValue();
            if (prevRaf != raf) {
                IOUtils.closeQuietly(prevRaf);
            }
            it.remove();
        }

        var files = listFiles();
        for (var file : files) {
            if (file.fileIndex() == currentFileIndex) {
                continue;
            }

            if (!file.delete()) {
                log.error("Repl delete binlog file error, file={}, slot={}", file.getName(), slot);
            } else {
                log.info("Repl delete binlog file success, file={}, slot={}", file.getName(), slot);
            }
        }
        recomputeDiskUsage();
    }

    @Override
    public void cleanUp() {
        try {
            raf.close();
            System.out.println("Repl close binlog current raf success, slot=" + slot);
        } catch (IOException e) {
            System.err.println("Repl close binlog current raf error, slot=" + slot);
        }

        for (var entry : prevRafByFileIndex.entrySet()) {
            var prevFileIndex = entry.getKey();
            var prevRaf = entry.getValue();
            try {
                prevRaf.close();
                System.out.println("Repl close binlog old raf success, slot=" + slot + ", file index=" + prevFileIndex);
            } catch (IOException e) {
                System.err.println("Repl close binlog old raf error, slot=" + slot + ", file index=" + prevFileIndex);
            }
        }
    }
}
