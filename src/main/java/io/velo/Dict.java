package io.velo;

import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdCompressCtx;
import com.github.luben.zstd.ZstdDecompressCtx;
import io.velo.persist.Wal;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.Date;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.atomic.LongAdder;

/**
 * Represents a dictionary used for compression and decompression with Zstd.
 * This class manages dictionary bytes, compression contexts, and provides methods for encoding and decoding dictionaries.
 */
public class Dict implements Serializable {

    /**
     * Sequence number for the self-Zstd dictionary.
     */
    public static final int SELF_ZSTD_DICT_SEQ = 1;

    /**
     * Singleton instance of the self-Zstd dictionary.
     */
    public static final Dict SELF_ZSTD_DICT = new Dict();

    /**
     * Logger for logging information and warnings.
     */
    private static final Logger log = LoggerFactory.getLogger(Dict.class);

    static {
        SELF_ZSTD_DICT.seq = SELF_ZSTD_DICT_SEQ;
    }

    /**
     * Sequence number of the dictionary.
     */
    private int seq;

    /**
     * Returns the sequence number of the dictionary.
     *
     * @return the sequence number
     */
    public int getSeq() {
        return seq;
    }

    /**
     * Sets the sequence number of the dictionary.
     *
     * @param seq the sequence number to set
     */
    public void setSeq(int seq) {
        this.seq = seq;
    }

    /**
     * Creation time of the dictionary.
     */
    private long createdTime;

    /**
     * Returns the creation time of the dictionary.
     *
     * @return the creation time
     */
    public long getCreatedTime() {
        return createdTime;
    }

    /**
     * Sets the creation time of the dictionary.
     *
     * @param createdTime the creation time to set
     */
    public void setCreatedTime(long createdTime) {
        this.createdTime = createdTime;
    }

    /**
     * Key prefix or suffix associated with this dictionary when stored in {@link DictMap}.
     */
    private String keyPrefixOrSuffix;

    /**
     * Returns the key prefix or suffix associated with this dictionary.
     *
     * @return the key prefix or suffix, or null if not associated
     */
    public String getKeyPrefixOrSuffix() {
        return keyPrefixOrSuffix;
    }

    /**
     * Sets the key prefix or suffix associated with this dictionary.
     *
     * @param keyPrefixOrSuffix the key prefix or suffix to associate
     */
    public void setKeyPrefixOrSuffix(String keyPrefixOrSuffix) {
        this.keyPrefixOrSuffix = keyPrefixOrSuffix;
    }

    /**
     * Dictionary bytes used for compression and decompression.
     */
    private byte[] dictBytes;

    /**
     * Returns the dictionary bytes.
     *
     * @return the dictionary bytes
     */
    public byte[] getDictBytes() {
        return dictBytes;
    }

    /**
     * Sets the dictionary bytes.
     *
     * @param dictBytes the dictionary bytes to set
     */
    public void setDictBytes(byte[] dictBytes) {
        this.dictBytes = dictBytes;
    }

    /**
     * Total count of compressed data.
     */
    final LongAdder compressedCountTotal = new LongAdder();

    /**
     * Total bytes of compressed data.
     */
    final LongAdder compressedBytesTotal = new LongAdder();

    /**
     * Total bytes of data before compression.
     */
    final LongAdder compressBytesTotal = new LongAdder();

    /**
     * Calculates the compression ratio.
     *
     * @return the compression ratio
     */
    double compressedRatio() {
        var sumCompress = compressBytesTotal.sum();
        if (sumCompress == 0) {
            return 0;
        }

        var sumCompressed = compressedBytesTotal.sum();
        return (double) sumCompressed / sumCompress;
    }

    /**
     * Decompression contexts for each thread.
     */
    @VisibleForTesting
    @ThreadNeedLocal
    ZstdDecompressCtx[] decompressCtxArray;

    /**
     * Compression contexts for each thread.
     */
    @VisibleForTesting
    @ThreadNeedLocal
    ZstdCompressCtx[] ctxCompressArray;

    /**
     * Initializes the compression and decompression contexts.
     */
    void initCtx() {
        if (decompressCtxArray == null) {
            decompressCtxArray = new ZstdDecompressCtx[ConfForGlobal.slotWorkers];
            for (int i = 0; i < decompressCtxArray.length; i++) {
                decompressCtxArray[i] = new ZstdDecompressCtx();
                decompressCtxArray[i].loadDict(dictBytes);
            }
            log.info("Dict init decompress ctx, dict bytes length={}, slot workers={}", dictBytes.length, decompressCtxArray.length);
        }

        if (ctxCompressArray == null) {
            ctxCompressArray = new ZstdCompressCtx[ConfForGlobal.slotWorkers];
            for (int i = 0; i < ctxCompressArray.length; i++) {
                ctxCompressArray[i] = new ZstdCompressCtx();
                ctxCompressArray[i].loadDict(dictBytes);
            }
            log.info("Dict init compress ctx, dict bytes length={}, slot workers={}", dictBytes.length, ctxCompressArray.length);
        }
    }

    /**
     * Closes the compression and decompression contexts.
     */
    void closeCtx() {
        if (decompressCtxArray != null) {
            for (var zstdDecompressCtx : decompressCtxArray) {
                zstdDecompressCtx.close();
            }
            log.warn("Dict close decompress ctx, dict bytes length={}, slot workers={}", dictBytes.length, decompressCtxArray.length);
            decompressCtxArray = null;
        }

        if (ctxCompressArray != null) {
            for (var zstdCompressCtx : ctxCompressArray) {
                zstdCompressCtx.close();
            }
            log.warn("Dict close compress ctx, dict bytes length={}, slot workers={}", dictBytes.length, ctxCompressArray.length);
            ctxCompressArray = null;
        }
    }

    /**
     * Compresses a byte array.
     *
     * @param src the source byte array to compress
     * @return the compressed byte array
     */
    /**
     * Resolves the slot worker index of the calling thread from its bound {@link ShardOwner}.
     *
     * @param what the checked operation, reported in the exception
     * @return the owning slot worker's index
     * @throws OwnershipViolationException when no owner is bound on the calling thread
     */
    private static int slotWorkerIndex(String what) {
        var owner = ShardOwner.current();
        if (owner == null) {
            throw new OwnershipViolationException(what, -1, -1, Thread.currentThread().threadId());
        }
        return owner.workerId();
    }

    /**
     * Compresses a byte array using this dictionary.
     *
     * @param src the source byte array to compress
     * @return the compressed byte array
     */
    public byte[] compressByteArray(byte[] src) {
        if (this == SELF_ZSTD_DICT) {
            return Zstd.compress(src);
        }
        var threadIndex = slotWorkerIndex("Dict.compressByteArray");
        var r = ctxCompressArray[threadIndex].compress(src);
        compressedCountTotal.add(1);
        compressBytesTotal.add(src.length);
        compressedBytesTotal.add(r.length);
        return r;
    }

    /**
     * Compresses a byte array into a destination byte array.
     *
     * @param dst       the destination byte array
     * @param dstOffset the offset in the destination byte array
     * @param src       the source byte array to compress
     * @param srcOffset the offset in the source byte array
     * @param length    the number of bytes to compress
     * @return the number of bytes written to the destination array
     */
    public int compressByteArray(byte[] dst, int dstOffset, byte[] src, int srcOffset, int length) {
        if (this == SELF_ZSTD_DICT) {
            return (int) Zstd.compressByteArray(dst, dstOffset, dst.length - dstOffset, src, srcOffset, length, Zstd.defaultCompressionLevel());
        }
        var threadIndex = slotWorkerIndex("Dict.compressByteArray");
        var n = ctxCompressArray[threadIndex].compressByteArray(dst, dstOffset, dst.length - dstOffset, src, srcOffset, length);
        compressedCountTotal.add(1);
        compressBytesTotal.add(length);
        compressedBytesTotal.add(n);
        return n;
    }

    /**
     * Decompresses a byte array into a destination byte array.
     *
     * @param dst       the destination byte array
     * @param dstOffset the offset in the destination byte array
     * @param src       the source byte array to decompress
     * @param srcOffset the offset in the source byte array
     * @param length    the number of bytes to decompress
     * @return the number of bytes written to the destination array
     */
    public int decompressByteArray(byte[] dst, int dstOffset, byte[] src, int srcOffset, int length) {
        if (this == SELF_ZSTD_DICT) {
            return (int) Zstd.decompressByteArray(dst, dstOffset, dst.length - dstOffset, src, srcOffset, length);
        }
        var threadIndex = slotWorkerIndex("Dict.decompressByteArray");
        return decompressCtxArray[threadIndex].decompressByteArray(dst, dstOffset, dst.length - dstOffset, src, srcOffset, length);
    }

    /**
     * Compresses a direct byte buffer.
     *
     * @param dstBuffer the destination byte buffer
     * @param dstOffset the offset in the destination byte buffer
     * @param dstSize   the size of the destination byte buffer
     * @param srcBuffer the source byte buffer to compress
     * @param srcOffset the offset in the source byte buffer
     * @param length    the number of bytes to compress
     * @return the number of bytes written to the destination buffer
     */
    public int compressByteBuffer(ByteBuffer dstBuffer, int dstOffset, int dstSize, ByteBuffer srcBuffer, int srcOffset, int length) {
        if (this == SELF_ZSTD_DICT) {
            return (int) Zstd.compressDirectByteBuffer(dstBuffer, dstOffset, dstSize, srcBuffer, srcOffset, length, Zstd.defaultCompressionLevel());
        }
        var threadIndex = slotWorkerIndex("Dict.compressByteBuffer");
        var n = ctxCompressArray[threadIndex].compressDirectByteBuffer(dstBuffer, dstOffset, dstSize, srcBuffer, srcOffset, length);
        compressedCountTotal.add(1);
        compressBytesTotal.add(length);
        compressedBytesTotal.add(n);
        return n;
    }

    /**
     * Decompresses a direct byte buffer.
     *
     * @param dstBuffer the destination byte buffer
     * @param dstOffset the offset in the destination byte buffer
     * @param dstSize   the size of the destination byte buffer
     * @param srcBuffer the source byte buffer to decompress
     * @param srcOffset the offset in the source byte buffer
     * @param length    the number of bytes to decompress
     * @return the number of bytes written to the destination buffer
     */
    public int decompressByteBuffer(ByteBuffer dstBuffer, int dstOffset, int dstSize, ByteBuffer srcBuffer, int srcOffset, int length) {
        if (this == SELF_ZSTD_DICT) {
            return (int) Zstd.decompressDirectByteBuffer(dstBuffer, dstOffset, dstSize, srcBuffer, srcOffset, length);
        }
        var threadIndex = slotWorkerIndex("Dict.decompressByteBuffer");
        return decompressCtxArray[threadIndex].decompressDirectByteBuffer(dstBuffer, dstOffset, dstSize, srcBuffer, srcOffset, length);
    }

    /**
     * Returns a string representation of the dictionary.
     *
     * @return a string representation of the dictionary
     */
    @Override
    public String toString() {
        return "Dict{" +
                "seq=" + seq +
                ", createdTime=" + new Date(createdTime) +
                ", dictBytes.length=" + (dictBytes == null ? 0 : dictBytes.length) +
                '}';
    }

    /**
     * Returns the hash code of the dictionary.
     *
     * @return the hash code
     */
    @Override
    public int hashCode() {
        return Objects.hashCode(seq);
    }

    /**
     * Checks if this dictionary is equal to another object.
     *
     * @param obj the object to compare to
     * @return true if the objects are equal, false otherwise
     */
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        Dict dict = (Dict) obj;
        return seq == dict.seq;
    }

    /**
     * Length of the encoded dictionary header:
     * dict seq int + createdTime long + keyPrefix length short + dict length short
     */
    private static final int ENCODED_HEADER_LENGTH = 4 + 8 + 2 + 2;

    /**
     * Calculates the length of the encoded dictionary.
     *
     * @param keyPrefix the key prefix to include in the encoding
     * @return the length of the encoded dictionary
     */
    public int encodeLength(String keyPrefix) {
        return 4 + ENCODED_HEADER_LENGTH + Wal.keyBytes(keyPrefix).length + dictBytes.length;
    }

    /**
     * Encodes the dictionary with a key prefix or suffix.
     *
     * @param keyPrefixOrSuffix the key prefix to include in the encoding
     * @return the encoded dictionary bytes
     */
    public byte[] encode(String keyPrefixOrSuffix) {
        // Use UTF-8 byte count (not char count) for both sizing and writing.
        // For non-ASCII prefixes the UTF-8 byte count exceeds String.length()
        // (e.g. a CJK char is 1 char but 3 bytes), so using char count
        // would either overflow the buffer (encode) or read the wrong
        // number of bytes (decode), corrupting all subsequent fields.
        var keyPrefixOrSuffixBytes = Wal.keyBytes(keyPrefixOrSuffix);
        int vLength = ENCODED_HEADER_LENGTH + keyPrefixOrSuffixBytes.length + dictBytes.length;

        var bytes = new byte[4 + vLength];
        var buffer = ByteBuffer.wrap(bytes);

        buffer.putInt(vLength);
        buffer.putInt(seq);
        buffer.putLong(createdTime);
        buffer.putShort((short) keyPrefixOrSuffixBytes.length);
        buffer.put(keyPrefixOrSuffixBytes);
        buffer.putShort((short) dictBytes.length);
        buffer.put(dictBytes);

        return bytes;
    }

    /**
     * Record representing a dictionary with a key prefix or suffix.
     *
     * @param keyPrefixOrSuffix the key prefix or suffix associated with the dictionary
     * @param dict              the dictionary instance
     */
    public record DictWithKeyPrefixOrSuffix(String keyPrefixOrSuffix, Dict dict) {
        /**
         * Returns a string representation of the dictionary with key prefix or suffix.
         *
         * @return a string representation of the dictionary with key prefix or suffix
         */
        @Override
        public @NotNull String toString() {
            return "DictWithKeyPrefixOrSuffix{" +
                    "keyPrefixOrSuffix='" + keyPrefixOrSuffix + '\'' +
                    ", dict=" + dict +
                    '}';
        }
    }

    /**
     * Decodes a dictionary entry from the given input stream.
     *
     * @param is the data input stream to read from
     * @return the decoded dictionary with key prefix or suffix, or null on EOF
     * @throws IOException if an I/O error occurs while reading from the stream
     */
    public static DictWithKeyPrefixOrSuffix decode(DataInputStream is) throws IOException {
        int vLength;
        try {
            vLength = is.readInt();
        } catch (EOFException e) {
            return null;
        }
        if (vLength == 0) {
            return null;
        }

        var seq = is.readInt();
        var createdTime = is.readLong();
        var keyPrefixOrSuffixLength = is.readShort();
        if (keyPrefixOrSuffixLength > CompressedValue.KEY_MAX_LENGTH || keyPrefixOrSuffixLength <= 0) {
            throw new IllegalStateException("Key prefix or suffix length error, key prefix or suffix length=" + keyPrefixOrSuffixLength);
        }

        var keyPrefixOrSuffixBytes = new byte[keyPrefixOrSuffixLength];
        is.readFully(keyPrefixOrSuffixBytes);
        var dictBytesLength = is.readShort();
        if (dictBytesLength < 0) {
            throw new IllegalStateException("Dict bytes length error, dict bytes length=" + dictBytesLength);
        }
        var dictBytes = new byte[dictBytesLength];
        is.readFully(dictBytes);

        if (vLength != ENCODED_HEADER_LENGTH + keyPrefixOrSuffixLength + dictBytesLength) {
            throw new IllegalStateException("Invalid length=" + vLength);
        }

        var keyPrefixOrSuffix = Wal.keyString(keyPrefixOrSuffixBytes);
        var dict = new Dict();
        dict.seq = seq;
        dict.createdTime = createdTime;
        dict.dictBytes = dictBytes;
        dict.keyPrefixOrSuffix = keyPrefixOrSuffix;

        return new DictWithKeyPrefixOrSuffix(keyPrefixOrSuffix, dict);
    }

    /**
     * Constructs a new dictionary with default values.
     */
    public Dict() {
        // one dict byte means not set yet
        this.dictBytes = new byte[1];
        this.seq = SELF_ZSTD_DICT_SEQ;
        this.createdTime = System.currentTimeMillis();
    }

    /**
     * Generates a random sequence number for a new dictionary.
     *
     * @return a random sequence number
     */
    static int generateRandomSeq() {
        // Allocate a per-call Random instance (not ThreadLocalRandom) so the
        // TestOnly swappable source below can override it in tests.
        var random = testOnlyRandom != null ? testOnlyRandom : new Random();
        // +1 on the most significant term ensures the result is always > SELF_ZSTD_DICT_SEQ (1),
        // so a trained dict can never collide with the reserved self-dict seq.
        return (random.nextInt(1000) + 1) * 1000 * 1000 +
                random.nextInt(1000) * 1000 +
                random.nextInt(1000) +
                SELF_ZSTD_DICT_SEQ;
    }

    /**
     * Test-only random source for {@link #generateRandomSeq()}.
     * When set, the production code uses this Random instead of allocating a new one,
     * so tests can force deterministic values (e.g., all zeros) to cover corner cases.
     * Always null in production; tests must reset it to null in their cleanup block.
     */
    @TestOnly
    static Random testOnlyRandom;

    /**
     * Creates a new dictionary wrapping the given bytes with a random sequence number.
     *
     * @param dictBytes the dictionary bytes
     */
    public Dict(byte[] dictBytes) {
        if (dictBytes.length > Short.MAX_VALUE) {
            throw new IllegalArgumentException("Dict bytes too long=" + dictBytes.length);
        }

        this.dictBytes = dictBytes;
        this.seq = generateRandomSeq();
        this.createdTime = System.currentTimeMillis();
    }
}
