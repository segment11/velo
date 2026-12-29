package io.velo.type;

import java.nio.ByteBuffer;

import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdException;

import io.velo.Dict;
import io.velo.DictMap;
import io.velo.DictMissingException;
import io.velo.KeyHash;

import static io.velo.DictMap.TO_COMPRESS_MIN_DATA_LENGTH;

/**
 * Shared 14-byte header, CRC32, and Zstd compression/decompression codec used by
 * {@link RedisHH}, {@link RedisHashKeys}, {@link RedisList}, and {@link RedisZSet}.
 * <p>
 * Wire header layout: {@code [size:2][dictSeq:4][bodyBytesLength:4][crc32:4]}.
 */
final class TypeValueCodec {
    /** Header length: size short + dict seq int + body length int + crc int. */
    static final int HEADER_LENGTH = 2 + 4 + 4 + 4;

    private static final DictMap DICT_MAP = DictMap.getInstance();

    private TypeValueCodec() {
    }

    /**
     * Decoded collection header size paired with a ByteBuffer positioned at the uncompressed body.
     *
     * @param size   number of entries encoded in the body
     * @param buffer buffer positioned at the start of the uncompressed body
     */
    record DecodedBody(short size, ByteBuffer buffer) {
    }

    /**
     * Allocates a buffer of {@code HEADER_LENGTH + bodyBytesLength} bytes with the uncompressed header written.
     */
    static ByteBuffer allocateWithHeader(short size, int bodyBytesLength) {
        var buffer = ByteBuffer.allocate(bodyBytesLength + HEADER_LENGTH);
        buffer.putShort(size);
        buffer.putInt(0);
        buffer.putInt(bodyBytesLength);
        buffer.putInt(0);
        return buffer;
    }

    /**
     * Finalizes CRC32 in the header and compresses the body with Zstd when beneficial.
     */
    static byte[] finishEncode(ByteBuffer buffer, short size, int bodyBytesLength, Dict dict) {
        int crc = 0;
        var rawBytesWithHeader = buffer.array();
        if (bodyBytesLength > 0) {
            crc = KeyHash.hash32Offset(rawBytesWithHeader, HEADER_LENGTH, rawBytesWithHeader.length - HEADER_LENGTH);
            buffer.putInt(HEADER_LENGTH - 4, crc);
        }

        if (bodyBytesLength > TO_COMPRESS_MIN_DATA_LENGTH && dict != null) {
            var compressedBytes = compressIfBytesLengthIsLong(
                    dict, bodyBytesLength, rawBytesWithHeader, size, crc);
            if (compressedBytes != null) {
                return compressedBytes;
            }
        }
        return rawBytesWithHeader;
    }

    /**
     * Compresses the body of {@code rawBytesWithHeader} using {@code dict} if compression achieves
     * the preferred ratio; returns {@code null} otherwise.
     */
    static byte[] compressIfBytesLengthIsLong(Dict dict, int bodyBytesLength,
                                              byte[] rawBytesWithHeader, short size, int crc) {
        var dictSeq = dict.getSeq();

        var dst = new byte[(int) Zstd.compressBound(bodyBytesLength)];
        int compressedSize;
        if (dict == Dict.SELF_ZSTD_DICT) {
            long res = Zstd.compressByteArray(
                    dst, 0, dst.length, rawBytesWithHeader, HEADER_LENGTH, bodyBytesLength,
                    Zstd.defaultCompressionLevel());
            if (Zstd.isError(res)) {
                throw new IllegalStateException("Compress error: " + Zstd.getErrorName(res));
            }
            compressedSize = (int) res;
        } else {
            compressedSize = dict.compressByteArray(
                    dst, 0, rawBytesWithHeader, HEADER_LENGTH, bodyBytesLength);
            if (compressedSize < 0) {
                throw new IllegalStateException("Compress error with dict seq=" + dictSeq);
            }
        }

        if (compressedSize < bodyBytesLength * RedisHH.PREFER_COMPRESS_RATIO) {
            var compressedBytes = new byte[compressedSize + HEADER_LENGTH];
            System.arraycopy(dst, 0, compressedBytes, HEADER_LENGTH, compressedSize);
            var out = ByteBuffer.wrap(compressedBytes);
            out.putShort(size);
            out.putInt(dictSeq);
            out.putInt(bodyBytesLength);
            out.putInt(crc);
            return compressedBytes;
        }
        return null;
    }

    /**
     * Parses and validates the 14-byte header, decompresses the body if {@code dictSeq > 0},
     * and checks CRC32 when {@code size > 0 && doCheckCrc32}.
     */
    static DecodedBody decodeHeaderAndBody(byte[] data, boolean doCheckCrc32) {
        if (data == null || data.length < HEADER_LENGTH) {
            throw new IllegalStateException("Encoded value too short, length=" + (data == null ? -1 : data.length));
        }

        var buffer = ByteBuffer.wrap(data);
        short size = buffer.getShort();
        int dictSeq = buffer.getInt();
        int bodyBytesLength = buffer.getInt();
        int crc = buffer.getInt();

        if (size < 0) {
            throw new IllegalStateException("Invalid encoded size=" + size);
        }
        if (bodyBytesLength < 0) {
            throw new IllegalStateException("Invalid body length=" + bodyBytesLength);
        }

        if (dictSeq > 0) {
            buffer = decompressIfUseDict(dictSeq, bodyBytesLength, data);
        }

        if (size > 0 && doCheckCrc32) {
            int crcCompare = KeyHash.hash32Offset(
                    buffer.array(), buffer.position(), buffer.remaining());
            if (crc != crcCompare) {
                throw new IllegalStateException("CRC check failed");
            }
        }

        return new DecodedBody(size, buffer);
    }

    /**
     * Decompresses a Zstd-compressed body payload using either the default Zstd codec or a trained dictionary.
     */
    static ByteBuffer decompressIfUseDict(int dictSeq, int bodyBytesLength, byte[] data) {
        if (bodyBytesLength < 0) {
            throw new IllegalStateException("Invalid body length=" + bodyBytesLength);
        }
        if (dictSeq == Dict.SELF_ZSTD_DICT_SEQ) {
            var bodyBytes = new byte[bodyBytesLength];
            long res;
            try {
                res = Zstd.decompressByteArray(
                        bodyBytes, 0, bodyBytes.length, data, HEADER_LENGTH,
                        data.length - HEADER_LENGTH);
            } catch (ZstdException e) {
                throw new IllegalStateException("Decompress error: " + e.getMessage(), e);
            }
            if (Zstd.isError(res) || res <= 0) {
                throw new IllegalStateException("Decompress error");
            }
            return ByteBuffer.wrap(bodyBytes);
        } else {
            var dict = DICT_MAP.getDictBySeq(dictSeq);
            if (dict == null) {
                throw new DictMissingException("Dict not found, dict seq=" + dictSeq);
            }

            var bodyBytes = new byte[bodyBytesLength];
            int decompressedSize = dict.decompressByteArray(
                    bodyBytes, 0, data, HEADER_LENGTH, data.length - HEADER_LENGTH);
            if (decompressedSize <= 0) {
                throw new IllegalStateException("Decompress error");
            }
            return ByteBuffer.wrap(bodyBytes);
        }
    }
}
