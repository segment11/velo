package io.velo.type.encode;

import io.netty.buffer.ByteBuf;

import java.util.function.BiConsumer;

/**
 * ZipList encoding/decoding implementation (Redis ziplist format).
 */
public class ZipList {
    /** Creates a new ziplist codec utility. */
    public ZipList() {
    }

    private static final int ZIP_STR_MASK = 0xC0;
    private static final int ZIP_STR_06B = 0;
    private static final int ZIP_STR_14B = (1 << 6);
    private static final int ZIP_STR_32B = (2 << 6);
    private static final int ZIP_INT_16B = 0xC0;
    private static final int ZIP_INT_32B = (0xC0 | 1 << 4);
    private static final int ZIP_INT_64B = (0xC0 | 2 << 4);
    private static final int ZIP_INT_24B = (0xC0 | 3 << 4);
    private static final int ZIP_INT_8B = 0xFE;
    private static final int ZIP_INT_IMM_MIN = 0xF1;
    private static final int ZIP_INT_IMM_MAX = 0xFD;
    private static final int ZIP_LIST_HEADER_SIZE = 10;

    private static final int ZIP_END = 0xFF;

    /**
     * Decodes entries from a Redis ziplist buffer and passes each entry to the consumer.
     *
     * @param nettyBuf the buffer to decode
     * @param consumer callback for each entry (bytes, index)
     */
    public static void decode(ByteBuf nettyBuf, BiConsumer<byte[], Integer> consumer) {
        if (nettyBuf.readableBytes() < ZIP_LIST_HEADER_SIZE) {
            throw new IllegalArgumentException("Truncated ziplist header: " + nettyBuf.readableBytes());
        }
        nettyBuf.skipBytes(8);

        // 0xFFFF means the count is unknown — scan to the 0xFF end marker
        int numEntries = nettyBuf.readUnsignedShortLE();
        int limit = numEntries == 0xFFFF ? Integer.MAX_VALUE : numEntries;
        for (int i = 0; i < limit; i++) {
            if (!nettyBuf.isReadable() || nettyBuf.getUnsignedByte(nettyBuf.readerIndex()) == ZIP_END) {
                break;
            }

            int prevLen = nettyBuf.readUnsignedByte();
            if (prevLen >= 254) {
                nettyBuf.skipBytes(4);
            }

            int encoding = nettyBuf.readUnsignedByte();
            if ((encoding & ZIP_STR_MASK) < ZIP_STR_MASK) {
                int len;
                if ((encoding & ZIP_STR_MASK) == ZIP_STR_06B) {
                    len = encoding & 0x3F;
                } else if ((encoding & ZIP_STR_MASK) == ZIP_STR_14B) {
                    len = ((encoding & 0x3F) << 8) | nettyBuf.readUnsignedByte();
                } else if ((encoding & ZIP_STR_MASK) == ZIP_STR_32B) {
                    len = nettyBuf.readInt();
                } else {
                    throw new IllegalStateException("Invalid string encoding");
                }

                if (len < 0 || len > nettyBuf.readableBytes()) {
                    throw new IllegalArgumentException(
                            "Invalid ziplist entry length: " + len + ", exceeds remaining buffer");
                }

                var bytes = new byte[len];
                nettyBuf.readBytes(bytes);
                consumer.accept(bytes, i);
            } else {
                String value;
                if (encoding == ZIP_INT_8B) {
                    value = String.valueOf(nettyBuf.readByte());
                } else if (encoding == ZIP_INT_16B) {
                    value = String.valueOf(nettyBuf.readShortLE());
                } else if (encoding == ZIP_INT_32B) {
                    value = String.valueOf(nettyBuf.readIntLE());
                } else if (encoding == ZIP_INT_64B) {
                    value = String.valueOf(nettyBuf.readLongLE());
                } else if (encoding == ZIP_INT_24B) {
                    int val = nettyBuf.readUnsignedMediumLE();
                    if ((val & 0x800000) != 0) {
                        val |= 0xFF000000;
                    }
                    value = String.valueOf(val);
                } else if (encoding >= ZIP_INT_IMM_MIN && encoding <= ZIP_INT_IMM_MAX) {
                    value = String.valueOf((encoding & 0x0F) - 1);
                } else {
                    throw new IllegalStateException("Invalid integer encoding");
                }
                consumer.accept(value.getBytes(), i);
            }
        }
    }
}
