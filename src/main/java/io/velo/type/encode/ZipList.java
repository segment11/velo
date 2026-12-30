package io.velo.type.encode;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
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
     * @param buf      the buffer to decode
     * @param consumer callback for each entry (bytes, index)
     */
    public static void decode(ByteBuffer buf, BiConsumer<byte[], Integer> consumer) {
        buf.order(ByteOrder.LITTLE_ENDIAN);
        if (buf.remaining() < ZIP_LIST_HEADER_SIZE) {
            throw new IllegalArgumentException("Truncated ziplist header: " + buf.remaining());
        }
        buf.position(buf.position() + 8);

        // 0xFFFF means the count is unknown — scan to the 0xFF end marker
        int numEntries = buf.getShort() & 0xFFFF;
        int limit = numEntries == 0xFFFF ? Integer.MAX_VALUE : numEntries;
        for (int i = 0; i < limit; i++) {
            if (!buf.hasRemaining() || (buf.get(buf.position()) & 0xFF) == ZIP_END) {
                break;
            }

            int prevLen = buf.get() & 0xFF;
            if (prevLen >= 254) {
                buf.position(buf.position() + 4);
            }

            int encoding = buf.get() & 0xFF;
            if ((encoding & ZIP_STR_MASK) < ZIP_STR_MASK) {
                int len;
                if ((encoding & ZIP_STR_MASK) == ZIP_STR_06B) {
                    len = encoding & 0x3F;
                } else if ((encoding & ZIP_STR_MASK) == ZIP_STR_14B) {
                    len = ((encoding & 0x3F) << 8) | (buf.get() & 0xFF);
                } else if ((encoding & ZIP_STR_MASK) == ZIP_STR_32B) {
                    int b0 = buf.get() & 0xFF;
                    int b1 = buf.get() & 0xFF;
                    int b2 = buf.get() & 0xFF;
                    int b3 = buf.get() & 0xFF;
                    len = (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
                } else {
                    throw new IllegalStateException("Invalid string encoding");
                }

                if (len < 0 || len > buf.remaining()) {
                    throw new IllegalArgumentException(
                            "Invalid ziplist entry length: " + len + ", exceeds remaining buffer");
                }

                var bytes = new byte[len];
                buf.get(bytes);
                consumer.accept(bytes, i);
            } else {
                String value;
                if (encoding == ZIP_INT_8B) {
                    value = String.valueOf(buf.get());
                } else if (encoding == ZIP_INT_16B) {
                    value = String.valueOf(buf.getShort());
                } else if (encoding == ZIP_INT_32B) {
                    value = String.valueOf(buf.getInt());
                } else if (encoding == ZIP_INT_64B) {
                    value = String.valueOf(buf.getLong());
                } else if (encoding == ZIP_INT_24B) {
                    int b0 = buf.get() & 0xFF;
                    int b1 = buf.get() & 0xFF;
                    int b2 = buf.get() & 0xFF;
                    int val = b0 | (b1 << 8) | (b2 << 16);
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
