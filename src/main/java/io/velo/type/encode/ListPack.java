package io.velo.type.encode;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.function.BiConsumer;

/**
 * ListPack encoding/decoding implementation (Redis listpack format).
 */
public class ListPack {
    /** Creates a new listpack codec utility. */
    public ListPack() {
    }

    private static final int ListPack7BitUIntMask = 0x80;
    private static final int ListPack7BitUInt = 0;
    private static final int ListPack7BitIntEntrySize = 2;

    private static final int ListPack6BitStringMask = 0xC0;
    private static final int ListPack6BitString = 0x80;

    private static final int ListPack13BitIntMask = 0xE0;
    private static final int ListPack13BitInt = 0xC0;

    private static final int ListPack12BitStringMask = 0xF0;
    private static final int ListPack12BitString = 0xE0;

    private static final int ListPack16BitIntMask = 0xFF;
    private static final int ListPack16BitInt = 0xF1;

    private static final int ListPack24BitIntMask = 0xFF;
    private static final int ListPack24BitInt = 0xF2;

    private static final int ListPack32BitIntMask = 0xFF;
    private static final int ListPack32BitInt = 0xF3;

    private static final int ListPack64BitIntMask = 0xFF;
    private static final int ListPack64BitInt = 0xF4;

    private static final int ListPack32BitStringMask = 0xFF;
    private static final int ListPack32BitString = 0xF0;

    private static final int ListPackEOF = 0xFF;

    private static final int listPackHeaderSize = 6;

    private static int encodeBackLen(int len) {
        if (len <= 127) {
            return 1;
        } else if (len < 16383) {
            return 2;
        } else if (len < 2097151) {
            return 3;
        } else if (len < 268435455) {
            return 4;
        } else {
            return 5;
        }
    }

    /**
     * Decodes entries from a Redis listpack buffer and passes each entry to the consumer.
     *
     * @param buf      the buffer to decode
     * @param consumer callback for each entry (bytes, index)
     */
    public static void decode(ByteBuffer buf, BiConsumer<byte[], Integer> consumer) {
        buf.order(ByteOrder.LITTLE_ENDIAN);
        int size = buf.remaining();
        if (size < listPackHeaderSize) {
            throw new IllegalArgumentException("Invalid listpack length");
        }

        int totalBytes = buf.getInt();
        if (totalBytes != size) {
            throw new IllegalArgumentException("Invalid listpack length");
        }

        // the element count is an unsigned 16-bit field; 0xFFFF means unknown — scan to the end marker
        int len = buf.getShort() & 0xFFFF;
        int limit = len == 0xFFFF ? Integer.MAX_VALUE : len;
        for (int i = 0; i < limit; i++) {
            int valueLen;
            long intValue;
            byte[] valueBytes;

            if (!buf.hasRemaining() || (buf.get(buf.position()) & 0xFF) == ListPackEOF) {
                break;
            }

            int c = buf.get(buf.position()) & 0xFF;

            if ((c & ListPack7BitUIntMask) == ListPack7BitUInt) {
                intValue = c & 0x7F;
                valueBytes = String.valueOf(intValue).getBytes();
                buf.position(buf.position() + ListPack7BitIntEntrySize);
            } else if ((c & ListPack6BitStringMask) == ListPack6BitString) {
                valueLen = c & 0x3F;
                buf.position(buf.position() + 1);
                if (valueLen > buf.remaining()) {
                    throw new IllegalArgumentException(
                            "Invalid listpack entry length: " + valueLen + ", exceeds remaining buffer");
                }
                valueBytes = new byte[valueLen];
                buf.get(valueBytes);
                buf.position(buf.position() + encodeBackLen(valueLen + 1));
            } else if ((c & ListPack13BitIntMask) == ListPack13BitInt) {
                buf.position(buf.position() + 1);
                intValue = ((c & 0x1F) << 8) | (buf.get() & 0xFF);
                if (intValue >= 4096) {
                    intValue -= 8192;
                }
                valueBytes = String.valueOf(intValue).getBytes();
                buf.position(buf.position() + 1);
            } else if ((c & ListPack16BitIntMask) == ListPack16BitInt) {
                buf.position(buf.position() + 1);
                intValue = buf.getShort();
                valueBytes = String.valueOf(intValue).getBytes();
                buf.position(buf.position() + 1);
            } else if ((c & ListPack24BitIntMask) == ListPack24BitInt) {
                buf.position(buf.position() + 1);
                int b0 = buf.get() & 0xFF;
                int b1 = buf.get() & 0xFF;
                int b2 = buf.get() & 0xFF;
                int m = b0 | (b1 << 8) | (b2 << 16);
                if ((m & 0x800000) != 0) {
                    m |= 0xFF000000;
                }
                intValue = m;
                valueBytes = String.valueOf(intValue).getBytes();
                buf.position(buf.position() + 1);
            } else if ((c & ListPack32BitIntMask) == ListPack32BitInt) {
                buf.position(buf.position() + 1);
                intValue = buf.getInt();
                valueBytes = String.valueOf(intValue).getBytes();
                buf.position(buf.position() + 1);
            } else if ((c & ListPack64BitIntMask) == ListPack64BitInt) {
                buf.position(buf.position() + 1);
                intValue = buf.getLong();
                valueBytes = String.valueOf(intValue).getBytes();
                buf.position(buf.position() + 1);
            } else if ((c & ListPack12BitStringMask) == ListPack12BitString) {
                buf.position(buf.position() + 1);
                valueLen = ((c & 0xF) << 8) | (buf.get() & 0xFF);
                if (valueLen > buf.remaining()) {
                    throw new IllegalArgumentException(
                            "Invalid listpack entry length: " + valueLen + ", exceeds remaining buffer");
                }
                valueBytes = new byte[valueLen];
                buf.get(valueBytes);
                buf.position(buf.position() + encodeBackLen(valueLen + 2));
            } else if ((c & ListPack32BitStringMask) == ListPack32BitString) {
                buf.position(buf.position() + 1);
                valueLen = buf.getInt();
                if (valueLen < 0 || valueLen > buf.remaining()) {
                    throw new IllegalArgumentException(
                            "Invalid listpack entry length: " + valueLen + ", exceeds remaining buffer");
                }
                valueBytes = new byte[valueLen];
                buf.get(valueBytes);
                buf.position(buf.position() + encodeBackLen(valueLen + 5));
            } else {
                throw new IllegalArgumentException("Invalid listpack entry");
            }
            consumer.accept(valueBytes, i);
        }
    }
}
