package io.velo.type.encode;

import io.netty.buffer.ByteBuf;

import java.util.function.BiConsumer;

/**
 * ListPack encoding/decoding implementation (Redis listpack format).
 */
public class ListPack {
    private static final int ListPack7BitUIntMask = 0x80;
    private static final int ListPack7BitUInt = 0;
    private static final int ListPack7BitIntEntrySize = 2;

    private static final int ListPack6BitStringMask = 0xC0;
    private static final int ListPack6BitString = 0x80;

    private static final int ListPack13BitIntMask = 0xE0;
    private static final int ListPack13BitInt = 0xC0;
    private static final int ListPack13BitIntEntrySize = 3;

    private static final int ListPack12BitStringMask = 0xF0;
    private static final int ListPack12BitString = 0xE0;

    private static final int ListPack16BitIntMask = 0xFF;
    private static final int ListPack16BitInt = 0xF1;
    private static final int ListPack16BitIntEntrySize = 4;

    private static final int ListPack24BitIntMask = 0xFF;
    private static final int ListPack24BitInt = 0xF2;
    private static final int ListPack24BitIntEntrySize = 5;

    private static final int ListPack32BitIntMask = 0xFF;
    private static final int ListPack32BitInt = 0xF3;
    private static final int ListPack32BitIntEntrySize = 6;

    private static final int ListPack64BitIntMask = 0xFF;
    private static final int ListPack64BitInt = 0xF4;
    private static final int ListPack64BitIntEntrySize = 10;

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
     * @param nettyBuf  the buffer to decode
     * @param consumer  callback for each entry (bytes, index)
     */
    public static void decode(ByteBuf nettyBuf, BiConsumer<byte[], Integer> consumer) {
        int size = nettyBuf.readableBytes();
        if (size < listPackHeaderSize) {
            throw new IllegalArgumentException("Invalid listpack length");
        }

        int totalBytes = nettyBuf.readIntLE();
        if (totalBytes != size) {
            throw new IllegalArgumentException("Invalid listpack length");
        }

        // the element count is an unsigned 16-bit field; 0xFFFF means unknown — scan to the end marker
        int len = nettyBuf.readShortLE() & 0xFFFF;
        int limit = len == 0xFFFF ? Integer.MAX_VALUE : len;
        for (int i = 0; i < limit; i++) {
            int valueLen;
            long intValue;
            byte[] valueBytes;

            if (!nettyBuf.isReadable() || nettyBuf.getUnsignedByte(nettyBuf.readerIndex()) == ListPackEOF) {
                break;
            }

            int c = nettyBuf.getUnsignedByte(nettyBuf.readerIndex());

            if ((c & ListPack7BitUIntMask) == ListPack7BitUInt) {
                intValue = c & 0x7F;
                valueBytes = String.valueOf(intValue).getBytes();
                nettyBuf.skipBytes(ListPack7BitIntEntrySize);
            } else if ((c & ListPack6BitStringMask) == ListPack6BitString) {
                valueLen = c & 0x3F;
                nettyBuf.skipBytes(1);
                if (valueLen > nettyBuf.readableBytes()) {
                    throw new IllegalArgumentException(
                            "Invalid listpack entry length: " + valueLen + ", exceeds remaining buffer");
                }
                valueBytes = new byte[valueLen];
                nettyBuf.readBytes(valueBytes);
                nettyBuf.skipBytes(encodeBackLen(valueLen + 1));
            } else if ((c & ListPack13BitIntMask) == ListPack13BitInt) {
                nettyBuf.skipBytes(1);
                intValue = ((c & 0x1F) << 8) | nettyBuf.readUnsignedByte();
                if (intValue >= 4096) {
                    intValue -= 8192;
                }
                valueBytes = String.valueOf(intValue).getBytes();
                nettyBuf.skipBytes(1);
            } else if ((c & ListPack16BitIntMask) == ListPack16BitInt) {
                nettyBuf.skipBytes(1);
                intValue = nettyBuf.readShortLE();
                valueBytes = String.valueOf(intValue).getBytes();
                nettyBuf.skipBytes(1);
            } else if ((c & ListPack24BitIntMask) == ListPack24BitInt) {
                nettyBuf.skipBytes(1);
                intValue = nettyBuf.readMediumLE();
                valueBytes = String.valueOf(intValue).getBytes();
                nettyBuf.skipBytes(1);
            } else if ((c & ListPack32BitIntMask) == ListPack32BitInt) {
                nettyBuf.skipBytes(1);
                intValue = nettyBuf.readIntLE();
                valueBytes = String.valueOf(intValue).getBytes();
                nettyBuf.skipBytes(1);
            } else if ((c & ListPack64BitIntMask) == ListPack64BitInt) {
                nettyBuf.skipBytes(1);
                intValue = nettyBuf.readLongLE();
                valueBytes = String.valueOf(intValue).getBytes();
                nettyBuf.skipBytes(1);
            } else if ((c & ListPack12BitStringMask) == ListPack12BitString) {
                nettyBuf.skipBytes(1);
                valueLen = ((c & 0xF) << 8) | nettyBuf.readUnsignedByte();
                if (valueLen > nettyBuf.readableBytes()) {
                    throw new IllegalArgumentException(
                            "Invalid listpack entry length: " + valueLen + ", exceeds remaining buffer");
                }
                valueBytes = new byte[valueLen];
                nettyBuf.readBytes(valueBytes);
                nettyBuf.skipBytes(encodeBackLen(valueLen + 2));
            } else if ((c & ListPack32BitStringMask) == ListPack32BitString) {
                nettyBuf.skipBytes(1);
                valueLen = nettyBuf.readIntLE();
                if (valueLen < 0 || valueLen > nettyBuf.readableBytes()) {
                    throw new IllegalArgumentException(
                            "Invalid listpack entry length: " + valueLen + ", exceeds remaining buffer");
                }
                valueBytes = new byte[valueLen];
                nettyBuf.readBytes(valueBytes);
                nettyBuf.skipBytes(encodeBackLen(valueLen + 5));
            } else {
                throw new IllegalArgumentException("Invalid listpack entry");
            }
            consumer.accept(valueBytes, i);
        }
    }
}
