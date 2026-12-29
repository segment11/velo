package io.velo.decode;

import java.util.Locale;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.util.ByteProcessor;
import io.netty.util.CharsetUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.ConfForGlobal;

/**
 * Decoder for RESP (Redis Serialization Protocol) messages.
 */
public class RESP {
    /** Creates a new RESP decoder. */
    public RESP() {}

    private static final byte BYTES_MARKER = '$';
    private static final byte ARRAY_MARKER = '*';
    private static final byte CR = '\r';
    private static final byte LF = '\n';

    // Maximum length of a positive int in characters
    private static final int POSITIVE_INT_MAX_LENGTH = 10; // length of Integer.MAX_VALUE

    /** Maximum allowed RESP array element count to prevent unbounded allocation DoS. */
    public static final int MAX_ARRAY_SIZE = 1024 * 1024;

    /** Maximum allowed RESP bulk string length (512 MiB, matching Redis proto-max-bulk-len). */
    public static final int MAX_BULK_SIZE = 512 * 1024 * 1024;

    /** ByteProcessor that accumulates numeric values from ByteBuf. */
    private static final class NumberProcessor implements ByteProcessor {
        private long result;

        @Override
        public boolean process(byte value) {
            if (value < '0' || value > '9') {
                throw new IllegalArgumentException("Bad byte in number=" + value);
            }
            result = result * 10 + (value - '0');
            return true;
        }

        /** @return the accumulated number */
        public long content() {
            return result;
        }

        /** Resets the accumulated number to zero. */
        public void reset() {
            result = 0;
        }
    }

    private final NumberProcessor numberProcessor = new NumberProcessor();

    private static final Logger log = LoggerFactory.getLogger(RESP.class);

    /**
     * @param in the ByteBuf containing the number
     * @return the parsed integer
     */
    private int parseRedisNumber(ByteBuf in) {
        final int readableBytes = in.readableBytes();
        final boolean negative = readableBytes > 0 && in.getByte(in.readerIndex()) == '-';
        final int extraOneByteForNegative = negative ? 1 : 0;
        if (readableBytes <= extraOneByteForNegative) {
            throw new IllegalArgumentException("No number to parse=" + in.toString(CharsetUtil.US_ASCII));
        }
        if (readableBytes > POSITIVE_INT_MAX_LENGTH + extraOneByteForNegative) {
            throw new IllegalArgumentException("Too many characters to be a valid RESP Integer=" +
                    in.toString(CharsetUtil.US_ASCII));
        }
        if (negative) {
            numberProcessor.reset();
            in.skipBytes(extraOneByteForNegative);
            in.forEachByte(numberProcessor);
            long value = numberProcessor.content();
            if (value > ((long) Integer.MAX_VALUE) + 1L) {
                throw new IllegalArgumentException("RESP Integer out of int range=" +
                        in.toString(CharsetUtil.US_ASCII));
            }
            return (int) -value;
        }
        numberProcessor.reset();
        in.forEachByte(numberProcessor);
        long value = numberProcessor.content();
        if (value > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("RESP Integer out of int range=" +
                    in.toString(CharsetUtil.US_ASCII));
        }
        return (int) value;
    }

    /**
     * @param in the ByteBuf to read from
     * @return the ByteBuf slice containing the line without CRLF, or null if incomplete
     */
    private ByteBuf readLine(ByteBuf in) {
        // \r\n
        if (!in.isReadable(2)) {
            return null;
        }
        final int lfIndex = in.forEachByte(ByteProcessor.FIND_LF);
        if (lfIndex < 0) {
            return null;
        }
        if (lfIndex == in.readerIndex() || in.getByte(lfIndex - 1) != CR) {
            throw new IllegalArgumentException("RESP line not terminated by CRLF");
        }
        var data = in.readSlice(lfIndex - in.readerIndex() - 1); // `-1` is for CR
        in.skipBytes(2);
        return data;
    }

    private void requireBulkStringCrlf(ByteBuf bb, int size) {
        int crIndex = bb.readerIndex() + size;
        int lfIndex = crIndex + 1;
        if (bb.getByte(crIndex) != CR || bb.getByte(lfIndex) != LF) {
            throw new IllegalArgumentException("Bulk string not terminated by CRLF");
        }
    }

    BigStringNoMemoryCopy bigStringNoMemoryCopy = new BigStringNoMemoryCopy();

    /**
     * Decodes a RESP array message from the given buffer.
     *
     * @param bb the ByteBuf containing the RESP message
     * @return the 2D byte array representing the parsed RESP message
     */
    public byte[][] decode(ByteBuf bb) {
        bigStringNoMemoryCopy.reset();
        String cmd = null;

        byte[][] bytes = null;
        outerLoop:
        while (true) {
            if (bytes == null) {
                if (bb.readableBytes() <= 0) {
                    break;
                }
                int readerIndex = bb.readerIndex();
                byte b = bb.readByte();
                if (b == ARRAY_MARKER) {
                    var lineBuf = readLine(bb);
                    if (lineBuf == null) {
                        bb.readerIndex(readerIndex);
                        break;
                    }
                    int number = parseRedisNumber(lineBuf);
                    if (number < 0 || number > MAX_ARRAY_SIZE) {
                        throw new IllegalArgumentException("Invalid array size: " + number);
                    }
                    bytes = new byte[number][];
                } else {
                    throw new IllegalArgumentException("Unexpected character=" + b);
                }
            } else {
                int numArgs = bytes.length;
                for (int i = 0; i < numArgs; i++) {
                    if (bb.readableBytes() <= 0) {
                        break outerLoop;
                    }
                    int readerIndex = bb.readerIndex();
                    byte b = bb.readByte();
                    if (b == BYTES_MARKER) {
                        var lineBuf = readLine(bb);
                        if (lineBuf == null) {
                            bb.readerIndex(readerIndex);
                            break outerLoop;
                        }
                        int size = parseRedisNumber(lineBuf);
                        if (size < 0 || size > MAX_BULK_SIZE) {
                            throw new IllegalArgumentException("Invalid bulk size: " + size);
                        }
                        if ((long) bb.readableBytes() < (long) size + 2L) {
                            bb.readerIndex(readerIndex);
                            break outerLoop;
                        }
                        requireBulkStringCrlf(bb, size);

                        // for no memory copy
                        if (size >= ConfForGlobal.bigStringNoMemoryCopySize
                                && bb instanceof CompositeByteBuf cbb
                                && cbb.numComponents() == 1
                                && cbb.hasArray()) {
                            boolean isSetBigString = false;
                            if (cmd != null) {
                                var isSet = cmd.equals("set");
                                var isSetEx = cmd.equals("setex");

                                if (isSet && i == 2) {
                                    bigStringNoMemoryCopy.readBufferInDataIndex = 2;
                                    bytes[2] = cbb.array();
                                    isSetBigString = true;
                                } else if (isSetEx && i == 3) {
                                    bigStringNoMemoryCopy.readBufferInDataIndex = 3;
                                    bytes[3] = cbb.array();
                                    isSetBigString = true;
                                }
                            }

                            if (isSetBigString) {
                                bigStringNoMemoryCopy.offset = cbb.arrayOffset() + cbb.readerIndex();
                                bigStringNoMemoryCopy.length = size;
                                cbb.skipBytes(size + 2);
                            } else {
                                log.warn("Perf bad, copy big value from read buffer, size={}, cmd={}, index={}", size, cmd, i);
                                bytes[i] = new byte[size];
                                cbb.readBytes(bytes[i]);
                                cbb.skipBytes(2);
                            }
                        } else {
                            bytes[i] = new byte[size];
                            bb.readBytes(bytes[i]);
                            bb.skipBytes(2);

                            if (i == 0) {
                                // must be ASCII
                                cmd = new String(bytes[0]).toLowerCase(Locale.ROOT);
                            }
                        }
                    } else {
                        throw new IllegalArgumentException("Unexpected character: " + b);
                    }
                }
                break;
            }
        }
        if (bytes != null && bigStringNoMemoryCopy.length != 0) {
            for (var arg : bytes) {
                if (arg == null) {
                    bigStringNoMemoryCopy.reset();
                    break;
                }
            }
        }
        return bytes;
    }
}
