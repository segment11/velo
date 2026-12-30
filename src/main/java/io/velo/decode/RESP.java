package io.velo.decode;

import java.nio.charset.StandardCharsets;

import io.activej.bytebuf.ByteBuf;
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

    private static final Logger log = LoggerFactory.getLogger(RESP.class);

    private static int parseRedisNumber(byte[] arr, int start, int end) {
        final int len = end - start;
        final boolean negative = len > 0 && arr[start] == '-';
        final int digitStart = negative ? start + 1 : start;
        final int digitLen = end - digitStart;
        if (digitLen <= 0) {
            throw new IllegalArgumentException("No number to parse=" + new String(arr, start, len, StandardCharsets.US_ASCII));
        }
        if (digitLen > POSITIVE_INT_MAX_LENGTH) {
            throw new IllegalArgumentException("Too many characters to be a valid RESP Integer=" +
                    new String(arr, start, len, StandardCharsets.US_ASCII));
        }
        long value = 0;
        for (int i = digitStart; i < end; i++) {
            byte b = arr[i];
            if (b < '0' || b > '9') {
                throw new IllegalArgumentException("Bad byte in number=" + b);
            }
            value = value * 10 + (b - '0');
        }
        if (negative) {
            if (value > ((long) Integer.MAX_VALUE) + 1L) {
                throw new IllegalArgumentException("RESP Integer out of int range=" +
                        new String(arr, start, len, StandardCharsets.US_ASCII));
            }
            return (int) -value;
        }
        if (value > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("RESP Integer out of int range=" +
                    new String(arr, start, len, StandardCharsets.US_ASCII));
        }
        return (int) value;
    }

    /**
     * Finds the LF byte terminating the current CRLF line starting at {@code pos}.
     * Returns {@code -1} if incomplete, or the index of LF.
     */
    private static int findLineEnd(byte[] arr, int pos, int tail) {
        if (tail - pos < 2) {
            return -1;
        }
        for (int i = pos; i < tail; i++) {
            if (arr[i] == LF) {
                if (i == pos || arr[i - 1] != CR) {
                    throw new IllegalArgumentException("RESP line not terminated by CRLF");
                }
                return i;
            }
        }
        return -1;
    }

    private static void requireBulkStringCrlf(byte[] arr, int pos, int size) {
        int crIndex = pos + size;
        if (arr[crIndex] != CR || arr[crIndex + 1] != LF) {
            throw new IllegalArgumentException("Bulk string not terminated by CRLF");
        }
    }

    BigStringNoMemoryCopy bigStringNoMemoryCopy = new BigStringNoMemoryCopy();

    /**
     * Decodes a RESP array message from the given buffer.
     *
     * @param bb the ActiveJ ByteBuf containing the RESP message
     * @return the 2D byte array representing the parsed RESP message
     */
    public byte[][] decode(ByteBuf bb) {
        bigStringNoMemoryCopy.reset();
        String cmd = null;
        final byte[] arr = bb.array();
        final int tail = bb.tail();
        int pos = bb.head();

        byte[][] bytes = null;
        outerLoop:
        while (true) {
            if (bytes == null) {
                if (pos >= tail) {
                    break;
                }
                int startPos = pos;
                byte b = arr[pos++];
                if (b == ARRAY_MARKER) {
                    int lfIndex = findLineEnd(arr, pos, tail);
                    if (lfIndex < 0) {
                        pos = startPos;
                        break;
                    }
                    int number = parseRedisNumber(arr, pos, lfIndex - 1);
                    pos = lfIndex + 1;
                    if (number < 0 || number > MAX_ARRAY_SIZE) {
                        throw new IllegalArgumentException("Invalid array size: " + number);
                    }
                    bytes = new byte[number][];
                } else {
                    bb.head(pos);
                    throw new IllegalArgumentException("Unexpected character=" + b);
                }
            } else {
                int numArgs = bytes.length;
                for (int i = 0; i < numArgs; i++) {
                    if (pos >= tail) {
                        break outerLoop;
                    }
                    int startPos = pos;
                    byte b = arr[pos++];
                    if (b == BYTES_MARKER) {
                        int lfIndex = findLineEnd(arr, pos, tail);
                        if (lfIndex < 0) {
                            pos = startPos;
                            break outerLoop;
                        }
                        int size = parseRedisNumber(arr, pos, lfIndex - 1);
                        pos = lfIndex + 1;
                        if (size < 0 || size > MAX_BULK_SIZE) {
                            throw new IllegalArgumentException("Invalid bulk size: " + size);
                        }
                        if ((long) (tail - pos) < (long) size + 2L) {
                            pos = startPos;
                            break outerLoop;
                        }
                        requireBulkStringCrlf(arr, pos, size);

                        // for no memory copy
                        if (size >= ConfForGlobal.bigStringNoMemoryCopySize) {
                            boolean isSetBigString = false;
                            if (cmd != null) {
                                var isSet = cmd.equals("set");
                                var isSetEx = cmd.equals("setex");

                                if (isSet && i == 2) {
                                    bigStringNoMemoryCopy.readBufferInDataIndex = 2;
                                    bytes[2] = arr;
                                    isSetBigString = true;
                                } else if (isSetEx && i == 3) {
                                    bigStringNoMemoryCopy.readBufferInDataIndex = 3;
                                    bytes[3] = arr;
                                    isSetBigString = true;
                                }
                            }

                            if (isSetBigString) {
                                bigStringNoMemoryCopy.offset = pos;
                                bigStringNoMemoryCopy.length = size;
                                pos += size + 2;
                            } else {
                                log.warn("Perf bad, copy big value from read buffer, size={}, cmd={}, index={}", size, cmd, i);
                                var dst = new byte[size];
                                System.arraycopy(arr, pos, dst, 0, size);
                                bytes[i] = dst;
                                pos += size + 2;
                            }
                        } else {
                            var dst = new byte[size];
                            System.arraycopy(arr, pos, dst, 0, size);
                            bytes[i] = dst;
                            pos += size + 2;

                            if (i == 0) {
                                // must be ASCII
                                cmd = Request.fastCmd(dst);
                            }
                        }
                    } else {
                        bb.head(pos);
                        throw new IllegalArgumentException("Unexpected character: " + b);
                    }
                }
                break;
            }
        }
        bb.head(pos);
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
