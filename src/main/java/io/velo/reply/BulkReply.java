package io.velo.reply;

import java.util.Arrays;
import java.util.Objects;

import io.activej.bytebuf.ByteBuf;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;

/**
 * Bulk reply in Redis protocol for binary-safe data.
 */
public class BulkReply implements Reply {
    private final byte[] raw;

    /**
     * Returns the raw bytes decoded as a string.
     *
     * @return the raw bytes decoded as a string
     */
    @TestOnly
    public String asString() {
        return new String(raw);
    }

    /**
     * Creates a bulk reply from the given string content.
     *
     * @param content the string content
     */
    public BulkReply(@NotNull String content) {
        this(content.getBytes());
    }

    /**
     * Creates a bulk reply from the given raw bytes.
     *
     * @param raw the raw bytes, must not be null (a null bulk is {@link NilReply}, not a null-raw BulkReply)
     */
    public BulkReply(byte[] raw) {
        this.raw = Objects.requireNonNull(raw, "raw");
    }

    /**
     * Creates a bulk reply containing the decimal representation of the given long.
     *
     * @param l the long value
     */
    public BulkReply(long l) {
        this.raw = String.valueOf(l).getBytes();
    }

    /**
     * Creates a bulk reply containing the formatted representation of the given double.
     *
     * @param d the double value
     */
    public BulkReply(double d) {
        this.raw = DoubleFormat.format(d).getBytes();
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }

        var that = (BulkReply) obj;
        return Arrays.equals(raw, that.raw);
    }

    /**
     * A BulkReply instance representing the number 0.
     */
    public static final BulkReply ZERO = new BulkReply("0");

    private static final char CR = '\r';
    private static final char LF = '\n';

    /**
     * Marker byte for the start of a bulk reply in the Redis protocol.
     */
    public static final byte MARKER = '$';
    /** Marker byte for the start of a bulk reply in RESP3 protocol (simple string). */
    public static final byte MARKER_RESP3 = '+';

    /** Carriage return and line feed bytes used to terminate RESP lines. */
    public static final byte[] CRLF = new byte[]{CR, LF};

    /** Bytes representing -1 in bulk reply format. */
    public static final byte[] NEG_ONE = convert(-1, false);

    /** Bytes representing -1 in bulk reply format with CRLF. */
    public static final byte[] NEG_ONE_WITH_CRLF = convert(-1, true);

    private static final int NUM_MAP_LENGTH = 4096;
    private static final byte[][] numMap = new byte[NUM_MAP_LENGTH][];
    private static final byte[][] numMapWithCRLF = new byte[NUM_MAP_LENGTH][];

    static {
        for (int i = 0; i < NUM_MAP_LENGTH; i++) {
            numMapWithCRLF[i] = convert(i, true);
            numMap[i] = convert(i, false);
        }
    }

    /**
     * Converts a long value to a byte array representing a bulk reply.
     * Optionally appends CRLF to the byte array.
     *
     * @param value    the long value to convert
     * @param withCRLF true if CRLF should be appended
     * @return the byte array representing the bulk reply
     */
    private static byte[] convert(long value, boolean withCRLF) {
        var str = Long.toString(value);
        int len = str.length();
        var bytes = new byte[withCRLF ? len + 2 : len];
        for (int i = 0; i < len; i++) {
            bytes[i] = (byte) str.charAt(i);
        }
        if (withCRLF) {
            bytes[len] = CR;
            bytes[len + 1] = LF;
        }
        return bytes;
    }

    /**
     * Converts a long value to a byte array representing a bulk reply.
     * Optionally appends CRLF to the byte array.
     * Uses a cache for values from 0 to 4095 for performance optimization.
     *
     * @param value    the long value to convert
     * @param withCRLF true if CRLF should be appended
     * @return the byte array representing the bulk reply
     */
    static byte[] numToBytes(long value, boolean withCRLF) {
        if (value >= 0 && value < NUM_MAP_LENGTH) {
            int index = (int) value;
            return withCRLF ? numMapWithCRLF[index] : numMap[index];
        } else if (value == -1) {
            return withCRLF ? NEG_ONE_WITH_CRLF : NEG_ONE;
        }
        return convert(value, withCRLF);
    }

    private static int decimalDigits(int value) {
        if (value < 10) {
            return 1;
        }
        if (value < 100) {
            return 2;
        }
        if (value < 1_000) {
            return 3;
        }
        if (value < 10_000) {
            return 4;
        }
        if (value < 100_000) {
            return 5;
        }
        if (value < 1_000_000) {
            return 6;
        }
        if (value < 10_000_000) {
            return 7;
        }
        if (value < 100_000_000) {
            return 8;
        }
        if (value < 1_000_000_000) {
            return 9;
        }
        return 10;
    }

    /**
     * Returns the exact RESP2 encoded length of this bulk reply in bytes.
     *
     * @return the encoded byte length
     */
    public int encodedLength() {
        int rawLen = raw.length;
        // '$' + decimal digits + "\r\n" + raw + "\r\n"
        return 5 + decimalDigits(rawLen) + rawLen;
    }

    /**
     * Writes the RESP2 encoded form of this bulk reply directly into {@code dst} starting at {@code pos}.
     *
     * @param dst the destination byte array
     * @param pos the starting offset in {@code dst}
     * @return the updated offset immediately after the written bytes
     */
    public int writeTo(byte[] dst, int pos) {
        var sizeBytes = numToBytes(raw.length, true);
        dst[pos++] = MARKER;
        System.arraycopy(sizeBytes, 0, dst, pos, sizeBytes.length);
        pos += sizeBytes.length;
        System.arraycopy(raw, 0, dst, pos, raw.length);
        pos += raw.length;
        dst[pos++] = CR;
        dst[pos++] = LF;
        return pos;
    }

    @Override
    public ByteBuf buffer() {
        var bytes = new byte[encodedLength()];
        writeTo(bytes, 0);
        return ByteBuf.wrapForReading(bytes);
    }

    @Override
    public ByteBuf bufferAsResp3() {
        // check if is simple string
        var isAllSimpleChar = true;
        final int simpleStringMaxLength = 32;
        if (raw.length > simpleStringMaxLength) {
            isAllSimpleChar = false;
        } else {
            for (byte b : raw) {
                if (b < 0x20 || b > 0x7E) {
                    isAllSimpleChar = false;
                    break;
                }
            }
        }
        if (!isAllSimpleChar) {
            return buffer();
        }

        int size = raw.length;

        int len = 1 + size + 2;
        var bytes = new byte[len];
        var buf = ByteBuf.wrapForWriting(bytes);
        buf.writeByte(MARKER_RESP3);
        buf.write(raw);
        buf.write(CRLF);
        return buf;
    }

    @Override
    public ByteBuf bufferAsHttp() {
        return ByteBuf.wrapForReading(raw);
    }

    /**
     * @param sb        the StringBuilder to append the dump to
     * @param nestCount the nesting level (unused)
     * @return true
     */
    @TestOnly
    @Override
    public boolean dumpForTest(StringBuilder sb, int nestCount) {
        sb.append("\"").append(new String(raw)).append("\"");
        return true;
    }
}