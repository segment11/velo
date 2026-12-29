package io.velo.reply;

import io.activej.bytebuf.ByteBuf;
import org.jetbrains.annotations.TestOnly;

/**
 * Integer reply in Velo protocol.
 */
public class IntegerReply implements Reply {

    private static final byte MARKER = ':';

    private static final byte[] REPLY_0_BYTES = ":0\r\n".getBytes();
    private static final byte[] REPLY_1_BYTES = ":1\r\n".getBytes();

    /**
     * Integer reply with value 1, pre-serialized static bytes.
     */
    public static final IntegerReply REPLY_1 = new IntegerReply(1) {
        @Override
        public ByteBuf buffer() {
            return ByteBuf.wrapForReading(REPLY_1_BYTES);
        }
    };

    /**
     * Integer reply with value 0, pre-serialized static bytes.
     */
    public static final IntegerReply REPLY_0 = new IntegerReply(0) {
        @Override
        public ByteBuf buffer() {
            return ByteBuf.wrapForReading(REPLY_0_BYTES);
        }
    };

    /**
     * Returns the integer value of this reply.
     *
     * @return the integer value of this reply
     */
    public long getInteger() {
        return integer;
    }

    private final long integer;

    /**
     * Creates an integer reply with the given value.
     *
     * @param integer the integer value
     */
    public IntegerReply(long integer) {
        this.integer = integer;
    }

    static ByteBuf bufferPreload(long x) {
        var sizeBytes = BulkReply.numToBytes(x, true);
        int len = 1 + sizeBytes.length;

        var buf = ByteBuf.wrapForWriting(new byte[len]);
        buf.writeByte(MARKER);
        buf.write(sizeBytes);
        return buf;
    }

    @Override
    public ByteBuf buffer() {
        return bufferPreload(integer);
    }

    @Override
    public ByteBuf bufferAsHttp() {
        return ByteBuf.wrapForReading(Long.toString(integer).getBytes());
    }

    /**
     * @param sb        the StringBuilder to append to
     * @param nestCount the nesting level (unused)
     * @return true
     */
    @TestOnly
    @Override
    public boolean dumpForTest(StringBuilder sb, int nestCount) {
        sb.append(integer);
        return true;
    }
}