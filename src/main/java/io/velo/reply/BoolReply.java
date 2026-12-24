package io.velo.reply;

import io.activej.bytebuf.ByteBuf;

/**
 * Boolean reply with TRUE and FALSE states.
 * RESP3 replies {@code #t\r\n} / {@code #f\r\n}, RESP2 replies the integers {@code :1} / {@code :0},
 * aligned with the redis {@code addReplyBool()}.
 */
public enum BoolReply implements Reply {
    /** True boolean value. */
    T(true),

    /** False boolean value. */
    F(false);

    private static final byte BOOL_MARKER = '#';
    private static final byte TRUE_BYTE = 't';
    private static final byte FALSE_BYTE = 'f';

    private static final byte[] TRUE_BYTES = "true".getBytes();
    private static final byte[] FALSE_BYTES = "false".getBytes();

    private final boolean value;

    /**
     * @param value the boolean value
     */
    BoolReply(boolean value) {
        this.value = value;
    }

    @Override
    public ByteBuf buffer() {
        // resp2 has no boolean type, redis replies an integer for it
        return (value ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0).buffer();
    }

    @Override
    public ByteBuf bufferAsResp3() {
        // #t\r\n or #f\r\n
        int len = 1 + 1 + 2;

        var bytes = new byte[len];
        var buf = ByteBuf.wrapForWriting(bytes);
        buf.writeByte(BOOL_MARKER);
        buf.put(value ? TRUE_BYTE : FALSE_BYTE);
        buf.put(BulkReply.CRLF);
        return buf;
    }

    @Override
    public ByteBuf bufferAsHttp() {
        return ByteBuf.wrapForReading(value ? TRUE_BYTES : FALSE_BYTES);
    }
}