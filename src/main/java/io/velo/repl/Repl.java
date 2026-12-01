package io.velo.repl;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import io.netty.buffer.ByteBuf;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.repl.v2.ReplErrorCode;
import io.velo.repl.v2.ReplMessageType;
import io.velo.repl.v2.ReplPayloads;
import io.velo.reply.Reply;

/**
 * X-REPL v2 wire framing encoder and decoder.
 *
 * <p>Frame layout (21-byte fixed header + payload):
 * {@code [6B "X-REPL"][8B sessionId][2B slot][1B msgType][4B payloadLen][payloadBytes]}.
 */
public class Repl {
    private static final Logger log = LoggerFactory.getLogger(Repl.class);

    private Repl() {
        // Utility class
    }

    /**
     * Protocol magic keyword identifying X-REPL frames.
     */
    public static final byte[] PROTOCOL_KEYWORD_BYTES = "X-REPL".getBytes(StandardCharsets.US_ASCII);

    /**
     * Fixed header length: 6B magic + 8B sessionId + 2B slot + 1B msgType + 4B payloadLen = 21 bytes.
     */
    public static final int HEADER_LENGTH = PROTOCOL_KEYWORD_BYTES.length + 8 + 2 + 1 + 4;

    /**
     * Maximum X-REPL payload length accepted by the transport layer (64 MiB).
     */
    public static final int MAX_CONTENT_LENGTH = 64 * 1024 * 1024;

    /**
     * Encodes an X-REPL v2 frame into an ActiveJ {@link io.activej.bytebuf.ByteBuf}.
     *
     * @param sessionId unique replication session identifier
     * @param slot      slot index
     * @param type      explicit v2 message opcode
     * @param content   payload content
     * @return encoded frame buffer
     */
    public static io.activej.bytebuf.ByteBuf buffer(long sessionId, short slot, ReplMessageType type, ReplContent content) {
        if (type == null) {
            throw new IllegalArgumentException("Repl message type must not be null");
        }
        if (content == null) {
            throw new IllegalArgumentException("Repl content must not be null");
        }
        var encodeLength = content.encodeLength();
        validateContentLength(encodeLength);

        var bytes = new byte[HEADER_LENGTH + encodeLength];
        var buf = io.activej.bytebuf.ByteBuf.wrapForWriting(bytes);

        buf.write(PROTOCOL_KEYWORD_BYTES);
        buf.writeLong(sessionId);
        buf.writeShort(slot);
        buf.writeByte(type.code);
        buf.writeInt(encodeLength);
        content.encodeTo(buf);
        return buf;
    }

    /**
     * X-REPL v2 reply backed by a raw byte array slice.
     *
     * @param sessionId session identifier
     * @param slot      slot index
     * @param type      explicit v2 message opcode
     * @param data      raw payload byte array
     * @param offset    offset into {@code data}
     * @param length    payload length in bytes
     */
    public record ReplReplyFromBytes(long sessionId, short slot, ReplMessageType type, byte[] data,
                                     int offset, int length) implements Reply {
        @Override
        public io.activej.bytebuf.ByteBuf buffer() {
            validateContentLength(length);

            var bytes = new byte[HEADER_LENGTH + length];
            var buf = io.activej.bytebuf.ByteBuf.wrapForWriting(bytes);

            buf.write(PROTOCOL_KEYWORD_BYTES);
            buf.writeLong(sessionId);
            buf.writeShort(slot);
            buf.writeByte(type.code);
            buf.writeInt(length);
            if (length > 0) {
                buf.write(data, offset, length);
            }
            return buf;
        }
    }

    /**
     * X-REPL v2 reply backed by a structured {@link ReplContent}.
     *
     * @param sessionId session identifier
     * @param slot      slot index
     * @param type      explicit v2 message opcode (or {@code null} only for {@link #emptyReply()})
     * @param content   payload content
     */
    public record ReplReply(long sessionId, short slot, ReplMessageType type, ReplContent content) implements Reply {
        @Override
        public io.activej.bytebuf.ByteBuf buffer() {
            if (content == EMPTY_SENTINEL_CONTENT) {
                return io.activej.bytebuf.ByteBuf.empty();
            }

            return Repl.buffer(sessionId, slot, type, content);
        }

        /**
         * Checks whether this reply carries the given {@link ReplMessageType}.
         *
         * @param messageType message type to compare with
         * @return {@code true} if the message types match
         */
        public boolean isMessageType(ReplMessageType messageType) {
            return this.type == messageType;
        }

        /**
         * Checks whether this reply is the empty sentinel reply.
         *
         * @return {@code true} if empty
         */
        public boolean isEmpty() {
            return content == EMPTY_SENTINEL_CONTENT;
        }
    }

    /**
     * Creates an X-REPL v2 reply frame.
     *
     * @param sessionId session identifier
     * @param slot      slot index
     * @param type      explicit v2 message opcode
     * @param content   payload content
     * @return reply wrapping the frame
     */
    public static ReplReply reply(long sessionId, short slot, ReplMessageType type, ReplContent content) {
        return new ReplReply(sessionId, slot, type, content);
    }

    /**
     * Creates a structured X-REPL v2 {@link ReplMessageType#ERROR} reply frame.
     *
     * @param sessionId    session identifier
     * @param slot         slot index
     * @param code         structured error code
     * @param errorMessage human-readable error description
     * @return structured error reply
     */
    public static ReplReply error(long sessionId, short slot, ReplErrorCode code, String errorMessage) {
        return new ReplReply(sessionId, slot, ReplMessageType.ERROR,
                new ReplPayloads.ErrorPayload(code, errorMessage == null ? "" : errorMessage));
    }

    private static final ReplContent EMPTY_SENTINEL_CONTENT = new ReplContent() {
        @Override
        public void encodeTo(io.activej.bytebuf.ByteBuf toBuf) {
        }

        @Override
        public int encodeLength() {
            return 0;
        }
    };

    private static final ReplReply EMPTY_REPLY = new ReplReply(0L, (short) 0, null, EMPTY_SENTINEL_CONTENT);

    /**
     * Returns an empty sentinel reply that writes 0 bytes to the socket.
     *
     * @return the empty reply sentinel
     */
    public static ReplReply emptyReply() {
        return EMPTY_REPLY;
    }

    private static void validateContentLength(int contentLength) {
        if (contentLength < 0) {
            throw new IllegalArgumentException("Repl content length should be non-negative");
        }
        if (contentLength > MAX_CONTENT_LENGTH) {
            throw new IllegalArgumentException("Repl content length exceeds max length=" + MAX_CONTENT_LENGTH);
        }
    }

    /**
     * Decodes an X-REPL v2 frame header and any currently readable payload bytes from {@code buf}.
     *
     * @param buf source Netty byte buffer
     * @return a decoded (or partially read) {@link ReplRequest}, or {@code null} if fewer than
     * {@link #HEADER_LENGTH} bytes are available
     */
    public static ReplRequest decode(ByteBuf buf) {
        if (buf.readableBytes() < HEADER_LENGTH) {
            return null;
        }

        var protocolBytes = new byte[PROTOCOL_KEYWORD_BYTES.length];
        buf.readBytes(protocolBytes);
        if (!Arrays.equals(protocolBytes, PROTOCOL_KEYWORD_BYTES)) {
            log.warn("Invalid protocol keyword");
            throw new IllegalArgumentException("Invalid protocol keyword");
        }

        var sessionId = buf.readLong();
        var slot = buf.readShort();

        if (slot < 0) {
            throw new IllegalArgumentException("Repl slot should be non-negative");
        }

        var messageType = ReplMessageType.fromCode(buf.readByte());
        var dataLength = buf.readInt();
        validateContentLength(dataLength);

        var readLength = Math.min(buf.readableBytes(), dataLength);
        if (readLength != 0) {
            var bytes = new byte[readLength];
            buf.readBytes(bytes);
            return new ReplRequest(sessionId, slot, messageType, bytes, dataLength);
        } else {
            return new ReplRequest(sessionId, slot, messageType, new byte[0], dataLength);
        }
    }
}
