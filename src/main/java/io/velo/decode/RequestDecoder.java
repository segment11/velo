package io.velo.decode;

import io.activej.bytebuf.ByteBufs;
import io.activej.common.exception.MalformedDataException;
import io.activej.csp.binary.decoder.ByteBufsDecoder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.velo.repl.Repl;
import io.velo.repl.ReplRequest;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLDecoder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;
import java.nio.charset.StandardCharsets;

/**
 * Decoder for incoming requests supporting both HTTP and RESP protocols.
 */
public class RequestDecoder implements ByteBufsDecoder<ArrayList<Request>> {
    /** Creates a new request decoder. */
    public RequestDecoder() {}

    // in local thread
    private final RESP resp = new RESP();

    // in local thread, reused across http requests to avoid the per-request buffer allocation
    private final HttpHeaderBody httpHeaderBody = new HttpHeaderBody();

    /** Command data sentinel when an HTTP request carries no usable args, e.g. a GET without a query string. */
    private static final byte[] NO_ARG_CMD_BYTES = "zzz".getBytes(StandardCharsets.UTF_8);

    private static boolean isShortPrefix(ByteBuf buf, byte[] target) {
        int readable = buf.readableBytes();
        if (readable > target.length) {
            return false;
        }
        int readerIndex = buf.readerIndex();
        for (int i = 0; i < readable; i++) {
            if (buf.getByte(readerIndex + i) != target[i]) {
                return false;
            }
        }
        return true;
    }

    private static boolean isPotentialShortHttpOrRepl(ByteBuf buf) {
        return isShortPrefix(buf, HttpHeaderBody.GET)
                || isShortPrefix(buf, HttpHeaderBody.POST)
                || isShortPrefix(buf, HttpHeaderBody.PUT)
                || isShortPrefix(buf, HttpHeaderBody.DELETE)
                || isShortPrefix(buf, Repl.PROTOCOL_KEYWORD_BYTES);
    }

    /** Full in-place match of the target bytes at the reader index, no copy. Caller ensures enough readable bytes. */
    private static boolean matchesAt(ByteBuf buf, byte[] target) {
        int readerIndex = buf.readerIndex();
        for (int i = 0; i < target.length; i++) {
            if (buf.getByte(readerIndex + i) != target[i]) {
                return false;
            }
        }
        return true;
    }

    /** @return true if no arg is a null element, i.e. the RESP decode is complete */
    private static boolean hasNullArg(byte[][] data) {
        for (var bb : data) {
            if (bb == null) {
                return true;
            }
        }
        return false;
    }

    static ByteBuf fromBufs(ByteBufs bufs) {
        io.netty.buffer.CompositeByteBuf compositeByteBuf = Unpooled.compositeBuffer();
        int capacity = 0;
        for (var buf : bufs) {
            int remainingN = buf.readRemaining();
            if (remainingN > 0) {
                capacity += remainingN;
                compositeByteBuf.addComponent(true, Unpooled.wrappedBuffer(buf.array(), buf.head(), remainingN));
            }
        }
        if (capacity == 0) {
            return null;
        }

        compositeByteBuf.readerIndex(0);
        compositeByteBuf.writerIndex(capacity).capacity(capacity);
        return compositeByteBuf;
    }

    private final Logger log = LoggerFactory.getLogger(RequestDecoder.class);

    /**
     * @param bufs the source of bytes to decode
     * @return a decoded Request or null if not enough bytes
     */
    private Request tryDecodeOne(ByteBufs bufs) throws MalformedDataException {
        var buf = fromBufs(bufs);
        if (buf == null) {
            return null;
        }

        // check first 6 bytes, http or repl at least 6 bytes
        byte[][] data;
        boolean isHttp = false;
        boolean isRepl = false;
        ReplRequest replRequest = null;
        Map<String, String> httpHeaders = null;
        if (buf.capacity() < 6) {
            if (buf.getByte(buf.readerIndex()) != '*') {
                if (isPotentialShortHttpOrRepl(buf)) {
                    return null;
                }
                throw new IllegalArgumentException("Unexpected short protocol prefix=" + buf.getByte(buf.readerIndex()));
            }
            data = resp.decode(buf);
            if (data == null || hasNullArg(data)) {
                return null;
            }
        } else {
            // check protocol prefix in place, no copy, reader index stays at 0
            var isGet = matchesAt(buf, HttpHeaderBody.GET);
            var isPost = matchesAt(buf, HttpHeaderBody.POST);
            var isPut = matchesAt(buf, HttpHeaderBody.PUT);
            var isDelete = matchesAt(buf, HttpHeaderBody.DELETE);
            isHttp = isGet || isPost || isPut || isDelete;
            isRepl = matchesAt(buf, Repl.PROTOCOL_KEYWORD_BYTES);

            // Parse request based on the protocol type
            if (isHttp) {
                var h = httpHeaderBody;
                h.reset();
                h.feed(buf, buf.readableBytes(), 0);
                if (!h.isFullyRead()) {
                    return null;
                }
                httpHeaders = h.headers();

                if (isGet || isDelete) {
                    // Parse query parameters from the URL
                    var pos = h.url.indexOf("?");
                    if (pos == -1) {
                        data = new byte[1][];
                        data[0] = NO_ARG_CMD_BYTES;
                    } else {
                        var arr = h.url.substring(pos + 1).split("&");
                        data = new byte[arr.length][];
                        for (int i = 0; i < arr.length; i++) {
                            // Velo parses the query positionally. Prometheus can only emit key=value
                            // params, so accept them too: keep only the value part (after the first '=').
                            // Tokens without '=' pass through unchanged (backward compatible).
                            var tok = arr[i];
                            var eq = tok.indexOf('=');
                            if (eq >= 0) {
                                tok = tok.substring(eq + 1);
                            }
                            data[i] = URLDecoder.decode(tok, StandardCharsets.UTF_8)
                                    .getBytes(StandardCharsets.UTF_8);
                        }
                    }
                } else {
                    var body = h.body();
                    if (body == null) {
                        data = new byte[1][];
                        data[0] = NO_ARG_CMD_BYTES;
                    } else {
                        var arr = new String(body, StandardCharsets.UTF_8).split(" ");
                        data = new byte[arr.length][];
                        for (int i = 0; i < arr.length; i++) {
                            data[i] = arr[i].getBytes(StandardCharsets.UTF_8);
                        }
                    }
                }
            } else if (isRepl) {
                replRequest = Repl.decode(buf);
                if (replRequest == null) {
                    return null;
                }
                // slave send repl request is always small
//                assert replRequest.isFullyRead();
                // wait for next time
                if (!replRequest.isFullyRead()) {
                    log.warn("Repl request not fully read, left to read={}, repl type={}", replRequest.leftToRead(), replRequest.getType());
                    return null;
                }
                data = null;
            } else {
                // Fallback to RESP decoding
                data = resp.decode(buf);
                if (data == null || hasNullArg(data)) {
                    return null;
                }
            }
        }

        // Detach any big-string payload slice from the pooled ActiveJ ByteBuf backing array
        // before bufs.skip(consumedN) recycles the buffer back to ByteBufPool.
        BigStringNoMemoryCopy bigStringCopy = null;
        if (!isHttp && !isRepl && resp.bigStringNoMemoryCopy.length != 0) {
            int idx = resp.bigStringNoMemoryCopy.readBufferInDataIndex;
            int off = resp.bigStringNoMemoryCopy.offset;
            int len = resp.bigStringNoMemoryCopy.length;
            data[idx] = Arrays.copyOfRange(data[idx], off, off + len);
            bigStringCopy = resp.bigStringNoMemoryCopy.copy();
            bigStringCopy.offset = 0;
            resp.bigStringNoMemoryCopy.reset();
        }

        // Skip the bytes those were consumed during decoding
        int consumedN = buf.readerIndex();
        bufs.skip(consumedN);

        if (isRepl) {
            var r = new Request(null, false, true);
            r.setReplRequest(replRequest);
            return r;
        }

        var r = new Request(data, isHttp, isRepl);
        r.setHttpHeaders(httpHeaders);
        r.bigStringNoMemoryCopy = bigStringCopy;

        return r;
    }

    /**
     * @param bufs the source of bytes to decode
     * @return a list of decoded Request objects, or {@code null} when no complete request
     * could be decoded yet (signals {@code BinaryChannelSupplier} to wait for more bytes).
     * Returning an empty list instead of {@code null} would make the event loop busy-loop,
     * which is why large values that span multiple TCP reads must return {@code null} here.
     */
    @Override
    public @Nullable ArrayList<Request> tryDecode(ByteBufs bufs) throws MalformedDataException {
        try {
            ArrayList<Request> pipeline = new ArrayList<>();
            var one = tryDecodeOne(bufs);
            while (one != null) {
                pipeline.add(one);
                one = tryDecodeOne(bufs);
            }
            return pipeline.isEmpty() ? null : pipeline;
        } catch (Exception e) {
            throw new MalformedDataException(e);
        }
    }
}
