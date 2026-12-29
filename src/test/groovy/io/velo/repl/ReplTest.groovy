package io.velo.repl

import java.nio.ByteBuffer

import io.netty.buffer.Unpooled
import spock.lang.Specification

import io.velo.repl.v2.ReplErrorCode
import io.velo.repl.v2.ReplMessageType
import io.velo.repl.v2.ReplPayloads

class ReplTest extends Specification {
    def 'test all'() {
        given:
        final short slot = 0
        final long sessionId = 12345L

        when:
        def hello = new ReplPayloads.HelloPayload((short) 1, 1024, 'localhost:6380', 0L, 0L)
        def reply = Repl.reply(sessionId, slot, ReplMessageType.HELLO, hello)
        then:
        reply.isMessageType(ReplMessageType.HELLO)
        !reply.isMessageType(ReplMessageType.HI)
        !reply.isEmpty()
        reply.buffer().limit() == Repl.HEADER_LENGTH + hello.encodeLength()
        !Repl.emptyReply().isMessageType(ReplMessageType.HI)
        Repl.emptyReply().isEmpty()
        Repl.emptyReply().buffer().readRemaining() == 0

        when:
        def helloBytes = reply.buffer().array()
        def nettyBuf = Unpooled.wrappedBuffer(helloBytes)
        def request = Repl.decode(nettyBuf)
        then:
        request.isFullyRead()
        request.sessionId == sessionId
        request.slot == slot
        request.type == ReplMessageType.HELLO
        request.data.length == hello.encodeLength()
        ReplPayloads.HelloPayload.decode(request.data) == hello

        when:
        def hi = new ReplPayloads.HiPayload(ReplPayloads.HiMode.INCREMENTAL, 99L, 10L, 20L, false, true)
        def reply2 = Repl.reply(sessionId, slot, ReplMessageType.HI, hi)
        def hiBytes = reply2.buffer().array()
        def request2 = Repl.decode(Unpooled.wrappedBuffer(hiBytes))
        then:
        request2.isFullyRead()
        request2.sessionId == sessionId
        request2.slot == slot
        request2.type == ReplMessageType.HI
        ReplPayloads.HiPayload.decode(request2.data) == hi

        when: 'negative slot in header throws'
        helloBytes[Repl.PROTOCOL_KEYWORD_BYTES.length + 8] = -1
        nettyBuf.readerIndex(0)
        Repl.decode(nettyBuf)
        then:
        thrown(IllegalArgumentException)

        when: 'unknown opcode in header throws'
        ByteBuffer.wrap(helloBytes).putShort(Repl.PROTOCOL_KEYWORD_BYTES.length + 8, (short) 0)
        helloBytes[Repl.PROTOCOL_KEYWORD_BYTES.length + 8 + 2] = (byte) -10
        nettyBuf.readerIndex(0)
        Repl.decode(nettyBuf)
        then:
        thrown(IllegalArgumentException)

        when: '1 byte less than full data returns partial request'
        helloBytes[Repl.PROTOCOL_KEYWORD_BYTES.length + 8 + 2] = ReplMessageType.HELLO.code
        def lessBytes = new byte[helloBytes.length - 1]
        System.arraycopy(helloBytes, 0, lessBytes, 0, lessBytes.length)
        request = Repl.decode(Unpooled.wrappedBuffer(lessBytes))
        then:
        request != null
        !request.fullyRead
        request.leftToRead() == 1

        when: 'fewer than HEADER_LENGTH bytes returns null'
        def data2 = Repl.decode(Unpooled.wrappedBuffer(new byte[1]))
        then:
        data2 == null

        when: 'ReplReplyFromBytes encodes non-empty and empty slices'
        def fromBytes = new Repl.ReplReplyFromBytes(1L, (short) 0, ReplMessageType.FETCH_BATCH, new byte[10], 5, 5)
        def emptyFromBytes = new Repl.ReplReplyFromBytes(1L, (short) 0, ReplMessageType.BYE, new byte[0], 0, 0)
        then:
        fromBytes.buffer().limit() == Repl.HEADER_LENGTH + 5
        emptyFromBytes.buffer().limit() == Repl.HEADER_LENGTH
    }

    def 'test buffer rejects null type or content'() {
        when:
        Repl.buffer(1L, (short) 0, null, ReplPayloads.ByePayload.INSTANCE)
        then:
        thrown(IllegalArgumentException)

        when:
        Repl.buffer(1L, (short) 0, ReplMessageType.BYE, null)
        then:
        thrown(IllegalArgumentException)
    }

    def 'test decode invalid protocol keyword throws'() {
        given:
        def hello = new ReplPayloads.HelloPayload((short) 1, 1024, 'localhost:6380', 0L, 0L)
        def bytes = Repl.buffer(0L, (short) 0, ReplMessageType.HELLO, hello).array()
        bytes[0] = 'Y'.bytes[0]
        def nettyBuf = Unpooled.wrappedBuffer(bytes)

        when:
        Repl.decode(nettyBuf)

        then:
        thrown(IllegalArgumentException)
    }

    def 'test decode zero length payload succeeds for bye frame'() {
        given:
        def buf = Repl.buffer(7L, (short) 0, ReplMessageType.BYE, ReplPayloads.ByePayload.INSTANCE)
        def nettyBuf = Unpooled.wrappedBuffer(buf.array())

        when:
        def request = Repl.decode(nettyBuf)

        then:
        request != null
        request.fullyRead
        request.sessionId == 7L
        request.slot == (short) 0
        request.type == ReplMessageType.BYE
        request.data.length == 0
    }

    def 'test decode header only positive repl content length returns partial request'() {
        given:
        def bb = new byte[Repl.HEADER_LENGTH]
        def buffer = ByteBuffer.wrap(bb)
        buffer.put('X-REPL'.bytes)
        buffer.putLong(0L)
        buffer.putShort((short) 0)
        buffer.put(ReplMessageType.HELLO.code)
        buffer.putInt(3)
        def nettyBuf = Unpooled.wrappedBuffer(bb)

        when:
        def request = Repl.decode(nettyBuf)

        then:
        request != null
        !request.fullyRead
        request.leftToRead() == 3
        request.data.length == 0
    }

    def 'test decode negative or oversized repl content length throws'() {
        given:
        def negBytes = new byte[Repl.HEADER_LENGTH]
        def negBuf = ByteBuffer.wrap(negBytes)
        negBuf.put('X-REPL'.bytes)
        negBuf.putLong(0L)
        negBuf.putShort((short) 0)
        negBuf.put(ReplMessageType.HELLO.code)
        negBuf.putInt(-1)

        when:
        Repl.decode(Unpooled.wrappedBuffer(negBytes))
        then:
        thrown(IllegalArgumentException)

        when:
        def overBytes = new byte[Repl.HEADER_LENGTH]
        def overBuf = ByteBuffer.wrap(overBytes)
        overBuf.put('X-REPL'.bytes)
        overBuf.putLong(0L)
        overBuf.putShort((short) 0)
        overBuf.put(ReplMessageType.HELLO.code)
        overBuf.putInt(Repl.MAX_CONTENT_LENGTH + 1)
        Repl.decode(Unpooled.wrappedBuffer(overBytes))
        then:
        thrown(IllegalArgumentException)
    }

    def 'test error reply encodes structured error payload with utf8 message'() {
        given:
        final short slot = 0
        final long sessionId = 42L

        when:
        def errorReply = Repl.error(sessionId, slot, ReplErrorCode.INTERNAL, '你好')
        def nullErrorReply = Repl.error(sessionId, slot, ReplErrorCode.NOT_SERVING, null)
        def decoded1 = Repl.decode(Unpooled.wrappedBuffer(errorReply.buffer().array()))
        def decoded2 = Repl.decode(Unpooled.wrappedBuffer(nullErrorReply.buffer().array()))
        def payload1 = ReplPayloads.ErrorPayload.decode(decoded1.data)
        def payload2 = ReplPayloads.ErrorPayload.decode(decoded2.data)

        then:
        decoded1.type == ReplMessageType.ERROR
        payload1.code() == ReplErrorCode.INTERNAL
        payload1.message() == '你好'
        decoded2.type == ReplMessageType.ERROR
        payload2.code() == ReplErrorCode.NOT_SERVING
        payload2.message() == ''
    }
}
