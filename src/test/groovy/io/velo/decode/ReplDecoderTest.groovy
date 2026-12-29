package io.velo.decode

import java.nio.ByteBuffer

import io.activej.bytebuf.ByteBuf
import io.activej.bytebuf.ByteBufs
import io.activej.common.exception.MalformedDataException
import spock.lang.Specification

import io.velo.repl.Repl
import io.velo.repl.v2.ReplMessageType
import io.velo.repl.v2.ReplPayloads

class ReplDecoderTest extends Specification {
    def 'test decode'() {
        given:
        def decoder = new ReplDecoder()

        when:
        // fully read
        def hello = new ReplPayloads.HelloPayload((short) 1, 1024, '127.0.0.1:7379', 0L, 0L)
        def buf = Repl.buffer(7L, (short) 0, ReplMessageType.HELLO, hello)
        def bufs = new ByteBufs(1)
        bufs.add(buf)
        def requestList = decoder.tryDecode(bufs)
        then:
        requestList.size() == 1
        requestList[0].sessionId == 7L
        requestList[0].slot == 0
        requestList[0].type == ReplMessageType.HELLO
        requestList[0].data.length == hello.encodeLength()
        decoder.toFullyReadRequest == null

        when:
        // data not ready
        def buf2 = ByteBuf.wrapForReading(
                'X-REPLx'.bytes
        )
        def bufs2 = new ByteBufs(1)
        bufs2.add(buf2)
        def requestList2 = decoder.tryDecode(bufs2)
        then:
        requestList2 == null

        when:
        // 21 is header
        def bb = new byte[21 + 10]
        def buffer = ByteBuffer.wrap(bb)
        buffer.put('X-REPL'.bytes)
        buffer.putLong(0L)
        buffer.putShort((short) 0)
        buffer.put(ReplMessageType.FETCH_BATCH.code)
        // expect data length 20
        buffer.putInt(20)
        buf2 = ByteBuf.wrapForReading(bb)
        bufs2 = new ByteBufs(1)
        bufs2.add(buf2)
        requestList2 = decoder.tryDecode(bufs2)
        then:
        // not fully read, left 10 need read
        requestList2 == null
        decoder.toFullyReadRequest != null

        when:
        def bb2 = new byte[5]
        buf2 = ByteBuf.wrapForReading(bb2)
        bufs2 = new ByteBufs(1)
        bufs2.add(buf2)
        // read left 5 bytes
        requestList2 = decoder.tryDecode(bufs2)
        then:
        requestList2 == null
        decoder.toFullyReadRequest != null

        when:
        def bb3 = new byte[5]
        buf2 = ByteBuf.wrapForReading(bb3)
        bufs2 = new ByteBufs(1)
        bufs2.add(buf2)
        // read left 5 bytes
        requestList2 = decoder.tryDecode(bufs2)
        then:
        requestList2.size() == 1
        requestList2[0].data.length == 20
        requestList2[0].fullyRead
        decoder.toFullyReadRequest == null
    }

    def 'test decode unknown repl type throws'() {
        given:
        def decoder = new ReplDecoder()
        def bb = new byte[21 + 1]
        def buffer = ByteBuffer.wrap(bb)
        buffer.put('X-REPL'.bytes)
        buffer.putLong(0L)
        buffer.putShort((short) 0)
        buffer.put((byte) 127)
        buffer.putInt(1)
        buffer.put((byte) 1)
        def bufs = new ByteBufs(1)
        bufs.add(ByteBuf.wrapForReading(bb))

        when:
        decoder.tryDecode(bufs)

        then:
        thrown(MalformedDataException)
    }

    def 'test decode invalid repl keyword throws'() {
        given:
        def decoder = new ReplDecoder()
        def bb = new byte[21 + 1]
        def buffer = ByteBuffer.wrap(bb)
        buffer.put('Y-REPL'.bytes)
        buffer.putLong(0L)
        buffer.putShort((short) 0)
        buffer.put(ReplMessageType.HELLO.code)
        buffer.putInt(1)
        buffer.put((byte) 1)
        def bufs = new ByteBufs(1)
        bufs.add(ByteBuf.wrapForReading(bb))

        when:
        decoder.tryDecode(bufs)

        then:
        thrown(MalformedDataException)
    }

    def 'test decode negative repl content length throws'() {
        given:
        def decoder = new ReplDecoder()
        def bb = new byte[21]
        def buffer = ByteBuffer.wrap(bb)
        buffer.put('X-REPL'.bytes)
        buffer.putLong(0L)
        buffer.putShort((short) 0)
        buffer.put(ReplMessageType.HELLO.code)
        buffer.putInt(-1)
        def bufs = new ByteBufs(1)
        bufs.add(ByteBuf.wrapForReading(bb))

        when:
        decoder.tryDecode(bufs)

        then:
        thrown(MalformedDataException)
    }

    def 'test decode header only positive repl content length waits for body'() {
        given:
        def decoder = new ReplDecoder()
        def bb = new byte[Repl.HEADER_LENGTH]
        def buffer = ByteBuffer.wrap(bb)
        buffer.put('X-REPL'.bytes)
        buffer.putLong(0L)
        buffer.putShort((short) 0)
        buffer.put(ReplMessageType.HELLO.code)
        buffer.putInt(3)
        def bufs = new ByteBufs(1)
        bufs.add(ByteBuf.wrapForReading(bb))

        when:
        def requestList = decoder.tryDecode(bufs)

        then:
        requestList == null
        decoder.toFullyReadRequest != null
        decoder.toFullyReadRequest.leftToRead() == 3
    }

    def 'test decode zero length bye frame succeeds'() {
        given:
        def decoder = new ReplDecoder()
        def buf = Repl.buffer(9L, (short) 0, ReplMessageType.BYE, ReplPayloads.ByePayload.INSTANCE)
        def bufs = new ByteBufs(1)
        bufs.add(buf)

        when:
        def requestList = decoder.tryDecode(bufs)

        then:
        requestList.size() == 1
        requestList[0].sessionId == 9L
        requestList[0].type == ReplMessageType.BYE
        requestList[0].data.length == 0
        requestList[0].fullyRead
    }
}
