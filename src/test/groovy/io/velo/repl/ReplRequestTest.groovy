package io.velo.repl

import io.activej.bytebuf.ByteBuf
import spock.lang.Specification

import io.velo.repl.v2.ReplMessageType

class ReplRequestTest extends Specification {
    final short slot = 0

    def 'test all'() {
        given:
        def req = new ReplRequest(1L, slot, ReplMessageType.HELLO, new byte[10], 20)

        expect:
        req.sessionId == 1L
        req.slot == slot
        req.type == ReplMessageType.HELLO
        req.data.length == 10
        !req.fullyRead
        req.leftToRead() == 10

        when:
        req.nextRead(ByteBuf.wrapForReading(new byte[10]), 10)
        then:
        req.fullyRead

        when:
        req.sessionId = 2L
        req.slot = (short) 1
        req.type = ReplMessageType.FETCH
        req.data = new byte[20]
        then:
        req.sessionId == 2L
        req.slot == (short) 1
        req.type == ReplMessageType.FETCH
        req.fullyRead

        when:
        def req2 = req.copyShadow()
        then:
        req2.fullyRead
        req2.sessionId == 2L
    }

    def 'test zero expected length is valid'() {
        when:
        def req = new ReplRequest(1L, slot, ReplMessageType.BYE, new byte[0], 0)

        then:
        req.fullyRead
        req.leftToRead() == 0
        req.data.length == 0
    }

    def 'test constructor rejects negative expected length or data longer than expected length'() {
        when:
        new ReplRequest(1L, slot, ReplMessageType.HELLO, new byte[0], -1)
        then:
        thrown(IllegalArgumentException)

        when:
        new ReplRequest(1L, slot, ReplMessageType.HELLO, new byte[11], 10)
        then:
        thrown(IllegalArgumentException)
    }

    def 'test next read rejects non positive length'() {
        given:
        def req = new ReplRequest(1L, slot, ReplMessageType.HELLO, new byte[5], 10)

        when:
        req.nextRead(ByteBuf.wrapForReading(new byte[1]), 0)

        then:
        thrown(IllegalArgumentException)
    }

    def 'test next read rejects overflow beyond expected length'() {
        given:
        def req = new ReplRequest(1L, slot, ReplMessageType.HELLO, new byte[5], 10)

        when:
        req.nextRead(ByteBuf.wrapForReading(new byte[6]), 6)

        then:
        thrown(IllegalArgumentException)
    }

    def 'test partial request preallocates and reuses backing array'() {
        given:
        def req = new ReplRequest(1L, slot, ReplMessageType.HELLO, [1, 2, 3] as byte[], 5)
        def dataRef = req.rawData

        expect:
        req.leftToRead() == 2
        dataRef.length == 5

        when:
        req.nextRead(ByteBuf.wrapForReading([4, 5] as byte[]), 2)

        then:
        req.fullyRead
        req.rawData.is(dataRef)
        req.data == [1, 2, 3, 4, 5] as byte[]
    }
}
