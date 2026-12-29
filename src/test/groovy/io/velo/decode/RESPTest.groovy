package io.velo.decode

import io.netty.buffer.Unpooled
import spock.lang.Specification

import io.velo.ConfForGlobal

class RESPTest extends Specification {
    def 'test decode normal'() {
        given:
        def resp = new RESP()

        when:
        def getCmdStr = '*2\r\n$3\r\nGET\r\n$5\r\nmykey\r\n'
        def setCmdStr = '*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$7\r\nmyvalue\r\n'
        def cmdStr = '*0\r\n'
        def getCmdData = resp.decode(Unpooled.wrappedBuffer(getCmdStr.bytes))
        def setCmdData = resp.decode(Unpooled.wrappedBuffer(setCmdStr.bytes))
        def cmdData = resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        then:
        getCmdData.length == 2
        getCmdData[0] == 'GET'.bytes
        getCmdData[1] == 'mykey'.bytes
        setCmdData.length == 3
        setCmdData[0] == 'SET'.bytes
        setCmdData[1] == 'mykey'.bytes
        setCmdData[2] == 'myvalue'.bytes
        cmdData.length == 0

        when:
        cmdStr = '+0\r\n'
        boolean exception = false
        try {
            resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception
    }

    def 'test decode not normal'() {
        given:
        def resp = new RESP()

        when:
        def cmdStr = '*2'
        def cmdData = resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        then:
        cmdData == null

        when:
        cmdStr = '*2\rx'
        cmdData = resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        then:
        cmdData == null

        when:
        cmdStr = '*x\r\n'
        boolean exception = false
        try {
            resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        cmdStr = '*-1\r\n'
        exception = false
        try {
            resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        cmdStr = '*12345678901234567890\r\n'
        exception = false
        try {
            resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        cmdStr = '*\r\n'
        exception = false
        try {
            resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        cmdStr = '*a\r\n'
        exception = false
        try {
            resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        cmdStr = '*.\r\n'
        exception = false
        try {
            resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        cmdStr = '*-\r\n'
        exception = false
        try {
            resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        cmdStr = '*-1\r\n'
        exception = false
        try {
            resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        cmdStr = '*2\r\n$3\r\nGET\r\n$5\r\n'
        cmdData = resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        then:
        cmdData != null
        cmdData[0] == 'GET'.bytes
        cmdData[1] == null

        when:
        cmdStr = '*2\r\n$3\r\nGET\r\n'
        cmdData = resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        then:
        cmdData != null
        cmdData[0] == 'GET'.bytes
        cmdData[1] == null

        when:
        cmdStr = '*2\r\n$3\r\nGET\r\n$'
        cmdData = resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        then:
        cmdData != null
        cmdData[0] == 'GET'.bytes
        cmdData[1] == null

        when:
        cmdStr = '*2\r\n$3\r\nGET\r\nx'
        exception = false
        try {
            cmdData = resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        } catch (IllegalArgumentException e) {
            println e.message
            exception = true
        }
        then:
        cmdData != null
        cmdData[0] == 'GET'.bytes
        cmdData[1] == null
        exception

        when:
        cmdStr = '*2\r\n$3\r\nGET\r\n$5'
        cmdData = resp.decode(Unpooled.wrappedBuffer(cmdStr.bytes))
        then:
        cmdData != null
        cmdData[0] == 'GET'.bytes
        cmdData[1] == null

        when:
        cmdData = resp.decode(Unpooled.wrappedBuffer(new byte[0]))
        then:
        cmdData == null

        when:
        exception = false
        try {
            resp.decode(Unpooled.wrappedBuffer(new byte[1]))
        } catch (Exception e) {
            println e.message
            exception = true
        }
        then:
        exception
    }

    def 'test decode big string'() {
        given:
        def resp = new RESP()

        when:
        ConfForGlobal.bigStringNoMemoryCopySize = 10
        def setCmdStr = '*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$15\r\nmyvaluexxxxxxxx\r\n'
        def respBytes = setCmdStr.bytes
        def bb = Unpooled.wrappedBuffer(respBytes)
        bb.readerIndex(0).writerIndex(respBytes.length)
        def cbb = Unpooled.compositeBuffer()
        cbb.addComponent(true, bb)
        def data = resp.decode(cbb)
        then:
        resp.bigStringNoMemoryCopy.length != 0
        data[2] == respBytes

        when:
        resp.bigStringNoMemoryCopy.reset()
        def setExCmdStr = '*4\r\n$5\r\nSETEX\r\n$5\r\nmykey\r\n$5\r\n10000\r\n$15\r\nmyvaluexxxxxxxx\r\n'
        respBytes = setExCmdStr.bytes
        bb = Unpooled.wrappedBuffer(respBytes)
        bb.readerIndex(0).writerIndex(respBytes.length)
        cbb = Unpooled.compositeBuffer()
        cbb.addComponent(true, bb)
        data = resp.decode(cbb)
        then:
        resp.bigStringNoMemoryCopy.length != 0
        data[3] == respBytes

        when:
        // key is too long, just warning
        resp.bigStringNoMemoryCopy.reset()
        def setCmdStr2 = '*3\r\n$3\r\nSET\r\n$15\r\nmykeyxxxxxxxxxx\r\n$7\r\nmyvalue\r\n'
        def respBytes2 = setCmdStr2.bytes
        def bb2 = Unpooled.wrappedBuffer(respBytes2)
        bb2.readerIndex(0).writerIndex(respBytes2.length)
        def cbb2 = Unpooled.compositeBuffer()
        cbb2.addComponent(true, bb2)
        def data2 = resp.decode(cbb2)
        then:
        resp.bigStringNoMemoryCopy.length == 0
        data2[2] == 'myvalue'.bytes

        when:
        // P0 regression: non-zero arrayOffset() must be included in bigStringNoMemoryCopy.offset
        def prefix = 'IGNORED_PREFIX_BYTES'.bytes
        def setVal = 'big_value_payload_12345'
        def setWithPrefixCmd = "*3\r\n\$3\r\nSET\r\n\$5\r\nmykey\r\n\$${setVal.length()}\r\n${setVal}\r\n".bytes
        def backing = new byte[prefix.length + setWithPrefixCmd.length]
        System.arraycopy(prefix, 0, backing, 0, prefix.length)
        System.arraycopy(setWithPrefixCmd, 0, backing, prefix.length, setWithPrefixCmd.length)
        def slicedBb = Unpooled.wrappedBuffer(backing, prefix.length, setWithPrefixCmd.length)
        def cbbOffset = Unpooled.compositeBuffer()
        cbbOffset.addComponent(true, slicedBb)
        def dataOffset = resp.decode(cbbOffset)
        then:
        resp.bigStringNoMemoryCopy.length == setVal.length()
        new String(dataOffset[2], resp.bigStringNoMemoryCopy.offset, resp.bigStringNoMemoryCopy.length) == setVal

        when:
        // P0 regression: incomplete decode after big-string arg must reset bigStringNoMemoryCopy
        def partialSetEx = "*5\r\n\$3\r\nSET\r\n\$5\r\nmykey\r\n\$${setVal.length()}\r\n${setVal}\r\n\$2\r\nEX\r\n".bytes
        def partialCbb = Unpooled.compositeBuffer()
        partialCbb.addComponent(true, Unpooled.wrappedBuffer(partialSetEx))
        def partialData = resp.decode(partialCbb)
        then:
        partialData[4] == null
        resp.bigStringNoMemoryCopy.length == 0

        cleanup:
        ConfForGlobal.bigStringNoMemoryCopySize = 1024 * 256
    }

    def 'test decode malformed bulk string delimiter throws'() {
        given:
        def resp = new RESP()

        when:
        resp.decode(Unpooled.wrappedBuffer('*1\r\n$4\r\nPINGxx'.bytes))

        then:
        thrown(IllegalArgumentException)
    }

    def 'test decode malformed line ending throws'() {
        given:
        def resp = new RESP()

        when:
        resp.decode(Unpooled.wrappedBuffer('*1x\n$4\r\nPING\r\n'.bytes))

        then:
        thrown(IllegalArgumentException)
    }

    def 'test decode oversized positive number throws'() {
        given:
        def resp = new RESP()

        when:
        resp.decode(Unpooled.wrappedBuffer('*4294967297\r\n'.bytes))

        then:
        thrown(IllegalArgumentException)
    }

    def 'test decode negative bulk length throws'() {
        given:
        def resp = new RESP()

        when:
        resp.decode(Unpooled.wrappedBuffer('*1\r\n$-1\r\n'.bytes))

        then:
        thrown(IllegalArgumentException)
    }

    def 'test decode oversized array and bulk length bounds'() {
        given:
        def resp = new RESP()

        when:
        resp.decode(Unpooled.wrappedBuffer('*1048577\r\n'.bytes))
        then:
        thrown(IllegalArgumentException)

        when:
        resp.decode(Unpooled.wrappedBuffer('*1\r\n$2147483647\r\n'.bytes))
        then:
        thrown(IllegalArgumentException)

        when:
        resp.decode(Unpooled.wrappedBuffer('*1\r\n$536870913\r\n'.bytes))
        then:
        thrown(IllegalArgumentException)

        expect:
        new Request(new byte[0][0], false, false).cmd() == ''
        new Request(null, false, true).toString().contains('data.length=0')
    }
}
