package io.velo.decode

import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.acl.AclUsers
import io.velo.acl.RCmd
import io.velo.acl.U
import io.velo.repl.ReplRequest
import io.velo.repl.v2.ReplMessageType

class RequestTest extends Specification {
    def 'test all'() {
        given:
        def data3 = new byte[3][]
        data3[0] = 'SET'.bytes
        data3[1] = 'key'.bytes
        data3[2] = 'value'.bytes

        def request = new Request(data3, false, false)
        request.slotNumber = 1
        request.u = U.INIT_DEFAULT_U

        request.bigStringNoMemoryCopy == null

        expect:
        request.data.length == 3
        !request.isHttp()
        !request.isRepl()
        request.u == U.INIT_DEFAULT_U

        request.cmd() == 'set'
        request.cmd() == 'set'
        request.singleSlot == Request.SLOT_CAN_HANDLE_BY_ANY_WORKER
        request.slotNumber == 1

        println request.toString()

        when:
        request.slotWithKeyHashList = [BaseCommand.slot('key'.bytes, 1)]
        then:
        request.slotWithKeyHashList.size() == 1
        request.singleSlot == request.slotWithKeyHashList[0].slot()

        when:
        request.slotWithKeyHashList = []
        then:
        request.singleSlot == Request.SLOT_CAN_HANDLE_BY_ANY_WORKER

        when:
        AclUsers.instance.initForTest()
        AclUsers.instance.upInsert('default') { u ->
            u.addRCmd(true, RCmd.fromLiteral('+*'))
        }
        then:
        request.isAclCheckOk()

        when:
        request.u = null
        then:
        request.isAclCheckOk() == U.CheckCmdAndKeyResult.FALSE_WHEN_CHECK_CMD

        when:
        def requestRepl = new Request(null, false, true)
        requestRepl.replRequest = new ReplRequest(1L, (short) 0, ReplMessageType.HELLO, new byte[0], 10)
        then:
        requestRepl.isRepl()
        requestRepl.replRequest != null
        requestRepl.singleSlot == 0
        requestRepl.cmd() == Request.REPL_AS_CMD

        when:
        data3[0] = 'MGET'.bytes
        data3[1] = 'key1'.bytes
        data3[2] = 'key2'.bytes
        def request2 = new Request(data3, true, false)
        request2.slotNumber = 2
        request2.slotWithKeyHashList = [
                BaseCommand.slot('key1'.bytes, 2),
                BaseCommand.slot('key2'.bytes, 2)
        ]
        def isMultiSlot = request2.slotWithKeyHashList.collect { it.slot() }.unique().size() > 1
        request2.setCrossRequestWorker(isMultiSlot)
        then:
        request2.isCrossRequestWorker() == isMultiSlot
        request2.singleSlot == request2.slotWithKeyHashList[0].slot()

        when:
        def data1 = new byte[1][]
        def httpRequest = new Request(data1, true, false)
        then:
        httpRequest.isHttp()
        httpRequest.getHttpHeader('key') == null

        when:
        httpRequest.httpHeaders = [:]
        then:
        httpRequest.getHttpHeader('key') == null

        when:
        httpRequest.httpHeaders = ['key': 'value']
        then:
        httpRequest.getHttpHeader('key') == 'value'
    }

    def 'test cmd uses locale root'() {
        given:
        def previous = Locale.getDefault()
        Locale.setDefault(Locale.forLanguageTag('tr-TR'))
        def data = new byte[1][]
        data[0] = 'INFO'.bytes
        def request = new Request(data, false, false)

        when:
        def cmd = request.cmd()

        then:
        cmd == 'info'

        cleanup:
        Locale.setDefault(previous)
    }

    def 'test record wait unsatisfiable slot collects the slots a wait found unsatisfiable'() {
        given: 'the request of a WAIT'
        def request = new Request(['wait'.bytes, '1'.bytes, '0'.bytes] as byte[][], false, false)

        expect: 'nothing is recorded unless the WAIT found such a slot, and no list is allocated then'
        request.waitUnsatisfiableSlots() == null

        when: 'the WAIT found slot 1 released and slot 0 as slave'
        request.recordWaitUnsatisfiableSlot((short) 1)
        request.recordWaitUnsatisfiableSlot((short) 0)

        then: 'every such slot is kept, in the order met'
        request.waitUnsatisfiableSlots() == [(short) 1, (short) 0]
    }
}
