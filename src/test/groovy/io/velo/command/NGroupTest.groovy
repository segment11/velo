package io.velo.command

import spock.lang.Specification

import io.velo.BaseCommand
import io.velo.reply.ErrorReply

class NGroupTest extends Specification {
    def _NGroup = new NGroup(null, null, null)

    def 'test parse slot'() {
        given:
        def data2 = new byte[2][]
        int slotNumber = 128

        and:
        data2[1] = 'a'.bytes

        when:
        def sList = _NGroup.parseSlots('nx', data2, slotNumber)
        then:
        sList.size() == 0
    }

    def 'test handle'() {
        given:
        def data1 = new byte[1][]

        def nGroup = new NGroup('incr', data1, null)
        nGroup.from(BaseCommand.mockAGroup())

        when:
        def reply = nGroup.handle()
        then:
        reply instanceof ErrorReply
        (reply as ErrorReply).message == "unknown command 'incr'"
    }
}
