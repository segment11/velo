package io.velo

import java.lang.reflect.Modifier

import spock.lang.Specification

class DebugTest extends Specification {
    def 'test all'() {
        given:
        def d = Debug.instance

        expect:
        !d.logCmd
        !d.logTrainDict
        !d.logRestore

        and: 'the log switches are written by manage on one slot worker and read on net workers and other slot workers, so they must be volatile'
        Modifier.isVolatile(Debug.getDeclaredField('logCmd').modifiers)
        Modifier.isVolatile(Debug.getDeclaredField('logTrainDict').modifiers)
        Modifier.isVolatile(Debug.getDeclaredField('logRestore').modifiers)
    }
}
