package io.velo.repl

import spock.lang.Specification

class RoleTransitionStateTest extends Specification {
    def 'test durable role transition state round trip and clear'() {
        given:
        def dir = File.createTempDir('velo-role-transition-', '')
        def store = new RoleTransitionState.Store(dir)
        def target = new RoleTransitionState.BinlogTarget(3, 262144L)
        def state = RoleTransitionState.begin(7L, RoleTransitionState.TargetRole.MASTER, '127.0.0.1', 7379,
                [(Short.valueOf((short) 0)): target])
                .withPhase(RoleTransitionState.Phase.PREPARING)
                .withPreparedSlot((short) 0)

        when:
        store.save(state)
        def loaded = store.load()

        then:
        loaded == state
        loaded.binlogTargets()[(short) 0] == target
        loaded.preparedSlots() == [(short) 0] as Set

        when:
        store.clear()

        then:
        store.load() == null

        cleanup:
        dir.deleteDir()
    }

    def 'test role transition updates preserve immutable target and epoch'() {
        given:
        def target = new RoleTransitionState.BinlogTarget(2, 0L)
        def state = RoleTransitionState.begin(11L, RoleTransitionState.TargetRole.SLAVE, 'master', 7380,
                [(Short.valueOf((short) 1)): target])

        when:
        def updated = state.withPreparedSlot((short) 1).withCommittedSlot((short) 1)
                .withPhase(RoleTransitionState.Phase.COMMITTING)

        then:
        updated.epoch() == 11L
        updated.binlogTargets()[(short) 1] == target
        updated.preparedSlots() == [(short) 1] as Set
        updated.committedSlots() == [(short) 1] as Set
        state.preparedSlots().empty
        state.committedSlots().empty
    }

    def 'test corrupt role transition state fails closed'() {
        given:
        def dir = File.createTempDir('velo-role-transition-', '')
        new File(dir, RoleTransitionState.Store.FILE_NAME).text = '{broken'

        when:
        new RoleTransitionState.Store(dir).load()

        then:
        thrown(IOException)

        cleanup:
        dir.deleteDir()
    }

    def 'test the prior role is persisted with the transition, survives every update, and an older state file without it still loads'() {
        given:
        def dir = File.createTempDir('velo-role-transition-', '')
        def store = new RoleTransitionState.Store(dir)
        def prior = new RoleTransitionState.PriorRole(RoleTransitionState.TargetRole.SLAVE, '10.0.0.10', 7379)
        def state = RoleTransitionState.begin(3L, RoleTransitionState.TargetRole.MASTER, '', 0, [:], prior)

        when:
        def updated = state.withPreparedSlot((short) 1).withCommittedSlot((short) 1).withPhase(RoleTransitionState.Phase.COMMITTING)
        store.save(updated.withError(RoleTransitionState.Phase.ABORTED, 'boom'))
        def loaded = store.load()

        then:
        updated.priorRole() == prior
        loaded.priorRole() == prior
        loaded.phase() == RoleTransitionState.Phase.ABORTED
        RoleTransitionState.begin(4L, RoleTransitionState.TargetRole.MASTER, '', 0, [:]).priorRole() == null

        when: 'a state file written by an older build carries no priorRole'
        new File(dir, RoleTransitionState.Store.FILE_NAME).text =
                '{"epoch":9,"targetRole":"SLAVE","phase":"PREPARING","upstreamHost":"h","upstreamPort":1,"binlogTargets":{},"preparedSlots":[1],"committedSlots":[],"error":null}'

        then: 'it still loads, with nothing recorded to restore'
        def old = store.load()
        old.epoch() == 9L
        old.priorRole() == null
        old.preparedSlots() == [(short) 1] as Set

        cleanup:
        dir.deleteDir()
    }
}
