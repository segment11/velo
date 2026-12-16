package io.velo.repl.v2

import io.activej.eventloop.Eventloop
import io.velo.ConfForGlobal
import io.velo.ConfForSlot
import io.velo.HostAndPort
import io.velo.persist.Consts
import io.velo.persist.LocalPersist
import io.velo.persist.LocalPersistTest
import io.velo.repl.RoleTransitionState
import spock.lang.Specification

import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

class LocalPersistSlotRoleOperationsTest extends Specification {
    final short slot0 = 0
    final short slot1 = 1

}
