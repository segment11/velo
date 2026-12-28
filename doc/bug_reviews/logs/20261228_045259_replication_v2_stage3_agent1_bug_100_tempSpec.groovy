/*
 * TEMP SPEC — bug_100 stage 3 response by AI agent 1 (author).
 * Not a permanent test. A copy is archived under doc/bug_reviews/logs/ next to the evidence log.
 *
 * One feature only: the reviewer's 100.3 verdict says the remaining trigger at HEAD is
 * "registry.closeAll() on a slot that keeps being served" (aborted FAILOVER). Code reading says the
 * ORIGINAL trigger #1 of 100.3 — OneSlot.java:1288 evictStaleSessions(30_000L) after a > 30 s stall of
 * the replica — still mints the fatal code when the replica's long-poll FETCH is parked (the steady
 * state of a caught-up replica), because evictStaleSessions -> onDisconnect -> cancelPendingFetch ->
 * PendingFetch.onCancelled() answers NOT_SERVING "Fetch cancelled", not the RETRYABLE "Unknown
 * session" that bdf9445b added for the un-parked path. This spec asserts the CURRENT behaviour.
 */
package io.velo.repl.v2

import io.activej.config.Config
import io.velo.DictMap
import io.velo.ShardOwner
import io.velo.SnowFlake
import io.velo.persist.OneSlot
import io.velo.repl.v2.DownstreamRegistry.SyncResult
import io.velo.repl.v2.ReplPayloads.ErrorPayload
import io.velo.repl.v2.ReplPayloads.FetchPayload
import spock.lang.Specification
import spock.lang.Subject
import spock.lang.TempDir

import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger

@Subject([DownstreamRegistry, UpstreamSession, OneSlot])
class Bug100Agent1Stage3TempSpec extends Specification {
    static final short SLOT = 0
    static final short SLOT_NUMBER = 1

    @TempDir
    Path tempDir

    // same fixture as the archived agent-2 temp spec / OneSlotTest: the production registry wiring of OneSlot.initFds
    private OneSlot createIsolatedSlot(String name) {
        def persistDir = tempDir.resolve(name).toFile()
        persistDir.mkdirs()
        def oneSlot = new OneSlot(SLOT, SLOT_NUMBER, new SnowFlake(1, 1), persistDir, Config.create())
        oneSlot.initFds()
        oneSlot.setOwner(ShardOwner.forTestThreadId(0, Thread.currentThread().threadId()))
        return oneSlot
    }

    def '100.3 (stage 3) idle eviction of a caught-up replica whose FETCH is parked still answers the fatal NOT_SERVING "Fetch cancelled" at HEAD'() {
        given: 'a still-serving master slot and one caught-up replica long-polling on it (waitMs=1000, so its FETCH is parked)'
        def masterSlot = createIsolatedSlot('f1003evict_master')
        def slaveSlot = createIsolatedSlot('f1003evict_slave')
        def registry = masterSlot.downstreamRegistry
        def masterTimers = new UpstreamSessionTest.FakeTimerScheduler()
        def transport = new UpstreamSessionTest.InMemoryTransport()
        def slaveTimers = new UpstreamSessionTest.FakeTimerScheduler()
        def closedCount = new AtomicInteger(0)
        def replica = new UpstreamSession(
                slaveSlot, SLOT_NUMBER, '127.0.0.1', 7379, '10.0.0.3:1',
                transport, new UpstreamSessionTest.InMemoryCheckpointStore(), slaveTimers,
                778L, DictMap.getInstance(), null, { closedCount.incrementAndGet() },
                1024 * 1024, 1024 * 1024, 1000, 4000L, 64 * 1024L, null)
        def link = new UpstreamSessionTest.InMemoryLink(replica, transport, registry, masterTimers)
        replica.start()
        link.pumpAll()
        assert replica.state() == UpstreamSession.State.STREAMING
        // (run 1 wrongly asserted replica.isCaughtUp() here: in STREAMING no FETCH_BATCH has arrived yet,
        //  the first FETCH being the parked one — pendingFetchCount() below is the proof of the parked state)
        assert registry.sessionCount() == 1
        assert registry.pendingFetchCount() == 1

        when: 'the replica stalls past the 30 s idle timeout (OneSlot.java:1288 -> evictStaleSessions) with the FETCH still parked and its TCP connection open'
        Thread.sleep(5)
        int evicted = registry.evictStaleSessions(0)

        then: 'the session is dropped and the parked FETCH is answered with the FATAL code — not the RETRYABLE "Unknown session" of bdf9445b'
        evicted == 1
        registry.sessionCount() == 0
        registry.pendingFetchCount() == 0
        link.serverToClient.peek().type == ReplMessageType.ERROR
        def err = ErrorPayload.decode(link.serverToClient.peek().payloadBytes)
        err.code() == ReplErrorCode.NOT_SERVING
        err.message() == 'Fetch cancelled'
        masterSlot.isServingSlotForDownstream()
        println "[100.3-stage3] evictStaleSessions -> evicted=${evicted}, parked FETCH answered ERROR(${err.code()}) \"${err.message()}\" while isServingSlotForDownstream=${masterSlot.isServingSlotForDownstream()}"

        when: 'the stalled replica resumes and reads the reply'
        link.pumpAll()

        then: 'it is CLOSED for good — no reconnect is scheduled, onClosed fired, reads are closed'
        replica.state() == UpstreamSession.State.CLOSED
        slaveTimers.activeTimers().isEmpty()
        closedCount.get() == 1
        !slaveSlot.isCanRead()
        println "[100.3-stage3] replica state=${replica.state()} activeTimers=${slaveTimers.activeTimers().size()} onClosed=${closedCount.get()} canRead=${slaveSlot.isCanRead()}"

        when: 'for contrast: a replica that was NOT parked when evicted sends its next FETCH'
        def unknown = registry.handleFetch(778L, new FetchPayload(0L, 4096, 0), null) as SyncResult
        def unknownErr = unknown.reply().payload() as ErrorPayload

        then: 'that un-parked path is RETRYABLE at HEAD (the bug 99.6 half); the parked path above is not'
        unknownErr.code() == ReplErrorCode.RETRYABLE
        println "[100.3-stage3] un-parked path after eviction -> ERROR(${unknownErr.code()}) \"${unknownErr.message()}\""

        cleanup:
        replica.cleanUp()
        registry.cleanUp()
        masterSlot.cleanUp()
        slaveSlot.cleanUp()
    }
}
