package io.velo

import io.activej.async.callback.AsyncComputation
import io.activej.bytebuf.ByteBuf
import io.activej.common.function.SupplierEx
import io.activej.eventloop.Eventloop
import io.activej.net.socket.tcp.TcpSocket
import io.velo.command.BlockingList
import io.velo.command.BlockingZSet
import io.velo.persist.BigStringFiles
import io.velo.MultiWorkerTestHarness
import io.velo.BaseCommand
import io.velo.persist.LocalPersist
import io.velo.persist.OneSlot
import io.velo.repl.v2.BigStringStaging
import io.velo.repl.v2.DownstreamRegistry
import io.velo.repl.v2.ReplPayloads
import io.velo.repl.v2.SeqBinlog
import io.velo.repl.v2.UpstreamSession
import io.velo.repl.v2.UpstreamTransport
import io.velo.reply.BulkReply
import spock.lang.Specification

import java.nio.channels.SocketChannel
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

class SocketInspectorTest extends Specification {
    static TcpSocket mockTcpSocket(Eventloop eventloop = null, int port = 46379) {
        def socket = TcpSocket.wrapChannel(eventloop, SocketChannel.open(),
                new InetSocketAddress('localhost', port), null)
        SocketInspector.createUserDataIfNotSet(socket)
        return socket
    }

    def 'test base'() {
        given:
        def socket = mockTcpSocket()
        SocketInspector.createUserDataIfNotSet(socket)
        SocketInspector.updateLastSendCommand(socket, "", 1)
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn((short) 0, 1L)

        expect:
        !SocketInspector.isResp3(null)
        !SocketInspector.isResp3(socket)
        !SocketInspector.isConnectionReadonly(null)
        !SocketInspector.isConnectionReadonly(socket)
        SocketInspector.getAuthUser(null) == null
        SocketInspector.getAuthUser(socket) == null

        when:
        SocketInspector.clearUserData(socket)
        SocketInspector.setResp3(socket, true)
        SocketInspector.setResp3(socket, true)
        then:
        SocketInspector.isResp3(socket)

        when:
        SocketInspector.clearUserData(socket)
        SocketInspector.setResp3(socket, false)
        SocketInspector.setResp3(socket, false)
        then:
        !SocketInspector.isResp3(socket)

        when:
        SocketInspector.clearUserData(socket)
        SocketInspector.setConnectionReadonly(socket, true)
        SocketInspector.setConnectionReadonly(socket, true)
        then:
        SocketInspector.isConnectionReadonly(socket)

        when:
        SocketInspector.clearUserData(socket)
        SocketInspector.setConnectionReadonly(socket, false)
        SocketInspector.setConnectionReadonly(socket, false)
        then:
        !SocketInspector.isConnectionReadonly(socket)

        when:
        SocketInspector.clearUserData(socket)
        SocketInspector.setAuthUser(socket, 'default')
        SocketInspector.setAuthUser(socket, 'default')
        then:
        SocketInspector.getAuthUser(socket) == 'default'

        when:
        def veloUserData = SocketInspector.createUserDataIfNotSet(socket)
        veloUserData.clientName = 'test_client'
        def clientInfo = SocketInspector.getClientInfo(socket)
        then:
        clientInfo != null

        // ----- new isSubscribed(): null-safe and reports false on an empty inspector -----
        def inspector = new SocketInspector()
        !inspector.isSubscribed(socket)
        !inspector.isSubscribed(null)
    }

    def 'test the blocking list move delivery attributes to the waiter socket inline and via net worker hop'() {
        given: 'a waiter socket whose user data has no net worker loop — the spec mock shape'
        def inlineSocket = mockTcpSocket()
        short slotZero = 0
        short slotOne = 1

        when: 'an attribution is applied inline'
        def inlineRan = new AtomicReference<Boolean>(false)
        def inlineTableWhenRan = new AtomicReference<Map<Short, Long>>()
        SocketInspector.applyWriteAttributionOnNetWorker(inlineSocket, (short) 0, 7L, {
            inlineTableWhenRan.set(SocketInspector.createUserDataIfNotSet(inlineSocket).getLastLsnBySlot())
            inlineRan.set(true)
        } as Runnable)

        then: 'the table is written before the follow-up runs'
        inlineRan.get()
        inlineTableWhenRan.get() == [(slotZero): 7L]
        SocketInspector.createUserDataIfNotSet(inlineSocket).getLastLsnBySlot() == [(slotZero): 7L]

        and: 'a waiter socket bound to a real, running net worker loop through onConnect'
        def loop = Eventloop.builder().withThreadName('test-attribution-net-worker').withIdleInterval(Duration.ofMillis(10)).build()
        loop.keepAlive(true)
        def loopThread = new Thread({ loop.run() }, 'test-attribution-net-worker')
        loopThread.start()
        def inspector = new SocketInspector(1, 1)
        inspector.initByNetWorkerEventloopArray([loop] as Eventloop[], [loop] as Eventloop[])
        def hopSocket = mockTcpSocket()
        def connected = new CountDownLatch(1)
        loop.execute {
            inspector.onConnect(hopSocket)
            connected.countDown()
        }
        connected.await(5, TimeUnit.SECONDS)

        and: 'the net worker loop is held busy, so whatever is posted to it stays queued'
        def loopHeld = new CountDownLatch(1)
        def releaseLoop = new CountDownLatch(1)
        loop.execute {
            loopHeld.countDown()
            releaseLoop.await(5, TimeUnit.SECONDS)
        }
        loopHeld.await(5, TimeUnit.SECONDS)

        when: 'it is attributed from a foreign thread'
        def hopRan = new AtomicReference<Boolean>(false)
        def hopTableWhenRan = new AtomicReference<Map<Short, Long>>()
        def hopThread = new AtomicReference<Thread>()
        def attributed = new CountDownLatch(1)
        Thread.start {
            SocketInspector.applyWriteAttributionOnNetWorker(hopSocket, (short) 0, 9L, {
                hopTableWhenRan.set(SocketInspector.createUserDataIfNotSet(hopSocket).getLastLsnBySlot())
                hopThread.set(Thread.currentThread())
                hopRan.set(true)
            } as Runnable)
            attributed.countDown()
        }
        attributed.await(5, TimeUnit.SECONDS)

        then: 'nothing is written yet: the work was posted to the net worker loop, which has not run it'
        !hopRan.get()
        SocketInspector.createUserDataIfNotSet(hopSocket).getLastLsnBySlot().isEmpty()

        when: 'the net worker loop is released and drains — a later task on it runs after the posted attribution'
        def drained = new CountDownLatch(1)
        loop.execute { drained.countDown() }
        releaseLoop.countDown()
        drained.await(5, TimeUnit.SECONDS)

        then: 'recordLastLsn ran on the net worker, strictly before the follow-up completed'
        hopRan.get()
        hopTableWhenRan.get() == [(slotZero): 9L]
        SocketInspector.createUserDataIfNotSet(hopSocket).getLastLsnBySlot() == [(slotZero): 9L]
        hopThread.get() == loopThread

        when: 'the same socket is attributed from the net worker loop itself'
        def onLoopRan = new AtomicReference<Boolean>(false)
        def onLoopTableWhenRan = new AtomicReference<Map<Short, Long>>()
        def onLoopDone = new CountDownLatch(1)
        loop.execute {
            SocketInspector.applyWriteAttributionOnNetWorker(hopSocket, (short) 0, 11L, {
                onLoopTableWhenRan.set(SocketInspector.createUserDataIfNotSet(hopSocket).getLastLsnBySlot())
                onLoopRan.set(true)
            } as Runnable)
            onLoopDone.countDown()
        }
        onLoopDone.await(5, TimeUnit.SECONDS)

        then: 'it runs inline on the loop thread'
        onLoopRan.get()
        onLoopTableWhenRan.get() == [(slotZero): 11L]

        when: 'a null socket or a zero lsn is a no-op that still runs the follow-up'
        def nullRan = new AtomicReference<Boolean>(false)
        SocketInspector.applyWriteAttributionOnNetWorker(null, (short) 0, 1L, { nullRan.set(true) } as Runnable)
        def zeroRan = new AtomicReference<Boolean>(false)
        SocketInspector.applyWriteAttributionOnNetWorker(inlineSocket, (short) 0, 0L, { zeroRan.set(true) } as Runnable)

        then:
        nullRan.get()
        zeroRan.get()
        SocketInspector.createUserDataIfNotSet(inlineSocket).getLastLsnBySlot() == [(slotZero): 7L]

        when: 'the 3-arg form records without a follow-up'
        SocketInspector.applyWriteAttributionOnNetWorker(inlineSocket, (short) 1, 3L)

        then:
        SocketInspector.createUserDataIfNotSet(inlineSocket).getLastLsnBySlot() == [(slotZero): 7L, (slotOne): 3L]

        when: 'the socket carries no user data at all'
        def bareSocket = TcpSocket.wrapChannel(null, SocketChannel.open(), new InetSocketAddress('localhost', 46379), null)
        def bareRan = new AtomicReference<Boolean>(false)
        SocketInspector.applyWriteAttributionOnNetWorker(bareSocket, (short) 0, 1L, { bareRan.set(true) } as Runnable)

        then: 'nothing can be recorded, but the follow-up still runs'
        bareRan.get()

        cleanup:
        releaseLoop?.countDown()
        loop?.breakEventloop()
        loopThread?.join(3000)
    }

    def 'test recordLastLsn keeps the highest lsn of every slot'() {
        given:
        def socket = mockTcpSocket()

        when: 'the same slot is written twice and the second write has a lower lsn'
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn((short) 1, 100L)
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn((short) 1, 50L)
        SocketInspector.createUserDataIfNotSet(socket).recordLastLsn((short) 2, 200L)

        then: 'the per slot table holds the highest lsn of every slot'
        def table = SocketInspector.createUserDataIfNotSet(socket).getLastLsnBySlot()
        table.size() == 2
        table.get((short) 1) == 100L
        table.get((short) 2) == 200L

        when: 'the recorded writes are answered by a wait reply'
        SocketInspector.createUserDataIfNotSet(socket).clearLastLsnBySlot()

        then:
        SocketInspector.createUserDataIfNotSet(socket).getLastLsnBySlot() == [:]

        when: 'there is no socket to attribute the write to'
        SocketInspector.applyWriteAttributionOnNetWorker(null, (short) 0, 1L)

        then: 'the write is ignored'
        noExceptionThrown()
    }

    def 'test isSubscribed'() {
        given:
        def inspector = new SocketInspector()
        def subscribedSocket = mockTcpSocket()
        def otherSocket = mockTcpSocket()

        // subscribe() needs at least one net-worker eventloop to register the socket,
        // otherwise it short-circuits and never adds the socket to the subscription map.
        def netWorkerEventloop = Eventloop.builder()
                .withThreadName('is-subscribed-test')
                .withIdleInterval(Duration.ofMillis(50))
                .build()
        netWorkerEventloop.keepAlive(true)
        Thread.start { netWorkerEventloop.run() }
        Thread.sleep(200)
        inspector.initByNetWorkerEventloopArray([netWorkerEventloop] as Eventloop[], [netWorkerEventloop] as Eventloop[])

        expect: 'empty inspector has no subscribers'
        !inspector.isSubscribed(subscribedSocket)
        !inspector.isSubscribed(otherSocket)
        !inspector.isSubscribed(null)

        when: 'a socket is subscribed'
        inspector.subscribe('test_chan', false, subscribedSocket)
        then:
        inspector.isSubscribed(subscribedSocket)
        // a different socket is still not subscribed
        !inspector.isSubscribed(otherSocket)

        when: 'the socket is unsubscribed'
        inspector.unsubscribe('test_chan', false, subscribedSocket)
        then:
        !inspector.isSubscribed(subscribedSocket)

        cleanup:
        netWorkerEventloop.breakEventloop()
    }

    def 'test connect'() {
        given:
        def inspector = new SocketInspector()
        def socket = mockTcpSocket()

        and:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Eventloop[] eventloopArray = [eventloopCurrent]
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)

        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)
        BlockingZSet.initBySlotWorkerEventloopArray(eventloopArray)

        when:
        inspector.connectedClientCountArray = [0]
        inspector.onConnect(socket)
        inspector.onDisconnect(socket)
        inspector.subscribe('test_channel', false, socket)
        inspector.onDisconnect(socket)
        inspector.onReadTimeout(socket)
        inspector.onRead(socket, ByteBuf.empty())
        inspector.onReadEndOfStream(socket)
        inspector.onReadError(socket, null)
        inspector.onWriteTimeout(socket)
        inspector.onWrite(socket, null, 10)
        inspector.onWriteError(socket, null)
        then:
        inspector.lookup(SocketInspector.class) == null
        inspector.netInBytesLength() == 0
        inspector.netOutBytesLength() == 10

        when:
        def tempDir = File.createTempDir('velo-si-', '')
        def upstream = new UpstreamSession(
                new OneSlot((short) 0), (short) 1, '127.0.0.1', 6379, '127.0.0.1:6380',
                Stub(UpstreamTransport), Stub(UpstreamSession.CheckpointStore),
                { long d, Runnable r -> ({ -> } as DownstreamRegistry.Cancellable) } as DownstreamRegistry.TimerScheduler,
                1L, DictMap.instance, null, null,
                UpstreamSession.DEFAULT_SNAPSHOT_MAX_BYTES,
                UpstreamSession.DEFAULT_FETCH_MAX_BYTES,
                UpstreamSession.DEFAULT_FETCH_WAIT_MS,
                UpstreamSession.DEFAULT_FETCH_TIMEOUT_GRACE_MS,
                UpstreamSession.DEFAULT_CATCH_UP_LAG_BYTES,
                new BigStringStaging(new BigStringFiles((short) 0, tempDir)))
        socket.userData = new VeloUserDataInSocket(upstream)
        inspector.onConnect(socket)
        inspector.onDisconnect(socket)
        tempDir.deleteDir()
        then:
        1 == 1

        when:
        socket.userData = null
        inspector.maxConnections = 1
        println inspector.maxConnections
        boolean exception = false
        try {
            inspector.onConnect(socket)
            inspector.onConnect(socket)
        } catch (RuntimeException e) {
            println e.message
            exception = true
        }
        then:
        exception

        when:
        exception = false
        inspector.isServerStopped = true
        try {
            inspector.onConnect(socket)
        } catch (Exception e) {
            println e.message
            exception = true
        }
        then:
        exception

        cleanup:
        inspector.clearAll()
    }

    /**
     * Pins the self-protection guard added in the bug 73 R1 re-review — onDisconnect must tolerate
     * being called from a thread that is not a net worker (the same if (threadIndex != -1) shape
     * onRead/onWrite already use) instead of doing connectedClientCountArray[-1]-- and throwing
     * ArrayIndexOutOfBoundsException.
     *
     * <p>Simulated, not reachable in production: every TcpSocket close path runs on the socket's
     * own reactor (closeEx calls checkInReactorThread unconditionally), so a real client always
     * disconnects on its net worker. The bogus thread-id array below only stands in for "this
     * thread is not a net worker" so the defensive branch is exercised at all.
     */
    def 'test on disconnect from non net worker thread skips client count'() {
        given:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def inspector = new SocketInspector(1, 1)
        def socket = mockTcpSocket(eventloopCurrent, 46400)
        Eventloop[] oneEventloop = [eventloopCurrent]
        BlockingList.initBySlotWorkerEventloopArray(oneEventloop)
        BlockingZSet.initBySlotWorkerEventloopArray(oneEventloop)

        and: 'the inspector was never inited, so the calling thread is not a net worker (see the javadoc)'

        when:
        inspector.onDisconnect(socket)

        then:
        noExceptionThrown()

        cleanup:
        inspector.clearAll()
    }

    /**
     * Regression test for bug 66 — the SimpleServer is wired with the inspector at DI/build time and can
     * start accepting connections before {@code MultiWorkerServer.onStart()} calls
     * {@link SocketInspector#initByNetWorkerEventloopArray}. The fix eager-allocates the per-worker counter
     * arrays in the constructor (sized from the worker counts), so a freshly constructed inspector is fully
     * usable with no init: {@code onConnect}/{@code onRead}/{@code onWrite}/{@code onDisconnect} count
     * correctly and never dereference a null array. No init call is made in this test on purpose.
     */
    def 'test freshly constructed inspector counts without init (bug 66 regression)'() {
        given:
        // without init no loop array exists, so bind an owner for the slot branch
        ShardOwner.bindOnWorkerThread(new ShardOwner(0, null))
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        // constructor sizes the arrays; no initByNetWorkerEventloopArray call anywhere below
        def fresh = new SocketInspector(1, 1)
        def socket = mockTcpSocket(eventloopCurrent, 46399)
        Eventloop[] oneEventloop = [eventloopCurrent]
        BlockingList.initBySlotWorkerEventloopArray(oneEventloop)
        BlockingZSet.initBySlotWorkerEventloopArray(oneEventloop)

        when: 'onConnect / onRead / onWrite / onDisconnect run before any init'
        fresh.onConnect(socket)
        fresh.onRead(socket, ByteBuf.empty())
        fresh.onWrite(socket, null, 100)
        fresh.onDisconnect(socket)

        then: 'no NPE, and the counters are correct because the arrays existed from construction'
        notThrown(Exception)
        fresh.connectionCount.get() == 0    // +1 on connect, -1 on disconnect
        fresh.socketMap.size() == 0
        fresh.connectedClientCount() == 0   // per-worker array incremented then decremented, not skipped
        fresh.netInBytesLength() == 0        // empty read
        fresh.netOutBytesLength() == 100     // onWrite recorded 100 bytes out (not skipped)

        when: 'the no-arg constructor also sizes from ConfForGlobal and is usable immediately'
        def dflt = new SocketInspector()
        dflt.onConnect(mockTcpSocket(eventloopCurrent, 46398))

        then: 'onConnect counts without any init call'
        notThrown(Exception)
        dflt.connectionCount.get() == 1

        cleanup:
        ShardOwner.unbindForTest()
    }

    def 'test publish dispatches to net worker eventloop not slot worker'() {
        given:
        def inspector = new SocketInspector()

        // Simulate distinct net-worker and slot-worker eventloops
        def netWorkerEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def slotWorkerEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        netWorkerEventloop.keepAlive(true)
        slotWorkerEventloop.keepAlive(true)
        Thread.start { netWorkerEventloop.run() }
        Thread.start { slotWorkerEventloop.run() }
        Thread.sleep(500)

        // Init with separate arrays: slot workers and net workers are distinct
        Eventloop[] slotWorkerEventloopArray = [slotWorkerEventloop]
        Eventloop[] netWorkerEventloopArray = [netWorkerEventloop]
        inspector.initByNetWorkerEventloopArray(slotWorkerEventloopArray, netWorkerEventloopArray)

        // Create a socket that is "owned" by the net worker eventloop
        // onConnect sets the netWorkerEventloop in VeloUserDataInSocket
        def socket = mockTcpSocket(netWorkerEventloop)
        inspector.connectedClientCountArray = [0]
        // onConnect must run on the net worker eventloop thread (as in production)
        def connectDone = new CountDownLatch(1)
        netWorkerEventloop.execute {
            inspector.onConnect(socket)
            connectDone.countDown()
        }
        connectDone.await(2, TimeUnit.SECONDS)

        // Subscribe is called from the slot worker (simulated by submitting to slot worker eventloop)
        def channel = 'test_channel'
        def subscribeDone = new CountDownLatch(1)
        slotWorkerEventloop.execute {
            inspector.subscribe(channel, false, socket)
            subscribeDone.countDown()
        }
        subscribeDone.await(2, TimeUnit.SECONDS)

        expect:
        inspector.subscribeClientCount() == 1

        when:
        // Publish from the slot worker eventloop
        // The callback should be dispatched to the NET worker eventloop, NOT the slot worker
        def callbackThreadRef = new AtomicReference<Thread>()
        def publishDone = new CountDownLatch(1)
        slotWorkerEventloop.execute {
            inspector.publish(channel, new BulkReply('test_message'), (s, r) -> {
                callbackThreadRef.set(Thread.currentThread())
                publishDone.countDown()
            })
        }
        publishDone.await(2, TimeUnit.SECONDS)

        then:
        // The callback must have run on the net worker thread, not the slot worker thread
        callbackThreadRef.get() != null
        callbackThreadRef.get().threadId() == netWorkerEventloop.getEventloopThread().threadId()
        callbackThreadRef.get().threadId() != slotWorkerEventloop.getEventloopThread().threadId()

        cleanup:
        netWorkerEventloop.breakEventloop()
        slotWorkerEventloop.breakEventloop()
        inspector.clearAll()
    }

    def 'test concurrent subscribe and publish do not throw ConcurrentModificationException'() {
        given:
        def inspector = new SocketInspector()

        def netWorkerEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def slotWorkerEventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        netWorkerEventloop.keepAlive(true)
        slotWorkerEventloop.keepAlive(true)
        Thread.start { netWorkerEventloop.run() }
        Thread.start { slotWorkerEventloop.run() }
        Thread.sleep(500)

        Eventloop[] slotWorkerEventloopArray = [slotWorkerEventloop]
        Eventloop[] netWorkerEventloopArray = [netWorkerEventloop]
        inspector.initByNetWorkerEventloopArray(slotWorkerEventloopArray, netWorkerEventloopArray)

        inspector.connectedClientCountArray = [0]

        def channel = 'concurrent_test'
        List<TcpSocket> sockets = []
        for (int i = 0; i < 20; i++) {
            def socket = mockTcpSocket(netWorkerEventloop)
            sockets << socket
            def connectDone = new CountDownLatch(1)
            netWorkerEventloop.execute {
                inspector.onConnect(socket)
                connectDone.countDown()
            }
            connectDone.await(2, TimeUnit.SECONDS)
        }

        when:
        def errors = Collections.synchronizedList(new ArrayList<Throwable>())
        def done = new CountDownLatch(4)

        // Thread 1: subscribe sockets
        Thread.start {
            try {
                for (int i = 0; i < sockets.size(); i++) {
                    inspector.subscribe(channel, false, sockets[i])
                }
            } catch (Throwable t) {
                errors << t
            } finally {
                done.countDown()
            }
        }

        // Thread 2: unsubscribe some sockets
        Thread.start {
            try {
                Thread.sleep(50)
                for (int i = 0; i < sockets.size() / 2; i++) {
                    inspector.unsubscribe(channel, false, sockets[i])
                }
            } catch (Throwable t) {
                errors << t
            } finally {
                done.countDown()
            }
        }

        // Thread 3-4: publish repeatedly
        2.times {
            Thread.start {
                try {
                    100.times {
                        inspector.publish(channel, new BulkReply('msg'), (s, r) -> { })
                    }
                } catch (Throwable t) {
                    errors << t
                } finally {
                    done.countDown()
                }
            }
        }

        done.await(5, TimeUnit.SECONDS)

        then:
        errors.isEmpty()

        cleanup:
        netWorkerEventloop.breakEventloop()
        slotWorkerEventloop.breakEventloop()
        inspector.clearAll()
    }

    def 'test subscribe'() {
        given:
        def inspector = new SocketInspector()
        def socket = mockTcpSocket()

        and:
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        def eventloop2 = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        eventloop2.keepAlive(true)
        Thread.start {
            eventloop.run()
        }
        Thread.start {
            eventloop2.run()
        }
        Thread.sleep(1000)

        Eventloop[] eventloopArray = [eventloop2, eventloop]
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)

        def one = new SocketInspector.ChannelAndIsPattern('test_channel', false)
        def one1 = new SocketInspector.ChannelAndIsPattern('test_channel', false)
        def two = new SocketInspector.ChannelAndIsPattern('test_*', true)
        def two2 = new SocketInspector.ChannelAndIsPattern('test_*', true)
        def three = new Object()

        expect:
        one.equals(one)
        one.equals(one1)
        !one.equals(two)
        !one.equals(three)
        one.hashCode() == one1.hashCode()
        two.hashCode() == two2.hashCode()
        two.equals(two2)
        !two.equals(one)
        one.isMatch('test_channel')
        !one.isMatch('test_channel2')
        two.isMatch('test_channel')
        two.isMatch('test_channel2')
        inspector.connectedClientCount() == 0
        inspector.allSubscribeOnes().isEmpty()
        inspector.subscribeClientCount() == 0

        when:
        inspector.setMaxConnections(100)
        then:
        inspector.maxConnections == 100

        when:
        inspector.setMaxConnections(0)
        then:
        thrown(IllegalArgumentException)

        when:
        inspector.setMaxConnections(-1)
        then:
        thrown(IllegalArgumentException)

        when:
        def channel = 'test_channel'
        def channel2 = 'test_channel2'
        def messageReply = new BulkReply('test_message')
        def n = inspector.publish(channel, messageReply, (s, r) -> { })
        then:
        n == 0
        inspector.subscribeSocketCount(channel, false) == 0

        when:
        n = inspector.subscribe(channel, false, socket)
        then:
        n == 1
        inspector.subscribeClientCount() == 1
        inspector.subscribeSocketCount(channel, false) == 1
        inspector.allSubscribeOnes().size() == 1
        inspector.filterSubscribeOnesByChannel(channel, false).getFirst().channel == channel
        inspector.filterSubscribeOnesByChannel('xxx', false) == []

        when:
        // not subscribe yet, the redis confirmation count is this client's remaining subscriptions
        def n2 = inspector.unsubscribe(channel2, false, socket)
        then:
        n2 == 1

        when:
        // in eventloop thread
        SupplierEx<Integer> supplierEx = () -> inspector.subscribe(channel2, false, socket)
        eventloop.submit(AsyncComputation.of(supplierEx)).get()
        then:
        inspector.subscribeSocketCount(channel2, false) == 1

        when:
        // this client still holds channel2, so the redis confirmation count is 1
        n = inspector.unsubscribe(channel, false, socket)
        then:
        n == 1

        when:
        // the subscriptions of this client, by type: the no-argument unsubscribe operates on this list
        def channelSubscriptions = inspector.subscriptionsOf(socket, false)
        def patternSubscriptions = inspector.subscriptionsOf(socket, true)
        then:
        channelSubscriptions == [channel2]
        patternSubscriptions == []

        when:
        // a socket that never subscribed and a null socket have no subscriptions
        def freshSocketSubscriptions = inspector.subscriptionsOf(mockTcpSocket(), false)
        def nullSocketSubscriptions = inspector.subscriptionsOf(null, false)
        then:
        freshSocketSubscriptions == []
        nullSocketSubscriptions == []

        when:
        // a pattern subscription is listed for the pattern type only
        inspector.subscribe('news.*', true, socket)
        def channelSubscriptions2 = inspector.subscriptionsOf(socket, false)
        def patternSubscriptions2 = inspector.subscriptionsOf(socket, true)
        then:
        channelSubscriptions2 == [channel2]
        patternSubscriptions2 == ['news.*']

        when:
        n = inspector.publish(channel, messageReply, (s, r) -> { })
        n2 = inspector.publish(channel2, messageReply, (s, r) -> {
            println 'async callback to write message to target socket'
        })
        then:
        n == 0
        n2 == 1

        when:
        inspector.subscribe(channel, false, socket)
        n = inspector.publish(channel, messageReply, (s, r) -> { })
        then:
        n == 1

        cleanup:
        Thread.sleep(1000)
        eventloop.breakEventloop()
        eventloop2.breakEventloop()
        inspector.clearAll()
    }

    def 'test pubsub channel and pattern helpers'() {
        given:
        def inspector = new SocketInspector()

        and:
        def eventloop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        eventloop.keepAlive(true)
        Thread.start { eventloop.run() }
        Thread.sleep(200)
        Eventloop[] eventloopArray = [eventloop]
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)

        def socketA = mockTcpSocket(eventloop, 46370)
        def socketB = mockTcpSocket(eventloop, 46371)
        def socketC = mockTcpSocket(eventloop, 46372)

        expect: 'empty inspector: no channels, no patterns, no exact subscribers'
        inspector.subscribePatternCount() == 0
        inspector.subscribeChannels(null) == []
        inspector.subscribeChannels('news.*') == []
        inspector.exactSubscribeSocketCount('news.tech') == 0
        and: 'the isPattern accessor reports the entry kind'
        !new SocketInspector.ChannelAndIsPattern('news.tech', false).isPattern()
        new SocketInspector.ChannelAndIsPattern('news.*', true).isPattern()

        when: 'one exact subscriber of news.tech, one pattern subscriber of news.*, one exact subscriber of news.sport'
        inspector.subscribe('news.tech', false, socketA)
        inspector.subscribe('news.*', true, socketB)
        inspector.subscribe('news.sport', false, socketC)

        then: 'subscribeChannels(null) lists only the channels, the pattern subscriptions are excluded'
        inspector.subscribeChannels(null).sort() == ['news.sport', 'news.tech']

        and: 'the glob filters the channels, the pattern entry itself is never listed'
        inspector.subscribeChannels('news.*').sort() == ['news.sport', 'news.tech']
        inspector.subscribeChannels('news.tech') == ['news.tech']
        inspector.subscribeChannels('other.*') == []

        and: 'exactSubscribeSocketCount counts only the exact channel subscribers'
        inspector.exactSubscribeSocketCount('news.tech') == 1
        inspector.exactSubscribeSocketCount('news.sport') == 1
        inspector.exactSubscribeSocketCount('not_subscribed') == 0

        and: 'subscribePatternCount counts the unique pattern entries'
        inspector.subscribePatternCount() == 1

        when: 'another socket subscribes to the same pattern'
        inspector.subscribe('news.*', true, socketC)
        then: 'the pattern is counted once, and the pattern subscribers are still not exact subscribers'
        inspector.subscribePatternCount() == 1
        inspector.exactSubscribeSocketCount('news.tech') == 1

        when: 'a second, different pattern'
        inspector.subscribe('biz.*', true, socketA)
        then:
        inspector.subscribePatternCount() == 2

        when: 'the exact subscriber unsubscribes'
        inspector.unsubscribe('news.tech', false, socketA)
        then: 'the exact count drops to zero'
        inspector.exactSubscribeSocketCount('news.tech') == 0

        cleanup:
        eventloop.breakEventloop()
        inspector.clearAll()
    }

    def 'test max connections atomic admission'() {
        given:
        def inspector = new SocketInspector()
        inspector.setMaxConnections(3)

        and:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Eventloop[] eventloopArray = [eventloopCurrent]
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)
        BlockingZSet.initBySlotWorkerEventloopArray(eventloopArray)

        inspector.connectedClientCountArray = [0]

        expect:
        inspector.maxConnections == 3

        when:
        def s1 = mockTcpSocket(eventloopCurrent, 46380)
        def s2 = mockTcpSocket(eventloopCurrent, 46381)
        def s3 = mockTcpSocket(eventloopCurrent, 46382)
        inspector.onConnect(s1)
        inspector.onConnect(s2)
        inspector.onConnect(s3)

        then:
        inspector.socketMap.size() == 3
        inspector.connectionCount.get() == 3

        when:
        def s4 = mockTcpSocket(eventloopCurrent, 46383)
        inspector.onConnect(s4)

        then:
        inspector.socketMap.size() == 3
        inspector.connectionCount.get() == 3

        when:
        inspector.onDisconnect(s2)

        then:
        inspector.socketMap.size() == 2
        inspector.connectionCount.get() == 2

        when:
        def s5 = mockTcpSocket(eventloopCurrent, 46384)
        inspector.onConnect(s5)

        then:
        inspector.socketMap.size() == 3
        inspector.connectionCount.get() == 3

        cleanup:
        inspector.clearAll()
    }

    def 'test setMaxConnections is visible across threads'() {
        given:
        def inspector = new SocketInspector()
        inspector.setMaxConnections(100)
        def seen = new AtomicReference<Integer>()
        def latch = new CountDownLatch(1)

        when:
        Thread.start {
            inspector.setMaxConnections(42)
            latch.countDown()
        }
        latch.await(5, TimeUnit.SECONDS)

        then:
        inspector.maxConnections == 42

        cleanup:
        inspector.clearAll()
    }

    def 'test clearAll resets connectionCount'() {
        given:
        def inspector = new SocketInspector()
        inspector.setMaxConnections(5)

        and:
        def eventloopCurrent = Eventloop.builder()
                .withCurrentThread()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        Eventloop[] eventloopArray = [eventloopCurrent]
        inspector.initByNetWorkerEventloopArray(eventloopArray, eventloopArray)
        BlockingList.initBySlotWorkerEventloopArray(eventloopArray)
        BlockingZSet.initBySlotWorkerEventloopArray(eventloopArray)

        inspector.connectedClientCountArray = [0]

        when:
        def s1 = mockTcpSocket(eventloopCurrent, 46390)
        def s2 = mockTcpSocket(eventloopCurrent, 46391)
        inspector.onConnect(s1)
        inspector.onConnect(s2)

        then:
        inspector.connectionCount.get() == 2
        inspector.socketMap.size() == 2

        when:
        inspector.clearAll()

        then:
        inspector.connectionCount.get() == 0
        inspector.socketMap.size() == 0

        when:
        def s3 = mockTcpSocket(eventloopCurrent, 46392)
        inspector.onConnect(s3)

        then:
        inspector.connectionCount.get() == 1
        inspector.socketMap.size() == 1

        cleanup:
        inspector.clearAll()
    }

    def 'test unsubscribe and onDisconnect prune empty pubsub entries'() {
        given:
        def eventloopCurrent = Eventloop.builder().withCurrentThread().build()
        def inspector = new SocketInspector(1, 1)
        inspector.initByNetWorkerEventloopArray([eventloopCurrent] as Eventloop[], [eventloopCurrent] as Eventloop[])
        BlockingList.initBySlotWorkerEventloopArray([eventloopCurrent] as Eventloop[])
        BlockingZSet.initBySlotWorkerEventloopArray([eventloopCurrent] as Eventloop[])
        def s1 = mockTcpSocket(eventloopCurrent, 46410)
        def s2 = mockTcpSocket(eventloopCurrent, 46411)

        when: 'unsubscribing from a channel never subscribed does not create an empty entry'
        inspector.unsubscribe('ghost-ch', false, s1)
        inspector.unsubscribe('ghost-*', true, s1)

        then:
        inspector.subscribeChannels(null).isEmpty()
        inspector.subscribePatternCount() == 0

        when: 'subscribing and unsubscribing removes the empty channel and pattern entries'
        inspector.subscribe('ch1', false, s1)
        inspector.subscribe('pat*', true, s1)
        inspector.unsubscribe('ch1', false, s1)
        inspector.unsubscribe('pat*', true, s1)

        then:
        inspector.subscribeChannels(null).isEmpty()
        inspector.subscribePatternCount() == 0

        when: 'disconnecting the last subscriber prunes the channel and pattern entries'
        inspector.subscribe('ch2', false, s2)
        inspector.subscribe('pat2*', true, s2)
        inspector.onDisconnect(s2)

        then:
        inspector.subscribeChannels(null).isEmpty()
        inspector.subscribePatternCount() == 0

        cleanup:
        inspector.clearAll()
    }

    def 'test on write from a slot worker uses the shard owner index'() {
        given:
        def owner = new ShardOwner(0, null)
        ShardOwner.bindOnWorkerThread(owner)

        and: 'an inspector sized so the slot fallback index is in range'
        def netWorkers = ConfForGlobal.netWorkers
        def slotWorkers = 1
        def inspector = new SocketInspector(netWorkers, slotWorkers)
        assert ConfForGlobal.netWorkers + owner.workerId() < netWorkers + slotWorkers
        def socket = mockTcpSocket()

        when: 'a slot worker writes'
        inspector.onWrite(socket, null, 10)

        then:
        inspector.netOutBytesLength() == 10

        cleanup:
        ShardOwner.unbindForTest()
    }

    def 'test on read from a slot worker uses the shard owner index'() {
        given:
        def owner = new ShardOwner(0, null)
        ShardOwner.bindOnWorkerThread(owner)

        and: 'an inspector sized so the slot fallback index is in range'
        def netWorkers = ConfForGlobal.netWorkers
        def slotWorkers = 1
        def inspector = new SocketInspector(netWorkers, slotWorkers)
        assert ConfForGlobal.netWorkers + owner.workerId() < netWorkers + slotWorkers
        def socket = mockTcpSocket()

        when: 'a slot worker reads'
        inspector.onRead(socket, ByteBuf.wrapForReading(new byte[10]))

        then:
        inspector.netInBytesLength() == 10

        cleanup:
        ShardOwner.unbindForTest()
    }

    def 'test on read and write without a shard owner throw'() {
        given: 'no owner bound on this thread, and no net worker either'
        ShardOwner.unbindForTest()

        and: 'an inspector sized so the slot fallback index would be in range'
        def netWorkers = ConfForGlobal.netWorkers
        def slotWorkers = 1
        def inspector = new SocketInspector(netWorkers, slotWorkers)
        def socket = mockTcpSocket()

        when: 'a thread that owns no slot worker reads'
        inspector.onRead(socket, ByteBuf.wrapForReading(new byte[10]))

        then:
        thrown(OwnershipViolationException)

        when: 'the same thread writes'
        inspector.onWrite(socket, null, 20)

        then:
        thrown(OwnershipViolationException)
    }

    def 'test on connect from a non net worker thread does not throw'() {
        given: 'an inspector that was never initialised, so the calling thread is not a net worker'
        def inspector = new SocketInspector(1, 1)
        def socket = mockTcpSocket()

        when:
        inspector.onConnect(socket)

        then:
        noExceptionThrown()
        inspector.connectionCount.get() == 1

        cleanup:
        inspector.onDisconnect(socket)
        inspector.clearAll()
    }

    def 'test on read on a net worker loop resolves by loop identity'() {
        given: 'an inspector whose net loop array holds the loop the call runs on'
        def netLoop = Eventloop.builder()
                .withIdleInterval(Duration.ofMillis(100))
                .build()
        netLoop.keepAlive(true)
        Thread.start { netLoop.run() }
        Thread.sleep(200)
        def inspector = new SocketInspector(1, 1)
        inspector.initByNetWorkerEventloopArray([netLoop] as Eventloop[], [netLoop] as Eventloop[])
        def socket = mockTcpSocket(netLoop)

        when: 'onRead runs on that loop'
        def done = new CountDownLatch(1)
        def error = new AtomicReference<Throwable>()
        netLoop.execute {
            try {
                inspector.onRead(socket, ByteBuf.wrapForReading(new byte[10]))
            } catch (Throwable t) {
                error.set(t)
            } finally {
                done.countDown()
            }
        }
        assert done.await(5, TimeUnit.SECONDS)

        then:
        error.get() == null
        inspector.netInBytesLength() == 10

        cleanup:
        netLoop.breakEventloop()
        inspector.clearAll()
    }

    def 'test socket inspector runs on two bound workers'() {
        given: 'a fresh 2-worker harness'
        def harness = new MultiWorkerTestHarness(2, (short) 4)
        def localPersist = LocalPersist.instance
        harness.assertEverySlotBound()

        and: 'a downstream session registered on the worker that owns its slot'
        def downstreamSlot = (short) 1
        def ownerWorker = downstreamSlot % 2
        def oneSlot = localPersist.oneSlot(downstreamSlot)
        def registry = oneSlot.getDownstreamRegistry()
        harness.runOnWorker(ownerWorker) {
            def seqBinlog = oneSlot.getSeqBinlog()
            registry.handleHello(777L, new ReplPayloads.HelloPayload(harness.slotNumber,
                    oneSlot.getBucketsPerSlot(), 'localhost:7379', seqBinlog.replId(), seqBinlog.headLsn()))
        }

        expect: 'the session really is registered before the disconnect, so the effect check can fail'
        registry.sessionsSnapshot().any { it.sessionId() == 777L }
        harness.runOnWorker(ownerWorker) { registry.getSession(777L) } != null

        when: 'a downstream session disconnects on a worker that does not own its slot'
        def sock = mockTcpSocket()
        def userData = SocketInspector.createUserDataIfNotSet(sock)
        userData.setDownstreamSessionId(777L)
        userData.setDownstreamSlot(downstreamSlot)
        def before = MultiWorkerTestHarness.handoffCount()
        harness.runOnWorker((downstreamSlot % 2 + 1) % 2) { harness.socketInspector.onDisconnect(sock) }

        then: 'a cross-slot SlotHub hand-off really was dispatched'
        MultiWorkerTestHarness.handoffCount() > before

        and: 'the session was unregistered on the worker that owns the slot'
        MultiWorkerTestHarness.awaitTrue {
            registry.sessionsSnapshot().every { it.sessionId() != 777L }
        }

        and: 'the two slot owners are on pairwise distinct threads'
        harness.owners.collect { it.ownerThreadId() }.toSet().size() == 2

        cleanup:
        harness.stop()
    }
}
