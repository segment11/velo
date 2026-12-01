package io.velo.repl;

import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import io.activej.csp.binary.BinaryChannelSupplier;
import io.activej.csp.consumer.ChannelConsumers;
import io.activej.csp.supplier.ChannelSuppliers;
import io.activej.eventloop.Eventloop;
import io.activej.net.socket.tcp.TcpSocket;
import io.activej.reactor.net.SocketSettings;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.MultiWorkerServer;
import io.velo.NeedCleanUp;
import io.velo.VeloUserDataInSocket;
import io.velo.decode.ReplDecoder;
import io.velo.repl.v2.ReplMessageType;
import io.velo.repl.v2.UpstreamSession;
import io.velo.repl.v2.UpstreamTransport;

/**
 * Outbound ActiveJ TCP transport implementing {@link UpstreamTransport} for X-REPL v2 replication.
 *
 * <p>Owned by a single slot worker event loop. Connects to the upstream master, decodes inbound
 * X-REPL v2 frames with {@link ReplDecoder}, and dispatches them directly to
 * {@link UpstreamSession#onMessage(long, ReplMessageType, byte[])}.
 */
public class TcpClient implements UpstreamTransport, NeedCleanUp {
    private static final Logger log = LoggerFactory.getLogger(TcpClient.class);

    private final short slot;
    private final Eventloop slotWorkerEventloop;
    private final long connectTimeoutMillis;

    private @Nullable UpstreamSession upstreamSession;
    private @Nullable TcpSocket sock;
    private @Nullable Consumer<Throwable> activeOnDisconnected;
    private @Nullable AtomicBoolean activeDisconnectedFired;
    private long connectAttemptId = 0L;

    /**
     * Creates a new outbound TCP client for the given slot on its slot worker event loop.
     *
     * @param slot                 the owning slot index
     * @param slotWorkerEventloop  the slot worker event loop
     * @param connectTimeoutMillis TCP connect timeout in milliseconds
     */
    public TcpClient(short slot, @NotNull Eventloop slotWorkerEventloop, long connectTimeoutMillis) {
        this.slot = slot;
        this.slotWorkerEventloop = Objects.requireNonNull(slotWorkerEventloop, "slotWorkerEventloop must not be null");
        this.connectTimeoutMillis = Math.max(100L, connectTimeoutMillis);
    }

    /**
     * Binds the owning {@link UpstreamSession} that receives decoded inbound frames.
     * Must be called before {@link UpstreamSession#start()}.
     *
     * @param upstreamSession the owning upstream session
     */
    public void setUpstreamSession(@NotNull UpstreamSession upstreamSession) {
        this.upstreamSession = Objects.requireNonNull(upstreamSession, "upstreamSession must not be null");
    }

    @Override
    public void connect(@NotNull String host, int port,
                        @NotNull Runnable onConnected,
                        @NotNull Consumer<Throwable> onDisconnected) {
        Objects.requireNonNull(host, "host must not be null");
        Objects.requireNonNull(onConnected, "onConnected must not be null");
        Objects.requireNonNull(onDisconnected, "onDisconnected must not be null");

        final long attemptId = ++connectAttemptId;
        closeActiveSocketQuietly();
        final var disconnectedFired = new AtomicBoolean(false);
        this.activeOnDisconnected = onDisconnected;
        this.activeDisconnectedFired = disconnectedFired;

        var socketSettings = SocketSettings.create();
        TcpSocket.connect(slotWorkerEventloop, new InetSocketAddress(host, port), connectTimeoutMillis, socketSettings)
                .whenResult(socket -> {
                    if (attemptId != connectAttemptId) {
                        socket.close();
                        return;
                    }

                    log.info("Connected to upstream master at {}:{}, slot={}", host, port, slot);

                    socket.setUserData(new VeloUserDataInSocket(upstreamSession));
                    var inspector = MultiWorkerServer.STATIC_GLOBAL_V.socketInspector;
                    if (inspector != null) {
                        socket.setInspector(inspector);
                        inspector.onConnect(socket);
                    }

                    this.sock = socket;

                    BinaryChannelSupplier.of(ChannelSuppliers.ofSocket(socket))
                            .decodeStream(new ReplDecoder())
                            .streamTo(ChannelConsumers.ofConsumer(pipeline -> {
                                var session = this.upstreamSession;
                                if (session == null) {
                                    return;
                                }
                                for (var req : pipeline) {
                                    session.onMessage(req.getSessionId(), req.getType(), req.getData());
                                }
                            }))
                            .whenComplete((v, e) -> {
                                if (this.sock == socket) {
                                    this.sock = null;
                                }
                                if (!socket.isClosed()) {
                                    socket.close();
                                }
                                if (attemptId != connectAttemptId) {
                                    return;
                                }
                                if (disconnectedFired.compareAndSet(false, true)) {
                                    onDisconnected.accept(e);
                                }
                            });

                    onConnected.run();
                })
                .whenException(e -> {
                    log.warn("Could not connect to upstream master {}:{}, slot={}", host, port, slot, e);
                    if (attemptId == connectAttemptId && disconnectedFired.compareAndSet(false, true)) {
                        onDisconnected.accept(e);
                    }
                });
    }

    @Override
    public void send(long sessionId, short slot, @NotNull ReplMessageType type, @NotNull ReplContent payload) {
        var current = this.sock;
        if (current == null || current.isClosed()) {
            throw new IllegalStateException("Upstream TCP socket is not connected for slot=" + this.slot);
        }
        var buf = Repl.buffer(sessionId, slot, type, payload);
        final long attemptId = this.connectAttemptId;
        var onDisconnected = this.activeOnDisconnected;
        var disconnectedFired = this.activeDisconnectedFired;
        current.write(buf).whenException(e -> {
            log.warn("Failed to write {} to upstream master, slot={}", type, this.slot, e);
            if (this.sock == current) {
                this.sock = null;
            }
            if (!current.isClosed()) {
                current.close();
            }
            if (attemptId != connectAttemptId) {
                return;
            }
            if (onDisconnected != null && disconnectedFired != null && disconnectedFired.compareAndSet(false, true)) {
                onDisconnected.accept(e);
            }
        });
    }

    @Override
    public void close() {
        connectAttemptId++;
        closeActiveSocketQuietly();
        this.activeOnDisconnected = null;
        this.activeDisconnectedFired = null;
    }

    @Override
    public boolean isConnected() {
        var current = this.sock;
        return current != null && !current.isClosed();
    }

    @Override
    public void cleanUp() {
        close();
    }

    private void closeActiveSocketQuietly() {
        var fired = this.activeDisconnectedFired;
        if (fired != null) {
            fired.set(true);
        }
        var current = this.sock;
        this.sock = null;
        if (current != null && !current.isClosed()) {
            try {
                current.close();
            } catch (RuntimeException e) {
                log.debug("Ignoring exception while closing upstream socket for slot={}", slot, e);
            }
        }
    }
}
