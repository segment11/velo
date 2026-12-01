package io.velo.repl.v2;

import java.util.function.Consumer;

import org.jetbrains.annotations.NotNull;

import io.velo.repl.ReplContent;

/**
 * Transport abstraction used by {@link UpstreamSession} to manage an outbound connection
 * to an upstream master and transmit X-REPL v2 frames.
 *
 * <p>Implemented in production by the TCP client layer and in unit tests by an in-memory harness.
 */
public interface UpstreamTransport {

    /**
     * Initiates an asynchronous connection to the upstream master at {@code host:port}.
     *
     * @param host           upstream master host
     * @param port           upstream master port
     * @param onConnected    callback invoked once the transport connection is established
     * @param onDisconnected callback invoked if connecting fails or an established connection drops
     *                       (may receive {@code null} on clean remote EOF)
     */
    void connect(@NotNull String host, int port,
                 @NotNull Runnable onConnected,
                 @NotNull Consumer<Throwable> onDisconnected);

    /**
     * Sends a framed X-REPL v2 message over the active connection.
     *
     * @param sessionId unique session identifier carried in the v2 frame header
     * @param slot      slot index carried in the v2 frame header
     * @param type      explicit message opcode
     * @param payload   message payload
     */
    void send(long sessionId, short slot, @NotNull ReplMessageType type, @NotNull ReplContent payload);

    /**
     * Closes the underlying connection idempotently.
     */
    void close();

    /**
     * Returns whether the underlying transport currently has an open connection.
     *
     * @return {@code true} if connected
     */
    boolean isConnected();
}
