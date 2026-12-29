package io.velo;

import io.activej.net.socket.tcp.ITcpSocket;
import org.jetbrains.annotations.Nullable;

import io.velo.decode.BigStringNoMemoryCopy;
import io.velo.mock.ByPassGetSet;

/**
 * The origin's non-worker-owned storage options, as one immutable value.
 * <p>
 * Every cross-slot lambda reaches storage through the {@code BaseCommand} wrappers or the {@code save*}
 * twins, which honour the origin's {@code byPassGetSet} / {@code isXGroup} /
 * {@code bigStringNoMemoryCopy} / {@code socket}. A {@link ShardContext} built by {@link SlotHub} holds
 * the <b>real</b> target slot, so a migrated helper that received no bypass would read and write
 * {@code OneSlot} instead of the in-memory store. Threading the four values as one record turns a
 * forgotten option into a compile error rather than a silent wrong-store bug. The writes themselves
 * <b>return</b> the binlog LSN; nothing here records it on the socket.
 * <p>
 * A migrated lambda hoists one final local — {@code final ShardOpts opts = shardOpts();} — evaluated
 * <b>outside</b> the hand-off, so reading {@code this} there is not a capture. {@code ShardOpts} joins
 * the R1 captured-type allowlist.
 *
 * @param bypass   the in-memory bypass store, or null
 * @param isXGroup whether the command is an XGroup (relaxes the can-read gate)
 * @param big      the big-string no-memory-copy helper, or null
 * @param socket   the client socket a blocking delivery attributes its write to, on the socket's own
 *                 net worker, or null
 */
public record ShardOpts(@Nullable ByPassGetSet bypass, boolean isXGroup,
                        @Nullable BigStringNoMemoryCopy big, @Nullable ITcpSocket socket) {

    /**
     * The origin options of a command — the delegate rule's entry point.
     *
     * @param c the command
     * @return its options
     */
    public static ShardOpts of(BaseCommand c) {
        return new ShardOpts(c.getByPassGetSet(), c.isXGroup(), c.getBigStringNoMemoryCopy(), c.getSocket());
    }

    /**
     * No bypass, not an XGroup, no big string, no socket.
     *
     * @return the empty options
     */
    public static ShardOpts empty() {
        return new ShardOpts(null, false, null, null);
    }

    /**
     * The same options with a different client socket.
     * <p>
     * {@code BlockingList}'s move delivery must attribute the destination write to the <b>blocked
     * waiter's</b> socket ({@code promise.socket()}), not the pushing client's, while still inheriting
     * the pusher's bypass / isXGroup / big. The attribution goes through
     * {@link SocketInspector#applyWriteAttributionOnNetWorker}; a slot worker never writes the table.
     *
     * @param s the socket to record the write against
     * @return the options with the replaced socket
     */
    public ShardOpts withSocket(@Nullable ITcpSocket s) {
        return new ShardOpts(bypass, isXGroup, big, s);
    }
}
