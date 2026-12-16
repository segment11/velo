package io.velo;

import io.activej.reactor.Reactor;
import io.activej.bytebuf.ByteBuf;
import io.activej.eventloop.Eventloop;
import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.net.socket.tcp.TcpSocket;
import io.velo.command.BlockingList;
import io.velo.command.BlockingZSet;
import io.velo.ShardServices;
import io.velo.SlotHub;
import io.velo.persist.LocalPersist;
import io.velo.reply.Reply;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.FileSystems;
import java.nio.file.PathMatcher;
import java.util.ArrayList;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Inspects and manages TCP sockets for a Velo server.
 * This class handles socket connections, subscriptions, and data transmission, ensuring efficient management of client connections.
 */
public class SocketInspector implements TcpSocket.Inspector {
    /**
     * Logger for logging information and errors.
     */
    private static final Logger log = LoggerFactory.getLogger(SocketInspector.class);

    /**
     * Clears the user data associated with a socket.
     *
     * @param socket the socket to clear user data from
     */
    @TestOnly
    public static void clearUserData(ITcpSocket socket) {
        ((TcpSocket) socket).setUserData(new VeloUserDataInSocket());
    }

    /**
     * Creates user data for a socket if it is not already set.
     *
     * @param socket the socket to create user data for
     * @return the user data associated with the socket
     */
    public static VeloUserDataInSocket createUserDataIfNotSet(ITcpSocket socket) {
        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        if (veloUserData == null) {
            veloUserData = new VeloUserDataInSocket();
            ((TcpSocket) socket).setUserData(veloUserData);
        }
        return veloUserData;
    }

    /**
     * Updates the last send command for a socket.
     *
     * @param socket           the socket to update
     * @param lastSendCommand  the last send command
     * @param sendCommandCount the number of send commands this time
     */
    public static void updateLastSendCommand(ITcpSocket socket, String lastSendCommand, long sendCommandCount) {
        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        assert veloUserData != null;
        veloUserData.lastSendCommandTimeMillis = System.currentTimeMillis();
        veloUserData.lastSendCommand = lastSendCommand;
        veloUserData.sendCommandCount += sendCommandCount;
    }

    /**
     * Updates the last binlog LSN written by a client socket for {@code WAIT}.
     * <p>
     * The write may happen on any slot worker and the writes complete in completion order, so the highest
     * LSN of a slot wins.
     *
     * @param socket      the socket to update
     * @param lastSetLsn  the binlog head LSN after the write
     * @param lastSetSlot the slot index of the write
     */
    public static void updateLastSetLsn(ITcpSocket socket, long lastSetLsn, short lastSetSlot) {
        if (socket == null) {
            return;
        }

        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        if (veloUserData == null) {
            return;
        }
        veloUserData.recordLastLsn(lastSetSlot, lastSetLsn);
    }

    /**
     * Applies one write attribution on the net worker that owns {@code socket}'s connection.
     * <p>
     * The {@code WAIT} write table is net-worker-owned: a slot worker that writes on behalf of a client
     * with no in-flight request (a blocking wake-up, a blocking move delivery) hands the attribution to
     * the waiter's net worker through this method instead of writing the table itself.
     *
     * @param socket the client socket whose table must advance, may be null
     * @param slot   the slot that was written
     * @param lsn    the binlog head LSN after the write
     */
    public static void applyWriteAttributionOnNetWorker(@Nullable ITcpSocket socket, short slot, long lsn) {
        applyWriteAttributionOnNetWorker(socket, slot, lsn, null);
    }

    /**
     * Applies one write attribution on {@code socket}'s net worker, then invokes {@code afterAttribution}
     * strictly after {@code recordLastLsn} completed, so a waiter's {@code AsyncReply} cannot wake the
     * net worker before its write table was updated.
     * <p>
     * Inline when the socket has no net-worker loop (a spec mock socket — nothing to hop to) or when the
     * caller already is that loop's reactor thread; otherwise the work is posted to the loop.
     *
     * @param socket           the client socket whose table must advance, may be null
     * @param slot             the slot that was written
     * @param lsn              the binlog head LSN after the write; {@code 0} records nothing
     * @param afterAttribution runs once the table was updated, may be null; always runs, even when
     *                         nothing was recorded
     */
    public static void applyWriteAttributionOnNetWorker(@Nullable ITcpSocket socket, short slot, long lsn,
                                                        @Nullable Runnable afterAttribution) {
        if (socket == null || lsn == 0L) {
            if (afterAttribution != null) {
                afterAttribution.run();
            }
            return;
        }

        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        if (veloUserData == null) {
            if (afterAttribution != null) {
                afterAttribution.run();
            }
            return;
        }

        var loop = veloUserData.netWorkerEventloop;
        if (loop == null || loop.inReactorThread()) {
            veloUserData.recordLastLsn(slot, lsn);
            if (afterAttribution != null) {
                afterAttribution.run();
            }
            return;
        }

        loop.execute(() -> {
            veloUserData.recordLastLsn(slot, lsn);
            if (afterAttribution != null) {
                afterAttribution.run();
            }
        });
    }

    /**
     * Checks if the socket uses RESP3 protocol.
     *
     * @param socket the socket to check
     * @return true if the socket uses RESP3, false otherwise
     */
    public static boolean isResp3(ITcpSocket socket) {
        // for unit test
        if (socket == null) {
            return false;
        }

        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        assert veloUserData != null;
        return veloUserData.isResp3;
    }

    /**
     * Sets whether the socket uses RESP3 protocol.
     *
     * @param socket  the socket to set
     * @param isResp3 true if the socket uses RESP3, false otherwise
     */
    public static void setResp3(ITcpSocket socket, boolean isResp3) {
        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        assert veloUserData != null;
        veloUserData.isResp3 = isResp3;
    }

    /**
     * Checks if the connection is read-only.
     *
     * @param socket the socket to check
     * @return true if the connection is read-only, false otherwise
     */
    public static boolean isConnectionReadonly(ITcpSocket socket) {
        // for unit test
        if (socket == null) {
            return false;
        }

        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        return veloUserData != null && veloUserData.isConnectionReadonly;
    }

    /**
     * Sets whether the connection is read-only.
     *
     * @param socket               the socket to set
     * @param isConnectionReadonly true if the connection is read-only, false otherwise
     */
    public static void setConnectionReadonly(ITcpSocket socket, boolean isConnectionReadonly) {
        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        assert veloUserData != null;
        veloUserData.isConnectionReadonly = isConnectionReadonly;
    }

    /**
     * Sets the authenticated user for the socket.
     *
     * @param socket   the socket to set
     * @param authUser the authenticated user
     */
    public static void setAuthUser(ITcpSocket socket, String authUser) {
        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        assert veloUserData != null;
        veloUserData.authUser = authUser;
    }

    /**
     * Gets the authenticated user for the socket.
     *
     * @param socket the socket to get the user from
     * @return the authenticated user, or null if not set
     */
    public static String getAuthUser(ITcpSocket socket) {
        // for unit test
        if (socket == null) {
            return null;
        }

        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        assert veloUserData != null;
        return veloUserData.authUser;
    }

    /**
     * @param socket the client socket
     * @return the client info reply
     */
    public static String getClientInfo(ITcpSocket socket) {
        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        assert veloUserData != null;
        var remoteAddress = ((TcpSocket) socket).getRemoteAddress();

        // Prefer the monotonic client id stamped at connect time; fall back to hashCode()
        // for callers that synthesized a user data object without going through onConnect.
        var clientId = veloUserData.getClientId() != 0L ? veloUserData.getClientId() : socket.hashCode();

        var sb = new StringBuilder();
        sb.append("id=");
        sb.append(clientId);
        sb.append(" addr=");
        // Velo is IPv4 only: render the resolved IPv4 address (or the raw host
        // string when DNS has not been resolved yet) followed by :port, matching
        // the ip:port form CLIENT LIST emits so it can be fed back into
        // CLIENT KILL ADDR. This intentionally differs from
        // InetSocketAddress.toString(), which prepends "host/" for resolved
        // hostnames.
        var inetAddr = remoteAddress.getAddress();
        var addrString = inetAddr == null ? remoteAddress.getHostString() : inetAddr.getHostAddress();
        sb.append(addrString);
        sb.append(":");
        sb.append(remoteAddress.getPort());
        sb.append(" laddr=");
        sb.append(ConfForGlobal.announcedHostPortString());
        sb.append(" fd=");
        // use id as fd
        sb.append(clientId);
        sb.append(" name=");
        if (veloUserData.getClientName() != null) {
            sb.append(veloUserData.getClientName());
        }
        sb.append(" age=");
        sb.append((System.currentTimeMillis() - veloUserData.connectedTimeMillis) / 1000);
        sb.append(" idle=");
        sb.append((System.currentTimeMillis() - veloUserData.lastSendCommandTimeMillis) / 1000);
        // fake data
        sb.append(" flags=N db=0 sub=0 psub=0 ssub=0 multi=-1 watch=0 qbuf=1024 qbuf-free=10240 argv-mem=1024 multi-mem=0 rbs=1024 rbp=0 obl=0 oll=0 omem=0 tot-mem=10240 events=r");
        sb.append(" cmd=");
        sb.append(veloUserData.lastSendCommand);
        sb.append(" user=");
        sb.append(veloUserData.authUser == null ? "default" : veloUserData.authUser);
        sb.append(" redir=-1 resp=");
        sb.append(veloUserData.isResp3 ? "3" : "2");
        sb.append(" lib-name=");
        sb.append(veloUserData.libName == null ? "" : veloUserData.libName);
        sb.append(" lib-ver=");
        sb.append(veloUserData.libVer == null ? "" : veloUserData.libVer);
        sb.append(" tot-net-in=");
        sb.append(veloUserData.netInBytesLength);
        sb.append(" tot-net-out=");
        sb.append(veloUserData.netOutBytesLength);
        sb.append(" tot-cmds=");
        sb.append(veloUserData.sendCommandCount);
        sb.append("\n");
        return sb.toString();
    }

    /**
     * Flag indicating whether the server is stopped.
     */
    public volatile boolean isServerStopped = false;

    /**
     * Array of event loops for slot workers.
     */
    @ThreadNeedLocal
    private Eventloop[] slotWorkerEventloopArray;

    @ThreadNeedLocal(type = "net")
    private Eventloop[] netWorkerEventloopArray;

    /**
     * Array of connected client counts for each network worker.
     */
    @ThreadNeedLocal(type = "net")
    int[] connectedClientCountArray;

    /**
     * Sets the connected client count array. Test only.
     *
     * @param connectedClientCountArray connected client count array per net worker
     */
    @TestOnly
    public void setConnectedClientCountArray(int[] connectedClientCountArray) {
        this.connectedClientCountArray = connectedClientCountArray;
    }

    /**
     * Array of network input bytes lengths for each network worker.
     * for stats
     */
    @ThreadNeedLocal(type = "net")
    long[] netInBytesLengthArray;
    /**
     * Array of network output bytes lengths for each network worker.
     * for stats
     */
    @ThreadNeedLocal(type = "net,slot")
    long[] netOutBytesLengthArray;

    /**
     * Eager-allocates the per-worker counter arrays from the worker counts, so they are never null once
     * the inspector exists. This closes the bug-66 startup race at the source: the SimpleServer is wired
     * with this inspector at DI/build time and can start accepting before
     * {@link #initByNetWorkerEventloopArray} runs in {@code onStart()}. With the arrays allocated up front,
     * {@code onConnect}/{@code onRead}/{@code onWrite} never dereference a null array — no per-I/O
     * null-guards, no lost or negative counts.
     *
     * @param netWorkers  number of net worker threads (sizes the connected-client array)
     * @param slotWorkers number of slot worker threads (net + slot sizes the byte-length arrays)
     */
    public SocketInspector(int netWorkers, int slotWorkers) {
        this.connectedClientCountArray = new int[netWorkers];
        this.netInBytesLengthArray = new long[netWorkers + slotWorkers];
        this.netOutBytesLengthArray = new long[netWorkers + slotWorkers];
    }

    /**
     * Sizes the arrays from {@link ConfForGlobal} (clamped to at least 1). Production uses the
     * config-driven {@link #SocketInspector(int, int)} from the DI provider; this no-arg form is for tests
     * and any caller that constructs before the worker counts are known precisely.
     */
    public SocketInspector() {
        this(Math.max(1, ConfForGlobal.netWorkers), Math.max(1, ConfForGlobal.slotWorkers));
    }

    /**
     * Gets the total network input bytes length across all network workers.
     *
     * @return the total network input bytes length
     */
    public long netInBytesLength() {
        var total = 0L;
        for (long l : netInBytesLengthArray) {
            total += l;
        }
        return total;
    }

    /**
     * Gets the total network output bytes length across all network workers.
     *
     * @return the total network output bytes length
     */
    public long netOutBytesLength() {
        var total = 0L;
        for (long l : netOutBytesLengthArray) {
            total += l;
        }
        return total;
    }

    /**
     * Wires the event loop references. The counter arrays are eager-allocated in the constructor (bug 66),
     * so this only (re)allocates them when the actual worker counts differ from the constructor's — which
     * preserves any counts accumulated in the tiny bind-&gt;init window in the normal, matching-size case.
     *
     * @param slotWorkerEventloopArray the array of slot event loops
     * @param netWorkerEventloopArray  the array of net event loops
     */
    public void initByNetWorkerEventloopArray(Eventloop[] slotWorkerEventloopArray, Eventloop[] netWorkerEventloopArray) {
        this.slotWorkerEventloopArray = slotWorkerEventloopArray;
        this.netWorkerEventloopArray = netWorkerEventloopArray;

        var netLen = netWorkerEventloopArray.length;
        var totalLen = netWorkerEventloopArray.length + slotWorkerEventloopArray.length;
        if (connectedClientCountArray == null || connectedClientCountArray.length != netLen) {
            this.connectedClientCountArray = new int[netLen];
        }
        if (netInBytesLengthArray == null || netInBytesLengthArray.length != totalLen) {
            this.netInBytesLengthArray = new long[totalLen];
        }
        if (netOutBytesLengthArray == null || netOutBytesLengthArray.length != totalLen) {
            this.netOutBytesLengthArray = new long[totalLen];
        }
    }

    /**
     * Represents a channel and whether it is a pattern.
     */
    public static class ChannelAndIsPattern {
        private final String channel;
        private final boolean isPattern;
        private final PathMatcher pathMatcher;

        /**
         * Returns the channel.
         *
         * @return the channel
         */
        public String getChannel() {
            return channel;
        }

        /**
         * Returns whether this entry is a pattern subscription.
         *
         * @return true if this entry is a pattern subscription, false if it is a channel subscription
         */
        public boolean isPattern() {
            return isPattern;
        }

        /**
         * @param channel the channel
         * @param isPattern true if the channel is a pattern, false otherwise
         */
        ChannelAndIsPattern(@NotNull String channel, boolean isPattern) {
            this.channel = channel;
            this.isPattern = isPattern;
            if (isPattern) {
                pathMatcher = FileSystems.getDefault().getPathMatcher("glob:" + channel);
            } else {
                pathMatcher = null;
            }
        }

        /**
         * Returns the hash code of the channel and pattern flag.
         *
         * @return the hash code
         */
        @Override
        public int hashCode() {
            return isPattern ? channel.hashCode() * 31 : channel.hashCode();
        }

        /**
         * Checks if this object is equal to another object.
         *
         * @param obj the object to compare to
         * @return true if the objects are equal, false otherwise
         */
        @Override
        public boolean equals(Object obj) {
            if (obj == this) {
                return true;
            }

            if (!(obj instanceof ChannelAndIsPattern other)) {
                return false;
            }

            if (isPattern != other.isPattern) {
                return false;
            }

            return channel.equals(other.channel);
        }

        /**
         * Checks if the given channel matches this channel.
         *
         * @param channel2 the channel to check
         * @return true if the channel matches, false otherwise
         */
        boolean isMatch(String channel2) {
            if (!isPattern) {
                return channel.equals(channel2);
            }

            return pathMatcher.matches(FileSystems.getDefault().getPath(channel2));
        }
    }

    /**
     * Map of socket addresses to TCP sockets. For connected clients.
     */
    public final ConcurrentHashMap<InetSocketAddress, TcpSocket> socketMap = new ConcurrentHashMap<>();

    /**
     * Returns the total number of connected clients.
     *
     * @return the total number of connected clients
     */
    public int connectedClientCount() {
        return socketMap.size();
    }

    /**
     * Map of channels to subscribed sockets. Eventloop means the net worker eventloop that owns the socket.
     */
    private final ConcurrentHashMap<ChannelAndIsPattern, ConcurrentHashMap<ITcpSocket, Eventloop>> subscribeByChannel = new ConcurrentHashMap<>();

    /**
     * Map of sockets to their subscriptions. The reverse view of {@link #subscribeByChannel}, needed because
     * the redis pubsub confirmation count is per client: how many channels (or patterns) that client still
     * holds after the operation.
     */
    private final ConcurrentHashMap<ITcpSocket, Set<ChannelAndIsPattern>> subscriptionsBySocket = new ConcurrentHashMap<>();

    /**
     * Returns a list of all subscribed channels.
     *
     * @return a list of all subscribed channels
     */
    public ArrayList<ChannelAndIsPattern> allSubscribeOnes() {
        return new ArrayList<>(subscribeByChannel.keySet());
    }

    /**
     * Returns the total number of subscribed clients.
     *
     * @return the total number of subscribed clients
     */
    public int subscribeClientCount() {
        var total = 0;
        for (var one : subscribeByChannel.values()) {
            total += one.size();
        }
        return total;
    }

    /**
     * @param socket the socket to check
     * @return {@code true} if the socket appears in any subscription map held by
     * this inspector, used by {@code CLIENT KILL TYPE pubsub} to match subscribed
     * sockets.
     */
    public boolean isSubscribed(ITcpSocket socket) {
        if (socket == null) {
            return false;
        }
        for (var sockets : subscribeByChannel.values()) {
            if (sockets.containsKey(socket)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Filters subscribed channels by a given channel and pattern flag.
     *
     * @param channel   the channel to filter by
     * @param isPattern true if the channel is a pattern, false otherwise
     * @return a list of filtered subscribed channels
     */
    public ArrayList<ChannelAndIsPattern> filterSubscribeOnesByChannel(@NotNull String channel, boolean isPattern) {
        var two = new ChannelAndIsPattern(channel, isPattern);
        ArrayList<ChannelAndIsPattern> oneList = new ArrayList<>();
        subscribeByChannel.forEach((one, value) -> {
            if (one.isMatch(channel) || two.isMatch(one.channel)) {
                oneList.add(one);
            }
        });
        return oneList;
    }

    /**
     * Subscribes a socket to a channel.
     *
     * @param channel   the channel to subscribe to
     * @param isPattern true if the channel is a pattern, false otherwise
     * @param socket    the socket to subscribe
     * @return the number of subscriptions of the same type (channel or pattern) this client holds after
     * the operation, like the redis confirmation count
     */
    public int subscribe(@NotNull String channel, boolean isPattern, ITcpSocket socket) {
        var one = new ChannelAndIsPattern(channel, isPattern);
        var sockets = subscribeByChannel.computeIfAbsent(one, k -> new ConcurrentHashMap<>());

        var veloUserData = (VeloUserDataInSocket) ((TcpSocket) socket).getUserData();
        Eventloop targetEventloop = null;
        if (veloUserData != null && veloUserData.netWorkerEventloop != null) {
            targetEventloop = veloUserData.netWorkerEventloop;
        }
        if (targetEventloop == null && netWorkerEventloopArray != null && netWorkerEventloopArray.length > 0) {
            var currentThreadId = Thread.currentThread().threadId();
            for (var eventloop : netWorkerEventloopArray) {
                if (eventloop.getEventloopThread() != null && eventloop.getEventloopThread().threadId() == currentThreadId) {
                    targetEventloop = eventloop;
                    break;
                }
            }
            if (targetEventloop == null) {
                targetEventloop = netWorkerEventloopArray[0];
            }
        }
        if (targetEventloop == null && slotWorkerEventloopArray != null && slotWorkerEventloopArray.length > 0) {
            var currentThreadId = Thread.currentThread().threadId();
            for (var eventloop : slotWorkerEventloopArray) {
                if (eventloop.getEventloopThread() != null && eventloop.getEventloopThread().threadId() == currentThreadId) {
                    targetEventloop = eventloop;
                    break;
                }
            }
            if (targetEventloop == null) {
                targetEventloop = slotWorkerEventloopArray[0];
            }
        }

        if (targetEventloop != null) {
            sockets.put(socket, targetEventloop);
            var subscriptions = subscriptionsBySocket.computeIfAbsent(socket, k -> ConcurrentHashMap.newKeySet());
            subscriptions.add(one);
            int count = 0;
            for (var subscription : subscriptions) {
                if (subscription.isPattern() == isPattern) {
                    count++;
                }
            }
            return count;
        }
        return sockets.size();
    }

    /**
     * Unsubscribes a socket from a channel.
     *
     * @param channel   the channel to unsubscribe from
     * @param isPattern true if the channel is a pattern, false otherwise
     * @param socket    the socket to unsubscribe
     * @return the number of subscriptions of the same type (channel or pattern) this client still holds
     * after the unsubscription, like the redis confirmation count
     */
    public int unsubscribe(@NotNull String channel, boolean isPattern, ITcpSocket socket) {
        var one = new ChannelAndIsPattern(channel, isPattern);
        subscribeByChannel.computeIfPresent(one, (k, sockets) -> {
            sockets.remove(socket);
            return sockets.isEmpty() ? null : sockets;
        });

        var subscriptions = subscriptionsBySocket.get(socket);
        if (subscriptions == null) {
            return 0;
        }

        subscriptions.remove(one);
        if (subscriptions.isEmpty()) {
            subscriptionsBySocket.remove(socket, subscriptions);
            return 0;
        }
        int remaining = 0;
        for (var subscription : subscriptions) {
            if (subscription.isPattern() == isPattern) {
                remaining++;
            }
        }
        return remaining;
    }

    /**
     * Returns the channels (or patterns) the socket is subscribed to, the list the redis no-argument
     * UNSUBSCRIBE / PUNSUBSCRIBE operates on.
     *
     * @param socket    the client socket
     * @param isPattern true for the pattern subscriptions, false for the channel ones
     * @return the subscribed names, possibly empty
     */
    public @NotNull ArrayList<String> subscriptionsOf(ITcpSocket socket, boolean isPattern) {
        var names = new ArrayList<String>();
        // for unit test
        if (socket == null) {
            return names;
        }

        var subscriptions = subscriptionsBySocket.get(socket);
        if (subscriptions == null) {
            return names;
        }

        for (var subscription : subscriptions) {
            if (subscription.isPattern() == isPattern) {
                names.add(subscription.getChannel());
            }
        }
        return names;
    }

    /**
     * Returns the number of sockets subscribed to a channel.
     *
     * @param channel   the channel to check
     * @param isPattern true if the channel is a pattern, false otherwise
     * @return the number of sockets subscribed to the channel
     */
    public int subscribeSocketCount(String channel, boolean isPattern) {
        var oneList = filterSubscribeOnesByChannel(channel, isPattern);
        if (oneList.isEmpty()) {
            return 0;
        }

        int count = 0;
        for (var one : oneList) {
            var sockets = subscribeByChannel.get(one);
            if (sockets != null) {
                count += sockets.size();
            }
        }
        return count;
    }

    /**
     * Callback interface for publishing messages to sockets.
     */
    public interface PublishWriteSocketCallback {
        /**
         * Performs an action with the given socket and reply.
         *
         * @param socket the socket to perform the action on
         * @param reply  the reply to send
         */
        void doWithSocket(ITcpSocket socket, Reply reply);
    }

    /**
     * Returns the number of the unique patterns all the clients are subscribed to.
     *
     * @return the number of the subscribed patterns
     */
    public int subscribePatternCount() {
        int count = 0;
        for (var entry : subscribeByChannel.entrySet()) {
            if (entry.getKey().isPattern() && !entry.getValue().isEmpty()) {
                count++;
            }
        }
        return count;
    }

    /**
     * Returns the subscribed channels, the pattern subscriptions are not included.
     * Redis lists only the channels with at least one subscriber, the clients subscribed to
     * patterns are excluded from PUBSUB CHANNELS.
     *
     * @param pattern the glob style pattern to match, null means all the channels
     * @return the list of the subscribed channels
     */
    public ArrayList<String> subscribeChannels(@Nullable String pattern) {
        var result = new ArrayList<String>();
        ChannelAndIsPattern matcher = null;
        if (pattern != null) {
            matcher = new ChannelAndIsPattern(pattern, true);
        }
        for (var entry : subscribeByChannel.entrySet()) {
            var one = entry.getKey();
            if (one.isPattern() || entry.getValue().isEmpty()) {
                continue;
            }
            if (matcher != null && !matcher.isMatch(one.getChannel())) {
                continue;
            }
            result.add(one.getChannel());
        }
        return result;
    }

    /**
     * Returns the number of sockets subscribed to the exact channel.
     * The pattern subscriptions are not counted, redis excludes them from PUBSUB NUMSUB.
     *
     * @param channel the channel to count
     * @return the number of sockets subscribed to the exact channel
     */
    public int exactSubscribeSocketCount(@NotNull String channel) {
        var sockets = subscribeByChannel.get(new ChannelAndIsPattern(channel, false));
        return sockets == null ? 0 : sockets.size();
    }

    /**
     * Publishes a message to all sockets subscribed to a channel.
     *
     * @param channel  the channel to publish to
     * @param reply    the reply to send
     * @param callback the callback to execute with each socket and reply
     * @return the number of sockets the message was published to
     */
    public int publish(String channel, Reply reply, PublishWriteSocketCallback callback) {
        var oneList = filterSubscribeOnesByChannel(channel, false);
        if (oneList.isEmpty()) {
            return 0;
        }

        int count = 0;
        for (var one : oneList) {
            count += publishOne(one, reply, callback);
        }
        return count;
    }

    /**
     * Publishes a message to all sockets subscribed to a specific channel and pattern.
     *
     * @param one      the channel and pattern
     * @param reply    the reply to send
     * @param callback the callback to execute with each socket and reply
     * @return the number of sockets the message was published to
     */
    private int publishOne(@NotNull ChannelAndIsPattern one, Reply reply, PublishWriteSocketCallback callback) {
        var sockets = subscribeByChannel.get(one);
        if (sockets == null) {
            return 0;
        }

        for (var map : sockets.entrySet()) {
            var socket = map.getKey();
            var targetEventloop = map.getValue();
            if (targetEventloop == null) {
                continue;
            }

            if (targetEventloop.getEventloopThread() == Thread.currentThread()) {
                callback.doWithSocket(socket, reply);
            } else {
                targetEventloop.execute(() -> callback.doWithSocket(socket, reply));
            }
        }
        return sockets.size();
    }

    /**
     * Maximum number of connections allowed.
     */
    private volatile int maxConnections = 1000;

    /**
     * Atomic counter for connection admission across net workers.
     * Incremented on connect, decremented on disconnect.
     * Replaces the non-atomic check-then-act of socketMap.size() >= maxConnections.
     */
    final AtomicInteger connectionCount = new AtomicInteger(0);

    /**
     * Monotonic id source for {@code CLIENT ID} / {@code CLIENT LIST}.
     * Stamped into {@link VeloUserDataInSocket#setClientId(long)} on each successful
     * {@link #onConnect(TcpSocket)}. Using a single global counter guarantees uniqueness
     * across the server lifetime, so {@code CLIENT KILL ID <n>} cannot misfire on a
     * {@code hashCode()} collision.
     */
    final AtomicLong nextClientId = new AtomicLong(0L);

    /**
     * Returns the maximum number of connections allowed.
     *
     * @return the maximum number of connections
     */
    public int getMaxConnections() {
        return maxConnections;
    }

    /**
     * Sets the maximum number of connections allowed.
     *
     * @param maxConnections the maximum number of connections to set
     */
    public void setMaxConnections(int maxConnections) {
        if (maxConnections <= 0) {
            throw new IllegalArgumentException("maxConnections must be > 0, given: " + maxConnections);
        }
        this.maxConnections = maxConnections;
    }

    /**
     * Configuration key for maximum connections in dynamic configuration.
     */
    public static final String MAX_CONNECTIONS_KEY_IN_DYN_CONFIG = "max_connections";

    /**
     * Atomically reserves a connection slot using compare-and-swap.
     * If the current count is at or above the limit, returns false (admission denied).
     *
     * @return true if a connection slot was reserved, false if the limit was reached
     */
    private boolean tryReserveConnection() {
        while (true) {
            int current = connectionCount.get();
            if (current >= maxConnections) {
                return false;
            }
            if (connectionCount.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    /**
     * Called when a socket connects.
     *
     * @param socket the socket that connected
     */
    @Override
    public void onConnect(TcpSocket socket) {
        if (isServerStopped) {
            log.warn("Inspector on connect, server stopped, close the socket");
            socket.close();
            return;
        }

        var veloUserData = createUserDataIfNotSet(socket);
        if (veloUserData.upstreamSessionInTcpClient != null) {
            // this socket is an outbound slave connection to upstream master
            // need not check max connections
            var remoteAddress = socket.getRemoteAddress();
            log.info("Inspector on repl connect, remote address={}, slot={}",
                    remoteAddress, veloUserData.upstreamSessionInTcpClient.slot());
            return;
        }

        if (!tryReserveConnection()) {
            log.warn("Inspector max connections reached={}, close the socket", maxConnections);
            socket.close();
            return;
        }

        // Stamp a monotonic client id before exposing the socket via socketMap so
        // CLIENT ID / CLIENT LIST see the same value CLIENT KILL ID <n> will use.
        if (veloUserData.getClientId() == 0L) {
            veloUserData.setClientId(nextClientId.incrementAndGet());
        }

        var remoteAddress = socket.getRemoteAddress();
        log.info("Inspector on connect, remote address={}, clientId={}", remoteAddress, veloUserData.getClientId());
        socketMap.put(remoteAddress, socket);

        var threadIndex = netWorkerIndex();
        if (threadIndex != -1) {
            connectedClientCountArray[threadIndex]++;
        }

        if (netWorkerEventloopArray != null && threadIndex >= 0 && threadIndex < netWorkerEventloopArray.length) {
            veloUserData.netWorkerEventloop = netWorkerEventloopArray[threadIndex];
        }
    }

    @Override
    public void onReadTimeout(TcpSocket socket) {

    }

    /**
     * Resolves the net worker index of the calling thread by looking its reactor up in this inspector's net
     * worker event loop array.
     *
     * @return the net worker index, or -1 when the calling thread does not run one of the net worker loops
     */
    private int netWorkerIndex() {
        var reactor = Reactor.getCurrentReactorOrNull();
        if (reactor == null || netWorkerEventloopArray == null) {
            return -1;
        }
        for (int i = 0; i < netWorkerEventloopArray.length; i++) {
            if (netWorkerEventloopArray[i] == reactor) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Resolves the slot worker index of the calling thread from its bound {@link ShardOwner}.
     *
     * @param what the checked operation, reported in the exception
     * @return the owning slot worker's index
     * @throws OwnershipViolationException when no owner is bound on the calling thread
     */
    private static int slotWorkerIndex(String what) {
        var owner = ShardOwner.current();
        if (owner == null) {
            throw new OwnershipViolationException(what, -1, -1, Thread.currentThread().threadId());
        }
        return owner.workerId();
    }

    @Override
    public void onRead(TcpSocket socket, ByteBuf buf) {
        var bytes = buf.readRemaining();
        var veloUserData = (VeloUserDataInSocket) socket.getUserData();
        assert veloUserData != null;
        veloUserData.netInBytesLength += bytes;

        var threadIndex = netWorkerIndex();
        if (threadIndex != -1) {
            netInBytesLengthArray[threadIndex] += bytes;
        } else {
            // when do repl, slot eventloop trigger read
            threadIndex = slotWorkerIndex("SocketInspector.onRead");
            assert threadIndex != -1;
            netInBytesLengthArray[ConfForGlobal.netWorkers + threadIndex] += bytes;
        }
    }

    @Override
    public void onReadEndOfStream(TcpSocket socket) {

    }

    @Override
    public void onReadError(TcpSocket socket, IOException e) {

    }

    @Override
    public void onWriteTimeout(TcpSocket socket) {

    }

    @Override
    public void onWrite(TcpSocket socket, ByteBuf buf, int bytes) {
        var veloUserData = (VeloUserDataInSocket) socket.getUserData();
        assert veloUserData != null;
        veloUserData.netOutBytesLength += bytes;

        var threadIndex = netWorkerIndex();
        if (threadIndex != -1) {
            netOutBytesLengthArray[threadIndex] += bytes;
        } else {
            // when async reply, slot eventloop trigger write
            threadIndex = slotWorkerIndex("SocketInspector.onWrite");
            assert threadIndex != -1;
            netOutBytesLengthArray[ConfForGlobal.netWorkers + threadIndex] += bytes;
        }

        // CLIENT KILL of the calling client defers the close to here (the reply bytes
        // have just been handed to the socket channel), mirroring Redis's
        // CLIENT CLOSE_AFTER_REPLY semantics. onWrite may run on a slot worker
        // (async-reply writes), so the close must go through the socket's own
        // reactor — closeEx checks the reactor thread unconditionally.
        // This hook only ever runs when bytes are written; when the reply is
        // suppressed (CLIENT REPLY OFF/SKIP) nobody writes anything, so the
        // pending flag is consumed by closeIfReplySuppressed instead.
        closeIfPending(socket, "after reply written");
    }

    /**
     * Consumes a pending {@code CLIENT KILL} self-close and closes {@code socket} on its own reactor.
     *
     * <p>Used by both halves of the deferred close:
     * <ul>
     *   <li>{@link #onWrite} — the reply of the killing command went out, Redis {@code CLOSE_AFTER_REPLY};</li>
     *   <li>{@link #closeIfReplySuppressed} — that reply was suppressed, so there is nothing to wait for.</li>
     * </ul>
     *
     * <p>The close is always submitted to the socket's own reactor because {@code TcpSocket.closeEx}
     * calls {@code checkInReactorThread} unconditionally (not behind ActiveJ's {@code Checks},
     * which are off in production), so calling {@code socket.close()} from the worker that produced
     * the reply — a slot worker for async replies — would throw and leave the connection open.
     *
     * @param socket the socket to close when a self-close is pending
     * @param reason log marker describing what triggered the close
     */
    private void closeIfPending(TcpSocket socket, String reason) {
        var veloUserData = (VeloUserDataInSocket) socket.getUserData();
        if (veloUserData == null || !veloUserData.isCloseAfterReply()) {
            return;
        }
        veloUserData.setCloseAfterReply(false);
        log.info("Inspector close client {}, remote address={}", reason, socket.getRemoteAddress());
        socket.getReactor().submit(socket::close);
    }

    /**
     * Closes {@code socket} when a {@code CLIENT KILL} self-close is pending but this command's reply
     * was suppressed ({@code CLIENT REPLY OFF} / {@code SKIP}).
     *
     * <p>{@link #onWrite} can only consume the flag when a reply is actually written; with the reply
     * suppressed no byte ever leaves the process and the self-killed connection would stay open
     * forever. Redis behaves the same way: {@code CLIENT_CLOSE_AFTER_REPLY} closes the client when its
     * reply is discarded rather than written.
     *
     * @param socket the client whose reply was suppressed
     */
    public void closeIfReplySuppressed(TcpSocket socket) {
        closeIfPending(socket, "after suppressed reply");
    }

    @Override
    public void onWriteError(TcpSocket socket, IOException e) {

    }

    /**
     * Called when a socket disconnects.
     *
     * @param socket the socket that disconnected
     */
    @Override
    public void onDisconnect(TcpSocket socket) {
        var remoteAddress = socket.getRemoteAddress();

        var veloUserData = (VeloUserDataInSocket) socket.getUserData();
        if (veloUserData != null && veloUserData.upstreamSessionInTcpClient != null) {
            var session = veloUserData.upstreamSessionInTcpClient;
            log.info("Inspector on repl disconnect, remote address={}, slot={}, sessionId={}",
                    remoteAddress, session.slot(), session.sessionId());
            return;
        }

        if (veloUserData != null && veloUserData.getDownstreamSessionId() != 0L && veloUserData.getDownstreamSlot() >= 0) {
            long downstreamSessionId = veloUserData.getDownstreamSessionId();
            short downstreamSlot = veloUserData.getDownstreamSlot();
            veloUserData.setDownstreamSessionId(0L);
            veloUserData.setDownstreamSlot((short) -1);
            var oneSlot = LocalPersist.getInstance().oneSlot(downstreamSlot);
            if (oneSlot != null && oneSlot.getDownstreamRegistry() != null) {
                // invoke, not post: a cleanup failure must be logged, never propagated out of the inspector
                SlotHub.invoke(downstreamSlot, ShardServices.unbound(), ctx -> {
                    ctx.slot().getDownstreamRegistry().onDisconnect(downstreamSessionId);
                    return null;
                }).whenException(e -> log.error("Downstream disconnect error, session id={}, slot={}",
                                downstreamSessionId, downstreamSlot, e));
            }
        }

        log.info("Inspector on disconnect, remote address={}", remoteAddress);
        var removed = socketMap.remove(remoteAddress);
        if (removed != null) {
            connectionCount.decrementAndGet();
        }

        // remove from subscribe by channel and prune emptied channel/pattern maps
        var subs = subscriptionsBySocket.remove(socket);
        if (subs != null) {
            for (var one : subs) {
                subscribeByChannel.computeIfPresent(one, (k, sockets) -> {
                    sockets.remove(socket);
                    return sockets.isEmpty() ? null : sockets;
                });
            }
        }

        // remove from blocking list
        BlockingList.removeBySocket(socket);

        // remove from blocking zset
        BlockingZSet.removeBySocket(socket);

        // Self-protection only, same shape as onRead/onWrite above. Every TcpSocket close path
        // runs on the socket's own reactor (closeEx calls checkInReactorThread unconditionally),
        // so in production this is always a net worker thread and threadIndex is never -1.
        // The guard only matters for a caller that closes a socket from elsewhere (a test, a
        // tool, a future code path): without it connectedClientCountArray[-1]-- throws
        // ArrayIndexOutOfBoundsException and the per-worker client count drifts.
        var threadIndex = netWorkerIndex();
        if (threadIndex != -1) {
            connectedClientCountArray[threadIndex]--;
        }
    }

    @Override
    public <T extends TcpSocket.Inspector> @Nullable T lookup(Class<T> type) {
        return null;
    }

    /** Clears all subscriptions, socket mappings, and resets the connection count to zero. */
    public void clearAll() {
        subscribeByChannel.clear();
        subscriptionsBySocket.clear();

        socketMap.clear();
        connectionCount.set(0);
    }
}
