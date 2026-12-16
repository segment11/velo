package io.velo.command;

import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.net.socket.tcp.TcpSocket;
import io.velo.ShardOpts;
import io.velo.ShardStorage;
import io.velo.SlotHub;
import io.velo.BaseCommand;
import io.velo.CompressedValue;
import io.velo.ConfForGlobal;
import io.velo.decode.Request;
import io.velo.SocketInspector;
import io.velo.VeloUserDataInSocket;
import org.jetbrains.annotations.Nullable;
import io.velo.dyn.CachedGroovyClassLoader;
import io.velo.dyn.RefreshLoader;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
import io.velo.reply.EmptyReply;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;
import io.velo.reply.NilReply;
import io.velo.reply.OKReply;
import io.velo.reply.Reply;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Set;

/**
 * Handles Redis commands starting with letter 'C'.
 * This includes commands like CLIENT, CLUSTER, COMMAND, CONFIG, COPY, etc.
 */
public class CGroup extends BaseCommand {
    static {
        CommandRegistry.register(new CommandEntry(
                "client", -2,
                Set.of("loading", "stale"),
                0, 0, 0,
                Set.of("@connection"),
                "connection",
                "A container for client connection commands.",
                "2.4.0", "Depends on subcommand."));
        CommandRegistry.register(new CommandEntry(
                "cluster", -2,
                Set.of("loading", "stale"),
                0, 0, 0,
                Set.of("@admin", "@slow", "@dangerous"),
                "cluster",
                "A container for cluster management commands.",
                "3.0.0", "Depends on subcommand."));
        CommandRegistry.register(new CommandEntry(
                "clusterx", -2,
                Set.of("loading", "stale"),
                0, 0, 0,
                Set.of("@admin", "@slow", "@dangerous"),
                "cluster",
                "A container for Velo cluster extension commands.",
                "1.0.0", "Depends on subcommand."));
        CommandRegistry.register(new CommandEntry(
                "command", -1,
                Set.of("loading", "stale"),
                0, 0, 0,
                Set.of("@connection", "@slow"),
                "server",
                "Returns detailed information about all commands.",
                "2.8.13", "O(N) where N is the total number of Redis commands"));
        CommandRegistry.register(new CommandEntry(
                "config", -2,
                Set.of("loading", "stale"),
                0, 0, 0,
                Set.of("@admin", "@slow", "@dangerous"),
                "server",
                "A container for runtime configuration commands.",
                "2.0.0", "Depends on subcommand."));
        CommandRegistry.register(new CommandEntry(
                "copy", -3,
                Set.of("write", "denyoom"),
                1, 2, 1,
                Set.of("@keyspace", "@write", "@slow"),
                "generic",
                "Copy the value of a key to a new key.",
                "6.2.0", "O(N) worst case for collections"));
    }

    /**
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public CGroup(String cmd, byte[][] data, ITcpSocket socket) {
        super(cmd, data, socket);
    }

    /**
     * Parses slot information from the command.
     *
     * @param cmd        the command name
     * @param data       the command arguments
     * @param slotNumber current slot number
     * @return list containing slot with key hash, or empty list
     */
    @Override
    public ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        ArrayList<SlotWithKeyHash> slotWithKeyHashList = new ArrayList<>();

        if ("copy".equals(cmd)) {
            if (data.length < 3) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            slotWithKeyHashList.add(slot(data[2], slotNumber));
            return slotWithKeyHashList;
        }

        // client can use any slot
        return slotWithKeyHashList;
    }

    /**
     * Handles the command and returns the reply.
     *
     * @return the reply for this command
     */
    @Override
    public CommandResult handle() {
        if ("client".equals(cmd)) {
            return client();
        }

        if ("cluster".equals(cmd) || "clusterx".equals(cmd)) {
            return clusterx();
        }

        if ("command".equals(cmd)) {
            return command();
        }

        if ("config".equals(cmd)) {
            return config();
        }

        if ("copy".equals(cmd)) {
            return copy();
        }

        // the command is not implemented, redis answers an unknown command error
        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    /**
     * Sub-commands of {@code CLIENT} that Velo cannot yet support; reported as {@link ErrorReply#NOT_SUPPORT}
     * so clients that issue them (e.g. client-side caching, tracking, pause) get a clear error
     * instead of a silent nil or accidental no-op.
     */
    private static final ErrorReply CLIENT_SUBCOMMAND_UNSUPPORTED = ErrorReply.NOT_SUPPORT;

    private Reply client() {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        var subCmd = new String(data[1]).toLowerCase();
        if ("getname".equals(subCmd)) {
            if (data.length != 2) {
                return ErrorReply.FORMAT;
            }

            var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
            var clientName = veloUserData.getClientName();
            return clientName == null ? NilReply.INSTANCE : new BulkReply(clientName);
        }

        if ("id".equals(subCmd)) {
            if (data.length != 2) {
                return ErrorReply.FORMAT;
            }
            // Prefer the monotonic clientId stamped at onConnect so CLIENT KILL ID <n> targets
            // the same value we report here. Fall back to hashCode() for callers that synthesized
            // a user data object without going through onConnect.
            var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
            var clientId = veloUserData.getClientId();
            return new IntegerReply(clientId != 0L ? clientId : socket.hashCode());
        }

        if ("info".equals(subCmd)) {
            if (data.length != 2) {
                return ErrorReply.FORMAT;
            }
            var clientInfo = SocketInspector.getClientInfo(socket);
            return new BulkReply(clientInfo);
        }

        if ("list".equals(subCmd)) {
            return clientList();
        }

        if ("reply".equals(subCmd)) {
            if (data.length != 3) {
                return ErrorReply.FORMAT;
            }

            var replyModeStr = new String(data[2]).toLowerCase();
            // Redis rejects unknown CLIENT REPLY modes with a syntax error; validate
            // before touching the stored mode so a typo cannot silently act as ON.
            switch (replyModeStr) {
                case "on", "off", "skip" -> {
                }
                default -> {
                    return ErrorReply.SYNTAX;
                }
            }
            var replyMode = VeloUserDataInSocket.ReplyMode.from(replyModeStr);

            var remoteAddress = ((TcpSocket) socket).getRemoteAddress();
            log.warn("Client {} change reply mode={}", remoteAddress, replyMode);

            var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
            veloUserData.setReplyMode(replyMode);
            return replyMode == VeloUserDataInSocket.ReplyMode.on ? OKReply.INSTANCE : EmptyReply.INSTANCE;
        }

        if ("setinfo".equals(subCmd)) {
            if (data.length != 4 && data.length != 6) {
                return ErrorReply.FORMAT;
            }

            var veloUserData = SocketInspector.createUserDataIfNotSet(socket);

            final String optionLibName = "lib-name";
            final String optionLibVer = "lib-ver";
            for (int i = 2; i < data.length; i += 2) {
                var option = new String(data[i]).toLowerCase();
                if (optionLibName.equals(option)) {
                    veloUserData.setLibName(new String(data[i + 1]));
                } else if (optionLibVer.equals(option)) {
                    veloUserData.setLibVer(new String(data[i + 1]));
                } else {
                    return ErrorReply.SYNTAX;
                }
            }

            return OKReply.INSTANCE;
        }

        if ("setname".equals(subCmd)) {
            if (data.length != 3) {
                return ErrorReply.FORMAT;
            }

            // Redis restricts client names to printable ASCII 0x21..0x7E (no spaces,
            // newlines or special characters) so CLIENT LIST lines stay parseable.
            var nameBytes = data[2];
            for (byte b : nameBytes) {
                if (b < 0x21 || b > 0x7E) {
                    return new ErrorReply("Client names cannot contain spaces, newlines or special characters.");
                }
            }

            // Redis treats setting an empty name as removing the current name
            var clientName = nameBytes.length == 0 ? null : new String(nameBytes);
            var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
            veloUserData.setClientName(clientName);
            return OKReply.INSTANCE;
        }

        if ("kill".equals(subCmd)) {
            if (data.length < 3) {
                return ErrorReply.FORMAT;
            }

            var filter = parseClientKillFilter();
            if (filter == null) {
                return ErrorReply.SYNTAX;
            }
            return killClientsMatching(filter);
        }

        // ----- safe no-op compatibility flags (Task 5) -----
        // Velo does not implement client-side eviction or LRU/LFU nudging, so the
        // CLIENT NO-EVICT and CLIENT NO-TOUCH flags are accepted as compatibility
        // no-ops. The on/off value is parsed for arity and recognized vocabulary.
        if ("no-evict".equals(subCmd) || "no-touch".equals(subCmd)) {
            if (data.length != 3) {
                return ErrorReply.FORMAT;
            }
            var value = new String(data[2]).toLowerCase();
            if (!"on".equals(value) && !"off".equals(value)) {
                return ErrorReply.SYNTAX;
            }
            return OKReply.INSTANCE;
        }

        // ----- explicitly unsupported stateful subcommands (Task 6) -----
        // These drive server-side behavior Velo has not implemented: invalidation
        // tracking, redirect slot for tracking, request admission pausing, blocked-
        // client unblocking. We surface NOT_SUPPORT so clients do not silently no-op.
        if ("caching".equals(subCmd)
                || "getredir".equals(subCmd)
                || "tracking".equals(subCmd)
                || "trackinginfo".equals(subCmd)
                || "pause".equals(subCmd)
                || "unpause".equals(subCmd)
                || "unblock".equals(subCmd)) {
            return CLIENT_SUBCOMMAND_UNSUPPORTED;
        }

        // Unknown CLIENT subcommand — Redis returns ERR syntax error. Returning SYNTAX
        // here (instead of the historical NilReply.INSTANCE) catches typos early.
        return ErrorReply.SYNTAX;
    }

    /**
     * CLIENT LIST — emits one {@link SocketInspector#getClientInfo} line per connected
     * socket. No {@code TYPE}/{@code ID} filters are recognized yet; any extra argument
     * is rejected as a format error to surface a likely bug in the caller.
     */
    private Reply clientList() {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var socketInspector = localPersist.getSocketInspector();
        if (socketInspector == null) {
            return new BulkReply(new byte[0]);
        }

        var sb = new StringBuilder();
        var snapshot = new ArrayList<>(socketInspector.socketMap.values());
        for (var s : snapshot) {
            if (s != null) {
                sb.append(SocketInspector.getClientInfo(s));
            }
        }
        return new BulkReply(sb.toString().getBytes());
    }

    /**
     * Parsed view of a {@code CLIENT KILL} filter form. {@code skipMe} defaults to true
     * to match Redis — except for the legacy 3-arg form, where Redis sets {@code skipme = 0}
     * ("with the old form, you can kill yourself") and {@code oldForm} is true. All other
     * fields are optional; only the set ones are matched.
     */
    private record ClientKillFilter(
            Long id,
            String type,
            String user,
            String addr,
            String laddr,
            boolean skipMe,
            Long maxAgeSeconds,
            boolean oldForm
    ) {
    }

    /**
     * Parses the filter form of {@code CLIENT KILL}. Returns {@code null} on any
     * unknown filter, malformed value, or odd arg count.
     */
    private ClientKillFilter parseClientKillFilter() {
        // Legacy form: CLIENT KILL ip:port (exactly three args, second is the addr).
        if (data.length == 3) {
            var legacyAddr = new String(data[2]);
            if (legacyAddr.contains(":")) {
                // Redis sets skipme=0 for the old form: the caller can kill itself
                return new ClientKillFilter(null, null, null, legacyAddr, null, false, null, true);
            }
            // data.length == 3 with no colon in arg[2] is malformed — fall through to SYNTAX.
            return null;
        }

        Long id = null;
        String type = null;
        String user = null;
        String addr = null;
        String laddr = null;
        boolean skipMe = true;
        Long maxAgeSeconds = null;

        for (int i = 2; i < data.length; i += 2) {
            if (i + 1 >= data.length) {
                return null;
            }
            var name = new String(data[i]).toLowerCase();
            var value = new String(data[i + 1]);
            switch (name) {
                case "id" -> {
                    try {
                        id = Long.parseLong(value);
                    } catch (NumberFormatException e) {
                        return null;
                    }
                }
                case "type" -> {
                    var lower = value.toLowerCase();
                    if (!isSupportedClientKillType(lower)) {
                        return null;
                    }
                    type = lower;
                }
                case "user" -> user = value;
                case "addr" -> addr = value;
                case "laddr" -> laddr = value;
                case "skipme" -> {
                    if ("yes".equalsIgnoreCase(value)) {
                        skipMe = true;
                    } else if ("no".equalsIgnoreCase(value)) {
                        skipMe = false;
                    } else {
                        return null;
                    }
                }
                case "maxage" -> {
                    try {
                        maxAgeSeconds = Long.parseLong(value);
                        if (maxAgeSeconds < 0) {
                            return null;
                        }
                    } catch (NumberFormatException e) {
                        return null;
                    }
                }
                default -> {
                    return null;
                }
            }
        }

        return new ClientKillFilter(id, type, user, addr, laddr, skipMe, maxAgeSeconds, false);
    }

    /**
     * Recognized {@code TYPE} filter values. Only {@code normal} and {@code pubsub}
     * are honored at match time. {@code master} is accepted in parsing (Redis
     * compatibility) but never matches because Velo has no incoming master
     * connection role. {@code slave} and {@code replica} are rejected at parse time
     * with SYNTAX because real replication sockets are not tracked in
     * {@link SocketInspector#socketMap} (their {@code onConnect} returns early), so
     * Velo cannot iterate them in {@code CLIENT KILL}.
     */
    private static boolean isSupportedClientKillType(String type) {
        return "normal".equals(type)
                || "pubsub".equals(type)
                || "master".equals(type);
    }

    /**
     * Returns the logical Redis client type for {@code candidate} based on what Velo
     * tracks: {@code pubsub} for sockets that appear in any subscription map,
     * {@code normal} otherwise. The {@code replica} return is retained defensively
     * (real repl sockets are short-circuited in {@link SocketInspector#onConnect} and
     * never reach {@code socketMap}); the {@code slave}/{@code replica} parse-time
     * rejection in {@link #isSupportedClientKillType(String)} makes this branch
     * unreachable for {@code CLIENT KILL} but keeps the method honest about what it
     * could observe.
     */
    private String clientType(ITcpSocket candidate) {
        var ud = (VeloUserDataInSocket) ((TcpSocket) candidate).getUserData();
        if (ud != null && (ud.getDownstreamSessionId() != 0L || ud.getUpstreamSessionInTcpClient() != null)) {
            return "replica";
        }
        var inspector = localPersist.getSocketInspector();
        if (inspector != null && inspector.isSubscribed(candidate)) {
            return "pubsub";
        }
        return "normal";
    }

    /**
     * Decides whether a candidate socket matches a parsed filter.
     */
    private boolean matchesClientKillFilter(ITcpSocket candidate, ClientKillFilter filter) {
        if (filter.skipMe() && candidate == socket) {
            return false;
        }
        if (filter.id() != null) {
            var ud = (VeloUserDataInSocket) ((TcpSocket) candidate).getUserData();
            if (ud == null || ud.getClientId() != filter.id()) {
                return false;
            }
        }
        if (filter.type() != null) {
            // Only normal / pubsub / master are accepted in parsing (see
            // isSupportedClientKillType). master never matches because Velo has
            // no incoming master connection concept, so a TYPE master filter
            // always returns 0 killed — which is the documented Redis-compatible
            // behavior on a non-replica server.
            var t = clientType(candidate);
            if (!filter.type().equals(t)) {
                return false;
            }
        }
        if (filter.user() != null) {
            var authUser = SocketInspector.getAuthUser(candidate);
            var user = authUser == null ? "default" : authUser;
            if (!filter.user().equals(user)) {
                return false;
            }
        }
        if (filter.addr() != null) {
            // Normalize through ip:port so the comparison is in the same
            // form CLIENT LIST emits, not InetSocketAddress.toString() which
            // prepends "host/" for resolved hostnames. Velo is IPv4 only.
            var remoteSocketAddress = ((TcpSocket) candidate).getRemoteAddress();
            var inetAddr = remoteSocketAddress.getAddress();
            var addrString = inetAddr == null ? remoteSocketAddress.getHostString() : inetAddr.getHostAddress();
            var remoteAddress = addrString + ":" + remoteSocketAddress.getPort();
            if (!filter.addr().equals(remoteAddress)) {
                return false;
            }
        }
        if (filter.laddr() != null) {
            // LADDR is best-effort: Velo reports the configured announced address (see
            // SocketInspector#getClientInfo) as laddr=, so the kill filter must compare
            // against the same value — not the raw bind address (which may be 0.0.0.0).
            if (!filter.laddr().equals(ConfForGlobal.announcedHostPortString())) {
                return false;
            }
        }
        if (filter.maxAgeSeconds() != null) {
            var ud = SocketInspector.createUserDataIfNotSet(candidate);
            var ageSeconds = (System.currentTimeMillis() - ud.getConnectedTimeMillis()) / 1000L;
            if (ageSeconds < filter.maxAgeSeconds()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Iterates the current socket map and closes every match on its owning reactor
     * close a socket owned by a different net-worker reactor
     */
    private Reply killClientsMatching(ClientKillFilter filter) {
        var socketInspector = localPersist.getSocketInspector();
        if (socketInspector == null) {
            return new IntegerReply(0L);
        }

        int killed = 0;
        var snapshot = new ArrayList<>(socketInspector.socketMap.entrySet());
        for (var entry : snapshot) {
            var addr = entry.getKey();
            var s = entry.getValue();
            if (s == null) {
                continue;
            }
            if (!matchesClientKillFilter(s, filter)) {
                continue;
            }
            if (s == socket) {
                // The caller killed itself: defer the close until after its reply is
                // written (Redis CLIENT CLOSE_AFTER_REPLY) — handled in
                // SocketInspector.onWrite, so the +OK is not lost to a closed socket.
                SocketInspector.createUserDataIfNotSet(s).setCloseAfterReply(true);
                killed++;
                log.info("Client kill scheduled after reply, addr={}", addr);
                continue;
            }
            try {
                s.getReactor().submit(() -> {
                    try {
                        s.close();
                    } catch (Exception ex) {
                        log.warn("Client kill close error, addr={}, msg={}", addr, ex.getMessage());
                    }
                });
                killed++;
                log.info("Client kill scheduled, addr={}, remaining_in_filter={}", addr, killed);
            } catch (Exception e) {
                log.warn("Client kill error, addr={}, msg={}", addr, e.getMessage());
            }
        }

        log.info("Client kill complete, killed={}", killed);
        // Redis old form replies +OK on success / -ERR No such client on miss;
        // the filter form replies the number of killed clients.
        if (filter.oldForm()) {
            return killed == 0 ? new ErrorReply("No such client") : OKReply.INSTANCE;
        }
        return new IntegerReply(killed);
    }

    private final CachedGroovyClassLoader cl = CachedGroovyClassLoader.getInstance();

    private CommandResult clusterx() {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        var scriptText = RefreshLoader.getScriptText("/dyn/src/io/velo/script/ClusterxCommandHandle.groovy");

        var variables = new HashMap<String, Object>();
        variables.put("cGroup", this);
        return (CommandResult) cl.eval(scriptText, variables);
    }

    private CommandResult command() {
        // No arity guard here: bare COMMAND (data.length == 1) is valid and is handled
        // by the script (CommandCommand.handle: data.length == 1 -> info()).
        var scriptText = RefreshLoader.getScriptText("/dyn/src/io/velo/script/CommandCommandHandle.groovy");

        var variables = new HashMap<String, Object>();
        variables.put("cGroup", this);
        return (CommandResult) cl.eval(scriptText, variables);
    }

    private CommandResult config() {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        var scriptText = RefreshLoader.getScriptText("/dyn/src/io/velo/script/ConfigCommandHandle.groovy");

        var variables = new HashMap<String, Object>();
        variables.put("cGroup", this);
        return (CommandResult) cl.eval(scriptText, variables);
    }

    private CommandResult copy() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var srcKeyBytes = data[1];
        var dstKeyBytes = data[2];
        if (srcKeyBytes.length > CompressedValue.KEY_MAX_LENGTH || dstKeyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        boolean replace = false;
        for (int i = 3; i < data.length; i++) {
            var option = new String(data[i]);
            if ("replace".equalsIgnoreCase(option)) {
                replace = true;
            } else if ("db".equalsIgnoreCase(option)) {
                if (i + 1 >= data.length) {
                    return ErrorReply.SYNTAX;
                }
                long dbId;
                try {
                    dbId = Long.parseLong(new String(data[++i]));
                } catch (NumberFormatException e) {
                    return ErrorReply.INVALID_INTEGER;
                }
                // Velo has a single logical db; mirror the Redis standalone error for other ids
                if (dbId != 0) {
                    return new ErrorReply("DB index is out of range");
                }
            } else {
                // unknown option — Redis replies a syntax error instead of ignoring it
                return ErrorReply.SYNTAX;
            }
        }

        // Redis rejects copying onto the same key (checked after option parsing, before the source lookup)
        if (Arrays.equals(srcKeyBytes, dstKeyBytes)) {
            return new ErrorReply("source and destination objects are the same");
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var srcCv = getCv(slotWithKeyHash);
        if (srcCv == null) {
            return IntegerReply.REPLY_0;
        }

        var dstSlotWithKeyHash = slotWithKeyHashListParsed.getLast();
        if (!isCrossRequestWorker) {
            if (exists(dstSlotWithKeyHash) && !replace) {
                return IntegerReply.REPLY_0;
            }

            setCv(srcCv, dstSlotWithKeyHash);
            return IntegerReply.REPLY_1;
        }

        // current slot worker is src key slot's slot worker
        var dstSlot = dstSlotWithKeyHash.slot();
        var dstOneSlot = localPersist.oneSlot(dstSlot);

        var asyncReply = new AsyncReply();

        boolean finalReplace = replace;
        final ShardOpts opts = shardOpts();
        // hoisted: a Request is a plain value, so capturing it is not a capture of this command
        final @Nullable Request req = this.request;
        SlotHub.post(dstSlot, servicesSnapshot(), ctx -> {
            try {
                if (ShardStorage.exists(ctx, opts, dstSlotWithKeyHash) && !finalReplace) {
                    asyncReply.complete(IntegerReply.REPLY_0);
                    return;
                }

                var lsn = ShardStorage.setCv(ctx, opts, srcCv, dstSlotWithKeyHash);
                if (req != null) {
                    // before asyncReply.complete: the completion publishes the attribution to the net worker
                    req.recordWrite(dstSlot, lsn);
                }
                asyncReply.complete(IntegerReply.REPLY_1);
            } catch (Exception e) {
                log.error("Copy cross slot error, dst slot={}", dstSlot, e);
                // the async reply must always complete or the client connection hangs;
                // error serialization builds the error reply from getMessage(), and
                // e.g. CannotReadException carries a null message, so wrap with one
                asyncReply.completeExceptionally(new RuntimeException(
                        e.getMessage() != null ? e.getMessage() : "copy failed: " + e.getClass().getSimpleName(), e));
            }
        }, "CGroup.copyCrossWorker");

        return asyncReply;
    }
}
