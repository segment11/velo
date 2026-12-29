package io.velo.command;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.concurrent.CompletionException;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.activej.net.socket.tcp.ITcpSocket;
import org.jetbrains.annotations.Nullable;

import io.velo.BaseCommand;
import io.velo.ConfForSlot;
import io.velo.RequestHandler;
import io.velo.SocketInspector;
import io.velo.decode.Request;
import io.velo.persist.OneSlot;
import io.velo.repl.Repl;
import io.velo.repl.ReplRequest;
import io.velo.repl.v2.DownstreamRegistry;
import io.velo.repl.v2.ReplErrorCode;
import io.velo.repl.v2.ReplMessageType;
import io.velo.repl.v2.ReplPayloads;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.NilReply;
import io.velo.reply.Reply;

/**
 * Thin server-side X-REPL v2 replication command handler.
 *
 * <p>Dispatches inbound framed X-REPL v2 requests ({@code HELLO}, {@code SNAPSHOT_NEXT},
 * {@code FETCH}, {@code BYE}) directly to the owning slot's {@link DownstreamRegistry},
 * bridging deferred long-poll {@code FETCH} futures onto ActiveJ {@link AsyncReply}.
 */
public class XGroup extends BaseCommand {

    /**
     * Sub-command keyword used to fetch slot configuration metadata over {@code GET x_repl,...}.
     */
    public static final String X_CONF_FOR_SLOT_AS_SUB_CMD = "x_conf_for_slot";

    /**
     * Sub-command keyword used to query the first connected downstream replica address for a slot.
     */
    public static final String X_GET_FIRST_SLAVE_LISTEN_ADDRESS_AS_SUB_CMD = "x_get_first_slave_listen_address";

    /**
     * Key prefix used to dispatch {@code x_repl} admin queries when sent via {@code GET}.
     */
    public static final String X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH = "x_repl";

    /**
     * Pub/Sub channel bytes for master switch notifications.
     */
    public static final byte[] X_MASTER_SWITCH_PUBLISH_CHANNEL_BYTES = "+switch-master".getBytes(StandardCharsets.UTF_8);

    /**
     * @param cmd    the command string
     * @param data   the command arguments
     * @param socket the TCP socket
     */
    public XGroup(String cmd, byte[][] data, ITcpSocket socket) {
        super(cmd, data, socket);
    }

    /**
     * @param cmd            the command string
     * @param data           the command arguments
     * @param socket         the TCP socket
     * @param requestHandler the request handler
     * @param request        the decoded request
     */
    public XGroup(String cmd, byte[][] data, ITcpSocket socket, RequestHandler requestHandler, Request request) {
        super(cmd, data, socket);
        super.init(requestHandler);
        this.slotWithKeyHashListParsed = request.getSlotWithKeyHashList();
        this.isCrossRequestWorker = request.isCrossRequestWorker();
        this.request = request;
    }

    @Override
    public ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        ArrayList<SlotWithKeyHash> slotWithKeyHashList = new ArrayList<>();
        if (data.length < 2) {
            return slotWithKeyHashList;
        }
        if (!"slot".equals(new String(data[1], StandardCharsets.UTF_8))) {
            return slotWithKeyHashList;
        }
        if (data.length < 4) {
            return slotWithKeyHashList;
        }

        short slot;
        try {
            slot = Short.parseShort(new String(data[2], StandardCharsets.UTF_8));
        } catch (NumberFormatException ignored) {
            return slotWithKeyHashList;
        }

        if (slot < 0) {
            return slotWithKeyHashList;
        }
        if (slot >= slotNumber) {
            slot = (short) (slot % slotNumber);
        }

        slotWithKeyHashList.add(new SlotWithKeyHash(slot, 0, 0L));
        return slotWithKeyHashList;
    }

    @Override
    public CommandResult handle() {
        if (!X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH.equals(cmd)) {
            return ErrorReply.UNKNOWN_COMMAND(cmd);
        }

        if (data.length < 2) {
            return NilReply.INSTANCE;
        }

        var subCmd = new String(data[1], StandardCharsets.UTF_8);
        if (X_CONF_FOR_SLOT_AS_SUB_CMD.equals(subCmd)) {
            var checkValuesFromMaster = ConfForSlot.global.getSlaveCheckValues();
            var objectMapper = new ObjectMapper();
            try {
                return new BulkReply(objectMapper.writeValueAsString(checkValuesFromMaster));
            } catch (JsonProcessingException e) {
                return new ErrorReply(e.getMessage());
            }
        }

        if (slotWithKeyHashListParsed == null || slotWithKeyHashListParsed.isEmpty() || data.length < 4) {
            return ErrorReply.SYNTAX;
        }

        var subCmd2 = new String(data[3], StandardCharsets.UTF_8);
        if (X_GET_FIRST_SLAVE_LISTEN_ADDRESS_AS_SUB_CMD.equals(subCmd2)) {
            var slot = slotWithKeyHashListParsed.getFirst().slot();
            var oneSlot = localPersist.oneSlot(slot);
            if (oneSlot == null || oneSlot.getDownstreamRegistry() == null) {
                return NilReply.INSTANCE;
            }
            var sessions = oneSlot.getDownstreamRegistry().sessionsSnapshot();
            if (sessions.isEmpty()) {
                return NilReply.INSTANCE;
            }
            return new BulkReply(sessions.getFirst().announceAddr());
        }

        return NilReply.INSTANCE;
    }

    /**
     * Handles an inbound server-side X-REPL v2 protocol frame on the owning slot worker thread.
     *
     * @param replRequest decoded X-REPL v2 frame
     * @return immediate {@link Repl.ReplReply} or {@link AsyncReply} for parked long-poll {@code FETCH}
     */
    public CommandResult handleReplRequest(@Nullable ReplRequest replRequest) {
        if (replRequest == null) {
            return Repl.emptyReply();
        }

        short slot = replRequest.getSlot();
        long sessionId = replRequest.getSessionId();
        var type = replRequest.getType();
        var payloadBytes = replRequest.getData();

        var oneSlots = localPersist.oneSlots();
        var oneSlot = (oneSlots != null && slot >= 0 && slot < oneSlots.length) ? oneSlots[slot] : null;
        if (oneSlot == null || oneSlot.getDownstreamRegistry() == null) {
            return Repl.error(sessionId, slot, ReplErrorCode.NOT_SERVING, "Slot " + slot + " is not initialized");
        }

        var registry = oneSlot.getDownstreamRegistry();
        try {
            return switch (type) {
                case HELLO -> handleHello(oneSlot, registry, sessionId, slot, payloadBytes);
                case SNAPSHOT_NEXT -> handleSnapshotNext(oneSlot, registry, sessionId, slot, payloadBytes);
                case FETCH -> handleFetch(oneSlot, registry, sessionId, slot, payloadBytes);
                case BYE -> handleBye(registry, sessionId, slot, payloadBytes);
                default -> Repl.error(sessionId, slot, ReplErrorCode.INTERNAL,
                        "Unsupported server-side X-REPL message type: " + type);
            };
        } catch (IllegalArgumentException e) {
            log.warn("Malformed X-REPL {} payload for slot={}, sessionId={}: {}", type, slot, sessionId, e.getMessage());
            return Repl.error(sessionId, slot, ReplErrorCode.INCOMPATIBLE, e.getMessage());
        } catch (Exception e) {
            log.error("Error handling X-REPL {} for slot={}, sessionId={}", type, slot, sessionId, e);
            return Repl.error(sessionId, slot, ReplErrorCode.INTERNAL, e.getMessage());
        }
    }

    private Reply handleHello(OneSlot oneSlot, DownstreamRegistry registry,
                              long sessionId, short slot, byte[] payloadBytes) throws IOException {
        var req = ReplPayloads.HelloPayload.decode(payloadBytes);
        if (oneSlot.isServingSlotForDownstream()
                && oneSlot.getDynConfig() != null
                && !oneSlot.getDynConfig().isBinlogOn()) {
            oneSlot.getDynConfig().setBinlogOn(true);
        }

        var wireReply = registry.handleHello(sessionId, req);
        if (wireReply.type() == ReplMessageType.HI && socket != null) {
            var ud = SocketInspector.createUserDataIfNotSet(socket);
            ud.setDownstreamSlot(slot);
            ud.setDownstreamSessionId(sessionId);
        }
        return toReplReply(sessionId, slot, wireReply);
    }

    private CommandResult handleSnapshotNext(OneSlot oneSlot, DownstreamRegistry registry,
                                             long sessionId, short slot, byte[] payloadBytes) {
        var req = ReplPayloads.SnapshotNextPayload.decode(payloadBytes);
        var result = registry.handleSnapshotNext(sessionId, req, timerSchedulerFor(oneSlot));
        return toCommandResult(sessionId, slot, result);
    }

    private CommandResult handleFetch(OneSlot oneSlot, DownstreamRegistry registry,
                                      long sessionId, short slot, byte[] payloadBytes) {
        var req = ReplPayloads.FetchPayload.decode(payloadBytes);
        var result = registry.handleFetch(sessionId, req, timerSchedulerFor(oneSlot));
        return toCommandResult(sessionId, slot, result);
    }

    private static DownstreamRegistry.TimerScheduler timerSchedulerFor(OneSlot oneSlot) {
        var loop = oneSlot.getSlotWorkerEventloop();
        return (delayMs, task) -> {
            if (loop == null) {
                return () -> {
                };
            }
            var scheduled = loop.delay(delayMs, task);
            return scheduled::cancel;
        };
    }

    private static CommandResult toCommandResult(long sessionId, short slot, DownstreamRegistry.HandleResult result) {
        return switch (result) {
            case DownstreamRegistry.SyncResult(var wireReply) -> toReplReply(sessionId, slot, wireReply);
            case DownstreamRegistry.DeferredResult(var future) -> {
                var asyncReply = new AsyncReply();
                future.whenComplete((wireReply, err) -> {
                    Reply finalReply;
                    if (err != null) {
                        Throwable cause = err instanceof CompletionException ce && ce.getCause() != null ? ce.getCause() : err;
                        String msg = cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName();
                        finalReply = Repl.error(sessionId, slot, ReplErrorCode.INTERNAL, msg);
                    } else {
                        finalReply = toReplReply(sessionId, slot, wireReply);
                    }
                    asyncReply.complete(finalReply);
                });
                yield asyncReply;
            }
        };
    }

    private Reply handleBye(DownstreamRegistry registry, long sessionId, short slot, byte[] payloadBytes) {
        ReplPayloads.ByePayload.decode(payloadBytes);
        if (socket != null) {
            var ud = SocketInspector.createUserDataIfNotSet(socket);
            if (ud.getDownstreamSessionId() == sessionId && ud.getDownstreamSlot() == slot) {
                ud.setDownstreamSessionId(0L);
                ud.setDownstreamSlot((short) -1);
            }
        }
        return toReplReply(sessionId, slot, registry.handleBye(sessionId));
    }

    private static Repl.ReplReply toReplReply(long sessionId, short slot, DownstreamRegistry.WireReply wireReply) {
        return Repl.reply(sessionId, slot, wireReply.type(), wireReply.payload());
    }
}
