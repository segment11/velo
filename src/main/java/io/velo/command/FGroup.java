package io.velo.command;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.promise.Promise;
import io.activej.promise.Promises;
import org.jetbrains.annotations.VisibleForTesting;

import io.velo.BaseCommand;
import io.velo.ShardServices;
import io.velo.SlotHub;
import io.velo.Utils;
import io.velo.repl.v2.DownstreamSession;
import io.velo.repl.v2.RoleController;
import io.velo.reply.AsyncReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.OKReply;

/**
 * Handles Redis commands starting with letter 'F'.
 * This includes commands like FAILOVER, FLUSHDB, FLUSHALL, etc.
 */
public class FGroup extends BaseCommand {
    static {
        CommandRegistry.register(new CommandEntry(
                "failover", -1,
                Set.of("admin", "noscript", "stale"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@slow"),
                "server",
                "Start a coordinated failover from a server to one of its replicas.",
                "6.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "flushall", -1,
                Set.of("write"),
                0, 0, 0,
                Set.of("@keyspace", "@write", "@slow", "@dangerous"),
                "server",
                "Remove all keys from all databases.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "flushdb", -1,
                Set.of("write"),
                0, 0, 0,
                Set.of("@keyspace", "@write", "@slow", "@dangerous"),
                "server",
                "Remove all keys from the current database.",
                "1.0.0", "O(N)"));
    }

    /**
     * Creates a new F-group command handler.
     *
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public FGroup(String cmd, byte[][] data, ITcpSocket socket) {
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
        return slotWithKeyHashList;
    }

    /**
     * Handles the command and returns the reply.
     *
     * @return the reply for this command
     */
    @Override
    public CommandResult handle() {
        if ("failover".equals(cmd)) {
            return failover();
        }

        if ("flushdb".equals(cmd) || "flushall".equals(cmd)) {
            return flushdb();
        }

        // the command is not implemented, redis answers an unknown command error
        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    /** Per-slot failover outcome: the readonly state before this command fenced the slot, and the first error (null when ok). */
    private record FailoverSlotResult(boolean wasReadonly, String error) {}

    @VisibleForTesting
    CommandResult failover() {
        // FAILOVER [TO host port [FORCE]] [ABORT] [TIMEOUT milliseconds]
        // this failover is synchronous, there is no ongoing failover state to abort
        if (data.length == 2 && "abort".equalsIgnoreCase(new String(data[1]))) {
            return new ErrorReply("No failover in progress.");
        }

        // only the no-argument form is supported; TO/TIMEOUT/FORCE targeting is not implemented, unknown options are syntax errors
        if (data.length > 1) {
            var arg = new String(data[1]).toLowerCase();
            if ("abort".equals(arg) || "to".equals(arg) || "timeout".equals(arg) || "force".equals(arg)) {
                return ErrorReply.NOT_SUPPORT;
            }
            return ErrorReply.SYNTAX;
        }

        // iterate a captured slot list so per-slot results stay index-aligned with the rollback below
        var slots = localPersist.initializedOneSlots();
        // per slot, on the slot's own eventloop: fence first so no new write can advance the binlog,
        // then validate this slot's slaves catch-up, only then demote it (close slave sockets, binlog off)
        Promise<FailoverSlotResult>[] promises = new Promise[slots.size()];
        for (int i = 0; i < slots.size(); i++) {
            promises[i] = SlotHub.invoke(slots.get(i).slot(), ShardServices.unbound(), ctx -> {
                var oneSlot = ctx.slot();
                try {
                    var wasReadonly = oneSlot.isReadonly();
                    oneSlot.setReadonly(true);

                    var registry = oneSlot.getDownstreamRegistry();
                    var sessions = registry != null ? registry.sessionsSnapshot() : List.<DownstreamSession>of();
                    if (sessions.isEmpty()) {
                        return new FailoverSlotResult(wasReadonly, "no slave");
                    }

                    var binlog = oneSlot.getSeqBinlog();
                    long headLsn = binlog != null ? binlog.headLsn() : 0L;
                    for (var ds : sessions) {
                        // a session registered before a rebase acknowledged nothing of the current stream,
                        // whatever its ackedLsn (an offset of the old one) says
                        boolean onOldStream = binlog != null && ds.replId() != binlog.replId();
                        if (ds.isInSnapshot() || onOldStream || ds.ackedLsn() < headLsn) {
                            return new FailoverSlotResult(wasReadonly,
                                    "slave not catch up=" + ds.announceAddr() + ", headLsn=" + headLsn + ", ackedLsn=" + ds.ackedLsn());
                        }
                    }

                    oneSlot.getDynConfig().setBinlogOn(false);
                    registry.closeAll();
                    return new FailoverSlotResult(wasReadonly, null);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
        }

        var asyncReply = new AsyncReply();
        Promises.all(promises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("async all error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("failover", e));
                return;
            }

            String firstError = null;
            for (var result : promises) {
                if (result.getResult().error() != null) {
                    firstError = result.getResult().error();
                    break;
                }
            }

            if (firstError != null) {
                log.warn("Failover aborted, error={}", firstError);
                // best effort rollback: un-fence the slots this command fenced, binlog back on for demoted ones
                for (int i = 0; i < slots.size(); i++) {
                    var result = promises[i].getResult();
                    if (result.wasReadonly()) {
                        continue;
                    }

                    SlotHub.post(slots.get(i).slot(), ShardServices.unbound(), ctx -> {
                        try {
                            var oneSlot = ctx.slot();
                            oneSlot.setReadonly(false);
                            if (result.error() == null) {
                                // this slot was demoted (its slaves were caught up), restore the binlog
                                oneSlot.getDynConfig().setBinlogOn(true);
                            }
                        } catch (IOException io) {
                            log.error("Failover rollback error, slot={}, error={}", ctx.slot().slot(), io.getMessage());
                        }
                    }, "FGroup.failoverRollback");
                }

                asyncReply.complete(new ErrorReply(firstError));
                return;
            }

            RoleController.getInstance().setMasterFailoverState(RoleController.FAILOVER_WAITING_FOR_PROMOTION);
            asyncReply.complete(OKReply.INSTANCE);
        });

        return asyncReply;
    }

    private CommandResult flushdb() {
        // reject on a node-level role transition write fence, same as other write paths
        if (localPersist.isRoleTransitionWriteFenced()) {
            return ErrorReply.READONLY;
        }

        // reject on any readonly slot (e.g. replica), same as other write paths
        for (var oneSlot : localPersist.initializedOneSlots()) {
            if (oneSlot.isReadonly()) {
                return ErrorReply.READONLY;
            }
        }

        // FLUSHDB [ASYNC | SYNC] — both map to the same per-slot implementation; anything else is a syntax error
        if (data.length >= 2) {
            if (data.length > 2) {
                return ErrorReply.SYNTAX;
            }
            var flushType = new String(data[1]);
            if (!"async".equalsIgnoreCase(flushType) && !"sync".equalsIgnoreCase(flushType)) {
                return ErrorReply.SYNTAX;
            }
        }

        // key analysis store is process-wide, clear it exactly once here;
        // must not depend on firstOneSlot(), which resolves to another node's slot (null) in cluster mode
        var indexClear = new CompletableFuture<Void>();
        var slotsFlushed = new AsyncReply();
        SlotHub.invokeAll(servicesSnapshot(), ctx -> {
            ctx.slot().flush();
            return true;
        }).whenComplete((resultList, e) -> {
            if (e != null) {
                log.error("async all error={}", e.getMessage());
                slotsFlushed.completeExceptionally(Utils.wrapException("do sth in slots", e));
                return;
            }
            var indexHandlerPool = localPersist.getIndexHandlerPool();
            if (indexHandlerPool == null) {
                indexClear.complete(null);
            } else {
                // the clear runs on the index event loop
                indexHandlerPool.getKeyAnalysisHandler().flushdb().whenComplete((cleared, clearError) -> {
                    if (clearError != null) {
                        log.error("Flush db key analysis clear failed", clearError);
                        indexClear.completeExceptionally(clearError);
                        return;
                    }
                    indexClear.complete(null);
                });
            }
            slotsFlushed.complete(OKReply.INSTANCE);
        });

        // the reply must wait for the clear, otherwise the keys of the flushed slots are still listed by
        // CLUSTER GETKEYSINSLOT and a failed clear is never reported
        var asyncReply = new AsyncReply();
        CompletableFuture.allOf(slotsFlushed.getFuture(), indexClear).whenComplete((r, e) -> {
            if (e != null) {
                asyncReply.completeExceptionally(e);
                return;
            }
            asyncReply.complete(OKReply.INSTANCE);
        });
        return asyncReply;
    }
}
