package io.velo.command;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import io.activej.eventloop.Eventloop;
import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.reactor.schedule.ScheduledRunnable;
import org.jetbrains.annotations.NotNull;

import io.velo.BaseCommand;
import io.velo.SocketInspector;
import io.velo.repl.v2.DownstreamRegistry;
import io.velo.repl.v2.RoleController;
import io.velo.reply.AsyncReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;

/**
 * Handles Redis commands starting with letter 'W'.
 * This includes the event-driven {@code WAIT} command backed by {@link DownstreamRegistry}.
 */
public class WGroup extends BaseCommand {
    static {
        CommandRegistry.register(new CommandEntry(
                "wait", 3,
                Set.of(),
                0, 0, 0,
                Set.of("@connection", "@fast", "@slow"),
                "generic",
                "Block until the specified number of replicas have acknowledged all the writes.",
                "3.0.0", "O(1)"));
    }

    /**
     * @param cmd    the command string
     * @param data   the command arguments
     * @param socket the TCP socket
     */
    public WGroup(String cmd, byte[][] data, ITcpSocket socket) {
        super(cmd, data, socket);
    }

    @Override
    public ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        return new ArrayList<>();
    }

    @Override
    public CommandResult handle() {
        if ("wait".equals(cmd)) {
            return cmdWait();
        }

        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    private static final ErrorReply WAIT_REPLICA_ERROR = new ErrorReply(
            "WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.");

    private CommandResult cmdWait() {
        if (data.length != 3) {
            return ErrorReply.FORMAT;
        }

        long numReplicas;
        long timeoutMillis;
        try {
            numReplicas = Long.parseLong(new String(data[1], StandardCharsets.UTF_8));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }
        try {
            timeoutMillis = Long.parseLong(new String(data[2], StandardCharsets.UTF_8));
        } catch (NumberFormatException e) {
            return new ErrorReply("timeout is not an integer or out of range");
        }

        if (timeoutMillis < 0) {
            return new ErrorReply("timeout is negative");
        }

        if (RoleController.getInstance().isSlave()) {
            return WAIT_REPLICA_ERROR;
        }

        var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
        // the writes of this session, a cross slot write is done by several slot workers; the table is
        // written and cleared by the net worker, this command only reads it
        var lastLsnBySlot = veloUserData.getLastLsnBySlot();
        if (lastLsnBySlot.isEmpty()) {
            // Redis waits on offset 0 for a client without writes, satisfied by every online replica.
            return new IntegerReply(countDistinctReplicas());
        }

        int requiredReplicas = numReplicas <= 0L ? 0 : (int) Math.min(numReplicas, Integer.MAX_VALUE);

        // every written slot has to be replicated, the reply counts the replicas caught up in all of them
        var targets = new ArrayList<SlotTarget>();
        for (var entry : lastLsnBySlot.entrySet()) {
            var oneSlot = localPersist.oneSlot(entry.getKey());
            if (oneSlot == null) {
                continue;
            }
            if (oneSlot.isAsSlave()) {
                return WAIT_REPLICA_ERROR;
            }
            var registry = oneSlot.getDownstreamRegistry();
            if (registry == null) {
                continue;
            }
            targets.add(new SlotTarget(entry.getKey(), registry, entry.getValue()));
        }
        if (targets.isEmpty()) {
            // nothing to wait for; the net worker clears the table when it writes this reply
            return IntegerReply.REPLY_0;
        }

        var asyncReply = new AsyncReply();
        var settled = new AtomicBoolean(false);
        var waiters = new CopyOnWriteArrayList<DownstreamRegistry.Cancellable>();
        var timers = new CopyOnWriteArrayList<ScheduledRunnable>();

        // the replicas that are caught up in every written slot
        Supplier<Set<String>> caughtUpReplicas = () -> {
            Set<String> intersection = null;
            for (var target : targets) {
                var replicas = target.registry().replicasAtOrAbove(target.lsn());
                if (intersection == null) {
                    intersection = new HashSet<>(replicas);
                } else {
                    intersection.retainAll(replicas);
                }
                if (intersection.isEmpty()) {
                    break;
                }
            }
            return intersection == null ? Set.of() : intersection;
        };

        Runnable settle = () -> {
            if (!settled.compareAndSet(false, true)) {
                return;
            }
            for (var waiter : waiters) {
                waiter.cancel();
            }
            for (var timer : timers) {
                timer.cancel();
            }
            // the writes of this session are answered by this reply; the net worker clears the table
            // when it serialises it, never the slot worker that settled the wait
            asyncReply.complete(new IntegerReply(caughtUpReplicas.get().size()));
        };

        Runnable evaluate = () -> {
            if (settled.get()) {
                return;
            }
            if (caughtUpReplicas.get().size() < requiredReplicas) {
                return;
            }
            settle.run();
        };

        // the registry of a slot is owned by its worker thread, so the waiter is registered there
        for (var target : targets) {
            var oneSlot = localPersist.oneSlot(target.slot());
            var loop = oneSlot.getSlotWorkerEventloop();
            Runnable register = () -> {
                waiters.add(target.registry().registerAckListener(evaluate));
                // on demotion or failover the registry is closed, the reply must not block until the timeout
                waiters.add(target.registry().registerCloseListener(settle));
                // the count may already be satisfied
                evaluate.run();
            };
            if (oneSlot.isOwnedByCurrentThread() || loop == null) {
                register.run();
            } else {
                loop.execute(register);
            }
        }

        if (timeoutMillis > 0) {
            var loop = timeoutEventloop(targets);
            if (loop != null) {
                timers.add(loop.delay(timeoutMillis, settle));
            }
        }

        return asyncReply.isDone() ? asyncReply.getFuture().join() : asyncReply;
    }

    /**
     * The event loop that runs the {@code WAIT} timeout, the loop of the first written slot that has one.
     *
     * @param targets the written slots of this session
     * @return the event loop, or null when no written slot has one
     */
    private Eventloop timeoutEventloop(@NotNull List<SlotTarget> targets) {
        for (var target : targets) {
            var oneSlot = localPersist.oneSlot(target.slot());
            var loop = oneSlot.getSlotWorkerEventloop();
            if (loop != null) {
                return loop;
            }
        }
        return null;
    }

    /**
     * A written slot of the session: the slot index, the registry of its replicas and the LSN to reach.
     *
     * @param slot     the slot index
     * @param registry the downstream registry of the slot
     * @param lsn      the LSN the replicas have to reach
     */
    private record SlotTarget(short slot, DownstreamRegistry registry, long lsn) {
    }

    /**
     * Counts distinct connected online (non-snapshot) downstream replicas across all initialized slots.
     *
     * @return number of distinct connected non-snapshot downstream replicas
     */
    private int countDistinctReplicas() {
        var endpoints = new HashSet<String>();
        for (var oneSlot : localPersist.initializedOneSlots()) {
            var registry = oneSlot.getDownstreamRegistry();
            if (registry == null) {
                continue;
            }
            for (var session : registry.sessionsSnapshot()) {
                if (session.isInSnapshot()) {
                    continue;
                }
                endpoints.add(DownstreamRegistry.replicaIdentity(session));
            }
        }
        return endpoints.size();
    }
}
