package io.velo.command;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;

import io.activej.eventloop.Eventloop;
import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.reactor.Reactor;
import io.activej.reactor.schedule.ScheduledRunnable;
import org.jetbrains.annotations.NotNull;

import io.velo.BaseCommand;
import io.velo.ShardServices;
import io.velo.SlotHub;
import io.velo.SocketInspector;
import io.velo.persist.OneSlot;
import io.velo.repl.v2.DownstreamRegistry;
import io.velo.repl.v2.RoleController;
import io.velo.reply.AsyncReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;
import io.velo.reply.Reply;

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
     * Creates a new W-group command handler.
     *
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
        // written by the net worker and retained across WAIT replies (Redis 7.2 c->woff semantics)
        var lastLsnBySlot = veloUserData.getLastSlotLsnBySlot();

        int requiredReplicas = numReplicas <= 0L ? 0 : (int) Math.min(numReplicas, Integer.MAX_VALUE);

        var targets = new ArrayList<SlotTarget>();
        // The written slots that can never be caught up answer by rule — 0, or the replica error — and that reply is
        // the one of the first such slot met. Every such slot is recorded on the request: the table is retained
        // across WAIT replies, so an entry left here would answer every later WAIT of the connection by the same
        // rule for good. The net worker drops them when it produces this reply; this worker never writes the table.
        Reply unsatisfiableReply = null;
        for (var entry : lastLsnBySlot.entrySet()) {
            short slot = entry.getKey();
            var slotLsn = entry.getValue();
            var oneSlot = localPersist.oneSlot(slot);
            if (oneSlot != null && oneSlot.isAsSlave()) {
                if (unsatisfiableReply == null) {
                    unsatisfiableReply = WAIT_REPLICA_ERROR;
                }
                recordWaitUnsatisfiableSlot(slot);
                continue;
            }
            var registry = oneSlot == null ? null : oneSlot.getDownstreamRegistry();
            if (registry == null) {
                // a released slot or a slot without a registry can never be caught up, so the intersection of
                // the replicas caught up on every written slot is empty
                if (unsatisfiableReply == null) {
                    unsatisfiableReply = IntegerReply.REPLY_0;
                }
                recordWaitUnsatisfiableSlot(slot);
                continue;
            }
            var seqBinlog = oneSlot.getSeqBinlog();
            long currentReplId = seqBinlog == null ? 0L : seqBinlog.replId();
            if (slotLsn.replId() != 0L && currentReplId != 0L && slotLsn.replId() != currentReplId) {
                // entry belongs to a superseded replId before SeqBinlog.rebase()
                continue;
            }
            targets.add(new SlotTarget(slot, oneSlot, registry, slotLsn.lsn()));
        }
        if (unsatisfiableReply != null) {
            return unsatisfiableReply;
        }

        // A session without active writes waits on offset 0, which every online replica acknowledged: the
        // reply counts the online replicas and, as in Redis, is given at once once they reach numreplicas,
        // while the wait blocks otherwise. Every written slot has to be replicated too, the reply counts the
        // replicas caught up in all of them.
        final boolean noWrites = targets.isEmpty();
        if (noWrites) {
            var online = distinctOnlineReplicas();
            if (online.size() >= requiredReplicas) {
                return new IntegerReply(online.size());
            }
            for (var oneSlot : localPersist.initializedOneSlots()) {
                var registry = oneSlot.getDownstreamRegistry();
                if (registry != null) {
                    targets.add(new SlotTarget(oneSlot.slot(), oneSlot, registry, 0L));
                }
            }
        }

        var asyncReply = new AsyncReply();

        // One coordinator thread owns the intersection, the settled flag, the listener list, the timer list
        // and the reply completion. It is the worker running this command when there is one; on a spec
        // path without a reactor it falls back to the first written slot's loop, and when no written slot
        // has a loop everything runs inline on the calling thread.
        final Eventloop currentLoop = Reactor.getCurrentReactorOrNull();
        final Eventloop coordinatorLoop = currentLoop != null ? currentLoop : firstWrittenSlotLoop(targets);
        if (targets.isEmpty() && coordinatorLoop == null) {
            // no slot has a registry, so the count is 0, and without an event loop the timeout cannot be armed
            return IntegerReply.REPLY_0;
        }
        Consumer<Runnable> runOnCoordinator = task -> {
            if (coordinatorLoop == null || coordinatorLoop.inReactorThread()) {
                task.run();
            } else {
                coordinatorLoop.execute(task);
            }
        };

        // coordinator-confined: plain fields, never touched from another thread
        final boolean[] settled = {false};
        final var waiters = new ArrayList<SlotWaiter>();
        final var timers = new ArrayList<ScheduledRunnable>();

        // a registry's listener maps belong to the slot's worker thread, so a handle is cancelled there
        BiConsumer<Short, DownstreamRegistry.Cancellable> cancelOnSlot = (slot, handle) ->
                SlotHub.post(slot, ShardServices.unbound(), ctx -> handle.cancel(), "WGroup.cancelWaitListener");

        // the replicas that are caught up in every written slot; for a session without writes the online replicas
        Supplier<Set<String>> caughtUpReplicas = () -> {
            if (noWrites) {
                return distinctOnlineReplicas();
            }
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

        // settle and evaluate run on the coordinator only — an ack or a close on a foreign slot worker hops
        // back to it first
        Runnable settle = () -> {
            if (settled[0]) {
                return;
            }
            settled[0] = true;
            for (var waiter : waiters) {
                cancelOnSlot.accept(waiter.slot(), waiter.handle());
            }
            waiters.clear();
            for (var timer : timers) {
                timer.cancel();
            }
            timers.clear();
            // matching Redis 7.2 c->woff semantics, the client's write table is retained across WAIT replies
            asyncReply.complete(new IntegerReply(caughtUpReplicas.get().size()));
        };

        Runnable evaluate = () -> {
            if (settled[0]) {
                return;
            }
            if (caughtUpReplicas.get().size() < requiredReplicas) {
                return;
            }
            settle.run();
        };

        // the registry of a slot is owned by its worker thread, so the listener pair is registered there;
        // the handles are handed back to the coordinator, which is the only thread that cancels them
        Runnable onAck = () -> runOnCoordinator.accept(evaluate);
        Runnable onClose = () -> runOnCoordinator.accept(settle);
        for (var target : targets) {
            final short slot = target.slot();
            // the slot looked up while the targets were built: it must not be looked up again, a slot released
            // in between would be null here
            var oneSlot = target.oneSlot();
            var loop = oneSlot.getSlotWorkerEventloop();
            Runnable register = () -> {
                var ackHandle = target.registry().registerAckListener(onAck);
                var closeHandle = target.registry().registerCloseListener(onClose);
                runOnCoordinator.accept(() -> {
                    if (settled[0]) {
                        // settled before this slot registered: cancel at once on its owner, nothing leaks
                        cancelOnSlot.accept(slot, ackHandle);
                        cancelOnSlot.accept(slot, closeHandle);
                        return;
                    }
                    waiters.add(new SlotWaiter(slot, ackHandle));
                    waiters.add(new SlotWaiter(slot, closeHandle));
                    // the count may already be satisfied
                    evaluate.run();
                });
            };
            if (oneSlot.isOwnedByCurrentThread() || loop == null) {
                register.run();
            } else {
                loop.execute(register);
            }
        }

        if (timeoutMillis > 0 && coordinatorLoop != null) {
            // armed on the coordinator itself: Eventloop.delay touches an unsynchronized queue
            runOnCoordinator.accept(() -> {
                if (!settled[0]) {
                    timers.add(coordinatorLoop.delay(timeoutMillis, settle));
                }
            });
        }

        return asyncReply.isDone() ? asyncReply.getFuture().join() : asyncReply;
    }

    /**
     * Records on the request that the {@code WAIT} table entry of {@code slot} can never be satisfied, for the net
     * worker to drop when it produces the reply. A no-op without a request (a spec driving {@code execute}).
     *
     * @param slot the written slot that can never be caught up
     */
    private void recordWaitUnsatisfiableSlot(short slot) {
        if (request != null) {
            request.recordWaitUnsatisfiableSlot(slot);
        }
    }

    /**
     * The event loop of the first written slot that has one — the coordinator of the intersection when
     * the command runs without a reactor.
     *
     * @param targets the written slots of this session
     * @return the event loop, or null when no written slot has one
     */
    private Eventloop firstWrittenSlotLoop(@NotNull List<SlotTarget> targets) {
        for (var target : targets) {
            var loop = target.oneSlot().getSlotWorkerEventloop();
            if (loop != null) {
                return loop;
            }
        }
        return null;
    }

    /**
     * A written slot of the session: the slot index, the slot itself as looked up when the targets were built,
     * the registry of its replicas and the LSN to reach.
     *
     * @param slot     the slot index
     * @param oneSlot  the slot as looked up when the target was built, never looked up again
     * @param registry the downstream registry of the slot
     * @param lsn      the LSN the replicas have to reach
     */
    private record SlotTarget(short slot, OneSlot oneSlot, DownstreamRegistry registry, long lsn) {
    }

    /**
     * A listener handle registered on a slot, with the slot it belongs to so it can be cancelled there.
     *
     * @param slot   the slot whose registry holds the listener
     * @param handle the handle to cancel on that slot's worker thread
     */
    private record SlotWaiter(short slot, DownstreamRegistry.Cancellable handle) {
    }

    /**
     * The identities of the distinct connected online (non-snapshot) downstream replicas across all initialized
     * slots.
     *
     * @return the connected non-snapshot downstream replicas
     */
    private Set<String> distinctOnlineReplicas() {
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
        return endpoints;
    }
}
