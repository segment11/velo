package io.velo.command;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.net.socket.tcp.TcpSocket;
import io.activej.promise.SettablePromise;
import io.activej.reactor.Reactor;
import io.activej.reactor.schedule.ScheduledRunnable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import io.velo.BaseCommand;
import io.velo.SocketInspector;
import io.velo.persist.OneSlot;
import io.velo.repl.v2.DownstreamRegistry;
import io.velo.reply.AsyncReply;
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
    public Reply handle() {
        if ("wait".equals(cmd)) {
            return cmdWait();
        }

        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    private Reply cmdWait() {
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

        var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
        var lastSetLsn = veloUserData.getLastSetLsn();
        if (lastSetLsn == 0L) {
            // Redis waits on offset 0 for a client without writes, satisfied by every online replica.
            return new IntegerReply(countDistinctReplicas());
        }

        var oneSlot = localPersist.oneSlot(veloUserData.getLastSetSlot());
        if (oneSlot == null) {
            return IntegerReply.REPLY_0;
        }
        if (oneSlot.isAsSlave()) {
            return new ErrorReply("WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.");
        }

        var registry = oneSlot.getDownstreamRegistry();
        if (registry == null) {
            return IntegerReply.REPLY_0;
        }

        int requiredReplicas = numReplicas <= 0L ? 0 : (int) Math.min(numReplicas, Integer.MAX_VALUE);

        if (oneSlot.isOwnedByCurrentThread() || oneSlot.getSlotWorkerEventloop() == null) {
            int currentCount = registry.countReplicasAtOrAbove(lastSetLsn);
            if (requiredReplicas == 0 || currentCount >= requiredReplicas) {
                return new IntegerReply(currentCount);
            }
            SettablePromise<Reply> finalPromise = new SettablePromise<>();
            registerEventDrivenWait(oneSlot, registry, finalPromise, lastSetLsn, requiredReplicas, timeoutMillis);
            return finalPromise.isComplete() ? finalPromise.getResult() : new AsyncReply(finalPromise);
        }

        SettablePromise<Reply> finalPromise = new SettablePromise<>();
        var asyncReply = new AsyncReply(finalPromise);
        oneSlot.getSlotWorkerEventloop().execute(() -> {
            int currentCount = registry.countReplicasAtOrAbove(lastSetLsn);
            if (requiredReplicas == 0 || currentCount >= requiredReplicas) {
                completePromiseOnSocketReactor(socket, finalPromise, new IntegerReply(currentCount));
                return;
            }
            registerEventDrivenWait(oneSlot, registry, finalPromise, lastSetLsn, requiredReplicas, timeoutMillis);
        });
        return asyncReply;
    }

    private void registerEventDrivenWait(@NotNull OneSlot oneSlot,
                                         @NotNull DownstreamRegistry registry,
                                         @NotNull SettablePromise<Reply> finalPromise,
                                         long targetLsn,
                                         int requiredReplicas,
                                         long timeoutMillis) {
        var settled = new AtomicBoolean(false);
        var waiterRef = new AtomicReference<DownstreamRegistry.Cancellable>();
        var timerRef = new AtomicReference<ScheduledRunnable>();

        var waiter = registry.registerWaiter(targetLsn, requiredReplicas, () -> {
            if (settled.compareAndSet(false, true)) {
                var timer = timerRef.getAndSet(null);
                if (timer != null) {
                    timer.cancel();
                }
                int count = registry.countReplicasAtOrAbove(targetLsn);
                completePromiseOnSocketReactor(socket, finalPromise, new IntegerReply(count));
            }
        });
        waiterRef.set(waiter);

        if (!settled.get() && timeoutMillis > 0) {
            var loop = oneSlot.getSlotWorkerEventloop();
            if (loop != null) {
                var scheduled = loop.delay(timeoutMillis, () -> {
                    if (settled.compareAndSet(false, true)) {
                        var w = waiterRef.getAndSet(null);
                        if (w != null) {
                            w.cancel();
                        }
                        int count = registry.countReplicasAtOrAbove(targetLsn);
                        completePromiseOnSocketReactor(socket, finalPromise, new IntegerReply(count));
                    }
                });
                timerRef.set(scheduled);
                if (settled.get()) {
                    scheduled.cancel();
                }
            }
        }
    }

    private static void completePromiseOnSocketReactor(@Nullable ITcpSocket socket,
                                                       @NotNull SettablePromise<Reply> promise,
                                                       @NotNull Reply reply) {
        if (socket instanceof TcpSocket tcpSocket) {
            var reactor = tcpSocket.getReactor();
            if (reactor != null && reactor != Reactor.getCurrentReactorOrNull()) {
                reactor.execute(() -> promise.set(reply));
                return;
            }
        }
        promise.set(reply);
    }

    /**
     * Counts distinct connected downstream replicas across all initialized slots.
     *
     * @return number of distinct connected downstream replicas
     */
    private int countDistinctReplicas() {
        var endpoints = new HashSet<String>();
        for (var oneSlot : localPersist.initializedOneSlots()) {
            var registry = oneSlot.getDownstreamRegistry();
            if (registry == null) {
                continue;
            }
            for (var session : registry.sessionsSnapshot()) {
                String addr = session.announceAddr();
                endpoints.add((addr != null && !addr.isEmpty()) ? addr : ("session:" + session.sessionId()));
            }
        }
        return endpoints.size();
    }
}
