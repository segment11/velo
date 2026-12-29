package io.velo.command;

import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.activej.eventloop.Eventloop;
import io.activej.net.socket.tcp.ITcpSocket;
import org.jetbrains.annotations.TestOnly;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.BaseCommand;
import io.velo.DictMap;
import io.velo.OwnershipViolationException;
import io.velo.ShardContext;
import io.velo.ShardOpts;
import io.velo.ShardOwner;
import io.velo.ShardServices;
import io.velo.SlotHub;
import io.velo.ThreadNeedLocal;
import io.velo.persist.LocalPersist;
import io.velo.persist.Wal;
import io.velo.reply.AsyncReply;

/**
 * For blocking sorted set pop: BZPOPMIN / BZPOPMAX / BZMPOP.
 * <p>
 * Mirrors {@link BlockingList}: waiters are registered on the worker thread owning the key, so a
 * member added to a previously empty sorted set can wake exactly one waiter per member batch.
 */
public class BlockingZSet {
    // all is static, need thread safe
    private BlockingZSet() {
    }

    /**
     * Promise with min or max and created time, for blocking sorted set commands.
     * <p>
     * A class rather than a record: it carries a one-shot delivery arbiter ({@link #tryMarkDelivered()}),
     * so exactly one completer may consume members and complete the promise even when several workers
     * race. Waiters are removed by identity, which is safe because every waiter holds a
     * distinct promise.
     * <p>
     * Instances are immutable except for the delivery arbiter.
     */
    public static final class PromiseWithMinOrMaxAndCreatedTime {
        private final AsyncReply asyncReply;
        private final ITcpSocket socket;
        private final boolean isMin;
        private final long createdTime;
        private final int mpopCount;
        private final List<BaseCommand.SlotWithKeyHash> registeredSlots;

        private final AtomicBoolean delivered = new AtomicBoolean();
        private final AtomicInteger registrations = new AtomicInteger();

        /**
         * Creates a waiter with no pre-registered slot list.
         *
         * @param asyncReply  asynchronous reply
         * @param socket      the client socket
         * @param isMin       pop the lowest scored member when true, the highest one otherwise
         * @param createdTime created time for timeout
         * @param mpopCount   number of members to pop for BZMPOP, 0 means BZPOPMIN/BZPOPMAX (single triple reply)
         */
        public PromiseWithMinOrMaxAndCreatedTime(AsyncReply asyncReply,
                                                 ITcpSocket socket,
                                                 boolean isMin,
                                                 long createdTime,
                                                 int mpopCount) {
            this(asyncReply, socket, isMin, createdTime, mpopCount, List.of());
        }

        /**
         * Creates a waiter with its registered slots.
         *
         * @param asyncReply      asynchronous reply
         * @param socket          the client socket
         * @param isMin           pop the lowest scored member when true, the highest one otherwise
         * @param createdTime     created time for timeout
         * @param mpopCount       number of members to pop for BZMPOP, 0 means BZPOPMIN/BZPOPMAX (single triple reply)
         * @param registeredSlots the keys this waiter is registered on, a multi key block registers the
         *                        same waiter on every key and serving one key must release all of them
         */
        public PromiseWithMinOrMaxAndCreatedTime(AsyncReply asyncReply,
                                                 ITcpSocket socket,
                                                 boolean isMin,
                                                 long createdTime,
                                                 int mpopCount,
                                                 List<BaseCommand.SlotWithKeyHash> registeredSlots) {
            this.asyncReply = asyncReply;
            this.socket = socket;
            this.isMin = isMin;
            this.createdTime = createdTime;
            this.mpopCount = mpopCount;
            this.registeredSlots = List.copyOf(registeredSlots);
        }

        /**
         * Returns the keys this waiter is registered on.
         *
         * @return the keys this waiter is registered on
         */
        public List<BaseCommand.SlotWithKeyHash> registeredSlots() {
            return registeredSlots;
        }

        /**
         * Registers the waiter on one more key.
         */
        void registered() {
            registrations.incrementAndGet();
        }

        /**
         * Releases the waiter from one key.
         *
         * @return true when the waiter is not registered on any key any more
         */
        boolean unregistered() {
            return registrations.decrementAndGet() <= 0;
        }

        /**
         * Returns the asynchronous reply to complete when members are delivered.
         *
         * @return the asynchronous reply to complete when members are delivered
         */
        public AsyncReply asyncReply() {
            return asyncReply;
        }

        /**
         * Returns the client socket.
         *
         * @return the client socket
         */
        public ITcpSocket socket() {
            return socket;
        }

        /**
         * Returns whether members are taken from the low end of the sorted set.
         *
         * @return true when members are taken from the low end of the sorted set
         */
        public boolean isMin() {
            return isMin;
        }

        /**
         * Returns the waiter creation time in milliseconds.
         *
         * @return created time in milliseconds, used for timeout
         */
        public long createdTime() {
            return createdTime;
        }

        /**
         * Returns the number of members to pop for BZMPOP.
         *
         * @return number of members to pop for BZMPOP, 0 means BZPOPMIN/BZPOPMAX (single triple reply)
         */
        public int mpopCount() {
            return mpopCount;
        }

        /**
         * One-shot delivery arbiter: the single compare-and-set winner is the only completer allowed to
         * consume members and complete the {@link AsyncReply}. This runs before any member is popped so
         * racing workers do not consume members for a waiter that another worker is already serving.
         *
         * @return true for the first caller, false for every later one
         */
        public boolean tryMarkDelivered() {
            return delivered.compareAndSet(false, true);
        }
    }

    private static final Logger log = LoggerFactory.getLogger(BlockingZSet.class);

    /**
     * Array of event loops, each associated with a network worker thread.
     */
    @ThreadNeedLocal
    private static volatile Eventloop[] slotWorkerEventloopArray;

    /**
     * Array of inner instances, each corresponding to a specific thread.
     */
    @ThreadNeedLocal
    private static volatile Inner[] inners;

    /**
     * All the blocked waiters, a multi key block registers the same waiter on every key and the
     * blocked client count must count the clients, not the key registrations.
     */
    private static final Set<PromiseWithMinOrMaxAndCreatedTime> allWaiters = ConcurrentHashMap.newKeySet();

    static {
        var initialInners = new Inner[1];
        initialInners[0] = new Inner(ShardOwner.forCurrentThread(0));
        inners = initialInners;
    }

    /**
     * Initializes one {@link Inner} per slot worker from the published owners, and takes the slot worker
     * event loop array from the owners' event loops.
     *
     * @param owners the shard owner per slot worker
     */
    public static void initBySlotWorkerOwners(ShardOwner[] owners) {
        var newInners = new Inner[owners.length];
        var newEventloopArray = new Eventloop[owners.length];
        for (int i = 0; i < owners.length; i++) {
            newInners[i] = new Inner(owners[i]);
            newEventloopArray[i] = owners[i].eventloop();
        }
        BlockingZSet.inners = newInners;
        BlockingZSet.slotWorkerEventloopArray = newEventloopArray;

        log.info("Blocking zset init by slot worker owners");
    }

    /**
     * Test-only bridge: builds one test owner per loop thread and keeps the event loop array as passed.
     *
     * @param slotWorkerEventloopArray the event loop array, one entry per slot worker thread
     */
    @TestOnly
    public static void initBySlotWorkerEventloopArray(Eventloop[] slotWorkerEventloopArray) {
        var owners = new ShardOwner[slotWorkerEventloopArray.length];
        for (int i = 0; i < owners.length; i++) {
            var eventloop = slotWorkerEventloopArray[i];
            var eventloopThread = eventloop.getEventloopThread();
            owners[i] = ShardOwner.forTestThreadId(i, eventloopThread != null ? eventloopThread.threadId() : Thread.currentThread().threadId());
        }
        initBySlotWorkerOwners(owners);
        BlockingZSet.slotWorkerEventloopArray = slotWorkerEventloopArray;

        log.info("Blocking zset init by slot worker eventloop array");
    }

    /**
     * Returns the Inner instance owned by the current thread.
     *
     * @return the Inner instance
     * @throws OwnershipViolationException when no inner is owned by the current thread
     */
    private static Inner getInner() {
        for (var inner : inners) {
            if (inner.owner.isOwnerThread()) {
                return inner;
            }
        }

        throw new OwnershipViolationException("BlockingZSet inner not found for thread", -1, -1, Thread.currentThread().threadId());
    }

    /**
     * Returns the Inner instance owned by the current thread, or null when the thread is not a
     * registered slot worker. An unregistered thread can not hold waiters, so a notification from it
     * has nothing to do.
     *
     * @return the Inner instance, or null if no matching instance is found
     */
    private static Inner getInnerOrNull() {
        for (var inner : inners) {
            if (inner.owner.isOwnerThread()) {
                return inner;
            }
        }

        return null;
    }

    @ThreadNeedLocal
    static class Inner {
        Inner(ShardOwner owner) {
            this.owner = owner;
        }

        final ShardOwner owner;

        final HashMap<String, List<PromiseWithMinOrMaxAndCreatedTime>> blockingZSetPromisesByKey = new HashMap<>();
        // only the worker thread owning this Inner mutates keyCount; volatile ensures cross-thread visibility for diagnostics
        private volatile int keyCount;

        void addOne(String key, PromiseWithMinOrMaxAndCreatedTime one) {
            owner.check("BlockingZSet.Inner.addOne");
            var list = blockingZSetPromisesByKey.computeIfAbsent(key, k -> new LinkedList<>());
            if (list.isEmpty()) {
                keyCount++;
            }
            list.add(one);
            one.registered();
            allWaiters.add(one);
        }

        void removeOne(String key, PromiseWithMinOrMaxAndCreatedTime one) {
            owner.check("BlockingZSet.Inner.removeOne");
            var list = blockingZSetPromisesByKey.get(key);
            if (list == null) {
                return;
            }
            if (list.remove(one)) {
                // the waiter is registered on every key of a multi key block, it is only released
                // when the last key is released
                if (one.unregistered()) {
                    allWaiters.remove(one);
                }
                if (list.isEmpty()) {
                    keyCount--;
                    // the key has no waiter left, do not keep an empty entry
                    blockingZSetPromisesByKey.remove(key);
                }
            }
        }
    }

    /**
     * Add one blocking sorted set promise
     *
     * @param key target blocking key
     * @param one the promise wrap
     */
    public static void addOne(String key, PromiseWithMinOrMaxAndCreatedTime one) {
        getInner().addOne(key, one);
    }

    /**
     * Remove one blocking sorted set promise
     *
     * @param key target blocking key
     * @param one the promise wrap
     */
    public static void removeOne(String key, PromiseWithMinOrMaxAndCreatedTime one) {
        getInner().removeOne(key, one);
    }

    /**
     * blocking client count
     *
     * @return blocking client count
     */
    public static int blockingClientCount() {
        return allWaiters.size();
    }

    /**
     * blocking key count
     *
     * @return blocking key count
     */
    public static int blockingKeyCount() {
        var total = 0;
        for (var inner : inners) {
            total += inner.keyCount;
        }
        return total;
    }

    private static final LocalPersist localPersist = LocalPersist.getInstance();

    /**
     * Wake the waiters of a key after a sorted set was saved with at least one member. Every writer
     * path goes through {@link ZGroup#saveRedisZSet}, so ZADD / ZINCRBY / the store variants all
     * notify. The completion runs on the worker owning the key and re-reads the persisted sorted set,
     * a completion pops members and saves again which re-enters this method, hence the snapshot before
     * scheduling and the one-shot delivery arbiter inside the completion.
     *
     * @param slotWithKeyHash slot and key hash of the saved key
     * @param baseCommand     the command owning the storage access
     * @param dictMap         dictionary map used when the popped sorted set is saved back
     */
    public static void onZSetSaved(BaseCommand.SlotWithKeyHash slotWithKeyHash,
                                   BaseCommand baseCommand, DictMap dictMap) {
        onZSetSaved(slotWithKeyHash, baseCommand.shardContext(slotWithKeyHash.slot()), ShardOpts.of(baseCommand), dictMap);
    }

    /**
     * Twin of {@link #onZSetSaved(BaseCommand.SlotWithKeyHash, BaseCommand, DictMap)} for a hand-off
     * that already holds the target worker's context.
     *
     * @param slotWithKeyHash slot and key hash of the saved key
     * @param ctx             the target worker's context
     * @param opts            the origin's options
     * @param dictMap         dictionary map used when the popped sorted set is saved back
     */
    public static void onZSetSaved(BaseCommand.SlotWithKeyHash slotWithKeyHash, ShardContext ctx, ShardOpts opts,
                                   DictMap dictMap) {
        var key = slotWithKeyHash.rawKey();
        var inner = getInnerOrNull();
        if (inner == null) {
            // an unregistered thread can not hold waiters, nothing to notify
            return;
        }
        var list = inner.blockingZSetPromisesByKey.get(key);
        if (list == null || list.isEmpty()) {
            return;
        }

        var keyBytes = Wal.keyBytes(key);
        // snapshot: an inline completion pops and saves again, re-entering this method and mutating the list
        var snapshot = list.toArray(new PromiseWithMinOrMaxAndCreatedTime[0]);
        for (var one : snapshot) {
            if (one.asyncReply().isDone()) {
                // already completed elsewhere, timeout or a foreign setter, drop it as stale
                inner.removeOne(key, one);
                continue;
            }
            // the fallback is ctx.services(): this is a static method of a non-BaseCommand class, and the
            // enclosing method already holds the context
            SlotHub.post(slotWithKeyHash.slot(), ctx.services(),
                    ctx2 -> completeIfZSetNotEmpty(slotWithKeyHash, keyBytes, ctx2, opts, dictMap, one),
                    "BlockingZSet.onZSetSaved");
        }
    }

    /**
     * Complete a pending blocking reply when the sorted set is not empty, used to close the window
     * between the emptiness check and the waiter registration and to wake waiters after a save.
     *
     * @param slotWithKeyHash slot and key hash of the blocking key
     * @param keyBytes        the blocking key
     * @param baseCommand     the command owning the storage access
     * @param dictMap         dictionary map used when the sorted set is saved back
     * @param one             the promise wrapper
     * @return true when the promise was completed
     */
    static boolean completeIfZSetNotEmpty(BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                          BaseCommand baseCommand, DictMap dictMap,
                                          PromiseWithMinOrMaxAndCreatedTime one) {
        return BGroup.completeIfZSetNotEmpty(slotWithKeyHash, keyBytes, baseCommand.shardContext(slotWithKeyHash.slot()),
                ShardOpts.of(baseCommand), dictMap, one);
    }

    /**
     * Twin of {@link #completeIfZSetNotEmpty(BaseCommand.SlotWithKeyHash, byte[], BaseCommand, DictMap, PromiseWithMinOrMaxAndCreatedTime)}.
     *
     * @param slotWithKeyHash slot and key hash of the blocking key
     * @param keyBytes        the blocking key
     * @param ctx             the target worker's context
     * @param opts            the origin's options
     * @param dictMap         dictionary map used when the sorted set is saved back
     * @param one             the promise wrapper
     * @return true when the promise was completed
     */
    static boolean completeIfZSetNotEmpty(BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                          ShardContext ctx, ShardOpts opts, DictMap dictMap,
                                          PromiseWithMinOrMaxAndCreatedTime one) {
        return BGroup.completeIfZSetNotEmpty(slotWithKeyHash, keyBytes, ctx, opts, dictMap, one);
    }

    /**
     * Removes the waiter from every key it was registered on. A multi key block registers the same
     * waiter on every key, serving one of them must release all of them, else the waiter stays in
     * the other keys and the blocked client count keeps growing.
     *
     * @param one the promise wrap
     */
    public static void removeEverywhere(PromiseWithMinOrMaxAndCreatedTime one) {
        for (var slotWithKeyHash : one.registeredSlots()) {
            var slot = slotWithKeyHash.slot();
            if (!localPersist.isOneSlotInitialized(slot)) {
                continue;
            }
            final var rawKey = slotWithKeyHash.rawKey();
            SlotHub.post(slot, ShardServices.unbound(), ctx -> {
                var inner = getInnerOrNull();
                if (inner != null) {
                    inner.removeOne(rawKey, one);
                }
            }, "BlockingZSet.removeEverywhere");
        }
    }

    /**
     * Remove blocking sorted set promise by socket
     *
     * @param socket the client socket
     */
    public static void removeBySocket(ITcpSocket socket) {
        var eventloops = slotWorkerEventloopArray;
        if (eventloops == null) {
            return;
        }
        for (var eventloop : eventloops) {
            eventloop.execute(() -> {
                var inner = getInnerOrNull();
                if (inner == null) {
                    return;
                }
                int totalRemoved = 0;
                var iter = inner.blockingZSetPromisesByKey.values().iterator();
                while (iter.hasNext()) {
                    var list = iter.next();
                    int before = list.size();
                    list.removeIf(one -> {
                        if (one.socket == socket) {
                            one.tryMarkDelivered();
                            one.unregistered();
                            allWaiters.remove(one);
                            return true;
                        }
                        return false;
                    });
                    totalRemoved += before - list.size();
                    if (list.isEmpty()) {
                        iter.remove();
                    }
                }
                if (totalRemoved > 0) {
                    inner.keyCount = inner.blockingZSetPromisesByKey.size();
                }
            });
        }
    }

    @TestOnly
    static void clearBlockingZSetPromisesForAllKeys() {
        for (var inner : inners) {
            inner.blockingZSetPromisesByKey.clear();
            inner.keyCount = 0;
        }
        allWaiters.clear();
    }
}
