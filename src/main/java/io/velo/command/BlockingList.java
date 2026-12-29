package io.velo.command;

import java.util.ArrayList;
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
import io.velo.OwnershipViolationException;
import io.velo.ShardOpts;
import io.velo.ShardOwner;
import io.velo.ShardServices;
import io.velo.SlotHub;
import io.velo.SocketInspector;
import io.velo.ThreadNeedLocal;
import io.velo.persist.LocalPersist;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.MultiBulkReply;
import io.velo.reply.Reply;

/**
 * For blocking list pop, move
 */
public class BlockingList {
    // all is static, need thread safe
    private BlockingList() {
    }

    /**
     * Parameter when do move
     *
     * @param dstSlotWithKeyHash destination key slot and hash value
     * @param dstLeft            destination list, is left or right
     */
    public record DstKeyAndDstLeftWhenMove(BaseCommand.SlotWithKeyHash dstSlotWithKeyHash,
                                           boolean dstLeft) {
    }

    /**
     * Promise with left or right and created time, for blocking list commands.
     * <p>
     * A class rather than a record: it carries a one-shot delivery arbiter ({@link #tryMarkDelivered()}),
     * so exactly one completer may consume values and complete the promise even when several workers
     * race (bug 72.11). Waiters are removed by identity, which is safe because every waiter holds a
     * distinct promise.
     * <p>
     * Instances are immutable except for the delivery arbiter.
     */
    public static final class PromiseWithLeftOrRightAndCreatedTime {
        private final AsyncReply asyncReply;
        private final ITcpSocket socket;
        private final boolean isLeft;
        private final long createdTime;
        private final DstKeyAndDstLeftWhenMove xx;
        private final int mpopCount;
        private final List<BaseCommand.SlotWithKeyHash> registeredSlots;

        private final AtomicBoolean delivered = new AtomicBoolean();
        private final AtomicInteger registrations = new AtomicInteger();

        /**
         * Creates a waiter with no pre-registered slot list.
         *
         * @param asyncReply  asynchronous reply
         * @param socket      the client socket
         * @param isLeft      is left or right
         * @param createdTime created time for timeout
         * @param xx          parameter when do move
         * @param mpopCount   number of elements to pop for BLMPOP, 0 means BLPOP/BRPOP (single-element reply)
         */
        public PromiseWithLeftOrRightAndCreatedTime(AsyncReply asyncReply,
                                                    ITcpSocket socket,
                                                    boolean isLeft,
                                                    long createdTime,
                                                    DstKeyAndDstLeftWhenMove xx,
                                                    int mpopCount) {
            this(asyncReply, socket, isLeft, createdTime, xx, mpopCount, List.of());
        }

        /**
         * Creates a waiter with its registered slots.
         *
         * @param asyncReply      asynchronous reply
         * @param socket          the client socket
         * @param isLeft          is left or right
         * @param createdTime     created time for timeout
         * @param xx              parameter when do move
         * @param mpopCount       number of elements to pop for BLMPOP, 0 means BLPOP/BRPOP (single-element reply)
         * @param registeredSlots the keys this waiter is registered on, a multi key block registers the
         *                        same waiter on every key and serving one key must release all of them
         */
        public PromiseWithLeftOrRightAndCreatedTime(AsyncReply asyncReply,
                                                    ITcpSocket socket,
                                                    boolean isLeft,
                                                    long createdTime,
                                                    DstKeyAndDstLeftWhenMove xx,
                                                    int mpopCount,
                                                    List<BaseCommand.SlotWithKeyHash> registeredSlots) {
            this.asyncReply = asyncReply;
            this.socket = socket;
            this.isLeft = isLeft;
            this.createdTime = createdTime;
            this.xx = xx;
            this.mpopCount = mpopCount;
            this.registeredSlots = List.copyOf(registeredSlots);
        }

        /**
         * Convenience constructor without a pop count, defaults {@code mpopCount} to 0 (single-element reply).
         *
         * @param asyncReply  asynchronous reply
         * @param socket      the client socket
         * @param isLeft      is left or right
         * @param createdTime created time for timeout
         * @param xx          parameter when do move
         */
        public PromiseWithLeftOrRightAndCreatedTime(AsyncReply asyncReply,
                                                    ITcpSocket socket,
                                                    boolean isLeft,
                                                    long createdTime,
                                                    DstKeyAndDstLeftWhenMove xx) {
            this(asyncReply, socket, isLeft, createdTime, xx, 0);
        }

        /**
         * Returns the asynchronous reply to complete when a value is delivered.
         *
         * @return the asynchronous reply to complete when a value is delivered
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
         * Returns whether values are taken from the head of the list.
         *
         * @return true when values are taken from the head of the list
         */
        public boolean isLeft() {
            return isLeft;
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
         * Returns the destination for move variants.
         *
         * @return the destination for the move variants, null for plain pops
         */
        public DstKeyAndDstLeftWhenMove xx() {
            return xx;
        }

        /**
         * Returns the number of elements to pop for BLMPOP.
         *
         * @return number of elements to pop for BLMPOP, 0 means BLPOP/BRPOP (single-element reply)
         */
        public int mpopCount() {
            return mpopCount;
        }

        /**
         * One-shot delivery arbiter: the single compare-and-set winner is the only completer allowed to
         * consume values and complete the {@link AsyncReply}. This runs before any value is popped so
         * racing workers do not consume elements for a waiter that another worker is already serving.
         *
         * @return true for the first caller, false for every later one
         */
        public boolean tryMarkDelivered() {
            return delivered.compareAndSet(false, true);
        }
    }

    private static final Logger log = LoggerFactory.getLogger(BlockingList.class);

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
    private static final Set<PromiseWithLeftOrRightAndCreatedTime> allWaiters = ConcurrentHashMap.newKeySet();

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
        BlockingList.inners = newInners;
        BlockingList.slotWorkerEventloopArray = newEventloopArray;

        log.info("Blocking list init by slot worker owners");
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
        BlockingList.slotWorkerEventloopArray = slotWorkerEventloopArray;

        log.info("Blocking list init by slot worker eventloop array");
    }

    /**
     * How many waiters the <b>calling</b> thread has registered on {@code key}.
     * <p>
     * Observability for the move-chain thread spec: {@link #getInnerOrNull()} and {@link #inners} are
     * private, so a spec cannot otherwise tell which worker a waiter landed on.
     *
     * @param key the blocking key
     * @return the registered waiter count on this worker, or -1 when the calling thread owns no Inner
     */
    @TestOnly
    static int registeredWaiterCountOnCurrentWorker(String key) {
        var inner = getInnerOrNull();
        if (inner == null) {
            return -1;
        }
        var list = inner.blockingListPromisesByKey.get(key);
        return list == null ? 0 : list.size();
    }

    /**
     * Returns the Inner instance owned by the current thread, or null when the thread is not
     * a registered slot worker. An unregistered thread can not hold waiters, so a notification from
     * it has nothing to do.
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

        throw new OwnershipViolationException("BlockingList inner not found for thread", -1, -1, Thread.currentThread().threadId());
    }

    @ThreadNeedLocal
    static class Inner {
        Inner(ShardOwner owner) {
            this.owner = owner;
        }

        final ShardOwner owner;

        final HashMap<String, List<PromiseWithLeftOrRightAndCreatedTime>> blockingListPromisesByKey = new HashMap<>();
        // only the worker thread owning this Inner mutates keyCount; volatile ensures cross-thread visibility for diagnostics
        private volatile int keyCount;

        void addOne(String key, PromiseWithLeftOrRightAndCreatedTime one) {
            owner.check("BlockingList.Inner.addOne");
            var list = blockingListPromisesByKey.computeIfAbsent(key, k -> new LinkedList<>());
            if (list.isEmpty()) {
                keyCount++;
            }
            list.add(one);
            one.registered();
            allWaiters.add(one);
        }

        /**
         * Releases one registration of the waiter, the waiter leaves the blocked clients when it is
         * not registered on any key any more.
         *
         * @param one the promise wrap
         */
        void releaseRegistration(PromiseWithLeftOrRightAndCreatedTime one) {
            owner.check("BlockingList.Inner.releaseRegistration");
            if (one.unregistered()) {
                allWaiters.remove(one);
            }
        }

        void removeOne(String key, PromiseWithLeftOrRightAndCreatedTime one) {
            owner.check("BlockingList.Inner.removeOne");
            var list = blockingListPromisesByKey.get(key);
            if (list == null) {
                return;
            }
            if (list.remove(one)) {
                // the waiter is registered on every key of a multi key block, it is only released
                // when the last key is released
                releaseRegistration(one);
                if (list.isEmpty()) {
                    keyCount--;
                    // the key has no waiter left, do not keep an empty entry
                    blockingListPromisesByKey.remove(key);
                }
            }
        }
    }

    /**
     * Add one blocking list promise
     *
     * @param key target blocking key
     * @param one the promise wrap
     */
    public static void addOne(String key, PromiseWithLeftOrRightAndCreatedTime one) {
        getInner().addOne(key, one);
    }

    /**
     * Remove one blocking list promise
     *
     * @param key target blocking key
     * @param one the promise wrap
     */
    public static void removeOne(String key, PromiseWithLeftOrRightAndCreatedTime one) {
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

    @TestOnly
    static byte[][] setReplyLPushIfBlockingListExist(String key, byte[][] elementValueBytesArray) {
        return setReplyIfBlockingListExist(key, true, elementValueBytesArray, null);
    }

    @TestOnly
    static byte[][] setReplyRPushIfBlockingListExist(String key, byte[][] elementValueBytesArray) {
        return setReplyIfBlockingListExist(key, false, elementValueBytesArray, null);
    }

    private static final LocalPersist localPersist = LocalPersist.getInstance();

    /**
     * Set reply to blocking clients when list values are added
     *
     * @param key                    target key
     * @param addFirst               is added from left
     * @param elementValueBytesArray list values added
     * @param baseCommand            base command
     * @return list values exclude sent to blocking clients, null if key is not blocking
     */
    public static byte[][] setReplyIfBlockingListExist(String key, boolean addFirst, byte[][] elementValueBytesArray, BaseCommand baseCommand) {
        // baseCommand may be null (the two @TestOnly wrappers pass null), and there is no single slot
        // to build a ShardContext from — each woken waiter targets its own xx.dstSlotWithKeyHash.slot()
        return setReplyIfBlockingListExist(key, addFirst, elementValueBytesArray,
                baseCommand != null ? baseCommand.servicesSnapshot() : ShardServices.unbound(),
                baseCommand != null ? ShardOpts.of(baseCommand) : ShardOpts.empty());
    }

    /**
     * Twin of {@link #setReplyIfBlockingListExist(String, boolean, byte[][], BaseCommand)} for a caller
     * that already holds the origin options.
     *
     * @param key                    target key
     * @param addFirst               is added from left
     * @param elementValueBytesArray list values added
     * @param fallback               services for the per-waiter destination hop
     * @param opts                   the origin's options
     * @return list values exclude sent to blocking clients, null if key is not blocking
     */
    public static byte[][] setReplyIfBlockingListExist(String key, boolean addFirst, byte[][] elementValueBytesArray,
                                                       ShardServices fallback, ShardOpts opts) {
        var inner = getInner();
        var list = inner.blockingListPromisesByKey.get(key);
        if (list == null || list.isEmpty()) {
            return null;
        }

        byte[][] fromLeftToRight;
        if (addFirst) {
            fromLeftToRight = new byte[elementValueBytesArray.length][];
            for (int i = 0; i < elementValueBytesArray.length; i++) {
                fromLeftToRight[i] = elementValueBytesArray[elementValueBytesArray.length - i - 1];
            }
        } else {
            fromLeftToRight = elementValueBytesArray;
        }

        int removedCount = 0;
        // the global cleanup removes the waiter from the other keys, it must not run while the
        // serving list is iterated
        var releasedWaiters = new ArrayList<PromiseWithLeftOrRightAndCreatedTime>();
        var it = list.iterator();
        int leftI = 0;
        int rightI = 0;
        while (it.hasNext()) {
            var promise = it.next();
            if (promise.asyncReply.isDone()) {
                it.remove();
                removedCount++;
                inner.releaseRegistration(promise);
                continue;
            }

            // check element availability before marking the waiter delivered so remaining waiters stay wakeable
            if (leftI + rightI >= fromLeftToRight.length) {
                break;
            }

            // one-shot delivery arbiter: a waiter that lost the race consumes no value, drop it as stale
            if (!promise.tryMarkDelivered()) {
                it.remove();
                removedCount++;
                inner.releaseRegistration(promise);
                continue;
            }

            if (promise.isLeft) {
                var leftValueBytes = fromLeftToRight[leftI];
                var xx = promise.xx();
                if (xx != null) {
                    fromLeftToRight[leftI] = null;
                    leftI++;

                    // do move
                    var dstSlot = xx.dstSlotWithKeyHash.slot();
                    // Bug 96.4: the destination write is attributed to the BLOCKED WAITER's socket,
                    // not the pushing client's — hence opts.withSocket(promise.socket()).
                    SlotHub.post(dstSlot, fallback, ctx -> {
                        var r = RGroup.moveDstCallback(ctx, opts.withSocket(promise.socket()),
                                xx.dstSlotWithKeyHash, xx.dstLeft, leftValueBytes);
                        // the waiter has no in-flight request: attribute on its own net worker, and complete
                        // the waiter's reply only once the attribution was recorded there
                        SocketInspector.applyWriteAttributionOnNetWorker(promise.socket(), dstSlot, r.lsn(),
                                () -> promise.asyncReply().complete(r.reply()));
                    }, "BlockingList.moveDstCallback");
                } else if (promise.mpopCount > 0) {
                    // BLMPOP wake-up: peek up to mpopCount values before completing so a lost complete drops nothing
                    int available = fromLeftToRight.length - rightI - leftI;
                    int take = Math.min(promise.mpopCount, available);
                    var valueReplies = new Reply[take];
                    for (int k = 0; k < take; k++) {
                        valueReplies[k] = new BulkReply(fromLeftToRight[leftI + k]);
                    }
                    var outer = new Reply[2];
                    outer[0] = new BulkReply(key);
                    outer[1] = new MultiBulkReply(valueReplies);
                    if (promise.asyncReply.complete(new MultiBulkReply(outer))) {
                        for (int k = 0; k < take; k++) {
                            fromLeftToRight[leftI] = null;
                            leftI++;
                        }
                    }
                } else {
                    var replies = new Reply[2];
                    replies[0] = new BulkReply(key);
                    replies[1] = new BulkReply(leftValueBytes);
                    if (promise.asyncReply.complete(new MultiBulkReply(replies))) {
                        fromLeftToRight[leftI] = null;
                        leftI++;
                    }
                }
                it.remove();
                removedCount++;
                // the serving key registration is released here, a multi key block registers the
                // waiter on every key, release all of them after the iteration
                inner.releaseRegistration(promise);
                releasedWaiters.add(promise);
            } else {
                var index = fromLeftToRight.length - 1 - rightI;
                var rightValueBytes = fromLeftToRight[index];
                var xx = promise.xx();
                if (xx != null) {
                    fromLeftToRight[index] = null;
                    rightI++;

                    // do move
                    var dstSlot = xx.dstSlotWithKeyHash.slot();
                    // Bug 96.4: the destination write is attributed to the BLOCKED WAITER's socket,
                    // not the pushing client's — hence opts.withSocket(promise.socket()).
                    SlotHub.post(dstSlot, fallback, ctx -> {
                        var r = RGroup.moveDstCallback(ctx, opts.withSocket(promise.socket()),
                                xx.dstSlotWithKeyHash, xx.dstLeft, rightValueBytes);
                        // the waiter has no in-flight request: attribute on its own net worker, and complete
                        // the waiter's reply only once the attribution was recorded there
                        SocketInspector.applyWriteAttributionOnNetWorker(promise.socket(), dstSlot, r.lsn(),
                                () -> promise.asyncReply().complete(r.reply()));
                    }, "BlockingList.moveDstCallback");
                } else if (promise.mpopCount > 0) {
                    int available = fromLeftToRight.length - rightI - leftI;
                    int take = Math.min(promise.mpopCount, available);
                    var valueReplies = new Reply[take];
                    for (int k = 0; k < take; k++) {
                        valueReplies[k] = new BulkReply(fromLeftToRight[index - k]);
                    }
                    var outer = new Reply[2];
                    outer[0] = new BulkReply(key);
                    outer[1] = new MultiBulkReply(valueReplies);
                    if (promise.asyncReply.complete(new MultiBulkReply(outer))) {
                        for (int k = 0; k < take; k++) {
                            fromLeftToRight[fromLeftToRight.length - 1 - rightI] = null;
                            rightI++;
                        }
                    }
                } else {
                    var replies = new Reply[2];
                    replies[0] = new BulkReply(key);
                    replies[1] = new BulkReply(rightValueBytes);
                    if (promise.asyncReply.complete(new MultiBulkReply(replies))) {
                        fromLeftToRight[index] = null;
                        rightI++;
                    }
                }
                it.remove();
                removedCount++;
                // the serving key registration is released here, a multi key block registers the
                // waiter on every key, release all of them after the iteration
                inner.releaseRegistration(promise);
                releasedWaiters.add(promise);
            }
        }

        for (var released : releasedWaiters) {
            removeEverywhere(released);
        }

        if (removedCount > 0) {
            if (list.isEmpty()) {
                inner.keyCount--;
                // the key has no waiter left, do not keep an empty entry
                inner.blockingListPromisesByKey.remove(key);
            }
        }

        int returnLength = fromLeftToRight.length - leftI - rightI;
        if (returnLength == 0) {
            return new byte[0][];
        }

        var returnBytesArray = new byte[returnLength][];
        System.arraycopy(fromLeftToRight, leftI, returnBytesArray, 0, returnBytesArray.length);

        if (addFirst) {
            // sort back
            var fromRightToLeft = new byte[returnBytesArray.length][];
            for (int i = 0; i < fromRightToLeft.length; i++) {
                fromRightToLeft[i] = returnBytesArray[returnBytesArray.length - i - 1];
            }
            return fromRightToLeft;
        } else {
            return returnBytesArray;
        }
    }

    @TestOnly
    static PromiseWithLeftOrRightAndCreatedTime addBlockingListPromiseByKey(String key, AsyncReply asyncReply, ITcpSocket socket, boolean isLeft) {
        return addBlockingListPromiseByKey(key, asyncReply, socket, isLeft, null);
    }

    /**
     * Add blocking list promise by key
     *
     * @param key        target key
     * @param asyncReply blocking asynchronous reply
     * @param socket     the client socket
     * @param isLeft     is left or right
     * @param xx         parameter for move
     * @return promise with left or right and created time
     */
    static PromiseWithLeftOrRightAndCreatedTime addBlockingListPromiseByKey(String key, AsyncReply asyncReply, ITcpSocket socket,
                                                                            boolean isLeft, DstKeyAndDstLeftWhenMove xx) {
        var one = new PromiseWithLeftOrRightAndCreatedTime(asyncReply, socket, isLeft, System.currentTimeMillis(), xx);
        getInner().addOne(key, one);
        return one;
    }

    /**
     * Remove blocking list promise by key when timeout
     *
     * @param key target key
     * @param one promise with left or right and created time
     */
    static void removeBlockingListPromiseByKey(String key, PromiseWithLeftOrRightAndCreatedTime one) {
        getInner().removeOne(key, one);
    }

    /**
     * Removes the waiter from every key it was registered on. A multi key block registers the same
     * waiter on every key, serving one of them must release all of them, else the waiter stays in
     * the other keys and the blocked client count keeps growing.
     *
     * @param one the promise wrap
     */
    public static void removeEverywhere(PromiseWithLeftOrRightAndCreatedTime one) {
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
            }, "BlockingList.removeEverywhere");
        }
    }

    /**
     * Remove blocking list promise by socket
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
                var iter = inner.blockingListPromisesByKey.values().iterator();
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
                    inner.keyCount = inner.blockingListPromisesByKey.size();
                }
            });
        }
    }

    @TestOnly
    static void clearBlockingListPromisesForAllKeys() {
        for (var inner : inners) {
            inner.blockingListPromisesByKey.clear();
            inner.keyCount = 0;
        }
        allWaiters.clear();
    }
}
