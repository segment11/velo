package io.velo;

import java.util.HashMap;

import io.activej.eventloop.Eventloop;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The owner of a slot worker's thread-confined state.
 * <p>
 * There is one instance per slot worker. It is bound on the worker thread at startup, before the event loop runs,
 * and never rebound. Services that are owned by a slot worker hold their {@code ShardOwner} and call
 * {@link #check(String)} at every mutating entry point, so that an off-owner access fails loudly instead of
 * corrupting unsynchronized state. The check is one {@code long} compare: no lock, no allocation on the happy path.
 */
public final class ShardOwner {
    private static final int MAX_DENSE_SPAN = 256;
    private static final ThreadLocal<ShardOwner> CURRENT = new ThreadLocal<>();
    private static final HashMap<Long, ShardOwner> BOUND_BY_TID = new HashMap<>();
    private static volatile OwnerIndex OWNER_INDEX = OwnerIndex.EMPTY;

    private record OwnerIndex(long minId, ShardOwner[] byOffset, boolean complete) {
        static final OwnerIndex EMPTY = new OwnerIndex(0L, new ShardOwner[0], true);
    }

    private final int workerId;
    private final @Nullable Eventloop eventloop;
    private volatile long ownerThreadId = -1;

    /**
     * Creates a new shard owner.
     *
     * @param workerId  the slot worker id
     * @param eventloop the worker's event loop, or null in unit-test mode
     */
    public ShardOwner(int workerId, @Nullable Eventloop eventloop) {
        this.workerId = workerId;
        this.eventloop = eventloop;
    }

    /**
     * Returns the slot worker id.
     *
     * @return the slot worker id
     */
    public int workerId() {
        return workerId;
    }

    /**
     * Returns the worker's event loop.
     *
     * @return the worker's event loop, or null in unit-test mode
     */
    public @Nullable Eventloop eventloop() {
        return eventloop;
    }

    /**
     * Returns the thread id of the owner.
     *
     * @return the thread id of the owner, or -1 when the owner is not bound
     */
    public long ownerThreadId() {
        return ownerThreadId;
    }

    /**
     * Checks whether an owner thread has been bound.
     *
     * @return true when an owner thread has been bound
     */
    public boolean isBound() {
        return ownerThreadId != -1;
    }

    /**
     * Checks whether the calling thread is the owner thread.
     *
     * @return true when the calling thread is the owner thread
     */
    public boolean isOwnerThread() {
        return Thread.currentThread().threadId() == ownerThreadId;
    }

    /**
     * Fails when the calling thread is not the owner thread.
     *
     * @param what the checked operation, reported in the exception
     * @throws OwnershipViolationException when the owner is not bound or the calling thread is a foreign thread
     */
    public void check(String what) {
        var currentThreadId = Thread.currentThread().threadId();
        if (ownerThreadId == -1 || currentThreadId != ownerThreadId) {
            throw new OwnershipViolationException(what, workerId, ownerThreadId, currentThreadId);
        }
    }

    /**
     * Binds the owner to the calling thread and publishes it as the calling thread's current owner.
     * <p>
     * Called once per slot worker, on the worker thread, before the event loop runs.
     *
     * @param owner the owner to bind
     */
    public static void bindOnWorkerThread(ShardOwner owner) {
        long tid = Thread.currentThread().threadId();
        owner.ownerThreadId = tid;
        CURRENT.set(owner);
        synchronized (ShardOwner.class) {
            BOUND_BY_TID.put(tid, owner);
            rebuildOwnerIndexLocked();
        }
    }

    /**
     * Returns the owner bound to the calling thread.
     * Uses a dense copy-on-write array indexed by {@code threadId - minId} to avoid
     * {@link ThreadLocal.ThreadLocalMap} bucket collisions on hot slot-worker paths,
     * falling back to {@link ThreadLocal} only when thread IDs span more than {@value #MAX_DENSE_SPAN}.
     *
     * @return the {@code ShardOwner} bound to the calling thread, or null when the thread is not a bound slot worker
     */
    public static @Nullable ShardOwner current() {
        var idx = OWNER_INDEX;
        long off = Thread.currentThread().threadId() - idx.minId;
        if (off >= 0 && off < idx.byOffset.length) {
            return idx.byOffset[(int) off];
        }
        return idx.complete ? null : CURRENT.get();
    }

    private static void rebuildOwnerIndexLocked() {
        if (BOUND_BY_TID.isEmpty()) {
            OWNER_INDEX = OwnerIndex.EMPTY;
            return;
        }
        long minId = Long.MAX_VALUE;
        long maxId = Long.MIN_VALUE;
        for (long tid : BOUND_BY_TID.keySet()) {
            if (tid < minId) {
                minId = tid;
            }
            if (tid > maxId) {
                maxId = tid;
            }
        }
        long span = maxId - minId + 1;
        if (span > 0 && span <= MAX_DENSE_SPAN) {
            var arr = new ShardOwner[(int) span];
            for (var entry : BOUND_BY_TID.entrySet()) {
                arr[(int) (entry.getKey() - minId)] = entry.getValue();
            }
            OWNER_INDEX = new OwnerIndex(minId, arr, true);
        } else {
            OWNER_INDEX = new OwnerIndex(0L, new ShardOwner[0], false);
        }
    }

    /**
     * Binds this owner to the calling thread and publishes it as current. Test only.
     */
    @TestOnly
    public void bindForTest() {
        bindOnWorkerThread(this);
    }

    /**
     * Sets the owner thread id without binding the thread-local current owner. Test only.
     *
     * @param threadId the thread id to set as the owner
     */
    @TestOnly
    public void bindForTestThreadId(long threadId) {
        this.ownerThreadId = threadId;
    }

    /**
     * Creates an owner for the given worker whose owner thread is the given thread id; the thread-local current
     * owner is left untouched. Test only.
     *
     * @param workerId the slot worker id
     * @param threadId the thread id to set as the owner
     * @return the new owner
     */
    @TestOnly
    public static ShardOwner forTestThreadId(int workerId, long threadId) {
        var owner = new ShardOwner(workerId, null);
        owner.ownerThreadId = threadId;
        return owner;
    }

    /**
     * Clears the thread-local current owner of the calling thread. Test only.
     */
    @TestOnly
    public static void unbindForTest() {
        long tid = Thread.currentThread().threadId();
        CURRENT.remove();
        synchronized (ShardOwner.class) {
            if (BOUND_BY_TID.remove(tid) != null) {
                rebuildOwnerIndexLocked();
            }
        }
    }

    /**
     * Creates an owner for the given worker whose owner thread is the calling thread; the thread-local current
     * owner is left untouched. Used by static initializers that run on the class-loading thread.
     *
     * @param workerId the slot worker id
     * @return the new owner
     */
    public static ShardOwner forCurrentThread(int workerId) {
        var owner = new ShardOwner(workerId, null);
        owner.ownerThreadId = Thread.currentThread().threadId();
        return owner;
    }
}
