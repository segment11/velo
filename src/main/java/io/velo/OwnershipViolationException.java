package io.velo;

/**
 * Thrown when an owner-checked service is touched from a thread other than its owning slot worker.
 * <p>
 * It extends {@link RuntimeException} directly, not {@link IllegalStateException}, so that no existing
 * {@code catch (IllegalStateException)} site (in Velo or in a third-party library) can swallow it.
 */
public class OwnershipViolationException extends RuntimeException {
    private final String what;
    private final int workerId;
    private final long ownerThreadId;
    private final long currentThreadId;

    /**
     * Constructs the exception.
     *
     * @param what            the checked operation
     * @param workerId        the owning slot worker id
     * @param ownerThreadId   the thread id of the owner, or -1 when the owner is not bound
     * @param currentThreadId the thread id that performed the check
     */
    public OwnershipViolationException(String what, int workerId, long ownerThreadId, long currentThreadId) {
        super("Ownership violation: " + what + ", worker id=" + workerId
                + ", owner thread id=" + ownerThreadId + ", current thread id=" + currentThreadId);
        this.what = what;
        this.workerId = workerId;
        this.ownerThreadId = ownerThreadId;
        this.currentThreadId = currentThreadId;
    }

    /**
     * @return the checked operation
     */
    public String getWhat() {
        return what;
    }

    /**
     * @return the owning slot worker id
     */
    public int getWorkerId() {
        return workerId;
    }

    /**
     * @return the thread id of the owner, or -1 when the owner is not bound
     */
    public long getOwnerThreadId() {
        return ownerThreadId;
    }

    /**
     * @return the thread id that performed the check
     */
    public long getCurrentThreadId() {
        return currentThreadId;
    }
}
