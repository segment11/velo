package io.velo.repl.v2;

/**
 * Structured 1-byte error codes returned in X-REPL v2 {@link ReplMessageType#ERROR} frames.
 */
public enum ReplErrorCode {
    /** Topology or configuration mismatch (for example, slot count or buckets-per-slot mismatch). */
    INCOMPATIBLE((byte) 1),

    /** Requested LSN is older than the master's earliest retained binlog LSN. */
    LSN_EXPIRED((byte) 2),

    /** Slave replication ID does not match the master's current replication ID. */
    REPLID_MISMATCH((byte) 3),

    /** Master is not serving the requested slot or session. */
    NOT_SERVING((byte) 4),

    /** Unexpected internal server error on the master. */
    INTERNAL((byte) 5),

    /**
     * The request may succeed if the slave re-handshakes: the master is not serving the slot yet
     * (a migration target that has not caught up), the master does not know the session (a registration race
     * between two connections of the same slave), or the parked fetch was cancelled (the registry was closed
     * by a failover, a demotion prepare or a slot release, or the session was evicted while idle). A cancelled
     * fetch is never the terminal answer: whether the slot is still served is decided at the next handshake.
     */
    RETRYABLE((byte) 6);

    /** Explicit 1-byte wire error code. */
    public final byte code;

    ReplErrorCode(byte code) {
        this.code = code;
    }

    /**
     * Resolves a {@link ReplErrorCode} from its 1-byte wire code.
     *
     * @param code the 1-byte wire error code
     * @return the matching {@link ReplErrorCode}
     * @throws IllegalArgumentException if {@code code} does not match any known error code
     */
    public static ReplErrorCode fromCode(byte code) {
        return switch (code) {
            case 1 -> INCOMPATIBLE;
            case 2 -> LSN_EXPIRED;
            case 3 -> REPLID_MISMATCH;
            case 4 -> NOT_SERVING;
            case 5 -> INTERNAL;
            case 6 -> RETRYABLE;
            default -> throw new IllegalArgumentException("Unknown X-REPL v2 error code: " + code);
        };
    }
}
