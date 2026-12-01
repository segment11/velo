package io.velo.repl.v2;

/**
 * Explicit 1-byte message opcodes for the X-REPL v2 replication wire protocol.
 *
 * <p>Every request and response carries a distinct opcode with no length-based overloading.
 */
public enum ReplMessageType {
    /** Handshake request sent from slave to master. */
    HELLO((byte) 1, false),

    /** Handshake response sent from master to slave. */
    HI((byte) 2, true),

    /** Snapshot batch pull request sent from slave to master. */
    SNAPSHOT_NEXT((byte) 3, false),

    /** Snapshot batch response sent from master to slave. */
    SNAPSHOT_DATA((byte) 4, true),

    /** Long-poll incremental binlog fetch request sent from slave to master. */
    FETCH((byte) 5, false),

    /** Incremental binlog batch response sent from master to slave. */
    FETCH_BATCH((byte) 6, true),

    /** Bidirectional session teardown request. */
    BYE((byte) 7, false),

    /** Bidirectional session teardown acknowledgement. */
    BYE_ACK((byte) 8, true),

    /** Structured error response sent from master to slave. */
    ERROR((byte) 9, true);

    /** Explicit 1-byte wire opcode. */
    public final byte code;

    /** {@code true} for response/error frames, {@code false} for request frames. */
    public final boolean isMasterToSlaveResponse;

    ReplMessageType(byte code, boolean isMasterToSlaveResponse) {
        this.code = code;
        this.isMasterToSlaveResponse = isMasterToSlaveResponse;
    }

    /**
     * Resolves a {@link ReplMessageType} from its 1-byte wire opcode.
     *
     * @param code the 1-byte wire opcode
     * @return the matching {@link ReplMessageType}
     * @throws IllegalArgumentException if {@code code} does not match any known message type
     */
    public static ReplMessageType fromCode(byte code) {
        return switch (code) {
            case 1 -> HELLO;
            case 2 -> HI;
            case 3 -> SNAPSHOT_NEXT;
            case 4 -> SNAPSHOT_DATA;
            case 5 -> FETCH;
            case 6 -> FETCH_BATCH;
            case 7 -> BYE;
            case 8 -> BYE_ACK;
            case 9 -> ERROR;
            default -> throw new IllegalArgumentException("Unknown X-REPL v2 message type code: " + code);
        };
    }
}
