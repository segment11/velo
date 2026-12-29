package io.velo;

import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Generates unique IDs using the Snowflake algorithm.
 * This class provides methods to generate unique IDs based on a combination of timestamp, datacenter ID, machine ID, and sequence number.
 */
public class SnowFlake {
    private static final Logger log = LoggerFactory.getLogger(SnowFlake.class);
    /**
     * Start timestamp for the Snowflake algorithm.
     */
    private final static long START_STAMP = 1701354128058L;

    /**
     * Number of bits allocated for the sequence.
     */
    private final static long SEQUENCE_BIT = 12;

    /**
     * Number of bits allocated for the machine ID.
     */
    private final static long MACHINE_BIT = 5;

    /**
     * Number of bits allocated for the datacenter ID.
     */
    private final static long DATACENTER_BIT = 5;

    /**
     * Maximum number of datacenters.
     */
    private final static long MAX_DATACENTER_NUM = ~(-1L << DATACENTER_BIT);

    /**
     * Maximum number of machines.
     */
    private final static long MAX_MACHINE_NUM = ~(-1L << MACHINE_BIT);

    /**
     * Maximum sequence number.
     */
    private final static long MAX_SEQUENCE = ~(-1L << SEQUENCE_BIT);

    /**
     * Left shift bits for machine ID.
     */
    private final static long MACHINE_LEFT = SEQUENCE_BIT;

    /**
     * Left shift bits for datacenter ID.
     */
    private final static long DATACENTER_LEFT = SEQUENCE_BIT + MACHINE_BIT;

    /**
     * Left shift bits for timestamp.
     */
    /**
     * Left shift bits for the timestamp, also the count of the low sequence / datacenter / machine bits.
     */
    public final static long TIMESTAMP_LEFT = DATACENTER_LEFT + DATACENTER_BIT;

    static {
        log.info("SnowFlake config: START_STAMP={}, SEQUENCE_BIT={}, MACHINE_BIT={}, DATACENTER_BIT={}, "
                        + "MAX_DATACENTER_NUM={}, MAX_MACHINE_NUM={}, MAX_SEQUENCE={}, "
                        + "MACHINE_LEFT={}, DATACENTER_LEFT={}, TIMESTAMP_LEFT={}",
                START_STAMP, SEQUENCE_BIT, MACHINE_BIT, DATACENTER_BIT,
                MAX_DATACENTER_NUM, MAX_MACHINE_NUM, MAX_SEQUENCE,
                MACHINE_LEFT, DATACENTER_LEFT, TIMESTAMP_LEFT);
    }

    /**
     * Datacenter ID.
     */
    private final long datacenterId;

    /**
     * Machine ID.
     */
    private final long machineId;

    /**
     * Sequence number.
     */
    private long sequence = 0L;

    /**
     * Last timestamp used for generating an ID.
     */
    @VisibleForTesting
    long lastStamp = -1L;

    /**
     * Creates a new Snowflake ID generator.
     *
     * @param datacenterId the datacenter ID
     * @param machineId    the machine ID
     */
    public SnowFlake(long datacenterId, long machineId) {
        if (datacenterId > MAX_DATACENTER_NUM || datacenterId < 0) {
            throw new IllegalArgumentException("Parameter datacenterId can't be greater than MAX_DATACENTER_NUM or less than 0, datacenterId=" + datacenterId);
        }
        if (machineId > MAX_MACHINE_NUM || machineId < 0) {
            throw new IllegalArgumentException("Parameter machineId can't be greater than MAX_MACHINE_NUM or less than 0, machineId=" + machineId);
        }
        this.datacenterId = datacenterId;
        this.machineId = machineId;
    }

    /**
     * Last generated ID for synchronization comparison.
     */
    private long lastNextId;

    /**
     * The slot worker that owns this snow flake, or null when it is unbound (test constructors).
     */
    private volatile ShardOwner owner;

    /**
     * Binds this snow flake to its owning slot worker. Called once during startup, after the owners are bound.
     *
     * @param owner the owning slot worker's owner
     */
    public void bindOwner(ShardOwner owner) {
        this.owner = owner;
    }

    /**
     * Returns the last generated ID.
     *
     * @return the last generated ID
     * @throws OwnershipViolationException when bound and the calling thread is not the owner thread
     */
    public long getLastNextId() {
        var o = owner;
        if (o != null) {
            o.check("SnowFlake.getLastNextId");
        }
        return lastNextId;
    }

    /**
     * Returns a scan-begin sequence value built from the timestamp part only, so it is comparable
     * across all snowflake instances of this process: every slot's snowflake shares the same start
     * stamp and bit layout, while the sequence bits are private per instance and therefore not
     * ordered across instances.
     *
     * @return the timestamp-part-only epoch value
     */
    public static long asBeginScanSeqEpoch() {
        return (System.currentTimeMillis() - START_STAMP) << TIMESTAMP_LEFT;
    }

    /**
     * Generates the next unique ID.
     *
     * @return the next unique ID
     * @throws RuntimeException             if the system clock moves backwards
     * @throws OwnershipViolationException when bound and the calling thread is not the owner thread
     */
    public long nextId() {
        var o = owner;
        if (o != null) {
            o.check("SnowFlake.nextId");
        }
        return nextIdUnchecked();
    }

    /**
     * Generates the next unique ID without the ownership check. Construction-time only:
     * {@link io.velo.persist.OneSlot}'s constructor runs on a non-owner thread, and
     * {@code ManageCommand} / {@code ClusterxCommand} lazy slot init also runs off-owner.
     *
     * @return the next unique ID
     * @throws RuntimeException if the system clock moves backwards
     */
    public long nextIdUnchecked() {
        long currentStamp = getNewStamp();
        if (currentStamp < lastStamp) {
            throw new RuntimeException("Clock moved backwards. refusing to generate id");
        }

        if (currentStamp == lastStamp) {
            sequence = (sequence + 1) & MAX_SEQUENCE;
            // reach the max sequence
            if (sequence == 0L) {
                currentStamp = getNextMill();
            }
        } else {
            // next mill
            sequence = 0L;
        }

        lastStamp = currentStamp;

        lastNextId = (currentStamp - START_STAMP) << TIMESTAMP_LEFT
                | datacenterId << DATACENTER_LEFT
                | machineId << MACHINE_LEFT
                | sequence;
        return lastNextId;
    }

    /**
     * Waits until the next millisecond and returns the new timestamp.
     *
     * @return the new timestamp
     */
    private long getNextMill() {
        long mill = getNewStamp();
        while (mill <= lastStamp) {
            mill = getNewStamp();
        }
        return mill;
    }

    /**
     * Returns the current timestamp.
     *
     * @return the current timestamp
     */
    private long getNewStamp() {
        return System.currentTimeMillis();
    }

    /**
     * Checks if the given ID is expired based on the specified number of seconds from now and a comparison timestamp.
     *
     * @param id             the ID to check
     * @param secondsFromNow the number of seconds from now
     * @param compareStamp   the comparison timestamp
     * @return true if the ID is expired, false otherwise
     */
    public static boolean isExpired(long id, int secondsFromNow, long compareStamp) {
        if (secondsFromNow <= 0) {
            return false;
        }

        return (compareStamp - secondsFromNow * 1000L) - ((id >> TIMESTAMP_LEFT) + START_STAMP) > 0;
    }

    /**
     * Checks if the given ID is expired based on the specified number of seconds from now.
     *
     * @param id             the ID to check
     * @param secondsFromNow the number of seconds from now
     * @return true if the ID is expired, false otherwise
     */
    @TestOnly
    static boolean isExpired(long id, int secondsFromNow) {
        return isExpired(id, secondsFromNow, System.currentTimeMillis());
    }
}