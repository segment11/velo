package io.velo.repl.v2;

import java.util.Objects;
import java.util.function.LongSupplier;

import org.jetbrains.annotations.NotNull;

/**
 * Node-wide replication bandwidth monitor and tumbling 1-second window rate limiter.
 *
 * <p>Shared across all slots on a node to pace concurrent {@code SNAPSHOT_DATA} and catch-up
 * {@code FETCH_BATCH} transfers without blocking ActiveJ slot-worker event loops.
 * When {@link #maxBytesPerSecond()} is {@code <= 0}, rate limiting is disabled (unlimited)
 * while byte throughput is still tracked for observability.
 */
public class ReplFlowMonitor {
    /** Fixed tumbling window length in milliseconds. */
    public static final long WINDOW_MS = 1000L;

    private final LongSupplier maxBytesPerSecondSupplier;
    private final LongSupplier clockMs;

    private long windowStartMs;
    private long windowUsedBytes;
    private long lastSecondBytes;

    /**
     * Creates a flow monitor using {@link System#currentTimeMillis()} as its clock.
     *
     * @param maxBytesPerSecondSupplier supplies the current byte/sec limit ({@code <= 0} means unlimited)
     */
    public ReplFlowMonitor(@NotNull LongSupplier maxBytesPerSecondSupplier) {
        this(maxBytesPerSecondSupplier, System::currentTimeMillis);
    }

    /**
     * Creates a flow monitor with an injectable clock for deterministic testing.
     *
     * @param maxBytesPerSecondSupplier supplies the current byte/sec limit ({@code <= 0} means unlimited)
     * @param clockMs                   wall-clock millisecond supplier
     */
    public ReplFlowMonitor(@NotNull LongSupplier maxBytesPerSecondSupplier, @NotNull LongSupplier clockMs) {
        this.maxBytesPerSecondSupplier = Objects.requireNonNull(
                maxBytesPerSecondSupplier, "maxBytesPerSecondSupplier must not be null");
        this.clockMs = Objects.requireNonNull(clockMs, "clockMs must not be null");
        this.windowStartMs = clockMs.getAsLong();
    }

    /**
     * Returns the currently configured maximum replication transfer rate in bytes/sec ({@code <= 0} = unlimited).
     *
     * @return maximum bytes per second
     */
    public long maxBytesPerSecond() {
        return Math.max(0L, maxBytesPerSecondSupplier.getAsLong());
    }

    /**
     * Returns whether rate limiting is currently active ({@code maxBytesPerSecond() > 0}).
     *
     * @return {@code true} if throttling is enabled
     */
    public boolean isEnabled() {
        return maxBytesPerSecond() > 0L;
    }

    /**
     * Reserves up to {@code requestedBytes} from the current 1-second transfer budget.
     *
     * <p>When rate limiting is disabled ({@code maxBytesPerSecond() <= 0}), returns {@code requestedBytes}
     * immediately and records it in the current window for throughput observability.
     * When enabled and the current window is exhausted, returns {@code 0}.
     *
     * @param requestedBytes desired batch size in bytes (must be {@code > 0})
     * @return granted byte budget in {@code [0, requestedBytes]}
     * @throws IllegalArgumentException if {@code requestedBytes <= 0}
     */
    public synchronized int acquireBudget(int requestedBytes) {
        if (requestedBytes <= 0) {
            throw new IllegalArgumentException("requestedBytes must be > 0, given: " + requestedBytes);
        }
        rollWindowIfNeeded(clockMs.getAsLong());
        long limit = maxBytesPerSecond();
        if (limit <= 0L) {
            windowUsedBytes += requestedBytes;
            return requestedBytes;
        }
        long remaining = limit - windowUsedBytes;
        if (remaining <= 0L) {
            return 0;
        }
        int granted = (int) Math.min(requestedBytes, remaining);
        windowUsedBytes += granted;
        return granted;
    }

    /**
     * Refunds unused bytes from a previous {@link #acquireBudget(int)} reservation when the actual
     * encoded batch was smaller than the granted budget.
     *
     * @param unusedBytes non-negative unused byte count
     * @throws IllegalArgumentException if {@code unusedBytes < 0}
     */
    public synchronized void refund(int unusedBytes) {
        if (unusedBytes < 0) {
            throw new IllegalArgumentException("unusedBytes must be >= 0, given: " + unusedBytes);
        }
        if (unusedBytes == 0) {
            return;
        }
        rollWindowIfNeeded(clockMs.getAsLong());
        windowUsedBytes = Math.max(0L, windowUsedBytes - unusedBytes);
    }

    /**
     * Records unthrottled bytes transferred (e.g., caught-up live replication) for throughput observability.
     *
     * @param bytes non-negative byte count
     * @throws IllegalArgumentException if {@code bytes < 0}
     */
    public synchronized void recordUnthrottled(int bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("bytes must be >= 0, given: " + bytes);
        }
        if (bytes == 0) {
            return;
        }
        rollWindowIfNeeded(clockMs.getAsLong());
        windowUsedBytes += bytes;
    }

    /**
     * Returns milliseconds remaining until the next 1-second window begins, or {@code 0} if unlimited
     * or if the current window has already elapsed.
     *
     * @return non-negative delay in milliseconds (at least {@code 1} when throttled mid-window)
     */
    public synchronized long millisUntilNextWindow() {
        if (!isEnabled()) {
            return 0L;
        }
        long now = clockMs.getAsLong();
        rollWindowIfNeeded(now);
        long elapsed = now - windowStartMs;
        if (elapsed >= WINDOW_MS) {
            return 1L;
        }
        return Math.max(1L, WINDOW_MS - elapsed);
    }

    /**
     * Returns the total bytes transferred in the most recently completed 1-second window.
     *
     * @return bytes per second in the last completed window
     */
    public synchronized long transferredBytesPerSecond() {
        rollWindowIfNeeded(clockMs.getAsLong());
        return lastSecondBytes;
    }

    private void rollWindowIfNeeded(long now) {
        long elapsed = now - windowStartMs;
        if (elapsed < 0L) {
            windowStartMs = now;
            return;
        }
        if (elapsed >= WINDOW_MS) {
            if (elapsed >= 2L * WINDOW_MS) {
                lastSecondBytes = 0L;
            } else {
                lastSecondBytes = windowUsedBytes;
            }
            windowUsedBytes = 0L;
            windowStartMs = now;
        }
    }
}
