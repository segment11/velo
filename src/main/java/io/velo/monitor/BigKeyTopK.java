package io.velo.monitor;

import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

import org.jetbrains.annotations.NotNull;

/**
 * Tracks the top k biggest keys by byte length using a priority queue.
 */
public class BigKeyTopK {
    /** The configuration key for the top-k tracking interval. */
    public static final String KEY_IN_DYN_CONFIG = "monitor_big_key_top_k";

    /**
     * Represents a key and its byte length.
     *
     * @param key    the key name
     * @param length the byte length of the key
     */
    public record BigKey(String key, int length) {
        @Override
        public @NotNull String toString() {
            return "BigKey{" +
                    "key='" + key + '\'' +
                    ", length=" + length +
                    '}';
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null || getClass() != obj.getClass()) {
                return false;
            }
            BigKey that = (BigKey) obj;
            return key.equals(that.key);
        }

        @Override
        public int hashCode() {
            return key.hashCode();
        }
    }

    private final int k;

    /**
     * Returns the configured capacity.
     *
     * @return the maximum number of top keys to track
     */
    public int getK() {
        return k;
    }

    /** The priority queue ordered by byte length. */
    private final PriorityQueue<BigKey> queue;

    /**
     * Returns a snapshot copy of the priority queue holding the keys.
     *
     * @return a copy of the priority queue holding tracked keys
     */
    public synchronized PriorityQueue<BigKey> getQueue() {
        return new PriorityQueue<>(queue);
    }

    /**
     * Returns the number of keys currently held.
     *
     * @return the number of tracked keys
     */
    public synchronized int size() {
        return queue.size();
    }

    /**
     * Counts tracked keys whose byte length meets or exceeds the threshold.
     *
     * @param checkLength the minimum length threshold
     * @return the number of keys with length {@code >= checkLength}
     */
    public synchronized int sizeIfBiggerThan(int checkLength) {
        int count = 0;
        for (BigKey one : queue) {
            if (one.length >= checkLength) {
                count++;
            }
        }
        return count;
    }

    /**
     * Creates a new top-k tracker with the given capacity.
     *
     * @param k the number of top keys to track
     */
    public BigKeyTopK(int k) {
        if (k <= 0) {
            throw new IllegalArgumentException("k must be positive, got: " + k);
        }
        this.k = k;
        this.queue = new PriorityQueue<>(k, Comparator.comparingInt(a -> a.length));
    }

    /**
     * Adds or updates a key and its byte length in the tracker.
     *
     * @param key    the key to add
     * @param length the byte length of the key
     */
    public synchronized void add(String key, int length) {
        BigKey added = new BigKey(key, length);
        boolean isRemoved = queue.removeIf(one -> one.equals(added));
        if (isRemoved) {
            queue.add(added);
            return;
        }

        if (queue.size() == k) {
            BigKey peek = queue.peek();
            if (peek != null && peek.length < length) {
                queue.poll();
                queue.add(added);
            }
        } else {
            queue.add(added);
        }
    }

    /**
     * Removes a key from tracking if present.
     *
     * @param key the key to remove from tracking
     */
    public synchronized void remove(String key) {
        queue.removeIf(one -> one.key().equals(key));
    }

    /**
     * Returns a snapshot of tracked keys sorted by length descending.
     *
     * @return a snapshot of tracked keys sorted by length descending
     */
    public synchronized List<BigKey> snapshotDescending() {
        return queue.stream()
                .sorted(Comparator.comparingInt(BigKey::length).reversed())
                .toList();
    }
}
