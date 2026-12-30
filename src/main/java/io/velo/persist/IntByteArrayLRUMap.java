package io.velo.persist;

import java.util.Arrays;

/**
 * Single-threaded, primitive {@code int}-keyed LRU cache backed by flat arrays.
 * Avoids {@link Integer} boxing and per-entry node allocations on hot persist read paths.
 */
final class IntByteArrayLRUMap {
    private static final int EMPTY = -1;

    private final int maxSize;
    private final int tableMask;
    private final int[] buckets;
    private final int[] keys;
    private final byte[][] values;
    private final int[] nextInBucket;
    private final int[] prev;
    private final int[] next;

    private int head = EMPTY; // MRU
    private int tail = EMPTY; // LRU
    private int freeHead = EMPTY;
    private int usedSlots = 0;
    private int size = 0;

    IntByteArrayLRUMap(int maxSize) {
        if (maxSize <= 0) {
            throw new IllegalArgumentException("maxSize must be positive: " + maxSize);
        }
        this.maxSize = maxSize;
        int cap = 1;
        while (cap < (long) maxSize * 2 && cap < (1 << 30)) {
            cap <<= 1;
        }
        this.tableMask = cap - 1;
        this.buckets = new int[cap];
        Arrays.fill(buckets, EMPTY);
        this.keys = new int[maxSize];
        this.values = new byte[maxSize][];
        this.nextInBucket = new int[maxSize];
        this.prev = new int[maxSize];
        this.next = new int[maxSize];
    }

    private int bucketOf(int key) {
        int h = key * 0x9E3779B9;
        h ^= (h >>> 16);
        return h & tableMask;
    }

    private int findIndex(int bucket, int key) {
        int cur = buckets[bucket];
        while (cur != EMPTY) {
            if (keys[cur] == key) {
                return cur;
            }
            cur = nextInBucket[cur];
        }
        return EMPTY;
    }

    private void unlinkFromOrder(int idx) {
        int p = prev[idx];
        int n = next[idx];
        if (p != EMPTY) {
            next[p] = n;
        } else {
            head = n;
        }
        if (n != EMPTY) {
            prev[n] = p;
        } else {
            tail = p;
        }
    }

    private void linkAtHead(int idx) {
        prev[idx] = EMPTY;
        next[idx] = head;
        if (head != EMPTY) {
            prev[head] = idx;
        } else {
            tail = idx;
        }
        head = idx;
    }

    private void moveToHead(int idx) {
        if (idx == head) {
            return;
        }
        unlinkFromOrder(idx);
        linkAtHead(idx);
    }

    private void removeFromBucket(int idx, int key) {
        int b = bucketOf(key);
        int cur = buckets[b];
        int prevCur = EMPTY;
        while (cur != EMPTY) {
            if (cur == idx) {
                if (prevCur == EMPTY) {
                    buckets[b] = nextInBucket[cur];
                } else {
                    nextInBucket[prevCur] = nextInBucket[cur];
                }
                return;
            }
            prevCur = cur;
            cur = nextInBucket[cur];
        }
    }

    byte[] get(int key) {
        int idx = findIndex(bucketOf(key), key);
        if (idx == EMPTY) {
            return null;
        }
        moveToHead(idx);
        return values[idx];
    }

    boolean containsKey(int key) {
        return findIndex(bucketOf(key), key) != EMPTY;
    }

    void put(int key, byte[] value) {
        int b = bucketOf(key);
        int existing = findIndex(b, key);
        if (existing != EMPTY) {
            values[existing] = value;
            moveToHead(existing);
            return;
        }

        int idx;
        if (size < maxSize) {
            if (freeHead != EMPTY) {
                idx = freeHead;
                freeHead = nextInBucket[idx];
            } else {
                idx = usedSlots++;
            }
            size++;
            linkAtHead(idx);
        } else {
            idx = tail;
            removeFromBucket(idx, keys[idx]);
            moveToHead(idx);
        }

        keys[idx] = key;
        values[idx] = value;
        nextInBucket[idx] = buckets[b];
        buckets[b] = idx;
    }

    byte[] remove(int key) {
        int b = bucketOf(key);
        int cur = buckets[b];
        int prevCur = EMPTY;
        while (cur != EMPTY) {
            if (keys[cur] == key) {
                if (prevCur == EMPTY) {
                    buckets[b] = nextInBucket[cur];
                } else {
                    nextInBucket[prevCur] = nextInBucket[cur];
                }
                byte[] old = values[cur];
                values[cur] = null;
                unlinkFromOrder(cur);
                nextInBucket[cur] = freeHead;
                freeHead = cur;
                size--;
                return old;
            }
            prevCur = cur;
            cur = nextInBucket[cur];
        }
        return null;
    }

    void clear() {
        Arrays.fill(buckets, EMPTY);
        Arrays.fill(values, 0, usedSlots, null);
        head = EMPTY;
        tail = EMPTY;
        freeHead = EMPTY;
        usedSlots = 0;
        size = 0;
    }

    int size() {
        return size;
    }

    boolean isEmpty() {
        return size == 0;
    }

    long estimateBytes() {
        long bytes = 64L;
        bytes += (long) buckets.length * Integer.BYTES;
        bytes += (long) keys.length * Integer.BYTES;
        bytes += (long) nextInBucket.length * Integer.BYTES;
        bytes += (long) prev.length * Integer.BYTES;
        bytes += (long) next.length * Integer.BYTES;
        bytes += (long) values.length * 8L;
        for (int i = 0; i < usedSlots; i++) {
            byte[] v = values[i];
            if (v != null) {
                bytes += 16L + v.length;
            }
        }
        return bytes;
    }
}
