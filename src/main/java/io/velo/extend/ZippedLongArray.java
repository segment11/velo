package io.velo.extend;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.NoSuchElementException;

/**
 * Compressed array of longs using delta encoding.
 * Each shard stores 64 numbers initially, expanding dynamically.
 */
public class ZippedLongArray {
    /** Each shard initially stores this many numbers. */
    private static final int SHARD_SIZE = 64;

    /** Number of shards added when expansion is needed. */
    private static final int SHARD_EXPAND_COUNT = 128;

    /**
     * Maximum supported absolute value ({@code 2^59 - 1}), so both raw values and
     * per-shard deltas ({@code |value - base| < 2^60}) always fit within 8 encoded bytes
     * (60 magnitude bits + 1 sign bit + 3 length bits encoding lengths 1..8 as 0..7).
     */
    public static final long MAX_ABS_VALUE = (1L << 59) - 1L;

    /** Current number of shards allocated. */
    int shardCount = SHARD_EXPAND_COUNT;

    /** Total number of long values stored. */
    private int size = 0;

    /** Current shard index for new additions. */
    int shardCursor = 0;

    /** Position within current shard for next number. */
    private short lastNumPos = 0;

    /** Two-dimensional array storing compressed long values. */
    private byte[][] shards;

    /**
     * @param count expected number of long values to store
     */
    public ZippedLongArray(int count) {
        if (count < 0) {
            throw new IllegalArgumentException("count must be non-negative: " + count);
        }
        shardCount = count / SHARD_SIZE + 1;
        shards = new byte[shardCount][];
    }

    /** Creates a ZippedLongArray with default initial capacity. */
    public ZippedLongArray() {
        shards = new byte[shardCount][];
    }

    private static int decodeLen(byte header) {
        return (Byte.toUnsignedInt(header) >>> 5) + 1;
    }

    /**
     * @param value the long value to add
     * @throws IllegalArgumentException if value exceeds maximum supported magnitude
     */
    public void add(long value) {
        if (value < -MAX_ABS_VALUE || value > MAX_ABS_VALUE) {
            throw new IllegalArgumentException(
                "Number out of supported range [-" + MAX_ABS_VALUE + ", " + MAX_ABS_VALUE + "]: " + value);
        }

        if (shards[shardCursor] == null) {
            shards[shardCursor] = new byte[SHARD_SIZE * 8];
        }

        var buf = ByteBuffer.wrap(shards[shardCursor]);
        buf.position(lastNumPos);

        byte[] zipped;
        if (size - shardCursor * SHARD_SIZE + 1 > SHARD_SIZE) {
            var zippedArray = new byte[buf.position()];
            System.arraycopy(buf.array(), 0, zippedArray, 0, zippedArray.length);
            shards[shardCursor++] = zippedArray;

            if (shardCursor >= shardCount) {
                expandShards();
            }

            buf = ByteBuffer.allocate(SHARD_SIZE * 8);
            shards[shardCursor] = buf.array();

            lastNumPos = 0;
            zipped = deflate(value);
        } else if (lastNumPos > 0) {
            zipped = deflate(value - get(shardCursor * SHARD_SIZE));
        } else {
            zipped = deflate(value);
        }

        buf.put(zipped);
        lastNumPos = (short) buf.position();

        size++;
    }

    /**
     * @param ix the index of the value to retrieve
     * @return the long value at the specified index
     * @throws IndexOutOfBoundsException if index is out of bounds
     */
    public long get(int ix) {
        if (ix < 0 || ix >= size) {
            throw new IndexOutOfBoundsException("index=" + ix + ", size=" + size);
        }
        int i = ix / SHARD_SIZE;
        ix %= SHARD_SIZE;

        var shard = shards[i];
        long offset = 0;
        if (ix > 0) {
            int len = decodeLen(shard[0]);
            offset = inflate(shard, 0, len);
        }

        int numPos = 0;
        while (ix > 0) {
            int len = decodeLen(shard[numPos]);

            numPos += len;
            ix -= 1;
        }

        int len = decodeLen(shard[numPos]);
        return offset + inflate(shard, numPos, len);
    }

    private void expandShards() {
        shardCount += SHARD_EXPAND_COUNT;
        var newShards = new byte[shardCount][];
        System.arraycopy(shards, 0, newShards, 0, shards.length);
        shards = newShards;
    }

    private static byte[] deflate(long num) {
        int negative = num < 0 ? 0x01 : 0x00;
        num = (num < 0) ? -num : num;

        var tp = new byte[8];
        int n = 0;
        do {
            tp[n++] = (byte) num;
        } while (((num & ~0x0fL) | (num >>>= 8)) != 0);

        tp[n - 1] = (byte) (tp[n - 1] | ((n - 1) << 5));
        tp[n - 1] = (byte) (tp[n - 1] | (negative << 4));

        var zipped = new byte[n];
        for (int i = n; i > 0; i--) {
            zipped[n - i] = tp[i - 1];
        }
        return zipped;
    }

    private static long inflate(byte[] shard, int numPos, int len) {
        long data = 0;

        for (int i = 0; i < len; i++) {
            data |= (long) (0xff & shard[numPos + i]) << ((len - i - 1) * 8);
        }

        long negative = data & (0x10L << ((len - 1) * 8));
        data &= ~(0xf0L << ((len - 1) * 8));
        return negative != 0 ? -data : data;
    }

    /**
     * @return total bytes used including array references
     */
    public long getTotalBytesUsed() {
        long bytes = Arrays.stream(shards).mapToLong(t -> t == null ? 0 : t.length).sum();
        return shards.length * 16L + bytes;
    }

    /** @return total number of long values stored */
    public int size() {
        return size;
    }

    /**
     * @param startIndex the starting index of the subset
     * @param count      the number of elements in the subset
     * @return iterator for traversing the subset
     */
    public ZippedIterator getIterator(int startIndex, int count) {
        return new ZippedIterator(startIndex, count);
    }

    /** Iterator for traversing a subset of numbers in the ZippedLongArray. */
    public class ZippedIterator {
        private int numPos;
        private int shardIndex;
        private long curOffset;
        private int count;

        /**
         * @param ix    the starting index of the subset
         * @param count the number of elements in the subset
         * @throws IndexOutOfBoundsException if subset is out of bounds
         */
        private ZippedIterator(int ix, int count) {
            if (ix < 0 || count < 0 || (long) ix + count > size) {
                throw new IndexOutOfBoundsException(
                    "invalid range: ix=" + ix + ", count=" + count + ", size=" + size);
            }
            this.count = count;
            if (count == 0) {
                return;
            }

            shardIndex = ix / SHARD_SIZE;
            ix %= SHARD_SIZE;

            var shard = shards[shardIndex];
            curOffset = inflate(shard, 0, decodeLen(shard[0]));

            while (ix > 0) {
                int len = decodeLen(shard[numPos]);
                numPos += len;
                ix -= 1;
            }
        }

        /** @return the next long value in the subset */
        public long nextLong() {
            if (count <= 0) {
                throw new NoSuchElementException();
            }
            var shard = shards[shardIndex];
            int len = decodeLen(shard[numPos]);

            long data = numPos > 0 ? curOffset + inflate(shard, numPos, len)
                : inflate(shard, numPos, len);

            numPos += len;
            count--;

            if (count > 0 && numPos >= shard.length) {
                shardIndex++;
                numPos = 0;

                shard = shards[shardIndex];
                curOffset = inflate(shard, 0, decodeLen(shard[0]));
            }

            return data;
        }

        /** @return true if there are more elements */
        public boolean hasNext() {
            return count > 0;
        }
    }
}