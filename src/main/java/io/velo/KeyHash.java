package io.velo;

import net.jpountz.xxhash.XXHash32;
import net.jpountz.xxhash.XXHash64;
import net.jpountz.xxhash.XXHashFactory;

/**
 * Provides utility methods for hashing keys using XXHash algorithms.
 * This class includes methods for generating 64-bit and 32-bit hashes, as well as methods for calculating split indices and bucket indices.
 * <p>
 * The hash seed is a fixed configuration parameter ({@code keyHashSeed}, unsigned hex string,
 * see {@link #initSeed(String)}): it must stay identical across restarts because bucketIndex
 * derives from the hash, and identical across all nodes of a replication group because
 * replication payloads carry the master's keyHash while slaves recompute hashes locally for
 * client lookups. When not configured the legacy default seed is used.
 */
public class KeyHash {
    /**
     * Private constructor to prevent instantiation.
     */
    private KeyHash() {
    }

    /**
     * XXHash64 instance for hashing.
     */
    private static final XXHash64 xxHash64Java = XXHashFactory.fastestJavaInstance().hash64();

    /**
     * XXHash32 instance for hashing.
     */
    private static final XXHash32 xxHash32Java = XXHashFactory.fastestJavaInstance().hash32();

    /**
     * Seed value for 64-bit hashing.
     * Defaults to the legacy constant; override with the {@code keyHashSeed} config item.
     */
    private static volatile long seed = 0x9747b28cL;

    /**
     * Seed value for 32-bit hashing (the low 32 bits of the 64-bit seed).
     */
    private static volatile int seed32 = 0x9747b28c;

    /**
     * Installs the hash seed from an unsigned hex string (with or without a {@code 0x} prefix).
     * Call once at startup before any key hash is computed. The seed must be fixed for the
     * lifetime of the data directory and shared by all nodes of a replication group.
     *
     * @param seedHex unsigned hex seed, up to 16 hex digits
     */
    public static void initSeed(String seedHex) {
        initSeed(parseSeed(seedHex));
    }

    /**
     * Installs the hash seed pair; the 32-bit seed is the low 32 bits of the 64-bit seed.
     *
     * @param seed the 64-bit seed
     */
    public static void initSeed(long seed) {
        KeyHash.seed = seed;
        KeyHash.seed32 = (int) seed;
    }

    /**
     * Parses an unsigned hex seed string (with or without a {@code 0x} prefix).
     *
     * @param seedHex the hex seed string
     * @return the 64-bit seed
     * @throws NumberFormatException if the string is not a valid unsigned hex long
     */
    public static long parseSeed(String seedHex) {
        var s = seedHex.trim();
        if (s.startsWith("0x") || s.startsWith("0X")) {
            s = s.substring(2);
        }
        return Long.parseUnsignedLong(s, 16);
    }

    /**
     * Computes the 64-bit hash of a given key byte array.
     *
     * @param keyBytes the key byte array to hash
     * @return the 64-bit hash of the key
     */
    public static long hash(byte[] keyBytes) {
        return xxHash64Java.hash(keyBytes, 0, keyBytes.length, seed);
    }

    /**
     * Computes the 64-bit hash of a portion of a given key byte array.
     *
     * @param keyBytes the key byte array to hash
     * @param offset   the starting offset in the key byte array
     * @param length   the number of bytes to hash
     * @return the 64-bit hash of the specified portion of the key
     */
    public static long hashOffset(byte[] keyBytes, int offset, int length) {
        return xxHash64Java.hash(keyBytes, offset, length, seed);
    }

    /**
     * Computes the 32-bit hash of a given key byte array.
     *
     * @param keyBytes the key byte array to hash
     * @return the 32-bit hash of the key
     */
    public static int hash32(byte[] keyBytes) {
        return xxHash32Java.hash(keyBytes, 0, keyBytes.length, seed32);
    }

    /**
     * Computes the 32-bit hash of a portion of a given key byte array.
     *
     * @param keyBytes the key byte array to hash
     * @param offset   the starting offset in the key byte array
     * @param length   the number of bytes to hash
     * @return the 32-bit hash of the specified portion of the key
     */
    public static int hash32Offset(byte[] keyBytes, int offset, int length) {
        return xxHash32Java.hash(keyBytes, offset, length, seed32);
    }

    /**
     * Computes the split index for a given key hash.
     * This method helps to avoid data skew when splitting indices.
     *
     * @param keyHash     the key hash
     * @param splitNumber the number of splits
     * @param bucketIndex the bucket index
     * @return the split index
     */
    public static byte splitIndex(long keyHash, byte splitNumber, int bucketIndex) {
        if (splitNumber == 1) {
            return 0;
        }

        // for unit test
        if (keyHash >= 10 && keyHash < 10 + splitNumber) {
            return (byte) (keyHash - 10);
        }

        return (byte) Math.abs(((keyHash >> 32) % splitNumber));
    }

    /**
     * Computes the bucket index for a given key hash.
     * <p>
     * The hash is folded onto a bucket with the mask {@code keyHash & (bucketsPerSlot - 1)}.
     * {@code ConfBucket.checkIfValid()} guarantees {@code bucketsPerSlot} is a power of 2, so the
     * mask yields a value in {@code [0, bucketsPerSlot)} and no {@code Math.abs} is needed. Do not
     * drop that validation: a non-power-of-2 {@code bucketsPerSlot} (for example {@code 3 * 4096})
     * would make this mask return only a subset of the bucket indexes, leaving the rest unreachable.
     *
     * @param keyHash the key hash
     * @return the bucket index
     */
    public static int bucketIndex(long keyHash) {
        var bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot;
        return (int) (keyHash & (bucketsPerSlot - 1));
    }
}
