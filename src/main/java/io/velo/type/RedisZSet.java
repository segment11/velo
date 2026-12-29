package io.velo.type;

import java.nio.ByteBuffer;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.TreeMap;
import java.util.TreeSet;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.VisibleForTesting;

import io.velo.Dict;
import io.velo.persist.Wal;

/**
 * Sorted set with Zstd compression support.
 */
public class RedisZSet {
    /** Creates a new empty RedisZSet. */
    public RedisZSet() {
    }

    /**
     * Maximum number of members a sorted set can hold (4096).
     * <p>
     * A sorted set beyond this size is rejected with {@code ERR zset size too long}. Runtime
     * configurable with {@code type_zset_max_size}.
     * <p>
     * See doc/design/03_type_system_design.md (Type Limits).
     */
    public static volatile short ZSET_MAX_SIZE = 4096;

    /**
     * Maximum length of a sorted set member (255).
     * <p>
     * A longer member is rejected with {@code ERR zset member length too long}. Runtime
     * configurable with {@code type_zset_member_max_length}.
     * <p>
     * See doc/design/03_type_system_design.md (Type Limits).
     */
    public static volatile short ZSET_MEMBER_MAX_LENGTH = 255;

    /** Header length: size short + dict seq int + body length int + crc int */
    @VisibleForTesting
    static final int HEADER_LENGTH = 2 + 4 + 4 + 4;

    /** Maximum member value for range queries. */
    public static final String MEMBER_MAX = "+";

    /** Minimum member value for range queries. */
    public static final String MEMBER_MIN = "-";

    /**
     * Score-value pair for sorted set.
     */
    public static class ScoreValue implements Comparable<ScoreValue> {
        private double score;
        private final String member;

        /**
         * Creates a new score-value pair.
         *
         * @param score  the score
         * @param member the member
         */
        public ScoreValue(double score, @NotNull String member) {
            this.score = score;
            this.member = member;
        }

        private int initRank = 0;

        /**
         * Returns the initial rank.
         *
         * @return initial rank
         */
        public int getInitRank() {
            return initRank;
        }

        /**
         * Sets the initial rank.
         *
         * @param initRank the initial rank to set
         */
        public void setInitRank(int initRank) {
            this.initRank = initRank;
        }

        /** Whether already weighted. */
        public boolean isAlreadyWeighted = false;

        /**
         * Returns the score.
         *
         * @return the score
         */
        public double score() {
            return score;
        }

        /**
         * Sets the score.
         *
         * @param score the score to set
         */
        public void score(double score) {
            this.score = score;
        }

        /**
         * Returns the member.
         *
         * @return the member
         */
        public String member() {
            return member;
        }

        /**
         * Compares this score-value pair by score, then lexicographically by member.
         *
         * @param o the other ScoreValue to compare
         * @return comparison result
         */
        @Override
        public int compareTo(@NotNull RedisZSet.ScoreValue o) {
            if (score == o.score) {
                return member.compareTo(o.member);
            }
            return Double.compare(score, o.score);
        }

        @Override
        public String toString() {
            return "ScoreValue{" +
                    "score=" + score +
                    ", member='" + member + '\'' +
                    '}';
        }

        /**
         * Returns the encoded byte length of this score-value pair.
         *
         * @return length in bytes (8 for score + key bytes length)
         */
        public int length() {
            return 8 + Wal.keyBytes(member).length;
        }
    }

    private final TreeSet<ScoreValue> set = new TreeSet<>();

    private final TreeMap<String, ScoreValue> memberMap = new TreeMap<>();

    /**
     * Returns the internal sorted set of score-value pairs.
     *
     * @return internal sorted set of score-value pairs
     */
    public TreeSet<ScoreValue> getSet() {
        return set;
    }

    /**
     * Returns the internal map of members to score-value pairs.
     *
     * @return internal map of members to score-value pairs
     */
    public TreeMap<String, ScoreValue> getMemberMap() {
        return memberMap;
    }

    /**
     * Returns all score-value pairs whose score falls within the specified range.
     *
     * @param min          minimum score
     * @param minInclusive whether minimum is inclusive
     * @param max          maximum score
     * @param maxInclusive whether maximum is inclusive
     * @return navigable set of score-value pairs in range
     */
    public NavigableSet<ScoreValue> between(double min, boolean minInclusive,
                                            double max, boolean maxInclusive) {
        var copySet = new TreeSet<ScoreValue>();
        // the inclusive tail from the empty-member sentinel holds every candidate with
        // score >= min (any real member sorts after ""), so the bounds can be applied with
        // exact comparisons — no epsilon widening, immune to double ulp absorption
        for (var sv : set.tailSet(new ScoreValue(min, ""))) {
            double score = sv.score();
            if (Double.isNaN(score)) {
                // a corrupt NaN sorts last; it belongs to no range
                continue;
            }
            if (score > max) {
                break;
            }
            if (score == min && !minInclusive) {
                continue;
            }
            if (score == max && !maxInclusive) {
                continue;
            }
            copySet.add(sv);
        }
        return copySet;
    }

    /**
     * Returns all entries whose member falls within the specified lexicographical range.
     *
     * @param min          minimum member
     * @param minInclusive whether minimum is inclusive
     * @param max          maximum member
     * @param maxInclusive whether maximum is inclusive
     * @return navigable map of score-value pairs in range
     */
    public NavigableMap<String, ScoreValue> betweenByMember(String min, boolean minInclusive,
                                                           String max, boolean maxInclusive) {
        if (memberMap.isEmpty()) {
            return memberMap;
        }

        if (MEMBER_MIN.equals(min)) {
            min = "";
            minInclusive = true;
        }
        if (MEMBER_MAX.equals(max)) {
            max = memberMap.lastKey();
            maxInclusive = true;
        }
        var subMap = memberMap.subMap(min, minInclusive, max, maxInclusive);
        return new TreeMap<>(subMap);
    }

    /**
     * Returns the number of score-value pairs.
     *
     * @return number of score-value pairs
     */
    public int size() {
        return memberMap.size();
    }

    /**
     * Checks whether this sorted set is empty.
     *
     * @return true if empty
     */
    public boolean isEmpty() {
        return memberMap.isEmpty();
    }

    /**
     * Checks whether the given member exists in this sorted set.
     *
     * @param member the member to check
     * @return true if contained
     */
    public boolean contains(String member) {
        return memberMap.containsKey(member);
    }

    /**
     * Removes the given member from this sorted set.
     *
     * @param member the member to remove
     * @return true if removed
     */
    public boolean remove(String member) {
        var sv = memberMap.get(member);
        if (sv == null) {
            return false;
        }
        memberMap.remove(member);
        return set.remove(sv);
    }

    /** Clears all score-value pairs. */
    public void clear() {
        set.clear();
        memberMap.clear();
    }

    /**
     * Removes and returns the score-value pair with the lowest score.
     *
     * @return score-value pair with lowest score or null if empty
     */
    public ScoreValue pollFirst() {
        var sv = set.pollFirst();
        if (sv == null) {
            return null;
        }
        memberMap.remove(sv.member);
        return sv;
    }

    /**
     * Removes and returns the score-value pair with the highest score.
     *
     * @return score-value pair with highest score or null if empty
     */
    public ScoreValue pollLast() {
        var sv = set.pollLast();
        if (sv == null) {
            return null;
        }
        memberMap.remove(sv.member);
        return sv;
    }

    /**
     * Adds or updates a member with the given score.
     *
     * @param score  the score
     * @param member the member
     * @return true if added
     */
    public boolean add(double score, String member) {
        return add(score, member, true, false);
    }

    /**
     * Adds a member with the given score and options.
     *
     * @param score             the score
     * @param member            the member
     * @param overwrite         whether to overwrite existing
     * @param isAlreadyWeighted whether score is already weighted
     * @return true if added
     */
    public boolean add(double score, String member, boolean overwrite, boolean isAlreadyWeighted) {
        var svExist = memberMap.get(member);
        if (svExist != null) {
            if (!overwrite) {
                return false;
            }
            memberMap.remove(member);
            set.remove(svExist);
        }

        var sv = new ScoreValue(score, member);
        sv.isAlreadyWeighted = isAlreadyWeighted;
        set.add(sv);
        memberMap.put(member, sv);
        return true;
    }

    /**
     * Returns the score-value pair for the given member.
     *
     * @param member the member to retrieve
     * @return score-value pair or null if not found
     */
    public ScoreValue get(String member) {
        return memberMap.get(member);
    }

    /**
     * Encodes this sorted set without compression.
     *
     * @return encoded byte array without compression
     */
    public byte[] encodeButDoNotCompress() {
        return encode(null);
    }

    /**
     * Encodes and compresses this sorted set using the default Zstd dictionary.
     *
     * @return encoded and compressed byte array
     */
    public byte[] encode() {
        return encode(Dict.SELF_ZSTD_DICT);
    }

    /**
     * Encodes this sorted set, optionally compressing with the given dictionary.
     *
     * @param dict compression dictionary or null
     * @return encoded byte array, possibly compressed
     */
    public byte[] encode(Dict dict) {
        int size = set.size();
        if (size > Short.MAX_VALUE) {
            throw new IllegalStateException("ZSet size " + size + " exceeds Short.MAX_VALUE");
        }

        // Encode member bytes once to avoid double UTF-8 conversion
        var encodedMembers = new byte[size][];
        int bodyBytesLength = 0;
        int idx = 0;
        for (var e : set) {
            var memberBytes = Wal.keyBytes(e.member());
            if (memberBytes.length > Short.MAX_VALUE) {
                throw new IllegalStateException("ZSet member length " + memberBytes.length + " exceeds Short.MAX_VALUE");
            }
            encodedMembers[idx++] = memberBytes;
            bodyBytesLength += 2 + 8 + memberBytes.length;
        }

        var buffer = TypeValueCodec.allocateWithHeader((short) size, bodyBytesLength);
        idx = 0;
        for (var e : set) {
            var memberBytes = encodedMembers[idx++];
            buffer.putShort((short) memberBytes.length);
            buffer.putDouble(e.score());
            buffer.put(memberBytes);
        }

        return TypeValueCodec.finishEncode(buffer, (short) size, bodyBytesLength, dict);
    }

    /**
     * Reads the member count from the encoded header without decoding the body.
     *
     * @param data the encoded byte array
     * @return size without decoding entire array
     */
    public static int getSizeWithoutDecode(byte[] data) {
        var buffer = ByteBuffer.wrap(data);
        return buffer.getShort();
    }

    /**
     * Decodes a RedisZSet from a byte array with CRC32 verification enabled.
     *
     * @param data the byte array to decode
     * @return decoded RedisZSet
     */
    public static RedisZSet decode(byte[] data) {
        return decode(data, true);
    }

    /**
     * Decodes a RedisZSet from a byte array.
     *
     * @param data         the byte array to decode
     * @param doCheckCrc32 whether to check CRC32
     * @return decoded RedisZSet
     */
    public static RedisZSet decode(byte[] data, boolean doCheckCrc32) {
        var decoded = TypeValueCodec.decodeHeaderAndBody(data, doCheckCrc32);
        int size = decoded.size();
        var buffer = decoded.buffer();

        var r = new RedisZSet();
        int rank = 0;
        for (int i = 0; i < size; i++) {
            int len = buffer.getShort();
            if (len <= 0) {
                throw new IllegalStateException(
                        "Invalid zset member length: " + len + ", expected > 0");
            }
            if (len + 8 > buffer.remaining()) {
                throw new IllegalStateException(
                        "Invalid zset member length: " + len + ", exceeds remaining buffer");
            }
            double score = buffer.getDouble();
            var bytes = new byte[len];
            buffer.get(bytes);
            var member = Wal.keyString(bytes);
            var sv = new ScoreValue(score, member);

            sv.setInitRank(rank);
            rank++;

            r.set.add(sv);
            r.memberMap.put(member, sv);
        }
        return r;
    }

    /**
     * Callback for iterating over encoded members.
     */
    public interface IterateCallback {
        /**
         * Handles a single member entry during iteration.
         *
         * @param memberBytes the member bytes
         * @param score       the score
         * @param rank        the rank
         * @return true to break iteration
         */
        boolean on(byte[] memberBytes, double score, int rank);
    }

    /**
     * Iterates over encoded sorted set members without materializing a RedisZSet instance.
     *
     * @param data         the byte array to iterate
     * @param doCheckCrc32 whether to check CRC32
     * @param callback     callback for each member
     */
    public static void iterate(byte[] data, boolean doCheckCrc32, IterateCallback callback) {
        var decoded = TypeValueCodec.decodeHeaderAndBody(data, doCheckCrc32);
        int size = decoded.size();
        var buffer = decoded.buffer();

        for (int i = 0; i < size; i++) {
            int len = buffer.getShort();
            if (len <= 0) {
                throw new IllegalStateException(
                        "Invalid zset member length: " + len + ", expected > 0");
            }
            if (len + 8 > buffer.remaining()) {
                throw new IllegalStateException(
                        "Invalid zset member length: " + len + ", exceeds remaining buffer");
            }
            double score = buffer.getDouble();
            var bytes = new byte[len];
            buffer.get(bytes);

            var isBreak = callback.on(bytes, score, i);
            if (isBreak) {
                break;
            }
        }
    }
}
