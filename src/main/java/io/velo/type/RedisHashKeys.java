package io.velo.type;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.TreeSet;

import org.jetbrains.annotations.VisibleForTesting;

import io.velo.CompressedValue;
import io.velo.Dict;
import io.velo.persist.Wal;

/**
 * Hash keys set with Zstd compression support.
 */
public class RedisHashKeys {
    /** Creates a new empty RedisHashKeys instance. */
    public RedisHashKeys() {
    }

    /**
     * Maximum number of fields a hash can hold (4096).
     * <p>
     * A hash beyond this size is rejected with {@code ERR hash size too long}; a set, which is
     * stored as hash keys, with {@code ERR set size too long}. Runtime configurable with
     * {@code type_hash_max_size}.
     * <p>
     * See doc/design/03_type_system_design.md (Type Limits).
     */
    public static volatile short HASH_MAX_SIZE = 4096;

    /**
     * Maximum length of a set member (255).
     * <p>
     * A longer member is rejected with {@code ERR set member length too long}. Runtime
     * configurable with {@code type_set_member_max_length}.
     * <p>
     * See doc/design/03_type_system_design.md (Type Limits).
     */
    public static volatile short SET_MEMBER_MAX_LENGTH = 255;

    /**
     * Header length: size short + dict seq int + body length int + crc int
     */
    @VisibleForTesting
    static final int HEADER_LENGTH = 2 + 4 + 4 + 4;

    private final TreeSet<String> set = new TreeSet<>();
    private final HashMap<String, Long> expireAtByField = new HashMap<>();

    /**
     * Returns the cached expiration timestamp for the given field.
     *
     * @param field the hash field name
     * @return the cached expire timestamp, or {@link CompressedValue#NO_EXPIRE} if not set
     */
    public long getCachedExpireAt(String field) {
        var expireAt = expireAtByField.get(field);
        return expireAt == null ? CompressedValue.NO_EXPIRE : expireAt;
    }

    /**
     * Caches or removes the expiration timestamp for the given field.
     *
     * @param field    the hash field name
     * @param expireAt the expire timestamp to cache, or {@link CompressedValue#NO_EXPIRE} to remove
     */
    public void putCachedExpireAt(String field, long expireAt) {
        if (expireAt == CompressedValue.NO_EXPIRE) {
            expireAtByField.remove(field);
        } else {
            expireAtByField.put(field, expireAt);
        }
    }

    /**
     * Clears the cached expiration timestamp for the given field.
     *
     * @param field the hash field name whose cached expire should be cleared
     */
    public void clearCachedExpireAt(String field) {
        expireAtByField.remove(field);
    }

    /**
     * Checks whether the given field is still live according to the cached expiration timestamp.
     *
     * @param field the hash field name
     * @param now   the current timestamp in milliseconds
     * @return true if the field has not expired
     */
    public boolean isLiveByCache(String field, long now) {
        var expireAt = expireAtByField.get(field);
        if (expireAt == null || expireAt == CompressedValue.NO_EXPIRE) {
            return true;
        }
        return expireAt >= now;
    }

    /**
     * Returns the list of live fields based on the current system time.
     *
     * @return the list of live fields based on the current system time
     */
    public ArrayList<String> liveFieldsByCache() {
        return liveFieldsByCache(System.currentTimeMillis());
    }

    /**
     * Returns the list of fields that have not expired at the given timestamp.
     *
     * @param now the current timestamp in milliseconds
     * @return the list of fields that have not expired
     */
    public ArrayList<String> liveFieldsByCache(long now) {
        var liveFields = new ArrayList<String>(set.size());
        for (var field : set) {
            if (isLiveByCache(field, now)) {
                liveFields.add(field);
            }
        }
        return liveFields;
    }

    /**
     * Generates the internal storage key for a hash's field-key set.
     *
     * @param key the base key of the hash
     * @return generated key for storing hash keys
     */
    public static String keysKey(String key) {
        return "h_k_{" + key + "}";
    }

    /**
     * Generates the internal storage key for a single hash field.
     *
     * @param key   the base key of the hash
     * @param field the field name
     * @return generated key for storing a hash field
     */
    public static String fieldKey(String key, String field) {
        return "h_f_" + "{" + key + "}." + field;
    }

    /**
     * Returns the internal sorted set of field names.
     *
     * @return internal sorted set of field names
     */
    public TreeSet<String> getSet() {
        return set;
    }

    /**
     * Returns the number of field names.
     *
     * @return number of field names
     */
    public int size() {
        return set.size();
    }

    /**
     * Checks whether this field set is empty.
     *
     * @return true if empty
     */
    public boolean isEmpty() {
        return set.isEmpty();
    }

    /**
     * Checks whether the given field name is present.
     *
     * @param field the field name to check
     * @return true if contained
     */
    public boolean contains(String field) {
        return set.contains(field);
    }

    /**
     * Removes the given field name and its cached expiration.
     *
     * @param field the field name to remove
     * @return true if removed
     */
    public boolean remove(String field) {
        expireAtByField.remove(field);
        return set.remove(field);
    }

    /**
     * Adds the given field name to this set.
     *
     * @param field the field name to add
     * @return true if added, false if already present
     */
    public boolean add(String field) {
        return set.add(field);
    }

    /**
     * Encodes this field set without compression.
     *
     * @return encoded byte array without compression
     */
    public byte[] encodeButDoNotCompress() {
        return encode(null);
    }

    /**
     * Encodes and compresses this field set using the default Zstd dictionary.
     *
     * @return encoded and compressed byte array
     */
    public byte[] encode() {
        return encode(Dict.SELF_ZSTD_DICT);
    }

    /**
     * Encodes this field set, optionally compressing with the given dictionary.
     *
     * @param dict compression dictionary or null
     * @return encoded byte array, possibly compressed
     */
    public byte[] encode(Dict dict) {
        int size = set.size();
        if (size > Short.MAX_VALUE) {
            throw new IllegalStateException("HashKeys size " + size + " exceeds Short.MAX_VALUE");
        }

        // Encode fields once to avoid double UTF-8 conversion
        var encodedFields = new byte[size][];
        int bodyBytesLength = 0;
        int idx = 0;
        for (var field : set) {
            var fieldBytes = Wal.keyBytes(field);
            if (fieldBytes.length > Short.MAX_VALUE) {
                throw new IllegalStateException("HashKeys field length " + fieldBytes.length + " exceeds Short.MAX_VALUE");
            }
            encodedFields[idx++] = fieldBytes;
            bodyBytesLength += 8 + 2 + fieldBytes.length; // expireAt + fieldLen + fieldBytes
        }

        var buffer = TypeValueCodec.allocateWithHeader((short) size, bodyBytesLength);
        idx = 0;
        for (var field : set) {
            var expireAt = expireAtByField.get(field);
            buffer.putLong(expireAt == null ? CompressedValue.NO_EXPIRE : expireAt);
            var fieldBytes = encodedFields[idx++];
            buffer.putShort((short) fieldBytes.length);
            buffer.put(fieldBytes);
        }

        return TypeValueCodec.finishEncode(buffer, (short) size, bodyBytesLength, dict);
    }

    /**
     * Reads the entry count from the encoded header without decoding the body.
     *
     * @param data the encoded byte array
     * @return size without decoding entire array
     */
    public static int getSizeWithoutDecode(byte[] data) {
        var buffer = ByteBuffer.wrap(data);
        return buffer.getShort();
    }

    /**
     * Decodes a RedisHashKeys instance from a byte array with CRC32 verification enabled.
     *
     * @param data the byte array to decode
     * @return decoded RedisHashKeys
     */
    public static RedisHashKeys decode(byte[] data) {
        return decode(data, true);
    }

    /**
     * Decodes a RedisHashKeys instance from a byte array.
     *
     * @param data         the byte array to decode
     * @param doCheckCrc32 whether to check CRC32
     * @return decoded RedisHashKeys
     */
    public static RedisHashKeys decode(byte[] data, boolean doCheckCrc32) {
        var decoded = TypeValueCodec.decodeHeaderAndBody(data, doCheckCrc32);
        var size = decoded.size();
        var buffer = decoded.buffer();

        var r = new RedisHashKeys();
        for (int i = 0; i < size; i++) {
            long expireAt = buffer.getLong();

            int len = buffer.getShort();
            if (len < 0) {
                throw new IllegalStateException("Length error, length=" + len);
            }
            if (len > buffer.remaining()) {
                throw new IllegalStateException(
                        "Length error, length=" + len + ", exceeds remaining buffer");
            }

            var bytes = new byte[len];
            buffer.get(bytes);
            String field = Wal.keyString(bytes);
            r.set.add(field);
            if (expireAt != CompressedValue.NO_EXPIRE) {
                r.expireAtByField.put(field, expireAt);
            }
        }

        return r;
    }

    /**
     * Callback for iterating over encoded entries.
     */
    public interface IterateCallback {
        /**
         * Handles a single encoded field entry during iteration.
         *
         * @param bytes    the element bytes
         * @param index    the element index
         * @param expireAt expiration time in milliseconds
         * @return true to break iteration
         */
        boolean on(byte[] bytes, int index, long expireAt);
    }

    /**
     * Iterates over encoded field entries without materializing a RedisHashKeys instance.
     *
     * @param data         the byte array to iterate
     * @param doCheckCrc32 whether to check CRC32
     * @param callback     callback for each element
     */
    public static void iterate(byte[] data, boolean doCheckCrc32, IterateCallback callback) {
        var decoded = TypeValueCodec.decodeHeaderAndBody(data, doCheckCrc32);
        var size = decoded.size();
        var buffer = decoded.buffer();

        for (int i = 0; i < size; i++) {
            var expireAt = buffer.getLong();

            int len = buffer.getShort();
            if (len < 0) {
                throw new IllegalStateException("Length error, length=" + len);
            }
            if (len > buffer.remaining()) {
                throw new IllegalStateException(
                        "Length error, length=" + len + ", exceeds remaining buffer");
            }

            var bytes = new byte[len];
            buffer.get(bytes);
            var isBreak = callback.on(bytes, i, expireAt);
            if (isBreak) {
                break;
            }
        }
    }
}
