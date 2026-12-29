package io.velo.type;

import java.util.HashMap;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;

import io.velo.CompressedValue;
import io.velo.Dict;
import io.velo.persist.Wal;

/**
 * Hash map with Zstd compression support.
 */
public class RedisHH {
    /** Creates a new empty RedisHH hash map. */
    public RedisHH() {
    }

    /** Prefix for members that should not be stored together. */
    public static final byte[] PREFER_MEMBER_NOT_TOGETHER_KEY_PREFIX = "h_not_hh_".getBytes();

    /** Header length: size short + dict seq int + body length int + crc int */
    @VisibleForTesting
    static final int HEADER_LENGTH = 2 + 4 + 4 + 4;

    private final HashMap<String, byte[]> map = new HashMap<>();

    private final HashMap<String, Long> mapExpireAt = new HashMap<>();

    /**
     * Returns the internal map of field-value pairs.
     *
     * @return internal map of key-value pairs
     */
    public HashMap<String, byte[]> getMap() {
        return map;
    }

    /**
     * Returns the number of field-value pairs.
     *
     * @return number of key-value pairs
     */
    public int size() {
        return map.size();
    }

    /**
     * Checks whether this hash map is empty.
     *
     * @return true if empty
     */
    public boolean isEmpty() {
        return map.isEmpty();
    }

    /**
     * Stores a field-value pair without setting an expiration time.
     *
     * @param key   the key
     * @param value the value
     */
    public void put(String key, byte[] value) {
        put(key, value, null);
    }

    /**
     * Stores a field-value pair with an optional expiration timestamp.
     *
     * @param key      the key
     * @param value    the value
     * @param expireAt expiration time in milliseconds or null
     */
    public void put(@NotNull String key, byte[] value, @Nullable Long expireAt) {
        var keyBytes = Wal.keyBytes(key);
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            throw new IllegalArgumentException(
                    "Key length too long, key length=" + keyBytes.length);
        }
        if (value.length > CompressedValue.VALUE_MAX_LENGTH) {
            throw new IllegalArgumentException(
                    "Value length too long, value length=" + value.length);
        }
        map.put(key, value);

        if (expireAt != null) {
            mapExpireAt.put(key, expireAt);
        }
    }

    /**
     * Removes a field and its expiration time.
     *
     * @param key the key to remove
     * @return true if removed
     */
    public boolean remove(String key) {
        mapExpireAt.remove(key);
        return map.remove(key) != null;
    }

    /**
     * Copies all entries from the given map into this hash map.
     *
     * @param map the map to add
     */
    public void putAll(HashMap<String, byte[]> map) {
        this.map.putAll(map);
    }

    /**
     * Returns the value associated with the given key.
     *
     * @param key the key to retrieve
     * @return value or null if not found
     */
    public byte[] get(String key) {
        return map.get(key);
    }

    /**
     * Returns the expiration timestamp for the given key.
     *
     * @param key the key to retrieve expiration for
     * @return expiration time in milliseconds or 0 if not found
     */
    public long getExpireAt(String key) {
        var l = mapExpireAt.get(key);
        return l == null ? 0 : l;
    }

    /**
     * Sets the expiration timestamp for the given key.
     *
     * @param key      the key
     * @param expireAt expiration time in milliseconds
     */
    public void putExpireAt(String key, long expireAt) {
        mapExpireAt.put(key, expireAt);
    }

    /**
     * Encodes this hash map without compression.
     *
     * @return encoded byte array without compression
     */
    public byte[] encodeButDoNotCompress() {
        return encode(null);
    }

    /**
     * Encodes and compresses this hash map using the default Zstd dictionary.
     *
     * @return encoded and compressed byte array
     */
    public byte[] encode() {
        return encode(Dict.SELF_ZSTD_DICT);
    }

    /**
     * Encodes this hash map, optionally compressing with the given dictionary.
     *
     * @param dict compression dictionary or null
     * @return encoded byte array, possibly compressed
     */
    public byte[] encode(Dict dict) {
        int size = map.size();
        if (size > Short.MAX_VALUE) {
            throw new IllegalStateException("Hash size " + size + " exceeds Short.MAX_VALUE");
        }

        // Encode keys once to avoid double UTF-8 conversion across size calculation and serialization
        var encodedKeys = new byte[size][];
        int bodyBytesLength = 0;
        int idx = 0;
        for (var entry : map.entrySet()) {
            var keyBytes = Wal.keyBytes(entry.getKey());
            if (keyBytes.length > Short.MAX_VALUE) {
                throw new IllegalStateException("Hash field length " + keyBytes.length + " exceeds Short.MAX_VALUE");
            }
            encodedKeys[idx++] = keyBytes;
            bodyBytesLength += 8 + 2 + keyBytes.length + 4 + entry.getValue().length;
        }

        var buffer = TypeValueCodec.allocateWithHeader((short) size, bodyBytesLength);
        idx = 0;
        for (var entry : map.entrySet()) {
            var key = entry.getKey();
            var value = entry.getValue();
            var expireAt = mapExpireAt.get(key);
            buffer.putLong(expireAt == null ? CompressedValue.NO_EXPIRE : expireAt);
            var keyBytes = encodedKeys[idx++];
            buffer.putShort((short) keyBytes.length);
            buffer.put(keyBytes);
            buffer.putInt(value.length);
            buffer.put(value);
        }

        return TypeValueCodec.finishEncode(buffer, (short) size, bodyBytesLength, dict);
    }

    /** Preferred compression ratio. */
    @TestOnly
    static volatile double PREFER_COMPRESS_RATIO = 0.9;

    /**
     * Decodes a RedisHH from a byte array with CRC32 verification enabled.
     *
     * @param data the byte array to decode
     * @return decoded RedisHH
     */
    public static RedisHH decode(byte[] data) {
        return decode(data, true);
    }

    /**
     * Decodes a RedisHH from a byte array.
     *
     * @param data         the byte array to decode
     * @param doCheckCrc32 whether to check CRC32
     * @return decoded RedisHH
     */
    public static RedisHH decode(byte[] data, boolean doCheckCrc32) {
        var r = new RedisHH();
        iterate(data, doCheckCrc32, (field, valueBytes, expireAt) -> {
            r.map.put(field, valueBytes);
            if (expireAt != CompressedValue.NO_EXPIRE) {
                r.mapExpireAt.put(field, expireAt);
            }
            return false;
        });
        return r;
    }

    /**
     * Callback for iterating over fields and values.
     */
    public interface IterateCallback {
        /**
         * Handles a single field-value entry during iteration.
         *
         * @param field      the field name
         * @param valueBytes the value bytes
         * @param expireAt   expiration time in milliseconds
         * @return true to break iteration
         */
        boolean onField(String field, byte[] valueBytes, long expireAt);
    }

    /**
     * Iterates over the in-memory field-value entries.
     *
     * @param callback callback for each field-value pair
     */
    public void iterate(IterateCallback callback) {
        for (var entry : map.entrySet()) {
            var field = entry.getKey();
            var valueBytes = entry.getValue();
            var expireAt = mapExpireAt.get(field);
            if (callback.onField(field, valueBytes,
                    expireAt == null ? CompressedValue.NO_EXPIRE : expireAt)) {
                break;
            }
        }
    }

    /**
     * Iterates over encoded field-value entries without materializing a RedisHH instance.
     *
     * @param data         the encoded byte array
     * @param doCheckCrc32 whether to check CRC32
     * @param callback     callback for each field-value pair
     */
    public static void iterate(byte[] data, boolean doCheckCrc32, IterateCallback callback) {
        var decoded = TypeValueCodec.decodeHeaderAndBody(data, doCheckCrc32);
        var size = decoded.size();
        var buffer = decoded.buffer();

        final long currentTimeMillis = System.currentTimeMillis();
        for (int i = 0; i < size; i++) {
            var expireAt = buffer.getLong();

            int keyLength = buffer.getShort();
            if (keyLength > CompressedValue.KEY_MAX_LENGTH || keyLength < 0 || keyLength > buffer.remaining()) {
                throw new IllegalStateException("Key length error, key length=" + keyLength);
            }

            if (expireAt != CompressedValue.NO_EXPIRE && expireAt < currentTimeMillis) {
                buffer.position(buffer.position() + keyLength);
                var valueLength = buffer.getInt();
                if (valueLength > CompressedValue.VALUE_MAX_LENGTH || valueLength < 0 || valueLength > buffer.remaining()) {
                    throw new IllegalStateException("Value length error, value length=" + valueLength);
                }
                buffer.position(buffer.position() + valueLength);
                continue;
            }

            var keyBytes = new byte[keyLength];
            buffer.get(keyBytes);
            var valueLength = buffer.getInt();
            if (valueLength > CompressedValue.VALUE_MAX_LENGTH || valueLength < 0 || valueLength > buffer.remaining()) {
                throw new IllegalStateException("Value length error, value length=" + valueLength);
            }

            var valueBytes = new byte[valueLength];
            buffer.get(valueBytes);
            if (callback.onField(Wal.keyString(keyBytes), valueBytes, expireAt)) {
                break;
            }
        }
    }
}
