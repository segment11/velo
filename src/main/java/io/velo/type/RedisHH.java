package io.velo.type;

import io.velo.CompressedValue;
import io.velo.Dict;
import io.velo.DictMissingException;
import io.velo.persist.Wal;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;

import java.nio.ByteBuffer;
import java.util.HashMap;

/**
 * Hash map with Zstd compression support.
 */
public class RedisHH {
    /** Prefix for members that should not be stored together. */
    public static final byte[] PREFER_MEMBER_NOT_TOGETHER_KEY_PREFIX = "h_not_hh_".getBytes();

    /** Header length: size short + dict seq int + body length int + crc int */
    @VisibleForTesting
    static final int HEADER_LENGTH = 2 + 4 + 4 + 4;

    private final HashMap<String, byte[]> map = new HashMap<>();

    private final HashMap<String, Long> mapExpireAt = new HashMap<>();

    /** @return internal map of key-value pairs */
    public HashMap<String, byte[]> getMap() {
        return map;
    }

    /** @return number of key-value pairs */
    public int size() {
        return map.size();
    }

    /** @return true if empty */
    public boolean isEmpty() {
        return map.isEmpty();
    }

    /**
     * @param key   the key
     * @param value the value
     */
    public void put(String key, byte[] value) {
        put(key, value, null);
    }

    /**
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
     * @param key the key to remove
     * @return true if removed
     */
    public boolean remove(String key) {
        mapExpireAt.remove(key);
        return map.remove(key) != null;
    }

    /**
     * @param map the map to add
     */
    public void putAll(HashMap<String, byte[]> map) {
        this.map.putAll(map);
    }

    /**
     * @param key the key to retrieve
     * @return value or null if not found
     */
    public byte[] get(String key) {
        return map.get(key);
    }

    /**
     * @param key the key to retrieve expiration for
     * @return expiration time in milliseconds or 0 if not found
     */
    public long getExpireAt(String key) {
        var l = mapExpireAt.get(key);
        return l == null ? 0 : l;
    }

    /**
     * @param key      the key
     * @param expireAt expiration time in milliseconds
     */
    public void putExpireAt(String key, long expireAt) {
        mapExpireAt.put(key, expireAt);
    }

    /**
     * @return encoded byte array without compression
     */
    public byte[] encodeButDoNotCompress() {
        return encode(null);
    }

    /**
     * @return encoded and compressed byte array
     */
    public byte[] encode() {
        return encode(Dict.SELF_ZSTD_DICT);
    }

    /**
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
     * @param dict               compression dictionary
     * @param bodyBytesLength    body length
     * @param rawBytesWithHeader raw bytes with header
     * @param size               map size
     * @param crc                CRC value
     * @return compressed bytes if within ratio, otherwise null
     */
    static byte[] compressIfBytesLengthIsLong(Dict dict, int bodyBytesLength,
                                              byte[] rawBytesWithHeader, short size, int crc) {
        return TypeValueCodec.compressIfBytesLengthIsLong(dict, bodyBytesLength, rawBytesWithHeader, size, crc);
    }

    /**
     * @param data the byte array to decode
     * @return decoded RedisHH
     */
    public static RedisHH decode(byte[] data) {
        return decode(data, true);
    }

    /**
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
         * @param field      the field name
         * @param valueBytes the value bytes
         * @param expireAt   expiration time in milliseconds
         * @return true to break iteration
         */
        boolean onField(String field, byte[] valueBytes, long expireAt);
    }

    /**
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

    /**
     * @param dictSeq         dictionary sequence
     * @param bodyBytesLength body length
     * @param data            compressed data
     * @return decompressed ByteBuffer
     * @throws DictMissingException if dictionary not found
     */
    static ByteBuffer decompressIfUseDict(int dictSeq, int bodyBytesLength, byte[] data) {
        return TypeValueCodec.decompressIfUseDict(dictSeq, bodyBytesLength, data);
    }
}
