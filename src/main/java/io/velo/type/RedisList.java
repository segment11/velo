package io.velo.type;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.LinkedList;

import org.jetbrains.annotations.VisibleForTesting;

import io.velo.Dict;

/**
 * List with Zstd compression support.
 */
public class RedisList {
    /** Creates a new empty RedisList. */
    public RedisList() {
    }

    /**
     * Maximum number of elements a list can hold (Short.MAX_VALUE).
     * <p>
     * The element count is stored in a 16-bit header field, so 32767 is the hard ceiling of the
     * storage format. A list that would exceed it is rejected with {@code ERR list size too long}.
     * Runtime configurable with {@code type_list_max_size}.
     * <p>
     * See doc/design/03_type_system_design.md (Type Limits).
     */
    public static volatile short LIST_MAX_SIZE = Short.MAX_VALUE;

    /** Header length: size short + dict seq int + body length int + crc int */
    @VisibleForTesting
    static final int HEADER_LENGTH = 2 + 4 + 4 + 4;

    private final LinkedList<byte[]> list = new LinkedList<>();

    /**
     * Returns the internal list of byte arrays.
     *
     * @return internal list of byte arrays
     */
    public LinkedList<byte[]> getList() {
        return list;
    }

    /**
     * Returns the number of elements in this list.
     *
     * @return number of elements
     */
    public int size() {
        return list.size();
    }

    /**
     * Checks whether this list is empty.
     *
     * @return true if empty
     */
    public boolean isEmpty() {
        return list.isEmpty();
    }

    /**
     * Inserts an element at the beginning of this list.
     *
     * @param e the element to add at beginning
     */
    public void addFirst(byte[] e) {
        list.addFirst(e);
    }

    /**
     * Appends an element to the end of this list.
     *
     * @param e the element to add at end
     */
    public void addLast(byte[] e) {
        list.add(e);
    }

    /**
     * Inserts an element at the specified index.
     *
     * @param index the index at which to add
     * @param e     the element to add
     */
    public void addAt(int index, byte[] e) {
        list.add(index, e);
    }

    /**
     * Replaces the element at the specified index.
     *
     * @param index the index at which to set
     * @param e     the element to set
     */
    public void setAt(int index, byte[] e) {
        list.set(index, e);
    }

    /**
     * Returns the index of the first matching element.
     *
     * @param b the element to search for
     * @return index or -1 if not found
     */
    public int indexOf(byte[] b) {
        int i = 0;
        for (var e : list) {
            if (Arrays.equals(e, b)) {
                return i;
            }
            i++;
        }
        return -1;
    }

    /**
     * Returns the element at the specified index.
     *
     * @param index the index to retrieve
     * @return element at index
     */
    public byte[] get(int index) {
        return list.get(index);
    }

    /**
     * Removes and returns the first element.
     *
     * @return first element
     */
    public byte[] removeFirst() {
        return list.removeFirst();
    }

    /**
     * Removes and returns the last element.
     *
     * @return last element
     */
    public byte[] removeLast() {
        return list.removeLast();
    }

    /**
     * Encodes this list without compression.
     *
     * @return encoded byte array without compression
     */
    public byte[] encodeButDoNotCompress() {
        return encode(null);
    }

    /**
     * Encodes and compresses this list using the default Zstd dictionary.
     *
     * @return encoded and compressed byte array
     */
    public byte[] encode() {
        return encode(Dict.SELF_ZSTD_DICT);
    }

    /**
     * Encodes this list, optionally compressing with the given dictionary.
     *
     * @param dict compression dictionary or null
     * @return encoded byte array, possibly compressed
     */
    public byte[] encode(Dict dict) {
        int bodyBytesLength = 0;
        for (var e : list) {
            if (e.length > Short.MAX_VALUE) {
                throw new IllegalStateException("List element length " + e.length + " exceeds Short.MAX_VALUE");
            }
            bodyBytesLength += 2 + e.length;
        }

        int size = list.size();
        if (size > Short.MAX_VALUE) {
            throw new IllegalStateException("List size " + size + " exceeds Short.MAX_VALUE");
        }

        var buffer = TypeValueCodec.allocateWithHeader((short) size, bodyBytesLength);
        for (var e : list) {
            buffer.putShort((short) e.length);
            buffer.put(e);
        }

        return TypeValueCodec.finishEncode(buffer, (short) size, bodyBytesLength, dict);
    }

    /**
     * Reads the element count from the encoded header without decoding the body.
     *
     * @param data the encoded byte array
     * @return size without decoding entire array
     */
    public static int getSizeWithoutDecode(byte[] data) {
        var buffer = ByteBuffer.wrap(data);
        return buffer.getShort();
    }

    /**
     * Decodes a RedisList from a byte array with CRC32 verification enabled.
     *
     * @param data the byte array to decode
     * @return decoded RedisList
     */
    public static RedisList decode(byte[] data) {
        return decode(data, true);
    }

    /**
     * Decodes a RedisList from a byte array.
     *
     * @param data         the byte array to decode
     * @param doCheckCrc32 whether to check CRC32
     * @return decoded RedisList
     */
    public static RedisList decode(byte[] data, boolean doCheckCrc32) {
        var decoded = TypeValueCodec.decodeHeaderAndBody(data, doCheckCrc32);
        var size = decoded.size();
        var buffer = decoded.buffer();

        var r = new RedisList();
        for (int i = 0; i < size; i++) {
            int len = buffer.getShort();
            if (len <= 0) {
                throw new IllegalStateException(
                        "Invalid list entry length: " + len + ", expected > 0");
            }
            if (len > buffer.remaining()) {
                throw new IllegalStateException(
                        "Invalid list entry length: " + len + ", exceeds remaining buffer");
            }
            var bytes = new byte[len];
            buffer.get(bytes);
            r.list.add(bytes);
        }
        return r;
    }

    /**
     * Callback for iterating over encoded entries.
     */
    public interface IterateCallback {
        /**
         * Handles a single list element during iteration.
         *
         * @param bytes the element bytes
         * @param index the element index
         * @return true to break iteration
         */
        boolean on(byte[] bytes, int index);
    }

    /**
     * Iterates over encoded list elements without materializing a RedisList instance.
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
            int len = buffer.getShort();
            if (len <= 0) {
                throw new IllegalStateException(
                        "Invalid list entry length: " + len + ", expected > 0");
            }
            if (len > buffer.remaining()) {
                throw new IllegalStateException(
                        "Invalid list entry length: " + len + ", exceeds remaining buffer");
            }
            var bytes = new byte[len];
            buffer.get(bytes);
            var isBreak = callback.on(bytes, i);
            if (isBreak) {
                break;
            }
        }
    }
}
