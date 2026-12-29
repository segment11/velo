package io.velo.rdb;

import com.moilioncircle.redis.replicator.util.ByteArray;
import com.moilioncircle.redis.replicator.util.CRC64;
import com.moilioncircle.redis.replicator.util.Lzf;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import io.velo.Slice;
import io.velo.command.RDBCallback;
import io.velo.type.RedisHH;
import io.velo.type.RedisHashKeys;
import io.velo.type.RedisList;
import io.velo.type.RedisZSet;
import io.velo.type.encode.ListPack;
import io.velo.type.encode.ZipList;

/**
 * Parses Redis RDB format byte buffers and serializes data to RDB format.
 */
public class RDBParser {
    /** Creates a new RDB parser. */
    public RDBParser() {
    }

    // Redis RDB type constants
    /** Minimum RDB version supported for parsing. */
    public static final short RDB_MIN_VERSION = 6;
    /** RDB version produced when serializing data to RDB format. */
    public static final short RDB_VERSION = 11;

    private static final int RDB_TYPE_STRING = 0;
    private static final int RDB_TYPE_LIST = 1;
    private static final int RDB_TYPE_SET = 2;
    private static final int RDB_TYPE_ZSET = 3;
    private static final int RDB_TYPE_ZSET2 = 5;
    private static final int RDB_TYPE_HASH = 4;

    private static final int RDB_TYPE_HASH_ZIP_MAP = 9;
    private static final int RDB_TYPE_LIST_ZIP_LIST = 10;
    private static final int RDB_TYPE_SET_INT_SET = 11;
    private static final int RDB_TYPE_ZSET_ZIP_LIST = 12;
    private static final int RDB_TYPE_HASH_ZIP_LIST = 13;
    private static final int RDB_TYPE_LIST_QUICK_LIST = 14;
    private static final int RDB_TYPE_STREAM_LIST_PACK = 15;
    private static final int RDB_TYPE_HASH_LIST_PACK = 16;
    private static final int RDB_TYPE_ZSET_LIST_PACK = 17;
    private static final int RDB_TYPE_LIST_QUICK_LIST2 = 18;
    private static final int RDB_TYPE_STREAM_LIST_PACK2 = 19;
    private static final int RDB_TYPE_SET_LIST_PACK = 20;
    private static final int RDB_TYPE_STREAM_LIST_PACK3 = 21;

    /**
     * Read an entry from the RDB format bytes buffer.
     *
     * @param nettyBuf the RDB format bytes buffer
     * @param callback the callback to handle the entry
     */
    public void readEntry(ByteBuf nettyBuf, RDBCallback callback) {
        int type = nettyBuf.readUnsignedByte();
        switch (type) {
            case RDB_TYPE_STRING:
                var decoded = decodeRdbString(nettyBuf);
                callback.onString(decoded);
                break;
            case RDB_TYPE_LIST:
                var list = new RedisList();
                var listSize = decodeLength(nettyBuf, new int[1]);
                for (int i = 0; i < (int) listSize; i++) {
                    list.addLast(decodeRdbString(nettyBuf));
                }
                callback.onList(list);
                break;
            case RDB_TYPE_LIST_ZIP_LIST: {
                var listZipList = new RedisList();
                var listZipListBuf = Unpooled.wrappedBuffer(decodeRdbString(nettyBuf));
                ZipList.decode(listZipListBuf, (valueBytes, index) -> listZipList.addLast(valueBytes));
                callback.onList(listZipList);
                break;
            }
            case RDB_TYPE_LIST_QUICK_LIST, RDB_TYPE_LIST_QUICK_LIST2:
                var listQuickList = new RedisList();
                decodeListQuickList(nettyBuf, type, listQuickList);
                callback.onList(listQuickList);
                break;
            case RDB_TYPE_SET:
                var set = new RedisHashKeys();
                var setSize = decodeLength(nettyBuf, new int[1]);
                for (int i = 0; i < (int) setSize; i++) {
                    set.add(new String(decodeRdbString(nettyBuf)));
                }
                callback.onSet(set);
                break;
            case RDB_TYPE_SET_INT_SET:
                var setIntSet = new RedisHashKeys();
                decodeIntSet(nettyBuf, setIntSet);
                callback.onSet(setIntSet);
                break;
            case RDB_TYPE_SET_LIST_PACK:
                var setListPack = new RedisHashKeys();
                decodeSetListPack(nettyBuf, setListPack);
                callback.onSet(setListPack);
                break;
            case RDB_TYPE_ZSET, RDB_TYPE_ZSET2:
                var zset = new RedisZSet();
                decodeZSet(nettyBuf, type, zset);
                callback.onZSet(zset);
                break;
            case RDB_TYPE_ZSET_ZIP_LIST:
                var zsetZipList = new RedisZSet();
                decodeZSetZipList(nettyBuf, zsetZipList);
                callback.onZSet(zsetZipList);
                break;
            case RDB_TYPE_ZSET_LIST_PACK:
                var zsetListPack = new RedisZSet();
                decodeZSetListPack(nettyBuf, zsetListPack);
                callback.onZSet(zsetListPack);
                break;
            case RDB_TYPE_HASH:
                var hash = new RedisHH();
                var hashSize = decodeLength(nettyBuf, new int[1]);
                for (int i = 0; i < (int) hashSize; i++) {
                    var field = new String(decodeRdbString(nettyBuf));
                    var value = decodeRdbString(nettyBuf);
                    hash.put(field, value);
                }
                callback.onHash(hash);
                break;
            case RDB_TYPE_HASH_ZIP_MAP:
                var hashZipMap = new RedisHH();
                decodeHashZipMap(nettyBuf, hashZipMap);
                callback.onHash(hashZipMap);
                break;
            case RDB_TYPE_HASH_ZIP_LIST: {
                var hashZipList = new RedisHH();
                var hashBuf = Unpooled.wrappedBuffer(decodeRdbString(nettyBuf));
                final String[] fieldArray = new String[1];
                ZipList.decode(hashBuf, (valueBytes, index) -> {
                    if (index % 2 == 0) {
                        fieldArray[0] = new String(valueBytes);
                    } else {
                        hashZipList.put(fieldArray[0], valueBytes);
                    }
                });
                callback.onHash(hashZipList);
                break;
            }
            case RDB_TYPE_HASH_LIST_PACK:
                var hashListPack = new RedisHH();
                decodeHashListPack(nettyBuf, hashListPack);
                callback.onHash(hashListPack);
                break;
            case RDB_TYPE_STREAM_LIST_PACK, RDB_TYPE_STREAM_LIST_PACK2, RDB_TYPE_STREAM_LIST_PACK3:
                throw new IllegalArgumentException("Unsupported type stream yet: " + type);
            default:
                throw new IllegalArgumentException("Unsupported type: " + type);
        }
    }

    private static final long MAX_RDB_STRING_LENGTH = 512L * 1024 * 1024;

    // Utility: decode RDB string (length-prefixed, integer, or LZF-compressed)
    private byte[] decodeRdbString(ByteBuf nettyBuf) {
        int[] lenType = new int[1];
        long len = decodeLength(nettyBuf, lenType);
        if (lenType[0] == 0) { // plain string
            if (len < 0 || len > MAX_RDB_STRING_LENGTH || len > nettyBuf.readableBytes()) {
                throw new IllegalArgumentException("Invalid RDB string length: " + len);
            }
            var out = new byte[(int) len];
            nettyBuf.readBytes(out);
            return out;
        } else if (lenType[0] == 1) { // integer
            // Integer encoding: 8, 16, 32 bit
            int encType = (int) len;
            if (encType == 0) { // 8 bit
                return Integer.toString(nettyBuf.readByte()).getBytes();
            } else if (encType == 1) { // 16 bit
                return Integer.toString(nettyBuf.readShortLE()).getBytes();
            } else if (encType == 2) { // 32 bit
                return Integer.toString(nettyBuf.readIntLE()).getBytes();
            } else {
                throw new IllegalArgumentException("Unknown integer encoding: " + encType);
            }
        } else if (lenType[0] == 2) { // LZF compressed
            long clen = decodeLength(nettyBuf, new int[1]);
            long ulen = decodeLength(nettyBuf, new int[1]);
            if (clen < 0 || clen > nettyBuf.readableBytes() || ulen < 0 || ulen > MAX_RDB_STRING_LENGTH) {
                throw new IllegalArgumentException("Invalid LZF RDB string lengths: clen=" + clen + ", ulen=" + ulen);
            }
            var cdata = new byte[(int) clen];
            nettyBuf.readBytes(cdata);
            var outByteArray = Lzf.decode(new ByteArray(cdata), ulen);
            var it = outByteArray.iterator();
            byte[] out = null;
            int outPos = 0;
            while (it.hasNext()) {
                var bytes = it.next();
                if (bytes.length == ulen) {
                    out = bytes;
                    break;
                } else {
                    if (out == null) {
                        out = new byte[(int) ulen];
                    }
                    System.arraycopy(bytes, 0, out, outPos, bytes.length);
                    outPos += bytes.length;
                }
            }
            return out;
        } else {
            throw new IllegalArgumentException("Unknown RDB string encoding");
        }
    }

    // Utility: decode RDB length (returns value, sets lenType[0]: 0=plain, 1=integer, 2=LZF)
    private long decodeLength(ByteBuf nettyBuf, int[] lenType) {
        int first = nettyBuf.readUnsignedByte();
        int type = (first & 0xC0) >> 6;
        if (type == 0) { // 6 bit
            lenType[0] = 0;
            return first & 0x3F;
        } else if (type == 1) { // 14 bit
            lenType[0] = 0;
            int second = nettyBuf.readUnsignedByte();
            return ((first & 0x3F) << 8) | second;
        } else if (type == 2) { // 32 bit
            lenType[0] = 0;
            if (nettyBuf.readableBytes() < 4) {
                throw new IllegalArgumentException("Truncated 32-bit RDB length");
            }
            return nettyBuf.readUnsignedInt();
        } else { // special encoding
            int enc = first & 0x3F;
            if (enc == 0) { // 8 bit int
                lenType[0] = 1;
                return 0;
            } else if (enc == 1) { // 16 bit int
                lenType[0] = 1;
                return 1;
            } else if (enc == 2) { // 32 bit int
                lenType[0] = 1;
                return 2;
            } else if (enc == 3) { // LZF compressed
                lenType[0] = 2;
                return 0;
            } else {
                throw new IllegalArgumentException("Unknown special encoding: " + enc);
            }
        }
    }


    // Quick list node encoding
    private static final int QuickListNodeContainerPlain = 1;
    private static final int QuickListNodeContainerPacked = 2;

    private void decodeListQuickList(ByteBuf nettyBuf, int type, RedisList list) {
        long len = decodeLength(nettyBuf, new int[1]);

        long container = QuickListNodeContainerPacked;
        for (int i = 0; i < (int) len; i++) {
            if (type == RDB_TYPE_LIST_QUICK_LIST2) {
                container = decodeLength(nettyBuf, new int[1]);
                if (container != QuickListNodeContainerPlain && container != QuickListNodeContainerPacked) {
                    throw new IllegalArgumentException("Unknown quick list node container type: " + container);
                }
            }

            if (container == QuickListNodeContainerPlain) {
                var element = decodeRdbString(nettyBuf);
                list.addLast(element);
                continue;
            }

            var encodedBytes = decodeRdbString(nettyBuf);
            if (type == RDB_TYPE_LIST_QUICK_LIST2) {
                // list pack
                var listPackBuf = Unpooled.wrappedBuffer(encodedBytes);
                ListPack.decode(listPackBuf, (valueBytes, index) -> {
                    list.addLast(valueBytes);
                });
            } else {
                // zip list
                var zipListBuf = Unpooled.wrappedBuffer(encodedBytes);
                ZipList.decode(zipListBuf, (valueBytes, index) -> {
                    list.addLast(valueBytes);
                });
            }
        }
    }

    private void decodeIntSet(ByteBuf nettyBuf, RedisHashKeys set) {
        var setBuf = Unpooled.wrappedBuffer(decodeRdbString(nettyBuf));
        int size = setBuf.readableBytes();
        int memberSize = setBuf.readIntLE();
        int len = setBuf.readIntLE();

        if (memberSize == 0) {
            throw new IllegalArgumentException("Invalid intset encoding");
        }

        final int IntSetHeaderSize = 8;
        if (IntSetHeaderSize + memberSize * len != size) {
            throw new IllegalArgumentException("Invalid intset length");
        }

        for (int i = 0; i < len; i++) {
            switch (memberSize) {
                case 2 -> set.add(String.valueOf(setBuf.readShortLE()));
                case 4 -> set.add(String.valueOf(setBuf.readIntLE()));
                case 8 -> set.add(String.valueOf(setBuf.readLongLE()));
                default -> throw new IllegalArgumentException("Invalid intset encoding");
            }
        }
    }

    private void decodeSetListPack(ByteBuf nettyBuf, RedisHashKeys set) {
        var setBuf = Unpooled.wrappedBuffer(decodeRdbString(nettyBuf));
        ListPack.decode(setBuf, (valueBytes, index) -> {
            set.add(new String(valueBytes));
        });
    }

    private void decodeZSet(ByteBuf nettyBuf, int type, RedisZSet zset) {
        var zsetLen = decodeLength(nettyBuf, new int[1]);
        for (int i = 0; i < (int) zsetLen; i++) {
            var member = new String(decodeRdbString(nettyBuf));
            double score;
            if (type == RDB_TYPE_ZSET) {
                // the legacy format stores a 1 byte length, then the ascii score
                var lenForDouble = nettyBuf.readUnsignedByte();
                if (lenForDouble == 255) {
                    score = Double.NEGATIVE_INFINITY;
                } else if (lenForDouble == 254) {
                    score = Double.POSITIVE_INFINITY;
                } else if (lenForDouble == 253) {
                    score = Double.NaN;
                } else {
                    var x = new byte[lenForDouble];
                    nettyBuf.readBytes(x);
                    score = Double.parseDouble(new String(x));
                }
            } else {
                // ZSET2 stores the raw 8 bytes of the double, in little-endian byte order
                score = nettyBuf.readDoubleLE();
            }
            zset.add(score, member);
        }
    }

    private void decodeZSetZipList(ByteBuf nettyBuf, RedisZSet zset) {
        var zsetBuf = Unpooled.wrappedBuffer(decodeRdbString(nettyBuf));

        final String[] memberArray = new String[1];
        ZipList.decode(zsetBuf, (valueBytes, index) -> {
            if (index % 2 == 0) {
                memberArray[0] = new String(valueBytes);
            } else {
                zset.add(parseScore(new String(valueBytes)), memberArray[0]);
            }
        });
    }

    private void decodeZSetListPack(ByteBuf nettyBuf, RedisZSet zset) {
        var zsetBuf = Unpooled.wrappedBuffer(decodeRdbString(nettyBuf));

        final String[] memberArray = new String[1];
        ListPack.decode(zsetBuf, (valueBytes, index) -> {
            if (index % 2 == 0) {
                memberArray[0] = new String(valueBytes);
            } else {
                zset.add(parseScore(new String(valueBytes)), memberArray[0]);
            }
        });
    }

    /**
     * A ziplist or listpack encoded zset stores the score as a string.
     *
     * @param scoreStr the score string
     * @return the parsed score
     */
    private static double parseScore(String scoreStr) {
        return switch (scoreStr) {
            case "inf" -> Double.POSITIVE_INFINITY;
            case "-inf" -> Double.NEGATIVE_INFINITY;
            case "nan" -> Double.NaN;
            default -> Double.parseDouble(scoreStr);
        };
    }

    private static int readZipMapLen(ByteBuf hashBuf, boolean allowEnd) {
        if (!hashBuf.isReadable()) {
            throw new IllegalArgumentException("Truncated zipmap length");
        }
        int first = hashBuf.readUnsignedByte();
        if (first == 0xFF) {
            if (allowEnd) {
                return -1;
            }
            throw new IllegalArgumentException("Unexpected zipmap end marker");
        }
        if (first == 0xFE) {
            if (hashBuf.readableBytes() < 4) {
                throw new IllegalArgumentException("Truncated 32-bit zipmap length");
            }
            long len = hashBuf.readUnsignedIntLE();
            if (len > hashBuf.readableBytes()) {
                throw new IllegalArgumentException("Invalid zipmap length: " + len);
            }
            return (int) len;
        }
        return first;
    }

    private void decodeHashZipMap(ByteBuf nettyBuf, RedisHH hash) {
        var hashBuf = Unpooled.wrappedBuffer(decodeRdbString(nettyBuf));
        if (!hashBuf.isReadable()) {
            throw new IllegalArgumentException("Truncated zipmap header");
        }

        // zmlen < 254 gives exact entry count; >= 254 means scan until 0xFF end marker
        int zmlen = hashBuf.readUnsignedByte();
        int limit = zmlen < 254 ? zmlen : Integer.MAX_VALUE;

        for (int i = 0; i < limit && hashBuf.isReadable(); i++) {
            int fieldLen = readZipMapLen(hashBuf, true);
            if (fieldLen == -1) {
                break;
            }
            if (fieldLen > hashBuf.readableBytes()) {
                throw new IllegalArgumentException("Invalid zipmap field length: " + fieldLen);
            }
            var field = new byte[fieldLen];
            hashBuf.readBytes(field);

            int valueLen = readZipMapLen(hashBuf, false);
            if (!hashBuf.isReadable()) {
                throw new IllegalArgumentException("Truncated zipmap free byte");
            }
            int free = hashBuf.readUnsignedByte();
            if ((long) valueLen + free > hashBuf.readableBytes()) {
                throw new IllegalArgumentException("Invalid zipmap value length: " + valueLen + ", free=" + free);
            }

            var value = new byte[valueLen];
            hashBuf.readBytes(value);
            if (free > 0) {
                hashBuf.skipBytes(free);
            }

            hash.put(new String(field), value);
        }
    }

    private void decodeHashListPack(ByteBuf nettyBuf, RedisHH hash) {
        var hashBuf = Unpooled.wrappedBuffer(decodeRdbString(nettyBuf));
        final String[] fieldArray = new String[1];
        ListPack.decode(hashBuf, (valueBytes, index) -> {
            if (index % 2 == 0) {
                fieldArray[0] = new String(valueBytes);
            } else {
                hash.put(fieldArray[0], valueBytes);
            }
        });
    }

    // dump
    private static byte[] writeVersionAndCrc(Slice slice) {
        slice.writeShortLE(RDB_VERSION);
        var crc = CRC64.crc64(slice.getArray(), 0, slice.getWriteIndex());
        slice.writeLongLE(crc);

        var result = new byte[slice.getWriteIndex()];
        System.arraycopy(slice.getArray(), 0, result, 0, result.length);
        return result;
    }

    /**
     * Dump a string to RDB format bytes
     *
     * @param valueBytes the string bytes to dump
     * @return the RDB format bytes
     */
    public static byte[] dumpString(byte[] valueBytes) {
        var slice = new Slice();

        slice.writeByte(RDB_TYPE_STRING);
        writeRdbString(slice, valueBytes);

        return writeVersionAndCrc(slice);
    }

    /**
     * Dump a set to RDB format bytes
     *
     * @param rhk the set to dump
     * @return the RDB format bytes
     */
    public static byte[] dumpSet(RedisHashKeys rhk) {
        assert rhk != null && rhk.size() > 0;

        var slice = new Slice();
        slice.writeByte(RDB_TYPE_SET);
        writeRdbLength(slice, rhk.size());
        for (var member : rhk.getSet()) {
            writeRdbString(slice, member.getBytes());
        }

        return writeVersionAndCrc(slice);
    }

    /**
     * Dump a hash to RDB format bytes
     *
     * @param rhh the hash to dump
     * @return the RDB format bytes
     */
    public static byte[] dumpHash(RedisHH rhh) {
        assert rhh != null && rhh.size() > 0;

        var slice = new Slice();
        slice.writeByte(RDB_TYPE_HASH);
        writeRdbLength(slice, rhh.size());
        for (var entry : rhh.getMap().entrySet()) {
            writeRdbString(slice, entry.getKey().getBytes());
            writeRdbString(slice, entry.getValue());
        }

        return writeVersionAndCrc(slice);
    }

    /**
     * Dump a list to RDB format bytes
     *
     * @param rl the list to dump
     * @return the RDB format bytes
     */
    public static byte[] dumpList(RedisList rl) {
        assert rl != null && rl.size() > 0;

        var slice = new Slice();
        slice.writeByte(RDB_TYPE_LIST);
        writeRdbLength(slice, rl.size());
        for (var element : rl.getList()) {
            writeRdbString(slice, element);
        }

        return writeVersionAndCrc(slice);
    }

    /**
     * Dump a zset to RDB format bytes
     *
     * @param rz the zset to dump
     * @return the RDB format bytes
     */
    public static byte[] dumpZSet(RedisZSet rz) {
        assert rz != null && !rz.isEmpty();

        var slice = new Slice();
        slice.writeByte(RDB_TYPE_ZSET2);
        writeRdbLength(slice, rz.size());
        for (var entry : rz.getSet()) {
            writeRdbString(slice, entry.member().getBytes());
            slice.writeDoubleLE(entry.score());
        }

        return writeVersionAndCrc(slice);
    }

    /**
     * Checks whether the bytes are a canonical decimal integer, the same rule as redis string2ll().
     * A leading '+', leading zeros and '-0' are not integers for redis, so they must not use the
     * rdb integer encoding, or restore would decode a different value. Also used by the command
     * layer to validate incrby-family deltas (bug 79.8).
     *
     * @param data the string bytes
     * @return true if the bytes are a canonical integer
     */
    public static boolean isRedisIntegerString(byte[] data) {
        if (data.length == 0) {
            return false;
        }

        int index = 0;
        boolean negative = false;
        if (data[0] == '-') {
            negative = true;
            index = 1;
        }
        if (index >= data.length) {
            return false;
        }

        if (data[index] == '0') {
            // only '0' itself is an integer, '00' and '-0' are not
            return !negative && index == data.length - 1;
        }
        if (data[index] < '1' || data[index] > '9') {
            return false;
        }
        for (int i = index + 1; i < data.length; i++) {
            if (data[i] < '0' || data[i] > '9') {
                return false;
            }
        }
        return true;
    }

    private static void writeRdbString(Slice slice, byte[] data) {
        if (data.length <= 11 && isRedisIntegerString(data)) {
            var value = Long.parseLong(new String(data));
            if (value >= -(1 << 7) && value <= (1 << 7) - 1) {
                slice.writeByte((byte) (0xC0));
                slice.writeByte((byte) value);
                return;
            } else if (value >= -(1 << 15) && value <= (1 << 15) - 1) {
                slice.writeByte((byte) (0xC0 | 1));
                slice.writeShortLE((short) value);
                return;
            } else if (value >= -((long) 1 << 31) && value <= ((long) 1 << 31) - 1) {
                slice.writeByte((byte) (0xC0 | 2));
                slice.writeIntLE((int) value);
                return;
            }
        }

        if (data.length > 20) {
            try {
                var compressed = Lzf.encode(new ByteArray(data));
                if (compressed.length() < data.length) {
                    slice.writeByte((byte) (0xC0 | 3));
                    writeRdbLength(slice, compressed.length());
                    writeRdbLength(slice, data.length);
                    for (var bytes : compressed) {
                        slice.writeBytes(bytes);
                    }
                    return;
                }
            } catch (Exception e) {
                // If compression fails, fall back to regular encoding
            }
        }

        if (data.length < (1 << 6)) {
            slice.writeByte((byte) (data.length & 0x3F));
        } else if (data.length < (1 << 14)) {
            slice.writeByte((byte) (((data.length >> 8) & 0x3F) | 0x40));
            slice.writeByte((byte) (data.length & 0xFF));
        } else {
            slice.writeByte((byte) 0x80);
            slice.writeInt(data.length);
        }
        slice.writeBytes(data);
    }

    private static void writeRdbLength(Slice slice, long length) {
        if (length < (1 << 6)) {
            slice.writeByte((byte) (length & 0x3F));
        } else if (length < (1 << 14)) {
            slice.writeByte((byte) (((length >> 8) & 0x3F) | 0x40));
            slice.writeByte((byte) (length & 0xFF));
        } else {
            slice.writeByte((byte) 0x80);
            slice.writeInt((int) length);
        }
    }
}
