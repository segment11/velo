package io.velo.command;

import com.moilioncircle.redis.replicator.util.CRC64;
import io.netty.buffer.ByteBuf;

import io.velo.rdb.RDBParser;

/**
 * Velo implementation of RDB importer.
 */
public class VeloRDBImporter implements RDBImporter {
    private final RDBParser parser = new RDBParser();

    /** Creates a new Velo RDB importer. */
    public VeloRDBImporter() {
    }


    @Override
    public void restore(ByteBuf nettyBuf, RDBCallback callback) {
        // Redis DUMP/RESTORE format: <type><value-bytes><rdb-version><crc64>
        int len = nettyBuf.readableBytes();
        if (len < 11) { // at least 1 type + 2 version + 8 crc64
            throw new IllegalArgumentException("Serialized value too short");
        }

        // RDB version: 2 bytes before last 8 bytes (little-endian)
        int readerIdx = nettyBuf.readerIndex();
        int rdbVersion = nettyBuf.getUnsignedShortLE(readerIdx + len - 10);
        if (rdbVersion < RDBParser.RDB_MIN_VERSION) {
            throw new IllegalArgumentException("Unsupported RDB version: " + rdbVersion);
        }

        // CRC64: last 8 bytes (little-endian)
        long expectedCrc = nettyBuf.getLongLE(readerIdx + len - 8);
        // CRC64 check: over all bytes except the last 8 (footer)
        long actualCrc;
        if (nettyBuf.hasArray()) {
            actualCrc = CRC64.crc64(nettyBuf.array(), nettyBuf.arrayOffset() + readerIdx, len - 8);
        } else {
            byte[] payload = new byte[len - 8];
            nettyBuf.getBytes(readerIdx, payload);
            actualCrc = CRC64.crc64(payload, 0, payload.length);
        }
        if (actualCrc != expectedCrc) {
            throw new IllegalArgumentException("CRC64 mismatch: expected " + expectedCrc + ", got " + actualCrc);
        }

        parser.readEntry(nettyBuf, callback);
    }
}
