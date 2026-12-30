package io.velo.command;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import com.moilioncircle.redis.replicator.util.CRC64;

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
    public void restore(ByteBuffer buf, RDBCallback callback) {
        // Redis DUMP/RESTORE format: <type><value-bytes><rdb-version><crc64>
        int len = buf.remaining();
        if (len < 11) { // at least 1 type + 2 version + 8 crc64
            throw new IllegalArgumentException("Serialized value too short");
        }

        buf.order(ByteOrder.LITTLE_ENDIAN);
        int pos = buf.position();
        // RDB version: 2 bytes before last 8 bytes (little-endian)
        int rdbVersion = buf.getShort(pos + len - 10) & 0xFFFF;
        if (rdbVersion < RDBParser.RDB_MIN_VERSION) {
            throw new IllegalArgumentException("Unsupported RDB version: " + rdbVersion);
        }

        // CRC64: last 8 bytes (little-endian)
        long expectedCrc = buf.getLong(pos + len - 8);
        // CRC64 check: over all bytes except the last 8 (footer)
        long actualCrc;
        if (buf.hasArray()) {
            actualCrc = CRC64.crc64(buf.array(), buf.arrayOffset() + pos, len - 8);
        } else {
            byte[] payload = new byte[len - 8];
            int savedPos = buf.position();
            buf.get(payload);
            buf.position(savedPos);
            actualCrc = CRC64.crc64(payload, 0, payload.length);
        }
        if (actualCrc != expectedCrc) {
            throw new IllegalArgumentException("CRC64 mismatch: expected " + expectedCrc + ", got " + actualCrc);
        }

        parser.readEntry(buf, callback);
    }
}
