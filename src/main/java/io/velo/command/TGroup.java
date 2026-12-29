package io.velo.command;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Set;

import io.activej.net.socket.tcp.ITcpSocket;
import org.jetbrains.annotations.VisibleForTesting;

import io.velo.BaseCommand;
import io.velo.CompressedValue;
import io.velo.persist.Wal;
import io.velo.reply.BulkReply;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;
import io.velo.reply.MultiBulkReply;
import io.velo.reply.Reply;
import io.velo.type.RedisHashKeys;

/**
 * Handles Redis commands starting with letter 'T'.
 * This includes commands like TIME, TTL, TOUCH, TYPE.
 */
public class TGroup extends BaseCommand {
    static {
        CommandRegistry.register(new CommandEntry(
                "time", 1,
                Set.of("loading", "stale", "fast"),
                0, 0, 0,
                Set.of("@fast", "@connection"),
                "server",
                "Return the current server time.",
                "2.6.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "ttl", 2,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@keyspace", "@read", "@fast"),
                "generic",
                "Get the time to live for a key in seconds.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "type", 2,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@keyspace", "@read", "@fast"),
                "generic",
                "Determine the type stored at key.",
                "1.0.0", "O(1)"));
    }

    @VisibleForTesting
    static final BulkReply TYPE_NONE = new BulkReply("none");
    @VisibleForTesting
    static final BulkReply TYPE_STRING = new BulkReply("string");
    @VisibleForTesting
    static final BulkReply TYPE_HASH = new BulkReply("hash");
    @VisibleForTesting
    static final BulkReply TYPE_LIST = new BulkReply("list");
    @VisibleForTesting
    static final BulkReply TYPE_SET = new BulkReply("set");
    @VisibleForTesting
    static final BulkReply TYPE_ZSET = new BulkReply("zset");
    @VisibleForTesting
    static final BulkReply TYPE_STREAM = new BulkReply("stream");

    /**
     * Creates a new T-group command handler.
     *
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public TGroup(String cmd, byte[][] data, ITcpSocket socket) {
        super(cmd, data, socket);
    }

    /**
     * Parses slot information from the command.
     *
     * @param cmd        the command name
     * @param data       the command arguments
     * @param slotNumber current slot number
     * @return list containing slot with key hash, or empty list
     */
    @Override
    public ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        ArrayList<SlotWithKeyHash> slotWithKeyHashList = new ArrayList<>();

        if ("ttl".equals(cmd) || "type".equals(cmd)) {
            if (data.length != 2) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            return slotWithKeyHashList;
        }

        return slotWithKeyHashList;
    }

    /**
     * Handles the command and returns the reply.
     *
     * @return the reply for this command
     */
    @Override
    public Reply handle() {
        return switch (cmd) {
            case "time" -> {
                if (data.length != 1) {
                    // redis answers wrong number of arguments, the net layer rewrites FORMAT to that text
                    yield ErrorReply.FORMAT;
                }

                var now = Instant.now();
                var seconds = now.getEpochSecond();
                var microseconds = now.getNano() / 1_000;
                yield new MultiBulkReply(new Reply[]{
                        new BulkReply(seconds),
                        new BulkReply(microseconds)
                });
            }
            case "ttl" -> ttl(false);
            case "type" -> type();
            // the command is not implemented, redis answers an unknown command error
            case null, default -> ErrorReply.UNKNOWN_COMMAND(cmd);
        };
    }

    private Reply type() {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        // only the type marker is needed, never the value payload
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var spType = getCvSpTypeOnly(slotWithKeyHash);
        if (spType == null) {
            // hash keys changed
            var keysKey = RedisHashKeys.keysKey(Wal.keyString(keyBytes));
            spType = getCvSpTypeOnly(slot(keysKey));

            if (spType == null) {
                return TYPE_NONE;
            }
        }

        if (CompressedValue.isHash(spType)) {
            return TYPE_HASH;
        }
        if (CompressedValue.isList(spType)) {
            return TYPE_LIST;
        }
        if (CompressedValue.isSet(spType)) {
            return TYPE_SET;
        }
        if (CompressedValue.isZSet(spType) || CompressedValue.isGeo(spType)) {
            return TYPE_ZSET;
        }
        if (CompressedValue.isStream(spType)) {
            return TYPE_STREAM;
        }

        return TYPE_STRING;
    }

    @VisibleForTesting
    Reply ttl(boolean isMilliseconds) {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var expireAt = getExpireAt(slotWithKeyHash);
        if (expireAt == null) {
            // the split stored hash keeps only the derived index key, the hash itself has no top-level expire
            var keysKey = RedisHashKeys.keysKey(Wal.keyString(keyBytes));
            if (exists(slot(keysKey))) {
                return new IntegerReply(-1);
            }
            return new IntegerReply(-2);
        }
        if (expireAt == CompressedValue.NO_EXPIRE) {
            return new IntegerReply(-1);
        }

        // redis rounds to nearest, and clamps a negative remainder to 0 like expire.c does
        var ttlMilliseconds = Math.max(0, expireAt - System.currentTimeMillis());
        return new IntegerReply(isMilliseconds ? ttlMilliseconds : (ttlMilliseconds + 500) / 1000);
    }
}
