package io.velo.command;

import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.promise.Promise;
import io.activej.promise.Promises;
import io.velo.BaseCommand;
import io.velo.CompressedValue;
import io.velo.RemoveResult;
import io.velo.SlotHub;
import io.velo.ShardContext;
import io.velo.persist.LocalPersist;
import io.velo.ShardOpts;
import io.velo.ShardStorage;
import io.velo.Utils;
import io.velo.persist.OneSlot;
import io.velo.persist.Wal;
import io.velo.rdb.RDBParser;
import io.velo.reply.AsyncReply;
import io.velo.reply.BoolReply;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
import io.velo.reply.DoubleReply;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;
import io.velo.reply.MultiBulkReply;
import io.velo.reply.NilReply;
import io.velo.reply.OKReply;
import io.velo.reply.Reply;
import io.velo.type.RedisHH;
import io.velo.type.RedisHashKeys;
import io.velo.type.RedisList;
import io.velo.type.RedisZSet;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Handles Redis commands starting with letter 'D'.
 * This includes commands like DEBUG, DEL, DECR, DECRBY, DUMP, etc.
 */
public class DGroup extends BaseCommand {
    static {
        CommandRegistry.register(new CommandEntry(
                "dbsize", 1,
                Set.of("readonly", "fast"),
                0, 0, 0,
                Set.of("@keyspace", "@read", "@fast", "@slow"),
                "server",
                "Return the number of keys in the currently-selected database.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "debug", -2,
                Set.of("admin", "noscript", "loading", "stale"),
                0, 0, 0,
                Set.of("@admin", "@slow", "@dangerous"),
                "server",
                "A container for debugging commands.",
                "1.0.0", "Depends on subcommand."));
        CommandRegistry.register(new CommandEntry(
                "decr", 2,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@string", "@fast"),
                "string",
                "Decrement the integer value of a key by one.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "decrby", 3,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@string", "@fast"),
                "string",
                "Decrement the integer value of a key by the given amount.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "decrbyfloat", 3,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@string", "@fast"),
                "string",
                "Decrement the floating point value of a key by the given amount.",
                "2.6.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "del", -2,
                Set.of("write"),
                1, -1, 1,
                Set.of("@keyspace", "@write", "@slow"),
                "generic",
                "Delete a key.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "dump", 2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@keyspace", "@read", "@slow"),
                "generic",
                "Return a serialized version of the value stored at the specified key.",
                "2.6.0", "O(1) to access the key and additional time for serializing it"));
    }

    /**
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public DGroup(String cmd, byte[][] data, ITcpSocket socket) {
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

        if ("debug".equals(cmd)) {
            if (data.length < 3) {
                return slotWithKeyHashList;
            }
            var subCmd = new String(data[1]).toLowerCase();
            // debug object key
            if ("object".equals(subCmd)) {
                var keyBytes = data[2];
                var slotWithKeyHash = slot(keyBytes, slotNumber);
                slotWithKeyHashList.add(slotWithKeyHash);
                return slotWithKeyHashList;
            }
            // add other debug sub command
        }

        if ("decr".equals(cmd)) {
            if (data.length < 2) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
        }

        if ("decrby".equals(cmd) || "decrbyfloat".equals(cmd)) {
            if (data.length != 3) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
        }

        if ("del".equals(cmd)) {
            if (data.length < 2) {
                return slotWithKeyHashList;
            }
            addToSlotWithKeyHashList(slotWithKeyHashList, data, slotNumber, BaseCommand.KeyIndexBegin1);
            return slotWithKeyHashList;
        }

        if ("dump".equals(cmd)) {
            if (data.length != 2) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
        }

        return slotWithKeyHashList;
    }

    /**
     * Handles the command and returns the reply.
     *
     * @return the reply for this command
     */
    @Override
    public CommandResult handle() {
        if ("dbsize".equals(cmd)) {
            return dbsize();
        }

        if ("debug".equals(cmd)) {
            return debug();
        }

        if ("decr".equals(cmd)) {
            if (data.length != 2) {
                return ErrorReply.FORMAT;
            }

            return decrBy(1, 0, false);
        }

        if ("decrby".equals(cmd)) {
            if (data.length != 3) {
                return ErrorReply.FORMAT;
            }

            try {
                long by = Long.parseLong(new String(data[2]));
                return decrBy(by, 0, false);
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }
        }

        if ("decrbyfloat".equals(cmd)) {
            if (data.length != 3) {
                return ErrorReply.FORMAT;
            }

            double by;
            try {
                by = Double.parseDouble(new String(data[2]));
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_FLOAT;
            }

            return decrBy(0, by, true);
        }

        if ("del".equals(cmd)) {
            return del();
        }

        if ("dump".equals(cmd)) {
            if (data.length != 2) {
                return ErrorReply.FORMAT;
            }

            return dump();
        }

        // the command is not implemented, redis answers an unknown command error
        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    private String wrapEncodingType(String encodingType, CompressedValue cv) {
        return "refcount:1 encoding:" + encodingType + " serializedlength:" + cv.getCompressedLength();
    }

    private Reply debug() {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        var subCmd = new String(data[1]).toLowerCase();
        if ("protocol".equals(subCmd)) {
            return debugProtocol();
        }

        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        if ("object".equals(subCmd)) {
            var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
            var cv = getCv(slotWithKeyHash);
            if (cv == null) {
                return ErrorReply.NO_SUCH_KEY;
            }

            if (cv.isTypeNumber()) {
                if (cv.isTypeDouble()) {
                    return new BulkReply(wrapEncodingType("embstr", cv));
                } else {
                    return new BulkReply(wrapEncodingType("int", cv));
                }
            } else if (cv.isHash()) {
                return new BulkReply(wrapEncodingType("hashtable", cv));
            } else if (cv.isList()) {
                return new BulkReply(wrapEncodingType("quicklist", cv));
            } else if (cv.isSet()) {
                // intset
                return new BulkReply(wrapEncodingType("hashtable", cv));
            } else if (cv.isZSet()) {
                // skiplist
                return new BulkReply(wrapEncodingType("ziplist", cv));
            } else if (cv.isStream()) {
                return new BulkReply(wrapEncodingType("stream", cv));
            } else if (cv.isTypeString()) {
                return new BulkReply(wrapEncodingType("embstr", cv));
            } else {
                return new BulkReply(wrapEncodingType("unknown", cv));
            }
        } else if ("log".equals(subCmd)) {
            final String prefix = "DEBUG LOG:";
            log.info("{} {}", prefix, new String(data[2]));
            return OKReply.INSTANCE;
        }

        return ErrorReply.DEBUG_SUB_COMMAND_NOT_SUPPORT;
    }

    /**
     * Handles the {@code DEBUG PROTOCOL <type>} sub command. Only the boolean related types are
     * supported: true, false and map. The reply bytes are aligned with redis 7.2.14 debug.c.
     *
     * @return the reply for this sub command
     */
    private Reply debugProtocol() {
        if (data.length != 3) {
            // redis addReplySubcommandSyntaxError echoes the sub command as sent, truncated to 128 bytes
            var subCmdBytes = data[1];
            var subCmdEcho = new String(subCmdBytes, 0, Math.min(subCmdBytes.length, 128));
            return new ErrorReply("unknown subcommand or wrong number of arguments for '" + subCmdEcho +
                    "'. Try DEBUG HELP.");
        }

        var typeName = new String(data[2]).toLowerCase(Locale.ROOT);
        return switch (typeName) {
            case "true" -> BoolReply.T;
            case "false" -> BoolReply.F;
            // 3 entries of an integer key and a bool value, only the second value is true
            case "map" -> new MultiBulkReply(new Reply[]{
                    new IntegerReply(0), BoolReply.F,
                    new IntegerReply(1), BoolReply.T,
                    new IntegerReply(2), BoolReply.F}, true, false);
            default -> new ErrorReply("Wrong protocol type name. Please use one of the following: " +
                    "string|integer|double|bignum|null|array|set|map|attrib|push|verbatim|true|false");
        };
    }

    private CommandResult del() {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        // check the key length before any remove, in all modes
        for (int i = 1; i < data.length; i++) {
            if (data[i].length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
        }

        if (!isCrossRequestWorker) {
            int n = 0;
            for (int i = 1, j = 0; i < data.length; i++, j++) {
                var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
                // remove delay, perf better
                var isRemoved = remove(slotWithKeyHash);
                if (isRemoved) {
                    n++;
                }
            }
            return new IntegerReply(n);
        }

        final ShardOpts opts = shardOpts();
        ArrayList<Promise<ArrayList<RemoveResult>>> promises = new ArrayList<>();
        // filled together with promises, so index i of one is index i of the other
        ArrayList<Short> promiseSlots = new ArrayList<>();
        // group by slot
        var groupBySlot = slotWithKeyHashListParsed.stream().collect(Collectors.groupingBy(SlotWithKeyHash::slot));
        for (var entry : groupBySlot.entrySet()) {
            var slot = entry.getKey();
            var subList = entry.getValue();

            var oneSlot = localPersist.oneSlot(slot);
            var p = SlotHub.invoke(slot, servicesSnapshot(), ctx -> {
                ArrayList<RemoveResult> valueList = new ArrayList<>();
                for (var slotWithKeyHash : subList) {
                    valueList.add(ShardStorage.remove(ctx, opts, slotWithKeyHash));
                }
                return valueList;
            });
            promises.add(p);
            promiseSlots.add(slot);
        }

        var asyncReply = new AsyncReply();

        Promises.all(promises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("del error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("del", e));
                return;
            }

            int n = 0;
            for (int i = 0; i < promises.size(); i++) {
                short slot = promiseSlots.get(i);
                for (var result : promises.get(i).getResult()) {
                    if (result.removed()) {
                        n++;
                    }
                    // before asyncReply.complete: the completion publishes the attributions to the net worker
                    recordWrite(slot, result.lsn());
                }
            }

            asyncReply.complete(new IntegerReply(n));
        });

        return asyncReply;
    }

    private CommandResult dbsize() {
        // skip
        if (data.length == 2) {
            return ErrorReply.FORMAT;
        }

        var asyncReply = new AsyncReply();
        SlotHub.invokeAll(localPersist.initializedSlotNumbers(), servicesSnapshot(),
                ctx -> ctx.slot().getAllKeyCount())
                .whenComplete((resultList, e) -> {
                    if (e != null) {
                        log.error("async all error={}", e.getMessage());
                        asyncReply.completeExceptionally(Utils.wrapException("do sth in slots", e));
                        return;
                    }
                    long n = resultList.stream().mapToLong(Long::valueOf).sum();
                    asyncReply.complete(new IntegerReply(n));
                });
        return asyncReply;
    }

    private record LoadedNumber(long longValue, double doubleValue, long expireAt, SlotWithKeyHash slotWithKeyHash) {
    }

    /**
     * Load the current numeric value for the incr/decr family. Shared by {@link #decrBy(long, double, boolean)}
     * and {@link #incrBy(long)}.
     *
     * @param isByFloat whether the caller is on the float path
     * @return an {@link ErrorReply} on validation failure, otherwise the loaded {@link LoadedNumber}
     */
    private Object loadNumberForIncrDecr(boolean isByFloat) {
        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        final var NOT_NUMBER_REPLY = isByFloat ? ErrorReply.INVALID_FLOAT : ErrorReply.INVALID_INTEGER;

        long longValue = 0;
        double doubleValue = 0;

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash);
        // keep the ttl of the key, like redis does
        final long expireAt = cv != null ? cv.getExpireAt() : CompressedValue.NO_EXPIRE;

        if (cv != null && cv.isTypeNumber()) {
            if (isByFloat) {
                doubleValue = cv.numberValue().doubleValue();
            } else {
                if (cv.isTypeDouble()) {
                    // a double value is not an integer, do not truncate it
                    return NOT_NUMBER_REPLY;
                }
                longValue = cv.numberValue().longValue();
            }
        } else {
            if (cv != null && cv.isCompressed()) {
                return NOT_NUMBER_REPLY;
            }

            if (cv != null) {
                try {
                    var numberStr = new String(cv.getCompressedData());
                    if (isByFloat) {
                        doubleValue = Double.parseDouble(numberStr);
                    } else {
                        longValue = Long.parseLong(numberStr);
                    }
                } catch (NumberFormatException e) {
                    return NOT_NUMBER_REPLY;
                }
            }
        }

        return new LoadedNumber(longValue, doubleValue, expireAt, slotWithKeyHash);
    }

    /**
     * Increment path for INCR/INCRBY. Takes the true increment and guards with the addition-shaped
     * check like redis t_string.c incrDecrCommand does, so a Long.MIN_VALUE delta is never negated
     * (bug 79.2). DECR* keeps the subtraction-shaped {@link #decrBy(long, double, boolean)}.
     *
     * @param by the increment
     * @return the reply
     */
    Reply incrBy(long by) {
        var loaded = loadNumberForIncrDecr(false);
        if (loaded instanceof ErrorReply errorReply) {
            return errorReply;
        }
        var numberValue = (LoadedNumber) loaded;

        long longValue = numberValue.longValue();
        if (by > 0) {
            if (longValue > Long.MAX_VALUE - by) {
                return ErrorReply.INCR_DECR_OVERFLOW;
            }
        } else if (by < 0) {
            if (longValue < Long.MIN_VALUE - by) {
                return ErrorReply.INCR_DECR_OVERFLOW;
            }
        }
        long newValue = longValue + by;
        setNumber(newValue, numberValue.slotWithKeyHash(), numberValue.expireAt());
        return new IntegerReply(newValue);
    }

    Reply decrBy(long by, double byFloat, boolean isByFloat) {
        var loaded = loadNumberForIncrDecr(isByFloat);
        if (loaded instanceof ErrorReply errorReply) {
            return errorReply;
        }
        var numberValue = (LoadedNumber) loaded;

        long longValue = numberValue.longValue();
        double doubleValue = numberValue.doubleValue();
        var slotWithKeyHash = numberValue.slotWithKeyHash();

        if (isByFloat) {
            if (!Double.isFinite(byFloat) || !Double.isFinite(doubleValue)) {
                // infinity and nan are not valid float values
                return ErrorReply.INVALID_FLOAT;
            }
            // like redis incrbyfloat, compute with the full decimal precision of the operands,
            // do not quantize to number.doubleScale (bug 79.1); the reply formatting strips trailing zeros
            var newValue = BigDecimal.valueOf(doubleValue).subtract(BigDecimal.valueOf(byFloat));

            setNumber(newValue.doubleValue(), slotWithKeyHash, numberValue.expireAt());
            return new DoubleReply(newValue);
        } else {
            if (by > 0) {
                if (longValue < Long.MIN_VALUE + by) {
                    // the result is less than the min long value
                    return ErrorReply.INCR_DECR_OVERFLOW;
                }
            } else if (by < 0) {
                if (longValue > Long.MAX_VALUE + by) {
                    // the result is greater than the max long value
                    return ErrorReply.INCR_DECR_OVERFLOW;
                }
            }
            long newValue = longValue - by;
            setNumber(newValue, slotWithKeyHash, numberValue.expireAt());
            return new IntegerReply(newValue);
        }
    }

    static boolean isUseHH(String key) {
        int checkPrefixLength = RedisHH.PREFER_MEMBER_NOT_TOGETHER_KEY_PREFIX.length;
        if (Wal.keyBytes(key).length > checkPrefixLength) {
            // check prefix match
            if (Arrays.equals(Wal.keyBytes(key), 0, checkPrefixLength,
                    RedisHH.PREFER_MEMBER_NOT_TOGETHER_KEY_PREFIX, 0, checkPrefixLength)) {
                return false;
            }
        }
        return LocalPersist.getInstance().getIsHashSaveMemberTogether();
    }

    byte[] dumpBytes(CompressedValue cv, SlotWithKeyHash slotWithKeyHash) {
        return dumpBytes(shardContext(slotWithKeyHash.slot()), shardOpts(), cv, slotWithKeyHash, slotNumber);
    }

    /**
     * Builds the RDB dump payload of a value.
     * <p>
     * {@code slotNumber} is explicit because the split-hash branch reads each field's own slot, and
     * {@link #isUseHH} became static for the same reason.
     *
     * @param ctx        the target worker's context
     * @param opts       the origin's options
     * @param cv         the compressed value to dump
     * @param slotWithKeyHash the key's slot and hash
     * @param slotNumber the total slot number, for the static slot helper
     * @return the dump payload, or null when the collection is empty
     */
    static byte[] dumpBytes(ShardContext ctx, ShardOpts opts, CompressedValue cv,
                            SlotWithKeyHash slotWithKeyHash, short slotNumber) {
        if (cv.isTypeString()) {
            var valueBytes = ShardStorage.getValueBytesByCv(ctx, opts, cv, slotWithKeyHash);
            return RDBParser.dumpString(valueBytes);
        } else if (cv.isSet()) {
            var valueBytes = ShardStorage.getValueBytesByCv(ctx, opts, cv, slotWithKeyHash);
            var rhk = RedisHashKeys.decode(valueBytes);
            if (rhk.isEmpty()) {
                return null;
            }

            return RDBParser.dumpSet(rhk);
        } else if (cv.isHash()) {
            if (isUseHH(slotWithKeyHash.rawKey())) {
                var valueBytes = ShardStorage.getValueBytesByCv(ctx, opts, cv, slotWithKeyHash);
                var rhh = RedisHH.decode(valueBytes);
                if (rhh.isEmpty()) {
                    return null;
                }

                return RDBParser.dumpHash(rhh);
            } else {
                var valueBytes = ShardStorage.getValueBytesByCv(ctx, opts, cv, slotWithKeyHash);
                var rhk = RedisHashKeys.decode(valueBytes);
                if (rhk.getSet().isEmpty()) {
                    return null;
                }

                var rhh = new RedisHH();
                for (var field : rhk.getSet()) {
                    var fieldKey = RedisHashKeys.fieldKey(slotWithKeyHash.rawKey(), field);
                    var sFieldKey = BaseCommand.slot(fieldKey, slotNumber);
                    var fieldCv = ShardStorage.getCv(ctx, opts, sFieldKey, true);
                    var fieldValueBytes = ShardStorage.getValueBytesByCv(ctx, opts, fieldCv, sFieldKey);
                    rhh.put(field, fieldValueBytes);
                }

                return RDBParser.dumpHash(rhh);
            }
        } else if (cv.isList()) {
            var valueBytes = ShardStorage.getValueBytesByCv(ctx, opts, cv, slotWithKeyHash);
            var rl = RedisList.decode(valueBytes);
            if (rl.isEmpty()) {
                return null;
            }

            return RDBParser.dumpList(rl);
        } else if (cv.isZSet()) {
            var valueBytes = ShardStorage.getValueBytesByCv(ctx, opts, cv, slotWithKeyHash);
            var rz = RedisZSet.decode(valueBytes);
            if (rz.isEmpty()) {
                return null;
            }

            return RDBParser.dumpZSet(rz);
        } else {
            return TYPE_NOT_SUPPORT;
        }
    }

    static final byte[] TYPE_NOT_SUPPORT = "-1-1".getBytes();

    /**
     * @param dumpBytes the dump payload
     * @return true when the payload marks a type that can not be dumped
     */
    static boolean isTypeNotSupport(byte[] dumpBytes) {
        return dumpBytes == TYPE_NOT_SUPPORT;
    }

    private Reply dump() {
        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            return NilReply.INSTANCE;
        }

        var dumpBytes = dumpBytes(cv, slotWithKeyHash);
        if (dumpBytes == null) {
            return NilReply.INSTANCE;
        }
        if (dumpBytes == TYPE_NOT_SUPPORT) {
            return ErrorReply.DUMP_TYPE_NOT_SUPPORT;
        }

        return new BulkReply(dumpBytes);
    }
}
