package io.velo.command;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import com.moilioncircle.redis.replicator.Configuration;
import com.moilioncircle.redis.replicator.RedisRdbReplicator;
import com.moilioncircle.redis.replicator.rdb.iterable.ValueIterableEventListener;
import com.moilioncircle.redis.replicator.rdb.iterable.ValueIterableRdbVisitor;
import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.promise.Promise;
import org.jetbrains.annotations.NotNull;

import io.velo.BaseCommand;
import io.velo.CompressedValue;
import io.velo.Dict;
import io.velo.DictMap;
import io.velo.ShardContext;
import io.velo.ShardOpts;
import io.velo.ShardStorage;
import io.velo.SlotHub;
import io.velo.SocketInspector;
import io.velo.TrainSampleJob;
import io.velo.Utils;
import io.velo.persist.ReadonlyException;
import io.velo.persist.Wal;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;
import io.velo.reply.MultiBulkReply;
import io.velo.reply.NilReply;
import io.velo.reply.NullArrayReply;
import io.velo.reply.OKReply;
import io.velo.reply.Reply;
import io.velo.type.RedisList;

/**
 * Handles Redis commands starting with letter 'L'.
 * This includes commands like LASTSAVE, LINDEX, LLEN, LPOP, LPUSH, LRANGE, LREM, LSET, LTRIM.
 */
public class LGroup extends BaseCommand {
    /**
     * Error reply for a LPOS RANK of zero, redis rejects it.
     */
    private static final ErrorReply LPOS_RANK_ZERO = new ErrorReply(
            "RANK can't be zero: use 1 to start from the first match, 2 from the second ... "
                    + "or use negative to start from the end of the list");

    static {
        CommandRegistry.register(new CommandEntry(
                "lastsave", 1,
                Set.of("loading", "stale", "fast"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@fast"),
                "server",
                "Get the UNIX time stamp of the last successful save to disk.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "lindex", 3,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@list", "@slow"),
                "list",
                "Get an element from a list by its index.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "linsert", 5,
                Set.of("write", "denyoom"),
                1, 1, 1,
                Set.of("@write", "@list", "@slow"),
                "list",
                "Insert an element before or after another element in a list.",
                "2.2.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "llen", 2,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@list", "@fast"),
                "list",
                "Get the length of a list.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "lmove", 5,
                Set.of("write", "denyoom"),
                1, 2, 1,
                Set.of("@write", "@list", "@slow"),
                "list",
                "Pop an element from a list, push it to another list and return it.",
                "6.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "lmpop", -4,
                Set.of("write", "movablekeys"),
                0, 0, 0,
                Set.of("@write", "@list", "@slow"),
                "list",
                "Pop elements from a list.",
                "7.0.0", "O(N+M)"));
        CommandRegistry.register(new CommandEntry(
                "lpop", -2,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@list", "@fast"),
                "list",
                "Remove and return the first elements of a list.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "lpos", -3,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@list", "@slow"),
                "list",
                "Return the index of matching elements on a list.",
                "6.0.6", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "lpush", -3,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@list", "@fast"),
                "list",
                "Prepend one or more elements to a list.",
                "1.0.0", "O(1) for each element added"));
        CommandRegistry.register(new CommandEntry(
                "lpushx", -3,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@list", "@fast"),
                "list",
                "Prepend an element to a list, only if the list exists.",
                "2.2.0", "O(1) for each element added"));
        CommandRegistry.register(new CommandEntry(
                "lrange", 4,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@list", "@slow"),
                "list",
                "Get a range of elements from a list.",
                "1.0.0", "O(S+N)"));
        CommandRegistry.register(new CommandEntry(
                "lrem", 4,
                Set.of("write"),
                1, 1, 1,
                Set.of("@write", "@list", "@slow"),
                "list",
                "Remove elements from a list.",
                "1.0.0", "O(N+M)"));
        CommandRegistry.register(new CommandEntry(
                "lset", 4,
                Set.of("write", "denyoom"),
                1, 1, 1,
                Set.of("@write", "@list", "@slow"),
                "list",
                "Set the value of an element in a list by its index.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "ltrim", 4,
                Set.of("write"),
                1, 1, 1,
                Set.of("@write", "@list", "@slow"),
                "list",
                "Trim a list to the specified range.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "load-rdb", -2,
                Set.of("admin"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@slow"),
                "server",
                "Load an RDB file into Velo (Velo-specific).",
                "1.0.0", null));
    }

    /**
     * Creates a new L-group command handler.
     *
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public LGroup(String cmd, byte[][] data, ITcpSocket socket) {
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

        if ("lindex".equals(cmd) || "linsert".equals(cmd) || "llen".equals(cmd)) {
            if (data.length < 2) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            return slotWithKeyHashList;
        }

        if ("lmpop".equals(cmd)) {
            if (data.length < 4) {
                return slotWithKeyHashList;
            }
            int numKeys;
            try {
                numKeys = Integer.parseInt(new String(data[1]));
            } catch (NumberFormatException e) {
                return slotWithKeyHashList;
            }
            if (numKeys <= 0 || data.length < 2 + numKeys + 1) {
                return slotWithKeyHashList;
            }
            for (int i = 0; i < numKeys; i++) {
                slotWithKeyHashList.add(slot(data[2 + i], slotNumber));
            }
            return slotWithKeyHashList;
        }

        if ("lmove".equals(cmd)) {
            if (data.length != 5 && data.length != 6) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            slotWithKeyHashList.add(slot(data[2], slotNumber));
            return slotWithKeyHashList;
        }

        if ("lpop".equals(cmd) || "lpos".equals(cmd)
                || "lpush".equals(cmd) || "lpushx".equals(cmd)
                || "lrange".equals(cmd) || "lrem".equals(cmd)
                || "lset".equals(cmd) || "ltrim".equals(cmd)) {
            if (data.length < 2) {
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
    public CommandResult handle() {
        if ("lastsave".equals(cmd)) {
            // redis replies a unix timestamp in seconds, the internal timestamp is in milliseconds
            return new IntegerReply(BGroup.lastBgSaveMillis.get() / 1000);
        }

        if ("lindex".equals(cmd)) {
            return lindex();
        }

        if ("linsert".equals(cmd)) {
            return linsert();
        }

        if ("llen".equals(cmd)) {
            return llen();
        }

        if ("load-rdb".equals(cmd)) {
            try {
                return loadRdb();
            } catch (Exception e) {
                return new ErrorReply(e.getMessage());
            }
        }

        if ("lmpop".equals(cmd)) {
            return lmpop();
        }

        if ("lmove".equals(cmd)) {
            return lmove();
        }

        if ("lpop".equals(cmd)) {
            return lpop(true);
        }

        if ("lpos".equals(cmd)) {
            return lpos();
        }

        if ("lpush".equals(cmd)) {
            return lpush(true, false);
        }

        if ("lpushx".equals(cmd)) {
            return lpush(true, true);
        }

        if ("lrange".equals(cmd)) {
            return lrange();
        }

        if ("lrem".equals(cmd)) {
            return lrem();
        }

        if ("lset".equals(cmd)) {
            return lset();
        }

        if ("ltrim".equals(cmd)) {
            return ltrim();
        }

        // the command is not implemented, redis answers an unknown command error
        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    private Reply lindex() {
        if (data.length != 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        var indexBytes = data[2];

        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        // redis checks the key type before parsing the index
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash);
        if (cv != null && !cv.isList()) {
            return ErrorReply.WRONG_TYPE;
        }

        int index;
        try {
            index = Integer.parseInt(new String(indexBytes));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }
        if (index >= RedisList.LIST_MAX_SIZE) {
            return ErrorReply.LIST_SIZE_TO_LONG;
        }

        if (cv == null) {
            return NilReply.INSTANCE;
        }
        var encodedBytes = getValueBytesByCv(cv, slotWithKeyHash);

        var buffer = ByteBuffer.wrap(encodedBytes);
        var size = buffer.getShort();
        if (index >= size) {
            return NilReply.INSTANCE;
        }

        if (index < 0) {
            index = size + index;
        }
        if (index < 0) {
            return NilReply.INSTANCE;
        }

        final byte[][] returnBytesArray = new byte[1][];
        int finalIndex = index;
        RedisList.iterate(encodedBytes, true, (bytes, i) -> {
            if (i == finalIndex) {
                returnBytesArray[0] = bytes;
                return true;
            }
            return false;
        });

        return new BulkReply(returnBytesArray[0]);
    }

    private Reply addToList(byte[][] valueBytesArr, boolean addFirst,
                            boolean considerBeforeOrAfter, boolean isBefore, byte[] pivotBytes, RedisList rlAlreadyGet) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rl = rlAlreadyGet != null ? rlAlreadyGet : getRedisList(slotWithKeyHash);

        if (rl != null) {
            if (rl.size() >= RedisList.LIST_MAX_SIZE) {
                return ErrorReply.LIST_SIZE_TO_LONG;
            }
        } else {
            if (considerBeforeOrAfter) {
                return IntegerReply.REPLY_0;
            }

            rl = new RedisList();
        }

        if (considerBeforeOrAfter) {
            // find pivot index
            int pivotIndex = rl.indexOf(pivotBytes);
            if (pivotIndex == -1) {
                return new IntegerReply(-1);
            }

            // only one
            var valueBytes = valueBytesArr[0];
            rl.addAt(isBefore ? pivotIndex : pivotIndex + 1, valueBytes);
        } else {
            if (addFirst) {
                for (var valueBytes : valueBytesArr) {
                    rl.addFirst(valueBytes);
                }
            } else {
                for (var valueBytes : valueBytesArr) {
                    rl.addLast(valueBytes);
                }
            }
        }

        saveRedisList(rl, slotWithKeyHash, dictMap);
        return new IntegerReply(rl.size());
    }

    /**
     * Loads and decodes the {@link RedisList} stored for the given key.
     *
     * @param slotWithKeyHash the slot and key hash to look up
     * @param baseCommand     the base command providing storage access
     * @return the decoded RedisList, or null if the key does not exist
     */
    public static RedisList getRedisList(SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand) {
        return getRedisList(slotWithKeyHash, baseCommand.shardContext(slotWithKeyHash.slot()), ShardOpts.of(baseCommand));
    }

    /**
     * Loads and decodes the RedisList stored for the given key on the target worker.
     *
     * @param slotWithKeyHash the slot and key hash to look up
     * @param ctx             the target worker's context
     * @param opts            the origin's options
     * @return the decoded RedisList, or null if the key does not exist
     */
    public static RedisList getRedisList(SlotWithKeyHash slotWithKeyHash, ShardContext ctx, ShardOpts opts) {
        var encodedBytes = ShardStorage.get(ctx, opts, slotWithKeyHash, false,
                new Integer[]{CompressedValue.SP_TYPE_LIST});
        if (encodedBytes == null) {
            return null;
        }

        return RedisList.decode(encodedBytes);
    }

    static long saveRedisList(RedisList rl, SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand, DictMap dictMap) {
        return saveRedisList(rl, slotWithKeyHash, baseCommand, dictMap, CompressedValue.NO_EXPIRE);
    }

    /**
     * @param expireAt the absolute expire time in milliseconds, {@link CompressedValue#NO_EXPIRE} for no expire
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    static long saveRedisList(RedisList rl, SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand, DictMap dictMap,
                              long expireAt) {
        var lsn = saveRedisList(rl, slotWithKeyHash, baseCommand.shardContext(slotWithKeyHash.slot()),
                ShardOpts.of(baseCommand), dictMap, expireAt);
        baseCommand.recordWrite(slotWithKeyHash.slot(), lsn);
        return lsn;
    }

    static long saveRedisList(RedisList rl, SlotWithKeyHash slotWithKeyHash, ShardContext ctx, ShardOpts opts,
                              DictMap dictMap) {
        return saveRedisList(rl, slotWithKeyHash, ctx, opts, dictMap, CompressedValue.NO_EXPIRE);
    }

    /**
     * Saves a list on the target worker.
     *
     * @param expireAt the absolute expire time in milliseconds, {@link CompressedValue#NO_EXPIRE} for no expire
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    static long saveRedisList(RedisList rl, SlotWithKeyHash slotWithKeyHash, ShardContext ctx, ShardOpts opts,
                              DictMap dictMap, long expireAt) {
        if (rl.isEmpty()) {
            return ShardStorage.removeDelay(ctx, opts, slotWithKeyHash);
        }

        var keyPrefixOrSuffix = TrainSampleJob.keyPrefixOrSuffixGroup(slotWithKeyHash.rawKey());
        var preferDict = dictMap.getDict(keyPrefixOrSuffix);
        if (preferDict == null) {
            preferDict = Dict.SELF_ZSTD_DICT;
        }
        return ShardStorage.set(ctx, opts, rl.encode(preferDict), slotWithKeyHash, CompressedValue.SP_TYPE_LIST, expireAt, false);
    }

    private RedisList getRedisList(SlotWithKeyHash slotWithKeyHash) {
        return getRedisList(slotWithKeyHash, this);
    }

    private long saveRedisList(RedisList rl, SlotWithKeyHash slotWithKeyHash, DictMap dictMap) {
        return saveRedisList(rl, slotWithKeyHash, this, dictMap);
    }

    private Reply linsert() {
        if (data.length != 5) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        var beforeOrAfterBytes = data[2];
        var pivotBytes = data[3];
        var valueBytes = data[4];

        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        if (pivotBytes.length > CompressedValue.VALUE_MAX_LENGTH) {
            return ErrorReply.VALUE_TOO_LONG;
        }
        if (valueBytes.length > CompressedValue.VALUE_MAX_LENGTH) {
            return ErrorReply.VALUE_TOO_LONG;
        }

        var beforeOrAfter = new String(beforeOrAfterBytes).toLowerCase();
        boolean isBefore = "before".equals(beforeOrAfter);
        boolean isAfter = "after".equals(beforeOrAfter);
        if (!isBefore && !isAfter) {
            return ErrorReply.SYNTAX;
        }

        byte[][] valueBytesArr = {null};
        valueBytesArr[0] = valueBytes;
        return addToList(valueBytesArr, false, true, isBefore, pivotBytes, null);
    }

    private Reply llen() {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];

        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var encodedBytes = get(slotWithKeyHash, false, CompressedValue.SP_TYPE_LIST);
        if (encodedBytes == null) {
            return IntegerReply.REPLY_0;
        }

        var size = RedisList.getSizeWithoutDecode(encodedBytes);
        return new IntegerReply(size);
    }

    private CommandResult lmove() {
        return lmove(false);
    }

    CommandResult lmove(boolean isBlock) {
        if (!isBlock && data.length != 5) {
            return ErrorReply.FORMAT;
        }
        if (isBlock && data.length != 6) {
            return ErrorReply.FORMAT;
        }

        var srcKeyBytes = data[1];
        var dstKeyBytes = data[2];

        if (srcKeyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        if (dstKeyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var srcLeftOrRightBytes = data[3];
        var dstLeftOrRightBytes = data[4];

        var srcLeftOrRight = new String(srcLeftOrRightBytes).toLowerCase();
        boolean isSrcLeft = "left".equals(srcLeftOrRight);
        boolean isSrcRight = "right".equals(srcLeftOrRight);
        if (!isSrcLeft && !isSrcRight) {
            return ErrorReply.SYNTAX;
        }

        var dstLeftOrRight = new String(dstLeftOrRightBytes).toLowerCase();
        boolean isDstLeft = "left".equals(dstLeftOrRight);
        boolean isDstRight = "right".equals(dstLeftOrRight);
        if (!isDstLeft && !isDstRight) {
            return ErrorReply.SYNTAX;
        }

        var srcSlotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var dstSlotWithKeyHash = slotWithKeyHashListParsed.getLast();

        var rGroup = new RGroup(cmd, data, socket);
        rGroup.from(this);

        if (isBlock) {
            var timeoutBytes = data[5];
            double timeoutSeconds;
            try {
                timeoutSeconds = Double.parseDouble(new String(timeoutBytes));
            } catch (NumberFormatException e) {
                return new ErrorReply("timeout is not a float or out of range");
            }

            if (timeoutSeconds < 0) {
                return new ErrorReply("timeout is negative");
            }
            if (!Double.isFinite(timeoutSeconds)) {
                return new ErrorReply("timeout is not a float or out of range");
            }

            return rGroup.moveBlock(srcSlotWithKeyHash, dstSlotWithKeyHash, isSrcLeft, isDstLeft, timeoutSeconds);
        } else {
            return rGroup.move(srcSlotWithKeyHash, dstSlotWithKeyHash, isSrcLeft, isDstLeft);
        }
    }

    Reply lpop(boolean popFirst) {
        if (data.length != 2 && data.length != 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        var countBytes = data.length == 3 ? data[2] : null;

        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        boolean isWithCount = countBytes != null;
        int count = 1;
        if (countBytes != null) {
            try {
                count = Integer.parseInt(new String(countBytes));
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }
            if (count < 0) {
                return ErrorReply.RANGE_OUT_OF_INDEX;
            }
        }

        var isResp3 = SocketInspector.isResp3(socket);

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rl = getRedisList(slotWithKeyHash);
        if (rl == null || rl.isEmpty()) {
            if (isWithCount) {
                if (isResp3) {
                    return NilReply.INSTANCE;
                } else {
                    return NullArrayReply.INSTANCE;
                }
            } else {
                return NilReply.INSTANCE;
            }
        }

        if (count == 0) {
            return MultiBulkReply.EMPTY;
        }

        ArrayList<Reply> replies = new ArrayList<>();

        int min = Math.min(count, Math.max(1, rl.size()));
        for (int i = 0; i < min; i++) {
            if (popFirst) {
                replies.add(new BulkReply(rl.removeFirst()));
            } else {
                replies.add(new BulkReply(rl.removeLast()));
            }
        }

        saveRedisList(rl, slotWithKeyHash, dictMap);
        if (!isWithCount) {
            return replies.getFirst();
        }

        var arr = new Reply[replies.size()];
        replies.toArray(arr);
        return new MultiBulkReply(arr);
    }

    private Reply lmpopOneKey(SlotWithKeyHash slotWithKeyHash, byte[] keyBytes, boolean isLeft, int count) {
        var lsnSink = new AtomicLong();
        var reply = lmpopOneKey(shardContext(slotWithKeyHash.slot()), shardOpts(), slotWithKeyHash, keyBytes, isLeft,
                count, lsnSink);
        if (reply != null) {
            recordWrite(slotWithKeyHash.slot(), lsnSink.get());
        }
        return reply;
    }

    private static Reply lmpopOneKey(ShardContext ctx, ShardOpts opts, SlotWithKeyHash slotWithKeyHash,
                                     byte[] keyBytes, boolean isLeft, int count, AtomicLong lsnSink) {
        var cv = ShardStorage.getCv(ctx, opts, slotWithKeyHash, true);
        if (cv == null) {
            return null;
        }
        if (!cv.isList()) {
            return ErrorReply.WRONG_TYPE;
        }
        var rl = RedisList.decode(ShardStorage.getValueBytesByCv(ctx, opts, cv, slotWithKeyHash));
        if (rl.isEmpty()) {
            return null;
        }

        int min = Math.min(count, rl.size());
        var valueReplies = new Reply[min];
        for (int j = 0; j < min; j++) {
            valueReplies[j] = new BulkReply(isLeft ? rl.removeFirst() : rl.removeLast());
        }

        lsnSink.set(saveRedisList(rl, slotWithKeyHash, ctx, opts, DictMap.getInstance()));

        var keyReply = new BulkReply(keyBytes);
        var arr = new Reply[]{keyReply, new MultiBulkReply(valueReplies)};
        return new MultiBulkReply(arr);
    }

    private Promise<Reply> lmpopNextKeyAsync(int idx, List<SlotWithKeyHash> slots, byte[][] keyBytesArr,
                                             boolean isLeft, int count) {
        if (idx >= slots.size()) {
            return Promise.of(NilReply.INSTANCE);
        }
        var slotWithKeyHash = slots.get(idx);
        var keyBytes = keyBytesArr[idx];

        final ShardOpts opts = shardOpts();
        final var lsn = new AtomicLong();

        return SlotHub.invoke(slotWithKeyHash.slot(), servicesSnapshot(),
                        ctx -> lmpopOneKey(ctx, opts, slotWithKeyHash, keyBytes, isLeft, count, lsn))
                .then(reply -> {
                    if (reply != null) {
                        // before the reply is handed on: its completion publishes the attribution to the net worker
                        recordWrite(slotWithKeyHash.slot(), lsn.get());
                        return Promise.of(reply);
                    }
                    return lmpopNextKeyAsync(idx + 1, slots, keyBytesArr, isLeft, count);
                });
    }

    private CommandResult lmpop() {
        if (data.length < 4) {
            return ErrorReply.FORMAT;
        }

        int numKeys;
        try {
            numKeys = Integer.parseInt(new String(data[1]));
        } catch (NumberFormatException e) {
            return new ErrorReply("numkeys should be greater than 0");
        }
        if (numKeys <= 0) {
            return new ErrorReply("numkeys should be greater than 0");
        }
        if (data.length < 2 + numKeys + 1) {
            return ErrorReply.FORMAT;
        }

        boolean isLeft;
        var direction = new String(data[2 + numKeys]).toLowerCase();
        if ("left".equals(direction)) {
            isLeft = true;
        } else if ("right".equals(direction)) {
            isLeft = false;
        } else {
            return ErrorReply.SYNTAX;
        }

        int count = 1;
        if (data.length > 3 + numKeys) {
            if (data.length == 3 + numKeys + 2 && "count".equalsIgnoreCase(new String(data[3 + numKeys]))) {
                try {
                    count = Integer.parseInt(new String(data[4 + numKeys]));
                } catch (NumberFormatException e) {
                    return new ErrorReply("count should be greater than 0");
                }
                if (count <= 0) {
                    return new ErrorReply("count should be greater than 0");
                }
            } else {
                return ErrorReply.SYNTAX;
            }
        }

        for (int i = 0; i < numKeys; i++) {
            if (data[2 + i].length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
        }

        if (!isCrossRequestWorker) {
            for (int i = 0; i < numKeys; i++) {
                var r = lmpopOneKey(slotWithKeyHashListParsed.get(i), data[2 + i], isLeft, count);
                if (r != null) {
                    return r;
                }
            }
            return NilReply.INSTANCE;
        }

        // First key belongs to the current slot worker; check it synchronously before remote hops.
        var firstReply = lmpopOneKey(slotWithKeyHashListParsed.get(0), data[2], isLeft, count);
        if (firstReply != null) {
            return firstReply;
        }

        final var slots = List.copyOf(slotWithKeyHashListParsed);
        final var keyBytesArr = new byte[numKeys][];
        for (int i = 0; i < numKeys; i++) {
            keyBytesArr[i] = data[2 + i];
        }
        final boolean finalIsLeft = isLeft;
        final int finalCount = count;

        var asyncReply = new AsyncReply();
        lmpopNextKeyAsync(1, slots, keyBytesArr, finalIsLeft, finalCount).whenComplete((r, e) -> {
            if (e != null) {
                log.error("lmpop error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("lmpop", e));
                return;
            }
            asyncReply.complete(r != null ? r : NilReply.INSTANCE);
        });
        return asyncReply;
    }

    private Reply lpos() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        var valueBytes = data[2];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        if (valueBytes.length > CompressedValue.VALUE_MAX_LENGTH) {
            return ErrorReply.VALUE_TOO_LONG;
        }

        int rank = 1;
        int count = 1;
        boolean countProvided = false;
        // max compare times
        int maxlen = 0;
        for (int i = 3; i < data.length; i++) {
            String arg = new String(data[i]).toLowerCase();
            switch (arg) {
                case "rank" -> {
                    if (i + 1 >= data.length) {
                        return ErrorReply.SYNTAX;
                    }
                    try {
                        rank = Integer.parseInt(new String(data[i + 1]));
                    } catch (NumberFormatException e) {
                        return ErrorReply.INVALID_INTEGER;
                    }
                    if (rank == 0) {
                        return LPOS_RANK_ZERO;
                    }
                    i++; // skip the option value
                }
                case "count" -> {
                    if (i + 1 >= data.length) {
                        return ErrorReply.SYNTAX;
                    }
                    try {
                        count = Integer.parseInt(new String(data[i + 1]));
                    } catch (NumberFormatException e) {
                        return new ErrorReply("COUNT can't be negative");
                    }
                    if (count < 0) {
                        return new ErrorReply("COUNT can't be negative");
                    }
                    countProvided = true;
                    i++; // skip the option value
                }
                case "maxlen" -> {
                    if (i + 1 >= data.length) {
                        return ErrorReply.SYNTAX;
                    }
                    try {
                        maxlen = Integer.parseInt(new String(data[i + 1]));
                    } catch (NumberFormatException e) {
                        return new ErrorReply("MAXLEN can't be negative");
                    }
                    if (maxlen < 0) {
                        return new ErrorReply("MAXLEN can't be negative");
                    }
                    i++; // skip the option value
                }
                default -> {
                    // redis only accepts RANK, COUNT and MAXLEN
                    return ErrorReply.SYNTAX;
                }
            }
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rl = getRedisList(slotWithKeyHash);
        if (rl == null) {
            return countProvided ? MultiBulkReply.EMPTY : NilReply.INSTANCE;
        }

        var list = rl.getList();

        Iterator<byte[]> it;
        boolean isReverse = false;
        if (rank < 0) {
            rank = -rank;
            it = list.descendingIterator();
            isReverse = true;
        } else {
            it = list.iterator();
        }

        ArrayList<Integer> posList = new ArrayList<>();

        int i = 0;
        while (it.hasNext()) {
            if (maxlen != 0 && i >= maxlen) {
                break;
            }

            var e = it.next();
            if (Arrays.equals(e, valueBytes)) {
                if (rank <= 1) {
                    posList.add(i);
                    if (count != 0) {
                        if (count <= posList.size()) {
                            break;
                        }
                    }
                }
                rank--;
            }
            i++;
        }

        if (posList.isEmpty()) {
            if (countProvided) {
                return MultiBulkReply.EMPTY;
            } else {
                return NilReply.INSTANCE;
            }
        }

        int maxIndex = rl.size() - 1;

        if (!countProvided) {
            var pos = posList.getFirst();
            if (isReverse) {
                return new IntegerReply(maxIndex - pos);
            } else {
                return new IntegerReply(pos);
            }
        }

        Reply[] arr = new Reply[posList.size()];
        for (int j = 0; j < posList.size(); j++) {
            var pos = posList.get(j);
            arr[j] = isReverse ? new IntegerReply(maxIndex - pos) : new IntegerReply(pos);
        }
        return new MultiBulkReply(arr);
    }

    Reply lpush(boolean addFirst, boolean needKeyExist) {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        byte[][] valueBytesArr = new byte[data.length - 2][];
        for (int i = 2; i < data.length; i++) {
            var elementValueBytes = data[i];
            valueBytesArr[i - 2] = elementValueBytes;

            if (elementValueBytes.length > CompressedValue.VALUE_MAX_LENGTH) {
                return ErrorReply.VALUE_TOO_LONG;
            }
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        RedisList rlAlreadyGet = null;

        var key = Wal.keyString(keyBytes);
        if (needKeyExist) {
            // lpushx / rpushx push only if the key exists. A client blocked on the key does
            // not make it exist, redis answers 0 and creates nothing, so the check must run
            // before the blocking list delivery hands the value over.
            rlAlreadyGet = getRedisList(slotWithKeyHash);
            if (rlAlreadyGet == null) {
                return IntegerReply.REPLY_0;
            }
        }
        var afterPopValueBytesArray = BlockingList.setReplyIfBlockingListExist(key, addFirst, valueBytesArr, this);
        // no blocking for this key
        if (afterPopValueBytesArray == null) {
            return addToList(valueBytesArr, addFirst, false, false, null, rlAlreadyGet);
        }

        // all elements are popped, need to add to list
        if (afterPopValueBytesArray.length == 0) {
            // no need to add to list
            var rl = rlAlreadyGet != null ? rlAlreadyGet : getRedisList(slotWithKeyHash);
            if (rl == null || rl.isEmpty()) {
                return IntegerReply.REPLY_1;
            } else {
                return new IntegerReply(rl.size() + 1);
            }
        }

        var reply = addToList(afterPopValueBytesArray, addFirst, false, false, null, rlAlreadyGet);
        if (reply instanceof IntegerReply) {
            return new IntegerReply(((IntegerReply) reply).getInteger() + (valueBytesArr.length - afterPopValueBytesArray.length));
        } else {
            return reply;
        }
    }

    private Reply lrange() {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        int start;
        int end;
        try {
            start = Integer.parseInt(new String(data[2]));
            end = Integer.parseInt(new String(data[3]));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var encodedBytes = get(slotWithKeyHash, false, CompressedValue.SP_TYPE_LIST);
        if (encodedBytes == null) {
            return MultiBulkReply.EMPTY;
        }

        var buffer = ByteBuffer.wrap(encodedBytes);
        var size = buffer.getShort();

        var startEnd = IndexStartEndReset.reset(start, end, size);
        if (!startEnd.valid()) {
            return MultiBulkReply.EMPTY;
        }

        var replies = new Reply[startEnd.end() - startEnd.start() + 1];
        RedisList.iterate(encodedBytes, true, (bytes, i) -> {
            if (i > startEnd.end()) {
                return true;
            }

            if (i >= startEnd.start()) {
                // fix: use normalized startEnd.start() instead of raw start which can be negative.
                // e.g. LRANGE key -3 -1 with 5 elements: start=-3, startEnd.start()=2,
                // so at i=2 the index should be 0, not 2-(-3)=5 which is out of bounds.
                replies[i - startEnd.start()] = new BulkReply(bytes);
            }
            return false;
        });

        return new MultiBulkReply(replies);
    }

    private Reply lrem() {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        var countBytes = data[2];
        var valueBytes = data[3];

        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        if (valueBytes.length > CompressedValue.VALUE_MAX_LENGTH) {
            return ErrorReply.VALUE_TOO_LONG;
        }

        int count;
        try {
            count = Integer.parseInt(new String(countBytes));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rl = getRedisList(slotWithKeyHash);
        if (rl == null) {
            return IntegerReply.REPLY_0;
        }

        var list = rl.getList();
        var it = count < 0 ? list.descendingIterator() : list.iterator();

        int absCount = count < 0 ? -count : count;
        int removed = 0;

        while (it.hasNext()) {
            var e = it.next();
            if (Arrays.equals(e, valueBytes)) {
                it.remove();
                removed++;
                if (count != 0) {
                    if (removed >= absCount) {
                        break;
                    }
                }
            }
        }

        if (removed > 0) {
            saveRedisList(rl, slotWithKeyHash, dictMap);
        }
        return new IntegerReply(removed);
    }

    private Reply lset() {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        var indexBytes = data[2];
        var valueBytes = data[3];

        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        if (valueBytes.length > CompressedValue.VALUE_MAX_LENGTH) {
            return ErrorReply.VALUE_TOO_LONG;
        }

        int index;
        try {
            index = Integer.parseInt(new String(indexBytes));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }

        if (index >= RedisList.LIST_MAX_SIZE) {
            return ErrorReply.LIST_SIZE_TO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rl = getRedisList(slotWithKeyHash);
        if (rl == null) {
            return ErrorReply.NO_SUCH_KEY;
        }

        int size = rl.size();
        if (index < 0) {
            index = size + index;
        }

        if (index < 0 || index >= size) {
            return ErrorReply.INDEX_OUT_OF_RANGE;
        }

        var valueBytesOld = rl.get(index);
        rl.setAt(index, valueBytes);

        if (!Arrays.equals(valueBytesOld, valueBytes)) {
            saveRedisList(rl, slotWithKeyHash, dictMap);
        }
        return OKReply.INSTANCE;
    }

    private Reply ltrim() {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        int start;
        int end;
        try {
            start = Integer.parseInt(new String(data[2]));
            end = Integer.parseInt(new String(data[3]));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rl = getRedisList(slotWithKeyHash);
        if (rl == null) {
            // or ErrorReply.NO_SUCH_KEY
            return OKReply.INSTANCE;
        }

        int size = rl.size();
        // a negative end index is relative to the end of the list, redis normalizes it
        // before the range is checked, otherwise the range looks empty and the list is dropped
        if (end < 0) {
            end = size + end;
        }
        if (start > size || start > end) {
            removeDelay(slotWithKeyHash);
            return OKReply.INSTANCE;
        }

        var startEnd = IndexStartEndReset.reset(start, end, size);
        if (!startEnd.valid()) {
            // redis: an empty range empties the list, the reply is still OK
            removeDelay(slotWithKeyHash);
            return OKReply.INSTANCE;
        }

        // keep index from start to stop
        var list = rl.getList();
        var it = list.iterator();
        int i = 0;
        while (it.hasNext()) {
            it.next();
            if (i < startEnd.start()) {
                it.remove();
            }
            if (i > startEnd.end()) {
                it.remove();
            }
            i++;
        }

        saveRedisList(rl, slotWithKeyHash, dictMap);
        return OKReply.INSTANCE;
    }

    private static final AtomicInteger LOAD_RDB_THREAD_SEQ = new AtomicInteger();

    /**
     * One thread for every load, so rdb loads run one after another: their writes are bounded by the slot owners'
     * throughput anyway, and parallel loads would only multiply the writes in flight and let two files race on
     * the same keys. A load submitted while another one runs waits here and replies once it ran. The parse waits
     * for the writes it hands off, window by window, so it must never run on a slot worker. Daemon thread, so a
     * load still running at shutdown does not hold the JVM.
     */
    private static final ExecutorService LOAD_RDB_EXECUTOR = Executors.newSingleThreadExecutor(r -> {
        var thread = new Thread(r, "load-rdb-" + LOAD_RDB_THREAD_SEQ.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    });

    CommandResult loadRdb() throws IOException {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var filePathBytes = data[1];
        var filePath = new String(filePathBytes);
        if (!filePath.startsWith("/") || !filePath.endsWith(".rdb")) {
            return ErrorReply.INVALID_FILE;
        }

        var file = new File(filePath);
        if (!file.exists()) {
            return ErrorReply.NO_SUCH_FILE;
        }

        // the listener snapshots this command's services and options here, on the thread running the command
        var eventListener = new MyRDBVisitorEventListener(this);
        if (isAnySlotWorkerBound()) {
            var asyncReply = new AsyncReply();
            LOAD_RDB_EXECUTOR.execute(() -> {
                try {
                    asyncReply.complete(parseRdb(file, filePath, eventListener));
                } catch (Exception e) {
                    // the same error reply the synchronous path of handle() builds for a failed parse
                    asyncReply.complete(new ErrorReply(e.getMessage()));
                }
            });
            return asyncReply;
        }
        // no slot worker is bound (unit-test mode): every write runs inline, so the parse stays on this thread
        return parseRdb(file, filePath, eventListener);
    }

    /**
     * Whether a slot is bound to a slot worker event loop. The parse waits for the writes it hands off as soon
     * as that is the case, which must not happen on a slot worker; without a bound loop every write is inline.
     *
     * @return true when the rdb parse has to run on its own thread
     */
    private boolean isAnySlotWorkerBound() {
        for (var oneSlot : localPersist.initializedOneSlots()) {
            if (oneSlot.getSlotWorkerEventloop() != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Parses the rdb and waits until every write it handed off completed, then attributes the writes to this
     * command's request. Runs on the calling thread, or on a load-rdb thread when slot workers are bound.
     *
     * @param file          the rdb file
     * @param filePath      the rdb file path, for the log
     * @param eventListener the listener that hands the parsed keys off to the slot owners
     * @return the number of loaded keys, or the error of the parse or of a write
     * @throws IOException if the rdb cannot be read
     */
    Reply parseRdb(File file, String filePath, MyRDBVisitorEventListener eventListener) throws IOException {
        var r = new RedisRdbReplicator(file, Configuration.defaultSetting());
        // A listener exception does not abort r.open(): the replicator hands it to its exception listeners and
        // keeps parsing, so the first one is recorded here and reported instead of a count that is too small.
        final var parseFailure = new AtomicReference<Throwable>();
        r.addExceptionListener((replicator, e, event) -> parseFailure.compareAndSet(null, e));
        try {
            r.setRdbVisitor(new ValueIterableRdbVisitor(r));

            // the listener accumulates the consecutive batches of one list key or split hash key and saves it on the last batch
            final int batchSize = 10_000;
            r.addEventListener(new ValueIterableEventListener(batchSize, eventListener));
            r.open();
        } finally {
            r.close();
        }

        // after every handed-off write completed, also when the parse failed, so an error never overtakes a write
        var failure = parseFailure.get();
        if (failure == null) {
            failure = eventListener.awaitPendingWrites();
        }
        if (failure != null) {
            log.error("Load rdb {} failed", filePath, failure);
            return writeFailedReply(failure);
        }

        // before the reply completes: the completion publishes the attributions to the net worker. One attribution
        // per written slot carries its highest LSN; the net worker merges a slot's attributions with max anyway.
        for (var entry : eventListener.maxLsnBySlot().entrySet()) {
            recordWrite(entry.getKey(), entry.getValue());
        }

        log.warn("Load rdb {}, skip key count={}, update key count={}", filePath,
                eventListener.skipKeyCount, eventListener.updateKeyCount);
        return new IntegerReply(eventListener.updateKeyCount);
    }

    /**
     * Maps a failed write on a slot owner, or a failure of the rdb parse thread, to the load-rdb error reply. A
     * readonly owner replies the standard READONLY error, anything else is reported instead of swallowed.
     *
     * @param e the exception of the failed write or of the parse
     * @return the error reply
     */
    static Reply writeFailedReply(@NotNull Throwable e) {
        if (e instanceof ReadonlyException || e.getCause() instanceof ReadonlyException) {
            return ErrorReply.READONLY;
        }
        var message = e.getMessage() == null ? e.toString() : e.getMessage();
        return new ErrorReply(message);
    }
}
