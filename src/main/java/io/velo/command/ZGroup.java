package io.velo.command;

import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.promise.Promise;
import io.activej.promise.Promises;
import io.velo.BaseCommand;
import io.velo.CompressedValue;
import io.velo.Dict;
import io.velo.DictMap;
import io.velo.TrainSampleJob;
import io.velo.TypeMismatchException;
import io.velo.ShardContext;
import io.velo.ShardOpts;
import io.velo.ShardStorage;
import io.velo.SlotHub;
import io.velo.Utils;
import io.velo.persist.KeyLoader;
import io.velo.persist.ReadonlyException;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;
import io.velo.reply.MultiBulkReply;
import io.velo.reply.NilReply;
import io.velo.reply.Reply;
import io.velo.type.RedisHashKeys;
import io.velo.type.RedisZSet;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Set;

/**
 * Handles Redis commands starting with letter 'Z'.
 * This includes commands like ZADD, ZCARD, ZCOUNT, ZRANGE.
 */
public class ZGroup extends BaseCommand {
    static {
        CommandRegistry.register(new CommandEntry(
                "zadd", -4,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@sortedset", "@fast"),
                "sorted_set",
                "Add one or more members to a sorted set, or update existing members' scores.",
                "1.2.0", "O(log(N)) for each item added"));
        CommandRegistry.register(new CommandEntry(
                "zcard", 2,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@fast"),
                "sorted_set",
                "Count the number of members in a sorted set.",
                "1.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "zcount", 4,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@fast"),
                "sorted_set",
                "Count the members in a sorted set with scores within the given values.",
                "2.0.0", "O(log(N))"));
        CommandRegistry.register(new CommandEntry(
                "zdiff", -3,
                Set.of("readonly", "movablekeys"),
                0, 0, 0,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Subtract multiple sorted sets.",
                "6.2.0", "O(L+(N-K)log(N))"));
        CommandRegistry.register(new CommandEntry(
                "zdiffstore", -4,
                Set.of("write", "denyoom", "movablekeys"),
                0, 0, 0,
                Set.of("@write", "@sortedset", "@slow"),
                "sorted_set",
                "Subtract multiple sorted sets and store the resulting sorted set in a key.",
                "6.2.0", "O(L+(N-K)log(N))"));
        CommandRegistry.register(new CommandEntry(
                "zincrby", 4,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@sortedset", "@fast"),
                "sorted_set",
                "Increment the score of a member in a sorted set.",
                "1.2.0", "O(log(N))"));
        CommandRegistry.register(new CommandEntry(
                "zinter", -3,
                Set.of("readonly", "movablekeys"),
                0, 0, 0,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Intersect multiple sorted sets.",
                "6.2.0", "O(N*K)+O(M*log(M))"));
        CommandRegistry.register(new CommandEntry(
                "zintercard", -3,
                Set.of("readonly", "movablekeys"),
                0, 0, 0,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Intersect multiple sorted sets and return the cardinality of the result.",
                "7.0.0", "O(N*K)"));
        CommandRegistry.register(new CommandEntry(
                "zinterstore", -4,
                Set.of("write", "denyoom", "movablekeys"),
                0, 0, 0,
                Set.of("@write", "@sortedset", "@slow"),
                "sorted_set",
                "Intersect multiple sorted sets and store the resulting sorted set in a new key.",
                "2.0.0", "O(N*K)+O(M*log(M))"));
        CommandRegistry.register(new CommandEntry(
                "zlexcount", 4,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@fast"),
                "sorted_set",
                "Count the number of members in a sorted set between a given lexicographical range.",
                "2.8.9", "O(log(N))"));
        CommandRegistry.register(new CommandEntry(
                "zmpop", -4,
                Set.of("write", "movablekeys"),
                0, 0, 0,
                Set.of("@write", "@sortedset", "@slow"),
                "sorted_set",
                "Pop members from one or more sorted sets.",
                "7.0.0", "O(K)+O(M*log(N))"));
        CommandRegistry.register(new CommandEntry(
                "zmscore", -3,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@fast"),
                "sorted_set",
                "Get the score of one or more members in a sorted set.",
                "6.2.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "zpopmax", -2,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@sortedset", "@fast"),
                "sorted_set",
                "Remove and return members with the highest scores in a sorted set.",
                "5.0.0", "O(log(N)*M)"));
        CommandRegistry.register(new CommandEntry(
                "zpopmin", -2,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@sortedset", "@fast"),
                "sorted_set",
                "Remove and return members with the lowest scores in a sorted set.",
                "5.0.0", "O(log(N)*M)"));
        CommandRegistry.register(new CommandEntry(
                "zrandmember", -2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Get one or multiple random elements from a sorted set.",
                "6.2.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "zrange", -4,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Return a range of members in a sorted set.",
                "1.2.0", "O(log(N)+M)"));
        CommandRegistry.register(new CommandEntry(
                "zrangebylex", -4,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Return a range of members in a sorted set, by lexicographical range.",
                "2.8.9", "O(log(N)+M)"));
        CommandRegistry.register(new CommandEntry(
                "zrangebyscore", -4,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Return a range of members in a sorted set, by score.",
                "1.0.5", "O(log(N)+M)"));
        CommandRegistry.register(new CommandEntry(
                "zrangestore", -5,
                Set.of("write", "denyoom"),
                1, 2, 1,
                Set.of("@write", "@sortedset", "@slow"),
                "sorted_set",
                "Store a range of members from sorted set into another key.",
                "6.2.0", "O(log(N)+M)"));
        CommandRegistry.register(new CommandEntry(
                "zrank", -3,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@fast"),
                "sorted_set",
                "Determine the index of a member in a sorted set.",
                "2.0.0", "O(log(N))"));
        CommandRegistry.register(new CommandEntry(
                "zrem", -3,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@sortedset", "@fast"),
                "sorted_set",
                "Remove one or more members from a sorted set.",
                "1.2.0", "O(M*log(N))"));
        CommandRegistry.register(new CommandEntry(
                "zremrangebylex", 4,
                Set.of("write"),
                1, 1, 1,
                Set.of("@write", "@sortedset", "@slow"),
                "sorted_set",
                "Remove all members in a sorted set between the given lexicographical range.",
                "2.8.9", "O(log(N)+M)"));
        CommandRegistry.register(new CommandEntry(
                "zremrangebyrank", 4,
                Set.of("write"),
                1, 1, 1,
                Set.of("@write", "@sortedset", "@slow"),
                "sorted_set",
                "Remove all members in a sorted set within the given indexes.",
                "2.0.0", "O(log(N)+M)"));
        CommandRegistry.register(new CommandEntry(
                "zremrangebyscore", 4,
                Set.of("write"),
                1, 1, 1,
                Set.of("@write", "@sortedset", "@slow"),
                "sorted_set",
                "Remove all members in a sorted set within the given scores.",
                "1.2.0", "O(log(N)+M)"));
        CommandRegistry.register(new CommandEntry(
                "zrevrange", -4,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Return a range of members in a sorted set, by index, with scores ordered from high to low.",
                "1.2.0", "O(log(N)+M)"));
        CommandRegistry.register(new CommandEntry(
                "zrevrangebylex", -4,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Return a range of members in a sorted set, by lexicographical range ordered from high to low.",
                "2.8.9", "O(log(N)+M)"));
        CommandRegistry.register(new CommandEntry(
                "zrevrangebyscore", -4,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Return a range of members in a sorted set, by score, with scores ordered from high to low.",
                "2.2.0", "O(log(N)+M)"));
        CommandRegistry.register(new CommandEntry(
                "zrevrank", -3,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@fast"),
                "sorted_set",
                "Determine the index of a member in a sorted set, with scores ordered from high to low.",
                "2.0.0", "O(log(N))"));
        CommandRegistry.register(new CommandEntry(
                "zscan", -3,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Incrementally iterate sorted sets elements and associated scores.",
                "2.8.0", "O(1) for every call"));
        CommandRegistry.register(new CommandEntry(
                "zscore", 3,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@sortedset", "@fast"),
                "sorted_set",
                "Get the score of a member in a sorted set.",
                "1.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "zunion", -3,
                Set.of("readonly", "movablekeys"),
                0, 0, 0,
                Set.of("@read", "@sortedset", "@slow"),
                "sorted_set",
                "Add multiple sorted sets.",
                "6.2.0", "O(N)+O(M*log(M))"));
        CommandRegistry.register(new CommandEntry(
                "zunionstore", -4,
                Set.of("write", "denyoom", "movablekeys"),
                0, 0, 0,
                Set.of("@write", "@sortedset", "@slow"),
                "sorted_set",
                "Add multiple sorted sets and store the resulting sorted set in a new key.",
                "2.0.0", "O(N)+O(M log(M))"));
    }

    /**
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public ZGroup(String cmd, byte[][] data, ITcpSocket socket) {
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

        if ("zadd".equals(cmd) || "zcard".equals(cmd) || "zcount".equals(cmd)
                || "zincrby".equals(cmd)
                || "zlexcount".equals(cmd) || "zmscore".equals(cmd)
                || "zpopmax".equals(cmd) || "zpopmin".equals(cmd)
                || "zrandmember".equals(cmd)
                || "zrange".equals(cmd) || "zrangebylex".equals(cmd) || "zrangebyscore".equals(cmd)
                || "zrank".equals(cmd)
                || "zrem".equals(cmd) || "zremrangebylex".equals(cmd) || "zremrangebyrank".equals(cmd) || "zremrangebyscore".equals(cmd)
                || "zrevrange".equals(cmd) || "zrevrangebylex".equals(cmd) || "zrevrangebyscore".equals(cmd) || "zrevrank".equals(cmd)
                || "zscore".equals(cmd) || "zscan".equals(cmd)) {
            if (data.length < 2) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            return slotWithKeyHashList;
        }

        if ("zdiff".equals(cmd) || "zinter".equals(cmd) || "zintercard".equals(cmd) || "zunion".equals(cmd)) {
            // cmd + numkeys + one key
            if (data.length < 3) {
                return slotWithKeyHashList;
            }

            var numKeysBytes = data[1];
            int numKeys;
            try {
                numKeys = Integer.parseInt(new String(numKeysBytes));
            } catch (NumberFormatException e) {
                return slotWithKeyHashList;
//                throw new ErrorReplyException(ErrorReply.INVALID_INTEGER.getMessage());
            }

            if (numKeys < 1) {
                return slotWithKeyHashList;
//                throw new ErrorReplyException(ErrorReply.INVALID_INTEGER.getMessage());
            }

            if (data.length < numKeys + 2) {
                return slotWithKeyHashList;
//                throw new ErrorReplyException(ErrorReply.SYNTAX.getMessage());
            }

            for (int i = 2; i < numKeys + 2; i++) {
                var keyBytes = data[i];
                var slotWithKeyHash = slot(keyBytes, slotNumber);
                slotWithKeyHashList.add(slotWithKeyHash);
            }
            return slotWithKeyHashList;
        }

        if ("zdiffstore".equals(cmd) || "zinterstore".equals(cmd) || "zunionstore".equals(cmd)) {
            // cmd + dst key + numkeys + one key
            if (data.length < 4) {
                return slotWithKeyHashList;
            }

            // reuse zdiff method, need to keep the order, exclude dst key
//            var dstKeyBytes = data[1];
//            var dstSlotWithKeyHash = slot(dstKeyBytes, slotNumber);
//            slotWithKeyHashList.add(dstSlotWithKeyHash);

            var numKeysBytes = data[2];
            int numKeys;
            try {
                numKeys = Integer.parseInt(new String(numKeysBytes));
            } catch (NumberFormatException e) {
                return slotWithKeyHashList;
//                throw new ErrorReplyException(ErrorReply.INVALID_INTEGER.getMessage());
            }

            if (numKeys < 1) {
                return slotWithKeyHashList;
//                throw new ErrorReplyException(ErrorReply.INVALID_INTEGER.getMessage());
            }

            if (data.length < numKeys + 3) {
                return slotWithKeyHashList;
//                throw new ErrorReplyException(ErrorReply.SYNTAX.getMessage());
            }

            for (int i = 3; i < numKeys + 3; i++) {
                var keyBytes = data[i];
                var slotWithKeyHash = slot(keyBytes, slotNumber);
                slotWithKeyHashList.add(slotWithKeyHash);
            }
            return slotWithKeyHashList;
        }

        if ("zmpop".equals(cmd)) {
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

        if ("zrangestore".equals(cmd)) {
            if (data.length < 5) {
                return slotWithKeyHashList;
            }

            // dst first, src last
            var dstKeyBytes = data[1];
            var srcKeyBytes = data[2];
            var s1 = slot(srcKeyBytes, slotNumber);
            var s2 = slot(dstKeyBytes, slotNumber);
            // add s1 first, important!!!
            // so can reuse zrange method
            slotWithKeyHashList.add(s1);
            slotWithKeyHashList.add(s2);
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
        // sorted set group
        // like set group in SGroup
        if ("zadd".equals(cmd)) {
            return zadd();
        }

        if ("zcard".equals(cmd)) {
            return zcard();
        }

        if ("zcount".equals(cmd)) {
            return zcount(false);
        }

        if ("zdiff".equals(cmd)) {
            return zdiff(data, false, false, null);
        }

        if ("zdiffstore".equals(cmd)) {
            return zdiffstore(false, false);
        }

        if ("zincrby".equals(cmd)) {
            return zincrby();
        }

        if ("zinter".equals(cmd)) {
            return zdiff(data, true, false, null);
        }

        if ("zintercard".equals(cmd)) {
            return zintercard();
        }

        if ("zinterstore".equals(cmd)) {
            return zdiffstore(true, false);
        }

        if ("zlexcount".equals(cmd)) {
            return zcount(true);
        }

        if ("zmpop".equals(cmd)) {
            return zmpop();
        }

        if ("zmscore".equals(cmd)) {
            return zmscore();
        }

        if ("zpopmax".equals(cmd)) {
            return zpopmax(false);
        }

        if ("zpopmin".equals(cmd)) {
            return zpopmax(true);
        }

        if ("zrandmember".equals(cmd)) {
            return zrandmember();
        }

        if ("zrange".equals(cmd)) {
            return zrange(data);
        }

        if ("zrangebylex".equals(cmd)) {
            if (data.length != 4 && data.length != 7) {
                return ErrorReply.FORMAT;
            }

            var dd = new byte[data.length + 1][];
            dd[0] = data[0];
            dd[1] = data[1];
            dd[2] = data[2];
            dd[3] = data[3];

            dd[4] = "bylex".getBytes();
            System.arraycopy(data, 4, dd, 5, data.length - 4);

            return zrange(dd);
        }

        if ("zrangebyscore".equals(cmd)) {
            if (data.length < 4) {
                return ErrorReply.FORMAT;
            }

            var dd = new byte[data.length + 1][];
            dd[0] = data[0];
            dd[1] = data[1];
            dd[2] = data[2];
            dd[3] = data[3];

            dd[4] = "byscore".getBytes();
            System.arraycopy(data, 4, dd, 5, data.length - 4);

            return zrange(dd);
        }

        if ("zrangestore".equals(cmd)) {
            if (data.length < 5) {
                return ErrorReply.FORMAT;
            }

            var dd = new byte[data.length - 1][];
            dd[0] = data[0];
            dd[1] = data[2];
            dd[2] = data[3];
            dd[3] = data[4];
            System.arraycopy(data, 5, dd, 4, data.length - 5);

            var dstKeyBytes = data[1];
            if (dstKeyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            return zrange(dd, new String(dstKeyBytes));
        }

        if ("zrank".equals(cmd)) {
            return zrank(false);
        }

        if ("zrem".equals(cmd)) {
            return zrem();
        }

        if ("zremrangebylex".equals(cmd)) {
            return zremrangebyscore(false, true, false);
        }

        if ("zremrangebyrank".equals(cmd)) {
            return zremrangebyscore(false, false, true);
        }

        if ("zremrangebyscore".equals(cmd)) {
            return zremrangebyscore(true, false, false);
        }

        if ("zrevrange".equals(cmd)) {
            if (data.length < 4) {
                return ErrorReply.FORMAT;
            }

            var dd = new byte[data.length + 1][];
            dd[0] = data[0];
            dd[1] = data[1];
            dd[2] = data[2];
            dd[3] = data[3];

            dd[4] = "rev".getBytes();
            System.arraycopy(data, 4, dd, 5, data.length - 4);

            return zrange(dd);
        }

        if ("zrevrangebylex".equals(cmd)) {
            if (data.length < 4) {
                return ErrorReply.FORMAT;
            }

            var dd = new byte[data.length + 2][];
            dd[0] = data[0];
            dd[1] = data[1];
            dd[2] = data[2];
            dd[3] = data[3];

            dd[4] = "rev".getBytes();
            dd[5] = "bylex".getBytes();
            System.arraycopy(data, 4, dd, 6, data.length - 4);

            return zrange(dd);
        }

        if ("zrevrangebyscore".equals(cmd)) {
            if (data.length < 4) {
                return ErrorReply.FORMAT;
            }

            var dd = new byte[data.length + 2][];
            dd[0] = data[0];
            dd[1] = data[1];
            dd[2] = data[2];
            dd[3] = data[3];

            dd[4] = "rev".getBytes();
            dd[5] = "byscore".getBytes();
            System.arraycopy(data, 4, dd, 6, data.length - 4);

            return zrange(dd);
        }

        if ("zrevrank".equals(cmd)) {
            return zrank(true);
        }

        if ("zscore".equals(cmd)) {
            return zscore();
        }

        if ("zscan".equals(cmd)) {
            return zscan();
        }

        if ("zunion".equals(cmd)) {
            return zdiff(data, false, true, null);
        }

        if ("zunionstore".equals(cmd)) {
            return zdiffstore(false, true);
        }

        // the command is not implemented, redis answers an unknown command error
        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    /**
     * Loads and decodes the {@link RedisZSet} stored for the given key.
     *
     * @param slotWithKeyHash the slot and key hash to look up
     * @param baseCommand     the base command providing storage access
     * @return the decoded RedisZSet, or null if the key does not exist
     */
    static RedisZSet getRedisZSet(SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand) {
        return getRedisZSet(slotWithKeyHash, baseCommand.shardContext(slotWithKeyHash.slot()), ShardOpts.of(baseCommand));
    }

    /**
     * Loads and decodes the sorted set stored for the given key on the target worker.
     *
     * @param slotWithKeyHash the slot and key hash to look up
     * @param ctx             the target worker's context
     * @param opts            the origin's options
     * @return the decoded RedisZSet, or null if the key does not exist
     */
    static RedisZSet getRedisZSet(SlotWithKeyHash slotWithKeyHash, ShardContext ctx, ShardOpts opts) {
        var encodedBytes = ShardStorage.get(ctx, opts, slotWithKeyHash, false,
                new Integer[]{CompressedValue.SP_TYPE_ZSET});
        if (encodedBytes == null) {
            return null;
        }

        return RedisZSet.decode(encodedBytes);
    }

    private RedisZSet getRedisZSet(SlotWithKeyHash slotWithKeyHash) {
        return getRedisZSet(slotWithKeyHash, this);
    }

    /**
     * Loads the sorted set of the given key, a set is accepted as well and every member gets the
     * score 1.0, same as redis for the zset family commands (ZUNION, ZINTER, ZDIFF and the store
     * variants).
     * <p>
     * The compressed value is read once, the value bytes are taken from it, so the key is not read
     * twice.
     *
     * @param slotWithKeyHash the slot and key hash to look up
     * @param baseCommand     the base command providing storage access
     * @return the decoded RedisZSet, or null if the key does not exist
     */
    static RedisZSet getRedisZSetOrSet(SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand) {
        return getRedisZSetOrSet(slotWithKeyHash, baseCommand.shardContext(slotWithKeyHash.slot()), ShardOpts.of(baseCommand));
    }

    /**
     * Loads the sorted set (or set) stored for the given key on the target worker.
     *
     * @param slotWithKeyHash the slot and key hash to look up
     * @param ctx             the target worker's context
     * @param opts            the origin's options
     * @return the decoded RedisZSet, or null if the key does not exist
     */
    static RedisZSet getRedisZSetOrSet(SlotWithKeyHash slotWithKeyHash, ShardContext ctx, ShardOpts opts) {
        var cv = ShardStorage.getCv(ctx, opts, slotWithKeyHash, true);
        if (cv == null) {
            return null;
        }
        if (!cv.isZSet() && !cv.isSet()) {
            // any other type is a wrong type error, same as redis
            throw new TypeMismatchException("Expect sp type array=[-8192, -4096], but got sp type=" + cv.getDictSeqOrSpType());
        }

        var valueBytes = ShardStorage.getValueBytesByCv(ctx, opts, cv, slotWithKeyHash);
        if (cv.isZSet()) {
            return RedisZSet.decode(valueBytes);
        }

        var rhk = RedisHashKeys.decode(valueBytes);
        var rz = new RedisZSet();
        for (var member : rhk.getSet()) {
            rz.add(1.0, member);
        }
        return rz;
    }

    static long saveRedisZSet(RedisZSet rz, SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand, DictMap dictMap) {
        return saveRedisZSet(rz, slotWithKeyHash, baseCommand, dictMap, CompressedValue.NO_EXPIRE);
    }

    /**
     * @param expireAt the absolute expire time in milliseconds, {@link CompressedValue#NO_EXPIRE} for no expire
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    static long saveRedisZSet(RedisZSet rz, SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand, DictMap dictMap,
                              long expireAt) {
        var lsn = saveRedisZSet(rz, slotWithKeyHash, baseCommand.shardContext(slotWithKeyHash.slot()),
                ShardOpts.of(baseCommand), dictMap, expireAt);
        baseCommand.recordWrite(slotWithKeyHash.slot(), lsn);
        return lsn;
    }

    static long saveRedisZSet(RedisZSet rz, SlotWithKeyHash slotWithKeyHash, ShardContext ctx, ShardOpts opts,
                              DictMap dictMap) {
        return saveRedisZSet(rz, slotWithKeyHash, ctx, opts, dictMap, CompressedValue.NO_EXPIRE);
    }

    /**
     * Saves a sorted set on the target worker and wakes the blocking clients waiting on the key.
     *
     * @param expireAt the absolute expire time in milliseconds, {@link CompressedValue#NO_EXPIRE} for no expire
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    static long saveRedisZSet(RedisZSet rz, SlotWithKeyHash slotWithKeyHash, ShardContext ctx, ShardOpts opts,
                              DictMap dictMap, long expireAt) {
        if (rz.isEmpty()) {
            return ShardStorage.removeDelay(ctx, opts, slotWithKeyHash);
        }

        var keyPrefixOrSuffix = TrainSampleJob.keyPrefixOrSuffixGroup(slotWithKeyHash.rawKey());
        var preferDict = dictMap.getDict(keyPrefixOrSuffix);
        if (preferDict == null) {
            preferDict = Dict.SELF_ZSTD_DICT;
        }
        var lsn = ShardStorage.set(ctx, opts, rz.encode(preferDict), slotWithKeyHash, CompressedValue.SP_TYPE_ZSET, expireAt, false);

        // wake the blocking sorted set clients waiting on this key, no-op when nobody waits
        BlockingZSet.onZSetSaved(slotWithKeyHash, ctx, opts, dictMap);
        return lsn;
    }

    private long saveRedisZSet(RedisZSet rz, SlotWithKeyHash slotWithKeyHash) {
        return saveRedisZSet(rz, slotWithKeyHash, this, dictMap);
    }

    private record Member(double score, String e) {
    }

    private Reply zadd() {
        if (data.length < 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var scoreBeginIndex = 2;

        boolean isNx = false;
        boolean isXx = false;
        boolean isGt = false;
        boolean isLt = false;
        boolean isIncludeCh = false;
        boolean isIncr = false;

        for (int i = 2; i < data.length; i++) {
            var tmpBytes = data[i];
            var tmp = new String(tmpBytes).toLowerCase();
            if ("nx".equals(tmp)) {
                isNx = true;
                scoreBeginIndex++;
            } else if ("xx".equals(tmp)) {
                isXx = true;
                scoreBeginIndex++;
            } else if ("gt".equals(tmp)) {
                isGt = true;
                scoreBeginIndex++;
            } else if ("lt".equals(tmp)) {
                isLt = true;
                scoreBeginIndex++;
            } else if ("ch".equals(tmp)) {
                isIncludeCh = true;
                scoreBeginIndex++;
            } else if ("incr".equals(tmp)) {
                isIncr = true;
                scoreBeginIndex++;
            } else {
                break;
            }
        }

        // mutually exclusive options, same checks as redis zaddGenericCommand
        if (isNx && isXx) {
            return new ErrorReply("XX and NX options at the same time are not compatible");
        }
        if ((isGt && isNx) || (isLt && isNx) || (isGt && isLt)) {
            return new ErrorReply("GT, LT, and/or NX options at the same time are not compatible");
        }

        if (isIncr) {
            // only support one pair
            if (data.length != scoreBeginIndex + 2) {
                return ErrorReply.SYNTAX;
            }
        }

        var leftLength = data.length - scoreBeginIndex;
        if (leftLength <= 0 || leftLength % 2 != 0) {
            return ErrorReply.SYNTAX;
        }

        // multi e
        ArrayList<Member> members = new ArrayList<>();
        for (int i = scoreBeginIndex; i < data.length; i += 2) {
            var scoreBytes = data[i];
            double score;
            var parsedScore = parseScore(new String(scoreBytes));
            if (parsedScore == null) {
                return ErrorReply.INVALID_FLOAT;
            }
            score = parsedScore;

            var memberBytes = data[i + 1];
            if (memberBytes.length > RedisZSet.ZSET_MEMBER_MAX_LENGTH) {
                return ErrorReply.ZSET_MEMBER_LENGTH_TO_LONG;
            }

            members.add(new Member(score, new String(memberBytes)));
        }

        // use RedisZSet to store zset
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rz = getRedisZSet(slotWithKeyHash);
        if (rz == null) {
            rz = new RedisZSet();
        }

        int added = 0;
        int changed = 0;
        // The INCR reply carries the resulting score of the member, or nil when the update
        // was vetoed by the NX/XX/GT/LT options.
        boolean incrProcessed = false;
        double incrScore = 0;
        for (var member : members) {
            if (isNx) {
                // nx
                if (rz.contains(member.e)) {
                    continue;
                }
            } else if (isXx) {
                // xx
                if (!rz.contains(member.e)) {
                    continue;
                }
            }

            var svExist = rz.get(member.e);
            boolean isNew = svExist == null;

            var newScore = member.score;
            if (isIncr) {
                // incr
                if (!isNew) {
                    newScore += svExist.score();
                }
            }

            if (!isNew) {
                if (isGt) {
                    // gt: only update when the new score is greater than the current one
                    if (newScore <= svExist.score()) {
                        continue;
                    }
                } else if (isLt) {
                    // lt: only update when the new score is less than the current one
                    if (newScore >= svExist.score()) {
                        continue;
                    }
                }
            }

            if (isIncr) {
                incrProcessed = true;
                incrScore = newScore;
            }

            if (!isNew) {
                if (newScore == svExist.score()) {
                    continue;
                }
            }

            if (isNew && rz.size() >= RedisZSet.ZSET_MAX_SIZE) {
                return ErrorReply.ZSET_SIZE_TO_LONG;
            }

            rz.add(newScore, member.e);
            if (isNew) {
                added++;
            } else {
                changed++;
            }
        }

        var handled = added + changed;
        if (handled > 0) {
            saveRedisZSet(rz, slotWithKeyHash);
        }
        if (isIncr) {
            // The INCR option replies the resulting score of the member, or nil when the
            // update was vetoed by one of the NX/XX/GT/LT options.
            return incrProcessed ? new BulkReply(incrScore) : NilReply.INSTANCE;
        }
        return new IntegerReply(isIncludeCh ? changed + added : added);
    }

    private Reply zcard() {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var encodedBytes = get(slotWithKeyHash, false, CompressedValue.SP_TYPE_ZSET);
        if (encodedBytes == null) {
            return IntegerReply.REPLY_0;
        }

        var size = RedisZSet.getSizeWithoutDecode(encodedBytes);
        return new IntegerReply(size);
    }

    /**
     * Whether the lex range is not empty, sentinel aware: '-' is the minimum member
     * and '+' is the maximum member, any member sorts between them.
     */
    @VisibleForTesting
    static boolean isLexRangeBefore(String minLex, String maxLex) {
        if (RedisZSet.MEMBER_MIN.equals(minLex)) {
            return true;
        }
        if (RedisZSet.MEMBER_MAX.equals(minLex)) {
            return false;
        }
        if (RedisZSet.MEMBER_MAX.equals(maxLex)) {
            return true;
        }
        if (RedisZSet.MEMBER_MIN.equals(maxLex)) {
            return false;
        }
        return minLex.compareTo(maxLex) <= 0;
    }

    /**
     * Parses a double the way redis getDoubleFromObject does: the inf spellings are accepted
     * case-insensitively and NaN is rejected. Returns null when the string is not a valid float.
     */
    @VisibleForTesting
    static Double parseScore(String s) {
        var lower = s.toLowerCase();
        if ("inf".equals(lower) || "+inf".equals(lower) || "infinity".equals(lower) || "+infinity".equals(lower)) {
            return Double.POSITIVE_INFINITY;
        }
        if ("-inf".equals(lower) || "-infinity".equals(lower)) {
            return Double.NEGATIVE_INFINITY;
        }
        try {
            var d = Double.parseDouble(s);
            // redis rejects NaN scores
            return Double.isNaN(d) ? null : d;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * Parses a score range bound the way redis zslParseRangeItem does: an optional '('
     * (exclusive) or '[' (inclusive) prefix is consumed and reported through the one-element
     * array (always written: true unless the '(' exclusive prefix was present), then the
     * bound text is parsed with {@link #parseScore(String)} — the inf spellings are
     * recognised by value, in either argument slot. Returns null when the text is not a
     * valid float.
     */
    @VisibleForTesting
    static Double parseScoreBound(byte[] boundBytes, boolean[] inclusiveOut) {
        inclusiveOut[0] = true;
        int beginIndex = 0;
        if (boundBytes.length > 0 && boundBytes[0] == '(') {
            inclusiveOut[0] = false;
            beginIndex = 1;
        } else if (boundBytes.length > 0 && boundBytes[0] == '[') {
            beginIndex = 1;
        }
        return parseScore(new String(boundBytes, beginIndex, boundBytes.length - beginIndex));
    }

    private Reply zcount(boolean byLex) {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var minBytes = data[2];
        var maxBytes = data[3];
        var minRaw = new String(minBytes, StandardCharsets.UTF_8);
        var maxRaw = new String(maxBytes, StandardCharsets.UTF_8);
        var minStr = minRaw.toLowerCase();
        var maxStr = maxRaw.toLowerCase();

        String minLex = null;
        String maxLex = null;
        boolean minInclusive = true;
        boolean maxInclusive = true;

        if (byLex) {
            if (minBytes.length == 0 || maxBytes.length == 0) {
                return ErrorReply.SYNTAX;
            }
            if (minBytes[0] == '-') {
                minLex = RedisZSet.MEMBER_MIN;
            } else if (minBytes[0] == '+') {
                minLex = RedisZSet.MEMBER_MAX;
            } else {
                if (minBytes[0] != '(' && minBytes[0] != '[') {
                    return ErrorReply.SYNTAX;
                }
                minLex = minRaw.substring(1);
                if (minBytes[0] == '(') {
                    minInclusive = false;
                }
            }
            if (maxBytes[0] == '+') {
                maxLex = RedisZSet.MEMBER_MAX;
            } else if (maxBytes[0] == '-') {
                maxLex = RedisZSet.MEMBER_MIN;
            } else {
                if (maxBytes[0] != '(' && maxBytes[0] != '[') {
                    return ErrorReply.SYNTAX;
                }
                maxLex = maxRaw.substring(1);
                if (maxBytes[0] == '(') {
                    maxInclusive = false;
                }
            }

            if (!isLexRangeBefore(minLex, maxLex)) {
                return IntegerReply.REPLY_0;
            }
        }

        double min = 0;
        double max = 0;
        if (!byLex) {
            var minInclusiveArr = new boolean[1];
            var parsedMin = parseScoreBound(minBytes, minInclusiveArr);
            minInclusive = minInclusiveArr[0];
            var maxInclusiveArr = new boolean[1];
            var parsedMax = parseScoreBound(maxBytes, maxInclusiveArr);
            maxInclusive = maxInclusiveArr[0];
            if (parsedMin == null || parsedMax == null) {
                return new ErrorReply("min or max is not a float");
            }
            min = parsedMin;
            max = parsedMax;

            if (min > max) {
                return IntegerReply.REPLY_0;
            }
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rz = getRedisZSet(slotWithKeyHash);
        if (rz == null || rz.isEmpty()) {
            return IntegerReply.REPLY_0;
        }

        if (!byLex) {
            var subSet = rz.between(min, minInclusive, max, maxInclusive);
            return new IntegerReply(subSet.size());
        } else {
            var n = rz.betweenByMember(minLex, minInclusive, maxLex, maxInclusive).size();
            return new IntegerReply(n);
        }
    }

    private ErrorReply operateZset(RedisZSet rz, ArrayList<RedisZSet> otherRzList, boolean isInter, boolean isUnion,
                                   boolean isAggregateSum, boolean isAggregateMin, boolean isAggregateMax,
                                   boolean isWeights, double[] weights) {
        // a single input key: the merge loops below never run, weight the first set itself
        if (isWeights && otherRzList.isEmpty() && !rz.isEmpty()) {
            var svs = new ArrayList<>(rz.getSet());
            rz.clear();
            for (var sv : svs) {
                rz.add(weights[0] * sv.score(), sv.member());
            }
        }

        if (isInter) {
            var memberMap = rz.getMemberMap();

            int otherKeyIndex = 0;
            outer:
            for (var otherRz : otherRzList) {
                if (otherRz == null || otherRz.isEmpty()) {
                    rz.clear();
                    break;
                }

                var it = rz.getSet().iterator();
                var scoreUpdates = new HashMap<String, Double>();
                while (it.hasNext()) {
                    var sv = it.next();
                    var otherSv = otherRz.get(sv.member());
                    if (otherSv == null) {
                        it.remove();
                        memberMap.remove(sv.member());

                        if (memberMap.isEmpty()) {
                            break outer;
                        }

                        continue;
                    }

                    double memberScore = sv.score();
                    if (!sv.isAlreadyWeighted) {
                        if (isWeights) {
                            memberScore *= weights[0];
                        }
                        sv.isAlreadyWeighted = true;
                    }

                    var otherMemberScore = isWeights ? weights[otherKeyIndex + 1] * otherSv.score() : otherSv.score();
                    if (isAggregateSum) {
                        scoreUpdates.put(sv.member(), memberScore + otherMemberScore);
                    } else if (isAggregateMin) {
                        scoreUpdates.put(sv.member(), Math.min(memberScore, otherMemberScore));
                    } else {
                        scoreUpdates.put(sv.member(), Math.max(memberScore, otherMemberScore));
                    }
                }

                for (var entry : scoreUpdates.entrySet()) {
                    var member = entry.getKey();
                    var newScore = entry.getValue();
                    var svExist = memberMap.get(member);
                    memberMap.remove(member);
                    rz.getSet().remove(svExist);
                    var sv = new RedisZSet.ScoreValue(newScore, member);
                    sv.isAlreadyWeighted = true;
                    rz.getSet().add(sv);
                    memberMap.put(member, sv);
                }

                otherKeyIndex++;
            }
        } else if (isUnion) {
            int otherKeyIndex = 0;
            for (var otherRz : otherRzList) {
                if (otherRz == null || otherRz.isEmpty()) {
                    otherKeyIndex++;
                    continue;
                }

                var scoreUpdates = new HashMap<String, Double>();
                for (var otherSv : otherRz.getSet()) {
                    var sv = rz.get(otherSv.member());
                    if (sv == null) {
                        double memberScore = otherSv.score();
                        if (isWeights) {
                            memberScore *= weights[otherKeyIndex + 1];
                        }

                        rz.add(memberScore, otherSv.member(), true, true);
                        if (rz.size() == RedisZSet.ZSET_MAX_SIZE) {
                            return ErrorReply.ZSET_SIZE_TO_LONG;
                        }
                    } else {
                        double memberScore = sv.score();
                        if (!sv.isAlreadyWeighted) {
                            if (isWeights) {
                                memberScore *= weights[0];
                            }
                            sv.isAlreadyWeighted = true;
                        }

                        var otherMemberScore = isWeights ? weights[otherKeyIndex + 1] * otherSv.score() : otherSv.score();
                        if (isAggregateSum) {
                            scoreUpdates.put(sv.member(), memberScore + otherMemberScore);
                        } else if (isAggregateMin) {
                            scoreUpdates.put(sv.member(), Math.min(memberScore, otherMemberScore));
                        } else {
                            scoreUpdates.put(sv.member(), Math.max(memberScore, otherMemberScore));
                        }
                    }
                }

                for (var entry : scoreUpdates.entrySet()) {
                    var member = entry.getKey();
                    var newScore = entry.getValue();
                    var svExist = rz.getMemberMap().get(member);
                    rz.getMemberMap().remove(member);
                    rz.getSet().remove(svExist);
                    var newSv = new RedisZSet.ScoreValue(newScore, member);
                    newSv.isAlreadyWeighted = true;
                    rz.getSet().add(newSv);
                    rz.getMemberMap().put(member, newSv);
                }

                otherKeyIndex++;
            }
        } else {
            // diff
            outer:
            for (var otherRz : otherRzList) {
                if (otherRz == null || otherRz.isEmpty()) {
                    continue;
                }
                for (var otherSv : otherRz.getSet()) {
                    if (rz.contains(otherSv.member())) {
                        rz.remove(otherSv.member());

                        if (rz.isEmpty()) {
                            break outer;
                        }
                    }
                }
            }
        }
        return null;
    }

    @TestOnly
    CommandResult zdiff(boolean isInter, boolean isUnion) {
        return zdiff(data, isInter, isUnion, null);
    }

    @TestOnly
    void addDstKeyBytesForStore(byte[] dstKeyBytes) {
        var data2 = new byte[data.length + 1][];
        data2[0] = data[0];
        data2[1] = dstKeyBytes;
        System.arraycopy(data, 1, data2, 2, data.length - 1);
        this.data = data2;
    }

    /**
     * Stores the destination zset on the worker owning the destination key and settles the reply
     * after the write. The destination key is not part of the parsed slot list, so it may live on
     * another worker: writing it from the current worker is rejected by the slot ownership guard,
     * and the blocked clients waiting on that key would never be woken.
     *
     * @param rz                 the zset to store
     * @param dstSlotWithKeyHash the destination slot and key hash
     * @param count              the number of members to report to the client
     * @param asyncReply         the asynchronous reply to settle when the destination write finishes
     */
    private void saveRedisZSetToDst(RedisZSet rz, SlotWithKeyHash dstSlotWithKeyHash, int count, AsyncReply asyncReply) {
        final ShardOpts opts = shardOpts();
        final DictMap dictMapFinal = DictMap.getInstance();
        SlotHub.invoke(dstSlotWithKeyHash.slot(), servicesSnapshot(),
                        ctx -> ZGroup.saveRedisZSet(rz, dstSlotWithKeyHash, ctx, opts, dictMapFinal))
                .whenComplete((v, t) -> {
                    if (t != null) {
                        log.error("zstore to dst error={}", t.getMessage());
                        asyncReply.completeExceptionally(Utils.wrapException("zstore", t));
                    } else {
                        // before asyncReply.complete: the completion publishes the attribution to the net worker
                        recordWrite(dstSlotWithKeyHash.slot(), v);
                        asyncReply.complete(new IntegerReply(count));
                    }
                });
    }

    @VisibleForTesting
    CommandResult zdiffstore(boolean isInter, boolean isUnion) {
        // cmd + dst key + numkeys + one key
        if (data.length < 4) {
            return ErrorReply.FORMAT;
        }

        // dd = [cmd, numkeys, src keys..., remaining args...] — dst key excluded
        var dd = new byte[data.length - 1][];
        dd[0] = data[0];
        dd[1] = data[2];
        System.arraycopy(data, 3, dd, 2, data.length - 3);

        var dstKeyBytes = data[1];
        return zdiff(dd, isInter, isUnion, dstKeyBytes);
    }

    private CommandResult zdiff(byte[][] dd, boolean isInter, boolean isUnion, byte[] dstKeyBytes) {
        // cmd + numkeys + one key
        if (dd.length < 3) {
            return ErrorReply.FORMAT;
        }

        var doStore = dstKeyBytes != null;
        if (doStore && dstKeyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        var dstSlotWithKeyHash = doStore ? slot(dstKeyBytes, slotNumber) : null;

        var numKeysBytes = dd[1];
        int numKeys;
        try {
            numKeys = Integer.parseInt(new String(numKeysBytes));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }

        if (numKeys < 1) {
            return new ErrorReply("at least 1 input key is needed for '" + cmd + "' command");
        }

        if (dd.length < numKeys + 2) {
            return ErrorReply.SYNTAX;
        }

        // already checked when parse slots
//        int numKeys = Integer.parseInt(new String(dd[1]));

        boolean isAggregateSum = true;
        boolean isAggregateMin = false;
        boolean isAggregateMax = false;

        boolean isWeights = false;
        double[] weights = null;

        boolean withScores = false;

        if (isInter || isUnion) {
            for (int i = 2 + numKeys; i < dd.length; i++) {
                var tmpBytes = dd[i];
                var tmp = new String(tmpBytes).toLowerCase();

                if ("aggregate".equals(tmp)) {
                    if (i + 1 >= dd.length) {
                        return ErrorReply.SYNTAX;
                    }
                    var aggregateBytes = dd[i + 1];
                    var aggregate = new String(aggregateBytes).toLowerCase();
                    if ("sum".equals(aggregate)) {
                        isAggregateSum = true;
                        isAggregateMin = false;
                        isAggregateMax = false;
                    } else if ("min".equals(aggregate)) {
                        isAggregateSum = false;
                        isAggregateMin = true;
                        isAggregateMax = false;
                    } else if ("max".equals(aggregate)) {
                        isAggregateSum = false;
                        isAggregateMin = false;
                        isAggregateMax = true;
                    } else {
                        return ErrorReply.SYNTAX;
                    }
                    i++;
                } else if ("weights".equals(tmp)) {
                    isWeights = true;

                    if (i + numKeys >= dd.length) {
                        return ErrorReply.SYNTAX;
                    }

                    weights = new double[numKeys];
                    for (int j = 0; j < numKeys; j++) {
                        var weightBytes = dd[i + 1 + j];
                        var parsedWeight = parseScore(new String(weightBytes));
                        if (parsedWeight == null) {
                            return new ErrorReply("weight value is not a float");
                        }
                        weights[j] = parsedWeight;
                    }
                    i += numKeys;
                } else if ("withscores".equals(tmp)) {
                    withScores = true;
                } else {
                    return ErrorReply.SYNTAX;
                }
            }
        } else {
            // withscores
            if (dd.length != numKeys + 2 && dd.length != numKeys + 3) {
                return ErrorReply.SYNTAX;
            }

            withScores = "withscores".equalsIgnoreCase(new String(dd[dd.length - 1]));
        }

        ArrayList<SlotWithKeyHash> list = new ArrayList<>(numKeys);
        // begin from 2
        for (int i = 2, j = 0; i < numKeys + 2; i++, j++) {
            var keyBytes = dd[i];
            if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }

            var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
            list.add(slotWithKeyHash);
        }

        var first = list.getFirst();
        var rz = getRedisZSetOrSet(first, this);
        if (rz == null || rz.isEmpty()) {
            if (isInter) {
                return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
            }
            if (!isUnion) {
                return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
            }
            if (rz == null) {
                rz = new RedisZSet();
            }
        }

        if (!isCrossRequestWorker) {
            ArrayList<RedisZSet> otherRzList = new ArrayList<>(list.size() - 1);
            for (int i = 1; i < list.size(); i++) {
                var other = list.get(i);
                var otherRz = getRedisZSetOrSet(other, this);
                otherRzList.add(otherRz);
            }
            var errorReply = operateZset(rz, otherRzList, isInter, isUnion,
                    isAggregateSum, isAggregateMin, isAggregateMax,
                    isWeights, weights);
            if (errorReply != null) {
                return errorReply;
            }

            if (rz.isEmpty()) {
                return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
            }

            if (doStore) {
                var dstSlot = dstSlotWithKeyHash.slot();
                // the in-memory bypass does not touch the slots, the write is then always local
                var dstIsLocal = isByPassGetSet() || !localPersist.isOneSlotInitialized(dstSlot)
                        || localPersist.oneSlot(dstSlot).isOwnedByCurrentThread();
                if (dstIsLocal) {
                    saveRedisZSet(rz, dstSlotWithKeyHash);
                    return new IntegerReply(rz.size());
                }
                // the destination is on another worker, write it there and settle the reply after
                var dstAsyncReply = new AsyncReply();
                saveRedisZSetToDst(rz, dstSlotWithKeyHash, rz.size(), dstAsyncReply);
                return dstAsyncReply;
            } else {
                var replies = new Reply[rz.size() * (withScores ? 2 : 1)];
                int i = 0;
                for (var sv : rz.getSet()) {
                    replies[i++] = new BulkReply(sv.member());
                    if (withScores) {
                        replies[i++] = new BulkReply(sv.score());
                    }
                }
                return new MultiBulkReply(replies);
            }
        }

        final ShardOpts opts = shardOpts();
        ArrayList<Promise<RedisZSet>> promises = new ArrayList<>(list.size() - 1);
        for (int i = 1; i < list.size(); i++) {
            var other = list.get(i);
            var oneSlot = localPersist.oneSlot(other.slot());
            var p = SlotHub.invoke(other.slot(), servicesSnapshot(), ctx -> ZGroup.getRedisZSetOrSet(other, ctx, opts));
            promises.add(p);
        }

        var asyncReply = new AsyncReply();

        boolean finalIsAggregateSum = isAggregateSum;
        boolean finalIsAggregateMin = isAggregateMin;
        boolean finalIsAggregateMax = isAggregateMax;
        boolean finalIsWeights = isWeights;
        double[] finalWeights = weights;
        boolean finalWithScores = withScores;
        RedisZSet finalRz = rz;
        Promises.all(promises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("zdiff error={}, isInter={}, isUnion={}", e.getMessage(), isInter, isUnion);
                asyncReply.completeExceptionally(Utils.wrapException("zdiff", e));
                return;
            }

            ArrayList<RedisZSet> otherRzList = new ArrayList<>(list.size() - 1);
            for (var promise : promises) {
                otherRzList.add(promise.getResult());
            }
            var errorReply = operateZset(finalRz, otherRzList, isInter, isUnion,
                    finalIsAggregateSum, finalIsAggregateMin, finalIsAggregateMax,
                    finalIsWeights, finalWeights);
            if (errorReply != null) {
                asyncReply.complete(errorReply);
                return;
            }

            if (finalRz.isEmpty()) {
                asyncReply.complete(doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY);
                return;
            }

            if (doStore) {
                // Unlike pfmerge/sdiffstore, the parsed slot list EXCLUDES the dst key, so this
                // worker owns the first SOURCE slot, not the dst slot. The dst write must always
                // be dispatched: on the reactor path this callback runs on the first source's
                // worker (Promise.ofFuture bounce), on the non-reactor fallback path on the last
                // source's worker — neither is guaranteed to own the dst slot — see bug 84.1.
                saveRedisZSetToDst(finalRz, dstSlotWithKeyHash, finalRz.size(), asyncReply);
            } else {
                var replies = new Reply[finalRz.size() * (finalWithScores ? 2 : 1)];
                int i = 0;
                for (var sv : finalRz.getSet()) {
                    replies[i++] = new BulkReply(sv.member());
                    if (finalWithScores) {
                        replies[i++] = new BulkReply(sv.score());
                    }
                }
                asyncReply.complete(new MultiBulkReply(replies));
            }
        });

        return asyncReply;
    }

    private Reply zincrby() {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var scoreBytes = data[2];
        double score;
        var parsedScore = parseScore(new String(scoreBytes));
        if (parsedScore == null) {
            return ErrorReply.INVALID_FLOAT;
        }
        score = parsedScore;

        var memberBytes = data[3];
        if (memberBytes.length > RedisZSet.ZSET_MEMBER_MAX_LENGTH) {
            return ErrorReply.ZSET_MEMBER_LENGTH_TO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rz = getRedisZSet(slotWithKeyHash);
        if (rz == null) {
            rz = new RedisZSet();
        }

        var member = new String(memberBytes);
        var svExist = rz.get(member);
        if (svExist != null) {
            score += svExist.score();
        } else {
            if (rz.size() >= RedisZSet.ZSET_MAX_SIZE) {
                return ErrorReply.ZSET_SIZE_TO_LONG;
            }
        }

        rz.add(score, member);

        saveRedisZSet(rz, slotWithKeyHash);
        return new BulkReply(score);
    }

    private CommandResult zintercard() {
        // cmd + numkeys + one key
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var numKeysBytes = data[1];
        int numKeys;
        try {
            numKeys = Integer.parseInt(new String(numKeysBytes));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }

        if (numKeys < 1) {
            return new ErrorReply("at least 1 input key is needed for 'zintercard' command");
        }

        if (data.length < 2 + numKeys) {
            return ErrorReply.SYNTAX;
        }

        int limit = 0;
        if (data.length > numKeys + 2) {
            if (data.length != numKeys + 2 + 2) {
                return ErrorReply.SYNTAX;
            }
            var tmpBytes = data[numKeys + 2];
            var tmp = new String(tmpBytes).toLowerCase();
            if (!"limit".equals(tmp)) {
                return ErrorReply.SYNTAX;
            }

            var limitBytes = data[numKeys + 3];
            try {
                limit = Integer.parseInt(new String(limitBytes));
            } catch (NumberFormatException e) {
                return new ErrorReply("LIMIT can't be negative");
            }
            if (limit < 0) {
                return new ErrorReply("LIMIT can't be negative");
            }
        }

        ArrayList<SlotWithKeyHash> list = new ArrayList<>(numKeys);
        for (int i = 2, j = 0; j < numKeys; i++, j++) {
            var keyBytes = data[i];
            if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }

            var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
            list.add(slotWithKeyHash);
        }

        var first = list.getFirst();
        var rz = getRedisZSetOrSet(first, this);
        if (rz == null || rz.isEmpty()) {
            return IntegerReply.REPLY_0;
        }

        if (!isCrossRequestWorker) {
            var memberMap = rz.getMemberMap();

            outer:
            for (int i = 1; i < list.size(); i++) {
                var other = list.get(i);
                var otherRz = getRedisZSetOrSet(other, this);
                if (otherRz == null || otherRz.isEmpty()) {
                    return IntegerReply.REPLY_0;
                }

                var it = rz.getSet().iterator();
                while (it.hasNext()) {
                    var sv = it.next();
                    var otherSv = otherRz.get(sv.member());
                    if (otherSv == null) {
                        it.remove();
                        memberMap.remove(sv.member());

                        if (memberMap.isEmpty()) {
                            break outer;
                        }
                    }
                }

                if (limit != 0 && memberMap.size() >= limit) {
                    break;
                }
            }

            var n = limit == 0 ? rz.size() : Math.min(rz.size(), limit);
            return n == 0 ? IntegerReply.REPLY_0 : new IntegerReply(n);
        }

        final ShardOpts opts = shardOpts();
        ArrayList<Promise<RedisZSet>> promises = new ArrayList<>(list.size() - 1);
        for (int i = 1; i < list.size(); i++) {
            var other = list.get(i);
            var oneSlot = localPersist.oneSlot(other.slot());
            var p = SlotHub.invoke(other.slot(), servicesSnapshot(), ctx -> ZGroup.getRedisZSetOrSet(other, ctx, opts));
            promises.add(p);
        }

        var asyncReply = new AsyncReply();

        int finalLimit = limit;
        Promises.all(promises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("zintercard error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("zintercard", e));
                return;
            }

            ArrayList<RedisZSet> otherRzList = new ArrayList<>(list.size() - 1);
            for (var promise : promises) {
                otherRzList.add(promise.getResult());
            }

            var memberMap = rz.getMemberMap();

            outer:
            for (var otherRz : otherRzList) {
                if (otherRz == null || otherRz.isEmpty()) {
                    asyncReply.complete(IntegerReply.REPLY_0);
                    return;
                }

                var it = rz.getSet().iterator();
                while (it.hasNext()) {
                    var sv = it.next();
                    var otherSv = otherRz.get(sv.member());
                    if (otherSv == null) {
                        it.remove();
                        memberMap.remove(sv.member());

                        if (memberMap.isEmpty()) {
                            break outer;
                        }
                    }
                }

                if (finalLimit != 0 && memberMap.size() >= finalLimit) {
                    break;
                }
            }

            var n = finalLimit == 0 ? rz.size() : Math.min(rz.size(), finalLimit);
            var rr = n == 0 ? IntegerReply.REPLY_0 : new IntegerReply(n);

            asyncReply.complete(rr);
        });

        return asyncReply;
    }

    private Reply zmscore() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var memberBytesArr = new byte[data.length - 2][];
        for (int i = 0; i < data.length - 2; i++) {
            var memberBytes = data[2 + i];
            if (memberBytes.length > RedisZSet.ZSET_MEMBER_MAX_LENGTH) {
                return ErrorReply.ZSET_MEMBER_LENGTH_TO_LONG;
            }
            memberBytesArr[i] = memberBytes;
        }

        var replies = new Reply[memberBytesArr.length];

        var rz = getRedisZSet(slotWithKeyHashListParsed.getFirst());
        if (rz == null || rz.isEmpty()) {
            Arrays.fill(replies, NilReply.INSTANCE);
            return new MultiBulkReply(replies);
        }

        int i = 0;
        for (var memberBytes : memberBytesArr) {
            var sv = rz.get(new String(memberBytes));
            if (sv == null) {
                replies[i++] = NilReply.INSTANCE;
            } else {
                replies[i++] = new BulkReply(sv.score());
            }
        }
        return new MultiBulkReply(replies);
    }

    private Reply zpopmax(boolean isMin) {
        if (data.length != 2 && data.length != 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        int count = 1;
        if (data.length == 3) {
            var countBytes = data[2];
            try {
                count = Integer.parseInt(new String(countBytes));
            } catch (NumberFormatException e) {
                return new ErrorReply("value is out of range, must be positive");
            }
            if (count < 0) {
                return new ErrorReply("value is out of range, must be positive");
            }
            if (count == 0) {
                return MultiBulkReply.EMPTY;
            }
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var slot = slotWithKeyHash.slot();

        var rz = getRedisZSet(slotWithKeyHash);
        if (rz == null || rz.isEmpty()) {
            return MultiBulkReply.EMPTY;
        }

        var replies = new Reply[Math.min(count, rz.size()) * 2];
        for (int j = 0; j < replies.length; j += 2) {
            var sv = isMin ? rz.pollFirst() : rz.pollLast();
            replies[j] = new BulkReply(sv.member());
            replies[j + 1] = new BulkReply(sv.score());
        }

        saveRedisZSet(rz, slotWithKeyHash);
        return new MultiBulkReply(replies);
    }

    private Reply zrandmember() {
        if (data.length < 2 || data.length > 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        boolean withScores = "withscores".equalsIgnoreCase(new String(data[data.length - 1]));
        if (withScores) {
            if (data.length != 4) {
                return ErrorReply.SYNTAX;
            }
        } else {
            if (data.length == 4) {
                return ErrorReply.SYNTAX;
            }
        }

        int count = 1;
        boolean hasCount = false;
        if (data.length > 2) {
            var countBytes = data[2];
            var tmp = new String(countBytes).toLowerCase();
            try {
                count = Integer.parseInt(tmp);
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }
            if (count == 0) {
                return MultiBulkReply.EMPTY;
            }
            hasCount = true;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rz = getRedisZSet(slotWithKeyHash);
        if (rz == null || rz.isEmpty()) {
            return hasCount ? MultiBulkReply.EMPTY : NilReply.INSTANCE;
        }

        int size = rz.size();
        if (count > size) {
            count = size;
        }

        int absCount = Math.abs(count);

        ArrayList<Integer> indexes = HGroup.getRandIndex(count, size, absCount);

        var replies = new Reply[absCount * (withScores ? 2 : 1)];

        int j = 0;
        for (var sv : rz.getSet()) {
            for (int k = 0; k < indexes.size(); k++) {
                Integer index = indexes.get(k);
                if (index != null && index == j) {
                    replies[k * (withScores ? 2 : 1)] = new BulkReply(sv.member());
                    if (withScores) {
                        replies[k * 2 + 1] = new BulkReply(sv.score());
                    }
                    indexes.set(k, null);

                    boolean isAllNull = true;
                    for (int i = 0; i < indexes.size(); i++) {
                        Integer tmpIndex = indexes.get(i);
                        if (tmpIndex != null) {
                            isAllNull = false;
                            break;
                        }
                    }
                    if (isAllNull) {
                        break;
                    }
                }
            }
            j++;
        }

        if (hasCount) {
            return new MultiBulkReply(replies);
        }
        // Without the count argument Redis replies the selected member as a bulk string.
        return replies[0];
    }

    private CommandResult zrange(byte[][] dd) {
        return zrange(dd, null);
    }

    private CommandResult storeZSetResult(RedisZSet dstRz, SlotWithKeyHash dstSlotWithKeyHash) {
        var resultReply = dstRz.isEmpty() ? IntegerReply.REPLY_0 : new IntegerReply(dstRz.size());
        // the dst key is the last key, handle() runs on the src key's slot worker,
        // dispatch the store to the dst slot eventloop and await completion before replying
        if (!isCrossRequestWorker) {
            saveRedisZSet(dstRz, dstSlotWithKeyHash);
            return resultReply;
        }
        var asyncReply = new AsyncReply();
        final ShardOpts opts = shardOpts();
        final DictMap dictMapFinal = DictMap.getInstance();
        SlotHub.invoke(dstSlotWithKeyHash.slot(), servicesSnapshot(),
                ctx -> ZGroup.saveRedisZSet(dstRz, dstSlotWithKeyHash, ctx, opts, dictMapFinal))
                .whenComplete((r, e) -> {
                    if (e != null) {
                        if (e instanceof ReadonlyException || e.getCause() instanceof ReadonlyException) {
                            asyncReply.complete(ErrorReply.READONLY);
                        } else {
                            log.error("zrangestore to destination slot={} failed", dstSlotWithKeyHash.slot(), e);
                            asyncReply.completeExceptionally(Utils.wrapException("zrangestore", e));
                        }
                        return;
                    }
                    // before asyncReply.complete: the completion publishes the attribution to the net worker
                    recordWrite(dstSlotWithKeyHash.slot(), r);
                    asyncReply.complete(resultReply);
                });
        return asyncReply;
    }

    @VisibleForTesting
    CommandResult zrange(byte[][] dd, String dstKey) {
        if (dd.length < 4) {
            return ErrorReply.FORMAT;
        }

        var doStore = dstKey != null;

        var keyBytes = dd[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var minBytes = dd[2];
        var maxBytes = dd[3];
        var minRaw = new String(minBytes, StandardCharsets.UTF_8);
        var maxRaw = new String(maxBytes, StandardCharsets.UTF_8);
        var minStr = minRaw.toLowerCase();
        var maxStr = maxRaw.toLowerCase();

        boolean byIndex = true;
        boolean byScore = false;
        boolean byLex = false;
        boolean isReverse = false;
        boolean hasLimit = false;
        int offset = 0;
        int count = 0;
        boolean withScores = false;

        for (int i = 4; i < dd.length; i++) {
            var tmpBytes = dd[i];
            var tmp = new String(tmpBytes).toLowerCase();
            if ("byscore".equals(tmp)) {
                byIndex = false;
                byScore = true;
                byLex = false;
            } else if ("bylex".equals(tmp)) {
                byIndex = false;
                byScore = false;
                byLex = true;
            } else if ("rev".equals(tmp)) {
                isReverse = true;
            } else if ("limit".equals(tmp)) {
                if (i + 2 >= dd.length) {
                    return ErrorReply.SYNTAX;
                }
                var offsetBytes = dd[i + 1];
                try {
                    offset = Integer.parseInt(new String(offsetBytes));
                } catch (NumberFormatException e) {
                    return ErrorReply.INVALID_INTEGER;
                }
                if (offset < 0) {
                    return ErrorReply.INVALID_INTEGER;
                }

                var countBytes = dd[i + 2];
                try {
                    count = Integer.parseInt(new String(countBytes));
                } catch (NumberFormatException e) {
                    return ErrorReply.INVALID_INTEGER;
                }

                hasLimit = true;
                i += 2;
            } else if ("withscores".equals(tmp)) {
                withScores = true;
            } else if ("byindex".equals(tmp)) {
                // do nothing
            } else {
                return ErrorReply.SYNTAX;
            }
        }

        if (hasLimit && !byScore && !byLex) {
            return ErrorReply.SYNTAX;
        }

        String minLex = null;
        String maxLex = null;
        boolean minInclusive = true;
        boolean maxInclusive = true;

        if (byLex) {
            if (minBytes.length == 0 || maxBytes.length == 0) {
                return ErrorReply.SYNTAX;
            }
            if (minBytes[0] == '-') {
                minLex = RedisZSet.MEMBER_MIN;
                minInclusive = false;
            } else if (minBytes[0] == '+') {
                minLex = RedisZSet.MEMBER_MAX;
                minInclusive = false;
            } else {
                if (minBytes[0] != '(' && minBytes[0] != '[') {
                    return ErrorReply.SYNTAX;
                }
                if (minBytes.length == 1) {
                    return ErrorReply.SYNTAX;
                }
                minLex = minRaw.substring(1);
                if (minBytes[0] == '(') {
                    minInclusive = false;
                }
            }
            if (maxBytes[0] == '+') {
                maxLex = RedisZSet.MEMBER_MAX;
                maxInclusive = false;
            } else if (maxBytes[0] == '-') {
                maxLex = RedisZSet.MEMBER_MIN;
                maxInclusive = false;
            } else {
                if (maxBytes[0] != '(' && maxBytes[0] != '[') {
                    return ErrorReply.SYNTAX;
                }
                if (maxBytes.length == 1) {
                    return ErrorReply.SYNTAX;
                }
                maxLex = maxRaw.substring(1);
                if (maxBytes[0] == '(') {
                    maxInclusive = false;
                }
            }

            boolean minIsSentinelMin = RedisZSet.MEMBER_MIN.equals(minLex);
            boolean minIsSentinelMax = RedisZSet.MEMBER_MAX.equals(minLex);
            boolean maxIsSentinelMin = RedisZSet.MEMBER_MIN.equals(maxLex);
            boolean maxIsSentinelMax = RedisZSet.MEMBER_MAX.equals(maxLex);

            boolean minBeforeMax;
            if (minIsSentinelMin) {
                minBeforeMax = true;
            } else if (minIsSentinelMax) {
                minBeforeMax = false;
            } else if (maxIsSentinelMax) {
                minBeforeMax = true;
            } else if (maxIsSentinelMin) {
                minBeforeMax = false;
            } else {
                minBeforeMax = minLex.compareTo(maxLex) <= 0;
            }

            if (isReverse) {
                if (!minBeforeMax) {
                    String tmpLex = minLex;
                    minLex = maxLex;
                    maxLex = tmpLex;

                    boolean tmpInc = minInclusive;
                    minInclusive = maxInclusive;
                    maxInclusive = tmpInc;
                } else {
                    return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
                }
            } else {
                if (!minBeforeMax && !minIsSentinelMin) {
                    return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
                }
            }
        }

        double min = 0;
        double max = 0;
        if (byScore) {
            var minInclusiveArr = new boolean[1];
            var parsedMin = parseScoreBound(minBytes, minInclusiveArr);
            minInclusive = minInclusiveArr[0];
            var maxInclusiveArr = new boolean[1];
            var parsedMax = parseScoreBound(maxBytes, maxInclusiveArr);
            maxInclusive = maxInclusiveArr[0];
            if (parsedMin == null || parsedMax == null) {
                return new ErrorReply("min or max is not a float");
            }
            min = parsedMin;
            max = parsedMax;

            if (isReverse) {
                if (min > max) {
                    double tmp = min;
                    min = max;
                    max = tmp;

                    boolean tmp2 = minInclusive;
                    minInclusive = maxInclusive;
                    maxInclusive = tmp2;
                } else {
                    return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
                }
            } else {
                if (min > max) {
                    return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
                }
            }
        }

        int start = 0;
        int stop = -1;
        if (byIndex) {
            try {
                start = Integer.parseInt(minStr);
                stop = Integer.parseInt(maxStr);
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rz = getRedisZSet(slotWithKeyHash);
        if (rz == null || rz.isEmpty()) {
            return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
        }

        int size = rz.size();
        if (hasLimit) {
            if (count == 0) {
                return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
            }
            if (count < 0) {
                count = size;
            }
        } else {
            if (count <= 0) {
                count = size;
            }
        }

        if (byIndex) {
            var startEnd = IndexStartEndReset.reset(start, stop, size);
            if (!startEnd.valid()) {
                return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
            }

            // for range store
            var dstRz = new RedisZSet();

            var replies = hasLimit ? new Reply[Math.min(startEnd.end() - startEnd.start() + 1, count) * (withScores ? 2 : 1)] :
                    new Reply[(startEnd.end() - startEnd.start() + 1) * (withScores ? 2 : 1)];

            var it = isReverse ? rz.getSet().descendingSet().iterator() : rz.getSet().iterator();
            int i = 0;
            int j = 0;
            int skip = offset;
            while (it.hasNext()) {
                var sv = it.next();
                if (j >= startEnd.start() && j <= startEnd.end()) {
                    if (hasLimit) {
                        if (skip > 0) {
                            skip--;
                            j++;
                            continue;
                        }
                    }

                    if (doStore) {
                        dstRz.add(sv.score(), sv.member());
                    }

                    replies[i++] = new BulkReply(sv.member());
                    if (withScores) {
                        replies[i++] = new BulkReply(sv.score());
                    }
                    // exceed count
                    if (i >= replies.length) {
                        break;
                    }
                }
                j++;
            }

            if (doStore) {
                var dstSlotWithKeyHash = slotWithKeyHashListParsed.getLast();
                return storeZSetResult(dstRz, dstSlotWithKeyHash);
            }

            // offset is too big, replies include null
            if (i == 0) {
                return MultiBulkReply.EMPTY;
            } else if (i < replies.length) {
                replies = Arrays.copyOf(replies, i);
            }

            return new MultiBulkReply(replies);
        } else if (byLex) {
            var subMap = rz.betweenByMember(minLex, minInclusive, maxLex, maxInclusive);
            if (subMap.isEmpty()) {
                return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
            }

            var dstRz = new RedisZSet();
            var replies = hasLimit ? new Reply[Math.min(subMap.size(), count) * (withScores ? 2 : 1)] :
                    new Reply[subMap.size() * (withScores ? 2 : 1)];
            var it = isReverse ? subMap.descendingMap().entrySet().iterator() : subMap.entrySet().iterator();
            int skip = offset;
            int i = 0;
            while (it.hasNext()) {
                var entry = it.next();
                if (hasLimit && skip > 0) {
                    skip--;
                    continue;
                }
                if (doStore) {
                    dstRz.add(entry.getValue().score(), entry.getKey());
                }
                replies[i++] = new BulkReply(entry.getKey());
                if (withScores) {
                    replies[i++] = new BulkReply(entry.getValue().score());
                }
                if (i >= replies.length) {
                    break;
                }
            }

            if (doStore) {
                var dstSlotWithKeyHash = slotWithKeyHashListParsed.getLast();
                return storeZSetResult(dstRz, dstSlotWithKeyHash);
            }

            if (i == 0) {
                return MultiBulkReply.EMPTY;
            } else if (i < replies.length) {
                replies = Arrays.copyOf(replies, i);
            }
            return new MultiBulkReply(replies);
        } else {
            // by score
            var subSet = rz.between(min, minInclusive, max, maxInclusive);
            if (subSet.isEmpty()) {
                return doStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
            }

            var dstRz = new RedisZSet();
            var replies = hasLimit ? new Reply[Math.min(subSet.size(), count) * (withScores ? 2 : 1)] :
                    new Reply[subSet.size() * (withScores ? 2 : 1)];
            var it = isReverse ? subSet.descendingSet().iterator() : subSet.iterator();
            int skip = offset;
            int i = 0;
            while (it.hasNext()) {
                var entry = it.next();
                if (hasLimit && skip > 0) {
                    skip--;
                    continue;
                }
                if (doStore) {
                    dstRz.add(entry.score(), entry.member());
                }
                replies[i++] = new BulkReply(entry.member());
                if (withScores) {
                    replies[i++] = new BulkReply(entry.score());
                }
                if (i >= replies.length) {
                    break;
                }
            }

            if (doStore) {
                var dstSlotWithKeyHash = slotWithKeyHashListParsed.getLast();
                return storeZSetResult(dstRz, dstSlotWithKeyHash);
            }

            if (i == 0) {
                return MultiBulkReply.EMPTY;
            } else if (i < replies.length) {
                replies = Arrays.copyOf(replies, i);
            }
            return new MultiBulkReply(replies);
        }
    }

    private Reply zrank(boolean isReverse) {
        if (data.length != 3 && data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        // The WITHSCORE option is positional, the member is always the third argument.
        boolean withScore = false;
        if (data.length == 4) {
            if (!"withscore".equalsIgnoreCase(new String(data[3]))) {
                return ErrorReply.SYNTAX;
            }
            withScore = true;
        }

        var memberBytes = data[2];
        if (memberBytes.length > RedisZSet.ZSET_MEMBER_MAX_LENGTH) {
            return ErrorReply.ZSET_MEMBER_LENGTH_TO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rz = getRedisZSet(slotWithKeyHash);
        if (rz == null || rz.isEmpty()) {
            return withScore ? MultiBulkReply.NULL : NilReply.INSTANCE;
        }

        var sv = rz.get(new String(memberBytes));
        if (sv == null) {
            return withScore ? MultiBulkReply.NULL : NilReply.INSTANCE;
        }

        int rank = sv.getInitRank();
        if (isReverse) {
            rank = rz.size() - rank - 1;
        }

        if (!withScore) {
            return new IntegerReply(rank);
        }

        var replies = new Reply[2];
        replies[0] = new IntegerReply(rank);
        replies[1] = new BulkReply(sv.score());
        return new MultiBulkReply(replies);
    }

    private Reply zrem() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var memberBytesArr = new byte[data.length - 2][];
        for (int i = 0; i < data.length - 2; i++) {
            var memberBytes = data[2 + i];
            if (memberBytes.length > RedisZSet.ZSET_MEMBER_MAX_LENGTH) {
                return ErrorReply.ZSET_MEMBER_LENGTH_TO_LONG;
            }
            memberBytesArr[i] = memberBytes;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rz = getRedisZSet(slotWithKeyHash);
        if (rz == null || rz.isEmpty()) {
            return IntegerReply.REPLY_0;
        }

        int removedCount = 0;
        for (var memberBytes : memberBytesArr) {
            var isRemoved = rz.remove(new String(memberBytes));
            if (isRemoved) {
                removedCount++;
            }
        }

        if (removedCount > 0) {
            saveRedisZSet(rz, slotWithKeyHash);
        }
        return removedCount == 0 ? IntegerReply.REPLY_0 : new IntegerReply(removedCount);
    }

    @VisibleForTesting
    Reply zremrangebyscore(boolean byScore, boolean byLex, boolean byRank) {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        if (!byScore && !byLex && !byRank) {
            return ErrorReply.SYNTAX;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var minBytes = data[2];
        var maxBytes = data[3];
        var minRaw = new String(minBytes, StandardCharsets.UTF_8);
        var maxRaw = new String(maxBytes, StandardCharsets.UTF_8);
        var minStr = minRaw.toLowerCase();
        var maxStr = maxRaw.toLowerCase();

        String minLex;
        String maxLex;
        boolean minInclusive = true;
        boolean maxInclusive = true;

        if (byLex) {
            if (minBytes.length == 0 || maxBytes.length == 0) {
                return ErrorReply.SYNTAX;
            }
            if (minBytes[0] == '-') {
                minLex = RedisZSet.MEMBER_MIN;
            } else if (minBytes[0] == '+') {
                minLex = RedisZSet.MEMBER_MAX;
            } else {
                if (minBytes[0] != '(' && minBytes[0] != '[') {
                    return ErrorReply.SYNTAX;
                }
                minLex = minRaw.substring(1);
                if (minBytes[0] == '(') {
                    minInclusive = false;
                }
            }
            if (maxBytes[0] == '+') {
                maxLex = RedisZSet.MEMBER_MAX;
            } else if (maxBytes[0] == '-') {
                maxLex = RedisZSet.MEMBER_MIN;
            } else {
                if (maxBytes[0] != '(' && maxBytes[0] != '[') {
                    return ErrorReply.SYNTAX;
                }
                maxLex = maxRaw.substring(1);
                if (maxBytes[0] == '(') {
                    maxInclusive = false;
                }
            }

            if (!isLexRangeBefore(minLex, maxLex)) {
                return IntegerReply.REPLY_0;
            }
        } else {
            minLex = null;
            maxLex = null;
        }

        double min = 0;
        double max = 0;
        if (byScore) {
            var minInclusiveArr = new boolean[1];
            var parsedMin = parseScoreBound(minBytes, minInclusiveArr);
            minInclusive = minInclusiveArr[0];
            var maxInclusiveArr = new boolean[1];
            var parsedMax = parseScoreBound(maxBytes, maxInclusiveArr);
            maxInclusive = maxInclusiveArr[0];
            if (parsedMin == null || parsedMax == null) {
                return new ErrorReply("min or max is not a float");
            }
            min = parsedMin;
            max = parsedMax;

            if (min > max) {
                return IntegerReply.REPLY_0;
            }
        }

        int start = 0;
        int stop = -1;
        if (byRank) {
            try {
                start = Integer.parseInt(minStr);
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }
            try {
                stop = Integer.parseInt(maxStr);
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rz = getRedisZSet(slotWithKeyHash);
        if (rz == null || rz.isEmpty()) {
            return IntegerReply.REPLY_0;
        }

        var size = rz.size();
        var startEnd = IndexStartEndReset.reset(start, stop, size);
        if (byRank) {
            if (!startEnd.valid()) {
                return IntegerReply.REPLY_0;
            }
        }

        int removed = 0;
        var memberMap = rz.getMemberMap();
        var it = rz.getSet().iterator();
        while (it.hasNext()) {
            var sv = it.next();
            if (byLex) {
                // '-' sorts before every member and '+' after every member
                boolean minIsSentinel = RedisZSet.MEMBER_MIN.equals(minLex);
                boolean maxIsSentinel = RedisZSet.MEMBER_MAX.equals(maxLex);
                int compMin = minIsSentinel ? 1 : sv.member().compareTo(minLex);
                int compMax = maxIsSentinel ? -1 : sv.member().compareTo(maxLex);
                if (compMin < 0 || (compMin == 0 && !minInclusive)) {
                    continue;
                }
                if (compMax > 0 || (compMax == 0 && !maxInclusive)) {
                    continue;
                }

                it.remove();
                memberMap.remove(sv.member());
                removed++;
            } else if (byScore) {
                double score = sv.score();
                if (score < min || (score == min && !minInclusive)) {
                    continue;
                }
                if (score > max || (score == max && !maxInclusive)) {
                    continue;
                }

                it.remove();
                memberMap.remove(sv.member());
                removed++;
            } else {
                int initRank = sv.getInitRank();
                if (initRank < startEnd.start() || initRank > startEnd.end()) {
                    continue;
                }

                it.remove();
                memberMap.remove(sv.member());
                removed++;
            }
        }

        if (removed > 0) {
            saveRedisZSet(rz, slotWithKeyHash);
        }

        return removed == 0 ? IntegerReply.REPLY_0 : new IntegerReply(removed);
    }

    private Reply zscore() {
        if (data.length != 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var memberBytes = data[2];
        if (memberBytes.length > RedisZSet.ZSET_MEMBER_MAX_LENGTH) {
            return ErrorReply.ZSET_MEMBER_LENGTH_TO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var encodedBytes = get(slotWithKeyHash, false, CompressedValue.SP_TYPE_ZSET);
        if (encodedBytes == null) {
            return NilReply.INSTANCE;
        }

        var buffer = ByteBuffer.wrap(encodedBytes);
        var size = buffer.getShort();
        if (size == 0) {
            return NilReply.INSTANCE;
        }

        final var isExistArray = new boolean[1];
        final var scoreArray = new double[1];

        RedisZSet.iterate(encodedBytes, true, (bytes, score, rank) -> {
            if (Arrays.equals(bytes, memberBytes)) {
                isExistArray[0] = true;
                scoreArray[0] = score;
                return true;
            }
            return false;
        });

        return isExistArray[0] ? new BulkReply(scoreArray[0]) : NilReply.INSTANCE;
    }

    private Reply zscan() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var cursorBytes = data[2];
        long cursorLong;
        try {
            cursorLong = Long.parseLong(new String(cursorBytes));
        } catch (NumberFormatException e) {
            return new ErrorReply("invalid cursor");
        }

        // redis checks the key type before validating the options;
        // defer big-string body loading until after type and option validation pass
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash, false);
        if (cv != null && cv.getRealDictSeqOrSpType() != CompressedValue.SP_TYPE_ZSET) {
            return ErrorReply.WRONG_TYPE;
        }

        String matchPattern = null;
        int count = 10;
        if (data.length > 3) {
            for (int i = 3; i < data.length; i++) {
                var tmp = new String(data[i]).toLowerCase();
                if ("match".equals(tmp)) {
                    if (data.length <= i + 1) {
                        return ErrorReply.SYNTAX;
                    }
                    matchPattern = new String(data[i + 1]);
                    i++;
                } else if ("count".equals(tmp)) {
                    if (data.length <= i + 1) {
                        return ErrorReply.SYNTAX;
                    }
                    try {
                        count = Integer.parseInt(new String(data[i + 1]));
                    } catch (NumberFormatException e) {
                        return ErrorReply.INVALID_INTEGER;
                    }
                    if (count <= 0) {
                        return ErrorReply.SYNTAX;
                    }
                    i++;
                } else {
                    return ErrorReply.SYNTAX;
                }
            }
        }

        if (cv == null) {
            return MultiBulkReply.SCAN_EMPTY;
        }

        var rz = RedisZSet.decode(getValueBytesByCv(cv, slotWithKeyHash));
        if (rz.isEmpty()) {
            return MultiBulkReply.SCAN_EMPTY;
        }

        var set = rz.getSet();
        long skipCount = cursorLong;

        ArrayList<RedisZSet.ScoreValue> matched = new ArrayList<>();
        int loopCount = 0;
        for (var sv : set) {
            loopCount++;
            if (!KeyLoader.isKeyMatch(sv.member(), matchPattern)) {
                continue;
            }

            if (skipCount > 0) {
                skipCount--;
                continue;
            }

            matched.add(sv);
            if (matched.size() >= count) {
                break;
            }
        }

        if (matched.isEmpty()) {
            return MultiBulkReply.SCAN_EMPTY;
        }

        var replies = new Reply[matched.size() * 2];
        for (int i = 0; i < matched.size(); i++) {
            var sv = matched.get(i);
            replies[i * 2] = new BulkReply(sv.member());
            replies[i * 2 + 1] = new BulkReply(sv.score());
        }

        var isEnd = loopCount == set.size();
        var nextCursor = String.valueOf(isEnd ? 0L : cursorLong + matched.size());
        return new MultiBulkReply(new Reply[]{new BulkReply(nextCursor), new MultiBulkReply(replies)});
    }

    /**
     * Builds the member/score pairs of a ZMPOP reply. Redis replies with one array per pair, even
     * for a single member, see genericZpopCommand() with use_nested_array in redis src/t_zset.c.
     *
     * @param rz    the sorted set to pop from, the popped members are removed from it
     * @param isMin pop from the low end when true, from the high end otherwise
     * @param count maximum number of members to pop
     * @return one array reply per popped member
     */
    private static Reply[] zmpopMemberPairReplies(RedisZSet rz, boolean isMin, int count) {
        int min = Math.min(count, rz.size());
        var replies = new Reply[min];
        for (int j = 0; j < min; j++) {
            var sv = isMin ? rz.pollFirst() : rz.pollLast();
            replies[j] = new MultiBulkReply(new Reply[]{new BulkReply(sv.member()), new BulkReply(sv.score())});
        }
        return replies;
    }

    private CommandResult zmpop() {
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

        boolean isMin;
        var direction = new String(data[2 + numKeys]).toLowerCase();
        if ("min".equals(direction)) {
            isMin = true;
        } else if ("max".equals(direction)) {
            isMin = false;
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

        // The request worker owns key 0. A decisive first key needs no foreign reads or barrier.
        int localKeyCount = isCrossRequestWorker ? 1 : numKeys;
        for (int i = 0; i < localKeyCount; i++) {
            var slotWithKeyHash = slotWithKeyHashListParsed.get(i);
            var cv = getCv(slotWithKeyHash);
            if (cv == null) {
                continue;
            }
            if (!cv.isZSet()) {
                return ErrorReply.WRONG_TYPE;
            }
            var encodedBytes = getValueBytesByCv(cv, slotWithKeyHash);
            var rz = RedisZSet.decode(encodedBytes);
            if (rz.isEmpty()) {
                continue;
            }

            var keyBytes = data[2 + i];

            var valueReplies = zmpopMemberPairReplies(rz, isMin, count);

            saveRedisZSet(rz, slotWithKeyHash);

            var keyReply = new BulkReply(keyBytes);
            var arr = new Reply[]{keyReply, new MultiBulkReply(valueReplies)};
            return new MultiBulkReply(arr);
        }

        if (!isCrossRequestWorker) {
            return NilReply.INSTANCE;
        }

        // cross-slot path
        record IndexAndRz(int index, RedisZSet rz, boolean isWrongType) {
        }
        var targetSlots = new SlotWithKeyHash[numKeys];
        var targetKeyBytes = new byte[numKeys][];
        final ShardOpts opts = shardOpts();
        final DictMap dictMapFinal = DictMap.getInstance();
        ArrayList<Promise<IndexAndRz>> rzPromises = new ArrayList<>(numKeys - 1);
        for (int i = 1; i < numKeys; i++) {
            var slotWithKeyHash = slotWithKeyHashListParsed.get(i);
            targetSlots[i] = slotWithKeyHash;
            targetKeyBytes[i] = data[2 + i];
            var oneSlot = localPersist.oneSlot(slotWithKeyHash.slot());
            int finalI = i;
            var p = SlotHub.invoke(slotWithKeyHash.slot(), servicesSnapshot(), ctx -> {
                var cv = ShardStorage.getCv(ctx, opts, slotWithKeyHash, true);
                if (cv == null) {
                    return new IndexAndRz(finalI, null, false);
                }
                if (!cv.isZSet()) {
                    return new IndexAndRz(finalI, null, true);
                }
                var encodedBytes = ShardStorage.getValueBytesByCv(ctx, opts, cv, slotWithKeyHash);
                if (encodedBytes == null) {
                    return new IndexAndRz(finalI, null, false);
                }
                return new IndexAndRz(finalI, RedisZSet.decode(encodedBytes), false);
            });
            rzPromises.add(p);
        }

        boolean finalIsMin = isMin;
        int finalCount = count;
        // hoisted before the whenComplete that contains the save hand-off
        final var fallback = servicesSnapshot();

        var asyncReply = new AsyncReply();

        Promises.all(rzPromises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("zmpop error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("zmpop", e));
                return;
            }

            var rzResults = new IndexAndRz[numKeys];
            for (var p : rzPromises) {
                var result = p.getResult();
                rzResults[result.index()] = result;
            }

            for (int i = 1; i < numKeys; i++) {
                var item = rzResults[i];
                if (item.rz() == null) {
                    if (item.isWrongType()) {
                        asyncReply.complete(ErrorReply.WRONG_TYPE);
                        return;
                    }
                    continue;
                }
                if (item.rz().isEmpty()) {
                    continue;
                }

                var rz = item.rz();
                var slotWithKeyHash = targetSlots[i];

                var valueReplies = zmpopMemberPairReplies(rz, finalIsMin, finalCount);

                var keyBytes = targetKeyBytes[i];
                var keyReply = new BulkReply(keyBytes);
                var arr = new Reply[]{keyReply, new MultiBulkReply(valueReplies)};

                // The popped key belongs to this source slot; the save must run on its owning
                // worker thread. On the reactor path the Promise.ofFuture bounce already runs
                // this callback on the first key's worker (asyncExecute submits unless that
                // worker also owns this slot); on the non-reactor fallback path the callback
                // runs on the last source's worker and the slot hub submits to the owner.
                var oneSlot = localPersist.oneSlot(slotWithKeyHash.slot());
                var resultReply = new MultiBulkReply(arr);
                SlotHub.invoke(oneSlot.slot(), fallback,
                        ctx -> ZGroup.saveRedisZSet(rz, slotWithKeyHash, ctx, opts, dictMapFinal))
                        .whenComplete((sr, se) -> {
                            if (se != null) {
                                if (se instanceof ReadonlyException || se.getCause() instanceof ReadonlyException) {
                                    asyncReply.complete(ErrorReply.READONLY);
                                } else {
                                    log.error("zmpop save error={}", se.getMessage());
                                    asyncReply.completeExceptionally(Utils.wrapException("zmpop", se));
                                }
                                return;
                            }
                            // before asyncReply.complete: the completion publishes the attribution to the net worker
                            recordWrite(slotWithKeyHash.slot(), sr);
                            asyncReply.complete(resultReply);
                        });
                return;
            }

            asyncReply.complete(NilReply.INSTANCE);
        });

        return asyncReply;
    }
}
