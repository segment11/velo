package io.velo.command;

import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.net.socket.tcp.TcpSocket;
import io.velo.BaseCommand;
import io.velo.CompressedValue;
import io.velo.ConfForGlobal;
import io.velo.Dict;
import io.velo.DictMap;
import io.velo.ShardContext;
import io.velo.ShardOpts;
import io.velo.ShardStorage;
import io.velo.persist.LocalPersist;
import io.velo.SocketInspector;
import io.velo.TrainSampleJob;
import io.velo.acl.AclUsers;
import io.velo.persist.KeyLoader;
import io.velo.persist.Wal;
import io.velo.reply.BulkReply;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;
import io.velo.reply.MultiBulkReply;
import io.velo.reply.NilReply;
import io.velo.reply.OKReply;
import io.velo.reply.Reply;
import io.velo.type.RedisHH;
import io.velo.type.RedisHashKeys;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.VisibleForTesting;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Handles Redis commands starting with letter 'H'.
 * This includes commands like HGET, HSET, HMGET, HMSET, HDEL, HEXISTS, HKEYS, HLEN, HGETALL, etc.
 */
public class HGroup extends BaseCommand {
    static {
        CommandRegistry.register(new CommandEntry(
                "hdel", -3,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Delete one or more hash fields.",
                "2.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "hello", -1,
                Set.of("noscript", "loading", "stale", "fast", "no_auth"),
                0, 0, 0,
                Set.of("@fast", "@connection"),
                "connection",
                "Handshake with Redis.",
                "6.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hexists", 3,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@hash", "@fast"),
                "hash",
                "Determine whether a field exists in a hash.",
                "2.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hexpire", -6,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Set the time to live of a hash field in seconds.",
                "7.4.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hexpireat", -6,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Set the expiration time of a hash field as a UNIX timestamp.",
                "7.4.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hexpiretime", -4,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@hash", "@fast"),
                "hash",
                "Get the expiration time of a hash field as a UNIX timestamp.",
                "7.4.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hget", 3,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@hash", "@slow"),
                "hash",
                "Get the value of a hash field.",
                "2.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hgetall", 2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@hash", "@slow"),
                "hash",
                "Get all the fields and values in a hash.",
                "2.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "hgetdel", -5,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Get the value of a hash field and delete it.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "hgetex", -4,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Get the value of a hash field and optionally set its expiration.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hincrby", 4,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Increment the integer value of a hash field by the given amount.",
                "2.6.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hincrbyfloat", 4,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Increment the floating point value of a hash field by the given amount.",
                "2.6.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hkeys", 2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@hash", "@slow"),
                "hash",
                "Get all the fields in a hash.",
                "2.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "hlen", 2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@hash", "@slow"),
                "hash",
                "Get the number of fields in a hash.",
                "2.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hmget", -3,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@hash", "@fast"),
                "hash",
                "Get the values of all the given hash fields.",
                "2.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "hmset", -4,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Set multiple hash fields to multiple values.",
                "2.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "hpersist", -4,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Remove the expiration time of a hash field.",
                "7.4.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hpexpire", -6,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Set the time to live of a hash field in milliseconds.",
                "7.4.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hpexpireat", -6,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Set the expiration time of a hash field as a UNIX milliseconds timestamp.",
                "7.4.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hpexpiretime", -4,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@hash", "@fast"),
                "hash",
                "Get the expiration time of a hash field as a UNIX milliseconds timestamp.",
                "7.4.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hpttl", -4,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@hash", "@fast"),
                "hash",
                "Get the time to live of a hash field in milliseconds.",
                "7.4.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hrandfield", -2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@hash", "@slow"),
                "hash",
                "Get one or multiple random fields from a hash.",
                "6.2.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "hscan", -3,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@hash", "@slow"),
                "hash",
                "Incrementally iterate hash fields and associated values.",
                "2.8.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hset", -4,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Set the string value of a hash field.",
                "2.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hsetex", -6,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Set the value of a hash field with expiration.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hsetnx", 4,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@hash", "@fast"),
                "hash",
                "Set the value of a hash field, only when the field doesn't exist.",
                "2.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hstrlen", 3,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@hash", "@fast"),
                "hash",
                "Get the length of the value of a hash field.",
                "3.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "httl", -4,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@hash", "@fast"),
                "hash",
                "Get the time to live of a hash field in seconds.",
                "7.4.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "hvals", 2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@hash", "@slow"),
                "hash",
                "Get all the values in a hash.",
                "2.0.0", "O(N)"));
    }

    /**
     * Creates a new H-group command handler.
     *
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public HGroup(String cmd, byte[][] data, ITcpSocket socket) {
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

        if ("hdel".equals(cmd) || "hexists".equals(cmd) || "hexpire".equals(cmd) || "hexpireat".equals(cmd) ||
                "hexpiretime".equals(cmd) || "hget".equals(cmd) || "hgetall".equals(cmd) ||
                "hgetdel".equals(cmd) || "hgetex".equals(cmd) || "hincrby".equals(cmd) || "hincrbyfloat".equals(cmd) ||
                "hkeys".equals(cmd) || "hlen".equals(cmd) || "hmget".equals(cmd) || "hmset".equals(cmd) ||
                "hpersist".equals(cmd) || "hpexpire".equals(cmd) || "hpexpireat".equals(cmd) || "hpexpiretime".equals(cmd) ||
                "hpttl".equals(cmd) || "hrandfield".equals(cmd) || "hscan".equals(cmd) || "hset".equals(cmd) ||
                "hsetex".equals(cmd) || "hsetnx".equals(cmd) || "hstrlen".equals(cmd) || "httl".equals(cmd) ||
                "hvals".equals(cmd)) {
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
    public Reply handle() {
        if ("hdel".equals(cmd)) {
            return hdel();
        }

        if ("hello".equals(cmd)) {
            return hello();
        }

        if ("hexists".equals(cmd)) {
            return hexists();
        }

        if ("hexpire".equals(cmd)) {
            return hexpire(false, false);
        }

        if ("hexpireat".equals(cmd)) {
            return hexpire(true, false);
        }

        if ("hexpiretime".equals(cmd)) {
            return hIterateFields(false, false, false);
        }

        if ("hget".equals(cmd)) {
            return hget(false);
        }

        if ("hgetall".equals(cmd)) {
            return hgetall();
        }

        if ("hgetdel".equals(cmd)) {
            return hgetdel();
        }

        if ("hgetex".equals(cmd)) {
            return hgetex();
        }

        if ("hincrby".equals(cmd)) {
            return hincrby(false);
        }

        if ("hincrbyfloat".equals(cmd)) {
            return hincrby(true);
        }

        if ("hkeys".equals(cmd)) {
            return hkeys(false);
        }

        if ("hlen".equals(cmd)) {
            return hkeys(true);
        }

        if ("hmget".equals(cmd)) {
            return hmget();
        }

        if ("hmset".equals(cmd)) {
            return hmset(false);
        }

        if ("hpersist".equals(cmd)) {
            return hIterateFields(true, false, false);
        }

        if ("hpexpire".equals(cmd)) {
            return hexpire(false, true);
        }

        if ("hpexpireat".equals(cmd)) {
            return hexpire(true, true);
        }

        if ("hpexpiretime".equals(cmd)) {
            return hIterateFields(false, true, false);
        }

        if ("hpttl".equals(cmd)) {
            return hIterateFields(false, true, true);
        }

        if ("hrandfield".equals(cmd)) {
            return hrandfield();
        }

        if ("hscan".equals(cmd)) {
            return hscan();
        }

        if ("hset".equals(cmd)) {
            return hmset(true);
        }

        if ("hsetex".equals(cmd)) {
            return hsetex();
        }

        if ("hsetnx".equals(cmd)) {
            return hsetnx();
        }

        if ("hstrlen".equals(cmd)) {
            return hget(true);
        }

        if ("httl".equals(cmd)) {
            return hIterateFields(false, false, true);
        }

        if ("hvals".equals(cmd)) {
            return hvals();
        }

        // the command is not implemented, redis answers an unknown command error
        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    /**
     * @return the error reply redis answers for an invalid expire time
     */
    private Reply invalidExpireTime() {
        return new ErrorReply("invalid expire time in '" + cmd + "' command");
    }

    /**
     * @param option    the option name, ex, px, exat or pxat
     * @param timeValue the option value in seconds or milliseconds
     * @param now       the current time in milliseconds
     * @return the expire time in milliseconds, or -1 if the value is not valid
     */
    private long computeFieldExpireAt(String option, long timeValue, long now) {
        if (timeValue < 0) {
            // a negative time is not valid
            return -1;
        }
        switch (option) {
            case "ex" -> {
                if (timeValue > (Long.MAX_VALUE - now) / 1000) {
                    return -1;
                }
                return now + timeValue * 1000;
            }
            case "px" -> {
                if (timeValue > Long.MAX_VALUE - now) {
                    return -1;
                }
                return now + timeValue;
            }
            case "exat" -> {
                if (timeValue > Long.MAX_VALUE / 1000) {
                    return -1;
                }
                return timeValue * 1000;
            }
            default -> {
                // pxat, the value is an absolute time in milliseconds
                return timeValue;
            }
        }
    }

    /**
     * The split layout stores the hash out of line, the main key cv is never read by the
     * hash commands, so a key of another type looks like an empty hash. Redis answers
     * WRONGTYPE for those.
     *
     * @param slotWithKeyHash the main key
     * @return {@link ErrorReply#WRONG_TYPE} if the key exists but is not a hash, otherwise null
     */
    private Reply checkSplitKeyType(SlotWithKeyHash slotWithKeyHash) {
        var shortType = getShortType(slotWithKeyHash);
        if (shortType == -1 || shortType == KeyLoader.typeAsByteHash) {
            // the key does not exist or it is a hash
            return null;
        }
        return ErrorReply.WRONG_TYPE;
    }

    private RedisHashKeys getRedisHashKeys(String key) {
        var keysKey = RedisHashKeys.keysKey(key);

        var keysValueBytes = get(slot(keysKey), false, CompressedValue.SP_TYPE_HASH);
        if (keysValueBytes == null) {
            return null;
        }

        return RedisHashKeys.decode(keysValueBytes);
    }

    long saveRedisHashKeys(RedisHashKeys rhk, String key) {
        return saveRedisHashKeys(rhk, key, CompressedValue.NO_EXPIRE);
    }

    /**
     * @param expireAt the absolute expire time in milliseconds, {@link CompressedValue#NO_EXPIRE} for no expire
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    long saveRedisHashKeys(RedisHashKeys rhk, String key, long expireAt) {
        final short keysKeySlot = BaseCommand.slot(RedisHashKeys.keysKey(key), slotNumber).slot();
        var lsn = saveRedisHashKeys(shardContext(keysKeySlot), shardOpts(), rhk, key, slotNumber, expireAt);
        recordWrite(keysKeySlot, lsn);
        return lsn;
    }

    /**
     * Saves the hash field-keys blob on the target worker.
     * <p>
     * {@code slotNumber} is explicit because the instance form resolved {@code slot(keysKey)} from
     * {@code this.slotNumber}, and {@code DictMap.getInstance()} replaces the instance field a static
     * cannot read.
     *
     * @param ctx        the target worker's context
     * @param opts       the origin's options
     * @param rhk        the field keys to store
     * @param key        the hash key
     * @param slotNumber the total slot number
     * @param expireAt   the absolute expire time in milliseconds
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    static long saveRedisHashKeys(ShardContext ctx, ShardOpts opts, RedisHashKeys rhk, String key,
                                  short slotNumber, long expireAt) {
        var keysKey = RedisHashKeys.keysKey(key);
        var slotWithKeyHash = BaseCommand.slot(keysKey, slotNumber);

        if (rhk.isEmpty()) {
            return ShardStorage.removeDelay(ctx, opts, slotWithKeyHash);
        }

        var keyPrefixOrSuffix = TrainSampleJob.keyPrefixOrSuffixGroup(key);
        var preferDict = DictMap.getInstance().getDict(keyPrefixOrSuffix);
        if (preferDict == null) {
            preferDict = Dict.SELF_ZSTD_DICT;
        }
        return ShardStorage.set(ctx, opts, rhk.encode(preferDict), slotWithKeyHash, CompressedValue.SP_TYPE_HASH, expireAt, false);
    }

    private RedisHH getRedisHH(SlotWithKeyHash slotWithKeyHash) {
        var encodedBytes = get(slotWithKeyHash, false, CompressedValue.SP_TYPE_HH);
        if (encodedBytes == null) {
            return null;
        }

        return RedisHH.decode(encodedBytes);
    }

    long saveRedisHH(RedisHH rhh, SlotWithKeyHash slotWithKeyHash) {
        return saveRedisHH(rhh, slotWithKeyHash, CompressedValue.NO_EXPIRE);
    }

    /**
     * @param expireAt the absolute expire time in milliseconds, {@link CompressedValue#NO_EXPIRE} for no expire
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    long saveRedisHH(RedisHH rhh, SlotWithKeyHash slotWithKeyHash, long expireAt) {
        var lsn = saveRedisHH(shardContext(slotWithKeyHash.slot()), shardOpts(), rhh, slotWithKeyHash, expireAt);
        recordWrite(slotWithKeyHash.slot(), lsn);
        return lsn;
    }

    /**
     * Saves the hash member-together value on the target worker.
     *
     * @param ctx             the target worker's context
     * @param opts            the origin's options
     * @param rhh             the value to store
     * @param slotWithKeyHash the key's slot and hash
     * @param expireAt        the absolute expire time in milliseconds
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    static long saveRedisHH(ShardContext ctx, ShardOpts opts, RedisHH rhh, SlotWithKeyHash slotWithKeyHash,
                            long expireAt) {
        if (rhh.isEmpty()) {
            return ShardStorage.removeDelay(ctx, opts, slotWithKeyHash);
        }

        var keyPrefixOrSuffix = TrainSampleJob.keyPrefixOrSuffixGroup(slotWithKeyHash.rawKey());
        var preferDict = DictMap.getInstance().getDict(keyPrefixOrSuffix);
        if (preferDict == null) {
            preferDict = Dict.SELF_ZSTD_DICT;
        }
        return ShardStorage.set(ctx, opts, rhh.encode(preferDict), slotWithKeyHash, CompressedValue.SP_TYPE_HH, expireAt, false);
    }

    static boolean isUseHH(byte[] keyBytes) {
        int checkPrefixLength = RedisHH.PREFER_MEMBER_NOT_TOGETHER_KEY_PREFIX.length;
        if (keyBytes.length > checkPrefixLength) {
            // check prefix match
            if (Arrays.equals(keyBytes, 0, checkPrefixLength,
                    RedisHH.PREFER_MEMBER_NOT_TOGETHER_KEY_PREFIX, 0, checkPrefixLength)) {
                return false;
            }
        }
        return LocalPersist.getInstance().getIsHashSaveMemberTogether();
    }

    private Reply hdel() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        ArrayList<String> fields = new ArrayList<>();
        for (int i = 2; i < data.length; i++) {
            var fieldBytes = data[i];
            if (fieldBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }

            fields.add(new String(fieldBytes));
        }

        if (isUseHH(keyBytes)) {
            return hdel2(fields);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);
        if (rhk == null) {
            return IntegerReply.REPLY_0;
        }

        int removed = 0;
        for (var field : fields) {
            if (rhk.remove(field)) {
                removed++;

                var fieldKey = RedisHashKeys.fieldKey(key, field);
                var slotWithKeyHashThisField = slot(fieldKey);
                removeDelay(slotWithKeyHashThisField);
            }
        }

        saveRedisHashKeys(rhk, key);
        return new IntegerReply(removed);
    }

    private Reply hdel2(ArrayList<String> fields) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);
        if (rhh == null) {
            return IntegerReply.REPLY_0;
        }

        var removed = 0;
        for (var field : fields) {
            if (rhh.remove(field)) {
                removed++;
            }
        }

        saveRedisHH(rhh, slotWithKeyHash);
        return new IntegerReply(removed);
    }

    private Reply hello() {
        boolean isResp3 = SocketInspector.isResp3(socket);
        boolean isResp3Old = isResp3;
        if (data.length > 1) {
            var ver = new String(data[1]);
            if ("3".equals(ver)) {
                SocketInspector.setResp3(socket, true);
                isResp3 = true;
            } else if ("2".equals(ver)) {
                SocketInspector.setResp3(socket, false);
                isResp3 = false;
            } else {
                return ErrorReply.NOPROTO;
            }
        }

        if (data.length > 2) {
            for (int i = 2; i < data.length; i++) {
                var arg = new String(data[i]).toLowerCase();
                if ("auth".equals(arg)) {
                    if (i + 2 >= data.length) {
                        return ErrorReply.SYNTAX;
                    }

                    var user = new String(data[i + 1]);
                    var password = new String(data[i + 2]);

                    // acl check
                    var u = aclUsers.get(user);
                    if (u == null || !u.isOn() || !u.checkPassword(password)) {
                        var clientInfo = ((TcpSocket) socket).getRemoteAddress().toString();
                        AclUsers.recordAclLog("auth", "auth", user, user, clientInfo);
                        SocketInspector.setResp3(socket, isResp3Old);
                        return ErrorReply.AUTH_FAILED;
                    }

                    SocketInspector.setAuthUser(socket, user);
                    i += 2;
                } else if ("setname".equals(arg)) {
                    if (i + 1 >= data.length) {
                        return ErrorReply.SYNTAX;
                    }

                    var clientName = new String(data[i + 1]);
                    var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
                    veloUserData.setClientName(clientName);
                    i += 1;
                }
            }
        }

        var replies = new Reply[14];
        replies[0] = new BulkReply("server");
        replies[1] = new BulkReply("velo");
        replies[2] = new BulkReply("version");
        replies[3] = new BulkReply("1.0.0");
        replies[4] = new BulkReply("proto");
        replies[5] = new IntegerReply(3);
        replies[6] = new BulkReply("id");
        replies[7] = new IntegerReply(socket.hashCode());
        replies[8] = new BulkReply("mode");
        // no sentinel
        replies[9] = new BulkReply(ConfForGlobal.clusterEnabled ? "cluster" : "standalone");

        replies[10] = new BulkReply("role");
        var firstOneSlot = localPersist.currentThreadFirstOneSlot();
        var isSlave = firstOneSlot.isAsSlave();
        replies[11] = new BulkReply(isSlave ? "replica" : "master");

        replies[12] = new BulkReply("modules");
        replies[13] = MultiBulkReply.EMPTY;

        return new MultiBulkReply(replies, isResp3, false);
    }

    private Reply hexists() {
        if (data.length != 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        var fieldBytes = data[2];

        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        if (fieldBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        if (isUseHH(keyBytes)) {
            return hexists2(fieldBytes);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var field = new String(fieldBytes);
        var fieldKey = RedisHashKeys.fieldKey(key, field);
        return exists(slot(fieldKey)) ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;

//        var rhk = getRedisHashKeys(keyBytes);
//        if (rhk == null) {
//            return IntegerReply.REPLY_0;
//        }
//
//        return rhk.contains(new String(fieldBytes)) ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
    }

    private Reply hexists2(byte[] fieldBytes) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var encodedBytes = get(slotWithKeyHash, false, CompressedValue.SP_TYPE_HH);
        if (encodedBytes == null) {
            return IntegerReply.REPLY_0;
        }

        final String[] fieldToFind = {new String(fieldBytes)};
        final boolean[] isFind = {false};
        RedisHH.iterate(encodedBytes, true, (field, value, expireAt) -> {
            if (field.equals(fieldToFind[0])) {
                isFind[0] = true;
                return true;
            }
            return false;
        });

        return isFind[0] ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
    }

    @VisibleForTesting
    static final IntegerReply FIELD_NOT_FOUND = new IntegerReply(-2);
    private static final IntegerReply FIELD_HAS_NO_EXPIRE = new IntegerReply(-1);

    private Reply hIterateFields(boolean isPersist, boolean isMilliseconds, boolean isTtl) {
        // HPERSIST key FIELDS numfields field [field ...]
        // HEXPIRETIME key FIELDS numfields field [field ...]
        // HPEXPIRETIME key FIELDS numfields field [field ...]
        // HTTL key FIELDS numfields field [field ...]
        // HPTTL key FIELDS numfields field [field ...]
        if (data.length < 5) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        if (!"fields".equalsIgnoreCase(new String(data[2]))) {
            return ErrorReply.SYNTAX;
        }

        int numFields;
        try {
            numFields = Integer.parseInt(new String(data[3]));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }

        // the field count must match the number of arguments, the comparison is
        // done in long math to avoid an integer overflow
        if (data.length != 4L + numFields) {
            return ErrorReply.SYNTAX;
        }

        // validate field lengths
        ArrayList<String> fields = new ArrayList<>();
        for (int i = 0; i < numFields; i++) {
            if (data[4 + i].length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            fields.add(new String(data[4 + i]));
        }

        if (isUseHH(keyBytes)) {
            return hIterateFields2(fields, isPersist, isMilliseconds, isTtl);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);
        if (rhk == null) {
            var replies = new Reply[numFields];
            for (int i = 0; i < numFields; i++) {
                replies[i] = FIELD_NOT_FOUND;
            }
            return new MultiBulkReply(replies);
        }

        boolean ttlCacheModified = false;
        var replies = new Reply[numFields];
        for (int i = 0; i < numFields; i++) {
            var field = fields.get(i);
            var isFieldExist = rhk.contains(field);
            if (!isFieldExist) {
                replies[i] = FIELD_NOT_FOUND;
                continue;
            }

            var fieldKey = RedisHashKeys.fieldKey(key, field);
            var fieldSlotWithKeyHash = slot(fieldKey);
            var fieldCv = getCv(fieldSlotWithKeyHash);
            if (fieldCv == null) {
                // may be expired at just this time
                replies[i] = FIELD_NOT_FOUND;
                continue;
            }

            var fieldExpireAt = fieldCv.getExpireAt();
            if (fieldExpireAt == CompressedValue.NO_EXPIRE) {
                replies[i] = FIELD_HAS_NO_EXPIRE;
                continue;
            }

            if (isPersist) {
                // remove expiration
                fieldCv.setSeq(shardContext(fieldSlotWithKeyHash.slot()).snowFlake().nextId());
                fieldCv.setExpireAt(CompressedValue.NO_EXPIRE);
                setCv(fieldCv, fieldSlotWithKeyHash);
                rhk.putCachedExpireAt(field, CompressedValue.NO_EXPIRE);
                ttlCacheModified = true;

                replies[i] = IntegerReply.REPLY_1;
            } else if (isTtl) {
                var ttlMillis = fieldExpireAt - System.currentTimeMillis();
                replies[i] = isMilliseconds ? new IntegerReply(ttlMillis) : new IntegerReply(ttlMillis / 1000);
            } else {
                // get expire time
                replies[i] = isMilliseconds ? new IntegerReply(fieldExpireAt) : new IntegerReply(fieldExpireAt / 1000);
            }
        }

        if (ttlCacheModified) {
            saveRedisHashKeys(rhk, key);
        }

        return new MultiBulkReply(replies);
    }

    private Reply hIterateFields2(ArrayList<String> fields, boolean isPersist, boolean isMilliseconds, boolean isTtl) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);
        if (rhh == null) {
            var replies = new Reply[fields.size()];
            for (int i = 0; i < fields.size(); i++) {
                replies[i] = FIELD_NOT_FOUND;
            }
            return new MultiBulkReply(replies);
        }

        var numFields = fields.size();
        var map = rhh.getMap();

        var replies = new Reply[numFields];
        for (int i = 0; i < numFields; i++) {
            var field = fields.get(i);
            var isFieldExist = map.containsKey(field);
            if (!isFieldExist) {
                replies[i] = FIELD_NOT_FOUND;
                continue;
            }

            var fieldExpireAt = rhh.getExpireAt(field);
            if (fieldExpireAt == CompressedValue.NO_EXPIRE) {
                replies[i] = FIELD_HAS_NO_EXPIRE;
                continue;
            }

            if (isPersist) {
                // remove expiration
                rhh.putExpireAt(field, CompressedValue.NO_EXPIRE);
                replies[i] = IntegerReply.REPLY_1;
            } else if (isTtl) {
                var ttlMillis = fieldExpireAt - System.currentTimeMillis();
                replies[i] = isMilliseconds ? new IntegerReply(ttlMillis) : new IntegerReply(ttlMillis / 1000);
            } else {
                // get expire time
                replies[i] = isMilliseconds ? new IntegerReply(fieldExpireAt) : new IntegerReply(fieldExpireAt / 1000);
            }
        }

        if (isPersist) {
            saveRedisHH(rhh, slotWithKeyHash);
        }
        return new MultiBulkReply(replies);
    }

    private Reply hexpire(boolean isAt, boolean isMilliseconds) {
        // HEXPIRE key seconds [NX | XX | GT | LT] FIELDS numfields field [field ...]
        // HPEXPIRE key milliseconds [NX | XX | GT | LT] FIELDS numfields field [field ...]
        // HEXPIREAT key timestamp [NX | XX | GT | LT] FIELDS numfields field [field ...]
        // HPEXPIREAT key timestamp [NX | XX | GT | LT] FIELDS numfields field [field ...]
        if (data.length < 6) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var timeBytes = data[2];
        long timeValue;
        try {
            timeValue = Long.parseLong(new String(timeBytes));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }

        final long now = System.currentTimeMillis();
        var timeOption = isAt ? (isMilliseconds ? "pxat" : "exat") : (isMilliseconds ? "px" : "ex");
        var expireAt = computeFieldExpireAt(timeOption, timeValue, now);
        if (expireAt < 0) {
            // a negative or an overflowing time is not valid
            return invalidExpireTime();
        }

        // parse options (NX | XX | GT | LT)
        boolean isNx = false;
        boolean isXx = false;
        boolean isGt = false;
        boolean isLt = false;
        int fieldsIndex = 3;

        if (data.length > 3) {
            var optionBytes = data[3];
            var option = new String(optionBytes);
            if ("nx".equalsIgnoreCase(option)) {
                isNx = true;
                fieldsIndex = 4;
            } else if ("xx".equalsIgnoreCase(option)) {
                isXx = true;
                fieldsIndex = 4;
            } else if ("gt".equalsIgnoreCase(option)) {
                isGt = true;
                fieldsIndex = 4;
            } else if ("lt".equalsIgnoreCase(option)) {
                isLt = true;
                fieldsIndex = 4;
            }
        }

        // check for fields keyword
        if (data.length <= fieldsIndex || !"fields".equalsIgnoreCase(new String(data[fieldsIndex]))) {
            return ErrorReply.SYNTAX;
        }
        fieldsIndex++;

        // data.length > 6
        assert data.length > fieldsIndex;
        int numFields;
        try {
            numFields = Integer.parseInt(new String(data[fieldsIndex]));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }
        fieldsIndex++;

        // the field count must match the number of arguments, the comparison is
        // done in long math to avoid an integer overflow
        if (data.length != (long) fieldsIndex + numFields) {
            return ErrorReply.SYNTAX;
        }

        // validate field lengths
        ArrayList<String> fields = new ArrayList<>();
        for (int i = 0; i < numFields; i++) {
            if (data[fieldsIndex + i].length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            fields.add(new String(data[fieldsIndex + i]));
        }

        if (isUseHH(keyBytes)) {
            return hexpire2(expireAt, now, isNx, isXx, isGt, isLt, fields);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);
        if (rhk == null) {
            var replies = new Reply[numFields];
            for (int i = 0; i < numFields; i++) {
                replies[i] = FIELD_NOT_FOUND;
            }
            return new MultiBulkReply(replies);
        }

        boolean ttlCacheModified = false;
        var replies = new Reply[numFields];
        for (int i = 0; i < numFields; i++) {
            var field = fields.get(i);
            var isFieldExist = rhk.contains(field);
            if (!isFieldExist) {
                replies[i] = FIELD_NOT_FOUND;
                continue;
            }

            var fieldKey = RedisHashKeys.fieldKey(key, field);
            var fieldSlotWithKeyHash = slot(fieldKey);
            var fieldCv = getCv(fieldSlotWithKeyHash);
            if (fieldCv == null) {
                // may be expired at just this time
                replies[i] = FIELD_NOT_FOUND;
                continue;
            }

            var fieldExpireAt = fieldCv.getExpireAt();
            // check conditions
            if (skipSetExpireAt(expireAt, isNx, isXx, isGt, isLt, replies, i, fieldExpireAt)) {
                continue;
            }

            if (expireAt <= now) {
                // the time is in the past, the field is deleted and redis answers 2
                removeDelay(fieldSlotWithKeyHash);
                rhk.remove(field);
                ttlCacheModified = true;
                replies[i] = new IntegerReply(2);
                continue;
            }

            // set expiration
            fieldCv.setSeq(shardContext(fieldSlotWithKeyHash.slot()).snowFlake().nextId());
            fieldCv.setExpireAt(expireAt);
            setCv(fieldCv, fieldSlotWithKeyHash);
            rhk.putCachedExpireAt(field, expireAt);
            ttlCacheModified = true;

            replies[i] = IntegerReply.REPLY_1;
        }

        if (ttlCacheModified) {
            saveRedisHashKeys(rhk, key);
        }

        return new MultiBulkReply(replies);
    }

    private boolean skipSetExpireAt(long expireAt, boolean isNx, boolean isXx, boolean isGt, boolean isLt, Reply[] replies, int fieldIndex, long fieldExpireAt) {
        if (isNx && fieldExpireAt != CompressedValue.NO_EXPIRE) {
            replies[fieldIndex] = IntegerReply.REPLY_0;
            return true;
        }
        if (isXx && fieldExpireAt == CompressedValue.NO_EXPIRE) {
            replies[fieldIndex] = IntegerReply.REPLY_0;
            return true;
        }
        if (isGt && fieldExpireAt != CompressedValue.NO_EXPIRE && fieldExpireAt >= expireAt) {
            replies[fieldIndex] = IntegerReply.REPLY_0;
            return true;
        }
        if (isLt && fieldExpireAt != CompressedValue.NO_EXPIRE && fieldExpireAt <= expireAt) {
            replies[fieldIndex] = IntegerReply.REPLY_0;
            return true;
        }
        return false;
    }

    private Reply hexpire2(long expireAt, long now, boolean isNx, boolean isXx, boolean isGt, boolean isLt,
                           ArrayList<String> fields) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);
        if (rhh == null) {
            var replies = new Reply[fields.size()];
            for (int i = 0; i < fields.size(); i++) {
                replies[i] = FIELD_NOT_FOUND;
            }
            return new MultiBulkReply(replies);
        }

        var numFields = fields.size();
        var map = rhh.getMap();

        var replies = new Reply[numFields];
        for (int i = 0; i < numFields; i++) {
            var field = fields.get(i);
            var isFieldExist = map.containsKey(field);
            if (!isFieldExist) {
                replies[i] = FIELD_NOT_FOUND;
                continue;
            }

            var fieldExpireAt = rhh.getExpireAt(field);
            // check conditions
            if (skipSetExpireAt(expireAt, isNx, isXx, isGt, isLt, replies, i, fieldExpireAt)) {
                continue;
            }

            if (expireAt <= now) {
                // the time is in the past, the field is deleted and redis answers 2
                rhh.remove(field);
                replies[i] = new IntegerReply(2);
                continue;
            }

            // set expiration
            rhh.putExpireAt(field, expireAt);
            replies[i] = IntegerReply.REPLY_1;
        }

        saveRedisHH(rhh, slotWithKeyHash);
        return new MultiBulkReply(replies);
    }

    private Reply hget(boolean onlyReturnLength) {
        if (data.length != 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        var fieldBytes = data[2];

        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        if (fieldBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        if (isUseHH(keyBytes)) {
            return hget2(fieldBytes, onlyReturnLength);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var field = new String(fieldBytes);
        var fieldKey = RedisHashKeys.fieldKey(key, field);
        var sFieldKey = slot(fieldKey);
        var fieldCv = getCv(sFieldKey);

        if (fieldCv == null) {
            return onlyReturnLength ? IntegerReply.REPLY_0 : NilReply.INSTANCE;
        }

        var fieldValueBytes = getValueBytesByCv(fieldCv, sFieldKey);
        return onlyReturnLength ? new IntegerReply(fieldValueBytes.length) : new BulkReply(fieldValueBytes);
    }

    private Reply hget2(byte[] fieldBytes, boolean onlyReturnLength) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var encodedBytes = get(slotWithKeyHash, false, CompressedValue.SP_TYPE_HH);
        if (encodedBytes == null) {
            return onlyReturnLength ? IntegerReply.REPLY_0 : NilReply.INSTANCE;
        }

        final String[][] fieldToFind = {{new String(fieldBytes)}};
        final byte[][] fieldValueBytes = {null};
        RedisHH.iterate(encodedBytes, true, (field, value, expireAt) -> {
            if (field.equals(fieldToFind[0][0])) {
                fieldValueBytes[0] = value;
                return true;
            }
            return false;
        });

        var fieldValueByte = fieldValueBytes[0];
        if (fieldValueByte == null) {
            return onlyReturnLength ? IntegerReply.REPLY_0 : NilReply.INSTANCE;
        }
        return onlyReturnLength ? new IntegerReply(fieldValueByte.length) : new BulkReply(fieldValueByte);
    }

    private Reply hgetall() {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        if (isUseHH(keyBytes)) {
            return hgetall2();
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);
        if (rhk == null) {
            return MultiBulkReply.EMPTY;
        }

        var liveFields = rhk.liveFieldsByCache();
        if (liveFields.isEmpty()) {
            return MultiBulkReply.EMPTY;
        }

        var replies = new Reply[liveFields.size() * 2];
        int i = 0;
        for (var field : liveFields) {
            var fieldKey = RedisHashKeys.fieldKey(key, field);
            var sFieldKey = slot(fieldKey);
            var fieldCv = getCv(sFieldKey);
            replies[i++] = new BulkReply(field);
            replies[i++] = fieldCv == null ? NilReply.INSTANCE : new BulkReply(getValueBytesByCv(fieldCv, sFieldKey));
        }
        return new MultiBulkReply(replies);
    }

    private Reply hgetall2() {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);
        if (rhh == null) {
            return MultiBulkReply.EMPTY;
        }

        var map = rhh.getMap();
        if (map.isEmpty()) {
            return MultiBulkReply.EMPTY;
        }

        var replies = new Reply[map.size() * 2];
        int i = 0;
        for (var entry : map.entrySet()) {
            replies[i++] = new BulkReply(entry.getKey());
            replies[i++] = new BulkReply(entry.getValue());
        }
        return new MultiBulkReply(replies);
    }

    private Reply hgetdel() {
        if (data.length < 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        if (!"fields".equalsIgnoreCase(new String(data[2]))) {
            return ErrorReply.SYNTAX;
        }

        int numFields;
        try {
            numFields = Integer.parseInt(new String(data[3]));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }

        if (numFields <= 0) {
            return ErrorReply.INVALID_INTEGER;
        }

        // the field count must match the number of arguments, the comparison is
        // done in long math to avoid an integer overflow
        if (data.length != 4L + numFields) {
            return ErrorReply.SYNTAX;
        }

        ArrayList<String> fields = new ArrayList<>();
        for (int i = 0; i < numFields; i++) {
            var fieldBytes = data[4 + i];
            if (fieldBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            fields.add(new String(fieldBytes));
        }

        if (isUseHH(keyBytes)) {
            return hgetdel2(fields);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);
        if (rhk == null) {
            var replies = new Reply[numFields];
            for (int i = 0; i < numFields; i++) {
                replies[i] = NilReply.INSTANCE;
            }
            return new MultiBulkReply(replies);
        }

        var replies = new Reply[numFields];
        boolean anyRemoved = false;
        for (int i = 0; i < numFields; i++) {
            var field = fields.get(i);
            var fieldKey = RedisHashKeys.fieldKey(key, field);
            var sFieldKey = slot(fieldKey);
            var fieldCv = getCv(sFieldKey);
            if (fieldCv == null) {
                replies[i] = NilReply.INSTANCE;
            } else {
                replies[i] = new BulkReply(getValueBytesByCv(fieldCv, sFieldKey));
            }

            if (rhk.remove(field)) {
                anyRemoved = true;
                removeDelay(sFieldKey);
            }
        }

        if (anyRemoved) {
            saveRedisHashKeys(rhk, key);
        }

        return new MultiBulkReply(replies);
    }

    private Reply hgetdel2(ArrayList<String> fields) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);
        if (rhh == null) {
            var replies = new Reply[fields.size()];
            for (int i = 0; i < fields.size(); i++) {
                replies[i] = NilReply.INSTANCE;
            }
            return new MultiBulkReply(replies);
        }

        var replies = new Reply[fields.size()];
        for (int i = 0; i < fields.size(); i++) {
            var field = fields.get(i);
            var value = rhh.get(field);
            replies[i] = value == null ? NilReply.INSTANCE : new BulkReply(value);
            rhh.remove(field);
        }

        saveRedisHH(rhh, slotWithKeyHash);
        return new MultiBulkReply(replies);
    }

    private Reply hgetex() {
        if (data.length < 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        long expireAt = CompressedValue.NO_EXPIRE;
        boolean hasExpireOption = false;
        int fieldsIndex = 2;

        if ("fields".equalsIgnoreCase(new String(data[fieldsIndex]))) {
            fieldsIndex++;
        } else {
            hasExpireOption = true;
            var option = new String(data[fieldsIndex]).toLowerCase();
            if ("ex".equals(option) || "px".equals(option) || "exat".equals(option) || "pxat".equals(option)) {
                long timeValue;
                try {
                    timeValue = Long.parseLong(new String(data[fieldsIndex + 1]));
                } catch (NumberFormatException e) {
                    return ErrorReply.INVALID_INTEGER;
                }
                var computedExpireAt = computeFieldExpireAt(option, timeValue, System.currentTimeMillis());
                if (computedExpireAt < 0) {
                    // a negative or an overflowing time is not valid
                    return invalidExpireTime();
                }
                expireAt = computedExpireAt;
                fieldsIndex += 2;
            } else if ("persist".equals(option)) {
                fieldsIndex += 1;
            } else {
                return ErrorReply.SYNTAX;
            }

            if (data.length <= fieldsIndex || !"fields".equalsIgnoreCase(new String(data[fieldsIndex]))) {
                return ErrorReply.SYNTAX;
            }
            fieldsIndex++;
        }

        if (data.length <= fieldsIndex) {
            return ErrorReply.SYNTAX;
        }

        int numFields;
        try {
            numFields = Integer.parseInt(new String(data[fieldsIndex]));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }
        fieldsIndex++;

        if (numFields <= 0) {
            return ErrorReply.INVALID_INTEGER;
        }

        // the field count must match the number of arguments, the comparison is
        // done in long math to avoid an integer overflow
        if (data.length != (long) fieldsIndex + numFields) {
            return ErrorReply.SYNTAX;
        }

        ArrayList<String> fieldList = new ArrayList<>();
        for (int i = 0; i < numFields; i++) {
            var fieldBytes = data[fieldsIndex + i];
            if (fieldBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            fieldList.add(new String(fieldBytes));
        }

        if (isUseHH(keyBytes)) {
            return hgetex2(fieldList, expireAt, hasExpireOption);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);
        if (rhk == null) {
            var replies = new Reply[numFields];
            for (int i = 0; i < numFields; i++) {
                replies[i] = NilReply.INSTANCE;
            }
            return new MultiBulkReply(replies);
        }

        var replies = new Reply[numFields];
        boolean ttlCacheModified = false;
        for (int i = 0; i < numFields; i++) {
            var field = fieldList.get(i);
            var fieldKey = RedisHashKeys.fieldKey(key, field);
            var sFieldKey = slot(fieldKey);
            var fieldCv = getCv(sFieldKey);
            if (fieldCv == null) {
                replies[i] = NilReply.INSTANCE;
            } else {
                replies[i] = new BulkReply(getValueBytesByCv(fieldCv, sFieldKey));
            }

            if (hasExpireOption && fieldCv != null) {
                fieldCv.setSeq(shardContext(sFieldKey.slot()).snowFlake().nextId());
                fieldCv.setExpireAt(expireAt);
                setCv(fieldCv, sFieldKey);
                rhk.putCachedExpireAt(field, expireAt);
                ttlCacheModified = true;
            }
        }

        if (ttlCacheModified) {
            saveRedisHashKeys(rhk, key);
        }

        return new MultiBulkReply(replies);
    }

    private Reply hgetex2(ArrayList<String> fields, long expireAt, boolean hasExpireOption) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);
        if (rhh == null) {
            var replies = new Reply[fields.size()];
            for (int i = 0; i < fields.size(); i++) {
                replies[i] = NilReply.INSTANCE;
            }
            return new MultiBulkReply(replies);
        }

        var replies = new Reply[fields.size()];
        for (int i = 0; i < fields.size(); i++) {
            var field = fields.get(i);
            var value = rhh.get(field);
            replies[i] = value == null ? NilReply.INSTANCE : new BulkReply(value);
        }

        if (hasExpireOption) {
            for (var field : fields) {
                rhh.putExpireAt(field, expireAt);
            }
            saveRedisHH(rhh, slotWithKeyHash);
        }

        return new MultiBulkReply(replies);
    }

    private Reply hincrby(boolean isFloat) {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        var fieldBytes = data[2];
        var byBytes = data[3];

        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        if (fieldBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        long by = 0;
        double byFloat = 0;
        if (isFloat) {
            try {
                byFloat = Double.parseDouble(new String(byBytes));
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_FLOAT;
            }
            if (!Double.isFinite(byFloat)) {
                // infinity and nan are not valid float values
                return ErrorReply.NAN_OR_INFINITY;
            }
        } else {
            try {
                by = Long.parseLong(new String(byBytes));
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }
        }

        if (isUseHH(keyBytes)) {
            return hincrby2(fieldBytes, by, byFloat, isFloat);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var field = new String(fieldBytes);
        var fieldKey = RedisHashKeys.fieldKey(key, field);

        var rhk = getRedisHashKeys(key);

        byte[][] dd = {null, Wal.keyBytes(fieldKey)};
        var dGroup = new DGroup(cmd, dd, socket);
        dGroup.from(this);
        dGroup.setSlotWithKeyHashListParsed(dGroup.parseSlots("decr", dd, slotNumber));

        Reply reply;
        if (isFloat) {
            reply = hincrbyFloatSplit(slot(fieldKey), byFloat);
        } else {
            reply = dGroup.decrBy(-by, 0, false);
        }

        if (!(reply instanceof ErrorReply)) {
            // the field index must exist, otherwise the written field is invisible
            // to every aggregate command, like hlen, hgetall, hkeys and hdel
            if (rhk == null) {
                rhk = new RedisHashKeys();
            }
            rhk.add(field);
            // redis keeps the field ttl on hincrby, so the cached ttl of the index
            // stays unchanged, but an expired field is recreated without a ttl by
            // the increment, so its stale cached ttl must be cleared, otherwise the
            // point reads and the aggregate commands disagree about the field
            var cachedExpireAt = rhk.getCachedExpireAt(field);
            if (cachedExpireAt != CompressedValue.NO_EXPIRE && cachedExpireAt < System.currentTimeMillis()) {
                rhk.clearCachedExpireAt(field);
            }
            saveRedisHashKeys(rhk, key);
        }

        return reply;
    }

    /**
     * The arithmetic keeps the full precision, like redis does, the global double scale is a
     * display setting and must not be used here.
     *
     * @param fieldSlot the field key
     * @param byFloat   the increment
     * @return the new value as a bulk string, like redis replies it, or the error reply
     */
    private Reply hincrbyFloatSplit(SlotWithKeyHash fieldSlot, double byFloat) {
        var cv = getCv(fieldSlot);
        var currentValue = BigDecimal.ZERO;
        if (cv != null) {
            if (cv.isTypeNumber()) {
                var doubleValue = cv.numberValue().doubleValue();
                if (!Double.isFinite(doubleValue)) {
                    // infinity and nan are not valid float values
                    return ErrorReply.INVALID_FLOAT;
                }
                currentValue = BigDecimal.valueOf(doubleValue);
            } else if (cv.isCompressed()) {
                return ErrorReply.INVALID_FLOAT;
            } else {
                try {
                    currentValue = BigDecimal.valueOf(Double.parseDouble(new String(cv.getCompressedData())));
                } catch (NumberFormatException e) {
                    return ErrorReply.INVALID_FLOAT;
                }
            }
        }

        var newValue = formatFloatValue(currentValue.add(BigDecimal.valueOf(byFloat)));
        // redis keeps the ttl of the field
        var expireAt = cv == null ? CompressedValue.NO_EXPIRE : cv.getExpireAt();
        set(newValue.getBytes(), fieldSlot, CompressedValue.NULL_DICT_SEQ, expireAt);
        return new BulkReply(newValue);
    }

    /**
     * @param value the value
     * @return the value formatted like redis does it, without the trailing zeros
     */
    private static String formatFloatValue(BigDecimal value) {
        var stripped = value.stripTrailingZeros();
        if (stripped.scale() < 0) {
            // a value like 1E+3 is 1000
            stripped = stripped.setScale(0);
        }
        return stripped.toPlainString();
    }

    private Reply hincrby2(byte[] fieldBytes, long by, double byFloat, boolean isByFloat) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);
        if (rhh == null) {
            rhh = new RedisHH();
        }

        var field = new String(fieldBytes);
        var fieldValueBytes = rhh.get(field);

        if (fieldValueBytes == null) {
            if (isByFloat) {
                var newValue = formatFloatValue(BigDecimal.valueOf(byFloat));
                var newValueBytes = newValue.getBytes();
                rhh.put(field, newValueBytes);

                saveRedisHH(rhh, slotWithKeyHash);
                return new BulkReply(newValue);
            } else {
                var newValueBytes = String.valueOf(by).getBytes();
                rhh.put(field, newValueBytes);

                saveRedisHH(rhh, slotWithKeyHash);
                return new IntegerReply(by);
            }
        } else {
            final var NOT_NUMBER_REPLY = isByFloat ? ErrorReply.INVALID_FLOAT : ErrorReply.INVALID_INTEGER;

            double doubleValue = 0;
            long longValue = 0;
            try {
                var numberStr = new String(fieldValueBytes);
                if (isByFloat) {
                    doubleValue = Double.parseDouble(numberStr);
                    if (!Double.isFinite(doubleValue)) {
                        // infinity and nan are not valid float values
                        return NOT_NUMBER_REPLY;
                    }
                } else {
                    longValue = Long.parseLong(numberStr);
                }
            } catch (NumberFormatException e) {
                return NOT_NUMBER_REPLY;
            }

            if (isByFloat) {
                var newValue = formatFloatValue(BigDecimal.valueOf(doubleValue).add(BigDecimal.valueOf(byFloat)));
                var newValueBytes = newValue.getBytes();
                rhh.put(field, newValueBytes);

                saveRedisHH(rhh, slotWithKeyHash);
                return new BulkReply(newValue);
            } else {
                if (by > 0) {
                    if (longValue > Long.MAX_VALUE - by) {
                        // the result is greater than the max long value
                        return ErrorReply.INCR_DECR_OVERFLOW;
                    }
                } else if (by < 0) {
                    if (longValue < Long.MIN_VALUE - by) {
                        // the result is less than the min long value
                        return ErrorReply.INCR_DECR_OVERFLOW;
                    }
                }
                long newValue = longValue + by;
                var newValueBytes = String.valueOf(newValue).getBytes();
                rhh.put(field, newValueBytes);

                saveRedisHH(rhh, slotWithKeyHash);
                return new IntegerReply(newValue);
            }
        }
    }

    private Reply hkeys(boolean onlyReturnSize) {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        if (isUseHH(keyBytes)) {
            return hkeys2(onlyReturnSize);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();

        var rhk = getRedisHashKeys(key);
        if (rhk == null) {
            return onlyReturnSize ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
        }

        var liveFields = rhk.liveFieldsByCache();

        if (onlyReturnSize) {
            return new IntegerReply(liveFields.size());
        }

        if (liveFields.isEmpty()) {
            return MultiBulkReply.EMPTY;
        }

        var replies = new Reply[liveFields.size()];
        int i = 0;
        for (var field : liveFields) {
            replies[i++] = new BulkReply(field);
        }
        return new MultiBulkReply(replies);
    }

    private Reply hkeys2(boolean onlyReturnSize) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var encodedBytes = get(slotWithKeyHash, false, CompressedValue.SP_TYPE_HH);
        if (encodedBytes == null) {
            return onlyReturnSize ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
        }

        var rhh = RedisHH.decode(encodedBytes);
        var size = rhh.size();
        if (size == 0) {
            return onlyReturnSize ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
        }

        if (onlyReturnSize) {
            return new IntegerReply(size);
        }

        var replies = new Reply[size];
        final int[] i = {0};
        rhh.iterate((field, value, expireAt) -> {
            replies[i[0]++] = new BulkReply(field);
            return false;
        });
        return new MultiBulkReply(replies);
    }

    private Reply hmget() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var fields = new ArrayList<String>();
        for (int i = 2; i < data.length; i++) {
            var fieldBytes = data[i];
            if (fieldBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }

            fields.add(new String(fieldBytes));
        }

        if (isUseHH(keyBytes)) {
            return hmget2(fields);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();

        var replies = new Reply[fields.size()];
        int i = 0;
        for (var field : fields) {
            var fieldKey = RedisHashKeys.fieldKey(key, field);
            var fieldValueBytes = get(slot(fieldKey));
            replies[i++] = fieldValueBytes == null ? NilReply.INSTANCE : new BulkReply(fieldValueBytes);
        }
        return new MultiBulkReply(replies);
    }

    private Reply hmget2(ArrayList<String> fields) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);

        var replies = new Reply[fields.size()];
        int i = 0;
        for (var field : fields) {
            var fieldValueBytes = rhh == null ? null : rhh.get(field);
            replies[i++] = fieldValueBytes == null ? NilReply.INSTANCE : new BulkReply(fieldValueBytes);
        }
        return new MultiBulkReply(replies);
    }

    private Reply hmset(boolean isHset) {
        if (data.length < 4 || data.length % 2 != 0) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        LinkedHashMap<String, byte[]> fieldValues = new LinkedHashMap<>();
        for (int i = 2; i < data.length; i += 2) {
            var fieldBytes = data[i];
            var fieldValueBytes = data[i + 1];
            if (fieldBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            if (fieldValueBytes.length > CompressedValue.VALUE_MAX_LENGTH) {
                return ErrorReply.VALUE_TOO_LONG;
            }

            fieldValues.put(new String(fieldBytes), fieldValueBytes);
        }

        if (isUseHH(keyBytes)) {
            return hmset2(fieldValues, isHset);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);
        if (rhk == null) {
            rhk = new RedisHashKeys();
        }

        int newFieldsCount = 0;
        for (var entry : fieldValues.entrySet()) {
            if (rhk.size() >= RedisHashKeys.HASH_MAX_SIZE) {
                return ErrorReply.HASH_SIZE_TO_LONG;
            }

            var field = entry.getKey();
            var fieldKey = RedisHashKeys.fieldKey(key, field);
            var fieldValueBytes = entry.getValue();
            var slotWithKeyHashThisField = slot(fieldKey);
            set(fieldValueBytes, slotWithKeyHashThisField);
            rhk.putCachedExpireAt(field, CompressedValue.NO_EXPIRE);

            if (rhk.add(field)) {
                newFieldsCount++;
            }
        }

        saveRedisHashKeys(rhk, key);
        if (isHset) {
            return new IntegerReply(newFieldsCount);
        } else {
            return OKReply.INSTANCE;
        }
    }

    private Reply hmset2(LinkedHashMap<String, byte[]> fieldValues, boolean isHset) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);
        if (rhh == null) {
            rhh = new RedisHH();
        }

        int newFieldsCount = 0;
        for (var entry : fieldValues.entrySet()) {
            if (rhh.size() >= RedisHashKeys.HASH_MAX_SIZE) {
                return ErrorReply.HASH_SIZE_TO_LONG;
            }

            var isNew = rhh.get(entry.getKey()) == null;
            // redis clears the field ttl when the value is overwritten
            rhh.put(entry.getKey(), entry.getValue(), CompressedValue.NO_EXPIRE);
            if (isNew) {
                newFieldsCount++;
            }
        }

        saveRedisHH(rhh, slotWithKeyHash);
        if (isHset) {
            return new IntegerReply(newFieldsCount);
        } else {
            return OKReply.INSTANCE;
        }
    }

    private Reply hsetex() {
        if (data.length < 5) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        boolean fnx = false;
        boolean fxx = false;
        int idx = 2;

        var option = new String(data[idx]);
        if ("fnx".equalsIgnoreCase(option)) {
            fnx = true;
            idx++;
        } else if ("fxx".equalsIgnoreCase(option)) {
            fxx = true;
            idx++;
        }

        long expireAt = CompressedValue.NO_EXPIRE;
        boolean hasExpireOption = false;
        boolean keepttl = false;

        var expOption = new String(data[idx]).toLowerCase();
        if ("ex".equals(expOption) || "px".equals(expOption) || "exat".equals(expOption) || "pxat".equals(expOption)) {
            long timeValue;
            try {
                timeValue = Long.parseLong(new String(data[idx + 1]));
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }
            var computedExpireAt = computeFieldExpireAt(expOption, timeValue, System.currentTimeMillis());
            if (computedExpireAt < 0) {
                // a negative or an overflowing time is not valid
                return invalidExpireTime();
            }
            expireAt = computedExpireAt;
            hasExpireOption = true;
            idx += 2;
        } else if ("keepttl".equals(expOption)) {
            keepttl = true;
            idx++;
        }

        if (data.length <= idx || !"fields".equalsIgnoreCase(new String(data[idx]))) {
            return ErrorReply.SYNTAX;
        }
        idx++;

        if (data.length <= idx) {
            return ErrorReply.SYNTAX;
        }

        int numFields;
        try {
            numFields = Integer.parseInt(new String(data[idx]));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }
        idx++;

        if (numFields <= 0) {
            return ErrorReply.INVALID_INTEGER;
        }

        // the field count must match the number of arguments, the comparison is
        // done in long math to avoid an integer overflow
        if (data.length != (long) idx + numFields * 2L) {
            return ErrorReply.SYNTAX;
        }

        LinkedHashMap<String, byte[]> fieldValues = new LinkedHashMap<>();
        for (int i = 0; i < numFields; i++) {
            var fieldBytes = data[idx++];
            var valueBytes = data[idx++];
            if (fieldBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            fieldValues.put(new String(fieldBytes), valueBytes);
        }

        if (isUseHH(keyBytes)) {
            return hsetex2(fieldValues, fnx, fxx, expireAt, hasExpireOption, keepttl);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);

        // fnx and fxx are hash level conditions, all the fields are set or none
        // of them is set
        var now = System.currentTimeMillis();
        if (fnx || fxx) {
            for (var field : fieldValues.keySet()) {
                // an expired field does not exist, redis creates it again
                var fieldExists = rhk != null && rhk.contains(field) && rhk.isLiveByCache(field, now);
                if (fnx && fieldExists) {
                    return IntegerReply.REPLY_0;
                }
                if (fxx && !fieldExists) {
                    return IntegerReply.REPLY_0;
                }
            }
        }

        if (rhk == null) {
            rhk = new RedisHashKeys();
        }

        for (var entry : fieldValues.entrySet()) {
            var field = entry.getKey();
            var value = entry.getValue();

            var fieldKey = RedisHashKeys.fieldKey(key, field);
            var sFieldKey = slot(fieldKey);

            long fieldExpireAt;
            if (keepttl) {
                // redis retains the ttl of the field when keepttl is used
                fieldExpireAt = rhk.getCachedExpireAt(field);
                if (fieldExpireAt != CompressedValue.NO_EXPIRE && fieldExpireAt < now) {
                    // the field was expired, the new value has no ttl
                    fieldExpireAt = CompressedValue.NO_EXPIRE;
                }
            } else {
                fieldExpireAt = expireAt;
            }
            set(value, sFieldKey, CompressedValue.NULL_DICT_SEQ, fieldExpireAt);

            rhk.add(field);
            rhk.putCachedExpireAt(field, fieldExpireAt);
        }

        saveRedisHashKeys(rhk, key);
        return IntegerReply.REPLY_1;
    }

    private Reply hsetex2(LinkedHashMap<String, byte[]> fieldValues, boolean fnx, boolean fxx,
                          long expireAt, boolean hasExpireOption, boolean keepttl) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);

        // fnx and fxx are hash level conditions, all the fields are set or none
        // of them is set
        if (fnx || fxx) {
            for (var field : fieldValues.keySet()) {
                // an expired field does not exist, redis creates it again
                var fieldExists = rhh != null && rhh.get(field) != null;
                if (fnx && fieldExists) {
                    return IntegerReply.REPLY_0;
                }
                if (fxx && !fieldExists) {
                    return IntegerReply.REPLY_0;
                }
            }
        }

        if (rhh == null) {
            rhh = new RedisHH();
        }

        for (var entry : fieldValues.entrySet()) {
            var field = entry.getKey();
            var value = entry.getValue();

            if (keepttl) {
                // redis retains the ttl of the field when keepttl is used
                rhh.put(field, value);
            } else {
                rhh.put(field, value, expireAt);
            }
        }

        saveRedisHH(rhh, slotWithKeyHash);
        return IntegerReply.REPLY_1;
    }

    private Reply hrandfield() {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        // the count is the second argument, withvalues is the third one
        int count = 1;
        boolean withValues = false;
        boolean hasCount = false;
        if (data.length >= 3) {
            try {
                count = Integer.parseInt(new String(data[2]));
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }
            if (count == Integer.MIN_VALUE) {
                return ErrorReply.INVALID_INTEGER;
            }
            hasCount = true;

            if (data.length == 4) {
                if (!"withvalues".equalsIgnoreCase(new String(data[3]))) {
                    return ErrorReply.SYNTAX;
                }
                withValues = true;
            } else if (data.length > 4) {
                return ErrorReply.SYNTAX;
            }
        }

        if (isUseHH(keyBytes)) {
            return hrandfield2(count, withValues, hasCount);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);
        if (rhk == null) {
            // a missing key replies with an empty array when a count is given
            return hasCount ? MultiBulkReply.EMPTY : NilReply.INSTANCE;
        }

        var liveFields = rhk.liveFieldsByCache();
        if (liveFields.isEmpty()) {
            return hasCount ? MultiBulkReply.EMPTY : NilReply.INSTANCE;
        }

        int size = liveFields.size();
        if (count > size) {
            count = size;
        }
        int absCount = Math.abs(count);
        if (absCount == 0) {
            return MultiBulkReply.EMPTY;
        }

        ArrayList<Integer> indexes = getRandIndex(count, size, absCount);

        if (!hasCount) {
            // without a count redis replies with the field itself
            return new BulkReply(liveFields.get(indexes.getFirst()));
        }

        var replies = new Reply[withValues ? absCount * 2 : absCount];
        int i = 0;
        for (int index : indexes) {
            var field = liveFields.get(index);
            replies[i++] = new BulkReply(field);
            if (withValues) {
                var fieldKey = RedisHashKeys.fieldKey(key, field);
                var fieldValueBytes = get(slot(fieldKey));
                replies[i++] = fieldValueBytes == null ? NilReply.INSTANCE : new BulkReply(fieldValueBytes);
            }
        }
        return new MultiBulkReply(replies);
    }

    private Reply hrandfield2(int count, boolean withValues, boolean hasCount) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);
        if (rhh == null) {
            // a missing key replies with an empty array when a count is given
            return hasCount ? MultiBulkReply.EMPTY : NilReply.INSTANCE;
        }

        var map = rhh.getMap();
        if (map.isEmpty()) {
            return hasCount ? MultiBulkReply.EMPTY : NilReply.INSTANCE;
        }

        int size = map.size();
        if (count > size) {
            count = size;
        }
        int absCount = Math.abs(count);
        if (absCount == 0) {
            return MultiBulkReply.EMPTY;
        }

        ArrayList<Integer> indexes = getRandIndex(count, size, absCount);

        var entries = new ArrayList<>(map.entrySet());
        if (!hasCount) {
            // without a count redis replies with the field itself
            return new BulkReply(entries.get(indexes.getFirst()).getKey());
        }

        var replies = new Reply[withValues ? absCount * 2 : absCount];
        int i = 0;
        for (int index : indexes) {
            var entry = entries.get(index);
            replies[i++] = new BulkReply(entry.getKey());
            if (withValues) {
                replies[i++] = new BulkReply(entry.getValue());
            }
        }
        return new MultiBulkReply(replies);
    }

    @NotNull
    static ArrayList<Integer> getRandIndex(int count, int size, int absCount) {
        ArrayList<Integer> indexes = new ArrayList<>(absCount);
        if (absCount == 0) {
            return indexes;
        }
        if (count == size) {
            // need not random, return all fields
            for (int i = 0; i < size; i++) {
                indexes.add(i);
            }
        } else {
            boolean canUseSameField = count < 0;
            var rand = ThreadLocalRandom.current();
            if (canUseSameField) {
                for (int i = 0; i < absCount; i++) {
                    indexes.add(rand.nextInt(size));
                }
            } else if (absCount * 2 >= size) {
                // partial Fisher-Yates avoids O(N^2) collision retries when sampling most of the collection
                var pool = new int[size];
                for (int i = 0; i < size; i++) {
                    pool[i] = i;
                }
                for (int i = 0; i < absCount; i++) {
                    int pick = i + rand.nextInt(size - i);
                    int chosen = pool[pick];
                    pool[pick] = pool[i];
                    indexes.add(chosen);
                }
            } else {
                var seen = new HashSet<Integer>(absCount * 2);
                while (indexes.size() < absCount) {
                    int index = rand.nextInt(size);
                    if (seen.add(index)) {
                        indexes.add(index);
                    }
                }
            }
        }
        return indexes;
    }

    private Reply hscan() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var cursorBytes = data[2];
        var cursor = new String(cursorBytes);
        long cursorLong;
        try {
            cursorLong = Long.parseLong(cursor);
        } catch (NumberFormatException e) {
            return new ErrorReply("invalid cursor");
        }

        // redis checks the key type before validating the options;
        // defer big-string body loading until after type and option validation pass
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var useHH = isUseHH(keyBytes);
        CompressedValue hhCv = null;
        if (useHH) {
            hhCv = getCv(slotWithKeyHash, false);
            if (hhCv != null && hhCv.getRealDictSeqOrSpType() != CompressedValue.SP_TYPE_HH) {
                return ErrorReply.WRONG_TYPE;
            }
        } else {
            var typeReply = checkSplitKeyType(slotWithKeyHash);
            if (typeReply != null) {
                return typeReply;
            }
        }

        String matchPattern = null;
        int count = 10;
        boolean noValues = false;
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
                } else if ("novalues".equals(tmp)) {
                    noValues = true;
                } else {
                    return ErrorReply.SYNTAX;
                }
            }
        }

        if (useHH) {
            return hscan2(hhCv, slotWithKeyHash, cursorLong, matchPattern, count, noValues);
        }

        // performance bad
        if (!noValues) {
            return ErrorReply.NOT_SUPPORT;
        }

        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);
        if (rhk == null || rhk.isEmpty()) {
            return MultiBulkReply.SCAN_EMPTY;
        }

        var liveFields = rhk.liveFieldsByCache();
        if (liveFields.isEmpty()) {
            return MultiBulkReply.SCAN_EMPTY;
        }

        long skipCount = cursorLong;

        ArrayList<String> matchFields = new ArrayList<>();
        int loopCount = 0;
        for (var field : liveFields) {
            loopCount++;
            if (!KeyLoader.isKeyMatch(field, matchPattern)) {
                continue;
            }

            if (skipCount > 0) {
                skipCount--;
                continue;
            }

            matchFields.add(field);
            if (matchFields.size() >= count) {
                break;
            }
        }

        if (matchFields.isEmpty()) {
            return MultiBulkReply.SCAN_EMPTY;
        }

        var replies = new Reply[matchFields.size()];
        int i = 0;
        for (var field : matchFields) {
            replies[i++] = new BulkReply(field);
        }

        var isEnd = loopCount == liveFields.size();
        var nextCursor = String.valueOf(isEnd ? 0L : cursorLong + matchFields.size());
        // always end
        return new MultiBulkReply(new Reply[]{new BulkReply(nextCursor), new MultiBulkReply(replies)});
    }

    private Reply hscan2(CompressedValue cv, SlotWithKeyHash slotWithKeyHash,
                         long cursorLong, String matchPattern, int count, boolean noValues) {
        if (cv == null) {
            return MultiBulkReply.SCAN_EMPTY;
        }
        var rhh = RedisHH.decode(getValueBytesByCv(cv, slotWithKeyHash));
        if (rhh.isEmpty()) {
            return MultiBulkReply.SCAN_EMPTY;
        }

        long skipCount = cursorLong;

        ArrayList<String> matchFields = new ArrayList<>();
        int loopCount = 0;
        for (var entry : rhh.getMap().entrySet()) {
            loopCount++;
            var field = entry.getKey();
            if (!KeyLoader.isKeyMatch(field, matchPattern)) {
                continue;
            }

            if (skipCount > 0) {
                skipCount--;
                continue;
            }

            matchFields.add(field);
            if (matchFields.size() >= count) {
                break;
            }
        }

        if (matchFields.isEmpty()) {
            return MultiBulkReply.SCAN_EMPTY;
        }

        var replies = new Reply[noValues ? matchFields.size() : matchFields.size() * 2];
        int i = 0;
        for (var field : matchFields) {
            replies[i++] = new BulkReply(field);
            if (!noValues) {
                replies[i++] = new BulkReply(rhh.get(field));
            }
        }

        var isEnd = loopCount == rhh.size();
        var nextCursor = String.valueOf(isEnd ? 0L : cursorLong + matchFields.size());
        return new MultiBulkReply(new Reply[]{new BulkReply(nextCursor), new MultiBulkReply(replies)});
    }

    private Reply hsetnx() {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        var fieldBytes = data[2];
        var fieldValueBytes = data[3];

        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        if (fieldBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        if (fieldValueBytes.length > CompressedValue.VALUE_MAX_LENGTH) {
            return ErrorReply.VALUE_TOO_LONG;
        }

        if (isUseHH(keyBytes)) {
            return hsetnx2(fieldBytes, fieldValueBytes);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);
        if (rhk == null) {
            rhk = new RedisHashKeys();
        }

        var field = new String(fieldBytes);
        // an expired field does not exist, redis creates it again
        if (rhk.contains(field) && rhk.isLiveByCache(field, System.currentTimeMillis())) {
            return IntegerReply.REPLY_0;
        }

        var fieldKey = RedisHashKeys.fieldKey(key, field);
        var slotWithKeyHashThisField = slot(fieldKey);

        if (exists(slotWithKeyHashThisField)) {
            throw new IllegalStateException("Hash field cv exists, key=" + key + ", field=" + field);
//            return IntegerReply.REPLY_0;
        }

        set(fieldValueBytes, slotWithKeyHashThisField);
        rhk.add(field);
        // the new field has no ttl, the stale cached ttl must be removed
        rhk.putCachedExpireAt(field, CompressedValue.NO_EXPIRE);
        saveRedisHashKeys(rhk, key);
        return IntegerReply.REPLY_1;
    }

    private Reply hsetnx2(byte[] fieldBytes, byte[] fieldValueBytes) {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);
        if (rhh == null) {
            rhh = new RedisHH();
        }

        var field = new String(fieldBytes);
        if (rhh.get(field) != null) {
            return IntegerReply.REPLY_0;
        }

        rhh.put(field, fieldValueBytes);
        saveRedisHH(rhh, slotWithKeyHash);
        return IntegerReply.REPLY_1;
    }

    private Reply hvals() {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        if (isUseHH(keyBytes)) {
            return hvals2();
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var typeReply = checkSplitKeyType(slotWithKeyHash);
        if (typeReply != null) {
            return typeReply;
        }
        var key = slotWithKeyHash.rawKey();
        var rhk = getRedisHashKeys(key);
        if (rhk == null) {
            return MultiBulkReply.EMPTY;
        }

        var liveFields = rhk.liveFieldsByCache();
        if (liveFields.isEmpty()) {
            return MultiBulkReply.EMPTY;
        }

        var replies = new Reply[liveFields.size()];
        int i = 0;
        for (var field : liveFields) {
            var fieldKey = RedisHashKeys.fieldKey(key, field);
            var fieldValueBytes = get(slot(fieldKey));
            replies[i++] = fieldValueBytes == null ? NilReply.INSTANCE : new BulkReply(fieldValueBytes);
        }
        return new MultiBulkReply(replies);
    }

    private Reply hvals2() {
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhh = getRedisHH(slotWithKeyHash);
        if (rhh == null) {
            return MultiBulkReply.EMPTY;
        }

        var map = rhh.getMap();
        if (map.isEmpty()) {
            return MultiBulkReply.EMPTY;
        }

        var replies = new Reply[map.size()];
        int i = 0;
        for (var entry : map.entrySet()) {
            replies[i++] = new BulkReply(entry.getValue());
        }
        return new MultiBulkReply(replies);
    }
}
