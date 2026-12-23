package io.velo.command;

import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.promise.Promise;
import io.activej.promise.Promises;
import io.velo.BaseCommand;
import io.velo.CompressedValue;
import io.velo.ShardOpts;
import io.velo.ShardStorage;
import io.velo.SlotHub;
import io.velo.Utils;
import io.velo.WriteAttribution;
import io.velo.dyn.CachedGroovyClassLoader;
import io.velo.dyn.RefreshLoader;
import io.velo.persist.Wal;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;
import io.velo.reply.MultiBulkReply;
import io.velo.reply.NilReply;
import io.velo.reply.OKReply;
import io.velo.reply.Reply;
import org.jetbrains.annotations.VisibleForTesting;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.RestoreParams;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Handles Redis commands starting with letter 'M'.
 * This includes commands like MANAGE, MGET, MSET, MIGRATE, MOVE.
 */
public class MGroup extends BaseCommand {
    static {
        CommandRegistry.register(new CommandEntry(
                "manage", -2,
                Set.of("admin", "loading", "stale"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@slow"),
                "server",
                "A container for Velo management commands.",
                "1.0.0", null));
        CommandRegistry.register(new CommandEntry(
                "mget", -2,
                Set.of("readonly", "fast"),
                1, -1, 1,
                Set.of("@read", "@string", "@fast"),
                "string",
                "Get the values of all the given keys.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "migrate", -6,
                Set.of("write"),
                0, 0, 0,
                Set.of("@keyspace", "@write", "@slow", "@dangerous"),
                "generic",
                "Atomically transfer a key from one instance to another.",
                "2.6.0", "This command actually executes a series of commands"));
        CommandRegistry.register(new CommandEntry(
                "move", 3,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@keyspace", "@write", "@fast"),
                "generic",
                "Move a key to another database.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "mset", -3,
                Set.of("write", "denyoom"),
                1, -1, 2,
                Set.of("@write", "@string", "@slow"),
                "string",
                "Set multiple keys to multiple values.",
                "1.0.1", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "msetnx", -3,
                Set.of("write", "denyoom"),
                1, -1, 2,
                Set.of("@write", "@string", "@slow"),
                "string",
                "Set multiple keys to multiple values, only if none of the keys exist.",
                "1.0.1", "O(N)"));
    }

    /**
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public MGroup(String cmd, byte[][] data, ITcpSocket socket) {
        super(cmd, data, socket);
    }

    private final CachedGroovyClassLoader cl = CachedGroovyClassLoader.getInstance();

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

        if ("manage".equals(cmd)) {
            var scriptText = RefreshLoader.getScriptText("/dyn/src/io/velo/script/ManageCommandParseSlots.groovy");

            var variables = new HashMap<String, Object>();
            variables.put("cmd", cmd);
            variables.put("data", data);
            variables.put("slotNumber", slotNumber);

            return (ArrayList<SlotWithKeyHash>) cl.eval(scriptText, variables);
        }

        if ("mget".equals(cmd)) {
            if (data.length < 2) {
                return slotWithKeyHashList;
            }
            addToSlotWithKeyHashList(slotWithKeyHashList, data, slotNumber, BaseCommand.KeyIndexBegin1);
            return slotWithKeyHashList;
        }

        if ("mset".equals(cmd) || "msetnx".equals(cmd)) {
            if (data.length < 3 || data.length % 2 == 0) {
                return slotWithKeyHashList;
            }
            addToSlotWithKeyHashList(slotWithKeyHashList, data, slotNumber, BaseCommand.KeyIndexBegin1Step2);
            return slotWithKeyHashList;
        }

        if ("migrate".equals(cmd)) {
            // the migrated keys are inside the command line, register them so the request is
            // routed to the slot worker that owns them
            var args = parseMigrateArgs(data);
            if (args == null) {
                return slotWithKeyHashList;
            }
            for (var key : args.keys()) {
                slotWithKeyHashList.add(slot(key, slotNumber));
            }
            return slotWithKeyHashList;
        }

        return slotWithKeyHashList;
    }

    /**
     * The parsed MIGRATE command line.
     *
     * @param isCopy        whether the copy option is present
     * @param isReplace     whether the replace option is present
     * @param authUsername  the auth2 username, null when the option is not present
     * @param authPassword  the auth or auth2 password, null when the option is not present
     * @param key           the key argument, the single key form
     * @param keys          the keys to migrate
     * @param hasKeysOption whether the keys option is present
     */
    record MigrateArgs(boolean isCopy, boolean isReplace, String authUsername, String authPassword,
                       String key, ArrayList<String> keys, boolean hasKeysOption) {
    }

    /**
     * Parses the options of a MIGRATE command line.
     * <p>
     * The keys to migrate are inside the command line, they are the arguments of the keys option
     * or the key argument of the single key form.
     *
     * @param data the command arguments, the command name is at index 0
     * @return the parsed arguments, null when the command line is invalid
     */
    private static MigrateArgs parseMigrateArgs(byte[][] data) {
        if (data.length < 6) {
            return null;
        }

        boolean isCopy = false;
        boolean isReplace = false;
        String authUsername = null;
        String authPassword = null;
        var keys = new ArrayList<String>();
        boolean hasKeysOption = false;

        for (int i = 6; i < data.length; i++) {
            var arg = new String(data[i]);
            if (arg.equalsIgnoreCase("keys")) {
                hasKeysOption = true;
                for (int j = i + 1; j < data.length; j++) {
                    keys.add(new String(data[j]));
                }
                break;
            }
            if (arg.equalsIgnoreCase("copy")) {
                isCopy = true;
            } else if (arg.equalsIgnoreCase("replace")) {
                isReplace = true;
            } else if (arg.equalsIgnoreCase("auth")) {
                // the auth option has one argument, the password
                if (i + 1 >= data.length) {
                    return null;
                }
                i++;
                authPassword = new String(data[i]);
            } else if (arg.equalsIgnoreCase("auth2")) {
                // the auth2 option has two arguments, the username and the password
                if (i + 2 >= data.length) {
                    return null;
                }
                i++;
                authUsername = new String(data[i]);
                i++;
                authPassword = new String(data[i]);
            } else {
                return null;
            }
        }

        var key = new String(data[3]);
        if (!hasKeysOption && !key.isEmpty()) {
            // the single key form, the key argument is the key to migrate
            keys.add(key);
        }
        return new MigrateArgs(isCopy, isReplace, authUsername, authPassword, key, keys, hasKeysOption);
    }

    /**
     * Handles the command and returns the reply.
     *
     * @return the reply for this command
     */
    @Override
    public CommandResult handle() {
        if ("manage".equals(cmd)) {
            return manage();
        }

        if ("mget".equals(cmd)) {
            return mget();
        }

        if ("migrate".equals(cmd)) {
            return migrate();
        }

        if ("move".equals(cmd)) {
            return ErrorReply.NOT_SUPPORT;
        }

        if ("mset".equals(cmd)) {
            return mset();
        }

        if ("msetnx".equals(cmd)) {
            return msetnx();
        }

        // the command is not implemented, redis answers an unknown command error
        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    record IndexAndSlotWithKeyHash(int index, SlotWithKeyHash slotWithKeyHash) {
    }

    record ValueBytesAndSlotWithKeyHash(byte[] valueBytes, SlotWithKeyHash slotWithKeyHash) {
    }

    private record ValueBytesAndIndex(byte[] valueBytes, int index) {
    }

    @VisibleForTesting
    CommandResult mget() {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        if (!isCrossRequestWorker) {
            var replies = new Reply[data.length - 1];
            for (int i = 1, j = 0; i < data.length; i++, j++) {
                var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
                var cv = getCv(slotWithKeyHash);
                if (cv == null || !cv.isTypeString()) {
                    replies[j] = NilReply.INSTANCE;
                } else {
                    var valueBytes = getValueBytesByCv(cv, slotWithKeyHash);
                    replies[j] = new BulkReply(valueBytes);
                }
            }
            return new MultiBulkReply(replies);
        }

        final int keyCount = data.length - 1;
        ArrayList<IndexAndSlotWithKeyHash> list = new ArrayList<>();
        for (int i = 1, j = 0; i < data.length; i++, j++) {
            var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
            list.add(new IndexAndSlotWithKeyHash(j, slotWithKeyHash));
        }

        final ShardOpts opts = shardOpts();
        ArrayList<Promise<ArrayList<ValueBytesAndIndex>>> promises = new ArrayList<>();
        var groupBySlot = list.stream().collect(Collectors.groupingBy(one -> one.slotWithKeyHash.slot()));
        for (var entry : groupBySlot.entrySet()) {
            var slot = entry.getKey();
            var subList = entry.getValue();

            var oneSlot = localPersist.oneSlot(slot);
            var p = SlotHub.invoke(slot, servicesSnapshot(), ctx -> {
                ArrayList<ValueBytesAndIndex> valueList = new ArrayList<>();
                for (var one : subList) {
                    var cv = ShardStorage.getCv(ctx, opts, one.slotWithKeyHash, true);
                    byte[] valueBytes;
                    if (cv == null || !cv.isTypeString()) {
                        valueBytes = null;
                    } else {
                        valueBytes = ShardStorage.getValueBytesByCv(ctx, opts, cv, one.slotWithKeyHash);
                    }
                    valueList.add(new ValueBytesAndIndex(valueBytes, one.index));
                }
                return valueList;
            });
            promises.add(p);
        }

        var asyncReply = new AsyncReply();

        Promises.all(promises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("mget error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("mget", e));
                return;
            }

            ArrayList<ValueBytesAndIndex> valueList = new ArrayList<>();
            for (var p : promises) {
                valueList.addAll(p.getResult());
            }

            var replies = new Reply[keyCount];
            for (var one : valueList) {
                var index = one.index();
                var valueBytes = one.valueBytes();
                if (valueBytes == null) {
                    replies[index] = NilReply.INSTANCE;
                } else {
                    replies[index] = new BulkReply(valueBytes);
                }
            }
            asyncReply.complete(new MultiBulkReply(replies));
        });

        return asyncReply;
    }

    /**
     * Checks the key and the value lengths of a MSET or MSETNX command.
     *
     * @param data the command arguments, the keys are at the odd indexes and the values at the even ones
     * @return the error reply when a key or a value is too long, null when all the lengths are ok
     */
    private static Reply checkMSetLength(byte[][] data) {
        for (int i = 1; i < data.length; i += 2) {
            if (data[i].length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            if (data[i + 1].length > CompressedValue.VALUE_MAX_LENGTH) {
                return ErrorReply.VALUE_TOO_LONG;
            }
        }
        return null;
    }

    @VisibleForTesting
    CommandResult mset() {
        if (data.length < 3 || data.length % 2 == 0) {
            return ErrorReply.FORMAT;
        }

        var lengthError = checkMSetLength(data);
        if (lengthError != null) {
            return lengthError;
        }

        if (!isCrossRequestWorker) {
            for (int i = 1, j = 0; i < data.length; i += 2, j++) {
                var valueBytes = data[i + 1];
                var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
                set(valueBytes, slotWithKeyHash);
            }
            return OKReply.INSTANCE;
        }

        ArrayList<ValueBytesAndSlotWithKeyHash> list = new ArrayList<>();
        for (int i = 1, j = 0; i < data.length; i += 2, j++) {
            var valueBytes = data[i + 1];
            var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
            list.add(new ValueBytesAndSlotWithKeyHash(valueBytes, slotWithKeyHash));
        }

        final ShardOpts opts = shardOpts();
        ArrayList<Promise<Long>> promises = new ArrayList<>();
        // filled together with promises, so index i of one is index i of the other
        ArrayList<Short> promiseSlots = new ArrayList<>();
        var groupBySlot = list.stream().collect(Collectors.groupingBy(one -> one.slotWithKeyHash.slot()));
        for (var entry : groupBySlot.entrySet()) {
            var slot = entry.getKey();
            var subList = entry.getValue();

            var oneSlot = localPersist.oneSlot(slot);
            Promise<Long> p = SlotHub.invoke(slot, servicesSnapshot(), ctx -> {
                long maxLsn = 0L;
                for (var one : subList) {
                    maxLsn = Math.max(maxLsn, ShardStorage.set(ctx, opts, one.valueBytes, one.slotWithKeyHash, 0, 0L, false));
                }
                return maxLsn;
            });
            promises.add(p);
            promiseSlots.add(slot);
        }

        var asyncReply = new AsyncReply();

        Promises.all(promises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("mset error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("mset", e));
                return;
            }

            // before asyncReply.complete: the completion publishes the attributions to the net worker
            for (int i = 0; i < promises.size(); i++) {
                recordWrite(promiseSlots.get(i), promises.get(i).getResult());
            }

            asyncReply.complete(OKReply.INSTANCE);
        });

        return asyncReply;
    }

    @VisibleForTesting
    CommandResult msetnx() {
        if (data.length < 3 || data.length % 2 == 0) {
            return ErrorReply.FORMAT;
        }

        var lengthError = checkMSetLength(data);
        if (lengthError != null) {
            return lengthError;
        }

        if (!isCrossRequestWorker) {
            for (int i = 1, j = 0; i < data.length; i += 2, j++) {
                var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
                if (exists(slotWithKeyHash)) {
                    return IntegerReply.REPLY_0;
                }
            }

            for (int i = 1, j = 0; i < data.length; i += 2, j++) {
                var valueBytes = data[i + 1];
                var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
                set(valueBytes, slotWithKeyHash);
            }
            return IntegerReply.REPLY_1;
        }

        ArrayList<ValueBytesAndSlotWithKeyHash> list = new ArrayList<>();
        for (int i = 1, j = 0; i < data.length; i += 2, j++) {
            var valueBytes = data[i + 1];
            var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
            list.add(new ValueBytesAndSlotWithKeyHash(valueBytes, slotWithKeyHash));
        }

        final ShardOpts opts = shardOpts();
        ArrayList<Promise<Boolean>> anyKeyExistsPromises = new ArrayList<>();
        var groupBySlot = list.stream().collect(Collectors.groupingBy(one -> one.slotWithKeyHash.slot()));
        for (var entry : groupBySlot.entrySet()) {
            var slot = entry.getKey();
            var subList = entry.getValue();

            var oneSlot = localPersist.oneSlot(slot);
            var p = SlotHub.invoke(slot, servicesSnapshot(), ctx -> {
                for (var one : subList) {
                    if (ShardStorage.exists(ctx, opts, one.slotWithKeyHash)) {
                        return true;
                    }
                }
                return false;
            });
            anyKeyExistsPromises.add(p);
        }

        var asyncReply = new AsyncReply();

        Promises.all(anyKeyExistsPromises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("msetnx error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("msetnx", e));
                return;
            }

            var anyKeyExists = anyKeyExistsPromises.stream().anyMatch(Promise::getResult);
            if (anyKeyExists) {
                asyncReply.complete(IntegerReply.REPLY_0);
                return;
            }

            final var fallback = servicesSnapshot();
            List<Promise<MsetnxSlotResult>> writePromises = new ArrayList<>();
            for (var entry : groupBySlot.entrySet()) {
                var slot = entry.getKey();
                var subList = entry.getValue();

                var oneSlot = localPersist.oneSlot(slot);
                Promise<MsetnxSlotResult> p = SlotHub.invoke(slot, fallback, ctx -> {
                    // the check and the write must run in the same slot task, so that no other
                    // command can create the key between them, the key of another client must
                    // never be overwritten by the msetnx command
                    for (var one : subList) {
                        if (ShardStorage.exists(ctx, opts, one.slotWithKeyHash)) {
                            return new MsetnxSlotResult(slot, false, 0L);
                        }
                    }
                    long maxLsn = 0L;
                    for (var one : subList) {
                        maxLsn = Math.max(maxLsn, ShardStorage.set(ctx, opts, one.valueBytes, one.slotWithKeyHash, 0, 0L, false));
                    }
                    return new MsetnxSlotResult(slot, true, maxLsn);
                });
                writePromises.add(p);
            }

            Promises.all(writePromises).whenComplete((writeResult, writeEx) -> {
                if (writeEx != null) {
                    log.error("msetnx write error={}", writeEx.getMessage());
                    asyncReply.completeExceptionally(Utils.wrapException("msetnx", writeEx));
                    return;
                }
                var allWritten = writePromises.stream().allMatch(p -> p.getResult().written());
                // before asyncReply.complete: the completion publishes the attributions to the net worker
                for (var p : writePromises) {
                    var result = p.getResult();
                    if (result.written()) {
                        recordWrite(result.slot(), result.maxLsn());
                    }
                }
                asyncReply.complete(allWritten ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0);
            });
        });

        return asyncReply;
    }

    private record DumpBytesAndTtlAndIndex(byte[] dumpBytes, long expireAt, int index) {
    }

    /**
     * The outcome of one slot's share of an {@code MSETNX}: whether that slot's keys were written, with the
     * highest binlog LSN of its writes so the request can attribute them.
     */
    private record MsetnxSlotResult(short slot, boolean written, long maxLsn) {
    }

    static final Reply NOKEY_REPLY = new BulkReply("NOKEY");

    /**
     * Parses the timeout of the migrate command.
     *
     * @param timeout the timeout argument
     * @return the timeout in milliseconds, a not positive timeout uses the default timeout of redis
     * @throws NumberFormatException when the timeout is not an integer
     */
    private static int parseMigrateTimeout(String timeout) {
        var timeoutMs = Long.parseLong(timeout);
        if (timeoutMs <= 0) {
            // redis uses a default timeout of 1000 ms
            return 1000;
        }
        return (int) Math.min(timeoutMs, Integer.MAX_VALUE);
    }

    private CommandResult migrate() {
        var args = parseMigrateArgs(data);
        if (args == null) {
            return ErrorReply.SYNTAX;
        }

        if (args.hasKeysOption() && !args.key().isEmpty()) {
            return ErrorReply.MIGRATE_KEY_NOT_EMPTY;
        }

        var keys = args.keys();
        if (keys.isEmpty()) {
            return ErrorReply.SYNTAX;
        }

        var host = new String(data[1]);
        int port;
        int destinationDb;
        int timeoutMs;
        try {
            port = Integer.parseInt(new String(data[2]));
            destinationDb = Integer.parseInt(new String(data[4]));
            timeoutMs = parseMigrateTimeout(new String(data[5]));
        } catch (NumberFormatException e) {
            log.warn("Migrate invalid argument, error={}", e.getMessage());
            return ErrorReply.INVALID_INTEGER;
        }

        boolean isCopy = args.isCopy();
        boolean isReplace = args.isReplace();
        String authUsername = args.authUsername();
        String authPassword = args.authPassword();

        // perf bad
        var jedisClientConfig = DefaultJedisClientConfig.builder().timeoutMillis(timeoutMs).build();
        Jedis jedisInit = null;
        try {
            jedisInit = new Jedis(host, port, jedisClientConfig);
            // redis authenticates before selecting the destination db
            if (authUsername != null) {
                jedisInit.auth(authUsername, authPassword);
            } else if (authPassword != null) {
                jedisInit.auth(authPassword);
            }
            jedisInit.select(destinationDb);
        } catch (Exception e) {
            if (jedisInit != null) {
                try {
                    jedisInit.close();
                } catch (Exception closeEx) {
                    log.warn("Close jedis on connect/auth/select error failed, host={}, port={}", host, port, closeEx);
                }
            }
            return new ErrorReply(e.getMessage());
        }
        final Jedis jedisTo = jedisInit;
        log.info("Connect to {}:{}", host, port);

        var restoreParams = new RestoreParams();
        restoreParams.absTtl();
        if (isReplace) {
            restoreParams.replace();
        }

        var dGroup = new DGroup(null, null, null);
        // still needed: the same-worker MIGRATE path below calls dGroup.dumpBytes(...), and the copy
        // must inherit this command's byPassGetSet and worker services. Only the CROSS-worker lambda
        // stopped using dGroup (it calls the static DGroup.dumpBytes(ctx, opts, ...) instead).
        dGroup.from(this);

        if (!isCrossRequestWorker) {
            int count = 0;
            try {
                for (var key : keys) {
                    var slotWithKeyHash = slot(key);
                    var cv = getCv(slotWithKeyHash);
                    if (cv == null) {
                        continue;
                    }

                    var dumpBytes = dGroup.dumpBytes(cv, slotWithKeyHash);
                    if (dumpBytes == null) {
                        continue;
                    }
                    if (DGroup.isTypeNotSupport(dumpBytes)) {
                        log.warn("Migrate skip key={}, type not support to dump", key);
                        continue;
                    }
                    long expireAt = cv.getExpireAt();
                    var result = jedisTo.restore(Wal.keyBytes(key), expireAt, dumpBytes, restoreParams);
                    if (!result.equals("OK")) {
                        log.warn("Migrate error={}, key={}", result, key);
                        continue;
                    }

                    count++;
                    if (!isCopy) {
                        // the copy option keeps the key on the source instance
                        removeDelay(slotWithKeyHash);
                    }
                }
                log.info("Migrate {} keys to {}:{}", count, host, port);

                return count != 0 ? OKReply.INSTANCE : NOKEY_REPLY;
            } catch (Exception e) {
                // the destination instance replied with an error
                log.error("Migrate error={}", e.getMessage());
                return new ErrorReply("Target instance replied with error: " + e.getMessage());
            } finally {
                jedisTo.close();
                log.info("Close jedis {}:{}", host, port);
            }
        } else {
            ArrayList<IndexAndSlotWithKeyHash> list = new ArrayList<>();
            for (int i = 0; i < keys.size(); i++) {
                var key = keys.get(i);
                var slotWithKeyHash = slot(key);
                list.add(new IndexAndSlotWithKeyHash(i, slotWithKeyHash));
            }

            final ShardOpts opts = shardOpts();
            final var fallback = servicesSnapshot();
            final short slotNumberFinal = slotNumber;
            ArrayList<Promise<ArrayList<DumpBytesAndTtlAndIndex>>> promises = new ArrayList<>();
            var groupBySlot = list.stream().collect(Collectors.groupingBy(one -> one.slotWithKeyHash.slot()));
            for (var entry : groupBySlot.entrySet()) {
                var slot = entry.getKey();
                var subList = entry.getValue();

                var oneSlot = localPersist.oneSlot(slot);
                var p = SlotHub.invoke(slot, fallback, ctx -> {
                    ArrayList<DumpBytesAndTtlAndIndex> dumpBytesList = new ArrayList<>();
                    for (var one : subList) {
                        var cv = ShardStorage.getCv(ctx, opts, one.slotWithKeyHash, true);
                        if (cv == null) {
                            continue;
                        }

                        var dumpBytes = DGroup.dumpBytes(ctx, opts, cv, one.slotWithKeyHash, slotNumberFinal);
                        if (dumpBytes == null) {
                            continue;
                        }
                        if (DGroup.isTypeNotSupport(dumpBytes)) {
                            log.warn("Migrate skip key={}, type not support to dump", one.slotWithKeyHash.rawKey());
                            continue;
                        }
                        dumpBytesList.add(new DumpBytesAndTtlAndIndex(dumpBytes, cv.getExpireAt(), one.index));
                    }
                    return dumpBytesList;
                });
                promises.add(p);
            }

            final var isCopyFinal = isCopy;
            var asyncReply = new AsyncReply();

            Promises.all(promises).whenComplete((r, e) -> {
                if (e != null) {
                    log.error("migrate error={}", e.getMessage());
                    asyncReply.completeExceptionally(Utils.wrapException("migrate", e));
                    jedisTo.close();
                    log.info("Close jedis {}:{}", host, port);
                    return;
                }

                try {
                    var count = 0;
                    // the source removals of a migrate without copy, one promise per removed key
                    ArrayList<Promise<WriteAttribution>> removals = new ArrayList<>();
                    for (var p : promises) {
                        for (var d : p.getResult()) {
                            var one = list.get(d.index);
                            var key = one.slotWithKeyHash.rawKey();
                            var result = jedisTo.restore(Wal.keyBytes(key), d.expireAt, d.dumpBytes, restoreParams);
                            if (!result.equals("OK")) {
                                log.warn("Migrate error={}, key={}", result, key);
                                continue;
                            }

                            count++;
                            if (!isCopyFinal) {
                                // the copy option keeps the key on the source instance. The removal runs on the
                                // key's owning slot worker and the reply waits for it, attributed on the request:
                                // a pipelined WAIT after this MIGRATE has to see the removal's lsn like any write
                                var slotWithKeyHash = one.slotWithKeyHash;
                                removals.add(SlotHub.invoke(slotWithKeyHash.slot(), fallback, ctx -> new WriteAttribution(
                                        slotWithKeyHash.slot(),
                                        ShardStorage.removeDelay(ctx, opts, slotWithKeyHash))));
                            }
                        }
                    }

                    var rr = count != 0 ? OKReply.INSTANCE : NOKEY_REPLY;
                    Promises.all(removals).whenComplete((result, removalError) -> {
                        if (removalError != null) {
                            // a failed removal must be reported, the key would stay on the source instance
                            log.error("Migrate remove source error={}", removalError.getMessage());
                            asyncReply.completeExceptionally(Utils.wrapException("migrate", removalError));
                            return;
                        }
                        // before asyncReply.complete: the completion publishes the attributions to the net worker
                        for (var removal : removals) {
                            var writeAttribution = removal.getResult();
                            recordWrite(writeAttribution.slot(), writeAttribution.lsn());
                        }
                        asyncReply.complete(rr);
                    });
                } catch (Exception ex) {
                    // the destination instance replied with an error, the reply must be sent to the client
                    log.error("Migrate error={}", ex.getMessage());
                    asyncReply.complete(new ErrorReply("Target instance replied with error: " + ex.getMessage()));
                } finally {
                    jedisTo.close();
                    log.info("Close jedis {}:{}", host, port);
                }
            });

            return asyncReply;
        }
    }

    private CommandResult manage() {
        var scriptText = RefreshLoader.getScriptText("/dyn/src/io/velo/script/ManageCommandHandle.groovy");

        var variables = new HashMap<String, Object>();
        variables.put("mGroup", this);
        return (CommandResult) cl.eval(scriptText, variables);
    }
}
