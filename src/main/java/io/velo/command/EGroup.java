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
import io.velo.dyn.CachedGroovyClassLoader;
import io.velo.dyn.RefreshLoader;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;
import io.velo.reply.Reply;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Handles Redis commands starting with letter 'E'.
 * This includes commands like ECHO, EVAL, EXISTS, EXPIRE, EXPIREAT, EXPIRETIME, etc.
 */
public class EGroup extends BaseCommand {
    private static ErrorReply invalidExpireTime(String cmd) {
        return new ErrorReply("invalid expire time in '" + cmd + "' command");
    }

    private static ErrorReply unsupportedOption(String opt) {
        return new ErrorReply("Unsupported option " + opt);
    }

    static {
        CommandRegistry.register(new CommandEntry(
                "echo", 2,
                Set.of("loading", "stale", "fast"),
                0, 0, 0,
                Set.of("@fast", "@connection"),
                "connection",
                "Returns the given string.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "exists", -2,
                Set.of("readonly", "fast"),
                1, -1, 1,
                Set.of("@keyspace", "@read", "@fast"),
                "generic",
                "Determine whether one or more keys exist.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "expire", -3,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@keyspace", "@write", "@fast"),
                "generic",
                "Set a key's time to live in seconds.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "expireat", -3,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@keyspace", "@write", "@fast"),
                "generic",
                "Set the expiration for a key as a UNIX timestamp.",
                "1.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "expiretime", 2,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@keyspace", "@read", "@fast"),
                "generic",
                "Get the expiration time of a key in seconds.",
                "7.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "extend", -2,
                Set.of("loading", "stale"),
                0, 0, 0,
                Set.of("@slow"),
                "generic",
                "A container for Velo extension commands.",
                "1.0.0", null));
    }

    /**
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public EGroup(String cmd, byte[][] data, ITcpSocket socket) {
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

        if ("exists".equals(cmd)) {
            if (data.length < 2) {
                return slotWithKeyHashList;
            }
            addToSlotWithKeyHashList(slotWithKeyHashList, data, slotNumber, BaseCommand.KeyIndexBegin1);
            return slotWithKeyHashList;
        }

        if ("expire".equals(cmd) || "expireat".equals(cmd) || "expiretime".equals(cmd)) {
            if (data.length < 2) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            return slotWithKeyHashList;
        }

        if ("extend".equals(cmd)) {
            var scriptText = RefreshLoader.getScriptText("/dyn/src/io/velo/script/ExtendCommandParseSlots.groovy");

            var variables = new HashMap<String, Object>();
            variables.put("cmd", cmd);
            variables.put("data", data);
            variables.put("slotNumber", slotNumber);

            return (ArrayList<SlotWithKeyHash>) cl.eval(scriptText, variables);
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
        if ("echo".equals(cmd)) {
            if (data.length != 2) {
                return ErrorReply.FORMAT;
            }
            return new BulkReply(data[1]);
        }

        if ("exists".equals(cmd)) {
            return exists();
        }

        if ("expire".equals(cmd)) {
            return expire(false, false);
        }

        if ("expireat".equals(cmd)) {
            return expire(true, false);
        }

        if ("expiretime".equals(cmd)) {
            return expiretime(false);
        }

        if ("extend".equals(cmd)) {
            return extend();
        }

        // the command is not implemented, redis answers an unknown command error
        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    private CommandResult exists() {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        // check the key length before any exists, in all modes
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
                var isExists = exists(slotWithKeyHash);
                if (isExists) {
                    n++;
                }
            }
            return new IntegerReply(n);
        }

        final ShardOpts opts = shardOpts();
        ArrayList<Promise<ArrayList<Boolean>>> promises = new ArrayList<>();
        // group by slot
        var groupBySlot = slotWithKeyHashListParsed.stream().collect(Collectors.groupingBy(SlotWithKeyHash::slot));
        for (var entry : groupBySlot.entrySet()) {
            var slot = entry.getKey();
            var subList = entry.getValue();

            var oneSlot = localPersist.oneSlot(slot);
            var p = SlotHub.invoke(slot, servicesSnapshot(), ctx -> {
                ArrayList<Boolean> valueList = new ArrayList<>();
                for (var slotWithKeyHash : subList) {
                    valueList.add(ShardStorage.exists(ctx, opts, slotWithKeyHash));
                }
                return valueList;
            });
            promises.add(p);
        }

        var asyncReply = new AsyncReply();

        Promises.all(promises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("exists error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("exists", e));
                return;
            }

            int n = 0;
            for (var p : promises) {
                for (var b : p.getResult()) {
                    if (b) {
                        n++;
                    }
                }
            }

            asyncReply.complete(new IntegerReply(n));
        });

        return asyncReply;
    }

    Reply expire(boolean isAt, boolean isMilliseconds) {
        if (data.length != 3 && data.length != 4) {
            return ErrorReply.FORMAT;
        }

        boolean isNx = false;
        boolean isXx = false;
        boolean isGt = false;
        boolean isLt = false;

        if (data.length == 4) {
            var typeBytes = data[3];
            var type = new String(typeBytes);
            isNx = "nx".equalsIgnoreCase(type);
            isXx = "xx".equalsIgnoreCase(type);
            isGt = "gt".equalsIgnoreCase(type);
            isLt = "lt".equalsIgnoreCase(type);
            if (!isNx && !isXx && !isGt && !isLt) {
                return unsupportedOption(type);
            }
        }

        var secondsBytes = data[2];

        long seconds;
        try {
            seconds = Long.parseLong(new String(secondsBytes));
        } catch (NumberFormatException e) {
            // redis answers 'value is not an integer or out of range'
            return ErrorReply.INVALID_INTEGER;
        }

        final long now = System.currentTimeMillis();
        // the base time is 0 for the *at commands, the current time for the relative ones
        final long basetime = isAt ? 0L : now;
        long when;
        if (isMilliseconds) {
            when = seconds;
        } else {
            // seconds to milliseconds, check the overflow before the multiply
            if (seconds > Long.MAX_VALUE / 1000 || seconds < Long.MIN_VALUE / 1000) {
                return invalidExpireTime(cmd);
            }
            when = seconds * 1000;
        }
        // the base time is added to the expire time, check the overflow before the add
        if (when > Long.MAX_VALUE - basetime) {
            return invalidExpireTime(cmd);
        }
        final long expireAt = when + basetime;

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        // if nx xx gt lt, need not read cv, just read expire at from key bucket, todo
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            return IntegerReply.REPLY_0;
        }

        var expireAtExist = cv.getExpireAt();
        if (isNx && expireAtExist != CompressedValue.NO_EXPIRE) {
            return IntegerReply.REPLY_0;
        }
        if (isXx && expireAtExist == CompressedValue.NO_EXPIRE) {
            return IntegerReply.REPLY_0;
        }
        if (isGt) {
            // a key without TTL has an infinite TTL, so the GT option always fails
            if (expireAtExist == CompressedValue.NO_EXPIRE || expireAtExist >= expireAt) {
                return IntegerReply.REPLY_0;
            }
        }
        if (isLt && expireAtExist != CompressedValue.NO_EXPIRE && expireAtExist <= expireAt) {
            return IntegerReply.REPLY_0;
        }

        if (expireAt <= now) {
            // the expire time is in the past, delete the key like redis does
            removeDelay(slotWithKeyHash);
            return IntegerReply.REPLY_1;
        }

        cv.setSeq(shardContext(slotWithKeyHash.slot()).snowFlake().nextId());
        cv.setKeyHash(slotWithKeyHash.keyHash());
        cv.setExpireAt(expireAt);

        // write the value back as it is, only the expire time changes,
        // do not use setCv() here, it re-encodes the value and drops the type marker
        putToOneSlot(slotWithKeyHash.slot(), slotWithKeyHash, cv);
        return IntegerReply.REPLY_1;
    }

    Reply expiretime(boolean isMilliseconds) {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            return new IntegerReply(-2);
        }

        var expireAt = cv.getExpireAt();
        if (expireAt == CompressedValue.NO_EXPIRE) {
            return new IntegerReply(-1);
        }

        return new IntegerReply(isMilliseconds ? expireAt : expireAt / 1000);
    }

    private CommandResult extend() {
        var scriptText = RefreshLoader.getScriptText("/dyn/src/io/velo/script/ExtendCommandHandle.groovy");

        var variables = new HashMap<String, Object>();
        variables.put("eGroup", this);
        return (CommandResult) cl.eval(scriptText, variables);
    }
}
