package io.velo.command;

import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.promise.Promise;
import io.activej.promise.Promises;
import io.velo.BaseCommand;
import io.velo.CompressedValue;
import io.velo.ConfForSlot;
import io.velo.Dict;
import io.velo.DictMap;
import io.velo.SnowFlake;
import io.velo.SocketInspector;
import io.velo.TrainSampleJob;
import io.velo.ShardContext;
import io.velo.ShardOpts;
import io.velo.ShardStorage;
import io.velo.SlotHub;
import io.velo.Utils;
import io.velo.VeloUserDataInSocket;
import io.velo.persist.KeyLoader;
import io.velo.persist.ReadonlyException;
import io.velo.persist.ScanCursor;
import io.velo.persist.Wal;
import io.velo.repl.v2.RoleController;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;
import io.velo.reply.MultiBulkReply;
import io.velo.reply.MultiFrameReply;
import io.velo.reply.NilReply;
import io.velo.reply.OKReply;
import io.velo.reply.Reply;
import io.velo.type.RedisBitSet;
import io.velo.type.RedisHashKeys;
import io.velo.type.RedisList;
import io.velo.type.RedisZSet;
import org.jetbrains.annotations.VisibleForTesting;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static io.velo.CompressedValue.NO_EXPIRE;

/**
 * Handles Redis commands starting with letter 'S'.
 * This includes commands like SAVE, SCARD, SDIFF, SET, SINTER.
 */
public class SGroup extends BaseCommand {
    private static ErrorReply invalidExpireTime(String cmd) {
        return new ErrorReply("invalid expire time in '" + cmd + "' command");
    }

    static {
        CommandRegistry.register(new CommandEntry(
                "sadd", -3,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@set", "@fast"),
                "set",
                "Add one or more members to a set.",
                "1.0.0", "O(1) for each element added"));
        CommandRegistry.register(new CommandEntry(
                "save", 1,
                Set.of("admin", "noscript"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@slow"),
                "server",
                "Synchronously save the dataset to disk.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "scan", -2,
                Set.of("readonly"),
                0, 0, 0,
                Set.of("@keyspace", "@read", "@slow"),
                "generic",
                "Incrementally iterate the keys space.",
                "2.8.0", "O(1) for every call"));
        CommandRegistry.register(new CommandEntry(
                "scard", 2,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@set", "@fast"),
                "set",
                "Get the number of members in a set.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "sdiff", -2,
                Set.of("readonly"),
                1, -1, 1,
                Set.of("@read", "@set", "@slow"),
                "set",
                "Subtract multiple sets.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "sdiffstore", -3,
                Set.of("write", "denyoom"),
                1, -1, 1,
                Set.of("@write", "@set", "@slow"),
                "set",
                "Subtract multiple sets and store the resulting set in a key.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "select", 2,
                Set.of("loading", "stale", "fast"),
                0, 0, 0,
                Set.of("@fast", "@connection"),
                "connection",
                "Change the selected database for the current connection.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "sentinel", -2,
                Set.of("admin"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@slow"),
                "sentinel",
                "A container for Sentinel commands.",
                "2.8.4", "Depends on subcommand."));
        CommandRegistry.register(new CommandEntry(
                "set", -3,
                Set.of("write", "denyoom"),
                1, 1, 1,
                Set.of("@write", "@string", "@slow"),
                "string",
                "Set the string value of a key.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "setbit", 4,
                Set.of("write", "denyoom"),
                1, 1, 1,
                Set.of("@write", "@bitmap", "@slow"),
                "bitmap",
                "Sets or clears the bit at offset in the string value stored at key.",
                "2.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "setex", 4,
                Set.of("write", "denyoom"),
                1, 1, 1,
                Set.of("@write", "@string", "@slow"),
                "string",
                "Set the value and expiration of a key.",
                "2.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "setnx", 3,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@string", "@fast"),
                "string",
                "Set the value of a key, only if the key does not exist.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "setrange", 4,
                Set.of("write", "denyoom"),
                1, 1, 1,
                Set.of("@write", "@string", "@slow"),
                "string",
                "Overwrite a part of a string at key starting at the specified offset.",
                "2.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "sinter", -2,
                Set.of("readonly"),
                1, -1, 1,
                Set.of("@read", "@set", "@slow"),
                "set",
                "Intersect multiple sets.",
                "1.0.0", "O(N*M)"));
        CommandRegistry.register(new CommandEntry(
                "sintercard", -3,
                Set.of("readonly", "movablekeys"),
                0, 0, 0,
                Set.of("@read", "@set", "@slow"),
                "set",
                "Cardinality of the intersection of multiple sets.",
                "7.0.0", "O(N*M)"));
        CommandRegistry.register(new CommandEntry(
                "sinterstore", -3,
                Set.of("write", "denyoom"),
                1, -1, 1,
                Set.of("@write", "@set", "@slow"),
                "set",
                "Intersect multiple sets and store the resulting set in a key.",
                "1.0.0", "O(N*M)"));
        CommandRegistry.register(new CommandEntry(
                "sismember", 3,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@set", "@fast"),
                "set",
                "Determine whether a given value is a member of a set.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "slaveof", 3,
                Set.of("admin", "noscript", "stale"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@slow"),
                "server",
                "Make the server a replica of another instance, or promote it as master.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "smembers", 2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@set", "@slow"),
                "set",
                "Get all the members in a set.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "smismember", -3,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@set", "@fast"),
                "set",
                "Returns the membership associated with the given elements for a set.",
                "6.2.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "smove", 4,
                Set.of("write", "fast"),
                1, 2, 1,
                Set.of("@write", "@set", "@fast"),
                "set",
                "Move a member from one set to another.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "sort", -2,
                Set.of("write", "denyoom"),
                1, 1, 1,
                Set.of("@set", "@sortedset", "@list", "@write", "@slow", "@dangerous"),
                "generic",
                "Sort the elements in a list, set or sorted set.",
                "1.0.0", "O(N+M*log(M))"));
        CommandRegistry.register(new CommandEntry(
                "sort_ro", -2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@set", "@sortedset", "@list", "@slow", "@dangerous"),
                "generic",
                "Returns the sorted elements of a list, a set, or a sorted set.",
                "7.0.0", "O(N+M*log(M))"));
        CommandRegistry.register(new CommandEntry(
                "spop", -2,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@set", "@fast"),
                "set",
                "Get one or multiple random elements from a set and remove them.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "srandmember", -2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@set", "@slow"),
                "set",
                "Get one or multiple random elements from a set.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "srem", -3,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@set", "@fast"),
                "set",
                "Remove one or more members from a set.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "sscan", -3,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@set", "@slow"),
                "set",
                "Incrementally iterate set elements.",
                "2.8.0", "O(1) for every call"));
        CommandRegistry.register(new CommandEntry(
                "strlen", 2,
                Set.of("readonly", "fast"),
                1, 1, 1,
                Set.of("@read", "@string", "@fast"),
                "string",
                "Get the length of the value stored in a key.",
                "2.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "subscribe", -2,
                Set.of("pubsub", "noscript", "loading", "stale", "denyoom"),
                0, 0, 0,
                Set.of("@pubsub", "@slow"),
                "pubsub",
                "Listen for messages published to the given channels.",
                "2.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "substr", 4,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@string", "@slow"),
                "string",
                "Get a substring of the string stored at a key.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "sunion", -2,
                Set.of("readonly"),
                1, -1, 1,
                Set.of("@read", "@set", "@slow"),
                "set",
                "Add multiple sets.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "sunionstore", -3,
                Set.of("write", "denyoom"),
                1, -1, 1,
                Set.of("@write", "@set", "@slow"),
                "set",
                "Add multiple sets and store the resulting set in a key.",
                "1.0.0", "O(N)"));
    }

    /**
     * Creates a new S-group command handler.
     *
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public SGroup(String cmd, byte[][] data, ITcpSocket socket) {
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

        if ("scan".equals(cmd)) {
            // dispatch to the cursor slot's owning worker, the cursor long contains the slot index,
            // so the scan reads wal / key buckets of that slot on the slot worker thread only
            if (data.length < 2) {
                return slotWithKeyHashList;
            }

            try {
                var cursorLong = Long.parseLong(new String(data[1]));
                short slot = ScanCursor.fromLong(cursorLong).slot();
                if (slot >= 0 && slot < slotNumber) {
                    // slot only, no raw key, only used to pin the event loop
                    slotWithKeyHashList.add(new SlotWithKeyHash(slot, 0, 0L));
                }
            } catch (NumberFormatException e) {
                // invalid cursor, keep the empty list, scan() will reply not integer
            }
            return slotWithKeyHashList;
        }

        if ("sadd".equals(cmd) || "scard".equals(cmd) ||
                "set".equals(cmd) || "setbit".equals(cmd) || "setex".equals(cmd) || "setnx".equals(cmd) ||
                "setrange".equals(cmd) ||
                "sismember".equals(cmd) || "smembers".equals(cmd) || "smismember".equals(cmd) ||
                "sort".equals(cmd) || "sort_ro".equals(cmd) ||
                "spop".equals(cmd) || "srandmember".equals(cmd) || "srem".equals(cmd) ||
                "sscan".equals(cmd) ||
                "strlen".equals(cmd) || "substr".equals(cmd)) {
            if (data.length < 2) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            return slotWithKeyHashList;
        }

        if ("sdiff".equals(cmd) || "sdiffstore".equals(cmd) ||
                "sinter".equals(cmd) || "sinterstore".equals(cmd) ||
                "sunion".equals(cmd) || "sunionstore".equals(cmd)) {
            if (data.length < 2) {
                return slotWithKeyHashList;
            }
            addToSlotWithKeyHashList(slotWithKeyHashList, data, slotNumber, BaseCommand.KeyIndexBegin1);
            return slotWithKeyHashList;
        }

        if ("sintercard".equals(cmd)) {
            if (data.length < 3) {
                return slotWithKeyHashList;
            }
            int numkeys;
            try {
                numkeys = Integer.parseInt(new String(data[1]));
            } catch (NumberFormatException e) {
                return slotWithKeyHashList;
            }
            if (numkeys < 1) {
                return slotWithKeyHashList;
            }
            for (int i = 2; i < Math.min(numkeys + 2, data.length); i++) {
                slotWithKeyHashList.add(slot(data[i], slotNumber));
            }
            return slotWithKeyHashList;
        }

        if ("smove".equals(cmd)) {
            if (data.length != 4) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            slotWithKeyHashList.add(slot(data[2], slotNumber));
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
        if ("sadd".equals(cmd)) {
            return sadd();
        }

        if ("save".equals(cmd)) {
            BGroup.lastBgSaveMillis.set(System.currentTimeMillis());
            return save();
        }

        if ("scard".equals(cmd)) {
            return scard();
        }

        if ("scan".equals(cmd)) {
            return scan();
        }

        if ("sdiff".equals(cmd)) {
            return sdiff(false, false);
        }

        if ("sdiffstore".equals(cmd)) {
            return sdiffstore(false, false);
        }

        if ("select".equals(cmd)) {
            return ErrorReply.NOT_SUPPORT;
        }

        if ("sentinel".equals(cmd)) {
            return sentinel();
        }

        if ("set".equals(cmd)) {
            return set(data);
        }

        if ("setbit".equals(cmd)) {
            return setbit();
        }

        if ("setex".equals(cmd)) {
            if (data.length != 4) {
                return ErrorReply.FORMAT;
            }

            byte[][] dd = {null, data[1], data[3], "ex".getBytes(), data[2]};
            return set(dd);
        }

        if ("setnx".equals(cmd)) {
            if (data.length != 3) {
                return ErrorReply.FORMAT;
            }

            byte[][] dd = {null, data[1], data[2], "nx".getBytes()};
            var reply = set(dd);
            if (reply instanceof ErrorReply) {
                return reply;
            }
            return reply == OKReply.INSTANCE ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
        }

        if ("setrange".equals(cmd)) {
            return setrange();
        }

        if ("sinter".equals(cmd)) {
            return sdiff(true, false);
        }

        if ("sintercard".equals(cmd)) {
            return sintercard();
        }

        if ("sinterstore".equals(cmd)) {
            return sdiffstore(true, false);
        }

        if ("sismember".equals(cmd)) {
            return sismember();
        }

        if ("slaveof".equals(cmd)) {
            return slaveof();
        }

        if ("smembers".equals(cmd)) {
            return smembers();
        }

        if ("smismember".equals(cmd)) {
            return smismember();
        }

        if ("smove".equals(cmd)) {
            return smove();
        }

        if ("sort".equals(cmd)) {
            return sort(true);
        }

        if ("sort_ro".equals(cmd)) {
            return sort(false);
        }

        if ("spop".equals(cmd)) {
            return srandmember(true);
        }

        if ("srandmember".equals(cmd)) {
            return srandmember(false);
        }

        if ("srem".equals(cmd)) {
            return srem();
        }

        if ("sscan".equals(cmd)) {
            return sscan();
        }

        if ("strlen".equals(cmd)) {
            return strlen();
        }

        if ("subscribe".equals(cmd)) {
            return subscribe(false);
        }

        if ("substr".equals(cmd)) {
            var gGroup = new GGroup(cmd, data, socket);
            gGroup.from(this);
            return gGroup.getrange();
        }

        if ("sunion".equals(cmd)) {
            return sdiff(false, true);
        }

        if ("sunionstore".equals(cmd)) {
            return sdiffstore(false, true);
        }

        // the command is not implemented, redis answers an unknown command error
        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    private Reply save() {
        return OKReply.INSTANCE;
    }

    private MultiBulkReply scanResultToReply(ScanCursor scanCursor, ArrayList<String> keys, VeloUserDataInSocket veloUserData) {
        if (scanCursor == ScanCursor.END) {
            // reach the end
            veloUserData.setLastScanAssignCursor(0);
            veloUserData.setBeginScanSeq(0);
        } else {
            veloUserData.setLastScanAssignCursor(scanCursor.toLong());
        }

        var replies = new Reply[2];
        replies[0] = new BulkReply(scanCursor.toLong());

        if (keys.isEmpty()) {
            replies[1] = MultiBulkReply.EMPTY;
        } else {
            var keysReplies = new Reply[keys.size()];
            replies[1] = new MultiBulkReply(keysReplies);

            int i = 0;
            for (var key : keys) {
                keysReplies[i++] = new BulkReply(key);
            }
        }
        return new MultiBulkReply(replies);
    }

    private static final ErrorReply CURSOR_NOT_MATCH = new ErrorReply("cursor is not match");
    private static final ErrorReply INVALID_SCAN_CURSOR = new ErrorReply("invalid cursor");

    private Reply scan() {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        var cursorBytes = data[1];
        var cursor = new String(cursorBytes);
        long cursorLong;
        try {
            cursorLong = Long.parseLong(cursor);
        } catch (NumberFormatException e) {
            // redis replies 'invalid cursor' for the cursor arg that is not an integer
            return INVALID_SCAN_CURSOR;
        }
        var scanCursor = ScanCursor.fromLong(cursorLong);
        if (cursorLong != 0 && (scanCursor.slot() < 0 || scanCursor.slot() >= slotNumber)) {
            // crafted cursor, do not touch one slot
            return INVALID_SCAN_CURSOR;
        }

        var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
        if (cursorLong == 0) {
            veloUserData.setLastScanAssignCursor(0);
        } else {
            if (cursorLong != veloUserData.getLastScanAssignCursor()) {
                return CURSOR_NOT_MATCH;
            }
        }

        String matchPattern = null;
        String type = null;
        int count = 10;
        if (data.length > 2) {
            for (int i = 2; i < data.length; i++) {
                var tmp = new String(data[i]).toLowerCase();
                switch (tmp) {
                    case "match" -> {
                        if (data.length <= i + 1) {
                            return ErrorReply.SYNTAX;
                        }
                        matchPattern = new String(data[i + 1]);
                        i++;
                    }
                    case "count" -> {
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
                    }
                    case "type" -> {
                        if (data.length <= i + 1) {
                            return ErrorReply.SYNTAX;
                        }
                        type = new String(data[i + 1]).toLowerCase();
                        i++;
                    }
                    default -> {
                        return ErrorReply.SYNTAX;
                    }
                }
            }
        }

        // string
        byte typeAsByte = KeyLoader.typeAsByteIgnore;
        if (type != null) {
            // only support string / hash / list / set / zset / stream
            var isString = "string".equals(type);
            var isHash = "hash".equals(type);
            var isList = "list".equals(type);
            var isSet = "set".equals(type);
            var isZset = "zset".equals(type);
            var isStream = "stream".equals(type);
            var isAny = "*".equals(type);
            if (!isString && !isHash && !isList && !isSet && !isZset && !isStream && !isAny) {
                return new ErrorReply("type not support");
            }

            if (isHash) {
                typeAsByte = KeyLoader.typeAsByteHash;
            } else if (isList) {
                typeAsByte = KeyLoader.typeAsByteList;
            } else if (isSet) {
                typeAsByte = KeyLoader.typeAsByteSet;
            } else if (isZset) {
                typeAsByte = KeyLoader.typeAsByteZSet;
            } else if (isStream) {
                typeAsByte = KeyLoader.typeAsByteStream;
            } else if (isString) {
                typeAsByte = KeyLoader.typeAsByteString;
            }
        }

        var oneSlot = localPersist.oneSlot(scanCursor.slot());

        long beginScanSeq;
        if (cursorLong == 0) {
            // timestamp part only, comparable against every slot's key seq, see bug 70.7
            beginScanSeq = SnowFlake.asBeginScanSeqEpoch();
            veloUserData.setBeginScanSeq(beginScanSeq);
        } else {
            beginScanSeq = veloUserData.getBeginScanSeq();
        }

        int leftCount = count;

        final int onceScanMaxLoopCount = ConfForSlot.global.confWal.onceScanMaxLoopCount;
        int scanWalLoopCount = 0;

        boolean isScanWalFirst = false;
        final ArrayList<String> keys = new ArrayList<>();
        var lastScanCursor = scanCursor;
        // scan wal first
        while (!lastScanCursor.isWalIterateEnd()) {
            isScanWalFirst = true;

            var wal = oneSlot.getWalByGroupIndex(lastScanCursor.walGroupIndex());
            var rWal = wal.scan(lastScanCursor.walSkipCount(), typeAsByte, matchPattern, leftCount, beginScanSeq);
            keys.addAll(rWal.keys());
            lastScanCursor = rWal.scanCursor();

            if (keys.size() == count) {
                return scanResultToReply(lastScanCursor, keys, veloUserData);
            } else {
                leftCount -= rWal.keys().size();
            }

            scanWalLoopCount++;
            if (scanWalLoopCount >= onceScanMaxLoopCount) {
                break;
            }
        }

        if (!lastScanCursor.isWalIterateEnd()) {
            return scanResultToReply(lastScanCursor, keys, veloUserData);
        }

        // then scan key buckets
        var keyLoader = oneSlot.getKeyLoader();
        KeyLoader.ScanCursorWithReturnKeys rKeyBuckets;
        if (isScanWalFirst) {
            rKeyBuckets = keyLoader.scan(0, (byte) 0, (byte) 0, (short) 0,
                    typeAsByte, matchPattern, leftCount, beginScanSeq);
        } else {
            rKeyBuckets = keyLoader.scan(lastScanCursor.walGroupIndex(), lastScanCursor.splitIndex(), lastScanCursor.bucketIndex(),
                    lastScanCursor.keyBucketsSkipCount(), typeAsByte, matchPattern, leftCount, beginScanSeq);
        }
        keys.addAll(rKeyBuckets.keys());

        return scanResultToReply(rKeyBuckets.scanCursor(), keys, veloUserData);
    }

    private Reply sentinel() {
        return ErrorReply.NOT_SUPPORT;
    }

    private static final String IPV4_REGEX =
            "^(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\\." +
                    "(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\\." +
                    "(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\\." +
                    "(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$";

    /**
     * Compiled pattern matching a valid IPv4 address.
     */
    public static final Pattern IPv4_PATTERN = Pattern.compile(IPV4_REGEX);

    /**
     * Hostname regex: RFC-1123-ish label segments separated by dots.
     * Allows letters, digits and hyphens, each label 1..63 chars. Total length is checked
     * separately at the call site (the regex itself only enforces per-label length).
     */
    private static final String HOSTNAME_REGEX =
            "^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?" +
                    "(\\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$";

    /** RFC 1035 caps a full domain name at 253 octets. */
    private static final int HOSTNAME_MAX_LENGTH = 253;

    /**
     * Compiled pattern matching a valid RFC-1123 hostname.
     */
    public static final Pattern HOSTNAME_PATTERN = Pattern.compile(HOSTNAME_REGEX);

    CommandResult slaveof() {
        if (data.length != 3) {
            return ErrorReply.FORMAT;
        }

        var arg1 = new String(data[1]);
        var arg2 = new String(data[2]);

        // Redis-compatible NO ONE: both args must be NO and ONE (case-insensitive).
        // Legacy single-token "NO" without "ONE" in the second arg is NOT treated as no-one —
        // Sentinel always sends both, and a partial no-one would risk silently promoting.
        var isNoOne = "no".equalsIgnoreCase(arg1) && "one".equalsIgnoreCase(arg2);

        var roleController = RoleController.getInstance();

        if (isNoOne) {
            var asyncReply = new AsyncReply();

            roleController.promoteToMaster(true, (e) -> {
                if (e != null) {
                    var msg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
                    log.error("slaveof error={}", msg);
                    asyncReply.complete(new ErrorReply(msg));
                    return;
                }

                asyncReply.complete(OKReply.INSTANCE);
            });

            return asyncReply;
        }

        // Host can be IPv4 literal or a hostname (Sentinel may announce either).
        var matcherV4 = IPv4_PATTERN.matcher(arg1);
        var matcherHost = HOSTNAME_PATTERN.matcher(arg1);
        if (!matcherV4.matches() && !(matcherHost.matches() && arg1.length() <= HOSTNAME_MAX_LENGTH)) {
            return ErrorReply.SYNTAX;
        }

        int port;
        try {
            port = Integer.parseInt(arg2);
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }
        if (port < 0 || port > 65535) {
            return ErrorReply.INVALID_INTEGER;
        }

        var asyncReply = new AsyncReply();

        roleController.demoteToSlave(arg1, port, (e) -> {
            if (e != null) {
                var msg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
                log.error("slaveof error={}", msg);
                asyncReply.complete(new ErrorReply(msg));
                return;
            }

            asyncReply.complete(OKReply.INSTANCE);
        });

        return asyncReply;
    }

    Reply set(byte[][] dd) {
        if (dd.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = dd[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        // for local test, random value, test compress ratio
        var valueBytes = dd[2];
        if (valueBytes.length > CompressedValue.VALUE_MAX_LENGTH) {
            return ErrorReply.VALUE_TOO_LONG;
        }

        boolean isNx = false;
        boolean isXx = false;
        long ex = -1;
        long px = -1;
        long exAt = -1;
        long pxAt = -1;
        boolean isExpireAtSet = false;
        boolean isKeepTtl = false;
        boolean isReturnExist = false;
        for (int i = 3; i < dd.length; i++) {
            var arg = new String(dd[i]);

            if ("nx".equalsIgnoreCase(arg)) {
                isNx = true;
                continue;
            }
            if ("xx".equalsIgnoreCase(arg)) {
                isXx = true;
                continue;
            }
            if ("keepttl".equalsIgnoreCase(arg)) {
                isKeepTtl = true;
                continue;
            }
            if ("get".equalsIgnoreCase(arg)) {
                isReturnExist = true;
                continue;
            }

            boolean isEx = "ex".equalsIgnoreCase(arg);
            boolean isPx = "px".equalsIgnoreCase(arg);
            boolean isExAt = "exat".equalsIgnoreCase(arg);
            boolean isPxAt = "pxat".equalsIgnoreCase(arg);

            isExpireAtSet = isEx || isPx || isExAt || isPxAt;
            if (!isExpireAtSet) {
                return ErrorReply.SYNTAX;
            }

            if (dd.length <= i + 1) {
                return ErrorReply.SYNTAX;
            }
            long value;
            try {
                value = Long.parseLong(new String(dd[i + 1]));
            } catch (NumberFormatException e) {
                // redis answers 'value is not an integer or out of range'
                return ErrorReply.INVALID_INTEGER;
            }
            if (value <= 0) {
                // redis answers "invalid expire time in '<cmd>' command"
                return invalidExpireTime(cmd);
            }
            if (isEx) {
                ex = value;
            } else if (isPx) {
                px = value;
            } else if (isExAt) {
                exAt = value;
            } else {
//            } else if (isPxAt) {
                pxAt = value;
            }

            i++;
        }

        if (isNx && isXx) {
            // redis replies syntax error when NX and XX are both given
            return ErrorReply.SYNTAX;
        }

        if (isKeepTtl && isExpireAtSet) {
            // redis replies syntax error when KEEPTTL and an expire option are both given,
            // in either order; isExpireAtSet stays true once any expire option was parsed
            return ErrorReply.SYNTAX;
        }

        long expireAt = NO_EXPIRE;
        if (isExpireAtSet) {
            if (ex != -1) {
                // mirror the redis getExpireMillisecondsOrReply overflow checks: reject a
                // seconds value whose *1000 overflows, then reject a wrapped negative result
                if (ex > Long.MAX_VALUE / 1000) {
                    return invalidExpireTime(cmd);
                }
                expireAt = System.currentTimeMillis() + ex * 1000;
            } else if (px != -1) {
                expireAt = System.currentTimeMillis() + px;
            } else if (exAt != -1) {
                if (exAt > Long.MAX_VALUE / 1000) {
                    return invalidExpireTime(cmd);
                }
                expireAt = exAt * 1000;
            } else if (pxAt != -1) {
                expireAt = pxAt;
            }

            if (expireAt <= 0) {
                // overflow detected after adding the current time
                return invalidExpireTime(cmd);
            }
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();

        CompressedValue cv = null;
        if (isReturnExist || isNx || isXx || isKeepTtl) {
            cv = getCv(slotWithKeyHash);
            boolean isOldExist = cv != null && !cv.isExpired();
            if (isNx && isOldExist) {
                if (isReturnExist) {
                    if (!cv.isTypeString()) {
                        log.debug("Key {} is not string type", Wal.keyString(keyBytes));
                        return ErrorReply.WRONG_TYPE;
                    }
                    return new BulkReply(getValueBytesByCv(cv, slotWithKeyHash));
                }
                return NilReply.INSTANCE;
            }
            if (isXx && !isOldExist) {
                return NilReply.INSTANCE;
            }

            // check if not string type
            if (isOldExist && isReturnExist) {
                if (!cv.isTypeString()) {
                    log.debug("Key {} is not string type", Wal.keyString(keyBytes));
                    return ErrorReply.WRONG_TYPE;
                }
            }

            // keep ttl
            if (isOldExist && isKeepTtl) {
                expireAt = cv.getExpireAt();
            }

            set(valueBytes, slotWithKeyHash, 0, expireAt);
        } else {
            set(valueBytes, slotWithKeyHash, 0, expireAt);
        }

        if (isReturnExist) {
            if (cv == null) {
                return NilReply.INSTANCE;
            } else {
                return new BulkReply(getValueBytesByCv(cv, slotWithKeyHash));
            }
        }

        return OKReply.INSTANCE;
    }

    private Reply setbit() {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var offsetBytes = data[2];
        int offset;
        try {
            offset = Integer.parseInt(new String(offsetBytes));
        } catch (NumberFormatException e) {
            return new ErrorReply("bit offset is not an integer or out of range");
        }
        if (offset < 0) {
            return new ErrorReply("bit offset is not an integer or out of range");
        }

        // max offset limit, redis is 512MB
        // velo is 1MB
        final int MAX_OFFSET = 1024 * 1024;
        if (offset >= MAX_OFFSET) {
            return new ErrorReply("bit offset is not an integer or out of range");
        }

        var bit1or0Bytes = data[3];
        if (bit1or0Bytes.length != 1) {
            return new ErrorReply("bit is not an integer or out of range");
        }
        var isBit1 = bit1or0Bytes[0] == '1';
        if (!isBit1 && bit1or0Bytes[0] != '0') {
            return new ErrorReply("bit is not an integer or out of range");
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        // expect type string so a collection key answers WRONGTYPE instead of being
        // rewritten as a corrupted string; number/short/big-string values all pass,
        // HLL and bloom CVs are rejected too — an accepted deviation, in redis an HLL
        // is a string but flipping bits inside it corrupts the structure anyway
        var valueBytes = get(slotWithKeyHash, true);
        var bs = new RedisBitSet(valueBytes);
        var result = bs.set(offset, isBit1);

        if (result.isExpanded() || result.isChanged()) {
            set(bs.getValueBytes(), slotWithKeyHash);
        }

        if (!result.isChanged()) {
            return isBit1 ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
        }
        return result.isOldBit1() ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
    }

    private Reply setrange() {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        var offsetBytes = data[2];
        var valueBytes = data[3];

        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        if (valueBytes.length > CompressedValue.VALUE_MAX_LENGTH) {
            return ErrorReply.VALUE_TOO_LONG;
        }

        int offset;
        try {
            offset = Integer.parseInt(new String(offsetBytes));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }
        if (offset < 0) {
            return new ErrorReply("offset is out of range");
        }

        // bound the resulting string before any allocation, redis caps the string at
        // 512MB with a proto-max-bulk-len error; velo caps the result at VALUE_MAX_LENGTH
        // and the offset check must run first so a huge offset cannot overflow the
        // int length arithmetic below
        if (offset > CompressedValue.VALUE_MAX_LENGTH || offset + valueBytes.length > CompressedValue.VALUE_MAX_LENGTH) {
            return ErrorReply.VALUE_TOO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();

        int lengthResult;
        // expect type string so a collection key answers WRONGTYPE instead of being
        // rewritten as a corrupted string, see setbit for the HLL/bloom deviation note
        var valueBytesExist = get(slotWithKeyHash, true);
        int len = offset + valueBytes.length;
        if (valueBytesExist == null) {
            lengthResult = len;

            // padding 0
            var setBytes = new byte[len];
            System.arraycopy(valueBytes, 0, setBytes, offset, valueBytes.length);

            set(setBytes, slotWithKeyHash);
        } else {
            int maxLength = Math.max(valueBytesExist.length, len);
            lengthResult = maxLength;

            var setBytes = new byte[maxLength];
            System.arraycopy(valueBytes, 0, setBytes, offset, valueBytes.length);
            if (maxLength > len) {
                System.arraycopy(valueBytesExist, len, setBytes, len, maxLength - len);
            }
            if (offset > 0) {
                int minLength = Math.min(valueBytesExist.length, offset);
                System.arraycopy(valueBytesExist, 0, setBytes, 0, minLength);
            }

            set(setBytes, slotWithKeyHash);
        }
        return new IntegerReply(lengthResult);
    }

    private Reply strlen() {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            return IntegerReply.REPLY_0;
        }

        // a non-string key answers WRONGTYPE, HLL and bloom CVs are rejected too —
        // an accepted deviation, see setbit
        if (!cv.isTypeString()) {
            return ErrorReply.WRONG_TYPE;
        }

        if (cv.isTypeNumber()) {
            var valueBytes = getValueBytesByCv(cv, slotWithKeyHash);
            return new IntegerReply(valueBytes.length);
        } else {
            return new IntegerReply(cv.getUncompressedLength());
        }
    }

    private RedisHashKeys getRedisSet(SlotWithKeyHash slotWithKeyHash) {
        return getRedisSet(slotWithKeyHash, this);
    }

    /**
     * Loads and decodes the {@link RedisHashKeys} (set type) stored for the given key.
     *
     * @param slotWithKeyHash the slot and key hash to look up
     * @param baseCommand     the base command providing storage access
     * @return the decoded set, or null if the key does not exist
     */
    public static RedisHashKeys getRedisSet(SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand) {
        return getRedisSet(slotWithKeyHash, baseCommand.shardContext(slotWithKeyHash.slot()), ShardOpts.of(baseCommand));
    }

    /**
     * Loads and decodes the set stored for the given key on the target worker.
     *
     * @param slotWithKeyHash the slot and key hash to look up
     * @param ctx             the target worker's context
     * @param opts            the origin's options
     * @return the decoded set, or null if the key does not exist
     */
    public static RedisHashKeys getRedisSet(SlotWithKeyHash slotWithKeyHash, ShardContext ctx, ShardOpts opts) {
        var encodedBytes = ShardStorage.get(ctx, opts, slotWithKeyHash, false,
                new Integer[]{CompressedValue.SP_TYPE_SET});
        if (encodedBytes == null) {
            return null;
        }

        return RedisHashKeys.decode(encodedBytes);
    }

    static long saveRedisSet(RedisHashKeys rhk, SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand, DictMap dictMap) {
        return saveRedisSet(rhk, slotWithKeyHash, baseCommand, dictMap, false);
    }

    /**
     * @param ignoreReadonly when true, bypass the slot readonly gate — used by the big-string exists-phase
     *                       replication apply, which records fetched-uuid bookkeeping on a readonly
     *                       slave/migrating slot.
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    static long saveRedisSet(RedisHashKeys rhk, SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand, DictMap dictMap, boolean ignoreReadonly) {
        return saveRedisSet(rhk, slotWithKeyHash, baseCommand, dictMap, ignoreReadonly, CompressedValue.NO_EXPIRE);
    }

    /**
     * @param ignoreReadonly when true, bypass the slot readonly gate — used by the big-string exists-phase
     *                       replication apply, which records fetched-uuid bookkeeping on a readonly
     *                       slave/migrating slot.
     * @param expireAt       the absolute expire time in milliseconds, {@link CompressedValue#NO_EXPIRE} for no expire
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    static long saveRedisSet(RedisHashKeys rhk, SlotWithKeyHash slotWithKeyHash, BaseCommand baseCommand, DictMap dictMap,
                             boolean ignoreReadonly, long expireAt) {
        var lsn = saveRedisSet(rhk, slotWithKeyHash, baseCommand.shardContext(slotWithKeyHash.slot()),
                ShardOpts.of(baseCommand), dictMap, ignoreReadonly, expireAt);
        baseCommand.recordWrite(slotWithKeyHash.slot(), lsn);
        return lsn;
    }

    /**
     * Saves a set on the target worker with default readonly handling and no expiration.
     *
     * @param rhk             the set entries to persist
     * @param slotWithKeyHash the slot and key hash metadata
     * @param ctx             the target shard context
     * @param opts            the shard operation options
     * @param dictMap         the compression dictionary map
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    public static long saveRedisSet(RedisHashKeys rhk, SlotWithKeyHash slotWithKeyHash, ShardContext ctx, ShardOpts opts,
                                    DictMap dictMap) {
        return saveRedisSet(rhk, slotWithKeyHash, ctx, opts, dictMap, false, CompressedValue.NO_EXPIRE);
    }

    /**
     * Saves a set on the target worker.
     *
     * @param rhk             the set entries to persist
     * @param slotWithKeyHash the slot and key hash metadata
     * @param ctx             the target shard context
     * @param opts            the shard operation options
     * @param dictMap         the compression dictionary map
     * @param ignoreReadonly  when true, bypass the slot readonly gate
     * @param expireAt        the absolute expire time in milliseconds, {@link CompressedValue#NO_EXPIRE} for no expire
     * @return the binlog head LSN after the write, {@code 0L} when nothing was written to a binlog
     */
    public static long saveRedisSet(RedisHashKeys rhk, SlotWithKeyHash slotWithKeyHash, ShardContext ctx, ShardOpts opts,
                                    DictMap dictMap, boolean ignoreReadonly, long expireAt) {
        if (rhk.isEmpty()) {
            return ShardStorage.removeDelay(ctx, opts, slotWithKeyHash);
        }

        var keyPrefixOrSuffix = TrainSampleJob.keyPrefixOrSuffixGroup(slotWithKeyHash.rawKey());
        var preferDict = dictMap.getDict(keyPrefixOrSuffix);
        if (preferDict == null) {
            preferDict = Dict.SELF_ZSTD_DICT;
        }
        return ShardStorage.set(ctx, opts, rhk.encode(preferDict), slotWithKeyHash, CompressedValue.SP_TYPE_SET, expireAt, ignoreReadonly);
    }

    private long saveRedisSet(RedisHashKeys rhk, SlotWithKeyHash slotWithKeyHash) {
        return saveRedisSet(rhk, slotWithKeyHash, this, dictMap);
    }

    private Reply sadd() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var memberBytesArr = new byte[data.length - 2][];
        for (int i = 2; i < data.length; i++) {
            var memberBytes = data[i];
            if (memberBytes.length > RedisHashKeys.SET_MEMBER_MAX_LENGTH) {
                return ErrorReply.SET_MEMBER_LENGTH_TO_LONG;
            }
            memberBytesArr[i - 2] = memberBytes;
        }

        // use RedisHashKeys to store set
        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhk = getRedisSet(slotWithKeyHash);
        if (rhk == null) {
            rhk = new RedisHashKeys();
        }

        int added = 0;
        for (var memberBytes : memberBytesArr) {
            boolean isNewAdded = rhk.add(new String(memberBytes));
            if (rhk.size() > RedisHashKeys.HASH_MAX_SIZE) {
                return ErrorReply.SET_SIZE_TO_LONG;
            }
            if (isNewAdded) {
                added++;
            }
        }

        saveRedisSet(rhk, slotWithKeyHash);
        return new IntegerReply(added);
    }

    private Reply scard() {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var encodedBytes = get(slotWithKeyHash, false, CompressedValue.SP_TYPE_SET);
        if (encodedBytes == null) {
            return IntegerReply.REPLY_0;
        }

        var size = RedisHashKeys.getSizeWithoutDecode(encodedBytes);
        return new IntegerReply(size);
    }

    private void operateSet(TreeSet<String> set, ArrayList<RedisHashKeys> otherRhkList, boolean isInter, boolean isUnion) {
        for (var otherRhk : otherRhkList) {
            if (otherRhk != null) {
                var otherSet = otherRhk.getSet();
                if (isInter) {
                    if (otherSet.isEmpty()) {
                        set.clear();
                        break;
                    }
                    set.retainAll(otherSet);
                } else if (isUnion) {
                    set.addAll(otherSet);
                } else {
                    // diff
                    set.removeAll(otherSet);
                }
                if (set.isEmpty()) {
                    break;
                }
            } else {
                if (isInter) {
                    set.clear();
                    break;
                }
            }
        }
    }

    @VisibleForTesting
    CommandResult sdiff(boolean isInter, boolean isUnion) {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        ArrayList<SlotWithKeyHash> list = new ArrayList<>(data.length - 1);
        for (int i = 1, j = 0; i < data.length; i++, j++) {
            var keyBytes = data[i];
            if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }

            var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
            list.add(slotWithKeyHash);
        }

        var first = list.getFirst();
        var rhk = getRedisSet(first);
        if (rhk == null) {
            if (isUnion) {
                // a missing first key is an empty set, the union continues with the remaining keys
                rhk = new RedisHashKeys();
            } else {
                // a missing first key makes the diff / intersection empty
                return MultiBulkReply.EMPTY;
            }
        }
        if (rhk.isEmpty()) {
            if (isInter) {
                return MultiBulkReply.EMPTY;
            }
            if (!isUnion) {
                return MultiBulkReply.EMPTY;
            }
        }

        var set = rhk.getSet();
        if (!isCrossRequestWorker) {
            ArrayList<RedisHashKeys> otherRhkList = new ArrayList<>(list.size() - 1);
            for (int i = 1; i < list.size(); i++) {
                var other = list.get(i);
                var otherRhk = getRedisSet(other);
                otherRhkList.add(otherRhk);
            }
            operateSet(set, otherRhkList, isInter, isUnion);

            if (set.isEmpty()) {
                return MultiBulkReply.EMPTY;
            }

            var replies = new Reply[set.size()];
            int i = 0;
            for (var value : set) {
                replies[i++] = new BulkReply(value);
            }
            return new MultiBulkReply(replies);
        }

        final ShardOpts opts = shardOpts();
        ArrayList<Promise<RedisHashKeys>> promises = new ArrayList<>(list.size() - 1);
        for (int i = 1; i < list.size(); i++) {
            var other = list.get(i);
            var p = SlotHub.invoke(other.slot(), servicesSnapshot(), ctx -> SGroup.getRedisSet(other, ctx, opts));
            promises.add(p);
        }

        var asyncReply = new AsyncReply();

        // need not wait all, can optimize
        Promises.all(promises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("sdiff error={}, isInter={}, isUnion={}", e.getMessage(), isInter, isUnion);
                asyncReply.completeExceptionally(Utils.wrapException("sdiff", e));
                return;
            }

            ArrayList<RedisHashKeys> otherRhkList = new ArrayList<>(list.size() - 1);
            for (var promise : promises) {
                otherRhkList.add(promise.getResult());
            }
            operateSet(set, otherRhkList, isInter, isUnion);

            if (set.isEmpty()) {
                asyncReply.complete(MultiBulkReply.EMPTY);
                return;
            }

            var replies = new Reply[set.size()];
            int i = 0;
            for (var value : set) {
                replies[i++] = new BulkReply(value);
            }
            asyncReply.complete(new MultiBulkReply(replies));
        });

        return asyncReply;
    }

    @VisibleForTesting
    CommandResult sdiffstore(boolean isInter, boolean isUnion) {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var dstKeyBytes = data[1];
        if (dstKeyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        var dstSlotWithKeyHash = slotWithKeyHashListParsed.getFirst();

        ArrayList<SlotWithKeyHash> list = new ArrayList<>(data.length - 2);
        // begin from 2
        // j = 1 -> dst key bytes is 0
        for (int i = 2, j = 1; i < data.length; i++, j++) {
            var keyBytes = data[i];
            if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }

            var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
            list.add(slotWithKeyHash);
        }

        if (!isCrossRequestWorker) {
            // first key may be in other thread eventloop
            var first = list.getFirst();
            var rhk = getRedisSet(first);
            if (rhk == null) {
                if (isUnion) {
                    // a missing first key is an empty set, the union continues with the remaining keys
                    rhk = new RedisHashKeys();
                } else {
                    removeDelay(dstSlotWithKeyHash);
                    return IntegerReply.REPLY_0;
                }
            }
            if (rhk.isEmpty()) {
                if (isInter) {
                    removeDelay(dstSlotWithKeyHash);
                    return IntegerReply.REPLY_0;
                }
                if (!isUnion) {
                    removeDelay(dstSlotWithKeyHash);
                    return IntegerReply.REPLY_0;
                }
            }

            var set = rhk.getSet();

            ArrayList<RedisHashKeys> otherRhkList = new ArrayList<>(list.size() - 1);
            for (int i = 1; i < list.size(); i++) {
                var other = list.get(i);
                var otherRhk = getRedisSet(other);
                otherRhkList.add(otherRhk);
            }
            operateSet(set, otherRhkList, isInter, isUnion);

            saveRedisSet(rhk, dstSlotWithKeyHash);
            return set.isEmpty() ? IntegerReply.REPLY_0 : new IntegerReply(set.size());
        }

        final ShardOpts opts = shardOpts();
        ArrayList<Promise<RedisHashKeys>> promises = new ArrayList<>(list.size());
        for (int i = 0; i < list.size(); i++) {
            var other = list.get(i);
            var p = SlotHub.invoke(other.slot(), servicesSnapshot(), ctx -> SGroup.getRedisSet(other, ctx, opts));
            promises.add(p);
        }

        var asyncReply = new AsyncReply();

        // Dispatch destination writes onto the destination slot's eventloop and settle asyncReply
        // only after the destination write succeeds or fails, preserving owner-thread safety on
        // both reactor and non-reactor paths and avoiding client hangs on dst errors.
        Promises.all(promises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("sdiffstore error={}, isInter={}, isUnion={}", e.getMessage(), isInter, isUnion);
                asyncReply.completeExceptionally(Utils.wrapException("sdiffstore", e));
                return;
            }

            var rhk = promises.getFirst().getResult();
            if (rhk == null) {
                if (isUnion) {
                    // a missing first key is an empty set, the union continues with the remaining keys
                    rhk = new RedisHashKeys();
                } else {
                    finishSetStore(asyncReply, dstSlotWithKeyHash, null, IntegerReply.REPLY_0);
                    return;
                }
            }
            if (rhk.isEmpty()) {
                if (isInter || !isUnion) {
                    finishSetStore(asyncReply, dstSlotWithKeyHash, null, IntegerReply.REPLY_0);
                    return;
                }
            }

            var set = rhk.getSet();

            ArrayList<RedisHashKeys> otherRhkList = new ArrayList<>(list.size() - 1);
            for (int i = 1; i < promises.size(); i++) {
                otherRhkList.add(promises.get(i).getResult());
            }
            operateSet(set, otherRhkList, isInter, isUnion);

            var finalRhk = rhk;
            var successReply = set.isEmpty() ? IntegerReply.REPLY_0 : new IntegerReply(set.size());
            finishSetStore(asyncReply, dstSlotWithKeyHash, finalRhk, successReply);
        });

        return asyncReply;
    }

    private void finishSetStore(AsyncReply asyncReply,
                                SlotWithKeyHash dstSlotWithKeyHash,
                                RedisHashKeys rhkToSave,
                                Reply successReply) {
        final ShardOpts opts = shardOpts();
        final DictMap dictMapFinal = DictMap.getInstance();
        SlotHub.invoke(dstSlotWithKeyHash.slot(), servicesSnapshot(), ctx -> {
            if (rhkToSave == null) {
                return ShardStorage.removeDelay(ctx, opts, dstSlotWithKeyHash);
            }
            return SGroup.saveRedisSet(rhkToSave, dstSlotWithKeyHash, ctx, opts, dictMapFinal);
        }).whenComplete((r, ex) -> {
            if (ex != null) {
                if (ex instanceof ReadonlyException || ex.getCause() instanceof ReadonlyException) {
                    asyncReply.complete(ErrorReply.READONLY);
                } else {
                    log.error("sdiffstore dst write failed, slot={}", dstSlotWithKeyHash.slot(), ex);
                    asyncReply.completeExceptionally(Utils.wrapException("sdiffstore", ex));
                }
                return;
            }
            // before asyncReply.complete: the completion publishes the attribution to the net worker
            recordWrite(dstSlotWithKeyHash.slot(), r);
            asyncReply.complete(successReply);
        });
    }

    private CommandResult sintercard() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var numkeysBytes = data[1];
        int numkeys;
        try {
            numkeys = Integer.parseInt(new String(numkeysBytes));
        } catch (NumberFormatException e) {
            return new ErrorReply("numkeys should be greater than 0");
        }

        if (numkeys < 1) {
            return new ErrorReply("numkeys should be greater than 0");
        }

        int remainingArgsForLimit = data.length - (numkeys + 2);
        if (remainingArgsForLimit < 0) {
            return ErrorReply.SYNTAX;
        }

        ArrayList<SlotWithKeyHash> list = new ArrayList<>(numkeys);
        // begin from 2
        for (int i = 2, j = 0; i < numkeys + 2; i++, j++) {
            var keyBytes = data[i];
            if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }

            var slotWithKeyHash = slotWithKeyHashListParsed.get(j);
            list.add(slotWithKeyHash);
        }

        int limit = 0;
        // limit
        if (remainingArgsForLimit > 0) {
            if (remainingArgsForLimit != 2) {
                return ErrorReply.SYNTAX;
            }

            var limitFlagBytes = data[numkeys + 2];
            if (!"limit".equalsIgnoreCase(new String(limitFlagBytes))) {
                return ErrorReply.SYNTAX;
            }

            var limitBytes = data[numkeys + 3];
            try {
                limit = Integer.parseInt(new String(limitBytes));
            } catch (NumberFormatException e) {
                return new ErrorReply("LIMIT can't be negative");
            }

            if (limit < 0) {
                return new ErrorReply("LIMIT can't be negative");
            }
        }

        var first = list.getFirst();
        var rhk = getRedisSet(first);
        if (rhk == null) {
            return IntegerReply.REPLY_0;
        }
        if (rhk.isEmpty()) {
            return IntegerReply.REPLY_0;
        }

        if (list.size() == 1) {
            int size = rhk.size();
            int min = limit != 0 ? Math.min(size, limit) : size;
            return min == 0 ? IntegerReply.REPLY_0 : new IntegerReply(min);
        }

        var set = rhk.getSet();
        if (!isCrossRequestWorker) {
            for (int i = 1; i < list.size(); i++) {
                var other = list.get(i);
                var otherRhk = getRedisSet(other);

                if (otherRhk != null) {
                    set.retainAll(otherRhk.getSet());
                    if (set.isEmpty()) {
                        break;
                    }
                } else {
                    set.clear();
                    break;
                }
            }

            int min = limit != 0 ? Math.min(set.size(), limit) : set.size();
            return min == 0 ? IntegerReply.REPLY_0 : new IntegerReply(min);
        }

        final ShardOpts opts = shardOpts();
        ArrayList<Promise<RedisHashKeys>> promises = new ArrayList<>(list.size() - 1);
        for (int i = 1; i < list.size(); i++) {
            var other = list.get(i);
            var p = SlotHub.invoke(other.slot(), servicesSnapshot(), ctx -> SGroup.getRedisSet(other, ctx, opts));
            promises.add(p);
        }

        var asyncReply = new AsyncReply();

        int finalLimit = limit;
        Promises.all(promises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("sintercard error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("sintercard", e));
                return;
            }

            for (var promise : promises) {
                var otherRhk = promise.getResult();
                if (otherRhk != null) {
                    set.retainAll(otherRhk.getSet());
                    if (set.isEmpty()) {
                        break;
                    }
                } else {
                    set.clear();
                    break;
                }
            }

            int min = finalLimit != 0 ? Math.min(set.size(), finalLimit) : set.size();
            asyncReply.complete(min == 0 ? IntegerReply.REPLY_0 : new IntegerReply(min));
        });

        return asyncReply;
    }

    private Reply sismember() {
        if (data.length != 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var memberBytes = data[2];
        if (memberBytes.length > RedisHashKeys.SET_MEMBER_MAX_LENGTH) {
            return ErrorReply.SET_MEMBER_LENGTH_TO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var encodedBytes = get(slotWithKeyHash, false, CompressedValue.SP_TYPE_SET);
        if (encodedBytes == null) {
            return IntegerReply.REPLY_0;
        }

        final var isMemberArray = new boolean[1];
        RedisHashKeys.iterate(encodedBytes, true, (bytes, i, expireAt) -> {
            if (Arrays.equals(memberBytes, bytes)) {
                isMemberArray[0] = true;
                return true;
            }
            return false;
        });

        return isMemberArray[0] ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
    }

    private Reply smembers() {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var encodedBytes = get(slotWithKeyHash, false, CompressedValue.SP_TYPE_SET);
        if (encodedBytes == null) {
            return MultiBulkReply.EMPTY;
        }

        var buffer = ByteBuffer.wrap(encodedBytes);
        var size = buffer.getShort();
        if (size == 0) {
            return MultiBulkReply.EMPTY;
        }

        var replies = new Reply[size];
        RedisHashKeys.iterate(encodedBytes, true, (bytes, i, expireAt) -> {
            replies[i] = new BulkReply(bytes);
            return false;
        });
        return new MultiBulkReply(replies);
    }

    private Reply smismember() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var memberBytesArr = new byte[data.length - 2][];
        for (int i = 2; i < data.length; i++) {
            var memberBytes = data[i];
            if (memberBytes.length > RedisHashKeys.SET_MEMBER_MAX_LENGTH) {
                return ErrorReply.SET_MEMBER_LENGTH_TO_LONG;
            }
            memberBytesArr[i - 2] = memberBytes;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhk = getRedisSet(slotWithKeyHash);

        var replies = new Reply[memberBytesArr.length];
        for (int i = 0; i < memberBytesArr.length; i++) {
            var isMember = rhk != null && rhk.contains(new String(memberBytesArr[i]));
            replies[i] = isMember ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
        }
        return new MultiBulkReply(replies);
    }

    private CommandResult sort(boolean canDoStore) {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        String byPattern = null;
        int offset = 0;
        int count = -1;
        ArrayList<String> getPatternList = new ArrayList<>();
        boolean isAsc = true;
        boolean isAlpha = false;
        byte[] dstKeyBytes = null;

        for (int i = 2; i < data.length; i++) {
            var arg = new String(data[i]).toUpperCase();
            switch (arg) {
                case "BY":
                    if (i + 1 >= data.length) {
                        return ErrorReply.SYNTAX;
                    }
                    byPattern = new String(data[i + 1]);
                    i += 1;
                    continue;
                case "LIMIT":
                    if (i + 2 >= data.length) {
                        return ErrorReply.SYNTAX;
                    }
                    try {
                        offset = Integer.parseInt(new String(data[i + 1]));
                        count = Integer.parseInt(new String(data[i + 2]));
                    } catch (NumberFormatException ignore) {
                        return ErrorReply.INVALID_INTEGER;
                    }
                    i += 2;
                    continue;
                case "GET":
                    if (i + 1 >= data.length) {
                        return ErrorReply.SYNTAX;
                    }
                    getPatternList.add(new String(data[i + 1]));
                    i += 1;
                    continue;
                case "DESC":
                    isAsc = false;
                    continue;
                case "ALPHA":
                    isAlpha = true;
                    continue;
                case "STORE":
                    if (i + 1 >= data.length) {
                        return ErrorReply.SYNTAX;
                    }
                    dstKeyBytes = data[i + 1];
                    i += 1;
                    continue;
                default:
                    return ErrorReply.SYNTAX;
            }
        }

        if (offset < 0) {
            // redis clamps a negative limit offset to 0
            offset = 0;
        }

        if (!canDoStore && dstKeyBytes != null) {
            return new ErrorReply("sort_ro not support store");
        }
        var isStore = dstKeyBytes != null;

        if (dstKeyBytes != null && dstKeyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            // the STORE destination key must be validated like every other multi-key write
            // path in this class (sdiffstore, smove), the key length invariant must hold
            return ErrorReply.KEY_TOO_LONG;
        }

        if (count == 0) {
            // LIMIT offset 0 was given — redis returns an empty result; count is -1
            // when no LIMIT was parsed and never 0 otherwise
            return isStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
        }

        if (byPattern != null) {
            return new ErrorReply("sort by pattern not support yet");
        }

        if (!getPatternList.isEmpty()) {
            // returning the sorted elements while ignoring GET would be a silent wrong
            // answer, answer an explicit not-support error instead
            return new ErrorReply("sort get pattern not support yet");
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            return isStore ? IntegerReply.REPLY_0 : MultiBulkReply.EMPTY;
        }

        if (!cv.isList() && !cv.isSet() && !cv.isZSet()) {
            return ErrorReply.WRONG_TYPE;
        }

        var encodedBytes = getValueBytesByCv(cv, slotWithKeyHash);
        if (cv.isList()) {
            var rl = RedisList.decode(encodedBytes);
            var list = rl.getList();
            if (count < 0) {
                count = list.size();
            }

            if (isAlpha) {
                boolean finalIsAsc = isAsc;
                list.sort((o1, o2) -> {
                    var r = new String(o1).compareTo(new String(o2));
                    return finalIsAsc ? r : -r;
                });
            } else {
                try {
                    // redis converts every element to double, validate even when the sort
                    // of a short list would never invoke the comparator
                    for (var bytes : list) {
                        Double.parseDouble(new String(bytes));
                    }
                    boolean finalIsAsc1 = isAsc;
                    list.sort((o1, o2) -> {
                        // redis compares the values as doubles, and Double.compare cannot overflow
                        var r = Double.compare(Double.parseDouble(new String(o1)), Double.parseDouble(new String(o2)));
                        return finalIsAsc1 ? r : -r;
                    });
                } catch (NumberFormatException ignore) {
                    // redis answers "One or more scores can't be converted into double"
                    return ErrorReply.SORT_SCORE_NOT_DOUBLE;
                }
            }

            // offset and count
            List<byte[]> subList = offset >= list.size() ? Collections.emptyList() :
                    list.subList(offset, Math.min(offset + count, list.size()));

            if (isStore) {
                var dstSlotWithKeyHash = slot(dstKeyBytes, slotNumber);
                var dstRl = new RedisList();
                for (var e : subList) {
                    dstRl.addLast(e);
                }

                var subListSize = subList.size();
                var asyncReply = new AsyncReply();

                final ShardOpts opts = shardOpts();
                final DictMap dictMapFinal = DictMap.getInstance();

                var p = SlotHub.invoke(dstSlotWithKeyHash.slot(), servicesSnapshot(),
                        ctx -> LGroup.saveRedisList(dstRl, dstSlotWithKeyHash, ctx, opts, dictMapFinal));

                p.whenComplete((v, t) -> {
                    if (t != null) {
                        asyncReply.completeExceptionally(Utils.wrapException("sort", t));
                    } else {
                        // before asyncReply.complete: the completion publishes the attribution to the net worker
                        recordWrite(dstSlotWithKeyHash.slot(), v);
                        asyncReply.complete(new IntegerReply(subListSize));
                    }
                });

                return asyncReply;
            } else {
                return new MultiBulkReply(subList.stream().map(BulkReply::new).toArray(Reply[]::new));
            }
        } else if (cv.isSet()) {
            var rhk = RedisHashKeys.decode(encodedBytes);
            var set = rhk.getSet();
            if (count < 0) {
                count = set.size();
            }

            ArrayList<String> subList = new ArrayList<>();
            if (!isAlpha) {
                // redis compares the values as doubles; the original member strings are returned
                var sortedMembers = new ArrayList<String>(set);
                try {
                    for (var m : sortedMembers) {
                        Double.parseDouble(m);
                    }
                    sortedMembers.sort(isAsc ? Comparator.comparingDouble(Double::parseDouble)
                            : Comparator.comparingDouble(Double::parseDouble).reversed());
                } catch (NumberFormatException ignore) {
                    // redis answers "One or more scores can't be converted into double"
                    return ErrorReply.SORT_SCORE_NOT_DOUBLE;
                }

                // offset and count
                var it = sortedMembers.iterator();
                int c = 0;
                while (it.hasNext()) {
                    if (c >= count) {
                        break;
                    }
                    var e = it.next();
                    if (offset <= 0) {
                        subList.add(e);
                        offset--;
                        c++;
                    } else {
                        offset--;
                    }
                }
            } else {
                // already sorted
                var it = isAsc ? set.iterator() : set.descendingIterator();
                int c = 0;
                while (it.hasNext()) {
                    if (c >= count) {
                        break;
                    }
                    var e = it.next();
                    if (offset <= 0) {
                        subList.add(e);
                        offset--;
                        c++;
                    } else {
                        offset--;
                    }
                }
            }

            if (isStore) {
                var dstSlotWithKeyHash = slot(dstKeyBytes, slotNumber);
                // redis stores the sorted result as a list regardless of the source type
                var dstRl = new RedisList();
                for (var e : subList) {
                    dstRl.addLast(e.getBytes());
                }

                var subListSize = subList.size();
                var asyncReply = new AsyncReply();

                final ShardOpts opts = shardOpts();
                final DictMap dictMapFinal = DictMap.getInstance();

                var p = SlotHub.invoke(dstSlotWithKeyHash.slot(), servicesSnapshot(),
                        ctx -> LGroup.saveRedisList(dstRl, dstSlotWithKeyHash, ctx, opts, dictMapFinal));

                p.whenComplete((v, t) -> {
                    if (t != null) {
                        asyncReply.completeExceptionally(Utils.wrapException("sort", t));
                    } else {
                        // before asyncReply.complete: the completion publishes the attribution to the net worker
                        recordWrite(dstSlotWithKeyHash.slot(), v);
                        asyncReply.complete(new IntegerReply(subListSize));
                    }
                });

                return asyncReply;
            } else {
                return subList.isEmpty() ? MultiBulkReply.EMPTY : new MultiBulkReply(subList.stream().map(x -> new BulkReply(x)).toArray(Reply[]::new));
            }
        } else {
            var rz = RedisZSet.decode(encodedBytes);
            var set = rz.getSet();
            if (count < 0) {
                count = set.size();
            }

            ArrayList<String> subList = new ArrayList<>();
            if (!isAlpha) {
                // redis ignores the scores and sorts the members by value interpreted
                // as double; the original member strings are returned
                var sortedMembers = new ArrayList<String>(set.size());
                for (var sv : set) {
                    sortedMembers.add(sv.member());
                }
                try {
                    for (var m : sortedMembers) {
                        Double.parseDouble(m);
                    }
                    sortedMembers.sort(isAsc ? Comparator.comparingDouble(Double::parseDouble)
                            : Comparator.comparingDouble(Double::parseDouble).reversed());
                } catch (NumberFormatException ignore) {
                    // redis answers "One or more scores can't be converted into double"
                    return ErrorReply.SORT_SCORE_NOT_DOUBLE;
                }

                // offset and count
                var it = sortedMembers.iterator();
                int c = 0;
                while (it.hasNext()) {
                    if (c >= count) {
                        break;
                    }
                    var e = it.next();
                    if (offset <= 0) {
                        subList.add(e);
                        offset--;
                        c++;
                    } else {
                        offset--;
                    }
                }
            } else {
                var sortedList = set.stream().map(RedisZSet.ScoreValue::member).sorted().collect(Collectors.toCollection(TreeSet::new));
                var it = isAsc ? sortedList.iterator() : sortedList.descendingIterator();
                int c = 0;
                while (it.hasNext()) {
                    if (c >= count) {
                        break;
                    }
                    var e = it.next();
                    if (offset <= 0) {
                        subList.add(e);
                        offset--;
                        c++;
                    } else {
                        offset--;
                    }
                }
            }

            if (isStore) {
                var dstSlotWithKeyHash = slot(dstKeyBytes, slotNumber);
                // redis stores the sorted result as a list regardless of the source type
                var dstRl = new RedisList();
                for (var e : subList) {
                    dstRl.addLast(e.getBytes());
                }

                var subListSize = subList.size();
                var asyncReply = new AsyncReply();

                final ShardOpts opts = shardOpts();
                final DictMap dictMapFinal = DictMap.getInstance();

                var p = SlotHub.invoke(dstSlotWithKeyHash.slot(), servicesSnapshot(),
                        ctx -> LGroup.saveRedisList(dstRl, dstSlotWithKeyHash, ctx, opts, dictMapFinal));

                p.whenComplete((v, t) -> {
                    if (t != null) {
                        asyncReply.completeExceptionally(Utils.wrapException("sort", t));
                    } else {
                        // before asyncReply.complete: the completion publishes the attribution to the net worker
                        recordWrite(dstSlotWithKeyHash.slot(), v);
                        asyncReply.complete(new IntegerReply(subListSize));
                    }
                });

                return asyncReply;
            } else {
                return subList.isEmpty() ? MultiBulkReply.EMPTY : new MultiBulkReply(subList.stream().map(x -> new BulkReply(x)).toArray(Reply[]::new));
            }
        }
    }

    private CommandResult smove() {
        if (data.length != 4) {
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

        var memberBytes = data[3];
        if (memberBytes.length > RedisHashKeys.SET_MEMBER_MAX_LENGTH) {
            return ErrorReply.SET_MEMBER_LENGTH_TO_LONG;
        }

        var srcSlotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var dstSlotWithKeyHash = slotWithKeyHashListParsed.getLast();

        var srcRhk = getRedisSet(srcSlotWithKeyHash);
        if (srcRhk == null) {
            return IntegerReply.REPLY_0;
        }

        var member = new String(memberBytes);
        var isMember = srcRhk.remove(member);
        if (!isMember) {
            return IntegerReply.REPLY_0;
        }

        if (!isCrossRequestWorker) {
            // validate the destination type before persisting the source removal,
            // a wrong-type dst must not destroy the moved member
            var dstRhk = getRedisSet(dstSlotWithKeyHash);
            if (dstRhk == null) {
                dstRhk = new RedisHashKeys();
            }
            dstRhk.add(member);

            saveRedisSet(srcRhk, srcSlotWithKeyHash);
            saveRedisSet(dstRhk, dstSlotWithKeyHash);
            return IntegerReply.REPLY_1;
        }

        var asyncReply = new AsyncReply();

        // handle() runs on the src slot worker (src is the first key), so the dst set
        // read+write must be dispatched to the dst slot eventloop to stay on the owning thread;
        // the dst read+write runs inside asyncCall so a dst failure (wrong type / missing dict)
        // settles the reply with an error instead of hanging, and the src removal is persisted
        // only after the dst write succeeded
        final ShardOpts opts = shardOpts();
        final DictMap dictMapFinal = DictMap.getInstance();

        SlotHub.invoke(dstSlotWithKeyHash.slot(), servicesSnapshot(), ctx -> {
            var dstRhk = SGroup.getRedisSet(dstSlotWithKeyHash, ctx, opts);
            if (dstRhk == null) {
                dstRhk = new RedisHashKeys();
            }
            dstRhk.add(member);

            return SGroup.saveRedisSet(dstRhk, dstSlotWithKeyHash, ctx, opts, dictMapFinal);
        }).whenComplete((r, e) -> {
            if (e != null) {
                log.error("smove dst error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("smove", e));
                return;
            }

            // on the reactor path this callback is bounced back to the src slot worker
            recordWrite(dstSlotWithKeyHash.slot(), r);
            saveRedisSet(srcRhk, srcSlotWithKeyHash);
            asyncReply.complete(IntegerReply.REPLY_1);
        });

        return asyncReply;
    }

    private Reply srandmember(boolean doPop) {
        if (data.length != 2 && data.length != 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        boolean hasCount = data.length == 3;
        int count = 1;
        if (hasCount) {
            var countBytes = data[2];
            try {
                count = Integer.parseInt(new String(countBytes));
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }

            if (doPop && count < 0) {
                return ErrorReply.INVALID_INTEGER;
            }
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhk = getRedisSet(slotWithKeyHash);
        if (rhk == null) {
            return hasCount ? MultiBulkReply.EMPTY : NilReply.INSTANCE;
        }
        if (rhk.isEmpty()) {
            return hasCount ? MultiBulkReply.EMPTY : NilReply.INSTANCE;
        }

        var set = rhk.getSet();
        int size = set.size();
        if (count > size) {
            count = size;
        }

        int absCount = Math.abs(count);

        ArrayList<Integer> indexes = HGroup.getRandIndex(count, size, absCount);

        var members = new String[indexes.size()];

        int j = 0;
        var it = set.iterator();
        while (it.hasNext()) {
            var member = it.next();

            // only remove once
            boolean isAlreadyRemoved = false;

            for (int k = 0; k < indexes.size(); k++) {
                Integer index = indexes.get(k);
                if (index != null && index == j) {
                    members[k] = member;
                    if (!isAlreadyRemoved && doPop) {
                        it.remove();
                        isAlreadyRemoved = true;
                    }
                    indexes.set(k, null);
                }
            }
            j++;
        }

        if (doPop) {
            saveRedisSet(rhk, slotWithKeyHash);
        }

        if (hasCount) {
            var replies = new Reply[members.length];
            for (int i = 0; i < members.length; i++) {
                replies[i] = new BulkReply(members[i]);
            }
            return new MultiBulkReply(replies);
        } else {
            return new BulkReply(members[0]);
        }
    }

    private Reply srem() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var memberBytesArr = new byte[data.length - 2][];
        for (int i = 2; i < data.length; i++) {
            var memberBytes = data[i];
            if (memberBytes.length > RedisHashKeys.SET_MEMBER_MAX_LENGTH) {
                return ErrorReply.SET_MEMBER_LENGTH_TO_LONG;
            }
            memberBytesArr[i - 2] = memberBytes;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var rhk = getRedisSet(slotWithKeyHash);
        if (rhk == null) {
            return IntegerReply.REPLY_0;
        }
        if (rhk.isEmpty()) {
            return IntegerReply.REPLY_0;
        }

        int removed = 0;
        for (var memberBytes : memberBytesArr) {
            var isMember = rhk.remove(new String(memberBytes));
            if (isMember) {
                removed++;
            }
        }

        saveRedisSet(rhk, slotWithKeyHash);
        return new IntegerReply(removed);
    }

    private Reply sscan() {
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
        var mainKeyCv = getCv(slotWithKeyHash, false);
        if (mainKeyCv != null) {
            if (mainKeyCv.getRealDictSeqOrSpType() != CompressedValue.SP_TYPE_SET) {
                return ErrorReply.WRONG_TYPE;
            }
        } else if (exists(slot(RedisHashKeys.keysKey(slotWithKeyHash.rawKey())))) {
            // a split stored hash keeps no value under the main key, only the h_k_ index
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

        if (mainKeyCv == null) {
            return MultiBulkReply.SCAN_EMPTY;
        }

        var rhk = RedisHashKeys.decode(getValueBytesByCv(mainKeyCv, slotWithKeyHash));
        if (rhk.isEmpty()) {
            return MultiBulkReply.SCAN_EMPTY;
        }

        var set = rhk.getSet();
        long skipCount = cursorLong;

        ArrayList<String> matchMembers = new ArrayList<>();
        int loopCount = 0;
        for (var member : set) {
            loopCount++;
            if (!KeyLoader.isKeyMatch(member, matchPattern)) {
                continue;
            }

            if (skipCount > 0) {
                skipCount--;
                continue;
            }

            matchMembers.add(member);
            if (matchMembers.size() >= count) {
                break;
            }
        }

        if (matchMembers.isEmpty()) {
            return MultiBulkReply.SCAN_EMPTY;
        }

        var replies = new Reply[matchMembers.size()];
        for (int i = 0; i < matchMembers.size(); i++) {
            replies[i] = new BulkReply(matchMembers.get(i));
        }

        var isEnd = loopCount == set.size();
        var nextCursor = String.valueOf(isEnd ? 0L : cursorLong + matchMembers.size());
        return new MultiBulkReply(new Reply[]{new BulkReply(nextCursor), new MultiBulkReply(replies)});
    }

    Reply subscribe(boolean isPattern) {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        var channels = new ArrayList<String>(data.length - 1);
        for (int i = 1; i < data.length; i++) {
            var channel = new String(data[i]);
            channels.add(channel);
        }

        // check acl
        var u = getAuthU();
        if (u == null || !u.isOn()) {
            return ErrorReply.ACL_PERMIT_LIMIT;
        }

        for (var channel : channels) {
            if (!u.checkChannels(channel)) {
                return ErrorReply.ACL_PERMIT_LIMIT;
            }
        }

        var socketInInspector = localPersist.getSocketInspector();

        // redis replies one 3-element frame per channel, with this client's own subscription count
        var triples = new ArrayList<Reply>(channels.size());
        for (var channel : channels) {
            triples.add(new MultiBulkReply(new Reply[]{
                    new BulkReply(isPattern ? "psubscribe" : "subscribe"),
                    new BulkReply(channel),
                    new IntegerReply(socketInInspector.subscribe(channel, isPattern, socket))}));
        }

        // a single confirmation is the frame itself
        if (triples.size() == 1) {
            return triples.getFirst();
        }

        return new MultiFrameReply(triples.toArray(new Reply[0]));
    }
}
