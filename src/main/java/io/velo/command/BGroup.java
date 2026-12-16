package io.velo.command;

import com.github.luben.zstd.Zstd;
import com.google.common.annotations.VisibleForTesting;
import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.promise.Promise;
import io.activej.promise.Promises;
import io.activej.reactor.Reactor;
import io.velo.BaseCommand;
import io.velo.CompressedValue;
import io.velo.ShardServices;
import io.velo.SlotHub;
import io.velo.SocketInspector;
import io.velo.ShardContext;
import io.velo.ShardOpts;
import io.velo.ShardStorage;
import io.velo.Utils;
import io.velo.persist.Wal;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.IntegerReply;
import io.velo.reply.MultiBulkReply;
import io.velo.reply.NullArrayReply;
import io.velo.reply.OKReply;
import io.velo.reply.Reply;
import io.velo.DictMap;
import io.velo.TypeMismatchException;
import io.velo.type.RedisBF;
import io.velo.type.RedisList;
import io.velo.type.RedisZSet;
import io.velo.type.RedisBitSet;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Handles Redis commands starting with letter 'B'.
 * This includes commands like BITCOUNT, BF.*, BLPOP, BRPOP, BGSAVE, etc.
 */
public class BGroup extends BaseCommand {
    static {
        CommandRegistry.register(new CommandEntry(
                "bgsave", -1,
                Set.of("admin", "noscript"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@slow"),
                "server",
                "Asynchronously save the dataset to disk.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "bitcount", -2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@bitmap", "@slow"),
                "bitmap",
                "Count the number of set bits (population counting) in a string.",
                "2.6.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "bitop", -4,
                Set.of("write", "denyoom"),
                2, -1, 1,
                Set.of("@write", "@bitmap", "@slow"),
                "bitmap",
                "Perform a bitwise operation between multiple keys and store the result in the destination key.",
                "2.6.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "bitpos", -3,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@bitmap", "@slow"),
                "bitmap",
                "Find the position of the first bit set or clear in a string.",
                "2.8.7", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "blmove", 6,
                Set.of("write", "denyoom", "blocking"),
                1, 2, 1,
                Set.of("@write", "@list", "@slow", "@blocking"),
                "list",
                "Blocking version of LMOVE.",
                "6.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "blmpop", -5,
                Set.of("write", "blocking", "movablekeys"),
                0, 0, 0,
                Set.of("@write", "@list", "@slow", "@blocking"),
                "list",
                "Blocking variant of LMPOP.",
                "7.0.0", "O(N+M)"));
        CommandRegistry.register(new CommandEntry(
                "blpop", -3,
                Set.of("write", "blocking"),
                1, -2, 1,
                Set.of("@write", "@list", "@slow", "@blocking"),
                "list",
                "Remove and get the first element in a list, or block until one is available.",
                "2.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "brpop", -3,
                Set.of("write", "blocking"),
                1, -2, 1,
                Set.of("@write", "@list", "@slow", "@blocking"),
                "list",
                "Remove and get the last element in a list, or block until one is available.",
                "2.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "brpoplpush", 4,
                Set.of("write", "denyoom", "blocking"),
                1, 2, 1,
                Set.of("@write", "@list", "@slow", "@blocking"),
                "list",
                "Pop an element from a list, push it to another list and return it; or block until one is available.",
                "2.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "bzmpop", -5,
                Set.of("write", "blocking", "movablekeys"),
                0, 0, 0,
                Set.of("@write", "@sortedset", "@slow", "@blocking"),
                "sorted_set",
                "Blocking variant of ZMPOP.",
                "7.0.0", "O(K)+O(M*log(N))"));
        CommandRegistry.register(new CommandEntry(
                "bzpopmax", -3,
                Set.of("write", "fast", "blocking"),
                1, -2, 1,
                Set.of("@write", "@sortedset", "@fast", "@blocking"),
                "sorted_set",
                "Remove and return the member with the highest score, or block until one is available.",
                "5.0.0", "O(log(N))"));
        CommandRegistry.register(new CommandEntry(
                "bzpopmin", -3,
                Set.of("write", "fast", "blocking"),
                1, -2, 1,
                Set.of("@write", "@sortedset", "@fast", "@blocking"),
                "sorted_set",
                "Remove and return the member with the lowest score, or block until one is available.",
                "5.0.0", "O(log(N))"));
        CommandRegistry.register(new CommandEntry(
                "bf.add", -3,
                Set.of("write", "denyoom"),
                1, 1, 1,
                Set.of("@write", "@bloom"),
                "bloom",
                "Add an element to a Bloom filter.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "bf.card", 2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@bloom"),
                "bloom",
                "Return the cardinality of a Bloom filter.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "bf.exists", 3,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@bloom"),
                "bloom",
                "Determine whether an item exists in a Bloom filter.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "bf.info", -2,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@bloom"),
                "bloom",
                "Return information about a Bloom filter.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "bf.insert", -4,
                Set.of("write", "denyoom"),
                1, 1, 1,
                Set.of("@write", "@bloom"),
                "bloom",
                "Add one or more elements to a Bloom filter, creating it if it does not yet exist.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "bf.loadchunk", 4,
                Set.of("write"),
                1, 1, 1,
                Set.of("@write", "@bloom"),
                "bloom",
                "Restore a Bloom filter previously saved using SCANDUMP.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "bf.madd", -3,
                Set.of("write", "denyoom"),
                1, 1, 1,
                Set.of("@write", "@bloom"),
                "bloom",
                "Add multiple elements to a Bloom filter.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "bf.mexists", -3,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@bloom"),
                "bloom",
                "Determine whether multiple items exist in a Bloom filter.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "bf.reserve", -4,
                Set.of("write"),
                1, 1, 1,
                Set.of("@write", "@bloom"),
                "bloom",
                "Create an empty Bloom filter with a desired initial capacity and false positive ratio.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "bf.scandump", 3,
                Set.of("readonly"),
                1, 1, 1,
                Set.of("@read", "@bloom"),
                "bloom",
                "Begin an incremental save of a Bloom filter.",
                "1.0.0", "O(N)"));
    }

    /**
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public BGroup(String cmd, byte[][] data, ITcpSocket socket) {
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
        if ("bitcount".equals(cmd) || "bitpos".equals(cmd) || cmd.startsWith("bf.")) {
            if (data.length < 2) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            return slotWithKeyHashList;
        }

        if ("bitop".equals(cmd)) {
            // eg. bitop and dst src1 src2
            if (data.length < 4) {
                return slotWithKeyHashList;
            }
            // the destination key and all the source keys, the operation name at index 1 is not a key
            addToSlotWithKeyHashList(slotWithKeyHashList, data, slotNumber, BaseCommand.KeyIndexBegin2);
            return slotWithKeyHashList;
        }

        if ("blmove".equals(cmd) || "brpoplpush".equals(cmd)) {
            if ("blmove".equals(cmd) && data.length != 6) {
                return slotWithKeyHashList;
            }
            if ("brpoplpush".equals(cmd) && data.length != 4) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            slotWithKeyHashList.add(slot(data[2], slotNumber));
            return slotWithKeyHashList;
        }

        if ("blmpop".equals(cmd)) {
            if (data.length < 5) {
                return slotWithKeyHashList;
            }
            int numKeys;
            try {
                numKeys = Integer.parseInt(new String(data[2]));
            } catch (NumberFormatException e) {
                return slotWithKeyHashList;
            }
            if (numKeys <= 0 || data.length < 3 + numKeys + 1) {
                return slotWithKeyHashList;
            }
            for (int i = 0; i < numKeys; i++) {
                slotWithKeyHashList.add(slot(data[3 + i], slotNumber));
            }
            return slotWithKeyHashList;
        }

        if ("blpop".equals(cmd) || "brpop".equals(cmd)) {
            if (data.length < 3) {
                return slotWithKeyHashList;
            }

            // eg. blpop key1 key2 timeout
            for (int i = 1; i < data.length - 1; i++) {
                var keyBytes = data[i];
                var slotWithKeyHash = slot(keyBytes, slotNumber);
                slotWithKeyHashList.add(slotWithKeyHash);
            }
            return slotWithKeyHashList;
        }

        if ("bzmpop".equals(cmd)) {
            if (data.length < 5) {
                return slotWithKeyHashList;
            }
            int numKeys;
            try {
                numKeys = Integer.parseInt(new String(data[2]));
            } catch (NumberFormatException e) {
                return slotWithKeyHashList;
            }
            if (numKeys <= 0 || data.length < 3 + numKeys + 1) {
                return slotWithKeyHashList;
            }
            for (int i = 0; i < numKeys; i++) {
                slotWithKeyHashList.add(slot(data[3 + i], slotNumber));
            }
            return slotWithKeyHashList;
        }

        if ("bzpopmax".equals(cmd) || "bzpopmin".equals(cmd)) {
            if (data.length < 3) {
                return slotWithKeyHashList;
            }

            // eg. bzpopmin key1 key2 timeout
            for (int i = 1; i < data.length - 1; i++) {
                slotWithKeyHashList.add(slot(data[i], slotNumber));
            }
            return slotWithKeyHashList;
        }

        return slotWithKeyHashList;
    }

    /**
     * The timestamp (in milliseconds) of the last successful BGSAVE operation.
     */
    public static final AtomicLong lastBgSaveMillis = new AtomicLong(0);

    /**
     * Handles the command and returns the reply.
     *
     * @return the reply for this command
     */
    @Override
    public CommandResult handle() {
        if (cmd.startsWith("bf.")) {
            return bf();
        }

        if ("bgsave".equals(cmd)) {
            lastBgSaveMillis.set(System.currentTimeMillis());
            return OKReply.INSTANCE;
        }

        if ("bitcount".equals(cmd)) {
            return bitcount();
        }

        if ("bitpos".equals(cmd)) {
            return bitpos();
        }

        if ("bitop".equals(cmd)) {
            return bitop();
        }

        if ("blmpop".equals(cmd)) {
            return blmpop();
        }

        if ("blmove".equals(cmd)) {
            var lGroup = new LGroup(null, data, socket);
            lGroup.from(this);
            return lGroup.lmove(true);
        }

        if ("blpop".equals(cmd)) {
            return blpop(true);
        }

        if ("brpop".equals(cmd)) {
            return blpop(false);
        }

        if ("brpoplpush".equals(cmd)) {
            var dd = new byte[6][];
            dd[0] = data[0];
            dd[1] = data[1];
            dd[2] = data[2];
            dd[3] = "right".getBytes();
            dd[4] = "left".getBytes();
            // timeout
            dd[5] = data[3];

            var lGroup = new LGroup(null, dd, socket);
            lGroup.from(this);
            return lGroup.lmove(true);
        }

        if ("bzmpop".equals(cmd)) {
            return bzmpop();
        }

        if ("bzpopmax".equals(cmd) || "bzpopmin".equals(cmd)) {
            return bzpop("bzpopmin".equals(cmd));
        }

        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    private Reply bitcount() {
        if (data.length < 2) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        int start;
        int end;
        boolean isIndexUseBit;
        if (data.length == 2) {
            start = 0;
            end = -1;
            isIndexUseBit = false;
        } else {
            if (data.length != 4 && data.length != 5) {
                return ErrorReply.SYNTAX;
            }

            try {
                start = Integer.parseInt(new String(data[2]));
                end = Integer.parseInt(new String(data[3]));
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }

            isIndexUseBit = data.length == 5 && "bit".equalsIgnoreCase(new String(data[4]));
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            return IntegerReply.REPLY_0;
        }

        if (!cv.isTypeString()) {
            return ErrorReply.WRONG_TYPE;
        }

        var valueBytes = getValueBytesByCv(cv, slotWithKeyHash);
        var canIndexValueBytesLength = isIndexUseBit ? valueBytes.length * 8 : valueBytes.length;

        var startEndWith = IndexStartEndReset.reset(start, end, canIndexValueBytesLength);
        if (!startEndWith.valid()) {
            return IntegerReply.REPLY_0;
        }

        var bs = new RedisBitSet(valueBytes);
        int count = 0;
        if (isIndexUseBit) {
            for (int i = startEndWith.start(); i <= startEndWith.end(); i++) {
                if (bs.get(i)) {
                    count++;
                }
            }
        } else {
            for (int i = startEndWith.start() * 8; i <= (startEndWith.end() + 1) * 8 - 1; i++) {
                if (bs.get(i)) {
                    count++;
                }
            }
        }

        return new IntegerReply(count);
    }

    private Reply bitpos() {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }

        var bit1or0Bytes = data[2];
        int bit;
        try {
            bit = Integer.parseInt(new String(bit1or0Bytes));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }
        if (bit != 0 && bit != 1) {
            return new ErrorReply("The bit argument must be 1 or 0.");
        }
        boolean isBit1 = bit == 1;

        int start;
        int end;
        boolean isIndexUseBit;
        boolean isEndGiven;
        if (data.length == 3) {
            start = 0;
            end = -1;
            isIndexUseBit = false;
            isEndGiven = false;
        } else {
            if (data.length != 4 && data.length != 5 && data.length != 6) {
                return ErrorReply.SYNTAX;
            }

            try {
                start = Integer.parseInt(new String(data[3]));
                end = data.length >= 5 ? Integer.parseInt(new String(data[4])) : -1;
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }

            isIndexUseBit = data.length == 6 && "bit".equalsIgnoreCase(new String(data[5]));
            isEndGiven = data.length >= 5;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            // a missing key is an infinite array of zero bits
            return new IntegerReply(isBit1 ? -1 : 0);
        }

        if (!cv.isTypeString()) {
            return ErrorReply.WRONG_TYPE;
        }

        var valueBytes = getValueBytesByCv(cv, slotWithKeyHash);
        var canIndexValueBytesLength = isIndexUseBit ? valueBytes.length * 8 : valueBytes.length;

        var startEndWith = IndexStartEndReset.reset(start, end, canIndexValueBytesLength);
        if (!startEndWith.valid()) {
            return new IntegerReply(-1);
        }

        var bs = new RedisBitSet(valueBytes);
        int pos = -1;
        if (isIndexUseBit) {
            for (int i = startEndWith.start(); i <= startEndWith.end(); i++) {
                if ((bs.get(i) && isBit1) || (!bs.get(i) && !isBit1)) {
                    pos = i;
                    break;
                }
            }
        } else {
            for (int i = startEndWith.start() * 8; i <= (startEndWith.end() + 1) * 8 - 1; i++) {
                if ((bs.get(i) && isBit1) || (!bs.get(i) && !isBit1)) {
                    pos = i;
                    break;
                }
            }
        }

        if (pos == -1 && !isBit1 && !isEndGiven) {
            // the right of the string is padded with zeros when no range or the start argument only is given
            pos = valueBytes.length * 8;
        }

        return new IntegerReply(pos);
    }

    /**
     * A source key read for the cross worker bitop: the parsed list position and the value bytes.
     *
     * @param index      the position of the source key in the parsed slot list, 1 based
     * @param valueBytes the value bytes, null for a missing key
     */
    private record BitopRead(int index, byte[] valueBytes) {
    }

    /**
     * Reads the string values of the given source keys on the calling thread, must run on the owner
     * thread of their slot. Missing keys read as null (an all-zero string for the caller).
     *
     * @param subList the source keys to read
     * @return the reads in the same order, null when one of the keys holds a value of another type
     */
    private static ArrayList<BitopRead> readBitopSourceValues(ShardContext ctx, ShardOpts opts,
                                                            List<MGroup.IndexAndSlotWithKeyHash> subList) {
        var reads = new ArrayList<BitopRead>(subList.size());
        for (var one : subList) {
            try {
                reads.add(new BitopRead(one.index(), ShardStorage.get(ctx, opts, one.slotWithKeyHash(), true, new Integer[0])));
            } catch (TypeMismatchException e) {
                return null;
            }
        }
        return reads;
    }

    /**
     * Computes the bitwise operation result, redis bitops.c semantics: the result length is the
     * longest source length, bytes past a shorter or missing source count as zero.
     *
     * @param isAnd      whether the operation is AND
     * @param isOr       whether the operation is OR
     * @param isXor      whether the operation is XOR
     * @param isNot      whether the operation is NOT
     * @param srcValues  the source value bytes, null for a missing key
     * @return the result bytes, empty when all the sources are missing or empty
     */
    @VisibleForTesting
    static byte[] computeBitop(boolean isAnd, boolean isOr, boolean isXor, boolean isNot, byte[][] srcValues) {
        int maxlen = 0;
        for (var valueBytes : srcValues) {
            if (valueBytes != null && valueBytes.length > maxlen) {
                maxlen = valueBytes.length;
            }
        }

        // redis deletes the destination key and replies 0 when the result is empty
        if (maxlen == 0) {
            return new byte[0];
        }

        var res = new byte[maxlen];
        for (int j = 0; j < maxlen; j++) {
            int output = srcValues[0] != null && srcValues[0].length > j ? srcValues[0][j] : 0;
            if (isNot) {
                res[j] = (byte) ~output;
                continue;
            }
            for (int i = 1; i < srcValues.length; i++) {
                int b = srcValues[i] != null && srcValues[i].length > j ? srcValues[i][j] : 0;
                if (isAnd) {
                    output &= b;
                } else if (isOr) {
                    output |= b;
                } else if (isXor) {
                    output ^= b;
                }
            }
            res[j] = (byte) output;
        }
        return res;
    }

    /**
     * Writes the bitwise operation result to the destination key, an empty result deletes the key.
     * Must run on the owner thread of the destination slot.
     *
     * @param dstS    the destination key slot and hash
     * @param result  the result bytes
     * @param lsnSink receives the binlog LSN of the destination write, {@code 0L} when nothing was written
     * @return the integer reply with the result length
     */
    private static Reply storeBitopResult(ShardContext ctx, ShardOpts opts, SlotWithKeyHash dstS, byte[] result,
                                          AtomicLong lsnSink) {
        if (result.length > 0) {
            lsnSink.set(ShardStorage.set(ctx, opts, result, dstS, 0, 0L, false));
        } else {
            // the `removed` bit stays deliberately discarded: BITOP answers 0 for an empty result
            lsnSink.set(ShardStorage.remove(ctx, opts, dstS).lsn());
        }
        return new IntegerReply(result.length);
    }

    private CommandResult bitop() {
        if (data.length < 4) {
            return ErrorReply.FORMAT;
        }

        var opName = new String(data[1]);
        var isAnd = "and".equalsIgnoreCase(opName);
        var isOr = "or".equalsIgnoreCase(opName);
        var isXor = "xor".equalsIgnoreCase(opName);
        var isNot = "not".equalsIgnoreCase(opName);
        if (!isAnd && !isOr && !isXor && !isNot) {
            return ErrorReply.SYNTAX;
        }

        if (isNot && data.length != 4) {
            return new ErrorReply("BITOP NOT must be called with a single source key.");
        }

        // check all key lengths before any read or write, in all modes
        for (int i = 2; i < data.length; i++) {
            if (data[i].length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
        }

        // the parsed list holds the destination key first, then all the source keys
        var dstS = slotWithKeyHashListParsed.getFirst();

        if (!isCrossRequestWorker) {
            byte[][] srcValues;
            try {
                srcValues = new byte[data.length - 3][];
                for (int i = 3, j = 1; i < data.length; i++, j++) {
                    srcValues[j - 1] = get(slotWithKeyHashListParsed.get(j), true);
                }
            } catch (TypeMismatchException e) {
                return ErrorReply.WRONG_TYPE;
            }

            var dstLsn = new AtomicLong();
            var reply = storeBitopResult(shardContext(dstS.slot()), shardOpts(), dstS,
                    computeBitop(isAnd, isOr, isXor, isNot, srcValues), dstLsn);
            recordWrite(dstS.slot(), dstLsn.get());
            return reply;
        }

        final int srcKeyCount = data.length - 3;
        ArrayList<MGroup.IndexAndSlotWithKeyHash> list = new ArrayList<>();
        for (int i = 3, j = 1; i < data.length; i++, j++) {
            list.add(new MGroup.IndexAndSlotWithKeyHash(j, slotWithKeyHashListParsed.get(j)));
        }

        final ShardOpts opts = shardOpts();
        ArrayList<Promise<ArrayList<BitopRead>>> promises = new ArrayList<>();
        var groupBySlot = list.stream().collect(Collectors.groupingBy(one -> one.slotWithKeyHash().slot()));
        for (var entry : groupBySlot.entrySet()) {
            var slot = entry.getKey();
            var subList = entry.getValue();

            var oneSlot = localPersist.oneSlot(slot);
            var p = SlotHub.invoke(slot, servicesSnapshot(), ctx -> readBitopSourceValues(ctx, opts, subList));
            promises.add(p);
        }

        var asyncReply = new AsyncReply();

        Promises.all(promises).whenComplete((r, e) -> {
            if (e != null) {
                log.error("bitop error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("bitop", e));
                return;
            }

            try {
                // assemble the reads back into the original argument order
                var srcValues = new byte[srcKeyCount][];
                for (var p : promises) {
                    var reads = p.getResult();
                    if (reads == null) {
                        // one of the source keys holds a value of another type, redis answers WRONGTYPE
                        asyncReply.complete(ErrorReply.WRONG_TYPE);
                        return;
                    }
                    for (var read : reads) {
                        srcValues[read.index() - 1] = read.valueBytes();
                    }
                }

                // the destination key may only be touched on its owning slot worker thread,
                // see the pfmerge bug 84.1 note
                final var dstLsn = new AtomicLong();
                SlotHub.invoke(dstS.slot(), servicesSnapshot(),
                                ctx -> storeBitopResult(ctx, opts, dstS, computeBitop(isAnd, isOr, isXor, isNot, srcValues),
                                        dstLsn))
                        .whenComplete((r1, e1) -> {
                            if (e1 != null) {
                                asyncReply.completeExceptionally(Utils.wrapException("bitop", e1));
                                return;
                            }
                            // before asyncReply.complete: the completion publishes the attribution to the net worker
                            recordWrite(dstS.slot(), dstLsn.get());
                            asyncReply.complete(r1);
                        });
            } catch (Exception e1) {
                log.error("bitop error={}", e1.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("bitop", e1));
            }
        });

        return asyncReply;
    }

    private Reply bf() {
        // bf.***
        var bfCmdSuffix = cmd.substring(3);

        if ("add".equals(bfCmdSuffix)) {
            return bfAdd(false);
        }

        if ("card".equals(bfCmdSuffix)) {
            return bfCard();
        }

        if ("exists".equals(bfCmdSuffix)) {
            return bfExists(false);
        }

        if ("info".equals(bfCmdSuffix)) {
            return bfInfo();
        }

        if ("insert".equals(bfCmdSuffix)) {
            return bfInsert();
        }

        if ("loadchunk".equalsIgnoreCase(bfCmdSuffix)) {
            return bfLoadchunk();
        }

        if ("madd".equals(bfCmdSuffix)) {
            return bfAdd(true);
        }

        if ("mexists".equals(bfCmdSuffix)) {
            return bfExists(true);
        }

        if ("reserve".equalsIgnoreCase(bfCmdSuffix)) {
            return bfReserve();
        }

        if ("scandump".equalsIgnoreCase(bfCmdSuffix)) {
            return bfScandump();
        }

        return ErrorReply.SYNTAX;
    }

    private Reply bfAdd(boolean isMulti) {
        if (isMulti) {
            if (data.length < 3) {
                return ErrorReply.FORMAT;
            }
        } else {
            if (data.length != 3) {
                return ErrorReply.FORMAT;
            }
        }

        ArrayList<String> items = new ArrayList<>(data.length - 2);
        for (int i = 2; i < data.length; i++) {
            var itemBytes = data[i];
            var item = new String(itemBytes);
            items.add(item);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        RedisBF redisBF;
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            redisBF = new RedisBF(true);
        } else {
            if (!cv.isBloomFilter()) {
                return ErrorReply.WRONG_TYPE;
            }
            redisBF = RedisBF.decode(cv.getCompressedData());
        }

        ArrayList<Boolean> isPutList = new ArrayList<>(items.size());
        for (var item : items) {
            var isPutInner = redisBF.put(item);
            isPutList.add(isPutInner);
        }

        var isPut = isPutList.stream().anyMatch(x -> x);
        if (isPut) {
            var encoded = redisBF.encode();
            set(encoded, slotWithKeyHash, CompressedValue.SP_TYPE_BLOOM_BITMAP);
        }

        if (isMulti) {
            var replies = new Reply[isPutList.size()];
            for (int i = 0; i < isPutList.size(); i++) {
                replies[i] = isPutList.get(i) ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
            }
            return new MultiBulkReply(replies);
        } else {
            return isPut ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
        }
    }

    private Reply bfCard() {
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            return IntegerReply.REPLY_0;
        }
        if (!cv.isBloomFilter()) {
            return ErrorReply.WRONG_TYPE;
        }

        var redisBF = RedisBF.decode(cv.getCompressedData());
        return new IntegerReply(redisBF.itemInserted());
    }

    private Reply bfExists(boolean isMulti) {
        if (isMulti) {
            if (data.length < 3) {
                return ErrorReply.FORMAT;
            }
        } else {
            if (data.length != 3) {
                return ErrorReply.FORMAT;
            }
        }

        ArrayList<String> items = new ArrayList<>(data.length - 2);
        for (int i = 2; i < data.length; i++) {
            var itemBytes = data[i];
            var item = new String(itemBytes);
            items.add(item);
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            if (isMulti) {
                var replies = new Reply[items.size()];
                for (int i = 0; i < items.size(); i++) {
                    replies[i] = IntegerReply.REPLY_0;
                }
                return new MultiBulkReply(replies);
            } else {
                return IntegerReply.REPLY_0;
            }
        }
        if (!cv.isBloomFilter()) {
            return ErrorReply.WRONG_TYPE;
        }

        var redisBF = RedisBF.decode(cv.getCompressedData());

        ArrayList<Boolean> isExistsList = new ArrayList<>(items.size());
        for (var item : items) {
            var isExists = redisBF.mightContain(item);
            isExistsList.add(isExists);
        }

        if (isMulti) {
            var replies = new Reply[isExistsList.size()];
            for (int i = 0; i < isExistsList.size(); i++) {
                replies[i] = isExistsList.get(i) ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
            }
            return new MultiBulkReply(replies);
        } else {
            return isExistsList.getFirst() ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
        }
    }

    private Reply bfInfo() {
        if (data.length != 2 && data.length != 3) {
            return ErrorReply.FORMAT;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            return MultiBulkReply.EMPTY;
        }
        if (!cv.isBloomFilter()) {
            return ErrorReply.WRONG_TYPE;
        }

        var redisBF = RedisBF.decode(cv.getCompressedData());

        var field = data.length == 3 ? new String(data[2]).toLowerCase() : null;
        if (field == null) {
            return new MultiBulkReply(new Reply[]{
                    new BulkReply("Capacity"),
                    new IntegerReply(redisBF.capacity()),
                    new BulkReply("Size"),
                    new IntegerReply(redisBF.memoryAllocatedEstimate()),
                    new BulkReply("Number of filters"),
                    new IntegerReply(redisBF.listSize()),
                    new BulkReply("Number of items inserted"),
                    new IntegerReply(redisBF.itemInserted()),
                    new BulkReply("Expansion rate"),
                    new IntegerReply(redisBF.getExpansion())
            });
        } else {
            var replies = new Reply[1];
            switch (field) {
                case "capacity":
                    replies[0] = new IntegerReply(redisBF.capacity());
                    break;
                case "size":
                    replies[0] = new IntegerReply(redisBF.memoryAllocatedEstimate());
                    break;
                case "filters":
                    replies[0] = new IntegerReply(redisBF.listSize());
                    break;
                case "items":
                    replies[0] = new IntegerReply(redisBF.itemInserted());
                    break;
                case "expansion":
                    replies[0] = new IntegerReply(redisBF.getExpansion());
                    break;
                default:
                    return ErrorReply.SYNTAX;
            }
            return new MultiBulkReply(replies);
        }
    }

    private Reply bfInsert() {
        if (data.length < 4) {
            return ErrorReply.FORMAT;
        }

        var initCapacity = RedisBF.DEFAULT_CAPACITY;
        var initFpp = RedisBF.DEFAULT_FPP;
        var initExpansion = RedisBF.DEFAULT_EXPANSION;
        boolean noCreate = false;
        boolean nonScaling = false;

        boolean needCreateNew = false;

        ArrayList<String> items = new ArrayList<>();
        for (int i = 2; i < data.length; i++) {
            var arg = new String(data[i]);

            if ("ITEMS".equalsIgnoreCase(arg)) {
                if (data.length <= i + 1) {
                    return ErrorReply.SYNTAX;
                }

                for (int j = i + 1; j < data.length; j++) {
                    var itemBytes = data[j];
                    var item = new String(itemBytes);
                    items.add(item);
                }
                break;
            }

            if ("CAPACITY".equalsIgnoreCase(arg)) {
                if (data.length <= i + 1) {
                    return ErrorReply.SYNTAX;
                }
                try {
                    initCapacity = Integer.parseInt(new String(data[i + 1]));
                } catch (NumberFormatException e) {
                    return ErrorReply.INVALID_INTEGER;
                }
                if (initCapacity <= 0) {
                    return ErrorReply.CAPACITY_NOT_POSITIVE;
                }
                needCreateNew = true;
            }

            if ("ERROR".equalsIgnoreCase(arg)) {
                if (data.length <= i + 1) {
                    return ErrorReply.SYNTAX;
                }
                try {
                    initFpp = Double.parseDouble(new String(data[i + 1]));
                } catch (NumberFormatException e) {
                    return ErrorReply.INVALID_FLOAT;
                }
                if (initFpp <= 0 || initFpp >= 1) {
                    return new ErrorReply("error must be > 0 and < 1");
                }
                needCreateNew = true;
            }

            if ("EXPANSION".equalsIgnoreCase(arg)) {
                if (data.length <= i + 1) {
                    return ErrorReply.SYNTAX;
                }
                try {
                    initExpansion = Byte.parseByte(new String(data[i + 1]));
                } catch (NumberFormatException e) {
                    return ErrorReply.INVALID_INTEGER;
                }
                if (initExpansion > RedisBF.MAX_EXPANSION) {
                    return new ErrorReply("expansion too large");
                }
                if (initExpansion <= 0) {
                    return ErrorReply.INVALID_INTEGER;
                }
                needCreateNew = true;
            }

            if ("NOCREATE".equalsIgnoreCase(arg)) {
                noCreate = true;
            }

            if ("NONSCALING".equalsIgnoreCase(arg)) {
                nonScaling = true;
                needCreateNew = true;
            }
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        RedisBF redisBF;
        if (needCreateNew) {
            // metadata-only existence check: never load value or big-string body just to reject BF_ALREADY_EXISTS
            if (exists(slotWithKeyHash)) {
                return ErrorReply.BF_ALREADY_EXISTS;
            }
            if (noCreate) {
                return ErrorReply.BF_NOT_EXISTS;
            }
            redisBF = new RedisBF(initCapacity, initFpp, initExpansion, nonScaling);
        } else {
            var cv = getCv(slotWithKeyHash, false);
            if (cv != null) {
                if (cv.getRealDictSeqOrSpType() != CompressedValue.SP_TYPE_BLOOM_BITMAP) {
                    return ErrorReply.WRONG_TYPE;
                }
                loadBigStringBody(cv, slotWithKeyHash);
                redisBF = RedisBF.decode(cv.getCompressedData());
            } else {
                if (noCreate) {
                    return ErrorReply.BF_NOT_EXISTS;
                }
                redisBF = new RedisBF(initCapacity, initFpp, initExpansion, nonScaling);
            }
        }

        boolean isPut = false;
        var replies = new Reply[items.size()];
        for (int i = 0; i < items.size(); i++) {
            var item = items.get(i);
            var isPutInner = redisBF.put(item);
            replies[i] = isPutInner ? IntegerReply.REPLY_1 : IntegerReply.REPLY_0;
            isPut |= isPutInner;
        }

        if (isPut) {
            set(redisBF.encode(), slotWithKeyHash, CompressedValue.SP_TYPE_BLOOM_BITMAP);
        }

        return new MultiBulkReply(replies);
    }

    private Reply bfLoadchunk() {
        if (data.length != 4) {
            return ErrorReply.FORMAT;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();

        var iteratorBytes = data[2];
        int iterator = 0;
        try {
            iterator = Integer.parseInt(new String(iteratorBytes));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }
        // only support 0, dump all once
        if (iterator != 0) {
            return ErrorReply.INVALID_INTEGER;
        }

        var dumpBytes = data[3];
        if (dumpBytes.length <= 4) {
            return ErrorReply.BAD_DATA_FORMAT;
        }
        var buffer = ByteBuffer.wrap(dumpBytes);
        var encodedLength = buffer.getInt();
        // the length prefix is client controlled, never allocate before it is bounded
        if (encodedLength <= 0 || encodedLength > CompressedValue.VALUE_MAX_LENGTH) {
            return ErrorReply.BAD_DATA_FORMAT;
        }
        var frameContentSize = Zstd.getFrameContentSize(dumpBytes, 4, dumpBytes.length - 4);
        if (frameContentSize > 0 && frameContentSize != encodedLength) {
            return ErrorReply.BAD_DATA_FORMAT;
        }

        var encoded = new byte[encodedLength];
        Zstd.decompressByteArray(encoded, 0, encodedLength, dumpBytes, 4, dumpBytes.length - 4);
        RedisBF.decode(encoded);
        set(encoded, slotWithKeyHash, CompressedValue.SP_TYPE_BLOOM_BITMAP);
        return OKReply.INSTANCE;
    }

    private Reply bfScandump() {
        if (data.length != 3) {
            return ErrorReply.FORMAT;
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();

        var iteratorBytes = data[2];
        int iterator = 0;
        try {
            iterator = Integer.parseInt(new String(iteratorBytes));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }
        // only support 0, dump all once
        if (iterator != 0) {
            return ErrorReply.INVALID_INTEGER;
        }

        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            return MultiBulkReply.EMPTY;
        }
        if (!cv.isBloomFilter()) {
            return MultiBulkReply.EMPTY;
        }

        var encoded = cv.getCompressedData();
        var compressed = Zstd.compress(encoded);

        var dumpBytes = new byte[4 + compressed.length];
        ByteBuffer.wrap(dumpBytes).putInt(encoded.length).put(compressed);

        return new MultiBulkReply(new Reply[]{
                // 0 -> dump all
                new IntegerReply(0),
                new BulkReply(dumpBytes)
        });
    }

    private Reply bfReserve() {
        if (data.length < 4) {
            return ErrorReply.FORMAT;
        }

        var initExpansion = RedisBF.DEFAULT_EXPANSION;
        boolean nonScaling = false;

        double initFpp;
        try {
            initFpp = Double.parseDouble(new String(data[2]));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_FLOAT;
        }
        if (initFpp <= 0 || initFpp >= 1) {
            return new ErrorReply("error must be > 0 and < 1");
        }

        int initCapacity;
        try {
            initCapacity = Integer.parseInt(new String(data[3]));
        } catch (NumberFormatException e) {
            return ErrorReply.INVALID_INTEGER;
        }
        if (initCapacity <= 0) {
            return ErrorReply.CAPACITY_NOT_POSITIVE;
        }

        for (int i = 4; i < data.length; i++) {
            var arg = new String(data[i]);

            if ("EXPANSION".equalsIgnoreCase(arg)) {
                if (data.length <= i + 1) {
                    return ErrorReply.SYNTAX;
                }
                try {
                    initExpansion = Byte.parseByte(new String(data[i + 1]));
                } catch (NumberFormatException e) {
                    return ErrorReply.INVALID_INTEGER;
                }
                if (initExpansion > RedisBF.MAX_EXPANSION) {
                    return new ErrorReply("expansion too large");
                }
                if (initExpansion <= 0) {
                    return ErrorReply.INVALID_INTEGER;
                }
            }

            if ("NONSCALING".equalsIgnoreCase(arg)) {
                nonScaling = true;
            }
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var isExists = exists(slotWithKeyHash);

        if (isExists) {
            return ErrorReply.BF_ALREADY_EXISTS;
        }

        var redisBF = new RedisBF(initCapacity, initFpp, initExpansion, nonScaling);
        set(redisBF.encode(), slotWithKeyHash, CompressedValue.SP_TYPE_BLOOM_BITMAP);
        return OKReply.INSTANCE;
    }


    private CommandResult blpop(boolean isLeft) {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        ArrayList<String> keys = new ArrayList<>();
        for (int i = 1; i < data.length - 1; i++) {
            var keyBytes = data[i];
            if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            keys.add(Wal.keyString(keyBytes));
        }

        var timeoutBytes = data[data.length - 1];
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

        boolean isBlockIndefinitely = timeoutSeconds == 0.0;

        var firstKeyBytes = data[1];
        final var slots = List.copyOf(slotWithKeyHashListParsed);
        final var reqSocket = this.socket;
        var firstSlotWithKeyHash = slots.getFirst();

        var rl = LGroup.getRedisList(firstSlotWithKeyHash, this);
        if (rl == null || rl.isEmpty()) {
            // performance bad, get all other values
            if (keys.size() > 1) {
                var asyncReply = new AsyncReply();

                var one = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(asyncReply, reqSocket, isLeft,
                        System.currentTimeMillis(), null, 0, distinctSlots(slots));

                // each key is checked on the worker owning it, never blocking the current worker
                // In production, completions bounce back to this first key's worker reactor,
                // which also schedules the timeout and settles the reply.
                popOtherKeyAsync(1, keys, slots, isLeft).whenComplete((r, e) -> {
                    if (e != null) {
                        log.error("{} error={}", isLeft ? "blpop" : "brpop", e.getMessage());
                        if (e instanceof TypeMismatchException) {
                            asyncReply.complete(ErrorReply.WRONG_TYPE);
                        } else {
                            asyncReply.completeExceptionally(Utils.wrapException(isLeft ? "blpop" : "brpop", e));
                        }
                        return;
                    }

                    if (r != null) {
                        asyncReply.complete(r);
                        return;
                    }

                    // register the waiter on every key owning worker, so a push to any of them can wake it up
                    addBlockingWaiter(keys, slots, one);
                    // close the check then register window, a push may land between both steps
                    recheckBlockingList(keys, slots, one, isLeft);

                    if (!isBlockIndefinitely) {
                        long timeoutMillis = (long) (timeoutSeconds * 1000);
                        var reactor = Reactor.getCurrentReactor();
                        reactor.delay(timeoutMillis, () -> {
                            // one-shot delivery arbiter: a timeout that lost to a delivery must not touch the promise
                            if (one.tryMarkDelivered()) {
                                asyncReply.complete(NullArrayReply.INSTANCE);
                                removeBlockingWaiter(one);
                            }
                        });
                    }
                });

                return asyncReply;
            }

            // only one key
            var asyncReply = new AsyncReply();

            var firstKey = keys.getFirst();
            var one = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(asyncReply, reqSocket, isLeft,
                    System.currentTimeMillis(), null, 0, distinctSlots(slots));
            BlockingList.addOne(firstKey, one);

            if (!isBlockIndefinitely) {
                long timeoutMillis = (long) (timeoutSeconds * 1000);
                var reactor = Reactor.getCurrentReactor();
                reactor.delay(timeoutMillis, () -> {
                    // one-shot delivery arbiter: a timeout that lost to a delivery must not touch the promise
                    if (one.tryMarkDelivered()) {
                        asyncReply.complete(NullArrayReply.INSTANCE);
                        BlockingList.removeOne(firstKey, one);
                    }
                });
            }

            return asyncReply;
        }

        var valueBytes = isLeft ? rl.removeFirst() : rl.removeLast();
        LGroup.saveRedisList(rl, firstSlotWithKeyHash, this, dictMap);

        var replies = new Reply[2];
        replies[0] = new BulkReply(firstKeyBytes);
        replies[1] = new BulkReply(valueBytes);
        return new MultiBulkReply(replies);
    }

    /**
     * Pop one value from the first non-empty key, starting at {@code fromIndex}.
     * Every key is read and written on the worker owning it, chained without blocking the current worker,
     * so the first key with a value wins and the following keys are never touched.
     *
     * @param fromIndex index of the first key to check
     * @param keys      all blocking keys
     * @param slots     snapshot of parsed slots aligned with {@code keys}
     * @param isLeft    take the first element when true, the last one otherwise
     * @return promise of the reply, null when all the checked keys are empty
     */
    private Promise<Reply> popOtherKeyAsync(int fromIndex, ArrayList<String> keys, List<SlotWithKeyHash> slots, boolean isLeft) {
        if (fromIndex >= keys.size()) {
            return Promise.of(null);
        }

        var keyBytes = Wal.keyBytes(keys.get(fromIndex));
        var slotWithKeyHash = slots.get(fromIndex);
        final ShardOpts opts = shardOpts();
        final DictMap dictMapFinal = DictMap.getInstance();
        final var lsn = new AtomicLong();
        return SlotHub.invoke(slotWithKeyHash.slot(), servicesSnapshot(), ctx -> {
            var rl = LGroup.getRedisList(slotWithKeyHash, ctx, opts);
            if (rl == null || rl.isEmpty()) {
                return (Reply) null;
            }

            var valueBytes = isLeft ? rl.removeFirst() : rl.removeLast();
            lsn.set(LGroup.saveRedisList(rl, slotWithKeyHash, ctx, opts, dictMapFinal));
            var replies = new Reply[2];
            replies[0] = new BulkReply(keyBytes);
            replies[1] = new BulkReply(valueBytes);
            return (Reply) new MultiBulkReply(replies);
        }).then(reply -> recordPoppedWrite(reply, slotWithKeyHash, lsn)
                ? Promise.of(reply) : popOtherKeyAsync(fromIndex + 1, keys, slots, isLeft));
    }

    /**
     * The distinct keys of a blocking command, redis registers a blocked client once per distinct key.
     *
     * @param slots the parsed slots of the command
     * @return the slots without the duplicate keys, the order is kept
     */
    private static ArrayList<SlotWithKeyHash> distinctSlots(List<SlotWithKeyHash> slots) {
        var distinct = new ArrayList<SlotWithKeyHash>();
        var seen = new HashSet<String>();
        for (var slotWithKeyHash : slots) {
            if (seen.add(slotWithKeyHash.rawKey())) {
                distinct.add(slotWithKeyHash);
            }
        }
        return distinct;
    }

    /**
     * Register one blocking promise on the worker owning each key.
     *
     * @param keys  the blocking keys
     * @param slots snapshot of parsed slots aligned with {@code keys}
     * @param one   the promise wrapper
     */
    private void addBlockingWaiter(ArrayList<String> keys, List<SlotWithKeyHash> slots,
                                   BlockingList.PromiseWithLeftOrRightAndCreatedTime one) {
        // redis registers a blocked client once per distinct key, BLPOP k k must not register it twice
        var seen = new HashSet<String>();
        for (int i = 0; i < keys.size(); i++) {
            var key = keys.get(i);
            if (!seen.add(key)) {
                continue;
            }
            var slot = slots.get(i).slot();
            SlotHub.post(slot, ShardServices.unbound(), ctx -> BlockingList.addOne(key, one), "BlockingList.addOne");
        }
    }

    /**
     * Remove one blocking promise from the worker owning each key it was registered on.
     *
     * @param one the promise wrapper
     */
    private void removeBlockingWaiter(BlockingList.PromiseWithLeftOrRightAndCreatedTime one) {
        for (var slotWithKeyHash : one.registeredSlots()) {
            var key = slotWithKeyHash.rawKey();
            var slot = slotWithKeyHash.slot();
            SlotHub.post(slot, ShardServices.unbound(), ctx -> BlockingList.removeOne(key, one), "BlockingList.removeOne");
        }
    }

    /**
     * Complete the blocking reply when a push landed between the emptiness check and the waiter
     * registration, the list is re-read on its owning worker.
     *
     * @param keys   the blocking keys
     * @param slots  snapshot of parsed slots aligned with {@code keys}
     * @param one    the promise wrapper
     * @param isLeft take the first element when true, the last one otherwise
     */
    private void recheckBlockingList(ArrayList<String> keys, List<SlotWithKeyHash> slots,
                                     BlockingList.PromiseWithLeftOrRightAndCreatedTime one, boolean isLeft) {
        for (int i = 0; i < keys.size(); i++) {
            var keyBytes = Wal.keyBytes(keys.get(i));
            var slotWithKeyHash = slots.get(i);
            final ShardOpts opts = shardOpts();
            final DictMap dictMapFinal = DictMap.getInstance();
            SlotHub.post(slotWithKeyHash.slot(), servicesSnapshot(),
                    ctx -> completeIfListNotEmpty(slotWithKeyHash, keyBytes, ctx, opts, dictMapFinal, one, isLeft),
                    "BGroup.recheckBlockingList");
        }
    }

    /**
     * Complete a pending blocking reply with one value when the list is not empty,
     * used to close the window between the emptiness check and the waiter registration.
     *
     * @param slotWithKeyHash slot and key hash of the blocking key
     * @param keyBytes        the blocking key
     * @param baseCommand     the command owning the storage access
     * @param dictMap         dictionary map used when the list is saved back
     * @param one             the promise wrapper
     * @param isLeft          take the first element when true, the last one otherwise
     * @return true when the promise was completed
     */
    @VisibleForTesting
    static boolean completeIfListNotEmpty(BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                          BaseCommand baseCommand, DictMap dictMap,
                                          BlockingList.PromiseWithLeftOrRightAndCreatedTime one, boolean isLeft) {
        return completeIfListNotEmpty(slotWithKeyHash, keyBytes,
                baseCommand.shardContext(slotWithKeyHash.slot()), ShardOpts.of(baseCommand), dictMap, one, isLeft);
    }

    static boolean completeIfListNotEmpty(BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                          ShardContext ctx, ShardOpts opts, DictMap dictMap,
                                          BlockingList.PromiseWithLeftOrRightAndCreatedTime one, boolean isLeft) {
        if (one.asyncReply().isDone()) {
            return false;
        }

        var rl = LGroup.getRedisList(slotWithKeyHash, ctx, opts);
        if (rl == null || rl.isEmpty()) {
            return false;
        }

        // one-shot delivery arbiter: only the winner may pop, save and complete
        if (!one.tryMarkDelivered()) {
            return false;
        }
        if (one.asyncReply().isDone()) {
            return false;
        }

        BlockingList.removeOne(Wal.keyString(keyBytes), one);
        // a multi key block registers the waiter on every key, release all of them
        BlockingList.removeEverywhere(one);
        var valueBytes = isLeft ? rl.removeFirst() : rl.removeLast();

        var replies = new Reply[2];
        replies[0] = new BulkReply(keyBytes);
        replies[1] = new BulkReply(valueBytes);
        var reply = new MultiBulkReply(replies);
        var lsn = LGroup.saveRedisList(rl, slotWithKeyHash, ctx, opts, dictMap);
        completeWaiterReplyAfterAttribution(one.socket(), slotWithKeyHash, lsn, reply,
                () -> one.asyncReply().complete(reply));
        return true;
    }

    /**
     * Completes a blocked waiter's reply once the write it consumed was attributed to the waiter's
     * socket, on the waiter's own net worker. The waiter has no in-flight request, so its {@code WAIT}
     * attribution can only go through its socket.
     *
     * @param waiterSocket     the blocked client's socket, may be null
     * @param slotWithKeyHash  the key that was written
     * @param lsn              the binlog LSN of the write, {@code 0L} when nothing was written
     * @param reply            the reply, only used for logging
     * @param completeReply    completes the waiter's reply
     */
    private static void completeWaiterReplyAfterAttribution(ITcpSocket waiterSocket,
                                                             BaseCommand.SlotWithKeyHash slotWithKeyHash, long lsn,
                                                             Reply reply, Runnable completeReply) {
        SocketInspector.applyWriteAttributionOnNetWorker(waiterSocket, slotWithKeyHash.slot(), lsn, completeReply);
    }

    /**
     * Records the write a popped reply consumed on the request, before the reply is handed on.
     *
     * @param reply           the reply of the pop, null when nothing was popped
     * @param slotWithKeyHash the key that was written
     * @param lsn             the binlog LSN of the write
     * @return true when {@code reply} is not null
     */
    private boolean recordPoppedWrite(Reply reply, SlotWithKeyHash slotWithKeyHash, AtomicLong lsn) {
        if (reply == null) {
            return false;
        }
        // before the reply is handed on: its completion publishes the attribution to the net worker
        recordWrite(slotWithKeyHash.slot(), lsn.get());
        return true;
    }

    private CommandResult blmpop() {
        if (data.length < 5) {
            return ErrorReply.FORMAT;
        }

        double timeoutSeconds;
        try {
            timeoutSeconds = Double.parseDouble(new String(data[1]));
        } catch (NumberFormatException e) {
            return new ErrorReply("timeout is not a float or out of range");
        }
        if (timeoutSeconds < 0) {
            return new ErrorReply("timeout is negative");
        }
        if (!Double.isFinite(timeoutSeconds)) {
            return new ErrorReply("timeout is not a float or out of range");
        }

        int numKeys;
        try {
            numKeys = Integer.parseInt(new String(data[2]));
        } catch (NumberFormatException e) {
            return new ErrorReply("numkeys should be greater than 0");
        }
        if (numKeys <= 0) {
            return new ErrorReply("numkeys should be greater than 0");
        }
        if (data.length < 3 + numKeys + 1) {
            return ErrorReply.FORMAT;
        }

        boolean isLeft;
        var direction = new String(data[3 + numKeys]).toLowerCase();
        if ("left".equals(direction)) {
            isLeft = true;
        } else if ("right".equals(direction)) {
            isLeft = false;
        } else {
            return ErrorReply.SYNTAX;
        }

        int count = 1;
        if (data.length > 4 + numKeys) {
            if (data.length == 4 + numKeys + 2 && "count".equalsIgnoreCase(new String(data[4 + numKeys]))) {
                try {
                    count = Integer.parseInt(new String(data[5 + numKeys]));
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

        ArrayList<String> keys = new ArrayList<>();
        for (int i = 0; i < numKeys; i++) {
            if (data[3 + i].length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            keys.add(Wal.keyString(data[3 + i]));
        }

        // the first key is owned by the worker running this command, check it inline
        final var slots = List.copyOf(slotWithKeyHashListParsed);
        final var reqSocket = this.socket;
        var firstSlotWithKeyHash = slots.getFirst();
        var firstCv = getCv(firstSlotWithKeyHash);
        if (firstCv != null) {
            if (!firstCv.isList()) {
                return ErrorReply.WRONG_TYPE;
            }
            var firstRl = RedisList.decode(getValueBytesByCv(firstCv, firstSlotWithKeyHash));
            if (!firstRl.isEmpty()) {
                return popMpopReply(firstSlotWithKeyHash, data[3], firstRl, isLeft, count);
            }
        }

        // all lists empty or missing — block
        final boolean isBlockIndefinitely = timeoutSeconds == 0.0;
        final int popCount = count;

        var asyncReply = new AsyncReply();

        // the remaining keys are checked on the worker owning them, without blocking this one
        popOtherKeyMpopAsync(1, keys, slots, isLeft, popCount).whenComplete((r, e) -> {
            if (e != null) {
                if (e instanceof TypeMismatchException) {
                    asyncReply.complete(ErrorReply.WRONG_TYPE);
                } else {
                    asyncReply.completeExceptionally(Utils.wrapException("blmpop", e));
                }
                return;
            }

            if (r != null) {
                asyncReply.complete(r);
                return;
            }

            var one = new BlockingList.PromiseWithLeftOrRightAndCreatedTime(asyncReply, reqSocket, isLeft,
                    System.currentTimeMillis(), null, popCount, distinctSlots(slots));
            var waiter = one;
            // register the waiter on every key owning worker, so a push to any of them can wake it up
            addBlockingWaiter(keys, slots, waiter);
            // close the check then register window, a push may land between both steps
            recheckBlockingListMpop(keys, slots, waiter, isLeft, popCount);

            if (!isBlockIndefinitely) {
                long timeoutMillis = (long) (timeoutSeconds * 1000);
                var reactor = Reactor.getCurrentReactor();
                reactor.delay(timeoutMillis, () -> {
                    // one-shot delivery arbiter: a timeout that lost to a delivery must not touch the promise
                    if (one.tryMarkDelivered()) {
                        asyncReply.complete(NullArrayReply.INSTANCE);
                        removeBlockingWaiter(one);
                    }
                });
            }
        });

        if (asyncReply.isDone()) {
            try {
                // all the keys are owned by this worker, the reply is already known
                return asyncReply.getFuture().join();
            } catch (CompletionException ex) {
                var cause = ex.getCause() != null ? ex.getCause() : ex;
                return cause instanceof TypeMismatchException ? ErrorReply.WRONG_TYPE :
                        new ErrorReply(cause.getMessage());
            }
        }

        return asyncReply;
    }

    /**
     * Pop up to {@code count} values from the first non-empty key, starting at {@code fromIndex}.
     * Every key is read and written on the worker owning it, chained without blocking the current worker.
     *
     * @param fromIndex index of the first key to check
     * @param keys      all blocking keys
     * @param slots     snapshot of parsed slots aligned with {@code keys}
     * @param isLeft    take from the head when true, from the tail otherwise
     * @param count     maximum number of values to pop
     * @return promise of the reply, null when all the checked keys are empty
     */
    private Promise<Reply> popOtherKeyMpopAsync(int fromIndex, ArrayList<String> keys, List<SlotWithKeyHash> slots,
                                                boolean isLeft, int count) {
        if (fromIndex >= keys.size()) {
            return Promise.of(null);
        }

        var keyBytes = Wal.keyBytes(keys.get(fromIndex));
        var slotWithKeyHash = slots.get(fromIndex);
        final ShardOpts opts = shardOpts();
        final DictMap dictMapFinal = DictMap.getInstance();
        final var lsn = new AtomicLong();
        return SlotHub.invoke(slotWithKeyHash.slot(), servicesSnapshot(), ctx -> {
            var rl = LGroup.getRedisList(slotWithKeyHash, ctx, opts);
            if (rl == null || rl.isEmpty()) {
                return (Reply) null;
            }

            return popMpopReply(ctx, opts, dictMapFinal, slotWithKeyHash, keyBytes, rl, isLeft, count, lsn);
        }).then(reply -> recordPoppedWrite(reply, slotWithKeyHash, lsn)
                ? Promise.of(reply) : popOtherKeyMpopAsync(fromIndex + 1, keys, slots, isLeft, count));
    }

    /**
     * Pop up to {@code count} values from a list and build the BLMPOP reply.
     *
     * @param slotWithKeyHash slot and key hash of the popped key
     * @param keyBytes        the popped key
     * @param rl              the list to pop from
     * @param isLeft          take from the head when true, from the tail otherwise
     * @param count           maximum number of values to pop
     * @return the BLMPOP reply
     */
    private Reply popMpopReply(BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes, RedisList rl,
                               boolean isLeft, int count) {
        return popMpopReply(this, dictMap, slotWithKeyHash, keyBytes, rl, isLeft, count);
    }

    private static Reply buildMpopReply(byte[] keyBytes, RedisList rl, boolean isLeft, int count) {
        int min = Math.min(count, rl.size());
        var valueReplies = new Reply[min];
        for (int j = 0; j < min; j++) {
            valueReplies[j] = new BulkReply(isLeft ? rl.removeFirst() : rl.removeLast());
        }

        var arr = new Reply[]{new BulkReply(keyBytes), new MultiBulkReply(valueReplies)};
        return new MultiBulkReply(arr);
    }

    private static Reply popMpopReply(BaseCommand baseCommand, DictMap dictMap,
                                      BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes, RedisList rl,
                                      boolean isLeft, int count) {
        var lsnSink = new AtomicLong();
        var reply = popMpopReply(baseCommand.shardContext(slotWithKeyHash.slot()), ShardOpts.of(baseCommand), dictMap,
                slotWithKeyHash, keyBytes, rl, isLeft, count, lsnSink);
        baseCommand.recordWrite(slotWithKeyHash.slot(), lsnSink.get());
        return reply;
    }

    private static Reply popMpopReply(ShardContext ctx, ShardOpts opts, DictMap dictMap,
                                      BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes, RedisList rl,
                                      boolean isLeft, int count, AtomicLong lsnSink) {
        var reply = buildMpopReply(keyBytes, rl, isLeft, count);
        lsnSink.set(LGroup.saveRedisList(rl, slotWithKeyHash, ctx, opts, dictMap));
        return reply;
    }

    /**
     * Complete the BLMPOP reply when a push landed between the emptiness check and the waiter
     * registration, the list is re-read on its owning worker.
     *
     * @param keys  the blocking keys
     * @param one   the promise wrapper
     * @param isLeft take from the head when true, from the tail otherwise
     * @param count maximum number of values to pop
     */
    private void recheckBlockingListMpop(ArrayList<String> keys, List<SlotWithKeyHash> slots,
                                         BlockingList.PromiseWithLeftOrRightAndCreatedTime one,
                                         boolean isLeft, int count) {
        for (int i = 0; i < keys.size(); i++) {
            var keyBytes = Wal.keyBytes(keys.get(i));
            var slotWithKeyHash = slots.get(i);
            final ShardOpts opts = shardOpts();
            final DictMap dictMapFinal = DictMap.getInstance();
            SlotHub.post(slotWithKeyHash.slot(), servicesSnapshot(),
                    ctx -> completeMpopIfListNotEmpty(slotWithKeyHash, keyBytes, ctx, opts, dictMapFinal, one, isLeft, count),
                    "BGroup.recheckBlockingListMpop");
        }
    }

    /**
     * Complete a pending BLMPOP reply when the list is not empty, used to close the window between
     * the emptiness check and the waiter registration.
     *
     * @param slotWithKeyHash slot and key hash of the blocking key
     * @param keyBytes        the blocking key
     * @param baseCommand     the command owning the storage access
     * @param dictMap         dictionary map used when the list is saved back
     * @param one             the promise wrapper
     * @param isLeft          take from the head when true, from the tail otherwise
     * @param count           maximum number of values to pop
     * @return true when the promise was completed
     */
    @VisibleForTesting
    static boolean completeMpopIfListNotEmpty(BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                              BaseCommand baseCommand, DictMap dictMap,
                                              BlockingList.PromiseWithLeftOrRightAndCreatedTime one,
                                              boolean isLeft, int count) {
        return completeMpopIfListNotEmpty(slotWithKeyHash, keyBytes,
                baseCommand.shardContext(slotWithKeyHash.slot()), ShardOpts.of(baseCommand), dictMap, one, isLeft, count);
    }

    static boolean completeMpopIfListNotEmpty(BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                              ShardContext ctx, ShardOpts opts, DictMap dictMap,
                                              BlockingList.PromiseWithLeftOrRightAndCreatedTime one,
                                              boolean isLeft, int count) {
        if (one.asyncReply().isDone()) {
            return false;
        }

        var rl = LGroup.getRedisList(slotWithKeyHash, ctx, opts);
        if (rl == null || rl.isEmpty()) {
            return false;
        }

        // one-shot delivery arbiter: only the winner may pop, save and complete
        if (!one.tryMarkDelivered()) {
            return false;
        }

        if (one.asyncReply().isDone()) {
            return false;
        }

        BlockingList.removeOne(Wal.keyString(keyBytes), one);
        // a multi key block registers the waiter on every key, release all of them
        BlockingList.removeEverywhere(one);
        var reply = buildMpopReply(keyBytes, rl, isLeft, count);
        var lsn = LGroup.saveRedisList(rl, slotWithKeyHash, ctx, opts, dictMap);
        completeWaiterReplyAfterAttribution(one.socket(), slotWithKeyHash, lsn, reply,
                () -> one.asyncReply().complete(reply));
        return true;
    }

    /**
     * BZPOPMIN key [key ...] timeout / BZPOPMAX key [key ...] timeout.
     * Pops one member from the first non-empty sorted set, blocks until one is available or the
     * timeout expires. The timeout in seconds comes last, 0 means block indefinitely.
     *
     * @param isMin pop the lowest scored member when true, the highest one otherwise
     * @return the reply: nil on timeout, or a [key, member, score] array
     */
    private CommandResult bzpop(boolean isMin) {
        if (data.length < 3) {
            return ErrorReply.FORMAT;
        }

        ArrayList<String> keys = new ArrayList<>();
        for (int i = 1; i < data.length - 1; i++) {
            var keyBytes = data[i];
            if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            keys.add(Wal.keyString(keyBytes));
        }

        var timeoutBytes = data[data.length - 1];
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

        boolean isBlockIndefinitely = timeoutSeconds == 0.0;

        var firstKeyBytes = data[1];
        final var slots = List.copyOf(slotWithKeyHashListParsed);
        final var reqSocket = this.socket;
        var firstSlotWithKeyHash = slots.getFirst();

        // the first key is owned by the worker running this command, check it inline
        var firstCv = getCv(firstSlotWithKeyHash);
        if (firstCv != null) {
            if (!firstCv.isZSet()) {
                return ErrorReply.WRONG_TYPE;
            }
            var firstRz = RedisZSet.decode(getValueBytesByCv(firstCv, firstSlotWithKeyHash));
            if (!firstRz.isEmpty()) {
                return popZSetOneReply(this, dictMap, firstSlotWithKeyHash, firstKeyBytes, firstRz, isMin);
            }
        }

        if (keys.size() > 1) {
            // performance bad, get all other values
            var asyncReply = new AsyncReply();

            var one = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply, reqSocket, isMin,
                    System.currentTimeMillis(), 0, distinctSlots(slots));

            // each key is checked on the worker owning it, never blocking the current worker
            // In production, completions bounce back to this first key's worker reactor,
            // which also schedules the timeout and settles the reply.
            popOtherKeyZAsync(1, keys, slots, isMin).whenComplete((r, e) -> {
                if (e != null) {
                    log.error("{} error={}", isMin ? "bzpopmin" : "bzpopmax", e.getMessage());
                    if (e instanceof TypeMismatchException) {
                        // the key holds another type, answer the redis wrong type error
                        asyncReply.complete(ErrorReply.WRONG_TYPE);
                    } else {
                        asyncReply.completeExceptionally(Utils.wrapException(isMin ? "bzpopmin" : "bzpopmax", e));
                    }
                    return;
                }

                if (r != null) {
                    asyncReply.complete(r);
                    return;
                }

                // register the waiter on every key owning worker, so a member added to any of them can wake it up
                addZSetBlockingWaiter(keys, slots, one);
                // close the check then register window, a member may land between both steps
                recheckBlockingZSet(keys, slots, one);

                if (!isBlockIndefinitely) {
                    long timeoutMillis = (long) (timeoutSeconds * 1000);
                    var reactor = Reactor.getCurrentReactor();
                    reactor.delay(timeoutMillis, () -> {
                        // one-shot delivery arbiter: a timeout that lost to a delivery must not touch the promise
                        if (one.tryMarkDelivered()) {
                            asyncReply.complete(NullArrayReply.INSTANCE);
                            BlockingZSet.removeEverywhere(one);
                        }
                    });
                }
            });

            return asyncReply;
        }

        // only one key
        var asyncReply = new AsyncReply();

        var firstKey = keys.getFirst();
        var one = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply, reqSocket, isMin,
                System.currentTimeMillis(), 0, slots);
        BlockingZSet.addOne(firstKey, one);

        if (!isBlockIndefinitely) {
            long timeoutMillis = (long) (timeoutSeconds * 1000);
            var reactor = Reactor.getCurrentReactor();
            reactor.delay(timeoutMillis, () -> {
                // one-shot delivery arbiter: a timeout that lost to a delivery must not touch the promise
                if (one.tryMarkDelivered()) {
                    asyncReply.complete(NullArrayReply.INSTANCE);
                    BlockingZSet.removeEverywhere(one);
                }
            });
        }

        return asyncReply;
    }

    /**
     * BZMPOP timeout numkeys key [key ...] MIN|MAX [COUNT count].
     * Pops up to count members from the first non-empty sorted set, blocks until one is available
     * or the timeout expires. The timeout in seconds comes first, 0 means block indefinitely.
     *
     * @return the reply: nil on timeout, or a [key, [[member, score], ...]] array
     */
    private CommandResult bzmpop() {
        if (data.length < 5) {
            return ErrorReply.FORMAT;
        }

        double timeoutSeconds;
        try {
            timeoutSeconds = Double.parseDouble(new String(data[1]));
        } catch (NumberFormatException e) {
            return new ErrorReply("timeout is not a float or out of range");
        }
        if (timeoutSeconds < 0) {
            return new ErrorReply("timeout is negative");
        }
        if (!Double.isFinite(timeoutSeconds)) {
            return new ErrorReply("timeout is not a float or out of range");
        }

        int numKeys;
        try {
            numKeys = Integer.parseInt(new String(data[2]));
        } catch (NumberFormatException e) {
            return new ErrorReply("numkeys should be greater than 0");
        }
        if (numKeys <= 0) {
            return new ErrorReply("numkeys should be greater than 0");
        }
        if (data.length < 3 + numKeys + 1) {
            return ErrorReply.FORMAT;
        }

        boolean isMin;
        var direction = new String(data[3 + numKeys]).toLowerCase();
        if ("min".equals(direction)) {
            isMin = true;
        } else if ("max".equals(direction)) {
            isMin = false;
        } else {
            return ErrorReply.SYNTAX;
        }

        int count = 1;
        if (data.length > 4 + numKeys) {
            if (data.length == 4 + numKeys + 2 && "count".equalsIgnoreCase(new String(data[4 + numKeys]))) {
                try {
                    count = Integer.parseInt(new String(data[5 + numKeys]));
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

        ArrayList<String> keys = new ArrayList<>();
        for (int i = 0; i < numKeys; i++) {
            if (data[3 + i].length > CompressedValue.KEY_MAX_LENGTH) {
                return ErrorReply.KEY_TOO_LONG;
            }
            keys.add(Wal.keyString(data[3 + i]));
        }

        // the first key is owned by the worker running this command, check it inline
        final var slots = List.copyOf(slotWithKeyHashListParsed);
        final var reqSocket = this.socket;
        var firstSlotWithKeyHash = slots.getFirst();
        var firstCv = getCv(firstSlotWithKeyHash);
        if (firstCv != null) {
            if (!firstCv.isZSet()) {
                return ErrorReply.WRONG_TYPE;
            }
            var firstRz = RedisZSet.decode(getValueBytesByCv(firstCv, firstSlotWithKeyHash));
            if (!firstRz.isEmpty()) {
                return popZSetValuesReply(this, dictMap, firstSlotWithKeyHash, data[3], firstRz, isMin, count);
            }
        }

        // all sorted sets empty or missing — block
        final boolean isBlockIndefinitely = timeoutSeconds == 0.0;
        final int popCount = count;

        var asyncReply = new AsyncReply();

        // the remaining keys are checked on the worker owning them, without blocking this one
        popOtherKeyZMpopAsync(1, keys, slots, isMin, popCount).whenComplete((r, e) -> {
            if (e != null) {
                if (e instanceof TypeMismatchException) {
                    // the key holds another type, answer the redis wrong type error
                    asyncReply.complete(ErrorReply.WRONG_TYPE);
                } else {
                    asyncReply.completeExceptionally(Utils.wrapException("bzmpop", e));
                }
                return;
            }

            if (r != null) {
                asyncReply.complete(r);
                return;
            }

            var one = new BlockingZSet.PromiseWithMinOrMaxAndCreatedTime(asyncReply, reqSocket, isMin,
                    System.currentTimeMillis(), popCount, distinctSlots(slots));
            var waiter = one;
            // register the waiter on every key owning worker, so a member added to any of them can wake it up
            addZSetBlockingWaiter(keys, slots, waiter);
            // close the check then register window, a member may land between both steps
            recheckBlockingZSet(keys, slots, waiter);

            if (!isBlockIndefinitely) {
                long timeoutMillis = (long) (timeoutSeconds * 1000);
                var reactor = Reactor.getCurrentReactor();
                reactor.delay(timeoutMillis, () -> {
                    // one-shot delivery arbiter: a timeout that lost to a delivery must not touch the promise
                    if (one.tryMarkDelivered()) {
                        asyncReply.complete(NullArrayReply.INSTANCE);
                        BlockingZSet.removeEverywhere(one);
                    }
                });
            }
        });

        if (asyncReply.isDone()) {
            try {
                // all the keys are owned by this worker, the reply is already known
                return asyncReply.getFuture().join();
            } catch (CompletionException ex) {
                var cause = ex.getCause() != null ? ex.getCause() : ex;
                return cause instanceof TypeMismatchException ? ErrorReply.WRONG_TYPE :
                        new ErrorReply(cause.getMessage());
            }
        }

        return asyncReply;
    }

    /**
     * Pop one member from the first non-empty sorted set, starting at {@code fromIndex}.
     * Every key is read and written on the worker owning it, chained without blocking the current worker,
     * so the first key with a member wins and the following keys are never touched.
     *
     * @param fromIndex index of the first key to check
     * @param keys      all blocking keys
     * @param slots     snapshot of parsed slots aligned with {@code keys}
     * @param isMin     pop the lowest scored member when true, the highest one otherwise
     * @return promise of the reply, null when all the checked keys are empty
     */
    private Promise<Reply> popOtherKeyZAsync(int fromIndex, ArrayList<String> keys, List<SlotWithKeyHash> slots, boolean isMin) {
        if (fromIndex >= keys.size()) {
            return Promise.of(null);
        }

        var keyBytes = Wal.keyBytes(keys.get(fromIndex));
        var slotWithKeyHash = slots.get(fromIndex);
        final ShardOpts opts = shardOpts();
        final DictMap dictMapFinal = DictMap.getInstance();
        final var lsn = new AtomicLong();
        return SlotHub.invoke(slotWithKeyHash.slot(), servicesSnapshot(), ctx -> {
            var rz = ZGroup.getRedisZSet(slotWithKeyHash, ctx, opts);
            if (rz == null || rz.isEmpty()) {
                return (Reply) null;
            }

            return popZSetOneReply(ctx, opts, dictMapFinal, slotWithKeyHash, keyBytes, rz, isMin, lsn);
        }).then(reply -> recordPoppedWrite(reply, slotWithKeyHash, lsn)
                ? Promise.of(reply) : popOtherKeyZAsync(fromIndex + 1, keys, slots, isMin));
    }

    /**
     * Pop up to {@code count} members from the first non-empty sorted set, starting at {@code fromIndex}.
     * Every key is read and written on the worker owning it, chained without blocking the current worker.
     *
     * @param fromIndex index of the first key to check
     * @param keys      all blocking keys
     * @param slots     snapshot of parsed slots aligned with {@code keys}
     * @param isMin     pop from the low end when true, from the high end otherwise
     * @param count     maximum number of members to pop
     * @return promise of the reply, null when all the checked keys are empty
     */
    private Promise<Reply> popOtherKeyZMpopAsync(int fromIndex, ArrayList<String> keys, List<SlotWithKeyHash> slots,
                                                 boolean isMin, int count) {
        if (fromIndex >= keys.size()) {
            return Promise.of(null);
        }

        var keyBytes = Wal.keyBytes(keys.get(fromIndex));
        var slotWithKeyHash = slots.get(fromIndex);
        final ShardOpts opts = shardOpts();
        final DictMap dictMapFinal = DictMap.getInstance();
        final var lsn = new AtomicLong();
        return SlotHub.invoke(slotWithKeyHash.slot(), servicesSnapshot(), ctx -> {
            var rz = ZGroup.getRedisZSet(slotWithKeyHash, ctx, opts);
            if (rz == null || rz.isEmpty()) {
                return (Reply) null;
            }

            return popZSetValuesReply(ctx, opts, dictMapFinal, slotWithKeyHash, keyBytes, rz, isMin, count, lsn);
        }).then(reply -> recordPoppedWrite(reply, slotWithKeyHash, lsn)
                ? Promise.of(reply) : popOtherKeyZMpopAsync(fromIndex + 1, keys, slots, isMin, count));
    }

    /**
     * Pop one member from a sorted set and build the BZPOPMIN/BZPOPMAX reply: [key, member, score].
     *
     * @param baseCommand     the base command owning the storage access
     * @param dictMap         dictionary map used when the sorted set is saved back
     * @param slotWithKeyHash slot and key hash of the popped key
     * @param keyBytes        the popped key
     * @param rz              the sorted set to pop from
     * @param isMin           pop the lowest scored member when true, the highest one otherwise
     * @return the BZPOPMIN/BZPOPMAX reply
     */
    private static Reply buildZSetOneReply(byte[] keyBytes, RedisZSet rz, boolean isMin) {
        var sv = isMin ? rz.pollFirst() : rz.pollLast();

        var replies = new Reply[3];
        replies[0] = new BulkReply(keyBytes);
        replies[1] = new BulkReply(sv.member());
        replies[2] = new BulkReply(sv.score());
        return new MultiBulkReply(replies);
    }

    private static Reply popZSetOneReply(BaseCommand baseCommand, DictMap dictMap,
                                         BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                         RedisZSet rz, boolean isMin) {
        var lsnSink = new AtomicLong();
        var reply = popZSetOneReply(baseCommand.shardContext(slotWithKeyHash.slot()), ShardOpts.of(baseCommand),
                dictMap, slotWithKeyHash, keyBytes, rz, isMin, lsnSink);
        baseCommand.recordWrite(slotWithKeyHash.slot(), lsnSink.get());
        return reply;
    }

    private static Reply popZSetOneReply(ShardContext ctx, ShardOpts opts, DictMap dictMap,
                                         BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                         RedisZSet rz, boolean isMin, AtomicLong lsnSink) {
        var reply = buildZSetOneReply(keyBytes, rz, isMin);
        lsnSink.set(ZGroup.saveRedisZSet(rz, slotWithKeyHash, ctx, opts, dictMap));
        return reply;
    }

    /**
     * Pop up to {@code count} members from a sorted set and build the BZMPOP reply:
     * [key, [[member, score], ...]].
     *
     * @param baseCommand     the base command owning the storage access
     * @param dictMap         dictionary map used when the sorted set is saved back
     * @param slotWithKeyHash slot and key hash of the popped key
     * @param keyBytes        the popped key
     * @param rz              the sorted set to pop from
     * @param isMin           pop from the low end when true, from the high end otherwise
     * @param count           maximum number of members to pop
     * @return the BZMPOP reply
     */
    private static Reply buildZSetValuesReply(byte[] keyBytes, RedisZSet rz, boolean isMin, int count) {
        int min = Math.min(count, rz.size());
        var valueReplies = new Reply[min];
        for (int j = 0; j < min; j++) {
            var sv = isMin ? rz.pollFirst() : rz.pollLast();
            // redis replies with one array per member/score pair, even for a single member
            valueReplies[j] = new MultiBulkReply(new Reply[]{new BulkReply(sv.member()), new BulkReply(sv.score())});
        }

        var arr = new Reply[]{new BulkReply(keyBytes), new MultiBulkReply(valueReplies)};
        return new MultiBulkReply(arr);
    }

    private static Reply popZSetValuesReply(BaseCommand baseCommand, DictMap dictMap,
                                            BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                            RedisZSet rz, boolean isMin, int count) {
        var lsnSink = new AtomicLong();
        var reply = popZSetValuesReply(baseCommand.shardContext(slotWithKeyHash.slot()), ShardOpts.of(baseCommand),
                dictMap, slotWithKeyHash, keyBytes, rz, isMin, count, lsnSink);
        baseCommand.recordWrite(slotWithKeyHash.slot(), lsnSink.get());
        return reply;
    }

    private static Reply popZSetValuesReply(ShardContext ctx, ShardOpts opts, DictMap dictMap,
                                            BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                            RedisZSet rz, boolean isMin, int count, AtomicLong lsnSink) {
        var reply = buildZSetValuesReply(keyBytes, rz, isMin, count);
        lsnSink.set(ZGroup.saveRedisZSet(rz, slotWithKeyHash, ctx, opts, dictMap));
        return reply;
    }

    /**
     * Register one blocking sorted set promise on the worker owning each key.
     *
     * @param keys the blocking keys
     * @param one  the promise wrapper
     */
    private void addZSetBlockingWaiter(ArrayList<String> keys, List<SlotWithKeyHash> slots,
                                       BlockingZSet.PromiseWithMinOrMaxAndCreatedTime one) {
        // redis registers a blocked client once per distinct key
        var seen = new HashSet<String>();
        for (int i = 0; i < keys.size(); i++) {
            var key = keys.get(i);
            if (!seen.add(key)) {
                continue;
            }
            var slot = slots.get(i).slot();
            SlotHub.post(slot, ShardServices.unbound(), ctx -> BlockingZSet.addOne(key, one), "BlockingZSet.addOne");
        }
    }

    /**
     * Complete the blocking reply when a member landed between the emptiness check and the waiter
     * registration, the sorted set is re-read on its owning worker.
     *
     * @param keys  the blocking keys
     * @param slots snapshot of parsed slots aligned with {@code keys}
     * @param one   the promise wrapper
     */
    private void recheckBlockingZSet(ArrayList<String> keys, List<SlotWithKeyHash> slots,
                                     BlockingZSet.PromiseWithMinOrMaxAndCreatedTime one) {
        for (int i = 0; i < keys.size(); i++) {
            var keyBytes = Wal.keyBytes(keys.get(i));
            var slotWithKeyHash = slots.get(i);
            final ShardOpts opts = shardOpts();
            final DictMap dictMapFinal = DictMap.getInstance();
            SlotHub.post(slotWithKeyHash.slot(), servicesSnapshot(),
                    ctx -> completeIfZSetNotEmpty(slotWithKeyHash, keyBytes, ctx, opts, dictMapFinal, one),
                    "BGroup.recheckBlockingZSet");
        }
    }

    /**
     * Complete a pending blocking sorted set reply when the sorted set is not empty,
     * used to close the window between the emptiness check and the waiter registration and to wake
     * waiters after a save.
     *
     * @param slotWithKeyHash slot and key hash of the blocking key
     * @param keyBytes        the blocking key
     * @param baseCommand     the command owning the storage access
     * @param dictMap         dictionary map used when the sorted set is saved back
     * @param one             the promise wrapper
     * @return true when the promise was completed
     */
    @VisibleForTesting
    static boolean completeIfZSetNotEmpty(BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                           BaseCommand baseCommand, DictMap dictMap,
                                           BlockingZSet.PromiseWithMinOrMaxAndCreatedTime one) {
        return completeIfZSetNotEmpty(slotWithKeyHash, keyBytes, baseCommand.shardContext(slotWithKeyHash.slot()),
                ShardOpts.of(baseCommand), dictMap, one);
    }

    /**
     * Twin of {@link #completeIfZSetNotEmpty(BaseCommand.SlotWithKeyHash, byte[], BaseCommand, DictMap, BlockingZSet.PromiseWithMinOrMaxAndCreatedTime)}.
     *
     * @param slotWithKeyHash slot and key hash of the blocking key
     * @param keyBytes        the blocking key
     * @param ctx             the target worker's context
     * @param opts            the origin's options
     * @param dictMap         dictionary map used when the sorted set is saved back
     * @param one             the promise wrapper
     * @return true when the promise was completed
     */
    static boolean completeIfZSetNotEmpty(BaseCommand.SlotWithKeyHash slotWithKeyHash, byte[] keyBytes,
                                           ShardContext ctx, ShardOpts opts, DictMap dictMap,
                                           BlockingZSet.PromiseWithMinOrMaxAndCreatedTime one) {
        if (one.asyncReply().isDone()) {
            return false;
        }

        RedisZSet rz;
        try {
            rz = ZGroup.getRedisZSet(slotWithKeyHash, ctx, opts);
        } catch (TypeMismatchException e) {
            // the key changed to another type while waiting, fail the blocked client instead of hanging
            if (!one.tryMarkDelivered()) {
                return false;
            }
            BlockingZSet.removeOne(Wal.keyString(keyBytes), one);
            // a multi key block registers the waiter on every key, release all of them
            BlockingZSet.removeEverywhere(one);
            return one.asyncReply().complete(ErrorReply.WRONG_TYPE);
        }
        if (rz == null || rz.isEmpty()) {
            return false;
        }

        // one-shot delivery arbiter: only the winner may pop, save and complete
        if (!one.tryMarkDelivered()) {
            // a waiter that lost the race consumes no member, drop it as stale
            BlockingZSet.removeOne(Wal.keyString(keyBytes), one);
            return false;
        }
        if (one.asyncReply().isDone()) {
            return false;
        }

        BlockingZSet.removeOne(Wal.keyString(keyBytes), one);
        // a multi key block registers the waiter on every key, release all of them
        BlockingZSet.removeEverywhere(one);
        Reply reply = one.mpopCount() > 0
                ? buildZSetValuesReply(keyBytes, rz, one.isMin(), one.mpopCount())
                : buildZSetOneReply(keyBytes, rz, one.isMin());
        var lsn = ZGroup.saveRedisZSet(rz, slotWithKeyHash, ctx, opts, dictMap);
        completeWaiterReplyAfterAttribution(one.socket(), slotWithKeyHash, lsn, reply,
                () -> one.asyncReply().complete(reply));
        return true;
    }
}
