package io.velo.command;

import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.reactor.Reactor;
import io.netty.buffer.Unpooled;
import io.velo.BaseCommand;
import io.velo.CompressedValue;
import io.velo.ConfForGlobal;
import io.velo.ConfForSlot;
import io.velo.Debug;
import io.velo.HostAndPort;
import io.velo.SocketInspector;
import io.velo.SlotHub;
import io.velo.ShardContext;
import io.velo.ShardOpts;
import io.velo.ShardStorage;
import io.velo.decode.Request;
import io.velo.Utils;
import io.velo.persist.OneSlot;
import io.velo.persist.ReadonlyException;
import io.velo.persist.Wal;
import io.velo.repl.v2.DownstreamSession;
import io.velo.repl.v2.RoleController;
import io.velo.repl.v2.UpstreamSession;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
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
import org.jetbrains.annotations.VisibleForTesting;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Handles Redis commands starting with letter 'R'.
 * This includes commands like RANDOMKEY, READONLY, RENAME, RPOP, RPUSH, RSET.
 */
public class RGroup extends BaseCommand {
    static {
        CommandRegistry.register(new CommandEntry(
                "randomkey", 1,
                Set.of("readonly"),
                0, 0, 0,
                Set.of("@keyspace", "@read", "@slow"),
                "generic",
                "Return a random key from the keyspace.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "readonly", 1,
                Set.of("fast", "loading", "stale"),
                0, 0, 0,
                Set.of("@fast", "@connection"),
                "cluster",
                "Enables read queries for a connection to a cluster replica node.",
                "3.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "readwrite", 1,
                Set.of("fast", "loading", "stale"),
                0, 0, 0,
                Set.of("@fast", "@connection"),
                "cluster",
                "Enables read and write queries for a connection to a cluster replica node.",
                "3.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "rename", 3,
                Set.of("write"),
                1, 2, 1,
                Set.of("@keyspace", "@write", "@slow"),
                "generic",
                "Rename a key.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "renamenx", 3,
                Set.of("write", "fast"),
                1, 2, 1,
                Set.of("@keyspace", "@write", "@fast"),
                "generic",
                "Rename a key, only if the new key does not exist.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "replicaof", 3,
                Set.of("admin", "noscript", "stale"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@slow"),
                "server",
                "Configure a server as replica of another, or promote it to a master.",
                "5.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "restore", -4,
                Set.of("write", "denyoom"),
                1, 1, 1,
                Set.of("@keyspace", "@write", "@slow", "@dangerous"),
                "generic",
                "Create a key using the serialized value, previously obtained using DUMP.",
                "2.6.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "role", 1,
                Set.of("noscript", "loading", "stale", "fast"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@fast"),
                "server",
                "Return the role of the instance.",
                "2.8.12", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "rpop", -2,
                Set.of("write", "fast"),
                1, 1, 1,
                Set.of("@write", "@list", "@fast"),
                "list",
                "Remove and return the last elements of a list.",
                "1.0.0", "O(N)"));
        CommandRegistry.register(new CommandEntry(
                "rpoplpush", 3,
                Set.of("write", "denyoom"),
                1, 2, 1,
                Set.of("@write", "@list", "@slow"),
                "list",
                "Remove the last element in a list, prepend it to another list and return it.",
                "1.2.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "rpush", -3,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@list", "@fast"),
                "list",
                "Append one or more elements to a list.",
                "1.0.0", "O(1) for each element added"));
        CommandRegistry.register(new CommandEntry(
                "rpushx", -3,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@list", "@fast"),
                "list",
                "Append an element to a list, only if the list exists.",
                "2.2.0", "O(1) for each element added"));
    }

    /**
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public RGroup(String cmd, byte[][] data, ITcpSocket socket) {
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

        if ("rename".equals(cmd) || "renamenx".equals(cmd) || "rpoplpush".equals(cmd)) {
            if (data.length != 3) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            slotWithKeyHashList.add(slot(data[2], slotNumber));
            return slotWithKeyHashList;
        }

        if ("restore".equals(cmd)) {
            if (data.length < 4) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            return slotWithKeyHashList;
        }

        if ("rpop".equals(cmd)) {
            if (data.length != 2 && data.length != 3) {
                return slotWithKeyHashList;
            }
            slotWithKeyHashList.add(slot(data[1], slotNumber));
            return slotWithKeyHashList;
        }

        if ("rpush".equals(cmd) || "rpushx".equals(cmd)) {
            if (data.length < 3) {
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
        if ("randomkey".equals(cmd)) {
            return randomkey();
        }

        if ("readonly".equals(cmd)) {
            if (!ConfForGlobal.clusterEnabled) {
                // redis answers an error when the cluster support is disabled
                return CLUSTER_SUPPORT_DISABLED;
            }
            SocketInspector.setConnectionReadonly(socket, true);
            return OKReply.INSTANCE;
        }

        if ("readwrite".equals(cmd)) {
            if (!ConfForGlobal.clusterEnabled) {
                // redis answers an error when the cluster support is disabled
                return CLUSTER_SUPPORT_DISABLED;
            }
            SocketInspector.setConnectionReadonly(socket, false);
            return OKReply.INSTANCE;
        }

        if ("rename".equals(cmd)) {
            return rename(false);
        }

        if ("renamenx".equals(cmd)) {
            return rename(true);
        }

        if ("replicaof".equals(cmd)) {
            var sGroup = new SGroup(cmd, data, socket);
            sGroup.from(this);
            return sGroup.slaveof();
        }

        if ("restore".equals(cmd)) {
            return restore();
        }

        if ("role".equals(cmd)) {
            return role();
        }

        if ("rpop".equals(cmd)) {
            var lGroup = new LGroup(cmd, data, socket);
            lGroup.from(this);
            return lGroup.lpop(false);
        }

        if ("rpoplpush".equals(cmd)) {
            return rpoplpush();
        }

        if ("rpush".equals(cmd)) {
            var lGroup = new LGroup(cmd, data, socket);
            lGroup.from(this);
            return lGroup.lpush(false, false);
        }

        if ("rpushx".equals(cmd)) {
            var lGroup = new LGroup(cmd, data, socket);
            lGroup.from(this);
            return lGroup.lpush(false, true);
        }

        // the command is not registered, redis answers an unknown command error
        return ErrorReply.UNKNOWN_COMMAND(cmd);
    }

    private CommandResult randomkey() {
        if (data.length != 1) {
            return ErrorReply.FORMAT;
        }

        // the slots of the current worker are owned by this thread, they can be read here
        var currentSlots = localPersist.currentThreadSlots();
        for (var oneSlot : currentSlots) {
            var key = randomKeyInOneSlot(oneSlot);
            if (key != null) {
                return new BulkReply(key);
            }
        }

        // all the slots belong to this worker, the keyspace is empty
        if (currentSlots.size() == localPersist.initializedOneSlots().size()) {
            return NilReply.INSTANCE;
        }

        // no key in the slots of this worker, ask the other slot workers
        var asyncReply = new AsyncReply();
        SlotHub.invokeAll(localPersist.initializedSlotNumbers(), servicesSnapshot(),
                        ctx -> randomKeyInOneSlot(ctx.slot()))
                .whenComplete((keyList, e) -> {
                    if (e != null) {
                        log.error("async all error={}", e.getMessage());
                        asyncReply.completeExceptionally(Utils.wrapException("do sth in slots", e));
                        return;
                    }
                    for (var oneKey : keyList) {
                        if (oneKey != null) {
                            asyncReply.complete(new BulkReply(oneKey));
                            return;
                        }
                    }
                    asyncReply.complete(NilReply.INSTANCE);
                });
        return asyncReply;
    }

    /**
     * Searches a random live key of one slot, must run on the slot worker thread.
     *
     * @param oneSlot the slot to search
     * @return a live key of the slot, or null when the slot has no live key
     */
    private static String randomKeyInOneSlot(OneSlot oneSlot) {
        var random = new Random();
        final int maxTryTimes = 10;
        for (int i = 0; i < maxTryTimes; i++) {
            var bucketIndex = random.nextInt(ConfForSlot.global.confBucket.bucketsPerSlot);

            var walGroupIndex = Wal.calcWalGroupIndex(bucketIndex);
            var keyInLRU = oneSlot.randomKeyInLRU(walGroupIndex);
            if (keyInLRU != null) {
                return keyInLRU;
            }

            var keyInBucket = randomKeyInBucket(oneSlot, bucketIndex, random);
            if (keyInBucket != null) {
                return keyInBucket;
            }
        }
        return null;
    }

    /**
     * Picks a random live key of one bucket, the random index inside the bucket is honoured and the
     * expired keys are not returned.
     *
     * @param oneSlot     the slot that owns the bucket
     * @param bucketIndex the bucket index
     * @param random      the random source
     * @return a live key of the bucket, or null when the bucket has no live key
     */
    @VisibleForTesting
    static String randomKeyInBucket(OneSlot oneSlot, int bucketIndex, Random random) {
        var keyCount = oneSlot.getKeyLoader().getKeyCountInBucketIndex(bucketIndex);
        if (keyCount <= 0) {
            return null;
        }

        var skipN = random.nextInt(keyCount);
        final int[] countArray = {0};
        final String[] targetKeyArray = new String[1];

        var keyBuckets = oneSlot.getKeyLoader().readKeyBuckets(bucketIndex);
        for (var keyBucket : keyBuckets) {
            if (keyBucket == null) {
                continue;
            }

            keyBucket.iterate((keyHash, expireAt, seq, key, valueBytes) -> {
                if (targetKeyArray[0] != null) {
                    // the key is found already, the iteration cannot be stopped
                    return;
                }
                if (expireAt != CompressedValue.NO_EXPIRE && expireAt <= System.currentTimeMillis()) {
                    // an expired key is not a key of the database anymore
                    return;
                }
                if (countArray[0] == skipN) {
                    targetKeyArray[0] = key;
                    return;
                }
                countArray[0]++;
            });

            if (targetKeyArray[0] != null) {
                break;
            }
        }

        return targetKeyArray[0];
    }

    private CommandResult rename(boolean isNx) {
        if (data.length != 3) {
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

        var srcSlotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var srcCv = getCv(srcSlotWithKeyHash);
        if (srcCv == null) {
            return ErrorReply.NO_SUCH_KEY;
        }

        var dstS = slotWithKeyHashListParsed.getLast();
        if (!isCrossRequestWorker) {
            if (isNx) {
                var isExist = exists(dstS);
                if (isExist) {
                    return IntegerReply.REPLY_0;
                }
            }

            removeDelay(srcSlotWithKeyHash);
            setCv(srcCv, dstS);
            return isNx ? IntegerReply.REPLY_1 : OKReply.INSTANCE;
        }

        var dstSlot = dstS.slot();
        var dstOneSlot = localPersist.oneSlot(dstSlot);

        // handle() runs on the src slot worker (src is the first key), so the dst write must be
        // dispatched to the dst slot eventloop. The src removeDelay in the whenComplete below
        // relies on the Promise.ofFuture bounce: on the reactor path the dst promise completion
        // comes back to this (src) worker, so it also runs on the src slot worker thread.
        var asyncReply = new AsyncReply();

        final ShardOpts opts = shardOpts();
        final var dstLsn = new AtomicLong();
        SlotHub.invoke(dstS.slot(), servicesSnapshot(), ctx -> {
            try {
                if (isNx) {
                    var isExist = ShardStorage.exists(ctx, opts, dstS);
                    if (isExist) {
                        asyncReply.complete(IntegerReply.REPLY_0);
                        return false;
                    }
                }

                dstLsn.set(ShardStorage.setCv(ctx, opts, srcCv, dstS));
                return true;
            } catch (ReadonlyException e) {
                // the destination slot rejected the write, the client must get an answer
                asyncReply.complete(ErrorReply.READONLY);
                return false;
            } catch (Exception e) {
                log.error("Rename to destination slot={} failed", dstSlot, e);
                // the promise must always complete or the client connection hangs;
                // transferAsyncReply builds the error reply from getMessage(), so the
                // exception must carry a readable message
                asyncReply.completeExceptionally(Utils.wrapException("rename", e));
                return false;
            }
        }).whenComplete((r, e) -> {
            if (e != null) {
                log.error("Rename to destination slot={} failed", dstSlot, e);
                if (!asyncReply.isDone()) {
                    asyncReply.completeExceptionally(Utils.wrapException("rename", e));
                }
                return;
            }
            // only remove the source key when the destination write succeeded,
            // and settle the reply only after source removal completes
            if (Boolean.TRUE.equals(r)) {
                try {
                    // before asyncReply.complete: the completion publishes the attributions to the net worker
                    recordWrite(dstS.slot(), dstLsn.get());
                    removeDelay(srcSlotWithKeyHash);
                    asyncReply.complete(isNx ? IntegerReply.REPLY_1 : OKReply.INSTANCE);
                } catch (ReadonlyException re) {
                    asyncReply.complete(ErrorReply.READONLY);
                } catch (Exception ex) {
                    log.error("Rename remove source key failed", ex);
                    asyncReply.completeExceptionally(Utils.wrapException("rename", ex));
                }
            }
        });

        return asyncReply;
    }

    /** The redis error reply for the readonly and readwrite commands when the cluster support is disabled. */
    private final static ErrorReply CLUSTER_SUPPORT_DISABLED = new ErrorReply("This instance has cluster support disabled");

    private final static String REPLACE = "replace";
    private final static String ABSTTL = "absttl";
    private final static String IDLETIME = "idletime";
    private final static String FREQ = "freq";

    private Reply restore() {
        if (data.length < 4) {
            return ErrorReply.FORMAT;
        }

        // refer kvrocks: cmd_server.cc redis::CommandRestore
        var keyBytes = data[1];
        if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
            return ErrorReply.KEY_TOO_LONG;
        }
        var ttlBytes = data[2];
        var serializedValue = data[3];

        var key = Wal.keyString(keyBytes);
        var ttl = new String(ttlBytes);

        // for debug
        var debug = Debug.getInstance();
        if (debug.logRestore) {
            log.info("key={}", key);
            log.info("ttl={}", ttl);
        }

        boolean replace = false;
        boolean absttl = false;
        int idleTime = 0;
        int freq = 0;
        boolean hasIdleTime = false;
        boolean hasFreq = false;
        if (data.length > 4) {
            for (int i = 4; i < data.length; i++) {
                var arg = new String(data[i]);
                if (REPLACE.equalsIgnoreCase(arg)) {
                    replace = true;
                } else if (ABSTTL.equalsIgnoreCase(arg)) {
                    absttl = true;
                } else if (IDLETIME.equalsIgnoreCase(arg)) {
                    if (data.length <= i + 1) {
                        return ErrorReply.SYNTAX;
                    }
                    if (hasFreq) {
                        // redis does not accept idletime and freq together
                        return ErrorReply.SYNTAX;
                    }
                    try {
                        idleTime = Integer.parseInt(new String(data[i + 1]));
                    } catch (NumberFormatException e) {
                        return ErrorReply.INVALID_INTEGER;
                    }
                    if (idleTime < 0) {
                        return new ErrorReply("idletime can't be negative");
                    }
                    hasIdleTime = true;
                    i++; // consume the idletime argument
                } else if (FREQ.equalsIgnoreCase(arg)) {
                    if (data.length <= i + 1) {
                        return ErrorReply.SYNTAX;
                    }
                    if (hasIdleTime) {
                        // redis does not accept idletime and freq together
                        return ErrorReply.SYNTAX;
                    }
                    try {
                        freq = Integer.parseInt(new String(data[i + 1]));
                    } catch (NumberFormatException e) {
                        return ErrorReply.INVALID_INTEGER;
                    }
                    if (freq < 0 || freq > 255) {
                        return new ErrorReply("freq must be in range 0..255");
                    }
                    hasFreq = true;
                    i++; // consume the freq argument
                } else {
                    // redis answers a syntax error for an unknown option
                    return ErrorReply.SYNTAX;
                }
            }
        }

        var slotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        // check if key exists, redis checks the busy key before the ttl
//        replace = true;
        if (!replace) {
            // only the existence of the key matters here, do not read the value
            if (exists(slotWithKeyHash)) {
                return ErrorReply.BUSYKEY;
            }
            // in the split hash mode the hash is stored under the derived keys key, the main key does not exist
            if (exists(slot(RedisHashKeys.keysKey(key)))) {
                return ErrorReply.BUSYKEY;
            }
        }

        long expireAt;
        if (ttlBytes.length == 0 || ttl.equals("0")) {
            // -1 means no expire, different from redis, important!!!
            expireAt = CompressedValue.NO_EXPIRE;
        } else {
            long ttlValue;
            try {
                ttlValue = Long.parseLong(ttl);
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }
            if (ttlValue < 0) {
                return new ErrorReply("Invalid TTL value, must be >= 0");
            }
            if (absttl) {
                expireAt = ttlValue;
            } else {
                expireAt = System.currentTimeMillis() + ttlValue;
            }
        }

        var nettyBuf = Unpooled.wrappedBuffer(serializedValue);
        var rdbImporter = new VeloRDBImporter();
        try {
            final long finalExpireAt = expireAt;
            final RGroup _rGroup = this;

            rdbImporter.restore(nettyBuf, new RDBCallback() {
                @Override
                public void onString(byte[] valueBytes) {
                    set(valueBytes, slotWithKeyHash, CompressedValue.NULL_DICT_SEQ, finalExpireAt);
                }

                @Override
                public void onList(RedisList rl) {
                    LGroup.saveRedisList(rl, slotWithKeyHash, _rGroup, dictMap, finalExpireAt);
                }

                @Override
                public void onSet(RedisHashKeys rhk) {
                    SGroup.saveRedisSet(rhk, slotWithKeyHash, _rGroup, dictMap, false, finalExpireAt);
                }

                @Override
                public void onZSet(RedisZSet rz) {
                    ZGroup.saveRedisZSet(rz, slotWithKeyHash, _rGroup, dictMap, finalExpireAt);
                }

                @Override
                public void onHash(RedisHH rhh) {
                    var hGroup = new HGroup(cmd, data, socket);
                    hGroup.from(_rGroup);
                    hGroup.setSlotWithKeyHashListParsed(_rGroup.slotWithKeyHashListParsed);

                    if (hGroup.isUseHH(keyBytes)) {
                        hGroup.saveRedisHH(rhh, slotWithKeyHash, finalExpireAt);
                    } else {
                        var map = rhh.getMap();
                        var rhk = new RedisHashKeys();

                        for (var entry : map.entrySet()) {
                            var field = entry.getKey();
                            var fieldKey = RedisHashKeys.fieldKey(key, field);
                            var fieldValueBytes = entry.getValue();
                            var slotWithKeyHashThisField = slot(fieldKey);
                            set(fieldValueBytes, slotWithKeyHashThisField, CompressedValue.NULL_DICT_SEQ, finalExpireAt);

                            rhk.add(field);
                        }

                        hGroup.saveRedisHashKeys(rhk, Wal.keyString(keyBytes), finalExpireAt);
                    }
                }
            });
            return OKReply.INSTANCE;
        } catch (Exception e) {
            log.error("Restore error", e);
            return new ErrorReply(e.getMessage());
        }
    }

    private static final MultiBulkReply ROLE_AS_MASTER_REPLY = new MultiBulkReply(new Reply[]{
            new BulkReply("master"),
            IntegerReply.REPLY_0,
            MultiBulkReply.EMPTY
    });

    @VisibleForTesting
    Reply role() {
        if (localPersist.oneSlots() == null) {
            // for unit test
            return ROLE_AS_MASTER_REPLY;
        }

        var firstOneSlot = localPersist.currentThreadFirstOneSlot();
        var roleController = RoleController.getInstance();
        var isSelfSlave = roleController.isSlave() || (firstOneSlot != null && firstOneSlot.isAsSlave());

        if (!isSelfSlave) {
            var registry = firstOneSlot != null ? firstOneSlot.getDownstreamRegistry() : null;
            var sessions = registry != null ? registry.sessionsSnapshot() : List.<DownstreamSession>of();
            long headLsn = (firstOneSlot != null && firstOneSlot.getSeqBinlog() != null)
                    ? firstOneSlot.getSeqBinlog().headLsn()
                    : 0L;

            if (sessions.isEmpty() && headLsn == 0L) {
                return ROLE_AS_MASTER_REPLY;
            }

            var replies = new Reply[sessions.size()];
            for (int i = 0; i < sessions.size(); i++) {
                var ds = sessions.get(i);
                var hp = parseAnnounceAddr(ds.announceAddr());
                replies[i] = new MultiBulkReply(new Reply[]{
                        new BulkReply(hp.host),
                        new BulkReply(String.valueOf(hp.port)),
                        new BulkReply(String.valueOf(ds.ackedLsn()))
                });
            }

            return new MultiBulkReply(new Reply[]{
                    new BulkReply("master"),
                    new IntegerReply(headLsn),
                    new MultiBulkReply(replies)
            });
        } else {
            var upstream = firstOneSlot != null ? firstOneSlot.getUpstreamSession() : null;
            String masterHost = upstream != null
                    ? upstream.masterHost()
                    : (roleController.masterHost() != null ? roleController.masterHost() : "");
            int masterPort = upstream != null ? upstream.masterPort() : roleController.masterPort();
            var linkState = (upstream != null && upstream.state() == UpstreamSession.State.STREAMING)
                    ? "connected"
                    : "connect";
            long appliedLsn = upstream != null ? upstream.appliedLsn() : 0L;

            var replies = new Reply[]{
                    new BulkReply("slave"),
                    new BulkReply(masterHost),
                    new IntegerReply(masterPort),
                    new BulkReply(linkState),
                    new IntegerReply(appliedLsn)
            };
            return new MultiBulkReply(replies);
        }
    }

    private static HostAndPort parseAnnounceAddr(String announceAddr) {
        if (announceAddr == null || announceAddr.isEmpty()) {
            return new HostAndPort("", 0);
        }
        int lastColon = announceAddr.lastIndexOf(':');
        if (lastColon <= 0 || lastColon == announceAddr.length() - 1) {
            return new HostAndPort(announceAddr, 0);
        }
        try {
            int port = Integer.parseInt(announceAddr.substring(lastColon + 1));
            return new HostAndPort(announceAddr.substring(0, lastColon), port);
        } catch (NumberFormatException e) {
            return new HostAndPort(announceAddr, 0);
        }
    }

    void moveDstCallback(SlotWithKeyHash dstSlotWithKeyHash, boolean dstLeft, byte[] memberValueBytes,
                         Consumer<Reply> consumer) {
        var r = moveDstCallback(shardContext(dstSlotWithKeyHash.slot()), shardOpts(), dstSlotWithKeyHash, dstLeft,
                memberValueBytes);
        recordWrite(dstSlotWithKeyHash.slot(), r.lsn());
        consumer.accept(r.reply());
    }

    /**
     * Pushes the moved element onto the destination list. Stays package-private because
     * {@code BlockingList} calls it. It never completes a reply itself, so a caller can attribute
     * {@code lsn} before it completes one.
     *
     * @param ctx               the destination worker's context
     * @param opts              the origin's options
     * @param dstSlotWithKeyHash the destination key
     * @param dstLeft           true to push to the head
     * @param memberValueBytes  the moved element
     * @return the reply to send and the binlog LSN of the destination write ({@code 0L} when nothing was written)
     */
    static MoveDstResult moveDstCallback(ShardContext ctx, ShardOpts opts, SlotWithKeyHash dstSlotWithKeyHash,
                                         boolean dstLeft, byte[] memberValueBytes) {
        var cvDst = ShardStorage.getCv(ctx, opts, dstSlotWithKeyHash, true);

        RedisList rlDst;
        if (cvDst == null) {
            rlDst = new RedisList();
        } else {
            if (!cvDst.isList()) {
                return new MoveDstResult(ErrorReply.WRONG_TYPE, 0L);
            }

            var encodedBytesDst = ShardStorage.getValueBytesByCv(ctx, opts, cvDst, dstSlotWithKeyHash);
            rlDst = RedisList.decode(encodedBytesDst);
        }

        if (dstLeft) {
            rlDst.addFirst(memberValueBytes);
        } else {
            rlDst.addLast(memberValueBytes);
        }

        var lsn = ShardStorage.set(ctx, opts, rlDst.encode(), dstSlotWithKeyHash, CompressedValue.SP_TYPE_LIST, 0L, false);
        return new MoveDstResult(new BulkReply(memberValueBytes), lsn);
    }

    /**
     * The reply of a move delivery and the binlog LSN of its destination write.
     *
     * @param reply the reply to send
     * @param lsn   the binlog LSN after the destination write, {@code 0L} when nothing was written
     */
    record MoveDstResult(Reply reply, long lsn) {
    }

    /**
     * The element popped from a source list and the binlog LSN of the source write.
     *
     * @param memberValueBytes the popped element
     * @param lsn              the binlog LSN after the source write, {@code 0L} when nothing was written
     */
    private record PopResult(byte[] memberValueBytes, long lsn) {
    }

    CommandResult move(SlotWithKeyHash srcSlotWithKeyHash, SlotWithKeyHash dstSlotWithKeyHash,
                       boolean srcLeft, boolean dstLeft) {
        var cvSrc = getCv(srcSlotWithKeyHash);
        if (cvSrc == null) {
            return NilReply.INSTANCE;
        }
        if (!cvSrc.isList()) {
            return ErrorReply.WRONG_TYPE;
        }

        var valueBytesSrc = getValueBytesByCv(cvSrc, srcSlotWithKeyHash);
        var rlSrc = RedisList.decode(valueBytesSrc);

        var size = rlSrc.size();
        if (size == 0) {
            return NilReply.INSTANCE;
        }

        if (!isCrossRequestWorker) {
            return moveOnCurrentWorker(srcSlotWithKeyHash, rlSrc, dstSlotWithKeyHash, srcLeft, dstLeft);
        }

        // the destination slot is owned by another slot worker
        return moveCrossWorker(srcSlotWithKeyHash, dstSlotWithKeyHash, srcLeft, dstLeft);
    }

    /**
     * Moves one element between two slots that are owned by different slot workers.
     *
     * <p>The destination type is validated on the destination worker first, redis does not touch the
     * source when the destination holds a value of another type. The element is then popped on the
     * source worker and pushed on the destination worker.
     *
     * @param srcSlotWithKeyHash the source key
     * @param dstSlotWithKeyHash the destination key
     * @param srcLeft            true to pop the first element, false to pop the last one
     * @param dstLeft            true to push the element to the head of the destination list
     * @return the asynchronous reply
     */
    private CommandResult moveCrossWorker(SlotWithKeyHash srcSlotWithKeyHash, SlotWithKeyHash dstSlotWithKeyHash,
                                          boolean srcLeft, boolean dstLeft) {
        var asyncReply = new AsyncReply();
        var srcOneSlot = localPersist.oneSlot(srcSlotWithKeyHash.slot());
        var dstOneSlot = localPersist.oneSlot(dstSlotWithKeyHash.slot());

        final ShardOpts opts = shardOpts();
        final var fallback = servicesSnapshot();
        // hoisted: a Request is a plain value, so capturing it is not a capture of this command
        final @Nullable Request req = this.request;
        // step 1: the destination worker validates the destination type
        SlotHub.post(dstSlotWithKeyHash.slot(), fallback, ctx -> {
            boolean dstTypeOk;
            try {
                dstTypeOk = checkDstTypeOnDstWorker(ctx, opts, dstSlotWithKeyHash);
            } catch (Exception e) {
                asyncReply.completeExceptionally(e);
                return;
            }
            if (!dstTypeOk) {
                asyncReply.complete(ErrorReply.WRONG_TYPE);
                return;
            }

            // step 2: the source worker pops the element. Submitted from hop 1's body, so its
            // continuation runs on the loop that executed hop 1 — that is what keeps hop 3's target
            // and any blocking registration on the right worker.
            SlotHub.post(srcSlotWithKeyHash.slot(), fallback, ctx2 -> {
                PopResult popped;
                try {
                    popped = popFromSource(ctx2, opts, srcSlotWithKeyHash, srcLeft);
                } catch (Exception e) {
                    asyncReply.completeExceptionally(e);
                    return;
                }
                if (popped == null) {
                    asyncReply.complete(NilReply.INSTANCE);
                    return;
                }
                if (req != null) {
                    req.recordWrite(srcSlotWithKeyHash.slot(), popped.lsn());
                }
                // step 3: the destination worker pushes the element
                SlotHub.post(dstSlotWithKeyHash.slot(), fallback, ctx3 ->
                                pushToDestination(ctx3, opts, dstSlotWithKeyHash, dstLeft, popped.memberValueBytes(),
                                        asyncReply, req),
                        "RGroup.moveCrossWorkerStep3");
            }, "RGroup.moveCrossWorkerStep2");
        }, "RGroup.moveCrossWorkerStep1");

        return asyncReply;
    }

    /**
     * Moves one element on the current worker, reading the destination key at most once.
     *
     * @param srcSlotWithKeyHash the source key
     * @param rlSrc              the decoded non-empty source list
     * @param dstSlotWithKeyHash the destination key
     * @param srcLeft            true to pop the first element, false to pop the last one
     * @param dstLeft            true to push the element to the head of the destination list
     * @return the moved element reply, or {@link ErrorReply#WRONG_TYPE} if the destination is not a list
     */
    private Reply moveOnCurrentWorker(SlotWithKeyHash srcSlotWithKeyHash, RedisList rlSrc,
                                      SlotWithKeyHash dstSlotWithKeyHash, boolean srcLeft, boolean dstLeft) {
        if (srcSlotWithKeyHash.rawKey().equals(dstSlotWithKeyHash.rawKey())) {
            var memberValueBytes = srcLeft ? rlSrc.removeFirst() : rlSrc.removeLast();
            if (dstLeft) {
                rlSrc.addFirst(memberValueBytes);
            } else {
                rlSrc.addLast(memberValueBytes);
            }
            set(rlSrc.encode(), srcSlotWithKeyHash, CompressedValue.SP_TYPE_LIST);
            return new BulkReply(memberValueBytes);
        }

        var cvDst = getCv(dstSlotWithKeyHash);
        RedisList rlDst;
        if (cvDst == null) {
            rlDst = new RedisList();
        } else {
            if (!cvDst.isList()) {
                return ErrorReply.WRONG_TYPE;
            }
            rlDst = RedisList.decode(getValueBytesByCv(cvDst, dstSlotWithKeyHash));
        }

        var popped = popFromList(shardContext(srcSlotWithKeyHash.slot()), shardOpts(),
                srcSlotWithKeyHash, rlSrc, srcLeft);
        var memberValueBytes = popped.memberValueBytes();
        recordWrite(srcSlotWithKeyHash.slot(), popped.lsn());
        if (dstLeft) {
            rlDst.addFirst(memberValueBytes);
        } else {
            rlDst.addLast(memberValueBytes);
        }
        set(rlDst.encode(), dstSlotWithKeyHash, CompressedValue.SP_TYPE_LIST);
        return new BulkReply(memberValueBytes);
    }

    /**
     * Validates the destination list type, must run on the destination slot worker.
     * The cross worker path always moves between two different slots, so the source and the
     * destination are never the same key here.
     *
     * @param dstSlotWithKeyHash the destination key
     * @return true when the destination is a list or does not exist
     */
    private static boolean checkDstTypeOnDstWorker(ShardContext ctx, ShardOpts opts,
                                                   SlotWithKeyHash dstSlotWithKeyHash) {
        var cvDst = ShardStorage.getCv(ctx, opts, dstSlotWithKeyHash, true);
        return cvDst == null || cvDst.isList();
    }

    /**
     * Pops one element from the source list and saves the source list.
     *
     * @param srcSlotWithKeyHash the source key
     * @param rlSrc              the decoded source list
     * @param srcLeft            true to pop the first element, false to pop the last one
     * @return the popped element bytes and the binlog LSN of the source write
     */
    private static PopResult popFromList(ShardContext ctx, ShardOpts opts, SlotWithKeyHash srcSlotWithKeyHash,
                                         RedisList rlSrc, boolean srcLeft) {
        var memberValueBytes = srcLeft ? rlSrc.removeFirst() : rlSrc.removeLast();
        long lsn;
        // save after remove, auto-delete empty list
        if (rlSrc.isEmpty()) {
            lsn = ShardStorage.removeDelay(ctx, opts, srcSlotWithKeyHash);
        } else {
            lsn = ShardStorage.set(ctx, opts, rlSrc.encode(), srcSlotWithKeyHash, CompressedValue.SP_TYPE_LIST, 0L, false);
        }
        return new PopResult(memberValueBytes, lsn);
    }

    /**
     * Reads the source list on the source slot worker and pops one element from it.
     *
     * @param srcSlotWithKeyHash the source key
     * @param srcLeft            true to pop the first element, false to pop the last one
     * @return the popped element bytes with the source write's LSN, or null when the source list is gone,
     * empty or not a list
     */
    private static PopResult popFromSource(ShardContext ctx, ShardOpts opts, SlotWithKeyHash srcSlotWithKeyHash,
                                           boolean srcLeft) {
        var cvSrc = ShardStorage.getCv(ctx, opts, srcSlotWithKeyHash, true);
        if (cvSrc == null || !cvSrc.isList()) {
            return null;
        }
        var rlSrc = RedisList.decode(ShardStorage.getValueBytesByCv(ctx, opts, cvSrc, srcSlotWithKeyHash));
        if (rlSrc.isEmpty()) {
            return null;
        }
        return popFromList(ctx, opts, srcSlotWithKeyHash, rlSrc, srcLeft);
    }

    private static AsyncReply doBlockWhenMove(String srcKey, boolean srcLeft, double timeoutSeconds,
                                              SlotWithKeyHash dstSlotWithKeyHash, boolean dstLeft, ITcpSocket reqSocket) {
        var xx = new BlockingList.DstKeyAndDstLeftWhenMove(dstSlotWithKeyHash, dstLeft);

        var asyncReply = new AsyncReply();

        var one = BlockingList.addBlockingListPromiseByKey(srcKey, asyncReply, reqSocket, srcLeft, xx);

        if (timeoutSeconds > 0) {
            long timeoutMillis = (long) (timeoutSeconds * 1000);
            var reactor = Reactor.getCurrentReactor();
            reactor.delay(timeoutMillis, () -> {
                // one-shot delivery arbiter: a timeout that lost to a delivery must not touch the promise
                if (one.tryMarkDelivered()) {
                    asyncReply.complete(NilReply.INSTANCE);
                    BlockingList.removeBlockingListPromiseByKey(srcKey, one);
                }
            });
        }

        return asyncReply;
    }

    CommandResult moveBlock(SlotWithKeyHash srcSlotWithKeyHash, SlotWithKeyHash dstSlotWithKeyHash,
                            boolean srcLeft, boolean dstLeft, double timeoutSeconds) {
        var reqSocket = this.socket;
        var cvSrc = getCv(srcSlotWithKeyHash);
        if (cvSrc == null) {
            return doBlockWhenMove(srcSlotWithKeyHash.rawKey(), srcLeft, timeoutSeconds, dstSlotWithKeyHash, dstLeft, reqSocket);
        }

        if (!cvSrc.isList()) {
            return ErrorReply.WRONG_TYPE;
        }

        var valueBytesSrc = getValueBytesByCv(cvSrc, srcSlotWithKeyHash);
        var rlSrc = RedisList.decode(valueBytesSrc);

        var size = rlSrc.size();
        if (size == 0) {
            return doBlockWhenMove(srcSlotWithKeyHash.rawKey(), srcLeft, timeoutSeconds, dstSlotWithKeyHash, dstLeft, reqSocket);
        }

        if (!isCrossRequestWorker) {
            return moveOnCurrentWorker(srcSlotWithKeyHash, rlSrc, dstSlotWithKeyHash, srcLeft, dstLeft);
        }

        // the destination slot is owned by another slot worker
        return moveBlockCrossWorker(srcSlotWithKeyHash, dstSlotWithKeyHash, srcLeft, dstLeft, timeoutSeconds, reqSocket);
    }

    /**
     * Moves one element between two slots that are owned by different slot workers, blocking until an
     * element is available when the source list is empty.
     *
     * @param srcSlotWithKeyHash the source key
     * @param dstSlotWithKeyHash the destination key
     * @param srcLeft            true to pop the first element, false to pop the last one
     * @param dstLeft            true to push the element to the head of the destination list
     * @param timeoutSeconds     the blocking timeout in seconds, 0 to block forever
     * @param reqSocket          snapshot of the requesting client socket
     * @return the asynchronous reply
     */
    private CommandResult moveBlockCrossWorker(SlotWithKeyHash srcSlotWithKeyHash, SlotWithKeyHash dstSlotWithKeyHash,
                                               boolean srcLeft, boolean dstLeft, double timeoutSeconds,
                                               ITcpSocket reqSocket) {
        var asyncReply = new AsyncReply();
        var srcOneSlot = localPersist.oneSlot(srcSlotWithKeyHash.slot());
        var dstOneSlot = localPersist.oneSlot(dstSlotWithKeyHash.slot());

        final ShardOpts opts = shardOpts();
        final var fallback = servicesSnapshot();
        // hoisted: a Request is a plain value, so capturing it is not a capture of this command
        final @Nullable Request req = this.request;
        // step 1: the destination worker validates the destination type
        SlotHub.post(dstSlotWithKeyHash.slot(), fallback, ctx -> {
            boolean dstTypeOk;
            try {
                dstTypeOk = checkDstTypeOnDstWorker(ctx, opts, dstSlotWithKeyHash);
            } catch (Exception e) {
                asyncReply.completeExceptionally(e);
                return;
            }
            if (!dstTypeOk) {
                asyncReply.complete(ErrorReply.WRONG_TYPE);
                return;
            }

            // step 2: the source side runs on the source slot worker. Submitted from hop 1's body so
            // that doBlockWhenMove's reactor.delay and addBlockingListPromiseByKey register against the
            // SRC worker, not the dst one — RGroupMoveChainThreadTest pins both observables.
            SlotHub.post(srcSlotWithKeyHash.slot(), fallback, ctx2 -> {
                PopResult popped;
                try {
                    popped = popFromSource(ctx2, opts, srcSlotWithKeyHash, srcLeft);
                } catch (Exception e) {
                    asyncReply.completeExceptionally(e);
                    return;
                }
                if (popped == null) {
                    // the source list is empty, wait for an element to arrive
                    var blockingReply = doBlockWhenMove(srcSlotWithKeyHash.rawKey(), srcLeft, timeoutSeconds,
                            dstSlotWithKeyHash, dstLeft, reqSocket);
                    blockingReply.getFuture().whenComplete((r, e2) -> {
                        if (e2 != null) {
                            var cause = e2 instanceof CompletionException ce && ce.getCause() != null ? ce.getCause() : e2;
                            asyncReply.completeExceptionally(cause);
                            return;
                        }
                        asyncReply.complete(r);
                    });
                    return;
                }
                if (req != null) {
                    req.recordWrite(srcSlotWithKeyHash.slot(), popped.lsn());
                }
                // step 3: the destination worker pushes the element
                SlotHub.post(dstSlotWithKeyHash.slot(), fallback, ctx3 ->
                                pushToDestination(ctx3, opts, dstSlotWithKeyHash, dstLeft, popped.memberValueBytes(),
                                        asyncReply, req),
                        "RGroup.moveBlockCrossWorkerStep3");
            }, "RGroup.moveBlockCrossWorkerStep2");
        }, "RGroup.moveBlockCrossWorkerStep1");

        return asyncReply;
    }

    /**
     * Pushes the moved element to the destination list on the destination slot worker, a failing write
     * must be reported to the client instead of leaving the request unanswered.
     *
     * @param dstSlotWithKeyHash the destination key
     * @param dstLeft            true to push the element to the head of the destination list
     * @param memberValueBytes   the moved element bytes
     * @param asyncReply         the asynchronous reply that carries the reply
     * @param req                the requesting request, may be null; the destination write is attributed on it
     */
    private static void pushToDestination(ShardContext ctx, ShardOpts opts, SlotWithKeyHash dstSlotWithKeyHash,
                                          boolean dstLeft, byte[] memberValueBytes, AsyncReply asyncReply,
                                          @Nullable Request req) {
        try {
            var r = moveDstCallback(ctx, opts, dstSlotWithKeyHash, dstLeft, memberValueBytes);
            if (req != null) {
                // before asyncReply.complete: the completion publishes the attribution to the net worker
                req.recordWrite(dstSlotWithKeyHash.slot(), r.lsn());
            }
            asyncReply.complete(r.reply());
        } catch (ReadonlyException e) {
            // the destination slot rejected the write, the client must get an answer
            asyncReply.complete(ErrorReply.READONLY);
        } catch (Exception e) {
            log.error("Move to destination slot={} failed", dstSlotWithKeyHash.slot(), e);
            // the promise must always complete or the client connection hangs;
            // transferAsyncReply builds the error reply from getMessage(), so the
            // exception must carry a readable message
            asyncReply.completeExceptionally(Utils.wrapException("move", e));
        }
    }

    @VisibleForTesting
    CommandResult rpoplpush() {
        if (data.length != 3) {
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

        var srcSlotWithKeyHash = slotWithKeyHashListParsed.getFirst();
        var dstSlotWithKeyHash = slotWithKeyHashListParsed.getLast();

        return move(srcSlotWithKeyHash, dstSlotWithKeyHash, false, true);
    }
}
