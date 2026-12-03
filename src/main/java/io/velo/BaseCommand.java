package io.velo;

import com.github.luben.zstd.Zstd;
import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.net.socket.tcp.TcpSocket;
import io.activej.reactor.Reactor;
import io.velo.acl.AclUsers;
import io.velo.acl.U;
import io.velo.command.AGroup;
import io.velo.command.XGroup;
import io.velo.decode.BigStringNoMemoryCopy;
import io.velo.decode.Request;
import io.velo.mock.ByPassGetSet;
import io.velo.persist.BigStringFileMissingException;
import io.velo.persist.CannotReadException;
import io.velo.persist.KeyLoader;
import io.velo.persist.LocalPersist;
import io.velo.persist.OneSlot;
import io.velo.persist.ReadonlyException;
import io.velo.persist.Wal;
import io.velo.repl.cluster.MultiShard;
import io.velo.reply.CommandResult;
import io.velo.reply.Reply;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.util.JedisClusterCRC16;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;

import static io.velo.CompressedValue.KEY_MAX_LENGTH;
import static io.velo.CompressedValue.VALUE_MAX_LENGTH;

/**
 * Abstract base class for handling Velo commands.
 */
@ThreadNeedLocal
public abstract class BaseCommand {
    /**
     * Implementation of IsKeyBytes that checks if indices within a range contain keys.
     */
    protected static final class FromToKeyIndex {
        private final int from;
        private final int to;
        private final int step;

        public FromToKeyIndex(int from, int to, int step) {
            this.from = from;
            this.to = to;
            this.step = step;
        }

        public boolean isKeyBytes(int i) {
            return i >= from && (to == -1 || i <= to) && (step == 1 || (i - from) % step == 0);
        }
    }

    /**
     * Predefined IsKeyBytes instances for common use cases.
     */
    protected static final FromToKeyIndex KeyIndexBegin1 = new FromToKeyIndex(1, -1, 1);
    /** Keys begin at index 1, every 2nd index is a key (e.g. key, arg, key, arg). */
    protected static final FromToKeyIndex KeyIndexBegin1Step2 = new FromToKeyIndex(1, -1, 2);
    /** Keys begin at index 2 to the end, every index is a key. */
    protected static final FromToKeyIndex KeyIndexBegin2 = new FromToKeyIndex(2, -1, 1);
    /** Keys begin at index 2, every 2nd index is a key. */
    protected static final FromToKeyIndex KeyIndexBegin2Step2 = new FromToKeyIndex(2, -1, 2);

    /**
     * Adds slot-key hash mappings for relevant keys in the command data array.
     *
     * @param slotWithKeyHashList the precomputed slot and hash information
     * @param data the data array received from the client including command
     * @param slotNumber the total number of slots in the velo running instance
     * @param isKeyBytes the predicate to determine which array indices contain keys
     */
    protected static void addToSlotWithKeyHashList(ArrayList<SlotWithKeyHash> slotWithKeyHashList,
                                                   byte[][] data, int slotNumber, FromToKeyIndex isKeyBytes) {
        for (int i = 1; i < data.length; i++) {
            if (isKeyBytes.isKeyBytes(i)) {
                var keyBytes = data[i];
                var slotWithKeyHash = slot(keyBytes, slotNumber);
                slotWithKeyHashList.add(slotWithKeyHash);
            }
        }
    }

    /**
     * Gets the command string received from the client.
     *
     * @return the command string received from the client
     */
    public String getCmd() {
        return cmd;
    }

    /**
     * Gets all data array received from the client including command.
     *
     * @return the data array received from the client including command
     */
    public byte[][] getData() {
        return data;
    }

    /**
     * Gets the network socket connection for the command.
     *
     * @return the TCP socket connection to the client
     */
    public ITcpSocket getSocket() {
        return socket;
    }

    /** The command string received from the client. */
    // need final, for unit test, can change
    protected String cmd;
    /** The data array received from the client including the command. */
    protected byte[][] data;
    /** The TCP socket connection to the client. */
    protected ITcpSocket socket;

    /** Whether this command is an XGroup instance (stream commands). */
    protected final boolean isXGroup;

    /** Sets the command string. Test only. */
    @TestOnly
    public void setCmd(String cmd) {
        this.cmd = cmd;
    }

    /** Sets the data array. Test only. */
    @TestOnly
    public void setData(byte[][] data) {
        this.data = data;
    }

    /** Sets the network socket. Test only. */
    @TestOnly
    public void setSocket(ITcpSocket socket) {
        this.socket = socket;
    }

    /**
     * Resets the command string, data array, and network socket connection.
     *
     * @param cmd the command string received from the client
     * @param data the data array received from the client including command
     * @param socket the TCP socket connection to the client
     * @param request the request object
     */
    public void resetContext(String cmd, byte[][] data, ITcpSocket socket, Request request) {
        this.cmd = cmd;
        this.data = data;
        this.socket = socket;
        this.slotWithKeyHashListParsed = request.getSlotWithKeyHashList();
        this.isCrossRequestWorker = request.isCrossRequestWorker();
        this.bigStringNoMemoryCopy = request.getBigStringNoMemoryCopy();
    }

    /**
     * @param cmd the command string received from the client
     * @param data the data array received from the client including command
     * @param socket the TCP socket connection to the client
     */
    public BaseCommand(String cmd, byte[][] data, ITcpSocket socket) {
        this.cmd = cmd;
        this.data = data;
        this.socket = socket;

        this.isXGroup = this instanceof XGroup;
    }

    /**
     * Converts data to a line string.
     * Arguments containing spaces are quoted with double-quotes.
     *
     * @return the data line string
     */
    @VisibleForTesting
    public String dataToLine() {
        var sb = new StringBuilder();
        for (var i = 0; i < data.length; i++) {
            var s = new String(data[i]);
            if (s.contains(" ") || s.contains("\"") || s.contains("\\")) {
                sb.append('"').append(s.replace("\\", "\\\\").replace("\"", "\\\"")).append('"');
            } else {
                sb.append(s);
            }
            if (i != data.length - 1) {
                sb.append(" ");
            }
        }
        return sb.toString();
    }

    /** The ACL users registry singleton. */
    protected static final AclUsers aclUsers = AclUsers.getInstance();

    /**
     * Gets the ACL user object associated with the network socket connection.
     * For unauthenticated sockets, returns the default user (never null).
     * For authenticated sockets, returns the user from the ACL registry;
     * returns null if the authenticated user was deleted from the registry
     * (e.g. via ACL DELUSER) but the socket still references them.
     *
     * @param socket0 the network socket connection
     * @return the ACL user, the default user for unauthenticated sockets, or null if the authenticated user was deleted
     */
    public static @Nullable U getAuthU(ITcpSocket socket0) {
        var authUser = SocketInspector.getAuthUser(socket0);
        if (authUser == null) {
            // never fall back to a privileged built in user, a missing default user must be denied
            return aclUsers.get(U.DEFAULT_USER);
        }
        return aclUsers.get(authUser);
    }

    /** @return the ACL user for this command's socket */
    protected @Nullable U getAuthU() {
        return getAuthU(socket);
    }

    /** The Zstd dictionary map singleton. */
    protected final DictMap dictMap = DictMap.getInstance();

    /** @return the Zstd dictionary map singleton */
    @TestOnly
    public DictMap getDictMap() {
        return dictMap;
    }

    /** The request handler that owns this command. */
    protected RequestHandler requestHandler;

    /** Sets the request handler. Test only. */
    @TestOnly
    public void setRequestHandler(RequestHandler requestHandler) {
        this.requestHandler = requestHandler;
    }

    /** The worker id this command is bound to. */
    protected byte workerId;
    /** The total number of slot workers. */
    protected byte slotWorkers;

    /** @return the slot number */
    @TestOnly
    public short getSlotNumber() {
        return slotNumber;
    }

    /** The total number of slots for sharding. */
    protected short slotNumber;
    /** The compress statistics collector. */
    protected CompressStats compressStats;

    /** The max size of the train sample list before triggering dictionary training. */
    protected int trainSampleListMaxSize = 1000;

    /** Sets the snowflake id generator. Test only. */
    @TestOnly
    public void setSnowFlake(SnowFlake snowFlake) {
        this.snowFlake = snowFlake;
    }

    /** The snowflake id generator for sequence numbers. */
    protected SnowFlake snowFlake;
    /** The job that trains Zstd dictionaries from samples. */
    protected TrainSampleJob trainSampleJob;
    /** The collected key-value samples used for dictionary training. */
    protected List<TrainSampleJob.TrainSampleKV> sampleToTrainList;

    /** The parsed list of slot and key hash mappings for this command's keys. */
    protected ArrayList<SlotWithKeyHash> slotWithKeyHashListParsed;

    /** @return the parsed slot and key hash list */
    public ArrayList<SlotWithKeyHash> getSlotWithKeyHashListParsed() {
        return slotWithKeyHashListParsed;
    }

    /** Sets the parsed slot and key hash list. */
    public void setSlotWithKeyHashListParsed(ArrayList<SlotWithKeyHash> slotWithKeyHashListParsed) {
        this.slotWithKeyHashListParsed = slotWithKeyHashListParsed;
    }

    /** Whether this command must be forwarded to other slot workers. */
    protected boolean isCrossRequestWorker;

    /** Helper for big string operations without memory copy. */
    protected BigStringNoMemoryCopy bigStringNoMemoryCopy;

    /**
     * Sets whether the command needs to be sent to other workers.
     * When doing unit test, can change.
     * When reusing a command method, can change.
     *
     * @param crossRequestWorker whether the command needs to be sent to other workers
     */
    public void setCrossRequestWorker(boolean crossRequestWorker) {
        isCrossRequestWorker = crossRequestWorker;
    }

    /** Creates a mock AGroup with default worker/slot values. Test only. */
    @TestOnly
    public static AGroup mockAGroup() {
        return BaseCommand.mockAGroup((byte) 0, (byte) 1, (short) 1);
    }

    /**
     * Creates a mock AGroup with the given worker/slot configuration. Test only.
     *
     * @param workerId    the worker id
     * @param slotWorkers the number of slot workers
     * @param slotNumber  the number of slots
     * @return a mock AGroup instance
     */
    @TestOnly
    public static AGroup mockAGroup(byte workerId, byte slotWorkers, short slotNumber) {
        return mockAGroup(workerId, slotWorkers, slotNumber, new CompressStats("mock", "worker_"),
                Zstd.defaultCompressionLevel(), 100, new SnowFlake(1, 1),
                new TrainSampleJob(workerId), new ArrayList<>(),
                new ArrayList<>(), false);
    }

    /**
     * Creates a mock AGroup with fully specified dependencies. Test only.
     *
     * @param workerId                  the worker id
     * @param slotWorkers               the number of slot workers
     * @param slotNumber                the number of slots
     * @param compressStats             the compress stats
     * @param compressLevel             the zstd compression level
     * @param trainSampleListMaxSize    the max train sample list size
     * @param snowFlake                 the snowflake id generator
     * @param trainSampleJob            the train sample job
     * @param sampleToTrainList         the sample to train list
     * @param slotWithKeyHashListParsed the parsed slot and key hash list
     * @param isCrossRequestWorker      whether the command crosses request workers
     * @return a mock AGroup instance
     */
    @TestOnly
    public static AGroup mockAGroup(byte workerId, byte slotWorkers, short slotNumber, CompressStats compressStats,
                                    int compressLevel, int trainSampleListMaxSize, SnowFlake snowFlake,
                                    TrainSampleJob trainSampleJob, List<TrainSampleJob.TrainSampleKV> sampleToTrainList,
                                    ArrayList<SlotWithKeyHash> slotWithKeyHashListParsed, boolean isCrossRequestWorker) {
        var aGroup = new AGroup("append", new byte[][]{new byte[0], new byte[0], new byte[0]}, null);
        aGroup.workerId = workerId;
        aGroup.slotWorkers = slotWorkers;
        aGroup.slotNumber = slotNumber;

        aGroup.compressStats = compressStats;

        aGroup.trainSampleListMaxSize = trainSampleListMaxSize;

        aGroup.snowFlake = snowFlake;

        aGroup.trainSampleJob = trainSampleJob;
        aGroup.sampleToTrainList = sampleToTrainList;

        aGroup.slotWithKeyHashListParsed = slotWithKeyHashListParsed;
        aGroup.isCrossRequestWorker = isCrossRequestWorker;
        return aGroup;
    }

    /**
     * Copies the properties of another BaseCommand object to this object.
     *
     * @param other the other BaseCommand object to copy properties from
     */
    public void from(BaseCommand other) {
        this.requestHandler = other.requestHandler;

        this.slotWorkers = other.slotWorkers;
        this.slotNumber = other.slotNumber;

        this.compressStats = other.compressStats;

        this.trainSampleListMaxSize = other.trainSampleListMaxSize;

        this.snowFlake = other.snowFlake;

        this.trainSampleJob = other.trainSampleJob;
        this.sampleToTrainList = other.sampleToTrainList;

        this.slotWithKeyHashListParsed = other.slotWithKeyHashListParsed;
        this.isCrossRequestWorker = other.isCrossRequestWorker;
        this.bigStringNoMemoryCopy = other.bigStringNoMemoryCopy;

        if (other.byPassGetSet != null) {
            this.byPassGetSet = other.byPassGetSet;
        }
    }

    /**
     * @param requestHandler the RequestHandler object associated with this BaseCommand object
     * @return the BaseCommand object itself
     */
    public BaseCommand init(RequestHandler requestHandler) {
        this.requestHandler = requestHandler;
        this.workerId = requestHandler.workerId;
        this.slotWorkers = requestHandler.slotWorkers;
        this.slotNumber = requestHandler.slotNumber;
        this.compressStats = requestHandler.compressStats;
        this.trainSampleListMaxSize = requestHandler.trainSampleListMaxSize;
        this.snowFlake = requestHandler.snowFlake;
        this.trainSampleJob = requestHandler.trainSampleJob;
        this.sampleToTrainList = requestHandler.sampleToTrainList;
        return this;
    }

    /**
     * Resolves the {@link RequestHandler} bound to the owning worker of {@code slot}, or {@code null}
     * when running with {@code byPassGetSet} or on an unbound/uninitialized slot (unit tests).
     *
     * @param slot the target slot index
     * @return the owning worker's request handler, or {@code null}
     */
    protected @Nullable RequestHandler workerHandlerForSlot(short slot) {
        if (byPassGetSet != null || !localPersist.isOneSlotInitialized(slot)) {
            return null;
        }
        var oneSlot = localPersist.oneSlot(slot);
        return oneSlot != null ? oneSlot.getRequestHandler() : null;
    }

    /**
     * Returns the {@link SnowFlake} owned by the worker for {@code slot}, falling back to this command's instance.
     *
     * @param slot the target slot index
     * @return the thread-confined snowflake generator for the target slot
     */
    protected SnowFlake snowFlakeForSlot(short slot) {
        var rh = workerHandlerForSlot(slot);
        return rh != null && rh.snowFlake != null ? rh.snowFlake : snowFlake;
    }

    /**
     * Returns the {@link CompressStats} owned by the worker for {@code slot}, falling back to this command's instance.
     *
     * @param slot the target slot index
     * @return the thread-confined compression stats for the target slot
     */
    protected CompressStats compressStatsForSlot(short slot) {
        var rh = workerHandlerForSlot(slot);
        return rh != null && rh.compressStats != null ? rh.compressStats : compressStats;
    }

    /**
     * Initializes this command with the request handler and request context.
     *
     * @param requestHandler the request handler
     * @param request        the request holding slot/hash and cross-worker context
     * @return this BaseCommand
     */
    public BaseCommand init(RequestHandler requestHandler, Request request) {
        this.init(requestHandler);
        this.slotWithKeyHashListParsed = request.getSlotWithKeyHashList();
        this.isCrossRequestWorker = request.isCrossRequestWorker();
        this.bigStringNoMemoryCopy = request.getBigStringNoMemoryCopy();
        return this;
    }

    /**
     * @param cmd the command string
     * @param data the data array
     * @param slotNumber the slot number
     * @return the list of SlotWithKeyHash objects representing the parsed slots
     */
    public abstract ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber);

    /**
     * Handles the command execution.
     *
     * @return the command result (a concrete {@link Reply} or a pending {@link io.velo.reply.AsyncReply})
     */
    public abstract CommandResult handle();

    @TestOnly
    private static final String BYTES_0_LENGTH_PLACEHOLDER = "_0";
    private static final String GT_KEY_LENGTH_PLACEHOLDER = ">key";
    private static final String GT_VALUE_LENGTH_PLACEHOLDER = ">value";


    /**
     * Callback that can replace the parsed data array before command execution. Test only.
     */
    @TestOnly
    public interface DataArrayReplacer {
        void replace(byte[][] data);
    }

    /**
     * Parses and executes the given RESP-like data line string. Test only.
     *
     * @param allDataString the data line string
     * @return the command reply
     */
    @TestOnly
    public CommandResult execute(String allDataString) {
        return execute(allDataString, null);
    }

    /**
     * Parses and executes the given RESP-like data line string, optionally replacing the data
     * array before execution. Test only.
     *
     * @param allDataString the data line string
     * @param replacer      optional callback to replace the parsed data array, may be null
     * @return the command result
     */
    @TestOnly
    public CommandResult execute(String allDataString, DataArrayReplacer replacer) {
        var dataStrings = parseLine(allDataString);
        var dataStringsArray = dataStrings.toArray(new String[0]);
        var data = new byte[dataStringsArray.length][];
        for (int i = 0; i < dataStringsArray.length; i++) {
            var dataString = dataStringsArray[i];
            switch (dataString) {
                case BYTES_0_LENGTH_PLACEHOLDER -> {
                    data[i] = new byte[0];
                    continue;
                }
                case GT_KEY_LENGTH_PLACEHOLDER -> {
                    data[i] = new byte[KEY_MAX_LENGTH + 1];
                    continue;
                }
                case GT_VALUE_LENGTH_PLACEHOLDER -> {
                    data[i] = new byte[VALUE_MAX_LENGTH + 1];
                    continue;
                }
            }

            data[i] = dataString.getBytes();
        }

        this.cmd = dataStringsArray[0];
        this.data = data;

        if (replacer != null) {
            replacer.replace(data);
        }

        slotWithKeyHashListParsed = parseSlots(cmd, data, slotNumber);
        return handle();
    }

    private static List<String> parseLine(String line) {
        var result = new ArrayList<String>();
        var sb = new StringBuilder();
        var inQuotes = false;
        var i = 0;
        while (i < line.length()) {
            var c = line.charAt(i);
            if (c == '\\' && i + 1 < line.length()) {
                var next = line.charAt(i + 1);
                if (next == '"' || next == '\\') {
                    sb.append(next);
                    i += 2;
                    continue;
                }
            }
            if (c == '"') {
                if (inQuotes && sb.isEmpty()) {
                    result.add("");
                }
                inQuotes = !inQuotes;
                i++;
                continue;
            }
            if (c == ' ' && !inQuotes) {
                if (!sb.isEmpty()) {
                    result.add(sb.toString());
                    sb.setLength(0);
                }
                i++;
                continue;
            }
            sb.append(c);
            i++;
        }
        if (!sb.isEmpty()) {
            result.add(sb.toString());
        }
        return result;
    }

    /** The local persistence layer singleton. */
    protected final LocalPersist localPersist = LocalPersist.getInstance();

    /** The logger for this class. */
    // create log for each object, perf bad, use static better
    protected static final Logger log = LoggerFactory.getLogger(BaseCommand.class);

    /**
     * @param slot the internal slot index used for sharding
     * @param toClientSlot the slot index exposed to Redis clients when cluster enabled
     * @param bucketIndex the bucket index within the slot
     * @param keyHash the main 64-bit hash of the key
     * @param rawKey the original key string
     */
    public record SlotWithKeyHash(short slot, short toClientSlot, int bucketIndex,
                                  long keyHash, String rawKey) {
        @Override
        public @NotNull String toString() {
            return "SlotWithKeyHash{" +
                    "slot=" + slot +
                    ", toClientSlot=" + toClientSlot +
                    ", bucketIndex=" + bucketIndex +
                    ", keyHash=" + keyHash +
                    ", rawKey='" + rawKey + '\'' +
                    '}';
        }

        public static final short IGNORE_TO_CLIENT_SLOT = -1;

        public SlotWithKeyHash(short slot, int bucketIndex, long keyHash, String rawKey) {
            this(slot, IGNORE_TO_CLIENT_SLOT, bucketIndex, keyHash, rawKey);
        }

        public SlotWithKeyHash(short slot, int bucketIndex, long keyHash) {
            this(slot, IGNORE_TO_CLIENT_SLOT, bucketIndex, keyHash, null);
        }

        public static final SlotWithKeyHash TO_FIX_FIRST_SLOT = new SlotWithKeyHash((short) 0, 0, 0L, null);
    }

    // fix: use the first '{' and the first '}' after it, per Redis spec.
    // previously this loop kept overwriting both indices, effectively using the last '{' and last '}',
    // which produced wrong slot assignments for keys like {foo}bar{baz} (hashed on 'baz' instead of 'foo').
    @VisibleForTesting
    static long tagHash(byte[] keyBytes) {
        int hashTagBeginIndex = -1;
        for (int i = 0; i < keyBytes.length; i++) {
            if (keyBytes[i] == '{') {
                hashTagBeginIndex = i;
                break;
            }
        }

        if (hashTagBeginIndex < 0) {
            return 0L;
        }

        int hashTagEndIndex = -1;
        for (int i = hashTagBeginIndex + 1; i < keyBytes.length; i++) {
            if (keyBytes[i] == '}') {
                hashTagEndIndex = i;
                break;
            }
        }

        if (hashTagEndIndex > hashTagBeginIndex) {
            return KeyHash.hashOffset(keyBytes, hashTagBeginIndex + 1, hashTagEndIndex - hashTagBeginIndex - 1);
        }

        return 0L;
    }

    /**
     * @param keyBytes the key bytes
     * @param key the original key string
     * @param slotNumber the total number of slots in the velo running instance
     * @return the SlotWithKeyHash containing full positioning information
     */
    private static SlotWithKeyHash slot(byte[] keyBytes, @Nullable String key, int slotNumber) {
        assert key != null || keyBytes != null;
        var rawKey = key != null ? key : Wal.keyString(keyBytes);
        if (key != null) {
            keyBytes = Wal.keyBytes(key);
        }
        var bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot;

        var keyHash = KeyHash.hash(keyBytes);
        var bucketIndex = (int) (keyHash & (bucketsPerSlot - 1));

        if (ConfForGlobal.clusterEnabled) {
            var toClientSlot = JedisClusterCRC16.getSlot(keyBytes);
            var innerSlot = MultiShard.asInnerSlotByToClientSlot(toClientSlot);
            return new SlotWithKeyHash(innerSlot, (short) toClientSlot, bucketIndex, keyHash, rawKey);
        }

        final int halfSlotNumber = slotNumber / 2;
        final int x = halfSlotNumber * bucketsPerSlot;

        var tagHash = tagHash(keyBytes);
        if (tagHash != 0L) {
            var slotPositive = slotNumber == 1 ? 0 : Math.abs((tagHash / x) & (halfSlotNumber - 1));
            var slot = tagHash > 0 ? slotPositive : halfSlotNumber + slotPositive;
            return new SlotWithKeyHash((short) slot, bucketIndex, keyHash, rawKey);
        }

        var slotPositive = slotNumber == 1 ? 0 : Math.abs((keyHash / x) & (halfSlotNumber - 1));
        var slot = keyHash > 0 ? slotPositive : halfSlotNumber + slotPositive;
        return new SlotWithKeyHash((short) slot, bucketIndex, keyHash, rawKey);
    }

    /**
     * @param key the key
     * @param slotNumber the total number of slots in the velo running instance
     * @return the SlotWithKeyHash containing full positioning information
     */
    public static SlotWithKeyHash slot(String key, int slotNumber) {
        // Keep the slot/hash logic single-sourced in the byte-based path.
        // rawKey here is the UTF-8 reconstruction from that path, not the original String object.
        return slot(null, key, slotNumber);
    }

    /**
     * @param keyBytes the key bytes
     * @param slotNumber the total number of slots in the velo running instance
     * @return the SlotWithKeyHash containing full positioning information
     */
    public static SlotWithKeyHash slot(byte[] keyBytes, int slotNumber) {
        // Keep the slot/hash logic single-sourced in the byte-based path.
        // rawKey here is the UTF-8 reconstruction from that path, not the original String object.
        return slot(keyBytes, null, slotNumber);
    }

    /**
     * @param keyHash the key hash
     * @param slotNumber the total number of slots in the velo running instance
     * @return the slot index
     */
    public static short calcSlotByKeyHash(long keyHash, int slotNumber) {
        var bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot;

        final int halfSlotNumber = slotNumber / 2;
        final int x = halfSlotNumber * bucketsPerSlot;

        var slotPositive = slotNumber == 1 ? 0 : Math.abs((keyHash / x) & (halfSlotNumber - 1));
        var slot = keyHash > 0 ? slotPositive : halfSlotNumber + slotPositive;
        return (short) slot;
    }

    /**
     * @param key the key
     * @return the SlotWithKeyHash containing key hash information
     */
    public SlotWithKeyHash slot(String key) {
        return slot(key, slotNumber);
    }

    // for mock test
    private ByPassGetSet byPassGetSet;

    /** Sets the in-memory bypass get/set helper used for mock tests. Test only. */
    @TestOnly
    public void setByPassGetSet(ByPassGetSet byPassGetSet) {
        this.byPassGetSet = byPassGetSet;
    }

    /**
     * Whether the storage access is bypassed by an in-memory mock. The slots are not touched then,
     * so the slot ownership rules do not apply.
     *
     * @return true when the command reads and writes the in-memory bypass instead of the slots
     */
    protected boolean isByPassGetSet() {
        return byPassGetSet != null;
    }

    /**
     * Gets expiration time for a key in milliseconds since epoch.
     *
     * @param slotWithKeyHash the precomputed slot and hash information
     * @return the expiration time, or null if no expiration set
     */
    public Long getExpireAt(SlotWithKeyHash slotWithKeyHash) {
        if (byPassGetSet != null) {
            var cv = getCv(slotWithKeyHash);
            if (cv == null) {
                return null;
            }
            return cv.getExpireAt();
        } else {
            var slot = slotWithKeyHash.slot();
            var oneSlot = localPersist.oneSlot(slot);
            return oneSlot.getExpireAt(slotWithKeyHash.rawKey, slotWithKeyHash.bucketIndex, slotWithKeyHash.keyHash);
        }
    }

    /**
     * Gets the short type byte of a key without reading the whole value.
     *
     * @param slotWithKeyHash the precomputed slot and hash information
     * @return the short type byte, see {@link io.velo.persist.KeyLoader#transferToShortType(int)},
     * or -1 if the key does not exist
     */
    public byte getShortType(SlotWithKeyHash slotWithKeyHash) {
        if (byPassGetSet != null) {
            var cv = getCv(slotWithKeyHash);
            if (cv == null) {
                return -1;
            }
            var spType = cv.getDictSeqOrSpType();
            return KeyLoader.transferToShortType(spType);
        } else {
            var slot = slotWithKeyHash.slot();
            var oneSlot = localPersist.oneSlot(slot);
            return oneSlot.getShortType(slotWithKeyHash.rawKey, slotWithKeyHash.bucketIndex, slotWithKeyHash.keyHash);
        }
    }

    /**
     * Gets the CompressedValue for a key and precomputed slot and hash information.
     *
     * @param s the precomputed slot and hash information
     * @return the CompressedValue, or null if expired or not found
     * @throws DictMissingException if the compression dictionary is missing
     */
    public CompressedValue getCv(SlotWithKeyHash s) {
        return getCv(s, true);
    }

    /**
     * Gets the CompressedValue for a key, optionally deferring big-string file loading.
     * When {@code loadBigString} is false, a big-string key is returned as its 12-byte pointer header
     * (whose real type can be inspected via {@link CompressedValue#getRealDictSeqOrSpType()}) without
     * reading the big-string file from disk or LRU cache.
     *
     * @param s             the precomputed slot and hash information
     * @param loadBigString whether to eagerly load the external big-string file body
     * @return the CompressedValue, or null if expired or not found
     */
    public CompressedValue getCv(SlotWithKeyHash s, boolean loadBigString) {
        var key = s.rawKey();
        var slot = s.slot();

        OneSlot.BufOrCompressedValue bufOrCompressedValue;
        if (byPassGetSet != null) {
            bufOrCompressedValue = byPassGetSet.getBuf(slot, key, s.bucketIndex, s.keyHash);
        } else {
            var oneSlot = localPersist.oneSlot(slot);
            if (!oneSlot.isCanRead() && !isXGroup) {
                throw new CannotReadException();
            }
            bufOrCompressedValue = oneSlot.get(key, s.bucketIndex, s.keyHash);
        }

        if (bufOrCompressedValue == null) {
            return null;
        }

        var cv = bufOrCompressedValue.cv() != null ? bufOrCompressedValue.cv() :
                CompressedValue.decode(bufOrCompressedValue.buf(), Wal.keyBytes(key), s.keyHash());
        if (cv.isExpired()) {
            return null;
        }

        if (loadBigString) {
            loadBigStringBody(cv, s);
        }

        return cv;
    }

    /**
     * Hydrates an external big-string pointer {@link CompressedValue} by loading its file bytes
     * and restoring its real dict seq / special type marker. No-op when {@code cv.isBigString()} is false.
     *
     * @param cv the compressed value to hydrate
     * @param s  the precomputed slot and hash information
     */
    public void loadBigStringBody(CompressedValue cv, SlotWithKeyHash s) {
        if (!cv.isBigString()) {
            return;
        }

        var oneSlot = localPersist.oneSlot(s.slot());

        var buffer = ByteBuffer.wrap(cv.getCompressedData());
        var uuid = buffer.getLong();
        var realDictSeq = buffer.getInt();

        var bigStringBytes = oneSlot.getBigStringFiles().getBigStringBytes(uuid, s.bucketIndex, s.keyHash, true);
        if (bigStringBytes == null) {
            throw new BigStringFileMissingException("data inconsistency: big string file missing for key=" + s.rawKey());
        }

        cv.setCompressedData(bigStringBytes);
        cv.setDictSeqOrSpType(realDictSeq);
    }

    /**
     * Gets the type marker of a key reading only the encoded header — no value payload copy,
     * no decompression, and no big-string body load.
     *
     * @param s the precomputed slot and hash information
     * @return the dict seq or sp type, or null if the key does not exist or is expired
     */
    public Integer getCvSpTypeOnly(SlotWithKeyHash s) {
        var key = s.rawKey();
        var slot = s.slot();

        OneSlot.BufOrCompressedValue bufOrCompressedValue;
        if (byPassGetSet != null) {
            bufOrCompressedValue = byPassGetSet.getBuf(slot, key, s.bucketIndex, s.keyHash);
        } else {
            var oneSlot = localPersist.oneSlot(slot);
            if (!oneSlot.isCanRead() && !isXGroup) {
                throw new CannotReadException();
            }
            bufOrCompressedValue = oneSlot.get(key, s.bucketIndex, s.keyHash);
        }

        if (bufOrCompressedValue == null) {
            return null;
        }

        if (bufOrCompressedValue.cv() != null) {
            var cv = bufOrCompressedValue.cv();
            if (cv.isExpired()) {
                return null;
            }
            return cv.getDictSeqOrSpType();
        }

        var buf = bufOrCompressedValue.buf();
        var expireAt = CompressedValue.onlyReadExpireAt(buf);
        if (expireAt != CompressedValue.NO_EXPIRE && expireAt < System.currentTimeMillis()) {
            return null;
        }
        return CompressedValue.onlyReadSpType(buf);
    }

    @TestOnly
    byte[] getValueBytesByCv(CompressedValue cv) {
        return getValueBytesByCv(cv, null);
    }

    /**
     * Gets value bytes from a CompressedValue.
     *
     * @param cv              the CompressedValue to decompress
     * @param slotWithKeyHash the precomputed slot and hash information
     * @return the decompressed value bytes
     * @throws DictMissingException if the compression dictionary is missing
     */
    public byte[] getValueBytesByCv(CompressedValue cv, SlotWithKeyHash slotWithKeyHash) {
        if (cv.isBigString()) {
            loadBigStringBody(cv, slotWithKeyHash);
        }
        if (cv.isTypeNumber()) {
            return String.valueOf(cv.numberValue()).getBytes();
        }

        if (cv.isCompressed()) {
            Dict dict = null;
            if (cv.isUseDict()) {
                var dictSeqOrSpType = cv.getDictSeqOrSpType();
                if (dictSeqOrSpType == Dict.SELF_ZSTD_DICT_SEQ) {
                    dict = Dict.SELF_ZSTD_DICT;
                } else {
                    dict = dictMap.getDictBySeq(dictSeqOrSpType);
                    if (dict == null) {
                        throw new DictMissingException("Dict not found, dict seq=" + dictSeqOrSpType);
                    }
                }
            }

            var beginT = System.nanoTime();
            var decompressed = cv.decompress(dict);
            var costT = System.nanoTime() - beginT;

            // stats
            var activeCompressStats = slotWithKeyHash != null ? compressStatsForSlot(slotWithKeyHash.slot()) : compressStats;
            activeCompressStats.decompressedCount++;
            activeCompressStats.decompressedCostTimeTotalNs += costT;

            if (slotWithKeyHash != null && byPassGetSet == null) {
                localPersist.oneSlot(slotWithKeyHash.slot).monitorBigKeyByValueLength(slotWithKeyHash.rawKey, decompressed.length);
            }
            return decompressed;
        } else {
            var compressedData = cv.getCompressedData();
            if (slotWithKeyHash != null && byPassGetSet == null) {
                localPersist.oneSlot(slotWithKeyHash.slot).monitorBigKeyByValueLength(slotWithKeyHash.rawKey, compressedData.length);
            }
            return compressedData;
        }
    }

    /**
     * Gets value bytes from a key.
     *
     * @param slotWithKeyHash the precomputed slot and hash information
     * @return the value bytes, or null if not found
     */
    public byte[] get(SlotWithKeyHash slotWithKeyHash) {
        return get(slotWithKeyHash, false);
    }

    private static boolean contain(Integer[] expectSpTypeArray, int spType) {
        for (var expectSpType : expectSpTypeArray) {
            if (expectSpType == spType) {
                return true;
            }
        }
        return false;
    }

    /**
     * @param slotWithKeyHash the precomputed slot and hash information
     * @param expectTypeString whether to expect the CompressedValue to be a string type or ignore
     * @param expectSpTypeArray the expected CompressedValue special type array
     * @return the value bytes, or null if not found
     */
    public byte[] get(SlotWithKeyHash slotWithKeyHash, boolean expectTypeString, Integer... expectSpTypeArray) {
        var cv = getCv(slotWithKeyHash);
        if (cv == null) {
            return null;
        }
        if (expectTypeString && !cv.isTypeString()) {
            throw new TypeMismatchException("Expect type string, but got sp type=" + cv.getDictSeqOrSpType());
        }
        if (expectSpTypeArray.length > 0 && !contain(expectSpTypeArray, cv.getDictSeqOrSpType())) {
            throw new TypeMismatchException("Expect sp type array=" + Arrays.toString(expectSpTypeArray) + ", but got sp type=" + cv.getDictSeqOrSpType());
        }
        return getValueBytesByCv(cv, slotWithKeyHash);
    }

    /**
     * @param value the number value
     * @param slotWithKeyHashReuse the precomputed slot and hash information
     */
    public void setNumber(Number value, SlotWithKeyHash slotWithKeyHashReuse) {
        setNumber(value, slotWithKeyHashReuse, CompressedValue.NO_EXPIRE);
    }

    /**
     * @param value the number value
     * @param slotWithKeyHashReuse the precomputed slot and hash information
     * @param expireAt the expiration time
     */
    public void setNumber(Number value, SlotWithKeyHash slotWithKeyHashReuse, long expireAt) {
        if (value instanceof Byte) {
            byte byteValue = value.byteValue();
            var newValueBytes = new byte[1];
            newValueBytes[0] = byteValue;
            set(newValueBytes, slotWithKeyHashReuse, CompressedValue.SP_TYPE_NUM_BYTE, expireAt);
        } else if (value instanceof Short) {
            short shortValue = value.shortValue();
            if (shortValue <= Byte.MAX_VALUE && shortValue >= Byte.MIN_VALUE) {
                var newValueBytes = new byte[1];
                newValueBytes[0] = (byte) shortValue;
                set(newValueBytes, slotWithKeyHashReuse, CompressedValue.SP_TYPE_NUM_BYTE, expireAt);
            } else {
                var newValueBytes = new byte[2];
                ByteBuffer.wrap(newValueBytes).putShort(shortValue);
                set(newValueBytes, slotWithKeyHashReuse, CompressedValue.SP_TYPE_NUM_SHORT, expireAt);
            }
        } else if (value instanceof Integer) {
            int intValue = value.intValue();
            if (intValue <= Byte.MAX_VALUE && intValue >= Byte.MIN_VALUE) {
                var newValueBytes = new byte[1];
                newValueBytes[0] = (byte) intValue;
                set(newValueBytes, slotWithKeyHashReuse, CompressedValue.SP_TYPE_NUM_BYTE, expireAt);
            } else if (intValue <= Short.MAX_VALUE && intValue >= Short.MIN_VALUE) {
                var newValueBytes = new byte[2];
                ByteBuffer.wrap(newValueBytes).putShort((short) intValue);
                set(newValueBytes, slotWithKeyHashReuse, CompressedValue.SP_TYPE_NUM_SHORT, expireAt);
            } else {
                var newValueBytes = new byte[4];
                ByteBuffer.wrap(newValueBytes).putInt(intValue);
                set(newValueBytes, slotWithKeyHashReuse, CompressedValue.SP_TYPE_NUM_INT, expireAt);
            }
        } else if (value instanceof Long) {
            long longValue = value.longValue();
            if (longValue <= Byte.MAX_VALUE && longValue >= Byte.MIN_VALUE) {
                var newValueBytes = new byte[1];
                newValueBytes[0] = (byte) longValue;
                set(newValueBytes, slotWithKeyHashReuse, CompressedValue.SP_TYPE_NUM_BYTE, expireAt);
            } else if (longValue <= Short.MAX_VALUE && longValue >= Short.MIN_VALUE) {
                var newValueBytes = new byte[2];
                ByteBuffer.wrap(newValueBytes).putShort((short) longValue);
                set(newValueBytes, slotWithKeyHashReuse, CompressedValue.SP_TYPE_NUM_SHORT, expireAt);
            } else if (longValue <= Integer.MAX_VALUE && longValue >= Integer.MIN_VALUE) {
                var newValueBytes = new byte[4];
                ByteBuffer.wrap(newValueBytes).putInt((int) longValue);
                set(newValueBytes, slotWithKeyHashReuse, CompressedValue.SP_TYPE_NUM_INT, expireAt);
            } else {
                var newValueBytes = new byte[8];
                ByteBuffer.wrap(newValueBytes).putLong(longValue);
                set(newValueBytes, slotWithKeyHashReuse, CompressedValue.SP_TYPE_NUM_LONG, expireAt);
            }
        } else if (value instanceof Double) {
            double doubleValue = value.doubleValue();
            var newValueBytes = new byte[8];
            ByteBuffer.wrap(newValueBytes).putDouble(doubleValue);
            set(newValueBytes, slotWithKeyHashReuse, CompressedValue.SP_TYPE_NUM_DOUBLE, expireAt);
        } else {
            throw new IllegalArgumentException("Not support number type=" + value.getClass());
        }
    }

    /**
     * Stores a CompressedValue in the persistence layer.
     *
     * @param cv              the CompressedValue to store
     * @param slotWithKeyHash the precomputed slot and hash information
     */
    public void setCv(CompressedValue cv, @NotNull SlotWithKeyHash slotWithKeyHash) {
        if (cv.isTypeNumber()) {
            setNumber(cv.numberValue(), slotWithKeyHash, cv.getExpireAt());
        } else {
            // update to new seq
            cv.setSeq(snowFlakeForSlot(slotWithKeyHash.slot()).nextId());
            // update key hash
            cv.setKeyHash(slotWithKeyHash.keyHash());

            if (cv.isCompressed()) {
                // set cv directly if the value is already compressed
                var slot = slotWithKeyHash.slot();

                putToOneSlot(slot, slotWithKeyHash, cv);

                var indexHandlerPool = localPersist.getIndexHandlerPool();
                if (indexHandlerPool != null) {
                    var shortType = KeyLoader.transferToShortType(cv.getDictSeqOrSpType());
                    // compressed / uncompressed length only uses 24 bits
                    var valueLengthHigh24WithShortTypeLow8 = cv.getUncompressedLength() << 8 | shortType;
                    indexHandlerPool.getKeyAnalysisHandler().addKey(slotWithKeyHash.rawKey, valueLengthHigh24WithShortTypeLow8);
                }
            } else {
                // check if the value needs do compression
                set(cv.getCompressedData(), slotWithKeyHash, 0, cv.getExpireAt());
            }
        }
    }

    /**
     * Sets a key to the given value bytes with no dictionary and no expiration. Test only.
     *
     * @param key        the key
     * @param valueBytes the value bytes
     */
    @TestOnly
    public void set(String key, byte[] valueBytes) {
        set(valueBytes, slot(key, slotNumber), CompressedValue.NULL_DICT_SEQ, CompressedValue.NO_EXPIRE);
    }

    /**
     * @param valueBytes the value bytes
     * @param slotWithKeyHashReuse the precomputed slot and hash information
     */
    public void set(byte[] valueBytes, @NotNull SlotWithKeyHash slotWithKeyHashReuse) {
        set(valueBytes, slotWithKeyHashReuse, CompressedValue.NULL_DICT_SEQ, CompressedValue.NO_EXPIRE);
    }

    /**
     * @param valueBytes the value bytes
     * @param slotWithKeyHash the precomputed slot and hash information
     * @param spType the CompressedValue special type
     */
    public void set(byte[] valueBytes, @NotNull SlotWithKeyHash slotWithKeyHash, int spType) {
        set(valueBytes, slotWithKeyHash, spType, CompressedValue.NO_EXPIRE);
    }

    private static final int MAX_LONG_VALUE_IN_BYTES_LENGTH = String.valueOf(Long.MAX_VALUE).length();

    /**
     * @param valueBytes the value bytes
     * @param slotWithKeyHash the precomputed slot and hash information
     * @param spType the CompressedValue special type
     * @param expireAt the expiration time
     */
    public void set(byte[] valueBytes, @NotNull SlotWithKeyHash slotWithKeyHash, int spType, long expireAt) {
        set(valueBytes, slotWithKeyHash, spType, expireAt, false);
    }

    /**
     * @param valueBytes the value bytes
     * @param slotWithKeyHash the precomputed slot and hash information
     * @param spType the CompressedValue special type
     * @param expireAt the expiration time
     * @param ignoreReadonly when true, bypass the slot readonly gate (for replication applies writing to a
     *                       readonly slave/migrating slot)
     */
    public void set(byte[] valueBytes, @NotNull SlotWithKeyHash slotWithKeyHash, int spType, long expireAt, boolean ignoreReadonly) {
        var key = slotWithKeyHash.rawKey;
        var slot = slotWithKeyHash.slot;
        var workerHandler = workerHandlerForSlot(slot);
        var activeSnowFlake = workerHandler != null && workerHandler.snowFlake != null ? workerHandler.snowFlake : snowFlake;
        var activeCompressStats = workerHandler != null && workerHandler.compressStats != null ? workerHandler.compressStats : compressStats;
        var activeTrainSampleJob = workerHandler != null && workerHandler.trainSampleJob != null ? workerHandler.trainSampleJob : trainSampleJob;
        var activeSampleToTrainList = workerHandler != null ? workerHandler.sampleToTrainList : sampleToTrainList;
        var activeTrainSampleListMaxSize = workerHandler != null ? workerHandler.trainSampleListMaxSize : trainSampleListMaxSize;

        if (bigStringNoMemoryCopy != null) {
            var oneSlot = localPersist.oneSlot(slot);
            var seq = activeSnowFlake.nextId();
            var bigStringUuid = activeSnowFlake.nextId();

            var cvAsBigString = new CompressedValue();
            cvAsBigString.setSeq(seq);
            cvAsBigString.setKeyHash(slotWithKeyHash.keyHash);
            cvAsBigString.setExpireAt(expireAt);
            cvAsBigString.setDictSeqOrSpType(CompressedValue.SP_TYPE_BIG_STRING);

            if (bigStringNoMemoryCopy.length <= ConfForGlobal.bigStringNoCompressMinSize) {
                // can do compress
                activeCompressStats.totalInputLength += bigStringNoMemoryCopy.length;
                var beginT = System.nanoTime();
                var cr = CompressedValue.compress(valueBytes, bigStringNoMemoryCopy.offset, bigStringNoMemoryCopy.length, Dict.SELF_ZSTD_DICT);
                var costT = (System.nanoTime() - beginT) / 1000;

                // stats
                activeCompressStats.compressedCount++;
                activeCompressStats.compressedTotalLength += cr.data().length;
                activeCompressStats.compressedCostTimeTotalUs += costT;

                var isWriteOk = oneSlot.getBigStringFiles().writeBigStringBytes(bigStringUuid, slotWithKeyHash.bucketIndex, slotWithKeyHash.keyHash, cr.data());
                if (!isWriteOk) {
                    throw new RuntimeException("Write big string file error, uuid=" + bigStringUuid + ", key=" + key);
                }

                cvAsBigString.setCompressedDataAsBigString(bigStringUuid, cr.isCompressed() ? Dict.SELF_ZSTD_DICT_SEQ : CompressedValue.NULL_DICT_SEQ);
            } else {
                // do not compress
                activeCompressStats.totalInputLength += bigStringNoMemoryCopy.length;
                activeCompressStats.rawCount++;
                var isWriteOk = oneSlot.getBigStringFiles().writeBigStringBytes(bigStringUuid, slotWithKeyHash.bucketIndex, slotWithKeyHash.keyHash,
                        valueBytes, bigStringNoMemoryCopy.offset, bigStringNoMemoryCopy.length);
                if (!isWriteOk) {
                    throw new RuntimeException("Write big string file error, uuid=" + bigStringUuid + ", key=" + key);
                }

                cvAsBigString.setCompressedDataAsBigString(bigStringUuid, CompressedValue.NULL_DICT_SEQ);
            }

            // Big-string file is already written above; OneSlot.put detects cv.isBigString() and appends BIG_STRING_REF.
            oneSlot.put(key, slotWithKeyHash.bucketIndex, cvAsBigString);
            SocketInspector.updateLastSetSeq(socket, cvAsBigString.getSeq(), slot);
            updateLastSetLsnIfPresent(oneSlot, slot);

            if (byPassGetSet == null) {
                oneSlot.monitorBigKeyByValueLength(slotWithKeyHash.rawKey, bigStringNoMemoryCopy.length);
            }

            return;
        }

        // prefer store as a number type
        boolean isTypeNumber = CompressedValue.isTypeNumber(spType);
        if (valueBytes.length <= MAX_LONG_VALUE_IN_BYTES_LENGTH && !isTypeNumber) {
            var value = new String(valueBytes);

            // check if the value is a number
            long longValue;
            try {
                longValue = Long.parseLong(value);
                setNumber(longValue, slotWithKeyHash, expireAt);
                return;
            } catch (NumberFormatException ignore) {
            }

            double doubleValue;
            try {
                doubleValue = Double.parseDouble(value);
                setNumber(doubleValue, slotWithKeyHash, expireAt);
                return;
            } catch (NumberFormatException ignore) {
            }
        }

        activeCompressStats.totalInputLength += valueBytes.length;

        var preferDoCompress = valueBytes.length >= DictMap.TO_COMPRESS_MIN_DATA_LENGTH && valueBytes.length <= ConfForGlobal.bigStringNoCompressMinSize;
        var preferDoCompressUseSelfDict = valueBytes.length >= DictMap.TO_COMPRESS_USE_SELF_DICT_MIN_DATA_LENGTH;

        Dict dict = null;
        boolean isTypeString = CompressedValue.isTypeString(spType);
        if (isTypeString && ConfForGlobal.isValueSetUseCompression && preferDoCompress) {
            // use trained dict if key prefix or suffix match
            var keyPrefixOrSuffix = TrainSampleJob.keyPrefixOrSuffixGroup(key);
            dict = dictMap.getDict(keyPrefixOrSuffix);

            if (dict == null && preferDoCompressUseSelfDict) {
                // use self dict
                dict = Dict.SELF_ZSTD_DICT;
            }
        }

        var seq = activeSnowFlake.nextId();
        if (ConfForGlobal.isValueSetUseCompression && preferDoCompress && dict != null) {
            var beginT = System.nanoTime();
            // dict may be null
            var cr = CompressedValue.compress(valueBytes, dict);
            var costT = (System.nanoTime() - beginT) / 1000;

            var cv = new CompressedValue();
            cv.setSeq(seq);
            cv.setKeyHash(slotWithKeyHash.keyHash);
            cv.setExpireAt(expireAt);
            cv.setDictSeqOrSpType(cr.isCompressed() ? dict.getSeq() : CompressedValue.NULL_DICT_SEQ);
            cv.setCompressedData(cr.data());

            putToOneSlot(slot, slotWithKeyHash, cv, ignoreReadonly);

            // stats
            activeCompressStats.compressedCount++;
            activeCompressStats.compressedTotalLength += cv.getCompressedLength();
            activeCompressStats.compressedCostTimeTotalUs += costT;

            if (ConfForGlobal.isOnDynTrainDictForCompression) {
                if (dict == Dict.SELF_ZSTD_DICT) {
                    // add to the train sample list
                    if (activeSampleToTrainList.size() < activeTrainSampleListMaxSize) {
                        var kv = new TrainSampleJob.TrainSampleKV(key, null, cv.getSeq(), valueBytes);
                        activeSampleToTrainList.add(kv);
                    } else {
                        // no async train, latency sensitive
                        activeTrainSampleJob.resetSampleToTrainList(activeSampleToTrainList);
                        handleTrainSampleResult(activeTrainSampleJob.train(), activeSampleToTrainList);
                    }
                }
            }
        } else {
            var cvRaw = new CompressedValue();
            cvRaw.setSeq(seq);
            cvRaw.setKeyHash(slotWithKeyHash.keyHash);
            cvRaw.setExpireAt(expireAt);
            cvRaw.setDictSeqOrSpType(spType);
            cvRaw.setCompressedData(valueBytes);

            putToOneSlot(slot, slotWithKeyHash, cvRaw, ignoreReadonly);

            if (ConfForGlobal.isValueSetUseCompression && ConfForGlobal.isOnDynTrainDictForCompression) {
                // add to the train sample list
                if (activeSampleToTrainList.size() < activeTrainSampleListMaxSize) {
                    if (preferDoCompress) {
                        var kv = new TrainSampleJob.TrainSampleKV(key, null, cvRaw.getSeq(), valueBytes);
                        activeSampleToTrainList.add(kv);
                    }
                } else {
                    // no async train, latency sensitive
                    activeTrainSampleJob.resetSampleToTrainList(activeSampleToTrainList);
                    handleTrainSampleResult(activeTrainSampleJob.train(), activeSampleToTrainList);
                }
            }

            // stats — tracked unconditionally, not gated behind the training flag
            activeCompressStats.rawCount++;
        }

        var indexHandlerPool = localPersist.getIndexHandlerPool();
        if (indexHandlerPool != null) {
            var shortType = KeyLoader.transferToShortType(spType);
            var valueLengthHigh24WithShortTypeLow8 = valueBytes.length << 8 | shortType;
            indexHandlerPool.getKeyAnalysisHandler().addKey(key, valueLengthHigh24WithShortTypeLow8);
        }

        if (slotWithKeyHash != null && byPassGetSet == null) {
            localPersist.oneSlot(slotWithKeyHash.slot).monitorBigKeyByValueLength(slotWithKeyHash.rawKey, valueBytes.length);
        }

        SocketInspector.updateLastSetSeq(socket, seq, slot);
    }

    /**
     * @param slot the target slot number
     * @param slotWithKeyHash the precomputed slot and hash information
     * @param cv the CompressedValue to store
     */
    protected void putToOneSlot(short slot, @NotNull SlotWithKeyHash slotWithKeyHash, CompressedValue cv) {
        putToOneSlot(slot, slotWithKeyHash, cv, false);
    }

    /**
     * @param ignoreReadonly when true, bypass the slot readonly gate (used by replication applies that
     *                       write to a readonly slave/migrating slot, e.g. big-string exists-phase bookkeeping)
     */
    protected void putToOneSlot(short slot, @NotNull SlotWithKeyHash slotWithKeyHash, CompressedValue cv, boolean ignoreReadonly) {
        if (byPassGetSet != null) {
            byPassGetSet.put(slot, slotWithKeyHash.rawKey, slotWithKeyHash.bucketIndex, cv);
        } else {
            var oneSlot = localPersist.oneSlot(slot);
            if ((oneSlot.isReadonly() || localPersist.isRoleTransitionWriteFenced()) && !ignoreReadonly) {
                throw new ReadonlyException();
            }
            oneSlot.put(slotWithKeyHash.rawKey, slotWithKeyHash.bucketIndex, cv, false, ignoreReadonly);
            updateLastSetLsnIfPresent(oneSlot, slot);
        }
    }

    private void updateLastSetLsnIfPresent(@NotNull OneSlot oneSlot, short slot) {
        var seqBinlog = oneSlot.getSeqBinlog();
        if (seqBinlog != null && oneSlot.getDynConfig() != null && oneSlot.getDynConfig().isBinlogOn()) {
            SocketInspector.updateLastSetLsn(socket, seqBinlog.headLsn(), slot);
        }
    }

    /**
     * Removes a key from the persistence layer.
     *
     * @param slotWithKeyHash the precomputed slot and hash information
     * @return true if the key was found and removed
     */
    public boolean remove(SlotWithKeyHash slotWithKeyHash) {
        if (byPassGetSet != null) {
            return byPassGetSet.remove(slotWithKeyHash.slot, slotWithKeyHash.rawKey);
        }

        var oneSlot = localPersist.oneSlot(slotWithKeyHash.slot);
        if (oneSlot.isReadonly() || localPersist.isRoleTransitionWriteFenced()) {
            throw new ReadonlyException();
        }
        var removed = oneSlot.remove(slotWithKeyHash.rawKey, slotWithKeyHash.bucketIndex, slotWithKeyHash.keyHash);
        if (removed) {
            updateLastSetLsnIfPresent(oneSlot, slotWithKeyHash.slot);
        }
        return removed;
    }

    /**
     * Schedules a key for delayed removal (asynchronous deletion).
     *
     * @param slotWithKeyHash the precomputed slot and hash information
     */
    public void removeDelay(SlotWithKeyHash slotWithKeyHash) {
        if (byPassGetSet != null) {
            byPassGetSet.remove(slotWithKeyHash.slot, slotWithKeyHash.rawKey);
            return;
        }

        var oneSlot = localPersist.oneSlot(slotWithKeyHash.slot);
        if (oneSlot.isReadonly() || localPersist.isRoleTransitionWriteFenced()) {
            throw new ReadonlyException();
        }
        oneSlot.removeDelay(slotWithKeyHash.rawKey, slotWithKeyHash.bucketIndex, slotWithKeyHash.keyHash);
        updateLastSetLsnIfPresent(oneSlot, slotWithKeyHash.slot);
    }

    /**
     * Checks if a key exists in the persistence layer.
     *
     * @param slotWithKeyHash the precomputed slot and hash information
     * @return true if the key exists and is not expired
     */
    public boolean exists(SlotWithKeyHash slotWithKeyHash) {
        if (byPassGetSet != null) {
            var bufOrCompressedValue = byPassGetSet.getBuf(slotWithKeyHash.slot, slotWithKeyHash.rawKey,
                    slotWithKeyHash.bucketIndex, slotWithKeyHash.keyHash);
            return bufOrCompressedValue != null;
        }

        var oneSlot = localPersist.oneSlot(slotWithKeyHash.slot);
        if (!oneSlot.isCanRead() && !isXGroup) {
            throw new CannotReadException();
        }
        return oneSlot.exists(slotWithKeyHash.rawKey, slotWithKeyHash.bucketIndex, slotWithKeyHash.keyHash);
    }

    @VisibleForTesting
    void handleTrainSampleResult(TrainSampleJob.TrainSampleResult trainSampleResult) {
        handleTrainSampleResult(trainSampleResult, sampleToTrainList);
    }

    private void handleTrainSampleResult(TrainSampleJob.TrainSampleResult trainSampleResult,
                                         List<TrainSampleJob.TrainSampleKV> targetSampleToTrainList) {
        if (trainSampleResult == null) {
            return;
        }

        var trainSampleCacheDict = trainSampleResult.cacheDict();
        if (!trainSampleCacheDict.isEmpty()) {
            // train success, set dict in this worker
            for (var entry : trainSampleCacheDict.entrySet()) {
                var keyPrefix = entry.getKey();
                var dict = entry.getValue();
                dictMap.putDict(keyPrefix, dict);
            }
        }

        var removedSampleKVSeqList = trainSampleResult.removedSampleKVSeqList();
        if (!removedSampleKVSeqList.isEmpty()) {
            // remove sample already trained
            var removedSeqSet = new HashSet<>(removedSampleKVSeqList);
            targetSampleToTrainList.removeIf(kv -> removedSeqSet.contains(kv.seq()));
        }
    }

    /**
     * Runs {@code action} on the client socket's ActiveJ reactor when invoked from another thread,
     * or runs it inline when already on that reactor (or when {@code socket} is not a {@link TcpSocket}).
     *
     * @param action runnable to execute on the socket reactor
     */
    protected void runOnSocketReactor(@NotNull Runnable action) {
        if (socket instanceof TcpSocket tcpSocket) {
            var reactor = tcpSocket.getReactor();
            if (reactor != null && reactor != Reactor.getCurrentReactorOrNull()) {
                reactor.execute(action);
                return;
            }
        }
        action.run();
    }
}
