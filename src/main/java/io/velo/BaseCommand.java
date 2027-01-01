package io.velo;

import java.util.ArrayList;
import java.util.List;

import com.github.luben.zstd.Zstd;
import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.net.socket.tcp.TcpSocket;
import io.activej.reactor.Reactor;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.util.JedisClusterCRC16;

import io.velo.acl.AclUsers;
import io.velo.acl.U;
import io.velo.command.AGroup;
import io.velo.command.XGroup;
import io.velo.decode.BigStringNoMemoryCopy;
import io.velo.decode.Request;
import io.velo.mock.ByPassGetSet;
import io.velo.persist.CannotReadException;
import io.velo.persist.KeyLoader;
import io.velo.persist.LocalPersist;
import io.velo.persist.OneSlot;
import io.velo.persist.Wal;
import io.velo.repl.cluster.MultiShard;
import io.velo.reply.CommandResult;
import io.velo.reply.Reply;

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

        /**
         * Creates a key index range matcher.
         *
         * @param from start index (inclusive)
         * @param to   end index (inclusive), or {@code -1} for unbounded
         * @param step index stride between keys
         */
        public FromToKeyIndex(int from, int to, int step) {
            this.from = from;
            this.to = to;
            this.step = step;
        }

        /**
         * Checks whether the given argument index holds a key.
         *
         * @param i the argument index
         * @return true if index {@code i} holds a key
         */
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

    /**
     * Checks whether this command is an XGroup instance.
     * <p>
     * Public, not {@code @TestOnly}: the static hand-off helpers in {@code io.velo.command} and
     * {@code MyRDBVisitorEventListener} are not {@code BaseCommand} subclasses, so JLS 6.6.2 forbids
     * {@code baseCommand.<protected member>} there.
     *
     * @return whether this command is an XGroup instance
     */
    public boolean isXGroup() {
        return isXGroup;
    }

    /**
     * Sets the command string. Test only.
     *
     * @param cmd the command string
     */
    @TestOnly
    public void setCmd(String cmd) {
        this.cmd = cmd;
    }

    /**
     * Sets the data array. Test only.
     *
     * @param data the command data array
     */
    @TestOnly
    public void setData(byte[][] data) {
        this.data = data;
    }

    /**
     * Sets the network socket. Test only.
     *
     * @param socket the TCP socket connection
     */
    @TestOnly
    public void setSocket(ITcpSocket socket) {
        this.socket = socket;
    }

    /**
     * The request this command is producing the reply for, or {@code null} when there is none (a spec
     * driving {@code execute}, or a command built through the 1-arg {@code init}). Write attributions are
     * recorded on it; see {@link #recordWrite(short, long)}.
     */
    protected @Nullable Request request;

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
        this.request = request;
        this.slotWithKeyHashListParsed = request.getSlotWithKeyHashList();
        this.isCrossRequestWorker = request.isCrossRequestWorker();
        this.bigStringNoMemoryCopy = request.getBigStringNoMemoryCopy();
    }

    /**
     * Resets command context for single-slot GET/SET shortcuts without materializing a 1-element
     * {@code ArrayList} on the request.
     *
     * @param cmd     the command string received from the client
     * @param data    the data array received from the client including command
     * @param socket  the TCP socket connection to the client
     * @param request the request object
     */
    public void resetContextForSingleSlotShortcut(String cmd, byte[][] data, ITcpSocket socket, Request request) {
        this.cmd = cmd;
        this.data = data;
        this.socket = socket;
        this.request = request;
        this.slotWithKeyHashListParsed = null;
        this.isCrossRequestWorker = request.isCrossRequestWorker();
        this.bigStringNoMemoryCopy = request.getBigStringNoMemoryCopy();
    }

    /**
     * Records one write attribution on the attached request, so the net worker can attribute the write to
     * the client's {@code WAIT} table. A no-op when no request is attached (a spec, or a 1-arg
     * {@code init}). Must be called <b>before</b> the reply it belongs to completes: the completion is the
     * happens-before edge through which the net worker reads the attributions.
     *
     * @param slot the slot that was written
     * @param lsn  the binlog head LSN after the write
     */
    public void recordWrite(short slot, long lsn) {
        if (request == null) {
            return;
        }
        request.recordWrite(slot, lsn);
    }

    /**
     * Attaches a request for a spec, so write attributions are observable without a net worker.
     *
     * @param request the request to attach, or null to detach
     */
    @TestOnly
    public void attachRequestForTest(@Nullable Request request) {
        this.request = request;
    }

    /**
     * Creates a new command with the given parsed request context.
     *
     * @param cmd    the command string received from the client
     * @param data   the data array received from the client including command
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

    /**
     * Returns the ACL user for this command's socket.
     *
     * @return the ACL user for this command's socket
     */
    protected @Nullable U getAuthU() {
        return getAuthU(socket);
    }

    /** The Zstd dictionary map singleton. */
    protected final DictMap dictMap = DictMap.getInstance();

    /**
     * Returns the Zstd dictionary map singleton.
     *
     * @return the Zstd dictionary map singleton
     */
    @TestOnly
    public DictMap getDictMap() {
        return dictMap;
    }

    /** The request handler that owns this command. */
    protected RequestHandler requestHandler;

    /**
     * Sets the request handler. Test only.
     *
     * @param requestHandler the request handler to bind
     */
    @TestOnly
    public void setRequestHandler(RequestHandler requestHandler) {
        this.requestHandler = requestHandler;
    }

    /** The worker id this command is bound to. */
    protected byte workerId;
    /** The total number of slot workers. */
    protected byte slotWorkers;

    /**
     * Returns the configured slot count.
     * <p>
     * Not {@code @TestOnly}: {@code MyRDBVisitorEventListener} is not a {@code BaseCommand} and must
     * read this to replace its {@code lGroup.slot(...)} calls once the command fields are gone.
     *
     * @return the slot number
     */
    public short getSlotNumber() {
        return slotNumber;
    }

    /** The total number of slots for sharding. */
    protected short slotNumber;
    /** The compress statistics collector. */
    protected CompressStats compressStats;

    /** The max size of the train sample list before triggering dictionary training. */
    protected int trainSampleListMaxSize = 1000;

    /**
     * Sets the snowflake id generator. Test only.
     *
     * @param snowFlake the snowflake id generator
     */
    @TestOnly
    public void setSnowFlake(SnowFlake snowFlake) {
        this.snowFlake = snowFlake;
        this.servicesSnapshotCache = null;
    }

    /** The snowflake id generator for sequence numbers. */
    protected SnowFlake snowFlake;
    /** The job that trains Zstd dictionaries from samples. */
    protected TrainSampleJob trainSampleJob;
    /** The collected key-value samples used for dictionary training. */
    protected List<TrainSampleJob.TrainSampleKV> sampleToTrainList;

    /** The parsed list of slot and key hash mappings for this command's keys. */
    protected ArrayList<SlotWithKeyHash> slotWithKeyHashListParsed;

    /**
     * Returns the parsed slot and key hash list.
     *
     * @return the parsed slot and key hash list
     */
    public ArrayList<SlotWithKeyHash> getSlotWithKeyHashListParsed() {
        return slotWithKeyHashListParsed;
    }

    /**
     * Sets the parsed slot and key hash list.
     *
     * @param slotWithKeyHashListParsed the parsed slot and key hash list
     */
    public void setSlotWithKeyHashListParsed(ArrayList<SlotWithKeyHash> slotWithKeyHashListParsed) {
        this.slotWithKeyHashListParsed = slotWithKeyHashListParsed;
    }

    /** Whether this command must be forwarded to other slot workers. */
    protected boolean isCrossRequestWorker;

    /** Helper for big string operations without memory copy. */
    protected BigStringNoMemoryCopy bigStringNoMemoryCopy;

    /**
     * Returns the big string helper, or null.
     *
     * @return the big string helper, or null
     */
    public BigStringNoMemoryCopy getBigStringNoMemoryCopy() {
        return bigStringNoMemoryCopy;
    }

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

    /**
     * Creates a mock AGroup with default worker/slot values. Test only.
     *
     * @return a mock AGroup instance
     */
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
        this.servicesSnapshotCache = null;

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
        this.request = other.request;

        if (other.byPassGetSet != null) {
            this.byPassGetSet = other.byPassGetSet;
        }
    }

    /**
     * Initializes this command from the given request handler.
     *
     * @param requestHandler the RequestHandler object associated with this BaseCommand object
     * @return the BaseCommand object itself
     */
    public BaseCommand init(RequestHandler requestHandler) {
        this.requestHandler = requestHandler;
        this.servicesSnapshotCache = null;
        this.workerId = requestHandler.workerId;
        this.slotWorkers = requestHandler.slotWorkers;
        this.slotNumber = requestHandler.slotNumber;
        this.compressStats = requestHandler.compressStats;
        this.trainSampleListMaxSize = requestHandler.trainSampleListMaxSize;
        this.snowFlake = requestHandler.snowFlake;
        this.trainSampleJob = requestHandler.trainSampleJob;
        this.sampleToTrainList = requestHandler.sampleToTrainList;
        this.request = null;
        return this;
    }

    /**
     * Parses the target slots and key hashes for the command.
     *
     * @param cmd        the command string
     * @param data       the data array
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
        /**
         * Replaces or mutates the parsed command data array.
         *
         * @param data the parsed command data array
         */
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
        this.request = null;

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
     * Holds precomputed slot, bucket, and hash positioning for a key.
     *
     * @param slot         the internal slot index used for sharding
     * @param toClientSlot the slot index exposed to Redis clients when cluster enabled
     * @param bucketIndex  the bucket index within the slot
     * @param keyHash      the main 64-bit hash of the key
     * @param rawKey       the original key string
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

        /** Sentinel value indicating that no client-facing cluster slot is set. */
        public static final short IGNORE_TO_CLIENT_SLOT = -1;

        /**
         * Creates a positioning record without a client-facing cluster slot.
         *
         * @param slot        the internal slot index
         * @param bucketIndex the bucket index within the slot
         * @param keyHash     the main 64-bit hash of the key
         * @param rawKey      the original key string
         */
        public SlotWithKeyHash(short slot, int bucketIndex, long keyHash, String rawKey) {
            this(slot, IGNORE_TO_CLIENT_SLOT, bucketIndex, keyHash, rawKey);
        }

        /**
         * Creates a positioning record without a client-facing slot or raw key string.
         *
         * @param slot        the internal slot index
         * @param bucketIndex the bucket index within the slot
         * @param keyHash     the main 64-bit hash of the key
         */
        public SlotWithKeyHash(short slot, int bucketIndex, long keyHash) {
            this(slot, IGNORE_TO_CLIENT_SLOT, bucketIndex, keyHash, null);
        }

        /** Sentinel positioning record pointing to slot 0. */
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
     * Computes full slot and hash positioning for a key.
     *
     * @param keyBytes   the key bytes
     * @param key        the original key string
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
     * Computes full slot and hash positioning for a string key.
     *
     * @param key        the key
     * @param slotNumber the total number of slots in the velo running instance
     * @return the SlotWithKeyHash containing full positioning information
     */
    public static SlotWithKeyHash slot(String key, int slotNumber) {
        // Keep the slot/hash logic single-sourced in the byte-based path.
        // rawKey here is the UTF-8 reconstruction from that path, not the original String object.
        return slot(null, key, slotNumber);
    }

    /**
     * Computes full slot and hash positioning for a byte-array key.
     *
     * @param keyBytes   the key bytes
     * @param slotNumber the total number of slots in the velo running instance
     * @return the SlotWithKeyHash containing full positioning information
     */
    public static SlotWithKeyHash slot(byte[] keyBytes, int slotNumber) {
        // Keep the slot/hash logic single-sourced in the byte-based path.
        // rawKey here is the UTF-8 reconstruction from that path, not the original String object.
        return slot(keyBytes, null, slotNumber);
    }

    /**
     * Calculates the slot index from a precomputed key hash.
     *
     * @param keyHash    the key hash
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
     * Computes full slot and hash positioning for a string key using this command's slot count.
     *
     * @param key the key
     * @return the SlotWithKeyHash containing key hash information
     */
    public SlotWithKeyHash slot(String key) {
        return slot(key, slotNumber);
    }

    // for mock test
    private ByPassGetSet byPassGetSet;

    /**
     * Sets the in-memory bypass get/set helper used for mock tests. Test only.
     *
     * @param byPassGetSet the bypass helper, or null to disable
     */
    @TestOnly
    public void setByPassGetSet(ByPassGetSet byPassGetSet) {
        this.byPassGetSet = byPassGetSet;
    }

    /**
     * Returns the in-memory bypass get/set helper, or null.
     * <p>
     * Public and final, not {@code @TestOnly}: production lambdas in the migration tasks call it, and
     * the static helpers in {@code io.velo.command} cannot reach a private / protected field of a
     * {@code BaseCommand} parameter.
     *
     * @return the in-memory bypass get/set helper, or null
     */
    public final ByPassGetSet getByPassGetSet() {
        return byPassGetSet;
    }

    /**
     * The origin's non-worker-owned storage options as one immutable value.
     * <p>
     * A migrated lambda hoists this into a final local <b>outside</b> the hand-off, so reading
     * {@code this} there is not a capture.
     *
     * @return the options
     */
    public ShardOpts shardOpts() {
        // Deliberately NOT cached: bigStringNoMemoryCopy / socket / byPassGetSet are written directly
        // by the spec tree (271 sites), which cannot invalidate a cache. A stale ShardOpts silently
        // skips the big-string branch or records the LSN against the wrong socket. The record is four
        // fields, so allocating one per call is cheap; only servicesSnapshot() is cached, because the
        // five service fields are only mutated through init / from / resetContext / setSnowFlake.
        return new ShardOpts(byPassGetSet, isXGroup, bigStringNoMemoryCopy, socket);
    }

    /**
     * The worker-owned services as one immutable snapshot, cached per command instance so a
     * single-slot SET / GET allocates at most one snapshot per request.
     * <p>
     * Public, not {@code @TestOnly}: {@code MyRDBVisitorEventListener} is not a {@code BaseCommand}
     * and snapshots it once at construction.
     *
     * @return the snapshot
     */
    public ShardServices servicesSnapshot() {
        var cached = servicesSnapshotCache;
        if (cached != null) {
            return cached;
        }
        cached = new ShardServices(snowFlake, compressStats, trainSampleJob, sampleToTrainList,
                trainSampleListMaxSize);
        servicesSnapshotCache = cached;
        return cached;
    }

    private ShardServices servicesSnapshotCache;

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
        // last: the delegating 1-arg init above nulls the field
        this.request = request;
        return this;
    }

    /**
     * The single {@code BaseCommand} to {@link ShardContext} entry point.
     * <p>
     * The byPass branch must come first: under byPass the slots are not touched, so the slot
     * ownership rules do not apply
     * ({@link #isByPassGetSet()} javadoc) — attaching the real {@code OneSlot}'s {@link ShardOwner}
     * here would make every {@link ShardStorage} entry point's owner guard throw in the byPass specs.
     *
     * @param slot the target slot
     * @return the context, with a null slot on the byPass / uninitialized path
     */
    public ShardContext shardContext(short slot) {
        var noSlot = byPassGetSet != null || !localPersist.isOneSlotInitialized(slot);
        return ShardContext.of(noSlot ? null : localPersist.oneSlot(slot), servicesSnapshot());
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
        return ShardStorage.getCv(shardContext(s.slot()), shardOpts(), s, loadBigString);
    }

    /**
     * Hydrates an external big-string pointer {@link CompressedValue} by loading its file bytes
     * and restoring its real dict seq / special type marker. No-op when {@code cv.isBigString()} is false.
     *
     * @param cv the compressed value to hydrate
     * @param s  the precomputed slot and hash information
     */
    public void loadBigStringBody(CompressedValue cv, SlotWithKeyHash s) {
        ShardStorage.loadBigStringBody(shardContext(s.slot()), shardOpts(), cv, s);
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
        // slotWithKeyHash may be null (the @TestOnly 1-arg overload passes null), so build the
        // context defensively rather than dereferencing it
        var ctx = slotWithKeyHash != null
                ? shardContext(slotWithKeyHash.slot())
                : ShardContext.of(null, servicesSnapshot());
        return ShardStorage.getValueBytesByCv(ctx, shardOpts(), cv, slotWithKeyHash);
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

    /**
     * Gets value bytes from a key, optionally enforcing expected type constraints.
     *
     * @param slotWithKeyHash   the precomputed slot and hash information
     * @param expectTypeString  whether to expect the CompressedValue to be a string type or ignore
     * @param expectSpTypeArray the expected CompressedValue special type array
     * @return the value bytes, or null if not found
     */
    public byte[] get(SlotWithKeyHash slotWithKeyHash, boolean expectTypeString, Integer... expectSpTypeArray) {
        return ShardStorage.get(shardContext(slotWithKeyHash.slot()), shardOpts(), slotWithKeyHash,
                expectTypeString, expectSpTypeArray);
    }

    /**
     * Stores a numeric value with no expiration.
     *
     * @param value                the number value
     * @param slotWithKeyHashReuse the precomputed slot and hash information
     */
    public void setNumber(Number value, SlotWithKeyHash slotWithKeyHashReuse) {
        setNumber(value, slotWithKeyHashReuse, CompressedValue.NO_EXPIRE);
    }

    /**
     * Stores a numeric value with the given expiration time.
     *
     * @param value                the number value
     * @param slotWithKeyHashReuse the precomputed slot and hash information
     * @param expireAt             the expiration time
     */
    public void setNumber(Number value, SlotWithKeyHash slotWithKeyHashReuse, long expireAt) {
        recordWrite(slotWithKeyHashReuse.slot(), ShardStorage.setNumber(shardContext(slotWithKeyHashReuse.slot()),
                shardOpts(), value, slotWithKeyHashReuse, expireAt));
    }

    /**
     * Stores a CompressedValue in the persistence layer.
     *
     * @param cv              the CompressedValue to store
     * @param slotWithKeyHash the precomputed slot and hash information
     */
    public void setCv(CompressedValue cv, @NotNull SlotWithKeyHash slotWithKeyHash) {
        recordWrite(slotWithKeyHash.slot(),
                ShardStorage.setCv(shardContext(slotWithKeyHash.slot()), shardOpts(), cv, slotWithKeyHash));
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
     * Stores value bytes for a key with no dictionary and no expiration.
     *
     * @param valueBytes           the value bytes
     * @param slotWithKeyHashReuse the precomputed slot and hash information
     */
    public void set(byte[] valueBytes, @NotNull SlotWithKeyHash slotWithKeyHashReuse) {
        set(valueBytes, slotWithKeyHashReuse, CompressedValue.NULL_DICT_SEQ, CompressedValue.NO_EXPIRE);
    }

    /**
     * Stores value bytes for a key with the given special type and no expiration.
     *
     * @param valueBytes      the value bytes
     * @param slotWithKeyHash the precomputed slot and hash information
     * @param spType          the CompressedValue special type
     */
    public void set(byte[] valueBytes, @NotNull SlotWithKeyHash slotWithKeyHash, int spType) {
        set(valueBytes, slotWithKeyHash, spType, CompressedValue.NO_EXPIRE);
    }

    /**
     * Stores value bytes for a key with the given special type and expiration time.
     *
     * @param valueBytes      the value bytes
     * @param slotWithKeyHash the precomputed slot and hash information
     * @param spType          the CompressedValue special type
     * @param expireAt        the expiration time
     */
    public void set(byte[] valueBytes, @NotNull SlotWithKeyHash slotWithKeyHash, int spType, long expireAt) {
        set(valueBytes, slotWithKeyHash, spType, expireAt, false);
    }

    /**
     * Stores value bytes for a key with optional readonly bypass.
     *
     * @param valueBytes      the value bytes
     * @param slotWithKeyHash the precomputed slot and hash information
     * @param spType          the CompressedValue special type
     * @param expireAt        the expiration time
     * @param ignoreReadonly  when true, bypass the slot readonly gate (for replication applies writing to a
     *                        readonly slave/migrating slot)
     */
    public void set(byte[] valueBytes, @NotNull SlotWithKeyHash slotWithKeyHash, int spType, long expireAt, boolean ignoreReadonly) {
        recordWrite(slotWithKeyHash.slot(), ShardStorage.set(shardContext(slotWithKeyHash.slot), shardOpts(),
                valueBytes, slotWithKeyHash, spType, expireAt, ignoreReadonly));
    }

    /**
     * Writes a {@link CompressedValue} directly to the given slot.
     *
     * @param slot            the target slot number
     * @param slotWithKeyHash the precomputed slot and hash information
     * @param cv              the CompressedValue to store
     */
    protected void putToOneSlot(short slot, @NotNull SlotWithKeyHash slotWithKeyHash, CompressedValue cv) {
        putToOneSlot(slot, slotWithKeyHash, cv, false);
    }

    /**
     * Writes a {@link CompressedValue} directly to the given slot with optional readonly bypass.
     *
     * @param slot            the target slot number
     * @param slotWithKeyHash the precomputed slot and hash information
     * @param cv              the CompressedValue to store
     * @param ignoreReadonly  when true, bypass the slot readonly gate (used by replication applies that
     *                        write to a readonly slave/migrating slot, e.g. big-string exists-phase bookkeeping)
     */
    protected void putToOneSlot(short slot, @NotNull SlotWithKeyHash slotWithKeyHash, CompressedValue cv, boolean ignoreReadonly) {
        recordWrite(slot, ShardStorage.putToOneSlot(shardContext(slot), shardOpts(), slot, slotWithKeyHash, cv,
                ignoreReadonly));
    }

    /**
     * Removes a key from the persistence layer.
     *
     * @param slotWithKeyHash the precomputed slot and hash information
     * @return true if the key was found and removed
     */
    public boolean remove(SlotWithKeyHash slotWithKeyHash) {
        var r = ShardStorage.remove(shardContext(slotWithKeyHash.slot), shardOpts(), slotWithKeyHash);
        recordWrite(slotWithKeyHash.slot(), r.lsn());
        return r.removed();
    }

    /**
     * Schedules a key for delayed removal (asynchronous deletion).
     *
     * @param slotWithKeyHash the precomputed slot and hash information
     */
    public void removeDelay(SlotWithKeyHash slotWithKeyHash) {
        recordWrite(slotWithKeyHash.slot(),
                ShardStorage.removeDelay(shardContext(slotWithKeyHash.slot), shardOpts(), slotWithKeyHash));
    }

    /**
     * Checks if a key exists in the persistence layer.
     *
     * @param slotWithKeyHash the precomputed slot and hash information
     * @return true if the key exists and is not expired
     */
    public boolean exists(SlotWithKeyHash slotWithKeyHash) {
        return ShardStorage.exists(shardContext(slotWithKeyHash.slot), shardOpts(), slotWithKeyHash);
    }

    @VisibleForTesting
    void handleTrainSampleResult(TrainSampleJob.TrainSampleResult trainSampleResult) {
        handleTrainSampleResult(trainSampleResult, sampleToTrainList);
    }

    private void handleTrainSampleResult(TrainSampleJob.TrainSampleResult trainSampleResult,
                                         List<TrainSampleJob.TrainSampleKV> targetSampleToTrainList) {
        ShardStorage.handleTrainSampleResult(trainSampleResult, targetSampleToTrainList);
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
