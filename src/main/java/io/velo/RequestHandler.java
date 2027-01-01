package io.velo;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.activej.config.Config;
import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.net.socket.tcp.TcpSocket;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Summary;
import io.prometheus.client.exporter.common.TextFormat;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.acl.AclUsers;
import io.velo.acl.U;
import io.velo.command.AGroup;
import io.velo.command.BGroup;
import io.velo.command.CGroup;
import io.velo.command.DGroup;
import io.velo.command.EGroup;
import io.velo.command.FGroup;
import io.velo.command.GGroup;
import io.velo.command.HGroup;
import io.velo.command.IGroup;
import io.velo.command.JGroup;
import io.velo.command.KGroup;
import io.velo.command.LGroup;
import io.velo.command.MGroup;
import io.velo.command.NGroup;
import io.velo.command.OGroup;
import io.velo.command.PGroup;
import io.velo.command.QGroup;
import io.velo.command.RGroup;
import io.velo.command.SGroup;
import io.velo.command.TGroup;
import io.velo.command.UGroup;
import io.velo.command.VGroup;
import io.velo.command.WGroup;
import io.velo.command.XGroup;
import io.velo.command.YGroup;
import io.velo.command.ZGroup;
import io.velo.decode.Request;
import io.velo.metric.SimpleGauge;
import io.velo.persist.CannotReadException;
import io.velo.persist.ReadonlyException;
import io.velo.persist.Wal;
import io.velo.repl.v2.RoleController;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.NilReply;
import io.velo.reply.OKReply;

import static io.activej.config.converter.ConfigConverters.ofInteger;

/**
 * Handles requests for the server.
 */
@ThreadNeedLocal
public class RequestHandler {
    private static final Logger log = LoggerFactory.getLogger(RequestHandler.class);

    static final String ECHO_COMMAND = "echo";
    static final String PING_COMMAND = "ping";
    static final String QUIT_COMMAND = "quit";
    private static final String HELLO_COMMAND = "hello";
    /** The Redis AUTH command name. */
    public static final String AUTH_COMMAND = "auth";
    private static final String GET_COMMAND = "get";
    private static final String SET_COMMAND = "set";

    @VisibleForTesting
    final byte workerId;
    private final String workerIdStr;
    @VisibleForTesting
    final byte slotWorkers;
    @VisibleForTesting
    final short slotNumber;
    @VisibleForTesting
    final SnowFlake snowFlake;

    int trainSampleListMaxSize;

    final CompressStats compressStats;

    /**
     * Returns this slot worker's compression statistics collector.
     *
     * @return the compression stats instance
     */
    @VisibleForTesting
    public CompressStats getCompressStats() {
        return compressStats;
    }

    private Runnable metricsUnregister;

    final TrainSampleJob trainSampleJob;
    final List<TrainSampleJob.TrainSampleKV> sampleToTrainList = new CopyOnWriteArrayList<>();

    volatile boolean isStopped = false;

    /**
     * Total number of error replies produced by this request handler, exposed as the {@code error_reply_count_total} metric.
     */
    @VisibleForTesting
    long errorReplyCountTotal = 0;

    /**
     * Stops the request handler.
     */
    public void stop() {
        log.info("Worker {} stopped callback", workerId);
        isStopped = true;
        if (metricsUnregister != null) {
            metricsUnregister.run();
        }
        compressStats.cleanUp();
    }

    @Override
    public String toString() {
        return "RequestHandler{" +
                "workerId=" + workerId +
                ", slotWorkers=" + slotWorkers +
                ", slotNumber=" + slotNumber +
                ", sampleToTrainList.size=" + sampleToTrainList.size() +
                ", isStopped=" + isStopped +
                '}';
    }

    /**
     * Creates a new request handler for a slot worker.
     *
     * @param workerId    the worker ID
     * @param slotWorkers the number of network workers
     * @param slotNumber  the slot number
     * @param snowFlake   the SnowFlake instance
     * @param config      the configuration object
     */
    public RequestHandler(byte workerId, byte slotWorkers, short slotNumber, SnowFlake snowFlake, Config config) {
        this.workerId = workerId;
        this.workerIdStr = String.valueOf(workerId);
        this.slotWorkers = slotWorkers;
        this.slotNumber = slotNumber;
        this.snowFlake = snowFlake;

        var requestConfig = config.getChild("request");

        this.compressStats = new CompressStats("slot_worker_" + workerId, "slot_");
        // compress and train sample dict requestConfig
        this.trainSampleListMaxSize = requestConfig.get(ofInteger(), "trainSampleListMaxSize", 1000);

        this.trainSampleJob = new TrainSampleJob(workerId);
        this.trainSampleJob.setDictSize(requestConfig.get(ofInteger(), "dictSize", 1024));
        this.trainSampleJob.setTrainSampleMinBodyLength(requestConfig.get(ofInteger(), "trainSampleMinBodyLength", 4096));

        this.cachedServices = (snowFlake != null && compressStats != null && trainSampleJob != null)
                ? new ShardServices(snowFlake, compressStats, trainSampleJob, sampleToTrainList, trainSampleListMaxSize)
                : null;

        this.initCommandGroups();
        this.initMetricsCollect();
    }

    /** Cached immutable snapshot when all three nullable worker services are non-null. */
    final @Nullable ShardServices cachedServices;

    private final BaseCommand[] commandGroups = new BaseCommand[26];

    private GGroup reuseGGroup;
    private SGroup reuseSGroup;

    /**
     * Initializes the read-only command-group parser table and the dedicated synchronous GET/SET fast-path instances.
     */
    private void initCommandGroups() {
        commandGroups[0] = new AGroup(null, null, null);
        commandGroups[1] = new BGroup(null, null, null);
        commandGroups[2] = new CGroup(null, null, null);
        commandGroups[3] = new DGroup(null, null, null);
        commandGroups[4] = new EGroup(null, null, null);
        commandGroups[5] = new FGroup(null, null, null);
        commandGroups[6] = new GGroup(null, null, null);
        commandGroups[7] = new HGroup(null, null, null);
        commandGroups[8] = new IGroup(null, null, null);
        commandGroups[9] = new JGroup(null, null, null);
        commandGroups[10] = new KGroup(null, null, null);
        commandGroups[11] = new LGroup(null, null, null);
        commandGroups[12] = new MGroup(null, null, null);
        commandGroups[13] = new NGroup(null, null, null);
        commandGroups[14] = new OGroup(null, null, null);
        commandGroups[15] = new PGroup(null, null, null);
        commandGroups[16] = new QGroup(null, null, null);
        commandGroups[17] = new RGroup(null, null, null);
        commandGroups[18] = new SGroup(null, null, null);
        commandGroups[19] = new TGroup(null, null, null);
        commandGroups[20] = new UGroup(null, null, null);
        commandGroups[21] = new VGroup(null, null, null);
        commandGroups[22] = new WGroup(null, null, null);
        commandGroups[23] = new XGroup(null, null, null);
        commandGroups[24] = new YGroup(null, null, null);
        commandGroups[25] = new ZGroup(null, null, null);

        for (var commandGroup : commandGroups) {
            commandGroup.init(this);
        }

        // Dedicated private instances for synchronous single-key GET and 3-arg SET shortcuts,
        // never aliased to commandGroups[] or shared with async commands.
        reuseGGroup = new GGroup(null, null, null);
        reuseGGroup.init(this);
        reuseSGroup = new SGroup(null, null, null);
        reuseSGroup.init(this);
    }

    private BaseCommand createCommandGroup(byte firstByte, String cmd, byte[][] data, ITcpSocket socket, Request request) {
        BaseCommand commandGroup = switch (firstByte) {
            case 'a' -> new AGroup(cmd, data, socket);
            case 'b' -> new BGroup(cmd, data, socket);
            case 'c' -> new CGroup(cmd, data, socket);
            case 'd' -> new DGroup(cmd, data, socket);
            case 'e' -> new EGroup(cmd, data, socket);
            case 'f' -> new FGroup(cmd, data, socket);
            case 'g' -> new GGroup(cmd, data, socket);
            case 'h' -> new HGroup(cmd, data, socket);
            case 'i' -> new IGroup(cmd, data, socket);
            case 'j' -> new JGroup(cmd, data, socket);
            case 'k' -> new KGroup(cmd, data, socket);
            case 'l' -> new LGroup(cmd, data, socket);
            case 'm' -> new MGroup(cmd, data, socket);
            case 'n' -> new NGroup(cmd, data, socket);
            case 'o' -> new OGroup(cmd, data, socket);
            case 'p' -> new PGroup(cmd, data, socket);
            case 'q' -> new QGroup(cmd, data, socket);
            case 'r' -> new RGroup(cmd, data, socket);
            case 's' -> new SGroup(cmd, data, socket);
            case 't' -> new TGroup(cmd, data, socket);
            case 'u' -> new UGroup(cmd, data, socket);
            case 'v' -> new VGroup(cmd, data, socket);
            case 'w' -> new WGroup(cmd, data, socket);
            case 'x' -> new XGroup(cmd, data, socket);
            case 'y' -> new YGroup(cmd, data, socket);
            case 'z' -> new ZGroup(cmd, data, socket);
            default -> throw new IllegalArgumentException("Invalid command first byte: " + firstByte);
        };
        return commandGroup.init(this, request);
    }

    /**
     * Gets the read-only command group parser for the given first byte.
     *
     * @param firstByte the first byte of the command
     * @return the command group
     */
    public BaseCommand getA_ZGroupCommand(byte firstByte) {
        return commandGroups[firstByte - 'a'];
    }

    /**
     * Parses the slots for the given request.
     * Safe for concurrent net-worker calls because {@code commandGroups} is a read-only parser table
     * and {@code parseSlots} implementations are pure functions of their arguments.
     *
     * @param request the request
     */
    public void parseSlots(@NotNull Request request) {
        parseSlots(request, request.cmd());
    }

    /**
     * Parses the slots for the given request using a pre-resolved lowercase command name.
     * Safe for concurrent net-worker calls because {@code commandGroups} is a read-only parser table
     * and {@code parseSlots} implementations are pure functions of their arguments.
     *
     * @param request the request
     * @param cmd     the pre-resolved lowercase command name from {@link Request#cmd()}
     */
    public void parseSlots(@NotNull Request request, @NotNull String cmd) {
        if (request.isRepl()) {
            var slot = request.getSingleSlot();
            var slotWithKeyHashList = new ArrayList<BaseCommand.SlotWithKeyHash>(1);
            slotWithKeyHashList.add(new BaseCommand.SlotWithKeyHash(slot, 0, 0L));
            request.setSlotWithKeyHashList(slotWithKeyHashList);
            return;
        }

        if (cmd.equals(ECHO_COMMAND)
                || cmd.equals(PING_COMMAND)
                || cmd.equals(QUIT_COMMAND)
                || cmd.equals(HELLO_COMMAND)
                || cmd.equals(AUTH_COMMAND)) {
            request.setSlotWithKeyHashList(new ArrayList<>(0));
            return;
        }

        var data = request.getData();
        if (data == null || data.length == 0 || data[0] == null || data[0].length == 0) {
            return;
        }
        var firstByte = request.isRepl() ? 'x' : data[0][0];
        if (firstByte >= 'A' && firstByte <= 'Z') {
            firstByte += 32;
        }
        if (firstByte < 'a' || firstByte > 'z') {
            return;
        }

        var commandGroup = commandGroups[firstByte - 'a'];
        if (commandGroup instanceof GGroup) {
            if (data.length >= 2) {
                var keyBytes = data[1];
                if (startsWithBytes(keyBytes, X_REPL_PREFIX_BYTES)) {
                    var key = Wal.keyString(keyBytes);
                    var dataTransfer = transferDataForXGroup(key);
                    // x index position is 23
                    var slotWithKeyHashListForXGroup = commandGroups[23].parseSlots(
                            XGroup.X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH, dataTransfer, request.getSlotNumber());
                    request.setSlotWithKeyHashList(slotWithKeyHashListForXGroup);
                    return;
                }
            }
        }

        if ((cmd.equals(GET_COMMAND) || cmd.equals(SET_COMMAND)) && data.length >= 2 && data[1] != null) {
            request.setSingleSlotWithKeyHash(BaseCommand.slot(data[1], request.getSlotNumber()));
            return;
        }

        var slotWithKeyHashList = commandGroup.parseSlots(cmd, data, request.getSlotNumber());
        request.setSlotWithKeyHashList(slotWithKeyHashList);
    }

    private static final byte[] X_REPL_PREFIX_BYTES =
            XGroup.X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH.getBytes(StandardCharsets.UTF_8);

    private static boolean startsWithBytes(byte[] bytes, byte[] prefix) {
        if (bytes.length < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (bytes[i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    private static final byte[] URL_QUERY_METRICS_BYTES = "metrics".getBytes();
    private static final String URL_QUERY_FOR_HAPROXY_FILTER_MASTER = "master";
    private static final String URL_QUERY_FOR_HAPROXY_FILTER_MASTER_OR_SLAVE = "master_or_slave";
    private static final String URL_QUERY_FOR_HAPROXY_FILTER_SLAVE = "slave";
    private static final String URL_QUERY_FOR_HAPROXY_FILTER_SLAVE_WITH_ZONE = "slave_with_zone";
    private static final String HEADER_NAME_FOR_BASIC_AUTH = "Authorization";

    /**
     * Transfers data for the XGroup command.
     *
     * @param keyAsData the key as data
     * @return the transferred data
     */
    private static byte[][] transferDataForXGroup(String keyAsData) {
        // eg. get x_repl,sub_cmd,sub_sub_cmd,***
        // transfer data to: x_repl sub_cmd sub_sub_cmd ***
        var array = keyAsData.split(",");
        var dataTransfer = new byte[array.length][];
        for (int i = 0; i < array.length; i++) {
            dataTransfer[i] = array[i].getBytes();
        }
        return dataTransfer;
    }

    private static final Summary requestTimeSummary = Summary.build()
            .name("request_time")
            .help("Request time in seconds.")
            .labelNames("command")
            .register();

    private static final int REQUEST_TIME_CHILD_CACHE_LIMIT = 256;
    private static final double SECONDS_PER_NANO = 1e-9;

    // Per-worker cache (RequestHandler is single-threaded per slot worker). Avoids varargs
    // String[], Arrays.asList, and Summary.Timer allocations on every request.
    private final HashMap<String, Summary.Child> requestTimeChildCache = new HashMap<>(64);
    private String lastRequestTimeCmd;
    private Summary.Child lastRequestTimeChild;

    private Summary.Child requestTimeChildFor(String cmd) {
        if (cmd.equals(lastRequestTimeCmd)) {
            return lastRequestTimeChild;
        }
        var child = requestTimeChildCache.get(cmd);
        if (child == null) {
            child = requestTimeSummary.labels(cmd);
            if (requestTimeChildCache.size() < REQUEST_TIME_CHILD_CACHE_LIMIT) {
                requestTimeChildCache.put(cmd, child);
            }
        }
        lastRequestTimeCmd = cmd;
        lastRequestTimeChild = child;
        return child;
    }

    private final AclUsers aclUsers = AclUsers.getInstance();

    /**
     * Handles the given request.
     *
     * @param request the request
     * @param socket  the socket
     * @return the command result
     */
    public @NotNull CommandResult handle(@NotNull Request request, ITcpSocket socket) {
        if (isStopped) {
            return ErrorReply.SERVER_STOPPED;
        }

        var data = request.getData();

        if (request.isRepl()) {
            var xGroup = new XGroup(Request.REPL_AS_CMD, null, socket, this, request);
            return xGroup.handleReplRequest(request.getReplRequest());
        }

        // http special handle
        if (request.isHttp() && data.length == 1) {
            var firstDataBytes = data[0];

            // auth gate for non-health-check HTTP endpoints
            if (firstDataBytes != null && SocketInspector.getAuthUser(socket) == null && ConfForGlobal.PASSWORD != null) {
                var firstDataString = new String(firstDataBytes, StandardCharsets.UTF_8);
                boolean isHealthCheck = URL_QUERY_FOR_HAPROXY_FILTER_MASTER.equals(firstDataString)
                        || URL_QUERY_FOR_HAPROXY_FILTER_MASTER_OR_SLAVE.equals(firstDataString)
                        || URL_QUERY_FOR_HAPROXY_FILTER_SLAVE.equals(firstDataString)
                        || firstDataString.startsWith(URL_QUERY_FOR_HAPROXY_FILTER_SLAVE_WITH_ZONE);
                if (!isHealthCheck) {
                    var headerValue = request.getHttpHeader(HEADER_NAME_FOR_BASIC_AUTH);
                    if (headerValue == null) {
                        return ErrorReply.NO_AUTH;
                    }

                    if (!headerValue.regionMatches(true, 0, "Basic ", 0, 6)) {
                        return ErrorReply.AUTH_FAILED;
                    }

                    final byte[] authDecodedBytes;
                    try {
                        authDecodedBytes = Base64.getDecoder().decode(headerValue.substring(6));
                    } catch (IllegalArgumentException e) {
                        return ErrorReply.AUTH_FAILED;
                    }

                    var auth = new String(authDecodedBytes, StandardCharsets.UTF_8);
                    var splitIndex = auth.indexOf(':');
                    if (splitIndex < 0) {
                        return ErrorReply.AUTH_FAILED;
                    }

                    var user = auth.substring(0, splitIndex);
                    var passwordRaw = auth.substring(splitIndex + 1);

                    var u = aclUsers.get(user);
                    if (u == null || !u.isOn() || !u.checkPassword(passwordRaw)) {
                        var clientInfo = ((TcpSocket) socket).getRemoteAddress().toString();
                        AclUsers.recordAclLog("auth", "auth", user, user, clientInfo);
                        return ErrorReply.AUTH_FAILED;
                    }

                    SocketInspector.setAuthUser(socket, user);
                }
            }

            // metrics, prometheus format
            // url should be ?metrics, http://localhost:7379/?metrics
            // for one target slot beside 0 metrics: http://localhost:7379/?manage&slot&0&view-metrics
            if (Arrays.equals(firstDataBytes, URL_QUERY_METRICS_BYTES)) {
                var sw = new StringWriter();
                try {
                    TextFormat.write004(sw, CollectorRegistry.defaultRegistry.metricFamilySamples());
                    return new BulkReply(sw.toString());
                } catch (IOException e) {
                    return new ErrorReply(e.getMessage());
                }
            }

            // for haproxy
            if (firstDataBytes == null) {
                return ErrorReply.FORMAT;
            }

            var roleController = RoleController.getInstance();
            var firstDataString = new String(firstDataBytes, StandardCharsets.UTF_8);
            switch (firstDataString) {
                case URL_QUERY_FOR_HAPROXY_FILTER_MASTER -> {
                    var isMaster = roleController.isMaster();
                    if (isMaster) {
                        // will response 200 status
                        return new BulkReply("master");
                    } else {
                        // will response 404 status
                        return NilReply.INSTANCE;
                    }
                }
                case URL_QUERY_FOR_HAPROXY_FILTER_MASTER_OR_SLAVE -> {
                    // will response 200 status
                    return new BulkReply("master or slave");
                }
                case URL_QUERY_FOR_HAPROXY_FILTER_SLAVE -> {
                    var isMaster = roleController.isMaster();
                    if (!isMaster) {
                        // will response 200 status
                        return new BulkReply("slave");
                    } else {
                        // will response 404 status
                        return NilReply.INSTANCE;
                    }
                }
            }

            if (firstDataString.startsWith(URL_QUERY_FOR_HAPROXY_FILTER_SLAVE_WITH_ZONE + "=")) {
                // eg. slave_with_zone=zone1
                var targetZone = firstDataString.substring(URL_QUERY_FOR_HAPROXY_FILTER_SLAVE_WITH_ZONE.length() + 1);
                var isMaster = roleController.isMaster();
                if (isMaster) {
                    // will response 404 status
                    return NilReply.INSTANCE;
                }

                if (targetZone.equals(ConfForGlobal.targetAvailableZone)) {
                    // will response 200 status
                    return new BulkReply("slave with zone " + targetZone);
                } else {
                    // will response 404 status
                    return NilReply.INSTANCE;
                }
            }
        }

        if (data[0] == null) {
            return ErrorReply.FORMAT;
        }

        var cmd = request.cmd();
        var requestTimerChild = requestTimeChildFor(cmd);
        long requestStartNanos = System.nanoTime();
        try {
            // http basic auth
            if (request.isHttp()) {
                if (SocketInspector.getAuthUser(socket) == null && ConfForGlobal.PASSWORD != null) {
                    var headerValue = request.getHttpHeader(HEADER_NAME_FOR_BASIC_AUTH);
                    if (headerValue == null) {
                        return ErrorReply.NO_AUTH;
                    }

                    if (!headerValue.regionMatches(true, 0, "Basic ", 0, 6)) {
                        return ErrorReply.AUTH_FAILED;
                    }

                    final byte[] authDecodedBytes;
                    try {
                        authDecodedBytes = Base64.getDecoder().decode(headerValue.substring(6));
                    } catch (IllegalArgumentException e) {
                        return ErrorReply.AUTH_FAILED;
                    }

                    var auth = new String(authDecodedBytes, StandardCharsets.UTF_8);
                    var splitIndex = auth.indexOf(':');
                    if (splitIndex < 0) {
                        return ErrorReply.AUTH_FAILED;
                    }

                    var user = auth.substring(0, splitIndex);
                    var passwordRaw = auth.substring(splitIndex + 1);

                    var u = aclUsers.get(user);
                    if (u == null || !u.isOn() || !u.checkPassword(passwordRaw)) {
                        var clientInfo = ((TcpSocket) socket).getRemoteAddress().toString();
                        AclUsers.recordAclLog("auth", "auth", user, user, clientInfo);
                        return ErrorReply.AUTH_FAILED;
                    }

                    SocketInspector.setAuthUser(socket, user);
                    // continue to handle request
                }
            } else {
                if (cmd.equals(AUTH_COMMAND)) {
                    if (data.length != 2 && data.length != 3) {
                        return ErrorReply.FORMAT;
                    }

                    var user = data.length == 3 ? new String(data[1], StandardCharsets.UTF_8) : U.DEFAULT_USER;
                    var passwordRaw = new String(data[data.length - 1], StandardCharsets.UTF_8);

                    // acl check
                    var u = aclUsers.get(user);
                    if (u == null || !u.isOn() || !u.checkPassword(passwordRaw)) {
                        var clientInfo = ((TcpSocket) socket).getRemoteAddress().toString();
                        AclUsers.recordAclLog("auth", "auth", user, user, clientInfo);
                        return ErrorReply.AUTH_FAILED;
                    }

                    SocketInspector.setAuthUser(socket, user);
                    return OKReply.INSTANCE;
                }
            }

            // do get for shortcut
            if (cmd.equals(GET_COMMAND)) {
                if (data.length != 2) {
                    return ErrorReply.FORMAT;
                }

                var keyBytes = data[1];
                if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                    return ErrorReply.KEY_TOO_LONG;
                }

                var key = Wal.keyString(keyBytes);
                if (key.startsWith(XGroup.X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH)) {
                    // dispatch to XGroup
                    // eg. get x_repl,sub_cmd,sub_sub_cmd,***
                    var dataTransfer = transferDataForXGroup(key);
                    // transfer data to: x_repl sub_cmd sub_sub_cmd ***
                    var xGroup = new XGroup(XGroup.X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH, dataTransfer, socket, this, request);
                    try {
                        return xGroup.handle();
                    } catch (Exception e) {
                        log.error("XGroup handle error", e);
                        return errorReplyFrom(e);
                    }
                }

                reuseGGroup.resetContextForSingleSlotShortcut(cmd, data, socket, request);
                try {
                    var bytes = reuseGGroup.get(request.getFirstSlotWithKeyHash(), true);
                    return bytes != null ? new BulkReply(bytes) : NilReply.INSTANCE;
                } catch (CannotReadException e) {
                    log.debug("Get but server can not read, key={}", Wal.keyString(keyBytes));
                    return ErrorReply.CANNOT_READ;
                } catch (TypeMismatchException e) {
                    return ErrorReply.WRONG_TYPE;
                } catch (DictMissingException e) {
                    return ErrorReply.DICT_MISSING;
                } catch (Exception e) {
                    log.error("Get error, key={}", Wal.keyString(keyBytes), e);
                    return errorReplyFrom(e);
                }
            }

            // do set for shortcut
            // full set command handle in SGroup
            if (cmd.equals(SET_COMMAND) && data.length == 3) {
                var keyBytes = data[1];
                if (keyBytes.length > CompressedValue.KEY_MAX_LENGTH) {
                    return ErrorReply.KEY_TOO_LONG;
                }

                var bigStringNoMemoryCopy = request.getBigStringNoMemoryCopy();
                var valueBytes = data[2];
                if (valueBytes.length > CompressedValue.VALUE_MAX_LENGTH && bigStringNoMemoryCopy == null) {
                    return ErrorReply.VALUE_TOO_LONG;
                }

                reuseSGroup.resetContextForSingleSlotShortcut(cmd, data, socket, request);
                try {
                    reuseSGroup.set(valueBytes, request.getFirstSlotWithKeyHash());
                } catch (ReadonlyException e) {
                    log.warn("Set but server is readonly, key={}", Wal.keyString(keyBytes));
                    return ErrorReply.READONLY;
                } catch (Exception e) {
                    log.error("Set error, key={}", Wal.keyString(keyBytes), e);
                    return errorReplyFrom(e);
                } finally {
                    reuseSGroup.bigStringNoMemoryCopy = null;
                }

                return OKReply.INSTANCE;
            }

            // else, use enum better
            if (data[0] == null || data[0].length == 0) {
                return ErrorReply.FORMAT;
            }
            var firstByte = data[0][0];
            if (firstByte >= 'A' && firstByte <= 'Z') {
                firstByte += 32;
            }
            if (firstByte < 'a' || firstByte > 'z') {
                return ErrorReply.FORMAT;
            }

            var commandGroup = createCommandGroup(firstByte, cmd, data, socket, request);
            try {
                var reply = commandGroup.handle();
                if (reply instanceof ErrorReply) {
                    errorReplyCountTotal++;
                }
                return reply;
            } catch (CannotReadException e) {
                log.warn("Request handle but server can not read");
                errorReplyCountTotal++;
                return ErrorReply.CANNOT_READ;
            } catch (ReadonlyException e) {
                log.warn("Request handle but server is readonly");
                errorReplyCountTotal++;
                return ErrorReply.READONLY;
            } catch (TypeMismatchException e) {
                log.warn(e.getMessage());
                errorReplyCountTotal++;
                return ErrorReply.WRONG_TYPE;
            } catch (Exception e) {
                log.error("Request handle error.", e);
                errorReplyCountTotal++;
                return errorReplyFrom(e);
            }
        } finally {
            requestTimerChild.observe((System.nanoTime() - requestStartNanos) * SECONDS_PER_NANO);
        }
    }

    private static ErrorReply errorReplyFrom(Exception e) {
        var msg = e.getMessage();
        return new ErrorReply(msg != null ? msg : e.getClass().getSimpleName());
    }

    @VisibleForTesting
    static final SimpleGauge requestHandlerGauge = new SimpleGauge("request_handler", "Net worker request handler metrics.",
            "worker_id");

    static {
        requestHandlerGauge.register();
    }

    private void initMetricsCollect() {
        metricsUnregister = requestHandlerGauge.addRawGetter(() -> {
            var labelValues = List.of(workerIdStr);

            var map = new HashMap<String, SimpleGauge.ValueWithLabelValues>();
            map.put("request_sample_to_train_size", new SimpleGauge.ValueWithLabelValues((double) sampleToTrainList.size(), labelValues));
            map.put("request_error_reply_count_total", new SimpleGauge.ValueWithLabelValues((double) errorReplyCountTotal, labelValues));
            return map;
        });
    }
}
