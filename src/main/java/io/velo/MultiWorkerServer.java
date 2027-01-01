package io.velo;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import groovy.lang.GroovyClassLoader;
import groovy.lang.Tuple2;
import io.activej.bytebuf.ByteBuf;
import io.activej.config.Config;
import io.activej.config.ConfigModule;
import io.activej.csp.binary.BinaryChannelSupplier;
import io.activej.csp.consumer.ChannelConsumers;
import io.activej.csp.supplier.ChannelSuppliers;
import io.activej.eventloop.Eventloop;
import io.activej.eventloop.inspector.ThrottlingController;
import io.activej.inject.annotation.Inject;
import io.activej.inject.annotation.Provides;
import io.activej.inject.binding.OptionalDependency;
import io.activej.inject.module.AbstractModule;
import io.activej.inject.module.Module;
import io.activej.launcher.Launcher;
import io.activej.launchers.initializers.Initializers;
import io.activej.net.PrimaryServer;
import io.activej.net.SimpleServer;
import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.net.socket.tcp.TcpSocket;
import io.activej.promise.Promise;
import io.activej.promise.Promises;
import io.activej.promise.SettablePromise;
import io.activej.reactor.Reactor;
import io.activej.reactor.nio.NioReactor;
import io.activej.service.ServiceGraphModule;
import io.activej.service.adapter.ServiceAdapters;
import io.activej.worker.WorkerPool;
import io.activej.worker.WorkerPoolModule;
import io.activej.worker.WorkerPools;
import io.activej.worker.annotation.Worker;
import io.activej.worker.annotation.WorkerId;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.hotspot.BufferPoolsExports;
import io.prometheus.client.hotspot.GarbageCollectorExports;
import io.prometheus.client.hotspot.MemoryPoolsExports;
import io.prometheus.client.hotspot.StandardExports;
import jnr.ffi.Platform;
import org.apache.lucene.util.NamedThreadFactory;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.acl.AclUsers;
import io.velo.acl.Category;
import io.velo.command.BlockingList;
import io.velo.command.BlockingZSet;
import io.velo.decode.HttpHeaderBody;
import io.velo.decode.Request;
import io.velo.decode.RequestDecoder;
import io.velo.dyn.CachedGroovyClassLoader;
import io.velo.dyn.RefreshLoader;
import io.velo.monitor.RuntimeCpuCollector;
import io.velo.persist.LocalPersist;
import io.velo.persist.Wal;
import io.velo.repl.cluster.ShardView;
import io.velo.repl.support.JedisPoolHolder;
import io.velo.repl.v2.RoleController;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.ErrorReply;
import io.velo.reply.NilReply;
import io.velo.reply.OKReply;
import io.velo.reply.PongReply;
import io.velo.reply.Reply;
import io.velo.task.PrimaryTaskRunnable;
import io.velo.task.TaskRunnable;

import static io.activej.config.Config.ofClassPathProperties;
import static io.activej.config.Config.ofProperties;
import static io.activej.config.Config.ofSystemProperties;
import static io.activej.config.converter.ConfigConverters.ofBoolean;
import static io.activej.config.converter.ConfigConverters.ofDouble;
import static io.activej.config.converter.ConfigConverters.ofInetSocketAddress;
import static io.activej.config.converter.ConfigConverters.ofInteger;
import static io.activej.config.converter.ConfigConverters.ofLong;
import static io.activej.config.converter.ConfigConverters.ofString;
import static io.activej.inject.module.Modules.combine;
import static io.activej.launchers.initializers.Initializers.ofEventloop;
import static io.activej.launchers.initializers.Initializers.ofPrimaryServer;
import static io.velo.RequestHandler.AUTH_COMMAND;
import static io.velo.RequestHandler.ECHO_COMMAND;
import static io.velo.RequestHandler.PING_COMMAND;
import static io.velo.RequestHandler.QUIT_COMMAND;
import static org.slf4j.LoggerFactory.getLogger;

/**
 * Manages a multi-worker server for handling network connections and processing requests.
 * This class initializes and manages worker pools, event loops, and request handlers, ensuring efficient processing of client requests.
 */
public class MultiWorkerServer extends Launcher {
    /** Creates a new multi-worker server launcher. */
    public MultiWorkerServer() {
    }

    /**
     * Properties file name for configuration.
     */
    public static final String PROPERTIES_FILE = "velo.properties";

    /**
     * Server uptime timestamp.
     */
    public static long UP_TIME;

    /**
     * Maximum number of network workers.
     * Usually network threads = slot worker threads * 2.
     */
    static final int MAX_NET_WORKERS = 32;

    /**
     * Maximum number of slot workers.
     */
    static final int MAX_SLOT_WORKERS = 32;

    /**
     * Maximum number of index workers.
     */
    static final int MAX_INDEX_WORKERS = 16;

    /**
     * Primary server for handling incoming connections.
     */
    @Inject
    PrimaryServer primaryServer;

    /**
     * Array of request handlers, one per slot worker.
     */
    @ThreadNeedLocal
    @Inject
    RequestHandler[] requestHandlerArray;

    /**
     * Array of event loops for networkers.
     */
    @ThreadNeedLocal
    Eventloop[] netWorkerEventloopArray;

    /**
     * Array of event loops for slot workers.
     */
    @ThreadNeedLocal
    Eventloop[] slotWorkerEventloopArray;

    /**
     * Socket inspector for managing socket connections.
     */
    @Inject
    SocketInspector socketInspector;

    /**
     * Refresh loader for dynamic class loading.
     */
    @Inject
    RefreshLoader refreshLoader;

    /**
     * Logger for logging information and errors.
     */
    private static final Logger log = LoggerFactory.getLogger(MultiWorkerServer.class);

    private static File pidFile;
    private static FileLock pidFileLock;
    private static FileChannel pidFileChannel;

    /**
     * Returns the lock held on the pid file (test only).
     *
     * @return the lock, or null if not held
     */
    @TestOnly
    public static FileLock getPidFileLock() {
        return pidFileLock;
    }

    /**
     * Returns the channel opened for the pid file (test only).
     *
     * @return the channel, or null if not opened
     */
    @TestOnly
    public static FileChannel getPidFileChannel() {
        return pidFileChannel;
    }

    private static final String PID_FILE_NAME = "velo.pid";

    /**
     * @param config     the configuration
     * @param doFileLock whether to do file lock
     * @return the directory file
     */
    static File dirFile(Config config, boolean doFileLock) {
        var dirPath = config.get(ofString(), "dir", "/tmp/velo-data");
        log.warn("Global config, dirPath={}", dirPath);

        var dirFile = new File(dirPath);
        if (!dirFile.exists()) {
            boolean isOk = dirFile.mkdirs();
            if (!isOk) {
                throw new RuntimeException("Create dir " + dirPath + " failed");
            }
        }

        if (doFileLock) {
            pidFile = new File(dirFile, PID_FILE_NAME);
            try {
                pidFileChannel = FileChannel.open(pidFile.toPath(), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                pidFileLock = pidFileChannel.tryLock();
                if (pidFileLock == null) {
                    throw new RuntimeException("File lock check failed, please check the dir " + dirPath);
                }

                pidFileChannel.truncate(0);
                long processId = ProcessHandle.current().pid();
                var bytes = String.valueOf(processId).getBytes();
                var buffer = ByteBuffer.wrap(bytes);
                int n = pidFileChannel.write(buffer);
                log.warn("File lock check ok, the dir {}, pid={}, write n={}", dirPath, processId, n);
            } catch (Exception e) {
                log.error("File lock check failed, please check the dir {}, error={}", dirPath, e.getMessage());
                throw new RuntimeException(e);
            }
        }

        var persistDir = new File(dirFile, "persist");
        if (!persistDir.exists()) {
            boolean isOk = persistDir.mkdirs();
            if (!isOk) {
                throw new RuntimeException("Create dir " + persistDir.getAbsolutePath() + " failed");
            }
        }

        return dirFile;
    }

    /**
     * Provides the primary reactor for the server.
     *
     * @param config the configuration
     * @return the primary reactor
     */
    @Provides
    NioReactor primaryReactor(Config config) {
        // default 10ms
        var primaryEventloop = Eventloop.builder()
                .withThreadName("primary")
                .withIdleInterval(Duration.ofMillis(ConfForGlobal.eventloopIdleMillis))
                .initialize(Initializers.ofEventloop(config.getChild("eventloop.primary")))
                .build();

        this.primaryEventloop = primaryEventloop;
        return primaryEventloop;
    }

    /**
     * Provides the worker reactor for each worker.
     *
     * @param workerId             the worker ID
     * @param throttlingController the throttling controller
     * @param config               the configuration
     * @return the worker reactor
     */
    @Provides
    @Worker
    NioReactor workerReactor(@WorkerId int workerId, OptionalDependency<ThrottlingController> throttlingController, Config config) {
        var netHandleEventloop = Eventloop.builder()
                .withThreadName("net-worker-" + workerId)
                .withIdleInterval(Duration.ofMillis(ConfForGlobal.eventloopIdleMillis))
                .initialize(ofEventloop(config.getChild("net.eventloop.worker")))
                .withInspector(throttlingController.orElse(null))
                .build();

        netWorkerEventloopArray[workerId] = netHandleEventloop;

        return netHandleEventloop;
    }

    /**
     * Provides the worker pool for managing workers.
     *
     * @param workerPools the worker pools
     * @param config      the configuration
     * @return the worker pool
     */
    @Provides
    WorkerPool workerPool(WorkerPools workerPools, Config config) {
        int netWorkers = config.get(ofInteger(), "netWorkers", 1);
        netWorkerEventloopArray = new Eventloop[netWorkers];

        // for unit test
        if (workerPools == null) {
            return null;
        }

        // already checked in beforeCreateHandler
        return workerPools.createPool(netWorkers);
    }

    /**
     * Provides the primary server for handling incoming connections.
     *
     * @param primaryReactor the primary reactor
     * @param workerServers  the worker servers
     * @param config         the configuration
     * @return the primary server
     */
    @Provides
    PrimaryServer primaryServer(NioReactor primaryReactor, WorkerPool.Instances<SimpleServer> workerServers, Config config) {
        return PrimaryServer.builder(primaryReactor, workerServers.getList())
                .initialize(ofPrimaryServer(config.getChild("net")))
                .build();
    }

    /**
     * Wraps the HTTP response with the given reply.
     *
     * @param reply the reply to wrap
     * @return the wrapped HTTP response as a ByteBuf
     */
    ByteBuf wrapHttpResponse(Reply reply) {
        byte[] array;

        boolean isError = reply instanceof ErrorReply;
        boolean isNil = reply instanceof NilReply;
        if (isNil) {
            array = HttpHeaderBody.BODY_404;
        } else {
            array = reply.bufferAsHttp().array();
        }

        if (isError && (reply == ErrorReply.NO_AUTH || reply == ErrorReply.AUTH_FAILED || reply == ErrorReply.ACL_PERMIT_LIMIT)) {
            // response 401
            return ByteBuf.wrapForReading(HttpHeaderBody.HEADER_401);
        }

        byte[] contentLengthBytes = String.valueOf(array.length).getBytes();

        var headerPrefix = isError ? HttpHeaderBody.HEADER_PREFIX_500 : (isNil ? HttpHeaderBody.HEADER_PREFIX_404 : HttpHeaderBody.HEADER_PREFIX_200);
        var withHeaderLength = headerPrefix.length + contentLengthBytes.length + HttpHeaderBody.HEADER_SUFFIX.length + array.length;
        var withHeaderBytes = new byte[withHeaderLength];

        var httpBuf = ByteBuf.wrapForWriting(withHeaderBytes);
        httpBuf.write(headerPrefix);
        httpBuf.write(contentLengthBytes);
        httpBuf.write(HttpHeaderBody.HEADER_SUFFIX);
        httpBuf.write(array);
        return httpBuf;
    }

    /**
     * Checks if the cluster slots are valid for the given list of slots with key hashes.
     *
     * @param slotWithKeyHashList the list of slots with key hashes
     * @return an error reply if the slots are invalid, null otherwise
     */
    @VisibleForTesting
    ErrorReply checkClusterSlot(ArrayList<BaseCommand.SlotWithKeyHash> slotWithKeyHashList) {
        // one snapshot per request, never one per key — no MultiShard monitor on the request hot path
        var topologyService = LocalPersist.getInstance().getTopologyService();
        if (topologyService == null) {
            return ErrorReply.CLUSTER_SLOT_NOT_SET;
        }

        var snapshot = topologyService.current();
        var mySelfShard = snapshot.mySelf();
        if (mySelfShard == null) {
            return ErrorReply.CLUSTER_SLOT_NOT_SET;
        }

        boolean isIncludeMySelfShard = false;
        ShardView movedToShard = null;
        int movedToClientSlot = 0;
        for (var slotWithKeyHash : slotWithKeyHashList) {
            var toClientSlot = slotWithKeyHash.toClientSlot();
            if (toClientSlot == BaseCommand.SlotWithKeyHash.IGNORE_TO_CLIENT_SLOT) {
                continue;
            }

            var expectRequestShard = snapshot.slotToShard()[toClientSlot];
            if (expectRequestShard == null) {
                return ErrorReply.CLUSTER_SLOT_NOT_SET;
            }

            if (expectRequestShard.shardIndex() != mySelfShard.shardIndex()) {
                if (movedToShard == null) {
                    movedToShard = expectRequestShard;
                    movedToClientSlot = toClientSlot;
                } else {
                    if (expectRequestShard.shardIndex() != movedToShard.shardIndex()) {
                        return ErrorReply.CLUSTER_SLOT_CROSS_SHARDS;
                    }
                }
            } else {
                isIncludeMySelfShard = true;
            }
        }

        if (movedToShard != null) {
            if (isIncludeMySelfShard) {
                return ErrorReply.CLUSTER_SLOT_CROSS_SHARDS;
            }

            return ErrorReply.clusterMoved(movedToClientSlot, movedToShard.masterHost(), movedToShard.masterPort());
        }

        return null;
    }

    private final Debug debug = Debug.getInstance();

    private Promise<ByteBuf> handleFast(Request request, String cmd, ITcpSocket socket) {
        var data = request.getData();
        switch (cmd) {
            case ECHO_COMMAND -> {
                if (data.length == 2) {
                    return Promise.of(new BulkReply(data[1]).buffer());
                } else {
                    // redis-aligned: handleFast bypasses the serializeReply FORMAT refinement,
                    // so the WRONG_NUMBER reply is built here directly, like redis arity errors
                    return Promise.of(ErrorReply.WRONG_NUMBER(cmd).buffer());
                }
            }
            case PING_COMMAND -> {
                if (data.length == 1) {
                    return Promise.of(PongReply.INSTANCE.buffer());
                } else if (data.length == 2) {
                    var messageBytes = data[1];
                    return Promise.of(new BulkReply(messageBytes).buffer());
                } else {
                    // redis-aligned: ping allows 0 or 1 args only, handleFast bypasses the
                    // serializeReply FORMAT refinement, so build the WRONG_NUMBER reply here
                    return Promise.of(ErrorReply.WRONG_NUMBER(cmd).buffer());
                }
            }
        }

        if (debug.logCmd) {
            if (data.length == 1) {
                log.info("Request cmd={}", cmd);
            } else {
                var sb = new StringBuilder();
                sb.append("Request cmd=").append(cmd).append(" ");
                for (int i = 1; i < data.length; i++) {
                    sb.append(new String(data[i])).append(" ");
                }
                log.info(sb.toString());
            }
        }

        return null;
    }

    private static final String SHUTDOWN_COMMAND = "shutdown";
    private final AtomicBoolean shutdownRequested = new AtomicBoolean();

    @VisibleForTesting
    volatile Runnable shutdownHandler = this::shutdown;

    private Promise<ByteBuf> handleShutdown(Request request) {
        if (!isShutdownArgsValid(request.getData())) {
            // genuine syntax error, redis-aligned; NOT the FORMAT marker, handleFast bypasses
            // the serializeReply refinement
            return Promise.of(ErrorReply.SYNTAX.buffer());
        }

        if (shutdownRequested.compareAndSet(false, true)) {
            requestShutdownAfterReply();
        }
        return Promise.of(OKReply.INSTANCE.buffer());
    }

    private static boolean isShutdownArgsValid(byte[][] data) {
        boolean hasSaveOption = false;
        for (int i = 1; i < data.length; i++) {
            var option = new String(data[i]).toLowerCase(Locale.ROOT);
            switch (option) {
                case "save", "nosave" -> {
                    if (hasSaveOption) {
                        return false;
                    }
                    hasSaveOption = true;
                }
                case "now", "force" -> {
                }
                default -> {
                    return false;
                }
            }
        }
        return true;
    }

    private void requestShutdownAfterReply() {
        var thread = new Thread(() -> {
            try {
                TimeUnit.MILLISECONDS.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            shutdownHandler.run();
        }, "shutdown-command");
        thread.setDaemon(true);
        thread.start();
    }

    private Promise<ByteBuf> handleQuit(ITcpSocket socket) {
        ((TcpSocket) socket).getReactor().submit(socket::close);
        return Promise.of(OKReply.INSTANCE.buffer());
    }

    private Promise<ByteBuf> handleReplRequest(Request request, ITcpSocket socket) {
        var slotRemote = request.getSingleSlot();

        int i = slotRemote % requestHandlerArray.length;
        var targetHandler = requestHandlerArray[i];

        var otherNetWorkerEventloop = slotWorkerEventloopArray[i];
        return getByteBufPromiseByOtherEventloop(request, socket, targetHandler, otherNetWorkerEventloop);
    }

    /**
     * @param request the request to handle
     * @param socket  the client socket
     * @return a promise of the response as a ByteBuf
     */
    Promise<ByteBuf> handleRequest(Request request, ITcpSocket socket) {
        return handleRequest(request, socket, null, 0);
    }

    private Promise<ByteBuf> handleRequest(Request request, ITcpSocket socket,
                                           @Nullable SlotBatch[] pendingByWorker, int pipelineIndex) {
        if (request.isRepl()) {
            return handleReplRequest(request, socket);
        }

        var cmd = request.cmd();
        if (cmd.equals(QUIT_COMMAND)) {
            return handleQuit(socket);
        }

        if (SocketInspector.getAuthUser(socket) == null && ConfForGlobal.PASSWORD != null) {
            if (!cmd.equals(AUTH_COMMAND) && !cmd.equals("hello")) {
                return Promise.of(ErrorReply.NO_AUTH.buffer());
            }
        }

        request.setU(BaseCommand.getAuthU(socket));
        var aclCheckResult = request.isAclCheckOk();
        if (!aclCheckResult.asBoolean()) {
            var username = request.getU() != null ? request.getU().getUser() : "N/A";
            var clientInfo = ((TcpSocket) socket).getRemoteAddress().toString();
            var reason = aclCheckResult.isKeyFail() ? "key" : "command";
            AclUsers.recordAclLog(reason, "io-loop", cmd, username, clientInfo);
            return Promise.of(
                    aclCheckResult.isKeyFail() ?
                            ErrorReply.ACL_PERMIT_KEY_LIMIT.buffer()
                            : ErrorReply.ACL_PERMIT_LIMIT.buffer()
            );
        }

        if (cmd.equals(SHUTDOWN_COMMAND)) {
            return handleShutdown(request);
        }

        var r = handleFast(request, cmd, socket);
        if (r != null) {
            return r;
        }

        if (SocketInspector.isConnectionReadonly(socket) && Category.isWriteCmd(cmd)) {
            return Promise.of(ErrorReply.READONLY.buffer());
        }

        if (ConfForGlobal.clusterEnabled || !request.hasSingleSlotWithKeyHash()) {
            var slotWithKeyHashList = request.getSlotWithKeyHashList();
            if (ConfForGlobal.clusterEnabled && slotWithKeyHashList != null) {
                var checkResult = checkClusterSlot(slotWithKeyHashList);
                if (checkResult != null) {
                    return Promise.of(checkResult.buffer());
                }
            }

            // some cmd already set a cross-slot flag
            if (!request.isCrossRequestWorker()) {
                if (slotWithKeyHashList != null && slotWithKeyHashList.size() > 1 && !request.isRepl()) {
                    // check if cross-threads
                    int expectRequestWorkerId = -1;
                    for (var slotWithKeyHash : slotWithKeyHashList) {
                        int slot = slotWithKeyHash.slot();
                        var expectRequestWorkerIdInner = slot % requestHandlerArray.length;
                        if (expectRequestWorkerId == -1) {
                            expectRequestWorkerId = expectRequestWorkerIdInner;
                        }
                        if (expectRequestWorkerId != expectRequestWorkerIdInner) {
                            request.setCrossRequestWorker(true);
                            break;
                        }
                    }
                }
            }
        }

        var veloUserData = SocketInspector.createUserDataIfNotSet(socket);

        var firstSlot = request.getSingleSlot();
        if (isReuseNetWorkerEventloop) {
            var targetHandler = requestHandlerArray[0];
            var result = targetHandler.handle(request, socket);
            if (result instanceof AsyncReply asyncReply) {
                return transferAsyncReply(request, asyncReply, socket);
            }

            if (result instanceof Reply reply && !(reply instanceof ErrorReply)) {
                applyAttributions(request, socket);
            }
            if (result instanceof Reply) {
                dropUnsatisfiableWaitSlots(request, socket);
            }

            if (veloUserData.replyMode != VeloUserDataInSocket.ReplyMode.on) {
                // CLIENT REPLY OFF/SKIP: this command's reply is discarded, never written, so a
                // pending CLIENT KILL self-close (Redis CLOSE_AFTER_REPLY) has nothing left to
                // wait for — onWrite would never see it. Redis closes on a discarded reply too.
                if (socketInspector != null && socket instanceof TcpSocket tcpSocket) {
                    socketInspector.closeIfReplySuppressed(tcpSocket);
                }
                return Promise.of(ByteBuf.empty());
            }

            return switch (result) {
                case null -> Promise.of(null);
                case Reply reply -> Promise.of(serializeReply(request, reply, veloUserData.isResp3));
                default -> throw new IllegalStateException("Unexpected command result: " + result);
            };
        }

        RequestHandler targetHandler;
        int i;
        if (firstSlot == Request.SLOT_CAN_HANDLE_BY_ANY_WORKER) {
            i = ThreadLocalRandom.current().nextInt(requestHandlerArray.length);
            targetHandler = requestHandlerArray[i];
        } else {
            i = firstSlot % requestHandlerArray.length;
            targetHandler = requestHandlerArray[i];
        }

        var otherNetWorkerEventloop = slotWorkerEventloopArray[i];
        if (pendingByWorker != null && !isMockHandle) {
            var batch = pendingByWorker[i];
            if (batch == null) {
                batch = acquireNetWorkerScratch().borrowBatch();
                pendingByWorker[i] = batch;
            }
            batch.add(pipelineIndex, request);
            return null;
        }
        return getByteBufPromiseByOtherEventloop(request, socket, targetHandler, otherNetWorkerEventloop);
    }

    /**
     * Flag indicating whether the handle is mocked for testing.
     */
    @TestOnly
    boolean isMockHandle = false;

    private ByteBuf serializeReply(Request request, Reply reply, boolean isResp3) {
        if (reply == null) {
            return null;
        }
        // identity comparison: FORMAT is the wrong-arity placeholder marker, refined into the
        // redis-style WRONG_NUMBER here; a genuine ErrorReply.SYNTAX must stay "syntax error"
        if (reply == ErrorReply.FORMAT) {
            reply = ErrorReply.WRONG_NUMBER(request.cmd());
        }
        return request.isHttp() ?
                wrapHttpResponse(reply) :
                (isResp3 ? reply.bufferAsResp3() : reply.buffer());
    }

    private ByteBuf serializeError(Request request, Exception e) {
        var msg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        var errorReply = new ErrorReply(msg);
        return request.isHttp() ? wrapHttpResponse(errorReply) : errorReply.buffer();
    }

    /**
     * @param request         the request to handle
     * @param socket          the client socket
     * @param targetHandler   the target request handler
     * @param targetEventloop the target event loop
     * @return a promise of the response as a ByteBuf
     */
    @VisibleForTesting
    Promise<ByteBuf> getByteBufPromiseByOtherEventloop(Request request, ITcpSocket socket, RequestHandler targetHandler,
                                                       Eventloop targetEventloop) {
        if (isMockHandle) {
            return Promise.of(ByteBuf.empty());
        }

        var callerReactor = Reactor.getCurrentReactorOrNull();
        var p = new SettablePromise<Reply>();
        targetEventloop.execute(() -> {
            try {
                switch (targetHandler.handle(request, socket)) {
                    case null -> completeOnReactor(callerReactor, p, null, null);
                    case Reply reply -> completeOnReactor(callerReactor, p, reply, null);
                    case AsyncReply asyncReply -> asyncReply.pipeTo((reply, ex) ->
                            completeOnReactor(callerReactor, p, reply, ex));
                }
            } catch (Throwable t) {
                completeOnReactor(callerReactor, p, null,
                        t instanceof Exception ex ? ex : new RuntimeException(t));
            }
        });

        return p.map((reply, e) -> {
            var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
            if (e == null && reply != null && !(reply instanceof ErrorReply)) {
                applyAttributions(request, socket);
            }
            if (e == null && reply != null) {
                dropUnsatisfiableWaitSlots(request, socket);
            }

            if (veloUserData.replyMode != VeloUserDataInSocket.ReplyMode.on) {
                // CLIENT REPLY OFF/SKIP — see the note on the matching branch above
                if (socketInspector != null && socket instanceof TcpSocket tcpSocket) {
                    socketInspector.closeIfReplySuppressed(tcpSocket);
                }
                return ByteBuf.empty();
            }

            if (e != null) {
                return serializeError(request, e);
            }

            return serializeReply(request, reply, veloUserData.isResp3);
        });
    }

    /**
     * Flat per-slot-worker batch container for a single pipeline.
     * Invariants:
     * - Indices/requests are populated solely on the caller net-worker thread before dispatch.
     * - Target handler execution occurs strictly on targetEventloop; results/errors are published
     *   before callerReactor runs completeBatchOnReactor (happens-before via execute / AtomicInteger).
     * - errors is allocated lazily on the first error so happy-path batches avoid Exception[] allocation.
     */
    private static final int SLOT_BATCH_POOL_SIZE = 64;

    private static final class NetWorkerScratch {
        final SlotBatch[] pendingByWorker;
        final SlotBatch[] pool = new SlotBatch[SLOT_BATCH_POOL_SIZE];
        int poolTop;

        NetWorkerScratch(int workerCount) {
            this.pendingByWorker = new SlotBatch[workerCount];
        }

        SlotBatch borrowBatch() {
            if (poolTop > 0) {
                var b = pool[--poolTop];
                pool[poolTop] = null;
                return b;
            }
            var b = new SlotBatch(8);
            b.owner = this;
            return b;
        }

        void releaseBatch(SlotBatch batch) {
            if (poolTop < pool.length) {
                batch.reset();
                pool[poolTop++] = batch;
            }
        }
    }

    private static final class SlotBatch {
        NetWorkerScratch owner;
        int[] indices;
        Request[] requests;
        Object[] results;
        private Exception[] errors;
        int size;

        SlotBatch(int initialCapacity) {
            this.indices = new int[initialCapacity];
            this.requests = new Request[initialCapacity];
        }

        void add(int index, Request request) {
            int s = size;
            if (s == indices.length) {
                int newCap = s << 1;
                indices = Arrays.copyOf(indices, newCap);
                requests = Arrays.copyOf(requests, newCap);
            }
            indices[s] = index;
            requests[s] = request;
            size = s + 1;
        }

        void initResults() {
            if (results == null || results.length < size) {
                this.results = new Object[Math.max(size, indices.length)];
            }
        }

        void reset() {
            int s = size;
            if (s > 0) {
                Arrays.fill(requests, 0, s, null);
                if (results != null) {
                    Arrays.fill(results, 0, s, null);
                }
            }
            errors = null;
            size = 0;
        }

        synchronized void setError(int idx, Exception ex) {
            if (errors == null) {
                errors = new Exception[size];
            }
            errors[idx] = ex;
        }

        Exception errorAt(int idx) {
            var errs = errors;
            return errs == null ? null : errs[idx];
        }
    }

    private static final int MAX_PENDING_WORKER_SPAN = 256;

    private record PendingByWorkerIndex(long minId, NetWorkerScratch[] byOffset, boolean complete) {
        static final PendingByWorkerIndex EMPTY = new PendingByWorkerIndex(0L, new NetWorkerScratch[0], true);
    }

    private final ThreadLocal<NetWorkerScratch> pendingByWorkerFallback = new ThreadLocal<>();
    private final HashMap<Long, NetWorkerScratch> pendingByWorkerMap = new HashMap<>();
    private volatile PendingByWorkerIndex pendingByWorkerIndex = PendingByWorkerIndex.EMPTY;

    private NetWorkerScratch acquireNetWorkerScratch() {
        int len = requestHandlerArray.length;
        long tid = Thread.currentThread().threadId();
        var idx = pendingByWorkerIndex;
        long off = tid - idx.minId;
        if (off >= 0 && off < idx.byOffset.length) {
            var s = idx.byOffset[(int) off];
            if (s != null && s.pendingByWorker.length == len) {
                return s;
            }
        }
        if (!idx.complete) {
            var s = pendingByWorkerFallback.get();
            if (s != null && s.pendingByWorker.length == len) {
                return s;
            }
        }
        return registerNetWorkerScratch(tid, len);
    }

    private synchronized NetWorkerScratch registerNetWorkerScratch(long tid, int len) {
        var existing = pendingByWorkerMap.get(tid);
        if (existing != null && existing.pendingByWorker.length == len) {
            return existing;
        }
        var scratch = new NetWorkerScratch(len);
        pendingByWorkerMap.put(tid, scratch);
        long minId = Long.MAX_VALUE;
        long maxId = Long.MIN_VALUE;
        for (long key : pendingByWorkerMap.keySet()) {
            if (key < minId) {
                minId = key;
            }
            if (key > maxId) {
                maxId = key;
            }
        }
        long span = maxId - minId + 1;
        if (span > 0 && span <= MAX_PENDING_WORKER_SPAN) {
            var table = new NetWorkerScratch[(int) span];
            for (var entry : pendingByWorkerMap.entrySet()) {
                table[(int) (entry.getKey() - minId)] = entry.getValue();
            }
            pendingByWorkerIndex = new PendingByWorkerIndex(minId, table, true);
        } else {
            pendingByWorkerIndex = new PendingByWorkerIndex(0L, new NetWorkerScratch[0], false);
            pendingByWorkerFallback.set(scratch);
        }
        return scratch;
    }

    private void completeBatchOnReactor(Reactor reactor, SlotBatch batch, ITcpSocket socket,
                                        Object[] outItems, int[] pipelineRemaining,
                                        SettablePromise<ByteBuf> outPromise) {
        Runnable finish = () -> {
            var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
            int n = batch.size;
            var results = batch.results;
            for (int k = 0; k < n; k++) {
                var request = batch.requests[k];
                var reply = (Reply) results[k];
                var e = batch.errorAt(k);

                if (e == null && reply != null && !(reply instanceof ErrorReply)) {
                    applyAttributions(request, socket);
                }
                if (e == null && reply != null) {
                    dropUnsatisfiableWaitSlots(request, socket);
                }

                if (veloUserData.replyMode == VeloUserDataInSocket.ReplyMode.on
                        && e == null && !request.isHttp() && !veloUserData.isResp3
                        && reply instanceof BulkReply) {
                    // Defer BulkReply encoding so mergePipelineItems writes directly into the single
                    // merged pipeline buffer, skipping intermediate byte[] and ByteBuf.wrap allocations.
                    outItems[batch.indices[k]] = reply;
                    continue;
                }

                ByteBuf buf;
                if (veloUserData.replyMode != VeloUserDataInSocket.ReplyMode.on) {
                    if (socketInspector != null && socket instanceof TcpSocket tcpSocket) {
                        socketInspector.closeIfReplySuppressed(tcpSocket);
                    }
                    buf = ByteBuf.empty();
                } else if (e != null) {
                    buf = serializeError(request, e);
                } else {
                    buf = serializeReply(request, reply, veloUserData.isResp3);
                }
                outItems[batch.indices[k]] = buf;
            }
            pipelineRemaining[0] -= n;
            var owner = batch.owner;
            if (owner != null && reactor != null) {
                owner.releaseBatch(batch);
            }
            if (pipelineRemaining[0] == 0) {
                outPromise.trySet(mergePipelineItems(outItems));
            }
        };
        if (reactor == null || reactor.inReactorThread()) {
            finish.run();
        } else {
            reactor.execute(finish);
        }
    }

    private void dispatchSlotBatch(SlotBatch batch, ITcpSocket socket,
                                   RequestHandler targetHandler, Eventloop targetEventloop,
                                   Reactor callerReactor, Object[] outItems, int[] pipelineRemaining,
                                   SettablePromise<ByteBuf> outPromise) {
        int n = batch.size;
        batch.initResults();
        var results = batch.results;
        var requests = batch.requests;
        targetEventloop.execute(() -> {
            AtomicInteger remaining = null;
            int syncDone = 0;
            for (int k = 0; k < n; k++) {
                final int idx = k;
                var req = requests[k];
                try {
                    switch (targetHandler.handle(req, socket)) {
                        case null -> syncDone++;
                        case Reply reply -> {
                            results[idx] = reply;
                            syncDone++;
                        }
                        case AsyncReply asyncReply -> {
                            if (remaining == null) {
                                remaining = new AtomicInteger(n);
                            }
                            final var rem = remaining;
                            asyncReply.pipeTo((reply, ex) -> {
                                results[idx] = reply;
                                if (ex != null) {
                                    batch.setError(idx, ex);
                                }
                                if (rem.decrementAndGet() == 0) {
                                    completeBatchOnReactor(callerReactor, batch, socket,
                                            outItems, pipelineRemaining, outPromise);
                                }
                            });
                        }
                    }
                } catch (Throwable t) {
                    batch.setError(idx, t instanceof Exception ex ? ex : new RuntimeException(t));
                    syncDone++;
                }
            }
            if (remaining == null || remaining.addAndGet(-syncDone) == 0) {
                completeBatchOnReactor(callerReactor, batch, socket,
                        outItems, pipelineRemaining, outPromise);
            }
        });
    }

    private static void completeOnReactor(Reactor reactor, SettablePromise<Reply> promise, Reply reply, Exception ex) {
        if (reactor == null || reactor.inReactorThread()) {
            promise.trySet(reply, ex);
        } else {
            reactor.execute(() -> promise.trySet(reply, ex));
        }
    }

    private Promise<ByteBuf> transferAsyncReply(Request request, AsyncReply reply, ITcpSocket socket) {
        return reply.toPromiseOnCurrentReactor().map((r, e) -> {
            var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
            if (e == null && r != null && !(r instanceof ErrorReply)) {
                applyAttributions(request, socket);
            }
            if (e == null && r != null) {
                dropUnsatisfiableWaitSlots(request, socket);
            }

            if (veloUserData.replyMode != VeloUserDataInSocket.ReplyMode.on) {
                if (socketInspector != null && socket instanceof TcpSocket tcpSocket) {
                    socketInspector.closeIfReplySuppressed(tcpSocket);
                }
                return ByteBuf.empty();
            }
            if (e != null) {
                return serializeError(request, e);
            }

            return serializeReply(request, r, veloUserData.isResp3);
        });
    }

    /**
     * Applies the request's write attributions to the client's {@code WAIT} table. The table is
     * net-worker-owned: slot workers only record on the request, and this is the place that transfers
     * the record to the socket — on the net worker, before the reply is serialised, and only for a reply
     * that is neither an exception nor an {@link ErrorReply} (a failed command wrote nothing that a
     * {@code WAIT} should wait for). {@link #dropUnsatisfiableWaitSlots} is the other transfer, for a
     * {@code WAIT} that answered by rule.
     * <p>
     * Replies of pipelined commands complete in completion order, not pipeline order, so a slot keeps the
     * highest LSN recorded for it.
     *
     * @param request the request whose writes are attributed
     * @param socket  the client socket, may be null
     */
    private static void applyAttributions(Request request, ITcpSocket socket) {
        var veloUserData = SocketInspector.createUserDataIfNotSet(socket);
        if (request.writeLsn() != 0L) {
            short slot = request.writeSlot();
            veloUserData.recordLastLsn(slot, SocketInspector.currentSlotReplId(slot), request.writeLsn());
        }
        var extraWrites = request.extraWrites();
        if (extraWrites != null) {
            for (var writeAttribution : extraWrites) {
                short slot = writeAttribution.slot();
                veloUserData.recordLastLsn(slot, SocketInspector.currentSlotReplId(slot), writeAttribution.lsn());
            }
        }
    }

    /**
     * Drops the {@code WAIT} table entries the request's {@code WAIT} found unsatisfiable — a written slot that
     * was released or is as slave can never be caught up, so that {@code WAIT} answered by rule (0, or the
     * replica error). Runs on the net worker, which owns the table, when that reply is produced, the replica
     * error reply included: the table is retained across {@code WAIT} replies, so an entry left in it would
     * answer every later {@code WAIT} of the connection by the same rule. Nothing is dropped for the reply of
     * any other request.
     *
     * @param request the request whose reply is being produced
     * @param socket  the client socket, may be null
     */
    private static void dropUnsatisfiableWaitSlots(Request request, ITcpSocket socket) {
        var slots = request.waitUnsatisfiableSlots();
        if (slots != null) {
            SocketInspector.createUserDataIfNotSet(socket).dropLastLsnBySlot(slots);
        }
    }

    private static final String WAIT_COMMAND = "wait";

    /**
     * Converts an asynchronous reply into a serialized {@link ByteBuf} promise on the current reactor.
     *
     * @param request the request that generated the reply
     * @param reply   the asynchronous reply
     * @param isResp3 true if the reply should be formatted in RESP3, false otherwise
     * @return a promise of the response as a ByteBuf
     */
    @VisibleForTesting
    public Promise<ByteBuf> transferAsyncReply(Request request, AsyncReply reply, boolean isResp3) {
        return reply.toPromiseOnCurrentReactor().map((r, e) -> {
            if (e != null) {
                return serializeError(request, e);
            }

            return serializeReply(request, r, isResp3);
        });
    }

    private static boolean isConnectionStateCommand(String cmd) {
        return RequestHandler.AUTH_COMMAND.equals(cmd)
                || "hello".equals(cmd)
                || "readonly".equals(cmd)
                || "readwrite".equals(cmd)
                // WAIT is a barrier: it has to run after the writes of the preceding pipelined commands,
                // otherwise it snapshots an incomplete set of writes
                || WAIT_COMMAND.equals(cmd);
    }

    /**
     * @param pipeline   the pipeline of requests to handle
     * @param socket     the client socket
     * @param slotNumber the slot number for the requests
     * @return a promise of the response as a ByteBuf
     */
    Promise<ByteBuf> handlePipeline(@NotNull ArrayList<Request> pipeline, ITcpSocket socket, short slotNumber) {
        // pipeline is never empty: RequestDecoder.tryDecode returns null (not an empty list)
        // when no complete request is available, so mapAsync only ever receives a non-empty list.
        int size = pipeline.size();
        boolean hasConnectionStateCommand = false;
        String lastCmd = "";
        for (int i = 0; i < size; i++) {
            var request = pipeline.get(i);
            var cmd = request.cmd();
            lastCmd = cmd;
            request.setSlotNumber(slotNumber);
            requestHandlerArray[0].parseSlots(request, cmd);
            if (!hasConnectionStateCommand && isConnectionStateCommand(cmd)) {
                hasConnectionStateCommand = true;
            }
        }
        SocketInspector.updateLastSendCommand(socket, lastCmd, size);

        if (size == 1) {
            return handleRequest(pipeline.getFirst(), socket);
        }

        if (!hasConnectionStateCommand) {
            if (!isReuseNetWorkerEventloop && !isMockHandle) {
                var outItems = new Object[size];
                var remaining = new int[]{size};
                var outPromise = new SettablePromise<ByteBuf>();
                SlotBatch[] pendingByWorker = acquireNetWorkerScratch().pendingByWorker;
                try {
                    for (int i = 0; i < size; i++) {
                        var p = handleRequest(pipeline.get(i), socket, pendingByWorker, i);
                        if (p != null) {
                            final int idx = i;
                            if (p.isComplete()) {
                                outItems[idx] = p.getResult();
                                remaining[0]--;
                            } else {
                                p.whenComplete((buf, ex) -> {
                                    if (ex != null) {
                                        outPromise.trySetException(ex);
                                        return;
                                    }
                                    outItems[idx] = buf;
                                    if (--remaining[0] == 0) {
                                        outPromise.trySet(mergePipelineItems(outItems));
                                    }
                                });
                            }
                        }
                    }
                    var callerReactor = Reactor.getCurrentReactorOrNull();
                    for (int w = 0; w < pendingByWorker.length; w++) {
                        var batch = pendingByWorker[w];
                        if (batch != null) {
                            pendingByWorker[w] = null;
                            dispatchSlotBatch(batch, socket, requestHandlerArray[w], slotWorkerEventloopArray[w],
                                    callerReactor, outItems, remaining, outPromise);
                        }
                    }
                } finally {
                    Arrays.fill(pendingByWorker, null);
                }
                if (remaining[0] == 0 && !outPromise.isComplete()) {
                    outPromise.set(mergePipelineItems(outItems));
                }
                return outPromise;
            }
            Promise<ByteBuf>[] promiseN = new Promise[size];
            for (int i = 0; i < size; i++) {
                promiseN[i] = handleRequest(pipeline.get(i), socket);
            }
            return allPipelineByteBuf(promiseN);
        }

        return handlePipelineSegmented(pipeline, socket, 0, new ArrayList<>(pipeline.size()));
    }

    private Promise<ByteBuf> handlePipelineSegmented(@NotNull ArrayList<Request> pipeline, ITcpSocket socket,
                                                      int startIndex, ArrayList<Promise<ByteBuf>> collected) {
        int segStart = startIndex;

        while (segStart < pipeline.size()) {
            int segEnd = segStart;
            while (segEnd < pipeline.size() && !isConnectionStateCommand(pipeline.get(segEnd).cmd())) {
                segEnd++;
            }

            for (int i = segStart; i < segEnd; i++) {
                collected.add(handleRequest(pipeline.get(i), socket));
            }

            if (segEnd < pipeline.size()) {
                int nextStart = segEnd + 1;
                int collectedBeforeBarrier = collected.size();
                int barrierIndex = segEnd;

                if (collectedBeforeBarrier > 0) {
                    // step 1: await previous segment before dispatching the barrier command
                    Promise<ByteBuf>[] beforeBarrier = collected.toArray(new Promise[0]);
                    return allPipelineByteBuf(beforeBarrier).then(firstBuf -> {
                        // step 2: dispatch the barrier command and await it
                        var statePromise = handleRequest(pipeline.get(barrierIndex), socket);
                        return statePromise.then(stateBuf -> {
                            var combined = concatTwoByteBufs(firstBuf, stateBuf);
                            if (nextStart < pipeline.size()) {
                                // step 3: continue with later entries
                                return handlePipelineSegmented(pipeline, socket, nextStart, new ArrayList<>(pipeline.size() - nextStart))
                                        .map(restBuf -> concatTwoByteBufs(combined, restBuf));
                            }
                            return Promise.of(combined);
                        });
                    });
                } else {
                    // no prior segment, dispatch barrier immediately
                    var statePromise = handleRequest(pipeline.get(barrierIndex), socket);
                    if (nextStart < pipeline.size()) {
                        return statePromise.then(stateBuf ->
                                handlePipelineSegmented(pipeline, socket, nextStart, new ArrayList<>(pipeline.size() - nextStart))
                                        .map(restBuf -> concatTwoByteBufs(stateBuf, restBuf)));
                    }
                    collected.add(statePromise);
                }
                break;
            }

            segStart = segEnd;
        }

        Promise<ByteBuf>[] array = collected.toArray(new Promise[0]);
        return allPipelineByteBuf(array);
    }

    private static ByteBuf concatTwoByteBufs(ByteBuf first, ByteBuf second) {
        int firstLen = first != null ? first.readRemaining() : 0;
        int secondLen = second != null ? second.readRemaining() : 0;
        int total = firstLen + secondLen;
        if (total == 0) {
            return ByteBuf.empty();
        }
        var result = ByteBuf.wrapForWriting(new byte[total]);
        if (first != null) {
            result.put(first);
        }
        if (second != null) {
            result.put(second);
        }
        return result;
    }

    /**
     * Combines multiple ByteBuf promises into a single ByteBuf promise.
     *
     * @param promiseN the array of ByteBuf promises
     * @return a promise of the combined ByteBuf
     */
    public static Promise<ByteBuf> allPipelineByteBuf(Promise<ByteBuf>[] promiseN) {
        return Promises.toArray(ByteBuf.class, promiseN)
                .map(MultiWorkerServer::mergePipelineByteBufs);
    }

    private static ByteBuf mergePipelineItems(Object[] items) {
        int totalN = 0;
        int nonEmptyCount = 0;
        Object single = null;
        for (var item : items) {
            if (item == null) {
                continue;
            }
            int rem;
            if (item instanceof BulkReply bulk) {
                rem = bulk.encodedLength();
            } else {
                rem = ((ByteBuf) item).readRemaining();
            }
            if (rem > 0) {
                totalN += rem;
                nonEmptyCount++;
                single = item;
            }
        }
        if (totalN == 0) {
            return ByteBuf.empty();
        }
        if (nonEmptyCount == 1) {
            return single instanceof BulkReply bulk ? bulk.buffer() : (ByteBuf) single;
        }

        var bytes = new byte[totalN];
        int pos = 0;
        for (var item : items) {
            if (item == null) {
                continue;
            }
            if (item instanceof BulkReply bulk) {
                pos = bulk.writeTo(bytes, pos);
            } else {
                var buf = (ByteBuf) item;
                int rem = buf.readRemaining();
                if (rem > 0) {
                    buf.read(bytes, pos, rem);
                    pos += rem;
                }
            }
        }
        return ByteBuf.wrapForReading(bytes);
    }

    private static ByteBuf mergePipelineByteBufs(ByteBuf[] bufs) {
        int totalN = 0;
        int nonEmptyCount = 0;
        ByteBuf singleBuf = null;
        for (var buf : bufs) {
            if (buf == null) {
                continue;
            }
            int rem = buf.readRemaining();
            if (rem > 0) {
                totalN += rem;
                nonEmptyCount++;
                singleBuf = buf;
            }
        }
        if (totalN == 0) {
            return ByteBuf.empty();
        }
        if (nonEmptyCount == 1) {
            return singleBuf;
        }

        var multiBuf = ByteBuf.wrapForWriting(new byte[totalN]);
        for (var buf : bufs) {
            if (buf == null) {
                continue;
            }
            multiBuf.put(buf);
        }
        return multiBuf;
    }

    /**
     * Provides a consumer for handling incoming TCP sockets.
     *
     * @param config the configuration
     * @return a consumer for handling TCP sockets
     */
    @Provides
    Consumer<ITcpSocket> consumer(Config config) {
        int slotNumber = config.get(ofInteger(), "slotNumber", (int) LocalPersist.DEFAULT_SLOT_NUMBER);
        return socket -> {
            var byteBufSupplier = ChannelSuppliers.prefetch(8, ChannelSuppliers.ofAsyncSupplier(socket::read, socket));
            BinaryChannelSupplier.of(byteBufSupplier)
                    .decodeStream(new RequestDecoder())
                    .mapAsync(pipeline -> handlePipeline(pipeline, socket, (short) slotNumber))
                    .streamTo(ChannelConsumers.ofSocket(socket));
        };
    }

    /**
     * @param reactor         the reactor for the worker server
     * @param socketInspector the socket inspector for managing socket connections
     * @param consumer        the consumer for handling incoming sockets
     * @param config          the configuration
     * @return a worker server
     */
    @Provides
    @Worker
    SimpleServer workerServer(NioReactor reactor, SocketInspector socketInspector, Consumer<ITcpSocket> consumer, Config config) {
        return SimpleServer.builder(reactor, consumer)
                .withSocketInspector(socketInspector)
                .build();
    }

    private static final int PORT = 7379;

    static String[] MAIN_ARGS;

    static void prepareConfig() {
        var configFilePath = configFilePath();
        var config = Config.create()
                .overrideWith(ofProperties(configFilePath, true));

        var applicationSettings = config.getChild("ApplicationSettings");
        var socketSettings = applicationSettings.getChild("SocketSettings");
        var map = socketSettings.toMap();
        log.warn("Reset socket settings={}", map);
        map.forEach((k, v) -> System.setProperty("io.activej.reactor.net.SocketSettings." + k, v));

        var serverSocketSettings = applicationSettings.getChild("ServerSocketSettings");
        var map1 = serverSocketSettings.toMap();
        log.warn("Reset server socket settings={}", map1);
        map1.forEach((k, v) -> System.setProperty("io.activej.reactor.net.ServerSocketSettings." + k, v));
    }

    private static String configFilePath() {
        String filePath;
        if (MAIN_ARGS != null && MAIN_ARGS.length > 0) {
            filePath = MAIN_ARGS[0];
        } else {
            var currentDirConfigFile = new File(Utils.projectPath("/" + PROPERTIES_FILE));
            if (currentDirConfigFile.exists()) {
                filePath = currentDirConfigFile.getAbsolutePath();
            } else {
                var x = new File(Utils.projectPath("/src/main/resources/" + PROPERTIES_FILE));
                if (x.exists()) {
                    filePath = x.getAbsolutePath();
                } else {
                    filePath = "/etc/" + PROPERTIES_FILE;
                }
            }
        }
        return filePath;
    }

    /**
     * Provides the configuration for the server.
     *
     * @return the configuration
     */
    @Provides
    Config config() {
        var configFilePath = configFilePath();
        log.warn("Config will be loaded from={}", configFilePath);

        return Config.create()
                .with("net.listenAddresses", Config.ofValue(ofInetSocketAddress(), new InetSocketAddress(PORT)))
                .overrideWith(ofClassPathProperties(PROPERTIES_FILE, true))
                .overrideWith(ofProperties(configFilePath, true))
                .overrideWith(ofSystemProperties("velo-config"));
    }

    /**
     * Provides an array of SnowFlake instances for generating unique IDs.
     *
     * @param confForSlot the configuration for slots
     * @param config      the configuration
     * @return an array of SnowFlake instances
     */
    @Provides
    SnowFlake[] snowFlakes(ConfForSlot confForSlot, Config config) {
        int slotWorkers = config.get(ofInteger(), "slotWorkers", 1);
        var snowFlakes = new SnowFlake[slotWorkers];

        for (int i = 0; i < slotWorkers; i++) {
            snowFlakes[i] = new SnowFlake(ConfForGlobal.datacenterId, ConfForGlobal.machineId);
        }
        return snowFlakes;
    }

    /**
     * Provides a refresh loader for dynamic class loading.
     *
     * @return a refresh loader
     */
    @Provides
    RefreshLoader refreshLoader() {
        var classpath = Utils.projectPath("/dyn/src");
        var cl = CachedGroovyClassLoader.getInstance();
        cl.init(GroovyClassLoader.class.getClassLoader(), classpath, null);
        return RefreshLoader.create(cl.getGcl()).addDir(Utils.projectPath("/dyn/src/io/velo"));
    }

    /**
     * Provides the module configuration for the application.
     *
     * @return the configured module
     */
    @Override
    protected final Module getModule() {
        var threadFactory = new NamedThreadFactory("net-worker");
        return combine(
                ServiceGraphModule.builder()
                        .with(Eventloop.class, ServiceAdapters.forEventloop(threadFactory))
                        .build(),
                WorkerPoolModule.create(),
                ConfigModule.builder()
                        .withEffectiveConfigLogger()
                        .build(),
                getBusinessLogicModule()
        );
    }

    /**
     * Provides the business logic module.
     *
     * @return the business logic module
     */
    protected Module getBusinessLogicModule() {
        return new InnerModule();
    }

    @Inject
    Config configInject;

    @Inject
    TaskRunnable[] scheduleRunnableArray;

    Eventloop primaryEventloop;

    PrimaryTaskRunnable primaryScheduleRunnable;

    private final LocalPersist localPersist = LocalPersist.getInstance();

    /**
     * Configures the event loop as a scheduler.
     *
     * @param slotWorkerEventloop the event loop for the slot worker
     * @param index               the index of the slot worker
     */
    private void eventloopAsScheduler(Eventloop slotWorkerEventloop, int index) {
        var taskRunnable = scheduleRunnableArray[index];
        taskRunnable.setSlotWorkerEventloop(slotWorkerEventloop);
        taskRunnable.setRequestHandler(requestHandlerArray[index]);
        taskRunnable.chargeOneSlots(localPersist.oneSlots());

        // interval 1s
        taskRunnable.arm(1000L);
    }

    @VisibleForTesting
    ShardOwner[] slotWorkerOwners;

    @VisibleForTesting
    boolean isReuseNetWorkerEventloop = false;

    @TestOnly
    // need not thread safe
    private static boolean isJvmCollectorRegistered = false;

    /**
     * Starts the application.
     *
     * @throws Exception if an error occurs during startup
     */
    @Override
    protected void onStart() throws Exception {
        // already checked in beforeCreateHandler
        int slotWorkers = configInject.get(ofInteger(), "slotWorkers", 1);
        int netWorkers = configInject.get(ofInteger(), "netWorkers", 1);

        slotWorkerEventloopArray = new Eventloop[slotWorkers];
        slotWorkerOwners = new ShardOwner[slotWorkers];

        // reuse networker thread
        if (slotWorkers == 1 && netWorkers == 1) {
            isReuseNetWorkerEventloop = true;
            logger.warn("Slot worker thread reuse net worker thread");

            var eventloop = netWorkerEventloopArray[0];
            slotWorkerEventloopArray[0] = eventloop;
            // networker eventloop is already running
            assert eventloop != null && eventloop.getEventloopThread() != null;
            var owner = new ShardOwner(0, eventloop);
            // bind synchronously on the reused loop thread, before any slot work is scheduled on it
            eventloop.submit(() -> ShardOwner.bindOnWorkerThread(owner)).get();
            slotWorkerOwners[0] = owner;

            // start schedule
            eventloopAsScheduler(eventloop, 0);
        } else {
            for (int i = 0; i < slotWorkers; i++) {
                var eventloop = Eventloop.builder()
                        .withThreadName("slot-worker-" + i)
                        .withIdleInterval(Duration.ofMillis(ConfForGlobal.eventloopIdleMillis))
                        .build();
                eventloop.keepAlive(true);

                var owner = new ShardOwner(i, eventloop);
                var waitLatch = new CountDownLatch(1);
                new Thread(() -> {
                    ShardOwner.bindOnWorkerThread(owner);
                    logger.info("Slot worker eventloop thread created, thread id={}", owner.ownerThreadId());
                    waitLatch.countDown();
                    eventloop.run();
                }).start();
                waitLatch.await();

                slotWorkerEventloopArray[i] = eventloop;
                slotWorkerOwners[i] = owner;

                // start schedule
                eventloopAsScheduler(eventloop, i);
            }
        }
        logger.info("Slot worker eventloop scheduler started");

        var aclUsers = AclUsers.getInstance();
        aclUsers.initBySlotWorkerEventloopArray(slotWorkerEventloopArray);
        aclUsers.loadAclFile();

        BlockingList.initBySlotWorkerOwners(slotWorkerOwners);
        BlockingZSet.initBySlotWorkerOwners(slotWorkerOwners);

        // start primary schedule
        primaryScheduleRunnable = new PrimaryTaskRunnable(loopCount -> {
            // load and execute groovy scripts if changed, every 10s
            if (loopCount % 10 == 0) {
                // will not throw exception
                refreshLoader.refresh();
            }
        });
        primaryScheduleRunnable.setPrimaryEventloop(primaryEventloop);
        // interval 1s
        primaryScheduleRunnable.arm(1000L);

        // bind each slot worker's snow flake, train sample job and compress stats to its owner, after the owners
        // are bound on their worker threads and before any slot work is scheduled
        for (int i = 0; i < slotWorkers; i++) {
            requestHandlerArray[i].snowFlake.bindOwner(slotWorkerOwners[i]);
            requestHandlerArray[i].trainSampleJob.bindOwner(slotWorkerOwners[i]);
            requestHandlerArray[i].compressStats.bindOwner(slotWorkerOwners[i]);
        }

        // bind slot worker runtime state (eventloop / handler / shard owner) and register scheduler
        // task runnables. replaces the old per-slot fixSlotThreadId loop; lazy slots created later
        // bind themselves via LocalPersist.ensureOneSlotInitialized(short).
        localPersist.initSlotRuntimeBindings(slotWorkerEventloopArray, requestHandlerArray, slotWorkerOwners);
        localPersist.initSlotTaskRunnables(scheduleRunnableArray);

        localPersist.startIndexHandlerPool();

        socketInspector.initByNetWorkerEventloopArray(slotWorkerEventloopArray, netWorkerEventloopArray);
        localPersist.setSocketInspector(socketInspector);

        RoleController.getInstance().resumePendingRoleTransition(error -> {
            if (error != null) {
                logger.error("Resume pending role transition failed; node remains write-fenced", error);
            }
        });

        // metrics
        if (!isJvmCollectorRegistered) {
            CollectorRegistry.defaultRegistry.register(new StandardExports());
            CollectorRegistry.defaultRegistry.register(new BufferPoolsExports());
            CollectorRegistry.defaultRegistry.register(new MemoryPoolsExports());
            CollectorRegistry.defaultRegistry.register(new GarbageCollectorExports());
            logger.info("Prometheus jvm hotspot metrics registered");
            isJvmCollectorRegistered = true;
        }

        UP_TIME = System.currentTimeMillis();
        STATIC_GLOBAL_V.resetInfoServer(configInject);

        var c = ConfForSlot.global;
        boolean isWarmUpWhenStart;
        if (c.confBucket.lruPerFd.maxSize == c.confBucket.bucketsPerSlot) {
            isWarmUpWhenStart = true;
        } else {
            isWarmUpWhenStart = configInject.get(ofBoolean(), "bucket.lruPerFd.isWarmUpWhenStart", false);
        }
        if (isWarmUpWhenStart) {
            var isWarmUpOk = localPersist.warmUp();
            if (!isWarmUpOk) {
                throw new RuntimeException("Warm up failed");
            }
        }

        localPersist.initCheck();

        for (var scheduleRunnable : scheduleRunnableArray) {
            scheduleRunnable.startDone(true);
        }
    }

    /**
     * Runs the application.
     *
     * @throws Exception if an error occurs during execution
     */
    @Override
    protected void run() throws Exception {
        awaitShutdown();
    }

    /** Flag indicating the server is shutting down. */
    public static volatile boolean isStopping = false;

    /**
     * Stops the application.
     *
     * @throws Exception if an error occurs during shutdown
     */
    @Override
    protected void onStop() throws Exception {
        isStopping = true;
        try {
            for (var requestHandler : requestHandlerArray) {
                requestHandler.stop();
            }

            for (var scheduleRunnable : scheduleRunnableArray) {
                scheduleRunnable.stop();
            }

            primaryScheduleRunnable.stop();

            if (socketInspector != null) {
                socketInspector.isServerStopped = true;
                socketInspector.socketMap.values().forEach(socket -> {
                    socket.getReactor().submit(() -> {
                        socket.close();
                        log.info("Close connected socket={}", socket.getRemoteAddress());
                    });
                });
            }

            RoleController.getInstance().cleanUp();
            var jedisPoolHolder = JedisPoolHolder.getInstance();
            jedisPoolHolder.cleanUp();

            // shut the topology writer down before slot cleanup, so no in-flight fan-out races it
            var topologyService = localPersist.getTopologyService();
            if (topologyService != null) {
                topologyService.close();
                log.info("Topology service closed");
            }

            // close local persist on each owning slot worker thread
            localPersist.cleanUpAsync().get(30, TimeUnit.SECONDS);

            var dictMap = DictMap.getInstance();
            dictMap.cleanUp();

            if (!isReuseNetWorkerEventloop) {
                for (int i = 0; i < slotWorkerEventloopArray.length; i++) {
                    var slotWorkerEventloop = slotWorkerEventloopArray[i];
                    slotWorkerEventloop.breakEventloop();

                    log.info("Slot worker {} eventloop wake up", i);
                    int finalI = i;
                    slotWorkerEventloop.execute(() -> {
                        log.info("Slot worker {} eventloop stopping", finalI);
                    });
                }
            }

            for (int i = 0; i < netWorkerEventloopArray.length; i++) {
                var netWorkerEventloop = netWorkerEventloopArray[i];
                // for unit test
                if (netWorkerEventloop == null) {
                    continue;
                }

                log.info("Net worker {} eventloop wake up", i);
                int finalI = i;
                netWorkerEventloop.execute(() -> {
                    log.info("Net worker {} eventloop stopping", finalI);
                });
            }

            log.info("Primary eventloop wake up");
            primaryEventloop.execute(() -> {
                log.info("Primary eventloop stopping");
            });

            RuntimeCpuCollector.close();
        } catch (Exception e) {
            log.error("Stop error", e);
            throw e;
        } finally {
            // release file lock
            if (pidFileLock != null) {
                try {
                    pidFileLock.release();
                    pidFileChannel.close();
                    if (!pidFile.delete()) {
                        log.error("Delete pid file failed, file={}", pidFile.getAbsolutePath());
                    }
                } catch (IOException e) {
                    log.error("Release file lock error", e);
                }
            }
        }
    }

    /**
     * Inner module class for configuring the application.
     */
    static class InnerModule extends AbstractModule {
        private final Logger logger = getLogger(getClass());

        /**
         * @param config the configuration object
         * @return the configuration for the slot
         */
        @Provides
        ConfForSlot confForSlot(Config config) throws IOException {
            // global conf
            ConfForGlobal.estimateKeyNumber = config.get(ofLong(), "estimateKeyNumber", 1_000_000L);
            log.warn("Global config, estimateKeyNumber={}", ConfForGlobal.estimateKeyNumber);
            ConfForGlobal.estimateOneValueLength = config.get(ofInteger(), "estimateOneValueLength", 200);
            log.warn("Global config, estimateOneValueLength={}", ConfForGlobal.estimateOneValueLength);
            ConfForGlobal.keyAnalysisNumberPercent = config.get(ofInteger(), "keyAnalysisNumberPercent", 1);
            log.warn("Global config, keyAnalysisNumberPercent={}", ConfForGlobal.keyAnalysisNumberPercent);

            ConfForGlobal.datacenterId = config.get(ofLong(), "datacenterId", 0L);
            ConfForGlobal.machineId = config.get(ofLong(), "machineId", 0L);
            log.warn("Global config, datacenterId={}", ConfForGlobal.datacenterId);
            log.warn("Global config, machineId={}", ConfForGlobal.machineId);

            ConfForGlobal.isValueSetUseCompression = config.get(ofBoolean(), "isValueSetUseCompression", true);
            ConfForGlobal.isOnDynTrainDictForCompression = config.get(ofBoolean(), "isOnDynTrainDictForCompression", true);
            log.warn("Global config, isValueSetUseCompression={}", ConfForGlobal.isValueSetUseCompression);
            log.warn("Global config, isOnDynTrainDictForCompression={}", ConfForGlobal.isOnDynTrainDictForCompression);

            ConfForGlobal.netListenAddress = config.get(ofString(), "net.listenAddresses", "0.0.0.0:" + PORT);
            logger.info("Net listen addresses={}", ConfForGlobal.netListenAddress);
            ConfForGlobal.eventloopIdleMillis = config.get(ofInteger(), "eventloop.idleMillis", 10);
            log.warn("Global config, eventLoopIdleMillis={}", ConfForGlobal.eventloopIdleMillis);
            if (ConfForGlobal.eventloopIdleMillis < 10 || ConfForGlobal.eventloopIdleMillis > 100) {
                throw new IllegalArgumentException("Eventloop idle millis must be between 10 and 100");
            }

            ConfForGlobal.PASSWORD = config.get(ofString(), "password", null);

            ConfForGlobal.targetAvailableZone = config.get(ofString(), "targetAvailableZone", null);
            log.warn("Global config, targetAvailableZone={}", ConfForGlobal.targetAvailableZone);

            ConfForGlobal.clusterEnabled = config.get(ofBoolean(), "clusterEnabled", false);
            log.warn("Global config, clusterEnabled={}", ConfForGlobal.clusterEnabled);

            ConfForGlobal.replicaAnnounceIp = config.get(ofString(), "replicaAnnounceIp", null);
            log.warn("Global config, replicaAnnounceIp={}", ConfForGlobal.replicaAnnounceIp);
            ConfForGlobal.replicaAnnouncePort = config.get(ofInteger(), "replicaAnnouncePort", 0);
            log.warn("Global config, replicaAnnouncePort={}", ConfForGlobal.replicaAnnouncePort);
            ConfForGlobal.sentinelReplicaPriority = config.get(ofInteger(), "replicaPriority", 100);
            log.warn("Global config, replicaPriority={}", ConfForGlobal.sentinelReplicaPriority);

            ConfForGlobal.bigStringNoMemoryCopySize = config.get(ofInteger(), "bigStringNoMemoryCopySize", 1024 * 256);
            log.warn("Global config, bigStringNoMemoryCopySize={}", ConfForGlobal.bigStringNoMemoryCopySize);

            ConfForGlobal.bigStringNoCompressMinSize = config.get(ofInteger(), "bigStringNoCompressMinSize", 1024 * 256);
            log.warn("Global config, bigStringNoCompressMinSize={}", ConfForGlobal.bigStringNoCompressMinSize);

            ConfForGlobal.bigKeyLengthCheckMinSize = config.get(ofInteger(), "bigKeyLengthCheckMinSize", 2048);
            log.warn("Global config, bigKeyLengthCheckMinSize={}", ConfForGlobal.bigKeyLengthCheckMinSize);

            ConfForGlobal.initDynConfigItems.clear();
            var dynConfig = config.getChild("dynConfig");
            if (dynConfig != null) {
                dynConfig.getChildren().forEach((k, v) -> {
                    ConfForGlobal.initDynConfigItems.put(k, v.getValue());
                });
            }
            log.warn("Global config, initDynConfigItems={}", ConfForGlobal.initDynConfigItems);
            ConfForGlobal.checkIfValid();

            DictMap.TO_COMPRESS_MIN_DATA_LENGTH = config.get(ofInteger(), "toCompressMinDataLength", 64);

            ValkeyRawConfSupport.load();

            // one slot config
            var c = ConfForSlot.from(ConfForGlobal.estimateKeyNumber);
            ConfForSlot.global = c;

            boolean debugMode = config.get(ofBoolean(), "debugMode", false);
            if (debugMode) {
                c.confBucket.bucketsPerSlot = ConfForSlot.ConfBucket.debugMode.bucketsPerSlot;
                c.confBucket.initialSplitNumber = ConfForSlot.ConfBucket.debugMode.initialSplitNumber;
                c.confBucket.lruPerFd.maxSize = ConfForSlot.ConfBucket.debugMode.bucketsPerSlot;

                c.confChunk.segmentNumberPerFd = ConfForSlot.ConfChunk.debugMode.segmentNumberPerFd;
                c.confChunk.fdPerChunk = ConfForSlot.ConfChunk.debugMode.fdPerChunk;
                c.confChunk.segmentLength = ConfForSlot.ConfChunk.debugMode.segmentLength;

                c.confWal.oneChargeBucketNumber = ConfForSlot.ConfWal.debugMode.oneChargeBucketNumber;
                c.confWal.valueSizeTrigger = ConfForSlot.ConfWal.debugMode.valueSizeTrigger;
                c.confWal.shortValueSizeTrigger = ConfForSlot.ConfWal.debugMode.shortValueSizeTrigger;
            }

            var debug = Debug.getInstance();
            debug.logCmd = config.get(ofBoolean(), "debugLogCmd", false);
            debug.logTrainDict = config.get(ofBoolean(), "debugLogTrainDict", false);
            debug.logRestore = config.get(ofBoolean(), "debugLogRestore", false);

            // override bucket conf items
            if (config.getChild("bucket.bucketsPerSlot").hasValue()) {
                c.confBucket.bucketsPerSlot = config.get(ofInteger(), "bucket.bucketsPerSlot");
            }
            if (config.getChild("bucket.initialSplitNumber").hasValue()) {
                int initialSplitNumberInt = config.get(ofInteger(), "bucket.initialSplitNumber");
                if (initialSplitNumberInt != 1 && initialSplitNumberInt != 3 && initialSplitNumberInt != 9) {
                    throw new IllegalArgumentException("bucket.initialSplitNumber must be 1, 3, or 9, given: " + initialSplitNumberInt);
                }
                c.confBucket.initialSplitNumber = (byte) initialSplitNumberInt;
            }
            if (config.getChild("bucket.onceScanMaxLoopCount").hasValue()) {
                c.confBucket.onceScanMaxLoopCount = config.get(ofInteger(), "bucket.onceScanMaxLoopCount");
            }
            var bucketLruPerFdPercent = config.get(ofInteger(), "bucket.lruPerFd.percent", 100);
            if (bucketLruPerFdPercent < 0 || bucketLruPerFdPercent > 100) {
                throw new IllegalArgumentException("Key bucket fd read lru percent be between 0 and 100");
            }
            c.confBucket.lruPerFd.maxSize = bucketLruPerFdPercent * c.confBucket.bucketsPerSlot / 100;
            c.confBucket.checkIfValid();

            // override chunk conf items
            if (config.getChild("chunk.segmentNumberPerFd").hasValue()) {
                c.confChunk.segmentNumberPerFd = config.get(ofInteger(), "chunk.segmentNumberPerFd");
            }
            if (config.getChild("chunk.fdPerChunk").hasValue()) {
                c.confChunk.fdPerChunk = Byte.parseByte(config.get("chunk.fdPerChunk"));
            }
            if (config.getChild("chunk.segmentLength").hasValue()) {
                c.confChunk.segmentLength = config.get(ofInteger(), "chunk.segmentLength");
            }
            if (config.getChild("chunk.onceReadSegmentCountWhenRepl").hasValue()) {
                c.confChunk.onceReadSegmentCountWhenRepl = config.get(ofInteger(), "chunk.onceReadSegmentCountWhenRepl");
            }
            c.confChunk.isSegmentUseCompression = config.get(ofBoolean(), "chunk.isSegmentUseCompression", false);
            c.confChunk.lruPerFd.maxSize = config.get(ofInteger(), "chunk.lruPerFd.maxSize", 0);
            c.confChunk.checkIfValid();

            // override wal conf items
            var walValueSizeTrigger = 200;
            int oneChargeBucketNumber = config.get(ofInteger(), "wal.oneChargeBucketNumber", 32);
            if (!Wal.VALID_ONE_CHARGE_BUCKET_NUMBER_LIST.contains(oneChargeBucketNumber)) {
                throw new IllegalArgumentException("Wal one charge bucket number invalid, wal one charge bucket number should be in "
                        + Wal.VALID_ONE_CHARGE_BUCKET_NUMBER_LIST);
            }
            c.confWal.oneChargeBucketNumber = oneChargeBucketNumber;
            c.confWal.valueSizeTrigger = config.get(ofInteger(), "wal.valueSizeTrigger", walValueSizeTrigger);
            c.confWal.shortValueSizeTrigger = config.get(ofInteger(), "wal.shortValueSizeTrigger", walValueSizeTrigger);
            c.confWal.atLeastDoPersistOnceIntervalMs = config.get(ofInteger(), "wal.atLeastDoPersistOnceIntervalMs", 2);
            c.confWal.checkAtLeastDoPersistOnceSizeRate = config.get(ofDouble(), "wal.checkAtLeastDoPersistOnceSizeRate", 0.8);
            if (config.getChild("wal.onceScanMaxLoopCount").hasValue()) {
                c.confWal.onceScanMaxLoopCount = config.get(ofInteger(), "wal.onceScanMaxLoopCount");
            }
            c.confWal.checkIfValid();

            // override repl conf items
            var replBinlogOneFileMB = 512;
            c.confRepl.binlogOneFileMaxLength = config.get(ofInteger(), "repl.binlogOneFileMaxLength", replBinlogOneFileMB * 1024 * 1024);
            if (c.confRepl.binlogOneFileMaxLength <= 0) {
                throw new IllegalArgumentException("repl.binlogOneFileMaxLength must be > 0, value=" + c.confRepl.binlogOneFileMaxLength +
                        " (max allowed is 2GB-1 due to int type, check for overflow)");
            }
            int binlogFileKeepMaxCountInt = config.get(ofInteger(), "repl.binlogFileKeepMaxCount", 10);
            if (binlogFileKeepMaxCountInt <= 0 || binlogFileKeepMaxCountInt > Short.MAX_VALUE) {
                throw new IllegalArgumentException("repl.binlogFileKeepMaxCount must be between 1 and " + Short.MAX_VALUE + ", given: " + binlogFileKeepMaxCountInt);
            }
            c.confRepl.binlogFileKeepMaxCount = (short) binlogFileKeepMaxCountInt;
            c.confRepl.maxReplTransferBytesPerSecond = config.get(ofLong(), "repl.maxTransferBytesPerSecond", 0L);
            c.confRepl.checkIfValid();

            // override other conf items
            c.lruBigString.maxSize = config.get(ofInteger(), "bigString.lru.maxSize", 1000);
            c.lruKeyAndCompressedValueEncoded.maxSize = config.get(ofInteger(), "kv.lru.maxSize", 100_000);
            if (c.lruKeyAndCompressedValueEncoded.maxSize <= 0) {
                throw new IllegalArgumentException("KV get lru max size can not be 0");
            }

            // important log
            logger.info("!!!!!!\n\nConfForSlot={}\n\n", c);
            return c;
        }

        /**
         * Initializes the handler before creation.
         *
         * @param confForSlot the configuration for the slot
         * @param snowFlakes  the array of SnowFlake instances
         * @param config      the configuration object
         * @return an integer indicating the result of the initialization
         * @throws IOException if an I/O error occurs
         */
        @Provides
        Integer beforeCreateHandler(ConfForSlot confForSlot, SnowFlake[] snowFlakes, Config config) throws IOException {
            int slotNumber = config.get(ofInteger(), "slotNumber", (int) LocalPersist.DEFAULT_SLOT_NUMBER);
            if (slotNumber > LocalPersist.MAX_SLOT_NUMBER) {
                throw new IllegalArgumentException("Slot number too large, slot number should be less than " + LocalPersist.MAX_SLOT_NUMBER);
            }
            if (slotNumber <= 0) {
                throw new IllegalArgumentException("Slot number should be greater than 0");
            }
            if (slotNumber != 1 && (slotNumber & (slotNumber - 1)) != 0) {
                throw new IllegalArgumentException("Slot number should be 1 or power of 2");
            }
            ConfForGlobal.slotNumber = (short) slotNumber;
            log.warn("Global config, slotNumber={}", ConfForGlobal.slotNumber);

            var cpuNumber = Runtime.getRuntime().availableProcessors();
            int netWorkers = config.get(ofInteger(), "netWorkers", 1);
            if (netWorkers <= 0) {
                throw new IllegalArgumentException("Net workers should be greater than 0");
            }
            if (netWorkers > MAX_NET_WORKERS) {
                throw new IllegalArgumentException("Net workers too large, net workers should be less than " + MAX_NET_WORKERS);
            }
            if (netWorkers > cpuNumber) {
                throw new IllegalArgumentException("Net workers should be less or equal to cpu number");
            }
            if (slotNumber < netWorkers) {
                throw new IllegalArgumentException("Net workers should <= slot number");
            }
            if (slotNumber % netWorkers != 0) {
                throw new IllegalArgumentException("Slot number should be multiple of net workers");
            }
            ConfForGlobal.netWorkers = (byte) netWorkers;
            log.warn("Global config, netWorkers={}", ConfForGlobal.netWorkers);

            int slotWorkers = config.get(ofInteger(), "slotWorkers", 1);
            if (slotWorkers <= 0) {
                throw new IllegalArgumentException("Slot workers should be greater than 0");
            }
            if (slotWorkers > MAX_SLOT_WORKERS) {
                throw new IllegalArgumentException("Slot workers too large, slot workers should be less than " + MAX_SLOT_WORKERS);
            }
            if (slotWorkers > cpuNumber) {
                throw new IllegalArgumentException("Slot workers should be less or equal to cpu number");
            }
            if (slotNumber < slotWorkers) {
                throw new IllegalArgumentException("Slot workers should <= slot number");
            }
            if (slotNumber % slotWorkers != 0) {
                throw new IllegalArgumentException("Slot number should be multiple of slot workers");
            }
            ConfForGlobal.slotWorkers = (byte) slotWorkers;
            log.warn("Global config, slotWorkers={}", ConfForGlobal.slotWorkers);

            int indexWorkers = config.get(ofInteger(), "indexWorkers", 1);
            if (indexWorkers <= 0) {
                throw new IllegalArgumentException("Index workers should be greater than 0");
            }
            if (indexWorkers > MAX_INDEX_WORKERS) {
                throw new IllegalArgumentException("Index workers too large, index workers should be less than " + MAX_INDEX_WORKERS);
            }
            if (indexWorkers > cpuNumber) {
                throw new IllegalArgumentException("Index workers should be less or equal to cpu number");
            }
            ConfForGlobal.indexWorkers = (byte) indexWorkers;
            log.warn("Global config, indexWorkers={}", ConfForGlobal.indexWorkers);

            var doFileLock = config.get(ofBoolean(), "doFileLock", true);
            var dirFile = dirFile(config, doFileLock);

            // Fixed hash seed as an environment/config parameter; must be identical across
            // restarts and across the nodes of a replication group. Unset -> legacy default.
            var keyHashSeed = config.get(ofString(), "keyHashSeed", null);
            if (keyHashSeed != null && !keyHashSeed.isBlank()) {
                KeyHash.initSeed(keyHashSeed);
                log.warn("Global config, keyHashSeed={}", keyHashSeed);
            }

            var dictMap = DictMap.getInstance();
            dictMap.initDictMap(dirFile);

            TrainSampleJob.setDictKeyPrefixEndIndex(config.get(ofInteger(), "toTrainDictWhenKeyPrefixEndIndex", 5));

            // init local persist
            // already created when inject
            var persistDir = new File(dirFile, "persist");
            var localPersist = LocalPersist.getInstance();
            localPersist.initSlots((byte) netWorkers, (short) slotNumber, snowFlakes, persistDir,
                    config.getChild("persist"), (byte) slotWorkers);
            // Load WAL files before PrimaryServer starts accepting connections to avoid
            // racing walLazyReadFromFile() with slot-worker writes on the shared RandomAccessFile.
            var isWalLazyReadOk = localPersist.walLazyRead();
            if (!isWalLazyReadOk) {
                throw new RuntimeException("Wal lazy read from file failed");
            }

            boolean debugMode = config.get(ofBoolean(), "debugMode", false);
            if (debugMode) {
                localPersist.debugMode();
            }

            return 0;
        }

        /**
         * Provides an array of request handlers.
         *
         * @param snowFlakes          the array of SnowFlake instances
         * @param beforeCreateHandler the result of the handler initialization
         * @param config              the configuration object
         * @return an array of request handlers
         */
        @Provides
        RequestHandler[] requestHandlerArray(SnowFlake[] snowFlakes, Integer beforeCreateHandler, Config config) {
            int slotNumber = config.get(ofInteger(), "slotNumber", (int) LocalPersist.DEFAULT_SLOT_NUMBER);
            int slotWorkers = config.get(ofInteger(), "slotWorkers", 1);

            var list = new RequestHandler[slotWorkers];
            for (int i = 0; i < slotWorkers; i++) {
                list[i] = new RequestHandler((byte) i, (byte) slotWorkers, (short) slotNumber, snowFlakes[i], config);
            }
            return list;
        }

        /**
         * Provides an array of task runnable.
         *
         * @param beforeCreateHandler the result of the handler initialization
         * @param config              the configuration object
         * @return an array of task runnable
         */
        @Provides
        TaskRunnable[] scheduleRunnableArray(Integer beforeCreateHandler, Config config) {
            int slotWorkers = config.get(ofInteger(), "slotWorkers", 1);
            var list = new TaskRunnable[slotWorkers];
            for (int i = 0; i < slotWorkers; i++) {
                list[i] = new TaskRunnable((byte) i, (byte) slotWorkers);
            }
            return list;
        }

        /**
         * Provides a socket inspector.
         *
         * @param config the configuration object
         * @return the socket inspector
         */
        @Provides
        SocketInspector socketInspector(Config config) {
            int maxConnections = config.get(ofInteger(), "net.maxConnections", 1000);
            if (maxConnections <= 0) {
                throw new IllegalArgumentException("net.maxConnections must be > 0, given: " + maxConnections);
            }

            // Size the per-worker counter arrays up front (bug 66): the SimpleServer is wired with this
            // inspector at DI time and can accept before onStart's initByNetWorkerEventloopArray runs.
            int netWorkers = config.get(ofInteger(), "netWorkers", 1);
            int slotWorkers = config.get(ofInteger(), "slotWorkers", 1);
            var r = new SocketInspector(netWorkers, slotWorkers);
            r.setMaxConnections(maxConnections);
            MultiWorkerServer.STATIC_GLOBAL_V.socketInspector = r;
            return r;
        }
    }

    /**
     * Entry point. Prepares configuration and launches the server.
     *
     * @param args command line arguments forwarded to the launcher
     * @throws Exception if the server fails to start
     */
    public static void main(String[] args) throws Exception {
        MAIN_ARGS = args;
        prepareConfig();
        Launcher launcher = new MultiWorkerServer();
        launcher.launch(args);
    }

    /**
     * Holds global static variables and methods for the server.
     */
    public static class StaticGlobalV {
        /** Creates a new global static holder. */
        public StaticGlobalV() {
        }

        /**
         * The socket inspector for managing socket connections.
         */
        public volatile SocketInspector socketInspector;

        /**
         * List of information about the server.
         */
        private volatile List<Tuple2<String, String>> infoServerList = List.of();

        /**
         * Returns a copy of the server information list.
         *
         * @return a copy of the server information list
         */
        public List<Tuple2<String, String>> getInfoServerList() {
            return new ArrayList<>(infoServerList);
        }

        /**
         * Resets the server information list with the current configuration.
         *
         * @param config the configuration object
         */
        @VisibleForTesting
        void resetInfoServer(Config config) {
            var newList = new ArrayList<Tuple2<String, String>>();
            newList.add(new Tuple2<>("version", ConfForGlobal.VELO_VERSION));
            newList.add(new Tuple2<>("redis_mode", ConfForGlobal.clusterEnabled ? "cluster" : "standalone"));

            var platform = Platform.getNativePlatform();
            // Linux 5.19.0-50-generic x86_64
            var osLower = platform.getOS().toString();
            var osStr = osLower.substring(0, 1).toUpperCase() + osLower.substring(1) + " " +
                    platform.getVersion() + " " + platform.getCPU().name().toLowerCase();
            newList.add(new Tuple2<>("os", osStr));
            newList.add(new Tuple2<>("arch_bits", platform.is64Bit() ? "64" : "32"));
            newList.add(new Tuple2<>("multiplexing_api", "epoll"));
            newList.add(new Tuple2<>("java_version", System.getProperty("java.version")));

            // INFO listener0 / tcp_port report the bound interface (the raw listen address),
            // not the externally-announced one — matching Redis INFO semantics. Use the
            // centralized parser instead of hand-rolled split(":") so malformed input
            // surfaces as a clear IllegalArgumentException instead of ArrayIndexOutOfBounds.
            var bindHp = HostAndPort.parse(ConfForGlobal.netListenAddress);
            newList.add(new Tuple2<>("tcp_port", Integer.toString(bindHp.port)));
            newList.add(new Tuple2<>("listener0", "name=tcp,bind=" + bindHp.host + ",port=" + bindHp.port));
            newList.add(new Tuple2<>("server_time_usec", String.valueOf(UP_TIME * 1000)));

            var slotWorkers = config.get(ofInteger(), "slotWorkers", 1);
            newList.add(new Tuple2<>("io_threads_active", slotWorkers.toString()));

            long processId = ProcessHandle.current().pid();
            newList.add(new Tuple2<>("process_id", String.valueOf(processId)));
            newList.add(new Tuple2<>("process_supervised", "no"));
            this.infoServerList = List.copyOf(newList);
        }


    }

    /**
     * Static instance of the global variables and methods.
     */
    public static final StaticGlobalV STATIC_GLOBAL_V = new StaticGlobalV();
}
