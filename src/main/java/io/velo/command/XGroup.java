package io.velo.command;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.luben.zstd.Zstd;
import io.activej.promise.Promise;
import io.activej.promise.Promises;
import io.activej.promise.SettablePromise;
import io.activej.net.socket.tcp.ITcpSocket;
import io.activej.net.socket.tcp.TcpSocket;
import io.netty.buffer.Unpooled;
import io.velo.*;
import io.velo.decode.Request;
import io.velo.persist.*;
import io.velo.repl.*;
import io.velo.repl.content.*;
import io.velo.repl.incremental.XBigStrings;
import io.velo.repl.incremental.XSkipApply;
import io.velo.repl.support.JedisPoolHolder;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.ErrorReply;
import io.velo.reply.NilReply;
import io.velo.reply.Reply;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.function.Supplier;

import static io.velo.repl.ReplType.*;

/**
 * Handles Velo master-slave replications.
 */
public class XGroup extends BaseCommand {
    private static final int MAX_HELLO_ADDRESS_LENGTH = 256;

    /**
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public XGroup(String cmd, byte[][] data, ITcpSocket socket) {
        super(cmd, data, socket);
    }

    /**
     * @param cmd            the command string
     * @param data           the data array
     * @param socket         the TCP socket
     * @param requestHandler the request handler
     * @param request        the request
     */
    public XGroup(String cmd, byte[][] data, ITcpSocket socket, RequestHandler requestHandler, Request request) {
        super(cmd, data, socket);
        super.init(requestHandler);
        this.slotWithKeyHashListParsed = request.getSlotWithKeyHashList();
        this.isCrossRequestWorker = request.isCrossRequestWorker();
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
        // x_repl sub_cmd
        if (data.length < 2) {
            return slotWithKeyHashList;
        }

        var isHasSlotBytes = "slot".equals(new String(data[1]));
        // repl request without slot
        if (!isHasSlotBytes) {
            return slotWithKeyHashList;
        }

        if (data.length < 4) {
            return slotWithKeyHashList;
        }

        // x_repl slot 0 ***
        var slotBytes = data[2];
        short slot;
        try {
            slot = Short.parseShort(new String(slotBytes));
        } catch (NumberFormatException ignored) {
            return slotWithKeyHashList;
        }

        if (slot >= slotNumber) {
            slot = (short) (slot % slotNumber);
        }

        slotWithKeyHashList.add(new SlotWithKeyHash(slot, 0, 0L));
        return slotWithKeyHashList;
    }

    /**
     * Handles the command and returns the reply.
     *
     * @return the reply for this command
     */
    @Override
    public Reply handle() {
        if (!X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH.equals(cmd)) {
            // the stream commands are not implemented, redis answers an unknown command error
            return ErrorReply.UNKNOWN_COMMAND(cmd);
        }

        if (data.length < 2) {
            return NilReply.INSTANCE;
        }

        var subCmd = new String(data[1]);

        if (X_CONF_FOR_SLOT_AS_SUB_CMD.equals(subCmd)) {
            // get x_repl x_conf_for_slot
            var checkValuesFromMaster = ConfForSlot.global.getSlaveCheckValues();
            var objectMapper = new ObjectMapper();
            try {
                var jsonStr = objectMapper.writeValueAsString(checkValuesFromMaster);
                return new BulkReply(jsonStr);
            } catch (JsonProcessingException e) {
                return new ErrorReply(e.getMessage());
            }
        }

        // has slot
        // data.length >= 4, subCmd is 'slot'
        // x_repl slot 0 ***
        if (slotWithKeyHashListParsed.isEmpty()) {
            return ErrorReply.SYNTAX;
        }

        var subCmd2 = new String(data[3]);

        if (X_GET_FIRST_SLAVE_LISTEN_ADDRESS_AS_SUB_CMD.equals(subCmd2)) {
            // x_repl slot 0 get_first_slave_listen_address
            var slot = slotWithKeyHashListParsed.getFirst().slot();
            var oneSlot = localPersist.oneSlot(slot);
            var replPairAsMaster = oneSlot.getFirstReplPairAsMaster();

            if (replPairAsMaster == null) {
                return NilReply.INSTANCE;
            } else {
                return new BulkReply(replPairAsMaster.getHostAndPort());
            }
        }

        if (X_CATCH_UP_AS_SUB_CMD.equals(subCmd2)) {
            // x_repl slot 0 x_catch_up long long int long long
            if (data.length != 9) {
                return ErrorReply.SYNTAX;
            }

            var slot = slotWithKeyHashListParsed.getFirst().slot();
            var oneSlot = localPersist.oneSlot(slot);
            var replPairAsMaster = oneSlot.getFirstReplPairAsMaster();

            if (replPairAsMaster == null) {
                log.warn("Repl master catch-up: downstream repl pair not found, maybe already closed, slot={}", slot);
                // just mock one
                var slaveUuid = Long.parseLong(new String(data[4]));
                replPairAsMaster = new ReplPair(slot, true, "localhost", 7379);
                replPairAsMaster.setSlaveUuid(slaveUuid);
            }

            var lastUpdatedMasterUuid = Long.parseLong(new String(data[5]));
            var lastUpdatedFileIndex = Integer.parseInt(new String(data[6]));
            var marginLastUpdatedOffset = Long.parseLong(new String(data[7]));
            var lastUpdatedOffset = Long.parseLong(new String(data[8]));

            var contentBytes = toMasterCatchUpRequestBytes(lastUpdatedMasterUuid, lastUpdatedFileIndex, marginLastUpdatedOffset, lastUpdatedOffset);

            this.replPair = replPairAsMaster;
            try {
                var reply = catch_up(slot, contentBytes);
                var nettyByteBuf = Unpooled.wrappedBuffer(reply.buffer().array());
                var replRequest1 = Repl.decode(nettyByteBuf);
                if (replRequest1 == null) {
                    return NilReply.INSTANCE;
                }

                assert replRequest1.isFullyRead();
                if (reply.isReplType(error)) {
                    return new ErrorReply(Wal.keyString(replRequest1.getData()));
                }

                return new BulkReply(replRequest1.getData());
            } catch (Exception e) {
                log.error("Repl master handle x_repl x_catch_up error, slot={}", slot, e);
                return new ErrorReply(e.getMessage());
            }
        }

        return NilReply.INSTANCE;
    }

    /**
     * Sub-command keyword used by the slave to request a catch-up from the master.
     */
    public static final String X_CATCH_UP_AS_SUB_CMD = "x_catch_up";
    /**
     * Sub-command keyword used to fetch the configuration for a specific slot.
     */
    public static final String X_CONF_FOR_SLOT_AS_SUB_CMD = "x_conf_for_slot";
    // like redis, use 'info replication', todo
    /**
     * Sub-command keyword used to get the listen address of the first slave.
     */
    public static final String X_GET_FIRST_SLAVE_LISTEN_ADDRESS_AS_SUB_CMD = "x_get_first_slave_listen_address";
    /**
     * Key prefix used to dispatch x_repl commands by key when received as a GET-style command.
     */
    public static final String X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH = "x_repl";

    // for publish
    /**
     * Pub/Sub channel (as raw bytes) used to notify subscribers of a master switch event.
     */
    public static final byte[] X_MASTER_SWITCH_PUBLISH_CHANNEL_BYTES = "+switch-master".getBytes();
//    public static final String X_MASTER_RESET_PUBLISH_CHANNEL = "+reset-master";

    /**
     * Sets the replication pair associated with this command instance.
     *
     * @param replPair the replication pair to set
     */
    public void setReplPair(ReplPair replPair) {
        this.replPair = replPair;
    }

    private ReplPair replPair;

    /**
     * Handles an incoming replication request from a slave or master.
     *
     * @param replRequest the replication request containing slot, type, uuid and payload
     * @return the reply for the replication request
     */
    public Reply handleRepl(@NotNull ReplRequest replRequest) {
        var slaveUuid = replRequest.getSlaveUuid();
        var slotRemote = replRequest.getSlot();
        var replType = replRequest.getType();

        if (slotRemote >= ConfForGlobal.slotNumber) {
            log.warn("Repl do nothing for slot remote={}, repl type={}", slotRemote, replType);
            return Repl.emptyReply();
        }

        try {
            return handleReplInner(slotRemote, replType, slaveUuid, replRequest.getData());
        } catch (Exception e) {
            log.error("Repl handle error, slot remote={}, repl type={}", slotRemote, replType, e);
            return Repl.error(slotRemote, slaveUuid, e.getMessage());
        }
    }

    private Reply handleReplInner(short slot, ReplType replType, long slaveUuid, byte[] contentBytes) {
        var oneSlot = localPersist.oneSlot(slot);
        if (this.replPair == null) {
            if (replType.isSlaveSend) {
                this.replPair = oneSlot.getReplPairAsMaster(slaveUuid);

                // hello creates the master pair; ping is pure liveness and may run without one (it just
                // reports the serve flag). Every other slave-send request (the exists-* fetch stages,
                // catch_up, incremental_big_string) needs an existing pair, which can be transiently null
                // while topology switches (e.g. during migrate_from). Reply empty instead of NPEing in the
                // fetch handler; the slave's reconnect/re-hello restarts the fetch.
                if (this.replPair == null && replType != ping && replType != hello) {
                    log.warn("Repl master: downstream repl pair not found, maybe topology switching, slave uuid={}, repl type={}, slot={}",
                            slaveUuid, replType, slot);
                    return Repl.emptyReply();
                }
            } else {
                // slave uuid == self one slot master uuid
                this.replPair = oneSlot.getReplPairAsSlave(slaveUuid);

                if (this.replPair == null) {
                    if (replType != error) {
                        log.warn("Repl slave: upstream repl pair not found, maybe closed already during topology switch, slave uuid={}, repl type={}, slot={}",
                                slaveUuid, replType, slot);
                        return Repl.emptyReply();
                    }
                }
            }
        }

        if (replPair != null) {
            replPair.increaseStatsCountForReplType(replType);
            replPair.increaseFetchedBytesLength(contentBytes.length);

            // for proactively close slave connection in master
            if (replPair.isAsMaster()) {
                replPair.setSlaveConnectSocketInMaster((TcpSocket) socket);
            }
        }

        return switch (replType) {
            case error -> {
                log.error("Repl handle receive error={}, slot={}", Wal.keyString(contentBytes), slot);
                // A received master error (e.g. the requested binlog file aged out of retention, or a master
                // uuid mismatch) means this replication session cannot continue from the saved catch-up offset.
                // Silently discarding it leaves the slave re-requesting the same unrecoverable offset forever.
                // Recover over the SAME live connection: invalidate the durable catch-up progress so the
                // handshake re-fetches all exists data (and re-catches-up from the master's earliest retained
                // position), then re-send hello. The master replies hi, and hi() restarts the exists phase.
                // Re-hello on the live socket (rather than closing it) is the cheapest complete recovery: there
                // is no auto-reconnect for a closed slave stream, so closing would stall replication until an
                // external re-subscribe.
                if (replPair != null && !replPair.isAsMaster()) {
                    oneSlot.getMetaChunkSegmentIndex().clearMasterBinlogFileIndexAndOffset();
                    replPair.setMasterUuid(0);
                    resetSlaveSyncState(slot, oneSlot, replPair);
                    var helloContent = new Hello(replPair.getSlaveUuid(), ConfForGlobal.announcedHostPortString());
                    yield Repl.reply(slot, replPair, hello, helloContent);
                }
                yield Repl.emptyReply();
            }
            case ping -> {
                // server received ping from client
                var pingFields = Wal.keyString(contentBytes).split(Ping.FIELD_SEPARATOR, -1);
                HostAndPort.parse(pingFields[0]);

                // ping is a pure liveness check: it never creates a downstream master pair. The pair is
                // established solely by hello (which carries the slave's repl properties and sends Hi); a ping
                // arriving before/without a hello just reports liveness and the serve flag. serveSlot tells the
                // slave whether this node serves the slot — it owns it, or has finished importing it via an
                // upstream (addUpstream migration target whose upstream caught up). A still-importing or
                // owned-elsewhere slot reports serve=0 so the slave stops replicating it from us.
                var serveSlot = localPersist.isInnerSlotOwnedByMySelfShard(slot) || oneSlot.hasCaughtUpUpstream();

                if (replPair != null) {
                    replPair.setLastPingGetTimestamp(System.currentTimeMillis());
                }

                var multiShard = localPersist.getMultiShard();
                var clusterMyEpoch = multiShard == null ? 0 : multiShard.getClusterMyEpoch();
                var pongContent = new Pong(ConfForGlobal.announcedHostPortString(), clusterMyEpoch, serveSlot);
                yield replPair != null
                        ? Repl.reply(slot, replPair, pong, pongContent)
                        : Repl.reply(slot, slaveUuid, pong, pongContent);
            }
            case pong -> {
                // client received pong from server
                assert replPair != null;
                var pongFields = Wal.keyString(contentBytes).split(Ping.FIELD_SEPARATOR, -1);
                HostAndPort.parse(pongFields[0]);
                replPair.setLastPongGetTimestamp(System.currentTimeMillis());

                // The master told us it no longer serves this slot (its shard does not own it — e.g. we subscribed
                // to our always-initialized fallback slot, or the master is still importing it). Drop our slave
                // repl pair so we stop replicating a slot the master's shard does not own. Guard with the epoch
                // ("use newest"): only obey a master whose topology is at least as new as ours, so a stale master
                // cannot make us abandon a slot a newer topology says we should replicate. A later setslot
                // re-subscribes cleanly once the master actually owns the slot.
                if (ConfForGlobal.clusterEnabled && pongFields.length > 2 && "0".equals(pongFields[2])) {
                    var masterEpoch = Integer.parseInt(pongFields[1]);
                    var multiShard = localPersist.getMultiShard();
                    var myEpoch = multiShard == null ? 0 : multiShard.getClusterMyEpoch();
                    if (masterEpoch >= myEpoch) {
                        log.warn("Repl slave drop repl pair as slave: master no longer serves this slot, master epoch={}, my epoch={}, slot={}",
                                masterEpoch, myEpoch, slot);
                        oneSlot.removeReplPairAsSlave();
                        yield Repl.emptyReply();
                    }
                }

                // The master serves this slot (serve=1) but we have not completed the handshake yet — masterUuid is
                // still 0 because no Hi ever arrived. This happens when our initial hello was declined while the master
                // was importing the slot, and the master then created our downstream pair from a ping tick (the ping
                // handler does not send a Hi). Re-send hello: the master, now able to serve, records our repl
                // properties and replies with the Hi that bootstraps the exists-fetch. Guard on masterUuid == 0 so this
                // fires only before the first Hi, never mid-fetch or after catch-up.
                if (ConfForGlobal.clusterEnabled && pongFields.length > 2 && "1".equals(pongFields[2])
                        && replPair.getMasterUuid() == 0) {
                    log.warn("Repl slave handshake: re-send hello, master serves slot but no Hi received yet, slot={}", slot);
                    var helloContent = new Hello(replPair.getSlaveUuid(), ConfForGlobal.announcedHostPortString());
                    yield Repl.reply(slot, replPair, hello, helloContent);
                }

                var metaChunkSegmentIndex = oneSlot.getMetaChunkSegmentIndex();
                if (metaChunkSegmentIndex.isExistsDataAllFetched()) {
                    var millis = replPair.getLastGetCatchUpResponseMillis();
                    // if 5s
                    if (millis != 0 && System.currentTimeMillis() - millis > 1000 * 5) {
                        // trigger catch up
                        // content bytes length == 2 means do not reset master readonly flag
                        s_catch_up(slot, new byte[2]);
                    }
                }

                yield Repl.emptyReply();
            }
            case hello -> hello(slot, contentBytes);
            case hi -> hi(slot, contentBytes);
            case test -> {
                log.info("Repl handle test: slave uuid={}, message={}, slot={}", slaveUuid, Wal.keyString(contentBytes), slot);
                yield Repl.emptyReply();
            }
            case bye -> {
                // server received bye from client
                var netListenAddress = Wal.keyString(contentBytes);
                HostAndPort.parse(netListenAddress);
                log.info("Repl master handshake: bye from slave, tearing down downstream pair, slave uuid={}, slave listen={}, slot={}", slaveUuid, netListenAddress, slot);

                if (replPair == null) {
                    yield Repl.emptyReply();
                }

                replPair.bye();
                oneSlot.addDelayNeedCloseReplPair(replPair);
                yield Repl.reply(slot, replPair, byeBye, new Pong(ConfForGlobal.announcedHostPortString()));
            }
            case byeBye -> {
                // client received bye from server
                var netListenAddress = Wal.keyString(contentBytes);
                HostAndPort.parse(netListenAddress);
                log.info("Repl slave handshake: byeBye from master, tearing down upstream pair, slave uuid={}, master listen={}, slot={}", slaveUuid, netListenAddress, slot);

                oneSlot.addDelayNeedCloseReplPair(replPair);
                yield Repl.emptyReply();
            }
            case exists_wal -> exists_wal(slot, contentBytes);
            case exists_chunk_segments -> exists_chunk_segments(slot, contentBytes);
            case exists_big_string -> exists_big_string(slot, contentBytes);
            case exists_short_string -> exists_short_string(slot, contentBytes);
            case incremental_big_string -> incremental_big_string(slot, contentBytes);
            case exists_dict -> exists_dict(slot, contentBytes);
            case exists_all_done -> exists_all_done(slot, contentBytes);
            case catch_up -> catch_up(slot, contentBytes);
            case s_exists_wal -> s_exists_wal(slot, contentBytes);
            case s_exists_chunk_segments -> s_exists_chunk_segments(slot, contentBytes);
            case s_exists_big_string -> s_exists_big_string(slot, contentBytes);
            case s_exists_short_string -> s_exists_short_string(slot, contentBytes);
            case s_incremental_big_string -> s_incremental_big_string(slot, contentBytes);
            case s_exists_dict -> s_exists_dict(slot, contentBytes);
            case s_exists_all_done -> s_exists_all_done(slot, contentBytes);
            case s_catch_up -> s_catch_up(slot, contentBytes);
        };
    }

    private Repl.ReplReply hello(short slot, byte[] contentBytes) {
        // server received hello from client
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 8 + 4) {
            throw new IllegalArgumentException("Repl master handle error: hello payload too short, slot=" + slot);
        }
        var slaveUuid = buffer.getLong();

        var len = buffer.getInt();
        if (len <= 0 || len > MAX_HELLO_ADDRESS_LENGTH) {
            throw new IllegalArgumentException("Repl master handle error: hello address length invalid=" + len + ", slot=" + slot);
        }
        if (buffer.remaining() < 20 || len > buffer.remaining() - 20) {
            throw new IllegalArgumentException("Repl master handle error: hello payload too short, slot=" + slot);
        }
        var b = new byte[len];
        buffer.get(b);
        var netListenAddress = Wal.keyString(b);

        // ignore remote slot number
        var slaveSlotNumber = buffer.getShort();
        var bucketsPerSlot = buffer.getInt();
        var oneChargeBucketNumber = buffer.getInt();
        var segmentLength = buffer.getInt();
        var segmentIndexHalf = buffer.get();
        var segmentNumberPerFd = buffer.getInt();
        var segmentUseCompressionFlag = buffer.get();
        if (segmentUseCompressionFlag != 0 && segmentUseCompressionFlag != 1) {
            throw new IllegalArgumentException("Repl master handle error: hello compression flag invalid=" + segmentUseCompressionFlag + ", slot=" + slot);
        }
        var replProperties = new ConfForSlot.ReplProperties(bucketsPerSlot, oneChargeBucketNumber,
                segmentLength, segmentIndexHalf, segmentNumberPerFd, segmentUseCompressionFlag == 1);
        validateReplProperties("hello", slot, replProperties);
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("Repl master handle error: hello payload has trailing bytes, slot=" + slot);
        }

        var hostAndPort = HostAndPort.parse(netListenAddress);

        var oneSlot = localPersist.oneSlot(slot);

        // Decline a downstream replica's hello for a slot this node neither owns nor has finished importing (its
        // always-initialized fallback slot, a slot owned elsewhere, or a slot still mid-import): do not create a
        // master pair or start the binlog stream, so no create-then-demote churn happens at bootstrap and no
        // replica stalls fetching a still-importing slot. The slave's next ping gets serve=false and drops the
        // subscription. A migration target that has imported the slot (upstream caught up) does serve, so its
        // replica can resync and follow it before cutover.
        if (ConfForGlobal.clusterEnabled && !localPersist.isInnerSlotOwnedByMySelfShard(slot) && !oneSlot.hasCaughtUpUpstream()) {
            log.warn("Repl master handshake: decline hello, slot neither owned by my shard nor imported yet, slave uuid={}, slot={}", slaveUuid, slot);
            return Repl.emptyReply();
        }

        if (replPair == null) {
            replPair = oneSlot.createIfNotExistReplPairAsMaster(slaveUuid, hostAndPort.host, hostAndPort.port);
            replPair.increaseStatsCountForReplType(hello);
        }

        log.info("Repl master handshake: hello accepted, slave uuid={}, slave listen={}, slot={}", slaveUuid, netListenAddress, slot);

        replPair.setRemoteReplProperties(replProperties);

        // start binlog
        var binlog = oneSlot.getBinlog();
        try {
            oneSlot.getDynConfig().setBinlogOn(true);
            log.info("Repl master handshake: binlog stream started, master uuid={}, slot={}", replPair.getMasterUuid(), slot);

            var earliestFo = binlog.earliestFileIndexAndOffset();

            // append a skip apply, so offset will not be 0, so the migrate tool or failover manager is easier to check if slave is all caught up
            var xSkipApply = new XSkipApply(oneSlot.getSnowFlake().nextId());
            binlog.append(xSkipApply);

            var currentFo = binlog.currentFileIndexAndOffset();
            var chunk = oneSlot.getChunk();
            var content = new Hi(slaveUuid, oneSlot.getMasterUuid(), currentFo, earliestFo, chunk.getSegmentIndex());
            return Repl.reply(slot, replPair, hi, content);
        } catch (IOException e) {
            var errorMessage = "Repl master handle error: start binlog error";
            log.error(errorMessage, e);
            return Repl.error(slot, replPair, errorMessage + "=" + e.getMessage());
        }
    }

    private static RawBytesContent toMasterCatchUp(long binlogMasterUuid, int lastUpdatedFileIndex, long marginLastUpdatedOffset, long lastUpdatedOffset) {
        return new RawBytesContent(toMasterCatchUpRequestBytes(binlogMasterUuid, lastUpdatedFileIndex, marginLastUpdatedOffset, lastUpdatedOffset));
    }

    private static byte[] toMasterCatchUpRequestBytes(long binlogMasterUuid, int lastUpdatedFileIndex, long marginLastUpdatedOffset, long lastUpdatedOffset) {
        var requestBytes = new byte[8 + 4 + 8 + 8];
        var requestBuffer = ByteBuffer.wrap(requestBytes);
        requestBuffer.putLong(binlogMasterUuid);
        requestBuffer.putInt(lastUpdatedFileIndex);
        requestBuffer.putLong(marginLastUpdatedOffset);
        requestBuffer.putLong(lastUpdatedOffset);
        return requestBytes;
    }

    private static void validateReplProperties(String replStep, short slot, ConfForSlot.ReplProperties replProperties) {
        if (replProperties.bucketsPerSlot() <= 0) {
            throw new IllegalArgumentException("Repl " + replStep + " handle error: buckets per slot invalid=" + replProperties.bucketsPerSlot() + ", slot=" + slot);
        }
        if (replProperties.oneChargeBucketNumber() <= 0
                || replProperties.bucketsPerSlot() % replProperties.oneChargeBucketNumber() != 0) {
            throw new IllegalArgumentException("Repl " + replStep + " handle error: one charge bucket number invalid=" + replProperties.oneChargeBucketNumber() + ", slot=" + slot);
        }
        if (replProperties.segmentNumberPerFd() <= 0) {
            throw new IllegalArgumentException("Repl " + replStep + " handle error: segment number per fd invalid=" + replProperties.segmentNumberPerFd() + ", slot=" + slot);
        }
        if (replProperties.fdPerChunk() <= 0) {
            throw new IllegalArgumentException("Repl " + replStep + " handle error: fd per chunk invalid=" + replProperties.fdPerChunk() + ", slot=" + slot);
        }
        if (replProperties.segmentLength() <= 0) {
            throw new IllegalArgumentException("Repl " + replStep + " handle error: segment length invalid=" + replProperties.segmentLength() + ", slot=" + slot);
        }
    }

    private static ConfForSlot.ReplProperties requireRemoteReplProperties(ReplPair replPair, String replStep, short slot) {
        var remoteReplProperties = replPair.getRemoteReplProperties();
        if (remoteReplProperties == null) {
            throw new IllegalStateException("Repl slave handle error: remote repl properties missing before " + replStep + ", slot=" + slot);
        }
        return remoteReplProperties;
    }

    private static void validateCatchUpPosition(int fileIndex, long offset, String positionName, short slot) {
        if (fileIndex < 0) {
            throw new IllegalArgumentException("Repl slave handle error: catch up " + positionName +
                    " file index invalid=" + fileIndex + ", slot=" + slot);
        }
        if (offset < 0) {
            throw new IllegalArgumentException("Repl slave handle error: catch up " + positionName +
                    " offset invalid=" + offset + ", slot=" + slot);
        }
    }

    private static boolean isFileIndexAndOffsetAtOrAfter(int fileIndex, long offset, int targetFileIndex, long targetOffset) {
        return fileIndex > targetFileIndex || (fileIndex == targetFileIndex && offset >= targetOffset);
    }

    private interface FillBytes {
        void fillBytes(ByteBuffer buffer);
    }

    private RawBytesContent fillBytes(int size, FillBytes fillBytes) {
        var bytes = new byte[size];
        var buffer = ByteBuffer.wrap(bytes);
        fillBytes.fillBytes(buffer);
        return new RawBytesContent(bytes);
    }

    private Repl.ReplReply hi(short slot, byte[] contentBytes) {
        // client received hi from server
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 64) {
            throw new IllegalArgumentException("Repl slave handle error: hi payload too short, slot=" + slot);
        }
        var slaveUuid = buffer.getLong();
        var masterUuid = buffer.getLong();
        // master binlog current (latest) file index and offset
        var currentFileIndex = buffer.getInt();
        var currentOffset = buffer.getLong();
        // master binlog earliest (not deleted yet) file index and offset
        var earliestFileIndex = buffer.getInt();
        var earliestOffset = buffer.getLong();
        var currentSegmentIndex = buffer.getInt();
        if (currentFileIndex < 0) {
            throw new IllegalArgumentException("Repl slave handle error: hi current file index invalid=" + currentFileIndex + ", slot=" + slot);
        }
        if (currentOffset < 0) {
            throw new IllegalArgumentException("Repl slave handle error: hi current offset invalid=" + currentOffset + ", slot=" + slot);
        }
        if (earliestFileIndex < 0) {
            throw new IllegalArgumentException("Repl slave handle error: hi earliest file index invalid=" + earliestFileIndex + ", slot=" + slot);
        }
        if (earliestOffset < 0) {
            throw new IllegalArgumentException("Repl slave handle error: hi earliest offset invalid=" + earliestOffset + ", slot=" + slot);
        }
        if (currentSegmentIndex < 0) {
            throw new IllegalArgumentException("Repl slave handle error: hi current segment index invalid=" + currentSegmentIndex + ", slot=" + slot);
        }

        var masterSlotNumber = buffer.getShort();
        var bucketsPerSlot = buffer.getInt();
        var oneChargeBucketNumber = buffer.getInt();
        var segmentLength = buffer.getInt();
        var segmentIndexHalf = buffer.get();
        var segmentNumberPerFd = buffer.getInt();
        var segmentUseCompressionFlag = buffer.get();
        if (segmentUseCompressionFlag != 0 && segmentUseCompressionFlag != 1) {
            throw new IllegalArgumentException("Repl slave handle error: hi compression flag invalid=" + segmentUseCompressionFlag + ", slot=" + slot);
        }
        var replProperties = new ConfForSlot.ReplProperties(bucketsPerSlot, oneChargeBucketNumber,
                segmentLength, segmentIndexHalf, segmentNumberPerFd, segmentUseCompressionFlag == 1);
        validateReplProperties("slave hi", slot, replProperties);
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("Repl slave handle error: hi payload has trailing bytes, slot=" + slot);
        }

        // should not happen
        if (slaveUuid != replPair.getSlaveUuid()) {
            var errorMessage = "Repl slave handle error: slave uuid not match";
            log.error("{}, client slave uuid={}, server hi slave uuid={}, slot={}",
                    errorMessage, replPair.getSlaveUuid(), slaveUuid, slot);
            return Repl.error(slot, replPair, errorMessage);
        }

        replPair.setMasterUuid(masterUuid);
        log.info("Repl slave handshake: hi received, master uuid={}, slave uuid={}, slot={}", masterUuid, slaveUuid, slot);

        replPair.setRemoteReplProperties(replProperties);

        var oneSlot = localPersist.oneSlot(slot);
        log.info("Repl slave handshake: set meta chunk segment index={}, slot={}", currentSegmentIndex, slot);

        var metaChunkSegmentIndex = oneSlot.getMetaChunkSegmentIndex();

        var lastUpdatedMasterUuid = metaChunkSegmentIndex.getMasterUuid();
        var isExistsDataAllFetched = metaChunkSegmentIndex.isExistsDataAllFetched();

        if (lastUpdatedMasterUuid == masterUuid && isExistsDataAllFetched) {
            // last updated means next batch, but not fetch yet, refer end of method s_cache_up
            var lastUpdatedFileIndexAndOffset = metaChunkSegmentIndex.getMasterBinlogFileIndexAndOffset();
            var lastUpdatedFileIndex = lastUpdatedFileIndexAndOffset.fileIndex();
            var lastUpdatedOffset = lastUpdatedFileIndexAndOffset.offset();

            if (isFileIndexAndOffsetAtOrAfter(lastUpdatedFileIndex, lastUpdatedOffset, earliestFileIndex, earliestOffset)) {
                // need not fetch exists data from master
                // start fetch incremental data from master binlog
                log.info("Repl slave exists: already synced, skip full fetch and resume catch-up from master binlog, " +
                                "master uuid={}, resume file index={}, offset={}, slot={}",
                        masterUuid, lastUpdatedFileIndex, lastUpdatedOffset, slot);

                // not catch up any binlog segment yet, start from the beginning
                if (lastUpdatedFileIndex == 0 && lastUpdatedOffset == 0) {
                    var content = toMasterCatchUp(masterUuid, 0, 0L, 0L);
                    return Repl.reply(slot, replPair, catch_up, content);
                }

                // last fetched binlog segment is not a complete segment, need to re-fetch this segment
                var marginLastUpdatedOffset = Binlog.marginFileOffset(lastUpdatedOffset);
                if (marginLastUpdatedOffset != lastUpdatedOffset) {
                    var content = toMasterCatchUp(masterUuid, lastUpdatedFileIndex, marginLastUpdatedOffset, lastUpdatedOffset);
                    return Repl.reply(slot, replPair, catch_up, content);
                }

                var content = toMasterCatchUp(masterUuid, lastUpdatedFileIndex, lastUpdatedOffset, lastUpdatedOffset);
                return Repl.reply(slot, replPair, catch_up, content);
            }
        }

        // need flush local data
        resetSlaveSyncState(slot, oneSlot, replPair);
        log.info("Repl slave exists: flush local data before full fetch, slot={}", slot);
        var beginT = System.currentTimeMillis();
        oneSlot.flush();
        var costT = System.currentTimeMillis() - beginT;
        log.info("Repl slave exists: flush local data done, cost={}ms, slot={}", costT, slot);

        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(masterUuid, false,
                currentFileIndex, currentOffset);
        log.info("Repl slave exists: recorded master binlog resume point for later catch-up, file index={}, offset={}, slot={}",
                currentFileIndex, currentOffset, slot);
        log.info("Repl slave exists: begin full fetch from master (dict -> big string -> short string -> chunk -> wal), slot={}", slot);

        // Every slot fetches the dicts it needs from its own master during its own exists phase. The apply
        // is idempotent and seq-preserving (dictMap.putDictIfNotExist), so overlapping dict sets across
        // slots cost only a little redundant transfer and never corrupt the node-wide DictMap. This replaces
        // the old "only the first slot fetches, others skip and wait on a global barrier" design, which
        // stalled on unusual topologies (bug 62) and left cross-node migrated slots without the source's
        // dicts (bug 63).
        // begin to fetch exist data from master
        // first fetch dict
        var cacheDictBySeqCopy = dictMap.getCacheDictBySeqCopy();
        if (cacheDictBySeqCopy.isEmpty()) {
            return Repl.reply(slot, replPair, exists_dict, NextStepContent.INSTANCE);
        } else {
            var content = fillBytes(4 * cacheDictBySeqCopy.size(), buf -> {
                for (var entry : cacheDictBySeqCopy.entrySet()) {
                    var seq = entry.getKey();
                    buf.putInt(seq);
                }
            });

            return Repl.reply(slot, replPair, exists_dict, content);
        }
    }

    private void resetSlaveSyncState(short slot, OneSlot oneSlot, ReplPair replPair) {
        replPair.setAllCaughtUp(false);
        replPair.getToFetchBigStringIdList().clear();
        replPair.getDoFetchingBigStringIdList().clear();
        replPair.clearAllExistsBigStringSentIds();
        if (localPersist.isAsSlaveScaleUp()) {
            localPersist.publishStreamReadyAndRefreshGate(slot, false);
        } else if (oneSlot.isCanRead()) {
            try {
                oneSlot.setCanRead(false);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    private Repl.ReplReply exists_wal(short slot, byte[] contentBytes) {
        // server received from client
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 4) {
            throw new IllegalArgumentException("Repl master handle error: exists wal payload too short, slot=" + slot);
        }
        var walGroupIndex = buffer.getInt();
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("Repl master handle error: exists wal payload has trailing bytes, slot=" + slot);
        }

        var walGroupNumber = Wal.calcWalGroupNumber();
        if (walGroupIndex < 0 || walGroupIndex >= walGroupNumber) {
            log.error("Repl master send wal exists bytes error: group index out of range, slot={}, group index={}",
                    slot, walGroupIndex);
            return Repl.error(slot, replPair, "Repl master send wal exists bytes error: group index out of range");
        }

        if (slot == 0 && walGroupIndex % 1024 == 0) {
            log.info("Repl master exists: send wal group, group index={}, slot={}", walGroupIndex, slot);
        }

        var oneSlot = localPersist.oneSlot(slot);
        var targetWal = oneSlot.getWalByGroupIndex(walGroupIndex);

        try {
            var toSlaveBytes = targetWal.toSlaveExistsOneWalGroupBytes();
            if (toSlaveBytes == null) {
                if (slot == 0 && walGroupIndex % 1024 == 0) {
                    log.info("Repl master exists: wal group empty, skip, group index={}, slot={}", walGroupIndex, slot);
                }

                // no data
                var content = fillBytes(4, buf -> buf.putInt(walGroupIndex));
                return Repl.reply(slot, replPair, s_exists_wal, content);
            } else {
                if (slot == 0 && walGroupIndex % 1024 == 0) {
                    log.info("Repl master exists: send wal group, group index={}, length={}, slot={}", walGroupIndex, toSlaveBytes.length, slot);
                }

                return Repl.reply(slot, replPair, s_exists_wal, new RawBytesContent(toSlaveBytes));
            }
        } catch (IOException e) {
            log.error("Repl master get wal exists bytes error, group index={}, slot={}", walGroupIndex, slot, e);
            return Repl.error(slot, replPair, "Repl master get wal exists bytes error=" + e.getMessage());
        }
    }

    private Reply s_exists_wal(short slot, byte[] contentBytes) {
        // client received from server
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 4) {
            throw new IllegalArgumentException("Repl slave handle error: wal payload too short, slot=" + slot);
        }
        // remote group index, ignore
        var walGroupIndex = buffer.getInt();

        var remoteReplProperties = requireRemoteReplProperties(replPair, "wal", slot);
        var walGroupNumberRemote = remoteReplProperties.bucketsPerSlot() / remoteReplProperties.oneChargeBucketNumber();
        if (walGroupIndex < 0 || walGroupIndex >= walGroupNumberRemote) {
            throw new IllegalArgumentException("Repl slave handle error: wal group index invalid=" + walGroupIndex + ", slot=" + slot);
        }

        if (slot == 0 && walGroupIndex % 1024 == 0) {
            log.info("Repl slave exists: apply wal group, group index={}, length={}, slot={}", walGroupIndex, contentBytes.length, slot);
        }

        var firstOneSlot = localPersist.currentThreadFirstOneSlot();
        Promise<Void> pendingWrites = null;
        if (buffer.hasRemaining()) {
            if (buffer.remaining() < 4) {
                throw new IllegalArgumentException("Repl slave handle error: wal payload length header incomplete, slot=" + slot);
            }

            var oneGroupBufferSize = buffer.getInt();
            if (oneGroupBufferSize < 0) {
                throw new IllegalArgumentException("Repl slave handle error: wal payload group length invalid=" + oneGroupBufferSize + ", slot=" + slot);
            }

            if (contentBytes.length != 8 + oneGroupBufferSize * 2) {
                throw new IllegalArgumentException("Repl slave handle error: wal payload length invalid, slot=" + slot);
            }

            // use any wal is ok
            var firstWal = firstOneSlot.getWalByGroupIndex(0);
            try {
                HashMap<Short, HashMap<String, Wal.V>> groupedBySlot = new HashMap<>();
                HashMap<Short, HashMap<String, Wal.V>> groupedShortValueBySlot = new HashMap<>();
                firstWal.fromMasterExistsOneWalGroupBytes(contentBytes, ((isShortValue, key, v) -> {
                    var slotInner = targetSlotForReplKey(key);
                    if (isShortValue) {
                        groupedShortValueBySlot.computeIfAbsent(slotInner, k -> new HashMap<>()).put(key, v);
                    } else {
                        groupedBySlot.computeIfAbsent(slotInner, k -> new HashMap<>()).put(key, v);
                    }
                }));

                var p1 = putToTargetWal(false, groupedBySlot);
                var p2 = putToTargetWal(true, groupedShortValueBySlot);
                pendingWrites = Promises.all(p1, p2);
            } catch (IOException e) {
                log.error("Repl slave update wal exists bytes error, group index={}, slot={}", walGroupIndex, slot, e);
                throw new RuntimeException("Repl slave update wal exists bytes error, group index=" + walGroupIndex + ", slot=" + slot + ", e=" + e.getMessage());
            }
        }

        if (walGroupIndex == walGroupNumberRemote - 1) {
            log.info("Repl slave exists: last wal group applied, all exists data fetched, slot={}", slot);
            return wrapExistsReplyAfter(pendingWrites, slot, Repl.reply(slot, replPair, exists_all_done, NextStepContent.INSTANCE));
        }

        var nextGroupIndex = walGroupIndex + 1;
        if (nextGroupIndex % 1024 == 0) {
            return delayNextExistsRequest(pendingWrites, slot, firstOneSlot, 1000,
                    () -> replPair.write(exists_wal, fillBytes(4, buf -> buf.putInt(nextGroupIndex))));
        }

        return wrapExistsReplyAfter(pendingWrites, slot, Repl.reply(slot, replPair, exists_wal, fillBytes(4, buf -> buf.putInt(nextGroupIndex))));
    }

    /**
     * Delays the next exists-phase request until `pendingWrites` completes, then schedules
     * `scheduleNext` on the first slot eventloop after `delayMillis`. If `pendingWrites` fails,
     * returns an `AsyncReply` that resolves to `Repl.error(...)` so the failure surfaces on the
     * wire instead of leaving the replication session silently stuck.
     */
    private Reply delayNextExistsRequest(Promise<Void> pendingWrites, short slot, OneSlot firstOneSlot,
                                         int delayMillis, Runnable scheduleNext) {
        Promise<Void> gate = pendingWrites != null ? pendingWrites : Promise.complete();
        if (gate.isComplete()) {
            if (gate.isException()) {
                log.error("Repl slave exists apply error, slot={}", slot, gate.getException());
                return Repl.error(slot, replPair, "Repl slave exists apply error=" + gate.getException().getMessage());
            }
            firstOneSlot.delayRun(delayMillis, scheduleNext);
            return Repl.emptyReply();
        }
        SettablePromise<Reply> finalPromise = new SettablePromise<>();
        gate.whenComplete((unused, e) -> {
            if (e != null) {
                log.error("Repl slave exists apply error, slot={}", slot, e);
                finalPromise.set(Repl.error(slot, replPair, "Repl slave exists apply error=" + e.getMessage()));
                return;
            }
            firstOneSlot.delayRun(delayMillis, scheduleNext);
            finalPromise.set(Repl.emptyReply());
        });
        return new AsyncReply(finalPromise);
    }

    /**
     * Wraps an exists-phase next-step reply so it is not sent until all queued cross-slot writes
     * have completed. Prevents the slave from advancing the handshake (and eventually persisting
     * `isExistsDataAllFetched = true` in `s_exists_all_done`) while target-slot writes are still
     * in flight — a crash in that window would leave durable progress ahead of actual data.
     */
    private Reply wrapExistsReplyAfter(Promise<Void> pendingWrites, short slot, Reply innerReply) {
        return wrapExistsReplyAfter(pendingWrites, slot, () -> innerReply);
    }

    private Reply wrapExistsReplyAfter(Promise<Void> pendingWrites, short slot, Supplier<Reply> innerReplySupplier) {
        if (pendingWrites == null) {
            return innerReplySupplier.get();
        }
        // Fast path: when all target slots were on the current thread (e.g., single-slot setups
        // or tests with fixSlotThreadId), asyncRun runs synchronously and returns a completed
        // promise. Skip AsyncReply wrapping so existing pipelines and tests see a ReplReply.
        if (pendingWrites.isComplete()) {
            if (pendingWrites.isException()) {
                log.error("Repl slave exists apply error, slot={}", slot, pendingWrites.getException());
                return Repl.error(slot, replPair, "Repl slave exists apply error=" + pendingWrites.getException().getMessage());
            }
            return innerReplySupplier.get();
        }
        SettablePromise<Reply> finalPromise = new SettablePromise<>();
        pendingWrites.whenComplete((unused, e) -> {
            if (e != null) {
                log.error("Repl slave exists apply error, slot={}", slot, e);
                finalPromise.set(Repl.error(slot, replPair, "Repl slave exists apply error=" + e.getMessage()));
                return;
            }
            finalPromise.set(innerReplySupplier.get());
        });
        return new AsyncReply(finalPromise);
    }

    private Promise<Void> putToTargetWal(boolean isShortValue, HashMap<Short, HashMap<String, Wal.V>> groupedBySlot) {
        if (groupedBySlot.isEmpty()) {
            return Promise.complete();
        }

        Promise<Void>[] promises = new Promise[groupedBySlot.size()];
        int i = 0;
        for (var entry : groupedBySlot.entrySet()) {
            var slotInner = entry.getKey();
            var oneSlot = localPersist.oneSlot(slotInner);
            promises[i++] = oneSlot.asyncRun(() -> {
                for (var entry2 : entry.getValue().entrySet()) {
                    var key = entry2.getKey();
                    var v = entry2.getValue();

                    var bucketIndex = KeyHash.bucketIndex(v.keyHash());
                    var targetWal = oneSlot.getWalByBucketIndex(bucketIndex);
                    var putResult = targetWal.put(isShortValue, key, v);
                    if (putResult.needPersist()) {
                        oneSlot.doPersist(targetWal.getGroupIndex(), key, putResult);
                    }
                }
            });
        }
        return promises.length == 1 ? promises[0] : Promises.all(promises);
    }

    private Repl.ReplReply exists_chunk_segments(short slot, byte[] contentBytes) {
        // server received from client
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 4) {
            throw new IllegalArgumentException("Repl master handle error: exists chunk segments payload too short, slot=" + slot);
        }
        var beginSegmentIndex = buffer.getInt();
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("Repl master handle error: exists chunk segments payload has trailing bytes, slot=" + slot);
        }
        var maxSegmentNumber = ConfForSlot.global.confChunk.maxSegmentNumber();
        if (beginSegmentIndex < 0 || beginSegmentIndex >= maxSegmentNumber) {
            throw new IllegalArgumentException("Repl master handle error: exists chunk segments begin index invalid=" + beginSegmentIndex + ", slot=" + slot);
        }

        if (slot == 0 && beginSegmentIndex % (1024 * 100) == 0) {
            log.info("Repl master exists: send chunk segments, begin segment index={}, slot={}",
                    beginSegmentIndex, slot);
        }

        var segmentLength = ConfForSlot.global.confChunk.segmentLength;
        var segmentBatchCount = ConfForSlot.global.confChunk.onceReadSegmentCountWhenRepl;

        var oneSlot = localPersist.oneSlot(slot);
        var chunkSegmentsBytes = oneSlot.readForRepl(beginSegmentIndex);
        if (chunkSegmentsBytes == null) {
            var content = fillBytes(4 + 4 + 4 + 4, buf -> {
                buf.putInt(beginSegmentIndex);
                buf.putInt(0);
                buf.putInt(segmentBatchCount);
                buf.putInt(segmentLength);
            });
            return Repl.reply(slot, replPair, s_exists_chunk_segments, content);
        }

        var segmentCount = chunkSegmentsBytes.length / segmentLength;
        // begin segment index, segment count, segment length, segment bytes
        var content = fillBytes(4 + 4 + 4 + 4 + chunkSegmentsBytes.length, buf -> {
            buf.putInt(beginSegmentIndex);
            buf.putInt(segmentCount);
            buf.putInt(segmentBatchCount);
            buf.putInt(segmentLength);
            buf.put(chunkSegmentsBytes);
        });

        return Repl.reply(slot, replPair, s_exists_chunk_segments, content);
    }

    @VisibleForTesting
    static void putGroupedCvIfSeqBigger(HashMap<Short, HashMap<String, CompressedValue>> groupedBySlot,
                                        short slotInner,
                                        String key,
                                        CompressedValue cv) {
        var byKey = groupedBySlot.computeIfAbsent(slotInner, k -> new HashMap<>());
        var oldCv = byKey.get(key);
        if (oldCv == null || oldCv.getSeq() < cv.getSeq()) {
            byKey.put(key, cv);
        }
    }

    @VisibleForTesting
    static short targetSlotForReplKey(@NotNull String key) {
        return BaseCommand.slot(Wal.keyBytes(key), ConfForGlobal.slotNumber).slot();
    }

    private Reply s_exists_chunk_segments(short slot, byte[] contentBytes) {
        // client received from server
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 16) {
            throw new IllegalArgumentException("Repl slave handle error: chunk segments payload too short, slot=" + slot);
        }
        var beginSegmentIndex = buffer.getInt();
        var segmentCount = buffer.getInt();
        var segmentBatchCount = buffer.getInt();
        var segmentLength = buffer.getInt();
        if (segmentCount < 0) {
            throw new IllegalArgumentException("Repl slave handle error: chunk segments count invalid=" + segmentCount + ", slot=" + slot);
        }
        if (segmentBatchCount <= 0) {
            throw new IllegalArgumentException("Repl slave handle error: chunk segments batch count invalid=" + segmentBatchCount + ", slot=" + slot);
        }
        if (segmentCount > segmentBatchCount) {
            throw new IllegalArgumentException("Repl slave handle error: chunk segments count exceeds batch count, slot=" + slot);
        }
        long expectedLength = 16L + (long) segmentCount * segmentLength;
        if (contentBytes.length != expectedLength) {
            throw new IllegalArgumentException("Repl slave handle error: chunk segments payload length invalid, slot=" + slot);
        }

        var remoteReplProperties = requireRemoteReplProperties(replPair, "chunk segments", slot);
        var maxSegmentNumber = remoteReplProperties.segmentNumberPerFd() * remoteReplProperties.fdPerChunk();
        if (beginSegmentIndex < 0 || beginSegmentIndex >= maxSegmentNumber) {
            throw new IllegalArgumentException("Repl slave handle error: chunk segments begin index invalid=" + beginSegmentIndex + ", slot=" + slot);
        }
        if ((long) beginSegmentIndex + segmentBatchCount > maxSegmentNumber) {
            throw new IllegalArgumentException("Repl slave handle error: chunk segments batch range invalid, slot=" + slot);
        }
        if (segmentLength != remoteReplProperties.segmentLength()) {
            throw new IllegalArgumentException("Repl slave handle error: segment length not match");
        }

        if (slot == 0 && beginSegmentIndex % (1024 * 100) == 0) {
            log.info("Repl slave exists: apply chunk segments, begin segment index={}, segment count={}, slot={}",
                    beginSegmentIndex, segmentCount, slot);
        }

        HashMap<Short, HashMap<String, CompressedValue>> groupedBySlot = new HashMap<>();
        for (int i = 0; i < segmentCount; i++) {
            if (!buffer.hasRemaining()) {
                break;
            }

            var offset = buffer.position();

            if (SegmentBatch2.isSegmentBytesTight(buffer.array(), offset)) {
//                assert remoteReplProperties.isSegmentUseCompression();

                var buffer2 = ByteBuffer.wrap(buffer.array(), offset, segmentLength).slice();
                // iterate sub blocks, refer to SegmentBatch.tight
                for (int subBlockIndex = 0; subBlockIndex < SegmentBatch.MAX_BLOCK_NUMBER; subBlockIndex++) {
                    buffer2.position(SegmentBatch.subBlockMetaPosition(subBlockIndex));
                    var subBlockOffset = buffer2.getShort();
                    if (subBlockOffset == 0) {
                        // skip
                        break;
                    }
                    var subBlockLength = buffer2.getShort();

                    var decompressedBytes = new byte[segmentLength];
                    var d = Zstd.decompressByteArray(decompressedBytes, 0, segmentLength,
                            buffer.array(), offset + subBlockOffset, subBlockLength);
                    if (d != segmentLength) {
                        var segmentIndex = beginSegmentIndex + i;
                        throw new IllegalStateException("Decompress error, s=" + slot
                                + ", i=" + segmentIndex + ", sbi=" + subBlockIndex + ", d=" + d + ", chunkSegmentLength=" + segmentLength);
                    }

                    SegmentBatch2.iterateFromSegmentBytes(decompressedBytes, (key, cv, offsetInThisSegment) -> {
                        if (cv.isExpired()) {
                            return;
                        }

                        var slotInner = targetSlotForReplKey(key);
                        putGroupedCvIfSeqBigger(groupedBySlot, slotInner, key, cv);
                    });
                }
            } else {
                SegmentBatch2.iterateFromSegmentBytes(buffer.array(), offset, segmentLength, (key, cv, offsetInThisSegment) -> {
                    if (cv.isExpired()) {
                        return;
                    }

                    var slotInner = targetSlotForReplKey(key);
                    putGroupedCvIfSeqBigger(groupedBySlot, slotInner, key, cv);
                });
            }

            buffer.position(offset + segmentLength);
        }

        Promise<Void> pendingWrites = null;
        if (!groupedBySlot.isEmpty()) {
            Promise<Void>[] promises = new Promise[groupedBySlot.size()];
            int pi = 0;
            for (var entry : groupedBySlot.entrySet()) {
                var slotInner = entry.getKey();
                var targetOneSlot = localPersist.oneSlot(slotInner);
                promises[pi++] = targetOneSlot.asyncRun(() -> {
                    for (var entry2 : entry.getValue().entrySet()) {
                        var key = entry2.getKey();
                        var cv = entry2.getValue();
                        var bucketIndex = KeyHash.bucketIndex(cv.getKeyHash());
                        targetOneSlot.putIfSeqBigger(key, bucketIndex, cv, true);
                    }
                });
            }
            pendingWrites = promises.length == 1 ? promises[0] : Promises.all(promises);
        }

        boolean isLastBatch = maxSegmentNumber == beginSegmentIndex + segmentBatchCount;
        if (isLastBatch) {
            // next step, fetch exists wal
            log.info("Repl slave exists: fetched, request next step={}, slot={}", exists_wal.name(), slot);
            return wrapExistsReplyAfter(pendingWrites, slot, Repl.reply(slot, replPair, exists_wal, new RawBytesContent(new byte[4])));
        }

        var nextBatchBeginSegmentIndex = beginSegmentIndex + segmentBatchCount;
        var content = fillBytes(4, buf -> buf.putInt(nextBatchBeginSegmentIndex));

        var oneSlot = localPersist.oneSlot(slot);
        if (nextBatchBeginSegmentIndex % (64 * 1024) == 0) {
            return delayNextExistsRequest(pendingWrites, slot, oneSlot, 100,
                    () -> replPair.write(exists_chunk_segments, content));
        }

        return wrapExistsReplyAfter(pendingWrites, slot, Repl.reply(slot, replPair, exists_chunk_segments, content));
    }

    private Repl.ReplReply incremental_big_string(short slot, byte[] contentBytes) {
        // server received from client
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 8 + 4) {
            throw new IllegalArgumentException("Repl master handle error: incremental big string payload too short, slot=" + slot);
        }
        var uuid = buffer.getLong();
        var kenLength = buffer.getInt();
        if (kenLength < 0 || kenLength > buffer.remaining()) {
            throw new IllegalArgumentException("Repl master handle error: incremental big string key length invalid=" + kenLength + ", slot=" + slot);
        }
        var keyBytes = new byte[kenLength];
        buffer.get(keyBytes);
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("Repl master handle error: incremental big string payload has trailing bytes, slot=" + slot);
        }
        var key = Wal.keyString(keyBytes);

        log.info("Repl master catch-up: send big string, uuid={}, key={}, slot={}", uuid, key, slot);

        var s = slot(key);

        var oneSlot = localPersist.oneSlot(slot);
        var bigStringFiles = oneSlot.getBigStringFiles();
        var bigStringBytes = bigStringFiles.getBigStringBytes(uuid, s.bucketIndex(), s.keyHash());
        if (bigStringBytes == null) {
            log.warn("Repl master catch-up: big string bytes missing (file already deleted), uuid={}, key={}, slot={}", uuid, key, slot);
            bigStringBytes = new byte[0];
        }

        byte[] finalBigStringBytes = bigStringBytes;
        var content = fillBytes(8 + 4 + kenLength + bigStringBytes.length, buf -> {
            buf.putLong(uuid);
            buf.putInt(kenLength);
            buf.put(keyBytes);
            if (finalBigStringBytes.length > 0) {
                buf.put(finalBigStringBytes);
            }
        });

        return Repl.reply(slot, replPair, s_incremental_big_string, content);
    }

    private Repl.ReplReply s_incremental_big_string(short streamSlot, byte[] contentBytes) {
        // client received from server
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 8 + 4) {
            throw new IllegalArgumentException("Repl slave handle error: incremental big string payload too short, slot=" + streamSlot);
        }
        var uuid = buffer.getLong();
        var kenLength = buffer.getInt();
        if (kenLength < 0 || kenLength > buffer.remaining()) {
            throw new IllegalArgumentException("Repl slave handle error: incremental big string key length invalid=" + kenLength + ", slot=" + streamSlot);
        }
        var keyBytes = new byte[kenLength];
        buffer.get(keyBytes);
        var key = Wal.keyString(keyBytes);

        // master big string file already deleted, skip
        if (buffer.hasRemaining()) {
            var bigStringBytes = new byte[buffer.remaining()];
            buffer.get(bigStringBytes);
            var s = slot(key);
            var oneSlot = localPersist.oneSlot(s.slot());
            var writePromise = oneSlot.asyncRun(() -> {
                var bigStringFiles = oneSlot.getBigStringFiles();
                var isWriteOk = bigStringFiles.writeBigStringBytes(uuid, s.bucketIndex(), s.keyHash(), bigStringBytes);
                if (!isWriteOk) {
                    throw new IOException("Repl slave catch-up write big string file error, uuid=" + uuid
                            + ", key=" + key + ", slot=" + s.slot());
                }
                if (oneSlot.getDynConfig().isBinlogOn()) {
                    var bufOrCv = oneSlot.get(key, s.bucketIndex(), s.keyHash());
                    if (bufOrCv != null) {
                        var cv = bufOrCv.cv() != null ? bufOrCv.cv()
                                : CompressedValue.decode(bufOrCv.buf(), keyBytes, s.keyHash());
                        if (cv.isBigString() && cv.getBigStringMetaUuid() == uuid) {
                            oneSlot.appendBinlog(new XBigStrings(uuid, s.bucketIndex(), s.keyHash(), key, cv.encode()));
                        }
                    }
                }
                log.info("Repl slave catch-up: big string applied, uuid={}, key={}, slot={}", uuid, key, s.slot());
            });
            // Defer clearing the in-flight list until the target-slot file write completes,
            // so gate-readiness sees an accurate pending count. whenResult fires on the
            // caller's thread (stream slot eventloop), preserving @ForSlaveField safety.
            // After the last pending fetch clears, re-publish readiness if the stream was
            // otherwise caught up — covers the readonly no-more-binlog path where no
            // further catch-up requests will arrive to re-evaluate.
            writePromise.whenResult(v -> {
                replPair.doneFetchBigStringUuid(uuid);
                if (!replPair.hasPendingBigStringFetches() && replPair.isAllCaughtUp()) {
                    tryRePublishReadiness(streamSlot);
                }
            }).whenException(e -> {
                log.error("Repl slave catch-up: big string write failed, uuid={}, key={}, slot={}", uuid, key, s.slot(), e);
            });
        } else {
            log.warn("Repl slave catch-up: big string skipped, master file missing, uuid={}, key={}, slot={}", uuid, key, streamSlot);
            replPair.doneFetchBigStringUuid(uuid);
            if (!replPair.hasPendingBigStringFetches() && replPair.isAllCaughtUp()) {
                tryRePublishReadiness(streamSlot);
            }
        }

        return Repl.emptyReply();
    }

    private void tryRePublishReadiness(short streamSlot) {
        try {
            if (localPersist.isAsSlaveScaleUp()) {
                localPersist.publishStreamReadyAndRefreshGate(streamSlot, true);
            } else {
                var oneSlot = localPersist.oneSlot(streamSlot);
                if (!oneSlot.isCanRead()) {
                    oneSlot.setCanRead(true);
                }
            }
        } catch (Exception e) {
            log.error("Repl re-publish stream readiness after big string fetch failed, slot={}", streamSlot, e);
        }
    }

    private Repl.ReplReply exists_big_string(short slot, byte[] contentBytes) {
        // server received from client
        // send back exists big string to client, with flag can do next step
        // client already persisted big string uuid, send to client exclude sent big string
        // (a null repl pair during topology switch is handled centrally in handleReplInner)
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 4) {
            throw new IllegalArgumentException("Repl master handle error: exists big string payload too short, slot=" + slot);
        }
        var bucketIndex = buffer.getInt();
        if (buffer.remaining() % 16 != 0) {
            throw new IllegalArgumentException("Repl master handle error: exists big string sent id payload length invalid, slot=" + slot);
        }
        var sentIdList = new ArrayList<BigStringFiles.IdWithKey>();
        while (buffer.hasRemaining()) {
            var uuid = buffer.getLong();
            var keyHash = buffer.getLong();
            sentIdList.add(new BigStringFiles.IdWithKey(uuid, bucketIndex, keyHash, ""));
        }
        if (slot == 0 && bucketIndex % (1024 * 100) == 0) {
            log.info("Repl master exists: send big strings, slave already has id list={}, bucket index={}, slot={}", sentIdList, bucketIndex, slot);
        }

        var bucketsPerSlot = ConfForSlot.global.confBucket.bucketsPerSlot;
        if (bucketIndex < 0 || bucketIndex >= bucketsPerSlot) {
            throw new IllegalArgumentException("Repl master handle error: exists big string bucket index invalid=" + bucketIndex + ", slot=" + slot);
        }

        var oneSlot = localPersist.oneSlot(slot);
        var bigStringFiles = oneSlot.getBigStringFiles();
        var idListInMaster = bigStringFiles.getBigStringFileIdList(bucketIndex);
        // The slave needs the real key to route the big string to its target slot, so never send an
        // unrecoverable (empty) key; skip such entries so the wire always carries keyLength > 0.
        idListInMaster.removeIf(id -> {
            if (id.key().isEmpty()) {
                log.warn("Repl master skip big string with unrecoverable key, uuid={}, bucket index={}, slot={}",
                        id.uuid(), bucketIndex, slot);
                return true;
            }
            return false;
        });
        if (idListInMaster.isEmpty() && bucketIndex == bucketsPerSlot - 1) {
            return Repl.reply(slot, replPair, s_exists_big_string, NextStepContent.INSTANCE);
        }

        var bigStringDir = oneSlot.getBigStringDir();
        var toSlaveExistsBigString = new ToSlaveExistsBigString(bucketIndex, bigStringDir, idListInMaster, sentIdList);
        return Repl.reply(slot, replPair, s_exists_big_string, toSlaveExistsBigString);
    }

    private Reply s_exists_big_string(short slot, byte[] contentBytes) {
        // client received from server
        if (NextStepContent.isNextStep(contentBytes)) {
            // next step, fetch exists chunk segments
            log.info("Repl slave exists: fetched, request next step={}, slot={}", exists_short_string.name(), slot);
            return Repl.reply(slot, replPair, exists_short_string, new RawBytesContent(new byte[4]));
        }

        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 4 + 4 + 1) {
            throw new IllegalArgumentException("Repl slave handle error: big string payload too short");
        }
        // remote bucket index
        var bucketIndex = buffer.getInt();
        var bigStringCount = buffer.getInt();
        if (bigStringCount < 0) {
            throw new IllegalArgumentException("Repl slave handle error: big string count invalid=" + bigStringCount + ", slot=" + slot);
        }
        var isCurrentBucketDoneFlag = buffer.get();
        if (isCurrentBucketDoneFlag != 0 && isCurrentBucketDoneFlag != 1) {
            throw new IllegalArgumentException("Repl slave handle error: big string current-bucket-done flag invalid="
                    + isCurrentBucketDoneFlag + ", slot=" + slot);
        }
        var isCurrentBucketDone = isCurrentBucketDoneFlag == 1;

        var remoteReplProperties = requireRemoteReplProperties(replPair, "big string", slot);
        var bucketsPerSlotRemote = remoteReplProperties.bucketsPerSlot();
        if (bucketIndex < 0 || bucketIndex >= bucketsPerSlotRemote) {
            throw new IllegalArgumentException("Repl slave handle error: big string bucket index invalid=" + bucketIndex + ", slot=" + slot);
        }

        if (slot == 0 && bucketIndex % (1024 * 100) == 0) {
            log.info("Repl slave exists: apply big strings, count={}, bucket index={}, slot={}", bigStringCount, bucketIndex, slot);
        }

        record BigStringEntry(long uuid, short slotInner, int bucketIndexInner, long keyHash, int offset, int length) {
        }

        ArrayList<BigStringEntry> entries = null;
        if (bigStringCount > 0) {
            entries = new ArrayList<>(bigStringCount);

            for (int i = 0; i < bigStringCount; i++) {
                if (buffer.remaining() < 8 + 8 + 4) {
                    throw new IllegalArgumentException("Repl slave handle error: big string entry header incomplete, slot=" + slot);
                }

                var uuid = buffer.getLong();
                var keyHash = buffer.getLong();
                var keyLength = buffer.getInt();
                if (keyLength <= 0 || keyLength > buffer.remaining() - 4) {
                    throw new IllegalArgumentException("Repl slave handle error: big string key length invalid=" + keyLength + ", slot=" + slot);
                }
                var keyBytes = new byte[keyLength];
                buffer.get(keyBytes);
                var bigStringBytesLength = buffer.getInt();
                if (bigStringBytesLength < 0 || bigStringBytesLength > buffer.remaining()) {
                    throw new IllegalArgumentException("Repl slave handle error: big string payload length invalid=" + bigStringBytesLength + ", slot=" + slot);
                }
                var offset = buffer.position();

                // The master always sends the real key (keyLength > 0), so route by the key's target slot.
                var slotInner = targetSlotForReplKey(Wal.keyString(keyBytes));
                var bucketIndexInner = KeyHash.bucketIndex(keyHash);
                entries.add(new BigStringEntry(uuid, slotInner, bucketIndexInner, keyHash, offset, bigStringBytesLength));
                buffer.position(offset + bigStringBytesLength);
            }
        }

        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("Repl slave handle error: big string payload has trailing bytes, slot=" + slot);
        }

        Promise<Void> pendingWrites = null;
        if (entries != null) {
            Promise<Void>[] promises = new Promise[entries.size()];
            int pi = 0;
            for (var entry : entries) {
                var targetOneSlot = localPersist.oneSlot(entry.slotInner());
                promises[pi++] = targetOneSlot.asyncRun(() -> {
                    var isWriteOk = targetOneSlot.getBigStringFiles().writeBigStringBytes(entry.uuid(), entry.bucketIndexInner(),
                            entry.keyHash(), contentBytes, entry.offset(), entry.length());
                    if (!isWriteOk) {
                        throw new IOException("Repl slave exists write big string file error, uuid=" + entry.uuid()
                                + ", bucket index=" + entry.bucketIndexInner() + ", slot=" + entry.slotInner());
                    }
                });
            }
            pendingWrites = promises.length == 1 ? promises[0] : Promises.all(promises);
        }

        var finalEntries = entries;
        return wrapExistsReplyAfter(pendingWrites, slot, () -> {
            if (isCurrentBucketDone) {
                replPair.clearExistsBigStringSentIds(bucketIndex);
                if (bucketIndex == bucketsPerSlotRemote - 1) {
                    log.info("Repl slave exists: fetched, request next step={}, slot={}", exists_short_string.name(), slot);
                    return Repl.reply(slot, replPair, exists_short_string, new RawBytesContent(new byte[4]));
                } else {
                    return fetchExistsBigString(slot, bucketIndex + 1);
                }
            } else {
                if (finalEntries != null) {
                    for (var entry : finalEntries) {
                        replPair.addExistsBigStringSentId(bucketIndex, entry.uuid(), entry.keyHash());
                    }
                }
                return fetchExistsBigString(slot, bucketIndex);
            }
        });
    }

    @VisibleForTesting
    SlotWithKeyHash findKeyMustInSlot(short targetSlot, String prefix) {
        for (int i = 0; i < 10_000; i++) {
            var key = prefix + i;
            var s = BaseCommand.slot(key, slotNumber);
            if (s.slot() == targetSlot) {
                return s;
            }
        }
        throw new RuntimeException("not found key must in slot");
    }

    @VisibleForTesting
    Repl.ReplReply fetchExistsBigString(short slot, int bucketIndex) {
        var set = replPair.getExistsBigStringSentIds(bucketIndex);
        if (set == null) {
            var content = fillBytes(4, buf -> buf.putInt(bucketIndex));
            return Repl.reply(slot, replPair, exists_big_string, content);
        }

        var content = fillBytes(4 + 16 * set.size(), buf -> {
            buf.putInt(bucketIndex);
            for (var one : set) {
                buf.putLong(one.uuid());
                buf.putLong(one.keyHash());
            }
        });

        return Repl.reply(slot, replPair, exists_big_string, content);
    }

    private Reply exists_short_string(short slot, byte[] contentBytes) {
        // server received from client
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 4) {
            throw new IllegalArgumentException("Repl master handle error: exists short string payload too short, slot=" + slot);
        }
        var walGroupIndex = buffer.getInt();
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("Repl master handle error: exists short string payload has trailing bytes, slot=" + slot);
        }
        var walGroupNumber = Wal.calcWalGroupNumber();
        if (walGroupIndex < 0 || walGroupIndex >= walGroupNumber) {
            throw new IllegalArgumentException("Repl master handle error: exists short string wal group index invalid=" + walGroupIndex + ", slot=" + slot);
        }

        var oneSlot = localPersist.oneSlot(slot);
        var slice = new Slice();
        slice.writeInt(walGroupIndex);

        var oneChargeBucketNumber = ConfForSlot.global.confWal.oneChargeBucketNumber;
        var beginBucketIndex = walGroupIndex * oneChargeBucketNumber;
        for (int bucketIndex = beginBucketIndex; bucketIndex < beginBucketIndex + oneChargeBucketNumber; bucketIndex++) {
            oneSlot.getKeyLoader().encodeShortStringListToBuf(bucketIndex, slice);
        }

        return new Repl.ReplReplyFromBytes(replPair.getSlaveUuid(), slot, s_exists_short_string, slice.getArray(), 0, slice.getWriteIndex());
    }

    private Reply s_exists_short_string(short slot, byte[] contentBytes) {
        // client received from server
        var slice = new Slice(contentBytes);
        if (slice.readableBytes() < 4) {
            throw new IllegalArgumentException("Repl slave handle error: short string payload too short");
        }
        // remote
        var walGroupIndex = slice.readInt();

        var remoteReplProperties = requireRemoteReplProperties(replPair, "short string", slot);
        var walGroupNumberRemote = remoteReplProperties.bucketsPerSlot() / remoteReplProperties.oneChargeBucketNumber();
        if (walGroupIndex < 0 || walGroupIndex >= walGroupNumberRemote) {
            throw new IllegalArgumentException("Repl slave handle error: short string wal group index invalid=" + walGroupIndex + ", slot=" + slot);
        }

        HashMap<Short, HashMap<String, CompressedValue>> groupedBySlot = new HashMap<>();
        KeyLoader.decodeShortStringListFromBuf(slice, (keyHash, expireAt, seq, key, valueBytes) -> {
            var slotInner = targetSlotForReplKey(key);
            var cv = CompressedValue.decode(valueBytes, Wal.keyBytes(key), keyHash);
            putGroupedCvIfSeqBigger(groupedBySlot, slotInner, key, cv);
        });

        Promise<Void> pendingWrites = null;
        if (!groupedBySlot.isEmpty()) {
            Promise<Void>[] promises = new Promise[groupedBySlot.size()];
            int pi = 0;
            for (var entry : groupedBySlot.entrySet()) {
                var slotInner = entry.getKey();
                var targetOneSlot = localPersist.oneSlot(slotInner);
                promises[pi++] = targetOneSlot.asyncRun(() -> {
                    for (var entry2 : entry.getValue().entrySet()) {
                        var key = entry2.getKey();
                        var cv = entry2.getValue();
                        var bucketIndex = KeyHash.bucketIndex(cv.getKeyHash());
                        targetOneSlot.putIfSeqBigger(key, bucketIndex, cv, true);
                    }
                });
            }
            pendingWrites = promises.length == 1 ? promises[0] : Promises.all(promises);
        }

        if (walGroupIndex == walGroupNumberRemote - 1) {
            log.info("Repl slave exists: fetched, request next step={}, slot={}", exists_chunk_segments.name(), slot);
            return wrapExistsReplyAfter(pendingWrites, slot, Repl.reply(slot, replPair, exists_chunk_segments, new RawBytesContent(new byte[4])));
        }

        var firstOneSlot = localPersist.currentThreadFirstOneSlot();
        var nextGroupIndex = walGroupIndex + 1;
        if (nextGroupIndex % 1024 == 0) {
            // delay; wait for pending cross-slot writes, then schedule the next request
            return delayNextExistsRequest(pendingWrites, slot, firstOneSlot, 1000,
                    () -> replPair.write(exists_short_string, fillBytes(4, buf -> buf.putInt(nextGroupIndex))));
        }

        return wrapExistsReplyAfter(pendingWrites, slot, Repl.reply(slot, replPair, exists_short_string, fillBytes(4, buf -> buf.putInt(nextGroupIndex))));
    }

    private Repl.ReplReply exists_dict(short slot, byte[] contentBytes) {
        // server received from client
        // client already persisted dict seq, send to client exclude sent dict
        ArrayList<Integer> sentDictSeqList = new ArrayList<>();
        if (!NextStepContent.isNextStep(contentBytes) && contentBytes.length % 4 != 0) {
            throw new IllegalArgumentException("Repl master handle error: exists dict sent seq payload length invalid, slot=" + slot);
        }
        if (contentBytes.length >= 4) {
            var sentDictSeqCount = contentBytes.length / 4;

            var buffer = ByteBuffer.wrap(contentBytes);
            for (int i = 0; i < sentDictSeqCount; i++) {
                sentDictSeqList.add(buffer.getInt());
            }
        }
        log.info("Repl master exists: send dicts, slave already has seq list={}, slot={}", sentDictSeqList, slot);

        var cacheDictBySeqCopy = dictMap.getCacheDictBySeqCopy();
        var cacheDictCopy = dictMap.getCacheDictCopy();

        var content = new ToSlaveExistsDict(cacheDictCopy, cacheDictBySeqCopy, sentDictSeqList);
        return Repl.reply(slot, replPair, s_exists_dict, content);
    }

    private Repl.ReplReply s_exists_dict(short slot, byte[] contentBytes) {
        // client received from server
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 4) {
            throw new IllegalArgumentException("Repl slave handle error: dict payload too short");
        }

        var dictCount = buffer.getInt();
        if (dictCount < 0) {
            throw new IllegalArgumentException("Repl slave handle error: dict count invalid=" + dictCount + ", slot=" + slot);
        }
        log.info("Repl slave exists: apply dicts, count={}, slot={}", dictCount, slot);

        ArrayList<Dict.DictWithKeyPrefixOrSuffix> dictWithKeys = new ArrayList<>(dictCount);
        // decode
        try {
            for (int i = 0; i < dictCount; i++) {
                if (buffer.remaining() < 4) {
                    throw new IllegalArgumentException("Repl slave handle error: dict payload length header incomplete, slot=" + slot);
                }

                var encodeLength = buffer.getInt();
                if (encodeLength <= 0 || encodeLength > buffer.remaining()) {
                    throw new IllegalArgumentException("Repl slave handle error: dict payload length invalid=" + encodeLength + ", slot=" + slot);
                }
                var encodeBytes = new byte[encodeLength];
                buffer.get(encodeBytes);

                var is = new DataInputStream(new ByteArrayInputStream(encodeBytes));
                var dictWithKeyPrefixOrSuffix = Dict.decode(is);

                if (dictWithKeyPrefixOrSuffix == null) {
                    throw new IllegalArgumentException("Repl slave decode dict error, slot=" + slot);
                }

                dictWithKeys.add(dictWithKeyPrefixOrSuffix);
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("Repl slave handle error: dict payload has trailing bytes, slot=" + slot);
        }

        for (var dictWithKeyPrefixOrSuffix : dictWithKeys) {
            var dict = dictWithKeyPrefixOrSuffix.dict();
            var keyPrefixOrSuffix = dictWithKeyPrefixOrSuffix.keyPrefixOrSuffix();
            // idempotent, seq-preserving apply: every slot fetches dicts during its own exists phase now,
            // so the same seq may arrive on more than one slot — store once, no-op the rest, never regenerate.
            dictMap.putDictIfNotExist(keyPrefixOrSuffix, dict);
            log.info("Repl slave exists: dict applied, dict with key={}, slot={}", dictWithKeyPrefixOrSuffix, slot);
        }

        // next step, fetch big string
        replPair.clearAllExistsBigStringSentIds();
        log.info("Repl slave exists: fetched, request next step={}, slot={}", exists_big_string.name(), slot);
        return fetchExistsBigString(slot, 0);
    }

    private Repl.ReplReply exists_all_done(short slot, byte[] contentBytes) {
        // server received from client
        if (!NextStepContent.isNextStep(contentBytes)) {
            throw new IllegalArgumentException("Repl master handle error: exists all done payload invalid, slot=" + slot);
        }
        log.info("Repl master exists: slave reports all exists data fetched, ack it, slave uuid={}, slave={}, slot={}",
                replPair.getSlaveUuid(), replPair.getHostAndPort(), slot);
        return Repl.reply(slot, replPair, s_exists_all_done, NextStepContent.INSTANCE);
    }

    private Repl.ReplReply s_exists_all_done(short slot, byte[] contentBytes) {
        // client received from server
        if (!NextStepContent.isNextStep(contentBytes)) {
            throw new IllegalArgumentException("Repl slave handle error: exists all done payload invalid, slot=" + slot);
        }
        log.info("Repl slave exists: master acked all exists data fetched, begin catch-up, slave uuid={}, master={}, slot={}",
                replPair.getSlaveUuid(), replPair.getHostAndPort(), slot);

        var oneSlot = localPersist.oneSlot(slot);
        var metaChunkSegmentIndex = oneSlot.getMetaChunkSegmentIndex();
        oneSlot.updateChunkSegmentIndexFromMeta();

        var binlogMasterUuid = metaChunkSegmentIndex.getMasterUuid();
        var lastUpdatedFileIndexAndOffset = metaChunkSegmentIndex.getMasterBinlogFileIndexAndOffset();
        var lastUpdatedFileIndex = lastUpdatedFileIndexAndOffset.fileIndex();
        var lastUpdatedOffset = lastUpdatedFileIndexAndOffset.offset();

        // update exists data all fetched done
        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(binlogMasterUuid, true,
                lastUpdatedFileIndex, lastUpdatedOffset);

        // begin incremental data catch up
        var marginLastUpdatedOffset = Binlog.marginFileOffset(lastUpdatedOffset);
        var content = toMasterCatchUp(binlogMasterUuid, lastUpdatedFileIndex, marginLastUpdatedOffset, lastUpdatedOffset);
        return Repl.reply(slot, replPair, catch_up, content);
    }

    private Repl.ReplReply catch_up(short slot, byte[] contentBytes) {
        // server received from client
        var buffer = ByteBuffer.wrap(contentBytes);
        if (buffer.remaining() < 8 + 4 + 8 + 8) {
            throw new IllegalArgumentException("Repl master handle error: catch up payload too short, slot=" + slot);
        }
        var binlogMasterUuid = buffer.getLong();
        var needFetchFileIndex = buffer.getInt();
        var needFetchOffset = buffer.getLong();
        var lastUpdatedOffset = buffer.getLong();
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("Repl master handle error: catch up payload has trailing bytes, slot=" + slot);
        }
        if (needFetchFileIndex < 0) {
            throw new IllegalArgumentException("Repl master handle error: catch up need fetch file index invalid=" + needFetchFileIndex + ", slot=" + slot);
        }
        if (needFetchOffset < 0) {
            throw new IllegalArgumentException("Repl master handle error: catch up need fetch offset invalid=" + needFetchOffset + ", slot=" + slot);
        }
        if (lastUpdatedOffset < 0) {
            throw new IllegalArgumentException("Repl master handle error: catch up last updated offset invalid=" + lastUpdatedOffset + ", slot=" + slot);
        }

        if (needFetchOffset == 0) {
            log.info("Repl master catch-up: serve slave from new binlog file, slave uuid={}, master={}, file index={}, offset={}, slot={}",
                    replPair.getSlaveUuid(), replPair.getHostAndPort(), needFetchFileIndex, needFetchOffset, slot);
        }

        var binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength;
        if (needFetchOffset % binlogOneSegmentLength != 0) {
            throw new IllegalArgumentException("Repl master handle error: catch up offset=" + needFetchOffset +
                    " is not a multiple of binlog one segment length=" + binlogOneSegmentLength);
        }

        var oneSlot = localPersist.oneSlot(slot);
        if (oneSlot.getMasterUuid() != binlogMasterUuid) {
            var errorMessage = "Repl master handle error: master uuid not match";
            log.error(errorMessage);
            return Repl.error(slot, replPair, errorMessage);
        }

        var isMasterReadonlyByte = oneSlot.isReadonly() ? (byte) 1 : (byte) 0;

        // is readonly byte + current file index + current offset
        var binlog = oneSlot.getBinlog();
        var currentFo = binlog.currentFileIndexAndOffset();

        var onlyReadonlyResponseContent = fillBytes(1 + 4 + 8, buf -> {
            buf.put(isMasterReadonlyByte);
            buf.putInt(currentFo.fileIndex());
            buf.putLong(currentFo.offset());
        });

        if (needFetchOffset != lastUpdatedOffset) {
            // check if slave already catch up to last binlog segment offset
            if (currentFo.fileIndex() == needFetchFileIndex && currentFo.offset() == lastUpdatedOffset) {
                replPair.setSlaveLastCatchUpBinlogFileIndexAndOffset(currentFo);
                replPair.setAllCaughtUp(true);
                return Repl.reply(slot, replPair, s_catch_up, onlyReadonlyResponseContent);
            }
        }

        byte[] readSegmentBytes;
        try {
            readSegmentBytes = binlog.readPrevRafOneSegment(needFetchFileIndex, needFetchOffset);
        } catch (IOException e) {
            var errorMessage = "Repl master handle error: read binlog file error";
            // need not exception stack trace
            log.error("{}={}", errorMessage, e.getMessage());
            return Repl.error(slot, replPair, errorMessage + "=" + e.getMessage());
        }

        // all fetched
        if (readSegmentBytes == null) {
            var fo = new Binlog.FileIndexAndOffset(needFetchFileIndex, lastUpdatedOffset);
            replPair.setSlaveLastCatchUpBinlogFileIndexAndOffset(fo);
            replPair.setAllCaughtUp(true);
            return Repl.reply(slot, replPair, s_catch_up, onlyReadonlyResponseContent);
        }

        // 1 byte for readonly
        // 4 bytes for need fetch file index
        // 8 bytes for need fetch offset
        // 4 bytes for current file index
        // 8 bytes for current offset
        var content = fillBytes(1 + 4 + 8 + 4 + 8 + 4 + readSegmentBytes.length, buf -> {
            buf.put(isMasterReadonlyByte);
            buf.putInt(needFetchFileIndex);
            buf.putLong(needFetchOffset);
            buf.putInt(currentFo.fileIndex());
            buf.putLong(currentFo.offset());
            buf.putInt(readSegmentBytes.length);
            buf.put(readSegmentBytes);
        });

        // may be no aligned, only for response when 'info replication'
        // when do next catch up, slave will send margined offset
        // refer to s_catch_up method, 'var marginLastUpdatedOffset = Binlog.marginFileOffset(lastUpdatedOffset);'
        replPair.setSlaveLastCatchUpBinlogFileIndexAndOffset(new Binlog.FileIndexAndOffset(needFetchFileIndex,
                needFetchOffset + readSegmentBytes.length));
        return Repl.reply(slot, replPair, s_catch_up, content);
    }

    private long catchUpLoopCount = 0L;

    private Reply s_catch_up(short slot, byte[] contentBytes) {
        catchUpLoopCount++;
        var catchUpIntervalMillis = ConfForSlot.global.confRepl.catchUpIntervalMillis;

        // client received from server
        replPair.setLastGetCatchUpResponseMillis(System.currentTimeMillis());

        var oneSlot = localPersist.oneSlot(slot);
        var metaChunkSegmentIndex = oneSlot.getMetaChunkSegmentIndex();
        var binlogMasterUuid = metaChunkSegmentIndex.getMasterUuid();

        // last updated means next batch, but not fetch yet, refer end of this method
        var lastUpdatedFileIndexAndOffset = metaChunkSegmentIndex.getMasterBinlogFileIndexAndOffset();
        var lastUpdatedFileIndex = lastUpdatedFileIndexAndOffset.fileIndex();
        var lastUpdatedOffset = lastUpdatedFileIndexAndOffset.offset();

        // No first-slot barrier: every slot fetches and applies its own dicts during its own exists phase
        // (see hi()), so a slot can begin incremental catch-up as soon as its own exists fetch completes,
        // independently of any other slot.

        // master has no more binlog to catch up, delay to catch up again
        // 13 -> readonly byte + current file index + current offset
        // 2 -> pong trigger slave begin to do catch_up again
        if (contentBytes.length == 13 || contentBytes.length == 2) {
            if (contentBytes.length == 2 && (contentBytes[0] != 0 || contentBytes[1] != 0)) {
                throw new IllegalArgumentException("Repl slave handle error: catch up pong trigger payload invalid, slot=" + slot);
            }
            boolean resetMasterReadonlyByContentBytes = contentBytes.length == 13;
            boolean isMasterReadonly = false;
            if (resetMasterReadonlyByContentBytes) {
                var buffer = ByteBuffer.wrap(contentBytes);
                var masterReadonlyFlag = buffer.get();
                if (masterReadonlyFlag != 0 && masterReadonlyFlag != 1) {
                    throw new IllegalArgumentException("Repl slave handle error: catch up readonly flag invalid=" + masterReadonlyFlag + ", slot=" + slot);
                }
                isMasterReadonly = masterReadonlyFlag == 1;
                var masterCurrentFileIndex = buffer.getInt();
                var masterCurrentOffset = buffer.getLong();
                validateCatchUpPosition(masterCurrentFileIndex, masterCurrentOffset, "current", slot);

                replPair.setMasterReadonly(isMasterReadonly);
                replPair.setAllCaughtUp(true);
                var masterCurrentFo = new Binlog.FileIndexAndOffset(masterCurrentFileIndex, masterCurrentOffset);
                replPair.setMasterBinlogCurrentFileIndexAndOffset(masterCurrentFo);
                replPair.setSlaveLastCatchUpBinlogFileIndexAndOffset(masterCurrentFo);

                // Master has no more binlog: this stream is read-ready unless big-string files are still being fetched
                boolean ready = !replPair.hasPendingBigStringFetches();
                if (localPersist.isAsSlaveScaleUp()) {
                    localPersist.publishStreamReadyAndRefreshGate(slot, ready);
                } else if (oneSlot.isCanRead() != ready) {
                    try {
                        oneSlot.setCanRead(ready);
                        log.info("Repl slave catch-up: caught up to master latest, set can read={}, slot={}", ready, slot);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }
            }

            if (!isMasterReadonly) {
                // use margin file offset
                var marginLastUpdatedOffset = Binlog.marginFileOffset(lastUpdatedOffset);
                var content = toMasterCatchUp(binlogMasterUuid, lastUpdatedFileIndex, marginLastUpdatedOffset, lastUpdatedOffset);
                oneSlot.delayRun(catchUpIntervalMillis, () -> {
                    replPair.write(catch_up, content);
                });
            }
            return Repl.emptyReply();
        }

        if (contentBytes.length < 1 + 4 + 8 + 4 + 8 + 4) {
            throw new IllegalArgumentException("Repl slave handle error: catch up payload too short, slot=" + slot);
        }
        var buffer = ByteBuffer.wrap(contentBytes);
        var masterReadonlyFlag = buffer.get();
        if (masterReadonlyFlag != 0 && masterReadonlyFlag != 1) {
            throw new IllegalArgumentException("Repl slave handle error: catch up readonly flag invalid=" + masterReadonlyFlag + ", slot=" + slot);
        }
        var isMasterReadonly = masterReadonlyFlag == 1;
        var fetchedFileIndex = buffer.getInt();
        var fetchedOffset = buffer.getLong();
        validateCatchUpPosition(fetchedFileIndex, fetchedOffset, "fetched", slot);
        var binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength;
        if (fetchedOffset % binlogOneSegmentLength != 0) {
            throw new IllegalArgumentException("Repl slave handle error: catch up fetched offset invalid=" + fetchedOffset +
                    ", binlog one segment length=" + binlogOneSegmentLength + ", slot=" + slot);
        }

        var masterCurrentFileIndex = buffer.getInt();
        var masterCurrentOffset = buffer.getLong();
        validateCatchUpPosition(masterCurrentFileIndex, masterCurrentOffset, "current", slot);
        var masterCurrentFo = new Binlog.FileIndexAndOffset(masterCurrentFileIndex, masterCurrentOffset);

        var readSegmentLength = buffer.getInt();
        if (readSegmentLength <= 0 || readSegmentLength > buffer.remaining()) {
            throw new IllegalArgumentException("Repl slave handle error: catch up segment length invalid=" + readSegmentLength + ", slot=" + slot);
        }
        var readSegmentBytes = new byte[readSegmentLength];
        buffer.get(readSegmentBytes);
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("Repl slave handle error: catch up payload has trailing bytes, slot=" + slot);
        }

        // update last catch up file index and offset
        var skipBytesN = 0;
        var isLastTimeCatchUpThisSegmentButNotCompleted = lastUpdatedFileIndex == fetchedFileIndex && lastUpdatedOffset > fetchedOffset;
        if (isLastTimeCatchUpThisSegmentButNotCompleted) {
            skipBytesN = (int) (lastUpdatedOffset - fetchedOffset);
        }

        if (skipBytesN > binlogOneSegmentLength) {
            throw new IllegalStateException("Repl slave handle error: skip bytes n=" + skipBytesN +
                    " is greater than binlog one segment length=" + binlogOneSegmentLength + ", slot=" + slot);
        }
        if (skipBytesN > readSegmentLength) {
            throw new IllegalStateException("Repl slave handle error: skip bytes n=" + skipBytesN +
                    " is greater than read segment length=" + readSegmentLength + ", slot=" + slot);
        }

        ArrayList<BinlogContent> decodedContents;
        try {
            decodedContents = Binlog.decode(readSegmentBytes, skipBytesN);
        } catch (Exception e) {
            var errorMessage = "Repl slave handle error: decode and apply binlog error, slot=" + slot;
            log.error(errorMessage, e);
            return Repl.error(slot, replPair, errorMessage + "=" + e.getMessage());
        }

        boolean hasAsyncApply = false;
        for (var content : decodedContents) {
            if (content.isApplyAsync(slot)) {
                hasAsyncApply = true;
                break;
            }
        }

        // Scale-up mode must always route through the async apply path so that Promises.all
        // awaits all cross-slot writes before the fetched-offset is advanced (await-before-advance).
        // In equal-slot mode, hasAsyncApply is false for same-slot entries and the sync path is safe.
        boolean isScaleUp = localPersist.isAsSlaveScaleUp();
        boolean useAsync = hasAsyncApply || isScaleUp;

        if (!useAsync) {
            try {
                for (var content : decodedContents) {
                    content.apply(slot, replPair);
                }
                if (fetchedOffset == 0 && catchUpLoopCount % 10 == 0) {
                    log.info("Repl slave catch-up: applied binlog batch, slave uuid={}, master={}, file index={}, offset={}, applied n={}, slot={}",
                            replPair.getSlaveUuid(), replPair.getHostAndPort(), fetchedFileIndex, fetchedOffset, decodedContents.size(), slot);
                }
                return finishSlaveCatchUpApply(slot, replPair, oneSlot, metaChunkSegmentIndex, binlogMasterUuid,
                        isScaleUp, isMasterReadonly, fetchedFileIndex, fetchedOffset, masterCurrentFileIndex, masterCurrentOffset,
                        readSegmentLength, catchUpIntervalMillis);
            } catch (Exception e) {
                var errorMessage = "Repl slave handle error: decode and apply binlog error, slot=" + slot;
                log.error(errorMessage, e);
                return Repl.error(slot, replPair, errorMessage + "=" + e.getMessage());
            }
        }

        Promise<Void>[] applyPromises = new Promise[decodedContents.size()];
        try {
            for (int i = 0; i < decodedContents.size(); i++) {
                applyPromises[i] = decodedContents.get(i).applyAsync(slot, replPair);
            }
        } catch (Exception e) {
            var errorMessage = "Repl slave handle error: decode and apply binlog error, slot=" + slot;
            log.error(errorMessage, e);
            return Repl.error(slot, replPair, errorMessage + "=" + e.getMessage());
        }

        SettablePromise<Reply> finalPromise = new SettablePromise<>();
        var allApplyPromise = applyPromises.length == 1 ? applyPromises[0] : Promises.all(applyPromises);
        allApplyPromise.whenComplete((unused, e) -> {
            if (e != null) {
                var errorMessage = "Repl slave handle error: decode and apply binlog error, slot=" + slot;
                log.error(errorMessage, e);
                finalPromise.set(Repl.error(slot, replPair, errorMessage + "=" + e.getMessage()));
                return;
            }

            try {
                if (fetchedOffset == 0 && catchUpLoopCount % 10 == 0) {
                    log.info("Repl slave catch-up: applied binlog batch, slave uuid={}, master={}, file index={}, offset={}, applied n={}, slot={}",
                            replPair.getSlaveUuid(), replPair.getHostAndPort(), fetchedFileIndex, fetchedOffset, decodedContents.size(), slot);
                }
                finalPromise.set(finishSlaveCatchUpApply(slot, replPair, oneSlot, metaChunkSegmentIndex, binlogMasterUuid,
                        isScaleUp, isMasterReadonly, fetchedFileIndex, fetchedOffset, masterCurrentFileIndex, masterCurrentOffset,
                        readSegmentLength, catchUpIntervalMillis));
            } catch (Exception ex) {
                var errorMessage = "Repl slave handle error: decode and apply binlog error, slot=" + slot;
                log.error(errorMessage, ex);
                finalPromise.set(Repl.error(slot, replPair, errorMessage + "=" + ex.getMessage()));
            }
        });
        return new AsyncReply(finalPromise);
    }

    private Reply finishSlaveCatchUpApply(short streamSlot, @NotNull ReplPair replPair, @NotNull OneSlot oneSlot,
                                          @NotNull MetaChunkSegmentIndex metaChunkSegmentIndex, long binlogMasterUuid,
                                          boolean isScaleUp, boolean isMasterReadonly, int fetchedFileIndex, long fetchedOffset,
                                          int masterCurrentFileIndex, long masterCurrentOffset, int readSegmentLength,
                                          int catchUpIntervalMillis) {
        replPair.setMasterReadonly(isMasterReadonly);
        replPair.setAllCaughtUp(false);
        replPair.setMasterBinlogCurrentFileIndexAndOffset(new Binlog.FileIndexAndOffset(masterCurrentFileIndex, masterCurrentOffset));

        var isCatchUpToCurrentFile = fetchedFileIndex == masterCurrentFileIndex;
        boolean canRead;
        if (isCatchUpToCurrentFile) {
            var slaveCurrentOffset = fetchedOffset + readSegmentLength;
            var diffOffset = masterCurrentOffset - slaveCurrentOffset;
            canRead = diffOffset < ConfForSlot.global.confRepl.catchUpOffsetMinDiff;
        } else {
            canRead = false;
        }

        // Big-string markers may be persisted (CompressedValue) while the backing files are
        // still queued for fetch or in-flight. Block reads until all files are written.
        if (canRead && replPair.hasPendingBigStringFetches()) {
            canRead = false;
        }

        if (isScaleUp) {
            // 2N scale-up: publish this stream's readiness to the central gate, which fans
            // canRead to ALL local slots only when the global AND changes. Do NOT set canRead
            // per-slot here — any local slot can hold keys from any master stream.
            localPersist.publishStreamReadyAndRefreshGate(streamSlot, canRead);
        } else if ((canRead && !oneSlot.isCanRead()) || (!canRead && oneSlot.isCanRead())) {
            try {
                oneSlot.setCanRead(canRead);
                log.info("Repl slave catch-up: caught up nearly to master latest, set can read={}, slot={}", canRead, streamSlot);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }

        var marginCurrentOffset = Binlog.marginFileOffset(masterCurrentOffset);
        var isCatchUpOffsetInLatestSegment = isCatchUpToCurrentFile && fetchedOffset == marginCurrentOffset;
        if (isCatchUpOffsetInLatestSegment) {
            replPair.setSlaveLastCatchUpBinlogFileIndexAndOffset(
                    new Binlog.FileIndexAndOffset(fetchedFileIndex, fetchedOffset + readSegmentLength));
            metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(binlogMasterUuid, true,
                    fetchedFileIndex, fetchedOffset + readSegmentLength);

            var content = toMasterCatchUp(binlogMasterUuid, fetchedFileIndex, fetchedOffset, fetchedOffset + readSegmentLength);
            oneSlot.delayRun(catchUpIntervalMillis, () -> replPair.write(catch_up, content));
            return Repl.emptyReply();
        }

        var binlogOneSegmentLength = ConfForSlot.global.confRepl.binlogOneSegmentLength;
        if (readSegmentLength != binlogOneSegmentLength) {
            throw new IllegalStateException("Repl slave handle error: read segment length=" + readSegmentLength +
                    " is not equal to binlog one segment length=" + binlogOneSegmentLength);
        }

        replPair.setSlaveLastCatchUpBinlogFileIndexAndOffset(
                new Binlog.FileIndexAndOffset(fetchedFileIndex, fetchedOffset + readSegmentLength));

        var binlogOneFileMaxLength = ConfForSlot.global.confRepl.binlogOneFileMaxLength;
        var isCatchUpLastSegmentInOneFile = fetchedOffset == (binlogOneFileMaxLength - binlogOneSegmentLength);
        var nextCatchUpFileIndex = isCatchUpLastSegmentInOneFile ? fetchedFileIndex + 1 : fetchedFileIndex;
        var nextCatchUpOffset = isCatchUpLastSegmentInOneFile ? 0 : fetchedOffset + binlogOneSegmentLength;

        metaChunkSegmentIndex.setMasterBinlogFileIndexAndOffset(binlogMasterUuid, true,
                nextCatchUpFileIndex, nextCatchUpOffset);

        var content = toMasterCatchUp(binlogMasterUuid, nextCatchUpFileIndex, nextCatchUpOffset, nextCatchUpOffset);
        if (nextCatchUpOffset == 0) {
            log.info("Repl slave ready to catch up to next file, slave uuid={}, {}, binlog file index={}, offset={}, slot={}",
                    replPair.getSlaveUuid(), replPair.getHostAndPort(), nextCatchUpFileIndex, nextCatchUpOffset, streamSlot);

            oneSlot.delayRun(catchUpIntervalMillis, () -> replPair.write(catch_up, content));
            return Repl.emptyReply();
        }
        return Repl.reply(streamSlot, replPair, catch_up, content);
    }

    private static boolean skipTryCatchUpAgainAfterSlaveTcpClientClosed;

    /**
     * Returns whether re-catch-up after slave TCP client close is skipped (test only).
     *
     * @return true if the re-catch-up should be skipped
     */
    @TestOnly
    public static boolean isSkipTryCatchUpAgainAfterSlaveTcpClientClosed() {
        return skipTryCatchUpAgainAfterSlaveTcpClientClosed;
    }

    /**
     * Sets whether re-catch-up after slave TCP client close should be skipped (test only).
     *
     * @param skipTryCatchUpAgainAfterSlaveTcpClientClosed true to skip the re-catch-up
     */
    @TestOnly
    public static void setSkipTryCatchUpAgainAfterSlaveTcpClientClosed(boolean skipTryCatchUpAgainAfterSlaveTcpClientClosed) {
        XGroup.skipTryCatchUpAgainAfterSlaveTcpClientClosed = skipTryCatchUpAgainAfterSlaveTcpClientClosed;
    }

    /**
     * After a slave TCP client is closed, attempts to catch up the slot data again from the master.
     *
     * @param replPairAsSlave the replication pair where this node acts as slave
     * @param mockResultBytes optional mock result bytes used for testing
     */
    public static void tryCatchUpAgainAfterSlaveTcpClientClosed(ReplPair replPairAsSlave, byte[] mockResultBytes) {
        if (skipTryCatchUpAgainAfterSlaveTcpClientClosed) {
            return;

        }
        var log = LoggerFactory.getLogger(XGroup.class);
        var localPersist = LocalPersist.getInstance();

        final var streamSlot = replPairAsSlave.getSlot();
        var oneSlot = localPersist.oneSlot(streamSlot);
        oneSlot.asyncExecute(() -> {
            var metaChunkSegmentIndex = oneSlot.getMetaChunkSegmentIndex();

            var isExistsDataAllFetched = metaChunkSegmentIndex.isExistsDataAllFetched();
            if (!isExistsDataAllFetched) {
                System.out.println("Repl slave try catch up again after slave tcp client close, but exists data not all fetched, slot=" + streamSlot);
                return;
            }

            var lastUpdatedMasterUuid = metaChunkSegmentIndex.getMasterUuid();
            if (lastUpdatedMasterUuid != replPairAsSlave.getMasterUuid()) {
                System.out.println("Repl slave try catch up again after slave tcp client close, but master uuid not match, slot=" + streamSlot);
                return;
            }

            var lastUpdatedFileIndexAndOffset = metaChunkSegmentIndex.getMasterBinlogFileIndexAndOffset();
            var lastUpdatedFileIndex = lastUpdatedFileIndexAndOffset.fileIndex();
            var lastUpdatedOffset = lastUpdatedFileIndexAndOffset.offset();

            var marginLastUpdatedOffset = Binlog.marginFileOffset(lastUpdatedOffset);

            byte[] resultBytes = null;
            if (mockResultBytes != null) {
                resultBytes = mockResultBytes;
            } else {
                // use jedis to get data sync, because need try to connect to master
                var jedisPoolHolder = JedisPoolHolder.getInstance();
                var jedisPool = jedisPoolHolder.createIfNotCached(replPairAsSlave.getHost(), replPairAsSlave.getPort());
                try {
                    resultBytes = JedisPoolHolder.exe(jedisPool, jedis -> {
                        var pong = jedis.ping();
                        System.out.println("Repl slave try ping after slave tcp client close, to " + replPairAsSlave.getHostAndPort() + ", pong=" + pong + ", slot=" + streamSlot);
                        // get data from master
                        // refer RequestHandler.transferDataForXGroup
                        return jedis.get(
                                (
                                        XGroup.X_REPL_AS_GET_CMD_KEY_PREFIX_FOR_DISPATCH + ","
                                                + "slot,"
                                                + streamSlot + ","
                                                + X_CATCH_UP_AS_SUB_CMD + ","
                                                + replPairAsSlave.getSlaveUuid() + ","
                                                + lastUpdatedMasterUuid + ","
                                                + lastUpdatedFileIndex + ","
                                                + marginLastUpdatedOffset + ","
                                                + lastUpdatedOffset
                                ).getBytes()
                        );
                    });
                } catch (Exception e) {
                    System.out.println("Repl slave try catch up again after slave tcp client close error=" + e.getMessage() + ", slot=" + streamSlot);
                    replPairAsSlave.setMasterCanNotConnect(true);
                }
            }

            if (resultBytes == null) {
                System.out.println("Repl slave try catch up again after slave tcp client close, but get data from master is null, slot=" + streamSlot);
                return;
            }

            try {
                var xGroup = new XGroup("", null, null);
                xGroup.replPair = replPairAsSlave;
                xGroup.s_catch_up(streamSlot, resultBytes);

                if (replPairAsSlave.isAllCaughtUp()) {
                    System.out.println("Repl slave try catch up again, is all caught up!!!, slot=" + streamSlot);
                } else {
                    System.out.println("Repl slave try catch up again, is not!!! all caught up!!!, slot=" + streamSlot);
                    // try to loop if not all caught up, but usually can not connect to master, goto exception catch block, ignore
                }
            } catch (Exception e) {
                log.error("Repl slave try catch up again after slave tcp client close error", e);
                replPairAsSlave.setMasterCanNotConnect(true);
            }
        });
    }
}
