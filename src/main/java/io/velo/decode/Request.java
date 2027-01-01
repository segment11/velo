package io.velo.decode;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;

import io.velo.BaseCommand;
import io.velo.RequestHandler;
import io.velo.WriteAttribution;
import io.velo.acl.U;
import io.velo.repl.ReplRequest;

/**
 * A request containing command data, HTTP status, REPL status, and other details.
 */
public class Request {
    /** The command data as an array of byte arrays. */
    private final byte[][] data;

    /** True if this is an HTTP request. */
    private final boolean isHttp;

    /** True if this is a REPL (replication) request. */
    private final boolean isRepl;

    private ReplRequest replRequest;

    /**
     * Returns the underlying replication request.
     *
     * @return the replication request, or {@code null} if this is not a REPL request
     */
    public ReplRequest getReplRequest() {
        return replRequest;
    }

    /**
     * Sets the underlying replication request.
     *
     * @param replRequest the replication request to set
     */
    public void setReplRequest(ReplRequest replRequest) {
        this.replRequest = replRequest;
    }

    /**
     * Returns the command data as an array of byte arrays.
     *
     * @return the command data array
     */
    public byte[][] getData() {
        return data;
    }

    /**
     * Checks whether this is an HTTP request.
     *
     * @return {@code true} if this is an HTTP request
     */
    public boolean isHttp() {
        return isHttp;
    }

    /**
     * Checks whether this is a replication request.
     *
     * @return {@code true} if this is a REPL request
     */
    public boolean isRepl() {
        return isRepl;
    }

    /**
     * Creates a new request.
     *
     * @param data   the command data as an array of byte arrays
     * @param isHttp {@code true} if this is an HTTP request
     * @param isRepl {@code true} if this is a REPL request
     */
    public Request(byte[][] data, boolean isHttp, boolean isRepl) {
        this.data = data;
        this.isHttp = isHttp;
        this.isRepl = isRepl;
        if (isRepl) {
            this.cmd = REPL_AS_CMD;
        } else if (data == null || data.length == 0 || data[0] == null) {
            this.cmd = "";
        } else {
            this.cmd = fastCmd(data[0]);
        }
    }

    /**
     * If set value is too big, do not copy, reuse read buffer.
     */
    BigStringNoMemoryCopy bigStringNoMemoryCopy;

    /**
     * Returns the big-string no-memory-copy marker, if present.
     *
     * @return the big-string marker, or {@code null} if not set
     */
    public BigStringNoMemoryCopy getBigStringNoMemoryCopy() {
        return bigStringNoMemoryCopy;
    }

    /** The ACL utility object for the request. */
    private U u;

    /**
     * Returns the ACL user associated with this request.
     *
     * @return the ACL user object
     */
    public U getU() {
        return u;
    }

    /**
     * Sets the ACL user associated with this request.
     *
     * @param u the ACL user object to set
     */
    public void setU(U u) {
        this.u = u;
    }

    /**
     * Checks whether the current user is allowed to execute this request.
     *
     * @return the ACL check result
     */
    public U.CheckCmdAndKeyResult isAclCheckOk() {
        if (u == null) {
            return U.CheckCmdAndKeyResult.FALSE_WHEN_CHECK_CMD;
        }

        if (RequestHandler.AUTH_COMMAND.equals(cmd)) {
            return U.CheckCmdAndKeyResult.TRUE;
        }

        if (!u.isOn()) {
            return U.CheckCmdAndKeyResult.FALSE_WHEN_CHECK_CMD;
        }
        if (singleSlotWithKeyHash != null) {
            return u.checkCmdAndKey(cmd, data, singleSlotWithKeyHash);
        }
        return u.checkCmdAndKey(cmd, data, slotWithKeyHashList);
    }

    /** The lowercase command of the request, eagerly resolved at construction. */
    private final String cmd;

    /** The slot number for the request. */
    private short slotNumber;

    /**
     * Returns the total slot count for this request.
     *
     * @return the slot number
     */
    public short getSlotNumber() {
        return slotNumber;
    }

    /**
     * Sets the total slot count for this request.
     *
     * @param slotNumber the slot number to set
     */
    public void setSlotNumber(short slotNumber) {
        this.slotNumber = slotNumber;
    }

    /** True if this is a cross-request worker. */
    private boolean isCrossRequestWorker;

    /**
     * Checks whether this request runs on a cross-request worker.
     *
     * @return {@code true} if this is a cross-request worker
     */
    public boolean isCrossRequestWorker() {
        return isCrossRequestWorker;
    }

    /**
     * Marks whether this request runs on a cross-request worker.
     *
     * @param crossRequestWorker {@code true} if this is a cross-request worker
     */
    public void setCrossRequestWorker(boolean crossRequestWorker) {
        isCrossRequestWorker = crossRequestWorker;
    }

    /** The HTTP headers for the request. */
    private Map<String, String> httpHeaders;

    /**
     * Returns the value of an HTTP header by name (case-insensitive fallback).
     *
     * @param header the header name
     * @return the header value, or {@code null} if not found
     */
    public String getHttpHeader(String header) {
        if (httpHeaders == null) {
            return null;
        }

        var headerValue = httpHeaders.get(header);
        if (headerValue != null) {
            return headerValue;
        }

        for (var entry : httpHeaders.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(header)) {
                return entry.getValue();
            }
        }
        return null;
    }

    /**
     * Sets the HTTP headers for this request.
     *
     * @param httpHeaders the HTTP headers as a map
     */
    public void setHttpHeaders(Map<String, String> httpHeaders) {
        this.httpHeaders = httpHeaders;
    }

    /**
     * Removes an HTTP header by name.
     *
     * @param header the header name to remove
     */
    @TestOnly
    public void removeHttpHeader(String header) {
        if (httpHeaders != null) {
            httpHeaders.remove(header);
        }
    }

    /** Single-key fast-path slot metadata; avoids allocating a 1-element ArrayList on GET/SET. */
    private @Nullable BaseCommand.SlotWithKeyHash singleSlotWithKeyHash;

    /** The list of slots with key hashes associated with the request. */
    private ArrayList<BaseCommand.SlotWithKeyHash> slotWithKeyHashList;

    /**
     * Sets a single slot-with-key-hash without allocating an {@link ArrayList}.
     *
     * @param singleSlotWithKeyHash the single slot with key hash
     */
    public void setSingleSlotWithKeyHash(@Nullable BaseCommand.SlotWithKeyHash singleSlotWithKeyHash) {
        this.singleSlotWithKeyHash = singleSlotWithKeyHash;
        this.slotWithKeyHashList = null;
    }

    public boolean hasSingleSlotWithKeyHash() {
        return singleSlotWithKeyHash != null;
    }

    /**
     * Returns the first slot-with-key-hash without allocating when the single-slot fast path is populated.
     *
     * @return the first slot with key hash, or {@code null} if none
     */
    public @Nullable BaseCommand.SlotWithKeyHash getFirstSlotWithKeyHash() {
        if (singleSlotWithKeyHash != null) {
            return singleSlotWithKeyHash;
        }
        return (slotWithKeyHashList == null || slotWithKeyHashList.isEmpty()) ? null : slotWithKeyHashList.getFirst();
    }

    /**
     * Returns the list of slots with key hashes associated with this request.
     *
     * @return the list of slots with key hashes
     */
    public ArrayList<BaseCommand.SlotWithKeyHash> getSlotWithKeyHashList() {
        if (slotWithKeyHashList == null && singleSlotWithKeyHash != null) {
            var list = new ArrayList<BaseCommand.SlotWithKeyHash>(1);
            list.add(singleSlotWithKeyHash);
            slotWithKeyHashList = list;
        }
        return slotWithKeyHashList;
    }

    /**
     * Sets the list of slots with key hashes associated with this request.
     *
     * @param slotWithKeyHashList the list of slots with key hashes
     */
    public void setSlotWithKeyHashList(ArrayList<BaseCommand.SlotWithKeyHash> slotWithKeyHashList) {
        this.singleSlotWithKeyHash = null;
        this.slotWithKeyHashList = slotWithKeyHashList;
    }

    /** Indicates that a slot can be handled by any worker. */
    public static final byte SLOT_CAN_HANDLE_BY_ANY_WORKER = -1;

    /**
     * Returns the single slot for this request, or {@link #SLOT_CAN_HANDLE_BY_ANY_WORKER} if none applies.
     *
     * @return the single slot number, or {@code -1} if not applicable
     */
    public short getSingleSlot() {
        if (isRepl) {
            return replRequest.getSlot();
        }

        if (singleSlotWithKeyHash != null) {
            return singleSlotWithKeyHash.slot();
        }

        if (slotWithKeyHashList == null || slotWithKeyHashList.isEmpty()) {
            return SLOT_CAN_HANDLE_BY_ANY_WORKER;
        }

        var first = slotWithKeyHashList.getFirst();
        return first.slot();
    }

    /** Command name used when the request is a replication request. */
    @VisibleForTesting
    public static final String REPL_AS_CMD = "x-repl";

    /** The slot of the first write attribution; a single-slot write allocates nothing. */
    private short writeSlot;

    /** The binlog LSN of the first write attribution, {@code 0} when nothing was written to a binlog. */
    private long writeLsn;

    /** Every write attribution after the first one; {@code null} unless the request wrote more than once. */
    private @Nullable List<WriteAttribution> extraWrites;

    /**
     * Returns the slot of the first write attribution.
     *
     * @return the slot of the first write attribution
     */
    public short writeSlot() {
        return writeSlot;
    }

    /**
     * Returns the binlog LSN of the first write attribution.
     *
     * @return the binlog LSN of the first write attribution, {@code 0} when nothing was written to a binlog
     */
    public long writeLsn() {
        return writeLsn;
    }

    /**
     * Returns all write attributions after the first one.
     *
     * @return every write attribution after the first one, or {@code null} when there was at most one
     */
    public @Nullable List<WriteAttribution> extraWrites() {
        return extraWrites;
    }

    /**
     * Records one write attribution. The first non-zero attribution fills the primitive pair
     * ({@code writeSlot} / {@code writeLsn}) so a single-slot write allocates nothing; every later one
     * appends a {@link WriteAttribution} to {@code extraWrites} (the list is allocated on first append).
     * <p>
     * Slot workers call this while producing the reply; the reply's completion is the happens-before edge
     * through which the net worker reads the attributions back.
     *
     * @param slot the slot that was written
     * @param lsn  the binlog head LSN after the write; {@code 0} records nothing (bypassed, or binlog off)
     */
    public void recordWrite(short slot, long lsn) {
        if (lsn == 0L) {
            return;
        }
        if (writeLsn == 0L && extraWrites == null) {
            writeSlot = slot;
            writeLsn = lsn;
            return;
        }
        if (extraWrites == null) {
            extraWrites = new ArrayList<>(2);
        }
        extraWrites.add(new WriteAttribution(slot, lsn));
    }

    /** The slots whose {@code WAIT} table entry a {@code WAIT} found unsatisfiable; {@code null} unless it found any. */
    private @Nullable List<Short> waitUnsatisfiableSlots;

    /**
     * Records that the {@code WAIT} table entry of {@code slot} can never be satisfied (the slot was released, or
     * is as slave), so the net worker drops it when it produces this {@code WAIT}'s reply. Called by the slot
     * worker that runs {@code WAIT} while producing the reply, like {@link #recordWrite(short, long)}.
     *
     * @param slot the written slot that can never be caught up
     */
    public void recordWaitUnsatisfiableSlot(short slot) {
        if (waitUnsatisfiableSlots == null) {
            waitUnsatisfiableSlots = new ArrayList<>(2);
        }
        waitUnsatisfiableSlots.add(slot);
    }

    /**
     * Returns the slots that a {@code WAIT} command found unsatisfiable.
     *
     * @return every slot this {@code WAIT} found unsatisfiable, in the order met, or {@code null} when it found none
     */
    public @Nullable List<Short> waitUnsatisfiableSlots() {
        return waitUnsatisfiableSlots;
    }

    /**
     * Returns the lowercase command name for this request.
     *
     * @return the command string
     */
    public String cmd() {
        return cmd;
    }

    /**
     * Parses a Redis command name from ASCII bytes into its canonical lowercase string,
     * avoiding allocations for the hottest commands.
     *
     * @param cmdBytes raw command bytes
     * @return lowercase command name
     */
    public static String fastCmd(byte[] cmdBytes) {
        int len = cmdBytes.length;
        if (len == 3) {
            int b0 = cmdBytes[0] | 0x20;
            int b1 = cmdBytes[1] | 0x20;
            int b2 = cmdBytes[2] | 0x20;
            if (b0 == 'g' && b1 == 'e' && b2 == 't') {
                return "get";
            }
            if (b0 == 's' && b1 == 'e' && b2 == 't') {
                return "set";
            }
            if (b0 == 'd' && b1 == 'e' && b2 == 'l') {
                return "del";
            }
        } else if (len == 4) {
            int b0 = cmdBytes[0] | 0x20;
            int b1 = cmdBytes[1] | 0x20;
            int b2 = cmdBytes[2] | 0x20;
            int b3 = cmdBytes[3] | 0x20;
            if (b0 == 'p' && b1 == 'i' && b2 == 'n' && b3 == 'g') {
                return "ping";
            }
            if (b0 == 'm' && b1 == 'g' && b2 == 'e' && b3 == 't') {
                return "mget";
            }
            if (b0 == 'h' && b1 == 'g' && b2 == 'e' && b3 == 't') {
                return "hget";
            }
            if (b0 == 'h' && b1 == 's' && b2 == 'e' && b3 == 't') {
                return "hset";
            }
        }
        return new String(cmdBytes, StandardCharsets.US_ASCII).toLowerCase(Locale.ROOT);
    }

    @Override
    public String toString() {
        return "Request{" +
                "cmd=" + cmd() +
                ", data.length=" + (data != null ? data.length : 0) +
                ", isHttp=" + isHttp +
                ", isRepl=" + isRepl +
                '}';
    }
}
