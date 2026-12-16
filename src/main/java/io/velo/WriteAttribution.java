package io.velo;

/**
 * One write the slot workers performed on behalf of a client request: the slot that was written and the
 * binlog head LSN after the write. Slot workers return these instead of writing the client's socket; the
 * net worker applies them to its own {@code WAIT} table in pipeline order.
 *
 * @param slot the slot that was written
 * @param lsn  the binlog head LSN after the write
 */
public record WriteAttribution(short slot, long lsn) {
}
