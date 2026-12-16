package io.velo;

/**
 * The outcome of a {@code ShardStorage.remove}: whether the key existed, and the binlog head LSN after
 * the removal. The {@code removed} bit keeps {@code DEL}'s reply correct on a slot whose binlog is off,
 * where the LSN is {@code 0L} although the key was removed.
 *
 * @param removed whether the key was found and removed
 * @param lsn     the binlog head LSN after the removal, {@code 0L} when nothing was written to a binlog
 */
public record RemoveResult(boolean removed, long lsn) {
}
