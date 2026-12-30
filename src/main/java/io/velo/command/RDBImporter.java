package io.velo.command;

import java.nio.ByteBuffer;

/**
 * Interface for RDB restore operations.
 */
public interface RDBImporter {
    /**
     * Restores data from RDB format.
     *
     * @param buf      the buffer containing RDB data
     * @param callback the callback for each imported value
     */
    void restore(ByteBuffer buf, RDBCallback callback);
}
