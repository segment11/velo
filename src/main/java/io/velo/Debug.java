package io.velo;

/**
 * Provides debug switches and flags for controlling various debug behaviors.
 */
public class Debug {
    /**
     * Singleton instance of the Debug class.
     */
    private static final Debug instance = new Debug();

    /**
     * Private constructor to prevent instantiation from outside the class.
     */
    private Debug() {
    }

    /**
     * Returns the singleton instance of the Debug class.
     *
     * @return the Debug singleton instance
     */
    public static Debug getInstance() {
        return instance;
    }

    /**
     * Flag to enable or disable command logging.
     * When {@code true}, commands are logged for debugging purposes.
     */
    public volatile boolean logCmd = false;

    /**
     * Flag to enable or disable dictionary training logging.
     * When {@code true}, dictionary training operations are logged.
     */
    public volatile boolean logTrainDict = false;

    /**
     * Flag to enable or disable restoration logging.
     * When {@code true}, restoration operations are logged.
     */
    public volatile boolean logRestore = false;
}
