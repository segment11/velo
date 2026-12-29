package io.velo.acl;

import io.velo.persist.KeyLoader;

/**
 * Pattern for Redis Pub/Sub subscriptions.
 */
public class RPubSub {
    /** Creates a new Pub/Sub ACL rule. */
    public RPubSub() {}

    /** A special pattern that matches all channels. */
    public static final String ALL = "*";

    /** A prefix used to denote a literal pattern. */
    public static final String LITERAL_PREFIX = "&";

    /** The pattern used for matching channels. */
    String pattern;

    /**
     * @param channel the channel to check
     * @return true if the channel matches the pattern
     */
    boolean match(String channel) {
        if (pattern.equals(ALL)) {
            return true;
        }
        return KeyLoader.isKeyMatch(channel, pattern);
    }

    /** @return the literal representation of the pattern */
    String literal() {
        return LITERAL_PREFIX + pattern;
    }

    /**
     * Checks whether the given string is a valid {@link RPubSub} literal.
     *
     * @param str the string to check
     * @return {@code true} if the string is a valid RPubSub literal
     */
    public static boolean isRPubSubLiteral(String str) {
        return str.startsWith(LITERAL_PREFIX)
                || "allchannels".equals(str);
    }

    /**
     * Parses an {@link RPubSub} instance from its literal string representation.
     *
     * @param str the literal string to convert
     * @return the RPubSub instance representing the literal pattern
     */
    public static RPubSub fromLiteral(String str) {
        if ("allchannels".equals(str)) {
            var rPubSub = new RPubSub();
            rPubSub.pattern = ALL;
            return rPubSub;
        }

        if (!str.startsWith(LITERAL_PREFIX) || str.length() <= 1) {
            throw new IllegalArgumentException("Invalid literal: " + str);
        }

        var pattern = str.substring(1);
        var rPubSub = new RPubSub();
        rPubSub.pattern = pattern;
        return rPubSub;
    }
}