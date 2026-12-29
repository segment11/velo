package io.velo.acl;

import org.jetbrains.annotations.VisibleForTesting;

import java.util.Locale;

/**
 * Access control rule for commands.
 */
public class RCmd {
    /** Creates a new command ACL rule. */
    public RCmd() {}

    /** Literal wildcard matching all commands. */
    public static final String ALL = "*";
    /** Prefix literal indicating a command is allowed. */
    public static final String ALLOW_LITERAL_PREFIX = "+";
    /** Prefix literal indicating a command is disallowed. */
    public static final String DISALLOW_LITERAL_PREFIX = "-";

    /** Types of rules that RCmd can represent. */
    public enum Type {
        /** Matches a single command by name. */
        cmd,
        /** Matches a command and its first argument (subcommand). */
        cmd_with_first_arg,
        /** Matches all commands in a category. */
        category,
        /** Matches all commands. */
        all
    }

    @VisibleForTesting
    boolean allow;

    @VisibleForTesting
    Type type;

    @VisibleForTesting
    String cmd;

    @VisibleForTesting
    String firstArg;

    @VisibleForTesting
    Category category;

    /**
     * @param cmd      the command to check
     * @param firstArg the first argument of the command
     * @return true if the command and argument match the rule
     */
    boolean match(String cmd, String firstArg) {
        if (type == Type.all) {
            return true;
        } else if (type == Type.cmd) {
            return this.cmd.equals(cmd);
        } else if (type == Type.cmd_with_first_arg) {
            if (firstArg == null) {
                return false;
            }
            return this.cmd.equals(cmd) && this.firstArg.equals(firstArg);
        } else {
            // type == Type.CATEGORY
            if (category == Category.all) {
                return true;
            }

            var categoryList = Category.getCategoryListByCmd(cmd);
            if (categoryList == null) {
                return false;
            }

            for (var cmdCategory : categoryList) {
                if (this.category == cmdCategory) {
                    return true;
                }
            }
            return false;
        }
    }

    /** @return the literal string representation of the rule */
    String literal() {
        if (type == Type.all) {
            return allow ? ALLOW_LITERAL_PREFIX + ALL : DISALLOW_LITERAL_PREFIX + ALL;
        } else if (type == Type.cmd) {
            return allow ? ALLOW_LITERAL_PREFIX + cmd : DISALLOW_LITERAL_PREFIX + cmd;
        } else if (type == Type.cmd_with_first_arg) {
            return allow ? ALLOW_LITERAL_PREFIX + cmd + "|" + firstArg : DISALLOW_LITERAL_PREFIX + cmd + "|" + firstArg;
        } else {
            return allow ? ALLOW_LITERAL_PREFIX + "@" + category.name() : DISALLOW_LITERAL_PREFIX + "@" + category.name();
        }
    }

    /**
     * Checks whether the given literal string represents an allow rule.
     *
     * @param str the literal string to check
     * @return {@code true} if the string represents an allow rule
     */
    public static boolean isAllowLiteral(String str) {
        return str.startsWith(ALLOW_LITERAL_PREFIX) || "allcommands".equals(str);
    }

    /**
     * Checks whether the given string is a valid {@link RCmd} literal.
     *
     * @param str the literal string to check
     * @return {@code true} if the string is a valid RCmd literal
     */
    public static boolean isRCmdLiteral(String str) {
        return str.startsWith(ALLOW_LITERAL_PREFIX)
                || str.startsWith(DISALLOW_LITERAL_PREFIX)
                || "allcommands".equals(str)
                || "nocommands".equals(str);
    }

    /**
     * Parses an {@link RCmd} instance from its literal string representation.
     *
     * @param str the literal string to convert
     * @return the RCmd object representing the literal string
     */
    public static RCmd fromLiteral(String str) {
        if ("allcommands".equals(str)) {
            var rCmd = new RCmd();
            rCmd.allow = true;
            rCmd.type = Type.category;
            rCmd.category = Category.all;
            return rCmd;
        }

        if ("nocommands".equals(str)) {
            var rCmd = new RCmd();
            rCmd.allow = false;
            rCmd.type = Type.category;
            rCmd.category = Category.all;
            return rCmd;
        }

        var allow = str.startsWith(ALLOW_LITERAL_PREFIX);
        var disallow = str.startsWith(DISALLOW_LITERAL_PREFIX);
        if (!allow && !disallow) {
            throw new IllegalArgumentException("Invalid literal: " + str);
        }

        Type type;
        String cmd = ALL;
        String firstArg = null;
        Category category = null;
        if (str.contains("|")) {
            var parts = str.split("\\|", -1);
            if (parts.length != 2 || parts[0].length() <= 1 || parts[1].isEmpty()) {
                throw new IllegalArgumentException("Invalid literal: " + str);
            }
            type = Type.cmd_with_first_arg;
            // command and subcommand names are case insensitive in redis
            cmd = parts[0].substring(1).toLowerCase(Locale.ROOT);
            firstArg = parts[1].toLowerCase(Locale.ROOT);
        } else if (str.contains("@")) {
            var parts = str.split("@", -1);
            if (parts.length != 2 || parts[0].length() != 1 || parts[1].isEmpty()) {
                throw new IllegalArgumentException("Invalid literal: " + str);
            }
            type = Type.category;
            category = parts[1].equals("*") ? Category.all : Category.valueOf(parts[1].toLowerCase(Locale.ROOT));
        } else {
            var cmdPart = str.substring(1);
            if (cmdPart.isEmpty()) {
                throw new IllegalArgumentException("Invalid literal: " + str);
            }
            if ("*".equals(cmdPart)) {
                type = Type.all;
                cmd = cmdPart;
            } else if (cmdPart.contains("*")) {
                throw new IllegalArgumentException("Wildcard command names are not supported: " + str);
            } else {
                type = Type.cmd;
                cmd = cmdPart.toLowerCase(Locale.ROOT);
            }
        }

        var rCmd = new RCmd();
        rCmd.allow = allow;
        rCmd.type = type;
        rCmd.cmd = cmd;
        rCmd.firstArg = firstArg;
        rCmd.category = category;
        return rCmd;
    }
}