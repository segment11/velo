package io.velo.acl;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

import org.apache.commons.codec.digest.DigestUtils;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;

import io.velo.BaseCommand;
import io.velo.reply.BulkReply;
import io.velo.reply.MultiBulkReply;
import io.velo.reply.Reply;

import static io.velo.acl.U.CheckCmdAndKeyResult.FALSE_WHEN_CHECK_CMD;
import static io.velo.acl.U.CheckCmdAndKeyResult.FALSE_WHEN_CHECK_KEY;

/**
 * ACL user in the Velo system.
 */
public class U {
    /** The default user when no specific user is provided. */
    public static final String DEFAULT_USER = "default";

    /** Prefix for adding a plain password. */
    public static final String ADD_PASSWORD_PREFIX = ">";
    /** Prefix for removing a plain password. */
    public static final String REMOVE_PASSWORD_PREFIX = "<";
    /** Prefix for adding a hashed password. */
    public static final String ADD_HASH_PASSWORD_PREFIX = "#";
    /** Prefix for removing a hashed password. */
    public static final String REMOVE_HASH_PASSWORD_PREFIX = "!";

    /** Enum representing the encoding type of a password. */
    private enum PasswordEncodedType {
        plain, sha256Hex, noPass;
    }

    /**
     * User password record.
     *
     * @param passwordEncoded the encoded password value (plaintext, SHA-256 hex digest, or {@link #NO_PASS})
     * @param encodeType      the encoding type of {@code passwordEncoded}
     */
    public record Password(String passwordEncoded, PasswordEncodedType encodeType) {
        /** Sentinel string representing no password. */
        public static final String NO_PASS = "nopass";

        /** Sentinel Password instance representing no password. */
        public static final Password NO_PASSWORD = new Password(NO_PASS, PasswordEncodedType.noPass);

        /**
         * Checks whether this password is the {@code nopass} sentinel.
         *
         * @return {@code true} if this password is the {@code nopass} sentinel
         */
        @VisibleForTesting
        public boolean isNoPass() {
            return encodeType == PasswordEncodedType.noPass;
        }

        /**
         * @return the SHA-256 hex digest of this credential (never plaintext)
         */
        String sha256HexString() {
            return encodeType == PasswordEncodedType.sha256Hex ? passwordEncoded : DigestUtils.sha256Hex(passwordEncoded);
        }

        /**
         * @param passwordRaw the raw password to check
         * @return true if the password matches
         */
        boolean check(String passwordRaw) {
            if (isNoPass()) {
                return true;
            }

            String expected;
            String actual;
            if (encodeType == PasswordEncodedType.sha256Hex) {
                expected = this.passwordEncoded;
                actual = DigestUtils.sha256Hex(passwordRaw);
            } else {
                expected = this.passwordEncoded;
                actual = passwordRaw;
            }

            return MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                actual.getBytes(StandardCharsets.UTF_8)
            );
        }

        /**
         * Creates a password with plain encoding.
         *
         * @param passwordRaw the raw password
         * @return password with plain encoding
         */
        public static Password plain(String passwordRaw) {
            return new Password(passwordRaw, PasswordEncodedType.plain);
        }

        /**
         * Creates a password encoded as a SHA-256 hex digest.
         *
         * @param passwordRaw the raw password
         * @return password with SHA-256 hex encoding
         */
        public static Password sha256Hex(String passwordRaw) {
            return new Password(DigestUtils.sha256Hex(passwordRaw), PasswordEncodedType.sha256Hex);
        }

        /**
         * Creates a password from a pre-encoded SHA-256 hex digest.
         *
         * @param passwordSha256Hex the pre-encoded SHA-256 hash
         * @return password with SHA-256 encoding
         */
        public static Password sha256HexEncoded(String passwordSha256Hex) {
            return new Password(passwordSha256Hex, PasswordEncodedType.sha256Hex);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (obj == null || getClass() != obj.getClass()) {
                return false;
            }
            var password = (Password) obj;
            return passwordEncoded.equals(password.passwordEncoded) && encodeType == password.encodeType;
        }

        /**
         * Checks whether this password is semantically equal to another, comparing across plain and SHA-256 forms.
         *
         * @param other the other password
         * @return {@code true} if passwords are semantically equal
         */
        public boolean semanticallyEquals(Password other) {
            if (this == other) {
                return true;
            }
            if (other == null || getClass() != other.getClass()) {
                return false;
            }
            if (this.encodeType == PasswordEncodedType.noPass || other.encodeType == PasswordEncodedType.noPass) {
                return this.encodeType == other.encodeType;
            }
            if (this.encodeType == other.encodeType) {
                return this.passwordEncoded.equals(other.passwordEncoded);
            }
            if (this.encodeType == PasswordEncodedType.plain && other.encodeType == PasswordEncodedType.sha256Hex) {
                return DigestUtils.sha256Hex(this.passwordEncoded).equals(other.passwordEncoded);
            }
            if (this.encodeType == PasswordEncodedType.sha256Hex && other.encodeType == PasswordEncodedType.plain) {
                return this.passwordEncoded.equals(DigestUtils.sha256Hex(other.passwordEncoded));
            }
            return false;
        }
    }

    /** The username. */
    final String user;

    /**
     * Creates a new ACL user with the given username.
     *
     * @param user the username
     */
    public U(String user) {
        this.user = user;
    }

    /**
     * Returns the username.
     *
     * @return the username
     */
    public String getUser() {
        return user;
    }

    /** Whether the user is enabled. */
    private boolean isOn = false;

    /**
     * Checks whether the user is enabled.
     *
     * @return {@code true} if the user is enabled
     */
    public boolean isOn() {
        return isOn;
    }

    /**
     * Enables or disables the user.
     *
     * @param on {@code true} to enable the user, {@code false} to disable
     */
    public void setOn(boolean on) {
        checkNotFrozen();
        isOn = on;
    }

    /** List of passwords for the user. */
    private final ArrayList<Password> passwords = new ArrayList<>();

    /**
     * Freezes this user's mutable lists into unmodifiable views.
     * Called before publishing to the global ACL snapshot to prevent
     * accidental mutation of published objects outside the CAS loop.
     * Once frozen, any mutator call will throw UnsupportedOperationException.
     */
    public void freeze() {
        this.frozen = true;
    }

    private boolean frozen = false;

    private void checkNotFrozen() {
        if (frozen) {
            throw new IllegalStateException("Cannot mutate a frozen (published) U object: " + user);
        }
    }

    /**
     * Adds a password to this user.
     *
     * @param password the password to add
     */
    public void addPassword(Password password) {
        checkNotFrozen();
        if (password.isNoPass()) {
            passwords.clear();
        } else {
            passwords.removeIf(Password::isNoPass);
        }

        if (passwords.stream().anyMatch(p -> p.semanticallyEquals(password))) {
            return;
        }
        passwords.add(password);
    }

    /**
     * Removes a semantically matching password from this user.
     *
     * @param password the password to remove
     */
    public void removePassword(Password password) {
        checkNotFrozen();
        passwords.stream().filter(p -> p.semanticallyEquals(password)).findFirst().ifPresent(passwords::remove);
    }

    /** Resets (clears) all passwords for the user. */
    public void resetPassword() {
        checkNotFrozen();
        passwords.clear();
    }

    /**
     * Checks whether the given raw password matches any password configured for this user.
     *
     * @param passwordRaw the raw password to check
     * @return {@code true} if the password matches
     */
    public boolean checkPassword(String passwordRaw) {
        if (passwords.isEmpty()) {
            return false;
        }
        return passwords.stream().anyMatch(password -> password.check(passwordRaw));
    }

    /**
     * Replaces all passwords for this user with the given password.
     *
     * @param password the password to set
     */
    @TestOnly
    public void setPassword(Password password) {
        checkNotFrozen();
        passwords.clear();
        passwords.add(password);
    }

    /**
     * Returns the first password configured for this user.
     *
     * @return the first password, or {@code null} if none
     */
    @TestOnly
    public Password getFirstPassword() {
        return passwords.isEmpty() ? null : passwords.getFirst();
    }

    /**
     * Returns an unmodifiable view of this user's passwords.
     *
     * @return unmodifiable view of passwords for this user
     */
    @TestOnly
    public List<Password> getPasswords() {
        return Collections.unmodifiableList(passwords);
    }

    /** Default initialized user with 'default' username. */
    public static final U INIT_DEFAULT_U = new U(DEFAULT_USER);

    static {
        INIT_DEFAULT_U.setOn(true);
        INIT_DEFAULT_U.addPassword(Password.NO_PASSWORD);
        INIT_DEFAULT_U.addRCmd(true, RCmd.fromLiteral("+*"), RCmd.fromLiteral("+@all"));
        INIT_DEFAULT_U.addRKey(true, RKey.fromLiteral("~*"));
        INIT_DEFAULT_U.addRPubSub(true, RPubSub.fromLiteral("&*"));
        // the built in default is only a template, freeze it so nothing can mutate it
        INIT_DEFAULT_U.freeze();
    }

    /**
     * Formats this user definition in ACL literal format.
     *
     * @return string representation in literal format
     */
    public String literal() {
        var sb = new StringBuilder();
        sb.append("user ").append(user).append(" ");
        sb.append(isOn ? "on" : "off").append(" ");

        for (var pwd : passwords) {
            if (pwd.isNoPass()) {
                sb.append(Password.NO_PASS).append(" ");
            } else {
                sb.append(ADD_HASH_PASSWORD_PREFIX).append(pwd.sha256HexString()).append(" ");
            }
        }

        for (var rCmd : rCmdList) {
            sb.append(rCmd.literal()).append(" ");
        }
        for (var rCmd : rCmdDisallowList) {
            sb.append(rCmd.literal()).append(" ");
        }
        for (var rKey : rKeyList) {
            sb.append(rKey.literal()).append(" ");
        }
        for (var rPubSub : rPubSubList) {
            sb.append(rPubSub.literal()).append(" ");
        }

        // remove last space
        if (!sb.isEmpty()) {
            sb.deleteCharAt(sb.length() - 1);
        }
        return sb.toString();
    }

    /**
     * Converts this user's properties into Redis protocol replies.
     *
     * @return array of Redis replies representing the user's properties
     */
    public Reply[] toReplies() {
        var replies = new Reply[10];
        replies[0] = new BulkReply("flags");

        List<String> flags = new ArrayList<>();
        flags.add(isOn ? "on" : "off");
        if (rCmdList.stream().anyMatch(rCmd -> rCmd.type == RCmd.Type.all ||
                (rCmd.type == RCmd.Type.category && rCmd.category == Category.all)) && rCmdDisallowList.isEmpty()) {
            flags.add("allcommands");
        }
        if (rKeyList.stream().anyMatch(rKey -> rKey.type == RKey.Type.all)) {
            flags.add("allkeys");
        }
        if (rPubSubList.stream().anyMatch(rPubSub -> rPubSub.pattern.equals(RPubSub.ALL))) {
            flags.add("allchannels");
        }
        if (passwords.stream().anyMatch(Password::isNoPass)) {
            flags.add("nopass");
        }
        var flagsReplies = new Reply[flags.size()];
        for (int i = 0; i < flags.size(); i++) {
            flagsReplies[i] = new BulkReply(flags.get(i));
        }
        replies[1] = new MultiBulkReply(flagsReplies);

        replies[2] = new BulkReply("passwords");
        var isOnlyNoPass = passwords.size() == 1 && passwords.getFirst().isNoPass();
        if (isOnlyNoPass || passwords.isEmpty()) {
            replies[3] = MultiBulkReply.EMPTY;
        } else {
            var passwordsReplies = new Reply[passwords.size()];
            for (int i = 0; i < passwords.size(); i++) {
                passwordsReplies[i] = new BulkReply(passwords.get(i).sha256HexString());
            }
            replies[3] = new MultiBulkReply(passwordsReplies);
        }

        replies[4] = new BulkReply("commands");
        var commandsReplies = new Reply[rCmdList.size() + rCmdDisallowList.size()];
        for (int i = 0; i < rCmdList.size(); i++) {
            commandsReplies[i] = new BulkReply(rCmdList.get(i).literal());
        }
        for (int i = 0; i < rCmdDisallowList.size(); i++) {
            commandsReplies[i + rCmdList.size()] = new BulkReply(rCmdDisallowList.get(i).literal());
        }
        replies[5] = new MultiBulkReply(commandsReplies);

        replies[6] = new BulkReply("keys");
        var keysReplies = new Reply[rKeyList.size()];
        for (int i = 0; i < rKeyList.size(); i++) {
            keysReplies[i] = new BulkReply(rKeyList.get(i).literal());
        }
        replies[7] = new MultiBulkReply(keysReplies);

        replies[8] = new BulkReply("channels");
        var channelsReplies = new Reply[rPubSubList.size()];
        for (int i = 0; i < rPubSubList.size(); i++) {
            channelsReplies[i] = new BulkReply(rPubSubList.get(i).literal());
        }
        replies[9] = new MultiBulkReply(channelsReplies);

        return replies;
    }

    /**
     * Parses a user definition from its ACL literal string.
     *
     * @param str the literal string representation of the user
     * @return the user instance, or {@code null} if the string is invalid
     */
    public static U fromLiteral(String str) {
        if (!str.startsWith("user")) {
            return null;
        }

        var parts = str.split(" ");
        // 'user <name> <on|off>' is a valid, complete user definition with no rules,
        // redis accepts it and ACL SAVE can emit it, so 3 tokens is enough
        if (parts.length < 3) {
            return null;
        }

        var user = parts[1];
        var isOn = "on".equals(parts[2]);

        var u = new U(user);
        u.setOn(isOn);

        for (int i = 3; i < parts.length; i++) {
            var part = parts[i];
            if (part.startsWith(ADD_PASSWORD_PREFIX)) {
                u.addPassword(Password.plain(part.substring(1)));
            } else if (part.startsWith(ADD_HASH_PASSWORD_PREFIX)) {
                var hash = part.substring(1);
                if (hash.length() != 64) {
                    throw new IllegalArgumentException("Invalid sha256 hex password length: " + hash.length());
                }
                u.addPassword(Password.sha256HexEncoded(hash));
            } else if (Password.NO_PASS.equals(part)) {
                u.addPassword(Password.NO_PASSWORD);
            } else if (part.startsWith("+")) {
                u.addRCmd(false, RCmd.fromLiteral(part));
            } else if (part.startsWith("-")) {
                u.addRCmdDisallow(false, RCmd.fromLiteral(part));
            } else if (part.startsWith("~") || part.startsWith("%")) {
                u.addRKey(false, RKey.fromLiteral(part));
            } else if (part.startsWith("&")) {
                u.addRPubSub(false, RPubSub.fromLiteral(part));
            } else if ("resetkeys".equals(part)) {
                u.resetKey();
            } else if ("resetchannels".equals(part)) {
                u.resetPubSub();
            } else if ("resetpass".equals(part)) {
                u.resetPassword();
            } else if ("reset".equals(part)) {
                u.setOn(false);
                u.resetPassword();
                u.resetCmd();
                u.resetKey();
                u.resetPubSub();
            } else if (i == 3) {
                u.addPassword(Password.plain(part));
            } else {
                throw new IllegalArgumentException("Invalid literal: " + part);
            }
        }

        return u;
    }

    /** List of allowed commands for the user. */
    @VisibleForTesting
    final List<RCmd> rCmdList = new ArrayList<>();
    /** List of disallowed commands for the user. */
    @VisibleForTesting
    final List<RCmd> rCmdDisallowList = new ArrayList<>();

    /** List of allowed keys for the user. */
    @VisibleForTesting
    final List<RKey> rKeyList = new ArrayList<>();

    /** List of allowed channels for the user. */
    @VisibleForTesting
    final List<RPubSub> rPubSubList = new ArrayList<>();

    /** Resets the command rules for the user. */
    public void resetCmd() {
        checkNotFrozen();
        rCmdList.clear();
        rCmdDisallowList.clear();
    }

    /** Resets the key rules for the user. */
    public void resetKey() {
        checkNotFrozen();
        rKeyList.clear();
    }

    /** Resets the channel rules for the user. */
    public void resetPubSub() {
        checkNotFrozen();
        rPubSubList.clear();
    }

    /**
     * Copies all mutable ACL state from the given source user.
     *
     * @param source the source user to copy state from
     */
    public void copyStateFrom(U source) {
        checkNotFrozen();
        this.isOn = source.isOn;
        this.passwords.clear();
        this.passwords.addAll(source.passwords);
        this.rCmdList.clear();
        this.rCmdList.addAll(source.rCmdList);
        this.rCmdDisallowList.clear();
        this.rCmdDisallowList.addAll(source.rCmdDisallowList);
        this.rKeyList.clear();
        this.rKeyList.addAll(source.rKeyList);
        this.rPubSubList.clear();
        this.rPubSubList.addAll(source.rPubSubList);
    }

    /**
     * Creates a deep copy of this user for safe snapshot publication.
     * The returned copy has its own rule lists so mutations to the original
     * do not affect the copy.
     *
     * @return a deep copy of this user
     */
    public U deepCopy() {
        var copy = new U(this.user);
        copy.isOn = this.isOn;
        copy.passwords.addAll(this.passwords);
        copy.rCmdList.addAll(this.rCmdList);
        copy.rCmdDisallowList.addAll(this.rCmdDisallowList);
        copy.rKeyList.addAll(this.rKeyList);
        copy.rPubSubList.addAll(this.rPubSubList);
        return copy;
    }

    /**
     * Adds allowed command rules to this user.
     *
     * @param clear if {@code true}, clears existing command rules before adding
     * @param rCmd  the command rules to add
     */
    public void addRCmd(boolean clear, RCmd... rCmd) {
        checkNotFrozen();
        if (clear) {
            rCmdList.clear();
        }
        rCmdList.addAll(Arrays.asList(rCmd));
    }

    /**
     * Adds disallowed command rules to this user.
     *
     * @param clear if {@code true}, clears existing disallowed command rules before adding
     * @param rCmd  the disallowed command rules to add
     */
    public void addRCmdDisallow(boolean clear, RCmd... rCmd) {
        checkNotFrozen();
        if (clear) {
            rCmdDisallowList.clear();
        }
        rCmdDisallowList.addAll(Arrays.asList(rCmd));
    }

    /**
     * Adds key access rules to this user.
     *
     * @param clear if {@code true}, clears existing key rules before adding
     * @param rKey  the key rules to add
     */
    public void addRKey(boolean clear, RKey... rKey) {
        checkNotFrozen();
        if (clear) {
            rKeyList.clear();
        }
        rKeyList.addAll(Arrays.asList(rKey));
    }

    /**
     * Adds Pub/Sub channel rules to this user.
     *
     * @param clear   if {@code true}, clears existing channel rules before adding
     * @param rPubSub the channel rules to add
     */
    public void addRPubSub(boolean clear, RPubSub... rPubSub) {
        checkNotFrozen();
        if (clear) {
            rPubSubList.clear();
        }
        rPubSubList.addAll(Arrays.asList(rPubSub));
    }

    /**
     * Merges command, key, and channel rules from another user into this user.
     *
     * @param another the user whose rules are to be merged
     * @param isReset if {@code true}, resets this user's rules before merging
     */
    public void mergeRulesFromAnother(U another, boolean isReset) {
        checkNotFrozen();
        if (isReset) {
            rCmdList.clear();
            rCmdDisallowList.clear();
            rKeyList.clear();
            rPubSubList.clear();
        }

        rCmdList.addAll(another.rCmdList);
        rCmdDisallowList.addAll(another.rCmdDisallowList);
        rKeyList.addAll(another.rKeyList);
        rPubSubList.addAll(another.rPubSubList);
    }

    /**
     * Access check result when checking command and key access.
     *
     * @param isOk      whether the result is OK
     * @param isKeyFail whether the result is due to a key failure
     */
    public record CheckCmdAndKeyResult(boolean isOk, boolean isKeyFail) {
        /**
         * Returns whether access check succeeded.
         *
         * @return {@code true} if the check succeeded
         */
        public boolean asBoolean() {
            return isOk;
        }

        /** Result indicating failure during command permission check. */
        public static final CheckCmdAndKeyResult FALSE_WHEN_CHECK_CMD = new CheckCmdAndKeyResult(false, false);
        /** Result indicating failure during key permission check. */
        public static final CheckCmdAndKeyResult FALSE_WHEN_CHECK_KEY = new CheckCmdAndKeyResult(false, true);
        /** Result indicating the command and keys are permitted. */
        public static final CheckCmdAndKeyResult TRUE = new CheckCmdAndKeyResult(true, false);
    }

    private static String resolveFirstArg(byte[][] data) {
        return (data != null && data.length > 1 && data[1] != null)
                ? new String(data[1], StandardCharsets.UTF_8).toLowerCase(Locale.ROOT)
                : null;
    }

    /**
     * Checks whether this user is allowed to execute the given command on the given keys.
     *
     * @param cmd                 the command
     * @param data                the command arguments
     * @param slotWithKeyHashList the keys
     * @return the access check result
     */
    public CheckCmdAndKeyResult checkCmdAndKey(String cmd, byte[][] data, BaseCommand.SlotWithKeyHash singleSlotWithKeyHash) {
        var cmdResult = checkCmdOnly(cmd, data);
        if (cmdResult != null) {
            return cmdResult;
        }
        if (singleSlotWithKeyHash == null
                || singleSlotWithKeyHash == BaseCommand.SlotWithKeyHash.TO_FIX_FIRST_SLOT
                || singleSlotWithKeyHash.rawKey() == null) {
            return CheckCmdAndKeyResult.TRUE;
        }
        if (rKeyList.isEmpty()) {
            return FALSE_WHEN_CHECK_KEY;
        }
        boolean isWrite = Category.isWriteCmd(cmd);
        boolean isReadWrite = Category.isReadWriteCmd(cmd, data);
        boolean cmdRead = !isWrite;
        boolean cmdWrite = isWrite;
        for (int j = 0, m = rKeyList.size(); j < m; j++) {
            if (rKeyList.get(j).match(singleSlotWithKeyHash.rawKey(), cmdRead, cmdWrite, isReadWrite)) {
                return CheckCmdAndKeyResult.TRUE;
            }
        }
        return FALSE_WHEN_CHECK_KEY;
    }

    private CheckCmdAndKeyResult checkCmdOnly(String cmd, byte[][] data) {
        if (rCmdList.isEmpty()) {
            return FALSE_WHEN_CHECK_CMD;
        }

        String firstArg = null;
        boolean firstArgResolved = false;

        boolean allowMatched = false;
        for (int i = 0, n = rCmdList.size(); i < n; i++) {
            var rCmd = rCmdList.get(i);
            if (rCmd.type == RCmd.Type.cmd_with_first_arg && !firstArgResolved) {
                firstArg = resolveFirstArg(data);
                firstArgResolved = true;
            }
            if (rCmd.match(cmd, firstArg)) {
                allowMatched = true;
                break;
            }
        }
        if (!allowMatched) {
            return FALSE_WHEN_CHECK_CMD;
        }

        for (int i = 0, n = rCmdDisallowList.size(); i < n; i++) {
            var rCmd = rCmdDisallowList.get(i);
            if (rCmd.type == RCmd.Type.cmd_with_first_arg && !firstArgResolved) {
                firstArg = resolveFirstArg(data);
                firstArgResolved = true;
            }
            if (rCmd.match(cmd, firstArg)) {
                return FALSE_WHEN_CHECK_CMD;
            }
        }
        return null;
    }

    public CheckCmdAndKeyResult checkCmdAndKey(String cmd, byte[][] data, ArrayList<BaseCommand.SlotWithKeyHash> slotWithKeyHashList) {
        var cmdResult = checkCmdOnly(cmd, data);
        if (cmdResult != null) {
            return cmdResult;
        }

        if (slotWithKeyHashList != null && !slotWithKeyHashList.isEmpty()) {
            if (rKeyList.isEmpty()) {
                // skip check, just use to fix event loop
                for (int i = 0, n = slotWithKeyHashList.size(); i < n; i++) {
                    var slotWithKeyHash = slotWithKeyHashList.get(i);
                    if (slotWithKeyHash != BaseCommand.SlotWithKeyHash.TO_FIX_FIRST_SLOT
                            && slotWithKeyHash.rawKey() != null) {
                        return FALSE_WHEN_CHECK_KEY;
                    }
                }
                return CheckCmdAndKeyResult.TRUE;
            }

            // Hoist command read/write classification once outside the per-key loop
            boolean isWrite = Category.isWriteCmd(cmd);
            boolean isReadWrite = Category.isReadWriteCmd(cmd, data);
            boolean cmdRead = !isWrite;
            boolean cmdWrite = isWrite;

            for (int i = 0, n = slotWithKeyHashList.size(); i < n; i++) {
                var slotWithKeyHash = slotWithKeyHashList.get(i);
                if (slotWithKeyHash == BaseCommand.SlotWithKeyHash.TO_FIX_FIRST_SLOT
                        || slotWithKeyHash.rawKey() == null) {
                    continue;
                }

                boolean matched = false;
                for (int j = 0, m = rKeyList.size(); j < m; j++) {
                    if (rKeyList.get(j).match(slotWithKeyHash.rawKey(), cmdRead, cmdWrite, isReadWrite)) {
                        matched = true;
                        break;
                    }
                }
                if (!matched) {
                    return FALSE_WHEN_CHECK_KEY;
                }
            }
        }

        return CheckCmdAndKeyResult.TRUE;
    }

    /**
     * Checks whether this user has access to all of the given Pub/Sub channels.
     *
     * @param channels the channels
     * @return {@code true} if the user has access to all the channels
     */
    public boolean checkChannels(String... channels) {
        if (rPubSubList.isEmpty()) {
            return false;
        }

        for (var channel : channels) {
            boolean matched = false;
            for (var rPubSub : rPubSubList) {
                if (rPubSub.match(channel)) {
                    matched = true;
                    break;
                }
            }
            if (!matched) {
                return false;
            }
        }
        return true;
    }
}
