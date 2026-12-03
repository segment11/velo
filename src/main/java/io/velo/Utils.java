package io.velo;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Random;

/**
 * Utility class providing common utility methods.
 */
public class Utils {
    private Utils() {
        // Private constructor to prevent instantiation
    }

    /**
     * Pads the right side of the string with the specified padding string until the total length of the string reaches the specified length.
     *
     * @param s   the original string
     * @param pad the string to use for padding
     * @param len the desired total length of the string
     * @return the right-padded string
     */
    public static String rightPad(String s, String pad, int len) {
        if (s.length() >= len) {
            return s;
        }
        StringBuilder sb = new StringBuilder(s);
        while (sb.length() < len) {
            sb.append(pad);
        }
        return sb.toString();
    }

    /**
     * Pads the left side of the string with the specified padding string until the total length of the string reaches the specified length.
     *
     * @param s   the original string
     * @param pad the string to use for padding
     * @param len the desired total length of the string
     * @return the left-padded string
     */
    public static String leftPad(String s, String pad, int len) {
        if (s.length() >= len) {
            return s;
        }
        var sb = new StringBuilder();
        while (sb.length() < len - s.length()) {
            sb.append(pad);
        }
        sb.append(s);
        return sb.toString();
    }

    /**
     * The working directory of the project. This is determined based on the current path of the application.
     */
    private static final String workDir;

    static {
        var currentPath = new File(".").getAbsolutePath().replaceAll("\\\\", "/");
        // if run in IDE
        var pos = currentPath.indexOf("/src/io/velo");
        if (pos != -1) {
            workDir = currentPath.substring(0, pos);
        } else {
            // if run in jar
            workDir = currentPath;
        }
    }

    /**
     * Returns the absolute path to a file or directory relative to the project's root directory.
     *
     * @param relativePath the relative path to the file or directory
     * @return the absolute path to the file or directory
     */
    public static String projectPath(String relativePath) {
        return workDir + relativePath;
    }

    /**
     * Character array containing digits (0-9) and lowercase letters (a-z).
     */
    private static final char[] CHAR_ARRAY = new char[10 + 26];

    static {
        // Initialize CHAR_ARRAY with digits
        for (int i = 0; i < 10; i++) {
            CHAR_ARRAY[i] = (char) ('0' + i);
        }
        // Initialize CHAR_ARRAY with lowercase letters
        for (int i = 0; i < 26; i++) {
            CHAR_ARRAY[i + 10] = (char) ('a' + i);
        }
    }

    /**
     * Generates a random string of specified length consisting of digits and lowercase letters.
     *
     * @param length the length of the random string to generate
     * @return a random string of the specified length
     * @throws IllegalArgumentException if the length is negative
     */
    public static String generateRandomChars(int length) {
        if (length < 0) {
            throw new IllegalArgumentException("Length must be non-negative");
        }
        Random random = new Random();
        StringBuilder sb = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            sb.append(CHAR_ARRAY[random.nextInt(CHAR_ARRAY.length)]);
        }
        return sb.toString();
    }

    /**
     * Makes sure an exception carries a readable message. The error reply of a command is built from
     * the exception message and some exceptions carry a null message, which would answer "ERR null"
     * to the client. An exception with a message is returned as it is, so its type is kept.
     *
     * @param context what the command was doing, e.g. "copy"
     * @param e       the exception
     * @return the exception, wrapped when it has no message
     */
    public static Exception wrapException(String context, Exception e) {
        if (e.getMessage() != null) {
            return e;
        }
        return new RuntimeException(context + " failed: " + e.getClass().getSimpleName(), e);
    }

    /**
     * Returns the nearest power of two for the given number.
     *
     * @param n the number
     * @return the nearest power of two
     */
    public static int nearestPowerOfTwo(int n) {
        int power = 0;
        while (n > 0) {
            power++;
            n >>= 1;
        }
        return 1 << power;
    }

    /**
     * Atomically writes {@code bytes} to {@code targetFile} by writing and fsyncing a sibling
     * {@code .tmp} file and moving it into place. Creates missing parent directories automatically.
     *
     * @param targetFile destination file
     * @param bytes      content to write
     * @throws IOException if writing, fsyncing, or renaming fails
     */
    public static void writeAtomically(File targetFile, byte[] bytes) throws IOException {
        var parentDir = targetFile.getParentFile();
        if (parentDir != null && !parentDir.exists()) {
            Files.createDirectories(parentDir.toPath());
        }
        var tmpFile = new File(parentDir, targetFile.getName() + ".tmp");
        var tmpPath = tmpFile.toPath();
        var targetPath = targetFile.toPath();
        try {
            try (var ch = FileChannel.open(tmpPath,
                    StandardOpenOption.WRITE, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)) {
                var buf = ByteBuffer.wrap(bytes);
                while (buf.hasRemaining()) {
                    ch.write(buf);
                }
                ch.force(true);
            }
            try {
                Files.move(tmpPath, targetPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmpPath, targetPath, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            try {
                Files.deleteIfExists(tmpPath);
            } catch (IOException ignored) {
                // preserve original IOException
            }
            throw e;
        }
    }
}