package io.velo.dyn;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import groovy.lang.GroovyClassLoader;
import org.apache.commons.io.FileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.Utils;

/**
 * Dynamically loads and refreshes Groovy scripts.
 * Monitors directories for changes and reloads modified Groovy files.
 */
public class RefreshLoader {

    private record ScriptTextEntry(long lastModified, String text) {
    }

    /**
     * Creates a new refresh loader using the given Groovy class loader.
     *
     * @param gcl the GroovyClassLoader to use for loading scripts
     * @return a new RefreshLoader instance
     */
    public static RefreshLoader create(GroovyClassLoader gcl) {
        return new RefreshLoader(gcl);
    }

    /**
     * Atomic cache pairing each script's last-modified timestamp with its loaded text so concurrent
     * readers can never observe a published timestamp without its corresponding text.
     */
    private static final Map<String, ScriptTextEntry> scriptTextCache = new ConcurrentHashMap<>();

    /**
     * Loads and caches the text content of a Groovy script file.
     *
     * @param relativeFilePath the relative file path of the Groovy script
     * @return the content of the Groovy script file
     */
    public static String getScriptText(String relativeFilePath) {
        var file = new File(Utils.projectPath(relativeFilePath));
        long currentLastModified = file.lastModified();
        var cached = scriptTextCache.get(relativeFilePath);

        if (cached != null && cached.lastModified() == currentLastModified) {
            return cached.text();
        }

        String scriptText;
        try {
            scriptText = FileUtils.readFileToString(file, CachedGroovyClassLoader.GROOVY_FILE_ENCODING);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        scriptTextCache.put(relativeFilePath, new ScriptTextEntry(currentLastModified, scriptText));

        return scriptText;
    }

    /**
     * A list of directories to monitor for script changes.
     */
    private final List<String> dirList = new CopyOnWriteArrayList<>();

    private final GroovyClassLoader gcl;

    private RefreshLoader(GroovyClassLoader gcl) {
        this.gcl = gcl;
    }

    /**
     * Adds a directory to monitor for Groovy script updates.
     *
     * @param dir the directory path to add
     * @return this RefreshLoader instance for method chaining
     */
    public RefreshLoader addDir(String dir) {
        dirList.add(dir);
        return this;
    }

    /**
     * Recursively refreshes all Groovy files in the added directories that have been modified since the last refresh.
     */
    public void refresh() {
        for (var dir : dirList) {
            var d = new File(dir);
            if (!d.exists() || !d.isDirectory()) {
                continue;
            }

            // Recursively refresh all Groovy files in the directory
            FileUtils.listFiles(d, new String[]{CachedGroovyClassLoader.GROOVY_FILE_EXT.substring(1)}, true)
                    .forEach(this::refreshFile);
        }
    }

    /**
     * The logger used for logging refresh and error information.
     */
    private static final Logger log = LoggerFactory.getLogger(RefreshLoader.class);

    /**
     * A map to store the last modified timestamp of individual script files.
     */
    private final Map<String, Long> lastModified = new ConcurrentHashMap<>();

    private void refreshFile(File file) {
        long currentLastModified = file.lastModified();
        var l = lastModified.get(file.getAbsolutePath());
        if (l != null && l == currentLastModified) {
            return;
        }

        var name = file.getName();
        log.info("begin refresh {}", name);
        try {
            gcl.parseClass(file);
            lastModified.put(file.getAbsolutePath(), currentLastModified);
            log.info("done refresh {}", name);
            var callback = refreshFileCallback;
            if (callback != null) {
                callback.accept(file);
            }
        } catch (Exception e) {
            log.error("fail eval - {}", name, e);
        }
    }

    /**
     * A callback function to be executed after a script file has been refreshed.
     */
    private volatile Consumer<File> refreshFileCallback;

    /**
     * @param refreshFileCallback the callback function
     * @return this RefreshLoader instance for method chaining
     */
    RefreshLoader refreshFileCallback(Consumer<File> refreshFileCallback) {
        this.refreshFileCallback = refreshFileCallback;
        return this;
    }
}