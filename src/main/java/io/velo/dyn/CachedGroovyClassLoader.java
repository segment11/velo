package io.velo.dyn;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import groovy.lang.Binding;
import groovy.lang.GroovyClassLoader;
import groovy.lang.GroovyCodeSource;
import groovy.lang.Script;
import groovy.transform.CompileStatic;
import org.codehaus.groovy.control.CompilationFailedException;
import org.codehaus.groovy.control.CompilerConfiguration;
import org.codehaus.groovy.control.customizers.ASTTransformationCustomizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Singleton cached Groovy class loader.
 * Compiles Groovy scripts once and caches for subsequent executions.
 */
public class CachedGroovyClassLoader {
    // Singleton instance
    private CachedGroovyClassLoader() {
    }

    private static final CachedGroovyClassLoader instance = new CachedGroovyClassLoader();

    /**
     * Returns the singleton instance.
     *
     * @return singleton instance
     */
    public static CachedGroovyClassLoader getInstance() {
        return instance;
    }

    private static final Logger log = LoggerFactory.getLogger(CachedGroovyClassLoader.class);

    private volatile GroovyClassLoader gcl;

    /**
     * Returns the underlying Groovy class loader.
     *
     * @return the GroovyClassLoader instance
     */
    public GroovyClassLoader getGcl() {
        return gcl;
    }

    final static String GROOVY_FILE_EXT = ".groovy";
    final static String GROOVY_FILE_ENCODING = StandardCharsets.UTF_8.name();

    /**
     * Initializes the GroovyClassLoader with the given class loader, classpath, and compiler configuration.
     *
     * @param parentClassLoader the parent ClassLoader to use; if null, the class loader of CachedGroovyClassLoader is used
     * @param classpath         a string containing paths to add to the classpath, separated by colons
     * @param config            the CompilerConfiguration to use; if null, a default configuration is used
     */
    public synchronized void init(ClassLoader parentClassLoader, String classpath, CompilerConfiguration config) {
        // already initialized
        if (gcl != null) {
            log.warn("already initialized");
            return;
        }

        var configUsed = config != null ? config : new CompilerConfiguration();
        // default settings
        // utf-8
        configUsed.setSourceEncoding(GROOVY_FILE_ENCODING);
        // compile static
        configUsed.addCompilationCustomizers(new ASTTransformationCustomizer(CompileStatic.class));

        gcl = new Loader(parentClassLoader != null ? parentClassLoader : CachedGroovyClassLoader.class.getClassLoader(), configUsed);
        if (classpath != null) {
            for (String path : classpath.split(":")) {
                gcl.addClasspath(path);
                log.warn("Cached groovy class loader add classpath={}", path);
            }
        }
    }

    /**
     * Evaluates the given Groovy script text.
     *
     * @param scriptText the Groovy script text to evaluate
     * @return the result of the script execution
     */
    public Object eval(String scriptText) {
        return eval(scriptText, null);
    }

    /**
     * Evaluates the given Groovy script text with the provided binding variables.
     *
     * @param scriptText the Groovy script text to evaluate
     * @param variables  a map of variables to pass to the script
     * @return the result of the script execution
     */
    public Object eval(String scriptText, Map<String, Object> variables) {
        var clz = gcl.parseClass(scriptText);
        Script script;
        try {
            script = (Script) clz.getDeclaredConstructor().newInstance();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        if (variables != null) {
            var b = new Binding();
            for (var entry : variables.entrySet()) {
                b.setProperty(entry.getKey(), entry.getValue());
            }
            script.setBinding(b);
        }
        return script.run();
    }

    /**
     * Caching GroovyClassLoader implementation.
     */
    private static class Loader extends GroovyClassLoader {
        Loader(ClassLoader loader, CompilerConfiguration config) {
            super(loader, config);
        }

        private static final Logger log = LoggerFactory.getLogger(Loader.class);
        private static final int MAX_SCRIPT_CACHE_SIZE = 256;

        private final Map<String, Long> lastModified = new ConcurrentHashMap<>();
        private final Map<String, Class<?>> fileClassLoaded = new ConcurrentHashMap<>();
        private final Map<String, Class<?>> scriptClassLoaded = Collections.synchronizedMap(
                new LinkedHashMap<>(64, 0.75f, true) {
                    @Override
                    protected boolean removeEldestEntry(Map.Entry<String, Class<?>> eldest) {
                        return size() > MAX_SCRIPT_CACHE_SIZE;
                    }
                });

        private boolean isModified(File f) {
            var l = lastModified.get(f.getAbsolutePath());
            return l != null && l != f.lastModified();
        }

        private void logClassLoaded(Map<String, Class> x) {
            for (var entry : x.entrySet()) {
                log.debug("{}:{}", entry.getKey(), entry.getValue());
            }
        }

        private static boolean isFileMatchTargetClass(String filePath, String className) {
            var normalized = filePath.replace(GROOVY_FILE_EXT, "").replace('\\', '.').replace('/', '.');
            return normalized.equals(className) || normalized.endsWith("." + className);
        }

        private Class<?> getFromCache(GroovyCodeSource source) {
            Class<?> r;
            synchronized (classCache) {
                r = classCache.entrySet().stream()
                        .filter(entry -> isFileMatchTargetClass(source.getName(), entry.getKey()))
                        .map(Map.Entry::getValue)
                        .findFirst()
                        .orElse(null);

                if (r != null) {
                    lastModified.put(source.getFile().getAbsolutePath(), source.getFile().lastModified());
                }
            }
            return r;
        }

        @Override
        public Class<?> parseClass(GroovyCodeSource codeSource, boolean shouldCacheSource) throws CompilationFailedException {
            if (log.isDebugEnabled()) {
                logClassLoaded(classCache);
            }

            Class<?> r = null;
            var file = codeSource.getFile();
            var scriptText = codeSource.getScriptText();
            var name = codeSource.getName();

            if (file != null) {
                boolean modified = isModified(file);
                if (!modified) {
                    r = fileClassLoaded.get(name);
                    if (r == null) {
                        r = getFromCache(codeSource);
                    }
                }

                if (r == null) {
                    r = super.parseClass(codeSource, false);
                    fileClassLoaded.put(name, r);
                    lastModified.put(file.getAbsolutePath(), file.lastModified());
                    // Invalidate cached wrapper scripts so @CompileStatic wrappers rebind to the reloaded class
                    scriptClassLoaded.clear();
                    log.debug("recompile - {}", name);
                } else {
                    log.debug("get from cached - {}", name);
                }
            } else if (scriptText != null) {
                r = scriptClassLoaded.get(scriptText);
                if (r == null) {
                    r = super.parseClass(codeSource, false);
                    scriptClassLoaded.put(scriptText, r);
                    log.debug("recompile - {}", scriptText);
                } else {
                    log.debug("get from cached - {}", scriptText);
                }
            }
            return r;
        }
    }
}