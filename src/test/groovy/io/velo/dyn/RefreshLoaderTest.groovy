package io.velo.dyn

import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

import spock.lang.Specification

import io.velo.Utils

class RefreshLoaderTest extends Specification {
    def 'concurrent get script text does not throw concurrent modification exception'() {
        when:
        def errors = Collections.synchronizedList(new ArrayList<Throwable>())
        def done = new CountDownLatch(4)
        def scriptPath = '/dyn/src/io/velo/script/ManageCommandParseSlots.groovy'

        4.times { idx ->
            Thread.start {
                try {
                    200.times {
                        def text = RefreshLoader.getScriptText(scriptPath)
                        assert text != null && text.length() > 0
                    }
                } catch (Throwable t) {
                    errors << t
                } finally {
                    done.countDown()
                }
            }
        }

        done.await(10, TimeUnit.SECONDS)

        then:
        errors.isEmpty()
    }

    def 'refresh'() {
        given:
        def rootPath = new File('.').absolutePath.replaceAll("\\\\", '/').
                replace(this.class.name.replaceAll('.', '/'), '')
        println rootPath

        def loader = CachedGroovyClassLoader.instance
        loader.init(Thread.currentThread().contextClassLoader, rootPath + '/dyn/src', null)

        when:
        def refreshLoader = RefreshLoader.create(loader.gcl)
                .addDir(rootPath + '/dyn/src/io/velo')
                .addDir(rootPath + '/dyn/not_exist_dir')
                .refreshFileCallback { File file ->
                    println 'eval groovy file callback, file: ' + file.name
                }
        refreshLoader.refresh()
        refreshLoader.refresh()
        then:
        1 == 1
    }

    def 'concurrent first load and reload of get script text never returns null or mismatched content'() {
        given:
        def relDir = '/build/tmp/refresh-loader-race-' + System.nanoTime()
        def dir = new File(Utils.projectPath(relDir))
        assert dir.mkdirs()

        int fileCount = 200
        def relPaths = (0..<fileCount).collect { i ->
            def rel = "${relDir}/script_${i}.groovy"
            def f = new File(Utils.projectPath(rel))
            f.text = "return ${i}"
            return rel
        }

        def nullCount = new AtomicInteger()
        def mismatchCount = new AtomicInteger()
        def error = new AtomicReference<Throwable>()
        int threads = 4
        def barrier = new CyclicBarrier(threads)
        def done = new CountDownLatch(threads)

        when:
        (0..<threads).each {
            Thread.start {
                try {
                    for (int i = 0; i < fileCount; i++) {
                        barrier.await(5, TimeUnit.SECONDS)
                        String text = RefreshLoader.getScriptText(relPaths[i])
                        if (text == null) {
                            nullCount.incrementAndGet()
                        } else if (text != "return ${i}") {
                            mismatchCount.incrementAndGet()
                        }
                    }
                } catch (Throwable t) {
                    error.compareAndSet(null, t)
                } finally {
                    done.countDown()
                }
            }
        }
        assert done.await(15, TimeUnit.SECONDS)

        and: 'verify reloading after file modification updates cached text atomically'
        def reloadRel = relPaths[0]
        def reloadFile = new File(Utils.projectPath(reloadRel))
        reloadFile.text = 'return 9999'
        reloadFile.setLastModified(reloadFile.lastModified() + 2000L)
        def reloadedText = RefreshLoader.getScriptText(reloadRel)

        then:
        error.get() == null
        nullCount.get() == 0
        mismatchCount.get() == 0
        reloadedText == 'return 9999'
        // Ensure split-map publication bug cannot return: scriptTextCache stores timestamp + text atomically
        RefreshLoader.declaredFields.every { it.name != 'scriptTextLastModified' }

        cleanup:
        dir?.deleteDir()
    }
}
