package io.velo.dyn

import io.velo.Utils
import spock.lang.Specification

class CachedGroovyClassLoaderTest extends Specification {
    def 'parse class'() {
        given:
        def loader = CachedGroovyClassLoader.instance
        def classpath = Utils.projectPath('/dyn/src')
        loader.init(GroovyClassLoader.getClass().classLoader, classpath, null)

        def clz = loader.gcl.parseClass(new File('dyn/src/Test.groovy'))
        def clz2 = loader.gcl.parseClass(new File('dyn/src/Test.groovy'))
        println clz
        println clz2
        def obj = clz.newInstance()

        expect:
        clz == clz2
        obj.hi() == 'hi kerry'
        loader.eval('"hi"') == 'hi'

        when:
        // compile static
        def sss = '''
def name = super.binding.getProperty('name')
"hi ${name}"
'''
        then:
        loader.eval(sss, [name: 'kerry']) == 'hi kerry'
    }

    def 'recompiling a modified groovy file invalidates cached wrapper scripts'() {
        given:
        def tempDir = java.nio.file.Files.createTempDirectory('velo-gcl-reload').toFile()
        def groovyFile = new File(tempDir, 'ReloadSample.groovy')
        groovyFile.text = 'class ReloadSample { static String val() { return "v1" } }'

        def loader = CachedGroovyClassLoader.instance
        loader.init(GroovyClassLoader.getClass().classLoader, tempDir.absolutePath, null)

        when: 'compile v1 and invoke via cached wrapper script'
        loader.gcl.parseClass(groovyFile)
        def first = loader.eval('ReloadSample.val()')

        and: 'modify file on disk with newer timestamp and recompile v2'
        groovyFile.text = 'class ReloadSample { static String val() { return "v2" } }'
        groovyFile.setLastModified(System.currentTimeMillis() + 5_000L)
        loader.gcl.parseClass(groovyFile)
        def second = loader.eval('ReloadSample.val()')

        then:
        first == 'v1'
        second == 'v2'

        cleanup:
        tempDir.deleteDir()
        loader.init(GroovyClassLoader.getClass().classLoader, Utils.projectPath('/dyn/src'), null)
    }
}
