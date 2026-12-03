package io.velo

import spock.lang.Specification

import java.nio.charset.StandardCharsets
import java.nio.file.Files

class UtilsTest extends Specification {
    def 'test base'() {
        given:
        println Utils.projectPath('')

        expect:
        Utils.leftPad("abc", 'x', 5) == "xxabc"
        Utils.leftPad("abcde", 'x', 5) == "abcde"

        Utils.rightPad("abc", 'x', 5) == "abcxx"
        Utils.rightPad("abcde", 'x', 5) == "abcde"

        new File(Utils.projectPath('/src/main/java/io/velo/Utils.java')).exists()
    }

    def 'test generate random chars'() {
        given:
        def randomChars = Utils.generateRandomChars(10)
        println randomChars
        expect:
        randomChars.size() == 10
    }

    def 'test nearest power of two'() {
        given:
        def n = Utils.nearestPowerOfTwo(10)
        expect:
        n == 16
    }

    def 'test writeAtomically creates parents, replaces target, and leaves no tmp file'() {
        given:
        def baseDir = Files.createTempDirectory('velo-utils-atomic').toFile()
        def targetFile = new File(new File(baseDir, 'nested/sub'), 'meta.json')
        def tmpFile = new File(targetFile.parentFile, 'meta.json.tmp')

        when: 'initial write creates missing parent directories'
        Utils.writeAtomically(targetFile, '{"v":1}'.getBytes(StandardCharsets.UTF_8))

        then:
        targetFile.exists()
        !tmpFile.exists()
        targetFile.getText('UTF-8') == '{"v":1}'

        when: 'second write atomically replaces existing content'
        Utils.writeAtomically(targetFile, '{"v":2}'.getBytes(StandardCharsets.UTF_8))

        then:
        targetFile.exists()
        !tmpFile.exists()
        targetFile.getText('UTF-8') == '{"v":2}'

        cleanup:
        baseDir.deleteDir()
    }
}
