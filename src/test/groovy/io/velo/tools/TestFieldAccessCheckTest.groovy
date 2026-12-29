package io.velo.tools

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path

import javax.tools.ToolProvider

import spock.lang.Specification
import spock.lang.TempDir

class TestFieldAccessCheckTest extends Specification {

    @TempDir
    Path tempDir

    private Path createFixtureProject() {
        def javaSrc = tempDir.resolve('src/main/java')
        def mainClasses = tempDir.resolve('build/classes/java/main')
        def groovyTest = tempDir.resolve('src/test/groovy')
        Files.createDirectories(javaSrc)
        Files.createDirectories(mainClasses)
        Files.createDirectories(groovyTest)

        def alphaFile = writeText(javaSrc.resolve('io/velo/alpha/SampleHolder.java'), '''
package io.velo.alpha;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class SampleHolder {
    public int publicCount = 1;
    int pkgCount = 2;
    int key = 11;
    int blank = 12;
    protected String protectedTag = "tag";
    private final List<String> secretList = new ArrayList<>();
    private int hiddenIndex = 3;
    private static final int SECRET_HEADER = 16;

    public int getReadableCount() {
        return pkgCount;
    }

    int getHiddenIndex() {
        return hiddenIndex;
    }

    void setHiddenIndex(int hiddenIndex) {
        this.hiddenIndex = hiddenIndex;
    }

    protected String protectedHelper() {
        return protectedTag;
    }

    private void privateHelper(boolean flag) {
    }

    public List<SampleHolder> children() {
        return List.of(this);
    }

    public SampleHolder[] childArray() {
        return new SampleHolder[]{this};
    }

    public Map<String, SampleHolder> childMap() {
        return Map.of("a", this);
    }

    @SuppressWarnings("rawtypes")
    public Map rawMap() {
        return Map.of("a", this);
    }

    public List<SampleOther> otherChildren() {
        return List.of(new SampleOther());
    }

    int getVirtualCount() {
        return pkgCount;
    }

    void setVirtualCount(int v) {
        this.pkgCount = v;
    }

    public record SampleRecord(int code) {
    }
}
''')

        def otherFile = writeText(javaSrc.resolve('io/velo/alpha/SampleOther.java'), '''
package io.velo.alpha;

public class SampleOther {
    int otherSecret = 99;
}
''')

        def subFile = writeText(javaSrc.resolve('io/velo/beta/SampleSub.java'), '''
package io.velo.beta;

import io.velo.alpha.SampleHolder;

public class SampleSub extends SampleHolder {
}
''')

        def compiler = ToolProvider.getSystemJavaCompiler()
        assert compiler != null
        def rc = compiler.run(null, null, null,
                '-d', mainClasses.toString(),
                alphaFile.toString(), otherFile.toString(), subFile.toString())
        assert rc == 0

        // Cross-package test with violations
        writeText(groovyTest.resolve('io/velo/beta/BetaAccessTest.groovy'), '''
package io.velo.beta

import io.velo.alpha.SampleHolder

class BetaAccessTest {
    def 'test cross package violations'() {
        given:
        def h = new SampleHolder()
        def sub = new SampleSub()
        def list = h.children()
        def rec = new SampleHolder.SampleRecord(7)

        when:
        def ok1 = h.publicCount
        def ok2 = h.readableCount
        def ok3 = rec.code
        def bad1 = h.pkgCount
        h.pkgCount = 10
        h.pkgCount++
        def bad2 = h.protectedTag
        def bad3 = h.hiddenIndex
        h.hiddenIndex = 5
        def bad4 = sub.protectedTag
        def bad5 = list[0].pkgCount
        def methodBad1 = h.protectedHelper()
        h.privateHelper(true)

        then:
        ok1 == 1
        ok2 == 2
        ok3 == 7
        bad1 >= 0
        bad2 != null
        bad3 >= 0
        bad4 != null
        bad5 >= 0
        methodBad1 != null
    }
}
''')

        // Same-package test: package-private is legal, private and .@ are violations
        writeText(groovyTest.resolve('io/velo/alpha/AlphaAccessTest.groovy'), '''
package io.velo.alpha

class AlphaAccessTest {
    def 'test same package access'() {
        given:
        def h = new SampleHolder()

        when:
        def ok1 = h.pkgCount
        h.pkgCount = 9
        def ok2 = h.protectedTag
        def ok3 = h.hiddenIndex
        h.hiddenIndex = 4
        def ok4 = h.protectedHelper()
        def badPrivate = h.secretList
        def badStatic = SampleHolder.SECRET_HEADER
        def badDirect = h.@secretList
        h.privateHelper(false)

        then:
        ok1 >= 0
        ok2 != null
        ok3 >= 0
        ok4 != null
        badPrivate != null
        badStatic == 16
        badDirect != null
    }
}
''')

        // Clean test with only legal accesses
        writeText(groovyTest.resolve('io/velo/gamma/CleanTest.groovy'), '''
package io.velo.gamma

import io.velo.alpha.SampleHolder

class CleanTest {
    def 'test legal only'() {
        given:
        def h = new SampleHolder()

        expect:
        h.publicCount == 1
        h.readableCount == 2
    }
}
''')

        return tempDir
    }

    private static Path writeText(Path path, String content) {
        Files.createDirectories(path.parent)
        Files.writeString(path, content.stripIndent().trim() + '\n', StandardCharsets.UTF_8)
        return path
    }

    private static Map<String, Object> runCli(String... args) {
        def outBuf = new ByteArrayOutputStream()
        def errBuf = new ByteArrayOutputStream()
        int code = TestFieldAccessCheck.execute(
                args,
                new PrintStream(outBuf, true, StandardCharsets.UTF_8),
                new PrintStream(errBuf, true, StandardCharsets.UTF_8)
        )
        return [
                code: code,
                out : outBuf.toString(StandardCharsets.UTF_8),
                err : errBuf.toString(StandardCharsets.UTF_8)
        ]
    }

    def 'test detects cross-package, private, direct field, and method violations'() {
        given:
        def root = createFixtureProject()

        when:
        def res = new TestFieldAccessCheck().run(TestFieldAccessCheck.parseArgs([
                '--dir', root.toString(), '--include-methods', '--no-color'
        ] as String[]))

        then:
        res.filesScanned() == 3
        res.classesLoaded() >= 3

        // Cross-package findings from BetaAccessTest
        res.fieldFindings().any {
            it.targetClass() == 'io.velo.alpha.SampleHolder' &&
                    it.memberName() == 'pkgCount' &&
                    it.category() == TestFieldAccessCheck.Category.CROSS_PACKAGE &&
                    it.accessKind() == 'READ'
        }
        res.fieldFindings().any {
            it.targetClass() == 'io.velo.alpha.SampleHolder' &&
                    it.memberName() == 'pkgCount' &&
                    it.category() == TestFieldAccessCheck.Category.CROSS_PACKAGE &&
                    it.accessKind() == 'WRITE'
        }
        res.fieldFindings().any {
            it.targetClass() == 'io.velo.alpha.SampleHolder' &&
                    it.memberName() == 'protectedTag' &&
                    it.category() == TestFieldAccessCheck.Category.CROSS_PACKAGE
        }
        res.fieldFindings().any {
            it.targetClass() == 'io.velo.alpha.SampleHolder' &&
                    it.memberName() == 'hiddenIndex' &&
                    it.category() == TestFieldAccessCheck.Category.CROSS_PACKAGE &&
                    it.accessKind() == 'READ'
        }
        res.fieldFindings().any {
            it.targetClass() == 'io.velo.alpha.SampleHolder' &&
                    it.memberName() == 'hiddenIndex' &&
                    it.category() == TestFieldAccessCheck.Category.CROSS_PACKAGE &&
                    it.accessKind() == 'WRITE'
        }

        // Same-package private & direct .@ findings from AlphaAccessTest
        res.fieldFindings().any {
            it.targetClass() == 'io.velo.alpha.SampleHolder' &&
                    it.memberName() == 'secretList' &&
                    it.category() == TestFieldAccessCheck.Category.PRIVATE_FIELD
        }
        res.fieldFindings().any {
            it.targetClass() == 'io.velo.alpha.SampleHolder' &&
                    it.memberName() == 'SECRET_HEADER' &&
                    it.category() == TestFieldAccessCheck.Category.PRIVATE_FIELD
        }
        res.fieldFindings().any {
            it.targetClass() == 'io.velo.alpha.SampleHolder' &&
                    it.memberName() == 'secretList' &&
                    it.category() == TestFieldAccessCheck.Category.DIRECT_FIELD
        }

        // Legal accesses are NOT flagged
        !res.fieldFindings().any { it.memberName() == 'publicCount' }
        !res.fieldFindings().any { it.memberName() == 'readableCount' }
        !res.fieldFindings().any { it.memberName() == 'code' }
        !res.fieldFindings().any { it.testFile().contains('AlphaAccessTest') && it.memberName() == 'pkgCount' }
        !res.fieldFindings().any { it.testFile().contains('AlphaAccessTest') && it.memberName() == 'hiddenIndex' }
        !res.fieldFindings().any { it.testFile().contains('CleanTest') }

        // Method findings
        res.methodFindings().any { it.memberName() == 'protectedHelper(0 args)' && it.testFile().contains('BetaAccessTest') }
        res.methodFindings().any { it.memberName() == 'privateHelper(1 args)' && it.testFile().contains('AlphaAccessTest') }
        !res.methodFindings().any { it.memberName() == 'protectedHelper(0 args)' && it.testFile().contains('AlphaAccessTest') }
    }

    def 'test an untyped named closure parameter is resolved from the element type'() {
        given: 'the same violation twice: once with a typed closure parameter, once with an untyped one'
        def root = createFixtureProject()
        writeText(root.resolve('src/test/groovy/io/velo/eps/UntypedClosureParamTest.groovy'), '''
package io.velo.eps

import io.velo.alpha.SampleHolder

class UntypedClosureParamTest {
    def 'test typed parameter'() {
        given:
        def h = new SampleHolder()

        when:
        def typed = h.children().every { SampleHolder elem -> elem.pkgCount >= 0 }

        then:
        typed
    }

    def 'test untyped parameter'() {
        given:
        def h = new SampleHolder()

        when:
        def untyped = h.children().every { elem -> elem.pkgCount >= 0 }

        then:
        untyped
    }
}
''')

        when:
        def res = new TestFieldAccessCheck().run(TestFieldAccessCheck.parseArgs([
                'UntypedClosureParamTest', '--dir', root.toString(), '--no-color'
        ] as String[]))

        then: 'the untyped parameter is bound from ArrayList<SampleHolder>, so both shapes are reported'
        res.fieldFindings().count { it.memberName() == 'pkgCount' } == 2
        res.fieldFindings().findAll { it.memberName() == 'pkgCount' }.every {
            it.category() == TestFieldAccessCheck.Category.CROSS_PACKAGE
        }
    }

    def 'test map iteration binding, explicit JDK param types, and closure parameter scoping'() {
        given: 'Map<String, SampleHolder>, raw Map, explicit String param, shadowed outer local, sibling closures, and 2-param sort'
        def root = createFixtureProject()
        writeText(root.resolve('src/test/groovy/io/velo/eps/MapAndScopeTest.groovy'), '''
package io.velo.eps

import io.velo.alpha.SampleHolder
import io.velo.alpha.SampleOther

class MapAndScopeTest {
    def 'test map each k v'() {
        given:
        def h = new SampleHolder()
        def m = h.childMap()

        when:
        m.each { k, v ->
            def a = k.blank
            def b = v.pkgCount
        }

        then:
        m != null
    }

    def 'test map collect entry'() {
        given:
        def h = new SampleHolder()

        when:
        def res = h.childMap().collect { entry ->
            def a = entry.key
            return entry.value.pkgCount
        }

        then:
        res != null
    }

    def 'test map each explicit String k'() {
        given:
        def h = new SampleHolder()

        when:
        h.childMap().each { String k, SampleHolder v ->
            def a = k.blank
            def b = v.pkgCount
        }

        then:
        h != null
    }

    def 'test raw map leaves params unbound and unresolved without false positives'() {
        given:
        def h = new SampleHolder()

        when:
        h.rawMap().each { rk, rv ->
            def a = rk.key
            def b = rv.blank
        }

        then:
        h != null
    }

    def 'test closure parameter shadows outer local and restores on exit'() {
        given:
        def h = new SampleHolder()
        def x = new SampleOther()

        when:
        h.children().each { x ->
            def inner = x.pkgCount
        }
        def after = x.otherSecret

        then:
        after >= 0
    }

    def 'test explicit JDK closure parameter shadows outer project local and restores'() {
        given:
        def h = new SampleHolder()
        def k = new SampleHolder()

        when:
        h.children().each { String k ->
            def inner = k.blank
        }
        def after = k.pkgCount

        then:
        after >= 0
    }

    def 'test sibling closures do not leak typed parameter bindings'() {
        given:
        def h = new SampleHolder()

        when:
        h.children().each { SampleHolder s ->
            def a = s.pkgCount
        }
        h.otherChildren().each { s ->
            def b = s.otherSecret
        }

        then:
        h != null
    }

    def 'test map implicit it, eachWithIndex, and comparator closures'() {
        given:
        def h = new SampleHolder()
        def m = h.childMap()

        when:
        m.each {
            def k = it.key
            def v = it.value.pkgCount
        }
        m.eachWithIndex { k, v, idx ->
            def a = k.blank
            def b = v.pkgCount
        }
        m.eachWithIndex { entry, idx ->
            def a = entry.key
            def b = entry.value.pkgCount
        }
        m.sort { e1, e2 ->
            e1.value.pkgCount <=> e2.value.pkgCount
        }
        h.children().eachWithIndex { elem, idx ->
            def c = elem.pkgCount
        }

        then:
        m != null
    }

    def 'test two-param comparator binds both parameters'() {
        given:
        def h = new SampleHolder()

        when:
        h.children().sort { a, b ->
            a.pkgCount <=> b.pkgCount
        }

        then:
        h != null
    }
}
''')

        when:
        def res = new TestFieldAccessCheck().run(TestFieldAccessCheck.parseArgs([
                'MapAndScopeTest', '--dir', root.toString(), '--no-color'
        ] as String[]))

        then: 'no false positives on SampleHolder#blank or SampleHolder#key from String k / Map.Entry entry'
        !res.fieldFindings().any { it.memberName() == 'blank' }
        !res.fieldFindings().any { it.memberName() == 'key' }

        and: 'every real cross-package violation is caught'
        // 8 from above + 6 from implicit it, eachWithIndex (3-param, 2-param), map sort (2), list eachWithIndex = 14
        res.fieldFindings().count {
            it.targetClass() == 'io.velo.alpha.SampleHolder' &&
                    it.memberName() == 'pkgCount' &&
                    it.category() == TestFieldAccessCheck.Category.CROSS_PACKAGE
        } == 14

        and: 'restored outer x and second sibling closure s both catch SampleOther#otherSecret'
        res.fieldFindings().count {
            it.targetClass() == 'io.velo.alpha.SampleOther' &&
                    it.memberName() == 'otherSecret' &&
                    it.category() == TestFieldAccessCheck.Category.CROSS_PACKAGE
        } == 2

        and: 'raw Map params rk and rv are left unbound and reported as UNRESOLVED_RECEIVER'
        res.unresolvedFindings().any { it.expressionText().contains('rk.key') }
        res.unresolvedFindings().any { it.expressionText().contains('rv.blank') }
    }

    def 'test known oneSlot.walArray violation through untyped closure param is still reported CROSS-PKG'() {
        given: 'a temp project with compiled LocalPersist and OneSlot classes and an untyped closure reading oneSlot.walArray'
        def realPersistClasses = Path.of('build/classes/java/main/io/velo/persist').toAbsolutePath().normalize()
        assert Files.isDirectory(realPersistClasses)
        def projDir = tempDir.resolve('velo-wal-check')
        def targetPersistClasses = projDir.resolve('build/classes/java/main/io/velo/persist')
        Files.createDirectories(targetPersistClasses)
        Files.copy(realPersistClasses.resolve('LocalPersist.class'), targetPersistClasses.resolve('LocalPersist.class'))
        Files.copy(realPersistClasses.resolve('OneSlot.class'), targetPersistClasses.resolve('OneSlot.class'))
        writeText(projDir.resolve('src/test/groovy/io/velo/command/UntypedWalArrayTest.groovy'), '''
package io.velo.command

import io.velo.persist.LocalPersist

class UntypedWalArrayTest {
    def 'test untyped oneSlot closure'() {
        given:
        def lp = LocalPersist.instance

        expect:
        lp.initializedOneSlots().every { oneSlot -> oneSlot.walArray != null }
    }
}
''')

        when:
        def res = new TestFieldAccessCheck().run(TestFieldAccessCheck.parseArgs([
                'UntypedWalArrayTest', '--dir', projDir.toString(), '--no-color'
        ] as String[]))

        then:
        res.fieldFindings().any {
            it.targetClass() == 'io.velo.persist.OneSlot' &&
                    it.memberName() == 'walArray' &&
                    it.category() == TestFieldAccessCheck.Category.CROSS_PACKAGE
        }
    }

    def 'test an unresolved receiver is reported informationally and does not change the exit code'() {
        given: 'a property access on a receiver whose type the checker cannot resolve'
        def root = createFixtureProject()
        writeText(root.resolve('src/test/groovy/io/velo/zeta/UnresolvedReceiverTest.groovy'), '''
package io.velo.zeta

class UnresolvedReceiverTest {
    def 'test opaque receiver'() {
        given:
        def opaque = someUnknownFactory()

        when:
        def v = opaque.whatever

        then:
        v == null
    }

    private Object someUnknownFactory() {
        return new Object()
    }
}
''')

        when:
        def res = new TestFieldAccessCheck().run(TestFieldAccessCheck.parseArgs([
                'UnresolvedReceiverTest', '--dir', root.toString(), '--no-color'
        ] as String[]))

        then: 'it is recorded as UNRESOLVED_RECEIVER, not silently dropped'
        res.unresolvedFindings().any {
            it.category() == TestFieldAccessCheck.Category.UNRESOLVED_RECEIVER &&
                    it.memberName() == 'whatever' &&
                    it.expressionText().contains('opaque.whatever')
        }
        and: 'and it is not a field finding, so the exit code stays 0'
        res.fieldFindings().isEmpty()
        res.methodFindings().isEmpty()

        when: 'the CLI runs on the same file'
        def cli = runCli('UnresolvedReceiverTest', '--dir', root.toString(), '--no-color', '--show-unresolved')

        then:
        cli.code == 0
        (cli.out as String).contains('Unresolved Receivers (informational)')
        (cli.out as String).contains('opaque.whatever')
        and: 'and without the flag only the summary is printed'
        def summary = runCli('UnresolvedReceiverTest', '--dir', root.toString(), '--no-color')
        summary.code == 0
        (summary.out as String).contains('Unresolved Receivers (informational)')
        !(summary.out as String).contains('opaque.whatever')
    }

    def 'test unresolved method call receivers are reported and never change the exit code'() {
        given: 'a package-private method called through an untyped receiver, and a public one through a typed receiver'
        def root = createFixtureProject()
        writeText(root.resolve('src/test/groovy/io/velo/zeta/UnresolvedMethodReceiverTest.groovy'), '''
package io.velo.zeta

import io.velo.alpha.SampleHolder

class UnresolvedMethodReceiverTest {
    def 'test opaque method receiver'() {
        given:
        def opaque = someUnknownFactory()

        when:
        def v = opaque.getHiddenIndex()

        then:
        v == null
    }

    def 'test typed method receiver'() {
        given:
        SampleHolder typed = new SampleHolder()

        when:
        def v = typed.getReadableCount()

        then:
        v == 1
    }

    private Object someUnknownFactory() {
        return new Object()
    }
}
''')

        when:
        def res = new TestFieldAccessCheck().run(TestFieldAccessCheck.parseArgs([
                'UnresolvedMethodReceiverTest', '--dir', root.toString(), '--no-color'
        ] as String[]))

        then: 'the untyped call is recorded as UNRESOLVED_RECEIVER, not silently dropped'
        res.unresolvedFindings().any {
            it.category() == TestFieldAccessCheck.Category.UNRESOLVED_RECEIVER &&
                    it.memberName().startsWith('getHiddenIndex') &&
                    it.expressionText().contains('opaque.getHiddenIndex')
        }
        and: 'the typed call is resolved, so it is neither unresolved nor a finding'
        !res.unresolvedFindings().any { it.expressionText().contains('typed.getReadableCount') }
        res.fieldFindings().isEmpty()
        res.methodFindings().isEmpty()

        when: 'the CLI runs on the same file'
        def cli = runCli('UnresolvedMethodReceiverTest', '--dir', root.toString(), '--no-color', '--show-unresolved')

        then: 'the exit code is unchanged and the finding is visible with the flag'
        cli.code == 0
        (cli.out as String).contains('Unresolved Receivers (informational)')
        (cli.out as String).contains('opaque.getHiddenIndex')
    }

    def 'test explicitly typed JDK receivers are excluded from unresolved findings and iteration methods match Groovy'() {
        given: 'a test mixing explicitly typed JDK receivers, genuinely opaque receivers, compound assigns, and findIndexOf'
        def root = createFixtureProject()
        writeText(root.resolve('src/test/groovy/io/velo/zeta/JdkVsUnresolvedTest.groovy'), '''
package io.velo.zeta

import java.io.File
import io.velo.alpha.SampleHolder

class JdkVsUnresolvedTest {
    def 'test jdk receivers vs opaque receivers'() {
        given:
        File dir = new File('.')
        String text = 'hello'
        Exception ex = new Exception('boom')
        def h = new SampleHolder()
        def list = h.children()
        def opaque = someUnknownFactory()
        Object rawObj = new Object()

        when:
        def p = dir.absolutePath
        def e1 = text.empty
        def msg = ex.message
        def e2 = list.empty
        def u1 = opaque.whatever
        def u2 = rawObj.something
        opaque.counter += 1
        def idx1 = h.children().findIndexOf { elem -> elem.pkgCount >= 0 }
        def idx2 = h.children().findIndex { bogus -> bogus.pkgCount >= 0 }

        then:
        p != null
        !e1
        msg != null
        !e2
        u1 == null
        u2 == null
        idx1 >= 0
        idx2 >= 0
    }

    private Object someUnknownFactory() {
        return new Object()
    }
}
''')

        when:
        def res = new TestFieldAccessCheck().run(TestFieldAccessCheck.parseArgs([
                'JdkVsUnresolvedTest', '--dir', root.toString(), '--no-color'
        ] as String[]))

        then: 'explicitly typed JDK receivers (File, String, Exception, List) are NOT reported as unresolved'
        !res.unresolvedFindings().any { it.expressionText().contains('dir.absolutePath') }
        !res.unresolvedFindings().any { it.expressionText().contains('text.empty') }
        !res.unresolvedFindings().any { it.expressionText().contains('ex.message') }
        !res.unresolvedFindings().any { it.expressionText().contains('list.empty') }

        and: 'genuinely undecidable receivers (opaque, Object, unknown closure param) ARE reported as unresolved'
        res.unresolvedFindings().any { it.expressionText().contains('opaque.whatever') }
        res.unresolvedFindings().any { it.expressionText().contains('rawObj.something') }
        res.unresolvedFindings().count { it.expressionText().contains('opaque.counter') } == 1
        res.unresolvedFindings().any { it.expressionText().contains('bogus.pkgCount') }

        and: 'findIndexOf resolves elem (catching pkgCount) while non-existent findIndex does not'
        res.fieldFindings().count {
            it.targetClass() == 'io.velo.alpha.SampleHolder' &&
                    it.memberName() == 'pkgCount' &&
                    it.category() == TestFieldAccessCheck.Category.CROSS_PACKAGE
        } == 1

        and: 'CLI output gives actionable advice noting JDK/third-party exclusion'
        def cli = runCli('JdkVsUnresolvedTest', '--dir', root.toString(), '--no-color')
        (cli.out as String).contains('JDK/third-party')
    }

    def 'test CLI modes, filters, pretty formatting, and exit codes'() {
        given:
        def root = createFixtureProject()

        when: 'clean test file passes with exit code 0'
        def clean = runCli('CleanTest', '--dir', root.toString(), '--no-color')

        then:
        clean.code == 0
        (clean.out as String).contains('[OK]')
        (clean.out as String).contains('No non-accessible field/property accesses found.')

        when: 'cross-package-only filter excludes same-package private hits'
        def crossOnly = runCli('--dir', root.toString(), '--cross-package-only', '--no-color', '--src')

        then:
        crossOnly.code == 1
        (crossOnly.out as String).contains('[CROSS-PKG]')
        !(crossOnly.out as String).contains('secretList')
        (crossOnly.out as String).contains('def bad1 = h.pkgCount')

        when: 'by-file grouping and target-class filter with ANSI colors'
        def byFile = runCli('--dir', root.toString(), '--by-file', '--target-class', 'SampleHolder', '--include-methods', '--color')

        then:
        byFile.code == 1
        (byFile.out as String).contains('BetaAccessTest.groovy')
        (byFile.out as String).contains('AlphaAccessTest.groovy')
        (byFile.out as String).contains('protectedHelper')
        (byFile.out as String).contains('\u001B[')

        when: 'package filter matches only io.velo.alpha'
        def pkgOnly = runCli('io.velo.alpha', '--dir', root.toString(), '--no-color')

        then:
        pkgOnly.code == 1
        (pkgOnly.out as String).contains('AlphaAccessTest.groovy')
        !(pkgOnly.out as String).contains('BetaAccessTest.groovy')

        when: 'help flag exits 0'
        def help = runCli('--help')

        then:
        help.code == 0
        (help.out as String).contains('Usage:')

        when: 'unknown option exits 2'
        def badArg = runCli('--does-not-exist')

        then:
        badArg.code == 2
        (badArg.err as String).contains('Unknown option')

        when: 'missing compiled classes directory exits 2'
        def emptyDir = tempDir.resolve('empty')
        Files.createDirectories(emptyDir)
        def noClasses = runCli('--dir', emptyDir.toString(), '--no-color')

        then:
        noClasses.code == 2
        (noClasses.err as String).contains('No compiled classes found')

        when: 'missing option values, extra positional arg, or unmatched target exit 2'
        def missingDir = runCli('--dir')
        def missingTargetClass = runCli('--target-class')
        def extraPos = runCli('CleanTest', 'ExtraArg')
        def unmatched = runCli('NonExistentTest', '--dir', root.toString(), '--no-color')

        then:
        missingDir.code == 2
        missingTargetClass.code == 2
        extraPos.code == 2
        unmatched.code == 2
        (unmatched.err as String).contains('No Groovy test files matched target')
    }

    def 'test star imports, helpers, loops, closures, casts, arrays, and virtual accessors'() {
        given:
        def root = createFixtureProject()
        writeText(root.resolve('src/test/groovy/io/velo/delta/DeltaFlowTest.groovy'), '''
package io.velo.delta

import io.velo.alpha.*

class DeltaFlowTest {
    private SampleHolder fieldHolder = new SampleHolder()

    private SampleHolder makeHolder() {
        return new SampleHolder()
    }

    private def makeContext() {
        def h = new SampleHolder()
        return [holder: h]
    }

    def 'test complex inference paths'() {
        given:
        def ctx = makeContext()
        def helper = makeHolder()
        def arr = helper.childArray()
        Object rawObj = helper
        def casted = (SampleHolder) rawObj

        when:
        def v1 = ctx.holder.pkgCount
        def v2 = arr[0].pkgCount
        def v3 = casted.pkgCount
        def v4 = fieldHolder.virtualCount
        fieldHolder.virtualCount = 8
        helper.pkgCount += 2
        ++helper.pkgCount
        for (item in helper.children()) {
            def x = item.pkgCount
        }
        helper.children().each {
            def y = it.pkgCount
        }
        helper.childArray().each { SampleHolder elem ->
            def z = elem.pkgCount
        }

        then:
        v1 >= 0
        v2 >= 0
        v3 >= 0
        v4 >= 0
    }
}
''')

        when:
        def res = new TestFieldAccessCheck().run(TestFieldAccessCheck.parseArgs([
                'DeltaFlowTest', '--dir', root.toString(), '--no-color'
        ] as String[]))

        then:
        res.filesScanned() == 1
        res.fieldFindings().any { it.memberName() == 'pkgCount' && it.expressionText().contains('ctx.holder') }
        res.fieldFindings().any { it.memberName() == 'pkgCount' && it.expressionText().contains('arr[0]') }
        res.fieldFindings().any { it.memberName() == 'pkgCount' && it.expressionText().contains('casted') }
        res.fieldFindings().any { it.memberName() == 'pkgCount' && it.expressionText().contains('item') }
        res.fieldFindings().any { it.memberName() == 'pkgCount' && it.expressionText().contains('it') }
        res.fieldFindings().any { it.memberName() == 'pkgCount' && it.expressionText().contains('elem') }
        res.fieldFindings().any { it.memberName() == 'virtualCount' && it.accessKind() == 'READ' }
        res.fieldFindings().any { it.memberName() == 'virtualCount' && it.accessKind() == 'WRITE' }
    }
}
