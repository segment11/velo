package io.velo

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths

import groovyjarjarasm.asm.ClassWriter
import groovyjarjarasm.asm.Handle
import groovyjarjarasm.asm.Label
import groovyjarjarasm.asm.MethodVisitor
import groovyjarjarasm.asm.Opcodes
import groovyjarjarasm.asm.Type
import groovyjarjarasm.asm.tree.ClassNode
import groovyjarjarasm.asm.tree.FieldInsnNode
import groovyjarjarasm.asm.tree.InsnNode
import groovyjarjarasm.asm.tree.IntInsnNode
import groovyjarjarasm.asm.tree.InvokeDynamicInsnNode
import groovyjarjarasm.asm.tree.JumpInsnNode
import groovyjarjarasm.asm.tree.LabelNode
import groovyjarjarasm.asm.tree.MethodInsnNode
import groovyjarjarasm.asm.tree.MethodNode
import groovyjarjarasm.asm.tree.TypeInsnNode
import spock.lang.Specification

import io.velo.tools.SlotHubCaptureCheck

/**
 * The R1 / R2 capture-check ratchet.
 * <p>
 * Every migration task's red step is a method here failing, and its green step is this spec passing
 * plus the migrated group's own suite passing. The spec is read-only and order-independent.
 */
class SlotHubCaptureCheckTest extends Specification {

    static final List<Path> CLASS_ROOTS = [
            Paths.get('build/classes/java/test'),
            Paths.get('build/classes/groovy/test'),
            Paths.get('build/classes/java/main'),
            Paths.get('build/classes/groovy/main'),
    ]

    static final String FIXTURE = 'io.velo.SlotHubCaptureFixture'
    static final List<String> FIXTURE_OWNER = ['io/velo/SlotHubCaptureFixture']

    /** The synthetic class the ASM-built operand-stack shapes are written into. */
    static final String ASM_FQCN = 'io.velo.SlotHubCaptureAsmFixture'

    /** The {@code LambdaMetafactory.metafactory} bootstrap method handle the scanner keys on. */
    static Handle lambdaBsm() {
        return new Handle(Opcodes.H_INVOKESTATIC, 'java/lang/invoke/LambdaMetafactory', 'metafactory',
                '(Ljava/lang/invoke/MethodHandles$Lookup;Ljava/lang/String;Ljava/lang/invoke/MethodType;' +
                        'Ljava/lang/invoke/MethodType;Ljava/lang/invoke/MethodHandle;' +
                        'Ljava/lang/invoke/MethodType;)Ljava/lang/invoke/CallSite;', false)
    }

    /**
     * A static impl handle, so R1 clause 1 cannot fire: the only way a synthetic shape is reported is
     * clause 2 (a captured argument of type {@code io/velo/BaseCommand}).
     */
    static Handle staticImpl() {
        return new Handle(Opcodes.H_INVOKESTATIC, 'io/velo/BaseCommand', 'getSlotNumber', '()I', false)
    }

    /**
     * Writes a one-method class holding exactly {@code body} into a fresh temp directory.
     *
     * @param methodName the method to emit
     * @param body       emits the instructions
     * @return the temp class root
     */
    static Path writeAsmClass(String methodName, Closure<MethodVisitor> body) {
        def dir = Files.createTempDirectory('slothub-capture-asm')
        def internal = ASM_FQCN.replace('.', '/')
        def cw = new ClassWriter(0)
        cw.visit(Opcodes.V17, Opcodes.ACC_PUBLIC, internal, null, 'java/lang/Object', null)
        def mv = cw.visitMethod(Opcodes.ACC_PUBLIC | Opcodes.ACC_STATIC, methodName, '()V', null, null)
        mv.visitCode()
        body.call(mv)
        mv.visitMaxs(8, 16)
        mv.visitEnd()
        cw.visitEnd()
        def out = dir.resolve(internal + '.class')
        Files.createDirectories(out.parent)
        Files.write(out, cw.toByteArray())
        return dir
    }

    static List<String> methodsOf(SlotHubCaptureCheck.Report r) {
        r.r1.collect { it.method() }.unique()
    }

    static List<String> violationsOf(SlotHubCaptureCheck.Report r, String method) {
        r.r1.findAll { it.method() == method }.collect { it.helper() + '@' + it.argPosition() }
    }

    def 'test java fixture lambda capturing this is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then:
        violationsOf(r, 'capturingLambda').contains('invoke@2')
    }

    def 'test java fixture bound method reference capturing this is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then:
        violationsOf(r, 'capturingBoundMethodRef').contains('invoke@2')
    }

    def 'test java fixture lambda capturing only locals is accepted'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then:
        violationsOf(r, 'lambdaCapturingOnlyLocals').isEmpty()
    }

    def 'test java fixture unbound method reference is accepted'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then:
        violationsOf(r, 'unboundMethodReference').isEmpty()
    }

    def 'test java fixture capturing a base command local is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then:
        violationsOf(r, 'capturingBaseCommandLocal').contains('invoke@2')
        r.r1.find { it.method() == 'capturingBaseCommandLocal' }.reason().contains('captured argument')
    }

    def 'test java fixture capturing an allowlisted type is accepted'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then:
        violationsOf(r, 'capturingAllowlistedType').isEmpty()
    }

    def 'test java fixture capturing lambda passed to invoke all is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then:
        violationsOf(r, 'capturingLambdaPassedToInvokeAll').contains('invokeAll@2')
    }

    def 'test java fixture capturing lambda passed to the invoke all overload is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then: 'the two-arg overload puts the crossing function at position 1, not the fallback'
        violationsOf(r, 'capturingLambdaPassedToInvokeAllOverload').contains('invokeAll@1')
    }

    def 'test java fixture method reference stored in a local then passed is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then:
        violationsOf(r, 'methodRefStoredInLocalThenPassed').contains('invoke@2')
    }

    def 'test java fixture lambda stored in a local across a branch merge is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then:
        violationsOf(r, 'lambdaStoredInLocalAcrossBranchMerge').contains('invoke@2')
    }

    def 'test java fixture string concat indy in the same method is accepted'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then:
        violationsOf(r, 'stringConcatIndyInSameMethod').isEmpty()
    }

    def 'test do sth in slots aggregator position is exempt'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then: 'position 0 (the per-slot function) is checked'
        violationsOf(r, 'doSthInSlotsPerSlotFunction').contains('doSthInSlots@0')
        and: 'position 1 (the aggregator) is exempt'
        violationsOf(r, 'doSthInSlotsAggregatorExempt').isEmpty()
    }

    def 'test java fixture plain function value is not a hand off'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then:
        violationsOf(r, 'plainFunctionValueIsNotAHandOff').isEmpty()
    }

    def 'test java fixture lambda behind a checkcast is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then: 'CHECKCAST must keep the lambda attribution of the value it pops'
        violationsOf(r, 'capturingLambdaBehindCheckcast').contains('invoke@2')
        and: 'and the non-capturing twin stays clean'
        violationsOf(r, 'nonCapturingLambdaBehindCheckcast').isEmpty()
    }

    def 'test java fixture stack model stays in sync across int insns and wide array stores'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then: 'a drifted model must not cost the attribution'
        violationsOf(r, 'capturingLambdaAfterDastoreAndLastore').contains('invoke@2')
        violationsOf(r, 'capturingLambdaAfterBipushAndSipush').contains('invoke@2')
        violationsOf(r, 'nonCapturingLambdaAfterBipushAndSipush').isEmpty()
        and: 'and it must not poison any fixture method'
        SlotHubCaptureCheck.LAST_POISONED.findAll { it.startsWith(FIXTURE) }.isEmpty()
        SlotHubCaptureCheck.LAST_NON_CONVERGED.findAll { it.startsWith(FIXTURE) }.isEmpty()
    }

    def 'test java fixture stack model stays in sync across dup2 x1 and wide conversions'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(CLASS_ROOTS, [FIXTURE], FIXTURE_OWNER)
        then: 'DUP2_X1 (form 2) pops 3 and pushes 5; L2D / D2L are depth-neutral'
        violationsOf(r, 'capturingLambdaAfterDup2X1').contains('invoke@2')
        violationsOf(r, 'capturingLambdaAfterL2dAndD2l').contains('invoke@2')
        violationsOf(r, 'nonCapturingLambdaAfterDup2X1').isEmpty()
        and:
        SlotHubCaptureCheck.LAST_POISONED.findAll { it.startsWith(FIXTURE) }.isEmpty()
    }

    def 'test no method in the tree poisons or fails to converge'() {
        when:
        SlotHubCaptureCheck.scanClasses(
                [Paths.get('build/classes/java/main'), Paths.get('build/classes/groovy/main')], [], [])
        then: 'a poisoned method silently returns Val.EMPTY, so every hand-off after the poison point is invisible'
        SlotHubCaptureCheck.LAST_POISONED.isEmpty()
        SlotHubCaptureCheck.LAST_NON_CONVERGED.isEmpty()
    }

    def 'test inherited fields and methods are kept in separate sets'() {
        when:
        def inherited = SlotHubCaptureCheck.inheritedMembers()
        then: 'snowFlake / localPersist are BaseCommand instance fields'
        inherited.fields().contains('snowFlake')
        inherited.fields().contains('localPersist')
        inherited.fields().contains('dictMap')
        and: 'servicesSnapshot is an instance method'
        inherited.methods().contains('servicesSnapshot')
        and: 'and neither set leaks into the other'
        !inherited.fields().contains('servicesSnapshot')
        !inherited.methods().contains('snowFlake')
        !inherited.methods().contains('localPersist')
    }

    def 'test the scan tells an inherited method apart from an inherited field'() {
        given: 'a closure that names an inherited METHOD without calling it, so it stays a VariableExpression'
        def dir = Files.createTempDirectory('slothub-capture-method-name')
        Files.writeString(dir.resolve('MethodNameCommand.groovy'), '''
package io.velo

import io.velo.persist.OneSlot

class MethodNameCommand extends BaseCommand {
    void handOff(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), { ctx -> servicesSnapshot } as ShardFn)
    }
}
''')
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(dir, [], false)
        then: 'a merged field/method set would mislabel it as a field'
        violationsOf(r, 'handOff').contains('invoke@2')
        r.r1.find { it.method() == 'handOff' }.reason().contains('enclosing method servicesSnapshot')
        cleanup:
        dir.toFile().deleteDir()
    }

    def 'test the inherited member rule is scoped to base command subclasses'() {
        given: 'a Groovy class that does not extend BaseCommand yet names one of its members'
        def dir = Files.createTempDirectory('slothub-capture-not-a-command')
        Files.writeString(dir.resolve('NotACommand.groovy'), '''
package io.velo

import io.velo.persist.OneSlot

class NotACommand {
    void handOff(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), { ctx -> snowFlake } as ShardFn)
    }
}
''')
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(dir, [], false)
        then: 'snowFlake is not a member of this class, so applying the inherited set here is a false positive'
        r.r1.isEmpty()
        cleanup:
        dir.toFile().deleteDir()
    }

    def 'test the superclass chain walk decides the inherited member rule'() {
        given: 'three hand-off closures naming an inherited BaseCommand field, in classes with different superclasses'
        def dir = Files.createTempDirectory('slothub-capture-chain')
        Files.writeString(dir.resolve('Chain.groovy'), '''
package io.velo

import io.velo.persist.OneSlot

class ReachesObject extends java.util.ArrayList {
    void handOffReachesObject(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), { ctx -> snowFlake } as ShardFn)
    }
}

class UnknownDottedSuper extends com.example.NotOnTheClasspath {
    void handOffUnknownDotted(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), { ctx -> snowFlake } as ShardFn)
    }
}

class UnknownSimpleSuper extends NotOnTheClasspathEither {
    void handOffUnknownSimple(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), { ctx -> snowFlake } as ShardFn)
    }
}
''')
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(dir, [], false)
        then: 'a chain that reaches Object without a hand-off owner must NOT get the inherited set'
        violationsOf(r, 'handOffReachesObject').isEmpty()
        and: 'an undecidable chain applies the rule rather than silently assuming "not a BaseCommand"'
        violationsOf(r, 'handOffUnknownDotted').contains('invoke@2')
        violationsOf(r, 'handOffUnknownSimple').contains('invoke@2')
        cleanup:
        dir.toFile().deleteDir()
    }

    def 'test a failed semantic analysis pass is recorded and falls back to the parsed ast'() {
        given: 'a source whose import cannot be resolved, so the semantic-analysis pass fails'
        def dir = Files.createTempDirectory('slothub-capture-no-resolve')
        Files.writeString(dir.resolve('NoResolve.groovy'), '''
package io.velo

import com.example.NotOnTheClasspath
import io.velo.persist.OneSlot

class NoResolve extends BaseCommand {
    void handOff(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), { ctx -> snowFlake } as ShardFn)
    }
}
''')
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(dir, [], true)
        then: 'the degraded path is visible instead of silent'
        SlotHubCaptureCheck.LAST_GROOVY_RESOLVE_FALLBACKS.contains('NoResolve.groovy')
        and: 'and the parsed-only AST still finds the capture'
        violationsOf(r, 'handOff').contains('invoke@2')
        cleanup:
        dir.toFile().deleteDir()
    }

    def 'test a missing class resource fails loudly'() {
        when:
        def cn = SlotHubCaptureCheck.readClassOrFail('io/velo/BaseCommand')
        then:
        cn.name == 'io/velo/BaseCommand'
        when:
        SlotHubCaptureCheck.readClassOrFail('io/velo/NoSuchClassAtAll')
        then: 'a degraded inherited-member set would silently report a real capture as clean'
        thrown(IllegalStateException)
    }

    def 'test a groovy parse error fails loudly'() {
        given: 'a source file the parser cannot handle'
        def dir = Files.createTempDirectory('slothub-capture-broken')
        Files.writeString(dir.resolve('Broken.groovy'), 'class Broken { void m( { }')
        when:
        SlotHubCaptureCheck.scanGroovySources(dir, [], false)
        then: 'skipping it would drop every hand-off closure it contains from the R1 result'
        thrown(IllegalStateException)
        cleanup:
        dir.toFile().deleteDir()
    }

    def 'test each groovy file is parsed exactly once'() {
        given:
        def src = Paths.get('src/test/groovy')
        def file = ['SlotHubCaptureGroovyFixture.groovy']
        when: 'the resolved path is used'
        SlotHubCaptureCheck.scanGroovySources(src, file, true)
        then: 'PARSE_COUNT is reset per scan and the CompilationUnit is the only parse when semantic analysis succeeds'
        SlotHubCaptureCheck.PARSE_COUNT.get() == 1
        and: 'and no file had to fall back to the parsed-only AST'
        SlotHubCaptureCheck.LAST_GROOVY_RESOLVE_FALLBACKS.isEmpty()
        when: 'the parsed-only path is pinned'
        SlotHubCaptureCheck.scanGroovySources(src, file, false)
        then: 'PARSE_COUNT resets again and counts 1 parse'
        SlotHubCaptureCheck.PARSE_COUNT.get() == 1
    }

    def 'test groovy resolve fallback counts both parses and run prints fallbacks across roots'() {
        given: 'two groovy roots whose files fail semantic analysis and fall back to parseOnly'
        def dir1 = Files.createTempDirectory('slothub-fallback-1')
        def dir2 = Files.createTempDirectory('slothub-fallback-2')
        def emptyDir = Files.createTempDirectory('slothub-fallback-empty')
        Files.writeString(dir1.resolve('FallbackA.groovy'), '''
import com.example.DoesNotExistA
class FallbackA {
    void ok() {}
}
''')
        Files.writeString(dir2.resolve('FallbackB.groovy'), '''
import com.example.DoesNotExistB
class FallbackB {
    void ok() {}
}
''')

        when: 'scanning one root with resolve=true'
        SlotHubCaptureCheck.scanGroovySources(dir1, [], true)

        then: 'the fallback is recorded and both parse passes (CompilationUnit + parseOnly) are counted'
        SlotHubCaptureCheck.LAST_GROOVY_RESOLVE_FALLBACKS == (['FallbackA.groovy'] as Set)
        SlotHubCaptureCheck.PARSE_COUNT.get() == 2

        when: 'running the CLI across both --groovy-src roots'
        def out = new ByteArrayOutputStream()
        int code = SlotHubCaptureCheck.run([
                '--no-color',
                '--class-root', emptyDir.toString(),
                '--groovy-src', dir1.toString(),
                '--groovy-src', dir2.toString(),
                '--source-root', emptyDir.toString()
        ] as String[], new PrintStream(out))
        def text = out.toString()

        then: 'run prints the accumulated fallbacks from both roots and tracks total parses for the run'
        code == 0
        SlotHubCaptureCheck.LAST_GROOVY_RESOLVE_FALLBACKS == (['FallbackA.groovy', 'FallbackB.groovy'] as Set)
        SlotHubCaptureCheck.PARSE_COUNT.get() == 4
        text.contains('groovy resolve fallbacks: 2')
        text.contains('FallbackA.groovy')
        text.contains('FallbackB.groovy')

        cleanup:
        dir1.toFile().deleteDir()
        dir2.toFile().deleteDir()
        emptyDir.toFile().deleteDir()
    }

    def 'test an operand stack underflow fails the method closed'() {
        given: 'a hand-off call whose arguments were never pushed onto the modelled stack'
        def dir = writeAsmClass('underflow', { MethodVisitor mv ->
            mv.visitInvokeDynamicInsn('get', '()Lio/velo/ShardFn;', lambdaBsm(),
                    Type.getMethodType('()V'), staticImpl(), Type.getMethodType('()V'))
            mv.visitMethodInsn(Opcodes.INVOKESTATIC, 'io/velo/SlotHub', 'invoke',
                    '(SLio/velo/ShardServices;Lio/velo/ShardFn;)Lio/activej/promise/Promise;', false)
            mv.visitInsn(Opcodes.POP)
            mv.visitInsn(Opcodes.RETURN)
        })
        when:
        SlotHubCaptureCheck.scanClasses([dir], [ASM_FQCN], [])
        then: 'the model stopped tracking the method, so reporting it clean would be a lie'
        SlotHubCaptureCheck.LAST_POISONED.contains(ASM_FQCN + '#underflow')
        cleanup:
        dir.toFile().deleteDir()
    }

    def 'test dup x2 form 1 keeps the middle slot lambda attribution'() {
        given: 'JVMS 6.5 dup_x2 form 1: ..., value3, value2, value1 -> ..., value1, value3, value2, value1'
        def dir = writeAsmClass('dupX2MiddleSlot', { MethodVisitor mv ->
            mv.visitInsn(Opcodes.ACONST_NULL)
            mv.visitInsn(Opcodes.ACONST_NULL)
            mv.visitInvokeDynamicInsn('get', '(Lio/velo/BaseCommand;)Lio/velo/ShardFn;', lambdaBsm(),
                    Type.getMethodType('()V'), staticImpl(), Type.getMethodType('()V'))
            mv.visitInsn(Opcodes.ACONST_NULL)
            mv.visitInsn(Opcodes.DUP_X2)
            mv.visitVarInsn(Opcodes.ASTORE, 5)
            mv.visitVarInsn(Opcodes.ASTORE, 6)
            mv.visitVarInsn(Opcodes.ASTORE, 7)
            mv.visitVarInsn(Opcodes.ASTORE, 8)
            mv.visitInsn(Opcodes.ICONST_0)
            mv.visitInsn(Opcodes.ACONST_NULL)
            mv.visitVarInsn(Opcodes.ALOAD, 6)
            mv.visitMethodInsn(Opcodes.INVOKESTATIC, 'io/velo/SlotHub', 'invoke',
                    '(SLio/velo/ShardServices;Lio/velo/ShardFn;)Lio/activej/promise/Promise;', false)
            mv.visitInsn(Opcodes.POP)
            mv.visitInsn(Opcodes.RETURN)
        })
        when:
        def r = SlotHubCaptureCheck.scanClasses([dir], [ASM_FQCN], [])
        then: 'local 6 holds the middle slot, so the captured-argument violation must survive the DUP_X2'
        violationsOf(r, 'dupX2MiddleSlot').contains('invoke@2')
        and: 'and the 1-slot model must not poison the method'
        !SlotHubCaptureCheck.LAST_POISONED.contains(ASM_FQCN + '#dupX2MiddleSlot')
        cleanup:
        dir.toFile().deleteDir()
    }

    def 'test a non static impl handle at the invoke all overload crossing position is rejected'() {
        given: 'the two-arg invokeAll overload takes the fallback at position 0, so the crossing function is at position 1'
        def dir = writeAsmClass('invokeAllOverloadNonStaticImpl', { MethodVisitor mv ->
            mv.visitInsn(Opcodes.ACONST_NULL)
            mv.visitInvokeDynamicInsn('get', '()Lio/velo/ShardFn;', lambdaBsm(),
                    Type.getMethodType('()V'),
                    new Handle(Opcodes.H_INVOKESPECIAL, 'io/velo/BaseCommand', 'getSlotNumber', '()I', false),
                    Type.getMethodType('()V'))
            mv.visitMethodInsn(Opcodes.INVOKESTATIC, 'io/velo/SlotHub', 'invokeAll',
                    '(Lio/velo/ShardServices;Lio/velo/ShardFn;)Lio/activej/promise/Promise;', false)
            mv.visitInsn(Opcodes.POP)
            mv.visitInsn(Opcodes.RETURN)
        })
        when:
        def r = SlotHubCaptureCheck.scanClasses([dir], [ASM_FQCN], [])
        then: 'no captured arguments, so only clause 1 can fire — position 1 must not be treated as the fallback'
        violationsOf(r, 'invokeAllOverloadNonStaticImpl').contains('invokeAll@1')
        and: 'and the stack model stays in sync'
        !SlotHubCaptureCheck.LAST_POISONED.contains(ASM_FQCN + '#invokeAllOverloadNonStaticImpl')
        cleanup:
        dir.toFile().deleteDir()
    }

    def 'test groovy fixture closure inside supplier ex of is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'])
        then:
        violationsOf(r, 'closureInsideSupplierExOf').contains('invoke@2')
        violationsOf(r, 'closureInsideRunnableExOf').contains('invoke@2')
    }

    def 'test groovy fixture closure referencing a local closure variable is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'])
        then:
        violationsOf(r, 'closureReferencingALocalClosureVariable').contains('invoke@2')
    }

    def 'test groovy fixture closure cast to shard fn is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'])
        then:
        violationsOf(r, 'closureCastToShardFn').contains('invoke@2')
        and: 'the two accepted Groovy shapes stay clean'
        violationsOf(r, 'closureCapturingOnlyLocals').isEmpty()
        violationsOf(r, 'closureReferencingAnAllowlistedMember').isEmpty()
    }

    def 'test groovy fixture closure calling an inherited base command method is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'])
        then: 'servicesSnapshot() is declared on BaseCommand, not on the fixture'
        violationsOf(r, 'closureCallingAnInheritedMethod').contains('invoke@2')
        and: 'so is the snowFlake field'
        violationsOf(r, 'closureReadingAnInheritedField').contains('invoke@2')
    }

    def 'test groovy fixture closure calling a local closure that touches an inherited member is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'])
        then: 'the local closure is invoked inside the ShardFn body, so its body must be followed'
        violationsOf(r, 'closureCallingALocalClosureThatTouchesAnInheritedMember').contains('invoke@2')
        and: 'a bare this inside a ShardFn body is a capture too'
        violationsOf(r, 'closureReferencingBareThis').contains('invoke@2')
    }

    def 'test groovy fixture accepted shapes stay clean under the stronger scan'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'])
        then:
        violationsOf(r, 'closureUsingOnlyTheContextAndALocal').isEmpty()
        violationsOf(r, 'closureReferencingAStaticMember').isEmpty()
        violationsOf(r, 'closureCapturingOnlyLocals').isEmpty()
        violationsOf(r, 'closureReferencingAnAllowlistedMember').isEmpty()
        violationsOf(r, 'closurePassingAnAllowlistedMemberAsAnArgument').isEmpty()
    }

    def 'test groovy fixture method call on an enclosing instance field is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'])
        then: 'nextId / incRaw are declared on the field type, not on the enclosing class'
        violationsOf(r, 'closureCallingAMethodOnAnInheritedField').contains('invoke@2')
        violationsOf(r, 'closureCallingAMethodOnAnInheritedCompressStats').contains('invoke@2')
        and: 'an allowlisted property name must not hide the enclosing field receiver'
        violationsOf(r, 'closureReadingAnAllowlistedPropertyOfAnEnclosingField').contains('invoke@2')
        violationsOf(r, 'closureReadingAPropertyOfThis').contains('invoke@2')
        violationsOf(r, 'closureCallingAnEnclosingMethodNameOnAnEnclosingField').contains('invoke@2')
    }

    def 'test enclosing field receiver reports the field name rather than a colliding method name'() {
        when: 'scanning the fixture on both the resolved and parsed-only paths'
        def resolved = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'], true)
        def parsedOnly = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'], false)

        then: 'sampleToTrainList.get(0) reports enclosing field sampleToTrainList, never enclosing method get'
        def rReason = resolved.r1.find { it.method() == 'closureCallingAnEnclosingMethodNameOnAnEnclosingField' }.reason()
        rReason.contains('enclosing field sampleToTrainList')
        !rReason.contains('enclosing method get')

        def pReason = parsedOnly.r1.find { it.method() == 'closureCallingAnEnclosingMethodNameOnAnEnclosingField' }.reason()
        pReason.contains('enclosing field sampleToTrainList')
        !pReason.contains('enclosing method get')

        and: 'holder.log reports enclosing field holder on both paths'
        resolved.r1.find { it.method() == 'closureReadingAnAllowlistedPropertyOfAnEnclosingField' }.reason()
                .contains('enclosing field holder')
        parsedOnly.r1.find { it.method() == 'closureReadingAnAllowlistedPropertyOfAnEnclosingField' }.reason()
                .contains('enclosing field holder')
    }

    def 'test groovy fixture object method call on this is rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'])
        then: 'toString is not declared on the enclosing class, but this still crosses the boundary'
        violationsOf(r, 'closureCallingAnObjectMethodOnThis').contains('invoke@2')
    }

    def 'test groovy fixture base command instance singleton fields are rejected'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'])
        then: 'localPersist / dictMap are BaseCommand INSTANCE fields, so reading them dereferences the enclosing instance'
        violationsOf(r, 'closureReadingAnInstanceSingletonField').contains('invoke@2')
        violationsOf(r, 'closureCallingAMethodOnAnInstanceSingletonField').contains('invoke@2')
        violationsOf(r, 'closureCallingAMethodOnAnInstanceDictMapField').contains('invoke@2')
        and: 'and the reason names the enclosing field, not the method'
        r.r1.find { it.method() == 'closureCallingAMethodOnAnInstanceSingletonField' }.reason()
                .contains('localPersist')
        r.r1.find { it.method() == 'closureCallingAMethodOnAnInstanceDictMapField' }.reason()
                .contains('dictMap')
    }

    def 'test groovy fixture method call on a non enclosing receiver stays clean'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'])
        then: 'the worker-owned service arrives as a ShardContext component, not as an enclosing field'
        violationsOf(r, 'closureCallingAMethodOnTheContextService').isEmpty()
        and: 'a property of the one remaining allowlisted static member is not a capture either'
        violationsOf(r, 'closureReadingAPropertyOfAnAllowlistedMember').isEmpty()
    }

    def 'test the parsed only groovy fallback detects the same captures'() {
        given: 'the standalone ratchet classpath cannot resolve every import, so it scans the parsed AST'
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('src/test/groovy'),
                ['SlotHubCaptureGroovyFixture.groovy'], false)
        then:
        violationsOf(r, 'closureCallingAnInheritedMethod').contains('invoke@2')
        violationsOf(r, 'closureReadingAnInheritedField').contains('invoke@2')
        violationsOf(r, 'closureCallingALocalClosureThatTouchesAnInheritedMember').contains('invoke@2')
        violationsOf(r, 'closureReferencingBareThis').contains('invoke@2')
        violationsOf(r, 'closureCallingAMethodOnAnInheritedField').contains('invoke@2')
        violationsOf(r, 'closureCallingAMethodOnAnInheritedCompressStats').contains('invoke@2')
        violationsOf(r, 'closureCallingAnObjectMethodOnThis').contains('invoke@2')
        violationsOf(r, 'closureReadingAnAllowlistedPropertyOfAnEnclosingField').contains('invoke@2')
        violationsOf(r, 'closureReadingAPropertyOfThis').contains('invoke@2')
        violationsOf(r, 'closureCallingAnEnclosingMethodNameOnAnEnclosingField').contains('invoke@2')
        violationsOf(r, 'closureReadingAnInstanceSingletonField').contains('invoke@2')
        violationsOf(r, 'closureCallingAMethodOnAnInstanceSingletonField').contains('invoke@2')
        violationsOf(r, 'closureCallingAMethodOnAnInstanceDictMapField').contains('invoke@2')
        and: 'and it accepts the same clean shapes'
        violationsOf(r, 'closureUsingOnlyTheContextAndALocal').isEmpty()
        violationsOf(r, 'closureReferencingAStaticMember').isEmpty()
        violationsOf(r, 'closureCapturingOnlyLocals').isEmpty()
        violationsOf(r, 'closureReferencingAnAllowlistedMember').isEmpty()
        violationsOf(r, 'closureCallingAMethodOnTheContextService').isEmpty()
        violationsOf(r, 'closureReadingAPropertyOfAnAllowlistedMember').isEmpty()
    }

    def 'test the parsed only groovy fallback keeps the dyn tree clean'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('dyn/src'), [], false)
        then:
        r.r1.isEmpty()
    }

    /** R2 count for one source file, matched by path suffix. */
    static int r2Of(SlotHubCaptureCheck.Report r, String suffix) {
        r.r2ByFile.findAll { k, v -> k.endsWith(suffix) }.values().sum() ?: 0
    }

    def 'test no do sth in slots call site remains'() {
        when:
        def r = SlotHubCaptureCheck.scanHelperCalls(Paths.get('src/main'), Paths.get('dyn/src'))
        then: 'residual R2 per file after Task 4 — not zero (FGroup reached 0 in Task 6, which took :123 / :177)'
        r2Of(r, 'command/DGroup.java') == 0   // 1 after Task 4; Task 8 took :314
        r2Of(r, 'command/FGroup.java') == 0
        r2Of(r, 'command/IGroup.java') == 0
        r2Of(r, 'command/RGroup.java') == 0   // 7 -> 6 in Task 8 (:442) -> 0 in Task 9 (the six chain hops)
        r2Of(r, 'command/ClusterxCommand.groovy') == 0   // 4 after Task 4; Task 11 migrated :585, :698, :1412, :1489
        r2Of(r, 'command/ManageCommand.groovy') == 0   // 3 after Task 4; Task 11 migrated :610, :690, :1078
        r2Of(r, 'command/InfoCommand.groovy') == 0
    }

    def 'test ingest and random key lambdas no longer capture a base command'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(
                [Paths.get('build/classes/java/main'), Paths.get('build/classes/groovy/main')], [], [])
        r.merge(SlotHubCaptureCheck.scanGroovySources(Paths.get('dyn/src'), []))
        def byFile = r.r1ByFile()
        then: 'residual R1 per file after Task 4'
        (byFile['io.velo.command.IGroup'] ?: 0) == 0
        (byFile['io.velo.command.RGroup'] ?: 0) == 0
        (byFile['io.velo.command.DGroup'] ?: 0) == 0
        (byFile['io.velo.command.FGroup'] ?: 0) == 0
    }

    def 'test batch 1 files use no deprecated hand off helper'() {
        when:
        def r = SlotHubCaptureCheck.scanHelperCalls(Paths.get('src/main'), Paths.get('dyn/src'))
        def bc = SlotHubCaptureCheck.scanClasses(
                [Paths.get('build/classes/java/main'), Paths.get('build/classes/groovy/main')], [], [])
        def byFile = bc.r1ByFile()
        then: 'residual R2 per file after Task 6 — not zero'
        r2Of(r, 'command/AGroup.java') == 0
        r2Of(r, 'command/BGroup.java') == 0   // 9 -> 8 (Task 7) -> 7 (Task 8) -> 0 (Task 9)
        r2Of(r, 'command/BlockingList.java') == 0   // 2 -> 0 in Task 9 (:477, :523)
        r2Of(r, 'command/BlockingZSet.java') == 0   // 1 after Task 6; Task 8 took :386 via the delegate
        r2Of(r, 'DictMap.java') == 0
        r2Of(r, 'command/FGroup.java') == 0
        r2Of(r, 'command/KGroup.java') == 0
        r2Of(r, 'SocketInspector.java') == 0
        and: 'R1 stays 0 for the six files whose only sites were capture-free'
        ['io.velo.command.AGroup', 'io.velo.DictMap', 'io.velo.command.FGroup',
         'io.velo.command.KGroup', 'io.velo.SocketInspector'].every { (byFile[it] ?: 0) == 0 }
        (byFile['io.velo.command.BGroup'] ?: 0) == 0
        and: 'BlockingList / BlockingZSet keep their Task 9 capturing sites (:477, :523 / :384) — not 0 yet'
        (byFile['io.velo.command.BlockingList'] ?: 0) == 0
        (byFile['io.velo.command.BlockingZSet'] ?: 0) == 0
    }

    def 'test batch 2 read fan outs capture no base command'() {
        when:
        def r = SlotHubCaptureCheck.scanHelperCalls(Paths.get('src/main'), Paths.get('dyn/src'))
        def bc = SlotHubCaptureCheck.scanClasses(
                [Paths.get('build/classes/java/main'), Paths.get('build/classes/groovy/main')], [], [])
        def byFile = bc.r1ByFile()
        then: 'residual R2 per file after Task 7 — all migrated by Task 8 except BGroup'
        r2Of(r, 'command/BGroup.java') == 0
        r2Of(r, 'command/EGroup.java') == 0
        r2Of(r, 'command/LGroup.java') == 0
        r2Of(r, 'command/MGroup.java') == 0
        r2Of(r, 'command/PGroup.java') == 0
        r2Of(r, 'command/SGroup.java') == 0
        r2Of(r, 'command/ZGroup.java') == 0
        and: 'the residual R1 sites are BGroup 7 (Task 9)'
        (byFile['io.velo.command.BGroup'] ?: 0) == 0
        (byFile['io.velo.command.EGroup'] ?: 0) == 0
        (byFile['io.velo.command.LGroup'] ?: 0) == 0
        (byFile['io.velo.command.MGroup'] ?: 0) == 0
        (byFile['io.velo.command.PGroup'] ?: 0) == 0
        (byFile['io.velo.command.SGroup'] ?: 0) == 0
        (byFile['io.velo.command.ZGroup'] ?: 0) == 0
    }

    def 'test batch 3 write fan outs capture no base command'() {
        when:
        def r = SlotHubCaptureCheck.scanHelperCalls(Paths.get('src/main'), Paths.get('dyn/src'))
        def bc = SlotHubCaptureCheck.scanClasses(
                [Paths.get('build/classes/java/main'), Paths.get('build/classes/groovy/main')], [], [])
        def byFile = bc.r1ByFile()
        then: 'residual R2 per file after Task 8 — not zero'
        r2Of(r, 'command/BGroup.java') == 0
        r2Of(r, 'command/BlockingZSet.java') == 0
        r2Of(r, 'command/CGroup.java') == 0
        r2Of(r, 'command/DGroup.java') == 0
        r2Of(r, 'command/GGroup.java') == 0
        r2Of(r, 'command/MGroup.java') == 0
        r2Of(r, 'command/PGroup.java') == 0
        r2Of(r, 'command/RGroup.java') == 0   // 7 -> 6 in Task 8 (:442) -> 0 in Task 9 (six chain hops)
        r2Of(r, 'command/SGroup.java') == 0
        r2Of(r, 'command/ZGroup.java') == 0
        and: 'the residual R1 sites are Task 9 chains: BGroup 7, RGroup 6'
        (byFile['io.velo.command.BGroup'] ?: 0) == 0
        (byFile['io.velo.command.RGroup'] ?: 0) == 0
        (byFile['io.velo.command.BlockingZSet'] ?: 0) == 0
        ['io.velo.command.CGroup', 'io.velo.command.DGroup', 'io.velo.command.GGroup',
         'io.velo.command.MGroup', 'io.velo.command.PGroup', 'io.velo.command.SGroup',
         'io.velo.command.ZGroup'].every { (byFile[it] ?: 0) == 0 }
    }

    def 'test batch 4 blocking sites capture no base command'() {
        when:
        def r = SlotHubCaptureCheck.scanHelperCalls(Paths.get('src/main'), Paths.get('dyn/src'))
        def bc = SlotHubCaptureCheck.scanClasses(
                [Paths.get('build/classes/java/main'), Paths.get('build/classes/groovy/main')], [], [])
        def byFile = bc.r1ByFile()
        then: 'these four files really do reach zero at Task 9'
        r2Of(r, 'command/BGroup.java') == 0
        r2Of(r, 'command/BlockingList.java') == 0
        r2Of(r, 'command/BlockingZSet.java') == 0
        r2Of(r, 'command/RGroup.java') == 0
        and: 'and their R1 is zero too'
        ['io.velo.command.BGroup', 'io.velo.command.BlockingList',
         'io.velo.command.BlockingZSet', 'io.velo.command.RGroup'].every { (byFile[it] ?: 0) == 0 }
    }

    def 'test load rdb listener captures no base command'() {
        when:
        def r = SlotHubCaptureCheck.scanHelperCalls(Paths.get('src/main'), Paths.get('dyn/src'))
        def bc = SlotHubCaptureCheck.scanClasses(
                [Paths.get('build/classes/java/main'), Paths.get('build/classes/groovy/main')], [], [])
        then: 'this file genuinely reaches zero at Task 10'
        r2Of(r, 'command/MyRDBVisitorEventListener.java') == 0
        (bc.r1ByFile()['io.velo.command.MyRDBVisitorEventListener'] ?: 0) == 0
    }

    def 'test dyn sources use no deprecated hand off helper'() {
        when:
        def r = SlotHubCaptureCheck.scanHelperCalls(Paths.get('dyn/src'))
        then:
        r2Of(r, 'command/ClusterxCommand.groovy') == 0
        r2Of(r, 'command/ManageCommand.groovy') == 0
        r2Of(r, 'command/InfoCommand.groovy') == 0
    }

    def 'test cluster set slot closures capture no enclosing member'() {
        when:
        def r = SlotHubCaptureCheck.scanGroovySources(Paths.get('dyn/src'), [])
        then: 'not red — the Groovy R1 baseline is already 0 and must stay 0'
        r.r1.findAll { it.fqcn().endsWith('ClusterxCommand.groovy') }.isEmpty()
        r.r1.findAll { it.fqcn().endsWith('ManageCommand.groovy') }.isEmpty()
    }

    def 'test baseline r1 count for all sources'() {
        when:
        def r = SlotHubCaptureCheck.scanClasses(
                [Paths.get('build/classes/java/main'), Paths.get('build/classes/groovy/main')], [], [])
        r.merge(SlotHubCaptureCheck.scanGroovySources(Paths.get('dyn/src'), []))
        then:
        r.r1.size() == 0
        r.r1ByFile() == [:]
    }

    def 'test run reports both rules clean and exits zero'() {
        given:
        def out = new ByteArrayOutputStream()
        when:
        int code = SlotHubCaptureCheck.run(['--no-color'] as String[], new PrintStream(out))
        then: 'Task 12 reached the exit criterion: R1 == 0 and R2 == 0'
        code == 0
        out.toString().contains('R1: 0')
        out.toString().contains('R2: 0')
        out.toString().contains('poisoned methods: 0')
        out.toString().contains('non-converged methods: 0')
        out.toString().contains('groovy resolve fallbacks: 0')
    }

    def 'test a poisoned or non converged method fails the check closed'() {
        given: 'a clean report and the two method sets the exit code depends on'
        def clean = new SlotHubCaptureCheck.Report()
        when:
        def ok = SlotHubCaptureCheck.exitCode(clean, [] as Set, [] as Set)
        def poisoned = SlotHubCaptureCheck.exitCode(clean, ['io.velo.Fake#poisoned'] as Set, [] as Set)
        def nonConverged = SlotHubCaptureCheck.exitCode(clean, [] as Set, ['io.velo.Fake#slow'] as Set)
        def r1 = new SlotHubCaptureCheck.Report()
        r1.r1.add(new SlotHubCaptureCheck.Violation('io.velo.Fake', 'm', 'invoke', 2, 'x'))
        def withR1 = SlotHubCaptureCheck.exitCode(r1, [] as Set, [] as Set)
        then: 'a method the model stopped tracking must never report clean'
        ok == 0
        poisoned == 1
        nonConverged == 1
        withR1 == 1
    }

    def 'test baseline r2 count for all sources'() {
        when:
        def r = SlotHubCaptureCheck.scanHelperCalls(Paths.get('src/main'), Paths.get('dyn/src'))
        then:
        r.r2() == 0
        !r.r2ByFile.keySet().any { it.contains('persist/index/') }
    }

    def 'test an unmodelled opcode poisons the method instead of reporting clean'() {
        given: 'a hand-off method carrying one opcode the model deliberately leaves unhandled'
        def cn = new ClassNode()
        cn.name = ASM_FQCN.replace('.', '/')
        cn.access = Opcodes.ACC_PUBLIC
        cn.superName = 'java/lang/Object'
        def mn = new MethodNode(Opcodes.ACC_PUBLIC | Opcodes.ACC_STATIC, 'unmodelledOpcode', '()V', null, null)
        mn.maxStack = 8
        mn.maxLocals = 16
        mn.instructions.add(new InsnNode(Opcodes.ICONST_0))
        mn.instructions.add(new InsnNode(Opcodes.ACONST_NULL))
        mn.instructions.add(new InvokeDynamicInsnNode('get', '()Lio/velo/ShardFn;', lambdaBsm(),
                Type.getMethodType('()V'), staticImpl(), Type.getMethodType('()V')))
        unmodelled.call(mn)
        mn.instructions.add(new MethodInsnNode(Opcodes.INVOKESTATIC, 'io/velo/SlotHub', 'invoke',
                '(SLio/velo/ShardServices;Lio/velo/ShardFn;)Lio/activej/promise/Promise;', false))
        mn.instructions.add(new InsnNode(Opcodes.POP))
        mn.instructions.add(new InsnNode(Opcodes.RETURN))
        cn.methods.add(mn)

        when:
        def r = SlotHubCaptureCheck.scanMethodForTest(cn, mn, [])

        then: 'the model stopped tracking the method, so reporting it clean would be a lie'
        SlotHubCaptureCheck.LAST_POISONED.contains(ASM_FQCN + '#unmodelledOpcode')
        SlotHubCaptureCheck.exitCode(r, SlotHubCaptureCheck.LAST_POISONED,
                SlotHubCaptureCheck.LAST_NON_CONVERGED) == 1

        where: 'every node type whose default branch used to fall through silently'
        nodeType    | unmodelled
        'InsnNode'  | { MethodNode m -> m.instructions.add(new InsnNode(0xCA)) }
        'TypeInsn'  | { MethodNode m -> m.instructions.add(new TypeInsnNode(0xCA, 'java/lang/String')) }
        'FieldInsn' | { MethodNode m ->
            m.instructions.add(new FieldInsnNode(0xCA, 'io/velo/BaseCommand', 'f', 'I'))
        }
        'IntInsn'   | { MethodNode m -> m.instructions.add(new IntInsnNode(0xCA, 1)) }
        'JumpInsn'  | { MethodNode m ->
            def label = new LabelNode()
            m.instructions.add(new JumpInsnNode(0xCA, label))
            m.instructions.add(label)
        }
    }

    def 'test ret and jsr are modelled and do not poison the method'() {
        given: 'a hand-off method that uses the two legacy subroutine opcodes'
        def dir = writeAsmClass('retAndJsr', { MethodVisitor mv ->
            def subroutine = new Label()
            mv.visitInsn(Opcodes.ICONST_0)
            mv.visitInsn(Opcodes.ACONST_NULL)
            mv.visitInvokeDynamicInsn('get', '()Lio/velo/ShardFn;', lambdaBsm(),
                    Type.getMethodType('()V'), staticImpl(), Type.getMethodType('()V'))
            mv.visitJumpInsn(Opcodes.JSR, subroutine)
            mv.visitVarInsn(Opcodes.ASTORE, 1)
            mv.visitMethodInsn(Opcodes.INVOKESTATIC, 'io/velo/SlotHub', 'invoke',
                    '(SLio/velo/ShardServices;Lio/velo/ShardFn;)Lio/activej/promise/Promise;', false)
            mv.visitInsn(Opcodes.POP)
            mv.visitLabel(subroutine)
            mv.visitVarInsn(Opcodes.RET, 1)
            mv.visitInsn(Opcodes.RETURN)
        })

        when:
        SlotHubCaptureCheck.scanClasses([dir], [ASM_FQCN], [])

        then: 'JSR pushes the return address and RET is stack neutral, so the frame stays in sync'
        !SlotHubCaptureCheck.LAST_POISONED.contains(ASM_FQCN + '#retAndJsr')
        !SlotHubCaptureCheck.LAST_NON_CONVERGED.contains(ASM_FQCN + '#retAndJsr')

        cleanup:
        dir.toFile().deleteDir()
    }

    def 'test a goto does not poison the method'() {
        given: 'a hand-off method with a loop and a GOTO'
        def dir = writeAsmClass('gotoHandOff', { MethodVisitor mv ->
            def loop = new Label()
            mv.visitInsn(Opcodes.ICONST_0)
            mv.visitLabel(loop)
            mv.visitInsn(Opcodes.ACONST_NULL)
            mv.visitInvokeDynamicInsn('get', '()Lio/velo/ShardFn;', lambdaBsm(),
                    Type.getMethodType('()V'), staticImpl(), Type.getMethodType('()V'))
            mv.visitMethodInsn(Opcodes.INVOKESTATIC, 'io/velo/SlotHub', 'invoke',
                    '(SLio/velo/ShardServices;Lio/velo/ShardFn;)Lio/activej/promise/Promise;', false)
            mv.visitInsn(Opcodes.POP)
            mv.visitJumpInsn(Opcodes.GOTO, loop)
            mv.visitInsn(Opcodes.RETURN)
        })

        when:
        SlotHubCaptureCheck.scanClasses([dir], [ASM_FQCN], [])

        then: 'GOTO is stack neutral, so failing closed must not poison it'
        !SlotHubCaptureCheck.LAST_POISONED.contains(ASM_FQCN + '#gotoHandOff')
        !SlotHubCaptureCheck.LAST_NON_CONVERGED.contains(ASM_FQCN + '#gotoHandOff')

        cleanup:
        dir.toFile().deleteDir()
    }

    def 'test the limits line records anonymous shard fn inner classes'() {
        given:
        def emptyDir = Files.createTempDirectory('slothub-capture-limits')
        def out = new ByteArrayOutputStream()

        when:
        SlotHubCaptureCheck.run([
                '--no-color',
                '--class-root', emptyDir.toString(),
                '--groovy-src', emptyDir.toString(),
                '--source-root', emptyDir.toString()
        ] as String[], new PrintStream(out))
        def limits = out.toString().readLines().find { it.startsWith('limits:') }

        then: 'the printed blind spot names the anonymous inner class shape'
        limits.contains('anonymous')
        limits.contains('ShardFn')

        cleanup:
        emptyDir.toFile().deleteDir()
    }

    def 'test an undecidable or cyclic superclass chain is treated as a hand off owner'() {
        given: 'a fabricated class file whose superclass is itself — a cycle no compiler emits'
        def probeDir = Paths.get('build/classes/java/test/io/velo')
        Files.createDirectories(probeDir)
        def probeClass = probeDir.resolve('SlotHubCaptureCycleProbe.class')
        def cw = new ClassWriter(0)
        cw.visit(Opcodes.V17, Opcodes.ACC_PUBLIC, 'io/velo/SlotHubCaptureCycleProbe', null,
                'io/velo/SlotHubCaptureCycleProbe', null)
        cw.visitEnd()
        Files.write(probeClass, cw.toByteArray())

        expect: 'the walk reaches the cycle guard instead of looping forever'
        SlotHubCaptureCheck.extendsHandOffOwnerForTest(new org.codehaus.groovy.ast.ClassNode('pkg.Holder', 0,
                new org.codehaus.groovy.ast.ClassNode('io.velo.SlotHubCaptureCycleProbe', 0, null)))
        and: 'a superclass that is not on the classpath still falls back to the undecidable branch'
        SlotHubCaptureCheck.extendsHandOffOwnerForTest(new org.codehaus.groovy.ast.ClassNode('pkg.Primary', 0,
                new org.codehaus.groovy.ast.ClassNode('com.example.NotOnTheClasspath', 0, null)))

        cleanup:
        Files.deleteIfExists(probeClass)
    }

    def 'test a comment containing a helper call is not counted'() {
        given: 'a source root whose only helper calls live inside comments'
        def dir = Files.createTempDirectory('slothub-capture-r2-comment')
        Files.writeString(dir.resolve('Commented.java'), """package io.velo;

class Commented {
    void m() {
        // oneSlot.asyncCall(() -> {});
        /* oneSlot.asyncRun(() -> {}); */
        oneSlot.doSthInSlots(); // trailing oneSlot.asyncExecute(() -> {});
    }
}
""")

        when:
        def r = SlotHubCaptureCheck.scanHelperCalls(dir)

        then: 'only the real call is counted'
        r.r2() == 1

        cleanup:
        dir.toFile().deleteDir()
    }

    def 'test a for loop records the loop variable and does not suppress enclosing field captures'() {
        given: 'hand-off closures that live inside a for loop'
        def dir = Files.createTempDirectory('slothub-capture-forloop')
        Files.writeString(dir.resolve('ForLoop.groovy'), """
package io.velo

import io.velo.persist.OneSlot

class ForLoopFixture extends BaseCommand {
    ForLoopFixture() {
        super(null, null, null)
    }

    @Override
    ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        return new ArrayList<>()
    }

    @Override
    CommandResult handle() {
        return OKReply.INSTANCE
    }

    private final List<String> items = ['a', 'b']
    private final List<String> enclosingField = ['c']

    void loopVariableIsLocal(OneSlot oneSlot) {
        for (x in items) {
            SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), { ctx -> x } as ShardFn)
        }
    }

    void enclosingFieldCaptureIsStillFlagged(OneSlot oneSlot) {
        for (x in enclosingField) {
            SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), { ctx -> enclosingField } as ShardFn)
        }
    }
}
""")

        when:
        def r = SlotHubCaptureCheck.scanGroovySources(dir, [], false)

        then: 'the loop variable is a local, so referencing it is not a capture'
        violationsOf(r, 'loopVariableIsLocal').isEmpty()
        and: 'but the collection expression is an enclosing field, and capturing it is still R1'
        violationsOf(r, 'enclosingFieldCaptureIsStillFlagged').contains('invoke@2')

        cleanup:
        dir.toFile().deleteDir()
    }
}
