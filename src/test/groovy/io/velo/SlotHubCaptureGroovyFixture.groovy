package io.velo

import java.util.Objects

import io.activej.common.function.RunnableEx
import io.activej.common.function.SupplierEx

import io.velo.persist.OneSlot
import io.velo.reply.CommandResult
import io.velo.reply.OKReply

/**
 * Deliberately-capturing hand-off shapes for the AST half of the R1 capture check.
 * <p>
 * Compiled Groovy never produces a {@code LambdaMetafactory} site, so the bytecode half cannot
 * see these closures; they are scanned as <b>source</b>.
 * <p>
 * Task 12 re-targeted every shape at the real {@code SlotHub.invoke} / {@code ShardFn}, whose crossing
 * function is argument position 2.
 * <p>
 * The class extends {@link BaseCommand} so the inherited-member shapes are real: a declared-members-only
 * scan cannot see {@code servicesSnapshot()} or {@code snowFlake}, which is exactly the blind spot the
 * stronger scan must close.
 */
class SlotHubCaptureGroovyFixture extends BaseCommand {

    SlotHubCaptureGroovyFixture() {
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

    private long helper() {
        return 1L
    }

    private long helperForCtx(ShardContext ctx) {
        return 1L
    }

    /** A process-wide constant: a static member is never a capture of the enclosing instance. */
    static final long STATIC_SEED = 1L

    /** An enclosing instance field whose only property name collides with the Groovy member allowlist. */
    private final PropertyNameHolder holder = new PropertyNameHolder()

    /** Holds a single property named {@code log}, which {@code GROOVY_MEMBER_ALLOWLIST} sanctions. */
    static class PropertyNameHolder {
        public final String log = 'holder-log'
    }

    // ---------- rejected ----------

    /** The closure is wrapped in a MethodCallExpression (SupplierEx.of) — one level deeper. */
    void closureInsideSupplierExOf(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), SupplierEx.of { this.helper() } as ShardFn)
    }

    /** Same wrapping with RunnableEx. */
    void closureInsideRunnableExOf(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), RunnableEx.of { this.helper(); return null } as ShardFn)
    }

    /** The closure is a local Closure variable referenced by name (the applyCutover shape). */
    void closureReferencingALocalClosureVariable(OneSlot oneSlot, short slot, Object fallback) {
        Closure<Long> applyCutover = { ShardContext ctx -> this.helper() }
        SlotHub.invoke(slot, fallback, applyCutover as ShardFn)
    }

    /** The closure is wrapped in a CastExpression ({ ... } as ShardFn). */
    void closureCastToShardFn(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> this.helper() } as ShardFn)
    }

    /** An inherited BaseCommand instance method — invisible to a declared-members-only scan. */
    void closureCallingAnInheritedMethod(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> servicesSnapshot() } as ShardFn)
    }

    /** An inherited BaseCommand instance field. */
    void closureReadingAnInheritedField(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> snowFlake } as ShardFn)
    }

    /**
     * A local closure that touches an inherited member, CALLED from inside a ShardFn body — the
     * production {@code ClusterxCommand.applyCutover} shape.
     */
    void closureCallingALocalClosureThatTouchesAnInheritedMember(short slot, Object fallback) {
        Closure<ShardServices> applyCutover = { servicesSnapshot() }
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> applyCutover(); return null } as ShardFn)
    }

    /** A bare this reference inside a ShardFn body. */
    void closureReferencingBareThis(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> this } as ShardFn)
    }

    /** A method call whose receiver is an inherited BaseCommand instance field — the Bug 97.1 shape. */
    void closureCallingAMethodOnAnInheritedField(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> snowFlake.nextId() } as ShardFn)
    }

    /** The same shape on a second inherited instance field. */
    void closureCallingAMethodOnAnInheritedCompressStats(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> compressStats.incRaw(); return null } as ShardFn)
    }

    /** An {@code Object} method invoked on {@code this} — the receiver rules must not swallow it. */
    void closureCallingAnObjectMethodOnThis(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> this.toString() } as ShardFn)
    }

    /** An allowlisted property name read off an enclosing instance field: the field is still captured. */
    void closureReadingAnAllowlistedPropertyOfAnEnclosingField(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> holder.log } as ShardFn)
    }

    /** A property read off {@code this}: the receiver rules must flag it, not swallow it. */
    void closureReadingAPropertyOfThis(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> this.holder } as ShardFn)
    }

    /** A method call on an enclosing field whose name collides with an enclosing method name. */
    void closureCallingAnEnclosingMethodNameOnAnEnclosingField(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> sampleToTrainList.get(0) } as ShardFn)
    }

    /**
     * A bare read of {@code localPersist}: a {@code BaseCommand} <b>instance</b> field that happens to hold a
     * process-wide singleton. The read still dereferences the enclosing instance, so it is a capture.
     */
    void closureReadingAnInstanceSingletonField(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> localPersist; return null } as ShardFn)
    }

    /**
     * The production {@code ClusterxCommand.groovy} cutover shape: a method call whose receiver is the
     * {@code localPersist} instance field.
     */
    void closureCallingAMethodOnAnInstanceSingletonField(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback,
                { ShardContext ctx -> localPersist.releaseOneSlot(ctx.slot().slot()); return null } as ShardFn)
    }

    /** The same for the {@code dictMap} instance field. */
    void closureCallingAMethodOnAnInstanceDictMapField(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> dictMap.getDict('fixture'); return null } as ShardFn)
    }

    // ---------- accepted ----------

    /** The worker-owned service reached through the ShardContext parameter, not the enclosing instance. */
    void closureCallingAMethodOnTheContextService(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> ctx.snowFlake().nextId() } as ShardFn)
    }

    /** A property read off an allowlisted process-wide singleton, so the receiver is not a capture. */
    void closureReadingAPropertyOfAnAllowlistedMember(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> log.name; return null } as ShardFn)
    }

    /** Only locals are referenced. */
    void closureCapturingOnlyLocals(OneSlot oneSlot, long local) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), SupplierEx.of { local + 1L } as ShardFn)
    }

    /** The one remaining allowlisted member name is the static {@code log}. */
    void closureReferencingAnAllowlistedMember(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(),
                SupplierEx.of { log.info('fixture'); return null } as ShardFn)
    }

    /**
     * An allowlisted static passed as an argument rather than used as a receiver, so the name-based
     * allowlist — not the receiver rules — is what keeps it clean.
     */
    void closurePassingAnAllowlistedMemberAsAnArgument(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(),
                SupplierEx.of { Objects.requireNonNull(log); return null } as ShardFn)
    }

    /** Only the ShardContext parameter and a hoisted local. */
    void closureUsingOnlyTheContextAndALocal(short slot, Object fallback, long local) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> ctx.slot().slot() + local } as ShardFn)
    }

    /** A static member is process-wide, so reading it from the target worker captures nothing. */
    void closureReferencingAStaticMember(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> STATIC_SEED; return null } as ShardFn)
    }
}
