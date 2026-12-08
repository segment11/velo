package io.velo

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
        Closure applyCutover = { ShardContext ctx -> this.helper() }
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
        Closure applyCutover = { servicesSnapshot() }
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> applyCutover(); return null } as ShardFn)
    }

    /** A bare this reference inside a ShardFn body. */
    void closureReferencingBareThis(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> this } as ShardFn)
    }

    // ---------- accepted ----------

    /** Only locals are referenced. */
    void closureCapturingOnlyLocals(OneSlot oneSlot, long local) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), SupplierEx.of { local + 1L } as ShardFn)
    }

    /** A process-wide singleton field is in the Groovy member allowlist. */
    void closureReferencingAnAllowlistedMember(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(),
                SupplierEx.of { dictMap.getDict('fixture'); return null } as ShardFn)
    }

    /**
     * An allowlisted singleton passed as an argument rather than used as a receiver, so the name-based
     * allowlist — not the receiver rules — is what keeps it clean.
     */
    void closurePassingAnAllowlistedMemberAsAnArgument(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(),
                SupplierEx.of { java.util.Objects.requireNonNull(localPersist); return null } as ShardFn)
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
