package io.velo

import io.activej.common.function.RunnableEx
import io.activej.common.function.SupplierEx
import io.velo.persist.OneSlot

/**
 * Deliberately-capturing hand-off shapes for the AST half of the R1 capture check.
 * <p>
 * Compiled Groovy never produces a {@code LambdaMetafactory} site, so the bytecode half cannot
 * see these closures; they are scanned as <b>source</b>.
 * <p>
 * Task 12 re-targeted every shape at the real {@code SlotHub.invoke} / {@code ShardFn}, whose crossing
 * function is argument position 2.
 */
class SlotHubCaptureGroovyFixture {

    private long helper() {
        return 1L
    }

    private long helperForCtx(ShardContext ctx) {
        return 1L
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
        Closure applyCutover = { ShardContext ctx -> this.helper() }
        SlotHub.invoke(slot, fallback, applyCutover as ShardFn)
    }

    /** The closure is wrapped in a CastExpression ({ ... } as ShardFn). */
    void closureCastToShardFn(short slot, Object fallback) {
        SlotHub.invoke(slot, fallback, { ShardContext ctx -> this.helper() } as ShardFn)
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
}
