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
 * The {@code invoke} below is a fixture-local stand-in with the same three-argument shape as the
 * real {@code SlotHub.invoke}, crossing function at position 2, and {@code LocalFn} stands in for
 * {@code ShardFn} — referencing the real types would be a forward reference that breaks
 * {@code :compileTestGroovy} before they exist.
 */
class SlotHubCaptureGroovyFixture {

    /** Fixture-local stand-in for {@code ShardFn}; {@code Object} stands in for {@code ShardContext}. */
    static interface LocalFn {
        Object apply(Object ctx)
    }

    /** Fixture-local stand-in for {@code SlotHub.invoke}: crossing function at position 2. */
    static Object invoke(short slot, Object fallback, LocalFn fn) {
        return null
    }

    private long helper() {
        return 1L
    }

    // ---------- rejected ----------

    /** The closure is wrapped in a MethodCallExpression (SupplierEx.of) — one level deeper. */
    void closureInsideSupplierExOf(OneSlot oneSlot) {
        oneSlot.asyncCall(SupplierEx.of { this.helper() })
    }

    /** Same wrapping with RunnableEx, on the asyncRun helper. */
    void closureInsideRunnableExOf(OneSlot oneSlot) {
        oneSlot.asyncRun(RunnableEx.of { this.helper() })
    }

    /** The closure is a local Closure variable referenced by name (the applyCutover shape). */
    void closureReferencingALocalClosureVariable(OneSlot oneSlot, short slot, Object fallback) {
        Closure applyCutover = { ctx -> this.helper() }
        invoke(slot, fallback, applyCutover as LocalFn)
    }

    /** The closure is wrapped in a CastExpression ({ ... } as LocalFn). */
    void closureCastToShardFn(short slot, Object fallback) {
        invoke(slot, fallback, { ctx -> this.helper() } as LocalFn)
    }

    // ---------- accepted ----------

    /** Only locals are referenced. */
    void closureCapturingOnlyLocals(OneSlot oneSlot, long local) {
        oneSlot.asyncCall(SupplierEx.of { local + 1L })
    }

    /** A process-wide singleton field is in the Groovy member allowlist. */
    void closureReferencingAnAllowlistedMember(OneSlot oneSlot) {
        oneSlot.asyncCall(SupplierEx.of { dictMap.getDict('fixture') })
    }
}
