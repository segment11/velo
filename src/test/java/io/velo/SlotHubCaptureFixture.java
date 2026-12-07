package io.velo;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Function;

import io.activej.common.function.SupplierEx;
import io.velo.persist.LocalPersist;
import io.velo.persist.OneSlot;
import io.velo.reply.CommandResult;
import io.velo.reply.OKReply;
import io.velo.reply.Reply;

/**
 * Deliberately-capturing hand-off shapes for the R1 capture check.
 * <p>
 * Every method is a hand-off site whose lambda / method reference either captures a
 * {@link BaseCommand} instance (must be rejected) or does not (must be accepted). The tool
 * scans the compiled class, so this fixture must be Java: the compiled Groovy test tree
 * contains no {@code lambda$} method and no {@code LambdaMetafactory} reference at all.
 * <p>
 * The {@code invokeAll} below is a fixture-local stand-in with the same owner-agnostic
 * three-argument shape as the real {@code SlotHub.invokeAll}, crossing function at
 * position 2. It uses the fixture-local {@link LocalFn} placeholder rather than the real
 * {@code ShardFn} / {@code ShardServices} / {@code SlotHub}, which do not exist until a
 * later task — referencing them here would be a forward reference that breaks
 * {@code :compileTestJava}.
 */
public class SlotHubCaptureFixture extends BaseCommand {

    public SlotHubCaptureFixture() {
        super(null, null, null);
    }

    /** Fixture-local stand-in for {@code ShardFn}; {@code Object} stands in for {@code ShardContext}. */
    @FunctionalInterface
    public interface LocalFn<T> {
        T apply(Object ctx) throws Exception;
    }

    /**
     * Fixture-local stand-in for {@code SlotHub.invokeAll}: three arguments, crossing function at
     * position 2. The scan matches helpers by owner + name, and the fixture's own class is added
     * to the helper-owner set through {@code --extra-helper-owner}.
     */
    public static <T> Object invokeAll(Collection<Short> slots, Object fallback, LocalFn<T> fn) {
        return null;
    }

    @Override
    public ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        return new ArrayList<>();
    }

    @Override
    public CommandResult handle() {
        return OKReply.INSTANCE;
    }

    private long helper() {
        return 1L;
    }

    private static long staticHelper() {
        return 2L;
    }

    // ---------- rejected: captures `this` ----------

    /** R1 clause 1: the impl handle is non-static and its owner is a BaseCommand subtype. */
    public void capturingLambda(OneSlot oneSlot) {
        oneSlot.asyncCall(() -> this.helper());
    }

    /** R1 clause 1 again, via a bound instance method reference. */
    public void capturingBoundMethodRef(OneSlot oneSlot) {
        oneSlot.asyncCall(this::helper);
    }

    /** R1 clause 2: a captured dynamic argument whose type is a BaseCommand subtype. */
    public void capturingBaseCommandLocal(OneSlot oneSlot, BaseCommand other) {
        oneSlot.asyncCall(() -> (long) other.getSlotNumber());
    }

    /** R1 clause 1, through a fixture-local invokeAll whose crossing function is at position 2. */
    public void capturingLambdaPassedToInvokeAll(Collection<Short> slots, Object fallback) {
        invokeAll(slots, fallback, ctx -> this.helper());
    }

    /** R1 clause 1, with the indy stored in a local and loaded later (the RGroup.randomkey shape). */
    public void methodRefStoredInLocalThenPassed(OneSlot oneSlot) {
        SupplierEx<Long> fn = this::helper;
        oneSlot.asyncCall(fn);
    }

    /**
     * R1 clause 1, where the local holding the indy is written at the BOTTOM of a loop and read at
     * the TOP. Only a worklist over basic blocks reaches the second write; a single linear pass
     * attributes the read to the initial non-capturing lambda and wrongly accepts.
     */
    public void lambdaStoredInLocalAcrossBranchMerge(OneSlot oneSlot, boolean cond) {
        SupplierEx<Long> fn = () -> 1L;
        while (cond) {
            oneSlot.asyncCall(fn);
            fn = this::helper;
        }
    }

    // ---------- accepted ----------

    /** No capture at all: the impl handle is static and there are no captured arguments. */
    public void lambdaCapturingOnlyLocals(OneSlot oneSlot, long local) {
        oneSlot.asyncCall(() -> local + 1L);
    }

    /** An unbound (static) method reference: the impl handle is REF_invokeStatic. */
    public void unboundMethodReference(OneSlot oneSlot) {
        oneSlot.asyncCall(SlotHubCaptureFixture::staticHelper);
    }

    /** A captured argument whose type is in the R1 type allowlist. */
    public void capturingAllowlistedType(OneSlot oneSlot) {
        DictMap dictMap = DictMap.getInstance();
        oneSlot.asyncCall(() -> {
            dictMap.getDict("fixture");
            return 1L;
        });
    }

    /**
     * A {@code makeConcatWithConstants} indy in the same method as a non-capturing hand-off. The
     * concat indy has no impl-method handle and must not be mistaken for a lambda site.
     */
    public void stringConcatIndyInSameMethod(OneSlot oneSlot, int n) {
        String s = "n=" + n + "!";
        oneSlot.asyncCall(() -> (long) s.length());
    }

    // ---------- doSthInSlots position exemption ----------

    /** Argument position 0 is checked: the per-slot function captures `this`. */
    public void doSthInSlotsPerSlotFunction(LocalPersist localPersist) {
        localPersist.doSthInSlots(oneSlot -> this.helper(), resultList -> OKReply.INSTANCE);
    }

    /** Argument position 1 (the aggregator) is exempt: it runs on the caller reactor. */
    public void doSthInSlotsAggregatorExempt(LocalPersist localPersist) {
        localPersist.doSthInSlots(oneSlot -> 1L, resultList -> this.aggregatorForFixture(resultList));
    }

    /** A plain Function-typed value that is never handed to a helper must not be flagged. */
    public void plainFunctionValueIsNotAHandOff(OneSlot oneSlot) {
        Function<OneSlot, Long> fn = this::helperForOneSlot;
        List<Long> sink = new ArrayList<>();
        sink.add(fn.apply(oneSlot));
    }

    private Reply aggregatorForFixture(List<Long> resultList) {
        return resultList.isEmpty() ? OKReply.INSTANCE : OKReply.INSTANCE;
    }

    private long helperForOneSlot(OneSlot oneSlot) {
        return oneSlot.getAllKeyCount();
    }
}
