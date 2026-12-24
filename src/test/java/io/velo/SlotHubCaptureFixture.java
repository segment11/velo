package io.velo;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Function;

import io.velo.persist.LocalPersist;
import io.velo.persist.OneSlot;
import io.velo.reply.CommandResult;
import io.velo.reply.OKReply;
import io.velo.reply.Reply;

/**
 * Deliberately-capturing hand-off shapes for the R1 capture check.
 * <p>
 * Every method is a hand-off site whose lambda / method reference either captures a
 * {@link BaseCommand} instance (must be rejected) or does not (must be accepted). The tool scans the
 * compiled class, so this fixture must be Java: the compiled Groovy test tree contains no
 * {@code lambda$} method and no {@code LambdaMetafactory} reference at all.
 * <p>
 * Task 12 re-targeted every shape at the real {@link SlotHub} / {@link ShardFn}. The
 * {@code doSthInSlots}-shaped method stays as a <b>fixture-local stub</b> with the same name, so the
 * R1 position-1 aggregator exemption — which the tool keeps — stays covered after the real
 * {@code LocalPersist.doSthInSlots} was deleted.
 */
public class SlotHubCaptureFixture extends BaseCommand {

    public SlotHubCaptureFixture() {
        super(null, null, null);
    }

    /**
     * Fixture-local stand-in for the deleted {@code LocalPersist.doSthInSlots}: same name, same
     * two-{@code Function} shape, so the R1 aggregator-position exemption is still exercised.
     */
    public static <R> Object doSthInSlots(Function<OneSlot, R> fnApplyOneSlot,
                                          Function<ArrayList<R>, Reply> fn) {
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

    /** Same, but shaped for a {@link ShardFn} method reference (which passes the context). */
    private long helperForCtx(ShardContext ctx) {
        return 1L;
    }

    private static long staticHelper() {
        return 2L;
    }

    /** Static, shaped for a {@link ShardFn} method reference — the unbound / REF_invokeStatic case. */
    private static long staticHelperForCtx(ShardContext ctx) {
        return 2L;
    }

    // ---------- rejected: captures `this` ----------

    /** R1 clause 1: the impl handle is non-static and its owner is a BaseCommand subtype. */
    public void capturingLambda(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> this.helper());
    }

    /** R1 clause 1 again, via a bound instance method reference. */
    public void capturingBoundMethodRef(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), this::helperForCtx);
    }

    /** R1 clause 2: a captured dynamic argument whose type is a BaseCommand subtype. */
    public void capturingBaseCommandLocal(OneSlot oneSlot, BaseCommand other) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> (long) other.getSlotNumber());
    }

    /** R1 clause 1, through invokeAll whose crossing function is at position 2. */
    public void capturingLambdaPassedToInvokeAll(Collection<Short> slots, Object fallback) {
        SlotHub.invokeAll(slots, ShardServices.unbound(), ctx -> this.helper());
    }

    /**
     * R1 clause 1, through the two-arg {@code invokeAll(fallback, fn)} overload whose crossing
     * function is at position 1 — the position the three-arg overload reserves for the fallback.
     */
    public void capturingLambdaPassedToInvokeAllOverload() {
        SlotHub.invokeAll(ShardServices.unbound(), ctx -> this.helper());
    }

    /** R1 clause 1, with the indy stored in a local and loaded later (the RGroup.randomkey shape). */
    public void methodRefStoredInLocalThenPassed(OneSlot oneSlot) {
        ShardFn<Long> fn = this::helperForCtx;
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), fn);
    }

    /**
     * R1 clause 1, where the local holding the indy is written at the BOTTOM of a loop and read at
     * the TOP. Only a worklist over basic blocks reaches the second write; a single linear pass
     * attributes the read to the initial non-capturing lambda and wrongly accepts.
     */
    public void lambdaStoredInLocalAcrossBranchMerge(OneSlot oneSlot, boolean cond) {
        ShardFn<Long> fn = ctx -> 1L;
        while (cond) {
            SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), fn);
            fn = this::helperForCtx;
        }
    }

    // ---------- accepted ----------

    /** No capture at all: the impl handle is static and there are no captured arguments. */
    public void lambdaCapturingOnlyLocals(OneSlot oneSlot, long local) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> local + 1L);
    }

    /** An unbound (static) method reference: the impl handle is REF_invokeStatic. */
    public void unboundMethodReference(OneSlot oneSlot) {
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), SlotHubCaptureFixture::staticHelperForCtx);
    }

    /** A captured argument whose type is in the R1 type allowlist. */
    public void capturingAllowlistedType(OneSlot oneSlot) {
        DictMap dictMap = DictMap.getInstance();
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> {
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
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> (long) s.length());
    }

    // ---------- doSthInSlots position exemption ----------

    /** Argument position 0 is checked: the per-slot function captures `this`. */
    public void doSthInSlotsPerSlotFunction(LocalPersist localPersist) {
        doSthInSlots(oneSlot -> this.helper(), resultList -> OKReply.INSTANCE);
    }

    /** Argument position 1 (the aggregator) is exempt: it runs on the caller reactor. */
    public void doSthInSlotsAggregatorExempt(LocalPersist localPersist) {
        doSthInSlots(oneSlot -> 1L, resultList -> this.aggregatorForFixture(resultList));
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

    // ---------- operand-stack model shapes ----------

    /**
     * R1 clause 1 behind a {@code CHECKCAST}: the lambda value is stored in a local, reloaded and cast
     * back to {@code ShardFn} before the hand-off. A model that replaces the popped value on
     * {@code CHECKCAST} loses the lambda attribution and wrongly accepts.
     */
    public void capturingLambdaBehindCheckcast(OneSlot oneSlot) {
        Object boxed = (ShardFn<Long>) (ctx -> this.helper());
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), (ShardFn<Long>) boxed);
    }

    /** Same {@code CHECKCAST} shape, but the lambda captures nothing. */
    public void nonCapturingLambdaBehindCheckcast(OneSlot oneSlot) {
        Object boxed = (ShardFn<Long>) (ctx -> 1L);
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), (ShardFn<Long>) boxed);
    }

    /**
     * The operand-stack model must count {@code DASTORE} / {@code LASTORE} at their real 4 slots. A
     * 3-slot pop leaves a phantom entry per store, and the next push then exceeds the method's real
     * {@code maxStack} — which poisons the method, i.e. silently stops tracking it.
     */
    public void capturingLambdaAfterDastoreAndLastore(OneSlot oneSlot) {
        double[] doubles = new double[2];
        doubles[0] = 1.0D;
        doubles[1] = 2.0D;
        long[] longs = new long[2];
        longs[0] = 1L;
        longs[1] = 2L;
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> this.helper());
    }

    /**
     * The operand-stack model must count {@code BIPUSH} / {@code SIPUSH} / {@code NEWARRAY}. They are
     * {@code IntInsnNode}s, so a model that only inspects {@code InsnNode} skips them and the modelled
     * depth drifts away from the real one.
     */
    public void capturingLambdaAfterBipushAndSipush(OneSlot oneSlot) {
        byte[] bytes = new byte[200];
        bytes[0] = (byte) 42;
        short[] shorts = new short[300];
        shorts[0] = (short) 7;
        bytes[1] = (byte) (bytes[0] + 1);
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> this.helper());
    }

    /** The accepted twin of {@link #capturingLambdaAfterBipushAndSipush}. */
    public void nonCapturingLambdaAfterBipushAndSipush(OneSlot oneSlot) {
        byte[] bytes = new byte[200];
        bytes[0] = (byte) 42;
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> (long) bytes[0]);
    }

    /** An instance counter read-modify-write: javac emits {@code DUP2_X1} (form 2, pop 3 / push 5). */
    private long nextFixtureId;

    public void capturingLambdaAfterDup2X1(OneSlot oneSlot) {
        long id = nextFixtureId++;
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> this.helper() + id);
    }

    /** {@code L2D} and {@code D2L} conversions before the hand-off; both are depth-neutral. */
    public void capturingLambdaAfterL2dAndD2l(OneSlot oneSlot) {
        double d = nextFixtureId;
        long l = (long) d;
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> this.helper() + l + (long) d);
    }

    /** The accepted twin of {@link #capturingLambdaAfterDup2X1}. */
    public void nonCapturingLambdaAfterDup2X1(OneSlot oneSlot) {
        long id = nextFixtureId++;
        SlotHub.invoke(oneSlot.slot(), ShardServices.unbound(), ctx -> id);
    }
}
