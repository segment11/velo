package io.velo.jmh;

import io.activej.config.Config;
import io.velo.BaseCommand;
import io.velo.ConfForGlobal;
import io.velo.ConfForSlot;
import io.velo.RequestHandler;
import io.velo.SnowFlake;
import io.velo.command.SGroup;
import io.velo.persist.LocalPersist;
import org.apache.commons.io.FileUtils;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * Single-slot {@code SET} / {@code GET} through {@link BaseCommand}, for the design's
 * "≤ 1 % p50 regression" budget on the single-slot hot path.
 * <p>
 * The existing {@code BenchmarkLocalPersistPut} / {@code BenchmarkLocalPersistGet} drive
 * {@code oneSlot.put} / {@code oneSlot.get} directly and never touch {@code BaseCommand.set} /
 * {@code BaseCommand.get}, so they cannot see the cost of the {@code ShardStorage} wrapper that
 * extracts a {@code ShardServices} snapshot and a {@code ShardContext} per call. This benchmark
 * exists to measure exactly that, and must be committed <b>before</b> that wrapper lands so the
 * pre- and post- numbers come from the same code.
 * <p>
 * The JMH worker thread is bound as the slot's owner, so no hand-off happens and the measured cost
 * is the wrapper plus the storage body.
 */
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 10, time = 2)
@State(Scope.Benchmark)
@Threads(1)
public class BenchmarkBaseCommandSetGet {

    private static final short SLOT = 0;
    private static final short SLOT_NUMBER = 4;
    private static final byte SLOT_WORKERS = 1;
    private static final int KEY_NUMBER = 10_000;

    private final File persistDir = new File("/tmp/test_jmh_base_command_set_get");
    private final LocalPersist localPersist = LocalPersist.getInstance();

    private SGroup sGroup;
    private BaseCommand.SlotWithKeyHash[] slotWithKeyHashArray;
    private byte[][] valueBytesArray;
    private int cursor;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        ConfForSlot.global = ConfForSlot.c1m;

        if (persistDir.exists()) {
            FileUtils.deleteDirectory(persistDir);
        }
        FileUtils.forceMkdir(persistDir);

        var snowFlakes = new SnowFlake[]{new SnowFlake(ConfForGlobal.datacenterId, ConfForGlobal.machineId)};
        localPersist.initSlots(SLOT_WORKERS, SLOT_NUMBER, snowFlakes, persistDir, Config.create());

        // The benchmark keys hash across every slot, so bind all of them to the JMH worker thread.
        // Without this, putToOneSlot reaches a slot whose owner is unbound and throws
        // OwnershipViolationException.
        for (short slot = 0; slot < SLOT_NUMBER; slot++) {
            var oneSlot = localPersist.oneSlot(slot);
            oneSlot.setSlotWorkerEventloop(null);
            localPersist.fixSlotThreadId(slot, Thread.currentThread().threadId());
            oneSlot.setRequestHandler(new RequestHandler((byte) 0, SLOT_WORKERS, SLOT_NUMBER,
                    snowFlakes[0], Config.create()));
            if (oneSlot.owner() == null) {
                throw new IllegalStateException("slot owner not bound, slot=" + slot);
            }
        }

        sGroup = new SGroup(null, null, null);
        sGroup.from(BaseCommand.mockAGroup((byte) 0, SLOT_WORKERS, SLOT_NUMBER));

        slotWithKeyHashArray = new BaseCommand.SlotWithKeyHash[KEY_NUMBER];
        valueBytesArray = new byte[KEY_NUMBER][];
        for (int i = 0; i < KEY_NUMBER; i++) {
            var key = "bench:key:" + i;
            slotWithKeyHashArray[i] = BaseCommand.slot(key, SLOT_NUMBER);
            valueBytesArray[i] = ("value-" + i + "-padding-padding-padding").getBytes();
        }

        // prime the storage so the first measured iteration is not a cold write
        for (int i = 0; i < KEY_NUMBER; i++) {
            sGroup.set(valueBytesArray[i], slotWithKeyHashArray[i], 0, 0L);
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        localPersist.cleanUp();
        try {
            FileUtils.deleteDirectory(persistDir);
        } catch (IOException ignored) {
            // best effort
        }
    }

    /** Single-slot {@code SET} through {@code BaseCommand.set}. */
    @Benchmark
    public void set() {
        int i = cursor++ % KEY_NUMBER;
        sGroup.set(valueBytesArray[i], slotWithKeyHashArray[i], 0, 0L);
    }

    /** Single-slot {@code GET} through {@code BaseCommand.get}. */
    @Benchmark
    public byte[] get() {
        int i = cursor++ % KEY_NUMBER;
        return sGroup.get(slotWithKeyHashArray[i]);
    }
}
