package io.velo.mock;

import java.util.HashMap;

import org.jetbrains.annotations.TestOnly;

import io.velo.CompressedValue;
import io.velo.persist.OneSlot;

/**
 * In-memory implementation of {@link ByPassGetSet} for testing.
 * Uses {@link HashMap} to store {@link CompressedValue} objects.
 */
@TestOnly
public class InMemoryGetSet implements ByPassGetSet {
    /** Creates a new in-memory bypass get/set helper. */
    public InMemoryGetSet() {
    }

    /** Storage map for compressed values. */
    private final HashMap<String, CompressedValue> map = new HashMap<>();

    @Override
    public void put(short slot, String key, int bucketIndex, CompressedValue cv) {
        map.put(key, cv);
    }

    @Override
    public boolean remove(short slot, String key) {
        return map.remove(key) != null;
    }

    @Override
    public OneSlot.BufOrCompressedValue getBuf(short slot, String key, int bucketIndex, long keyHash) {
        var cv = map.get(key);
        if (cv == null) {
            return null;
        }

        return new OneSlot.BufOrCompressedValue(null, cv);
    }
}