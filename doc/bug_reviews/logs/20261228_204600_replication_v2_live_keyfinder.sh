#!/usr/bin/env bash
# Key placement helper for the bug 101.1 live scripts (bug_101 stage 2, AI agent 2). Source it, then call
#   bug101_gen_keys <velo jar> <lib dir> <out file> <n_bulk>
# It compiles and runs a tiny Java program against the built jar, using the production KeyHash / Wal.calcWalGroupIndex
# to list 260 keys in each of wal groups 0, 2000, 4000, 6000, 7000 (IN lines) and <n_bulk> keys outside all of
# them (OUT lines), for the shipped default layout (estimateKeyNumber=10000000 -> 262144 buckets, 32 buckets per group).
bug101_gen_keys() {
  local jar="$1" libdir="$2" out="$3" n_bulk="$4"
  mkdir -p "$(dirname "$out")"
  local work; work="$(mktemp -d /tmp/opencode/bug101_keyfinder.XXXXXX)"
  cat > "$work/KeyFinder.java" <<'JAVA'
import io.velo.ConfForSlot;
import io.velo.KeyHash;
import io.velo.persist.Wal;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Offline key placement helper for the bug 101.1 live reproduction (AI agent 2).
 * Prints keys whose bucket maps into the requested WAL groups (IN <group> <key> bucket=<b>) and keys that map
 * outside ALL of them (OUT <key>), using the exact production hash / bucket / wal-group functions of the jar.
 * usage: KeyFinder <estimateKeyNumber> <group:count:prefix>[,<group:count:prefix>...] <wantOut>:<prefixOut>
 */
public class KeyFinder {
    static int groupOf(String k) {
        return Wal.calcWalGroupIndex(KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(k))));
    }

    public static void main(String[] a) throws Exception {
        long estimate = Long.parseLong(a[0]);
        Map<Integer, int[]> groups = new HashMap<>(); // group -> [want, found]
        Map<Integer, String> prefixes = new HashMap<>();
        for (String spec : a[1].split(",")) {
            String[] p = spec.split(":");
            int g = Integer.parseInt(p[0]);
            groups.put(g, new int[]{Integer.parseInt(p[1]), 0});
            prefixes.put(g, p[2]);
        }
        String[] o = a[2].split(":");
        int wantOut = Integer.parseInt(o[0]);
        String prefixOut = o[1];
        ConfForSlot.global = ConfForSlot.from(estimate);
        System.out.println("# estimateKeyNumber=" + estimate + " bucketsPerSlot=" + ConfForSlot.global.confBucket.bucketsPerSlot
                + " oneChargeBucketNumber=" + ConfForSlot.global.confWal.oneChargeBucketNumber
                + " walGroupNumber=" + Wal.calcWalGroupNumber()
                + " shortValueSizeTrigger=" + ConfForSlot.global.confWal.shortValueSizeTrigger
                + " valueSizeTrigger=" + ConfForSlot.global.confWal.valueSizeTrigger
                + " atLeastDoPersistOnceIntervalMs=" + ConfForSlot.global.confWal.atLeastDoPersistOnceIntervalMs
                + " checkAtLeastDoPersistOnceSizeRate=" + ConfForSlot.global.confWal.checkAtLeastDoPersistOnceSizeRate
                + " ONE_GROUP_BUFFER_SIZE=" + Wal.ONE_GROUP_BUFFER_SIZE);
        int out = 0;
        List<String> outLines = new ArrayList<>();
        List<String> inLines = new ArrayList<>();
        for (int i = 0; ; i++) {
            boolean allIn = true;
            for (int[] st : groups.values()) {
                if (st[1] < st[0]) {
                    allIn = false;
                    break;
                }
            }
            if (allIn && out >= wantOut) {
                break;
            }
            for (Map.Entry<Integer, int[]> e : groups.entrySet()) {
                int g = e.getKey();
                int[] st = e.getValue();
                if (st[1] < st[0]) {
                    String k = prefixes.get(g) + i;
                    int b = KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(k)));
                    if (Wal.calcWalGroupIndex(b) == g) {
                        inLines.add("IN " + g + " " + k + " bucket=" + b);
                        st[1]++;
                    }
                }
            }
            if (out < wantOut) {
                String k = prefixOut + i;
                int b2 = KeyHash.bucketIndex(KeyHash.hash(Wal.keyBytes(k)));
                if (!groups.containsKey(Wal.calcWalGroupIndex(b2))) {
                    outLines.add("OUT " + k + " bucket=" + b2);
                    out++;
                }
            }
        }
        for (String l : inLines) {
            System.out.println(l);
        }
        for (String l : outLines) {
            System.out.println(l);
        }
        for (Map.Entry<Integer, int[]> e : groups.entrySet()) {
            System.out.println("# group " + e.getKey() + " (buckets " + (e.getKey() * 32) + ".." + (e.getKey() * 32 + 31)
                    + ") found " + e.getValue()[1] + " / " + e.getValue()[0]);
        }
        System.out.println("# out found " + out + " / " + wantOut + " (excluded groups: " + groups.keySet() + ")");
    }
}
JAVA
  java -cp "$jar:$libdir/*" "$work/KeyFinder.java" 10000000 0:260:g0_,2000:260:g2000_,4000:260:g4000_,6000:260:g6000_,7000:260:g7000_ "${n_bulk}:bulk_" > "$out"
  local rc=$?
  echo "### key placement generated with the jar's own KeyHash/Wal.calcWalGroupIndex -> $out (rc=$rc): $(tail -1 "$out")"
  rm -rf "$work"
  return $rc
}
