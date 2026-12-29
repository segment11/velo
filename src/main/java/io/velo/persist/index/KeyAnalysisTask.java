package io.velo.persist.index;

import java.time.LocalTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.activej.config.Config;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;
import org.jetbrains.annotations.VisibleForTesting;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksIterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.extend.BetaExtend;
import io.velo.persist.Wal;

import static io.activej.config.converter.ConfigConverters.ofInteger;
import static io.activej.config.converter.ConfigConverters.ofLocalTime;

/**
 * Periodic analysis task that samples the analysis store during quiet periods, groups
 * keys by prefix length, and keeps the top-k prefix counts. Tuning is read from config.
 */
@BetaExtend
public class KeyAnalysisTask implements KeyAnalysisHandler.InnerTask {
    private final KeyAnalysisHandler handler;
    private final RocksDB db;

    private final int notBusyAddCountIncreasedLastSecond;
    private final LocalTime notBusyBeginTime;
    private final LocalTime notBusyEndTime;

    private final int onceIterateKeyCount;
    private final int doLogByKeyPrefixCountIfBiggerThan;
    private final int groupByMinLengthForKey;
    private final int groupByMaxLengthForKey;

    private static final Logger log = LoggerFactory.getLogger(KeyAnalysisTask.class);

    /**
     * Copy constructor that preserves the tuning parameters from an existing task while
     * rebinding to a new handler and DB instance.
     *
     * @param handler the owning handler
     * @param db      the RocksDB instance, or null for tests
     * @param oldOne  the task whose tuning parameters to copy
     */
    public KeyAnalysisTask(KeyAnalysisHandler handler, @Nullable RocksDB db, KeyAnalysisTask oldOne) {
        this.handler = handler;
        this.db = db;

        this.notBusyAddCountIncreasedLastSecond = oldOne.notBusyAddCountIncreasedLastSecond;
        this.notBusyBeginTime = oldOne.notBusyBeginTime;
        this.notBusyEndTime = oldOne.notBusyEndTime;

        this.onceIterateKeyCount = oldOne.onceIterateKeyCount;
        this.doLogByKeyPrefixCountIfBiggerThan = oldOne.doLogByKeyPrefixCountIfBiggerThan;

        this.groupByMinLengthForKey = oldOne.groupByMinLengthForKey;
        this.groupByMaxLengthForKey = oldOne.groupByMaxLengthForKey;
    }

    /**
     * Creates a new task reading all tuning parameters from the given config.
     *
     * @param handler       the owning handler
     * @param db            the RocksDB instance, or null for tests
     * @param persistConfig the configuration for quiet-period and iteration tuning
     */
    public KeyAnalysisTask(KeyAnalysisHandler handler, @Nullable RocksDB db, Config persistConfig) {
        this.handler = handler;
        this.db = db;

        this.notBusyAddCountIncreasedLastSecond = persistConfig.get(ofInteger(), "keyAnalysis.notBusyAddCountIncreasedLastSecond", 1000);
        this.notBusyBeginTime = persistConfig.get(ofLocalTime(), "keyAnalysis.notBusyBeginTime", LocalTime.parse("00:00:00.0"));
        this.notBusyEndTime = persistConfig.get(ofLocalTime(), "keyAnalysis.notBusyEndTime", LocalTime.parse("06:00:00.0"));

        this.onceIterateKeyCount = persistConfig.get(ofInteger(), "keyAnalysis.onceIterateKeyCount", 10000);
        this.doLogByKeyPrefixCountIfBiggerThan = this.onceIterateKeyCount / 10;

        this.groupByMinLengthForKey = persistConfig.get(ofInteger(), "keyAnalysis.groupByMinLengthForKey", 5);
        this.groupByMaxLengthForKey = persistConfig.get(ofInteger(), "keyAnalysis.groupByMaxLengthForKey", 10);
    }

    private long handlerAddCountLastSecond = 0;

    private long continueBeBusyCount = 0;

    @TestOnly
    boolean isNotBusyAfterRun;

    @Override
    public boolean run(int loopCount) {
        var addCountIncreasedLast10Second = handler.addCount - handlerAddCountLastSecond;
        handlerAddCountLastSecond = handler.addCount;

        boolean isNotBusy = false;
        var now = LocalTime.now();
        if (now.isAfter(notBusyBeginTime) && now.isBefore(notBusyEndTime)) {
            isNotBusy = true;
        }

        if (isNotBusy) {
            if (addCountIncreasedLast10Second > notBusyAddCountIncreasedLastSecond) {
                isNotBusy = false;
            }
        }
        isNotBusyAfterRun = isNotBusy;

        if (!isNotBusy) {
            continueBeBusyCount++;
            if (continueBeBusyCount % 10 == 0) {
                log.info("Key analysis task continue be busy {} times", continueBeBusyCount);
            }
            return false;
        }

        // not busy now, can do target job
        continueBeBusyCount = 0;
        return doMyTask();
    }

    private byte[] lastIterateKeyBytes = null;

    final Map<String, Integer> topKPrefixCounts = new LinkedHashMap<>();

    @VisibleForTesting
    int maxTmpSaveTopKSize = 1000;

    /**
     * Adds (or replaces) a prefix entry in the top-k counts. Test only.
     *
     * @param prefix the key prefix
     * @param count  the count for the prefix
     */
    @TestOnly
    public void addTopKPrefixCount(String prefix, int count) {
        topKPrefixCounts.put(prefix, count);
    }

    @VisibleForTesting
    int doMyTaskSkipTimes = 0;

    // return true if iterate to the end
    private boolean iterateAndDoAnalysis(@Nullable RocksIterator iterator, @Nullable Iterator<Map.Entry<String, byte[]>> iterator2) {
        Map<String, Integer> prefixCounts = new HashMap<>();
        String fromKey = null;

        int count = 0;
        byte[] lastVisitedKeyBytes = null;
        assert iterator != null;
        while (iterator.isValid() && count < onceIterateKeyCount) {
            var keyBytes = iterator.key();
            lastVisitedKeyBytes = keyBytes;
            var key = Wal.keyString(keyBytes);

            if (key.length() >= groupByMinLengthForKey) {
                for (int length = groupByMinLengthForKey; length <= groupByMaxLengthForKey; length++) {
                    if (key.length() >= length) {
                        var prefix = key.substring(0, length);
                        prefixCounts.put(prefix, prefixCounts.getOrDefault(prefix, 0) + 1);
                    }
                }
            }

            iterator.next();
            count++;
            if (count == 1) {
                fromKey = key;
            }
        }
        byte[] endKeyBytes = iterator.isValid() ? iterator.key() : lastVisitedKeyBytes;
        lastIterateKeyBytes = iterator.isValid() ? endKeyBytes : null;

        if (prefixCounts.isEmpty()) {
            doMyTaskSkipTimes = 2;
            return false;
        }

        doMyTaskSkipTimes = 0;
        var sortedPrefixCounts = sortMapByValues(prefixCounts);

        // for performance
        final int maxDoLogCountInOneBatch = 100;

        var sb = new StringBuilder();
        int innerLoopCount = 0;
        for (var entry : sortedPrefixCounts) {
            if (entry.getValue() >= doLogByKeyPrefixCountIfBiggerThan) {
                if (innerLoopCount < maxDoLogCountInOneBatch) {
                    sb.append(entry.getKey()).append(":").append(entry.getValue()).append("\n");
                }

                topKPrefixCounts.put(entry.getKey(), entry.getValue());
                innerLoopCount++;
            }
        }

        if (topKPrefixCounts.size() > maxTmpSaveTopKSize) {
            var all = sortMapByValues(topKPrefixCounts);
            topKPrefixCounts.clear();
            for (int i = 0; i < maxTmpSaveTopKSize && i < all.size(); i++) {
                topKPrefixCounts.put(all.get(i).getKey(), all.get(i).getValue());
            }
        }
        log.info("Key analysis task one batch iterate from {} to {}, iterate count={}, tmp save top k size={}, counts group by prefix:\n{}",
                fromKey, endKeyBytes != null ? Wal.keyString(endKeyBytes) : "", count, topKPrefixCounts.size(), sb);

        if (count < onceIterateKeyCount) {
            var isEnd = endKeyBytes != null;
            // start first again
            lastIterateKeyBytes = null;
            log.warn("Key analysis task will iterate start from first again after 6 hours.");
            // skip next 6 hours
            doMyTaskSkipTimes = (int) ((6 * 3600 * 1000) / KeyAnalysisHandler.LOOP_INTERVAL_MILLIS);
            return isEnd;
        } else {
            return false;
        }
    }

    @VisibleForTesting
        // return true if iterate to the end
    boolean doMyTask() {
        if (doMyTaskSkipTimes > 0) {
            doMyTaskSkipTimes--;
            return false;
        }

        try (var iterator = db.newIterator()) {
            if (lastIterateKeyBytes != null) {
                iterator.seek(lastIterateKeyBytes);
                if (!iterator.isValid()) {
                    iterator.seekToFirst();
                    log.warn("Key analysis task iterator seek to {} failed, seek to first again.", new String(lastIterateKeyBytes));
                    topKPrefixCounts.clear();
                }
            } else {
                iterator.seekToFirst();
                log.warn("Key analysis task iterator seek to first again.");
                topKPrefixCounts.clear();
            }

            return iterateAndDoAnalysis(iterator, null);
        }
    }

    /**
     * Sorts map entries by value descending, breaking ties by key length descending.
     *
     * @param map the input map
     * @param <V> the value type, must be comparable
     * @return a list of entries sorted by value (then key length) descending
     */
    public static <V extends Comparable<? super V>> List<Map.Entry<String, V>> sortMapByValues(Map<String, V> map) {
        List<Map.Entry<String, V>> sortedEntries = new ArrayList<>(map.entrySet());
        sortedEntries.sort((a, b) -> {
            int compareValue = b.getValue().compareTo(a.getValue());
            return compareValue == 0 ? b.getKey().length() - a.getKey().length() : compareValue;
        });
        return sortedEntries;
    }
}
