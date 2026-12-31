package io.velo.persist;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.velo.ConfForGlobal;
import io.velo.MultiWorkerServer;
import io.velo.SocketInspector;
import io.velo.TrainSampleJob;
import io.velo.Utils;
import io.velo.monitor.BigKeyTopK;
import io.velo.type.RedisHashKeys;
import io.velo.type.RedisList;
import io.velo.type.RedisZSet;

/**
 * Manages dynamic configuration settings for a Velo slot.
 */
public class DynConfig {
    private static final Logger log = LoggerFactory.getLogger(DynConfig.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final short slot;
    private final File dynConfigFile;
    private final OneSlot oneSlot;

    private final ConcurrentHashMap<String, Object> data;

    private interface DynConfigItem {
        Object parseAndValidate(@NotNull Object value);

        void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value);
    }

    private static void logSet(@NotNull String key, @NotNull Object value, short currentSlot) {
        log.warn("Dyn config set {}={}, slot={}", key, value, currentSlot);
    }

    /**
     * Dynamic config key controlling KV LRU miss admission sampling (1 = admit every miss, N &gt; 1 = admit 1 in N misses).
     */
    public static final String KV_LRU_ADMIT_EVERY_N_KEY = "kv_lru_admit_every_n";

    private static final Map<String, DynConfigItem> SUPPORTED_ITEMS = Map.ofEntries(
            Map.entry(KV_LRU_ADMIT_EVERY_N_KEY, new DynConfigItem() {
                @Override
                public Object parseAndValidate(@NotNull Object value) {
                    return parsePositiveInt(KV_LRU_ADMIT_EVERY_N_KEY, value);
                }

                @Override
                public void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value) {
                    logSet(KV_LRU_ADMIT_EVERY_N_KEY, value, currentSlot);
                }
            }),
            Map.entry(SocketInspector.MAX_CONNECTIONS_KEY_IN_DYN_CONFIG, new DynConfigItem() {
                @Override
                public Object parseAndValidate(@NotNull Object value) {
                    return parsePositiveInt(SocketInspector.MAX_CONNECTIONS_KEY_IN_DYN_CONFIG, value);
                }

                @Override
                public void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value) {
                    int maxConnections = (int) value;
                    MultiWorkerServer.STATIC_GLOBAL_V.socketInspector.setMaxConnections(maxConnections);
                    logSet(SocketInspector.MAX_CONNECTIONS_KEY_IN_DYN_CONFIG, value, currentSlot);
                }
            }),
            Map.entry(TrainSampleJob.KEY_IN_DYN_CONFIG, new DynConfigItem() {
                @Override
                public Object parseAndValidate(@NotNull Object value) {
                    var valueString = value.toString();
                    if (valueString.isBlank()) {
                        throw new IllegalArgumentException(TrainSampleJob.KEY_IN_DYN_CONFIG + " must not be blank");
                    }
                    return valueString;
                }

                @Override
                public void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value) {
                    ArrayList<String> keyPrefixOrSuffixGroupList = new ArrayList<>(Arrays.asList(((String) value).split(",")));
                    TrainSampleJob.setKeyPrefixOrSuffixGroupList(keyPrefixOrSuffixGroupList);
                    logSet(TrainSampleJob.KEY_IN_DYN_CONFIG, value, currentSlot);
                }
            }),
            Map.entry(BigKeyTopK.KEY_IN_DYN_CONFIG, new DynConfigItem() {
                @Override
                public Object parseAndValidate(@NotNull Object value) {
                    return parsePositiveInt(BigKeyTopK.KEY_IN_DYN_CONFIG, value);
                }

                @Override
                public void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value) {
                    oneSlot.initBigKeyTopK((int) value);
                    logSet(BigKeyTopK.KEY_IN_DYN_CONFIG, value, currentSlot);
                }
            }),
            Map.entry("type_zset_member_max_length", new DynConfigItem() {
                @Override
                public Object parseAndValidate(@NotNull Object value) {
                    return parsePositiveShort("type_zset_member_max_length", value);
                }

                @Override
                public void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value) {
                    RedisZSet.ZSET_MEMBER_MAX_LENGTH = (Short) value;
                    logSet("type_zset_member_max_length", value, currentSlot);
                }
            }),
            Map.entry("type_set_member_max_length", new DynConfigItem() {
                @Override
                public Object parseAndValidate(@NotNull Object value) {
                    return parsePositiveShort("type_set_member_max_length", value);
                }

                @Override
                public void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value) {
                    RedisHashKeys.SET_MEMBER_MAX_LENGTH = (Short) value;
                    logSet("type_set_member_max_length", value, currentSlot);
                }
            }),
            Map.entry("type_zset_max_size", new DynConfigItem() {
                @Override
                public Object parseAndValidate(@NotNull Object value) {
                    return parsePositiveShort("type_zset_max_size", value);
                }

                @Override
                public void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value) {
                    RedisZSet.ZSET_MAX_SIZE = (Short) value;
                    logSet("type_zset_max_size", value, currentSlot);
                }
            }),
            Map.entry("type_hash_max_size", new DynConfigItem() {
                @Override
                public Object parseAndValidate(@NotNull Object value) {
                    return parsePositiveShort("type_hash_max_size", value);
                }

                @Override
                public void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value) {
                    RedisHashKeys.HASH_MAX_SIZE = (Short) value;
                    logSet("type_hash_max_size", value, currentSlot);
                }
            }),
            Map.entry("type_list_max_size", new DynConfigItem() {
                @Override
                public Object parseAndValidate(@NotNull Object value) {
                    return parsePositiveShort("type_list_max_size", value);
                }

                @Override
                public void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value) {
                    RedisList.LIST_MAX_SIZE = (Short) value;
                    logSet("type_list_max_size", value, currentSlot);
                }
            }),
            Map.entry("repl_connect_timeout_millis", new DynConfigItem() {
                @Override
                public Object parseAndValidate(@NotNull Object value) {
                    return parsePositiveLong("repl_connect_timeout_millis", value);
                }

                @Override
                public void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value) {
                    // read lazily by the replication connect path, nothing to apply eagerly
                }
            }),
            Map.entry("keys.matchMaxCount", new DynConfigItem() {
                @Override
                public Object parseAndValidate(@NotNull Object value) {
                    return parsePositiveInt("keys.matchMaxCount", value);
                }

                @Override
                public void apply(short currentSlot, OneSlot oneSlot, @NotNull Object value) {
                    // global, read by every keys() call
                    ConfForGlobal.keysMatchMaxCount = (int) value;
                    logSet("keys.matchMaxCount", value, currentSlot);
                }
            })
    );

    private static final Set<String> INTERNAL_KEYS = Set.of(
            "masterUuid",
            "readonly",
            "canRead",
            "canWrite",
            "binlogOn",
            "testKey"
    );

    /**
     * Returns whether the given key is supported by dynamic configuration commands.
     *
     * @param key the dynamic configuration key
     * @return true if the key can be updated through dynamic configuration commands
     */
    public static boolean isSupportedKey(@NotNull String key) {
        return SUPPORTED_ITEMS.containsKey(key);
    }

    private static int parsePositiveInt(@NotNull String key, @NotNull Object value) {
        int valueInt;
        try {
            valueInt = Integer.parseInt(value.toString());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be an integer, given: " + value, e);
        }
        if (valueInt <= 0) {
            throw new IllegalArgumentException(key + " must be > 0, given: " + valueInt);
        }
        return valueInt;
    }

    private static short parsePositiveShort(@NotNull String key, @NotNull Object value) {
        int valueInt = parsePositiveInt(key, value);
        if (valueInt > Short.MAX_VALUE) {
            throw new IllegalArgumentException(key + " must be <= " + Short.MAX_VALUE + ", given: " + valueInt);
        }
        return (short) valueInt;
    }

    private static long parsePositiveLong(@NotNull String key, @NotNull Object value) {
        long valueLong;
        try {
            valueLong = Long.parseLong(value.toString());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be a long, given: " + value, e);
        }
        if (valueLong <= 0) {
            throw new IllegalArgumentException(key + " must be > 0, given: " + valueLong);
        }
        return valueLong;
    }

    /**
     * Returns the dynamic configuration value associated with the given key.
     *
     * @param key the key whose associated value is to be returned
     * @return the value associated with the specified key, or null if the key is not present
     */
    public Object get(@NotNull String key) {
        return data.get(key);
    }

    /**
     * Callback invoked after a dynamic configuration key is updated.
     */
    public interface AfterUpdateCallback {
        /**
         * Invoked after a dynamic configuration entry is updated.
         *
         * @param key   the key that was updated
         * @param value the new value for the key
         */
        void afterUpdate(@NotNull String key, @NotNull Object value);
    }

    private static class AfterUpdateCallbackInner implements AfterUpdateCallback {
        private final short currentSlot;
        private final OneSlot oneSlot;

        /**
         * @param currentSlot slot index corresponding to this dynamic configuration
         * @param oneSlot OneSlot instance associated with this dynamic configuration
         */
        public AfterUpdateCallbackInner(short currentSlot, OneSlot oneSlot) {
            this.currentSlot = currentSlot;
            this.oneSlot = oneSlot;
        }

        @Override
        public void afterUpdate(@NotNull String key, @NotNull Object value) {
            // Handle updates for specific keys
            switch (key) {
                case SocketInspector.MAX_CONNECTIONS_KEY_IN_DYN_CONFIG -> {
                    int valueInt = (int) value;
                    if (valueInt <= 0) {
                        log.error("Dyn config set max_connections ignored, invalid value={}, slot={}", value, currentSlot);
                    } else {
                        MultiWorkerServer.STATIC_GLOBAL_V.socketInspector.setMaxConnections(valueInt);
                        logSet(key, value, currentSlot);
                    }
                }
                case TrainSampleJob.KEY_IN_DYN_CONFIG -> {
                    ArrayList<String> keyPrefixOrSuffixGroupList = new ArrayList<>(Arrays.asList(((String) value).split(",")));
                    TrainSampleJob.setKeyPrefixOrSuffixGroupList(keyPrefixOrSuffixGroupList);
                    logSet(key, value, currentSlot);
                }
                case BigKeyTopK.KEY_IN_DYN_CONFIG -> {
                    oneSlot.initBigKeyTopK(Integer.parseInt(value.toString()));
                    logSet(key, value, currentSlot);
                }
                case "type_zset_member_max_length" -> {
                    RedisZSet.ZSET_MEMBER_MAX_LENGTH = Short.parseShort(value.toString());
                    logSet(key, value, currentSlot);
                }
                case "type_set_member_max_length" -> {
                    RedisHashKeys.SET_MEMBER_MAX_LENGTH = Short.parseShort(value.toString());
                    logSet(key, value, currentSlot);
                }
                case "type_zset_max_size" -> {
                    RedisZSet.ZSET_MAX_SIZE = Short.parseShort(value.toString());
                    logSet(key, value, currentSlot);
                }
                case "type_hash_max_size" -> {
                    RedisHashKeys.HASH_MAX_SIZE = Short.parseShort(value.toString());
                    logSet(key, value, currentSlot);
                }
                case "type_list_max_size" -> {
                    RedisList.LIST_MAX_SIZE = Short.parseShort(value.toString());
                    logSet(key, value, currentSlot);
                }
            }
        }
    }

    private final AfterUpdateCallback afterUpdateCallback;

    /**
     * Returns the callback invoked after dynamic configuration updates.
     *
     * @return the AfterUpdateCallback instance
     */
    public AfterUpdateCallback getAfterUpdateCallback() {
        return afterUpdateCallback;
    }

    /**
     * Returns the configured master UUID.
     *
     * @return the master UUID, or null if not set
     */
    public Long getMasterUuid() {
        Object val = get("masterUuid");
        return val == null ? null : Long.valueOf(val.toString());
    }

    /**
     * Updates the master UUID in dynamic configuration.
     *
     * @param masterUuid the UUID to set as the master
     * @throws IOException if an error occurs while writing to the configuration file
     */
    public void setMasterUuid(long masterUuid) throws IOException {
        update("masterUuid", masterUuid);
    }

    private volatile boolean readonly = false;
    private volatile boolean canRead = true;
    private volatile boolean canWrite = true;
    private volatile boolean binlogOn = false;
    private volatile int kvLruAdmitEveryN = 1;

    private void refreshCachedFlag(@NotNull String key, @NotNull Object value) {
        switch (key) {
            case "readonly" -> readonly = (boolean) value;
            case "canRead" -> canRead = (boolean) value;
            case "canWrite" -> canWrite = (boolean) value;
            case "binlogOn" -> binlogOn = (boolean) value;
            case KV_LRU_ADMIT_EVERY_N_KEY -> kvLruAdmitEveryN = (int) value;
            default -> {
            }
        }
    }

    /**
     * Returns the KV LRU miss admission sampling rate (1 = admit every miss, N &gt; 1 = admit 1 in N misses).
     *
     * @return the admission sampling interval (&gt;= 1)
     */
    public int getKvLruAdmitEveryN() {
        return kvLruAdmitEveryN;
    }

    /**
     * Returns whether the slot is configured as read-only.
     *
     * @return true if the slot is read-only, false otherwise
     */
    public boolean isReadonly() {
        return readonly;
    }

    /**
     * Updates the read-only flag for the slot.
     *
     * @param readonly the read-only status to set for the slot
     * @throws IOException if an error occurs while writing to the configuration file
     */
    public void setReadonly(boolean readonly) throws IOException {
        update("readonly", readonly);
    }

    /**
     * Returns whether reads are enabled for the slot.
     *
     * @return true if the slot is readable, false otherwise
     */
    public boolean isCanRead() {
        return canRead;
    }

    /**
     * Updates whether reads are enabled for the slot.
     *
     * @param canRead the readability status to set for the slot
     * @throws IOException if an error occurs while writing to the configuration file
     */
    public void setCanRead(boolean canRead) throws IOException {
        update("canRead", canRead);
    }

    /**
     * Returns whether writes are enabled for the slot.
     *
     * @return true if the slot is writable, false otherwise
     */
    public boolean isCanWrite() {
        return canWrite;
    }

    /**
     * Updates whether writes are enabled for the slot.
     *
     * @param canWrite the writability status to set for the slot
     * @throws IOException if an error occurs while writing to the configuration file
     */
    public void setCanWrite(boolean canWrite) throws IOException {
        update("canWrite", canWrite);
    }

    /**
     * Returns the configured {@code testKey} value.
     *
     * @return the value of testKey, defaulting to 10 if not set
     */
    @TestOnly
    public int getTestKey() {
        var obj = get("testKey");
        return obj == null ? 10 : (int) obj;
    }

    /**
     * Updates the {@code testKey} value.
     *
     * @param testValueInt the value to set for testKey
     * @throws IOException if an error occurs while writing to the configuration file
     */
    @TestOnly
    public void setTestKey(int testValueInt) throws IOException {
        update("testKey", testValueInt);
    }

    /**
     * Returns whether the binlog is enabled for the slot.
     *
     * @return true if the binlog is on, false otherwise
     */
    public boolean isBinlogOn() {
        return binlogOn;
    }

    /**
     * Updates whether the binlog is enabled for the slot.
     *
     * @param binlogOn the binlog status to set
     * @throws IOException if an error occurs while writing to the configuration file
     */
    public void setBinlogOn(boolean binlogOn) throws IOException {
        update("binlogOn", binlogOn);
    }

    /**
     * Loads or initializes dynamic configuration from the given JSON file.
     *
     * @param slot          slot index
     * @param dynConfigFile JSON file where the dynamic configuration is stored
     * @param oneSlot       OneSlot instance associated with this configuration
     * @throws IOException if an error occurs while reading from or writing to the configuration file
     */
    public DynConfig(short slot, @NotNull File dynConfigFile, @NotNull OneSlot oneSlot) throws IOException {
        this.slot = slot;
        this.dynConfigFile = dynConfigFile;
        this.oneSlot = oneSlot;
        this.afterUpdateCallback = new AfterUpdateCallbackInner(slot, oneSlot);

        if (!dynConfigFile.exists()) {
            Utils.writeAtomically(dynConfigFile, "{}".getBytes(StandardCharsets.UTF_8));
            this.data = new ConcurrentHashMap<>();
            log.info("Init dyn config, data={}, slot={}", data, slot);
        } else {
            @SuppressWarnings("unchecked")
            Map<String, Object> loaded = OBJECT_MAPPER.readValue(dynConfigFile, HashMap.class);
            this.data = new ConcurrentHashMap<>();
            if (loaded != null) {
                this.data.putAll(loaded);
            }
            log.info("Init dyn config, data={}, slot={}", data, slot);

            for (var entry : data.entrySet()) {
                var value = parseAndValidate(entry.getKey(), entry.getValue());
                entry.setValue(value);
                applyUpdate(entry.getKey(), value);
            }
        }
    }

    private static Object parseAndValidate(@NotNull String key, @NotNull Object value) {
        var item = SUPPORTED_ITEMS.get(key);
        if (item != null) {
            return item.parseAndValidate(value);
        }
        if (INTERNAL_KEYS.contains(key)) {
            return value;
        }
        throw new IllegalArgumentException("Unsupported dyn config key: " + key);
    }

    private void applyUpdate(@NotNull String key, @NotNull Object value) {
        refreshCachedFlag(key, value);
        var item = SUPPORTED_ITEMS.get(key);
        if (item != null) {
            item.apply(slot, oneSlot, value);
        } else {
            afterUpdateCallback.afterUpdate(key, value);
        }
    }

    /**
     * Validates, persists, and applies a dynamic configuration update.
     *
     * @param key   the key to update
     * @param value the new value for the key
     * @throws IOException if an error occurs while writing to the configuration file
     */
    public synchronized void update(@NotNull String key, @NotNull Object value) throws IOException {
        var valueToUpdate = parseAndValidate(key, value);
        var nextData = new HashMap<>(data);
        nextData.put(key, valueToUpdate);
        var bytes = OBJECT_MAPPER.writeValueAsBytes(nextData);
        Utils.writeAtomically(dynConfigFile, bytes);

        data.put(key, valueToUpdate);
        log.info("Update dyn config, key={}, value={}, slot={}", key, valueToUpdate, slot);

        applyUpdate(key, valueToUpdate);
    }

    /**
     * Returns a dynamic configuration entry parsed as a {@code long}.
     *
     * @param key          the key to retrieve
     * @param defaultValue the default value to return if the key is not found
     * @return the value associated with the key, or the default value if the key is not found
     */
    public long getLongValue(@NotNull String key, long defaultValue) {
        var val = get(key);
        return val == null ? defaultValue : Long.parseLong(val.toString());
    }
}
