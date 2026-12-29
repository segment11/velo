package io.velo.command;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.PathMatcher;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.activej.net.socket.tcp.ITcpSocket;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.jetbrains.annotations.VisibleForTesting;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

import io.velo.BaseCommand;
import io.velo.ShardOpts;
import io.velo.ShardStorage;
import io.velo.SlotHub;
import io.velo.Utils;
import io.velo.dyn.CachedGroovyClassLoader;
import io.velo.dyn.RefreshLoader;
import io.velo.ingest.ParquetGroupToValue;
import io.velo.persist.Wal;
import io.velo.rdb.RDBParser;
import io.velo.reply.AsyncReply;
import io.velo.reply.BulkReply;
import io.velo.reply.CommandResult;
import io.velo.reply.ErrorReply;
import io.velo.reply.MultiBulkReply;
import io.velo.reply.Reply;

/**
 * Handles Redis commands starting with letter 'I'.
 * This includes commands like INCR, INCRBY, INFO, etc.
 */
public class IGroup extends BaseCommand {
    static {
        CommandRegistry.register(new CommandEntry(
                "incr", 2,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@string", "@fast"),
                "string",
                "Increment the integer value of a key by one.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "incrby", 3,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@string", "@fast"),
                "string",
                "Increment the integer value of a key by the given amount.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "incrbyfloat", 3,
                Set.of("write", "denyoom", "fast"),
                1, 1, 1,
                Set.of("@write", "@string", "@fast"),
                "string",
                "Increment the floating point value of a key by the given amount.",
                "2.6.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "info", -1,
                Set.of("loading", "stale"),
                0, 0, 0,
                Set.of("@slow", "@dangerous"),
                "server",
                "Get information and statistics about the server.",
                "1.0.0", "O(1)"));
        CommandRegistry.register(new CommandEntry(
                "ingest", -7,
                Set.of("admin"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@slow"),
                "server",
                "Ingest files from a directory into Velo (Velo-specific).",
                "1.0.0", null));
        CommandRegistry.register(new CommandEntry(
                "ingest_sst", -2,
                Set.of("admin"),
                0, 0, 0,
                Set.of("@admin", "@dangerous", "@slow"),
                "server",
                "Ingest SST files into Velo (Velo-specific).",
                "1.0.0", null));
    }

    /**
     * Creates a new I-group command handler.
     *
     * @param cmd    the command string
     * @param data   the data array
     * @param socket the TCP socket
     */
    public IGroup(String cmd, byte[][] data, ITcpSocket socket) {
        super(cmd, data, socket);
    }

    /**
     * Parses slot information from the command.
     *
     * @param cmd        the command name
     * @param data       the command arguments
     * @param slotNumber current slot number
     * @return list containing slot with key hash, or empty list
     */
    @Override
    public ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        ArrayList<SlotWithKeyHash> slotWithKeyHashList = new ArrayList<>();

        switch (cmd) {
            case "incr", "incrby", "incrbyfloat" -> {
                if (data.length >= 2) {
                    slotWithKeyHashList.add(slot(data[1], slotNumber));
                }
            }
            case null, default -> {
            }
        }

        return slotWithKeyHashList;
    }

    /**
     * Handles the command and returns the reply.
     *
     * @return the reply for this command
     */
    @Override
    public CommandResult handle() {
        return switch (cmd) {
            case "incr" -> {
                if (data.length != 2) {
                    yield ErrorReply.FORMAT;
                }

                var dGroup = new DGroup(cmd, data, socket);
                dGroup.from(this);
                dGroup.setSlotWithKeyHashListParsed(this.slotWithKeyHashListParsed);

                yield dGroup.incrBy(1);
            }
            case "incrby" -> {
                if (data.length != 3) {
                    yield ErrorReply.FORMAT;
                }

                // redis parses the delta with string2ll semantics, java-only literals like +5, 05, -0 are
                // rejected (bug 79.8)
                if (!RDBParser.isRedisIntegerString(data[2])) {
                    yield ErrorReply.INVALID_INTEGER;
                }
                long by;
                try {
                    by = Long.parseLong(new String(data[2]));
                } catch (NumberFormatException e) {
                    yield ErrorReply.INVALID_INTEGER;
                }

                var dGroup = new DGroup(cmd, data, socket);
                dGroup.from(this);
                dGroup.setSlotWithKeyHashListParsed(this.slotWithKeyHashListParsed);

                // plumb the true increment, negating by would wrap for Long.MIN_VALUE (bug 79.2)
                yield dGroup.incrBy(by);
            }
            case "incrbyfloat" -> {
                if (data.length != 3) {
                    yield ErrorReply.FORMAT;
                }

                // redis parses the delta with string2ld/strtold semantics: no surrounding whitespace,
                // no trailing java suffix like d/f, while +1.5, .5, 05, 1e3 stay accepted (bug 79.8)
                if (!isRedisFloatString(data[2])) {
                    yield ErrorReply.INVALID_FLOAT;
                }
                double by;
                try {
                    by = Double.parseDouble(new String(data[2]));
                } catch (NumberFormatException e) {
                    yield ErrorReply.INVALID_FLOAT;
                }

                var dGroup = new DGroup(cmd, data, socket);
                dGroup.from(this);
                dGroup.setSlotWithKeyHashListParsed(this.slotWithKeyHashListParsed);

                yield dGroup.decrBy(0, -by, true);
            }
            case "info" -> info();
            case "ingest" -> ingest();
            case "ingest_sst" -> ingest_sst();
            // the command is not implemented, redis answers an unknown command error
            case null, default -> ErrorReply.UNKNOWN_COMMAND(cmd);
        };
    }

    private final CachedGroovyClassLoader cl = CachedGroovyClassLoader.getInstance();

    private static final java.util.regex.Pattern FLOAT_LITERAL_PATTERN =
            java.util.regex.Pattern.compile("[+-]?(\\d+(\\.\\d*)?|\\.\\d+)([eE][+-]?\\d+)?");


    /**
     * One slot's share of an ingest: how many keys it put and skipped, with the highest binlog LSN of its
     * writes so the request can attribute them.
     */
    private record IngestSlotResult(short slot, int put, int skip, long maxLsn) {
    }

    private CommandResult info() {
        var scriptText = RefreshLoader.getScriptText("/dyn/src/io/velo/script/InfoCommandHandle.groovy");

        var variables = new HashMap<String, Object>();
        variables.put("iGroup", this);
        return (CommandResult) cl.eval(scriptText, variables);
    }

    private static String getPairValue(String pair) {
        var index = pair.indexOf("=");
        if (index == -1) {
            return pair;
        }

        return pair.substring(index + 1);
    }

    /**
     * The decimal float literal forms redis string2ld()/strtold() accepts: an optional sign,
     * digits with an optional fraction, and an optional decimal exponent. Surrounding whitespace
     * and java-only suffixes like 1.5d are not valid float values for redis (bug 79.8).
     *
     * @param data the string bytes
     * @return true if the bytes are a canonical float literal
     */
    @VisibleForTesting
    static boolean isRedisFloatString(byte[] data) {
        return FLOAT_LITERAL_PATTERN.matcher(new String(data)).matches();
    }

    private CommandResult ingest() {
        // ingest dir=/tmp/velo/ingest/ file_pattern=test* file_format=json key_field=name key_prefix=test_ value_fields=*
        // ingest dir=/tmp/velo/ingest/ file_pattern=test* file_format=csv key_field_index=0 key_prefix=test_ value_fields_indexes=0,1,2,3
        // ingest dir=/tmp/velo/ingest/ file_pattern=test* file_format=parquet key_field=name key_prefix=test_ value_fields=* schema_file=test.schema
        if (data.length != 7 && data.length != 8) {
            return ErrorReply.FORMAT;
        }

        var dirPath = getPairValue(new String(data[1]));
        var filePattern = getPairValue(new String(data[2]));
        var fileFormat = getPairValue(new String(data[3]));
        var keyField = getPairValue(new String(data[4]));
        var keyPrefix = getPairValue(new String(data[5]));
        var valueFields = getPairValue(new String(data[6]));

        // only support csv, json or parquet
        var isCsv = "csv".equals(fileFormat);
        var isJson = "json".equals(fileFormat);

        int keyFieldIndex = 0;
        int[] valueFieldsIndexes;
        if (isCsv) {
            try {
                keyFieldIndex = Integer.parseInt(keyField);
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }

            var array = valueFields.split(",");
            valueFieldsIndexes = new int[array.length];
            try {
                for (int i = 0; i < array.length; i++) {
                    valueFieldsIndexes[i] = Integer.parseInt(array[i]);
                }
            } catch (NumberFormatException e) {
                return ErrorReply.INVALID_INTEGER;
            }

            // validate indexes before any write (bug 79.5), negative indexes are invalid for every row
            if (keyFieldIndex < 0) {
                return new ErrorReply("key_field_index: " + keyFieldIndex + " < 0");
            }
            for (int i = 0; i < valueFieldsIndexes.length; i++) {
                if (valueFieldsIndexes[i] < 0) {
                    return new ErrorReply("value_fields_indexes[" + i + "]: " + valueFieldsIndexes[i] + " < 0");
                }
            }
        } else {
            valueFieldsIndexes = null;
        }

        String[] valueFieldsArray;
        if (isJson) {
            valueFieldsArray = valueFields.split(",");
        } else {
            valueFieldsArray = null;
        }

        var dir = new File(dirPath);
        if (!dir.exists()) {
            return new ErrorReply("dir: " + dirPath + " not exists");
        }

        File[] files = dir.listFiles();
        if (files == null) {
            return new ErrorReply("dir: " + dirPath + " is empty");
        }

        // file_pattern is a shell glob, not a raw java regex — the documented form
        // file_pattern=test* must match test1.json (bug 79.4)
        PathMatcher pathMatcher;
        try {
            pathMatcher = FileSystems.getDefault().getPathMatcher("glob:" + filePattern);
        } catch (IllegalArgumentException e) {
            return new ErrorReply("file_pattern: " + filePattern + " is not a valid glob pattern, cause: " + e.getMessage());
        }

        ArrayList<File> list = new ArrayList<>();
        for (var file : files) {
            if (pathMatcher.matches(java.nio.file.Path.of(file.getName()))) {
                list.add(file);
            }
        }
        if (list.isEmpty()) {
            return new ErrorReply("dir: " + dirPath + " file_pattern: " + filePattern + " not match any file");
        }

        File schemaFile = null;
        MessageType schema = null;
        if (!isCsv && !isJson) {
            if (data.length != 8) {
                return ErrorReply.FORMAT;
            }

            schemaFile = new File(dir, getPairValue(new String(data[7])));
            if (!schemaFile.exists()) {
                return new ErrorReply("schema file: " + schemaFile.getAbsolutePath() + " not exists");
            }
            try {
                schema = MessageTypeParser.parseMessageType(Files.readString(schemaFile.toPath()));
            } catch (IOException e) {
                log.error("schema file={} read error", schemaFile.getAbsolutePath(), e);
                return new ErrorReply("schema file: " + schemaFile.getAbsolutePath() + " read error");
            }
        }

        log.warn("Ingest start, set bulk load to true");

        int finalKeyFieldIndex = keyFieldIndex;
        MessageType finalSchema = schema;
        // Hoist before the hand-off: reading `this` here is not a capture, and the per-slot lambda
        // must not reference the command instance (R1). The ingest streams every row of every file and
        // filters by slot, so the SlotWithKeyHash values are deliberately NOT precomputed — that would
        // parse each file twice (R2-N11).
        final short slotNumberFinal = slotNumber;
        final ShardOpts opts = shardOpts();
        var asyncReply = new AsyncReply();
        SlotHub.invokeAll(servicesSnapshot(), ctx -> {
            var oneSlot = ctx.slot();
            // put number + skip number
            int[] r = new int[2];
            long maxLsn = 0L;

            for (var file : list) {
                // re-arm bulk load for every file, the per-file finally below resets the flag
                // so only the first file would be bulk-loaded without this (bug 79.6)
                oneSlot.setBulkLoad(true);

                if (isCsv || isJson) {
                    var objectMapper = new ObjectMapper();
                    try (var br = new BufferedReader(new FileReader(file))) {
                        String line;
                        while ((line = br.readLine()) != null) {
                            if (isCsv) {
                                var lineArray = line.split(",");
                                if (finalKeyFieldIndex >= lineArray.length) {
                                    throw new IllegalArgumentException("key_field_index: " + finalKeyFieldIndex + " >= line_array.length: " + lineArray.length);
                                }
                                for (int i = 0; i < valueFieldsIndexes.length; i++) {
                                    if (valueFieldsIndexes[i] >= lineArray.length) {
                                        // descriptive per-line error instead of a raw array index exception (bug 79.5)
                                        throw new IllegalArgumentException("value_fields_indexes[" + i + "]: " + valueFieldsIndexes[i] + " >= line_array.length: " + lineArray.length);
                                    }
                                }

                                var key = keyPrefix + lineArray[finalKeyFieldIndex];
                                var slotWithKeyHash = BaseCommand.slot(key, slotNumberFinal);
                                if (slotWithKeyHash.slot() != oneSlot.slot()) {
                                    r[1]++;
                                    continue;
                                }

                                r[0]++;

                                String value;
                                // only treat as "the whole line" when every column is requested in order,
                                // a count equality alone stores unprojected columns (bug 79.3)
                                boolean allColumnsInOrder = valueFieldsIndexes.length == lineArray.length;
                                for (int i = 0; allColumnsInOrder && i < valueFieldsIndexes.length; i++) {
                                    allColumnsInOrder = valueFieldsIndexes[i] == i;
                                }
                                if (allColumnsInOrder) {
                                    value = line;
                                } else {
                                    var sb = new StringBuilder();
                                    for (int i = 0; i < valueFieldsIndexes.length; i++) {
                                        sb.append(lineArray[valueFieldsIndexes[i]]);
                                        if (i != valueFieldsIndexes.length - 1) {
                                            sb.append(",");
                                        }
                                    }
                                    value = sb.toString();
                                }
                                maxLsn = Math.max(maxLsn, ShardStorage.set(ctx, opts, value.getBytes(), slotWithKeyHash, 0, 0L, false));
                            } else {
                                // json
                                var map = objectMapper.readValue(line, HashMap.class);
                                if (!map.containsKey(keyField)) {
                                    throw new IllegalArgumentException("json file: " + file.getAbsolutePath() + " key_field: " + keyField + " not found");
                                }

                                var key = keyPrefix + map.get(keyField);
                                var slotWithKeyHash = BaseCommand.slot(key, slotNumberFinal);
                                if (slotWithKeyHash.slot() != oneSlot.slot()) {
                                    r[1]++;
                                    continue;
                                }

                                r[0]++;

                                String value;
                                if ("*".equals(valueFields)) {
                                    // documented form, all fields (bug 79.3)
                                    value = line;
                                } else {
                                    // only treat as "the whole line" when the requested names cover the record,
                                    // a count equality alone stores unprojected fields (bug 79.3)
                                    boolean allFieldsRequested = valueFieldsArray.length == map.size();
                                    for (int i = 0; allFieldsRequested && i < valueFieldsArray.length; i++) {
                                        allFieldsRequested = map.containsKey(valueFieldsArray[i]);
                                    }
                                    if (allFieldsRequested) {
                                        value = line;
                                    } else {
                                        var subMap = new HashMap<>();
                                        for (int i = 0; i < valueFieldsArray.length; i++) {
                                            subMap.put(valueFieldsArray[i], map.get(valueFieldsArray[i]));
                                        }
                                        value = objectMapper.writeValueAsString(subMap);
                                    }
                                }
                                maxLsn = Math.max(maxLsn, ShardStorage.set(ctx, opts, value.getBytes(), slotWithKeyHash, 0, 0L, false));
                            }
                        }
                    } catch (IOException e) {
                        log.error("read file error, file={}", file.getName(), e);
                    } finally {
                        oneSlot.resetWritePositionAfterBulkLoad();
                    }
                } else {
                    // parquet file
                    var objectMapper = new ObjectMapper();

                    var path = new Path(file.getAbsolutePath());
                    var readSupport = new GroupReadSupport();
                    ParquetReader.Builder<Group> readerBuilder = ParquetReader.builder(readSupport, path);
                    try (ParquetReader<Group> reader = readerBuilder.build()) {
                        Group group;
                        outer:
                        while ((group = reader.read()) != null) {
                            String key = null;
                            SlotWithKeyHash s = null;
                            HashMap<String, Object> map = new HashMap<>();
                            for (var field : finalSchema.getFields()) {
                                var fieldName = field.getName();
                                var fieldValue = ParquetGroupToValue.getFieldValue(group, fieldName, field);

                                if (fieldName.equals(keyField)) {
                                    key = keyPrefix + fieldValue;
                                    s = BaseCommand.slot(key, slotNumberFinal);
                                    if (s.slot() != oneSlot.slot()) {
                                        r[1]++;
                                        continue outer;
                                    }

                                    r[0]++;
                                }

                                map.put(fieldName, fieldValue);
                            }

                            if (key == null) {
                                throw new IllegalArgumentException("parquet file: " + file.getAbsolutePath() + " key_field: " + keyField + " not found");
                            }
                            maxLsn = Math.max(maxLsn, ShardStorage.set(ctx, opts, objectMapper.writeValueAsBytes(map), s, 0, 0L, false));
                        }
                    } catch (IOException e) {
                        log.error("read parquet file error, file={}", file.getName(), e);
                    } finally {
                        oneSlot.resetWritePositionAfterBulkLoad();
                    }
                }
            }

            return new IngestSlotResult(oneSlot.slot(), r[0], r[1], maxLsn);
        }).whenComplete((resultList, e) -> {
            if (e != null) {
                log.error("async all error={}", e.getMessage());
                asyncReply.completeExceptionally(Utils.wrapException("do sth in slots", e));
                return;
            }
            var replies = new Reply[resultList.size()];
            for (int i = 0; i < resultList.size(); i++) {
                var r = resultList.get(i);
                var str = "slot: " + i + " put: " + r.put() + " skip: " + r.skip();
                replies[i] = new BulkReply(str);
                // before asyncReply.complete: the completion publishes the attributions to the net worker
                recordWrite(r.slot(), r.maxLsn());
            }

            log.warn("Ingest end, bulk load flags reset by each slot");

            asyncReply.complete(new MultiBulkReply(replies));
        });
        return asyncReply;
    }

    private CommandResult ingest_sst() {
        // ingest_sst dir=/tmp/velo/rocks_db_dir/
        if (data.length != 2) {
            return ErrorReply.FORMAT;
        }

        var dirPath = getPairValue(new String(data[1]));
        var dir = new File(dirPath);
        if (!dir.exists()) {
            return new ErrorReply("dir: " + dirPath + " not exists");
        }

        File[] files = dir.listFiles();
        if (files == null) {
            return new ErrorReply("dir: " + dirPath + " is empty");
        }

        RocksDB db;
        try (var options = new Options()) {
            // options is native memory, it must be closed on every path (bug 79.7)
            db = RocksDB.open(options, dirPath);
            log.info("open rocks db success, dir={}", dirPath);
        } catch (RocksDBException e) {
            log.error("open rocks db error, dir={}", dirPath, e);
            return new ErrorReply("open rocks db error, dir: " + dirPath);
        }

        var dbClosed = new AtomicBoolean(false);
        Runnable closeDbOnce = () -> {
            if (dbClosed.compareAndSet(false, true)) {
                db.close();
                log.info("close rocks db, dir={}", dirPath);
            }
        };

        try {
            // try to iterate first 10000 keys
            final int batchSize = 10000;
            log.info("try to do iterate, only iterate first {} keys.", batchSize);

            try (var iterator = db.newIterator()) {
                iterator.seekToFirst();
                int count = 0;
                while (iterator.isValid() && count < batchSize) {
                    var keyBytes = iterator.key();
                    var valueBytes = iterator.value();
                    iterator.next();
                    count++;

                    if (count % 100 == 0) {
                        log.info("key={}, value bytes size={}", Wal.keyString(keyBytes), valueBytes.length);
                    }
                }
            }

            log.warn("Ingest sst start, set bulk load to true");

            final short slotNumberFinal = slotNumber;
            final ShardOpts opts = shardOpts();
            var slotsReply = new AsyncReply();
            SlotHub.invokeAll(servicesSnapshot(), ctx -> {
                var oneSlot = ctx.slot();
                oneSlot.setBulkLoad(true);

                // put number + skip number
                int[] r = new int[2];
                long maxLsn = 0L;
                try {
                    try (var it = db.newIterator()) {
                        it.seekToFirst();
                        while (it.isValid()) {
                            var keyBytes = it.key();
                            var valueBytes = it.value();

                            var slotWithKeyHash = BaseCommand.slot(keyBytes, slotNumberFinal);
                            if (slotWithKeyHash.slot() != oneSlot.slot()) {
                                r[1]++;
                            } else {
                                maxLsn = Math.max(maxLsn, ShardStorage.set(ctx, opts, valueBytes, slotWithKeyHash, 0, 0L, false));
                                r[0]++;
                            }

                            it.next();
                        }
                    }
                } finally {
                    oneSlot.resetWritePositionAfterBulkLoad();
                }
                return new IngestSlotResult(oneSlot.slot(), r[0], r[1], maxLsn);
            }).whenComplete((resultList, e) -> {
                if (e != null) {
                    log.error("async all error={}", e.getMessage());
                    slotsReply.completeExceptionally(Utils.wrapException("do sth in slots", e));
                    return;
                }
                closeDbOnce.run();

                var replies = new Reply[resultList.size()];
                for (int i = 0; i < resultList.size(); i++) {
                    var r = resultList.get(i);
                    var str = "slot: " + i + " put: " + r.put() + " skip: " + r.skip();
                    replies[i] = new BulkReply(str);
                    // before slotsReply.complete: the completion publishes the attributions to the net worker
                    recordWrite(r.slot(), r.maxLsn());
                }

                log.warn("Ingest sst end, bulk load flags reset by each slot");

                slotsReply.complete(new MultiBulkReply(replies));
            });

            // ensure the db is always closed once even if a slot worker or aggregate callback fails
            return new AsyncReply(slotsReply.getFuture().whenComplete((r, e) -> closeDbOnce.run()));
        } catch (Throwable t) {
            closeDbOnce.run();
            throw t;
        }
    }
}
