# Velo RDB Format Design

## Overview

RDB support is implemented around
[`RDBParser`](/home/kerry/ws/velo/src/main/java/io/velo/rdb/RDBParser.java)
and import helpers under [`io/velo/command`](/home/kerry/ws/velo/src/main/java/io/velo/command).

The current implementation is focused on parsing and importing Redis RDB data, not on being a complete
drop-in replacement for every Redis RDB feature.

## Version Support

`RDBParser` currently defines:

- minimum version `6`
- target/current version `11`

## Supported Value Families

The parser contains handlers for:

- string
- list
- set
- zset
- hash

It also supports several Redis compact encodings, including:

- ziplist-backed forms
- listpack-backed forms
- intset
- quicklist
- LZF-compressed strings

## Unsupported Areas

The parser explicitly rejects stream encodings with an exception in the current code.
Design docs should therefore not claim stream import support.

## Import Path

Import-related classes include:

- [`RDBImporter`](/home/kerry/ws/velo/src/main/java/io/velo/command/RDBImporter.java)
- [`VeloRDBImporter`](/home/kerry/ws/velo/src/main/java/io/velo/command/VeloRDBImporter.java)
- [`MyRDBVisitorEventListener`](/home/kerry/ws/velo/src/main/java/io/velo/command/MyRDBVisitorEventListener.java)

These classes bridge parsed RDB entries into the normal Velo slot and command infrastructure.

`load-rdb` checks the file on the slot worker that received the command and hands the parse to one daemon
`load-rdb` thread, so loads run one after another and never occupy a slot worker. Every parsed key is handed off to
its slot owner with `SlotHub.invokeFuture`; once `MyRDBVisitorEventListener.MAX_IN_FLIGHT_WRITES` (1 000) writes are
in flight the parse waits for that window, so a large file never queues its whole content on the slot workers. The
reply comes after the last write: the number of loaded keys, or the error of the parse or of a write — a listener
exception on the parse thread is reported, not swallowed. Every written slot is attributed on the request before the
reply completes, so a `WAIT` of the same client covers the loaded keys.

A key larger than the replicator's batch size (10 000 entries) arrives as several consecutive batched events. The
listener accumulates the batches of one key on the parse thread — for every container type, list, member-together
hash, split hash, set and zset — and writes once on the last batch, so the key is written whole and counted once.
A split hash stores every field value under its `h_f_` key, then the field index `h_k_` once with the fields of all
batches and their cached per-field TTLs; the key-level expiry of the RDB entry is written on every container — the
member-together hash, the split hash index, the set and the zset — and bounds every field value of a split hash,
because the direct field reads (`HGET`, `HMGET`, `HEXISTS`) bypass the index. A field without a TTL arrives with a
null expire and is stored without one.

## Related Documents

- [Type System](/home/kerry/ws/velo/doc/design/03_type_system_design.md)
- [Command Processing](/home/kerry/ws/velo/doc/design/04_command_processing_design.md)
