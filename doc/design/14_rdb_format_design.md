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

## Related Documents

- [Type System](/home/kerry/ws/velo/doc/design/03_type_system_design.md)
- [Command Processing](/home/kerry/ws/velo/doc/design/04_command_processing_design.md)
