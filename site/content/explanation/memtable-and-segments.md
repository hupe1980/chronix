+++
title = "Memtable and segments"
description = "The in-memory memtable and the columnar .csx segment format: time shards, flush, tags once per series, row groups, statistics and checksums."
weight = 40
aliases = ["/internals/memtable/", "/internals/segments/"]
+++

New points live in memory, sorted, until enough of them have arrived to be worth a file.
That structure is the **memtable**; the file is a **segment** (`.csx`): immutable,
columnar and compressed. This page explains how points get from one to the other and how
a segment is laid out so that a query can skip most of it.

## The memtable

A memtable is a concurrent skip list ordered by series and time. Writers insert without
waiting for each other, readers scan it in order at the same time, and a flush walks it
once from start to end. A second write to the same series and timestamp replaces the first
point, all its fields included.

### Time shards

There is one memtable per **time shard**, one hour wide by default. A point goes to the
shard its timestamp falls in, so each segment covers a clean time range and a time filter
can skip whole files.

```text
11:00–12:00  shard ── late points, still accepted
12:00–13:00  shard ── late points, still accepted
13:00–14:00  shard ── now
```

The newest shard and `ooo_shard_tolerance` older ones (2 by default) accept writes. An
older point is refused with an error that names `backfill`, which has no such limit. A
timestamp more than `future_write_tolerance` (one hour) ahead of the clock is refused on
every path.

### From memory to disk

A shard is flushed when the memtables together exceed `memtable_flush_threshold`, or when
it is too old to receive live writes. An open shard otherwise stays in memory, where the
[write-ahead log](@/explanation/wal.md) already protects it.

1. The memtable is swapped for an empty one. Writers continue; the frozen one still
   answers queries.
2. The maintenance thread writes it as one segment per measurement, to a temporary
   file that is synced and renamed.
3. The catalog records the segments, and the log is truncated up to them.
4. The frozen memtable is dropped.

If unflushed data reaches `max_memtable_memory`, writes are refused with a retryable
error until a flush makes room.

## The segment file

```text
┌──────────────────────────────────────────────────┐
│ Header     magic "CHXS", format version,         │
│            time range, row and series counts     │
├──────────────────────────────────────────────────┤
│ Series     one row for each series: its tags     │
├──────────────────────────────────────────────────┤
│ Row group  runs │ _time │ field blocks           │   up to 65,536 rows
│ Row group  runs │ _time │ field blocks           │
│ …                                                │
├──────────────────────────────────────────────────┤
│ Metadata   per column: name, type, role;         │
│            per block: encoding, position,        │
│            checksum, smallest and largest value  │
├──────────────────────────────────────────────────┤
│ Footer     metadata position and checksum        │
└──────────────────────────────────────────────────┘
```

**Columns, not rows.** Values of one kind sit together, which is what lets a
[codec](@/explanation/encoding.md) shrink them, and a query reads only the columns it
names.

**Sorted by series, then time.** One device's history is a few neighbouring blocks.

**Tags once per series.** Every row of a series has the same tags, so a segment stores
them once, and each row group says how many of its rows belong to which series. A tag
filter is answered on the list of series: the rows of the others are never decoded.

**Row groups** are the unit of skipping and of memory. Each block's metadata holds its
smallest and largest value, so `usage > 90` passes over every row group whose largest
`usage` is lower, without decoding anything.

**Checksums.** Every block has its own, checked when the block is read; the metadata's is
checked when the file is opened. A damaged block is an error that names it, not a wrong
answer, and opening a large file does not read all of it.

**Memory-mapped.** Segments are read through the page cache; nothing is copied into a
cache of Chronix's own.

Beside each segment is a small `.series` file listing its series, so opening a database
does not open every segment. It is rebuilt if it is missing.

## Related

- [Storage engine](@/explanation/storage.md)
- [Compaction](@/explanation/compaction.md)
- [Query execution](@/explanation/query.md)
