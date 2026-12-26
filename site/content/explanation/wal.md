+++
title = "Write-ahead log"
description = "How the Chronix WAL makes acknowledged writes durable: fsync policies, group commit, record format, replay, and what happens when the disk fails."
weight = 30
aliases = ["/internals/wal/"]
+++

Every write is appended to the write-ahead log (WAL) before it reaches the
memtable. After a crash, opening the database replays the log, so a write that
was acknowledged as durable is there. When it becomes durable is your choice:

| `wal_fsync_policy` | Syncs | A power cut can lose |
|---|---|---|
| `per_write` | before every write returns | nothing acknowledged |
| `per_batch` (default) | before every write returns, one sync shared by concurrent writers | nothing acknowledged |
| `periodic_<ms>` | on a timer | the last `<ms>` of writes |

`ChronixConfig::small` uses `periodic_5000`: fewer syncs are what keep write
amplification off eMMC and SD cards. A process crash without a power cut loses
nothing that already reached the operating system.

## Group commit

Under `per_batch`, concurrent writers append their records and then share one
`fsync`. The first to arrive syncs for all of them; the others wait and return
together. A waiter whose leader has not finished after
30 s syncs itself.

## Replay

Data files are never changed in place, so recovery only redoes: it reads the log
from the point the last flush covered and applies each record again. A record
that also reached a segment is harmless, because the same series and timestamp
collapse to one row.

An incomplete record at the end of the log is a write the crash cut short; it was
never acknowledged as durable and is dropped. A record elsewhere that fails its
checksum is skipped, logged and counted in `chronix_wal_corrupted_records_total`:
that is damage, and worth an alert.

A batch is one record under one checksum, so it is recovered whole or not at all.

**Deletes and schema changes are not in the log.** Both live in the catalog,
which is synced first. A delete flushes the memtable before it runs, so replay
never brings a deleted point back.

## Truncation

Files rotate at `wal_max_file_size` (32 MiB). Once every shard has been flushed
past a file's last record, the file is deleted. If `wal_max_unflushed` files (4)
are waiting, writes are refused until a flush frees one.

## When the disk fails

- **A write fails** (a full disk, for example): the log rewinds to the last
  synced position, the caller gets the error, and the next write succeeds as
  soon as there is space. No restart is needed.
- **An `fsync` fails:** the log refuses every later write. The kernel may have
  dropped the unsynced pages and cleared the error, so retrying could report
  success over lost data. Close and reopen the database; opening checks what is
  on disk. Until then writes return `PersistentOverload`, and `/ready` reports
  the server as not ready.

## File format

A file is named `wal_<first sequence>.cxwl` and starts with the magic `CHXW` and
the [format version](@/explanation/storage.md#on-disk) as a `u16`. Records
follow:

| Field | Bytes | |
|---|---|---|
| CRC-32C | 4 | over everything after it |
| Length | 4 | of the payload; at most 256 MiB, and never more than the file has left |
| Sequence | 8 | increases by one per record |
| Type | 1 | `0` one point, `1` a batch |
| Payload version | 1 | `1` |
| Payload | length | `postcard`-encoded, LZ4-compressed by default |

With [field encryption](@/guides/secure-a-server.md), encrypted columns are
sealed in the log as well, so no plaintext reaches the disk.

## Related

- [Storage engine](@/explanation/storage.md)
- [Memtable and segments](@/explanation/memtable-and-segments.md)
- [Configuration](@/reference/configuration.md)
