+++
title = "Physically delete one series interval"
description = "Remove selected rows from the live database and a local Parquet archive, repair materialised rollups and retain a verification receipt."
weight = 73
+++

Use `delete_series_physical` to reclaim one exact series within an inclusive interval in Unix nanoseconds. Include every tag, including the namespace when present. An empty tag set selects the untagged series.

Take the database offline and release other handles, streams and SQL sessions. The call consumes the sole writable handle.

```rust
use chronix::{Chronix, tags};
use chronix::prelude::{ChronixConfig, SeriesKey};
use std::path::Path;

let config = ChronixConfig::small("/var/lib/meter");
let key = SeriesKey::new("power", tags! { "host" => "meter-17" })?;
let db = Chronix::open(config.clone())?;
let archive = Path::new("/var/lib/meter-archive");
let receipt = db.delete_series_physical(&key, 1_000, 2_000, Some(archive))?;
let json = serde_json::to_string(&receipt)?;
// Save json in the caller's audit store before accepting new writes.
let db = Chronix::open(config)?;
```

Pass the existing local archive directory to include its Parquet files, or `None` for hot storage only. Keep both directories mounted and exclude external readers, writers and renames through recovery.

## Reading the receipt

| Field | What Chronix checked |
| --- | --- |
| `series`, `start_ns`, `end_ns` | Exact requested identity and inclusive bounds. |
| `segments` | Retired CSX files, relative to the live segments directory. Mixed segments preserve surviving rows and their ordering. |
| `rollup_buckets` | Repaired rollup names and bucket starts. |
| `wal_files` | WAL files that held selected rows or affected aggregates. Chronix flushes surviving writes before retiring them. |
| `archive_root`, `cold_files` | Canonical archive root and relative Parquet paths. Mixed objects retain their names. Empty objects are removed. |
| `segments_skipped`, `verified_at_ms` | Zero skipped segments and the Unix millisecond when Chronix verified durable cleanup. |

Chronix clears writable SQL scratch in `spill/` under the database lock and preserves permissions on replacement data files. Read-only processes use an external temporary directory with its own lifetime.

Allow space for one replacement alongside its original. Chronix scans the WAL, candidate hot segments and Parquet footers. Row groups without exact timestamp statistics require a read.

Parquet replacements retain column compression and buffer up to 65,536 rows per row group. Wide strings and dictionaries affect the memory those rows require. File replacement also synchronizes the parent directory to persist the name change. [Apache Arrow Parquet writer](https://docs.rs/parquet/60.2.0/parquet/arrow/arrow_writer/struct.ArrowWriter.html) · [Linux fsync(2)](https://man7.org/linux/man-pages/man2/fsync.2.html)

## Rollup and archive coverage

- Include `Count` alongside `Avg` or `Sum`. Chronix needs per-field counts and source history that reproduces the stored aggregate. Missing counts, insufficient history, or ambiguous hot/cold duplicates prevent repair. Supply archived source and target measurements in the same archive.
- Parquet objects require Chronix column roles. Migrate older objects using authoritative schemas. Archive measurement names accept ASCII letters, digits, hyphens, underscores and periods, excluding `.` and names containing `..`.
- Unreadable files, unexpected entries, symbolic links and multiply linked data files prevent a receipt. A hard-linked checkpoint must finish its retention lifecycle first.

## Resuming after an error

Chronix persists the plan and file inventory before rewriting. An interrupted rewrite blocks ordinary opens. Correct the storage error, then resume with the original configuration and archive directory.

```rust
let receipt = Chronix::resume_physical_delete(config.clone(), Some(archive))?;
```

Save the receipt securely. Its timestamp covers the managed filesystem namespace. Independent backups, exports, remote versions, snapshots, open external handles and flash-cell contents have separate lifetimes.
