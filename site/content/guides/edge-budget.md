+++
title = "Measure an edge resource budget"
description = "Size a household store from measured resident memory, retained files, daily writes and restart tests."
weight = 91
+++

The small preset uses one-hour shards. On an Apple M4 Pro with 48 GiB RAM and an internal APFS SSD (macOS 27.2.1, arm64, December 11, 2026), the store retained all **4,500,000 raw observations** in its 25-hour window and all **5,256,000 quarter-hour means** in its 1,095-day window.

| Measurement | 1 h shards (default) | 2 h shards |
| --- | ---: | ---: |
| Peak RSS during seed / day / verification (MiB) | 218.1 / 245.9 / 166.6 | 188.5 / 188.7 / 129.1 |
| Logical file lengths after close (MiB) | 55.8 | 36.4 |
| Allocated storage after close (MiB) | 218.8 | 121.2 |
| Bytes written during the event-day | 71,528,448 | 69,951,488 |
| Compactions / WAL syncs before close | 24 / 87 | 24 / 56 |
| Raw rows retained before cutoff | 180,000 | 360,000 |
| Aggregate rows retained before cutoff | 0 | 0 |

Retention removes whole segments. Shorter shards limit how much raw data can straddle the cutoff. The larger number of files costs filesystem blocks and startup work.

## Process-kill recovery with one-hour shards

After each cut, the harness reopened the populated store and checked timestamps, meter identities, values and batch continuity. Each trial acknowledged four batches of 50 readings. Times are single warm-cache observations on a shared host.

| Killed immediately after | Rows lost / 200 | WAL records replayed | Open (ms) | Open through first verified read (ms) |
| --- | ---: | ---: | ---: | ---: |
| Periodic WAL acknowledgement | 200 | 0 | 3,438.0 | 3,438.2 |
| Per-batch WAL acknowledgement | 0 | 4 | 3,575.7 | 3,576.2 |
| Flush (periodic WAL) | 0 | 0 | 3,380.3 | 3,380.9 |
| Compaction (periodic WAL) | 0 | 1 | 3,193.7 | 3,194.0 |

## Reproduce

```sh
cargo build --locked --release -p chronix --no-default-features --example edge_budget
python3 scripts/edge-budget.py --work-dir /path/on/target/filesystem > edge-budget.jsonl
```

The worker seeds old aggregates in batches of 4,800 and materializes real means for the newest 25 raw hours. It then writes 4,320,000 more readings, 50 per second of event time. The fixture shares a deterministic signal across meters with per-meter offsets, rounded to 0.01 W. It flushes every 15 event-minutes, refreshes rollups and compacts hourly, and runs retention and GC before close. It uses serial execution, one compaction worker, a 24 MiB memtable budget, 16 MiB cache, five-second periodic WAL sync and zero out-of-order shard tolerance.

Peak RSS covers the entire worker. macOS reports its `ri_diskio_byteswritten`, including WAL, catalog and compaction writes. Linux reports `write_bytes`, `cancelled_write_bytes` and `wchar` separately. Use `--pace-day` to measure a full wall-clock day on the target device, `--shard-hours 2` for the shard comparison or `--cuts-only` for a fresh-store recovery check. Linux requires procfs and `findmnt`. Physical NAND wear and power-loss recovery need device instrumentation and a power-cut rig. [Linux process counters](https://man7.org/linux/man-pages/man5/proc_pid_io.5.html) · [Darwin resource counters](https://developer.apple.com/documentation/kernel/rusage_info_v2).
