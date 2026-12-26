+++
title = "Run on a gateway"
description = "Fit Chronix on a 512 MB gateway: the small preset, memory budgets, fsync on flash, serial reads and the numbers to expect."
weight = 90
+++

On a memory-constrained gateway, open the database with `Chronix::open_small`. It presets
small memtables, one compaction worker, serial reads and a log sync every five seconds for
a box with 512 MB. For `chronixd`, set the same under `[database]`:

```toml
[database]
memtable_flush_threshold = 8388608  # 8 MiB
max_memtable_memory = 25165824      # 24 MiB
wal_max_file_size = 8388608         # 8 MiB: a short replay after a crash
wal_fsync_policy = "periodic_5000"
cdc_capacity = 4096
compaction_concurrency = 1
parallelism = "serial"
```

Then measure your own workload on the device, as [Edge budget](@/guides/edge-budget.md)
describes.

## Fewer writes to flash

`wal_fsync_policy` decides when a write is acknowledged:

| Policy | A power cut can lose | Syncs |
|---|---|---|
| `per_batch` (default) | nothing acknowledged | one per batch |
| `periodic_5000` (`open_small`) | the last 5 seconds | one every 5 s |

If those five seconds matter, set `per_batch` and write larger batches: 50 readings in one
batch cost one sync.

[Encrypting a column](@/reference/security.md#field-level-encryption) adds no measurable
cost to a write; the sync dominates.

## Build for the CPU

Rust's baseline for aarch64 Linux leaves out the CRC-32C instruction, which Chronix uses
for every checksum. Every 64-bit Raspberry Pi and current ARM server has it. The released
`chronixd` binaries use it; enable it in your own build:

```sh
RUSTFLAGS="-C target-feature=+crc" cargo build --release --target aarch64-unknown-linux-musl
```

## Memory

### What the engine holds

`DatabaseStatistics::resident_memory_bytes()` is the sum of three terms, each
reported separately and each exported as a gauge:

| Term | Gauge | Grows with |
|---|---|---|
| Memtables | `chronix_memtable_memory_bytes` | Unflushed rows; bounded by `max_memtable_memory` |
| WAL writer buffer | `chronix_wal_buffer_bytes` | Fixed |
| Catalog, schemas, tombstones | `chronix_catalog_memory_bytes` | Segment count; reclaimed by compaction |

Two things are not in that sum:

- **A query's working set.** DataFusion allocates against its own pool,
  bounded by `per_query_memory_limit` (256 MiB by default). On a small box
  this is the term that dominates, and it is the one to lower first.
- **The CDC event bus.** Its broadcast ring is allocated on the first
  subscription and sized by `cdc_capacity` — 65 536 events (~7 MiB) by
  default, 4 096 under `open_small`. A deployment that never reads the CDC
  stream pays nothing for it.

### Measured

`examples/gateway_footprint.rs` runs a small gateway's workload — 50 series
at 1 Hz for an hour, a 1 s → 1 min → 15 min rollup cascade, then the SQL and
PromQL a dashboard would issue:

```text
MiB                                      heap  memtable    WAL  catalog
open_small                                0.1       0.0   0.06     0.00
180 000 points written                    6.2       6.0   0.06     0.00
flushed                                   0.2       0.0   0.06     0.00
3300 rollup points materialised           1.1       0.8   0.06     0.00
SQL group-by, 15-minute view, PromQL      1.3       0.8   0.06     0.00

peak heap 14.7 MiB
```

The peak is the flush: one Arrow batch and the encoder's scratch space, both freed
afterwards. The whole process, with SQL compiled in, stays near 61 MiB resident.

### A declared detector's pass

Scoring one minute of 50 series at 1 Hz and writing the 3,000 verdicts takes about
17 ms on an Apple M4 Pro, and 20 ms with a quarter-hour season in local time
(`detector_pass` in `chronix_bench`). Writing the verdicts is most of it. At one pass a
minute, that is 0.03 % of one core.

### Server-side budgets

| Setting | Bounds | Start with |
|---|---|---|
| `max_memtable_memory` | Unflushed data | 64–256 MB; more with many series |
| `per_query_memory_limit` | One query's working set | 64–256 MB |
| `max_concurrent_queries` | How many of those exist at once | The cores you can spare |
| `compaction_concurrency` | Parallel merges, each with its own buffers | 1 on a gateway |

Segment files are memory-mapped, so the operating system caches what is read
often. That memory counts as resident but is given back under pressure.
