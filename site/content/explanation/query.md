+++
title = "Query execution"
description = "How a Chronix query runs: which segments and row groups it skips, the inverted tag index, scans in bounded memory, and SQL on DataFusion."
weight = 90
aliases = ["/internals/query-engine/", "/internals/indexing/", "/reference/indexing-and-query/", "/internals/caching/"]
+++

A query reads as little as it can. It narrows the measurement's segments by
time, tag index, series bloom and column statistics; inside each surviving
segment it skips row groups by time, series and value range; and only then
decodes the projected columns. Scans run in bounded memory, one time-disjoint
bucket at a time. SQL is DataFusion on top of the same scan; PromQL and the
native `QueryBuilder` use it directly.

## Pruning, level by level

| Level | Uses | Skips | Metric |
|---|---|---|---|
| Segment: time | the catalog entry's `[min, max]` timestamp | segments outside the range | `chronix_segments_pruned_by_time_and_index_total` |
| Segment: tags | the inverted tag index | segments it can prove lack a filtered `key=value` | (same) |
| Segment: series | a bloom filter of the segment's series keys | segments without the queried series | — |
| Segment: stats | per-column catalog statistics | segments whose filtered tag column is all null | — |
| Row group: time | smallest and largest timestamp | row groups outside the range | `chronix_segment_row_groups_skipped_total{by="time"}` |
| Row group: tags | the segment's series list | row groups without a matching series, exactly | `…{by="tag"}` |
| Row group: fields | smallest and largest value | row groups a numeric predicate rules out | `…{by="field"}` |
| Row group: presence | null counts | row groups where a required field is always null | `…{by="presence"}` |

`Chronix::execute_with_stats` returns `PruningStats` beside the result —
`segments_total`, `pruned_by_time`, `pruned_by_bloom`, `pruned_by_stats`,
`segments_remaining` — so a slow query can be explained. `EXPLAIN` in SQL and
the PromQL explain route show the same plan from the outside.

**Pruning only ever fails towards more work.** The tag index is derived state,
updated after the catalog, so a segment can be queryable before it is indexed.
The index therefore answers the negative question — *can it prove this segment
lacks a pair?* — and a segment it has not seen is scanned, not skipped. Value
ranges follow the same rule: a decimal predicate's bounds are widened by one
mantissa unit, so a value binary floating point cannot represent exactly never
prunes the row group that holds it.

### The structures behind it

- **Catalog.** Every segment's measurement, time range, row count, size and
  per-column statistics. Crash-safe through an append-only manifest with
  CRC-32C framing and periodic snapshots; open replays the snapshot and the
  manifest after it.
- **Series blooms and the tag index.** Rebuilt at open from each segment's
  `.series` sidecar — the segment's distinct series keys — so nothing decodes a
  segment to start. A missing or corrupt sidecar is rebuilt once from the
  segment's tag columns. The blooms use double hashing (two hashes produce all
  *k* positions) at a 1 % target false-positive rate.
- **Row-group metadata.** Each column block carries its smallest and largest
  value and its null count. A validity bitmap stored unencrypted
  answers "does this field have a value here?" without decoding or decrypting
  it, which is what keeps `/labels` exact.

## Bounded-memory scans

Segments are written series-major, so their row groups are not in time order
and cannot be merged lazily row group by row group. Time-partitioned segments
rarely overlap, though, so `execute_iter` groups the surviving segments into
**time-disjoint buckets** and merges one bucket at a time: memory is the
largest bucket, not the result. Segments that all overlap become one bucket —
slower, never wrong.

| Plan | Peak memory |
|---|---|
| Scan | one bucket plus one 64 Ki-row output chunk |
| Aggregate | one accumulator per group and field |
| Downsample | one open time bucket |
| Limit | the rows taken; stopping the iterator stops the reads |

Within a bucket one sort by time and series resolves duplicates **last write wins** per
series and timestamp. Distinct series that share a timestamp are never merged.
`export_parquet` drives the same iterator, so a gateway can export a window
larger than its memory; `execute_stream` collects it and enforces
`max_query_result_bytes`.

**Order and limits.** The scan's output is ascending in `_time`, and SQL knows
it: `ORDER BY _time [DESC] LIMIT n` is answered by the scan itself — descending
reads walk the buckets newest first — so "the latest ten rows" reads one bucket,
not the table.

**Parallelism.** How many threads a scan may use is the database's
`parallelism` setting: serial in `ChronixConfig::small`, otherwise the scan reads
a bucket's segments in parallel. Segments are memory-mapped; the page cache is
shared by every reader.

## The native query API

`QueryBuilder` builds three plan shapes over a scan:

```rust
let plan = QueryBuilder::new()
    .measurement("cpu")
    .tag("host", "web-01")
    .range(start, end)
    .aggregate(AggFn::Mean)
    .group_by(&["region"])
    .build()?;
```

| Plan | Result |
|---|---|
| `Scan` | the rows, time-ordered and deduplicated |
| `Aggregate` | `Sum`, `Min`, `Max`, `Mean`, `Count`, `First`, `Last` over the range, optionally grouped by tags |
| `Downsample` | the same functions per time bucket, using the `TimeBucket` calendar SQL and rollups share |

`First` and `Last` pick by timestamp, not by arrival order.

## SQL

Chronix uses [Apache DataFusion](https://datafusion.apache.org/) for SQL. Each measurement is a table in the
caller's namespace.

- **The scan** (`ChronixExec`): time-range and tag filters, projection, field
  predicates for value ranges, the `_time` ordering above, and statistics for the
  optimizer.
- **Bounded memory:** a fair spill pool of `per_query_memory_limit` (256 MiB by
  default), spilling to a directory under the data directory, and
  `target_partitions` equal to the parallelism budget.
- **Epoch literals:** `WHERE _time >= 1700000000000000000` is rewritten to a
  timestamp literal before type coercion, so integer epochs work as they do on
  every other surface.
- **Read-only HTTP:** `/api/v1/chronix/sql` refuses DDL, DML, `COPY` and
  session statements at the logical plan, including inside `EXPLAIN`.
- **Discovery:** `SHOW TABLES`, `SHOW COLUMNS` and `information_schema` answer
  from the namespace's own measurements only.
- **Functions:** time bucketing, counter rates, rolling statistics, STL,
  forecasting and anomaly scores — see the [SQL reference](@/reference/sql.md).

## Caches

There is no cache of decoded blocks to size. Segments are memory-mapped, so the operating
system's page cache keeps what is read often, shared by every query and given back when
something else needs the memory.

The **last-value cache** (`enable_last_value_cache`, off by default) holds the newest
point of each series, for dashboards that show current values. It is updated on insert
and drops a series when a delete or retention removes it.

## Related

- [Storage](@/explanation/storage.md) — segments, compaction and the catalog
- [SQL reference](@/reference/sql.md)
- [Performance tuning](@/guides/tune-performance.md)
