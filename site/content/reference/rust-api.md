+++
title = "Rust API"
description = "The embedded Chronix API by task: open a database, write points, query with the builder, SQL or PromQL, delete data, and maintain the store."
weight = 100
aliases = ["/reference/embedded-api/"]
+++

Everything goes through one type, `Chronix`: a handle to an open data directory. This page lists what it does, by task. The [quickstart](@/learn/quickstart.md) has a complete program, and [docs.rs](https://docs.rs/chronix) documents every item.

```rust
use chronix::prelude::*;

let db = Chronix::open_small("/var/lib/chronix")?;

let key = SeriesKey::new("cpu", tags! { "host" => "srv1" })?;
db.insert(&Point::new(key, fields! { "usage" => 72.5 }, 1_700_000_000_000_000_000)?)?;

let plan = db.query().measurement("cpu").tag("host", "srv1").build()?;
let batch = db.execute(&plan)?; // an Arrow RecordBatch
```

## Open and close

| Call | |
|---|---|
| `Chronix::open_small(dir)` | The gateway preset: small memory budgets, serial reads |
| `Chronix::open(config)` | With a `ChronixConfig`, from `ChronixConfig::builder()` |
| `Chronix::open_with_pool(config, pool)` | Runs its parallel work on your Rayon pool |
| `db.close()` | Flushes, so that the next open replays nothing. Dropping the last handle does the same |

- `Chronix` is `Send + Sync` and cheap to clone; every clone is the same database.
- One process owns a directory. A second open fails instead of corrupting it.
- A built-in thread flushes, compacts, computes rollups and applies retention.
- `ChronixConfig::parallelism` is one budget for scans, SQL and analytics:
  `Serial`, `Auto` or `Threads(n)`.

## Write

| Call | |
|---|---|
| `insert(&point)` | One point |
| `insert_batch(&points)` | Many, with one log record; much faster than one by one |
| `backfill(&points)` | Points older than the out-of-order window |
| `declare_field(measurement, field, type)` | Fix a column's type before the first write, such as a decimal's scale |

`insert_batch` and `backfill` return an `InsertResult` with the number accepted
and each rejected point with its reason. `.into_complete()` turns a partial
result into an error. A write that would add a series beyond
`max_series_cardinality` fails with `CardinalityExceeded`; a full memtable fails
with `TransientOverload`, which is worth retrying.

## Query

| Call | Returns |
|---|---|
| `query()` | A `QueryBuilder`: `measurement`, `tag`, `field`, `range`, `last`, `aggregate`, `group_by`, `downsample`, `limit`, then `build()` |
| `execute(&plan)` | One `RecordBatch`, bounded by `max_query_result_bytes` |
| `execute_iter(&plan)` | An iterator of batches. It holds one time bucket at a time, so it can read more than fits in memory |
| `last_value(measurement, &tags)` | The newest point of one series; name **all** its tags |
| `sql(query)`, `sql_async(query)` | Arrow batches from [SQL](@/reference/sql.md). In async code use the second |
| `promql(query, at)`, `promql_range(query, start, end, step)` | A [PromQL](@/reference/promql.md) value |
| `promql_explain(…)` | What each step of a PromQL query read |

Times are nanoseconds since the Unix epoch, and `range(start, end)` includes
both ends. A query without matching rows returns an empty batch with the
measurement's columns.

`last_value` stops at the first row it finds. For a hot path, set
`enable_last_value_cache`: it then answers from memory.

## Analyse

| Call | |
|---|---|
| `auto_forecast(…)` | Forecast with the model that cross-validation picks |
| `forecast(…)`, `detect_anomalies(…)` | With a model or method you name |
| `preprocess(…)` | Fill gaps, smooth, decompose or resample a stored series |
| `declare_detector(…)` | A detector the database keeps and advances: [tutorial](@/learn/gateway.md) |

See [Forecast and detect anomalies](@/guides/forecast-and-detect.md).

## Roll up

`ensure_rollup(config)` declares a tier, `rollup(name, start, end)` reads it and
`refresh_rollup(name, start, end)` recomputes a range. See
[Rollups and retention](@/guides/rollups-and-retention.md).

## Delete and drop

| Call | Removes |
|---|---|
| `delete_series(measurement, &tags)` | One exact series; an empty tag map is the untagged one |
| `execute_delete(&request)` | Rows by tags and time; build the request with `delete_builder()` |
| `drop_measurement(name)` | A measurement, at once or after `soft_delete_ttl` |
| `restore_measurement(name)` | Undoes a drop that is still pending |
| `delete_series_physical(…)` | One series interval from every file, with a receipt: [guide](@/guides/physical-series-deletion.md) |
| `erase()` | The whole local database |

**Check the outcome.** `DeleteOutcome` and `DropMeasurementOutcome` have
`is_complete()`. It is false when a segment could not be read, or its files are
still in use, and matching data may then remain.

**A delete hides rows at once and frees disk later.** It is durable when the call
returns. The bytes go when compaction rewrites the segments that held them. A
point written after the delete is visible, even inside the deleted interval.

**`erase()` is for decommissioning.** It needs the only writable handle, consumes
it, and removes the log, the catalog, all segments and rollups. An interrupted
erase finishes at the next open. Backups, exports and remote archives are yours
to remove, and no filesystem call can certify what remains on the flash cells.

## Maintain

The maintenance thread calls these for you. Call them yourself to control when
the work happens, for example before a planned shutdown.

| Call | |
|---|---|
| `flush()` | Write memtables to segments |
| `compact()` | Flush, compute rollups and merge segments |
| `enforce_configured_retention()` | Drop what the retention settings no longer keep |
| `gc()` | Remove the files of retired segments |
| `check_writable()` | Whether a write would be accepted, and why not |
| `statistics()` | Series, segments and memory in use |
| `cardinality(limit, namespace)` | Which measurements and tags use the series budget |
| `backup(dir)`, `verify_backup`, `restore` | [Checkpoints](@/guides/backup-and-restore.md) |
| `export_parquet(&plan, path, &config)` | A query's rows as Parquet. `max_bytes` stops early and reports `truncated` |

## Observe and extend

- `subscribe(filter)` receives every write and delete (feature `streaming`).
- `register_udf` and `register_udaf` add your own SQL functions.
- `chronix::inspect::inspect(dir)` reports on a directory without opening it.
- `chronix::arrow` is the Arrow version the results use, so you need no second
  dependency.
