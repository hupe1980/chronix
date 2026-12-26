+++
title = "Tune performance"
description = "Find out why Chronix is slow and fix it: what to measure, the settings that matter for writes, queries and memory, and benchmark results."
weight = 100
aliases = ["/docs/performance/"]
+++

The defaults suit a server or a workstation. Measure first, then change one setting at a time. For a small device, start with [Run on a gateway](@/guides/run-on-a-gateway.md).

## Find the bottleneck

| Symptom | Look at | Usual cause |
|---|---|---|
| Writes are slow | `chronix_wal_write_duration_seconds` | Each batch waits for a disk sync |
| Writes answer `503 BACKPRESSURE` | `chronix_memtable_memory_bytes` | Data arrives faster than it can be flushed |
| Writes slow down in waves | `chronix_compaction_backpressure_active` | Merging is behind |
| Queries are slow | `chronix_query_duration_seconds`, and `EXPLAIN` | The time range does not reach the scan, or too many series match |
| Queries wait | `chronix_query_slot_wait_timeouts_total` | All query slots are taken |
| Memory grows | `chronix_series_count` | A tag with too many values |

On a server, the bundled Grafana dashboards chart most of these.

## Faster writes

1. **Send batches.** A batch costs one sync however many points it holds. A
   thousand points per request is a good start.
2. **Write from several connections.** Their syncs are combined.
3. **Relax `wal_fsync_policy`**, if you can afford to lose the last seconds in a
   power cut: `periodic_1000` syncs once a second.
4. **Raise `max_memtable_memory`** when writes are refused in bursts.
5. **Raise `compaction_concurrency`** when merging is behind and cores are idle.

## Faster queries

1. **Limit the time range.** Chronix skips every segment outside it. Check that
   `EXPLAIN` shows the range you meant.
2. **Filter by tags.** They are indexed; fields are not, though a selective field
   filter still skips row groups.
3. **Select the columns you need.** Only those are read.
4. **Use a [rollup](@/guides/rollups-and-retention.md)** for long ranges. A year
   of minutes is 525 600 rows per series; a year of days is 365.
5. **Ask for the latest value with `last_value`**, and set
   `enable_last_value_cache` if you ask often.

## Keep cardinality low

Memory follows the number of series, not of points. Put values that never repeat,
such as a request ID, in a field. `GET /api/v1/status/tsdb` names the measurements
and tags that use the most: see [Cardinality](@/guides/operate.md#cardinality).

## Smaller files

Chronix chooses the [encoding](@/explanation/encoding.md) of each column by itself, and
numbers need no further compression. If much of your data is text, `compression = "zstd"`
with a higher `zstd_level` makes smaller segments and costs CPU when flushing and merging,
not when writing a point.

## Measured results

On an Apple M4 Pro with 48 GB of memory and the default configuration, where
every batch waits for a disk sync. Take them as an order of magnitude: your
disk decides the write figures.

### Ingestion

| Benchmark | Result |
|-----------|--------|
| `sustained_ingestion/1M_points_100_batches` | 1.32 s, or 760K points/sec from one writer |
| `concurrent_ingestion/2` | 1.8M points/sec |
| `concurrent_ingestion/4` | 2.2M points/sec |
| `concurrent_ingestion/8` | 3.2M points/sec |
| `insert_batch/10000` | 15.7 ms, or 640K points/sec |
| `flush_10K` | 62 ms: memtable to segment, encoded and synced |

Ingestion scales with concurrent writers until the shared log sync dominates.

### Queries

`one_series_hour` reads one series' 3,600 readings out of 50 series on disk. The
`query_latency` rows run over 100K points across 1,000 series.

| Benchmark | Result |
|-----------|--------|
| `one_series_hour/native` | 0.34 ms: every reading, as Arrow |
| `one_series_hour/sql_avg` | 0.55 ms: the average, in SQL |
| `one_series_hour/promql_range` | 0.57 ms: 240 steps of 15 seconds, in PromQL |
| `promql_instant_rate_100series` | 0.29 ms: `rate(m[5m])` over 100 series |
| `query_latency/lvc_lookup` | 350 ns; needs `enable_last_value_cache` |
| `query_latency/wide_query_100_series_24hr` | 2.3 ms |
| `query_latency/wide_query_all_series` | 4.4 ms |
| `latest_n/gateway_30d` | 0.4 ms: the newest 10 rows of 30 days of 50 series, because the scan stops after the newest bucket |
| `cardinality_stats/1m_series_limit_10` | 377 ms: `/api/v1/status/tsdb` over 1M series |
| `inspect/inspect_10k_segments` | 365 ms: `chronixd inspect` on 10,000 segments |

`parallelism/overlapping_8_segments` reads 400K points from one time range that
eight segments cover: 15 ms serial and 13 ms with one thread per core. Merging them
takes most of the time, so `open_small` reads serially and loses little.

### Analytics

| Benchmark | Result |
|-----------|--------|
| `sql_forecast/forecast_168pts_24h` | 0.35 ms: a day ahead from a week of hours, in SQL |
| `sql_anomaly/anomaly_score_720pts` | 0.63 ms |
| `zscore_detect_1m` | 180 ms, or 5.5M points/sec |
| `iqr_detect_1m` | 217 ms, or 4.6M points/sec |
| `ses_fit_10k` | 587 µs |
| `arima_111_fit_10k` | 573 µs |

### Run them yourself

```sh
cargo bench -p chronix               # write, query, SQL, PromQL
cargo bench -p chronix-encoding      # codec ratios and throughput
cargo bench -p chronix-analytics     # kernels, forecasting, detection
cargo bench -p chronixd              # HTTP and gRPC, end to end
```
