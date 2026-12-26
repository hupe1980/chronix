# Changelog

Notable changes to Chronix, in [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)
format. Before 1.0 a breaking change bumps the minor version and a fix the patch.

## [0.15.0] - 2026-12-26

Corrects forecasts after an outage, rolling statistics after a spike and the streaming CUSUM
threshold, shows a missing Kafka permission in the connector status, and joins every request
to the caller's trace. The distributed cluster tier is removed. The on-disk format is
unchanged: a 0.14 directory opens as it is.

### Breaking changes

- The cluster crates and the `chronixd-cluster` binary are removed from the repository; tag
  `v0.14.0` keeps them. They were never published. `[cluster]` is an unknown configuration section.
- Cedar actions removed: `ManageNodes`, `ManageRegions`, `ManageCluster`, `ViewCluster`. A policy
  that names one stops the server from starting.
- `chronixd` library: `ClusterConfig`, `ClusterMode`, `ClusterTlsConfig`, `load_cluster_client_tls`,
  `load_cluster_server_tls` and, in `otel`, `extract_trace_context`, `inject_trace_context`,
  `make_trace_interceptor`, `with_trace_context`, `is_otel_active` and `replace_tracer_provider`
  are removed.
- `chronix-analytics`: `anomaly::batch` and the composite signal types (`CompositeSignalEngine`,
  `CompositeSignalRule`, `AnalyticsResults`, `signal_channel`) are removed. Use triggers for
  conditions over several series.
- Crate feature `webhook`: `streaming` and `pipeline` no longer include webhook delivery, so the
  change feed builds without an HTTP client. Enable `webhook` for `DELIVER webhook(…)`; `chronixd`
  always has it.
- ⚠️ Silent: in streaming detection, CUSUM uses the configured `threshold` as its decision limit in
  σ. It always used 4 σ before.
- ⚠️ Silent: log lines written while a request is served carry the span `request{otel.name=…}`.

### Added

- Every HTTP request, gRPC call and Flight SQL call is a span, and a W3C `traceparent` header
  continues the caller's trace (feature `otlp`). `sampling` alone decides what is exported.
- `CusumDetector::with_sigma_threshold`.

### Fixed

- A Kafka topic the connector may not read is reported as `reconnecting`, then `failed` with the
  broker's reason, instead of `idle`. Topics it may read are not held up.
- Holt, Holt-Winters, linear regression, ARIMA and SARIMA count the steps skipped before an update.
  Forecasts lagged by the length of an outage, and SARIMA lost its season. Continuous forecasting
  fits the model again after a gap of more than 10,000 steps for ARIMA and SARIMA.
- `rolling_mean`, `rolling_std` and `rolling_corr` keep no rounding error of a spike that has left
  the window.
- `zscore`, `rolling_corr` and Pearson correlation no longer return NULL for series in very small units.

### Changed

- The Kafka connector uses Krafka 0.43.1.

## [0.14.0] - 2026-12-26

**Hard cut.** The on-disk format is version 1, and the segment, WAL, catalog and series
files change in place. A directory written by any earlier release is refused at `open()` and
left untouched. There is no migration. Before upgrading, export what you need with the old version, **including rollup tiers whose raw data
has expired**, then re-ingest into a new directory. 0.8 called the formats frozen; that
promise now starts at 1.0.

The release makes every read path give the same answer, keeps acknowledged data through
crashes, restores and compaction, puts HTTP, gRPC and Flight SQL behind one
authentication, namespace and limit check, and stores numbers with one codec, Pcodec.

### Breaking changes

**Server and security**

- API keys are stored as SHA-256. An `$argon2` hash or an existing `api_keys.json` is refused: delete the file and mint the keys again. Keys need at least 16 characters, and a `$VAR` that is not set is a startup error.
- JWTs must carry `sub`, and `iss` and `aud` when configured; with multi-tenancy they must carry `namespaces`. `require_audience`, `subject_claim` and the `jti` replay cache are removed.
- Client certificates admit a TLS connection but no longer name a user: `MtlsValidator`, `MtlsConfig` and the mTLS auth method are removed. So are key rotation (`RotationPolicy`) and the audit webhook sink with its `webhook` feature.
- `chronix_security::AuthMiddleware` → `Authenticator`.
- The model admin routes, `/retrain` and the Cedar action `ManageModels` are removed.
- Request bodies that change state refuse unknown fields, so a misspelt filter in a delete is a 4xx.
- An unknown namespace is refused on gRPC and Flight SQL as on HTTP. The gRPC `ServerInfo` call needs `Read`.
- Under multi-tenancy, creating, dropping or refreshing a rollup needs `ManageConfig`, and rollup names are no longer prefixed with the namespace.
- Settings removed: `segment_cache_size`, `connector_start_retries`, `connector_start_retry_backoff_ms`, `float_encoding`, `zstd_dict_training`.
- `GET /api/v1/annotations` and `/api/v1/annotations/stream` are removed. Use a Grafana annotation query on the Prometheus data source, or `GET /api/v1/cdc/stream`.
- `GET /api/v1/dashboards/export` returns an object from file name to dashboard. The cluster dashboard moved to `chronixd-cluster`.
- Connector statuses are snake_case and the list is paginated under `items`. A connector whose feature is not compiled in reports `failed`.
- Service builders: `with_streaming_config`, `with_multi_tenancy`, `with_authz`, `with_audit`, `with_limiters`, `with_sql_limits`, `with_max_dedup_entries` → `with_gate`, `with_query_limits`, `with_ingest_limiter`, `with_dedup`, `with_stream_batches`.
- Metrics: `chronix_kafka_*` and `chronix_mqtt_*` message and error counters → `chronix_connector_*_total{connector}`; `chronix_kafka_consumer_lag` has `connector`, `topic` and `partition` labels. `chronix_segment_rg_pruned_by_*_total` → `chronix_segment_row_groups_skipped_total{by}`. `chronix_auth_failures_total` has a `protocol` label. Removed with their features: `chronix_audit_webhook_*`, `chronix_auth_key_rotations_total`, `chronix_auth_keys_purged_total`, `chronix_derived_series_eval_duration_seconds`, `chronix_model_ab_test_*`, `chronix_anomaly_batch_detect_zscore_*`, `chronix_anomaly_batch_fit_detect_duration_seconds`, `chronix_segment_overlaps_*`, `chronix_segment_prefetch_*`, `chronix_segment_pruned_by_bloom_filter_total`, `chronix_memtable_entries`, `chronix_memtable_dropped_points_total`, `chronix_interner_memory_bytes`.
- ⚠️ Silent: `sql_max_rows = 0` means unlimited, and a query's deadline includes its wait for a slot.
- ⚠️ Silent: a deduplication key belongs to its namespace and is shared by HTTP and gRPC. gRPC answers `ABORTED` while the first request is in flight.
- ⚠️ Silent: deleting a namespace deletes its data, detectors and triggers, and returns `series_deleted`.
- ⚠️ Silent: the PromQL HTTP response follows Prometheus: sample values are strings including `+Inf` and `-Inf`, distributions arrive as `histogram` or `histograms`.

**Wire formats**

- JSON: a timestamp that is not an integer is a 400. Influx: `backfill` accepts only `true`, `1`, `false` and `0`.
- OTLP: delta sums and histograms are refused and reported in `partial_success`. ⚠️ Silent: structured attributes are stored as JSON.
- Flight `DoPut`: `app_metadata` is read from the schema message or the first batch only.
- gRPC: `Query` ends with `DEADLINE_EXCEEDED` when it runs out of time.

**Queries**

- ⚠️ Silent: SQL `first` and `last` skip NULLs.
- ⚠️ Silent: PromQL `-2 ^ 2` is −4, `{label=""}` matches series without the label, and `group_left(x)` drops `x` when the one side lacks it.
- ⚠️ Silent: `timestamp()` of a computed value is the evaluation time.
- `AsofJoinExec` and `execute_asof_join` → SQL `ASOF JOIN … MATCH_CONDITION`.
- `QueryBuilder::estimated_cardinality`, `AggregationStrategy` and `choose_strategy` are removed, also from the explain response.
- `chronix-query`: `aggregate_batch`, `aggregate_grouped`, `aggregate_grouped_streaming`, `aggregate_sorted`, `downsample`, `sort_merge_dedup` (→ `merge_newest_wins`), `prune_row_groups` and the zone-map and encoded-pushdown modules are removed.

**Storage and rollups**

- `chronixd inspect` prints `format 1` instead of `generation N`. The JSON problem kind `foreign_generation` → `foreign_format`; `ProblemKind::ForeignGeneration` → `ForeignFormat`.
- ⚠️ Silent: background maintenance no longer flushes the open shards; the WAL already makes them durable. `flush()` and `compact()` still do.
- ⚠️ Silent: a rollup bucket whose raw data has expired is never recomputed. `refresh_rollup` refuses such a range.
- Two rollups cannot write to one target.
- `RollupState` gains `source_complete_from`. `DatabaseStatistics` loses `interner_memory_bytes`.
- `SegmentReader::read_projected_filtered*`, `read_projected_with_*` → `read(&SegmentRead)`. `SegmentWriter::new`, `write_rows`, `finalize*` → `create(path, config, measurement, &schema)`, `write(&batch)`, `finish()`.
- `CompactionExecutor::execute(&task, &tombstones, &cancelled)` returns `Result<Option<SegmentMeta>>`: `None` when no row is left, `CompactionError::Cancelled` when it was stopped.
- `SegmentCatalog::new` → `open`. Last-value-cache methods take a `&SeriesKey`. Memtable `insert_batch` returns `()`.
- `SegmentReader` loses its bloom filters and gains `verify()`, which checks every block without a key.
- `Memtable::scan_measurement`, `ShardRouter::scan_measurement` and `FlushController::scan_measurement` take a series filter and return record batches.
- Removed: `SegmentCache`, `StringInterner`, `CompactionPolicy`, `CompactionStrategy`, `CompactionLevel`, `SizeTier`, `WriteAmpTracker`, `SegmentState::Compacting`, `SchemaAction`, `register_point`, `register_schema`, `TombstoneSet::contains_series`, WAL `append_durable`, `clear_poison` and `emit_metrics`, and the stall settings of `FlushConfig`.

**Analytics and encoding**

- Removed: `ABTest*`, `PromotionCriteria`, `granger_causality_robust`, `batch_fit_detect`, `batch_detect_zscore`, `batch_z_score`, `compute_diagnostics`, `ModelDiagnostics`, `ArimaModel::diagnostics`, `DerivedSeriesEngine`, `DerivedSeriesDefinition`, `LazyDerivedSeries`, `RollingStat`, `RollingStatExpr`, `LifecycleError::ABTest`, `MultivariateError::CycleDetected`.
- ⚠️ Silent: a declared detector's `min_samples` counts samples, not what is left of them after `forgetting`. A slot starts earlier, so raise the number if yours was near its limit.
- `Welford` gains `samples`. A quantile forecast beyond its calibrated horizon is refused.
- ⚠️ Silent: the Mahalanobis detector's default threshold follows the number of series (√χ² at 0.9973), and contributions are shares of the squared distance.
- ⚠️ Silent: CUSUM derives its defaults again on every fit; the PSI drift score allows for sampling noise; a multivariate context covers the time range its series share.
- `chronix-encoding` is rewritten: `encode_numbers`, `encode_decimals`, `encode_strings` and their `decode_*`, over `Encoding::{Plain, Pco, Dictionary}`. ALP, Gorilla, Chimp, delta-of-delta, frame-of-reference, run-length and bitmap codecs and the adaptive selector are removed.

### Added

- SQL `ASOF JOIN … MATCH_CONDITION`: the nearest earlier or later row per tag.
- PromQL on native histograms: `rate`, `increase`, `irate`, `delta`, `sum`, `avg`, `count`, the `*_over_time` functions and arithmetic. `histogram_quantile(0.99, sum(rate(m[5m])))` works without buckets.
- Histograms of different resolutions merge at the coarser one, in queries and in rollups.
- OIDC discovery: an issuer is enough, the key set is found from it.
- Flight `DoPut` stores batches as they arrive and takes dictionary columns, every string, integer and float type, and Arrow timestamps.
- MQTT over TLS, with a private CA and a client certificate: `tls`, `ca_cert`, `client_cert`, `client_key`.
- `[database] measurement_retention` in the server configuration: a retention for each measurement.
- `chronix_kafka_consumer_lag_stale` says when a partition's lag could not be refreshed.
- gRPC `Query` streams its result in messages of about 512 KiB.
- Connectors report `points_refused`.
- Drops, restores, trigger changes, backup verification and rollup refreshes are in the audit trail on every protocol.
- `chronix_compaction_failures_total`.

### Fixed

- A database restored from a backup, or reopened after a power cut, could skip new writes at the next replay.
- Verifying or restoring a backup checks every block against its checksum, not only file sizes.
- A reused `PromQLEvaluator` answered a later query with the data of an earlier one.
- A PromQL query of data already flushed could return 0 for a field it also required to be present.
- `max_query_result_bytes` counted memory shared between batches once for each batch.
- Deletes and drops over gRPC left no audit event.
- Rollups, detectors, deletes and exports accepted a measurement name no point can have.
- A namespace created again after its deletion still listed the measurements of the old one.
- A failed flush could leave the catalog naming files that do not exist. One flush is now one catalog record.
- A compaction could override a value written while it ran, and bring back rows deleted while it ran.
- A query that selected only fields merged rows of different series with the same timestamp, and could show deleted series.
- `WHERE v > 50` could return a value that had since been corrected.
- `last_value` disagreed with a scan for overwritten, pre-1970, decimal and histogram values.
- Expired raw data plus one late point or delete could replace a rollup bucket with a fragment.
- A failed schema change was reported as done when retried.
- PromQL: `rate` and its kin extrapolate over the window that `@` and `offset` select; a scalar range query returns a point per step.
- Connectors retry transient failures, skip and count a record that can never be stored, and backfill a late backlog. MQTT resubscribes after a reconnect and acknowledges after the write.
- A failed `accept()` no longer stops a TLS listener, and a silent peer is dropped after 10 seconds.
- A JWT with a `jti` works until it expires, and a JWKS-only configuration works on gRPC and Flight SQL.
- The configured Zstd level applies to flushes, merges and physical deletes alike.
- Deleting the same series twice reports 0 series the second time.
- `close()` stops a running merge instead of waiting for it.
- Interrupted `.tmp` files are removed at open. A scheduled backup is on disk before an older one is pruned.
- The `pipeline` feature builds without the default features, and the build without SQL no longer pulls in `tokio`.
- Python client: measurement and label names are escaped in URLs.

### Performance

- Compaction is a streaming merge that holds one row group per input, however large the segments are; stretches that only one input covers are copied without a row-by-row merge. Merging four segments of 300,000 rows takes 0.13 s instead of 1.4 s and 33 MiB instead of 298 MiB.
- A segment stores a series' tags once instead of on every row, and checks each block when it is read instead of the whole file at open.
- A PromQL range query reads each selector from storage once, not once for each step: an hour of one series takes 0.6 ms instead of 11 ms.
- Overlapping segments and memtables are merged with one sort instead of a row-by-row hash.
- Open shards are no longer rewritten on every maintenance pass.
- A flush needs one disk sync less per segment: the series sidecar is checked and rebuilt instead.

### Changed

- The Kafka connector uses Krafka 0.42.0.

## [0.13.0] - 2026-12-11

- Added `delete_series_physical` and `resume_physical_delete` for offline,
  exact-series reclamation with a serializable receipt covering managed hot
  files, verifiable rollup buckets, WAL files and an optional local archive.
  Rollup repair requires per-field counts. Local archives now record column roles
  so selective erasure can distinguish string fields from tags.
- Embedded Rust applications can register a named forecast provider. Its native
  prediction intervals are preserved and its output is validated before return.
- Added a reproducible edge benchmark for retained storage, resident memory,
  process writes and recovery after a writer is killed.
- Updated the query stack to DataFusion 56, Arrow 60, and object_store 0.14.
  The resolved XML parser includes the fixes for RUSTSEC-2026-0194 and RUSTSEC-2026-0195.
- Updated the Kafka connector to Krafka 0.33.1.

## [0.12.0] - 2026-12-10

- `Chronix::erase(self)` removes the live local database under the writer lock.
  A writable open completes an interrupted erase before WAL replay.
- **Breaking:** `drop_measurement` returns removed, deferred and failed segment
  counts or a soft-drop deadline. HTTP returns 200 with a tagged JSON outcome.
  gRPC and Python distinguish measurement drops from namespace-scoped deletes.
- **Breaking:** `delete_series` matches the exact tag set and returns
  `DeleteOutcome`. Use `execute_delete` for tag predicates. Both deletion
  outcomes are `#[must_use]`.
- **Breaking:** read-only sessions acquire a shared lock. New checkpoints include
  `LOCK`. To query an older lockless backup, open a working copy once for writing.
- Cleanup retries failed unlinks, preserves pending soft-drop deadlines and
  protects retired inputs from concurrent compaction. A failed close retains
  ownership for retry. Checkpoint pruning preserves manual backups and readers.

## [0.11.0] - 2026-11-27

- **Breaking:** building Chronix requires Rust 1.95 or newer.
- The Kafka connector uses Krafka 0.32.1 and retries failed writes from the
  first offset in each affected partition.

## [0.10.0] - 2026-11-23

- **Breaking:** declared rollups store and return `<field>_count`
  as `UInt64`. Use an unsigned integer Arrow array when reading counts. Start
  with fresh targets for this schema. Export any history held only by an old
  float-count tier before rebuilding from the raw observations.
- Embedded rollup ranges select bucket starts inclusively. A read ending at
  the bucket start includes every available observation in that bucket.
  Empty reads expose the rollup columns when the source schema is known.
- `Chronix::ensure_rollup` creates a missing tier and accepts an equivalent
  declaration on restart. A conflicting definition reports the differing
  properties and preserves the original tier and watermark.
- Corrective backfills and deletes coordinate with materialisation so a
  correction crossing the watermark is included in the next repair.
  A failed catalog fsync rolls back the unacknowledged declaration.
- Calendar buckets with a local origin inside a repeated clock hour keep
  the same bucket start on both occurrences after the boundary. Bucket
  arithmetic also handles the first and last representable nanoseconds.
- HTTP, gRPC and Flight SQL accept independent port-zero binds. The
  `chronixd started` log record includes each assigned address.
- Updated `url` for [RUSTSEC-2026-0592](https://rustsec.org/advisories/RUSTSEC-2026-0592.html).

## [0.9.0] - 2026-11-20

**The calendar under a detector.** A season's slot is the wall-clock position, so a
quarter hour is judged against the same quarter hour on both clock-change days; forgetting
counts calendar periods; and chronix runs on one maintained time library with the IANA
database compiled in. No on-disk format change.

### Breaking changes

- One time library: chronix uses `jiff` with its compiled-in IANA database; `chrono` and `chrono-tz` are gone from every chronix crate, and a `default-features = false` build has no `chrono-tz` (RUSTSEC-2026-0555).
- `TimeBucket` and `Season` are `Clone`, not `Copy`.
- `TimeBucket::in_zone(Tz) -> Self` → `in_zone(&str) -> Result<Self, BucketParseError>`; `timezone()` returns `Option<&str>`.
- `Season::slot()` / `period()` return `&TimeBucket`; `Season::slot_of` returns `(slot, period index)`, not `(slot, period start)`.
- `Season::new` refuses a slot with an origin, a slot and period in different zones, and a calendar slot the period's origin would cut.
- `DetectorInfo` gains `warming_slots`.
- `time_bucket()` refuses a zone that is not a constant string instead of bucketing in UTC.
- ⚠️ Silent: a season's slot is the wall-clock position — 14:00 is slot 56 on every Europe/Berlin day, including both clock-change days, where it was 52 and 60.
- ⚠️ Silent: forgetting counts calendar periods (`TimeBucket::index_of`); a monthly or yearly season skipped or repeated periods.
- ⚠️ Silent: a zoned fixed-width bucket wider than its zone's offset starts at the standard-time midnight grid — `6h` in Europe/Berlin is 00:00/06:00/12:00/18:00, where it was 02:00/08:00/14:00/20:00.
- ⚠️ Silent: CloudEvents `time` and rollup `origin` print RFC 3339 with `Z` rather than `+00:00`.
- ⚠️ Silent: zone names are matched case-insensitively and reported in their canonical spelling; `Etc/Unknown` is refused.

### Added

- `brew install hupe1980/tap/chronixd` — macOS (Apple silicon) and Linux.
- `TimeBucket::index_of` (the bucket ordinal), `TimeBucket::wall_clock_ns`, `Season::slots`.
- Verdicts carry `slot`; `detectors()` and `/api/v1/detectors` report `warming_slots`.

## [0.8.0] - 2026-11-17

**Hard cut.** The on-disk format moves to generation 2 and a 0.7 data directory
is refused at `open()`, with a message naming both generations. Re-create the
directory and re-ingest; export anything only a rollup tier holds *before*
upgrading. From 0.8 the formats are frozen: no minor or patch release changes a
data directory.

### Breaking changes

- `DbError::PromQl(msg)` → `DbError::PromQl { message, span, hint }` (build with `DbError::promql(msg)`).
- `promql::ParseError` gains `span` and `hint`; its message no longer starts with a token index.
- `promql::ast`: `Duration(f64)` → `DurationExpr` (`DurationExpr::Literal(secs)`); `MatrixSelector` gains `modifier`, `VectorSelector` gains `smoothed`.
- `DbError` gains `ReadOnly`, `DirectoryLive` and `NamespaceQuotaExceeded`; `ChronixConfig` gains `read_only` and `parallelism`; `ForecastConfig`, `AutoForecastOptions` and `AutoForecast` gain fields — add `..Default::default()` to literals.
- `CpuEngine::thread_pool` returns `Option<&ThreadPool>`.
- `chronix::sql::register_udfs` is private.
- `_start` is a reserved column name; `ColumnRole::StartTimestamp` is a new variant.
- `SegmentCatalog::set_rollup` / `set_rollup_state` / `remove_rollup` → `set_declared` / `set_declared_state` / `remove_declared` with `DeclaredKind::Rollup`; `rollups()` returns an iterator.
- Remote write 2.0 follows rc.5: the per-series `created_timestamp` (field 6) is ignored.
- Cluster mode is the separate `chronixd-cluster` binary. `chronixd` drops the `cluster` feature, `--mode`, `--node-id`, `--raft-bind`, `--cluster-peers`, `--meta-addrs` and their `CHRONIXD_*` variables, and refuses a `[cluster]` section.
- Namespace quotas: `max_storage_bytes` is removed and refused by name (bound disk with retention); `0` means unlimited for every field; over-quota series or measurements are `400 NAMESPACE_QUOTA_EXCEEDED`; usage responses drop `storage_bytes`.
- `chronix_security::tenant` usage counters (`QuotaEnforcer`, `UsageRatio`, `get_usage`, `increment_*`, `check_and_increment_*`, …) are removed; use `Chronix::namespace_usage`.
- ⚠️ Silent: `ChronixConfig::small` runs queries and analytics on the caller's thread; set `parallelism` to opt back in.
- ⚠️ Silent: the `default` namespace's quota is unlimited unless set.
- ⚠️ Silent: reopening after a crash needs the key of every encrypted column the WAL holds; a missing or wrong key fails the open by name.

### Added

- **Console** at `/console` (feature `console`, on by default): PromQL and SQL with completion, charts with forecast and anomaly overlays, explain, cardinality, shareable URLs and copy as code.
- **MCP server** at `/mcp` (feature `mcp`, `[mcp]`): eight read-only tools — `list_metrics`, `label_values`, `query_promql`, `query_sql`, `explain`, `cardinality`, `forecast`, `detect_anomalies` — under the same auth, namespaces and Cedar policy as the query routes.
- `chronixd mcp --data-dir DIR` serves the same tools over stdio from a read-only directory.
- `chronixd --demo`: a generated gateway week with two planted anomalies, on loopback, with copy-paste queries and the console URL.
- `chronixd inspect DIR` (`--json`): state, format generation, measurements, series and WAL replay, without writing or locking. Embedded: `chronix::inspect::inspect`.
- `cargo install chronixd` — the server is on crates.io.
- Declared detectors: `declare_detector`, `drop_detector`, `detectors()`, `advance_detectors()`. A seasonal baseline per calendar slot with z-score and CUSUM, advanced by the maintenance pass, state that survives a restart, verdicts in `<name>_verdicts`; `/api/v1/detectors` on the server. Example: `declared_detector`.
- Start timestamps in a nullable `_start` column, from remote write 2.0 and OTLP; `Point::with_start_timestamp`.
- `GET /api/v1/status/tsdb` in Prometheus's shape, plus the series budget and headroom; `Chronix::cardinality`, `SeriesKey::canonical_parts`.
- PromQL conforms to Prometheus 3.16: `first_over_time`, duration expressions (`m[5m * 2]`, `offset (1h / 2)`), `anchored` and `smoothed` modifiers.
- `POST /api/v1/chronix/promql/explain` and `Chronix::promql_explain`; `Display` for PromQL expressions.
- Errors name the closest table, column, metric, label or function, or list what exists; HTTP error bodies carry `hint` and `span`; PromQL parse errors are positioned (`1:11: …`).
- Empty PromQL results warn about likely typos; `explain_empty=true` names the matcher that removed the last series. Embedded: `Chronix::diagnose`, `chronix::promql::explain_empty`.
- `ChronixConfig::parallelism` (`Serial`, `Threads(n)`, `Auto`) for scans, SQL and analytics; `Chronix::open_with_pool`; `CpuEngine::with_pool`, `CpuEngine::serial`.
- `[server] max_concurrent_queries`: SQL, PromQL and Flight SQL wait for a slot, then get `503` with `Retry-After`.
- Forecasts: `step` (fit on bucket means; `Chronix::auto_forecast_at_step`) and a `lower_bound` floor, reported as `clamped_below`.
- `ChronixConfig::read_only`: open a directory for queries only.
- `QueryBuilder::present(field)` keeps rows where a field has a value, from the validity bitmap alone.
- Per-namespace admission for embedded hosts: `set_namespace_limits`, `clear_namespace_limits`, `namespace_usage`.
- `chronix::arrow` re-exports the `arrow` crate results are in.
- Python client: `ChronixError.hint` and `ChronixError.span`.

### Changed

- Documentation reorganised into Learn, Guides, Reference and How it works, rewritten against the code; every old URL redirects.
- `ORDER BY _time [ASC|DESC] LIMIT n` stops early: 109 ms → 0.6 ms on 30 days of 50 series.
- Encrypted column values are sealed in the WAL (AES-256-GCM per key).
- The `LOCK` file records its holder (pid, host, open time, version) and is emptied on a clean close.
- Rollup and detector state share one declared-object record in the catalog.

### Fixed

- Namespace quotas were never enforced on writes; every write route now admits against them, from the same series set as the cardinality budget.
- Concurrent writes could overshoot the cardinality budget.
- Namespace request limits were lost on restart and ignored by gRPC and Flight SQL.
- `max_ingestion_rate` is enforced (`429 NAMESPACE_RATE_LIMITED`, or `400 BATCH_EXCEEDS_NAMESPACE_RATE` for a batch that can never fit) and can be set on create and update.
- `POST /api/v1/namespaces` refuses unknown fields instead of ignoring a misspelt quota.
- A certificate given with `--tls-cert` reloads every 60 s like one in the config file; `--tls-reload-interval-secs` defaulted to `0` and turned reloading off.
- Python client: a `429` rate limit raises `BackpressureError` (retryable, with `.retry_after`) instead of `QueryError`.
- `/api/v1/labels` and `/api/v1/label/{name}/values` no longer offer labels of metrics with no sample in the window.
- A failed second `open()` no longer truncates the holder's `LOCK` file.
- Compound PromQL durations (`1h30m`) and a bare `offset 100` parse.
- `chronixd --export-dashboards` works from an installed binary.
- The bundled dashboards provision from files; gradient fills and duplicate legends are fixed.
- The `anomaly_score` docs describe its output: a score in (0, 1), 0.5 at the threshold.
- The `analytics` feature docs state what turning it off removes.
- The Python client's licence metadata is `MIT OR Apache-2.0`.

## [0.7.0] - 2026-09-14

The on-disk format is unchanged; 0.6 data directories open normally.

### Added

- Native histograms: a distribution as one sample, with the Prometheus bucket schema (−4 to 8 and custom boundaries), the `histogram_*` PromQL family, rollups that merge them, ingest over remote write 1.0/2.0 and OTLP, remote read, and the classic `foo_bucket` / `_count` / `_sum` view.
- `Histogram::bound(schema, index)`.
- `EncodingType::Bytes` for columns of composite values.
- `Chronix::segments()`, `segments_of()` and `segment_count()`, returning owned `SegmentInfo`.
- `chronix_engine::format`: one version check for all four on-disk formats; `WalError::UnsupportedVersion` and `IndexError::UnsupportedVersion`.
- `ServerError::UnsupportedMediaType` (`415`).
- The workspace is on Rust edition 2024 (MSRV 1.94).

### Changed

- BREAKING: `chronix-analytics` is behind the facade's `analytics` feature (on by default; `sql` implies it).
- BREAKING: `Chronix::catalog`, `bloom_filters`, `rollup_registry`, `wal`, `shards` and `tag_index` are removed; use `segments()`, `segments_of()` and `segment_count()`.
- BREAKING: `MultivariateForecastResult` gains `series` and `target`, plus `for_series()` and `target_forecast()`.
- BREAKING: `preprocess::DriftReport` → `ClockDriftReport`, `lifecycle::DriftReport` → `ModelDriftReport`, `lifecycle::registry::AccuracyMetrics` → `VersionAccuracy`.
- BREAKING: `chronix_analytics::multivariate::granger` is removed; use `VarModel::granger_causality`.
- BREAKING: an OTLP explicit-bucket histogram is stored as one histogram column, not one field per bucket.
- BREAKING: an unset OTLP `sum` is absent, not zero.

### Fixed

- Histogram bucket boundaries are identical on every platform.
- Granger causality p-values were wrong (a Lanczos offset).
- `HoltWintersModel::fit` panicked on an empty series.
- A version mismatch in the WAL or series index was reported as corruption.

## [0.6.0] - 2026-09-13

### Added

- `Chronix::rollup_where(name, start, end, tags)`: a rollup view for the series matching `tags`.
- Robust STL: `StlConfig::robust()`, and a `robust` flag on the SQL `stl_*` functions.

### Fixed

- STL lost 11–22 % of the seasonal amplitude and found a season in a straight line.
- A NULL nulled the rest of its partition in `rolling_mean`, `rolling_std`, `rolling_corr` and `ewm`.
- `ljung_box` p-values were 11 % off.
- ARIMA mis-estimated mixed models, and a fitted ARIMA could be non-stationary and diverge.
- `rolling_std(v, 1)` returned `0.0` instead of NULL.
- An unknown detector name silently ran a z-score; it is now an error.
- A duplicate or unknown rollup, a malformed series key and an unknown model or detector answered `500`; they are `400` / `404`.

### Removed

- Four `[analytics]` settings that nothing read.

## [0.5.0] - 2026-09-12

### Added

- The Cedar authorization model is compiled in as a schema, and every policy is validated against it.
- Granular administrative capabilities (`ManageKeys`, `ManageBackups`, `ManageConfig`, `ManageModels`, `ManageNamespaces`, `ManageNodes`, `ManageRegions`, `ManageCluster`, `ViewCluster`), and Cedar roles on API keys.
- `PUT /api/v1/namespaces/{name}/quota`.
- Webhook signing secrets rotate: `triggers.webhook_signing_secrets` is a list, newest first.
- Scheduled checkpoints: `[database.checkpoints]` (interval, directory, `keep`).
- Per-column encryption is configurable: `[database.field_encryption]` names a column and the environment variable holding its key.
- `backup()` is a checkpoint: catalog-driven, lease-protected, hard-linked on the same filesystem; restore hard-links segments too.
- `Chronix::verify_backup()` and `POST /api/v1/admin/backup/verify`.
- Backup metrics: `chronix_backups_total`, `chronix_backup_failures_total`, `chronix_backup_bytes_total`, `chronix_backup_duration_seconds`.
- `restore()` verifies before it copies.
- `time_bucket()` and rollups take an `origin`; `TimeBucket::fixed(Duration)`.
- Arrow Flight `DoPut` can backfill.

### Changed

- `chronix-streaming`'s `flight` feature is `arrow` and no longer pulls the gRPC stack.
- `chronix`'s `security` and `streaming` features are off by default.
- `chronix-core` no longer depends on `serde_json`; `chronix-engine`'s `object-store` no longer pulls `tempfile`.
- A data request's authorization action comes from the route, not the HTTP method.
- gRPC and Flight SQL are behind the data-plane authorization gate.
- An administrative request needs both the capability and the policy.
- Health, readiness, metrics, the OpenAPI document and administrative routes are outside the data gate.
- `AuthzEngine::authorize_namespace` and `authorize_system` replace `authorize` and `authorize_admin`.
- BREAKING: the catalog stores segment paths relative to `segments/`.
- BREAKING: `triggers.webhook_signing_secret` → `triggers.webhook_signing_secrets` (a list).
- BREAKING: `CompactionTask` carries `segments_dir` and a relative `output`.
- BREAKING: `QueryBuilder::downsample()` takes a `TimeBucket`; `TimeBucket` and `BucketWidth` moved to `chronix_core::timebucket` (in the prelude).
- BREAKING: native `EXPLAIN` reports a `Downsample` bucket as width, timezone and calendar flag instead of `interval_ms`.
- BREAKING (gRPC): `SqlValue` and `FieldValue` gain a `json` variant.

### Fixed

- `LogReturnExpr`, `RollingStatExpr` and `RollingStat` are exported.
- A `[kafka]` or `[mqtt]` section in a binary built without that feature is a startup error.
- A connector that could not reach its broker reported `Running` for ever.
- An API key's creation was audited against the new key instead of the caller.
- Concurrent audited requests made the tamper-evident log report tampering.
- A failed audit write advanced the hash chain; a half-written line swallowed the next event.
- The trigger catalog fsynced the directory but not the data.
- Revoking a configured API key was undone by a restart.
- Creating a namespace was acknowledged before it was durable, and every registry failure was a `400`.
- gRPC `GetSchema` leaked another tenant's schema.
- The Python SDK's default ports and documented calls were wrong.
- A restored backup came up empty, and a backup taken under load could be incomplete.
- `tag_keys()` and `tag_values()` missed unflushed series.
- `last_value()` missed a pre-1970 point.
- Histograms reached Prometheus as summaries; `dashboards/query-performance.json` queried cluster-only metrics.
- Write-path counters are published at zero from startup.
- A soft delete's grace period no longer depends on the raw wall clock.
- `RollupBuilder::bucket()` dropped the bucket's origin.
- Every Arrow type a query produces reaches the client as a value, including negative-scale decimals.
- A SQL mistake (`1/0`, a bad cast, an unknown time zone) answers `400` with the reason instead of `500`.
- Converting query results back into points dropped `Decimal128` and other unenumerated columns.

### Removed

- `Chronix::Measurement` as an authorization resource; the unit of authorization is the namespace.
- Policy versioning, rollback and dry-run.
- `load_cross_tenant_isolation_policy` and `warn_if_no_namespace_policies`.
- `ChronixAction::{Forecast, DetectAnomalies, Subscribe, CreateRollup}` and `Admin` as a requestable action.
- `chronix-engine`'s dependency on `chronix-security`.
- Point-in-time recovery: `Chronix::restore_pitr`, `POST /api/v1/admin/restore/pitr`, `WalWriter::archive_before`.
- `WalEntry::Delete`, `EncryptingBackend` and `LocalFsBackend`.

## [0.4.0]

### Changed

- BREAKING: webhooks send a [CloudEvents](https://cloudevents.io) 1.0 envelope signed per [Standard Webhooks](https://www.standardwebhooks.com) `v1`.

### Fixed

- A soft-dropped measurement is invisible to every query surface for its whole grace period, and the pending state survives a restart.
- Measurement listings and PromQL discovery agree on which measurements exist.

## [0.3.0] and earlier

Predate this file. See the `v0.1.0` / `v0.2.0` / `v0.3.0` git tags.
