+++
title = "Metrics"
description = "Prometheus metrics chronixd exports on /metrics: the ones to alert on, then every series by area with its type, labels and meaning."
weight = 70
+++

`chronixd` exports Prometheus metrics on `/metrics` (port 8086; `metrics_path` changes the
path). With authentication on, the scrape needs a credential unless
`metrics_require_auth = false`. The [Grafana guide](@/guides/grafana.md) has dashboards
built on these.

The library emits the same engine metrics through the
[`metrics`](https://crates.io/crates/metrics) facade; an embedding program installs its own
recorder. Histograms export `_bucket`, `_sum` and `_count`.

## Alert on these

| Metric | Alert when | It means |
|---|---|---|
| `chronix_maintenance_running` | `== 0`, or absent | Nothing flushes, compacts or expires any more; writes will soon be refused. Restart |
| `chronix_write_errors_total{reason="storage_full"}` | increases | The data volume is full |
| `chronix_wal_corrupted_records_total` | increases | Damage in the write-ahead log. Check the disk |
| `chronix_compaction_failures_total` | keeps increasing | Merges fail and segments pile up. The log names the reason |
| `chronix_rollup_failures_total` | increases | A rollup falls behind, and its raw data is kept past retention |
| `chronix_backup_failures_total` | increases | Checkpoints fail |
| `chronix_connector_up` | `== 0` for minutes | A Kafka or MQTT connector is not ingesting |
| `chronix_signal_delivery_dropped_total` | increases | Alerts are being lost |
| `chronix_audit_chain_gaps_total` | increases | Audit events were lost |
| `chronix_auth_failures_total` | rises sharply | Somebody is trying credentials |
| `chronix_tls_reloads_total{status="error"}` | increases | A new certificate does not load; the old one is still served |

`/ready` answers `503` while the database cannot take writes, for whichever reason.

## Writes

| Metric | Type | Description |
|---|---|---|
| `chronix_points_written_total` | Counter | Points stored, all protocols |
| `chronix_write_duration_seconds` | Histogram | One write, end to end |
| `chronix_batch_size` | Histogram | Points per write |
| `chronix_write_errors_total` | Counter | Failed writes, by `reason`: `storage_full`, `timeout`, `rejected`, `panic` |
| `chronix_write_points_rejected_total` | Counter | Points refused inside a write whose other points were stored |
| `chronix_write_admission_rejected_total` | Counter | Writes refused because the memtable is full, by `reason` |
| `chronix_write_dedup_rejected_total` | Counter | HTTP writes refused because their `Idempotency-Key` was used |
| `chronix_field_type_conflicts_total` | Counter | Batches refused because a field has another type |
| `chronix_backfill_points_total` | Counter | Points written with `backfill` |
| `chronix_http_points_written_total` | Counter | Points from the JSON write API |
| `chronix_influx_points_written_total`, `chronix_influx_lines_rejected_total` | Counter | Line protocol: points stored, lines refused |
| `chronix_otlp_metrics_points_total`, `chronix_otlp_rejected_points_total` | Counter | OTLP: points stored, points refused |
| `chronix_prom_remote_write_samples_total`, `chronix_prom_remote_write_histograms_total` | Counter | Remote write: float samples and native histograms stored |
| `chronix_prom_remote_write_rejected_samples_total` | Counter | Remote-write samples refused, by `reason` |
| `chronix_grpc_points_written_total`, `chronix_grpc_stream_points_written_total` | Counter | gRPC: unary and streaming writes |

## Queries

| Metric | Type | Description |
|---|---|---|
| `chronix_http_request_duration_seconds` | Histogram | Every HTTP request, by `method`, `path` (the route pattern) and `status` |
| `chronix_query_duration_seconds` | Histogram | Native scans in the engine |
| `chronix_query_slots_in_use` | Gauge | Queries executing now, against `max_concurrent_queries` |
| `chronix_query_slot_wait_timeouts_total` | Counter | Queries that got no slot within their deadline |
| `chronix_http_queries_total`, `chronix_sql_queries_total`, `chronix_grpc_queries_total` | Counter | Native queries, HTTP SQL, gRPC queries |
| `chronix_sql_results_truncated_total` | Counter | SQL results cut or refused at `sql_max_rows`: somebody may be reading a prefix as the answer |
| `chronix_sql_plan_cache_hits_total`, `chronix_sql_plan_cache_misses_total` | Counter | The SQL plan cache |
| `chronix_promql_scans_total`, `chronix_promql_scan_cache_hits_total` | Counter | PromQL storage scans, and those one query could reuse, by `kind` |
| `chronix_prom_remote_read_queries_total` | Counter | Remote-read queries |
| `chronix_mcp_tool_calls_total` | Counter | MCP calls, by `tool` |
| `chronix_segments_pruned_by_time_and_index_total` | Counter | Segments skipped without opening them |
| `chronix_segment_row_groups_skipped_total` | Counter | Row groups skipped, by what ruled them out (`by`: `time`, `tag`, `field`, `presence`) |

## Storage

| Metric | Type | Description |
|---|---|---|
| `chronix_series_count`, `chronix_measurement_count` | Gauge | Live series and measurements |
| `chronix_cardinality_pct` | Gauge | Series as a percentage of `max_series_cardinality`; set from 80 % on |
| `chronix_segment_count`, `chronix_shard_count`, `chronix_tombstone_count` | Gauge | Segments, time shards, deletes not yet compacted away |
| `chronix_storage_disk_usage_bytes` | Gauge | Size of the data directory |
| `chronix_memtable_memory_bytes` | Gauge | Unflushed data |
| `chronix_catalog_memory_bytes` | Gauge | Catalog, schemas and tombstones in memory |
| `chronix_flush_duration_seconds` | Histogram | One flush |
| `chronix_memtable_emergency_flush_total` | Counter | Flushes a writer had to trigger because memory was full |
| `chronix_segment_compression_ratio` | Histogram | Raw bytes over file bytes, per flushed segment |
| `chronix_wal_fsync_total`, `chronix_catalog_fsync_total` | Counter | Syncs of the log and of the catalog; what flash wear follows |
| `chronix_wal_write_duration_seconds` | Histogram | One log sync |
| `chronix_wal_file_count`, `chronix_wal_current_file_bytes`, `chronix_wal_buffer_bytes`, `chronix_wal_sequence` | Gauge | The write-ahead log: files, the open file, its buffer, the last sequence |
| `chronix_wal_corrupted_records_total` | Counter | Damaged log records skipped at open |
| `chronix_catalog_snapshot_failures_total`, `chronix_catalog_tail_records_skipped_total` | Counter | Catalog snapshots that failed; incomplete records dropped at open |

## Background work

| Metric | Type | Description |
|---|---|---|
| `chronix_maintenance_running` | Gauge | 1 while the maintenance thread is alive |
| `chronix_maintenance_panics_total` | Counter | Passes that panicked. The thread survives; report it as a bug |
| `chronix_compaction_tasks_completed_total`, `chronix_compaction_segments_merged_total` | Counter | Merges done, and segments they replaced |
| `chronix_compaction_failures_total` | Counter | Merges that failed; tried again on the next pass |
| `chronix_compaction_duration_seconds` | Histogram | One pass |
| `chronix_compaction_pending_tasks`, `chronix_compaction_pending_segments` | Gauge | Merges waiting in this pass |
| `chronix_compaction_backpressure_active` | Gauge | 1 while writes are slowed so merging can catch up |
| `chronix_gc_segments_deleted_total`, `chronix_tombstone_gc_total` | Counter | Retired files removed; spent tombstones removed |
| `chronix_leased_segments` | Gauge | Files a running read holds. If it only grows, a scan is never finished |
| `chronix_segments_retired_awaiting_readers_total` | Counter | Retired files kept until a reader was done |
| `chronix_delete_segments_skipped_total` | Counter | Segments a delete could not read; that delete is incomplete |
| `chronix_retention_shards_dropped_total` | Counter | Shards removed by retention |
| `chronix_retention_segments_awaiting_rollup_total` | Counter | Expired segments kept because a rollup still needs them |
| `chronix_series_released_total` | Counter | Series given back to the cardinality budget |
| `chronix_rollup_points_written_total` | Counter | Rollup points written |
| `chronix_rollup_failures_total` | Counter | Rollups that failed in a pass; the others still ran |
| `chronix_rollup_invalidations_total`, `chronix_rollup_ranges_recomputed_total` | Counter | Ranges marked by late data or a delete, and ranges recomputed |
| `chronix_detector_verdicts_total` | Counter | Verdicts written, by `detector` |
| `chronix_detector_late_points_total` | Counter | Points too late to be judged, by `detector`. A steady rate means `settle` is too short |
| `chronix_detector_failures_total` | Counter | Detectors that failed in a pass; they resume where they were |
| `chronix_backups_total`, `chronix_backup_failures_total`, `chronix_backup_bytes_total` | Counter | Checkpoints taken, failed, and the bytes placed |
| `chronix_backup_duration_seconds` | Histogram | One checkpoint |

## Cold archive

| Metric | Type | Description |
|---|---|---|
| `chronix_cold_archive_objects_total`, `chronix_cold_archive_rows_total`, `chronix_cold_archive_bytes_total` | Counter | Uploaded and verified |
| `chronix_cold_archive_failures_total`, `chronix_cold_archive_pass_failures_total` | Counter | Failed groups, and failed passes; the data stays hot |
| `chronix_cold_archive_groups_awaiting_rollup_total`, `chronix_cold_archive_groups_incomplete_total` | Counter | Groups kept hot for a rollup, or because newer data overlaps them |
| `chronix_objstore_put_duration_seconds`, `chronix_objstore_get_duration_seconds` | Histogram | Object-store calls |
| `chronix_objstore_cache_hits_total`, `chronix_objstore_cache_misses_total` | Counter | The local object cache |

## Connectors

All but the last carry a `connector` label.

| Metric | Type | Description |
|---|---|---|
| `chronix_connector_up` | Gauge | 1 while running or idle, by `connector` and `type` |
| `chronix_connector_messages_total` | Counter | Messages received |
| `chronix_connector_points_total` | Counter | Points stored |
| `chronix_connector_decode_errors_total` | Counter | Messages that could not be parsed |
| `chronix_connector_points_refused_total` | Counter | Points the database will never accept |
| `chronix_kafka_consumer_lag` | Gauge | Records behind the broker, by `connector`, `topic` and `partition`. A partition that moves to another consumer disappears |
| `chronix_kafka_consumer_lag_stale` | Gauge | 1 while the broker has not reported its newest offset lately, so the lag may be higher than shown; same labels |
| `chronix_cdc_sse_connections_total` | Counter | Change-stream connections opened |

## Security and tenants

| Metric | Type | Description |
|---|---|---|
| `chronix_auth_failures_total` | Counter | Refused credentials, by `protocol`: `http`, `grpc`, `flight` |
| `chronix_namespace_denied_total` | Counter | Requests for a namespace the credential may not use |
| `chronix_authz_denied_total` | Counter | Requests a Cedar policy refused |
| `chronix_authz_decisions_total` | Counter | Cedar decisions, by `action`, `resource_type` and `decision` |
| `chronix_rate_limited_total` | Counter | Requests over a rate limit |
| `chronix_namespace_count` | Gauge | Namespaces |
| `chronix_namespace_usage_ratio` | Gauge | Use of a quota, 0 to 1, by `namespace` and `resource` |
| `chronix_namespace_quota_refusals_total` | Counter | Writes over a quota, by `resource` |
| `chronix_audit_events_total` | Counter | Audit events, by `action` |
| `chronix_audit_events_dropped_total`, `chronix_audit_chain_gaps_total` | Counter | Events a sink could not write; events no durable sink has |
| `chronix_tls_reloads_total` | Counter | Certificate reloads, by `status` |

The first three are exported as 0 from the start, so an alert on them can be tested before it is needed.

## Triggers and signals

| Metric | Type | Description |
|---|---|---|
| `chronix_signal_fired_total` | Counter | Signals, by `trigger_id` |
| `chronix_signal_delivery_total`, `chronix_signal_delivery_failed_total` | Counter | Deliveries, and failed attempts, by `channel` |
| `chronix_signal_delivery_duration_seconds` | Histogram | From queue to delivery, retries included, by `channel` |
| `chronix_signal_delivery_queued_total`, `chronix_signal_delivery_queue_depth` | Counter, Gauge | Signals queued; waiting now, by `channel` |
| `chronix_signal_delivery_dropped_total` | Counter | Signals lost to a full queue, by `channel` |
| `chronix_signal_delivery_unrouted_total` | Counter | Signals naming a channel that does not exist |
| `chronix_signal_dlq_total` | Counter | Signals given up on after all retries |
| `chronix_signal_evicted_total` | Counter | Old signals dropped from the store to make room |

## Forecasting and detection

| Metric | Type | Description |
|---|---|---|
| `chronix_forecast_fit_duration_seconds`, `chronix_forecast_predict_duration_seconds` | Histogram | Model fits and predictions, by `model_type` |
| `chronix_forecast_model_selected_total` | Counter | What `auto_forecast` chose, by `model` |
| `chronix_anomaly_fit_duration_seconds`, `chronix_anomaly_detect_duration_seconds` | Histogram | Detector work, by `method` |
| `chronix_anomaly_detected_total` | Counter | Anomalies, by `method` |
| `chronix_preprocess_duration_seconds` | Histogram | Preprocessing runs |
| `chronix_correlation_compute_duration_seconds`, `chronix_multivariate_anomaly_detect_duration_seconds` | Histogram | Multivariate work |

These come only from an embedded program that uses the model lifecycle:

| Metric | Type | Description |
|---|---|---|
| `chronix_model_drift_detected_total`, `chronix_model_drift_score` | Counter, Gauge | Drift, by `method` |
| `chronix_model_accuracy_mape`, `chronix_model_accuracy_rmse`, `chronix_model_age_seconds` | Gauge | How a model is doing, and how old it is |
| `chronix_model_refit_total` | Counter | Refits |

The separate cluster binary's metrics are on the [cluster page](@/reference/cluster.md).
