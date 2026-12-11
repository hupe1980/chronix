+++
title = "Examples"
description = "Thirty-plus runnable Chronix programs, from a quickstart to a year on a gateway: forecasting, detection, pipelines, security, storage."
weight = 130
aliases = ["/docs/examples/"]
+++

Chronix ships a **runnable example for every major feature**. CI
compiles and runs every one of them on each change, so they cannot drift away
from the API they demonstrate.

Run any of them with:

```bash
cargo run -p chronix --example <name>

# `cold_tier` needs the object-store feature
cargo run -p chronix --features object-store --example cold_tier
```

---

## Getting Started

| Example | Description |
|---------|-------------|
| [readme](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/readme.rs) | The README's program: write a morning of solar output, aggregate it with SQL, forecast the next ten minutes |
| [basic_usage](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/basic_usage.rs) | Open a database, insert data points, and query them back |
| [query_and_aggregation](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/query_and_aggregation.rs) | Fluent `QueryBuilder` with aggregation, downsampling, and pruning statistics |
| [sql_queries](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/sql_queries.rs) | SQL via DataFusion: `GROUP BY`, window functions, `ORDER BY`, `LIMIT`, UDFs |
| [promql_queries](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/promql_queries.rs) | PromQL instant/range queries: `rate()`, `avg_over_time()`, label matching |
| [exact_decimals](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/exact_decimals.rs) | Meter registers a settlement is computed from, beside a 1 s float series: declaring a decimal column's scale, exact sums, and the write that is refused rather than rounded |
| [schema_exploration](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/schema_exploration.rs) | Introspect measurements, tag keys, field keys, columns, and schema registry |

## Analytics & Forecasting

| Example | Description |
|---------|-------------|
| [forecast](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/forecast.rs) | All forecast models: Linear Regression, SES, Holt, Holt-Winters, ARIMA, SARIMA |
| [forecast_provider](@/guides/forecast-provider.md) | Compare a registered hourly load predictor with built-in SES over five held-out days |
| [anomaly_detection](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/anomaly_detection.rs) | All anomaly methods: Z-Score, Modified Z-Score, IQR, Dynamic Threshold, Forecast Residual |
| [declared_detector](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/declared_detector.rs) | A PV plant-health monitor the store keeps: a quarter-hour performance ratio judged against the same quarter hour on the Berlin wall clock, a simulated year across both clock changes, a 15 % degradation caught within hours |
| [continuous_forecast](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/continuous_forecast.rs) | Continuous forecasting engine with accuracy tracking and automatic refit |

## Multivariate & Preprocessing

| Example | Description |
|---------|-------------|
| [multivariate_analysis](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/multivariate_analysis.rs) | Cross-series correlation, multivariate anomaly detection, PCA, and VAR forecasting |
| [preprocessing](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/preprocessing.rs) | Gap detection, interpolation, smoothing, STL decomposition, resampling |

## Data Pipeline

| Example | Description |
|---------|-------------|
| [data_pipeline](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/data_pipeline.rs) | CDC-driven real-time pipeline with triggers, alerts, streaming anomaly, and forecasting |
| [alerting](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/alerting.rs) | Streaming anomaly detection with threshold-based alerts and cooldown |
| [signal_triggers](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/signal_triggers.rs) | Trigger engine with SQL triggers, delivery routing, and dead-letter queues |

## Storage & Operations

| Example | Description |
|---------|-------------|
| [gateway_footprint](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/gateway_footprint.rs) | The small preset under the design partner's workload, printing the process's resident set at each step |
| [storage_lifecycle](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/storage_lifecycle.rs) | Manual flush, compaction, rollup materialisation, and retention enforcement |
| [backup_and_restore](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/backup_and_restore.rs) | Take a checkpoint, verify it without restoring it, delete the original, and restore onto a fresh directory |
| [delete_operations](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/delete_operations.rs) | Tombstone-based deletes, predicate deletes, and measurement drops |
| [encoding](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/encoding.rs) | Compression codecs, adaptive encoding, and compression ratio comparison |
| [compute_engine](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/compute_engine.rs) | SIMD-accelerated computation, hardware tier detection, and buffer pool |

## Security & Multi-Tenancy

| Example | Description |
|---------|-------------|
| [field_encryption](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/field_encryption.rs) | Per-column AES-256-GCM: declaring a column and its key variable, the ciphertext on disk, and the paths that refuse to write it out |
| [encryption](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/encryption.rs) | The standalone `EncryptionService`: key providers, round trip, and key rotation |
| [authz](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/authz.rs) | Cedar authorization: namespace and system decisions, a schema that refuses a misspelt action, and least-privilege administrative capabilities |
| [audit_logging](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/audit_logging.rs) | Structured audit logging with multi-sink support and queryable audit trail |
| [tenant_isolation](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/tenant_isolation.rs) | Per-namespace series quotas admitted by the engine: a refused batch, exact usage, headroom released by a delete |

## Model Lifecycle

| Example | Description |
|---------|-------------|
| [model_lifecycle](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/model_lifecycle.rs) | Model registry, A/B testing, drift detection, and accuracy tracking |

## Recently added

| Example | Description |
|---------|-------------|
| [quickstart](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/quickstart.rs) | The program from the Getting Started page — open, write, query, close |
| [quantile_forecast](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/quantile_forecast.rs) | Prediction intervals from empirical residual quantiles, with conformal correction |
| [cold_tier](https://github.com/hupe1980/chronix/blob/main/crates/chronix/examples/cold_tier.rs) | Tiering segments to object storage as Hive-partitioned Parquet, and querying them with SQL (needs `--features object-store`) |

Measure a full retained household store and process-kill recovery with the [edge budget harness](@/guides/edge-budget.md).
