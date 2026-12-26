+++
title = "Architecture"
description = "How the Chronix workspace is laid out: the published crates, the one seam between engine and server, and what each crate owns."
weight = 10
aliases = ["/reference/crate-layout/"]
+++

Chronix is a Cargo workspace: a library crate, `chronix`, built from engine crates, and a server crate, `chronixd`, built on the library. This page shows which crate owns what, and the boundaries between them.

## Crate Layout

```text
chronix/
├── crates/
│   ├── chronixd/            # Server daemon (REST, gRPC, Flight SQL, PromQL, OTLP, MCP, console)
│   │   └── src/otel/        #   OTLP trace export & W3C propagation (feature: otlp)
│   ├── chronix/             # Public embedded API (Chronix struct, SQL, PromQL)
│   │   └── sql/             #   DataFusion surface (feature: sql, on by default)
│   ├── chronix-core/        # Core data model, schema, config, errors
│   ├── chronix-encoding/    # Column codecs (Pcodec, dictionary)
│   ├── chronix-engine/      # Storage engine
│   │   ├── wal/             #   Write-Ahead Log
│   │   ├── memtable/        #   Concurrent in-memory write buffer
│   │   ├── segment/         #   Immutable columnar segment files (.csx)
│   │   ├── storage/         #   Pluggable async storage backend
│   │   ├── index/           #   Blooms, tag index, series sidecar, segment catalog
│   │   ├── compaction/      #   Segment merging (picker, executor)
│   │   ├── cache/           #   Last-value cache
│   │   └── objstore/        #   S3/GCS/Azure cold tier (feature: object-store)
│   ├── chronix-query/       # Query planner, pruning, filter, aggregate
│   ├── chronix-analytics/   # Analytics engine
│   │   ├── compute/         #   SIMD compute engine, buffer pool, parallelism
│   │   ├── preprocess/      #   Preprocessing, features, STL decomposition
│   │   ├── forecast/        #   Forecast models (SES → SARIMA → LinReg)
│   │   ├── anomaly/         #   Anomaly detectors (Z-Score → CUSUM → Dynamic)
│   │   ├── multivariate/    #   Correlation, VAR, multivariate anomaly
│   │   ├── lifecycle/       #   Model registry, drift detection, accuracy tracking
│   │   └── (root)           #   Streaming analytics, alerting, feedback, registry
│   ├── chronix-streaming/   # Reactive layer
│   │   ├── cdc/             #   CDC event bus and subscriptions
│   │   └── signal/          #   Programmable triggers, delivery, SQL extensions
│   ├── chronix-security/    # Security layer (feature-gated at the deployment level)
│   │   ├── auth/            #   API key, JWT/OIDC, column encryption
│   │   ├── authz/           #   Cedar authorization (RBAC + ABAC)
│   │   ├── audit/           #   Tamper-evident audit trail
│   │   └── tenant/          #   Namespaces & quotas
│   ├── chronix-meta/        # FROZEN: Raft cluster metadata (OpenRaft)
│   ├── chronix-cluster/     # FROZEN: DataNode lifecycle, regions, coordination
│   ├── chronix-dsim/        # FROZEN: deterministic cluster simulation
│   └── chronixd-cluster/    # FROZEN: the cluster server binary
├── site/                    # This documentation (Zola)
├── sdks/python/             # Python client
├── dashboards/              # Bundled Grafana dashboards
├── Cargo.toml               # Workspace manifest
├── rustfmt.toml             # Formatting rules
├── clippy.toml              # Lint configuration
└── deny.toml                # Dependency/license policy
```

## Data Model

### Core Types

| Type          | Description                                              |
|---------------|----------------------------------------------------------|
| `Timestamp`   | `i64` nanosecond-precision Unix epoch                    |
| `FieldValue`  | `F64`, `I64`, `U64`, `Bool`, `String`, `Decimal`, `Histogram` |
| `SeriesKey`   | Measurement name + sorted tag set; FNV-1a hashed         |
| `Point`       | `SeriesKey` + `BTreeMap<String, FieldValue>` + timestamp (encapsulated) |
| `ShardId`     | Time-based partition identifier                          |
| `SegmentId`   | Unique segment identifier within a shard                 |

### Series Identity and the Canonical Form

A `SeriesKey` is identified by its **canonical form**:

```text
measurement \0 key \x01 value \0 key \x01 value        (tags sorted by key)
```

`\0` separates `(key, value)` pairs and `\x01` separates a key from its
value. Both are **reserved**: `SeriesKey::validate_name` rejects them in
measurement names, tag keys and tag values, so two different series can never
share a canonical form. `=`, spaces and commas are ordinary characters in tag
keys and values.

### Schema-on-Write

Chronix uses a **schema-on-write** approach:

1. The first `Point` for a measurement creates the `MeasurementSchema`
   automatically.
2. Subsequent points may **add** new tags/fields (additive evolution).
3. Changing the type of an existing field produces a `SchemaError::TypeConflict`.

The catalog stores the schema, so it is the same after a restart.

## Configuration

`ChronixConfig` is built in code or loaded from TOML with `ChronixConfig::from_toml()`;
both run the same validation:

```rust
let config = ChronixConfig::builder()
    .data_dir("/var/lib/chronix")
    .wal_fsync_policy(FsyncPolicy::PerBatch)
    .build()?;
```

Every field except `data_dir` has a default, and a misspelled key is an error. See
[Configuration](@/reference/configuration.md).

## Error Handling

Errors are hierarchical. The facade crate's `DbError` composes all sub-crate
errors:

```text
DbError (chronix crate)
│
│  Wrapped from the layer that produced them
├── Core(ChronixError)          — point and series-key validation
├── Schema(SchemaError)         — name, type and cardinality rules
├── Config(ConfigError)         — configuration parse and validation
├── Wal(WalError)               — append, replay, rotation, poisoning
├── Encoding(EncodingError)     — column codecs
├── Segment(SegmentError)       — `.csx` read and write
├── Memtable(MemtableError)     — freeze, flush, capacity
├── Storage(StorageError)       — object-store and file backends
├── Index(IndexError)           — catalog, tag index, series sidecar
├── Query(QueryError)           — plan validation and execution
├── Sql(DataFusionError)        — SQL planning and execution (feature: sql)
├── Io(std::io::Error)          — direct I/O
│
│  Raised by the database itself
├── PromQl { message, span, hint } — PromQL parse or evaluation, with the position
├── InvalidRequest              — a request that cannot mean anything
├── NotFound, Conflict          — a name that is missing, or taken
├── RollupDefinitionConflict    — the rollup exists with another definition
├── ReadOnly                    — a write to a database opened read-only
├── Closed                      — operation on a closed database
├── LockFailed, DirectoryLive   — the data directory is held by another process
├── CardinalityExceeded         — over `max_series_cardinality`
├── NamespaceQuotaExceeded      — over one namespace's quota
├── QueryTimeout                — over `query_timeout`
├── FutureTimestamp             — beyond `future_write_tolerance`
├── TransientOverload           — memtable at capacity; retry after the flush
├── PersistentOverload          — the WAL refuses writes, or no maintenance thread;
│                                 reopen the database
└── Internal                    — a bug or damage; the message says what failed
```

`chronixd` maps every variant to a status and a machine-readable `code`, the same for
HTTP and gRPC; see the [HTTP API](@/reference/http-api.md).

**Library code does not panic on bad input.** Fallible work returns a `Result`, and an
error that does not stop an operation, such as a file that could not be cleaned up, is
logged.
