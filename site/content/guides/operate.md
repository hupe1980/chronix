+++
title = "Operate a server"
description = "Deploy chronixd, monitor it, inspect a data directory, upgrade safely, handle a full disk and troubleshoot."
weight = 110
aliases = ["/docs/operations/"]
+++

Deploy `chronixd`, watch it, and know what to do when something is wrong. If you embed Chronix, the sections on inspecting, upgrading and full disks apply to you too.

## Install and start

```bash
# Install: Homebrew (macOS, Linux), from source, or a binary from
# https://github.com/hupe1980/chronix/releases
brew install hupe1980/tap/chronixd
cargo install chronixd --locked

# Try it with a generated week of data, on loopback, deleted on exit
chronixd --demo

# Run with defaults (data in ./chronix-data, listen on 0.0.0.0:8086)
chronixd

# Custom configuration
chronixd --config /etc/chronix/chronixd.toml
```

**Validate the file before it reaches a node.** `--check-config` applies the
file, the environment and the flags, runs every startup validation, prints
what it resolved to, and exits without opening the database or binding a
port — so a typo, a `[tracing]` section this build cannot honour, or an
`[auth]` section that authenticates nobody fails in CI rather than on the
node:

```bash
chronixd --config /etc/chronix/chronixd.toml --check-config
```

It exits non-zero on a bad file, so it works as a deploy gate. See
[Configuration](@/reference/configuration.md).

### Let the OS assign listener ports

```bash
RUST_LOG=info chronixd --bind 127.0.0.1:0 --grpc-bind 127.0.0.1:0 --flight-bind 127.0.0.1:0 --log-format json
```

The INFO record with
`fields.message` equal to `chronixd started` contains the bound socket
addresses in `fields.http`, `fields.grpc`, and `fields.flight_sql`.
Use the HTTP address for the `/ready` probe.

## Monitoring

### Cardinality

Every new series counts against `max_series_cardinality`, and a namespace's
against its `max_series`; past the limit, writes of new series are refused.
To see what is growing:

```bash
curl -s localhost:8086/api/v1/status/tsdb?limit=5 | jq '.data | {
  headroom: .chronix.headroom,
  measurements: .seriesCountByMetricName,
  labels: .labelValueCountByLabelName }'
```

A label whose value count climbs with the series count — a request ID, a
timestamp, a session — is the usual cause: move it into a field.

### Metrics and dashboards

`/metrics` serves Prometheus metrics. Start with the
[ones to alert on](@/reference/metrics.md#alert-on-these). The server carries
matching Grafana dashboards: `chronixd --export-dashboards ./grafana/`, then
[import them](@/guides/grafana.md#3-pre-built-dashboards).

### Distributed Tracing

Enable OpenTelemetry trace export:

```toml
[server]
log_format = "json"

[tracing]
service_name = "chronixd"

[tracing.otlp]
endpoint = "https://otel-collector:4317"
sampling = { ratio = 0.01 }
```

Requires a build with the `otlp` feature (`cargo install chronixd --features otlp`);
without it the section is a startup error rather than a collector that never
receives anything.

The decision to sample is taken before a request can fail. To keep every
failed one, sample in the collector (`tail_sampling`), or set
`always_sample_errors = true`, which records **every** trace.

Every HTTP request, gRPC call and Flight SQL call gets a span, and an incoming
W3C `traceparent` header continues the caller's trace, so a query appears inside
the trace of the dashboard or service that sent it. `sampling` decides what is
exported; the caller's sampled flag does not. The spans are at `info`, so a
`log_filter` above it exports none.

## Inspecting a data directory

`chronixd inspect` answers the first questions about a data directory — is it
in use, was it closed cleanly, which format version, what does it hold —
without opening it. It writes, locks and replays nothing, so it is safe on a
directory a running server holds, on a read-only copy taken off a gateway, and
on a directory another chronix version wrote.

```console
$ chronixd inspect /var/lib/chronix
/var/lib/chronix  not closed cleanly · format 1

holder    pid 75279 on gw-0042 · chronix 0.15.0 · opened 3 h ago
formats   catalog ✓  segment ✓  wal ✓  series ✓
series    5 · budget 1 000 000 (default)
wal       2 files · 1 912 records to replay (3.4 MiB) · seq 88 121–90 032

measurement  segments  series       size  oldest      newest
battery             4       1    3.7 KiB  2026-11-17  3 min ago
grid                4       2    3.7 KiB  2026-11-17  3 min ago
pv                 73       1   61.8 KiB  2026-11-14  15 min ago

problems  none
next      the next open replays 1 912 WAL records (3.4 MiB); nothing
          acknowledged is lost
```

The first line is the state:

| State | Meaning |
|---|---|
| `in use` | The writer record names a running process on this host |
| `erase pending` | A writable open completes a committed local erasure before serving data |
| `closed cleanly` | The last process closed it; the next open replays nothing |
| `not closed cleanly` | The last process stopped without closing; the next open replays the WAL records shown |
| `state unknown` | The `LOCK` file names a process on another host — live there, or a copy taken while it ran |

Read-only sessions take shared locks without writing holder records.

A damaged file or one of another format version is listed under
`problems` by name, and the report continues. `next` says what to do.

| Flag | |
|---|---|
| `--json` | One JSON document (`"schema": "chronix.inspect/1"`) instead of the report |
| `--fast` | Skip the `.series` sidecars: one read per segment fewer, no series counts |
| `--config PATH` | Take the cardinality budget from this server configuration |

Exit status is `0` when a report was printed, problems included, and `1` when
the path is not a chronix data directory. From Rust, `chronix::inspect::inspect`
returns the same report as a struct.

## Decommission an embedded store

Stop ingestion, release other database handles and SQL sessions, and call
`db.erase()?` on the sole writable handle. A successful return covers the
live local store. If an I/O error interrupts cleanup, correct the filesystem
problem and reopen for writing. Chronix finishes a pending erase before WAL
replay. A read-only open refuses a pending erase.

Chronix owns the complete contents of its catalog, WAL, segment and spill
directories. Keep application files and separate backups outside those trees.
The stable `LOCK` file stays in place. A checkpoint, including one made with
hard links on the same volume, remains independently readable. Include backups,
exports and archived objects in the device owner's retention decision.
[Embedded delete and drop](@/reference/rust-api.md#delete-and-drop).

## Upgrading and the on-disk format

The on-disk format is **version 1**. Until Chronix 1.0 a release may change it in
place, and its [changelog](https://github.com/hupe1980/chronix/blob/main/CHANGELOG.md)
entry says so first; from 1.0 it is frozen. If the changelog names no format
change, upgrading is replacing the binary.

Nothing is converted. When the format changed:

1. With the **old** version, export what you need. Include rollup tiers whose raw
   data has expired: they are the only copy of that history.
2. Start the new version on a **new, empty** directory and import.

A directory in an earlier format is refused by name when it is opened, and nothing in it is
changed.

## When the disk fills

A write that cannot be made durable answers **`507 Insufficient Storage`**;
gRPC answers `RESOURCE_EXHAUSTED` with the same text.

```json
{"error": "no space left on the data volume: WAL error: WAL I/O error: No space left on device (os error 28)",
 "code": "STORAGE_FULL"}
```

`507` is a 5xx, so retrying clients keep retrying — the condition usually
clears when a log rotates or retention runs.

**Nothing is lost.** The WAL rewinds to its last durable offset, so writes
resume once space returns without a restart, and a record the caller was told
had failed is never written later. A flush that cannot write its segment
leaves the memtable frozen for the next attempt. Reads keep working and
`/ready` stays `200`: this is back-pressure, not a reason to leave the load
balancer.

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `400 NAMESPACE_QUOTA_EXCEEDED` | Tenant at its series or measurement quota | Read `/api/v1/namespaces/{ns}/usage`; raise the quota or delete unused series |
| `429 NAMESPACE_RATE_LIMITED` | Tenant over its ingestion rate | Clients retry after `Retry-After`; raise `max_ingestion_rate` if the rate is expected |
| `503 QUERY_SLOTS_BUSY` | Every query slot was taken until the deadline | Find the slow queries, or raise `server.max_concurrent_queries` |
| The server refuses to start | A setting is wrong; the message names it | Run `chronixd --config … --check-config` until it passes |
| `BACKPRESSURE` (503) | The memtable is at capacity and a flush is running | Slow the ingestion rate, raise `database.max_memtable_memory`, or move to faster storage. Watch `chronix_write_admission_rejected_total{reason="memtable_full"}` |
| `OVERLOADED` (503) | The WAL is poisoned by a failed `fsync` | Close and reopen the database; the file's contents are unknown after the kernel dropped its dirty pages |
| `QUERY_TIMEOUT` (504) | A query exceeded its deadline | Narrow the time range, or raise the setting the message names |
| `WRITE_TIMEOUT` (504) | The server stopped waiting for a write | The write may still have landed — retry it; a point is identified by its series and timestamp |
| `retention: rollups not yet materialised` | A rollup fed by this data has not caught up, or has a repair pending | Expected and self-healing: the next maintenance pass materialises and the pass after it drops the data. Persisting means a rollup is failing — check for `rollup materialisation failed` |
