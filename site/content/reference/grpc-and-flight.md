+++
title = "gRPC and Flight SQL"
description = "The chronixd gRPC service and Arrow Flight SQL endpoint: methods, ports, authentication and how to connect ADBC and JDBC clients."
weight = 40
+++

`chronixd` serves a gRPC API on port 8087 and Arrow Flight SQL on port 8817. Flight SQL returns Arrow record batches, so ADBC, JDBC and Python clients read results without conversion.

## Credentials and namespaces

Every call passes the same checks as an HTTP request, in the same order. Send
the token as `authorization: Bearer <token>` metadata, and the namespace, when
it is not `default`, as `x-namespace`.

| Status | Means |
|---|---|
| `UNAUTHENTICATED` | Missing or invalid credentials |
| `INVALID_ARGUMENT` | The namespace does not exist, or the request is malformed |
| `PERMISSION_DENIED` | The credential may not use this namespace, or a policy refuses the action |
| `RESOURCE_EXHAUSTED` | Over a rate limit or a quota, no free query slot, or a Flight result over `sql_max_rows`. A retryable one carries a `grpc-retry-pushback-ms` trailer |
| `DEADLINE_EXCEEDED` | The query or write ran out of time |
| `UNAVAILABLE` | The memtable is full, the server is closing, or the identity provider's keys cannot be fetched |

With TLS configured, both ports use it.

## gRPC API

The [proto definition](https://github.com/hupe1980/chronix/blob/main/crates/chronixd/proto/chronix.proto)
has one service, `chronix.v1.ChronixService`:

| Method | Type | Description |
|--------|------|-------------|
| `Write` | Unary | Write a batch of points |
| `StreamWrite` | Client streaming | Write a stream of points, batched by the server |
| `Query` | Server streaming | Read rows of one measurement |
| `ExecuteSql` | Unary | Run a read-only SQL query |
| `ListMeasurements`, `GetSchema` | Unary | The measurements, and one's columns |
| `Delete` | Unary | Delete points; check `segments_skipped` |
| `DropMeasurement` | Unary | Drop a measurement |
| `ServerInfo` | Unary | Version, uptime and counts; the caller's own under multi-tenancy |

```bash
grpcurl -plaintext -import-path crates/chronixd/proto -proto chronix.proto \
  -d '{}' localhost:8087 chronix.v1.ChronixService/ServerInfo
```

**Queries.** `Query` sends rows as it reads them, so a large result needs no
memory on the server. An error arrives as the final status, after the rows
read so far: only a stream that ends in `OK` is complete. The deadline,
`sql_query_timeout_secs`, covers the wait for a slot, the scan and your reading
of it; a client too slow to read gets `DEADLINE_EXCEEDED`. `ExecuteSql`
collects its result, cuts it at `sql_max_rows` and says so in `truncated`.

**Streaming writes.** Points are stored every `stream_batch_size` points or
`stream_batch_interval_ms`, and when the stream closes. A message may carry a `dedup_key`:

- A key that was already written is skipped.
- A key another stream is writing right now ends the call with `ABORTED`.
  Retry it.
- A write that fails releases its keys.

Keys belong to a namespace, are shared with HTTP's `Idempotency-Key`, and are
remembered for `dedup_window_secs`.

**Timeouts.** A write not finished within `write_timeout_secs` answers
`DEADLINE_EXCEEDED`. It may still land; retrying it stores nothing twice.

**Drops.** `DropMeasurementResponse.outcome` is `measurement` or, under
multi-tenancy, `series`. For a measurement, check `segments_failed`,
`segments_deferred` and `scheduled_for_ms`; for series, `segments_skipped`.

## Flight SQL

Any Flight SQL client works: ADBC, the JDBC driver, DBeaver, Grafana's plugin.

```python
from adbc_driver_flightsql import dbapi

conn = dbapi.connect("grpc://localhost:8817")
cursor = conn.cursor()
cursor.execute("SELECT * FROM cpu WHERE host = 'srv1' LIMIT 10")
print(cursor.fetchall())
```

| Command | Description |
|---------|-------------|
| `CommandStatementQuery` | Run a read-only SQL query |
| `CommandStatementUpdate` | Write Arrow batches; its `query` is the measurement name |
| `CommandGetCatalogs`, `CommandGetTables`, `CommandGetTableTypes` | Discovery: one catalog, `chronix`, and each measurement as a `TABLE` |

An Arrow stream cannot say that it was cut, so a result over `sql_max_rows` is
refused with `RESOURCE_EXHAUSTED`. Add a `LIMIT`, narrow the range or raise the
setting. A result without rows still has its schema.

### Write Arrow batches

`DoPut` stores each batch as it arrives. The columns decide what they become:

| Column | Becomes |
|---|---|
| `timestamp`: `Int64` nanoseconds, or any Arrow timestamp | The time. Required, without nulls |
| A column the measurement already has | The same tag or field |
| A new string column, dictionary-encoded or not | A tag, or a field if its metadata has `role = "field"` |
| Integers, floats, decimals and booleans of any width | A field |

A column of any other type is refused by name.

To import history, put `{"backfill": true}` in the `app_metadata` of the schema
message or of the first batch. An unknown key is refused.
