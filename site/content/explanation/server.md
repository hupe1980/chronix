+++
title = "Server architecture"
description = "How chronixd is put together: the HTTP, gRPC and Flight SQL surfaces, wire-protocol decoding, ingestion connectors and tracing."
weight = 160
aliases = ["/reference/server/"]
+++

`chronixd` is the embedded engine behind network surfaces. One shared
`Chronix` handle serves HTTP (the native API, PromQL, the wire protocols, MCP
and the console), gRPC and Arrow Flight SQL, and the optional Kafka and MQTT
connectors write into it. A write over any surface is visible on every other
surface at once. Everything below the surfaces — storage, maintenance,
analytics — is the library, unchanged.

```text
            HTTP :8086            gRPC :8087        Flight SQL :8817     Kafka · MQTT
  (REST, PromQL, Influx, OTLP,       │                   │              (connectors)
   remote write/read, MCP, console)  │                   │                   │
                 └───────────────────┴─────────┬─────────┴───────────────────┘
                                who → namespace → Cedar → rate limits
                                               │
                                        Arc<Chronix>  (blocking calls run off the async runtime)
```

## Surfaces

| Surface | Routes or service | Protocol |
|---|---|---|
| Native API | `/api/v1/…` | JSON |
| PromQL | `/api/v1/query`, `/query_range`, `/series`, `/labels`, `/status/tsdb` | Prometheus HTTP API |
| Prometheus remote write / read | `/api/v1/prom/write`, `/api/v1/prom/read` | protobuf + snappy, RW 1.0 and 2.0 |
| InfluxDB line protocol | `/write`, `/api/v2/write`, `/api/v1/write` | line protocol, gzip accepted |
| OTLP metrics | `/v1/metrics`, `/api/v1/otlp/metrics` | protobuf or JSON |
| MCP | `/mcp` | Model Context Protocol, streamable HTTP |
| Console | `/console` | a static page that calls the routes above |
| gRPC | `:8087` | write (unary and streaming), query, SQL, schema, delete |
| Flight SQL | `:8817` | SQL queries; bulk writes with `DoPut` |
| Operations | `/health`, `/ready`, `/metrics` | |

Every data request passes one gate, whichever protocol it came by: the credential, the
namespace (it must exist and the credential must be allowed in it), the Cedar policy, the
namespace's request rate. The same mistake gets the same answer everywhere:

| Refusal | HTTP | gRPC, Flight SQL |
|---|---|---|
| No valid credential | 401 | `UNAUTHENTICATED` |
| Issuer's keys unavailable | 503 | `UNAVAILABLE` |
| Unknown namespace | 400 | `INVALID_ARGUMENT` |
| Namespace or action not allowed | 403 | `PERMISSION_DENIED` |
| Over the request rate | 429 with `Retry-After` | `RESOURCE_EXHAUSTED` with a retry delay |

**How it behaves:**

- **One database.** The engine's methods are synchronous; the server runs them
  on blocking threads, so a slow query never stalls the async runtime.
- **Bounded queries.** Queries on every protocol share `max_concurrent_queries`
  slots, and each has one deadline that covers waiting for a slot, running and
  delivering the result. Writes and health checks never wait for a slot.
- **Graceful shutdown.** `SIGTERM` or `SIGINT` stops accepting connections,
  drains requests and connectors, flushes and closes the database.
- **TLS** with rustls on all three listeners when configured, with certificate
  reload; mutual TLS optional.
- **One result encoder.** Every JSON and protobuf answer goes through the same
  Arrow-to-JSON conversion, which has no catch-all arm — a new Arrow type is a
  build error, not a silently wrong cell. Flight SQL streams Arrow unchanged.

## Ingestion connectors

Kafka and MQTT are compile-time features (`kafka`, `mqtt`, or `all-connectors`),
configured under `[kafka]` and `[mqtt]` and listed at `GET /api/v1/connectors`.

| | Kafka (`krafka`, pure Rust) | MQTT (`rumqttc`) |
|---|---|---|
| Payload | line protocol or JSON | line protocol or JSON |
| Measurement of a JSON payload | topic name, or `topic_measurement_map` | last topic segment, or `topic_measurement_map`; the levels between become tags |
| Delivery | at least once: offsets are committed after the points are stored | at least once with QoS 1 or 2: a message is acknowledged after its points are stored |
| Transport | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`; SCRAM or PLAIN; private CA | plaintext or TLS; private CA, client certificate |

Both treat trouble the same way:

- **The broker is away:** retry, pausing 250 ms at first and 30 s at most. The status is
  `reconnecting`, and `failed` with the reason after eight attempts; retrying goes on.
- **The database cannot take the points now** (overload, a full disk): nothing is
  acknowledged and the same messages are tried again.
- **A message or point that can never be stored** (malformed, another field type, a
  timestamp in the future): counted, logged and passed over, so it does not block the
  rest.
- **A backlog:** points older than the out-of-order window are backfilled, so what queued
  up during an outage is not lost.
- **The broker refuses a topic** (a missing ACL): the status is `reconnecting`, then
  `failed` with the broker's reason, until access is granted. The other topics are read
  on, and no restart is needed.

The status is `running`, `idle`, `reconnecting`, `failed` or `stopped`. A broker that is
down does not make the node unready — `/ready` asks only whether the database accepts
writes — so alert on `chronix_connector_up`.

## Observability

- **Metrics** at `/metrics` in Prometheus format: request, ingest, query,
  storage, connector and analytics series, with histograms for latencies. The
  full list is in the [metrics reference](@/reference/metrics.md).
- **Logs** as text, compact text or JSON, filtered with `RUST_LOG`-style
  directives.
- **Traces** with the `otlp` feature: spans exported over OTLP, sampled always,
  never or by ratio, with errors always sampled if asked. Every
  HTTP request, gRPC call and Flight SQL call is a span, and a W3C `traceparent`
  header continues the caller's trace.

## Embedding the server

`chronixd` is a library too. `chronixd::server::run_with(config, extensions)`
starts the same server with additional `Extension`s — each gets the database
handle, can add routes inside the auth and policy layers, and is stopped in
reverse order on shutdown. `chronixd --demo` is built this way.

## Related

- [HTTP API](@/reference/http-api.md)
- [Configuration](@/reference/configuration.md)
- [Secure a server](@/guides/secure-a-server.md)
- [Ingest data](@/guides/ingest.md)
