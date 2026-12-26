+++
title = "Send data to Chronix"
description = "Point Prometheus remote write, Telegraf, the OpenTelemetry Collector, Kafka or MQTT at Chronix — the endpoints and settings each client needs."
weight = 10
+++

Point the client you already run at Chronix: Prometheus, Telegraf and the OpenTelemetry Collector need only its address. Chronix can also subscribe to Kafka and MQTT itself. To write from your own code, use the [JSON API](@/reference/http-api.md), [gRPC or Arrow Flight](@/reference/grpc-and-flight.md) or the [Python client](@/guides/python.md).

| Client | Set |
|---|---|
| [Prometheus](#prometheus) | `remote_write` → `http://chronix:8086/api/v1/prom/write` |
| [Telegraf](#telegraf), InfluxDB clients | `urls = ["http://chronix:8086"]` |
| [OpenTelemetry Collector](#opentelemetry) | `endpoint: http://chronix:8086` |
| [Kafka, MQTT](#kafka-and-mqtt) | A `[kafka]` or `[mqtt]` section in Chronix |

With authentication on, each sends `Authorization: Bearer <key>`; with several
tenants, also `X-Namespace`. See [Secure a server](@/guides/secure-a-server.md).

Live data may arrive up to `ooo_shard_tolerance` shards late. To load anything
older, add `?backfill=true` to the URL.

## Prometheus

```yaml
# prometheus.yml
remote_write:
  - url: http://chronix:8086/api/v1/prom/write
    send_native_histograms: true
    # Optional; omit for remote write 1.0, which also carries histograms.
    protobuf_message: io.prometheus.write.v2.Request

remote_read:
  - url: http://chronix:8086/api/v1/prom/read
```

Remote write 1.0 and 2.0 are both accepted, and each metric keeps its name. A
2.0 write answers with the samples and native histograms it stored, in the
`X-Prometheus-Remote-Write-…-Written` headers. Exemplars are not stored.

- **`NaN` and `±Inf` are skipped**, staleness markers included; the rest of the
  request is stored.
- **A write with refused points answers `400`** with the counts, and the other
  points are stored. Prometheus does not retry it, which is right: the same
  points would be refused again.
- **One metric holds numbers or histograms**, not both. The second kind is
  refused.

Remote read returns floats and native histograms, applies all four matcher
types, and is bounded like a PromQL query.

## Telegraf

```toml
[[outputs.influxdb]]
  urls = ["http://chronix:8086"]
  database = "telegraf"

# or, for the v2 client
[[outputs.influxdb_v2]]
  urls = ["http://chronix:8086"]
  bucket = "metrics"
  organization = "acme"
```

Any InfluxDB v1 or v2 client works the same way: gzip and `precision` are
supported; `db`, `bucket`, `org` and `rp` are accepted and ignored. A malformed
line does not lose the batch: the good lines are stored, and the `400` counts
both. The [line protocol rules](@/reference/http-api.md#write-endpoints)
are in the HTTP reference.

## OpenTelemetry

```yaml
exporters:
  otlphttp:
    endpoint: http://chronix:8086
```

The exporter appends `/v1/metrics`. Protobuf and JSON are accepted. Resource,
scope and data-point attributes become tags; an array or a map becomes its JSON
text.

| Instrument | Stored as |
|---|---|
| Sum | field `value`, so the metric keeps its name |
| Gauge | field `gauge` |
| Histogram, explicit or exponential | field `value`, a native histogram |
| Summary | fields `count`, `sum`, `quantile_<q>` |

A histogram answers `histogram_quantile` and the classic `_bucket`, `_count`
and `_sum` names.

**Sums and histograms must be cumulative.** Delta temporality is refused,
because `rate()` over stored deltas is wrong. Set the SDK to cumulative, or add
the Collector's `deltatocumulative` processor.

A point that cannot be stored does not fail the request. The answer is `200`,
and its `partial_success` says how many points were refused and why; the Collector logs it. Points
marked as having no recorded value, and `NaN` or `±Inf` numbers, are skipped.

## Kafka and MQTT

Release binaries and the default build leave the connectors out, so install the
server with the one you need:

```sh
cargo install chronixd --locked --features kafka  # or mqtt, or all-connectors
chronixd --config /etc/chronixd.toml
```

Then set the broker and topics in the
[connector configuration](@/reference/configuration.md#connectors).

A connector runs in the background. It reconnects with backoff, so the server
starts whether the broker is up or not, and it stores a backlog however late it
arrives. `GET /api/v1/connectors` says what each is doing; alert on
`chronix_connector_up`.
