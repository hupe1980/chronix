+++
title = "Chronix — embedded time-series database for Rust"
description = "Store and query time-series data with Chronix, an embedded Rust database with SQL, PromQL, rollups, forecasting and a server for Grafana."
template = "index.html"
insert_anchor_links = "none"

[extra]
bare_title = true
eyebrow = "Embedded time-series database · Rust"
tagline = "The time-series database you add with Cargo."
lede = """
Embed Chronix in a Rust application or run it as a server behind Grafana.
Query readings with SQL or PromQL, build rollups and forecast demand.
"""

# Zola highlights Markdown, not Tera, so code lives here and the template
# renders it with `| markdown`.
hero_code = """
```rust
use chronix::prelude::*;

// The gateway preset: small memory budgets, serial reads.
let db = Chronix::open_small("/var/lib/chronix")?;
let t = 1_700_000_000_000_000_000; // ns since the epoch

let key = SeriesKey::new("power", tags! { "meter" => "main" })?;
db.insert(&Point::new(key, fields! { "watts" => 231.45 }, t)?)?;

// PromQL, in-process. No server.
let power = db.promql("power_watts", t)?;
```
"""

server_code = """
```shellscript
# InfluxDB line protocol: Telegraf writes here unchanged
curl localhost:8086/write \\
  --data-binary 'power,meter=main watts=231.45'

# PromQL: what Grafana's Prometheus data source sends
curl localhost:8086/api/v1/query \\
  --data-urlencode 'query=power_watts'

# SQL: forecasting is an aggregate
curl localhost:8086/api/v1/chronix/sql \\
  -H 'content-type: application/json' -d '{"query":
  "SELECT unnest(forecast(watts, _time, 24)) FROM power"}'
```
"""

[[extra.cards]]
title = "In your binary"
stat = "220 MiB"
stat_note = "peak process RSS during a 50-meter event-day on Apple M4 Pro"
body = "The workload retains 25 hours of one-second readings and three years of quarter-hour means. Reproduce the disk, memory and recovery measurements on your gateway."
href = "@/guides/edge-budget.md"
more = "Measure an edge deployment"

[[extra.cards]]
title = "Analytics in the engine"
stat = "ARIMA · ETS · CUSUM"
stat_note = "matched against statsmodels and scipy"
body = "Forecast with calibrated intervals or declare a detector that writes verdicts as new readings arrive."
href = "@/guides/forecast-and-detect.md"
more = "Forecast and detect"

[[extra.cards]]
title = "Exact where it matters"
stat = "0.75 bytes"
stat_note = "for a voltage reading that takes 8 as a double"
body = "Compression is lossless, and a Decimal type keeps registers and prices exact through the log, every wire format and every aggregate."
href = "@/reference/data-model.md"
more = "The data model"

[[extra.cards]]
title = "Speaks your protocols"
stat = "PromQL · OTLP · Influx · Flight"
stat_note = "tested with the bytes real clients send"
body = "Prometheus remote write and read with native histograms, OpenTelemetry metrics, InfluxDB line protocol and Arrow Flight SQL. Point Grafana at it as a Prometheus data source."
href = "@/guides/ingest.md"
more = "Send data"

[[extra.faq]]
q = "What is Chronix?"
a = "Chronix is an open-source time-series database written in Rust. It runs inside your application as a Cargo dependency, or as the server `chronixd`. It answers SQL and PromQL, and has rollups, forecasting and anomaly detection built in."

[[extra.faq]]
q = "Does it need a server?"
a = "No. `Chronix::open_small` opens a directory, and the database runs in your process with one background thread. The server is the same engine behind HTTP, gRPC and Arrow Flight SQL."

[[extra.faq]]
q = "Does it work with Grafana?"
a = "Yes. Add `chronixd` as a Prometheus data source; no plugin is needed. Dashboards for Chronix itself come with the binary."

[[extra.faq]]
q = "Can it replace Prometheus or InfluxDB?"
a = "On a single node, for storage and queries: it accepts Prometheus remote write, OpenTelemetry metrics and InfluxDB line protocol, and answers PromQL. It does not scrape targets, and it does not run InfluxQL or Flux."

[[extra.faq]]
q = "Does Chronix scale out to a cluster?"
a = "No. Chronix runs on one node, and there is no replication between nodes. Durability beyond the machine comes from checkpoints, backups and Parquet files on S3, GCS or Azure."

[[extra.faq]]
q = "Is it ready for production?"
a = "Chronix is before 1.0. Acknowledged writes survive a crash, but a minor release may change the API or the file format, and there is no migration between formats. Read the changelog before you upgrade."
+++
