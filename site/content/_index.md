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
stat = "246 MiB"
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
stat = "475×"
stat_note = "compression on decimal meter data"
body = "A Decimal type with the scale on the column, exact through the WAL, every wire format and every aggregate. Pcodec recovers the integer behind a float: 5–29× on realistic sensor data."
href = "@/reference/data-model.md"
more = "The data model"

[[extra.cards]]
title = "Speaks your protocols"
stat = "PromQL · OTLP · Influx · Flight"
stat_note = "tested with the bytes real clients send"
body = "Prometheus remote write and read with native histograms, OpenTelemetry metrics, InfluxDB line protocol and Arrow Flight SQL. Point Grafana at it as a Prometheus data source."
href = "@/guides/ingest.md"
more = "Send data"
+++
