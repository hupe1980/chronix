+++
title = "Use Chronix from Python"
description = "Install the Python client, write and query Chronix over HTTP, and read results as Arrow tables through Flight SQL."
weight = 120
aliases = ["/docs/client-sdks/"]
+++

`chronix-client` is an async Python client for a [Chronix server](@/learn/server.md),
built on `httpx`.

## Install

```bash
pip install chronix-client
```

With pandas support:

```bash
pip install "chronix-client[pandas]"
```

## Write and query

```python
import asyncio
from chronix_client import ChronixClient, Point, TimeRange

async def main():
    async with ChronixClient("http://localhost:8086") as client:
        # Write data points
        await client.write([
            Point(
                measurement="cpu",
                fields={"usage": 42.5, "idle": 57.5},
                tags={"host": "server-1", "region": "us-east"},
            )
        ])

        # Structured query
        result = await client.query(
            "cpu",
            TimeRange(start=0, end=2**63 - 1),
            tags={"host": "server-1"},
        )
        for row in result:
            print(row)

        # SQL query
        sql_result = await client.sql(
            "SELECT host, AVG(usage) FROM cpu GROUP BY host"
        )
        df = sql_result.to_dataframe()  # Requires pandas extra

asyncio.run(main())
```

## Write formats

**JSON writes:**
```python
await client.write([
    Point("cpu", {"usage": 42.5}, tags={"host": "a"})
])
```

**InfluxDB line protocol:**
```python
await client.write_line_protocol([
    "cpu,host=a usage=42.5 1700000000000000000",
    "mem,host=a total=16384i 1700000000000000000",
])
```

**Idempotent writes.** A second write with the same key raises `WriteError` with
status 409, so a retry cannot store a batch twice:

```python
await client.write(points, idempotency_key="batch-001")
```

**History.** `await client.write(points, backfill=True)` accepts points older than
the out-of-order window.

## PromQL

```python
# Instant query
result = await client.prom_query('cpu_usage{host="server-1"}')

# Range query
result = await client.prom_query_range(
    'rate(cpu_usage[5m])',
    start="2024-01-01T00:00:00Z",
    end="2024-01-02T00:00:00Z",
    step="60s",
)

# Label discovery
labels = await client.prom_labels()
values = await client.prom_label_values("host")
```

## Arrow Flight SQL

For large results, read Arrow tables through the ADBC driver,
which the client installs:

```python
import adbc_driver_flightsql.dbapi

uri = ChronixClient.flight_sql_uri("localhost", 8817)
conn = adbc_driver_flightsql.dbapi.connect(uri)
cursor = conn.cursor()
cursor.execute("SELECT * FROM cpu WHERE _time > now() - INTERVAL '1 hour'")
table = cursor.fetch_arrow_table()
df = table.to_pandas()
```

## Authentication and namespaces

```python
client = ChronixClient(
    "http://localhost:8086",
    api_key="your-api-key",
    namespace="production",
)
```

## Errors

A `BackpressureError` (429, 503, 507) is worth retrying after `.retry_after`
seconds. Every error carries the server's `.hint`.

```python
from chronix_client import ChronixError, WriteError, QueryError, ConnectionError

try:
    await client.write(points, idempotency_key="dup")
except WriteError as e:
    print(f"Write failed (HTTP {e.status_code}): {e}")
except ConnectionError as e:
    print(f"Cannot reach server: {e}")
```
