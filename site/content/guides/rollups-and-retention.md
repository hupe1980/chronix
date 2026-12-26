+++
title = "Rollups and retention"
description = "Keep raw data for days and summaries for years: declare calendar rollup tiers, set retention per measurement, and delete data safely."
weight = 60
+++

Keep raw data for as long as you need detail, and summaries for as long as you need history. Declare rollup tiers on calendar buckets, set retention per measurement, and Chronix keeps raw data until every tier that needs it is materialised.

## Declare a tier at startup

Use `ensure_rollup` each time the gateway opens its database. An equivalent
declaration keeps the existing buckets and materialisation watermark. If a
property differs, `DbError::RollupDefinitionConflict` names the differing
properties. Use `create_rollup` when a duplicate name should be an error.

```rust
use chronix::{RollupAggFn, RollupBuilder};

let tier = RollupBuilder::new()
    .name("qh")
    .source("power")
    .target("power_15m")
    .every("15m")
    .group_by("point")
    .aggregation(RollupAggFn::Avg)
    .aggregation(RollupAggFn::Count)
    .build()?;
db.ensure_rollup(tier)?;

// t is the start of a quarter in nanoseconds since the Unix epoch.
let quarter = db.rollup_where("qh", t, t, &[("point", "grid")])?;
```

Both endpoints select **bucket starts, inclusively**. For a quarter starting
at 12:00, the window [12:00, 12:00] includes readings at 12:00 and 12:07.
Readings of 0 W and 1,000 W give `watts_avg = 500.0` and `watts_count = 2`
on either side of the watermark. A window starting at 12:01 excludes that
quarter. An open bucket reflects the observations available at read time.

Once the source schema is known, a tag with no matching observations returns
zero rows with the rollup's typed columns. A client can look up
`watts_count` as Arrow `UInt64` on populated and empty results. A recorded
zero contributes one sample.

On a server, declare the same tier with
[`POST /api/v1/rollups`](@/reference/http-api.md#rollups).

Each tier needs a target of its own: a repair replaces whole buckets of the
target, so two rollups cannot share one. A tier may feed the next
(1 s → 1 min → 15 min), which then advances as far as its source has.

## Read a tier

`db.rollup(name, start, end)` returns the finished buckets, joined to the
unfinished ones computed from the source, so a chart reaches the present.
`db.rollup_where(name, start, end, &[("host", "a")])` reads only matching
series; each key must be one the rollup groups by.

The target is also an ordinary measurement for SQL and PromQL. Read that way,
it ends at the last finished bucket.

## How a tier stays correct

The maintenance thread computes a bucket once its input is final: when the
out-of-order window has closed over it. The position is stored in the
catalog, so a restart neither repeats nor forgets.

**Late changes are repaired.** A backfill, an import or a delete into finished
buckets marks them, and the next pass recomputes exactly those, in this tier
and in the ones it feeds. Deleting raw data therefore removes it from the
summaries too. To repair at once, or after a change Chronix could not see:

```rust
// A device was offline for a day; its backlog arrives now.
db.backfill(&points)?.into_complete()?;
db.refresh_rollup("energy_15m", start_ns, end_ns)?;
```

**Buckets whose raw data has expired are final.** They are the only record of
that time, so a late write does not recompute them and `refresh_rollup` refuses
the range.

## Set retention

Without a retention setting, nothing is ever deleted.

```toml
[database]
retention_secs = 2592000                            # 30 days
measurement_retention = { debug_metrics = 604800 }  # 7 days
```

A rollup's own `retention_seconds` (`retention_ns` in Rust) applies to its
target. The maintenance thread enforces all of them every
`maintenance_interval`.

**Raw data waits for its summaries.** A segment is dropped only when every tier
of the chain it feeds has passed it and has no repair pending. Cold archiving
waits in the same way. If raw data outlives its retention, look for a failing
rollup: `chronix_rollup_failures_total`, or `pending_repairs` in the rollup
listing.

**Age is measured from the newest data, not only from the clock**: from the
earlier of the wall clock and the newest stored timestamp.

- A clock that jumps ahead cannot expire everything.
- A database that stops receiving writes keeps its history. To free that space,
  delete the data.

Series whose data has all expired leave the cardinality budget, so replacing
devices does not use it up.

## Deletes

A delete names a **time interval of a series**. There is no form that masks a
series forever:

- A delete without an end stops at the newest timestamp the series holds, so
  **writing to a deleted series re-creates it**.
- A later backfill into the deleted interval is visible. A tombstone applies to
  the segments in scope when Chronix issued the delete.

Chronix persists the tombstones before returning. Compaction reclaims the
masked rows when it rewrites those segments. Check `segments_skipped` for
unreadable segments before treating the scan as complete. For a device
handover, call the embedded database's `erase()` method to remove live local
files in one operation. [Delete and drop](@/reference/rust-api.md#delete-and-drop).

## Check that a delete is complete

A delete skips a segment it cannot read rather than failing, so
`segments_skipped` above zero means that matching data may remain. It is in
every delete response. If deletes are an obligation for you, alert on the
counter too:

```yaml
- alert: ChronixPartialDelete
  expr: increase(chronix_delete_segments_skipped_total[15m]) > 0
  annotations:
    summary: "A delete could not scan every segment — data may remain"
```

The same signal is returned inline as `segments_skipped` on the HTTP and gRPC
delete responses, so callers can retry without waiting for a scrape.

A delete hides rows at once and is durable when it returns. The bytes go when
compaction rewrites the segments that held them. To prove that they are gone,
use [physical series deletion](@/guides/physical-series-deletion.md);
`chronix_tombstone_count` shows what is still waiting.
