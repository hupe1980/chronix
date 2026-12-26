+++
title = "Compaction"
description = "How Chronix merges segments in the background: which segments it picks, what bounds write amplification, deletes, and what a reader sees."
weight = 50
aliases = ["/internals/compaction/"]
+++

Every flush adds a segment file. Compaction merges those files so a query has
fewer to open, and drops the rows that were overwritten or deleted. It runs on
the maintenance thread; there is nothing to schedule and no strategy to choose.

## What is merged

A merge never leaves one **(time shard, measurement)** group: data from two
different hours is never rewritten together, so a shard that stopped receiving
writes is soon merged for the last time.

Inside a group the picker takes a run of the **newest** segments. The run starts
with the newest and keeps growing while the next older segment is no larger than
the run so far. At four segments it is merged into one.

```text
older ──────────────────────────────▸ newer
[ 90 MB ]  [ 9 MB ] [ 8 MB ] [ 8 MB ] [ 8 MB ]
           └──────── merged into 33 MB ───────┘
```

The 90 MB segment stays: it is larger than everything newer than it together.
Two properties follow from the rule:

- **Bounded write amplification.** A segment is rewritten only together with at
  least its own size of newer data, so its rows end up in a file at least twice
  as large each time. Over *n* flushes a row is rewritten O(log *n*) times.
- **Last write wins.** The run is always at the new end, so its output takes its
  inputs' place in age order and an older value can never overtake a newer one.

## What a merge does

Inputs are merged in series and time order. Rows with the same series and
timestamp collapse to the latest write:

```text
older segment: (cpu host=web1, ts=100, 72.5)
newer segment: (cpu host=web1, ts=100, 73.1)
merged:        (cpu host=web1, ts=100, 73.1)
```

The merge is a stream. It holds one decoded row group per input, so its memory
does not grow with the size of the segments. Closing the database stops a running
merge at the next row group and leaves no file behind.

The output is written with the compression level a flush uses, to a temporary file, synced and renamed. One catalog
record then adds it and retires the inputs, so a crash leaves either the old
files or the new one, never both and never neither. Queries that already hold
the old files keep reading them; the files are removed when the last reader is
done.

## Deletes

A delete records a tombstone; the merge is what removes the rows from disk. Each
tombstone lists the segments that existed when it was issued and is discarded
only when none of them is left. To force the rows out now, see
[physical series deletion](@/guides/physical-series-deletion.md).

## When merging falls behind

If any one group holds more than 16 segments, each write waits 10 ms per segment
above that, at most 500 ms, until merging has caught up.
`chronix_compaction_backpressure_active` is 1 while it does, and
`chronix_compaction_failures_total` counts merges that failed; the inputs stay in
place and are tried again on the next pass.

## Related

- [Storage engine](@/explanation/storage.md) — the maintenance thread
- [Performance tuning](@/guides/tune-performance.md)
