//! Bounded-memory streaming scan execution.
//!
//! [`Chronix::execute_stream`](super::Chronix::execute_stream) reads every
//! surviving segment before merging, so its peak memory is the whole result.
//! [`BatchStream`] bounds it.
//!
//! Segments are written series-major, because that is what compresses, so a
//! segment's row groups are not time-ordered. Segments of a time-partitioned
//! LSM, however, rarely overlap: writes go to 1-hour shards and compaction
//! stays within a shard. [`BatchStream`] sweeps the catalog into
//! **time-disjoint buckets** and merges one bucket at a time; concatenating the
//! buckets in time order gives exactly what one global k-way merge would.
//! Peak memory is the largest bucket — about one shard — and a pathologically
//! overlapping set of segments degrades to a single bucket, never to a wrong
//! answer.
//!
//! # Ordering
//!
//! Deduplication is last-write-wins by input position, so within a bucket the
//! sources are oldest first: catalog order for segments, then the memtables,
//! which hold the newest writes.

use std::collections::VecDeque;

use arrow::array::{Array, Int64Array, RecordBatch};
use arrow::compute;
use arrow::datatypes::{Field, Schema, SchemaRef};
use chronix_core::TombstoneSet;
use chronix_engine::index::SegmentCatalogEntry;
use chronix_engine::segment::FieldPredicate;
use chronix_query::plan::{QueryPlan, TagFilter, TimeRange};

use crate::error::{DbError, Result};

use super::Chronix;
use super::query::SegmentScan;

/// Rows per emitted `RecordBatch`.
pub(super) const CHUNK_ROWS: usize = 65_536;

/// Read segments in parallel once a bucket holds at least this many — and
/// only when the database's parallelism budget is above one.
const PARALLEL_THRESHOLD: usize = 4;

/// One time-disjoint unit of work: the segments and memtable rows whose
/// timestamps fall in a single range that no other bucket covers.
#[derive(Default)]
struct Bucket {
    /// Segments in catalog order (oldest first) for last-write-wins.
    segments: Vec<SegmentCatalogEntry>,
    /// Memtable rows in this bucket's range, oldest memtable first.
    memtables: Vec<RecordBatch>,
}

/// A lazily evaluated, time-ordered, deduplicated stream of query results.
///
/// Produced by [`Chronix::execute_iter`]. Each `next()` yields at most
/// `CHUNK_ROWS` rows. Segment I/O for a bucket happens on the `next()` call
/// that first needs it, so a consumer that stops early — a `LIMIT`, a size-
/// bounded export — never pays for the buckets it did not reach.
///
/// The iterator borrows the database; it cannot outlive the [`Chronix`]
/// handle it was created from.
pub struct BatchStream<'a> {
    db: &'a Chronix,
    measurement: String,
    tag_filters: Vec<TagFilter>,
    time_range: TimeRange,
    field_predicates: Vec<FieldPredicate>,
    /// See [`chronix_query::QueryBuilder::present`].
    presence: Vec<String>,
    schema: ScanSchema,
    /// The deletes in force when the segment list was taken.
    tombstones: std::sync::Arc<TombstoneSet>,
    buckets: VecDeque<Bucket>,
    pending: VecDeque<RecordBatch>,
    /// Cumulative byte budget across everything yielded, or 0 for unlimited.
    ///
    /// A consumer that *collects* needs the guard; one that processes and
    /// drops each batch does not, which is the whole point of streaming.
    max_total_bytes: usize,
    emitted_bytes: usize,
    /// `LIMIT` rows still to emit, when the plan carried one.
    ///
    /// A limit is the one plan node above a scan that does *not* need to see
    /// its whole input — it needs to see less of it — so it belongs here
    /// rather than in the collecting path. Applying it inside the stream is
    /// also what makes it terminate early: the remaining buckets are never
    /// materialised.
    remaining: Option<usize>,
    /// `OFFSET` rows still to skip.
    to_skip: usize,
    /// Set after an error so the iterator stops rather than retrying.
    done: bool,
    /// Emit newest first: buckets from the back, each one reversed.
    ///
    /// Deduplication still runs on the ascending merge of a bucket, so
    /// last-write-wins is the same either way; only the order the merged rows
    /// leave in changes. Memory stays bounded by one bucket.
    descending: bool,
    /// When this scan must stop, and the budget it was given.
    ///
    /// The deadline belongs to the iterator, not to the fold above it: it is
    /// checked before each bucket's segment I/O, so it stops the reading
    /// rather than reporting afterwards that the reading took too long.
    deadline: Option<(std::time::Instant, std::time::Duration)>,
    /// What segment pruning did for this scan.
    pruning_stats: chronix_query::pruning::PruningStats,
    /// Keeps the snapshot's segment files on disk until the stream is done
    /// with them — see `db::leases`. Never read; released on drop,
    /// including when a `LIMIT` abandons the remaining buckets.
    _segment_lease: super::leases::SegmentLease<'a>,
}

impl BatchStream<'_> {
    /// Apply a cumulative byte budget across all yielded batches.
    ///
    /// Once the total exceeds `max_bytes` the stream yields an error and
    /// stops. `0` disables the check. Used by
    /// [`Chronix::execute_stream`](super::Chronix::execute_stream), which
    /// collects everything and so must honour
    /// [`ChronixConfig::max_query_result_bytes`](chronix_core::ChronixConfig::max_query_result_bytes).
    #[must_use]
    pub fn with_max_total_bytes(mut self, max_bytes: usize) -> Self {
        self.max_total_bytes = max_bytes;
        self
    }

    /// Drop the deadline `config.query_timeout` gave this scan.
    ///
    /// **For work nobody is waiting on.** A query deadline exists so that a
    /// caller's request cannot cost the server more than the caller's
    /// patience; a maintenance pass has no caller and no patience. Rollup
    /// materialisation catching a gateway up after a week offline, the cold
    /// tier writing a segment window to object storage, and `export_parquet`
    /// over a window larger than RAM are all *supposed* to take longer than
    /// a request would — and a `QueryTimeout` in a maintenance pass is worse
    /// than slow, because the pass retries on the next interval and fails
    /// again for ever.
    ///
    /// Naming the exception here keeps the default the safe way round: a scan
    /// is bounded unless somebody said why it should not be.
    #[must_use]
    pub fn without_deadline(mut self) -> Self {
        self.deadline = None;
        self
    }

    /// Emit rows in descending `_time` order.
    ///
    /// Buckets are time-disjoint, so taking them newest-first and reversing
    /// each merged bucket yields a globally non-increasing sequence — which
    /// is what lets `ORDER BY _time DESC LIMIT n` stop after the newest
    /// bucket instead of reading every one.
    #[must_use]
    pub fn descending(mut self) -> Self {
        self.descending = true;
        self
    }

    /// Restrict the stream to `limit` rows after skipping `offset`.
    #[must_use]
    fn with_limit(mut self, limit: usize, offset: usize) -> Self {
        self.remaining = Some(limit);
        self.to_skip = offset;
        self
    }

    /// Apply the pending offset and limit to one batch.
    ///
    /// Returns `None` when the batch is entirely skipped or the limit is
    /// already spent, in which case the caller moves on to the next batch.
    fn clip(&mut self, batch: RecordBatch) -> Option<RecordBatch> {
        let Some(remaining) = self.remaining.as_mut() else {
            return Some(batch);
        };
        let rows = batch.num_rows();
        if self.to_skip >= rows {
            self.to_skip -= rows;
            return None;
        }
        let start = self.to_skip;
        self.to_skip = 0;
        let take = (rows - start).min(*remaining);
        *remaining -= take;
        if take == 0 {
            self.done = true;
            return None;
        }
        Some(batch.slice(start, take))
    }

    /// How many segments the pruning pipeline considered and eliminated
    /// before the first bucket was read.
    #[must_use]
    pub fn pruning_stats(&self) -> chronix_query::pruning::PruningStats {
        self.pruning_stats.clone()
    }

    /// Number of time buckets not yet read.
    ///
    /// Each bucket is one merge unit, so this is how much segment I/O the
    /// stream still has ahead of it. Useful for asserting that a consumer
    /// which stopped early really did avoid the rest of the scan.
    #[must_use]
    pub fn buckets_remaining(&self) -> usize {
        self.buckets.len()
    }

    /// The schema of every batch this stream yields.
    pub(super) fn schema(&self) -> &SchemaRef {
        &self.schema.output
    }

    /// Read and merge one bucket into `CHUNK_ROWS`-sized output batches.
    ///
    /// Each source is filtered by time, tag and tombstone and laid out in one
    /// schema that includes every tag, because a row's identity is all of its
    /// tags. The merge copies only the columns that are returned.
    fn materialise(&self, bucket: &Bucket) -> Result<Vec<RecordBatch>> {
        let tag_filters: Vec<(&str, &str)> = self
            .tag_filters
            .iter()
            .map(|f| (f.key.as_str(), f.value.as_str()))
            .collect();
        let sources = bucket.segments.len() + bucket.memtables.len();
        let segments_dir = self.db.segments_dir();
        let ctx = SegmentScan {
            measurement: &self.measurement,
            schema: &self.schema,
            time_range: &self.time_range,
            tag_filters: &tag_filters,
            field_predicates: &self.field_predicates,
            presence: &self.presence,
            sole_source: sources == 1,
            tombstones: &self.tombstones,
            segments_dir: &segments_dir,
        };

        // Segments first (oldest → newest), so the memtable can overwrite them.
        let mut merged: Vec<RecordBatch> = Vec::with_capacity(sources);
        let executor = &self.db.executor;
        if executor.budget() > 1 && bucket.segments.len() >= PARALLEL_THRESHOLD {
            use rayon::prelude::*;
            let read: Vec<Result<Option<RecordBatch>>> = executor.run(|| {
                bucket
                    .segments
                    .par_iter()
                    .map(|entry| {
                        super::exec::probe();
                        self.db.scan_segment(entry, &ctx)
                    })
                    .collect()
            });
            for r in read {
                merged.extend(r?);
            }
        } else {
            for entry in &bucket.segments {
                super::exec::probe();
                merged.extend(self.db.scan_segment(entry, &ctx)?);
            }
        }

        // The memtables last: their rows are newer than any segment's, and
        // postdate every tombstone, because a delete flushes before it
        // records one.
        for batch in &bucket.memtables {
            merged.push(chronix_query::dedup::align_batch(batch, &self.schema.read)?);
        }

        chronix_query::dedup::merge_newest_wins(&merged, &self.schema.merged, CHUNK_ROWS)?
            .into_iter()
            .map(|chunk| {
                // After the merge, not before it: a newer version of a row that
                // lacks the field must hide the older one that had it.
                let present = keep_present_rows(chunk, &self.presence)?;
                self.schema.project(&present)
            })
            .collect()
    }
}

impl Iterator for BatchStream<'_> {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let _active = self.db.close_gate.read_recursive();
        if !self.done
            && let Err(e) = self.db.check_open()
        {
            self.done = true;
            return Some(Err(e));
        }
        loop {
            if self.done {
                return None;
            }
            if let Some(batch) = self.pending.pop_front() {
                let batch = match self.clip(batch) {
                    Some(b) => b,
                    // Wholly consumed by the offset, or the limit is spent.
                    None => continue,
                };
                if self.max_total_bytes > 0 {
                    self.emitted_bytes += batch_bytes(&batch);
                    if self.emitted_bytes > self.max_total_bytes {
                        self.done = true;
                        let max = self.max_total_bytes;
                        let total = self.emitted_bytes;
                        return Some(Err(DbError::Internal(format!(
                            "streaming query result too large: {total} bytes exceeds limit of \
                             {max} bytes (config max_query_result_bytes). Narrow the time range \
                             or add filters."
                        ))));
                    }
                }
                return Some(Ok(batch));
            }
            if self.remaining == Some(0) {
                self.done = true;
                return None;
            }
            let bucket = if self.descending {
                self.buckets.pop_back()?
            } else {
                self.buckets.pop_front()?
            };
            // Before the I/O, not after it: a bucket read is the unit of work
            // this deadline exists to stop.
            if let Some((expiry, budget)) = self.deadline
                && std::time::Instant::now() >= expiry
            {
                self.done = true;
                return Some(Err(DbError::QueryTimeout(budget)));
            }
            match self.materialise(&bucket) {
                Ok(chunks) if self.descending => {
                    for chunk in chunks.into_iter().rev() {
                        match reverse_rows(&chunk) {
                            Ok(r) => self.pending.push_back(r),
                            Err(e) => {
                                self.done = true;
                                return Some(Err(e));
                            }
                        }
                    }
                }
                Ok(chunks) => self.pending.extend(chunks),
                Err(e) => {
                    self.done = true;
                    return Some(Err(e));
                }
            }
        }
    }
}

impl Chronix {
    /// Execute a `Scan` plan as a lazily evaluated, bounded-memory iterator of
    /// `RecordBatch`es.
    ///
    /// Results are globally sorted by timestamp and deduplicated
    /// (last-write-wins), exactly as
    /// [`execute_stream`](Self::execute_stream) returns them — but segments
    /// are read one time-disjoint bucket at a time, so peak memory is
    /// proportional to the busiest time bucket rather than to the whole
    /// result set. This is what makes `export_parquet` viable on a device
    /// whose RAM is smaller than its query window.
    ///
    /// `Scan` and `Limit(Scan)` plans stream; a limit also terminates the
    /// scan early, so the buckets past it are never read. Aggregations,
    /// downsampling and window functions have to see their whole input, so
    /// pass those to [`execute`](Self::execute) or
    /// [`execute_stream`](Self::execute_stream).
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed or the plan is neither a
    /// `Scan` nor a `Limit` over one. I/O errors surface from the iterator,
    /// not from this call.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use chronix::Chronix;
    /// # use chronix_core::ChronixConfig;
    /// # let config = ChronixConfig::builder().data_dir("/tmp/q").build().unwrap();
    /// # let db = Chronix::open(config).unwrap();
    /// let plan = db.query().measurement("cpu").range(0, i64::MAX).build().unwrap();
    /// let mut rows = 0;
    /// for batch in db.execute_iter(&plan)? {
    ///     rows += batch?.num_rows(); // each batch is dropped before the next is read
    /// }
    /// # Ok::<(), chronix::DbError>(())
    /// ```
    pub fn execute_iter(&self, plan: &QueryPlan) -> Result<BatchStream<'_>> {
        // `LIMIT` over a scan is the one wrapper that streams: it needs *less*
        // of its input, not all of it, and applying it inside the stream is
        // what makes the scan terminate early instead of reading every bucket.
        if let QueryPlan::Limit {
            source,
            limit,
            offset,
        } = plan
            && matches!(source.as_ref(), QueryPlan::Scan { .. })
        {
            return Ok(self.scan(source, None)?.with_limit(*limit, *offset));
        }
        self.scan(plan, None)
    }

    /// Open the scan a `Scan` plan describes.
    ///
    /// `exact` names the one series the caller wants, when it knows the
    /// complete key. The rows are then read through the per-series paths of
    /// the memtable and the series blooms. The tag filters still select, so
    /// rows of a series with *more* tags can come back; the caller skips them.
    pub(super) fn scan(
        &self,
        plan: &QueryPlan,
        exact: Option<&chronix_core::SeriesKey>,
    ) -> Result<BatchStream<'_>> {
        self.check_open()?;

        let QueryPlan::Scan {
            measurement,
            tag_filters,
            projection,
            time_range,
            field_predicates,
            presence,
            ..
        } = plan
        else {
            return Err(DbError::Internal(
                "execute_iter requires a Scan or Limit(Scan) plan; aggregate, downsample and \
                 window plans must see their whole input — use execute() or execute_stream()"
                    .into(),
            ));
        };

        let complete = match exact {
            Some(key) => Some(key.clone()),
            None => self.complete_series_key(measurement, tag_filters),
        };

        // The memtable is bounded by its flush budget, so materialising it is
        // safe; it is the *segment* side that is unbounded. It is read before
        // the segment list: a flush in between shows a row in both, which the
        // merge resolves, and never in neither.
        let wanted = |key: &chronix_core::SeriesKey| match &complete {
            Some(complete) => key == complete,
            None => tag_filters
                .iter()
                .all(|f| key.tag(&f.key) == Some(f.value.as_str())),
        };
        let memtables =
            self.shards
                .scan_measurement(measurement, &wanted, time_range.start, time_range.end)?;

        let snapshot =
            self.snapshot_segments(measurement, tag_filters, complete.as_ref(), time_range);

        tracing::debug!(
            measurement,
            total = snapshot.stats.segments_total,
            pruned_time = snapshot.stats.pruned_by_time,
            surviving = snapshot.entries.len(),
            "scan segment pruning"
        );

        // Read last, so it knows every column the rows above can carry.
        let schema = match self.schema(measurement) {
            Some(ms) => ScanSchema::new(&ms, projection, presence),
            None if snapshot.entries.is_empty() && memtables.is_empty() => ScanSchema::empty(),
            None => {
                return Err(DbError::Internal(format!(
                    "measurement {measurement:?} has rows and no schema"
                )));
            }
        };

        Ok(BatchStream {
            db: self,
            measurement: measurement.clone(),
            tag_filters: tag_filters.clone(),
            time_range: *time_range,
            field_predicates: field_predicates.clone(),
            presence: presence.clone(),
            schema,
            tombstones: snapshot.tombstones,
            buckets: build_buckets(snapshot.entries, memtables)?.into(),
            pending: VecDeque::new(),
            max_total_bytes: 0,
            emitted_bytes: 0,
            remaining: None,
            to_skip: 0,
            done: false,
            descending: false,
            deadline: {
                let budget = self.config.query_timeout;
                (!budget.is_zero()).then(|| (std::time::Instant::now() + budget, budget))
            },
            pruning_stats: snapshot.stats,
            _segment_lease: snapshot.lease,
        })
    }
}

/// The two layouts of one scan, both taken from the measurement's schema.
///
/// The registry is the authority rather than whichever source is read first:
/// a segment written before a column existed has no such column, and a batch
/// laid out by position after it would put values under another column's name.
pub(super) struct ScanSchema {
    /// What every source is laid out as: the timestamp, all tags, and the
    /// fields the query needs.
    pub(super) read: SchemaRef,
    /// What the merge copies: `output`, and the fields a row must have.
    merged: SchemaRef,
    /// What the query returns.
    pub(super) output: SchemaRef,
}

impl ScanSchema {
    pub(super) fn new(
        ms: &chronix_core::MeasurementSchema,
        projection: &[String],
        presence: &[String],
    ) -> Self {
        use chronix_core::ColumnRole;
        let field = |col: &chronix_core::schema::ColumnDef| {
            Field::new(
                col.name.clone(),
                chronix_query::column_type_to_arrow(col.column_type),
                true,
            )
            .with_metadata(super::role_metadata(col.role))
        };
        let read: Vec<Field> = ms
            .columns()
            .iter()
            .filter(|c| {
                projection.is_empty()
                    || c.role != ColumnRole::Field
                    || projection.contains(&c.name)
                    || presence.contains(&c.name)
            })
            .map(field)
            .collect();
        let output = if projection.is_empty() {
            read.clone()
        } else {
            let mut names = vec![chronix_core::TIME_COLUMN];
            for name in projection {
                if !names.contains(&name.as_str()) {
                    names.push(name);
                }
            }
            names
                .into_iter()
                .filter_map(|n| read.iter().find(|f| f.name() == n).cloned())
                .collect()
        };
        let mut merged = output.clone();
        merged.extend(
            read.iter()
                .filter(|f| presence.contains(f.name()) && !output.contains(f))
                .cloned(),
        );
        Self {
            read: SchemaRef::new(Schema::new(read)),
            merged: SchemaRef::new(Schema::new(merged)),
            output: SchemaRef::new(Schema::new(output)),
        }
    }

    fn empty() -> Self {
        Self {
            read: SchemaRef::new(Schema::empty()),
            merged: SchemaRef::new(Schema::empty()),
            output: SchemaRef::new(Schema::empty()),
        }
    }

    fn project(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        Ok(chronix_query::dedup::align_batch(batch, &self.output)?)
    }
}

/// The bytes of a batch's own rows. A slice shares its buffers with the batch
/// it was cut from, and counting those would count them once per slice.
fn batch_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| {
            let whole = column.get_array_memory_size();
            column.to_data().get_slice_memory_size().unwrap_or(whole)
        })
        .sum()
}

/// The same rows, last first.
fn reverse_rows(batch: &RecordBatch) -> Result<RecordBatch> {
    // A chunk holds at most `CHUNK_ROWS` rows, so the count fits a `u32`.
    let n = u32::try_from(batch.num_rows())
        .map_err(|_| DbError::Internal("a bucket chunk exceeds u32 rows".into()))?;
    let indices = arrow::array::UInt32Array::from_iter_values((0..n).rev());
    let columns = batch
        .columns()
        .iter()
        .map(|c| compute::take(c.as_ref(), &indices, None))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| DbError::Internal(format!("reversing a bucket: {e}")))?;
    RecordBatch::try_new(batch.schema(), columns)
        .map_err(|e| DbError::Internal(format!("reversing a bucket: {e}")))
}

/// Sweep the sources into time-disjoint buckets, oldest first.
///
/// A source starts a new bucket when it begins after everything before it has
/// ended. Within a bucket each kind keeps the order it came in, which is write
/// order: the merge resolves a tie in favour of the later source.
fn build_buckets(
    entries: Vec<SegmentCatalogEntry>,
    memtables: Vec<RecordBatch>,
) -> Result<Vec<Bucket>> {
    enum Source {
        Segment(SegmentCatalogEntry),
        Memtable(RecordBatch),
    }

    let mut sources: Vec<(i64, i64, Source)> = entries
        .into_iter()
        .map(|e| (e.min_timestamp, e.max_timestamp, Source::Segment(e)))
        .collect();
    for batch in memtables {
        let times = batch
            .column_by_name(chronix_core::TIME_COLUMN)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| DbError::Internal("a memtable batch has no time column".into()))?;
        if let (Some(lo), Some(hi)) = (compute::min(times), compute::max(times)) {
            sources.push((lo, hi, Source::Memtable(batch)));
        }
    }
    let mut order: Vec<usize> = (0..sources.len()).collect();
    order.sort_by_key(|&i| sources[i].0);

    // Which bucket each source is in.
    let mut bucket_of = vec![0; sources.len()];
    let mut count = 0;
    let mut end = i64::MIN;
    for i in order {
        let (lo, hi, _) = sources[i];
        if count == 0 || lo > end {
            count += 1;
            end = hi;
        }
        end = end.max(hi);
        bucket_of[i] = count - 1;
    }

    let mut buckets: Vec<Bucket> = (0..count).map(|_| Bucket::default()).collect();
    for ((_, _, source), bucket) in sources.into_iter().zip(bucket_of) {
        match source {
            Source::Segment(entry) => buckets[bucket].segments.push(entry),
            Source::Memtable(batch) => buckets[bucket].memtables.push(batch),
        }
    }
    Ok(buckets)
}

/// Drop the rows where any `presence` column is null (or absent).
fn keep_present_rows(batch: RecordBatch, presence: &[String]) -> Result<RecordBatch> {
    if presence.is_empty() || batch.num_rows() == 0 {
        return Ok(batch);
    }
    let mut mask: Option<arrow::array::BooleanArray> = None;
    for name in presence {
        let Some(col) = batch.column_by_name(name) else {
            // No column, no value of it on any row.
            return Ok(batch.slice(0, 0));
        };
        if col.null_count() == 0 {
            continue;
        }
        let present = compute::is_not_null(col.as_ref())
            .map_err(|e| DbError::Internal(format!("presence of '{name}': {e}")))?;
        mask = Some(match mask {
            None => present,
            Some(m) => compute::and(&m, &present)
                .map_err(|e| DbError::Internal(format!("presence of '{name}': {e}")))?,
        });
    }
    match mask {
        None => Ok(batch),
        Some(m) => compute::filter_record_batch(&batch, &m)
            .map_err(|e| DbError::Internal(format!("filtering by presence: {e}"))),
    }
}
