//! Query-path methods for [`Chronix`] — plan execution, segment reading, projection.

use std::collections::BTreeMap;
use std::sync::Arc;

use metrics::histogram;
use tracing::warn;

use arrow::array::Array;
use arrow::record_batch::RecordBatch;
use chronix_core::{MeasurementSchema, Point, SegmentState, SeriesKey, TombstoneSet};
use chronix_engine::index::{
    SegmentCatalog, SegmentCatalogEntry, SeriesBloomFilter, TagInvertedIndex,
};
use chronix_engine::segment::{SegmentRead, SegmentReader};
use chronix_query::plan::{QueryPlan, TimeRange, extract_scan};
use chronix_query::pruning::PruningStats;
use chronix_query::{MemoryTracker, QueryBuilder};

use crate::error::{DbError, Result};

/// What a scan asks of each segment it reads.
pub(super) struct SegmentScan<'a> {
    pub(super) measurement: &'a str,
    pub(super) schema: &'a super::stream::ScanSchema,
    pub(super) time_range: &'a TimeRange,
    pub(super) tag_filters: &'a [(&'a str, &'a str)],
    pub(super) field_predicates: &'a [chronix_engine::segment::FieldPredicate],
    /// Fields read as presence only; see `QueryBuilder::present`.
    pub(super) presence: &'a [String],
    /// No other source overlaps the segment; see [`SegmentRead::sole_source`].
    pub(super) sole_source: bool,
    pub(super) tombstones: &'a TombstoneSet,
    pub(super) segments_dir: &'a std::path::Path,
}

/// The segments of one scan and the deletes that apply to them, taken under
/// one catalog lock so that no delete or compaction falls in between.
pub(super) struct SegmentSnapshot<'a> {
    pub(super) entries: Vec<SegmentCatalogEntry>,
    pub(super) tombstones: Arc<TombstoneSet>,
    pub(super) stats: PruningStats,
    /// Stops a retirement pass unlinking a file the scan opens later, one
    /// bucket at a time; see `db::leases`.
    pub(super) lease: super::leases::SegmentLease<'a>,
}

/// The Arrow field-metadata key that carries a column's role.
///
/// Read by `chronixd`'s HTTP, gRPC and Flight SQL encoders and by the
/// series-key extractor. Public so an embedded caller reading batches from
/// `execute_iter` can tell a tag from a string field. Re-exported from
/// `chronix-engine`, which writes it, so there is one spelling.
pub use chronix_engine::segment::metadata::roles::ARROW_ROLE_KEY as ROLE_KEY;

/// Whether a scan batch's column is a tag.
fn is_tag(field: &arrow::datatypes::Field) -> bool {
    field.metadata().get(ROLE_KEY).map(String::as_str) == Some("tag")
}

/// One row of a scan batch as the [`Point`] that was written.
fn row_to_point(batch: &RecordBatch, row: usize, key: SeriesKey) -> Result<Point> {
    let mut timestamp = None;
    let mut fields = BTreeMap::new();
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        if is_tag(field) {
            continue;
        }
        let Some(value) = chronix_query::arrow_cell_to_field_value(column.as_ref(), row)? else {
            continue;
        };
        if field.name() == chronix_core::TIME_COLUMN {
            timestamp = match value {
                chronix_core::FieldValue::I64(ts) => Some(ts),
                _ => None,
            };
        } else {
            fields.insert(field.name().clone(), value);
        }
    }
    let timestamp =
        timestamp.ok_or_else(|| DbError::Internal("a scanned row has no timestamp".into()))?;
    Point::new(key, fields, timestamp)
        .map_err(|e| DbError::Internal(format!("stored row is not a valid point: {e}")))
}

fn concat(batches: &[RecordBatch]) -> Result<RecordBatch> {
    let Some(first) = batches.first() else {
        return Ok(RecordBatch::new_empty(Arc::new(
            arrow::datatypes::Schema::empty(),
        )));
    };
    arrow::compute::concat_batches(&first.schema(), batches)
        .map_err(|e| DbError::Internal(e.to_string()))
}

#[derive(Clone, Copy)]
struct Deadline {
    start: std::time::Instant,
    /// Zero means none.
    budget: std::time::Duration,
}

impl Deadline {
    fn check(self) -> Result<()> {
        if !self.budget.is_zero() && self.start.elapsed() > self.budget {
            return Err(DbError::QueryTimeout(self.budget));
        }
        Ok(())
    }
}

/// One run of a plan: every node folds over the batches of the one below.
struct Execution<'a> {
    db: &'a super::Chronix,
    deadline: Deadline,
    tracker: Option<MemoryTracker>,
}

/// The input of a node, with the schema all its batches share.
struct Input<'a> {
    schema: arrow::datatypes::SchemaRef,
    batches: Box<dyn Iterator<Item = Result<RecordBatch>> + 'a>,
    stats: PruningStats,
}

impl<'a> Execution<'a> {
    /// Open `source`: a scan is streamed, anything else is run first.
    fn input(&self, source: &QueryPlan) -> Result<Input<'a>> {
        if matches!(source, QueryPlan::Scan { .. }) {
            let stream = self.db.execute_iter(source)?;
            return Ok(Input {
                schema: Arc::clone(stream.schema()),
                stats: stream.pruning_stats(),
                batches: Box::new(stream),
            });
        }
        let (batches, stats) = self.run(source)?;
        Ok(Input {
            schema: batches.first().map_or_else(
                || Arc::new(arrow::datatypes::Schema::empty()),
                RecordBatch::schema,
            ),
            batches: Box::new(batches.into_iter().map(Ok)),
            stats,
        })
    }

    fn run(&self, plan: &QueryPlan) -> Result<(Vec<RecordBatch>, PruningStats)> {
        let tracker = self.tracker.as_ref();
        match plan {
            // Folded batch by batch: memory is O(groups × fields).
            QueryPlan::Aggregate {
                source,
                functions,
                group_by,
            } => {
                let input = self.input(source)?;
                let values = value_columns(source, &input.schema, group_by);
                let group_by: Vec<&str> = group_by.iter().map(String::as_str).collect();
                let mut agg = chronix_query::aggregate::StreamingAggregator::new(
                    functions, &values, &group_by,
                );
                let mut rows = 0;
                for batch in input.batches {
                    let batch = batch?;
                    rows += batch.num_rows();
                    agg.push(&batch, tracker)?;
                    self.deadline.check()?;
                }
                let batches = if rows == 0 {
                    Vec::new()
                } else {
                    vec![agg.finish(tracker)?]
                };
                Ok((batches, input.stats))
            }

            // One open bucket is carried from batch to batch.
            QueryPlan::Downsample {
                source,
                bucket,
                function,
            } => {
                let input = self.input(source)?;
                let value = input
                    .schema
                    .fields()
                    .iter()
                    .find(|f| {
                        f.name() != chronix_core::TIME_COLUMN
                            && matches!(
                                f.data_type(),
                                arrow::datatypes::DataType::Float64
                                    | arrow::datatypes::DataType::Int64
                                    | arrow::datatypes::DataType::UInt64
                            )
                    })
                    .map_or("value", |f| f.name().as_str());
                let mut ds = chronix_query::downsample::StreamingDownsampler::new(
                    value,
                    bucket.clone(),
                    *function,
                )?;
                let mut results = Vec::new();
                for batch in input.batches {
                    results.extend(ds.push(&batch?)?);
                    self.deadline.check()?;
                }
                results.extend(ds.finish()?);
                Ok((results, input.stats))
            }

            QueryPlan::Scan { .. } => self.collect(plan),
            QueryPlan::Limit { source, .. }
                if matches!(source.as_ref(), QueryPlan::Scan { .. }) =>
            {
                self.collect(plan)
            }

            QueryPlan::Limit {
                source,
                limit,
                offset,
            } => {
                let (batches, stats) = self.run(source)?;
                let (mut skip, mut left) = (*offset, *limit);
                let mut kept = Vec::new();
                for batch in batches {
                    let from = skip.min(batch.num_rows());
                    skip -= from;
                    let take = left.min(batch.num_rows() - from);
                    left -= take;
                    if take > 0 {
                        kept.push(batch.slice(from, take));
                    }
                }
                Ok((kept, stats))
            }

            // A window function sees its whole input.
            QueryPlan::Window {
                source,
                functions,
                partition_by,
                value_column,
            } => {
                let (batches, stats) = self.run(source)?;
                if batches.iter().all(|b| b.num_rows() == 0) {
                    return Ok((Vec::new(), stats));
                }
                let input = concat(&batches)?;
                drop(batches);
                if let Some(t) = tracker {
                    t.try_allocate(input.get_array_memory_size())?;
                }
                let result = chronix_query::window::apply_window(
                    &input,
                    functions,
                    partition_by,
                    value_column,
                    tracker,
                )?;
                Ok((vec![result], stats))
            }
        }
    }

    /// Collect a stream, bounded by `max_query_result_bytes`.
    fn collect(&self, plan: &QueryPlan) -> Result<(Vec<RecordBatch>, PruningStats)> {
        let stream = self
            .db
            .execute_iter(plan)?
            .with_max_total_bytes(self.db.config.max_query_result_bytes);
        let stats = stream.pruning_stats();
        Ok((stream.collect::<Result<Vec<_>>>()?, stats))
    }
}

/// The columns an aggregate folds: the ones the query projected, or every
/// field when it projected none.
fn value_columns<'s>(
    source: &QueryPlan,
    schema: &'s arrow::datatypes::Schema,
    group_by: &[String],
) -> Vec<&'s str> {
    let (filters, projected) = extract_scan(source)
        .map_or((&[][..], false), |(_, filters, projection, _)| {
            (filters, !projection.is_empty())
        });
    schema
        .fields()
        .iter()
        .filter(|f| {
            f.name() != chronix_core::TIME_COLUMN
                && !group_by.contains(f.name())
                && !filters.iter().any(|t| t.key == *f.name())
                && (projected || !is_tag(f))
        })
        .map(|f| f.name().as_str())
        .collect()
}

/// `role` metadata for one column.
#[must_use]
pub fn role_metadata(role: chronix_core::ColumnRole) -> std::collections::HashMap<String, String> {
    [(ROLE_KEY.to_string(), role.to_string())].into()
}

impl super::Chronix {
    /// Start building a query using the fluent builder API.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use chronix::Chronix;
    /// # use chronix_core::ChronixConfig;
    /// # let config = ChronixConfig::builder().data_dir("/tmp/q").build().unwrap();
    /// # let db = Chronix::open(config).unwrap();
    /// let plan = db.query()
    ///     .measurement("cpu")
    ///     .tag("host", "server-01")
    ///     .field("usage_idle")
    ///     .range(0, i64::MAX)
    ///     .build()
    ///     .unwrap();
    /// let batch = db.execute(&plan).unwrap();
    /// ```
    #[must_use]
    pub fn query(&self) -> QueryBuilder {
        QueryBuilder::new()
    }

    /// Execute a query plan and return the result as one Arrow
    /// [`RecordBatch`].
    ///
    /// Every plan runs on the same engine: the scan at its root is read by
    /// [`execute_iter`](Self::execute_iter) — one time-disjoint bucket of
    /// segments at a time, tombstones applied, deduplicated last-write-wins,
    /// then projected — and the nodes above it fold over
    /// that stream. Aggregates and downsamples fold incrementally; a limit
    /// stops the scan; a window function sees its whole input, so it is the
    /// one shape that materialises the scan first.
    ///
    /// One read path, so nothing can disagree about last-write-wins, the
    /// time range or tombstones; `execute` is a convenience over it.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed, the plan is invalid, a
    /// segment cannot be read, the query exceeds its timeout or memory
    /// budget, or the collected result exceeds `max_query_result_bytes`.
    #[must_use = "query errors must not be silently ignored"]
    pub fn execute(&self, plan: &QueryPlan) -> Result<RecordBatch> {
        Ok(self.execute_inner(plan)?.0)
    }

    /// [`execute`](Self::execute), returning the
    /// [`PruningStats`] that describe
    /// how many segments the pruning pipeline eliminated.
    pub fn execute_with_stats(
        &self,
        plan: &QueryPlan,
    ) -> Result<(RecordBatch, chronix_query::pruning::PruningStats)> {
        self.execute_inner(plan)
    }

    /// Execute a query plan as a sequence of [`RecordBatch`]es.
    ///
    /// `Scan`, `Limit(Scan)`, `Aggregate(Scan)` and `Downsample(Scan)` are
    /// streamed off [`execute_iter`](Self::execute_iter) and collected here;
    /// the collection is bounded by `max_query_result_bytes`. Other plan
    /// shapes return a single batch, as [`execute`](Self::execute) would.
    /// Prefer [`execute_iter`](Self::execute_iter) when the consumer can
    /// process batches as they arrive — it never accumulates.
    ///
    /// # Errors
    ///
    /// As [`execute`](Self::execute).
    #[must_use = "query errors must not be silently ignored"]
    pub fn execute_stream(&self, plan: &QueryPlan) -> Result<Vec<RecordBatch>> {
        Ok(self.execute_stream_inner(plan)?.0)
    }

    fn execute_inner(&self, plan: &QueryPlan) -> Result<(RecordBatch, PruningStats)> {
        let (mut batches, stats) = self.execute_stream_inner(plan)?;
        let batch = match batches.len() {
            0 => RecordBatch::new_empty(self.scan_schema(plan)),
            1 => batches.swap_remove(0),
            _ => concat(&batches)?,
        };
        Ok((batch, stats))
    }

    /// The columns the scan under `plan` returns, for a result with no rows.
    fn scan_schema(&self, plan: &QueryPlan) -> arrow::datatypes::SchemaRef {
        extract_scan(plan)
            .and_then(|(m, _, projection, _)| Some((self.schema(m)?, projection)))
            .map_or_else(
                || Arc::new(arrow::datatypes::Schema::empty()),
                |(ms, projection)| super::stream::ScanSchema::new(&ms, projection, &[]).output,
            )
    }

    fn execute_stream_inner(&self, plan: &QueryPlan) -> Result<(Vec<RecordBatch>, PruningStats)> {
        let start = std::time::Instant::now();
        let mem_limit = self.config.per_query_memory_limit;
        let query = Execution {
            db: self,
            deadline: Deadline {
                start,
                budget: self.config.query_timeout,
            },
            tracker: (mem_limit > 0).then(|| MemoryTracker::new(mem_limit)),
        };
        let (batches, stats) = query.run(&Self::widen_projection(plan))?;
        query.deadline.check()?;
        histogram!("chronix_query_duration_seconds").record(start.elapsed().as_secs_f64());
        Ok((
            batches.into_iter().filter(|b| b.num_rows() > 0).collect(),
            stats,
        ))
    }

    /// `plan` with its scan's projection widened to the columns the nodes
    /// above need — group-by keys, window partition keys and value columns —
    /// so a projected scan can still be folded.
    fn widen_projection(plan: &QueryPlan) -> QueryPlan {
        let mut plan = plan.clone();
        let mut needed: Vec<String> = Vec::new();
        let mut node = &mut plan;
        loop {
            match node {
                QueryPlan::Scan { projection, .. } => {
                    if !projection.is_empty() {
                        for col in needed {
                            if !projection.contains(&col) {
                                projection.push(col);
                            }
                        }
                    }
                    return plan;
                }
                QueryPlan::Aggregate {
                    source, group_by, ..
                } => {
                    needed.extend(group_by.iter().cloned());
                    node = source;
                }
                QueryPlan::Window {
                    source,
                    partition_by,
                    value_column,
                    ..
                } => {
                    needed.extend(partition_by.iter().cloned());
                    needed.push(value_column.clone());
                    node = source;
                }
                QueryPlan::Downsample { source, .. } | QueryPlan::Limit { source, .. } => {
                    node = source;
                }
            }
        }
    }

    /// Read one segment for a scan: its live rows in the scan's read schema,
    /// or `None` if it has none.
    pub(super) fn scan_segment(
        &self,
        entry: &SegmentCatalogEntry,
        scan: &SegmentScan<'_>,
    ) -> Result<Option<RecordBatch>> {
        // A segment that cannot be opened fails the query. Skipping it with
        // a warning returned a confidently incomplete answer — and let
        // retention roll up a shard from whatever fraction of it was
        // readable and then drop the rest.
        let reader = self.open_segment(entry.file.resolve(scan.segments_dir))?;
        let has = |name: &str| reader.column_metadata().iter().any(|m| m.name == name);

        let presence: Vec<&str> = scan
            .presence
            .iter()
            .map(String::as_str)
            .filter(|p| has(p))
            .collect();
        // A segment that predates a presence field holds no value of it.
        if scan.sole_source && presence.len() < scan.presence.len() {
            return Ok(None);
        }
        let columns: Vec<&str> = scan
            .schema
            .read
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .filter(|c| has(c))
            // Read for its values only if the query returns it.
            .filter(|c| !presence.contains(c) || scan.schema.output.index_of(c).is_ok())
            .collect();

        let batch = reader.read(&SegmentRead {
            columns: &columns,
            time_range: Some((scan.time_range.start, scan.time_range.end)),
            tags: scan.tag_filters,
            field_predicates: scan.field_predicates,
            presence: &presence,
            sole_source: scan.sole_source,
        })?;
        let batch = chronix_query::dedup::align_batch(&batch, &scan.schema.read)?;
        let batch = chronix_query::filter::filter_tombstoned(
            &batch,
            scan.measurement,
            scan.tombstones,
            entry.segment_id.0,
        )?;
        Ok((batch.num_rows() > 0).then_some(batch))
    }

    /// Rebuild the in-memory indexes from the catalog and the per-segment
    /// series sidecars: series blooms, the inverted tag index, and the exact
    /// set of series the segments hold.
    ///
    /// No segment is decoded on this path. A segment whose sidecar is
    /// missing or corrupt has its series list rebuilt from its tag columns
    /// once, and the sidecar rewritten.
    pub(super) fn load_catalog_state(
        catalog: &SegmentCatalog,
        segments_dir: &std::path::Path,
        rewrite_sidecars: bool,
    ) -> (
        BTreeMap<u64, SeriesBloomFilter>,
        TagInvertedIndex,
        std::collections::HashSet<String>,
    ) {
        let mut blooms: BTreeMap<u64, SeriesBloomFilter> = BTreeMap::new();
        let tag_index = TagInvertedIndex::new();
        let mut known: std::collections::HashSet<String> = std::collections::HashSet::new();

        for entry in catalog.all_segments() {
            // Only index active segments — soft-deleted ones are awaiting GC
            // and should not appear in query paths or inflate memory.
            if entry.state != SegmentState::Active {
                continue;
            }
            let keys = Self::series_keys_with(
                &entry.file.resolve(segments_dir),
                &entry.measurement,
                rewrite_sidecars,
            );
            Self::index_series_keys(&mut blooms, &tag_index, entry.segment_id, &keys);
            for key in &keys {
                known.insert(key.canonical_form().to_string());
            }
        }

        (blooms, tag_index, known)
    }

    /// One segment's series, read from its sidecar.
    ///
    /// The single place a segment's series list is read, so the set the
    /// cardinality repair compares against and the set `open()` builds the
    /// budget from cannot drift. A sidecar that is missing or corrupt is
    /// rebuilt from the segment's tag columns once and rewritten; a segment
    /// that cannot be opened at all yields nothing.
    pub(super) fn series_keys_of(path: &std::path::Path, measurement: &str) -> Vec<SeriesKey> {
        Self::series_keys_with(path, measurement, true)
    }

    /// [`series_keys_of`](Self::series_keys_of), with the sidecar rewrite
    /// optional: a read-only open recovers the keys and writes nothing.
    pub(super) fn series_keys_with(
        path: &std::path::Path,
        measurement: &str,
        rewrite: bool,
    ) -> Vec<SeriesKey> {
        use chronix_engine::index::series_index;
        match series_index::SegmentStamp::read(path)
            .and_then(|stamp| series_index::read(path, stamp))
        {
            Ok(keys) => keys,
            Err(e) => {
                warn!(
                    segment = %path.display(),
                    error = %e,
                    "series index unreadable — rebuilding it from the segment"
                );
                Self::rebuild_series_index(path, measurement, rewrite).unwrap_or_default()
            }
        }
    }

    /// Register a segment's series in the bloom map and the tag index.
    pub(super) fn index_series_keys(
        blooms: &mut BTreeMap<u64, SeriesBloomFilter>,
        tag_index: &TagInvertedIndex,
        segment_id: chronix_core::SegmentId,
        keys: &[SeriesKey],
    ) {
        use chronix_engine::index::series_index;
        if let Some(bloom) = series_index::bloom(keys) {
            blooms.insert(segment_id.0, bloom);
        }
        let pairs = series_index::tag_pairs(keys);
        if !pairs.is_empty() {
            tag_index.add_segment(segment_id, &pairs);
        }
    }

    /// Recover a segment's series list from its tag columns and rewrite the
    /// sidecar. Returns `None` if the segment itself cannot be read.
    fn rebuild_series_index(
        path: &std::path::Path,
        measurement: &str,
        rewrite: bool,
    ) -> Option<Vec<SeriesKey>> {
        use chronix_engine::index::series_index;

        let reader = match SegmentReader::open(path) {
            Ok(r) => r,
            Err(e) => {
                warn!(segment = %path.display(), error = %e, "Could not open segment to rebuild its series index");
                return None;
            }
        };
        let keys = match reader.series_keys(measurement) {
            Ok(keys) => keys,
            Err(e) => {
                warn!(segment = %path.display(), error = %e, "Could not read the segment's series");
                return None;
            }
        };
        let stamp = series_index::SegmentStamp::of(reader.header());
        if rewrite && let Err(e) = series_index::write(path, &keys, stamp) {
            warn!(segment = %path.display(), error = %e, "Could not rewrite the series index");
        }
        Some(keys)
    }

    /// Return the most recent [`Point`] for a given series.
    ///
    /// `tags` must name **every** tag of the series, not a subset: this
    /// answers "the newest point of *this* series", so a partial tag set
    /// identifies a different series and correctly yields `None`. Use
    /// [`query`](Self::query) with tag filters to ask about a *set* of series.
    ///
    /// Answered from the last-value cache when it holds the series, and
    /// otherwise by a newest-first scan that stops at the first row. Both see
    /// deletes and late writes as every other query does.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed or a segment cannot be read.
    pub fn last_value(
        &self,
        measurement: &str,
        tags: &BTreeMap<String, String>,
    ) -> Result<Option<Point>> {
        let _active = self.close_gate.read_recursive();
        self.check_open()?;

        let key = SeriesKey::new(measurement.to_string(), tags.clone())
            .map_err(|e| DbError::InvalidRequest(format!("invalid series key: {e}")))?;

        if !self.lvc_enabled_for(measurement) {
            return self.scan_last_value(measurement, tags, &key);
        }
        if let Some(cached) = self.lvc.get(&key) {
            // A delete records itself before it evicts, so a hit is checked
            // against the tombstones rather than trusted.
            let deleted = self
                .catalog
                .read()
                .tombstones()
                .covers(key.canonical_form(), cached.timestamp());
            if !deleted {
                return Ok(Some(cached));
            }
            self.lvc.evict(&key);
        }
        self.lvc.begin(&key);
        let found = self.scan_last_value(measurement, tags, &key);
        match &found {
            Ok(point) => self.lvc.finish(&key, point.as_ref()),
            Err(_) => self.lvc.evict(&key),
        }
        found
    }

    fn scan_last_value(
        &self,
        measurement: &str,
        tags: &BTreeMap<String, String>,
        key: &SeriesKey,
    ) -> Result<Option<Point>> {
        let mut query = self.query().measurement(measurement);
        for (k, v) in tags {
            query = query.tag(k, v);
        }
        let plan = query.range(i64::MIN, i64::MAX).build()?;
        for batch in self.scan(&plan, Some(key))?.descending() {
            let batch = batch?;
            let schema = batch.schema();
            // Equality filters matched every tag of the key. A row belongs to
            // exactly this series if it has no other tag.
            let others: Vec<&arrow::array::ArrayRef> = schema
                .fields()
                .iter()
                .zip(batch.columns())
                .filter(|(f, _)| is_tag(f) && !tags.contains_key(f.name()))
                .map(|(_, column)| column)
                .collect();
            let newest =
                (0..batch.num_rows()).find(|&row| others.iter().all(|tag| tag.is_null(row)));
            if let Some(row) = newest {
                return row_to_point(&batch, row, key.clone()).map(Some);
            }
        }
        Ok(None)
    }

    /// Convert a `MeasurementSchema` to an Arrow `Schema`.
    ///
    /// If `projection` is non-empty, only the timestamp and projected fields
    /// (plus tags) are included.
    pub(super) fn measurement_to_arrow_schema(
        ms: &MeasurementSchema,
        projection: &[String],
    ) -> Arc<arrow::datatypes::Schema> {
        use arrow::datatypes::Field;

        let fields: Vec<Field> = ms
            .columns()
            .iter()
            .filter(|col| {
                if projection.is_empty() {
                    return true;
                }
                col.name == chronix_core::TIME_COLUMN
                    || col.role == chronix_core::ColumnRole::Tag
                    || projection.iter().any(|p| p == &col.name)
            })
            .map(|col| {
                let dt = chronix_query::column_type_to_arrow(col.column_type);
                Field::new(col.name.clone(), dt, true).with_metadata(role_metadata(col.role))
            })
            .collect();
        Arc::new(arrow::datatypes::Schema::new(fields))
    }

    /// The one series a set of tag filters can match, if it is only one.
    ///
    /// The memtable's series lookup and the series blooms hold **complete**
    /// keys. Filters that name some of a measurement's tags describe a *set*
    /// of series, and the key built from them matches none of them.
    pub(super) fn complete_series_key(
        &self,
        measurement: &str,
        tag_filters: &[chronix_query::plan::TagFilter],
    ) -> Option<SeriesKey> {
        let schema = self.schema(measurement)?;
        let tags: BTreeMap<String, String> = tag_filters
            .iter()
            .map(|f| (f.key.clone(), f.value.clone()))
            .collect();
        // Two filters on one tag with different values match nothing, and a
        // map keeps only one of them.
        let complete = !tags.is_empty()
            && tags.len() == tag_filters.len()
            && schema.tag_names().iter().all(|t| tags.contains_key(*t));
        complete
            .then(|| SeriesKey::new(measurement.to_string(), tags).ok())
            .flatten()
    }

    /// The segments a scan has to read — by catalog time range, inverted tag
    /// index, then series blooms and column statistics.
    ///
    /// Each level holds its own lock and releases it before the next, so a
    /// concurrent `flush()` is blocked for one map read rather than for the
    /// whole pipeline.
    pub(super) fn snapshot_segments(
        &self,
        measurement: &str,
        tag_filters: &[chronix_query::plan::TagFilter],
        series_key: Option<&SeriesKey>,
        time_range: &TimeRange,
    ) -> SegmentSnapshot<'_> {
        let tag_filter_pairs: Vec<(&str, &str)> = tag_filters
            .iter()
            .map(|f| (f.key.as_str(), f.value.as_str()))
            .collect();

        let tag_keys: Vec<&str> = tag_filters.iter().map(|f| f.key.as_str()).collect();

        // Phase 1: Collect time-filtered entries under the catalog read lock,
        // and lease them before releasing it.
        //
        // The lease is what makes the paths in `filtered` still openable when
        // the scan reaches them: a retirement pass takes the catalog *write*
        // lock, so it cannot run between the snapshot and the count. Leasing
        // here rather than after the remaining pruning levels over-leases a
        // little — a segment a bloom eliminates is never opened — and that
        // costs a `HashMap` entry, against a window that costs a failed query.
        let (time_filtered, tombstones, segments_total, lease) = {
            let catalog = self.catalog.read();
            let all_measurement: Vec<&SegmentCatalogEntry> = catalog
                .active_segments_for_measurement(measurement)
                .into_iter()
                .collect();
            let total = all_measurement.len();
            let filtered: Vec<SegmentCatalogEntry> = all_measurement
                .into_iter()
                .filter(|e| {
                    e.max_timestamp >= time_range.start && e.min_timestamp <= time_range.end
                })
                .cloned()
                .collect();
            let lease = self
                .segment_leases
                .acquire(filtered.iter().map(|e| e.segment_id));
            (filtered, Arc::clone(catalog.tombstones()), total, lease)
            // catalog read lock dropped here
        };

        // Phase 1b: Tag-index pruning, under the index's own lock and after
        // the catalog's is released — the two are separate locks and this is
        // the only place a read path holds either, so nesting them would be
        // the tree's only catalog → tag-index order.
        //
        // The index answers what it can *prove* absent rather than what it
        // holds. It is updated after the catalog, so a segment can be active
        // and unindexed — the window between a compaction's catalog swap and
        // its index swap, or a segment whose series sidecar could not be
        // read. Treating "not returned by the index" as "cannot match" made
        // that window return **no rows at all** for any tag-filtered query,
        // which on a tenanted server is every query.
        let time_filtered: Vec<SegmentCatalogEntry> = if tag_filter_pairs.is_empty() {
            time_filtered
        } else {
            let pruner = self.tag_index.pruner(&tag_filter_pairs);
            time_filtered
                .into_iter()
                .filter(|e| !pruner.excludes(e.segment_id))
                .collect()
        };

        let pruned_by_time_and_index = segments_total - time_filtered.len();

        if pruned_by_time_and_index > 0 {
            metrics::counter!("chronix_segments_pruned_by_time_and_index_total")
                .increment(pruned_by_time_and_index as u64);
        }

        // Phase 2: Bloom-filter pruning under blooms read lock (catalog lock released).
        let pruned = {
            let blooms = self.blooms.read();
            let refs: Vec<&SegmentCatalogEntry> = time_filtered.iter().collect();
            chronix_query::pruning::prune_entries(
                refs,
                |seg_id| blooms.get(&seg_id),
                series_key,
                &tag_keys,
            )
            // blooms read lock dropped here
        };

        let mut stats = pruned.stats;
        stats.segments_total = segments_total;
        stats.pruned_by_time = pruned_by_time_and_index;

        SegmentSnapshot {
            entries: pruned.segments.into_iter().map(|ps| ps.entry).collect(),
            tombstones,
            stats,
            lease,
        }
    }

    /// Check whether the LVC is enabled for a given measurement.
    pub(super) fn lvc_enabled_for(&self, measurement: &str) -> bool {
        if !self.config.enable_last_value_cache {
            return false;
        }
        match &self.config.lvc_measurements {
            None => true,
            Some(set) => set.contains(measurement),
        }
    }
}
