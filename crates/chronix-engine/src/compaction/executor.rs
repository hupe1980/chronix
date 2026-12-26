//! Compaction executor — merges segments into one.
//!
//! Every segment is ordered by series and time, so a merge walks its inputs
//! side by side. It holds one decoded row group of each input and the rows of
//! the output row group being filled, however large the segments are.
//!
//! Where several inputs hold a row for the same series and time, the newest
//! input's row stays. Rows a tombstone masks are left out.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::{ArrayRef, new_null_array};
use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use chronix_core::{SeriesKey, TombstoneSet};
use tracing::info;

use crate::compaction::error::{CompactionError, Result};
use crate::compaction::picker::CompactionTask;
use crate::segment::reader::SegmentReader;
use crate::segment::runs::{SeriesRun, timestamps};
use crate::segment::writer::{SegmentMeta, SegmentWriter, SegmentWriterConfig};

/// Runs [`CompactionTask`]s. See the module documentation.
#[derive(Default)]
pub struct CompactionExecutor {
    writer: SegmentWriterConfig,
    #[cfg(feature = "field-encryption")]
    keys: Option<Arc<dyn crate::segment::field_encryption::FieldKeyProvider>>,
}

impl CompactionExecutor {
    /// An executor that writes its outputs with `writer`.
    #[must_use]
    pub fn new(writer: SegmentWriterConfig) -> Self {
        Self {
            writer,
            #[cfg(feature = "field-encryption")]
            keys: None,
        }
    }

    /// Read encrypted inputs with `keys`.
    ///
    /// The columns to encrypt in the output are the writer configuration's:
    /// one that does not name a column writes it back in plaintext.
    #[cfg(feature = "field-encryption")]
    #[must_use]
    pub fn with_keys(
        mut self,
        keys: Arc<dyn crate::segment::field_encryption::FieldKeyProvider>,
    ) -> Self {
        self.keys = Some(keys);
        self
    }

    /// Merge the task's inputs into its output segment.
    ///
    /// Returns `None`, and writes no file, when no row is left. `cancelled`
    /// is asked once per output row group.
    ///
    /// # Errors
    ///
    /// Returns [`CompactionError::Cancelled`] once `cancelled` is set, and an
    /// error if the task has no input, two inputs give a column different
    /// types, or a segment cannot be read or written. No output is left
    /// behind.
    pub fn execute(
        &self,
        task: &CompactionTask,
        tombstones: &TombstoneSet,
        cancelled: &AtomicBool,
    ) -> Result<Option<SegmentMeta>> {
        let mut entries: Vec<_> = task.input_segments.iter().collect();
        let Some(first) = entries.first() else {
            return Err(CompactionError::NoEligibleSegments);
        };
        let measurement = first.measurement.as_str();
        // Ids are handed out in the order segments are written, so the input
        // with the highest one holds the newest version of a row.
        entries.sort_by_key(|e| e.segment_id);
        if entries
            .windows(2)
            .any(|w| w[0].segment_id == w[1].segment_id)
        {
            return Err(CompactionError::Internal(
                "a segment is listed twice in one merge".into(),
            ));
        }
        let readers = entries
            .iter()
            .map(|e| self.open(&e.file.resolve(&task.segments_dir)))
            .collect::<Result<Vec<_>>>()?;
        let input_rows: u64 = readers.iter().map(|r| r.header().row_count).sum();
        let schema = union_schema(&readers)?;

        let mut merge = Merge {
            tombstones,
            cancelled,
            row_group_size: self.writer.row_group_size.max(1),
            writer: SegmentWriter::create(
                task.output_path(),
                self.writer.clone(),
                measurement,
                &schema,
            )?,
            schema: Arc::new(schema),
            batches: Vec::new(),
            picks: Vec::new(),
            chunk: 0,
        };
        let mut inputs = Vec::with_capacity(readers.len());
        for (entry, reader) in entries.iter().zip(readers) {
            let mut input = Input {
                segment: entry.segment_id.0,
                series: reader.series_keys(measurement)?,
                reader,
                next_group: 0,
                batch: RecordBatch::new_empty(Arc::clone(&merge.schema)),
                slot: None,
                times: Vec::new(),
                runs: Vec::new().into_iter(),
                run: None,
            };
            merge.next_run(&mut input)?;
            inputs.push(input);
        }
        merge.run(&mut inputs)?;
        let meta = match merge.writer.finish() {
            Ok(meta) => meta,
            Err(crate::segment::SegmentError::EmptySegment) => {
                info!(shard = %task.shard_id, input_rows, "compaction left no row");
                return Ok(None);
            }
            Err(e) => return Err(e.into()),
        };
        info!(
            shard = %task.shard_id,
            inputs = entries.len(),
            input_rows,
            output_rows = meta.row_count,
            output = %meta.path.display(),
            "compaction complete"
        );
        Ok(Some(meta))
    }

    fn open(&self, path: &std::path::Path) -> Result<SegmentReader> {
        #[allow(unused_mut)]
        let mut reader = SegmentReader::open(path)?;
        #[cfg(feature = "field-encryption")]
        if let Some(keys) = &self.keys {
            reader.set_key_provider(Arc::clone(keys));
        }
        Ok(reader)
    }
}

/// One input, positioned at a series.
struct Input {
    segment: u64,
    /// Every series of the segment.
    series: Vec<SeriesKey>,
    reader: SegmentReader,
    next_group: usize,
    /// The current row group.
    batch: RecordBatch,
    /// Where `batch` is in [`Merge::batches`], and for which chunk.
    slot: Option<(u64, usize)>,
    /// The current row group's timestamps.
    times: Vec<i64>,
    /// The series of the row group after the current one's.
    runs: std::vec::IntoIter<SeriesRun>,
    /// What is left of the current series in this row group. `None` at the
    /// end of the segment.
    run: Option<SeriesRun>,
}

impl Input {
    fn is_at(&self, series: &SeriesKey) -> bool {
        self.run.as_ref().is_some_and(|run| run.key == *series)
    }

    /// The row the input is at, while that is one of `series`.
    fn head(&self, series: &SeriesKey) -> Option<(usize, i64)> {
        let run = self.run.as_ref().filter(|run| run.key == *series)?;
        Some((run.rows.start, self.times[run.rows.start]))
    }
}

struct Merge<'a> {
    tombstones: &'a TombstoneSet,
    cancelled: &'a AtomicBool,
    row_group_size: usize,
    schema: SchemaRef,
    writer: SegmentWriter,
    /// The row groups that `picks` refers to, and no other.
    batches: Vec<RecordBatch>,
    /// The rows of the output row group being filled, as (batch, row).
    picks: Vec<(usize, usize)>,
    /// Which output row group that is.
    chunk: u64,
}

impl Merge<'_> {
    /// `inputs` are ordered oldest first.
    fn run(&mut self, inputs: &mut [Input]) -> Result<()> {
        while let Some(series) = inputs
            .iter()
            .filter_map(|input| input.run.as_ref().map(|run| &run.key))
            .min_by(|a, b| a.canonical_form().cmp(b.canonical_form()))
            .cloned()
        {
            let mut members: Vec<(&mut Input, Vec<(i64, i64)>)> = inputs
                .iter_mut()
                .filter(|input| input.is_at(&series))
                .map(|input| {
                    let segment = input.segment;
                    let masked = self
                        .tombstones
                        .masked_ranges(series.canonical_form(), segment);
                    (input, masked)
                })
                .collect();
            self.merge_series(&series, &mut members)?;
        }
        self.write_picks()
    }

    fn merge_series(
        &mut self,
        series: &SeriesKey,
        members: &mut [(&mut Input, Vec<(i64, i64)>)],
    ) -> Result<()> {
        let is_masked =
            |masked: &[(i64, i64)], time: i64| masked.iter().any(|&(a, b)| a <= time && time <= b);
        loop {
            // The earliest time any member is at, who is there, and the
            // earliest time after it.
            let mut earliest = i64::MAX;
            let mut next = None;
            let mut at_earliest = 0;
            for time in members
                .iter()
                .filter_map(|(input, _)| input.head(series).map(|(_, time)| time))
            {
                if at_earliest == 0 || time < earliest {
                    next = (at_earliest > 0).then_some(earliest);
                    earliest = time;
                    at_earliest = 1;
                } else if time == earliest {
                    at_earliest += 1;
                } else if next.is_none_or(|n| time < n) {
                    next = Some(time);
                }
            }
            if at_earliest == 0 {
                return Ok(());
            }
            if at_earliest > 1 {
                // Several versions of one row: the newest that is not masked.
                let newest = members.iter_mut().rev().find_map(|(input, masked)| {
                    let (row, time) = input.head(series)?;
                    (time == earliest && !is_masked(masked, time)).then_some((input, row))
                });
                if let Some((input, row)) = newest {
                    self.pick(input, row);
                }
                for (input, _) in members.iter_mut() {
                    if input.head(series).is_some_and(|(_, time)| time == earliest) {
                        self.advance(input, 1)?;
                    }
                }
            } else if let Some((input, masked)) = members
                .iter_mut()
                .find(|(input, _)| input.head(series).is_some_and(|(_, t)| t == earliest))
                && let Some(run) = &input.run
            {
                // Alone up to the next member's time: take the stretch whole.
                let rows = run.rows.clone();
                let times = &input.times[rows.clone()];
                let len = next.map_or(times.len(), |next| times.partition_point(|&t| t < next));
                let len = len.clamp(1, self.row_group_size - self.picks.len());
                for row in rows.take(len) {
                    if !is_masked(masked, input.times[row]) {
                        self.pick(input, row);
                    }
                }
                self.advance(input, len)?;
            }
            if self.picks.len() >= self.row_group_size {
                self.write_picks()?;
            }
        }
    }

    fn pick(&mut self, input: &mut Input, row: usize) {
        let slot = match input.slot {
            Some((chunk, slot)) if chunk == self.chunk => slot,
            _ => {
                self.batches.push(input.batch.clone());
                self.batches.len() - 1
            }
        };
        input.slot = Some((self.chunk, slot));
        self.picks.push((slot, row));
    }

    /// Write the rows picked so far.
    fn write_picks(&mut self) -> Result<()> {
        if self.picks.is_empty() {
            return Ok(());
        }
        let batches: Vec<&RecordBatch> = self.batches.iter().collect();
        let chunk = arrow::compute::interleave_record_batch(&batches, &self.picks)
            .map_err(|e| CompactionError::Internal(format!("cannot merge rows: {e}")))?;
        self.batches.clear();
        self.picks.clear();
        self.chunk += 1;
        self.writer.write(&chunk)?;
        Ok(())
    }

    /// Move `input` on by `rows` rows of its current series.
    fn advance(&mut self, input: &mut Input, rows: usize) -> Result<()> {
        if let Some(run) = &mut input.run {
            run.rows.start += rows;
            if run.rows.is_empty() {
                self.next_run(input)?;
            }
        }
        Ok(())
    }

    /// Move `input` to its next series, decoding a row group if it must.
    fn next_run(&mut self, input: &mut Input) -> Result<()> {
        input.run = input.runs.next();
        while input.run.is_none() && input.next_group < input.reader.row_groups().len() {
            if self.cancelled.load(Ordering::Acquire) {
                return Err(CompactionError::Cancelled);
            }
            let batch = align(
                &input.reader.read_row_group(input.next_group)?,
                &self.schema,
            )?;
            input.runs = input
                .reader
                .series_runs(input.next_group, &input.series)?
                .into_iter();
            input.next_group += 1;
            input.times = timestamps(&batch)?.values().to_vec();
            input.run = input.runs.next();
            input.batch = batch;
            input.slot = None;
        }
        Ok(())
    }
}

/// The columns of every input, by name. A column an input lacks is null there.
fn union_schema(readers: &[SegmentReader]) -> Result<Schema> {
    let mut fields: BTreeMap<String, Field> = BTreeMap::new();
    for column in readers.iter().flat_map(SegmentReader::column_metadata) {
        let field = column.arrow_field();
        let known = fields
            .entry(column.name.clone())
            .or_insert_with(|| field.clone());
        if *known != field {
            return Err(CompactionError::Internal(format!(
                "column '{}' type conflict across segments: {known} vs {field}",
                column.name
            )));
        }
    }
    Ok(Schema::new(fields.into_values().collect::<Vec<_>>()))
}

fn align(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let columns: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|field| {
            batch.column_by_name(field.name()).map_or_else(
                || new_null_array(field.data_type(), batch.num_rows()),
                Arc::clone,
            )
        })
        .collect();
    RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|e| CompactionError::Internal(format!("cannot align a row group: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::SegmentCatalogEntry;
    use crate::segment::series_runs;
    use arrow::array::AsArray;
    use arrow::datatypes::Float64Type;
    use chronix_core::{
        FieldValue, Point, SegmentFile, SegmentId, SegmentState, ShardId, Tombstone,
    };

    /// (host, field, time) → value: what a merge leaves.
    type Rows = BTreeMap<(String, i64, String), f64>;

    fn key(host: &str) -> SeriesKey {
        // `idle` has no tag at all, so its series sorts before the others.
        let tags = (host != "idle").then(|| ("host".to_string(), host.to_string()));
        SeriesKey::new("cpu", tags.into_iter().collect()).unwrap()
    }

    fn point(host: &str, field: &str, value: f64, time: i64) -> Point {
        let fields = BTreeMap::from([(field.to_string(), FieldValue::F64(value))]);
        Point::new(key(host), fields, time).unwrap()
    }

    /// Write each of `segments` with ids 1, 2, … and a merge of them all.
    fn task(
        dir: &std::path::Path,
        segments: &[Vec<Point>],
        row_group_size: usize,
    ) -> CompactionTask {
        let entry = |(i, points): (usize, &Vec<Point>)| {
            let file = SegmentFile::new(ShardId(0), &format!("{i}.csx")).unwrap();
            let config = SegmentWriterConfig {
                row_group_size,
                ..Default::default()
            };
            let meta = crate::segment::write_points(&file.resolve(dir), config, points);
            SegmentCatalogEntry {
                segment_id: SegmentId(i as u64 + 1),
                shard_id: ShardId(0),
                measurement: "cpu".to_string(),
                file,
                min_timestamp: meta.min_timestamp,
                max_timestamp: meta.max_timestamp,
                row_count: meta.row_count,
                series_count: meta.series_count,
                byte_size: meta.byte_size,
                row_group_count: meta.row_group_count,
                column_count: meta.column_count,
                column_stats: Vec::new(),
                state: SegmentState::default(),
            }
        };
        CompactionTask {
            shard_id: ShardId(0),
            input_segments: segments.iter().enumerate().map(entry).collect(),
            output_id: SegmentId(1_000),
            segments_dir: dir.to_path_buf(),
            output: SegmentFile::new(ShardId(0), "out.csx").unwrap(),
        }
    }

    fn merge(task: &CompactionTask, tombstones: &TombstoneSet, row_group_size: usize) -> Rows {
        let executor = CompactionExecutor::new(SegmentWriterConfig {
            row_group_size,
            ..Default::default()
        });
        let meta = executor
            .execute(task, tombstones, &AtomicBool::new(false))
            .unwrap();
        let Some(meta) = meta else {
            assert!(!task.output_path().exists());
            return Rows::new();
        };
        let batch = SegmentReader::open(&meta.path).unwrap().read_all().unwrap();
        let times = timestamps(&batch).unwrap().values().to_vec();
        let mut rows = Rows::new();
        for run in series_runs(&batch, "cpu").unwrap() {
            let host = run.key.tag("host").unwrap_or("idle").to_string();
            for row in run.rows {
                for field in ["x", "y"] {
                    let value = batch
                        .column_by_name(field)
                        .map(AsArray::as_primitive::<Float64Type>)
                        .filter(|c| arrow::array::Array::is_valid(c, row))
                        .map(|c| c.value(row));
                    if let Some(value) = value {
                        rows.insert((host.clone(), times[row], field.into()), value);
                    }
                }
            }
        }
        assert_eq!(rows.len() as u64, meta.row_count, "a row was stored twice");
        rows
    }

    /// Whatever the overlap, the deletes and the row groups: a merge keeps the
    /// newest version of each row that its segment's tombstones leave.
    #[test]
    fn a_merge_agrees_with_the_model() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut random = move |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        let hosts = ["idle", "a", "b", "c"];
        for case in 0..150 {
            let dir = tempfile::tempdir().unwrap();
            let span = 1 + random(60);
            let segments: Vec<Vec<Point>> = (0..1 + random(5))
                .map(|segment| {
                    // Half the cases are what a gateway writes: one stretch of
                    // time after the other.
                    let shift = if case % 2 == 0 { segment * span } else { 0 };
                    (0..1 + random(80))
                        .map(|i| {
                            let host = hosts[random(4) as usize];
                            let field = ["x", "y"][random(2) as usize];
                            let time = (shift + random(span)) as i64;
                            point(host, field, (segment * 1_000 + i) as f64, time)
                        })
                        .collect()
                })
                .collect();
            let mut tombstones = TombstoneSet::new();
            for _ in 0..random(4) {
                let host = hosts[random(4) as usize];
                let start = random(span * 3) as i64;
                let end = start + random(span) as i64;
                let from = 1 + random(4);
                tombstones.insert(
                    Tombstone::ranged(key(host).canonical_form(), start, end)
                        .with_segments(from..from + 3),
                );
            }
            let mut newest: BTreeMap<(String, i64), (String, f64)> = BTreeMap::new();
            for (i, points) in segments.iter().enumerate() {
                let mut held = BTreeMap::new();
                for p in points {
                    let host = p.series_key().tag("host").unwrap_or("idle").to_string();
                    let (field, value) = &p.fields()[0];
                    let FieldValue::F64(value) = value else {
                        unreachable!()
                    };
                    held.insert((host, p.timestamp()), (field.to_string(), *value));
                }
                held.retain(|(host, time), _| {
                    let canonical = key(host).canonical_form().to_string();
                    !tombstones.is_tombstoned_in(&canonical, *time, i as u64 + 1)
                });
                newest.extend(held);
            }
            let expected: Rows = newest
                .into_iter()
                .map(|((host, time), (field, value))| ((host, time, field), value))
                .collect();
            let task = task(dir.path(), &segments, 1 + random(40) as usize);
            let merged = merge(&task, &tombstones, 1 + random(40) as usize);
            assert_eq!(merged, expected, "case {case}");
        }
    }

    #[test]
    fn a_merge_without_input_is_refused() {
        let task = task(std::path::Path::new("unused"), &[], 1);
        let result =
            CompactionExecutor::default().execute(&task, &TombstoneSet::new(), &false.into());
        assert!(matches!(result, Err(CompactionError::NoEligibleSegments)));
    }

    #[test]
    fn a_failed_or_cancelled_merge_leaves_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let fields = BTreeMap::from([("x".to_string(), FieldValue::I64(1))]);
        let integer = Point::new(key("a"), fields, 2).unwrap();
        let mixed = task(
            dir.path(),
            &[vec![point("a", "x", 1.0, 1)], vec![integer]],
            10,
        );
        let executor = CompactionExecutor::default();
        let conflict = executor
            .execute(&mixed, &TombstoneSet::new(), &false.into())
            .unwrap_err();
        assert!(conflict.to_string().contains("type conflict"), "{conflict}");
        let mut one = mixed.clone();
        one.input_segments.pop();
        let cancelled = executor.execute(&one, &TombstoneSet::new(), &true.into());
        assert!(matches!(cancelled, Err(CompactionError::Cancelled)));
        let files = std::fs::read_dir(dir.path().join("shard_0")).unwrap();
        assert_eq!(files.count(), 2, "only the inputs are left");
    }
}
