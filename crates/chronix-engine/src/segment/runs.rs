//! Series runs: where one series ends and the next begins in a batch.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use chronix_core::SeriesKey;

use crate::segment::error::{Result, SegmentError};
use crate::segment::metadata::roles;

/// Consecutive rows of one series.
#[derive(Debug, Clone)]
pub struct SeriesRun {
    /// The series.
    pub key: SeriesKey,
    /// Its rows in the batch.
    pub rows: Range<usize>,
}

/// Split a series-major batch into its series.
///
/// For rows that come from a segment, [`SegmentReader::series_runs`] knows
/// them without comparing any. Building a key costs more than finding its
/// rows, so a caller that needs no key uses [`TagColumns`].
///
/// [`SegmentReader::series_runs`]: crate::segment::SegmentReader::series_runs
///
/// # Errors
///
/// Returns an error if a tag column is not text or a stored tag is invalid.
pub fn series_runs(batch: &RecordBatch, measurement: &str) -> Result<Vec<SeriesRun>> {
    let tags = TagColumns::of(batch)?;
    tags.ranges()?
        .into_iter()
        .map(|rows| {
            let pairs: BTreeMap<String, String> = tags
                .names
                .iter()
                .zip(tags.values(rows.start))
                .filter_map(|(name, value)| Some(((*name).to_owned(), value?.to_owned())))
                .collect();
            let key = SeriesKey::new(measurement, pairs)
                .map_err(|e| corrupt(format!("invalid stored series key: {e}")))?;
            Ok(SeriesRun { key, rows })
        })
        .collect()
}

/// The tag columns of a batch: what makes two rows one series.
///
/// Tags are the columns whose Arrow field says so.
#[derive(Debug)]
pub struct TagColumns<'a> {
    names: Vec<&'a str>,
    columns: Vec<&'a StringArray>,
    rows: usize,
}

impl<'a> TagColumns<'a> {
    /// The tag columns of `batch`, in its column order.
    ///
    /// # Errors
    ///
    /// Returns an error if a tag column is not text.
    pub fn of(batch: &'a RecordBatch) -> Result<Self> {
        let (names, columns): (Vec<&str>, Vec<&StringArray>) = batch
            .schema_ref()
            .fields()
            .iter()
            .zip(batch.columns())
            .filter(|(field, _)| roles::of(field) == Some(roles::TAG))
            .map(|(field, column)| {
                let text = column.as_any().downcast_ref::<StringArray>();
                text.map(|text| (field.name().as_str(), text))
                    .ok_or_else(|| corrupt(format!("tag column '{}' is not text", field.name())))
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .unzip();
        Ok(Self {
            names,
            columns,
            rows: batch.num_rows(),
        })
    }

    /// The stretches of consecutive rows with equal tags.
    ///
    /// # Errors
    ///
    /// Returns an error if Arrow cannot compare the columns.
    pub fn ranges(&self) -> Result<Vec<Range<usize>>> {
        if self.rows == 0 {
            return Ok(Vec::new());
        }
        if self.columns.is_empty() {
            return Ok(std::iter::once(0..self.rows).collect());
        }
        let columns: Vec<ArrayRef> = self
            .columns
            .iter()
            .map(|&column| Arc::new(column.clone()) as ArrayRef)
            .collect();
        Ok(arrow::compute::partition(&columns)
            .map_err(|e| corrupt(format!("cannot split a batch into series: {e}")))?
            .ranges())
    }

    /// The tag values of one row; `None` where the series lacks the tag.
    pub fn values(&self, row: usize) -> impl Iterator<Item = Option<&'a str>> + '_ {
        self.columns
            .iter()
            .map(move |column| column.is_valid(row).then(|| column.value(row)))
    }
}

/// The time column of a stored batch.
///
/// # Errors
///
/// Returns an error if it is missing, not `Int64`, or holds a null.
pub fn timestamps(batch: &RecordBatch) -> Result<&Int64Array> {
    batch
        .column_by_name(chronix_core::TIME_COLUMN)
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .filter(|c| c.null_count() == 0)
        .ok_or_else(|| corrupt("missing or invalid time column".into()))
}

fn corrupt(detail: String) -> SegmentError {
    SegmentError::CorruptFile { detail }
}
