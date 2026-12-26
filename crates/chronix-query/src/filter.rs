//! Leaving rows out of a batch: by time, and by what was deleted.

use arrow::array::{Array, BooleanArray, Int64Array};
use arrow::compute;
use arrow::record_batch::RecordBatch;
use chronix_core::TombstoneSet;
use chronix_engine::segment::series_runs;

use crate::error::{QueryError, Result};

/// The rows of `batch` with a time in `[start, end]`.
///
/// # Errors
///
/// Returns an error if the batch has no time column.
pub fn filter_time(batch: &RecordBatch, start: i64, end: i64) -> Result<RecordBatch> {
    let times = times_of(batch)?;
    let inside = |time: i64| start <= time && time <= end;
    if times.values().iter().all(|&t| inside(t)) {
        return Ok(batch.clone());
    }
    let keep: BooleanArray = times.values().iter().map(|&t| Some(inside(t))).collect();
    Ok(compute::filter_record_batch(batch, &keep)?)
}

/// The rows of `batch`, read from segment `segment_id`, that no tombstone
/// masks.
///
/// # Errors
///
/// Returns an error if the batch has no time column or a tag is not text.
pub fn filter_tombstoned(
    batch: &RecordBatch,
    measurement: &str,
    tombstones: &TombstoneSet,
    segment_id: u64,
) -> Result<RecordBatch> {
    if tombstones.is_empty() || batch.num_rows() == 0 {
        return Ok(batch.clone());
    }
    let times = times_of(batch)?.values();
    let mut keep = vec![true; batch.num_rows()];
    let mut masks_any = false;
    for run in series_runs(batch, measurement)? {
        for (from, to) in tombstones.masked_ranges(run.key.canonical_form(), segment_id) {
            for row in run.rows.clone() {
                if from <= times[row] && times[row] <= to {
                    keep[row] = false;
                    masks_any = true;
                }
            }
        }
    }
    if !masks_any {
        return Ok(batch.clone());
    }
    Ok(compute::filter_record_batch(
        batch,
        &BooleanArray::from(keep),
    )?)
}

fn times_of(batch: &RecordBatch) -> Result<&Int64Array> {
    batch
        .column_by_name(chronix_core::TIME_COLUMN)
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .filter(|times| times.null_count() == 0)
        .ok_or_else(|| QueryError::Validation("a batch has no usable time column".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow::array::{ArrayRef, AsArray, StringArray};
    use arrow::datatypes::{DataType, Field, Int64Type, Schema};
    use chronix_core::{Tombstone, canonical_from_pairs};
    use chronix_engine::segment::metadata::roles;

    /// Rows of `a` and then of `b`, with a text field that is no tag.
    fn batch() -> RecordBatch {
        let field = |name: &str, data_type, role| {
            Field::new(name, data_type, true).with_metadata(roles::arrow_metadata(role))
        };
        let schema = Schema::new(vec![
            field(chronix_core::TIME_COLUMN, DataType::Int64, roles::TIMESTAMP),
            field("host", DataType::Utf8, roles::TAG),
            field("note", DataType::Utf8, roles::FIELD),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 1, 2])),
            Arc::new(StringArray::from(vec!["a", "a", "a", "b", "b"])),
            Arc::new(StringArray::from(vec!["v", "w", "x", "y", "z"])),
        ];
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }

    fn times(batch: &RecordBatch) -> Vec<i64> {
        batch
            .column(0)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec()
    }

    #[test]
    fn both_ends_of_a_time_range_are_inside() {
        let left = filter_time(&batch(), 2, 3).unwrap();
        assert_eq!(times(&left), [2, 3, 2]);
        assert_eq!(filter_time(&batch(), 9, 10).unwrap().num_rows(), 0);
    }

    #[test]
    fn a_tombstone_masks_its_series_in_the_segments_it_names() {
        let mut tombstones = TombstoneSet::new();
        let series = canonical_from_pairs("cpu", [("host", "a")]);
        tombstones.insert(Tombstone::all_time(series).with_segments([1]));

        let left = filter_tombstoned(&batch(), "cpu", &tombstones, 1).unwrap();
        assert_eq!(times(&left), [1, 2]);
        let other = filter_tombstoned(&batch(), "cpu", &tombstones, 2).unwrap();
        assert_eq!(other.num_rows(), 5);
    }
}
