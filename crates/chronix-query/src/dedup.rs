//! Merging the sources of a scan into one result.
//!
//! The same row can be in several places: written again after a flush, or
//! still in the memtable while its segment is registered. A row's identity is
//! its series and its time, and the newest source that has it wins.
//!
//! Every source holds its rows series by series, each in time order. Rows are
//! reduced to `(time, series, position)`, sixteen bytes each, and handed to
//! the standard library's stable sort, which finds those ordered stretches
//! and merges them. Column values move once, when the result is built.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, Int64Array, UInt32Array, new_null_array};
use arrow::compute;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use chronix_engine::segment::TagColumns;

use crate::error::{QueryError, Result};

/// Align a single batch to the target schema.
///
/// Columns present in the target but missing from the batch are filled
/// with typed null arrays of the batch's row count. Columns in the batch
/// but not in the target are dropped (the target schema is the authority).
///
/// # Errors
///
/// Returns an Arrow error when a present column has an incompatible type.
pub fn align_batch(batch: &RecordBatch, target: &Arc<Schema>) -> Result<RecordBatch> {
    let mut columns = HashMap::with_capacity(batch.num_columns());
    for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        columns.entry(field.name()).or_insert(column);
    }
    let cols = target
        .fields()
        .iter()
        .map(|field| {
            columns.get(field.name()).map_or_else(
                || new_null_array(field.data_type(), batch.num_rows()),
                |column| Arc::clone(column),
            )
        })
        .collect();

    RecordBatch::try_new(target.clone(), cols).map_err(QueryError::Arrow)
}

/// Merge `sources`, listed oldest first, into batches of at most `chunk_rows`
/// rows, ordered by time and then by series, with the columns of `output`.
///
/// Of the rows that share a series and a time, the one from the last source
/// stays; within one source, the last row. The sources have one schema, whose
/// fields name their role: the tag columns are what makes a series, whether or
/// not they are in `output`.
///
/// # Errors
///
/// Returns an error if a source has no time column or a tag is not text.
pub fn merge_newest_wins(
    sources: &[RecordBatch],
    output: &Arc<Schema>,
    chunk_rows: usize,
) -> Result<Vec<RecordBatch>> {
    let mut starts = Vec::with_capacity(sources.len());
    let mut tags = Vec::with_capacity(sources.len());
    let mut runs = Vec::new();
    let mut total = 0;
    for (source, batch) in sources.iter().enumerate() {
        let columns = TagColumns::of(batch)?;
        runs.extend(columns.ranges()?.into_iter().map(|rows| (source, rows)));
        tags.push(columns);
        // Where the source starts in the numbering of all rows.
        starts.push(total);
        total += batch.num_rows();
    }
    if u32::try_from(total).is_err() {
        return Err(QueryError::Validation(format!(
            "{total} rows overlap in time, which is more than one merge can hold; \
             narrow the time range"
        )));
    }

    // Series are numbered in the order of their tag values, so that equal
    // times come out in one order whatever the sources are.
    runs.sort_by(|a, b| tags[a.0].values(a.1.start).cmp(tags[b.0].values(b.1.start)));
    let times = sources
        .iter()
        .map(times_of)
        .collect::<Result<Vec<&Int64Array>>>()?;
    let mut rows: Vec<u128> = Vec::with_capacity(total);
    let mut series = 0;
    for (i, (source, run)) in runs.iter().enumerate() {
        if i > 0 {
            let (before, previous) = &runs[i - 1];
            let same = tags[*source]
                .values(run.start)
                .eq(tags[*before].values(previous.start));
            series += u32::from(!same);
        }
        let times = &times[*source].values()[run.clone()];
        let first = starts[*source] + run.start;
        rows.extend(
            (first..)
                .zip(times)
                .map(|(row, &time)| pack(time, series, row as u32)),
        );
    }
    rows.sort();
    // Of equal rows the last one is the newest, which `dedup` would drop.
    let mut kept = 0;
    for i in 0..rows.len() {
        if rows
            .get(i + 1)
            .is_none_or(|next| identity(*next) != identity(rows[i]))
        {
            rows[kept] = rows[i];
            kept += 1;
        }
    }
    rows.truncate(kept);

    // Only what is returned is copied.
    let sources = sources
        .iter()
        .map(|source| align_batch(source, output))
        .collect::<Result<Vec<_>>>()?;
    rows.chunks(chunk_rows.max(1))
        .map(|chunk| build(&sources, &starts, chunk))
        .collect()
}

/// The rows of `chunk`, in its order.
fn build(sources: &[RecordBatch], starts: &[usize], chunk: &[u128]) -> Result<RecordBatch> {
    let source_of = |row: usize| starts.partition_point(|&start| start <= row) - 1;
    let (first, last) = (position(chunk[0]), position(chunk[chunk.len() - 1]));
    let source = source_of(first);
    let one_source = chunk.iter().all(|&row| source_of(position(row)) == source);
    if !one_source {
        let picks: Vec<(usize, usize)> = chunk
            .iter()
            .map(|&row| {
                let row = position(row);
                let source = source_of(row);
                (source, row - starts[source])
            })
            .collect();
        let sources: Vec<&RecordBatch> = sources.iter().collect();
        return Ok(compute::interleave_record_batch(&sources, &picks)?);
    }
    let (batch, start) = (&sources[source], starts[source]);
    let adjacent = chunk
        .windows(2)
        .all(|pair| position(pair[0]) + 1 == position(pair[1]));
    if adjacent {
        return Ok(batch.slice(first - start, last - first + 1));
    }
    let picks =
        UInt32Array::from_iter_values(chunk.iter().map(|&row| (position(row) - start) as u32));
    Ok(compute::take_record_batch(batch, &picks)?)
}

/// A row as one integer that sorts by time, then series, then position.
fn pack(time: i64, series: u32, position: u32) -> u128 {
    let time = (time as u64) ^ (1 << 63);
    u128::from(time) << 64 | u128::from(series) << 32 | u128::from(position)
}

fn identity(row: u128) -> u128 {
    row >> 32
}

fn position(row: u128) -> usize {
    row as u32 as usize
}

fn times_of(batch: &RecordBatch) -> Result<&Int64Array> {
    batch
        .column_by_name(chronix_core::TIME_COLUMN)
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .filter(|times| times.null_count() == 0)
        .ok_or_else(|| QueryError::Validation("a source has no usable time column".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, AsArray, Float64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Float64Type, Int64Type};
    use chronix_engine::segment::metadata::roles;
    use std::collections::BTreeMap;

    /// host (`None`: no tag), time, value.
    type Rows = Vec<(Option<&'static str>, i64, f64)>;

    fn batch(rows: &[(Option<&'static str>, i64, f64)]) -> RecordBatch {
        let field = |name: &str, data_type, role| {
            Field::new(name, data_type, true).with_metadata(roles::arrow_metadata(role))
        };
        let schema = Schema::new(vec![
            field(chronix_core::TIME_COLUMN, DataType::Int64, roles::TIMESTAMP),
            field("host", DataType::Utf8, roles::TAG),
            field("value", DataType::Float64, roles::FIELD),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(rows.iter().map(|r| Some(r.1)).collect::<Int64Array>()),
            Arc::new(rows.iter().map(|r| r.0).collect::<StringArray>()),
            Arc::new(rows.iter().map(|r| Some(r.2)).collect::<Float64Array>()),
        ];
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }

    fn rows(batches: &[RecordBatch]) -> Vec<(Option<String>, i64, f64)> {
        let mut out = Vec::new();
        for batch in batches {
            let times = batch.column(0).as_primitive::<Int64Type>();
            let hosts = batch.column(1).as_string::<i32>();
            let values = batch.column(2).as_primitive::<Float64Type>();
            for row in 0..batch.num_rows() {
                let host = hosts.is_valid(row).then(|| hosts.value(row).to_owned());
                out.push((host, times.value(row), values.value(row)));
            }
        }
        out
    }

    fn merged(sources: &[Rows], chunk_rows: usize) -> Vec<(Option<String>, i64, f64)> {
        let sources: Vec<RecordBatch> = sources.iter().map(|s| batch(s)).collect();
        let schema = batch(&[]).schema();
        let chunks = merge_newest_wins(&sources, &schema, chunk_rows).unwrap();
        assert!(
            chunks
                .iter()
                .all(|c| (1..=chunk_rows).contains(&c.num_rows()))
        );
        rows(&chunks)
    }

    fn row(host: &str, time: i64, value: f64) -> (Option<String>, i64, f64) {
        (Some(host.to_owned()), time, value)
    }

    #[test]
    fn the_last_source_wins_and_time_leads() {
        let old = vec![
            (Some("a"), -5, 1.0),
            (Some("a"), 2, 2.0),
            (Some("b"), 2, 3.0),
        ];
        let new = vec![(Some("a"), 2, 20.0), (Some("a"), 9, 21.0)];
        let expected = [
            row("a", -5, 1.0),
            row("a", 2, 20.0),
            row("b", 2, 3.0),
            row("a", 9, 21.0),
        ];
        assert_eq!(merged(&[old, new], 100), expected);
    }

    #[test]
    fn a_missing_tag_is_a_series_of_its_own() {
        let source = vec![(None, 1, 1.0), (Some("a"), 1, 2.0)];
        assert_eq!(merged(&[source], 100), [(None, 1, 1.0), row("a", 1, 2.0)]);
    }

    #[test]
    fn nothing_in_gives_nothing_out() {
        assert_eq!(merged(&[], 100), []);
        assert_eq!(merged(&[vec![], vec![]], 100), []);
    }

    /// Against a map from identity to newest value, over many shapes of
    /// overlap and chunk size.
    #[test]
    fn it_equals_a_map_written_in_source_order() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut random = move |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        let hosts = [None, Some("a"), Some("b"), Some("c")];
        for case in 0..200 {
            let mut model = BTreeMap::new();
            let mut sources = Vec::new();
            for source in 0..random(5) {
                let mut rows: Rows = Vec::new();
                for host in hosts {
                    let mut time = random(30) as i64 - 15;
                    for _ in 0..random(20) {
                        let value = f64::from(source as u32 * 1000 + rows.len() as u32);
                        rows.push((host, time, value));
                        model.insert((time, host.map(str::to_owned)), value);
                        time += 1 + random(3) as i64;
                    }
                }
                sources.push(rows);
            }
            let expected: Vec<_> = model.into_iter().map(|((t, h), v)| (h, t, v)).collect();
            let chunk_rows = 1 + random(40) as usize;
            assert_eq!(merged(&sources, chunk_rows), expected, "case {case}");
        }
    }

    #[test]
    fn a_source_already_in_order_is_not_copied() {
        let source = batch(&[(Some("a"), 1, 1.0), (Some("a"), 2, 2.0)]);
        let chunks =
            merge_newest_wins(std::slice::from_ref(&source), &source.schema(), 100).unwrap();
        let data = |b: &RecordBatch| b.column(2).as_primitive::<Float64Type>().values().as_ptr();
        assert_eq!(data(&chunks[0]), data(&source));
    }

    #[test]
    fn series_stay_apart_when_their_tags_are_not_returned() {
        let source = batch(&[(Some("a"), 1, 1.0), (Some("b"), 1, 2.0)]);
        let output = Arc::new(source.schema().project(&[2]).unwrap());
        let chunks = merge_newest_wins(&[source], &output, 100).unwrap();
        assert_eq!(chunks[0].schema(), output);
        let values = chunks[0].column(0).as_primitive::<Float64Type>();
        assert_eq!(values.values(), &[1.0, 2.0]);
    }

    #[test]
    fn a_column_a_batch_lacks_is_null() {
        let target = batch(&[]).schema();
        let partial = batch(&[(Some("a"), 1, 1.0)]).project(&[2, 0]).unwrap();
        let aligned = align_batch(&partial, &target).unwrap();
        assert_eq!(rows(&[aligned]), [(None, 1, 1.0)]);
    }
}
