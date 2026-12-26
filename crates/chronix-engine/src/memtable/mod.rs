//! The write buffer between the log and the segments.
//!
//! A [`Memtable`] is a concurrent skip list ordered by series and time. The
//! [`ShardRouter`] keeps one per time shard, and its [`FlushController`] swaps a
//! full one for an empty one, so that writes go on while it becomes segments.

#![warn(missing_docs)]
#![deny(unsafe_code)]

mod batch;
pub mod error;
pub mod flush;
mod key;
#[allow(clippy::module_inception)]
pub mod memtable;
pub mod shard;

pub use batch::MeasurementBatch;
pub use error::MemtableError;
pub use flush::{FlushConfig, FlushController, FlushResult};
pub use memtable::Memtable;
pub use shard::{ShardRouter, ShardRouterConfig};

#[cfg(test)]
mod testing {
    use arrow::array::AsArray;
    use arrow::datatypes::{Float64Type, Int64Type};
    use arrow::record_batch::RecordBatch;

    /// `(host, time, value)` of every row, batch by batch.
    pub fn rows<'a>(batches: impl IntoIterator<Item = &'a RecordBatch>) -> Vec<(String, i64, f64)> {
        let mut rows = Vec::new();
        for batch in batches {
            let host = batch.column_by_name("host").unwrap().as_string::<i32>();
            let time = batch.column_by_name(chronix_core::TIME_COLUMN).unwrap();
            let time = time.as_primitive::<Int64Type>();
            let value = batch.column_by_name("value").unwrap();
            let value = value.as_primitive::<Float64Type>();
            for i in 0..batch.num_rows() {
                rows.push((host.value(i).to_owned(), time.value(i), value.value(i)));
            }
        }
        rows
    }
}
