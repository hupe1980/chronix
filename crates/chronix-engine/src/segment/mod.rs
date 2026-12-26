//! The columnar segment file, `.csx`.
//!
//! A segment is immutable and holds the rows of one measurement, ordered by
//! series and time:
//!
//! - a [header](SegmentHeader): counts and the time range;
//! - row groups: the time and field columns, each a block of its own, and how
//!   many rows each series has;
//! - the segment's series: one block for each tag;
//! - the [metadata](SegmentMetadata): the columns and where every block is;
//! - a [footer](SegmentFooter), which locates the metadata.

#![warn(missing_docs)]

pub mod compression;
pub mod error;
#[cfg(feature = "field-encryption")]
pub mod field_encryption;
pub mod header;
pub mod metadata;
pub mod reader;
pub mod runs;
pub mod stats;
#[cfg(test)]
mod tests;
pub mod validity;
pub mod writer;

/// Convert a byte slice to a fixed-size array without panicking.
///
/// Returns `SegmentError::CorruptFile` if the slice length doesn't match.
macro_rules! to_array {
    ($slice:expr, $ctx:expr) => {
        $slice
            .try_into()
            .map_err(|_| $crate::segment::error::SegmentError::CorruptFile {
                detail: format!("invalid byte slice length in {}", $ctx),
            })
    };
}
pub(crate) use to_array;

pub use error::SegmentError;
#[cfg(feature = "field-encryption")]
pub use field_encryption::{
    FieldEncryptionConfig, FieldEncryptionKey, FieldKeyProvider, StaticKeyProvider,
};
pub use header::{SegmentFileMeta, SegmentFooter, SegmentHeader, read_meta};
pub use metadata::{BlockMeta, ColumnBlock, ColumnMeta, RowGroup, SegmentMetadata};
pub use reader::{FieldPredicate, StatsOp};
pub use reader::{SegmentRead, SegmentReader};
pub use runs::{SeriesRun, TagColumns, series_runs};
pub use stats::ColumnStats;
pub use validity::null_buffer_from_bytes;
pub use writer::{SegmentMeta, SegmentWriter, SegmentWriterConfig};

/// Write `points` as one segment, the way a flush does.
#[cfg(test)]
pub(crate) fn write_points(
    path: &std::path::Path,
    config: SegmentWriterConfig,
    points: &[chronix_core::Point],
) -> SegmentMeta {
    let memtable = crate::memtable::Memtable::new();
    memtable.insert_batch(points).unwrap();
    let batches = memtable.to_record_batches().unwrap();
    assert_eq!(batches.len(), 1, "one segment holds one measurement");
    let rows = &batches[0];
    let mut writer =
        SegmentWriter::create(path, config, &rows.measurement, &rows.batch.schema()).unwrap();
    writer.write(&rows.batch).unwrap();
    writer.finish().unwrap()
}
