//! Segment writer — builds `.csx` segment files.
//!
//! [`SegmentWriter`] takes a measurement's rows as Arrow batches, sorted by
//! series and time, and writes one row group whenever it has enough of them.
//! It holds at most one row group, the encoded form of one column and the
//! segment's series, however many rows the segment gets.
//!
//! The file is written under a temporary name, synced, renamed, and its
//! directory synced, so a segment is either complete or not there. A writer
//! that is dropped unfinished removes its file.
//!
//! Tags are stored once for each series rather than once for each row; see
//! [`metadata`](crate::segment::metadata).

use std::collections::HashSet;
use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use arrow::array::{Array, ArrayRef, BinaryArray, BooleanArray, PrimitiveArray, StringArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Decimal128Type, Float64Type, Int64Type, Schema, SchemaRef,
    UInt64Type,
};
use arrow::record_batch::RecordBatch;
use chronix_core::SeriesKey;
use chronix_core::config::CompressionCodec;
use chronix_encoding::{Block, Encoding, encode_decimals, encode_numbers, encode_strings};

use crate::segment::compression::compress;
use crate::segment::error::{Result, SegmentError};
use crate::segment::header::{HEADER_SIZE, SegmentFooter, SegmentHeader, VERSION};
use crate::segment::metadata::{
    BlockMeta, ColumnBlock, ColumnMeta, RowGroup, SegmentMetadata, data_types, roles,
};
use crate::segment::runs::{SeriesRun, series_runs, timestamps};
use crate::segment::stats::ColumnStats;
use crate::segment::validity::{packed_bits, stored_bitmap};

/// Default rows per row group.
pub const DEFAULT_ROW_GROUP_SIZE: usize = 65_536;

/// Configuration for the segment writer.
#[derive(Debug, Clone)]
pub struct SegmentWriterConfig {
    /// Rows per row group.
    ///
    /// A row group is the unit a reader skips or decodes and a merge holds in
    /// memory. Fewer rows cost more metadata.
    pub row_group_size: usize,
    /// What compresses text, histograms and flags. Numbers have a codec of
    /// their own and are not compressed again.
    pub compression_codec: CompressionCodec,
    /// Zstd level (1–22); other codecs ignore it.
    pub zstd_level: i32,
    /// Columns to encrypt with AES-256-GCM.
    ///
    /// Their statistics are left empty, so that a zone map cannot tell what
    /// the values are.
    #[cfg(feature = "field-encryption")]
    pub field_encryption: crate::segment::field_encryption::FieldEncryptionConfig,
}

impl Default for SegmentWriterConfig {
    fn default() -> Self {
        Self {
            row_group_size: DEFAULT_ROW_GROUP_SIZE,
            compression_codec: CompressionCodec::Lz4,
            zstd_level: 3,
            #[cfg(feature = "field-encryption")]
            field_encryption: crate::segment::field_encryption::FieldEncryptionConfig::default(),
        }
    }
}

/// What a finished segment holds.
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentMeta {
    /// Path to the segment file.
    pub path: PathBuf,
    /// Minimum timestamp in the segment.
    pub min_timestamp: i64,
    /// Maximum timestamp in the segment.
    pub max_timestamp: i64,
    /// Total number of rows.
    pub row_count: u64,
    /// Number of unique series.
    pub series_count: u32,
    /// File size in bytes.
    pub byte_size: u64,
    /// Number of row groups.
    pub row_group_count: u32,
    /// Number of columns.
    pub column_count: u16,
    /// What the rows take in memory, as Arrow arrays.
    pub uncompressed_bytes: u64,
    /// The segment's header.
    pub header: SegmentHeader,
    /// Per-column metadata and statistics.
    pub column_metas: Vec<ColumnMeta>,
    /// The series the segment holds, in the order it stores them.
    pub series_keys: Vec<SeriesKey>,
}

/// Writes one `.csx` segment file. See the module documentation.
pub struct SegmentWriter {
    path: PathBuf,
    config: SegmentWriterConfig,
    measurement: String,
    schema: SchemaRef,
    /// Position of each stored column in `schema`.
    order: Vec<usize>,
    columns: Vec<ColumnMeta>,
    out: Output,
    created_at: i64,
    row_groups: Vec<RowGroup>,
    uncompressed_bytes: u64,
    /// Rows that do not fill a row group yet.
    pending: Vec<RecordBatch>,
    pending_rows: usize,
    rows: u64,
    time_bounds: (i64, i64),
    series: Vec<SeriesKey>,
    /// How many rows each of `series` has.
    series_rows: Vec<u64>,
    last_timestamp: i64,
}

impl SegmentWriter {
    /// Start a segment for `measurement` at `path`.
    ///
    /// `schema` is that of every batch to come. Its fields carry their column
    /// role as metadata ([`roles::arrow_metadata`]); the columns are stored
    /// time first, then the tags by name, then the fields as given.
    ///
    /// # Errors
    ///
    /// Returns an error if a column has no role or a type the format cannot
    /// store, a tag is declared encrypted, or the file cannot be created.
    pub fn create(
        path: impl AsRef<Path>,
        config: SegmentWriterConfig,
        measurement: &str,
        schema: &Schema,
    ) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut stored = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, field)| Ok((i, column_meta(field, &config)?)))
            .collect::<Result<Vec<_>>>()?;
        // Stable, so fields keep the order they came in.
        stored.sort_by(|(_, a), (_, b)| {
            a.role.cmp(&b.role).then_with(|| {
                if a.role == roles::TAG {
                    a.name.cmp(&b.name)
                } else {
                    std::cmp::Ordering::Equal
                }
            })
        });
        if stored
            .first()
            .is_none_or(|(_, c)| c.role != roles::TIMESTAMP)
        {
            return Err(corrupt("a segment needs a time column"));
        }
        if u16::try_from(stored.len()).is_err() {
            return Err(corrupt(format!(
                "{} columns exceed the format",
                stored.len()
            )));
        }
        let (order, columns) = stored.into_iter().unzip();
        Ok(Self {
            out: Output::create(&path)?,
            path,
            config,
            measurement: measurement.to_owned(),
            schema: SchemaRef::new(schema.clone()),
            order,
            columns,
            created_at: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)),
            row_groups: Vec::new(),
            uncompressed_bytes: 0,
            pending: Vec::new(),
            pending_rows: 0,
            rows: 0,
            time_bounds: (i64::MAX, i64::MIN),
            series: Vec::new(),
            series_rows: Vec::new(),
            last_timestamp: i64::MIN,
        })
    }

    /// Append rows. Each must sort after the one before it, by series
    /// (canonical form) and then time.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentError::OutOfOrder`] for a row that does not, and an
    /// error if the batch has another schema or cannot be encoded or written.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let same = batch.num_columns() == self.schema.fields().len()
            && batch
                .schema_ref()
                .fields()
                .iter()
                .zip(self.schema.fields())
                .all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type());
        if !same {
            return Err(corrupt("a batch does not match the segment's schema"));
        }
        let size = self.config.row_group_size.max(1);
        let mut offset = 0;
        while offset < batch.num_rows() {
            let len = (size - self.pending_rows).min(batch.num_rows() - offset);
            self.pending.push(batch.slice(offset, len));
            self.pending_rows += len;
            offset += len;
            if self.pending_rows == size {
                self.write_row_group()?;
            }
        }
        Ok(())
    }

    /// Write the last row group and the metadata, and put the file in place.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentError::EmptySegment`] if no row was written, and an
    /// error if the file cannot be written or synced.
    pub fn finish(mut self) -> Result<SegmentMeta> {
        self.write_row_group()?;
        if self.rows == 0 {
            return Err(SegmentError::EmptySegment);
        }
        let series = self.write_series()?;
        let metadata = SegmentMetadata {
            columns: std::mem::take(&mut self.columns),
            series,
            row_groups: std::mem::take(&mut self.row_groups),
        };
        let series_count = to_u32(self.series.len(), "series count")?;
        let row_group_count = to_u32(metadata.row_groups.len(), "row group count")?;
        let header = SegmentHeader {
            version: VERSION,
            created_at: self.created_at,
            min_timestamp: self.time_bounds.0,
            max_timestamp: self.time_bounds.1,
            row_count: self.rows,
            column_count: metadata.columns.len() as u16,
            series_count,
        };
        let metadata_bytes = metadata.to_bytes()?;
        let byte_size = self
            .out
            .finish(&header, &metadata_bytes, row_group_count, &self.path)?;
        Ok(SegmentMeta {
            path: self.path,
            min_timestamp: header.min_timestamp,
            max_timestamp: header.max_timestamp,
            row_count: header.row_count,
            series_count,
            byte_size,
            row_group_count,
            column_count: header.column_count,
            uncompressed_bytes: self.uncompressed_bytes,
            header,
            column_metas: metadata.columns,
            series_keys: self.series,
        })
    }

    fn write_row_group(&mut self) -> Result<()> {
        let batch = match self.pending.as_slice() {
            [] => return Ok(()),
            [one] => one.clone(),
            many => arrow::compute::concat_batches(&self.schema, many)
                .map_err(|e| corrupt(format!("cannot join batches: {e}")))?,
        };
        self.pending.clear();
        self.pending_rows = 0;
        let runs = series_runs(&batch, &self.measurement)?;
        self.check_order(&batch, &runs)?;

        // The first series may have begun in the row group before.
        let continues = self.series.last() == runs.first().map(|run| &run.key);
        let first_series = self.series.len() - usize::from(continues);
        let lengths: Vec<u64> = runs.iter().map(|run| run.rows.len() as u64).collect();
        let block = encode_numbers(&lengths)?;
        let runs_block = self.write_block(&block, false, None, None)?;

        let mut columns = Vec::with_capacity(self.order.len());
        for index in 0..self.order.len() {
            let column = batch.column(self.order[index]);
            self.uncompressed_bytes += column.to_data().get_slice_memory_size().unwrap_or(0) as u64;
            let meta = &self.columns[index];
            if meta.role == roles::TAG {
                continue;
            }
            let (block, mut stats) = encode_column(meta, column)?;
            let numeric = !matches!(
                meta.data_type,
                data_types::STRING | data_types::HISTOGRAM | data_types::BOOL
            );
            if meta.key_id.is_some() {
                stats = ColumnStats::empty();
            }
            let block = self.write_block(&block, !numeric, column.nulls(), Some(index))?;
            merge_stats(&mut self.columns[index].stats, &stats);
            columns.push(ColumnBlock {
                column: index as u16,
                block,
                stats,
            });
        }
        self.row_groups.push(RowGroup {
            rows: to_u32(batch.num_rows(), "row count")?,
            first_series: to_u32(first_series, "series count")?,
            series: to_u32(runs.len(), "series count")?,
            runs: runs_block,
            columns,
        });
        self.rows += batch.num_rows() as u64;
        for (i, run) in runs.into_iter().enumerate() {
            let rows = run.rows.len() as u64;
            match self.series_rows.last_mut() {
                Some(last) if i == 0 && continues => *last += rows,
                _ => {
                    self.series.push(run.key);
                    self.series_rows.push(rows);
                }
            }
        }
        Ok(())
    }

    /// Write a block and its validity bitmap. `column` is the one whose key
    /// encrypts it.
    fn write_block(
        &mut self,
        block: &Block,
        text: bool,
        nulls: Option<&NullBuffer>,
        column: Option<usize>,
    ) -> Result<BlockMeta> {
        let mut data = std::borrow::Cow::Borrowed(&block.bytes);
        let mut compressed = None;
        if text
            && let Some((bytes, how)) =
                compress(&data, self.config.compression_codec, self.config.zstd_level)?
        {
            data = std::borrow::Cow::Owned(bytes);
            compressed = Some(how);
        }
        #[cfg(feature = "field-encryption")]
        if let Some(meta) = column.map(|index| &self.columns[index])
            && let Some(key) = self.config.field_encryption.key_for(&meta.name)
        {
            data = std::borrow::Cow::Owned(crate::segment::field_encryption::encrypt_block(
                &data,
                key.key_bytes(),
                crate::segment::field_encryption::BlockContext {
                    column: &meta.name,
                    segment_created_at: self.created_at,
                },
            )?);
        }
        #[cfg(not(feature = "field-encryption"))]
        let _ = column;
        let offset = self.out.write(&data)?;
        let validity_crc = stored_bitmap(nulls)
            .map(|bitmap| {
                self.out.write(&bitmap)?;
                Ok::<_, SegmentError>(crc32c::crc32c(&bitmap))
            })
            .transpose()?;
        Ok(BlockMeta {
            offset,
            length: to_u32(data.len(), "block length")?,
            crc: crc32c::crc32c(&data),
            encoding: block.encoding,
            compressed,
            validity_crc,
        })
    }

    /// Write each tag's value for every series, and take the tag columns'
    /// statistics.
    fn write_series(&mut self) -> Result<Vec<BlockMeta>> {
        let mut blocks = Vec::new();
        for index in 0..self.columns.len() {
            if self.columns[index].role != roles::TAG {
                continue;
            }
            let name = &self.columns[index].name;
            let values: StringArray = self.series.iter().map(|key| key.tag(name)).collect();
            let mut stats = ColumnStats::empty();
            for (value, rows) in values.iter().zip(&self.series_rows) {
                match value {
                    Some(_) => stats.value_count += rows,
                    None => stats.null_count += rows,
                }
            }
            let distinct = values.iter().flatten().collect::<HashSet<_>>().len();
            stats.distinct_count = to_u32(distinct, "distinct tag values")?;
            let block = encode_text(values.iter().map(|v| v.map(str::as_bytes)))?;
            self.columns[index].stats = stats;
            blocks.push(self.write_block(&block, true, values.nulls(), None)?);
        }
        Ok(blocks)
    }

    /// Refuse rows out of order, and take the row group's time bounds.
    fn check_order(&mut self, batch: &RecordBatch, runs: &[SeriesRun]) -> Result<()> {
        let times = timestamps(batch)?.values();
        let mut previous = self.series.last();
        let mut last = self.last_timestamp;
        for run in runs {
            let continues = previous == Some(&run.key);
            let sorted =
                continues || previous.is_none_or(|p| p.canonical_form() < run.key.canonical_form());
            for (i, &time) in times[run.rows.clone()].iter().enumerate() {
                let first = i == 0 && !continues;
                if !sorted || !first && time <= last {
                    return Err(SegmentError::OutOfOrder {
                        series: run.key.to_string(),
                        timestamp: time,
                    });
                }
                last = time;
            }
            self.time_bounds.0 = self.time_bounds.0.min(times[run.rows.start]);
            self.time_bounds.1 = self.time_bounds.1.max(last);
            previous = Some(&run.key);
        }
        self.last_timestamp = last;
        Ok(())
    }
}

/// The file being written.
struct Output {
    file: BufWriter<std::fs::File>,
    /// Bytes written, the header's included.
    len: u64,
    temp: PathBuf,
    done: bool,
}

impl Output {
    fn create(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut temp = path.as_os_str().to_owned();
        temp.push(".tmp");
        let temp = PathBuf::from(temp);
        let mut out = Self {
            file: BufWriter::new(std::fs::File::create(&temp)?),
            len: HEADER_SIZE as u64,
            temp,
            done: false,
        };
        // The header describes the whole segment, so it is written last.
        out.file.write_all(&[0; HEADER_SIZE])?;
        Ok(out)
    }

    /// Append `bytes`; the offset they start at.
    fn write(&mut self, bytes: &[u8]) -> Result<u64> {
        let offset = self.len;
        self.file.write_all(bytes)?;
        self.len += bytes.len() as u64;
        Ok(offset)
    }

    /// Complete the file and move it to `path`; its size.
    fn finish(
        &mut self,
        header: &SegmentHeader,
        metadata: &[u8],
        row_group_count: u32,
        path: &Path,
    ) -> Result<u64> {
        let header = header.to_bytes();
        let metadata_offset = self.write(metadata)?;
        let footer = SegmentFooter {
            metadata_offset,
            row_group_count,
            checksum: SegmentFooter::checksum(metadata_offset, row_group_count, &header, metadata),
        }
        .to_bytes();
        self.file.write_all(&footer)?;
        self.len += footer.len() as u64;
        self.file.seek(SeekFrom::Start(0))?;
        self.file.write_all(&header)?;
        self.file.flush()?;
        self.file.get_ref().sync_all()?;
        std::fs::rename(&self.temp, path)?;
        self.done = true;
        if let Some(parent) = path.parent() {
            std::fs::File::open(parent)?.sync_all()?;
        }
        Ok(self.len)
    }
}

impl Drop for Output {
    fn drop(&mut self) {
        if !self.done {
            let _ = std::fs::remove_file(&self.temp);
        }
    }
}

/// What the format records about a column, from its Arrow field.
fn column_meta(
    field: &arrow::datatypes::Field,
    config: &SegmentWriterConfig,
) -> Result<ColumnMeta> {
    let name = field.name();
    let role =
        roles::of(field).ok_or_else(|| corrupt(format!("column '{name}' carries no role")))?;
    let data_type = match (role, field.data_type()) {
        (roles::TIMESTAMP, DataType::Int64) => data_types::TIMESTAMP,
        (roles::TAG | roles::FIELD, DataType::Utf8) => data_types::STRING,
        (roles::FIELD, DataType::Float64) => data_types::F64,
        (roles::FIELD, DataType::Int64) => data_types::I64,
        (roles::FIELD, DataType::UInt64) => data_types::U64,
        (roles::FIELD, DataType::Boolean) => data_types::BOOL,
        (roles::FIELD, DataType::Decimal128(..)) => data_types::DECIMAL,
        // A native histogram, carried as its own encoding.
        (roles::FIELD, DataType::Binary) => data_types::HISTOGRAM,
        (_, other) => {
            return Err(corrupt(format!(
                "column '{name}' cannot be stored as {other}"
            )));
        }
    };
    let decimal_scale = match field.data_type() {
        DataType::Decimal128(_, scale) => Some(
            u8::try_from(*scale)
                .map_err(|_| corrupt(format!("negative decimal scale for column '{name}'")))?,
        ),
        _ => None,
    };
    #[cfg(feature = "field-encryption")]
    let key_id = config
        .field_encryption
        .key_for(name)
        .map(|key| key.key_id.clone());
    #[cfg(not(feature = "field-encryption"))]
    let key_id = {
        let _ = config;
        None
    };
    // A tag's value is part of the series key, which stands in plaintext in
    // the segment's sidecar and the tag index; every scan
    // ranges on the time. Encrypting either column would hide nothing.
    if key_id.is_some() && role != roles::FIELD {
        return Err(SegmentError::InvalidConfiguration {
            detail: format!(
                "column '{name}' is declared encrypted but is a {} — only a field can be \
                 encrypted, because a tag's value is also written in plaintext to the \
                 segment's series sidecar and the inverted tag index, and the time column is what every scan ranges on",
                if role == roles::TAG {
                    "tag"
                } else {
                    "timestamp"
                }
            ),
        });
    }
    Ok(ColumnMeta {
        name: name.clone(),
        data_type,
        role,
        stats: ColumnStats::empty(),
        key_id,
        decimal_scale,
    })
}

/// Encode a time or field column of a row group.
fn encode_column(meta: &ColumnMeta, column: &ArrayRef) -> Result<(Block, ColumnStats)> {
    let mut stats = ColumnStats::empty();
    stats.null_count = column.null_count() as u64;
    let block = match meta.data_type {
        data_types::TIMESTAMP | data_types::I64 => encode_numbers(&numbers::<Int64Type>(
            column,
            &mut stats,
            ColumnStats::update_i64,
        )?)?,
        data_types::U64 => encode_numbers(&numbers::<UInt64Type>(
            column,
            &mut stats,
            ColumnStats::update_u64,
        )?)?,
        data_types::F64 => encode_numbers(&numbers::<Float64Type>(
            column,
            &mut stats,
            ColumnStats::update_f64,
        )?)?,
        data_types::DECIMAL => encode_decimals(&numbers::<Decimal128Type>(
            column,
            &mut stats,
            ColumnStats::update_decimal,
        )?)?,
        data_types::BOOL => {
            let array: &BooleanArray = typed(column)?;
            array.iter().flatten().for_each(|v| stats.update_bool(v));
            Block {
                encoding: Encoding::Plain,
                bytes: packed_bits(array.values()),
            }
        }
        data_types::HISTOGRAM => {
            let array: &BinaryArray = typed(column)?;
            stats.value_count = (array.len() - array.null_count()) as u64;
            encode_text(array.iter())?
        }
        _ => {
            let array: &StringArray = typed(column)?;
            stats.value_count = (array.len() - array.null_count()) as u64;
            encode_text(array.iter().map(|v| v.map(str::as_bytes)))?
        }
    };
    Ok((block, stats))
}

fn encode_text<'a>(values: impl Iterator<Item = Option<&'a [u8]>>) -> Result<Block> {
    let values = filled(values);
    Ok(encode_strings(values.iter().copied())?)
}

/// A numeric column's values, recorded in `stats`.
fn numbers<'a, T: ArrowPrimitiveType>(
    column: &'a ArrayRef,
    stats: &mut ColumnStats,
    update: fn(&mut ColumnStats, T::Native),
) -> Result<std::borrow::Cow<'a, [T::Native]>> {
    let array: &PrimitiveArray<T> = typed(column)?;
    if array.null_count() == 0 {
        array.values().iter().for_each(|&v| update(stats, v));
        return Ok(array.values().as_ref().into());
    }
    array.iter().flatten().for_each(|v| update(stats, v));
    Ok(filled(array.iter()).into())
}

/// Values with each null replaced by the value before it.
///
/// A reader takes nulls from the validity bitmap and never sees these, so
/// they are whatever encodes smallest.
fn filled<T: Copy + Default>(values: impl Iterator<Item = Option<T>>) -> Vec<T> {
    values
        .scan(T::default(), |last, value| {
            *last = value.unwrap_or(*last);
            Some(*last)
        })
        .collect()
}

fn typed<A: Array + 'static>(column: &ArrayRef) -> Result<&A> {
    column
        .as_any()
        .downcast_ref()
        .ok_or_else(|| corrupt(format!("unexpected column type {}", column.data_type())))
}

/// Add a row group's statistics to its column's.
fn merge_stats(dest: &mut ColumnStats, src: &ColumnStats) {
    dest.min_value = dest.min_value.min(src.min_value);
    dest.max_value = dest.max_value.max(src.max_value);
    dest.min_value_u64 = dest.min_value_u64.min(src.min_value_u64);
    dest.max_value_u64 = dest.max_value_u64.max(src.max_value_u64);
    dest.null_count += src.null_count;
    dest.value_count += src.value_count;
    dest.sum += src.sum;
    dest.sum_i128 = dest.sum_i128.saturating_add(src.sum_i128);
}

fn to_u32(value: usize, what: &str) -> Result<u32> {
    u32::try_from(value).map_err(|_| corrupt(format!("{what} {value} exceeds u32::MAX")))
}

fn corrupt(detail: impl Into<String>) -> SegmentError {
    SegmentError::CorruptFile {
        detail: detail.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::reader::SegmentReader;
    use chronix_core::types::{FieldValue, Point};
    use std::collections::BTreeMap;

    fn make_point(host: &str, cpu: f64, ts: i64) -> Point {
        let tags = BTreeMap::from([("host".to_string(), host.to_string())]);
        let key = SeriesKey::new("cpu_usage", tags).unwrap();
        let fields = BTreeMap::from([("cpu".to_string(), FieldValue::F64(cpu))]);
        Point::new(key, fields, ts).unwrap()
    }

    /// A merge streams whatever chunks it has; the file must not depend on them.
    #[test]
    fn row_groups_do_not_depend_on_how_the_rows_arrive() {
        let dir = tempfile::tempdir().unwrap();
        let points: Vec<Point> = (0..1_000)
            .map(|i| make_point(&format!("h{}", i / 300), f64::from(i), i64::from(i)))
            .collect();
        let memtable = crate::memtable::Memtable::new();
        memtable.insert_batch(&points).unwrap();
        let rows = memtable.to_record_batches().unwrap().remove(0);
        let config = SegmentWriterConfig {
            row_group_size: 256,
            ..Default::default()
        };
        let mut sizes = Vec::new();
        for chunk in [1, 7, 256, 300, 1_000] {
            let path = dir.path().join(format!("{chunk}.csx"));
            let mut writer =
                SegmentWriter::create(&path, config.clone(), "cpu_usage", &rows.batch.schema())
                    .unwrap();
            for offset in (0..1_000).step_by(chunk) {
                writer
                    .write(&rows.batch.slice(offset, chunk.min(1_000 - offset)))
                    .unwrap();
            }
            let meta = writer.finish().unwrap();
            assert_eq!((meta.row_group_count, meta.series_count), (4, 4));
            assert_eq!((meta.min_timestamp, meta.max_timestamp), (0, 999));
            let read = SegmentReader::open(&path).unwrap().read_all().unwrap();
            assert_eq!(read.num_rows(), 1_000);
            sizes.push(meta.byte_size);
        }
        assert!(sizes.windows(2).all(|w| w[0] == w[1]), "{sizes:?}");
    }

    #[test]
    fn rows_out_of_order_are_refused_and_leave_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let points = [
            make_point("a", 1.0, 1),
            make_point("a", 2.0, 2),
            make_point("b", 3.0, 1),
        ];
        let memtable = crate::memtable::Memtable::new();
        memtable.insert_batch(&points).unwrap();
        let batch = memtable.to_record_batches().unwrap().remove(0).batch;
        for (first, second) in [(1, 0), (0, 0), (2, 0)] {
            let path = dir.path().join("s.csx");
            let config = SegmentWriterConfig {
                row_group_size: 1,
                ..Default::default()
            };
            let mut writer =
                SegmentWriter::create(&path, config, "cpu_usage", &batch.schema()).unwrap();
            writer.write(&batch.slice(first, 1)).unwrap();
            let err = writer.write(&batch.slice(second, 1)).unwrap_err();
            assert!(matches!(err, SegmentError::OutOfOrder { .. }), "{err}");
            drop(writer);
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        }
    }

    /// Segment metadata must stay proportional to the data, not fixed.
    ///
    /// Fixed overhead per segment would dwarf a gateway's small segments.
    #[test]
    fn segment_metadata_overhead_stays_proportional_to_data() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("overhead.csx");

        let points: Vec<Point> = (0..500)
            .map(|i| {
                let key = SeriesKey::new(
                    "m".to_string(),
                    std::collections::BTreeMap::from([(
                        "host".to_string(),
                        format!("h{}", i % 10),
                    )]),
                )
                .unwrap();
                Point::new(
                    key,
                    std::collections::BTreeMap::from([(
                        "cpu".to_string(),
                        FieldValue::F64(f64::from(i % 100) / 10.0),
                    )]),
                    i64::from(i) * 1_000_000,
                )
                .unwrap()
            })
            .collect();

        crate::segment::write_points(&path, SegmentWriterConfig::default(), &points);

        let file_size = std::fs::metadata(&path).unwrap().len();
        let block_bytes: u64 = {
            let reader = SegmentReader::open(&path).unwrap();
            let groups = reader.row_groups().iter();
            groups
                .flat_map(|g| &g.columns)
                .map(|c| u64::from(c.block.length))
                .sum()
        };
        let overhead = file_size - block_bytes;

        assert!(
            overhead < 1024,
            "segment carries {overhead} bytes of non-block overhead for {block_bytes} bytes of \
             data — fixed-size metadata has crept back in"
        );
    }
}
