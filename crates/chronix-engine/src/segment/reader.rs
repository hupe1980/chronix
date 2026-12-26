//! Segment reader.
//!
//! The file is memory-mapped, so a block's bytes are read when, and only if,
//! the block is. Opening a segment checks its header, metadata and footer;
//! each block is checked against its own checksum when it is read.
//!
//! # What a read skips
//!
//! | Level | Skipped when |
//! |---|---|
//! | Row group | none of its series has the wanted tags, or its time range, a field's range or a field's absence rules it out |
//! | Rows | another series, or outside the time range: found by binary search in each series' rows, before any field is decoded |
//! | Column | not asked for |

use std::borrow::Cow;
use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, BooleanBufferBuilder, Decimal128Array,
    Float64Array, Int64Array, MutableArrayData, StringArray, UInt64Array, make_array,
};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer};
use arrow::datatypes::{Int64Type, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use chronix_core::SeriesKey;
use chronix_encoding::{Strings, decode_decimals, decode_numbers, decode_strings};
use memmap2::{Advice, Mmap};

use crate::segment::compression::decompress;
use crate::segment::error::{Result, SegmentError};
use crate::segment::header::{FOOTER_SIZE, HEADER_SIZE, SegmentFooter, SegmentHeader};
use crate::segment::metadata::{
    BlockMeta, ColumnMeta, RowGroup, SegmentMetadata, data_types, roles,
};
use crate::segment::runs::SeriesRun;
use crate::segment::stats::ordered_i64_to_f64;
use crate::segment::validity::{bitmap_len, null_buffer_from_bytes};

/// A numeric comparison operator for zone-map row-group pruning.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum StatsOp {
    /// Equals.
    Eq,
    /// Greater than.
    Gt,
    /// Greater than or equal.
    GtEq,
    /// Less than.
    Lt,
    /// Less than or equal.
    LtEq,
}

/// A field predicate that can be evaluated against per-row-group
/// [`ColumnStats`](crate::segment::stats::ColumnStats) min/max to skip row groups
/// that cannot possibly match.
#[derive(Debug, Clone)]
pub struct FieldPredicate {
    /// Column name.
    pub column: String,
    /// Comparison operator.
    pub op: StatsOp,
    /// Predicate value as `f64`.  Integer predicates are cast to `f64`.
    pub value: f64,
}

impl FieldPredicate {
    /// Test whether a row group with the given float min/max statistics
    /// could possibly contain rows matching this predicate.
    ///
    /// A NaN bound makes every comparison false, which would prune the
    /// group — so an unusable bound is reported as "may match" instead.
    /// **A pruning step may only ever be wrong in the direction of doing
    /// more work**; one that can drop rows is a wrong answer, not a slow one.
    fn may_match_f64(&self, rg_min: f64, rg_max: f64) -> bool {
        if rg_min.is_nan() || rg_max.is_nan() || rg_min > rg_max {
            return true;
        }
        match self.op {
            StatsOp::Eq => self.value >= rg_min && self.value <= rg_max,
            StatsOp::Gt => rg_max > self.value,
            StatsOp::GtEq => rg_max >= self.value,
            StatsOp::Lt => rg_min < self.value,
            StatsOp::LtEq => rg_min <= self.value,
        }
    }

    /// Test whether a row group with i64 min/max statistics could
    /// possibly match.
    ///
    /// The predicate value is an `f64`, so it is compared as one: casting
    /// it to `i64` first truncated the bound, and `n < 1.5` then pruned a
    /// row group holding `{1, 2, 3}` because `1 < 1` is false. Above 2^53 an
    /// `i64` bound is not representable as an `f64` at all, and the group is
    /// kept rather than compared wrongly.
    fn may_match_i64(&self, rg_min: i64, rg_max: i64) -> bool {
        if rg_min > rg_max {
            return true;
        }
        const EXACT: i64 = 1 << 53;
        if rg_min <= -EXACT || rg_max >= EXACT {
            return true;
        }
        #[allow(clippy::cast_precision_loss)] // bounded above by 2^53
        let (lo, hi) = (rg_min as f64, rg_max as f64);
        match self.op {
            // The column is integral, so an equality against a fractional
            // value cannot match any row in it, whatever the range says.
            StatsOp::Eq if self.value.fract() != 0.0 => false,
            StatsOp::Eq => self.value >= lo && self.value <= hi,
            StatsOp::Gt => hi > self.value,
            StatsOp::GtEq => hi >= self.value,
            StatsOp::Lt => lo < self.value,
            StatsOp::LtEq => lo <= self.value,
        }
    }

    /// Test whether a row group of decimal *mantissas* could match.
    ///
    /// The zone map holds mantissas; the predicate holds an `f64`. Rather
    /// than pretend those are the same number, the bounds are widened by a
    /// whole mantissa unit before the comparison, so a predicate value that
    /// binary floating point cannot represent exactly — which is most of the
    /// values anyone writes against a decimal column — can never prune a row
    /// group that contains it. The rule from
    /// [`may_match_f64`](Self::may_match_f64) holds here too: wrong in the
    /// direction of more work, never in the direction of fewer rows.
    ///
    /// Above 2⁵³ the `i64 → f64` conversion loses more than the widening
    /// covers, so the group is kept rather than compared wrongly. Saturated
    /// bounds — what a mantissa beyond `i64` records — land there by
    /// construction.
    fn may_match_decimal(&self, rg_min: i64, rg_max: i64, scale: u8) -> bool {
        if rg_min > rg_max {
            return true;
        }
        const EXACT: i64 = 1 << 53;
        if rg_min <= -EXACT || rg_max >= EXACT {
            return true;
        }
        let pow = 10f64.powi(i32::from(scale));
        if !pow.is_finite() || pow <= 0.0 {
            return true;
        }
        #[allow(clippy::cast_precision_loss)] // bounded above by 2^53
        let (lo, hi) = ((rg_min as f64 - 1.0) / pow, (rg_max as f64 + 1.0) / pow);
        self.may_match_f64(lo, hi)
    }
}

/// What to read from a segment; see [`SegmentReader::read`].
#[derive(Debug, Clone, Copy, Default)]
pub struct SegmentRead<'a> {
    /// Columns to return; empty means all. The time always comes too.
    pub columns: &'a [&'a str],
    /// Inclusive time range.
    pub time_range: Option<(i64, i64)>,
    /// Only series with these tags, as `(name, value)`.
    pub tags: &'a [(&'a str, &'a str)],
    /// Numeric field predicates, to skip row groups with.
    pub field_predicates: &'a [FieldPredicate],
    /// Fields a wanted row has a value in. One that `columns` does not name is
    /// returned too, but says only where there is a value.
    pub presence: &'a [&'a str],
    /// No other segment or memtable can hold a newer version of these rows,
    /// so a row may be dropped for the values it holds.
    pub sole_source: bool,
}

/// Positions of the columns to return.
#[derive(Clone, Copy)]
struct Columns<'a> {
    all: &'a [usize],
    /// How many of them are read with their values. The rest say only where
    /// there is one.
    with_values: usize,
}

/// Reads a `.csx` segment file. See the module documentation.
pub struct SegmentReader {
    data: Mmap,
    header: SegmentHeader,
    metadata: SegmentMetadata,
    path: PathBuf,
    /// The tag columns, one value for each series, decoded when first needed.
    tags: Vec<OnceLock<StringArray>>,
    #[cfg(feature = "field-encryption")]
    key_provider: Option<Arc<dyn crate::segment::field_encryption::FieldKeyProvider>>,
}

/// Rows of one series in a row group.
struct Piece {
    /// Index of the series in the segment.
    series: usize,
    rows: Range<usize>,
}

impl SegmentReader {
    /// Open a segment and check its header, metadata and footer.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be read, is of another format
    /// version, or is damaged.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file = File::open(&path)?;
        #[allow(unsafe_code)]
        // SAFETY: the mapping is read-only and lives as long as the reader. A
        // segment is never modified once it has its name: it is written under
        // another one and renamed.
        let data = unsafe { Mmap::map(&file)? };
        let (header, metadata) = Self::parse(&data)?;
        Ok(Self {
            tags: metadata.series.iter().map(|_| OnceLock::new()).collect(),
            data,
            header,
            metadata,
            path,
            #[cfg(feature = "field-encryption")]
            key_provider: None,
        })
    }

    fn parse(data: &[u8]) -> Result<(SegmentHeader, SegmentMetadata)> {
        let Some(footer_start) = data
            .len()
            .checked_sub(FOOTER_SIZE)
            .filter(|&n| n >= HEADER_SIZE)
        else {
            return Err(corrupt(format!("{} bytes is no segment", data.len())));
        };
        let header = SegmentHeader::from_bytes(&data[..HEADER_SIZE])?;
        let footer = SegmentFooter::from_bytes(&data[footer_start..])?;
        let metadata = usize::try_from(footer.metadata_offset)
            .ok()
            .filter(|&start| start >= HEADER_SIZE)
            .and_then(|start| data.get(start..footer_start))
            .ok_or_else(|| corrupt("the footer points outside the file"))?;
        let actual = SegmentFooter::checksum(
            footer.metadata_offset,
            footer.row_group_count,
            &data[..HEADER_SIZE],
            metadata,
        );
        if actual != footer.checksum {
            return Err(SegmentError::ChecksumMismatch {
                expected: footer.checksum,
                actual,
            });
        }
        let metadata = SegmentMetadata::from_bytes(metadata)?;
        let tags = metadata.columns.iter().filter(|c| c.role == roles::TAG);
        if metadata.columns.len() != usize::from(header.column_count)
            || metadata.row_groups.len() != footer.row_group_count as usize
            || metadata.series.len() != tags.count()
        {
            return Err(corrupt("header, footer and metadata disagree"));
        }
        Ok((header, metadata))
    }

    /// Check every block against its checksum.
    ///
    /// Together with [`open`](Self::open) this covers every byte of the file.
    /// Nothing is decoded, so an encrypted segment needs no key.
    ///
    /// # Errors
    ///
    /// Returns an error naming the first damaged block.
    pub fn verify(&self) -> Result<()> {
        let series = self
            .metadata
            .series
            .iter()
            .map(|b| (b, self.header.series_count));
        let groups = self.metadata.row_groups.iter().flat_map(|g| {
            let columns = g.columns.iter().map(|c| (&c.block, g.rows));
            std::iter::once((&g.runs, g.series)).chain(columns)
        });
        for (block, values) in series.chain(groups) {
            self.stored(block)?;
            self.validity(block, values as usize)?;
        }
        Ok(())
    }

    /// The segment's header.
    #[must_use]
    pub fn header(&self) -> &SegmentHeader {
        &self.header
    }

    /// The segment's columns.
    #[must_use]
    pub fn column_metadata(&self) -> &[ColumnMeta] {
        &self.metadata.columns
    }

    /// The row groups: where each block is, how it is encoded, and its
    /// statistics.
    #[must_use]
    pub fn row_groups(&self) -> &[RowGroup] {
        &self.metadata.row_groups
    }

    /// The file's path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Decrypt encrypted columns with keys from `provider`.
    #[cfg(feature = "field-encryption")]
    pub fn set_key_provider(
        &mut self,
        provider: Arc<dyn crate::segment::field_encryption::FieldKeyProvider>,
    ) {
        self.key_provider = Some(provider);
    }

    /// The segment's series, in the order it stores them.
    ///
    /// # Errors
    ///
    /// Returns an error if a tag column is damaged.
    pub fn series_keys(&self, measurement: &str) -> Result<Vec<SeriesKey>> {
        let columns = self.metadata.columns.iter();
        let tags = columns
            .filter(|c| c.role == roles::TAG)
            .enumerate()
            .map(|(i, c)| Ok((c.name.as_str(), self.tag(i)?)))
            .collect::<Result<Vec<_>>>()?;
        (0..self.header.series_count as usize)
            .map(|series| {
                let tags = tags
                    .iter()
                    .filter(|(_, values)| values.is_valid(series))
                    .map(|(name, values)| ((*name).to_owned(), values.value(series).to_owned()))
                    .collect();
                SeriesKey::new(measurement, tags)
                    .map_err(|e| corrupt(format!("invalid series key: {e}")))
            })
            .collect()
    }

    /// Which rows of a row group belong to which of `keys`, the segment's
    /// [`series_keys`](Self::series_keys).
    ///
    /// # Errors
    ///
    /// Returns an error if there is no such row group or it is damaged.
    pub fn series_runs(&self, row_group: usize, keys: &[SeriesKey]) -> Result<Vec<SeriesRun>> {
        self.pieces(self.row_group(row_group)?)?
            .into_iter()
            .map(|piece| {
                let key = keys
                    .get(piece.series)
                    .ok_or_else(|| corrupt("a row group names a series that is not there"))?;
                Ok(SeriesRun {
                    key: key.clone(),
                    rows: piece.rows,
                })
            })
            .collect()
    }

    /// Read every row and column.
    ///
    /// # Errors
    ///
    /// Returns an error if a block is damaged or its key is missing.
    pub fn read_all(&self) -> Result<RecordBatch> {
        self.read(&SegmentRead::default())
    }

    /// Read every column of one row group.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no such row group, a block is damaged or
    /// its key is missing.
    pub fn read_row_group(&self, row_group: usize) -> Result<RecordBatch> {
        let group = self.row_group(row_group)?;
        let columns: Vec<usize> = (0..self.metadata.columns.len()).collect();
        let schema = self.schema(&columns);
        let columns = Columns {
            all: &columns,
            with_values: columns.len(),
        };
        self.prefetch(group, columns);
        self.read_group(group, &SegmentRead::default(), None, columns, &schema)
    }

    /// Read what `request` asks for, in storage order: by series, then time.
    ///
    /// Tags and time are properties of a series and an instant, which every
    /// version of a row agrees on, so those filters are always applied and
    /// exact. Field predicates and presence are properties of one *version*
    /// of a row, and are used only when [`SegmentRead::sole_source`] says
    /// that no newer version can be elsewhere: dropping the newest version
    /// here would let an older one through from another segment. Even then a
    /// field predicate only skips row groups; the rows are the caller's to
    /// filter.
    ///
    /// Presence comes from the validity bitmap, which is not encrypted: a field
    /// that is in [`SegmentRead::presence`] and not in
    /// [`SegmentRead::columns`] needs no key, and its values are not read.
    /// With `sole_source`, rows without a value in every presence field are
    /// dropped.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentError::ColumnNotFound`] for a column the segment does
    /// not have, and an error if a block is damaged or its key is missing.
    pub fn read(&self, request: &SegmentRead<'_>) -> Result<RecordBatch> {
        let mut columns = self.resolve(request.columns)?;
        let with_values = columns.len();
        for name in request.presence {
            let index = self
                .position(name)
                .ok_or_else(|| SegmentError::ColumnNotFound {
                    name: (*name).into(),
                })?;
            if !columns.contains(&index) {
                columns.push(index);
            }
        }
        let schema = self.schema(&columns);
        let columns = Columns {
            all: &columns,
            with_values,
        };
        let Some(wanted) = self.matching_series(request.tags)? else {
            return Ok(RecordBatch::new_empty(schema));
        };
        let wanted = (!request.tags.is_empty()).then_some(wanted);
        let groups: Vec<&RowGroup> = self
            .metadata
            .row_groups
            .iter()
            .filter(|group| self.may_match(group, request, wanted.as_ref()))
            .collect();
        let mut batches = Vec::with_capacity(groups.len());
        for (i, group) in groups.iter().enumerate() {
            // Ask for this row group and the next, so that reading one
            // overlaps with decoding the other.
            if i == 0 {
                self.prefetch(group, columns);
            }
            if let Some(next) = groups.get(i + 1) {
                self.prefetch(next, columns);
            }
            let batch = self.read_group(group, request, wanted.as_ref(), columns, &schema)?;
            if batch.num_rows() > 0 {
                batches.push(batch);
            }
        }
        match batches.len() {
            0 => Ok(RecordBatch::new_empty(schema)),
            1 => Ok(batches.remove(0)),
            _ => arrow::compute::concat_batches(&schema, &batches)
                .map_err(|e| corrupt(format!("cannot join row groups: {e}"))),
        }
    }

    fn row_group(&self, index: usize) -> Result<&RowGroup> {
        self.metadata
            .row_groups
            .get(index)
            .ok_or(SegmentError::RowGroupOutOfRange {
                index,
                max: self.metadata.row_groups.len().saturating_sub(1),
            })
    }

    fn position(&self, name: &str) -> Option<usize> {
        self.metadata.columns.iter().position(|c| c.name == name)
    }

    /// Positions of the named columns, or of all, the time among them.
    fn resolve(&self, names: &[&str]) -> Result<Vec<usize>> {
        if names.is_empty() {
            return Ok((0..self.metadata.columns.len()).collect());
        }
        let time =
            (!names.contains(&chronix_core::TIME_COLUMN)).then_some(chronix_core::TIME_COLUMN);
        let mut columns = Vec::with_capacity(names.len() + 1);
        for name in time.into_iter().chain(names.iter().copied()) {
            let index = self
                .position(name)
                .ok_or_else(|| SegmentError::ColumnNotFound { name: name.into() })?;
            if !columns.contains(&index) {
                columns.push(index);
            }
        }
        Ok(columns)
    }

    fn schema(&self, columns: &[usize]) -> SchemaRef {
        let fields: Vec<_> = columns
            .iter()
            .map(|&i| self.metadata.columns[i].arrow_field())
            .collect();
        Arc::new(Schema::new(fields))
    }

    /// Whether each series has `tags`; `None` if none does.
    fn matching_series(&self, tags: &[(&str, &str)]) -> Result<Option<BooleanBuffer>> {
        let mut matching = BooleanBuffer::new_set(self.header.series_count as usize);
        for (name, value) in tags {
            let Some(index) = self.tag_position(name) else {
                return Ok(None);
            };
            let equal =
                arrow::compute::kernels::cmp::eq(self.tag(index)?, &StringArray::new_scalar(value))
                    .map_err(|e| corrupt(format!("cannot compare tag '{name}': {e}")))?;
            let (values, nulls) = equal.into_parts();
            matching = &matching & &values;
            if let Some(nulls) = nulls {
                matching = &matching & nulls.inner();
            }
        }
        Ok((matching.count_set_bits() > 0).then_some(matching))
    }

    /// Position of a tag among the tag columns.
    fn tag_position(&self, name: &str) -> Option<usize> {
        self.metadata
            .columns
            .iter()
            .filter(|c| c.role == roles::TAG)
            .position(|c| c.name == name)
    }

    /// A tag's value for each series.
    fn tag(&self, index: usize) -> Result<&StringArray> {
        if let Some(values) = self.tags[index].get() {
            return Ok(values);
        }
        let block = &self.metadata.series[index];
        let count = self.header.series_count as usize;
        let bytes = self.encoded(block, None)?;
        let strings = decode_strings(block.encoding, &bytes, count)?;
        let values = text(strings, self.validity(block, count)?)?;
        Ok(self.tags[index].get_or_init(|| values))
    }

    /// Whether a row group can hold a row `request` asks for. It may only err
    /// towards reading more.
    fn may_match(
        &self,
        group: &RowGroup,
        request: &SegmentRead<'_>,
        wanted: Option<&BooleanBuffer>,
    ) -> bool {
        let pruned = |by: &'static str| {
            metrics::counter!("chronix_segment_row_groups_skipped_total", "by" => by).increment(1);
            false
        };
        if let Some(wanted) = wanted {
            let first = (group.first_series as usize).min(wanted.len());
            let count = (group.series as usize).min(wanted.len() - first);
            if wanted.slice(first, count).count_set_bits() == 0 {
                return pruned("tag");
            }
        }
        let stats = |name: &str| {
            let index = self.position(name)?;
            Some((&self.metadata.columns[index], &group.column(index)?.stats))
        };
        if let Some((start, end)) = request.time_range
            && let Some((_, time)) = stats(chronix_core::TIME_COLUMN)
            && (time.max_value < start || time.min_value > end)
        {
            return pruned("time");
        }
        if !request.sole_source {
            return true;
        }
        // Statistics that say nothing, an encrypted column's, rule out nothing.
        let absent =
            |name: &&str| stats(name).is_none_or(|(_, s)| s.value_count == 0 && !s.says_nothing());
        if request.presence.iter().any(absent) {
            return pruned("presence");
        }
        let excluded = |predicate: &FieldPredicate| {
            stats(&predicate.column).is_some_and(|(column, s)| {
                !s.says_nothing()
                    && !match column.data_type {
                        data_types::F64 => predicate.may_match_f64(
                            ordered_i64_to_f64(s.min_value),
                            ordered_i64_to_f64(s.max_value),
                        ),
                        data_types::TIMESTAMP | data_types::I64 => {
                            predicate.may_match_i64(s.min_value, s.max_value)
                        }
                        data_types::DECIMAL => predicate.may_match_decimal(
                            s.min_value,
                            s.max_value,
                            column.decimal_scale.unwrap_or(0),
                        ),
                        _ => true,
                    }
            })
        };
        if request.field_predicates.iter().any(excluded) {
            return pruned("field");
        }
        true
    }

    /// The series of a row group and their rows.
    fn pieces(&self, group: &RowGroup) -> Result<Vec<Piece>> {
        let block = &group.runs;
        let bytes = self.encoded(block, None)?;
        let lengths: Vec<u64> = decode_numbers(block.encoding, &bytes, group.series as usize)?;
        let mut start = 0usize;
        let pieces = (group.first_series as usize..)
            .zip(lengths)
            .map(|(series, length)| {
                let end = usize::try_from(length)
                    .ok()
                    .and_then(|length| start.checked_add(length))
                    .ok_or_else(|| corrupt("a series has too many rows"))?;
                let rows = std::mem::replace(&mut start, end)..end;
                Ok(Piece { series, rows })
            })
            .collect::<Result<Vec<_>>>()?;
        let last = pieces.last().map_or(0, |p| p.series);
        if start != group.rows as usize || last >= self.header.series_count as usize {
            return Err(corrupt("a row group's series do not add up to its rows"));
        }
        Ok(pieces)
    }

    fn read_group(
        &self,
        group: &RowGroup,
        request: &SegmentRead<'_>,
        wanted: Option<&BooleanBuffer>,
        columns: Columns<'_>,
        schema: &SchemaRef,
    ) -> Result<RecordBatch> {
        let time_column = self
            .position(chronix_core::TIME_COLUMN)
            .ok_or_else(|| corrupt("no time column"))?;
        let time = self.read_column(group, time_column)?;
        let mut pieces = self.pieces(group)?;
        if let Some(wanted) = wanted {
            pieces.retain(|piece| wanted.value(piece.series));
        }
        if let Some((start, end)) = request.time_range {
            let times = time.as_primitive::<Int64Type>().values();
            // A series' rows are ordered by time.
            for Piece { rows, .. } in &mut pieces {
                let times = &times[rows.clone()];
                let from = times.partition_point(|&t| t < start);
                let to = from + times[from..].partition_point(|&t| t <= end);
                *rows = rows.start + from..rows.start + to;
            }
            pieces.retain(|piece| !piece.rows.is_empty());
        }
        if pieces.is_empty() {
            return Ok(RecordBatch::new_empty(Arc::clone(schema)));
        }
        let arrays = columns
            .all
            .iter()
            .enumerate()
            .map(|(i, &index)| {
                let column = &self.metadata.columns[index];
                if index == time_column {
                    pick(&time, &pieces)
                } else if column.role == roles::TAG {
                    let tag = self
                        .tag_position(&column.name)
                        .ok_or_else(|| corrupt("no such tag"))?;
                    Ok(Arc::new(repeat(self.tag(tag)?, &pieces)?) as ArrayRef)
                } else if i >= columns.with_values {
                    pick(&self.read_presence(group, index)?, &pieces)
                } else {
                    pick(&self.read_column(group, index)?, &pieces)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new(Arc::clone(schema), arrays)
            .map_err(|e| corrupt(format!("columns do not fit together: {e}")))?;
        if request.sole_source {
            return keep_present(batch, request.presence);
        }
        Ok(batch)
    }

    /// Decode a time or field column of a row group.
    fn read_column(&self, group: &RowGroup, index: usize) -> Result<ArrayRef> {
        let column = &self.metadata.columns[index];
        let block = &group
            .column(index)
            .ok_or_else(|| corrupt(format!("a row group lacks column '{}'", column.name)))?
            .block;
        let rows = group.rows as usize;
        let bytes = self.encoded(block, Some(column))?;
        let nulls = self.validity(block, rows)?;
        Ok(match column.data_type {
            data_types::TIMESTAMP | data_types::I64 => Arc::new(Int64Array::new(
                decode_numbers(block.encoding, &bytes, rows)?.into(),
                nulls,
            )),
            data_types::U64 => Arc::new(UInt64Array::new(
                decode_numbers(block.encoding, &bytes, rows)?.into(),
                nulls,
            )),
            data_types::F64 => Arc::new(Float64Array::new(
                decode_numbers(block.encoding, &bytes, rows)?.into(),
                nulls,
            )),
            data_types::DECIMAL => {
                let values = decode_decimals(block.encoding, &bytes, rows)?;
                #[allow(clippy::cast_possible_wrap)] // at most 38
                let scale = column.decimal_scale.unwrap_or(0) as i8;
                let values = Decimal128Array::new(values.into(), nulls)
                    .with_precision_and_scale(chronix_core::DECIMAL_PRECISION, scale)
                    .map_err(|e| corrupt(format!("decimal column '{}': {e}", column.name)))?;
                Arc::new(values)
            }
            data_types::BOOL => {
                if bytes.len() != bitmap_len(rows) {
                    return Err(corrupt(format!("{} bytes for {rows} flags", bytes.len())));
                }
                let bits = BooleanBuffer::new(Buffer::from(bytes.into_owned()), 0, rows);
                Arc::new(BooleanArray::new(bits, nulls))
            }
            data_types::HISTOGRAM => {
                let Strings { offsets, bytes } = decode_strings(block.encoding, &bytes, rows)?;
                let offsets = OffsetBuffer::new(offsets.into());
                let values = BinaryArray::try_new(offsets, Buffer::from_vec(bytes), nulls)
                    .map_err(|e| corrupt(format!("column '{}': {e}", column.name)))?;
                Arc::new(values)
            }
            _ => Arc::new(text(decode_strings(block.encoding, &bytes, rows)?, nulls)?),
        })
    }

    /// A field's type and validity, without reading its values.
    fn read_presence(&self, group: &RowGroup, index: usize) -> Result<ArrayRef> {
        let column = &self.metadata.columns[index];
        let block = &group
            .column(index)
            .ok_or_else(|| corrupt(format!("a row group lacks column '{}'", column.name)))?
            .block;
        let rows = group.rows as usize;
        arrow::array::ArrayData::new_null(&column.arrow_data_type(), rows)
            .into_builder()
            .nulls(self.validity(block, rows)?)
            .build()
            .map(make_array)
            .map_err(|e| corrupt(format!("presence of '{}': {e}", column.name)))
    }

    /// A block's encoded values: checked, decrypted and decompressed.
    fn encoded(&self, block: &BlockMeta, column: Option<&ColumnMeta>) -> Result<Cow<'_, [u8]>> {
        let mut bytes = Cow::Borrowed(self.stored(block)?);
        if let Some((column, key_id)) = column.and_then(|c| Some((c, c.key_id.as_ref()?))) {
            bytes = Cow::Owned(self.decrypt(&bytes, column, key_id)?);
        }
        if let Some(compressed) = block.compressed {
            bytes = Cow::Owned(decompress(&bytes, compressed)?);
        }
        Ok(bytes)
    }

    #[cfg(feature = "field-encryption")]
    fn decrypt(&self, bytes: &[u8], column: &ColumnMeta, key_id: &str) -> Result<Vec<u8>> {
        use crate::segment::field_encryption::{BlockContext, decrypt_block};
        let key = self
            .key_provider
            .as_ref()
            .and_then(|keys| keys.get_key(key_id))
            .ok_or_else(|| SegmentError::MissingEncryptionKey {
                column: column.name.clone(),
                key_id: key_id.to_owned(),
            })?;
        let context = BlockContext {
            column: &column.name,
            segment_created_at: self.header.created_at,
        };
        decrypt_block(bytes, &key, context)
            .map_err(|e| corrupt(format!("cannot decrypt column '{}': {e}", column.name)))
    }

    #[cfg(not(feature = "field-encryption"))]
    #[allow(clippy::unused_self)]
    fn decrypt(&self, _: &[u8], column: &ColumnMeta, key_id: &str) -> Result<Vec<u8>> {
        Err(SegmentError::MissingEncryptionKey {
            column: column.name.clone(),
            key_id: key_id.to_owned(),
        })
    }

    /// A block's bytes in the file.
    fn stored(&self, block: &BlockMeta) -> Result<&[u8]> {
        self.checked(block.offset, block.length as usize, block.crc)
    }

    /// Which of a block's `rows` values are not null, if any is.
    fn validity(&self, block: &BlockMeta, rows: usize) -> Result<Option<NullBuffer>> {
        let Some(crc) = block.validity_crc else {
            return Ok(None);
        };
        let offset = block.offset.saturating_add(u64::from(block.length));
        let bytes = self.checked(offset, bitmap_len(rows), crc)?;
        Ok(null_buffer_from_bytes(bytes, rows))
    }

    fn checked(&self, offset: u64, length: usize, crc: u32) -> Result<&[u8]> {
        let bytes = usize::try_from(offset)
            .ok()
            .and_then(|start| self.data.get(start..start.checked_add(length)?))
            .ok_or_else(|| corrupt("a block lies outside the file"))?;
        let actual = crc32c::crc32c(bytes);
        if actual != crc {
            return Err(corrupt(format!(
                "block at offset {offset}: checksum is {actual:#010x}, not {crc:#010x}"
            )));
        }
        Ok(bytes)
    }

    /// Tell the kernel which blocks will be read. Only a hint: a failure
    /// costs time and nothing else.
    fn prefetch(&self, group: &RowGroup, columns: Columns<'_>) {
        let blocks = columns.all[..columns.with_values]
            .iter()
            .filter_map(|&i| Some(&group.column(i)?.block));
        for block in blocks.chain([&group.runs]) {
            if let Ok(start) = usize::try_from(block.offset) {
                let _ = self
                    .data
                    .advise_range(Advice::WillNeed, start, block.length as usize);
            }
        }
    }
}

/// The rows of `pieces`, in order.
fn pick(array: &ArrayRef, pieces: &[Piece]) -> Result<ArrayRef> {
    let rows: usize = pieces.iter().map(|p| p.rows.len()).sum();
    if rows == array.len() {
        return Ok(Arc::clone(array));
    }
    // A copy and not a slice: a slice would keep the whole row group alive for
    // the few rows a selective query takes.
    let data = array.to_data();
    let mut out = MutableArrayData::new(vec![&data], false, rows);
    let mut take = |rows: Range<usize>| {
        out.try_extend(0, rows.start, rows.end)
            .map_err(|e| corrupt(format!("cannot copy rows: {e}")))
    };
    let mut pending = 0..0;
    for piece in pieces {
        if pending.end == piece.rows.start {
            pending.end = piece.rows.end;
        } else {
            take(std::mem::replace(&mut pending, piece.rows.clone()))?;
        }
    }
    take(pending)?;
    Ok(make_array(out.freeze()))
}

/// A tag column: each piece's series' value, once for each of its rows.
fn repeat(values: &StringArray, pieces: &[Piece]) -> Result<StringArray> {
    let rows = pieces.iter().map(|p| p.rows.len()).sum();
    let bytes: usize = pieces
        .iter()
        .map(|p| values.value(p.series).len() * p.rows.len())
        .sum();
    let too_long = || corrupt("a tag column's values add up to more than 2 GiB");
    i32::try_from(bytes).map_err(|_| too_long())?;
    let mut offsets = Vec::with_capacity(rows + 1);
    offsets.push(0i32);
    let mut out = Vec::with_capacity(bytes);
    let mut end = 0i32;
    let mut valid = BooleanBufferBuilder::new(if values.null_count() > 0 { rows } else { 0 });
    for piece in pieces {
        let value = values.value(piece.series).as_bytes();
        let length = i32::try_from(value.len()).map_err(|_| too_long())?;
        for _ in piece.rows.clone() {
            out.extend_from_slice(value);
            end += length;
            offsets.push(end);
        }
        if values.null_count() > 0 {
            valid.append_n(piece.rows.len(), values.is_valid(piece.series));
        }
    }
    let nulls = (values.null_count() > 0).then(|| NullBuffer::new(valid.finish()));
    text(
        Strings {
            offsets,
            bytes: out,
        },
        nulls,
    )
}

fn text(strings: Strings, nulls: Option<NullBuffer>) -> Result<StringArray> {
    StringArray::try_new(
        OffsetBuffer::new(strings.offsets.into()),
        Buffer::from_vec(strings.bytes),
        nulls,
    )
    .map_err(|e| corrupt(format!("invalid text: {e}")))
}

/// Drop the rows where a `presence` column is null.
fn keep_present(batch: RecordBatch, presence: &[&str]) -> Result<RecordBatch> {
    let nulls = presence.iter().fold(None, |nulls, name| {
        let column = batch.column_by_name(name).and_then(|c| c.nulls());
        NullBuffer::union(nulls.as_ref(), column)
    });
    let Some(nulls) = nulls else {
        return Ok(batch);
    };
    let mask = BooleanArray::new(nulls.into_inner(), None);
    arrow::compute::filter_record_batch(&batch, &mask)
        .map_err(|e| corrupt(format!("cannot filter by presence: {e}")))
}

fn corrupt(detail: impl Into<String>) -> SegmentError {
    SegmentError::CorruptFile {
        detail: detail.into(),
    }
}

#[cfg(test)]
mod zone_map_tests {
    use super::*;

    fn pred(op: StatsOp, value: f64) -> FieldPredicate {
        FieldPredicate {
            column: "n".into(),
            op,
            value,
        }
    }

    /// A fractional bound must not be truncated to an integer: `n < 1.5` on a
    /// block holding `{1, 2, 3}` must not prune it, because 1 matches.
    #[test]
    fn a_fractional_bound_does_not_prune_an_integer_block() {
        assert!(pred(StatsOp::Lt, 1.5).may_match_i64(1, 3));
        assert!(pred(StatsOp::LtEq, 1.5).may_match_i64(1, 3));
        assert!(pred(StatsOp::Gt, 2.5).may_match_i64(1, 3));
        assert!(pred(StatsOp::GtEq, 2.5).may_match_i64(1, 3));
        assert!(pred(StatsOp::Eq, 2.0).may_match_i64(1, 3));
        // And it still prunes what it should.
        assert!(!pred(StatsOp::Lt, 1.0).may_match_i64(1, 3));
        assert!(!pred(StatsOp::Gt, 3.0).may_match_i64(1, 3));
        // An integer column cannot hold 2.5 at all.
        assert!(!pred(StatsOp::Eq, 2.5).may_match_i64(1, 3));
    }

    /// Beyond 2^53 an `i64` bound cannot be compared as an `f64`, so the
    /// row group is kept rather than compared wrongly.
    #[test]
    fn a_bound_beyond_exact_float_range_never_prunes() {
        let big = (1_i64 << 53) + 1;
        assert!(pred(StatsOp::Eq, big as f64).may_match_i64(big, big));
        assert!(pred(StatsOp::Lt, 0.0).may_match_i64(big, big + 10));
    }

    /// Statistics that say nothing — the sentinel range an encrypted block
    /// carries — must read as "unknown", not as an empty range. As an empty
    /// range every comparison is false, so a predicate on an encrypted
    /// column pruned every row group and the query returned nothing.
    #[test]
    fn suppressed_statistics_never_prune() {
        let empty = crate::segment::stats::ColumnStats::empty();
        assert!(empty.says_nothing());
        assert!(
            pred(StatsOp::Gt, 0.0).may_match_i64(empty.min_value, empty.max_value),
            "an inverted sentinel range must not prune"
        );
        assert!(pred(StatsOp::Eq, 42.0).may_match_f64(f64::NAN, f64::NAN));

        // A genuinely all-null block *is* impossible to match, and pruning
        // it stays correct.
        let mut all_null = crate::segment::stats::ColumnStats::empty();
        all_null.record_null();
        assert!(!all_null.says_nothing());
    }
}
