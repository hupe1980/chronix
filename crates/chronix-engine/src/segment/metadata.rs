//! The metadata section: what a segment holds and where.
//!
//! # Tags are stored per series
//!
//! A segment is ordered by series, so a tag's value changes only where the
//! series does. It is stored once for each series ([`SegmentMetadata::series`]),
//! and a row group says how many rows each of its series has
//! ([`RowGroup::runs`]). A tag filter is therefore answered from the series,
//! exactly, and yields the row ranges to read.

use chronix_encoding::Encoding;
use serde::{Deserialize, Serialize};

use crate::segment::error::{Result, SegmentError};
use crate::segment::stats::ColumnStats;

/// What a segment records about one column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnMeta {
    /// Column name.
    pub name: String,
    /// Column data type, one of [`data_types`].
    pub data_type: u8,
    /// Column role, one of [`roles`].
    pub role: u8,
    /// Statistics over every row of the segment. Empty for an encrypted
    /// column, whose range would say what its values are.
    pub stats: ColumnStats,
    /// The key the column's blocks are encrypted with (AES-256-GCM), if they
    /// are.
    pub key_id: Option<String>,
    /// Digits after the decimal point, for a decimal column.
    ///
    /// A property of the column, not of each value: the write path rescales
    /// every value to it.
    pub decimal_scale: Option<u8>,
}

impl ColumnMeta {
    /// The Arrow type this column decodes to.
    ///
    /// The one mapping every reader path uses, so a new column type cannot
    /// fall through to `Utf8` in one of them.
    #[must_use]
    pub fn arrow_data_type(&self) -> arrow::datatypes::DataType {
        use arrow::datatypes::DataType;
        match self.data_type {
            data_types::TIMESTAMP | data_types::I64 => DataType::Int64,
            data_types::U64 => DataType::UInt64,
            data_types::F64 => DataType::Float64,
            data_types::BOOL => DataType::Boolean,
            data_types::DECIMAL => DataType::Decimal128(
                chronix_core::DECIMAL_PRECISION,
                // A decimal column always carries its scale; a segment whose
                // metadata lost it reads as scale 0, which is wrong by a
                // power of ten but not a panic.
                self.decimal_scale.unwrap_or(0) as i8,
            ),
            // A composite value, carried as its own encoding. Added here and
            // not only in the reader because this comment's own warning came
            // true a second time: the fallback below is what silently turned a
            // decimal column into `Utf8`, and it would have done the same to a
            // histogram. `every_data_type_has_an_arrow_type` now refuses to let
            // a new code reach the fallback at all.
            data_types::HISTOGRAM => DataType::Binary,
            data_types::STRING => DataType::Utf8,
            // Unknown code from a segment this build does not understand.
            // Reading it as text is the least-wrong guess and the reason the
            // test above exists.
            _ => DataType::Utf8,
        }
    }

    /// The Arrow field for this column, carrying its role as metadata.
    #[must_use]
    pub fn arrow_field(&self) -> arrow::datatypes::Field {
        arrow::datatypes::Field::new(&self.name, self.arrow_data_type(), true)
            .with_metadata(roles::arrow_metadata(self.role))
    }
}

/// Column data type tags.
pub mod data_types {
    /// Timestamp column (i64 nanoseconds).
    pub const TIMESTAMP: u8 = 0;
    /// String column (tags or string fields).
    pub const STRING: u8 = 1;
    /// 64-bit float column.
    pub const F64: u8 = 2;
    /// Signed 64-bit integer column.
    pub const I64: u8 = 3;
    /// Unsigned 64-bit integer column.
    pub const U64: u8 = 4;
    /// Boolean column.
    pub const BOOL: u8 = 5;
    /// Exact decimal column: an `i128` mantissa with the scale held in
    /// [`ColumnMeta::decimal_scale`](super::ColumnMeta::decimal_scale).
    pub const DECIMAL: u8 = 6;
    /// Native histogram column: each value is a whole distribution, stored
    /// as an opaque encoded blob and read through the `histogram_*` family.
    ///
    /// It is the only **composite** column type — a value carries its own
    /// count, sum, resolution and sparse buckets — which is why it is a blob
    /// rather than a numeric column: there is no single number to zone-map,
    /// and a predicate on it is not a comparison.
    pub const HISTOGRAM: u8 = 7;
}

/// Column role tags.
pub mod roles {
    /// Timestamp column.
    pub const TIMESTAMP: u8 = 0;
    /// Tag column (string, indexed, low cardinality).
    pub const TAG: u8 = 1;
    /// Field column (any data type).
    pub const FIELD: u8 = 2;

    /// The Arrow field-metadata key a decoded batch carries its role under.
    ///
    /// A tag and a string field are the same Arrow type, so a schema built
    /// from types alone loses the distinction — and every consumer then
    /// guesses, differently.
    pub const ARROW_ROLE_KEY: &str = "role";

    /// Arrow field metadata for one stored role.
    #[must_use]
    pub fn arrow_metadata(role: u8) -> std::collections::HashMap<String, String> {
        // The *role*, not the column name: a consumer reads `role=timestamp`,
        // `role=tag` or `role=field` off the field's metadata.
        let name = match role {
            TIMESTAMP => "timestamp",
            TAG => "tag",
            _ => "field",
        };
        [(ARROW_ROLE_KEY.to_string(), name.to_string())].into()
    }

    /// The role an Arrow field carries, if any.
    #[must_use]
    pub fn of(field: &arrow::datatypes::Field) -> Option<u8> {
        match field.metadata().get(ARROW_ROLE_KEY)?.as_str() {
            "timestamp" => Some(TIMESTAMP),
            "tag" => Some(TAG),
            "field" => Some(FIELD),
            _ => None,
        }
    }
}

/// One encoded block and where it is in the file.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BlockMeta {
    /// Where the block starts in the file.
    pub offset: u64,
    /// Its length there: compressed and encrypted, if it is.
    pub length: u32,
    /// CRC-32C of those bytes.
    pub crc: u32,
    /// How the values are encoded.
    #[serde(with = "encoding_tag")]
    pub encoding: Encoding,
    /// Set if the encoded values are compressed.
    pub compressed: Option<Compressed>,
    /// Set if the block has nulls. Then its validity bitmap follows it — one
    /// bit per value, least significant first, set where there is a value —
    /// and this is the bitmap's CRC-32C.
    ///
    /// The bitmap is neither compressed nor encrypted, so which rows have a
    /// value can be answered without reading any.
    pub validity_crc: Option<u32>,
}

/// How a block is compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Compressed {
    /// `true` for Zstandard, `false` for LZ4.
    pub zstd: bool,
    /// Length of the encoded values.
    pub encoded_length: u32,
}

/// A field or time column's block in a row group.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnBlock {
    /// The column, as an index into [`SegmentMetadata::columns`].
    pub column: u16,
    /// The values.
    pub block: BlockMeta,
    /// Statistics over them.
    pub stats: ColumnStats,
}

/// A horizontal slice of the segment: the unit a reader skips or decodes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RowGroup {
    /// How many rows it holds.
    pub rows: u32,
    /// The first series with rows in it, as an index into the segment's
    /// series. The others follow without a gap.
    pub first_series: u32,
    /// How many series have rows in it.
    pub series: u32,
    /// How many rows each of those has.
    pub runs: BlockMeta,
    /// The time and field columns.
    pub columns: Vec<ColumnBlock>,
}

impl RowGroup {
    /// The block of a time or field column.
    #[must_use]
    pub fn column(&self, index: usize) -> Option<&ColumnBlock> {
        self.columns.iter().find(|c| usize::from(c.column) == index)
    }
}

/// The metadata section, between the row groups and the footer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SegmentMetadata {
    /// The columns: time, the tags by name, the fields.
    pub columns: Vec<ColumnMeta>,
    /// The tags of the segment's series: one block for each tag column, in
    /// column order, with one value for each series.
    pub series: Vec<BlockMeta>,
    /// The row groups, in storage order.
    pub row_groups: Vec<RowGroup>,
}

impl SegmentMetadata {
    /// Serialize the metadata section.
    ///
    /// # Errors
    ///
    /// Returns an error if serialization fails.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        postcard::to_stdvec(self).map_err(|e| SegmentError::CorruptFile {
            detail: format!("cannot serialize the metadata: {e}"),
        })
    }

    /// Read a metadata section.
    ///
    /// # Errors
    ///
    /// Returns an error if the bytes are not one.
    pub fn from_bytes(data: &[u8]) -> Result<Self> {
        postcard::from_bytes(data).map_err(|e| SegmentError::CorruptFile {
            detail: format!("invalid metadata: {e}"),
        })
    }
}

mod encoding_tag {
    use chronix_encoding::Encoding;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    #[allow(clippy::trivially_copy_pass_by_ref)] // the signature serde wants
    pub fn serialize<S: Serializer>(encoding: &Encoding, to: S) -> Result<S::Ok, S::Error> {
        to.serialize_u8(encoding.tag())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Encoding, D::Error> {
        Encoding::from_tag(u8::deserialize(from)?).map_err(D::Error::custom)
    }
}

#[cfg(test)]
mod data_type_coverage {
    use super::*;

    /// Every declared column type maps to an Arrow type deliberately.
    ///
    /// `arrow_data_type` ends in `_ => DataType::Utf8`, and its own doc
    /// comment records what that cost: it "silently turned a decimal column
    /// into `Utf8` the moment one existed". Adding the histogram type was
    /// about to do it a second time — the column wrote as `Binary` and read
    /// back as `Utf8`, and the only reason it surfaced was a `RecordBatch`
    /// refusing the mismatch.
    ///
    /// So the fallback stays — an unknown code from a future segment has to
    /// become *something* — and this refuses to let a code we declare reach
    /// it. The list is the `data_types` module itself; a constant added
    /// without an arm fails here rather than in a user's query.
    #[test]
    fn every_declared_data_type_has_its_own_arrow_type() {
        use arrow::datatypes::DataType;
        let declared: &[(&str, u8)] = &[
            ("TIMESTAMP", data_types::TIMESTAMP),
            ("STRING", data_types::STRING),
            ("F64", data_types::F64),
            ("I64", data_types::I64),
            ("U64", data_types::U64),
            ("BOOL", data_types::BOOL),
            ("DECIMAL", data_types::DECIMAL),
            ("HISTOGRAM", data_types::HISTOGRAM),
        ];

        // The source is the authority on how many there are: a constant added
        // to `data_types` without an entry above is caught here too, so this
        // test cannot go stale by omission.
        let source = include_str!("metadata.rs");
        let marker = "pub mod data_types {";
        let body = &source[source.find(marker).expect("the module") + marker.len()..];
        let body = &body[..body.find("\n}").expect("its end")];
        let declared_in_source = body.matches("pub const ").count();
        assert_eq!(
            declared_in_source,
            declared.len(),
            "`data_types` declares {declared_in_source} codes and this test lists \
             {}. A column type with no arm in `arrow_data_type` reads back as \
             text, which is how a decimal column became `Utf8` once already.",
            declared.len()
        );

        for &(name, code) in declared {
            let meta = ColumnMeta {
                name: name.to_string(),
                data_type: code,
                role: roles::FIELD,
                stats: ColumnStats::empty(),
                key_id: None,
                decimal_scale: Some(2),
            };
            let arrow = meta.arrow_data_type();
            if code != data_types::STRING {
                assert_ne!(
                    arrow,
                    DataType::Utf8,
                    "{name} falls through to the `Utf8` fallback"
                );
            }
        }
    }
}
