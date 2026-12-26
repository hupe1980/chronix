//! Fundamental data types for Chronix time-series data.
//!
//! This module defines the core types that represent time-series data points,
//! series identifiers, and field values. All types are designed to be
//! allocation-efficient, deterministically hashable, and serializable.

use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::SchemaError;

/// Sorted tag key-value pairs stored as a flat `Vec` for allocation efficiency.
///
/// Keys are `Arc<str>` for zero-copy sharing. The vector is kept sorted by
/// key to enable O(log n) binary-search lookups.
pub type Tags = Vec<(Arc<str>, Arc<str>)>;

/// Sorted field key-value pairs stored as a flat `Vec` for allocation efficiency.
///
/// Keys are `Arc<str>` for zero-copy sharing. The vector is kept sorted by
/// key to enable O(log n) binary-search lookups.
pub type Fields = Vec<(Arc<str>, FieldValue)>;

/// Binary-search a sorted slice of `(Arc<str>, V)` pairs by key.
#[inline]
fn sorted_vec_get<'a, V>(slice: &'a [(Arc<str>, V)], key: &str) -> Option<&'a V> {
    slice
        .binary_search_by(|(k, _)| k.as_ref().cmp(key))
        .ok()
        .and_then(|idx| slice.get(idx))
        .map(|(_, v)| v)
}

/// Serialize an `Arc<Tags>` as a JSON map for backward-compatible wire format.
fn serialize_tags<S>(tags: &Arc<Tags>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    use serde::ser::SerializeMap;
    let mut map = serializer.serialize_map(Some(tags.len()))?;
    for (k, v) in tags.as_ref() {
        map.serialize_entry(k.as_ref(), v.as_ref())?;
    }
    map.end()
}

/// Deserialize an `Arc<Tags>` from a JSON map.
fn deserialize_tags<'de, D>(deserializer: D) -> Result<Arc<Tags>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let map = BTreeMap::<String, String>::deserialize(deserializer)?;
    // BTreeMap iterates in sorted order, so the resulting Vec is sorted.
    let vec: Tags = map
        .into_iter()
        .map(|(k, v)| (Arc::from(k.as_str()), Arc::from(v.as_str())))
        .collect();
    Ok(Arc::new(vec))
}

/// Serialize `Fields` as a JSON map for backward-compatible wire format.
fn serialize_fields<S>(fields: &Fields, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    use serde::ser::SerializeMap;
    let mut map = serializer.serialize_map(Some(fields.len()))?;
    for (k, v) in fields {
        map.serialize_entry(k.as_ref(), v)?;
    }
    map.end()
}

/// Deserialize `Fields` from a JSON map.
fn deserialize_fields<'de, D>(deserializer: D) -> Result<Fields, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let map = BTreeMap::<String, FieldValue>::deserialize(deserializer)?;
    // BTreeMap iterates in sorted order, so the resulting Vec is sorted.
    let vec: Fields = map
        .into_iter()
        .map(|(k, v)| (Arc::from(k.as_str()), v))
        .collect();
    Ok(vec)
}

/// Nanosecond-precision Unix epoch timestamp.
///
/// Stored as a signed 64-bit integer to support pre-epoch timestamps.
/// Range: approximately ±292 years from epoch (1677–2262).
pub type Timestamp = i64;

/// Unique segment identifier (monotonically increasing).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SegmentId(pub u64);

impl fmt::Display for SegmentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "seg-{}", self.0)
    }
}

/// Where a segment's `.csx` file lives, **relative to the `segments/`
/// directory** — `shard_7/seg_1757…_000003.csx`.
///
/// Relative by construction: a database can be backed up, restored or moved,
/// and an absolute path would name the directory it was created in rather
/// than the one it is in now.
///
/// `resolve()` is the only way back to something openable, so a reader has to
/// say which database it is reading.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct SegmentFile(PathBuf);

/// Deserialisation validates, which is the whole reason this is a newtype
/// rather than a convention.
///
/// The catalog is `postcard`, which is not self-describing: this field was a
/// bare `PathBuf` holding an **absolute** path, and the encoding of the two
/// is byte-identical. So a catalog written before the change would decode
/// straight back into an absolute `SegmentFile` and reinstate the defect —
/// silently, and only on the databases that already have one. Rejecting it
/// here turns that into a refusal to open, which names the file.
impl<'de> Deserialize<'de> for SegmentFile {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let path = PathBuf::deserialize(d)?;
        Self::from_relative(path).map_err(serde::de::Error::custom)
    }
}

impl SegmentFile {
    /// The file a shard's segment writer produced.
    ///
    /// # Errors
    ///
    /// [`SchemaError::InvalidName`] if `name` is empty or carries a path
    /// separator or a `..` component — a segment name comes from the writer,
    /// but it also comes back off disk through the manifest, and a catalog
    /// that can name `../../etc` is a catalog that can be handed a path
    /// outside the database.
    pub fn new(shard: ShardId, name: &str) -> Result<Self, SchemaError> {
        Self::check_component(name)?;
        Ok(Self(PathBuf::from(format!("shard_{}", shard.0)).join(name)))
    }

    /// Adopt a path that is already relative to the segments directory.
    ///
    /// # Errors
    ///
    /// [`SchemaError::InvalidName`] if the path is absolute, empty, or has a
    /// `..` component.
    pub fn from_relative(path: impl Into<PathBuf>) -> Result<Self, SchemaError> {
        let path = path.into();
        if path.is_absolute() || path.as_os_str().is_empty() {
            return Err(SchemaError::InvalidName {
                name: "segment file".to_owned(),
                reason: format!(
                    "must be relative to the segments directory: {}",
                    path.display()
                ),
            });
        }
        for component in path.components() {
            match component {
                std::path::Component::Normal(part) => {
                    Self::check_component(&part.to_string_lossy())?;
                }
                _ => {
                    return Err(SchemaError::InvalidName {
                        name: "segment file".to_owned(),
                        reason: format!("not a plain relative path: {}", path.display()),
                    });
                }
            }
        }
        Ok(Self(path))
    }

    /// Take the path a writer produced and express it under `segments_dir`.
    ///
    /// # Errors
    ///
    /// [`SchemaError::InvalidName`] if `absolute` is not inside
    /// `segments_dir`, which would mean the flush wrote outside the database.
    pub fn from_absolute(absolute: &Path, segments_dir: &Path) -> Result<Self, SchemaError> {
        let relative =
            absolute
                .strip_prefix(segments_dir)
                .map_err(|_| SchemaError::InvalidName {
                    name: "segment file".to_owned(),
                    reason: format!(
                        "{} is not inside the segments directory {}",
                        absolute.display(),
                        segments_dir.display()
                    ),
                })?;
        Self::from_relative(relative)
    }

    /// The absolute path, for the database rooted at `segments_dir`.
    #[must_use]
    pub fn resolve(&self, segments_dir: &Path) -> PathBuf {
        segments_dir.join(&self.0)
    }

    /// The path as stored — relative, for logging and for copying.
    #[must_use]
    pub fn as_relative(&self) -> &Path {
        &self.0
    }

    fn check_component(part: &str) -> Result<(), SchemaError> {
        if part.is_empty() || part == "." || part == ".." || part.contains(['/', '\\']) {
            return Err(SchemaError::InvalidName {
                name: "segment file".to_owned(),
                reason: format!("invalid path component '{part}'"),
            });
        }
        Ok(())
    }
}

impl fmt::Display for SegmentFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.display())
    }
}

/// Shard identifier derived from timestamp and shard duration.
///
/// Shards partition time into fixed-duration windows (default: 1 hour).
/// The shard ID is the truncated timestamp at the shard boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ShardId(pub i64);

/// Unique namespace identifier for multi-tenancy.
///
/// Namespaces isolate measurements, schemas, models, and storage
/// to support multi-tenant deployments. Namespace names must be
/// lowercase alphanumeric with hyphens, 1–63 characters.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NamespaceId(pub String);

impl NamespaceId {
    /// The default namespace used when multi-tenancy is disabled.
    pub const DEFAULT: &'static str = "default";

    /// Create a new namespace ID.
    ///
    /// # Errors
    ///
    /// Returns `SchemaError` if the name is empty, too long (>63 chars),
    /// or contains invalid characters.
    pub fn new(name: impl Into<String>) -> std::result::Result<Self, SchemaError> {
        let name = name.into();
        Self::validate(&name)?;
        Ok(Self(name))
    }

    /// Create the default namespace.
    #[must_use]
    pub fn default_namespace() -> Self {
        Self(Self::DEFAULT.to_string())
    }

    /// Returns the namespace name as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Validate a namespace name.
    fn validate(name: &str) -> std::result::Result<(), SchemaError> {
        if name.is_empty() || name.len() > 63 {
            return Err(SchemaError::InvalidName {
                name: name.to_string(),
                reason: "namespace name must be 1–63 characters".to_string(),
            });
        }

        if !name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        {
            return Err(SchemaError::InvalidName {
                name: name.to_string(),
                reason: "namespace name must be lowercase alphanumeric with hyphens".to_string(),
            });
        }

        if name.starts_with('-') || name.ends_with('-') {
            return Err(SchemaError::InvalidName {
                name: name.to_string(),
                reason: "namespace name must not start or end with a hyphen".to_string(),
            });
        }

        // First character must be a letter (DNS-label convention).
        if !name.starts_with(|c: char| c.is_ascii_lowercase()) {
            return Err(SchemaError::InvalidName {
                name: name.to_string(),
                reason: "namespace name must start with a lowercase letter".to_string(),
            });
        }

        Ok(())
    }
}

impl fmt::Display for NamespaceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Resource quota limits for a namespace.
///
/// Every field is enforced on every write surface: the series and
/// measurement limits by the engine, at the point a series becomes known and
/// against the same exact set as the database-wide cardinality budget; the
/// ingestion and request rates by the server.
///
/// There is no storage quota. Namespaces share segments, so the bytes one
/// namespace occupies cannot be measured exactly, and a limit nobody can
/// measure is one nobody can enforce. Retention bounds disk. A field this
/// struct does not know — `max_storage_bytes` included — is refused rather
/// than ignored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamespaceQuota {
    /// Maximum number of distinct time series.
    pub max_series_count: u64,
    /// Maximum ingestion rate in points per second. One second's worth is
    /// also the largest batch that can ever be admitted.
    pub max_ingestion_rate: u64,
    /// Maximum number of measurements (tables).
    pub max_measurements: u32,
    /// Maximum HTTP request rate per second (0 = unlimited).
    #[serde(default)]
    pub max_request_rps: u64,
    /// Burst size for HTTP request rate limiting (0 = defaults to `max_request_rps`).
    #[serde(default)]
    pub max_request_burst: u32,
}

impl NamespaceQuota {
    /// Upper bounds for resource limits to catch misconfiguration.
    const MAX_SERIES_COUNT: u64 = 1_000_000_000; // 1B series
    const MAX_INGESTION_RATE: u64 = 100_000_000; // 100M pts/s
    const MAX_MEASUREMENTS: u32 = 1_000_000; // 1M measurements

    /// Validate quota values are within sane upper bounds.
    ///
    /// # Errors
    ///
    /// Returns a description of the out-of-range field.
    pub fn validate(&self) -> std::result::Result<(), String> {
        if self.max_series_count > Self::MAX_SERIES_COUNT {
            return Err(format!(
                "max_series_count {} exceeds upper bound {}",
                self.max_series_count,
                Self::MAX_SERIES_COUNT
            ));
        }
        if self.max_ingestion_rate > Self::MAX_INGESTION_RATE {
            return Err(format!(
                "max_ingestion_rate {} exceeds upper bound {}",
                self.max_ingestion_rate,
                Self::MAX_INGESTION_RATE
            ));
        }
        if self.max_measurements > Self::MAX_MEASUREMENTS {
            return Err(format!(
                "max_measurements {} exceeds upper bound {}",
                self.max_measurements,
                Self::MAX_MEASUREMENTS
            ));
        }
        Ok(())
    }
}

impl Default for NamespaceQuota {
    fn default() -> Self {
        Self {
            max_series_count: 1_000_000,
            max_ingestion_rate: 100_000,
            max_measurements: 1000,
            max_request_rps: 0,   // unlimited by default
            max_request_burst: 0, // defaults to max_request_rps
        }
    }
}

impl ShardId {
    /// Compute the shard ID for a given timestamp and shard duration.
    ///
    /// The shard ID is the floor of `timestamp / shard_duration_ns`.
    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
    pub fn from_timestamp(timestamp: Timestamp, shard_duration: Duration) -> Self {
        let duration_ns = i64::try_from(shard_duration.as_nanos()).unwrap_or_else(|_| {
            tracing::warn!(
                duration_nanos = %shard_duration.as_nanos(),
                "shard_duration overflows i64 — falling back to i64::MAX"
            );
            i64::MAX
        });
        // div_euclid handles negative timestamps correctly without
        // overflow: it always rounds toward negative infinity.
        let id = timestamp.div_euclid(duration_ns);
        Self(id)
    }

    /// Returns the start timestamp (inclusive) of this shard.
    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
    pub fn start_timestamp(&self, shard_duration: Duration) -> Timestamp {
        self.0.saturating_mul(
            i64::try_from(shard_duration.as_nanos()).unwrap_or_else(|_| {
                tracing::warn!(
                    duration_nanos = %shard_duration.as_nanos(),
                    "shard_duration overflows i64 — falling back to i64::MAX"
                );
                i64::MAX
            }),
        )
    }

    /// Returns the end timestamp (exclusive) of this shard.
    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
    pub fn end_timestamp(&self, shard_duration: Duration) -> Timestamp {
        self.0.saturating_add(1).saturating_mul(
            i64::try_from(shard_duration.as_nanos()).unwrap_or_else(|_| {
                tracing::warn!(
                    duration_nanos = %shard_duration.as_nanos(),
                    "shard_duration overflows i64 — falling back to i64::MAX"
                );
                i64::MAX
            }),
        )
    }
}

impl fmt::Display for ShardId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "shard-{}", self.0)
    }
}

/// A typed field value in a time-series data point.
///
/// The `InfluxDB` Line Protocol model — float, integer, boolean, string —
/// extended with unsigned integers and with [`Decimal`](crate::Decimal), which is the one
/// variant that is not a measurement but a quantity: an exact
/// `mantissa × 10⁻ˢᶜᵃˡᵉ`, for meter registers, prices and anything else a
/// settlement is computed from.
///
/// # Choosing between `F64` and `Decimal`
///
/// The question is not "how precise does this need to be" but "what kind of
/// number is this":
///
/// | | `F64` | `Decimal` |
/// |---|---|---|
/// | A sensor reading, a rate, a ratio | ✓ | |
/// | A quantity someone is billed for, or that a regulator audits | | ✓ |
/// | Arithmetic | fast, approximate | exact, checked |
/// | Aggregation | `SUM`/`AVG` in `f64` | `SUM`/`MIN`/`MAX` exact |
/// | Statistics (`stddev`, forecasting, anomaly detection) | native | needs an explicit cast |
///
/// `F64` cannot represent `0.1`, and a settlement computed from values that
/// went through a `double` is one nobody can reproduce. `Decimal` never
/// touches binary floating point: not on the way in, not in the WAL, not in
/// a segment, not in a query result. See [`crate::decimal`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FieldValue {
    /// 64-bit IEEE 754 floating-point number.
    F64(f64),
    /// Signed 64-bit integer.
    I64(i64),
    /// Unsigned 64-bit integer.
    U64(u64),
    /// Boolean value.
    Bool(bool),
    /// UTF-8 string value.
    String(String),
    /// A whole distribution as one sample — a Prometheus **native histogram**.
    ///
    /// Boxed because it is the only variant with heap of its own in more than
    /// one place, and a `FieldValue` sits in every point: inlining three
    /// `Vec`s here would grow every `F64` sample by the same amount.
    ///
    /// See [`Histogram`](crate::histogram::Histogram) for the model. Unlike
    /// every other variant this one is a *composite*: it carries its own
    /// count, sum and buckets, and the functions that read it are the
    /// `histogram_*` family rather than arithmetic.
    Histogram(Box<crate::histogram::Histogram>),

    /// Exact fixed-point decimal — `mantissa × 10⁻ˢᶜᵃˡᵉ`.
    ///
    /// The scale is a property of the *column*, not of the point: the first
    /// write to a decimal field fixes it, and every later value is rescaled
    /// to it losslessly or rejected. Declare it up front with
    /// [`declare_field`](../../chronix/struct.Chronix.html#method.declare_field)
    /// when the first value might not carry the intended number of digits.
    Decimal(crate::decimal::Decimal),
}

impl FieldValue {
    /// Bytes the value holds on the heap.
    #[must_use]
    pub fn heap_size(&self) -> usize {
        match self {
            Self::String(s) => s.capacity(),
            Self::Histogram(h) => {
                std::mem::size_of_val(&**h)
                    + std::mem::size_of_val(&*h.positive)
                    + std::mem::size_of_val(&*h.negative)
                    + std::mem::size_of_val(&*h.custom_values)
            }
            Self::F64(_) | Self::I64(_) | Self::U64(_) | Self::Bool(_) | Self::Decimal(_) => 0,
        }
    }

    /// Returns a human-readable type name for error messages.
    #[inline]
    #[must_use]
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::F64(_) => "f64",
            Self::I64(_) => "i64",
            Self::U64(_) => "u64",
            Self::Bool(_) => "bool",
            Self::String(_) => "string",
            Self::Decimal(_) => "decimal",
            Self::Histogram(_) => "histogram",
        }
    }

    /// Returns `true` if this value is the same type as `other`.
    ///
    /// Two decimals are "the same type" here whatever their scales: the
    /// scale belongs to the column, and [`ColumnType::accepts_value`] is
    /// what decides whether a particular value fits a particular column.
    ///
    /// [`ColumnType::accepts_value`]: crate::ColumnType::accepts_value
    #[inline]
    #[must_use]
    pub fn same_type_as(&self, other: &Self) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
    }

    /// Returns `true` if this is an exact [`Decimal`](crate::Decimal).
    #[inline]
    #[must_use]
    pub const fn is_decimal(&self) -> bool {
        matches!(self, Self::Decimal(_))
    }

    /// The value as an `f64` — **lossy for decimals**, and `None` for
    /// booleans and strings.
    ///
    /// Every caller that reduces a field to a float goes through here so
    /// that the one type for which that is a loss is visible at the call
    /// site rather than buried in a `match` arm.
    #[inline]
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn as_f64_lossy(&self) -> Option<f64> {
        match self {
            Self::F64(v) => Some(*v),
            Self::I64(v) => Some(*v as f64),
            Self::U64(v) => Some(*v as f64),
            Self::Decimal(d) => Some(d.to_f64_lossy()),
            // A histogram is a distribution, not a magnitude. There is no
            // single float it "is": `histogram_sum` and `histogram_count`
            // are the questions with answers, and collapsing it to one of
            // them here would make every caller that forgot to ask look
            // like it had asked.
            Self::Bool(_) | Self::String(_) | Self::Histogram(_) => None,
        }
    }
}

impl fmt::Display for FieldValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::F64(v) => write!(f, "{v}"),
            Self::I64(v) => write!(f, "{v}i"),
            Self::U64(v) => write!(f, "{v}u"),
            Self::Bool(v) => write!(f, "{v}"),
            Self::Histogram(h) => write!(
                f,
                "histogram{{count={},sum={},schema={}}}",
                h.count, h.sum, h.schema
            ),
            Self::String(v) => {
                // Escape backslashes and double-quotes inside string values.
                let escaped = v.replace('\\', "\\\\").replace('"', "\\\"");
                write!(f, "\"{escaped}\"")
            }
            // `d` beside line protocol's `i` and `u`: a Chronix extension,
            // because Influx has no exact type to borrow a suffix from.
            Self::Decimal(v) => write!(f, "{v}d"),
        }
    }
}

impl From<f64> for FieldValue {
    fn from(v: f64) -> Self {
        Self::F64(v)
    }
}

impl From<i64> for FieldValue {
    fn from(v: i64) -> Self {
        Self::I64(v)
    }
}

impl From<u64> for FieldValue {
    fn from(v: u64) -> Self {
        Self::U64(v)
    }
}

impl From<bool> for FieldValue {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<String> for FieldValue {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl From<&str> for FieldValue {
    fn from(v: &str) -> Self {
        Self::String(v.to_owned())
    }
}

impl From<crate::decimal::Decimal> for FieldValue {
    fn from(v: crate::decimal::Decimal) -> Self {
        Self::Decimal(v)
    }
}

/// Maximum length for measurement names, tag keys, and tag values (bytes).
pub const MAX_NAME_LENGTH: usize = 256;

/// Maximum number of tags per series.
pub const MAX_TAGS_PER_SERIES: usize = 64;

/// Maximum number of fields per point.
///
/// Prevents unbounded schema growth and WAL bloat from pathological payloads.
/// `InfluxDB` caps at 1M fields per measurement; we use a more conservative limit.
pub const MAX_FIELDS_PER_POINT: usize = 1024;

/// Maximum length of a string field value in bytes.
///
/// Prevents WAL record bloat and encoding OOM from oversized string payloads.
///
/// **This is `u16::MAX`, not 64 KiB, and the difference is load-bearing.**
/// The string encoders in `chronix-encoding` store each value's length as a
/// `u16` (`coding::checked_string_len`), so 65 536 is one byte more than the
/// segment format can represent. Accepting it at ingest made it a poison
/// pill: the point is validated, written to the WAL, and admitted to the
/// memtable, and then every flush of that memtable fails at encode — forever,
/// because a failed flush leaves the memtable in place with the bad value
/// still in it. Ingest must not accept what flush cannot store.
/// Pinned from the encoder's side by
/// `chronix-encoding/tests/string_length_boundary.rs`.
pub const MAX_STRING_FIELD_LENGTH: usize = u16::MAX as usize; // 65_535

/// The name of the time column, in every layer: the measurement schema, an
/// Arrow scan batch, a segment on disk, SQL and PromQL.
///
/// Not `time` or `timestamp`, because both are SQL type keywords —
/// `TIMESTAMP '2023-01-01'` is a literal, not a column — and the leading
/// underscore marks the column as engine-owned, as
/// [`NAMESPACE_TAG`] does for its tag.
///
/// The *type* differs by layer: `Int64` nanoseconds in storage,
/// `Timestamp(Nanosecond)` in SQL.
pub const TIME_COLUMN: &str = "_time";

/// Name of the start-timestamp column: when the series that produced a
/// sample started counting, in nanoseconds since the epoch.
///
/// A counter that restarts — a process restart, a gateway reboot — begins
/// again from zero, and the start timestamp is what tells a reader that it
/// *started* rather than wrapped. Prometheus remote write 2.0 and OTLP both
/// carry one per sample. The column exists on a measurement only once a
/// point has carried one, so a measurement that never receives one pays
/// nothing for it. It is nullable, never a tag, and never a PromQL metric.
///
/// Set it with [`Point::with_start_timestamp`]; read it with
/// [`Point::start_timestamp`].
pub const START_COLUMN: &str = "_start";

/// Column names the engine owns: a field or tag may not use them.
///
/// `time` and `timestamp` are reserved beside [`TIME_COLUMN`] because they are
/// what a writer reaches for when it means the time column — accepting one as
/// an ordinary field would make `SELECT time FROM cpu` return something that
/// is not the time.
///
/// [`START_COLUMN`] is reserved too: it is the engine's, and a point carries
/// it only as the start timestamp — an `Int64` no later than the sample.
pub const RESERVED_COLUMN_NAMES: &[&str] =
    &["time", "timestamp", "_time", "_start", "series_key_hash"];

/// A unique series identifier: measurement name + sorted tag set.
///
/// # Canonical form
///
/// The canonical form uses NUL (`\0`) as the separator between the
/// measurement name and each `key=value` tag pair:
///
/// ```text
/// measurement\0tag1=v1\0tag2=v2
/// ```
///
/// **Why NUL?**  NUL bytes are forbidden in measurement names, tag keys,
/// and tag values (enforced by [`SeriesKey::validate_name`]).  This makes
/// NUL an unambiguous separator that cannot appear inside any component,
/// guaranteeing that the canonical form is a unique, deterministic, and
/// reversible encoding of the series identity.
///
/// Tags are sorted lexicographically by key, and `=` inside tag values
/// is also forbidden to prevent parse ambiguity.
///
/// The canonical form is pre-computed in the constructor and
/// stored as an `Arc<str>`, eliminating `OnceLock` synchronization
/// overhead on hot paths and making `clone()` allocation-free.
#[derive(Debug, Serialize)]
pub struct SeriesKey {
    #[serde(serialize_with = "serialize_str")]
    measurement: Arc<str>,
    #[serde(serialize_with = "serialize_tags")]
    tags: Arc<Tags>,
    /// Pre-computed canonical string form.  Excluded from equality, hash,
    /// and serde because it is a pure function of (`measurement`, `tags`).
    #[serde(skip)]
    canonical: Arc<str>,
}

fn serialize_str<S: serde::Serializer>(value: &Arc<str>, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(value)
}

/// Shadow struct for serde deserialization of `SeriesKey`.
/// After deserialization, the canonical form is recomputed.
#[derive(Deserialize)]
struct SeriesKeyWire {
    measurement: String,
    #[serde(deserialize_with = "deserialize_tags")]
    tags: Arc<Tags>,
}

impl<'de> serde::Deserialize<'de> for SeriesKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = SeriesKeyWire::deserialize(deserializer)?;
        let canonical = Self::compute_canonical(&wire.measurement, &wire.tags);
        Ok(Self {
            measurement: wire.measurement.into(),
            tags: wire.tags,
            canonical,
        })
    }
}

impl Clone for SeriesKey {
    fn clone(&self) -> Self {
        Self {
            measurement: self.measurement.clone(),
            tags: Arc::clone(&self.tags),
            canonical: Arc::clone(&self.canonical),
        }
    }
}

impl PartialEq for SeriesKey {
    fn eq(&self, other: &Self) -> bool {
        self.measurement == other.measurement && self.tags == other.tags
    }
}

impl Eq for SeriesKey {}

impl Hash for SeriesKey {
    /// Hash the canonical form so that `Hash` trait and
    /// `hash_fnv()` produce consistent orderings for the same series key.
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical.hash(state);
    }
}

/// The tag key that carries a point's namespace.
///
/// Multi-tenancy is enforced by this one tag: every ingestion surface stamps
/// it, every read surface scopes to it. It is *internal* — overwritten if a
/// client supplies it, and absent from every result and schema.
///
/// Defined here because the server, the query builder and the PromQL
/// evaluator must all name the same key. Spelling it out separately lets the
/// copies drift.
pub const NAMESPACE_TAG: &str = "__namespace__";

/// Separator between `(key, value)` pairs in a [`SeriesKey`] canonical form.
///
/// Reserved: rejected by [`SeriesKey::validate_name`] in measurement names,
/// tag keys and tag values.
pub const TAG_SEPARATOR: char = '\0';

/// Separator between a tag key and its value in a canonical form.
///
/// Also reserved. Using a control character rather than `=` is what allows a
/// tag *value* to contain `=`, which InfluxDB Line Protocol permits (escaped)
/// and real-world tags — URLs with query strings, base64 padding, Kubernetes
/// label selectors — routinely contain. The canonical form is
/// **injective** — and, because neither separator can appear in user data,
/// exactly invertible ([`SeriesKey::canonical_parts`]) — so reserving two
/// control characters is strictly less restrictive than banning `=`.
pub const KV_SEPARATOR: char = '\x01';

/// Append a canonical series form to `out`.
///
/// `tags` **must** already be sorted by key — the canonical form is
/// order-sensitive, and [`SeriesKey`] keeps its tags sorted.
///
/// Query and dedup paths reconstruct the canonical form from Arrow columns
/// rather than from a [`SeriesKey`]. Everything that needs a canonical form
/// goes through this function so the format has exactly one definition;
/// tombstone matching depends on every producer agreeing byte for byte.
pub fn push_canonical<'a, I>(out: &mut String, measurement: &str, tags: I)
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    out.push_str(measurement);
    for (key, value) in tags {
        out.push(TAG_SEPARATOR);
        out.push_str(key);
        out.push(KV_SEPARATOR);
        out.push_str(value);
    }
}

/// Build a canonical series form from a measurement and **sorted** tag pairs.
///
/// See [`push_canonical`].
#[must_use]
pub fn canonical_from_pairs<'a, I>(measurement: &str, tags: I) -> String
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let mut s = String::new();
    push_canonical(&mut s, measurement, tags);
    s
}

impl SeriesKey {
    /// Compute the canonical string form from measurement + tags.
    fn compute_canonical(measurement: &str, tags: &Tags) -> Arc<str> {
        let mut s = String::with_capacity(
            measurement.len()
                + tags
                    .iter()
                    .map(|(k, v)| 1 + k.len() + 1 + v.len())
                    .sum::<usize>(),
        );
        push_canonical(&mut s, measurement, tags.iter().map(|(k, v)| (&**k, &**v)));
        Arc::from(s.as_str())
    }

    /// Create a new `SeriesKey`, validating all constraints.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaError`] if any constraint is violated:
    /// Measurement name > 256 bytes, or contains null bytes
    /// Tag key/value > 256 bytes, or contains null bytes
    /// More than 64 tags
    pub fn new(
        measurement: impl Into<String>,
        tags: BTreeMap<String, String>,
    ) -> Result<Self, SchemaError> {
        let measurement = measurement.into();
        Self::validate_name(&measurement, "measurement name")?;

        if tags.len() > MAX_TAGS_PER_SERIES {
            return Err(SchemaError::TooManyTags {
                count: tags.len(),
                max: MAX_TAGS_PER_SERIES,
            });
        }

        for (key, value) in &tags {
            Self::validate_name(key, "tag key")?;
            Self::validate_name(value, "tag value")?;
        }

        // BTreeMap iterates in sorted order, so the resulting Vec is sorted.
        let tags: Arc<Tags> = Arc::new(
            tags.into_iter()
                .map(|(k, v)| (Arc::from(k.as_str()), Arc::from(v.as_str())))
                .collect(),
        );
        let canonical = Self::compute_canonical(&measurement, &tags);

        Ok(Self {
            measurement: measurement.into(),
            tags,
            canonical,
        })
    }

    /// Returns the measurement name.
    #[inline]
    #[must_use]
    pub fn measurement(&self) -> &str {
        &self.measurement
    }

    /// Returns the tag set (sorted by key).
    #[inline]
    #[must_use]
    pub fn tags(&self) -> &Tags {
        &self.tags
    }

    /// Returns a shared reference-counted handle to the tag set.
    ///
    /// Use this when you need cheap shared ownership (e.g., CDC events)
    /// without deep-cloning the set.
    #[inline]
    #[must_use]
    pub fn tags_arc(&self) -> &Arc<Tags> {
        &self.tags
    }

    /// Insert a tag in-place using copy-on-write.
    ///
    /// Only clones the inner `Vec` if another `Arc` handle exists;
    /// otherwise the insertion happens without allocation.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaError`] if the tag key or value is invalid.
    pub fn inject_tag(
        &mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<(), SchemaError> {
        let key = key.into();
        let value = value.into();
        Self::validate_name(&key, "tag key")?;
        Self::validate_name(&value, "tag value")?;
        if value.contains('=') {
            return Err(SchemaError::InvalidCharacter {
                label: "tag value".to_string(),
                ch: '=',
                value: value.clone(),
            });
        }
        let tags = Arc::make_mut(&mut self.tags);
        match tags.binary_search_by(|(k, _)| k.as_ref().cmp(&key)) {
            Ok(idx) => {
                if let Some(entry) = tags.get_mut(idx) {
                    entry.1 = Arc::from(value.as_str());
                }
            }
            Err(idx) => {
                if tags.len() >= MAX_TAGS_PER_SERIES {
                    return Err(SchemaError::TooManyTags {
                        count: tags.len() + 1,
                        max: MAX_TAGS_PER_SERIES,
                    });
                }
                tags.insert(idx, (Arc::from(key.as_str()), Arc::from(value.as_str())));
            }
        }
        // Recompute the pre-computed canonical form since tags changed.
        self.canonical = Self::compute_canonical(&self.measurement, &self.tags);
        Ok(())
    }

    /// Returns the value of a specific tag key via binary search.
    #[inline]
    #[must_use]
    pub fn tag(&self, key: &str) -> Option<&str> {
        sorted_vec_get(&self.tags, key).map(std::convert::AsRef::as_ref)
    }

    /// Returns an iterator over tag keys.
    #[inline]
    pub fn tag_keys(&self) -> impl Iterator<Item = &str> {
        self.tags.iter().map(|(k, _)| k.as_ref())
    }

    /// Compute a deterministic 64-bit hash of this series key.
    ///
    /// Uses FNV-1a on the canonical form: `measurement\0tag1=v1\0tag2=v2`.
    #[must_use]
    pub fn hash_fnv(&self) -> u64 {
        use fnv::FnvHasher;
        use std::hash::Hasher;

        let mut hasher = FnvHasher::default();
        hasher.write(self.measurement.as_bytes());
        for (key, value) in self.tags.iter() {
            // Must use the same reserved separators as `compute_canonical`.
            // Hashing with `=` while `=` is legal inside a tag value made the
            // byte stream ambiguous, so `{a: "b=c"}` and `{"a=b": "c"}` —
            // distinct series with distinct canonical forms — hashed equal.
            hasher.write_u8(TAG_SEPARATOR as u8);
            hasher.write(key.as_bytes());
            hasher.write_u8(KV_SEPARATOR as u8);
            hasher.write(value.as_bytes());
        }
        hasher.finish()
    }

    /// Returns the canonical string form:
    /// `measurement\0tag1\x01v1\0tag2\x01v2`.
    ///
    /// [`TAG_SEPARATOR`] (`\0`) separates pairs and [`KV_SEPARATOR`]
    /// (`\x01`) separates a key from its value. Both are rejected by
    /// [`Self::validate_name`] in measurement names, tag keys and tag values,
    /// which makes the encoding injective — the property that matters for
    /// hashing, tombstone sets and WAL encoding. Using a reserved control
    /// character rather than `=` is what lets a tag value contain `=`.
    ///
    /// The canonical form is pre-computed in the constructor
    /// and stored as `Arc<str>`. This call is a simple field access with
    /// no allocation or synchronization overhead.
    #[inline]
    #[must_use]
    pub fn canonical_form(&self) -> &str {
        &self.canonical
    }

    /// Split a canonical form back into its measurement and tag pairs.
    ///
    /// The exact inverse of [`canonical_form`](Self::canonical_form): both
    /// separators are reserved, so splitting on them cannot cut a name.
    /// Borrows from `canonical`; allocates nothing.
    ///
    /// ```
    /// use chronix_core::SeriesKey;
    /// let tags = [("meter".to_string(), "main".to_string())].into();
    /// let key = SeriesKey::new("power", tags)?;
    /// let (measurement, mut tags) = SeriesKey::canonical_parts(key.canonical_form());
    /// assert_eq!(measurement, "power");
    /// assert_eq!(tags.next(), Some(("meter", "main")));
    /// # Ok::<(), chronix_core::SchemaError>(())
    /// ```
    pub fn canonical_parts(canonical: &str) -> (&str, impl Iterator<Item = (&str, &str)>) {
        let mut parts = canonical.split(TAG_SEPARATOR);
        let measurement = parts.next().unwrap_or_default();
        (
            measurement,
            parts.filter_map(|pair| pair.split_once(KV_SEPARATOR)),
        )
    }

    /// Validate a name (measurement or tag key/value) against naming rules.
    ///
    /// Rejects empty names, names exceeding [`MAX_NAME_LENGTH`], and names
    /// containing null bytes.
    /// # Errors
    ///
    /// Returns [`SchemaError`] when the name is empty, too long, contains a
    /// NUL byte, or is not valid UTF-8 for the given label.
    pub fn validate_name(name: &str, label: &str) -> Result<(), SchemaError> {
        if name.is_empty() {
            return Err(SchemaError::EmptyName {
                label: label.to_string(),
            });
        }
        if name.len() > MAX_NAME_LENGTH {
            return Err(SchemaError::NameTooLong {
                label: label.to_string(),
                length: name.len(),
                max: MAX_NAME_LENGTH,
            });
        }
        if name.contains(TAG_SEPARATOR) {
            return Err(SchemaError::NullByte {
                label: label.to_string(),
            });
        }
        if name.contains(KV_SEPARATOR) {
            return Err(SchemaError::InvalidCharacter {
                label: label.to_string(),
                ch: KV_SEPARATOR,
                value: name.to_string(),
            });
        }
        // A tag called `timestamp` collides with the storage layer's own
        // column exactly as a field of that name does. The server's
        // `__namespace__` tag is deliberately not on the list: the engine
        // injects it and every scoped read filters on it.
        if RESERVED_COLUMN_NAMES.contains(&name) {
            return Err(SchemaError::InvalidFieldValue {
                field: name.to_string(),
                reason: format!("'{name}' is a reserved column name"),
            });
        }
        Ok(())
    }
}

impl fmt::Display for SeriesKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.measurement)?;
        for (key, value) in self.tags.iter() {
            write!(f, ",{key}={value}")?;
        }
        Ok(())
    }
}

/// A tombstone: a masked `[min, max]` timestamp interval of one series.
///
/// **Every tombstone carries a time range.** There is no "delete the series
/// forever" variant: a time-series delete is a statement about data that
/// exists, not a standing order against data that does not exist yet. An
/// unranged form would mask every future write to the same series, so
/// re-provisioning a device under a previously deleted identifier would
/// discard everything it sends. `delete_series` resolves its upper bound to
/// the newest timestamp stored for that series, so later points re-create
/// it. Prometheus and InfluxDB do the same: a delete names an interval, and
/// re-ingesting *into* a deleted interval stays
/// masked until compaction materialises the delete.
///
/// **`segments` records the segments the delete was issued against** — every
/// active segment that could hold a matching row at that moment. It is not
/// consulted on the read path; it exists so that reclaiming a tombstone is a
/// provable step rather than a guess. A tombstone may be dropped exactly when
/// none of these segments is still in the catalog, because a segment leaves
/// the catalog only by being rewritten (compaction applies the tombstone) or
/// by being deleted outright (the rows are gone). The previous rule — drop the
/// tombstone once its series left `known_series` — held after a compaction of
/// *any* segment, so an unrelated compaction pass resurrected deleted rows
/// that lived in a segment it never touched.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Tombstone {
    /// Canonical series key (`measurement\0tag1\x01v1\0tag2\x01v2`).
    pub series_canonical: String,
    /// Inclusive time range that this tombstone masks.
    pub time_range: (i64, i64),
    /// Ids of the segments the tombstone applies to: those active when the
    /// delete was issued, plus every compaction output those were merged
    /// into since.
    ///
    /// This is the tombstone's *scope*, on the read path as much as for
    /// reclaiming it. A row is masked only if it comes from one of these
    /// segments, so a point written after the delete — into the memtable,
    /// hence into a newer segment — is visible at once, including a device
    /// re-provisioned under the same identifier or a backfill into the
    /// deleted interval.
    pub segments: std::collections::BTreeSet<u64>,
}

impl Tombstone {
    /// Create a tombstone masking `[min_ts, max_ts]` of `canonical`.
    #[must_use]
    pub fn ranged(canonical: impl Into<String>, min_ts: i64, max_ts: i64) -> Self {
        Self {
            series_canonical: canonical.into(),
            time_range: (min_ts, max_ts),
            segments: std::collections::BTreeSet::new(),
        }
    }

    /// Create a tombstone masking every timestamp of `canonical`.
    ///
    /// Prefer [`ranged`](Self::ranged) with a resolved upper bound wherever the
    /// newest stored timestamp is known: an open-ended tombstone also masks
    /// data written *after* the delete, which is almost never what a caller
    /// means. This constructor exists for the one case where it is — dropping
    /// a series whose segments are being removed in the same operation.
    #[must_use]
    pub fn all_time(canonical: impl Into<String>) -> Self {
        Self::ranged(canonical, i64::MIN, i64::MAX)
    }

    /// Record the segments this tombstone was issued against.
    #[must_use]
    pub fn with_segments(mut self, segments: impl IntoIterator<Item = u64>) -> Self {
        self.segments = segments.into_iter().collect();
        self
    }

    /// Check whether a (`series_canonical`, timestamp) pair is inside the
    /// tombstone's series and time range, regardless of segment.
    #[must_use]
    pub fn matches(&self, canonical: &str, timestamp: i64) -> bool {
        self.series_canonical == canonical
            && timestamp >= self.time_range.0
            && timestamp <= self.time_range.1
    }

    /// Check whether a row from `segment` at `timestamp` of `canonical` is
    /// masked by this tombstone.
    #[must_use]
    pub fn masks(&self, canonical: &str, timestamp: i64, segment: u64) -> bool {
        self.segments.contains(&segment) && self.matches(canonical, timestamp)
    }
}

/// A collection of tombstones optimized for O(1) lookup by series key.
///
/// Internally stores tombstones grouped by canonical key. During compaction,
/// each row is checked against tombstones for its series, supporting both
/// full-series and ranged deletes.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TombstoneSet {
    /// Map from `series_canonical` → list of tombstones for that series.
    inner: std::collections::HashMap<String, Vec<Tombstone>>,
}

impl TombstoneSet {
    /// Create an empty tombstone set.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: std::collections::HashMap::new(),
        }
    }

    /// Insert a tombstone, ignoring an exact duplicate.
    ///
    /// Deduplicating matters because retrying a delete is the documented
    /// response to a partial one (`segments_skipped > 0`), so the same
    /// tombstone genuinely arrives twice. A duplicate masks nothing extra and
    /// only costs memory, but it costs it permanently — a tombstone lives
    /// until compaction materialises it.
    pub fn insert(&mut self, tombstone: Tombstone) {
        let entry = self
            .inner
            .entry(tombstone.series_canonical.clone())
            .or_default();
        if !entry.contains(&tombstone) {
            entry.push(tombstone);
        }
    }

    /// Is a row of `canonical` at `timestamp`, read from `segment`, masked?
    ///
    /// This is the **only** admissible tombstone test on a read path, and
    /// it is asked of segment rows only: memtable rows were written after
    /// every tombstone that exists (a delete flushes before it scans), so
    /// they are never masked. Every read path asks this same question, so a
    /// delete of one hour of one series removes exactly that hour everywhere.
    #[must_use]
    pub fn is_tombstoned_in(&self, canonical: &str, timestamp: i64, segment: u64) -> bool {
        self.inner.get(canonical).is_some_and(|tombstones| {
            tombstones
                .iter()
                .any(|t| t.masks(canonical, timestamp, segment))
        })
    }

    /// The inclusive time ranges of `canonical` that are masked in `segment`.
    ///
    /// [`is_tombstoned_in`](Self::is_tombstoned_in) for a pass that visits a
    /// series' rows together and would otherwise look it up for each.
    #[must_use]
    pub fn masked_ranges(&self, canonical: &str, segment: u64) -> Vec<(i64, i64)> {
        self.inner
            .get(canonical)
            .map_or_else(Vec::new, |tombstones| {
                tombstones
                    .iter()
                    .filter(|t| t.segments.contains(&segment))
                    .map(|t| t.time_range)
                    .collect()
            })
    }

    /// Does any tombstone cover `(canonical, timestamp)` in any segment?
    ///
    /// For bookkeeping — deciding whether a re-materialised rollup bucket
    /// needs its own delete — never for filtering rows.
    #[must_use]
    pub fn covers(&self, canonical: &str, timestamp: i64) -> bool {
        self.inner
            .get(canonical)
            .is_some_and(|tombstones| tombstones.iter().any(|t| t.matches(canonical, timestamp)))
    }

    /// Extend the scope of every tombstone that names any of `inputs` to
    /// `output` — the segment compaction merged them into.
    ///
    /// The rows a tombstone masks move with the merge unless the merge
    /// applied it, and a tombstone recorded while a compaction was in flight
    /// was not in the snapshot the merge applied. Extending the scope keeps
    /// those rows masked and keeps the tombstone alive until the output is
    /// itself rewritten. Returns the number of tombstones extended.
    pub fn extend_to_compaction_output(&mut self, inputs: &[u64], output: u64) -> usize {
        let mut n = 0;
        for tombstone in self.inner.values_mut().flatten() {
            if inputs.iter().any(|id| tombstone.segments.contains(id))
                && tombstone.segments.insert(output)
            {
                n += 1;
            }
        }
        n
    }

    /// Iterate over every tombstone in the set.
    pub fn iter(&self) -> impl Iterator<Item = &Tombstone> {
        self.inner.values().flatten()
    }

    /// Total number of tombstones, counting each range separately.
    #[must_use]
    pub fn tombstone_count(&self) -> usize {
        self.inner.values().map(Vec::len).sum()
    }

    /// Drop every tombstone that does not satisfy `keep`.
    ///
    /// Returns the tombstones that were removed, so the caller can persist the
    /// removals rather than let memory and disk drift apart.
    pub fn retain_tombstones<F: FnMut(&Tombstone) -> bool>(
        &mut self,
        mut keep: F,
    ) -> Vec<Tombstone> {
        let mut removed = Vec::new();
        self.inner.retain(|_, tombstones| {
            tombstones.retain(|t| {
                if keep(t) {
                    true
                } else {
                    removed.push(t.clone());
                    false
                }
            });
            !tombstones.is_empty()
        });
        removed
    }

    /// Number of unique series with tombstones.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Whether the set is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Iterate over all series canonical keys.
    pub fn series_keys(&self) -> impl Iterator<Item = &str> {
        self.inner.keys().map(String::as_str)
    }

    /// Remove a series from the tombstone set. Returns true if it was present.
    pub fn remove(&mut self, canonical: &str) -> bool {
        self.inner.remove(canonical).is_some()
    }

    /// Retain only the series matching a predicate.
    pub fn retain<F: FnMut(&str) -> bool>(&mut self, mut f: F) {
        self.inner.retain(|k, _| f(k));
    }
}

/// A typed WAL record envelope.
///
/// The WAL stores opaque byte payloads; this enum is the discriminator replay
/// reads them back through.
///
/// Deletes have no WAL entry: their tombstones are fsynced to the catalog
/// manifest before the delete returns, and the manifest is never truncated by
/// a flush, so a second record would only add an fsync per delete.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum WalEntry {
    /// A data-point write.
    Write {
        /// The point to insert.
        point: Point,
    },
    /// The encrypted column values of the record's `Write` entries, sealed
    /// per key. Always the record's last entry; the `Write` entries before
    /// it carry those points without their encrypted values.
    Sealed {
        /// One section per key.
        sections: Vec<SealedSection>,
    },
}

/// One key's share of a sealed WAL record: AES-256-GCM over the values of
/// every column that key protects, opaque here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealedSection {
    /// The key the section is sealed under.
    pub key_id: String,
    /// `[nonce 12][ciphertext][tag 16]`.
    pub sealed: Vec<u8>,
}

/// Lifecycle state for a segment file.
///
/// Tracks whether a segment is actively serving queries, or has been soft-deleted and is waiting for garbage collection.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum SegmentState {
    /// Active — serving reads and writes.
    #[default]
    Active,
    /// Soft-deleted — queued for garbage collection.
    SoftDeleted {
        /// When the segment was marked for deletion (millis since epoch).
        deleted_at_ms: u64,
    },
}

impl std::fmt::Display for SegmentState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Active => write!(f, "Active"),
            Self::SoftDeleted { deleted_at_ms } => {
                write!(f, "SoftDeleted(at={deleted_at_ms})")
            }
        }
    }
}

/// A single time-series data point.
///
/// Combines a [`SeriesKey`] (measurement + tags), a timestamp, and one or more
/// typed field values. Fields are stored as a sorted `Vec<(Arc<str>, FieldValue)>`
/// for allocation efficiency and cache-friendly access.
///
/// Fields are private to ensure invariants (at least one field, valid field
/// names) are maintained — use [`Point::new()`] to construct.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Point {
    series_key: SeriesKey,
    #[serde(
        serialize_with = "serialize_fields",
        deserialize_with = "deserialize_fields"
    )]
    fields: Fields,
    timestamp: Timestamp,
}

impl Point {
    /// Create a new point with validation.
    ///
    /// Accepts a `BTreeMap` for ergonomic construction; internally converts
    /// to a sorted `Vec` for cache-friendly storage.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaError`] if the series key is invalid or fields are empty.
    pub fn new(
        series_key: SeriesKey,
        fields: BTreeMap<String, FieldValue>,
        timestamp: Timestamp,
    ) -> Result<Self, SchemaError> {
        if fields.is_empty() {
            return Err(SchemaError::EmptyFields);
        }
        // Reject points with too many fields.
        if fields.len() > MAX_FIELDS_PER_POINT {
            return Err(SchemaError::TooManyFields {
                count: fields.len(),
                max: MAX_FIELDS_PER_POINT,
            });
        }
        for (key, value) in &fields {
            // The start timestamp travels as the engine-owned `_start`
            // entry, so that every path that rebuilds a point from stored
            // rows (flush, compaction, rollup output) carries it without a
            // second constructor. It is accepted here only in the shape the
            // engine writes: an `Int64` no later than the sample.
            if key == START_COLUMN {
                Self::validate_start(value, timestamp)?;
                continue;
            }
            SeriesKey::validate_name(key, "field name")?;

            // The columns the storage and query layers own. A field named
            // `timestamp` produced *two* `timestamp` columns in the
            // memtable batch: the segment writer skipped one silently, the
            // SQL layer renamed both to `_time` and kept whichever came
            // last, so `SELECT _time` returned the field's values and
            // `SELECT timestamp` returned nulls. Reserving the names is the
            // only way to make that unrepresentable.
            if RESERVED_COLUMN_NAMES.contains(&key.as_str()) {
                return Err(SchemaError::InvalidFieldValue {
                    field: key.clone(),
                    reason: format!(
                        "'{key}' is a reserved column name and cannot be used as a field"
                    ),
                });
            }

            // Reject non-finite f64 values (NaN, Infinity).
            // NaN breaks dedup (NaN ≠ NaN), sorting, and equality checks.
            if let FieldValue::F64(v) = value
                && !v.is_finite()
            {
                return Err(SchemaError::InvalidFieldValue {
                    field: key.clone(),
                    reason: format!("non-finite f64 value: {v}"),
                });
            }

            // Refuse a malformed histogram here, where the value enters.
            //
            // Every other check in this loop exists because the bad value
            // would produce a *wrong answer* rather than an error — a NaN
            // breaks dedup, an oversized string cannot be encoded. A
            // histogram with unsorted buckets is the same shape: it
            // interpolates to a quantile that is plausible and wrong, and
            // nothing downstream would notice. Read time is too late,
            // because by then the bytes are durable.
            if let FieldValue::Histogram(h) = value
                && let Err(e) = h.validate()
            {
                return Err(SchemaError::InvalidFieldValue {
                    field: key.clone(),
                    reason: e.to_string(),
                });
            }

            // Reject oversized string field values.
            if let FieldValue::String(s) = value
                && s.len() > MAX_STRING_FIELD_LENGTH
            {
                return Err(SchemaError::InvalidFieldValue {
                    field: key.clone(),
                    reason: format!(
                        "string value too long: {} bytes (max {})",
                        s.len(),
                        MAX_STRING_FIELD_LENGTH,
                    ),
                });
            }
        }
        // A start timestamp is not a value: a point must carry at least one
        // field besides it.
        if fields.len() == 1 && fields.contains_key(START_COLUMN) {
            return Err(SchemaError::EmptyFields);
        }
        // BTreeMap iterates in sorted order, so the resulting Vec is sorted.
        let sorted_fields: Fields = fields
            .into_iter()
            .map(|(k, v)| (Arc::from(k.as_str()), v))
            .collect();
        Ok(Self {
            series_key,
            fields: sorted_fields,
            timestamp,
        })
    }

    /// Rebuild a point from parts that were a valid point before: the
    /// memtable stores a point's series key and fields apart.
    #[doc(hidden)]
    #[must_use]
    pub fn from_stored(series_key: SeriesKey, fields: Fields, timestamp: Timestamp) -> Self {
        debug_assert!(fields.is_sorted_by(|a, b| a.0 < b.0));
        Self {
            series_key,
            fields,
            timestamp,
        }
    }

    /// Returns the series key for this point.
    #[inline]
    #[must_use]
    pub fn series_key(&self) -> &SeriesKey {
        &self.series_key
    }

    /// Returns the field values as a sorted slice.
    #[inline]
    #[must_use]
    pub fn fields(&self) -> &Fields {
        &self.fields
    }

    /// Look up a field value by key using binary search.
    #[inline]
    #[must_use]
    pub fn field(&self, key: &str) -> Option<&FieldValue> {
        sorted_vec_get(&self.fields, key)
    }

    /// Returns an iterator over field keys.
    #[inline]
    pub fn field_keys(&self) -> impl Iterator<Item = &str> {
        self.fields.iter().map(|(k, _)| k.as_ref())
    }

    /// Replace an existing field's value in place, returning `false` when
    /// the field is not present.
    ///
    /// The field set is fixed at construction, so this cannot change the
    /// sort order or the point's validity — it exists for the one caller
    /// that rewrites a value without rewriting the point: rescaling a
    /// decimal to its column's declared scale on the write path.
    pub fn set_field(&mut self, key: &str, value: FieldValue) -> bool {
        match self.fields.binary_search_by(|(k, _)| k.as_ref().cmp(key)) {
            Ok(idx) => {
                self.fields[idx].1 = value;
                true
            }
            Err(_) => false,
        }
    }

    /// Returns the timestamp.
    #[inline]
    #[must_use]
    pub fn timestamp(&self) -> Timestamp {
        self.timestamp
    }

    /// Attach the time the producing series started counting
    /// ([`START_COLUMN`]), in nanoseconds since the epoch.
    ///
    /// # Errors
    ///
    /// [`SchemaError::StartAfterSample`] if `start` is later than the
    /// sample's own timestamp — a series cannot have started after it was
    /// observed.
    pub fn with_start_timestamp(mut self, start: Timestamp) -> Result<Self, SchemaError> {
        let value = FieldValue::I64(start);
        Self::validate_start(&value, self.timestamp)?;
        match self
            .fields
            .binary_search_by(|(k, _)| k.as_ref().cmp(START_COLUMN))
        {
            Ok(idx) => self.fields[idx].1 = value,
            Err(idx) => self.fields.insert(idx, (Arc::from(START_COLUMN), value)),
        }
        Ok(self)
    }

    /// The time the producing series started counting, if one is known.
    #[inline]
    #[must_use]
    pub fn start_timestamp(&self) -> Option<Timestamp> {
        match self.field(START_COLUMN) {
            Some(FieldValue::I64(v)) => Some(*v),
            _ => None,
        }
    }

    /// Remove and return the fields `take` selects.
    ///
    /// For the WAL's sealing path only: the remainder may have no field left
    /// (every value encrypted), which is not a valid point on its own and
    /// becomes one again when [`put_field`](Self::put_field) restores them
    /// on replay.
    #[doc(hidden)]
    pub fn take_fields(&mut self, take: impl Fn(&str) -> bool) -> Vec<(String, FieldValue)> {
        let mut taken = Vec::new();
        self.fields.retain(|(k, v)| {
            if take(k) {
                taken.push((k.to_string(), v.clone()));
                false
            } else {
                true
            }
        });
        taken
    }

    /// Restore a field [`take_fields`](Self::take_fields) removed.
    #[doc(hidden)]
    pub fn put_field(&mut self, key: &str, value: FieldValue) {
        match self.fields.binary_search_by(|(k, _)| k.as_ref().cmp(key)) {
            Ok(idx) => self.fields[idx].1 = value,
            Err(idx) => self.fields.insert(idx, (Arc::from(key), value)),
        }
    }

    /// The point's value fields — every field except the engine-owned
    /// [`START_COLUMN`].
    pub fn value_fields(&self) -> impl Iterator<Item = (&str, &FieldValue)> {
        self.fields
            .iter()
            .filter(|(k, _)| k.as_ref() != START_COLUMN)
            .map(|(k, v)| (k.as_ref(), v))
    }

    fn validate_start(value: &FieldValue, timestamp: Timestamp) -> Result<(), SchemaError> {
        match value {
            FieldValue::I64(start) if *start <= timestamp => Ok(()),
            FieldValue::I64(start) => Err(SchemaError::StartAfterSample {
                start: *start,
                timestamp,
            }),
            other => Err(SchemaError::InvalidFieldValue {
                field: START_COLUMN.to_string(),
                reason: format!(
                    "the start timestamp is an Int64 of nanoseconds, not {}",
                    crate::schema::ColumnType::from_field_value(other)
                ),
            }),
        }
    }
    // ── Delegation from SeriesKey ─────────────────────────────────────
    // These convenience methods delegate to the inner `SeriesKey` so
    // callers can write `point.tag("host")` instead of
    // `point.series_key().tag("host")`.

    /// Returns the measurement name (delegates to [`SeriesKey::measurement`]).
    #[inline]
    #[must_use]
    pub fn measurement(&self) -> &str {
        self.series_key.measurement()
    }

    /// Returns the tag set (delegates to [`SeriesKey::tags`]).
    #[inline]
    #[must_use]
    pub fn tags(&self) -> &Tags {
        self.series_key.tags()
    }

    /// Look up a tag value by key (delegates to [`SeriesKey::tag`]).
    #[inline]
    #[must_use]
    pub fn tag(&self, key: &str) -> Option<&str> {
        self.series_key.tag(key)
    }

    /// Iterator over tag keys (delegates to [`SeriesKey::tag_keys`]).
    #[inline]
    pub fn tag_keys(&self) -> impl Iterator<Item = &str> {
        self.series_key.tag_keys()
    }

    /// Inject a tag into this point's series key.
    ///
    /// Inject a tag into this point's series key using copy-on-write.
    ///
    /// Delegates to [`SeriesKey::inject_tag`] which uses `Arc::make_mut`
    /// to avoid unnecessary deep clones.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaError`] if the tag name is invalid.
    pub fn inject_tag(
        &mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<(), SchemaError> {
        self.series_key.inject_tag(key, value)
    }
}

impl fmt::Display for Point {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.series_key)?;
        let mut first = true;
        for (key, value) in &self.fields {
            if first {
                write!(f, " ")?;
                first = false;
            } else {
                write!(f, ",")?;
            }
            write!(f, "{key}={value}")?;
        }
        write!(f, " {}", self.timestamp)
    }
}

#[cfg(test)]
mod tests {
    /// The time column's name is written **once**.
    ///
    /// It was three names spelled as literals at roughly a hundred and eighty
    /// sites, and the cost was not internal: a reader who called the schema
    /// endpoint and then wrote `SELECT timestamp` got a planning error. A
    /// literal creeping back in is how that returns, so the scan is the guard.
    ///
    /// A `"timestamp"` literal is still legitimate as a *role* value
    /// (`role=timestamp` in Arrow field metadata), as a column **type** name,
    /// and as the `timestamp` field of a point in a JSON or protobuf payload —
    /// so the check is for the two names the engine abandoned appearing where
    /// a *column* is named.
    #[test]
    #[cfg_attr(miri, ignore = "reaches the filesystem")]
    fn the_time_column_is_named_in_exactly_one_place() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..");
        // Contexts in which a bare string is a column name.
        let column_shapes = [
            "column_by_name(\"",
            "index_of(\"",
            "Field::new(\"",
            "column_with_name(\"",
        ];
        let mut offenders = Vec::new();
        let mut stack = vec![root.join("crates")];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if path.file_name().is_some_and(|n| n == "target") {
                        continue;
                    }
                    stack.push(path);
                    continue;
                }
                if path.extension().is_none_or(|e| e != "rs") {
                    continue;
                }
                let Ok(text) = std::fs::read_to_string(&path) else {
                    continue;
                };
                for (n, line) in text.lines().enumerate() {
                    for shape in column_shapes {
                        for name in ["timestamp", "time", "_time"] {
                            if line.contains(&format!("{shape}{name}\"")) {
                                offenders.push(format!(
                                    "{}:{}: {}",
                                    path.display(),
                                    n + 1,
                                    line.trim()
                                ));
                            }
                        }
                    }
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "the time column must be named with `chronix_core::TIME_COLUMN`, \
             not a literal:\n  {}",
            offenders.join("\n  ")
        );
    }

    use super::*;

    fn make_tags(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn field_value_type_name() {
        assert_eq!(FieldValue::F64(1.0).type_name(), "f64");
        assert_eq!(FieldValue::I64(1).type_name(), "i64");
        assert_eq!(FieldValue::U64(1).type_name(), "u64");
        assert_eq!(FieldValue::Bool(true).type_name(), "bool");
        assert_eq!(FieldValue::String("x".into()).type_name(), "string");
    }

    #[test]
    fn field_value_same_type() {
        assert!(FieldValue::F64(1.0).same_type_as(&FieldValue::F64(2.0)));
        assert!(!FieldValue::F64(1.0).same_type_as(&FieldValue::I64(1)));
    }

    #[test]
    fn field_value_display() {
        assert_eq!(format!("{}", FieldValue::F64(72.5)), "72.5");
        assert_eq!(format!("{}", FieldValue::I64(42)), "42i");
        assert_eq!(format!("{}", FieldValue::U64(99)), "99u");
        assert_eq!(format!("{}", FieldValue::Bool(true)), "true");
        assert_eq!(format!("{}", FieldValue::String("hi".into())), "\"hi\"");
    }

    #[test]
    fn field_value_serde_roundtrip() {
        let values = vec![
            FieldValue::F64(72.5),
            FieldValue::I64(-42),
            FieldValue::U64(u64::MAX),
            FieldValue::Bool(false),
            FieldValue::String("hello world".into()),
        ];
        for v in &values {
            let json = serde_json::to_string(v).unwrap();
            let back: FieldValue = serde_json::from_str(&json).unwrap();
            assert_eq!(v, &back);
        }
    }

    #[test]
    fn series_key_valid() {
        let key = SeriesKey::new("cpu_usage", make_tags(&[("host", "srv1"), ("dc", "eu")]));
        assert!(key.is_ok());
        let key = key.unwrap();
        assert_eq!(key.measurement(), "cpu_usage");
        assert_eq!(key.tag("host"), Some("srv1"));
        assert_eq!(key.tag("dc"), Some("eu"));
        assert_eq!(key.tag("missing"), None);
    }

    #[test]
    fn series_key_empty_measurement() {
        let r = SeriesKey::new("", BTreeMap::new());
        assert!(matches!(r, Err(SchemaError::EmptyName { .. })));
    }

    #[test]
    fn series_key_measurement_too_long() {
        let long = "x".repeat(MAX_NAME_LENGTH + 1);
        let r = SeriesKey::new(long, BTreeMap::new());
        assert!(matches!(r, Err(SchemaError::NameTooLong { .. })));
    }

    #[test]
    fn series_key_null_byte_in_measurement() {
        let r = SeriesKey::new("cpu\0usage", BTreeMap::new());
        assert!(matches!(r, Err(SchemaError::NullByte { .. })));
    }

    /// Tag values may contain `=` — InfluxDB Line Protocol permits it
    /// (escaped) and real tags carry it. The canonical form stays injective
    /// because it separates with reserved control characters instead.
    #[test]
    fn tag_values_may_contain_equals() {
        let key = SeriesKey::new(
            "http",
            BTreeMap::from([("url".to_string(), "/s?q=1&n=2".to_string())]),
        )
        .expect("'=' in a tag value must be accepted");
        assert_eq!(key.tag("url"), Some("/s?q=1&n=2"));
    }

    /// The canonical form must be injective: no two distinct tag sets may
    /// produce the same string.
    #[test]
    fn canonical_form_is_injective_across_equals_placements() {
        let a = SeriesKey::new("m", BTreeMap::from([("a".to_string(), "b=c".to_string())]))
            .expect("valid");
        let b = SeriesKey::new("m", BTreeMap::from([("a=b".to_string(), "c".to_string())]))
            .expect("valid");
        assert_ne!(
            a.canonical_form(),
            b.canonical_form(),
            "distinct tag sets collided in the canonical form"
        );
        assert_ne!(a.hash_fnv(), b.hash_fnv());
    }

    /// Both separators are reserved and must be rejected in user data.
    /// The engine's own column names are unusable as fields or tags: a field
    /// named `timestamp` would produce two `timestamp` columns in one batch.
    #[test]
    fn reserved_column_names_are_rejected() {
        for name in RESERVED_COLUMN_NAMES {
            let key = SeriesKey::new("m", BTreeMap::new()).unwrap();
            let fields: BTreeMap<String, FieldValue> =
                [((*name).to_string(), FieldValue::F64(1.0))].into();
            assert!(
                Point::new(key, fields, 0).is_err(),
                "a field named {name} must be refused"
            );

            let tags: BTreeMap<String, String> = [((*name).to_string(), "x".to_string())].into();
            assert!(
                SeriesKey::new("m", tags).is_err(),
                "a tag named {name} must be refused"
            );
        }
        // The namespace tag the server injects stays legal.
        let tags: BTreeMap<String, String> =
            [(NAMESPACE_TAG.to_string(), "tenant-a".to_string())].into();
        assert!(SeriesKey::new("m", tags).is_ok());
    }

    #[test]
    fn reserved_separators_are_rejected() {
        for bad in ["a\0b", "a\x01b"] {
            assert!(
                SeriesKey::new("m", BTreeMap::from([("k".to_string(), bad.to_string())])).is_err(),
                "reserved separator accepted in tag value: {bad:?}"
            );
            assert!(
                SeriesKey::new("m", BTreeMap::from([(bad.to_string(), "v".to_string())])).is_err(),
                "reserved separator accepted in tag key: {bad:?}"
            );
            assert!(
                SeriesKey::new(bad, BTreeMap::new()).is_err(),
                "reserved separator accepted in measurement: {bad:?}"
            );
        }
    }

    #[test]
    fn series_key_tag_key_too_long() {
        let long_key = "k".repeat(MAX_NAME_LENGTH + 1);
        let r = SeriesKey::new("cpu", make_tags(&[(&long_key, "v")]));
        assert!(matches!(r, Err(SchemaError::NameTooLong { .. })));
    }

    #[test]
    fn series_key_tag_value_too_long() {
        let long_val = "v".repeat(MAX_NAME_LENGTH + 1);
        let r = SeriesKey::new("cpu", make_tags(&[("k", &long_val)]));
        assert!(matches!(r, Err(SchemaError::NameTooLong { .. })));
    }

    #[test]
    fn series_key_too_many_tags() {
        let tags: BTreeMap<String, String> = (0..=MAX_TAGS_PER_SERIES)
            .map(|i| (format!("key{i}"), format!("val{i}")))
            .collect();
        let r = SeriesKey::new("cpu", tags);
        assert!(matches!(r, Err(SchemaError::TooManyTags { .. })));
    }

    #[test]
    fn series_key_max_tags_ok() {
        let tags: BTreeMap<String, String> = (0..MAX_TAGS_PER_SERIES)
            .map(|i| (format!("key{i:02}"), format!("val{i}")))
            .collect();
        assert!(SeriesKey::new("cpu", tags).is_ok());
    }

    #[test]
    fn series_key_hash_deterministic() {
        let key1 = SeriesKey::new("cpu", make_tags(&[("host", "srv1"), ("dc", "eu")])).unwrap();
        let key2 = SeriesKey::new("cpu", make_tags(&[("dc", "eu"), ("host", "srv1")])).unwrap();
        // BTreeMap sorts by key, so order shouldn't matter
        assert_eq!(key1.hash_fnv(), key2.hash_fnv());
    }

    #[test]
    fn series_key_hash_different_for_different_keys() {
        let key1 = SeriesKey::new("cpu", make_tags(&[("host", "srv1")])).unwrap();
        let key2 = SeriesKey::new("cpu", make_tags(&[("host", "srv2")])).unwrap();
        assert_ne!(key1.hash_fnv(), key2.hash_fnv());
    }

    #[test]
    fn series_key_canonical_form() {
        let key = SeriesKey::new("cpu", make_tags(&[("dc", "eu"), ("host", "srv1")])).unwrap();
        assert_eq!(key.canonical_form(), "cpu\0dc\x01eu\0host\x01srv1");
    }

    #[test]
    fn series_key_display() {
        let key = SeriesKey::new("cpu", make_tags(&[("dc", "eu"), ("host", "srv1")])).unwrap();
        assert_eq!(format!("{key}"), "cpu,dc=eu,host=srv1");
    }

    #[test]
    fn series_key_serde_roundtrip() {
        let key = SeriesKey::new("cpu", make_tags(&[("host", "srv1")])).unwrap();
        let json = serde_json::to_string(&key).unwrap();
        let back: SeriesKey = serde_json::from_str(&json).unwrap();
        assert_eq!(key, back);
    }

    #[test]
    fn segment_id_display() {
        assert_eq!(format!("{}", SegmentId(42)), "seg-42");
    }

    #[test]
    fn shard_id_from_timestamp() {
        let duration = Duration::from_secs(3600);
        let ns_per_hour = 3_600_000_000_000_i64;

        // Exact boundary
        let shard = ShardId::from_timestamp(0, duration);
        assert_eq!(shard, ShardId(0));

        // Mid-shard
        let shard = ShardId::from_timestamp(ns_per_hour / 2, duration);
        assert_eq!(shard, ShardId(0));

        // Next shard
        let shard = ShardId::from_timestamp(ns_per_hour, duration);
        assert_eq!(shard, ShardId(1));

        // Negative timestamp
        let shard = ShardId::from_timestamp(-1, duration);
        assert_eq!(shard, ShardId(-1));
    }

    #[test]
    fn shard_id_start_end_timestamps() {
        let duration = Duration::from_secs(3600);
        let ns_per_hour = 3_600_000_000_000_i64;

        let shard = ShardId(2);
        assert_eq!(shard.start_timestamp(duration), 2 * ns_per_hour);
        assert_eq!(shard.end_timestamp(duration), 3 * ns_per_hour);
    }

    #[test]
    fn point_valid() {
        let key = SeriesKey::new("cpu", make_tags(&[("host", "srv1")])).unwrap();
        let mut fields = BTreeMap::new();
        fields.insert("value".to_string(), FieldValue::F64(72.5));
        let point = Point::new(key, fields, 1_000_000_000);
        assert!(point.is_ok());
    }

    #[test]
    fn point_empty_fields() {
        let key = SeriesKey::new("cpu", BTreeMap::new()).unwrap();
        let r = Point::new(key, BTreeMap::new(), 0);
        assert!(matches!(r, Err(SchemaError::EmptyFields)));
    }

    #[test]
    fn point_display() {
        let key = SeriesKey::new("cpu", make_tags(&[("host", "srv1")])).unwrap();
        let mut fields = BTreeMap::new();
        fields.insert("value".to_string(), FieldValue::F64(72.5));
        fields.insert("cores".to_string(), FieldValue::I64(8));
        let point = Point::new(key, fields, 1_000_000_000).unwrap();
        assert_eq!(
            format!("{point}"),
            "cpu,host=srv1 cores=8i,value=72.5 1000000000"
        );
    }

    #[test]
    fn point_serde_roundtrip() {
        let key = SeriesKey::new("cpu", make_tags(&[("host", "srv1")])).unwrap();
        let mut fields = BTreeMap::new();
        fields.insert("value".to_string(), FieldValue::F64(72.5));
        let point = Point::new(key, fields, 1_000_000_000).unwrap();
        let json = serde_json::to_string(&point).unwrap();
        let back: Point = serde_json::from_str(&json).unwrap();
        assert_eq!(point, back);
    }

    #[test]
    fn point_accessors() {
        let key = SeriesKey::new("cpu", make_tags(&[("host", "srv1")])).unwrap();
        let mut fields = BTreeMap::new();
        fields.insert("value".to_string(), FieldValue::F64(72.5));
        let point = Point::new(key.clone(), fields, 42).unwrap();
        assert_eq!(point.series_key(), &key);
        assert_eq!(point.field("value"), Some(&FieldValue::F64(72.5)));
        assert_eq!(point.fields().len(), 1);
        assert_eq!(point.timestamp(), 42);
    }

    #[test]
    fn point_field_name_with_null_byte() {
        let key = SeriesKey::new("cpu", BTreeMap::new()).unwrap();
        let mut fields = BTreeMap::new();
        fields.insert("val\0ue".to_string(), FieldValue::F64(1.0));
        let r = Point::new(key, fields, 0);
        assert!(matches!(r, Err(SchemaError::NullByte { .. })));
    }

    #[test]
    fn shard_id_display() {
        assert_eq!(format!("{}", ShardId(7)), "shard-7");
        assert_eq!(format!("{}", ShardId(-3)), "shard--3");
    }

    #[test]
    fn segment_id_serde_roundtrip() {
        let id = SegmentId(42);
        let json = serde_json::to_string(&id).unwrap();
        let back: SegmentId = serde_json::from_str(&json).unwrap();
        assert_eq!(id, back);
    }

    #[test]
    fn series_key_null_byte_in_tag_key() {
        let tags = make_tags(&[("ho\0st", "srv1")]);
        let r = SeriesKey::new("cpu", tags);
        assert!(matches!(r, Err(SchemaError::NullByte { .. })));
    }

    #[test]
    fn series_key_null_byte_in_tag_value() {
        let tags = make_tags(&[("host", "srv\x001")]);
        let r = SeriesKey::new("cpu", tags);
        assert!(matches!(r, Err(SchemaError::NullByte { .. })));
    }
}

/// Not built under Miri: a property test is hundreds of interpreted cases per
/// run, and Miri is three orders of magnitude slower than native. The unit
/// tests above are what Miri is there to check for undefined behaviour.
#[cfg(all(test, not(miri)))]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    fn valid_name_strategy() -> impl Strategy<Value = String> {
        "[a-zA-Z_][a-zA-Z0-9_]{0,63}".prop_map(String::from)
    }

    fn tag_map_strategy() -> impl Strategy<Value = BTreeMap<String, String>> {
        proptest::collection::btree_map(valid_name_strategy(), valid_name_strategy(), 0..16)
    }

    proptest! {
        #[test]
        fn series_key_valid_names_always_accepted(
            measurement in valid_name_strategy(),
            tags in tag_map_strategy(),
        ) {
            let result = SeriesKey::new(measurement, tags);
            prop_assert!(result.is_ok());
        }

        #[test]
        fn series_key_hash_is_deterministic(
            measurement in valid_name_strategy(),
            tags in tag_map_strategy(),
        ) {
            let key1 = SeriesKey::new(measurement.clone(), tags.clone()).unwrap();
            let key2 = SeriesKey::new(measurement, tags).unwrap();
            prop_assert_eq!(key1.hash_fnv(), key2.hash_fnv());
        }

        #[test]
        fn shard_id_contains_timestamp(
            ts in -1_000_000_000_000_000_000i64..1_000_000_000_000_000_000i64,
            shard_secs in 1u64..86400u64,
        ) {
            let duration = Duration::from_secs(shard_secs);
            let shard = ShardId::from_timestamp(ts, duration);
            let start = shard.start_timestamp(duration);
            let end = shard.end_timestamp(duration);
            prop_assert!(ts >= start, "ts={ts} < start={start}");
            prop_assert!(ts < end, "ts={ts} >= end={end}");
        }

        #[test]
        fn field_value_serde_roundtrip(v in prop_oneof![
            any::<f64>().prop_filter("finite", |f| f.is_finite()).prop_map(FieldValue::F64),
            any::<i64>().prop_map(FieldValue::I64),
            any::<u64>().prop_map(FieldValue::U64),
            any::<bool>().prop_map(FieldValue::Bool),
            "[a-zA-Z0-9 ]{0,100}".prop_map(FieldValue::String),
        ]) {
            let json = serde_json::to_string(&v).unwrap();
            let back: FieldValue = serde_json::from_str(&json).unwrap();
            if let (FieldValue::F64(a), FieldValue::F64(b)) = (&v, &back) {
                // JSON (RFC 7159) represents f64 in decimal. Round-trip may
                // introduce up to 1 ULP of error.  We tolerate a relative
                // difference of 2^-50 ≈ 8.9e-16, which is just above the
                // theoretical limit of 2^-52 and accommodates decimal
                // round-trip drift at any magnitude.
                let rel_tol: f64 = 2.0_f64.powi(-50);
                let diff = (a - b).abs();
                let mag = a.abs().max(b.abs()).max(f64::MIN_POSITIVE);
                prop_assert!(
                    diff <= rel_tol * mag,
                    "f64 mismatch: {a} vs {b} (rel err {:.2e})",
                    diff / mag,
                );
            } else { prop_assert_eq!(&v, &back) }
        }
    }

    #[test]
    fn wal_entry_write_roundtrip() {
        let key = SeriesKey::new("cpu", BTreeMap::from([("host".into(), "srv-1".into())])).unwrap();
        let fields = BTreeMap::from([("value".to_string(), FieldValue::F64(42.5))]);
        let point = Point::new(key, fields, 1_000_000_000).unwrap();
        let entry = WalEntry::Write {
            point: point.clone(),
        };

        let json = serde_json::to_vec(&entry).unwrap();
        let back: WalEntry = serde_json::from_slice(&json).unwrap();
        assert_eq!(entry, back);
    }

    #[test]
    fn a_ranged_tombstone_masks_only_its_range() {
        let t = Tombstone::ranged("cpu\0host=a", 100, 200);
        assert!(!t.matches("cpu\0host=a", 99));
        assert!(t.matches("cpu\0host=a", 100));
        assert!(t.matches("cpu\0host=a", 200));
        assert!(!t.matches("cpu\0host=a", 201));
        assert!(
            !t.matches("cpu\0host=b", 150),
            "a different series is untouched"
        );
    }

    #[test]
    fn inserting_the_same_tombstone_twice_stores_it_once() {
        // Retrying a partial delete is the documented recovery, so the same
        // tombstone really does arrive twice.
        let mut set = TombstoneSet::new();
        let t = Tombstone::ranged("cpu\0host=a", 0, 10).with_segments([1, 2]);
        set.insert(t.clone());
        set.insert(t);
        assert_eq!(set.tombstone_count(), 1);

        // A different range for the same series is not a duplicate.
        set.insert(Tombstone::ranged("cpu\0host=a", 20, 30).with_segments([1, 2]));
        assert_eq!(set.tombstone_count(), 2);
    }

    #[test]
    fn tombstone_set_reports_removals_so_they_can_be_persisted() {
        let mut set = TombstoneSet::new();
        set.insert(Tombstone::ranged("cpu\0host=a", 0, 10).with_segments([1]));
        set.insert(Tombstone::ranged("cpu\0host=a", 20, 30).with_segments([2]));
        set.insert(Tombstone::ranged("cpu\0host=b", 0, 10).with_segments([1]));
        assert_eq!(set.tombstone_count(), 3);

        // Keep only tombstones whose segment 2 is still live.
        let removed = set.retain_tombstones(|t| t.segments.contains(&2));
        assert_eq!(removed.len(), 2);
        assert_eq!(set.tombstone_count(), 1);
        assert!(
            set.iter().all(|t| t.series_canonical != "cpu\0host=b"),
            "empty series entries are dropped"
        );
        // The survivor was issued against segment 2 and masks rows from it.
        assert!(set.is_tombstoned_in("cpu\0host=a", 25, 2));
        assert!(
            !set.is_tombstoned_in("cpu\0host=a", 25, 9),
            "a segment the delete was not issued against is never masked"
        );
        assert!(
            !set.is_tombstoned_in("cpu\0host=a", 5, 2),
            "the reclaimed range no longer masks"
        );
    }

    /// Compaction moves rows into a new segment. A tombstone the merge did
    /// not apply — one recorded while the merge was already running — has to
    /// follow them, or the rows come back the moment the inputs are
    /// garbage-collected and the tombstone is reclaimed.
    #[test]
    fn a_tombstone_follows_its_rows_into_a_compaction_output() {
        let mut set = TombstoneSet::new();
        set.insert(Tombstone::ranged("cpu\0host=a", 0, 10).with_segments([1, 2]));
        set.insert(Tombstone::ranged("cpu\0host=b", 0, 10).with_segments([7]));

        assert_eq!(set.extend_to_compaction_output(&[1, 2], 9), 1);
        assert!(
            set.is_tombstoned_in("cpu\0host=a", 5, 9),
            "the output segment carries the masked rows"
        );
        assert!(
            set.is_tombstoned_in("cpu\0host=a", 5, 1),
            "the inputs stay masked until they leave the catalog"
        );
        assert!(
            !set.is_tombstoned_in("cpu\0host=b", 5, 9),
            "an unrelated tombstone is not widened"
        );
        // Idempotent: a replayed manifest entry changes nothing.
        assert_eq!(set.extend_to_compaction_output(&[1, 2], 9), 0);
    }
}

#[cfg(test)]
mod segment_file_tests {
    use super::*;

    #[test]
    fn a_segment_file_is_relative_to_the_segments_directory() {
        let f = SegmentFile::new(ShardId(7), "seg_1_000003.csx").unwrap();
        assert_eq!(f.as_relative(), Path::new("shard_7/seg_1_000003.csx"));
        assert_eq!(
            f.resolve(Path::new("/data/segments")),
            PathBuf::from("/data/segments/shard_7/seg_1_000003.csx")
        );
        assert_eq!(f.to_string(), "shard_7/seg_1_000003.csx");
    }

    #[test]
    fn a_negative_shard_has_a_name() {
        // Pre-1970 data shards negative, and `div_euclid` is chosen so that
        // it does — the file name has to survive it.
        let f = SegmentFile::new(ShardId(-3), "seg.csx").unwrap();
        assert_eq!(f.as_relative(), Path::new("shard_-3/seg.csx"));
    }

    #[test]
    fn a_name_that_could_escape_the_database_is_refused() {
        assert!(SegmentFile::new(ShardId(0), "").is_err());
        assert!(SegmentFile::new(ShardId(0), "..").is_err());
        assert!(SegmentFile::new(ShardId(0), "a/b.csx").is_err());
        assert!(SegmentFile::from_relative("../../etc/passwd").is_err());
        assert!(SegmentFile::from_relative("/etc/passwd").is_err());
        assert!(SegmentFile::from_relative("").is_err());
        assert!(SegmentFile::from_relative("shard_1/../../x.csx").is_err());
    }

    #[test]
    fn an_absolute_path_from_the_writer_is_made_relative() {
        let root = Path::new("/data/segments");
        let f = SegmentFile::from_absolute(Path::new("/data/segments/shard_2/s.csx"), root)
            .expect("inside the segments directory");
        assert_eq!(f.as_relative(), Path::new("shard_2/s.csx"));
        assert!(
            SegmentFile::from_absolute(Path::new("/elsewhere/s.csx"), root).is_err(),
            "a flush that wrote outside the database is an error, not a row"
        );
    }

    /// The catalog is `postcard`, which is not self-describing, so the old
    /// absolute `PathBuf` and the new relative one encode identically. A
    /// catalog carrying an absolute path must fail to load rather than
    /// decode back into the defect.
    #[test]
    fn an_absolute_path_cannot_be_deserialised() {
        let encoded = postcard::to_stdvec(&PathBuf::from("/data/segments/shard_0/s.csx")).unwrap();
        assert!(
            postcard::from_bytes::<SegmentFile>(&encoded).is_err(),
            "an absolute path must not round-trip into a SegmentFile"
        );

        let relative = SegmentFile::from_relative("shard_0/s.csx").unwrap();
        let bytes = postcard::to_stdvec(&relative).unwrap();
        assert_eq!(
            postcard::from_bytes::<SegmentFile>(&bytes).unwrap(),
            relative
        );
    }

    fn start_point(ts: i64) -> Point {
        let key = SeriesKey::new("http", BTreeMap::new()).unwrap();
        Point::new(
            key,
            BTreeMap::from([("requests".to_string(), FieldValue::F64(1.0))]),
            ts,
        )
        .unwrap()
    }

    #[test]
    fn a_start_timestamp_at_or_before_the_sample_is_carried() {
        let p = start_point(10).with_start_timestamp(4).unwrap();
        assert_eq!(p.start_timestamp(), Some(4));
        let p = start_point(10).with_start_timestamp(10).unwrap();
        assert_eq!(p.start_timestamp(), Some(10));
        // It is not a value: `value_fields` does not list it.
        assert_eq!(
            p.value_fields().map(|(k, _)| k).collect::<Vec<_>>(),
            ["requests"]
        );
        assert_eq!(start_point(10).start_timestamp(), None);
    }

    #[test]
    fn a_start_timestamp_after_the_sample_is_refused() {
        let err = start_point(10).with_start_timestamp(11).unwrap_err();
        assert!(matches!(
            err,
            SchemaError::StartAfterSample {
                start: 11,
                timestamp: 10
            }
        ));
    }

    #[test]
    fn start_is_reserved_against_any_other_shape() {
        assert!(RESERVED_COLUMN_NAMES.contains(&START_COLUMN));
        let key = SeriesKey::new("http", BTreeMap::new()).unwrap();
        // A string, a float: not a start timestamp.
        for bad in [FieldValue::String("x".into()), FieldValue::F64(1.0)] {
            let fields = BTreeMap::from([
                ("requests".to_string(), FieldValue::F64(1.0)),
                (START_COLUMN.to_string(), bad),
            ]);
            assert!(Point::new(key.clone(), fields, 10).is_err());
        }
        // A start timestamp alone is not a point.
        let only = BTreeMap::from([(START_COLUMN.to_string(), FieldValue::I64(1))]);
        assert!(matches!(
            Point::new(key.clone(), only, 10),
            Err(SchemaError::EmptyFields)
        ));
        // A tag cannot take the name either.
        assert!(SeriesKey::new("http", BTreeMap::from([("_start".into(), "a".into())])).is_err());
        // A rebuilt point — what flush and compaction do — keeps it.
        let rebuilt = BTreeMap::from([
            ("requests".to_string(), FieldValue::F64(1.0)),
            (START_COLUMN.to_string(), FieldValue::I64(3)),
        ]);
        assert_eq!(
            Point::new(key, rebuilt, 10).unwrap().start_timestamp(),
            Some(3)
        );
    }
}

/// Property tests reach the filesystem (proptest's failure persistence) and run
/// thousands of cases, so they stay out of Miri, like `proptests` above.
#[cfg(all(test, not(miri)))]
mod canonical_parts_tests {
    use super::*;
    use proptest::prelude::*;

    fn name() -> impl Strategy<Value = String> {
        "[a-zA-Z0-9_=.:/ -]{1,12}"
    }

    proptest! {
        #[test]
        fn canonical_parts_inverts_the_canonical_form(
            measurement in name(),
            tags in proptest::collection::btree_map(name(), name(), 0..6),
        ) {
            let key = SeriesKey::new(measurement, tags).unwrap();
            let (m, parts) = SeriesKey::canonical_parts(key.canonical_form());
            prop_assert_eq!(m, key.measurement());
            let parts: Vec<(&str, &str)> = parts.collect();
            let expected: Vec<(&str, &str)> =
                key.tags().iter().map(|(k, v)| (k.as_ref(), v.as_ref())).collect();
            prop_assert_eq!(parts, expected);
        }
    }

    #[test]
    fn an_untagged_series_has_no_parts() {
        let (m, mut parts) = SeriesKey::canonical_parts("cpu");
        assert_eq!(m, "cpu");
        assert!(parts.next().is_none());
    }
}
