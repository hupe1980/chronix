//! Rollup configuration, the streaming bucket accumulator, and the
//! materialisation watermarks.
//!
//! Rollups downsample raw data into coarser time buckets, enabling fast
//! long-range queries and a long-retention tier. A rollup is
//! **materialised**, never computed from a segment: every bucket is
//! aggregated exactly once, over all the data that can ever reach it, by
//! [`Chronix::materialise_rollups`](crate::Chronix::materialise_rollups),
//! and the registry records how far each rollup has got.
//!
//! ## Multi-tier chains
//!
//! ```text
//! raw (1s) ──[1min rollup]──► raw_1m ──[15min rollup]──► raw_15m
//! ```
//!
//! A tier whose source is itself a rollup target is materialised only as
//! far as its source has been, so the chain stays consistent by
//! construction.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use chronix_core::timebucket::TimeBucket;

/// Error type for rollup configuration and validation.
#[derive(Debug, Clone, thiserror::Error)]
pub enum RollupError {
    /// A required configuration field is missing.
    #[error("{0}")]
    InvalidConfig(String),
    /// A rollup with the given name already exists.
    #[error("rollup '{0}' already exists")]
    AlreadyExists(String),
    /// Persistence error (save / load).
    #[error("rollup persistence error: {0}")]
    Persistence(String),
}

/// Aggregation functions supported by rollups.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum RollupAggFn {
    /// Arithmetic mean.
    Avg,
    /// Minimum value.
    Min,
    /// Maximum value.
    Max,
    /// Sum of all values.
    Sum,
    /// Number of contributing observations for a field, stored and returned as `UInt64`.
    Count,
    /// First (oldest) value in the bucket — with `Last`, what a meter
    /// reading needs to become consumption per bucket.
    First,
    /// Last (most recent) value.
    Last,
}

impl std::fmt::Display for RollupAggFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Avg => write!(f, "avg"),
            Self::Min => write!(f, "min"),
            Self::Max => write!(f, "max"),
            Self::Sum => write!(f, "sum"),
            Self::Count => write!(f, "count"),
            Self::First => write!(f, "first"),
            Self::Last => write!(f, "last"),
        }
    }
}

/// Rollup configuration — defines how raw data is aggregated into
/// a target measurement.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RollupConfig {
    /// Name of this rollup (used as identifier for deletion).
    pub name: String,
    /// Source measurement to aggregate from.
    pub source_measurement: String,
    /// Target measurement to write aggregated data to.
    pub target_measurement: String,
    /// How the source's time line is divided into buckets.
    ///
    /// A [`TimeBucket`], not an `i64` of nanoseconds, because the two most
    /// useful tiers a person asks for cannot be one. "A day" in Berlin is
    /// local midnight to local midnight — 23 or 25 hours on a transition —
    /// and a fixed 86 400 000 000 000 nanoseconds from the Unix epoch runs
    /// 02:00 to 02:00 local instead. "A month" is not a fixed number of
    /// nanoseconds at all, so a monthly tier — which is what a billing or a
    /// § 14a evidence total is — could not be declared.
    pub bucket: TimeBucket,
    /// Aggregation functions to compute.
    pub aggregations: Vec<RollupAggFn>,
    /// Tags to preserve in rolled-up data (group-by).
    pub group_by_tags: Vec<String>,
    /// Optional retention for the target measurement (in nanoseconds).
    pub retention_ns: Option<i64>,
}

impl RollupConfig {
    /// Properties that change the definition under the same name.
    pub(crate) fn differing_fields(&self, other: &Self) -> Vec<&'static str> {
        fn same_set<T: Ord>(left: &[T], right: &[T]) -> bool {
            use std::collections::BTreeSet;
            left == right || left.iter().collect::<BTreeSet<_>>() == right.iter().collect()
        }

        [
            (
                "source_measurement",
                self.source_measurement != other.source_measurement,
            ),
            (
                "target_measurement",
                self.target_measurement != other.target_measurement,
            ),
            ("bucket", self.bucket != other.bucket),
            (
                "aggregations",
                !same_set(&self.aggregations, &other.aggregations),
            ),
            (
                "group_by_tags",
                !same_set(&self.group_by_tags, &other.group_by_tags),
            ),
            ("retention_ns", self.retention_ns != other.retention_ns),
        ]
        .into_iter()
        .filter_map(|(name, differs)| differs.then_some(name))
        .collect()
    }
}

/// Builder for constructing [`RollupConfig`] ergonomically.
#[derive(Debug, Clone)]
pub struct RollupBuilder {
    name: Option<String>,
    source_measurement: Option<String>,
    target_measurement: Option<String>,
    width: Option<String>,
    timezone: Option<String>,
    origin: Option<String>,
    /// Set by [`RollupBuilder::bucket`], which supplies a bucket that is
    /// already complete. It takes precedence over the three strings above,
    /// so its origin is never lost to a re-parse.
    bucket: Option<TimeBucket>,
    aggregations: Vec<RollupAggFn>,
    group_by_tags: Vec<String>,
    retention_ns: Option<i64>,
}

impl RollupBuilder {
    /// Create a new rollup builder.
    #[must_use]
    pub fn new() -> Self {
        Self {
            name: None,
            source_measurement: None,
            target_measurement: None,
            width: None,
            timezone: None,
            origin: None,
            bucket: None,
            aggregations: Vec::new(),
            group_by_tags: Vec::new(),
            retention_ns: None,
        }
    }

    /// Set the rollup name.
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Set the source measurement.
    #[must_use]
    pub fn source(mut self, measurement: impl Into<String>) -> Self {
        self.source_measurement = Some(measurement.into());
        self
    }

    /// Set the target measurement.
    #[must_use]
    pub fn target(mut self, measurement: impl Into<String>) -> Self {
        self.target_measurement = Some(measurement.into());
        self
    }

    /// How wide each bucket is: `"15m"`, `"1h"`, `"1d"`, `"1w"`, `"1mo"`,
    /// `"1y"`.
    ///
    /// The **unit** decides what the bucket means — sub-day units are a fixed
    /// span, super-day units follow the calendar — and the month is `mo`,
    /// never `M`. See [`chronix_core::timebucket`]. Refused at
    /// [`build`](Self::build) if it does not parse, so a typo is an error at
    /// the point the rollup is declared rather than a tier that quietly
    /// aggregates the wrong thing for three years.
    #[must_use]
    pub fn every(mut self, width: impl Into<String>) -> Self {
        self.width = Some(width.into());
        self
    }

    /// Set the bucket directly, for a caller that already has one.
    ///
    /// [`every`](Self::every), [`timezone`](Self::timezone) and
    /// [`origin`](Self::origin) are the spelling a person writes; this is the
    /// one a protocol handler uses once it has validated the strings it was
    /// sent. It supersedes all three.
    #[must_use]
    pub fn bucket(mut self, bucket: TimeBucket) -> Self {
        self.bucket = Some(bucket);
        self
    }

    /// Move the bucket boundary off midnight on the 1st.
    ///
    /// A date, a local date and time read in [`timezone`](Self::timezone), or
    /// an RFC 3339 instant — `"2024-01-15"` is a billing month that runs from
    /// the 15th, `"2024-01-01 06:00:00"` a shift day that starts at six. Only
    /// the phase matters. Refused at [`build`](Self::build) if it does not
    /// parse, or if a monthly tier would start after day 28.
    #[must_use]
    pub fn origin(mut self, origin: impl Into<String>) -> Self {
        self.origin = Some(origin.into());
        self
    }

    /// Read the buckets against an IANA time zone, e.g. `"Europe/Berlin"`.
    ///
    /// Only meaningful with a calendar width — a `1d` tier then runs from
    /// local midnight to local midnight — but it is accepted with a fixed
    /// width too, where it shifts the alignment to the zone's standard offset
    /// (visible in a zone whose offset is not a whole hour).
    #[must_use]
    pub fn timezone(mut self, tz: impl Into<String>) -> Self {
        self.timezone = Some(tz.into());
        self
    }

    /// Add an aggregation function.
    #[must_use]
    pub fn aggregation(mut self, agg: RollupAggFn) -> Self {
        self.aggregations.push(agg);
        self
    }

    /// Add a group-by tag.
    #[must_use]
    pub fn group_by(mut self, tag: impl Into<String>) -> Self {
        self.group_by_tags.push(tag.into());
        self
    }

    /// Set the target measurement retention period.
    #[must_use]
    pub fn retention_ns(mut self, ns: i64) -> Self {
        self.retention_ns = Some(ns);
        self
    }

    /// Build the rollup configuration.
    ///
    /// # Errors
    ///
    /// Returns an error if required fields are missing.
    pub fn build(self) -> std::result::Result<RollupConfig, RollupError> {
        let name = self
            .name
            .ok_or(RollupError::InvalidConfig("rollup name is required".into()))?;
        let source = self.source_measurement.ok_or(RollupError::InvalidConfig(
            "source measurement is required".into(),
        ))?;
        let target = self.target_measurement.ok_or(RollupError::InvalidConfig(
            "target measurement is required".into(),
        ))?;
        let bucket = match self.bucket {
            Some(bucket) => bucket,
            None => {
                let width = self.width.ok_or(RollupError::InvalidConfig(
                    "a bucket width is required — say every(\"15m\"), every(\"1d\") or every(\"1mo\")"
                        .into(),
                ))?;
                let bucket = TimeBucket::parse(&width, self.timezone.as_deref())
                    .map_err(|e| RollupError::InvalidConfig(e.0))?;
                match self.origin.as_deref() {
                    None => bucket,
                    Some(origin) => bucket
                        .with_origin_str(origin)
                        .map_err(|e| RollupError::InvalidConfig(e.0))?,
                }
            }
        };

        if self.aggregations.is_empty() {
            return Err(RollupError::InvalidConfig(
                "at least one aggregation function is required".into(),
            ));
        }
        for measurement in [&source, &target] {
            chronix_core::SeriesKey::validate_name(measurement, "measurement name")
                .map_err(|e| RollupError::InvalidConfig(e.to_string()))?;
        }
        if source == target {
            return Err(RollupError::InvalidConfig(
                "source and target measurements must differ".into(),
            ));
        }

        Ok(RollupConfig {
            name,
            source_measurement: source,
            target_measurement: target,
            bucket,
            aggregations: self.aggregations,
            group_by_tags: self.group_by_tags,
            retention_ns: self.retention_ns,
        })
    }
}

impl Default for RollupBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// The maximum number of invalidated ranges kept per rollup before they are
/// merged into their hull.
///
/// A bounded log: a pathological writer scattering single points across a
/// year cannot make the catalog grow without limit. Merging costs
/// re-aggregation work, never correctness — the hull covers every range it
/// replaces.
const MAX_INVALID_RANGES: usize = 64;

/// How far a rollup has been materialised, and which buckets below that
/// watermark have to be computed again.
///
/// The watermark alone is not enough. A rollup bucket is aggregated when
/// its input is final, but "final" is a statement about the *live* write
/// path: a backfill, a delete, or an import can change a bucket's input
/// long afterwards. Every such write records the range it touched here, and
/// the next materialisation pass recomputes exactly those buckets before it
/// advances the watermark.
///
/// This is the same shape as TimescaleDB's invalidation log, with one
/// difference that matters: an invalidation outside Timescale's refresh
/// window is never revisited and the bucket stays wrong for ever, whereas
/// these are drained by the ordinary background pass. It is also what lets
/// the watermark be *aggressive* rather than exact — a bucket that turns out
/// not to have been final is repaired, not lost.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollupState {
    /// Exclusive end of the newest bucket that has been materialised, or
    /// `None` if nothing has been.
    pub materialised_until: Option<i64>,
    /// Half-open `[from, to)` ranges below the watermark whose buckets must
    /// be recomputed. Disjoint and ascending.
    #[serde(default)]
    pub invalid: Vec<(i64, i64)>,
    /// Start of the oldest bucket whose source rows are all still held.
    ///
    /// Retention and archiving raise it when they drop source rows. A bucket
    /// that starts before it cannot be computed again: the tier is its only
    /// record, so it is never invalidated and never refreshed.
    pub source_complete_from: Option<i64>,
}

impl RollupState {
    /// Record that `[from, to)` has to be recomputed.
    ///
    /// Ranges are kept disjoint, ascending and bounded in number; the parts
    /// at or above the watermark are dropped, because the watermark has not
    /// claimed them yet, and so are the parts whose source has expired,
    /// because recomputing those could only lose data.
    pub fn invalidate(&mut self, from: i64, to: i64) {
        let Some(watermark) = self.materialised_until else {
            return;
        };
        let to = to.min(watermark);
        let from = self.source_complete_from.map_or(from, |c| from.max(c));
        if from >= to {
            return;
        }
        self.invalid.push((from, to));
        self.invalid.sort_unstable();
        let mut merged: Vec<(i64, i64)> = Vec::with_capacity(self.invalid.len());
        for (lo, hi) in self.invalid.drain(..) {
            match merged.last_mut() {
                Some(last) if lo <= last.1 => last.1 = last.1.max(hi),
                _ => merged.push((lo, hi)),
            }
        }
        if merged.len() > MAX_INVALID_RANGES {
            let lo = merged.first().map_or(from, |r| r.0);
            let hi = merged.last().map_or(to, |r| r.1);
            merged = vec![(lo, hi)];
        }
        self.invalid = merged;
    }

    /// The ranges to recompute, and the total span they cover.
    #[must_use]
    pub fn pending_invalidations(&self) -> &[(i64, i64)] {
        &self.invalid
    }
}

/// Registry of rollup configurations and their materialisation state.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RollupRegistry {
    configs: BTreeMap<String, RollupConfig>,
    #[serde(default)]
    state: BTreeMap<String, RollupState>,
    /// Counts state changes, so a reader can tell that what it combined
    /// belongs together.
    #[serde(skip)]
    revision: u64,
}

impl RollupRegistry {
    /// Create a new empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a rollup configuration.
    ///
    /// # Errors
    ///
    /// Returns an error if a rollup with the same name already exists.
    pub fn add(&mut self, config: RollupConfig) -> std::result::Result<(), RollupError> {
        if self.configs.contains_key(&config.name) {
            return Err(RollupError::AlreadyExists(config.name));
        }
        self.configs.insert(config.name.clone(), config);
        Ok(())
    }

    /// Remove a rollup configuration by name.
    #[must_use]
    pub fn remove(&mut self, name: &str) -> Option<RollupConfig> {
        self.state.remove(name);
        self.configs.remove(name)
    }

    /// The materialisation state of a rollup.
    #[must_use]
    pub fn state(&self, name: &str) -> RollupState {
        self.state.get(name).cloned().unwrap_or_default()
    }

    /// A number that changes whenever any rollup's state does.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    /// The rollup that writes `measurement`, if one does.
    #[must_use]
    pub fn producer_of(&self, measurement: &str) -> Option<&RollupConfig> {
        self.configs
            .values()
            .find(|c| c.target_measurement == measurement)
    }

    /// Record that rows of `measurement` before `until` (exclusive) are about
    /// to be dropped, and return the rollups whose state changed.
    ///
    /// Only the rollups that read `measurement` directly are affected: one
    /// further down the chain reads the tier in between, which is still there.
    pub fn expire_source(&mut self, measurement: &str, until: i64) -> Vec<String> {
        let mut changed = Vec::new();
        for config in self.configs.values() {
            if config.source_measurement != measurement {
                continue;
            }
            let start = config.bucket.start_of(until);
            let from = if start == until {
                until
            } else {
                config.bucket.next(start)
            };
            let entry = self.state.entry(config.name.clone()).or_default();
            if entry.source_complete_from.is_none_or(|cur| from > cur) {
                entry.source_complete_from = Some(from);
                changed.push(config.name.clone());
            }
        }
        self.revision += u64::from(!changed.is_empty());
        changed
    }

    /// Record that `name` has been materialised up to `until` (exclusive).
    /// Never moves a watermark backwards.
    pub fn set_materialised_until(&mut self, name: &str, until: i64) {
        self.revision += 1;
        let entry = self.state.entry(name.to_string()).or_default();
        if entry.materialised_until.is_none_or(|cur| until > cur) {
            entry.materialised_until = Some(until);
        }
    }

    /// Replace a rollup's state wholesale (used when loading a catalog).
    pub fn set_state(&mut self, name: &str, state: RollupState) {
        self.revision += 1;
        self.state.insert(name.to_string(), state);
    }

    /// Record that `[from, to)` of `measurement` changed, so every rollup
    /// fed by it — directly or through another rollup — has to recompute
    /// the buckets covering that range.
    ///
    /// Returns the names whose state changed.
    pub fn invalidate_source_range(
        &mut self,
        measurement: &str,
        from: i64,
        to: i64,
    ) -> Vec<String> {
        let affected: Vec<(String, TimeBucket)> = self
            .rollups_rooted_at(measurement)
            .into_iter()
            .map(|c| (c.name.clone(), c.bucket.clone()))
            .collect();
        let mut changed = Vec::new();
        for (name, bucket) in affected {
            // The invalidated span is *whole buckets*: the change at `from`
            // moved the bucket containing it, and the change at `to - 1` moved
            // the bucket containing that. `next`, not `+ width`, because the
            // last of those may be a month or a 25-hour day.
            let lo = bucket.start_of(from);
            let hi = bucket.next(bucket.start_of(to.saturating_sub(1)));
            let entry = self.state.entry(name.clone()).or_default();
            let before = entry.invalid.clone();
            entry.invalidate(lo, hi);
            if entry.invalid != before {
                changed.push(name);
            }
        }
        self.revision += u64::from(!changed.is_empty());
        changed
    }

    /// Drop the invalidated ranges of `name` that have been recomputed.
    pub fn clear_invalidations(&mut self, name: &str, done: &[(i64, i64)]) {
        self.revision += 1;
        if let Some(state) = self.state.get_mut(name) {
            state.invalid.retain(|r| !done.contains(r));
        }
    }

    /// Is `measurement` the target of some rollup?
    #[must_use]
    pub fn is_rollup_target(&self, measurement: &str) -> bool {
        self.configs
            .values()
            .any(|c| c.target_measurement == measurement)
    }

    /// Would adding `candidate` make a measurement feed itself?
    ///
    /// A cycle is not a theoretical worry: `a → b` plus `b → a` makes the
    /// materialiser's chain loop write each tier from the other's output
    /// for ever, and retention then waits on a watermark that can never
    /// pass.
    #[must_use]
    pub fn would_cycle(&self, candidate: &RollupConfig) -> bool {
        if candidate.source_measurement == candidate.target_measurement {
            return true;
        }
        // Walk forward from the candidate's target: reaching its source
        // means the new edge closes a loop.
        let mut frontier = vec![candidate.target_measurement.as_str()];
        let mut seen: std::collections::HashSet<&str> = frontier.iter().copied().collect();
        while let Some(m) = frontier.pop() {
            if m == candidate.source_measurement {
                return true;
            }
            for c in self.rollups_for_source(m) {
                if seen.insert(&c.target_measurement) {
                    frontier.push(&c.target_measurement);
                }
            }
        }
        false
    }

    /// Every rollup fed, directly or through other rollups, by `source`.
    ///
    /// This is the set that must be materialised past a window before the
    /// raw data in it may be dropped: a 1 s → 1 min → 15 min cascade whose
    /// 15 min tier has not caught up has not yet produced the aggregate the
    /// raw data is being traded for.
    #[must_use]
    pub fn rollups_rooted_at(&self, source: &str) -> Vec<&RollupConfig> {
        let mut out: Vec<&RollupConfig> = Vec::new();
        let mut frontier: Vec<&str> = vec![source];
        let mut seen: std::collections::HashSet<&str> = frontier.iter().copied().collect();
        while let Some(m) = frontier.pop() {
            for c in self.rollups_for_source(m) {
                if out.iter().any(|o| o.name == c.name) {
                    continue;
                }
                out.push(c);
                // `seen` bounds the walk even if a cycle reached the
                // registry some other way; `would_cycle` refuses to create
                // one, but a loop here would hang a background pass.
                if seen.insert(&c.target_measurement) {
                    frontier.push(&c.target_measurement);
                }
            }
        }
        out
    }

    /// List all rollup configurations.
    #[must_use]
    pub fn list(&self) -> Vec<&RollupConfig> {
        self.configs.values().collect()
    }

    /// Get a rollup configuration by name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&RollupConfig> {
        self.configs.get(name)
    }

    /// Get all rollups for a given source measurement.
    #[must_use]
    pub fn rollups_for_source(&self, source: &str) -> Vec<&RollupConfig> {
        self.configs
            .values()
            .filter(|c| c.source_measurement == source)
            .collect()
    }

    /// Every rollup's state, for persistence.
    pub fn states(&self) -> impl Iterator<Item = (&String, &RollupState)> {
        self.state.iter()
    }
}

/// Incremental rollup accumulator for a single time bucket.
#[derive(Debug, Clone)]
pub struct BucketAccumulator {
    /// The time bucket start (aligned to interval).
    pub bucket_start_ns: i64,
    /// Running stats per field per aggregation.
    stats: BTreeMap<String, FieldStats>,
}

/// Per-field running statistics for aggregation.
///
/// Two tracks: an `f64` one for every ordinary column, and an exact `i128`
/// one that exists only once a decimal value has been seen. A rollup of a
/// quarter-hour settlement register into a daily total has to be the same
/// number the fifteen-minute rows add up to, and a `double` cannot promise
/// that — see [`chronix_query::DecimalTrack`].
#[derive(Debug, Clone)]
struct FieldStats {
    sum: f64,
    min: f64,
    max: f64,
    count: u64,
    first_ts: i64,
    first_value: f64,
    last_ts: i64,
    last_value: f64,
    /// The exact track, allocated only for a decimal column.
    decimal: Option<Box<chronix_query::DecimalTrack>>,
    /// The distribution track, allocated only for a histogram column.
    ///
    /// The same shape as `decimal` above and for the same reason: a column
    /// whose aggregate is not an `f64` needs somewhere to accumulate that is
    /// not `sum`/`min`/`max`. A rollup of a latency histogram has to *be* a
    /// histogram — a tier holding the mean of a distribution has thrown away
    /// the thing anybody asks a histogram for.
    histogram: Option<Box<HistogramTrack>>,
}

/// Running state for a histogram column in one bucket.
#[derive(Debug, Clone)]
struct HistogramTrack {
    /// Every sample in the bucket, merged.
    merged: chronix_core::histogram::Histogram,
    /// The first and last sample, for those aggregations.
    first: Option<chronix_core::histogram::Histogram>,
    last: Option<chronix_core::histogram::Histogram>,
    /// Set when two samples in one bucket had different schemas.
    ///
    /// Merging them would mean re-bucketing to the coarser, which changes
    /// the resolution of data somebody chose — so the bucket reports the
    /// conflict instead and the materialiser refuses. Silently picking one
    /// is the plausible-wrong-answer failure this engine is built to avoid.
    schema_conflict: bool,
}

impl HistogramTrack {
    fn push(
        &mut self,
        h: &chronix_core::histogram::Histogram,
        ts: i64,
        first_ts: i64,
        last_ts: i64,
    ) {
        if self.first.is_none() || ts <= first_ts {
            self.first = Some(h.clone());
        }
        if ts >= last_ts {
            self.last = Some(h.clone());
        }
        if self.merged.merge(h).is_err() {
            self.schema_conflict = true;
        }
    }
}

impl FieldStats {
    fn new() -> Self {
        Self {
            sum: 0.0,
            min: f64::MAX,
            max: f64::MIN,
            count: 0,
            first_ts: i64::MAX,
            first_value: 0.0,
            histogram: None,
            last_ts: i64::MIN,
            last_value: 0.0,
            decimal: None,
        }
    }

    /// Fold one exact decimal mantissa into the running statistics.
    fn update_decimal(&mut self, mantissa: i128, scale: u8, timestamp: i64) {
        let track = self
            .decimal
            .get_or_insert_with(|| Box::new(chronix_query::DecimalTrack::new(scale)));
        let Some(m) = track.align(mantissa, scale) else {
            track.overflow = true;
            return;
        };
        match track.sum.checked_add(m) {
            Some(sum) => track.sum = sum,
            None => track.overflow = true,
        }
        if m < track.min {
            track.min = m;
        }
        if m > track.max {
            track.max = m;
        }
        if timestamp < self.first_ts {
            self.first_ts = timestamp;
            track.first = m;
        }
        if timestamp >= self.last_ts {
            self.last_ts = timestamp;
            track.last = m;
        }
        self.count += 1;
    }

    fn update(&mut self, value: f64, timestamp: i64) {
        // Skip NaN values to prevent permanently corrupting the running sum.
        // NaN propagates through arithmetic (sum, min, max, avg) and would
        // poison aggregation results for the entire bucket.
        if value.is_nan() {
            return;
        }
        self.sum += value;
        self.min = self.min.min(value);
        self.max = self.max.max(value);
        self.count += 1;
        if timestamp < self.first_ts {
            self.first_ts = timestamp;
            self.first_value = value;
        }
        if timestamp >= self.last_ts {
            self.last_ts = timestamp;
            self.last_value = value;
        }
    }
}

impl BucketAccumulator {
    /// Create a new accumulator for a time bucket.
    #[must_use]
    pub fn new(bucket_start_ns: i64) -> Self {
        Self {
            bucket_start_ns,
            stats: BTreeMap::new(),
        }
    }

    /// Accumulate a value for a field.
    pub fn accumulate(&mut self, field: &str, value: f64, timestamp: i64) {
        self.stats
            .entry(field.to_string())
            .or_insert_with(FieldStats::new)
            .update(value, timestamp);
    }

    /// Accumulate an exact decimal for a field, keeping it exact.
    pub fn accumulate_decimal(
        &mut self,
        field: &str,
        value: chronix_core::Decimal,
        timestamp: i64,
    ) {
        self.stats
            .entry(field.to_string())
            .or_insert_with(FieldStats::new)
            .update_decimal(value.mantissa(), value.scale(), timestamp);
    }

    /// Accumulate a native histogram for a field, merging rather than
    /// reducing it to a number.
    pub fn accumulate_histogram(
        &mut self,
        field: &str,
        value: &chronix_core::histogram::Histogram,
        timestamp: i64,
    ) {
        let stats = self
            .stats
            .entry(field.to_string())
            .or_insert_with(FieldStats::new);
        let (first_ts, last_ts) = (stats.first_ts, stats.last_ts);
        let track = stats.histogram.get_or_insert_with(|| {
            Box::new(HistogramTrack {
                merged: chronix_core::histogram::Histogram::empty(value.schema),
                first: None,
                last: None,
                schema_conflict: false,
            })
        });
        track.push(value, timestamp, first_ts, last_ts);
        // The scalar track still counts the samples, so `count` answers and
        // `first_ts`/`last_ts` stay meaningful for the next row.
        stats.count += 1;
        if timestamp <= stats.first_ts {
            stats.first_ts = timestamp;
        }
        if timestamp >= stats.last_ts {
            stats.last_ts = timestamp;
        }
    }

    /// Emit aggregated values for the requested functions.
    ///
    /// Fields where every value was NaN (count == 0) are silently omitted
    /// to avoid emitting sentinel values (`f64::MAX`, `f64::MIN`, `0.0`)
    /// that would corrupt downstream dashboards and alerts.
    #[must_use]
    pub fn emit(
        &self,
        agg_fns: &[RollupAggFn],
    ) -> BTreeMap<String, BTreeMap<RollupAggFn, chronix_query::AggResult>> {
        use chronix_query::AggResult;
        let mut result = BTreeMap::new();
        for (field, stats) in &self.stats {
            // Skip fields with no valid observations — all values were NaN.
            if stats.count == 0 {
                continue;
            }
            let mut aggs = BTreeMap::new();
            for &agg_fn in agg_fns {
                // A count is a count whatever the column holds; every other
                // aggregate of an exact column stays exact.
                #[allow(clippy::cast_precision_loss)]
                let value = if agg_fn == RollupAggFn::Count {
                    AggResult::U64(stats.count)
                } else if let Some(track) = stats.histogram.as_deref() {
                    // A distribution's aggregate is a distribution. `sum` is
                    // the merge; `avg` is the merge scaled by 1/n, which is
                    // what Prometheus's own `avg()` over native histograms
                    // does. `min` and `max` are **not defined** over
                    // distributions — there is no ordering — so they produce
                    // NULL rather than a number that would look like an
                    // answer.
                    if track.schema_conflict {
                        // Custom boundaries that differ have no common
                        // buckets to merge into.
                        AggResult::Null
                    } else {
                        match agg_fn {
                            RollupAggFn::Sum => {
                                AggResult::Histogram(Box::new(track.merged.clone()))
                            }
                            RollupAggFn::Avg => {
                                let mut h = track.merged.clone();
                                let n = stats.count as f64;
                                if n > 0.0 {
                                    h.count /= n;
                                    h.sum /= n;
                                    h.zero_count /= n;
                                    for b in h.positive.iter_mut().chain(h.negative.iter_mut()) {
                                        b.count /= n;
                                    }
                                }
                                AggResult::Histogram(Box::new(h))
                            }
                            RollupAggFn::First => track
                                .first
                                .clone()
                                .map_or(AggResult::Null, |h| AggResult::Histogram(Box::new(h))),
                            RollupAggFn::Last => track
                                .last
                                .clone()
                                .map_or(AggResult::Null, |h| AggResult::Histogram(Box::new(h))),
                            RollupAggFn::Min | RollupAggFn::Max => AggResult::Null,
                            RollupAggFn::Count => unreachable!("handled above"),
                        }
                    }
                } else if let Some(track) = stats.decimal.as_deref() {
                    match agg_fn {
                        RollupAggFn::Avg => track.avg_result(stats.count),
                        RollupAggFn::Min => track.at(track.min),
                        RollupAggFn::Max => track.at(track.max),
                        RollupAggFn::Sum => track.sum_result(),
                        RollupAggFn::First => track.at(track.first),
                        RollupAggFn::Last => track.at(track.last),
                        RollupAggFn::Count => unreachable!("handled above"),
                    }
                } else {
                    #[allow(clippy::cast_precision_loss)]
                    AggResult::F64(match agg_fn {
                        RollupAggFn::Avg => stats.sum / stats.count as f64,
                        RollupAggFn::Min => stats.min,
                        RollupAggFn::Max => stats.max,
                        RollupAggFn::Sum => stats.sum,
                        RollupAggFn::First => stats.first_value,
                        RollupAggFn::Last => stats.last_value,
                        RollupAggFn::Count => unreachable!("handled above"),
                    })
                };
                aggs.insert(agg_fn, value);
            }
            result.insert(field.clone(), aggs);
        }
        result
    }
}

/// Streaming rollup accumulator: folds time-ordered batches into buckets
/// and emits a bucket once a later one has started.
///
/// **Rows must arrive in ascending timestamp order**, within a batch and
/// across calls, which is what the scan iterator produces
/// ([`Chronix::execute_iter`](crate::Chronix::execute_iter) sorts every
/// bucket it emits). Then, when a row for bucket `B` arrives, every open
/// bucket before `B` is complete for every tag group, and memory is one
/// open bucket per group rather than the whole input.
///
/// The precondition is checked rather than assumed: a row that goes
/// backwards past an already-emitted bucket sets `saw_unordered_input`, and
/// the materialiser turns that into an error instead of writing a partial
/// aggregate. It was silently violated once — a single-segment scan came
/// back in series-major order, so each series closed the same bucket in
/// turn and last-write-wins kept one series' worth of a 20-series
/// aggregate.
pub struct RollupAccumulator<'a> {
    config: &'a RollupConfig,
    open: BTreeMap<(i64, BTreeMap<String, String>), BucketAccumulator>,
    /// The newest bucket start emitted so far — nothing older may arrive.
    closed_through: Option<i64>,
    /// Set when a row arrived for a bucket that had already been emitted.
    unordered: bool,
    /// When set, `push` emits nothing and every bucket is held until
    /// `finish` — for callers whose input is complete but unordered.
    hold_everything: bool,
    /// Field columns the aggregation cannot take, in the order they were
    /// first seen.
    ///
    /// A rollup aggregates numbers; a string field has no `avg` and no
    /// `sum`, so it is skipped. Recorded because **skipping silently is the
    /// failure this code has already been bitten by twice** — integer
    /// columns, then decimal ones, each omitted from the type list, each
    /// producing no rollup, no error, and then a retention pass that dropped
    /// the raw rows anyway. The caller reports these once per pass.
    skipped_columns: std::collections::BTreeSet<String>,
}

impl<'a> RollupAccumulator<'a> {
    /// Field columns this pass could not aggregate, sorted.
    ///
    /// Empty for the ordinary case. A non-empty list means the rollup's
    /// target is missing those columns, and the caller says so — because the
    /// alternative is a target that is quietly narrower than its source.
    #[must_use]
    pub fn skipped_columns(&self) -> Vec<&str> {
        self.skipped_columns.iter().map(String::as_str).collect()
    }

    /// Create an accumulator for `config`.
    #[must_use]
    pub fn new(config: &'a RollupConfig) -> Self {
        Self {
            config,
            skipped_columns: std::collections::BTreeSet::new(),
            open: BTreeMap::new(),
            closed_through: None,
            unordered: false,
            hold_everything: false,
        }
    }

    /// An accumulator for input that is complete but not time-ordered: no
    /// bucket is emitted until [`finish`](Self::finish), so memory is the
    /// whole input rather than one open bucket per group.
    #[must_use]
    pub fn unordered(config: &'a RollupConfig) -> Self {
        Self {
            hold_everything: true,
            ..Self::new(config)
        }
    }

    /// `true` if a row arrived for a bucket that had already been emitted,
    /// which means the input was not time-ordered and the aggregates this
    /// accumulator produced are partial.
    #[must_use]
    pub fn saw_unordered_input(&self) -> bool {
        self.unordered
    }

    /// Fold one batch in. Returns the rollup points of every bucket that is
    /// now provably complete.
    pub fn push(&mut self, batch: &arrow::record_batch::RecordBatch) -> Vec<chronix_core::Point> {
        use arrow::array::{
            Array, Decimal128Array, Float64Array, Int64Array, StringArray, UInt64Array,
        };

        let Ok(ts_idx) = batch.schema().index_of(chronix_core::TIME_COLUMN) else {
            return Vec::new();
        };
        let Some(ts_array) = batch.column(ts_idx).as_any().downcast_ref::<Int64Array>() else {
            return Vec::new();
        };

        let schema = batch.schema();
        // Every numeric field, not just `Float64`: an integer meter reading
        // is exactly what a rollup is for, and retention will drop the raw
        // data whether or not the tier holds it.
        for f in schema.fields() {
            // The start timestamp is not a value: a bucket has no single
            // start (a reset inside it would be later than the bucket's own
            // timestamp), so a rollup carries none rather than inventing one.
            let is_candidate = f.name() != chronix_core::TIME_COLUMN
                && f.name() != chronix_core::START_COLUMN
                && f.name() != "series_key_hash"
                && !self.config.group_by_tags.contains(f.name())
                && f.metadata().get("role").map(String::as_str) != Some("tag");
            // "Aggregatable", not "numeric": a histogram column has a
            // defined aggregate — merge — and skipping it would be the third
            // time a column type was quietly omitted from this list.
            let is_numeric = matches!(
                f.data_type(),
                arrow::datatypes::DataType::Float64
                    | arrow::datatypes::DataType::Int64
                    | arrow::datatypes::DataType::UInt64
                    | arrow::datatypes::DataType::Decimal128(_, _)
                    | arrow::datatypes::DataType::Binary
            );
            if is_candidate && !is_numeric {
                self.skipped_columns.insert(f.name().clone());
            }
        }
        let field_indices: Vec<(usize, String)> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| {
                f.name() != chronix_core::TIME_COLUMN
                    && f.name() != chronix_core::START_COLUMN
                    && f.name() != "series_key_hash"
                    && !self.config.group_by_tags.contains(f.name())
                    && matches!(
                        f.data_type(),
                        arrow::datatypes::DataType::Float64
                            | arrow::datatypes::DataType::Int64
                            | arrow::datatypes::DataType::UInt64
                            | arrow::datatypes::DataType::Binary
                            // A decimal column is the one a rollup matters
                            // most for — a daily total of quarter-hour
                            // settlement registers — and leaving it off this
                            // list produced no rollup, no error, and then a
                            // retention pass that dropped the raw rows.
                            | arrow::datatypes::DataType::Decimal128(_, _)
                    )
            })
            .map(|(i, f)| (i, f.name().clone()))
            .collect();
        let tag_indices: Vec<(usize, String)> = self
            .config
            .group_by_tags
            .iter()
            .filter_map(|tag| schema.index_of(tag).ok().map(|idx| (idx, tag.clone())))
            .collect();

        let mut newest_bucket = i64::MIN;
        for row in 0..batch.num_rows() {
            let ts = ts_array.value(row);
            let bucket = self.config.bucket.start_of(ts);
            newest_bucket = newest_bucket.max(bucket);
            if self.closed_through.is_some_and(|c| bucket <= c) {
                self.unordered = true;
            }

            let mut tag_group = BTreeMap::new();
            for (idx, name) in &tag_indices {
                if let Some(arr) = batch.column(*idx).as_any().downcast_ref::<StringArray>()
                    && arr.is_valid(row)
                {
                    tag_group.insert(name.clone(), arr.value(row).to_string());
                }
            }
            let acc = self
                .open
                .entry((bucket, tag_group))
                .or_insert_with(|| BucketAccumulator::new(bucket));
            for (idx, name) in &field_indices {
                let col = batch.column(*idx);
                #[allow(clippy::cast_precision_loss)]
                // A decimal column takes the exact path; nothing else can,
                // and nothing else needs to.
                if let Some(a) = col.as_any().downcast_ref::<Decimal128Array>() {
                    if a.is_valid(row)
                        && let Ok(scale) = u8::try_from(a.scale())
                        && let Ok(d) = chronix_core::Decimal::new(a.value(row), scale)
                    {
                        acc.accumulate_decimal(name, d, ts);
                    }
                    continue;
                }
                // A histogram column: merge rather than average a number
                // derived from it. The bytes are the histogram's own
                // encoding, which is what the storage layer wrote.
                if let Some(a) = col.as_any().downcast_ref::<arrow::array::BinaryArray>() {
                    if a.is_valid(row)
                        && let Ok(h) =
                            postcard::from_bytes::<chronix_core::histogram::Histogram>(a.value(row))
                    {
                        acc.accumulate_histogram(name, &h, ts);
                    }
                    continue;
                }
                let value = if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
                    a.is_valid(row).then(|| a.value(row))
                } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                    a.is_valid(row).then(|| a.value(row) as f64)
                } else if let Some(a) = col.as_any().downcast_ref::<UInt64Array>() {
                    a.is_valid(row).then(|| a.value(row) as f64)
                } else {
                    None
                };
                if let Some(v) = value {
                    acc.accumulate(name, v, ts);
                }
            }
        }

        if self.hold_everything {
            return Vec::new();
        }

        // Everything strictly before the newest bucket seen is complete.
        let closed: Vec<(i64, BTreeMap<String, String>)> = self
            .open
            .keys()
            .filter(|(b, _)| *b < newest_bucket)
            .cloned()
            .collect();
        let mut out = Vec::with_capacity(closed.len());
        for key in closed {
            if let Some(acc) = self.open.remove(&key) {
                self.closed_through = Some(self.closed_through.map_or(key.0, |c| c.max(key.0)));
                out.extend(self.emit(key.0, &key.1, &acc));
            }
        }
        out
    }

    /// The newest bucket start seen so far, if any.
    #[must_use]
    pub fn newest_bucket(&self) -> Option<i64> {
        self.open.keys().map(|(b, _)| *b).max()
    }

    /// Emit every bucket still open. Call once the input is exhausted.
    #[must_use]
    pub fn finish(self) -> Vec<chronix_core::Point> {
        let mut out = Vec::with_capacity(self.open.len());
        for ((bucket, tags), acc) in &self.open {
            out.extend(self.emit(*bucket, tags, acc));
        }
        out
    }

    fn emit(
        &self,
        bucket: i64,
        tags: &BTreeMap<String, String>,
        acc: &BucketAccumulator,
    ) -> Option<chronix_core::Point> {
        let aggregated = acc.emit(&self.config.aggregations);
        let mut fields = BTreeMap::new();
        for (field_name, agg_values) in &aggregated {
            for (agg_fn, value) in agg_values {
                // A rollup of a decimal column is written back as a decimal:
                // the tier a query actually reads is the tier that has to be
                // exact, and a total that went through an `f64` on the way
                // into the rollup is one nobody can reconcile against the
                // raw rows it came from.
                let Some(field_value) = agg_result_to_field(value.clone()) else {
                    continue;
                };
                fields.insert(format!("{field_name}_{agg_fn}"), field_value);
            }
        }
        if fields.is_empty() {
            return None;
        }
        let series_key =
            chronix_core::SeriesKey::new(self.config.target_measurement.clone(), tags.clone())
                .ok()?;
        chronix_core::Point::new(series_key, fields, bucket).ok()
    }
}

/// One aggregate result as a field value, or `None` when it is NULL.
fn agg_result_to_field(value: chronix_query::AggResult) -> Option<chronix_core::FieldValue> {
    match value {
        chronix_query::AggResult::Null => None,
        chronix_query::AggResult::F64(v) => Some(chronix_core::FieldValue::F64(v)),
        chronix_query::AggResult::U64(v) => Some(chronix_core::FieldValue::U64(v)),
        chronix_query::AggResult::Decimal { mantissa, scale } => {
            chronix_core::Decimal::new(mantissa, scale)
                .ok()
                .map(chronix_core::FieldValue::Decimal)
        }
        // A rollup of a distribution is a distribution. Writing back the
        // merged histogram is what makes a tier answer `histogram_quantile`
        // the way its source would — a tier holding the *mean* of a latency
        // distribution has discarded the only thing anybody asks one for.
        chronix_query::AggResult::Histogram(h) => Some(chronix_core::FieldValue::Histogram(h)),
    }
}

/// Compute rollup points from Arrow `RecordBatches` that together hold
/// every row of the buckets they cover, in any order.
///
/// A convenience over [`RollupAccumulator`] for callers holding the whole
/// input in memory. Unlike the streaming accumulator it makes no ordering
/// assumption: nothing is emitted until every batch has been folded in.
#[must_use]
pub fn compute_rollup_points(
    batches: &[arrow::record_batch::RecordBatch],
    config: &RollupConfig,
) -> Vec<chronix_core::Point> {
    let mut acc = RollupAccumulator::unordered(config);
    for batch in batches {
        debug_assert!(
            acc.push(batch).is_empty(),
            "an unordered accumulator emits nothing early"
        );
    }
    let mut all = acc.finish();
    all.sort_by(|a, b| {
        a.timestamp().cmp(&b.timestamp()).then_with(|| {
            a.series_key()
                .canonical_form()
                .cmp(b.series_key().canonical_form())
        })
    });
    dedup_bucket_points(all)
}

/// Keep one point per `(series, bucket)`, the last one written.
fn dedup_bucket_points(points: Vec<chronix_core::Point>) -> Vec<chronix_core::Point> {
    let mut by_key: BTreeMap<(String, i64), chronix_core::Point> = BTreeMap::new();
    for p in points {
        by_key.insert(
            (p.series_key().canonical_form().to_string(), p.timestamp()),
            p,
        );
    }
    by_key.into_values().collect()
}

/// Convert a `RecordBatch` of `measurement` back into points: `_time`,
/// every `Utf8` column as a tag, every `Float64` column as a field.
#[must_use]
pub fn record_batch_to_points(
    batch: &arrow::record_batch::RecordBatch,
    measurement: &str,
) -> Vec<chronix_core::Point> {
    use arrow::array::{
        Array, Decimal128Array, Float64Array, Int64Array, StringArray, UInt64Array,
    };
    let schema = batch.schema();
    let Some(ts) = batch
        .column_by_name(chronix_core::TIME_COLUMN)
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
    else {
        return Vec::new();
    };
    let tags: Vec<(&str, &StringArray)> = schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(i, f)| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<StringArray>()
                .map(|a| (f.name().as_str(), a))
        })
        .collect();
    // A field column is whatever Arrow type it is: reading only `Float64`
    // here silently dropped every decimal column from a rollup's input, so
    // a rollup of a settlement register produced no rows at all.
    enum FieldCol<'a> {
        F64(&'a Float64Array),
        U64(&'a UInt64Array),
        Decimal(&'a Decimal128Array, u8),
        /// A merged native histogram, still in its own encoding.
        Histogram(&'a arrow::array::BinaryArray),
    }
    let fields: Vec<(&str, FieldCol<'_>)> = schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(i, f)| {
            let col = batch.column(i);
            if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
                return Some((f.name().as_str(), FieldCol::F64(a)));
            }
            if let Some(a) = col.as_any().downcast_ref::<UInt64Array>() {
                return Some((f.name().as_str(), FieldCol::U64(a)));
            }
            if let Some(a) = col.as_any().downcast_ref::<arrow::array::BinaryArray>() {
                return Some((f.name().as_str(), FieldCol::Histogram(a)));
            }
            let a = col.as_any().downcast_ref::<Decimal128Array>()?;
            let scale = u8::try_from(a.scale()).ok()?;
            Some((f.name().as_str(), FieldCol::Decimal(a, scale)))
        })
        .collect();
    let mut out = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        if ts.is_null(row) {
            continue;
        }
        let tag_map: BTreeMap<String, String> = tags
            .iter()
            .filter(|(_, a)| a.is_valid(row))
            .map(|(k, a)| ((*k).to_string(), a.value(row).to_string()))
            .collect();
        let field_map: BTreeMap<String, chronix_core::FieldValue> = fields
            .iter()
            .filter_map(|(k, col)| {
                let value = match col {
                    FieldCol::F64(a) => a
                        .is_valid(row)
                        .then(|| chronix_core::FieldValue::F64(a.value(row))),
                    FieldCol::U64(a) => a
                        .is_valid(row)
                        .then(|| chronix_core::FieldValue::U64(a.value(row))),
                    FieldCol::Decimal(a, scale) => a.is_valid(row).then(|| {
                        chronix_core::Decimal::new(a.value(row), *scale)
                            .ok()
                            .map(chronix_core::FieldValue::Decimal)
                    })?,
                    FieldCol::Histogram(a) => a.is_valid(row).then(|| {
                        postcard::from_bytes::<chronix_core::histogram::Histogram>(a.value(row))
                            .ok()
                            .map(|h| chronix_core::FieldValue::Histogram(Box::new(h)))
                    })?,
                }?;
                Some(((*k).to_string(), value))
            })
            .collect();
        if field_map.is_empty() {
            continue;
        }
        if let Ok(key) = chronix_core::SeriesKey::new(measurement, tag_map)
            && let Ok(p) = chronix_core::Point::new(key, field_map, ts.value(row))
        {
            out.push(p);
        }
    }
    out
}

/// Convert a slice of [`chronix_core::Point`] into an Arrow `RecordBatch`.
///
/// A thin wrapper over [`chronix_query::points_to_record_batch`] that keeps
/// the `Option` shape the rollup materialiser expects: `None` for no points.
///
/// One conversion for the whole crate, so a rollup keeps every column type
/// and its role metadata.
#[must_use]
pub fn points_to_record_batch(
    points: &[chronix_core::Point],
) -> Option<arrow::record_batch::RecordBatch> {
    if points.is_empty() {
        return None;
    }
    chronix_query::points_to_record_batch(points).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rollup_builder_valid() {
        let config = RollupBuilder::new()
            .name("cpu_5min")
            .source("cpu")
            .target("cpu_5min_agg")
            .every("5m")
            .aggregation(RollupAggFn::Avg)
            .aggregation(RollupAggFn::Max)
            .group_by("host")
            .build()
            .unwrap();

        assert_eq!(config.name, "cpu_5min");
        assert_eq!(config.source_measurement, "cpu");
        assert_eq!(config.target_measurement, "cpu_5min_agg");
        assert_eq!(config.aggregations.len(), 2);
        assert_eq!(config.group_by_tags, vec!["host"]);
    }

    #[test]
    fn rollup_builder_missing_name() {
        let result = RollupBuilder::new()
            .source("cpu")
            .target("cpu_5min")
            .every("5m")
            .aggregation(RollupAggFn::Avg)
            .build();
        assert!(result.is_err());
    }

    #[test]
    fn rollup_builder_same_source_target() {
        let result = RollupBuilder::new()
            .name("test")
            .source("cpu")
            .target("cpu")
            .every("5m")
            .aggregation(RollupAggFn::Avg)
            .build();
        assert!(result.is_err());
    }

    /// A width that does not parse is refused where the rollup is declared,
    /// naming what was wrong.
    ///
    /// The alternative is a tier that quietly aggregates the wrong thing for
    /// three years, which is how long the coarse tiers this feature exists
    /// for are kept.
    #[test]
    fn a_rollup_with_an_unparseable_width_is_refused() {
        for bad in ["-1ns", "0s", "5", "1fortnight", "1M"] {
            let result = RollupBuilder::new()
                .name("test")
                .source("cpu")
                .target("cpu_5min")
                .every(bad)
                .aggregation(RollupAggFn::Avg)
                .build();
            assert!(result.is_err(), "'{bad}' must be refused");
        }
        // …and so is a zone that is not in the tz database.
        let result = RollupBuilder::new()
            .name("test")
            .source("cpu")
            .target("cpu_daily")
            .every("1d")
            .timezone("Europe/Atlantis")
            .aggregation(RollupAggFn::Avg)
            .build();
        assert!(result.is_err(), "an unknown zone must be refused");
    }

    /// A calendar tier is declarable, which is the point of the whole type.
    #[test]
    fn a_rollup_can_be_a_calendar_month_in_a_zone() {
        let config = RollupBuilder::new()
            .name("monthly")
            .source("meter")
            .target("meter_monthly")
            .every("1mo")
            .timezone("Europe/Berlin")
            .aggregation(RollupAggFn::Last)
            .build()
            .expect("a monthly tier in Berlin");
        assert_eq!(config.bucket.width().to_string(), "1mo");
        assert_eq!(config.bucket.timezone(), Some("Europe/Berlin"));
        // February 2024 is 29 days, and it starts at Berlin's local midnight.
        let feb = config.bucket.start_of(1_708_171_200_000_000_000); // 2024-02-17T12:00Z
        assert_eq!(config.bucket.next(feb) - feb, 29 * 24 * 3_600_000_000_000);
    }

    #[test]
    fn rollup_builder_no_aggregations() {
        let result = RollupBuilder::new()
            .name("test")
            .source("cpu")
            .target("cpu_5min")
            .every("5m")
            .build();
        assert!(result.is_err());
    }

    #[test]
    fn rollup_registry_crud() {
        let mut registry = RollupRegistry::new();

        let config = RollupBuilder::new()
            .name("cpu_5min")
            .source("cpu")
            .target("cpu_5min_agg")
            .every("5m")
            .aggregation(RollupAggFn::Avg)
            .build()
            .unwrap();

        registry.add(config).unwrap();
        assert_eq!(registry.list().len(), 1);
        assert!(registry.get("cpu_5min").is_some());

        // Duplicate name
        let dup = RollupBuilder::new()
            .name("cpu_5min")
            .source("mem")
            .target("mem_5min")
            .every("5m")
            .aggregation(RollupAggFn::Sum)
            .build()
            .unwrap();
        assert!(registry.add(dup).is_err());

        // Remove
        assert!(registry.remove("cpu_5min").is_some());
        assert!(registry.list().is_empty());
    }

    #[test]
    fn rollups_for_source() {
        let mut registry = RollupRegistry::new();

        let c1 = RollupBuilder::new()
            .name("cpu_5min")
            .source("cpu")
            .target("cpu_5min_agg")
            .every("5m")
            .aggregation(RollupAggFn::Avg)
            .build()
            .unwrap();

        let c2 = RollupBuilder::new()
            .name("mem_5min")
            .source("mem")
            .target("mem_5min_agg")
            .every("5m")
            .aggregation(RollupAggFn::Max)
            .build()
            .unwrap();

        registry.add(c1).unwrap();
        registry.add(c2).unwrap();

        assert_eq!(registry.rollups_for_source("cpu").len(), 1);
        assert_eq!(registry.rollups_for_source("mem").len(), 1);
        assert_eq!(registry.rollups_for_source("disk").len(), 0);
    }

    #[test]
    fn bucket_accumulator_basic() {
        let mut acc = BucketAccumulator::new(0);
        acc.accumulate("value", 10.0, 1000);
        acc.accumulate("value", 20.0, 2000);
        acc.accumulate("value", 30.0, 3000);

        let aggs = acc.emit(&[
            RollupAggFn::Avg,
            RollupAggFn::Min,
            RollupAggFn::Max,
            RollupAggFn::Sum,
            RollupAggFn::Count,
            RollupAggFn::Last,
        ]);

        let field_aggs = aggs.get("value").unwrap();
        assert!(
            (field_aggs[&RollupAggFn::Avg].clone().as_f64().unwrap() - 20.0).abs() < f64::EPSILON
        );
        assert!(
            (field_aggs[&RollupAggFn::Min].clone().as_f64().unwrap() - 10.0).abs() < f64::EPSILON
        );
        assert!(
            (field_aggs[&RollupAggFn::Max].clone().as_f64().unwrap() - 30.0).abs() < f64::EPSILON
        );
        assert!(
            (field_aggs[&RollupAggFn::Sum].clone().as_f64().unwrap() - 60.0).abs() < f64::EPSILON
        );
        assert_eq!(
            field_aggs[&RollupAggFn::Count],
            chronix_query::AggResult::U64(3)
        );
        assert!(
            (field_aggs[&RollupAggFn::Last].clone().as_f64().unwrap() - 30.0).abs() < f64::EPSILON
        );
    }

    #[test]
    fn rollup_count_preserves_integers_beyond_float_precision() {
        let mut acc = BucketAccumulator::new(0);
        let mut stats = FieldStats::new();
        stats.count = (1_u64 << 53) + 1;
        acc.stats.insert("watts".into(), stats);
        let result = acc.emit(&[RollupAggFn::Count]);
        assert_eq!(
            agg_result_to_field(result["watts"][&RollupAggFn::Count].clone()),
            Some(chronix_core::FieldValue::U64((1_u64 << 53) + 1))
        );
    }

    #[test]
    fn bucket_accumulator_last_picks_latest() {
        let mut acc = BucketAccumulator::new(0);
        acc.accumulate("value", 100.0, 3000);
        acc.accumulate("value", 200.0, 1000); // earlier timestamp
        acc.accumulate("value", 300.0, 5000); // latest

        let aggs = acc.emit(&[RollupAggFn::Last]);
        let field_aggs = aggs.get("value").unwrap();
        assert!(
            (field_aggs[&RollupAggFn::Last].clone().as_f64().unwrap() - 300.0).abs() < f64::EPSILON
        );
    }

    #[test]
    fn compute_rollup_points_basic() {
        use arrow::array::{Float64Array, Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        // Create 6 data points: 3 in first 10s bucket, 3 in second
        let schema = Arc::new(Schema::new(vec![
            Field::new(chronix_core::TIME_COLUMN, DataType::Int64, false),
            Field::new("host", DataType::Utf8, true),
            Field::new("cpu", DataType::Float64, true),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 5, 9, 11, 15, 19])),
                Arc::new(StringArray::from(vec!["a", "a", "a", "a", "a", "a"])),
                Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0, 40.0, 50.0, 60.0])),
            ],
        )
        .unwrap();

        let config = RollupBuilder::new()
            .name("test")
            .source("cpu_raw")
            .target("cpu_10s")
            .bucket(chronix_core::timebucket::TimeBucket::fixed_ns(10))
            .aggregation(RollupAggFn::Avg)
            .aggregation(RollupAggFn::Min)
            .aggregation(RollupAggFn::Max)
            .group_by("host")
            .build()
            .unwrap();

        let points = compute_rollup_points(&[batch], &config);

        // 2 buckets × 1 host = 2 points
        assert_eq!(points.len(), 2);

        // Each point should target the "cpu_10s" measurement
        for p in &points {
            assert_eq!(p.series_key().measurement(), "cpu_10s");
            // Should have cpu_avg, cpu_min, cpu_max fields
            assert!(p.field("cpu_avg").is_some());
            assert!(p.field("cpu_min").is_some());
            assert!(p.field("cpu_max").is_some());
        }

        // Bucket 0: values [10, 20, 30] → avg=20, min=10, max=30
        let bucket0 = points.iter().find(|p| p.timestamp() == 0).unwrap();
        match bucket0.field("cpu_avg").unwrap() {
            chronix_core::FieldValue::F64(v) => assert!((v - 20.0).abs() < f64::EPSILON),
            _ => panic!("Expected F64"),
        }
        match bucket0.field("cpu_min").unwrap() {
            chronix_core::FieldValue::F64(v) => assert!((v - 10.0).abs() < f64::EPSILON),
            _ => panic!("Expected F64"),
        }
        match bucket0.field("cpu_max").unwrap() {
            chronix_core::FieldValue::F64(v) => assert!((v - 30.0).abs() < f64::EPSILON),
            _ => panic!("Expected F64"),
        }
    }

    #[test]
    fn points_to_record_batch_roundtrip() {
        // Create a few rollup points
        let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        let fields = BTreeMap::from([
            ("cpu_avg".to_string(), chronix_core::FieldValue::F64(25.0)),
            ("cpu_max".to_string(), chronix_core::FieldValue::F64(30.0)),
            (
                "cpu_count".to_string(),
                chronix_core::FieldValue::U64(u64::MAX),
            ),
        ]);
        let key = chronix_core::SeriesKey::new("cpu_5min", tags).unwrap();
        let p = chronix_core::Point::new(key, fields, 1000).unwrap();

        let batch = points_to_record_batch(&[p]).unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(batch.schema().index_of(chronix_core::TIME_COLUMN).is_ok());
        assert!(batch.schema().index_of("host").is_ok());
        assert!(batch.schema().index_of("cpu_avg").is_ok());
        assert!(batch.schema().index_of("cpu_max").is_ok());
        let decoded = record_batch_to_points(&batch, "cpu_5min");
        assert_eq!(decoded.len(), 1);
        assert_eq!(
            decoded[0].field("cpu_count"),
            Some(&chronix_core::FieldValue::U64(u64::MAX))
        );
    }

    #[test]
    fn points_to_record_batch_empty() {
        assert!(points_to_record_batch(&[]).is_none());
    }

    /// The registry round-trips through the same encoding the catalog
    /// stores, definitions and watermarks alike.
    #[test]
    fn a_registry_round_trips_through_postcard() {
        let mut registry = RollupRegistry::new();
        registry
            .add(
                RollupBuilder::new()
                    .name("cpu_5min")
                    .source("cpu")
                    .target("cpu_5min_agg")
                    .every("5m")
                    .aggregation(RollupAggFn::Avg)
                    .group_by("host")
                    .retention_ns(86_400_000_000_000 * 30)
                    .build()
                    .unwrap(),
            )
            .unwrap();
        registry.set_materialised_until("cpu_5min", 900_000_000_000);
        registry.invalidate_source_range("cpu", 0, 600_000_000_000);

        let config = registry.get("cpu_5min").unwrap();
        let config_bytes = postcard::to_stdvec(config).unwrap();
        let state_bytes = postcard::to_stdvec(&registry.state("cpu_5min")).unwrap();

        let mut restored = RollupRegistry::new();
        restored
            .add(postcard::from_bytes::<RollupConfig>(&config_bytes).unwrap())
            .unwrap();
        restored.set_state(
            "cpu_5min",
            postcard::from_bytes::<RollupState>(&state_bytes).unwrap(),
        );

        let back = restored.get("cpu_5min").unwrap();
        assert_eq!(back.source_measurement, "cpu");
        assert_eq!(back.bucket.width().to_string(), "5m");
        assert_eq!(back.retention_ns, Some(86_400_000_000_000 * 30));
        let state = restored.state("cpu_5min");
        assert_eq!(state.materialised_until, Some(900_000_000_000));
        assert_eq!(
            state.pending_invalidations(),
            &[(0, 600_000_000_000)],
            "a pending repair must survive a restart, or the bucket stays wrong"
        );
    }

    /// Invalidated ranges are clipped to the watermark, coalesced, and
    /// bounded in number.
    #[test]
    fn invalidations_are_clipped_coalesced_and_bounded() {
        let mut state = RollupState::default();
        // Nothing is materialised yet, so nothing needs repairing.
        state.invalidate(0, 100);
        assert!(state.pending_invalidations().is_empty());

        state.materialised_until = Some(1_000);
        // Clipped at the watermark: buckets above it are not claimed yet.
        state.invalidate(900, 5_000);
        assert_eq!(state.pending_invalidations(), &[(900, 1_000)]);
        // Adjacent and overlapping ranges coalesce.
        state.invalidate(800, 900);
        assert_eq!(state.pending_invalidations(), &[(800, 1_000)]);
        state.invalidate(100, 200);
        assert_eq!(state.pending_invalidations(), &[(100, 200), (800, 1_000)]);

        // A writer scattering points cannot grow the log without limit.
        for i in 0..200 {
            state.invalidate(i * 3, i * 3 + 1);
        }
        assert!(
            state.pending_invalidations().len() <= MAX_INVALID_RANGES,
            "the invalidation log must stay bounded"
        );
        let lo = state.pending_invalidations().first().unwrap().0;
        let hi = state.pending_invalidations().last().unwrap().1;
        assert!(
            lo <= 0 && hi >= 1_000,
            "merging must cover what it replaces"
        );
    }

    /// A range is aligned to the rollup's interval, not to the write.
    #[test]
    fn invalidating_a_source_range_covers_whole_buckets() {
        let mut registry = RollupRegistry::new();
        registry
            .add(
                RollupBuilder::new()
                    .name("m_1m")
                    .source("m")
                    .target("m_1m")
                    .bucket(chronix_core::timebucket::TimeBucket::fixed_ns(60))
                    .aggregation(RollupAggFn::Avg)
                    .build()
                    .unwrap(),
            )
            .unwrap();
        registry.set_materialised_until("m_1m", 600);
        // A single point at 125 sits in the bucket [120, 180).
        let changed = registry.invalidate_source_range("m", 125, 126);
        assert_eq!(changed, vec!["m_1m"]);
        assert_eq!(
            registry.state("m_1m").pending_invalidations(),
            &[(120, 180)]
        );
    }

    /// A cycle is refused, and the chain walk terminates regardless.
    #[test]
    fn a_cycle_is_refused_and_the_walk_terminates() {
        let mut registry = RollupRegistry::new();
        let edge = |name: &str, from: &str, to: &str| {
            RollupBuilder::new()
                .name(name)
                .source(from)
                .target(to)
                .bucket(chronix_core::timebucket::TimeBucket::fixed_ns(60))
                .aggregation(RollupAggFn::Avg)
                .build()
                .unwrap()
        };
        registry.add(edge("a_b", "a", "b")).unwrap();
        registry.add(edge("b_c", "b", "c")).unwrap();
        assert!(registry.would_cycle(&edge("c_a", "c", "a")));
        assert!(!registry.would_cycle(&edge("c_d", "c", "d")));
        // The builder already refuses source == target, so a self-edge
        // cannot even be constructed; `would_cycle` covers it too for the
        // deserialised path.
        assert!(
            RollupBuilder::new()
                .name("self")
                .source("a")
                .target("a")
                .bucket(chronix_core::timebucket::TimeBucket::fixed_ns(60))
                .aggregation(RollupAggFn::Avg)
                .build()
                .is_err()
        );
        assert_eq!(registry.rollups_rooted_at("a").len(), 2);
    }
}
