//! The write buffer: a concurrent skip list of rows not yet in a segment.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};

use arrow::record_batch::RecordBatch;
use chronix_core::{Point, SeriesKey, Timestamp};
use crossbeam_skiplist::SkipMap;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;

use super::batch::{BatchBuilder, MeasurementBatch};
use super::key::{Measurement, MemtableKey, Row, Series};
use crate::memtable::error::{MemtableError, Result};

/// A concurrent in-memory write buffer for time-series data.
///
/// Rows sit in a lock-free skip list ordered by series and time. What rows
/// have in common is stored once and shared: a series' tags, and the names of
/// the fields a row carries.
///
/// A second write to the same series and timestamp replaces the first.
pub struct Memtable {
    rows: SkipMap<MemtableKey, Row>,
    /// Every series held, by canonical form.
    series: DashMap<Arc<str>, Arc<Series>>,
    /// Every measurement held, by name.
    measurements: DashMap<Arc<str>, Arc<Measurement>>,
    /// Estimated bytes held.
    estimated_size: AtomicUsize,
    /// Minimum WAL sequence number covered by this memtable.
    min_wal_seq: AtomicU64,
    /// Maximum WAL sequence number covered by this memtable.
    max_wal_seq: AtomicU64,
    /// Oldest and newest timestamp ever inserted; `i64::MAX` / `i64::MIN`
    /// while empty. Rows are never removed, so the bounds never shrink.
    min_ts: AtomicI64,
    max_ts: AtomicI64,
    /// Whether this memtable has been frozen (read-only).
    frozen: AtomicBool,
}

impl std::fmt::Debug for Memtable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Memtable")
            .field("len", &self.rows.len())
            .field("series", &self.series.len())
            .field("estimated_size", &self.estimated_size())
            .field("min_wal_seq", &self.min_wal_seq())
            .field("max_wal_seq", &self.max_wal_seq())
            .field("frozen", &self.is_frozen())
            .finish_non_exhaustive()
    }
}

impl Memtable {
    /// Create a new empty memtable.
    #[must_use]
    pub fn new() -> Self {
        Self {
            rows: SkipMap::new(),
            series: DashMap::new(),
            measurements: DashMap::new(),
            estimated_size: AtomicUsize::new(0),
            min_wal_seq: AtomicU64::new(u64::MAX),
            max_wal_seq: AtomicU64::new(0),
            min_ts: AtomicI64::new(i64::MAX),
            max_ts: AtomicI64::new(i64::MIN),
            frozen: AtomicBool::new(false),
        }
    }

    /// Insert one point. See [`insert_batch`](Self::insert_batch).
    ///
    /// # Errors
    ///
    /// Returns [`MemtableError::Frozen`] if the memtable has been frozen.
    pub fn insert(&self, point: &Point) -> Result<()> {
        self.insert_batch(std::slice::from_ref(point))
    }

    /// Insert one point, and remember the WAL record it came from.
    ///
    /// # Errors
    ///
    /// Returns [`MemtableError::Frozen`] if the memtable has been frozen.
    pub fn insert_with_wal_seq(&self, point: &Point, wal_seq: u64) -> Result<()> {
        self.insert_batch_with_wal_seq(std::slice::from_ref(point), wal_seq)
    }

    /// Insert points. A point whose series and timestamp are already here
    /// replaces the older one.
    ///
    /// # Errors
    ///
    /// Returns [`MemtableError::Frozen`] if the memtable has been frozen.
    pub fn insert_batch(&self, points: &[Point]) -> Result<()> {
        if self.is_frozen() {
            return Err(MemtableError::Frozen);
        }
        if points.is_empty() {
            return Ok(());
        }
        let mut added = 0;
        let mut replaced = 0;
        let (mut oldest, mut newest) = (i64::MAX, i64::MIN);
        for point in points {
            let timestamp = point.timestamp();
            let series = self.series_of(point.series_key());
            let row = Row::of(point, &series.measurement);
            let appends = timestamp > series.newest.fetch_max(timestamp, Ordering::Relaxed);
            let key = MemtableKey::new(series, timestamp);
            if !appends && let Some(existing) = self.rows.get(&key) {
                replaced += existing.value().estimated_size();
            }
            added += row.estimated_size();
            self.rows.insert(key, row);
            oldest = oldest.min(timestamp);
            newest = newest.max(timestamp);
        }
        self.min_ts.fetch_min(oldest, Ordering::Relaxed);
        self.max_ts.fetch_max(newest, Ordering::Relaxed);
        self.estimated_size.fetch_add(added, Ordering::Relaxed);
        saturating_sub_relaxed(&self.estimated_size, replaced);
        Ok(())
    }

    /// Insert points, and remember the WAL record they came from.
    ///
    /// # Errors
    ///
    /// Returns [`MemtableError::Frozen`] if the memtable has been frozen.
    pub fn insert_batch_with_wal_seq(&self, points: &[Point], wal_seq: u64) -> Result<()> {
        self.insert_batch(points)?;
        // The maximum first: it is read only once a minimum is there.
        self.max_wal_seq.fetch_max(wal_seq, Ordering::AcqRel);
        self.min_wal_seq.fetch_min(wal_seq, Ordering::AcqRel);
        Ok(())
    }

    /// The oldest and newest timestamp held, or `None` while empty.
    #[must_use]
    pub fn time_bounds(&self) -> Option<(Timestamp, Timestamp)> {
        let min = self.min_ts.load(Ordering::Relaxed);
        let max = self.max_ts.load(Ordering::Relaxed);
        (min <= max).then_some((min, max))
    }

    /// The rows of one series within `[min_ts, max_ts]`, in time order.
    #[must_use]
    pub fn scan(&self, series_key: &SeriesKey, min_ts: Timestamp, max_ts: Timestamp) -> Vec<Point> {
        let mut points = Vec::new();
        if let Some(series) = self.series.get(series_key.canonical_form()) {
            self.for_each_row(&series, min_ts, max_ts, |key, row| {
                points.push(row.to_point(key));
            });
        }
        points
    }

    /// Every row, ordered by series and time.
    #[cfg(test)]
    fn scan_all(&self) -> Vec<Point> {
        self.rows
            .iter()
            .map(|entry| entry.value().to_point(entry.key()))
            .collect()
    }

    /// The rows of one measurement within `[min_ts, max_ts]` whose series is
    /// `wanted`, laid out like a segment. `None` if there is none.
    ///
    /// `wanted` is asked once per series, not once per row.
    ///
    /// # Errors
    ///
    /// Returns an error if the batch cannot be built.
    pub fn scan_measurement(
        &self,
        measurement: &str,
        wanted: &dyn Fn(&SeriesKey) -> bool,
        min_ts: Timestamp,
        max_ts: Timestamp,
    ) -> Result<Option<RecordBatch>> {
        let outside = |(oldest, newest)| newest < min_ts || max_ts < oldest;
        if self.time_bounds().is_none_or(outside) {
            return Ok(None);
        }
        let mut series = self.series_in(measurement);
        series.retain(|one| wanted(&one.key));
        // By canonical form: a segment is ordered so, and series that share
        // their first tags end up side by side.
        series.sort_unstable_by(|a, b| a.key.canonical_form().cmp(b.key.canonical_form()));
        let mut builder = BatchBuilder::new(&series);
        for one in &series {
            let before = builder.rows();
            self.for_each_row(one, min_ts, max_ts, |key, row| {
                builder.push_row(key.timestamp, row);
            });
            builder.end_series(one, builder.rows() - before);
        }
        if builder.rows() == 0 {
            return Ok(None);
        }
        let batch = builder.finish().map_err(|e| {
            MemtableError::Flush(format!("cannot build a batch of {measurement:?}: {e}"))
        })?;
        Ok(Some(batch))
    }

    fn for_each_row(
        &self,
        series: &Arc<Series>,
        min_ts: Timestamp,
        max_ts: Timestamp,
        mut f: impl FnMut(&MemtableKey, &Row),
    ) {
        if min_ts > max_ts {
            return;
        }
        let start = MemtableKey::new(Arc::clone(series), min_ts);
        let end = MemtableKey::new(Arc::clone(series), max_ts);
        for entry in self.rows.range(start..=end) {
            f(entry.key(), entry.value());
        }
    }

    fn series_in(&self, measurement: &str) -> Vec<Arc<Series>> {
        let found = self.measurements.get(measurement).map(|m| Arc::clone(&m));
        found.map_or_else(Vec::new, |m| m.series.read().clone())
    }

    /// The canonical form of every series this memtable holds.
    ///
    /// The cardinality budget counts what the database holds, and a memtable
    /// holds series no segment does yet.
    #[must_use]
    pub fn series_canonical_forms(&self) -> Vec<Arc<str>> {
        self.series.iter().map(|e| Arc::clone(e.key())).collect()
    }

    /// Hand every series' `(tag key, tag value)` pairs to `f`.
    ///
    /// The tag index is built at flush, so label discovery has to ask here
    /// too. A pair repeats for each series that has it.
    pub fn visit_tags(&self, mut f: impl FnMut(&str, &str)) {
        for entry in &self.series {
            for (key, value) in entry.value().key.tags() {
                f(key, value);
            }
        }
    }

    /// Rows held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether the memtable holds nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Estimated bytes held: rows, series and field names.
    #[must_use]
    pub fn estimated_size(&self) -> usize {
        self.estimated_size.load(Ordering::Relaxed)
    }

    /// The memtable's entry for a series, created on its first point.
    fn series_of(&self, key: &SeriesKey) -> Arc<Series> {
        if let Some(existing) = self.series.get(key.canonical_form()) {
            return Arc::clone(&existing);
        }
        let measurement = Arc::clone(
            &self
                .measurements
                .entry(Arc::from(key.measurement()))
                .or_default(),
        );
        match self.series.entry(Arc::from(key.canonical_form())) {
            Entry::Occupied(existing) => Arc::clone(existing.get()),
            Entry::Vacant(slot) => {
                let series = Arc::new(Series {
                    hash: key.hash_fnv(),
                    key: key.clone(),
                    measurement,
                    newest: AtomicI64::new(i64::MIN),
                });
                self.estimated_size
                    .fetch_add(series_size(key), Ordering::Relaxed);
                // Listed before it can be found, so that no row of the series
                // is ever invisible to a scan of the measurement.
                let mut listed = series.measurement.series.write();
                listed.push(Arc::clone(&series));
                drop(listed);
                slot.insert(Arc::clone(&series));
                series
            }
        }
    }

    /// The smallest WAL sequence number held, if any.
    #[must_use]
    pub fn min_wal_seq(&self) -> Option<u64> {
        let seq = self.min_wal_seq.load(Ordering::Acquire);
        (seq != u64::MAX).then_some(seq)
    }

    /// The largest WAL sequence number held, if any.
    #[must_use]
    pub fn max_wal_seq(&self) -> Option<u64> {
        self.min_wal_seq()
            .map(|_| self.max_wal_seq.load(Ordering::Acquire))
    }

    /// Whether this memtable has been frozen.
    #[must_use]
    pub fn is_frozen(&self) -> bool {
        self.frozen.load(Ordering::Acquire)
    }

    /// Refuse every later insert with [`MemtableError::Frozen`].
    pub fn freeze(&self) {
        self.frozen.store(true, Ordering::Release);
    }

    /// Every row as one Arrow batch per measurement, in segment order.
    ///
    /// # Errors
    ///
    /// Returns an error if a batch cannot be built. Nothing may be flushed
    /// then: the rows would be missing from the segment and gone from here.
    pub fn to_record_batches(&self) -> Result<Vec<MeasurementBatch>> {
        let mut names: Vec<Arc<str>> = self
            .measurements
            .iter()
            .map(|e| Arc::clone(e.key()))
            .collect();
        names.sort_unstable();
        let mut batches = Vec::with_capacity(names.len());
        for name in names {
            if let Some(batch) = self.scan_measurement(&name, &|_| true, i64::MIN, i64::MAX)? {
                batches.push(MeasurementBatch {
                    measurement: name.to_string(),
                    batch,
                });
            }
        }
        Ok(batches)
    }
}

impl Default for Memtable {
    fn default() -> Self {
        Self::new()
    }
}

/// Bytes one series takes, whatever its rows: the entry, its two map slots,
/// and the strings of its key.
fn series_size(key: &SeriesKey) -> usize {
    /// Counts and allocator rounding of one shared string.
    const STRING: usize = 24;
    let tags: usize = key
        .tags()
        .iter()
        .map(|(k, v)| 2 * (STRING + std::mem::size_of::<Arc<str>>()) + k.len() + v.len())
        .sum();
    std::mem::size_of::<Series>() + 160 + 2 * key.canonical_form().len() + tags
}

/// Subtract from an atomic counter, clamping at zero.
///
/// An explicit compare-exchange loop rather than `fetch_update`, which is
/// deprecated in favour of `try_update` — and `try_update` is newer than the
/// workspace's minimum supported Rust version.
fn saturating_sub_relaxed(counter: &std::sync::atomic::AtomicUsize, amount: usize) {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        match counter.compare_exchange_weak(
            current,
            current.saturating_sub(amount),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return,
            Err(actual) => current = actual,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memtable::testing::rows;
    use std::collections::BTreeMap;

    use chronix_core::FieldValue;

    fn make_point(measurement: &str, host: &str, ts: i64, value: f64) -> Point {
        let tags: BTreeMap<String, String> = [("host".to_string(), host.to_string())]
            .into_iter()
            .collect();
        let series_key = SeriesKey::new(measurement.to_string(), tags).unwrap();
        let fields: BTreeMap<String, FieldValue> = [("value".to_string(), FieldValue::F64(value))]
            .into_iter()
            .collect();
        Point::new(series_key, fields, ts).unwrap()
    }

    #[test]
    fn time_bounds_cover_single_and_batch_inserts() {
        let mt = Memtable::new();
        assert_eq!(mt.time_bounds(), None);
        mt.insert(&make_point("cpu", "a", 500, 1.0)).unwrap();
        assert_eq!(mt.time_bounds(), Some((500, 500)));
        mt.insert_batch(&[
            make_point("cpu", "a", 900, 1.0),
            make_point("cpu", "b", 100, 2.0),
        ])
        .unwrap();
        assert_eq!(mt.time_bounds(), Some((100, 900)));
    }

    #[test]
    fn insert_and_scan_all() {
        let mt = Memtable::new();
        mt.insert(&make_point("cpu", "a", 100, 1.0)).unwrap();
        mt.insert(&make_point("cpu", "a", 200, 2.0)).unwrap();
        mt.insert(&make_point("cpu", "a", 300, 3.0)).unwrap();

        let points = mt.scan_all();
        assert_eq!(points.len(), 3);
        assert_eq!(points[0].timestamp(), 100);
        assert_eq!(points[1].timestamp(), 200);
        assert_eq!(points[2].timestamp(), 300);
    }

    #[test]
    fn insert_and_scan_series() {
        let mt = Memtable::new();
        mt.insert(&make_point("cpu", "a", 100, 1.0)).unwrap();
        mt.insert(&make_point("cpu", "a", 200, 2.0)).unwrap();
        mt.insert(&make_point("cpu", "b", 150, 9.0)).unwrap();

        let key_a = SeriesKey::new(
            "cpu".to_string(),
            [("host".to_string(), "a".to_string())]
                .into_iter()
                .collect(),
        )
        .unwrap();

        let points = mt.scan(&key_a, 0, 300);
        assert_eq!(points.len(), 2);
        assert!(
            points
                .iter()
                .all(|p| p.series_key().tag("host") == Some("a"))
        );
    }

    #[test]
    fn scan_time_range() {
        let mt = Memtable::new();
        mt.insert(&make_point("cpu", "a", 100, 1.0)).unwrap();
        mt.insert(&make_point("cpu", "a", 200, 2.0)).unwrap();
        mt.insert(&make_point("cpu", "a", 300, 3.0)).unwrap();

        let key = SeriesKey::new(
            "cpu".to_string(),
            [("host".to_string(), "a".to_string())]
                .into_iter()
                .collect(),
        )
        .unwrap();

        let points = mt.scan(&key, 150, 250);
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].timestamp(), 200);
    }

    #[test]
    fn last_write_wins() {
        let mt = Memtable::new();
        mt.insert(&make_point("cpu", "a", 100, 1.0)).unwrap();
        mt.insert(&make_point("cpu", "a", 100, 99.0)).unwrap();

        let points = mt.scan_all();
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].field("value"), Some(&FieldValue::F64(99.0)));
    }

    #[test]
    fn empty_scan() {
        let mt = Memtable::new();
        let key = SeriesKey::new("cpu".to_string(), BTreeMap::new()).unwrap();
        let points = mt.scan(&key, 0, 1000);
        assert!(points.is_empty());
    }

    #[test]
    fn estimated_size_increases() {
        let mt = Memtable::new();
        assert_eq!(mt.estimated_size(), 0);
        mt.insert(&make_point("cpu", "a", 100, 1.0)).unwrap();
        assert!(mt.estimated_size() > 0);
        let size_after_one = mt.estimated_size();
        mt.insert(&make_point("cpu", "a", 200, 2.0)).unwrap();
        assert!(mt.estimated_size() > size_after_one);
    }

    #[test]
    fn wal_seq_tracking() {
        let mt = Memtable::new();
        assert_eq!(mt.min_wal_seq(), None);
        assert_eq!(mt.max_wal_seq(), None);

        mt.insert_with_wal_seq(&make_point("cpu", "a", 100, 1.0), 10)
            .unwrap();
        assert_eq!(mt.min_wal_seq(), Some(10));
        assert_eq!(mt.max_wal_seq(), Some(10));

        mt.insert_with_wal_seq(&make_point("cpu", "a", 200, 2.0), 5)
            .unwrap();
        assert_eq!(mt.min_wal_seq(), Some(5));
        assert_eq!(mt.max_wal_seq(), Some(10));

        mt.insert_with_wal_seq(&make_point("cpu", "a", 300, 3.0), 20)
            .unwrap();
        assert_eq!(mt.min_wal_seq(), Some(5));
        assert_eq!(mt.max_wal_seq(), Some(20));
    }

    #[test]
    fn freeze_prevents_inserts() {
        let mt = Memtable::new();
        mt.insert(&make_point("cpu", "a", 100, 1.0)).unwrap();
        mt.freeze();
        assert!(mt.is_frozen());

        let result = mt.insert(&make_point("cpu", "a", 200, 2.0));
        assert!(result.is_err());

        // Existing data is still readable
        let points = mt.scan_all();
        assert_eq!(points.len(), 1);
    }

    #[test]
    fn len_and_is_empty() {
        let mt = Memtable::new();
        assert!(mt.is_empty());
        assert_eq!(mt.len(), 0);

        mt.insert(&make_point("cpu", "a", 100, 1.0)).unwrap();
        assert!(!mt.is_empty());
        assert_eq!(mt.len(), 1);
    }

    #[test]
    fn multiple_series() {
        let mt = Memtable::new();
        mt.insert(&make_point("cpu", "a", 100, 1.0)).unwrap();
        mt.insert(&make_point("cpu", "b", 100, 2.0)).unwrap();
        mt.insert(&make_point("mem", "a", 100, 3.0)).unwrap();

        assert_eq!(mt.len(), 3);

        let all = mt.scan_all();
        assert_eq!(all.len(), 3);
    }

    #[test]
    fn concurrent_inserts() {
        use std::sync::Arc;
        use std::thread;

        let mt = Arc::new(Memtable::new());
        let mut handles = Vec::new();

        for thread_id in 0..4 {
            let mt = Arc::clone(&mt);
            handles.push(thread::spawn(move || {
                for i in 0..100 {
                    let ts = i64::from(thread_id * 1000 + i);
                    let host = format!("host-{thread_id}");
                    mt.insert(&make_point("cpu", &host, ts, ts as f64)).unwrap();
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        assert_eq!(mt.len(), 400);
        let all = mt.scan_all();
        assert_eq!(all.len(), 400);

        // Verify ordering: each series should be ordered by timestamp
        let mut prev_key: Option<(u64, i64)> = None;
        for p in &all {
            let key = (p.series_key().hash_fnv(), p.timestamp());
            if let Some(prev) = prev_key {
                assert!(key >= prev, "entries should be ordered");
            }
            prev_key = Some(key);
        }
    }

    #[test]
    fn a_measurement_scan_takes_only_what_is_asked_for() {
        let mt = Memtable::new();
        for (measurement, host, time) in [
            ("cpu", "b", 100),
            ("cpu", "b", 200),
            ("cpu", "a", 200),
            ("cpu", "a", 300),
            ("mem", "a", 200),
        ] {
            mt.insert(&make_point(measurement, host, time, time as f64))
                .unwrap();
        }
        let scan = |measurement, host: Option<&str>, from, to| {
            let wanted = |key: &SeriesKey| host.is_none_or(|h| key.tag("host") == Some(h));
            let batch = mt.scan_measurement(measurement, &wanted, from, to).unwrap();
            rows(&batch)
        };
        let row = |host: &str, time: i64| (host.to_owned(), time, time as f64);

        assert_eq!(
            scan("cpu", None, 200, 300),
            [row("a", 200), row("a", 300), row("b", 200)]
        );
        assert_eq!(
            scan("cpu", Some("b"), 0, 1000),
            [row("b", 100), row("b", 200)]
        );
        assert_eq!(scan("cpu", Some("c"), 0, 1000), []);
        assert_eq!(scan("cpu", None, 301, 1000), []);
        assert_eq!(scan("disk", None, 0, 1000), []);
    }

    /// Two series with one hash are two series, and their rows do not
    /// interleave.
    #[test]
    fn a_hash_collision_keeps_both_series() {
        let series = |host: &str| {
            Arc::new(Series {
                key: make_point("cpu", host, 0, 0.0).series_key().clone(),
                hash: 7,
                measurement: Arc::default(),
                newest: AtomicI64::new(0),
            })
        };
        let (a, b) = (series("a"), series("b"));
        let list = SkipMap::new();
        for (series, time) in [(&a, 2), (&b, 1), (&a, 1), (&b, 2)] {
            list.insert(MemtableKey::new(Arc::clone(series), time), ());
        }
        let order: Vec<_> = list
            .iter()
            .map(|e| {
                (
                    e.key().series.key.tag("host").unwrap().to_owned(),
                    e.key().timestamp,
                )
            })
            .collect();
        let expected = [("a", 1), ("a", 2), ("b", 1), ("b", 2)];
        assert!(order.iter().map(|(h, t)| (h.as_str(), *t)).eq(expected));
    }

    /// Rows with different fields share a batch; what a row lacks is null.
    #[test]
    fn batches_are_in_segment_order_and_pad_missing_fields() {
        use arrow::array::{Array, AsArray};
        let mt = Memtable::new();
        let point = |host: &str, field: &str, ts| {
            let key = make_point("cpu", host, 0, 0.0).series_key().clone();
            Point::new(key, [(field.to_string(), FieldValue::I64(ts))].into(), ts).unwrap()
        };
        mt.insert_batch(&[
            point("b", "y", 1),
            point("a", "x", 3),
            point("a", "y", 2),
            point("b", "x", 4),
        ])
        .unwrap();
        let batches = mt.to_record_batches().unwrap();
        let batch = &batches[0].batch;
        let names: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, [chronix_core::TIME_COLUMN, "host", "x", "y"]);
        let host: Vec<_> = batch
            .column(1)
            .as_string::<i32>()
            .iter()
            .flatten()
            .collect();
        assert_eq!(host, ["a", "a", "b", "b"]);
        let ints = |i: usize| -> Vec<Option<i64>> {
            batch
                .column(i)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .iter()
                .collect()
        };
        assert_eq!(ints(0), [Some(2), Some(3), Some(1), Some(4)]);
        assert_eq!(ints(2), [None, Some(3), None, Some(4)]);
        assert_eq!(ints(3), [Some(2), None, Some(1), None]);
        assert_eq!(batch.column(2).null_count(), 2);
    }

    #[test]
    fn insert_batch_basic() {
        let mt = Memtable::new();
        let points = vec![
            make_point("cpu", "a", 100, 1.0),
            make_point("cpu", "a", 200, 2.0),
            make_point("cpu", "b", 300, 3.0),
            make_point("mem", "a", 400, 4.0),
        ];
        mt.insert_batch(&points).unwrap();

        let all = mt.scan_all();
        assert_eq!(all.len(), 4);
    }

    #[test]
    fn insert_batch_overwrite() {
        let mt = Memtable::new();
        let initial = vec![
            make_point("cpu", "a", 100, 1.0),
            make_point("cpu", "a", 200, 2.0),
        ];
        mt.insert_batch(&initial).unwrap();

        // Overwrite same timestamps with new values
        let overwrite = vec![
            make_point("cpu", "a", 100, 10.0),
            make_point("cpu", "a", 200, 20.0),
        ];
        mt.insert_batch(&overwrite).unwrap();

        let all = mt.scan_all();
        assert_eq!(all.len(), 2);
        assert_eq!(
            *all[0].field("value").unwrap(),
            chronix_core::FieldValue::F64(10.0)
        );
        assert_eq!(
            *all[1].field("value").unwrap(),
            chronix_core::FieldValue::F64(20.0)
        );
    }

    #[test]
    fn insert_batch_frozen_fails() {
        let mt = Memtable::new();
        mt.freeze();
        let points = vec![make_point("cpu", "a", 100, 1.0)];
        assert!(mt.insert_batch(&points).is_err());
    }

    #[test]
    fn insert_batch_with_wal_seq_updates_range() {
        let mt = Memtable::new();
        let points = vec![
            make_point("cpu", "a", 100, 1.0),
            make_point("cpu", "a", 200, 2.0),
        ];
        mt.insert_batch_with_wal_seq(&points, 42).unwrap();
        assert_eq!(mt.min_wal_seq(), Some(42));
        assert_eq!(mt.max_wal_seq(), Some(42));
    }
}

/// The size estimate against the allocator's number, not against itself.
///
/// This is its own module because it installs a counting global allocator
/// for the whole test binary; that is cheap (two atomics per allocation)
/// and it is the only way to ask what a memtable *actually* costs.
#[cfg(test)]
mod calibration {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use chronix_core::{FieldValue, Point, SeriesKey};

    use super::Memtable;

    struct Counting;
    static LIVE: AtomicUsize = AtomicUsize::new(0);

    // Bytes allocated minus freed *on this thread*, so the other tests
    // running in parallel in this binary do not show up in the window.
    std::thread_local! {
        static THREAD_LIVE: std::cell::Cell<isize> = const { std::cell::Cell::new(0) };
    }

    fn thread_live() -> isize {
        THREAD_LIVE.with(std::cell::Cell::get)
    }

    // SAFETY: every operation is forwarded to the system allocator; the
    // counters are the only addition. The thread-local is `const`-initialised
    // so touching it never allocates, and `try_with` tolerates teardown.
    #[allow(unsafe_code)]
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            LIVE.fetch_add(layout.size(), Ordering::Relaxed);
            let _ = THREAD_LIVE.try_with(|c| c.set(c.get() + layout.size() as isize));
            // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract; `layout` is forwarded unchanged.
            unsafe { System.alloc(layout) }
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
            let _ = THREAD_LIVE.try_with(|c| c.set(c.get() - layout.size() as isize));
            // SAFETY: `ptr` came from `System.alloc` above with this same `layout`.
            unsafe { System.dealloc(ptr, layout) }
        }
    }

    #[global_allocator]
    static ALLOC: Counting = Counting;

    #[test]
    fn allocator_accounts_for_allocation_and_release() {
        let before = thread_live();
        let allocation = std::hint::black_box(vec![0u8; 1024]);
        assert_eq!(thread_live() - before, 1024);
        drop(allocation);
        assert_eq!(thread_live(), before);
    }

    /// A gateway's shape: 50 series, two fields, a few hundred points each.
    /// The estimate must land within a quarter of what the allocator says,
    /// what the memtable keeps of the points it was given included.
    #[test]
    fn the_estimate_tracks_the_allocator() {
        let keys: Vec<SeriesKey> = (0..50)
            .map(|m| {
                SeriesKey::new(
                    "power",
                    BTreeMap::from([
                        ("meter".to_string(), format!("m{m:02}")),
                        ("site".to_string(), "home".to_string()),
                    ]),
                )
                .unwrap()
            })
            .collect();
        let points = (0..400i64).flat_map(|s| {
            keys.iter().map(move |k| {
                Point::new(
                    k.clone(),
                    BTreeMap::from([
                        ("w".to_string(), FieldValue::F64(230.0 + s as f64)),
                        ("kwh".to_string(), FieldValue::F64(s as f64 / 1000.0)),
                    ]),
                    s * 1_000_000_000,
                )
                .unwrap()
            })
        });

        let before = thread_live();
        let mt = Memtable::new();
        for p in points {
            mt.insert(&p).unwrap();
        }
        let measured = usize::try_from(thread_live() - before).unwrap_or(0);
        let estimated = mt.estimated_size();
        let ratio = estimated as f64 / measured as f64;
        assert!(
            (0.75..=1.25).contains(&ratio),
            "estimate {estimated} B vs allocator {measured} B for {} points: ratio {ratio:.2} \
             ({:.0} B/point measured, {:.0} B/point estimated)",
            mt.len(),
            measured as f64 / mt.len() as f64,
            estimated as f64 / mt.len() as f64,
        );
        drop(mt);
    }

    fn value(kind: usize, seed: u64, text: usize) -> FieldValue {
        match kind % 5 {
            0 => FieldValue::F64(seed as f64 / 7.0),
            1 => FieldValue::I64(seed as i64),
            2 => FieldValue::U64(seed),
            3 => FieldValue::Bool(seed.is_multiple_of(2)),
            _ => FieldValue::String("x".repeat(text)),
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(24))]

        /// The same quarter, for any mix of series, points, tags and fields. A
        /// few thousand rows, because the maps' first allocations are part of
        /// what a small memtable costs and no estimate of its rows.
        #[test]
        fn the_estimate_tracks_the_allocator_for_any_shape(
            series in 1_usize..400,
            tags in 0_usize..6,
            tag_length in 1_usize..60,
            kinds in proptest::collection::vec(0_usize..5, 1..8),
            text in 0_usize..300,
        ) {
            let points = (6_000 / series).max(10);
            let memtable = Memtable::new();
            let before = thread_live();
            for s in 0..series {
                let tags: BTreeMap<String, String> = (0..tags)
                    .map(|t| (format!("tag{t}"), format!("{s:0tag_length$}")))
                    .collect();
                let tags = if tags.is_empty() {
                    BTreeMap::from([("s".to_owned(), s.to_string())])
                } else {
                    tags
                };
                for i in 0..points {
                    let fields = kinds
                        .iter()
                        .enumerate()
                        .map(|(f, &kind)| (format!("field{f}"), value(kind, i as u64, text)))
                        .collect();
                    let key = SeriesKey::new("m", tags.clone()).unwrap();
                    memtable.insert(&Point::new(key, fields, i as i64).unwrap()).unwrap();
                }
            }
            let measured = (thread_live() - before) as f64;
            let ratio = memtable.estimated_size() as f64 / measured;
            proptest::prop_assert!(
                (0.75..=1.25).contains(&ratio),
                "estimate / allocated = {ratio:.2} at {measured} bytes"
            );
        }
    }
}
