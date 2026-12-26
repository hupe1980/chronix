//! Last-value cache: the newest row of each series that has been asked for.
//!
//! A write alone cannot say what a series' newest row is — it may be a late
//! one, with a newer row on disk. So the cache holds a series only once a
//! read has established the answer, and writes keep it current from there.
//!
//! The read runs while writes go on: [`LastValueCache::begin`] marks the
//! series *before* the read looks at the database, writes land in the mark,
//! and [`LastValueCache::finish`] takes the newer of the two. An eviction in
//! between removes the mark, and the read's answer is not kept.

use chronix_core::{Point, SeriesKey};
use dashmap::DashMap;

#[derive(Debug, Default)]
struct Slot {
    newest: Option<Point>,
    /// Whether a read has established that `newest` is the newest row.
    settled: bool,
}

impl Slot {
    fn offer(&mut self, point: &Point) {
        if self
            .newest
            .as_ref()
            .is_none_or(|held| point.timestamp() >= held.timestamp())
        {
            self.newest = Some(point.clone());
        }
    }
}

/// The newest row of each series that has been asked for.
#[derive(Debug, Default)]
pub struct LastValueCache {
    slots: DashMap<SeriesKey, Slot>,
}

impl LastValueCache {
    /// Record a write that is already visible to reads.
    pub fn update(&self, point: &Point) {
        if let Some(mut slot) = self.slots.get_mut(point.series_key()) {
            slot.offer(point);
        }
    }

    /// The newest row of `key`, if a read has established it.
    #[must_use]
    pub fn get(&self, key: &SeriesKey) -> Option<Point> {
        let slot = self.slots.get(key)?;
        slot.settled.then(|| slot.newest.clone()).flatten()
    }

    /// Announce that the caller is about to read the newest row of `key`.
    pub fn begin(&self, key: &SeriesKey) {
        self.slots.entry(key.clone()).or_default();
    }

    /// Settle what a read begun with [`begin`](Self::begin) found.
    pub fn finish(&self, key: &SeriesKey, found: Option<&Point>) {
        let Some(point) = found else {
            self.slots.remove_if(key, |_, slot| slot.newest.is_none());
            return;
        };
        if let Some(mut slot) = self.slots.get_mut(key) {
            // An equal timestamp written meanwhile overwrote what was read.
            if slot
                .newest
                .as_ref()
                .is_none_or(|held| point.timestamp() > held.timestamp())
            {
                slot.newest = Some(point.clone());
            }
            slot.settled = true;
        }
    }

    /// Forget one series.
    pub fn evict(&self, key: &SeriesKey) {
        self.slots.remove(key);
    }

    /// Keep only the series `keep` accepts, by canonical form.
    ///
    /// Called when retention has released series: the cache is a copy, and a
    /// device whose data has expired has no last value.
    pub fn retain_series(&self, keep: impl Fn(&str) -> bool) {
        self.slots.retain(|key, _| keep(key.canonical_form()));
    }

    /// Forget every series of a measurement.
    pub fn evict_measurement(&self, measurement: &str) {
        self.slots.retain(|key, _| key.measurement() != measurement);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronix_core::FieldValue;
    use std::collections::BTreeMap;

    fn point(ts: i64, v: f64) -> Point {
        let tags = BTreeMap::from([("host".to_string(), "a".to_string())]);
        let fields = BTreeMap::from([("v".to_string(), FieldValue::F64(v))]);
        Point::new(SeriesKey::new("cpu", tags).unwrap(), fields, ts).unwrap()
    }

    fn held(lvc: &LastValueCache) -> Option<i64> {
        lvc.get(point(0, 0.0).series_key()).map(|p| p.timestamp())
    }

    #[test]
    fn a_write_does_not_settle_a_series_nobody_read() {
        let lvc = LastValueCache::default();
        lvc.update(&point(10, 1.0));
        assert_eq!(held(&lvc), None);
    }

    #[test]
    fn a_write_during_the_read_wins_if_it_is_not_older() {
        let key = point(0, 0.0).series_key().clone();
        for (written, expected) in [(9, 10), (11, 11)] {
            let lvc = LastValueCache::default();
            lvc.begin(&key);
            lvc.update(&point(written, 1.0));
            assert_eq!(held(&lvc), None, "not settled before the read ends");
            lvc.finish(&key, Some(&point(10, 2.0)));
            assert_eq!(held(&lvc), Some(expected));
        }
        let lvc = LastValueCache::default();
        lvc.begin(&key);
        lvc.update(&point(10, 1.0));
        lvc.finish(&key, Some(&point(10, 2.0)));
        assert_eq!(lvc.get(&key), Some(point(10, 1.0)), "last write wins");
    }

    #[test]
    fn an_eviction_during_the_read_discards_its_answer() {
        let key = point(0, 0.0).series_key().clone();
        let lvc = LastValueCache::default();
        lvc.begin(&key);
        lvc.evict(&key);
        lvc.finish(&key, Some(&point(10, 1.0)));
        assert_eq!(held(&lvc), None);
    }

    #[test]
    fn asking_for_a_series_that_does_not_exist_keeps_nothing() {
        let key = point(0, 0.0).series_key().clone();
        let lvc = LastValueCache::default();
        lvc.begin(&key);
        lvc.finish(&key, None);
        assert!(lvc.slots.is_empty());
    }
}
