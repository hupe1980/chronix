#![allow(clippy::unwrap_used, clippy::expect_used)] // test code may unwrap
//! A tier that has outlived its raw data is the only record of that time.
//! Nothing that happens to the source afterwards may take it away, and the
//! rollup view must say the same thing before a repair as after it.

use chronix::prelude::*;
use chronix::rollup::{RollupAggFn, RollupBuilder};
use chronix::{Chronix, DbError, fields, tags};
use std::time::Duration;

const SECOND: i64 = 1_000_000_000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;

fn open(dir: &std::path::Path) -> Chronix {
    Chronix::open(
        ChronixConfig::builder()
            .data_dir(dir)
            .maintenance_interval(Duration::ZERO)
            .build()
            .unwrap(),
    )
    .unwrap()
}

fn tier(db: &Chronix, name: &str, source: &str, width: i64) {
    db.create_rollup(
        RollupBuilder::new()
            .name(name)
            .source(source)
            .target(name)
            .bucket(TimeBucket::fixed_ns(width))
            .retention_ns(i64::MAX / 4)
            .aggregation(RollupAggFn::Sum)
            .group_by("h")
            .build()
            .unwrap(),
    )
    .unwrap();
}

fn point(measurement: &str, host: &str, ts: i64, v: f64) -> Point {
    Point::new(
        SeriesKey::new(measurement, tags! { "h" => host }).unwrap(),
        fields! { "v" => v },
        ts,
    )
    .unwrap()
}

/// One reading of 1.0 a minute for `minutes` minutes.
fn minutes(host: &str, from: i64, minutes: i64) -> Vec<Point> {
    (0..minutes)
        .map(|i| point("raw", host, from + i * MINUTE, 1.0))
        .collect()
}

fn view(db: &Chronix, name: &str, from: i64, to: i64) -> Vec<(i64, f64)> {
    let batch = db.rollup(name, from, to).unwrap();
    let field = batch
        .schema()
        .fields()
        .iter()
        .find(|f| f.name().starts_with("v_"))
        .unwrap()
        .name()
        .clone();
    let time = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap();
    let value = batch
        .column_by_name(&field)
        .unwrap()
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .unwrap();
    (0..batch.num_rows())
        .map(|i| (time.value(i), value.value(i)))
        .collect()
}

/// Two hours of raw data, tiered to the hour, then expired.
fn expired(dir: &std::path::Path) -> Chronix {
    let db = open(dir);
    tier(&db, "hourly", "raw", HOUR);
    db.insert_batch(&minutes("a", 0, 120))
        .unwrap()
        .into_complete()
        .unwrap();
    db.flush().unwrap();
    db.insert(&point("clock", "x", 20 * HOUR, 0.0)).unwrap();
    db.flush().unwrap();
    let dropped = db.enforce_retention(Duration::from_nanos(1)).unwrap();
    assert_eq!(dropped.segments_deleted, 2, "one raw segment per shard");
    assert_eq!(view(&db, "hourly", 0, 2 * HOUR), HISTORY);
    db
}

const HISTORY: &[(i64, f64)] = &[(0, 60.0), (HOUR, 60.0)];

#[test]
fn a_late_arrival_does_not_erase_a_bucket_whose_raw_data_has_expired() {
    let dir = tempfile::tempdir().unwrap();
    let db = expired(dir.path());
    db.backfill(&[point("raw", "a", 5 * MINUTE, 1.0)])
        .unwrap()
        .into_complete()
        .unwrap();
    db.materialise_rollups().unwrap();
    assert_eq!(view(&db, "hourly", 0, 2 * HOUR), HISTORY);
}

#[test]
fn a_delete_of_one_series_does_not_erase_the_history_of_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let db = expired(dir.path());
    db.backfill(&minutes("b", 21 * HOUR, 3))
        .unwrap()
        .into_complete()
        .unwrap();
    db.insert(&point("clock", "x", 40 * HOUR, 0.0)).unwrap();
    db.materialise_rollups().unwrap();
    let outcome = db.delete_series("raw", &tags! { "h" => "b" }).unwrap();
    assert_eq!(outcome.series_tombstoned, 1);
    db.materialise_rollups().unwrap();
    assert_eq!(view(&db, "hourly", 0, 30 * HOUR), HISTORY);
}

#[test]
fn a_refresh_of_expired_input_is_refused_and_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    expired(dir.path()).close().unwrap();
    let db = open(dir.path());
    let refused = db.refresh_rollup("hourly", 0, HOUR);
    assert!(
        matches!(&refused, Err(DbError::InvalidRequest(m)) if m.contains("expired")),
        "{refused:?}"
    );
    assert_eq!(view(&db, "hourly", 0, 2 * HOUR), HISTORY);
    // Later buckets are still complete and still refreshable.
    db.refresh_rollup("hourly", 2 * HOUR, 3 * HOUR).unwrap();
}

/// The unfinished tail of a tier fed by another tier comes from *that
/// tier's* view. Reading only what the lower tier has stored ends the chart
/// at the lower watermark.
#[test]
fn the_view_of_a_chained_tier_reaches_the_newest_reading() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    tier(&db, "hourly", "raw", HOUR);
    tier(&db, "four_hourly", "hourly", 4 * HOUR);
    db.insert_batch(&minutes("a", 0, 6 * 60))
        .unwrap()
        .into_complete()
        .unwrap();
    let whole = vec![(0, 240.0), (4 * HOUR, 120.0)];
    assert_eq!(view(&db, "four_hourly", 0, 8 * HOUR), whole);
    db.materialise_rollups().unwrap();
    assert_eq!(view(&db, "four_hourly", 0, 8 * HOUR), whole);
}

#[test]
fn the_view_shows_a_late_arrival_before_the_repair_has_run() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    tier(&db, "hourly", "raw", HOUR);
    tier(&db, "four_hourly", "hourly", 4 * HOUR);
    db.insert_batch(&minutes("a", 0, 60))
        .unwrap()
        .into_complete()
        .unwrap();
    db.insert(&point("clock", "x", 20 * HOUR, 0.0)).unwrap();
    db.materialise_rollups().unwrap();
    db.backfill(&[point("raw", "a", 30 * SECOND, 40.0)])
        .unwrap()
        .into_complete()
        .unwrap();
    for name in ["hourly", "four_hourly"] {
        assert_eq!(view(&db, name, 0, HOUR - 1), [(0, 100.0)], "{name}");
    }
    db.materialise_rollups().unwrap();
    for name in ["hourly", "four_hourly"] {
        assert_eq!(view(&db, name, 0, HOUR - 1), [(0, 100.0)], "{name}");
    }
}

#[test]
fn two_rollups_cannot_share_a_target() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    tier(&db, "hourly", "raw", HOUR);
    let second = RollupBuilder::new()
        .name("other")
        .source("raw")
        .target("hourly")
        .bucket(TimeBucket::fixed_ns(MINUTE))
        .aggregation(RollupAggFn::Sum)
        .build()
        .unwrap();
    assert!(matches!(
        db.create_rollup(second),
        Err(DbError::InvalidRequest(_))
    ));
}
