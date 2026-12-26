#![allow(clippy::unwrap_used, clippy::expect_used)] // test code may unwrap
//! A stored row keeps its identity through flush, merge, backup and a crash.
//!
//! What decides between two versions of a row, and whether a delete covers
//! it, is the order of segments and of WAL sequence numbers. Each test here
//! drives one path that could reorder or lose them.

use std::path::Path;
use std::time::Duration;

use chronix::prelude::*;
use chronix::{Chronix, fields, tags};
use tempfile::TempDir;

const SEC: i64 = 1_000_000_000;

fn config(dir: &Path) -> ChronixConfig {
    ChronixConfig::builder()
        .data_dir(dir)
        .wal_fsync_policy(FsyncPolicy::PerBatch)
        .maintenance_interval(Duration::ZERO)
        .build()
        .unwrap()
}

fn point(measurement: &str, i: i64, value: f64) -> Point {
    Point::new(
        SeriesKey::new(measurement, tags! { "host" => "a" }).unwrap(),
        fields! { "v" => value },
        i * SEC,
    )
    .unwrap()
}

fn values(db: &Chronix, measurement: &str) -> Vec<f64> {
    let plan = db
        .query()
        .measurement(measurement)
        .range(i64::MIN, i64::MAX)
        .build()
        .unwrap();
    db.execute_stream(&plan)
        .unwrap()
        .iter()
        .flat_map(|b| {
            let col = b.column_by_name("v").unwrap();
            (0..b.num_rows())
                .map(|i| chronix_query::extract_f64(col.as_ref(), i).unwrap())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A restored database starts with an empty WAL and a catalog that says
/// "everything up to N is in a segment". New records must be numbered after
/// N, or the next crash recovery skips them as already stored.
#[test]
fn a_write_after_a_restore_survives_a_crash() {
    let dir = TempDir::new().unwrap();
    let (data, backup) = (dir.path().join("db"), dir.path().join("backup"));
    let (restored, crashed) = (dir.path().join("restored"), dir.path().join("crashed"));

    let db = Chronix::open(config(&data)).unwrap();
    for i in 0..50 {
        db.insert(&point("cpu", i, 1.0)).unwrap();
    }
    db.backup(&backup).unwrap();
    db.close().unwrap();

    Chronix::restore(&backup, &restored).unwrap();
    let db = Chronix::open(config(&restored)).unwrap();
    db.insert(&point("cpu", 50, 2.0)).unwrap();
    // The state a power cut leaves: every acknowledged byte, and no close.
    copy_dir(&restored, &crashed);
    db.close().unwrap();
    let _ = std::fs::remove_file(crashed.join("LOCK"));

    let db = Chronix::open(config(&crashed)).unwrap();
    assert_eq!(values(&db, "cpu").len(), 51);
    db.close().unwrap();
}

/// Overwrite one row on every flush while merges run. The newest write wins
/// at every step, whichever segments have been merged by then.
#[test]
fn the_newest_write_wins_through_every_merge() {
    let dir = TempDir::new().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    for round in 0..40 {
        db.insert_batch(&[
            point("cpu", 1, f64::from(round)),
            point("cpu", 2 + i64::from(round), -1.0),
        ])
        .unwrap()
        .into_complete()
        .unwrap();
        db.compact().unwrap();
        assert_eq!(values(&db, "cpu")[0], f64::from(round), "round {round}");
    }
    db.close().unwrap();
}

/// Deletes race merges. A row whose delete was acknowledged never comes back.
#[test]
fn a_delete_during_a_merge_stays_deleted() {
    let dir = TempDir::new().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    for round in 0..30_i64 {
        for host in ["keep", "drop"] {
            let key = SeriesKey::new("cpu", tags! { "host" => host }).unwrap();
            let points: Vec<Point> = (0..200)
                .map(|i| {
                    let ts = (round * 200 + i) * 1_000_000;
                    Point::new(key.clone(), fields! { "v" => 1.0 }, ts).unwrap()
                })
                .collect();
            db.insert_batch(&points).unwrap().into_complete().unwrap();
        }
        std::thread::scope(|s| {
            let merge = s.spawn(|| db.compact().unwrap());
            let gone = tags! { "host" => "drop" };
            assert!(db.delete_series("cpu", &gone).unwrap().is_complete());
            merge.join().unwrap();
        });
        let plan = db
            .query()
            .measurement("cpu")
            .tag("host", "drop")
            .range(i64::MIN, i64::MAX)
            .build()
            .unwrap();
        assert_eq!(db.execute(&plan).unwrap().num_rows(), 0, "round {round}");
    }
    db.close().unwrap();
}
