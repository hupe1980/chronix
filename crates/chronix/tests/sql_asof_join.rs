#![allow(clippy::unwrap_used)]
//! `ASOF JOIN` through `Chronix::sql`, over data split between segments and
//! the memtable, so the join's ordering requirement is met by the plan rather
//! than by the way the rows happened to be written.

use arrow::array::{Array, AsArray};
use arrow::datatypes::{Float64Type, TimestampNanosecondType};
use chronix::prelude::*;
use chronix::{Chronix, fields, tags};

const S: i64 = 1_000_000_000;

fn put(db: &Chronix, measurement: &str, host: &str, second: i64, value: f64) {
    let key = SeriesKey::new(measurement, tags! { "host" => host }).unwrap();
    db.insert(&Point::new(key, fields! { "v" => value }, second * S).unwrap())
        .unwrap();
}

fn fixture(dir: &tempfile::TempDir) -> Chronix {
    let config = ChronixConfig::builder()
        .data_dir(dir.path())
        .build()
        .unwrap();
    let db = Chronix::open(config).unwrap();
    // Late rows land in a later segment than the rows they precede.
    put(&db, "mem", "a", 100, 100.0);
    put(&db, "cpu", "a", 105, 1.0);
    put(&db, "cpu", "b", 105, 2.0);
    db.flush().unwrap();
    put(&db, "mem", "a", 90, 90.0);
    put(&db, "mem", "b", 110, 210.0);
    put(&db, "cpu", "a", 95, 3.0);
    db.flush().unwrap();
    put(&db, "mem", "a", 120, 120.0);
    put(&db, "cpu", "a", 120, 4.0);
    put(&db, "cpu", "a", 200, 5.0);
    put(&db, "cpu", "a", 80, 6.0);
    db
}

/// `(host, second, matched value)` for every left row, in time order.
fn rows(db: &Chronix, sql: &str) -> Vec<(String, i64, Option<f64>)> {
    let mut out = Vec::new();
    for batch in db.sql(sql).unwrap() {
        let host =
            arrow::compute::cast(batch.column(0), &arrow::datatypes::DataType::Utf8).unwrap();
        let time = batch.column(1).as_primitive::<TimestampNanosecondType>();
        let value = batch.column(2).as_primitive::<Float64Type>();
        for i in 0..batch.num_rows() {
            out.push((
                host.as_string::<i32>().value(i).to_owned(),
                time.value(i) / S,
                value.is_valid(i).then(|| value.value(i)),
            ));
        }
    }
    out
}

fn row(host: &str, second: i64, value: Option<f64>) -> (String, i64, Option<f64>) {
    (host.to_owned(), second, value)
}

#[test]
fn each_left_row_meets_the_latest_earlier_row_of_its_series() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    let got = rows(
        &db,
        "SELECT c.host, c._time, m.v FROM cpu c ASOF JOIN mem m \
         MATCH_CONDITION (c._time >= m._time) ON c.host = m.host \
         ORDER BY c._time, c.host",
    );
    assert_eq!(
        got,
        vec![
            row("a", 80, None),
            row("a", 95, Some(90.0)),
            row("a", 105, Some(100.0)),
            row("b", 105, None),
            row("a", 120, Some(120.0)),
            row("a", 200, Some(120.0)),
        ]
    );
}

#[test]
fn the_condition_can_look_forward() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    let got = rows(
        &db,
        "SELECT c.host, c._time, m.v FROM cpu c ASOF JOIN mem m \
         MATCH_CONDITION (c._time <= m._time) ON c.host = m.host \
         ORDER BY c._time, c.host",
    );
    assert_eq!(
        got,
        vec![
            row("a", 80, Some(90.0)),
            row("a", 95, Some(100.0)),
            row("a", 105, Some(120.0)),
            row("b", 105, Some(210.0)),
            row("a", 120, Some(120.0)),
            row("a", 200, None),
        ]
    );
}

/// The nearest earlier row is the only candidate, so a tolerance is a
/// condition on the match and needs no syntax of its own.
#[test]
fn a_tolerance_is_a_case_over_the_match() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    let got = rows(
        &db,
        "SELECT c.host, c._time, \
                CASE WHEN c._time - m._time <= INTERVAL '5 seconds' THEN m.v END AS v \
         FROM cpu c ASOF JOIN mem m \
         MATCH_CONDITION (c._time >= m._time) ON c.host = m.host \
         WHERE c.host = 'a' ORDER BY c._time",
    );
    assert_eq!(
        got,
        vec![
            row("a", 80, None),
            row("a", 95, Some(90.0)),
            row("a", 105, Some(100.0)),
            row("a", 120, Some(120.0)),
            row("a", 200, None),
        ]
    );
}
