#![allow(clippy::unwrap_used, clippy::expect_used)] // test code may unwrap
//! A query sees rows, not segments.
//!
//! Which columns it asks for, and how the rows are spread over segments and
//! the memtable, must not change which rows it gets or what they hold.

use std::path::Path;
use std::time::Duration;

use arrow::array::{Array, RecordBatch, StringArray};
use chronix::prelude::*;
use chronix::{Chronix, tags};
use tempfile::TempDir;

const SEC: i64 = 1_000_000_000;
const HOUR: i64 = 3_600 * SEC;

fn open(dir: &Path) -> Chronix {
    Chronix::open(
        ChronixConfig::builder()
            .data_dir(dir)
            .maintenance_interval(Duration::ZERO)
            .build()
            .unwrap(),
    )
    .unwrap()
}

fn put(
    db: &Chronix,
    tags: std::collections::BTreeMap<String, String>,
    ts: i64,
    field: &str,
    v: f64,
) {
    let key = SeriesKey::new("cpu", tags).unwrap();
    let fields = std::collections::BTreeMap::from([(field.to_string(), FieldValue::F64(v))]);
    db.insert(&Point::new(key, fields, ts).unwrap()).unwrap();
}

fn column(batch: &RecordBatch, name: &str) -> Vec<Option<f64>> {
    let col = batch.column_by_name(name).unwrap();
    (0..batch.num_rows())
        .map(|i| chronix_query::extract_f64(col.as_ref(), i))
        .collect()
}

/// Two hosts report at the same instant. Asking for the value alone must not
/// make them one series.
#[test]
fn projecting_a_field_keeps_series_apart() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    put(&db, tags! { "host" => "a" }, SEC, "v", 1.0);
    db.flush().unwrap();
    put(&db, tags! { "host" => "b" }, SEC, "v", 2.0);
    let plan = db
        .query()
        .measurement("cpu")
        .field("v")
        .range(0, HOUR)
        .build()
        .unwrap();
    let mut got = column(&db.execute(&plan).unwrap(), "v");
    got.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(got, [Some(1.0), Some(2.0)]);
}

/// A delete is matched by series, so it must hold for a query that does not
/// select the series' tags.
#[test]
fn projecting_a_field_does_not_undo_a_delete() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    put(&db, tags! { "host" => "a" }, SEC, "v", 1.0);
    put(&db, tags! { "host" => "b" }, SEC, "v", 2.0);
    assert!(
        db.delete_series("cpu", &tags! { "host" => "a" })
            .unwrap()
            .is_complete()
    );
    let plan = db
        .query()
        .measurement("cpu")
        .field("v")
        .range(0, HOUR)
        .build()
        .unwrap();
    assert_eq!(column(&db.execute(&plan).unwrap(), "v"), [Some(2.0)]);
}

/// A measurement gains a field that sorts before the old one. Rows from both
/// sides of the change come back under the right names.
#[test]
fn a_new_column_does_not_shift_the_old_ones() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    put(&db, tags! { "host" => "a" }, SEC, "m", 1.0);
    db.flush().unwrap();
    put(&db, tags! { "host" => "a" }, 5 * HOUR, "b", 2.0);
    db.flush().unwrap();
    let plan = db
        .query()
        .measurement("cpu")
        .range(0, 10 * HOUR)
        .build()
        .unwrap();
    let batch = db.execute(&plan).unwrap();
    assert_eq!(column(&batch, "m"), [Some(1.0), None]);
    assert_eq!(column(&batch, "b"), [None, Some(2.0)]);

    let sum = db
        .query()
        .measurement("cpu")
        .aggregate(AggFn::Sum)
        .group_by(&["host"])
        .range(0, 10 * HOUR)
        .build()
        .unwrap();
    let batch = db.execute(&sum).unwrap();
    let sums: Vec<Option<f64>> = batch
        .schema()
        .fields()
        .iter()
        .zip(batch.columns())
        .filter(|(f, _)| f.name() != "host")
        .map(|(_, c)| chronix_query::extract_f64(c.as_ref(), 0))
        .collect();
    assert_eq!(
        sums.len(),
        2,
        "both fields are aggregated: {:?}",
        batch.schema()
    );
    assert!(
        sums.contains(&Some(1.0)) && sums.contains(&Some(2.0)),
        "{sums:?}"
    );
}

/// A correction replaces a value. A filter that only the old value satisfies
/// must not find it, although the segment holding the correction can be
/// skipped on its statistics alone.
#[cfg(feature = "sql")]
#[tokio::test]
async fn a_filter_does_not_resurrect_a_corrected_value() {
    let dir = TempDir::new().unwrap();
    let db = std::sync::Arc::new(open(dir.path()));
    put(&db, tags! { "host" => "a" }, SEC, "v", 100.0);
    db.flush().unwrap();
    put(&db, tags! { "host" => "a" }, SEC, "v", 1.0);
    db.flush().unwrap();
    let ctx = chronix::sql::create_session_context(std::sync::Arc::clone(&db));
    let rows: usize = ctx
        .sql("SELECT v FROM cpu WHERE v > 50")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(rows, 0);
}

/// `present` asks which rows hold the field now. A newer version of the row
/// that dropped the field answers for it.
#[test]
fn presence_is_asked_of_the_newest_version() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    put(&db, tags! { "host" => "a" }, SEC, "v", 1.0);
    db.flush().unwrap();
    put(&db, tags! { "host" => "a" }, SEC, "w", 2.0);
    put(&db, tags! { "host" => "b" }, SEC, "v", 3.0);
    db.flush().unwrap();
    let plan = db
        .query()
        .measurement("cpu")
        .field("host")
        .present("v")
        .range(0, HOUR)
        .build()
        .unwrap();
    let batch = db.execute(&plan).unwrap();
    let hosts = batch
        .column_by_name("host")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        (0..hosts.len()).map(|i| hosts.value(i)).collect::<Vec<_>>(),
        ["b"]
    );
}

/// The newest value is found with every type it holds, for exactly the
/// series named, whether the cache or the segments answer.
#[test]
fn last_value_reads_what_a_query_reads() {
    let dir = TempDir::new().unwrap();
    let written = Point::new(
        SeriesKey::new("cpu", tags! { "host" => "a" }).unwrap(),
        std::collections::BTreeMap::from([
            (
                "d".to_string(),
                FieldValue::Decimal(chronix_core::Decimal::new(12_345, 2).unwrap()),
            ),
            ("v".to_string(), FieldValue::F64(1.5)),
        ]),
        SEC,
    )
    .unwrap();
    let db = open(dir.path());
    db.insert(&written).unwrap();
    // The same host with one tag more is another series, and it is newer.
    put(
        &db,
        tags! { "host" => "a", "rack" => "r1" },
        2 * SEC,
        "v",
        9.0,
    );
    db.close().unwrap();
    let db = open(dir.path());
    let got = db.last_value("cpu", &tags! { "host" => "a" }).unwrap();
    assert_eq!(got, Some(written));
}
