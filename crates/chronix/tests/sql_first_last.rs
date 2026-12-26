#![allow(clippy::unwrap_used, clippy::expect_used)] // test code may unwrap
//! `first` and `last` answer with a reading. Two registers on one meter rarely
//! report in the same row, so the newest row is often null in the column that
//! was asked for.

use std::sync::Arc;

use chronix::prelude::*;
use chronix::{Chronix, fields, tags};

async fn row(ctx: &datafusion::prelude::SessionContext, sql: &str) -> String {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let table = arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string();
    let cells = table.lines().nth(3).unwrap_or_default().to_owned();
    cells.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[tokio::test]
async fn a_row_without_the_column_is_not_an_answer() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Chronix::open(ChronixConfig::small(dir.path())).unwrap());
    let key = SeriesKey::new("meter", tags! { "id" => "m" }).unwrap();
    // Many small segments, so partial states are merged as well.
    for i in 0..40i64 {
        let fields = if i == 0 || i == 39 {
            fields! { "volts" => 230.0 }
        } else {
            fields! { "kwh" => i as f64, "phase" => format!("p{i}") }
        };
        let point = Point::new(key.clone(), fields, i * 1_000_000_000).unwrap();
        db.insert(&point).unwrap();
        db.flush().unwrap();
    }
    let ctx = chronix::sql::create_session_context(db);
    assert_eq!(
        row(
            &ctx,
            "SELECT first(kwh, _time), last(kwh, _time), first(phase, _time), last(phase, _time) \
             FROM meter"
        )
        .await,
        "| 1.0 | 38.0 | p1 | p38 |"
    );
    assert_eq!(
        row(&ctx, "SELECT last(kwh, _time) FROM meter WHERE volts > 0").await,
        "| |",
        "a group with no reading has no last reading"
    );
}
