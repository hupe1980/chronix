//! Worker for scripts/edge-budget.py. Each phase runs in a fresh process.
use std::io::{BufRead, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use chronix::prelude::*;
use chronix::{Chronix, fields, tags};
use serde_json::{Value, json};

const SERIES: usize = 50;
const DAY: i64 = 86_400;
const HOUR: i64 = 3_600;
const STEP: i64 = 900;
const NS: i64 = 1_000_000_000;
const START: i64 = 20_000 * DAY + HOUR;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn config(path: &Path, shard_hours: u64) -> ChronixConfig {
    let mut cfg = ChronixConfig::small(path);
    // Short partitions bound the largest raw merge. Drive maintenance
    // explicitly at event-time boundaries in this accelerated workload.
    cfg.shard_duration = Duration::from_secs(shard_hours * HOUR as u64);
    cfg.ooo_shard_tolerance = 0;
    cfg.maintenance_interval = Duration::from_secs(86_400);
    cfg.measurement_retention
        .insert("raw".into(), Duration::from_secs(25 * 3600));
    cfg
}

fn keys(table: &str) -> Result<Vec<SeriesKey>> {
    (0..SERIES)
        .map(|id| {
            Ok(SeriesKey::new(
                table,
                tags! {"meter" => format!("m{id:02}")},
            )?)
        })
        .collect()
}

fn value(ts: i64, id: usize) -> f64 {
    // Smooth signal plus deterministic meter noise, rounded to 0.01 W.
    let noise = (ts as u64)
        .wrapping_mul(6364136223846793005)
        .rotate_right(23);
    (20_000.0 + 300.0 * id as f64 + (ts as f64 * 0.005).sin() * 2500.0 + (noise % 97) as f64)
        .round()
        / 100.0
}

fn history(db: &Chronix, days: i64) -> Result<()> {
    let meters = keys("quarter_hour")?;
    let mut batch = Vec::with_capacity(SERIES * 96);
    for ts in ((START - days * DAY)..(START - 25 * HOUR)).step_by(STEP as usize) {
        for (i, key) in meters.iter().enumerate() {
            batch.push(Point::new(
                key.clone(),
                fields! {"w_avg" => value(ts, i)},
                ts * NS,
            )?);
        }
        if batch.len() == SERIES * 96 {
            db.insert_batch(&batch)?.into_complete()?;
            batch.clear();
            db.flush()?;
        }
    }
    if !batch.is_empty() {
        db.insert_batch(&batch)?.into_complete()?;
        db.flush()?;
    }
    Ok(())
}

fn raw(db: &Chronix, start: i64, hours: i64, pace: bool) -> Result<(usize, usize)> {
    let clock = Instant::now();
    let meters = keys("raw")?;
    let mut compacted = 0;
    let mut aggregates = 0;
    for hour in 0..hours {
        let from = start + hour * HOUR;
        for ts in from..from + HOUR {
            if pace {
                let elapsed = Duration::from_secs((ts - start) as u64);
                std::thread::sleep(elapsed.saturating_sub(clock.elapsed()));
            }
            let batch: Vec<_> = meters
                .iter()
                .enumerate()
                .map(|(i, k)| Point::new(k.clone(), fields! {"w" => value(ts,i)}, ts * NS))
                .collect::<std::result::Result<_, _>>()?;
            db.insert_batch(&batch)?.into_complete()?;
            if (ts + 1) % STEP == 0 {
                db.flush()?;
            }
        }
        aggregates += db.refresh_rollup("quarter", from * NS, (from + HOUR) * NS - 1)?;
        compacted += db.compact()?;
    }
    Ok((compacted, aggregates))
}

fn count(db: &Chronix, table: &str, from: i64, to: i64) -> Result<usize> {
    let plan = db
        .query()
        .measurement(table)
        .range(from * NS, to * NS - 1)
        .build()?;
    let mut rows = 0;
    for batch in db.execute_iter(&plan)? {
        rows += batch?.num_rows();
    }
    Ok(rows)
}

/// Verify identity, payload, whole batches, and a contiguous acknowledged prefix.
fn recovered_rows(db: &Chronix, cut: &str) -> Result<usize> {
    use arrow::array::{Array, Int64Array, StringArray};
    let plan = db
        .query()
        .measurement(format!("cut_{cut}"))
        .range((START + DAY) * NS, (START + DAY + 4) * NS - 1)
        .build()?;
    let mut found = [[false; SERIES]; 4];
    for batch in db.execute_iter(&plan)? {
        let batch = batch?;
        let i64_column = |name| {
            batch
                .column_by_name(name)
                .and_then(|col| col.as_any().downcast_ref::<Int64Array>())
        };
        let values = i64_column("v").ok_or("missing cut payload")?;
        let times = i64_column(chronix_core::TIME_COLUMN).ok_or("missing cut timestamps")?;
        let meters = batch
            .column_by_name("meter")
            .and_then(|col| col.as_any().downcast_ref::<StringArray>())
            .ok_or("missing cut meter")?;
        if values.null_count() + times.null_count() + meters.null_count() != 0 {
            return Err("null in recovered witness".into());
        }
        for i in 0..batch.num_rows() {
            let time = times.value(i) - (START + DAY) * NS;
            let meter = usize::try_from(values.value(i))?;
            if time % NS != 0 || meter >= SERIES || meters.value(i) != format!("m{meter:02}") {
                return Err("recovered corrupt row".into());
            }
            let seen = &mut found[(time / NS) as usize][meter];
            if std::mem::replace(seen, true) {
                return Err("duplicate recovered row".into());
            }
        }
    }
    let rows = found.iter().flatten().filter(|v| **v).count();
    if rows % SERIES != 0
        || found
            .iter()
            .flatten()
            .enumerate()
            .any(|(i, &seen)| seen != (i < rows))
    {
        return Err("recovery left a hole or partial batch".into());
    }
    Ok(rows)
}

fn signal(report: &Value) -> Result<()> {
    println!("{report}");
    std::io::stdout().flush()?;
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line)?;
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let Some(phase) = args.next() else {
        println!("Run python3 scripts/edge-budget.py --binary PATH_TO_THIS_EXECUTABLE");
        return Ok(());
    };
    let path = args.next().ok_or("missing directory")?;
    let days: i64 = args.next().ok_or("missing history days")?.parse()?;
    let cut = args.next().unwrap_or_default();
    if !(3..=1095).contains(&days) {
        return Err("history days must be in 3..=1095".into());
    }
    let shard_hours: u64 = args.next().ok_or("missing shard hours")?.parse()?;
    if !(1..=24).contains(&shard_hours) {
        return Err("shard hours must be 1..=24".into());
    }
    let pace_day = args.next().is_some_and(|mode| mode == "paced");
    let mut cfg = config(Path::new(&path), shard_hours);
    cfg.measurement_retention.insert(
        "quarter_hour".into(),
        Duration::from_secs((days * DAY) as u64),
    );
    if cut == "per_batch_ack" {
        cfg.wal.fsync_policy = chronix_core::FsyncPolicy::PerBatch;
    }
    let opened = Instant::now();
    let db = Chronix::open(cfg)?;
    let open_ms = opened.elapsed().as_secs_f64() * 1000.0;
    let report = match phase.as_str() {
        "seed" => {
            history(&db, days)?;
            db.create_rollup(
                RollupBuilder::new()
                    .name("quarter")
                    .source("raw")
                    .target("quarter_hour")
                    .bucket(TimeBucket::fixed_ns(STEP * NS))
                    .aggregation(RollupAggFn::Avg)
                    .group_by("meter")
                    .build()?,
            )?;
            let (compactions, aggregates) = raw(&db, START - 25 * HOUR, 25, false)?;
            json!({"phase":"seed","compactions":compactions,"refreshed_rows":aggregates})
        }
        "day" => {
            let (compactions, aggregates) = raw(&db, START, 24, pace_day)?;
            db.enforce_configured_retention()?;
            db.gc()?;
            db.flush()?;
            if compactions == 0 {
                return Err("daily workload did not compact any segments".into());
            }
            json!({"phase":"day","raw_inserted":24*HOUR*SERIES as i64,"compactions":compactions,
                  "refreshed_rows":aggregates,"wal_fsyncs_before_close":db.statistics().wal_fsyncs})
        }
        "verify" => {
            let end = START + DAY;
            // Keep each query's decoded working set bounded. Verify the raw
            // window and both ends of the history, including expired neighbors.
            let mut rows = 0;
            for h in 0..25 {
                let t = end - (25 - h) * HOUR;
                rows += count(&db, "raw", t, t + HOUR)?;
            }
            if rows != 25 * HOUR as usize * SERIES {
                return Err("raw retention window incomplete".into());
            }
            let oldest = end - days * DAY;
            let mut history_rows = 0;
            for d in 0..days {
                history_rows += count(
                    &db,
                    "quarter_hour",
                    oldest + d * DAY,
                    oldest + (d + 1) * DAY,
                )?;
            }
            if history_rows != days as usize * 96 * SERIES {
                return Err(format!("aggregate window incomplete: {history_rows}").into());
            }
            let extra_raw = count(&db, "raw", START - 25 * HOUR, end - 25 * HOUR)?;
            let extra_aggregate = count(&db, "quarter_hour", START - days * DAY, oldest)?;
            json!({"phase":"verify","raw_rows":rows,"aggregate_rows":history_rows,
                   "raw_rows_before_window":extra_raw,"aggregate_rows_before_window":extra_aggregate})
        }
        "cut" => {
            let meters = keys(&format!("cut_{cut}"))?;
            let mut acks = 0;
            for i in 0..4 {
                let batch: Vec<_> = meters
                    .iter()
                    .enumerate()
                    .map(|(j, k)| {
                        Point::new(k.clone(), fields! {"v"=>j as i64}, (START + DAY + i) * NS)
                    })
                    .collect::<std::result::Result<_, _>>()?;
                acks += db.insert_batch(&batch)?.into_complete()?;
                if matches!(cut.as_str(), "flush" | "compaction") {
                    db.flush()?;
                }
            }
            if cut == "compaction" && db.compact()? == 0 {
                return Err("cut did not exercise compaction".into());
            }
            // The parent receives the count through a pipe and kills this
            // process before allowing any clean close.
            return signal(&json!({"phase":"cut","acknowledged":acks}));
        }
        "recover" => {
            let rows = recovered_rows(&db, &cut)?;
            json!({"phase":"recover","rows":rows,"open_ms":open_ms,
                   "first_query_ms_since_open_start":opened.elapsed().as_secs_f64()*1000.0,
                   "wal_records_replayed":db.wal_replayed_records()})
        }
        _ => return Err("unknown phase".into()),
    };
    db.close()?;
    signal(&report)
}
