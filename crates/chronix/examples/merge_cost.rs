//! What ingest, a flush, a memtable scan and a merge cost in time and heap.
//!
//! ```sh
//! cargo run --release --example merge_cost
//! ```

#![allow(clippy::unwrap_used)] // a measurement, not a pattern to copy

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use chronix::prelude::*;

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call is forwarded unchanged; the counters are the only addition.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        PEAK.fetch_max(live, Ordering::Relaxed);
        // SAFETY: the caller upholds `alloc`'s contract.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: `ptr` came from `alloc` with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn step<T>(name: &str, f: impl FnOnce() -> T) -> T {
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let start = Instant::now();
    let out = f();
    println!(
        "{name:<22} {:>8.0} ms   peak +{:>6.1} MiB",
        start.elapsed().as_secs_f64() * 1e3,
        (PEAK.load(Ordering::Relaxed) - before) as f64 / 1_048_576.0
    );
    out
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let db = Chronix::open(
        ChronixConfigBuilder::default()
            .data_dir(dir.path())
            .memtable_flush_threshold(512 * 1024 * 1024)
            .max_memtable_memory(1024 * 1024 * 1024)
            .build()?,
    )?;
    let base = 1_700_006_400_000_000_000_i64;
    let keys: Vec<SeriesKey> = (0..1_000)
        .map(|m| {
            SeriesKey::new(
                "power",
                BTreeMap::from([
                    ("meter".to_string(), format!("meter-{m:04}")),
                    ("site".to_string(), format!("site-{}", m % 20)),
                ]),
            )
        })
        .collect::<Result<_, _>>()?;
    for segment in 0..4_i64 {
        let points: Vec<Point> = (0..300_i64)
            .flat_map(|i| {
                keys.iter().enumerate().map(move |(m, key)| {
                    let t = segment * 300 + i;
                    let x = (t as f64 / 60.0).sin() * 100.0 + m as f64;
                    Point::new(
                        key.clone(),
                        BTreeMap::from([
                            ("w".to_string(), FieldValue::F64((x * 10.0).round() / 10.0)),
                            (
                                "v".to_string(),
                                FieldValue::F64(230.0 + (t % 7) as f64 / 10.0),
                            ),
                            ("wh".to_string(), FieldValue::I64(t * 40 + m as i64)),
                        ]),
                        base + t * 1_000_000_000,
                    )
                    .unwrap()
                })
            })
            .collect();
        step("insert 300k points", || {
            for batch in points.chunks(5_000) {
                db.insert_batch(batch).unwrap().into_complete().unwrap();
            }
        });
        if segment == 0 {
            let rows = step("scan the memtable", || {
                let query = db
                    .query()
                    .measurement("power")
                    .range(base, base + 60 * 1_000_000_000 - 1)
                    .build()
                    .unwrap();
                db.execute(&query).unwrap()
            });
            println!("  {} rows", rows.num_rows());
        }
        step("flush", || db.flush().unwrap());
    }
    step("merge 4 x 300k rows", || db.compact().unwrap());
    println!("segment bytes {}", db.disk_usage_bytes());
    step("delete one site", || {
        let _ = db
            .execute_delete(
                &db.delete_builder()
                    .measurement("power")
                    .tag("site", "site-3")
                    .build()
                    .unwrap(),
            )
            .unwrap();
    });
    Ok(())
}
