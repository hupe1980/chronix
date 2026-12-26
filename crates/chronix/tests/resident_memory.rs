//! What the engine's resident heap is made of, and what it costs to open.
//!
//! Two properties, both invisible to a test that only checks answers:
//! `DatabaseStatistics` reports every term of the resident heap and they sum;
//! and opening a database allocates kilobytes, because the CDC broadcast ring
//! — 7 MiB at the default capacity — is built on the first subscription
//! rather than at `open`.

#![allow(clippy::unwrap_used, clippy::expect_used)] // test code may unwrap

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use chronix::prelude::*;
use chronix::{fields, tags};

/// Counts live heap bytes, so the number is the program's rather than the
/// allocator's caching policy.
struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
/// The most `LIVE` has been since [`peak_of`] last reset it.
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: delegates every operation to the system allocator unchanged and
// only adds atomic bookkeeping around it.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let now = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        PEAK.fetch_max(now, Ordering::Relaxed);
        // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract; `layout` is forwarded unchanged.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: `ptr` came from `System.alloc` above with this same `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn live() -> usize {
    LIVE.load(Ordering::Relaxed)
}

/// How far the heap grows while `work` runs.
fn peak_of(work: impl FnOnce()) -> usize {
    let before = live();
    PEAK.store(before, Ordering::Relaxed);
    work();
    PEAK.load(Ordering::Relaxed) - before
}

/// The allocator counter is process-global and the harness is threaded, so a
/// test that measures a delta has to be the only one measuring. Without this
/// the tests read each other's allocations: a 1 024-event ring measured 7 MiB
/// because another test built a 65 536-event one at the same moment.
static MEASURING: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn measuring() -> std::sync::MutexGuard<'static, ()> {
    MEASURING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Opening a database allocates kilobytes, not megabytes.
///
/// An eagerly built CDC ring makes this 7 MiB — a quarter of a gateway's
/// whole budget, spent before the first point is written, for a feature the
/// deployment may never use.
#[test]
fn opening_a_database_does_not_allocate_megabytes() {
    let _guard = measuring();
    // The **default** config, whose CDC capacity is a server's 65 536 — an
    // eagerly allocated ring of that size is 7 MiB, so this is the
    // configuration that distinguishes lazy from eager. (`small()` caps the
    // capacity, which would mask the regression.)
    let dir = tempfile::tempdir().unwrap();
    let cfg = ChronixConfig::builder()
        .data_dir(dir.path())
        .build()
        .unwrap();
    assert_eq!(cfg.cdc_capacity, 65_536, "the default is a server's ring");

    let before = live();
    let db = Chronix::open(cfg).unwrap();
    let at_open = live().saturating_sub(before);

    // Measured: 1.1 MiB lazy (mostly the segment cache's frequency sketch,
    // which scales with the 512 MB default cache) against 8.1 MiB when the
    // ring is allocated eagerly. The bound sits between the two.
    assert!(
        at_open < 2 * 1024 * 1024,
        "opening allocated {:.1} MiB; the CDC ring is the usual cause — it must \
         stay lazy",
        at_open as f64 / (1024.0 * 1024.0)
    );
    db.close().unwrap();
}

/// The ring is allocated when something subscribes, and not before.
#[test]
fn the_cdc_ring_is_allocated_on_first_subscription() {
    let _guard = measuring();
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(
        ChronixConfig::builder()
            .data_dir(dir.path())
            .cdc_capacity(65_536)
            .build()
            .unwrap(),
    )
    .unwrap();

    let before = live();
    let sub = db.event_bus().subscribe();
    let ring = live().saturating_sub(before);

    assert!(
        ring > 1024 * 1024,
        "a 65 536-event ring is megabytes; got {ring} bytes — is the capacity \
         being honoured?"
    );
    drop(sub);
    db.close().unwrap();
}

/// A smaller capacity is a smaller ring — the knob does something.
#[test]
fn the_cdc_capacity_bounds_the_ring() {
    let _guard = measuring();
    let mut sizes = Vec::new();
    for capacity in [1_024, 16_384] {
        let dir = tempfile::tempdir().unwrap();
        let db = Chronix::open(
            ChronixConfig::builder()
                .data_dir(dir.path())
                .cdc_capacity(capacity)
                .build()
                .unwrap(),
        )
        .unwrap();
        let before = live();
        let sub = db.event_bus().subscribe();
        sizes.push(live().saturating_sub(before));
        drop(sub);
        db.close().unwrap();
    }
    assert!(
        sizes[1] > sizes[0] * 4,
        "a 16x capacity should be a far larger ring: {sizes:?}"
    );
}

/// The gateway preset picks a capacity sized for a gateway.
#[test]
fn the_small_preset_sizes_the_bus_for_a_gateway() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = ChronixConfig::small(dir.path());
    assert!(
        cfg.cdc_capacity <= 8_192,
        "the small preset must not carry a server's ring: {}",
        cfg.cdc_capacity
    );
}

/// Every term of the resident heap is reported, and they sum.
#[test]
fn the_resident_heap_is_reported_term_by_term() {
    let _guard = measuring();
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(ChronixConfig::small(dir.path())).unwrap();

    let key = SeriesKey::new("cpu", tags! { "host" => "h1" }).unwrap();
    let points: Vec<Point> = (0..5_000)
        .map(|i| {
            Point::new(
                key.clone(),
                fields! { "usage" => f64::from(i) },
                i64::from(i) * 1_000_000_000,
            )
            .unwrap()
        })
        .collect();
    assert!(db.insert_batch(&points).unwrap().is_complete());

    let s = db.statistics();
    assert_eq!(
        s.resident_memory_bytes(),
        s.memtable_memory_bytes + s.wal_buffer_bytes + s.catalog_memory_bytes,
        "the sum must be the sum"
    );

    // Each term is a real measurement, not a placeholder.
    assert!(s.memtable_memory_bytes > 0, "rows are in the memtable");
    assert!(s.wal_buffer_bytes > 0, "the WAL writer has a buffer");

    db.flush().unwrap();
    let s = db.statistics();
    assert!(
        s.catalog_memory_bytes > 0,
        "a flushed segment has a catalog entry"
    );
    db.close().unwrap();
}

/// A merge holds one decoded row group of each input, however long the inputs
/// are.
#[test]
fn a_merge_costs_the_same_however_many_rows_it_merges() {
    let _guard = measuring();
    // Four inputs of `groups` row groups each.
    let merge_peak = |groups: i64| {
        let dir = tempfile::tempdir().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(dir.path())
            .shard_duration(std::time::Duration::from_secs(1_000_000))
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        let key = SeriesKey::new("power", tags! { "meter" => "m" }).unwrap();
        let rows = groups * 65_536;
        for input in 0..4 {
            let points: Vec<Point> = (0..rows)
                .map(|i| {
                    let ts = (4 * i + input) * 1_000_000;
                    Point::new(key.clone(), fields! { "w" => (i % 977) as f64 }, ts).unwrap()
                })
                .collect();
            for chunk in points.chunks(10_000) {
                db.insert_batch(chunk).unwrap().into_complete().unwrap();
            }
            drop(points);
            db.flush().unwrap();
        }
        let peak = peak_of(|| assert!(db.compact().unwrap() > 0));
        db.close().unwrap();
        peak
    };
    let (short, long) = (merge_peak(1), merge_peak(4));
    assert!(
        long < short * 3 / 2,
        "merging four times the rows took {long} bytes, not {short}"
    );
}
