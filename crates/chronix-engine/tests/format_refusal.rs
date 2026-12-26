#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code may unwrap
//! Files written by chronix 0.7 carry format version 1 as today's do, in
//! another layout. Every reader refuses them by name, with the remedy.
//!
//! The fixtures in `tests/fixtures/gen1/` were written by 0.7 and are never
//! regenerated.

use std::path::{Path, PathBuf};

use chronix_core::WalError;
use chronix_engine::index::IndexError;
use chronix_engine::index::catalog::SegmentCatalog;
use chronix_engine::index::series_index::{self, SegmentStamp};
use chronix_engine::segment::SegmentError;
use chronix_engine::segment::reader::SegmentReader;
use chronix_engine::wal::{WalReader, scan_headers};

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/gen1")
        .join(name)
}

fn names_the_remedy(detail: &str) {
    assert!(
        detail.contains("older chronix") && detail.contains("re-ingest"),
        "{detail}"
    );
}

#[test]
fn a_0_7_segment_is_refused() {
    match SegmentReader::open(fixture("segment.csx")).map(drop) {
        Err(SegmentError::UnsupportedVersion { detail, .. }) => names_the_remedy(&detail),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_0_7_log_is_refused() {
    let log = fixture("wal_00000000000000000001.cxwl");
    for result in [
        WalReader::open(&log).map(drop),
        scan_headers(&log, 0).map(drop),
    ] {
        match result {
            Err(WalError::UnsupportedVersion { detail, .. }) => names_the_remedy(&detail),
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn a_0_7_catalog_snapshot_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::copy(
        fixture("manifest.snapshot.bin"),
        tmp.path().join("manifest.snapshot.bin"),
    )
    .unwrap();
    match SegmentCatalog::open(tmp.path()).map(drop) {
        Err(IndexError::UnsupportedVersion { detail }) => names_the_remedy(&detail),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_0_7_series_sidecar_is_refused() {
    let stamp = SegmentStamp {
        created_at: 0,
        row_count: 0,
        series_count: 0,
    };
    for result in [
        SegmentStamp::read(&fixture("segment.csx")).map(drop),
        series_index::read(&fixture("segment.csx"), stamp).map(drop),
    ] {
        match result {
            Err(IndexError::UnsupportedVersion { detail }) => names_the_remedy(&detail),
            other => panic!("{other:?}"),
        }
    }
}

/// The same for a file whose magic bytes are known and whose version is not.
#[test]
fn another_version_is_not_corruption() {
    let tmp = tempfile::tempdir().unwrap();
    let bump = |path: &Path| {
        let mut bytes = std::fs::read(path).unwrap();
        bytes[4] += 1;
        std::fs::write(path, bytes).unwrap();
    };

    let mut catalog = SegmentCatalog::open(tmp.path()).unwrap();
    catalog
        .set_measurement_pending_drop("cpu", 1)
        .expect("one record in the log");
    catalog.sync_manifest().unwrap();
    drop(catalog);
    bump(&tmp.path().join("manifest.wal"));
    let refused = SegmentCatalog::open(tmp.path()).map(drop);
    assert!(
        matches!(refused, Err(IndexError::UnsupportedVersion { .. })),
        "{refused:?}"
    );

    let stamp = SegmentStamp {
        created_at: 0,
        row_count: 0,
        series_count: 0,
    };
    let segment = tmp.path().join("segment.csx");
    series_index::write(&segment, &[], stamp).unwrap();
    bump(&series_index::sidecar_path(&segment));
    let refused = series_index::read(&segment, stamp).map(drop);
    assert!(
        matches!(refused, Err(IndexError::UnsupportedVersion { .. })),
        "{refused:?}"
    );
}
