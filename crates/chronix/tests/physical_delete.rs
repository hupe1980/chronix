#![allow(clippy::unwrap_used, clippy::expect_used)]
//! Selective physical deletion through the public offline API.
use arrow::array::{Int64Array, UInt64Array};
use chronix::prelude::*;
use chronix::{Chronix, fields, tags};
use std::path::Path;

fn config(dir: &Path) -> ChronixConfig {
    ChronixConfig::builder().data_dir(dir).build().unwrap()
}
fn add(db: &Chronix, key: &SeriesKey, time: i64, v: f64) {
    db.insert(&Point::new(key.clone(), fields! {"v"=>v}, time).unwrap())
        .unwrap();
}
fn times(db: &Chronix, m: &str) -> Vec<i64> {
    let b = db
        .execute(
            &db.query()
                .measurement(m)
                .range(i64::MIN + 1, i64::MAX - 1)
                .build()
                .unwrap(),
        )
        .unwrap();
    let mut t = b
        .column_by_name(chronix_core::TIME_COLUMN)
        .and_then(|a| a.as_any().downcast_ref::<Int64Array>())
        .map(|a| a.values().to_vec())
        .unwrap_or_default();
    t.sort_unstable();
    t
}

/// 054-umbrella-edge-contract/SR-004, 054-umbrella-edge-contract/SR-005
#[test]
fn selective_receipt_preserves_neighbors_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    let target = SeriesKey::new("meter", tags! {"host"=>"a"}).unwrap();
    let sibling = SeriesKey::new("meter", tags! {"host"=>"a","zone"=>"west"}).unwrap();
    add(&db, &sibling, 1, 7.);
    add(&db, &target, 2, 8.);
    add(&db, &target, 3, 9.);
    let r = db.delete_series_physical(&target, 2, 2, None).unwrap();
    assert_eq!(
        (r.series, r.start_ns, r.end_ns, r.segments_skipped),
        (target, 2, 2, 0)
    );
    assert!(!r.segments.is_empty());
    assert!(!r.wal_files.is_empty());
    assert!(r.verified_at_ms > 0);
    for f in r.segments {
        assert!(!dir.path().join("segments").join(f).exists());
    }
    for f in r.wal_files {
        assert!(!dir.path().join("wal").join(f).exists());
    }
    let db = Chronix::open(config(dir.path())).unwrap();
    assert_eq!(times(&db, "meter"), vec![1, 3]);
}

/// 054-umbrella-edge-contract/SR-004, 054-umbrella-edge-contract/SR-005
#[test]
fn aggregate_bucket_recomputed_from_neighboring_series() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    let a = SeriesKey::new("meter", tags! {"host"=>"a"}).unwrap();
    let b = SeriesKey::new("meter", tags! {"host"=>"b"}).unwrap();
    add(&db, &a, 1, 10.);
    add(&db, &b, 2, 20.);
    db.create_rollup(
        chronix::RollupBuilder::new()
            .name("counts")
            .source("meter")
            .target("quarter")
            .every("15m")
            .aggregation(chronix::RollupAggFn::Count)
            .build()
            .unwrap(),
    )
    .unwrap();
    db.refresh_rollup("counts", 0, 10).unwrap();
    let r = db.delete_series_physical(&a, 1, 1, None).unwrap();
    assert_eq!(r.rollup_buckets, vec![("counts".into(), 0)]);
    let db = Chronix::open(config(dir.path())).unwrap();
    let batch = db
        .execute(
            &db.query()
                .measurement("quarter")
                .range(0, 20)
                .build()
                .unwrap(),
        )
        .unwrap();
    assert_eq!(
        batch
            .column_by_name("v_count")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        1
    );
}

/// 054-umbrella-edge-contract/SR-004
#[test]
fn refuses_incomplete_inventory_or_a_second_handle() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    let key = SeriesKey::new("meter", tags! {"host"=>"a"}).unwrap();
    add(&db, &key, 3, 9.);
    assert!(db.clone().delete_series_physical(&key, 3, 3, None).is_err());
    db.flush().unwrap();
    let old = db.segments()[0].path.clone();
    std::fs::copy(&old, old.with_file_name("orphan.csx")).unwrap();
    assert!(db.delete_series_physical(&key, 3, 3, None).is_err());
    let db = Chronix::open(config(dir.path())).unwrap();
    assert_eq!(times(&db, "meter"), vec![3]);
}

/// 054-umbrella-edge-contract/SR-004
#[test]
fn rejects_multiply_linked_history_without_losing_either_name() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    let key = SeriesKey::new("meter", tags! {"host"=>"a"}).unwrap();
    add(&db, &key, 3, 9.);
    db.flush().unwrap();
    let old = db.segments()[0].path.clone();
    let link = dir.path().join("independent.csx");
    std::fs::hard_link(&old, &link).unwrap();
    assert!(db.delete_series_physical(&key, 0, 9, None).is_err());
    assert!(old.is_file() && link.is_file());
    assert_eq!(
        times(&Chronix::open(config(dir.path())).unwrap(), "meter"),
        vec![3]
    );
}

/// 054-umbrella-edge-contract/SR-004, 054-umbrella-edge-contract/SR-005
#[test]
fn average_alone_cannot_prove_historical_source_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    let a = SeriesKey::new("meter", tags! {"host"=>"a"}).unwrap();
    let b = SeriesKey::new("meter", tags! {"host"=>"b"}).unwrap();
    add(&db, &a, 1, 0.);
    add(&db, &b, 2, 20.);
    add(&db, &b, 3, 10.);
    db.create_rollup(
        chronix::RollupBuilder::new()
            .name("mean")
            .source("meter")
            .target("quarter")
            .every("15m")
            .aggregation(chronix::RollupAggFn::Avg)
            .build()
            .unwrap(),
    )
    .unwrap();
    db.refresh_rollup("mean", 0, 10).unwrap();
    let err = db.delete_series_physical(&a, 1, 1, None).unwrap_err();
    assert!(err.to_string().contains("counts"));
    let db = Chronix::open(config(dir.path())).unwrap();
    assert_eq!(times(&db, "meter"), vec![1, 2, 3]);
}

/// 054-umbrella-edge-contract/SR-004, 054-umbrella-edge-contract/SR-005
#[cfg(feature = "object-store")]
#[tokio::test]
async fn local_parquet_and_archived_rollup_share_one_receipt() {
    use chronix::cold_archive::ArchiveConfig;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let dir = tempfile::tempdir().unwrap();
    let cold = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    let a = SeriesKey::new("meter", tags! {"host"=>"a"}).unwrap();
    let b = SeriesKey::new("meter", tags! {"host"=>"b"}).unwrap();
    add(&db, &a, 1, 10.);
    add(&db, &b, 2, 20.);
    db.create_rollup(
        chronix::RollupBuilder::new()
            .name("counts")
            .source("meter")
            .target("quarter")
            .every("15m")
            .aggregation(chronix::RollupAggFn::Count)
            .build()
            .unwrap(),
    )
    .unwrap();
    // Finalize the old source shard so the archiver can retire its raw rows.
    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    add(
        &db,
        &SeriesKey::new("heartbeat", tags! {}).unwrap(),
        now,
        1.,
    );
    db.flush().unwrap();
    db.materialise_rollups().unwrap();
    db.flush().unwrap();
    let archived = db
        .archive_cold_segments(&ArchiveConfig {
            remote_url: format!("file://{}/", cold.path().display()),
            cold_after: std::time::Duration::from_secs(86_400),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!((archived.failed, archived.objects), (0, 2));
    let stage = cold
        .path()
        .join("measurement=meter/shard=0/.chronix-rewrite");
    std::fs::write(&stage, b"interrupted archive replacement").unwrap();
    let r = db
        .delete_series_physical(&a, 1, 1, Some(cold.path()))
        .unwrap();
    assert_eq!(r.rollup_buckets, vec![("counts".into(), 0)]);
    assert_eq!(r.cold_files.len(), 2);
    assert!(!stage.exists());
    for f in r.cold_files {
        let file = std::fs::File::open(cold.path().join(&f)).unwrap();
        let batch = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(batch.num_rows(), 1);
        if f.starts_with("measurement=quarter") {
            assert_eq!(
                batch
                    .column_by_name("v_count")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .value(0),
                1
            );
        } else {
            assert_eq!(
                batch
                    .column_by_name("host")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow::array::StringArray>()
                    .unwrap()
                    .value(0),
                "b"
            );
        }
    }
}

/// 054-umbrella-edge-contract/SR-004
#[cfg(unix)]
#[test]
fn replacing_a_locked_root_cannot_redirect_a_physical_delete() {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("live");
    let db = Chronix::open(config(&live)).unwrap();
    let key = SeriesKey::new("meter", tags! {"host"=>"a"}).unwrap();
    add(&db, &key, 3, 9.);
    db.flush().unwrap();
    let moved = dir.path().join("original");
    std::fs::rename(&live, &moved).unwrap();
    let replacement = Chronix::open(config(&live)).unwrap();
    add(&replacement, &key, 4, 10.);
    assert!(db.delete_series_physical(&key, 0, 9, None).is_err());
    assert_eq!(times(&replacement, "meter"), vec![4]);
    assert_eq!(
        times(&Chronix::open(config(&moved)).unwrap(), "meter"),
        vec![3]
    );
}

/// 054-umbrella-edge-contract/SR-004
#[test]
fn rejects_archive_with_ambiguous_time_units_before_rewriting_hot_rows() {
    use arrow::{
        array::TimestampMicrosecondArray,
        datatypes::{DataType, Field, Schema, TimeUnit},
        record_batch::RecordBatch,
    };
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let cold = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    let key = SeriesKey::new("meter", tags! {"host"=>"a"}).unwrap();
    add(&db, &key, 1000, 9.);
    let shard = cold.path().join("measurement=meter/shard=0");
    std::fs::create_dir_all(&shard).unwrap();
    let role = chronix_engine::segment::metadata::roles::ARROW_ROLE_KEY;
    let schema = Arc::new(Schema::new(vec![
        Field::new(
            "_time",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        )
        .with_metadata(std::collections::HashMap::from([(
            role.to_owned(),
            String::from("timestamp"),
        )])),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(TimestampMicrosecondArray::from(vec![1]))],
    )
    .unwrap();
    let file = std::fs::File::create(shard.join("part-1-1.parquet")).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let error = db
        .delete_series_physical(&key, 1000, 1000, Some(cold.path()))
        .unwrap_err();
    assert!(error.to_string().contains("nanosecond"));
    assert_eq!(
        times(&Chronix::open(config(dir.path())).unwrap(), "meter"),
        vec![1000]
    );
}

/// 054-umbrella-edge-contract/SR-005
#[cfg(unix)]
#[test]
fn rewriting_private_segment_preserves_original_modes() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    let key = SeriesKey::new("meter", tags! {"host"=>"a"}).unwrap();
    add(&db, &key, 1, 7.);
    add(&db, &key, 2, 8.);
    db.flush().unwrap();
    let old = db.segments()[0].path.clone();
    std::fs::set_permissions(&old, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::set_permissions(
        old.with_extension("series"),
        std::fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    let receipt = db.delete_series_physical(&key, 1, 1, None).unwrap();
    assert_eq!(receipt.segments.len(), 1);
    let db = Chronix::open(config(dir.path())).unwrap();
    let new = db.segments()[0].path.clone();
    assert_eq!(new.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(
        new.with_extension("series")
            .metadata()
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o640
    );
}

/// 054-umbrella-edge-contract/SR-004, 054-umbrella-edge-contract/SR-005
#[test]
fn scratch_failure_keeps_intent_and_resume_clears_stale_query_files() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    let key = SeriesKey::new("meter", tags! {"host"=>"a"}).unwrap();
    add(&db, &key, 1, 7.);
    add(&db, &key, 2, 8.);
    let spill = dir.path().join("spill");
    std::fs::write(&spill, b"unexpected scratch root type").unwrap();
    assert!(db.delete_series_physical(&key, 1, 1, None).is_err());
    assert!(Chronix::open(config(dir.path())).is_err());
    assert!(spill.is_file());
    std::fs::remove_file(&spill).unwrap();
    std::fs::create_dir_all(spill.join("query-42")).unwrap();
    std::fs::write(
        spill.join("query-42/partial.arrow"),
        b"stale projected readings",
    )
    .unwrap();
    let receipt = Chronix::resume_physical_delete(config(dir.path()), None).unwrap();
    assert!(!receipt.segments.is_empty());
    assert!(!receipt.wal_files.is_empty());
    assert!(!spill.exists());
    assert_eq!(
        times(&Chronix::open(config(dir.path())).unwrap(), "meter"),
        vec![2]
    );
}
