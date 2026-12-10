#![allow(clippy::unwrap_used, clippy::expect_used)]
//! Erasure is complete under the same lock as open and resumes before replay.
use std::fs;
use std::path::Path;

use chronix::prelude::*;
use chronix::{DbError, RollupAggFn, RollupBuilder, fields, tags};

fn config(path: &Path) -> ChronixConfig {
    ChronixConfig::builder().data_dir(path).build().unwrap()
}

fn point(ts: i64) -> Point {
    Point::new(
        SeriesKey::new("watts", tags! {"house" => "home"}).unwrap(),
        fields! { "v" => 42i64 },
        ts,
    )
    .unwrap()
}

#[test]
fn erase_removes_live_history_and_preserves_independent_files() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    db.insert(&point(1)).unwrap();
    db.create_rollup(
        RollupBuilder::new()
            .name("hourly")
            .source("watts")
            .target("history")
            .every("1h")
            .aggregation(RollupAggFn::Max)
            .build()
            .unwrap(),
    )
    .unwrap();
    let latest = 10 * 86_400_000_000_000;
    db.insert(&point(latest)).unwrap();
    db.materialise_rollups().unwrap();
    let plan = db.query().measurement("history").build().unwrap();
    assert!(db.execute(&plan).unwrap().num_rows() > 0);
    let backup = dir.path().join("my-backup");
    db.backup(&backup).unwrap();
    db.insert(&point(latest + 1)).unwrap(); // unflushed WAL and memtable
    fs::create_dir_all(dir.path().join("spill/query")).unwrap();
    fs::write(dir.path().join("spill/query/result"), b"home").unwrap();
    fs::write(dir.path().join("unrelated"), b"preserve").unwrap();
    db.erase().unwrap();

    let mut names: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    names.sort();
    assert_eq!(names, ["LOCK", "my-backup", "unrelated"]);
    assert_eq!(fs::read(dir.path().join("LOCK")).unwrap(), b"");
    assert_eq!(fs::read(dir.path().join("unrelated")).unwrap(), b"preserve");
    let mut copy = config(&backup);
    copy.read_only = true;
    let snapshot = Chronix::open(copy).unwrap();
    assert!(snapshot.execute(&plan).unwrap().num_rows() > 0);
    let other_dir = tempfile::tempdir().unwrap();
    let other = Chronix::open(config(other_dir.path())).unwrap();
    assert!(matches!(
        other.backup(&backup),
        Err(DbError::LockFailed { .. })
    ));
    assert!(snapshot.execute(&plan).unwrap().num_rows() > 0);
    let reopened = Chronix::open(config(dir.path())).unwrap();
    assert!(reopened.list_rollups().unwrap().is_empty());
    assert!(reopened.schema("history").is_none());
    assert_eq!(reopened.execute(&plan).unwrap().num_rows(), 0);
    assert_eq!(reopened.statistics().series_count, 0);
    reopened.erase().unwrap();
}

// 053-database-erasure/SR-003
#[test]
fn erase_refuses_live_handles_and_closed_or_read_only_store() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    db.insert(&point(1)).unwrap();
    assert!(matches!(
        db.clone().erase(),
        Err(DbError::InvalidRequest(_))
    ));
    assert_eq!(db.statistics().series_count, 1);
    db.close().unwrap();
    let mut cfg = config(dir.path());
    cfg.read_only = true;
    let reader = Chronix::open(cfg.clone()).unwrap();
    let second = Chronix::open(cfg).unwrap();
    assert!(matches!(
        Chronix::open(config(dir.path())),
        Err(DbError::LockFailed { .. })
    ));
    assert!(matches!(reader.erase(), Err(DbError::ReadOnly { .. })));
    second.close().unwrap();
    let writer = Chronix::open(config(dir.path())).unwrap();
    assert!(matches!(db.erase(), Err(DbError::Closed)));
    assert_eq!(writer.statistics().series_count, 1);
    writer.erase().unwrap();
}

// 053-database-erasure/SR-005
#[test]
fn writable_reopen_finishes_interrupted_erasure_before_replay() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    db.insert(&point(1)).unwrap();
    db.flush().unwrap();
    // A non-directory in the spill slot forces a deterministic failure after
    // deleting the catalog, WAL, and segment tree. Reopening must resume
    // before creating any of those trees.
    fs::write(dir.path().join("spill"), b"obstruction").unwrap();
    assert!(db.erase().is_err());
    let report = chronix::inspect::inspect(dir.path(), Default::default()).unwrap();
    assert_eq!(report.state, chronix::inspect::DirState::ErasePending);
    assert!(Chronix::open(config(dir.path())).is_err());
    assert!(!dir.path().join("catalog").exists());
    let mut cfg = config(dir.path());
    cfg.read_only = true;
    assert!(Chronix::open(cfg).is_err());
    fs::remove_file(dir.path().join("spill")).unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    assert_eq!(db.statistics().series_count, 0);
    db.insert(&point(2)).unwrap();
    db.close().unwrap();
}

#[cfg(unix)]
// 053-database-erasure/SR-004
#[test]
fn erase_stays_with_the_locked_root_and_leaves_link_targets_intact() {
    use std::os::unix::fs::symlink;
    let parent = tempfile::tempdir().unwrap();
    let live = parent.path().join("live");
    let moved = parent.path().join("moved");
    let db = Chronix::open(config(&live)).unwrap();
    db.insert(&point(1)).unwrap();
    db.flush().unwrap();
    fs::rename(&live, &moved).unwrap();
    let replacement = Chronix::open(config(&live)).unwrap();
    replacement.insert(&point(2)).unwrap();
    replacement.flush().unwrap();
    symlink(live.join("segments"), moved.join("segments/other-store")).unwrap();
    db.erase().unwrap();
    assert!(!moved.join("segments").exists());
    replacement.close().unwrap();
    assert_eq!(
        Chronix::open(config(&live))
            .unwrap()
            .statistics()
            .series_count,
        1
    );
}

#[cfg(unix)]
#[test]
fn lock_links_cannot_overwrite_another_file() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("keep");
    let lock = dir.path().join("LOCK");
    fs::write(&target, b"preserve").unwrap();
    std::os::unix::fs::symlink(&target, &lock).unwrap();
    assert!(Chronix::open(config(dir.path())).is_err());
    fs::remove_file(&lock).unwrap();
    fs::hard_link(&target, &lock).unwrap();
    assert!(Chronix::open(config(dir.path())).is_err());
    assert_eq!(fs::read(target).unwrap(), b"preserve");
}

#[cfg(feature = "sql")]
#[test]
fn sql_session_must_release_its_reader_before_erase() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    let ctx = db.session_context();
    assert!(matches!(
        db.clone().erase(),
        Err(DbError::InvalidRequest(_))
    ));
    drop(ctx);
    drop(db.session_context());
    db.erase().unwrap();
}

// 053-database-erasure/SR-003
#[test]
fn closing_invalidates_lazy_file_reads_before_another_owner_can_erase() {
    let dir = tempfile::tempdir().unwrap();
    let writer = Chronix::open(config(dir.path())).unwrap();
    writer.insert(&point(1)).unwrap();
    writer.close().unwrap();
    for read_only in [true, false] {
        let mut cfg = config(dir.path());
        cfg.read_only = read_only;
        let db = Chronix::open(cfg).unwrap();
        let plan = db.query().measurement("watts").build().unwrap();
        let mut scan = db.execute_iter(&plan).unwrap();
        db.close().unwrap();
        let owner = Chronix::open(config(dir.path())).unwrap();
        db.close().unwrap();
        assert!(Chronix::open(config(dir.path())).is_err());
        owner.erase().unwrap();
        assert!(matches!(scan.next(), Some(Err(DbError::Closed))));
        let db = Chronix::open(config(dir.path())).unwrap();
        db.insert(&point(1)).unwrap();
        db.close().unwrap();
    }
}

// 053-database-erasure/SR-005
#[test]
fn read_only_open_refuses_committed_erase_before_the_first_unlink() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    db.insert(&point(1)).unwrap();
    db.close().unwrap();
    // The durable state at the crash boundary immediately after committing
    // erase intent. Both the catalog and its segment are still readable.
    fs::write(dir.path().join("LOCK"), b"chronix: erase live store v1\n").unwrap();
    let mut cfg = config(dir.path());
    cfg.read_only = true;
    assert!(matches!(
        Chronix::open(cfg),
        Err(DbError::InvalidRequest(_))
    ));
    assert_eq!(
        Chronix::open(config(dir.path()))
            .unwrap()
            .statistics()
            .series_count,
        0
    );
}

// 053-database-erasure/SR-003
#[test]
fn an_old_writer_cannot_mutate_the_next_owners_database() {
    let dir = tempfile::tempdir().unwrap();
    let old = Chronix::open(config(dir.path())).unwrap();
    old.insert(&point(1)).unwrap();
    old.close().unwrap();
    let next = Chronix::open(config(dir.path())).unwrap();
    assert!(matches!(
        old.flush_shard(chronix_core::ShardId(0)),
        Err(DbError::Closed)
    ));
    assert!(matches!(old.insert(&point(2)), Err(DbError::Closed)));
    assert!(matches!(
        old.drop_measurement("watts"),
        Err(DbError::Closed)
    ));
    assert!(matches!(old.gc(), Err(DbError::Closed)));
    next.erase().unwrap();
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[cfg(feature = "sql")]
#[test]
fn old_sql_handles_cannot_recreate_spill_after_erase() {
    let dir = tempfile::tempdir().unwrap();
    let old = Chronix::open(config(dir.path())).unwrap();
    old.close().unwrap();
    Chronix::open(config(dir.path())).unwrap().erase().unwrap();
    drop(old.session_context());
    assert!(matches!(old.sql("SELECT 1"), Err(DbError::Closed)));
    assert!(!dir.path().join("spill").exists());
}

#[test]
fn a_failed_close_keeps_the_lock_and_can_retry_the_flush() {
    let dir = tempfile::tempdir().unwrap();
    let db = Chronix::open(config(dir.path())).unwrap();
    db.insert(&point(1)).unwrap();
    let segments = dir.path().join("segments");
    let original = dir.path().join("original-segments");
    fs::rename(&segments, &original).unwrap();
    fs::write(&segments, b"blocked").unwrap();
    assert!(db.close().is_err());
    assert!(matches!(
        Chronix::open(config(dir.path())),
        Err(DbError::LockFailed { .. })
    ));
    fs::remove_file(&segments).unwrap();
    fs::rename(original, &segments).unwrap();
    db.close().unwrap();
    let saved = Chronix::open(config(dir.path())).unwrap();
    assert_eq!(saved.statistics().series_count, 1);
    saved.erase().unwrap();
}
