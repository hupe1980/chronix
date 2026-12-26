#![allow(clippy::unwrap_used, clippy::expect_used)] // test code may unwrap
//! A data directory in a layout this build does not read is refused with the
//! remedy, and left as it was found.
//!
//! The directories under `tests/fixtures/` were written by released builds
//! and are never regenerated: `gen1_dir` by 0.7, the `v0_13_*` pair by 0.13 —
//! one after `close()`, one as a power cut leaves it, before any catalog
//! snapshot exists.

use chronix::Chronix;
use chronix::prelude::*;

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let path = entry.path();
        let dest = to.join(entry.file_name());
        if path.is_dir() {
            copy_dir(&path, &dest);
        } else {
            std::fs::copy(&path, &dest).unwrap();
        }
    }
}

fn files(dir: &std::path::Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut out = std::collections::BTreeMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for entry in std::fs::read_dir(&d).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if entry.file_name() != "LOCK" {
                out.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    out
}

#[test]
fn a_directory_in_another_layout_is_refused_and_left_alone() {
    for fixture in ["gen1_dir", "v0_13_closed", "v0_13_running"] {
        let tmp = tempfile::tempdir().unwrap();
        copy_dir(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures")
                .join(fixture),
            tmp.path(),
        );
        let before = files(tmp.path());
        let err = Chronix::open(
            ChronixConfig::builder()
                .data_dir(tmp.path())
                .build()
                .unwrap(),
        )
        .err()
        .unwrap_or_else(|| panic!("{fixture} was opened"))
        .to_string();
        assert!(err.contains("re-ingest"), "{fixture}: no remedy in: {err}");
        for wrong in ["crc", "checksum", "corrupt", "damaged"] {
            assert!(
                !err.to_lowercase().contains(wrong),
                "{fixture}: a version mismatch reported as {wrong}: {err}"
            );
        }
        assert_eq!(files(tmp.path()), before, "{fixture} was modified");
    }
}
