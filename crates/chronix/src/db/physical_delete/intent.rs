//! An operator-supplied archive root is always required again on resume.
use std::io::{ErrorKind, Read, Write};
use std::path::Path;

use cap_fs_ext::{FollowSymlinks, OpenOptionsFollowExt};
use cap_std::fs::{Dir, OpenOptions};

use super::{PhysicalDeleteReceipt, Selection, invalid};
use crate::error::Result;

const MARKER: &str = "physical-delete-v1.intent";
const STAGE: &str = "physical-delete-v1.stage";

#[derive(serde::Deserialize, serde::Serialize)]
pub(super) struct Intent {
    pub(super) archive_id: Option<(u64, u64)>,
    pub(super) receipt: PhysicalDeleteReceipt,
    pub(super) work: Vec<Selection>,
}

fn directory(path: &Path) -> Result<Dir> {
    Ok(cap_fs_ext::DirExt::open_dir_nofollow(
        &Dir::open_ambient_dir(path, cap_std::ambient_authority())?,
        "catalog",
    )?)
}

pub(in crate::db) fn exists(path: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(path.join("catalog").join(MARKER)) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn load(path: &Path) -> Result<Option<Intent>> {
    let dir = directory(path)?;
    match dir.open_with(
        MARKER,
        OpenOptions::new().read(true).follow(FollowSymlinks::No),
    ) {
        Ok(mut f) => {
            let mut bytes = Vec::new();
            f.read_to_end(&mut bytes)?;
            let (payload, check) = bytes
                .split_at_checked(
                    bytes
                        .len()
                        .checked_sub(4)
                        .ok_or_else(|| invalid("truncated physical-delete intent"))?,
                )
                .ok_or_else(|| invalid("truncated physical-delete intent"))?;
            if crc32c::crc32c(payload).to_le_bytes() != check {
                return Err(invalid("physical-delete intent checksum mismatch"));
            }
            Ok(Some(postcard::from_bytes(payload).map_err(invalid)?))
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn save(path: &Path, intent: &Intent) -> Result<()> {
    let dir = directory(path)?;
    match dir.remove_file(STAGE) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    let bytes = postcard::to_stdvec(intent).map_err(invalid)?;
    let mut f = super::private_stage(&dir, Path::new(STAGE))?;
    f.write_all(&bytes)?;
    f.write_all(&crc32c::crc32c(&bytes).to_le_bytes())?;
    f.sync_all()?;
    drop(f);
    dir.rename(STAGE, &dir, MARKER)?;
    dir.open(".")?.sync_all()?;
    Ok(())
}

pub(super) fn finish(path: &Path) -> Result<()> {
    let dir = directory(path)?;
    dir.remove_file(MARKER)?;
    dir.open(".")?.sync_all()?;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::{Chronix, fields, tags};
    use chronix_core::{ChronixConfig, Point, SeriesKey};

    /// 054-umbrella-edge-contract/SR-004, 054-umbrella-edge-contract/SR-005
    #[test]
    fn interrupted_rewrite_resumes_and_preserves_original_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let config = ChronixConfig::small(dir.path());
        let db = Chronix::open(config.clone()).unwrap();
        let key = SeriesKey::new("meter", tags! {"host"=>"a"}).unwrap();
        for t in 1..=2 {
            db.insert(&Point::new(key.clone(), fields! {"v"=>t}, t).unwrap())
                .unwrap();
        }
        db.flush().unwrap();
        let old = db.segments()[0].path.clone();
        let old_bytes = std::fs::read(&old).unwrap();
        let selection = Selection {
            key: key.clone(),
            start: 1,
            end: 1,
            replacement: None,
            buckets: Default::default(),
        };
        let receipt = PhysicalDeleteReceipt {
            series: key,
            start_ns: 1,
            end_ns: 1,
            segments: vec![
                old.strip_prefix(dir.path().join("segments"))
                    .unwrap()
                    .to_owned(),
            ],
            rollup_buckets: vec![],
            wal_files: vec![],
            archive_root: None,
            cold_files: vec![],
            segments_skipped: 0,
            verified_at_ms: 0,
        };
        let mut pending = Intent {
            receipt,
            work: vec![selection.clone()],
            archive_id: None,
        };
        save(dir.path(), &pending).unwrap();
        db.rewrite_selection(&selection, &mut pending.receipt)
            .unwrap();
        // Recreate the state after the durable catalog swap, before old-name unlink.
        std::fs::write(&old, old_bytes).unwrap();
        std::fs::write(
            old.with_file_name("reclaim-1-2.csx.tmp"),
            b"unfinished survivor stage",
        )
        .unwrap();
        db.close().unwrap();
        assert!(Chronix::open(config.clone()).is_err());
        let marker = dir.path().join("catalog").join(MARKER);
        let bytes = std::fs::read(&marker).unwrap();
        let mut corrupt = bytes.clone();
        corrupt[0] ^= 1;
        std::fs::write(&marker, corrupt).unwrap();
        let err = Chronix::resume_physical_delete(config.clone(), None).unwrap_err();
        assert!(err.to_string().contains("checksum"));
        std::fs::write(&marker, bytes).unwrap();
        let receipt = Chronix::resume_physical_delete(config.clone(), None).unwrap();
        assert_eq!(receipt.segments.len(), 1);
        assert!(!old.exists());
        assert!(!old.with_file_name("reclaim-1-2.csx.tmp").exists());
        assert!(!marker.exists());
        let db = Chronix::open(config).unwrap();
        assert_eq!(db.segments()[0].rows, 1);
    }
}
