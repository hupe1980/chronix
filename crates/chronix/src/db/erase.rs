//! Whole-store erasure uses the same inode as normal open/close. Keeping the
//! lock file avoids two writers locking different inodes for the same path.

use std::fs::File;
use std::io::{self, Read, Seek, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use cap_fs_ext::{FollowSymlinks, OpenOptionsFollowExt};
use cap_std::fs::{Dir, OpenOptions};

use crate::error::{DbError, Result};
use crate::inspect::ERASE_INTENT;

const STORE_DIRS: [&str; 4] = ["catalog", "wal", "segments", "spill"];

pub(super) struct DirectoryLock {
    root: Dir,
    file: File,
}

impl DirectoryLock {
    /// Confirm ambient storage APIs still address the root held by this lock.
    pub(super) fn same_root(&self, path: &Path) -> io::Result<bool> {
        use cap_fs_ext::MetadataExt;
        let actual = Dir::open_ambient_dir(path, cap_std::ambient_authority())?.dir_metadata()?;
        let held = self.root.dir_metadata()?;
        Ok((actual.dev(), actual.ino()) == (held.dev(), held.ino()))
    }

    /// Pin the storage root before processing relative catalog paths.
    pub(super) fn segments_dir(&self) -> io::Result<Dir> {
        cap_fs_ext::DirExt::open_dir_nofollow(&self.root, "segments")
    }

    /// Reclaim one catalogued pair without following a directory replaced
    /// by a symlink. A missing parent means both names are already absent.
    /// The boolean indicates whether the data file was present.
    pub(super) fn unlink_segment_files(
        &self,
        file: &chronix_core::SegmentFile,
    ) -> io::Result<bool> {
        use cap_fs_ext::DirExt;

        fn remove(dir: &Dir, name: &Path) -> io::Result<bool> {
            match dir.remove_file(name) {
                Ok(()) => Ok(true),
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
                Err(e) => Err(e),
            }
        }

        let relative = file.as_relative();
        let parent = || -> io::Result<Dir> {
            let mut dir = self.segments_dir()?;
            for component in relative.parent().into_iter().flat_map(Path::iter) {
                dir = dir.open_dir_nofollow(component)?;
            }
            Ok(dir)
        };
        let dir = match parent() {
            Ok(dir) => dir,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e),
        };
        let name = Path::new(relative.file_name().expect("SegmentFile has a file name"));
        // Retaining the data file on a sidecar failure allows a checkpoint
        // to copy the segment while GC retries its retirement.
        remove(
            &dir,
            &chronix_engine::index::series_index::sidecar_path(name),
        )?;
        remove(&dir, name)
    }

    pub(super) fn acquire(path: &Path, read_only: bool) -> Result<Self> {
        if !read_only {
            std::fs::create_dir_all(path)?;
        }
        let root = Dir::open_ambient_dir(path, cap_std::ambient_authority())?;
        let held = Self::lock(root, path, read_only, !read_only)?;
        // Read only the fixed-size erasure record, even on a malformed copy.
        let mut record = [0; ERASE_INTENT.len()];
        if held.file.metadata()?.len() == ERASE_INTENT.len() as u64 {
            (&held.file).read_exact(&mut record)?;
        }
        if record == ERASE_INTENT {
            if read_only {
                return Err(DbError::InvalidRequest(
                    "an interrupted erase must finish on a writable open".into(),
                ));
            }
            held.finish_erasure()?;
        }
        if !read_only {
            held.write_record(crate::inspect::LockHolder::current().render().as_bytes())?;
        }
        Ok(held)
    }

    fn lock(root: Dir, path: &Path, read_only: bool, create_lock: bool) -> Result<Self> {
        let mut options = OpenOptions::new();
        options
            .read(true)
            .write(!read_only)
            .create(create_lock)
            .follow(FollowSymlinks::No);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            use rustix::fs::OFlags;
            options.custom_flags(OFlags::NONBLOCK.bits() as i32);
        }
        let file = root.open_with("LOCK", &options).map_err(|e| {
            if read_only && e.kind() == io::ErrorKind::NotFound {
                io::Error::new(e.kind(), "a read-only open needs an existing LOCK file; open this copy once for writing")
            } else { e }
        })?.into_std();
        let held = Self { root, file };
        let metadata = held.file.metadata()?;
        if !metadata.is_file() || held.root.symlink_metadata("LOCK")?.is_symlink() {
            return Err(DbError::InvalidRequest(
                "LOCK must be a regular file".into(),
            ));
        }
        let acquired = if read_only {
            fs2::FileExt::try_lock_shared(&held.file)
        } else {
            fs2::FileExt::try_lock_exclusive(&held.file)
        };
        acquired.map_err(|e| {
            if e.kind() == io::ErrorKind::WouldBlock {
                if read_only && let Some(holder) = crate::inspect::live_holder(path) {
                    return DbError::DirectoryLive {
                        path: path.display().to_string(),
                        pid: holder.pid,
                        host: holder.host,
                    };
                }
                DbError::LockFailed {
                    path: path.join("LOCK").display().to_string(),
                }
            } else {
                e.into()
            }
        })?;

        let metadata = cap_std::fs::Metadata::from_file(&held.file)?;
        if cap_fs_ext::MetadataExt::nlink(&metadata) != 1 {
            return Err(DbError::InvalidRequest(
                "LOCK must have a single directory entry".into(),
            ));
        }
        Ok(held)
    }

    pub(super) fn mark_scheduled_checkpoint(&self) -> io::Result<()> {
        self.root
            .open_with(
                super::backup::SCHEDULED_MARKER,
                OpenOptions::new().create_new(true).write(true),
            )?
            .sync_all()
    }

    /// Check ownership under the same advisory lock as a read-only snapshot.
    /// Only known files go. An operator's extra files prevent rmdir and survive.
    pub(super) fn prune_checkpoint(parent: &Dir, name: &Path, unfinished: bool) -> Result<()> {
        let root = cap_fs_ext::DirExt::open_dir_nofollow(parent, name)?;
        let held = Self::lock(root, name, false, false)?;
        if !held
            .root
            .symlink_metadata(super::backup::SCHEDULED_MARKER)?
            .is_file()
        {
            return Ok(());
        }
        if unfinished && held.root.try_exists(super::backup::MANIFEST_NAME)? {
            return Ok(());
        }
        held.begin_erasure()?;
        held.finish_erasure()?;
        held.root.remove_file("LOCK")?;
        held.root.remove_open_dir()?;
        Ok(())
    }

    fn write_record(&self, bytes: &[u8]) -> io::Result<()> {
        self.file.set_len(0)?;
        let mut file = &self.file;
        file.rewind()?;
        file.write_all(bytes)?;
        file.sync_all()
    }

    pub(super) fn clear_record(&self) -> io::Result<()> {
        self.write_record(&[])
    }

    pub(super) fn unlock(&self) -> io::Result<()> {
        fs2::FileExt::unlock(&self.file)
    }

    pub(super) fn begin_erasure(&self) -> io::Result<()> {
        self.root.open(".")?.sync_all()?;
        self.write_record(ERASE_INTENT)
    }

    /// A closed query can leave arbitrary rows in its scratch files after a
    /// process crash. No live session holds these when selective erase runs.
    pub(super) fn clear_query_scratch(&self) -> io::Result<()> {
        use cap_fs_ext::{DirExt, MetadataExt};
        let mut dirs = match self.root.open_dir_nofollow("spill") {
            Ok(dir) => vec![dir],
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e),
        };
        while let Some(dir) = dirs.pop() {
            for entry in dir.entries()? {
                let entry = entry?;
                let kind = entry.file_type()?;
                if kind.is_dir() {
                    dirs.push(dir.open_dir_nofollow(entry.file_name())?);
                } else if !kind.is_file() || entry.metadata()?.nlink() != 1 {
                    return Err(io::Error::other(
                        "unexpected link or file type in query scratch",
                    ));
                }
            }
        }
        self.verify_removal("spill", self.root.remove_dir_all("spill"))?;
        self.root.open(".")?.sync_all()
    }

    pub(super) fn finish_erasure(&self) -> Result<()> {
        for name in STORE_DIRS {
            let removed = self.root.remove_dir_all(name);
            self.verify_removal(name, removed)?;
        }
        for file in [
            super::backup::MANIFEST_NAME,
            super::backup::SCHEDULED_MARKER,
        ] {
            self.verify_removal(file, self.root.remove_file(file))?;
        }
        self.root.open(".")?.sync_all()?;
        self.clear_record()?;
        Ok(())
    }

    fn verify_removal(&self, name: &str, removed: io::Result<()>) -> io::Result<()> {
        if let Err(e) = removed
            && e.kind() != io::ErrorKind::NotFound
        {
            return Err(io::Error::new(
                e.kind(),
                format!("could not erase {name}: {e}"),
            ));
        }
        match self.root.symlink_metadata(name) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
            Ok(_) => Err(io::Error::other(format!("{name} remains after erase"))),
        }
    }
}

impl super::Chronix {
    /// Consume the sole writable handle and remove this database's live local
    /// data, including its WAL, catalog, segments, and query spill.
    ///
    /// The empty `LOCK` file remains. Checkpoints, exported files, cold-tier
    /// objects and other independently held copies have their own lifecycles.
    /// Only directory entries owned by the live store are unlinked. External
    /// symlink targets and storage media contents are outside that guarantee.
    ///
    /// # Errors
    ///
    /// Refuses a closed or read-only database, or one with outstanding handles
    /// (including SQL sessions). If deletion is interrupted after intent is
    /// persisted, the next writable open completes it before serving any data.
    pub fn erase(self) -> Result<()> {
        self.check_open()?;
        if self.config.read_only {
            return Err(DbError::ReadOnly {
                operation: "erasing the database",
            });
        }
        // A cached SQL context holds a handle through its catalog provider.
        // An external clone of that context must still prevent erasure.
        #[cfg(feature = "sql")]
        drop(self.sql_ctx.write().take());

        let lifecycle = Arc::clone(&self.lifecycle);
        let gate = lifecycle.lock();
        if Arc::strong_count(&self.inner) != 1 {
            return Err(DbError::InvalidRequest(
                "erase requires the last database handle; release other handles and SQL sessions first".into()
            ));
        }
        self.stop_background_maintenance();
        self.wal.shutdown_periodic_sync();
        let lock = Arc::clone(&self.lock);
        // Persist intent before removing anything. Once committed, ordinary
        // close must never repopulate these paths, including on an error.
        lock.begin_erasure()?;
        self.closed.store(true, Ordering::Release);
        drop(gate);
        drop(self);
        lock.finish_erasure()
    }
}
