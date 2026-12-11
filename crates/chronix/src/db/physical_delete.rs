//! Offline, exact-series reclamation of managed storage.
pub(crate) mod archive;
pub(super) mod intent;
mod rollups;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Int64Array, StringArray, TimestampNanosecondArray};
use arrow::record_batch::RecordBatch;
use chronix_core::{SegmentFile, SeriesKey};
use chronix_engine::index::{CatalogColumnStats, SegmentCatalogEntry, series_index};
use chronix_engine::segment::{SegmentWriter, SegmentWriterConfig, metadata::roles};
use chronix_engine::wal::{WalReader, decode_batch_payload, list_wal_files, scan_headers};

use super::Chronix;
use crate::delete::PhysicalDeleteReceipt;
use crate::error::{DbError, Result};

#[allow(clippy::needless_pass_by_value)] // Also passed directly to Result::map_err.
fn invalid(reason: impl ToString) -> DbError {
    DbError::InvalidRequest(reason.to_string())
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Selection {
    key: SeriesKey,
    start: i64,
    end: i64,
    replacement: Option<chronix_core::Point>,
    // Nonempty for combined, discrete aggregate buckets of the same group.
    buckets: BTreeMap<i64, Option<chronix_core::Point>>,
}

impl Selection {
    fn contains(&self, key: &SeriesKey, time: i64) -> bool {
        self.key == *key
            && (self.start..=self.end).contains(&time)
            && (self.buckets.is_empty() || self.buckets.contains_key(&time))
    }

    fn transform(&self, batch: &RecordBatch, keep: &BooleanArray) -> Result<RecordBatch> {
        if self.replacement.is_none() && self.buckets.values().all(Option::is_none) {
            return arrow::compute::filter_record_batch(batch, keep).map_err(invalid);
        }
        let times = timestamps(batch)?;
        let mut points = Vec::new();
        let mut positions = BTreeMap::new();
        let mut indices = Vec::with_capacity(batch.num_rows());
        for (r, &time) in times.iter().enumerate() {
            if keep.value(r) {
                indices.push((0, r));
                continue;
            }
            let point = self
                .buckets
                .get(&time)
                .and_then(Option::as_ref)
                .or(self.replacement.as_ref());
            if let Some(point) = point {
                let index = *positions.entry(time).or_insert_with(|| {
                    points.push(point.clone());
                    points.len() - 1
                });
                indices.push((1, index));
            }
        }
        if points.is_empty() {
            return arrow::compute::filter_record_batch(batch, keep).map_err(invalid);
        }
        let row = chronix_query::points_to_record_batch(&points)?;
        let schema = batch.schema();
        for f in row.schema().fields() {
            if schema.index_of(f.name()).is_err() {
                return Err(invalid("replacement aggregate exceeds stored schema"));
            }
        }
        let columns = schema
            .fields()
            .iter()
            .map(|f| {
                row.column_by_name(f.name()).map_or_else(
                    || Ok(arrow::array::new_null_array(f.data_type(), points.len())),
                    |c| arrow::compute::cast(c, f.data_type()).map_err(invalid),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let row = RecordBatch::try_new(schema, columns).map_err(invalid)?;
        arrow::compute::interleave_record_batch(&[batch, &row], &indices).map_err(invalid)
    }

    /// Identify only buckets whose previous row actually changes. An intact
    /// bucket between two selected observations does not belong on a receipt.
    fn inspect(
        &self,
        batch: &RecordBatch,
        tags: &[String],
        changed: &mut BTreeSet<i64>,
    ) -> Result<bool> {
        let keep = self.keep(batch, tags)?;
        if keep.false_count() == 0 {
            return Ok(false);
        }
        let output = self.transform(batch, &keep)?;
        if &output == batch {
            return Ok(false);
        }
        if !self.buckets.is_empty() {
            let mut next = 0;
            for (row, &time) in timestamps(batch)?.iter().enumerate() {
                if !keep.value(row) {
                    if self.buckets.get(&time).is_some_and(Option::is_none) {
                        changed.insert(time);
                        continue;
                    }
                    if batch.slice(row, 1) != output.slice(next, 1) {
                        changed.insert(time);
                    }
                }
                next += 1;
            }
        }
        Ok(true)
    }

    fn keep(&self, batch: &RecordBatch, tags: &[String]) -> Result<BooleanArray> {
        let times = timestamps(batch)?;
        let mut columns = Vec::new();
        for name in tags {
            let array = batch
                .column_by_name(name)
                .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| invalid(format!("missing or invalid tag column {name}")))?;
            columns.push((array, self.key.tag(name)));
        }
        let possible = self
            .key
            .tags()
            .iter()
            .all(|(key, _)| tags.iter().any(|t| t == key.as_ref()));
        Ok(BooleanArray::from_iter((0..batch.num_rows()).map(|r| {
            let selected = possible
                && (self.start..=self.end).contains(&times[r])
                && (self.buckets.is_empty() || self.buckets.contains_key(&times[r]))
                && columns.iter().all(|(column, expected)| match expected {
                    Some(value) => column.is_valid(r) && column.value(r) == *value,
                    None => column.is_null(r),
                });
            Some(!selected)
        })))
    }
}

impl Chronix {
    /// Physically remove an exact series within an inclusive nanosecond interval.
    /// The caller supplies its local archive root to include cold Parquet objects.
    /// Consumes the sole writable handle. Reopen the store for subsequent operations.
    ///
    /// # Errors
    ///
    /// Incomplete verification, unreadable sources, outstanding handles, invalid
    /// intervals and storage failures return an error without a completion receipt.
    pub fn delete_series_physical(
        self,
        key: &SeriesKey,
        start_ns: i64,
        end_ns: i64,
        archive_root: Option<&Path>,
    ) -> Result<PhysicalDeleteReceipt> {
        self.check_open()?;
        if self.config.read_only {
            return Err(DbError::ReadOnly {
                operation: "physically deleting a series",
            });
        }
        if start_ns > end_ns {
            return Err(invalid("delete interval starts after its end"));
        }
        #[cfg(feature = "sql")]
        drop(self.sql_ctx.write().take());
        let lifecycle = Arc::clone(&self.lifecycle);
        let gate = lifecycle.lock();
        if Arc::strong_count(&self.inner) != 1 {
            return Err(invalid(
                "physical deletion requires the sole database handle",
            ));
        }
        self.stop_background_maintenance();
        if !self.lock.same_root(&self.config.data_dir).unwrap_or(false) {
            self.closed
                .store(true, std::sync::atomic::Ordering::Release);
            return Err(invalid(
                "the database root no longer names the locked directory",
            ));
        }
        let selection = Selection {
            key: key.clone(),
            start: start_ns,
            end: end_ns,
            replacement: None,
            buckets: BTreeMap::new(),
        };
        let mut receipt = PhysicalDeleteReceipt {
            series: key.clone(),
            start_ns,
            end_ns,
            archive_root: archive_root.map(Path::to_owned),
            segments: Vec::new(),
            rollup_buckets: Vec::new(),
            wal_files: Vec::new(),
            cold_files: Vec::new(),
            segments_skipped: 0,
            verified_at_ms: 0,
        };
        let archive_root = archive_root.map(Path::canonicalize).transpose()?;
        let pending = intent::load(&self.config.data_dir)?;
        if let Some(p) = &pending
            && (p.receipt.archive_root != archive_root
                || p.receipt.series != *key
                || p.receipt.start_ns != start_ns
                || p.receipt.end_ns != end_ns)
        {
            return Err(invalid(
                "the pending request requires its original archive and range",
            ));
        }
        receipt.archive_root = archive_root.clone();
        let archive = archive_root
            .as_deref()
            .map(archive::Archive::open)
            .transpose()?;
        let archive_id = archive
            .as_ref()
            .map(archive::Archive::identity)
            .transpose()?;
        let plan = if let Some(pending) = pending {
            if pending.archive_id != archive_id {
                return Err(invalid("the archive directory identity changed"));
            }
            pending
        } else {
            self.wal.sync()?;
            let repairs = self.plan_repairs(&selection, archive.as_ref())?;
            let mut names = BTreeMap::new();
            let mut work: Vec<_> = repairs
                .into_iter()
                .map(|(name, item)| {
                    names.insert(item.key.measurement().to_owned(), name);
                    item
                })
                .collect();
            work.push(selection);
            receipt.wal_files = self.physical_wal_inventory(&work)?;
            let work = combine_buckets(work);
            self.flush()?;
            self.check_segment_inventory()?;
            for item in &work {
                let mut changed = BTreeSet::new();
                for e in self.physical_entries(item) {
                    let (batch, tags) = self.physical_batch(&e)?;
                    if item.inspect(&batch, &tags, &mut changed)? {
                        receipt.segments.push(e.file.as_relative().to_owned());
                    }
                }
                if let Some(archive) = &archive {
                    receipt
                        .cold_files
                        .extend(archive.affected(item, &mut changed)?);
                }
                if let Some(name) = names.get(item.key.measurement()) {
                    receipt
                        .rollup_buckets
                        .extend(changed.into_iter().map(|time| (name.clone(), time)));
                }
            }
            receipt.segments.sort();
            receipt.segments.dedup();
            receipt.cold_files.sort();
            receipt.cold_files.dedup();
            let pending = intent::Intent {
                receipt,
                work,
                archive_id,
            };
            intent::save(&self.config.data_dir, &pending)?;
            pending
        };
        let mut receipt = plan.receipt;
        self.clean_rewrite_temps()?;
        Self::remove_orphaned_segments(&self.lock.segments_dir()?, &self.catalog.read());
        self.check_segment_inventory()?;
        self.flush()?;
        for item in &plan.work {
            self.rewrite_selection(item, &mut receipt)?;
            if let Some(archive) = &archive {
                for path in archive.affected(item, &mut BTreeSet::new())? {
                    archive.rewrite(&path, item)?;
                    receipt.cold_files.push(path);
                }
                if !archive.affected(item, &mut BTreeSet::new())?.is_empty() {
                    return Err(invalid("matching cold rows survived"));
                }
            }
            self.verify_selection(item)?;
        }
        if self.catalog.read().wal_floor() < self.wal.current_sequence() {
            return Err(invalid(
                "WAL contains unflushed records after physical deletion",
            ));
        }
        self.wal.rotate()?;
        self.wal.truncate_before(self.catalog.read().wal_floor())?;
        for file in &receipt.wal_files {
            if self.wal.dir().join(file).try_exists()? {
                return Err(invalid("a selected WAL file survived truncation"));
            }
        }
        if !self.physical_wal_inventory(&plan.work)?.is_empty() {
            return Err(invalid("physical deletion left matching WAL records"));
        }
        self.catalog.write().force_snapshot()?;
        self.check_segment_inventory()?;
        sync_directory(self.wal.dir())?;
        receipt.segments.sort();
        receipt.segments.dedup();
        receipt.cold_files.sort();
        receipt.cold_files.dedup();
        for retired in &receipt.segments {
            let old = self.segments_dir().join(retired);
            if old.try_exists()? || series_index::sidecar_path(&old).try_exists()? {
                return Err(invalid("an original selected segment or sidecar survives"));
            }
        }
        self.wal.sync()?;
        self.wal.shutdown_periodic_sync();
        self.lock.clear_query_scratch()?;
        self.lock.clear_record()?;
        intent::finish(&self.config.data_dir)?;
        receipt.verified_at_ms = super::unix_ms_now();
        self.lock.unlock()?;
        self.closed
            .store(true, std::sync::atomic::Ordering::Release);
        drop(gate);
        Ok(receipt)
    }

    /// Resume the intent in a locked database after an interrupted selective deletion.
    /// Supply the original local archive root when the request included one.
    ///
    /// # Errors
    ///
    /// Returns an error if no intent exists, the archive differs, or recovery fails.
    pub fn resume_physical_delete(
        config: chronix_core::ChronixConfig,
        archive_root: Option<&Path>,
    ) -> Result<PhysicalDeleteReceipt> {
        if config.read_only {
            return Err(invalid(
                "physical deletion recovery requires writable storage",
            ));
        }
        let executor = super::exec::Executor::new(config.parallelism);
        let db = Self::open_with_executor(config, executor, true)?;
        let pending = intent::load(&db.config.data_dir)?
            .ok_or_else(|| invalid("no pending physical delete"))?;
        let receipt = &pending.receipt;
        db.delete_series_physical(
            &receipt.series,
            receipt.start_ns,
            receipt.end_ns,
            archive_root,
        )
    }

    fn physical_wal_inventory(&self, selections: &[Selection]) -> Result<Vec<PathBuf>> {
        let mut paths = Vec::new();
        let files = list_wal_files(self.wal.dir())?;
        let known: std::collections::HashSet<_> = files.iter().map(|(_, p)| p).collect();
        for entry in std::fs::read_dir(self.wal.dir())? {
            if !known.contains(&entry?.path()) {
                return Err(invalid("unexpected entry in the WAL directory"));
            }
        }
        for (_, path) in files {
            ensure_single_link(&path)?;
            if scan_headers(&path, 0)?.torn_tail {
                return Err(invalid("torn WAL tail prevents verification"));
            }
            let mut matched = false;
            for record in WalReader::open(&path)? {
                let record = record?;
                let entries =
                    decode_batch_payload(&record.payload).unwrap_or_else(|| vec![record.payload]);
                let mut writes = 0;
                let mut sealed = false;
                for payload in &entries {
                    if sealed {
                        return Err(invalid("unexpected WAL entry after sealed fields"));
                    }
                    match chronix_core::wal_decode(payload).map_err(invalid)? {
                        chronix_core::WalEntry::Write { point } => {
                            writes += 1;
                            matched |= selections
                                .iter()
                                .any(|s| s.contains(point.series_key(), point.timestamp()));
                        }
                        chronix_core::WalEntry::Sealed { .. } if writes > 0 => {
                            sealed = true;
                        }
                        chronix_core::WalEntry::Sealed { .. } => {
                            return Err(invalid("sealed WAL record lacks point identities"));
                        }
                    }
                }
                if sealed {
                    #[cfg(feature = "field-encryption")]
                    let keys = self.field_encryption.as_ref().map(|e| e.reader.as_ref());
                    #[cfg(not(feature = "field-encryption"))]
                    let keys = None;
                    super::wal_seal::open_record(&entries, record.sequence_no, keys)?;
                }
            }
            if matched {
                paths.push(PathBuf::from(
                    path.file_name()
                        .ok_or_else(|| invalid("invalid WAL filename"))?,
                ));
            }
        }
        Ok(paths)
    }

    fn physical_entries(&self, selection: &Selection) -> Vec<SegmentCatalogEntry> {
        self.catalog
            .read()
            .all_segments()
            .into_iter()
            .filter(|e| {
                e.measurement == selection.key.measurement()
                    && e.min_timestamp <= selection.end
                    && e.max_timestamp >= selection.start
            })
            .cloned()
            .collect()
    }

    fn physical_batch(&self, e: &SegmentCatalogEntry) -> Result<(RecordBatch, Vec<String>)> {
        let path = e.file.resolve(&self.segments_dir());
        if path.canonicalize()?
            != self
                .segments_dir()
                .canonicalize()?
                .join(e.file.as_relative())
        {
            return Err(invalid("unexpected symbolic link in segment path"));
        }
        ensure_single_link(&path)?;
        let sidecar = series_index::sidecar_path(&path);
        if sidecar.try_exists()? {
            ensure_single_link(&sidecar)?;
        }
        let reader = self.open_segment(&path)?;
        let tags = reader
            .column_metadata()
            .iter()
            .filter(|c| c.role == roles::TAG)
            .map(|c| c.name.clone())
            .collect();
        Ok((reader.read_all()?, tags))
    }

    fn clean_rewrite_temps(&self) -> Result<()> {
        use cap_fs_ext::DirExt;
        let root = self.lock.segments_dir()?;
        for shard in root.entries()? {
            let shard = shard?;
            if !shard.file_type()?.is_dir() {
                continue;
            }
            let dir = root.open_dir_nofollow(shard.file_name())?;
            for file in dir.entries()? {
                let file = file?;
                let name = file.file_name();
                if file.file_type()?.is_file()
                    && name
                        .to_str()
                        .is_some_and(|s| s.starts_with("reclaim-") && s.ends_with(".tmp"))
                {
                    dir.remove_file(name)?;
                    dir.open(".")?.sync_all()?;
                }
            }
        }
        Ok(())
    }

    fn check_segment_inventory(&self) -> Result<()> {
        use cap_fs_ext::DirExt;
        let catalog = self.catalog.read();
        let known: std::collections::HashSet<_> = catalog
            .all_segments()
            .into_iter()
            .flat_map(|e| {
                [
                    e.file.as_relative().to_owned(),
                    series_index::sidecar_path(e.file.as_relative()),
                ]
            })
            .collect();
        let root = self.lock.segments_dir()?;
        for shard in root.entries()? {
            let shard = shard?;
            let name = shard.file_name();
            if !shard.file_type()?.is_dir() {
                return Err(invalid("unexpected entry in segments directory"));
            }
            for file in root.open_dir_nofollow(&name)?.entries()? {
                let file = file?;
                if !file.file_type()?.is_file()
                    || !known.contains(&Path::new(&name).join(file.file_name()))
                {
                    return Err(invalid(
                        "untracked segment or sidecar prevents physical deletion verification",
                    ));
                }
            }
        }
        Ok(())
    }

    fn verify_selection(&self, selection: &Selection) -> Result<()> {
        for entry in self.physical_entries(selection) {
            let (batch, tags) = self.physical_batch(&entry)?;
            let keep = selection.keep(&batch, &tags)?;
            if keep.false_count() != 0 && selection.transform(&batch, &keep)? != batch {
                return Err(invalid("a selected segment row survived"));
            }
        }
        Ok(())
    }

    fn rewrite_selection(
        &self,
        selection: &Selection,
        receipt: &mut PhysicalDeleteReceipt,
    ) -> Result<()> {
        for entry in self.physical_entries(selection) {
            let (batch, tags) = self.physical_batch(&entry)?;
            let keep = selection.keep(&batch, &tags)?;
            if keep.false_count() == 0 {
                continue;
            }
            let old = entry.file.resolve(&self.segments_dir());
            let survivors = selection.transform(&batch, &keep)?;
            if survivors == batch {
                continue;
            }
            if survivors.num_rows() == 0 {
                let outcome = self.retire_segments(std::slice::from_ref(&entry));
                if outcome.removed != 1 {
                    return Err(invalid("selected segment could not be retired"));
                }
            } else {
                let config = SegmentWriterConfig {
                    compress: self.config.compression != chronix_core::CompressionCodec::None,
                    compression_codec: self.config.compression,
                    float_encoding: self.config.float_encoding,
                    zstd_level: self.config.zstd_level,
                    zstd_dict_training: self.config.zstd_dict_training,
                    #[cfg(feature = "field-encryption")]
                    field_encryption: self
                        .field_encryption
                        .as_ref()
                        .map(|e| e.writer.clone())
                        .unwrap_or_default(),
                    ..Default::default()
                };
                let parent = old
                    .parent()
                    .ok_or_else(|| invalid("segment has no parent"))?;
                let (new, _file) = create_replacement(parent, "csx")?;
                let data_permissions = std::fs::metadata(&old)?.permissions();
                let sidecar_permissions = match std::fs::metadata(series_index::sidecar_path(&old))
                {
                    Ok(meta) => meta.permissions(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => data_permissions.clone(),
                    Err(e) => return Err(e.into()),
                };
                let shard =
                    cap_std::fs::Dir::open_ambient_dir(parent, cap_std::ambient_authority())?;
                let name = Path::new(
                    new.file_name()
                        .ok_or_else(|| invalid("missing replacement name"))?,
                );
                // The two engine writers truncate these private stages then rename them.
                private_stage(&shard, &name.with_extension("csx.tmp"))?;
                private_stage(&shard, &name.with_extension("series.tmp"))?;
                let meta = SegmentWriter::new(&new, config)?.finalize_batch(
                    &survivors,
                    &entry.measurement,
                    &tags,
                )?;
                series_index::write(
                    &new,
                    &meta.series_keys,
                    series_index::SegmentStamp::of(&meta.header),
                )?;
                std::fs::set_permissions(&new, data_permissions)?;
                std::fs::set_permissions(series_index::sidecar_path(&new), sidecar_permissions)?;
                std::fs::File::open(&new)?.sync_all()?;
                std::fs::File::open(series_index::sidecar_path(&new))?.sync_all()?;
                sync_directory(parent)?;
                let column_stats = meta
                    .column_metas
                    .iter()
                    .map(|cm| CatalogColumnStats {
                        name: cm.name.clone(),
                        data_type: cm.data_type,
                        role: cm.role,
                        decimal_scale: cm.decimal_scale,
                        stats: cm.stats.clone(),
                    })
                    .collect();
                self.catalog.write().replace_segment(SegmentCatalogEntry {
                    file: SegmentFile::from_absolute(&new, &self.segments_dir())?,
                    min_timestamp: meta.min_timestamp,
                    max_timestamp: meta.max_timestamp,
                    series_count: meta.series_count,
                    row_count: meta.row_count,
                    byte_size: meta.byte_size,
                    row_group_count: meta.row_group_count,
                    column_count: meta.column_count,
                    column_stats,
                    ..entry.clone()
                })?;
                self.lock.unlink_segment_files(&entry.file)?;
            }
            sync_directory(
                old.parent()
                    .ok_or_else(|| invalid("segment has no parent"))?,
            )?;
            if old.try_exists()? || series_index::sidecar_path(&old).try_exists()? {
                return Err(invalid("retired segment or sidecar survives"));
            }
            self.segment_cache.invalidate_segment(entry.segment_id);
            receipt.segments.push(entry.file.as_relative().to_owned());
        }
        Ok(())
    }
}

fn create_replacement(parent: &Path, extension: &str) -> Result<(PathBuf, std::fs::File)> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    loop {
        let path = parent.join(format!(
            "reclaim-{}-{}.{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
            extension
        ));
        match std::fs::File::create_new(&path) {
            Ok(f) => return Ok((path, f)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
}

fn sync_directory(path: &Path) -> Result<()> {
    #[cfg(windows)]
    use std::os::windows::fs::OpenOptionsExt;
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    options.custom_flags(0x0200_0000);
    options.open(path)?.sync_all()?;
    Ok(())
}

fn ensure_single_link(path: &Path) -> Result<()> {
    use cap_fs_ext::MetadataExt;
    let meta = std::fs::symlink_metadata(path)?;
    if !meta.is_file()
        || cap_std::fs::Metadata::from_file(&std::fs::File::open(path)?)?.nlink() != 1
    {
        return Err(invalid(
            "managed file has additional links or an unexpected file type",
        ));
    }
    Ok(())
}

fn timestamps(batch: &RecordBatch) -> Result<&[i64]> {
    let time = batch
        .column_by_name(chronix_core::TIME_COLUMN)
        .ok_or_else(|| invalid("missing _time"))?;
    let times = if let Some(t) = time.as_any().downcast_ref::<Int64Array>() {
        t.values().as_ref()
    } else if let Some(t) = time.as_any().downcast_ref::<TimestampNanosecondArray>() {
        t.values().as_ref()
    } else {
        return Err(invalid("unsupported _time type"));
    };
    if time.null_count() != 0 {
        return Err(invalid("null _time"));
    }
    Ok(times)
}

/// Aggregate selectors for one series are disjoint bucket starts. Applying
/// them together publishes each matching CSX or Parquet object only once.
fn combine_buckets(mut work: Vec<Selection>) -> Vec<Selection> {
    let raw = work.pop();
    let mut groups = BTreeMap::<String, Selection>::new();
    for edit in work {
        let group = groups
            .entry(edit.key.canonical_form().to_owned())
            .or_insert_with(|| Selection {
                key: edit.key.clone(),
                start: edit.start,
                end: edit.end,
                replacement: None,
                buckets: BTreeMap::new(),
            });
        group.start = group.start.min(edit.start);
        group.end = group.end.max(edit.end);
        group.buckets.insert(edit.start, edit.replacement);
    }
    groups.into_values().chain(raw).collect()
}

fn private_stage(dir: &cap_std::fs::Dir, name: &Path) -> std::io::Result<cap_std::fs::File> {
    use cap_fs_ext::{FollowSymlinks, OpenOptionsFollowExt};
    let mut options = cap_std::fs::OpenOptions::new();
    options
        .write(true)
        .create_new(true)
        .follow(FollowSymlinks::No);
    #[cfg(unix)]
    {
        use cap_std::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    dir.open_with(name, &options)
}
