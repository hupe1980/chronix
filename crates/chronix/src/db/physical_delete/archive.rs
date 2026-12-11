//! Local Parquet operations are relative to pinned directories. The archive
//! lock serializes Chronix archivers sharing one local destination.
use std::io;
use std::path::{Path, PathBuf};

use arrow::record_batch::RecordBatch;
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::fs::{Dir, OpenOptions};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};

use super::{Selection, invalid};
use crate::error::Result;

pub(crate) struct Archive {
    root: Dir,
    _lock: std::fs::File,
}

impl Archive {
    pub(crate) fn open(path: &Path) -> Result<Self> {
        let root = Dir::open_ambient_dir(path, cap_std::ambient_authority())?;
        let lock = root
            .open_with(
                ".chronix-archive.lock",
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .follow(FollowSymlinks::No),
            )?
            .into_std();
        fs2::FileExt::try_lock_exclusive(&lock)
            .map_err(|e| invalid(format!("local archive lock: {e}")))?;
        Ok(Self { root, _lock: lock })
    }

    pub(super) fn identity(&self) -> Result<(u64, u64)> {
        use cap_fs_ext::MetadataExt;
        let meta = self.root.dir_metadata()?;
        Ok((meta.dev(), meta.ino()))
    }

    fn objects(&self, measurement: &str) -> Result<Vec<PathBuf>> {
        if measurement.is_empty()
            || !measurement
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
            || measurement.contains("..")
            || measurement == "."
        {
            return Err(invalid("invalid archive measurement component"));
        }
        let partition = format!("measurement={measurement}");
        let dir = match self.root.open_dir_nofollow(&partition) {
            Ok(dir) => dir,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut files = Vec::new();
        for shard in dir.entries()? {
            let shard = shard?;
            let name = shard.file_name();
            let shard_id = name
                .to_str()
                .and_then(|n| n.strip_prefix("shard="))
                .and_then(|s| s.parse::<i64>().ok());
            if !shard.file_type()?.is_dir() || shard_id.is_none() {
                return Err(invalid("unexpected entry in archive measurement partition"));
            }
            let sub = dir.open_dir_nofollow(&name)?;
            for item in sub.entries()? {
                let item = item?;
                let fname = item.file_name();
                if fname == ".chronix-rewrite" && item.file_type()?.is_file() {
                    sub.remove_file(&fname)?;
                    sub.open(".")?.sync_all()?;
                    continue;
                }
                if !item.file_type()?.is_file()
                    || !fname
                        .to_str()
                        .is_some_and(|n| n.starts_with("part-") && n.ends_with(".parquet"))
                {
                    return Err(invalid("unverified file in archive shard"));
                }
                if cap_fs_ext::MetadataExt::nlink(
                    &sub.open_with(
                        &fname,
                        OpenOptions::new().read(true).follow(FollowSymlinks::No),
                    )?
                    .metadata()?,
                ) != 1
                {
                    return Err(invalid("archive object has additional links"));
                }
                files.push(Path::new(&partition).join(&name).join(fname));
            }
        }
        files.sort();
        Ok(files)
    }

    fn parent(&self, path: &Path) -> Result<Dir> {
        let mut dir = self.root.try_clone()?;
        for component in path
            .parent()
            .ok_or_else(|| invalid("missing archive parent"))?
            .iter()
        {
            dir = dir.open_dir_nofollow(component)?;
        }
        Ok(dir)
    }

    pub(super) fn visit(
        &self,
        measurement: &str,
        start: i64,
        end: i64,
        mut visit: impl FnMut(&Path, &RecordBatch, &[String]) -> Result<()>,
    ) -> Result<()> {
        for file in self.objects(measurement)? {
            let dir = self.parent(&file)?;
            let name = file
                .file_name()
                .ok_or_else(|| invalid("missing archive filename"))?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(
                dir.open_with(
                    name,
                    OpenOptions::new().read(true).follow(FollowSymlinks::No),
                )?
                .into_std(),
            )
            .map_err(invalid)?;
            let tags = archive_tags(reader.schema())?;
            let time = reader
                .parquet_schema()
                .columns()
                .iter()
                .position(|c| c.path().parts() == [chronix_core::TIME_COLUMN]
                    && matches!(c.logical_type_ref(), Some(parquet::basic::LogicalType::Timestamp(ts))
                        if ts.unit==parquet::basic::TimeUnit::NANOS));
            let groups = reader
                .metadata()
                .row_groups()
                .iter()
                .enumerate()
                .filter_map(|(i, g)| {
                    let Some(parquet::file::statistics::Statistics::Int64(stats)) =
                        time.and_then(|t| g.column(t).statistics())
                    else {
                        return Some(i);
                    };
                    let outside = stats.min_is_exact() && stats.min_opt().is_some_and(|v| *v > end)
                        || stats.max_is_exact() && stats.max_opt().is_some_and(|v| *v < start);
                    (!outside).then_some(i)
                })
                .collect();
            for batch in reader.with_row_groups(groups).build().map_err(invalid)? {
                visit(&file, &batch.map_err(invalid)?, &tags)?;
            }
        }
        Ok(())
    }

    pub(super) fn affected(
        &self,
        selection: &Selection,
        changed: &mut std::collections::BTreeSet<i64>,
    ) -> Result<Vec<PathBuf>> {
        let mut paths = std::collections::BTreeSet::new();
        self.visit(
            selection.key.measurement(),
            selection.start,
            selection.end,
            |path, batch, tags| {
                if selection.inspect(batch, tags, changed)? {
                    paths.insert(path.to_owned());
                }
                Ok(())
            },
        )?;
        Ok(paths.into_iter().collect())
    }

    pub(super) fn rewrite(&self, file: &Path, selection: &Selection) -> Result<()> {
        let dir = self.parent(file)?;
        let name = file
            .file_name()
            .ok_or_else(|| invalid("missing archive filename"))?;
        let source = dir
            .open_with(
                name,
                OpenOptions::new().read(true).follow(FollowSymlinks::No),
            )?
            .into_std();
        let permissions = source.metadata()?.permissions();
        let reader = ParquetRecordBatchReaderBuilder::try_new(source).map_err(invalid)?;
        let schema = reader.schema().clone();
        let tags = archive_tags(&schema)?;
        let mut properties = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(65_536));
        if let Some(first) = reader.metadata().row_groups().first() {
            for column in first.columns() {
                properties = properties
                    .set_column_compression(column.column_path().clone(), column.compression());
            }
        }
        let properties = properties.build();
        // A crash leaves a recognizable private staging file. Only a
        // completed replacement can become the live object.
        let stage = ".chronix-rewrite";
        let target = super::private_stage(&dir, Path::new(stage))?.into_std();
        let write = || -> Result<usize> {
            target.set_permissions(permissions)?;
            let mut writer =
                ArrowWriter::try_new(&target, schema, Some(properties)).map_err(invalid)?;
            let mut retained = 0;
            for batch in reader.build().map_err(invalid)? {
                let batch = batch.map_err(invalid)?;
                let keep = selection.keep(&batch, &tags)?;
                let batch = selection.transform(&batch, &keep)?;
                if batch.num_rows() != 0 {
                    retained += batch.num_rows();
                    writer.write(&batch).map_err(invalid)?;
                }
            }
            writer.close().map_err(invalid)?;
            target.sync_all()?;
            Ok(retained)
        };
        match write() {
            Ok(0) => {
                dir.remove_file(stage)?;
                dir.remove_file(name)?;
            }
            Ok(_) => dir.rename(stage, &dir, name)?,
            Err(e) => {
                dir.remove_file(stage)?;
                return Err(e);
            }
        }
        dir.open(".")?.sync_all()?;
        Ok(())
    }
}

fn archive_tags(schema: &arrow::datatypes::Schema) -> Result<Vec<String>> {
    use arrow::datatypes::{DataType, TimeUnit};
    let time = schema
        .field_with_name(chronix_core::TIME_COLUMN)
        .map_err(invalid)?;
    let timestamp_type = DataType::Timestamp(TimeUnit::Nanosecond, None);
    if time.data_type() != &timestamp_type
        || time.metadata().get(crate::db::ROLE_KEY).map(String::as_str) != Some("timestamp")
    {
        return Err(invalid(
            "Parquet _time must be the Chronix nanosecond timestamp",
        ));
    }
    let mut tags = Vec::new();
    for field in schema.fields() {
        match field
            .metadata()
            .get(crate::db::ROLE_KEY)
            .map(String::as_str)
        {
            Some("tag") if field.data_type() == &arrow::datatypes::DataType::Utf8 => {
                tags.push(field.name().clone())
            }
            Some("timestamp") if field.name() == chronix_core::TIME_COLUMN => {}
            Some("start_timestamp")
                if field.name() == chronix_core::START_COLUMN
                    && field.data_type() == &timestamp_type => {}
            Some("field")
                if field.name() != chronix_core::START_COLUMN
                    && field.name() != chronix_core::TIME_COLUMN => {}
            _ => {
                return Err(invalid(
                    "Parquet object is missing verified Chronix column roles",
                ));
            }
        }
    }
    Ok(tags)
}
