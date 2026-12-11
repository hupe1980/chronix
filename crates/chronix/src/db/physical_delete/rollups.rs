//! Rebuild materialised groups from the logical source. Before publishing
//! replacements, check that available source history reproduces the stored
//! aggregate. A tier that has outlived its inputs can therefore refuse repair.
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chronix_core::{SeriesKey, TIME_COLUMN};

use super::{Chronix, Selection, archive::Archive, invalid};
use crate::error::Result;
use crate::rollup::{RollupAccumulator, RollupConfig, record_batch_to_points};

impl Chronix {
    pub(super) fn plan_repairs(
        &self,
        raw: &Selection,
        archive: Option<&Archive>,
    ) -> Result<Vec<(String, Selection)>> {
        let tiers = self.list_rollups()?;
        if tiers
            .iter()
            .any(|r| r.target_measurement == raw.key.measurement())
        {
            return Err(invalid("delete the source series of a materialised rollup"));
        }
        let mut queue = VecDeque::from([vec![raw.clone()]]);
        let mut repairs = Vec::new();
        while let Some(inputs) = queue.pop_front() {
            for tier in tiers
                .iter()
                .filter(|t| t.source_measurement == inputs[0].key.measurement())
            {
                if tiers
                    .iter()
                    .filter(|r| r.target_measurement == tier.target_measurement)
                    .count()
                    != 1
                {
                    return Err(invalid(
                        "physical deletion cannot establish ownership of a shared rollup target",
                    ));
                }
                let mut groups = BTreeMap::<String, Vec<Selection>>::new();
                for s in &inputs {
                    let tags = s
                        .key
                        .tags()
                        .iter()
                        .filter(|(k, _)| tier.group_by_tags.iter().any(|t| t == k.as_ref()))
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect();
                    let key = SeriesKey::new(&tier.target_measurement, tags)?;
                    groups
                        .entry(key.canonical_form().to_owned())
                        .or_default()
                        .push(s.clone());
                }
                let mut next = Vec::new();
                for group in groups.into_values() {
                    let mut out = self.plan_group(tier, &group, archive)?;
                    next.append(&mut out);
                }
                repairs.extend(next.iter().map(|s| (tier.name.clone(), s.clone())));
                if !next.is_empty() {
                    queue.push_back(next);
                }
            }
        }
        Ok(repairs)
    }

    fn logical_batches(
        &self,
        measurement: &str,
        from: i64,
        to: i64,
        archive: Option<&Archive>,
        mut visit: impl FnMut(&RecordBatch, &[String], bool) -> Result<()>,
    ) -> Result<()> {
        if self.schema(measurement).is_some() {
            let plan = self
                .query()
                .measurement(measurement)
                .range(from, to)
                .build()
                .map_err(invalid)?;
            for batch in self.execute_iter(&plan)?.without_deadline() {
                let batch = batch?;
                let tags = batch
                    .schema()
                    .fields()
                    .iter()
                    .filter(|f| {
                        f.metadata()
                            .get(crate::db::ROLE_KEY)
                            .is_some_and(|r| r == "tag")
                    })
                    .map(|f| f.name().clone())
                    .collect::<Vec<_>>();
                visit(&batch, &tags, false)?;
            }
        }
        if let Some(archive) = archive {
            archive.visit(measurement, from, to, |_, batch, tags| {
                let mut fields = batch.schema().fields().to_vec();
                let mut arrays = batch.columns().to_vec();
                for name in [TIME_COLUMN, chronix_core::START_COLUMN] {
                    if let Ok(i) = batch.schema().index_of(name) {
                        arrays[i] =
                            arrow::compute::cast(&arrays[i], &DataType::Int64).map_err(invalid)?;
                        fields[i] = Arc::new(
                            Field::new(name, DataType::Int64, fields[i].is_nullable())
                                .with_metadata(fields[i].metadata().clone()),
                        );
                    }
                }
                let batch =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(invalid)?;
                let batch = chronix_query::filter::filter_batch(&batch, from, to, &[])?;
                visit(&batch, tags, true)
            })?;
        }
        Ok(())
    }

    fn plan_group(
        &self,
        tier: &RollupConfig,
        inputs: &[Selection],
        archive: Option<&Archive>,
    ) -> Result<Vec<Selection>> {
        let tags = inputs[0]
            .key
            .tags()
            .iter()
            .filter(|(k, _)| tier.group_by_tags.iter().any(|t| t == k.as_ref()))
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let target = SeriesKey::new(&tier.target_measurement, tags)?;
        let from = tier.bucket.start_of(
            inputs
                .iter()
                .map(|s| s.start)
                .min()
                .ok_or_else(|| invalid("empty rollup repair"))?,
        );
        let last = tier.bucket.start_of(
            inputs
                .iter()
                .map(|s| s.end)
                .max()
                .ok_or_else(|| invalid("empty rollup repair"))?,
        );
        let selection = Selection {
            key: target.clone(),
            start: from,
            end: last,
            replacement: None,
            buckets: Default::default(),
        };
        #[cfg(feature = "field-encryption")]
        self.refuse_encrypted_columns(
            self.column_names_of(&tier.target_measurement)
                .iter()
                .map(String::as_str),
            "persisting a rollup repair intent",
        )?;
        let mut existing = BTreeMap::new();
        self.logical_batches(
            &tier.target_measurement,
            from,
            last,
            archive,
            |batch, tags, _| {
                let keep = selection.keep(batch, tags)?;
                let selected = arrow::compute::filter_record_batch(
                    batch,
                    &arrow::compute::not(&keep).map_err(invalid)?,
                )
                .map_err(invalid)?;
                let points = record_batch_to_points(&selected, &tier.target_measurement);
                if points.len() != selected.num_rows() {
                    return Err(invalid("unverifiable materialised rollup schema"));
                }
                for p in points {
                    if p.series_key() != &target {
                        return Err(invalid("unexpected archived rollup tags"));
                    }
                    if existing.insert(p.timestamp(), p).is_some() {
                        return Err(invalid("overlapping materialised rollup copies"));
                    }
                }
                Ok(())
            },
        )?;
        // A logical tombstone may already hide an older aggregate in a hot
        // segment. Its bytes still need to be removed with the raw series.
        let mut buckets: BTreeSet<_> = existing.keys().copied().collect();
        for entry in self.physical_entries(&selection) {
            let (batch, tags) = self.physical_batch(&entry)?;
            let keep = selection.keep(&batch, &tags)?;
            let time = batch
                .column_by_name(TIME_COLUMN)
                .and_then(|a| a.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(|| invalid("invalid aggregate timestamp"))?;
            for i in 0..batch.num_rows() {
                if !keep.value(i) {
                    buckets.insert(time.value(i));
                }
            }
        }
        buckets.retain(|b| {
            inputs
                .iter()
                .any(|s| tier.bucket.start_of(s.start) <= *b && tier.bucket.start_of(s.end) >= *b)
        });
        if buckets.is_empty() {
            return Ok(Vec::new());
        }
        if !existing.is_empty() && !tier.aggregations.contains(&crate::RollupAggFn::Count) {
            return Err(invalid(format!(
                "rollup {} lacks per-field counts to verify source coverage",
                tier.name
            )));
        }
        let mut baseline = RollupAccumulator::unordered(tier);
        let mut retained = RollupAccumulator::unordered(tier);
        let mut hot = BTreeSet::new();
        let mut cold = BTreeSet::new();
        let until = tier.bucket.next(last);
        let end = if until == i64::MAX { until } else { until - 1 };
        self.logical_batches(
            &tier.source_measurement,
            from,
            end,
            archive,
            |batch, tags, is_cold| {
                let times = batch
                    .column_by_name(TIME_COLUMN)
                    .and_then(|a| a.as_any().downcast_ref::<Int64Array>())
                    .ok_or_else(|| invalid("source lacks timestamp"))?;
                let group_columns = tier
                    .group_by_tags
                    .iter()
                    .map(|tag| {
                        let col = batch
                            .column_by_name(tag)
                            .and_then(|a| a.as_any().downcast_ref::<StringArray>());
                        (col, target.tag(tag))
                    })
                    .collect::<Vec<_>>();
                let mut rows = Vec::new();
                for r in 0..batch.num_rows() {
                    if !buckets.contains(&tier.bucket.start_of(times.value(r)))
                        || !group_columns
                            .iter()
                            .all(|(c, v)| c.and_then(|a| a.is_valid(r).then(|| a.value(r))) == *v)
                    {
                        continue;
                    }
                    if archive.is_some() {
                        let mut id = Vec::new();
                        for name in tags {
                            let col = batch
                                .column_by_name(name)
                                .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                                .ok_or_else(|| invalid("invalid tag"))?;
                            if col.is_valid(r) {
                                id.push((name.clone(), col.value(r).to_owned()));
                            }
                        }
                        id.sort();
                        let identity = (times.value(r), id);
                        if is_cold {
                            if hot.contains(&identity) || !cold.insert(identity) {
                                return Err(invalid("overlapping hot/cold rollup input"));
                            }
                        } else {
                            hot.insert(identity);
                        }
                    }
                    rows.push(u32::try_from(r).map_err(invalid)?);
                }
                let batch = arrow::compute::take_record_batch(
                    batch,
                    &arrow::array::UInt32Array::from(rows),
                )
                .map_err(invalid)?;
                baseline.push(&batch);
                let mut batch = batch;
                for edit in inputs {
                    let keep = edit.keep(&batch, tags)?;
                    if keep.false_count() > 0 {
                        batch = edit.transform(&batch, &keep)?;
                    }
                }
                retained.push(&batch);
                Ok(())
            },
        )?;
        let before: BTreeMap<_, _> = baseline
            .finish()
            .into_iter()
            .map(|p| (p.timestamp(), p))
            .collect();
        let mut after: BTreeMap<_, _> = retained
            .finish()
            .into_iter()
            .map(|p| (p.timestamp(), p))
            .collect();
        let mut result = Vec::new();
        for bucket in buckets {
            let replacement = if let Some(current) = existing.get(&bucket) {
                if before.get(&bucket) != Some(current) {
                    return Err(invalid(format!(
                        "retained inputs cannot reproduce rollup {} bucket {bucket}",
                        tier.name
                    )));
                }
                after.remove(&bucket)
            } else {
                None
            };
            result.push(Selection {
                key: target.clone(),
                start: bucket,
                end: bucket,
                replacement,
                buckets: Default::default(),
            });
        }
        Ok(result)
    }
}
