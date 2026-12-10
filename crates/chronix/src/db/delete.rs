//! Delete-path methods for [`Chronix`] — drop, tombstone, hard-delete.

use std::collections::BTreeMap;

use metrics::counter;
use tracing::{info, warn};

use arrow::array::Array;
use chronix_core::{SeriesKey, Tombstone};
use chronix_engine::index::SegmentCatalogEntry;
#[cfg(feature = "streaming")]
use chronix_streaming::cdc::CdcEvent;

use crate::delete::{DeleteBuilder, DeleteOutcome, DeleteRequest, DropMeasurementOutcome};
use crate::error::{DbError, Result};

/// A pending drop with this deadline has started irreversible reclamation.
pub(super) const HARD_DROP_STARTED: u64 = 0;

impl super::Chronix {
    /// Drop a measurement and report the disposition of its segments.
    ///
    /// An immediate drop flushes buffered rows, retires segment/sidecar pairs,
    /// and clears the measurement schema and derived indexes. A running scan
    /// keeps its leased files until garbage collection can reclaim them. A
    /// failed unlink stays tracked for retry. With a soft-delete TTL, the
    /// measurement is hidden and the outcome carries its collection deadline.
    ///
    /// This describes the work of this call. For a database handoff, use
    /// [`erase`](Self::erase) to remove the local database under its writer lock.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed, flush fails, or
    /// schema persistence fails. Per-segment failures, leased files and a
    /// configured soft-delete grace period are reported in the outcome.
    pub fn drop_measurement(&self, measurement: &str) -> Result<DropMeasurementOutcome> {
        let _active = self.write_operation("dropping a measurement")?;
        let _pass = self.rollup_pass.write();
        self.check_open()?;

        if let Some(ttl) = self.config.soft_delete_ttl {
            let mut catalog = self.catalog.write();
            if let Some(&deadline_ms) = catalog.pending_measurement_drops().get(measurement) {
                // A failed sync can leave a pending marker in memory. Confirm
                // durability before acknowledging the original deadline.
                catalog.sync_manifest()?;
                if deadline_ms == HARD_DROP_STARTED {
                    drop(catalog);
                    return self.hard_delete_measurement(measurement);
                }
                return Ok(DropMeasurementOutcome {
                    scheduled_for_ms: Some(deadline_ms),
                    ..Default::default()
                });
            }
            if catalog.get_schema(measurement).is_none()
                && catalog.segments_for_measurement(measurement).is_empty()
            {
                return Ok(DropMeasurementOutcome::default());
            }
            let now_ms = super::unix_ms_now();
            let deadline_ms = now_ms
                .saturating_add(u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX))
                .max(1);
            catalog.set_measurement_pending_drop(measurement, deadline_ms)?;
            drop(catalog);
            info!(
                measurement,
                deadline_ms,
                ttl_secs = ttl.as_secs(),
                "Measurement marked for soft-delete; will be hard-deleted after TTL"
            );

            #[cfg(feature = "streaming")]
            self.cdc_bus.publish(CdcEvent::MeasurementDropped {
                measurement: measurement.to_string(),
                seq: 0,
            });

            return Ok(DropMeasurementOutcome {
                scheduled_for_ms: Some(deadline_ms),
                ..Default::default()
            });
        }

        self.hard_delete_measurement(measurement)
    }

    /// Reclaim a measurement while the caller holds the rollup pass lock.
    pub(super) fn hard_delete_measurement(
        &self,
        measurement: &str,
    ) -> Result<DropMeasurementOutcome> {
        self.flush()?;

        // Snapshot and retire under the same lock as compaction's catalog
        // swap, so a replacement segment cannot slip between those steps.
        let retired = {
            let mut catalog = self.catalog.write();
            let entries: Vec<_> = catalog
                .segments_for_measurement(measurement)
                .into_iter()
                .cloned()
                .collect();
            self.retire_segments_locked(&mut catalog, &entries)
        };
        let outcome = DropMeasurementOutcome {
            segments_removed: retired.removed,
            segments_deferred: retired.deferred,
            segments_failed: retired.failed,
            scheduled_for_ms: None,
        };
        // A catalog failure may have left an active segment. Preserve its
        // schema and any pending TTL drop so callers and GC can retry.
        if outcome.segments_failed > 0 {
            return Ok(outcome);
        }

        {
            let mut catalog = self.catalog.write();
            catalog.remove_schema(measurement)?;

            // Cancel any pending soft-delete: this *is* the hard delete it
            // was waiting for, and a stale pending-drop entry left behind
            // would apply to a measurement re-created under the same name
            // by a later write.
            catalog.cancel_measurement_pending_drop(measurement)?;
        }

        let _ = self.schema.remove(measurement);

        // A NUL separates the measurement from the rest of each canonical key.
        {
            let prefix = format!("{measurement}\0");
            self.known_series
                .retain(|canonical| !canonical.starts_with(&prefix));
            self.recount_namespace_series();
        }

        self.namespace_measurements.retain(|_, set| {
            set.remove(measurement);
            !set.is_empty()
        });

        self.lvc.evict_measurement(measurement);

        info!(measurement, ?outcome, "Measurement dropped");

        #[cfg(feature = "streaming")]
        self.cdc_bus.publish(CdcEvent::MeasurementDropped {
            measurement: measurement.to_string(),
            seq: 0,
        });

        Ok(outcome)
    }

    /// Delete every stored point of one series.
    ///
    /// A later write can re-create the series.
    ///
    /// Tags identify the complete series key. An empty map selects the untagged
    /// series. Use [`execute_delete`](Self::execute_delete) for tag predicates.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed or the delete fails.
    pub fn delete_series(
        &self,
        measurement: &str,
        tags: &BTreeMap<String, String>,
    ) -> Result<DeleteOutcome> {
        let _active = self.write_operation("deleting")?;
        // Validated here rather than only inside the CDC event: a tag set the
        // canonical form cannot represent is a bad request whether or not
        // anybody is subscribed.
        let key = SeriesKey::new(measurement.to_string(), tags.clone())
            .map_err(|e| DbError::InvalidRequest(format!("invalid series key: {e}")))?;

        let _writer = self.rollup_pass.read();
        let req = DeleteRequest {
            measurement: measurement.to_string(),
            tag_filters: tags.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            time_start: None,
            time_end: None,
        };
        let outcome = self.execute_delete_in_pass(&req, Some(&key))?;

        #[cfg(feature = "streaming")]
        self.cdc_bus.publish(CdcEvent::SeriesDeleted {
            measurement: measurement.to_string(),
            tags: tags.clone(),
            series_hash: key.hash_fnv(),
            seq: 0,
        });

        Ok(outcome)
    }

    /// Reclaim tombstones that can no longer mask anything.
    ///
    /// A tombstone records the segments it was issued against. A segment
    /// leaves the catalog only by being rewritten — compaction applies
    /// tombstones as it merges — or by being deleted outright, so once none of
    /// a tombstone's segments remains, no stored row can still match it and
    /// the tombstone is provably dead.
    ///
    /// The question that matters is whether the delete has been
    /// *materialised* — not whether the series is still known, nor whether
    /// the measurement has active segments. Either weaker rule resurrects
    /// data.
    ///
    /// Returns the number of tombstones reclaimed.
    pub fn gc_tombstones(&self) -> usize {
        let Ok(_active) = self.write_operation("reclaiming tombstones") else {
            return 0;
        };
        let removed = {
            let mut catalog = self.catalog.write();
            match catalog.reclaim_tombstones() {
                Ok(n) => n,
                Err(e) => {
                    warn!(error = %e, "failed to reclaim tombstones from the catalog");
                    return 0;
                }
            }
        };

        if removed > 0 {
            // Re-read rather than mirror the removals: the catalog is the
            // authority on which tombstones exist, and keeping one copy in
            // step with another by replaying edits is what let the two drift.
            let refreshed = self.catalog.read().tombstones().clone();
            *self.tombstones.write() = refreshed;

            counter!("chronix_tombstone_gc_total").increment(removed as u64);
            info!(reclaimed = removed, "GC: reclaimed materialised tombstones");
        }
        removed
    }

    // ── Predicate Delete ────────────────────────────────────────────

    /// Create a new delete request builder.
    ///
    /// Returns a [`DeleteBuilder`] for ergonomic construction of
    /// predicate-based delete requests.
    ///
    /// # Example
    ///
    /// ```ignore
    /// db.delete_builder()
    ///     .measurement("cpu")
    ///     .tag("host", "server-01")
    ///     .before(cutoff_ts)
    ///     .build()?;
    /// ```
    pub fn delete_builder(&self) -> DeleteBuilder {
        DeleteBuilder::new()
    }

    /// Execute a predicate-based delete request.
    ///
    /// Every series matching the measurement and tag filters is tombstoned
    /// over the request's time range. When the request names no range, the
    /// upper bound is resolved **per series** to the newest timestamp that
    /// series actually has, so the delete covers exactly the data that exists
    /// and a later write re-creates the series.
    ///
    /// Chronix persists resolved tombstones in the catalog manifest before returning.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed, or if the tombstones
    /// cannot be persisted.
    #[must_use = "delete errors must be handled"]
    pub fn execute_delete(&self, req: &DeleteRequest) -> Result<DeleteOutcome> {
        let _writer = self.rollup_pass.read();
        self.execute_delete_in_pass(req, None)
    }

    /// The caller holds the rollup pass gate for a correction or a refresh.
    pub(super) fn execute_delete_in_pass(
        &self,
        req: &DeleteRequest,
        exact_series: Option<&SeriesKey>,
    ) -> Result<DeleteOutcome> {
        let _active = self.write_operation("deleting")?;
        self.check_open()?;

        // Flush all memtables so series not yet on disk are included in the scan.
        let _ = self.flush()?;

        let measurement = &req.measurement;
        let (start, end) = req.effective_range();

        // Find active segments for measurement in the time range, and lease
        // them: the scan below opens each one, and a retirement pass running
        // beside it would otherwise unlink one and count it as "skipped" —
        // turning a complete delete into a partial one for a reason that has
        // nothing to do with the data (see `db::leases`).
        let (entries, _lease) = {
            let catalog = self.catalog.read();
            let entries: Vec<SegmentCatalogEntry> = catalog
                .active_segments_for_measurement(measurement)
                .into_iter()
                .filter(|e| e.min_timestamp <= end && e.max_timestamp >= start)
                .cloned()
                .collect();
            let lease = self
                .segment_leases
                .acquire(entries.iter().map(|e| e.segment_id));
            (entries, lease)
        };

        // Per matched series: the newest timestamp seen inside the requested
        // window. That is the resolved upper bound for an unranged delete.
        let mut matched: BTreeMap<String, (SeriesKey, i64)> = BTreeMap::new();

        let mut record_match = |key: SeriesKey, ts: i64| {
            matched
                .entry(key.canonical_form().to_owned())
                .and_modify(|(_, max_ts)| *max_ts = (*max_ts).max(ts))
                .or_insert((key, ts));
        };

        // Every segment scanned, including those that matched nothing: the
        // tombstone is reclaimable only once all of them have been rewritten,
        // and a segment that was skipped must keep it alive.
        let mut scanned_segments: Vec<u64> = Vec::new();

        // A segment that cannot be read is *not* deleted from. Count
        // those so the caller can tell a complete delete from a partial one
        // instead of receiving a plain success.
        let mut segments_skipped: u64 = 0;

        let segments_dir = self.segments_dir();
        let tag_refs: Vec<(&str, &str)> = req
            .tag_filters
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        for entry in &entries {
            scanned_segments.push(entry.segment_id.0);

            let reader = match self.open_segment(entry.file.resolve(&segments_dir)) {
                Ok(r) => r,
                Err(e) => {
                    warn!(segment = %entry.file, error = %e, "Skipping unreadable segment in delete");
                    segments_skipped += 1;
                    continue;
                }
            };

            let batch = match reader.read_all() {
                Ok(b) => b,
                Err(e) => {
                    warn!(segment = %entry.file, error = %e, "Failed to read segment in delete");
                    segments_skipped += 1;
                    continue;
                }
            };

            if batch.num_rows() == 0 {
                continue;
            }

            // The segment records each column's role. A string field with the
            // requested name must never satisfy a tag predicate.
            let tag_names: Vec<_> = reader
                .column_metadata()
                .iter()
                .filter(|col| col.role == chronix_engine::segment::metadata::roles::TAG)
                .map(|col| col.name.as_str())
                .collect();
            if tag_refs.iter().any(|(name, _)| !tag_names.contains(name)) {
                continue;
            }

            let filtered = chronix_query::filter::filter_batch(&batch, start, end, &tag_refs)?;

            if filtered.num_rows() == 0 {
                continue;
            }

            let tag_columns: Vec<_> = tag_names
                .iter()
                .map(|&name| {
                    let array = filtered
                        .column_by_name(name)
                        .and_then(|col| col.as_any().downcast_ref::<arrow::array::StringArray>())
                        .ok_or_else(|| {
                            DbError::Internal(format!("segment tag {name} has no UTF-8 column"))
                        })?;
                    Ok::<_, DbError>((name, array))
                })
                .collect::<Result<_>>()?;

            // The newest timestamp per series is what resolves an unranged
            // delete's upper bound, so the row loop cannot stop at the first
            // row of a series.
            let ts_col = filtered
                .column_by_name(chronix_core::TIME_COLUMN)
                .and_then(|c| c.as_any().downcast_ref::<arrow::array::Int64Array>())
                .ok_or_else(|| DbError::Internal("segment has no timestamp column".into()))?;

            if let Some(target) = exact_series {
                // Equality filtering already matched every requested tag. A
                // row belongs to this exact series if all other tags are null.
                // Reuse the caller's validated key once per matching segment.
                let extra_tags: Vec<_> = tag_columns
                    .iter()
                    .filter(|(name, _)| !tag_refs.iter().any(|(required, _)| required == name))
                    .map(|(_, array)| *array)
                    .collect();
                let newest = (0..filtered.num_rows())
                    .filter(|&row| extra_tags.iter().all(|tag| tag.is_null(row)))
                    .map(|row| ts_col.value(row))
                    .max();
                if let Some(ts) = newest {
                    record_match(target.clone(), ts);
                }
                continue;
            }

            for row in 0..filtered.num_rows() {
                let mut tags = BTreeMap::new();
                for &(name, values) in &tag_columns {
                    if values.is_valid(row) {
                        tags.insert(name.to_owned(), values.value(row).to_owned());
                    }
                }
                let key = SeriesKey::new(measurement.clone(), tags)
                    .map_err(|e| DbError::Internal(format!("invalid stored series key: {e}")))?;
                record_match(key, ts_col.value(row));
            }
        }

        // Resolve each match into a tombstone.
        //
        // The upper bound is the request's when it named one, and otherwise the
        // newest timestamp the series actually has: "delete what is stored", never
        // "mask this series forever", so later writes to it stay visible.
        let tombstones: Vec<Tombstone> = matched
            .iter()
            .map(|(canonical, (_, max_ts))| {
                let upper = req.time_end.unwrap_or(*max_ts);
                Tombstone::ranged(canonical.clone(), start, upper)
                    .with_segments(scanned_segments.iter().copied())
            })
            .collect();

        let tombstoned_count = tombstones.len() as u64;

        if !tombstones.is_empty() {
            // Persist before touching in-memory state, so a crash in the middle leaves
            // a database that has either applied the delete or not seen it.
            //
            // The catalog manifest is the only durable record, fsynced per append. No
            // WAL record is written: every point a tombstone covers is already flushed
            // and below the WAL floor, and on flash each extra fsync is wear.
            self.catalog
                .write()
                .record_tombstones(&tombstones)
                .map_err(|e| DbError::Internal(format!("Failed to persist tombstones: {e}")))?;

            {
                let mut live = self.tombstones.write();
                for tombstone in &tombstones {
                    live.insert(tombstone.clone());
                }
            }

            // `known_series` is the cardinality budget, and a series is
            // released from it only by a delete that covered all of that
            // series — which is exactly an unbounded request. A ranged delete
            // leaves the series alive, and releasing it there under-counts the
            // budget.
            //
            // Note the bound that is *not* usable here: the per-series maximum
            // collected above is the maximum inside the scanned window, so
            // comparing it against `time_end` is vacuous — it can never exceed
            // it. A `[.., X]` delete on a series holding data after `X` has to
            // read as partial, and only an absent bound proves it is not.
            let covers_whole_series = req.time_start.is_none() && req.time_end.is_none();
            for (canonical, (key, _)) in &matched {
                if covers_whole_series && self.known_series.remove(canonical.as_str()).is_some() {
                    self.release_namespace_series(canonical);
                }
                self.lvc.evict_by_key(key);
            }
            // A delete changes what every rollup fed by this measurement
            // should say. The buckets it touched are recomputed by the next
            // pass — which deletes the stale aggregates and writes the new
            // ones — so a deletion request reaches the derived tiers too,
            // rather than leaving the deleted rows summarised for ever.
            {
                let changed = self.rollup_registry.write().invalidate_source_range(
                    measurement,
                    start,
                    end.saturating_add(1),
                );
                if let Err(e) = self.persist_rollup_states(&changed) {
                    warn!(error = %e, "could not persist rollup invalidations after a delete");
                }
            }

            // The budget is rebuilt from the sidecars at open, so they have
            // to forget the series too — or the count came back at every
            // restart and the limit refused the replacement device.
            if covers_whole_series {
                let gone: std::collections::HashSet<&str> =
                    matched.keys().map(String::as_str).collect();
                for entry in &entries {
                    if let Err(e) = chronix_engine::index::series_index::remove_series(
                        &entry.file.resolve(&segments_dir),
                        &gone,
                    ) {
                        warn!(segment = %entry.file, error = %e, "could not rewrite the series index after a delete");
                    }
                }
            }
        }

        if segments_skipped > 0 {
            warn!(
                measurement,
                segments_skipped,
                "Predicate delete was PARTIAL — some segments could not be scanned"
            );
            metrics::counter!("chronix_delete_segments_skipped_total").increment(segments_skipped);
        }

        info!(
            measurement,
            tombstoned = tombstoned_count,
            segments_scanned = entries.len(),
            segments_skipped,
            "Predicate delete complete (durable in the catalog manifest)"
        );
        Ok(DeleteOutcome {
            series_tombstoned: tombstoned_count,
            segments_skipped,
        })
    }
}
