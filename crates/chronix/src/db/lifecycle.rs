//! Lifecycle methods for [`Chronix`] — flush, close, compaction, GC, retention.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};

use metrics::{counter, gauge, histogram};
use tracing::{debug, info, warn};

use chronix_core::{SegmentState, ShardId};
use chronix_engine::index::{CatalogColumnStats, SegmentCatalogEntry};
use chronix_engine::memtable::FlushResult;
use chronix_query::plan::QueryPlan;

use chronix_engine::compaction::{CompactionExecutor, CompactionTask};

use crate::error::{DbError, Result};
use crate::export::ParquetExportConfig;
use crate::retention;

impl super::Chronix {
    /// Flush every memtable to segment files and advance the WAL floor.
    ///
    /// Normally the maintenance thread does this when a memtable crosses
    /// its threshold; call it to make everything durable in segments now.
    /// One flush runs at a time; a concurrent caller waits for it.
    ///
    /// # Errors
    ///
    /// Returns [`DbError::Closed`] if the database is already closed, or
    /// the first flush error. A shard whose flush failed keeps its
    /// memtable — and its WAL records — for the next attempt; nothing is
    /// lost by a failed flush.
    #[must_use = "flush errors may indicate data not persisted"]
    pub fn flush(&self) -> Result<Vec<FlushResult>> {
        self.flush_where(|_| true)
    }

    /// Flush the memtables of shards that live writes can no longer reach.
    ///
    /// What the maintenance interval does on its own. The open shards stay in
    /// memory, where the WAL already makes them durable, until they fill up
    /// or close: writing them out every interval makes compaction rewrite
    /// the open hour over and over.
    pub(crate) fn flush_closed_shards(&self) -> Result<Vec<FlushResult>> {
        let Some(oldest_live) = self.shards.oldest_live_shard() else {
            return Ok(Vec::new());
        };
        self.flush_where(|shard| shard < oldest_live)
    }

    fn flush_where(&self, wanted: impl Fn(ShardId) -> bool) -> Result<Vec<FlushResult>> {
        let _active = self.write_operation("flush")?;
        let start = std::time::Instant::now();
        self.check_open()?;
        let _gate = self.flush_gate.lock();

        let mut all_results = Vec::new();
        let mut first_error: Option<DbError> = None;
        for shard_id in self.shards.shard_ids() {
            if !wanted(shard_id) {
                continue;
            }
            match self.flush_shard(shard_id) {
                Ok(results) => all_results.extend(results),
                Err(e) => {
                    warn!(shard = %shard_id, error = %e, "Flush failed for shard");
                    first_error.get_or_insert(e);
                }
            }
        }
        // The floor is what the memtables say it is, so it can be raised
        // after a partial failure too: the failed shard's records are
        // still unflushed and still cap it.
        if let Err(e) = self.raise_wal_floor_to_unflushed() {
            first_error.get_or_insert(e);
        }
        self.shards.retire_idle_shards();

        histogram!("chronix_flush_duration_seconds").record(start.elapsed().as_secs_f64());
        match first_error {
            Some(e) => Err(e),
            None => Ok(all_results),
        }
    }

    /// Record in the catalog that every WAL record below the oldest unflushed
    /// one is in a segment, and drop the WAL files that hold nothing newer.
    ///
    /// **The floor is derived from what is unflushed, never from what was just
    /// flushed:** `floor = min_unflushed_seq − 1`, or the newest sequence number
    /// when nothing is unflushed. "Unflushed" covers every memtable — active or
    /// frozen, in any shard — and every write between its WAL append and its
    /// memtable insert, which the write epoch excludes: writers hold it for read
    /// across that gap, and this takes it for write. A record below the floor is
    /// never replayed, so the floor must never pass an acknowledged write.
    ///
    /// The floor lives in the catalog because the active WAL file is never
    /// deleted; without it every open would replay that file in full.
    fn raise_wal_floor_to_unflushed(&self) -> Result<()> {
        let floor = {
            let _no_writer_in_flight = self.write_epoch.write();
            match self.shards.min_unflushed_wal_seq() {
                Some(oldest) => oldest.saturating_sub(1),
                None => self.wal.current_sequence(),
            }
        };
        if floor != 0 {
            self.catalog.write().set_wal_floor(floor)?;
            self.wal.truncate_before(floor)?;
        }
        Ok(())
    }

    /// Close the database, flushing all pending data.
    ///
    /// After closing, all subsequent operations will return
    /// [`DbError::Closed`].
    ///
    /// # Errors
    ///
    /// Returns any error encountered while flushing shards or syncing
    /// the WAL during shutdown. A failed close can be retried.
    #[must_use = "close errors may indicate data not persisted"]
    pub fn close(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Ok(()); // Already closed
        }
        // A maintenance pass can itself read a batch. Let it finish before
        // taking the exclusive gate that excludes all file reads below.
        if !self.config.read_only {
            self.stop_background_maintenance();
        }
        let _closing = self.close_gate.write();
        if self.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        if self.config.read_only {
            self.lock.unlock()?;
            self.closed.store(true, Ordering::Release);
            info!("Chronix database closed (read-only)");
            return Ok(());
        }

        info!("Closing Chronix database");
        {
            let _gate = self.flush_gate.lock();
            for shard_id in self.shards.shard_ids() {
                self.flush_shard_in_pass(shard_id)?;
            }
            // All rows are in segments. Persist the replay floor, rotate,
            // then prune the old WAL before returning the directory lock.
            self.raise_wal_floor_to_unflushed()?;
            self.wal.rotate()?;
            self.raise_wal_floor_to_unflushed()?;
        }

        // Force catalog snapshot
        let mut catalog = self.catalog.write();
        catalog.force_snapshot()?;

        // Sync WAL and release the periodic worker’s own writer handle.
        self.wal.sync()?;
        self.wal.shutdown_periodic_sync();

        // A failed close can be retried under the existing lock. No other
        // operating handle can pass the close gate while it is released.
        self.lock.clear_record()?;
        self.lock.unlock()?;
        self.closed.store(true, Ordering::Release);

        info!("Chronix database closed");
        Ok(())
    }

    pub(super) fn stop_background_maintenance(&self) {
        self.stop_maintenance.store(true, Ordering::Release);
        self.wake_maintenance();
        let on_maintenance_thread = self
            .maintenance_thread_id
            .get()
            .is_some_and(|id| *id == std::thread::current().id());
        if !on_maintenance_thread {
            let mut slot = self.maintenance_thread.lock();
            if let Some(handle) = slot.take()
                && handle.join().is_err()
            {
                warn!("maintenance thread panicked");
            }
        }
    }

    /// Whether the database can accept writes at all, and why not.
    ///
    /// Persistent conditions only: closed, a WAL poisoned by a failed `fsync`,
    /// or a maintenance thread that has ended — each refuses every write until
    /// the database is reopened. A full memtable waiting on a flush is transient
    /// back-pressure and is not reported. A lost maintenance thread is reported
    /// while writes still succeed, so an orchestrator can restart the process
    /// before nothing flushes and the memtable fills. `chronixd`'s `/ready` is the
    /// caller.
    ///
    /// # Errors
    ///
    /// [`DbError::Closed`] or [`DbError::PersistentOverload`], with the reason.
    pub fn check_writable(&self) -> Result<()> {
        self.check_open()?;
        let _active = self.write_operation("writing")?;
        if self.wal.is_poisoned() {
            return Err(DbError::PersistentOverload {
                reason: "the WAL writer is poisoned after a failed fsync; the \
                         database must be closed and reopened"
                    .into(),
            });
        }
        if !self.maintenance_alive.load(Ordering::Acquire) {
            return Err(DbError::PersistentOverload {
                reason: "the maintenance thread is not running, so nothing flushes, \
                         compacts, materialises a rollup or expires a shard; the \
                         database must be closed and reopened"
                    .into(),
            });
        }
        Ok(())
    }

    /// Admit a local write until the directory closes. Public operations can
    /// call one another (delete flushes, rollups backfill), so nested shared
    /// guards must also succeed when close is waiting for its exclusive turn.
    pub(crate) fn write_operation(
        &self,
        operation: &'static str,
    ) -> Result<parking_lot::RwLockReadGuard<'_, ()>> {
        let active = self.close_gate.read_recursive();
        if self.config.read_only {
            return Err(DbError::ReadOnly { operation });
        }
        self.check_open()?;
        Ok(active)
    }

    /// Check if the database is open.
    pub(crate) fn check_open(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(DbError::Closed);
        }
        Ok(())
    }

    /// Export query results to a Parquet file.
    ///
    /// For a `Scan` plan the export is genuinely streaming end to end: the
    /// query is driven by [`execute_iter`](Self::execute_iter), which reads
    /// one time-disjoint bucket of segments at a time, and each batch is
    /// written and dropped before the next is read. Peak memory is bounded by
    /// the busiest time bucket, not by the size of the export — a gateway can
    /// export a window far larger than its RAM.
    ///
    /// Aggregate, downsample and window plans have to see their whole input,
    /// so those fall back to materialised execution.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed, the query fails,
    /// or the Parquet file cannot be written.
    pub fn export_parquet(
        &self,
        plan: &QueryPlan,
        output_path: &std::path::Path,
        parquet_config: &ParquetExportConfig,
    ) -> Result<crate::export::ParquetExportResult> {
        self.check_open()?;

        // An export writes a plaintext Parquet file; an encrypted column
        // does not leave the segment format.
        #[cfg(feature = "field-encryption")]
        {
            let names = self.column_names_of(&scan_measurement(plan));
            self.refuse_encrypted_columns(names.iter().map(String::as_str), "a Parquet export")?;
        }

        let result = if matches!(plan, QueryPlan::Scan { .. }) {
            // An export is explicitly for a window larger than RAM, so it is
            // *meant* to outlast a request deadline; `query_timeout` is a
            // bound on somebody's patience and there is nobody here.
            crate::export::write_parquet(
                self.execute_iter(plan)?.without_deadline(),
                output_path,
                parquet_config,
            )?
        } else {
            let batches = self.execute_stream(plan)?.into_iter().map(Ok);
            crate::export::write_parquet(batches, output_path, parquet_config)?
        };
        info!(
            path = %output_path.display(),
            rows = result.rows_written,
            bytes = result.bytes_written,
            truncated = result.truncated,
            "Parquet export complete"
        );
        if result.truncated {
            warn!(
                path = %output_path.display(),
                rows = result.rows_written,
                "Parquet export hit its size budget and is incomplete"
            );
        }
        Ok(result)
    }

    /// Enforce a retention policy, dropping every shard whose data falls
    /// entirely before `now - retention`.
    ///
    /// Takes a [`Duration`](std::time::Duration), as
    /// [`ChronixConfig::retention`](chronix_core::ChronixConfig) does. It used
    /// to take a bare `i64` of **nanoseconds**, so the natural reading of the
    /// configuration — `retention(Duration::from_secs(86_400))` — translated
    /// to `enforce_retention(86_400)`, which is 86 microseconds of retention
    /// and deletes the database. A unit a caller has to remember is not a
    /// unit; this one cannot be got wrong.
    ///
    /// Returns the number of segments deleted.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed.
    #[must_use = "retention errors must be handled"]
    pub fn enforce_retention(
        &self,
        retention: std::time::Duration,
    ) -> Result<retention::RetentionResult> {
        let _active = self.write_operation("enforcing retention")?;
        let ns = i64::try_from(retention.as_nanos()).unwrap_or(i64::MAX);
        self.enforce_retention_inner(Some(ns))
    }

    /// Enforce every configured retention rule — the global one if there is
    /// one, plus every per-measurement and per-rollup rule. The maintenance
    /// thread calls this.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed.
    #[must_use = "retention errors must be handled"]
    pub fn enforce_configured_retention(&self) -> Result<retention::RetentionResult> {
        let _active = self.write_operation("enforcing retention")?;
        let global = self
            .config
            .retention
            .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX));
        self.enforce_retention_inner(global)
    }

    /// Is any retention rule configured at all?
    #[must_use]
    pub(crate) fn has_retention_rules(&self) -> bool {
        self.config.retention.is_some()
            || !self.config.measurement_retention.is_empty()
            || self
                .rollup_registry
                .read()
                .list()
                .iter()
                .any(|c| c.retention_ns.is_some())
    }

    #[allow(clippy::too_many_lines)]
    fn enforce_retention_inner(
        &self,
        global_retention_ns: Option<i64>,
    ) -> Result<retention::RetentionResult> {
        self.check_open()?;

        // Rollups first: a shard may only be dropped once every rollup its
        // measurements feed has been materialised past it.
        if let Err(e) = self.materialise_rollups() {
            warn!(error = %e, "retention: rollup materialisation failed — raw data that feeds a rollup is preserved");
        }

        // Shard bounds and the segments in each shard come from one snapshot of
        // the catalog, taken under one lock: a flush or compaction can never put a
        // segment in a shard this pass believes is entirely expired.
        let (shard_bounds, segments_by_shard) = {
            let catalog = self.catalog.read();
            let mut bounds: BTreeMap<ShardId, (i64, i64)> = BTreeMap::new();
            let mut by_shard: BTreeMap<ShardId, Vec<SegmentCatalogEntry>> = BTreeMap::new();
            for entry in catalog.all_segments() {
                if entry.state != SegmentState::Active {
                    continue;
                }
                let b = bounds.entry(entry.shard_id).or_insert((i64::MAX, i64::MIN));
                b.0 = b.0.min(entry.min_timestamp);
                b.1 = b.1.max(entry.max_timestamp);
                by_shard
                    .entry(entry.shard_id)
                    .or_default()
                    .push(entry.clone());
            }
            (bounds, by_shard)
        };

        // Every cutoff is measured from here, and it is deliberately *not*
        // the wall clock: it is the clock capped by the newest timestamp the
        // database holds, so one bad reading of the clock cannot delete
        // everything and a gateway whose sensors went quiet keeps its
        // history. See `retention::retention_reference`.
        //
        // Computed from the same snapshot the bounds came from, plus the
        // shard live writes are landing in — a database whose newest data is
        // still unflushed must not read as one that stopped writing. The
        // shard's *start* is used rather than its end, which is the
        // conservative direction: it can only hold data back.
        let now_ns = Self::now_ns();
        let newest_data_ns = self.newest_data_ns(shard_bounds.values().map(|b| b.1).max());
        let reference_ns = retention::retention_reference(now_ns, newest_data_ns);

        // Without a global rule nothing expires by age alone; the
        // per-measurement pass below still runs.
        let global_cutoff = global_retention_ns
            .map_or(i64::MIN, |ns| retention::retention_cutoff(reference_ns, ns));

        // Build per-measurement cutoffs from config overrides, plus the
        // retention each rollup declares for its own target measurement.
        let mut per_measurement_cutoffs: std::collections::HashMap<String, i64> = self
            .config
            .measurement_retention
            .iter()
            .map(|(m, dur)| {
                let retention_ns_m = i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX);
                (
                    m.clone(),
                    retention::retention_cutoff(reference_ns, retention_ns_m),
                )
            })
            .collect();
        for rollup in self.rollup_registry.read().list() {
            if let Some(r) = rollup.retention_ns {
                per_measurement_cutoffs
                    .entry(rollup.target_measurement.clone())
                    .or_insert_with(|| retention::retention_cutoff(reference_ns, r));
            }
        }

        // Use the global cutoff for whole-shard drops.
        let expired = retention::shards_to_drop(&shard_bounds, global_cutoff);

        let mut total_segments: usize = 0;
        let mut total_bytes: u64 = 0;
        // Shards this pass actually removed, and segments it kept because a rollup
        // still needs them — what was done, not what was looked at.
        let mut shards_dropped: usize = 0;
        let mut segments_preserved: usize = 0;
        let mut segments_awaiting_readers: usize = 0;

        for &shard_id in &expired {
            // From the same snapshot the bounds came from.
            let entries: Vec<SegmentCatalogEntry> = segments_by_shard
                .get(&shard_id)
                .cloned()
                .unwrap_or_default();

            // Rollup-aware retention: raw data is dropped only once every
            // rollup it feeds — the whole chain — has been materialised
            // past this shard. A segment that is still needed is preserved
            // and counted; the next pass tries again.
            let shard_end = shard_bounds.get(&shard_id).map_or(i64::MIN, |b| b.1);
            let mut protected: std::collections::HashSet<chronix_core::SegmentId> =
                std::collections::HashSet::new();
            for entry in &entries {
                // A measurement with its own retention — a rollup tier kept
                // for years beside raw data kept for days — is judged by
                // that, not by the global cutoff that expired the shard.
                if let Some(&own_cutoff) = per_measurement_cutoffs.get(&entry.measurement)
                    && entry.max_timestamp >= own_cutoff
                {
                    protected.insert(entry.segment_id);
                    continue;
                }
                if !self.rollups_materialised_past(&entry.measurement, shard_end.saturating_add(1))
                {
                    segments_preserved += 1;
                    warn!(
                        segment_id = ?entry.segment_id,
                        measurement = %entry.measurement,
                        "retention: rollups not yet materialised past this shard — preserving segment"
                    );
                    counter!("chronix_retention_segments_awaiting_rollup_total").increment(1);
                    protected.insert(entry.segment_id);
                }
            }

            let doomed: Vec<SegmentCatalogEntry> = entries
                .iter()
                .filter(|e| !protected.contains(&e.segment_id))
                .cloned()
                .collect();
            let retired = self.expire_segments(&doomed);
            total_segments += retired.total();
            total_bytes += retired.bytes_freed;
            segments_awaiting_readers += retired.deferred;

            // A shard counts as dropped only when nothing in it survived —
            // and only when the retirement actually took, so a manifest that
            // could not be written does not report a shard as dropped.
            if protected.is_empty() && retired.total() == doomed.len() {
                shards_dropped += 1;
            }
        }

        // Per-measurement retention: drop individual segments in
        // non-expired shards when a measurement has a shorter retention.
        if !per_measurement_cutoffs.is_empty() {
            let seg_to_drop: Vec<SegmentCatalogEntry> = {
                let catalog = self.catalog.read();
                catalog
                    .all_segments()
                    .into_iter()
                    .filter(|e| {
                        if let Some(&m_cutoff) = per_measurement_cutoffs.get(&e.measurement) {
                            e.max_timestamp < m_cutoff
                        } else {
                            false
                        }
                    })
                    .cloned()
                    .collect()
            };

            // A measurement's own retention is still subject to the rollup
            // gate: dropping raw data whose 15-minute tier has not been
            // computed destroys exactly what the tier was traded for. The
            // whole-shard pass above checks this; this one did not.
            let seg_to_drop: Vec<SegmentCatalogEntry> = seg_to_drop
                .into_iter()
                .filter(|e| {
                    if self.rollups_materialised_past(
                        &e.measurement,
                        e.max_timestamp.saturating_add(1),
                    ) {
                        true
                    } else {
                        warn!(
                            segment_id = ?e.segment_id,
                            measurement = %e.measurement,
                            "retention: rollups not yet materialised past this segment — preserving it"
                        );
                        counter!("chronix_retention_segments_awaiting_rollup_total").increment(1);
                        false
                    }
                })
                .collect();

            let retired = self.expire_segments(&seg_to_drop);
            total_segments += retired.total();
            total_bytes += retired.bytes_freed;
            segments_awaiting_readers += retired.deferred;
        }

        // A pass that removed segments changed what the database holds, so
        // every value derived from that has to be repaired — the cardinality
        // budget above all, because it is an admission limit.
        if total_segments > 0 {
            self.repair_live_series();
        }

        let result = retention::RetentionResult {
            shards_dropped,
            segments_deleted: total_segments,
            segments_preserved,
            segments_awaiting_readers,
            bytes_freed: total_bytes,
        };

        if result.shards_dropped > 0 || result.segments_deleted > 0 {
            counter!("chronix_retention_shards_dropped_total")
                .increment(result.shards_dropped as u64);
            info!(
                shards = result.shards_dropped,
                segments = result.segments_deleted,
                preserved = result.segments_preserved,
                awaiting_readers = result.segments_awaiting_readers,
                bytes = result.bytes_freed,
                "Retention enforced"
            );
        } else if result.segments_preserved > 0 {
            // Nothing was deleted *and* something was held back: the one
            // case an operator investigating disk usage needs to see.
            info!(
                preserved = result.segments_preserved,
                "Retention preserved every expired segment — rollups have not caught up"
            );
        }

        Ok(result)
    }

    /// Re-derive the cardinality budget from what the database still holds.
    ///
    /// `known_series` is the counter `max_series_cardinality` is checked
    /// against on every write. It was maintained by writes and by whole-series
    /// deletes, and **not by retention** — so a deployment with any tag churn
    /// climbed towards the limit for ever and eventually refused every write,
    /// with the data it was counting long since deleted. A restart healed it,
    /// which is the tell: the admission decision depended on process uptime.
    ///
    /// A repair rather than a second counter, because this is a derived value
    /// whose input keeps moving. It runs only on a pass that actually deleted
    /// something, so the cost — one sidecar read per surviving segment, no
    /// segment decoded — is paid once per shard rotation rather than per tick.
    ///
    /// The live set is the segments on disk **plus the memtables**: a series
    /// written a second ago is in no segment yet.
    pub(crate) fn repair_live_series(&self) {
        let started = std::time::Instant::now();
        // Memtables first, then the catalog — the order is load-bearing.
        // Data only ever moves one way, memtable → segment, so a flush
        // landing between the two reads is seen by the *second* one. Reading
        // the catalog first would leave a window in which a series had been
        // flushed out of the memtable and its segment had not yet been read,
        // and the repair would release a series whose data is on disk.
        let in_memory = self.shards.live_series();
        // The sidecars are read *outside* the catalog lock, under a lease.
        // Holding the read lock across that I/O blocked every `catalog.write()`
        // — which is where a flush registers its segment — for the whole pass,
        // and the pass is measured in seconds on a large instance. The lease
        // gives the same guarantee the lock did, that these files are still
        // there, without stopping the write path (see `db::leases`).
        let (entries, _lease) = {
            let catalog = self.catalog.read();
            let entries: Vec<SegmentCatalogEntry> = catalog
                .all_segments()
                .into_iter()
                .filter(|e| e.state == SegmentState::Active)
                .cloned()
                .collect();
            let lease = self
                .segment_leases
                .acquire(entries.iter().map(|e| e.segment_id));
            (entries, lease)
        };
        let on_disk = Self::series_on_disk(&entries, &self.segments_dir());
        let before = self.known_series.len();
        self.known_series
            .retain(|k| on_disk.contains(k.as_str()) || in_memory.contains(k.as_str()));
        let released = before.saturating_sub(self.known_series.len());
        if released == 0 {
            return;
        }
        // A released series releases its namespace's quota too.
        self.recount_namespace_series();

        // The last-value cache is a copy of each series' newest row, so it
        // has to forget the series the data no longer holds — otherwise a
        // device offline for longer than the retention window went on
        // answering `last_value()` with a reading nothing else can return.
        // Asked as a predicate rather than handed a set, so a million-series
        // budget is not copied to prune a cache.
        self.lvc
            .retain_series(|canonical| self.known_series.contains(canonical));

        // The namespace index is deliberately *not* pruned here. It answers
        // "may this namespace see this measurement", and a tenant whose
        // sensor went quiet for longer than the retention window must still
        // be able to query the table — a scoped `table_exist` that says no
        // turns an empty graph into a planning error. The index follows the
        // measurement, so it is pruned where a measurement is *dropped*.

        metrics::counter!("chronix_series_released_total").increment(released as u64);
        // The duration is reported because the pass is linear in the total
        // number of series entries across every surviving segment's sidecar,
        // and it runs on the maintenance thread — the same thread a full
        // memtable is waiting on. Measured at 25 ms for 500 segments × 50
        // series and 2.0 s for 8 000 × 500, so an operator seeing the latter
        // is seeing a real stall rather than guessing about one.
        info!(
            released,
            remaining = self.known_series.len(),
            duration_ms = started.elapsed().as_millis(),
            "Cardinality budget released for series whose data is gone"
        );
    }

    /// The canonical form of every series the active segments hold, read from
    /// the per-segment series sidecars — no segment is decoded.
    fn series_on_disk(
        entries: &[SegmentCatalogEntry],
        segments_dir: &std::path::Path,
    ) -> std::collections::HashSet<String> {
        let mut known = std::collections::HashSet::new();
        for entry in entries {
            for key in Self::series_keys_of(&entry.file.resolve(segments_dir), &entry.measurement) {
                known.insert(key.canonical_form().to_string());
            }
        }
        known
    }

    // ── Compaction ──────────────────────────────────────────────────

    /// Flush everything, bring rollups up to date, and merge small segments.
    ///
    /// The maintenance thread does the same on its interval, except that it
    /// leaves the open shards in memory. One merge pass runs at a time; a
    /// concurrent call returns `0`.
    ///
    /// # Returns
    ///
    /// The number of merges completed.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed or I/O fails.
    pub fn compact(&self) -> Result<usize> {
        let _active = self.write_operation("compaction")?;
        self.check_open()?;
        self.flush()?;
        self.merge_segments()
    }

    /// The rollup and merge half of [`compact`](Self::compact).
    pub(crate) fn merge_segments(&self) -> Result<usize> {
        let _active = self.write_operation("compaction")?;
        self.check_open()?;

        // Prevent concurrent compaction runs. If another thread
        // is already compacting, return immediately with 0 tasks.
        if self.compaction_running.swap(true, Ordering::AcqRel) {
            return Ok(0);
        }
        // Ensure the flag is cleared even on panic / early return.
        struct CompactionGuard<'a>(&'a AtomicBool);
        impl Drop for CompactionGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = CompactionGuard(&self.compaction_running);

        // Rollups ride on the background pass whether or not anything gets
        // compacted: a bucket becomes final by time passing, not by segment
        // count — and a gateway writing a few megabytes an hour never
        // reaches the compaction trigger at all. This runs *before* the
        // early return below for exactly that reason; it once ran after it,
        // and the `storage_lifecycle` example showed an empty rollup table.
        if let Err(e) = self.materialise_rollups() {
            warn!(error = %e, "Rollup materialisation failed");
        }

        // Inputs are chosen, leased, and their outputs' ids reserved under one
        // lock, so a segment flushed from here on sorts after the output and
        // keeps winning over what the merge carries.
        //
        // The lease is there because a task opens its inputs on a worker
        // thread, minutes later on a large shard, and retention or a drop
        // would otherwise unlink one. It is released before the results are
        // processed: this pass *retires* those inputs, and holding its own
        // lease would defer its own reclamation. See `db::leases`.
        let segments_dir = self.segments_dir();
        let (tasks, tombstones, input_lease) = {
            let mut catalog = self.catalog.write();
            let segments: Vec<SegmentCatalogEntry> = catalog
                .all_segments()
                .into_iter()
                .filter(|e| e.state == SegmentState::Active)
                .cloned()
                .collect();
            let tasks = self
                .compaction_picker
                .pick(&segments, &segments_dir, || catalog.next_segment_id());
            let lease = self.segment_leases.acquire(
                tasks
                    .iter()
                    .flat_map(|t| t.input_segments.iter().map(|e| e.segment_id)),
            );
            (tasks, std::sync::Arc::clone(catalog.tombstones()), lease)
        };

        // Emit compaction backlog metrics.
        let pending_input_segments: usize = tasks.iter().map(|t| t.input_segments.len()).sum();
        gauge!("chronix_compaction_pending_segments").set(pending_input_segments as f64);
        gauge!("chronix_compaction_pending_tasks").set(tasks.len() as f64);

        if tasks.is_empty() {
            return Ok(0);
        }

        let executor = CompactionExecutor::new(self.segment_writer.clone());
        #[cfg(feature = "field-encryption")]
        let executor = match &self.field_encryption {
            Some(enc) => executor.with_keys(std::sync::Arc::clone(&enc.reader)),
            None => executor,
        };
        let mut completed = 0;
        let compaction_start = std::time::Instant::now();

        // Ensure output directories exist before spawning threads.
        for task in &tasks {
            if let Some(parent) = task.output_path().parent() {
                std::fs::create_dir_all(parent)?;
            }
        }

        // Run compaction I/O in parallel — each task operates on a unique
        // (shard_id, measurement) combination, so there is zero data overlap.
        let max_par = self.config.compaction_concurrency.max(1);
        let execution_results: Vec<_> = std::thread::scope(|s| {
            let mut all_results = Vec::with_capacity(tasks.len());
            for chunk in tasks.chunks(max_par) {
                let handles: Vec<_> = chunk
                    .iter()
                    .map(|task| {
                        let executor = &executor;
                        let tombstones = &tombstones;
                        s.spawn(move || executor.execute(task, tombstones, &self.stop_maintenance))
                    })
                    .collect();
                for h in handles {
                    all_results.push(h.join().unwrap_or_else(|_| {
                        Err(chronix_engine::compaction::CompactionError::Internal(
                            "compaction thread panicked".into(),
                        ))
                    }));
                }
            }
            all_results
        });
        // Every input has been read; from here the pass only opens outputs.
        drop(input_lease);

        // Published one by one: each takes the locks a delete takes.
        for (task, result) in tasks.iter().zip(execution_results) {
            if matches!(
                result,
                Err(chronix_engine::compaction::CompactionError::Cancelled)
            ) {
                info!(shard = %task.shard_id, "compaction stopped: the database is closing");
                continue;
            }
            let outcome = result
                .map_err(|e| DbError::Internal(format!("compaction: {e}")))
                .and_then(|meta| self.publish_merge(task, meta.as_ref()));
            match outcome {
                Ok(true) => completed += 1,
                Ok(false) => {}
                Err(e) => {
                    counter!("chronix_compaction_failures_total").increment(1);
                    warn!(shard = %task.shard_id, error = %e, "Compaction task failed");
                }
            }
        }

        if completed > 0 {
            info!(tasks = completed, "Compaction pass completed");

            // Emit compaction metrics.
            let merged_segments: usize = tasks.iter().map(|t| t.input_segments.len()).sum();
            counter!("chronix_compaction_segments_merged_total").increment(merged_segments as u64);
            counter!("chronix_compaction_tasks_completed_total").increment(completed as u64);
            histogram!("chronix_compaction_duration_seconds")
                .record(compaction_start.elapsed().as_secs_f64());
            // Reset pending gauge after compaction completes.
            gauge!("chronix_compaction_pending_segments").set(0.0);
            gauge!("chronix_compaction_pending_tasks").set(0.0);

            // Compaction is what materialises a delete: the merge drops
            // tombstoned rows as it writes the output segment. Reclaiming
            // afterwards is therefore the one moment a tombstone can be
            // proven dead.
            self.gc_tombstones();
        }

        Ok(completed)
    }

    /// Put a finished merge in place of its inputs. Returns `false`, with the
    /// output removed, if an input was retired while the merge ran.
    fn publish_merge(
        &self,
        task: &CompactionTask,
        meta: Option<&chronix_engine::segment::SegmentMeta>,
    ) -> Result<bool> {
        // A delete holds this for read from listing the segments it scans to
        // recording its tombstones against them. Swapping them for the output
        // in between would leave the deleted rows alive in it.
        let _no_delete_in_flight = self.rollup_pass.write();

        let Some(meta) = meta else {
            // Every row was deleted: there is no output to publish.
            self.retire_segments(&task.input_segments);
            return Ok(true);
        };

        // Derived data first. The catalog entry is the moment the segment
        // exists for anyone else.
        chronix_engine::index::series_index::write(
            &meta.path,
            &meta.series_keys,
            chronix_engine::index::series_index::SegmentStamp::of(&meta.header),
        )?;
        let entry = catalog_entry(
            task.output_id,
            task.shard_id,
            task.input_segments[0].measurement.clone(),
            task.output.clone(),
            meta,
        );
        let inputs: Vec<chronix_core::SegmentId> =
            task.input_segments.iter().map(|s| s.segment_id).collect();

        let mut catalog = self.catalog.write();
        // Retention or a drop may have retired an input. Publishing the result
        // would make those rows visible again.
        let active = catalog
            .get_segments_for_shard(&task.shard_id)
            .iter()
            .filter(|e| e.state == SegmentState::Active && inputs.contains(&e.segment_id))
            .count();
        if active != inputs.len() {
            self.lock.unlink_segment_files(&task.output)?;
            return Ok(false);
        }
        // Output in, inputs out, tombstones extended to the output: one record.
        catalog.complete_compaction(entry, &inputs, super::unix_ms_now())?;

        {
            let mut blooms = self.blooms.write();
            for input in &inputs {
                blooms.remove(&input.0);
            }
            if let Some(bloom) = chronix_engine::index::series_index::bloom(&meta.series_keys) {
                blooms.insert(task.output_id.0, bloom);
            }
        }
        self.tag_index.replace_segments(
            &inputs,
            task.output_id,
            &chronix_engine::index::series_index::tag_pairs(&meta.series_keys),
        );

        // The inputs' bytes go now, unless a scan snapshotted them first; then
        // the next `gc()` finishes the job.
        self.reclaim_retired(&mut catalog, &task.input_segments, &mut Retired::default());
        info!(
            shard = %task.shard_id,
            input = inputs.len(),
            output_rows = meta.row_count,
            output_bytes = meta.byte_size,
            "Compaction task completed"
        );
        Ok(true)
    }

    /// Retire a set of segments.
    ///
    /// **Their rows leave the database now; their files leave when the last
    /// reader that could open them is gone.** Every pass that removes a
    /// segment goes through here — retention, a measurement drop, cold-tier
    /// archiving, the inputs of a compaction — so the four of them cannot
    /// disagree about the order of the catalog write, the index cleanup and
    /// the unlink, and none of them can pull a file out from under a scan
    /// that has already snapshotted its path (see `db::leases`).
    ///
    /// A segment a reader still holds is marked
    /// [`SegmentState::SoftDeleted`] — invisible to every query from this
    /// moment — and its file is unlinked by the next [`gc`](Self::gc).
    ///
    /// The caller must hold no catalog or bloom lock.
    pub(crate) fn retire_segments(&self, entries: &[SegmentCatalogEntry]) -> Retired {
        self.retire_segments_locked(&mut self.catalog.write(), entries)
    }

    /// Retire segments whose rows leave the database for good, after telling
    /// every rollup that reads them. The record comes first: a crash between
    /// the two leaves a tier that refuses a repair it could still have made,
    /// and the other order leaves one that wipes its own history.
    pub(crate) fn expire_segments(&self, entries: &[SegmentCatalogEntry]) -> Retired {
        let mut changed = Vec::new();
        {
            let mut registry = self.rollup_registry.write();
            for entry in entries {
                changed.extend(
                    registry
                        .expire_source(&entry.measurement, entry.max_timestamp.saturating_add(1)),
                );
            }
        }
        changed.sort_unstable();
        changed.dedup();
        if let Err(e) = self.persist_rollup_states(&changed) {
            warn!(error = %e, "could not record which rollup input is expiring; keeping the segments");
            return Retired {
                failed: entries.len(),
                ..Retired::default()
            };
        }
        self.retire_segments(entries)
    }

    pub(super) fn retire_segments_locked(
        &self,
        catalog: &mut chronix_engine::index::SegmentCatalog,
        entries: &[SegmentCatalogEntry],
    ) -> Retired {
        let mut out = Retired::default();
        if entries.is_empty() {
            return out;
        }
        let now_ms = super::unix_ms_now();
        let mut marked = Vec::with_capacity(entries.len());
        {
            let mut blooms = self.blooms.write();
            // The durable marker serves both readers and I/O retries. Losing
            // the name before a failed unlink would make the next drop return
            // an empty success while the original file was still on disk.
            let synced = catalog.in_one_sync(|cat| {
                for entry in entries {
                    match cat.soft_delete_segment(entry.segment_id, now_ms) {
                        Ok(true) => {
                            blooms.remove(&entry.segment_id.0);
                            self.tag_index.remove_segment(entry.segment_id);
                            marked.push(entry);
                        }
                        Ok(false) => {} // A concurrent pass already retired it.
                        Err(e) => {
                            warn!(segment_id = ?entry.segment_id, error = %e, "failed to retire segment");
                            out.failed += 1;
                        }
                    }
                }
                Ok(())
            });
            if let Err(e) = synced {
                warn!(error = %e, "retirement markers could not be synced; keeping segment files");
                out.failed += marked.len();
                return out;
            }
        }

        self.reclaim_retired(catalog, marked, &mut out);
        if out.deferred > 0 {
            counter!("chronix_segments_retired_awaiting_readers_total")
                .increment(out.deferred as u64);
        }
        out
    }

    /// Finish previously synced retirement markers. Checkpoints may lease
    /// retired segments too, so hold the catalog write lock through unlink.
    fn reclaim_retired<'a>(
        &self,
        catalog: &mut chronix_engine::index::SegmentCatalog,
        entries: impl IntoIterator<Item = &'a SegmentCatalogEntry>,
        out: &mut Retired,
    ) {
        let synced = catalog.in_one_sync(|cat| {
            for entry in entries {
                if self.segment_leases.is_leased(entry.segment_id) {
                    out.deferred += 1;
                    continue;
                }
                let bytes = match self.lock.unlink_segment_files(&entry.file) {
                    Ok(true) => entry.byte_size,
                    Ok(false) => 0,
                    Err(e) => {
                        warn!(segment = %entry.file, error = %e, "failed to remove segment and sidecar");
                        out.failed += 1;
                        continue;
                    }
                };
                match cat.remove_segment(entry.segment_id) {
                    Ok(Some(_)) => {
                        out.removed += 1;
                        out.bytes_freed += bytes;
                    }
                    Ok(None) => {}
                    Err(e) => {
                        warn!(segment_id = ?entry.segment_id, error = %e, "failed to clear retirement marker");
                        out.failed += 1;
                    }
                }
            }
            Ok(())
        });
        if let Err(e) = synced {
            warn!(error = %e, "failed to sync cleared retirement markers");
            out.failed += out.removed;
            out.removed = 0;
            out.bytes_freed = 0;
        }
    }

    /// Retry retirement markers left by a leased file or a failed unlink.
    ///
    /// Returns the number of segments reclaimed. Files with active leases or
    /// unresolved I/O errors remain marked for a later maintenance pass.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed or catalog persistence fails.
    pub fn gc(&self) -> Result<usize> {
        let _active = self.write_operation("garbage collection")?;
        self.check_open()?;

        let removed = {
            let mut catalog = self.catalog.write();
            let retired: Vec<_> = catalog.retired_segments().into_iter().cloned().collect();
            // A previous attempt may have returned a marker fsync error.
            // Re-establish durability before acting on in-memory markers.
            catalog.sync_manifest()?;
            let mut out = Retired::default();
            self.reclaim_retired(&mut catalog, &retired, &mut out);
            out.removed
        };
        if removed > 0 {
            counter!("chronix_gc_segments_deleted_total").increment(removed as u64);
            info!(
                segments = removed,
                "GC: removed the files of segments a reader had been holding"
            );
            // Removing the last segment a series had is the moment it stops
            // existing, and the cardinality budget is an admission limit.
            self.repair_live_series();
        }

        // Unconditionally, because this is the only caller: a tombstone is
        // reclaimable once every segment it was issued against has left the
        // catalog, and segments now leave through `retire_segments` without
        // passing through here at all. Gating it on `removed > 0` — which it
        // was, when every retirement was a soft delete this pass collected —
        // would leave the set growing for ever on a database whose reads
        // never collide with its retirements, which is most of them.
        let tombstones_removed = self.gc_tombstones();
        if tombstones_removed > 0 {
            info!(
                tombstones = tombstones_removed,
                "GC: cleaned up stale tombstones"
            );
        }

        // Hard-delete measurements whose soft-delete TTL has elapsed.
        let measurement_drops = self.gc_pending_measurement_drops()?;
        if measurement_drops > 0 {
            info!(
                measurements = measurement_drops,
                "GC: hard-deleted pending measurement drops"
            );
        }

        Ok(removed)
    }

    /// The newest timestamp this database holds, on disk or in memory.
    ///
    /// `on_disk` is the maximum over active segments, which the caller
    /// supplies from whatever catalog snapshot it already holds — retention
    /// derives its shard bounds from the same one, and taking a second read
    /// would let a flush land between them.
    ///
    /// The in-memory term matters: a database whose newest data is still
    /// unflushed must not read as one that stopped writing. The active
    /// shard's *start* is used rather than its end, which can only hold the
    /// reference back — the conservative direction.
    fn newest_data_ns(&self, on_disk: Option<i64>) -> Option<i64> {
        let shard_ns = i64::try_from(self.config.shard_duration.as_nanos()).unwrap_or(i64::MAX);
        let in_memory = self
            .shards
            .active_shard()
            .map(|s| s.0.saturating_mul(shard_ns));
        match (on_disk, in_memory) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        }
    }

    /// Hard-delete measurements whose soft-delete TTL has elapsed.
    ///
    /// Returns the number of hard drops accepted. GC retries any leased files.
    /// A failed drop remains pending and resumes on a later pass.
    pub fn gc_pending_measurement_drops(&self) -> Result<usize> {
        let _active = self.write_operation("garbage collection")?;
        // Cap wall time at the newest data, as retention does. A clock jump
        // on an offline device must not shorten the restore window.
        let reference_ns = retention::retention_reference(
            Self::now_ns(),
            self.newest_data_ns(
                self.catalog
                    .read()
                    .all_segments()
                    .into_iter()
                    .filter(|e| e.state == SegmentState::Active)
                    .map(|e| e.max_timestamp)
                    .max(),
            ),
        );
        let reference_ms = u64::try_from(reference_ns / 1_000_000).unwrap_or(0);

        let expired: Vec<String> = self
            .catalog
            .read()
            .pending_measurement_drops()
            .iter()
            .filter(|&(_, &deadline)| reference_ms >= deadline)
            .map(|(m, _)| m.clone())
            .collect();

        if expired.is_empty() {
            return Ok(0);
        }

        let mut dropped = 0;
        for measurement in &expired {
            // Restore and a new drop may both have run since the snapshot.
            // Recheck the deadline and claim this drop before unlinking.
            let _pass = self.rollup_pass.write();
            {
                let mut catalog = self.catalog.write();
                match catalog.pending_measurement_drops().get(measurement) {
                    Some(&super::delete::HARD_DROP_STARTED) => catalog.sync_manifest()?,
                    Some(deadline) if *deadline <= reference_ms => {
                        catalog.set_measurement_pending_drop(
                            measurement,
                            super::delete::HARD_DROP_STARTED,
                        )?;
                    }
                    _ => continue,
                }
            }
            info!(measurement, "GC: hard-deleting soft-deleted measurement");
            if self.hard_delete_measurement(measurement)?.segments_failed == 0 {
                dropped += 1;
            }
        }

        Ok(dropped)
    }

    /// Restore a measurement that was soft-deleted but whose TTL hasn't
    /// elapsed yet.
    ///
    /// Cancels the pending drop, durably, so it becomes visible in queries
    /// again. Returns `true` if the measurement was pending deletion and was
    /// restored, `false` if it was not pending.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed, or the manifest cannot be
    /// written.
    pub fn restore_measurement(&self, measurement: &str) -> Result<bool> {
        let _active = self.write_operation("restoring a measurement")?;
        self.check_open()?;
        let _pass = self.rollup_pass.write();
        let mut catalog = self.catalog.write();
        // GC records an immediately due deadline before its first unlink.
        // Partial hard deletion is irreversible, including across restart.
        if catalog.pending_measurement_drops().get(measurement)
            == Some(&super::delete::HARD_DROP_STARTED)
        {
            return Ok(false);
        }
        let was_pending = catalog.cancel_measurement_pending_drop(measurement)?;
        if was_pending {
            info!(measurement, "Measurement restored from soft-delete");
        }
        Ok(was_pending)
    }

    /// Check whether a measurement is pending soft-delete.
    #[must_use]
    pub fn is_measurement_pending_drop(&self, measurement: &str) -> bool {
        self.catalog.read().is_measurement_pending_drop(measurement)
    }

    /// Flush a single shard to per-measurement segment files.
    ///
    /// Registration — catalog, indexes, sidecar — runs *inside* the engine's
    /// flush window, so the memtable is released only once every segment it
    /// produced is in the catalog. A failure at any step keeps the memtable
    /// frozen for the next attempt and removes the files of this attempt.
    pub fn flush_shard(&self, shard_id: ShardId) -> Result<Vec<FlushResult>> {
        let _active = self.write_operation("flush")?;
        self.flush_shard_in_pass(shard_id)
    }

    fn flush_shard_in_pass(&self, shard_id: ShardId) -> Result<Vec<FlushResult>> {
        let shard_flush_start = std::time::Instant::now();
        let outcome = self.shards.flush_shard_with(shard_id, |results| {
            self.register_flushed(shard_id, results)
                .map_err(|e| chronix_engine::memtable::MemtableError::Flush(e.to_string()))
        });
        match outcome {
            Ok(results) => {
                let shard_label = shard_id.to_string();
                histogram!("chronix_flush_shard_duration_seconds", "shard" => shard_label.clone())
                    .record(shard_flush_start.elapsed().as_secs_f64());
                let rows: u64 = results.iter().map(|r| r.segment_meta.row_count).sum();
                let bytes: u64 = results.iter().map(|r| r.segment_meta.byte_size).sum();
                counter!("chronix_flush_shard_rows_total", "shard" => shard_label.clone())
                    .increment(rows);
                counter!("chronix_flush_shard_bytes_total", "shard" => shard_label)
                    .increment(bytes);
                Ok(results)
            }
            Err(chronix_engine::memtable::MemtableError::NoFrozenMemtable) => Ok(Vec::new()),
            Err(e) => Err(e.into()),
        }
    }

    /// Register the segments of one flush: all of them in one catalog record.
    ///
    /// Everything that can fail runs before that record, because on an error
    /// the caller deletes the files and keeps the memtable. A catalog that
    /// already named some of them would then refer to files that are gone.
    fn register_flushed(&self, shard_id: ShardId, results: &[FlushResult]) -> Result<()> {
        let segments_dir = self.segments_dir();
        let mut files = Vec::with_capacity(results.len());
        for result in results {
            let meta = &result.segment_meta;
            // The writer is handed an absolute path and the catalog stores a
            // relative one, so this is the one place the two meet.
            let file = chronix_core::SegmentFile::from_absolute(&meta.path, &segments_dir)
                .map_err(|e| {
                    DbError::Internal(format!(
                        "flushed segment is not in the segments directory: {e}"
                    ))
                })?;
            chronix_engine::index::series_index::write(
                &meta.path,
                &result.segment_meta.series_keys,
                chronix_engine::index::series_index::SegmentStamp::of(&meta.header),
            )?;
            debug!(
                shard = %shard_id,
                measurement = %result.measurement,
                segment = %meta.path.display(),
                rows = meta.row_count,
                "Shard flushed to segment"
            );
            files.push(file);
        }

        let ids: Vec<chronix_core::SegmentId> = {
            let mut catalog = self.catalog.write();
            let entries: Vec<SegmentCatalogEntry> = results
                .iter()
                .zip(files)
                .map(|(result, file)| {
                    catalog_entry(
                        catalog.next_segment_id(),
                        shard_id,
                        result.measurement.clone(),
                        file,
                        &result.segment_meta,
                    )
                })
                .collect();
            let ids = entries.iter().map(|e| e.segment_id).collect();
            catalog.add_segments(entries)?;
            ids
        };

        let mut blooms = self.blooms.write();
        for (result, id) in results.iter().zip(ids) {
            Self::index_series_keys(
                &mut blooms,
                &self.tag_index,
                id,
                &result.segment_meta.series_keys,
            );
            let meta = &result.segment_meta;
            if meta.uncompressed_bytes > 0 && meta.byte_size > 0 {
                histogram!("chronix_segment_compression_ratio")
                    .record(meta.uncompressed_bytes as f64 / meta.byte_size as f64);
            }
        }
        Ok(())
    }
}

/// What one call to [`Chronix::retire_segments`] did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Retired {
    /// Segments whose catalog entry and file are both gone.
    pub(crate) removed: usize,
    /// Per-segment failures to retire the entry or remove its files.
    pub(crate) failed: usize,
    /// Segments taken out of every query but whose file a running scan still
    /// holds. Unlinked by the next [`Chronix::gc`].
    pub(crate) deferred: usize,
    /// Bytes actually reclaimed — the deferred segments' bytes are not
    /// counted, because they are still on the disk.
    pub(crate) bytes_freed: u64,
}

impl Retired {
    /// Segments this pass removed from the database, whether or not their
    /// bytes have gone yet.
    pub(crate) const fn total(self) -> usize {
        self.removed + self.deferred
    }
}

/// The measurement a plan ultimately scans.
///
/// `QueryPlan` is a plain enum with no accessors, and every shape wraps a
/// `Scan` at the bottom, so this walks down to it. An empty name for a plan
/// that has no scan under it, which no export can produce.
#[cfg(feature = "field-encryption")]
fn scan_measurement(plan: &QueryPlan) -> String {
    match plan {
        QueryPlan::Scan { measurement, .. } => measurement.clone(),
        QueryPlan::Limit { source, .. }
        | QueryPlan::Aggregate { source, .. }
        | QueryPlan::Downsample { source, .. } => scan_measurement(source),
        _ => String::new(),
    }
}

/// The catalog's description of a segment the writer has finished.
fn catalog_entry(
    segment_id: chronix_core::SegmentId,
    shard_id: ShardId,
    measurement: String,
    file: chronix_core::SegmentFile,
    meta: &chronix_engine::segment::SegmentMeta,
) -> SegmentCatalogEntry {
    SegmentCatalogEntry {
        segment_id,
        shard_id,
        measurement,
        file,
        min_timestamp: meta.min_timestamp,
        max_timestamp: meta.max_timestamp,
        row_count: meta.row_count,
        series_count: meta.series_count,
        byte_size: meta.byte_size,
        row_group_count: meta.row_group_count,
        column_count: meta.column_count,
        column_stats: meta
            .column_metas
            .iter()
            .map(|cm| CatalogColumnStats {
                name: cm.name.clone(),
                data_type: cm.data_type,
                role: cm.role,
                decimal_scale: cm.decimal_scale,
                stats: cm.stats.clone(),
            })
            .collect(),
        state: SegmentState::Active,
    }
}
