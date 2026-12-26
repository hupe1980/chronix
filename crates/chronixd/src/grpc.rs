//! gRPC service implementation for the Chronix API.
//!
//! Implements `chronix_service_server::ChronixService` backed by the
//! same `Arc<Chronix>` database instance shared with the REST layer.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::debug;

use chronix::Chronix;
use chronix::prelude::*;

use crate::error::ServerError;
use crate::proto;

/// gRPC service handler with server-side batching and deduplication.
pub struct ChronixGrpcService {
    db: Arc<Chronix>,
    start_time: Instant,
    /// Per-namespace DataFusion SQL session contexts.
    ///
    /// One shared context would make every gRPC `SqlQuery` read every
    /// tenant's rows regardless of the `x-namespace` metadata.
    sql_contexts: crate::namespace::SqlContexts,
    /// Batch size threshold for `StreamWrite`.
    stream_batch_size: usize,
    /// Batch flush interval for `StreamWrite`.
    stream_batch_interval: Duration,
    /// Dedup keys of messages written recently, when deduplication is on.
    dedup: Option<crate::http::WriteDedupCache>,
    /// The bounds queries run under, on slots shared with the other protocols.
    limits: crate::query_slots::QueryLimits,
    /// Maximum duration for a single write batch (`Duration::ZERO` = no deadline).
    /// Prevents stuck writes from exhausting the thread-pool.
    write_timeout: Duration,
    /// The checks every request passes.
    gate: crate::namespace::Gate,
    /// Per-namespace ingestion-rate limits, charged per point on every write.
    ingest: crate::rate_limit::NamespaceIngestLimiter,
}

impl ChronixGrpcService {
    /// Create a new gRPC service backed by the given database.
    pub fn new(db: Arc<Chronix>, start_time: Instant) -> Self {
        let sql_contexts = crate::namespace::SqlContexts::new(db.clone());
        Self {
            db,
            start_time,
            sql_contexts,
            stream_batch_size: 10_000,
            stream_batch_interval: Duration::from_millis(100),
            dedup: crate::http::WriteDedupCache::new(300, 1_000_000),
            limits: crate::query_slots::QueryLimits::default(),
            write_timeout: Duration::ZERO,
            gate: crate::namespace::Gate::open(),
            ingest: crate::rate_limit::NamespaceIngestLimiter::new(),
        }
    }

    /// When `StreamWrite` flushes what it has buffered: at `size` points, or
    /// after `interval`.
    #[must_use]
    pub fn with_stream_batches(mut self, size: usize, interval: Duration) -> Self {
        self.stream_batch_size = size;
        self.stream_batch_interval = interval;
        self
    }

    /// Remember dedup keys in `cache`; `None` turns deduplication off.
    #[must_use]
    pub fn with_dedup(mut self, cache: Option<crate::http::WriteDedupCache>) -> Self {
        self.dedup = cache;
        self
    }

    /// Put requests through `gate`, the one the other protocols use.
    #[must_use]
    pub fn with_gate(mut self, gate: crate::namespace::Gate) -> Self {
        self.gate = gate;
        self
    }

    /// Share the server's per-namespace ingestion limits.
    #[must_use]
    pub fn with_ingest_limiter(
        mut self,
        ingest: crate::rate_limit::NamespaceIngestLimiter,
    ) -> Self {
        self.ingest = ingest;
        self
    }

    /// Run queries under `limits`.
    #[must_use]
    pub fn with_query_limits(mut self, limits: crate::query_slots::QueryLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Set the write-batch timeout.
    pub fn with_write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = timeout;
        self
    }
}

type GrpcResult<T> = Result<Response<T>, Status>;
type QueryStream =
    Pin<Box<dyn tokio_stream::Stream<Item = Result<proto::QueryResponse, Status>> + Send>>;

#[tonic::async_trait]
impl proto::chronix_service_server::ChronixService for ChronixGrpcService {
    /// Write a batch of points.
    async fn write(
        &self,
        request: Request<proto::WriteRequest>,
    ) -> GrpcResult<proto::WriteResponse> {
        let scope = self
            .gate
            .rpc(chronix_security::authz::ChronixAction::Write, &request)?;
        let req = request.into_inner();
        let points = req
            .points
            .iter()
            .cloned()
            .map(proto_point_to_point)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_grpc_status())?;

        let count = points.len() as u64;

        crate::util::insert_batch_with_mode(
            &self.db,
            &self.ingest,
            scope.as_deref(),
            points,
            self.write_timeout,
            crate::util::WriteMode::from_flag(req.backfill),
        )
        .await
        .map_err(|e| e.to_grpc_status())?;

        debug!(count, "wrote points via gRPC");
        metrics::counter!("chronix_grpc_points_written_total").increment(count);

        Ok(Response::new(proto::WriteResponse { written: count }))
    }

    /// Client-streaming write with server-side batching, deduplication,
    /// and at-least-once delivery semantics.
    ///
    /// Points are accumulated in a buffer and flushed when either the batch
    /// size threshold or the batch interval is reached. When the client
    /// closes the stream, remaining buffered points are drained before the
    /// final acknowledgement is returned (graceful close).
    ///
    /// If a `dedup_key` is provided on a message and was already seen
    /// within the deduplication window, the message is silently skipped.
    async fn stream_write(
        &self,
        request: Request<Streaming<proto::StreamWriteRequest>>,
    ) -> GrpcResult<proto::StreamWriteResponse> {
        let scope = self
            .gate
            .rpc(chronix_security::authz::ChronixAction::Write, &request)?;
        let mut stream = request.into_inner();
        let mut total_written: u64 = 0;
        let mut last_batch_written: u64 = 0;
        let mut buffer: Vec<Point> = Vec::with_capacity(self.stream_batch_size);
        // Claims on the dedup keys of the messages in `buffer`. A key means
        // "written" once that buffer has reached the database, and is
        // released with its claim if it never does.
        let mut pending: Vec<crate::http::WriteClaim> = Vec::new();

        let mut interval = tokio::time::interval(self.stream_batch_interval);
        interval.tick().await; // consume initial immediate tick

        loop {
            tokio::select! {
                biased; // prefer messages over timer ticks

                msg = stream.message() => {
                    match msg? {
                        Some(req) => {
                            if let Some(cache) = &self.dedup
                                && !req.dedup_key.is_empty()
                            {
                                use crate::http::Claim;
                                // A repeat of a message still in this buffer.
                                if pending.iter().any(|claim| claim.key() == req.dedup_key) {
                                    continue;
                                }
                                match cache.claim(scope.as_deref(), &req.dedup_key) {
                                    Claim::New(claim) => pending.push(claim),
                                    Claim::Written => {
                                        debug!(dedup_key = %req.dedup_key, "skipping duplicate stream message");
                                        continue;
                                    }
                                    // Skipping it would acknowledge a write
                                    // that may yet fail.
                                    Claim::InFlight => {
                                        return Err(Status::aborted(format!(
                                            "dedup key {:?} is being written by another stream; retry",
                                            req.dedup_key
                                        )));
                                    }
                                }
                            }

                            // ── Parse points ───────────────────────────
                            let points = req
                                .points
                                .into_iter()
                                .map(proto_point_to_point)
                                .collect::<Result<Vec<_>, _>>()
                                .map_err(|e| e.to_grpc_status())?;
                            buffer.extend(points);

                            // ── Flush if batch threshold reached ───────
                            if buffer.len() >= self.stream_batch_size {
                                let count = flush_point_buffer(&self.db, &self.ingest, scope.as_deref(), &mut buffer, self.write_timeout).await?;
                                total_written += count;
                                last_batch_written = count;
                                pending.drain(..).for_each(crate::http::WriteClaim::commit);
                            }
                        }
                        None => {
                            // ── Graceful close: drain remaining buffer ─
                            if !buffer.is_empty() {
                                let count = flush_point_buffer(&self.db, &self.ingest, scope.as_deref(), &mut buffer, self.write_timeout).await?;
                                total_written += count;
                                last_batch_written = count;
                                pending.drain(..).for_each(crate::http::WriteClaim::commit);
                            }
                            break;
                        }
                    }
                }

                _ = interval.tick() => {
                    // ── Periodic flush ──────────────────────────────
                    if !buffer.is_empty() {
                        let count = flush_point_buffer(&self.db, &self.ingest, scope.as_deref(), &mut buffer, self.write_timeout).await?;
                        total_written += count;
                        last_batch_written = count;
                        pending.drain(..).for_each(crate::http::WriteClaim::commit);
                    }
                }
            }
        }

        debug!(total_written, "stream write completed via gRPC");
        metrics::counter!("chronix_grpc_stream_points_written_total").increment(total_written);

        Ok(Response::new(proto::StreamWriteResponse {
            total_written,
            batch_written: last_batch_written,
        }))
    }

    /// Server-streaming query.
    type QueryStream = QueryStream;

    async fn query(&self, request: Request<proto::QueryRequest>) -> GrpcResult<Self::QueryStream> {
        let scope = self
            .gate
            .rpc(chronix_security::authz::ChronixAction::Read, &request)?;
        let req = request.into_inner();
        let db = self.db.clone();
        if !db.has_measurement_in(scope.as_deref(), &req.measurement) {
            return Err(Status::not_found(format!(
                "measurement not found: {}",
                req.measurement
            )));
        }

        let mut builder = db
            .query()
            .measurement(&req.measurement)
            .namespace_scope(scope.as_deref());
        if let Some(range) = &req.range {
            builder = builder.range(range.start, range.end);
        }
        for tag in &req.tag_filters {
            builder = builder.tag(&tag.key, &tag.value);
        }
        for field in &req.field_columns {
            builder = builder.field(field);
        }
        if req.limit > 0 {
            builder = builder.limit(req.limit as usize);
        }
        let plan = builder
            .build()
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let timeout = self.limits.timeout;
        let slot = self
            .limits
            .slots
            .acquire(timeout)
            .await
            .map_err(|e| e.to_grpc_status())?;
        let deadline = (!timeout.is_zero()).then(|| tokio::time::Instant::now() + timeout);

        // The scan reads one time bucket per step and waits for the client to
        // take it, so the server never holds the whole result. A client that
        // stops taking holds the slot no longer than the deadline.
        let (tx, rx) = mpsc::channel(4);
        let runtime = tokio::runtime::Handle::current();
        let scan = tokio::task::spawn_blocking(move || -> Result<(), Status> {
            let _slot = slot;
            let failed = |e| ServerError::Db(e).to_grpc_status();
            let messages = db
                .execute_iter(&plan)
                .map_err(failed)?
                .flat_map(|batch| match batch {
                    Ok(batch) => message_sized(&batch).map(Ok).collect(),
                    Err(e) => vec![Err(e)],
                });
            for part in messages {
                let rows = record_batch_to_proto_rows(&part.map_err(failed)?);
                let send = tx.send(Ok(proto::QueryResponse { rows }));
                let sent = match deadline {
                    None => runtime.block_on(send),
                    Some(at) => runtime
                        .block_on(async { tokio::time::timeout_at(at, send).await })
                        .map_err(|_| {
                            Status::deadline_exceeded(format!(
                                "the result was not read within {timeout:?} \
                                 (server.sql_query_timeout_secs)"
                            ))
                        })?,
                };
                if sent.is_err() {
                    return Ok(()); // the client is gone
                }
            }
            Ok(())
        });
        // How the scan ended follows its rows, so a result cut short never
        // looks complete.
        let outcome = futures::stream::once(scan).filter_map(|end| async move {
            match end {
                Ok(Ok(())) => None,
                Ok(Err(status)) => Some(Err(status)),
                Err(e) => Some(Err(Status::internal(e.to_string()))),
            }
        });

        metrics::counter!("chronix_grpc_queries_total").increment(1);
        let stream = ReceiverStream::new(rx).chain(outcome);
        Ok(Response::new(Box::pin(stream) as Self::QueryStream))
    }

    /// Get measurement schema.
    async fn get_schema(
        &self,
        request: Request<proto::SchemaRequest>,
    ) -> GrpcResult<proto::SchemaResponse> {
        let scope = self
            .gate
            .rpc(chronix_security::authz::ChronixAction::Read, &request)?;
        let measurement = request.into_inner().measurement;

        // The registry is process-wide; a namespace sees what it holds.
        if !self.db.has_measurement_in(scope.as_deref(), &measurement) {
            return Err(Status::not_found(format!(
                "measurement not found: {measurement}"
            )));
        }

        let schema = self
            .db
            .schema(&measurement)
            .ok_or_else(|| Status::not_found(format!("measurement not found: {measurement}")))?;

        let columns = schema_to_proto_columns(&schema);

        Ok(Response::new(proto::SchemaResponse {
            measurement,
            columns,
        }))
    }

    /// List all measurements.
    async fn list_measurements(
        &self,
        _request: Request<proto::ListMeasurementsRequest>,
    ) -> GrpcResult<proto::ListMeasurementsResponse> {
        let db = self.db.clone();
        // The registry is process-wide; a namespace sees what it holds.
        let scope = self
            .gate
            .rpc(chronix_security::authz::ChronixAction::Read, &_request)?;

        let measurements = tokio::task::spawn_blocking(move || {
            let names = db.measurement_names_in(scope.as_deref());
            let mut infos = Vec::new();
            for name in names {
                if let Some(schema) = db.schema(&name) {
                    let columns = schema_to_proto_columns(&schema);
                    infos.push(proto::MeasurementInfo { name, columns });
                }
            }

            infos
        })
        .await
        .map_err(|e| Status::internal(e.to_string()))?;

        Ok(Response::new(proto::ListMeasurementsResponse {
            measurements,
        }))
    }

    /// Delete points matching predicates.
    async fn delete(
        &self,
        request: Request<proto::DeleteRequest>,
    ) -> GrpcResult<proto::DeleteResponse> {
        let caller = self
            .gate
            .rpc_caller(chronix_security::authz::ChronixAction::Delete, &request)?;
        let scope = caller.scope.clone();
        let req = request.into_inner();
        let measurement = req.measurement.clone();
        let db = self.db.clone();

        #[allow(clippy::result_large_err)] // tonic::Status
        let outcome = tokio::task::spawn_blocking(move || {
            let mut builder = db.delete_builder().measurement(&req.measurement);
            if let Some(ref ns) = scope {
                builder = builder.tag(chronix_core::NAMESPACE_TAG, ns);
            }
            for tag in &req.tag_filters {
                builder = builder.tag(&tag.key, &tag.value);
            }
            if let Some(ref range) = req.range {
                builder = builder.range(range.start, range.end);
            }
            let request = builder
                .build()
                .map_err(|e| Status::invalid_argument(format!("delete build error: {e}")))?;
            db.execute_delete(&request)
                .map_err(|e| ServerError::Db(e).to_grpc_status())
        })
        .await
        .map_err(|e| Status::internal(e.to_string()))??;
        self.gate.record_delete(
            &caller,
            &measurement,
            &[
                ("series_tombstoned", outcome.series_tombstoned.to_string()),
                ("complete", outcome.is_complete().to_string()),
            ],
        );

        Ok(Response::new(proto::DeleteResponse {
            deleted: outcome.series_tombstoned,
            segments_skipped: outcome.segments_skipped,
        }))
    }

    /// Drop an entire measurement.
    async fn drop_measurement(
        &self,
        request: Request<proto::DropMeasurementRequest>,
    ) -> GrpcResult<proto::DropMeasurementResponse> {
        let caller = self
            .gate
            .rpc_caller(chronix_security::authz::ChronixAction::Delete, &request)?;
        let name = request.into_inner().measurement;
        let measurement = name.clone();
        let db = self.db.clone();

        // A measurement is shared between tenants, so under multi-tenancy
        // "drop" means "delete this namespace's series of it" — dropping the
        // measurement itself would take every tenant's data and the schema.
        use proto::drop_measurement_response::Outcome;
        let outcome = match caller.scope.clone() {
            None => {
                let report = tokio::task::spawn_blocking(move || db.drop_measurement(&name))
                    .await
                    .map_err(|e| Status::internal(e.to_string()))?
                    .map_err(|e| ServerError::Db(e).to_grpc_status())?;
                Outcome::Measurement(proto::MeasurementRetirement {
                    segments_removed: report.segments_removed as u64,
                    segments_deferred: report.segments_deferred as u64,
                    segments_failed: report.segments_failed as u64,
                    scheduled_for_ms: report.scheduled_for_ms,
                })
            }
            Some(ns) => {
                let request =
                    crate::namespace::scoped_delete_request(&db, Some(&ns), &name, [], None)
                        .map_err(|e| e.to_grpc_status())?;
                let report = tokio::task::spawn_blocking(move || db.execute_delete(&request))
                    .await
                    .map_err(|e| Status::internal(e.to_string()))?
                    .map_err(|e| ServerError::Db(e).to_grpc_status())?;
                Outcome::Series(proto::DeleteResponse {
                    deleted: report.series_tombstoned,
                    segments_skipped: report.segments_skipped,
                })
            }
        };
        self.gate.record_delete(
            &caller,
            &measurement,
            &[("outcome", format!("{outcome:?}"))],
        );
        Ok(Response::new(proto::DropMeasurementResponse {
            outcome: Some(outcome),
        }))
    }

    /// Server metadata.
    async fn server_info(
        &self,
        request: Request<proto::ServerInfoRequest>,
    ) -> GrpcResult<proto::ServerInfoResponse> {
        let scope = self
            .gate
            .rpc(chronix_security::authz::ChronixAction::Read, &request)?;
        let uptime = self.start_time.elapsed().as_secs();
        let measurement_count = self.db.measurement_names_in(scope.as_deref()).len() as u64;

        Ok(Response::new(proto::ServerInfoResponse {
            version: env!("CARGO_PKG_VERSION").to_string(),
            uptime_seconds: uptime,
            measurement_count,
        }))
    }

    /// Execute a SQL query via DataFusion.
    ///
    /// The result is cut at the server's row ceiling, and says so.
    async fn execute_sql(
        &self,
        request: Request<proto::SqlRequest>,
    ) -> GrpcResult<proto::SqlResponse> {
        let scope = self
            .gate
            .rpc(chronix_security::authz::ChronixAction::Read, &request)?;
        let query = request.into_inner().query;
        debug!(%query, "gRPC ExecuteSql");

        // Plan and verify *before* executing. `SessionContext::sql`
        // would apply DDL/`SET` side effects to the shared session before we
        // ever got a chance to inspect the plan.
        let sql_ctx = self.sql_contexts.get(scope.as_deref());
        let df = chronix::sql::sql_read_only(&sql_ctx, &query)
            .await
            .map_err(|e| Status::invalid_argument(format!("SQL error: {e}")))?;

        let result = self.limits.sql(df).await.map_err(|e| e.to_grpc_status())?;
        let columns = result
            .schema
            .fields()
            .iter()
            .map(|f| proto::SqlColumnMeta {
                name: f.name().clone(),
                data_type: f.data_type().to_string(),
            })
            .collect();
        let mut rows = Vec::new();
        for batch in &result.batches {
            for row in 0..batch.num_rows() {
                let values = batch.columns().iter();
                let values = values
                    .map(|column| arrow_to_sql_value(column, row))
                    .collect();
                rows.push(proto::SqlRow { values });
            }
        }

        let row_count = rows.len() as u64;
        Ok(Response::new(proto::SqlResponse {
            columns,
            rows,
            row_count,
            truncated: result.truncated,
        }))
    }
}

// ── Conversion helpers ─────────────────────────────────────────────────

/// Convert an Arrow array cell to a protobuf `SqlValue`.
///
/// Scalars keep a native proto field — a `double` carries `NaN` and the
/// infinities, which JSON cannot. Everything with no scalar home goes through
/// [`crate::wire::value::to_json`], the encoding every surface shares, and
/// arrives in `SqlValue.json`.
fn arrow_to_sql_value(col: &arrow::array::ArrayRef, row: usize) -> proto::SqlValue {
    use arrow::array::*;
    use arrow::datatypes::{DataType as D, TimeUnit};

    if col.is_null(row) {
        return proto::SqlValue {
            value: None,
            is_null: true,
        };
    }

    // A downcast that disagrees with `data_type()` is an Arrow invariant
    // violation. Falling through to the JSON encoder keeps the cell
    // *reported* either way — it reaches the same conclusion by a slower
    // road, and never silently vanishes.
    macro_rules! scalar {
        ($ty:ty, $wrap:path, $conv:expr) => {
            match col.as_any().downcast_ref::<$ty>() {
                #[allow(clippy::redundant_closure_call)]
                Some(a) => Some($wrap($conv(a.value(row)))),
                None => None,
            }
        };
    }

    let value = match col.data_type() {
        D::Boolean => scalar!(BooleanArray, proto::sql_value::Value::Boolean, |v| v),

        D::Int8 => scalar!(Int8Array, proto::sql_value::Value::Int64, i64::from),
        D::Int16 => scalar!(Int16Array, proto::sql_value::Value::Int64, i64::from),
        D::Int32 => scalar!(Int32Array, proto::sql_value::Value::Int64, i64::from),
        D::Int64 => scalar!(Int64Array, proto::sql_value::Value::Int64, |v| v),

        D::UInt8 => scalar!(UInt8Array, proto::sql_value::Value::Uint64, u64::from),
        D::UInt16 => scalar!(UInt16Array, proto::sql_value::Value::Uint64, u64::from),
        D::UInt32 => scalar!(UInt32Array, proto::sql_value::Value::Uint64, u64::from),
        D::UInt64 => scalar!(UInt64Array, proto::sql_value::Value::Uint64, |v| v),

        D::Float16 => scalar!(Float16Array, proto::sql_value::Value::Float64, f64::from),
        D::Float32 => scalar!(Float32Array, proto::sql_value::Value::Float64, f64::from),
        D::Float64 => scalar!(Float64Array, proto::sql_value::Value::Float64, |v| v),

        D::Utf8 => scalar!(StringArray, proto::sql_value::Value::String, str::to_owned),
        D::LargeUtf8 => scalar!(
            LargeStringArray,
            proto::sql_value::Value::String,
            str::to_owned
        ),
        D::Utf8View => scalar!(
            StringViewArray,
            proto::sql_value::Value::String,
            str::to_owned
        ),

        // Temporal values travel as the integer in the unit `data_type`
        // names, exactly as they do over JSON.
        D::Timestamp(unit, _) => match unit {
            TimeUnit::Second => {
                scalar!(TimestampSecondArray, proto::sql_value::Value::Int64, |v| v)
            }
            TimeUnit::Millisecond => {
                scalar!(
                    TimestampMillisecondArray,
                    proto::sql_value::Value::Int64,
                    |v| v
                )
            }
            TimeUnit::Microsecond => {
                scalar!(
                    TimestampMicrosecondArray,
                    proto::sql_value::Value::Int64,
                    |v| v
                )
            }
            TimeUnit::Nanosecond => {
                scalar!(
                    TimestampNanosecondArray,
                    proto::sql_value::Value::Int64,
                    |v| v
                )
            }
        },
        D::Date32 => scalar!(Date32Array, proto::sql_value::Value::Int64, i64::from),
        D::Date64 => scalar!(Date64Array, proto::sql_value::Value::Int64, |v| v),

        // Digits, not a double — there is no 128-bit proto scalar to carry a
        // mantissa in, and `double` would lose the value outright.
        D::Decimal32(..) => decimal_digits::<arrow::datatypes::Decimal32Type>(col, row),
        D::Decimal64(..) => decimal_digits::<arrow::datatypes::Decimal64Type>(col, row),
        D::Decimal128(..) => decimal_digits::<arrow::datatypes::Decimal128Type>(col, row),
        D::Decimal256(..) => decimal_digits::<arrow::datatypes::Decimal256Type>(col, row),

        // No scalar home: a list, struct, map, union, interval, duration,
        // time-of-day, or binary cell. The shared encoder is total, so this
        // arm is a delegation rather than a decision to drop anything.
        _ => None,
    }
    .or_else(|| {
        let json = crate::wire::value::to_json(col.as_ref(), row);
        // The shared encoder answers `null` for a non-finite float, which
        // cannot reach here (floats are handled above), and for an Arrow
        // invariant violation, where `is_null: true` is the honest report.
        if json.is_null() {
            None
        } else {
            Some(proto::sql_value::Value::Json(json.to_string()))
        }
    });

    proto::SqlValue {
        is_null: value.is_none(),
        value,
    }
}

/// A decimal cell of any width, as exact digits.
fn decimal_digits<T>(col: &arrow::array::ArrayRef, row: usize) -> Option<proto::sql_value::Value>
where
    T: arrow::datatypes::DecimalType + arrow::datatypes::ArrowPrimitiveType,
{
    col.as_any()
        .downcast_ref::<arrow::array::PrimitiveArray<T>>()
        .map(|a| proto::sql_value::Value::Decimal(a.value_as_string(row)))
}

#[allow(clippy::result_large_err)] // tonic::Status is large by design
/// Flush buffered points to the database. Provides at-least-once delivery:
/// the caller receives the count only after `insert_batch` (including WAL write)
/// completes successfully.
async fn flush_point_buffer(
    db: &Arc<Chronix>,
    ingest: &crate::rate_limit::NamespaceIngestLimiter,
    namespace: Option<&str>,
    buffer: &mut Vec<Point>,
    write_timeout: Duration,
) -> Result<u64, Status> {
    let points = std::mem::take(buffer);
    let count = points.len() as u64;

    crate::util::insert_with_timeout(db, ingest, namespace, points, write_timeout)
        .await
        .map_err(|e| e.to_grpc_status())?;

    debug!(count, "flushed stream write buffer");
    Ok(count)
}

/// Convert a protobuf [`proto::Point`] to a Chronix [`Point`].
fn proto_point_to_point(p: proto::Point) -> Result<Point, ServerError> {
    let tags: BTreeMap<String, String> = p.tags.into_iter().map(|t| (t.key, t.value)).collect();

    let fields: BTreeMap<String, FieldValue> = p
        .fields
        .into_iter()
        .map(|f| {
            let value = f.value.ok_or_else(|| {
                ServerError::BadRequest(format!("field '{}' has no value", f.key))
            })?;
            let inner = value.value.ok_or_else(|| {
                ServerError::BadRequest(format!("field '{}' has no inner value", f.key))
            })?;
            let fv = proto_field_to_field_value(inner)?;
            Ok((f.key, fv))
        })
        .collect::<Result<_, ServerError>>()?;

    let now = crate::util::now_nanos()?;
    let timestamp = if p.timestamp == 0 { now } else { p.timestamp };

    let key =
        SeriesKey::new(&p.measurement, tags).map_err(|e| ServerError::BadRequest(e.to_string()))?;

    Point::new(key, fields, timestamp).map_err(|e| ServerError::BadRequest(e.to_string()))
}

/// Convert a protobuf field value to a Chronix [`FieldValue`].
fn proto_field_to_field_value(v: proto::field_value::Value) -> Result<FieldValue, ServerError> {
    match v {
        proto::field_value::Value::Float64(f) => Ok(FieldValue::F64(f)),
        proto::field_value::Value::Int64(i) => Ok(FieldValue::I64(i)),
        proto::field_value::Value::Uint64(u) => Ok(FieldValue::U64(u)),
        proto::field_value::Value::Boolean(b) => Ok(FieldValue::Bool(b)),
        proto::field_value::Value::String(s) => Ok(FieldValue::String(s)),
        proto::field_value::Value::Decimal(d) => d
            .parse::<chronix_core::Decimal>()
            .map(FieldValue::Decimal)
            .map_err(|e| ServerError::BadRequest(format!("invalid decimal \"{d}\": {e}"))),
        // Read-only: `json` carries a query result that has no storage type,
        // so it is not something a point can be written from.
        proto::field_value::Value::Json(j) => Err(ServerError::BadRequest(format!(
            "`json` is a query-result encoding and cannot be written as a field value: {j}"
        ))),
    }
}

/// Convert a [`MeasurementSchema`] to protobuf column definitions.
fn schema_to_proto_columns(schema: &MeasurementSchema) -> Vec<proto::ColumnSchema> {
    let mut columns = Vec::new();

    columns.push(proto::ColumnSchema {
        name: chronix_core::TIME_COLUMN.to_string(),
        role: "timestamp".to_string(),
        data_type: "int64".to_string(),
    });

    for tag in schema.tag_names() {
        columns.push(proto::ColumnSchema {
            name: tag.to_string(),
            role: "tag".to_string(),
            data_type: "string".to_string(),
        });
    }

    for col in schema.columns() {
        if col.role == ColumnRole::Field {
            columns.push(proto::ColumnSchema {
                name: col.name.clone(),
                role: "field".to_string(),
                data_type: crate::util::column_type_to_str(col.column_type),
            });
        }
    }

    columns
}

/// Convert an Arrow `RecordBatch` to protobuf query rows.
/// What one streamed message should hold at most. Clients refuse messages over
/// 4 MiB unless told otherwise, and rows are larger as protobuf than as Arrow.
const MESSAGE_BYTES: usize = 512 * 1024;

/// `batch` in slices of about [`MESSAGE_BYTES`].
fn message_sized(
    batch: &arrow::record_batch::RecordBatch,
) -> impl Iterator<Item = arrow::record_batch::RecordBatch> {
    let bytes: usize = batch
        .columns()
        .iter()
        .map(|column| column.to_data().get_slice_memory_size().unwrap_or(0))
        .sum();
    let messages = bytes.div_ceil(MESSAGE_BYTES).max(1);
    let rows = batch.num_rows().div_ceil(messages).max(1);
    (0..batch.num_rows())
        .step_by(rows)
        .map(move |start| batch.slice(start, rows.min(batch.num_rows() - start)))
}

fn record_batch_to_proto_rows(batch: &arrow::record_batch::RecordBatch) -> Vec<proto::QueryRow> {
    use arrow::array::*;
    use arrow::datatypes::DataType;

    let schema = batch.schema();
    let mut rows = Vec::with_capacity(batch.num_rows());

    for row_idx in 0..batch.num_rows() {
        let mut timestamp = 0i64;
        let mut tags = Vec::new();
        let mut fields = Vec::new();

        for (col_idx, field) in schema.fields().iter().enumerate() {
            let col = batch.column(col_idx);
            let name = field.name().clone();

            if name == chronix_core::TIME_COLUMN {
                if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                    timestamp = arr.value(row_idx);
                }
                continue;
            }

            match field.data_type() {
                DataType::Utf8 => {
                    if let Some(arr) = col.as_any().downcast_ref::<StringArray>()
                        && !arr.is_null(row_idx)
                    {
                        let val = arr.value(row_idx).to_string();
                        // The scan stamps the role: a tag and a string
                        // field are the same Arrow type, so without it
                        // every tag was reported as a field.
                        if field
                            .metadata()
                            .get(chronix::db::ROLE_KEY)
                            .map(std::string::String::as_str)
                            == Some("tag")
                        {
                            tags.push(proto::Tag {
                                key: name,
                                value: val,
                            });
                        } else {
                            fields.push(proto::Field {
                                key: name,
                                value: Some(proto::FieldValue {
                                    value: Some(proto::field_value::Value::String(val)),
                                }),
                            });
                        }
                    }
                }
                DataType::Float64 => {
                    if let Some(arr) = col.as_any().downcast_ref::<Float64Array>()
                        && !arr.is_null(row_idx)
                    {
                        fields.push(proto::Field {
                            key: name,
                            value: Some(proto::FieldValue {
                                value: Some(proto::field_value::Value::Float64(arr.value(row_idx))),
                            }),
                        });
                    }
                }
                DataType::Int64 => {
                    if let Some(arr) = col.as_any().downcast_ref::<Int64Array>()
                        && !arr.is_null(row_idx)
                    {
                        fields.push(proto::Field {
                            key: name,
                            value: Some(proto::FieldValue {
                                value: Some(proto::field_value::Value::Int64(arr.value(row_idx))),
                            }),
                        });
                    }
                }
                DataType::UInt64 => {
                    if let Some(arr) = col.as_any().downcast_ref::<UInt64Array>()
                        && !arr.is_null(row_idx)
                    {
                        fields.push(proto::Field {
                            key: name,
                            value: Some(proto::FieldValue {
                                value: Some(proto::field_value::Value::Uint64(arr.value(row_idx))),
                            }),
                        });
                    }
                }
                DataType::Boolean => {
                    if let Some(arr) = col.as_any().downcast_ref::<BooleanArray>()
                        && !arr.is_null(row_idx)
                    {
                        fields.push(proto::Field {
                            key: name,
                            value: Some(proto::FieldValue {
                                value: Some(proto::field_value::Value::Boolean(arr.value(row_idx))),
                            }),
                        });
                    }
                }
                DataType::Decimal128(_, _) => {
                    // Without this arm a decimal column fell through to the
                    // "unsupported" branch below and was dropped from the
                    // response entirely — a query that returned rows, with
                    // the one column the caller asked for missing.
                    if let Some(arr) = col.as_any().downcast_ref::<Decimal128Array>()
                        && let Some(digits) = crate::util::decimal_cell_to_string(arr, row_idx)
                    {
                        fields.push(proto::Field {
                            key: name,
                            value: Some(proto::FieldValue {
                                value: Some(proto::field_value::Value::Decimal(digits)),
                            }),
                        });
                    }
                }
                // Anything the storage layer does not produce today. It used
                // to be dropped from the row with only a debug line to say
                // so; the shared encoder is total, so it is reported instead.
                _ => {
                    let json = crate::wire::value::to_json(col.as_ref(), row_idx);
                    if !json.is_null() {
                        fields.push(proto::Field {
                            key: name,
                            value: Some(proto::FieldValue {
                                value: Some(proto::field_value::Value::Json(json.to_string())),
                            }),
                        });
                    }
                }
            }
        }

        rows.push(proto::QueryRow {
            timestamp,
            tags,
            fields,
        });
    }

    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::*;
    use arrow::datatypes::{DataType, Field, Schema};

    #[test]
    fn proto_field_to_field_value_all_types() {
        assert!(matches!(
            proto_field_to_field_value(proto::field_value::Value::Float64(1.5)),
            Ok(FieldValue::F64(f)) if (f - 1.5).abs() < f64::EPSILON
        ));
        assert!(matches!(
            proto_field_to_field_value(proto::field_value::Value::Int64(42)),
            Ok(FieldValue::I64(42))
        ));
        assert!(matches!(
            proto_field_to_field_value(proto::field_value::Value::Uint64(100)),
            Ok(FieldValue::U64(100))
        ));
        assert!(matches!(
            proto_field_to_field_value(proto::field_value::Value::Boolean(true)),
            Ok(FieldValue::Bool(true))
        ));
        assert!(matches!(
            proto_field_to_field_value(proto::field_value::Value::String("hello".into())),
            Ok(FieldValue::String(s)) if s == "hello"
        ));
    }

    #[test]
    fn proto_point_to_point_basic() {
        let p = proto::Point {
            measurement: "cpu".into(),
            tags: vec![proto::Tag {
                key: "host".into(),
                value: "srv1".into(),
            }],
            fields: vec![proto::Field {
                key: "usage".into(),
                value: Some(proto::FieldValue {
                    value: Some(proto::field_value::Value::Float64(72.5)),
                }),
            }],
            timestamp: 1000,
        };
        let point = proto_point_to_point(p).unwrap();
        assert_eq!(point.series_key().measurement(), "cpu");
        assert_eq!(point.timestamp(), 1000);
        assert_eq!(point.tag("host"), Some("srv1"));
    }

    #[test]
    fn proto_point_missing_field_value_error() {
        let p = proto::Point {
            measurement: "cpu".into(),
            tags: vec![],
            fields: vec![proto::Field {
                key: "usage".into(),
                value: None,
            }],
            timestamp: 1000,
        };
        let err = proto_point_to_point(p).unwrap_err();
        assert!(err.to_string().contains("usage"));
    }

    #[test]
    fn proto_point_auto_timestamp() {
        let p = proto::Point {
            measurement: "cpu".into(),
            tags: vec![],
            fields: vec![proto::Field {
                key: "v".into(),
                value: Some(proto::FieldValue {
                    value: Some(proto::field_value::Value::Float64(1.0)),
                }),
            }],
            timestamp: 0, // should auto-assign current time
        };
        let point = proto_point_to_point(p).unwrap();
        assert!(point.timestamp() > 0);
    }

    #[test]
    fn schema_to_proto_columns_complete() {
        let mut schema = MeasurementSchema::new("test");
        let _ = schema.add_tag("host");
        schema.add_field("usage", &FieldValue::F64(0.0)).unwrap();

        let cols = schema_to_proto_columns(&schema);
        assert_eq!(cols.len(), 3);
        assert_eq!(cols[0].name, chronix_core::TIME_COLUMN);
        assert_eq!(cols[0].role, "timestamp");
        assert_eq!(cols[1].name, "host");
        assert_eq!(cols[1].role, "tag");
        assert_eq!(cols[2].name, "usage");
        assert_eq!(cols[2].role, "field");
    }

    #[test]
    fn record_batch_to_proto_rows_basic() {
        let mut tag_metadata = std::collections::HashMap::new();
        tag_metadata.insert("role".to_string(), "tag".to_string());

        let schema = Arc::new(Schema::new(vec![
            Field::new(chronix_core::TIME_COLUMN, DataType::Int64, false),
            Field::new("host", DataType::Utf8, true).with_metadata(tag_metadata),
            Field::new("usage", DataType::Float64, true),
        ]));

        let ts = Int64Array::from(vec![1000]);
        let hosts = StringArray::from(vec!["srv1"]);
        let vals = Float64Array::from(vec![72.5]);

        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(ts), Arc::new(hosts), Arc::new(vals)])
                .unwrap();

        let rows = record_batch_to_proto_rows(&batch);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].timestamp, 1000);
        assert_eq!(rows[0].tags.len(), 1);
        assert_eq!(rows[0].tags[0].key, "host");
        assert_eq!(rows[0].tags[0].value, "srv1");
        assert_eq!(rows[0].fields.len(), 1);
        assert_eq!(rows[0].fields[0].key, "usage");
    }

    #[test]
    fn record_batch_to_proto_rows_all_types() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(chronix_core::TIME_COLUMN, DataType::Int64, false),
            Field::new("f", DataType::Float64, true),
            Field::new("i", DataType::Int64, true),
            Field::new("u", DataType::UInt64, true),
            Field::new("b", DataType::Boolean, true),
        ]));

        let ts = Int64Array::from(vec![1000]);
        let f = Float64Array::from(vec![1.5]);
        let i = Int64Array::from(vec![42]);
        let u = UInt64Array::from(vec![100u64]);
        let b = BooleanArray::from(vec![true]);

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(ts),
                Arc::new(f),
                Arc::new(i),
                Arc::new(u),
                Arc::new(b),
            ],
        )
        .unwrap();

        let rows = record_batch_to_proto_rows(&batch);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].fields.len(), 4);
    }
}
