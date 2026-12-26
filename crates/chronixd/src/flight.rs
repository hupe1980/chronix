//! Arrow Flight SQL service implementation.
//!
//! Provides high-throughput columnar data transfer via the Arrow Flight SQL
//! protocol. Supports `DoGet` for query results and catalog browsing
//! (`GetTables`, `GetCatalogs`, `GetTableTypes`).

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::server::{FlightSqlService as FlightSqlTrait, PeekableFlightDataStream};
use arrow_flight::sql::{
    Any, CommandGetCatalogs, CommandGetTableTypes, CommandGetTables, CommandStatementQuery,
    CommandStatementUpdate, SqlInfo, TicketStatementQuery,
};
use arrow_flight::{FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, Ticket};
use prost::Message;
use tonic::{Request, Response, Status};
use tracing::debug;

use chronix::Chronix;
use chronix::prelude::*;

use crate::util::WriteMode;

/// The Chronix Flight SQL service.
pub struct ChronixFlightSqlService {
    db: Arc<Chronix>,
    sql_contexts: crate::namespace::SqlContexts,
    /// Maximum duration for a single write batch (`Duration::ZERO` = no deadline).
    /// Prevents stuck writes from exhausting the thread-pool.
    write_timeout: Duration,
    /// The checks every request passes.
    gate: crate::namespace::Gate,
    /// Per-namespace ingestion-rate limits, charged per point on every write.
    ingest: crate::rate_limit::NamespaceIngestLimiter,
    /// The bounds queries run under, on slots shared with the other protocols.
    limits: crate::query_slots::QueryLimits,
}

impl ChronixFlightSqlService {
    /// Create a new Flight SQL service backed by the given database.
    pub fn new(db: Arc<Chronix>) -> Self {
        let sql_contexts = crate::namespace::SqlContexts::new(db.clone());
        Self {
            db,
            sql_contexts,
            write_timeout: Duration::ZERO,
            gate: crate::namespace::Gate::open(),
            ingest: crate::rate_limit::NamespaceIngestLimiter::new(),
            limits: crate::query_slots::QueryLimits::default(),
        }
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

    /// Create a `FlightServiceServer` from this service.
    pub fn into_server(self) -> FlightServiceServer<Self> {
        FlightServiceServer::new(self)
    }
}

type DoGetStream =
    Pin<Box<dyn tokio_stream::Stream<Item = Result<FlightData, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl FlightSqlTrait for ChronixFlightSqlService {
    type FlightService = ChronixFlightSqlService;

    /// Register SQL info — required by the trait.
    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {
        // No-op: we don't maintain a SQL info registry.
    }

    /// Get flight info for a SQL query statement.
    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let sql = &query.query;
        debug!(%sql, "Flight SQL GetFlightInfo");

        // The namespace travels with the ticket: `DoGet` arrives as a separate
        // request, potentially on a different connection, so a scope resolved
        // only here would be lost before the query runs.
        let scope = self
            .gate
            .rpc(chronix_security::authz::ChronixAction::Read, &request)?;
        let sql_ctx = self.sql_contexts.get(scope.as_deref());

        // Plan through the **read-only** path, exactly as `DoGet` does.
        //
        // `SessionContext::sql` executes DDL, DML and `SET` eagerly rather
        // than only planning them, and every JDBC/ADBC client calls
        // `GetFlightInfo` before `DoGet` — so this was a complete bypass of
        // the read-only admission the rest of the server enforces. A
        // `CREATE EXTERNAL TABLE … LOCATION '/etc/passwd'` registered the
        // file here and a later `SELECT` read it through the checked path;
        // a `SET` mutated the shared session for every request after it.
        let df = chronix::sql::sql_read_only(&sql_ctx, sql)
            .await
            .map_err(|e| Status::invalid_argument(format!("SQL error: {e}")))?;
        let arrow_schema = df.schema().as_arrow().clone();

        let ticket_data = TicketStatementQuery {
            statement_handle: encode_handle(scope.as_deref(), sql).into_bytes().into(),
        };
        let mut buf = Vec::new();
        let any = Any::pack(&ticket_data)
            .map_err(|e| Status::internal(format!("failed to pack ticket: {e}")))?;
        any.encode(&mut buf)
            .map_err(|e| Status::internal(format!("failed to encode ticket: {e}")))?;

        let ticket = Ticket::new(buf);
        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let flight_info = FlightInfo::new()
            .try_with_schema(&arrow_schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_endpoint(endpoint)
            .with_descriptor(FlightDescriptor::new_cmd(Vec::new()));

        Ok(Response::new(flight_info))
    }

    /// Execute a SQL query and stream results.
    ///
    /// Uses `DataFrame::execute_stream()` for true streaming with row-
    /// limit enforcement and query timeout.  Unlike `collect()`, this
    /// does not materialise the entire result set in memory.
    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let handle = String::from_utf8(ticket.statement_handle.to_vec())
            .map_err(|_| Status::invalid_argument("invalid statement handle"))?;
        let (handle_scope, sql) = decode_handle(&handle)?;

        // The ticket is not authoritative for scope: it is bytes the client sends.
        // The scope comes from this request's metadata, as on every other surface,
        // and the ticket's copy only has to agree. Disagreement is refused, so a
        // ticket that outlived a namespace change gets an error, never another
        // tenant's rows.
        let scope = self
            .gate
            .rpc(chronix_security::authz::ChronixAction::Read, &_request)?;
        if self.gate.multi_tenancy && handle_scope.as_deref() != scope.as_deref() {
            return Err(Status::permission_denied(
                "the statement handle names a different namespace than this request",
            ));
        }

        debug!(%sql, ?scope, "Flight SQL DoGet");

        let sql_ctx = self.sql_contexts.get(scope.as_deref());
        // Plan and verify *before* executing — see
        // `chronix::sql::readonly`.
        let df = chronix::sql::sql_read_only(&sql_ctx, sql)
            .await
            .map_err(|e| Status::invalid_argument(format!("SQL error: {e}")))?;

        let result = self.limits.sql(df).await.map_err(|e| e.to_grpc_status())?;
        // Refused rather than truncated: an Arrow stream has no field that
        // could say so, and the client is a BI tool or a DataFrame library
        // that computes over whatever it is handed.
        if result.truncated {
            return Err(Status::resource_exhausted(format!(
                "result exceeds the server's sql_max_rows limit of {}; \
                 add a LIMIT clause or narrow the time range",
                self.limits.max_rows
            )));
        }
        stream_batches(&result.schema, &result.batches)
    }

    /// Bulk write: `CommandStatementUpdate.query` names the measurement, and
    /// the stream carries its rows.
    ///
    /// A `timestamp` column (Int64 nanoseconds, or any Arrow timestamp) is
    /// required. A column the measurement has keeps its role; a new one is a
    /// tag when it holds strings, unless its metadata says `role = "field"`.
    /// Each batch is written as it arrives.
    async fn do_put_statement_update(
        &self,
        ticket: CommandStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        use futures::{StreamExt, TryStreamExt};

        let measurement = ticket.query.trim().to_string();
        if measurement.is_empty() {
            return Err(Status::invalid_argument(
                "CommandStatementUpdate.query must contain the measurement name",
            ));
        }

        let scope = self
            .gate
            .rpc(chronix_security::authz::ChronixAction::Write, &request)?;

        let stream = request.into_inner().map_err(FlightError::from);
        let mut messages = FlightDataDecoder::new(stream);
        let mut mode = None;
        let mut writing = false;
        let mut total_rows: i64 = 0;
        while let Some(message) = messages.next().await {
            let message = message.map_err(|e| match e {
                FlightError::Tonic(status) => *status,
                other => Status::invalid_argument(format!("cannot read the Arrow stream: {other}")),
            })?;
            if !message.app_metadata().is_empty() && mode.is_none() {
                if writing {
                    return Err(Status::invalid_argument(
                        "app_metadata must come with the schema or the first batch: rows have \
                         already been written",
                    ));
                }
                mode = Some(write_mode_from_app_metadata(&message.app_metadata())?);
            }
            let DecodedPayload::RecordBatch(batch) = message.payload else {
                continue;
            };
            writing = true;
            let existing = self.db.schema_registry().lookup(&measurement);
            let points = arrow_batch_to_points(&measurement, &batch, existing.as_deref())?;
            if points.is_empty() {
                continue;
            }
            let rows = points.len() as i64;
            crate::util::insert_batch_with_mode(
                &self.db,
                &self.ingest,
                scope.as_deref(),
                points,
                self.write_timeout,
                mode.unwrap_or(WriteMode::Live),
            )
            .await
            .map_err(|e| e.to_grpc_status())?;
            total_rows += rows;
        }

        debug!(measurement = %measurement, rows = total_rows, "DoPut write complete");
        Ok(total_rows)
    }

    /// Get catalogs — returns a single "chronix" catalog.
    async fn get_flight_info_catalogs(
        &self,
        _query: CommandGetCatalogs,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "catalog_name",
            DataType::Utf8,
            false,
        )]));

        let info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_descriptor(FlightDescriptor::new_cmd(Vec::new()));

        Ok(Response::new(info))
    }

    async fn do_get_catalogs(
        &self,
        _query: CommandGetCatalogs,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "catalog_name",
            DataType::Utf8,
            false,
        )]));

        let catalogs: ArrayRef = Arc::new(StringArray::from(vec!["chronix"]));
        let batch = RecordBatch::try_new(schema.clone(), vec![catalogs])
            .map_err(|e| Status::internal(e.to_string()))?;

        stream_batches(&schema, &[batch])
    }

    /// Get table types — returns ["TABLE"].
    async fn get_flight_info_table_types(
        &self,
        _query: CommandGetTableTypes,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "table_type",
            DataType::Utf8,
            false,
        )]));

        let cmd = CommandGetTableTypes {};
        let ticket_data =
            Any::pack(&cmd).map_err(|e| Status::internal(format!("failed to pack ticket: {e}")))?;
        let mut buf = Vec::new();
        ticket_data
            .encode(&mut buf)
            .map_err(|e| Status::internal(format!("failed to encode ticket: {e}")))?;

        let ticket = Ticket::new(buf);
        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_endpoint(endpoint)
            .with_descriptor(FlightDescriptor::new_cmd(Vec::new()));

        Ok(Response::new(info))
    }

    /// Get table types — returns ["TABLE"].
    async fn do_get_table_types(
        &self,
        _query: CommandGetTableTypes,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "table_type",
            DataType::Utf8,
            false,
        )]));

        let types: ArrayRef = Arc::new(StringArray::from(vec!["TABLE"]));
        let batch = RecordBatch::try_new(schema.clone(), vec![types])
            .map_err(|e| Status::internal(e.to_string()))?;

        stream_batches(&schema, &[batch])
    }

    /// Get tables — returns FlightInfo for measurements as tables.
    async fn get_flight_info_tables(
        &self,
        _query: CommandGetTables,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, true),
            Field::new("db_schema_name", DataType::Utf8, true),
            Field::new("table_name", DataType::Utf8, false),
            Field::new("table_type", DataType::Utf8, false),
        ]));

        let cmd = CommandGetTables {
            catalog: None,
            db_schema_filter_pattern: None,
            table_name_filter_pattern: None,
            table_types: vec![],
            include_schema: false,
        };
        let ticket_data =
            Any::pack(&cmd).map_err(|e| Status::internal(format!("failed to pack ticket: {e}")))?;
        let mut buf = Vec::new();
        ticket_data
            .encode(&mut buf)
            .map_err(|e| Status::internal(format!("failed to encode ticket: {e}")))?;

        let ticket = Ticket::new(buf);
        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_endpoint(endpoint)
            .with_descriptor(FlightDescriptor::new_cmd(Vec::new()));

        Ok(Response::new(info))
    }

    /// Get tables — returns measurements as tables.
    async fn do_get_tables(
        &self,
        _query: CommandGetTables,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let db = self.db.clone();
        // The schema registry is process-wide, so a table listing told every
        // tenant what the others were writing — which for a JDBC client is
        // the first thing it fetches to populate its schema browser. A
        // namespace sees the measurements it holds data for.
        let scope = self
            .gate
            .rpc(chronix_security::authz::ChronixAction::Read, &_request)?;

        let names = db.measurement_names_in(scope.as_deref());

        let schema = Arc::new(Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, true),
            Field::new("db_schema_name", DataType::Utf8, true),
            Field::new("table_name", DataType::Utf8, false),
            Field::new("table_type", DataType::Utf8, false),
        ]));

        let n = names.len();
        let catalogs: ArrayRef = Arc::new(StringArray::from(vec!["chronix"; n]));
        let schemas: ArrayRef = Arc::new(StringArray::from(vec!["public"; n]));
        let table_names: ArrayRef = Arc::new(StringArray::from(names));
        let table_types: ArrayRef = Arc::new(StringArray::from(vec!["TABLE"; n]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![catalogs, schemas, table_names, table_types],
        )
        .map_err(|e| Status::internal(e.to_string()))?;

        stream_batches(&schema, &[batch])
    }
}

/// Stream record batches as Flight data: the schema first, also when there
/// are no rows, then each batch.
#[allow(clippy::result_large_err)] // tonic::Status is large by design
fn stream_batches(
    schema: &Schema,
    batches: &[RecordBatch],
) -> Result<Response<DoGetStream>, Status> {
    use arrow::ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions};

    let options = IpcWriteOptions::default();

    // Schema header is always first.
    let schema_flight_data: FlightData = arrow_flight::SchemaAsIpc::new(schema, &options).into();

    let data_gen = IpcDataGenerator::default();
    let mut dictionary_tracker = DictionaryTracker::new(false);
    let mut ipc_write_context = arrow::ipc::writer::IpcWriteContext::default();

    // Build an iterator that yields schema, then each batch's encoded data.
    let mut items: Vec<Result<FlightData, Status>> = Vec::with_capacity(1 + batches.len());
    items.push(Ok(schema_flight_data));

    for batch in batches {
        let (encoded_dicts, encoded_batch) = data_gen
            .encode(
                batch,
                &mut dictionary_tracker,
                &options,
                &mut ipc_write_context,
            )
            .map_err(|e| Status::internal(e.to_string()))?;

        for dict in encoded_dicts {
            let flight_data: FlightData = dict.into();
            items.push(Ok(flight_data));
        }
        let flight_data: FlightData = encoded_batch.into();
        items.push(Ok(flight_data));
    }

    let stream: DoGetStream = Box::pin(tokio_stream::iter(items));
    Ok(Response::new(stream))
}

/// What a `DoPut` stream's `app_metadata` asks for: `{"backfill": true}`
/// writes outside the out-of-order window, as `?backfill=true` does over HTTP.
/// The Flight protocol has no field for it.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DoPutOptions {
    #[serde(default)]
    backfill: bool,
}

#[allow(clippy::result_large_err)] // tonic::Status is large by design
fn write_mode_from_app_metadata(raw: &[u8]) -> Result<WriteMode, Status> {
    let opts: DoPutOptions = serde_json::from_slice(raw).map_err(|e| {
        Status::invalid_argument(format!(
            "FlightData.app_metadata must be JSON like {{\"backfill\": true}}: {e}"
        ))
    })?;
    Ok(WriteMode::from_flag(opts.backfill))
}

/// The type Chronix stores a column's values as, or `None` for a type it has
/// no exact equivalent of. pandas and Polars write strings and small integers
/// in types of their own.
fn stored_type(arrow: &DataType) -> Option<DataType> {
    match arrow {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Some(DataType::Utf8),
        DataType::Dictionary(_, value) => stored_type(value),
        DataType::Float16 | DataType::Float32 | DataType::Float64 => Some(DataType::Float64),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            Some(DataType::Int64)
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            Some(DataType::UInt64)
        }
        DataType::Boolean => Some(DataType::Boolean),
        // Chronix has no negative scale: 12 at scale -2 is 1200 at scale 0.
        DataType::Decimal128(_, scale) if *scale >= 0 => Some(arrow.clone()),
        _ => None,
    }
}

/// The time column as nanoseconds, refusing a row without a time.
#[allow(clippy::result_large_err)] // tonic::Status is large by design
fn time_column(batch: &RecordBatch) -> Result<arrow::array::Int64Array, Status> {
    use arrow::compute::{CastOptions, cast_with_options};
    use arrow::datatypes::{Int64Type, TimeUnit};

    let column = batch
        .column_by_name(chronix_core::TIME_COLUMN)
        .ok_or_else(|| Status::invalid_argument("the batch has no 'timestamp' column"))?;
    let exact = CastOptions {
        safe: false,
        ..Default::default()
    };
    let nanoseconds = match column.data_type() {
        DataType::Int64 => column.clone(),
        DataType::Timestamp(_, zone) => {
            let ns = DataType::Timestamp(TimeUnit::Nanosecond, zone.clone());
            cast_with_options(column, &ns, &exact)
                .and_then(|ns| cast_with_options(&ns, &DataType::Int64, &exact))
                .map_err(|e| Status::invalid_argument(format!("'timestamp' column: {e}")))?
        }
        other => {
            return Err(Status::invalid_argument(format!(
                "'timestamp' is Int64 nanoseconds or an Arrow timestamp, not {other}"
            )));
        }
    };
    if nanoseconds.null_count() > 0 {
        return Err(Status::invalid_argument(
            "'timestamp' has a null: every row needs a time",
        ));
    }
    Ok(nanoseconds.as_primitive::<Int64Type>().clone())
}

/// Read a batch's rows as points, in the roles `schema` already gives its
/// columns. A row whose fields are all null is no point.
#[allow(clippy::result_large_err)] // tonic::Status is large by design
fn arrow_batch_to_points(
    measurement: &str,
    batch: &RecordBatch,
    schema: Option<&MeasurementSchema>,
) -> Result<Vec<Point>, Status> {
    use arrow::datatypes::{Decimal128Type, Float64Type, Int64Type, UInt64Type};

    let invalid = |name: &str, e: &dyn std::fmt::Display| {
        Status::invalid_argument(format!("column '{name}': {e}"))
    };
    let times = time_column(batch)?;
    let mut tags = Vec::new();
    let mut fields = Vec::new();
    for (column, field) in batch.columns().iter().zip(batch.schema_ref().fields()) {
        let name = field.name().as_str();
        // An all-null column of no type holds nothing.
        if name == chronix_core::TIME_COLUMN || *field.data_type() == DataType::Null {
            continue;
        }
        let stored = stored_type(field.data_type()).ok_or_else(|| {
            invalid(
                name,
                &format!("{} is not a type Chronix stores", field.data_type()),
            )
        })?;
        let known = schema
            .and_then(|schema| schema.column(name))
            .map(|c| c.role);
        let is_tag = match known {
            Some(role) => role == ColumnRole::Tag,
            None => {
                stored == DataType::Utf8
                    && field
                        .metadata()
                        .get(chronix::db::ROLE_KEY)
                        .map(String::as_str)
                        != Some("field")
            }
        };
        if is_tag && stored != DataType::Utf8 {
            return Err(invalid(name, &"it is a tag, so its values must be strings"));
        }
        let column = arrow::compute::cast(column, &stored).map_err(|e| invalid(name, &e))?;
        if is_tag { &mut tags } else { &mut fields }.push((name, column));
    }
    if fields.is_empty() {
        return Err(Status::invalid_argument(
            "the batch needs at least one field column",
        ));
    }

    let value = |name: &str, column: &ArrayRef, row: usize| -> Result<FieldValue, Status> {
        Ok(match column.data_type() {
            DataType::Float64 => FieldValue::F64(column.as_primitive::<Float64Type>().value(row)),
            DataType::Int64 => FieldValue::I64(column.as_primitive::<Int64Type>().value(row)),
            DataType::UInt64 => FieldValue::U64(column.as_primitive::<UInt64Type>().value(row)),
            DataType::Boolean => FieldValue::Bool(column.as_boolean().value(row)),
            DataType::Decimal128(_, scale) => FieldValue::Decimal(
                chronix_core::Decimal::new(
                    column.as_primitive::<Decimal128Type>().value(row),
                    scale.unsigned_abs(),
                )
                .map_err(|e| invalid(name, &format!("row {row}: {e}")))?,
            ),
            _ => FieldValue::String(column.as_string::<i32>().value(row).to_owned()),
        })
    };

    let mut points = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let present = fields.iter().filter(|(_, column)| column.is_valid(row));
        let values = present
            .map(|(name, column)| Ok(((*name).to_owned(), value(name, column, row)?)))
            .collect::<Result<std::collections::BTreeMap<_, _>, Status>>()?;
        if values.is_empty() {
            continue;
        }
        let present = tags.iter().filter(|(_, column)| column.is_valid(row));
        let tags = present
            .map(|(name, column)| {
                let text = column.as_string::<i32>().value(row);
                ((*name).to_owned(), text.to_owned())
            })
            .collect();
        let point = SeriesKey::new(measurement, tags)
            .and_then(|key| Point::new(key, values, times.value(row)))
            .map_err(|e| Status::invalid_argument(format!("row {row}: {e}")))?;
        points.push(point);
    }
    Ok(points)
}

// ── Flight ticket handles ──────────────────────────────────────────────

/// Encode the namespace alongside the SQL text in a statement handle.
///
/// Flight SQL splits a query across two requests: `GetFlightInfo` plans it and
/// hands back a ticket, and `DoGet` executes that ticket — possibly on another
/// connection, whose metadata the client is under no obligation to repeat. A
/// namespace resolved only at `GetFlightInfo` would therefore be gone by the
/// time the query ran, so it travels inside the handle.
///
/// The namespace it carries is a **hint that must agree** with the scope the
/// `DoGet` request resolves for itself, never the scope itself: a ticket is
/// bytes the client sends. See `do_get_statement`.
fn encode_handle(namespace: Option<&str>, sql: &str) -> String {
    format!("{}\n{sql}", namespace.unwrap_or_default())
}

/// Split a statement handle back into `(namespace, sql)`.
fn decode_handle(handle: &str) -> Result<(Option<String>, &str), Status> {
    handle.split_once('\n').map_or_else(
        || Err(Status::invalid_argument("malformed statement handle")),
        |(ns, sql)| {
            let scope = (!ns.is_empty()).then(|| ns.to_string());
            Ok((scope, sql))
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::*;

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(
            columns
                .into_iter()
                .map(|(name, column)| (name, column, true)),
        )
        .unwrap()
    }

    fn times(ns: Vec<i64>) -> (&'static str, ArrayRef) {
        (chronix_core::TIME_COLUMN, Arc::new(Int64Array::from(ns)))
    }

    #[test]
    fn a_row_becomes_a_point_and_a_row_without_fields_none() {
        let batch = batch(vec![
            times(vec![1000, 2000]),
            ("host", Arc::new(StringArray::from(vec!["srv1", "srv2"]))),
            ("f", Arc::new(Float64Array::from(vec![Some(72.5), None]))),
            ("i", Arc::new(Int64Array::from(vec![Some(42), None]))),
            ("u", Arc::new(UInt64Array::from(vec![Some(100), None]))),
            ("b", Arc::new(BooleanArray::from(vec![Some(true), None]))),
            ("empty", Arc::new(NullArray::new(2))),
        ]);
        let points = arrow_batch_to_points("cpu", &batch, None).unwrap();
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].series_key().measurement(), "cpu");
        assert_eq!(points[0].timestamp(), 1000);
        assert_eq!(points[0].tag("host"), Some("srv1"));
        assert_eq!(points[0].field("f"), Some(&FieldValue::F64(72.5)));
        assert_eq!(points[0].field("i"), Some(&FieldValue::I64(42)));
        assert_eq!(points[0].field("u"), Some(&FieldValue::U64(100)));
        assert_eq!(points[0].field("b"), Some(&FieldValue::Bool(true)));
        assert_eq!(points[0].field("empty"), None);
    }

    /// A `LargeUtf8` tag, which is what pandas and Polars send, was dropped,
    /// and every host's rows became one series.
    #[test]
    fn every_arrow_spelling_of_a_type_is_read() {
        use arrow::datatypes::Int32Type;
        let hosts = ["srv1", "srv2"];
        let spellings: [ArrayRef; 4] = [
            Arc::new(StringArray::from(hosts.to_vec())),
            Arc::new(LargeStringArray::from(hosts.to_vec())),
            Arc::new(StringViewArray::from(hosts.to_vec())),
            Arc::new(hosts.into_iter().collect::<DictionaryArray<Int32Type>>()),
        ];
        for column in spellings {
            let kind = column.data_type().clone();
            let batch = batch(vec![
                times(vec![1000, 2000]),
                ("host", column),
                ("f", Arc::new(Float32Array::from(vec![0.5, 1.5]))),
                ("i", Arc::new(Int32Array::from(vec![-1, 1]))),
            ]);
            let points = arrow_batch_to_points("cpu", &batch, None).unwrap();
            assert_eq!(points[1].tag("host"), Some("srv2"), "{kind}");
            assert_eq!(points[0].field("f"), Some(&FieldValue::F64(0.5)));
            assert_eq!(points[0].field("i"), Some(&FieldValue::I64(-1)));
        }
    }

    #[test]
    fn a_column_keeps_the_role_its_measurement_gives_it() {
        let mut schema = MeasurementSchema::new("m");
        schema
            .add_field("note", &FieldValue::String(String::new()))
            .unwrap();
        let _ = schema.add_tag("site");
        let batch = batch(vec![
            times(vec![1]),
            ("note", Arc::new(StringArray::from(vec!["hello"]))),
            ("site", Arc::new(StringArray::from(vec!["a"]))),
        ]);
        let points = arrow_batch_to_points("m", &batch, Some(&schema)).unwrap();
        assert_eq!(points[0].tag("note"), None);
        assert_eq!(points[0].tag("site"), Some("a"));
    }

    #[test]
    fn a_time_column_is_nanoseconds_in_any_unit_and_never_null() {
        let value: ArrayRef = Arc::new(Float64Array::from(vec![1.0]));
        let ms: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![7]));
        let at = |column: ArrayRef| {
            let batch = batch(vec![
                (chronix_core::TIME_COLUMN, column),
                ("v", value.clone()),
            ]);
            arrow_batch_to_points("m", &batch, None)
        };
        assert_eq!(at(ms).unwrap()[0].timestamp(), 7_000_000);
        for refused in [
            Arc::new(Int64Array::from(vec![None::<i64>])) as ArrayRef,
            Arc::new(TimestampSecondArray::from(vec![i64::MAX])),
            Arc::new(Float64Array::from(vec![1.0])),
        ] {
            let kind = refused.data_type().clone();
            let status = at(refused).unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{kind}");
        }
    }

    #[test]
    fn a_type_that_cannot_be_stored_is_refused_by_name() {
        let batch = batch(vec![
            times(vec![1]),
            ("day", Arc::new(Date32Array::from(vec![1]))),
        ]);
        let status = arrow_batch_to_points("m", &batch, None).unwrap_err();
        assert!(status.message().contains("day"), "{}", status.message());
    }
}
