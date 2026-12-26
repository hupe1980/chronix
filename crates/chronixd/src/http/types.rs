//! Shared types, constants, and utility functions for the HTTP module.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use chronix::Chronix;
use chronix::prelude::*;

/// Cached SQL logical plans keyed by `(namespace, query)`, each with an
/// insertion `Instant` (TTL) and last-access `Instant` (LRU).
pub type SqlPlanCache = std::collections::HashMap<
    (String, String),
    (
        Arc<datafusion::logical_expr::LogicalPlan>,
        std::time::Instant,
        std::time::Instant,
    ),
>;

use crate::connector::ConnectorManager;

// ── Write deduplication cache ──────────────────────────────────────────

/// The keys of writes that must not happen twice: `Idempotency-Key` over
/// HTTP, `dedup_key` over gRPC.
///
/// A key belongs to the namespace that sent it. Tenants choose their keys
/// independently, and `batch-1` from one says nothing about `batch-1` from
/// another. Cloning shares the keys.
#[derive(Debug, Clone)]
pub struct WriteDedupCache {
    inner: Arc<parking_lot::Mutex<DedupInner>>,
    /// How long a key is remembered.
    window: std::time::Duration,
    /// How many are; the oldest go first.
    max_entries: usize,
}

type DedupKey = (Option<String>, String);

#[derive(Debug, Default)]
struct DedupInner {
    keys: std::collections::HashMap<DedupKey, DedupEntry>,
    /// The claims by age. An entry whose instant is not its key's is stale.
    order: std::collections::VecDeque<(DedupKey, std::time::Instant)>,
}

#[derive(Debug)]
struct DedupEntry {
    since: std::time::Instant,
    written: bool,
}

/// What [`WriteDedupCache::claim`] found.
#[derive(Debug)]
pub enum Claim {
    /// The key is new, and this write's.
    New(WriteClaim),
    /// A write with this key is under way.
    InFlight,
    /// A write with this key has succeeded.
    Written,
}

/// A claimed key, released on drop unless committed, so that every early
/// return from a write path leaves the client free to retry.
#[derive(Debug)]
pub struct WriteClaim {
    cache: WriteDedupCache,
    key: DedupKey,
    since: std::time::Instant,
    committed: bool,
}

impl WriteClaim {
    /// The key as the client sent it.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key.1
    }

    /// The write succeeded: remember the key.
    pub fn commit(mut self) {
        self.committed = true;
        if let Some(entry) = self.cache.inner.lock().keys.get_mut(&self.key)
            && entry.since == self.since
        {
            entry.written = true;
        }
    }
}

impl Drop for WriteClaim {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let mut inner = self.cache.inner.lock();
        // Not if the claim expired and another write has taken the key.
        if inner
            .keys
            .get(&self.key)
            .is_some_and(|entry| entry.since == self.since)
        {
            inner.keys.remove(&self.key);
        }
    }
}

impl WriteDedupCache {
    /// Create a cache, or `None` when the window is zero.
    #[must_use]
    pub fn new(window_secs: u64, max_entries: usize) -> Option<Self> {
        (window_secs > 0).then(|| Self {
            inner: Arc::default(),
            window: std::time::Duration::from_secs(window_secs),
            max_entries: max_entries.max(1),
        })
    }

    /// Claim `key` for a write that has not happened yet. Of two concurrent
    /// claims on one key, one succeeds.
    #[must_use]
    pub fn claim(&self, namespace: Option<&str>, key: &str) -> Claim {
        let now = std::time::Instant::now();
        let key = (namespace.map(str::to_owned), key.to_owned());
        let mut inner = self.inner.lock();
        let DedupInner { keys, order } = &mut *inner;

        // Expired, stale, or one too many.
        while let Some((oldest, since)) = order.front() {
            let current = keys.get(oldest).is_some_and(|entry| entry.since == *since);
            let expired = now.duration_since(*since) >= self.window;
            if current && !expired && keys.len() < self.max_entries {
                break;
            }
            if current {
                keys.remove(oldest);
            }
            order.pop_front();
        }

        match keys.get(&key) {
            Some(entry) if entry.written => Claim::Written,
            Some(_) => Claim::InFlight,
            None => {
                keys.insert(
                    key.clone(),
                    DedupEntry {
                        since: now,
                        written: false,
                    },
                );
                order.push_back((key.clone(), now));
                Claim::New(WriteClaim {
                    cache: self.clone(),
                    key,
                    since: now,
                    committed: false,
                })
            }
        }
    }

    /// The claim a request's `Idempotency-Key` makes, if it sends one.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::Conflict`](crate::error::ServerError::Conflict)
    /// for a key already used.
    pub fn claim_header(
        this: Option<&Self>,
        namespace: Option<&str>,
        headers: &axum::http::HeaderMap,
    ) -> Result<Option<WriteClaim>, crate::error::ServerError> {
        use crate::error::ServerError;
        let (Some(cache), Some(key)) = (this, headers.get("idempotency-key")) else {
            return Ok(None);
        };
        let key = key
            .to_str()
            .map_err(|_| ServerError::BadRequest("Idempotency-Key is not valid UTF-8".into()))?;
        let refusal = match cache.claim(namespace, key) {
            Claim::New(claim) => return Ok(Some(claim)),
            Claim::Written => "duplicate write: a write with this Idempotency-Key succeeded",
            Claim::InFlight => "a write with this Idempotency-Key is still in progress",
        };
        metrics::counter!("chronix_write_dedup_rejected_total").increment(1);
        Err(ServerError::Conflict(refusal.into()))
    }
}

// ── Constants and helper functions ─────────────────────────────────────

/// The tag that carries a point's namespace.
///
/// One definition, in `chronix_core`, shared by the server, the query builder,
/// the SQL provider and the PromQL evaluator.
pub(super) use crate::namespace::NAMESPACE_TAG;

// ─── Safe numeric helpers ────────────────────────────────────────────

/// The wall clock in nanoseconds since the epoch, clamped.
#[inline]
pub(super) fn now_nanos_i64() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
    )
    .unwrap_or(i64::MAX)
}

// ── Shared state types ─────────────────────────────────────────────────

/// Application state shared across all HTTP handlers.
pub type AppState = Arc<SharedState>;

/// State shared across all HTTP handlers.
pub struct SharedState {
    /// The embedded Chronix database.
    pub db: Arc<Chronix>,
    /// Server configuration (for CORS, SQL limits, etc.).
    pub config: crate::config::ServerConfig,
    /// Server start time (for uptime calculation).
    pub start_time: std::time::Instant,
    /// Optional connector manager for `/api/v1/connectors`.
    pub connector_manager: Option<Arc<ConnectorManager>>,
    /// Per-namespace DataFusion session contexts for SQL queries.
    ///
    /// One shared context makes every SQL query read every tenant's rows: the
    /// namespace has to scope the *tables*, not merely the plan cache. Reach
    /// for one with [`SharedState::sql_ctx`].
    pub sql_contexts: crate::namespace::SqlContexts,
    /// Optional authentication state for key management.
    pub auth_state: Option<crate::auth::AuthState>,
    /// The namespace registry.
    ///
    /// **Not an `Option`.** It was one, and `run()` is the only thing that
    /// builds a production `SharedState` — it always set `Some`, because the
    /// registry is durable state beside the data and `default` always exists
    /// in it. So the `None` branch was unreachable in the product and taken
    /// by every test and bench: the data-plane gate read
    /// `match &state.namespace_registry { None => return next.run(req) }`,
    /// which meant the one branch under test was the one that skipped the
    /// gate. An `Option` that is never `None` where it matters is a second
    /// configuration nobody runs, and the fixtures were exercising it.
    pub namespace_registry: Arc<chronix_security::tenant::NamespaceRegistry>,
    /// SQL plan cache, keyed by (namespace, SQL) to
    /// prevent cross-tenant plan leakage.  Each entry carries an insertion
    /// `Instant` for TTL-based expiry and a last-access `Instant` for LRU
    /// eviction .
    pub sql_plan_cache: parking_lot::Mutex<SqlPlanCache>,
    /// Maximum duration for a single write batch (`0` = no deadline).
    /// Prevents stuck writes from exhausting the thread-pool.
    pub write_timeout: std::time::Duration,
    /// Optional Cedar authorization engine for policy enforcement.
    pub authz_engine: Option<Arc<chronix_security::authz::AuthzEngine>>,
    /// Optional audit logger for security and compliance auditing.
    pub audit_logger: Option<Arc<chronix_security::audit::AuditLogger>>,
    /// Per-namespace rate limiter for tenant-level request throttling.
    pub namespace_rate_limiter: crate::rate_limit::NamespaceRateLimiter,
    /// Per-namespace ingestion-rate limits (points per second), shared with
    /// the gRPC and Flight SQL services and the connectors.
    pub namespace_ingest_limiter: crate::rate_limit::NamespaceIngestLimiter,
    /// Optional write deduplication cache for idempotency keys.
    pub write_dedup_cache: Option<WriteDedupCache>,
    /// Signal-trigger pipeline, when `[triggers]` is configured.
    ///
    /// `None` means the trigger endpoints answer 404. Absent for the whole
    /// life of the subsystem before now: the trigger engine, the delivery
    /// router and the signal store all worked, and no protocol surface could
    /// reach any of them.
    pub pipeline: Option<Arc<chronix::Pipeline>>,
    /// Memoized OpenAPI JSON document.
    ///
    /// Per server rather than per process: the document embeds this server's
    /// configuration, so a process running two servers (or a test harness
    /// starting several) must not serve the first one's spec for all of them.
    pub openapi_json: std::sync::OnceLock<String>,
    /// Slots bounding concurrently executing queries —
    /// `server.max_concurrent_queries`.
    pub query_slots: crate::query_slots::QuerySlots,
}

impl SharedState {
    /// State for serving `db` without a listening server: no authentication,
    /// no connectors, no triggers, an in-memory namespace registry.
    ///
    /// For `chronixd mcp --data-dir`, which answers a local process over
    /// stdio through the same handlers the HTTP routes use.
    #[must_use]
    pub fn standalone(db: Arc<Chronix>, config: crate::config::ServerConfig) -> AppState {
        let query_slots = crate::query_slots::QuerySlots::for_server(
            config.server.max_concurrent_queries,
            db.config().parallelism.budget(),
        );
        Arc::new(Self {
            sql_contexts: crate::namespace::SqlContexts::new(db.clone()),
            db,
            start_time: std::time::Instant::now(),
            connector_manager: None,
            auth_state: None,
            namespace_registry: Arc::new(chronix_security::tenant::NamespaceRegistry::new()),
            sql_plan_cache: parking_lot::Mutex::new(std::collections::HashMap::new()),
            write_timeout: std::time::Duration::from_secs(config.server.write_timeout_secs),
            authz_engine: None,
            audit_logger: None,
            namespace_rate_limiter: crate::rate_limit::NamespaceRateLimiter::new(),
            namespace_ingest_limiter: crate::rate_limit::NamespaceIngestLimiter::new(),
            write_dedup_cache: WriteDedupCache::new(
                config.server.dedup_window_secs,
                config.server.max_dedup_entries,
            ),
            pipeline: None,
            openapi_json: std::sync::OnceLock::new(),
            query_slots,
            config,
        })
    }

    /// The gate every request passes.
    #[must_use]
    pub fn gate(&self) -> crate::namespace::Gate {
        crate::namespace::Gate {
            multi_tenancy: self.config.server.multi_tenancy,
            registry: Arc::clone(&self.namespace_registry),
            authz: self.authz_engine.clone(),
            audit: self.audit_logger.clone(),
            requests: self.namespace_rate_limiter.clone(),
        }
    }

    /// The bounds a SQL or scan query runs under.
    #[must_use]
    pub fn query_limits(&self) -> crate::query_slots::QueryLimits {
        crate::query_slots::QueryLimits {
            slots: self.query_slots.clone(),
            timeout: std::time::Duration::from_secs(self.config.server.sql_query_timeout_secs),
            max_rows: self.config.server.sql_max_rows,
        }
    }

    /// SQL session context scoped to `namespace`.
    ///
    /// Every table it exposes carries a mandatory namespace filter, so the
    /// isolation does not depend on the SQL text a client sends.
    #[must_use]
    pub fn sql_ctx(&self, namespace: Option<&str>) -> Arc<datafusion::prelude::SessionContext> {
        self.sql_contexts.get(namespace)
    }
}

// ── Request / response types shared across handlers ────────────────────

/// Time range in the query body.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeRangeRequest {
    /// Start timestamp (nanoseconds, inclusive).
    pub start: i64,
    /// End timestamp (nanoseconds, inclusive).
    pub end: i64,
}

// ── Pagination types ────────────────────────────────────────────

/// Default page size when `limit` is omitted from pagination query parameters.
pub const DEFAULT_LIST_LIMIT: usize = 100;

/// Pagination query parameters for list endpoints.
#[derive(Debug, Deserialize)]
pub struct PaginationParams {
    /// Number of items to skip (default: 0).
    pub offset: Option<usize>,
    /// Maximum number of items to return (default: [`DEFAULT_LIST_LIMIT`]).
    pub limit: Option<usize>,
}

/// Generic paginated response envelope.
#[derive(Debug, Serialize)]
pub struct PaginatedResponse<T: Serialize> {
    /// The page of items.
    pub items: Vec<T>,
    /// Total number of items available (before pagination).
    pub total: usize,
    /// The offset used for this page.
    pub offset: usize,
    /// The limit used for this page.
    pub limit: usize,
}

/// Info about a measurement for the list endpoint.
#[derive(Debug, Serialize)]
pub struct MeasurementInfo {
    /// Measurement name.
    pub name: String,
    /// Schema columns.
    pub columns: Vec<ColumnInfo>,
}

/// Request body for declaring a field column before it is written.
///
/// `POST /api/v1/measurements/{name}/schema/fields`.
///
/// The reason this endpoint exists is decimals: a decimal column's scale is
/// part of its type and is fixed by whatever creates the column, so letting
/// the first meter reading decide how many fractional digits a settlement
/// register keeps is a coin toss. Declaring it makes that a decision.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclareFieldRequest {
    /// Field (column) name.
    pub name: String,
    /// Column type, in the vocabulary the schema endpoint reports:
    /// `float64`, `int64`, `uint64`, `bool`, `string`, or
    /// `decimal(38, <scale>)`.
    #[serde(rename = "type")]
    pub column_type: String,
    /// Fractional digits for a decimal column — a shorthand for writing
    /// `decimal(38, 4)` in `type`. Ignored for every other type.
    #[serde(default)]
    pub scale: Option<u8>,
}

/// Column info in a measurement schema.
#[derive(Debug, Serialize)]
pub struct ColumnInfo {
    /// Column name.
    pub name: String,
    /// Column role ("timestamp", "tag", or "field").
    pub role: String,
    /// Arrow data type (for field columns).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_type: Option<String>,
}

// ── Helpers ────────────────────────────────────────────────────────────

/// Convert an Arrow array value at a given row to JSON.
///
/// Re-exported from [`crate::wire::value`], which is the single encoding
/// every response shares — see its module docs for the type table and for
/// why coverage is a compile error rather than a promise.
pub(super) use crate::wire::value::to_json as arrow_value_to_json;

/// Convert a [`MeasurementSchema`] to the REST API info struct.
pub(super) fn measurement_schema_to_info(
    name: &str,
    schema: &MeasurementSchema,
) -> MeasurementInfo {
    let mut columns = Vec::new();

    // The timestamp column, under the name a query can use.
    //
    // It was reported as `timestamp`, which is the *storage* column name and
    // the key each JSON row carries — but SQL knows it as `_time`, so a
    // reader who did what this endpoint invites (read the schema, then write
    // a query) got `No field named timestamp`. There is one name here, and it
    // is the one every query surface accepts.
    columns.push(ColumnInfo {
        name: chronix_core::TIME_COLUMN.to_string(),
        role: "timestamp".to_string(),
        data_type: Some("int64".to_string()),
    });

    // Tag columns. The namespace marker is internal and never reported.
    for tag in schema.tag_names() {
        if tag == NAMESPACE_TAG {
            continue;
        }
        columns.push(ColumnInfo {
            name: tag.to_string(),
            role: "tag".to_string(),
            data_type: Some("string".to_string()),
        });
    }

    // Field columns
    for col in schema.columns() {
        if col.role == ColumnRole::Field {
            columns.push(ColumnInfo {
                name: col.name.clone(),
                role: "field".to_string(),
                data_type: Some(crate::util::column_type_to_str(col.column_type)),
            });
        }
    }

    MeasurementInfo {
        name: name.to_string(),
        columns,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measurement_schema_to_info_complete() {
        let mut schema = MeasurementSchema::new("cpu");
        let _ = schema.add_tag("host");
        let _ = schema.add_tag("region");
        schema.add_field("usage", &FieldValue::F64(0.0)).unwrap();
        schema.add_field("count", &FieldValue::I64(0)).unwrap();

        let info = measurement_schema_to_info("cpu", &schema);
        assert_eq!(info.name, "cpu");
        // timestamp + 2 tags + 2 fields = 5
        assert_eq!(info.columns.len(), 5);
        // The name a query accepts, not the storage column name: the
        // endpoint exists to be read and then typed back in.
        assert_eq!(info.columns[0].name, chronix_core::TIME_COLUMN);
        assert_eq!(info.columns[0].role, "timestamp");
        assert_eq!(info.columns[1].name, "host");
        assert_eq!(info.columns[1].role, "tag");
        assert_eq!(info.columns[3].name, "usage");
        assert_eq!(info.columns[3].role, "field");
    }

    fn claim(cache: &WriteDedupCache, key: &str) -> WriteClaim {
        match cache.claim(None, key) {
            Claim::New(claim) => claim,
            other => panic!("{key}: {other:?}"),
        }
    }

    #[test]
    fn a_key_is_in_flight_and_then_written() {
        let cache = WriteDedupCache::new(60, 100).unwrap();
        let first = claim(&cache, "key-1");
        // A clone is the same cache: HTTP and gRPC hold one each.
        let other = cache.clone();
        assert!(matches!(other.claim(None, "key-1"), Claim::InFlight));
        first.commit();
        assert!(matches!(other.claim(None, "key-1"), Claim::Written));
        assert!(WriteDedupCache::new(0, 100).is_none(), "a zero window");
    }

    #[test]
    fn a_failed_write_releases_its_key() {
        let cache = WriteDedupCache::new(60, 100).unwrap();
        drop(claim(&cache, "key-1"));
        claim(&cache, "key-1").commit();
        assert!(matches!(cache.claim(None, "key-1"), Claim::Written));
    }

    /// Tenants choose keys independently: one tenant's `batch-1` says nothing
    /// about another's.
    #[test]
    fn a_key_belongs_to_its_namespace() {
        let cache = WriteDedupCache::new(60, 100).unwrap();
        let Claim::New(a) = cache.claim(Some("tenant-a"), "batch-1") else {
            panic!("tenant-a's first write");
        };
        a.commit();
        assert!(matches!(
            cache.claim(Some("tenant-b"), "batch-1"),
            Claim::New(_)
        ));
        assert!(matches!(
            cache.claim(Some("tenant-a"), "batch-1"),
            Claim::Written
        ));
    }

    #[test]
    fn the_oldest_key_goes_when_the_cache_is_full() {
        let cache = WriteDedupCache::new(3600, 4).unwrap();
        for i in 0..5 {
            claim(&cache, &format!("k{i}")).commit();
        }
        assert_eq!(cache.inner.lock().keys.len(), 4);
        assert!(matches!(cache.claim(None, "k4"), Claim::Written));
        assert!(matches!(cache.claim(None, "k0"), Claim::New(_)));
    }

    /// A claim that outlived the window must not release the key of the write
    /// that has taken it since.
    #[test]
    fn an_expired_claim_leaves_its_successor_alone() {
        let cache = WriteDedupCache::new(1, 100).unwrap();
        let stale = claim(&cache, "key-1");
        std::thread::sleep(std::time::Duration::from_millis(1100));
        let fresh = claim(&cache, "key-1");
        drop(stale);
        assert!(matches!(cache.claim(None, "key-1"), Claim::InFlight));
        fresh.commit();
        assert!(matches!(cache.claim(None, "key-1"), Claim::Written));
    }
}
