//! Namespace-aware request routing middleware.
//!
//! Extracts the `X-Namespace` header (or defaults to `"default"`),
//! validates the namespace exists in the [`NamespaceRegistry`], and
//! injects a [`NamespaceContext`] extension into the request for
//! downstream handlers.
//!
//! Additionally provides admin endpoints for namespace management.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Json, Path, State};
use axum::http::{Request, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use tracing::debug;

use chronix_core::NamespaceQuota;
use chronix_security::auth::AuthContext;
use chronix_security::authz::ChronixAction;
use chronix_security::tenant::NamespaceRegistry;

use crate::error::ServerError;
use crate::http::AppState;

/// Build a delete request confined to `scope`.
///
/// **Every delete surface calls this**, for the same reason every ingestion
/// surface calls one write function: a scope each handler has to remember
/// is a scope most of them forget. Three of the four delete surfaces did —
/// HTTP delete, HTTP batch delete and HTTP drop-measurement all deleted
/// across every tenant.
///
/// Under multi-tenancy a "drop measurement" is therefore *not* a
/// measurement drop: it is a delete of every series of that measurement
/// **in this namespace**, because the measurement itself is shared.
///
/// # Errors
///
/// Returns the builder's error when the request is not well formed.
pub fn scoped_delete_request(
    db: &chronix::Chronix,
    scope: Option<&str>,
    measurement: &str,
    tags: impl IntoIterator<Item = (String, String)>,
    range: Option<(i64, i64)>,
) -> Result<chronix::DeleteRequest, ServerError> {
    let mut builder = db.delete_builder().measurement(measurement);
    if let Some(ns) = scope {
        builder = builder.tag(NAMESPACE_TAG, ns);
    }
    for (k, v) in tags {
        builder = builder.tag(&k, &v);
    }
    if let Some((start, end)) = range {
        builder = builder.range(start, end);
    }
    builder
        .build()
        .map_err(|e| ServerError::BadRequest(format!("delete build error: {e}")))
}

/// Whether `path` is a control-plane route rather than a data one.
///
/// The two are authorized differently — a capability on
/// `Chronix::System` versus an action on a `Chronix::Namespace` — and this
/// is the only place the split is expressed. `every_route_is_gated` walks
/// the router and checks that each path this returns `true` for is in fact
/// behind a capability layer, so the two cannot drift.
///
/// Health, readiness, metrics, the OpenAPI document and the console's static
/// shell are neither: they carry no tenant data, and a liveness probe that fails because a policy
/// file changed is an outage a policy file should not be able to cause.
#[must_use]
pub fn is_control_plane(path: &str) -> bool {
    matches!(
        path,
        "/health" | "/healthz" | "/ready" | "/readyz" | "/metrics"
    ) || path == "/api/v1/openapi.json"
        // The console's static shell: identical for every caller, no data.
        || path == "/console"
        || path.starts_with("/console/")
        || path.starts_with("/api/v1/admin")
        || path.starts_with("/api/v1/namespaces")
}

/// The action a data request asks for, from the **route** rather than the
/// method.
///
/// The method is a convention this server breaks in both directions:
/// `POST /api/v1/chronix/sql`, `POST /api/v1/chronix/query` and
/// `POST /api/v1/query` are reads (Grafana POSTs PromQL by default), and the
/// bulk delete routes are `POST` but are deletes. Classifying by method would
/// force a read-only data source to hold `Write` and let any writer delete.
///
/// Every data route is classified here explicitly, and `_ => None` is
/// deliberate: `every_data_route_is_classified` walks the router and fails on
/// a route this does not name. The path is the matched route pattern
/// (`/api/v1/measurements/{name}`), not the request path, so a measurement
/// name cannot reach a different arm.
#[must_use]
pub fn action_for_route(
    path: &str,
    method: &axum::http::Method,
) -> Option<chronix_security::authz::ChronixAction> {
    use axum::http::Method;
    use chronix_security::authz::ChronixAction::{Delete, Read, Write};

    // A safe reading of the method, for routes whose effect follows it.
    let by_method = || match *method {
        Method::GET | Method::HEAD | Method::OPTIONS => Read,
        Method::DELETE => Delete,
        _ => Write,
    };

    Some(match path {
        // ── Reads that are POSTs ────────────────────────────────────
        // Chronix's own query API takes a JSON body, and the Prometheus API
        // accepts both methods because Grafana sends a form body by default.
        "/api/v1/chronix/query"
        | "/api/v1/chronix/query/explain"
        | "/api/v1/chronix/sql"
        | "/api/v1/chronix/promql/explain"
        // MCP: every tool reads, whatever the method carries the message.
        | "/mcp"
        | "/api/v1/query"
        | "/api/v1/query_range"
        | "/api/v1/labels"
        | "/api/v1/label/{name}/values"
        | "/api/v1/series"
        | "/api/v1/prom/query"
        | "/api/v1/prom/query_range"
        | "/api/v1/prom/labels"
        | "/api/v1/prom/label/{name}/values"
        | "/api/v1/prom/series"
        | "/api/v1/prom/read" => Read,

        // Reading rows out to a file is still reading them; the *egress* is
        // what the `data_export` audit record is for.
        "/api/v1/export/parquet" => Read,

        // ── Deletes that are POSTs ──────────────────────────────────
        "/api/v1/delete" | "/api/v1/delete_batch" => Delete,

        // ── Reads, by method ────────────────────────────────────────
        "/api/v1/metadata"
        | "/api/v1/prom/metadata"
        | "/api/v1/status/buildinfo"
        | "/api/v1/status/tsdb"
        | "/api/v1/rules"
        | "/api/v1/alerts"
        | "/api/v1/query_exemplars"
        | "/api/v1/measurements"
        | "/api/v1/measurements/{name}/schema"
        | "/api/v1/signals"
        | "/api/v1/cdc/stream"
        | "/api/v1/dashboards/export"
        | "/api/v1/connectors" => Read,

        // ── Writes ──────────────────────────────────────────────────
        "/api/v1/write"
        | "/write"
        | "/api/v2/write"
        | "/api/v1/write/influx"
        | "/api/v1/prom/write"
        | "/v1/metrics"
        | "/api/v1/otlp/metrics"
        | "/api/v1/measurements/{name}/schema/fields"
        | "/api/v1/measurements/{name}/restore"
        | "/api/v1/rollups/{name}/refresh" => Write,

        // ── Both, by method ─────────────────────────────────────────
        // `GET` lists, `POST` creates, `DELETE` removes — the method is the
        // effect here, so reading it is right rather than convenient.
        "/api/v1/measurements/{name}"
        | "/api/v1/rollups"
        | "/api/v1/rollups/{name}"
        | "/api/v1/detectors"
        | "/api/v1/detectors/{name}"
        | "/api/v1/triggers"
        | "/api/v1/triggers/{name}" => by_method(),

        _ => return None,
    })
}

/// The audit category a refused data action is recorded under.
///
/// The two enums are separate on purpose — one is what a policy decides
/// about, the other is what a trail is searched by — so the mapping is
/// written down once, here, exhaustively.
#[must_use]
pub fn audit_action_for(
    action: chronix_security::authz::ChronixAction,
) -> chronix_security::audit::AuditAction {
    use chronix_security::authz::ChronixAction;
    match action {
        ChronixAction::Read => chronix_security::audit::AuditAction::Read,
        ChronixAction::Write => chronix_security::audit::AuditAction::Write,
        ChronixAction::Delete => chronix_security::audit::AuditAction::Delete,
        // The administrative gate records its own refusals; a data action is
        // all that reaches here, and `is_administrative` is checked above it.
        _ => chronix_security::audit::AuditAction::Admin,
    }
}

/// The `X-Namespace` header name.
pub const NAMESPACE_HEADER: &str = "X-Namespace";

/// Default namespace used when no header is provided.
pub const DEFAULT_NAMESPACE: &str = "default";

/// Context inserted into request extensions after namespace resolution.
#[derive(Debug, Clone)]
pub struct NamespaceContext {
    /// Resolved namespace name.
    pub namespace: String,
}

/// Who may do what in which namespace, and how often.
///
/// Every protocol asks here, so a rule holds on all of them or on none. In
/// this order:
///
/// 1. the namespace must exist in the registry;
/// 2. the **credential** must be bound to it — the name a client sends says
///    where it wants to act, not that it may;
/// 3. when a policy engine is configured, it must permit the action;
/// 4. the namespace must be within its request rate, which a refused request
///    does not count against.
#[derive(Clone)]
pub struct Gate {
    /// Whether requests are confined to their namespace's rows.
    pub multi_tenancy: bool,
    /// The namespaces there are.
    pub registry: Arc<NamespaceRegistry>,
    /// The policy engine, when one is configured. An engine without policies
    /// denies everything.
    pub authz: Option<Arc<chronix_security::authz::AuthzEngine>>,
    /// Where refusals are recorded.
    pub audit: Option<Arc<chronix_security::audit::AuditLogger>>,
    /// Per-namespace request rates.
    pub requests: crate::rate_limit::NamespaceRateLimiter,
}

impl Gate {
    /// A gate that knows the `default` namespace and refuses nothing in it.
    #[must_use]
    pub fn open() -> Self {
        Self {
            multi_tenancy: false,
            registry: Arc::new(NamespaceRegistry::new()),
            authz: None,
            audit: None,
            requests: crate::rate_limit::NamespaceRateLimiter::new(),
        }
    }

    /// Whether a request may proceed. `action` is `None` for one nothing
    /// classifies, which no policy can have permitted.
    ///
    /// # Errors
    ///
    /// Returns why it may not.
    pub fn admit(
        &self,
        credential: Option<&AuthContext>,
        namespace: &str,
        action: Option<ChronixAction>,
    ) -> Result<(), Refusal> {
        if !self.registry.exists(namespace) {
            return Err(Refusal::NoSuchNamespace(namespace.to_owned()));
        }
        // Without a credential there is nobody to decide about:
        // authentication is off, which is the operator's decision.
        if let Some(ctx) = credential {
            if !ctx.allows_namespace(namespace) {
                metrics::counter!("chronix_namespace_denied_total").increment(1);
                self.record(ctx, namespace, action, "credential not bound to namespace");
                return Err(Refusal::NotBound(namespace.to_owned()));
            }
            if let Some(engine) = &self.authz {
                let resource = chronix_security::authz::ChronixNamespace::new(namespace);
                let permitted = action.is_some_and(|action| {
                    !engine
                        .authorize_namespace(&ctx.principal(), action, &resource)
                        .is_denied()
                });
                if !permitted {
                    metrics::counter!("chronix_authz_denied_total").increment(1);
                    self.record(ctx, namespace, action, "denied by policy");
                    return Err(Refusal::Denied {
                        namespace: namespace.to_owned(),
                        action,
                    });
                }
            }
        }
        self.requests.check_wait(namespace).map_err(|wait| {
            metrics::counter!("chronix_rate_limited_total", "namespace" => namespace.to_owned())
                .increment(1);
            Refusal::RateLimited {
                namespace: namespace.to_owned(),
                wait,
            }
        })
    }

    /// [`admit`](Self::admit) for a gRPC or Flight request, returning the
    /// namespace it is confined to, or `None` when tenancy is off.
    ///
    /// # Errors
    ///
    /// Returns the refusal as a status.
    #[allow(clippy::result_large_err)] // tonic::Status is large by design
    pub fn rpc<T>(
        &self,
        action: ChronixAction,
        request: &tonic::Request<T>,
    ) -> Result<Option<String>, tonic::Status> {
        Ok(self.rpc_caller(action, request)?.scope)
    }

    /// [`rpc`](Self::rpc), with who is calling.
    ///
    /// # Errors
    ///
    /// Returns the refusal as a status.
    #[allow(clippy::result_large_err)] // tonic::Status is large by design
    pub fn rpc_caller<T>(
        &self,
        action: ChronixAction,
        request: &tonic::Request<T>,
    ) -> Result<Caller, tonic::Status> {
        let credential = request.extensions().get::<AuthContext>();
        let namespace = request
            .metadata()
            .get(METADATA_KEY)
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_NAMESPACE);
        self.admit(credential, namespace, Some(action))?;
        Ok(Caller {
            scope: self.multi_tenancy.then(|| namespace.to_owned()),
            credential: credential.cloned(),
        })
    }

    /// Record a delete that came in over gRPC, as the HTTP handlers record
    /// theirs.
    pub(crate) fn record_delete(
        &self,
        caller: &Caller,
        measurement: &str,
        metadata: &[(&str, String)],
    ) {
        let Some(logger) = &self.audit else { return };
        let mut event = chronix_security::audit::AuditEvent::new(
            caller.principal(),
            chronix_security::audit::AuditAction::Delete,
            measurement,
            chronix_security::audit::AuditDecision::Allow,
        )
        .with_metadata("namespace", caller.scope.as_deref().unwrap_or_default());
        for (key, value) in metadata {
            event = event.with_metadata(*key, value.clone());
        }
        logger.log(event);
    }

    /// **A refusal is the event the trail exists for**, whichever port the
    /// attempt came in on.
    fn record(
        &self,
        ctx: &AuthContext,
        namespace: &str,
        action: Option<ChronixAction>,
        reason: &str,
    ) {
        tracing::warn!(principal = %ctx.principal, %namespace, ?action, reason, "request refused");
        if let Some(logger) = &self.audit {
            logger.log(
                chronix_security::audit::AuditEvent::new(
                    &ctx.principal,
                    action.map_or(
                        chronix_security::audit::AuditAction::Admin,
                        audit_action_for,
                    ),
                    format!("namespace:{namespace}"),
                    chronix_security::audit::AuditDecision::Deny,
                )
                .with_metadata("reason", reason),
            );
        }
    }
}

/// Why [`Gate`] refused a request.
#[derive(Debug, thiserror::Error)]
pub enum Refusal {
    /// The namespace is not registered.
    #[error("namespace not found: {0}")]
    NoSuchNamespace(String),
    /// The credential is confined to others.
    #[error("credential is not authorised for namespace: {0}")]
    NotBound(String),
    /// No policy permits it.
    #[error("access denied: {} on namespace {namespace}", action.map_or("an unclassified action", ChronixAction::name))]
    Denied {
        /// The namespace.
        namespace: String,
        /// What was attempted.
        action: Option<ChronixAction>,
    },
    /// The namespace is over its request rate.
    #[error("namespace {namespace:?} is over its request rate; retry after {} ms", wait.as_millis().max(1))]
    RateLimited {
        /// The namespace.
        namespace: String,
        /// When the next request is admitted.
        wait: std::time::Duration,
    },
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let message = self.to_string();
        match self {
            Self::NoSuchNamespace(_) => (StatusCode::BAD_REQUEST, message).into_response(),
            // 403, not 404: the caller authenticated, and an unknown
            // namespace is answered differently above anyway.
            Self::NotBound(_) | Self::Denied { .. } => {
                (StatusCode::FORBIDDEN, message).into_response()
            }
            Self::RateLimited { wait, .. } => {
                let secs = wait.as_secs_f64().ceil().max(1.0);
                let retry_after = [("Retry-After", format!("{secs:.0}"))];
                (StatusCode::TOO_MANY_REQUESTS, retry_after, message).into_response()
            }
        }
    }
}

impl From<Refusal> for tonic::Status {
    fn from(refusal: Refusal) -> Self {
        let message = refusal.to_string();
        match refusal {
            Refusal::NoSuchNamespace(_) => Self::invalid_argument(message),
            Refusal::NotBound(_) | Refusal::Denied { .. } => Self::permission_denied(message),
            Refusal::RateLimited { wait, .. } => {
                let mut status = Self::resource_exhausted(message);
                let ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX).max(1);
                crate::error::pushback(&mut status, ms);
                status
            }
        }
    }
}

/// Resolve a request's namespace from `X-Namespace` and pass it through the
/// [`Gate`].
pub async fn namespace_layer(
    State(state): State<AppState>,
    mut req: Request<Body>,
    next: Next,
) -> Response {
    let namespace = req
        .headers()
        .get(NAMESPACE_HEADER)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_NAMESPACE)
        .to_string();

    // The control plane is not *in* a namespace: it is authorized by the
    // capability its route group asks for, on `Chronix::System`. Asking the
    // gate too would refuse an administrative key bound to `tenant-a`, unless
    // it also listed a namespace the request does not have.
    //
    // The metrics path is configurable, so the pure predicate cannot know it.
    let path = req.uri().path();
    if !is_control_plane(path) && path != state.config.server.metrics_path {
        // The **matched route**, so `/api/v1/measurements/{name}` is one arm
        // whatever the measurement is called.
        let action = req
            .extensions()
            .get::<axum::extract::MatchedPath>()
            .and_then(|matched| action_for_route(matched.as_str(), req.method()));
        let credential = req.extensions().get::<AuthContext>();
        if let Err(refusal) = state.gate().admit(credential, &namespace, action) {
            return refusal.into_response();
        }
    }

    debug!(namespace = %namespace, "namespace resolved");
    req.extensions_mut().insert(NamespaceContext { namespace });
    next.run(req).await
}

// ── Admin endpoints ───────────────────────────────────────────────────

/// Request body for `POST /api/v1/namespaces`.
///
/// Every quota is optional, and `0` — the default — means unlimited, so a
/// namespace created without a limit is unlimited rather than unwritable.
/// An unknown field is refused: a misspelt quota would otherwise create an
/// unlimited namespace without a word.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateNamespaceRequest {
    /// Namespace name (e.g. `"prod"`, `"staging"`).
    pub name: String,
    /// Optional description.
    #[serde(default)]
    pub description: String,
    /// Owner identifier.
    #[serde(default = "default_owner")]
    pub owner: String,
    /// Maximum number of distinct series (`0` = unlimited).
    #[serde(default)]
    pub max_series: u64,
    /// Maximum points per second (`0` = unlimited).
    #[serde(default)]
    pub max_ingestion_rate: u64,
    /// Maximum number of measurements (`0` = unlimited).
    #[serde(default)]
    pub max_measurements: u32,
    /// Maximum requests per second (`0` = unlimited).
    #[serde(default)]
    pub max_request_rps: u64,
    /// Burst size for request rate limiting (`0` = `max_request_rps`).
    #[serde(default)]
    pub max_request_burst: u32,
    /// Removed — present only so a request carrying it is refused by name.
    #[serde(default)]
    max_storage_bytes: Option<serde_json::Value>,
}

fn default_owner() -> String {
    "admin".into()
}

/// Refuse a request that still sets the removed storage quota.
fn refuse_storage_quota(field: Option<&serde_json::Value>) -> Result<(), ServerError> {
    if field.is_some() {
        return Err(ServerError::InvalidQuota(
            "max_storage_bytes was removed: namespaces share segments, so per-namespace bytes \
             cannot be measured; use retention to bound disk"
                .to_string(),
        ));
    }
    Ok(())
}

/// Response for namespace operations.
#[derive(Debug, Serialize)]
pub struct NamespaceResponse {
    /// Namespace name.
    pub name: String,
    /// Description.
    pub description: String,
    /// Owner.
    pub owner: String,
    /// Quota limits.
    pub quota: QuotaResponse,
    /// Usage, exact, computed on request.
    pub usage: UsageResponse,
}

/// Quota information. `0` means unlimited.
#[derive(Debug, Serialize)]
pub struct QuotaResponse {
    /// Maximum series count.
    pub max_series_count: u64,
    /// Maximum points per second.
    pub max_ingestion_rate: u64,
    /// Maximum measurements.
    pub max_measurements: u32,
    /// Maximum requests per second.
    pub max_request_rps: u64,
    /// Maximum request burst size.
    pub max_request_burst: u32,
}

impl From<&NamespaceQuota> for QuotaResponse {
    fn from(q: &NamespaceQuota) -> Self {
        Self {
            max_series_count: q.max_series_count,
            max_ingestion_rate: q.max_ingestion_rate,
            max_measurements: q.max_measurements,
            max_request_rps: q.max_request_rps,
            max_request_burst: q.max_request_burst,
        }
    }
}

/// A namespace's usage.
///
/// `series` and `measurements` are the database's own counts — the set new
/// series are admitted against, so they cannot drift from what is enforced;
/// `ingestion_rate` is the points admitted over the last whole second.
#[derive(Debug, Serialize)]
pub struct UsageResponse {
    /// Distinct series in the namespace.
    pub series: u64,
    /// Measurements the namespace has written to and not dropped.
    pub measurements: u32,
    /// Points per second admitted over the last whole second.
    pub ingestion_rate: u64,
}

/// `GET /api/v1/namespaces/{name}/usage`: usage beside the quota it is
/// measured against.
#[derive(Debug, Serialize)]
pub struct UsageReport {
    /// The usage.
    #[serde(flatten)]
    pub usage: UsageResponse,
    /// The quota.
    pub quota: QuotaResponse,
}

fn usage_of(state: &AppState, namespace: &str) -> UsageResponse {
    let usage = state.db.namespace_usage(namespace);
    UsageResponse {
        series: usage.series,
        measurements: usage.measurements,
        ingestion_rate: state.namespace_ingest_limiter.observed_rate(namespace),
    }
}

/// Put a namespace's quota in force everywhere it is enforced: the database
/// (series and measurements), the request limiter, the ingestion limiter.
///
/// The one function create, update and startup all call, so a quota cannot
/// be persisted on one path and applied on another.
pub fn apply_quota(
    db: &chronix::Chronix,
    requests: &crate::rate_limit::NamespaceRateLimiter,
    ingest: &crate::rate_limit::NamespaceIngestLimiter,
    namespace: &str,
    quota: &NamespaceQuota,
) {
    if quota.max_series_count == 0 && quota.max_measurements == 0 {
        db.clear_namespace_limits(namespace);
    } else {
        let unlimited_if_zero = |v: u64| if v == 0 { u64::MAX } else { v };
        db.set_namespace_limits(
            namespace,
            chronix::NamespaceLimits {
                max_series: unlimited_if_zero(quota.max_series_count),
                max_measurements: if quota.max_measurements == 0 {
                    u32::MAX
                } else {
                    quota.max_measurements
                },
            },
        );
    }
    requests.set_limit(namespace, quota.max_request_rps, quota.max_request_burst);
    ingest.set_limit(namespace, quota.max_ingestion_rate);
}

fn apply(state: &AppState, namespace: &str, quota: &NamespaceQuota) {
    apply_quota(
        &state.db,
        &state.namespace_rate_limiter,
        &state.namespace_ingest_limiter,
        namespace,
        quota,
    );
}

/// Response for listing namespaces.
#[derive(Debug, Serialize)]
pub struct NamespaceListResponse {
    /// All namespaces.
    pub namespaces: Vec<NamespaceResponse>,
    /// Total count.
    pub count: usize,
}

/// The namespace registry.
fn registry(state: &AppState) -> &Arc<NamespaceRegistry> {
    &state.namespace_registry
}

/// Classify a registry error for the wire.
///
/// Every `TenantError` reached the caller as `400 BAD_REQUEST`, so a full
/// disk was reported as *invalid namespace config* — a message that sends an
/// operator to re-read their request body while the problem is the volume.
/// A persistence failure is the **server's**; everything else here is the
/// caller's.
fn tenant_error(e: chronix_security::tenant::TenantError) -> ServerError {
    match e {
        chronix_security::tenant::TenantError::Persist(detail) => ServerError::Internal(detail),
        other => ServerError::BadRequest(other.to_string()),
    }
}

fn namespace_response(
    state: &AppState,
    info: chronix_security::tenant::NamespaceInfo,
) -> NamespaceResponse {
    let usage = usage_of(state, info.id.as_str());
    NamespaceResponse {
        name: info.id.as_str().to_string(),
        description: info.description,
        owner: info.owner,
        quota: QuotaResponse::from(&info.quota),
        usage,
    }
}

/// `POST /api/v1/namespaces` — create a new namespace.
pub async fn create_namespace_handler(
    State(state): State<AppState>,
    caller: crate::namespace::Caller,
    Json(body): Json<CreateNamespaceRequest>,
) -> Result<impl IntoResponse, ServerError> {
    refuse_storage_quota(body.max_storage_bytes.as_ref())?;
    let registry = registry(&state);

    let id = chronix_core::NamespaceId::new(&body.name)
        .map_err(|e| ServerError::BadRequest(format!("invalid namespace name: {e}")))?;
    let quota = NamespaceQuota {
        max_series_count: body.max_series,
        max_ingestion_rate: body.max_ingestion_rate,
        max_measurements: body.max_measurements,
        max_request_rps: body.max_request_rps,
        max_request_burst: body.max_request_burst,
    };
    quota.validate().map_err(ServerError::InvalidQuota)?;

    let info = registry
        .create_namespace(id, body.description, body.owner, quota)
        .map_err(tenant_error)?;
    apply(&state, info.id.as_str(), &info.quota);

    // Creating a tenant is a permission change in everything but name, and
    // it was recorded nowhere: `NamespaceCreate` existed as a category and
    // was constructed by nothing.
    crate::audit::record(
        &state,
        caller.principal(),
        chronix_security::audit::AuditAction::NamespaceCreate,
        info.id.as_str().to_string(),
        chronix_security::audit::AuditDecision::Allow,
        &[
            ("owner", info.owner.clone()),
            ("max_series", info.quota.max_series_count.to_string()),
        ],
    );

    Ok((StatusCode::CREATED, Json(namespace_response(&state, info))))
}

/// `GET /api/v1/namespaces` — list all namespaces.
pub async fn list_namespaces_handler(
    State(state): State<AppState>,
) -> Result<impl IntoResponse, ServerError> {
    let namespaces: Vec<NamespaceResponse> = registry(&state)
        .list_all()
        .into_iter()
        .map(|s| namespace_response(&state, s.info))
        .collect();
    let count = namespaces.len();
    Ok(Json(NamespaceListResponse { namespaces, count }))
}

/// `GET /api/v1/namespaces/{name}` — get namespace details.
pub async fn get_namespace_handler(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let ns = registry(&state)
        .get(&name)
        .map_err(|e| ServerError::NotFound(format!("{e}")))?;
    Ok(Json(namespace_response(&state, ns.info)))
}

/// `DELETE /api/v1/namespaces/{name}` — delete a namespace, with its data,
/// detectors and triggers.
///
/// The data goes first. If that fails the namespace is still there, and the
/// request can be repeated; the other way round, its rows would wait for
/// whoever next creates a namespace of that name.
pub async fn delete_namespace_handler(
    State(state): State<AppState>,
    caller: Caller,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    if name == DEFAULT_NAMESPACE {
        return Err(ServerError::BadRequest(
            "the default namespace cannot be deleted".into(),
        ));
    }
    if !state.namespace_registry.exists(&name) {
        return Err(ServerError::NotFound(format!(
            "namespace not found: {name}"
        )));
    }
    let deleting = state.clone();
    let namespace = name.clone();
    let series = tokio::task::spawn_blocking(move || -> Result<u64, ServerError> {
        // Without tenancy no row carries a namespace, so none is this one's.
        let tenancy = deleting.config.server.multi_tenancy;
        let mut series = 0;
        if tenancy {
            series += erase(&deleting, &namespace)?;
        }
        registry(&deleting)
            .delete_namespace(&namespace)
            .map_err(tenant_error)?;
        if tenancy {
            // What was written before the registry began refusing it.
            series += erase(&deleting, &namespace)?;
        }
        Ok(series)
    })
    .await
    .map_err(|e| ServerError::Internal(e.to_string()))??;
    state.db.clear_namespace_limits(&name);
    state.namespace_rate_limiter.remove(&name);
    state.namespace_ingest_limiter.remove(&name);

    crate::audit::record(
        &state,
        caller.principal(),
        chronix_security::audit::AuditAction::NamespaceDelete,
        name.clone(),
        chronix_security::audit::AuditDecision::Allow,
        &[("series", series.to_string())],
    );

    Ok(Json(serde_json::json!({
        "ok": true,
        "series_deleted": series,
        "message": format!("namespace '{name}' deleted"),
    })))
}

/// Delete everything `namespace` holds; the number of series that was.
fn erase(state: &AppState, namespace: &str) -> Result<u64, ServerError> {
    let prefix = format!("{namespace}/");
    for detector in state.db.detectors()? {
        if detector.declaration.name.starts_with(&prefix) {
            state.db.drop_detector(&detector.declaration.name)?;
        }
    }
    if let Some(pipeline) = &state.pipeline {
        use chronix::chronix_streaming::signal::SqlResult;
        let run = |statement: &str| {
            pipeline
                .execute_signal_sql_scoped(statement, Some(namespace))
                .map_err(|e| ServerError::Internal(e.to_string()))
        };
        if let SqlResult::Triggers(triggers) = run("SHOW TRIGGERS")? {
            for trigger in triggers {
                run(&format!("DROP TRIGGER {}", trigger.name))?;
            }
        }
    }
    let mut series = 0;
    for measurement in state.db.measurement_names_in(Some(namespace)) {
        let request = scoped_delete_request(&state.db, Some(namespace), &measurement, [], None)?;
        let outcome = state.db.execute_delete(&request)?;
        if !outcome.is_complete() {
            return Err(ServerError::Internal(format!(
                "{} segments of {measurement:?} could not be read, so namespace {namespace:?} was \
                 not deleted; repeat the request once they can",
                outcome.segments_skipped
            )));
        }
        series += outcome.series_tombstoned;
    }
    Ok(series)
}

/// Request body for `PUT /api/v1/namespaces/{name}/quota`.
///
/// Every field is required: a quota is a complete statement of what a tenant
/// may consume, and a partial update whose omitted fields mean "leave alone"
/// is indistinguishable from one whose omitted fields mean "unlimited". `0`
/// is how a field says "unlimited".
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateQuotaRequest {
    /// Maximum series the namespace may hold.
    pub max_series: u64,
    /// Maximum points per second.
    pub max_ingestion_rate: u64,
    /// Maximum distinct measurements.
    pub max_measurements: u32,
    /// Requests per second.
    pub max_request_rps: u64,
    /// Burst allowance for the request rate.
    pub max_request_burst: u32,
    /// Removed — present only so a request carrying it is refused by name.
    #[serde(default)]
    max_storage_bytes: Option<serde_json::Value>,
}

/// `PUT /api/v1/namespaces/{name}/quota` — change a tenant's quota.
///
/// Persisted, then applied to the database and both limiters before the
/// response: a quota the API reports as changed and nothing enforces is the
/// shape of a setting nothing reads.
///
/// # Errors
///
/// `404` when the namespace does not exist, `400` when the quota is out of
/// bounds or sets a field that was removed.
pub async fn update_namespace_quota_handler(
    State(state): State<AppState>,
    caller: crate::namespace::Caller,
    Path(name): Path<String>,
    Json(body): Json<UpdateQuotaRequest>,
) -> Result<impl IntoResponse, ServerError> {
    refuse_storage_quota(body.max_storage_bytes.as_ref())?;
    let registry = registry(&state);
    let quota = NamespaceQuota {
        max_series_count: body.max_series,
        max_ingestion_rate: body.max_ingestion_rate,
        max_measurements: body.max_measurements,
        max_request_rps: body.max_request_rps,
        max_request_burst: body.max_request_burst,
    };
    registry
        .update_quota(&name, quota.clone())
        .map_err(tenant_error)?;
    apply(&state, &name, &quota);

    crate::audit::record(
        &state,
        caller.principal(),
        chronix_security::audit::AuditAction::QuotaChange,
        name.clone(),
        chronix_security::audit::AuditDecision::Allow,
        &[
            ("max_series", quota.max_series_count.to_string()),
            ("max_ingestion_rate", quota.max_ingestion_rate.to_string()),
            ("max_measurements", quota.max_measurements.to_string()),
            ("max_request_rps", quota.max_request_rps.to_string()),
        ],
    );

    Ok(Json(QuotaResponse::from(&quota)))
}

/// `GET /api/v1/namespaces/{name}/usage` — usage beside its quota.
pub async fn get_namespace_usage_handler(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let ns = registry(&state)
        .get(&name)
        .map_err(|_| ServerError::NotFound(format!("namespace not found: {name}")))?;
    let usage = usage_of(&state, &name);
    // Refreshed on read, so the gauge an alert watches is never older than
    // the last time anybody looked — and is set at all.
    chronix_security::tenant::record_usage_ratio(
        &name,
        "series_count",
        usage.series,
        ns.info.quota.max_series_count,
    );
    Ok(Json(UsageReport {
        usage,
        quota: QuotaResponse::from(&ns.info.quota),
    }))
}

// ── The namespace as a system invariant ────────────────────────────────

/// The tag every ingested point carries and every read is scoped by,
/// re-exported from `chronix_core` so every write and read path names the
/// same constant.
pub use chronix_core::NAMESPACE_TAG;

/// Who sent an HTTP request, and whose rows it may touch.
///
/// Handlers take this as an argument, so none of them works the namespace out
/// for itself.
#[derive(Debug, Clone, Default)]
pub struct Caller {
    /// The namespace the request is confined to, or `None` when tenancy is
    /// off. Tenancy is a deployment switch because a point written before it
    /// was enabled carries no tag, and a confined read cannot see it.
    pub scope: Option<String>,
    /// The credential, when authentication is on.
    pub credential: Option<AuthContext>,
}

impl Caller {
    /// The caller, from what the layers attached to the request.
    #[must_use]
    pub fn of(state: &crate::http::SharedState, extensions: &axum::http::Extensions) -> Self {
        let namespace = extensions
            .get::<NamespaceContext>()
            .map_or(DEFAULT_NAMESPACE, |ctx| &ctx.namespace);
        Self {
            scope: state
                .config
                .server
                .multi_tenancy
                .then(|| namespace.to_owned()),
            credential: extensions.get::<AuthContext>().cloned(),
        }
    }

    /// The name the audit trail records.
    #[must_use]
    pub fn principal(&self) -> &str {
        self.credential
            .as_ref()
            .map_or("anonymous", |ctx| &ctx.principal)
    }
}

impl axum::extract::FromRequestParts<AppState> for Caller {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        Ok(Self::of(state, &parts.extensions))
    }
}

/// gRPC / Flight metadata key carrying the namespace.
///
/// Lower-case because tonic rejects metadata keys with upper-case characters.
pub const METADATA_KEY: &str = "x-namespace";

/// Stamp `namespace` onto every point, overriding anything the client sent.
///
/// Overriding rather than defaulting is the point: a namespace a client can
/// choose is not an isolation boundary.
///
/// # Errors
///
/// Returns [`ServerError::BadRequest`] if the point cannot carry another tag
/// (it is already at the per-series tag limit).
pub fn scope_points(
    namespace: Option<&str>,
    points: &mut [chronix_core::Point],
) -> Result<(), ServerError> {
    let Some(namespace) = namespace else {
        return Ok(());
    };
    for point in points.iter_mut() {
        point.inject_tag(NAMESPACE_TAG, namespace).map_err(|e| {
            ServerError::BadRequest(format!("cannot apply namespace to point: {e}"))
        })?;
    }
    Ok(())
}

/// Lazily built, per-namespace `DataFusion` session contexts.
///
/// A context's tables are scoped by the table provider, so isolation does not
/// depend on the SQL text: `SELECT * FROM power` through a `tenant-a` context
/// cannot be phrased to read anything else.
pub struct SqlContexts {
    db: std::sync::Arc<chronix::Chronix>,
    contexts: parking_lot::Mutex<
        std::collections::HashMap<String, std::sync::Arc<datafusion::prelude::SessionContext>>,
    >,
}

impl std::fmt::Debug for SqlContexts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlContexts")
            .field("cached", &self.contexts.lock().len())
            .finish()
    }
}

impl SqlContexts {
    /// Build a per-namespace context factory over `db`.
    #[must_use]
    pub fn new(db: std::sync::Arc<chronix::Chronix>) -> Self {
        Self {
            db,
            contexts: parking_lot::Mutex::new(std::collections::HashMap::new()),
        }
    }

    /// The session context for `namespace`, building it on first use.
    ///
    /// `None` yields the unscoped context: the single-tenant server, where
    /// points carry no namespace tag.
    #[must_use]
    pub fn get(
        &self,
        namespace: Option<&str>,
    ) -> std::sync::Arc<datafusion::prelude::SessionContext> {
        // `None` and a namespace literally called "" cannot collide: the
        // registry rejects an empty namespace name.
        let key = namespace.unwrap_or_default();
        let mut contexts = self.contexts.lock();
        if let Some(ctx) = contexts.get(key) {
            return ctx.clone();
        }
        let ctx = std::sync::Arc::new(match namespace {
            Some(ns) => chronix::sql::create_namespaced_session_context(self.db.clone(), ns),
            None => chronix::sql::create_session_context(self.db.clone()),
        });
        contexts.insert(key.to_string(), ctx.clone());
        ctx
    }
}

/// Measurements that hold data for `namespace` in the window.
///
/// The schema registry is process-wide, so listing it verbatim tells every
/// tenant what the others are writing. Measurement *names* are metadata, but
/// they are the tenant's metadata.
pub fn measurements_in(
    db: &std::sync::Arc<chronix::Chronix>,
    namespace: Option<&str>,
    start_ns: i64,
    end_ns: i64,
    limit: usize,
) -> Vec<String> {
    // Sorted, and sorted *before* the limit: Prometheus returns label values
    // in order, a Grafana dropdown shows them in the order it is given, and
    // truncating an unordered list makes the paginated `/api/v1/measurements`
    // return a different page each time the registry's iteration order moves.
    let mut names = db.schema_registry().measurement_names();
    names.sort_unstable();
    names
        .into_iter()
        .filter(|m| has_rows(db, namespace, m, start_ns, end_ns))
        .take(limit)
        .collect()
}

/// Whether `measurement` has any row for `namespace` in the window.
///
/// The `limit(1)` makes this cheap: the stream stops at the first bucket that
/// yields a row. Errors are logged rather than folded into `false` — a probe
/// that reports a failure as "no data" makes a whole measurement disappear
/// from `/api/v1/prom/metadata` and `/api/v1/prom/label/__name__/values`.
pub fn has_rows(
    db: &std::sync::Arc<chronix::Chronix>,
    namespace: Option<&str>,
    measurement: &str,
    start_ns: i64,
    end_ns: i64,
) -> bool {
    let plan = match db
        .query()
        .measurement(measurement)
        .namespace_scope(namespace)
        .range(start_ns, end_ns)
        .limit(1)
        .build()
    {
        Ok(plan) => plan,
        Err(e) => {
            tracing::warn!(measurement, error = %e, "has_rows: could not build the probe plan");
            return false;
        }
    };
    match db.execute_iter(&plan) {
        Ok(mut stream) => stream.any(|batch| match batch {
            Ok(b) => b.num_rows() > 0,
            Err(e) => {
                tracing::warn!(measurement, error = %e, "has_rows: probe scan failed");
                false
            }
        }),
        Err(e) => {
            tracing::warn!(measurement, error = %e, "has_rows: probe scan could not start");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn namespace_context_default() {
        let ctx = NamespaceContext {
            namespace: DEFAULT_NAMESPACE.to_string(),
        };
        assert_eq!(ctx.namespace, "default");
    }

    #[test]
    fn create_request_deserialize_defaults() {
        let json = r#"{"name": "prod"}"#;
        let req: CreateNamespaceRequest = serde_json::from_str(json).unwrap();
        assert_eq!(req.name, "prod");
        assert_eq!(req.owner, "admin");
        assert_eq!(req.max_series, 0);
    }

    #[test]
    fn create_request_deserialize_full() {
        let json = r#"{
            "name": "staging",
            "description": "Staging env",
            "owner": "team-a",
            "max_series": 100000,
            "max_ingestion_rate": 5000,
            "max_measurements": 50
        }"#;
        let req: CreateNamespaceRequest = serde_json::from_str(json).unwrap();
        assert_eq!(req.name, "staging");
        assert_eq!(req.description, "Staging env");
        assert_eq!(req.max_series, 100_000);
        assert_eq!(req.max_ingestion_rate, 5000);
        assert_eq!(req.max_measurements, 50);
        assert!(req.max_storage_bytes.is_none());
    }

    #[test]
    fn namespace_response_serialization() {
        let resp = NamespaceResponse {
            name: "prod".into(),
            description: "Production".into(),
            owner: "admin".into(),
            quota: QuotaResponse {
                max_series_count: 1_000_000,
                max_ingestion_rate: 0,
                max_measurements: 0,
                max_request_rps: 0,
                max_request_burst: 0,
            },
            usage: UsageResponse {
                series: 42,
                measurements: 3,
                ingestion_rate: 0,
            },
        };
        let json = serde_json::to_value(&resp).unwrap();
        assert_eq!(json["name"], "prod");
        assert_eq!(json["usage"]["series"], 42);
        assert_eq!(json["quota"]["max_series_count"], 1_000_000);
    }

    #[test]
    fn list_response_serialization() {
        let resp = NamespaceListResponse {
            namespaces: vec![],
            count: 0,
        };
        let json = serde_json::to_value(&resp).unwrap();
        assert_eq!(json["count"], 0);
        assert!(json["namespaces"].as_array().unwrap().is_empty());
    }
}
