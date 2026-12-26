//! Authentication for HTTP, gRPC and Flight SQL.
//!
//! One [`AuthState`] serves all three: [`auth_layer`] puts it in front of the
//! HTTP routes and [`GrpcAuth`] in front of a gRPC service, and a key minted
//! or revoked at run time is minted or revoked on every protocol at once.
//!
//! Keys are managed through `/api/v1/admin/auth/keys`.

use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::task::{Context, Poll};

use axum::body::Body;
use axum::extract::{Json, Path, State};
use axum::http::{HeaderMap, Request, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use chronix_security::audit::{AuditAction, AuditDecision, AuditEvent, AuditLogger};
use chronix_security::auth::api_key::ApiKeyEntry;
use chronix_security::auth::{
    ApiKeyStore, AuthContext, AuthError, Authenticator, JwtConfig, JwtValidator, KeyGrant, KeyHash,
    bearer_token,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::config::AuthConfig;
use crate::http::AppState;

/// Shared authentication state.
#[derive(Debug, Clone)]
pub struct AuthState {
    authenticator: Arc<Authenticator>,
    /// The directory of the durable record of key changes, locked for the
    /// length of a change. `None` keeps changes in memory.
    record: Arc<Mutex<Option<PathBuf>>>,
}

/// The key changes that outlive the process, beside the configured ones.
///
/// `[[auth.api_keys]]` is a declaration, re-read on every start; this is what
/// happened since. A revocation names the secret as well as the key, so that
/// giving the key a new secret in the configuration brings it back and
/// restarting with the leaked one does not. Raw keys are never stored.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyRecord {
    /// Keys minted through the admin API.
    created: Vec<ApiKeyEntry>,
    /// Configured keys revoked through it.
    revoked: Vec<RevokedKey>,
}

#[derive(Debug, Serialize, Deserialize)]
struct RevokedKey {
    name: String,
    hash: KeyHash,
}

impl KeyRecord {
    fn path(dir: &FsPath) -> PathBuf {
        dir.join("api_keys.json")
    }

    /// Read the record, or an empty one when there is none.
    fn load(dir: &FsPath) -> Result<Self, AuthError> {
        let path = Self::path(dir);
        // Only a missing file means "no changes". Reading any other failure
        // that way would bring every revoked key back.
        match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| e.to_string()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e.to_string()),
        }
        .map_err(|e| {
            AuthError::Config(format!(
                "cannot read the API key record at {}: {e}",
                path.display()
            ))
        })
    }

    /// Write the record durably, readable by its owner only.
    fn store(&self, dir: &FsPath) -> Result<(), AuthError> {
        let write = || -> std::io::Result<()> {
            std::fs::create_dir_all(dir)?;
            let tmp = dir.join("api_keys.json.tmp");
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create(true).truncate(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
            let mut file = options.open(&tmp)?;
            std::io::Write::write_all(&mut file, &serde_json::to_vec_pretty(self)?)?;
            file.sync_all()?;
            std::fs::rename(&tmp, Self::path(dir))?;
            #[cfg(unix)]
            std::fs::File::open(dir)?.sync_all()?;
            Ok(())
        };
        write().map_err(|e| {
            AuthError::Config(format!(
                "cannot write the API key record in {}: {e}",
                dir.display()
            ))
        })
    }

    /// Apply the changes to the configured keys.
    fn apply(self, keys: &mut ApiKeyStore) -> Result<(), AuthError> {
        for RevokedKey { name, hash } in self.revoked {
            if keys.get(&name).is_some_and(|key| key.hash == hash) {
                keys.remove(&name);
                info!(
                    name,
                    "configured API key stays revoked; remove it from the configuration"
                );
            }
        }
        for entry in self.created {
            keys.insert(entry)?;
        }
        Ok(())
    }
}

/// The configured keys.
fn configured_keys(config: &AuthConfig) -> Result<ApiKeyStore, AuthError> {
    let mut keys = ApiKeyStore::new();
    for entry in &config.api_keys {
        let name = &entry.name;
        let grant = KeyGrant {
            namespaces: entry.namespaces.clone(),
            admin: entry.admin,
            roles: entry.roles.clone(),
        };
        let key = crate::config::resolve_env_reference(&entry.key).map_err(|var| {
            AuthError::Config(format!(
                "API key {name:?} is ${var}, which is not set in the environment"
            ))
        })?;
        if keys.get(name).is_some() {
            return Err(AuthError::KeyExists(name.clone()));
        }
        keys.insert(if KeyHash::is_hash(&key) {
            ApiKeyEntry::from_hash(name, KeyHash::try_from(key)?, grant)
        } else {
            ApiKeyEntry::from_raw(name, &key, grant)?
        })?;
    }
    Ok(keys)
}

impl AuthState {
    /// Build the state from configuration, with key changes kept in memory.
    ///
    /// # Errors
    ///
    /// Returns an error for a configuration that could not authenticate what
    /// it says it does.
    pub fn from_config(config: &AuthConfig) -> Result<Self, AuthError> {
        Self::open(config, false, None)
    }

    /// Build the state from configuration and the durable record in `dir`.
    ///
    /// `multi_tenant` refuses credentials that name no namespaces.
    ///
    /// # Errors
    ///
    /// As [`from_config`](Self::from_config), or if the record is unreadable.
    pub fn open(
        config: &AuthConfig,
        multi_tenant: bool,
        dir: Option<&FsPath>,
    ) -> Result<Self, AuthError> {
        let mut keys = configured_keys(config)?;
        if let Some(dir) = dir {
            KeyRecord::load(dir)?.apply(&mut keys)?;
        }

        let jwt = config
            .jwt
            .as_ref()
            .map(|jwt| {
                let secret = jwt
                    .secret
                    .as_deref()
                    .map(crate::config::resolve_env_reference);
                let secret = secret.transpose().map_err(|var| {
                    AuthError::Config(format!(
                        "the JWT secret is ${var}, which is not set in the environment"
                    ))
                })?;
                let public_key_pem = match &jwt.public_key_pem_file {
                    None => None,
                    Some(path) => Some(std::fs::read_to_string(path).map_err(|e| {
                        AuthError::Config(format!(
                            "cannot read the JWT public key at {}: {e}",
                            path.display()
                        ))
                    })?),
                };
                if jwt.audience.is_none() {
                    warn!(
                        "[auth.jwt] sets no `audience`, so tokens issued for other services \
                         are accepted too"
                    );
                }
                JwtValidator::new(JwtConfig {
                    secret: secret.map(zeroize::Zeroizing::new),
                    public_key_pem,
                    jwks_url: jwt.jwks_url.clone(),
                    algorithm: jwt.algorithm.clone(),
                    issuer: jwt.issuer.clone(),
                    audience: jwt.audience.clone(),
                    role_claim: jwt.role_claim.clone(),
                })
            })
            .transpose()?;

        Ok(Self {
            authenticator: Arc::new(Authenticator::new(
                keys,
                jwt,
                config.exempt_paths.clone(),
                multi_tenant,
            )),
            record: Arc::new(Mutex::new(dir.map(FsPath::to_path_buf))),
        })
    }

    /// Fetch the keys the token issuer publishes, if tokens are judged by
    /// those. Done before serving, so that a wrong URL is a failed start
    /// rather than a wall of refusals.
    ///
    /// # Errors
    ///
    /// Returns an error if there are none to be had.
    pub async fn load_issuer_keys(&self) -> Result<(), AuthError> {
        self.authenticator.load_issuer_keys().await
    }

    /// Mint a key and record it, returning the raw value **once**.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError::KeyExists`] if the name is taken, or an error if
    /// the key cannot be recorded, in which case it does not exist.
    pub fn create_key(
        &self,
        name: &str,
        expires_at: Option<u64>,
        grant: KeyGrant,
    ) -> Result<String, AuthError> {
        let record = self.record.lock();
        let (raw, entry) = self
            .authenticator
            .keys
            .write()
            .mint(name, expires_at, grant)?;
        if let Some(dir) = record.as_deref()
            && let Err(e) = KeyRecord::load(dir).and_then(|mut changes| {
                changes.created.push(entry);
                changes.store(dir)
            })
        {
            self.authenticator.keys.write().remove(name);
            return Err(e);
        }
        Ok(raw)
    }

    /// Revoke a key, configured or minted, and record it. Returns whether
    /// there was one.
    ///
    /// # Errors
    ///
    /// Returns an error if the revocation cannot be recorded, in which case
    /// the key still works: refusing it until the next restart would look
    /// like it had worked.
    pub fn revoke(&self, name: &str) -> Result<bool, AuthError> {
        let record = self.record.lock();
        let Some(ApiKeyEntry { hash, .. }) = self.authenticator.keys.read().get(name).cloned()
        else {
            return Ok(false);
        };
        if let Some(dir) = record.as_deref() {
            let mut changes = KeyRecord::load(dir)?;
            let recorded = changes.created.len();
            changes.created.retain(|key| key.name != name);
            // A minted key is gone with its entry; a configured one will be
            // declared again at the next start.
            if changes.created.len() == recorded {
                changes.revoked.retain(|key| key.name != name);
                changes.revoked.push(RevokedKey {
                    name: name.to_owned(),
                    hash,
                });
            }
            changes.store(dir)?;
        }
        self.authenticator.keys.write().remove(name);
        Ok(true)
    }

    /// Who a request comes from.
    ///
    /// The one place a credential is refused, so every protocol counts and
    /// records it alike.
    async fn authenticate(
        &self,
        headers: &HeaderMap,
        protocol: &'static str,
        resource: &str,
        audit: Option<&AuditLogger>,
    ) -> Result<AuthContext, AuthError> {
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(bearer_token);
        let error = match self.authenticator.authenticate(token).await {
            Ok(ctx) => {
                debug!(principal = %ctx.principal, method = ?ctx.method, protocol, "authenticated");
                return Ok(ctx);
            }
            Err(e) => e,
        };
        warn!(protocol, resource, %error, "authentication failed");
        if error.is_auth_failure() {
            // Not labelled by principal: a refused credential has no
            // trustworthy one, and an attacker could mint label values.
            metrics::counter!("chronix_auth_failures_total", "protocol" => protocol).increment(1);
            if let Some(audit) = audit {
                audit.log(
                    AuditEvent::new(
                        "anonymous",
                        AuditAction::LoginFailure,
                        resource,
                        AuditDecision::Deny,
                    )
                    .with_metadata("reason", error.to_string())
                    .with_metadata("protocol", protocol),
                );
            }
        }
        Err(error)
    }

    /// Put this in front of a gRPC service.
    #[must_use]
    pub fn grpc<S>(
        this: Option<Self>,
        service: S,
        protocol: &'static str,
        audit: Option<Arc<AuditLogger>>,
    ) -> GrpcAuth<S> {
        GrpcAuth {
            service,
            auth: this,
            protocol,
            audit,
        }
    }
}

/// A gRPC service behind authentication, or in the open when there is none.
#[derive(Debug, Clone)]
pub struct GrpcAuth<S> {
    service: S,
    auth: Option<AuthState>,
    protocol: &'static str,
    audit: Option<Arc<AuditLogger>>,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for GrpcAuth<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, B> tower::Service<Request<B>> for GrpcAuth<S>
where
    S: tower::Service<Request<B>, Response = Response<tonic::body::Body>> + Clone + Send + 'static,
    S::Future: Send,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = futures::future::BoxFuture<'static, Result<S::Response, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.service.poll_ready(cx)
    }

    fn call(&mut self, mut req: Request<B>) -> Self::Future {
        // The instance that was polled ready serves this call.
        let next = self.service.clone();
        let mut service = std::mem::replace(&mut self.service, next);
        let Self {
            auth,
            protocol,
            audit,
            ..
        } = self.clone();
        Box::pin(async move {
            if let Some(auth) = auth {
                let checked = auth
                    .authenticate(req.headers(), protocol, req.uri().path(), audit.as_deref())
                    .await;
                match checked {
                    Ok(ctx) => req.extensions_mut().insert(ctx),
                    Err(e) => {
                        let status = if e.is_auth_failure() {
                            tonic::Status::unauthenticated(e.client_message())
                        } else {
                            tonic::Status::unavailable(e.client_message())
                        };
                        return Ok(status.into_http());
                    }
                };
            }
            service.call(req).await
        })
    }
}

// ── Authorization helpers ───────────────────────────────────────────

/// May this request perform `action`?
///
/// The **capability and the policy**, in that order, and both of them:
///
/// 1. the credential must be marked `admin` — carried on the key or the
///    token, because the policy engine is optional and its absence must not
///    mean "everyone is an administrator";
/// 2. when a policy engine *is* configured, it must also permit `action` on
///    `Chronix::System`.
///
/// Requiring both means adding Cedar can only ever narrow access.
///
/// `action` is the granular capability the route needs, not `Admin`: a
/// backup credential should not be able to mint API keys. Every
/// administrative route group names its own, and
/// `every_admin_route_asks_for_its_own_capability` checks that none of them
/// shares one by accident. A policy grants all of them at once with
/// `action in Chronix::Action::"Admin"`.
///
/// # Errors
///
/// `401` when authentication is configured and the request carried no
/// credential, `403` when the credential lacks the capability or the policy
/// denies it.
pub fn require_capability(
    state: &crate::http::SharedState,
    auth_ctx: Option<&AuthContext>,
    action: chronix_security::authz::ChronixAction,
) -> Result<(), (StatusCode, String)> {
    debug_assert!(
        action.is_administrative(),
        "{action} is a data action; the namespace gate asks about those"
    );

    let ctx = match auth_ctx {
        Some(c) => c,
        None => {
            // No principal at all. That happens only when the operator
            // configured no authentication, in which case every endpoint is
            // already open and refusing here would be theatre.
            if state.auth_state.is_some() {
                return Err((
                    StatusCode::UNAUTHORIZED,
                    "administrative operations require authentication".to_string(),
                ));
            }
            return Ok(());
        }
    };

    // A refusal is the event the trail exists for, and neither of the two
    // below was recorded: an operator investigating an attempt on the
    // control plane found a `warn!` in the process log, which does not
    // survive a restart and cannot be shown to be unedited.
    let refuse = |reason: &str, message: String| {
        crate::audit::record(
            state,
            &ctx.principal,
            AuditAction::Admin,
            action.to_string(),
            AuditDecision::Deny,
            &[("reason", reason.to_string())],
        );
        Err((StatusCode::FORBIDDEN, message))
    };

    if !ctx.admin {
        warn!(
            principal = %ctx.principal,
            %action,
            "administrative operation refused: credential has no admin capability"
        );
        return refuse(
            "credential has no admin capability",
            "administrative operations require a credential marked `admin`".to_string(),
        );
    }

    let Some(engine) = &state.authz_engine else {
        return Ok(());
    };

    match engine.authorize_system(&ctx.principal(), action) {
        chronix_security::authz::Decision::Allow => Ok(()),
        chronix_security::authz::Decision::Deny { reasons } => {
            warn!(
                principal = %ctx.principal,
                %action,
                reasons = ?reasons,
                "administrative operation denied by policy"
            );
            refuse(
                "denied by policy",
                format!("access denied: {action} is not permitted for this principal"),
            )
        }
    }
}

/// Axum layer enforcing one administrative capability over a route group.
///
/// Applied per group rather than once over `/api/v1/admin`, so the action is
/// a property of the routes it guards instead of something a handler has to
/// remember. Every group had the same `Admin` action before, which is why
/// nine granular capabilities existed in the model, were tested, and were
/// asked for by nothing.
pub async fn capability_layer(
    State((state, action)): State<(AppState, chronix_security::authz::ChronixAction)>,
    req: Request<Body>,
    next: Next,
) -> Response {
    let auth_ctx = req.extensions().get::<AuthContext>().cloned();
    if let Err((status, msg)) = require_capability(&state, auth_ctx.as_ref(), action) {
        return (status, msg).into_response();
    }
    next.run(req).await
}

/// Authenticate an HTTP request and attach who it comes from.
pub async fn auth_layer(
    State(state): State<AppState>,
    mut req: Request<Body>,
    next: Next,
) -> Response {
    let Some(auth) = &state.auth_state else {
        return next.run(req).await;
    };
    let path = req.uri().path();
    if auth.authenticator.is_exempt(path) {
        return next.run(req).await;
    }

    // The console shell: the same bytes for every caller, with no data in
    // them, and a browser navigation cannot send a bearer token. Only reads;
    // every request the page then makes is authenticated here like any other.
    #[cfg(feature = "console")]
    if state.config.console.enabled
        && matches!(
            *req.method(),
            axum::http::Method::GET | axum::http::Method::HEAD
        )
        && (path == crate::console::PATH || path.starts_with("/console/"))
    {
        return next.run(req).await;
    }

    match auth
        .authenticate(req.headers(), "http", path, state.audit_logger.as_deref())
        .await
    {
        Ok(ctx) => {
            req.extensions_mut().insert(ctx);
            next.run(req).await
        }
        Err(e) if e.is_auth_failure() => (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            e.client_message(),
        )
            .into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, e.client_message()).into_response(),
    }
}

// ── API key management endpoints ────────────────────────────────────────

/// Request body for `POST /api/v1/auth/keys`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateKeyRequest {
    /// Human-readable name for the API key.
    pub name: String,
    /// Optional Unix timestamp (seconds) when this key expires.
    #[serde(default)]
    pub expires_at: Option<u64>,
    /// Namespaces the key may act in.
    ///
    /// Required under multi-tenancy: a key minted at runtime with no
    /// confinement reaches every tenant, which is the same hole the
    /// startup check closes for configured keys.
    #[serde(default)]
    pub namespaces: Vec<String>,
    /// Cedar roles the key carries.
    ///
    /// A key minted here had none and no way to be given any, so it could
    /// not match a single policy in the security guide. There is
    /// deliberately no `admin` field: the administrative *capability* is
    /// configuration, because a holder of `ManageKeys` who could mint an
    /// admin key would hold every capability.
    #[serde(default)]
    pub roles: Vec<String>,
}

/// Response body for `POST /api/v1/auth/keys`.
#[derive(Debug, Serialize)]
pub struct CreateKeyResponse {
    /// The raw API key — shown only once.
    pub key: String,
    /// The key name.
    pub name: String,
    /// When the key expires (if set).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
}

/// `POST /api/v1/auth/keys` — create a new API key (requires authenticated admin).
pub async fn create_key_handler(
    State(state): State<AppState>,
    caller: crate::namespace::Caller,
    Json(body): Json<CreateKeyRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let auth = state
        .auth_state
        .as_ref()
        .ok_or_else(|| (StatusCode::NOT_FOUND, "auth not configured".to_string()))?;

    // Validate key name
    let name = body.name.trim();
    if name.is_empty() || name.len() > 128 {
        return Err((
            StatusCode::BAD_REQUEST,
            "key name must be 1–128 characters".to_string(),
        ));
    }

    if state.config.server.multi_tenancy && body.namespaces.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "a key must name the namespaces it may act in when multi-tenancy is on".to_string(),
        ));
    }

    // Through `AuthState`, which records it: the raw key below appears in
    // this response and nowhere else ever again, so an operator writes it
    // into a deployment immediately — and one that does not survive a
    // restart cannot be recovered.
    let raw_key = auth
        .create_key(
            name,
            body.expires_at,
            KeyGrant {
                namespaces: body.namespaces.clone(),
                admin: false,
                roles: body.roles.clone(),
            },
        )
        .map_err(|e| match e {
            AuthError::KeyExists(_) => (StatusCode::CONFLICT, e.to_string()),
            e => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        })?;

    info!(name = %name, "API key created");
    // The **caller**, not the key that was just minted. Recording the new
    // key's own name as the principal answers "who did this?" with the thing
    // that was done, which is the one question the trail exists for.
    crate::audit::record(
        &state,
        caller.principal(),
        AuditAction::ApiKeyCreate,
        format!("api_key:{name}"),
        AuditDecision::Allow,
        &[
            ("namespaces", body.namespaces.join(",")),
            ("roles", body.roles.join(",")),
        ],
    );
    Ok((
        StatusCode::CREATED,
        Json(CreateKeyResponse {
            key: raw_key,
            name: name.to_string(),
            expires_at: body.expires_at,
        }),
    ))
}

/// Response for listing keys.
#[derive(Debug, Serialize)]
pub struct ListKeysResponse {
    /// Key names.
    pub keys: Vec<String>,
}

/// `GET /api/v1/auth/keys` — list all API key names.
pub async fn list_keys_handler(State(state): State<AppState>) -> impl IntoResponse {
    if let Some(auth) = &state.auth_state {
        let keys = auth.authenticator.keys.read();
        let keys = keys.names().map(str::to_owned).collect();
        Json(ListKeysResponse { keys })
    } else {
        Json(ListKeysResponse { keys: vec![] })
    }
}

/// `DELETE /api/v1/auth/keys/{name}` — revoke an API key.
pub async fn revoke_key_handler(
    State(state): State<AppState>,
    caller: crate::namespace::Caller,
    Path(name): Path<String>,
) -> impl IntoResponse {
    let auth = match &state.auth_state {
        Some(a) => a,
        None => return StatusCode::NOT_FOUND,
    };

    // Through `AuthState`, which records it: a revocation that lasts only
    // as long as the process is one a restart undoes, and revoking a leaked
    // credential is exactly what nobody can afford to have undone.
    let revoked = match auth.revoke(&name) {
        Ok(revoked) => revoked,
        Err(e) => {
            warn!(name = %name, error = %e, "could not record the revocation");
            crate::audit::record(
                &state,
                caller.principal(),
                AuditAction::ApiKeyRevoke,
                format!("api_key:{name}"),
                AuditDecision::Deny,
                &[("reason", "could not be made durable".to_string())],
            );
            return StatusCode::INTERNAL_SERVER_ERROR;
        }
    };

    if revoked {
        info!(name = %name, "API key revoked");
        crate::audit::record(
            &state,
            caller.principal(),
            AuditAction::ApiKeyRevoke,
            format!("api_key:{name}"),
            AuditDecision::Allow,
            &[],
        );
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ApiKeyEntry as ConfiguredKey, JwtAuthConfig};

    const SECRET: &str = "a-configured-secret";

    fn configured(name: &str, key: &str) -> AuthConfig {
        AuthConfig {
            api_keys: vec![ConfiguredKey {
                name: name.to_string(),
                key: key.to_string(),
                namespaces: Vec::new(),
                admin: false,
                roles: Vec::new(),
            }],
            jwt: None,
            exempt_paths: vec![],
        }
    }

    fn bearer(token: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
        headers
    }

    async fn who(auth: &AuthState, token: &str) -> Option<String> {
        auth.authenticate(&bearer(token), "http", "/", None)
            .await
            .ok()
            .map(|ctx| ctx.principal)
    }

    #[tokio::test]
    async fn a_key_change_outlives_the_process() {
        let dir = tempfile::tempdir().unwrap();
        let config = configured("leaked", SECRET);
        let open = |config: &AuthConfig| AuthState::open(config, false, Some(dir.path())).unwrap();

        let auth = open(&config);
        let grant = KeyGrant {
            namespaces: vec!["tenant-a".into()],
            admin: false,
            roles: vec!["writer".into()],
        };
        let raw = auth.create_key("minted", None, grant.clone()).unwrap();
        // Beside a configured key, and as often as it is used.
        for _ in 0..20 {
            assert_eq!(who(&auth, &raw).await.as_deref(), Some("minted"));
        }
        assert!(matches!(
            auth.create_key("minted", None, KeyGrant::default()),
            Err(AuthError::KeyExists(_))
        ));
        assert!(auth.revoke("leaked").unwrap());
        assert!(!auth.revoke("leaked").unwrap());

        let auth = open(&config);
        assert_eq!(who(&auth, SECRET).await, None, "a revoked key came back");
        assert_eq!(who(&auth, &raw).await.as_deref(), Some("minted"));
        assert_eq!(
            auth.authenticator.keys.read().get("minted").unwrap().grant,
            grant
        );
        assert!(auth.revoke("minted").unwrap());
        assert_eq!(who(&open(&config), &raw).await, None);

        // The remedy for a leaked key: a new secret under the same name.
        let auth = open(&configured("leaked", "another-configured-secret"));
        assert_eq!(
            who(&auth, "another-configured-secret").await.as_deref(),
            Some("leaked")
        );
    }

    #[test]
    fn an_unreadable_record_is_not_an_empty_one() {
        let dir = tempfile::tempdir().unwrap();
        for content in ["", "{", r#"{"created": [], "revoked": ["a-name"]}"#] {
            std::fs::write(KeyRecord::path(dir.path()), content).unwrap();
            let opened = AuthState::open(&configured("k", SECRET), false, Some(dir.path()));
            assert!(opened.is_err(), "{content:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn the_record_is_its_owners_alone() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let auth = AuthState::open(&configured("k", SECRET), false, Some(dir.path())).unwrap();
        auth.create_key("minted", None, KeyGrant::default())
            .unwrap();
        let mode = std::fs::metadata(KeyRecord::path(dir.path()))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[tokio::test]
    async fn a_configured_key_is_a_secret_or_its_hash_and_nothing_weaker() {
        let hash = String::from(KeyHash::of(SECRET));
        let auth = AuthState::from_config(&configured("k", &hash)).unwrap();
        assert_eq!(who(&auth, SECRET).await.as_deref(), Some("k"));
        assert_eq!(who(&auth, &hash).await, None, "the hash is not the key");

        for bad in [
            "",
            "short",
            "sha256:abc",
            "$CHRONIX_TEST_NO_SUCH_VARIABLE",
            "$argon2id$v=19$m=19456,t=2,p=1$c2FsdA$aGFzaA",
        ] {
            assert!(
                AuthState::from_config(&configured("k", bad)).is_err(),
                "{bad}"
            );
        }
    }

    #[tokio::test]
    async fn a_token_works_beside_the_keys() {
        let secret = "test-jwt-secret-256-bits-long!!!!";
        let config = AuthConfig {
            jwt: Some(JwtAuthConfig {
                secret: Some(secret.to_string()),
                ..Default::default()
            }),
            ..configured("k", SECRET)
        };
        let auth = AuthState::from_config(&config).unwrap();
        let token = jsonwebtoken::encode(
            &jsonwebtoken::Header::default(),
            &serde_json::json!({"sub": "user@example.com", "exp": 32_503_680_000_u64}),
            &jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()),
        )
        .unwrap();
        assert_eq!(
            who(&auth, &token).await.as_deref(),
            Some("user@example.com")
        );
        assert_eq!(who(&auth, SECRET).await.as_deref(), Some("k"));
    }

    #[tokio::test]
    async fn a_grpc_service_is_behind_the_same_gate() {
        #[derive(Clone)]
        struct Whoami;
        impl tower::Service<Request<()>> for Whoami {
            type Response = Response<tonic::body::Body>;
            type Error = std::convert::Infallible;
            type Future = std::future::Ready<Result<Self::Response, Self::Error>>;
            fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }
            fn call(&mut self, req: Request<()>) -> Self::Future {
                let ctx = req.extensions().get::<AuthContext>().unwrap();
                let mut response = Response::new(tonic::body::Body::empty());
                response
                    .headers_mut()
                    .insert("who", ctx.principal.parse().unwrap());
                std::future::ready(Ok(response))
            }
        }
        async fn call(service: &GrpcAuth<Whoami>, headers: HeaderMap) -> HeaderMap {
            let mut req = Request::new(());
            *req.headers_mut() = headers;
            let response = tower::Service::call(&mut service.clone(), req)
                .await
                .unwrap();
            response.headers().clone()
        }

        let auth = AuthState::from_config(&configured("k", SECRET)).unwrap();
        let audit = Arc::new(AuditLogger::new());
        let service = AuthState::grpc(Some(auth.clone()), Whoami, "grpc", Some(audit.clone()));

        assert_eq!(call(&service, bearer(SECRET)).await["who"], "k");
        let raw = auth
            .create_key("minted", None, KeyGrant::default())
            .unwrap();
        assert_eq!(call(&service, bearer(&raw)).await["who"], "minted");

        auth.revoke("k").unwrap();
        let before = audit.next_sequence();
        let unauthenticated = (tonic::Code::Unauthenticated as i32).to_string();
        for headers in [bearer(SECRET), HeaderMap::new()] {
            assert_eq!(
                call(&service, headers).await["grpc-status"],
                *unauthenticated
            );
        }
        assert_eq!(audit.next_sequence(), before + 2);
    }

    /// A database, with the temporary directory that owns it — returned, so the
    /// caller's scope removes it.
    fn make_test_db() -> (tempfile::TempDir, std::sync::Arc<chronix::prelude::Chronix>) {
        let dir = tempfile::tempdir().unwrap();
        let config = chronix::prelude::ChronixConfig::builder()
            .data_dir(dir.path())
            .build()
            .unwrap();
        let db = std::sync::Arc::new(chronix::prelude::Chronix::open(config).unwrap());
        (dir, db)
    }

    #[test]
    fn a_capability_is_required_even_without_an_engine() {
        // No policy engine is the default deployment; the administrative capability
        // lives on the credential, so an ordinary key still cannot restore.
        let (_dir, db) = make_test_db();
        let sql_contexts = crate::namespace::SqlContexts::new(db.clone());
        let state = crate::http::SharedState {
            db,
            start_time: std::time::Instant::now(),
            connector_manager: None,
            sql_contexts,
            auth_state: None,
            namespace_registry: Arc::new(chronix_security::tenant::NamespaceRegistry::new()),
            authz_engine: None,
            audit_logger: None,
            namespace_rate_limiter: crate::rate_limit::NamespaceRateLimiter::new(),
            namespace_ingest_limiter: crate::rate_limit::NamespaceIngestLimiter::new(),
            sql_plan_cache: parking_lot::Mutex::new(std::collections::HashMap::new()),
            config: crate::config::ServerConfig::default(),
            write_dedup_cache: None,
            pipeline: None,
            openapi_json: std::sync::OnceLock::new(),
            query_slots: Default::default(),
            write_timeout: std::time::Duration::ZERO,
        };
        let ctx = AuthContext {
            principal: "user1".to_string(),
            method: chronix_security::auth::AuthMethod::ApiKey,
            namespaces: Vec::new(),
            admin: false,
            roles: Vec::new(),
        };
        let (status, _) = super::require_capability(
            &state,
            Some(&ctx),
            chronix_security::authz::ChronixAction::ManageKeys,
        )
        .expect_err("an ordinary key must not be an administrator");
        assert_eq!(status, StatusCode::FORBIDDEN);

        let admin_ctx = AuthContext { admin: true, ..ctx };
        assert!(
            super::require_capability(
                &state,
                Some(&admin_ctx),
                chronix_security::authz::ChronixAction::ManageKeys
            )
            .is_ok(),
            "a key marked admin must still be able to administer"
        );
    }

    #[test]
    fn no_credential_and_no_auth_configured_is_open() {
        // With no auth context, require_capability permits (open mode).
        let (_dir, db) = make_test_db();
        let sql_contexts = crate::namespace::SqlContexts::new(db.clone());
        let state = crate::http::SharedState {
            db,
            start_time: std::time::Instant::now(),
            connector_manager: None,
            sql_contexts,
            auth_state: None,
            namespace_registry: Arc::new(chronix_security::tenant::NamespaceRegistry::new()),
            authz_engine: None,
            audit_logger: None,
            namespace_rate_limiter: crate::rate_limit::NamespaceRateLimiter::new(),
            namespace_ingest_limiter: crate::rate_limit::NamespaceIngestLimiter::new(),
            sql_plan_cache: parking_lot::Mutex::new(std::collections::HashMap::new()),
            config: crate::config::ServerConfig::default(),
            write_dedup_cache: None,
            pipeline: None,
            openapi_json: std::sync::OnceLock::new(),
            query_slots: Default::default(),
            write_timeout: std::time::Duration::ZERO,
        };
        assert!(
            super::require_capability(
                &state,
                None,
                chronix_security::authz::ChronixAction::ManageKeys
            )
            .is_ok()
        );
    }

    #[test]
    fn an_engine_cannot_widen_what_the_credential_carries() {
        // When authz engine is configured with no policies (default-deny),
        // non-admin users are rejected.
        let (_dir, db) = make_test_db();
        let sql_contexts = crate::namespace::SqlContexts::new(db.clone());
        let engine = chronix_security::authz::AuthzEngine::new();
        let state = crate::http::SharedState {
            db,
            start_time: std::time::Instant::now(),
            connector_manager: None,
            sql_contexts,
            auth_state: None,
            namespace_registry: Arc::new(chronix_security::tenant::NamespaceRegistry::new()),
            authz_engine: Some(std::sync::Arc::new(engine)),
            audit_logger: None,
            namespace_rate_limiter: crate::rate_limit::NamespaceRateLimiter::new(),
            namespace_ingest_limiter: crate::rate_limit::NamespaceIngestLimiter::new(),
            sql_plan_cache: parking_lot::Mutex::new(std::collections::HashMap::new()),
            config: crate::config::ServerConfig::default(),
            write_dedup_cache: None,
            pipeline: None,
            openapi_json: std::sync::OnceLock::new(),
            query_slots: Default::default(),
            write_timeout: std::time::Duration::ZERO,
        };
        let ctx = AuthContext {
            principal: "user1".to_string(),
            method: chronix_security::auth::AuthMethod::ApiKey,
            namespaces: Vec::new(),
            admin: false,
            roles: Vec::new(),
        };
        let result = super::require_capability(
            &state,
            Some(&ctx),
            chronix_security::authz::ChronixAction::ManageKeys,
        );
        assert!(result.is_err());
        let (status, _msg) = result.unwrap_err();
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
}
