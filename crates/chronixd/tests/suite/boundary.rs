//! What a caller meets at the server's edge, over HTTP and gRPC alike: who is
//! recorded as having done it, what a body with an unknown field does, and
//! what deleting a namespace takes with it.

use std::sync::Arc;
use std::time::Duration;

use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tempfile::TempDir;

use chronix::Chronix;
use chronix::prelude::*;
use chronix_security::audit::{
    AuditAction, AuditDecision, AuditEvent, AuditLogger, AuditSink, MemorySink,
};
use chronixd::config::{ApiKeyEntry, AuthConfig, ServerConfig, ServerSettings};
use chronixd::grpc::ChronixGrpcService;
use chronixd::http::{AppState, SharedState};
use chronixd::proto;
use chronixd::proto::chronix_service_client::ChronixServiceClient;
use chronixd::proto::chronix_service_server::ChronixServiceServer;

const TS: i64 = 1_700_000_000_000_000_000;

struct Shared(Arc<MemorySink>);

impl AuditSink for Shared {
    fn emit(&self, event: &AuditEvent) -> Result<(), chronix_security::audit::error::AuditError> {
        self.0.emit(event)
    }
}

/// A server with two tenants, triggers and an audit trail. `operator` may do
/// everything, `reader` holds `tenant-a` and may only read.
struct Server {
    http: String,
    grpc: ChronixServiceClient<tonic::transport::Channel>,
    db: Arc<Chronix>,
    trail: Arc<MemorySink>,
    dir: TempDir,
}

impl Server {
    async fn start() -> Self {
        chronixd::tls::ensure_crypto_provider();
        let dir = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(dir.path().join("data"))
            .build()
            .unwrap();
        let db = Arc::new(Chronix::open(config).unwrap());

        let key = |name: &str, admin, namespaces: &[&str], role: &str| ApiKeyEntry {
            name: name.to_owned(),
            key: format!("{name}-key-for-the-boundary-test"),
            namespaces: namespaces.iter().map(ToString::to_string).collect(),
            admin,
            roles: vec![role.to_owned()],
        };
        let auth = chronixd::auth::AuthState::from_config(&AuthConfig {
            api_keys: vec![
                key("operator", true, &["*"], "operator"),
                key("reader", false, &["tenant-a"], "reader"),
            ],
            jwt: None,
            exempt_paths: Vec::new(),
        })
        .unwrap();
        let policies = chronix_security::authz::AuthzEngine::new();
        policies
            .load_policies(
                r#"permit(principal in Chronix::Role::"operator", action, resource);
                   permit(principal in Chronix::Role::"reader",
                          action == Chronix::Action::"Read", resource);"#,
            )
            .unwrap();
        let trail = Arc::new(MemorySink::new(1_000));
        let logger = Arc::new(AuditLogger::new());
        logger.add_sink(Box::new(Shared(Arc::clone(&trail))));

        let gate = crate::tenant_gate(chronixd::rate_limit::NamespaceRateLimiter::new());
        let state: AppState = Arc::new(SharedState {
            db: db.clone(),
            start_time: std::time::Instant::now(),
            connector_manager: None,
            sql_contexts: chronixd::namespace::SqlContexts::new(db.clone()),
            auth_state: Some(auth.clone()),
            namespace_registry: Arc::clone(&gate.registry),
            authz_engine: Some(Arc::new(policies)),
            audit_logger: Some(Arc::clone(&logger)),
            config: ServerConfig {
                server: ServerSettings {
                    multi_tenancy: true,
                    ..Default::default()
                },
                ..Default::default()
            },
            namespace_rate_limiter: gate.requests.clone(),
            namespace_ingest_limiter: chronixd::rate_limit::NamespaceIngestLimiter::new(),
            sql_plan_cache: parking_lot::Mutex::new(std::collections::HashMap::new()),
            write_dedup_cache: None,
            write_timeout: Duration::ZERO,
            pipeline: Some(Arc::new(chronix::Pipeline::with_config(
                chronix::PipelineConfig::default(),
            ))),
            openapi_json: std::sync::OnceLock::new(),
            query_slots: Default::default(),
        });
        let gate = chronixd::namespace::Gate {
            authz: state.authz_engine.clone(),
            audit: Some(Arc::clone(&logger)),
            ..gate
        };

        let metrics = chronixd::server::prometheus_builder()
            .unwrap()
            .build_recorder()
            .handle();
        let router = chronixd::server::build_router(
            state,
            "/metrics",
            metrics,
            10 * 1024 * 1024,
            Some(auth.clone()),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

        let service = chronixd::auth::AuthState::grpc(
            Some(auth),
            ChronixServiceServer::new(
                ChronixGrpcService::new(db.clone(), std::time::Instant::now()).with_gate(gate),
            ),
            "grpc",
            Some(logger),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc = format!("http://{}", listener.local_addr().unwrap());
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let grpc = ChronixServiceClient::connect(grpc).await.unwrap();
        Self {
            http,
            grpc,
            db,
            trail,
            dir,
        }
    }

    /// Send `body` as `who`, in `tenant-a`.
    async fn send(
        &self,
        who: &str,
        method: Method,
        path: &str,
        body: Value,
    ) -> (StatusCode, Value) {
        let request = reqwest::Client::new()
            .request(method, format!("{}{path}", self.http))
            .bearer_auth(format!("{who}-key-for-the-boundary-test"))
            .header("X-Namespace", "tenant-a")
            .json(&body);
        let answer = request.send().await.unwrap();
        let status = answer.status();
        let text = answer.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or(Value::Null))
    }

    async fn write(&self) {
        let point = json!({ "measurement": "cpu", "fields": { "v": 1.0 }, "timestamp": TS });
        let (status, _) = self
            .send("operator", Method::POST, "/api/v1/write", point)
            .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }

    /// The events of `action` since the last call, as (principal, decision).
    fn recorded(&self, seen: &mut usize, action: &AuditAction) -> Vec<(String, AuditDecision)> {
        let events = self.trail.events();
        let new = events[*seen..].iter().filter(|e| e.action == *action);
        let new = new.map(|e| (e.principal.clone(), e.decision)).collect();
        *seen = events.len();
        new
    }
}

fn rpc<T>(who: &str, message: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    let token = format!("Bearer {who}-key-for-the-boundary-test");
    let metadata = request.metadata_mut();
    metadata.insert("authorization", token.parse().unwrap());
    metadata.insert("x-namespace", "tenant-a".parse().unwrap());
    request
}

#[tokio::test(flavor = "multi_thread")]
async fn the_trail_names_who_deleted_and_who_was_refused() {
    let mut server = Server::start().await;
    let mut seen = 0;
    let allowed = vec![("operator".to_owned(), AuditDecision::Allow)];
    let refused = vec![("reader".to_owned(), AuditDecision::Deny)];
    let body = json!({ "measurement": "cpu" });
    server.write().await;

    let (status, _) = server
        .send("reader", Method::POST, "/api/v1/delete", body.clone())
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(server.recorded(&mut seen, &AuditAction::Delete), refused);
    let (status, _) = server
        .send("operator", Method::POST, "/api/v1/delete", body)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(server.recorded(&mut seen, &AuditAction::Delete), allowed);

    let delete = || proto::DeleteRequest {
        measurement: "cpu".into(),
        ..Default::default()
    };
    let answer = server.grpc.delete(rpc("reader", delete())).await;
    assert_eq!(answer.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(server.recorded(&mut seen, &AuditAction::Delete), refused);
    server.grpc.delete(rpc("operator", delete())).await.unwrap();
    assert_eq!(server.recorded(&mut seen, &AuditAction::Delete), allowed);
    let drop = proto::DropMeasurementRequest {
        measurement: "cpu".into(),
    };
    server
        .grpc
        .drop_measurement(rpc("operator", drop))
        .await
        .unwrap();
    assert_eq!(server.recorded(&mut seen, &AuditAction::Delete), allowed);

    let path = "/api/v1/namespaces/tenant-b";
    let (status, _) = server
        .send("operator", Method::DELETE, path, Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        server.recorded(&mut seen, &AuditAction::NamespaceDelete),
        allowed
    );
}

/// A misspelt field of an administrative request is an error. Ignored, it
/// would mint a key without the limit its author meant to give it.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_field_is_refused_and_changes_nothing() {
    let server = Server::start().await;
    server.write().await;
    for (path, body) in [
        (
            "/api/v1/admin/auth/keys",
            json!({ "name": "k", "namespaces": ["tenant-a"], "expires": 1 }),
        ),
        (
            "/api/v1/measurements/cpu/schema/fields",
            json!({ "name": "added", "type": "float64", "scal": 2 }),
        ),
        (
            "/api/v1/admin/backup",
            json!({ "target_dir": "b", "target": "c" }),
        ),
        (
            "/api/v1/admin/restore",
            json!({ "backup_dir": "b", "target_dir": "c", "until": 1 }),
        ),
    ] {
        let (status, answer) = server.send("operator", Method::POST, path, body).await;
        assert!(status.is_client_error(), "{path}: {status} {answer}");
        let text = answer.to_string();
        assert!(text.contains("unknown field"), "{path}: {text}");
    }
    let keys = "/api/v1/admin/auth/keys";
    let (_, keys) = server
        .send("operator", Method::GET, keys, Value::Null)
        .await;
    assert!(
        !keys["keys"].as_array().unwrap().contains(&json!("k")),
        "{keys}"
    );
    let schema = server.db.schema("cpu").unwrap();
    assert!(schema.columns().iter().all(|c| c.name != "added"));
    let mut entries = std::fs::read_dir(server.dir.path()).unwrap();
    assert!(entries.all(|e| e.unwrap().file_name() == "data"));
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_namespace_takes_its_triggers_and_needs_all_its_data() {
    let server = Server::start().await;
    let send = |method, path: &'static str, body| server.send("operator", method, path, body);
    server.write().await;
    server.db.flush().unwrap();
    let create = json!({ "query": "CREATE TRIGGER hot ON cpu WHEN v > 90" });
    let (status, answer) = send(Method::POST, "/api/v1/triggers", create).await;
    assert!(status.is_success(), "{answer}");
    let (_, listed) = send(Method::GET, "/api/v1/triggers", Value::Null).await;
    assert_eq!(listed["triggers"].as_array().unwrap().len(), 1, "{listed}");

    // A segment that cannot be read may hold rows of the namespace.
    let segments = server.dir.path().join("data").join("segments");
    let segment = files(&segments)
        .into_iter()
        .find(|p| p.extension().is_some_and(|e| e == "csx"))
        .unwrap();
    let whole = std::fs::read(&segment).unwrap();
    std::fs::write(&segment, &whole[..whole.len() / 2]).unwrap();
    let namespace = "/api/v1/namespaces/tenant-a";
    let (status, answer) = send(Method::DELETE, namespace, Value::Null).await;
    assert!(status.is_server_error(), "{status} {answer}");
    let (status, _) = send(Method::GET, namespace, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "the namespace must still be there");

    std::fs::write(&segment, whole).unwrap();
    let (status, answer) = send(Method::DELETE, namespace, Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let again = json!({ "name": "tenant-a" });
    let (status, _) = send(Method::POST, "/api/v1/namespaces", again).await;
    assert_eq!(status, StatusCode::CREATED);
    let (_, listed) = send(Method::GET, "/api/v1/triggers", Value::Null).await;
    assert_eq!(listed["triggers"], json!([]));
    let query = json!({ "measurement": "cpu" });
    let (status, _) = send(Method::POST, "/api/v1/chronix/query", query).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

fn files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else {
            found.push(path);
        }
    }
    found
}
