//! Ingestion connector lifecycle framework.
//!
//! Provides the [`IngestionConnector`] trait for implementing pluggable
//! data sources (e.g., Kafka, MQTT) and the [`ConnectorManager`] that
//! orchestrates their lifecycle (start, stop, status).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use tracing::{info, warn};

use crate::error::ServerError;

pub(crate) mod pump;

// ── Connector trait ────────────────────────────────────────────────────

/// Status of an ingestion connector.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConnectorStatus {
    /// Not yet started.
    Stopped,
    /// Running and consuming data.
    Running,
    /// Connected but temporarily not receiving data.
    Idle,
    /// Reconnecting after a failure.
    Reconnecting,
    /// The last attempt failed; the connector keeps retrying.
    Failed(String),
}

/// Runtime statistics for a connector.
///
/// `lag` is an `Option` because it is not a signal every source has: Kafka
/// has a broker-side high watermark to be behind, MQTT does not. It reported
/// `0` on both — a hard-coded zero on every implementation, published on
/// `/api/v1/connectors` and documented as "consumer lag", so a connector that
/// had fallen an hour behind read as perfectly caught up. `None` says "this
/// source has no such measure"; `Some(0)` says "caught up", and only one of
/// those is a claim.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConnectorMetrics {
    /// Total messages consumed / received.
    pub messages_total: u64,
    /// Total points ingested into the database.
    pub points_total: u64,
    /// Messages that could not be parsed.
    pub decode_errors: u64,
    /// Points the database will never accept: a field of another type, a
    /// timestamp in the future, a series beyond the cardinality limit.
    pub points_refused: u64,
    /// Messages behind the source's newest offset, where the source has one.
    ///
    /// `None` for a source with no such measure — MQTT, which pushes.
    pub lag: Option<u64>,
    /// Points per second since the connector started.
    pub throughput: f64,
}

/// How far behind its source a connector is on one partition it reads.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PartitionLag {
    /// The topic.
    pub topic: String,
    /// The partition's number in the topic.
    pub partition: i32,
    /// Messages between the connector and the newest one.
    pub lag: u64,
    /// The broker has not said for a while where its newest message is, so
    /// `lag` may be too small.
    pub stale: bool,
}

/// Points per second since `started_at`.
///
/// Cumulative rather than windowed, which is what "since it started" means and
/// what an operator asking "is this connector doing anything" needs. A
/// windowed rate belongs in Prometheus, over `chronix_connector_points_total`.
#[must_use]
pub fn throughput(points_total: u64, started_at: std::time::Instant) -> f64 {
    let secs = started_at.elapsed().as_secs_f64();
    if secs <= 0.0 {
        return 0.0;
    }
    points_total as f64 / secs
}

/// Information about a running connector, returned by the status API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorInfo {
    /// Connector name / ID (e.g., "kafka-main", "mqtt-sensors").
    pub name: String,
    /// Connector type (e.g., "kafka", "mqtt").
    pub connector_type: String,
    /// Current status.
    pub status: ConnectorStatus,
    /// Runtime metrics.
    pub metrics: ConnectorMetrics,
}

/// Trait for pluggable ingestion connectors.
///
/// Connectors consume data from external sources (Kafka topics, MQTT
/// brokers, etc.) and write it into the Chronix database. The
/// [`ConnectorManager`] calls lifecycle methods in the correct order.
///
/// # Implementation notes
///
/// - `start()` should spawn background tasks and return immediately.
/// - `stop()` should drain in-flight data and shut down cleanly.
/// - All methods are async and can fail with [`ServerError`].
#[async_trait::async_trait]
pub trait IngestionConnector: Send + Sync {
    /// Unique name identifying this connector instance.
    fn name(&self) -> &str;

    /// Type identifier (e.g., "kafka", "mqtt").
    fn connector_type(&self) -> &str;

    /// Start the connector. Should spawn background tasks that consume
    /// data and write to the provided database.
    async fn start(&self) -> Result<(), ServerError>;

    /// Gracefully stop the connector. Drain in-flight data, commit
    /// offsets, and release resources.
    async fn stop(&self) -> Result<(), ServerError>;

    /// Current operational status.
    async fn status(&self) -> ConnectorStatus;

    /// Runtime metrics snapshot.
    async fn metrics(&self) -> ConnectorMetrics;

    /// How far behind the connector is on each partition it holds right now.
    /// Empty for a source without partitions.
    fn partition_lag(&self) -> Vec<PartitionLag> {
        Vec::new()
    }

    /// Whether this connector is ingesting, or could be at any moment —
    /// `Running | Idle`. A connector with nothing to read is working; one
    /// that cannot reach its broker is not.
    ///
    /// This does **not** gate `/ready`, which asks only whether the database
    /// is writable: a connector that cannot reach its broker does not stop
    /// this node answering queries. Surfaced on `/api/v1/connectors` and as
    /// the `chronix_connector_up` gauge, which is what an alert watches.
    async fn is_healthy(&self) -> bool {
        matches!(
            self.status().await,
            ConnectorStatus::Running | ConnectorStatus::Idle
        )
    }
}

// ── Connector manager ──────────────────────────────────────────────────

/// Starts, stops and reports on the registered connectors.
#[derive(Default)]
pub struct ConnectorManager {
    connectors: RwLock<Vec<Arc<dyn IngestionConnector>>>,
}

impl ConnectorManager {
    /// Create a manager with no connectors.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a connector. Does **not** start it.
    pub async fn register(&self, connector: Arc<dyn IngestionConnector>) {
        let mut connectors = self.connectors.write().await;
        info!(
            name = connector.name(),
            kind = connector.connector_type(),
            "connector registered"
        );
        connectors.push(connector);
    }

    /// Start all registered connectors.
    ///
    /// Starting only checks the configuration and spawns a task; reaching the
    /// broker, and retrying that, is the task's work. An error is therefore a
    /// configuration that cannot work.
    ///
    /// # Errors
    ///
    /// The first refusal, once every connector has been started. The caller
    /// is expected to shut the manager down.
    pub async fn start_all(&self) -> Result<(), ServerError> {
        let mut result = Ok(());
        for c in self.connectors.read().await.iter() {
            info!(name = c.name(), "starting connector");
            if let Err(e) = c.start().await {
                warn!(name = c.name(), %e, "failed to start connector");
                result = result.and(Err(e));
            }
        }
        result
    }

    /// Gracefully stop all connectors.
    pub async fn stop_all(&self) {
        let connectors = self.connectors.read().await;
        for c in connectors.iter() {
            info!(name = c.name(), "stopping connector");
            if let Err(e) = c.stop().await {
                warn!(name = c.name(), %e, "error stopping connector");
            }
        }
    }

    /// Get status of all connectors for the REST API.
    pub async fn list_connectors(&self) -> Vec<ConnectorInfo> {
        let connectors = self.connectors.read().await;
        let mut infos = Vec::with_capacity(connectors.len());
        for c in connectors.iter() {
            infos.push(ConnectorInfo {
                name: c.name().to_string(),
                connector_type: c.connector_type().to_string(),
                status: c.status().await,
                metrics: c.metrics().await,
            });
        }
        infos
    }

    /// Publish each connector's health as `chronix_connector_up`.
    ///
    /// Called from the metrics scrape, like the engine's `statistics()`: a
    /// gauge nobody writes reads as "no data", which Prometheus renders
    /// identically to a quiet one. One gauge per connector rather than a
    /// rollup, so an alert can say *which* one is down.
    pub async fn refresh_gauges(&self) {
        let connectors = self.connectors.read().await;
        for c in connectors.iter() {
            let up = f64::from(u8::from(c.is_healthy().await));
            metrics::gauge!(
                "chronix_connector_up",
                "connector" => c.name().to_string(),
                "type" => c.connector_type().to_string(),
            )
            .set(up);
        }
    }

    /// The per-partition gauges, as Prometheus text.
    ///
    /// Written here and not through the recorder, which keeps a gauge for ever:
    /// a partition that moved to another consumer would stay at its last value.
    pub async fn render_partition_lag(&self) -> String {
        use std::fmt::Write;
        let mut lag = String::new();
        let mut stale = String::new();
        for connector in self.connectors.read().await.iter() {
            let name = escape_label(connector.name());
            for p in connector.partition_lag() {
                let labels = format!(
                    "{{connector=\"{name}\",topic=\"{}\",partition=\"{}\"}}",
                    escape_label(&p.topic),
                    p.partition
                );
                let _ = writeln!(lag, "{LAG}{labels} {}", p.lag);
                let _ = writeln!(stale, "{LAG_STALE}{labels} {}", u8::from(p.stale));
            }
        }
        if lag.is_empty() {
            return lag;
        }
        format!("# TYPE {LAG} gauge\n{lag}# TYPE {LAG_STALE} gauge\n{stale}")
    }

    /// Number of registered connectors.
    pub async fn count(&self) -> usize {
        self.connectors.read().await.len()
    }
}

const LAG: &str = "chronix_kafka_consumer_lag";
const LAG_STALE: &str = "chronix_kafka_consumer_lag_stale";

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

// ── Connector configuration ───────────────────────────────────────────

/// Payload deserialization format for ingestion connectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectorFormat {
    /// InfluxDB line protocol.
    LineProtocol,
    /// JSON payload.
    Json,
}

/// Kafka consumer connector configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaConfig {
    /// Namespace ingested points are written to.
    ///
    /// Only meaningful with `multi_tenancy = true`; a connector has no
    /// request to carry a header, so its namespace is part of its
    /// configuration. Defaults to `"default"`.
    #[serde(default = "default_connector_namespace")]
    pub namespace: String,
    /// Comma-separated broker addresses.
    pub brokers: String,
    /// Consumer group ID.
    pub group_id: String,
    /// Topics to consume.
    pub topics: Vec<String>,
    /// Deserialization format.
    #[serde(default = "default_kafka_format")]
    pub format: ConnectorFormat,
    /// Auto offset reset: "earliest" or "latest".
    #[serde(default = "default_auto_offset_reset")]
    pub auto_offset_reset: String,
    /// Topic-to-measurement mapping (optional override).
    #[serde(default)]
    pub topic_measurement_map: HashMap<String, String>,
    /// SASL mechanism: "PLAIN", "SCRAM-SHA-256", or "SCRAM-SHA-512".
    #[serde(default)]
    pub sasl_mechanism: Option<String>,
    /// SASL username.
    #[serde(default)]
    pub sasl_username: Option<String>,
    /// SASL password.
    #[serde(default)]
    pub sasl_password: Option<String>,
    /// Security protocol: "PLAINTEXT", "SSL", "SASL_PLAINTEXT", or "SASL_SSL".
    #[serde(default)]
    pub security_protocol: Option<String>,
    /// PEM CA bundle used to verify the broker under `SSL` / `SASL_SSL`.
    /// Defaults to the bundled WebPKI roots. An explicit bundle replaces them.
    #[serde(default)]
    pub ca_cert: Option<String>,
    /// JSON file with `username` and `password`, read at connector startup.
    #[serde(default)]
    pub credential_file: Option<String>,
}

/// MQTT subscriber connector configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MqttConfig {
    /// Namespace ingested points are written to.
    ///
    /// Only meaningful with `multi_tenancy = true`; a connector has no
    /// request to carry a header, so its namespace is part of its
    /// configuration. Defaults to `"default"`.
    #[serde(default = "default_connector_namespace")]
    pub namespace: String,
    /// Broker hostname or IP.
    pub broker: String,
    /// Broker port (default: 8883 with TLS, otherwise 1883).
    #[serde(default)]
    pub port: Option<u16>,
    /// Client ID.
    pub client_id: String,
    /// Topics to subscribe to (supports wildcards).
    pub topics: Vec<String>,
    /// QoS level: 0, 1, or 2.
    #[serde(default = "default_mqtt_qos")]
    pub qos: u8,
    /// Payload format.
    #[serde(default = "default_mqtt_format")]
    pub format: ConnectorFormat,
    /// Connect with TLS. Setting any certificate below implies it.
    #[serde(default)]
    pub tls: bool,
    /// PEM CA bundle used to verify the broker, instead of the operating
    /// system's trust store.
    #[serde(default)]
    pub ca_cert: Option<PathBuf>,
    /// PEM client certificate, for a broker that asks for one.
    #[serde(default)]
    pub client_cert: Option<PathBuf>,
    /// PEM private key of `client_cert`.
    #[serde(default)]
    pub client_key: Option<PathBuf>,
    /// MQTT username for broker authentication.
    #[serde(default)]
    pub username: Option<String>,
    /// MQTT password for broker authentication.
    #[serde(default)]
    pub password: Option<String>,
    /// JSON file with `username` and `password`, read at connector startup.
    #[serde(default)]
    pub credential_file: Option<String>,
    /// Explicit topic → measurement name mapping.
    ///
    /// A topic that is not in it uses its last segment, which is the same for
    /// `sensors/a/temperature` and `sensors/b/temperature`.
    #[serde(default)]
    pub topic_measurement_map: HashMap<String, String>,
}

/// Connectors write to the default namespace unless configured otherwise.
fn default_connector_namespace() -> String {
    crate::namespace::DEFAULT_NAMESPACE.to_string()
}

fn default_kafka_format() -> ConnectorFormat {
    ConnectorFormat::LineProtocol
}

fn default_auto_offset_reset() -> String {
    "latest".to_string()
}

fn default_mqtt_qos() -> u8 {
    1
}

fn default_mqtt_format() -> ConnectorFormat {
    ConnectorFormat::Json
}

/// Credentials loaded from a JSON credential file.
///
/// The credential file must contain `{"username": "...", "password": "..."}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorCredentials {
    /// Authentication username.
    pub username: String,
    /// Authentication password / secret.
    pub password: String,
}

impl ConnectorCredentials {
    /// Loads credentials from a JSON file on disk.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be read or parsed.
    pub fn load_from_file(path: &str) -> Result<Self, ServerError> {
        let content = std::fs::read_to_string(path).map_err(|e| {
            ServerError::Internal(format!("failed to read credential file {path}: {e}"))
        })?;
        serde_json::from_str(&content).map_err(|e| {
            ServerError::Internal(format!("failed to parse credential file {path}: {e}"))
        })
    }
}

impl KafkaConfig {
    /// Returns the effective SASL credentials, preferring `credential_file`
    /// over inline `sasl_username`/`sasl_password`.
    pub fn effective_credentials(&self) -> Result<Option<(String, String)>, ServerError> {
        if let Some(ref path) = self.credential_file {
            let creds = ConnectorCredentials::load_from_file(path)?;
            return Ok(Some((creds.username, creds.password)));
        }
        both_or_neither(
            &self.sasl_username,
            &self.sasl_password,
            "sasl_username",
            "sasl_password",
        )
    }
}

impl MqttConfig {
    /// Whether the connection is encrypted.
    #[must_use]
    pub fn uses_tls(&self) -> bool {
        self.tls
            || self.ca_cert.is_some()
            || self.client_cert.is_some()
            || self.client_key.is_some()
    }

    /// Returns the effective credentials, preferring `credential_file`
    /// over inline `username`/`password`.
    pub fn effective_credentials(&self) -> Result<Option<(String, String)>, ServerError> {
        if let Some(ref path) = self.credential_file {
            let creds = ConnectorCredentials::load_from_file(path)?;
            return Ok(Some((creds.username, creds.password)));
        }
        both_or_neither(&self.username, &self.password, "username", "password")
    }
}

/// A credential pair, or an error for half of one: connecting without the
/// credentials somebody meant to configure is not a default.
fn both_or_neither(
    user: &Option<String>,
    password: &Option<String>,
    user_key: &str,
    password_key: &str,
) -> Result<Option<(String, String)>, ServerError> {
    match (user, password) {
        (Some(user), Some(password)) => {
            Ok(Some((resolve_secret(user)?, resolve_secret(password)?)))
        }
        (None, None) => Ok(None),
        _ => Err(ServerError::BadRequest(format!(
            "`{user_key}` and `{password_key}` go together"
        ))),
    }
}

/// Resolve a `${VAR}` or `$VAR` reference in a connector credential.
///
/// The published configuration has shown `password = "$CHRONIX_MQTT_PASSWORD"`
/// since connectors existed, and nothing resolved it: the connector
/// authenticated with the literal string `$CHRONIX_MQTT_PASSWORD` and the
/// broker refused it with an error that named nothing. Keeping a broker
/// password out of the config file is the whole reason the syntax is
/// documented, so the syntax now works.
fn resolve_secret(value: &str) -> Result<String, ServerError> {
    crate::config::resolve_env_reference(value).map_err(|var| {
        ServerError::Config(crate::config::ServerConfigError::Invalid(format!(
            "connector credential references ${{{var}}}, which is not set"
        )))
    })
}

// ── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    /// A mock connector for testing the manager lifecycle.
    struct MockConnector {
        name: String,
        started: AtomicBool,
        stopped: AtomicBool,
        messages: AtomicU64,
        partitions: std::sync::Mutex<Vec<PartitionLag>>,
    }

    impl MockConnector {
        fn new(name: &str) -> Self {
            Self {
                name: name.to_string(),
                started: AtomicBool::new(false),
                stopped: AtomicBool::new(false),
                messages: AtomicU64::new(0),
                partitions: std::sync::Mutex::default(),
            }
        }
    }

    #[async_trait::async_trait]
    impl IngestionConnector for MockConnector {
        fn name(&self) -> &str {
            &self.name
        }

        fn connector_type(&self) -> &str {
            "mock"
        }

        fn partition_lag(&self) -> Vec<PartitionLag> {
            self.partitions.lock().unwrap().clone()
        }

        async fn start(&self) -> Result<(), ServerError> {
            self.started.store(true, Ordering::SeqCst);
            Ok(())
        }

        async fn stop(&self) -> Result<(), ServerError> {
            self.stopped.store(true, Ordering::SeqCst);
            Ok(())
        }

        async fn status(&self) -> ConnectorStatus {
            if self.stopped.load(Ordering::SeqCst) {
                ConnectorStatus::Stopped
            } else if self.started.load(Ordering::SeqCst) {
                ConnectorStatus::Running
            } else {
                ConnectorStatus::Stopped
            }
        }

        async fn metrics(&self) -> ConnectorMetrics {
            ConnectorMetrics {
                messages_total: self.messages.load(Ordering::SeqCst),
                points_total: self.messages.load(Ordering::SeqCst),
                ..Default::default()
            }
        }
    }

    #[tokio::test]
    async fn connector_lifecycle_start_stop() {
        let manager = ConnectorManager::new();
        let mock = Arc::new(MockConnector::new("test-connector"));

        // Register
        manager.register(mock.clone()).await;
        assert_eq!(manager.count().await, 1);

        // Start all
        manager.start_all().await.unwrap();
        assert!(mock.started.load(Ordering::SeqCst));

        // Status
        let infos = manager.list_connectors().await;
        assert_eq!(infos.len(), 1);
        assert_eq!(infos[0].name, "test-connector");
        assert_eq!(infos[0].connector_type, "mock");
        assert_eq!(infos[0].status, ConnectorStatus::Running);

        // Health — published as a gauge rather than rolled into a bool.
        manager.refresh_gauges().await;

        // Stop all
        manager.stop_all().await;
        assert!(mock.stopped.load(Ordering::SeqCst));

        let infos = manager.list_connectors().await;
        assert_eq!(infos[0].status, ConnectorStatus::Stopped);
    }

    /// Each partition has its own series, and one that moves to another
    /// consumer takes its series with it.
    #[tokio::test]
    async fn lag_is_shown_for_the_partitions_held_now() {
        let partition = |partition, lag, stale| PartitionLag {
            topic: "meters".into(),
            partition,
            lag,
            stale,
        };
        let manager = ConnectorManager::new();
        let mock = Arc::new(MockConnector::new("plant \"a\""));
        manager.register(Arc::clone(&mock) as _).await;
        assert_eq!(manager.render_partition_lag().await, "");

        *mock.partitions.lock().unwrap() = vec![partition(0, 7, false), partition(1, 90, true)];
        let labels = |p| format!(r#"{{connector="plant \"a\"",topic="meters",partition="{p}"}}"#);
        let text = manager.render_partition_lag().await;
        for line in [
            format!("chronix_kafka_consumer_lag{} 7", labels(0)),
            format!("chronix_kafka_consumer_lag{} 90", labels(1)),
            format!("chronix_kafka_consumer_lag_stale{} 0", labels(0)),
            format!("chronix_kafka_consumer_lag_stale{} 1", labels(1)),
        ] {
            assert!(text.lines().any(|l| l == line), "{line} is not in\n{text}");
        }

        *mock.partitions.lock().unwrap() = vec![partition(1, 90, true)];
        let text = manager.render_partition_lag().await;
        assert!(!text.contains(r#"partition="0""#), "{text}");
    }

    #[tokio::test]
    async fn connector_manager_empty() {
        let manager = ConnectorManager::new();

        assert_eq!(manager.count().await, 0);
        manager.refresh_gauges().await;
        assert!(manager.list_connectors().await.is_empty());

        // start/stop with no connectors should be fine
        manager.start_all().await.unwrap();
        manager.stop_all().await;
    }

    #[tokio::test]
    async fn connector_manager_multiple_connectors() {
        let manager = ConnectorManager::new();

        let c1 = Arc::new(MockConnector::new("kafka-main"));
        let c2 = Arc::new(MockConnector::new("mqtt-sensors"));
        manager.register(c1.clone()).await;
        manager.register(c2.clone()).await;

        assert_eq!(manager.count().await, 2);

        manager.start_all().await.unwrap();
        assert!(c1.started.load(Ordering::SeqCst));
        assert!(c2.started.load(Ordering::SeqCst));

        let infos = manager.list_connectors().await;
        assert_eq!(infos.len(), 2);

        manager.stop_all().await;
        assert!(c1.stopped.load(Ordering::SeqCst));
        assert!(c2.stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn connector_is_healthy_matches_running_and_idle() {
        let mock = MockConnector::new("h");
        // Not started → Stopped → not healthy
        assert!(!mock.is_healthy().await);

        // Started → Running → healthy
        mock.start().await.unwrap();
        assert!(mock.is_healthy().await);

        // Stopped → not healthy
        mock.stop().await.unwrap();
        assert!(!mock.is_healthy().await);
    }

    #[test]
    fn kafka_config_deserialization() {
        let toml_str = r#"
            brokers = "localhost:9092"
            group_id = "chronix-ingest"
            topics = ["metrics", "events"]
            format = "json"
            auto_offset_reset = "earliest"
        "#;

        let cfg: KafkaConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.brokers, "localhost:9092");
        assert_eq!(cfg.group_id, "chronix-ingest");
        assert_eq!(cfg.topics, vec!["metrics", "events"]);
        assert_eq!(cfg.format, ConnectorFormat::Json);
        assert_eq!(cfg.auto_offset_reset, "earliest");
    }

    #[test]
    fn mqtt_config_deserialization() {
        let toml_str = r#"
            broker = "mqtt.example.com"
            port = 8883
            client_id = "chronix-sub"
            topics = ["sensors/#"]
            qos = 1
            ca_cert = "/etc/certs/ca.pem"
        "#;

        let cfg: MqttConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.broker, "mqtt.example.com");
        assert_eq!(cfg.port, Some(8883));
        assert_eq!(cfg.client_id, "chronix-sub");
        assert_eq!(cfg.qos, 1);
        assert_eq!(cfg.ca_cert, Some("/etc/certs/ca.pem".into()));
    }

    #[test]
    fn mqtt_config_defaults() {
        let toml_str = r#"
            broker = "localhost"
            client_id = "test"
            topics = ["t"]
        "#;

        let cfg: MqttConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.port, None);
        assert_eq!(cfg.qos, 1);
        assert_eq!(cfg.format, ConnectorFormat::Json);
        assert!(cfg.ca_cert.is_none());
    }

    #[test]
    fn connector_metrics_default() {
        let m = ConnectorMetrics::default();
        assert_eq!(m.messages_total, 0);
        assert_eq!(m.points_total, 0);
        assert_eq!(m.decode_errors, 0);
        assert_eq!(m.lag, None);
        assert!((m.throughput - 0.0).abs() < f64::EPSILON);
    }

    // ── Credential rotation tests ─────────────────────

    #[test]
    fn kafka_effective_credentials_from_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("creds.json");
        std::fs::write(
            &path,
            r#"{"username":"kafka_user","password":"kafka_pass"}"#,
        )
        .unwrap();

        let config = KafkaConfig {
            namespace: "default".to_string(),
            brokers: "localhost:9092".into(),
            group_id: "grp".into(),
            topics: vec!["test".into()],
            format: ConnectorFormat::LineProtocol,
            auto_offset_reset: "latest".into(),
            topic_measurement_map: Default::default(),
            sasl_mechanism: None,
            sasl_username: Some("inline_user".into()),
            sasl_password: Some("inline_pass".into()),
            security_protocol: None,
            ca_cert: None,
            credential_file: Some(path.to_string_lossy().into_owned()),
        };
        let (user, pass) = config.effective_credentials().unwrap().unwrap();
        assert_eq!(user, "kafka_user", "credential_file should take precedence");
        assert_eq!(pass, "kafka_pass");
    }

    #[test]
    fn kafka_effective_credentials_inline_fallback() {
        let config = KafkaConfig {
            namespace: "default".to_string(),
            brokers: "localhost:9092".into(),
            group_id: "grp".into(),
            topics: vec!["test".into()],
            format: ConnectorFormat::LineProtocol,
            auto_offset_reset: "latest".into(),
            topic_measurement_map: Default::default(),
            sasl_mechanism: None,
            sasl_username: Some("inline_user".into()),
            sasl_password: Some("inline_pass".into()),
            security_protocol: None,
            ca_cert: None,
            credential_file: None,
        };
        let (user, pass) = config.effective_credentials().unwrap().unwrap();
        assert_eq!(user, "inline_user");
        assert_eq!(pass, "inline_pass");
    }

    #[test]
    fn kafka_effective_credentials_none() {
        let config = KafkaConfig {
            namespace: "default".to_string(),
            brokers: "localhost:9092".into(),
            group_id: "grp".into(),
            topics: vec!["test".into()],
            format: ConnectorFormat::LineProtocol,
            auto_offset_reset: "latest".into(),
            topic_measurement_map: Default::default(),
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            security_protocol: None,
            ca_cert: None,
            credential_file: None,
        };
        assert!(config.effective_credentials().unwrap().is_none());
    }

    #[test]
    fn mqtt_effective_credentials_from_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("mqtt_creds.json");
        std::fs::write(&path, r#"{"username":"mqtt_user","password":"mqtt_pass"}"#).unwrap();

        let config = MqttConfig {
            namespace: "default".to_string(),
            broker: "localhost".into(),
            port: None,
            client_id: "test_client".into(),
            topics: vec!["test".into()],
            qos: 0,
            format: ConnectorFormat::LineProtocol,
            tls: false,
            ca_cert: None,
            client_cert: None,
            client_key: None,
            username: Some("inline_user".into()),
            password: Some("inline_pass".into()),
            credential_file: Some(path.to_string_lossy().into_owned()),
            topic_measurement_map: Default::default(),
        };
        let (user, pass) = config.effective_credentials().unwrap().unwrap();
        assert_eq!(user, "mqtt_user", "credential_file should take precedence");
        assert_eq!(pass, "mqtt_pass");
    }

    #[test]
    fn connector_credentials_load_bad_path() {
        let result = ConnectorCredentials::load_from_file("/nonexistent/file.json");
        assert!(result.is_err());
    }
}
