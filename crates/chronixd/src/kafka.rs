//! Ingest Kafka records as InfluxDB line protocol or JSON.
//!
//! Build `chronixd` with the `kafka` feature to enable the Krafka consumer.
//!
//! # Configuration
//!
//! ```toml
//! [kafka]
//! brokers = "localhost:9092"
//! group_id = "chronix-ingest"
//! topics = ["metrics"]
//! format = "line_protocol"        # or "json"
//! auto_offset_reset = "latest"    # or "earliest"
//!
//! # Optional SASL over TLS with a private CA.
//! security_protocol = "SASL_SSL"  # PLAINTEXT | SSL | SASL_PLAINTEXT | SASL_SSL
//! sasl_mechanism = "SCRAM-SHA-512"
//! credential_file = "/run/secrets/kafka.json"
//! ca_cert = "/etc/ssl/private-ca.pem"
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;

use chronix::Chronix;
use chronix::prelude::*;

use crate::connector::pump::Pump;
use crate::connector::{
    ConnectorMetrics, ConnectorStatus, IngestionConnector, KafkaConfig, PartitionLag,
};
use crate::error::ServerError;
use crate::influx;
use crate::rate_limit::NamespaceIngestLimiter;

/// Kafka consumer connector.
///
/// Polls the configured topics from a background task and writes the parsed
/// points into Chronix.
///
/// # Delivery semantics
///
/// At least once: offsets are committed after the points are durable, and a
/// batch the database cannot take right now is read again. A message that can
/// never be stored is counted, logged and passed over, so it does not hold up
/// the partition behind it.
pub struct KafkaConsumer {
    config: Arc<KafkaConfig>,
    pump: Arc<Pump>,
}

impl KafkaConsumer {
    /// Create a consumer writing to `db`, charged against the server's
    /// per-namespace ingestion limits.
    ///
    /// On a multi-tenant server the points carry the configured namespace.
    #[must_use]
    pub fn new(
        name: &str,
        config: KafkaConfig,
        db: Arc<Chronix>,
        multi_tenancy: bool,
        ingest: NamespaceIngestLimiter,
    ) -> Self {
        let namespace = multi_tenancy.then(|| config.namespace.clone());
        Self {
            config: Arc::new(config),
            pump: Arc::new(Pump::new(name, "kafka", db, namespace, ingest)),
        }
    }

    /// Resolve the measurement name for a given topic.
    pub fn measurement_for_topic(&self, topic: &str) -> String {
        self.config.measurement_for_topic(topic)
    }

    /// Parse a message payload into points.
    ///
    /// # Errors
    ///
    /// Returns an error if the payload is not in the configured format.
    pub fn parse_payload(&self, topic: &str, payload: &[u8]) -> Result<Vec<Point>, ServerError> {
        self.config.parse_payload(topic, payload)
    }
}

impl KafkaConfig {
    fn measurement_for_topic(&self, topic: &str) -> String {
        self.topic_measurement_map
            .get(topic)
            .cloned()
            .unwrap_or_else(|| topic.to_string())
    }

    fn parse_payload(&self, topic: &str, payload: &[u8]) -> Result<Vec<Point>, ServerError> {
        let text = std::str::from_utf8(payload)
            .map_err(|e| ServerError::BadRequest(format!("invalid UTF-8 in Kafka message: {e}")))?;

        match self.format {
            crate::connector::ConnectorFormat::LineProtocol => influx::parse_line_protocol(text)
                .map_err(|e| ServerError::BadRequest(format!("line protocol parse error: {e}"))),
            crate::connector::ConnectorFormat::Json => {
                let measurement = self.measurement_for_topic(topic);
                crate::util::parse_json_point(&measurement, text, BTreeMap::new())
            }
        }
    }
}

// ── Feature-gated consumer loop ────────────────────────────────────────

#[cfg(feature = "kafka")]
mod consumer_impl {
    use super::*;
    use std::time::{Duration, Instant};

    use krafka::Kafka;
    use krafka::auth::{AuthConfig, TlsConfig};
    use krafka::consumer::{AutoOffsetReset, Consumer, TopicPartition};
    use tracing::{info, warn};

    use crate::connector::pump::{Backoff, Cancel};

    /// Consecutive empty polls after which a connected consumer reports
    /// `Idle` rather than `Running`: connected, and nothing arriving.
    const EMPTY_POLLS_BEFORE_IDLE: u32 = 30;

    /// Consecutive empty polls after an error that count as a recovery.
    const EMPTY_POLLS_BEFORE_RECOVERED: u32 = 3;

    /// How long a refusal, such as a missing ACL, is taken to stand. The client
    /// asks again after 30 s at most and reports it again if it still does.
    const REFUSAL_STANDS: Duration = Duration::from_secs(35);

    const POLL_TIMEOUT: Duration = Duration::from_secs(1);

    /// The consumer task: everything it needs, owned.
    pub(super) struct Task {
        config: Arc<KafkaConfig>,
        pump: Arc<Pump>,
        auth: Option<AuthConfig>,
        offset_reset: AutoOffsetReset,
    }

    impl KafkaConfig {
        /// Translate the connector's stringly-typed offset reset.
        fn offset_reset(&self) -> Result<AutoOffsetReset, ServerError> {
            match self.auto_offset_reset.to_ascii_lowercase().as_str() {
                "earliest" => Ok(AutoOffsetReset::Earliest),
                "latest" => Ok(AutoOffsetReset::Latest),
                "none" => Ok(AutoOffsetReset::None),
                other => Err(ServerError::BadRequest(format!(
                    "kafka auto_offset_reset must be earliest, latest or none, got {other:?}"
                ))),
            }
        }

        /// Use the configured CA bundle or the default WebPKI roots.
        fn tls_config(&self) -> TlsConfig {
            match self.ca_cert {
                Some(ref path) => TlsConfig::new().with_ca_cert(path.clone()),
                None => TlsConfig::new(),
            }
        }

        /// Build the client authentication settings and validate credentials.
        fn auth_config(&self) -> Result<Option<AuthConfig>, ServerError> {
            let protocol = self
                .security_protocol
                .as_deref()
                .unwrap_or("PLAINTEXT")
                .to_ascii_uppercase();
            let needs_sasl = matches!(protocol.as_str(), "SASL_PLAINTEXT" | "SASL_SSL");
            let needs_tls = matches!(protocol.as_str(), "SSL" | "SASL_SSL");

            match protocol.as_str() {
                "PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL" => {}
                other => {
                    return Err(ServerError::BadRequest(format!(
                        "kafka security_protocol must be PLAINTEXT, SSL, SASL_PLAINTEXT or \
                         SASL_SSL, got {other:?}"
                    )));
                }
            }

            if !needs_sasl {
                if !needs_tls {
                    return Ok(None);
                }
                return Ok(Some(AuthConfig::ssl(self.tls_config())));
            }

            let (username, password) = self.effective_credentials()?.ok_or_else(|| {
                ServerError::BadRequest(format!(
                    "kafka security_protocol {protocol} needs credentials: set \
                     credential_file, or sasl_username and sasl_password"
                ))
            })?;

            let mechanism = self
                .sasl_mechanism
                .as_deref()
                .unwrap_or("PLAIN")
                .to_ascii_uppercase();
            let auth = match mechanism.as_str() {
                "PLAIN" => {
                    // Krafka validates on connect. Reject malformed credentials at start().
                    if username.is_empty() || username.contains('\0') || password.contains('\0') {
                        return Err(ServerError::BadRequest(
                            "kafka SASL/PLAIN requires a username and NUL-free credentials".into(),
                        ));
                    }
                    AuthConfig::sasl_plain(username, password)
                }
                "SCRAM-SHA-256" => AuthConfig::sasl_scram_sha256(username, password),
                "SCRAM-SHA-512" => AuthConfig::sasl_scram_sha512(username, password),
                other => {
                    return Err(ServerError::BadRequest(format!(
                        "kafka sasl_mechanism must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512, \
                         got {other:?}"
                    )));
                }
            };

            Ok(Some(if needs_tls {
                auth.with_tls(self.tls_config())
            } else {
                auth
            }))
        }
    }

    impl Task {
        /// Validate the settings that need no broker to be wrong.
        pub(super) fn new(config: Arc<KafkaConfig>, pump: Arc<Pump>) -> Result<Self, ServerError> {
            Ok(Self {
                auth: config.auth_config()?,
                offset_reset: config.offset_reset()?,
                config,
                pump,
            })
        }

        async fn connect(&self) -> krafka::Result<Consumer> {
            let mut builder = Kafka::builder(&self.config.brokers)
                .client_id(format!("chronixd-{}", self.pump.name()));
            if let Some(auth) = self.auth.clone() {
                builder = builder.security(auth);
            }
            builder
                .connect()
                .await?
                .consumer(&self.config.group_id)
                .auto_offset_reset(self.offset_reset)
                .enable_auto_commit(false)
                .metrics_push(false)
                .build()
                .await
        }

        /// Consume until asked to stop, building a new consumer whenever the
        /// old one cannot go on.
        pub(super) async fn run(self, mut cancel: Cancel) {
            let mut backoff = Backoff::default();
            loop {
                let connected = tokio::select! {
                    () = cancel.requested() => return,
                    result = self.connect() => result,
                };
                let result = match connected {
                    Ok(consumer) => {
                        let result = self.consume(&consumer, &mut backoff, &mut cancel).await;
                        if let Err(e) = consumer.close().await {
                            warn!(name = %self.pump.name(), %e, "Kafka consumer close failed");
                        }
                        result
                    }
                    Err(e) => Err(e),
                };
                let Err(reason) = result else { return };
                let delay = backoff.failed(&self.pump, &reason.to_string());
                if !cancel.sleep(delay).await {
                    return;
                }
            }
        }

        /// Poll until asked to stop (`Ok`) or the consumer is of no more use.
        async fn consume(
            &self,
            consumer: &Consumer,
            backoff: &mut Backoff,
            cancel: &mut Cancel,
        ) -> krafka::Result<()> {
            consumer.subscribe(&self.config.topics).await?;
            let mut joined = false;
            let mut empty_polls: u32 = 0;
            let mut refused_at: Option<Instant> = None;

            loop {
                let polled = tokio::select! {
                    () = cancel.requested() => return Ok(()),
                    polled = consumer.poll(POLL_TIMEOUT) => polled,
                };
                let records = match polled {
                    Ok(records) => records,
                    // The client keeps consuming what it may read and paces
                    // its own retries of the rest, so no pause here.
                    Err(e) if e.broker_code().is_some() && !e.is_retriable() && !e.is_fatal() => {
                        empty_polls = 0;
                        refused_at = Some(Instant::now());
                        let _ = backoff.failed(&self.pump, &e.to_string());
                        continue;
                    }
                    // A broker that answers with an error answers at once, so
                    // asking again without a pause is a busy loop.
                    Err(e) if joined && !e.is_fatal() => {
                        empty_polls = 0;
                        let delay = backoff.failed(&self.pump, &e.to_string());
                        if !cancel.sleep(delay).await {
                            return Ok(());
                        }
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                if refused_at.is_some_and(|at| at.elapsed() > REFUSAL_STANDS) {
                    refused_at = None;
                }
                if !joined {
                    // subscribe() registers interest. Polling completes the group join.
                    if records.is_empty()
                        && consumer
                            .group_metadata()
                            .await
                            .is_none_or(|m| m.generation_id() < 0)
                    {
                        continue;
                    }
                    joined = true;
                    info!(
                        name = %self.pump.name(),
                        brokers = %self.config.brokers,
                        topics = ?self.config.topics,
                        "Kafka consumer joined group"
                    );
                    if refused_at.is_none() {
                        self.pump.set_state(ConnectorStatus::Running);
                    }
                }
                if records.is_empty() {
                    // The client keeps looking for a broker that has gone
                    // away and answers empty meanwhile.
                    if consumer.health().brokers_connected == 0 {
                        empty_polls = 0;
                        let delay = backoff.failed(&self.pump, "no broker is connected");
                        if !cancel.sleep(delay).await {
                            return Ok(());
                        }
                        continue;
                    }
                    // Nothing arrives from a topic that is refused either.
                    if refused_at.is_some() {
                        continue;
                    }
                    empty_polls = empty_polls.saturating_add(1);
                    // One quiet poll after an error proves nothing.
                    if backoff.is_failing() && empty_polls >= EMPTY_POLLS_BEFORE_RECOVERED {
                        backoff.succeeded();
                        self.pump.set_state(ConnectorStatus::Running);
                    }
                    if empty_polls == EMPTY_POLLS_BEFORE_IDLE {
                        self.pump.set_state(ConnectorStatus::Idle);
                    }
                    continue;
                }

                let mut points = Vec::new();
                for record in &records {
                    self.pump.received();
                    let Some(payload) = record.value.as_ref() else {
                        continue; // tombstone
                    };
                    match self.config.parse_payload(&record.topic, payload) {
                        Ok(parsed) => points.extend(parsed),
                        Err(e) => self.pump.undecodable(
                            &format!("{}/{}@{}", record.topic, record.partition, record.offset),
                            &e,
                        ),
                    }
                }

                let written = tokio::select! {
                    // Nothing is committed, so the batch is delivered again.
                    () = cancel.requested() => return Ok(()),
                    written = self.pump.write(points) => written,
                };
                if let Err(e) = written {
                    // Poll advances local positions even when offsets are uncommitted.
                    // Rewind every partition before another batch can be committed.
                    let mut offsets = std::collections::HashMap::new();
                    for record in &records {
                        let partition = TopicPartition::new(&*record.topic, record.partition);
                        offsets.entry(partition).or_insert(record.offset);
                    }
                    consumer.seek_many(offsets).await?;
                    let delay = backoff.failed(&self.pump, &e.to_string());
                    if !cancel.sleep(delay).await {
                        return Ok(());
                    }
                    continue;
                }
                // Records of one topic say nothing about another that is refused.
                if refused_at.is_none() {
                    if backoff.is_failing() || empty_polls >= EMPTY_POLLS_BEFORE_IDLE {
                        self.pump.set_state(ConnectorStatus::Running);
                    }
                    backoff.succeeded();
                }
                empty_polls = 0;

                if let Err(e) = consumer.commit().await {
                    warn!(name = %self.pump.name(), %e, "Kafka offset commit failed");
                }
                self.report_lag(consumer).await;
            }
        }

        /// How far behind the broker each assigned partition is, from the
        /// watermarks the last fetch response already carried.
        async fn report_lag(&self, consumer: &Consumer) {
            let assigned = consumer.lag().await;
            let mut partitions: Vec<PartitionLag> = assigned
                .into_iter()
                .filter_map(|(partition, state)| {
                    Some(PartitionLag {
                        topic: partition.topic.clone(),
                        partition: partition.partition,
                        lag: state.lag?,
                        stale: state.stale,
                    })
                })
                .collect();
            partitions.sort_unstable();
            self.pump.set_lag(partitions);
        }
    }
}

#[async_trait::async_trait]
impl IngestionConnector for KafkaConsumer {
    fn name(&self) -> &str {
        self.pump.name()
    }

    fn connector_type(&self) -> &str {
        self.pump.kind()
    }

    #[cfg(feature = "kafka")]
    async fn start(&self) -> Result<(), ServerError> {
        let task = consumer_impl::Task::new(self.config.clone(), self.pump.clone())?;
        self.pump.start(|cancel| task.run(cancel));
        Ok(())
    }

    #[cfg(not(feature = "kafka"))]
    async fn start(&self) -> Result<(), ServerError> {
        self.pump.set_state(ConnectorStatus::Failed(
            "built without the `kafka` feature".into(),
        ));
        Ok(())
    }

    async fn stop(&self) -> Result<(), ServerError> {
        self.pump.stop().await;
        Ok(())
    }

    async fn status(&self) -> ConnectorStatus {
        self.pump.status()
    }

    async fn metrics(&self) -> ConnectorMetrics {
        self.pump.metrics()
    }

    fn partition_lag(&self) -> Vec<PartitionLag> {
        self.pump.partition_lag()
    }
}

// ── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn make_consumer(format: crate::connector::ConnectorFormat) -> KafkaConsumer {
        let cfg = KafkaConfig {
            namespace: "default".to_string(),
            brokers: "localhost:9092".into(),
            group_id: "test".into(),
            topics: vec!["test".into()],
            format,
            auto_offset_reset: "latest".into(),
            topic_measurement_map: Default::default(),
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            security_protocol: None,
            ca_cert: None,
            credential_file: None,
        };
        let tmp = tempfile::TempDir::new().unwrap();
        let db_config = chronix_core::ChronixConfig::builder()
            .data_dir(tmp.path())
            .build()
            .unwrap();
        let db = Arc::new(Chronix::open(db_config).unwrap());
        KafkaConsumer::new("test", cfg, db, false, NamespaceIngestLimiter::new())
    }

    #[test]
    fn parse_json_basic() {
        let consumer = make_consumer(crate::connector::ConnectorFormat::Json);
        let payload = br#"{"fields":{"cpu":87.5},"timestamp":1000}"#;
        let points = consumer.parse_payload("cpu_topic", payload).unwrap();
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].series_key().measurement(), "cpu_topic");
        assert_eq!(points[0].timestamp(), 1000);
    }

    #[test]
    fn parse_json_integer_preserved() {
        let consumer = make_consumer(crate::connector::ConnectorFormat::Json);
        let payload = br#"{"fields":{"f":1.5,"i":42,"b":true,"s":"hello"},"timestamp":3000}"#;
        let points = consumer.parse_payload("multi", payload).unwrap();
        assert!(matches!(points[0].field("f"), Some(FieldValue::F64(_))));
        assert!(matches!(points[0].field("i"), Some(FieldValue::I64(42))));
        assert!(matches!(points[0].field("b"), Some(FieldValue::Bool(true))));
        assert!(matches!(points[0].field("s"), Some(FieldValue::String(_))));
    }

    #[test]
    fn parse_json_no_tags() {
        let consumer = make_consumer(crate::connector::ConnectorFormat::Json);
        let payload = br#"{"fields":{"temp":22.5},"timestamp":2000}"#;
        let points = consumer.parse_payload("sensor", payload).unwrap();
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].series_key().measurement(), "sensor");
    }

    #[test]
    fn parse_json_missing_fields() {
        let consumer = make_consumer(crate::connector::ConnectorFormat::Json);
        let payload = br#"{"tags":{"host":"a"}}"#;
        let err = consumer.parse_payload("m", payload).unwrap_err();
        assert!(err.to_string().contains("fields"), "{err}");
    }

    #[test]
    fn parse_line_protocol() {
        let consumer = make_consumer(crate::connector::ConnectorFormat::LineProtocol);
        let payload = b"cpu,host=srv1 usage=87.5 1000000000";
        let points = consumer.parse_payload("cpu", payload).unwrap();
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].series_key().measurement(), "cpu");
    }

    #[test]
    fn measurement_for_topic_default() {
        let consumer = make_consumer(crate::connector::ConnectorFormat::Json);
        assert_eq!(consumer.measurement_for_topic("cpu"), "cpu");
    }

    #[test]
    fn measurement_for_topic_mapped() {
        let mut map = std::collections::HashMap::new();
        map.insert("raw_cpu".to_string(), "cpu_metrics".to_string());

        let cfg = KafkaConfig {
            namespace: "default".to_string(),
            brokers: "localhost:9092".into(),
            group_id: "test".into(),
            topics: vec!["raw_cpu".into()],
            format: crate::connector::ConnectorFormat::Json,
            auto_offset_reset: "latest".into(),
            topic_measurement_map: map,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            security_protocol: None,
            ca_cert: None,
            credential_file: None,
        };
        let tmp = tempfile::TempDir::new().unwrap();
        let db_config = chronix_core::ChronixConfig::builder()
            .data_dir(tmp.path())
            .build()
            .unwrap();
        let db = Arc::new(Chronix::open(db_config).unwrap());

        let consumer = KafkaConsumer::new("test", cfg, db, false, NamespaceIngestLimiter::new());
        assert_eq!(consumer.measurement_for_topic("raw_cpu"), "cpu_metrics");
        assert_eq!(consumer.measurement_for_topic("other"), "other");
    }

    #[tokio::test]
    async fn connector_lifecycle() {
        let cfg = KafkaConfig {
            namespace: "default".to_string(),
            brokers: "localhost:9092".into(),
            group_id: "test".into(),
            topics: vec!["test".into()],
            format: crate::connector::ConnectorFormat::Json,
            auto_offset_reset: "latest".into(),
            topic_measurement_map: Default::default(),
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            security_protocol: None,
            ca_cert: None,
            credential_file: None,
        };
        let tmp = tempfile::TempDir::new().unwrap();
        let db_config = chronix_core::ChronixConfig::builder()
            .data_dir(tmp.path())
            .build()
            .unwrap();
        let db = Arc::new(Chronix::open(db_config).unwrap());
        let consumer = KafkaConsumer::new("test", cfg, db, false, NamespaceIngestLimiter::new());

        assert_eq!(consumer.name(), "test");
        assert_eq!(consumer.connector_type(), "kafka");
        assert_eq!(consumer.status().await, ConnectorStatus::Stopped);

        consumer.start().await.unwrap();
        // `Running` is the one thing this must not say without a broker: the status
        // comes from the task, not from the flag `start()` sets.
        #[cfg(feature = "kafka")]
        assert_eq!(consumer.status().await, ConnectorStatus::Reconnecting);
        #[cfg(not(feature = "kafka"))]
        assert!(matches!(
            consumer.status().await,
            ConnectorStatus::Failed(ref why) if why.contains("kafka")
        ));
        assert!(!consumer.is_healthy().await);

        consumer.stop().await.unwrap();
        assert_eq!(consumer.status().await, ConnectorStatus::Stopped);
    }

    #[test]
    fn unsupported_format_rejected_at_deser() {
        let toml_str = r#"
            brokers = "localhost:9092"
            group_id = "test"
            topics = ["t"]
            format = "cbor"
        "#;
        let result: Result<crate::connector::KafkaConfig, _> = toml::from_str(toml_str);
        assert!(
            result.is_err(),
            "unknown format variant should fail deserialization"
        );
    }

    /// A connector's namespace tag is stamped even when the value is `default`:
    /// every scoped read filters on the tag, so untagged points would be
    /// unreachable through the query API.
    #[test]
    fn a_multi_tenant_connector_tags_even_the_default_namespace() {
        let single = make_consumer(crate::connector::ConnectorFormat::LineProtocol);
        let config = (*single.config).clone();
        assert_eq!(config.namespace, crate::namespace::DEFAULT_NAMESPACE);
        assert_eq!(
            single.pump.namespace(),
            None,
            "a single-tenant server's reads are unscoped, so tagging would \
             make a connector's series differ from an HTTP writer's"
        );
        let db = single.pump.db().clone();
        let multi = KafkaConsumer::new("test", config, db, true, NamespaceIngestLimiter::new());
        assert_eq!(multi.pump.namespace(), Some("default"));
    }
}
