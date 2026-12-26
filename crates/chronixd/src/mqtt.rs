//! MQTT subscriber ingestion connector.
//!
//! Subscribes to MQTT topics and writes received time-series data into
//! the Chronix database. Supports JSON and InfluxDB Line Protocol
//! payload formats.
//!
//! # Topic-to-measurement mapping
//!
//! By default the last segment of the MQTT topic path becomes the
//! measurement name. For example, `sensors/building-1/temperature`
//! maps to measurement `temperature`.
//!
//! # Feature gate
//!
//! The actual MQTT subscriber loop requires the `mqtt` feature flag
//! which brings in the `rumqttc` crate. Without the feature, the
//! connector can still be constructed and its parsing logic tested, but
//! `start()` will log a notice rather than connect to a broker.
//!
//! # Configuration
//!
//! ```toml
//! [mqtt]
//! broker = "mqtt.example.com"
//! port = 1883
//! client_id = "chronix-sub"
//! topics = ["sensors/#"]
//! qos = 1
//! format = "json"
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;

use chronix::Chronix;
use chronix::prelude::*;

use crate::connector::pump::Pump;
use crate::connector::{ConnectorMetrics, ConnectorStatus, IngestionConnector, MqttConfig};
use crate::error::ServerError;
use crate::influx;
use crate::rate_limit::NamespaceIngestLimiter;

/// MQTT subscriber connector.
///
/// Subscribes to the configured topics from a background task and writes the
/// parsed points into Chronix.
///
/// # Delivery semantics
///
/// At least once with QoS 1 or 2: a message is acknowledged after its points
/// are durable, and the broker keeps the session of this `client_id`, so what
/// is published while Chronix is away arrives when it returns.
pub struct MqttSubscriber {
    config: Arc<MqttConfig>,
    pump: Arc<Pump>,
}

impl MqttSubscriber {
    /// Create a subscriber writing to `db`, charged against the server's
    /// per-namespace ingestion limits.
    ///
    /// On a multi-tenant server the points carry the configured namespace.
    #[must_use]
    pub fn new(
        name: &str,
        config: MqttConfig,
        db: Arc<Chronix>,
        multi_tenancy: bool,
        ingest: NamespaceIngestLimiter,
    ) -> Self {
        let namespace = multi_tenancy.then(|| config.namespace.clone());
        Self {
            config: Arc::new(config),
            pump: Arc::new(Pump::new(name, "mqtt", db, namespace, ingest)),
        }
    }

    /// Parse an MQTT message payload into points.
    ///
    /// # Errors
    ///
    /// Returns an error if the payload is not in the configured format.
    pub fn parse_payload(&self, topic: &str, payload: &[u8]) -> Result<Vec<Point>, ServerError> {
        self.config.parse_payload(topic, payload)
    }

    /// Resolve a measurement name for the given topic.
    pub fn measurement_for_topic(&self, topic: &str) -> String {
        self.config.measurement_for_topic(topic)
    }

    /// Extract measurement name from an MQTT topic path.
    ///
    /// Uses the last non-empty segment of the topic. For example:
    /// - `sensors/building-1/temperature` → `temperature`
    /// - `metrics/cpu` → `cpu`
    /// - `simple` → `simple`
    pub fn measurement_from_topic(topic: &str) -> String {
        topic
            .rsplit('/')
            .find(|s| !s.is_empty())
            .unwrap_or(topic)
            .to_string()
    }

    /// Extract tags from an MQTT topic path.
    ///
    /// Intermediate path segments (between root and measurement) become
    /// tags keyed as `topic_level_N`. For example,
    /// `sensors/building-1/temperature` produces
    /// `{ "topic_level_1": "building-1" }`.
    pub fn extract_topic_tags(topic: &str) -> BTreeMap<String, String> {
        let parts: Vec<&str> = topic.split('/').filter(|s| !s.is_empty()).collect();
        let mut tags = BTreeMap::new();

        // Skip first (root) and last (measurement) segments, use middle as tags
        if parts.len() > 2 {
            for (i, part) in parts.iter().enumerate().skip(1) {
                if i < parts.len() - 1 {
                    tags.insert(format!("topic_level_{i}"), part.to_string());
                }
            }
        }

        tags
    }
}

impl MqttConfig {
    /// Parse an MQTT message payload into points.
    ///
    /// Uses `topic_measurement_map` for explicit mapping.
    /// Falls back to last-segment extraction when no mapping exists.
    fn parse_payload(&self, topic: &str, payload: &[u8]) -> Result<Vec<Point>, ServerError> {
        let text = std::str::from_utf8(payload)
            .map_err(|e| ServerError::BadRequest(format!("invalid UTF-8 in MQTT message: {e}")))?;

        match self.format {
            crate::connector::ConnectorFormat::LineProtocol => influx::parse_line_protocol(text)
                .map_err(|e| ServerError::BadRequest(format!("line protocol error: {e}"))),
            crate::connector::ConnectorFormat::Json => {
                let measurement = self.measurement_for_topic(topic);
                let topic_tags = MqttSubscriber::extract_topic_tags(topic);
                crate::util::parse_json_point(&measurement, text, topic_tags)
            }
        }
    }

    /// Resolve a measurement name for the given topic.
    ///
    /// Checks `topic_measurement_map` first, then takes the last segment.
    fn measurement_for_topic(&self, topic: &str) -> String {
        self.topic_measurement_map
            .get(topic)
            .cloned()
            .unwrap_or_else(|| MqttSubscriber::measurement_from_topic(topic))
    }
}

// ── Feature-gated subscriber loop ──────────────────────────────────────

#[cfg(feature = "mqtt")]
mod subscriber_impl {
    use super::*;
    use std::time::Duration;

    use rumqttc::mqttbytes::v4::SubscribeReasonCode;
    use rumqttc::{
        AckMode, AsyncClient, Broker, Event, EventLoop, MqttOptions, Packet, Publish, QoS,
        SessionMode, SubscribeFilter, TlsConfiguration, Transport,
    };
    use tracing::{info, warn};

    use crate::connector::pump::{Backoff, Cancel};

    /// The TLS settings of a connector that has any.
    fn tls(config: &MqttConfig) -> Result<Arc<rustls::ClientConfig>, ServerError> {
        let identity = match (&config.client_cert, &config.client_key) {
            (Some(cert), Some(key)) => Some((cert.as_path(), key.as_path())),
            (None, None) => None,
            _ => {
                return Err(ServerError::BadRequest(
                    "`client_cert` and `client_key` go together".into(),
                ));
            }
        };
        crate::tls::client_config(config.ca_cert.as_deref(), identity)
            .map_err(|e| ServerError::BadRequest(format!("MQTT TLS: {e}")))
    }

    /// The subscriber task: everything it needs, owned.
    pub(super) struct Task {
        config: Arc<MqttConfig>,
        pump: Arc<Pump>,
        client: AsyncClient,
        filters: Vec<SubscribeFilter>,
    }

    impl Task {
        /// Validate the settings that need no broker to be wrong.
        pub(super) fn new(
            config: Arc<MqttConfig>,
            pump: Arc<Pump>,
        ) -> Result<(Self, EventLoop), ServerError> {
            if config.client_id.is_empty() {
                return Err(ServerError::BadRequest(
                    "mqtt client_id must not be empty: the broker keeps undelivered messages \
                     under it"
                        .into(),
                ));
            }
            if config.topics.is_empty() {
                return Err(ServerError::BadRequest(
                    "mqtt topics must name at least one topic".into(),
                ));
            }
            let qos = match config.qos {
                0 => QoS::AtMostOnce,
                1 => QoS::AtLeastOnce,
                2 => QoS::ExactlyOnce,
                other => {
                    return Err(ServerError::BadRequest(format!(
                        "invalid MQTT QoS level {other} (must be 0, 1, or 2)"
                    )));
                }
            };

            let port = config
                .port
                .unwrap_or(if config.uses_tls() { 8883 } else { 1883 });
            let mut options =
                MqttOptions::builder(&config.client_id, Broker::tcp(&config.broker, port))
                    .keep_alive(30)
                    .session_mode(SessionMode::Persistent)
                    .ack_mode(AckMode::Manual);
            if config.uses_tls() {
                options = options.transport(Transport::tls_with_config(TlsConfiguration::Rustls(
                    tls(&config)?,
                )));
            }
            if let Some((username, password)) = config.effective_credentials()? {
                options = options.credentials(username, password);
            }
            let options = options.try_build().map_err(|e| {
                ServerError::BadRequest(format!("invalid MQTT connector settings: {e}"))
            })?;
            let filters = config
                .topics
                .iter()
                .map(|topic| SubscribeFilter::new(topic.clone(), qos))
                .collect();
            let (client, events) = AsyncClient::builder(options).capacity(256).build();
            Ok((
                Self {
                    config,
                    pump,
                    client,
                    filters,
                },
                events,
            ))
        }

        pub(super) async fn run(self, mut events: EventLoop, mut cancel: Cancel) {
            let mut backoff = Backoff::default();
            loop {
                let event = tokio::select! {
                    () = cancel.requested() => break,
                    event = events.poll() => event,
                };
                let failure = match event {
                    Ok(Event::Incoming(Packet::Publish(publish))) => {
                        if !self.store(&publish, &mut backoff, &mut cancel).await {
                            break;
                        }
                        None
                    }
                    // Subscribing on every connection, not once at startup: a
                    // broker that lost its sessions accepts the connection
                    // and delivers nothing.
                    Ok(Event::Incoming(Packet::ConnAck(_))) => self
                        .client
                        .try_subscribe_many(self.filters.iter().cloned())
                        .err()
                        .map(|e| format!("cannot subscribe: {e}")),
                    Ok(Event::Incoming(Packet::SubAck(ack))) => {
                        let refused: Vec<&str> = self
                            .filters
                            .iter()
                            .zip(&ack.return_codes)
                            .filter(|(_, code)| matches!(code, SubscribeReasonCode::Failure))
                            .map(|(filter, _)| filter.path.as_str())
                            .collect();
                        if refused.is_empty() {
                            info!(name = %self.pump.name(), topics = ?self.config.topics, "MQTT subscribed");
                            backoff.succeeded();
                            self.pump.set_state(ConnectorStatus::Running);
                        } else {
                            // The broker will not change its mind on this
                            // connection; the other topics still deliver.
                            let reason = format!("the broker refused {}", refused.join(", "));
                            warn!(name = %self.pump.name(), reason, "MQTT subscription refused");
                            self.pump.set_state(ConnectorStatus::Failed(reason));
                        }
                        None
                    }
                    Ok(_) => None,
                    Err(e) => Some(e.to_string()),
                };
                if let Some(reason) = failure {
                    let delay = backoff.failed(&self.pump, &reason);
                    if !cancel.sleep(delay).await {
                        break;
                    }
                }
            }
            if self.client.try_disconnect().is_ok() {
                // One more turn of the loop sends it. A broker that is not
                // there does not need telling.
                let _ = tokio::time::timeout(Duration::from_secs(1), events.poll()).await;
            }
        }

        /// Store one message and acknowledge it. `false` if asked to stop
        /// first, in which case the broker still has the message.
        ///
        /// A database that cannot take the points right now is waited for:
        /// MQTT has no way to hand a message back, and not reading on is what
        /// makes the broker hold the rest.
        async fn store(
            &self,
            publish: &Publish,
            backoff: &mut Backoff,
            cancel: &mut Cancel,
        ) -> bool {
            self.pump.received();
            let topic = String::from_utf8_lossy(&publish.topic);
            match self.config.parse_payload(&topic, &publish.payload) {
                Ok(points) => loop {
                    let written = tokio::select! {
                        () = cancel.requested() => return false,
                        written = self.pump.write(points.clone()) => written,
                    };
                    let Err(e) = written else {
                        if backoff.is_failing() {
                            backoff.succeeded();
                            self.pump.set_state(ConnectorStatus::Running);
                        }
                        break;
                    };
                    let delay = backoff.failed(&self.pump, &e.to_string());
                    if !cancel.sleep(delay).await {
                        return false;
                    }
                },
                Err(e) => self.pump.undecodable(&topic, &e),
            }
            if let Err(e) = self.client.try_ack(publish) {
                warn!(name = %self.pump.name(), %e, "MQTT acknowledgement not sent");
            }
            true
        }
    }
}

#[async_trait::async_trait]
impl IngestionConnector for MqttSubscriber {
    fn name(&self) -> &str {
        self.pump.name()
    }

    fn connector_type(&self) -> &str {
        self.pump.kind()
    }

    #[cfg(feature = "mqtt")]
    async fn start(&self) -> Result<(), ServerError> {
        let (task, events) = subscriber_impl::Task::new(self.config.clone(), self.pump.clone())?;
        self.pump.start(|cancel| task.run(events, cancel));
        Ok(())
    }

    #[cfg(not(feature = "mqtt"))]
    async fn start(&self) -> Result<(), ServerError> {
        self.pump.set_state(ConnectorStatus::Failed(
            "built without the `mqtt` feature".into(),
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
}

// ── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn make_subscriber(format: crate::connector::ConnectorFormat) -> MqttSubscriber {
        let cfg = MqttConfig {
            namespace: "default".to_string(),
            broker: "localhost".into(),
            port: None,
            client_id: "test".into(),
            topics: vec!["sensors/#".into()],
            qos: 1,
            format,
            tls: false,
            ca_cert: None,
            client_cert: None,
            client_key: None,
            username: None,
            password: None,
            credential_file: None,
            topic_measurement_map: std::collections::HashMap::new(),
        };
        let tmp = tempfile::TempDir::new().unwrap();
        let db_config = chronix_core::ChronixConfig::builder()
            .data_dir(tmp.path())
            .build()
            .unwrap();
        let db = Arc::new(Chronix::open(db_config).unwrap());
        MqttSubscriber::new("test", cfg, db, false, NamespaceIngestLimiter::new())
    }

    #[test]
    fn measurement_from_topic_simple() {
        assert_eq!(MqttSubscriber::measurement_from_topic("cpu"), "cpu");
    }

    #[test]
    fn measurement_from_topic_nested() {
        assert_eq!(
            MqttSubscriber::measurement_from_topic("sensors/building-1/temperature"),
            "temperature"
        );
    }

    #[test]
    fn measurement_from_topic_two_level() {
        assert_eq!(MqttSubscriber::measurement_from_topic("metrics/cpu"), "cpu");
    }

    #[test]
    fn extract_topic_tags_nested() {
        let tags = MqttSubscriber::extract_topic_tags("sensors/building-1/temperature");
        assert_eq!(
            tags.get("topic_level_1").map(std::string::String::as_str),
            Some("building-1")
        );
        assert!(!tags.contains_key("topic_level_0")); // root skipped
        assert!(!tags.contains_key("topic_level_2")); // last = measurement
    }

    #[test]
    fn extract_topic_tags_simple() {
        let tags = MqttSubscriber::extract_topic_tags("cpu");
        assert!(tags.is_empty());
    }

    #[test]
    fn extract_topic_tags_two_level() {
        let tags = MqttSubscriber::extract_topic_tags("metrics/cpu");
        assert!(tags.is_empty());
    }

    #[test]
    fn parse_json_basic() {
        let sub = make_subscriber(crate::connector::ConnectorFormat::Json);
        let payload = br#"{"fields":{"temperature":22.5},"timestamp":5000}"#;
        let points = sub
            .parse_payload("sensors/room1/temperature", payload)
            .unwrap();
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].series_key().measurement(), "temperature");
        assert_eq!(points[0].timestamp(), 5000);
    }

    #[test]
    fn parse_json_with_topic_tags() {
        let sub = make_subscriber(crate::connector::ConnectorFormat::Json);
        let payload = br#"{"fields":{"temp":22.5},"timestamp":6000}"#;
        let points = sub
            .parse_payload("sensors/building-1/temperature", payload)
            .unwrap();
        assert_eq!(points.len(), 1);
        let tag_val = points[0].tag("topic_level_1");
        assert_eq!(tag_val, Some("building-1"));
    }

    #[test]
    fn parse_json_merge_payload_tags() {
        let sub = make_subscriber(crate::connector::ConnectorFormat::Json);
        let payload = br#"{"tags":{"device":"sensor-42"},"fields":{"temp":22.5},"timestamp":7000}"#;
        let points = sub
            .parse_payload("sensors/floor-3/temperature", payload)
            .unwrap();
        assert_eq!(points.len(), 1);

        assert!(points[0].tag("device").is_some());
        assert!(points[0].tag("topic_level_1").is_some());
    }

    #[test]
    fn parse_json_missing_fields() {
        let sub = make_subscriber(crate::connector::ConnectorFormat::Json);
        let payload = br#"{"tags":{"host":"a"}}"#;
        let err = sub
            .parse_payload("sensors/room1/temp", payload)
            .unwrap_err();
        assert!(err.to_string().contains("fields"), "{err}");
    }

    #[test]
    fn parse_json_integer_field_types() {
        let sub = make_subscriber(crate::connector::ConnectorFormat::Json);
        let payload = br#"{"fields":{"value":42,"rate":1.5},"timestamp":8000}"#;
        let points = sub.parse_payload("metrics/test", payload).unwrap();
        assert!(matches!(
            points[0].field("value"),
            Some(FieldValue::I64(42))
        ));
        assert!(matches!(points[0].field("rate"), Some(FieldValue::F64(_))));
    }

    #[test]
    fn parse_line_protocol() {
        let sub = make_subscriber(crate::connector::ConnectorFormat::LineProtocol);
        let payload = b"temperature,location=room1 value=22.5 1000000000";
        let points = sub
            .parse_payload("sensors/room1/temperature", payload)
            .unwrap();
        assert_eq!(points.len(), 1);
    }

    #[test]
    fn unsupported_format_rejected_at_deser() {
        let json =
            r#"{"broker":"localhost","port":1883,"client_id":"t","topics":[],"format":"cbor"}"#;
        let err = serde_json::from_str::<MqttConfig>(json).unwrap_err();
        assert!(err.to_string().contains("unknown variant"), "{err}");
    }

    #[tokio::test]
    async fn connector_lifecycle() {
        let cfg = MqttConfig {
            namespace: "default".to_string(),
            broker: "localhost".into(),
            port: None,
            client_id: "test".into(),
            topics: vec!["sensors/#".into()],
            qos: 1,
            format: crate::connector::ConnectorFormat::Json,
            tls: false,
            ca_cert: None,
            client_cert: None,
            client_key: None,
            username: None,
            password: None,
            credential_file: None,
            topic_measurement_map: std::collections::HashMap::new(),
        };
        let tmp = tempfile::TempDir::new().unwrap();
        let db_config = chronix_core::ChronixConfig::builder()
            .data_dir(tmp.path())
            .build()
            .unwrap();
        let db = Arc::new(Chronix::open(db_config).unwrap());
        let sub = MqttSubscriber::new("test", cfg, db, false, NamespaceIngestLimiter::new());

        assert_eq!(sub.name(), "test");
        assert_eq!(sub.connector_type(), "mqtt");
        assert_eq!(sub.status().await, ConnectorStatus::Stopped);

        sub.start().await.unwrap();
        // `Running` is the one thing this must not say without a broker: the status
        // comes from the task, not from the flag `start()` sets.
        #[cfg(feature = "mqtt")]
        assert_eq!(sub.status().await, ConnectorStatus::Reconnecting);
        #[cfg(not(feature = "mqtt"))]
        assert!(matches!(
            sub.status().await,
            ConnectorStatus::Failed(ref why) if why.contains("mqtt")
        ));
        assert!(!sub.is_healthy().await);

        sub.stop().await.unwrap();
        assert_eq!(sub.status().await, ConnectorStatus::Stopped);
    }

    /// Half an identity, or a CA that is not there, stops the connector: it
    /// must never fall back to a plaintext connection.
    #[cfg(feature = "mqtt")]
    #[tokio::test]
    async fn a_broken_tls_configuration_is_refused_rather_than_downgraded() {
        let plain = make_subscriber(crate::connector::ConnectorFormat::Json);
        for (break_it, named) in [
            (
                (|c: &mut MqttConfig| c.ca_cert = Some("/nonexistent/ca.pem".into()))
                    as fn(&mut MqttConfig),
                "/nonexistent/ca.pem",
            ),
            (|c| c.client_cert = Some("client.pem".into()), "client_key"),
        ] {
            let mut config = (*plain.config).clone();
            break_it(&mut config);
            let db = plain.pump.db().clone();
            let subscriber =
                MqttSubscriber::new("tls", config, db, false, NamespaceIngestLimiter::new());
            let err = subscriber.start().await.expect_err("must be refused");
            assert!(err.to_string().contains(named), "{err}");
        }
    }

    /// `effective_credentials` existed and nothing called it, so a broker
    /// requiring a password refused every connection.
    #[test]
    fn credentials_come_from_the_file_when_one_is_given() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("creds.json");
        std::fs::write(&path, r#"{"username":"mqtt_user","password":"s3cret"}"#).unwrap();

        let mut cfg = (*make_subscriber(crate::connector::ConnectorFormat::Json).config).clone();
        cfg.username = Some("inline".into());
        cfg.password = Some("inline".into());
        cfg.credential_file = Some(path.to_string_lossy().into_owned());

        let (user, pass) = cfg.effective_credentials().unwrap().expect("credentials");
        assert_eq!(user, "mqtt_user", "the file must win, so rotation works");
        assert_eq!(pass, "s3cret");
    }
}
