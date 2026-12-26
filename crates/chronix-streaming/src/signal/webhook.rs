//! The signed webhook channel (feature `webhook`).
//!
//! ## The wire format is two open standards
//!
//! The body is a [CloudEvents](https://cloudevents.io) 1.0 structured-mode JSON
//! envelope (`specversion`, `id`, `source`, `type`, `time`, `data`), so any
//! CloudEvents-aware router can consume a signal; `data` carries the
//! [`SignalEvent`] verbatim. The signature is
//! [Standard Webhooks](https://www.standardwebhooks.com) `v1`: `webhook-id`,
//! `webhook-timestamp` and `webhook-signature` headers over
//! `{id}.{timestamp}.{body}`, which signs the request rather than the payload
//! and bounds a replay's age. A receiver that speaks Standard Webhooks
//! verifies a chronix signal with no chronix-specific code.

use std::sync::Arc;
use std::time::Duration;

use metrics::counter;
use parking_lot::RwLock;
use serde::Serialize;
use tracing::debug;

use crate::signal::delivery::DeliveryChannel;
use crate::signal::error::{Result, SignalError};
use crate::signal::model::SignalEvent;

// ── CloudEvent envelope ───────────────────────────────────────────────

/// A [CloudEvents 1.0](https://cloudevents.io) structured-mode JSON envelope
/// around a fired [`SignalEvent`].
///
/// `data` carries the event exactly as chronix's own APIs return it — a
/// receiver that already parses `SignalEvent` does not have to change — and
/// the envelope is what makes the body recognisable to anything that speaks
/// CloudEvents without knowing chronix at all: `source` is the trigger that
/// fired, `id` is the event's own idempotency key (so a redelivered signal
/// keeps the id a receiver already deduplicated on), and `time` is the data
/// point's own timestamp, not the delivery attempt's — the two differ across
/// a retry, and `time` is defined as when the thing described *happened*.
#[derive(Debug, Serialize)]
struct CloudEvent<'a> {
    specversion: &'static str,
    id: &'a str,
    source: String,
    #[serde(rename = "type")]
    ty: &'static str,
    time: String,
    datacontenttype: &'static str,
    data: &'a SignalEvent,
}

impl<'a> CloudEvent<'a> {
    fn from_signal(event: &'a SignalEvent) -> Self {
        Self {
            specversion: "1.0",
            id: &event.event_id,
            source: format!("chronix:trigger/{}", event.trigger_id),
            ty: "io.chronix.signal.fired",
            time: jiff::Timestamp::from_nanosecond(i128::from(event.timestamp))
                .map_or_else(|_| event.timestamp.to_string(), |t| t.to_string()),
            datacontenttype: "application/json",
            data: event,
        }
    }
}

// ── WebhookChannel ──────────────────────────────────────────────────

/// Configuration for webhook delivery.
#[derive(Debug, Clone)]
pub struct WebhookConfig {
    /// Target URL.
    pub url: String,
    /// Timeout for the HTTP request.
    pub timeout: Duration,
    /// HMAC-SHA256 signing secrets, newest first. At least one is required.
    ///
    /// Every delivery is signed per the [Standard
    /// Webhooks](https://www.standardwebhooks.com) `v1` scheme and carried in
    /// the `webhook-id` / `webhook-timestamp` / `webhook-signature` headers,
    /// so receivers can verify authenticity — and the request's age — with
    /// any Standard Webhooks-compatible library rather than code specific to
    /// chronix.
    ///
    /// **A list, because rotating one secret is otherwise an outage.** The
    /// header is space-delimited by design: a delivery signed with every
    /// active secret verifies against a receiver that holds *any* of them, so
    /// the two sides can be updated in either order and in their own time.
    /// With a single secret there is no such window — every in-flight request
    /// fails from the moment one side changes, which is why a rotation that
    /// should be routine gets postponed until it is urgent.
    ///
    /// The ordinary case is one entry. Add the new secret, deploy, let the
    /// receivers pick it up, then drop the old one.
    pub signing_secrets: Vec<String>,
    /// Custom headers to include.
    pub headers: Vec<(String, String)>,
    /// Permit a target that resolves inside the deployment's own network.
    ///
    /// Off by default. A webhook URL reaching loopback, RFC1918 or a
    /// link-local address is server-side request forgery when the URL came
    /// from anywhere but the operator — the cloud metadata service, an
    /// unauthenticated Docker socket and a service mesh all live there — so
    /// the address rule is enforced at the connection regardless of what
    /// built the channel.
    ///
    /// An operator wiring a webhook to a sink on their own host is the one
    /// legitimate case, and it is spelled out here rather than left as a hole
    /// in the check. The trigger DSL never sets it.
    pub allow_private_targets: bool,
}

impl WebhookConfig {
    /// Create a new webhook config.
    ///
    /// A signing secret is mandatory — unsigned webhooks allow payload
    /// forgery and should never be deployed.
    ///
    /// Use [`with_secrets`](Self::with_secrets) to sign with more than one
    /// during a rotation.
    #[must_use]
    pub fn new(url: impl Into<String>, signing_secret: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            timeout: Duration::from_secs(10),
            signing_secrets: vec![signing_secret.into()],
            headers: Vec::new(),
            allow_private_targets: false,
        }
    }

    /// Sign with every secret in `secrets`, newest first.
    ///
    /// The `webhook-signature` header carries one `v1,<sig>` per secret,
    /// space-delimited, so a receiver holding any one of them verifies.
    #[must_use]
    pub fn with_secrets(url: impl Into<String>, secrets: Vec<String>) -> Self {
        Self {
            url: url.into(),
            timeout: Duration::from_secs(10),
            signing_secrets: secrets,
            headers: Vec::new(),
            allow_private_targets: false,
        }
    }

    /// The `webhook-signature` header value for one delivery.
    ///
    /// One `v1,<base64>` per active secret, space-delimited — the format the
    /// Standard Webhooks spec defines precisely so that rotation has a
    /// window.
    #[must_use]
    pub fn signature_header(&self, msg_id: &str, timestamp: u64, payload: &[u8]) -> String {
        self.signing_secrets
            .iter()
            .map(|secret| {
                format!(
                    "v1,{}",
                    WebhookChannel::sign(secret, msg_id, timestamp, payload)
                )
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// Permit a target inside the deployment's own network.
    ///
    /// See [`allow_private_targets`](Self::allow_private_targets) for what
    /// this gives up.
    #[must_use]
    pub fn allow_private_targets(mut self, allow: bool) -> Self {
        self.allow_private_targets = allow;
        self
    }

    /// Set the timeout.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Add a custom header.
    #[must_use]
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

/// The TLS configuration for this crate's outbound HTTPS requests.
///
/// **This is a library, so it installs no process-global provider.**
/// `CryptoProvider::install_default` sets process-wide state and silently
/// loses to whoever called it first, which would hand an embedding
/// application a provider it did not choose with no error to read. The
/// provider the application installed is used when there is one, and `ring`
/// is the fallback only when nobody has chosen; `chronixd` installs one at
/// startup.
///
/// Trust anchors come from the platform verifier, matching what `reqwest`
/// builds on its own.
fn tls_config() -> std::result::Result<rustls::ClientConfig, rustls::Error> {
    use rustls_platform_verifier::BuilderVerifierExt;

    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider()));

    Ok(rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_platform_verifier()?
        .with_no_client_auth())
}

///
/// Uses the async `reqwest::Client` internally. When called from a
/// synchronous context (the `DeliveryChannel` trait), it bridges via
/// a dedicated background thread + oneshot channel so that `block_on`
/// is never called from within an ambient async context.
///
/// # Design
///
/// A dedicated single-threaded tokio runtime is created **once** in
/// [`WebhookChannel::new`] and a persistent background thread runs the
/// runtime's event loop.  Deliveries are submitted via an `mpsc` channel
/// and results returned via oneshot, eliminating per-delivery OS thread
/// creation.  The `reqwest::Client` is bound to this runtime's IO driver
/// and reused across all deliveries.
pub struct WebhookChannel {
    config: WebhookConfig,
    /// Channel name, `webhook:<url>`.
    ///
    /// The URL is part of the name because the name is what a trigger's
    /// `DELIVER` clause routes on. A constant `"webhook"` made two endpoints
    /// one channel, so a trigger asking for either got both.
    name: String,
    /// Sender for delivery requests to the background thread.
    tx: std::sync::mpsc::SyncSender<DeliveryRequest>,
}

/// Request sent to the background delivery thread.
struct DeliveryRequest {
    payload: Vec<u8>,
    reply: std::sync::mpsc::SyncSender<Result<(u16, String)>>,
}

impl WebhookChannel {
    /// Create a new webhook channel, with its own single-threaded runtime and
    /// background thread; deliveries are submitted through a bounded channel.
    ///
    /// The target is resolved once, here, by
    /// [`ssrf::resolve_allowed_addrs`](crate::signal::ssrf::resolve_allowed_addrs),
    /// which refuses every address not routable on the public internet, and the
    /// client is pinned to those addresses. Letting the client resolve the name
    /// again would be a DNS-rebinding hole: a public address for the check, a
    /// link-local one for the request.
    ///
    /// # Errors
    ///
    /// Returns an error if the URL is not an allowed webhook target, if its host
    /// does not resolve, or if the runtime or HTTP client cannot be built.
    pub fn new(config: WebhookConfig) -> std::result::Result<Self, Box<dyn std::error::Error>> {
        let addrs =
            crate::signal::ssrf::resolve_allowed_addrs(&config.url, config.allow_private_targets)?;
        let host = reqwest::Url::parse(&config.url)?
            .host_str()
            .ok_or_else(|| SignalError::InvalidConfig("webhook URL has no host".into()))?
            .to_string();

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        // Enter the runtime context so reqwest binds its IO driver to
        // *this* runtime rather than requiring an ambient one.
        let _guard = runtime.enter();
        let client = reqwest::Client::builder()
            .timeout(config.timeout)
            .resolve_to_addrs(&host, &addrs)
            .use_preconfigured_tls(tls_config().map_err(|e| {
                SignalError::InvalidConfig(format!("failed to build TLS configuration: {e}"))
            })?)
            .build()?;
        drop(_guard);

        let url = config.url.clone();
        let headers = config.headers.clone();
        let signing_secrets = config.signing_secrets.clone();

        // Single persistent background thread replaces
        // per-delivery scoped threads.  The MPSC channel bounds
        // backpressure to 64 queued deliveries.
        let (tx, rx) = std::sync::mpsc::sync_channel::<DeliveryRequest>(64);

        std::thread::Builder::new()
            .name("chronix-webhook".into())
            .spawn(move || {
                runtime.block_on(async {
                    while let Ok(req) = rx.recv() {
                        // Standard Webhooks' own replay-attack mitigation:
                        // the timestamp is signed alongside the body, so a
                        // captured request has an age a receiver can refuse.
                        // `msg_` is the spec's own convention for the id
                        // prefix.
                        let msg_id = format!("msg_{}", uuid::Uuid::new_v4().simple());
                        let timestamp = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_secs())
                            .unwrap_or(0);

                        let mut request = client
                            .post(&url)
                            .header("Content-Type", "application/cloudevents+json")
                            .header("User-Agent", "chronix-signal/1.0")
                            .header("webhook-id", &msg_id)
                            .header("webhook-timestamp", timestamp.to_string());

                        for (name, value) in &headers {
                            request = request.header(name, value);
                        }

                        // One signature per active secret, space-delimited,
                        // so a receiver holding any of them verifies and a
                        // rotation is not an outage.
                        let sigs: Vec<String> = signing_secrets
                            .iter()
                            .map(|secret| {
                                format!(
                                    "v1,{}",
                                    Self::sign(secret, &msg_id, timestamp, &req.payload)
                                )
                            })
                            .collect();
                        request = request.header("webhook-signature", sigs.join(" "));

                        let result = match request.body(req.payload).send().await {
                            Ok(response) => {
                                let status = response.status().as_u16();
                                let body = if response.status().is_success() {
                                    String::new()
                                } else {
                                    response.text().await.unwrap_or_default()
                                };
                                Ok((status, body))
                            }
                            Err(e) => Err(SignalError::WebhookRequest {
                                url: url.clone(),
                                source: e,
                            }),
                        };
                        let _ = req.reply.send(result);
                    }
                });
            })?;

        let name = format!("webhook:{}", config.url);
        Ok(Self { config, name, tx })
    }

    /// Standard Webhooks `v1` signature: `base64(HMAC-SHA256(secret,
    /// "{msg_id}.{timestamp}.{payload}"))`.
    ///
    /// Signing the id and the timestamp alongside the body — not the body
    /// alone, which is what `X-Chronix-Signature: sha256=<hex>` did — is
    /// what lets a receiver refuse a captured request that is replayed
    /// later: nothing about a bare payload signature says how old the
    /// request is.
    #[must_use]
    pub fn sign(secret: &str, msg_id: &str, timestamp: u64, payload: &[u8]) -> String {
        use base64::Engine as _;
        use hmac::{Hmac, KeyInit, Mac};
        use sha2::Sha256;

        let mut mac =
            Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC can take any key size");
        mac.update(msg_id.as_bytes());
        mac.update(b".");
        mac.update(timestamp.to_string().as_bytes());
        mac.update(b".");
        mac.update(payload);
        base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }
}

impl DeliveryChannel for WebhookChannel {
    fn name(&self) -> &str {
        &self.name
    }

    fn deliver(&self, event: &SignalEvent) -> Result<()> {
        let envelope = CloudEvent::from_signal(event);
        let payload =
            serde_json::to_vec(&envelope).map_err(|e| SignalError::Serialization { source: e })?;

        debug!(
            url = %self.config.url,
            trigger_id = %event.trigger_id,
            "Delivering signal via webhook"
        );

        // Send delivery to the background thread via channel
        // instead of spawning a per-delivery OS thread.
        let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
        self.tx
            .send(DeliveryRequest {
                payload,
                reply: reply_tx,
            })
            .map_err(|_| SignalError::Internal("webhook background thread shut down".into()))?;

        let (status_code, response_body) = reply_rx.recv().map_err(|_| {
            SignalError::Internal("webhook background thread dropped reply".into())
        })??;

        if (200..300).contains(&status_code) {
            counter!("chronix_signal_delivered_total", "channel" => "webhook").increment(1);
            Ok(())
        } else {
            Err(SignalError::WebhookStatus {
                url: self.config.url.clone(),
                status: status_code,
                body: response_body,
            })
        }
    }
}

/// A webhook channel that builds itself on first delivery.
///
/// [`WebhookChannel::new`] resolves the target host — a network call, and the
/// channel is registered from `CREATE TRIGGER`, which must not do network I/O.
/// So the URL's syntactic check happens at parse time and resolution happens
/// here, on the first signal. A failure is retried on the next signal rather
/// than cached.
pub struct DeferredWebhookChannel {
    config: WebhookConfig,
    name: String,
    inner: RwLock<Option<Arc<WebhookChannel>>>,
}

impl DeferredWebhookChannel {
    /// Name a webhook target without connecting to it.
    #[must_use]
    pub fn new(config: WebhookConfig) -> Self {
        let name = format!("webhook:{}", config.url);
        Self {
            config,
            name,
            inner: RwLock::new(None),
        }
    }

    /// The built channel, building it if this is the first delivery.
    fn channel(&self) -> Result<Arc<WebhookChannel>> {
        if let Some(existing) = self.inner.read().clone() {
            return Ok(existing);
        }
        let mut slot = self.inner.write();
        // Another thread may have built it while this one waited.
        if let Some(existing) = slot.clone() {
            return Ok(existing);
        }
        let built = Arc::new(WebhookChannel::new(self.config.clone()).map_err(|e| {
            SignalError::InvalidConfig(format!("webhook channel for {}: {e}", self.config.url))
        })?);
        *slot = Some(Arc::clone(&built));
        Ok(built)
    }
}

impl DeliveryChannel for DeferredWebhookChannel {
    fn name(&self) -> &str {
        &self.name
    }

    fn deliver(&self, event: &SignalEvent) -> Result<()> {
        self.channel()?.deliver(event)
    }

    fn health_check(&self) -> Result<()> {
        self.channel().map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::signal::model::Severity;
    use std::collections::HashMap;

    fn test_signal(trigger_id: &str, measurement: &str, severity: Severity) -> SignalEvent {
        SignalEvent {
            delivery_targets: Vec::new(),
            event_id: uuid::Uuid::new_v4().to_string(),
            trigger_id: trigger_id.into(),
            trigger_name: format!("Trigger {trigger_id}"),
            measurement: measurement.into(),
            tags: Default::default(),
            timestamp: 1_700_000_000_000,
            signal_type: "test".into(),
            severity,
            value: 3.5,
            metadata: HashMap::new(),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn webhook_delivers_to_unreachable_returns_error() {
        // Loopback is a forbidden target by default, so this test has to say
        // it means it — which is the whole point of the flag being named.
        let config = WebhookConfig::new("http://127.0.0.1:1/hook", "my-secret")
            .with_timeout(Duration::from_secs(1))
            .allow_private_targets(true);
        let ch = WebhookChannel::new(config).expect("failed to build webhook client");
        let event = test_signal("t1", "cpu", Severity::Warning);
        // Real HTTP delivery to an unreachable host should return an error.
        let result = ch.deliver(&event);
        assert!(result.is_err(), "delivery to unreachable host should fail");
    }

    /// The default refuses the same target, and says how to mean it.
    #[test]
    fn a_webhook_channel_refuses_a_private_target_by_default() {
        let config = WebhookConfig::new("http://127.0.0.1:1/hook", "my-secret");
        let Err(err) = WebhookChannel::new(config) else {
            panic!("loopback must be refused unless asked for");
        };
        assert!(
            err.to_string().contains("allow_private_targets"),
            "the error must name the way out, got: {err}"
        );
    }

    #[test]
    fn webhook_standard_signature() {
        let sig = WebhookChannel::sign("secret", "msg_1", 1_700_000_000, b"hello");
        // base64 of a 32-byte HMAC-SHA256 digest, no padding stripped.
        assert_eq!(sig.len(), 44);
        // Deterministic.
        assert_eq!(
            sig,
            WebhookChannel::sign("secret", "msg_1", 1_700_000_000, b"hello")
        );
        // Every signed field changes the signature: the payload,
        assert_ne!(
            sig,
            WebhookChannel::sign("secret", "msg_1", 1_700_000_000, b"world")
        );
        // the message id (so one delivery's signature can't cover another's),
        assert_ne!(
            sig,
            WebhookChannel::sign("secret", "msg_2", 1_700_000_000, b"hello")
        );
        // the timestamp (so a captured request can't be replayed silently),
        assert_ne!(
            sig,
            WebhookChannel::sign("secret", "msg_1", 1_700_000_001, b"hello")
        );
        // and the key.
        assert_ne!(
            sig,
            WebhookChannel::sign("other", "msg_1", 1_700_000_000, b"hello")
        );
    }

    #[test]
    fn signal_event_wraps_in_a_cloudevents_envelope() {
        let event = test_signal("t1", "cpu", Severity::Critical);
        let envelope = CloudEvent::from_signal(&event);
        let json = serde_json::to_value(&envelope).unwrap();
        assert_eq!(json["specversion"], "1.0");
        assert_eq!(json["id"], event.event_id);
        assert_eq!(json["source"], "chronix:trigger/t1");
        assert_eq!(json["type"], "io.chronix.signal.fired");
        assert_eq!(json["data"]["trigger_id"], "t1");
        // `time` is the data point's own timestamp, RFC 3339, round-trippable.
        let time = json["time"].as_str().unwrap();
        let parsed: jiff::Timestamp = time.parse().unwrap();
        assert_eq!(parsed.as_nanosecond(), i128::from(event.timestamp));
    }

    #[test]
    fn webhook_config_builder() {
        let config = WebhookConfig::new("https://example.com", "s3cret")
            .with_timeout(Duration::from_secs(30))
            .with_header("Authorization", "Bearer token");
        assert_eq!(config.url, "https://example.com");
        assert_eq!(config.signing_secrets, vec!["s3cret".to_string()]);
        assert_eq!(config.timeout, Duration::from_secs(30));
        assert_eq!(config.headers.len(), 1);
    }
}

#[cfg(test)]
mod rotation_tests {
    use super::*;

    /// During a rotation both secrets verify, which is the whole point.
    ///
    /// Standard Webhooks makes `webhook-signature` a **space-delimited list**
    /// for exactly this: a sender signing with the old and the new secret can
    /// be updated before, after, or at the same time as its receivers. With
    /// one secret there is no window at all — every in-flight delivery fails
    /// the moment either side changes — which is how a routine rotation gets
    /// postponed until it is urgent.
    #[test]
    fn a_rotation_signs_with_every_active_secret() {
        let config = WebhookConfig::with_secrets(
            "https://example.test/hook",
            vec!["new-secret".to_string(), "old-secret".to_string()],
        );
        let header = config.signature_header("msg_1", 1_700_000_000, b"{}");

        let parts: Vec<&str> = header.split(' ').collect();
        assert_eq!(parts.len(), 2, "one signature per secret: {header}");

        // Each is the signature a receiver holding that one secret computes.
        for (part, secret) in parts.iter().zip(["new-secret", "old-secret"]) {
            let expected = format!(
                "v1,{}",
                WebhookChannel::sign(secret, "msg_1", 1_700_000_000, b"{}")
            );
            assert_eq!(*part, expected);
        }

        // A receiver that has only ever seen the old secret still verifies —
        // it looks for its own signature among the list.
        let old_only = format!(
            "v1,{}",
            WebhookChannel::sign("old-secret", "msg_1", 1_700_000_000, b"{}")
        );
        assert!(header.split(' ').any(|p| p == old_only));
    }

    /// The ordinary case is one secret and one signature.
    #[test]
    fn one_secret_produces_one_signature() {
        let config = WebhookConfig::new("https://example.test/hook", "only");
        let header = config.signature_header("m", 1, b"body");
        assert!(
            !header.contains(' '),
            "no list for a single secret: {header}"
        );
        assert!(header.starts_with("v1,"));
    }

    /// A signature covers the id and the timestamp, not the body alone.
    #[test]
    fn the_signature_binds_the_id_and_the_timestamp() {
        let config = WebhookConfig::new("https://example.test/hook", "k");
        let base = config.signature_header("m1", 100, b"body");
        assert_ne!(base, config.signature_header("m2", 100, b"body"));
        assert_ne!(base, config.signature_header("m1", 101, b"body"));
        assert_ne!(base, config.signature_header("m1", 100, b"other"));
    }
}
