#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test code may unwrap
//! What the MQTT connector does when its broker restarts, refuses it, or
//! delivers something that cannot be stored. The broker here is a few dozen
//! lines speaking MQTT 3.1.1 over a socket, so it needs no Docker and can
//! misbehave on request.
#![cfg(feature = "mqtt")]

use std::sync::Arc;
use std::time::Duration;

use chronix::Chronix;
use chronixd::connector::{ConnectorFormat, ConnectorStatus, IngestionConnector, MqttConfig};
use chronixd::mqtt::MqttSubscriber;
use chronixd::rate_limit::NamespaceIngestLimiter;
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

const CONNECT: u8 = 1;
const PUBACK: u8 = 4;
const SUBSCRIBE: u8 = 8;
const REFUSED: u8 = 0x80;

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

/// One accepted connection, past its handshake.
struct Session {
    socket: Box<dyn Stream>,
    clean: bool,
    /// The connector subscribed on this connection.
    subscribed: bool,
}

impl Session {
    /// Accept a connection and answer its CONNECT; answer its SUBSCRIBE with
    /// `code` if it sends one within a second.
    async fn accept(listener: &TcpListener, code: u8) -> Self {
        let (socket, _) = tokio::time::timeout(Duration::from_secs(15), listener.accept())
            .await
            .expect("the connector never connected")
            .unwrap();
        Self::greet(Box::new(socket), code).await
    }

    async fn greet(socket: Box<dyn Stream>, code: u8) -> Self {
        let mut session = Self {
            socket,
            clean: true,
            subscribed: false,
        };
        let (kind, body) = session.read().await.unwrap();
        assert_eq!(kind >> 4, CONNECT);
        session.clean = body[7] & 0b10 != 0;
        session.socket.write_all(&[0x20, 2, 0, 0]).await.unwrap();
        if let Ok(Some((kind, body))) =
            tokio::time::timeout(Duration::from_secs(1), session.read()).await
        {
            assert_eq!(kind >> 4, SUBSCRIBE);
            session
                .socket
                .write_all(&[0x90, 3, body[0], body[1], code])
                .await
                .unwrap();
            session.subscribed = true;
        }
        session
    }

    async fn read(&mut self) -> Option<(u8, Vec<u8>)> {
        let kind = self.socket.read_u8().await.ok()?;
        let (mut length, mut shift) = (0usize, 0);
        loop {
            let byte = self.socket.read_u8().await.ok()?;
            length |= usize::from(byte & 0x7f) << shift;
            shift += 7;
            if byte & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0; length];
        self.socket.read_exact(&mut body).await.ok()?;
        Some((kind, body))
    }

    /// Publish at QoS 1.
    async fn publish(&mut self, id: u8, payload: &str) {
        let topic = b"site/power";
        let length = 2 + topic.len() + 2 + payload.len();
        let mut packet = vec![0x32, u8::try_from(length).unwrap(), 0, 10];
        packet.extend_from_slice(topic);
        packet.extend_from_slice(&[0, id]);
        packet.extend_from_slice(payload.as_bytes());
        self.socket.write_all(&packet).await.unwrap();
    }

    /// The id of the next acknowledged message, or `None` after `wait`.
    async fn acknowledged(&mut self, wait: Duration) -> Option<u8> {
        tokio::time::timeout(wait, async {
            loop {
                let (kind, body) = self.read().await?;
                if kind >> 4 == PUBACK {
                    return Some(body[1]);
                }
            }
        })
        .await
        .ok()
        .flatten()
    }
}

async fn setup() -> (TcpListener, Arc<Chronix>, MqttSubscriber, TempDir) {
    setup_with(|_| ()).await
}

async fn setup_with(
    adjust: impl FnOnce(&mut MqttConfig),
) -> (TcpListener, Arc<Chronix>, MqttSubscriber, TempDir) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = TempDir::new().unwrap();
    let config = chronix_core::ChronixConfig::builder()
        .data_dir(dir.path())
        .build()
        .unwrap();
    let db = Arc::new(Chronix::open(config).unwrap());
    let mut config = MqttConfig {
        namespace: "default".into(),
        broker: "127.0.0.1".into(),
        port: Some(listener.local_addr().unwrap().port()),
        client_id: "faults".into(),
        topics: vec!["site/#".into()],
        qos: 1,
        format: ConnectorFormat::Json,
        tls: false,
        ca_cert: None,
        client_cert: None,
        client_key: None,
        username: None,
        password: None,
        credential_file: None,
        topic_measurement_map: std::collections::HashMap::default(),
    };
    adjust(&mut config);
    let subscriber = MqttSubscriber::new(
        "faults",
        config,
        db.clone(),
        false,
        NamespaceIngestLimiter::new(),
    );
    (listener, db, subscriber, dir)
}

const SOON: Duration = Duration::from_secs(10);

/// A broker that restarts without its sessions accepts the connection and
/// delivers nothing until it is asked again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reconnect_subscribes_again_and_keeps_the_session() {
    let (listener, _db, subscriber, _dir) = setup().await;
    subscriber.start().await.unwrap();
    let mut first = Session::accept(&listener, 1).await;
    assert!(first.subscribed);
    assert!(!first.clean, "a clean session loses what arrives meanwhile");
    first
        .publish(1, r#"{"fields":{"w":1.0},"timestamp":1000}"#)
        .await;
    assert_eq!(first.acknowledged(SOON).await, Some(1));
    drop(first);

    let mut second = Session::accept(&listener, 1).await;
    assert!(
        second.subscribed,
        "the second connection was not subscribed"
    );
    second
        .publish(2, r#"{"fields":{"w":2.0},"timestamp":2000}"#)
        .await;
    assert_eq!(second.acknowledged(SOON).await, Some(2));
    assert_eq!(subscriber.metrics().await.points_total, 2);
    assert_eq!(subscriber.status().await, ConnectorStatus::Running);
    subscriber.stop().await.unwrap();
}

/// An acknowledgement is a promise that the points are durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_that_was_not_stored_is_not_acknowledged() {
    let (listener, db, subscriber, _dir) = setup().await;
    subscriber.start().await.unwrap();
    let mut session = Session::accept(&listener, 1).await;
    db.close().unwrap();
    session
        .publish(1, r#"{"fields":{"w":1.0},"timestamp":1000}"#)
        .await;
    assert_eq!(session.acknowledged(Duration::from_secs(2)).await, None);
    assert!(!subscriber.is_healthy().await);
    subscriber.stop().await.unwrap();
}

/// What can never be stored is acknowledged and counted, or the broker would
/// send it for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_that_can_never_be_stored_is_counted_and_released() {
    let (listener, _db, subscriber, _dir) = setup().await;
    subscriber.start().await.unwrap();
    let mut session = Session::accept(&listener, 1).await;
    for (id, payload) in [
        (1, r#"{"fields":{"w":1.0},"timestamp":1000}"#),
        (2, "not json"),
        (3, r#"{"fields":{"w":"text"},"timestamp":3000}"#),
    ] {
        session.publish(id, payload).await;
        assert_eq!(session.acknowledged(SOON).await, Some(id));
    }
    let metrics = subscriber.metrics().await;
    assert_eq!(
        (
            metrics.messages_total,
            metrics.points_total,
            metrics.decode_errors,
            metrics.points_refused
        ),
        (3, 1, 1, 1)
    );
    subscriber.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_subscription_is_not_reported_as_running() {
    let (listener, _db, subscriber, _dir) = setup().await;
    subscriber.start().await.unwrap();
    let _session = Session::accept(&listener, REFUSED).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let status = subscriber.status().await;
    assert!(
        matches!(&status, ConnectorStatus::Failed(why) if why.contains("site/#")),
        "{status:?}"
    );
    subscriber.stop().await.unwrap();
}

/// Over TLS the connector verifies the broker against `ca_cert` and stores
/// what it sends; a broker it cannot verify never sees its CONNECT.
#[tokio::test]
async fn tls_reaches_a_verified_broker_and_no_other() {
    use tokio_rustls::TlsAcceptor;
    use tokio_rustls::rustls::{ServerConfig, pki_types::PrivateKeyDer};

    chronixd::tls::ensure_crypto_provider();
    let broker = || {
        let made = rcgen::generate_simple_self_signed(["127.0.0.1".to_string()]).unwrap();
        let key = PrivateKeyDer::try_from(made.signing_key.serialize_der()).unwrap();
        let config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![made.cert.der().clone()], key)
            .unwrap();
        (TlsAcceptor::from(Arc::new(config)), made.cert.pem())
    };
    let (trusted, pem) = broker();
    let (stranger, _) = broker();

    let files = TempDir::new().unwrap();
    let ca = files.path().join("ca.pem");
    std::fs::write(&ca, pem).unwrap();
    let (listener, db, subscriber, _dir) = setup_with(|c| c.ca_cert = Some(ca)).await;
    subscriber.start().await.unwrap();

    let (socket, _) = tokio::time::timeout(SOON, listener.accept())
        .await
        .expect("the connector never connected")
        .unwrap();
    assert!(
        stranger.accept(socket).await.is_err(),
        "the connector accepted a certificate its CA did not issue"
    );

    let (socket, _) = tokio::time::timeout(SOON, listener.accept())
        .await
        .expect("the connector never came back")
        .unwrap();
    let socket = trusted.accept(socket).await.unwrap();
    let mut session = Session::greet(Box::new(socket), 1).await;
    session
        .publish(
            7,
            r#"{"fields": {"w": 230.5}, "timestamp": 1700000000000000000}"#,
        )
        .await;
    assert_eq!(session.acknowledged(SOON).await, Some(7));
    assert_eq!(db.statistics().series_count, 1);
    subscriber.stop().await.unwrap();
}
