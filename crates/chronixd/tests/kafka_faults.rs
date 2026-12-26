#![allow(clippy::unwrap_used, clippy::panic, clippy::large_futures)] // test code may unwrap
//! What the Kafka connector does when a broker it already joined turns on it.
//! Runs against krafka's in-process fake broker, so it needs no Docker.
#![cfg(feature = "kafka")]

use std::sync::Arc;
use std::time::Duration;

use chronix::Chronix;
use chronixd::connector::{ConnectorFormat, ConnectorStatus, IngestionConnector, KafkaConfig};
use chronixd::kafka::KafkaConsumer;
use krafka::Kafka;
use krafka::error::ErrorCode;
use krafka::producer::{Producer, Record};
use krafka::testing::{ApiKey, Control, FakeBroker, Fault};
use tempfile::TempDir;

const TOPIC: &str = "readings";

async fn setup() -> (FakeBroker, Producer, KafkaConsumer, TempDir) {
    let broker = FakeBroker::start().await.unwrap();
    broker.create_topic(TOPIC, 1);
    let producer = Kafka::builder(broker.bootstrap_servers())
        .connect()
        .await
        .unwrap()
        .producer()
        .build()
        .await
        .unwrap();
    let dir = TempDir::new().unwrap();
    let config = chronix_core::ChronixConfig::builder()
        .data_dir(dir.path())
        .build()
        .unwrap();
    let db = Arc::new(Chronix::open(config).unwrap());
    let config = KafkaConfig {
        namespace: "default".into(),
        brokers: broker.bootstrap_servers(),
        group_id: "chronix-faults".into(),
        topics: vec![TOPIC.into()],
        format: ConnectorFormat::LineProtocol,
        auto_offset_reset: "earliest".into(),
        topic_measurement_map: std::collections::HashMap::default(),
        sasl_mechanism: None,
        sasl_username: None,
        sasl_password: None,
        security_protocol: None,
        ca_cert: None,
        credential_file: None,
    };
    let consumer = KafkaConsumer::new(
        "faults",
        config,
        db,
        false,
        chronixd::rate_limit::NamespaceIngestLimiter::new(),
    );
    (broker, producer, consumer, dir)
}

async fn wait_points(consumer: &KafkaConsumer, points: u64) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while consumer.metrics().await.points_total < points {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never reached {points} points"));
}

/// A broker that refuses every fetch must not be asked again without a pause,
/// and ingestion resumes once it relents. The client logs such a refusal and
/// retries it without telling its caller, so the status cannot show it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_fetch_is_paced_and_recovered() {
    let (broker, producer, consumer, _dir) = setup().await;
    let _ = producer
        .send(Record::new(TOPIC, "cpu watts=1i 1000"))
        .await
        .unwrap();
    consumer.start().await.unwrap();
    wait_points(&consumer, 1).await;

    let fault = broker.inject(
        Fault::new(ApiKey::Fetch).then(Control::Error(ErrorCode::TopicAuthorizationFailed)),
    );
    fault.wait(1, Duration::from_secs(10)).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let hits = fault.hits();
    assert!(hits < 40, "{hits} refused fetches in two seconds");

    fault.remove();
    let _ = producer
        .send(Record::new(TOPIC, "cpu watts=2i 2000"))
        .await
        .unwrap();
    wait_points(&consumer, 2).await;
    consumer.stop().await.unwrap();
}

/// One record the database can never accept must not hold up the partition,
/// nor take the good records of its batch with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_that_can_never_be_stored_is_passed_over() {
    let (_broker, producer, consumer, _dir) = setup().await;
    for line in [
        "cpu watts=1i 1000",
        "cpu watts=2i 2000",
        "cpu watts=\"text\" 3000",
        "not line protocol",
        "cpu watts=4i 4000",
    ] {
        let _ = producer.send(Record::new(TOPIC, line)).await.unwrap();
    }
    consumer.start().await.unwrap();
    wait_points(&consumer, 3).await;
    let _ = producer
        .send(Record::new(TOPIC, "cpu watts=5i 5000"))
        .await
        .unwrap();
    wait_points(&consumer, 4).await;
    let metrics = consumer.metrics().await;
    assert_eq!(metrics.points_refused, 1);
    assert_eq!(metrics.decode_errors, 1);
    assert_eq!(consumer.status().await, ConnectorStatus::Running);
    consumer.stop().await.unwrap();
    assert_eq!(consumer.status().await, ConnectorStatus::Stopped);
}

/// A queue that was unreachable for a day delivers a day late. Nobody can
/// resend those records, so being late does not lose them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backlog_older_than_the_live_window_is_stored() {
    const HOUR: i64 = 3_600_000_000_000;
    let (_broker, producer, consumer, _dir) = setup().await;
    for hour in [48, 1, 2, 47] {
        let line = format!("cpu watts={hour}i {}", hour * HOUR);
        let _ = producer.send(Record::new(TOPIC, line)).await.unwrap();
    }
    consumer.start().await.unwrap();
    wait_points(&consumer, 4).await;
    assert_eq!(consumer.metrics().await.points_refused, 0);
    consumer.stop().await.unwrap();
}

/// A broker that has gone away is not a running connector.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_broker_that_goes_away_is_reported() {
    let (broker, producer, consumer, _dir) = setup().await;
    let _ = producer
        .send(Record::new(TOPIC, "cpu watts=1i 1000"))
        .await
        .unwrap();
    consumer.start().await.unwrap();
    wait_points(&consumer, 1).await;
    assert!(consumer.is_healthy().await);
    drop(producer);
    drop(broker);
    let noticed = tokio::time::timeout(Duration::from_secs(20), async {
        while consumer.is_healthy().await {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(noticed.is_ok(), "still {:?}", consumer.status().await);
    consumer.stop().await.unwrap();
}
