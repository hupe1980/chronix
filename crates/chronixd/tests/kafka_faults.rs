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
    setup_topics(&[TOPIC]).await
}

async fn setup_topics(topics: &[&str]) -> (FakeBroker, Producer, KafkaConsumer, TempDir) {
    let broker = FakeBroker::start().await.unwrap();
    for topic in topics {
        broker.create_topic(topic, 1);
    }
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
        topics: topics.iter().map(ToString::to_string).collect(),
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

async fn wait_status(consumer: &KafkaConsumer, what: &str, is: impl Fn(&ConnectorStatus) -> bool) {
    let reached = tokio::time::timeout(Duration::from_secs(60), async {
        while !is(&consumer.status().await) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        reached.is_ok(),
        "never {what}: {:?}",
        consumer.status().await
    );
}

/// A broker that refuses every fetch must not be asked again without a pause,
/// the status names the refusal until it is lifted, and ingestion resumes then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_fetch_is_reported_paced_and_recovered() {
    let (broker, producer, consumer, _dir) = setup().await;
    let _ = producer
        .send(Record::new(TOPIC, "cpu watts=1i 1000"))
        .await
        .unwrap();
    consumer.start().await.unwrap();
    wait_points(&consumer, 1).await;
    wait_status(&consumer, "running", |s| *s == ConnectorStatus::Running).await;

    let fault = broker.inject(
        Fault::new(ApiKey::Fetch).then(Control::Error(ErrorCode::TopicAuthorizationFailed)),
    );
    fault.wait(1, Duration::from_secs(10)).await.unwrap();
    wait_status(&consumer, "reconnecting", |s| {
        *s == ConnectorStatus::Reconnecting
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let hits = fault.hits();
    assert!(hits < 40, "{hits} refused fetches in two seconds");
    // Quiet polls between two refusals are not a recovery.
    for _ in 0..50 {
        assert!(!consumer.is_healthy().await);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    fault.remove();
    let _ = producer
        .send(Record::new(TOPIC, "cpu watts=2i 2000"))
        .await
        .unwrap();
    wait_points(&consumer, 2).await;
    wait_status(&consumer, "healthy again", |s| {
        matches!(s, ConnectorStatus::Running | ConnectorStatus::Idle)
    })
    .await;
    consumer.stop().await.unwrap();
}

/// A topic the connector may not read is reported, from the first poll on,
/// and does not hold up the ones it may.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_topic_without_read_access_does_not_stop_the_others() {
    let (broker, producer, consumer, _dir) = setup_topics(&[TOPIC, "secret"]).await;
    let only_describe = [krafka::admin::AclOperation::Describe]
        .into_iter()
        .collect();
    assert!(broker.set_topic_authorized_operations("secret", Some(only_describe)));
    consumer.start().await.unwrap();
    wait_status(&consumer, "reconnecting", |s| {
        *s == ConnectorStatus::Reconnecting
    })
    .await;
    let start = std::time::Instant::now();
    for i in 1..=20 {
        let line = format!("cpu watts={i}i {i}000");
        let _ = producer.send(Record::new(TOPIC, line)).await.unwrap();
        wait_points(&consumer, i).await;
    }
    assert!(start.elapsed() < Duration::from_secs(10), "{start:?}");
    assert!(!consumer.is_healthy().await);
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
