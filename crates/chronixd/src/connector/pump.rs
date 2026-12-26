//! What every ingestion connector does the same way: run one task, say what
//! it is doing, and hand its points to the database.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use chronix::Chronix;
#[cfg(any(feature = "kafka", feature = "mqtt"))]
use chronix::prelude::Point;
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::warn;

use super::{ConnectorMetrics, ConnectorStatus, PartitionLag};
#[cfg(any(feature = "kafka", feature = "mqtt"))]
use crate::error::ServerError;
use crate::rate_limit::NamespaceIngestLimiter;
#[cfg(any(feature = "kafka", feature = "mqtt"))]
use crate::util::WriteMode;

/// Ceiling on one batch write, so a stalled insert cannot pin the task.
#[cfg_attr(not(any(feature = "kafka", feature = "mqtt")), allow(dead_code))]
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);
/// How long `stop` waits for the batch in hand.
const STOP_TIMEOUT: Duration = Duration::from_secs(10);

/// A connector's task, state and counters.
#[cfg_attr(not(any(feature = "kafka", feature = "mqtt")), allow(dead_code))]
pub(crate) struct Pump {
    name: String,
    kind: &'static str,
    db: Arc<Chronix>,
    /// Set on multi-tenant servers, where an untagged point would be stored
    /// and unreachable.
    namespace: Option<String>,
    ingest: NamespaceIngestLimiter,
    state: Mutex<ConnectorStatus>,
    task: Mutex<Option<(watch::Sender<bool>, JoinHandle<()>)>>,
    messages: AtomicU64,
    points: AtomicU64,
    decode_errors: AtomicU64,
    points_refused: AtomicU64,
    lag: Mutex<Vec<PartitionLag>>,
    started_at: Instant,
}

impl Pump {
    pub(crate) fn new(
        name: &str,
        kind: &'static str,
        db: Arc<Chronix>,
        namespace: Option<String>,
        ingest: NamespaceIngestLimiter,
    ) -> Self {
        Self {
            name: name.to_owned(),
            kind,
            db,
            namespace,
            ingest,
            state: Mutex::new(ConnectorStatus::Stopped),
            task: Mutex::new(None),
            messages: AtomicU64::new(0),
            points: AtomicU64::new(0),
            decode_errors: AtomicU64::new(0),
            points_refused: AtomicU64::new(0),
            lag: Mutex::new(Vec::new()),
            started_at: Instant::now(),
        }
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn kind(&self) -> &'static str {
        self.kind
    }

    #[cfg(test)]
    pub(crate) fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    #[cfg(test)]
    pub(crate) fn db(&self) -> &Arc<Chronix> {
        &self.db
    }

    /// Run `body` as this connector's task. Does nothing while one is running.
    #[cfg_attr(not(any(feature = "kafka", feature = "mqtt")), allow(dead_code))]
    pub(crate) fn start<F>(&self, body: impl FnOnce(Cancel) -> F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut task = self.task.lock();
        if task.as_ref().is_some_and(|(_, t)| !t.is_finished()) {
            return;
        }
        // Nothing has reached the broker yet. The task says when it has.
        self.set_state(ConnectorStatus::Reconnecting);
        for name in [
            "chronix_connector_messages_total",
            "chronix_connector_points_total",
            "chronix_connector_decode_errors_total",
            "chronix_connector_points_refused_total",
        ] {
            metrics::counter!(name, "connector" => self.name.clone()).increment(0);
        }
        let (stop, stopped) = watch::channel(false);
        *task = Some((stop, tokio::spawn(body(Cancel(stopped)))));
    }

    /// Ask the task to stop and wait for the batch it has in hand.
    pub(crate) async fn stop(&self) {
        let task = self.task.lock().take();
        if let Some((stop, mut handle)) = task {
            let _ = stop.send(true);
            if tokio::time::timeout(STOP_TIMEOUT, &mut handle)
                .await
                .is_err()
            {
                warn!(name = %self.name, "connector did not stop in time; abandoning its batch");
                handle.abort();
            }
        }
        self.set_state(ConnectorStatus::Stopped);
        self.lag.lock().clear();
    }

    pub(crate) fn partition_lag(&self) -> Vec<PartitionLag> {
        self.lag.lock().clone()
    }

    pub(crate) fn set_state(&self, next: ConnectorStatus) {
        *self.state.lock() = next;
    }

    pub(crate) fn status(&self) -> ConnectorStatus {
        let died = self
            .task
            .lock()
            .as_ref()
            .is_some_and(|(_, t)| t.is_finished());
        if died {
            return ConnectorStatus::Failed("the connector task ended unexpectedly".into());
        }
        self.state.lock().clone()
    }

    pub(crate) fn metrics(&self) -> ConnectorMetrics {
        let points_total = self.points.load(Ordering::Relaxed);
        ConnectorMetrics {
            messages_total: self.messages.load(Ordering::Relaxed),
            points_total,
            decode_errors: self.decode_errors.load(Ordering::Relaxed),
            points_refused: self.points_refused.load(Ordering::Relaxed),
            lag: self.lag.lock().iter().map(|p| p.lag).reduce(|a, b| a + b),
            throughput: super::throughput(points_total, self.started_at),
        }
    }
}

#[cfg(any(feature = "kafka", feature = "mqtt"))]
impl Pump {
    fn count(&self, counter: &AtomicU64, metric: &'static str, n: u64) -> u64 {
        metrics::counter!(metric, "connector" => self.name.clone()).increment(n);
        counter.fetch_add(n, Ordering::Relaxed) + n
    }

    pub(crate) fn received(&self) {
        self.count(&self.messages, "chronix_connector_messages_total", 1);
    }

    #[cfg_attr(not(feature = "kafka"), allow(dead_code))]
    pub(crate) fn set_lag(&self, partitions: Vec<PartitionLag>) {
        *self.lag.lock() = partitions;
    }

    /// Count a message that cannot be parsed. The log carries the first, and
    /// then ever fewer, so a topic full of them does not fill the disk.
    pub(crate) fn undecodable(&self, origin: &str, error: &ServerError) {
        let total = self.count(
            &self.decode_errors,
            "chronix_connector_decode_errors_total",
            1,
        );
        if total.is_power_of_two() {
            warn!(name = %self.name, origin, %error, total, "connector message cannot be decoded");
        }
    }

    /// Store every point that can be stored.
    ///
    /// A queue redelivers what is not acknowledged, so the two ways to fail
    /// need opposite answers. A point the database will never accept — a
    /// field of another type, a timestamp in the future — is counted, logged
    /// and passed over, on its own: the points around it are stored.
    /// Anything else is a condition that clears, and is an error here, so
    /// that the caller does not acknowledge the messages.
    ///
    /// # Errors
    ///
    /// The transient condition that stopped the write. Writing the same
    /// points again is safe.
    pub(crate) async fn write(&self, points: Vec<Point>) -> Result<(), ServerError> {
        // Halving finds one bad point in a batch in a logarithmic number of
        // writes instead of one per point.
        let mut batches = vec![points];
        while let Some(mut batch) = batches.pop() {
            if batch.is_empty() {
                continue;
            }
            let error = match self.write_batch(batch.clone()).await {
                Ok(()) => continue,
                Err(ServerError::NamespaceRateLimited { retry_after_ms, .. }) => {
                    tokio::time::sleep(Duration::from_millis(retry_after_ms.max(1))).await;
                    batches.push(batch);
                    continue;
                }
                Err(e) if e.is_permanent() => e,
                Err(e) => return Err(e),
            };
            if batch.len() == 1 {
                self.refused(1, &error.to_string());
                continue;
            }
            let rest = batch.split_off(batch.len() / 2);
            batches.push(rest);
            batches.push(batch);
        }
        Ok(())
    }

    async fn write_batch(&self, points: Vec<Point>) -> Result<(), ServerError> {
        let offered = points.len();
        let written = crate::util::insert_batch_with_mode(
            &self.db,
            &self.ingest,
            self.namespace.as_deref(),
            points,
            WRITE_TIMEOUT,
            WriteMode::Replay,
        )
        .await;
        let accepted = match written {
            Ok(()) => offered,
            Err(ServerError::PartialWrite {
                accepted,
                rejected,
                reason,
            }) => {
                self.refused(rejected as u64, reason.trim_start_matches(": "));
                accepted
            }
            Err(e) => return Err(e),
        };
        self.count(
            &self.points,
            "chronix_connector_points_total",
            accepted as u64,
        );
        Ok(())
    }

    fn refused(&self, n: u64, reason: &str) {
        let before = self.points_refused.load(Ordering::Relaxed);
        let total = self.count(
            &self.points_refused,
            "chronix_connector_points_refused_total",
            n,
        );
        // One line per doubling, as for undecodable messages.
        if before.checked_ilog2() != total.checked_ilog2() {
            warn!(name = %self.name, reason, total, "connector points refused by the database");
        }
    }
}

/// Resolves once the connector is asked to stop.
#[cfg_attr(not(any(feature = "kafka", feature = "mqtt")), allow(dead_code))]
#[derive(Clone)]
pub(crate) struct Cancel(watch::Receiver<bool>);

#[cfg(any(feature = "kafka", feature = "mqtt"))]
impl Cancel {
    pub(crate) async fn requested(&mut self) {
        // A dropped sender means the connector itself is gone.
        let _ = self.0.wait_for(|stop| *stop).await;
    }

    /// Wait for `delay`; `false` if asked to stop meanwhile.
    pub(crate) async fn sleep(&mut self, delay: Duration) -> bool {
        tokio::select! {
            () = self.requested() => false,
            () = tokio::time::sleep(delay) => true,
        }
    }
}

/// The pauses between attempts at a failing broker, and what the status says
/// meanwhile.
#[cfg(any(feature = "kafka", feature = "mqtt"))]
#[derive(Default)]
pub(crate) struct Backoff {
    attempts: u32,
}

#[cfg(any(feature = "kafka", feature = "mqtt"))]
impl Backoff {
    const MIN: Duration = Duration::from_millis(250);
    const MAX: Duration = Duration::from_secs(30);
    /// About thirty seconds of failure: long enough not to fire while a
    /// broker that is starting beside us still refuses. Retrying continues.
    const ATTEMPTS_BEFORE_FAILED: u32 = 8;

    /// Record a failure and return how long to wait before the next attempt.
    pub(crate) fn failed(&mut self, pump: &Pump, reason: &str) -> Duration {
        self.attempts = self.attempts.saturating_add(1);
        let attempts = self.attempts;
        if attempts >= Self::ATTEMPTS_BEFORE_FAILED {
            tracing::error!(name = %pump.name, attempts, reason, "connector still failing");
            pump.set_state(ConnectorStatus::Failed(reason.to_owned()));
        } else {
            warn!(name = %pump.name, attempts, reason, "connector failed, retrying");
            pump.set_state(ConnectorStatus::Reconnecting);
        }
        (Self::MIN * 2u32.saturating_pow(attempts.min(16) - 1)).min(Self::MAX)
    }

    pub(crate) fn succeeded(&mut self) {
        self.attempts = 0;
    }

    pub(crate) fn is_failing(&self) -> bool {
        self.attempts > 0
    }
}
