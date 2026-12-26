//! A bound on concurrently executing queries.
//!
//! SQL, PromQL and Flight SQL share one set of slots. A query waits for a slot
//! within its own deadline; past it, it is refused with `503` naming
//! `server.max_concurrent_queries`. The slot travels with the execution and
//! is released when the work ends — not when the client is answered — so an
//! abandoned query still counts until its operator stops. Writes, health and
//! discovery never take a slot.
//!
//! [`QueryLimits`] adds the deadline and the row ceiling, and runs a query
//! under all three. The deadline is one for the whole query: waiting for a
//! slot, executing and collecting the result.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use futures::StreamExt;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::ServerError;
use crate::http::sql_execution_error;

/// The shared slots.
#[derive(Debug, Clone)]
pub struct QuerySlots {
    semaphore: Arc<Semaphore>,
    capacity: usize,
}

/// One held slot. Dropping it frees the slot.
#[derive(Debug)]
pub struct QuerySlot {
    _permit: OwnedSemaphorePermit,
}

impl Drop for QuerySlot {
    fn drop(&mut self) {
        metrics::gauge!("chronix_query_slots_in_use").decrement(1.0);
    }
}

impl Default for QuerySlots {
    /// One slot per core but one, leaving a core for writes and health.
    fn default() -> Self {
        let cores = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
        Self::new(cores.saturating_sub(1))
    }
}

impl QuerySlots {
    /// `capacity` slots; `0` is treated as `1`.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            semaphore: Arc::new(Semaphore::new(capacity)),
            capacity,
        }
    }

    /// The slots for a server: `configured`, or — when it is `0` — one less
    /// than the database's parallelism budget, at least one.
    #[must_use]
    pub fn for_server(configured: usize, parallelism_budget: usize) -> Self {
        if configured > 0 {
            Self::new(configured)
        } else {
            Self::new(parallelism_budget.saturating_sub(1))
        }
    }

    /// How many queries may execute at once.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Waits for a slot, for at most `deadline` (`Duration::ZERO` waits as
    /// long as it takes).
    ///
    /// # Errors
    ///
    /// [`ServerError::QuerySlotsBusy`] if every slot stayed busy past the
    /// deadline.
    pub async fn acquire(&self, deadline: Duration) -> Result<QuerySlot, ServerError> {
        let wait = Arc::clone(&self.semaphore).acquire_owned();
        let permit = if deadline.is_zero() {
            wait.await
        } else {
            match tokio::time::timeout(deadline, wait).await {
                Ok(permit) => permit,
                Err(_) => {
                    metrics::counter!("chronix_query_slot_wait_timeouts_total").increment(1);
                    return Err(ServerError::QuerySlotsBusy {
                        waited: deadline,
                        capacity: self.capacity,
                    });
                }
            }
        }
        // The semaphore is never closed.
        .map_err(|_| ServerError::Internal("query slots closed".into()))?;
        metrics::gauge!("chronix_query_slots_in_use").increment(1.0);
        Ok(QuerySlot { _permit: permit })
    }
}

/// The bounds a query runs under.
#[derive(Debug, Clone)]
pub struct QueryLimits {
    /// Slots shared with every other query.
    pub slots: QuerySlots,
    /// The whole query's deadline (`Duration::ZERO`: none).
    pub timeout: Duration,
    /// The most rows a result may have (`0`: no ceiling).
    pub max_rows: usize,
}

impl Default for QueryLimits {
    /// What `chronixd` uses when its configuration sets nothing.
    fn default() -> Self {
        Self {
            slots: QuerySlots::default(),
            timeout: Duration::from_secs(30),
            max_rows: 100_000,
        }
    }
}

/// What a SQL query answered.
#[derive(Debug)]
pub struct SqlResult {
    /// The columns, also when there are no rows.
    pub schema: SchemaRef,
    /// The rows, at most [`QueryLimits::max_rows`].
    pub batches: Vec<RecordBatch>,
    /// Whether that ceiling left rows out.
    pub truncated: bool,
}

impl QueryLimits {
    /// Execute a planned SQL query.
    ///
    /// # Errors
    ///
    /// Returns the query's own error, [`ServerError::QuerySlotsBusy`], or
    /// [`ServerError::QueryTimeout`]. Passing the deadline drops the
    /// execution, which stops it.
    pub async fn sql(
        &self,
        df: datafusion::dataframe::DataFrame,
    ) -> Result<SqlResult, ServerError> {
        let started = Instant::now();
        let _slot = self.slots.acquire(self.timeout).await?;
        let run = async {
            let mut stream = df.execute_stream().await.map_err(sql_execution_error)?;
            let mut result = SqlResult {
                schema: stream.schema(),
                batches: Vec::new(),
                truncated: false,
            };
            let mut room = if self.max_rows == 0 {
                usize::MAX
            } else {
                self.max_rows
            };
            while let Some(batch) = stream.next().await {
                let batch = batch.map_err(sql_execution_error)?;
                if batch.num_rows() > room {
                    metrics::counter!("chronix_sql_results_truncated_total").increment(1);
                    result.batches.push(batch.slice(0, room));
                    result.truncated = true;
                    break;
                }
                room -= batch.num_rows();
                result.batches.push(batch);
            }
            Ok(result)
        };
        if self.timeout.is_zero() {
            return run.await;
        }
        tokio::time::timeout(self.timeout.saturating_sub(started.elapsed()), run)
            .await
            .unwrap_or_else(|_| Err(self.timed_out("server.sql_query_timeout_secs")))
    }

    /// Run a blocking read. Its slot is freed when `work` ends, which can be
    /// after the caller was told of a timeout: a thread cannot be stopped
    /// from outside, so `work` has to look at a deadline of its own.
    ///
    /// # Errors
    ///
    /// Returns `work`'s error, [`ServerError::QuerySlotsBusy`], or
    /// [`ServerError::QueryTimeout`] naming `setting`.
    pub async fn blocking<T: Send + 'static>(
        &self,
        setting: &'static str,
        work: impl FnOnce() -> Result<T, ServerError> + Send + 'static,
    ) -> Result<T, ServerError> {
        let started = Instant::now();
        let slot = self.slots.acquire(self.timeout).await?;
        let task = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            work()
        });
        let joined = if self.timeout.is_zero() {
            task.await
        } else {
            tokio::time::timeout(self.timeout.saturating_sub(started.elapsed()), task)
                .await
                .map_err(|_| self.timed_out(setting))?
        };
        joined.map_err(|e| ServerError::Internal(e.to_string()))?
    }

    fn timed_out(&self, setting: &'static str) -> ServerError {
        ServerError::QueryTimeout {
            timeout: self.timeout,
            setting,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_query_waits_for_a_slot_and_is_refused_past_its_deadline() {
        let slots = QuerySlots::new(1);
        let held = slots.acquire(Duration::ZERO).await.unwrap();
        let err = slots.acquire(Duration::from_millis(20)).await.unwrap_err();
        assert!(
            err.to_string().contains("server.max_concurrent_queries"),
            "{err}"
        );
        drop(held);
        assert!(slots.acquire(Duration::from_millis(20)).await.is_ok());
    }

    /// The caller hears of the timeout in time and is told which setting to
    /// raise; the slot stays taken until the thread is done.
    #[tokio::test]
    async fn a_blocking_read_past_its_deadline_names_the_setting() {
        let limits = QueryLimits {
            slots: QuerySlots::new(1),
            timeout: Duration::from_millis(20),
            max_rows: 0,
        };
        let (finish, wait) = std::sync::mpsc::channel::<()>();
        let err = limits
            .blocking("server.prom_query_timeout_secs", move || {
                let _ = wait.recv();
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(matches!(err, ServerError::QueryTimeout { .. }), "{err}");
        assert!(
            err.to_string().contains("server.prom_query_timeout_secs"),
            "{err}"
        );
        assert!(
            limits
                .slots
                .acquire(Duration::from_millis(20))
                .await
                .is_err(),
            "the thread is still working"
        );
        finish.send(()).unwrap();
        assert!(limits.slots.acquire(Duration::ZERO).await.is_ok());
    }

    #[test]
    fn zero_derives_from_the_budget_and_never_reaches_zero() {
        assert_eq!(QuerySlots::for_server(0, 8).capacity(), 7);
        assert_eq!(QuerySlots::for_server(0, 1).capacity(), 1);
        assert_eq!(QuerySlots::for_server(3, 8).capacity(), 3);
    }
}
