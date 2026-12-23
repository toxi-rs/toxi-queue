//! What the queue counts, and which call moves it.
//!
//! [`Queue`](crate::Queue) owns a [`StatsTracker`] and nudges it on every
//! call that moved a job. [`Queue::get_stats`](crate::Queue::get_stats)
//! takes a [`QueueStats`] snapshot.
//!
//! | Call | Effect |
//! |------|--------|
//! | `enqueue` | `total_enqueued` +1, `pending_count` +1 |
//! | `dequeue`, when it returns a job | `pending_count` -1, `running_count` +1 |
//! | `complete` | `total_processed` +1, `running_count` -1 |
//! | `fail` returning [`Requeued`](crate::Failure::Requeued) | `total_failed` +1, `running_count` -1, `pending_count` +1 |
//! | `fail` returning [`DeadLettered`](crate::Failure::DeadLettered) | `total_failed` +1, `running_count` -1, `dead_letter_count` +1 |
//! | `fail` returning [`Unknown`](crate::Failure::Unknown) | nothing moves |
//! | `retry` | `total_retried` +1, `running_count` -1, `pending_count` +1 |
//! | `move_to_dead_letter` | `dead_letter_count` +1, `running_count` -1 |
//! | `reclaim` returning n | `total_reclaimed` +n, `running_count` -n, `pending_count` +n |
//! | `clear` | everything back to zero but `dead_letter_count` |
//!
//! # These are this process's numbers
//!
//! They are counted here, by this [`Queue`](crate::Queue), as it makes the
//! calls. Nothing is read back from the backend. Two processes working one
//! Postgres queue each see their own half of the traffic, and a `Queue`
//! constructed fresh starts at zero over a queue that is already full. For
//! a figure that covers the whole queue, ask the store:
//! [`Queue::count_pending`](crate::Queue::count_pending) and
//! [`Queue::count_running`](crate::Queue::count_running).
//!
//! The three gauges saturate at zero rather than going negative, so they
//! are a good signal and a poor ledger. A `running_count` that only climbs
//! means jobs are being handed out and not accounted for, which is the
//! shape of workers dying mid-job; `total_reclaimed` climbing beside it
//! confirms it.
//!
//! `clear` empties the queue and leaves the dead letter queue alone, so it
//! leaves `dead_letter_count` alone too and zeroes the rest.

use std::sync::Arc;
use tokio::sync::RwLock;
use serde::{Deserialize, Serialize};

/// A snapshot of the counters. Five that only climb, three that move both ways.
///
/// ```rust
/// # use std::sync::Arc;
/// # use serde::{Deserialize, Serialize};
/// # use toxi_queue::{job::JobWrapper, Job, JobResult, Queue};
/// # #[derive(Serialize, Deserialize)] struct Ping;
/// # #[async_trait::async_trait] impl Job for Ping {
/// #     async fn perform(&self) -> JobResult { Ok(()) }
/// # }
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let queue = Arc::new(Queue::memory());
/// queue.enqueue(JobWrapper::new(&Ping)?).await?;
///
/// let stats = queue.get_stats().await;
/// assert_eq!((stats.total_enqueued, stats.pending_count), (1, 0 + 1));
///
/// let job = queue.dequeue().await?.expect("a job is waiting");
/// let stats = queue.get_stats().await;
/// assert_eq!((stats.pending_count, stats.running_count), (0, 1));
///
/// queue.complete(&job.id).await?;
/// let stats = queue.get_stats().await;
/// assert_eq!((stats.total_processed, stats.running_count), (1, 0));
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct QueueStats {
    /// Counter: calls to `enqueue` that succeeded.
    pub total_enqueued: u64,
    /// Counter: calls to `complete` that succeeded.
    pub total_processed: u64,
    /// Counter: calls to `fail` that moved a job, requeued or retired.
    pub total_failed: u64,
    /// Counter: calls to `retry` that succeeded.
    pub total_retried: u64,
    /// Counter: jobs put back to pending by `reclaim`, summed.
    pub total_reclaimed: u64,
    /// Gauge: enqueued or put back, and not yet handed out.
    pub pending_count: u64,
    /// Gauge: handed out by `dequeue` and not yet accounted for.
    pub running_count: u64,
    /// Gauge: retired to the dead letter queue.
    pub dead_letter_count: u64,
}

/// The counters behind a [`Queue`](crate::Queue), shared and `Clone`.
///
/// You rarely touch this directly: `Queue` nudges it for you. It is public
/// so a backend or a wrapper that moves jobs by some other route can keep
/// the numbers honest.
#[derive(Clone)]
pub struct StatsTracker {
    stats: Arc<RwLock<QueueStats>>,
}

impl StatsTracker {
    /// Create a new stats tracker
    pub fn new() -> Self {
        Self {
            stats: Arc::new(RwLock::new(QueueStats::default())),
        }
    }

    /// Increment the enqueued counter
    pub async fn increment_enqueued(&self) {
        let mut stats = self.stats.write().await;
        stats.total_enqueued += 1;
        stats.pending_count += 1;
    }

    /// Increment the processed counter
    pub async fn increment_processed(&self) {
        let mut stats = self.stats.write().await;
        stats.total_processed += 1;
        if stats.running_count > 0 {
            stats.running_count -= 1;
        }
    }

    /// Increment the failed counter
    pub async fn increment_failed(&self) {
        let mut stats = self.stats.write().await;
        stats.total_failed += 1;
        if stats.running_count > 0 {
            stats.running_count -= 1;
        }
    }

    /// Increment the retried counter. The job stops running and goes back
    /// to waiting, so the gauges move with it.
    pub async fn increment_retried(&self) {
        let mut stats = self.stats.write().await;
        stats.total_retried += 1;
        stats.running_count = stats.running_count.saturating_sub(1);
        stats.pending_count += 1;
    }

    /// A failed job that has attempts left. It stops running and goes
    /// back to waiting.
    pub async fn failed_requeued(&self) {
        let mut stats = self.stats.write().await;
        stats.total_failed += 1;
        stats.running_count = stats.running_count.saturating_sub(1);
        stats.pending_count += 1;
    }

    /// A failed job that is out of attempts. It stops running and lands in
    /// the dead letter queue.
    pub async fn failed_dead_lettered(&self) {
        let mut stats = self.stats.write().await;
        stats.total_failed += 1;
        stats.running_count = stats.running_count.saturating_sub(1);
        stats.dead_letter_count += 1;
    }

    /// Increment the dead letter counter
    pub async fn increment_dead_letter(&self) {
        let mut stats = self.stats.write().await;
        stats.dead_letter_count += 1;
        stats.running_count = stats.running_count.saturating_sub(1);
    }

    /// Account for `count` jobs put back to pending by a reclaim
    pub async fn mark_reclaimed(&self, count: u64) {
        if count == 0 {
            return;
        }
        let mut stats = self.stats.write().await;
        stats.total_reclaimed += count;
        stats.running_count = stats.running_count.saturating_sub(count);
        stats.pending_count += count;
    }

    /// Mark a job as running
    pub async fn mark_running(&self) {
        let mut stats = self.stats.write().await;
        if stats.pending_count > 0 {
            stats.pending_count -= 1;
        }
        stats.running_count += 1;
    }

    /// Get a snapshot of the current stats
    pub async fn get_stats(&self) -> QueueStats {
        self.stats.read().await.clone()
    }

    /// Reset all statistics to zero
    pub async fn reset(&self) {
        let mut stats = self.stats.write().await;
        *stats = QueueStats::default();
    }

    /// Reset everything a [`Queue::clear`](crate::Queue::clear) emptied.
    ///
    /// Clearing does not touch the dead letter queue, so the gauge over it
    /// is carried across rather than zeroed with the rest.
    pub async fn reset_cleared(&self) {
        let mut stats = self.stats.write().await;
        let dead_lettered = stats.dead_letter_count;
        *stats = QueueStats::default();
        stats.dead_letter_count = dead_lettered;
    }
}

impl Default for StatsTracker {
    fn default() -> Self {
        Self::new()
    }
}
