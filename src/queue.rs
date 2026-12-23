//! The [`Queue`] front door and the [`QueueBackend`] trait behind it.
//!
//! [`Queue`] owns an `Arc<dyn QueueBackend>` and a [`StatsTracker`]. Every
//! method here forwards to the backend and then moves whichever gauge the
//! call moved, so the counters follow the work without the backend having
//! to know they exist.
//!
//! [`QueueBackend`] is public because a backend outside this crate is meant
//! to work as well as the three inside it. See
//! [docs/writing-a-backend.md] for a complete worked implementation.
//!
//! [docs/writing-a-backend.md]: https://github.com/toxi-rs/toxi-queue/blob/main/docs/writing-a-backend.md

use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;
use crate::job::JobWrapper;
use crate::stats::StatsTracker;
use crate::Result;

pub use crate::memory::MemoryBackend;

/// What a backend did with a job it was told had failed.
///
/// Returned by [`QueueBackend::fail`] and passed straight through by
/// [`Queue::fail`]. The backend holds the attempt count, so the backend is
/// the only thing that can compare it to the job's `max_retries` and decide
/// between another attempt and the dead letter queue. A caller cannot work
/// it out from the wrapper it is holding, which was frozen at enqueue time.
///
/// [`Queue::fail`] moves `dead_letter_count` or `pending_count` on the
/// strength of this answer, so a backend that always reports `Requeued`
/// leaves `dead_letter_count` at zero however many jobs it retires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// Attempts remain, so it is back in the queue.
    Requeued,
    /// Out of attempts, so it is in the dead letter queue.
    DeadLettered,
    /// No job was in flight under that id. Nothing moved.
    Unknown,
}

/// Where jobs actually live.
///
/// Implemented here by [`MemoryBackend`](crate::MemoryBackend),
/// [`PostgresBackend`](crate::PostgresBackend) and
/// [`RedisBackend`](crate::RedisBackend), and meant to be implemented
/// outside this crate too: [`Queue::new`] takes an `Arc<dyn QueueBackend>`
/// and has no idea where it came from.
///
/// # The contract
///
/// A job is **in flight** from the moment [`dequeue`](Self::dequeue) hands
/// it out until [`complete`](Self::complete), [`fail`](Self::fail),
/// [`retry`](Self::retry) or
/// [`move_to_dead_letter`](Self::move_to_dead_letter) accounts for it.
/// Representing that state is the backend's job, because it is the state a
/// crashed worker leaves a job in and the state
/// [`reclaim`](Self::reclaim) has to find.
///
/// Four things every implementation has to get right:
///
/// - **Count the attempt in `dequeue`**, on handout, not on failure, and
///   not in both. The count is what decides when to give up.
/// - **Honour `priority` and `scheduled_at`.** Highest priority first among
///   the jobs that are due, oldest first within a priority.
/// - **`fail` reports which of three things happened.** See [`Failure`].
/// - **`reclaim` does what it says, or returns an error.** Never `Ok(0)`.
///
/// `clear` empties the queue and leaves the dead letter queue alone.
///
/// A complete worked implementation, and the contract tests to check one
/// against, are in [docs/writing-a-backend.md].
///
/// [docs/writing-a-backend.md]: https://github.com/toxi-rs/toxi-queue/blob/main/docs/writing-a-backend.md
#[async_trait]
pub trait QueueBackend: Send + Sync {
    /// Enqueue a job
    async fn enqueue(&self, job: JobWrapper) -> Result<()>;
    /// Dequeue the next available job
    async fn dequeue(&self) -> Result<Option<JobWrapper>>;
    /// Mark a job as completed
    async fn complete(&self, job_id: &str) -> Result<()>;
    /// Mark a job as failed, and say what became of it.
    ///
    /// The backend decides between another attempt and the dead letter
    /// queue, so it is the only thing that knows which gauge moved.
    async fn fail(&self, job_id: &str, error: String) -> Result<Failure>;
    /// Retry a job
    async fn retry(&self, job: JobWrapper) -> Result<()>;
    /// Move a job to the dead letter queue
    async fn move_to_dead_letter(&self, job: JobWrapper) -> Result<()>;
    /// List jobs in the dead letter queue
    async fn list_dead_letter(&self) -> Result<Vec<JobWrapper>>;
    /// Retry a job from the dead letter queue
    async fn retry_from_dead_letter(&self, job_id: &str) -> Result<()>;
    /// Return every job that has been running for longer than `older_than`
    /// to the pending state, and report how many moved.
    ///
    /// A job is in flight from the moment `dequeue` hands it out until
    /// `complete`, `fail`, `retry` or `move_to_dead_letter` accounts for
    /// it. A worker that dies in between leaves it there, and this is what
    /// gets it back. `older_than` is measured from the moment the job was
    /// handed out, so it must be longer than the slowest job the queue
    /// runs or a job still being worked on will be handed to someone else
    /// as well.
    ///
    /// Reclaiming does not itself count as an attempt: the attempt the job
    /// was handed out for is already counted, and the next `dequeue`
    /// counts the next one, so a job that is reclaimed over and over still
    /// runs out of attempts and reaches the dead letter queue.
    async fn reclaim(&self, older_than: Duration) -> Result<u64>;
    /// Clear all jobs from the queue
    async fn clear(&self) -> Result<()>;

    /// How many jobs are waiting to be handed out, counted in the store.
    ///
    /// Unlike [`QueueStats`](crate::QueueStats), which counts what this
    /// process did, this is the whole queue however many workers are on
    /// it, which is what an operator looking at a backlog wants. `None`
    /// means the backend does not offer the count, which is the default
    /// so that an implementation outside this crate need not grow one.
    async fn count_pending(&self) -> Result<Option<u64>> {
        Ok(None)
    }

    /// How many jobs are in flight, counted in the store. See
    /// [`count_pending`](Self::count_pending).
    async fn count_running(&self) -> Result<Option<u64>> {
        Ok(None)
    }
}

/// A queue: a backend, plus the counters that follow the work through it.
///
/// ```rust
/// # use std::sync::Arc;
/// # use toxi_queue::{MemoryBackend, Queue};
/// # fn main() {
/// let from_parts = Queue::new(Arc::new(MemoryBackend::new()));
/// let shorthand = Queue::memory();
/// # let _ = (from_parts, shorthand);
/// # }
/// ```
///
/// A [`Worker`](crate::Worker) takes an `Arc<Queue>`, and several workers
/// can share one. The statistics are per `Queue` and counted in this
/// process; see [`stats`](crate::stats).
pub struct Queue {
    backend: Arc<dyn QueueBackend>,
    stats: StatsTracker,
}

impl Queue {
    /// Create a new queue with the given backend
    pub fn new(backend: Arc<dyn QueueBackend>) -> Self {
        Self {
            backend,
            stats: StatsTracker::new(),
        }
    }

    /// Create a new queue backed by an in-memory backend
    pub fn memory() -> Self {
        Self::new(Arc::new(MemoryBackend::new()))
    }

    /// Enqueue a job and return its ID
    pub async fn enqueue(&self, job: JobWrapper) -> Result<String> {
        let job_id = job.id.clone();
        self.backend.enqueue(job).await?;
        self.stats.increment_enqueued().await;
        Ok(job_id)
    }

    /// Dequeue the next available job
    pub async fn dequeue(&self) -> Result<Option<JobWrapper>> {
        let job = self.backend.dequeue().await?;
        if job.is_some() {
            self.stats.mark_running().await;
        }
        Ok(job)
    }

    /// Mark a job as completed
    pub async fn complete(&self, job_id: &str) -> Result<()> {
        self.backend.complete(job_id).await?;
        self.stats.increment_processed().await;
        Ok(())
    }

    /// Mark a job as failed, and report whether it is going round again.
    pub async fn fail(&self, job_id: &str, error: String) -> Result<Failure> {
        let outcome = self.backend.fail(job_id, error).await?;
        match outcome {
            Failure::Requeued => self.stats.failed_requeued().await,
            Failure::DeadLettered => self.stats.failed_dead_lettered().await,
            Failure::Unknown => {}
        }
        Ok(outcome)
    }

    /// Retry a job
    pub async fn retry(&self, job: JobWrapper) -> Result<()> {
        self.backend.retry(job).await?;
        self.stats.increment_retried().await;
        Ok(())
    }

    /// Move a job to the dead letter queue
    pub async fn move_to_dead_letter(&self, job: JobWrapper) -> Result<()> {
        self.backend.move_to_dead_letter(job).await?;
        self.stats.increment_dead_letter().await;
        Ok(())
    }

    /// List jobs in the dead letter queue
    pub async fn list_dead_letter(&self) -> Result<Vec<JobWrapper>> {
        self.backend.list_dead_letter().await
    }

    /// Retry a job from the dead letter queue
    pub async fn retry_from_dead_letter(&self, job_id: &str) -> Result<()> {
        self.backend.retry_from_dead_letter(job_id).await
    }

    /// Return jobs that have been running for longer than `older_than` to
    /// the pending state, and report how many moved. See
    /// [`QueueBackend::reclaim`] for how to choose the window.
    pub async fn reclaim(&self, older_than: Duration) -> Result<u64> {
        let moved = self.backend.reclaim(older_than).await?;
        self.stats.mark_reclaimed(moved).await;
        Ok(moved)
    }

    /// Clear all jobs from the queue.
    ///
    /// The dead letter queue is not cleared, so `dead_letter_count` is
    /// carried over and the rest of the counters go back to zero.
    pub async fn clear(&self) -> Result<()> {
        self.backend.clear().await?;
        self.stats.reset_cleared().await;
        Ok(())
    }

    /// Get current queue statistics
    pub async fn get_stats(&self) -> crate::stats::QueueStats {
        self.stats.get_stats().await
    }

    /// Jobs waiting in the store, across every process on this queue.
    /// See [`QueueBackend::count_pending`].
    pub async fn count_pending(&self) -> Result<Option<u64>> {
        self.backend.count_pending().await
    }

    /// Jobs in flight in the store, across every process on this queue.
    /// See [`QueueBackend::count_running`].
    pub async fn count_running(&self) -> Result<Option<u64>> {
        self.backend.count_running().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::Job;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    struct TestJob {
        value: i32,
    }

    #[async_trait::async_trait]
    impl Job for TestJob {
        async fn perform(&self) -> crate::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_enqueue_dequeue() {
        let queue = Queue::memory();
        let job = JobWrapper::new(&TestJob { value: 42 }).unwrap();

        queue.enqueue(job).await.unwrap();
        let dequeued = queue.dequeue().await.unwrap();

        assert!(dequeued.is_some());
    }

    #[tokio::test]
    async fn a_retired_job_reaches_the_dead_letter_gauge() {
        let queue = Queue::memory();
        let mut job = JobWrapper::new(&TestJob { value: 1 }).unwrap();
        job.max_retries = 0;
        queue.enqueue(job).await.unwrap();
        let taken = queue.dequeue().await.unwrap().unwrap();

        let outcome = queue.fail(&taken.id, "nope".into()).await.unwrap();

        assert_eq!(outcome, Failure::DeadLettered);
        let stats = queue.get_stats().await;
        assert_eq!(stats.dead_letter_count, 1);
        assert_eq!(stats.total_failed, 1);
        assert_eq!(stats.running_count, 0);
        assert_eq!(stats.pending_count, 0);
    }

    #[tokio::test]
    async fn a_failure_with_attempts_left_goes_back_to_pending() {
        let queue = Queue::memory();
        let mut job = JobWrapper::new(&TestJob { value: 1 }).unwrap();
        job.max_retries = 3;
        queue.enqueue(job).await.unwrap();
        let taken = queue.dequeue().await.unwrap().unwrap();

        let outcome = queue.fail(&taken.id, "nope".into()).await.unwrap();

        assert_eq!(outcome, Failure::Requeued);
        let stats = queue.get_stats().await;
        assert_eq!(stats.dead_letter_count, 0);
        assert_eq!(stats.pending_count, 1);
        assert_eq!(stats.running_count, 0);
    }

    #[tokio::test]
    async fn clear_leaves_the_dead_letter_gauge_where_the_store_is() {
        let queue = Queue::memory();
        let mut job = JobWrapper::new(&TestJob { value: 1 }).unwrap();
        job.max_retries = 0;
        queue.enqueue(job).await.unwrap();
        let taken = queue.dequeue().await.unwrap().unwrap();
        queue.fail(&taken.id, "nope".into()).await.unwrap();

        queue.clear().await.unwrap();

        let stats = queue.get_stats().await;
        assert_eq!(queue.list_dead_letter().await.unwrap().len(), 1);
        assert_eq!(stats.dead_letter_count, 1);
        assert_eq!((stats.pending_count, stats.running_count), (0, 0));
        assert_eq!(stats.total_enqueued, 0);
    }

    #[tokio::test]
    async fn reclaim_moves_the_count_back_from_running_to_pending() {
        let queue = Queue::memory();
        queue
            .enqueue(JobWrapper::new(&TestJob { value: 1 }).unwrap())
            .await
            .unwrap();
        queue.dequeue().await.unwrap().unwrap();

        let before = queue.get_stats().await;
        assert_eq!((before.running_count, before.pending_count), (1, 0));

        assert_eq!(queue.reclaim(Duration::ZERO).await.unwrap(), 1);

        let after = queue.get_stats().await;
        assert_eq!((after.running_count, after.pending_count), (0, 1));
        assert_eq!(after.total_reclaimed, 1);
    }
}
