use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;
use crate::job::JobWrapper;
use crate::stats::StatsTracker;
use crate::Result;

pub use crate::memory::MemoryBackend;

/// Queue backend trait
#[async_trait]
pub trait QueueBackend: Send + Sync {
    /// Enqueue a job
    async fn enqueue(&self, job: JobWrapper) -> Result<()>;
    /// Dequeue the next available job
    async fn dequeue(&self) -> Result<Option<JobWrapper>>;
    /// Mark a job as completed
    async fn complete(&self, job_id: &str) -> Result<()>;
    /// Mark a job as failed
    async fn fail(&self, job_id: &str, error: String) -> Result<()>;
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
}

/// Queue for managing jobs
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

    /// Mark a job as failed
    pub async fn fail(&self, job_id: &str, error: String) -> Result<()> {
        self.backend.fail(job_id, error).await?;
        self.stats.increment_failed().await;
        Ok(())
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

    /// Clear all jobs from the queue
    pub async fn clear(&self) -> Result<()> {
        self.backend.clear().await?;
        self.stats.reset().await;
        Ok(())
    }

    /// Get current queue statistics
    pub async fn get_stats(&self) -> crate::stats::QueueStats {
        self.stats.get_stats().await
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
