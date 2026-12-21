use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use crate::queue::Queue;

/// How long a job may be in flight before the worker's own sweep assumes
/// nobody is coming back for it. Long enough that a job still being worked
/// on is not handed to a second worker; short enough that a rolling deploy
/// does not leave work sitting for an afternoon.
pub const DEFAULT_RECLAIM_AFTER: Duration = Duration::from_secs(15 * 60);

/// Worker for processing jobs
pub struct Worker {
    queue: Arc<Queue>,
    worker_count: usize,
    poll_interval: Duration,
    reclaim_after: Option<Duration>,
}

impl Worker {
    /// Create a new worker with the given queue
    pub fn new(queue: Arc<Queue>) -> Self {
        Self {
            queue,
            worker_count: 4,
            poll_interval: Duration::from_secs(1),
            reclaim_after: Some(DEFAULT_RECLAIM_AFTER),
        }
    }

    /// Set the number of concurrent workers
    pub fn worker_count(mut self, count: usize) -> Self {
        self.worker_count = count;
        self
    }

    /// Set the poll interval when no jobs are available
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// How long a job may be in flight before the sweep puts it back.
    ///
    /// Set this above the running time of the slowest job the queue
    /// carries. A window shorter than that hands a job that is still being
    /// worked on to a second worker as well.
    pub fn reclaim_after(mut self, after: Duration) -> Self {
        self.reclaim_after = Some(after);
        self
    }

    /// Stop the worker sweeping for abandoned jobs.
    ///
    /// Only for a deployment that reclaims elsewhere: with no sweep at all,
    /// a job whose worker is killed stays in flight until something calls
    /// [`Queue::reclaim`].
    pub fn no_reclaim(mut self) -> Self {
        self.reclaim_after = None;
        self
    }

    /// The in-flight window the sweep uses, if it is running.
    pub fn reclaim_window(&self) -> Option<Duration> {
        self.reclaim_after
    }

    /// Start the worker (runs forever)
    pub async fn start(self) {
        println!("Starting {} workers...", self.worker_count);
        
        let mut handles = vec![];

        if let Some(window) = self.reclaim_after {
            let queue = self.queue.clone();
            let every = sweep_interval(window);
            handles.push(tokio::spawn(async move {
                loop {
                    sleep(every).await;
                    match queue.reclaim(window).await {
                        Ok(0) => {}
                        Ok(n) => log::info!("Reclaimed {} abandoned job(s)", n),
                        Err(e) => log::warn!("Reclaim sweep failed: {}", e),
                    }
                }
            }));
        }

        for i in 0..self.worker_count {
            let queue = self.queue.clone();
            let poll_interval = self.poll_interval;
            
            let handle = tokio::spawn(async move {
                loop {
                    match queue.dequeue().await {
                        Ok(Some(job)) => {
                            log::debug!("Worker {}: Processing job {}", i, job.id);

                            // In a real implementation, deserialize and execute the job
                            // For now, just mark as complete
                            sleep(Duration::from_millis(100)).await;

                            if let Err(e) = queue.complete(&job.id).await {
                                log::warn!("Worker {}: Failed to mark job as complete: {}", i, e);
                            }
                        }
                        Ok(None) => {
                            // No jobs available, sleep
                            sleep(poll_interval).await;
                        }
                        Err(e) => {
                            log::warn!("Worker {}: Error dequeuing job: {}", i, e);
                            sleep(poll_interval).await;
                        }
                    }
                }
            });
            
            handles.push(handle);
        }

        // Wait for all workers (they run forever)
        for handle in handles {
            let _ = handle.await;
        }
    }
}

/// Sweep often enough that an abandoned job waits roughly its window and
/// not much more, without polling the backend for no reason.
fn sweep_interval(window: Duration) -> Duration {
    (window / 4).clamp(Duration::from_millis(10), Duration::from_secs(60))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::JobWrapper;
    use crate::queue::{MemoryBackend, Queue, QueueBackend};
    use crate::Job;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    struct Slow;

    #[async_trait::async_trait]
    impl Job for Slow {
        async fn perform(&self) -> crate::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn the_sweep_is_on_by_default_and_can_be_turned_off() {
        let queue = Arc::new(Queue::memory());
        assert_eq!(
            Worker::new(queue.clone()).reclaim_window(),
            Some(DEFAULT_RECLAIM_AFTER)
        );
        assert_eq!(Worker::new(queue).no_reclaim().reclaim_window(), None);
    }

    #[test]
    fn the_sweep_interval_stays_between_its_bounds() {
        assert_eq!(
            sweep_interval(Duration::from_secs(15 * 60)),
            Duration::from_secs(60)
        );
        assert_eq!(
            sweep_interval(Duration::from_secs(40)),
            Duration::from_secs(10)
        );
        assert_eq!(
            sweep_interval(Duration::from_millis(1)),
            Duration::from_millis(10)
        );
    }

    #[tokio::test]
    async fn a_running_worker_gives_back_a_job_nobody_finished() {
        let backend = Arc::new(MemoryBackend::new());
        let queue = Arc::new(Queue::new(backend.clone()));
        queue
            .enqueue(JobWrapper::new(&Slow).unwrap())
            .await
            .unwrap();

        // Claimed and then abandoned, the way a killed process leaves it.
        let claimed = backend.dequeue().await.unwrap().expect("a job to claim");
        assert_eq!(backend.in_flight_count().await, 1);

        // No workers of its own, so only the sweep can move anything.
        let sweeper = tokio::spawn(
            Worker::new(queue.clone())
                .worker_count(0)
                .reclaim_after(Duration::from_millis(40))
                .start(),
        );

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut back = None;
        while tokio::time::Instant::now() < deadline {
            if let Some(job) = backend.dequeue().await.unwrap() {
                back = Some(job);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        sweeper.abort();

        let back = back.expect("the worker's sweep has to hand the job back");
        assert_eq!(back.id, claimed.id);
        assert_eq!(back.attempts, 2);
    }
}
