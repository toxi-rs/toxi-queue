//! The in-process backend. Nothing to run, nothing kept across a restart.
//!
//! See [`MemoryBackend`] for the structures, and `docs/backends.md` for how
//! the three backends compare.

use async_trait::async_trait;
use chrono::Utc;
use std::collections::{BinaryHeap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

use crate::job::{JobStatus, JobWrapper};
use crate::queue::{Failure, QueueBackend};
use crate::Result;

/// In-memory queue backend.
///
/// Ready jobs live in a max-heap ordered by priority with FIFO tiebreaks;
/// future-scheduled jobs wait in a min-heap ordered by due time. Both
/// enqueue and dequeue cost O(log n) instead of the O(n) scan and memmove
/// of an ordered vector, while preserving the original semantics: highest
/// priority first among due jobs, FIFO within equal priority.
///
/// A dequeued job is held in flight until `complete`, `fail`, `retry` or
/// `move_to_dead_letter` accounts for it. [`reclaim`](MemoryBackend::reclaim)
/// puts back anything still held after a given age.
pub struct MemoryBackend {
    inner: Arc<Mutex<MemoryQueue>>,
    dead_letter: Arc<Mutex<Vec<JobWrapper>>>,
}

#[derive(Default)]
struct MemoryQueue {
    ready: BinaryHeap<ReadyJob>,
    delayed: BinaryHeap<DelayedJob>,
    in_flight: HashMap<String, Lease>,
    seq: u64,
}

struct Lease {
    job: JobWrapper,
    // Kept so a reclaimed job returns to the position it left.
    seq: u64,
    since: Instant,
}

impl MemoryQueue {
    fn next_seq(&mut self) -> u64 {
        let seq = self.seq;
        self.seq = self.seq.wrapping_add(1);
        seq
    }

    fn push(&mut self, job: JobWrapper, seq: u64) {
        let now = Utc::now().timestamp();
        match job.scheduled_at {
            Some(due) if due > now => self.delayed.push(DelayedJob { due, seq, job }),
            _ => self.ready.push(ReadyJob {
                priority: job.priority,
                seq,
                job,
            }),
        }
    }

    fn release(&mut self, job_id: &str) {
        self.in_flight.remove(job_id);
    }
}

struct ReadyJob {
    priority: i32,
    seq: u64,
    job: JobWrapper,
}

impl PartialEq for ReadyJob {
    fn eq(&self, other: &Self) -> bool {
        self.priority == other.priority && self.seq == other.seq
    }
}

impl Eq for ReadyJob {}

impl PartialOrd for ReadyJob {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ReadyJob {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Higher priority first; earlier insertion first on ties.
        self.priority
            .cmp(&other.priority)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

struct DelayedJob {
    due: i64,
    seq: u64,
    job: JobWrapper,
}

impl PartialEq for DelayedJob {
    fn eq(&self, other: &Self) -> bool {
        self.due == other.due && self.seq == other.seq
    }
}

impl Eq for DelayedJob {}

impl PartialOrd for DelayedJob {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DelayedJob {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Min-heap by due time; earlier insertion first on ties.
        other
            .due
            .cmp(&self.due)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

impl MemoryBackend {
    /// Create a new in-memory queue backend
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(MemoryQueue::default())),
            dead_letter: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Number of jobs handed out by `dequeue` and not yet accounted for.
    pub async fn in_flight_count(&self) -> usize {
        self.inner.lock().await.in_flight.len()
    }
}

impl Default for MemoryBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl QueueBackend for MemoryBackend {
    async fn enqueue(&self, mut job: JobWrapper) -> Result<()> {
        job.status = JobStatus::Pending;
        let mut inner = self.inner.lock().await;
        let seq = inner.next_seq();
        inner.push(job, seq);
        Ok(())
    }

    async fn dequeue(&self) -> Result<Option<JobWrapper>> {
        let mut inner = self.inner.lock().await;

        // Promote due jobs before selecting, so scheduled jobs become
        // visible exactly when their time arrives.
        let now = Utc::now().timestamp();
        while let Some(top) = inner.delayed.peek() {
            if top.due > now {
                break;
            }
            let delayed = inner.delayed.pop().expect("peeked entry exists");
            inner.ready.push(ReadyJob {
                priority: delayed.job.priority,
                seq: delayed.seq,
                job: delayed.job,
            });
        }

        let Some(ready) = inner.ready.pop() else {
            return Ok(None);
        };

        let mut job = ready.job;
        job.status = JobStatus::Running;
        job.attempts += 1;
        inner.in_flight.insert(
            job.id.clone(),
            Lease {
                job: job.clone(),
                seq: ready.seq,
                since: Instant::now(),
            },
        );
        Ok(Some(job))
    }

    async fn complete(&self, job_id: &str) -> Result<()> {
        self.inner.lock().await.release(job_id);
        Ok(())
    }

    async fn fail(&self, job_id: &str, error: String) -> Result<Failure> {
        // Same contract as the other backends: count the attempt, retire the
        // job once it is past its limit, otherwise put it back.
        let mut inner = self.inner.lock().await;
        let Some(lease) = inner.in_flight.remove(job_id) else {
            return Ok(Failure::Unknown);
        };
        let seq = lease.seq;
        let mut job = lease.job;
        // dequeue already counted this delivery, same as postgres
        job.error = Some(error);

        if job.attempts >= job.max_retries {
            job.status = JobStatus::DeadLetter;
            drop(inner);
            self.dead_letter.lock().await.push(job);
            Ok(Failure::DeadLettered)
        } else {
            job.status = JobStatus::Pending;
            inner.push(job, seq);
            Ok(Failure::Requeued)
        }
    }

    async fn retry(&self, mut job: JobWrapper) -> Result<()> {
        job.status = JobStatus::Pending;
        let mut inner = self.inner.lock().await;
        let seq = match inner.in_flight.remove(&job.id) {
            Some(lease) => lease.seq,
            None => inner.next_seq(),
        };
        inner.push(job, seq);
        Ok(())
    }

    async fn move_to_dead_letter(&self, mut job: JobWrapper) -> Result<()> {
        job.status = JobStatus::DeadLetter;
        self.inner.lock().await.release(&job.id);
        let mut dlq = self.dead_letter.lock().await;
        dlq.push(job);
        Ok(())
    }

    async fn list_dead_letter(&self) -> Result<Vec<JobWrapper>> {
        let dlq = self.dead_letter.lock().await;
        Ok(dlq.clone())
    }

    async fn retry_from_dead_letter(&self, job_id: &str) -> Result<()> {
        let mut dlq = self.dead_letter.lock().await;
        if let Some(pos) = dlq.iter().position(|j| j.id == job_id) {
            let mut job = dlq.remove(pos);
            job.status = JobStatus::Pending;
            job.attempts = 0;
            job.error = None;
            drop(dlq); // Release lock before enqueue
            self.enqueue(job).await?;
        }
        Ok(())
    }

    async fn reclaim(&self, older_than: Duration) -> Result<u64> {
        let mut inner = self.inner.lock().await;
        let stale: Vec<String> = inner
            .in_flight
            .iter()
            .filter(|(_, lease)| lease.since.elapsed() >= older_than)
            .map(|(id, _)| id.clone())
            .collect();

        let mut count = 0;
        for id in stale {
            let Some(lease) = inner.in_flight.remove(&id) else {
                continue;
            };
            let mut job = lease.job;
            // The attempt it was handed out for stands. The next dequeue
            // counts the next one, so a job nobody can finish still walks
            // to the dead letter queue instead of cycling forever.
            job.status = JobStatus::Pending;
            inner.push(job, lease.seq);
            count += 1;
        }
        Ok(count)
    }

    async fn count_pending(&self) -> Result<Option<u64>> {
        let inner = self.inner.lock().await;
        Ok(Some((inner.ready.len() + inner.delayed.len()) as u64))
    }

    async fn count_running(&self) -> Result<Option<u64>> {
        Ok(Some(self.inner.lock().await.in_flight.len() as u64))
    }

    async fn clear(&self) -> Result<()> {
        let mut inner = self.inner.lock().await;
        inner.ready.clear();
        inner.delayed.clear();
        inner.in_flight.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::Job;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    struct PriorityJob {
        value: i32,
        prio: i32,
    }

    #[async_trait::async_trait]
    impl Job for PriorityJob {
        async fn perform(&self) -> crate::Result<()> {
            Ok(())
        }

        fn priority(&self) -> i32 {
            self.prio
        }

        fn max_retries(&self) -> u32 {
            2
        }
    }

    fn job(value: i32, prio: i32) -> JobWrapper {
        JobWrapper::new(&PriorityJob { value, prio }).unwrap()
    }

    async fn dequeue_value(backend: &MemoryBackend) -> Option<i32> {
        backend.dequeue().await.unwrap().map(|job| {
            serde_json::from_value::<PriorityJob>(job.payload)
                .expect("test payload decodes")
                .value
        })
    }

    #[tokio::test]
    async fn test_priority_ordering() {
        let backend = MemoryBackend::new();
        for (value, prio) in [(1, 0), (2, 10), (3, 5)] {
            backend.enqueue(job(value, prio)).await.unwrap();
        }

        assert_eq!(dequeue_value(&backend).await, Some(2));
        assert_eq!(dequeue_value(&backend).await, Some(3));
        assert_eq!(dequeue_value(&backend).await, Some(1));
        assert_eq!(dequeue_value(&backend).await, None);
    }

    #[tokio::test]
    async fn test_fifo_within_equal_priority() {
        let backend = MemoryBackend::new();
        for value in [1, 2, 3] {
            backend.enqueue(job(value, 0)).await.unwrap();
        }

        assert_eq!(dequeue_value(&backend).await, Some(1));
        assert_eq!(dequeue_value(&backend).await, Some(2));
        assert_eq!(dequeue_value(&backend).await, Some(3));
    }

    #[tokio::test]
    async fn test_delayed_job_waits_for_due_time() {
        let backend = MemoryBackend::new();
        let mut delayed = job(99, 100);
        delayed.scheduled_at = Some(Utc::now().timestamp() + 3600);
        backend.enqueue(delayed).await.unwrap();

        // Not due: nothing available even though priority is highest.
        assert_eq!(dequeue_value(&backend).await, None);

        // A ready job dequeues while the delayed one waits.
        backend.enqueue(job(1, 0)).await.unwrap();
        assert_eq!(dequeue_value(&backend).await, Some(1));
        assert_eq!(dequeue_value(&backend).await, None);
    }

    #[tokio::test]
    async fn a_job_whose_worker_never_came_back_is_handed_out_again() {
        let backend = MemoryBackend::new();
        backend.enqueue(job(7, 0)).await.unwrap();

        let taken = backend.dequeue().await.unwrap().expect("a job is waiting");
        assert_eq!(taken.attempts, 1);
        // The worker dies here: no complete, no fail, no retry.
        assert_eq!(dequeue_value(&backend).await, None);

        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(backend.reclaim(Duration::from_millis(10)).await.unwrap(), 1);

        let again = backend.dequeue().await.unwrap().expect("reclaimed");
        assert_eq!(again.id, taken.id);
        assert_eq!(again.attempts, 2, "the attempt it was lost on still counts");
    }

    #[tokio::test]
    async fn a_lease_younger_than_the_window_is_left_alone() {
        let backend = MemoryBackend::new();
        backend.enqueue(job(1, 0)).await.unwrap();
        backend.dequeue().await.unwrap().unwrap();

        assert_eq!(backend.reclaim(Duration::from_secs(60)).await.unwrap(), 0);
        assert_eq!(dequeue_value(&backend).await, None, "still someone else's");
        assert_eq!(backend.in_flight_count().await, 1);
    }

    #[tokio::test]
    async fn an_accounted_job_is_not_reclaimed() {
        let backend = MemoryBackend::new();
        for value in [1, 2, 3] {
            backend.enqueue(job(value, 0)).await.unwrap();
        }

        let done = backend.dequeue().await.unwrap().unwrap();
        backend.complete(&done.id).await.unwrap();

        // a failure with budget left puts the job back, so it comes round
        // again before the one behind it
        let failed = backend.dequeue().await.unwrap().unwrap();
        backend.fail(&failed.id, "nope".into()).await.unwrap();
        let returned = backend.dequeue().await.unwrap().unwrap();
        assert_eq!(returned.id, failed.id);
        backend.move_to_dead_letter(returned).await.unwrap();

        let dead = backend.dequeue().await.unwrap().unwrap();
        backend.move_to_dead_letter(dead).await.unwrap();

        assert_eq!(backend.in_flight_count().await, 0);
        assert_eq!(backend.reclaim(Duration::ZERO).await.unwrap(), 0);
        assert_eq!(dequeue_value(&backend).await, None);
    }

    #[tokio::test]
    async fn a_retried_job_is_queued_once_not_twice() {
        let backend = MemoryBackend::new();
        backend.enqueue(job(5, 0)).await.unwrap();

        let taken = backend.dequeue().await.unwrap().unwrap();
        backend.retry(taken).await.unwrap();

        assert_eq!(backend.reclaim(Duration::ZERO).await.unwrap(), 0);
        assert_eq!(dequeue_value(&backend).await, Some(5));
        assert_eq!(dequeue_value(&backend).await, None, "no duplicate");
    }

    #[tokio::test]
    async fn a_reclaimed_job_keeps_its_place_in_the_priority() {
        let backend = MemoryBackend::new();
        for value in [1, 2] {
            backend.enqueue(job(value, 0)).await.unwrap();
        }

        backend.dequeue().await.unwrap().unwrap(); // takes 1
        backend.reclaim(Duration::ZERO).await.unwrap();

        assert_eq!(dequeue_value(&backend).await, Some(1));
        assert_eq!(dequeue_value(&backend).await, Some(2));
    }

    #[tokio::test]
    async fn repeated_reclaims_still_run_out_of_attempts() {
        let backend = MemoryBackend::new();
        backend.enqueue(job(1, 0)).await.unwrap();

        let mut last = None;
        for _ in 0..4 {
            let taken = backend.dequeue().await.unwrap().expect("still queued");
            last = Some(taken.clone());
            if taken.attempts > taken.max_retries {
                backend.move_to_dead_letter(taken).await.unwrap();
                break;
            }
            backend.reclaim(Duration::ZERO).await.unwrap();
        }

        assert!(last.is_some());
        assert_eq!(backend.list_dead_letter().await.unwrap().len(), 1);
    }
}
