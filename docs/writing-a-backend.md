# Writing a queue backend

Implement `QueueBackend` to store jobs somewhere else: SQLite, NATS,
DynamoDB, your own tables, or a mock for tests. Pass it to `Queue::new` as
an `Arc<dyn QueueBackend>` and everything else, including `Worker`, works
with it.

This page builds a simple backend on top of `Vec`s. It is short to read,
not fast; swap the vectors for your real storage.

## The state

```rust
use std::time::Instant;
use toxi_queue::job::JobWrapper;

#[derive(Default)]
struct Inner {
    /// Waiting, each with the sequence number that orders equal priorities.
    queued: Vec<(u64, JobWrapper)>,
    /// Handed out and not yet accounted for, with when it was handed out.
    in_flight: Vec<(u64, Instant, JobWrapper)>,
    /// Retired.
    dead: Vec<JobWrapper>,
    seq: u64,
}

#[derive(Default)]
pub struct VecBackend {
    inner: tokio::sync::Mutex<Inner>,
}
```

Jobs are waiting, in flight or dead. The sequence number keeps a retried
job in its original place. The `Instant` tells `reclaim` how long a job
has been running.

## The implementation

```rust
# use std::time::Instant;
# use toxi_queue::job::JobWrapper;
# #[derive(Default)]
# struct Inner {
#     queued: Vec<(u64, JobWrapper)>,
#     in_flight: Vec<(u64, Instant, JobWrapper)>,
#     dead: Vec<JobWrapper>,
#     seq: u64,
# }
# #[derive(Default)]
# pub struct VecBackend {
#     inner: tokio::sync::Mutex<Inner>,
# }
use async_trait::async_trait;
use std::time::Duration;
use toxi_queue::job::JobStatus;
use toxi_queue::{Failure, QueueBackend, Result};

#[async_trait]
impl QueueBackend for VecBackend {
    async fn enqueue(&self, mut job: JobWrapper) -> Result<()> {
        let mut inner = self.inner.lock().await;
        let seq = inner.seq;
        inner.seq += 1;
        job.status = JobStatus::Pending;
        inner.queued.push((seq, job));
        Ok(())
    }

    async fn dequeue(&self) -> Result<Option<JobWrapper>> {
        let mut inner = self.inner.lock().await;
        let now = chrono::Utc::now().timestamp();

        // Highest priority among the jobs that are due, oldest first
        // within a priority.
        let pick = inner
            .queued
            .iter()
            .enumerate()
            .filter(|(_, (_, job))| job.scheduled_at.is_none_or(|at| at <= now))
            .min_by(|(_, (sa, a)), (_, (sb, b))| {
                b.priority.cmp(&a.priority).then(sa.cmp(sb))
            })
            .map(|(i, _)| i);

        let Some(i) = pick else { return Ok(None) };
        let (seq, mut job) = inner.queued.remove(i);

        // The attempt is counted here, on handout, not on failure.
        job.attempts += 1;
        job.status = JobStatus::Running;
        inner.in_flight.push((seq, Instant::now(), job.clone()));
        Ok(Some(job))
    }

    async fn complete(&self, job_id: &str) -> Result<()> {
        let mut inner = self.inner.lock().await;
        inner.in_flight.retain(|(_, _, job)| job.id != job_id);
        Ok(())
    }

    async fn fail(&self, job_id: &str, error: String) -> Result<Failure> {
        let mut inner = self.inner.lock().await;
        let Some(pos) = inner.in_flight.iter().position(|(_, _, j)| j.id == job_id)
        else {
            return Ok(Failure::Unknown);
        };

        let (seq, _, mut job) = inner.in_flight.remove(pos);
        job.error = Some(error);

        if job.attempts >= job.max_retries {
            job.status = JobStatus::DeadLetter;
            inner.dead.push(job);
            Ok(Failure::DeadLettered)
        } else {
            job.status = JobStatus::Pending;
            inner.queued.push((seq, job));
            Ok(Failure::Requeued)
        }
    }

    async fn retry(&self, mut job: JobWrapper) -> Result<()> {
        let mut inner = self.inner.lock().await;
        // Reuse the sequence number it had, so it keeps its place.
        let seq = match inner.in_flight.iter().position(|(_, _, j)| j.id == job.id) {
            Some(pos) => inner.in_flight.remove(pos).0,
            None => {
                let seq = inner.seq;
                inner.seq += 1;
                seq
            }
        };
        job.status = JobStatus::Pending;
        inner.queued.push((seq, job));
        Ok(())
    }

    async fn move_to_dead_letter(&self, mut job: JobWrapper) -> Result<()> {
        let mut inner = self.inner.lock().await;
        inner.in_flight.retain(|(_, _, j)| j.id != job.id);
        job.status = JobStatus::DeadLetter;
        inner.dead.push(job);
        Ok(())
    }

    async fn list_dead_letter(&self) -> Result<Vec<JobWrapper>> {
        Ok(self.inner.lock().await.dead.clone())
    }

    async fn retry_from_dead_letter(&self, job_id: &str) -> Result<()> {
        let mut inner = self.inner.lock().await;
        let Some(pos) = inner.dead.iter().position(|j| j.id == job_id) else {
            return Ok(());
        };
        let mut job = inner.dead.remove(pos);
        // Starting over, so the budget starts over.
        job.attempts = 0;
        job.error = None;
        job.status = JobStatus::Pending;
        let seq = inner.seq;
        inner.seq += 1;
        inner.queued.push((seq, job));
        Ok(())
    }

    async fn reclaim(&self, older_than: Duration) -> Result<u64> {
        let mut inner = self.inner.lock().await;
        let mut moved = 0;
        let mut i = 0;
        while i < inner.in_flight.len() {
            if inner.in_flight[i].1.elapsed() >= older_than {
                let (seq, _, mut job) = inner.in_flight.remove(i);
                // The attempt it was lost on stands.
                job.status = JobStatus::Pending;
                inner.queued.push((seq, job));
                moved += 1;
            } else {
                i += 1;
            }
        }
        Ok(moved)
    }

    async fn clear(&self) -> Result<()> {
        let mut inner = self.inner.lock().await;
        inner.queued.clear();
        inner.in_flight.clear();
        // The dead letter queue is not part of "the queue".
        Ok(())
    }
}
```

## Rules to follow

- **Count the attempt in `dequeue`**, when the job is handed out. Not in
  `fail`, and not in both.
- **`fail` returns what it did**: `Failure::Requeued` if attempts remain,
  `Failure::DeadLettered` if not, `Failure::Unknown` if no job with that id
  was in flight. `Queue` uses this to update its statistics.
- **Implement `reclaim` for real.** It has no default. If your storage
  cannot track running jobs, return `QueueError::BackendError` rather than
  `Ok(0)`, or jobs from crashed workers are lost. Reclaiming does not add
  an attempt.
- **Dead letter entries keep the error and attempt count**, and
  `list_dead_letter` returns them with status `JobStatus::DeadLetter`.
- **`retry` stores the caller's copy** (it carries the error and new
  `scheduled_at`) and does not add an attempt.
- **`clear` leaves the dead letter queue alone.**

## Running it

```rust
# use std::time::Instant;
# use toxi_queue::job::JobWrapper;
# #[derive(Default)]
# struct Inner {
#     queued: Vec<(u64, JobWrapper)>,
#     in_flight: Vec<(u64, Instant, JobWrapper)>,
#     dead: Vec<JobWrapper>,
#     seq: u64,
# }
# #[derive(Default)]
# pub struct VecBackend { inner: tokio::sync::Mutex<Inner> }
# use async_trait::async_trait;
# use std::time::Duration;
# use toxi_queue::job::JobStatus;
# use toxi_queue::{Failure, QueueBackend, Result};
# #[async_trait]
# impl QueueBackend for VecBackend {
#     async fn enqueue(&self, mut job: JobWrapper) -> Result<()> {
#         let mut inner = self.inner.lock().await;
#         let seq = inner.seq; inner.seq += 1;
#         job.status = JobStatus::Pending;
#         inner.queued.push((seq, job));
#         Ok(())
#     }
#     async fn dequeue(&self) -> Result<Option<JobWrapper>> {
#         let mut inner = self.inner.lock().await;
#         let now = chrono::Utc::now().timestamp();
#         let pick = inner.queued.iter().enumerate()
#             .filter(|(_, (_, job))| job.scheduled_at.is_none_or(|at| at <= now))
#             .min_by(|(_, (sa, a)), (_, (sb, b))| b.priority.cmp(&a.priority).then(sa.cmp(sb)))
#             .map(|(i, _)| i);
#         let Some(i) = pick else { return Ok(None) };
#         let (seq, mut job) = inner.queued.remove(i);
#         job.attempts += 1;
#         job.status = JobStatus::Running;
#         inner.in_flight.push((seq, Instant::now(), job.clone()));
#         Ok(Some(job))
#     }
#     async fn complete(&self, job_id: &str) -> Result<()> {
#         self.inner.lock().await.in_flight.retain(|(_, _, j)| j.id != job_id);
#         Ok(())
#     }
#     async fn fail(&self, job_id: &str, error: String) -> Result<Failure> {
#         let mut inner = self.inner.lock().await;
#         let Some(pos) = inner.in_flight.iter().position(|(_, _, j)| j.id == job_id) else {
#             return Ok(Failure::Unknown);
#         };
#         let (seq, _, mut job) = inner.in_flight.remove(pos);
#         job.error = Some(error);
#         if job.attempts >= job.max_retries {
#             job.status = JobStatus::DeadLetter;
#             inner.dead.push(job);
#             Ok(Failure::DeadLettered)
#         } else {
#             job.status = JobStatus::Pending;
#             inner.queued.push((seq, job));
#             Ok(Failure::Requeued)
#         }
#     }
#     async fn retry(&self, mut job: JobWrapper) -> Result<()> {
#         let mut inner = self.inner.lock().await;
#         let seq = match inner.in_flight.iter().position(|(_, _, j)| j.id == job.id) {
#             Some(pos) => inner.in_flight.remove(pos).0,
#             None => { let s = inner.seq; inner.seq += 1; s }
#         };
#         job.status = JobStatus::Pending;
#         inner.queued.push((seq, job));
#         Ok(())
#     }
#     async fn move_to_dead_letter(&self, mut job: JobWrapper) -> Result<()> {
#         let mut inner = self.inner.lock().await;
#         inner.in_flight.retain(|(_, _, j)| j.id != job.id);
#         job.status = JobStatus::DeadLetter;
#         inner.dead.push(job);
#         Ok(())
#     }
#     async fn list_dead_letter(&self) -> Result<Vec<JobWrapper>> {
#         Ok(self.inner.lock().await.dead.clone())
#     }
#     async fn retry_from_dead_letter(&self, job_id: &str) -> Result<()> {
#         let mut inner = self.inner.lock().await;
#         let Some(pos) = inner.dead.iter().position(|j| j.id == job_id) else { return Ok(()) };
#         let mut job = inner.dead.remove(pos);
#         job.attempts = 0;
#         job.error = None;
#         job.status = JobStatus::Pending;
#         let seq = inner.seq; inner.seq += 1;
#         inner.queued.push((seq, job));
#         Ok(())
#     }
#     async fn reclaim(&self, older_than: Duration) -> Result<u64> {
#         let mut inner = self.inner.lock().await;
#         let mut moved = 0;
#         let mut i = 0;
#         while i < inner.in_flight.len() {
#             if inner.in_flight[i].1.elapsed() >= older_than {
#                 let (seq, _, mut job) = inner.in_flight.remove(i);
#                 job.status = JobStatus::Pending;
#                 inner.queued.push((seq, job));
#                 moved += 1;
#             } else { i += 1; }
#         }
#         Ok(moved)
#     }
#     async fn clear(&self) -> Result<()> {
#         let mut inner = self.inner.lock().await;
#         inner.queued.clear();
#         inner.in_flight.clear();
#         Ok(())
#     }
# }
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use toxi_queue::{Job, JobResult, Queue, QueueError, Worker};

#[derive(Serialize, Deserialize)]
struct Doomed;

#[async_trait::async_trait]
impl Job for Doomed {
    async fn perform(&self) -> JobResult {
        Err(QueueError::JobFailed("nope".into()))
    }
    // Two runs in total.
    fn max_retries(&self) -> u32 { 2 }
    fn backoff(&self, _attempt: u32) -> Duration { Duration::ZERO }
    fn name() -> &'static str { "doomed" }
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let queue = Arc::new(Queue::new(Arc::new(VecBackend::default())));

    // A plain enqueue and dequeue.
    queue.enqueue(JobWrapper::new(&Doomed)?).await?;
    let job = queue.dequeue().await?.expect("a job is waiting");
    assert_eq!(job.attempts, 1, "the attempt is counted on handout");

    // The three verdicts.
    assert_eq!(queue.fail(&job.id, "first".into()).await?, Failure::Requeued);
    let job = queue.dequeue().await?.expect("it came back");
    assert_eq!(job.attempts, 2);
    assert_eq!(queue.fail(&job.id, "second".into()).await?, Failure::DeadLettered);
    assert_eq!(queue.fail(&job.id, "again".into()).await?, Failure::Unknown);

    // The stats follow what fail reported.
    let stats = queue.get_stats().await;
    assert_eq!(stats.dead_letter_count, 1);
    assert_eq!(stats.total_failed, 2);

    // The dead letter entry keeps the error and attempt count.
    let dead = queue.list_dead_letter().await?;
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].error.as_deref(), Some("second"));
    assert_eq!(dead[0].attempts, 2);

    // Reclaim finds what a dead worker left behind.
    let queue = Arc::new(Queue::new(Arc::new(VecBackend::default())));
    queue.enqueue(JobWrapper::new(&Doomed)?).await?;
    let stranded = queue.dequeue().await?.expect("handed out");
    assert!(queue.dequeue().await?.is_none(), "someone else has it");
    assert_eq!(queue.reclaim(Duration::ZERO).await?, 1);
    let back = queue.dequeue().await?.expect("reclaimed");
    assert_eq!(back.id, stranded.id);
    assert_eq!(back.attempts, 2, "the lost attempt still counts");

    // And a Worker drives it like any other backend.
    let queue = Arc::new(Queue::new(Arc::new(VecBackend::default())));
    queue.enqueue(JobWrapper::new(&Doomed)?).await?;
    let handle = Worker::new(queue.clone())
        .register::<Doomed>()
        .worker_count(1)
        .poll_interval(Duration::from_millis(10))
        .no_reclaim()
        .spawn();
    tokio::time::sleep(Duration::from_millis(400)).await;
    handle.shutdown().await;

    let dead = queue.list_dead_letter().await?;
    assert_eq!(dead.len(), 1, "it ran out of attempts and was retired");
    // The error is the Display of what perform returned.
    assert_eq!(dead[0].error.as_deref(), Some("Job failed: nope"));
    Ok(())
}
```

## Testing it

The example above checks the main paths. Also test that two workers
polling at the same time are never handed the same job; if they can be,
every job may run twice.
