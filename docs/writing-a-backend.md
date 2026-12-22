# Writing a backend of your own

`QueueBackend` is public and `Queue::new` takes an `Arc<dyn QueueBackend>`,
so a backend that lives outside this crate works exactly as well as the
three inside it. If you want SQLite, NATS, DynamoDB, a queue on top of your
own tables, or a mock that fails on command, implement the trait.

This page builds a complete one and then runs it.

The example backend keeps everything in a `Vec`, which is deliberately not
how you would write a fast one. The point is the contract, and a `Vec`
keeps every method short enough to read in one go. Swap the three vectors
for whatever your storage really is.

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

Three groups, which is the smallest set that can express the contract:
waiting, in flight, retired. The sequence number is carried alongside each
job rather than derived from its position, so a job that goes back after a
failure returns to the place it left instead of to the back of the queue.

The `Instant` on an in-flight entry is the whole of what `reclaim` needs.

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

## The six places it is easy to get wrong

**Count the attempt on handout, in `dequeue`.** Not on failure, and not in
both. The count is what decides when to give up, so counting it twice
halves the budget the job asked for, and counting it in `fail` means a job
that is reclaimed instead of failed never counts at all. All three backends
in this crate count in `dequeue`, and so does the example above.

**`fail` has to say which of three things it did.** The signature returns
`Failure`, because the backend holds the attempt count and is therefore the
only thing that can compare it to the job's limit:

- `Failure::Requeued`: attempts remained, the job is back on the queue.
- `Failure::DeadLettered`: out of attempts, the job is retired.
- `Failure::Unknown`: nothing was in flight under that id, nothing moved.

`Queue::fail` moves `dead_letter_count` or `pending_count` on the strength
of that answer, so a backend that always returns `Requeued` leaves
`dead_letter_count` at zero however many jobs it retires.

**`reclaim` is required and must not be faked.** There is no default
implementation on the trait, on purpose. A default returning `Ok(0)` would
compile, and would mean every job whose worker died is lost without a
sound, in a backend whose author never had to think about it. If your
storage genuinely cannot express "handed out and not yet accounted for",
return a `QueueError::BackendError` saying so rather than `Ok(0)`: a loud
failure is recoverable and a silent one is not.

Reclaiming must not count an attempt of its own. The attempt the job was
handed out for is already counted, and the next `dequeue` counts the next
one, so a job that keeps outliving its workers still walks to the dead
letter queue instead of cycling forever.

**A dead letter entry has to carry the attempt count and the error.** That
is the only question anyone asks a dead letter queue. If your storage keeps
the job and the metadata apart, as Postgres and Redis both do here, read
the metadata back over the wrapper in `list_dead_letter`, and set the
status to `JobStatus::DeadLetter`.

**`retry` takes the caller's copy and must not count an attempt.** The
caller is holding a wrapper it has just modified, typically with an error
and a new `scheduled_at` for the backoff, and that copy is the one that
should land. Putting the job back without reusing its sequence number sends
it to the back of its priority band, which is survivable but surprising.

**`clear` leaves the dead letter queue alone.** All three backends here do,
and a `Queue` built on yours should behave the same.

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
    // Two runs in total: handed out as attempt 1, then as attempt 2.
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

    // The stats moved, because fail said which way.
    let stats = queue.get_stats().await;
    assert_eq!(stats.dead_letter_count, 1);
    assert_eq!(stats.total_failed, 2);

    // And the dead letter entry can answer the one question.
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
    // The Display of whatever perform returned, so JobFailed prefixes it.
    assert_eq!(dead[0].error.as_deref(), Some("Job failed: nope"));
    Ok(())
}
```

## Checking it against the contract

The assertions above cover the shape of it. For the rest, the contract
tests in `tests/battletest/contract.rs` are written against
`&dyn QueueBackend` and are the real specification: enqueue and dequeue,
completion, attempt counting across redeliveries, priority ordering, FIFO
within a priority, scheduled release, dead lettering with the count and the
error, retry out of the dead letter queue, clear, and two concurrent
workers never being handed the same job.

Copy that file into your own crate, point the fixture at your backend, and
you have the same bar the three in here are held to. The last of those
tests is the one worth running hardest: if two workers can be handed the
same job, every job in your queue can run twice.
