//! The [`Worker`]: polls the queue, dispatches through a [`JobRegistry`],
//! and accounts for what the job did.
//!
//! One polling task does this, over and over:
//!
//! 1. [`Queue::dequeue`]. Nothing waiting, sleep for the poll interval.
//! 2. Look the job's name up in the registry.
//! 3. On a task of its own: decode the payload, read the job's
//!    [`Job::backoff`] for this attempt, call [`Job::perform_with`] (which
//!    calls [`Job::perform`] unless the job overrides it).
//! 4. Complete it, put it back with that backoff, or retire it.
//!
//! Steps 2 and 3 can both fail before `perform` is reached, and both count
//! as the job failing, with the reason recorded:
//!
//! | What happened | The error the job carries |
//! |---------------|---------------------------|
//! | Nothing registered under the name | `no job type is registered under "..."` |
//! | The payload will not decode | `payload does not decode as ...` |
//! | `perform` returned `Err(e)` | `e.to_string()` |
//! | `perform` panicked | `panicked: <the panic message>` |
//! | The task was cancelled | `the job was cancelled before it finished` |
//!
//! So a missing `register` call does not quietly succeed and does not
//! quietly drop the job: it fails, retries, and reaches the dead letter
//! queue naming the type that had nowhere to go.
//!
//! The worker does not call [`Queue::fail`]. It has the decoded job and
//! the job's own backoff in hand, so it calls [`Queue::retry`] or
//! [`Queue::move_to_dead_letter`] directly in order to set the retry delay.

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::sleep;

use crate::context::StateMap;
use crate::job::{Job, JobStatus, JobWrapper};
use crate::queue::Queue;

mod registry;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod context_tests;

pub use registry::JobRegistry;
use registry::Ran;

/// How long a job may be in flight before the worker's own sweep assumes
/// nobody is coming back for it. Long enough that a job still being worked
/// on is not handed to a second worker; short enough that a rolling deploy
/// does not leave work sitting for an afternoon.
pub const DEFAULT_RECLAIM_AFTER: Duration = Duration::from_secs(15 * 60);

/// Worker for processing jobs.
///
/// It polls the queue across `worker_count` tasks, runs each job it is
/// handed through the [`JobRegistry`], and accounts for the result:
/// completed on success, put back with its [`Job::backoff`] while it has
/// attempts left, moved to the dead letter queue carrying its error once it
/// does not. A job that panics is a failure like any other and does not
/// take the worker down with it.
///
/// ```rust
/// use serde::{Deserialize, Serialize};
/// use std::sync::Arc;
/// use std::time::Duration;
/// use toxi_queue::{job::JobWrapper, Job, JobResult, Queue, Worker};
///
/// #[derive(Serialize, Deserialize)]
/// struct SendEmail { to: String }
///
/// #[async_trait::async_trait]
/// impl Job for SendEmail {
///     async fn perform(&self) -> JobResult { Ok(()) }
///     fn name() -> &'static str { "send_email" }
/// }
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let queue = Arc::new(Queue::memory());
/// queue.enqueue(JobWrapper::new(&SendEmail { to: "a@b.c".into() })?).await?;
///
/// let handle = Worker::new(queue.clone())
///     .register::<SendEmail>()
///     .worker_count(8)
///     .poll_interval(Duration::from_millis(20))
///     .spawn();
///
/// tokio::time::sleep(Duration::from_millis(200)).await;
/// handle.shutdown().await;
///
/// assert_eq!(queue.get_stats().await.total_processed, 1);
/// # Ok(())
/// # }
/// ```
pub struct Worker {
    queue: Arc<Queue>,
    registry: JobRegistry,
    worker_count: usize,
    poll_interval: Duration,
    reclaim_after: Option<Duration>,
    state: StateMap,
}

impl Worker {
    /// Create a new worker with the given queue
    pub fn new(queue: Arc<Queue>) -> Self {
        Self {
            queue,
            registry: JobRegistry::new(),
            worker_count: 4,
            poll_interval: Duration::from_secs(1),
            reclaim_after: Some(DEFAULT_RECLAIM_AFTER),
            state: StateMap::new(),
        }
    }

    /// Share a value with every job this worker runs, read back by type
    /// with [`JobContext::get`](crate::JobContext::get) in [`Job::perform_with`].
    ///
    /// One value per type: a second call with the same type replaces the
    /// first. Wrap anything that is not cheap to share in an `Arc`, and
    /// ask for the same type you passed (`Arc<AppState>` here means
    /// `ctx.get::<Arc<AppState>>()` there).
    pub fn state<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.state.insert(std::any::TypeId::of::<T>(), Arc::new(value));
        self
    }

    /// Teach the worker one job type.
    ///
    /// A job it dequeues under a name nothing is registered for cannot be
    /// run, so it is failed and retried until it reaches the dead letter
    /// queue. Register every type this process is expected to work.
    pub fn register<J: Job + 'static>(mut self) -> Self {
        self.registry.register::<J>();
        self
    }

    /// Hand the worker a registry built elsewhere, replacing whatever it
    /// has. Useful when the same set of jobs is shared by several workers.
    pub fn registry(mut self, registry: JobRegistry) -> Self {
        self.registry = registry;
        self
    }

    /// Set the number of concurrent workers.
    ///
    /// Each one runs a single job at a time, so this is also the most jobs
    /// that can be in flight in this process at once.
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

    /// Start the worker. Runs until the process ends.
    pub async fn start(self) {
        let stop = Arc::new(Stop::new());
        for task in self.tasks(stop) {
            let _ = task.await;
        }
    }

    /// Start the worker in the background and return a handle that can stop
    /// it again. See [`WorkerHandle::shutdown`].
    pub fn spawn(self) -> WorkerHandle {
        let stop = Arc::new(Stop::new());
        let tasks = self.tasks(stop.clone());
        WorkerHandle { stop, tasks }
    }

    fn tasks(self, stop: Arc<Stop>) -> Vec<JoinHandle<()>> {
        let registry = Arc::new(self.registry);
        let state = Arc::new(self.state);
        if self.worker_count > 0 && registry.is_empty() {
            log::warn!(
                "Worker has no job types registered, so everything it dequeues will fail. \
                 Call .register::<YourJob>() for each one."
            );
        }
        log::info!("Starting {} workers", self.worker_count);

        let mut tasks = Vec::new();

        if let Some(window) = self.reclaim_after {
            let queue = self.queue.clone();
            let every = sweep_interval(window);
            let stop = stop.clone();
            tasks.push(tokio::spawn(async move {
                while !stop.stopped() {
                    stop.nap(every).await;
                    if stop.stopped() {
                        break;
                    }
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
            let registry = registry.clone();
            let state = state.clone();
            let poll_interval = self.poll_interval;
            let stop = stop.clone();
            tasks.push(tokio::spawn(async move {
                while !stop.stopped() {
                    match queue.dequeue().await {
                        Ok(Some(job)) => run_one(&queue, &registry, &state, job).await,
                        Ok(None) => stop.nap(poll_interval).await,
                        Err(e) => {
                            log::warn!("Worker {}: error dequeuing job: {}", i, e);
                            stop.nap(poll_interval).await;
                        }
                    }
                }
            }));
        }

        tasks
    }
}

/// A running [`Worker`], and the way to stop it.
pub struct WorkerHandle {
    stop: Arc<Stop>,
    tasks: Vec<JoinHandle<()>>,
}

impl WorkerHandle {
    /// Ask the workers to stop without waiting for them.
    pub fn stop(&self) {
        self.stop.trigger();
    }

    /// Ask the workers to stop and wait for them.
    ///
    /// A job already running is run to the end and accounted for before the
    /// task carrying it exits, so nothing in flight is abandoned to the
    /// reclaim sweep by an orderly shutdown.
    pub async fn shutdown(self) {
        self.stop.trigger();
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

/// Run one job, then account for what it did.
async fn run_one(queue: &Queue, registry: &JobRegistry, state: &Arc<StateMap>, job: JobWrapper) {
    match registry.run(&job, state).await {
        Ran::Done => finish(queue, job).await,
        Ran::Failed { error, backoff } => settle(queue, job, error, backoff).await,
    }
}

async fn finish(queue: &Queue, job: JobWrapper) {
    if let Err(e) = queue.complete(&job.id).await {
        log::warn!("Could not mark job {} complete: {}", job.id, e);
        return;
    }
    book_next_run(queue, job).await;
}

/// Enqueue the next run of a recurring job. A no-op for a one-off.
async fn book_next_run(queue: &Queue, job: JobWrapper) {
    if job.cron_schedule.is_none() {
        return;
    }
    let mut next = job;
    next.reschedule();
    match next.scheduled_at {
        Some(at) if at > chrono::Utc::now().timestamp() => {
            if let Err(e) = queue.enqueue(next).await {
                log::warn!("Could not schedule the next run: {}", e);
            }
        }
        _ => log::warn!(
            "Job {} has a cron schedule with no next run, so it stops here",
            next.id
        ),
    }
}

async fn settle(queue: &Queue, mut job: JobWrapper, error: String, backoff: Option<Duration>) {
    log::warn!("Job {} failed: {}", job.id, error);
    job.error = Some(error);
    job.last_run_at = Some(chrono::Utc::now().timestamp());
    job.status = JobStatus::Failed;

    if !job.should_retry() {
        job.status = JobStatus::DeadLetter;
        log::warn!(
            "Job {} is out of attempts ({} of {}), moving it to the dead letter queue",
            job.id,
            job.attempts,
            job.max_retries
        );
        // the dead letter queue keeps this run; the series goes on as a
        // fresh job with its own id
        let next = job.cron_schedule.is_some().then(|| {
            let mut next = job.clone();
            next.id = uuid::Uuid::new_v4().to_string();
            next.error = None;
            next
        });
        if let Err(e) = queue.move_to_dead_letter(job).await {
            log::warn!("Could not move the job to the dead letter queue: {}", e);
        }
        if let Some(next) = next {
            book_next_run(queue, next).await;
        }
        return;
    }

    // scheduled_at is a unix second, so a backoff under a second is no wait.
    let wait = backoff.unwrap_or_else(|| job.calculate_backoff());
    job.status = JobStatus::Retrying;
    job.scheduled_at = Some(chrono::Utc::now().timestamp() + wait.as_secs() as i64);
    if let Err(e) = queue.retry(job).await {
        log::warn!("Could not put the job back for a retry: {}", e);
    }
}

/// Sweep often enough that an abandoned job waits roughly its window and
/// not much more, without polling the backend for no reason.
fn sweep_interval(window: Duration) -> Duration {
    (window / 4).clamp(Duration::from_millis(10), Duration::from_secs(60))
}

/// The stop flag, shared by every task a worker starts.
///
/// The sender lives in here rather than in the handle, so the workers are
/// not stopped by the handle being dropped, and a stop raised between a
/// task checking the flag and settling down to wait still wakes it: the
/// watch channel counts versions, so there is no gap to lose it in.
struct Stop {
    tx: watch::Sender<bool>,
}

impl Stop {
    fn new() -> Self {
        Self {
            tx: watch::channel(false).0,
        }
    }

    fn trigger(&self) {
        // send() is a no-op when no receiver happens to be alive, and one
        // only is while a task is in nap(), so a stop raised while every
        // worker was busy would be thrown away.
        self.tx.send_replace(true);
    }

    fn stopped(&self) -> bool {
        *self.tx.borrow()
    }

    async fn nap(&self, how_long: Duration) {
        let mut rx = self.tx.subscribe();
        if *rx.borrow_and_update() {
            return;
        }
        tokio::select! {
            _ = sleep(how_long) => {}
            _ = rx.changed() => {}
        }
    }
}
