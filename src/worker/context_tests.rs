//! Shared state through JobContext, fixed intervals, and a recurring job
//! that keeps going after a run is dead-lettered.

use super::*;
use crate::job::JobWrapper;
use crate::{Job, JobContext, QueueError};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};

struct AppState {
    hits: AtomicUsize,
    greeting: String,
}

#[derive(Serialize, Deserialize)]
struct Visit {
    by: u32,
}

#[async_trait::async_trait]
impl Job for Visit {
    async fn perform_with(&self, ctx: &JobContext) -> crate::Result<()> {
        let state = ctx.require::<Arc<AppState>>()?;
        assert_eq!(state.greeting, "hi");
        assert_eq!(ctx.name(), "visit");
        assert_eq!(ctx.attempt(), 1);
        assert!(!ctx.job_id().is_empty());
        state.hits.fetch_add(self.by as usize, Ordering::SeqCst);
        Ok(())
    }
    fn name() -> &'static str {
        "visit"
    }
}

async fn run_for_a_moment(worker: Worker) {
    let handle = worker
        .worker_count(1)
        .poll_interval(Duration::from_millis(5))
        .no_reclaim()
        .spawn();
    tokio::time::sleep(Duration::from_millis(150)).await;
    handle.shutdown().await;
}

#[tokio::test]
async fn a_job_reads_the_state_set_on_the_worker() {
    let queue = Arc::new(Queue::memory());
    queue.enqueue(JobWrapper::new(&Visit { by: 3 }).unwrap()).await.unwrap();
    let state = Arc::new(AppState { hits: AtomicUsize::new(0), greeting: "hi".into() });

    run_for_a_moment(Worker::new(queue.clone()).register::<Visit>().state(state.clone())).await;

    assert_eq!(state.hits.load(Ordering::SeqCst), 3);
    assert_eq!(queue.get_stats().await.total_processed, 1);
    assert!(queue.list_dead_letter().await.unwrap().is_empty());
}

#[derive(Serialize, Deserialize)]
struct NoRetry;

#[async_trait::async_trait]
impl Job for NoRetry {
    async fn perform_with(&self, ctx: &JobContext) -> crate::Result<()> {
        ctx.require::<Arc<AppState>>().map(|_| ())
    }
    fn max_retries(&self) -> u32 {
        1
    }
    fn name() -> &'static str {
        "no_retry"
    }
}

#[tokio::test]
async fn missing_state_fails_the_job_naming_the_type() {
    let queue = Arc::new(Queue::memory());
    queue.enqueue(JobWrapper::new(&NoRetry).unwrap()).await.unwrap();

    run_for_a_moment(Worker::new(queue.clone()).register::<NoRetry>()).await;

    let dead = queue.list_dead_letter().await.unwrap();
    assert_eq!(dead.len(), 1);
    let error = dead[0].error.clone().unwrap();
    assert!(error.contains("AppState"), "{error}");
}

#[test]
fn a_fixed_interval_books_the_next_run_that_far_ahead() {
    let now = chrono::Utc::now().timestamp();
    let mut job = JobWrapper::new(&NoRetry)
        .unwrap()
        .with_interval(Duration::from_secs(30));
    assert_eq!(job.cron_schedule.as_deref(), Some("@every 30s"));
    let first = job.scheduled_at.unwrap();
    assert!((now + 29..=now + 31).contains(&first), "{first} vs {now}");

    job.attempts = 2;
    job.reschedule();
    let next = job.scheduled_at.unwrap();
    assert!((now + 29..=now + 32).contains(&next));
    assert_eq!(job.attempts, 0);
}

#[test]
fn an_every_expression_goes_through_with_cron_too() {
    let job = JobWrapper::new(&NoRetry).unwrap().with_cron("@every 5m".into()).unwrap();
    let now = chrono::Utc::now().timestamp();
    let at = job.scheduled_at.unwrap();
    assert!((now + 299..=now + 301).contains(&at));
    assert!(JobWrapper::new(&NoRetry).unwrap().with_cron("@every 0s".into()).is_err());
    assert!(JobWrapper::new(&NoRetry).unwrap().with_cron("@every soon".into()).is_err());
}

#[derive(Serialize, Deserialize)]
struct AlwaysFails;

#[async_trait::async_trait]
impl Job for AlwaysFails {
    async fn perform(&self) -> crate::Result<()> {
        Err(QueueError::JobFailed("nope".into()))
    }
    fn max_retries(&self) -> u32 {
        1
    }
    fn name() -> &'static str {
        "always_fails"
    }
}

#[tokio::test]
async fn a_recurring_job_keeps_its_series_after_a_dead_letter() {
    for wrapper in [
        JobWrapper::new(&AlwaysFails).unwrap().with_interval(Duration::from_secs(3600)),
        JobWrapper::new(&AlwaysFails).unwrap().with_cron("0 0 0 1 1 *".into()).unwrap(),
    ] {
        let queue = Arc::new(Queue::memory());
        // first run now
        let wrapper = wrapper.with_delay(Duration::ZERO);
        let id = wrapper.id.clone();
        queue.enqueue(wrapper).await.unwrap();

        run_for_a_moment(Worker::new(queue.clone()).register::<AlwaysFails>()).await;

        let dead = queue.list_dead_letter().await.unwrap();
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0].id, id);
        assert_eq!(queue.count_pending().await.unwrap(), Some(1), "the next run is booked");
    }
}

#[tokio::test]
async fn a_job_with_only_perform_still_runs() {
    static RAN: AtomicUsize = AtomicUsize::new(0);
    #[derive(Serialize, Deserialize)]
    struct Plain;
    #[async_trait::async_trait]
    impl Job for Plain {
        async fn perform(&self) -> crate::Result<()> {
            RAN.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let queue = Arc::new(Queue::memory());
    queue.enqueue(JobWrapper::new(&Plain).unwrap()).await.unwrap();
    run_for_a_moment(Worker::new(queue.clone()).register::<Plain>().state(5u32)).await;
    assert_eq!(RAN.load(Ordering::SeqCst), 1);
}
