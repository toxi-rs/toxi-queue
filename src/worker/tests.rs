use super::*;
use crate::job::JobWrapper;
use crate::queue::{MemoryBackend, Queue, QueueBackend};
use crate::Job;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Serialize, Deserialize)]
struct Slow;

#[async_trait::async_trait]
impl Job for Slow {
    async fn perform(&self) -> crate::Result<()> {
        Ok(())
    }
}

static COUNTED: AtomicUsize = AtomicUsize::new(0);

#[derive(Serialize, Deserialize)]
struct Counted;

#[async_trait::async_trait]
impl Job for Counted {
    async fn perform(&self) -> crate::Result<()> {
        COUNTED.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn name() -> &'static str {
        "counted"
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

#[test]
fn a_registry_answers_to_the_name_the_wrapper_carries() {
    let registry = JobRegistry::new().with::<Counted>();
    let wrapper = JobWrapper::new(&Counted).unwrap();
    assert_eq!(wrapper.name, "counted");
    assert!(registry.knows(&wrapper.name));
    assert!(!registry.knows("something_else"));
}

#[tokio::test]
async fn the_worker_runs_the_job_it_was_given() {
    COUNTED.store(0, Ordering::SeqCst);
    let queue = Arc::new(Queue::memory());
    queue.enqueue(JobWrapper::new(&Counted).unwrap()).await.unwrap();

    let handle = Worker::new(queue.clone())
        .register::<Counted>()
        .worker_count(1)
        .poll_interval(Duration::from_millis(5))
        .no_reclaim()
        .spawn();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while COUNTED.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    handle.shutdown().await;

    assert_eq!(COUNTED.load(Ordering::SeqCst), 1, "perform() has to run");
    assert_eq!(queue.get_stats().await.total_processed, 1);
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
    let sweeper = Worker::new(queue.clone())
        .worker_count(0)
        .reclaim_after(Duration::from_millis(40))
        .spawn();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut back = None;
    while tokio::time::Instant::now() < deadline {
        if let Some(job) = backend.dequeue().await.unwrap() {
            back = Some(job);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    sweeper.shutdown().await;

    let back = back.expect("the worker's sweep has to hand the job back");
    assert_eq!(back.id, claimed.id);
    assert_eq!(back.attempts, 2);
}

#[tokio::test]
async fn a_worker_with_nothing_registered_does_not_quietly_eat_the_job() {
    let backend = Arc::new(MemoryBackend::new());
    let queue = Arc::new(Queue::new(backend.clone()));
    let mut wrapper = JobWrapper::new(&Counted).unwrap();
    wrapper.max_retries = 0;
    queue.enqueue(wrapper).await.unwrap();

    let handle = Worker::new(queue.clone())
        .worker_count(1)
        .poll_interval(Duration::from_millis(5))
        .no_reclaim()
        .spawn();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while backend.list_dead_letter().await.unwrap().is_empty()
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    handle.shutdown().await;

    let dead = backend.list_dead_letter().await.unwrap();
    assert_eq!(dead.len(), 1);
    assert!(
        dead[0].error.as_deref().unwrap_or("").contains("registered"),
        "the entry has to say why: {:?}",
        dead[0].error
    );
}
