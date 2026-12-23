//! What the worker has to do, run against every backend.
//!
//! Everything here goes through `Worker`, the way an application does:
//! enqueue, start the worker, watch what the job itself wrote down. No test
//! here calls `perform` on its own behalf.

use crate::common::{expect, fixture, Fixture, Kind};
use crate::jobs::{ledger, until, Busy, Flag, Shaky};
use std::sync::Arc;
use std::time::Duration;
use toxi_queue::job::JobWrapper;
use toxi_queue::{Queue, Worker, WorkerHandle};

macro_rules! worker_contract {
    ($($name:ident),+ $(,)?) => {
        mod on_memory {
            $(
                #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
                async fn $name() {
                    super::run(super::Kind::Memory, stringify!($name), super::$name).await
                }
            )+
        }
        mod on_postgres {
            $(
                #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
                async fn $name() {
                    super::run(super::Kind::Postgres, stringify!($name), super::$name).await
                }
            )+
        }
        mod on_redis {
            $(
                #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
                async fn $name() {
                    super::run(super::Kind::Redis, stringify!($name), super::$name).await
                }
            )+
        }
    };
}

async fn run<F, Fut>(kind: Kind, name: &str, body: F)
where
    F: FnOnce(Fixture) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let slot = short(name, kind);
    let Some(f) = fixture(kind, &slot).await else {
        return;
    };
    expect(kind, name, body(f)).await
}

fn short(name: &str, kind: Kind) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in name.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("w{}_{:x}", kind.label(), h & 0xffff_ffff)
}

/// The queue over a fixture's backend, plus the tag its jobs write under.
fn setup(f: &Fixture) -> (Arc<Queue>, String) {
    (Arc::new(Queue::new(f.backend.clone())), f.slot.clone())
}

/// A worker that knows every job type in this file, polling hard enough
/// that a test does not spend its life waiting for the next tick.
fn worker(queue: &Arc<Queue>, count: usize) -> WorkerHandle {
    Worker::new(queue.clone())
        .register::<Flag>()
        .register::<Shaky>()
        .register::<Busy>()
        .worker_count(count)
        .poll_interval(Duration::from_millis(20))
        .no_reclaim()
        .spawn()
}

worker_contract!(
    the_worker_runs_the_job_it_was_given,
    a_failing_job_is_tried_again_until_it_works,
    a_job_that_never_works_lands_in_the_dead_letter_queue_with_its_error,
    a_panicking_job_is_caught_and_does_not_take_the_worker_with_it,
    a_job_nobody_registered_reaches_the_dead_letter_queue,
    priority_decides_what_the_worker_picks_up_first,
    a_scheduled_job_does_not_run_before_its_time,
    the_worker_runs_no_more_at_once_than_it_was_told_to,
    shutdown_waits_for_the_job_in_flight,
    a_cron_job_comes_back_round,
);

async fn the_worker_runs_the_job_it_was_given(f: Fixture) {
    let (queue, tag) = setup(&f);
    queue
        .enqueue(JobWrapper::new(&Flag::new(&tag)).unwrap())
        .await
        .unwrap();

    let handle = worker(&queue, 1);
    let l = until(&tag, Duration::from_secs(10), |l| l.runs >= 1).await;
    handle.shutdown().await;

    assert_eq!(l.runs, 1, "perform() has to run, exactly once");
    assert_eq!(l.notes, vec!["ran"]);
    assert!(
        queue.list_dead_letter().await.unwrap().is_empty(),
        "a job that worked is not dead"
    );
}

async fn a_failing_job_is_tried_again_until_it_works(f: Fixture) {
    let (queue, tag) = setup(&f);
    // Fails twice, then works, with budget to spare.
    queue
        .enqueue(JobWrapper::new(&Shaky::new(&tag, 2, 5)).unwrap())
        .await
        .unwrap();

    let handle = worker(&queue, 1);
    let l = until(&tag, Duration::from_secs(20), |l| {
        l.notes.contains(&"worked".to_string())
    })
    .await;
    handle.shutdown().await;

    assert_eq!(l.runs, 3, "two failures and the run that worked");
    assert!(
        queue.list_dead_letter().await.unwrap().is_empty(),
        "it worked in the end, so nothing is dead"
    );
}

async fn a_job_that_never_works_lands_in_the_dead_letter_queue_with_its_error(f: Fixture) {
    let (queue, tag) = setup(&f);
    // Never works, and is allowed two attempts.
    queue
        .enqueue(JobWrapper::new(&Shaky::new(&tag, 99, 2)).unwrap())
        .await
        .unwrap();

    let handle = worker(&queue, 1);
    let mut dead = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        dead = queue.list_dead_letter().await.unwrap();
        if !dead.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    handle.shutdown().await;

    assert_eq!(dead.len(), 1, "it has to end up somewhere");
    assert_eq!(dead[0].attempts, 2, "both attempts counted");
    assert_eq!(
        dead[0].error.as_deref(),
        Some("Job failed: shaky failed on run 2"),
        "the reason it died is the reason it gave"
    );
    assert_eq!(ledger(&tag).runs, 2, "tried twice and no more");
}

async fn a_panicking_job_is_caught_and_does_not_take_the_worker_with_it(f: Fixture) {
    let (queue, tag) = setup(&f);
    queue
        .enqueue(JobWrapper::new(&Shaky::new(&tag, 1, 4).panicking()).unwrap())
        .await
        .unwrap();

    let handle = worker(&queue, 1);
    let l = until(&tag, Duration::from_secs(20), |l| {
        l.notes.contains(&"worked".to_string())
    })
    .await;

    // Still alive after the panic: hand it something else.
    queue
        .enqueue(JobWrapper::new(&Flag::new(&tag).mark("after")).unwrap())
        .await
        .unwrap();
    let after = until(&tag, Duration::from_secs(10), |l| {
        l.notes.contains(&"after".to_string())
    })
    .await;
    handle.shutdown().await;

    assert_eq!(l.runs, 2, "the panic counted as an attempt and it ran again");
    assert!(
        after.notes.contains(&"after".to_string()),
        "the worker kept going after a job panicked"
    );
}

async fn a_job_nobody_registered_reaches_the_dead_letter_queue(f: Fixture) {
    let (queue, tag) = setup(&f);
    let mut wrapper = JobWrapper::new(&Flag::new(&tag)).unwrap();
    wrapper.max_retries = 1;
    queue.enqueue(wrapper).await.unwrap();

    // A worker that knows about everything except the job it is handed.
    let handle = Worker::new(queue.clone())
        .register::<Busy>()
        .worker_count(1)
        .poll_interval(Duration::from_millis(20))
        .no_reclaim()
        .spawn();

    let mut dead = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        dead = queue.list_dead_letter().await.unwrap();
        if !dead.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    handle.shutdown().await;

    assert_eq!(dead.len(), 1);
    assert!(
        dead[0]
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("no job type is registered"),
        "the entry has to say why nothing ran: {:?}",
        dead[0].error
    );
    assert_eq!(ledger(&tag).runs, 0, "nothing ran");
}

async fn priority_decides_what_the_worker_picks_up_first(f: Fixture) {
    let (queue, tag) = setup(&f);
    // Everything is waiting before the worker starts, so the order it
    // comes out in is the queue's decision and not a race with enqueue.
    for (mark, prio) in [("low", 0), ("high", 10), ("middle", 5)] {
        queue
            .enqueue(JobWrapper::new(&Flag::new(&tag).mark(mark).prio(prio)).unwrap())
            .await
            .unwrap();
    }

    let handle = worker(&queue, 1);
    let l = until(&tag, Duration::from_secs(20), |l| l.notes.len() >= 3).await;
    handle.shutdown().await;

    assert_eq!(l.notes, vec!["high", "middle", "low"]);
}

async fn a_scheduled_job_does_not_run_before_its_time(f: Fixture) {
    let (queue, tag) = setup(&f);
    let wrapper = JobWrapper::new(&Flag::new(&tag))
        .unwrap()
        .with_delay(Duration::from_secs(4));
    queue.enqueue(wrapper).await.unwrap();

    let handle = worker(&queue, 1);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(ledger(&tag).runs, 0, "it is not due yet");

    let l = until(&tag, Duration::from_secs(15), |l| l.runs >= 1).await;
    handle.shutdown().await;
    assert_eq!(l.runs, 1, "and it does run once it is due");
}

async fn the_worker_runs_no_more_at_once_than_it_was_told_to(f: Fixture) {
    let (queue, tag) = setup(&f);
    for _ in 0..8 {
        queue
            .enqueue(JobWrapper::new(&Busy::new(&tag, 150)).unwrap())
            .await
            .unwrap();
    }

    let handle = worker(&queue, 2);
    let l = until(&tag, Duration::from_secs(30), |l| l.notes.len() >= 8).await;
    handle.shutdown().await;

    assert_eq!(l.notes.len(), 8, "all eight ran");
    assert!(l.peak <= 2, "two workers, never more than two at once: saw {}", l.peak);
    assert!(l.peak >= 2, "two workers that never overlap are not two workers");
}

async fn shutdown_waits_for_the_job_in_flight(f: Fixture) {
    let (queue, tag) = setup(&f);
    queue
        .enqueue(JobWrapper::new(&Busy::new(&tag, 1500)).unwrap())
        .await
        .unwrap();

    let handle = worker(&queue, 1);
    // Wait until it is genuinely inside perform, then pull the plug.
    until(&tag, Duration::from_secs(10), |l| l.live >= 1).await;
    handle.shutdown().await;

    let l = ledger(&tag);
    assert_eq!(l.live, 0, "shutdown returned while a job was still running");
    assert_eq!(l.notes, vec!["finished"], "the job in flight got to finish");
    assert!(
        queue.list_dead_letter().await.unwrap().is_empty(),
        "an orderly shutdown loses nothing"
    );
    // Accounted for, so a reclaim has nothing to find.
    assert_eq!(queue.reclaim(Duration::ZERO).await.unwrap(), 0);
}

async fn a_cron_job_comes_back_round(f: Fixture) {
    let (queue, tag) = setup(&f);
    // Every second, so a handful of runs fit inside the test.
    let wrapper = JobWrapper::new(&Flag::new(&tag))
        .unwrap()
        .with_cron("* * * * * *".to_string())
        .expect("the expression parses");
    assert!(wrapper.scheduled_at.is_some());
    queue.enqueue(wrapper).await.unwrap();

    let handle = worker(&queue, 1);
    let l = until(&tag, Duration::from_secs(15), |l| l.runs >= 3).await;
    handle.shutdown().await;

    assert!(
        l.runs >= 3,
        "a recurring job that runs once is not recurring: ran {}",
        l.runs
    );
}
