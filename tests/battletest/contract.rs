//! What every backend has to do, run against every backend.
//!
//! The four Postgres defects that survived a full unit suite survived
//! because the unit suite only ever spoke to the memory backend. A
//! behaviour asserted against one backend is a claim about one backend.
//! Everything in here is asserted against all three.

use crate::common::{drain, expect, fixture, job, tag_of, wrap, Fixture, Kind, Probe};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use toxi_queue::job::JobStatus;
use toxi_queue::Failure;

/// Generate one test per backend for each named behaviour.
macro_rules! contract {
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
    // Short, unique slot: Postgres table names are capped at 63 bytes.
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
    format!("{}_{:x}", kind.label(), h & 0xffff_ffff)
}

contract!(
    the_store_counts_what_is_waiting_and_what_is_in_flight,
    an_enqueued_job_comes_back_out,
    a_completed_job_does_not_come_back,
    the_queue_runs_dry_rather_than_repeating_itself,
    attempts_are_counted_across_redeliveries,
    priority_decides_what_runs_first,
    equal_priority_runs_in_the_order_it_arrived,
    a_scheduled_job_stays_invisible_until_its_time,
    a_job_past_its_limit_lands_in_the_dead_letter_queue,
    the_dead_letter_queue_keeps_the_attempt_count_and_the_error,
    a_job_retried_out_of_the_dead_letter_queue_runs_again,
    clearing_the_queue_leaves_nothing_runnable,
    two_workers_never_get_the_same_job,
);

async fn an_enqueued_job_comes_back_out(f: Fixture) {
    f.b().enqueue(job("hello")).await.unwrap();
    let got = f.b().dequeue().await.unwrap().expect("the job is waiting");
    assert_eq!(tag_of(&got), "hello");
    assert_eq!(
        got.status,
        JobStatus::Running,
        "a dequeued job is in flight, whatever the backend calls it"
    );
}

async fn a_completed_job_does_not_come_back(f: Fixture) {
    f.b().enqueue(job("once")).await.unwrap();
    let got = f.b().dequeue().await.unwrap().expect("the job is waiting");
    f.b().complete(&got.id).await.unwrap();
    assert!(
        f.b().dequeue().await.unwrap().is_none(),
        "a job marked complete must not be handed out again"
    );
}

async fn the_queue_runs_dry_rather_than_repeating_itself(f: Fixture) {
    for i in 0..10 {
        f.b().enqueue(job(&format!("j{i}"))).await.unwrap();
    }
    let seen = drain(f.b()).await;
    assert_eq!(seen.len(), 10, "ten in, ten out");
    assert_eq!(
        seen.iter().collect::<HashSet<_>>().len(),
        10,
        "and no duplicates: {seen:?}"
    );
}

async fn attempts_are_counted_across_redeliveries(f: Fixture) {
    f.b().enqueue(wrap(Probe::new("grinder").retries(10)))
        .await
        .unwrap();

    let mut seen = Vec::new();
    for _ in 0..3 {
        let j = f.b().dequeue().await.unwrap().expect("still queued");
        seen.push(j.attempts);
        // Hand it straight back, the way a worker does after a failure.
        f.b().retry(j).await.unwrap();
    }
    assert_eq!(
        seen,
        vec![1, 2, 3],
        "the attempt count has to grow or nothing can ever give up"
    );
}

async fn priority_decides_what_runs_first(f: Fixture) {
    for (tag, p) in [("low", 0), ("urgent", 10), ("middling", 5)] {
        f.b().enqueue(wrap(Probe::new(tag).prio(p))).await.unwrap();
    }
    assert_eq!(
        drain(f.b()).await,
        vec!["urgent", "middling", "low"],
        "priority is on the wrapper for a reason"
    );
}

async fn equal_priority_runs_in_the_order_it_arrived(f: Fixture) {
    for tag in ["first", "second", "third"] {
        f.b().enqueue(job(tag)).await.unwrap();
    }
    assert_eq!(drain(f.b()).await, vec!["first", "second", "third"]);
}

async fn a_scheduled_job_stays_invisible_until_its_time(f: Fixture) {
    let mut later = wrap(Probe::new("tomorrow").prio(100));
    later.scheduled_at = Some(chrono::Utc::now().timestamp() + 3600);
    f.b().enqueue(later).await.unwrap();

    assert!(
        f.b().dequeue().await.unwrap().is_none(),
        "a job scheduled an hour out must not run now, whatever its priority"
    );

    // A job that is due still comes out while the other one waits.
    f.b().enqueue(job("now")).await.unwrap();
    assert_eq!(drain(f.b()).await, vec!["now"]);
}

async fn a_job_past_its_limit_lands_in_the_dead_letter_queue(f: Fixture) {
    f.b().enqueue(wrap(Probe::new("doomed").retries(2)))
        .await
        .unwrap();

    let mut verdicts = Vec::new();
    for _ in 0..8 {
        let Some(j) = f.b().dequeue().await.unwrap() else {
            break;
        };
        verdicts.push(
            f.b().fail(&j.id, "nope".into())
                .await
                .expect("fail must not error"),
        );
    }

    // The backend is the only thing that knows which gauge moved, so it
    // has to say, and every backend has to say the same.
    assert_eq!(
        verdicts.last(),
        Some(&Failure::DeadLettered),
        "the last failure retired the job: {verdicts:?}"
    );
    assert!(
        verdicts[..verdicts.len() - 1]
            .iter()
            .all(|v| *v == Failure::Requeued),
        "every earlier failure had attempts left: {verdicts:?}"
    );
    assert_eq!(
        f.b().fail("no-such-job", "nope".into()).await.unwrap(),
        Failure::Unknown,
        "a job that was never in flight did not move"
    );

    let dead = f.b().list_dead_letter().await.unwrap();
    assert_eq!(
        dead.len(),
        1,
        "a job that keeps failing has to stop somewhere"
    );
    assert_eq!(tag_of(&dead[0]), "doomed");
    assert!(
        f.b().dequeue().await.unwrap().is_none(),
        "and it must not still be runnable"
    );
}

async fn the_dead_letter_queue_keeps_the_attempt_count_and_the_error(f: Fixture) {
    f.b().enqueue(wrap(Probe::new("burned").retries(2)))
        .await
        .unwrap();
    for _ in 0..8 {
        let Some(j) = f.b().dequeue().await.unwrap() else {
            break;
        };
        f.b().fail(&j.id, "disk on fire".into()).await.unwrap();
    }

    let dead = f.b().list_dead_letter().await.unwrap();
    assert_eq!(dead.len(), 1);
    let d = &dead[0];
    assert_eq!(
        d.status,
        JobStatus::DeadLetter,
        "a job in the dead letter queue should say so"
    );
    assert!(
        d.attempts >= 2,
        "the dead letter entry has to carry how many times it was tried, got {}",
        d.attempts
    );
    assert_eq!(
        d.error.as_deref(),
        Some("disk on fire"),
        "the whole point of the dead letter queue is finding out why"
    );
}

async fn a_job_retried_out_of_the_dead_letter_queue_runs_again(f: Fixture) {
    let w = wrap(Probe::new("second chance").retries(1));
    let id = w.id.clone();
    f.b().enqueue(w).await.unwrap();
    for _ in 0..6 {
        let Some(j) = f.b().dequeue().await.unwrap() else {
            break;
        };
        f.b().fail(&j.id, "nope".into()).await.unwrap();
    }
    assert_eq!(f.b().list_dead_letter().await.unwrap().len(), 1);

    f.b().retry_from_dead_letter(&id).await.unwrap();
    assert!(
        f.b().list_dead_letter().await.unwrap().is_empty(),
        "retrying out of the dead letter queue has to take it out of there"
    );
    let back = f
        .b()
        .dequeue()
        .await
        .unwrap()
        .expect("the retried job is runnable again");
    assert_eq!(tag_of(&back), "second chance");
}

async fn clearing_the_queue_leaves_nothing_runnable(f: Fixture) {
    for i in 0..5 {
        f.b().enqueue(job(&format!("j{i}"))).await.unwrap();
    }
    f.b().clear().await.unwrap();
    assert!(
        f.b().dequeue().await.unwrap().is_none(),
        "clear has to actually clear"
    );
}

async fn two_workers_never_get_the_same_job(f: Fixture) {
    const JOBS: usize = 200;
    for i in 0..JOBS {
        f.b().enqueue(job(&format!("j{i}"))).await.unwrap();
    }

    let a = f.backend.clone();
    let b = f.second_worker().await;
    let claimed: Arc<tokio::sync::Mutex<Vec<String>>> = Arc::new(tokio::sync::Mutex::new(vec![]));

    let mut tasks = Vec::new();
    for worker in [a, b] {
        let claimed = claimed.clone();
        tasks.push(tokio::spawn(async move {
            let mut idle = 0;
            loop {
                match worker.dequeue().await.expect("dequeue must not error") {
                    Some(j) => {
                        idle = 0;
                        claimed.lock().await.push(tag_of(&j));
                        worker.complete(&j.id).await.unwrap();
                    }
                    None => {
                        idle += 1;
                        if idle > 5 {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    let got = claimed.lock().await.clone();
    let unique: HashSet<_> = got.iter().collect();
    assert_eq!(
        unique.len(),
        got.len(),
        "two workers handed the same job means the job runs twice: {} claims, {} distinct",
        got.len(),
        unique.len()
    );
    assert_eq!(unique.len(), JOBS, "and between them they must get all of it");
}

/// The counts come from the store, not from this process's gauges, so a
/// handle freshly opened over a busy queue reads the real backlog.
async fn the_store_counts_what_is_waiting_and_what_is_in_flight(f: Fixture) {
    assert_eq!(f.b().count_pending().await.unwrap(), Some(0));
    assert_eq!(f.b().count_running().await.unwrap(), Some(0));

    for i in 0..3 {
        f.b().enqueue(job(&format!("j{i}"))).await.unwrap();
    }
    assert_eq!(f.b().count_pending().await.unwrap(), Some(3));

    let taken = f.b().dequeue().await.unwrap().expect("a job");
    assert_eq!(f.b().count_pending().await.unwrap(), Some(2));
    assert_eq!(f.b().count_running().await.unwrap(), Some(1));

    f.b().complete(&taken.id).await.unwrap();
    assert_eq!(f.b().count_running().await.unwrap(), Some(0));
}
