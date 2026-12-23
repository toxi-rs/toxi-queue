//! The Redis backend against a real Redis.

use crate::common::{expect, fixture, job, tag_of, Fixture, Kind};
use redis::AsyncCommands;
use std::time::Duration;

async fn rd(slot: &str) -> Option<Fixture> {
    fixture(Kind::Redis, slot).await
}

#[tokio::test]
async fn a_worker_that_dies_holding_a_job_does_not_lose_it() {
    let Some(f) = rd("rd_crash").await else { return };
    expect(
        Kind::Redis,
        "a_worker_that_dies_holding_a_job_does_not_lose_it",
        body_worker_death(f),
    )
    .await
}

async fn body_worker_death(f: Fixture) {
    f.b().enqueue(job("in flight")).await.unwrap();

    // Claimed, then the worker is gone. Nothing was completed or failed.
    let claimed = f.b().dequeue().await.unwrap().expect("a job to claim");
    drop(claimed);

    let mut recovered = None;
    for _ in 0..20 {
        // What a worker's own sweep does, on a window short enough that
        // the test does not sit here for fifteen minutes.
        f.b().reclaim(Duration::from_millis(50)).await.unwrap();
        if let Some(j) = f.b().dequeue().await.unwrap() {
            recovered = Some(j);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let j = recovered.expect(
        "a job claimed by a worker that never came back has to become runnable again",
    );
    assert_eq!(tag_of(&j), "in flight");
}

/// A Redis of this test's own. `CLIENT KILL` is server-wide, so cutting
/// connections on the shared instance would cut every other test with it.
#[tokio::test]
async fn the_queue_keeps_working_after_the_server_drops_every_connection() {
    let Some(url) = std::env::var("TOXI_QUEUE_TEST_REDIS_DISRUPT_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        eprintln!(
            "SKIP redis disruption: set TOXI_QUEUE_TEST_REDIS_DISRUPT_URL to a redis \
             nothing else is using (CLIENT KILL hits the whole server)"
        );
        return;
    };
    use toxi_queue::QueueBackend;
    let client = redis::Client::open(url.as_str()).expect("a redis url");
    let mut admin = client
        .get_multiplexed_async_connection()
        .await
        .expect("TOXI_QUEUE_TEST_REDIS_DISRUPT_URL is set but unusable");
    let _: () = redis::cmd("FLUSHALL")
        .query_async(&mut admin)
        .await
        .expect("flush the disruption instance");

    let b = toxi_queue::RedisBackend::new(&url, "jobs").expect("a redis backend");
    b.enqueue(job("before")).await.unwrap();
    assert!(b.dequeue().await.unwrap().is_some());

    let _: redis::Value = redis::cmd("CLIENT")
        .arg("KILL")
        .arg("TYPE")
        .arg("normal")
        .arg("SKIPME")
        .arg("yes")
        .query_async(&mut admin)
        .await
        .expect("CLIENT KILL");

    let mut last = None;
    for _ in 0..10 {
        match b.enqueue(job("after")).await {
            Ok(()) => {
                last = None;
                break;
            }
            Err(e) => {
                last = Some(e.to_string());
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    assert!(
        last.is_none(),
        "the backend never recovered from the server cutting its connections: {last:?}"
    );
    assert_eq!(
        tag_of(&b.dequeue().await.unwrap().expect("the new job")),
        "after"
    );
}

#[tokio::test]
async fn a_failure_is_recorded_somewhere_a_person_can_find_it() {
    let Some(f) = rd("rd_fail").await else { return };
    f.b().enqueue(job("sad")).await.unwrap();
    let j = f.b().dequeue().await.unwrap().unwrap();
    f.b().fail(&j.id, "it went wrong".into()).await.unwrap();

    let mut conn = f.conn().await;
    let failed: Vec<String> = conn
        .lrange(format!("{}_failed", f.slot), 0, -1)
        .await
        .unwrap();
    let dlq: Vec<String> = conn.lrange(format!("{}_dlq", f.slot), 0, -1).await.unwrap();
    let anywhere = failed.len() + dlq.len();
    assert_eq!(anywhere, 1, "the failure has to be written down somewhere");
    assert!(
        format!("{failed:?}{dlq:?}").contains("it went wrong"),
        "and the reason has to survive"
    );
}

#[tokio::test]
async fn retrying_out_of_the_dead_letter_queue_leaves_exactly_one_copy() {
    let Some(f) = rd("rd_round").await else { return };
    let w = job("boomerang");
    let id = w.id.clone();
    f.b().move_to_dead_letter(w).await.unwrap();
    assert_eq!(f.b().list_dead_letter().await.unwrap().len(), 1);

    // The removal is by value, so the re-serialised job has to match the
    // bytes that went in or the entry is left behind and the job is now in
    // two places.
    f.b().retry_from_dead_letter(&id).await.unwrap();
    assert!(
        f.b().list_dead_letter().await.unwrap().is_empty(),
        "the dead letter entry was not removed, so the job now exists twice"
    );
    assert_eq!(
        tag_of(&f.b().dequeue().await.unwrap().expect("back on the queue")),
        "boomerang"
    );
    assert!(f.b().dequeue().await.unwrap().is_none(), "and only once");
}

#[tokio::test]
async fn clearing_the_queue_does_not_leave_the_dead_letter_queue_behind() {
    let Some(f) = rd("rd_clear").await else { return };
    f.b().enqueue(job("live")).await.unwrap();
    f.b().move_to_dead_letter(job("dead")).await.unwrap();

    f.b().clear().await.unwrap();
    assert!(f.b().dequeue().await.unwrap().is_none());
    // The dead letter queue is a record, not a backlog. Clearing the queue
    // must not quietly take the evidence with it, and must not be what
    // keeps a stale entry alive either: whichever the backend chooses, all
    // three have to choose the same thing.
    let dead = f.b().list_dead_letter().await.unwrap();
    assert_eq!(
        dead.len(),
        1,
        "clear() emptied the dead letter queue, so the record of what failed is gone"
    );
}

#[tokio::test]
async fn a_large_burst_comes_back_whole() {
    let Some(f) = rd("rd_burst").await else { return };
    const N: usize = 5_000;
    for i in 0..N {
        f.b().enqueue(job(&format!("j{i}"))).await.unwrap();
    }
    let mut seen = std::collections::HashSet::new();
    while let Some(j) = f.b().dequeue().await.unwrap() {
        assert!(seen.insert(tag_of(&j)), "a job came back twice");
    }
    assert_eq!(seen.len(), N, "{N} in, {} out", seen.len());
}

/// The queue breaks a tie between two jobs of equal priority on the order
/// they arrived, and the thousandth job is not the hundredth.
#[tokio::test]
async fn a_long_run_of_equal_priority_keeps_its_order() {
    let Some(f) = rd("rd_order").await else { return };
    const N: usize = 2_000;
    for i in 0..N {
        f.b().enqueue(job(&format!("j{i}"))).await.unwrap();
    }

    let mut seen = Vec::with_capacity(N);
    while let Some(j) = f.b().dequeue().await.unwrap() {
        seen.push(tag_of(&j));
    }
    let want: Vec<String> = (0..N).map(|i| format!("j{i}")).collect();
    assert_eq!(seen, want);
}

/// The failure log is the only record of an attempt that was retried, so
/// it is kept, but a queue with a high failure rate must not grow Redis
/// without bound.
#[tokio::test]
async fn the_failure_log_stops_at_its_cap() {
    let Some(f) = rd("rd_faillog").await else { return };
    use toxi_queue::{QueueBackend, RedisBackend};

    const CAP: usize = 16;
    let backend = RedisBackend::new(&Kind::Redis.url().unwrap(), &f.slot)
        .unwrap()
        .failure_log_len(CAP);

    let mut wrapper = job("flaky");
    wrapper.max_retries = 10_000;
    backend.enqueue(wrapper).await.unwrap();

    for _ in 0..(CAP * 5) {
        let taken = backend.dequeue().await.unwrap().expect("the job comes back");
        backend.fail(&taken.id, "boom".into()).await.unwrap();
    }

    let mut conn = f.conn().await;
    let key = format!("{}_failed", f.slot);
    let len: usize = conn.llen(&key).await.unwrap();
    assert_eq!(len, CAP, "{} failures left {len} entries behind", CAP * 5);

    backend.clear().await.unwrap();
    let after: usize = conn.llen(&key).await.unwrap();
    assert_eq!(after, 0, "clear() leaves the failure log behind");
}

#[tokio::test]
async fn a_zero_cap_writes_no_failure_log_at_all() {
    let Some(f) = rd("rd_nofaillog").await else { return };
    use toxi_queue::{QueueBackend, RedisBackend};

    let backend = RedisBackend::new(&Kind::Redis.url().unwrap(), &f.slot)
        .unwrap()
        .failure_log_len(0);

    let mut wrapper = job("flaky");
    wrapper.max_retries = 10;
    backend.enqueue(wrapper).await.unwrap();

    for _ in 0..5 {
        let taken = backend.dequeue().await.unwrap().expect("the job comes back");
        backend.fail(&taken.id, "boom".into()).await.unwrap();
    }

    let mut conn = f.conn().await;
    let len: usize = conn.llen(format!("{}_failed", f.slot)).await.unwrap();
    assert_eq!(len, 0);
}
