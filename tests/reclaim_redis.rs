//! Reclaiming abandoned jobs on a real Redis.
//!
//! Set `TOXI_QUEUE_TEST_REDIS_URL` to run these; without it they skip.

use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use toxi_queue::job::JobWrapper;
use toxi_queue::{Job, JobResult, QueueBackend, RedisBackend};

#[derive(Serialize, Deserialize)]
struct Probe {
    tag: String,
    // An empty list round trips through the backend untouched only if
    // nothing on the way re-encodes the payload.
    marks: Vec<i32>,
}

#[async_trait::async_trait]
impl Job for Probe {
    async fn perform(&self) -> JobResult {
        Ok(())
    }
    fn max_retries(&self) -> u32 {
        2
    }
    fn name(&self) -> &'static str {
        "probe"
    }
}

fn url() -> Option<String> {
    std::env::var("TOXI_QUEUE_TEST_REDIS_URL")
        .ok()
        .filter(|u| !u.is_empty())
}

async fn backend(slot: &str) -> Option<(RedisBackend, redis::aio::MultiplexedConnection, String)> {
    let url = url()?;
    let key = format!("tq_reclaim_{slot}_{}", std::process::id());
    let client = redis::Client::open(url.clone()).expect("a redis url");
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .expect("test redis reachable");
    let _: () = conn
        .del(&[
            key.clone(),
            format!("{key}_dlq"),
            format!("{key}_failed"),
            format!("{key}_inflight"),
            format!("{key}_leases"),
            format!("{key}_attempts"),
            format!("{key}_payloads"),
            format!("{key}_scheduled"),
            format!("{key}_seq"),
        ])
        .await
        .unwrap();
    Some((RedisBackend::new(&url, &key).expect("backend opens"), conn, key))
}

fn probe(tag: &str) -> JobWrapper {
    JobWrapper::new(&Probe {
        tag: tag.into(),
        marks: Vec::new(),
    })
    .unwrap()
}

#[tokio::test]
async fn a_job_whose_worker_never_came_back_is_handed_out_again() {
    let Some((b, mut conn, key)) = backend("basic").await else {
        return;
    };
    b.enqueue(probe("in flight")).await.unwrap();

    let claimed = b.dequeue().await.unwrap().expect("a job to claim");
    let queued: u64 = conn.zcard(&key).await.unwrap();
    assert_eq!(queued, 0, "it is out of the queue");
    assert_eq!(
        b.in_flight_count().await.unwrap(),
        1,
        "and the lease was written with the pop, not after it"
    );
    assert!(b.dequeue().await.unwrap().is_none());

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(b.reclaim(Duration::from_millis(10)).await.unwrap(), 1);
    assert_eq!(b.in_flight_count().await.unwrap(), 0);

    let again = b.dequeue().await.unwrap().expect("reclaimed and runnable");
    assert_eq!(again.id, claimed.id);
    assert_eq!(again.attempts, 2, "the attempt it was lost on still counts");
    let payload: Probe = serde_json::from_value(again.payload).expect("payload survived");
    assert_eq!(payload.tag, "in flight");
    assert!(payload.marks.is_empty(), "an empty list is still a list");
}

#[tokio::test]
async fn a_lease_younger_than_the_window_is_left_alone() {
    let Some((b, _conn, _key)) = backend("young").await else {
        return;
    };
    b.enqueue(probe("busy")).await.unwrap();
    b.dequeue().await.unwrap().expect("a job to claim");

    assert_eq!(b.reclaim(Duration::from_secs(600)).await.unwrap(), 0);
    assert_eq!(b.in_flight_count().await.unwrap(), 1);
    assert!(b.dequeue().await.unwrap().is_none());
}

#[tokio::test]
async fn accounting_for_a_job_releases_its_lease() {
    let Some((b, _conn, _key)) = backend("release").await else {
        return;
    };
    for tag in ["done", "failed", "retried", "dead"] {
        b.enqueue(probe(tag)).await.unwrap();
    }

    let done = b.dequeue().await.unwrap().unwrap();
    b.complete(&done.id).await.unwrap();
    let failed = b.dequeue().await.unwrap().unwrap();
    b.fail(&failed.id, "nope".into()).await.unwrap();
    let retried = b.dequeue().await.unwrap().unwrap();
    b.retry(retried).await.unwrap();
    let dead = b.dequeue().await.unwrap().unwrap();
    b.move_to_dead_letter(dead).await.unwrap();

    assert_eq!(b.in_flight_count().await.unwrap(), 0);
    assert_eq!(
        b.reclaim(Duration::ZERO).await.unwrap(),
        0,
        "nothing accounted for may be handed out twice"
    );
}

#[tokio::test]
async fn reclaiming_does_not_add_an_attempt_of_its_own() {
    let Some((b, _conn, _key)) = backend("attempts").await else {
        return;
    };
    b.enqueue(probe("counted")).await.unwrap();

    let mut seen = Vec::new();
    for _ in 0..3 {
        let job = b.dequeue().await.unwrap().expect("still runnable");
        seen.push(job.attempts);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(b.reclaim(Duration::from_millis(5)).await.unwrap(), 1);
    }

    assert_eq!(seen, vec![1, 2, 3]);
}

#[tokio::test]
async fn a_job_reclaimed_over_and_over_still_runs_out_of_attempts() {
    let Some((b, _conn, _key)) = backend("dlq").await else {
        return;
    };
    b.enqueue(probe("doomed")).await.unwrap();

    let mut dead = None;
    for _ in 0..6 {
        let job = b.dequeue().await.unwrap().expect("still runnable");
        if job.attempts > job.max_retries {
            dead = Some(job.id.clone());
            b.move_to_dead_letter(job).await.unwrap();
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
        b.reclaim(Duration::from_millis(5)).await.unwrap();
    }

    assert!(dead.is_some(), "reclaiming must not make a job immortal");
    assert_eq!(b.list_dead_letter().await.unwrap().len(), 1);
    assert!(b.dequeue().await.unwrap().is_none());
}

#[tokio::test]
async fn a_reclaimed_job_keeps_its_place_in_the_queue() {
    let Some((b, _conn, _key)) = backend("place").await else {
        return;
    };
    for tag in ["first", "second"] {
        b.enqueue(probe(tag)).await.unwrap();
    }

    b.dequeue().await.unwrap().expect("first"); // the worker dies here
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(b.reclaim(Duration::from_millis(5)).await.unwrap(), 1);

    let mut order = Vec::new();
    while let Some(j) = b.dequeue().await.unwrap() {
        order.push(
            serde_json::from_value::<Probe>(j.payload)
                .expect("payload decodes")
                .tag,
        );
    }
    assert_eq!(order, vec!["first", "second"], "it went to the back");
}
