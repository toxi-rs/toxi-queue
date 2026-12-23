//! Reclaiming abandoned jobs on a real Postgres.
//!
//! Set `TOXI_QUEUE_TEST_DATABASE_URL` to run these; without it they skip,
//! because a lease only means anything once there is a server holding it.

use serde::{Deserialize, Serialize};
use std::time::Duration;
use toxi_queue::job::JobWrapper;
use toxi_queue::{Job, JobResult, PostgresBackend, QueueBackend};

#[derive(Serialize, Deserialize)]
struct Probe {
    tag: String,
}

#[async_trait::async_trait]
impl Job for Probe {
    async fn perform(&self) -> JobResult {
        Ok(())
    }
    fn max_retries(&self) -> u32 {
        2
    }
    fn name() -> &'static str {
        "probe"
    }
}

async fn backend(table: &str) -> Option<(PostgresBackend, sqlx::PgPool)> {
    let url = std::env::var("TOXI_QUEUE_TEST_DATABASE_URL")
        .ok()
        .filter(|u| !u.is_empty())?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("test database reachable");
    for t in [table.to_string(), format!("{table}_dlq")] {
        sqlx::query(&format!("DROP TABLE IF EXISTS {t}"))
            .execute(&pool)
            .await
            .unwrap();
    }
    let b = PostgresBackend::new(pool.clone(), table).await.unwrap();
    Some((b, pool))
}

fn probe(tag: &str) -> JobWrapper {
    JobWrapper::new(&Probe { tag: tag.into() }).unwrap()
}

async fn count(pool: &sqlx::PgPool, table: &str, status: &str) -> i64 {
    sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {table} WHERE status = '{status}'"
    ))
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn a_job_whose_worker_never_came_back_is_handed_out_again() {
    let Some((b, pool)) = backend("tq_reclaim").await else {
        return;
    };
    b.enqueue(probe("in flight")).await.unwrap();

    let claimed = b.dequeue().await.unwrap().expect("a job to claim");
    // The worker is killed here. No complete, no fail, no retry.
    assert_eq!(count(&pool, "tq_reclaim", "running").await, 1);
    assert!(
        b.dequeue().await.unwrap().is_none(),
        "while it is leased, nobody else may have it"
    );

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(b.reclaim(Duration::from_millis(10)).await.unwrap(), 1);
    assert_eq!(count(&pool, "tq_reclaim", "pending").await, 1);

    let again = b.dequeue().await.unwrap().expect("reclaimed and runnable");
    assert_eq!(again.id, claimed.id);
    assert_eq!(again.attempts, 2, "the attempt it was lost on still counts");
}

#[tokio::test]
async fn a_lease_younger_than_the_window_is_left_alone() {
    let Some((b, pool)) = backend("tq_reclaim_young").await else {
        return;
    };
    b.enqueue(probe("busy")).await.unwrap();
    b.dequeue().await.unwrap().expect("a job to claim");

    assert_eq!(b.reclaim(Duration::from_secs(600)).await.unwrap(), 0);
    assert_eq!(count(&pool, "tq_reclaim_young", "running").await, 1);
    assert!(
        b.dequeue().await.unwrap().is_none(),
        "a job someone is still working on is not up for grabs"
    );
}

#[tokio::test]
async fn reclaiming_does_not_add_an_attempt_of_its_own() {
    let Some((b, _pool)) = backend("tq_reclaim_attempts").await else {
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

    assert_eq!(
        seen,
        vec![1, 2, 3],
        "one attempt per delivery, not two, and still climbing"
    );
}

#[tokio::test]
async fn a_job_reclaimed_over_and_over_still_reaches_the_dead_letter_queue() {
    // Not tq_reclaim_dlq: that is the dead letter table tq_reclaim already
    // owns, and the two tests then create and drop it underneath each other.
    let Some((b, _pool)) = backend("tq_reclaim_deadletter").await else {
        return;
    };
    b.enqueue(probe("doomed")).await.unwrap();

    // max_retries is 2, so the third delivery is past the limit.
    for _ in 0..3 {
        b.dequeue().await.unwrap().expect("still runnable");
        tokio::time::sleep(Duration::from_millis(20)).await;
        b.reclaim(Duration::from_millis(5)).await.unwrap();
    }

    let job = b.dequeue().await.unwrap().expect("still runnable");
    assert!(job.attempts > 2);
    b.fail(&job.id, "gave up".into()).await.unwrap();

    let dead = b.list_dead_letter().await.unwrap();
    assert_eq!(dead.len(), 1, "reclaiming must not make a job immortal");
    assert_eq!(dead[0].name, "probe");
}

#[tokio::test]
async fn reclaim_leaves_pending_and_finished_work_alone() {
    let Some((b, pool)) = backend("tq_reclaim_scope").await else {
        return;
    };
    b.enqueue(probe("waiting")).await.unwrap();
    b.enqueue(probe("done")).await.unwrap();

    let done = b.dequeue().await.unwrap().unwrap();
    b.complete(&done.id).await.unwrap();

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        b.reclaim(Duration::from_millis(1)).await.unwrap(),
        0,
        "nothing was in flight"
    );
    assert_eq!(count(&pool, "tq_reclaim_scope", "pending").await, 1);
}
