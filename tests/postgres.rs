//! The Postgres backend against a real Postgres.
//!
//! Set `TOXI_QUEUE_TEST_DATABASE_URL` to run these; without it they skip,
//! because the behaviour they cover only exists once there is a server on
//! the other end.

use serde::{Deserialize, Serialize};
use toxi_queue::job::{JobStatus, JobWrapper};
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
    fn name(&self) -> &'static str {
        "probe"
    }
}

fn url() -> Option<String> {
    std::env::var("TOXI_QUEUE_TEST_DATABASE_URL").ok()
}

async fn backend(table: &str) -> Option<(PostgresBackend, sqlx::PgPool)> {
    let url = url()?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("test database reachable");
    sqlx::query(&format!("DROP TABLE IF EXISTS {table}"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(&format!("DROP TABLE IF EXISTS {table}_dlq"))
        .execute(&pool)
        .await
        .unwrap();
    let b = PostgresBackend::new(pool.clone(), table).await.unwrap();
    Some((b, pool))
}

fn probe(tag: &str) -> JobWrapper {
    JobWrapper::new(&Probe { tag: tag.into() }).unwrap()
}

#[tokio::test]
async fn attempts_accumulate_across_dequeues() {
    let Some((b, _pool)) = backend("tq_attempts").await else {
        return;
    };
    b.enqueue(probe("a")).await.unwrap();

    let mut seen = Vec::new();
    for _ in 0..3 {
        let job = b.dequeue().await.unwrap().expect("a job is waiting");
        seen.push(job.attempts);
        // Hand it straight back, the way a worker does after a failure.
        b.retry(job).await.unwrap();
    }
    assert_eq!(
        seen,
        vec![1, 2, 3],
        "the attempt count has to grow or nothing can ever give up"
    );
}

#[tokio::test]
async fn a_job_past_its_limit_reaches_the_dead_letter_queue() {
    let Some((b, _pool)) = backend("tq_dlq").await else {
        return;
    };
    b.enqueue(probe("doomed")).await.unwrap();

    for _ in 0..6 {
        let Some(job) = b.dequeue().await.unwrap() else {
            break;
        };
        b.fail(&job.id, "nope".into())
            .await
            .expect("fail must not error");
    }

    let dead = b.list_dead_letter().await.unwrap();
    assert_eq!(dead.len(), 1, "a job that keeps failing has to stop somewhere");
    assert_eq!(dead[0].name, "probe");
    assert!(
        b.dequeue().await.unwrap().is_none(),
        "it should not still be in the main queue"
    );
}

#[tokio::test]
async fn the_dead_letter_queue_takes_the_same_job_twice() {
    let Some((b, _pool)) = backend("tq_twice").await else {
        return;
    };
    let job = probe("boomerang");
    let id = job.id.clone();
    b.enqueue(job).await.unwrap();

    for round in 0..2 {
        for _ in 0..6 {
            let Some(job) = b.dequeue().await.unwrap() else {
                break;
            };
            b.fail(&job.id, format!("round {round}")).await.unwrap();
        }
        assert_eq!(b.list_dead_letter().await.unwrap().len(), 1, "round {round}");
        if round == 0 {
            b.retry_from_dead_letter(&id)
                .await
                .expect("a second trip through the dead letter queue must work");
        }
    }
}

#[tokio::test]
async fn a_job_the_queue_no_longer_holds_is_still_recorded() {
    let Some((b, _pool)) = backend("tq_orphan").await else {
        return;
    };
    // A worker that decoded a payload it cannot run has the wrapper in hand
    // but the row may already be gone.
    let mut job = probe("poison");
    job.status = JobStatus::Failed;
    job.error = Some("undecodable payload".into());
    b.move_to_dead_letter(job).await.unwrap();

    let dead = b.list_dead_letter().await.unwrap();
    assert_eq!(dead.len(), 1, "move_to_dead_letter must not drop the job");
    assert_eq!(dead[0].error.as_deref(), Some("undecodable payload"));
}

#[tokio::test]
async fn dequeue_does_not_read_the_whole_table() {
    let Some((b, pool)) = backend("tq_plan").await else {
        return;
    };
    sqlx::query(
        "INSERT INTO tq_plan (id, payload, priority, attempts, max_attempts, scheduled_at, status)
         SELECT gen_random_uuid()::text, '{}'::jsonb, 0, 0, 3, now() + interval '1 year', 'pending'
         FROM generate_series(1, 20000)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE tq_plan").execute(&pool).await.unwrap();

    let plan: String = sqlx::query_scalar::<_, String>(
        "EXPLAIN (FORMAT TEXT) SELECT id FROM tq_plan
         WHERE status = 'pending' AND COALESCE(scheduled_at, created_at) <= NOW()
         ORDER BY priority DESC, COALESCE(scheduled_at, created_at) ASC
         LIMIT 1 FOR UPDATE SKIP LOCKED",
    )
    .fetch_all(&pool)
    .await
    .unwrap()
    .join("\n");

    assert!(
        !plan.contains("Seq Scan"),
        "every poll scanning the whole table is the queue's own cost: {plan}"
    );
    assert!(b.dequeue().await.unwrap().is_none());
}
