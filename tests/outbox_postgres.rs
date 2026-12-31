//! Draining an outbox table another service writes, on a real Postgres.
//!
//! Set `TOXI_QUEUE_TEST_DATABASE_URL` to run these; without it they skip.

use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use toxi_queue::{
    Job, JobResult, OutboxBackend, OutboxDone, OutboxMapping, Queue, QueueBackend, QueueError,
    Worker,
};

static SENT: AtomicUsize = AtomicUsize::new(0);

#[derive(Serialize, Deserialize)]
struct SendInvoice {
    amount: i64,
}

#[async_trait::async_trait]
impl Job for SendInvoice {
    async fn perform(&self) -> JobResult {
        if self.amount < 0 {
            return Err(QueueError::JobFailed("negative amount".into()));
        }
        SENT.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn backoff(&self, _attempt: u32) -> Duration {
        Duration::ZERO
    }
    fn name() -> &'static str {
        "send_invoice"
    }
}

async fn pool() -> Option<sqlx::PgPool> {
    let url = std::env::var("TOXI_QUEUE_TEST_DATABASE_URL").ok().filter(|u| !u.is_empty())?;
    Some(
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("test database reachable"),
    )
}

async fn exec(pool: &sqlx::PgPool, sql: &str) {
    sqlx::query(sql).execute(pool).await.expect(sql);
}

#[tokio::test]
async fn a_worker_drains_an_outbox_by_column_mapping() {
    let Some(pool) = pool().await else { return };
    exec(&pool, "DROP TABLE IF EXISTS billing_outbox").await;
    exec(
        &pool,
        "CREATE TABLE billing_outbox (
            event_id BIGSERIAL PRIMARY KEY,
            kind TEXT NOT NULL,
            body JSONB NOT NULL,
            sent_at TIMESTAMPTZ,
            locked_until TIMESTAMPTZ,
            tries INTEGER NOT NULL DEFAULT 0,
            failure TEXT
        )",
    )
    .await;
    exec(
        &pool,
        r#"INSERT INTO billing_outbox (kind, body) VALUES
           ('send_invoice', '{"amount": 10}'),
           ('send_invoice', '{"amount": -1}'),
           ('send_invoice', '{"amount": 20}')"#,
    )
    .await;

    let mapping = OutboxMapping::new("billing_outbox", "unused")
        .name_column("kind")
        .id_column("event_id")
        .payload_column("body")
        .attempts_column(Some("tries"))
        .error_column(Some("failure"))
        .on_done(OutboxDone::Mark("sent_at".into()))
        .max_attempts(2);
    let backend = Arc::new(OutboxBackend::new(pool.clone(), mapping).await.unwrap());
    let queue = Arc::new(Queue::new(backend.clone()));

    SENT.store(0, Ordering::SeqCst);
    let handle = Worker::new(queue.clone())
        .register::<SendInvoice>()
        .worker_count(2)
        .poll_interval(Duration::from_millis(20))
        .spawn();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    handle.shutdown().await;

    assert_eq!(SENT.load(Ordering::SeqCst), 2);
    let sent: i64 = sqlx::query_scalar("SELECT count(*) FROM billing_outbox WHERE sent_at IS NOT NULL")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(sent, 2);

    let dead = backend.list_dead_letter().await.unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].name, "send_invoice");
    assert_eq!(dead[0].attempts, 2);
    assert!(dead[0].error.as_deref().unwrap_or("").contains("negative amount"));

    backend.retry_from_dead_letter(&dead[0].id).await.unwrap();
    assert!(backend.list_dead_letter().await.unwrap().is_empty());
    let again = backend.dequeue().await.unwrap().expect("claimable again");
    assert_eq!(again.id, dead[0].id);
    assert_eq!(again.attempts, 1);
    // claimed, so nobody else gets it
    assert!(backend.dequeue().await.unwrap().is_none());

    assert!(backend.enqueue(again).await.is_err());
    assert!(backend.clear().await.is_err());
    exec(&pool, "DROP TABLE billing_outbox").await;
}

#[tokio::test]
async fn delete_mode_and_a_fixed_job_name() {
    let Some(pool) = pool().await else { return };
    exec(&pool, "DROP TABLE IF EXISTS mail_outbox").await;
    exec(
        &pool,
        "CREATE TABLE mail_outbox (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), payload JSON NOT NULL, locked_until TIMESTAMPTZ)",
    )
    .await;
    exec(&pool, r#"INSERT INTO mail_outbox (payload) VALUES ('{"amount": 1}')"#).await;

    let mapping = OutboxMapping::new("mail_outbox", "send_invoice")
        .attempts_column(None)
        .error_column(None)
        .on_done(OutboxDone::Delete);
    let backend = OutboxBackend::new(pool.clone(), mapping).await.unwrap();

    let job = backend.dequeue().await.unwrap().expect("one row");
    assert_eq!(job.name, "send_invoice");
    assert_eq!(job.payload["amount"], 1);
    backend.complete(&job.id).await.unwrap();
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM mail_outbox").fetch_one(&pool).await.unwrap();
    assert_eq!(left, 0);

    assert!(OutboxBackend::new(pool.clone(), OutboxMapping::new("mail_outbox; drop", "x")).await.is_err());
    assert!(OutboxBackend::new(pool.clone(), OutboxMapping::new("mail_outbox", "x").id_column("nope")).await.is_err());
    exec(&pool, "DROP TABLE mail_outbox").await;
}
