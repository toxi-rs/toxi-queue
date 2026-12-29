//! The Redis backend.
//!
//! Nine keys derived from the one you name, and every operation that
//! touches more than one of them is a Lua script, so there is no instant at
//! which a job is in neither the queue nor the in-flight hash. The layout
//! and the scripts are described in the `lua` module and in `docs/backends.md`.
//!
//! The key you name is a sorted set. A queue left over from before 4.0.0 is
//! a plain list under that name and the backend will not read it, so drain
//! the old queue rather than pointing a new worker at it.

use async_trait::async_trait;
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, Client, Script};
use serde::{Deserialize, Serialize};
use std::time::Duration;

use crate::{job::JobWrapper, Failure, QueueBackend, QueueError, Result};

mod lua;

use lua::Scripts;

/// Redis queue backend.
///
/// Ready jobs live in a sorted set scored on priority, with the order they
/// arrived breaking ties, and jobs with a `scheduled_at` in the future wait
/// in a second sorted set until their time comes. A dequeued job is held in
/// an in-flight hash with its lease time, written by the same script as the
/// pop, and released when the job is completed, failed, retried or dead
/// lettered. [`reclaim`](RedisBackend::reclaim) puts back whatever is still
/// held after a given age.
///
/// `fail` counts the attempt against the job's own `max_retries` and
/// retires it to the dead letter queue once it is past the limit, otherwise
/// it goes back to the place in the queue it was taken from.
pub struct RedisBackend {
    client: Client,
    /// One connection for the life of the backend, opened on first use.
    conn: tokio::sync::OnceCell<ConnectionManager>,
    queue_key: String,
    dlq_key: String,
    failed_key: String,
    inflight_key: String,
    leases_key: String,
    attempts_key: String,
    payloads_key: String,
    scheduled_key: String,
    seq_key: String,
    failure_log_len: usize,
    scripts: Scripts,
}

/// How many entries the failure log keeps by default.
pub const DEFAULT_FAILURE_LOG_LEN: usize = 1000;

/// A dead letter entry: the wrapper exactly as it was enqueued, with the
/// two things that happened to it afterwards beside it. The job is stored
/// verbatim so the payload is byte for byte what the caller handed over.
#[derive(Serialize, Deserialize)]
struct DeadEntry {
    attempts: u32,
    error: Option<String>,
    job: JobWrapper,
}

impl RedisBackend {
    /// Open the backend. Nothing is contacted until the first operation,
    /// which opens the one connection the backend then keeps.
    ///
    /// `queue_key` names the ready sorted set; eight more keys are derived
    /// from it by suffix, listed in `docs/backends.md`. Two backends with
    /// the same key are the same queue, which is how several processes
    /// share one.
    ///
    /// ```rust,no_run
    /// # use std::sync::Arc;
    /// # use toxi_queue::{Queue, RedisBackend};
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let queue = Queue::new(Arc::new(RedisBackend::new("redis://127.0.0.1/", "jobs")?));
    /// # let _ = queue;
    /// # Ok(())
    /// # }
    /// ```
    pub fn new(url: &str, queue_key: &str) -> Result<Self> {
        let client = Client::open(url).map_err(|e| QueueError::BackendError(e.to_string()))?;

        Ok(Self {
            client,
            conn: tokio::sync::OnceCell::new(),
            queue_key: queue_key.to_string(),
            dlq_key: format!("{}_dlq", queue_key),
            failed_key: format!("{}_failed", queue_key),
            inflight_key: format!("{}_inflight", queue_key),
            leases_key: format!("{}_leases", queue_key),
            attempts_key: format!("{}_attempts", queue_key),
            payloads_key: format!("{}_payloads", queue_key),
            scheduled_key: format!("{}_scheduled", queue_key),
            seq_key: format!("{}_seq", queue_key),
            failure_log_len: DEFAULT_FAILURE_LOG_LEN,
            scripts: Scripts::new(),
        })
    }

    /// How many entries the failure log keeps. Zero stops writing it.
    ///
    /// Every failure that goes back on the queue is noted in
    /// `<queue>_failed`, which is the only record of an attempt that was
    /// retried, since the dead letter queue only ever sees the last one.
    /// Nothing in this crate reads the log, so it is capped at
    /// [`DEFAULT_FAILURE_LOG_LEN`] and the oldest entries fall off the end.
    ///
    /// ```rust,no_run
    /// # use toxi_queue::RedisBackend;
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let quiet = RedisBackend::new("redis://127.0.0.1/", "jobs")?.failure_log_len(0);
    /// # let _ = quiet;
    /// # Ok(())
    /// # }
    /// ```
    pub fn failure_log_len(mut self, entries: usize) -> Self {
        self.failure_log_len = entries;
        self
    }

    /// The backend's connection, opened the first time anything asks.
    ///
    /// `get_multiplexed_async_connection` builds a new connection every
    /// call, socket, handshake and driver task included, so calling it per
    /// operation puts a TCP connect in front of every enqueue and every
    /// dequeue and leaves the server a connect storm to absorb. One
    /// connection is held instead and multiplexed, which is what it is
    /// for. A `ConnectionManager` rather than the connection itself
    /// because it reconnects on its own after the server drops it, which
    /// a held connection would not.
    ///
    /// Cheap to clone: the clones are handles on the one socket.
    async fn conn(&self) -> Result<ConnectionManager> {
        // A failed open leaves the cell empty, so the next call tries again
        // rather than the backend being dead for the life of the process.
        self.conn
            .get_or_try_init(|| async {
                ConnectionManager::new(self.client.clone())
                    .await
                    .map_err(|e| QueueError::BackendError(e.to_string()))
            })
            .await
            .cloned()
    }

    fn keys<'a>(&'a self, script: &'a Script) -> redis::ScriptInvocation<'a> {
        let mut invocation = script.prepare_invoke();
        invocation
            .key(&self.queue_key)
            .key(&self.inflight_key)
            .key(&self.leases_key)
            .key(&self.attempts_key)
            .key(&self.payloads_key)
            .key(&self.scheduled_key)
            .key(&self.seq_key)
            .key(&self.dlq_key)
            .key(&self.failed_key);
        invocation
    }

    /// Number of jobs handed out by `dequeue` and not yet accounted for.
    pub async fn in_flight_count(&self) -> Result<u64> {
        let mut conn = self.conn().await?;
        conn.hlen(&self.inflight_key)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))
    }

    async fn run(&self, script: &Script, args: &[&str]) -> Result<i64> {
        let mut conn = self.conn().await?;
        let mut invocation = self.keys(script);
        for arg in args {
            invocation.arg(*arg);
        }
        invocation
            .invoke_async::<i64>(&mut conn)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))
    }

    /// The dead letter queue, each entry with the bytes it is stored as, so
    /// a caller taking one out can remove the entry it actually read.
    async fn dead_entries(&self) -> Result<Vec<(String, JobWrapper)>> {
        let mut conn = self.conn().await?;
        let raw: Vec<String> = conn
            .lrange(&self.dlq_key, 0, -1)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;

        Ok(raw
            .into_iter()
            .filter_map(|r| decode(&r).map(|j| (r, j)))
            .collect())
    }
}

/// An entry written before the envelope existed is still a job.
fn decode(raw: &str) -> Option<JobWrapper> {
    if let Ok(entry) = serde_json::from_str::<DeadEntry>(raw) {
        let mut job = entry.job;
        job.attempts = entry.attempts.max(job.attempts);
        job.error = entry.error.or(job.error);
        job.status = crate::job::JobStatus::DeadLetter;
        return Some(job);
    }
    let mut job = serde_json::from_str::<JobWrapper>(raw).ok()?;
    job.status = crate::job::JobStatus::DeadLetter;
    Some(job)
}

fn now_millis() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[async_trait]
impl QueueBackend for RedisBackend {
    async fn enqueue(&self, mut job: JobWrapper) -> Result<()> {
        job.status = crate::job::JobStatus::Pending;
        let payload = serde_json::to_string(&job)?;
        self.run(
            &self.scripts.enqueue,
            &[&job.id, &payload, &now_millis().to_string()],
        )
        .await?;
        Ok(())
    }

    async fn dequeue(&self) -> Result<Option<JobWrapper>> {
        let mut conn = self.conn().await?;
        let popped: Option<(String, i64)> = self
            .keys(&self.scripts.dequeue)
            .arg(now_millis())
            .invoke_async(&mut conn)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;

        let Some((payload, attempts)) = popped else {
            return Ok(None);
        };

        let mut job: JobWrapper = serde_json::from_str(&payload)?;
        // The stored payload is frozen at enqueue time, so the counter is
        // the only place the attempt count actually accumulates.
        job.attempts = attempts.max(0) as u32;
        job.status = crate::job::JobStatus::Running;
        Ok(Some(job))
    }

    async fn complete(&self, job_id: &str) -> Result<()> {
        self.run(&self.scripts.forget, &[job_id]).await?;
        Ok(())
    }

    async fn fail(&self, job_id: &str, error: String) -> Result<Failure> {
        // The script decides: past the limit it goes to the dead letter
        // queue carrying the count and the reason, otherwise back to the
        // queue with the failure written to the log beside it.
        let at = chrono::Utc::now().to_rfc3339();
        let verdict = self
            .run(
                &self.scripts.fail,
                &[
                    job_id,
                    &error,
                    &now_millis().to_string(),
                    &at,
                    &self.failure_log_len.to_string(),
                ],
            )
            .await?;
        Ok(match verdict {
            1 => Failure::DeadLettered,
            0 => Failure::Requeued,
            _ => Failure::Unknown,
        })
    }

    async fn retry(&self, mut job: JobWrapper) -> Result<()> {
        job.status = crate::job::JobStatus::Pending;
        let payload = serde_json::to_string(&job)?;
        self.run(
            &self.scripts.retry,
            &[&job.id, &payload, &now_millis().to_string()],
        )
        .await?;
        Ok(())
    }

    async fn move_to_dead_letter(&self, job: JobWrapper) -> Result<()> {
        let id = job.id.clone();
        let entry = serde_json::to_string(&DeadEntry {
            attempts: job.attempts,
            error: job.error.clone(),
            job,
        })?;
        self.run(&self.scripts.bury, &[&id, &entry]).await?;
        Ok(())
    }

    async fn list_dead_letter(&self) -> Result<Vec<JobWrapper>> {
        Ok(self
            .dead_entries()
            .await?
            .into_iter()
            .map(|(_, j)| j)
            .collect())
    }

    async fn retry_from_dead_letter(&self, job_id: &str) -> Result<()> {
        let Some((raw, mut job)) = self
            .dead_entries()
            .await?
            .into_iter()
            .find(|(_, j)| j.id == job_id)
        else {
            return Ok(());
        };

        let mut conn = self.conn().await?;
        // By the bytes that were read, not by a re-serialised guess at
        // them: anything else leaves the entry behind and the job is now
        // in two places.
        let _: () = conn
            .lrem(&self.dlq_key, 1, raw)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;

        // Starting over, so the attempt counter starts over too.
        let _: () = conn
            .hdel(&self.attempts_key, job_id)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;

        job.status = crate::job::JobStatus::Pending;
        job.attempts = 0;
        job.error = None;
        self.enqueue(job).await
    }

    async fn reclaim(&self, older_than: Duration) -> Result<u64> {
        let cutoff = now_millis() - older_than.as_millis() as i64;
        let moved = self
            .run(
                &self.scripts.reclaim,
                &[&cutoff.to_string(), &now_millis().to_string()],
            )
            .await?;

        Ok(moved.max(0) as u64)
    }

    // Due and not due are two sorted sets; a backlog is both.
    async fn count_pending(&self) -> Result<Option<u64>> {
        let mut conn = self.conn().await?;
        let ready: u64 = conn
            .zcard(&self.queue_key)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;
        let scheduled: u64 = conn
            .zcard(&self.scheduled_key)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;
        Ok(Some(ready + scheduled))
    }

    async fn count_running(&self) -> Result<Option<u64>> {
        Ok(Some(self.in_flight_count().await?))
    }

    async fn clear(&self) -> Result<()> {
        let mut conn = self.conn().await?;
        let _: () = conn
            .del(&[
                self.queue_key.as_str(),
                self.scheduled_key.as_str(),
                self.payloads_key.as_str(),
                self.inflight_key.as_str(),
                self.leases_key.as_str(),
                self.attempts_key.as_str(),
                self.seq_key.as_str(),
                self.failed_key.as_str(),
            ])
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;
        Ok(())
    }
}
