use async_trait::async_trait;
use redis::{AsyncCommands, Client, Script};
use std::time::Duration;

use crate::{job::JobWrapper, QueueBackend, QueueError, Result};

/// Pop a job and record the lease in the same step, so a crash between the
/// two cannot happen and take the job with it.
const DEQUEUE: &str = r#"
local payload = redis.call('RPOP', KEYS[1])
if not payload then return false end
local ok, decoded = pcall(cjson.decode, payload)
if not ok or type(decoded) ~= 'table' or type(decoded['id']) ~= 'string' then
  -- Not ours to understand, but not ours to drop either.
  redis.call('LPUSH', KEYS[1], payload)
  return false
end
local id = decoded['id']
redis.call('HSET', KEYS[2], id, payload)
redis.call('ZADD', KEYS[3], ARGV[1], id)
local attempts = redis.call('HINCRBY', KEYS[4], id, 1)
return {payload, attempts}
"#;

const RELEASE: &str = r#"
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
return 1
"#;

const FORGET: &str = r#"
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
redis.call('HDEL', KEYS[4], ARGV[1])
return 1
"#;

/// Put the job back on the queue and drop its lease together, so no window
/// exists in which it is both queued and reclaimable.
const REQUEUE: &str = r#"
redis.call('LPUSH', KEYS[1], ARGV[2])
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
return 1
"#;

const RECLAIM: &str = r#"
local stale = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', ARGV[1])
local moved = 0
for _, id in ipairs(stale) do
  local payload = redis.call('HGET', KEYS[2], id)
  if payload then
    redis.call('LPUSH', KEYS[1], payload)
    redis.call('HDEL', KEYS[2], id)
    moved = moved + 1
  end
  redis.call('ZREM', KEYS[3], id)
end
return moved
"#;

/// Redis queue backend.
///
/// A dequeued job is held in an in-flight hash with its lease time in a
/// sorted set, written in the same script as the pop, and released when
/// the job is completed, failed, retried or dead-lettered.
/// [`reclaim`](RedisBackend::reclaim) puts back whatever is still held
/// after a given age.
pub struct RedisBackend {
    client: Client,
    queue_key: String,
    dlq_key: String,
    inflight_key: String,
    leases_key: String,
    attempts_key: String,
    scripts: Scripts,
}

struct Scripts {
    dequeue: Script,
    release: Script,
    forget: Script,
    requeue: Script,
    reclaim: Script,
}

impl Scripts {
    fn new() -> Self {
        Self {
            dequeue: Script::new(DEQUEUE),
            release: Script::new(RELEASE),
            forget: Script::new(FORGET),
            requeue: Script::new(REQUEUE),
            reclaim: Script::new(RECLAIM),
        }
    }
}

impl RedisBackend {
    /// Create a new Redis queue backend
    pub fn new(url: &str, queue_key: &str) -> Result<Self> {
        let client = Client::open(url).map_err(|e| QueueError::BackendError(e.to_string()))?;

        Ok(Self {
            client,
            queue_key: queue_key.to_string(),
            dlq_key: format!("{}_dlq", queue_key),
            inflight_key: format!("{}_inflight", queue_key),
            leases_key: format!("{}_leases", queue_key),
            attempts_key: format!("{}_attempts", queue_key),
            scripts: Scripts::new(),
        })
    }

    async fn conn(&self) -> Result<redis::aio::MultiplexedConnection> {
        self.client
            .get_multiplexed_async_connection()
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))
    }

    fn keys<'a>(&'a self, script: &'a Script) -> redis::ScriptInvocation<'a> {
        let mut invocation = script.prepare_invoke();
        invocation
            .key(&self.queue_key)
            .key(&self.inflight_key)
            .key(&self.leases_key)
            .key(&self.attempts_key);
        invocation
    }

    /// Number of jobs handed out by `dequeue` and not yet accounted for.
    pub async fn in_flight_count(&self) -> Result<u64> {
        let mut conn = self.conn().await?;
        conn.hlen(&self.inflight_key)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))
    }

    async fn run(&self, script: &Script, job_id: &str, extra: Option<&str>) -> Result<()> {
        let mut conn = self.conn().await?;
        let mut invocation = self.keys(script);
        invocation.arg(job_id);
        if let Some(extra) = extra {
            invocation.arg(extra);
        }
        invocation
            .invoke_async::<i64>(&mut conn)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;
        Ok(())
    }
}

fn now_millis() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[async_trait]
impl QueueBackend for RedisBackend {
    async fn enqueue(&self, mut job: JobWrapper) -> Result<()> {
        job.status = crate::job::JobStatus::Pending;
        let mut conn = self.conn().await?;
        let payload = serde_json::to_string(&job)?;

        // LPUSH in, RPOP out: the oldest entry sits at the tail.
        let _: () = conn
            .lpush(&self.queue_key, payload)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;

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
        self.run(&self.scripts.forget, job_id, None).await
    }

    async fn fail(&self, job_id: &str, error: String) -> Result<()> {
        // Record the error for inspection and drop the lease. The caller
        // holds the wrapper and decides whether it is retried or dead
        // lettered, so the attempt count stays.
        let failed_key = format!("{}_failed", self.queue_key);
        let mut conn = self.conn().await?;

        let failed_job = serde_json::json!({
            "job_id": job_id,
            "error": error,
            "failed_at": chrono::Utc::now().to_rfc3339()
        });
        let payload = serde_json::to_string(&failed_job).map_err(QueueError::SerializationError)?;

        let _: () = conn
            .lpush(&failed_key, payload)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;

        self.run(&self.scripts.release, job_id, None).await
    }

    async fn retry(&self, mut job: JobWrapper) -> Result<()> {
        job.status = crate::job::JobStatus::Pending;
        let payload = serde_json::to_string(&job)?;
        let id = job.id.clone();
        self.run(&self.scripts.requeue, &id, Some(&payload)).await
    }

    async fn move_to_dead_letter(&self, job: JobWrapper) -> Result<()> {
        let mut conn = self.conn().await?;
        let payload = serde_json::to_string(&job)?;
        let _: () = conn
            .lpush(&self.dlq_key, payload)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;

        self.run(&self.scripts.forget, &job.id, None).await
    }

    async fn list_dead_letter(&self) -> Result<Vec<JobWrapper>> {
        let mut conn = self.conn().await?;
        let results: Vec<String> = conn
            .lrange(&self.dlq_key, 0, -1)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;

        let mut jobs = Vec::new();
        for payload in results {
            if let Ok(job) = serde_json::from_str::<JobWrapper>(&payload) {
                jobs.push(job);
            }
        }

        Ok(jobs)
    }

    async fn retry_from_dead_letter(&self, job_id: &str) -> Result<()> {
        let jobs = self.list_dead_letter().await?;

        if let Some(job) = jobs.iter().find(|j| j.id == job_id) {
            let mut conn = self.conn().await?;

            let payload = serde_json::to_string(&job)?;
            let _: () = conn
                .lrem(&self.dlq_key, 1, payload)
                .await
                .map_err(|e| QueueError::BackendError(e.to_string()))?;

            // Starting over, so the attempt counter starts over too.
            let _: () = conn
                .hdel(&self.attempts_key, job_id)
                .await
                .map_err(|e| QueueError::BackendError(e.to_string()))?;

            let mut job_clone = job.clone();
            job_clone.status = crate::job::JobStatus::Pending;
            job_clone.attempts = 0;
            job_clone.error = None;
            self.enqueue(job_clone).await?;
        }

        Ok(())
    }

    async fn reclaim(&self, older_than: Duration) -> Result<u64> {
        let cutoff = now_millis() - older_than.as_millis() as i64;
        let mut conn = self.conn().await?;
        let moved: i64 = self
            .keys(&self.scripts.reclaim)
            .arg(cutoff)
            .invoke_async(&mut conn)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;

        Ok(moved.max(0) as u64)
    }

    async fn clear(&self) -> Result<()> {
        let mut conn = self.conn().await?;
        let _: () = conn
            .del(&[
                self.queue_key.as_str(),
                self.inflight_key.as_str(),
                self.leases_key.as_str(),
                self.attempts_key.as_str(),
            ])
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;
        Ok(())
    }
}
