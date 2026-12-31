//! [`OutboxBackend`]: work through a table another service writes.

use async_trait::async_trait;
use sqlx::{PgPool, Row};
use std::time::Duration;

use crate::job::{JobStatus, JobWrapper};
use crate::{Failure, QueueBackend, QueueError, Result};

/// What happens to a row once its job succeeds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboxDone {
    /// Set this timestamp column to `NOW()`. Rows where it is not null are
    /// done and never claimed again.
    Mark(String),
    /// Delete the row.
    Delete,
}

/// Which columns of the outbox table mean what.
///
/// The defaults fit a table like this one; rename any column to match
/// yours:
///
/// ```sql
/// CREATE TABLE outbox (
///     id           BIGSERIAL PRIMARY KEY,
///     payload      JSONB NOT NULL,        -- decoded into your Job type
///     processed_at TIMESTAMPTZ,           -- set when the job succeeds
///     locked_until TIMESTAMPTZ,           -- claim, retry time, dead letter
///     attempts     INTEGER NOT NULL DEFAULT 0,
///     last_error   TEXT
/// );
/// ```
///
/// Only `locked_until` is usually new to an existing outbox. Names go into
/// the SQL as written, so pass literals you control.
#[derive(Debug, Clone)]
pub struct OutboxMapping {
    table: String,
    job_name: Option<String>,
    name_column: Option<String>,
    id_column: String,
    payload_column: String,
    locked_until_column: String,
    attempts_column: Option<String>,
    error_column: Option<String>,
    order_by: Option<String>,
    done: OutboxDone,
    claim_query: Option<String>,
    max_attempts: u32,
    lease: Duration,
}

impl OutboxMapping {
    /// Rows of `table`, each run as the job registered under `job_name`.
    pub fn new(table: impl Into<String>, job_name: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            job_name: Some(job_name.into()),
            name_column: None,
            id_column: "id".into(),
            payload_column: "payload".into(),
            locked_until_column: "locked_until".into(),
            attempts_column: Some("attempts".into()),
            error_column: Some("last_error".into()),
            order_by: None,
            done: OutboxDone::Mark("processed_at".into()),
            claim_query: None,
            max_attempts: 3,
            lease: Duration::from_secs(15 * 60),
        }
    }

    /// Take the job name from a column instead, such as `event_type`, so
    /// one outbox can carry several job types.
    pub fn name_column(mut self, column: impl Into<String>) -> Self {
        self.name_column = Some(column.into());
        self
    }

    /// The primary key column. `id` by default; any type works.
    pub fn id_column(mut self, column: impl Into<String>) -> Self {
        self.id_column = column.into();
        self
    }

    /// The JSON (or JSONB) column decoded into the job. `payload` by default.
    pub fn payload_column(mut self, column: impl Into<String>) -> Self {
        self.payload_column = column.into();
        self
    }

    /// A nullable timestamptz column the backend owns: a claim, a retry
    /// time, or `infinity` for a dead letter. `locked_until` by default.
    pub fn locked_until_column(mut self, column: impl Into<String>) -> Self {
        self.locked_until_column = column.into();
        self
    }

    /// An integer column counting runs, or `None` to keep no count (a
    /// failing row is then retried until it succeeds). `attempts` by default.
    pub fn attempts_column(mut self, column: Option<&str>) -> Self {
        self.attempts_column = column.map(str::to_string);
        self
    }

    /// A text column for the last error, or `None`. `last_error` by default.
    pub fn error_column(mut self, column: Option<&str>) -> Self {
        self.error_column = column.map(str::to_string);
        self
    }

    /// The order rows are claimed in. The id column by default;
    /// `created_at, id` works too.
    pub fn order_by(mut self, expr: impl Into<String>) -> Self {
        self.order_by = Some(expr.into());
        self
    }

    /// What to do with a row once its job succeeds.
    pub fn on_done(mut self, done: OutboxDone) -> Self {
        self.done = done;
        self
    }

    /// Replace the claim statement with your own.
    ///
    /// It must claim at most one row so no other worker takes it (for
    /// example `FOR UPDATE SKIP LOCKED` plus setting `locked_until`) and
    /// return `id` (text), `payload` (json or jsonb), and optionally
    /// `name` (text) and `attempts` (int4). `$1` is the lease in seconds,
    /// as a float8.
    pub fn claim_query(mut self, sql: impl Into<String>) -> Self {
        self.claim_query = Some(sql.into());
        self
    }

    /// Runs allowed per row before it is dead-lettered. 3 by default.
    pub fn max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = n;
        self
    }

    /// How long a claim holds before another worker may take the row.
    /// Set it above your slowest job. 15 minutes by default.
    pub fn lease(mut self, lease: Duration) -> Self {
        self.lease = lease;
        self
    }
}

/// A [`QueueBackend`] over an outbox table another service writes.
///
/// Rows are claimed with `FOR UPDATE SKIP LOCKED`, so several workers can
/// drain one table. A succeeded row is marked done (or deleted), a failed
/// one waits out its backoff in `locked_until`, and one out of attempts is
/// parked with `locked_until = 'infinity'`, which is what
/// `list_dead_letter` and `retry_from_dead_letter` read. A claim that is
/// never finished expires after the lease. `enqueue` and `clear` are
/// errors: the table belongs to the service that writes it.
///
/// ```rust,no_run
/// # use std::sync::Arc;
/// # use toxi_queue::{OutboxBackend, OutboxMapping, Queue, Worker};
/// # async fn example(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
/// let mapping = OutboxMapping::new("billing_outbox", "send_invoice")
///     .payload_column("body")
///     .max_attempts(5);
/// let queue = Arc::new(Queue::new(Arc::new(OutboxBackend::new(pool, mapping).await?)));
/// # let _ = queue;
/// # Ok(())
/// # }
/// ```
pub struct OutboxBackend {
    pool: PgPool,
    map: OutboxMapping,
    id_type: String,
}

fn backend(e: sqlx::Error) -> QueueError {
    QueueError::BackendError(e.to_string())
}

fn check_ident(what: &str, value: &str) -> Result<()> {
    let ok = !value.is_empty()
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.');
    if ok {
        Ok(())
    } else {
        Err(QueueError::BackendError(format!(
            "outbox {what} {value:?} is not a plain identifier"
        )))
    }
}

impl OutboxBackend {
    /// Check the mapping against the table and build the backend. Creates
    /// nothing.
    pub async fn new(pool: PgPool, map: OutboxMapping) -> Result<Self> {
        check_ident("table", &map.table)?;
        let mut columns = vec![&map.id_column, &map.payload_column, &map.locked_until_column];
        columns.extend(map.name_column.iter());
        columns.extend(map.attempts_column.iter());
        columns.extend(map.error_column.iter());
        if let OutboxDone::Mark(c) = &map.done {
            columns.push(c);
        }
        for c in columns {
            check_ident("column", c)?;
        }
        let id_type: Option<String> = sqlx::query_scalar(
            "SELECT format_type(atttypid, atttypmod) FROM pg_attribute \
             WHERE attrelid = $1::regclass AND attname = $2 AND NOT attisdropped",
        )
        .bind(&map.table)
        .bind(&map.id_column)
        .fetch_optional(&pool)
        .await
        .map_err(backend)?;
        let id_type = id_type.ok_or_else(|| {
            QueueError::BackendError(format!("{} has no column {}", map.table, map.id_column))
        })?;
        Ok(Self { pool, map, id_type })
    }

    fn order(&self) -> &str {
        self.map.order_by.as_deref().unwrap_or(&self.map.id_column)
    }

    fn pending(&self) -> String {
        match &self.map.done {
            OutboxDone::Mark(c) => format!("{c} IS NULL"),
            OutboxDone::Delete => "TRUE".into(),
        }
    }

    fn by_id(&self) -> String {
        format!("{} = $1::text::{}", self.map.id_column, self.id_type)
    }

    fn claim_sql(&self) -> String {
        if let Some(sql) = &self.map.claim_query {
            return sql.clone();
        }
        let m = &self.map;
        let bump = m
            .attempts_column
            .as_ref()
            .map(|a| format!(", {a} = COALESCE({a}, 0) + 1"))
            .unwrap_or_default();
        let name = m
            .name_column
            .as_ref()
            .map(|n| format!(", {n}::text AS name"))
            .unwrap_or_default();
        let attempts = m
            .attempts_column
            .as_ref()
            .map(|a| format!(", {a}::int4 AS attempts"))
            .unwrap_or_default();
        format!(
            "UPDATE {t} SET {l} = NOW() + make_interval(secs => $1){bump} \
             WHERE {id} = (SELECT {id} FROM {t} WHERE {pending} \
             AND ({l} IS NULL OR {l} <= NOW()) ORDER BY {order} LIMIT 1 FOR UPDATE SKIP LOCKED) \
             RETURNING {id}::text AS id, {p}::jsonb AS payload{name}{attempts}",
            t = m.table,
            l = m.locked_until_column,
            id = m.id_column,
            p = m.payload_column,
            pending = self.pending(),
            order = self.order(),
        )
    }

    fn wrapper(&self, row: &sqlx::postgres::PgRow, status: JobStatus) -> Result<JobWrapper> {
        let id: String = row.try_get("id").map_err(backend)?;
        let payload: serde_json::Value = row.try_get("payload").map_err(backend)?;
        let name: Option<String> = row.try_get("name").ok().flatten();
        let attempts: Option<i32> = row.try_get("attempts").ok().flatten();
        let error: Option<String> = row.try_get("error").ok().flatten();
        Ok(JobWrapper {
            id,
            name: name.or_else(|| self.map.job_name.clone()).unwrap_or_default(),
            payload,
            status,
            attempts: attempts.map(|a| a.max(0) as u32).unwrap_or(1),
            max_retries: self.map.max_attempts,
            created_at: chrono::Utc::now().timestamp(),
            scheduled_at: None,
            priority: 0,
            cron_schedule: None,
            last_run_at: None,
            error,
        })
    }

    /// Set `locked_until` (and the error column when there is one).
    async fn park(&self, id: &str, until: &str, error: Option<&str>) -> Result<u64> {
        let err = match &self.map.error_column {
            Some(c) => format!(", {c} = COALESCE($2, {c})"),
            None => String::new(),
        };
        let sql = format!(
            "UPDATE {} SET {} = {until}{err} WHERE {}",
            self.map.table, self.map.locked_until_column, self.by_id()
        );
        let mut q = sqlx::query(&sql).bind(id);
        if self.map.error_column.is_some() {
            q = q.bind(error);
        }
        Ok(q.execute(&self.pool).await.map_err(backend)?.rows_affected())
    }
}

#[async_trait]
impl QueueBackend for OutboxBackend {
    async fn enqueue(&self, _job: JobWrapper) -> Result<()> {
        Err(QueueError::BackendError(
            "an outbox is written by the service that owns it, not enqueued to".into(),
        ))
    }

    async fn dequeue(&self) -> Result<Option<JobWrapper>> {
        let row = sqlx::query(&self.claim_sql())
            .bind(self.map.lease.as_secs_f64())
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?;
        row.map(|r| self.wrapper(&r, JobStatus::Running)).transpose()
    }

    async fn complete(&self, job_id: &str) -> Result<()> {
        let sql = match &self.map.done {
            OutboxDone::Mark(c) => format!(
                "UPDATE {} SET {c} = NOW(), {} = NULL WHERE {}",
                self.map.table, self.map.locked_until_column, self.by_id()
            ),
            OutboxDone::Delete => format!("DELETE FROM {} WHERE {}", self.map.table, self.by_id()),
        };
        sqlx::query(&sql).bind(job_id).execute(&self.pool).await.map_err(backend)?;
        Ok(())
    }

    async fn fail(&self, job_id: &str, error: String) -> Result<Failure> {
        let attempts: Option<i32> = match &self.map.attempts_column {
            Some(a) => {
                let sql = format!("SELECT {a}::int4 FROM {} WHERE {}", self.map.table, self.by_id());
                match sqlx::query_scalar::<_, Option<i32>>(&sql)
                    .bind(job_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?
                {
                    Some(n) => n,
                    None => return Ok(Failure::Unknown),
                }
            }
            None => None,
        };
        let out = attempts.is_some_and(|n| n.max(0) as u32 >= self.map.max_attempts);
        let (until, outcome) = if out {
            ("'infinity'", Failure::DeadLettered)
        } else {
            ("NULL", Failure::Requeued)
        };
        match self.park(job_id, until, Some(&error)).await? {
            0 => Ok(Failure::Unknown),
            _ => Ok(outcome),
        }
    }

    async fn retry(&self, job: JobWrapper) -> Result<()> {
        let at = job
            .scheduled_at
            .and_then(|t| chrono::DateTime::<chrono::Utc>::from_timestamp(t, 0))
            .map(|t| format!("'{}'::timestamptz", t.to_rfc3339()))
            .unwrap_or_else(|| "NULL".into());
        self.park(&job.id, &at, job.error.as_deref()).await?;
        Ok(())
    }

    async fn move_to_dead_letter(&self, job: JobWrapper) -> Result<()> {
        self.park(&job.id, "'infinity'", job.error.as_deref()).await?;
        Ok(())
    }

    async fn list_dead_letter(&self) -> Result<Vec<JobWrapper>> {
        let m = &self.map;
        let mut cols = format!("{}::text AS id, {}::jsonb AS payload", m.id_column, m.payload_column);
        if let Some(n) = &m.name_column {
            cols.push_str(&format!(", {n}::text AS name"));
        }
        if let Some(a) = &m.attempts_column {
            cols.push_str(&format!(", {a}::int4 AS attempts"));
        }
        if let Some(e) = &m.error_column {
            cols.push_str(&format!(", {e}::text AS error"));
        }
        let sql = format!(
            "SELECT {cols} FROM {} WHERE {} = 'infinity' AND {} ORDER BY {}",
            m.table, m.locked_until_column, self.pending(), self.order()
        );
        let rows = sqlx::query(&sql).fetch_all(&self.pool).await.map_err(backend)?;
        rows.iter().map(|r| self.wrapper(r, JobStatus::DeadLetter)).collect()
    }

    async fn retry_from_dead_letter(&self, job_id: &str) -> Result<()> {
        let reset = self
            .map
            .attempts_column
            .as_ref()
            .map(|a| format!(", {a} = 0"))
            .unwrap_or_default();
        let sql = format!(
            "UPDATE {t} SET {l} = NULL{reset} WHERE {id} AND {l} = 'infinity'",
            t = self.map.table,
            l = self.map.locked_until_column,
            id = self.by_id()
        );
        let done = sqlx::query(&sql).bind(job_id).execute(&self.pool).await.map_err(backend)?;
        if done.rows_affected() == 0 {
            return Err(QueueError::BackendError(format!("no dead letter row {job_id}")));
        }
        Ok(())
    }

    /// Claims expire on their own once the lease runs out, so there is
    /// nothing to sweep.
    async fn reclaim(&self, _older_than: Duration) -> Result<u64> {
        Ok(0)
    }

    async fn clear(&self) -> Result<()> {
        Err(QueueError::BackendError(
            "an outbox belongs to the service that writes it, so it is not cleared from here".into(),
        ))
    }
}
