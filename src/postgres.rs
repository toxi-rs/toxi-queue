//! The PostgreSQL backend.
//!
//! Two tables and one partial index, created by
//! [`PostgresBackend::new`] if they are not already there. A job in flight
//! is its own row with `status = 'running'` and `updated_at` stamped at
//! handout, so there is no separate lease table and
//! [`reclaim`](PostgresBackend::reclaim) is one `UPDATE`.
//!
//! The claim is `FOR UPDATE SKIP LOCKED` inside the dequeue statement,
//! which is what keeps two workers off the same row.
//!
//! The attempt count lives in the `attempts` column, not in the stored
//! payload: the payload is written once at enqueue and is frozen with
//! whatever the count was then.
//!
//! The table name is interpolated into the SQL, since an identifier cannot
//! be bound as a parameter. Pass a literal you control, never anything
//! derived from user input.
//!
//! Table and index layout is in `docs/backends.md`.

use async_trait::async_trait;
use sqlx::{PgPool, Row};
use crate::{Failure, QueueBackend, job::JobWrapper, Result, QueueError};

/// PostgreSQL queue backend
pub struct PostgresBackend {
    pool: PgPool,
    table_name: String,
    dlq_table_name: String,
}

impl PostgresBackend {
    /// Open the backend, creating what it needs if it is not there.
    ///
    /// Creates `table_name`, `{table_name}_dlq` and the partial index the
    /// dequeue reads, all `IF NOT EXISTS`, so it is safe on every boot.
    ///
    /// ```rust,no_run
    /// # use std::sync::Arc;
    /// # use toxi_queue::{PostgresBackend, Queue};
    /// # async fn example(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
    /// let queue = Queue::new(Arc::new(PostgresBackend::new(pool, "jobs").await?));
    /// # let _ = queue;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// `table_name` goes into the SQL as written. It must be a literal you
    /// control.
    pub async fn new(pool: PgPool, table_name: &str) -> Result<Self> {
        let backend = Self {
            pool,
            table_name: table_name.to_string(),
            dlq_table_name: format!("{}_dlq", table_name),
        };
        
        // Initialize tables if they don't exist
        backend.init_tables().await?;
        
        Ok(backend)
    }

    async fn count_with_status(&self, status: &str) -> Result<Option<u64>> {
        let count: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*) FROM {} WHERE status = $1",
            self.table_name
        ))
        .bind(status)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;
        Ok(Some(count.max(0) as u64))
    }

    /// Open a pool on `url` and build the backend over it.
    ///
    /// For a caller that wants a queue and not a database handle. An
    /// application with a pool already should pass that to
    /// [`new`](Self::new) instead of opening a second one.
    pub async fn connect(url: &str, table_name: &str) -> Result<Self> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(url)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;
        Self::new(pool, table_name).await
    }

    fn ready_index_name(&self) -> String {
        format!("{}_ready_idx", self.table_name.replace('.', "_"))
    }

    async fn init_tables(&self) -> Result<()> {
        // Create main queue table
        sqlx::query(&format!(
            r#"CREATE TABLE IF NOT EXISTS {} (
                id TEXT PRIMARY KEY,
                payload JSONB NOT NULL,
                priority INTEGER DEFAULT 0,
                attempts INTEGER DEFAULT 0,
                max_attempts INTEGER DEFAULT 3,
                scheduled_at TIMESTAMP WITH TIME ZONE,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
                status VARCHAR(20) DEFAULT 'pending'
            )"#,
            self.table_name
        ))
        .execute(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;

        // Without this every dequeue is a sequential scan and a sort of the
        // whole table, by every worker, several times a second. Partial on
        // pending so it holds only the work that is left, and ordered the
        // way dequeue reads it so the first index entry is the answer.
        sqlx::query(&format!(
            r#"CREATE INDEX IF NOT EXISTS {} ON {} (
                priority DESC, (COALESCE(scheduled_at, created_at)) ASC
            ) WHERE status = 'pending'"#,
            self.ready_index_name(),
            self.table_name
        ))
        .execute(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;

        // Create dead letter queue table
        sqlx::query(&format!(
            r#"CREATE TABLE IF NOT EXISTS {} (
                id TEXT PRIMARY KEY,
                payload JSONB NOT NULL,
                priority INTEGER DEFAULT 0,
                attempts INTEGER DEFAULT 0,
                error TEXT,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
                updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
                status VARCHAR(20) DEFAULT 'dead_letter'
            )"#,
            self.dlq_table_name
        ))
        .execute(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;

        Ok(())
    }
}

#[async_trait]
impl QueueBackend for PostgresBackend {
    async fn enqueue(&self, mut job: JobWrapper) -> Result<()> {
        job.status = crate::job::JobStatus::Pending;
        
        sqlx::query(&format!(
            r#"INSERT INTO {} (id, payload, priority, attempts, max_attempts, scheduled_at, status)
               VALUES ($1, $2, $3, $4, $5, $6, $7)"#,
            self.table_name
        ))
        .bind(&job.id)
        .bind(serde_json::to_value(&job)?)
        .bind(job.priority)
        .bind(job.attempts as i32)
        .bind(job.max_retries as i32)
        .bind(job.scheduled_at.map(|t| chrono::DateTime::<chrono::Utc>::from_timestamp(t, 0)))
        .bind("pending")
        .execute(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;

        Ok(())
    }

    async fn dequeue(&self) -> Result<Option<JobWrapper>> {
        // Get the next job that is pending and ready to be processed
        // COALESCE rather than `scheduled_at IS NULL OR ...`: the OR cannot
        // be indexed, and ordering by the same expression means the first
        // entry under each priority is either due or nothing there is.
        let row = sqlx::query(&format!(
            r#"UPDATE {}
               SET status = 'running', attempts = attempts + 1, updated_at = NOW()
               WHERE id = (
                   SELECT id FROM {}
                   WHERE status = 'pending'
                   AND COALESCE(scheduled_at, created_at) <= NOW()
                   ORDER BY priority DESC, COALESCE(scheduled_at, created_at) ASC
                   LIMIT 1
                   FOR UPDATE SKIP LOCKED
               )
               RETURNING payload, attempts"#,
            self.table_name, self.table_name
        ))
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;

        if let Some(row) = row {
            let payload: serde_json::Value = row.try_get("payload")
                .map_err(|e| QueueError::BackendError(e.to_string()))?;
            let mut job: JobWrapper = serde_json::from_value(payload)
                .map_err(QueueError::SerializationError)?;
            // The payload was written once, at enqueue. The column is the
            // only place the attempt count actually accumulates, so take it
            // from there rather than from the copy frozen inside the row.
            let attempts: i32 = row.try_get("attempts")
                .map_err(|e| QueueError::BackendError(e.to_string()))?;
            job.status = crate::job::JobStatus::Running;
            job.attempts = attempts.max(0) as u32;
            Ok(Some(job))
        } else {
            Ok(None)
        }
    }

    async fn complete(&self, job_id: &str) -> Result<()> {
        sqlx::query(&format!(
            r#"DELETE FROM {} WHERE id = $1"#,
            self.table_name
        ))
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;

        Ok(())
    }

    async fn fail(&self, job_id: &str, error: String) -> Result<Failure> {
        // Check if max attempts reached
        let row = sqlx::query(&format!(
            r#"SELECT attempts, max_attempts FROM {} WHERE id = $1"#,
            self.table_name
        ))
        .bind(job_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;

        if let Some(row) = row {
            let attempts: i32 = row.try_get("attempts")
                .map_err(|e| QueueError::BackendError(e.to_string()))?;
            let max_retries: i32 = row.try_get("max_attempts")
                .map_err(|e| QueueError::BackendError(e.to_string()))?;

            if attempts >= max_retries {
                // Move to dead letter queue
                self.move_to_dead_letter_with_error(job_id, error).await?;
                return Ok(Failure::DeadLettered);
            }
            // Update status back to pending for retry
            sqlx::query(&format!(
                r#"UPDATE {} SET status = 'pending', updated_at = NOW() WHERE id = $1"#,
                self.table_name
            ))
            .bind(job_id)
            .execute(&self.pool)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;
            return Ok(Failure::Requeued);
        }

        Ok(Failure::Unknown)
    }

    async fn retry(&self, job: JobWrapper) -> Result<()> {
        // Put the row back to pending in place. Deleting and reinserting
        // would reset the attempt count, which is the thing that decides
        // when to stop, and would move the job to the back of its own
        // priority by giving it a new created_at.
        let affected = sqlx::query(&format!(
            r#"UPDATE {} SET status = 'pending', scheduled_at = $2, payload = $3, updated_at = NOW()
               WHERE id = $1"#,
            self.table_name
        ))
        .bind(&job.id)
        .bind(
            job.scheduled_at
                .and_then(|t| chrono::DateTime::<chrono::Utc>::from_timestamp(t, 0)),
        )
        .bind(serde_json::to_value(&job)?)
        .execute(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?
        .rows_affected();

        if affected == 0 {
            // Not in the table any more: whoever is retrying it holds the
            // only copy, so take theirs.
            let mut job = job;
            job.status = crate::job::JobStatus::Pending;
            return self.enqueue(job).await;
        }

        Ok(())
    }

    async fn move_to_dead_letter(&self, job: JobWrapper) -> Result<()> {
        let error = job
            .error
            .clone()
            .unwrap_or_else(|| "Unknown error".to_string());
        if self.move_to_dead_letter_with_error(&job.id, error.clone()).await? {
            return Ok(());
        }
        // The row is gone, so there is nothing to copy across. Write the
        // caller's own wrapper instead: returning Ok having stored nothing
        // loses the job.
        self.insert_dead_letter(
            &job.id,
            &serde_json::to_value(&job)?,
            job.priority,
            job.attempts as i32,
            error,
        )
        .await
    }

    async fn list_dead_letter(&self) -> Result<Vec<JobWrapper>> {
        // The payload is the wrapper as it was enqueued, so the attempt
        // count and the error are only in the columns beside it.
        let rows = sqlx::query(&format!(
            r#"SELECT payload, attempts, error FROM {} ORDER BY created_at DESC"#,
            self.dlq_table_name
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;

        let mut jobs = Vec::new();
        for row in rows {
            let payload: serde_json::Value = row.try_get("payload")
                .map_err(|e| QueueError::BackendError(e.to_string()))?;
            if let Ok(mut job) = serde_json::from_value::<JobWrapper>(payload) {
                let attempts: i32 = row.try_get("attempts").unwrap_or(job.attempts as i32);
                job.attempts = attempts.max(0) as u32;
                if let Ok(error) = row.try_get::<Option<String>, _>("error") {
                    job.error = error.filter(|e| !e.is_empty()).or(job.error);
                }
                job.status = crate::job::JobStatus::DeadLetter;
                jobs.push(job);
            }
        }

        Ok(jobs)
    }

    async fn retry_from_dead_letter(&self, job_id: &str) -> Result<()> {
        // Get job from DLQ
        let row = sqlx::query(&format!(
            r#"SELECT payload FROM {} WHERE id = $1"#,
            self.dlq_table_name
        ))
        .bind(job_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;

        if let Some(row) = row {
            let payload: serde_json::Value = row.try_get("payload")
                .map_err(|e| QueueError::BackendError(e.to_string()))?;
            let mut job: JobWrapper = serde_json::from_value(payload)
                .map_err(QueueError::SerializationError)?;

            // Delete from DLQ
            sqlx::query(&format!(
                r#"DELETE FROM {} WHERE id = $1"#,
                self.dlq_table_name
            ))
            .bind(job_id)
            .execute(&self.pool)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;

            // Reset and enqueue to main queue
            job.status = crate::job::JobStatus::Pending;
            job.attempts = 0;
            job.error = None;

            self.enqueue(job).await?;
        }

        Ok(())
    }

    async fn reclaim(&self, older_than: std::time::Duration) -> Result<u64> {
        // updated_at is stamped by dequeue, so it is the moment the job was
        // handed out. attempts is deliberately left alone: dequeue counts
        // the next one when the job is picked back up, and a job that is
        // reclaimed over and over has to reach max_attempts eventually.
        let moved = sqlx::query(&format!(
            r#"UPDATE {}
               SET status = 'pending', updated_at = NOW()
               WHERE status = 'running'
                 AND updated_at < NOW() - ($1::double precision * INTERVAL '1 second')"#,
            self.table_name
        ))
        .bind(older_than.as_secs_f64())
        .execute(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?
        .rows_affected();

        Ok(moved)
    }

    async fn count_pending(&self) -> Result<Option<u64>> {
        self.count_with_status("pending").await
    }

    async fn count_running(&self) -> Result<Option<u64>> {
        self.count_with_status("running").await
    }

    async fn clear(&self) -> Result<()> {
        sqlx::query(&format!("DELETE FROM {}", self.table_name))
            .execute(&self.pool)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;
        Ok(())
    }
}

impl PostgresBackend {
    /// Returns whether the job was found in the main queue and moved.
    async fn move_to_dead_letter_with_error(&self, job_id: &str, error: String) -> Result<bool> {
        // Get the job from the main queue
        let row = sqlx::query(&format!(
            r#"SELECT payload, priority, attempts FROM {} WHERE id = $1"#,
            self.table_name
        ))
        .bind(job_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;

        if let Some(row) = row {
            let payload: serde_json::Value = row.try_get("payload")
                .map_err(|e| QueueError::BackendError(e.to_string()))?;
            let priority: i32 = row.try_get("priority")
                .map_err(|e| QueueError::BackendError(e.to_string()))?;
            let attempts: i32 = row.try_get("attempts")
                .map_err(|e| QueueError::BackendError(e.to_string()))?;

            self.insert_dead_letter(job_id, &payload, priority, attempts, error)
                .await?;

            // Remove from main queue
            sqlx::query(&format!(
                r#"DELETE FROM {} WHERE id = $1"#,
                self.table_name
            ))
            .bind(job_id)
            .execute(&self.pool)
            .await
            .map_err(|e| QueueError::BackendError(e.to_string()))?;

            return Ok(true);
        }

        Ok(false)
    }

    async fn insert_dead_letter(
        &self,
        job_id: &str,
        payload: &serde_json::Value,
        priority: i32,
        attempts: i32,
        error: String,
    ) -> Result<()> {
        // A job retried out of the dead letter queue can land back in it,
        // and the id is the primary key, so a plain insert fails the second
        // time round and the job is lost.
        sqlx::query(&format!(
            r#"INSERT INTO {} (id, payload, priority, attempts, error)
               VALUES ($1, $2, $3, $4, $5)
               ON CONFLICT (id) DO UPDATE SET
                 payload = EXCLUDED.payload,
                 priority = EXCLUDED.priority,
                 attempts = EXCLUDED.attempts,
                 error = EXCLUDED.error,
                 updated_at = NOW()"#,
            self.dlq_table_name
        ))
        .bind(job_id)
        .bind(payload)
        .bind(priority)
        .bind(attempts)
        .bind(error)
        .execute(&self.pool)
        .await
        .map_err(|e| QueueError::BackendError(e.to_string()))?;
        Ok(())
    }
}
