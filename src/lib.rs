//! # toxi-queue
//!
//! Background jobs: define a serializable type, put it on a queue, and a
//! worker runs it. Failed jobs are retried with backoff and moved to a dead
//! letter queue when they run out of attempts.
//!
//! ## The pieces
//!
//! | Type | What it is |
//! |------|------------|
//! | [`Job`] | The trait your type implements. [`Job::perform`] is the work. |
//! | [`job::JobWrapper`] | A queued job: its name, JSON payload, attempts and schedule. |
//! | [`Queue`] | Enqueue, dequeue and inspect jobs. Wraps a backend. |
//! | [`QueueBackend`] | Where jobs are stored. Implement it to add your own. |
//! | [`Worker`] | Runs jobs from a queue, using a [`JobRegistry`] of job types. |
//! | [`WorkerHandle`] | Returned by [`Worker::spawn`]; use it to stop the worker. |
//! | [`Failure`] | What happened to a job reported as failed. |
//!
//! ## Backends
//!
//! | Backend | Module | Survives a restart | Shared between processes |
//! |---------|--------|--------------------|--------------------------|
//! | [`MemoryBackend`] | [`memory`] | No | No |
//! | `PostgresBackend` (feature `postgres`) | `postgres` | Yes | Yes |
//! | `RedisBackend` (feature `redis`) | `redis` | Yes | Yes |
//!
//! ## A whole program
//!
//! ```rust
//! use serde::{Deserialize, Serialize};
//! use std::sync::Arc;
//! use std::time::Duration;
//! use toxi_queue::{job::JobWrapper, Job, JobResult, Queue, Worker};
//!
//! #[derive(Serialize, Deserialize)]
//! struct SendEmail {
//!     to: String,
//! }
//!
//! #[async_trait::async_trait]
//! impl Job for SendEmail {
//!     async fn perform(&self) -> JobResult {
//!         // send it
//!         Ok(())
//!     }
//!
//!     // A fixed name keeps queued jobs valid if the type moves.
//!     fn name() -> &'static str {
//!         "send_email"
//!     }
//! }
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let queue = Arc::new(Queue::memory());
//! let job = SendEmail { to: "user@example.com".into() };
//! queue.enqueue(JobWrapper::new(&job)?).await?;
//!
//! let handle = Worker::new(queue.clone())
//!     .register::<SendEmail>()
//!     .poll_interval(Duration::from_millis(20))
//!     .spawn();
//!
//! tokio::time::sleep(Duration::from_millis(200)).await;
//! handle.shutdown().await;
//!
//! assert_eq!(queue.get_stats().await.total_processed, 1);
//! # Ok(())
//! # }
//! ```
//!
//! The README and the `docs/` pages cover scheduling, running in
//! production, the backends and writing your own.

pub mod job;
mod context;
pub use context::JobContext;
mod every;
/// Queue backends and the Queue type
pub mod queue;
/// In-memory queue backend
pub mod memory;
/// Worker for processing jobs
pub mod worker;
pub mod stats;

/// Re-export of [`Job`], [`JobStatus`], [`JobResult`]
pub use job::{Job, JobStatus, JobResult};
/// Re-export of [`Queue`], [`QueueBackend`], [`Failure`], [`MemoryBackend`]
pub use queue::{Failure, Queue, QueueBackend, MemoryBackend};
#[cfg(feature = "redis")]
pub mod redis;
/// Re-export of [`RedisBackend`]
#[cfg(feature = "redis")]
pub use crate::redis::RedisBackend;
/// PostgreSQL queue backend, behind the `postgres` feature
#[cfg(feature = "postgres")]
pub mod postgres;
/// Re-export of [`PostgresBackend`]
#[cfg(feature = "postgres")]
pub use crate::postgres::PostgresBackend;
/// Re-export of the outbox adapter
#[cfg(feature = "postgres")]
pub use crate::postgres::{OutboxBackend, OutboxDone, OutboxMapping};
/// Re-export of [`Worker`], [`JobRegistry`], [`WorkerHandle`]
pub use worker::{JobRegistry, Worker, WorkerHandle};
/// Re-export of [`QueueStats`], [`StatsTracker`]
pub use stats::{QueueStats, StatsTracker};

use thiserror::Error;

/// Queue errors
#[derive(Error, Debug)]
pub enum QueueError {
    /// Serialization error
    #[error("Serialization error: {0}")]
    SerializationError(#[from] serde_json::Error),
    
    /// Job execution failure
    #[error("Job failed: {0}")]
    JobFailed(String),
    
    /// Queue is at capacity
    #[error("Queue full")]
    QueueFull,

    /// A cron expression that will not parse
    #[error("Invalid cron expression {0:?}: {1}")]
    InvalidCron(String, String),
    
    /// Backend-specific error
    #[error("Backend error: {0}")]
    BackendError(String),
}

/// Queue result type alias
pub type Result<T> = std::result::Result<T, QueueError>;

// README and docs/ examples run as doctests.
#[cfg(doctest)]
mod prose {
    // both show the persistent backends
    #[cfg(all(feature = "postgres", feature = "redis"))]
    #[doc = include_str!("../README.md")]
    pub struct Readme;

    #[cfg(all(feature = "postgres", feature = "redis"))]
    #[doc = include_str!("../docs/backends.md")]
    pub struct Backends;

    #[doc = include_str!("../docs/operating.md")]
    pub struct Operating;

    #[doc = include_str!("../docs/scheduling.md")]
    pub struct Scheduling;

    #[doc = include_str!("../docs/writing-a-backend.md")]
    pub struct WritingABackend;
}
