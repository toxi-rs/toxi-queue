//! # Toxi Queue
//!
//! Background jobs: define a serialisable type, put it on a queue, and a
//! worker somewhere else pulls it off and runs it. Failures are retried on
//! the job's own backoff and retired to a dead letter queue when the
//! attempts run out.
//!
//! The [README] is the tutorial. This page is the map.
//!
//! [README]: https://github.com/toxi-rs/toxi-queue/blob/main/README.md
//!
//! ## The pieces
//!
//! | Type | What it is |
//! |------|------------|
//! | [`Job`] | The trait your type implements. [`Job::perform`] is the work. |
//! | [`job::JobWrapper`] | What is actually stored: a name, a JSON payload, and the bookkeeping. |
//! | [`Queue`] | The front door. Wraps a backend and counts [`QueueStats`]. |
//! | [`QueueBackend`] | Where jobs live. Implement it to add your own. |
//! | [`Worker`] | Polls, dispatches through a [`JobRegistry`], accounts for the result. |
//! | [`WorkerHandle`] | What [`Worker::spawn`] returns, and how you stop it. |
//! | [`Failure`] | What a backend did with a job it was told had failed. |
//!
//! ## Backends
//!
//! | Backend | Module | Survives a restart | Shared between processes |
//! |---------|--------|--------------------|--------------------------|
//! | [`MemoryBackend`] | [`memory`] | No | No |
//! | [`PostgresBackend`] | [`postgres`] | Yes | Yes |
//! | [`RedisBackend`] | [`redis`] | Redis durability | Yes |
//!
//! All three pass one set of contract tests. See [docs/backends.md] for
//! what each stores and where an in-flight job lives in it.
//!
//! [docs/backends.md]: https://github.com/toxi-rs/toxi-queue/blob/main/docs/backends.md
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
//!         // ... actually send it
//!         Ok(())
//!     }
//!
//!     // Pin the name, so moving the type does not strand queued jobs.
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
//! ## Where to read next
//!
//! - [`job`] for the `Job` trait, the defaults, and why [`Job::name`] is an
//!   associated function.
//! - [`worker`] for dispatch, panic isolation, concurrency and shutdown.
//! - [`queue`] for the [`QueueBackend`] contract, including [`Failure`] and
//!   why [`QueueBackend::reclaim`] has no default.
//! - [`stats`] for what each gauge counts and which call moves it.

/// Job types and traits.
pub mod job;
/// Queue backends and the Queue type
pub mod queue;
/// In-memory queue backend
pub mod memory;
/// Worker for processing jobs
pub mod worker;
/// Queue statistics
pub mod stats;

/// Re-export of [`Job`], [`JobStatus`], [`JobResult`]
pub use job::{Job, JobStatus, JobResult};
/// Re-export of [`Queue`], [`QueueBackend`], [`Failure`], [`MemoryBackend`]
pub use queue::{Failure, Queue, QueueBackend, MemoryBackend};
/// Redis queue backend
pub mod redis;
/// Re-export of [`RedisBackend`]
pub use crate::redis::RedisBackend;
/// PostgreSQL queue backend
pub mod postgres;
/// Re-export of [`PostgresBackend`]
pub use crate::postgres::PostgresBackend;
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

/// The README and the pages under `docs/` are compiled by `cargo test --doc`,
/// so an example that stops compiling fails the build rather than the reader.
#[cfg(doctest)]
mod prose {
    #[doc = include_str!("../README.md")]
    pub struct Readme;

    #[doc = include_str!("../docs/backends.md")]
    pub struct Backends;

    #[doc = include_str!("../docs/operating.md")]
    pub struct Operating;

    #[doc = include_str!("../docs/scheduling.md")]
    pub struct Scheduling;

    #[doc = include_str!("../docs/writing-a-backend.md")]
    pub struct WritingABackend;
}
