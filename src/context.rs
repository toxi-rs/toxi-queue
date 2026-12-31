//! [`JobContext`]: what a job gets besides its own payload.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

use crate::{QueueError, Result};

/// Values set on a [`Worker`](crate::Worker) with `.state(..)`, keyed by type.
pub(crate) type StateMap = HashMap<TypeId, Arc<dyn Any + Send + Sync>>;

/// Shared state and details of the run, handed to
/// [`Job::perform_with`](crate::Job::perform_with).
///
/// Put a pool, a client or your whole app state on the worker with
/// [`Worker::state`](crate::Worker::state), then read it back by type:
///
/// ```rust
/// use serde::{Deserialize, Serialize};
/// use std::sync::Arc;
/// use toxi_queue::{Job, JobContext, JobResult};
///
/// struct AppState { greeting: String }
///
/// #[derive(Serialize, Deserialize)]
/// struct Greet { name: String }
///
/// #[async_trait::async_trait]
/// impl Job for Greet {
///     async fn perform_with(&self, ctx: &JobContext) -> JobResult {
///         let state = ctx.require::<Arc<AppState>>()?;
///         println!("{}, {} (attempt {})", state.greeting, self.name, ctx.attempt());
///         Ok(())
///     }
///     fn name() -> &'static str { "greet" }
/// }
///
/// # fn main() {
/// let queue = Arc::new(toxi_queue::Queue::memory());
/// let state = Arc::new(AppState { greeting: "hello".into() });
/// let worker = toxi_queue::Worker::new(queue).register::<Greet>().state(state);
/// # let _ = worker;
/// # }
/// ```
#[derive(Clone)]
pub struct JobContext {
    state: Arc<StateMap>,
    job_id: String,
    name: String,
    attempt: u32,
}

impl JobContext {
    pub(crate) fn new(state: Arc<StateMap>, job_id: String, name: String, attempt: u32) -> Self {
        Self { state, job_id, name, attempt }
    }

    /// A context with no state, for calling `perform_with` in a test.
    pub fn empty() -> Self {
        Self::new(Arc::default(), String::new(), String::new(), 1)
    }

    /// The value of type `T` set on the worker, if there is one.
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.state.get(&TypeId::of::<T>())?.downcast_ref::<T>()
    }

    /// Like [`get`](Self::get), but a missing value is an error naming the
    /// type, so `?` fails the job with something readable.
    pub fn require<T: Send + Sync + 'static>(&self) -> Result<&T> {
        self.get::<T>().ok_or_else(|| {
            QueueError::JobFailed(format!(
                "no {} was set on the worker with .state(..)",
                std::any::type_name::<T>()
            ))
        })
    }

    /// The id of the job being run.
    pub fn job_id(&self) -> &str {
        &self.job_id
    }

    /// The name the job was stored under.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Which run this is, starting at 1.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }
}

impl std::fmt::Debug for JobContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobContext")
            .field("job_id", &self.job_id)
            .field("name", &self.name)
            .field("attempt", &self.attempt)
            .field("state_values", &self.state.len())
            .finish()
    }
}
