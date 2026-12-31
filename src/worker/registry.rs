use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crate::context::StateMap;
use crate::job::{Job, JobWrapper};
use crate::JobContext;

type Running = Pin<Box<dyn Future<Output = Ran> + Send>>;
type Handler = Arc<dyn Fn(serde_json::Value, JobContext, Declared) -> Running + Send + Sync>;

/// Where a handler leaves the job's own backoff, filled in as soon as the
/// payload decodes and before anything is run. It is outside the task the
/// job runs on so that it survives the job panicking on it.
type Declared = Arc<OnceLock<Duration>>;

/// What running one job came to.
pub(crate) enum Ran {
    Done,
    Failed {
        error: String,
        /// The job's own [`Job::backoff`], when there was a job to ask.
        backoff: Option<Duration>,
    },
}

/// The job types a [`Worker`](super::Worker) knows how to run.
///
/// A [`JobWrapper`] carries a name and a blob of JSON, not a Rust type, so
/// something has to turn the one back into the other before anything can be
/// run. This is that something: a type registered here is keyed on its
/// [`Job::name`], which is the same name [`JobWrapper::new`] wrote down at
/// enqueue time.
///
/// ```rust
/// # use serde::{Deserialize, Serialize};
/// # use toxi_queue::{Job, JobRegistry, JobResult};
/// # #[derive(Serialize, Deserialize)] struct SendEmail;
/// # #[async_trait::async_trait] impl Job for SendEmail {
/// #     async fn perform(&self) -> JobResult { Ok(()) }
/// #     fn name() -> &'static str { "send_email" }
/// # }
/// # #[derive(Serialize, Deserialize)] struct Resize;
/// # #[async_trait::async_trait] impl Job for Resize {
/// #     async fn perform(&self) -> JobResult { Ok(()) }
/// #     fn name() -> &'static str { "resize" }
/// # }
/// # fn main() {
/// // Built up front and shared, rather than one Worker::register at a time.
/// let registry = JobRegistry::new().with::<SendEmail>().with::<Resize>();
///
/// assert!(registry.knows("send_email"));
/// assert!(!registry.knows("transcode"));
/// assert_eq!(registry.names().count(), 2);
/// # }
/// ```
///
/// Registering two types under one name is not an error: the second call
/// replaces the first.
///
/// A job whose name is not registered cannot be run, so the worker fails it
/// and it walks its retries into the dead letter queue like any other
/// failure. Register every type the queue carries, in every process that
/// works it.
pub struct JobRegistry {
    handlers: HashMap<String, Handler>,
}

impl JobRegistry {
    /// An empty registry, which knows how to run nothing.
    pub fn new() -> Self {
        Self {
            handlers: HashMap::new(),
        }
    }

    /// Teach the registry one job type, keyed on its [`Job::name`].
    pub fn register<J: Job + 'static>(&mut self) -> &mut Self {
        let handler: Handler = Arc::new(|payload, ctx: JobContext, declared: Declared| {
            Box::pin(async move {
                let job: J = match serde_json::from_value(payload) {
                    Ok(job) => job,
                    Err(e) => {
                        return Ran::Failed {
                            error: format!("payload does not decode as {}: {e}", J::name()),
                            backoff: None,
                        }
                    }
                };
                let _ = declared.set(job.backoff(ctx.attempt()));
                match job.perform_with(&ctx).await {
                    Ok(()) => Ran::Done,
                    Err(e) => Ran::Failed {
                        error: e.to_string(),
                        backoff: None,
                    },
                }
            })
        });
        self.handlers.insert(J::name().to_string(), handler);
        self
    }

    /// [`register`](Self::register) in builder form.
    pub fn with<J: Job + 'static>(mut self) -> Self {
        self.register::<J>();
        self
    }

    /// Whether a job arriving under this name has anywhere to go.
    pub fn knows(&self, name: &str) -> bool {
        self.handlers.contains_key(name)
    }

    /// The names the registry answers to.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.handlers.keys().map(String::as_str)
    }

    /// Whether anything at all is registered.
    pub fn is_empty(&self) -> bool {
        self.handlers.is_empty()
    }

    pub(crate) async fn run(&self, job: &JobWrapper, state: &Arc<StateMap>) -> Ran {
        let Some(handler) = self.handlers.get(&job.name).cloned() else {
            return Ran::Failed {
                error: format!("no job type is registered under {:?}", job.name),
                backoff: None,
            };
        };

        let declared: Declared = Arc::default();
        // On a task of its own, because a job that panics takes down the
        // task it is running on and that must not be the polling loop.
        let ctx = JobContext::new(state.clone(), job.id.clone(), job.name.clone(), job.attempts);
        let task = tokio::spawn(handler(job.payload.clone(), ctx, declared.clone()));
        let settled = match task.await {
            Ok(ran) => ran,
            Err(e) if e.is_panic() => Ran::Failed {
                error: format!("panicked: {}", panic_text(e.into_panic())),
                backoff: None,
            },
            Err(_) => Ran::Failed {
                error: "the job was cancelled before it finished".to_string(),
                backoff: None,
            },
        };

        match settled {
            Ran::Done => Ran::Done,
            Ran::Failed { error, .. } => Ran::Failed {
                error,
                backoff: declared.get().copied(),
            },
        }
    }
}

impl Default for JobRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for JobRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobRegistry")
            .field("names", &self.handlers.keys())
            .finish()
    }
}

fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        return (*s).to_string();
    }
    match payload.downcast::<String>() {
        Ok(s) => *s,
        Err(_) => "no message".to_string(),
    }
}
