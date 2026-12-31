//! The [`Job`] trait, and [`JobWrapper`], the thing that is actually stored.
//!
//! A queue holds a name and a blob of JSON. [`JobWrapper::new`] is what
//! turns your type into that, reading the name, the retry budget and the
//! priority off the [`Job`] impl; a [`JobRegistry`](crate::JobRegistry) is
//! what turns it back again on the other side.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use crate::Result;

/// Job status
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum JobStatus {
    /// Job is waiting to be processed
    Pending,
    /// Job is currently running
    Running,
    /// Job completed successfully
    Completed,
    /// Job failed
    Failed,
    /// Job is being retried
    Retrying,
    /// Permanently failed after max retries
    DeadLetter,
}

/// Job result
pub type JobResult = Result<()>;

/// A background job: a serialisable type that knows how to do one thing.
///
/// Write [`perform`](Self::perform), or
/// [`perform_with`](Self::perform_with) when the job needs shared state
/// such as a database pool (see [`JobContext`](crate::JobContext)).
///
/// ```rust
/// use serde::{Deserialize, Serialize};
/// use std::time::Duration;
/// use toxi_queue::{Job, JobResult, QueueError};
///
/// #[derive(Serialize, Deserialize)]
/// struct Resize {
///     upload_id: u64,
///     width: u32,
/// }
///
/// #[async_trait::async_trait]
/// impl Job for Resize {
///     async fn perform(&self) -> JobResult {
///         if self.width == 0 {
///             return Err(QueueError::JobFailed("width of zero".into()));
///         }
///         Ok(())
///     }
///
///     fn max_retries(&self) -> u32 { 5 }
///     fn backoff(&self, attempt: u32) -> Duration {
///         Duration::from_secs(30 * 2u64.pow(attempt.min(10)))
///     }
///     fn priority(&self) -> i32 { 5 }
///     fn name() -> &'static str { "resize" }
/// }
/// ```
///
/// Everything but `perform` is read once, at
/// [`JobWrapper::new`], and written onto the wrapper. Changing
/// `max_retries` or `priority` later does not reach jobs already queued.
/// `backoff` is the exception: the worker reads it off the decoded job
/// each time it runs one.
#[async_trait]
pub trait Job: Send + Sync + Serialize + for<'de> Deserialize<'de> {
    /// Do the work.
    ///
    /// `Ok(())` completes the job. `Err(e)` fails it, and `e.to_string()`
    /// is what lands in `job.error` and in the dead letter queue, so make
    /// it say something. A panic is caught and treated as a failure.
    ///
    /// A job that implements [`perform_with`](Self::perform_with) instead
    /// can leave this out.
    async fn perform(&self) -> JobResult {
        Err(crate::QueueError::JobFailed(format!(
            "{} implements neither perform nor perform_with",
            std::any::type_name::<Self>()
        )))
    }

    /// Do the work, with the worker's shared state at hand.
    ///
    /// This is what the worker calls. The default calls
    /// [`perform`](Self::perform), so a job that needs no state only
    /// writes `perform`. Override this one to read values set with
    /// [`Worker::state`](crate::Worker::state).
    async fn perform_with(&self, ctx: &crate::JobContext) -> JobResult {
        let _ = ctx;
        self.perform().await
    }

    /// How many times the job may run in total. Three by default.
    ///
    /// Not the number of extra attempts: the attempt is counted when the
    /// job is handed out, and the comparison that decides whether to go
    /// again is `attempts < max_retries`. So 3 means three runs, 1 means
    /// one run and no retry, and 0 retires the job on its first failure.
    fn max_retries(&self) -> u32 {
        3
    }

    /// How long to wait before the next attempt.
    ///
    /// `attempt` is the count of the run that just failed, so the first
    /// call is `backoff(1)`. The default is 60 seconds doubling per
    /// attempt, saturating rather than overflowing at the far end.
    ///
    /// The wait is applied through `scheduled_at`, which is a unix second,
    /// so a backoff under one second is no wait at all.
    fn backoff(&self, attempt: u32) -> Duration {
        exponential(attempt)
    }

    /// Higher runs first. Zero by default, and negative is allowed.
    ///
    /// Honoured by all three backends, with jobs of equal priority running
    /// in the order they were enqueued.
    fn priority(&self) -> i32 {
        0
    }
    
    /// The name the job is stored and dispatched under.
    ///
    /// It is written into the [`JobWrapper`] at enqueue time and is the key
    /// a worker's registry looks the type up by, so it has to be stable for
    /// as long as a job of this type can be sitting in a queue. The default
    /// is the Rust path of the type, which moves when the type does.
    ///
    /// **This is an associated function, not a method.** A registry has to
    /// map a stored name back to a type before it has an instance to ask,
    /// so the name cannot depend on one. An impl that overrides it takes no
    /// `&self`:
    ///
    /// ```rust
    /// # use serde::{Deserialize, Serialize};
    /// # use toxi_queue::{Job, JobResult};
    /// # #[derive(Serialize, Deserialize)]
    /// # struct SendEmail;
    /// #[async_trait::async_trait]
    /// impl Job for SendEmail {
    ///     async fn perform(&self) -> JobResult { Ok(()) }
    ///
    ///     fn name() -> &'static str {
    ///         "send_email"
    ///     }
    /// }
    /// ```
    ///
    /// Pin it like that on any job that can be sitting in a Postgres or
    /// Redis queue across a refactor. Leave it to the default and moving
    /// the module the type lives in strands every job already enqueued
    /// under the old path.
    fn name() -> &'static str
    where
        Self: Sized,
    {
        std::any::type_name::<Self>()
    }
}

/// 60s, doubling per attempt, and never a panic: `2^attempt` leaves `u64`
/// somewhere around the sixtieth retry.
fn exponential(attempt: u32) -> Duration {
    let secs = 2_u64
        .checked_pow(attempt)
        .and_then(|factor| factor.checked_mul(60))
        .unwrap_or(u64::MAX);
    Duration::from_secs(secs)
}

/// A job as it is actually stored: the name, the payload and the bookkeeping.
///
/// ```rust
/// # use serde::{Deserialize, Serialize};
/// # use std::time::Duration;
/// # use toxi_queue::{job::JobWrapper, Job, JobResult};
/// # #[derive(Serialize, Deserialize)] struct Nightly;
/// # #[async_trait::async_trait] impl Job for Nightly {
/// #     async fn perform(&self) -> JobResult { Ok(()) }
/// #     fn name() -> &'static str { "nightly" }
/// # }
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let now = JobWrapper::new(&Nightly)?;
/// assert_eq!(now.name, "nightly");
/// assert_eq!(now.attempts, 0);
/// assert!(now.scheduled_at.is_none());
///
/// let later = JobWrapper::new(&Nightly)?.with_delay(Duration::from_secs(3600));
/// assert!(later.scheduled_at.is_some());
///
/// // second minute hour day-of-month month day-of-week: 02:30 daily, UTC.
/// let daily = JobWrapper::new(&Nightly)?.with_cron("0 30 2 * * *".to_string())?;
/// assert!(daily.scheduled_at.is_some());
///
/// assert!(JobWrapper::new(&Nightly)?.with_cron("every tuesday".to_string()).is_err());
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobWrapper {
    /// Unique job identifier
    pub id: String,
    /// Job type name
    pub name: String,
    /// Serialized job payload
    pub payload: serde_json::Value,
    /// Current job status
    pub status: JobStatus,
    /// Number of execution attempts
    pub attempts: u32,
    /// Maximum number of retries
    pub max_retries: u32,
    /// Unix timestamp of creation
    pub created_at: i64,
    /// Optional scheduled run time
    pub scheduled_at: Option<i64>,
    /// Job priority (higher = more important)
    pub priority: i32,
    /// Cron expression for recurring jobs
    pub cron_schedule: Option<String>,
    /// Last execution timestamp
    pub last_run_at: Option<i64>,
    /// Last error message
    pub error: Option<String>,
}

impl JobWrapper {
    /// Create a new job wrapper from a job implementation
    pub fn new<J: Job>(job: &J) -> Result<Self> {
        let payload = serde_json::to_value(job)?;
        let now = chrono::Utc::now().timestamp();
        
        Ok(Self {
            id: uuid::Uuid::new_v4().to_string(),
            name: J::name().to_string(),
            payload,
            status: JobStatus::Pending,
            attempts: 0,
            max_retries: job.max_retries(),
            created_at: now,
            scheduled_at: None,
            priority: job.priority(),
            cron_schedule: None,
            last_run_at: None,
            error: None,
        })
    }

    /// Schedule the job with a delay from now
    pub fn with_delay(mut self, delay: Duration) -> Self {
        let scheduled_time = chrono::Utc::now().timestamp() + delay.as_secs() as i64;
        self.scheduled_at = Some(scheduled_time);
        self
    }

    /// Make the job recurring, and set its first release time.
    ///
    /// The expression has six fields, not the five of crontab: second,
    /// minute, hour, day of month, month, day of week, with an optional
    /// seventh for the year. `"0 0 * * * *"` is hourly on the hour,
    /// `"* * * * * *"` is every second. Times are UTC.
    ///
    /// The worker books the next run when a run completes, and also when a
    /// run fails for good and goes to the dead letter queue, so one bad
    /// run does not end the series.
    ///
    /// `"@every 30s"` (also `m`, `h`, `d`) is a fixed interval instead of a
    /// calendar schedule; see [`with_interval`](Self::with_interval).
    ///
    /// An expression that will not parse is a
    /// [`QueueError::InvalidCron`](crate::QueueError::InvalidCron), so a
    /// typo is caught here rather than becoming a job that runs once.
    ///
    /// An expression that parses but has no run left in it is not an
    /// error: `scheduled_at` is left unset and the job runs at once, which
    /// is what a schedule whose last occurrence is behind us means.
    pub fn with_cron(mut self, cron_expr: String) -> Result<Self> {
        use cron::Schedule;
        use std::str::FromStr;

        if crate::every::is_every(&cron_expr) {
            crate::every::parse(&cron_expr)
                .map_err(|e| crate::QueueError::InvalidCron(cron_expr.clone(), e))?;
        } else {
            Schedule::from_str(&cron_expr)
                .map_err(|e| crate::QueueError::InvalidCron(cron_expr.clone(), e.to_string()))?;
        }

        self.scheduled_at = Self::next_cron_run(&cron_expr);
        self.cron_schedule = Some(cron_expr);
        Ok(self)
    }

    /// Run the job again and again, `interval` apart, starting one
    /// interval from now.
    ///
    /// The next run is booked `interval` after the previous one finishes,
    /// so runs never overlap. Whole seconds; anything under one second is
    /// one second. Stored as `"@every 30s"` in `cron_schedule`, so it works
    /// on every backend. Add `.with_delay(Duration::ZERO)` to run the first
    /// time at once.
    ///
    /// ```rust
    /// # use serde::{Deserialize, Serialize};
    /// # use std::time::Duration;
    /// # use toxi_queue::{job::JobWrapper, Job, JobResult};
    /// # #[derive(Serialize, Deserialize)] struct Heartbeat;
    /// # #[async_trait::async_trait] impl Job for Heartbeat {
    /// #     async fn perform(&self) -> JobResult { Ok(()) }
    /// # }
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let job = JobWrapper::new(&Heartbeat)?.with_interval(Duration::from_secs(30));
    /// assert_eq!(job.cron_schedule.as_deref(), Some("@every 30s"));
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_interval(mut self, interval: Duration) -> Self {
        let expr = format!("@every {}s", interval.as_secs().max(1));
        self.scheduled_at = Self::next_cron_run(&expr);
        self.cron_schedule = Some(expr);
        self
    }

    /// Calculate next run time from cron expression
    fn next_cron_run(cron_expr: &str) -> Option<i64> {
        use cron::Schedule;
        use std::str::FromStr;

        if crate::every::is_every(cron_expr) {
            let secs = crate::every::parse(cron_expr).ok()?;
            return Some(chrono::Utc::now().timestamp() + secs as i64);
        }
        
        if let Ok(schedule) = Schedule::from_str(cron_expr) {
            if let Some(next) = schedule.upcoming(chrono::Utc).next() {
                return Some(next.timestamp());
            }
        }
        None
    }

    /// Reschedule recurring job for next run
    pub fn reschedule(&mut self) {
        if let Some(cron_expr) = &self.cron_schedule {
            self.scheduled_at = Self::next_cron_run(cron_expr);
            self.status = JobStatus::Pending;
            self.attempts = 0;
            self.last_run_at = Some(chrono::Utc::now().timestamp());
        }
    }

    /// Whether a failed job has attempts left.
    ///
    /// `status == Failed && attempts < max_retries`, which is what the
    /// worker asks before choosing between a retry and the dead letter
    /// queue.
    pub fn should_retry(&self) -> bool {
        self.status == JobStatus::Failed && self.attempts < self.max_retries
    }

    /// The default backoff for this job's current attempt count, for a
    /// caller that cannot reach the job's own [`Job::backoff`].
    pub fn calculate_backoff(&self) -> Duration {
        exponential(self.attempts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    struct Nightly;

    #[async_trait]
    impl Job for Nightly {
        async fn perform(&self) -> JobResult {
            Ok(())
        }
        fn name() -> &'static str {
            "nightly"
        }
    }

    #[test]
    fn a_cron_expression_that_parses_sets_the_first_release() {
        let job = JobWrapper::new(&Nightly)
            .unwrap()
            .with_cron("0 30 2 * * *".to_string())
            .unwrap();

        assert!(job.scheduled_at.is_some());
        assert_eq!(job.cron_schedule.as_deref(), Some("0 30 2 * * *"));
    }

    #[test]
    fn a_typo_in_a_cron_expression_is_an_error() {
        let err = JobWrapper::new(&Nightly)
            .unwrap()
            .with_cron("every tuesday".to_string())
            .expect_err("a typo does not make a schedule");

        assert!(matches!(err, crate::QueueError::InvalidCron(expr, _) if expr == "every tuesday"));
    }

    // Five fields is the crontab habit, and the one typo worth naming.
    #[test]
    fn a_five_field_expression_is_an_error() {
        assert!(JobWrapper::new(&Nightly)
            .unwrap()
            .with_cron("30 2 * * *".to_string())
            .is_err());
    }
}
